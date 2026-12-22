//! Request-direction sender ownership.
//!
//! One serialized service owns request offsets, exact-path evidence, and the
//! observe/intent/apply scheduling cycle. TCP keeps its portable fallback;
//! QUIC path use is gated by validation and native writer backpressure.

use self::multipath::{
    RequestMultipathController, RequestMultipathPlan, RequestMultipathPlanError,
    RequestRecoveryBatchObservation, RequestRelayNativeCapture, RequestRelayNativeInputs,
};
use super::queue::{ReliableRelayQueuedWorkKind, ReliableRelaySenderQueue};
use super::work::{
    CarrierEmitMode, ClientReinjectionOutputIdentity, CreditFrontierProof, PreparedCopyAuthority,
    RelaySendCause, RelaySendOutcome, sender_optional_reinjection_startup_floor_bytes,
    sender_reinjection_minimum_useful_attempt_bytes,
};
#[cfg(feature = "lab-diagnostics")]
use crate::lab_diagnostics::{lab_diagnostic, lab_perf_record, lab_sender_service_decision};
use crate::model::admission::ReliableDataAckFrontierState;
use crate::model::capacity::{
    ReliableStreamSourceAdmission, adaptive_reliable_relay_reinjection_bytes,
};
use crate::model::multipath::{
    LiveOwnerFallbackEpoch, LiveOwnerFrontierFloorEpoch, OptionalReinjectionLedger,
    include_live_owner_recovery_interval,
};
use crate::model::path::{RelayPathInstance, RelayPathKey};
use crate::model::requalification::StreamRequalificationProbe;
use crate::model::timing::{
    OrderedCarrierCustody, OrderedCarrierCustodyMark, ReliableDataAckGapTiming, ReportedHeadRace,
    ordered_custody_bulk_regime, ordered_custody_owns_repair,
    reliable_data_ack_gap_timing_for_assignments, reliable_data_retransmission_interval,
    reported_head_window,
};
use crate::model::work::{
    ReliableReinjectionTargetWork, flight_interval_bytes,
    reliable_live_frontier_reinjection_limit_bytes, reliable_live_gap_reinjection_authority,
    reliable_reinjection_service_limit_bytes,
};
#[cfg(test)]
use crate::mux::MuxLimits;
use crate::mux::stream::{
    AckOutcome, ReliableRecvStream, ReliableSendStream, StreamError, ValidatedStreamAck,
};
use crate::performance::MppPerformanceConfig;
use crate::protocol::frame::{
    normalize_offset_ranges, offset_ranges_not_covered, reliable_stream_frame_accounted_bytes,
};
#[cfg(feature = "lab-diagnostics")]
use crate::protocol::frame::{reliable_path_frame_pacing_bytes, stream_ack_contiguous_frontier};
use crate::protocol::{Frame, OffsetRange, StreamId, UnderlayProtocol};
use crate::runtime::error::{RuntimeError, reliable_path_error_is_migratable};
use crate::runtime::path::authority::NativeCarrierSchedulingShapeSnapshot;
use crate::runtime::path::commands::{
    ReliablePathCommandSender, ReliablePathFrameReservation, reliable_path_effective_frame_lane,
};
use crate::runtime::path::custody::QueuedRepair;
use crate::runtime::path::writer_boundary::ReliableWriterReadyGuard;
use crate::runtime::path::{ClientPathContext, RelayPathLoadLease};
use crate::runtime::relay::io::{
    AuthoritativeStreamAckSnapshot, exact_contiguous_retransmission_frames, first_proven_ack_gap,
    preserve_reinjection_frontier_quantum,
};
#[cfg(test)]
use crate::runtime::stream::ReliablePathStreamHandle;
use crate::runtime::stream::StreamFeedbackPublication;
use crate::runtime::stream::request::{RequestRecoveryClockIndex, RequestRecoveryOwnershipView};
use crate::runtime::stream::{
    ReliablePathStreamOutput, ReliableRecvProgress, ReliableRelayRemoteSet, RequalificationAttempt,
};
use crate::scheduler::{PathSnapshot, TrafficClass};
#[cfg(test)]
use bytes::Bytes;
use std::cell::OnceCell;
use std::time::{Duration, Instant};

#[cfg(test)]
thread_local! {
    // Counterfactual uses ordinary discovery at every scored boundary. Keep
    // Native capture, range traversal, clock effects and final Apply identical.
    static FORCE_CANONICAL_OCCUPIED_RECOVERY: std::cell::Cell<bool> = const {
        std::cell::Cell::new(false)
    };
    static RECOVERY_MODEL_WORK: std::cell::Cell<(usize, usize)> = const {
        std::cell::Cell::new((0, 0))
    };
    static RECOVERY_CLOCK_RANGES: std::cell::RefCell<Option<Vec<OffsetRange>>> = const {
        std::cell::RefCell::new(None)
    };
}

#[cfg(test)]
struct RequestAfterFrameReservationHook(Option<Box<dyn FnOnce() + Send>>);

#[cfg(test)]
impl std::fmt::Debug for RequestAfterFrameReservationHook {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_tuple("RequestAfterFrameReservationHook")
            .field(&self.0.is_some())
            .finish()
    }
}

#[cfg(test)]
impl RequestAfterFrameReservationHook {
    fn run(&mut self) {
        if let Some(hook) = self.0.take() {
            hook();
        }
    }
}

mod multipath;
mod owner;
mod prepared;
mod scheduling;
pub(in crate::runtime) use owner::{SharedRequestProduct, WeakSharedRequestProduct};
pub(in crate::runtime) use prepared::{RequestPreparedSource, claim_prepared_request_data};
#[cfg(test)]
mod tcp_capacity;
#[cfg(test)]
#[path = "request/tests_test_support.rs"]
pub(super) mod test_support;

// Ownership boundary:
// Sender services own product work before it reaches carrier command queues.
// Client relay sending and server response dispatch both use this module for
// queueing, reservation intents, and diagnostics. The request multipath owner
// serializes exact flight and product commits; final TCP/UDP emission still
// happens through carrier command senders.

// Request-sender diagnostics keep frame naming local to their event owner.
#[cfg(feature = "lab-diagnostics")]
fn sender_service_frame_kind(frame: &Frame) -> &'static str {
    match frame {
        Frame::StreamData { .. } => "stream_data",
        Frame::StreamAck { .. } => "stream_ack",
        Frame::StreamRequalifyData { .. } => "stream_requalify_data",
        Frame::StreamRequalifyAck { .. } => "stream_requalify_ack",
        Frame::StreamMaxData { .. } => "stream_max_data",
        Frame::StreamFin { .. } => "stream_fin",
        Frame::StreamReset { .. } => "stream_reset",
        Frame::StreamDetach { .. } => "stream_detach",
        Frame::DatagramData { .. } => "datagram_data",
        Frame::DatagramFeedback { .. } => "datagram_feedback",
        Frame::DatagramClose { .. } => "datagram_close",
        _ => "control",
    }
}

#[derive(Debug)]
pub(in crate::runtime) enum ClientQueuedDispatch {
    Reinjection {
        payload_bytes: usize,
        accepted_copy_deadline: Instant,
    },
    ReinjectionDeferred,
    PersistentReinjectionCancelled,
    PathAttachmentRequired(RuntimeError),
}

pub(in crate::runtime) struct RequestProductAckOutcome {
    pub(in crate::runtime) mux: AckOutcome,
    pub(in crate::runtime) data_ack_progress_paths: smallvec::SmallVec<[RelayPathInstance; 4]>,
    pub(in crate::runtime) idle_original_data_instances: smallvec::SmallVec<[RelayPathInstance; 4]>,
}

#[derive(Debug, Default)]
/// A single serialized Dispatch transaction, never retained across an ACK,
/// queued-copy dispatch, or qualification change. Collection subtracts current
/// accepted-copy deadlines; successful direct copies advance disjoint ranges.
pub(in crate::runtime) struct RequestPathRecoveryBatch {
    ranges: Vec<RequestPathRecoveryRange>,
    next_range: usize,
    rejected_targets: Vec<RelayPathInstance>,
    pub(in crate::runtime) retry_deadline: Option<Instant>,
    pub(in crate::runtime) blocked_for_carrier_capacity: bool,
}

impl RequestPathRecoveryBatch {
    pub(in crate::runtime) fn has_pending(&self) -> bool {
        self.next_range < self.ranges.len()
    }
}

#[derive(Debug, Clone)]
struct RequestPathRecoveryRange {
    owner: RelayPathInstance,
    range: OffsetRange,
    copy_owners: Vec<RelayPathInstance>,
    queued: bool,
}

#[derive(Clone, Copy)]
struct RequestReinjectionQueueContext<'a> {
    queue: &'a ReliableRelaySenderQueue,
    // Only queued publication consumes the queue's current front. A direct
    // structural copy must charge every independently queued live intent.
    exclude_front: bool,
}

/// Borrowed source ownership for one queued Original publication. No offset or
/// queue bytes are committed until the selected Native fence accepts Apply.
struct RequestQueuedSourceCommit<'a> {
    send_stream: &'a mut ReliableSendStream,
    sender_queue: &'a mut ReliableRelaySenderQueue,
}

impl RequestQueuedSourceCommit<'_> {
    fn validate(&self, frame: &Frame) -> Result<(), RequestFrameAdmissionError> {
        let Frame::StreamData { payload, .. } = frame else {
            return Err(RequestFrameAdmissionError::Source(
                StreamError::InvalidPreparedFrame,
            ));
        };
        let Some((_, queued)) = self.sender_queue.front() else {
            return Err(RequestFrameAdmissionError::SourceChanged);
        };
        let ReliableRelayQueuedWorkKind::Data(current) = &queued.kind else {
            return Err(RequestFrameAdmissionError::SourceChanged);
        };
        // Preparation slices this exact shared Bytes allocation. Comparing
        // its prefix identity is constant work and cannot accept a different
        // source item merely because it contains equal bytes. Checking the
        // global front also preserves critical-repair priority at commit.
        if payload.is_empty()
            || payload.len() > current.len()
            || payload.as_ptr() != current.as_ptr()
        {
            return Err(RequestFrameAdmissionError::SourceChanged);
        }
        Ok(())
    }
}

/// The exact admitted frame's Product commit inputs, borrowed only for the
/// synchronous fenced transaction. These are not a second mutable owner.
struct RequestFrameProductCommit<'a> {
    plan: &'a RequestMultipathPlan,
    frame: &'a Frame,
    cause: RelaySendCause,
    position: usize,
    path_count: usize,
    reinjection_target_snapshot: Option<PathSnapshot>,
    request_load_claim: Option<RelayPathLoadLease>,
}

#[derive(Debug, Clone, Copy, Default)]
pub(in crate::runtime) struct RequestCompletionTailEnqueueOutcome {
    pub(in crate::runtime) queued: bool,
    pub(in crate::runtime) blocked_for_carrier_capacity: bool,
    pub(in crate::runtime) waiting_for_path_model_publication: bool,
    pub(in crate::runtime) held_by_custody: bool,
    pub(in crate::runtime) owner_fallback_deadline: Option<Instant>,
    pub(in crate::runtime) retry_after: Option<Instant>,
}

#[derive(Debug, Clone, Copy, Default)]
struct RequestTailReinjectionOutcome {
    queued: bool,
    completion_tail: Option<RequestCompletionTailEnqueueOutcome>,
}

/// Immutable evidence used to decide whether one Data ACK gap may be
/// reinjected on a different live path.
#[derive(Debug, Clone, Copy, Default)]
pub(in crate::runtime) struct RequestDataAckGapObservation {
    pub(in crate::runtime) has_live_original_path: bool,
    pub(in crate::runtime) original_assignment_at: Option<Instant>,
    pub(in crate::runtime) original_underlay: Option<UnderlayProtocol>,
    pub(in crate::runtime) original_path_timing: Option<PathSnapshot>,
    pub(in crate::runtime) reinjection_target:
        Option<(ClientReinjectionOutputIdentity, PathSnapshot)>,
    pub(in crate::runtime) reinjection_target_flight_bytes: usize,
    pub(in crate::runtime) reinjection_completion: Option<Duration>,
    pub(in crate::runtime) owner_completion: Option<Duration>,
    pub(in crate::runtime) target_service_exhausted: bool,
    pub(in crate::runtime) target_model_pending: bool,
    pub(in crate::runtime) uniform_frontier_extent_bytes: usize,
    pub(in crate::runtime) owner_recovery_timing: Option<ReliableDataAckGapTiming>,
}

/// One existing-size action plus independent future service obligations.
/// The range is a subset of actual receiver omissions, never the complement
/// of an ACK horizon or permission to copy an unobserved retained suffix.
#[derive(Debug, Default)]
pub(in crate::runtime) struct RequestDataAckGapService {
    // Candidate fields are populated only for a ready action. A negative
    // result still owns the independent flags and future wake below.
    pub(in crate::runtime) range: Option<OffsetRange>,
    pub(in crate::runtime) observation: RequestDataAckGapObservation,
    pub(in crate::runtime) ready: bool,
    pub(in crate::runtime) due_recovery_work: bool,
    pub(in crate::runtime) target_service_exhausted: bool,
    pub(in crate::runtime) has_measured_target: bool,
    pub(in crate::runtime) next_deadline: Option<Instant>,
}

/// A negative target model, never admission authority. Product geometry and
/// the advisory Native projection live only for this synchronous service pass.
struct RequestOccupiedRecoveryRegion {
    range: OffsetRange,
    owner: RelayPathInstance,
    model: RequestDataAckGapObservation,
    clocks: Option<RequestRecoveryClockIndex>,
}

/// One candidate for normal carrier repair Apply, not provisional queue intent.
pub(in crate::runtime) struct RequestPreparedRecoveryCandidate {
    pub(in crate::runtime) frame: Frame,
    pub(in crate::runtime) target: RelayPathInstance,
    pub(in crate::runtime) snapshot: PathSnapshot,
    pub(in crate::runtime) cause: RelaySendCause,
    pub(in crate::runtime) lane: TrafficClass,
    authority: PreparedCopyAuthority<RelayPathInstance>,
    plan: RequestMultipathPlan,
}

impl RequestPreparedRecoveryCandidate {
    pub(in crate::runtime) fn commit_with_current_native_shape<R>(
        &self,
        commands: &ReliablePathCommandSender,
        commit: impl FnOnce(Option<NativeCarrierSchedulingShapeSnapshot>) -> R,
    ) -> Option<R> {
        self.plan.commit_with_current_native_shape(commands, commit)
    }
}

#[derive(Default)]
pub(in crate::runtime) struct RequestPreparedRecoveryObservation {
    pub(in crate::runtime) candidate: Option<RequestPreparedRecoveryCandidate>,
    pub(in crate::runtime) next_deadline: Option<Instant>,
    /// Valid only under the Product guard that observed the retained ranges.
    /// A reported or credit-blocking head can still use a vacant output.
    covered_only: bool,
}

/// Immutable target authority captured by one completion-tail Decide step.
///
/// Apply may shrink the ranked frontier against this exact snapshot and
/// service headroom, but must not resample a replacement target before it
/// records the shared live-owner recovery interval.
#[derive(Debug, Clone, Copy)]
struct RequestCompletionTailTarget {
    identity: ClientReinjectionOutputIdentity,
    snapshot: PathSnapshot,
    service_limit_bytes: usize,
    recovery_interval: Duration,
}

#[derive(Debug, Clone, Copy, Default)]
struct RequestCompletionTailTargetObservation {
    target: Option<RequestCompletionTailTarget>,
    target_service_exhausted: bool,
    waiting_for_path_model_publication: bool,
}

#[derive(Debug)]
pub(in crate::runtime) struct RequestSenderService {
    multipath: RequestMultipathController,
    performance: MppPerformanceConfig,
    optional_reinjection: OptionalReinjectionLedger,
    live_owner_frontier_floor: LiveOwnerFrontierFloorEpoch,
    completion_tail_owner_fallback: LiveOwnerFallbackEpoch<RelayPathInstance>,
    #[cfg(test)]
    after_frame_reservation: RequestAfterFrameReservationHook,
}

/// One owner for request source, claimed bytes and exact output membership.
///
/// The relay still serializes this aggregate; it is not shared with writers
/// yet. Merged receive I/O and asynchronous open/close execution stay outside.
/// Keep queue/service/cache teardown before dropping output membership, as in
/// the previous independently declared actor fields. No mirrored admission
/// state is needed when the native-claim transaction moves into this owner.
pub(in crate::runtime) struct RequestProductState {
    pub(in crate::runtime) sender_queue: ReliableRelaySenderQueue,
    pub(in crate::runtime) sender: RequestSenderService,
    pub(in crate::runtime) send_stream: ReliableSendStream,
    pub(in crate::runtime) last_send_ack: AuthoritativeStreamAckSnapshot,
    pub(in crate::runtime) remotes: ReliableRelayRemoteSet,
    pub(in crate::runtime) prepared: RequestPreparedSource,
}

#[derive(Debug, Clone, Copy)]
pub(in crate::runtime) struct RelayRecvProgressSend {
    path: Option<PathSnapshot>,
    lane: TrafficClass,
    force_ack: bool,
    force_max_data: bool,
    max_data_offset: Option<u64>,
}

impl RelayRecvProgressSend {
    pub(in crate::runtime) fn new(
        path: Option<PathSnapshot>,
        lane: TrafficClass,
        force_max_data: bool,
        max_data_offset: u64,
    ) -> Self {
        Self {
            path,
            lane,
            force_ack: force_max_data,
            force_max_data,
            max_data_offset: Some(max_data_offset),
        }
    }

    #[cfg(test)]
    pub(in crate::runtime) fn max_data_offset(&self) -> Option<u64> {
        self.max_data_offset
    }

    pub(in crate::runtime) fn final_ack(path: Option<PathSnapshot>, lane: TrafficClass) -> Self {
        Self {
            path,
            lane,
            force_ack: true,
            // Once the final receive offset is contiguous, new receive credit
            // has no consumer and must not precede the terminal Data ACK.
            force_max_data: false,
            max_data_offset: None,
        }
    }

    pub(in crate::runtime) fn ack_only(path: Option<PathSnapshot>, lane: TrafficClass) -> Self {
        Self {
            path,
            lane,
            force_ack: true,
            force_max_data: false,
            max_data_offset: None,
        }
    }
}

impl RequestSenderService {
    #[cfg(test)]
    pub(in crate::runtime) fn new(stream_id: StreamId) -> Self {
        Self::new_with_performance(stream_id, MppPerformanceConfig::default())
    }

    pub(in crate::runtime) fn new_with_performance(
        stream_id: StreamId,
        performance: MppPerformanceConfig,
    ) -> Self {
        Self {
            multipath: RequestMultipathController::new(stream_id),
            performance,
            optional_reinjection: OptionalReinjectionLedger::default(),
            live_owner_frontier_floor: LiveOwnerFrontierFloorEpoch::default(),
            completion_tail_owner_fallback: LiveOwnerFallbackEpoch::default(),
            #[cfg(test)]
            after_frame_reservation: RequestAfterFrameReservationHook(None),
        }
    }

    #[cfg(test)]
    pub(in crate::runtime) fn set_after_frame_reservation_for_test(
        &mut self,
        hook: impl FnOnce() + Send + 'static,
    ) {
        self.after_frame_reservation = RequestAfterFrameReservationHook(Some(Box::new(hook)));
    }

    pub(in crate::runtime) fn completion_tail_owner_fallback_deadline(&self) -> Option<Instant> {
        self.completion_tail_owner_fallback.deadline()
    }

    /// Revalidate the retained owner's exact mark before delaying the queue.
    pub(in crate::runtime) fn queued_repair_hold_until(
        &self,
        context: &ClientPathContext,
        remotes: &ReliableRelayRemoteSet,
        range: OffsetRange,
        view: Option<&RequestRecoveryOwnershipView>,
        review: QueuedRepair,
    ) -> Option<Instant> {
        let (owner, mark, claimed_at) = self.multipath.original_custody_for_range(range, view)?;
        let interval = review.interval(owner.key.underlay, |_| {
            context.reliable_path_snapshot_for_instance(owner)
        })?;
        let stream = &remotes.paths.iter().find(|r| r.instance() == owner)?.stream;
        if !stream.product_admission_active() || self.multipath.path_is_stale(owner) {
            return None;
        }
        review.hold_until(
            owner.key.underlay,
            stream.carrier_custody(mark.instance)?,
            mark.fifo_end,
            claimed_at,
            interval,
        )
    }

    pub(in crate::runtime) fn fail_client_path_instance(
        &mut self,
        context: &ClientPathContext,
        remotes: &mut ReliableRelayRemoteSet,
        instance: RelayPathInstance,
    ) -> bool {
        remotes.fail_path_instance(context, instance)
    }

    #[cfg(test)]
    fn optional_reinjection_budget_remaining(&self, mux_limits: MuxLimits) -> usize {
        self.optional_reinjection
            .budget(
                sender_optional_reinjection_startup_floor_bytes(mux_limits),
                self.performance,
            )
            .remaining_bytes()
    }

    pub(in crate::runtime) fn live_owner_frontier_floor_ready(&self, observed_at: Instant) -> bool {
        self.live_owner_frontier_floor.attempt_ready(observed_at)
    }

    pub(in crate::runtime) fn live_owner_frontier_floor_deadline(&self) -> Option<Instant> {
        self.live_owner_frontier_floor.next_attempt_at()
    }

    pub(in crate::runtime) fn record_live_owner_frontier_floor_attempt(
        &mut self,
        observed_at: Instant,
        recovery_interval: Duration,
    ) {
        self.live_owner_frontier_floor
            .record_accepted_attempt(observed_at, recovery_interval);
    }

    pub(in crate::runtime) fn record_live_owner_data_ack_frontier_progress(
        &mut self,
        observed_at: Instant,
    ) {
        self.live_owner_frontier_floor
            .record_data_ack_progress(observed_at);
    }

    pub(in crate::runtime) fn enqueue_reinjection_frame_with_priority(
        &mut self,
        sender_queue: &mut ReliableRelaySenderQueue,
        frame: Frame,
        cause: RelaySendCause,
        critical_priority: bool,
    ) {
        debug_assert!(cause.is_reinjection());
        let payload_bytes = reliable_stream_frame_accounted_bytes(&frame);
        self.optional_reinjection.record_reinjection(payload_bytes);
        if critical_priority {
            sender_queue.push_critical_reinjection_with_cause(frame, cause);
        } else {
            sender_queue.push_reinjection_with_cause(frame, cause);
        }
    }

    #[cfg(test)]
    pub(in crate::runtime) fn enqueue_critical_reinjection_frame(
        &mut self,
        sender_queue: &mut ReliableRelaySenderQueue,
        frame: Frame,
        cause: RelaySendCause,
    ) {
        self.enqueue_reinjection_frame_with_priority(sender_queue, frame, cause, true);
    }

    #[cfg(test)]
    fn record_delivered_data_for_test(&mut self, bytes: usize) {
        self.record_delivered_data(bytes);
    }

    pub(in crate::runtime) fn record_delivered_data(&mut self, bytes: usize) {
        self.optional_reinjection.record_delivered_data(bytes);
    }

    #[cfg(test)]
    pub(in crate::runtime) fn record_reinjection_for_test(&mut self, bytes: usize) {
        self.optional_reinjection.record_reinjection(bytes);
    }

    /// Advances the complete request product-ACK transaction once.
    ///
    /// Unique mux bytes, every transmitted flight copy, and exact OriginalData
    /// evidence remain separate accounting domains across this composition.
    pub(in crate::runtime) fn apply_request_product_ack(
        &mut self,
        context: &ClientPathContext,
        remotes: &ReliableRelayRemoteSet,
        send_stream: &mut ReliableSendStream,
        ack: &ValidatedStreamAck,
    ) -> Result<RequestProductAckOutcome, StreamError> {
        #[cfg(feature = "lab-diagnostics")]
        let mux_started = Instant::now();
        let mux = send_stream.apply_validated_ack(ack)?;
        #[cfg(feature = "lab-diagnostics")]
        lab_perf_record("mux.apply_ack", mux_started.elapsed(), mux.released_bytes);
        if mux.released_bytes > 0 {
            self.record_delivered_data(mux.released_bytes);
        }
        let acked_at = Instant::now();
        let data_ack_release =
            self.multipath
                .apply_product_ack(context, remotes, ack.ranges(), acked_at);
        Ok(RequestProductAckOutcome {
            mux,
            data_ack_progress_paths: data_ack_release.data_ack_progress_paths,
            idle_original_data_instances: data_ack_release.idle_original_data_instances,
        })
    }

    pub(in crate::runtime) fn discard_unusable_tail_reinjections(
        &self,
        sender_queue: &mut ReliableRelaySenderQueue,
        context: &ClientPathContext,
        remotes: &ReliableRelayRemoteSet,
        lane: TrafficClass,
    ) -> usize {
        self.multipath
            .discard_unusable_tail_reinjections(sender_queue, context, remotes, lane)
    }

    pub(in crate::runtime) fn has_multipath_reinjection_alternative(
        &self,
        context: &ClientPathContext,
        remotes: &ReliableRelayRemoteSet,
        lane: TrafficClass,
    ) -> bool {
        self.multipath
            .owner_capable_instances(context, remotes, lane)
            .len()
            > 1
    }

    pub(in crate::runtime) fn discard_stale_bound_reinjections(
        &self,
        sender_queue: &mut ReliableRelaySenderQueue,
        remotes: &ReliableRelayRemoteSet,
    ) -> usize {
        self.multipath
            .discard_stale_bound_reinjections(sender_queue, remotes)
    }

    pub(in crate::runtime) fn mark_request_path_stale(
        &mut self,
        context: &ClientPathContext,
        remotes: &ReliableRelayRemoteSet,
        instance: RelayPathInstance,
        lane: TrafficClass,
    ) -> bool {
        if !self
            .multipath
            .has_reinjection_path(context, remotes, instance, lane)
        {
            return false;
        }
        self.multipath.mark_path_stale(instance)
    }

    #[cfg(test)]
    pub(in crate::runtime) fn request_path_is_stale(&self, instance: RelayPathInstance) -> bool {
        self.multipath.path_is_stale(instance)
    }

    pub(in crate::runtime) fn reliable_stream_source_admission(
        &self,
        context: &ClientPathContext,
        remotes: &ReliableRelayRemoteSet,
        lane: TrafficClass,
        payload_bytes: usize,
    ) -> ReliableStreamSourceAdmission {
        self.multipath
            .reliable_stream_source_admission(context, remotes, lane, payload_bytes)
    }

    pub(in crate::runtime) fn requalification_deadline(&self) -> Option<Instant> {
        self.multipath.requalification_deadline()
    }

    pub(in crate::runtime) fn earliest_reinjection_suppression_deadline(
        &self,
        remotes: &ReliableRelayRemoteSet,
    ) -> Option<Instant> {
        self.multipath
            .earliest_reinjection_suppression_deadline(remotes)
    }

    pub(in crate::runtime) fn reinjection_suppression_deadline_for_frame(
        &self,
        frame: &Frame,
        remotes: &ReliableRelayRemoteSet,
    ) -> Option<Instant> {
        self.multipath
            .reinjection_suppression_deadline_for_frame(frame, remotes)
    }

    #[cfg(test)]
    pub(in crate::runtime) fn accepted_reinjected_data_bytes_for_test(
        &self,
        instance: RelayPathInstance,
    ) -> usize {
        self.multipath.accepted_reinjected_data_bytes(instance)
    }

    #[cfg(test)]
    pub(in crate::runtime) fn count_scheduling_captures_for_test<T>(
        observe: impl FnOnce() -> T,
    ) -> (T, usize) {
        multipath::count_request_relay_scheduling_captures(observe)
    }

    #[cfg(test)]
    pub(in crate::runtime) fn request_reinjection_target_snapshot_for_test(
        &self,
        context: &ClientPathContext,
        remotes: &ReliableRelayRemoteSet,
        instance: RelayPathInstance,
    ) -> Option<PathSnapshot> {
        let path = remotes
            .paths
            .iter()
            .find(|path| path.instance() == instance)?;
        self.multipath
            .request_reinjection_target_snapshot(context, remotes, path)
    }

    pub(in crate::runtime) fn try_send_requalification_probe(
        &mut self,
        context: &ClientPathContext,
        remotes: &ReliableRelayRemoteSet,
        send_stream: &ReliableSendStream,
        lane: TrafficClass,
    ) -> Result<RequalificationAttempt<RelayPathInstance>, RuntimeError> {
        let budget = self.optional_reinjection.budget(
            sender_optional_reinjection_startup_floor_bytes(context.mux_limits),
            self.performance,
        );
        let minimum = sender_reinjection_minimum_useful_attempt_bytes(context.mux_limits);
        // Requalification normally consumes optional credit. Once exhausted,
        // one minimum quantum per exact stale interval remains critical
        // liveness authority and is still charged as debt.
        let byte_limit = minimum.min(budget.remaining_bytes().max(minimum));
        let attempt = self.multipath.try_enqueue_requalification_probe(
            context,
            remotes,
            send_stream,
            lane,
            byte_limit,
        )?;
        if let Some(bytes) = attempt.published_payload_bytes() {
            self.optional_reinjection.record_reinjection(bytes);
        }
        Ok(attempt)
    }

    pub(in crate::runtime) fn acknowledge_requalification_probe(
        &mut self,
        instance: RelayPathInstance,
        probe_id: u64,
        offset: u64,
        payload_bytes: u32,
    ) -> bool {
        self.multipath.acknowledge_requalification_probe(
            instance,
            StreamRequalificationProbe {
                id: probe_id,
                offset,
                payload_bytes,
            },
        )
    }

    pub(in crate::runtime) fn unacked_original_paths_for_gaps(
        &self,
        remotes: &ReliableRelayRemoteSet,
        gaps: &[OffsetRange],
    ) -> smallvec::SmallVec<[RelayPathInstance; 4]> {
        self.multipath
            .unacked_original_paths_for_gaps(remotes, gaps)
    }

    pub(in crate::runtime) fn request_path_has_reinjection_path(
        &self,
        context: &ClientPathContext,
        remotes: &ReliableRelayRemoteSet,
        candidate: RelayPathInstance,
        lane: TrafficClass,
    ) -> bool {
        self.multipath
            .has_reinjection_path(context, remotes, candidate, lane)
    }

    pub(in crate::runtime) fn release_all(&mut self, context: &ClientPathContext) {
        self.multipath.release_all(context);
    }

    #[cfg(test)]
    pub(in crate::runtime) fn record_original_frame_for_test(
        &mut self,
        instance: RelayPathInstance,
        frame: &Frame,
    ) {
        self.multipath
            .record_original_frame_for_test(instance, frame);
    }

    #[cfg(test)]
    pub(in crate::runtime) fn record_reinjected_frame_for_test(
        &mut self,
        instance: RelayPathInstance,
        frame: &Frame,
    ) {
        self.multipath
            .record_reinjected_frame_for_test(instance, frame);
    }

    pub(in crate::runtime) fn send_control_frame(
        &mut self,
        context: &ClientPathContext,
        remotes: &mut ReliableRelayRemoteSet,
        frame: Frame,
        cause: RelaySendCause,
    ) -> Result<RelaySendOutcome, RuntimeError> {
        debug_assert!(!cause.is_reinjection());
        self.send_frame(context, remotes, frame, cause, None)
    }

    #[allow(clippy::too_many_arguments)]
    #[cfg(test)]
    pub(in crate::runtime) fn data_ack_gap_reinjection_model(
        &self,
        context: &ClientPathContext,
        remotes: &ReliableRelayRemoteSet,
        send_stream: &ReliableSendStream,
        sender_queue: &ReliableRelaySenderQueue,
        normalized_ranges: &[OffsetRange],
        preview_limit: usize,
        lane: TrafficClass,
    ) -> RequestDataAckGapObservation {
        let ownership = self
            .multipath
            .recovery_ownership_view(normalized_ranges.last().map_or(0, |range| range.end));
        let recovery_observation = OnceCell::new();
        self.data_ack_gap_reinjection_model_from_view(
            context,
            remotes,
            send_stream,
            sender_queue,
            normalized_ranges,
            preview_limit,
            lane,
            &ownership,
            &recovery_observation,
        )
    }

    #[allow(clippy::too_many_arguments)]
    fn data_ack_gap_reinjection_model_from_view(
        &self,
        context: &ClientPathContext,
        remotes: &ReliableRelayRemoteSet,
        send_stream: &ReliableSendStream,
        sender_queue: &ReliableRelaySenderQueue,
        normalized_ranges: &[OffsetRange],
        preview_limit: usize,
        lane: TrafficClass,
        ownership: &RequestRecoveryOwnershipView,
        recovery_observation: &OnceCell<RequestRecoveryBatchObservation>,
    ) -> RequestDataAckGapObservation {
        #[cfg(test)]
        RECOVERY_MODEL_WORK.with(|work| {
            let (models, reused) = work.get();
            work.set((models + 1, reused));
        });
        let Some((frontier, horizon)) = first_proven_ack_gap(normalized_ranges) else {
            return RequestDataAckGapObservation::default();
        };
        let owner_capable_instances = self
            .multipath
            .owner_capable_instances(context, remotes, lane);
        // Ownership survives loss of scheduling eligibility. In particular,
        // an attached copy keeps its exact byte slot after suppression expires.
        let attached_instances = remotes.path_instances();
        let Some(uniform_frontier) = ownership.uniform_frontier(
            OffsetRange {
                start: frontier,
                end: horizon,
            },
            &attached_instances,
        ) else {
            return RequestDataAckGapObservation::default();
        };
        if uniform_frontier.owners.len() != 1
            || !owner_capable_instances.contains(&uniform_frontier.owners[0])
        {
            return RequestDataAckGapObservation::default();
        }
        let uniform_frontier_extent_bytes =
            flight_interval_bytes(uniform_frontier.range.start, uniform_frontier.range.end);
        let scoring_payload_bytes = preview_limit.min(uniform_frontier_extent_bytes);
        if scoring_payload_bytes == 0 {
            return RequestDataAckGapObservation::default();
        }
        let scoring_range = OffsetRange {
            start: frontier,
            end: frontier.saturating_add(scoring_payload_bytes as u64),
        };
        // The ownership view already proves constant attached owner/copy sets
        // over this scored prefix. Target selection consumes avoidance only by
        // membership; ranking and live enqueue checks still happen below. Its
        // single Original owner's remaining sweep metadata is the latest exact
        // assignment timestamp, read from this same current ledger/view.
        #[cfg(test)]
        let reuse_geometry = !FORCE_CANONICAL_OCCUPIED_RECOVERY.with(std::cell::Cell::get);
        #[cfg(not(test))]
        let reuse_geometry = true;
        let uniform_assignments = reuse_geometry
            .then(|| {
                self.multipath.latest_original_assignment_in_view(
                    scoring_range,
                    uniform_frontier.owners[0],
                    ownership,
                )
            })
            .flatten()
            .map(|at| [(uniform_frontier.owners[0], at)]);
        let scoring_frontier = if uniform_assignments.is_none() {
            let Some(frontier) = self.multipath.live_owner_uniform_frontier_in_view(
                scoring_range,
                &attached_instances,
                ownership,
            ) else {
                return RequestDataAckGapObservation::default();
            };
            if frontier.range != scoring_range
                || frontier.owners != uniform_frontier.owners
                // Invalid views retain the canonical proof and its ordering.
                || frontier.avoid.len() != uniform_frontier.avoid.len()
                || !frontier
                    .avoid
                    .iter()
                    .all(|instance| uniform_frontier.avoid.contains(instance))
            {
                return RequestDataAckGapObservation::default();
            }
            Some(frontier)
        } else {
            None
        };
        let (scoring_avoid, owner_assignments) = match &uniform_assignments {
            Some(assignments) => (uniform_frontier.avoid.as_slice(), assignments.as_slice()),
            None => {
                let frontier = scoring_frontier.as_ref().expect("canonical fallback above");
                (
                    frontier.avoid.as_slice(),
                    frontier.owner_assignments.as_slice(),
                )
            }
        };
        let Some(scoring_frames) =
            exact_contiguous_retransmission_frames(send_stream, scoring_range)
        else {
            return RequestDataAckGapObservation::default();
        };
        let preview = scoring_frames
            .first()
            .expect("non-empty exact cache prefix");
        let mut model = self
            .multipath
            .data_ack_gap_reinjection_service_model_for_extent(
                context,
                remotes,
                preview,
                lane,
                sender_queue,
                send_stream.reinjection_bytes(),
                context.mux_limits,
                scoring_payload_bytes,
                scoring_avoid,
                recovery_observation,
                ownership,
            );
        let exact_owner = uniform_frontier.owners[0];
        let owner_snapshot = model.original_path_timing;
        let owner_recovery_timing =
            reliable_data_ack_gap_timing_for_assignments(owner_assignments, |instance| {
                (
                    instance.key.underlay,
                    (instance == exact_owner)
                        .then_some(owner_snapshot)
                        .flatten(),
                )
            });
        if model
            .reinjection_target
            .is_some_and(|(target, _)| uniform_frontier.avoid.contains(&target.instance))
        {
            return RequestDataAckGapObservation::default();
        }
        model.original_assignment_at = owner_assignments.iter().map(|(_, sent_at)| *sent_at).max();
        model.uniform_frontier_extent_bytes = uniform_frontier_extent_bytes;
        model.owner_recovery_timing = owner_recovery_timing;
        model
    }

    /// First offer a covered, matured frontier when unique assignment credit
    /// is exhausted or the receiver explicitly reports that exact missing head.
    /// If it cannot be offered, retain normal uncovered service.
    /// The caller captures Native outside Product. The final query and queue
    /// reservation share one Product guard, under the selected Native fence
    /// when that output has a separate Native authority.
    /// Single-owner fast check for steady-state Throughput TCP recovery,
    /// avoiding an N-path `observe_prepared_recovery_from_inputs` health scan
    /// when the headmost retained flight is unmature and has no ACK gap.
    /// Returns `None` whenever canonical N-path discovery is needed.
    #[allow(clippy::too_many_arguments)]
    fn fast_unmature_tcp_recovery_check(
        &mut self,
        context: &ClientPathContext,
        remotes: &ReliableRelayRemoteSet,
        send_stream: &ReliableSendStream,
        sender_queue: &ReliableRelaySenderQueue,
        authoritative_ack: &AuthoritativeStreamAckSnapshot,
        lane: TrafficClass,
        live: &[RelayPathInstance],
        mut range: OffsetRange,
        mut next_deadline: Option<Instant>,
        observed_at: Instant,
    ) -> Option<RequestPreparedRecoveryObservation> {
        if lane != TrafficClass::Throughput
            || !authoritative_ack.gaps().is_empty()
            || send_stream.next_offset() == send_stream.peer_max_offset()
            || send_stream.reinjection_bytes() == 0
            || context.mux_limits.max_repair_bytes == 0
            || context.mux_limits.max_path_flight_bytes == 0
        {
            return None;
        }
        for queued in sender_queue.queued_reinjection_ranges() {
            if queued.start <= range.start && queued.end > range.start {
                return Some(RequestPreparedRecoveryObservation {
                    candidate: None,
                    next_deadline,
                    covered_only: false,
                });
            }
            if queued.start > range.start {
                range.end = range.end.min(queued.start);
            }
        }
        if flight_interval_bytes(range.start, range.end)
            > crate::model::capacity::PATH_OPEN_SCORE_BYTES
        {
            return None;
        }
        let boundary = self
            .multipath
            .recovery_service_boundaries(&[range])
            .into_iter()
            .find(|end| *end > range.start)
            .unwrap_or(range.end);
        let mut cached_owner: Option<(RelayPathInstance, Option<PathSnapshot>)> = None;
        loop {
            let frontier = self.multipath.live_owner_uniform_frontier(range, live)?;
            if frontier.owners.len() != 1 {
                return None;
            }
            let owner = frontier.owners[0];
            if owner.key.underlay != UnderlayProtocol::Tcp {
                return None;
            }
            let owner_timing = match cached_owner {
                Some((id, snap)) if id == owner => snap,
                _ => {
                    let snap = self
                        .multipath
                        .single_tcp_recovery_owner_snapshot(context, remotes, owner);
                    cached_owner = Some((owner, snap));
                    snap
                }
            };
            let scored = frontier.range;
            let (timing, custody_mark) = self
                .multipath
                .observe_original_recovery_clock_for_range(scored, |_| owner_timing)?;
            let owner_custody = custody_mark
                .filter(|mark| mark.instance == owner.path_instance_id)
                .and_then(|mark| {
                    remotes
                        .paths
                        .iter()
                        .find(|remote| remote.instance() == owner)?
                        .stream
                        .carrier_custody(mark.instance)?
                        .project(
                            timing.assignment_at,
                            mark.fifo_end,
                            reliable_data_retransmission_interval(
                                Some(owner.key.underlay),
                                owner_timing,
                            ),
                            observed_at,
                        )
                });
            let effective_custody = owner_custody.filter(|custody| {
                ordered_custody_bulk_regime(lane, sender_queue.data_bytes())
                    || !matches!(custody, OrderedCarrierCustody::Progressing { .. })
            });
            let fast_deadline = match effective_custody {
                None | Some(OrderedCarrierCustody::Stalled) => Some(timing.fallback_at),
                Some(OrderedCarrierCustody::Advancing { until }) => Some(until),
                Some(OrderedCarrierCustody::Delivered) => Some(
                    timing
                        .fallback_at
                        .checked_add(
                            timing
                                .fallback_at
                                .saturating_duration_since(timing.assignment_at),
                        )
                        .unwrap_or(timing.fallback_at),
                ),
                Some(OrderedCarrierCustody::Progressing { lapses_at, .. })
                    if sender_queue.data_bytes() > 0 =>
                {
                    Some(timing.fallback_at.min(lapses_at))
                }
                Some(OrderedCarrierCustody::Progressing { .. }) => None,
            }?;
            if fast_deadline <= observed_at {
                return None;
            }
            next_deadline = Some(next_deadline.map_or(fast_deadline, |old| old.min(fast_deadline)));
            if boundary < scored.end {
                range.end = boundary;
                continue;
            }
            return Some(RequestPreparedRecoveryObservation {
                candidate: None,
                next_deadline,
                covered_only: false,
            });
        }
    }

    #[allow(clippy::too_many_arguments)]
    fn next_prepared_recovery(
        &mut self,
        context: &ClientPathContext,
        remotes: &ReliableRelayRemoteSet,
        send_stream: &ReliableSendStream,
        sender_queue: &ReliableRelaySenderQueue,
        authoritative_ack: &AuthoritativeStreamAckSnapshot,
        lane: TrafficClass,
        inputs: &RequestRelayNativeInputs,
        ready: &[RelayPathInstance],
        observed_at: Instant,
    ) -> RequestPreparedRecoveryObservation {
        self.next_prepared_recovery_with_custody(
            context,
            remotes,
            send_stream,
            sender_queue,
            authoritative_ack,
            lane,
            inputs,
            ready,
            observed_at,
            false,
        )
    }

    /// Revalidates prepared recovery inside `ControllerActivationFence` using
    /// only pre-fence cached carrier custody so Quinn `conn.state` is never
    /// acquired beneath Product/fence locks.
    #[allow(clippy::too_many_arguments)]
    fn next_prepared_recovery_cached(
        &mut self,
        context: &ClientPathContext,
        remotes: &ReliableRelayRemoteSet,
        send_stream: &ReliableSendStream,
        sender_queue: &ReliableRelaySenderQueue,
        authoritative_ack: &AuthoritativeStreamAckSnapshot,
        lane: TrafficClass,
        inputs: &RequestRelayNativeInputs,
        ready: &[RelayPathInstance],
        observed_at: Instant,
    ) -> RequestPreparedRecoveryObservation {
        self.next_prepared_recovery_with_custody(
            context,
            remotes,
            send_stream,
            sender_queue,
            authoritative_ack,
            lane,
            inputs,
            ready,
            observed_at,
            true,
        )
    }

    #[allow(clippy::too_many_arguments)]
    fn next_prepared_recovery_with_custody(
        &mut self,
        context: &ClientPathContext,
        remotes: &ReliableRelayRemoteSet,
        send_stream: &ReliableSendStream,
        sender_queue: &ReliableRelaySenderQueue,
        authoritative_ack: &AuthoritativeStreamAckSnapshot,
        lane: TrafficClass,
        inputs: &RequestRelayNativeInputs,
        ready: &[RelayPathInstance],
        observed_at: Instant,
        use_cached_custody: bool,
    ) -> RequestPreparedRecoveryObservation {
        let live = remotes.path_instances();
        let (covered, next_deadline) = self.multipath.live_copy_coverage(&live, observed_at);
        let mut result = RequestPreparedRecoveryObservation {
            candidate: None,
            next_deadline,
            covered_only: false,
        };
        let scope = OffsetRange {
            start: send_stream.data_ack_frontier(),
            end: send_stream.next_offset(),
        };
        let first_retained = send_stream.first_retained_range_in_scope(scope);
        let exceptional_head = send_stream.next_offset() == send_stream.peer_max_offset()
            || authoritative_ack.reports_frontier(send_stream);
        if exceptional_head
            && let Some(range) = first_retained.filter(|range| {
                range.start == send_stream.data_ack_frontier()
                    && covered
                        .iter()
                        .any(|copy| copy.start <= range.start && copy.end > range.start)
            })
        {
            let exceptional = self.prepared_recovery_for_range(
                context,
                remotes,
                send_stream,
                sender_queue,
                authoritative_ack,
                lane,
                inputs,
                ready,
                observed_at,
                range,
                true,
                use_cached_custody,
            );
            result.next_deadline = result
                .next_deadline
                .into_iter()
                .chain(exceptional.next_deadline)
                .min();
            if exceptional.candidate.is_some() {
                result.candidate = exceptional.candidate;
                return result;
            }
        }
        let Some(range) = send_stream.first_retained_range_not_covered(scope, &covered) else {
            result.covered_only = !exceptional_head
                && first_retained.is_some()
                && next_deadline.is_some()
                && sender_queue.is_empty();
            return result;
        };
        if !exceptional_head
            && let Some(fast) = self.fast_unmature_tcp_recovery_check(
                context,
                remotes,
                send_stream,
                sender_queue,
                authoritative_ack,
                lane,
                &live,
                range,
                next_deadline,
                observed_at,
            )
        {
            return fast;
        }
        let ordinary = self.prepared_recovery_for_range(
            context,
            remotes,
            send_stream,
            sender_queue,
            authoritative_ack,
            lane,
            inputs,
            ready,
            observed_at,
            range,
            false,
            use_cached_custody,
        );
        result.candidate = ordinary.candidate;
        result.next_deadline = result
            .next_deadline
            .into_iter()
            .chain(ordinary.next_deadline)
            .min();
        result
    }

    /// One exact range query from the same captured Native observation. An
    /// exceptional range cannot borrow the normal early-completion authority.
    #[allow(clippy::too_many_arguments)]
    fn prepared_recovery_for_range(
        &mut self,
        context: &ClientPathContext,
        remotes: &ReliableRelayRemoteSet,
        send_stream: &ReliableSendStream,
        sender_queue: &ReliableRelaySenderQueue,
        authoritative_ack: &AuthoritativeStreamAckSnapshot,
        lane: TrafficClass,
        inputs: &RequestRelayNativeInputs,
        ready: &[RelayPathInstance],
        observed_at: Instant,
        mut range: OffsetRange,
        credit_frontier: bool,
        use_cached_custody: bool,
    ) -> RequestPreparedRecoveryObservation {
        let live = remotes.path_instances();
        let mut result = RequestPreparedRecoveryObservation::default();
        for queued in sender_queue.queued_reinjection_ranges() {
            if queued.start <= range.start && queued.end > range.start {
                return result;
            }
            if queued.start > range.start {
                range.end = range.end.min(queued.start);
            }
        }
        if let Some(gap) = authoritative_ack
            .gaps()
            .iter()
            .find(|gap| gap.start <= range.start && gap.end > range.start)
        {
            range.end = range.end.min(gap.end);
        }
        let Some(observation) = self
            .multipath
            .observe_prepared_recovery_from_inputs(context, remotes, lane, inputs)
        else {
            return result;
        };
        let selection_quantum = observation
            .paths
            .iter()
            .filter(|path| ready.contains(&path.instance))
            .filter_map(|path| path.shared_snapshot)
            .map(|snapshot| {
                adaptive_reliable_relay_reinjection_bytes(Some(snapshot), lane, context.mux_limits)
            })
            .max()
            .unwrap_or(0);
        let selection_quantum = reliable_live_frontier_reinjection_limit_bytes(
            selection_quantum,
            selection_quantum,
            flight_interval_bytes(range.start, range.end),
            send_stream.reinjection_bytes(),
            context.mux_limits,
        );
        if selection_quantum == 0 {
            return result;
        }
        range.end = range
            .end
            .min(range.start.saturating_add(selection_quantum as u64));
        let boundary = self
            .multipath
            .recovery_service_boundaries(&[range])
            .into_iter()
            .find(|end| *end > range.start)
            .unwrap_or(range.end);
        loop {
            let Some(frontier) = self.multipath.live_owner_uniform_frontier(range, &live) else {
                return result;
            };
            if frontier.owners.len() != 1 {
                return result;
            }
            let scored = frontier.range;
            let proven = authoritative_ack
                .gaps()
                .iter()
                .any(|gap| gap.start <= scored.start && gap.end >= scored.end);
            let owner = frontier.owners[0];
            let bulk = ordered_custody_bulk_regime(lane, sender_queue.data_bytes());
            let credited = bulk && send_stream.send_credit_bytes() > 0;
            let live_native =
                owner.key.underlay != UnderlayProtocol::Udp || !self.multipath.path_is_stale(owner);
            let owner_position = |mark: OrderedCarrierCustodyMark| {
                if credit_frontier || !live_native || mark.instance != owner.path_instance_id {
                    return None;
                }
                let stream = &remotes.paths.iter().find(|r| r.instance() == owner)?.stream;
                if owner.key.underlay == UnderlayProtocol::Udp && !stream.product_admission_active()
                {
                    return None;
                }
                let custody = if use_cached_custody {
                    stream.cached_carrier_custody(mark.instance)?
                } else {
                    stream.carrier_custody(mark.instance)?
                };
                Some((custody, mark.fifo_end))
            };
            // Fast path for steady-state bulk without an ACK gap: check the
            // owner recovery clock and custody before extracting frames or
            // scoring all alternate targets.
            if !proven && !credit_frontier && lane == TrafficClass::Throughput {
                let owner_timing = self
                    .multipath
                    .request_reinjection_target_snapshot_from_observation(&observation, owner);
                let Some((timing, custody_mark)) = self
                    .multipath
                    .observe_original_recovery_clock_for_range(scored, |_| owner_timing)
                else {
                    return result;
                };
                let interval =
                    reliable_data_retransmission_interval(Some(owner.key.underlay), owner_timing);
                let projected = custody_mark
                    .and_then(owner_position)
                    .and_then(|(fifo, end)| {
                        fifo.recovery_state(
                            timing.assignment_at,
                            end,
                            interval,
                            observed_at,
                            credited.then_some(timing.fallback_at),
                        )
                    });
                let deadline =
                    crate::runtime::path::custody::CarrierCustody::unreported_bulk_deadline(
                        timing,
                        projected,
                        sender_queue.data_bytes(),
                        observed_at,
                    );
                if deadline > observed_at {
                    result.next_deadline = Some(
                        result
                            .next_deadline
                            .map_or(deadline, |old| old.min(deadline)),
                    );
                    if boundary < scored.end {
                        range.end = boundary;
                        continue;
                    }
                    return result;
                }
            }
            let Some(frames) = exact_contiguous_retransmission_frames(send_stream, scored) else {
                return result;
            };
            let preview = &frames[0];
            let mut avoid = frontier.avoid.clone();
            avoid.extend(
                live.iter()
                    .copied()
                    .filter(|instance| !ready.contains(instance)),
            );
            let mut model = self
                .multipath
                .data_ack_gap_reinjection_model_from_observation(
                    context,
                    remotes,
                    preview,
                    lane,
                    flight_interval_bytes(scored.start, scored.end),
                    Some((
                        sender_queue,
                        send_stream.reinjection_bytes(),
                        context.mux_limits,
                    )),
                    &avoid,
                    &observation,
                );
            let Some((timing, custody_mark)) = self
                .multipath
                .observe_original_recovery_clock_for_range(scored, |_| model.original_path_timing)
            else {
                return result;
            };
            // The ordered owner's custody says whether in-transit bytes need
            // repair; a later ACK behind a progressing FIFO is reordering.
            // In the bulk regime a copy displaces this stream's own fresh
            // data, so progressing custody is the authority. A short or
            // completing transfer keeps the time-threshold race unless the
            // owner has delivered or stalled. Credit-frontier repair keeps
            // its own fallback authority.
            let owner_fifo = custody_mark.and_then(owner_position);
            let interval = reliable_data_retransmission_interval(
                Some(owner.key.underlay),
                model.original_path_timing,
            );
            let owner_custody = owner_fifo.and_then(|(fifo, end)| {
                fifo.recovery_state(
                    timing.assignment_at,
                    end,
                    interval,
                    observed_at,
                    credited.then_some(timing.fallback_at),
                )
            });
            let effective_custody = owner_custody.filter(|custody| {
                bulk || !matches!(custody, OrderedCarrierCustody::Progressing { .. })
            });
            let deadline = match effective_custody {
                Some(custody) => {
                    // An ordered alternate queues the copy behind its own FIFO,
                    // as an exact owner's projection does: compare like with
                    // like. A TCP owner keeps the scheduler's estimate.
                    let completion = match (custody, model.reinjection_target) {
                        (OrderedCarrierCustody::Progressing { .. }, Some((target, _)))
                            if ordered_custody_owns_repair(owner.key.underlay) =>
                        {
                            remotes
                                .paths
                                .iter()
                                .find(|remote| remote.instance() == target.instance)
                                .and_then(|remote| {
                                    if use_cached_custody {
                                        remote.stream.cached_carrier_custody(
                                            target.instance.path_instance_id,
                                        )
                                    } else {
                                        remote
                                            .stream
                                            .carrier_custody(target.instance.path_instance_id)
                                    }
                                })
                                .and_then(|fifo| {
                                    fifo.append_completion(flight_interval_bytes(
                                        scored.start,
                                        scored.end,
                                    )
                                        as u64)
                                })
                                .zip(model.reinjection_completion)
                                .map(|(fifo, eta)| fifo.max(eta))
                                .or(model.reinjection_completion)
                        }
                        _ => model.reinjection_completion,
                    };
                    timing.custody_deadline(completion, custody, proven, observed_at)
                }
                None if proven && !credit_frontier => timing
                    .target_deadline(
                        model.reinjection_completion,
                        model.owner_completion,
                        observed_at,
                    )
                    .unwrap_or(timing.fallback_at),
                None => timing.fallback_at,
            };
            if deadline > observed_at {
                result.next_deadline = Some(
                    result
                        .next_deadline
                        .map_or(deadline, |old| old.min(deadline)),
                );
            }
            // The incumbent has already proved its service. A trial
            // still needs native loss before risking its only receipt.
            let mut head_race = None;
            if !credit_frontier
                && proven
                && deadline > observed_at
                && lane == TrafficClass::Throughput
                && scored.start == send_stream.data_ack_frontier()
                && let Some((fifo, end)) = owner_fifo
                && let Some(qualified) = self.multipath.active_product_qualification(owner)
                && let Some(valid_until) = (match (qualified, owner.key.underlay) {
                    (true, UnderlayProtocol::Udp) => Some(deadline),
                    (true, UnderlayProtocol::Tcp) => None,
                    (false, _) => fifo.repair_exposure(end, interval, observed_at),
                })
                && let Some((target, snapshot)) = model.reinjection_target
                && let Some(full) = model.reinjection_completion
                && !model.target_service_exhausted
                && ready.contains(&target.instance)
                && self.multipath.active_product_qualification(target.instance) == Some(true)
                && !snapshot.policy.expensive
                && !crate::scheduler::path_is_backup(snapshot)
                && remotes
                    .paths
                    .iter()
                    .any(|p| p.instance() == owner && p.stream.product_admission_active())
                && let Some(raw) = self.multipath.raw_uncopied_prefix(scored)
            {
                // A request Apply sends one actual retained frame. Never
                // borrow a wider price or a spent assignment's earlier clock.
                let first = crate::protocol::frame::reliable_stream_frame_extent(preview)
                    .expect("exact retained request")
                    .1;
                let clipped = boundary.min(raw.end).min(first);
                if clipped < scored.end {
                    range.end = clipped;
                    continue;
                }
                let window = if qualified {
                    model.original_path_timing.and_then(|path| {
                        fifo.delayed_native_head(end, timing, path, full, deadline, observed_at)
                    })
                } else {
                    reported_head_window(
                        timing,
                        model.owner_completion,
                        effective_custody,
                        owner_custody,
                        Duration::ZERO,
                        full,
                        observed_at,
                    )
                };
                match window {
                    Some(ReportedHeadRace::Ready { expires_at }) => {
                        head_race = Some((expires_at.min(valid_until), qualified));
                    }
                    Some(ReportedHeadRace::Pending { ready_at }) if ready_at < valid_until => {
                        result.next_deadline =
                            Some(result.next_deadline.map_or(ready_at, |d| d.min(ready_at)));
                    }
                    _ => {}
                }
            }
            let early_prefix =
                (!credit_frontier && deadline > observed_at && lane == TrafficClass::Latency)
                    .then(|| self.multipath.raw_uncopied_prefix(scored))
                    .flatten();
            let early_completion_copy = early_prefix.is_some();
            if let Some(prefix) = early_prefix {
                if prefix.end < scored.end {
                    // Rank the actual uncopied extent, not a larger range
                    // containing bytes whose completion opportunity is spent.
                    range.end = prefix.end;
                    continue;
                }
            } else if deadline > observed_at && head_race.is_none() {
                if boundary < scored.end {
                    range.end = boundary;
                    continue;
                }
                return result;
            }
            if early_completion_copy {
                // Keep the normal owner clock/deadline above. Only this
                // separately bounded completion authority may use a current
                // startup-prior target, projected from the SAME Native inputs.
                model = self
                    .multipath
                    .prepared_completion_reinjection_model_from_observation(
                        context,
                        remotes,
                        preview,
                        lane,
                        flight_interval_bytes(scored.start, scored.end),
                        Some((
                            sender_queue,
                            send_stream.reinjection_bytes(),
                            context.mux_limits,
                        )),
                        &avoid,
                        &observation,
                    );
            }
            let Some((target, snapshot)) = model.reinjection_target else {
                return result;
            };
            if !ready.contains(&target.instance) || model.target_service_exhausted {
                return result;
            }
            let target_service = reliable_reinjection_service_limit_bytes(
                ReliableReinjectionTargetWork::new(
                    Some(snapshot),
                    sender_queue.request_target_queued_reinjection_bytes(target.instance, false),
                    model.reinjection_target_flight_bytes,
                ),
                send_stream.reinjection_bytes(),
                context.mux_limits,
            );
            let extent = reliable_live_frontier_reinjection_limit_bytes(
                adaptive_reliable_relay_reinjection_bytes(Some(snapshot), lane, context.mux_limits),
                selection_quantum,
                flight_interval_bytes(scored.start, scored.end),
                send_stream.reinjection_bytes(),
                context.mux_limits,
            )
            .min(target_service);
            if extent == 0 {
                return result;
            }
            let Some(frames) = exact_contiguous_retransmission_frames(
                send_stream,
                OffsetRange {
                    start: scored.start,
                    end: scored.start.saturating_add(extent as u64),
                },
            ) else {
                return result;
            };
            // A carrier Apply owns one real frame; another cache fragment is
            // selected again only after this one's accepted occupancy commits.
            let frame = frames[0].clone();
            let cause = if proven && !early_completion_copy {
                RelaySendCause::persistent_client_ack_gap_reinjection(target, snapshot)
            } else {
                RelaySendCause::CompletionTailReinjection(target)
            };
            let Ok(plan) = self.multipath.prepared_recovery_plan_from_observation(
                &observation,
                target.instance,
                lane,
            ) else {
                return result;
            };
            let authority = if credit_frontier {
                let (start, end, _) = crate::protocol::frame::reliable_stream_frame_extent(&frame)
                    .expect("recovery frame has a positive retained extent");
                let range = OffsetRange { start, end };
                let Some(exact) = self.multipath.live_owner_uniform_frontier(range, &live) else {
                    return result;
                };
                if exact.range != range || exact.owners.len() != 1 {
                    return result;
                }
                let reported_gap = if send_stream.next_offset() == send_stream.peer_max_offset() {
                    None
                } else {
                    let Some(proof) = authoritative_ack.prove_frontier_gap(send_stream, range)
                    else {
                        return result;
                    };
                    Some(proof)
                };
                PreparedCopyAuthority::CreditFrontier(CreditFrontierProof {
                    range,
                    owner: exact.owners[0],
                    owner_assignments: exact.owner_assignments,
                    fallback_at: timing.fallback_at,
                    reported_gap,
                })
            } else if early_completion_copy {
                PreparedCopyAuthority::LatencyCompletion
            } else if let Some((expires_at, owner_qualified)) = head_race {
                let (start, end, _) = crate::protocol::frame::reliable_stream_frame_extent(&frame)
                    .expect("retained request frame");
                let Some(gap) =
                    authoritative_ack.prove_frontier_gap(send_stream, OffsetRange { start, end })
                else {
                    return result;
                };
                PreparedCopyAuthority::ReportedHead {
                    gap,
                    owner,
                    owner_qualified,
                    assignment_at: timing.assignment_at,
                    expires_at,
                }
            } else {
                PreparedCopyAuthority::Due
            };
            result.candidate = Some(RequestPreparedRecoveryCandidate {
                frame,
                target: target.instance,
                snapshot,
                cause,
                lane,
                authority,
                plan,
            });
            return result;
        }
    }

    /// Normal repair queue Apply using the caller-held Native -> Product fence.
    /// No Native read, source conversion, or private future repair payload.
    #[allow(clippy::too_many_arguments)]
    pub(super) fn commit_prepared_recovery(
        &mut self,
        context: &ClientPathContext,
        remotes: &mut ReliableRelayRemoteSet,
        send_stream: &ReliableSendStream,
        sender_queue: &ReliableRelaySenderQueue,
        candidate: &RequestPreparedRecoveryCandidate,
        ready: &ReliableWriterReadyGuard,
        shape: Option<NativeCarrierSchedulingShapeSnapshot>,
    ) -> Result<Instant, RuntimeError> {
        let target = candidate.target;
        if ready.receipt().instance() != target.path_instance_id
            || !ready.receipt().is_current()
            || !candidate.plan.supplied_native_shape_matches(shape)
            || !candidate
                .plan
                .target_retains_exact_eligibility(context, candidate.lane)
            || self
                .multipath
                .reinjection_avoid_instances(&candidate.frame, candidate.cause, remotes)
                .contains(&target)
            || sender_queue.has_queued_reinjection_overlap(&candidate.frame)
            || (candidate.authority.credit_frontier().is_none()
                && self
                    .reinjection_suppression_deadline_for_frame(&candidate.frame, remotes)
                    .is_some())
        {
            return Err(RuntimeError::SenderServiceBlocked);
        }
        let Some((start, end, payload_bytes)) =
            crate::protocol::frame::reliable_stream_frame_extent(&candidate.frame)
        else {
            return Err(RuntimeError::SenderServiceBlocked);
        };
        if let Some(proof) = candidate.authority.credit_frontier() {
            let range = OffsetRange { start, end };
            let frontier = self
                .multipath
                .live_owner_uniform_frontier(range, &remotes.path_instances());
            if range != proof.range
                || start != send_stream.data_ack_frontier()
                || proof.reported_gap.map_or_else(
                    || send_stream.next_offset() != send_stream.peer_max_offset(),
                    |gap| !gap.matches_frontier(send_stream, range),
                )
                || Instant::now() < proof.fallback_at
                || frontier.is_none_or(|frontier| {
                    frontier.range != range
                        || frontier.owners.as_slice() != [proof.owner]
                        || frontier.owner_assignments != proof.owner_assignments
                        || frontier.avoid.contains(&target)
                })
            {
                return Err(RuntimeError::SenderServiceBlocked);
            }
        }
        if let Some(lane) = candidate.authority.early_lane() {
            let range = OffsetRange { start, end };
            let Some(frontier) = self
                .multipath
                .live_owner_uniform_frontier(range, &remotes.path_instances())
            else {
                return Err(RuntimeError::SenderServiceBlocked);
            };
            if candidate.lane != lane
                || self.multipath.raw_uncopied_prefix(range) != Some(range)
                || frontier.range != range
                || frontier.owners.len() != 1
                || frontier.avoid.contains(&target)
            {
                return Err(RuntimeError::SenderServiceBlocked);
            }
            if let PreparedCopyAuthority::ReportedHead {
                gap,
                owner,
                owner_qualified,
                assignment_at,
                ..
            } = &candidate.authority
            {
                if !matches!(
                    candidate.cause,
                    RelaySendCause::PersistentClientAckGapReinjection(_)
                ) || !gap.matches_frontier(send_stream, range)
                    || frontier.owners[0] != *owner
                    || frontier.owner_assignments.as_slice() != [(*owner, *assignment_at)]
                    || self.multipath.active_product_qualification(*owner) != Some(*owner_qualified)
                    || self.multipath.active_product_qualification(target) != Some(true)
                {
                    return Err(RuntimeError::SenderServiceBlocked);
                }
            } else if !matches!(
                candidate.cause,
                RelaySendCause::CompletionTailReinjection(_)
            ) {
                return Err(RuntimeError::SenderServiceBlocked);
            }
        }
        if exact_contiguous_retransmission_frames(send_stream, OffsetRange { start, end })
            .is_none_or(|frames| frames.len() != 1 || frames[0] != candidate.frame)
        {
            return Err(RuntimeError::SenderServiceBlocked);
        }
        let Some(position) = candidate
            .plan
            .target_position_for_apply(remotes, candidate.lane)
        else {
            return Err(RuntimeError::SenderServiceBlocked);
        };
        let commands =
            fixed_request_output_commands(&remotes.paths[position].stream.output)?.clone();
        let command =
            commands.try_reserve_reinjection_frame(candidate.frame.clone(), candidate.lane)?;
        let exact_service = reliable_reinjection_service_limit_bytes(
            ReliableReinjectionTargetWork::new(
                Some(candidate.snapshot),
                sender_queue.request_target_queued_reinjection_bytes(target, false),
                self.multipath.accepted_reinjected_data_bytes(target),
            ),
            send_stream.reinjection_bytes(),
            context.mux_limits,
        );
        if exact_service < payload_bytes
            || matches!(&candidate.authority,PreparedCopyAuthority::ReportedHead{expires_at,..} if Instant::now()>=*expires_at)
            || !ready.try_consume()
        {
            return Err(RuntimeError::SenderServiceBlocked);
        }
        let path_count = remotes.paths.len();
        let (_, deadline) = self
            .commit_fenced_frame_product(
                context,
                remotes,
                RequestFrameProductCommit {
                    plan: &candidate.plan,
                    frame: &candidate.frame,
                    cause: candidate.cause,
                    position,
                    path_count,
                    reinjection_target_snapshot: Some(candidate.snapshot),
                    request_load_claim: None,
                },
                None,
            )
            .map_err(RequestFrameAdmissionError::into_runtime)?;
        command.commit();
        self.optional_reinjection.record_reinjection(payload_bytes);
        self.record_decision(target.key, payload_bytes, &candidate.frame, candidate.cause);
        #[cfg(feature = "lab-diagnostics")]
        if let PreparedCopyAuthority::ReportedHead {
            owner,
            owner_qualified,
            assignment_at,
            ..
        } = &candidate.authority
        {
            lab_diagnostic(
                "request_reported_head",
                format_args!(
                    "stream_id={} offset={} end={} owner_underlay={:?} owner_index={} target_underlay={:?} target_index={} age_us={} owner_qualified={}",
                    send_stream.stream_id().0,
                    start,
                    end,
                    owner.key.underlay,
                    owner.key.index,
                    target.key.underlay,
                    target.key.index,
                    assignment_at.elapsed().as_micros(),
                    owner_qualified
                ),
            );
        }
        Ok(deadline.expect("accepted recovery owns its suppression deadline"))
    }

    /// Selects one independently due omission extent after already serviced
    /// coverage. Native dispatch remains a separate normal actor turn; this
    /// does not turn one ranked hedge into a whole-window copy batch.
    #[allow(clippy::too_many_arguments)]
    pub(in crate::runtime) fn data_ack_gap_reinjection_service(
        &mut self,
        context: &ClientPathContext,
        remotes: &ReliableRelayRemoteSet,
        send_stream: &ReliableSendStream,
        sender_queue: &ReliableRelaySenderQueue,
        gaps: &[OffsetRange],
        preview_limit: usize,
        lane: TrafficClass,
        observed_at: Instant,
    ) -> RequestDataAckGapService {
        let live = remotes
            .paths
            .iter()
            .map(|path| path.instance())
            .collect::<Vec<_>>();
        let (mut covered, copy_deadline) = self.multipath.live_copy_coverage(&live, observed_at);
        covered.extend(sender_queue.queued_reinjection_ranges());
        let covered = normalize_offset_ranges(covered);
        let ranges = offset_ranges_not_covered(gaps, &covered);
        let mut service = RequestDataAckGapService {
            next_deadline: copy_deadline,
            ..RequestDataAckGapService::default()
        };
        if ranges.is_empty() {
            return service;
        }
        let boundaries = self.multipath.recovery_service_boundaries(gaps);
        // Product ownership cannot mutate during this synchronous evaluation.
        // Share one lazy advisory Native/health epoch across its range models.
        // Range ownership, clocks, eligibility and queue checks remain per action;
        // a later invocation and final writer Apply observe fresh authority.
        let ownership = self
            .multipath
            .recovery_ownership_view(gaps.last().map_or(0, |range| range.end));
        let recovery_observation = OnceCell::new();
        for range in ranges {
            let mut cursor = range.start;
            let mut occupied_region = None::<RequestOccupiedRecoveryRegion>;
            // A refused region proof must not add another whole-region scan
            // at each assignment. This marker skips only the optimization;
            // ordinary discovery and positive service always continue.
            let mut future_summary_checked_until = cursor;
            let mut dominated_summary_checked_until = cursor;
            'uncovered: while cursor < range.end {
                if occupied_region
                    .as_ref()
                    .is_some_and(|region| cursor >= region.range.end)
                {
                    occupied_region = None;
                }
                let boundary = boundaries
                    .get(boundaries.partition_point(|end| *end <= cursor))
                    .copied()
                    .unwrap_or(range.end)
                    .min(range.end);
                // First rank the unchanged quantum. A later assignment with
                // a future clock must not hide a due earlier assignment; only
                // that case retries the shorter real assignment boundary.
                let mut candidate_end = range.end;
                loop {
                    let reused_occupied_model = occupied_region.is_some();
                    let mut model = if let Some(region) = &occupied_region {
                        // Keep the live owner eligibility read at each scored
                        // range. The region proves absence of an alternate,
                        // not that its Original owner stays schedulable.
                        if !self.multipath.owner_instance_is_capable(
                            context,
                            remotes,
                            lane,
                            region.owner,
                        ) {
                            break;
                        }
                        #[cfg(test)]
                        RECOVERY_MODEL_WORK.with(|work| {
                            let (models, reused) = work.get();
                            work.set((models, reused + 1));
                        });
                        RequestDataAckGapObservation {
                            uniform_frontier_extent_bytes: flight_interval_bytes(
                                cursor,
                                candidate_end.min(region.range.end),
                            ),
                            ..region.model
                        }
                    } else {
                        let model = self.data_ack_gap_reinjection_model_from_view(
                            context,
                            remotes,
                            send_stream,
                            sender_queue,
                            &[OffsetRange {
                                start: cursor,
                                end: candidate_end,
                            }],
                            preview_limit,
                            lane,
                            &ownership,
                            &recovery_observation,
                        );
                        occupied_region = self.occupied_data_ack_recovery_region(
                            remotes,
                            send_stream,
                            OffsetRange {
                                start: cursor,
                                end: candidate_end,
                            },
                            boundary,
                            &boundaries,
                            &ownership,
                            model,
                        );
                        model
                    };
                    if !reused_occupied_model && cursor >= future_summary_checked_until {
                        future_summary_checked_until =
                            cursor.saturating_add(model.uniform_frontier_extent_bytes as u64);
                        if let Some((end, deadline)) = self.observe_future_fallback_region(
                            remotes,
                            send_stream,
                            OffsetRange {
                                start: cursor,
                                end: candidate_end,
                            },
                            boundary,
                            &boundaries,
                            &ownership,
                            model,
                            &recovery_observation,
                            lane,
                            observed_at,
                        ) {
                            service.has_measured_target = true;
                            service.next_deadline = Some(
                                service
                                    .next_deadline
                                    .map_or(deadline, |old| old.min(deadline)),
                            );
                            cursor = end;
                            continue 'uncovered;
                        }
                    }
                    if !reused_occupied_model
                        && let Some(region) = occupied_region.as_mut()
                        && let Some(clocks) = region.clocks.as_mut()
                        && let Some((due, next_deadline)) = self
                            .multipath
                            .observe_occupied_recovery_clock_index(clocks, &boundaries, observed_at)
                    {
                        // The initial full model established this exact live
                        // owner and one Native observation. Occupancy rules out
                        // every action in the region, but not clock effects or
                        // independent due/future obligations. No eligibility or
                        // admission result survives this synchronous region.
                        service.due_recovery_work |= due;
                        service.next_deadline =
                            service.next_deadline.into_iter().chain(next_deadline).min();
                        cursor = region.range.end;
                        continue 'uncovered;
                    }
                    let extent = preview_limit.min(model.uniform_frontier_extent_bytes);
                    if !model.has_live_original_path || extent == 0 {
                        break;
                    }
                    let scored = OffsetRange {
                        start: cursor,
                        end: cursor.saturating_add(extent as u64),
                    };
                    #[cfg(test)]
                    RECOVERY_CLOCK_RANGES.with(|ranges| {
                        if let Some(ranges) = ranges.borrow_mut().as_mut() {
                            ranges.push(scored);
                        }
                    });
                    // The index projects the existing same-pass Native evidence
                    // but mutates only the exact assignments visited by this
                    // query. Irregular or invalidated views keep live traversal.
                    let indexed_timing = occupied_region
                        .as_mut()
                        .and_then(|region| region.clocks.as_mut())
                        .and_then(|clocks| {
                            self.multipath.observe_recovery_clock_index(scored, clocks)
                        });
                    let Some(timing) = indexed_timing.or_else(|| {
                        self.multipath.observe_original_recovery_timing_in_view(
                            scored,
                            &ownership,
                            |_| model.original_path_timing,
                        )
                    }) else {
                        break;
                    };
                    let deadline = timing
                        .target_deadline(
                            model.reinjection_completion,
                            model.owner_completion,
                            observed_at,
                        )
                        .unwrap_or(timing.fallback_at);
                    // The owner's carrier custody holds an in-transit gap back
                    // from optional repair; the prepared repair owns any
                    // earlier copy, and this gap's wake follows the hold.
                    let deadline = if deadline <= observed_at {
                        let mut review =
                            QueuedRepair::new(lane, sender_queue.data_bytes(), observed_at)
                                .credited(send_stream.send_credit_bytes(), timing.fallback_at);
                        if !model.target_service_exhausted
                            && model.reinjection_target.is_some()
                            && let Some(alternate) = model.reinjection_completion
                        {
                            review = review.priced_gap(
                                timing,
                                alternate,
                                send_stream.send_credit_bytes(),
                            );
                        }
                        self.queued_repair_hold_until(
                            context,
                            remotes,
                            scored,
                            Some(&ownership),
                            review,
                        )
                        .unwrap_or(deadline)
                    } else {
                        deadline
                    };
                    let due = deadline <= observed_at;
                    service.has_measured_target |= model.reinjection_target.is_some();
                    service.due_recovery_work |= due;
                    service.target_service_exhausted |= due && model.target_service_exhausted;
                    if !due {
                        service.next_deadline = Some(
                            service
                                .next_deadline
                                .map_or(deadline, |current| current.min(deadline)),
                        );
                    }
                    if due && model.reinjection_target.is_some() && !model.target_service_exhausted
                    {
                        model.owner_recovery_timing = Some(timing);
                        service.range = Some(scored);
                        service.observation = model;
                        service.ready = true;
                        return service;
                    }
                    if !due && boundary > cursor && boundary < scored.end {
                        candidate_end = boundary;
                        continue;
                    }
                    #[cfg(test)]
                    if FORCE_CANONICAL_OCCUPIED_RECOVERY.with(std::cell::Cell::get) {
                        // The reference scan must not pay the shortcut's
                        // geometry lookup before refusing its implementation.
                        break;
                    }
                    if !due
                        && cursor >= dominated_summary_checked_until
                        && service.has_measured_target
                        && let Some(established_deadline) = service.next_deadline
                        && let Some(uniform) = ownership.uniform_frontier(
                            OffsetRange {
                                start: cursor,
                                end: range.end,
                            },
                            &live,
                        )
                    {
                        // The ordinary short query has established a real
                        // deadline. Refuse at most once per region; no marker
                        // skips ordinary service when the proof fails.
                        dominated_summary_checked_until = uniform.range.end;
                        if self.observe_dominated_recovery_region(
                            send_stream,
                            uniform.range,
                            &uniform.owners,
                            boundary,
                            range.end,
                            &boundaries,
                            &ownership,
                            model,
                            observed_at,
                            established_deadline,
                        ) {
                            cursor = uniform.range.end;
                            continue 'uncovered;
                        }
                    }
                    break;
                }
                // No target/clock service for this region: jump to its real
                // ownership/assignment boundary, never probe it q-by-q.
                cursor = boundary;
            }
        }
        service
    }

    /// The measured-target OR and an earlier future deadline already belong
    /// to the service result. Preserve clocks while omitting only questions
    /// which cannot change that result, regardless of target queue changes.
    #[allow(clippy::too_many_arguments)]
    fn observe_dominated_recovery_region(
        &mut self,
        send_stream: &ReliableSendStream,
        range: OffsetRange,
        owners: &[RelayPathInstance],
        next_boundary: u64,
        scan_end: u64,
        boundaries: &[u64],
        ownership: &RequestRecoveryOwnershipView,
        model: RequestDataAckGapObservation,
        observed_at: Instant,
        established_deadline: Instant,
    ) -> bool {
        #[cfg(test)]
        if FORCE_CANONICAL_OCCUPIED_RECOVERY.with(std::cell::Cell::get) {
            return false;
        }
        if !model.has_live_original_path
            || owners.len() != 1
            || established_deadline <= observed_at
            || next_boundary >= range.end
            || (range.end != scan_end && boundaries.binary_search(&range.end).is_err())
            || !self
                .multipath
                .original_owner_covers_in_view(range, owners[0], ownership)
            || send_stream.retained_ranges_in_scope(range) != [range]
        {
            return false;
        }
        let Some(mut clocks) = self.multipath.recovery_clock_index(
            range,
            owners[0],
            model.original_path_timing,
            ownership,
        ) else {
            return false;
        };
        self.multipath
            .observe_dominated_recovery_clock_index(
                &mut clocks,
                boundaries,
                observed_at,
                established_deadline,
            )
            .is_some()
    }

    /// Observe a whole negative region only when every possible target uses
    /// future fallback clocks. An actual initial target preserves the service
    /// availability OR; capacity changes cannot defeat the timing lower bound.
    #[allow(clippy::too_many_arguments)]
    fn observe_future_fallback_region(
        &mut self,
        remotes: &ReliableRelayRemoteSet,
        send_stream: &ReliableSendStream,
        range: OffsetRange,
        next_boundary: u64,
        boundaries: &[u64],
        ownership: &RequestRecoveryOwnershipView,
        model: RequestDataAckGapObservation,
        observation: &OnceCell<RequestRecoveryBatchObservation>,
        lane: TrafficClass,
        observed_at: Instant,
    ) -> Option<(u64, Instant)> {
        #[cfg(test)]
        if FORCE_CANONICAL_OCCUPIED_RECOVERY.with(std::cell::Cell::get) {
            return None;
        }
        if !model.has_live_original_path || model.reinjection_target.is_none() {
            return None;
        }
        let attached = remotes.path_instances();
        let uniform = ownership.uniform_frontier(range, &attached)?;
        if uniform.owners.len() != 1
            || next_boundary >= uniform.range.end
            || (uniform.range.end != range.end
                && boundaries.binary_search(&uniform.range.end).is_err())
            || !self.multipath.recovery_alternates_require_fallback(
                remotes,
                &uniform.avoid,
                lane,
                model.owner_completion,
                observation.get()?,
            )
            || !self.multipath.original_owner_covers_in_view(
                uniform.range,
                uniform.owners[0],
                ownership,
            )
            || send_stream.retained_ranges_in_scope(uniform.range) != [uniform.range]
        {
            return None;
        }
        let mut clocks = self.multipath.recovery_clock_index(
            uniform.range,
            uniform.owners[0],
            model.original_path_timing,
            ownership,
        )?;
        let deadline = self
            .multipath
            .observe_future_fallback_recovery_clock_index(&mut clocks, boundaries, observed_at)?;
        Some((uniform.range.end, deadline))
    }

    #[allow(clippy::too_many_arguments)]
    fn occupied_data_ack_recovery_region(
        &self,
        remotes: &ReliableRelayRemoteSet,
        send_stream: &ReliableSendStream,
        range: OffsetRange,
        next_boundary: u64,
        boundaries: &[u64],
        ownership: &RequestRecoveryOwnershipView,
        model: RequestDataAckGapObservation,
    ) -> Option<RequestOccupiedRecoveryRegion> {
        #[cfg(test)]
        if FORCE_CANONICAL_OCCUPIED_RECOVERY.with(std::cell::Cell::get) {
            return None;
        }
        if !model.has_live_original_path
            || model.reinjection_target.is_some()
            || model.target_model_pending
            || model.target_service_exhausted
        {
            return None;
        }
        let attached = remotes.path_instances();
        let uniform = ownership.uniform_frontier(range, &attached)?;
        if uniform.owners.len() != 1
            || !attached.iter().all(|instance| uniform.avoid.contains(instance))
            // Reuse only across a real additional iteration, with an endpoint
            // already visited by ordinary service. This is no new work quantum.
            || next_boundary >= uniform.range.end
            || (uniform.range.end != range.end
                && boundaries.binary_search(&uniform.range.end).is_err())
            || !self.multipath.original_owner_covers_in_view(
                uniform.range,
                uniform.owners[0],
                ownership,
            )
            || send_stream.retained_ranges_in_scope(uniform.range) != [uniform.range]
        {
            return None;
        }
        Some(RequestOccupiedRecoveryRegion {
            range: uniform.range,
            owner: uniform.owners[0],
            model,
            clocks: self.multipath.recovery_clock_index(
                uniform.range,
                uniform.owners[0],
                model.original_path_timing,
                ownership,
            ),
        })
    }

    /// Prepared Original source belongs to native claimants. The Product
    /// actor still publishes the same exact repair work, without removing or
    /// assigning any bytes from the prepared Data lane.
    pub(in crate::runtime) fn dispatch_client_repair_work(
        &mut self,
        context: &ClientPathContext,
        request_lane: TrafficClass,
        remotes: &mut ReliableRelayRemoteSet,
        sender_queue: &mut ReliableRelaySenderQueue,
    ) -> Result<Option<ClientQueuedDispatch>, RuntimeError> {
        let Some(queued) = sender_queue.front_reinjection() else {
            return Ok(None);
        };
        let ReliableRelayQueuedWorkKind::Reinjection { frame, cause } = queued.kind.clone() else {
            return Err(RuntimeError::Protocol(
                "request repair queue contains non-repair work",
            ));
        };
        self.dispatch_client_reinjection_work(
            context,
            request_lane,
            remotes,
            sender_queue,
            frame,
            cause,
        )
        .map(Some)
    }

    #[allow(clippy::too_many_arguments)]
    fn dispatch_client_reinjection_work(
        &mut self,
        context: &ClientPathContext,
        request_lane: TrafficClass,
        remotes: &mut ReliableRelayRemoteSet,
        sender_queue: &mut ReliableRelaySenderQueue,
        frame: Frame,
        cause: RelaySendCause,
    ) -> Result<ClientQueuedDispatch, RuntimeError> {
        let dispatch = self.send_frame_at_frontier(
            context,
            remotes,
            frame,
            cause,
            matches!(cause, RelaySendCause::CompletionTailReinjection(_)).then_some(request_lane),
            ReliableDataAckFrontierState::Live,
            Some(RequestReinjectionQueueContext {
                queue: sender_queue,
                exclude_front: true,
            }),
        );
        match dispatch {
            Ok(outcome) => {
                let committed = sender_queue
                    .commit_front_reinjection()
                    .expect("sent queued reinjection must still be at queue front");
                #[cfg(feature = "lab-diagnostics")]
                lab_diagnostic(
                    "reinjection",
                    format_args!(
                        "stream_id={} path_underlay={:?} path_index={} cause={} queued_dispatch=true payload_bytes={}",
                        self.multipath.stream_id().0,
                        outcome.path_key.underlay,
                        outcome.path_key.index,
                        cause.as_str(),
                        committed.payload_bytes,
                    ),
                );
                #[cfg(not(feature = "lab-diagnostics"))]
                let _ = outcome;
                Ok(ClientQueuedDispatch::Reinjection {
                    payload_bytes: committed.payload_bytes,
                    accepted_copy_deadline: outcome
                        .accepted_copy_deadline
                        .expect("reinjection commitment must publish its immutable deadline"),
                })
            }
            Err(RuntimeError::SenderServiceBlocked) => Err(RuntimeError::SenderServiceBlocked),
            Err(err)
                if matches!(cause, RelaySendCause::PersistentClientAckGapReinjection(_))
                    && reliable_path_error_is_migratable(&err) =>
            {
                let discarded = sender_queue.discard_persistent_ack_gap_reinjection_batch(cause);
                debug_assert!(discarded > 0);
                Ok(ClientQueuedDispatch::PersistentReinjectionCancelled)
            }
            Err(err)
                if matches!(
                    cause,
                    RelaySendCause::TailReinjection | RelaySendCause::CompletionTailReinjection(_)
                ) && reliable_path_error_is_migratable(&err) =>
            {
                let _ = sender_queue
                    .commit_front_reinjection()
                    .expect("deferred live-tail reinjection must still be at queue front");
                Ok(ClientQueuedDispatch::ReinjectionDeferred)
            }
            Err(err) if reliable_path_error_is_migratable(&err) => {
                Ok(ClientQueuedDispatch::PathAttachmentRequired(err))
            }
            Err(err) => Err(err),
        }
    }

    fn send_frame(
        &mut self,
        context: &ClientPathContext,
        remotes: &mut ReliableRelayRemoteSet,
        frame: Frame,
        cause: RelaySendCause,
        request_lane: Option<TrafficClass>,
    ) -> Result<RelaySendOutcome, RuntimeError> {
        self.send_frame_at_frontier(
            context,
            remotes,
            frame,
            cause,
            request_lane,
            ReliableDataAckFrontierState::Live,
            None,
        )
    }

    #[allow(clippy::too_many_arguments)]
    fn send_frame_at_frontier(
        &mut self,
        context: &ClientPathContext,
        remotes: &mut ReliableRelayRemoteSet,
        frame: Frame,
        cause: RelaySendCause,
        request_lane: Option<TrafficClass>,
        frontier_state: ReliableDataAckFrontierState,
        reinjection_queue: Option<RequestReinjectionQueueContext<'_>>,
    ) -> Result<RelaySendOutcome, RuntimeError> {
        let sent_frame = frame.clone();
        let avoid_instances =
            self.multipath
                .reinjection_avoid_instances(&sent_frame, cause, remotes);
        let (instance, payload_bytes, accepted_copy_deadline) = self.emit_relay_frame(
            context,
            remotes,
            frame,
            cause,
            &avoid_instances,
            request_lane,
            frontier_state,
            reinjection_queue,
        )?;
        let path_key = instance.key;
        if matches!(cause, RelaySendCause::StreamFin) {
            remotes.first_fin_output.get_or_insert(instance);
        }
        self.record_decision(path_key, payload_bytes, &sent_frame, cause);
        Ok(RelaySendOutcome {
            path_key,
            accepted_copy_deadline,
        })
    }

    #[allow(clippy::too_many_arguments)]
    fn emit_relay_frame(
        &mut self,
        context: &ClientPathContext,
        remotes: &mut ReliableRelayRemoteSet,
        frame: Frame,
        cause: RelaySendCause,
        avoid_instances: &[RelayPathInstance],
        request_lane: Option<TrafficClass>,
        frontier_state: ReliableDataAckFrontierState,
        reinjection_queue: Option<RequestReinjectionQueueContext<'_>>,
    ) -> Result<(RelayPathInstance, usize, Option<Instant>), RuntimeError> {
        let mut last_error = None;
        let mut rejected_bulk_original_targets =
            smallvec::SmallVec::<[RelayPathInstance; 8]>::new();
        while !remotes.paths.is_empty() {
            let stream_lane = remotes
                .paths
                .last()
                .map(|path| path.stream.lane)
                .unwrap_or(TrafficClass::Latency);
            let selection_lane = request_lane.unwrap_or(stream_lane);
            let mut decision_avoid_instances =
                smallvec::SmallVec::<[RelayPathInstance; 8]>::from_slice(avoid_instances);
            for rejected in &rejected_bulk_original_targets {
                if !decision_avoid_instances.contains(rejected) {
                    decision_avoid_instances.push(*rejected);
                }
            }
            let plan = match self.multipath.plan_relay_path_send_at_frontier(
                context,
                remotes,
                &frame,
                selection_lane,
                cause,
                &decision_avoid_instances,
                frontier_state,
            ) {
                Ok(plan) => plan,
                Err(
                    RequestMultipathPlanError::ServiceBlocked
                    | RequestMultipathPlanError::OrderedTerminalPending,
                ) => {
                    return Err(RuntimeError::SenderServiceBlocked);
                }
                Err(RequestMultipathPlanError::OutputUnavailable) => {
                    return Err(last_error.unwrap_or(RuntimeError::ReliablePathSessionClosed));
                }
            };
            let (_, instance) = plan.target();
            let Some(position) = plan.target_position_for_apply(remotes, selection_lane) else {
                if plan.reject_failed_bulk_original_target(
                    selection_lane,
                    &mut rejected_bulk_original_targets,
                ) {
                    continue;
                }
                return Err(RuntimeError::SenderServiceBlocked);
            };
            if plan.proof_expectation().is_some_and(|proof| {
                !context.relay_path_proof_epoch_is_current(instance.key, proof)
            }) {
                #[cfg(feature = "lab-diagnostics")]
                lab_diagnostic(
                    "request_path_proof",
                    format_args!(
                        "phase=apply_stale stream_id={} underlay={:?} path_index={} instance_id={}",
                        self.multipath.stream_id().0,
                        instance.key.underlay,
                        instance.key.index,
                        instance.attachment_id,
                    ),
                );
                if plan.reject_failed_bulk_original_target(
                    selection_lane,
                    &mut rejected_bulk_original_targets,
                ) {
                    continue;
                }
                return Err(RuntimeError::SenderServiceBlocked);
            }
            let (lane, emit_mode) = if cause.is_stream_fin() {
                (
                    remotes.paths[position].stream.lane,
                    CarrierEmitMode::StreamOrdered,
                )
            } else {
                (
                    reliable_path_effective_frame_lane(&frame, remotes.paths[position].stream.lane),
                    CarrierEmitMode::Classified,
                )
            };
            let request_load_claim =
                if let Some((key, active, latency_sensitive)) = plan.load_expectation() {
                    debug_assert_eq!(key, instance.key);
                    let Some(claim) = context.try_reserve_relay_path_load_if_unchanged(
                        instance,
                        selection_lane,
                        active,
                        latency_sensitive,
                    ) else {
                        #[cfg(feature = "lab-diagnostics")]
                        lab_diagnostic(
                            "request_startup_selection",
                            format_args!(
                                "phase=claim_stale stream_id={} path_index={} instance_id={}",
                                self.multipath.stream_id().0,
                                instance.key.index,
                                instance.attachment_id,
                            ),
                        );
                        if plan.reject_failed_bulk_original_target(
                            selection_lane,
                            &mut rejected_bulk_original_targets,
                        ) {
                            continue;
                        }
                        return Err(RuntimeError::SenderServiceBlocked);
                    };
                    Some(claim)
                } else {
                    None
                };
            let path_count = remotes.paths.len();
            // TCP has no named Native shape adapter, so its existing exact
            // target snapshot remains the immutable apply input. QUIC must
            // instead rebuild this snapshot from the current shape supplied
            // while its Native fence is held below.
            let tcp_reinjection_authority = (cause.is_reinjection()
                && instance.key.underlay == UnderlayProtocol::Tcp)
                .then(|| {
                    self.multipath.request_reinjection_target_snapshot(
                        context,
                        remotes,
                        &remotes.paths[position],
                    )
                });
            // The reservation borrows this local clone rather than the remote
            // entry, leaving the complete exact output set observable during
            // the post-reservation Product transaction.
            let commands =
                match fixed_request_output_commands(&remotes.paths[position].stream.output) {
                    Ok(commands) => commands.clone(),
                    Err(error) => {
                        if plan.reject_failed_bulk_original_target(
                            selection_lane,
                            &mut rejected_bulk_original_targets,
                        ) {
                            continue;
                        }
                        return Err(error);
                    }
                };
            let publish_result = {
                match reserve_request_frame_with_mode(
                    &commands,
                    frame.clone(),
                    lane,
                    emit_mode,
                    cause.is_reinjection(),
                ) {
                    Ok(command) => {
                        #[cfg(test)]
                        self.after_frame_reservation.run();
                        let bulk_original_apply =
                            plan.assigns_original_data() && selection_lane.is_bulk();
                        if !bulk_original_apply
                            && !plan.target_retains_exact_eligibility(context, selection_lane)
                        {
                            #[cfg(feature = "lab-diagnostics")]
                            lab_diagnostic(
                                "request_path_apply",
                                format_args!(
                                    "phase=exact_eligibility_stale stream_id={} underlay={:?} path_index={} instance_id={}",
                                    self.multipath.stream_id().0,
                                    instance.key.underlay,
                                    instance.key.index,
                                    instance.attachment_id,
                                ),
                            );
                            if plan.reject_failed_bulk_original_target(
                                selection_lane,
                                &mut rejected_bulk_original_targets,
                            ) {
                                continue;
                            }
                            return Err(RuntimeError::SenderServiceBlocked);
                        }
                        if !bulk_original_apply
                            && !self.multipath.plan_retains_exact_product_headroom(&plan)
                        {
                            #[cfg(feature = "lab-diagnostics")]
                            lab_diagnostic(
                                "request_product_admission",
                                format_args!(
                                    "phase=exact_product_window_exhausted stream_id={} underlay={:?} path_index={} instance_id={}",
                                    self.multipath.stream_id().0,
                                    instance.key.underlay,
                                    instance.key.index,
                                    instance.attachment_id,
                                ),
                            );
                            if plan.reject_failed_bulk_original_target(
                                selection_lane,
                                &mut rejected_bulk_original_targets,
                            ) {
                                continue;
                            }
                            return Err(RuntimeError::SenderServiceBlocked);
                        }
                        // TCP's Product calculation can observe attached QUIC
                        // authorities too. Resolve that advisory input before
                        // entering the Apply closure; it must never hide a
                        // Product -> Native read when ownership is shared.
                        let tcp_original_native_inputs = (bulk_original_apply
                            && instance.key.underlay == UnderlayProtocol::Tcp)
                            .then(|| {
                                RequestRelayNativeCapture::new(
                                    remotes.membership_generation(),
                                    &remotes.paths,
                                )
                                .resolve()
                            });
                        // The exact Native stamp now guards the complete first
                        // irreversible publication: Product flight, load
                        // ownership, Product receipt/cursor, and carrier queue.
                        // A stale stamp drops the still-local command and load
                        // claim, then replans this same path without treating
                        // the authority transition as a path failure.
                        plan.commit_with_current_native_shape(&commands, |native_shape| {
                            let reinjection_target_snapshot = if cause.is_reinjection() {
                                match instance.key.underlay {
                                    UnderlayProtocol::Udp => native_shape.and_then(|shape| {
                                        self.multipath
                                            .request_reinjection_target_snapshot_with_native_shape(
                                                context, remotes, instance, shape,
                                            )
                                    }),
                                    UnderlayProtocol::Tcp => {
                                        tcp_reinjection_authority.flatten()
                                    }
                                }
                            } else {
                                None
                            };
                            if cause.is_reinjection() {
                                let Some(snapshot) = reinjection_target_snapshot else {
                                    return Err(RequestFrameAdmissionError::ServiceBlocked);
                                };
                                let queued_reinjection = reinjection_queue.map_or(0, |queued| {
                                    queued.queue.request_target_queued_reinjection_bytes(
                                        instance,
                                        queued.exclude_front,
                                    )
                                });
                                let accepted_reinjection =
                                    self.multipath.accepted_reinjected_data_bytes(instance);
                                let payload_bytes = reliable_stream_frame_accounted_bytes(&frame);
                                let exact_service = reliable_reinjection_service_limit_bytes(
                                    ReliableReinjectionTargetWork::new(
                                        Some(snapshot),
                                        queued_reinjection,
                                        accepted_reinjection,
                                    ),
                                    payload_bytes,
                                    context.mux_limits,
                                );
                                if exact_service < payload_bytes {
                                    #[cfg(feature = "lab-diagnostics")]
                                    lab_diagnostic(
                                        "request_reinjection_admission",
                                        format_args!(
                                            "phase=exact_target_exhausted stream_id={} underlay={:?} path_index={} instance_id={} payload_bytes={} service_bytes={}",
                                            self.multipath.stream_id().0,
                                            instance.key.underlay,
                                            instance.key.index,
                                            instance.attachment_id,
                                            payload_bytes,
                                            exact_service,
                                        ),
                                    );
                                    return Err(RequestFrameAdmissionError::ServiceBlocked);
                                }
                            }
                            if bulk_original_apply {
                                let native_inputs = match native_shape {
                                    Some(shape) => RequestRelayNativeInputs::for_fenced_target(
                                        remotes.membership_generation(),
                                        &remotes.paths,
                                        instance,
                                        shape,
                                    ),
                                    None => tcp_original_native_inputs
                                        .expect("TCP Apply requires resolved Native inputs"),
                                };
                                let authority = self
                                    .multipath
                                    .bulk_original_data_apply_authority_from_native_inputs(
                                        context,
                                        remotes,
                                        &plan,
                                        &frame,
                                        selection_lane,
                                        frontier_state,
                                        request_load_claim.is_some(),
                                        native_inputs,
                                    );
                                if authority.is_none_or(|authority| !authority.has_headroom()) {
                                    #[cfg(feature = "lab-diagnostics")]
                                    lab_diagnostic(
                                        "request_product_admission",
                                        format_args!(
                                            "phase=exact_bulk_authority_exhausted stream_id={} underlay={:?} path_index={} instance_id={}",
                                            self.multipath.stream_id().0,
                                            instance.key.underlay,
                                            instance.key.index,
                                            instance.attachment_id,
                                        ),
                                    );
                                    return Err(RequestFrameAdmissionError::ServiceBlocked);
                                }
                            }
                            let (payload_bytes, accepted_copy_deadline) =
                                self.commit_fenced_frame_product(
                                    context,
                                    remotes,
                                    RequestFrameProductCommit {
                                        plan: &plan,
                                        frame: &frame,
                                        cause,
                                        position,
                                        path_count,
                                        reinjection_target_snapshot,
                                        request_load_claim,
                                    },
                                    None,
                                )?;
                            command.commit();
                            Ok((payload_bytes, accepted_copy_deadline))
                        })
                    }
                    Err(error) => Some(Err(error)),
                }
            };
            let Some(publish_result) = publish_result else {
                #[cfg(feature = "lab-diagnostics")]
                lab_diagnostic(
                    "request_native_authority",
                    format_args!(
                        "phase=apply_stale stream_id={} underlay={:?} path_index={} instance_id={}",
                        self.multipath.stream_id().0,
                        instance.key.underlay,
                        instance.key.index,
                        instance.attachment_id,
                    ),
                );
                continue;
            };
            match publish_result {
                Ok((payload_bytes, accepted_copy_deadline)) => {
                    return Ok((instance, payload_bytes, accepted_copy_deadline));
                }
                Err(
                    RequestFrameAdmissionError::ServiceBlocked
                    | RequestFrameAdmissionError::OrderedTerminalPending,
                ) => {
                    if plan.reject_failed_bulk_original_target(
                        selection_lane,
                        &mut rejected_bulk_original_targets,
                    ) {
                        continue;
                    }
                    return Err(RuntimeError::SenderServiceBlocked);
                }
                Err(RequestFrameAdmissionError::SourceChanged) => {
                    return Err(RuntimeError::SenderServiceBlocked);
                }
                Err(RequestFrameAdmissionError::Source(error)) => {
                    return Err(RuntimeError::Stream(error));
                }
                Err(RequestFrameAdmissionError::Runtime(err)) => {
                    last_error = Some(err);
                    self.fail_client_path_instance(context, remotes, instance);
                    self.multipath.normalize_cursor(remotes.paths.len());
                }
            }
        }
        Err(last_error.unwrap_or(RuntimeError::ReliablePathSessionClosed))
    }

    /// Commits already validated Product ownership inside the selected Native
    /// fence. Publication must follow synchronously; this helper does not read
    /// Native, reserve a future writer, or validate a stale decision by itself.
    fn commit_fenced_frame_product(
        &mut self,
        context: &ClientPathContext,
        remotes: &mut ReliableRelayRemoteSet,
        commit: RequestFrameProductCommit<'_>,
        mut source_commit: Option<&mut RequestQueuedSourceCommit<'_>>,
    ) -> Result<(usize, Option<Instant>), RequestFrameAdmissionError> {
        let RequestFrameProductCommit {
            plan,
            frame,
            cause,
            position,
            path_count,
            reinjection_target_snapshot,
            request_load_claim,
        } = commit;
        let (_, instance) = plan.target();
        if let Some(source) = source_commit.as_mut() {
            if !plan.assigns_original_data() {
                return Err(RequestFrameAdmissionError::Source(
                    StreamError::InvalidPreparedFrame,
                ));
            }
            source.validate(frame)?;
            source
                .send_stream
                .commit_prepared_data(frame)
                .map_err(RequestFrameAdmissionError::Source)?;
        }
        // Only a prepared claim inside the writer's imminent transaction has
        // an exact FIFO end; a queued command can follow later markers.
        let owner_custody = source_commit
            .is_some()
            .then(|| remotes.paths.get(position))
            .flatten()
            .filter(|remote| remote.instance() == instance)
            .and_then(|remote| {
                remote
                    .stream
                    .carrier_fifo_position(instance.path_instance_id)
            })
            .zip(crate::protocol::frame::reliable_stream_frame_extent(frame))
            .map(|(position, (_, _, bytes))| OrderedCarrierCustodyMark {
                instance: instance.path_instance_id,
                fifo_end: position.saturating_add(bytes as u64),
            });
        let (payload_bytes, accepted_copy_deadline) = match self.multipath.record_emitted_frame(
            context,
            instance,
            frame,
            cause,
            reinjection_target_snapshot,
            owner_custody,
        ) {
            Ok(recorded) => recorded,
            Err(_) => {
                // Qualification refusal installs neither a tag nor flight.
                // Undo only this just-committed mux prefix before leaving the
                // same synchronous fence; queued source remains untouched.
                if let Some(source) = source_commit.as_mut() {
                    source
                        .send_stream
                        .rollback_committed_data(frame)
                        .map_err(RequestFrameAdmissionError::Source)?;
                }
                return Err(RequestFrameAdmissionError::ServiceBlocked);
            }
        };
        if let Some(source) = source_commit {
            let committed = source
                .sender_queue
                .commit_front_data_prefix(payload_bytes)
                .expect("validated queued source remains the exact Data front during commit");
            assert_eq!(committed.payload_bytes, payload_bytes);
        }
        if let Some(claim) = request_load_claim {
            let remote = &mut remotes.paths[position];
            // The exact path owns the lease after queue
            // reservation and before carrier publication;
            // path removal or relay cancellation releases it.
            assert!(
                remote.load_lease.is_none(),
                "conditionally claimed path load must remain unowned before transfer"
            );
            remote.load_lease = Some(claim);
            #[cfg(feature = "lab-diagnostics")]
            lab_diagnostic(
                "request_startup_selection",
                format_args!(
                    "phase=claim_committed stream_id={} path_index={} instance_id={}",
                    self.multipath.stream_id().0,
                    instance.key.index,
                    instance.attachment_id,
                ),
            );
        }
        // Exact Product ownership and its receipt precede
        // the final queue publication under the same fence.
        self.multipath
            .commit_enqueued_request_product_send(context, frame, plan, position, path_count);
        Ok((payload_bytes, accepted_copy_deadline))
    }

    pub(in crate::runtime) fn send_recv_progress(
        &mut self,
        remotes: &mut ReliableRelayRemoteSet,
        context: &ClientPathContext,
        recv_stream: &mut ReliableRecvStream,
        progress: &mut ReliableRecvProgress,
        request: RelayRecvProgressSend,
    ) -> Result<StreamFeedbackPublication, RuntimeError> {
        if !remotes.has_receive_feedback_output() {
            // Closed command admission is not attachment-removal authority.
            // Preserve cumulative feedback until the ordered carrier terminal
            // event removes this exact attachment or a successor accepts it.
            return Ok(StreamFeedbackPublication::default());
        }

        let mut emitted = StreamFeedbackPublication::default();
        let ack_generation_before = progress.ack_generation();
        if progress.should_send_ack(
            recv_stream,
            request.path,
            request.lane,
            context.mux_limits,
            request.force_ack,
        ) {
            let generation = progress.ack_generation();
            let publication = if generation == ack_generation_before {
                remotes.retry_pending_feedback_with_context(context)
            } else {
                #[cfg(feature = "lab-diagnostics")]
                let ack_started = Instant::now();
                let ack_frames = recv_stream.ack_frames();
                let update_frames = recv_stream.take_ack_update();
                #[cfg(feature = "lab-diagnostics")]
                {
                    lab_perf_record("mux.ack_frames", ack_started.elapsed(), ack_frames.len());
                    if let Some(ack_frame) = ack_frames.last() {
                        let (ack_scope_start, ack_ranges, ack_frontier, ack_largest_end) =
                            match ack_frame {
                                Frame::StreamAck {
                                    scope_start,
                                    ranges,
                                    ..
                                } => (
                                    *scope_start,
                                    ranges.len(),
                                    stream_ack_contiguous_frontier(ranges),
                                    ranges.last().map_or(0, |range| range.end),
                                ),
                                _ => unreachable!("ack_frames only returns STREAM_ACK"),
                            };
                        lab_diagnostic(
                            "recv_progress_ack_state",
                            format_args!(
                                "stream_id={} scope_start={:?} ranges={} frontier={} largest_end={} recv_next_offset={} recv_reorder_bytes={} generation={}",
                                self.multipath.stream_id().0,
                                ack_scope_start,
                                ack_ranges,
                                ack_frontier,
                                ack_largest_end,
                                recv_stream.next_offset(),
                                recv_stream.reorder_bytes(),
                                generation,
                            ),
                        );
                    }
                }
                remotes.publish_stream_ack_with_context(
                    context,
                    generation,
                    update_frames,
                    ack_frames,
                )
            };
            if let Some(published_offset) = publication.max_data.published_offset {
                recv_stream.commit_max_data(published_offset);
            }
            emitted.merge(publication);
            #[cfg(feature = "lab-diagnostics")]
            lab_diagnostic(
                "recv_progress_ack_emit",
                format_args!(
                    "stream_id={} cause={} generation={} state_changed={} published={} pending={}",
                    self.multipath.stream_id().0,
                    "recv_progress",
                    generation,
                    generation != ack_generation_before,
                    publication.ack.published,
                    publication.ack.pending,
                ),
            );
        }
        if let Some(max_offset) = request.max_data_offset
            && progress.should_send_max_data_offset(max_offset, request.force_max_data)
        {
            let publication = remotes.publish_max_data_with_context(context, max_offset);
            if let Some(published_offset) = publication.max_data.published_offset {
                recv_stream.commit_max_data(published_offset);
            }
            emitted.merge(publication);
        }
        // A later service pass may clear debt reported by the earlier one.
        emitted.ack.pending = remotes.has_pending_stream_ack_publication();
        emitted.max_data.pending = remotes.has_pending_max_data_publication();
        Ok(emitted)
    }

    pub(in crate::runtime) fn enqueue_tail_reinjection(
        &mut self,
        sender_queue: &mut ReliableRelaySenderQueue,
        context: &ClientPathContext,
        remotes: &ReliableRelayRemoteSet,
        send_stream: &ReliableSendStream,
        lane: TrafficClass,
    ) -> bool {
        self.enqueue_tail_reinjection_inner(
            sender_queue,
            context,
            remotes,
            send_stream,
            lane,
            false,
        )
        .queued
    }

    /// Recovers the exact retained frontier on a measured alternate after the
    /// original owner's immutable fallback, during sending or final drain.
    /// Positive ACK/cache ownership, not a complete negative ACK snapshot,
    /// identifies this work. Exact copy and service bounds still govern it.
    pub(in crate::runtime) fn enqueue_retained_frontier_reinjection(
        &mut self,
        sender_queue: &mut ReliableRelaySenderQueue,
        context: &ClientPathContext,
        remotes: &ReliableRelayRemoteSet,
        send_stream: &ReliableSendStream,
        lane: TrafficClass,
    ) -> RequestCompletionTailEnqueueOutcome {
        self.enqueue_tail_reinjection_inner(sender_queue, context, remotes, send_stream, lane, true)
            .completion_tail
            .unwrap_or_default()
    }

    #[allow(clippy::too_many_arguments)]
    fn enqueue_tail_reinjection_inner(
        &mut self,
        sender_queue: &mut ReliableRelaySenderQueue,
        context: &ClientPathContext,
        remotes: &ReliableRelayRemoteSet,
        send_stream: &ReliableSendStream,
        lane: TrafficClass,
        completion_tail_fallback: bool,
    ) -> RequestTailReinjectionOutcome {
        let last_send_ack_frontier = send_stream.data_ack_frontier();
        let reinjection_horizon = send_stream.next_offset();
        if (!completion_tail_fallback && last_send_ack_frontier == 0)
            || last_send_ack_frontier >= reinjection_horizon
            || send_stream.reinjection_bytes() == 0
        {
            return RequestTailReinjectionOutcome::default();
        }
        let live_snapshots = self
            .multipath
            .owner_capable_instances_with_snapshots(context, remotes, lane);
        if live_snapshots.len() <= 1 {
            return RequestTailReinjectionOutcome::default();
        }
        let live_instances: smallvec::SmallVec<[RelayPathInstance; 16]> = live_snapshots
            .iter()
            .map(|(instance, _)| *instance)
            .collect();
        let exact_frontier_extent = usize::try_from(
            reinjection_horizon
                .min(send_stream.next_offset())
                .saturating_sub(last_send_ack_frontier),
        )
        .unwrap_or(usize::MAX);
        let mut selection_reinjection_quantum = 0usize;
        for (_, snapshot) in &live_snapshots {
            selection_reinjection_quantum =
                selection_reinjection_quantum.max(adaptive_reliable_relay_reinjection_bytes(
                    Some(*snapshot),
                    lane,
                    context.mux_limits,
                ));
            if selection_reinjection_quantum >= exact_frontier_extent {
                break;
            }
        }
        let observed_at = Instant::now();
        if completion_tail_fallback {
            return RequestTailReinjectionOutcome {
                queued: false,
                completion_tail: Some(self.enqueue_completion_tail_reinjection_inner(
                    sender_queue,
                    context,
                    remotes,
                    send_stream,
                    last_send_ack_frontier,
                    reinjection_horizon,
                    lane,
                    &live_instances,
                    &live_snapshots,
                    selection_reinjection_quantum,
                    exact_frontier_extent,
                    observed_at,
                )),
            };
        }
        let live_keys: smallvec::SmallVec<[RelayPathKey; 16]> =
            live_instances.iter().map(|instance| instance.key).collect();
        let reinjection_limit = reliable_live_frontier_reinjection_limit_bytes(
            selection_reinjection_quantum,
            selection_reinjection_quantum,
            exact_frontier_extent,
            send_stream.reinjection_bytes(),
            context.mux_limits,
        );
        let reinjection_limit =
            reliable_live_gap_reinjection_authority(reinjection_limit, reinjection_limit, true);
        if reinjection_limit == 0 {
            return RequestTailReinjectionOutcome::default();
        }
        let reinjection_frames = send_stream.retransmission_frames_for_ranges(
            &[OffsetRange {
                start: last_send_ack_frontier,
                end: reinjection_horizon.min(send_stream.next_offset()),
            }],
            reinjection_limit,
        );
        let mut queued = false;
        let mut accepted_recovery_interval = None::<Duration>;
        for frame in reinjection_frames {
            let expected_owner_instances = self
                .multipath
                .original_transmission_instances_for_frame(&frame, &live_instances);
            let expected_owner_keys = expected_owner_instances
                .iter()
                .map(|instance| instance.key)
                .collect::<Vec<_>>();
            if expected_owner_keys.is_empty()
                || !live_keys
                    .iter()
                    .any(|key| !expected_owner_keys.contains(key))
            {
                break;
            }
            let first_reinjection_after = expected_owner_instances
                .iter()
                .map(|instance| {
                    reliable_data_retransmission_interval(
                        Some(instance.key.underlay),
                        context.reliable_path_snapshot_for_instance(*instance),
                    )
                })
                .max()
                .unwrap_or_default();
            let owner_keys = self.multipath.tail_reinjection_owner_keys(
                &frame,
                &live_instances,
                first_reinjection_after,
            );
            if owner_keys.len() != expected_owner_keys.len() {
                break;
            }
            // Use this exact assignment's retained clock. A later poll
            // can tighten the interval but cannot restart the grace.
            if let Some((start, end, _)) =
                crate::protocol::frame::reliable_stream_frame_extent(&frame)
                && let [owner] = expected_owner_instances.as_slice()
                && owner.key.underlay == UnderlayProtocol::Udp
            {
                let range = OffsetRange { start, end };
                let credit = send_stream.send_credit_bytes();
                let mut review = QueuedRepair::new(lane, sender_queue.data_bytes(), observed_at);
                if let Some((timing, _)) =
                    self.multipath
                        .observe_original_recovery_clock_for_range(range, |id| {
                            live_snapshots
                                .iter()
                                .find(|(i, _)| *i == id)
                                .map(|(_, snap)| *snap)
                        })
                {
                    review = review.credited(credit, timing.fallback_at);
                }
                if self
                    .queued_repair_hold_until(context, remotes, range, None, review)
                    .is_some()
                {
                    break;
                }
            }
            if sender_queue.has_queued_reinjection_overlap(&frame) {
                break;
            }
            if !self
                .multipath
                .tail_reinjection_output_available(context, remotes, &frame, lane)
            {
                break;
            }
            let attempt_recovery_interval = first_reinjection_after;
            let payload_bytes = reliable_stream_frame_accounted_bytes(&frame);
            let cause = RelaySendCause::TailReinjection;
            self.enqueue_reinjection_frame_with_priority(sender_queue, frame, cause, true);
            queued = true;
            accepted_recovery_interval = Some(include_live_owner_recovery_interval(
                accepted_recovery_interval,
                attempt_recovery_interval,
            ));
            #[cfg(feature = "lab-diagnostics")]
            lab_diagnostic(
                "reinjection",
                format_args!(
                    "stream_id={} original_underlay={:?} owner_index={} cause=live_original_tail queued=true payload_bytes={}",
                    self.multipath.stream_id().0,
                    owner_keys[0].underlay,
                    owner_keys[0].index,
                    payload_bytes,
                ),
            );
            #[cfg(not(feature = "lab-diagnostics"))]
            let _ = payload_bytes;
        }
        if let Some(recovery_interval) = accepted_recovery_interval {
            // Owner age was proven above for every accepted frame. Linearize
            // the retained successor observation at the end of the successful
            // batch without making it authority for this due cause.
            let accepted_at = Instant::now();
            if self.live_owner_frontier_floor_ready(accepted_at) {
                self.record_live_owner_frontier_floor_attempt(accepted_at, recovery_interval);
            }
        }
        RequestTailReinjectionOutcome {
            queued,
            completion_tail: None,
        }
    }

    #[allow(clippy::too_many_arguments)]
    fn enqueue_completion_tail_reinjection_inner(
        &mut self,
        sender_queue: &mut ReliableRelaySenderQueue,
        context: &ClientPathContext,
        remotes: &ReliableRelayRemoteSet,
        send_stream: &ReliableSendStream,
        frontier: u64,
        horizon: u64,
        lane: TrafficClass,
        live_instances: &[RelayPathInstance],
        live_snapshots: &[(RelayPathInstance, PathSnapshot)],
        selection_reinjection_quantum: usize,
        exact_frontier_extent: usize,
        observed_at: Instant,
    ) -> RequestCompletionTailEnqueueOutcome {
        let selection_limit = reliable_live_frontier_reinjection_limit_bytes(
            selection_reinjection_quantum,
            selection_reinjection_quantum,
            exact_frontier_extent,
            send_stream.reinjection_bytes(),
            context.mux_limits,
        );
        // Only the ranked prefix can influence this transaction. Restrict the
        // owner sweep before collecting/sorting flights, not after discovering
        // an arbitrarily long uniform suffix and querying the prefix again.
        let range = OffsetRange {
            start: frontier,
            end: horizon
                .min(send_stream.next_offset())
                .min(frontier.saturating_add(selection_limit as u64)),
        };
        let attached_instances: smallvec::SmallVec<[RelayPathInstance; 16]> =
            remotes.paths.iter().map(|path| path.instance()).collect();
        let Some(scoring_frontier) = self
            .multipath
            .live_owner_uniform_frontier(range, &attached_instances)
        else {
            return RequestCompletionTailEnqueueOutcome::default();
        };
        if scoring_frontier.owners.len() != 1
            || !live_instances.contains(&scoring_frontier.owners[0])
        {
            return RequestCompletionTailEnqueueOutcome::default();
        }
        // An earlier owner/copy boundary supplies a shorter valid frontier;
        // requiring the whole requested quantum would change admission.
        let scoring_range = scoring_frontier.range;
        let scoring_extent = flight_interval_bytes(scoring_range.start, scoring_range.end);
        if scoring_extent == 0 {
            return RequestCompletionTailEnqueueOutcome::default();
        }
        if !live_instances
            .iter()
            .any(|instance| !scoring_frontier.owners.contains(instance))
        {
            return RequestCompletionTailEnqueueOutcome::default();
        }
        let snapshot = |instance| {
            live_snapshots
                .iter()
                .find(|(id, _)| *id == instance)
                .map(|(_, s)| *s)
                .or_else(|| context.reliable_path_snapshot_for_instance(instance))
        };
        let retained = if scoring_frontier.owners[0].key.underlay == UnderlayProtocol::Udp {
            self.multipath
                .observe_original_recovery_clock_for_range(scoring_range, snapshot)
                .map(|(timing, _)| timing)
        } else {
            reliable_data_ack_gap_timing_for_assignments(
                &scoring_frontier.owner_assignments,
                |instance| (instance.key.underlay, snapshot(instance)),
            )
        };
        let Some(owner_recovery_timing) = retained else {
            return RequestCompletionTailEnqueueOutcome::default();
        };
        let owner_recovery_deadline = self.completion_tail_owner_fallback.observe(
            scoring_range,
            &scoring_frontier.owners,
            owner_recovery_timing,
        );
        if observed_at < owner_recovery_deadline {
            return RequestCompletionTailEnqueueOutcome {
                owner_fallback_deadline: Some(owner_recovery_deadline),
                ..RequestCompletionTailEnqueueOutcome::default()
            };
        }
        // The owner's carrier custody holds an in-transit frontier back from
        // optional repair (RFC 15.2.4); check before cloning cached frames so a
        // live hold does no wasted frame copies and returns its exact deadline.
        if let Some(until) = self.queued_repair_hold_until(
            context,
            remotes,
            scoring_range,
            None,
            QueuedRepair::new(lane, sender_queue.data_bytes(), observed_at)
                .credited(send_stream.send_credit_bytes(), owner_recovery_deadline),
        ) {
            self.completion_tail_owner_fallback.hold_until(until);
            return RequestCompletionTailEnqueueOutcome {
                held_by_custody: true,
                owner_fallback_deadline: Some(until),
                ..RequestCompletionTailEnqueueOutcome::default()
            };
        }
        let Some(scoring_frames) =
            exact_contiguous_retransmission_frames(send_stream, scoring_range)
        else {
            return RequestCompletionTailEnqueueOutcome::default();
        };
        let preview = scoring_frames
            .first()
            .expect("non-empty exact cache prefix")
            .clone();

        // A copy on any still-attached output owns the same-range repeat
        // delay, even if that output is no longer eligible for new work.
        // Merely excluding its target would allow an immediate copy on C.
        // Preserve the existing accepted-copy deadline/wake and stop at the
        // retained prefix instead of skipping to unsuppressed suffix data.
        if let Some(suppression_deadline) = scoring_frames
            .iter()
            .filter_map(|frame| self.reinjection_suppression_deadline_for_frame(frame, remotes))
            .min()
        {
            return RequestCompletionTailEnqueueOutcome {
                retry_after: Some(suppression_deadline),
                ..RequestCompletionTailEnqueueOutcome::default()
            };
        }

        let target_observation = self
            .multipath
            .tail_reinjection_fallback_service_target_observation_for_extent(
                context,
                remotes,
                &preview,
                lane,
                sender_queue,
                send_stream.reinjection_bytes(),
                context.mux_limits,
                scoring_extent,
                &scoring_frontier.avoid,
            );
        let Some(target) = target_observation.target else {
            return RequestCompletionTailEnqueueOutcome {
                blocked_for_carrier_capacity: target_observation.target_service_exhausted,
                waiting_for_path_model_publication: target_observation
                    .waiting_for_path_model_publication,
                ..RequestCompletionTailEnqueueOutcome::default()
            };
        };
        if scoring_frontier.avoid.contains(&target.identity.instance) {
            return RequestCompletionTailEnqueueOutcome::default();
        }
        let target_reinjection_quantum = adaptive_reliable_relay_reinjection_bytes(
            Some(target.snapshot),
            lane,
            context.mux_limits,
        );
        let frontier_limit = reliable_live_frontier_reinjection_limit_bytes(
            target_reinjection_quantum,
            selection_reinjection_quantum,
            scoring_extent,
            send_stream.reinjection_bytes(),
            context.mux_limits,
        )
        .min(target.service_limit_bytes);
        let service_limit = reliable_live_gap_reinjection_authority(
            target.service_limit_bytes,
            frontier_limit,
            true,
        );
        if service_limit == 0 {
            return RequestCompletionTailEnqueueOutcome {
                blocked_for_carrier_capacity: target.service_limit_bytes == 0,
                ..RequestCompletionTailEnqueueOutcome::default()
            };
        }
        let applied_extent = service_limit.min(scoring_extent);
        let apply_range = OffsetRange {
            start: frontier,
            end: frontier.saturating_add(applied_extent as u64),
        };
        let Some(frames) = exact_contiguous_retransmission_frames(send_stream, apply_range) else {
            return RequestCompletionTailEnqueueOutcome::default();
        };
        let frames = preserve_reinjection_frontier_quantum(frames, frontier_limit);
        let cause = RelaySendCause::CompletionTailReinjection(target.identity);
        let mut queued = false;
        let mut accepted_recovery_interval = None::<Duration>;
        for frame in frames {
            if sender_queue.has_queued_reinjection_overlap(&frame) {
                break;
            }
            self.enqueue_reinjection_frame_with_priority(sender_queue, frame, cause, true);
            queued = true;
            accepted_recovery_interval = Some(include_live_owner_recovery_interval(
                accepted_recovery_interval,
                target.recovery_interval,
            ));
        }
        if let Some(recovery_interval) = accepted_recovery_interval {
            // The exact original-owner age was proven before target binding.
            // Retain one non-accumulating successor observation for this batch.
            let accepted_at = Instant::now();
            if self.live_owner_frontier_floor_ready(accepted_at) {
                self.record_live_owner_frontier_floor_attempt(accepted_at, recovery_interval);
            }
        }
        RequestCompletionTailEnqueueOutcome {
            queued,
            blocked_for_carrier_capacity: false,
            waiting_for_path_model_publication: false,
            held_by_custody: false,
            owner_fallback_deadline: None,
            retry_after: None,
        }
    }

    /// Observe obligations once per cooperative Dispatch batch. These are
    /// offsets and exact owners, not queued payload or reserved target service.
    pub(in crate::runtime) fn collect_request_path_recovery(
        &self,
        remotes: &ReliableRelayRemoteSet,
        sender_queue: &ReliableRelaySenderQueue,
    ) -> RequestPathRecoveryBatch {
        let mut batch = RequestPathRecoveryBatch::default();
        let owners = self.multipath.request_recovery_original_paths(remotes);
        if owners.is_empty() {
            return batch;
        }
        let mut copy_ranges = self.multipath.recovery_copy_ranges();
        copy_ranges.retain(|(instance, _)| remotes.contains_path_instance(*instance));
        let queued_ranges =
            normalize_offset_ranges(sender_queue.queued_reinjection_ranges().collect());
        let mut boundaries = copy_ranges
            .iter()
            .flat_map(|(_, ranges)| ranges.iter().flat_map(|range| [range.start, range.end]))
            .collect::<Vec<_>>();
        boundaries.extend(
            queued_ranges
                .iter()
                .flat_map(|range| [range.start, range.end]),
        );
        boundaries.sort_unstable();
        boundaries.dedup();
        for original_instance in owners {
            let recovery = self
                .multipath
                .path_recovery_state(remotes, original_instance);
            batch.retry_deadline = match (batch.retry_deadline, recovery.retry_deadline) {
                (Some(current), Some(deadline)) => Some(current.min(deadline)),
                (None, deadline) => deadline,
                (current, None) => current,
            };
            for range in recovery.uncovered_ranges {
                let mut start = range.start;
                let first = boundaries.partition_point(|boundary| *boundary <= start);
                for end in boundaries[first..]
                    .iter()
                    .copied()
                    .take_while(|end| *end < range.end)
                    .chain(std::iter::once(range.end))
                {
                    let queued_index = queued_ranges.partition_point(|range| range.end <= start);
                    batch.ranges.push(RequestPathRecoveryRange {
                        owner: original_instance,
                        range: OffsetRange { start, end },
                        queued: queued_ranges
                            .get(queued_index)
                            .is_some_and(|range| range.start < end),
                        copy_owners: copy_ranges
                            .iter()
                            .filter_map(|(instance, ranges)| {
                                let index = ranges.partition_point(|range| range.end <= start);
                                ranges
                                    .get(index)
                                    .is_some_and(|range| range.start < end)
                                    .then_some(*instance)
                            })
                            .collect(),
                    });
                    start = end;
                }
            }
        }
        batch.ranges.sort_by_key(|entry| entry.range.start);
        batch
    }

    /// Select the lowest currently serviceable due range before assigning any
    /// target credit. A rejected target/range remains in the flight ledger;
    /// only this finite batch cursor advances so independent targets can run.
    pub(in crate::runtime) fn dispatch_next_request_path_recovery(
        &mut self,
        batch: &mut RequestPathRecoveryBatch,
        context: &ClientPathContext,
        remotes: &mut ReliableRelayRemoteSet,
        send_stream: &ReliableSendStream,
        sender_queue: &ReliableRelaySenderQueue,
    ) -> Result<Option<ClientQueuedDispatch>, RuntimeError> {
        while let Some(entry) = batch.ranges.get(batch.next_range).cloned() {
            if entry.queued {
                // The queue union is immutable for this serialized batch and
                // this entire range lies within it. Native credit/cache slices
                // cannot change overlap; no per-frame queue scan is needed.
                // Queue removal owns the actor's subsequent rediscovery wake.
                batch.next_range += 1;
                batch.rejected_targets.clear();
                continue;
            }
            let Some(preview) =
                send_stream.first_retransmission_frame_for_range(entry.range, usize::MAX)
            else {
                batch.next_range += 1;
                batch.rejected_targets.clear();
                continue;
            };
            let unbound_cause = if remotes.contains_path_instance(entry.owner) {
                RelaySendCause::StalePathReinjection(entry.owner)
            } else {
                RelaySendCause::PathFailureReinjection
            };
            let mut excluded_targets =
                self.multipath
                    .reinjection_avoid_instances(&preview, unbound_cause, remotes);
            if !excluded_targets.contains(&entry.owner) {
                excluded_targets.push(entry.owner);
            }
            for instance in &entry.copy_owners {
                if !excluded_targets.contains(instance) {
                    excluded_targets.push(*instance);
                }
            }
            for instance in &batch.rejected_targets {
                if !excluded_targets.contains(instance) {
                    excluded_targets.push(*instance);
                }
            }
            let (target, _) = self.multipath.reinjection_path_snapshot(
                context,
                remotes,
                &excluded_targets,
                sender_queue,
                send_stream.reinjection_bytes(),
                context.mux_limits,
            );
            let Some((instance, _, limit)) = target else {
                batch.blocked_for_carrier_capacity = true;
                batch.next_range += 1;
                batch.rejected_targets.clear();
                continue;
            };
            let frame = send_stream
                .first_retransmission_frame_for_range(entry.range, limit)
                .expect("positive exact target service and retained preview");
            let Frame::StreamData {
                offset,
                ref payload,
                ..
            } = frame
            else {
                unreachable!("retained cache contains only stream data")
            };
            let payload_bytes = payload.len();
            let end = offset.saturating_add(payload_bytes as u64);
            let target = ClientReinjectionOutputIdentity { instance };
            let cause = match unbound_cause {
                RelaySendCause::StalePathReinjection(owner) => {
                    RelaySendCause::ClientStalePathReinjection { owner, target }
                }
                _ => RelaySendCause::ClientPathFailureReinjection(target),
            };
            match self.send_frame_at_frontier(
                context,
                remotes,
                frame,
                cause,
                None,
                ReliableDataAckFrontierState::Live,
                Some(RequestReinjectionQueueContext {
                    queue: sender_queue,
                    exclude_front: false,
                }),
            ) {
                Ok(outcome) => {
                    // Discovery and failed Apply attempts consume no optional
                    // traffic account. An actual committed copy counts once.
                    self.optional_reinjection.record_reinjection(payload_bytes);
                    let deadline = outcome
                        .accepted_copy_deadline
                        .expect("committed structural copy owns its exact deadline");
                    batch.retry_deadline = Some(
                        batch
                            .retry_deadline
                            .map_or(deadline, |old| old.min(deadline)),
                    );
                    batch.ranges[batch.next_range].range.start = end;
                    if end >= entry.range.end {
                        batch.next_range += 1;
                        batch.rejected_targets.clear();
                    }
                    return Ok(Some(ClientQueuedDispatch::Reinjection {
                        payload_bytes,
                        accepted_copy_deadline: deadline,
                    }));
                }
                Err(error)
                    if matches!(error, RuntimeError::SenderServiceBlocked)
                        || reliable_path_error_is_migratable(&error) =>
                {
                    batch.rejected_targets.push(instance);
                    // Retry this same lowest range on another exact target;
                    // only after all are unavailable can a later range run.
                }
                Err(error) => return Err(error),
            }
        }
        Ok(None)
    }

    fn record_decision(
        &self,
        path_key: RelayPathKey,
        payload_bytes: usize,
        frame: &Frame,
        cause: RelaySendCause,
    ) {
        #[cfg(feature = "lab-diagnostics")]
        {
            let (frame_offset, frame_end_offset) = match frame {
                Frame::StreamData {
                    offset, payload, ..
                } => (*offset, offset.saturating_add(payload.len() as u64)),
                _ => (0, 0),
            };
            lab_sender_service_decision(
                "client",
                None,
                self.multipath.stream_id().0,
                "primary",
                sender_service_frame_kind(frame),
                payload_bytes,
                None,
                format_args!(
                    "cause={} path_underlay={:?} path_index={} pacing_bytes={} reinjection={} frame_offset={} frame_end_offset={}",
                    cause.as_str(),
                    path_key.underlay,
                    path_key.index,
                    reliable_path_frame_pacing_bytes(frame),
                    cause.is_reinjection(),
                    frame_offset,
                    frame_end_offset,
                ),
            );
        }
        #[cfg(not(feature = "lab-diagnostics"))]
        {
            let _ = (path_key, payload_bytes, frame, cause);
        }
    }
}

#[cfg(test)]
fn emit_request_frame_with_mode(
    stream: &ReliablePathStreamHandle,
    frame: Frame,
    lane: TrafficClass,
    emit_mode: CarrierEmitMode,
    reinjection: bool,
) -> Result<(), RuntimeError> {
    let commands = fixed_request_output_commands(&stream.output)?;
    let reservation =
        reserve_request_frame_with_mode(commands, frame, lane, emit_mode, reinjection)
            .map_err(RequestFrameAdmissionError::into_runtime)?;
    reservation.commit();
    Ok(())
}

fn fixed_request_output_commands(
    output: &ReliablePathStreamOutput,
) -> Result<&ReliablePathCommandSender, RuntimeError> {
    match output {
        ReliablePathStreamOutput::Fixed(fixed) => Ok(fixed.commands()),
        ReliablePathStreamOutput::Switchable(_) => {
            Err(RuntimeError::Protocol("request relay path is not fixed"))
        }
    }
}

fn reserve_request_frame_with_mode<'a>(
    commands: &'a ReliablePathCommandSender,
    frame: Frame,
    lane: TrafficClass,
    emit_mode: CarrierEmitMode,
    reinjection: bool,
) -> Result<ReliablePathFrameReservation<'a>, RequestFrameAdmissionError> {
    let result = if reinjection {
        commands.try_reserve_reinjection_frame(frame, lane)
    } else {
        emit_mode.try_reserve_frame(commands, frame, lane)
    };
    result.map_err(RequestFrameAdmissionError::from_runtime)
}

/// Request-local classification of synchronous command admission.
///
/// At this boundary the caller still owns a generation-fenced exact attachment,
/// so a closed command pipe means its ordered terminal is pending rather than
/// that Product membership is already absent.
#[derive(Debug)]
enum RequestFrameAdmissionError {
    ServiceBlocked,
    OrderedTerminalPending,
    // Source/claim failures do not implicate the selected carrier. In
    // particular they must never enter the Runtime path-retirement branch.
    SourceChanged,
    Source(StreamError),
    Runtime(RuntimeError),
}

impl RequestFrameAdmissionError {
    fn from_runtime(error: RuntimeError) -> Self {
        match error {
            RuntimeError::SenderServiceBlocked => Self::ServiceBlocked,
            RuntimeError::ReliablePathSessionClosed => Self::OrderedTerminalPending,
            error => Self::Runtime(error),
        }
    }

    fn into_runtime(self) -> RuntimeError {
        match self {
            Self::ServiceBlocked => RuntimeError::SenderServiceBlocked,
            Self::OrderedTerminalPending => RuntimeError::ReliablePathSessionClosed,
            Self::SourceChanged => RuntimeError::SenderServiceBlocked,
            Self::Source(error) => RuntimeError::Stream(error),
            Self::Runtime(error) => error,
        }
    }
}

#[cfg(test)]
#[path = "tests_request.rs"]
mod tests;

#[cfg(test)]
#[path = "tests_c3_common.rs"]
mod tests_c3_common;
