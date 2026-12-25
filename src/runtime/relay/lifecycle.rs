//! Client relay progress, additional-path establishment, and recovery lifecycle.
//!
//! The bidirectional actor remains in `control`; this owner decides when
//! progress is authoritative, when completion is safe, and how path loss or
//! stalls open and attach replacement carriers.

use super::client::ClientRelayPathOpenSuppressions;
use super::open::{
    ReliableRelayOpenSpec, open_remote_stream_for_relay_path, relay_path_open_error_is_retryable,
};
use super::remote::{
    ReliableRelayAttachInput, ReliableRelayAttachMode, ReliableRelayAttachPlan,
    ReliableRelayPathLanes, begin_reliable_relay_attach_with_claims_and_suppressions,
    reliable_relay_attach_payload_bytes, reliable_relay_path_open_candidates_after_suppression,
    reliable_relay_reinjection_path_candidates,
};
#[cfg(feature = "lab-diagnostics")]
use crate::lab_diagnostics::lab_diagnostic;
use crate::model::capacity::{QUIC_PERSISTENT_CONGESTION_THRESHOLD, reliable_relay_buffer_len};
use crate::model::path::{CarrierPathInstanceId, RelayPathInstance, RelayPathKey};
use crate::model::timing::peer_pto_from_snapshot;
use crate::mux::MuxLimits;
use crate::mux::stream::{ReliableRecvStream, ReliableSendStream};
use crate::protocol::{Frame, StreamId, UnderlayProtocol};
use crate::runtime::error::RuntimeError;
use crate::runtime::path::ClientPathContext;
use crate::runtime::path::model::path_allows_automatic_bulk_use;
use crate::runtime::stream::{
    OpenedRemoteStream, ReliableRelayAttachOutcome, ReliableRelayOpenedStartup,
    ReliableRelayRemoteSet, ReliableRelayReturnPlan,
};
use crate::scheduler::{PathSnapshot, TrafficClass};
use std::collections::{HashMap, HashSet};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Instant;
use tokio::sync::mpsc;

static NEXT_RELAY_ADDITIONAL_PATH_OPEN_GENERATION: AtomicU64 = AtomicU64::new(1);

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) struct RelayAdditionalPathOpenGeneration(u64);

fn next_relay_additional_path_open_generation() -> RelayAdditionalPathOpenGeneration {
    let mut generation = NEXT_RELAY_ADDITIONAL_PATH_OPEN_GENERATION.fetch_add(1, Ordering::Relaxed);
    if generation == 0 {
        generation = NEXT_RELAY_ADDITIONAL_PATH_OPEN_GENERATION.fetch_add(1, Ordering::Relaxed);
    }
    RelayAdditionalPathOpenGeneration(generation)
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ReliableReturnCandidateSettlement {
    Unresolved,
    Opening,
    Accepted(RelayPathInstance),
    Failed,
    /// The prefix closed before this optional enrollment was retained.
    Omitted,
}

/// Serialized requester state for the one-shot response return-plan round.
///
/// This state owns no Product score, rate, queue, or retry clock. It only
/// resolves the immutable exact carrier transcript and retains FINAL until
/// response progress proves that the peer applied it.
pub(super) struct ClientReliableReturnPlan {
    plan: Arc<ReliableRelayReturnPlan>,
    bound_instances: Vec<Option<CarrierPathInstanceId>>,
    settlements: Vec<ReliableReturnCandidateSettlement>,
    response_triggered: bool,
    final_retained: Option<Vec<u8>>,
    done: bool,
}

impl ClientReliableReturnPlan {
    pub(super) fn from_initial_open(
        startup: ReliableRelayOpenedStartup,
        opening_instance: RelayPathInstance,
    ) -> Result<Self, RuntimeError> {
        let opening =
            startup
                .plan
                .candidate(startup.opening_ordinal)
                .ok_or(RuntimeError::Protocol(
                    "opening return ordinal is out of range",
                ))?;
        if opening.key != opening_instance.key
            || opening
                .path_instance_id
                .is_some_and(|frozen| frozen != opening_instance.path_instance_id)
        {
            return Err(RuntimeError::Protocol(
                "opening return ordinal does not bind the accepted exact carrier",
            ));
        }
        let mut settlements =
            vec![ReliableReturnCandidateSettlement::Unresolved; startup.plan.candidates().len()];
        settlements[usize::from(startup.opening_ordinal)] =
            ReliableReturnCandidateSettlement::Accepted(opening_instance);
        for ordinal in startup.failed_ordinals {
            let settlement =
                settlements
                    .get_mut(usize::from(ordinal))
                    .ok_or(RuntimeError::Protocol(
                        "failed return ordinal is out of range",
                    ))?;
            if !matches!(settlement, ReliableReturnCandidateSettlement::Unresolved) {
                return Err(RuntimeError::Protocol(
                    "initial return ordinal settled more than once",
                ));
            }
            *settlement = ReliableReturnCandidateSettlement::Failed;
        }
        let done = settlements.len() == 1;
        let mut bound_instances = startup
            .plan
            .candidates()
            .iter()
            .map(|candidate| candidate.path_instance_id)
            .collect::<Vec<_>>();
        bound_instances[usize::from(startup.opening_ordinal)] =
            Some(opening_instance.path_instance_id);
        Ok(Self {
            plan: startup.plan,
            bound_instances,
            settlements,
            response_triggered: false,
            final_retained: None,
            done,
        })
    }

    #[cfg(test)]
    pub(super) fn plan(&self) -> &Arc<ReliableRelayReturnPlan> {
        &self.plan
    }

    pub(super) fn is_done(&self) -> bool {
        self.done
    }

    pub(super) fn observe_response_frontier(&mut self, frontier: u64) -> bool {
        if self.done {
            return false;
        }
        if self.final_retained.is_some() {
            if frontier > self.plan.trigger_bytes() {
                self.done = true;
                self.final_retained = None;
            }
            return false;
        }
        if !self.response_triggered && frontier >= self.plan.trigger_bytes() {
            self.response_triggered = true;
            return true;
        }
        false
    }

    pub(super) fn observe_response_terminal(
        &mut self,
        final_offset: u64,
        contiguous_frontier: u64,
    ) {
        if self.done {
            return;
        }
        if final_offset > self.plan.trigger_bytes() || contiguous_frontier >= final_offset {
            self.done = true;
            self.final_retained = None;
            return;
        }
        // A terminal declaration received ahead of missing low response bytes
        // does not prove that a server-enrolled attachment has no exclusive
        // copy. Do not create new startup work after FIN, but let operations
        // already in flight settle and publish the exact retained/omitted
        // receipt before the peer recovers any ghost-owned range.
        self.response_triggered = true;
        for settlement in &mut self.settlements {
            if matches!(settlement, ReliableReturnCandidateSettlement::Unresolved) {
                *settlement = ReliableReturnCandidateSettlement::Failed;
            }
        }
    }

    fn candidate_settlement_mut(
        &mut self,
        ordinal: u8,
    ) -> Result<&mut ReliableReturnCandidateSettlement, RuntimeError> {
        self.settlements
            .get_mut(usize::from(ordinal))
            .ok_or(RuntimeError::Protocol(
                "return startup ordinal is out of range",
            ))
    }

    pub(super) fn begin_candidate_for_open(
        &mut self,
        key: RelayPathKey,
        path_instance_id: Option<CarrierPathInstanceId>,
    ) -> Option<u8> {
        if self.done || self.final_retained.is_some() {
            return None;
        }
        let candidate = self.plan.candidate_for_key(key)?;
        let ordinal = candidate.ordinal;
        let index = usize::from(ordinal);
        if let Some(frozen) = self.bound_instances[index]
            && path_instance_id != Some(frozen)
        {
            return None;
        }
        if !matches!(
            self.settlements[index],
            ReliableReturnCandidateSettlement::Unresolved
        ) {
            return None;
        }
        if let Some(path_instance_id) = path_instance_id {
            self.bound_instances[index] = Some(path_instance_id);
        }
        self.settlements[index] = ReliableReturnCandidateSettlement::Opening;
        Some(ordinal)
    }

    /// Closes unstarted optional startup candidates immediately after initial
    /// `CREATE` acceptance so the requester can publish `FINAL` alongside its
    /// first request data instead of stalling for one RTT at `trigger_bytes`.
    /// Any candidate already `Opening` remains governed by settlement or `h`;
    /// later multipath capacity attaches as `ORDINARY` (RFC Section 8.1).
    pub(super) fn omit_unstarted_candidates_after_create(&mut self) {
        if self.done || self.final_retained.is_some() {
            return;
        }
        for settlement in &mut self.settlements {
            if matches!(settlement, ReliableReturnCandidateSettlement::Unresolved) {
                *settlement = ReliableReturnCandidateSettlement::Omitted;
            }
        }
    }

    /// Close optional enrollment only after the actual contiguous h frontier.
    /// A pending or unused candidate is omitted, not evidence of carrier failure.
    /// The actor fences those operations before publishing the immutable FINAL.
    pub(super) fn omit_unfinished_candidates_at_response_trigger(&mut self) {
        if self.done || self.final_retained.is_some() || !self.response_triggered {
            return;
        }
        for ordinal in 0..self.settlements.len() {
            if matches!(
                self.settlements[ordinal],
                ReliableReturnCandidateSettlement::Unresolved
                    | ReliableReturnCandidateSettlement::Opening
            ) {
                self.settlements[ordinal] = ReliableReturnCandidateSettlement::Omitted;
            }
        }
    }

    pub(super) fn settle_failed(&mut self, ordinal: u8) -> Result<(), RuntimeError> {
        let settlement = self.candidate_settlement_mut(ordinal)?;
        if !matches!(settlement, ReliableReturnCandidateSettlement::Opening) {
            return Err(RuntimeError::Protocol(
                "return startup failure did not settle one opening ordinal",
            ));
        }
        *settlement = ReliableReturnCandidateSettlement::Failed;
        Ok(())
    }

    pub(super) fn settle_accepted(
        &mut self,
        ordinal: u8,
        instance: RelayPathInstance,
    ) -> Result<(), RuntimeError> {
        let candidate = self.plan.candidate(ordinal).ok_or(RuntimeError::Protocol(
            "accepted return ordinal is out of range",
        ))?;
        if candidate.key != instance.key {
            return Err(RuntimeError::Protocol(
                "return startup successor cannot inherit a frozen ordinal",
            ));
        }
        let binding = &mut self.bound_instances[usize::from(ordinal)];
        if binding.is_some_and(|frozen| frozen != instance.path_instance_id) {
            return Err(RuntimeError::Protocol(
                "return startup successor cannot inherit a frozen ordinal",
            ));
        }
        *binding = Some(instance.path_instance_id);
        let settlement = self.candidate_settlement_mut(ordinal)?;
        if !matches!(settlement, ReliableReturnCandidateSettlement::Opening) {
            return Err(RuntimeError::Protocol(
                "return startup acceptance did not settle one opening ordinal",
            ));
        }
        *settlement = ReliableReturnCandidateSettlement::Accepted(instance);
        Ok(())
    }

    pub(super) fn bound_instance(&self, ordinal: u8) -> Option<CarrierPathInstanceId> {
        self.bound_instances
            .get(usize::from(ordinal))
            .copied()
            .flatten()
    }

    pub(super) fn prepare_final(&mut self, remotes: &ReliableRelayRemoteSet) -> Option<&[u8]> {
        if self.done || self.final_retained.is_some() {
            return self.final_retained.as_deref();
        }
        if self.settlements.iter().any(|settlement| {
            matches!(
                settlement,
                ReliableReturnCandidateSettlement::Unresolved
                    | ReliableReturnCandidateSettlement::Opening
            )
        }) {
            return None;
        }
        let retained = self
            .settlements
            .iter()
            .enumerate()
            .filter_map(|(ordinal, settlement)| {
                let ReliableReturnCandidateSettlement::Accepted(instance) = settlement else {
                    return None;
                };
                remotes
                    .contains_path_instance(*instance)
                    .then_some(ordinal as u8)
            })
            .collect::<Vec<_>>();
        self.final_retained = Some(retained);
        self.final_retained.as_deref()
    }

    #[cfg(test)]
    fn settlement(&self, ordinal: u8) -> Option<ReliableReturnCandidateSettlement> {
        self.settlements.get(usize::from(ordinal)).copied()
    }
}

pub(super) fn reliable_relay_lane_changed(previous: TrafficClass, current: TrafficClass) -> bool {
    previous != current
}

pub(super) fn reliable_relay_can_send_pending_fin(
    pending_local_fin: bool,
    sender_queue_empty: bool,
) -> bool {
    pending_local_fin && sender_queue_empty
}

pub(super) fn reliable_relay_queued_send_blocked_for_retry(
    sender_queue_empty: bool,
    sender_retry_at: Option<tokio::time::Instant>,
) -> bool {
    !sender_queue_empty && sender_retry_at.is_some()
}

// Keep the relay and stream owners visible across the asynchronous attach boundary.
#[allow(clippy::too_many_arguments)]
pub(super) fn try_handle_additional_path_open_result(
    stream_id: StreamId,
    remotes: &mut ReliableRelayRemoteSet,
    send_stream: &mut ReliableSendStream,
    resend_fin: bool,
    output_lane: TrafficClass,
    additional_path_open: RelayAdditionalPathOpenResult,
    pending_count: usize,
    last_stream_progress_at: &mut Instant,
) -> Result<Option<ReliableRelayAttachMode>, RuntimeError> {
    #[cfg(not(feature = "lab-diagnostics"))]
    let _ = (stream_id, pending_count);
    let mode = additional_path_open.mode;
    match additional_path_open.result {
        Ok(opened) => {
            if additional_path_open
                .startup_expected_instance
                .is_some_and(|expected| opened.path_instance_id() != expected)
            {
                // A successor may use this configured slot as ordinary later
                // topology, but it cannot complete the predecessor's frozen
                // startup ordinal.
                opened.retire_uncommitted();
                return Ok(None);
            }
            #[cfg(feature = "lab-diagnostics")]
            let lane = opened.stream().lane;
            if resend_fin
                && let Err(err) =
                    opened
                        .stream()
                        .try_enqueue_request_control_frame(Frame::StreamFin {
                            stream_id,
                            final_offset: send_stream.next_offset(),
                        })
            {
                // The completed open never entered attachment-set ownership.
                // Retire it through the carrier mailbox so bounded control
                // capacity cannot delay an armed Product recovery deadline.
                opened.retire_uncommitted();
                #[cfg(not(feature = "lab-diagnostics"))]
                let _ = err;
                #[cfg(feature = "lab-diagnostics")]
                lab_diagnostic(
                    "relay_additional_path_open_attach_control_failed",
                    format_args!(
                        "stream_id={} path_underlay={:?} path_index={} mode={:?} error={}",
                        stream_id.0,
                        additional_path_open.key.underlay,
                        additional_path_open.key.index,
                        mode,
                        err,
                    ),
                );
                return Ok(None);
            }
            match remotes.try_attach_candidate(opened, resend_fin)? {
                ReliableRelayAttachOutcome::Attached => {
                    // Demand may change while the open future is pending.
                    // Attachment commits to the stream owner's current output
                    // lane, never the stale lane captured by that future.
                    remotes.set_lane(output_lane);
                    send_stream.update_max_offset(remotes.max_offset());
                    *last_stream_progress_at = Instant::now();
                    #[cfg(feature = "lab-diagnostics")]
                    lab_diagnostic(
                        "relay_additional_path_open_attached",
                        format_args!(
                            "stream_id={} path_underlay={:?} path_index={} pending={}",
                            stream_id.0,
                            additional_path_open.key.underlay,
                            additional_path_open.key.index,
                            pending_count,
                        ),
                    );
                    Ok(Some(mode))
                }
                ReliableRelayAttachOutcome::RejectedDuplicate => {
                    #[cfg(feature = "lab-diagnostics")]
                    lab_diagnostic(
                        "relay_additional_path_open_duplicate_closed",
                        format_args!(
                            "stream_id={} path_underlay={:?} path_index={} lane={:?} pending={}",
                            stream_id.0,
                            additional_path_open.key.underlay,
                            additional_path_open.key.index,
                            lane,
                            pending_count,
                        ),
                    );
                    Ok(None)
                }
            }
        }
        Err(err @ (RuntimeError::ExactIdentityExhausted | RuntimeError::RemoteReset(_))) => {
            Err(err)
        }
        Err(RuntimeError::ReliablePathAttachmentRefused) => {
            // Attachment refusal is stream-local and says nothing about the
            // health of the authenticated carrier.
            Ok(None)
        }
        Err(err) if relay_path_open_error_is_retryable(additional_path_open.key.underlay, &err) => {
            // Retryability controls only Product work reselection. The exact
            // carrier actor independently owns carrier-instance failure.
            #[cfg(feature = "lab-diagnostics")]
            lab_diagnostic(
                "relay_additional_path_open_failed",
                format_args!(
                    "stream_id={} path_underlay={:?} path_index={} retryable=true error={}",
                    stream_id.0,
                    additional_path_open.key.underlay,
                    additional_path_open.key.index,
                    err,
                ),
            );
            Ok(None)
        }
        Err(err) => {
            #[cfg(not(feature = "lab-diagnostics"))]
            let _ = &err;
            #[cfg(feature = "lab-diagnostics")]
            lab_diagnostic(
                "relay_additional_path_open_failed",
                format_args!(
                    "stream_id={} path_underlay={:?} path_index={} retryable=false error={}",
                    stream_id.0,
                    additional_path_open.key.underlay,
                    additional_path_open.key.index,
                    err,
                ),
            );
            Ok(None)
        }
    }
}

#[cfg(test)]
// This test adapter mirrors the complete asynchronous path-open ownership
// envelope and deliberately adds no second fixture-only aggregate.
#[allow(clippy::too_many_arguments)]
pub(super) fn handle_additional_path_open_result(
    stream_id: StreamId,
    remotes: &mut ReliableRelayRemoteSet,
    send_stream: &mut ReliableSendStream,
    resend_fin: bool,
    output_lane: TrafficClass,
    additional_path_open: RelayAdditionalPathOpenResult,
    pending_count: usize,
    last_stream_progress_at: &mut Instant,
) -> Option<ReliableRelayAttachMode> {
    try_handle_additional_path_open_result(
        stream_id,
        remotes,
        send_stream,
        resend_fin,
        output_lane,
        additional_path_open,
        pending_count,
        last_stream_progress_at,
    )
    .expect("test request attachment identity space")
}

pub(super) fn settle_client_return_plan_open_result(
    startup: &mut ClientReliableReturnPlan,
    remotes: &ReliableRelayRemoteSet,
    key: RelayPathKey,
    startup_ordinal: Option<u8>,
    attached: bool,
) -> Result<(), RuntimeError> {
    let Some(ordinal) = startup_ordinal else {
        return Ok(());
    };
    if attached && let Some(instance) = remotes.path_instance_for_key(key) {
        return startup.settle_accepted(ordinal, instance);
    }
    startup.settle_failed(ordinal)
}

// Keep the relay and stream owners visible across the asynchronous attach boundary.
#[allow(clippy::too_many_arguments)]
pub(super) fn try_drain_completed_additional_path_opens(
    stream_id: StreamId,
    startup: &mut ClientReliableReturnPlan,
    remotes: &mut ReliableRelayRemoteSet,
    send_stream: &mut ReliableSendStream,
    resend_fin: bool,
    output_lane: TrafficClass,
    pending: &mut HashMap<RelayPathKey, RelayAdditionalPathOpenTask>,
    additional_path_open_rx: &mut mpsc::Receiver<RelayAdditionalPathOpenResult>,
    last_stream_progress_at: &mut Instant,
) -> Result<bool, RuntimeError> {
    let mut attached = false;
    while let Ok(additional_path_open) = additional_path_open_rx.try_recv() {
        if let Some(error) = additional_path_open.terminal_error() {
            return Err(error);
        }
        if take_matching_additional_path_open(
            pending,
            additional_path_open.key,
            additional_path_open.generation,
        )
        .is_none()
        {
            if let Ok(opened) = additional_path_open.result {
                opened.retire_uncommitted();
            }
            continue;
        }
        let key = additional_path_open.key;
        let startup_ordinal = additional_path_open.startup_ordinal;
        let result_attached = try_handle_additional_path_open_result(
            stream_id,
            remotes,
            send_stream,
            resend_fin,
            output_lane,
            additional_path_open,
            pending.len(),
            last_stream_progress_at,
        )?
        .is_some();
        settle_client_return_plan_open_result(
            startup,
            remotes,
            key,
            startup_ordinal,
            result_attached,
        )?;
        attached |= result_attached;
    }
    Ok(attached)
}

#[cfg(test)]
// This test adapter mirrors the production drain ownership envelope exactly.
#[allow(clippy::too_many_arguments)]
pub(super) fn drain_completed_additional_path_opens(
    stream_id: StreamId,
    startup: &mut ClientReliableReturnPlan,
    remotes: &mut ReliableRelayRemoteSet,
    send_stream: &mut ReliableSendStream,
    resend_fin: bool,
    output_lane: TrafficClass,
    pending: &mut HashMap<RelayPathKey, RelayAdditionalPathOpenTask>,
    additional_path_open_rx: &mut mpsc::Receiver<RelayAdditionalPathOpenResult>,
    last_stream_progress_at: &mut Instant,
) -> bool {
    try_drain_completed_additional_path_opens(
        stream_id,
        startup,
        remotes,
        send_stream,
        resend_fin,
        output_lane,
        pending,
        additional_path_open_rx,
        last_stream_progress_at,
    )
    .expect("test request attachment identity space")
}

/// Native opens whose frozen startup membership has been withdrawn. Each
/// frozen ordinal starts at most once, so this owner retains at most n handles
/// and needs no recurring scan. Drop also covers cancellation of the relay.
#[derive(Default)]
pub(super) struct WithdrawnStartupPathOpens {
    tasks: Vec<tokio::task::JoinHandle<()>>,
}

impl WithdrawnStartupPathOpens {
    pub(super) fn abort_all(&mut self) {
        for task in self.tasks.drain(..) {
            task.abort();
        }
    }
}

impl Drop for WithdrawnStartupPathOpens {
    fn drop(&mut self) {
        self.abort_all();
    }
}

/// Revoke membership eligibility without cancelling native settlement. An
/// authenticated terminal frame may already be parsed while that future waits
/// for independent carrier cleanup; it must still reach the active relay.
pub(super) fn withdraw_pending_startup_path_opens(
    stream_id: StreamId,
    pending: &mut HashMap<RelayPathKey, RelayAdditionalPathOpenTask>,
    withdrawn: &mut WithdrawnStartupPathOpens,
) {
    #[cfg(not(feature = "lab-diagnostics"))]
    let _ = stream_id;
    for (key, task) in pending.extract_if(|_, task| task.startup_ordinal.is_some()) {
        // This owner does not await or reenter during extraction. The old
        // generation is gone before another result or ordinary open can commit.
        #[cfg(not(feature = "lab-diagnostics"))]
        let _ = key;
        #[cfg(feature = "lab-diagnostics")]
        lab_diagnostic(
            "relay_additional_path_open_withdrawn",
            format_args!(
                "stream_id={} path_underlay={:?} path_index={} lane={:?} startup_ordinal={:?} reason=prefix_complete",
                stream_id.0, key.underlay, key.index, task.lane, task.startup_ordinal,
            ),
        );
        // The native task keeps its original deadlines and result publisher.
        // Only logical termination aborts it; late acceptance cannot rejoin.
        withdrawn.tasks.push(task.handle);
    }
}

pub(super) fn cancel_pending_additional_path_opens(
    stream_id: StreamId,
    pending: &mut HashMap<RelayPathKey, RelayAdditionalPathOpenTask>,
) {
    #[cfg(not(feature = "lab-diagnostics"))]
    let _ = stream_id;
    for (key, task) in pending.drain() {
        #[cfg(not(feature = "lab-diagnostics"))]
        let _ = key;
        task.handle.abort();
        #[cfg(feature = "lab-diagnostics")]
        lab_diagnostic(
            "relay_additional_path_open_cancelled",
            format_args!(
                "stream_id={} path_underlay={:?} path_index={} lane={:?}",
                stream_id.0, key.underlay, key.index, task.lane,
            ),
        );
    }
}

pub(super) struct RelayAdditionalPathOpenResult {
    pub(super) key: RelayPathKey,
    pub(super) generation: RelayAdditionalPathOpenGeneration,
    pub(super) mode: ReliableRelayAttachMode,
    pub(super) startup_ordinal: Option<u8>,
    pub(super) startup_expected_instance: Option<CarrierPathInstanceId>,
    pub(super) result: Result<OpenedRemoteStream, RuntimeError>,
}

impl RelayAdditionalPathOpenResult {
    pub(super) fn terminal_error(&self) -> Option<RuntimeError> {
        // Authenticated STREAM_RESET terminates this logical stream even if
        // another attachment attempt has replaced the one carrying it.
        match &self.result {
            Err(RuntimeError::RemoteReset(reason)) => Some(RuntimeError::RemoteReset(*reason)),
            Ok(opened) => opened.terminal_error(),
            _ => None,
        }
    }
}

pub(super) struct RelayAdditionalPathOpenTask {
    generation: RelayAdditionalPathOpenGeneration,
    startup_ordinal: Option<u8>,
    spawned_at: Instant,
    #[cfg(test)]
    startup_expected_instance: Option<CarrierPathInstanceId>,
    #[cfg(feature = "lab-diagnostics")]
    lane: TrafficClass,
    handle: tokio::task::JoinHandle<()>,
}

/// Test-only ingress seam for a pending open and its successful or terminal
/// result, without setting up another encrypted carrier. Settlement is unchanged.
#[cfg(test)]
pub(super) struct BlockedWriteOpenTestIngress {
    pub(super) key: RelayPathKey,
    pub(super) obsolete_generation: bool,
    pub(super) startup_ordinal: Option<u8>,
    pub(super) insert_pending_task: bool,
    pub(super) opened: Option<OpenedRemoteStream>,
    pub(super) release: Arc<tokio::sync::Notify>,
    pub(super) consumed: tokio::sync::oneshot::Sender<()>,
}

#[cfg(test)]
impl BlockedWriteOpenTestIngress {
    pub(super) fn install(
        self,
        startup: &mut ClientReliableReturnPlan,
        pending: &mut HashMap<RelayPathKey, RelayAdditionalPathOpenTask>,
        tx: mpsc::Sender<RelayAdditionalPathOpenResult>,
    ) {
        let generation = next_relay_additional_path_open_generation();
        let pending_generation = if self.obsolete_generation {
            next_relay_additional_path_open_generation()
        } else {
            generation
        };
        let key = self.key;
        let startup_ordinal = self.startup_ordinal;
        let startup_expected_instance =
            startup_ordinal.and_then(|ordinal| startup.bound_instance(ordinal));
        if let Some(ordinal) = startup_ordinal {
            assert_eq!(
                startup.begin_candidate_for_open(key, startup_expected_instance),
                Some(ordinal),
                "test ingress must own one actual unresolved startup candidate",
            );
        }
        let insert_pending_task = self.insert_pending_task;
        let handle = tokio::spawn(async move {
            self.release.notified().await;
            tx.send(RelayAdditionalPathOpenResult {
                key,
                generation,
                mode: ReliableRelayAttachMode::Recovery,
                startup_ordinal,
                startup_expected_instance,
                result: self.opened.ok_or(RuntimeError::RemoteReset(
                    crate::protocol::ResetReason::RemoteClosed,
                )),
            })
            .await
            .expect("test open result delivered");
            // Reserving every slot proves the actor consumed our result.
            // Closure is also a valid result if terminal handling exits.
            let _ = tx.reserve_many(tx.max_capacity()).await;
            let _ = self.consumed.send(());
        });
        if insert_pending_task {
            pending.insert(
                key,
                RelayAdditionalPathOpenTask {
                    generation: pending_generation,
                    startup_ordinal,
                    spawned_at: Instant::now(),
                    startup_expected_instance,
                    #[cfg(feature = "lab-diagnostics")]
                    lane: TrafficClass::Latency,
                    handle,
                },
            );
        }
    }
}

struct RelayAdditionalPathOpenCandidate {
    key: RelayPathKey,
    discovery_lease: Option<crate::runtime::path::RelayPathLoadLease>,
    startup_ordinal: Option<u8>,
    startup_expected_instance: Option<CarrierPathInstanceId>,
}

fn classify_reliable_relay_open_candidate(
    context: &ClientPathContext,
    startup: &mut ClientReliableReturnPlan,
    key: RelayPathKey,
) -> RelayAdditionalPathOpenCandidate {
    let current_instance = context
        .health()
        .lock()
        .expect("client path health lock")
        .path_record(key)
        .and_then(|record| record.path_instance_id());
    let startup_ordinal = startup.begin_candidate_for_open(key, current_instance);
    RelayAdditionalPathOpenCandidate {
        key,
        discovery_lease: None,
        startup_ordinal,
        startup_expected_instance: startup_ordinal
            .and_then(|ordinal| startup.bound_instance(ordinal)),
    }
}

pub(super) fn take_matching_additional_path_open(
    pending: &mut HashMap<RelayPathKey, RelayAdditionalPathOpenTask>,
    key: RelayPathKey,
    generation: RelayAdditionalPathOpenGeneration,
) -> Option<RelayAdditionalPathOpenTask> {
    if !matching_additional_path_open_pending(pending, key, generation) {
        return None;
    }
    pending.remove(&key)
}

pub(super) fn matching_additional_path_open_pending(
    pending: &HashMap<RelayPathKey, RelayAdditionalPathOpenTask>,
    key: RelayPathKey,
    generation: RelayAdditionalPathOpenGeneration,
) -> bool {
    pending
        .get(&key)
        .is_some_and(|task| task.generation == generation)
}

#[allow(clippy::too_many_arguments)]
pub(super) fn spawn_reliable_relay_additional_path_opens(
    context: &ClientPathContext,
    spec: &ReliableRelayOpenSpec,
    startup: &mut ClientReliableReturnPlan,
    lanes: ReliableRelayPathLanes,
    invitations: super::discovery::Invitations,
    remotes: &ReliableRelayRemoteSet,
    path_open_suppressions: &ClientRelayPathOpenSuppressions,
    pending: &mut HashMap<RelayPathKey, RelayAdditionalPathOpenTask>,
    result_tx: &mpsc::Sender<RelayAdditionalPathOpenResult>,
) -> Result<bool, RuntimeError> {
    if !lanes.selection.is_bulk() {
        return Ok(false);
    }
    // A measured invitation already spends pending slots. Allow a new,
    // distinct name when real work has grown during an earlier setup.
    if invitations == super::discovery::Invitations::All && !pending.is_empty() {
        return Ok(false);
    }
    let stream_id = remotes.stream_id();
    let limit = match invitations {
        super::discovery::Invitations::AtMost(remaining) => remaining,
        super::discovery::Invitations::All => usize::MAX,
    };
    let now = tokio::time::Instant::now();
    let candidates = reliable_relay_additional_path_open_candidates(context, remotes)
        .into_iter()
        .filter(|(key, _)| {
            !pending.contains_key(key) && !path_open_suppressions.blocks(context, *key, now)
        })
        .filter_map(|(key, datagram_only)| {
            // Reserve a conditional invitation before advancing a startup
            // ordinal or spending a slot. A losing proposal costs neither.
            let discovery_lease = if datagram_only.is_some() {
                Some(context.reserve_reliable_invitation(key, lanes.output, datagram_only)?)
            } else {
                None
            };
            let mut candidate = classify_reliable_relay_open_candidate(context, startup, key);
            candidate.discovery_lease = discovery_lease;
            Some(candidate)
        })
        .take(limit)
        .collect();
    Ok(spawn_reliable_relay_path_opens(
        context,
        spec,
        lanes.output,
        ReliableRelayAttachMode::BulkStriping,
        stream_id,
        candidates,
        pending,
        result_tx,
    ))
}

/// Order of already offered logical slots on one interrupted stream.
/// Recording a turn neither fences a carrier nor changes its authority.
#[derive(Default)]
pub(super) struct RecoveryPass {
    request: DirectionPass,
    response: DirectionPass,
    waiting_request: Option<RequestSilence>,
}

/// A request that can still acquire another member. Progress is
/// measured at the stream frontier, even with multiple attached writers.
struct RequestSilence {
    frontier: u64,
    membership: u64,
    since: Instant,
    opportunity: std::time::Duration,
    last_turn: Option<Instant>,
    published: bool,
}

#[derive(Default)]
struct DirectionPass {
    frontier: Option<u64>,
    attempted: HashSet<RelayPathKey>,
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) enum RecoveryFrontier {
    Request(u64),
    Response(u64),
}

/// More than one accepted carrier can be blocked on the same link.
/// Compare against the actual configured slots. Eligibility, pending
/// attempts and reservations are checked at the opening opportunity.
pub(super) fn unconfirmed_request(
    context: &ClientPathContext,
    remotes: &ReliableRelayRemoteSet,
    stream: &ReliableSendStream,
    staged_bytes: usize,
) -> Option<(u64, u64)> {
    let count = remotes.accepted_path_count();
    // With no retained frame, the ACK frontier is the next source byte.
    // Once that byte has peer credit a full writer can block its first
    // assignment. A later assignment of the same byte is not progress
    // at the receiver and must preserve the observation.
    let waiting =
        stream.reinjection_bytes() > 0 || (staged_bytes > 0 && stream.send_credit_bytes() > 0);
    (waiting && count != 0 && count < context.tcp_paths.len() + context.udp_paths.len())
        .then(|| (stream.data_ack_frontier(), remotes.membership_generation()))
}

impl RequestSilence {
    fn deadline(&self) -> tokio::time::Instant {
        product_opportunity(self.since, self.last_turn, self.opportunity)
    }
}

#[derive(Debug)]
pub(super) struct StallTurn {
    pub(super) ordinary_due: bool,
    pub(super) request_due: bool,
    pub(super) superseded_before: Option<Instant>,
}

impl StallTurn {
    pub(super) fn charge_ordinary(&self, opened: bool) -> bool {
        self.ordinary_due || opened
    }
}

impl RecoveryPass {
    /// An admitted suffix, a fresh path estimate, or receiving the other
    /// direction cannot acknowledge the first unconfirmed request byte.
    /// Once the frontier advances give the new head a full service turn.
    pub(super) fn request_opportunity(
        &mut self,
        waiting: Option<(u64, u64)>,
        now: Instant,
        path: Option<PathSnapshot>,
    ) -> Option<(Instant, tokio::time::Instant)> {
        let Some((frontier, membership)) = waiting else {
            self.waiting_request = None;
            return None;
        };
        if self
            .waiting_request
            .as_ref()
            .is_none_or(|current| current.frontier != frontier || current.membership != membership)
        {
            self.waiting_request = Some(RequestSilence {
                frontier,
                membership,
                since: now,
                opportunity: peer_pto_from_snapshot(path),
                last_turn: None,
                published: false,
            });
        }
        let wait = self.waiting_request.as_ref()?;
        Some((wait.since, wait.deadline()))
    }

    /// Each watch retains its own attempt history. On a shared wake,
    /// either elapsed interval can release an older pending opening.
    /// Always consume a due turn, even when there is no eligible route,
    /// so the same deadline cannot immediately wake the relay again.
    pub(super) fn begin_stall(
        &mut self,
        now: Instant,
        ordinary_deadline: Option<tokio::time::Instant>,
        ordinary_previous: Option<Instant>,
    ) -> StallTurn {
        let at = tokio::time::Instant::from_std(now);
        let ordinary_due = ordinary_deadline.is_some_and(|deadline| at >= deadline);
        let request = self
            .waiting_request
            .as_mut()
            .filter(|wait| at >= wait.deadline());
        let request_due = request.is_some();
        let request_previous = request.and_then(|wait| wait.last_turn.replace(now));
        StallTurn {
            ordinary_due,
            request_due,
            superseded_before: request_previous.max(ordinary_previous.filter(|_| ordinary_due)),
        }
    }

    /// A successful opening spends a real opportunity even when the
    /// ordinary timer ran first. Record it *after* publishing the claim,
    /// so it can be passed over at the next persistent request turn.
    pub(super) fn opened(&mut self, now: Instant) {
        if let Some(wait) = &mut self.waiting_request {
            wait.last_turn = Some(now);
            wait.published = true;
        }
    }

    /// The last recovery invitation disappeared without changing the user
    /// frontier or the attached set. No provisional owner is still working.
    pub(super) fn unserved(&self, pending_empty: bool) -> bool {
        pending_empty && self.waiting_request.as_ref().is_some_and(|w| w.published)
    }

    pub(super) fn claim(
        &mut self,
        turn: &StallTurn,
        pending_empty: bool,
    ) -> Option<RecoveryOpportunity> {
        let released = self.unserved(pending_empty);
        if !turn.ordinary_due && !turn.request_due && !released {
            return None;
        }
        if released && let Some(wait) = &mut self.waiting_request {
            wait.published = false;
        }
        Some(if turn.ordinary_due || turn.request_due {
            RecoveryOpportunity::Timed(turn.superseded_before)
        } else {
            RecoveryOpportunity::Unserved
        })
    }

    #[cfg(feature = "lab-diagnostics")]
    pub(super) fn log_request_opportunity(
        &self,
        stream_id: StreamId,
        turn: &StallTurn,
        now: Instant,
    ) {
        if let Some(wait) = &self.waiting_request {
            lab_diagnostic(
                "client_request_opportunity",
                format_args!(
                    "stream_id={} frontier={} membership={} age_us={} interval_us={} ordinary_due={} request_due={} cutoff_age_us={:?}",
                    stream_id.0,
                    wait.frontier,
                    wait.membership,
                    now.saturating_duration_since(wait.since).as_micros(),
                    wait.opportunity.as_micros(),
                    turn.ordinary_due,
                    turn.request_due,
                    turn.superseded_before
                        .map(|t| now.saturating_duration_since(t).as_micros()),
                ),
            );
        }
    }

    /// A published opening also spends the outstanding request's opportunity
    /// when the ordinary clock happened to wake first. Charge that same byte's
    /// pass even while its first writer assignment is pending.
    pub(super) fn for_stall(&mut self, response_offset: u64) -> &mut HashSet<RelayPathKey> {
        let frontier = self
            .waiting_request
            .as_ref()
            .map_or(RecoveryFrontier::Response(response_offset), |request| {
                RecoveryFrontier::Request(request.frontier)
            });
        self.at(frontier)
    }

    pub(super) fn at(&mut self, frontier: RecoveryFrontier) -> &mut HashSet<RelayPathKey> {
        let (pass, offset) = match frontier {
            RecoveryFrontier::Request(offset) => (&mut self.request, offset),
            RecoveryFrontier::Response(offset) => (&mut self.response, offset),
        };
        if pass.frontier != Some(offset) {
            pass.frontier = Some(offset);
            pass.attempted.clear();
        }
        &mut pass.attempted
    }
}

/// A disconnected relay parks after a full pass. A live stalled relay
/// already waited for this opportunity and can reuse it immediately.
fn next_untried_path(
    candidates: &[RelayPathKey],
    attempted: &mut HashSet<RelayPathKey>,
) -> Option<RelayPathKey> {
    let next = candidates.iter().copied().find(|k| !attempted.contains(k));
    if next.is_none() && !candidates.is_empty() {
        attempted.clear();
    }
    next
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum RecoveryOpportunity {
    /// A due clock can also begin the next finite pass.
    Timed(Option<Instant>),
    /// A returned invitation can reach only a different, untried slot.
    Unserved,
}

impl RecoveryOpportunity {
    fn select(
        self,
        candidates: &[RelayPathKey],
        attempted: &mut HashSet<RelayPathKey>,
    ) -> Option<RelayPathKey> {
        match self {
            Self::Timed(_) => {
                next_untried_path(candidates, attempted).or_else(|| candidates.first().copied())
            }
            Self::Unserved => candidates.iter().copied().find(|k| !attempted.contains(k)),
        }
    }
}

/// Opens one more recovery path for a stalled stream. A pending open spawned
/// at or before `superseded_before` has already outlived one complete stall
/// interval without restoring progress; it keeps its own claim but no longer
/// holds the stream away from the next ranked path. Each call adds at most one
/// open, and attached or pending carrier members are never candidates, so the
/// stagger stays bounded by the configured carrier members.
#[allow(clippy::too_many_arguments)]
pub(super) fn spawn_reliable_relay_recovery_path_open(
    context: &ClientPathContext,
    spec: &ReliableRelayOpenSpec,
    startup: &mut ClientReliableReturnPlan,
    lanes: ReliableRelayPathLanes,
    remotes: &ReliableRelayRemoteSet,
    send_stream: &ReliableSendStream,
    path_open_suppressions: &ClientRelayPathOpenSuppressions,
    opportunity: RecoveryOpportunity,
    attempted: &mut HashSet<RelayPathKey>,
    pending: &mut HashMap<RelayPathKey, RelayAdditionalPathOpenTask>,
    result_tx: &mpsc::Sender<RelayAdditionalPathOpenResult>,
) -> bool {
    let pending_open_holds_stream = pending.values().any(
        |task| !matches!(opportunity,RecoveryOpportunity::Timed(Some(at)) if task.spawned_at<=at),
    );
    if !reliable_relay_should_open_recovery_path(remotes) || pending_open_holds_stream {
        return false;
    }
    let payload_bytes =
        reliable_relay_attach_payload_bytes(send_stream, lanes.selection, context.mux_limits);
    let candidates = reliable_relay_reinjection_path_candidates(
        context,
        remotes,
        lanes.selection,
        payload_bytes,
    );
    let Some(key) = reliable_relay_recovery_path_open_candidate(
        context,
        opportunity,
        candidates,
        path_open_suppressions,
        pending,
        attempted,
    ) else {
        return false;
    };
    let published = spawn_reliable_relay_path_opens(
        context,
        spec,
        lanes.output,
        ReliableRelayAttachMode::Recovery,
        remotes.stream_id(),
        vec![classify_reliable_relay_open_candidate(
            context, startup, key,
        )],
        pending,
        result_tx,
    );
    if published {
        attempted.insert(key);
    }
    published
}

#[allow(clippy::too_many_arguments)]
pub(super) fn spawn_reliable_relay_disconnected_path_open(
    context: &ClientPathContext,
    spec: &ReliableRelayOpenSpec,
    startup: &mut ClientReliableReturnPlan,
    lanes: ReliableRelayPathLanes,
    remotes: &ReliableRelayRemoteSet,
    send_stream: &ReliableSendStream,
    path_open_suppressions: &ClientRelayPathOpenSuppressions,
    attempted_paths: &mut HashSet<RelayPathKey>,
    pending: &mut HashMap<RelayPathKey, RelayAdditionalPathOpenTask>,
    result_tx: &mpsc::Sender<RelayAdditionalPathOpenResult>,
) -> bool {
    if !remotes.is_empty() || !pending.is_empty() {
        return false;
    }
    let payload_bytes =
        reliable_relay_attach_payload_bytes(send_stream, lanes.selection, context.mux_limits);
    let candidates = reliable_relay_reinjection_path_candidates(
        context,
        remotes,
        lanes.selection,
        payload_bytes,
    );
    let candidates = reliable_relay_path_open_candidates_after_suppression(
        context,
        candidates,
        path_open_suppressions,
    );
    let Some(key) = next_untried_path(&candidates, attempted_paths) else {
        return false;
    };
    attempted_paths.insert(key);
    spawn_reliable_relay_path_opens(
        context,
        spec,
        lanes.output,
        ReliableRelayAttachMode::Recovery,
        remotes.stream_id(),
        vec![classify_reliable_relay_open_candidate(
            context, startup, key,
        )],
        pending,
        result_tx,
    )
}

pub(super) fn reliable_relay_disconnected_retry_delay() -> std::time::Duration {
    peer_pto_from_snapshot(None)
}

#[allow(clippy::too_many_arguments)]
fn spawn_reliable_relay_path_opens(
    context: &ClientPathContext,
    spec: &ReliableRelayOpenSpec,
    lane: TrafficClass,
    mode: ReliableRelayAttachMode,
    stream_id: StreamId,
    candidates: Vec<RelayAdditionalPathOpenCandidate>,
    pending: &mut HashMap<RelayPathKey, RelayAdditionalPathOpenTask>,
    result_tx: &mpsc::Sender<RelayAdditionalPathOpenResult>,
) -> bool {
    let mut spawned = false;
    for candidate in candidates {
        let key = candidate.key;
        match key.underlay {
            UnderlayProtocol::Tcp if context.tcp_paths.get(key.index).is_some() => {}
            UnderlayProtocol::Udp if context.udp_paths.get(key.index).is_some() => {}
            _ => continue,
        }
        let context = context.clone();
        let spec = candidate.startup_ordinal.map_or_else(
            || spec.for_ordinary_attachment(),
            |ordinal| spec.for_startup_ordinal(ordinal),
        );
        let result_tx = result_tx.clone();
        let generation = next_relay_additional_path_open_generation();
        #[cfg(test)]
        let fail_response_startup_open =
            candidate.startup_ordinal.is_some() && context.response_startup_open_failure_for_test();
        #[cfg(test)]
        if candidate.startup_ordinal.is_some() {
            context.record_response_startup_open_round_for_test();
        }
        let handle = tokio::spawn(async move {
            #[cfg(test)]
            let result = if fail_response_startup_open {
                Err(RuntimeError::NoSchedulableTcpPath)
            } else {
                open_remote_stream_for_relay_path(
                    &context,
                    stream_id,
                    &spec,
                    lane,
                    key,
                    candidate.discovery_lease,
                )
                .await
            };
            #[cfg(not(test))]
            let result = open_remote_stream_for_relay_path(
                &context,
                stream_id,
                &spec,
                lane,
                key,
                candidate.discovery_lease,
            )
            .await;
            // h withdraws the generation, not this future. Native settlement
            // and terminal publication remain owned until logical termination.
            let message = RelayAdditionalPathOpenResult {
                key,
                generation,
                mode,
                startup_ordinal: candidate.startup_ordinal,
                startup_expected_instance: candidate.startup_expected_instance,
                result,
            };
            if let Err(err) = result_tx.send(message).await {
                let RelayAdditionalPathOpenResult { key, result, .. } = err.0;
                #[cfg(not(feature = "lab-diagnostics"))]
                let _ = key;
                if let Ok(opened) = result {
                    #[cfg(feature = "lab-diagnostics")]
                    let lane = opened.stream().lane;
                    // If the logical owner closes during publication, transfer
                    // cleanup instead of retaining an orphan task behind bounded
                    // carrier commands.
                    opened.retire_uncommitted();
                    #[cfg(feature = "lab-diagnostics")]
                    lab_diagnostic(
                        "relay_additional_path_open_orphan_retirement_queued",
                        format_args!(
                            "stream_id={} path_underlay={:?} path_index={} lane={:?}",
                            stream_id.0, key.underlay, key.index, lane,
                        ),
                    );
                }
            }
        });
        pending.insert(
            key,
            RelayAdditionalPathOpenTask {
                generation,
                startup_ordinal: candidate.startup_ordinal,
                spawned_at: Instant::now(),
                #[cfg(test)]
                startup_expected_instance: candidate.startup_expected_instance,
                #[cfg(feature = "lab-diagnostics")]
                lane,
                handle,
            },
        );
        spawned = true;
        #[cfg(feature = "lab-diagnostics")]
        lab_diagnostic(
            "relay_additional_path_open_spawned",
            format_args!(
                "stream_id={} path_underlay={:?} path_index={} lane={:?} pending={}",
                stream_id.0,
                key.underlay,
                key.index,
                lane,
                pending.len(),
            ),
        );
    }
    spawned
}

/// Lock-free check for whether any configured carrier eligible for automatic
/// bulk attachment is not yet attached to `remotes`. Backup, expensive,
/// control-only, and non-bulk paths are excluded because automatic bulk
/// discovery never opens them; comparing against total configured paths would
/// repeatedly wake preopen discovery whenever any non-bulk/backup path exists.
pub(super) fn has_unattached_automatic_bulk_path(
    context: &ClientPathContext,
    remotes: &ReliableRelayRemoteSet,
) -> bool {
    context.tcp_paths.iter().enumerate().any(|(index, path)| {
        path_allows_automatic_bulk_use(path)
            && !remotes.contains_path_key(RelayPathKey {
                underlay: UnderlayProtocol::Tcp,
                index,
            })
    }) || context.udp_paths.iter().enumerate().any(|(index, path)| {
        path_allows_automatic_bulk_use(path)
            && !remotes.contains_path_key(RelayPathKey {
                underlay: UnderlayProtocol::Udp,
                index,
            })
    })
}

fn reliable_relay_additional_path_open_candidates(
    context: &ClientPathContext,
    remotes: &ReliableRelayRemoteSet,
) -> Vec<(RelayPathKey, Option<CarrierPathInstanceId>)> {
    // Each configured automatic-bulk key can be attached only once. When all
    // automatic-bulk-eligible TCP members and QUIC paths are already attached,
    // discovery cannot add another carrier without acquiring the health lock.
    // Detach makes the next call eligible again.
    if !has_unattached_automatic_bulk_path(context, remotes) {
        return Vec::new();
    }
    let (mut first, remaining) = context.reliable_bulk_invitations();
    first.retain(|key| !remotes.contains_path_key(*key));
    let candidates = prefer_current_underlay_additional_path_open_candidate(
        first,
        remotes.preferred_path_underlay(
            context,
            TrafficClass::Throughput,
            crate::model::capacity::PATH_OPEN_SCORE_BYTES,
        ),
    );
    candidates
        .into_iter()
        .map(|key| (key, None))
        .chain(
            remaining
                .into_iter()
                .filter(|(key, _)| !remotes.contains_path_key(*key))
                .map(|(key, id)| (key, Some(id))),
        )
        .collect()
}

fn prefer_current_underlay_additional_path_open_candidate(
    mut candidates: Vec<RelayPathKey>,
    preferred_underlay: Option<UnderlayProtocol>,
) -> Vec<RelayPathKey> {
    let Some(preferred_underlay) = preferred_underlay else {
        return candidates;
    };
    if let Some(position) = candidates
        .iter()
        .position(|candidate| candidate.underlay == preferred_underlay)
    {
        let candidate = candidates.remove(position);
        candidates.insert(0, candidate);
    }
    candidates
}

fn reliable_relay_available_path_open_candidates(
    candidates: Vec<RelayPathKey>,
    pending: &HashMap<RelayPathKey, RelayAdditionalPathOpenTask>,
) -> Vec<RelayPathKey> {
    let mut selected = Vec::new();
    for candidate in candidates {
        if pending.contains_key(&candidate) || selected.contains(&candidate) {
            continue;
        }
        // TCP and QUIC carrier actors own independent stream-open handshakes.
        // Once bulk demand is established, starting both transports together
        // avoids an artificial cross-transport round trip.
        selected.push(candidate);
    }
    selected
}

fn reliable_relay_recovery_path_open_candidate(
    context: &ClientPathContext,
    opportunity: RecoveryOpportunity,
    candidates: Vec<RelayPathKey>,
    path_open_suppressions: &ClientRelayPathOpenSuppressions,
    pending: &HashMap<RelayPathKey, RelayAdditionalPathOpenTask>,
    attempted: &mut HashSet<RelayPathKey>,
) -> Option<RelayPathKey> {
    let candidates =
        eligible_additional_opens(context, candidates, path_open_suppressions, pending);
    opportunity.select(&candidates, attempted)
}

fn eligible_additional_opens(
    context: &ClientPathContext,
    candidates: Vec<RelayPathKey>,
    path_open_suppressions: &ClientRelayPathOpenSuppressions,
    pending: &HashMap<RelayPathKey, RelayAdditionalPathOpenTask>,
) -> Vec<RelayPathKey> {
    let candidates = reliable_relay_path_open_candidates_after_suppression(
        context,
        candidates,
        path_open_suppressions,
    );
    reliable_relay_available_path_open_candidates(candidates, pending)
}

#[allow(clippy::too_many_arguments)]
pub(super) fn begin_reliable_relay_attach_with_suppressions(
    context: &ClientPathContext,
    spec: &ReliableRelayOpenSpec,
    lanes: ReliableRelayPathLanes,
    remotes: &ReliableRelayRemoteSet,
    input: ReliableRelayAttachInput,
    path_open_suppressions: &ClientRelayPathOpenSuppressions,
    pending_additional_path_opens: &HashMap<RelayPathKey, RelayAdditionalPathOpenTask>,
) -> ReliableRelayAttachPlan {
    // A pending open owns logical (stream, path) membership. Synchronous
    // recovery must not race that claim through either carrier.
    let inflight_path_claims = pending_additional_path_opens
        .keys()
        .copied()
        .collect::<HashSet<_>>();
    begin_reliable_relay_attach_with_claims_and_suppressions(
        context,
        spec,
        lanes,
        remotes,
        input,
        path_open_suppressions,
        &inflight_path_claims,
    )
}

pub(in crate::runtime) fn reliable_relay_stall_watch_active(
    send_stream: &ReliableSendStream,
    recv_stream: &ReliableRecvStream,
    remote_open: bool,
    lane: TrafficClass,
    interactive_response_pending: bool,
    mux_limits: MuxLimits,
) -> bool {
    send_stream.reinjection_bytes() > 0
        || (remote_open && interactive_response_pending)
        || reliable_relay_response_stall_watch_active(recv_stream, remote_open, lane, mux_limits)
}

pub(in crate::runtime) fn reliable_relay_response_stall_watch_active(
    recv_stream: &ReliableRecvStream,
    remote_open: bool,
    lane: TrafficClass,
    mux_limits: MuxLimits,
) -> bool {
    remote_open
        && recv_stream.next_offset() > 0
        && (lane == TrafficClass::Throughput
            || recv_stream.next_offset() >= reliable_relay_response_stall_watch_bytes(mux_limits))
}

#[allow(clippy::too_many_arguments)]
pub(in crate::runtime) fn reliable_relay_stall_progress_anchor(
    last_stream_progress_at: Instant,
    last_delivery_progress_at: Instant,
    last_response_stall_reinjection_at: Instant,
    recv_stream: &ReliableRecvStream,
    remote_open: bool,
    lane: TrafficClass,
    interactive_response_pending: bool,
    mux_limits: MuxLimits,
) -> Instant {
    if (remote_open && interactive_response_pending)
        || reliable_relay_response_stall_watch_active(recv_stream, remote_open, lane, mux_limits)
    {
        last_delivery_progress_at.max(last_response_stall_reinjection_at)
    } else {
        last_stream_progress_at
    }
}

pub(in crate::runtime) fn reliable_relay_receive_hole_reinjection_active(
    recv_stream: &ReliableRecvStream,
    remote_open: bool,
) -> bool {
    remote_open && recv_stream.next_offset() > 0 && recv_stream.reorder_bytes() > 0
}

pub(in crate::runtime) fn reliable_relay_receive_hole_reinjection_deadline(
    last_delivery_progress_at: Instant,
    last_receive_hole_reinjection_at: Instant,
    path: Option<PathSnapshot>,
) -> tokio::time::Instant {
    let anchor = if last_delivery_progress_at > last_receive_hole_reinjection_at {
        last_delivery_progress_at
    } else {
        last_receive_hole_reinjection_at
    };
    tokio::time::Instant::from_std(anchor + peer_pto_from_snapshot(path))
}

pub(in crate::runtime) fn reliable_relay_product_stall_preserves_attached_path_set(
    remotes: &ReliableRelayRemoteSet,
) -> bool {
    remotes.accepted_path_count() > 1
}

pub(in crate::runtime) fn reliable_relay_product_stall_should_try_alternate_attach(
    remotes: &ReliableRelayRemoteSet,
) -> bool {
    remotes.accepted_path_count() <= 1 && !remotes.is_empty()
}

pub(in crate::runtime) fn reliable_relay_should_open_recovery_path(
    remotes: &ReliableRelayRemoteSet,
) -> bool {
    !remotes.is_empty()
}

pub(in crate::runtime) fn reliable_relay_response_stall_watch_bytes(mux_limits: MuxLimits) -> u64 {
    (reliable_relay_buffer_len(mux_limits) as u64).min(mux_limits.max_stream_window_bytes)
}

pub(in crate::runtime) fn reliable_relay_product_stall_deadline(
    last_progress_at: Instant,
    last_attempt_at: Option<Instant>,
    path: Option<PathSnapshot>,
) -> tokio::time::Instant {
    product_opportunity(
        last_progress_at,
        last_attempt_at,
        peer_pto_from_snapshot(path),
    )
}

fn product_opportunity(
    last_progress_at: Instant,
    last_attempt_at: Option<Instant>,
    interval: std::time::Duration,
) -> tokio::time::Instant {
    let at = match last_attempt_at.filter(|at| *at >= last_progress_at) {
        Some(at) => at + interval.saturating_mul(QUIC_PERSISTENT_CONGESTION_THRESHOLD),
        None => last_progress_at + interval,
    };
    tokio::time::Instant::from_std(at)
}

#[cfg(test)]
#[path = "tests_lifecycle.rs"]
mod tests;
