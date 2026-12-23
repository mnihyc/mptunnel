//! Unnumbered request source is claimed only by an imminent native writer.

use super::multipath::{RequestMultipathPlan, RequestRelayNativeCapture, RequestRelayNativeInputs};
use super::{
    RequestFrameAdmissionError, RequestFrameProductCommit, RequestPreparedRecoveryCandidate,
    RequestPreparedRecoveryObservation, RequestProductState, RequestQueuedSourceCommit,
    SharedRequestProduct,
};
use crate::model::admission::{BulkEcfSuppression, ReliableDataAckFrontierState};
use crate::model::carrier_rate_authority::CarrierRateAuthorityStamp;
use crate::model::path::RelayPathInstance;
use crate::mux::stream::StreamError;
use crate::protocol::{Frame, UnderlayProtocol};
use crate::runtime::error::RuntimeError;
use crate::runtime::path::ClientPathContext;
use crate::runtime::path::authority::NativeCarrierSchedulingShapeSnapshot;
use crate::runtime::path::commands::ReliablePathCommandSender;
use crate::runtime::path::prepared::{
    BoundaryWakeScope, PreparedNativeCommitmentInputs, PreparedOriginalClaim,
    PreparedOriginalPeers, PreparedOriginalRegistration, PreparedOriginalWait, VersionedNotify,
    await_any_notified, await_any_watch, prepared_wait_with_native_commitment,
    prepared_wait_with_recovery_deadline,
};
use crate::runtime::path::writer_boundary::ReliableWriterReadyGuard;
use crate::runtime::sender::queue::ReliableRelayQueuedWorkKind;
use crate::runtime::sender::work::RelaySendCause;
use crate::runtime::stream::ReliablePathStreamOutput;
use crate::scheduler::TrafficClass;
use smallvec::SmallVec;
use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;
use std::time::Instant;

pub(in crate::runtime) type RequestPreparedWake =
    Pin<Box<dyn Future<Output = ()> + Send + 'static>>;

/// Policy and wake ownership live beside the source they govern. Neither a
/// queued notice nor a writer carries a second mutable copy of these values.
pub(in crate::runtime) struct RequestPreparedSource {
    pub(in crate::runtime) request_lane: TrafficClass,
    pub(in crate::runtime) data_quantum_bytes: usize,
    pub(in crate::runtime) claims_active: bool,
    pub(in crate::runtime) published_membership: Option<u64>,
    pub(in crate::runtime) registrations: SmallVec<[Arc<PreparedOriginalRegistration>; 4]>,
    pub(in crate::runtime) work_changed: VersionedNotify,
    pub(in crate::runtime) actor_changed: VersionedNotify,
    pub(in crate::runtime) pending_error: Option<RuntimeError>,
    pub(in crate::runtime) last_claimed_at: Option<Instant>,
    pub(in crate::runtime) last_original_winner: Option<RelayPathInstance>,
    pub(in crate::runtime) recovery_watcher: Option<RelayPathInstance>,
    /// Every registration this source issues enrolls here, so a writer can
    /// re-offer a sole notice to its siblings without this Product's lock.
    pub(in crate::runtime) peers: Arc<PreparedOriginalPeers>,
}

impl RequestPreparedSource {
    pub(in crate::runtime) fn new(request_lane: TrafficClass, data_quantum_bytes: usize) -> Self {
        Self {
            request_lane,
            data_quantum_bytes,
            claims_active: true,
            published_membership: None,
            registrations: SmallVec::new(),
            work_changed: VersionedNotify::new(),
            actor_changed: VersionedNotify::new(),
            pending_error: None,
            last_claimed_at: None,
            last_original_winner: None,
            recovery_watcher: None,
            peers: Arc::default(),
        }
    }
}

fn registration_is_current(
    state: &RequestProductState,
    instance: RelayPathInstance,
    registration: &PreparedOriginalRegistration,
) -> bool {
    state.prepared.claims_active
        && registration.request_instance() == Some(instance)
        && registration.lane() == state.prepared.request_lane
        && state
            .prepared
            .registrations
            .iter()
            .any(|current| std::ptr::eq(current.as_ref(), registration))
        && state
            .remotes
            .paths
            .iter()
            .any(|path| path.instance() == instance && path.stream.product_admission_active())
}

fn frontier(state: &RequestProductState) -> ReliableDataAckFrontierState {
    ReliableDataAckFrontierState::from_authoritative_gap(
        state
            .last_send_ack
            .gap_at(state.send_stream.data_ack_frontier())
            .is_some(),
    )
}

fn arm_owned_notified(
    notify: tokio::sync::futures::OwnedNotified,
) -> Pin<Box<tokio::sync::futures::OwnedNotified>> {
    let mut wait = Box::pin(notify);
    wait.as_mut().enable();
    wait
}

fn arm_versioned_notify(notify: &VersionedNotify) -> RequestPreparedWake {
    arm_owned_notified(notify.notified_owned())
}

struct RequestRemoteWakeSnapshot {
    instance: RelayPathInstance,
    commands: ReliablePathCommandSender,
    boundary_gen: Option<u64>,
    tcp_peer_service_ver: Option<u64>,
    native_stamp: Option<CarrierRateAuthorityStamp>,
}

struct RequestWorkChangeSnapshot {
    work_changed: VersionedNotify,
    work_gen0: u64,
    path_model_gen0: u64,
    path_structural_gen0: u64,
    remotes: SmallVec<[RequestRemoteWakeSnapshot; 4]>,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum RequestTcpServiceWakeScope {
    All,
    Pair(RelayPathInstance, RelayPathInstance),
    None,
}

impl RequestWorkChangeSnapshot {
    fn capture(
        state: &RequestProductState,
        context: &ClientPathContext,
        instance: RelayPathInstance,
    ) -> Self {
        Self::capture_filtered(state, context, instance, None)
    }

    fn capture_scoped_tcp(
        state: &RequestProductState,
        context: &ClientPathContext,
        instance: RelayPathInstance,
        boundary_scope: BoundaryWakeScope<RelayPathInstance>,
        tcp_service_scope: RequestTcpServiceWakeScope,
    ) -> Self {
        let filter: Option<SmallVec<[RelayPathInstance; 3]>> =
            match (boundary_scope, tcp_service_scope) {
                (BoundaryWakeScope::None, RequestTcpServiceWakeScope::None) => {
                    Some(SmallVec::new())
                }
                (BoundaryWakeScope::Competitor(w), RequestTcpServiceWakeScope::Pair(a, b)) => {
                    let mut keep = SmallVec::new();
                    keep.push(w);
                    if a != w {
                        keep.push(a);
                    }
                    if b != w && b != a {
                        keep.push(b);
                    }
                    Some(keep)
                }
                (BoundaryWakeScope::Competitor(w), RequestTcpServiceWakeScope::None) => {
                    let mut keep = SmallVec::new();
                    keep.push(w);
                    Some(keep)
                }
                (BoundaryWakeScope::None, RequestTcpServiceWakeScope::Pair(a, b)) => {
                    let mut keep = SmallVec::new();
                    keep.push(a);
                    if b != a {
                        keep.push(b);
                    }
                    Some(keep)
                }
                _ => None,
            };
        Self::capture_filtered(state, context, instance, filter.as_deref())
    }

    fn capture_filtered(
        state: &RequestProductState,
        context: &ClientPathContext,
        instance: RelayPathInstance,
        only_instances: Option<&[RelayPathInstance]>,
    ) -> Self {
        let cap = only_instances.map_or(state.remotes.paths.len(), <[RelayPathInstance]>::len);
        let mut remotes = SmallVec::with_capacity(cap);
        if cap > 0 {
            for remote in &state.remotes.paths {
                let remote_instance = remote.instance();
                if let Some(allowed) = only_instances
                    && !allowed.contains(&remote_instance)
                {
                    continue;
                }
                let ReliablePathStreamOutput::Fixed(output) = &remote.stream.output else {
                    continue;
                };
                let commands = output.commands();
                remotes.push(RequestRemoteWakeSnapshot {
                    instance: remote_instance,
                    commands: commands.clone(),
                    boundary_gen: (remote_instance != instance)
                        .then(|| commands.writer_boundary().generation()),
                    tcp_peer_service_ver: (remote_instance.key.underlay == UnderlayProtocol::Tcp)
                        .then(|| commands.tcp_peer_service_version()),
                    native_stamp: commands
                        .native_rate_authority()
                        .map(|native| native.accepted_change_stamp()),
                });
            }
        }
        Self {
            work_changed: state.prepared.work_changed.clone(),
            work_gen0: state.prepared.work_changed.generation(),
            path_model_gen0: context.path_model_generation(),
            path_structural_gen0: context.path_structural_generation(),
            remotes,
        }
    }

    #[allow(clippy::too_many_arguments)]
    fn arm_or_ready(
        self,
        context: &ClientPathContext,
        instance: RelayPathInstance,
        commitments: Option<&PreparedNativeCommitmentInputs<RelayPathInstance>>,
        mut extra_waits: Vec<PreparedOriginalWait>,
        deadline: Option<Instant>,
        boundary_scope: BoundaryWakeScope<RelayPathInstance>,
        tcp_service_scope: RequestTcpServiceWakeScope,
    ) -> RequestPreparedWake {
        let structural_only_model = tcp_service_scope == RequestTcpServiceWakeScope::None;
        let model_changed = |ctx: &ClientPathContext| {
            if structural_only_model {
                ctx.path_structural_generation() != self.path_structural_gen0
            } else {
                ctx.path_model_generation() != self.path_model_gen0
            }
        };
        let base = if self.work_changed.generation() != self.work_gen0 || model_changed(context) {
            Box::pin(std::future::ready(())) as RequestPreparedWake
        } else {
            let work_wait = arm_owned_notified(self.work_changed.notified_owned());
            let path_model_wait = if structural_only_model {
                context.arm_path_structural_publication(self.path_structural_gen0)
            } else {
                context.arm_path_model_publication(self.path_model_gen0)
            };
            let mut already_changed =
                self.work_changed.generation() != self.work_gen0 || model_changed(context);
            let mut boundary_waits: SmallVec<[Pin<Box<tokio::sync::futures::OwnedNotified>>; 4]> =
                SmallVec::new();
            let mut native_watches = SmallVec::new();
            if !already_changed {
                match boundary_scope {
                    BoundaryWakeScope::None => {}
                    BoundaryWakeScope::Competitor(winner) => {
                        if let Some(snapped) = self.remotes.iter().find(|r| r.instance == winner)
                            && let Some(gen0) = snapped.boundary_gen
                        {
                            let boundary = snapped.commands.writer_boundary();
                            let current_gen = boundary.generation();
                            if current_gen & 1 == 0 {
                                already_changed = true;
                            } else {
                                let wait =
                                    arm_owned_notified(boundary.occupied_notify().notified_owned());
                                if boundary.generation() != current_gen
                                    || (gen0 & 1 != 0 && current_gen != gen0)
                                {
                                    already_changed = true;
                                } else {
                                    boundary_waits.push(wait);
                                }
                            }
                        }
                    }
                    BoundaryWakeScope::AnyReady => {
                        for snapped in &self.remotes {
                            if let Some(gen0) = snapped.boundary_gen
                                && gen0 & 1 != 0
                            {
                                let boundary = snapped.commands.writer_boundary();
                                let wait =
                                    arm_owned_notified(boundary.occupied_notify().notified_owned());
                                if boundary.generation() != gen0 {
                                    already_changed = true;
                                    break;
                                }
                                boundary_waits.push(wait);
                            }
                        }
                    }
                }
            }
            if !already_changed {
                for snapped in &self.remotes {
                    let watch_tcp = match tcp_service_scope {
                        RequestTcpServiceWakeScope::All => true,
                        RequestTcpServiceWakeScope::Pair(a, b) => {
                            snapped.instance == a || snapped.instance == b
                        }
                        RequestTcpServiceWakeScope::None => false,
                    };
                    if watch_tcp && let Some(ver0) = snapped.tcp_peer_service_ver {
                        let wait = arm_owned_notified(
                            snapped.commands.tcp_peer_service_notify().notified_owned(),
                        );
                        if snapped.commands.tcp_peer_service_version() != ver0 {
                            already_changed = true;
                            break;
                        }
                        boundary_waits.push(wait);
                    }
                    if let (Some(native), Some(stamp0)) = (
                        snapped.commands.native_rate_authority(),
                        snapped.native_stamp,
                    ) {
                        let changes = native.accepted_change_cursor();
                        if *changes.borrow() != stamp0 {
                            already_changed = true;
                            break;
                        }
                        native_watches.push(changes);
                    }
                }
            }
            if already_changed {
                Box::pin(std::future::ready(())) as RequestPreparedWake
            } else {
                Box::pin(async move {
                    tokio::select! {
                        () = work_wait => {}
                        () = path_model_wait => {}
                        () = await_any_notified(boundary_waits) => {}
                        () = await_any_watch(native_watches) => {}
                    }
                }) as RequestPreparedWake
            }
        };
        if let Some(terminal) = commitments.and_then(|c| c.selected_terminal_wait(instance)) {
            extra_waits.push(terminal);
        }
        let base = prepared_wait_with_native_commitment(base, extra_waits);
        prepared_wait_with_recovery_deadline(base, deadline)
    }

    /// Wait mode for an ECF-suppressed bulk request writer: sleeps without
    /// waking on fast-path commits (`work_changed`), writer-boundary flips,
    /// TCP peer service ACKs, or QUIC `accepted_change_cursor` ticks. Wakes
    /// only on structural client path changes, crossing deadline, own terminal
    /// wait, or registration notices (membership/close/error/backlog threshold).
    fn arm_ecf_suppressed(
        self,
        context: &ClientPathContext,
        instance: RelayPathInstance,
        commitments: Option<&PreparedNativeCommitmentInputs<RelayPathInstance>>,
        deadline: Option<Instant>,
    ) -> RequestPreparedWake {
        let base = if context.path_structural_generation() != self.path_structural_gen0 {
            Box::pin(std::future::ready(())) as RequestPreparedWake
        } else {
            let path_structural_wait =
                context.arm_path_structural_publication(self.path_structural_gen0);
            if context.path_structural_generation() != self.path_structural_gen0 {
                Box::pin(std::future::ready(())) as RequestPreparedWake
            } else {
                path_structural_wait
            }
        };
        let extra_waits = commitments
            .and_then(|c| c.selected_terminal_wait(instance))
            .into_iter()
            .collect();
        let base = prepared_wait_with_native_commitment(base, extra_waits);
        prepared_wait_with_recovery_deadline(base, deadline)
    }
}

enum LazyRequestWake {
    Unarmed,
    Captured(Box<RequestWorkChangeSnapshot>),
}

impl LazyRequestWake {
    fn ensure_captured(
        &mut self,
        state: &RequestProductState,
        context: &ClientPathContext,
        instance: RelayPathInstance,
    ) {
        if matches!(self, Self::Unarmed) {
            *self = Self::Captured(Box::new(RequestWorkChangeSnapshot::capture(
                state, context, instance,
            )));
        }
    }

    fn ensure_captured_scoped(
        &mut self,
        state: &RequestProductState,
        context: &ClientPathContext,
        instance: RelayPathInstance,
        boundary_scope: BoundaryWakeScope<RelayPathInstance>,
        tcp_service_scope: RequestTcpServiceWakeScope,
    ) {
        if matches!(self, Self::Unarmed) {
            *self = Self::Captured(Box::new(RequestWorkChangeSnapshot::capture_scoped_tcp(
                state,
                context,
                instance,
                boundary_scope,
                tcp_service_scope,
            )));
        }
    }

    #[allow(clippy::too_many_arguments)]
    fn arm_or_ready(
        self,
        context: &ClientPathContext,
        instance: RelayPathInstance,
        commitments: Option<&PreparedNativeCommitmentInputs<RelayPathInstance>>,
        extra_waits: Vec<PreparedOriginalWait>,
        deadline: Option<Instant>,
        boundary_scope: BoundaryWakeScope<RelayPathInstance>,
        tcp_service_scope: RequestTcpServiceWakeScope,
    ) -> RequestPreparedWake {
        match self {
            Self::Captured(snapshot) => snapshot.arm_or_ready(
                context,
                instance,
                commitments,
                extra_waits,
                deadline,
                boundary_scope,
                tcp_service_scope,
            ),
            Self::Unarmed => {
                debug_assert!(false, "unarmed request wake must be captured before drop");
                Box::pin(std::future::ready(()))
            }
        }
    }

    fn arm_ecf_suppressed(
        self,
        context: &ClientPathContext,
        instance: RelayPathInstance,
        commitments: Option<&PreparedNativeCommitmentInputs<RelayPathInstance>>,
        deadline: Option<Instant>,
    ) -> RequestPreparedWake {
        match self {
            Self::Captured(snapshot) => {
                snapshot.arm_ecf_suppressed(context, instance, commitments, deadline)
            }
            Self::Unarmed => {
                debug_assert!(false, "unarmed request wake must be captured before drop");
                Box::pin(std::future::ready(()))
            }
        }
    }
}

fn other_active_request_recovery_watcher(
    state: &RequestProductState,
    instance: RelayPathInstance,
) -> bool {
    let Some(watcher) = state.prepared.recovery_watcher else {
        return false;
    };
    if watcher == instance {
        return false;
    }
    // A recorded watcher that gave the watch up (its writer suspended in
    // other work, refused, or parked under ECF suppression ignoring
    // `work_changed`) is not active: this claimant must retake it.
    state.prepared.registrations.iter().any(|reg| {
        reg.request_instance() == Some(watcher)
            && reg.holds_recovery_watch()
            && reg.is_deferred_waiting()
            && reg.is_writer_ready()
            && !reg.is_ecf_suppressed()
    })
}

fn record_source_error(state: &mut RequestProductState, error: RuntimeError) {
    state.prepared.pending_error = Some(error);
    state.prepared.claims_active = false;
    state.prepared.recovery_watcher = None;
    state.prepared.work_changed.notify_waiters();
    for registration in &state.prepared.registrations {
        registration.notify();
    }
    state.prepared.actor_changed.notify_waiters();
}

fn source_matches(
    state: &mut RequestProductState,
    frame: &Frame,
    lane: TrafficClass,
    quantum: usize,
) -> bool {
    state.prepared.request_lane == lane
        && state.prepared.data_quantum_bytes == quantum
        && matches!(frame, Frame::StreamData { offset, .. } if *offset == state.send_stream.next_offset())
        && RequestQueuedSourceCommit {
            send_stream: &mut state.send_stream,
            sender_queue: &mut state.sender_queue,
        }
        .validate(frame)
        .is_ok()
}

/// Other writers offer current scheduling opportunities, not ownership of
/// this source prefix. Sample them again at each selection; an unselected
/// writer withdrawing must not invalidate an otherwise unchanged winner.
fn current_ready_instances(state: &RequestProductState) -> SmallVec<[RelayPathInstance; 8]> {
    state
        .remotes
        .paths
        .iter()
        .filter_map(|path| {
            let ReliablePathStreamOutput::Fixed(output) = &path.stream.output else {
                return None;
            };
            output
                .commands()
                .writer_boundary()
                .snapshot()
                .filter(|receipt| receipt.instance() == path.instance().path_instance_id)
                .map(|_| path.instance())
        })
        .collect()
}

fn selected_commands(
    state: &RequestProductState,
    instance: RelayPathInstance,
) -> Option<ReliablePathCommandSender> {
    let path = state
        .remotes
        .paths
        .iter()
        .find(|p| p.instance() == instance)?;
    let ReliablePathStreamOutput::Fixed(output) = &path.stream.output else {
        return None;
    };
    Some(output.commands().clone())
}

/// Narrow only the wait after a fully evaluated refusal. No positive
/// selection or recovery decision survives the next writer turn.
fn arm_recovery_change(
    state: &RequestProductState,
    context: &ClientPathContext,
    recovery: &RequestPreparedRecoveryObservation,
) -> Option<RequestPreparedWake> {
    if recovery.covered_only {
        return Some(arm_versioned_notify(&state.prepared.work_changed));
    }
    let stream = &state.send_stream;
    if recovery.candidate.is_some()
        || state.prepared.request_lane != TrafficClass::Throughput
        || !state.sender_queue.is_empty()
        || state.last_send_ack.has_gaps()
        || stream.next_offset() >= stream.peer_max_offset()
    {
        return None;
    }
    let due = recovery.next_deadline?;
    let (owner, clock) =
        state
            .sender
            .multipath
            .head_original_clock(crate::protocol::OffsetRange {
                start: stream.data_ack_frontier(),
                end: stream.next_offset(),
            })?;
    if due < clock.fallback_at || due <= Instant::now() {
        return None;
    }
    // Neither another Ready writer nor a different path's metrics can
    // authorize an unreported Throughput copy before this TCP deadline.
    let path = state
        .remotes
        .paths
        .iter()
        .find(|path| path.instance() == owner)?;
    let ReliablePathStreamOutput::Fixed(output) = &path.stream.output else {
        return None;
    };
    let terminal = output.commands().terminal_signal();
    let (snapshot, timing) = context.observe_tcp_assignment_clock(owner)?;
    if terminal.cause().is_some() || !clock.at_tcp_fallback_floor(snapshot) {
        return None;
    }
    let product = arm_versioned_notify(&state.prepared.work_changed);
    Some(Box::pin(async move {
        tokio::select! {
            () = product => {}
            () = timing => {}
            _ = terminal.wait() => {}
        }
    }))
}

fn current_recovery(
    state: &mut RequestProductState,
    context: &ClientPathContext,
    lane: TrafficClass,
    inputs: &RequestRelayNativeInputs,
) -> RequestPreparedRecoveryObservation {
    let ready = current_ready_instances(state);
    let RequestProductState {
        sender,
        remotes,
        send_stream,
        sender_queue,
        last_send_ack,
        ..
    } = state;
    sender.next_prepared_recovery(
        context,
        remotes,
        send_stream,
        sender_queue,
        last_send_ack,
        lane,
        inputs,
        &ready,
        Instant::now(),
    )
}

fn current_recovery_cached(
    state: &mut RequestProductState,
    context: &ClientPathContext,
    lane: TrafficClass,
    inputs: &RequestRelayNativeInputs,
) -> RequestPreparedRecoveryObservation {
    let ready = current_ready_instances(state);
    let RequestProductState {
        sender,
        remotes,
        send_stream,
        sender_queue,
        last_send_ack,
        ..
    } = state;
    sender.next_prepared_recovery_cached(
        context,
        remotes,
        send_stream,
        sender_queue,
        last_send_ack,
        lane,
        inputs,
        &ready,
        Instant::now(),
    )
}

#[cfg(test)]
thread_local! {
    static ORIGINAL_SELECTIONS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

#[cfg(test)]
pub(super) fn count_original_selections<T>(action: impl FnOnce() -> T) -> (T, usize) {
    let before = ORIGINAL_SELECTIONS.with(std::cell::Cell::get);
    let value = action();
    (
        value,
        ORIGINAL_SELECTIONS.with(std::cell::Cell::get) - before,
    )
}

#[allow(clippy::too_many_arguments)]
fn select_current_original(
    state: &mut RequestProductState,
    context: &ClientPathContext,
    frame: &Frame,
    lane: TrafficClass,
    inputs: &RequestRelayNativeInputs,
    commitments: &PreparedNativeCommitmentInputs<RelayPathInstance>,
    waits: &mut Vec<PreparedOriginalWait>,
    reconcile: bool,
    invoking_writer: RelayPathInstance,
    ecf_suppression: &mut Option<BulkEcfSuppression>,
) -> Option<RequestMultipathPlan> {
    #[cfg(test)]
    ORIGINAL_SELECTIONS.with(|count| count.set(count.get() + 1));
    if reconcile {
        state
            .sender
            .multipath
            .reconcile_original_claim(context, &state.remotes);
    }
    let current_ready = current_ready_instances(state);
    let ready = commitments.original_ready(&current_ready, waits);
    if ready.is_empty() {
        return None;
    }
    // Single-path bulk admission still requires full authority evidence; capture
    // it in one pass instead of locking and observing client path health twice.
    let observation = state.sender.multipath.observe_original_claim_from_inputs(
        context,
        &state.remotes,
        frame,
        lane,
        lane.is_bulk(),
        inputs,
    )?;
    let staged_backlog_bytes = state.sender_queue.data_bytes() as u64;
    state
        .sender
        .multipath
        .plan_original_claim_from_observation(
            context,
            observation,
            None,
            &state.remotes,
            frame,
            lane,
            frontier(state),
            &ready,
            staged_backlog_bytes,
            Some(invoking_writer),
            ecf_suppression,
        )
        .ok()
}

fn commit_current_recovery(
    state: &mut RequestProductState,
    context: &ClientPathContext,
    candidate: &RequestPreparedRecoveryCandidate,
    ready: &ReliableWriterReadyGuard,
    shape: Option<NativeCarrierSchedulingShapeSnapshot>,
) -> Option<PreparedOriginalClaim> {
    let RequestProductState {
        sender,
        remotes,
        send_stream,
        sender_queue,
        ..
    } = state;
    match sender.commit_prepared_recovery(
        context,
        remotes,
        send_stream,
        sender_queue,
        candidate,
        ready,
        shape,
    ) {
        Ok(_) => {
            state.prepared.work_changed.notify_waiters();
            state.prepared.actor_changed.notify_waiters();
            Some(PreparedOriginalClaim::RecoveryQueued)
        }
        Err(RuntimeError::SenderServiceBlocked) => None,
        Err(error) => {
            record_source_error(state, error);
            Some(PreparedOriginalClaim::Empty)
        }
    }
}

fn slice_prepared_frame(frame: &Frame, limit: Option<usize>) -> Frame {
    match (frame, limit) {
        (
            Frame::StreamData {
                stream_id,
                offset,
                payload,
            },
            Some(limit),
        ) if limit > 0 && payload.len() > limit => Frame::StreamData {
            stream_id: *stream_id,
            offset: *offset,
            payload: payload.slice(..limit),
        },
        _ => frame.clone(),
    }
}

#[allow(clippy::too_many_arguments)]
fn commit_current_original(
    state: &mut RequestProductState,
    context: &ClientPathContext,
    instance: RelayPathInstance,
    lane: TrafficClass,
    plan: &RequestMultipathPlan,
    frame: &Frame,
    guard1_capped: bool,
    ready: &ReliableWriterReadyGuard,
) -> Option<PreparedOriginalClaim> {
    if plan
        .proof_expectation()
        .is_some_and(|proof| !context.relay_path_proof_epoch_is_current(instance.key, proof))
    {
        return None;
    }
    let request_load_claim = if let Some((_, active, latency_sensitive)) = plan.load_expectation() {
        let claim = context.try_reserve_relay_path_load_if_unchanged(
            instance,
            lane,
            active,
            latency_sensitive,
        )?;
        Some(claim)
    } else {
        None
    };
    let position = plan.target_position_for_apply(&state.remotes, lane)?;
    if !plan.target_retains_exact_eligibility(context, lane) {
        return None;
    }
    // This is an imminent native action, not admission to a future Data
    // command queue. Consuming the writer epoch cannot create W/P/E credit.
    if !ready.try_consume() {
        return None;
    }
    let had_no_inflight_before = state.send_stream.reinjection_bytes() == 0;
    let RequestProductState {
        sender,
        sender_queue,
        send_stream,
        remotes,
        ..
    } = state;
    let path_count = remotes.paths.len();
    let result = sender.commit_fenced_frame_product(
        context,
        remotes,
        RequestFrameProductCommit {
            plan,
            frame,
            cause: RelaySendCause::StreamData,
            position,
            path_count,
            reinjection_target_snapshot: None,
            request_load_claim,
        },
        Some(&mut RequestQueuedSourceCommit {
            send_stream,
            sender_queue,
        }),
    );
    match result {
        Ok(_) => {
            state.prepared.last_claimed_at = Some(Instant::now());
            state.prepared.last_original_winner = Some(instance);
            state.prepared.actor_changed.notify_waiters();
            let data_bytes = state.sender_queue.data_bytes();
            if data_bytes == 0 {
                // Nothing is queued any more for a sole notice to answer for.
                for registration in &state.prepared.registrations {
                    registration.discharge_sole_notice();
                }
            }
            let credit_exhausted =
                state.send_stream.next_offset() == state.send_stream.peer_max_offset();
            if credit_exhausted {
                for registration in &state.prepared.registrations {
                    if registration.is_ecf_suppressed() {
                        registration.notify();
                    }
                }
            }
            if data_bytes > 0 || credit_exhausted || had_no_inflight_before {
                state.prepared.work_changed.notify_waiters();
            }
            let quiet = data_bytes == 0
                && state.last_send_ack.gaps().is_empty()
                && !credit_exhausted
                && lane == TrafficClass::Throughput;
            let watched = quiet && other_active_request_recovery_watcher(state, instance);
            if quiet && !watched {
                // Nobody watches this quiet stream: the committer's requeued
                // notice is the only party that will take the recovery watch,
                // and the write it sits behind may suspend. Mark it now.
                if let Some(committer) = state
                    .prepared
                    .registrations
                    .iter()
                    .find(|registration| registration.request_instance() == Some(instance))
                {
                    committer.take_recovery_watch(&state.prepared.registrations, true);
                }
            }
            let requeue_needed = !quiet || !watched;
            Some(PreparedOriginalClaim::Claimed {
                frame: frame.clone(),
                source_backlogged: data_bytes > 0 && !guard1_capped,
                requeue_needed,
            })
        }
        Err(RequestFrameAdmissionError::Source(error)) => {
            record_source_error(state, RuntimeError::Stream(error));
            Some(PreparedOriginalClaim::Empty)
        }
        Err(RequestFrameAdmissionError::Runtime(error)) => {
            record_source_error(state, error);
            Some(PreparedOriginalClaim::Empty)
        }
        Err(
            RequestFrameAdmissionError::ServiceBlocked
            | RequestFrameAdmissionError::OrderedTerminalPending
            | RequestFrameAdmissionError::SourceChanged,
        ) => None,
    }
}

/// Every owner acquisition is nonblocking so contention cannot park the native
/// writer's input service. No await or Native read occurs between the final
/// owner lock and Product commit. Refused source remains shared and unclaimed.
pub(in crate::runtime) fn claim_prepared_request_data(
    owner: &SharedRequestProduct,
    context: &ClientPathContext,
    instance: RelayPathInstance,
    ready: &ReliableWriterReadyGuard,
    registration: &PreparedOriginalRegistration,
) -> PreparedOriginalClaim {
    if ready.receipt().instance() != instance.path_instance_id {
        return PreparedOriginalClaim::Empty;
    }
    let mut state = match owner.arm_claim().try_lock() {
        Ok(state) => state,
        Err(wait) => return PreparedOriginalClaim::Busy(wait),
    };
    if !registration_is_current(&state, instance, registration) {
        return PreparedOriginalClaim::Empty;
    }
    let lane = state.prepared.request_lane;
    let quantum = state.prepared.data_quantum_bytes;
    let payload = state
        .sender_queue
        .front()
        .and_then(|(_, queued)| match &queued.kind {
            ReliableRelayQueuedWorkKind::Data(payload) => {
                Some(payload.slice(..quantum.min(payload.len()).max(1)))
            }
            _ => None,
        });
    let frame = match payload.map(|payload| state.send_stream.prepare_data(payload)) {
        Some(Ok(frame)) => Some(frame),
        None
        | Some(Err(
            StreamError::FlowControlBlocked { .. }
            | StreamError::ReinjectionCacheFull { .. }
            | StreamError::TooManyReinjectionCacheChunks { .. },
        )) => None,
        Some(Err(error)) => {
            record_source_error(&mut state, RuntimeError::Stream(error));
            return PreparedOriginalClaim::Empty;
        }
    };
    if frame.is_none()
        && state.sender_queue.front().is_none()
        && state.send_stream.reinjection_bytes() == 0
    {
        // Nothing queued and nothing retained: nothing to answer for.
        registration.discharge_idle_source();
        return PreparedOriginalClaim::Empty;
    }
    let quiet_steady_state = frame.is_none()
        && lane == TrafficClass::Throughput
        && state.sender_queue.is_empty()
        && state.last_send_ack.gaps().is_empty()
        && state.send_stream.next_offset() < state.send_stream.peer_max_offset();
    if quiet_steady_state
        && state.prepared.last_original_winner.is_some()
        && other_active_request_recovery_watcher(&state, instance)
    {
        // Nothing is queued and an active watcher answers for the rest.
        registration.discharge_sole_notice();
        return PreparedOriginalClaim::Empty;
    }
    // Original preparation may publish proofs before Native sampling, but its
    // detached-predecessor refusal must not suppress separate recovery service.
    let original_prepared = frame.as_ref().is_some_and(|frame| {
        let RequestProductState {
            sender, remotes, ..
        } = &mut *state;
        sender
            .multipath
            .prepare_original_claim(context, remotes, frame)
            .is_ok()
    });
    if !ready.receipt().is_current() {
        let wake = RequestWorkChangeSnapshot::capture(&state, context, instance);
        drop(state);
        return PreparedOriginalClaim::Blocked(wake.arm_or_ready(
            context,
            instance,
            None,
            Vec::new(),
            None,
            BoundaryWakeScope::AnyReady,
            RequestTcpServiceWakeScope::All,
        ));
    }
    #[cfg(test)]
    let has_test_resolve_hook = owner.has_before_prepared_native_resolve_for_test();
    #[cfg(not(test))]
    let has_test_resolve_hook = false;
    let all_tcp_no_native = !has_test_resolve_hook
        && state.remotes.paths.iter().all(|path| {
            path.key().underlay == UnderlayProtocol::Tcp
                && match &path.stream.output {
                    ReliablePathStreamOutput::Fixed(output) => {
                        output.commands().native_rate_authority().is_none()
                            && !output.commands().has_native_commitment()
                    }
                    ReliablePathStreamOutput::Switchable(_) => false,
                }
        });
    let (mut wake, inputs, commitments, mut state) = if all_tcp_no_native {
        let inputs = RequestRelayNativeInputs::tcp_only(
            state.remotes.membership_generation(),
            &state.remotes.paths,
        );
        (
            LazyRequestWake::Unarmed,
            inputs,
            PreparedNativeCommitmentInputs::empty(),
            state,
        )
    } else {
        let wake = LazyRequestWake::Captured(Box::new(RequestWorkChangeSnapshot::capture(
            &state, context, instance,
        )));
        let capture = RequestRelayNativeCapture::new(
            state.remotes.membership_generation(),
            &state.remotes.paths,
        );
        let commitment_handles: SmallVec<[_; 8]> = state
            .remotes
            .paths
            .iter()
            .filter_map(|path| {
                let ReliablePathStreamOutput::Fixed(output) = &path.stream.output else {
                    return None;
                };
                Some((path.instance(), output.commands().native_commitment()))
            })
            .collect();
        drop(state);
        #[cfg(test)]
        owner.run_before_prepared_native_resolve_for_test();
        let inputs = capture.resolve();
        let commitments = PreparedNativeCommitmentInputs::capture(commitment_handles);
        // Arm anew after our earlier unlock; it is not a release credit for a
        // competing holder. Busy discards this advisory capture and retries fresh.
        let state = match owner.arm_claim().try_lock() {
            Ok(state) => state,
            Err(wait) => return PreparedOriginalClaim::Busy(wait),
        };
        if !registration_is_current(&state, instance, registration) {
            return PreparedOriginalClaim::Empty;
        }
        (wake, inputs, commitments, state)
    };
    let mut commitment_waits = Vec::new();
    if state.prepared.request_lane != lane || !ready.receipt().is_current() {
        wake.ensure_captured(&state, context, instance);
        drop(state);
        return PreparedOriginalClaim::Blocked(wake.arm_or_ready(
            context,
            instance,
            Some(&commitments),
            Vec::new(),
            None,
            BoundaryWakeScope::AnyReady,
            RequestTcpServiceWakeScope::All,
        ));
    }
    if let Err(error) = commitments.check_selected(instance) {
        return PreparedOriginalClaim::CarrierFailed(RuntimeError::from(error));
    }
    let quiet_steady_state = frame.is_none()
        && lane == TrafficClass::Throughput
        && state.sender_queue.is_empty()
        && state.last_send_ack.gaps().is_empty()
        && state.send_stream.next_offset() < state.send_stream.peer_max_offset();
    if quiet_steady_state
        && state.prepared.last_original_winner.is_some()
        && other_active_request_recovery_watcher(&state, instance)
    {
        registration.discharge_sole_notice();
        return PreparedOriginalClaim::Empty;
    }
    let recovery = current_recovery(&mut state, context, lane, &inputs);
    if frame.is_none()
        && let Some(changed) = arm_recovery_change(&state, context, &recovery)
    {
        if quiet_steady_state && state.prepared.last_original_winner.is_some() {
            state.prepared.recovery_watcher = Some(instance);
            registration.take_recovery_watch(&state.prepared.registrations, true);
        }
        // Arm before releasing Product. Keep the original deadline and
        // invoking Native failure independent of the assignment owner.
        drop(state);
        let terminal = commitments.selected_terminal_wait(instance);
        let with_term =
            prepared_wait_with_native_commitment(changed, terminal.into_iter().collect());
        return PreparedOriginalClaim::Blocked(prepared_wait_with_recovery_deadline(
            with_term,
            recovery.next_deadline,
        ));
    }
    let recovery_deadline = recovery.next_deadline;
    if let Some(candidate) = recovery.candidate {
        if candidate.target != instance {
            let winner = candidate.target;
            let selected = state
                .prepared
                .registrations
                .iter()
                .find(|registration| registration.request_instance() == Some(winner))
                .cloned();
            wake.ensure_captured_scoped(
                &state,
                context,
                instance,
                BoundaryWakeScope::Competitor(winner),
                RequestTcpServiceWakeScope::Pair(instance, winner),
            );
            drop(state);
            if let Some(selected) = selected {
                selected.notify();
            }
            return PreparedOriginalClaim::Blocked(wake.arm_or_ready(
                context,
                instance,
                Some(&commitments),
                Vec::new(),
                recovery_deadline,
                BoundaryWakeScope::Competitor(winner),
                RequestTcpServiceWakeScope::Pair(instance, winner),
            ));
        }
        let Some(commands) = selected_commands(&state, instance) else {
            wake.ensure_captured(&state, context, instance);
            drop(state);
            return PreparedOriginalClaim::Blocked(wake.arm_or_ready(
                context,
                instance,
                Some(&commitments),
                Vec::new(),
                recovery_deadline,
                BoundaryWakeScope::AnyReady,
                RequestTcpServiceWakeScope::All,
            ));
        };
        if candidate.plan.product_only_commit(&commands) {
            return commit_current_recovery(&mut state, context, &candidate, ready, None)
                .unwrap_or_else(|| {
                    wake.ensure_captured(&state, context, instance);
                    drop(state);
                    PreparedOriginalClaim::Blocked(wake.arm_or_ready(
                        context,
                        instance,
                        Some(&commitments),
                        Vec::new(),
                        recovery_deadline,
                        BoundaryWakeScope::None,
                        RequestTcpServiceWakeScope::All,
                    ))
                });
        }
        wake.ensure_captured(&state, context, instance);
        drop(state);
        let attempt = owner.arm_claim();
        let mut other_selected = None;
        let mut other_selected_id = None;
        let result = candidate
            .commit_with_current_native_shape(&commands, |shape| {
                let mut state = match attempt.try_lock() {
                    Ok(state) => state,
                    Err(wait) => return Some(PreparedOriginalClaim::Busy(wait)),
                };
                if !registration_is_current(&state, instance, registration) {
                    return Some(PreparedOriginalClaim::Empty);
                }
                if state.prepared.request_lane != lane || !ready.receipt().is_current() {
                    return None;
                }
                if let Err(error) = commitments.check_selected(instance) {
                    return Some(PreparedOriginalClaim::CarrierFailed(RuntimeError::from(
                        error,
                    )));
                }
                let current_inputs = match shape {
                    Some(shape) => inputs.with_fenced_target(instance, shape),
                    None => inputs,
                };
                let current =
                    current_recovery_cached(&mut state, context, lane, &current_inputs).candidate?;
                if current.target != candidate.target {
                    other_selected_id = Some(current.target);
                    other_selected = state
                        .prepared
                        .registrations
                        .iter()
                        .find(|registration| {
                            registration.request_instance() == Some(current.target)
                        })
                        .cloned();
                    return None;
                }
                // The fresh query re-proves authority. Its newly constructed
                // batch validity deadline is not the identity of that authority;
                // compare cause kind while retaining exact target/range checks.
                if current.frame != candidate.frame
                    || std::mem::discriminant(&current.cause)
                        != std::mem::discriminant(&candidate.cause)
                    || !current.authority.same_intent(&candidate.authority)
                {
                    return None;
                }
                commit_current_recovery(&mut state, context, &current, ready, shape)
            })
            .flatten();
        if let Some(selected) = other_selected {
            selected.notify();
        }
        return result.unwrap_or_else(|| {
            PreparedOriginalClaim::Blocked(
                wake.arm_or_ready(
                    context,
                    instance,
                    Some(&commitments),
                    Vec::new(),
                    recovery_deadline,
                    other_selected_id
                        .map_or(BoundaryWakeScope::AnyReady, BoundaryWakeScope::Competitor),
                    RequestTcpServiceWakeScope::All,
                ),
            )
        });
    }
    let Some(frame) = frame else {
        return if state.sender_queue.front().is_none() && state.send_stream.reinjection_bytes() == 0
        {
            registration.discharge_idle_source();
            PreparedOriginalClaim::Empty
        } else {
            if quiet_steady_state && state.prepared.last_original_winner.is_some() {
                if other_active_request_recovery_watcher(&state, instance) {
                    registration.discharge_sole_notice();
                    return PreparedOriginalClaim::Empty;
                }
                state.prepared.recovery_watcher = Some(instance);
                registration.take_recovery_watch(&state.prepared.registrations, true);
            }
            let tcp_service_scope = if quiet_steady_state {
                RequestTcpServiceWakeScope::None
            } else {
                RequestTcpServiceWakeScope::All
            };
            wake.ensure_captured_scoped(
                &state,
                context,
                instance,
                BoundaryWakeScope::None,
                tcp_service_scope,
            );
            drop(state);
            PreparedOriginalClaim::Blocked(wake.arm_or_ready(
                context,
                instance,
                Some(&commitments),
                Vec::new(),
                recovery_deadline,
                BoundaryWakeScope::None,
                tcp_service_scope,
            ))
        };
    };
    if !original_prepared || !source_matches(&mut state, &frame, lane, quantum) {
        wake.ensure_captured(&state, context, instance);
        drop(state);
        return PreparedOriginalClaim::Blocked(wake.arm_or_ready(
            context,
            instance,
            Some(&commitments),
            Vec::new(),
            recovery_deadline,
            BoundaryWakeScope::AnyReady,
            RequestTcpServiceWakeScope::All,
        ));
    }
    let mut ecf_suppression: Option<BulkEcfSuppression> = None;
    let Some(plan) = select_current_original(
        &mut state,
        context,
        &frame,
        lane,
        &inputs,
        &commitments,
        &mut commitment_waits,
        true,
        instance,
        &mut ecf_suppression,
    ) else {
        if let Some(suppression) = ecf_suppression {
            let wake_deadline = Some(recovery_deadline.map_or(suppression.wake_deadline, |d| {
                d.min(suppression.wake_deadline)
            }));
            if state.prepared.recovery_watcher == Some(instance) {
                state.prepared.recovery_watcher = None;
            }
            registration.discharge_recovery_watch();
            registration.arm_ecf_suppression(suppression.unblock_backlog_bytes);
            wake.ensure_captured(&state, context, instance);
            drop(state);
            if suppression.refresh_idle_rtt {
                commitments.request_idle_rtt(instance);
            }
            return PreparedOriginalClaim::Blocked(wake.arm_ecf_suppressed(
                context,
                instance,
                Some(&commitments),
                wake_deadline,
            ));
        }
        wake.ensure_captured(&state, context, instance);
        drop(state);
        return PreparedOriginalClaim::Blocked(wake.arm_or_ready(
            context,
            instance,
            Some(&commitments),
            commitment_waits,
            recovery_deadline,
            BoundaryWakeScope::None,
            RequestTcpServiceWakeScope::All,
        ));
    };
    if plan.target().1 != instance {
        let winner = plan.target().1;
        let selected = state
            .prepared
            .registrations
            .iter()
            .find(|current| current.request_instance() == Some(winner))
            .cloned();
        wake.ensure_captured_scoped(
            &state,
            context,
            instance,
            BoundaryWakeScope::Competitor(winner),
            RequestTcpServiceWakeScope::Pair(instance, winner),
        );
        drop(state);
        // The selected writer inherits a sole notice's responsibility.
        registration.notify_selected(selected.as_ref());
        return PreparedOriginalClaim::Blocked(wake.arm_or_ready(
            context,
            instance,
            Some(&commitments),
            commitment_waits,
            recovery_deadline,
            BoundaryWakeScope::Competitor(winner),
            RequestTcpServiceWakeScope::Pair(instance, winner),
        ));
    }
    let Some(commands) = selected_commands(&state, instance) else {
        wake.ensure_captured(&state, context, instance);
        drop(state);
        return PreparedOriginalClaim::Blocked(wake.arm_or_ready(
            context,
            instance,
            Some(&commitments),
            Vec::new(),
            recovery_deadline,
            BoundaryWakeScope::AnyReady,
            RequestTcpServiceWakeScope::All,
        ));
    };
    if plan.product_only_commit(&commands) {
        let guard1_capped = plan.guard1_ramp_limited();
        let commit_frame = slice_prepared_frame(&frame, plan.selected_payload_bytes());
        return commit_current_original(
            &mut state,
            context,
            instance,
            lane,
            &plan,
            &commit_frame,
            guard1_capped,
            ready,
        )
        .unwrap_or_else(|| {
            wake.ensure_captured(&state, context, instance);
            drop(state);
            PreparedOriginalClaim::Blocked(wake.arm_or_ready(
                context,
                instance,
                Some(&commitments),
                commitment_waits,
                recovery_deadline,
                BoundaryWakeScope::AnyReady,
                RequestTcpServiceWakeScope::All,
            ))
        });
    }
    wake.ensure_captured(&state, context, instance);
    drop(state);

    let attempt = owner.arm_claim();
    let mut other_selected = None;
    let mut other_selected_id = None;
    let mut commit_recovery_deadline = recovery_deadline;
    let mut commit_ecf_suppression: Option<BulkEcfSuppression> = None;
    let result = plan.commit_with_current_native_shape(&commands, |shape| {
        let mut state = match attempt.try_lock() {
            Ok(state) => state,
            Err(wait) => return Some(PreparedOriginalClaim::Busy(wait)),
        };
        if !registration_is_current(&state, instance, registration) {
            return Some(PreparedOriginalClaim::Empty);
        }
        if !source_matches(&mut state, &frame, lane, quantum) || !ready.receipt().is_current() {
            return None;
        }
        if let Err(error) = commitments.check_selected(instance) {
            return Some(PreparedOriginalClaim::CarrierFailed(RuntimeError::from(
                error,
            )));
        }
        let current_inputs = match shape {
            Some(shape) => inputs.with_fenced_target(instance, shape),
            None => inputs,
        };
        let recovery = current_recovery_cached(&mut state, context, lane, &current_inputs);
        commit_recovery_deadline = recovery.next_deadline;
        if let Some(candidate) = recovery.candidate {
            if candidate.target != instance {
                other_selected_id = Some(candidate.target);
                other_selected = state
                    .prepared
                    .registrations
                    .iter()
                    .find(|registration| registration.request_instance() == Some(candidate.target))
                    .cloned();
                return None;
            }
            return commit_current_recovery(&mut state, context, &candidate, ready, shape);
        }
        let mut ecf_suppression: Option<BulkEcfSuppression> = None;
        let Some(current_plan) = select_current_original(
            &mut state,
            context,
            &frame,
            lane,
            &current_inputs,
            &commitments,
            &mut commitment_waits,
            false,
            instance,
            &mut ecf_suppression,
        ) else {
            if let Some(suppression) = ecf_suppression {
                if state.prepared.recovery_watcher == Some(instance) {
                    state.prepared.recovery_watcher = None;
                }
                registration.discharge_recovery_watch();
                registration.arm_ecf_suppression(suppression.unblock_backlog_bytes);
                commit_ecf_suppression = Some(suppression);
            }
            return None;
        };
        if current_plan.target().1 != instance {
            other_selected_id = Some(current_plan.target().1);
            other_selected = state
                .prepared
                .registrations
                .iter()
                .find(|current| current.request_instance() == Some(current_plan.target().1))
                .cloned();
            return None;
        }
        let guard1_capped = current_plan.guard1_ramp_limited();
        let commit_frame = slice_prepared_frame(&frame, current_plan.selected_payload_bytes());
        commit_current_original(
            &mut state,
            context,
            instance,
            lane,
            &current_plan,
            &commit_frame,
            guard1_capped,
            ready,
        )
    });
    if let Some(selected) = other_selected {
        selected.notify();
    }
    result.flatten().unwrap_or_else(|| {
        if let Some(suppression) = commit_ecf_suppression {
            let wake_deadline = Some(
                commit_recovery_deadline.map_or(suppression.wake_deadline, |d| {
                    d.min(suppression.wake_deadline)
                }),
            );
            if suppression.refresh_idle_rtt {
                commitments.request_idle_rtt(instance);
            }
            return PreparedOriginalClaim::Blocked(wake.arm_ecf_suppressed(
                context,
                instance,
                Some(&commitments),
                wake_deadline,
            ));
        }
        PreparedOriginalClaim::Blocked(wake.arm_or_ready(
            context,
            instance,
            Some(&commitments),
            commitment_waits,
            commit_recovery_deadline,
            other_selected_id.map_or(BoundaryWakeScope::AnyReady, BoundaryWakeScope::Competitor),
            RequestTcpServiceWakeScope::All,
        ))
    })
}
