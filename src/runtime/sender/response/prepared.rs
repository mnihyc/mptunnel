//! Response bytes receive their first DSN and path owner at native claim.

use super::refusal::ResponseRefusal;
use super::scheduling::{ResponseEcfContext, select_prepared_response_data_path};
use super::service::response_data_dispatch_lane;
use super::{ServerResponseSenderService, SharedResponseProduct};
use crate::model::admission::{BulkEcfSuppression, ReliableDataAckFrontierState};
use crate::model::carrier_rate_authority::CarrierRateAuthorityStamp;
use crate::mux::stream::{ReliableSendStream, StreamError};
use crate::protocol::{Frame, UnderlayProtocol};
use crate::runtime::RuntimeError;
use crate::runtime::path::prepared::{
    BoundaryWakeScope, PreparedNativeCommitmentInputs, PreparedOriginalClaim,
    PreparedOriginalPeers, PreparedOriginalRegistration, PreparedOriginalWait, VersionedNotify,
    await_any_notified, await_any_watch, prepared_wait_with_native_commitment,
    prepared_wait_with_recovery_deadline,
};
use crate::runtime::path::writer_boundary::ReliableWriterReadyGuard;
use crate::runtime::relay::io::AuthoritativeStreamAckSnapshot;
use crate::runtime::sender::queue::{ReliableRelayQueuedWorkKind, ReliableRelaySenderQueue};
use crate::runtime::stream::response::{
    ResponseAcquisitionOutputId, ResponseDispatchTarget, ResponsePreparedNativeInputs,
    ResponsePreparedOutput, ResponseStreamBinding,
};
use crate::scheduler::TrafficClass;
use bytes::Bytes;
use smallvec::SmallVec;
use std::pin::Pin;
use std::sync::Arc;
use std::time::Instant;

/// Compare a recovery frame revalidated from the retained mux cache without
/// scanning bytes when both immutable StreamData views name the same slice.
/// Recovery discovery and final Apply construct the same cache slice twice;
/// `Bytes::slice` preserves its data pointer for that exact range.
pub(super) fn revalidated_recovery_frames_equal(left: &Frame, right: &Frame) -> bool {
    match (left, right) {
        (
            Frame::StreamData {
                stream_id: left_stream,
                offset: left_offset,
                payload: left_payload,
            },
            Frame::StreamData {
                stream_id: right_stream,
                offset: right_offset,
                payload: right_payload,
            },
        ) => {
            left_stream == right_stream
                && left_offset == right_offset
                && left_payload.len() == right_payload.len()
                && (left_payload.as_ptr() == right_payload.as_ptr()
                    || left_payload == right_payload)
        }
        _ => left == right,
    }
}

pub(in crate::runtime) struct ResponseProductState {
    pub(in crate::runtime) sender: ServerResponseSenderService,
    pub(in crate::runtime) send_stream: ReliableSendStream,
    pub(in crate::runtime) last_send_ack: AuthoritativeStreamAckSnapshot,
    pub(in crate::runtime) prepared: PreparedResponseSource,
}

pub(in crate::runtime) struct PreparedResponseSource {
    pub(super) refusal: Option<ResponseRefusal>,
    #[cfg(test)]
    pub(super) refusal_constructions: usize,
    #[cfg(test)]
    pub(super) refusal_hits: usize,
    pub(in crate::runtime) response_lane: TrafficClass,
    pub(in crate::runtime) data_quantum_bytes: usize,
    pub(in crate::runtime) claims_active: bool,
    /// Whether the relay actor's latest retained-frontier check is held by live
    /// carrier custody; when set, draining buffered bulk source to zero wakes
    /// `actor_urgent` immediately so RFC 15.2.4 abstention runs without delay.
    pub(in crate::runtime) custody_hold_active: bool,
    pub(in crate::runtime) published_membership: Option<u64>,
    pub(in crate::runtime) registrations: SmallVec<[Arc<PreparedOriginalRegistration>; 4]>,
    pub(in crate::runtime) work_changed: VersionedNotify,
    pub(in crate::runtime) actor_changed: VersionedNotify,
    pub(in crate::runtime) actor_urgent: VersionedNotify,
    pub(in crate::runtime) pending_error: Option<RuntimeError>,
    pub(in crate::runtime) first_claimed_at: Option<Instant>,
    pub(in crate::runtime) last_claimed_at: Option<Instant>,
    pub(super) last_original_winner: Option<ResponseAcquisitionOutputId>,
    pub(super) recovery_watcher: Option<ResponseAcquisitionOutputId>,
    /// Every registration this source issues enrolls here, so a writer can
    /// re-offer a sole notice to its siblings without this Product's lock.
    pub(in crate::runtime) peers: Arc<PreparedOriginalPeers>,
}

impl PreparedResponseSource {
    pub(in crate::runtime) fn new(response_lane: TrafficClass, data_quantum_bytes: usize) -> Self {
        Self {
            refusal: None,
            #[cfg(test)]
            refusal_constructions: 0,
            #[cfg(test)]
            refusal_hits: 0,
            response_lane,
            data_quantum_bytes,
            claims_active: true,
            custody_hold_active: false,
            published_membership: None,
            registrations: SmallVec::new(),
            work_changed: VersionedNotify::new(),
            actor_changed: VersionedNotify::new(),
            actor_urgent: VersionedNotify::new(),
            pending_error: None,
            first_claimed_at: None,
            last_claimed_at: None,
            last_original_winner: None,
            recovery_watcher: None,
            peers: Arc::default(),
        }
    }

    /// The output this Product currently records as its recovery watcher.
    #[cfg(all(test, any(target_os = "linux", target_os = "android")))]
    pub(in crate::runtime) fn recovery_watcher_for_test(
        &self,
    ) -> Option<ResponseAcquisitionOutputId> {
        self.recovery_watcher
    }
}

pub(in crate::runtime) fn publish_prepared_response_work(
    state: &mut ResponseProductState,
    owner: &SharedResponseProduct,
    lane: TrafficClass,
    quantum: usize,
    changed: bool,
) {
    let lane = state
        .sender
        .queue
        .front()
        .filter(|(_, work)| matches!(work.kind, ReliableRelayQueuedWorkKind::Data(_)))
        .map_or(lane, |(_, work)| {
            response_data_dispatch_lane(work.data_lane, lane)
        });
    let lane_changed = state.prepared.response_lane != lane;
    let policy_changed = lane_changed || state.prepared.data_quantum_bytes != quantum;
    state.prepared.response_lane = lane;
    state.prepared.data_quantum_bytes = quantum;
    if !state.prepared.claims_active {
        state.prepared.published_membership = None;
        state.prepared.last_original_winner = None;
        state.prepared.recovery_watcher = None;
        state.prepared.registrations.clear();
        state.prepared.work_changed.notify_waiters();
        state.prepared.actor_changed.notify_waiters();
        state.prepared.actor_urgent.notify_waiters();
        return;
    }
    let binding = owner.binding();
    let stream_open = binding.is_response_stream_open();
    let membership_gen = binding.output_membership_generation();
    let mut membership_changed = false;
    if !stream_open {
        state.prepared.published_membership = None;
        state.prepared.last_original_winner = None;
        state.prepared.recovery_watcher = None;
        if !state.prepared.registrations.is_empty() {
            state.prepared.registrations.clear();
            membership_changed = true;
        }
    } else if lane_changed || state.prepared.published_membership != Some(membership_gen) {
        let (outputs, synced_generation) = binding.prepared_outputs_with_generation();
        state.prepared.published_membership = synced_generation;
        state.prepared.last_original_winner = None;
        state.prepared.recovery_watcher = None;
        let old_len = state.prepared.registrations.len();
        state.prepared.registrations.retain(|registration| {
            registration.lane() == lane
                && outputs
                    .iter()
                    .any(|output| registration.response_instance() == Some(output.identity))
        });
        membership_changed = old_len != state.prepared.registrations.len();
        for output in outputs.iter() {
            if state
                .prepared
                .registrations
                .iter()
                .any(|registration| registration.response_instance() == Some(output.identity))
            {
                continue;
            }
            state
                .prepared
                .registrations
                .push(PreparedOriginalRegistration::new_response(
                    owner.downgrade(),
                    state.sender.stream_id(),
                    output.identity,
                    output.commands.clone(),
                    lane,
                    &state.prepared.peers,
                ));
            membership_changed = true;
        }
    }
    if membership_changed || policy_changed {
        for registration in &state.prepared.registrations {
            registration.clear_ecf_suppression();
        }
    }
    if changed || policy_changed || membership_changed {
        let data_bytes = state.sender.data_bytes();
        // For a single-quantum steady-state Throughput write with no ACK gap
        // or credit exhaustion, wake only ONE ready unloaded TCP writer
        // (preferring the last winner) without broadcast-waking all N-1 parked
        // writers via `work_changed`. Latency-sensitive streams always wake
        // all ready outputs immediately so they can never strand behind a busy
        // carrier. The targeted writer's notice answers for the source: it
        // claims, or re-offers to every sibling without this Product's lock.
        let targeted = if lane == TrafficClass::Throughput
            && !policy_changed
            && !membership_changed
            && data_bytes > 0
            && data_bytes <= state.prepared.data_quantum_bytes
            && state.prepared.registrations.len() > 1
            && state.last_send_ack.gaps().is_empty()
            && state.send_stream.next_offset() < state.send_stream.peer_max_offset()
        {
            state.prepared.last_original_winner.and_then(|winner| {
                let regs = &state.prepared.registrations;
                let winner_pos = regs
                    .iter()
                    .position(|reg| reg.response_instance() == Some(winner));
                winner_pos
                    .and_then(|pos| {
                        let reg = &regs[pos];
                        (reg.is_writer_ready()
                            && reg.is_tcp_writer_unloaded()
                            && !reg.is_ecf_suppressed())
                        .then_some(reg)
                    })
                    .or_else(|| {
                        let start = winner_pos.map_or(0, |pos| pos + 1);
                        let len = regs.len();
                        (0..len).find_map(|offset| {
                            let reg = &regs[(start + offset) % len];
                            (reg.is_writer_ready()
                                && reg.is_tcp_writer_unloaded()
                                && !reg.is_ecf_suppressed())
                            .then_some(reg)
                        })
                    })
            })
        } else {
            None
        };
        if let Some(registration) = targeted {
            registration.notify_sole();
        } else if lane == TrafficClass::Throughput
            && !policy_changed
            && !membership_changed
            && data_bytes == 0
            && state.send_stream.reinjection_bytes() > 0
            && state.prepared.registrations.len() > 1
            && state.last_send_ack.gaps().is_empty()
            && state.send_stream.next_offset() < state.send_stream.peer_max_offset()
        {
            // Quiet steady-state ACK/MAX_DATA update with no fresh data and no
            // ACK gap: wake only the active recovery watcher (or a single ready
            // candidate) instead of waking all N idle writers. If a real
            // recovery candidate targets a different path, its discovery path
            // immediately notifies that winner directly. That one notice
            // answers alone for the update, so it is a sole notice: its claim
            // takes the recovery watch, or the siblings are told.
            state.prepared.work_changed.notify_waiters();
            let single = state
                .prepared
                .recovery_watcher
                .and_then(|watcher| {
                    state.prepared.registrations.iter().find(|reg| {
                        reg.response_instance() == Some(watcher) && reg.is_writer_ready()
                    })
                })
                .or_else(|| {
                    state.prepared.last_original_winner.and_then(|winner| {
                        state.prepared.registrations.iter().find(|reg| {
                            reg.response_instance() == Some(winner)
                                && reg.is_writer_ready()
                                && !reg.is_ecf_suppressed()
                        })
                    })
                })
                .or_else(|| {
                    state
                        .prepared
                        .registrations
                        .iter()
                        .find(|reg| reg.is_writer_ready() && !reg.is_ecf_suppressed())
                })
                .or_else(|| {
                    state
                        .prepared
                        .registrations
                        .iter()
                        .find(|reg| reg.is_writer_ready())
                })
                .cloned();
            if let Some(registration) = single {
                registration.notify_sole();
            } else {
                for registration in &state.prepared.registrations {
                    registration.notify();
                }
            }
        } else {
            state.prepared.work_changed.notify_waiters();
            // A newly attached writer must also discover retained recovery work
            // when the source has gone quiet. Notifications remain coalesced.
            let steady_bulk_backlog = lane == TrafficClass::Throughput
                && !policy_changed
                && !membership_changed
                && data_bytes > 0
                && state.last_send_ack.gaps().is_empty()
                && state.send_stream.next_offset() < state.send_stream.peer_max_offset();
            if data_bytes > 0 || state.send_stream.reinjection_bytes() > 0 {
                for registration in &state.prepared.registrations {
                    if !steady_bulk_backlog
                        || registration.should_notify_for_steady_backlog(data_bytes as u64)
                    {
                        registration.notify();
                    }
                }
            }
        }
    }
}

fn current(
    state: &ResponseProductState,
    identity: ResponseAcquisitionOutputId,
    registration: &PreparedOriginalRegistration,
) -> bool {
    state.prepared.claims_active
        && registration.response_instance() == Some(identity)
        && registration.lane() == state.prepared.response_lane
        && state
            .prepared
            .registrations
            .iter()
            .any(|current| std::ptr::eq(current.as_ref(), registration))
}

fn frontier(state: &ResponseProductState) -> ReliableDataAckFrontierState {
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

fn arm_versioned_notify(notify: &VersionedNotify) -> PreparedOriginalWait {
    arm_owned_notified(notify.notified_owned())
}

struct ResponseOutputWakeSnapshot {
    identity: ResponseAcquisitionOutputId,
    boundary_gen: Option<u64>,
    tcp_peer_service_ver: Option<u64>,
    native_stamp: Option<CarrierRateAuthorityStamp>,
}

struct ResponseWorkChangeSnapshot {
    work_changed: VersionedNotify,
    work_gen0: u64,
    updates_gen0: u64,
    membership0: u64,
    evidence0: u64,
    recovery_rev0: Option<std::num::NonZeroU64>,
    outputs: SmallVec<[ResponseOutputWakeSnapshot; 16]>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum TcpServiceWakeScope {
    All,
    Pair(ResponseAcquisitionOutputId, ResponseAcquisitionOutputId),
    None,
}

impl ResponseWorkChangeSnapshot {
    fn capture(
        state: &ResponseProductState,
        binding: &ResponseStreamBinding,
        identity: ResponseAcquisitionOutputId,
        outputs: &[ResponsePreparedOutput],
        updates_gen0: u64,
    ) -> Self {
        let mut snapped = SmallVec::with_capacity(outputs.len());
        for output in outputs {
            snapped.push(ResponseOutputWakeSnapshot {
                identity: output.identity,
                boundary_gen: (output.identity != identity)
                    .then(|| output.commands.writer_boundary().generation()),
                tcp_peer_service_ver: (output.identity.key.underlay == UnderlayProtocol::Tcp)
                    .then(|| output.commands.tcp_peer_service_version()),
                native_stamp: output
                    .commands
                    .native_rate_authority()
                    .map(|authority| authority.accepted_change_stamp()),
            });
        }
        Self {
            work_changed: state.prepared.work_changed.clone(),
            work_gen0: state.prepared.work_changed.generation(),
            updates_gen0,
            membership0: binding.output_membership_generation(),
            evidence0: binding.evidence_generation(),
            recovery_rev0: None,
            outputs: snapped,
        }
    }

    fn arm_or_ready(
        self,
        binding: &Arc<ResponseStreamBinding>,
        outputs: &[ResponsePreparedOutput],
        identity: ResponseAcquisitionOutputId,
        boundary_scope: BoundaryWakeScope<ResponseAcquisitionOutputId>,
        tcp_service_scope: TcpServiceWakeScope,
    ) -> PreparedOriginalWait {
        if self.work_changed.generation() != self.work_gen0 {
            return Box::pin(std::future::ready(()));
        }
        let structural_only_updates = tcp_service_scope == TcpServiceWakeScope::None;
        if structural_only_updates {
            if binding.output_membership_generation() != self.membership0
                || binding.evidence_generation() != self.evidence0
                || binding.response_recovery_revision() != self.recovery_rev0
            {
                return Box::pin(std::future::ready(()));
            }
        } else if binding.update_generation() != self.updates_gen0 {
            return Box::pin(std::future::ready(()));
        }
        let mut updates = binding.subscribe_updates();
        let work_wait = arm_owned_notified(self.work_changed.notified_owned());
        let updates_gen_after = *updates.borrow();
        if self.work_changed.generation() != self.work_gen0 {
            return Box::pin(std::future::ready(()));
        }
        if structural_only_updates {
            if binding.output_membership_generation() != self.membership0
                || binding.evidence_generation() != self.evidence0
                || binding.response_recovery_revision() != self.recovery_rev0
            {
                return Box::pin(std::future::ready(()));
            }
        } else if updates_gen_after != self.updates_gen0 {
            return Box::pin(std::future::ready(()));
        }
        let mut boundary_waits: SmallVec<[Pin<Box<tokio::sync::futures::OwnedNotified>>; 4]> =
            SmallVec::new();
        match boundary_scope {
            BoundaryWakeScope::None => {}
            BoundaryWakeScope::Competitor(winner) => {
                if let Some((output, snapped)) = outputs
                    .iter()
                    .zip(self.outputs.iter())
                    .find(|(output, _)| output.identity == winner)
                    && let Some(gen0) = snapped.boundary_gen
                {
                    let boundary = output.commands.writer_boundary();
                    let current_gen = boundary.generation();
                    if current_gen & 1 == 0 {
                        return Box::pin(std::future::ready(()));
                    }
                    let wait = arm_owned_notified(boundary.occupied_notify().notified_owned());
                    if boundary.generation() != current_gen
                        || (gen0 & 1 != 0 && current_gen != gen0)
                    {
                        return Box::pin(std::future::ready(()));
                    }
                    boundary_waits.push(wait);
                }
            }
            BoundaryWakeScope::AnyReady => {
                for (output, snapped) in outputs.iter().zip(self.outputs.iter()) {
                    debug_assert_eq!(output.identity, snapped.identity);
                    if let Some(gen0) = snapped.boundary_gen
                        && gen0 & 1 != 0
                    {
                        let boundary = output.commands.writer_boundary();
                        let wait = arm_owned_notified(boundary.occupied_notify().notified_owned());
                        if boundary.generation() != gen0 {
                            return Box::pin(std::future::ready(()));
                        }
                        boundary_waits.push(wait);
                    }
                }
            }
        }
        let mut native_watches = SmallVec::new();
        for (output, snapped) in outputs.iter().zip(self.outputs.iter()) {
            debug_assert_eq!(output.identity, snapped.identity);
            let watch_tcp = match tcp_service_scope {
                TcpServiceWakeScope::All => true,
                TcpServiceWakeScope::Pair(a, b) => output.identity == a || output.identity == b,
                TcpServiceWakeScope::None => false,
            };
            if watch_tcp && let Some(ver0) = snapped.tcp_peer_service_ver {
                let wait =
                    arm_owned_notified(output.commands.tcp_peer_service_notify().notified_owned());
                if output.commands.tcp_peer_service_version() != ver0 {
                    return Box::pin(std::future::ready(()));
                }
                boundary_waits.push(wait);
            }
            if let (Some(authority), Some(stamp0)) = (
                output.commands.native_rate_authority(),
                snapped.native_stamp,
            ) {
                let cursor = authority.accepted_change_cursor();
                if *cursor.borrow() != stamp0 {
                    return Box::pin(std::future::ready(()));
                }
                native_watches.push(cursor);
            }
        }
        let _ = identity;
        if structural_only_updates {
            let weak_binding = Arc::downgrade(binding);
            let membership0 = self.membership0;
            let evidence0 = self.evidence0;
            let recovery_rev0 = self.recovery_rev0;
            return Box::pin(async move {
                let structural = async move {
                    while updates.changed().await.is_ok() {
                        let Some(binding) = weak_binding.upgrade() else {
                            return;
                        };
                        if binding.output_membership_generation() != membership0
                            || binding.evidence_generation() != evidence0
                            || binding.response_recovery_revision() != recovery_rev0
                        {
                            return;
                        }
                    }
                };
                tokio::select! {
                    () = work_wait => {}
                    () = structural => {}
                    () = await_any_notified(boundary_waits) => {}
                    () = await_any_watch(native_watches) => {}
                }
            });
        }
        Box::pin(async move {
            tokio::select! {
                () = work_wait => {}
                _ = updates.changed() => {}
                () = await_any_notified(boundary_waits) => {}
                () = await_any_watch(native_watches) => {}
            }
        })
    }

    /// Wait mode for an ECF-suppressed bulk writer: sleeps without waking on
    /// fast-path commits (`work_changed`), writer-boundary flips, TCP peer
    /// service ACKs, or QUIC `accepted_change_cursor` ticks. Wakes only on
    /// structural stream-open, membership, or evidence changes (plus the
    /// caller's crossing/recovery deadline, own terminal wait, or registration
    /// notice on stream close/error/gap/credit/backlog threshold).
    fn arm_ecf_suppressed(self, binding: &Arc<ResponseStreamBinding>) -> PreparedOriginalWait {
        if !binding.is_response_stream_open()
            || binding.output_membership_generation() != self.membership0
            || binding.evidence_generation() != self.evidence0
        {
            return Box::pin(std::future::ready(()));
        }
        let mut updates = binding.subscribe_updates();
        if !binding.is_response_stream_open()
            || binding.output_membership_generation() != self.membership0
            || binding.evidence_generation() != self.evidence0
        {
            return Box::pin(std::future::ready(()));
        }
        let weak_binding = Arc::downgrade(binding);
        let membership0 = self.membership0;
        let evidence0 = self.evidence0;
        Box::pin(async move {
            while updates.changed().await.is_ok() {
                let Some(binding) = weak_binding.upgrade() else {
                    return;
                };
                if !binding.is_response_stream_open()
                    || binding.output_membership_generation() != membership0
                    || binding.evidence_generation() != evidence0
                {
                    return;
                }
            }
        })
    }
}

#[allow(
    clippy::large_enum_variant,
    reason = "kept inline on the stack to avoid heap boxing when falling back to a lazy wake"
)]
enum LazyResponseWake {
    Scoped(PreparedOriginalWait),
    Lazy(ResponseWorkChangeSnapshot),
    Unarmed { updates_gen0: u64 },
}

impl LazyResponseWake {
    fn ensure_captured(
        &mut self,
        state: &ResponseProductState,
        binding: &ResponseStreamBinding,
        identity: ResponseAcquisitionOutputId,
        outputs: &[ResponsePreparedOutput],
    ) {
        if let Self::Unarmed { updates_gen0 } = *self {
            *self = Self::Lazy(ResponseWorkChangeSnapshot::capture(
                state,
                binding,
                identity,
                outputs,
                updates_gen0,
            ));
        }
    }

    fn refresh_observed_recovery_revision(&mut self, revision: Option<std::num::NonZeroU64>) {
        if let Self::Lazy(snapshot) = self {
            snapshot.recovery_rev0 = revision;
        }
    }

    #[allow(clippy::too_many_arguments)]
    fn into_wait(
        self,
        binding: &Arc<ResponseStreamBinding>,
        outputs: &[ResponsePreparedOutput],
        identity: ResponseAcquisitionOutputId,
        commitments: &PreparedNativeCommitmentInputs<ResponseAcquisitionOutputId>,
        mut extra_waits: Vec<PreparedOriginalWait>,
        deadline: Option<Instant>,
        boundary_scope: BoundaryWakeScope<ResponseAcquisitionOutputId>,
        tcp_service_scope: TcpServiceWakeScope,
    ) -> PreparedOriginalWait {
        let base = match self {
            Self::Scoped(wait) => wait,
            Self::Lazy(snapshot) => snapshot.arm_or_ready(
                binding,
                outputs,
                identity,
                boundary_scope,
                tcp_service_scope,
            ),
            Self::Unarmed { .. } => {
                debug_assert!(false, "unarmed response wake must be captured before drop");
                Box::pin(std::future::ready(()))
            }
        };
        if let Some(terminal) = commitments.selected_terminal_wait(identity) {
            extra_waits.push(terminal);
        }
        let base = prepared_wait_with_native_commitment(base, extra_waits);
        prepared_wait_with_recovery_deadline(base, deadline)
    }

    fn into_ecf_suppressed_wait(
        self,
        binding: &Arc<ResponseStreamBinding>,
        identity: ResponseAcquisitionOutputId,
        commitments: &PreparedNativeCommitmentInputs<ResponseAcquisitionOutputId>,
        deadline: Option<Instant>,
    ) -> PreparedOriginalWait {
        let base = match self {
            Self::Scoped(wait) => wait,
            Self::Lazy(snapshot) => snapshot.arm_ecf_suppressed(binding),
            Self::Unarmed { .. } => {
                debug_assert!(false, "unarmed response wake must be captured before drop");
                Box::pin(std::future::ready(()))
            }
        };
        let extra_waits = commitments
            .selected_terminal_wait(identity)
            .into_iter()
            .collect();
        let base = prepared_wait_with_native_commitment(base, extra_waits);
        prepared_wait_with_recovery_deadline(base, deadline)
    }
}

/// A different writer becoming Ready cannot invalidate accepted-copy
/// coverage or shorten an unreported TCP assignment's fallback. Subscribe
/// to the structural owners here. Keep the exact assignment clock, deadline
/// and invoking Native terminal separately.
fn arm_recovery_change(
    state: &ResponseProductState,
    binding: &Arc<ResponseStreamBinding>,
    revision: std::num::NonZeroU64,
    membership: u64,
    mut updates: tokio::sync::watch::Receiver<u64>,
) -> PreparedOriginalWait {
    let product = arm_versioned_notify(&state.prepared.work_changed);
    let binding = Arc::downgrade(binding);
    let structural = async move {
        while updates.changed().await.is_ok() {
            let Some(binding) = binding.upgrade() else {
                return;
            };
            if binding.output_membership_generation() != membership
                || binding.response_recovery_revision() != Some(revision)
            {
                return;
            }
        }
    };
    Box::pin(async move {
        tokio::select! {
            () = product => {},
            () = structural => {},
        }
    })
}

fn arm_assignment_clock(
    outputs: &[ResponsePreparedOutput],
    owner: crate::runtime::sender::ServerReinjectionOutputIdentity,
) -> Option<PreparedOriginalWait> {
    let output = outputs.iter().find(|output| {
        output.identity.key == owner.key && output.identity.incarnation == owner.incarnation
    })?;
    let terminal = output.commands.terminal_signal();
    if terminal.cause().is_some() {
        return None;
    }
    let timing = output.commands.peer_timing_change()?;
    Some(Box::pin(async move {
        tokio::select! {
            () = timing => {}
            _ = terminal.wait() => {}
        }
    }))
}

fn ready_outputs(
    outputs: &[ResponsePreparedOutput],
) -> SmallVec<[ResponseAcquisitionOutputId; 16]> {
    outputs
        .iter()
        .filter(|output| {
            output
                .commands
                .writer_boundary()
                .snapshot()
                .is_some_and(|ready| ready.instance() == output.identity.path_instance_id)
        })
        .map(|output| output.identity)
        .collect()
}

fn source_prefix(state: &ResponseProductState) -> Option<&Bytes> {
    let (_, work) = state.sender.queue.front()?;
    match &work.kind {
        ReliableRelayQueuedWorkKind::Data(payload) => Some(payload),
        _ => None,
    }
}

fn other_active_recovery_watcher(
    state: &ResponseProductState,
    identity: ResponseAcquisitionOutputId,
) -> bool {
    let Some(watcher) = state.prepared.recovery_watcher else {
        return false;
    };
    if watcher == identity {
        return false;
    }
    // A recorded watcher that gave the watch up (its writer suspended in
    // other work, refused, or parked under ECF suppression ignoring
    // `work_changed`) is not active: this claimant must retake it.
    state.prepared.registrations.iter().any(|reg| {
        reg.response_instance() == Some(watcher)
            && reg.holds_recovery_watch()
            && reg.is_deferred_waiting()
            && reg.is_writer_ready()
            && !reg.is_ecf_suppressed()
    })
}

/// After an Original commit, under the Product lock. Returns whether another
/// active watcher already answers for the stream this commit left quiet, so
/// the committer need not requeue. Without one, the committer's requeued
/// notice is the only party that will take the recovery watch, and the write
/// it sits behind may suspend: it is marked now (`take_recovery_watch`).
fn watch_after_original_commit(
    state: &ResponseProductState,
    identity: ResponseAcquisitionOutputId,
    lane: TrafficClass,
    registration: &PreparedOriginalRegistration,
) -> bool {
    let quiet = state.sender.data_bytes() == 0
        && state.last_send_ack.gaps().is_empty()
        && state.send_stream.next_offset() < state.send_stream.peer_max_offset()
        && lane == TrafficClass::Throughput;
    if !quiet {
        return false;
    }
    if other_active_recovery_watcher(state, identity) {
        return true;
    }
    registration.take_recovery_watch(&state.prepared.registrations, true);
    false
}

fn source_error(state: &mut ResponseProductState, error: RuntimeError) {
    state.prepared.pending_error = Some(error);
    state.prepared.claims_active = false;
    state.prepared.recovery_watcher = None;
    state.prepared.work_changed.notify_waiters();
    for registration in &state.prepared.registrations {
        registration.notify();
    }
    state.prepared.actor_changed.notify_waiters();
    state.prepared.actor_urgent.notify_waiters();
}

fn notify_after_original_commit(
    state: &mut ResponseProductState,
    committer: ResponseAcquisitionOutputId,
    had_no_uncovered_before: bool,
) {
    state.prepared.actor_changed.notify_waiters();
    let data_bytes = state.sender.data_bytes();
    if data_bytes == 0 {
        if state.prepared.custody_hold_active {
            state.prepared.actor_urgent.notify_waiters();
        }
        // Nothing is queued any more for a sole notice to answer for.
        for registration in &state.prepared.registrations {
            registration.discharge_sole_notice();
        }
    }
    let credit_exhausted = state.send_stream.next_offset() == state.send_stream.peer_max_offset();
    if credit_exhausted {
        for registration in &state.prepared.registrations {
            if registration.is_ecf_suppressed() {
                registration.notify();
            }
        }
    }
    if data_bytes > 0 || credit_exhausted {
        state.prepared.work_changed.notify_waiters();
    } else if state.prepared.response_lane == TrafficClass::Latency {
        // Immediate Latency early-completion copy needs at most one distinct
        // ready peer on quiet pure-TCP topologies; under mixed/loaded carriers,
        // broadcast to all ready peers so copy placement never stalls behind a
        // busy carrier.
        let all_idle_tcp = state.prepared.registrations.len() > 2
            && state
                .prepared
                .registrations
                .iter()
                .all(|reg| reg.is_idle_tcp_writer());
        let targeted_copy = if all_idle_tcp {
            state
                .prepared
                .registrations
                .iter()
                .find(|reg| reg.response_instance() != Some(committer) && reg.is_writer_ready())
        } else {
            None
        };
        if let Some(peer) = targeted_copy {
            peer.notify();
        } else {
            state.prepared.work_changed.notify_waiters();
            for reg in &state.prepared.registrations {
                if reg.response_instance() != Some(committer) {
                    reg.notify();
                }
            }
        }
    } else if had_no_uncovered_before {
        state.prepared.work_changed.notify_waiters();
    }
}

pub(in crate::runtime) enum ResponsePreparedCommitError {
    Blocked,
    Source(RuntimeError),
}

/// Borrowed source transaction, never a second queue or owner. Qualification
/// refusal rolls back only the just-committed mux range before source removal.
pub(in crate::runtime) struct ResponsePreparedSourceCommit<'a> {
    pub(in crate::runtime) send_stream: &'a mut ReliableSendStream,
    pub(in crate::runtime) queue: &'a mut ReliableRelaySenderQueue,
}

impl ResponsePreparedSourceCommit<'_> {
    pub(in crate::runtime) fn finish(&mut self, bytes: usize) {
        self.queue
            .commit_front_data_prefix(bytes)
            .expect("validated prepared response source prefix");
    }
    pub(in crate::runtime) fn matches(&self, frame: &Frame) -> bool {
        let Frame::StreamData {
            offset, payload, ..
        } = frame
        else {
            return false;
        };
        let Some((_, work)) = self.queue.front() else {
            return false;
        };
        matches!(&work.kind, ReliableRelayQueuedWorkKind::Data(source)
            if *offset == self.send_stream.next_offset() && !payload.is_empty()
                && payload.len() <= source.len() && payload.as_ptr() == source.as_ptr())
    }
}

pub(in crate::runtime) fn claim_prepared_response_data(
    owner: &SharedResponseProduct,
    identity: ResponseAcquisitionOutputId,
    ready: &ReliableWriterReadyGuard,
    registration: &PreparedOriginalRegistration,
) -> PreparedOriginalClaim {
    claim_prepared_response_data_inner(owner, identity, ready, registration, true)
}

fn claim_prepared_response_data_inner(
    owner: &SharedResponseProduct,
    identity: ResponseAcquisitionOutputId,
    ready: &ReliableWriterReadyGuard,
    registration: &PreparedOriginalRegistration,
    reuse_refusal: bool,
) -> PreparedOriginalClaim {
    if ready.receipt().instance() != identity.path_instance_id {
        return PreparedOriginalClaim::Empty;
    }
    let mut state = match owner.arm_claim().try_lock() {
        Ok(state) => state,
        Err(wait) => return PreparedOriginalClaim::Busy(wait),
    };
    if !current(&state, identity, registration) {
        return PreparedOriginalClaim::Empty;
    }
    // Look up and, if needed, construct inside the initial Product claim.
    // Early misses continue below with this same guard. No publisher, extra
    // unlock notification, evaluator lease or actor turn is introduced.
    let refusal = (reuse_refusal && ready.receipt().is_current())
        .then(|| state.reusable_response_refusal(owner.binding(), Instant::now()))
        .flatten();
    // Snapshot update generation before observing membership; a replacement
    // between capture and resolution must remain a pending wake if rejected.
    let updates_gen0 = owner.binding().update_generation();
    let membership = refusal.map(|_| owner.binding().output_membership_generation());
    let outputs = owner.binding().prepared_outputs();
    let scoped = refusal.zip(membership).and_then(|(proof, membership)| {
        let clock = match proof.timing_owner() {
            Some(owner) => Some(arm_assignment_clock(&outputs, owner)?),
            None => None,
        };
        Some((proof.recovery_revision(), membership, clock))
    });
    let Some(output) = outputs
        .iter()
        .find(|output| output.identity == identity)
        .cloned()
    else {
        return PreparedOriginalClaim::Empty;
    };
    let lane = state.prepared.response_lane;
    let quantum = state.prepared.data_quantum_bytes;
    let credit = owner
        .binding()
        .mux_limits()
        .max_repair_bytes
        .saturating_sub(state.send_stream.reinjection_bytes());
    let source = source_prefix(&state).and_then(|source| {
        owner
            .binding()
            .response_startup_fresh_data_limit(
                state.send_stream.next_offset(),
                source.len().min(quantum).min(credit),
            )
            .filter(|bytes| *bytes > 0)
            .map(|proposed| source.slice(..proposed))
    });
    let offset = state.send_stream.next_offset();
    // For pure-TCP streams with no Native commitments or rate authorities,
    // keep the Product lock continuously and defer ResponseWorkChangeSnapshot
    // capture until an actual Blocked exit (covering both fresh data and quiet
    // recovery checks).
    let all_tcp_no_native = refusal.is_none()
        && outputs.iter().all(|o| {
            o.commands.native_rate_authority().is_none() && !o.commands.has_native_commitment()
        });
    let mut wake = if all_tcp_no_native {
        LazyResponseWake::Unarmed { updates_gen0 }
    } else {
        match scoped {
            Some((revision, membership, clock)) => {
                let updates = owner.binding().subscribe_updates();
                let structural = if *updates.borrow() != updates_gen0 {
                    Box::pin(std::future::ready(())) as PreparedOriginalWait
                } else {
                    arm_recovery_change(&state, owner.binding(), revision, membership, updates)
                };
                let wait = match clock {
                    None => structural,
                    Some(clock) => Box::pin(async move {
                        let _ = futures::future::select(structural, clock).await;
                    }),
                };
                LazyResponseWake::Scoped(wait)
            }
            None => LazyResponseWake::Lazy(ResponseWorkChangeSnapshot::capture(
                &state,
                owner.binding(),
                identity,
                &outputs,
                updates_gen0,
            )),
        }
    };
    let mut commitment_waits = Vec::new();
    let (commitments, inputs, mut state) = if all_tcp_no_native {
        (
            PreparedNativeCommitmentInputs::empty(),
            Some(ResponsePreparedNativeInputs::empty(outputs.clone())),
            state,
        )
    } else {
        drop(state);
        let commitments = if refusal.is_some() {
            PreparedNativeCommitmentInputs::capture([(
                identity,
                output.commands.native_commitment(),
            )])
        } else {
            PreparedNativeCommitmentInputs::capture(
                outputs
                    .iter()
                    .map(|output| (output.identity, output.commands.native_commitment())),
            )
        };
        let inputs = refusal
            .is_none()
            .then(|| ResponsePreparedNativeInputs::resolve(outputs.clone()));
        let state = match owner.arm_claim().try_lock() {
            Ok(state) => state,
            Err(wait) => return PreparedOriginalClaim::Busy(wait),
        };
        if !current(&state, identity, registration) {
            return PreparedOriginalClaim::Empty;
        }
        (commitments, inputs, state)
    };
    if state.prepared.data_quantum_bytes != quantum || !ready.receipt().is_current() {
        // A handover can invalidate Ready during Native capture. Recheck
        // changes between the initial proof and arming even on this exit.
        let deadline = refusal.map(|proof| {
            let now = Instant::now();
            if proof.matches(&state, owner.binding(), now) {
                proof.wake()
            } else {
                now
            }
        });
        wake.ensure_captured(&state, owner.binding(), identity, &outputs);
        drop(state);
        return PreparedOriginalClaim::Blocked(wake.into_wait(
            owner.binding(),
            &outputs,
            identity,
            &commitments,
            Vec::new(),
            deadline,
            BoundaryWakeScope::AnyReady,
            TcpServiceWakeScope::All,
        ));
    }
    if let Err(error) = commitments.check_selected(identity) {
        return PreparedOriginalClaim::CarrierFailed(RuntimeError::from(error));
    }
    if let Some(proof) = refusal {
        // Revalidate the SAME local receipt. Another writer can replace the
        // Product slot during Native capture; neither adopt nor erase it here.
        if !output.commands.is_closed() && proof.matches(&state, owner.binding(), Instant::now()) {
            #[cfg(test)]
            {
                state.prepared.refusal_hits += 1;
            }
            if state.sender.data_bytes() == 0
                && state.last_send_ack.gaps().is_empty()
                && state.send_stream.next_offset() < state.send_stream.peer_max_offset()
                && state.prepared.last_original_winner.is_some()
            {
                if other_active_recovery_watcher(&state, identity) {
                    // Nothing is queued and an active watcher answers.
                    registration.discharge_sole_notice();
                    return PreparedOriginalClaim::Empty;
                }
                state.prepared.recovery_watcher = Some(identity);
                registration.take_recovery_watch(&state.prepared.registrations, true);
            }
            // The reuse was just validated against this recovery revision.
            // When the proof's assignment clock could not be armed, the wake
            // is still a lazy snapshot that has not observed the revision and
            // would report it as an immediate change: the claimant would
            // retry at once for as long as the proof matches. A sibling
            // reaches this exit after a watch hand-off, so observe the
            // revision here exactly as the scoped wait does.
            wake.refresh_observed_recovery_revision(Some(proof.recovery_revision()));
            return PreparedOriginalClaim::Blocked(wake.into_wait(
                owner.binding(),
                &outputs,
                identity,
                &commitments,
                Vec::new(),
                Some(proof.wake()),
                BoundaryWakeScope::None,
                TcpServiceWakeScope::None,
            ));
        }
        drop(state);
        let armed_wake = wake.into_wait(
            owner.binding(),
            &outputs,
            identity,
            &commitments,
            Vec::new(),
            None,
            BoundaryWakeScope::AnyReady,
            TcpServiceWakeScope::All,
        );
        // Genuine late mutation needs full released observation. Preserve the
        // already armed change event, and bypass proof reuse for this fallback.
        return match claim_prepared_response_data_inner(owner, identity, ready, registration, false)
        {
            PreparedOriginalClaim::Blocked(next) => {
                PreparedOriginalClaim::Blocked(Box::pin(async move {
                    let _ = futures::future::select(armed_wake, next).await;
                }))
            }
            other => other,
        };
    }
    let mut inputs = inputs.expect("canonical claim captured all Native inputs outside Product");
    let original_observation = if source.is_some() {
        let Some(observation) = owner
            .binding()
            .observe_prepared_original(&inputs, lane, offset)
        else {
            wake.ensure_captured(&state, owner.binding(), identity, &outputs);
            drop(state);
            return PreparedOriginalClaim::Blocked(wake.into_wait(
                owner.binding(),
                &outputs,
                identity,
                &commitments,
                Vec::new(),
                None,
                BoundaryWakeScope::AnyReady,
                TcpServiceWakeScope::All,
            ));
        };
        Some(observation)
    } else {
        None
    };
    let recovery_targets = if original_observation.is_none() {
        if state.sender.data_bytes() == 0 && state.send_stream.reinjection_bytes() == 0 {
            // Nothing queued and nothing retained: nothing to answer for.
            registration.discharge_idle_source();
            return PreparedOriginalClaim::Empty;
        }
        if owner.binding().matches_prepared_membership(&inputs)
            && let Some(fast_recovery) = state.sender.fast_unmature_tcp_recovery_check(
                owner.binding(),
                &state.send_stream,
                &state.last_send_ack,
                lane,
                Instant::now(),
            )
        {
            state.publish_response_refusal(fast_recovery.refusal);
            if state.prepared.last_original_winner.is_some() {
                // Source may still be queued behind this recovery (blocked
                // Original); a sole notice then keeps answering for it.
                let source_drained = state.sender.data_bytes() == 0;
                if other_active_recovery_watcher(&state, identity) {
                    if source_drained {
                        registration.discharge_sole_notice();
                    }
                    return PreparedOriginalClaim::Empty;
                }
                state.prepared.recovery_watcher = Some(identity);
                registration.take_recovery_watch(&state.prepared.registrations, source_drained);
            }
            wake.ensure_captured(&state, owner.binding(), identity, &outputs);
            wake.refresh_observed_recovery_revision(owner.binding().response_recovery_revision());
            drop(state);
            return PreparedOriginalClaim::Blocked(wake.into_wait(
                owner.binding(),
                &outputs,
                identity,
                &commitments,
                Vec::new(),
                fast_recovery.next_deadline,
                BoundaryWakeScope::None,
                TcpServiceWakeScope::None,
            ));
        }
        let Some(targets) = owner.binding().observe_prepared_recovery(&inputs, lane) else {
            wake.ensure_captured(&state, owner.binding(), identity, &outputs);
            drop(state);
            return PreparedOriginalClaim::Blocked(wake.into_wait(
                owner.binding(),
                &outputs,
                identity,
                &commitments,
                Vec::new(),
                None,
                BoundaryWakeScope::AnyReady,
                TcpServiceWakeScope::All,
            ));
        };
        Some(targets)
    } else {
        None
    };
    let targets = match (&original_observation, &recovery_targets) {
        (Some(observation), _) => observation.debt_projection.targets(),
        (_, Some(targets)) => targets.as_slice(),
        (None, None) => {
            wake.ensure_captured(&state, owner.binding(), identity, &outputs);
            drop(state);
            return PreparedOriginalClaim::Blocked(wake.into_wait(
                owner.binding(),
                &outputs,
                identity,
                &commitments,
                Vec::new(),
                None,
                BoundaryWakeScope::AnyReady,
                TcpServiceWakeScope::All,
            ));
        }
    };
    let current_ready = ready_outputs(&outputs);
    let recovery = state.sender.next_prepared_recovery(
        owner.binding(),
        &state.send_stream,
        &state.last_send_ack,
        lane,
        targets,
        &current_ready,
        Instant::now(),
    );
    // Canonical owns Product already. Publish the original typed receipt here,
    // before releasing this guard; a hint cannot downgrade matching metadata.
    state.publish_response_refusal(recovery.refusal);
    let recovery_deadline = recovery.next_deadline;
    if let Some(candidate) = recovery.candidate {
        let selected = ResponseAcquisitionOutputId {
            key: candidate.target.key,
            path_instance_id: candidate.target.path_instance_id,
            incarnation: candidate.target.incarnation,
        };
        if selected != identity {
            let winner_id = selected;
            let selected = state
                .prepared
                .registrations
                .iter()
                .find(|registration| registration.response_instance() == Some(winner_id))
                .cloned();
            wake.ensure_captured(&state, owner.binding(), identity, &outputs);
            drop(state);
            if let Some(selected) = selected {
                selected.notify();
            }
            return PreparedOriginalClaim::Blocked(wake.into_wait(
                owner.binding(),
                &outputs,
                identity,
                &commitments,
                Vec::new(),
                recovery_deadline,
                BoundaryWakeScope::Competitor(winner_id),
                TcpServiceWakeScope::Pair(identity, winner_id),
            ));
        }
        // TCP recovery has no Native rate authority fence: commit under this
        // single uninterrupted Product guard without unlocking/re-observing.
        if identity.key.underlay == UnderlayProtocol::Tcp
            && output.commands.native_rate_authority().is_none()
            && candidate.target.native_authority_stamp.is_none()
        {
            let ResponseProductState {
                sender,
                send_stream,
                ..
            } = &mut *state;
            return match sender.commit_prepared_recovery(
                owner.binding(),
                send_stream,
                &candidate,
                ready,
                None,
            ) {
                Ok(_) => {
                    state.prepared.actor_changed.notify_waiters();
                    state.prepared.actor_urgent.notify_waiters();
                    if state.sender.data_bytes() > 0
                        || state.send_stream.next_offset() == state.send_stream.peer_max_offset()
                    {
                        state.prepared.work_changed.notify_waiters();
                    }
                    PreparedOriginalClaim::RecoveryQueued
                }
                Err(RuntimeError::SenderServiceBlocked) => {
                    wake.ensure_captured(&state, owner.binding(), identity, &outputs);
                    drop(state);
                    PreparedOriginalClaim::Blocked(wake.into_wait(
                        owner.binding(),
                        &outputs,
                        identity,
                        &commitments,
                        Vec::new(),
                        recovery_deadline,
                        BoundaryWakeScope::None,
                        TcpServiceWakeScope::All,
                    ))
                }
                Err(error) => {
                    source_error(&mut state, error);
                    PreparedOriginalClaim::Empty
                }
            };
        }
        wake.ensure_captured(&state, owner.binding(), identity, &outputs);
        drop(state);
        let attempt = owner.arm_claim();
        let mut other_selected = None;
        let mut other_selected_id = None;
        let commit = |shape| {
            let mut state = match attempt.try_lock() {
                Ok(state) => state,
                Err(wait) => return Some(PreparedOriginalClaim::Busy(wait)),
            };
            if !current(&state, identity, registration) {
                return Some(PreparedOriginalClaim::Empty);
            }
            if !ready.receipt().is_current() {
                return None;
            }
            if let Err(error) = commitments.check_selected(identity) {
                return Some(PreparedOriginalClaim::CarrierFailed(RuntimeError::from(
                    error,
                )));
            }
            if let Some(shape) = shape {
                inputs.replace_fenced_target(identity, shape);
            }
            let observation = owner.binding().observe_prepared_recovery(&inputs, lane)?;
            let current = state
                .sender
                .next_prepared_recovery_cached(
                    owner.binding(),
                    &state.send_stream,
                    &state.last_send_ack,
                    lane,
                    &observation,
                    &ready_outputs(&outputs),
                    Instant::now(),
                )
                .candidate?;
            if current.target != candidate.target {
                let selected = ResponseAcquisitionOutputId {
                    key: current.target.key,
                    path_instance_id: current.target.path_instance_id,
                    incarnation: current.target.incarnation,
                };
                other_selected_id = Some(selected);
                other_selected = state
                    .prepared
                    .registrations
                    .iter()
                    .find(|registration| registration.response_instance() == Some(selected))
                    .cloned();
                return None;
            }
            // The fresh query re-proves authority. Its newly constructed
            // batch validity deadline is not the identity of that authority;
            // compare cause kind while retaining exact target/range checks.
            if !revalidated_recovery_frames_equal(&current.frame, &candidate.frame)
                || !candidate.authority.same_intent(&current.authority)
                || std::mem::discriminant(&current.cause)
                    != std::mem::discriminant(&candidate.cause)
            {
                return None;
            }
            let ResponseProductState {
                sender,
                send_stream,
                ..
            } = &mut *state;
            match sender.commit_prepared_recovery(
                owner.binding(),
                send_stream,
                &current,
                ready,
                shape,
            ) {
                Ok(_) => {
                    state.prepared.actor_changed.notify_waiters();
                    state.prepared.actor_urgent.notify_waiters();
                    if state.sender.data_bytes() > 0
                        || state.send_stream.next_offset() == state.send_stream.peer_max_offset()
                    {
                        state.prepared.work_changed.notify_waiters();
                    }
                    Some(PreparedOriginalClaim::RecoveryQueued)
                }
                Err(RuntimeError::SenderServiceBlocked) => None,
                Err(error) => {
                    source_error(&mut state, error);
                    Some(PreparedOriginalClaim::Empty)
                }
            }
        };
        let result = match (
            output.commands.native_rate_authority(),
            candidate.target.native_authority_stamp,
        ) {
            (Some(authority), Some(stamp)) => authority
                .commit_with_current_scheduling_shape(stamp, |shape| commit(Some(shape)))
                .ok()
                .flatten(),
            (None, None) if identity.key.underlay == UnderlayProtocol::Tcp => commit(None),
            _ => None,
        };
        if let Some(selected) = other_selected {
            selected.notify();
        }
        return result.unwrap_or_else(|| {
            PreparedOriginalClaim::Blocked(
                wake.into_wait(
                    owner.binding(),
                    &outputs,
                    identity,
                    &commitments,
                    Vec::new(),
                    recovery_deadline,
                    other_selected_id
                        .map_or(BoundaryWakeScope::AnyReady, BoundaryWakeScope::Competitor),
                    TcpServiceWakeScope::All,
                ),
            )
        });
    }
    let Some(source) = source else {
        return if state.sender.data_bytes() == 0 && state.send_stream.reinjection_bytes() == 0 {
            registration.discharge_idle_source();
            PreparedOriginalClaim::Empty
        } else {
            let quiet_recovery = state.sender.data_bytes() == 0
                && state.last_send_ack.gaps().is_empty()
                && state.send_stream.next_offset() < state.send_stream.peer_max_offset();
            if quiet_recovery && state.prepared.last_original_winner.is_some() {
                if other_active_recovery_watcher(&state, identity) {
                    registration.discharge_sole_notice();
                    return PreparedOriginalClaim::Empty;
                }
                state.prepared.recovery_watcher = Some(identity);
                registration.take_recovery_watch(&state.prepared.registrations, true);
            }
            wake.ensure_captured(&state, owner.binding(), identity, &outputs);
            let tcp_service_scope = if quiet_recovery {
                // Canonical recovery above may have tightened a flight deadline
                // (bumping recovery_revision without an external event). Align
                // the structural filter to the revision just observed under Product.
                wake.refresh_observed_recovery_revision(
                    owner.binding().response_recovery_revision(),
                );
                TcpServiceWakeScope::None
            } else {
                TcpServiceWakeScope::All
            };
            drop(state);
            PreparedOriginalClaim::Blocked(wake.into_wait(
                owner.binding(),
                &outputs,
                identity,
                &commitments,
                Vec::new(),
                recovery_deadline,
                BoundaryWakeScope::None,
                tcp_service_scope,
            ))
        };
    };
    let Some(observation) = original_observation else {
        wake.ensure_captured(&state, owner.binding(), identity, &outputs);
        drop(state);
        return PreparedOriginalClaim::Blocked(wake.into_wait(
            owner.binding(),
            &outputs,
            identity,
            &commitments,
            Vec::new(),
            recovery_deadline,
            BoundaryWakeScope::AnyReady,
            TcpServiceWakeScope::All,
        ));
    };
    if state.send_stream.next_offset() != offset
        || !source_prefix(&state).is_some_and(|current| {
            current.as_ptr() == source.as_ptr() && current.len() >= source.len()
        })
    {
        wake.ensure_captured(&state, owner.binding(), identity, &outputs);
        drop(state);
        return PreparedOriginalClaim::Blocked(wake.into_wait(
            owner.binding(),
            &outputs,
            identity,
            &commitments,
            Vec::new(),
            recovery_deadline,
            BoundaryWakeScope::AnyReady,
            TcpServiceWakeScope::All,
        ));
    }
    let original_ready = commitments.original_ready(&current_ready, &mut commitment_waits);
    let mut ecf_suppression: Option<BulkEcfSuppression> = None;
    let Some(selection) = select_prepared_response_data_path(
        lane,
        source.len(),
        owner.binding().mux_limits(),
        &observation.debt_projection,
        state.send_stream.reinjection_bytes(),
        frontier(&state),
        &original_ready,
        ResponseEcfContext {
            staged_backlog_bytes: state.sender.data_bytes() as u64,
            now: Instant::now(),
        },
        identity,
        &mut ecf_suppression,
    ) else {
        if let Some(suppression) = ecf_suppression {
            let wake_deadline = Some(recovery_deadline.map_or(suppression.wake_deadline, |d| {
                d.min(suppression.wake_deadline)
            }));
            if state.prepared.recovery_watcher == Some(identity) {
                state.prepared.recovery_watcher = None;
            }
            registration.discharge_recovery_watch();
            registration.arm_ecf_suppression(suppression.unblock_backlog_bytes);
            wake.ensure_captured(&state, owner.binding(), identity, &outputs);
            drop(state);
            if suppression.refresh_idle_rtt {
                commitments.request_idle_rtt(identity);
            }
            return PreparedOriginalClaim::Blocked(wake.into_ecf_suppressed_wait(
                owner.binding(),
                identity,
                &commitments,
                wake_deadline,
            ));
        }
        wake.ensure_captured(&state, owner.binding(), identity, &outputs);
        drop(state);
        return PreparedOriginalClaim::Blocked(wake.into_wait(
            owner.binding(),
            &outputs,
            identity,
            &commitments,
            commitment_waits,
            recovery_deadline,
            BoundaryWakeScope::None,
            TcpServiceWakeScope::All,
        ));
    };
    let selected_identity = ResponseAcquisitionOutputId::from(&selection.target);
    if selected_identity != identity {
        let selected = state
            .prepared
            .registrations
            .iter()
            .find(|registration| registration.response_instance() == Some(selected_identity))
            .cloned();
        wake.ensure_captured(&state, owner.binding(), identity, &outputs);
        drop(state);
        // The selected writer inherits a sole notice's responsibility.
        registration.notify_selected(selected.as_ref());
        return PreparedOriginalClaim::Blocked(wake.into_wait(
            owner.binding(),
            &outputs,
            identity,
            &commitments,
            commitment_waits,
            recovery_deadline,
            BoundaryWakeScope::Competitor(selected_identity),
            TcpServiceWakeScope::Pair(identity, selected_identity),
        ));
    }
    let frame = match state
        .send_stream
        .prepare_data(source.slice(..selection.payload_bytes))
    {
        Ok(frame) => frame,
        Err(
            StreamError::FlowControlBlocked { .. }
            | StreamError::ReinjectionCacheFull { .. }
            | StreamError::TooManyReinjectionCacheChunks { .. },
        ) => {
            wake.ensure_captured(&state, owner.binding(), identity, &outputs);
            drop(state);
            return PreparedOriginalClaim::Blocked(wake.into_wait(
                owner.binding(),
                &outputs,
                identity,
                &commitments,
                Vec::new(),
                recovery_deadline,
                BoundaryWakeScope::None,
                TcpServiceWakeScope::All,
            ));
        }
        Err(error) => {
            source_error(&mut state, RuntimeError::Stream(error));
            return PreparedOriginalClaim::Empty;
        }
    };
    let target = ResponseDispatchTarget::from(&selection.target);
    // TCP original claims have no Native rate authority fence: commit under
    // this single uninterrupted Product guard without unlocking or re-running
    // observation, recovery, and selection a second time.
    if identity.key.underlay == UnderlayProtocol::Tcp
        && output.commands.native_rate_authority().is_none()
        && target.native_authority_stamp.is_none()
    {
        let had_no_uncovered_before = state.send_stream.reinjection_bytes() == 0
            || matches!(
                state.prepared.refusal,
                Some(ResponseRefusal::Proven(proof)) if proof.timing_owner().is_none()
            );
        let ResponseProductState {
            sender,
            send_stream,
            ..
        } = &mut *state;
        return match owner
            .binding()
            .commit_prepared_original_for_dispatch_target(
                &target,
                &frame,
                lane,
                observation.model_generation,
                selection.position,
                None,
                ready,
                &mut ResponsePreparedSourceCommit {
                    send_stream,
                    queue: &mut sender.queue,
                },
            ) {
            Ok(()) => {
                let claimed_at = Instant::now();
                state.prepared.first_claimed_at.get_or_insert(claimed_at);
                state.prepared.last_claimed_at = Some(claimed_at);
                state.prepared.last_original_winner = Some(identity);
                notify_after_original_commit(&mut state, identity, had_no_uncovered_before);
                let data_bytes = state.sender.data_bytes();
                let requeue_needed =
                    !watch_after_original_commit(&state, identity, lane, registration);
                #[cfg(feature = "lab-diagnostics")]
                if let Frame::StreamData {
                    offset, payload, ..
                } = &frame
                {
                    crate::lab_diagnostics::lab_server_response_stream_data(
                        state.sender.session_id.0,
                        state.sender.stream_id.0,
                        *offset,
                        payload.len(),
                    );
                }
                PreparedOriginalClaim::Claimed {
                    frame,
                    source_backlogged: data_bytes > 0 && !selection.guard1_capped,
                    requeue_needed,
                }
            }
            Err(ResponsePreparedCommitError::Blocked) => {
                wake.ensure_captured(&state, owner.binding(), identity, &outputs);
                drop(state);
                PreparedOriginalClaim::Blocked(wake.into_wait(
                    owner.binding(),
                    &outputs,
                    identity,
                    &commitments,
                    commitment_waits,
                    recovery_deadline,
                    BoundaryWakeScope::AnyReady,
                    TcpServiceWakeScope::All,
                ))
            }
            Err(ResponsePreparedCommitError::Source(error)) => {
                source_error(&mut state, error);
                PreparedOriginalClaim::Empty
            }
        };
    }
    wake.ensure_captured(&state, owner.binding(), identity, &outputs);
    drop(state);
    let attempt = owner.arm_claim();
    let mut selected_elsewhere = None;
    let mut selected_elsewhere_id = None;
    let mut commit_recovery_deadline = recovery_deadline;
    let mut commit_ecf_suppression: Option<BulkEcfSuppression> = None;
    let commit = |shape| {
        let mut state = match attempt.try_lock() {
            Ok(state) => state,
            Err(wait) => return Some(PreparedOriginalClaim::Busy(wait)),
        };
        if !current(&state, identity, registration) {
            return Some(PreparedOriginalClaim::Empty);
        }
        if state.prepared.data_quantum_bytes != quantum || !ready.receipt().is_current() {
            return None;
        }
        {
            let ResponseProductState {
                sender,
                send_stream,
                ..
            } = &mut *state;
            if !(ResponsePreparedSourceCommit {
                send_stream,
                queue: &mut sender.queue,
            })
            .matches(&frame)
            {
                return None;
            }
        }
        if let Err(error) = commitments.check_selected(identity) {
            return Some(PreparedOriginalClaim::CarrierFailed(RuntimeError::from(
                error,
            )));
        }
        if let Some(shape) = shape {
            inputs.replace_fenced_target(identity, shape);
        }
        let observation =
            owner
                .binding()
                .reobserve_prepared_original(&inputs, lane, offset, observation)?;
        let commit_ready = ready_outputs(&outputs);
        let recovery = state.sender.next_prepared_recovery_cached(
            owner.binding(),
            &state.send_stream,
            &state.last_send_ack,
            lane,
            observation.debt_projection.targets(),
            &commit_ready,
            Instant::now(),
        );
        commit_recovery_deadline = recovery.next_deadline;
        if let Some(candidate) = recovery.candidate {
            let selected = ResponseAcquisitionOutputId {
                key: candidate.target.key,
                path_instance_id: candidate.target.path_instance_id,
                incarnation: candidate.target.incarnation,
            };
            if selected != identity {
                selected_elsewhere_id = Some(selected);
                selected_elsewhere = state
                    .prepared
                    .registrations
                    .iter()
                    .find(|registration| registration.response_instance() == Some(selected))
                    .cloned();
                return None;
            }
            let ResponseProductState {
                sender,
                send_stream,
                ..
            } = &mut *state;
            return match sender.commit_prepared_recovery(
                owner.binding(),
                send_stream,
                &candidate,
                ready,
                shape,
            ) {
                Ok(_) => {
                    state.prepared.actor_changed.notify_waiters();
                    state.prepared.actor_urgent.notify_waiters();
                    if state.sender.data_bytes() > 0
                        || state.send_stream.next_offset() == state.send_stream.peer_max_offset()
                    {
                        state.prepared.work_changed.notify_waiters();
                    }
                    Some(PreparedOriginalClaim::RecoveryQueued)
                }
                Err(RuntimeError::SenderServiceBlocked) => None,
                Err(error) => {
                    source_error(&mut state, error);
                    Some(PreparedOriginalClaim::Empty)
                }
            };
        }
        let current_original_ready =
            commitments.original_ready(&commit_ready, &mut commitment_waits);
        let mut ecf_suppression: Option<BulkEcfSuppression> = None;
        let Some(current_plan) = select_prepared_response_data_path(
            lane,
            source.len(),
            owner.binding().mux_limits(),
            &observation.debt_projection,
            state.send_stream.reinjection_bytes(),
            frontier(&state),
            &current_original_ready,
            ResponseEcfContext {
                staged_backlog_bytes: state.sender.data_bytes() as u64,
                now: Instant::now(),
            },
            identity,
            &mut ecf_suppression,
        ) else {
            if let Some(suppression) = ecf_suppression {
                if state.prepared.recovery_watcher == Some(identity) {
                    state.prepared.recovery_watcher = None;
                }
                registration.discharge_recovery_watch();
                registration.arm_ecf_suppression(suppression.unblock_backlog_bytes);
                commit_ecf_suppression = Some(suppression);
            }
            return None;
        };
        let selected = ResponseAcquisitionOutputId::from(&current_plan.target);
        if selected != identity {
            selected_elsewhere_id = Some(selected);
            selected_elsewhere = state
                .prepared
                .registrations
                .iter()
                .find(|registration| registration.response_instance() == Some(selected))
                .cloned();
            return None;
        }
        if current_plan.payload_bytes != selection.payload_bytes {
            return None;
        }
        let had_no_uncovered_before = state.send_stream.reinjection_bytes() == 0
            || matches!(
                state.prepared.refusal,
                Some(ResponseRefusal::Proven(proof)) if proof.timing_owner().is_none()
            );
        let ResponseProductState {
            sender,
            send_stream,
            ..
        } = &mut *state;
        let result = owner
            .binding()
            .commit_prepared_original_for_dispatch_target(
                &ResponseDispatchTarget::from(&current_plan.target),
                &frame,
                lane,
                observation.model_generation,
                current_plan.position,
                shape,
                ready,
                &mut ResponsePreparedSourceCommit {
                    send_stream,
                    queue: &mut sender.queue,
                },
            );
        match result {
            Ok(()) => {
                let claimed_at = Instant::now();
                state.prepared.first_claimed_at.get_or_insert(claimed_at);
                state.prepared.last_claimed_at = Some(claimed_at);
                state.prepared.last_original_winner = Some(identity);
                notify_after_original_commit(&mut state, identity, had_no_uncovered_before);
                let data_bytes = state.sender.data_bytes();
                // This writer always requeues; only the watch mark matters.
                let _ = watch_after_original_commit(&state, identity, lane, registration);
                #[cfg(feature = "lab-diagnostics")]
                if let Frame::StreamData {
                    offset, payload, ..
                } = &frame
                {
                    crate::lab_diagnostics::lab_server_response_stream_data(
                        state.sender.session_id.0,
                        state.sender.stream_id.0,
                        *offset,
                        payload.len(),
                    );
                }
                Some(PreparedOriginalClaim::Claimed {
                    frame: frame.clone(),
                    source_backlogged: data_bytes > 0 && !current_plan.guard1_capped,
                    requeue_needed: true,
                })
            }
            Err(ResponsePreparedCommitError::Blocked) => None,
            Err(ResponsePreparedCommitError::Source(error)) => {
                source_error(&mut state, error);
                Some(PreparedOriginalClaim::Empty)
            }
        }
    };
    let result = match (
        output.commands.native_rate_authority(),
        target.native_authority_stamp,
    ) {
        (Some(authority), Some(stamp)) => authority
            .commit_with_current_scheduling_shape(stamp, |shape| commit(Some(shape)))
            .ok()
            .flatten(),
        (None, None) if identity.key.underlay == UnderlayProtocol::Tcp => commit(None),
        _ => None,
    };
    if let Some(selected) = selected_elsewhere {
        selected.notify();
    }
    result.unwrap_or_else(|| {
        if let Some(suppression) = commit_ecf_suppression {
            let wake_deadline = Some(
                commit_recovery_deadline.map_or(suppression.wake_deadline, |d| {
                    d.min(suppression.wake_deadline)
                }),
            );
            if suppression.refresh_idle_rtt {
                commitments.request_idle_rtt(identity);
            }
            return PreparedOriginalClaim::Blocked(wake.into_ecf_suppressed_wait(
                owner.binding(),
                identity,
                &commitments,
                wake_deadline,
            ));
        }
        PreparedOriginalClaim::Blocked(
            wake.into_wait(
                owner.binding(),
                &outputs,
                identity,
                &commitments,
                commitment_waits,
                commit_recovery_deadline,
                selected_elsewhere_id
                    .map_or(BoundaryWakeScope::AnyReady, BoundaryWakeScope::Competitor),
                TcpServiceWakeScope::All,
            ),
        )
    })
}

#[cfg(test)]
#[path = "tests_refusal.rs"]
mod refusal_tests;

#[cfg(test)]
mod tests {
    use super::*;
    use crate::model::path::CarrierPathKey;
    use crate::protocol::{PathId, StreamId};
    use crate::runtime::sender::{RelaySendCause, ServerReinjectionOutputIdentity};

    #[test]
    fn prepared_source_does_not_double_charge_selected_ordinary_repair() {
        let mut queue = ReliableRelaySenderQueue::default();
        queue.push_data(Bytes::from_static(b"unclaimed source"));
        let frame = Frame::StreamData {
            stream_id: StreamId(715),
            offset: 0,
            payload: Bytes::from_static(b"repair"),
        };
        queue.push_reinjection_with_cause(frame, RelaySendCause::TailReinjection);
        let target = ServerReinjectionOutputIdentity {
            key: CarrierPathKey {
                underlay: UnderlayProtocol::Tcp,
                path_id: PathId(0),
            },
            incarnation: 1,
        };
        assert_eq!(
            queue.response_target_queued_reinjection_bytes(target, true),
            6,
            "generic global-front accounting remains unchanged"
        );
        assert_eq!(
            queue.response_target_queued_reinjection_bytes_for_repair_dispatch(target),
            0,
            "the selected repair is excluded once even while Data stays shared"
        );
        queue.commit_front_reinjection().unwrap();
        assert_eq!(queue.data_bytes(), b"unclaimed source".len());
    }

    fn stream_data_frame(stream_id: u64, offset: u64, payload: Bytes) -> Frame {
        Frame::StreamData {
            stream_id: crate::protocol::StreamId(stream_id),
            offset,
            payload,
        }
    }

    #[test]
    fn recovery_frame_equality_shortcuts_same_immutable_bytes_slice() {
        let source = Bytes::from(vec![0x5a; 16 * 1024]);
        let first = source.slice(128..12_128);
        let cloned = first.clone();
        let independently_sliced = source.slice(128..12_128);
        assert_eq!(first.as_ptr(), cloned.as_ptr());
        assert_eq!(first.as_ptr(), independently_sliced.as_ptr());

        let frame = stream_data_frame(811, 4096, first);
        let clone_frame = stream_data_frame(811, 4096, cloned);
        let slice_frame = stream_data_frame(811, 4096, independently_sliced);
        assert!(revalidated_recovery_frames_equal(&frame, &clone_frame));
        assert!(revalidated_recovery_frames_equal(&frame, &slice_frame));
    }

    #[test]
    fn recovery_frame_equality_preserves_content_fallback_and_slice_offsets() {
        let left = Bytes::from(vec![1, 2, 3, 4, 5, 6]);
        let equal = Bytes::from(vec![1, 2, 3, 4, 5, 6]);
        let different = Bytes::from(vec![1, 2, 9, 4, 5, 6]);
        assert_ne!(left.as_ptr(), equal.as_ptr());
        assert!(revalidated_recovery_frames_equal(
            &stream_data_frame(812, 10, left.clone()),
            &stream_data_frame(812, 10, equal),
        ));
        assert!(!revalidated_recovery_frames_equal(
            &stream_data_frame(812, 10, left),
            &stream_data_frame(812, 10, different),
        ));

        let backing = Bytes::from_static(b"xabcabc!");
        let first_abc = backing.slice(1..4);
        let second_abc = backing.slice(4..7);
        assert_ne!(first_abc.as_ptr(), second_abc.as_ptr());
        assert!(revalidated_recovery_frames_equal(
            &stream_data_frame(813, 20, first_abc.clone()),
            &stream_data_frame(813, 20, second_abc),
        ));
        assert!(!revalidated_recovery_frames_equal(
            &stream_data_frame(813, 20, backing.slice(0..3)),
            &stream_data_frame(813, 20, first_abc.clone()),
        ));
        assert!(!revalidated_recovery_frames_equal(
            &stream_data_frame(813, 20, first_abc),
            &stream_data_frame(813, 20, backing.slice(1..3)),
        ));
    }

    #[test]
    fn recovery_frame_equality_checks_stream_metadata_and_other_variants() {
        let payload = Bytes::from_static(b"same payload");
        let shared = stream_data_frame(814, 30, payload.clone());
        assert!(!revalidated_recovery_frames_equal(
            &shared,
            &stream_data_frame(815, 30, payload.clone()),
        ));
        assert!(!revalidated_recovery_frames_equal(
            &shared,
            &stream_data_frame(814, 31, payload),
        ));
        assert!(!revalidated_recovery_frames_equal(
            &shared,
            &Frame::SessionReady,
        ));
        assert!(revalidated_recovery_frames_equal(
            &Frame::SessionReady,
            &Frame::SessionReady,
        ));
    }

    #[test]
    fn recovery_frame_equality_matches_derived_equality_for_edge_cases() {
        use crate::protocol::{PathId, SessionId};

        let empty = Bytes::new();
        let cases = [
            (
                "same empty stream data",
                stream_data_frame(820, 40, empty.clone()),
                stream_data_frame(820, 40, Bytes::new()),
                true,
            ),
            (
                "empty stream data stream id mismatch",
                stream_data_frame(820, 40, empty.clone()),
                stream_data_frame(821, 40, Bytes::new()),
                false,
            ),
            (
                "empty stream data offset mismatch",
                stream_data_frame(820, 40, empty),
                stream_data_frame(820, 41, Bytes::new()),
                false,
            ),
            (
                "same non-data frame",
                Frame::SessionHello {
                    session_id: SessionId(82),
                },
                Frame::SessionHello {
                    session_id: SessionId(82),
                },
                true,
            ),
            (
                "non-data field mismatch",
                Frame::SessionHello {
                    session_id: SessionId(82),
                },
                Frame::SessionHello {
                    session_id: SessionId(83),
                },
                false,
            ),
            (
                "non-data variant mismatch",
                Frame::SessionHello {
                    session_id: SessionId(82),
                },
                Frame::SessionReady,
                false,
            ),
            (
                "non-data proof fields",
                Frame::PathProofAck {
                    path_id: PathId(4),
                    proof_id: 17,
                    payload_bytes: 256,
                },
                Frame::PathProofAck {
                    path_id: PathId(4),
                    proof_id: 18,
                    payload_bytes: 256,
                },
                false,
            ),
        ];

        for (case, left, right, expected) in cases {
            assert_eq!(left == right, expected, "derived equality: {case}");
            assert_eq!(
                revalidated_recovery_frames_equal(&left, &right),
                expected,
                "specialized equality: {case}",
            );
        }
    }

    #[test]
    #[ignore = "bounded manual release-musl comparison of revalidated recovery frame equality"]
    fn benchmark_revalidated_recovery_frame_equality() {
        use std::hint::black_box;
        use std::time::{Duration, Instant};

        const PAYLOAD_BYTES: usize = 12 * 1024;
        const ITERATIONS_PER_BLOCK: usize = 4096;

        struct Case {
            name: &'static str,
            left: Frame,
            right: Frame,
            expected: bool,
            payload_bytes: usize,
        }

        fn measure(
            left: &Frame,
            right: &Frame,
            iterations: usize,
            specialized: bool,
        ) -> (Duration, u64) {
            let started = Instant::now();
            let mut checksum = 0u64;
            for index in 0..iterations {
                let left = black_box(left);
                let right = black_box(right);
                let equal = if specialized {
                    revalidated_recovery_frames_equal(left, right)
                } else {
                    left == right
                };
                checksum = checksum
                    .rotate_left(7)
                    .wrapping_add(u64::from(black_box(equal)))
                    .wrapping_add(index as u64);
            }
            (started.elapsed(), black_box(checksum))
        }

        let same_source = Bytes::from(vec![0x5a; PAYLOAD_BYTES]);
        let same_left = same_source.slice(128..12_128);
        let same_right = same_source.slice(128..12_128);
        assert_eq!(same_left.as_ptr(), same_right.as_ptr());

        let equal_left = Bytes::from(vec![0x5a; PAYLOAD_BYTES]);
        let equal_right = Bytes::from(vec![0x5a; PAYLOAD_BYTES]);
        assert_ne!(equal_left.as_ptr(), equal_right.as_ptr());

        let different_left = Bytes::from(vec![0x5a; PAYLOAD_BYTES]);
        let mut different_bytes = vec![0x5a; PAYLOAD_BYTES];
        different_bytes[PAYLOAD_BYTES - 1] ^= 1;
        let different_right = Bytes::from(different_bytes);
        assert_ne!(different_left.as_ptr(), different_right.as_ptr());

        let cases = [
            Case {
                name: "same-slice",
                left: stream_data_frame(830, 4096, same_left),
                right: stream_data_frame(830, 4096, same_right),
                expected: true,
                payload_bytes: 12_000,
            },
            Case {
                name: "different-equal",
                left: stream_data_frame(830, 4096, equal_left),
                right: stream_data_frame(830, 4096, equal_right),
                expected: true,
                payload_bytes: PAYLOAD_BYTES,
            },
            Case {
                name: "different-last-byte",
                left: stream_data_frame(830, 4096, different_left),
                right: stream_data_frame(830, 4096, different_right),
                expected: false,
                payload_bytes: PAYLOAD_BYTES,
            },
            Case {
                name: "nondata-control",
                left: Frame::SessionHello {
                    session_id: crate::protocol::SessionId(83),
                },
                right: Frame::SessionHello {
                    session_id: crate::protocol::SessionId(83),
                },
                expected: true,
                payload_bytes: 0,
            },
        ];

        let mut derived_elapsed = vec![Duration::ZERO; cases.len()];
        let mut specialized_elapsed = vec![Duration::ZERO; cases.len()];
        let mut derived_checksums = vec![0u64; cases.len()];
        let mut specialized_checksums = vec![0u64; cases.len()];
        // A fixed ABBA block order limits first-order clock and thermal drift.
        for specialized in [false, true, true, false] {
            for (index, case) in cases.iter().enumerate() {
                let (elapsed, checksum) =
                    measure(&case.left, &case.right, ITERATIONS_PER_BLOCK, specialized);
                if specialized {
                    specialized_elapsed[index] += elapsed;
                    specialized_checksums[index] =
                        specialized_checksums[index].wrapping_add(checksum);
                } else {
                    derived_elapsed[index] += elapsed;
                    derived_checksums[index] = derived_checksums[index].wrapping_add(checksum);
                }
                assert_eq!(
                    revalidated_recovery_frames_equal(&case.left, &case.right),
                    case.expected,
                    "specialized result for {}",
                    case.name,
                );
                assert_eq!(
                    case.left == case.right,
                    case.expected,
                    "derived result for {}",
                    case.name,
                );
            }
        }

        let comparisons_per_arm = (ITERATIONS_PER_BLOCK * 2) as f64;
        for (index, case) in cases.iter().enumerate() {
            assert_eq!(derived_checksums[index], specialized_checksums[index]);
            let derived_ns = derived_elapsed[index].as_secs_f64() * 1e9 / comparisons_per_arm;
            let specialized_ns =
                specialized_elapsed[index].as_secs_f64() * 1e9 / comparisons_per_arm;
            let overhead_percent = (specialized_ns / derived_ns - 1.0) * 100.0;
            eprintln!(
                "revalidated recovery Frame equality: case={} payload_bytes={} comparisons_per_arm={} derived_ns={:.1} specialized_ns={:.1} overhead_percent={:.1} checksum={}",
                case.name,
                case.payload_bytes,
                comparisons_per_arm as usize,
                derived_ns,
                specialized_ns,
                overhead_percent,
                derived_checksums[index],
            );
        }
    }

    #[tokio::test]
    async fn custody_hold_active_wakes_actor_urgent_only_when_source_drains() {
        use crate::mux::MuxLimits;
        use crate::protocol::{PathId, SessionId, StreamId, UnderlayProtocol};
        use crate::runtime::{AuthoritativeStreamAckSnapshot, ReliableSendStream};
        use crate::scheduler::TrafficClass;
        use std::future::Future;
        use std::task::Poll;

        let limits = MuxLimits::default();
        let stream_id = StreamId(841);
        let committer = ResponseAcquisitionOutputId {
            key: crate::model::path::CarrierPathKey {
                underlay: UnderlayProtocol::Udp,
                path_id: PathId(0),
            },
            path_instance_id: crate::model::path::CarrierPathInstanceId::from_raw(1),
            incarnation: 1,
        };
        let mut state = ResponseProductState {
            sender: ServerResponseSenderService::new(SessionId(841), stream_id),
            send_stream: ReliableSendStream::new_with_initial_max_offset(
                stream_id,
                limits,
                u64::MAX,
            ),
            last_send_ack: AuthoritativeStreamAckSnapshot::default(),
            prepared: PreparedResponseSource::new(TrafficClass::Throughput, 4096),
        };
        let actor_urgent = state.prepared.actor_urgent.clone();

        let waker = std::task::Waker::noop();
        let mut cx = std::task::Context::from_waker(waker);

        // 1. Source still buffered (`data_bytes > 0`) under an active custody
        //    hold must NOT wake `actor_urgent` (avoiding per-chunk wake churn).
        state.prepared.custody_hold_active = true;
        state
            .sender
            .enqueue_data_for_lane(Bytes::from_static(b"buffered"), TrafficClass::Throughput);
        let mut urgent = std::pin::pin!(actor_urgent.notified());
        urgent.as_mut().enable();
        notify_after_original_commit(&mut state, committer, false);
        assert!(
            matches!(urgent.as_mut().poll(&mut cx), Poll::Pending),
            "actor_urgent must stay quiet while buffered bulk source remains"
        );

        // 2. Draining buffered source to zero with `custody_hold_active == false`
        //    must NOT wake `actor_urgent`.
        state.prepared.custody_hold_active = false;
        state.sender = ServerResponseSenderService::new(SessionId(841), stream_id);
        assert_eq!(state.sender.data_bytes(), 0);
        notify_after_original_commit(&mut state, committer, false);
        assert!(
            matches!(urgent.as_mut().poll(&mut cx), Poll::Pending),
            "actor_urgent must stay quiet when custody_hold_active is false"
        );

        // 3. Draining buffered source to zero while `custody_hold_active == true`
        //    MUST wake `actor_urgent` immediately for RFC 15.2.4 abstention.
        state.prepared.custody_hold_active = true;
        notify_after_original_commit(&mut state, committer, false);
        assert!(
            matches!(urgent.as_mut().poll(&mut cx), Poll::Ready(())),
            "draining bulk source to zero under live custody hold must wake actor_urgent immediately"
        );
    }
}
