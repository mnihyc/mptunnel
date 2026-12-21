//! Reliable client carrier opening.
//!
//! This module owns path reservation, concrete TCP/QUIC open transactions,
//! deadlines, peer acceptance, and retry classification. Successful opens
//! cross into attachment-set ownership through `OpenedRemoteStream`.

#[cfg(feature = "lab-diagnostics")]
use crate::lab_diagnostics::lab_diagnostic;
use crate::model::capacity::{
    MIN_RELIABLE_PIPE_PACKETS, PATH_OPEN_SCORE_BYTES, RELIABLE_STREAM_ATTACHMENT_ACCEPT_MAX_OFFSET,
    reliable_stream_initial_advertised_window_bytes,
};
use crate::model::path::CarrierPathInstanceId;
use crate::model::path::RelayPathKey;
use crate::model::timing::{
    path_open_pto, path_open_pto_multiplier, path_open_serialized_exchanges, peer_pto_from_snapshot,
};
use crate::protocol::{
    Frame, PathMetrics, PathUsage, StreamAttachmentPhase, StreamDemandHint, StreamId,
    StreamReturnPlan, TargetAddr, UnderlayProtocol,
};
use crate::runtime::error::RuntimeError;
use crate::runtime::path::commands::ClientTcpOpenDeadlines;
use crate::runtime::path::quic::client::{ClientUdpErrorDisposition, client_udp_error_disposition};
use crate::runtime::path::{ClientPathContext, RelayPathLoadLease};
use crate::runtime::stream::{
    OpenedRemoteStream, ReliablePathStream, ReliableRelayReturnCandidate, ReliableRelayReturnPlan,
};
use crate::scheduler::{TrafficClass, stream_demand_hint_for_traffic_class};
use futures::future::{AbortHandle, AbortRegistration, Abortable};
use futures::stream::FuturesUnordered;
use futures::{FutureExt, StreamExt};
use std::sync::Arc;
use std::time::{Duration, Instant};

#[derive(Clone)]
pub(in crate::runtime) struct ReliableRelayOpenSpec {
    pub(in crate::runtime) target: TargetAddr,
    pub(in crate::runtime) initial_demand: StreamDemandHint,
    return_plan: StreamReturnPlan,
    startup_plan: Option<Arc<ReliableRelayReturnPlan>>,
    terminal: Option<crate::runtime::path::ClientStreamTerminalScope>,
    initial: Option<crate::runtime::path::InitialOpenAttempt>,
}

impl ReliableRelayOpenSpec {
    pub(in crate::runtime) fn new(target: TargetAddr, initial_lane: TrafficClass) -> Self {
        Self {
            target,
            initial_demand: stream_demand_hint_for_traffic_class(initial_lane),
            return_plan: StreamReturnPlan {
                trigger_bytes: 0,
                candidate_total: 1,
                candidate_tier: PathUsage::Available,
                phase: StreamAttachmentPhase::Create,
                candidate_ordinal: 0,
            },
            startup_plan: None,
            terminal: None,
            initial: None,
        }
    }

    fn for_initial_plan(
        target: TargetAddr,
        initial_lane: TrafficClass,
        startup_plan: Arc<ReliableRelayReturnPlan>,
    ) -> Self {
        let return_plan = startup_plan.wire(StreamAttachmentPhase::Ordinary, 0);
        Self {
            target,
            initial_demand: stream_demand_hint_for_traffic_class(initial_lane),
            return_plan,
            startup_plan: Some(startup_plan),
            terminal: None,
            initial: None,
        }
    }

    pub(in crate::runtime) fn with_terminal_scope(
        mut self,
        terminal: Option<crate::runtime::path::ClientStreamTerminalScope>,
    ) -> Self {
        self.terminal = terminal;
        self
    }

    pub(in crate::runtime) fn with_startup_plan(
        mut self,
        startup_plan: Arc<ReliableRelayReturnPlan>,
    ) -> Self {
        self.return_plan = startup_plan.wire(StreamAttachmentPhase::Ordinary, 0);
        self.startup_plan = Some(startup_plan);
        self
    }

    pub(in crate::runtime) fn for_startup_ordinal(&self, ordinal: u8) -> Self {
        let mut spec = self.clone();
        let plan = spec
            .startup_plan
            .as_ref()
            .expect("startup attachment requires a frozen return plan");
        debug_assert!(plan.candidate(ordinal).is_some());
        spec.return_plan = plan.wire(StreamAttachmentPhase::Startup, ordinal);
        spec
    }

    fn for_creation_ordinal(&self, ordinal: u8) -> Self {
        let mut spec = self.for_startup_ordinal(ordinal);
        spec.return_plan.phase = StreamAttachmentPhase::Create;
        spec
    }

    pub(in crate::runtime) fn for_ordinary_attachment(&self) -> Self {
        let mut spec = self.clone();
        if let Some(plan) = &spec.startup_plan {
            spec.return_plan = plan.wire(StreamAttachmentPhase::Ordinary, 0);
        }
        spec.return_plan.phase = StreamAttachmentPhase::Ordinary;
        spec.return_plan.candidate_ordinal = 0;
        spec
    }

    pub(in crate::runtime) fn return_plan(&self) -> StreamReturnPlan {
        self.return_plan
    }
}

#[derive(Default)]
struct InitialTier {
    slots: Vec<(RelayPathKey, Option<CarrierPathInstanceId>)>,
    ready: bool,
    starting: Vec<RelayPathKey>,
}

fn initial_return_tiers(
    context: &ClientPathContext,
    lane: TrafficClass,
) -> (InitialTier, InitialTier, Option<tokio::time::Instant>) {
    let configured = context
        .tcp_paths
        .iter()
        .enumerate()
        .map(|(index, path)| {
            (
                RelayPathKey {
                    underlay: UnderlayProtocol::Tcp,
                    index,
                },
                path,
            )
        })
        .chain(context.udp_paths.iter().enumerate().map(|(index, path)| {
            (
                RelayPathKey {
                    underlay: UnderlayProtocol::Udp,
                    index,
                },
                path,
            )
        }))
        .filter(|(_, path)| {
            !path.metadata.policy.probe_only
                && (lane != TrafficClass::Throughput || path.metadata.policy.bulk_allowed)
        });
    let mut regular = InitialTier::default();
    let mut standby = InitialTier::default();
    let mut retry_at = None;
    {
        let health = context.health().lock().expect("client path health lock");
        let now = tokio::time::Instant::now();
        for (key, path) in configured {
            let Some(record) = health.path_record(key) else {
                continue;
            };
            if record.manual_disabled {
                continue;
            }
            let tier = if path.metadata.policy.backup {
                &mut standby
            } else {
                &mut regular
            };
            let instance = record.path_instance_id();
            tier.ready |= record.can_open_on_current_carrier(now.into_std());
            if let Some(until) = record.live_carrier_cooldown() {
                let at = tokio::time::Instant::from_std(until);
                if at > now {
                    retry_at = Some(retry_at.unwrap_or(at).min(at));
                }
            }
            if instance.is_none() && record.state == crate::scheduler::PathState::Active {
                tier.starting.push(key);
            }
            tier.slots.push((key, instance));
        }
    }
    (regular, standby, retry_at)
}

/// Only the provisional wire plan needs an ordinal. Leave other
/// configured routes available for normal attachment after CREATE.
fn bound_return_slots(
    slots: &mut Vec<(RelayPathKey, Option<CarrierPathInstanceId>)>,
    priority: &[RelayPathKey],
    ready: impl Fn(RelayPathKey, Option<CarrierPathInstanceId>) -> bool,
) {
    let limit = usize::from(u8::MAX);
    if slots.len() <= limit {
        return;
    }
    let ranks = priority
        .iter()
        .enumerate()
        .map(|(i, &key)| (key, i))
        .collect::<std::collections::HashMap<_, _>>();
    slots.sort_by_cached_key(|&(key, id)| {
        (
            !ready(key, id),
            ranks.get(&key).copied().unwrap_or(usize::MAX),
        )
    });
    slots.truncate(limit);
}

/// Physical setup can race between tiers. Keep this decision before CREATE
/// so an unconfirmed earlier open can never acquire a second signature.
async fn freeze_reliable_relay_return_plan(
    context: &ClientPathContext,
    lane: TrafficClass,
) -> Result<Arc<ReliableRelayReturnPlan>, RuntimeError> {
    let entered = tokio::time::Instant::now();
    let mut setup_allowance = None;
    let mut first_join_deadline = None;
    let join_budget = |key| {
        let (total, admission) = reliable_initial_open_budgets(context, key, true);
        total.saturating_sub(admission)
    };
    let (candidate_tier, mut ranked_slots) = loop {
        let changed = context.initial_tier_changed();
        tokio::pin!(changed);
        changed.as_mut().enable();
        let (regular, standby, mut wake_at) = initial_return_tiers(context, lane);
        if regular.slots.is_empty() || standby.slots.is_empty() {
            let (usage, tier) = if regular.slots.is_empty() {
                (PathUsage::Backup, standby)
            } else {
                (PathUsage::Available, regular)
            };
            // The first reserved operation can otherwise spend its entire
            // Setup on an unjoined member while a sibling is already usable.
            // Wait before CREATE, only while independent setup is running.
            if tier.ready || tier.starting.len() < 2 || !context.carrier_maintenance_active() {
                break (usage, tier.slots);
            }
            // In a single tier there is no preference to protect. Return the
            // ordinary opener its choice by the earliest setup-only budget.
            // A new observation must never extend this initial opportunity.
            let until = *first_join_deadline.get_or_insert_with(|| {
                tier.starting
                    .iter()
                    .filter_map(|&key| entered.checked_add(join_budget(key)))
                    .min()
                    .unwrap_or(entered)
            });
            if tokio::time::Instant::now() >= until {
                break (usage, tier.slots);
            }
            wake_at = Some(wake_at.unwrap_or(until).min(until));
        } else if regular.ready {
            break (PathUsage::Available, regular.slots);
        } else if standby.ready {
            if regular.starting.is_empty() {
                break (PathUsage::Backup, standby.slots);
            }
            // Transport setup and authenticated join run in parallel
            // across carriers. Reserve their existing allowance once,
            // excluding the OPEN/MAX exchange that has not begun.
            let setup = *setup_allowance.get_or_insert_with(|| {
                regular
                    .starting
                    .iter()
                    .map(|&key| join_budget(key))
                    .max()
                    .expect("at least one regular is starting")
            });
            if let Some(at) = entered.checked_add(setup) {
                if tokio::time::Instant::now() >= at {
                    break (PathUsage::Backup, standby.slots);
                }
                wake_at = Some(wake_at.unwrap_or(at).min(at));
            }
        } else if regular.starting.is_empty() && standby.starting.is_empty() {
            // Neither tier currently has a live member or a first outcome
            // pending. Keep the existing regular recovery and error path.
            break (PathUsage::Available, regular.slots);
        }
        if let Some(at) = wake_at {
            let _ = tokio::time::timeout_at(at, changed).await;
        } else {
            changed.await;
        }
    };
    if ranked_slots.is_empty() {
        return Err(no_schedulable_reliable_path_error(context));
    }
    if ranked_slots.len() > usize::from(u8::MAX) {
        let priority = context.ordered_reliable_path_keys(lane, PATH_OPEN_SCORE_BYTES);
        let health = context.health().lock().expect("client path health lock");
        let now = std::time::Instant::now();
        bound_return_slots(&mut ranked_slots, &priority, |k, id| {
            health
                .path_record(k)
                .is_some_and(|p| p.path_instance_id() == id && p.can_open_on_current_carrier(now))
        });
    }
    let trigger_bytes = if ranked_slots.len() == 1 {
        0
    } else {
        (PATH_OPEN_SCORE_BYTES as u64).saturating_mul(MIN_RELIABLE_PIPE_PACKETS as u64)
    };
    Ok(Arc::new(ReliableRelayReturnPlan::new(
        trigger_bytes,
        candidate_tier,
        ranked_slots,
    )?))
}

/// A selected initial carrier whose scheduler load remains owned across I/O.
pub(in crate::runtime) struct ReliableInitialOpenAttempt {
    pub(in crate::runtime) key: RelayPathKey,
    pub(in crate::runtime) stream_id: StreamId,
    load_lease: RelayPathLoadLease,
}

#[cfg(test)]
pub(in crate::runtime) fn reserve_reliable_initial_open_attempt(
    context: &ClientPathContext,
    stream_id: StreamId,
    lane: TrafficClass,
    payload_bytes: usize,
    attempted: &mut Vec<RelayPathKey>,
) -> Result<Option<ReliableInitialOpenAttempt>, RuntimeError> {
    #[cfg(test)]
    context.record_reliable_selection_pass_for_test();
    let candidate_count = context
        .tcp_paths
        .len()
        .saturating_add(context.udp_paths.len());
    if attempted.len() >= candidate_count {
        return Ok(None);
    }
    let Some(load_lease) = context.reserve_reliable_stream_path(lane, payload_bytes, attempted)
    else {
        return Ok(None);
    };
    let key = load_lease.key();
    attempted.push(key);
    Ok(Some(ReliableInitialOpenAttempt {
        key,
        stream_id,
        load_lease,
    }))
}

fn reserve_reliable_initial_plan_attempt(
    context: &ClientPathContext,
    stream_id: StreamId,
    lane: TrafficClass,
    candidate: ReliableRelayReturnCandidate,
) -> Option<ReliableInitialOpenAttempt> {
    #[cfg(test)]
    context.record_reliable_selection_pass_for_test();
    let candidate_is_current = || {
        candidate.path_instance_id.is_none_or(|frozen| {
            context
                .health()
                .lock()
                .expect("client path health lock")
                .path_record(candidate.key)
                .and_then(|record| record.path_instance_id())
                == Some(frozen)
        })
    };
    if !candidate_is_current() {
        return None;
    }
    let load_lease = context.reserve_relay_path_load(candidate.key, lane)?;
    if !candidate_is_current() {
        drop(load_lease);
        return None;
    }
    Some(ReliableInitialOpenAttempt {
        key: candidate.key,
        stream_id,
        load_lease,
    })
}

async fn open_reliable_initial_attempt(
    context: &ClientPathContext,
    attempt: ReliableInitialOpenAttempt,
    spec: &ReliableRelayOpenSpec,
    lane: TrafficClass,
    has_unattempted_alternative: bool,
) -> Result<OpenedRemoteStream, RuntimeError> {
    let ReliableInitialOpenAttempt {
        key,
        stream_id,
        load_lease,
    } = attempt;
    let (open_deadline, _open_timeout) = match &spec.initial {
        Some(initial) => initial.timing()?,
        None => {
            let timeout = reliable_initial_open_timeout(context, key, has_unattempted_alternative);
            (tokio::time::Instant::now() + timeout, timeout)
        }
    };
    match key.underlay {
        UnderlayProtocol::Tcp => {
            let open_deadlines = ClientTcpOpenDeadlines::fixed(open_deadline);
            match open_remote_stream_on_preselected_tcp_path(
                context,
                stream_id,
                spec,
                lane,
                key.index,
                open_deadlines,
                reliable_stream_initial_advertised_window_bytes(
                    key.underlay,
                    lane,
                    context.mux_limits,
                ),
            )
            .await
            {
                Ok(opened) => Ok(opened.with_load_lease(load_lease)),
                Err(RuntimeError::PathOpenTimedOut) => {
                    #[cfg(feature = "lab-diagnostics")]
                    lab_diagnostic(
                        "reliable_stream_open_timeout",
                        format_args!(
                            "stream_id={} underlay=tcp path_index={} lane={:?} timeout_ms={}",
                            stream_id.0,
                            key.index,
                            lane,
                            _open_timeout.as_millis(),
                        ),
                    );
                    Err(RuntimeError::PathOpenTimedOut)
                }
                Err(err) => Err(err),
            }
        }
        UnderlayProtocol::Udp => {
            let result = {
                let opening = open_remote_stream_on_preselected_udp_path(
                    context,
                    stream_id,
                    spec,
                    lane,
                    key.index,
                    open_deadline,
                    reliable_stream_initial_advertised_window_bytes(
                        key.underlay,
                        lane,
                        context.mux_limits,
                    ),
                );
                tokio::pin!(opening);
                // The initial-only backend owns setup and submitted phases.
                // An independent S_i wrapper would destroy DecisionDue.
                if spec.initial.is_some() {
                    opening.await
                } else {
                    relay_path_open_with_deadline(open_deadline, opening.as_mut()).await
                }
            };
            match result {
                Ok(opened) => Ok(opened.with_load_lease(load_lease)),
                Err(RuntimeError::PathOpenTimedOut) => {
                    #[cfg(feature = "lab-diagnostics")]
                    lab_diagnostic(
                        "reliable_stream_open_timeout",
                        format_args!(
                            "stream_id={} underlay=udp path_index={} lane={:?} timeout_ms={}",
                            stream_id.0,
                            key.index,
                            lane,
                            _open_timeout.as_millis(),
                        ),
                    );
                    Err(RuntimeError::PathOpenTimedOut)
                }
                Err(err) => Err(err),
            }
        }
    }
}

/// Completes the logical half of a two-phase initial OPEN.
///
/// Carrier admission is the first `STREAM_MAX_DATA`, which may carry zero
/// credit while the server resolves and connects the Product target. Only a
/// later nonzero grant establishes an initial logical stream. Attachments do
/// not call this helper: zero remains their complete admission response.
async fn await_reliable_initial_target_acceptance(
    stream: &mut ReliablePathStream,
) -> Result<(), RuntimeError> {
    if stream.max_offset > 0 {
        return Ok(());
    }
    loop {
        match stream.recv_frame().await? {
            Frame::StreamMaxData {
                stream_id,
                max_offset,
            } if stream_id == stream.stream_id => {
                if max_offset == 0 {
                    continue;
                }
                stream.max_offset = stream.max_offset.max(max_offset);
                return Ok(());
            }
            Frame::StreamReset { stream_id, reason } if stream_id == stream.stream_id => {
                return Err(RuntimeError::RemoteReset(reason));
            }
            _ => {
                return Err(RuntimeError::Protocol(
                    "unexpected frame before reliable target establishment",
                ));
            }
        }
    }
}

#[cfg(test)]
pub(in crate::runtime) async fn open_remote_stream(
    context: &ClientPathContext,
    target: TargetAddr,
    lane: TrafficClass,
) -> Result<OpenedRemoteStream, RuntimeError> {
    let opening = open_remote_stream_active(context, target, lane, None);
    tokio::pin!(opening);
    context.complete_session_operation(opening.as_mut()).await
}

pub(in crate::runtime) async fn open_remote_stream_until(
    context: &ClientPathContext,
    target: TargetAddr,
    lane: TrafficClass,
    deadline: tokio::time::Instant,
) -> Result<OpenedRemoteStream, RuntimeError> {
    let opening = open_remote_stream_active(context, target, lane, Some(deadline));
    tokio::pin!(opening);
    context.complete_session_operation(opening.as_mut()).await
}

async fn open_remote_stream_active(
    context: &ClientPathContext,
    target: TargetAddr,
    lane: TrafficClass,
    deadline: Option<tokio::time::Instant>,
) -> Result<OpenedRemoteStream, RuntimeError> {
    let stream_id = context.allocate_reliable_stream_id()?;
    let (terminal, owner) = crate::runtime::path::ClientStreamTerminalScope::for_open(
        None,
        context.session_id,
        stream_id,
    )?;
    let opened = {
        let opening = open_remote_stream_in_scope(
            context,
            target,
            lane,
            stream_id,
            terminal.clone(),
            deadline,
        );
        tokio::pin!(opening);
        terminal.complete(opening.as_mut()).await
    }?;
    Ok(opened.with_terminal_owner(owner))
}

async fn open_remote_stream_in_scope(
    context: &ClientPathContext,
    target: TargetAddr,
    lane: TrafficClass,
    stream_id: StreamId,
    terminal: crate::runtime::path::ClientStreamTerminalScope,
    deadline: Option<tokio::time::Instant>,
) -> Result<OpenedRemoteStream, RuntimeError> {
    let election = freeze_reliable_relay_return_plan(context, lane);
    let startup_plan = match deadline {
        Some(at) => tokio::time::timeout_at(at, election).await.map_err(|_| {
            RuntimeError::OutboundConnect(crate::outbound::OutboundConnectError::ConnectTimeout)
        })??,
        None => election.await?,
    };
    let base_spec = ReliableRelayOpenSpec::for_initial_plan(target, lane, startup_plan.clone())
        .with_terminal_scope(Some(terminal.clone()));
    let mut failed_ordinals = Vec::new();
    let mut last_retryable_error = None;
    let opening_candidates = context.initial_open_order(startup_plan.candidates(), lane);
    if let Some(deadline) = deadline {
        return open_submitted_initial_candidates(
            context,
            stream_id,
            lane,
            terminal,
            startup_plan,
            base_spec,
            opening_candidates,
            deadline,
        )
        .await;
    }
    for (position, candidate) in opening_candidates.iter().copied().enumerate() {
        terminal.ensure_active()?;
        let Some(attempt) =
            reserve_reliable_initial_plan_attempt(context, stream_id, lane, candidate)
        else {
            failed_ordinals.push(candidate.ordinal);
            continue;
        };
        let key = candidate.key;
        let has_unattempted_alternative = position + 1 < opening_candidates.len();
        let attempt_spec = base_spec.for_creation_ordinal(candidate.ordinal);
        let open = open_reliable_initial_attempt(
            context,
            attempt,
            &attempt_spec,
            lane,
            has_unattempted_alternative,
        )
        .await;
        terminal.ensure_active()?;
        let open = match open {
            Ok(mut opened) => {
                match await_reliable_initial_target_acceptance(opened.stream_mut()).await {
                    Ok(()) => Ok(opened),
                    Err(err) => {
                        opened.retire_uncommitted();
                        Err(err)
                    }
                }
            }
            Err(err) => Err(err),
        };
        match open {
            Ok(opened)
                if candidate
                    .path_instance_id
                    .is_none_or(|frozen| opened.path_instance_id() == frozen) =>
            {
                return Ok(opened.with_startup(startup_plan, candidate.ordinal, failed_ordinals));
            }
            Ok(opened) => {
                // The frozen physical owner disappeared while its open was in
                // flight. A same-slot successor is ordinary later topology;
                // it cannot inherit this candidate's startup ordinal.
                opened.retire_uncommitted();
                failed_ordinals.push(candidate.ordinal);
                last_retryable_error = Some(RuntimeError::ReliablePathRetired);
            }
            Err(
                err @ (RuntimeError::ReliablePathAttachmentRefused
                | RuntimeError::ReliablePathRetired),
            ) => {
                // Refusal or retirement is scoped to this exact attachment.
                // Preserve the logical ID and try another carrier without
                // turning target-establishment delay into path failure.
                last_retryable_error = Some(err);
                failed_ordinals.push(candidate.ordinal);
            }
            Err(err) if relay_path_open_error_is_retryable(key.underlay, &err) => {
                last_retryable_error = Some(err);
                failed_ordinals.push(candidate.ordinal);
            }
            Err(err) => return Err(err),
        }
    }
    Err(last_retryable_error.unwrap_or_else(|| no_schedulable_reliable_path_error(context)))
}

struct InitialCandidateCompletion {
    position: usize,
    predecessor: Option<u8>,
    candidate: ReliableRelayReturnCandidate,
    result: Result<Option<OpenedRemoteStream>, RuntimeError>,
}

#[allow(clippy::too_many_arguments)]
async fn open_initial_candidate(
    context: &ClientPathContext,
    attempt: ReliableInitialOpenAttempt,
    mut spec: ReliableRelayOpenSpec,
    lane: TrafficClass,
    candidate: ReliableRelayReturnCandidate,
    position: usize,
    has_unattempted_alternative: bool,
    predecessor: Option<u8>,
    launch: crate::runtime::path::InitialOpenLaunch,
    cancellation: AbortRegistration,
) -> InitialCandidateCompletion {
    let opening = async {
        context.ensure_session_active()?;
        if let Some(terminal) = &spec.terminal {
            terminal.ensure_active()?;
        }
        if candidate.path_instance_id.is_some_and(|frozen| {
            context
                .health()
                .lock()
                .expect("client path health lock")
                .path_record(candidate.key)
                .and_then(|record| record.path_instance_id())
                != Some(frozen)
        }) {
            return Err(RuntimeError::ReliablePathRetired);
        }
        // This runs on the owned attempt's first poll. Reservation alone never
        // promotes its predecessor; a published MAX can still fence this entry.
        let Some(initial) = ({
            let (budget, admission_budget) =
                reliable_initial_open_budgets(context, candidate.key, has_unattempted_alternative);
            launch.begin(
                candidate.ordinal,
                candidate.key,
                budget,
                admission_budget,
                has_unattempted_alternative,
                predecessor,
            )?
        }) else {
            return Ok(None);
        };
        spec.initial = Some(initial.clone());
        let mut opened = {
            let opening = open_reliable_initial_attempt(
                context,
                attempt,
                &spec,
                lane,
                has_unattempted_alternative,
            );
            tokio::pin!(opening);
            initial.complete(opening.as_mut()).await
        }?;
        if let Err(error) = await_reliable_initial_target_acceptance(opened.stream_mut()).await {
            opened.retire_uncommitted();
            return Err(error);
        }
        Ok(Some(opened))
    };
    tokio::pin!(opening);
    let result = Abortable::new(opening.as_mut(), cancellation)
        .await
        .unwrap_or(Err(RuntimeError::PathOpenTimedOut));
    InitialCandidateCompletion {
        position,
        predecessor,
        candidate,
        result,
    }
}

#[allow(clippy::too_many_arguments)]
async fn open_submitted_initial_candidates(
    context: &ClientPathContext,
    stream_id: StreamId,
    lane: TrafficClass,
    terminal: crate::runtime::path::ClientStreamTerminalScope,
    startup_plan: Arc<ReliableRelayReturnPlan>,
    base_spec: ReliableRelayOpenSpec,
    candidates: Vec<ReliableRelayReturnCandidate>,
    deadline: tokio::time::Instant,
) -> Result<OpenedRemoteStream, RuntimeError> {
    let acquisition = crate::runtime::path::InitialOpenAcquisition::new(
        context.session_id,
        stream_id,
        deadline,
        startup_plan.candidates().len(),
    );
    #[cfg(feature = "lab-diagnostics")]
    lab_diagnostic(
        "initial_acquisition_owner",
        format_args!(
            "session_id={} stream_id={} target={:?} candidates={}",
            context.session_id.0,
            stream_id.0,
            base_spec.target,
            candidates.len(),
        ),
    );
    let mut running = FuturesUnordered::new();
    let mut cancellations: Vec<Option<AbortHandle>> =
        (0..startup_plan.candidates().len()).map(|_| None).collect();
    let mut ready: Option<InitialCandidateCompletion> = None;
    let mut frontier = None;
    let mut next_position = 0;
    let mut failed_ordinals = Vec::new();
    let mut last_retryable_error = None;

    loop {
        // Register before observing shared phases: notify_waiters does not
        // retain a permit for a waiter that has not yet been registered.
        let changed = acquisition.changed();
        tokio::pin!(changed);
        changed.as_mut().enable();
        context.ensure_session_active()?;
        terminal.ensure_active()?;
        if tokio::time::Instant::now() >= deadline {
            // Distinct from a path's nominal S_i. Existing Product/DNS wrappers
            // preserve their logical timeout mapping for this existing variant.
            return Err(RuntimeError::OutboundConnect(
                crate::outbound::OutboundConnectError::ConnectTimeout,
            ));
        }

        let mut winner = None;
        while let Some(completion) = ready
            .take()
            .or_else(|| running.next().now_or_never().flatten())
        {
            let InitialCandidateCompletion {
                position,
                predecessor,
                candidate,
                result,
            } = completion;
            let unstarted_predecessor =
                acquisition.unstarted_predecessor(candidate.ordinal, predecessor);
            cancellations[usize::from(candidate.ordinal)] = None;
            let result = match result {
                Ok(Some(opened))
                    if candidate
                        .path_instance_id
                        .is_some_and(|expected| opened.path_instance_id() != expected) =>
                {
                    opened.retire_uncommitted();
                    Err(RuntimeError::ReliablePathRetired)
                }
                result => result,
            };
            match result {
                Ok(Some(opened)) => {
                    if winner.is_none() {
                        winner = Some((candidate.ordinal, opened));
                    } else {
                        opened.retire_uncommitted();
                    }
                }
                Ok(None) => {
                    // MAX or renewed predecessor setup fenced this prepared
                    // future. It never launched and remains available later.
                    next_position = next_position.min(position);
                    if frontier == Some(candidate.ordinal) {
                        frontier = unstarted_predecessor;
                    }
                }
                Err(error) => {
                    acquisition.settle(candidate.ordinal);
                    if !failed_ordinals.contains(&candidate.ordinal) {
                        failed_ordinals.push(candidate.ordinal);
                    }
                    if frontier == Some(candidate.ordinal) {
                        frontier = unstarted_predecessor;
                    }
                    if matches!(
                        error,
                        RuntimeError::ReliablePathAttachmentRefused
                            | RuntimeError::ReliablePathRetired
                    ) || relay_path_open_error_is_retryable(candidate.key.underlay, &error)
                    {
                        last_retryable_error = Some(error);
                    } else {
                        return Err(error);
                    }
                }
            }
        }
        context.ensure_session_active()?;
        terminal.ensure_active()?;
        if tokio::time::Instant::now() >= deadline {
            return Err(RuntimeError::OutboundConnect(
                crate::outbound::OutboundConnectError::ConnectTimeout,
            ));
        }
        if let Some((ordinal, opened)) = winner {
            context.ensure_session_active()?;
            terminal.ensure_active()?;
            acquisition.winner(ordinal);
            for loser in acquisition.started_ordinals() {
                if loser != ordinal && !failed_ordinals.contains(&loser) {
                    failed_ordinals.push(loser);
                }
            }
            // Dropping locally owned futures transfers verified native cleanup
            // synchronously; no blocked losing DETACH delays the winner.
            drop(running);
            return Ok(opened.with_startup(startup_plan, ordinal, failed_ordinals));
        }

        let decision = frontier.and_then(|ordinal| acquisition.decision_deadline(ordinal));
        let due = decision.is_some_and(|at| at <= tokio::time::Instant::now());
        if !acquisition.has_admission() && (frontier.is_none() || due) {
            if due
                && let Some(previous) = frontier
                && acquisition.expire_unsubmitted(previous)
            {
                if let Some(cancellation) = &cancellations[usize::from(previous)] {
                    cancellation.abort();
                }
                // Poll that cancellation and release its exact resources
                // before preparing another attempt.
                continue;
            }
            let predecessor = due.then_some(frontier).flatten();
            // Observe admission before reservation/future construction. The
            // first-poll launch revalidates this operation-wide decision.
            let launch = acquisition.launch_handle();
            let mut prepared = None;
            while let Some(candidate) = candidates.get(next_position).copied() {
                let position = next_position;
                next_position += 1;
                let Some(attempt) =
                    reserve_reliable_initial_plan_attempt(context, stream_id, lane, candidate)
                else {
                    if !failed_ordinals.contains(&candidate.ordinal) {
                        failed_ordinals.push(candidate.ordinal);
                    }
                    continue;
                };
                prepared = Some((position, candidate, attempt));
                break;
            }
            if let Some((position, candidate, attempt)) = prepared {
                let (cancellation, registration) = AbortHandle::new_pair();
                cancellations[usize::from(candidate.ordinal)] = Some(cancellation);
                running.push(open_initial_candidate(
                    context,
                    attempt,
                    base_spec.for_creation_ordinal(candidate.ordinal),
                    lane,
                    candidate,
                    position,
                    next_position < candidates.len(),
                    predecessor,
                    launch,
                    registration,
                ));
                frontier = Some(candidate.ordinal);
            } else if let Some(previous) = predecessor
                && acquisition.exhaust_successors(previous)
                && let Some(cancellation) = &cancellations[usize::from(previous)]
            {
                cancellation.abort();
                continue;
            }
        }
        if running.is_empty() {
            return Err(
                last_retryable_error.unwrap_or_else(|| no_schedulable_reliable_path_error(context))
            );
        }

        let decision = if acquisition.has_admission() {
            None
        } else {
            frontier.and_then(|ordinal| acquisition.decision_deadline(ordinal))
        };
        tokio::select! {
            biased;
            completion = running.next() => ready = completion,
            _ = &mut changed => {},
            _ = tokio::time::sleep_until(decision.unwrap_or(deadline)) => {},
        }
    }
}

pub(in crate::runtime) async fn open_remote_stream_on_path(
    context: &ClientPathContext,
    stream_id: StreamId,
    spec: &ReliableRelayOpenSpec,
    lane: TrafficClass,
    path_index: usize,
) -> Result<OpenedRemoteStream, RuntimeError> {
    let key = RelayPathKey {
        underlay: UnderlayProtocol::Tcp,
        index: path_index,
    };
    let load_lease = context
        .reserve_relay_path_load(key, lane)
        .ok_or(RuntimeError::NoSchedulableTcpPath)?;
    let open_timeouts = reliable_relay_attach_open_timeouts(context, key);
    let open_deadlines = ClientTcpOpenDeadlines::from_timeouts(
        tokio::time::Instant::now(),
        open_timeouts.live,
        open_timeouts.setup,
    );
    let open_result = open_remote_stream_on_preselected_tcp_path(
        context,
        stream_id,
        spec,
        lane,
        path_index,
        open_deadlines,
        RELIABLE_STREAM_ATTACHMENT_ACCEPT_MAX_OFFSET,
    )
    .await;
    match open_result {
        Ok(opened) => Ok(opened.with_load_lease(load_lease)),
        Err(err) if !matches!(err, RuntimeError::PathOpenTimedOut) => Err(err),
        Err(RuntimeError::PathOpenTimedOut) => {
            #[cfg(feature = "lab-diagnostics")]
            lab_diagnostic(
                "reliable_stream_open_timeout",
                format_args!(
                    "stream_id={} underlay=tcp path_index={} lane={:?} live_timeout_ms={} setup_timeout_ms={}",
                    stream_id.0,
                    path_index,
                    lane,
                    open_timeouts.live.as_millis(),
                    open_timeouts.setup.as_millis(),
                ),
            );
            Err(RuntimeError::PathOpenTimedOut)
        }
        Err(err) => Err(err),
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(in crate::runtime) struct ReliableRelayAttachOpenTimeouts {
    pub(in crate::runtime) live: Duration,
    pub(in crate::runtime) setup: Duration,
}

pub(in crate::runtime) fn reliable_relay_attach_open_timeouts(
    context: &ClientPathContext,
    key: RelayPathKey,
) -> ReliableRelayAttachOpenTimeouts {
    let snapshot = context.reliable_path_snapshot(key);
    let live = peer_pto_from_snapshot(snapshot);
    let setup = match key.underlay {
        UnderlayProtocol::Tcp => {
            // A cold lane-class actor owns carrier dial, authenticated path
            // join, and product open. A live association owns only the last.
            path_open_pto(snapshot, false).saturating_mul(path_open_serialized_exchanges(snapshot))
        }
        UnderlayProtocol::Udp => {
            // A cold QUIC attachment owns transport establishment, path
            // authentication, and product stream acceptance. Native RTT
            // evidence prices those serialized exchanges without relying on
            // periodic probes to keep a product connection prewarmed.
            path_open_pto(snapshot, context.reliable_path_rtt_is_observed(key))
                .saturating_mul(path_open_serialized_exchanges(snapshot))
        }
    };
    ReliableRelayAttachOpenTimeouts {
        live,
        setup: setup.max(live),
    }
}

pub(in crate::runtime) fn reliable_initial_open_timeout(
    context: &ClientPathContext,
    key: RelayPathKey,
    has_unattempted_alternative: bool,
) -> Duration {
    reliable_initial_open_budgets(context, key, has_unattempted_alternative).0
}

/// Freeze whole setup and remaining admission allowances from the same basis.
/// The latter can only contract a submitted attempt's alternative-start decision.
fn reliable_initial_open_budgets(
    context: &ClientPathContext,
    key: RelayPathKey,
    has_unattempted_alternative: bool,
) -> (Duration, Duration) {
    let snapshot = context.reliable_path_snapshot(key);
    let rtt_is_observed =
        key.underlay == UnderlayProtocol::Udp && context.reliable_path_rtt_is_observed(key);
    let pto = path_open_pto(snapshot, rtt_is_observed);
    let exchanges = if has_unattempted_alternative {
        path_open_serialized_exchanges(snapshot)
    } else {
        path_open_pto_multiplier(snapshot)
    };
    (pto.saturating_mul(exchanges), pto)
}

pub(in crate::runtime) async fn open_remote_stream_on_preselected_tcp_path(
    context: &ClientPathContext,
    stream_id: StreamId,
    spec: &ReliableRelayOpenSpec,
    lane: TrafficClass,
    path_index: usize,
    open_deadlines: ClientTcpOpenDeadlines,
    advertised_recv_max_offset: u64,
) -> Result<OpenedRemoteStream, RuntimeError> {
    #[cfg(feature = "lab-diagnostics")]
    lab_diagnostic(
        "reliable_stream_open_attempt",
        format_args!(
            "stream_id={} underlay=tcp path_index={} lane={:?} wait_for_accept=true tcp_paths={} udp_paths={}",
            stream_id.0,
            path_index,
            lane,
            context.tcp_paths.len(),
            context.udp_paths.len(),
        ),
    );
    let started_at = Instant::now();
    let opened = context
        .tcp_sessions
        .get(path_index)
        .ok_or(RuntimeError::NoSchedulableTcpPath)?
        .open_stream_with_deadlines_scoped(
            stream_id,
            spec.target.clone(),
            lane,
            spec.initial_demand,
            spec.return_plan(),
            open_deadlines,
            advertised_recv_max_offset,
            spec.terminal.clone(),
            spec.initial.clone(),
        )
        .await?;
    let path_instance_id = opened.carrier.path_instance_id;
    let path_metrics = opened.path_metrics;
    let open_deadline = opened.open_deadline;
    let pending = OpenedRemoteStream::from_opened_carrier(
        opened.carrier,
        path_index,
        advertised_recv_max_offset,
    );
    #[cfg(test)]
    context
        .pause_reliable_tcp_settlement_for_test(path_index)
        .await;
    tokio::time::timeout_at(
        open_deadline,
        send_open_path_metrics(pending.stream(), Some(path_metrics)),
    )
    .await
    .map_err(|_| RuntimeError::PathOpenTimedOut)??;
    let elapsed = started_at.elapsed();
    context.mark_tcp_path_reserved_open_success_for_instance(path_index, path_instance_id, elapsed);
    #[cfg(feature = "lab-diagnostics")]
    lab_diagnostic(
        "reliable_stream_open_success",
        format_args!(
            "stream_id={} underlay=tcp path_index={} lane={:?} elapsed_ms={:.3}",
            stream_id.0,
            path_index,
            lane,
            elapsed.as_secs_f64() * 1000.0,
        ),
    );
    Ok(pending)
}

pub(in crate::runtime) async fn open_remote_stream_on_udp_path(
    context: &ClientPathContext,
    stream_id: StreamId,
    spec: &ReliableRelayOpenSpec,
    lane: TrafficClass,
    path_index: usize,
) -> Result<OpenedRemoteStream, RuntimeError> {
    if context.udp_paths.get(path_index).is_none() {
        return Err(RuntimeError::NoSchedulableUdpPath);
    }
    let key = RelayPathKey {
        underlay: UnderlayProtocol::Udp,
        index: path_index,
    };
    let load_lease = context
        .reserve_relay_path_load(key, lane)
        .ok_or(RuntimeError::NoSchedulableUdpPath)?;
    let open_timeout = reliable_relay_attach_open_timeouts(context, key).setup;
    let open_deadline = tokio::time::Instant::now() + open_timeout;
    match relay_path_open_with_deadline(
        open_deadline,
        open_remote_stream_on_preselected_udp_path(
            context,
            stream_id,
            spec,
            lane,
            path_index,
            open_deadline,
            RELIABLE_STREAM_ATTACHMENT_ACCEPT_MAX_OFFSET,
        ),
    )
    .await
    {
        Ok(opened) => Ok(opened.with_load_lease(load_lease)),
        Err(err) => Err(err),
    }
}

/// Selects the concrete carrier open transaction after attachment policy has
/// chosen an exact path. Retry and membership decisions remain with the caller.
pub(in crate::runtime) async fn open_remote_stream_for_relay_path(
    context: &ClientPathContext,
    stream_id: StreamId,
    spec: &ReliableRelayOpenSpec,
    lane: TrafficClass,
    key: RelayPathKey,
) -> Result<OpenedRemoteStream, RuntimeError> {
    let opening = async {
        match key.underlay {
            UnderlayProtocol::Tcp => {
                open_remote_stream_on_path(context, stream_id, spec, lane, key.index).await
            }
            UnderlayProtocol::Udp => {
                open_remote_stream_on_udp_path(context, stream_id, spec, lane, key.index).await
            }
        }
    };
    // This scope is owned outside both transport and outer attempt deadlines.
    // A deadline may drop a raw accepted result, but not its routed RESET.
    tokio::pin!(opening);
    match &spec.terminal {
        Some(terminal) => terminal.complete(opening.as_mut()).await,
        None => opening.await,
    }
}

pub(in crate::runtime) async fn relay_path_open_with_deadline<T, F>(
    open_deadline: tokio::time::Instant,
    open: F,
) -> Result<T, RuntimeError>
where
    F: std::future::Future<Output = Result<T, RuntimeError>>,
{
    match tokio::time::timeout_at(open_deadline, open).await {
        Ok(result) => result,
        Err(_) => Err(RuntimeError::PathOpenTimedOut),
    }
}

pub(in crate::runtime) async fn open_remote_stream_on_preselected_udp_path(
    context: &ClientPathContext,
    stream_id: StreamId,
    spec: &ReliableRelayOpenSpec,
    lane: TrafficClass,
    path_index: usize,
    open_deadline: tokio::time::Instant,
    advertised_recv_max_offset: u64,
) -> Result<OpenedRemoteStream, RuntimeError> {
    #[cfg(feature = "lab-diagnostics")]
    lab_diagnostic(
        "reliable_stream_open_attempt",
        format_args!(
            "stream_id={} underlay=udp path_index={} lane={:?} wait_for_accept=true tcp_paths={} udp_paths={}",
            stream_id.0,
            path_index,
            lane,
            context.tcp_paths.len(),
            context.udp_paths.len(),
        ),
    );
    let started_at = Instant::now();
    let carrier = context
        .udp_sessions
        .get(path_index)
        .ok_or(RuntimeError::NoSchedulableUdpPath)?
        .open_stream_scoped(
            stream_id,
            spec.target.clone(),
            lane,
            spec.initial_demand,
            spec.return_plan(),
            open_deadline,
            advertised_recv_max_offset,
            spec.terminal.clone(),
            spec.initial.clone(),
        )
        .await?;
    // The handle has already atomically committed this exact carrier owner.
    let path_instance_id = carrier.path_instance_id;
    let pending =
        OpenedRemoteStream::from_opened_carrier(carrier, path_index, advertised_recv_max_offset);
    let elapsed = started_at.elapsed();
    let _ = context.mark_udp_stream_reserved_open_success_for_instance(
        path_index,
        path_instance_id,
        elapsed,
        true,
    );
    send_open_path_metrics(
        pending.stream(),
        context.relay_path_metrics(UnderlayProtocol::Udp, path_index),
    )
    .await?;
    #[cfg(feature = "lab-diagnostics")]
    lab_diagnostic(
        "reliable_stream_open_success",
        format_args!(
            "stream_id={} underlay=udp path_index={} lane={:?} wait_for_accept=true elapsed_ms={:.3}",
            stream_id.0,
            path_index,
            lane,
            elapsed.as_secs_f64() * 1000.0,
        ),
    );
    Ok(pending)
}

async fn send_open_path_metrics(
    stream: &ReliablePathStream,
    metrics: Option<PathMetrics>,
) -> Result<(), RuntimeError> {
    let Some(metrics) = metrics else {
        return Ok(());
    };
    stream.try_enqueue_request_control_frame(Frame::PathMetrics { metrics })
}

pub(in crate::runtime) fn stream_open_error_is_path_retryable(err: &RuntimeError) -> bool {
    matches!(
        err,
        RuntimeError::Io(_)
            | RuntimeError::Tcp(_)
            | RuntimeError::Encrypted(_)
            | RuntimeError::Auth(_)
            | RuntimeError::RemotePathClosed(_)
            | RuntimeError::ReliablePathSessionClosed
            | RuntimeError::PathHeartbeatTimeout
            | RuntimeError::PathOpenTimedOut
            | RuntimeError::Protocol(_)
    )
}

pub(in crate::runtime) fn udp_stream_open_error_is_path_retryable(err: &RuntimeError) -> bool {
    if client_udp_error_disposition(err) == ClientUdpErrorDisposition::Session {
        return false;
    }
    matches!(
        err,
        RuntimeError::Io(_)
            | RuntimeError::Udp(_)
            | RuntimeError::QuicCarrier(_)
            | RuntimeError::Auth(_)
            | RuntimeError::RemotePathClosed(_)
            | RuntimeError::ReliablePathSessionClosed
            | RuntimeError::ReliablePathRetired
            | RuntimeError::PathHeartbeatTimeout
            | RuntimeError::PathOpenTimedOut
            | RuntimeError::Protocol(_)
    )
}

/// Classifies retryability beside the concrete TCP and QUIC open contracts.
pub(in crate::runtime) fn relay_path_open_error_is_retryable(
    underlay: UnderlayProtocol,
    err: &RuntimeError,
) -> bool {
    match underlay {
        UnderlayProtocol::Tcp => stream_open_error_is_path_retryable(err),
        UnderlayProtocol::Udp => udp_stream_open_error_is_path_retryable(err),
    }
}

pub(in crate::runtime) fn no_schedulable_reliable_path_error(
    context: &ClientPathContext,
) -> RuntimeError {
    if !context.tcp_paths.is_empty() && !context.udp_paths.is_empty() {
        RuntimeError::NoSchedulableReliablePath
    } else if !context.tcp_paths.is_empty() {
        RuntimeError::NoSchedulableTcpPath
    } else {
        RuntimeError::NoSchedulableUdpPath
    }
}

#[cfg(test)]
#[path = "tests_open.rs"]
mod tests;
