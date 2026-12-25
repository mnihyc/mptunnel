//! One existing edge task owns Product state, configured routes and admission.
//! Native operations live in routes, never in a packet's borrowing waiter.

use super::*;
use crate::runtime::datagram::feedback::{FeedbackBatch, feedback_range_limit};
use crate::runtime::datagram::owned_payload::{DatagramPayloadBudget, DatagramPayloadLease};
use crate::runtime::datagram::owned_routes::{
    OwnedDatagramRoutes, OwnedRouteEvent, OwnedRouteSource, OwnedRouteToken, OwnedRouteWrite,
    OwnedWriteKind,
};
use crate::runtime::path::received::{ReceivedDatagram as DecodedDatagram, ReceivedPathFrame};
use crate::runtime::ready_queue::{ReadyKey, ReadyMembership, ReadyQueue};
use std::collections::VecDeque;
use std::sync::Arc;
use tokio::sync::mpsc;
use tokio::time::Instant;

type Key = (u64, u64);

/// This metadata lives only as long as the pending identity. Its
/// membership cancels synchronously on ACK, expiry, eviction or teardown.
pub(super) struct RequestCheck {
    choice: crate::runtime::datagram::policy::RecoveryChoice<RelayPathKey>,
    membership: ReadyMembership<Key>,
    _ready: Arc<ReadyQueue<Key>>,
}

pub(in crate::runtime) enum OwnerEvent {
    Progress,
    RequestFinished(Result<DatagramClientSendOutcome, RuntimeError>),
    Terminal(RuntimeError),
}
struct Attempt {
    token: OwnedRouteToken,
    // Reservation transfers intact to the row. Only the logical wait stays here.
    send: Option<(DatagramPathSend, Arc<DatagramPayloadLease>)>,
    feedback_by: Option<Instant>,
}
struct Active {
    key: Key,
    initial: bool,
    candidates: VecDeque<RelayPathKey>,
    attempt: Option<Attempt>,
    possible: bool,
    acknowledged: bool,
    local_refusal: bool,
    last_error: Option<RuntimeError>,
    payload_bytes: usize,
    traffic: TrafficClass,
    expires_at: Instant,
}
enum Standby {
    Dormant,
    Preparing(Preparation),
    Complete,
}
struct Preparation {
    flow: DatagramFlowId,
    origin: RelayPathKey,
    fallback: Option<RelayPathKey>,
    traffic: TrafficClass,
    ranked: bool,
    codec: crate::protocol::codec::CodecLimits,
    control_bytes: usize,
    candidates: VecDeque<RelayPathKey>,
    attempt: Option<BindAttempt>,
}
struct BindAttempt {
    token: OwnedRouteToken,
    deadline: Instant,
    started: bool,
    created: bool,
}
struct Delivery {
    source: OwnedRouteSource,
    data: DecodedDatagram,
    identity: DatagramPayloadIdentity,
}
#[derive(Default)]
struct Controls {
    source: Option<OwnedRouteSource>,
    feedback: FeedbackBatch,
    close: bool,
    control_was_last: bool,
}

pub(in crate::runtime) struct OwnedDatagramAssociation {
    // Native owners are destroyed before Product state and payload budgets.
    routes: Option<OwnedDatagramRoutes>,
    core: DatagramClientAssociation,
    target: TargetAddr,
    budget: DatagramPayloadBudget,
    active: Option<Active>,
    // No queue allocation or polling outside outstanding comparisons.
    checks: std::sync::Weak<ReadyQueue<Key>>,
    standby: Standby,
    #[cfg(test)]
    standby_disabled_for_test: bool,
    // Only missed service in this flow, keyed by configured TCP slot.
    unanswered: BTreeMap<usize, crate::runtime::path::proof::PeerProbeWindow>,
    controls: BTreeMap<(u8, usize), Controls>,
    control_cursor: Option<(u8, usize)>,
    responses: BTreeMap<u64, Delivery>,
    response_expirations: BTreeSet<(Instant, u64)>,
    next_response_order: u64,
    response_ids: BTreeMap<Key, DatagramPayloadIdentity>,
    selected: Option<(u64, Delivery)>,
    // One required reply, sharing the released actor's global selected-frame
    // allowance. DATA remains charged to its original Q until publication.
    selected_pong: Option<(OwnedRouteSource, u64)>,
    closing: bool,
    close_error: Option<RuntimeError>,
}
impl OwnedDatagramAssociation {
    pub(in crate::runtime) fn new(core: DatagramClientAssociation, target: TargetAddr) -> Self {
        let budget = DatagramPayloadBudget::new(core.context.mux_limits);
        Self {
            routes: None,
            core,
            target,
            budget,
            active: None,
            checks: Default::default(),
            standby: Standby::Dormant,
            #[cfg(test)]
            standby_disabled_for_test: false,
            unanswered: BTreeMap::new(),
            controls: BTreeMap::new(),
            control_cursor: None,
            responses: BTreeMap::new(),
            response_expirations: BTreeSet::new(),
            next_response_order: 0,
            response_ids: BTreeMap::new(),
            selected: None,
            selected_pong: None,
            closing: false,
            close_error: None,
        }
    }
    pub(in crate::runtime) fn can_start(&self) -> bool {
        !self.closing && self.active.is_none()
    }
    fn ranked(&mut self, bytes: usize, ttl: u32, traffic: TrafficClass) -> VecDeque<RelayPathKey> {
        self.ranked_for_purpose(bytes, ttl, traffic, DatagramRoutePurpose::Payload)
    }
    fn ranked_for_purpose(
        &mut self,
        bytes: usize,
        ttl: u32,
        traffic: TrafficClass,
        purpose: DatagramRoutePurpose,
    ) -> VecDeque<RelayPathKey> {
        self.ranked_candidates(bytes, ttl, traffic, purpose)
            .into_iter()
            .map(|c| c.key)
            .collect()
    }
    fn ranked_candidates(
        &mut self,
        bytes: usize,
        ttl: u32,
        traffic: TrafficClass,
        purpose: DatagramRoutePurpose,
    ) -> Vec<DatagramUnderlayCandidate> {
        let routes = &self.routes;
        let mut choices = self.core.ranked_underlay_candidates_for_purpose(
            bytes,
            ttl,
            traffic,
            Some(&|index| {
                routes.as_ref().is_some_and(|r| {
                    r.has_open(RelayPathKey {
                        underlay: UnderlayProtocol::Udp,
                        index,
                    })
                })
            }),
            purpose,
        );
        if matches!(purpose, DatagramRoutePurpose::Payload) && !self.unanswered.is_empty() {
            let now = Instant::now();
            let health = self
                .core
                .context
                .health()
                .lock()
                .expect("client path health lock");
            self.unanswered.retain(|&index, check| {
                health
                    .path_record(RelayPathKey {
                        underlay: UnderlayProtocol::Tcp,
                        index,
                    })
                    .is_some_and(|p| {
                        p.path_instance_id() == Some(check.instance)
                            && check.unanswered(p.last_peer_round_trip(), now)
                    })
            });
            drop(health);
            if !self.unanswered.is_empty() {
                choices
                    .sort_by_key(|c| (c.backup, c.expensive, !c.live_carrier, self.delayed(c.key)));
            }
        }
        choices
    }

    fn delayed(&self, path: RelayPathKey) -> bool {
        path.underlay == UnderlayProtocol::Tcp && self.unanswered.contains_key(&path.index)
    }

    fn check_unpaid_tcp(
        &mut self,
        path: RelayPathKey,
        id: crate::model::path::CarrierPathInstanceId,
        expires_at: Instant,
    ) {
        let now = Instant::now();
        if path.underlay != UnderlayProtocol::Tcp
            || self
                .unanswered
                .get(&path.index)
                .is_some_and(|q| q.instance == id && now < q.until)
        {
            return;
        }
        let ctx = &self.core.context;
        let Some(snapshot) = ctx.reliable_path_snapshot(path) else {
            return;
        };
        let Some(price) =
            crate::model::timing::DatagramResponsePrice::measured(snapshot.peer_timing())
        else {
            return;
        };
        if let Some(window) = ctx.tcp_sessions[path.index].check_peer_service(id, price.opportunity)
        {
            let limit = ctx
                .mux_limits
                .tcp_path_heartbeat_interval
                .saturating_add(ctx.mux_limits.tcp_path_heartbeat_timeout);
            self.unanswered
                .insert(path.index, window.for_missed_feedback(expires_at, limit));
        }
    }

    /// At most one incoming request is selected outside the original ingress
    /// mailbox. Returning a result here starts no borrowing native operation.
    pub(in crate::runtime) fn start(
        &mut self,
        payload: Bytes,
        expires_at: Instant,
        traffic: TrafficClass,
    ) -> Result<Option<DatagramClientSendOutcome>, RuntimeError> {
        assert!(self.can_start(), "one active request sequence");
        if expires_at <= Instant::now() {
            return Ok(Some(DatagramClientSendOutcome::Expired));
        }
        self.core.context.ensure_session_active()?;
        self.core.prune_pending(Instant::now());
        let previous = self.core.product_flows.first().map(|f| f.flow_id);
        let (flow, id, counter) = self.core.allocate_product_datagram(self.target.clone())?;
        if previous.is_some_and(|previous| previous != flow) {
            let lease = self
                .routes
                .as_mut()
                .and_then(OwnedDatagramRoutes::take_flow_lease)
                .expect("existing owned Product lease");
            self.routes = None;
            self.standby = Standby::Dormant;
            self.unanswered.clear();
            self.clear_received();
            self.controls.clear();
            self.core.product_flows[0]._session_product_flow = Some(lease);
        }
        if self.routes.is_none() {
            let lease = self.core.product_flows[0]
                ._session_product_flow
                .take()
                .expect("already admitted Product lease");
            self.routes = Some(OwnedDatagramRoutes::new(
                self.core.context.clone(),
                flow,
                self.target.clone(),
                lease,
            )?);
        }
        counter.record_datagram_to_peer(payload.len() as u64);
        let bytes = payload.len();
        let candidates = self.ranked(bytes, datagram_remaining_ttl_ms(expires_at), traffic);
        let key = (flow.0, id.0);
        if !self.core.retain_owned_pending(
            flow,
            id,
            PendingProductDatagram {
                target: self.target.clone(),
                payload,
                traffic_class: traffic,
                expires_at,
                retry_at: expires_at,
                observation: RetryObservation::default(),
                attempted_paths: Vec::new(),
                emissions: 0,
                custody: None,
            },
            &self.budget,
        ) {
            return Ok(Some(DatagramClientSendOutcome::Discarded));
        }
        self.active = Some(Active {
            key,
            initial: true,
            candidates,
            attempt: None,
            possible: false,
            acknowledged: false,
            local_refusal: false,
            last_error: None,
            payload_bytes: bytes,
            traffic,
            expires_at,
        });
        Ok(None)
    }
    /// Evaluate only the two highest-ranked unattempted alternatives. This
    /// check is optional and cannot change live/cold or operator tiers.
    fn verify_alternative(
        &mut self,
        key: Key,
        choices: &mut [DatagramUnderlayCandidate],
        expires: Instant,
        observation: RetryObservation,
    ) -> bool {
        use crate::runtime::datagram::policy::{RecoveryChoice, check_budget};
        let [a, b, ..] = choices else { return false };
        if self.delayed(a.key) || self.delayed(b.key) {
            return false;
        }
        if !a.live_carrier || !b.live_carrier || (a.backup, a.expensive) != (b.backup, b.expensive)
        {
            return false;
        }
        let now = Instant::now();
        if let RetryObservation::Checking(pending) = observation {
            let check = pending.choice;
            let pair = [a.key, b.key];
            if !pair.contains(&check.tested) || !pair.contains(&check.other) {
                return false;
            }
            let health = self
                .core
                .context
                .health()
                .lock()
                .expect("client path health lock");
            let Some(record) = health.path_record(check.tested).filter(|record| {
                record.path_instance_id() == Some(check.proof.instance)
                    && record.can_open_on_current_carrier(now.into_std())
            }) else {
                return false;
            };
            let confirmed = check.proof.confirmed(record.last_peer_round_trip(), now);
            if !confirmed && now < check.proof.until {
                // An independent route failure can force ordinary selection.
                return false;
            }
            let preferred = if confirmed { check.tested } else { check.other };
            if preferred == b.key {
                choices.swap(0, 1)
            }
            #[cfg(feature = "lab-diagnostics")]
            crate::lab_diagnostics::lab_diagnostic(
                "datagram_verification",
                format_args!(
                    "role_key=request id={} verified={} path={} cost_us={}",
                    key.1,
                    confirmed,
                    check.tested.index,
                    now.duration_since(check.proof.since).as_micros()
                ),
            );
            return false;
        }
        let remaining = expires.saturating_duration_since(now);
        let Some(left) = self.core.context.reliable_path_snapshot(a.key) else {
            return false;
        };
        let Some(right) = self.core.context.reliable_path_snapshot(b.key) else {
            return false;
        };
        let Some((i, budget)) = check_budget(
            (a.key.underlay, left.peer_timing()),
            (b.key.underlay, right.peer_timing()),
            remaining,
        ) else {
            return false;
        };
        let (tested, other) = if i == 0 {
            (a.key, b.key)
        } else {
            (b.key, a.key)
        };
        let Some(handle) = self.core.context.tcp_sessions.get(tested.index) else {
            return false;
        };
        let Some(id) = handle.connection_instance_id() else {
            return false;
        };
        let Some(proof) = handle.check_peer_service(id, budget) else {
            return false;
        };
        let choice = RecoveryChoice {
            tested,
            other,
            proof,
            answer: handle.service_confirmation(proof),
        };
        self.watch_check(key, choice, expires);
        true
    }

    fn watch_check(
        &mut self,
        key: Key,
        choice: crate::runtime::datagram::policy::RecoveryChoice<RelayPathKey>,
        expires: Instant,
    ) {
        let ready = self.checks.upgrade().unwrap_or_else(|| {
            let queue = Arc::new(ReadyQueue::default());
            self.checks = Arc::downgrade(&queue);
            queue
        });
        let until = choice.proof.until.min(expires);
        self.core
            .pending
            .get_mut(&key)
            .expect("retained replay")
            .observation = RetryObservation::Checking(Box::new(RequestCheck {
            choice,
            membership: ready.insert(key),
            _ready: ready,
        }));
        self.core.set_pending_retry_at(key, until);
    }

    fn check_step(&mut self, key: Arc<ReadyKey<Key>>) -> OwnerEvent {
        let now = Instant::now();
        if let Some(entry) = self.core.pending.get_mut(&key.key())
            && let RetryObservation::Checking(check) = &mut entry.observation
            && check.membership.matches(&key)
            && now < entry.expires_at
            && now < entry.retry_at
            && check.choice.ready(now, key.clone().into())
        {
            self.core.set_pending_retry_at(key.key(), now);
        }
        OwnerEvent::Progress
    }

    fn begin_due_retry(&mut self) {
        if !self.can_start() {
            return;
        }
        let now = Instant::now();
        self.core.prune_pending(now);
        let Some(key) = self.core.next_due_pending_key(now) else {
            return;
        };
        let pending = self
            .core
            .pending
            .get_mut(&key)
            .expect("selected retained replay");
        let observation = std::mem::take(&mut pending.observation);
        let (expires_at, bytes, traffic, attempted, possible) = (
            pending.expires_at,
            pending.payload.len(),
            pending.traffic_class,
            pending.attempted_paths.clone(),
            pending.emissions > 0,
        );
        self.core.set_pending_retry_at(key, expires_at);
        if self.core.pending[&key].emissions >= MAX_DATAGRAM_EMISSIONS {
            return;
        }
        if possible
            && let RetryObservation::FirstTcp(id) = observation
            && let Some(&path) = attempted.last()
        {
            self.check_unpaid_tcp(path, id, expires_at);
        }
        let mut choices = self.ranked_candidates(
            bytes,
            datagram_remaining_ttl_ms(expires_at),
            traffic,
            DatagramRoutePurpose::Payload,
        );
        choices.retain(|c| !attempted.contains(&c.key));
        if possible && self.verify_alternative(key, &mut choices, expires_at, observation) {
            return;
        }
        let candidates = choices.into_iter().map(|c| c.key).collect();
        self.active = Some(Active {
            key,
            initial: false,
            candidates,
            attempt: None,
            possible,
            acknowledged: false,
            local_refusal: false,
            last_error: None,
            payload_bytes: bytes,
            traffic,
            expires_at,
        });
    }
    fn finish(&mut self, result: Result<DatagramClientSendOutcome, RuntimeError>) -> OwnerEvent {
        let active = self.active.take().expect("active request");
        if active.initial {
            OwnerEvent::RequestFinished(result)
        } else {
            OwnerEvent::Progress
        }
    }
    fn exhausted(&mut self) -> OwnerEvent {
        let active = self.active.as_ref().expect("active request");
        let key = active.key;
        let possible = active.possible
            || active.acknowledged
            || self.core.pending.get(&key).is_some_and(|p| p.emissions > 0);
        let result = if active.acknowledged {
            Ok(DatagramClientSendOutcome::Submitted)
        } else if possible {
            Ok(DatagramClientSendOutcome::EmissionUncertain)
        } else if active.expires_at <= Instant::now() {
            Ok(DatagramClientSendOutcome::Expired)
        } else if active.local_refusal || !self.core.pending.contains_key(&key) {
            Ok(DatagramClientSendOutcome::Discarded)
        } else {
            Err(self
                .active
                .as_mut()
                .unwrap()
                .last_error
                .take()
                .unwrap_or(RuntimeError::NoDatagramPath))
        };
        if !possible {
            self.core.remove_pending(key);
        }
        self.finish(result)
    }
    fn feedback_wait(
        context: &ClientPathContext,
        source: &OwnedRouteSource,
        expires: Instant,
        first: bool,
    ) -> Duration {
        let ttl = datagram_remaining_ttl_ms(expires);
        let wait = source
            .evidence
            .as_ref()
            .map(|e| e.response_timeout(context, source.token.key().index, ttl))
            .unwrap_or(Duration::from_millis(u64::from(ttl)));
        if first {
            datagram_feedback_retry_budget(wait, ttl, true)
        } else {
            wait
        }
    }

    /// The native route still owns the job, its charge and its terminal
    /// receipt. A missed opportunity releases only the association turn.
    fn release_turn(&mut self, deadline: Instant) -> Option<OwnerEvent> {
        let active = self.active.as_ref()?;
        if active.acknowledged {
            return Some(self.finish(Ok(DatagramClientSendOutcome::Submitted)));
        }
        let now = Instant::now();
        if now < deadline {
            return None;
        }
        let key = active.key;
        if self
            .core
            .pending
            .get(&key)
            .is_some_and(|p| p.emissions < MAX_DATAGRAM_EMISSIONS)
        {
            self.core.set_pending_retry_at(key, now);
        }
        Some(self.finish(Ok(DatagramClientSendOutcome::EmissionUncertain)))
    }

    /// One scheduler transition, not a loop over arbitrary configured slots.
    fn advance(&mut self) -> Option<OwnerEvent> {
        self.core.prune_pending(Instant::now());
        let active = self.active.as_ref()?;
        if let Some(attempt) = &active.attempt {
            if attempt.send.is_none() {
                return self.release_turn(attempt.feedback_by?);
            }
            if active.acknowledged
                || !self.core.pending.contains_key(&active.key)
                || active.expires_at <= Instant::now()
            {
                self.active.as_mut().unwrap().attempt = None;
                return Some(self.exhausted());
            }
            let routes = self.routes.as_mut().expect("owned flow");
            if !routes.is_usable(&attempt.token) {
                let error = Err(DatagramPathSendError::Timeout);
                self.core.settle_datagram_attempt(active.key, &error);
                self.active.as_mut().unwrap().attempt = None;
                return Some(OwnerEvent::Progress);
            }
            if !routes.can_write(&attempt.token) {
                return None;
            }
            let active = self.active.as_mut().unwrap();
            let attempt = active.attempt.as_mut().unwrap();
            let (send, custody) = attempt.send.take().unwrap();
            let path = attempt.token.key();
            // The feedback sample includes local serialization. Give a bound
            // TCP payload that same opportunity starting at handoff. A cold
            // OPEN and a sole first attempt keep their native settlement wait.
            if path.underlay == UnderlayProtocol::Tcp
                && (send.has_unattempted_alternative || !active.initial)
                && let Some(source) = routes.source(path)
                && source.evidence.as_ref().is_some_and(|e| e.is_bound())
            {
                let wait = Self::feedback_wait(
                    &self.core.context,
                    &source,
                    send.product_deadline,
                    active.initial,
                );
                attempt.feedback_by = Some((Instant::now() + wait).min(send.product_deadline));
            }
            if !send.allow_rtt_sample {
                routes.invalidate_sample(send.flow_id, send.datagram_id);
            }
            if let Some(control) = self.controls.get_mut(&Self::position(attempt.token.key())) {
                control.control_was_last = false;
            }
            let work = OwnedRouteWrite::Payload { send, custody };
            match routes.start_write(&attempt.token, work) {
                Ok(()) => {}
                Err(crate::runtime::datagram::owned_routes::StartOwnedRouteWriteError::Busy(
                    work,
                )) => {
                    let OwnedRouteWrite::Payload { send, custody } = work else {
                        unreachable!()
                    };
                    attempt.send = Some((send, custody));
                    attempt.feedback_by = None;
                    return None;
                }
                Err(error) => {
                    let error=match error {
                        crate::runtime::datagram::owned_routes::StartOwnedRouteWriteError::Retired(_)=>RuntimeError::ReliablePathRetired,
                        crate::runtime::datagram::owned_routes::StartOwnedRouteWriteError::Invalid(_,error)=>error,
                        crate::runtime::datagram::owned_routes::StartOwnedRouteWriteError::Busy(_)=>unreachable!(),
                    };
                    let key = self.active.as_ref().unwrap().key;
                    self.core
                        .settle_datagram_attempt(key, &Err(DatagramPathSendError::Timeout));
                    let active = self.active.as_mut().unwrap();
                    active.attempt = None;
                    active.last_error = Some(error);
                }
            }
            return Some(OwnerEvent::Progress);
        }
        if active.acknowledged
            || active.expires_at <= Instant::now()
            || !self.core.pending.contains_key(&active.key)
            || self.core.pending[&active.key].emissions >= MAX_DATAGRAM_EMISSIONS
        {
            return Some(self.exhausted());
        }
        if active.candidates.is_empty() {
            return Some(self.exhausted());
        }
        // Never queue a new reservation behind an unsettled payload if
        // another candidate can take it. When all are busy, a row owns
        // the next wake. No attempts, deadlines or charges are spent here.
        let routes = self.routes.as_ref().expect("owned flow");
        let index = active
            .candidates
            .iter()
            .position(|&path| !routes.owns_payload(path))?;
        let path = self
            .active
            .as_mut()
            .unwrap()
            .candidates
            .remove(index)
            .unwrap();
        let active = self.active.as_ref().unwrap();
        let key = active.key;
        let Some(send) =
            self.core
                .reserve_datagram_attempt(key, path, !active.candidates.is_empty())
        else {
            return Some(OwnerEvent::Progress);
        };
        let custody = self.core.pending[&key]
            .custody
            .as_ref()
            .expect("owned pending custody")
            .clone();
        let acquisition = self.native_open_deadline(path, &send);
        let opened = match acquisition {
            Ok(deadline) => self
                .routes
                .as_mut()
                .unwrap()
                .ensure_open(path, deadline, send.payload.len())
                .map_err(DatagramPathSendError::runtime),
            Err(error) => Err(error),
        };
        match opened {
            Ok(token) => {
                self.active.as_mut().unwrap().attempt = Some(Attempt {
                    token,
                    send: Some((send, custody)),
                    feedback_by: None,
                })
            }
            Err(error) => {
                let result = Err(error);
                self.core.settle_datagram_attempt(key, &result);
                if let Err(error) = result {
                    self.active.as_mut().unwrap().last_error = Some(
                        datagram_path_send_error_into_runtime(error, send.payload.len()),
                    );
                }
            }
        }
        Some(OwnerEvent::Progress)
    }
    /// Preserve released QUIC acquisition policy separately from the logical
    /// OPEN/DATA handoff deadline held in `send`. Reuse an already opening row
    /// without renewing its original owned deadline.
    fn native_open_deadline(
        &self,
        path: RelayPathKey,
        send: &DatagramPathSend,
    ) -> Result<Instant, DatagramPathSendError> {
        if path.underlay == UnderlayProtocol::Tcp {
            return Ok(send.setup_deadline);
        }
        let ttl = datagram_remaining_ttl_ms(send.product_deadline);
        if ttl == 0 {
            return Err(DatagramPathSendError::Timeout);
        }
        let model = self
            .core
            .context
            .udp_path_runtime_model(path.index, ttl)
            .ok_or_else(|| DatagramPathSendError::runtime(RuntimeError::NoSchedulableUdpPath))?;
        if !model.accepts_payload(send.payload.len()) {
            return Err(DatagramPathSendError::PayloadLimitExceeded {
                limit: model.max_payload_bytes,
            });
        }
        let has_open = self
            .routes
            .as_ref()
            .is_some_and(OwnedDatagramRoutes::has_open_udp);
        let now = Instant::now();
        let timeout = crate::runtime::datagram::quic::udp_datagram_path_open_timeout(
            has_open,
            send.has_unattempted_alternative,
            model,
            ttl,
        )
        .min(send.setup_deadline.saturating_duration_since(now));
        Ok((now + timeout).min(send.setup_deadline))
    }
    fn arm_standby(&mut self, source: &OwnedRouteSource, traffic: TrafficClass) {
        #[cfg(test)]
        if self.standby_disabled_for_test {
            return;
        }
        if self.closing || !matches!(self.standby, Standby::Dormant) {
            return;
        }
        let Some(evidence) = &source.evidence else {
            return;
        };
        let (origin, flow, codec) = (source.token.key(), source.token.flow_id(), evidence.codec);
        // Arming is constant work after payload handoff. Rank the finite
        // inventory on a later owner turn; even candidate construction cannot
        // delay publishing this first request's completion.
        self.standby = Standby::Preparing(Preparation {
            flow,
            origin,
            fallback: None,
            traffic,
            ranked: false,
            codec,
            control_bytes: 0,
            candidates: VecDeque::new(),
            attempt: None,
        });
    }
    fn standby_bound(&mut self, path: RelayPathKey) {
        if let Standby::Preparing(prep) = &mut self.standby
            && prep.fallback.is_none()
            && !prep.candidates.is_empty()
        {
            // Keep only the untried portion of this finite pass. A single
            // response needs no further preparation or timer.
            prep.fallback = Some(path);
            prep.attempt = None;
            prep.ranked = false;
        } else {
            self.standby = Standby::Complete;
        }
    }

    /// The first standby gives a returning packet an alternative. After
    /// one paid emission, a choice between uncharged routes needs one more
    /// live member in the same tier. Never spend a payload on preparation.
    fn remaining_response_choices(
        &self,
        origin: RelayPathKey,
        fallback: RelayPathKey,
        choices: &mut Vec<DatagramUnderlayCandidate>,
    ) {
        let routes = self.routes.as_ref().expect("owned flow");
        let tier = |key| {
            choices
                .iter()
                .find(|c| c.key == key && c.live_carrier)
                .filter(|_| routes.has_bound(key))
                .map(|c| (c.backup, c.expensive))
        };
        let Some(tier) = tier(origin).filter(|t| Some(*t) == tier(fallback)) else {
            choices.clear();
            return;
        };
        let Standby::Preparing(prep) = &self.standby else {
            unreachable!()
        };
        choices.retain(|c| {
            c.live_carrier
                && (c.backup, c.expensive) == tier
                && c.key != origin
                && c.key != fallback
        });
        if choices.iter().any(|c| routes.has_bound(c.key)) {
            choices.clear();
            return;
        }
        let remaining: std::collections::HashSet<_> = prep.candidates.iter().copied().collect();
        choices.retain(|c| remaining.contains(&c.key));
    }

    /// One background setup transition. No payload reservation, data replay,
    /// Product flow allocation or per-packet task belongs to preparation.
    fn advance_standby(&mut self) -> bool {
        if self.closing {
            return false;
        }
        let Standby::Preparing(prep) = &self.standby else {
            return false;
        };
        let Some(flow) = self
            .core
            .product_flows
            .iter()
            .find(|flow| flow.flow_id == prep.flow)
        else {
            self.standby = Standby::Complete;
            return true;
        };
        let retained_until = flow
            .detached_since
            .map(|at| at + self.core.context.session_retention_timeout);
        if retained_until.is_some_and(|deadline| deadline <= Instant::now()) {
            if let Some(attempt) = &prep.attempt {
                let demanded = self
                    .active
                    .as_ref()
                    .and_then(|active| active.attempt.as_ref())
                    .is_some_and(|active| active.token.same_incarnation(&attempt.token));
                // Dedicated preparation loses authority at detached-flow
                // retirement. A live demand that inherited the exact operation
                // retains its own ownership; dropping standby interest cannot
                // cancel that shared establishment or renew its deadline.
                if attempt.created && !demanded {
                    self.routes.as_mut().unwrap().retire(&attempt.token);
                }
            }
            self.standby = Standby::Complete;
            return true;
        }
        if !prep.ranked {
            // Only a distinct fresh response following an earlier one
            // demonstrates continuing demand. Duplicates cannot advance it.
            if prep.fallback.is_some() && self.next_response_order <= 1 {
                return false;
            }
            let (origin, traffic, fallback) = (prep.origin, prep.traffic, prep.fallback);
            // Use the actual OPEN producer with the successful source codec.
            // Its encoded size is work for ranking, never an estimate of the
            // unknown reverse payload. Each candidate still validates OPEN
            // with its own codec/native writer at handoff.
            let bytes = match crate::protocol::codec::encode_frame(
                &Frame::OpenDatagramFlow {
                    flow_id: prep.flow,
                    target: self.target.clone(),
                },
                prep.codec,
            ) {
                Ok(encoded) => encoded.len(),
                Err(error) => {
                    crate::observability::process_event!(
                        Debug,
                        "udp_edge",
                        "standby_open_encode_failed",
                        "UDP standby OPEN encoding failed: {error}"
                    );
                    self.standby = Standby::Complete;
                    return true;
                }
            };
            // These are existing control liveness ceilings for a NEW operation,
            // not renewed permission from the initiating request's lifetime.
            let lifetime = self
                .core
                .context
                .mux_limits
                .tcp_path_heartbeat_timeout
                .max(self.core.context.mux_limits.quic_path_idle_timeout);
            let ttl = u32::try_from(lifetime.as_millis()).unwrap_or(u32::MAX);
            let mut candidates =
                self.ranked_candidates(bytes, ttl, traffic, DatagramRoutePurpose::BindControl);
            if let Some(bound) = fallback {
                self.remaining_response_choices(origin, bound, &mut candidates);
            }
            // Spread the OPEN-only standby within its operator and live tier.
            let ordinal = self.core.context.relay_path_config_ordinal(origin);
            candidates.sort_by_key(|c| {
                (
                    c.backup,
                    c.expensive,
                    !c.live_carrier,
                    c.key.underlay == origin.underlay && c.stable_order.1 == ordinal,
                )
            });
            let candidates = candidates
                .into_iter()
                .map(|c| c.key)
                .filter(|key| *key != origin)
                .collect();
            if let Standby::Preparing(prep) = &mut self.standby {
                prep.candidates = candidates;
                prep.control_bytes = bytes;
                prep.ranked = true;
            }
            return true;
        }
        if let Some(attempt) = &prep.attempt {
            let routes = self
                .routes
                .as_mut()
                .expect("retained flow owns preparation");
            if !attempt.started && routes.has_bound(attempt.token.key()) {
                self.standby_bound(attempt.token.key());
                return true;
            }
            if !routes.is_usable(&attempt.token) {
                if routes.is_current(&attempt.token) {
                    if !routes.can_retire(&attempt.token) {
                        return false;
                    }
                    routes.retire(&attempt.token);
                }
                if let Standby::Preparing(prep) = &mut self.standby {
                    prep.attempt = None;
                }
                return true;
            }
            if !attempt.started && attempt.deadline <= Instant::now() {
                let demanded = self
                    .active
                    .as_ref()
                    .and_then(|active| active.attempt.as_ref())
                    .is_some_and(|active| active.token.same_incarnation(&attempt.token));
                if attempt.created && !demanded && routes.can_retire(&attempt.token) {
                    routes.retire(&attempt.token);
                }
                if let Standby::Preparing(prep) = &mut self.standby {
                    prep.attempt = None;
                }
                return true;
            }
            if attempt.started || !routes.can_write(&attempt.token) {
                return false;
            }
            let work = OwnedRouteWrite::Bind {
                flow_id: prep.flow,
                target: self.target.clone(),
                deadline: attempt.deadline,
            };
            match routes.start_write(&attempt.token, work) {
                Ok(()) => {
                    if let Standby::Preparing(prep) = &mut self.standby {
                        prep.attempt.as_mut().unwrap().started = true;
                    }
                }
                Err(crate::runtime::datagram::owned_routes::StartOwnedRouteWriteError::Busy(_)) => {
                    return false;
                }
                Err(_) => {
                    if let Standby::Preparing(prep) = &mut self.standby {
                        prep.attempt = None;
                    }
                }
            }
            return true;
        }
        let Standby::Preparing(prep) = &mut self.standby else {
            unreachable!()
        };
        let Some(path) = prep.candidates.pop_front() else {
            self.standby = Standby::Complete;
            return true;
        };
        let bytes = prep.control_bytes;
        let has_alternative = !prep.candidates.is_empty();
        let routes = self.routes.as_ref().expect("retained flow");
        if routes.has_bound(path) {
            self.standby_bound(path);
            return true;
        }
        let now = Instant::now();
        let lifetime = match path.underlay {
            UnderlayProtocol::Tcp => self.core.context.mux_limits.tcp_path_heartbeat_timeout,
            UnderlayProtocol::Udp => self.core.context.mux_limits.quic_path_idle_timeout,
        };
        let deadline =
            retained_until.map_or(now + lifetime, |retained| (now + lifetime).min(retained));
        let lifetime = deadline.saturating_duration_since(now);
        let acquisition = match path.underlay {
            UnderlayProtocol::Tcp => {
                now + crate::runtime::datagram::tcp::tcp_datagram_path_open_timeout(
                    self.core.context.tcp_path_snapshot(path.index),
                    has_alternative,
                    lifetime,
                )
            }
            UnderlayProtocol::Udp => {
                let ttl = u32::try_from(lifetime.as_millis()).unwrap_or(u32::MAX);
                let Some(model) = self.core.context.udp_path_runtime_model(path.index, ttl) else {
                    return true;
                };
                now + crate::runtime::datagram::quic::udp_datagram_path_open_timeout(
                    routes.has_open_udp(),
                    has_alternative,
                    model,
                    ttl,
                )
            }
        }
        .min(deadline);
        let created = !self.routes.as_ref().unwrap().has_route(path);
        if let Ok(token) = self
            .routes
            .as_mut()
            .unwrap()
            .ensure_open(path, acquisition, bytes)
            && let Standby::Preparing(prep) = &mut self.standby
        {
            prep.attempt = Some(BindAttempt {
                token,
                deadline,
                started: false,
                created,
            });
        }
        true
    }
    fn position(key: RelayPathKey) -> (u8, usize) {
        (
            if key.underlay == UnderlayProtocol::Tcp {
                0
            } else {
                1
            },
            key.index,
        )
    }
    fn live_flow(&self, source: &OwnedRouteSource) -> bool {
        self.routes
            .as_ref()
            .is_some_and(|r| r.owns_flow(&source.token))
            && self
                .core
                .product_flows
                .iter()
                .any(|f| f.flow_id == source.token.flow_id())
    }
    fn current(&self, source: &OwnedRouteSource) -> bool {
        self.routes
            .as_ref()
            .is_some_and(|r| r.is_usable(&source.token))
    }
    fn accept_feedback(
        &mut self,
        source: &OwnedRouteSource,
        id: DatagramId,
    ) -> Result<(), RuntimeError> {
        if !self.current(source) {
            return Ok(());
        }
        let Some(evidence) = source.evidence.as_ref() else {
            return Ok(());
        };
        let limit = feedback_range_limit(evidence.codec);
        let control = self
            .controls
            .entry(Self::position(source.token.key()))
            .or_default();
        control.source = Some(source.clone());
        control.feedback.record(id, limit, Instant::now())
    }
    fn drive_control(&mut self, flush: &mut Option<Instant>) -> bool {
        use std::ops::Bound::{Excluded, Unbounded};
        let next = self
            .control_cursor
            .and_then(|last| {
                self.controls
                    .range((Excluded(last), Unbounded))
                    .next()
                    .map(|(k, _)| *k)
            })
            .or_else(|| self.controls.first_key_value().map(|(k, _)| *k));
        let Some(position) = next else {
            return false;
        };
        self.control_cursor = Some(position);
        let control = self.controls.get_mut(&position).unwrap();
        let Some(source) = control.source.as_ref() else {
            self.controls.remove(&position);
            return false;
        };
        let Some(routes) = self.routes.as_mut() else {
            return false;
        };
        if !routes.is_current(&source.token) {
            self.controls.remove(&position);
            return false;
        }
        // A blocked route owns its actual capacity wake. Never arm a
        // past timer while the route is finishing an earlier write.
        let now = Instant::now();
        control.feedback.promote_due(now);
        if let Some(at) = control.feedback.deadline() {
            *flush = Some(flush.map_or(at, |old| old.min(at)));
        }
        if !routes.can_write(&source.token) {
            return false;
        }
        if control.control_was_last
            && self
                .active
                .as_ref()
                .and_then(|a| a.attempt.as_ref())
                .is_some_and(|a| a.send.is_some() && a.token.same_incarnation(&source.token))
        {
            return false;
        }
        let frame = if control.close {
            control.close = false;
            control.feedback = FeedbackBatch::default();
            Frame::DatagramClose {
                flow_id: source.token.flow_id(),
            }
        } else if self
            .selected_pong
            .as_ref()
            .is_some_and(|(pending, _)| pending.token.same_incarnation(&source.token))
        {
            let (_, nonce) = self.selected_pong.take().unwrap();
            Frame::Pong { nonce }
        } else if control.feedback.ready() {
            Frame::DatagramFeedback {
                flow_id: source.token.flow_id(),
                received: control.feedback.take(now),
            }
        } else {
            return false;
        };
        control.control_was_last = true;
        let lifetime = match source.token.key().underlay {
            UnderlayProtocol::Tcp => self.core.context.mux_limits.tcp_path_heartbeat_timeout,
            UnderlayProtocol::Udp => self.core.context.mux_limits.quic_path_idle_timeout,
        };
        // No await between availability and handoff; control consumes one
        // immutable native snapshot while the accumulator can accept later IDs.
        let _ = routes.start_write(
            &source.token,
            OwnedRouteWrite::Control {
                frame,
                deadline: Instant::now() + lifetime,
            },
        );
        true
    }
    fn route_failed(&mut self, source: &OwnedRouteSource, error: &RuntimeError) {
        if !self
            .routes
            .as_ref()
            .is_some_and(|r| r.is_current(&source.token))
        {
            return;
        }
        let key = source.token.key();
        if key.underlay == UnderlayProtocol::Tcp {
            self.unanswered.remove(&key.index);
        }
        let disposition = client_udp_error_disposition(error);
        self.routes
            .as_mut()
            .unwrap()
            .settle_error(source, disposition);
        if key.underlay == UnderlayProtocol::Udp
            && disposition == ClientUdpErrorDisposition::CarrierLifetime
            && let Some(udp) = &mut self.core.udp
        {
            let ttl = self
                .active
                .as_ref()
                .map(|a| datagram_remaining_ttl_ms(a.expires_at))
                .unwrap_or(u32::MAX);
            udp.suppress_path_after_carrier_failure(
                key.index,
                crate::model::timing::default_transport_pto(),
                ttl,
            );
        }
        if self.routes.as_ref().unwrap().can_retire(&source.token) {
            self.routes.as_mut().unwrap().retire(&source.token);
        }
        self.controls.remove(&Self::position(key));
        if self
            .selected_pong
            .as_ref()
            .is_some_and(|(pending, _)| pending.token.same_incarnation(&source.token))
        {
            self.selected_pong = None;
        }
        // Eager retry scheduling uses the existing MAX2 condition. The current
        // Started attempt remains conservative until its own settlement.
        if let Some(active) = &mut self.active
            && active
                .attempt
                .as_ref()
                .is_some_and(|a| a.token.same_incarnation(&source.token) && a.send.is_some())
        {
            self.core
                .settle_datagram_attempt(active.key, &Err(DatagramPathSendError::Timeout));
            active.attempt = None;
        }
        self.core.schedule_reinjection_after_path_failure(key);
        self.refresh_detached();
    }
    fn refresh_detached(&mut self) {
        if let Some(flow) = self.core.product_flows.first_mut() {
            let attached = self.routes.as_ref().is_some_and(|routes| {
                self.controls
                    .values()
                    .filter_map(|c| c.source.as_ref())
                    .any(|s| routes.has_bound(s.token.key()))
            });
            if attached {
                flow.detached_since = None;
            } else if flow.detached_since.is_none() {
                flow.detached_since = Some(Instant::now());
            }
        }
    }
    fn route_event(&mut self, event: OwnedRouteEvent) -> OwnerEvent {
        match event {
            OwnedRouteEvent::Opened { source } => {
                self.controls.insert(
                    Self::position(source.token.key()),
                    Controls {
                        source: Some(source),
                        ..Controls::default()
                    },
                );
                self.refresh_detached();
            }
            OwnedRouteEvent::OpenFailed { token, error } => {
                // Shared-session loss is terminal even when the only native
                // operation belongs to background preparation, not a request.
                if client_udp_error_disposition(&error) == ClientUdpErrorDisposition::Session {
                    self.routes.as_mut().unwrap().retire(&token);
                    self.refresh_detached();
                    return OwnerEvent::Terminal(error);
                }
                let mut terminal = None;
                if let Some(active) = self.active.as_mut()
                    && active
                        .attempt
                        .as_ref()
                        .is_some_and(|a| a.token.same_incarnation(&token))
                {
                    self.core
                        .settle_datagram_attempt(active.key, &Err(DatagramPathSendError::Timeout));
                    active.attempt = None;
                    if datagram_underlay_error_is_retryable(&error)
                        || matches!(
                            error,
                            RuntimeError::Datagram(DatagramError::PayloadTooLarge { .. })
                        )
                    {
                        active.last_error = Some(error);
                    } else {
                        terminal = Some(error);
                    }
                }
                self.routes.as_mut().unwrap().retire(&token);
                self.refresh_detached();
                if let Some(error) = terminal {
                    let key = self.active.as_ref().unwrap().key;
                    self.core.remove_pending_if_unemitted(key);
                    return self.finish(Err(error));
                }
            }
            OwnedRouteEvent::Settled { token } => {
                if self.routes.as_ref().unwrap().can_retire(&token) {
                    self.routes.as_mut().unwrap().retire(&token);
                }
            }
            OwnedRouteEvent::SessionClosed(error) => return OwnerEvent::Terminal(error),
            OwnedRouteEvent::WriteFinished {
                source,
                kind,
                result,
                writer_retired,
            } => {
                if self.closing && kind == OwnedWriteKind::Control {
                    if let Err(error) = result
                        && self.close_error.is_none()
                    {
                        self.close_error = Some(datagram_path_send_error_into_runtime(error, 0));
                    }
                    self.routes.as_mut().unwrap().retire(&source.token);
                    self.controls.remove(&Self::position(source.token.key()));
                    return OwnerEvent::Progress;
                }
                let key = source.token.key();
                if kind == OwnedWriteKind::Bind {
                    let matching = matches!(&self.standby,Standby::Preparing(prep) if prep.attempt.as_ref().is_some_and(|attempt|attempt.token.same_incarnation(&source.token)));
                    match result {
                        Ok(()) => {
                            let routes = self.routes.as_ref().unwrap();
                            let usable = !writer_retired
                                && routes.is_usable(&source.token)
                                && routes.has_bound(source.token.key());
                            if usable {
                                self.core.mark_flow_attached(source.token.flow_id());
                                if matching {
                                    self.standby_bound(source.token.key());
                                }
                            } else {
                                // OPEN completion cannot resurrect the reader
                                // that failed while its retained writer waited.
                                // In particular, never clear detached_since:
                                // the original retention deadline still owns it.
                                if routes.can_retire(&source.token) {
                                    self.routes.as_mut().unwrap().retire(&source.token);
                                }
                                if matching && let Standby::Preparing(prep) = &mut self.standby {
                                    prep.attempt.as_mut().unwrap().started = false;
                                }
                            }
                        }
                        Err(error) => {
                            let error = datagram_path_send_error_into_runtime(error, 0);
                            crate::observability::process_event!(
                                Debug,
                                "udp_edge",
                                "standby_bind_failed",
                                "UDP standby OPEN failed: {error}"
                            );
                            if client_udp_error_disposition(&error)
                                == ClientUdpErrorDisposition::Session
                            {
                                return OwnerEvent::Terminal(error);
                            }
                            // Caller/setup TTL has operation-local disposition.
                            // A partial protected QUIC OPEN still poisons that
                            // exact writer, without claiming payload emission.
                            if writer_retired || !matches!(error, RuntimeError::PathOpenTimedOut) {
                                self.route_failed(&source, &error);
                            }
                            if matching {
                                let demanded = self
                                    .active
                                    .as_ref()
                                    .and_then(|active| active.attempt.as_ref())
                                    .is_some_and(|active| {
                                        active.token.same_incarnation(&source.token)
                                    });
                                let created = matches!(&self.standby,Standby::Preparing(prep) if prep.attempt.as_ref().is_some_and(|attempt|attempt.created));
                                if created
                                    && !demanded
                                    && self.routes.as_ref().unwrap().can_retire(&source.token)
                                {
                                    self.routes.as_mut().unwrap().retire(&source.token);
                                }
                                // Keep failed-row settlement interest until its
                                // exact native metadata operation also finishes.
                                if let Standby::Preparing(prep) = &mut self.standby {
                                    if self.routes.as_ref().unwrap().is_usable(&source.token) {
                                        prep.attempt = None;
                                    } else {
                                        prep.attempt.as_mut().unwrap().started = false;
                                    }
                                }
                            }
                        }
                    }
                    self.refresh_detached();
                    return OwnerEvent::Progress;
                }
                if let OwnedWriteKind::Payload(id) = kind {
                    let pending_key = (source.token.flow_id().0, id.0);
                    self.core.settle_datagram_attempt(pending_key, &result);
                    let matches = self.active.as_ref().is_some_and(|a| {
                        a.key == pending_key
                            && a.attempt.as_ref().is_some_and(|attempt| {
                                attempt.token.same_incarnation(&source.token)
                            })
                    });
                    if matches {
                        let turn = self.active.as_mut().unwrap().attempt.take().unwrap();
                        match result {
                            Ok(()) => {
                                let active = self.active.as_ref().unwrap();
                                if active.initial
                                    && key.underlay == UnderlayProtocol::Tcp
                                    && let Some(entry) = self.core.pending.get_mut(&pending_key)
                                {
                                    entry.observation = RetryObservation::FirstTcp(source.instance);
                                }
                                if let Some(deadline) = turn.feedback_by {
                                    if self
                                        .core
                                        .pending
                                        .get(&pending_key)
                                        .is_some_and(|p| p.emissions < MAX_DATAGRAM_EMISSIONS)
                                    {
                                        self.core.set_pending_retry_at(pending_key, deadline);
                                    }
                                } else {
                                    let wait = Self::feedback_wait(
                                        &self.core.context,
                                        &source,
                                        active.expires_at,
                                        active.initial,
                                    );
                                    self.core.schedule_pending_feedback(pending_key, wait);
                                }
                                if writer_retired
                                    && self.routes.as_ref().unwrap().can_retire(&source.token)
                                {
                                    self.routes.as_mut().unwrap().retire(&source.token);
                                }
                                if self.routes.as_ref().unwrap().has_open(key) {
                                    self.core.mark_flow_attached(source.token.flow_id());
                                } else {
                                    self.refresh_detached();
                                }
                                if key.underlay == UnderlayProtocol::Udp
                                    && let Some(udp) = &mut self.core.udp
                                {
                                    udp.last_successful_path = Some(key.index);
                                }
                                let active = self.active.as_ref().unwrap();
                                self.arm_standby(&source, active.traffic);
                                return self.finish(Ok(DatagramClientSendOutcome::Submitted));
                            }
                            Err(DatagramPathSendError::NotAdmitted(_)) => {
                                self.active.as_mut().unwrap().local_refusal = true
                            }
                            Err(error) => {
                                let possible = error.may_have_emitted();
                                let source_error = datagram_path_send_error_into_runtime(
                                    error,
                                    self.active.as_ref().unwrap().payload_bytes,
                                );
                                // Local deadlines/queue refusal do not gain physical
                                // health authority. A poisoned reliable writer still retires.
                                if writer_retired
                                    || !matches!(source_error, RuntimeError::PathOpenTimedOut)
                                {
                                    self.route_failed(&source, &source_error);
                                }
                                let active = self.active.as_mut().unwrap();
                                active.possible |= possible;
                                if !datagram_underlay_error_is_retryable(&source_error)
                                    && !matches!(
                                        source_error,
                                        RuntimeError::Datagram(
                                            DatagramError::PayloadTooLarge { .. }
                                        )
                                    )
                                {
                                    self.core.remove_pending_if_unemitted(pending_key);
                                    return self.finish(Err(source_error));
                                }
                                active.last_error = Some(source_error);
                            }
                        }
                    } else {
                        // The logical operation already finished. A late
                        // success cannot re-enable a now ambiguous RTT or
                        // complete the edge again. Its exact row still owns
                        // failure and any definite refund above.
                        if let Some(evidence) = &source.evidence {
                            evidence.invalidate(source.token.flow_id(), id);
                        }
                        if result.as_ref().is_err_and(|e| !e.may_have_emitted())
                            && self.core.pending.get(&pending_key).is_some_and(|p| {
                                p.attempted_paths.last() == Some(&key)
                                    && p.expires_at > Instant::now()
                            })
                        {
                            // Only the most recent attempt can reopen its
                            // unspent turn. Never accelerate a later owner.
                            self.core.set_pending_retry_at(pending_key, Instant::now());
                        }
                        if let Err(error) = result
                            && !matches!(error, DatagramPathSendError::NotAdmitted(_))
                        {
                            let error = datagram_path_send_error_into_runtime(error, 0);
                            if client_udp_error_disposition(&error)
                                == ClientUdpErrorDisposition::Session
                            {
                                return OwnerEvent::Terminal(error);
                            }
                            if writer_retired || !matches!(error, RuntimeError::PathOpenTimedOut) {
                                self.route_failed(&source, &error);
                            }
                        } else if writer_retired {
                            self.route_failed(&source, &RuntimeError::ReliablePathRetired);
                        }
                    }
                    if writer_retired && self.routes.as_ref().unwrap().can_retire(&source.token) {
                        self.routes.as_mut().unwrap().retire(&source.token);
                    }
                } else if let Err(error) = result {
                    let error = datagram_path_send_error_into_runtime(error, 0);
                    crate::observability::process_event!(
                        Warn,
                        "udp_edge",
                        "response_feedback_failed",
                        "UDP response/control publication failed: {error}"
                    );
                    self.route_failed(&source, &error);
                }
            }
            OwnedRouteEvent::Frame { source, frame, .. } => {
                if !self.current(&source) {
                    return OwnerEvent::Progress;
                }
                match frame {
                    Err(error) => {
                        self.route_failed(&source, &error);
                    }
                    Ok(ReceivedPathFrame::Datagram(data)) => {
                        if let Err(error) = self.receive(source.clone(), data) {
                            self.route_failed(&source, &error);
                        }
                    }
                    Ok(ReceivedPathFrame::Frame(frame)) => {
                        let result = self.control_frame(&source, frame);
                        if let Err(error) = result {
                            if client_udp_error_disposition(&error)
                                == ClientUdpErrorDisposition::Session
                            {
                                return OwnerEvent::Terminal(error);
                            }
                            self.route_failed(&source, &error);
                        }
                    }
                }
            }
        }
        OwnerEvent::Progress
    }
    fn control_frame(
        &mut self,
        source: &OwnedRouteSource,
        frame: Frame,
    ) -> Result<(), RuntimeError> {
        match frame {
            Frame::DatagramFeedback { flow_id, received } => {
                if flow_id != source.token.flow_id() {
                    return Err(RuntimeError::Protocol("foreign datagram feedback"));
                }
                if let Some(evidence) = &source.evidence {
                    evidence.feedback(
                        &self.core.context,
                        source.token.key().index,
                        source.instance,
                        flow_id,
                        &received,
                    );
                }
                if let Some(active) = &mut self.active
                    && active.key.0 == flow_id.0
                    && received
                        .iter()
                        .any(|r| active.key.1 >= r.start && active.key.1 < r.end)
                {
                    active.acknowledged = true;
                }
                self.core.acknowledge_pending(flow_id, &received);
            }
            Frame::PathMetrics { .. } => {
                // This detached peer report acknowledges no local datagram.
                // Correlated PEER_STATUS diagnostics retain their own authority.
            }
            Frame::PathStatus {
                path_id,
                sequence,
                usage,
            } => {
                if let Some(e) = &source.evidence {
                    e.path_status(
                        source.token.key().index,
                        source.instance,
                        path_id,
                        sequence,
                        usage,
                    )?;
                }
            }
            Frame::Ping { nonce } => {
                let routes = self.routes.as_mut().expect("owned flow");
                if routes.can_write(&source.token) {
                    let lifetime = match source.token.key().underlay {
                        UnderlayProtocol::Tcp => {
                            self.core.context.mux_limits.tcp_path_heartbeat_timeout
                        }
                        UnderlayProtocol::Udp => {
                            self.core.context.mux_limits.quic_path_idle_timeout
                        }
                    };
                    assert!(
                        routes
                            .start_write(
                                &source.token,
                                OwnedRouteWrite::Control {
                                    frame: Frame::Pong { nonce },
                                    deadline: Instant::now() + lifetime
                                }
                            )
                            .is_ok(),
                        "same-poll idle writer accepts required reply"
                    );
                } else {
                    // Reader gating prevented a second required reply from a
                    // busy writer while this global selected slot was occupied.
                    assert!(
                        self.selected_pong.is_none(),
                        "one selected required control reply"
                    );
                    self.selected_pong = Some((source.clone(), nonce));
                }
            }
            Frame::SessionReady | Frame::Pong { .. } => {}
            Frame::SessionClose { reason } => {
                return Err(source
                    .evidence
                    .as_ref()
                    .map(|e| e.session_close(reason))
                    .unwrap_or(RuntimeError::RemoteClosed(reason)));
            }
            Frame::DatagramClose { flow_id } if flow_id == source.token.flow_id() => {
                return Err(RuntimeError::Protocol("datagram flow closed"));
            }
            _ => return Err(RuntimeError::Protocol("unexpected owned datagram frame")),
        }
        Ok(())
    }
    fn receive(
        &mut self,
        source: OwnedRouteSource,
        data: DecodedDatagram,
    ) -> Result<(), RuntimeError> {
        if self.closing
            || data.expires_at <= Instant::now()
            || data.flow_id != source.token.flow_id()
        {
            return Ok(());
        }
        let Some(flow) = self
            .core
            .product_flows
            .iter()
            .find(|f| f.flow_id == data.flow_id)
        else {
            return Ok(());
        };
        let identity = DatagramPayloadIdentity::new(&data.payload);
        let key = (data.flow_id.0, data.datagram_id.0);
        if let Some(pending) = self.response_ids.get(&key) {
            return if *pending == identity {
                Ok(())
            } else {
                Err(RuntimeError::Protocol(
                    "pending response ID payload changed",
                ))
            };
        }
        match flow
            .received_responses
            .classify(data.datagram_id.0, identity)
            .map_err(|()| RuntimeError::Protocol("response datagram ID payload changed"))?
        {
            DatagramAdmission::Duplicate => self.accept_feedback(&source, data.datagram_id)?,
            DatagramAdmission::Retired => {}
            DatagramAdmission::Fresh => {
                let order = self.next_response_order;
                self.next_response_order = order
                    .checked_add(1)
                    .ok_or(RuntimeError::Protocol("response custody sequence overflow"))?;
                self.response_expirations.insert((data.expires_at, order));
                self.response_ids.insert(key, identity);
                self.responses.insert(
                    order,
                    Delivery {
                        source,
                        data,
                        identity,
                    },
                );
            }
        }
        self.select_response();
        Ok(())
    }
    fn remove_response(&mut self, order: u64) -> Option<Delivery> {
        let delivery = if self
            .selected
            .as_ref()
            .is_some_and(|(selected, _)| *selected == order)
        {
            self.selected.take().map(|(_, delivery)| delivery)
        } else {
            self.responses.remove(&order)
        }?;
        self.response_expirations
            .remove(&(delivery.data.expires_at, order));
        self.response_ids
            .remove(&(delivery.data.flow_id.0, delivery.data.datagram_id.0));
        Some(delivery)
    }
    /// One eager expiry removal per cooperative actor transition. No scan of
    /// later payloads or lazy FIFO tombstones can grow with historical churn.
    fn expire_response(&mut self) -> bool {
        let Some((deadline, order)) = self.response_expirations.first().copied() else {
            return false;
        };
        if deadline > Instant::now() {
            return false;
        }
        drop(
            self.remove_response(order)
                .expect("response expiry names exact custody"),
        );
        true
    }
    fn select_response(&mut self) -> bool {
        if let Some((order, delivery)) = &self.selected
            && !self.live_flow(&delivery.source)
        {
            let order = *order;
            drop(self.remove_response(order));
            return true;
        }
        if self.selected.is_some() {
            return false;
        }
        if let Some((order, delivery)) = self.responses.pop_first() {
            // Selection does not remove its eager expiry key or source credit.
            self.selected = Some((order, delivery));
            return true;
        }
        false
    }
    pub(in crate::runtime) fn has_delivery(&self) -> bool {
        self.selected.is_some()
    }
    /// Caller holds the lane retirement fence and has checked its exact local
    /// generation. A concrete existing recipient slot supplies new custody.
    pub(in crate::runtime) fn publish_delivery<T>(
        &mut self,
        permit: mpsc::Permit<'_, T>,
        wrap: impl FnOnce(Bytes) -> T,
    ) -> bool {
        let Some(order) = self.selected.as_ref().map(|(order, _)| *order) else {
            return false;
        };
        let Delivery {
            source,
            data,
            identity,
        } = self
            .remove_response(order)
            .expect("selected response custody");
        if data.expires_at <= Instant::now() || !self.live_flow(&source) {
            self.select_response();
            return false;
        }
        let Some(flow) = self
            .core
            .product_flows
            .iter_mut()
            .find(|f| f.flow_id == data.flow_id)
        else {
            self.select_response();
            return false;
        };
        if flow
            .received_responses
            .classify(data.datagram_id.0, identity)
            != Ok(DatagramAdmission::Fresh)
        {
            self.select_response();
            return false;
        }
        let id = data.datagram_id;
        flow.received_responses.record_fresh(id.0, identity);
        flow.telemetry_counter
            .record_datagram_from_peer(data.payload.len() as u64);
        data.handoff_reserved(permit, |_, _, payload, _| wrap(payload));
        // Positive MPP admission is now exact, bounded and irrevocable. It does
        // not assert successful later native UDP/TUN delivery.
        if let Err(error) = self.accept_feedback(&source, id) {
            crate::observability::process_event!(
                Warn,
                "udp_edge",
                "response_feedback_failed",
                "UDP response feedback admission failed: {error}"
            );
        }
        self.select_response();
        true
    }
    fn clear_received(&mut self) {
        self.selected_pong = None;
        self.selected = None;
        self.responses.clear();
        self.response_expirations.clear();
        self.response_ids.clear();
        self.next_response_order = 0;
    }
    pub(in crate::runtime) async fn next_event(&mut self) -> OwnerEvent {
        tokio::task::consume_budget().await;
        if self.expire_response() || self.select_response() {
            return OwnerEvent::Progress;
        }
        let mut feedback_flush = None;
        // Every metadata-only row visit spends a cooperative unit, including
        // a pending writer prefix. Cursor resumes at the next row after yield.
        for _ in 0..self.controls.len() {
            tokio::task::consume_budget().await;
            if self.drive_control(&mut feedback_flush) {
                return OwnerEvent::Progress;
            }
        }
        if !self.closing {
            if let Some(event) = self.advance() {
                return event;
            }
            self.begin_due_retry();
            if let Some(event) = self.advance() {
                return event;
            }
            if self.advance_standby() {
                return OwnerEvent::Progress;
            }
        }
        let retry = match &self.active {
            Some(active) => active.attempt.as_ref().and_then(|a| a.feedback_by),
            None => self.core.next_retry_deadline(),
        };
        let response = self
            .response_expirations
            .first()
            .map(|(deadline, _)| *deadline);
        let expiry = self
            .core
            .pending_expirations
            .first()
            .map(|(deadline, _)| *deadline);
        let preparation = match &self.standby {
            Standby::Preparing(prep) => {
                let operation = prep
                    .attempt
                    .as_ref()
                    .filter(|attempt| !attempt.started)
                    .map(|attempt| attempt.deadline);
                let retention = self
                    .core
                    .product_flows
                    .iter()
                    .find(|flow| flow.flow_id == prep.flow)
                    .and_then(|flow| flow.detached_since)
                    .map(|at| at + self.core.context.session_retention_timeout);
                operation.into_iter().chain(retention).min()
            }
            _ => None,
        };
        let deadline = retry
            .into_iter()
            .chain(response)
            .chain(expiry)
            .chain(preparation)
            .chain(feedback_flush)
            .min();
        let has_timer = deadline.is_some();
        let deadline = deadline.unwrap_or_else(Instant::now);
        if let Some(routes) = &mut self.routes {
            routes.set_reply_slot_busy(self.selected_pong.is_some());
            let checks = self.checks.upgrade();
            tokio::select! {
                event=routes.next_event()=>self.route_event(event),
                key=std::future::poll_fn(|cx| {
                    let Some(q)=checks.as_ref() else {return std::task::Poll::Pending};
                    q.register(cx.waker());
                    q.pop().map_or(std::task::Poll::Pending,std::task::Poll::Ready)
                }),if checks.is_some()=>self.check_step(key),
                _=tokio::time::sleep_until(deadline),if has_timer=>OwnerEvent::Progress,
            }
        } else {
            std::future::pending().await
        }
    }
    pub(in crate::runtime) fn begin_close(&mut self) {
        if self.closing {
            return;
        }
        self.closing = true;
        if let Some(routes) = &mut self.routes {
            routes.prepare_close();
        }
        self.core.clear_pending();
        self.active = None;
        self.standby = Standby::Complete;
        self.clear_received();
        self.core.complete_product_lifetime();
        for control in self.controls.values_mut() {
            control.feedback = FeedbackBatch::default();
            control.close = true;
        }
    }
    pub(in crate::runtime) async fn close(&mut self) -> Result<(), RuntimeError> {
        self.begin_close();
        let timeout = self
            .controls
            .values()
            .filter_map(|control| control.source.as_ref())
            .filter(|source| {
                self.routes
                    .as_ref()
                    .is_some_and(|routes| routes.is_current(&source.token))
            })
            .map(|source| match source.token.key().underlay {
                UnderlayProtocol::Tcp => self.core.context.mux_limits.tcp_path_heartbeat_timeout,
                UnderlayProtocol::Udp => self.core.context.mux_limits.quic_path_idle_timeout,
            })
            .max()
            .unwrap_or(Duration::ZERO);
        let close = async {
            while self
                .routes
                .as_ref()
                .is_some_and(|routes| !routes.is_empty())
            {
                if let OwnerEvent::Terminal(error) = self.next_event().await {
                    return Err(error);
                }
            }
            Ok(())
        };
        let outcome = tokio::time::timeout(timeout, close).await;
        let error = self.close_error.take().or_else(|| match outcome {
            Ok(Ok(())) => None,
            Ok(Err(error)) => Some(error),
            Err(_) => Some(RuntimeError::PathOpenTimedOut),
        });
        self.retire();
        error.map_or(Ok(()), Err)
    }
    pub(in crate::runtime) fn retire(&mut self) {
        self.closing = true;
        if let Some(routes) = &mut self.routes {
            routes.retire_all();
        }
        self.active = None;
        self.standby = Standby::Complete;
        self.controls.clear();
        self.clear_received();
        self.core.complete_product_lifetime();
    }
}
impl Drop for OwnedDatagramAssociation {
    fn drop(&mut self) {
        self.retire();
    }
}

#[cfg(test)]
impl OwnedDatagramAssociation {
    /// Negative-control seam: only suppress future OPEN-only preparation. It
    /// changes no demanded acquisition, native pool, payload or lifetime path.
    pub(in crate::runtime) fn disable_standby_for_test(&mut self) {
        assert!(self.active.is_none() && matches!(self.standby, Standby::Dormant));
        self.standby_disabled_for_test = true;
    }
    pub(in crate::runtime) fn selected_response_identity_for_test(
        &self,
    ) -> Option<(DatagramFlowId, DatagramId, RelayPathKey)> {
        self.selected.as_ref().map(|(_, delivery)| {
            (
                delivery.data.flow_id,
                delivery.data.datagram_id,
                delivery.source.token.key(),
            )
        })
    }
    pub(in crate::runtime) fn initial_candidates_for_test(&mut self, paths: Vec<RelayPathKey>) {
        self.active
            .as_mut()
            .expect("selected initial request")
            .candidates = paths.into();
    }
    pub(in crate::runtime) fn pending_requests_for_test(&self) -> usize {
        self.core.pending.len()
    }
}

#[cfg(test)]
#[path = "tests_owned_association.rs"]
mod tests;

#[cfg(test)]
#[path = "tests_path_metrics_authority.rs"]
mod path_metrics_authority_tests;
