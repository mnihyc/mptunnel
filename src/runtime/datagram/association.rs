//! Cross-underlay product datagram selection and failover.

use super::policy::{
    DatagramPathSendError, datagram_feedback_retry_budget, datagram_remaining_ttl_ms,
};
use super::quic::UdpDatagramClientAssociation;
#[cfg(test)]
use super::tcp::TcpDatagramClientAssociation;
use super::tcp::tcp_datagram_path_open_timeout;
#[cfg(test)]
use super::{DatagramSessionEvent, ReceivedDatagram};
use crate::model::datagram::{DatagramAdmission, DatagramPayloadIdentity, DatagramReceiveWindow};
use crate::model::path::RelayPathKey;
use crate::mux::datagram::DatagramError;
use crate::protocol::{DatagramFlowId, DatagramId, Frame, TargetAddr, UnderlayProtocol};
use crate::runtime::error::RuntimeError;
use crate::runtime::path::quic::client::{ClientUdpErrorDisposition, client_udp_error_disposition};
#[cfg(test)]
use crate::runtime::path::tcp::client::ClientTcpDatagramInbound;
use crate::runtime::path::{ClientPathContext, ClientSessionProductFlowLease};
use crate::runtime::telemetry::{ProductFlowCounter, ProductFlowLease};
use crate::scheduler::{TrafficClass, path_is_backup};
use bytes::Bytes;
use std::collections::{BTreeMap, BTreeSet};
use std::time::Duration;

const MAX_DATAGRAM_EMISSIONS: usize = 2;

#[path = "owned_association.rs"]
pub(super) mod owned;

pub(in crate::runtime) struct DatagramClientAssociation {
    context: ClientPathContext,
    udp: Option<Box<UdpDatagramClientAssociation>>,
    #[cfg(test)]
    tcp: Option<Box<TcpDatagramClientAssociation>>,
    product_flows: Vec<DatagramClientProductFlow>,
    pending: BTreeMap<(u64, u64), PendingProductDatagram>,
    // Eager indexes: exactly one expiry and retry key per retained identity.
    // The identity suffix preserves the existing BTreeMap tie order.
    pending_expirations: BTreeSet<(tokio::time::Instant, (u64, u64))>,
    pending_retries: BTreeSet<(tokio::time::Instant, (u64, u64))>,
    pending_bytes: usize,
    #[cfg(test)]
    scripted_sends: std::collections::VecDeque<Option<Result<(), DatagramPathSendError>>>,
    #[cfg(test)]
    observed_sends: Vec<(DatagramFlowId, DatagramId, tokio::time::Instant)>,
    #[cfg(test)]
    scripted_timeout_at_original_deadline: bool,
}

/// Transport-only terminal owner produced before a Product datagram lifetime
/// releases admission or telemetry. Dropping this owner still drops QUIC
/// request streams and invokes the TCP attachment's carrier retirement lane.
#[cfg(test)]
pub(in crate::runtime) struct RetiringDatagramClientAssociation {
    association: DatagramClientAssociation,
}

struct DatagramClientProductFlow {
    target: TargetAddr,
    flow_id: DatagramFlowId,
    next_datagram_id: u64,
    received_responses: DatagramReceiveWindow,
    detached_since: Option<tokio::time::Instant>,
    _session_product_flow: Option<ClientSessionProductFlowLease>,
    telemetry_flow: ProductFlowLease,
    telemetry_counter: ProductFlowCounter,
}

/// The first ordered handoff and a later check of an alternative
/// are different phases of the same retry, never simultaneous timers.
#[derive(Default)]
enum RetryObservation {
    #[default]
    None,
    FirstTcp(crate::model::path::CarrierPathInstanceId),
    Checking(Box<owned::RequestCheck>),
}

impl RetryObservation {
    fn cancel_feedback_wait(&mut self) {
        if matches!(self, Self::FirstTcp(_)) {
            *self = Self::None
        }
    }
}

struct PendingProductDatagram {
    target: TargetAddr,
    payload: Bytes,
    traffic_class: TrafficClass,
    expires_at: tokio::time::Instant,
    retry_at: tokio::time::Instant,
    observation: RetryObservation,
    attempted_paths: Vec<RelayPathKey>,
    emissions: usize,
    // Retained actor only: map and native job share one original charge.
    // Direct calls retain their existing map-only accounting.
    custody: Option<std::sync::Arc<super::owned_payload::DatagramPayloadLease>>,
}

/// Work offered by the selector. Bind uses reliable OPEN bytes, so a path's
/// DATAGRAM payload limit is not its control-frame admission limit.
#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) enum DatagramRoutePurpose {
    Payload,
    BindControl,
}

#[derive(Clone)]
pub(super) struct DatagramPathSend {
    pub(super) target: TargetAddr,
    pub(super) flow_id: DatagramFlowId,
    pub(super) datagram_id: DatagramId,
    pub(super) payload: Bytes,
    pub(super) setup_deadline: tokio::time::Instant,
    pub(super) product_deadline: tokio::time::Instant,
    pub(super) has_unattempted_alternative: bool,
    pub(super) allow_rtt_sample: bool,
}

#[derive(Debug, Clone, Copy, PartialEq)]
struct DatagramUnderlayCandidate {
    key: RelayPathKey,
    eta_ms: f64,
    underlay_rank: usize,
    backup: bool,
    expensive: bool,
    live_carrier: bool,
    stable_order: (u16, usize, usize, UnderlayProtocol),
}

#[cfg(test)]
pub(in crate::runtime) enum DatagramClientCarrierFrame {
    Tcp {
        path_index: usize,
        frame: Result<ClientTcpDatagramInbound, RuntimeError>,
    },
    Udp {
        path_index: usize,
        frame: Result<Frame, RuntimeError>,
    },
}

#[derive(Debug, Clone, Copy)]
#[cfg(test)]
pub(in crate::runtime) enum DatagramClientReceipt {
    Tcp {
        path_index: usize,
        attachment_id: u64,
        flow_id: DatagramFlowId,
        datagram_id: DatagramId,
        write_deadline: tokio::time::Instant,
    },
    Udp {
        path_index: usize,
        flow_id: DatagramFlowId,
        datagram_id: DatagramId,
    },
}

#[cfg(test)]
pub(in crate::runtime) enum DatagramClientReceive {
    Control,
    Duplicate(DatagramClientReceipt),
    Deliver {
        target: TargetAddr,
        payload: Bytes,
        receipt: DatagramClientReceipt,
    },
}

pub(in crate::runtime) enum DatagramClientSendOutcome {
    /// At least one payload attempt was admitted; not peer delivery.
    Submitted,
    /// Custody crossed a writer, but no successful payload admission was confirmed.
    EmissionUncertain,
    /// The local deadline elapsed without payload admission or possible emission.
    Expired,
    /// All payload attempts were definitely refused locally; no emission is charged.
    Discarded,
}

impl DatagramClientAssociation {
    pub(in crate::runtime) async fn new(context: ClientPathContext) -> Result<Self, RuntimeError> {
        context.ensure_session_active()?;
        if context.udp_paths.is_empty() && context.tcp_paths.is_empty() {
            return Err(RuntimeError::NoDatagramPath);
        }
        Ok(Self {
            context,
            udp: None,
            #[cfg(test)]
            tcp: None,
            product_flows: Vec::new(),
            pending: BTreeMap::new(),
            pending_expirations: BTreeSet::new(),
            pending_retries: BTreeSet::new(),
            pending_bytes: 0,
            #[cfg(test)]
            scripted_sends: std::collections::VecDeque::new(),
            #[cfg(test)]
            observed_sends: Vec::new(),
            #[cfg(test)]
            scripted_timeout_at_original_deadline: false,
        })
    }

    fn allocate_product_datagram(
        &mut self,
        target: TargetAddr,
    ) -> Result<(DatagramFlowId, DatagramId, ProductFlowCounter), RuntimeError> {
        let position = match self
            .product_flows
            .iter()
            .position(|flow| flow.target == target)
        {
            Some(position) => {
                self.renew_detached_flow_after_retention(position)?;
                position
            }
            None => {
                if self.product_flows.len() >= self.context.mux_limits.max_streams {
                    return Err(RuntimeError::Datagram(DatagramError::FlowLimitExceeded {
                        limit: self.context.mux_limits.max_streams,
                    }));
                }
                let flow_id = self.context.allocate_datagram_flow_id()?;
                let telemetry_flow = self.context.telemetry.open_datagram_flow(
                    Some(self.context.session_id),
                    flow_id,
                    target.clone(),
                );
                let telemetry_counter = telemetry_flow.counter();
                let session_product_flow = self.context.reserve_session_product_flow()?;
                self.product_flows.push(DatagramClientProductFlow {
                    target,
                    flow_id,
                    next_datagram_id: 0,
                    received_responses: DatagramReceiveWindow::new(
                        self.context.mux_limits.max_datagram_replay_entries,
                    ),
                    detached_since: None,
                    _session_product_flow: Some(session_product_flow),
                    telemetry_flow,
                    telemetry_counter,
                });
                self.product_flows.len() - 1
            }
        };
        let flow = self
            .product_flows
            .get_mut(position)
            .expect("datagram product flow position exists");
        let datagram_id = DatagramId(flow.next_datagram_id);
        flow.next_datagram_id = flow
            .next_datagram_id
            .checked_add(1)
            .ok_or(RuntimeError::Protocol("datagram ID overflow"))?;
        Ok((flow.flow_id, datagram_id, flow.telemetry_counter.clone()))
    }

    fn renew_detached_flow_after_retention(&mut self, position: usize) -> Result<(), RuntimeError> {
        let flow = self
            .product_flows
            .get(position)
            .expect("datagram product flow position exists");
        let expired = flow.detached_since.is_some_and(|detached_since| {
            detached_since.elapsed() >= self.context.session_retention_timeout
        });
        let has_pending = self
            .pending
            .keys()
            .any(|(flow_id, _)| *flow_id == flow.flow_id.0);
        if !expired || has_pending {
            return Ok(());
        }

        let flow_id = self.context.allocate_datagram_flow_id()?;
        let target = flow.target.clone();
        let telemetry_flow = self.context.telemetry.open_datagram_flow(
            Some(self.context.session_id),
            flow_id,
            target,
        );
        let telemetry_counter = telemetry_flow.counter();
        let flow = self
            .product_flows
            .get_mut(position)
            .expect("datagram product flow position exists");
        let previous_telemetry = std::mem::replace(&mut flow.telemetry_flow, telemetry_flow);
        previous_telemetry.complete();
        flow.flow_id = flow_id;
        flow.next_datagram_id = 0;
        flow.received_responses =
            DatagramReceiveWindow::new(self.context.mux_limits.max_datagram_replay_entries);
        flow.detached_since = None;
        flow.telemetry_counter = telemetry_counter;
        Ok(())
    }

    #[cfg(test)]
    pub(in crate::runtime) fn select_underlay(
        context: &ClientPathContext,
        payload_bytes: usize,
        ttl_ms: u32,
    ) -> Option<UnderlayProtocol> {
        datagram_underlay_candidates(
            context,
            payload_bytes,
            ttl_ms,
            TrafficClass::RealtimeDatagram,
        )
        .first()
        .map(|candidate| candidate.key.underlay)
    }

    #[cfg(test)]
    pub(in crate::runtime) async fn send_to_fresh_datagram_with_route_hint(
        &mut self,
        target: TargetAddr,
        payload: Bytes,
        ttl_ms: u32,
        route_hint: Option<RelayPathKey>,
    ) -> Result<(), RuntimeError> {
        self.send_to_fresh_datagram_with_policy(
            target,
            payload,
            ttl_ms,
            route_hint,
            TrafficClass::RealtimeDatagram,
        )
        .await
    }

    #[cfg(test)]
    pub(in crate::runtime) async fn send_to_fresh_datagram_with_policy(
        &mut self,
        target: TargetAddr,
        payload: Bytes,
        ttl_ms: u32,
        route_hint: Option<RelayPathKey>,
        traffic_class: TrafficClass,
    ) -> Result<(), RuntimeError> {
        let expires_at = tokio::time::Instant::now() + Duration::from_millis(u64::from(ttl_ms));
        match self
            .send_to_fresh_datagram_until(target, payload, expires_at, route_hint, traffic_class)
            .await?
        {
            DatagramClientSendOutcome::Submitted | DatagramClientSendOutcome::EmissionUncertain => {
                Ok(())
            }
            DatagramClientSendOutcome::Expired => Err(RuntimeError::DatagramResponseTimedOut),
            DatagramClientSendOutcome::Discarded => Err(RuntimeError::DatagramAdmissionRefused(
                "local admission refused",
            )),
        }
    }

    #[cfg(test)]
    pub(in crate::runtime) async fn send_to_fresh_datagram_until(
        &mut self,
        target: TargetAddr,
        payload: Bytes,
        expires_at: tokio::time::Instant,
        route_hint: Option<RelayPathKey>,
        traffic_class: TrafficClass,
    ) -> Result<DatagramClientSendOutcome, RuntimeError> {
        let context = self.context.clone();
        let result = context
            .complete_session_operation(self.send_to_fresh_datagram_with_policy_active(
                target,
                payload,
                expires_at,
                route_hint,
                traffic_class,
            ))
            .await;
        if matches!(&result, Err(RuntimeError::RemoteClosed(_))) {
            self.clear_pending();
        }
        result
    }

    #[cfg(test)]
    async fn send_to_fresh_datagram_with_policy_active(
        &mut self,
        target: TargetAddr,
        payload: Bytes,
        expires_at: tokio::time::Instant,
        route_hint: Option<RelayPathKey>,
        traffic_class: TrafficClass,
    ) -> Result<DatagramClientSendOutcome, RuntimeError> {
        self.prune_pending(tokio::time::Instant::now());
        let ttl_ms = datagram_remaining_ttl_ms(expires_at);
        if ttl_ms == 0 {
            return Ok(DatagramClientSendOutcome::Expired);
        }
        let (flow_id, datagram_id, telemetry_counter) =
            self.allocate_product_datagram(target.clone())?;
        telemetry_counter.record_datagram_to_peer(payload.len() as u64);
        let mut candidates = self.ranked_underlay_candidates(payload.len(), ttl_ms, traffic_class);
        if let Some(route_hint) = route_hint
            && let Some(position) = candidates
                .iter()
                .position(|candidate| candidate.key == route_hint)
        {
            let hinted = candidates.remove(position);
            candidates.insert(0, hinted);
        }
        let payload_len = payload.len();
        let pending_key = (flow_id.0, datagram_id.0);
        // Retain custody before awaiting any payload handoff. A cancelled borrowing
        // future leaves its conservative reservation here, under the original deadline.
        self.retain_pending(
            flow_id,
            datagram_id,
            PendingProductDatagram {
                target,
                payload,
                traffic_class,
                expires_at,
                retry_at: expires_at,
                observation: RetryObservation::default(),
                attempted_paths: Vec::new(),
                emissions: 0,
                custody: None,
            },
        );
        if !self.pending.contains_key(&pending_key) {
            return Ok(DatagramClientSendOutcome::Discarded);
        }
        let mut last_error = None;
        let mut local_refusal = false;
        for (position, candidate) in candidates.iter().copied().enumerate() {
            let remaining_ttl_ms = datagram_remaining_ttl_ms(expires_at);
            if remaining_ttl_ms == 0 {
                break;
            }
            let has_alternative = position + 1 < candidates.len();
            #[cfg(feature = "lab-diagnostics")]
            crate::lab_diagnostics::lab_diagnostic(
                "datagram_path_selected",
                format_args!(
                    "path_underlay={:?} path_index={} eta_ms={:.3} payload_bytes={} ttl_ms={} position={} candidate_count={} route_hint={:?}",
                    candidate.key.underlay,
                    candidate.key.index,
                    candidate.eta_ms,
                    payload_len,
                    remaining_ttl_ms,
                    position,
                    candidates.len(),
                    route_hint,
                ),
            );
            let Some(result) = self
                .send_reserved_datagram(pending_key, candidate.key, has_alternative)
                .await
            else {
                break;
            };
            match result {
                Ok(()) => {
                    let feedback_timeout = self.feedback_timeout(candidate.key, remaining_ttl_ms);
                    let retry_budget =
                        datagram_feedback_retry_budget(feedback_timeout, remaining_ttl_ms, true);
                    self.schedule_pending_feedback(pending_key, retry_budget);
                    self.mark_flow_attached(flow_id);
                    return Ok(DatagramClientSendOutcome::Submitted);
                }
                Err(DatagramPathSendError::NotAdmitted(_)) => {
                    local_refusal = true;
                }
                Err(error) => {
                    self.refresh_detached_flows(tokio::time::Instant::now());
                    let source = datagram_path_send_error_into_runtime(error, payload_len);
                    if !datagram_underlay_error_is_retryable(&source)
                        && !matches!(
                            source,
                            RuntimeError::Datagram(DatagramError::PayloadTooLarge { .. })
                        )
                    {
                        self.remove_pending_if_unemitted(pending_key);
                        return Err(source);
                    }
                    last_error = Some(source);
                }
            }
        }
        if self
            .pending
            .get(&pending_key)
            .is_some_and(|pending| pending.emissions > 0)
        {
            return Ok(DatagramClientSendOutcome::EmissionUncertain);
        }
        self.remove_pending(pending_key);
        if expires_at <= tokio::time::Instant::now() {
            Ok(DatagramClientSendOutcome::Expired)
        } else if local_refusal {
            Ok(DatagramClientSendOutcome::Discarded)
        } else {
            Err(last_error.unwrap_or(RuntimeError::NoDatagramPath))
        }
    }

    fn remove_pending_if_unemitted(&mut self, key: (u64, u64)) {
        if self
            .pending
            .get(&key)
            .is_some_and(|pending| pending.emissions == 0)
        {
            self.remove_pending(key);
        }
    }

    fn schedule_pending_feedback(&mut self, key: (u64, u64), wait: Duration) {
        if let Some(pending) = self.pending.get(&key) {
            let retry_at = if pending.emissions < MAX_DATAGRAM_EMISSIONS {
                (tokio::time::Instant::now() + wait).min(pending.expires_at)
            } else {
                pending.expires_at
            };
            self.set_pending_retry_at(key, retry_at);
        }
    }

    #[cfg(test)]
    async fn send_reserved_datagram(
        &mut self,
        pending_key: (u64, u64),
        path: RelayPathKey,
        has_alternative: bool,
    ) -> Option<Result<(), DatagramPathSendError>> {
        let send = self.reserve_datagram_attempt(pending_key, path, has_alternative)?;
        let result = self.send_on_path(path, send).await;
        self.settle_datagram_attempt(pending_key, &result);
        Some(result)
    }

    /// One synchronous reservation shared by direct and retained native owners.
    /// A borrowing waiter cannot take pending-map custody across native I/O.
    fn reserve_datagram_attempt(
        &mut self,
        pending_key: (u64, u64),
        path: RelayPathKey,
        has_alternative: bool,
    ) -> Option<DatagramPathSend> {
        let pending = self.pending.get_mut(&pending_key)?;
        if pending.emissions >= MAX_DATAGRAM_EMISSIONS
            || pending.expires_at <= tokio::time::Instant::now()
            || pending.attempted_paths.contains(&path)
        {
            return None;
        }
        pending.emissions += 1;
        pending.attempted_paths.push(path);
        // A reservation alone grants no timer-driven retry. Only a native
        // handoff can start a feedback opportunity. Cancellation keeps its charge.
        let mut send = DatagramPathSend {
            target: pending.target.clone(),
            flow_id: DatagramFlowId(pending_key.0),
            datagram_id: DatagramId(pending_key.1),
            payload: pending.payload.clone(),
            setup_deadline: pending.expires_at,
            product_deadline: pending.expires_at,
            has_unattempted_alternative: has_alternative,
            allow_rtt_sample: pending.emissions == 1,
        };
        self.set_pending_retry_at(pending_key, send.product_deadline);
        if !send.allow_rtt_sample {
            #[cfg(test)]
            if let Some(tcp) = &mut self.tcp {
                tcp.invalidate_rtt_sample(send.flow_id, send.datagram_id);
            }
            if let Some(udp) = &mut self.udp {
                udp.invalidate_rtt_sample(send.flow_id, send.datagram_id);
            }
        }
        send.setup_deadline =
            self.path_setup_deadline(path, has_alternative, send.product_deadline);
        #[cfg(test)]
        self.context.record_datagram_candidate_attempt_for_test();
        Some(send)
    }

    fn settle_datagram_attempt(
        &mut self,
        pending_key: (u64, u64),
        result: &Result<(), DatagramPathSendError>,
    ) {
        if result
            .as_ref()
            .is_err_and(|error| !error.may_have_emitted())
            && let Some(pending) = self.pending.get_mut(&pending_key)
        {
            pending.emissions = pending
                .emissions
                .checked_sub(1)
                .expect("definite no-emission refunds one reserved attempt");
        }
    }

    #[cfg(test)]
    async fn send_on_path(
        &mut self,
        key: RelayPathKey,
        send: DatagramPathSend,
    ) -> Result<(), DatagramPathSendError> {
        if send.product_deadline <= tokio::time::Instant::now() {
            return Err(DatagramPathSendError::Timeout);
        }
        #[cfg(test)]
        if let Some(scripted) = self.scripted_sends.pop_front() {
            self.observed_sends
                .push((send.flow_id, send.datagram_id, send.product_deadline));
            assert!(send.setup_deadline <= send.product_deadline);
            if self.scripted_timeout_at_original_deadline
                && matches!(&scripted, Some(Err(DatagramPathSendError::Timeout)))
            {
                // This fixture models a last candidate whose existing setup budget
                // is capped by the original lifetime, not an overlong setup attempt.
                assert_eq!(send.setup_deadline, send.product_deadline);
                tokio::time::sleep_until(send.setup_deadline).await;
            }
            return match scripted {
                Some(result) => result,
                None => std::future::pending().await,
            };
        }
        match key.underlay {
            UnderlayProtocol::Tcp => {
                if self.tcp.is_none() {
                    self.tcp = Some(Box::new(TcpDatagramClientAssociation::new(
                        self.context.clone(),
                    )));
                }
                self.tcp
                    .as_mut()
                    .expect("TCP datagram association initialized")
                    .send_to_path(key.index, send)
                    .await
            }
            UnderlayProtocol::Udp => {
                if self.udp.is_none() {
                    self.udp = Some(Box::new(UdpDatagramClientAssociation::new(
                        self.context.clone(),
                    )));
                }
                self.udp
                    .as_mut()
                    .expect("UDP datagram association initialized")
                    .send_to_path_index(key.index, send)
                    .await
            }
        }
    }

    fn path_setup_deadline(
        &self,
        key: RelayPathKey,
        has_unattempted_alternative: bool,
        product_deadline: tokio::time::Instant,
    ) -> tokio::time::Instant {
        let now = tokio::time::Instant::now();
        let remaining = product_deadline.saturating_duration_since(now);
        let budget = match key.underlay {
            UnderlayProtocol::Tcp => tcp_datagram_path_open_timeout(
                self.context.tcp_path_snapshot(key.index),
                has_unattempted_alternative,
                remaining,
            ),
            // QUIC applies its measured path-open budget after it knows whether
            // this association already owns a live connection.
            UnderlayProtocol::Udp if has_unattempted_alternative => remaining / 2,
            UnderlayProtocol::Udp => remaining,
        };
        (now + budget).min(product_deadline)
    }

    #[cfg(test)]
    fn ranked_underlay_candidates(
        &mut self,
        payload_bytes: usize,
        ttl_ms: u32,
        traffic_class: TrafficClass,
    ) -> Vec<DatagramUnderlayCandidate> {
        self.ranked_underlay_candidates_with_open(payload_bytes, ttl_ms, traffic_class, None)
    }

    #[cfg(test)]
    fn ranked_underlay_candidates_with_open(
        &mut self,
        payload_bytes: usize,
        ttl_ms: u32,
        traffic_class: TrafficClass,
        has_udp_open: Option<&dyn Fn(usize) -> bool>,
    ) -> Vec<DatagramUnderlayCandidate> {
        self.ranked_underlay_candidates_for_purpose(
            payload_bytes,
            ttl_ms,
            traffic_class,
            has_udp_open,
            DatagramRoutePurpose::Payload,
        )
    }

    fn ranked_underlay_candidates_for_purpose(
        &mut self,
        payload_bytes: usize,
        ttl_ms: u32,
        traffic_class: TrafficClass,
        has_udp_open: Option<&dyn Fn(usize) -> bool>,
        purpose: DatagramRoutePurpose,
    ) -> Vec<DatagramUnderlayCandidate> {
        let mut candidates =
            datagram_underlay_candidates(&self.context, payload_bytes, ttl_ms, traffic_class);
        if !candidates
            .iter()
            .any(|candidate| candidate.key.underlay == UnderlayProtocol::Udp)
        {
            return candidates;
        }
        if self.udp.is_none() {
            self.udp = Some(Box::new(UdpDatagramClientAssociation::new(
                self.context.clone(),
            )));
        }
        let udp = self
            .udp
            .as_mut()
            .expect("UDP datagram association initialized");
        let ranked_udp = match has_udp_open {
            Some(has_open) => {
                udp.ranked_path_candidates_with_open(payload_bytes, ttl_ms, has_open, purpose)
            }
            None if purpose == DatagramRoutePurpose::Payload => {
                udp.ranked_path_candidates(payload_bytes, ttl_ms)
            }
            None => udp.ranked_path_candidates_for_purpose(payload_bytes, ttl_ms, purpose),
        };
        let now = std::time::Instant::now();
        candidates.retain_mut(|candidate| {
            if candidate.key.underlay != UnderlayProtocol::Udp {
                return true;
            }
            let Some(rank) = ranked_udp
                .iter()
                .position(|ranked| ranked.path_index == candidate.key.index)
            else {
                return false;
            };
            candidate.underlay_rank = rank;
            if udp.path_is_temporarily_suppressed(candidate.key.index, now) {
                candidate.live_carrier = false;
            }
            true
        });
        sort_datagram_underlay_candidates(&mut candidates);
        candidates
    }

    #[cfg(test)]
    fn feedback_timeout(&self, key: RelayPathKey, ttl_ms: u32) -> Duration {
        match key.underlay {
            UnderlayProtocol::Tcp => self
                .tcp
                .as_ref()
                .map(|tcp| tcp.feedback_timeout(key.index, ttl_ms)),
            UnderlayProtocol::Udp => self
                .udp
                .as_ref()
                .map(|udp| udp.feedback_timeout(key.index, ttl_ms)),
        }
        .unwrap_or_else(|| Duration::from_millis(u64::from(ttl_ms)))
    }

    fn pending_entry_limit(&self) -> usize {
        self.context
            .mux_limits
            .max_streams
            .min(
                self.context
                    .mux_limits
                    .max_datagram_queue_bytes
                    .saturating_div(64),
            )
            .max(1)
    }

    fn retain_pending(
        &mut self,
        flow_id: DatagramFlowId,
        datagram_id: DatagramId,
        pending: PendingProductDatagram,
    ) {
        if pending.payload.len() > self.context.mux_limits.max_datagram_queue_bytes {
            return;
        }
        let key = (flow_id.0, datagram_id.0);
        self.remove_pending(key);
        self.pending_expirations.insert((pending.expires_at, key));
        self.pending_retries.insert((pending.retry_at, key));
        self.pending_bytes = self.pending_bytes.saturating_add(pending.payload.len());
        self.pending.insert(key, pending);
        while self.pending.len() > self.pending_entry_limit()
            || self.pending_bytes > self.context.mux_limits.max_datagram_queue_bytes
        {
            let Some((_, oldest_key)) = self.pending_expirations.first().copied() else {
                break;
            };
            self.remove_pending(oldest_key);
        }
    }

    fn retain_owned_pending(
        &mut self,
        flow_id: DatagramFlowId,
        datagram_id: DatagramId,
        mut pending: PendingProductDatagram,
        budget: &super::owned_payload::DatagramPayloadBudget,
    ) -> bool {
        let key = (flow_id.0, datagram_id.0);
        let new_order = (pending.expires_at, key);
        self.prune_pending(tokio::time::Instant::now());
        if pending.payload.len() > self.context.mux_limits.max_datagram_queue_bytes {
            return false;
        }
        loop {
            if let Some(custody) = budget.try_acquire(flow_id, datagram_id, pending.payload.len()) {
                pending.custody = Some(custody);
                self.retain_pending(flow_id, datagram_id, pending);
                return self.pending.contains_key(&key);
            }
            let Some(oldest) = self.pending_expirations.first().copied() else {
                return false;
            };
            // Equivalent to insert-then-evict-oldest: the fresh request may
            // itself be oldest. Do not evict fresher state to make it fit.
            if new_order <= oldest {
                return false;
            }
            self.remove_pending(oldest.1);
            // Removing map custody cannot refund a retained native holder.
            // Try the same original budget again; finite eager map removal.
        }
    }

    fn remove_pending(&mut self, key: (u64, u64)) -> Option<PendingProductDatagram> {
        let pending = self.pending.remove(&key)?;
        if let Some(custody) = &pending.custody {
            custody.retire_interest();
        }
        self.pending_expirations.remove(&(pending.expires_at, key));
        self.pending_retries.remove(&(pending.retry_at, key));
        self.pending_bytes = self.pending_bytes.saturating_sub(pending.payload.len());
        Some(pending)
    }

    fn clear_pending(&mut self) {
        for pending in self.pending.values() {
            if let Some(custody) = &pending.custody {
                custody.retire_interest();
            }
        }
        self.pending.clear();
        self.pending_expirations.clear();
        self.pending_retries.clear();
        self.pending_bytes = 0;
    }

    fn set_pending_retry_at(&mut self, key: (u64, u64), retry_at: tokio::time::Instant) {
        let Some(pending) = self.pending.get_mut(&key) else {
            return;
        };
        Self::set_pending_retry_entry(&mut self.pending_retries, key, pending, retry_at);
    }

    fn set_pending_retry_entry(
        retries: &mut BTreeSet<(tokio::time::Instant, (u64, u64))>,
        key: (u64, u64),
        pending: &mut PendingProductDatagram,
        retry_at: tokio::time::Instant,
    ) {
        if pending.retry_at != retry_at {
            retries.remove(&(pending.retry_at, key));
            pending.retry_at = retry_at;
            retries.insert((retry_at, key));
        }
    }

    fn prune_pending(&mut self, now: tokio::time::Instant) {
        while let Some((expires_at, key)) = self.pending_expirations.first().copied() {
            if expires_at > now {
                break;
            }
            self.remove_pending(key);
        }
    }

    pub(in crate::runtime) fn next_retry_deadline(&self) -> Option<tokio::time::Instant> {
        self.pending_retries
            .first()
            .into_iter()
            .chain(self.pending_expirations.first())
            .map(|(deadline, _)| *deadline)
            .min()
    }

    fn next_due_pending_key(&self, now: tokio::time::Instant) -> Option<(u64, u64)> {
        self.pending_retries
            .first()
            .filter(|(retry_at, _)| *retry_at <= now)
            .map(|(_, key)| *key)
    }

    #[cfg(test)]
    pub(in crate::runtime) async fn retry_due_datagram(&mut self) -> Result<(), RuntimeError> {
        let now = tokio::time::Instant::now();
        self.prune_pending(now);
        let Some(key) = self.next_due_pending_key(now) else {
            return Ok(());
        };
        // The retained entry is never removed across a payload handoff await.
        let expires_at = self.pending[&key].expires_at;
        self.set_pending_retry_at(key, expires_at);
        let pending = self.pending.get(&key).expect("selected pending datagram");
        if pending.emissions >= MAX_DATAGRAM_EMISSIONS || pending.expires_at <= now {
            return Ok(());
        }
        let ttl_ms = datagram_remaining_ttl_ms(pending.expires_at);
        let payload_len = pending.payload.len();
        let traffic_class = pending.traffic_class;
        let attempted = pending.attempted_paths.clone();
        let candidates = self
            .ranked_underlay_candidates(payload_len, ttl_ms, traffic_class)
            .into_iter()
            .filter(|candidate| !attempted.contains(&candidate.key))
            .collect::<Vec<_>>();
        for (position, candidate) in candidates.iter().copied().enumerate() {
            let Some(result) = self
                .send_reserved_datagram(key, candidate.key, position + 1 < candidates.len())
                .await
            else {
                break;
            };
            match result {
                Ok(()) => {
                    let feedback_timeout = self.feedback_timeout(candidate.key, ttl_ms);
                    self.schedule_pending_feedback(key, feedback_timeout);
                    self.mark_flow_attached(DatagramFlowId(key.0));
                    return Ok(());
                }
                Err(DatagramPathSendError::NotAdmitted(_)) => {}
                Err(error) => {
                    self.refresh_detached_flows(tokio::time::Instant::now());
                    let source = datagram_path_send_error_into_runtime(error, payload_len);
                    if !datagram_underlay_error_is_retryable(&source)
                        && !matches!(
                            source,
                            RuntimeError::Datagram(DatagramError::PayloadTooLarge { .. })
                        )
                    {
                        return Err(source);
                    }
                }
            }
        }
        Ok(())
    }

    fn acknowledge_pending(
        &mut self,
        flow_id: DatagramFlowId,
        received: &[crate::protocol::OffsetRange],
    ) {
        if self.pending.is_empty() || received.is_empty() {
            return;
        }
        let mut acknowledged = smallvec::SmallVec::<[(u64, u64); 16]>::new();
        for range in received {
            if range.start >= range.end {
                continue;
            }
            for (&key, _) in self
                .pending
                .range((flow_id.0, range.start)..(flow_id.0, range.end))
            {
                acknowledged.push(key);
            }
        }
        for key in acknowledged {
            self.remove_pending(key);
        }
    }

    fn schedule_reinjection_after_path_failure(&mut self, key: RelayPathKey) {
        let now = tokio::time::Instant::now();
        let eligible = |pending: &PendingProductDatagram| {
            pending.emissions < MAX_DATAGRAM_EMISSIONS && pending.attempted_paths.contains(&key)
        };
        if !self.pending.is_empty() && self.pending.values().all(eligible) {
            // An outage of the sole attempted route moves the entire cohort
            // to one deadline. Rebuild from identity order instead of doing
            // N separate remove/insert operations. This is an exact all-entry
            // case, not a tuned cardinality cutoff. Drop old nodes first.
            self.pending_retries.clear();
            for pending in self.pending.values_mut() {
                // A forced retry is not expiry of the first feedback wait.
                pending.observation.cancel_feedback_wait();
                pending.retry_at = now;
            }
            self.pending_retries = self.pending.keys().map(|key| (now, *key)).collect();
        } else {
            // Disjoint field borrowing avoids a temporary list of affected
            // identities and a second map lookup for every changed entry.
            for (pending_key, pending) in &mut self.pending {
                if eligible(pending) {
                    pending.observation.cancel_feedback_wait();
                    Self::set_pending_retry_entry(
                        &mut self.pending_retries,
                        *pending_key,
                        pending,
                        now,
                    );
                }
            }
        }
        self.refresh_detached_flows(now);
    }

    fn mark_flow_attached(&mut self, flow_id: DatagramFlowId) {
        if let Some(flow) = self
            .product_flows
            .iter_mut()
            .find(|flow| flow.flow_id == flow_id)
        {
            flow.detached_since = None;
        }
    }

    fn refresh_detached_flows(&mut self, now: tokio::time::Instant) {
        let udp = self.udp.as_deref();
        #[cfg(test)]
        let tcp = self.tcp.as_deref();
        for flow in &mut self.product_flows {
            let attached = udp.is_some_and(|udp| udp.has_flow(flow.flow_id));
            #[cfg(test)]
            let attached = attached || tcp.is_some_and(|tcp| tcp.has_flow(flow.flow_id));
            if attached {
                flow.detached_since = None;
            } else {
                flow.detached_since.get_or_insert(now);
            }
        }
    }

    #[cfg(test)]
    pub(in crate::runtime) fn can_receive(&self) -> bool {
        self.udp
            .as_ref()
            .is_some_and(|association| association.has_open_path())
            || self
                .tcp
                .as_ref()
                .is_some_and(|association| association.has_open_path())
    }

    #[cfg(test)]
    pub(in crate::runtime) async fn next_carrier_frame(
        &mut self,
    ) -> Result<DatagramClientCarrierFrame, RuntimeError> {
        let udp_open = self
            .udp
            .as_ref()
            .is_some_and(|association| association.has_open_path());
        let tcp_open = self
            .tcp
            .as_ref()
            .is_some_and(|association| association.has_open_path());
        match (udp_open, tcp_open) {
            (true, true) => {
                let udp = self.udp.as_mut().expect("open UDP datagram association");
                let tcp = self.tcp.as_mut().expect("open TCP datagram association");
                tokio::select! {
                    event = udp.next_frame() => {
                        let (path_index, frame) = event?;
                        Ok(DatagramClientCarrierFrame::Udp { path_index, frame })
                    }
                    event = tcp.next_frame() => {
                        let (path_index, frame) = event?;
                        Ok(DatagramClientCarrierFrame::Tcp { path_index, frame })
                    },
                }
            }
            (true, false) => {
                let (path_index, frame) = self
                    .udp
                    .as_mut()
                    .expect("open UDP datagram association")
                    .next_frame()
                    .await?;
                Ok(DatagramClientCarrierFrame::Udp { path_index, frame })
            }
            (false, true) => {
                let (path_index, frame) = self
                    .tcp
                    .as_mut()
                    .expect("open TCP datagram association")
                    .next_frame()
                    .await?;
                Ok(DatagramClientCarrierFrame::Tcp { path_index, frame })
            }
            (false, false) => Err(RuntimeError::NoDatagramPath),
        }
    }

    #[cfg(test)]
    pub(in crate::runtime) async fn handle_carrier_frame(
        &mut self,
        event: DatagramClientCarrierFrame,
    ) -> Result<DatagramClientReceive, RuntimeError> {
        let (session_event, receipt_path) = match event {
            DatagramClientCarrierFrame::Tcp {
                path_index,
                frame: Ok(frame),
            } => {
                let result = self
                    .tcp
                    .as_mut()
                    .ok_or(RuntimeError::NoSchedulableTcpPath)?
                    .handle_frame(path_index, frame)
                    .await;
                let session_event = match result {
                    Ok(event) => event,
                    Err(error) => {
                        self.schedule_reinjection_after_path_failure(RelayPathKey {
                            underlay: UnderlayProtocol::Tcp,
                            index: path_index,
                        });
                        return Err(error);
                    }
                };
                (
                    session_event,
                    RelayPathKey {
                        underlay: UnderlayProtocol::Tcp,
                        index: path_index,
                    },
                )
            }
            DatagramClientCarrierFrame::Tcp {
                path_index,
                frame: Err(err),
            } => {
                if let Some(tcp) = self.tcp.as_mut() {
                    tcp.handle_receive_error(path_index);
                }
                self.schedule_reinjection_after_path_failure(RelayPathKey {
                    underlay: UnderlayProtocol::Tcp,
                    index: path_index,
                });
                return Err(err);
            }
            DatagramClientCarrierFrame::Udp {
                path_index,
                frame: Ok(frame),
            } => {
                let result = self
                    .udp
                    .as_mut()
                    .ok_or(RuntimeError::NoSchedulableUdpPath)?
                    .handle_frame(path_index, frame)
                    .await;
                let session_event = match result {
                    Ok(event) => event,
                    Err(error) => {
                        if client_udp_error_disposition(&error)
                            != ClientUdpErrorDisposition::Session
                        {
                            self.schedule_reinjection_after_path_failure(RelayPathKey {
                                underlay: UnderlayProtocol::Udp,
                                index: path_index,
                            });
                        }
                        return Err(error);
                    }
                };
                (
                    session_event,
                    RelayPathKey {
                        underlay: UnderlayProtocol::Udp,
                        index: path_index,
                    },
                )
            }
            DatagramClientCarrierFrame::Udp {
                path_index,
                frame: Err(err),
            } => {
                let disposition = client_udp_error_disposition(&err);
                let disposition = if let Some(udp) = self.udp.as_mut() {
                    udp.handle_receive_error(path_index, disposition).await
                } else {
                    disposition
                };
                if disposition != ClientUdpErrorDisposition::Session {
                    self.schedule_reinjection_after_path_failure(RelayPathKey {
                        underlay: UnderlayProtocol::Udp,
                        index: path_index,
                    });
                }
                return Err(err);
            }
        };
        match session_event {
            DatagramSessionEvent::Control => Ok(DatagramClientReceive::Control),
            DatagramSessionEvent::Feedback { flow_id, received } => {
                self.acknowledge_pending(flow_id, &received);
                Ok(DatagramClientReceive::Control)
            }
            DatagramSessionEvent::Received(received) => {
                self.admit_received_datagram(received, receipt_path)
            }
        }
    }

    #[cfg(test)]
    fn admit_received_datagram(
        &mut self,
        received: ReceivedDatagram,
        path: RelayPathKey,
    ) -> Result<DatagramClientReceive, RuntimeError> {
        let tcp_attachment_id = if path.underlay == UnderlayProtocol::Tcp {
            Some(
                self.tcp
                    .as_ref()
                    .and_then(|tcp| tcp.attachment_id(path.index))
                    .ok_or(RuntimeError::NoSchedulableTcpPath)?,
            )
        } else {
            None
        };
        let flow = self
            .product_flows
            .iter_mut()
            .find(|flow| flow.flow_id == received.flow_id)
            .ok_or(RuntimeError::Protocol("response for unknown datagram flow"))?;
        let receipt = match path.underlay {
            UnderlayProtocol::Udp => DatagramClientReceipt::Udp {
                path_index: path.index,
                flow_id: received.flow_id,
                datagram_id: received.datagram_id,
            },
            UnderlayProtocol::Tcp => DatagramClientReceipt::Tcp {
                path_index: path.index,
                attachment_id: tcp_attachment_id.expect("TCP receipt attachment resolved"),
                flow_id: received.flow_id,
                datagram_id: received.datagram_id,
                write_deadline: received.expires_at,
            },
        };
        match flow.received_responses.admit(
            received.datagram_id.0,
            DatagramPayloadIdentity::new(&received.payload),
        ) {
            Ok(DatagramAdmission::Duplicate) => {
                return Ok(DatagramClientReceive::Duplicate(receipt));
            }
            Ok(DatagramAdmission::Fresh) => {}
            Ok(DatagramAdmission::Retired) => {
                // The replay floor is not proof that this response was admitted.
                return Ok(DatagramClientReceive::Control);
            }
            Err(()) => {
                return Err(RuntimeError::Protocol(
                    "response datagram ID reused with a different payload",
                ));
            }
        }
        flow.telemetry_counter
            .record_datagram_from_peer(received.payload.len() as u64);
        Ok(DatagramClientReceive::Deliver {
            target: flow.target.clone(),
            payload: received.payload,
            receipt,
        })
    }

    #[cfg(test)]
    pub(in crate::runtime) async fn acknowledge_received(
        &mut self,
        receipt: DatagramClientReceipt,
    ) -> Result<(), RuntimeError> {
        match receipt {
            DatagramClientReceipt::Tcp {
                path_index,
                attachment_id,
                flow_id,
                datagram_id,
                write_deadline,
            } => {
                self.tcp
                    .as_mut()
                    .ok_or(RuntimeError::NoSchedulableTcpPath)?
                    .acknowledge(
                        path_index,
                        attachment_id,
                        flow_id,
                        datagram_id,
                        write_deadline,
                    )
                    .await
            }
            DatagramClientReceipt::Udp {
                path_index,
                flow_id,
                datagram_id,
            } => {
                self.udp
                    .as_mut()
                    .ok_or(RuntimeError::NoSchedulableUdpPath)?
                    .acknowledge(path_index, flow_id, datagram_id)
                    .await
            }
        }
    }

    /// Retire the logical Product lifetime independently of transport close
    /// publication.
    ///
    /// Idle expiry is authoritative even when a carrier cannot accept its
    /// best-effort `DGRAM_CLOSE` publication. Pending reinjection state and
    /// session ownership therefore leave with the Product flow, while the
    /// underlay-local flow identities remain available to `close()` long
    /// enough to publish the close when capacity permits.
    pub(in crate::runtime) fn complete_product_lifetime(&mut self) {
        self.clear_pending();
        for flow in self.product_flows.drain(..) {
            flow.telemetry_flow.complete();
        }
    }

    /// Converts the live association into one typed terminal intent. No
    /// Product owner remains inside the returned value, while every exact
    /// transport attachment remains owned until close or Drop settles it.
    #[cfg(test)]
    pub(in crate::runtime) fn begin_product_retirement(
        mut self,
    ) -> RetiringDatagramClientAssociation {
        self.complete_product_lifetime();
        RetiringDatagramClientAssociation { association: self }
    }

    #[cfg(test)]
    pub(in crate::runtime) async fn close(&mut self) -> Result<(), RuntimeError> {
        let udp_result = if let Some(udp) = &mut self.udp {
            udp.close().await
        } else {
            Ok(())
        };
        let tcp_result = if let Some(tcp) = &mut self.tcp {
            tcp.close().await
        } else {
            Ok(())
        };
        let result = udp_result.and(tcp_result);
        if result.is_ok() {
            self.complete_product_lifetime();
        }
        result
    }
}

fn datagram_underlay_candidates(
    context: &ClientPathContext,
    payload_bytes: usize,
    ttl_ms: u32,
    traffic_class: TrafficClass,
) -> Vec<DatagramUnderlayCandidate> {
    if ttl_ms == 0 {
        return Vec::new();
    }
    let freshness_budget_ms = f64::from(ttl_ms);
    let mut candidates = Vec::new();

    for (underlay_rank, path_index) in context
        .ordered_tcp_path_indices(traffic_class, payload_bytes)
        .into_iter()
        .enumerate()
    {
        let key = RelayPathKey {
            underlay: UnderlayProtocol::Tcp,
            index: path_index,
        };
        if let Some(eta_ms) = context.reliable_relay_path_eta_ms(key, traffic_class, payload_bytes)
            && eta_ms <= freshness_budget_ms
            && let Some(candidate) =
                datagram_underlay_candidate(context, key, eta_ms, underlay_rank)
        {
            candidates.push(candidate);
        }
    }

    for (underlay_rank, candidate) in context
        .ordered_udp_path_candidates_for_ttl(payload_bytes, ttl_ms)
        .into_iter()
        .enumerate()
    {
        let key = RelayPathKey {
            underlay: UnderlayProtocol::Udp,
            index: candidate.path_index,
        };
        if let Some(candidate) =
            datagram_underlay_candidate(context, key, candidate.eta_ms, underlay_rank)
        {
            candidates.push(candidate);
        }
    }

    if !candidates.is_empty() {
        let now = std::time::Instant::now();
        let health = context.health().lock().expect("client path health lock");
        for candidate in &mut candidates {
            candidate.live_carrier = health
                .path_record(candidate.key)
                .is_some_and(|record| record.can_open_on_current_carrier(now));
        }
    }

    sort_datagram_underlay_candidates(&mut candidates);
    candidates
}

fn datagram_underlay_candidate(
    context: &ClientPathContext,
    key: RelayPathKey,
    eta_ms: f64,
    underlay_rank: usize,
) -> Option<DatagramUnderlayCandidate> {
    let snapshot = context.reliable_path_snapshot(key)?;
    // UDP payload capability is independent of the routed service class. In
    // particular, DNS classified as Latency must not nominate a no_udp TCP path.
    if snapshot.policy.no_udp {
        return None;
    }
    Some(DatagramUnderlayCandidate {
        key,
        eta_ms,
        underlay_rank,
        backup: path_is_backup(snapshot),
        expensive: snapshot.policy.expensive,
        live_carrier: false,
        stable_order: (
            context.relay_path_member_ordinal(key),
            context.relay_path_config_ordinal(key),
            key.index,
            key.underlay,
        ),
    })
}

fn sort_datagram_underlay_candidates(candidates: &mut [DatagramUnderlayCandidate]) {
    let mut families = candidates.to_vec();
    families.sort_by(|left, right| {
        left.key
            .underlay
            .cmp(&right.key.underlay)
            .then_with(|| left.backup.cmp(&right.backup))
            .then_with(|| left.expensive.cmp(&right.expensive))
            .then_with(|| right.live_carrier.cmp(&left.live_carrier))
            .then_with(|| left.underlay_rank.cmp(&right.underlay_rank))
            .then_with(|| left.stable_order.cmp(&right.stable_order))
    });
    let (tcp, udp) = families.split_at(
        families.partition_point(|candidate| candidate.key.underlay == UnderlayProtocol::Tcp),
    );

    // Local rank includes readiness, suppression and hysteresis, not just ETA.
    // Preserve it within each policy tier and compare only the two heads.
    // Mixing local-rank and cross-family ETA comparisons in one sort permits
    // cycles. The merge instead produces one deterministic attempt order from
    // frozen values, without reading mutable health inside a comparator.
    // Within each `(backup, expensive)` tier, an already-authenticated live
    // carrier precedes a cold prospective carrier so live datagrams never block
    // behind a cold or blackholed handshake while standby opens cold peers.
    let mut tcp = tcp.iter().copied().peekable();
    let mut udp = udp.iter().copied().peekable();
    for candidate in candidates {
        let take_tcp = match (tcp.peek(), udp.peek()) {
            (Some(left), Some(right)) => left
                .backup
                .cmp(&right.backup)
                .then_with(|| left.expensive.cmp(&right.expensive))
                .then_with(|| right.live_carrier.cmp(&left.live_carrier))
                .then_with(|| left.eta_ms.total_cmp(&right.eta_ms))
                .then_with(|| left.stable_order.cmp(&right.stable_order))
                .is_le(),
            (Some(_), None) => true,
            (None, Some(_)) => false,
            (None, None) => unreachable!("one family entry remains per candidate"),
        };
        *candidate = if take_tcp {
            tcp.next().expect("selected TCP family head")
        } else {
            udp.next().expect("selected QUIC family head")
        };
    }
}

fn datagram_path_send_error_into_runtime(
    error: DatagramPathSendError,
    payload_bytes: usize,
) -> RuntimeError {
    match error {
        DatagramPathSendError::PayloadLimitExceeded { limit } => {
            RuntimeError::Datagram(DatagramError::PayloadTooLarge {
                actual: payload_bytes,
                limit,
            })
        }
        DatagramPathSendError::Timeout => RuntimeError::PathOpenTimedOut,
        #[cfg(test)]
        DatagramPathSendError::UdpPathOpen(source) => source,
        DatagramPathSendError::Runtime(source)
        | DatagramPathSendError::EmissionUncertain(source) => source,
        DatagramPathSendError::NotAdmitted(reason) => {
            RuntimeError::DatagramAdmissionRefused(reason.description())
        }
    }
}

pub(in crate::runtime) fn datagram_underlay_error_is_retryable(err: &RuntimeError) -> bool {
    if runtime_error_is_datagram_response_timeout(err) {
        return false;
    }
    if client_udp_error_disposition(err) == ClientUdpErrorDisposition::Session {
        return false;
    }
    matches!(
        err,
        RuntimeError::NoTcpPath
            | RuntimeError::NoSchedulableTcpPath
            | RuntimeError::NoSchedulableUdpPath
            | RuntimeError::Io(_)
            | RuntimeError::Tcp(_)
            | RuntimeError::Udp(_)
            | RuntimeError::Encrypted(_)
            | RuntimeError::QuicCarrier(_)
            | RuntimeError::Auth(_)
            | RuntimeError::RemotePathClosed(_)
            | RuntimeError::Protocol(_)
            | RuntimeError::PathOpenTimedOut
            | RuntimeError::PathHeartbeatTimeout
            | RuntimeError::ReliablePathSessionClosed
            | RuntimeError::ReliablePathRetired
    )
}

pub(in crate::runtime) fn runtime_error_is_datagram_response_timeout(err: &RuntimeError) -> bool {
    matches!(err, RuntimeError::DatagramResponseTimedOut)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::{ClientSecurityConfig, SharedSecret};
    use crate::performance::ResourceLimits;

    #[tokio::test(start_paused = true)]
    async fn expired_absolute_deadline_starts_no_product_or_path_work() {
        let context = mixed_capability_context(false, false);
        let telemetry = context.telemetry.clone();
        let mut association = DatagramClientAssociation::new(context.clone())
            .await
            .expect("deadline association");
        let target = TargetAddr::Ip("203.0.113.16:53".parse().expect("deadline target"));
        let deadline = tokio::time::Instant::now() + Duration::from_millis(1);
        // Construct the operation while half a millisecond remains, then hold
        // it until the original deadline. Converting the remainder to a new
        // millisecond lifetime at poll time would start forbidden work.
        tokio::time::advance(Duration::from_micros(500)).await;
        let send = association.send_to_fresh_datagram_until(
            target,
            Bytes::from_static(b"expired"),
            deadline,
            None,
            TrafficClass::Latency,
        );
        tokio::time::advance(Duration::from_micros(500)).await;
        assert!(matches!(
            send.await.expect("local expiry is not a carrier error"),
            DatagramClientSendOutcome::Expired,
        ));
        assert_eq!(context.datagram_candidate_attempts_for_test(), 0);
        assert!(association.product_flows.is_empty());
        assert!(association.pending.is_empty());
        assert_eq!(association.pending_bytes, 0);
        super::pending_index_tests::assert_pending_indexes(&association);
        assert_eq!(telemetry.snapshot().datagram.flows.opened, 0);
    }

    #[tokio::test(start_paused = true)]
    async fn expired_carrier_handoff_does_not_acquire_another_transport() {
        let context = mixed_capability_context(false, false);
        let mut association = DatagramClientAssociation::new(context.clone())
            .await
            .expect("deadline association");
        let deadline = tokio::time::Instant::now() + Duration::from_millis(1);
        tokio::time::advance(Duration::from_millis(1)).await;
        for underlay in [UnderlayProtocol::Tcp, UnderlayProtocol::Udp] {
            let result = association
                .send_on_path(
                    RelayPathKey { underlay, index: 0 },
                    DatagramPathSend {
                        target: TargetAddr::Ip("203.0.113.16:53".parse().expect("deadline target")),
                        flow_id: DatagramFlowId(0),
                        datagram_id: DatagramId(0),
                        payload: Bytes::from_static(b"expired after earlier work"),
                        setup_deadline: deadline,
                        product_deadline: deadline,
                        has_unattempted_alternative: true,
                        allow_rtt_sample: true,
                    },
                )
                .await;
            assert!(matches!(result, Err(DatagramPathSendError::Timeout)));
        }
        assert!(association.tcp.is_none());
        assert!(association.udp.is_none());
        assert!(association.pending.is_empty());
        assert_eq!(context.datagram_candidate_attempts_for_test(), 0);
    }

    fn owned_pending(
        id: u64,
        expires_at: tokio::time::Instant,
    ) -> (DatagramId, PendingProductDatagram) {
        (
            DatagramId(id),
            PendingProductDatagram {
                target: TargetAddr::Ip("203.0.113.9:53".parse().unwrap()),
                payload: Bytes::from_static(b"request"),
                traffic_class: TrafficClass::RealtimeDatagram,
                expires_at,
                retry_at: expires_at,
                observation: RetryObservation::default(),
                attempted_paths: Vec::new(),
                emissions: 0,
                custody: None,
            },
        )
    }

    #[tokio::test]
    async fn owned_pending_preserves_oldest_policy_and_cannot_steal_started_native_custody() {
        let mut context = request_paths(1);
        // Existing per-entry quantum is64: this makes the original count bound1.
        context.mux_limits.max_datagram_queue_bytes = 64;
        context.mux_limits.max_streams = 1;
        let budget = super::super::owned_payload::DatagramPayloadBudget::new(context.mux_limits);
        let mut association = DatagramClientAssociation::new(context).await.unwrap();
        let now = tokio::time::Instant::now();
        let (id, pending) = owned_pending(1, now + Duration::from_secs(60));
        assert!(association.retain_owned_pending(DatagramFlowId(1), id, pending, &budget));
        let native = association.pending[&(1, 1)]
            .custody
            .as_ref()
            .unwrap()
            .clone();
        let (id, older) = owned_pending(2, now + Duration::from_secs(30));
        assert!(!association.retain_owned_pending(DatagramFlowId(1), id, older, &budget));
        assert!(
            association.pending.contains_key(&(1, 1)),
            "a new oldest message cannot evict fresher state"
        );
        let (id, newer) = owned_pending(3, now + Duration::from_secs(90));
        assert!(!association.retain_owned_pending(DatagramFlowId(1), id, newer, &budget));
        assert!(association.pending.is_empty());
        assert!(
            association.pending_expirations.is_empty() && association.pending_retries.is_empty()
        );
        assert!(
            budget
                .try_acquire(DatagramFlowId(1), DatagramId(4), 1)
                .is_none(),
            "native job still owns original count/bytes"
        );
        drop(native);
        let (id, newer) = owned_pending(4, now + Duration::from_secs(90));
        assert!(association.retain_owned_pending(DatagramFlowId(1), id, newer, &budget));
        assert_eq!(association.pending_expirations.len(), 1);
        assert_eq!(association.pending_retries.len(), 1);
    }

    #[tokio::test]
    async fn synchronous_reservation_uses_same_two_possible_write_bound_and_late_settlement_cannot_recreate_ack()
     {
        let context = request_paths(4);
        let budget = super::super::owned_payload::DatagramPayloadBudget::new(context.mux_limits);
        let mut association = DatagramClientAssociation::new(context).await.unwrap();
        let deadline = tokio::time::Instant::now() + Duration::from_secs(60);
        let (id, pending) = owned_pending(1, deadline);
        assert!(association.retain_owned_pending(DatagramFlowId(1), id, pending, &budget));
        let path = |index| RelayPathKey {
            underlay: UnderlayProtocol::Tcp,
            index,
        };
        assert!(
            association
                .reserve_datagram_attempt((1, 1), path(0), true)
                .is_some()
        );
        association.settle_datagram_attempt((1, 1), &Err(DatagramPathSendError::Timeout));
        assert_eq!(association.pending[&(1, 1)].emissions, 0);
        assert!(
            association
                .reserve_datagram_attempt((1, 1), path(0), true)
                .is_none(),
            "definite refusal does not repeat the same candidate"
        );
        assert!(
            association
                .reserve_datagram_attempt((1, 1), path(1), true)
                .is_some()
        );
        association.settle_datagram_attempt(
            (1, 1),
            &Err(DatagramPathSendError::EmissionUncertain(
                RuntimeError::ReliablePathRetired,
            )),
        );
        assert!(
            association
                .reserve_datagram_attempt((1, 1), path(2), true)
                .is_some()
        );
        assert_eq!(association.pending[&(1, 1)].emissions, 2);
        assert!(
            association
                .reserve_datagram_attempt((1, 1), path(3), false)
                .is_none()
        );
        assert_eq!(association.next_retry_deadline(), Some(deadline));
        let native = association.pending[&(1, 1)]
            .custody
            .as_ref()
            .unwrap()
            .clone();
        association.acknowledge_pending(
            DatagramFlowId(1),
            &[crate::protocol::OffsetRange { start: 1, end: 2 }],
        );
        association.settle_datagram_attempt((1, 1), &Err(DatagramPathSendError::Timeout));
        assert!(association.pending.is_empty());
        assert!(
            association.pending_expirations.is_empty() && association.pending_retries.is_empty()
        );
        assert!(native.covers(DatagramFlowId(1), DatagramId(1), b"request".len()));
    }

    fn request_paths(count: usize) -> ClientPathContext {
        candidate_context((0..count).map(|index| {
            format!("tcp://127.0.0.1:{}?max-tcp-carriers=1&initial-srtt-s=0.02&initial-rate-mbps=100", 16220 + index)
                .parse().expect("request accounting path")
        }).collect())
    }

    fn three_request_paths() -> ClientPathContext {
        request_paths(3)
    }

    #[tokio::test(start_paused = true)]
    async fn acquisition_consuming_original_lifetime_is_local_expiry_without_emission() {
        let context = request_paths(1);
        let mut association = DatagramClientAssociation::new(context.clone())
            .await
            .unwrap();
        association
            .scripted_sends
            .push_back(Some(Err(DatagramPathSendError::Timeout)));
        association.scripted_timeout_at_original_deadline = true;
        // Above the configured 20 ms initial RTT, below the fresh carrier PTO.
        let lifetime = Duration::from_millis(50);
        let deadline = tokio::time::Instant::now() + lifetime;
        let mut send = Box::pin(association.send_to_fresh_datagram_until(
            TargetAddr::Ip("203.0.113.36:53".parse().unwrap()),
            Bytes::from_static(b"request"),
            deadline,
            None,
            TrafficClass::RealtimeDatagram,
        ));
        assert!(futures::poll!(&mut send).is_pending());
        tokio::time::advance(lifetime).await;
        assert!(matches!(send.await, Ok(DatagramClientSendOutcome::Expired)));
        assert_eq!(association.observed_sends.len(), 1);
        assert_eq!(association.observed_sends[0].2, deadline);
        assert_eq!(context.datagram_candidate_attempts_for_test(), 1);
        assert!(association.pending.is_empty());
        assert_eq!(association.pending_bytes, 0);
        super::pending_index_tests::assert_pending_indexes(&association);
        assert_eq!(association.next_retry_deadline(), None);
    }

    #[tokio::test(start_paused = true)]
    async fn acquisition_expiry_preserves_earlier_possible_emission() {
        let context = request_paths(2);
        let mut association = DatagramClientAssociation::new(context.clone())
            .await
            .unwrap();
        association.scripted_sends = [
            Some(Err(DatagramPathSendError::EmissionUncertain(
                RuntimeError::ReliablePathSessionClosed,
            ))),
            Some(Err(DatagramPathSendError::Timeout)),
        ]
        .into_iter()
        .collect();
        association.scripted_timeout_at_original_deadline = true;
        let lifetime = Duration::from_millis(50);
        let deadline = tokio::time::Instant::now() + lifetime;
        let mut send = Box::pin(association.send_to_fresh_datagram_until(
            TargetAddr::Ip("203.0.113.37:53".parse().unwrap()),
            Bytes::from_static(b"request"),
            deadline,
            None,
            TrafficClass::RealtimeDatagram,
        ));
        assert!(futures::poll!(&mut send).is_pending());
        tokio::time::advance(lifetime).await;
        assert!(matches!(
            send.await,
            Ok(DatagramClientSendOutcome::EmissionUncertain)
        ));
        assert_eq!(association.observed_sends.len(), 2);
        assert_eq!(association.observed_sends[0], association.observed_sends[1]);
        assert_eq!(context.datagram_candidate_attempts_for_test(), 2);
        let pending = association.pending.values().next().unwrap();
        assert_eq!(
            pending.emissions, 1,
            "refund only the definite no-emission timeout"
        );
        assert_eq!(pending.expires_at, deadline);
        assert_eq!(pending.retry_at, deadline);
        association.retry_due_datagram().await.unwrap();
        assert!(association.pending.is_empty());
        assert_eq!(association.pending_bytes, 0);
        super::pending_index_tests::assert_pending_indexes(&association);
        assert_eq!(context.datagram_candidate_attempts_for_test(), 2);
    }

    #[tokio::test]
    async fn possible_request_writes_exhaust_existing_two_attempt_bound() {
        let context = three_request_paths();
        let mut association = DatagramClientAssociation::new(context.clone())
            .await
            .unwrap();
        assert_eq!(
            association
                .ranked_underlay_candidates(8, 30_000, TrafficClass::RealtimeDatagram)
                .len(),
            3
        );
        association.scripted_sends = (0..3)
            .map(|_| {
                Some(Err(DatagramPathSendError::EmissionUncertain(
                    RuntimeError::ReliablePathSessionClosed,
                )))
            })
            .collect();
        let deadline = tokio::time::Instant::now() + Duration::from_secs(30);
        let result = association
            .send_to_fresh_datagram_until(
                TargetAddr::Ip("203.0.113.31:53".parse().unwrap()),
                Bytes::from_static(b"request"),
                deadline,
                None,
                TrafficClass::RealtimeDatagram,
            )
            .await;
        assert!(matches!(
            result,
            Ok(DatagramClientSendOutcome::EmissionUncertain)
        ));
        assert_eq!(association.observed_sends.len(), MAX_DATAGRAM_EMISSIONS);
        assert_eq!(
            association.scripted_sends.len(),
            1,
            "third possible copy must never be attempted"
        );
        assert_eq!(context.datagram_candidate_attempts_for_test(), 2);
        let pending = association.pending.values().next().unwrap();
        assert_eq!(pending.emissions, 2);
        assert_eq!(pending.expires_at, deadline);
        assert_eq!(pending.retry_at, deadline);
        assert!(
            association
                .observed_sends
                .iter()
                .all(|attempt| *attempt == association.observed_sends[0])
        );
    }

    #[tokio::test]
    async fn definite_request_refusal_refunds_but_possible_write_does_not() {
        let mut association = DatagramClientAssociation::new(three_request_paths())
            .await
            .unwrap();
        association.scripted_sends = [
            Some(Err(DatagramPathSendError::NotAdmitted(
                super::super::policy::DatagramLocalRefusal::QueuePressure,
            ))),
            Some(Err(DatagramPathSendError::EmissionUncertain(
                RuntimeError::PathOpenTimedOut,
            ))),
            Some(Ok(())),
        ]
        .into_iter()
        .collect();
        let deadline = tokio::time::Instant::now() + Duration::from_secs(30);
        let result = association
            .send_to_fresh_datagram_until(
                TargetAddr::Ip("203.0.113.32:53".parse().unwrap()),
                Bytes::from_static(b"request"),
                deadline,
                None,
                TrafficClass::RealtimeDatagram,
            )
            .await;
        assert!(matches!(result, Ok(DatagramClientSendOutcome::Submitted)));
        assert_eq!(association.observed_sends.len(), 3);
        assert_eq!(association.pending.values().next().unwrap().emissions, 2);
        assert!(
            association
                .observed_sends
                .iter()
                .all(|attempt| *attempt == association.observed_sends[0])
        );
    }

    #[tokio::test]
    async fn request_pressure_is_explicit_discard_without_retained_retry_or_spin() {
        let context = three_request_paths();
        let mut association = DatagramClientAssociation::new(context.clone())
            .await
            .unwrap();
        association.scripted_sends = (0..3)
            .map(|_| {
                Some(Err(DatagramPathSendError::NotAdmitted(
                    super::super::policy::DatagramLocalRefusal::QueuePressure,
                )))
            })
            .collect();
        let result = association
            .send_to_fresh_datagram_until(
                TargetAddr::Ip("203.0.113.33:53".parse().unwrap()),
                Bytes::from_static(b"request"),
                tokio::time::Instant::now() + Duration::from_secs(30),
                None,
                TrafficClass::RealtimeDatagram,
            )
            .await;
        assert!(matches!(result, Ok(DatagramClientSendOutcome::Discarded)));
        assert_eq!(association.observed_sends.len(), 3);
        assert!(association.pending.is_empty());
        assert_eq!(association.pending_bytes, 0);
        super::pending_index_tests::assert_pending_indexes(&association);
        assert_eq!(association.next_retry_deadline(), None);
        association.retry_due_datagram().await.unwrap();
        assert_eq!(context.datagram_candidate_attempts_for_test(), 3);
    }

    #[tokio::test(start_paused = true)]
    async fn cancelled_initial_request_keeps_reservation_until_original_expiry() {
        let mut association = DatagramClientAssociation::new(three_request_paths())
            .await
            .unwrap();
        association.scripted_sends.push_back(None);
        let deadline = tokio::time::Instant::now() + Duration::from_secs(30);
        let mut send = Box::pin(association.send_to_fresh_datagram_until(
            TargetAddr::Ip("203.0.113.34:53".parse().unwrap()),
            Bytes::from_static(b"request"),
            deadline,
            None,
            TrafficClass::RealtimeDatagram,
        ));
        assert!(futures::poll!(&mut send).is_pending());
        drop(send);
        super::pending_index_tests::assert_pending_indexes(&association);
        assert_eq!(association.observed_sends.len(), 1);
        let pending = association.pending.values().next().unwrap();
        assert_eq!(pending.emissions, 1);
        assert_eq!(pending.retry_at, deadline);
        assert_eq!(association.pending_bytes, b"request".len());
        tokio::time::advance(Duration::from_secs(30)).await;
        association.retry_due_datagram().await.unwrap();
        assert!(association.pending.is_empty());
        assert_eq!(association.pending_bytes, 0);
        super::pending_index_tests::assert_pending_indexes(&association);
        assert_eq!(association.observed_sends.len(), 1);
    }

    #[tokio::test]
    async fn cancelled_retry_does_not_remove_pending_identity_or_previous_charge() {
        let mut association = DatagramClientAssociation::new(three_request_paths())
            .await
            .unwrap();
        association.scripted_sends.push_back(Some(Ok(())));
        let deadline = tokio::time::Instant::now() + Duration::from_secs(30);
        association
            .send_to_fresh_datagram_until(
                TargetAddr::Ip("203.0.113.35:53".parse().unwrap()),
                Bytes::from_static(b"request"),
                deadline,
                None,
                TrafficClass::RealtimeDatagram,
            )
            .await
            .unwrap();
        let key = *association.pending.keys().next().unwrap();
        association.set_pending_retry_at(key, tokio::time::Instant::now());
        association.scripted_sends.push_back(None);
        let mut retry = Box::pin(association.retry_due_datagram());
        assert!(futures::poll!(&mut retry).is_pending());
        drop(retry);
        super::pending_index_tests::assert_pending_indexes(&association);
        let pending = association
            .pending
            .get(&key)
            .expect("cancelled retry keeps original entry");
        assert_eq!(pending.emissions, 2);
        assert_eq!(pending.expires_at, deadline);
        assert_eq!(pending.retry_at, deadline);
        assert_eq!(association.observed_sends.len(), 2);
        assert_eq!(association.observed_sends[0], association.observed_sends[1]);
        let retirement = association.begin_product_retirement();
        assert!(retirement.association.pending.is_empty());
        assert_eq!(retirement.association.pending_bytes, 0);
        super::pending_index_tests::assert_pending_indexes(&retirement.association);
    }

    fn candidate_context(paths: Vec<crate::transport::PathSpec>) -> ClientPathContext {
        let security = ClientSecurityConfig::for_test(
            SharedSecret::new(b"0123456789abcdef0123456789abcdef".to_vec())
                .expect("candidate test secret"),
        );
        ClientPathContext::new(paths, security, ResourceLimits::default())
            .expect("candidate test context")
    }

    fn mixed_capability_context(no_tcp_udp: bool, no_quic_udp: bool) -> ClientPathContext {
        let mut tcp: crate::transport::PathSpec =
            "tcp://127.0.0.1:16192?max-tcp-carriers=1&initial-srtt-s=0.02&initial-rate-mbps=100"
                .parse()
                .expect("TCP candidate");
        let mut quic: crate::transport::PathSpec =
            "quic://127.0.0.1:16193?initial-srtt-s=0.02&initial-rate-mbps=100"
                .parse()
                .expect("QUIC candidate");
        tcp.metadata.policy.no_udp = no_tcp_udp;
        quic.metadata.policy.no_udp = no_quic_udp;
        candidate_context(vec![tcp, quic])
    }

    fn frozen_candidate(
        underlay: UnderlayProtocol,
        index: usize,
        underlay_rank: usize,
        eta_ms: f64,
        backup: bool,
    ) -> DatagramUnderlayCandidate {
        DatagramUnderlayCandidate {
            key: RelayPathKey { underlay, index },
            eta_ms,
            underlay_rank,
            backup,
            expensive: false,
            live_carrier: false,
            stable_order: (0, index, index, underlay),
        }
    }

    #[tokio::test]
    async fn live_authenticated_carrier_precedes_cold_peer_within_policy_tier() {
        let cold_quic: crate::transport::PathSpec =
            "quic://127.0.0.1:16240?initial-srtt-s=0.01&initial-rate-mbps=100"
                .parse()
                .expect("cold quic");
        let live_tcp: crate::transport::PathSpec =
            "tcp://127.0.0.1:16241?max-tcp-carriers=1&initial-srtt-s=0.10&initial-rate-mbps=100"
                .parse()
                .expect("live tcp");
        let context = candidate_context(vec![cold_quic.clone(), live_tcp.clone()]);
        let tcp_key = RelayPathKey {
            underlay: UnderlayProtocol::Tcp,
            index: 0,
        };
        let udp_key = RelayPathKey {
            underlay: UnderlayProtocol::Udp,
            index: 0,
        };
        // Both cold: faster cold QUIC precedes slower cold TCP.
        let both_cold =
            datagram_underlay_candidates(&context, 200, 30_000, TrafficClass::RealtimeDatagram);
        assert_eq!(both_cold[0].key, udp_key);

        // Once TCP is live and authenticated, it precedes cold QUIC in the same tier.
        context.install_relay_path_instance_for_test(crate::model::path::RelayPathInstance {
            key: tcp_key,
            path_instance_id: crate::model::path::next_carrier_path_instance_id(),
            attachment_id: 1,
        });
        let tcp_live =
            datagram_underlay_candidates(&context, 200, 30_000, TrafficClass::RealtimeDatagram);
        assert_eq!(tcp_live[0].key, tcp_key);
        assert!(tcp_live[0].live_carrier);
        assert!(!tcp_live[1].live_carrier);

        // Once QUIC also authenticates, both are live and faster QUIC wins on ETA.
        context.install_relay_path_instance_for_test(crate::model::path::RelayPathInstance {
            key: udp_key,
            path_instance_id: crate::model::path::next_carrier_path_instance_id(),
            attachment_id: 2,
        });
        let both_live =
            datagram_underlay_candidates(&context, 200, 30_000, TrafficClass::RealtimeDatagram);
        assert_eq!(both_live[0].key, udp_key);
        assert!(both_live[0].live_carrier && both_live[1].live_carrier);

        // Policy tiers (backup / expensive) remain stricter than live readiness.
        let mut expensive_tcp = live_tcp;
        expensive_tcp.metadata.policy.expensive = true;
        let tiered_ctx = candidate_context(vec![cold_quic, expensive_tcp]);
        tiered_ctx.install_relay_path_instance_for_test(crate::model::path::RelayPathInstance {
            key: tcp_key,
            path_instance_id: crate::model::path::next_carrier_path_instance_id(),
            attachment_id: 3,
        });
        let tiered =
            datagram_underlay_candidates(&tiered_ctx, 200, 30_000, TrafficClass::RealtimeDatagram);
        assert_eq!(
            tiered[0].key, udp_key,
            "live expensive carrier must not overtake a cold inexpensive carrier"
        );
    }

    #[tokio::test]
    async fn mixed_merge_preserves_suppression_order_that_makes_pairwise_sort_cyclic() {
        let paths = [
            "quic://127.0.0.1:16194?initial-srtt-s=0.02&initial-rate-mbps=100",
            "quic://127.0.0.1:16195?initial-srtt-s=0.06&initial-rate-mbps=100",
            "tcp://127.0.0.1:16196?max-tcp-carriers=1&initial-srtt-s=0.04&initial-rate-mbps=100",
        ]
        .into_iter()
        .map(|path| path.parse().expect("mixed cycle path"))
        .collect();
        let context = candidate_context(paths);
        let mut udp = UdpDatagramClientAssociation::new(context.clone());
        // A real carrier-failure suppression prefers the slower survivor; the
        // fast path remains a last resort once the survivor has been tried.
        udp.suppress_path_after_carrier_failure(0, Duration::from_secs(1), 30_000);
        let mut association = DatagramClientAssociation::new(context)
            .await
            .expect("mixed cycle association");
        association.udp = Some(Box::new(udp));
        let candidates =
            association.ranked_underlay_candidates(64, 30_000, TrafficClass::RealtimeDatagram);
        assert_eq!(candidates.len(), 3);
        let find = |underlay, index| {
            candidates
                .iter()
                .find(|candidate| {
                    candidate.key.underlay == underlay && candidate.key.index == index
                })
                .expect("cycle candidate")
        };
        let fast = find(UnderlayProtocol::Udp, 0);
        let survivor = find(UnderlayProtocol::Udp, 1);
        let tcp = find(UnderlayProtocol::Tcp, 0);
        // The old comparator yields survivor < fast < TCP < survivor.
        assert!(survivor.underlay_rank < fast.underlay_rank);
        assert!(fast.eta_ms < tcp.eta_ms);
        assert!(tcp.eta_ms < survivor.eta_ms);
        assert_eq!(candidates, vec![*tcp, *survivor, *fast]);
    }

    #[tokio::test]
    async fn mixed_merge_exposes_cold_regular_before_evidenced_backup() {
        let mut backup: crate::transport::PathSpec =
            "quic://127.0.0.1:16230?initial-srtt-s=0.01&initial-rate-mbps=100"
                .parse()
                .expect("evidenced backup");
        backup.metadata.policy.backup = true;
        let cold = "quic://127.0.0.1:16231".parse().expect("cold regular");
        let tcp =
            "tcp://127.0.0.1:16232?max-tcp-carriers=1&initial-srtt-s=0.02&initial-rate-mbps=100"
                .parse()
                .expect("regular TCP");
        let context = candidate_context(vec![backup, cold, tcp]);
        let mut association = DatagramClientAssociation::new(context)
            .await
            .expect("association");
        let candidates =
            association.ranked_underlay_candidates(64, 30_000, TrafficClass::RealtimeDatagram);
        assert_eq!(candidates.len(), 3);
        assert!(!candidates[0].backup && !candidates[1].backup);
        assert!(candidates[2].backup);
        assert_eq!(
            candidates[2].key,
            RelayPathKey {
                underlay: UnderlayProtocol::Udp,
                index: 0
            }
        );
        assert!(candidates[..2].iter().any(|candidate| candidate.key
            == RelayPathKey {
                underlay: UnderlayProtocol::Udp,
                index: 1,
            }));
    }

    #[test]
    fn mixed_merge_is_independent_of_input_permutation_and_keeps_family_order() {
        let original = [
            frozen_candidate(UnderlayProtocol::Udp, 0, 0, 30.0, false),
            frozen_candidate(UnderlayProtocol::Udp, 1, 1, 10.0, false),
            frozen_candidate(UnderlayProtocol::Tcp, 2, 0, 20.0, false),
        ];
        let expected = [original[2], original[0], original[1]];
        for indices in [
            [0, 1, 2],
            [0, 2, 1],
            [1, 0, 2],
            [1, 2, 0],
            [2, 0, 1],
            [2, 1, 0],
        ] {
            let mut candidates = indices.map(|index| original[index]);
            sort_datagram_underlay_candidates(&mut candidates);
            assert_eq!(candidates, expected);
            sort_datagram_underlay_candidates(&mut candidates);
            assert_eq!(candidates, expected, "merging is idempotent");
        }
    }

    #[test]
    fn mixed_merge_applies_backup_tier_before_family_rank_and_head_eta() {
        let tcp_backup = frozen_candidate(UnderlayProtocol::Tcp, 0, 0, 1.0, true);
        let tcp_regular = frozen_candidate(UnderlayProtocol::Tcp, 1, 1, 40.0, false);
        let udp_backup = frozen_candidate(UnderlayProtocol::Udp, 2, 0, 2.0, true);
        let udp_regular = frozen_candidate(UnderlayProtocol::Udp, 3, 1, 30.0, false);
        let mut candidates = [tcp_backup, tcp_regular, udp_backup, udp_regular];
        sort_datagram_underlay_candidates(&mut candidates);
        assert_eq!(
            candidates,
            [udp_regular, tcp_regular, tcp_backup, udp_backup]
        );
    }

    #[test]
    fn mixed_merge_uses_frozen_stable_ties_and_handles_one_family_or_no_paths() {
        let tcp = frozen_candidate(UnderlayProtocol::Tcp, 1, 0, 10.0, false);
        let udp = frozen_candidate(UnderlayProtocol::Udp, 0, 0, 10.0, false);
        for mut candidates in [[tcp, udp], [udp, tcp]] {
            sort_datagram_underlay_candidates(&mut candidates);
            assert_eq!(candidates, [udp, tcp]);
        }
        let later = frozen_candidate(UnderlayProtocol::Udp, 2, 1, 1.0, false);
        let mut only_udp = [later, udp];
        sort_datagram_underlay_candidates(&mut only_udp);
        assert_eq!(only_udp, [udp, later]);
        sort_datagram_underlay_candidates(&mut []);
    }

    #[tokio::test]
    async fn mixed_merge_does_not_reread_policy_after_candidate_capture() {
        let context = mixed_capability_context(false, false);
        let mut candidates =
            datagram_underlay_candidates(&context, 64, 30_000, TrafficClass::Latency);
        let captured = candidates.clone();
        context.health().lock().expect("candidate health").udp[0].install_udp_peer_usage(
            crate::protocol::PathId(0),
            crate::model::path::next_carrier_path_instance_id(),
            1,
            0,
            crate::protocol::PathUsage::Backup,
        );
        assert!(path_is_backup(
            context.udp_path_snapshot(0).expect("QUIC snapshot")
        ));
        candidates.reverse();
        sort_datagram_underlay_candidates(&mut candidates);
        assert_eq!(candidates, captured);
        let refreshed = datagram_underlay_candidates(&context, 64, 30_000, TrafficClass::Latency);
        assert!(refreshed.iter().any(|candidate| {
            candidate.key.underlay == UnderlayProtocol::Udp && candidate.backup
        }));
    }

    #[tokio::test]
    async fn datagram_capability_is_independent_of_service_class_and_carrier_family() {
        for (no_tcp_udp, no_quic_udp) in
            [(false, false), (true, false), (false, true), (true, true)]
        {
            let context = mixed_capability_context(no_tcp_udp, no_quic_udp);
            for traffic_class in [TrafficClass::Latency, TrafficClass::RealtimeDatagram] {
                let candidates = datagram_underlay_candidates(&context, 64, 30_000, traffic_class);
                assert_eq!(
                    candidates
                        .iter()
                        .any(|candidate| candidate.key.underlay == UnderlayProtocol::Tcp),
                    !no_tcp_udp,
                    "TCP payload capability with {traffic_class:?}",
                );
                assert_eq!(
                    candidates
                        .iter()
                        .any(|candidate| candidate.key.underlay == UnderlayProtocol::Udp),
                    !no_quic_udp,
                    "QUIC payload capability with {traffic_class:?}",
                );
            }
            assert!(
                context
                    .ordered_tcp_path_indices(TrafficClass::Latency, 64)
                    .contains(&0),
                "no_udp does not disable latency-sensitive TCP streams",
            );
        }
    }

    #[tokio::test]
    async fn product_completion_is_authoritative_before_transport_close() {
        let security = ClientSecurityConfig::for_test(
            SharedSecret::new(b"0123456789abcdef0123456789abcdef".to_vec())
                .expect("association test secret"),
        );
        let context = ClientPathContext::new(
            vec![
                "quic://127.0.0.1:16191"
                    .parse()
                    .expect("association test path"),
            ],
            security,
            ResourceLimits::default(),
        )
        .expect("association test context");
        let telemetry = context.telemetry.clone();
        let mut association = DatagramClientAssociation::new(context)
            .await
            .expect("association");
        association
            .allocate_product_datagram(TargetAddr::Ip(
                "203.0.113.19:443".parse().expect("association target"),
            ))
            .expect("logical datagram flow");

        let active = telemetry.snapshot();
        assert_eq!(active.datagram.flows.opened, 1);
        assert_eq!(active.datagram.flows.active, 1);
        assert_eq!(association.product_flows.len(), 1);

        let retirement = association.begin_product_retirement();

        let retired = telemetry.snapshot();
        assert_eq!(retired.datagram.flows.active, 0);
        assert_eq!(retired.datagram.flows.completed, 1);
        assert_eq!(retired.datagram.flows.failed, 0);
        assert!(retirement.association.product_flows.is_empty());
        assert!(retirement.association.pending.is_empty());
        assert_eq!(retirement.association.pending_bytes, 0);
        super::pending_index_tests::assert_pending_indexes(&retirement.association);
    }

    #[tokio::test]
    async fn retired_response_has_no_receipt_but_retained_duplicate_does() {
        let security = ClientSecurityConfig::for_test(
            SharedSecret::new(b"0123456789abcdef0123456789abcdef".to_vec())
                .expect("association test secret"),
        );
        let context = ClientPathContext::new(
            vec!["quic://127.0.0.1:16191".parse().expect("test path")],
            security,
            ResourceLimits {
                max_ack_ranges: 2,
                ..ResourceLimits::default()
            },
        )
        .expect("association test context");
        let newest = 1000; // A sparse jump larger than the two-entry bound.
        let telemetry = context.telemetry.clone();
        let mut association = DatagramClientAssociation::new(context)
            .await
            .expect("association");
        let (flow_id, _, _) = association
            .allocate_product_datagram(TargetAddr::Ip("203.0.113.19:443".parse().expect("target")))
            .expect("logical datagram flow");
        let path = RelayPathKey {
            underlay: UnderlayProtocol::Udp,
            index: 0,
        };
        let received = |id, payload| ReceivedDatagram {
            flow_id,
            datagram_id: DatagramId(id),
            expires_at: tokio::time::Instant::now() + Duration::from_secs(1),
            payload: Bytes::from_static(payload),
        };
        // Sparse first arrival must not retire the unseen lower ID while history
        // has space. Then real count pressure retires both admitted and unseen IDs.
        for (id, payload) in [
            (newest, b"newest".as_slice()),
            (0, b"earlier"),
            (1, b"filler"),
            (3, b"filler"),
            (4, b"filler"),
        ] {
            assert!(matches!(
                association
                    .admit_received_datagram(received(id, payload), path)
                    .unwrap(),
                DatagramClientReceive::Deliver { .. }
            ));
            if id == 0 {
                assert!(matches!(
                    association
                        .admit_received_datagram(received(id, payload), path)
                        .unwrap(),
                    DatagramClientReceive::Duplicate(_)
                ));
            }
        }
        for (id, payload) in [(0, b"earlier".as_slice()), (2, b"unseen")] {
            assert!(
                matches!(
                    association
                        .admit_received_datagram(received(id, payload), path)
                        .unwrap(),
                    DatagramClientReceive::Control
                ),
                "retirement cannot authorize an edge receipt"
            );
        }
        assert!(matches!(
            association
                .admit_received_datagram(received(newest, b"newest"), path)
                .unwrap(),
            DatagramClientReceive::Duplicate(_)
        ));
        assert!(matches!(
            association
                .admit_received_datagram(received(newest + 1, b"next"), path)
                .unwrap(),
            DatagramClientReceive::Deliver { .. }
        ));
        let snapshot = telemetry.snapshot();
        assert_eq!(snapshot.datagram.io.from_peer_packets, 6);
        assert_eq!(snapshot.datagram.io.from_peer_bytes, 35);
    }
}

#[cfg(test)]
#[path = "tests_pending_index.rs"]
mod pending_index_tests;

#[cfg(test)]
#[path = "tests_pending_cost.rs"]
mod pending_cost_tests;
