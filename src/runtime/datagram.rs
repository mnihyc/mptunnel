//! Product datagram orchestration across TCP and QUIC carrier paths.

use super::RuntimeError;
use crate::config::ClientSecurityConfig;
use crate::mux::MuxLimits;
use crate::mux::datagram::DatagramError;
use crate::performance::ResourceLimits;
use crate::protocol::codec::CodecLimits;
use crate::protocol::frame::datagram_feedback_range as protocol_datagram_feedback_range;
use crate::protocol::{DatagramFlowId, DatagramId, OffsetRange, TargetAddr};
use crate::transport::encrypted::TcpClientTlsConfig;
use crate::transport::{CarrierNetworkProvider, PathSpec, SystemCarrierNetworkProvider};
use bytes::Bytes;
use smallvec::SmallVec;
use std::cmp::Reverse;
use std::collections::{BTreeMap, BinaryHeap};
use std::sync::Arc;
use std::time::{Duration, Instant};

mod association;
// Retained route and payload ownership used by the active Product actor.
mod edge;
pub(in crate::runtime) mod feedback;
mod owned_evidence;
mod owned_payload;
mod owned_routes;
mod policy;
mod quic;
mod quic_session;
mod server;
// Response settlement and source waits belong to the duplex flow owner.
mod response_ledger;
mod response_owner;
mod tcp;
#[cfg(test)]
mod tcp_session;

pub(super) use association::DatagramClientAssociation;
#[cfg(test)]
pub(super) use association::DatagramClientReceive;
#[cfg(test)]
pub(super) use association::DatagramClientSendOutcome as OwnedDatagramSendOutcome;
#[cfg(test)]
pub(super) use association::owned::{OwnedDatagramAssociation, OwnerEvent};
pub(super) use edge::{
    UdpEdgeCompletion, UdpEdgeLane, UdpEdgeRequest, close_udp_edge_lanes,
    dispatch_udp_edge_request_with_idle_timeout, finish_udp_edge_completion,
    reap_finished_udp_edge_lane_instance, remove_udp_edge_lane, udp_edge_completion_queue,
    udp_edge_lane_limit,
};
#[cfg(test)]
pub(super) use quic_session::UdpDatagramClientSession;
pub(in crate::runtime) use server::{ServerDatagramService, ServerDatagramServiceConfig};

#[cfg(test)]
pub(super) use association::{
    datagram_underlay_error_is_retryable, runtime_error_is_datagram_response_timeout,
};
#[cfg(test)]
pub(super) use policy::datagram_feedback_retry_budget;
#[cfg(test)]
pub(super) use quic::{
    UdpDatagramClientAssociation, udp_datagram_error_is_path_retryable,
    udp_datagram_path_open_timeout,
};
#[cfg(test)]
pub(super) use tcp::{tcp_datagram_path_open_timeout, tcp_datagram_response_timeout};

pub(in crate::runtime) const UDP_PATH_HANDSHAKE_TIMEOUT: Duration = Duration::from_secs(2);

/// Associates one product destination with its framed datagram flow.
pub(super) struct DatagramClientFlow {
    pub(super) target: TargetAddr,
    pub(super) flow_id: DatagramFlowId,
}

/// One peer-originated datagram, independent of any locally sent datagram.
pub(super) struct ReceivedDatagram {
    pub(super) flow_id: DatagramFlowId,
    pub(super) datagram_id: DatagramId,
    #[cfg(test)]
    pub(super) expires_at: tokio::time::Instant,
    pub(super) payload: Bytes,
}

pub(super) enum DatagramSessionEvent {
    Control,
    Feedback {
        #[cfg(test)]
        flow_id: DatagramFlowId,
        #[cfg(test)]
        received: Vec<OffsetRange>,
    },
    Received(ReceivedDatagram),
}

/// Retains only the delivery evidence shared by TCP and QUIC sessions.
#[derive(Debug, Clone, Copy)]
pub(super) struct SentDatagram {
    pub(super) sent_at: Instant,
    pub(super) bytes: usize,
    pub(super) ttl: Duration,
    pub(super) sample_rtt: bool,
}

#[derive(Debug, Clone, Copy)]
struct SentDatagramEntry {
    sent: SentDatagram,
    generation: u64,
}

type SentDatagramHeapEntry = Reverse<(Instant, u64, (DatagramFlowId, DatagramId))>;

pub(super) struct SentDatagramEvidence {
    entries: BTreeMap<(DatagramFlowId, DatagramId), SentDatagramEntry>,
    expirations: BinaryHeap<SentDatagramHeapEntry>,
    sent_order: BinaryHeap<SentDatagramHeapEntry>,
    next_generation: u64,
    bytes: usize,
    max_entries: usize,
    max_bytes: usize,
}

impl SentDatagramEvidence {
    pub(super) fn new(limits: MuxLimits) -> Self {
        Self {
            entries: BTreeMap::new(),
            expirations: BinaryHeap::new(),
            sent_order: BinaryHeap::new(),
            next_generation: 1,
            bytes: 0,
            max_entries: limits
                .max_streams
                .min(limits.max_datagram_queue_bytes.saturating_div(64))
                .max(limits.max_ack_ranges)
                .max(1),
            max_bytes: limits.max_datagram_queue_bytes,
        }
    }

    pub(super) fn insert(&mut self, key: (DatagramFlowId, DatagramId), sent: SentDatagram) {
        if sent.bytes > self.max_bytes {
            return;
        }
        let generation = self.next_generation;
        self.next_generation = self.next_generation.wrapping_add(1).max(1);
        if let Some(previous) = self
            .entries
            .insert(key, SentDatagramEntry { sent, generation })
        {
            self.bytes = self.bytes.saturating_sub(previous.sent.bytes);
        }
        self.bytes = self.bytes.saturating_add(sent.bytes);
        if let Some(deadline) = sent.sent_at.checked_add(sent.ttl) {
            self.expirations.push(Reverse((deadline, generation, key)));
        }
        self.sent_order
            .push(Reverse((sent.sent_at, generation, key)));
        while self.entries.len() > self.max_entries || self.bytes > self.max_bytes {
            let mut evicted = false;
            while let Some(Reverse((_, entry_gen, oldest))) = self.sent_order.pop() {
                if self
                    .entries
                    .get(&oldest)
                    .is_some_and(|entry| entry.generation == entry_gen)
                {
                    self.remove(&oldest);
                    evicted = true;
                    break;
                }
            }
            if !evicted {
                break;
            }
        }
        self.compact_heaps_if_needed();
    }

    pub(super) fn set_rtt_sample(&mut self, key: &(DatagramFlowId, DatagramId), sample: bool) {
        if let Some(entry) = self.entries.get_mut(key) {
            entry.sent.sample_rtt = sample;
        }
    }

    pub(super) fn remove(&mut self, key: &(DatagramFlowId, DatagramId)) -> Option<SentDatagram> {
        let entry = self.entries.remove(key)?;
        self.bytes = self.bytes.saturating_sub(entry.sent.bytes);
        Some(entry.sent)
    }

    #[cfg(test)]
    pub(super) fn keys(&self) -> impl Iterator<Item = &(DatagramFlowId, DatagramId)> {
        self.entries.keys()
    }

    pub(super) fn drain_in_ranges(
        &mut self,
        flow_id: DatagramFlowId,
        ranges: &[OffsetRange],
        mut visit: impl FnMut((DatagramFlowId, DatagramId), SentDatagram),
    ) {
        if self.entries.is_empty() || ranges.is_empty() {
            return;
        }
        let mut matched = SmallVec::<[(DatagramFlowId, DatagramId); 16]>::new();
        for range in ranges {
            if range.start >= range.end {
                continue;
            }
            let start = (flow_id, DatagramId(range.start));
            let end = (flow_id, DatagramId(range.end));
            for (&key, _) in self.entries.range(start..end) {
                matched.push(key);
            }
        }
        for key in matched {
            if let Some(sent) = self.remove(&key) {
                visit(key, sent);
            }
        }
        self.compact_heaps_if_needed();
    }

    pub(super) fn expire(&mut self, now: Instant) -> u64 {
        let mut lost = 0u64;
        while let Some(&Reverse((deadline, entry_gen, key))) = self.expirations.peek() {
            if deadline > now {
                break;
            }
            self.expirations.pop();
            if self
                .entries
                .get(&key)
                .is_some_and(|entry| entry.generation == entry_gen)
            {
                self.remove(&key);
                lost += 1;
            }
        }
        if lost > 0 {
            self.compact_heaps_if_needed();
        }
        lost
    }

    fn compact_heaps_if_needed(&mut self) {
        let limit = self.entries.len().saturating_mul(2).max(64);
        if self.expirations.len() > limit || self.sent_order.len() > limit {
            self.expirations.clear();
            self.sent_order.clear();
            for (&key, entry) in &self.entries {
                if let Some(deadline) = entry.sent.sent_at.checked_add(entry.sent.ttl) {
                    self.expirations
                        .push(Reverse((deadline, entry.generation, key)));
                }
                self.sent_order
                    .push(Reverse((entry.sent.sent_at, entry.generation, key)));
            }
        }
    }
}

pub(in crate::runtime) fn datagram_feedback_range(
    datagram_id: DatagramId,
) -> Result<OffsetRange, RuntimeError> {
    protocol_datagram_feedback_range(datagram_id)
        .ok_or(RuntimeError::Protocol("datagram feedback range overflow"))
}

pub async fn client_udp_datagram_round_trip(
    path: &PathSpec,
    security: ClientSecurityConfig,
    tls: TcpClientTlsConfig,
    resources: ResourceLimits,
    target: TargetAddr,
    payload: Bytes,
    ttl_ms: u32,
) -> Result<Bytes, RuntimeError> {
    client_udp_datagram_round_trip_with_provider(
        path,
        security,
        tls,
        resources,
        target,
        payload,
        ttl_ms,
        Arc::new(SystemCarrierNetworkProvider),
    )
    .await
}

/// Runs a standalone QUIC datagram flow through a host-provided carrier network.
#[allow(
    clippy::too_many_arguments,
    reason = "the diagnostic API mirrors one complete datagram operation without hidden global state"
)]
pub async fn client_udp_datagram_round_trip_with_provider(
    path: &PathSpec,
    security: ClientSecurityConfig,
    tls: TcpClientTlsConfig,
    resources: ResourceLimits,
    target: TargetAddr,
    payload: Bytes,
    ttl_ms: u32,
    carrier_network: Arc<dyn CarrierNetworkProvider>,
) -> Result<Bytes, RuntimeError> {
    client_udp_datagram_round_trip_with_limits(
        path,
        security,
        tls,
        resources.into(),
        resources.into(),
        target,
        payload,
        ttl_ms,
        carrier_network,
    )
    .await
}

#[allow(clippy::too_many_arguments)]
async fn client_udp_datagram_round_trip_with_limits(
    path: &PathSpec,
    security: ClientSecurityConfig,
    tls: TcpClientTlsConfig,
    codec_limits: CodecLimits,
    mux_limits: MuxLimits,
    target: TargetAddr,
    payload: Bytes,
    ttl_ms: u32,
    carrier_network: Arc<dyn CarrierNetworkProvider>,
) -> Result<Bytes, RuntimeError> {
    let payload_len = payload.len();
    let setup_started_at = tokio::time::Instant::now();
    let product_deadline = setup_started_at + Duration::from_millis(u64::from(ttl_ms));
    let open_deadline = (setup_started_at + UDP_PATH_HANDSHAKE_TIMEOUT).min(product_deadline);
    #[cfg(test)]
    let diagnostic_target = target.clone();
    #[cfg(test)]
    let phase = |phase: &str| {
        eprintln!(
            "udp_demux_phase pid={} target={} flow_id=0 datagram_id=0 phase={} payload_bytes={} ttl_ms={} elapsed_us={} open_remaining_us={} product_remaining_us={}",
            std::process::id(),
            diagnostic_target.authority(),
            phase,
            payload_len,
            ttl_ms,
            setup_started_at.elapsed().as_micros(),
            open_deadline
                .saturating_duration_since(tokio::time::Instant::now())
                .as_micros(),
            product_deadline
                .saturating_duration_since(tokio::time::Instant::now())
                .as_micros(),
        );
    };
    #[cfg(test)]
    phase("begin");
    if open_deadline <= tokio::time::Instant::now() {
        #[cfg(test)]
        phase("open_deadline_before_start");
        return Err(RuntimeError::DatagramResponseTimedOut);
    }
    #[cfg(test)]
    phase("open_start");
    let open = quic_session::UdpDatagramClientSession::open_with_provider(
        path,
        0,
        security,
        tls,
        codec_limits,
        mux_limits,
        open_deadline,
        carrier_network,
    )
    .await;
    let mut session = match open {
        Err(RuntimeError::PathOpenTimedOut) if open_deadline == product_deadline => {
            #[cfg(test)]
            phase("open_deadline");
            return Err(RuntimeError::DatagramResponseTimedOut);
        }
        Err(error) => {
            #[cfg(test)]
            phase("open_error");
            return Err(error);
        }
        Ok(session) => {
            #[cfg(test)]
            phase("open_complete");
            session
        }
    };
    if tokio::time::Instant::now() >= product_deadline {
        #[cfg(test)]
        phase("deadline_after_open_before_send");
        return Err(RuntimeError::DatagramResponseTimedOut);
    }
    #[cfg(test)]
    phase("send_start");
    let send = session
        .send_to(
            target,
            DatagramFlowId(0),
            DatagramId(0),
            payload,
            product_deadline,
            product_deadline,
        )
        .await;
    #[cfg(test)]
    phase(match &send {
        Ok(()) => "send_complete",
        Err(policy::DatagramPathSendError::Timeout) => "send_deadline",
        Err(_) => "send_error",
    });
    send.map_err(|err| match err {
        policy::DatagramPathSendError::Runtime(source)
        | policy::DatagramPathSendError::EmissionUncertain(source) => source,
        policy::DatagramPathSendError::NotAdmitted(reason) => {
            RuntimeError::DatagramAdmissionRefused(reason.description())
        }
        #[cfg(test)]
        policy::DatagramPathSendError::UdpPathOpen(source) => source,
        policy::DatagramPathSendError::PayloadLimitExceeded { limit } => {
            RuntimeError::Datagram(DatagramError::PayloadTooLarge {
                actual: payload_len,
                limit,
            })
        }
        policy::DatagramPathSendError::Timeout => RuntimeError::DatagramResponseTimedOut,
    })?;
    #[cfg(test)]
    phase("receive_start");
    let response = loop {
        let next_frame = tokio::time::timeout_at(product_deadline, session.next_frame()).await;
        #[cfg(test)]
        phase(match &next_frame {
            Err(_) => "receive_deadline",
            Ok(Err(_)) => "receive_error",
            Ok(Ok(_)) => "receive_frame",
        });
        let frame = next_frame.map_err(|_| RuntimeError::DatagramResponseTimedOut)??;
        if let DatagramSessionEvent::Received(response) = session.handle_frame(frame).await? {
            #[cfg(test)]
            phase("response_frame_received");
            session
                .acknowledge(response.flow_id, response.datagram_id)
                .await?;
            break response.payload;
        }
    };
    session.close().await?;
    #[cfg(test)]
    phase("complete");
    Ok(response)
}
