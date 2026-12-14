//! Cancellation-safe MPP framing inside HTTP/3 request DATA.

use super::native_datagram::{NativeDatagramReceiver, NativeDatagramSender, NativeReceivedFrame};
use super::presentation::{H3RecvStream, H3SendStream};
use super::{QuicCarrierError, QuicCarrierTelemetry};
#[cfg(feature = "lab-diagnostics")]
use crate::lab_diagnostics::lab_perf_record;
use crate::protocol::codec::{
    CodecError, CodecLimits, DecodedPayloadPrefix, FRAME_HEADER_LEN, STREAM_DATA_PREFIX_LEN,
    decode_frame_body_slice, decode_frame_header, decode_payload_frame_prefix, encode_frame_into,
    encoded_frame_capacity_hint,
};
use crate::protocol::{DatagramFlowId, Frame, IpTunnelId};
use bytes::{Buf, Bytes, BytesMut};
use std::collections::{HashMap, HashSet, VecDeque};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, Weak};
use tokio::sync::Notify;

const FRAME_LEN_BYTES: usize = 4;
const QUIC_STREAM_RECORD_PAYLOAD_BYTES: usize = 10 * 1200;

#[derive(Debug)]
pub struct SendStream {
    pub(super) stream: H3SendStream,
    pub(super) connection: quinn::Connection,
    pub(super) request_stream_id: quinn::StreamId,
    pub(super) native: NativeDatagramSender,
    pub(super) write_backlog: Arc<AtomicU64>,
    pub(super) telemetry: Arc<QuicCarrierTelemetry>,
    pub(super) known_datagram_flows: Arc<Mutex<DatagramFlowRegistry>>,
    pub(super) known_ip_tunnel: Arc<Mutex<IpTunnelRegistry>>,
}

/// Read-only lifecycle evidence for the exact request whose exclusive writer
/// may currently be owned by a retained operation. This does not keep native
/// stream resources alive, authorize a write, or mint Product capacity.
#[derive(Debug, Clone)]
pub(crate) struct DatagramFlowView {
    registry: Weak<Mutex<DatagramFlowRegistry>>,
    changed: Arc<Notify>,
}

impl DatagramFlowView {
    pub fn is_terminal(&self, flow_id: DatagramFlowId) -> bool {
        let Some(registry) = self.registry.upgrade() else {
            return true;
        };
        registry
            .lock()
            .expect("HTTP Datagram flow lock")
            .state(flow_id)
            == DatagramFlowState::Closed
    }

    /// One coalesced lifecycle wake for the owning actor. The actor rechecks
    /// exact current membership; notification count is not a history or credit.
    pub fn changed(&self) -> impl std::future::Future<Output = ()> + Send + 'static {
        let changed = self.changed.clone();
        async move { changed.notified().await }
    }
}

/// Read-only response prerequisites from one actual H3 writer. The private
/// constructor binds framing and logical lifecycle together; neither field can
/// be swapped for a sibling writer by a Product caller.
#[derive(Debug, Clone)]
pub(crate) struct DatagramResponseSource {
    geometry: super::NativeDatagramEncodingGeometry,
    flows: DatagramFlowView,
}
impl DatagramResponseSource {
    pub(crate) fn geometry(&self) -> &super::NativeDatagramEncodingGeometry {
        &self.geometry
    }
    pub(crate) fn is_terminal(&self, flow_id: DatagramFlowId) -> bool {
        self.flows.is_terminal(flow_id)
    }
}

/// Synchronous native refusal publication followed by one same-writer Close
/// representation. Unlike permanent closure, the native flow stays Refused.
#[derive(Debug)]
pub(crate) struct PreparedDatagramRefusal {
    registry: Weak<Mutex<DatagramFlowRegistry>>,
    flow_id: DatagramFlowId,
}

#[derive(Debug, Clone)]
pub struct IpPacketSender {
    native: NativeDatagramSender,
    known_ip_tunnel: Arc<Mutex<IpTunnelRegistry>>,
}

impl IpPacketSender {
    pub async fn send(&self, frame: &Frame, limits: CodecLimits) -> Result<(), QuicCarrierError> {
        let Frame::IpPacket { tunnel_id, .. } = frame else {
            return Err(QuicCarrierError::InvalidNativeDatagram(
                "only IP_PACKET may use the direct packet sender",
            ));
        };
        if self
            .known_ip_tunnel
            .lock()
            .expect("native IP tunnel lock")
            .state(*tunnel_id)
            != IpTunnelState::Ready(*tunnel_id)
        {
            return Err(QuicCarrierError::InvalidNativeDatagram(
                "IP_PACKET preceded its reliable IP_TUNNEL_READY",
            ));
        }
        self.native.send_ip_packet(frame, limits).await
    }
}

impl SendStream {
    pub(crate) fn datagram_flow_view(&self) -> DatagramFlowView {
        let changed = self
            .known_datagram_flows
            .lock()
            .expect("HTTP Datagram flow lock")
            .terminal_changed
            .get_or_insert_with(|| Arc::new(Notify::new()))
            .clone();
        DatagramFlowView {
            registry: Arc::downgrade(&self.known_datagram_flows),
            changed,
        }
    }

    /// The exclusive writer owns a real permanent Close. Publish local intent
    /// before releasing Product membership or waiting for protected wire bytes.
    /// Refused OPENs must use prepare_datagram_refusal instead.
    pub(crate) fn retire_datagram_flow(
        &mut self,
        flow_id: DatagramFlowId,
    ) -> Result<(), QuicCarrierError> {
        mutate_datagram_flows(&self.known_datagram_flows, |flows| {
            flows.apply_transitions(&[Frame::DatagramClose { flow_id }])
        })
    }

    /// Capture immutable geometry from this exact H3 writer without retaining
    /// the writer/native connection in the returned metadata. This does not
    /// negotiate DATAGRAM support or grant authenticated flow/send authority.
    pub(crate) fn datagram_response_source(
        &self,
        limits: CodecLimits,
    ) -> Result<DatagramResponseSource, QuicCarrierError> {
        Ok(DatagramResponseSource {
            geometry: self.native_datagram_encoding_geometry(limits)?,
            flows: self.datagram_flow_view(),
        })
    }

    pub fn native_datagram_encoding_geometry(
        &self,
        limits: CodecLimits,
    ) -> Result<super::NativeDatagramEncodingGeometry, QuicCarrierError> {
        self.native.encoding_geometry(limits)
    }

    /// A reliable OPEN may already be decoded when a refusal is evicted or
    /// the peer closes this flow. Consumers must recheck this shared native
    /// association before publishing target ownership from queued input.
    pub fn datagram_flow_is_terminal(&self, flow_id: DatagramFlowId) -> bool {
        self.known_datagram_flows
            .lock()
            .expect("HTTP Datagram flow lock")
            .state(flow_id)
            == DatagramFlowState::Closed
    }

    pub fn datagrams_negotiated_ready(&self) -> bool {
        self.stream.datagrams_negotiated_ready()
    }

    #[cfg(test)]
    pub(crate) fn native_connection_for_test(&self) -> quinn::Connection {
        self.connection.clone()
    }

    /// Capture a registration before moving this exclusive H3 half into its actor.
    pub fn native_source_registration(&self) -> super::NativeSourceRegistration {
        super::NativeSourceRegistration::new(self.connection.clone())
    }

    pub(crate) fn request_stream_id(&self) -> u64 {
        self.request_stream_id.into()
    }

    /// Observe this established H3 request's actual native acceptance and packetization.
    /// The observer includes adapter framing and does not grant write or Product credit.
    pub fn native_progress_observer(
        &self,
    ) -> Result<quinn::SendStreamObserver, quinn::SendStreamObservationError> {
        self.connection.observe_send_stream(self.request_stream_id)
    }

    /// Apply Product/Core's traffic class to Quinn's native stream scheduler.
    ///
    /// H3 retains the concrete send stream, so the carrier addresses the same
    /// QUIC request stream through its stable native identity.
    pub fn set_priority(&mut self, priority: i32) -> Result<(), QuicCarrierError> {
        self.connection
            .set_stream_priority(self.request_stream_id, priority)?;
        Ok(())
    }

    pub async fn ip_packet_sender(&mut self) -> Result<IpPacketSender, QuicCarrierError> {
        self.stream.ensure_datagrams_negotiated().await?;
        Ok(IpPacketSender {
            native: self.native.clone(),
            known_ip_tunnel: self.known_ip_tunnel.clone(),
        })
    }

    #[cfg(test)]
    pub(super) fn priority(&self) -> Result<i32, QuicCarrierError> {
        Ok(self.connection.stream_priority(self.request_stream_id)?)
    }

    pub async fn reject(&mut self) -> Result<(), QuicCarrierError> {
        self.stream.reject().await
    }

    pub fn cancel_pending_response(&mut self) -> bool {
        self.stream.cancel_pending_response()
    }
}

pub(super) struct QuicWriteTransaction {
    write_backlog: Arc<AtomicU64>,
    packet_len: u64,
}

impl QuicWriteTransaction {
    pub(super) fn new(write_backlog: Arc<AtomicU64>, packet_len: u64) -> Self {
        Self {
            write_backlog,
            packet_len,
        }
    }
}

impl Drop for QuicWriteTransaction {
    fn drop(&mut self) {
        let _ = self
            .write_backlog
            .fetch_update(Ordering::Relaxed, Ordering::Relaxed, |current| {
                Some(current.saturating_sub(self.packet_len))
            });
    }
}

#[derive(Debug)]
pub struct RecvStream {
    pub(super) stream: H3RecvStream,
    pub(super) native: NativeDatagramReceiver,
    pub(super) known_datagram_flows: Arc<Mutex<DatagramFlowRegistry>>,
    pub(super) known_ip_tunnel: Arc<Mutex<IpTunnelRegistry>>,
    read_buffer: BytesMut,
    pending_h3_data: Bytes,
    deferred_native: VecDeque<DeferredNative>,
    deferred_native_bytes: usize,
    max_deferred_native_bytes: usize,
}

#[derive(Debug)]
pub(super) struct DatagramFlowRegistry {
    active: HashSet<DatagramFlowId>,
    refused: HashSet<DatagramFlowId>,
    refused_lru: VecDeque<DatagramFlowId>,
    // Sorted inclusive ranges of every flow ID observed on this request. The
    // allocator is monotonic, so ordinary churn coalesces into one range.
    // Sparse history is bounded and compacted fail-closed.
    seen_ranges: Vec<(u64, u64)>,
    max_flows: usize,
    max_seen_ranges: usize,
    // Installed only by actors needing lifecycle progress beside a busy writer.
    terminal_changed: Option<Arc<Notify>>,
    terminal_notification_pending: bool,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum DatagramFlowState {
    Unknown,
    Active,
    Refused,
    Closed,
}

#[derive(Debug)]
pub(super) struct IpTunnelRegistry {
    state: IpTunnelState,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum IpTunnelState {
    Unknown,
    Open(IpTunnelId),
    Ready(IpTunnelId),
    Closed(IpTunnelId),
}

#[derive(Debug)]
struct DeferredNative {
    frame: Frame,
    deadline: std::time::Instant,
}

impl DatagramFlowRegistry {
    pub(super) fn new(max_flows: usize) -> Self {
        Self {
            active: HashSet::new(),
            refused: HashSet::new(),
            refused_lru: VecDeque::new(),
            seen_ranges: Vec::new(),
            max_flows: max_flows.max(1),
            max_seen_ranges: max_flows.max(1),
            terminal_changed: None,
            terminal_notification_pending: false,
        }
    }

    fn state(&self, flow_id: DatagramFlowId) -> DatagramFlowState {
        if self.active.contains(&flow_id) {
            DatagramFlowState::Active
        } else if self.refused.contains(&flow_id) {
            DatagramFlowState::Refused
        } else if self.flow_was_seen(flow_id) {
            DatagramFlowState::Closed
        } else {
            DatagramFlowState::Unknown
        }
    }

    fn flow_was_seen(&self, flow_id: DatagramFlowId) -> bool {
        let value = flow_id.0;
        let index = self.seen_ranges.partition_point(|(_, end)| *end < value);
        self.seen_ranges
            .get(index)
            .is_some_and(|(start, end)| *start <= value && value <= *end)
    }

    fn record_seen(&mut self, flow_id: DatagramFlowId) {
        let value = flow_id.0;
        let index = self
            .seen_ranges
            .partition_point(|(_, end)| end.saturating_add(1) < value);
        if let Some((start, end)) = self.seen_ranges.get_mut(index)
            && value.saturating_add(1) >= *start
        {
            *start = (*start).min(value);
            *end = (*end).max(value);
            while index + 1 < self.seen_ranges.len()
                && self.seen_ranges[index].1.saturating_add(1) >= self.seen_ranges[index + 1].0
            {
                let next_end = self.seen_ranges.remove(index + 1).1;
                self.seen_ranges[index].1 = self.seen_ranges[index].1.max(next_end);
            }
        } else {
            self.seen_ranges.insert(index, (value, value));
        }
        while self.seen_ranges.len() > self.max_seen_ranges {
            let second_end = self.seen_ranges.remove(1).1;
            self.seen_ranges[0].1 = second_end;
        }
    }

    fn validate_transitions(&self, frames: &[Frame]) -> Result<(), QuicCarrierError> {
        self.validate_transitions_with_overflow(frames, false)
    }

    fn validate_received_transitions(&self, frames: &[Frame]) -> Result<(), QuicCarrierError> {
        self.validate_transitions_with_overflow(frames, true)
    }

    fn validate_transitions_with_overflow(
        &self,
        frames: &[Frame],
        allow_receive_overflow: bool,
    ) -> Result<(), QuicCarrierError> {
        let mut touched = HashMap::<DatagramFlowId, DatagramFlowState>::new();
        let mut active = self.active.len();
        for frame in frames {
            let (flow_id, opening) = match frame {
                Frame::OpenDatagramFlow { flow_id, .. } => (*flow_id, true),
                Frame::DatagramClose { flow_id } => (*flow_id, false),
                _ => continue,
            };
            let state = *touched
                .entry(flow_id)
                .or_insert_with(|| self.state(flow_id));
            let next = match (state, opening) {
                (DatagramFlowState::Unknown, true) => {
                    if active >= self.max_flows && !allow_receive_overflow {
                        return Err(QuicCarrierError::NativeDatagramFlowsExhausted);
                    }
                    // The bounded reader channel may provisionally hold more
                    // OPENs than the accepted-flow limit. Runtime policy is
                    // authoritative and converts excess/denied candidates to
                    // bounded refusals before accepting Product traffic.
                    active = active.saturating_add(1);
                    DatagramFlowState::Active
                }
                (DatagramFlowState::Active, true) => DatagramFlowState::Active,
                (DatagramFlowState::Refused, true) => DatagramFlowState::Refused,
                // Closed IDs include denial-cache evictions. A later OPEN is
                // terminal and ignored by the receive side, not a reason to
                // tear down the shared request stream.
                (DatagramFlowState::Closed, true) => DatagramFlowState::Closed,
                (DatagramFlowState::Active, false)
                | (DatagramFlowState::Refused, false)
                | (DatagramFlowState::Closed, false) => {
                    if state == DatagramFlowState::Active {
                        active = active.saturating_sub(1);
                    }
                    DatagramFlowState::Closed
                }
                (DatagramFlowState::Unknown, false) => {
                    return Err(QuicCarrierError::InvalidNativeDatagram(
                        "DATAGRAM_CLOSE preceded its reliable OPEN_DATAGRAM_FLOW",
                    ));
                }
            };
            touched.insert(flow_id, next);
        }
        Ok(())
    }

    fn apply_transitions(&mut self, frames: &[Frame]) -> Result<(), QuicCarrierError> {
        self.validate_transitions(frames)?;
        self.apply_validated_transitions(frames, false);
        Ok(())
    }

    fn apply_received_transitions(&mut self, frames: &[Frame]) -> Result<(), QuicCarrierError> {
        self.validate_received_transitions(frames)?;
        self.apply_validated_transitions(frames, true);
        Ok(())
    }

    fn apply_validated_transitions(&mut self, frames: &[Frame], _allow_receive_overflow: bool) {
        for frame in frames {
            match frame {
                Frame::OpenDatagramFlow { flow_id, .. } => match self.state(*flow_id) {
                    DatagramFlowState::Unknown => {
                        self.record_seen(*flow_id);
                        self.active.insert(*flow_id);
                    }
                    DatagramFlowState::Refused => self.touch_refused(*flow_id),
                    DatagramFlowState::Active | DatagramFlowState::Closed => {}
                },
                Frame::DatagramClose { flow_id } => {
                    let changed = self.active.remove(flow_id) | self.refused.remove(flow_id);
                    self.refused_lru.retain(|current| current != flow_id);
                    if changed {
                        self.record_terminal_change();
                    }
                }
                _ => {}
            }
        }
    }

    fn retain_refusal(
        &mut self,
        flow_id: DatagramFlowId,
        evicted: Option<DatagramFlowId>,
        max_refusals: usize,
    ) -> Result<(), QuicCarrierError> {
        match self.state(flow_id) {
            DatagramFlowState::Active | DatagramFlowState::Refused => {
                self.active.remove(&flow_id);
                self.refused.insert(flow_id);
                self.touch_refused(flow_id);
            }
            // A terminal denial-cache eviction is never resurrected. The
            // caller may still repeat its wire-visible refusal if it retained
            // a stale runtime decision, but DATA remains ineligible.
            DatagramFlowState::Closed => {}
            DatagramFlowState::Unknown => {
                return Err(QuicCarrierError::InvalidNativeDatagram(
                    "DATAGRAM_CLOSE refusal did not match an open flow",
                ));
            }
        }
        if let Some(evicted) = evicted {
            self.terminalize_refusal(evicted);
        }
        let capacity = max_refusals.min(self.max_flows);
        self.bound_refusals(capacity);
        Ok(())
    }

    fn bound_refusals(&mut self, capacity: usize) {
        while self.refused.len() > capacity {
            let Some(evicted) = self.refused_lru.pop_front() else {
                break;
            };
            if self.refused.remove(&evicted) {
                self.record_terminal_change();
            }
        }
    }

    fn touch_refused(&mut self, flow_id: DatagramFlowId) {
        self.refused_lru.retain(|current| *current != flow_id);
        self.refused_lru.push_back(flow_id);
    }

    fn terminalize_refusal(&mut self, flow_id: DatagramFlowId) {
        let changed = self.refused.remove(&flow_id);
        self.refused_lru.retain(|current| *current != flow_id);
        if changed {
            self.record_terminal_change();
        }
    }

    fn record_terminal_change(&mut self) {
        self.terminal_notification_pending = true;
    }
}

/// Lifecycle decision and wake publication share the decision lock, but the
/// waker callback runs after unlocking; it may schedule the owning actor.
fn mutate_datagram_flows<T>(
    registry: &Mutex<DatagramFlowRegistry>,
    apply: impl FnOnce(&mut DatagramFlowRegistry) -> T,
) -> T {
    let mut flows = registry.lock().expect("HTTP Datagram flow lock");
    let result = apply(&mut flows);
    let changed = if std::mem::take(&mut flows.terminal_notification_pending) {
        flows.terminal_changed.clone()
    } else {
        None
    };
    drop(flows);
    if let Some(changed) = changed {
        changed.notify_one();
    }
    result
}

impl Drop for DatagramFlowRegistry {
    fn drop(&mut self) {
        if let Some(changed) = &self.terminal_changed {
            changed.notify_one();
        }
    }
}

impl IpTunnelRegistry {
    pub(super) fn new() -> Self {
        Self {
            state: IpTunnelState::Unknown,
        }
    }

    fn state(&self, tunnel_id: IpTunnelId) -> IpTunnelState {
        match self.state {
            IpTunnelState::Unknown => IpTunnelState::Unknown,
            IpTunnelState::Open(current) if current == tunnel_id => self.state,
            IpTunnelState::Ready(current) if current == tunnel_id => self.state,
            IpTunnelState::Closed(current) if current == tunnel_id => self.state,
            // One request stream owns at most one tunnel association. A native
            // packet for another identity is therefore terminal, not pending.
            IpTunnelState::Open(_) | IpTunnelState::Ready(_) | IpTunnelState::Closed(_) => {
                IpTunnelState::Closed(tunnel_id)
            }
        }
    }

    fn validate_transitions(&self, frames: &[Frame]) -> Result<(), QuicCarrierError> {
        let mut state = self.state;
        for frame in frames {
            state = match (state, frame) {
                (IpTunnelState::Unknown, Frame::OpenIpTunnel { tunnel_id }) => {
                    IpTunnelState::Open(*tunnel_id)
                }
                (IpTunnelState::Open(current), Frame::IpTunnelReady { tunnel_id, .. })
                    if current == *tunnel_id =>
                {
                    IpTunnelState::Ready(current)
                }
                (
                    IpTunnelState::Open(current) | IpTunnelState::Ready(current),
                    Frame::IpTunnelClose { tunnel_id, .. },
                ) if current == *tunnel_id => IpTunnelState::Closed(current),
                (IpTunnelState::Closed(current), Frame::IpTunnelClose { tunnel_id, .. })
                    if current == *tunnel_id =>
                {
                    IpTunnelState::Closed(current)
                }
                (_, Frame::OpenIpTunnel { .. }) => {
                    return Err(QuicCarrierError::InvalidNativeDatagram(
                        "IP tunnel request cannot be reopened on the same request stream",
                    ));
                }
                (_, Frame::IpTunnelReady { .. }) => {
                    return Err(QuicCarrierError::InvalidNativeDatagram(
                        "IP_TUNNEL_READY did not follow its reliable OPEN_IP_TUNNEL",
                    ));
                }
                (_, Frame::IpTunnelClose { .. }) => {
                    return Err(QuicCarrierError::InvalidNativeDatagram(
                        "IP_TUNNEL_CLOSE did not match its request-stream association",
                    ));
                }
                (current, _) => current,
            };
        }
        Ok(())
    }

    fn apply_transitions(&mut self, frames: &[Frame]) -> Result<(), QuicCarrierError> {
        self.validate_transitions(frames)?;
        for frame in frames {
            self.state = match (self.state, frame) {
                (IpTunnelState::Unknown, Frame::OpenIpTunnel { tunnel_id }) => {
                    IpTunnelState::Open(*tunnel_id)
                }
                (IpTunnelState::Open(current), Frame::IpTunnelReady { .. }) => {
                    IpTunnelState::Ready(current)
                }
                (
                    IpTunnelState::Open(current) | IpTunnelState::Ready(current),
                    Frame::IpTunnelClose { .. },
                ) => IpTunnelState::Closed(current),
                (current, _) => current,
            };
        }
        Ok(())
    }
}

/// Non-evicting request admission. All asynchronous negotiation precedes admission;
/// returning an error or local refusal proves this call admitted no payload.
/// Responses use the observed variant below; IP packets retain the generic writer.
pub async fn try_write_datagram_frame(
    send: &mut SendStream,
    frame: &Frame,
    limits: CodecLimits,
    expires_at: tokio::time::Instant,
) -> Result<super::NativeDatagramAdmission, QuicCarrierError> {
    try_write_datagram_frame_inner(send, frame, limits, expires_at, false)
        .await
        .map(|result| result.admission)
}

/// Synchronous fast path when H3 DATAGRAM negotiation has already completed.
/// Returns `None` only while initial H3 SETTINGS/response negotiation is pending.
pub fn try_write_datagram_frame_if_ready(
    send: &mut SendStream,
    frame: &Frame,
    limits: CodecLimits,
    expires_at: tokio::time::Instant,
) -> Option<Result<super::NativeDatagramAdmission, QuicCarrierError>> {
    try_write_datagram_frame_ready(send, frame, limits, expires_at, false)
        .map(|result| result.map(|observed| observed.admission))
}

/// Same atomic native ownership, with exact refusal progress retained for responses.
pub async fn try_write_datagram_frame_observed(
    send: &mut SendStream,
    frame: &Frame,
    limits: CodecLimits,
    expires_at: tokio::time::Instant,
) -> Result<super::ObservedNativeDatagramAdmission, QuicCarrierError> {
    try_write_datagram_frame_inner(send, frame, limits, expires_at, true).await
}

/// Synchronous fast path for observed native datagram admission when H3
/// DATAGRAM negotiation has already completed.
pub fn try_write_datagram_frame_observed_if_ready(
    send: &mut SendStream,
    frame: &Frame,
    limits: CodecLimits,
    expires_at: tokio::time::Instant,
) -> Option<Result<super::ObservedNativeDatagramAdmission, QuicCarrierError>> {
    try_write_datagram_frame_ready(send, frame, limits, expires_at, true)
}

fn try_write_datagram_frame_ready(
    send: &mut SendStream,
    frame: &Frame,
    limits: CodecLimits,
    expires_at: tokio::time::Instant,
    observed: bool,
) -> Option<Result<super::ObservedNativeDatagramAdmission, QuicCarrierError>> {
    if !send.stream.datagrams_negotiated_ready() {
        return None;
    }
    let Frame::DatagramData {
        flow_id,
        datagram_id,
        payload,
        ..
    } = frame
    else {
        return Some(Err(QuicCarrierError::InvalidNativeDatagram(
            "expected DATAGRAM_DATA",
        )));
    };
    let now = tokio::time::Instant::now();
    if expires_at <= now {
        return Some(Ok(super::ObservedNativeDatagramAdmission::plain(
            super::NativeDatagramAdmission::Expired,
        )));
    }
    if send
        .known_datagram_flows
        .lock()
        .expect("HTTP Datagram flow lock")
        .state(*flow_id)
        != DatagramFlowState::Active
    {
        return Some(Err(QuicCarrierError::InvalidNativeDatagram(
            "DATAGRAM_DATA preceded its reliable OPEN_DATAGRAM_FLOW",
        )));
    }
    Some(emit_negotiated_datagram_frame(
        send,
        *flow_id,
        *datagram_id,
        payload,
        limits,
        expires_at,
        now,
        observed,
    ))
}

#[allow(clippy::too_many_arguments)]
fn emit_negotiated_datagram_frame(
    send: &mut SendStream,
    flow_id: DatagramFlowId,
    datagram_id: crate::protocol::DatagramId,
    payload: &Bytes,
    limits: CodecLimits,
    expires_at: tokio::time::Instant,
    now: tokio::time::Instant,
    observed: bool,
) -> Result<super::ObservedNativeDatagramAdmission, QuicCarrierError> {
    let remaining = expires_at.saturating_duration_since(now);
    if remaining.is_zero() {
        return Ok(super::ObservedNativeDatagramAdmission::plain(
            super::NativeDatagramAdmission::Expired,
        ));
    }
    let frame = Frame::DatagramData {
        flow_id,
        datagram_id,
        ttl_ms: remaining.as_millis().max(1).min(u128::from(u32::MAX)) as u32,
        payload: payload.clone(),
    };
    // No await follows the atomic native admission operation.
    if observed {
        send.native
            .try_send_frame_observed(&frame, limits, expires_at)
    } else {
        send.native
            .try_send_frame(&frame, limits, expires_at)
            .map(super::ObservedNativeDatagramAdmission::plain)
    }
}

async fn try_write_datagram_frame_inner(
    send: &mut SendStream,
    frame: &Frame,
    limits: CodecLimits,
    expires_at: tokio::time::Instant,
    observed: bool,
) -> Result<super::ObservedNativeDatagramAdmission, QuicCarrierError> {
    let Frame::DatagramData {
        flow_id,
        datagram_id,
        payload,
        ..
    } = frame
    else {
        return Err(QuicCarrierError::InvalidNativeDatagram(
            "expected DATAGRAM_DATA",
        ));
    };
    if expires_at <= tokio::time::Instant::now() {
        return Ok(super::ObservedNativeDatagramAdmission::plain(
            super::NativeDatagramAdmission::Expired,
        ));
    }
    if send
        .known_datagram_flows
        .lock()
        .expect("HTTP Datagram flow lock")
        .state(*flow_id)
        != DatagramFlowState::Active
    {
        return Err(QuicCarrierError::InvalidNativeDatagram(
            "DATAGRAM_DATA preceded its reliable OPEN_DATAGRAM_FLOW",
        ));
    }
    send.stream.ensure_datagrams_negotiated().await?;
    emit_negotiated_datagram_frame(
        send,
        *flow_id,
        *datagram_id,
        payload,
        limits,
        expires_at,
        tokio::time::Instant::now(),
        observed,
    )
}

pub async fn write_frame(
    send: &mut SendStream,
    frame: &Frame,
    limits: CodecLimits,
) -> Result<(), QuicCarrierError> {
    write_frames(send, std::slice::from_ref(frame), limits).await
}

pub async fn write_frames(
    send: &mut SendStream,
    frames: &[Frame],
    limits: CodecLimits,
) -> Result<(), QuicCarrierError> {
    if frames.is_empty() {
        return Ok(());
    }
    if frames.iter().any(Frame::is_path_capacity) {
        return Err(QuicCarrierError::CapacityFrameOnQuic);
    }

    let mut reliable_start = 0usize;
    for (index, frame) in frames.iter().enumerate() {
        if !matches!(frame, Frame::DatagramData { .. } | Frame::IpPacket { .. }) {
            continue;
        }
        write_reliable_frames(send, &frames[reliable_start..index], limits).await?;
        match frame {
            Frame::DatagramData { flow_id, .. } => {
                if send
                    .known_datagram_flows
                    .lock()
                    .expect("HTTP Datagram flow lock")
                    .state(*flow_id)
                    != DatagramFlowState::Active
                {
                    return Err(QuicCarrierError::InvalidNativeDatagram(
                        "DATAGRAM_DATA preceded its reliable OPEN_DATAGRAM_FLOW",
                    ));
                }
            }
            Frame::IpPacket { tunnel_id, .. } => {
                if send
                    .known_ip_tunnel
                    .lock()
                    .expect("native IP tunnel lock")
                    .state(*tunnel_id)
                    != IpTunnelState::Ready(*tunnel_id)
                {
                    return Err(QuicCarrierError::InvalidNativeDatagram(
                        "IP_PACKET preceded its reliable IP_TUNNEL_READY",
                    ));
                }
            }
            _ => unreachable!("native frame matched above"),
        }
        match frame {
            Frame::DatagramData { .. } => {
                send.stream.ensure_datagrams_negotiated().await?;
                send.native.send_frame(frame, limits)?;
            }
            Frame::IpPacket { .. } => {
                send.stream.ensure_datagrams_negotiated().await?;
                send.native.send_ip_packet(frame, limits).await?;
            }
            _ => unreachable!("native frame matched above"),
        }
        reliable_start = index + 1;
    }
    write_reliable_frames(send, &frames[reliable_start..], limits).await
}

async fn write_reliable_frames(
    send: &mut SendStream,
    frames: &[Frame],
    limits: CodecLimits,
) -> Result<(), QuicCarrierError> {
    if frames.is_empty() {
        return Ok(());
    }
    if frames.iter().any(|frame| {
        matches!(
            frame,
            Frame::OpenDatagramFlow { .. } | Frame::DatagramClose { .. }
        )
    }) {
        send.known_datagram_flows
            .lock()
            .expect("HTTP Datagram flow lock")
            .validate_transitions(frames)?;
    }
    if frames.iter().any(|frame| {
        matches!(
            frame,
            Frame::OpenIpTunnel { .. } | Frame::IpTunnelReady { .. } | Frame::IpTunnelClose { .. }
        )
    }) {
        send.known_ip_tunnel
            .lock()
            .expect("native IP tunnel lock")
            .validate_transitions(frames)?;
    }
    write_reliable_frame_bytes(send, frames, limits).await?;
    if frames.iter().any(|frame| {
        matches!(
            frame,
            Frame::OpenDatagramFlow { .. } | Frame::DatagramClose { .. }
        )
    }) {
        mutate_datagram_flows(&send.known_datagram_flows, |flows| {
            flows.apply_transitions(frames)
        })?;
    }
    if frames.iter().any(|frame| {
        matches!(
            frame,
            Frame::OpenIpTunnel { .. } | Frame::IpTunnelReady { .. } | Frame::IpTunnelClose { .. }
        )
    }) {
        send.known_ip_tunnel
            .lock()
            .expect("native IP tunnel lock")
            .apply_transitions(frames)?;
    }
    Ok(())
}

/// Writes a flow-local refusal while retaining enough request-stream state to
/// accept an already-in-flight duplicate OPEN and repeat the refusal.
pub async fn write_datagram_refusal(
    send: &mut SendStream,
    flow_id: DatagramFlowId,
    evicted: Option<DatagramFlowId>,
    max_refusals: usize,
    limits: CodecLimits,
) -> Result<(), QuicCarrierError> {
    let prepared = prepare_datagram_refusal(send, flow_id, evicted, max_refusals)?;
    write_prepared_datagram_refusal(send, prepared, limits).await
}

pub(crate) fn prepare_datagram_refusal(
    send: &mut SendStream,
    flow_id: DatagramFlowId,
    evicted: Option<DatagramFlowId>,
    max_refusals: usize,
) -> Result<PreparedDatagramRefusal, QuicCarrierError> {
    retain_datagram_denial(send, flow_id, evicted, max_refusals)?;
    Ok(PreparedDatagramRefusal {
        registry: Arc::downgrade(&send.known_datagram_flows),
        flow_id,
    })
}

pub(crate) async fn write_prepared_datagram_refusal(
    send: &mut SendStream,
    prepared: PreparedDatagramRefusal,
    limits: CodecLimits,
) -> Result<(), QuicCarrierError> {
    if !Weak::ptr_eq(
        &prepared.registry,
        &Arc::downgrade(&send.known_datagram_flows),
    ) {
        return Err(QuicCarrierError::InvalidNativeDatagram(
            "refusal belongs to another request",
        ));
    }
    write_reliable_frame_bytes(
        send,
        &[Frame::DatagramClose {
            flow_id: prepared.flow_id,
        }],
        limits,
    )
    .await
}

pub fn retain_datagram_denial(
    send: &mut SendStream,
    flow_id: DatagramFlowId,
    evicted: Option<DatagramFlowId>,
    max_refusals: usize,
) -> Result<(), QuicCarrierError> {
    mutate_datagram_flows(&send.known_datagram_flows, |flows| {
        flows.retain_refusal(flow_id, evicted, max_refusals)
    })
}

async fn write_reliable_frame_bytes(
    send: &mut SendStream,
    frames: &[Frame],
    limits: CodecLimits,
) -> Result<(), QuicCarrierError> {
    #[cfg(feature = "lab-diagnostics")]
    let encode_started = std::time::Instant::now();
    let body = prepare_reliable_body(frames, limits)?;
    let body_len = body.len();
    #[cfg(feature = "lab-diagnostics")]
    lab_perf_record(
        "transport.quic.encode_frames",
        encode_started.elapsed(),
        body_len,
    );
    #[cfg(feature = "lab-diagnostics")]
    let write_started = std::time::Instant::now();
    let packet_len = body_len as u64;
    let pending_before = send.write_backlog.fetch_add(packet_len, Ordering::Relaxed);
    if pending_before == 0 {
        send.telemetry.record_write_activity();
    }
    let _transaction = QuicWriteTransaction::new(send.write_backlog.clone(), packet_len);
    send.stream.send_data(body).await?;
    #[cfg(feature = "lab-diagnostics")]
    lab_perf_record(
        "transport.quic.write_frames_wait",
        write_started.elapsed(),
        body_len,
    );
    Ok(())
}

/// Native retransmission may outlive Product acknowledgement on a different
/// carrier. Give HTTP/3 its own bytes so a retained record cannot pin unrelated
/// application data in the source read buffer. Validate the whole batch before
/// any native write, using the same record encoder for control and stream data.
fn prepare_reliable_body(frames: &[Frame], limits: CodecLimits) -> Result<Bytes, QuicCarrierError> {
    let mut capacity = 0usize;
    for frame in frames {
        let extra_records = match frame {
            Frame::StreamData { payload, .. } => {
                payload.len().saturating_sub(1) / QUIC_STREAM_RECORD_PAYLOAD_BYTES
            }
            _ => 0,
        };
        let extra_headers = extra_records
            .checked_mul(FRAME_LEN_BYTES + STREAM_DATA_PREFIX_LEN)
            .ok_or(QuicCarrierError::FrameTooLarge)?;
        capacity = capacity
            .checked_add(FRAME_LEN_BYTES)
            .and_then(|n| n.checked_add(encoded_frame_capacity_hint(frame)))
            .and_then(|n| n.checked_add(extra_headers))
            .ok_or(QuicCarrierError::FrameTooLarge)?;
    }
    let mut body = Vec::new();
    body.try_reserve_exact(capacity)
        .map_err(|_| QuicCarrierError::FrameTooLarge)?;
    for frame in frames {
        encode_quic_length_prefixed_frame(frame, limits, &mut body)?;
    }
    Ok(Bytes::from(body))
}

pub(super) fn encode_quic_length_prefixed_frame(
    frame: &Frame,
    limits: CodecLimits,
    packet: &mut Vec<u8>,
) -> Result<(), QuicCarrierError> {
    let Frame::StreamData {
        stream_id,
        offset,
        payload,
    } = frame
    else {
        return encode_length_prefixed_frame(frame, limits, packet);
    };

    if payload.len() <= QUIC_STREAM_RECORD_PAYLOAD_BYTES {
        return encode_length_prefixed_frame(frame, limits, packet);
    }

    let mut cursor = 0usize;
    while cursor < payload.len() {
        let next = cursor
            .saturating_add(QUIC_STREAM_RECORD_PAYLOAD_BYTES)
            .min(payload.len());
        let split = Frame::StreamData {
            stream_id: *stream_id,
            offset: offset.saturating_add(cursor as u64),
            payload: payload.slice(cursor..next),
        };
        encode_length_prefixed_frame(&split, limits, packet)?;
        cursor = next;
    }
    Ok(())
}

fn encode_length_prefixed_frame(
    frame: &Frame,
    limits: CodecLimits,
    packet: &mut Vec<u8>,
) -> Result<(), QuicCarrierError> {
    let len_offset = packet.len();
    packet.extend_from_slice(&[0u8; FRAME_LEN_BYTES]);
    let frame_start = packet.len();
    encode_frame_into(frame, limits, packet)?;
    let frame_len = packet.len().saturating_sub(frame_start);
    let frame_len = u32::try_from(frame_len).map_err(|_| QuicCarrierError::FrameTooLarge)?;
    packet[len_offset..len_offset + FRAME_LEN_BYTES].copy_from_slice(&frame_len.to_be_bytes());
    Ok(())
}

impl RecvStream {
    pub fn enable_ip_packets(&mut self) -> Result<(), QuicCarrierError> {
        self.native.enable_ip_packets()?;
        Ok(())
    }

    pub(super) fn new(
        stream: H3RecvStream,
        native: NativeDatagramReceiver,
        known_datagram_flows: Arc<Mutex<DatagramFlowRegistry>>,
        known_ip_tunnel: Arc<Mutex<IpTunnelRegistry>>,
        max_deferred_native_bytes: usize,
    ) -> Self {
        Self {
            stream,
            native,
            known_datagram_flows,
            known_ip_tunnel,
            read_buffer: BytesMut::new(),
            pending_h3_data: Bytes::new(),
            deferred_native: VecDeque::new(),
            deferred_native_bytes: 0,
            max_deferred_native_bytes: max_deferred_native_bytes.max(1),
        }
    }

    fn buffered_frame_len(&self, limits: CodecLimits) -> Result<Option<usize>, QuicCarrierError> {
        if self.read_buffer.len() < FRAME_LEN_BYTES {
            return Ok(None);
        }
        let len = u32::from_be_bytes([
            self.read_buffer[0],
            self.read_buffer[1],
            self.read_buffer[2],
            self.read_buffer[3],
        ]) as usize;
        if len > limits.max_frame_bytes {
            return Err(QuicCarrierError::FrameTooLarge);
        }
        Ok(Some(len))
    }

    fn pop_buffered_frame(
        &mut self,
        limits: CodecLimits,
    ) -> Result<Option<Frame>, QuicCarrierError> {
        let Some(len) = self.buffered_frame_len(limits)? else {
            return Ok(None);
        };
        let frame_end = FRAME_LEN_BYTES.saturating_add(len);
        if self.read_buffer.len() < frame_end {
            return Ok(None);
        }
        let frame_slice = &self.read_buffer[FRAME_LEN_BYTES..frame_end];
        let header = decode_exact_frame_header(frame_slice, limits)?;
        let frame = if let Some(prefix_len) = header.data_payload_prefix_len()
            && header.payload_len() >= prefix_len
        {
            let prefix = decode_payload_frame_prefix(
                header,
                &frame_slice[FRAME_HEADER_LEN..FRAME_HEADER_LEN + prefix_len],
                limits,
            )?;
            let payload_start = FRAME_LEN_BYTES + FRAME_HEADER_LEN + prefix_len;
            let payload = if self.read_buffer.len() == frame_end
                && self.read_buffer.capacity() <= frame_end + 64
            {
                let mut owned = std::mem::take(&mut self.read_buffer).freeze();
                owned.advance(payload_start);
                if owned.is_unique() {
                    owned
                } else {
                    Bytes::copy_from_slice(&owned)
                }
            } else {
                let payload = Bytes::copy_from_slice(&self.read_buffer[payload_start..frame_end]);
                self.read_buffer.advance(frame_end);
                if self.read_buffer.is_empty() && self.read_buffer.capacity() > 16 * 1024 {
                    self.read_buffer = BytesMut::new();
                }
                payload
            };
            prefix.into_frame(payload)
        } else {
            let frame = decode_frame_body_slice(header, &frame_slice[FRAME_HEADER_LEN..], limits)?;
            self.read_buffer.advance(frame_end);
            if self.read_buffer.is_empty() && self.read_buffer.capacity() > 16 * 1024 {
                self.read_buffer = BytesMut::new();
            }
            frame
        };
        self.accept_reliable_frame(frame)
    }

    fn pop_pending_h3_frame(
        &mut self,
        limits: CodecLimits,
    ) -> Result<Option<Frame>, QuicCarrierError> {
        let Some(frame) = decode_ready_h3_frame(&mut self.pending_h3_data, limits)? else {
            return Ok(None);
        };
        self.accept_reliable_frame(frame)
    }

    fn accept_reliable_frame(&mut self, frame: Frame) -> Result<Option<Frame>, QuicCarrierError> {
        let suppress = match &frame {
            Frame::OpenDatagramFlow { flow_id, .. } => {
                self.known_datagram_flows
                    .lock()
                    .expect("HTTP Datagram flow lock")
                    .state(*flow_id)
                    == DatagramFlowState::Closed
            }
            Frame::DatagramFeedback { flow_id, .. } => {
                self.known_datagram_flows
                    .lock()
                    .expect("HTTP Datagram flow lock")
                    .state(*flow_id)
                    != DatagramFlowState::Active
            }
            _ => false,
        };
        if matches!(
            frame,
            Frame::OpenDatagramFlow { .. } | Frame::DatagramClose { .. }
        ) {
            mutate_datagram_flows(&self.known_datagram_flows, |flows| {
                flows.apply_received_transitions(std::slice::from_ref(&frame))
            })?;
        }
        if matches!(
            frame,
            Frame::OpenIpTunnel { .. } | Frame::IpTunnelReady { .. } | Frame::IpTunnelClose { .. }
        ) {
            self.known_ip_tunnel
                .lock()
                .expect("native IP tunnel lock")
                .apply_transitions(std::slice::from_ref(&frame))?;
        }
        match &frame {
            Frame::DatagramClose { flow_id } => self.purge_deferred_datagrams(*flow_id),
            Frame::IpTunnelClose { tunnel_id, .. } => self.purge_deferred_ip_packets(*tunnel_id),
            _ => {}
        }
        Ok((!suppress).then_some(frame))
    }

    fn pop_ready_native(&mut self) -> Option<NativeReceivedFrame> {
        if self.deferred_native.is_empty() {
            return None;
        }
        self.expire_deferred_native();
        if self.deferred_native.is_empty() {
            return None;
        }
        let index = self.deferred_native.iter().position(|deferred| {
            self.native_frame_state(&deferred.frame) == NativeFrameState::Ready
        })?;
        let deferred = self
            .deferred_native
            .remove(index)
            .expect("deferred native frame index exists");
        self.deferred_native_bytes = self
            .deferred_native_bytes
            .saturating_sub(native_frame_payload_bytes(&deferred.frame));
        Some(NativeReceivedFrame {
            frame: deferred.frame,
            association_deadline: Some(deferred.deadline),
        })
    }

    fn native_frame_state(&self, frame: &Frame) -> NativeFrameState {
        match frame {
            Frame::DatagramData { flow_id, .. } => match self
                .known_datagram_flows
                .lock()
                .expect("HTTP Datagram flow lock")
                .state(*flow_id)
            {
                DatagramFlowState::Active => NativeFrameState::Ready,
                DatagramFlowState::Unknown => NativeFrameState::Pending,
                DatagramFlowState::Refused | DatagramFlowState::Closed => NativeFrameState::Closed,
            },
            Frame::IpPacket { tunnel_id, .. } => match self
                .known_ip_tunnel
                .lock()
                .expect("native IP tunnel lock")
                .state(*tunnel_id)
            {
                IpTunnelState::Ready(_) => NativeFrameState::Ready,
                IpTunnelState::Unknown | IpTunnelState::Open(_) => NativeFrameState::Pending,
                IpTunnelState::Closed(_) => NativeFrameState::Closed,
            },
            _ => NativeFrameState::Closed,
        }
    }

    fn defer_native(&mut self, received: NativeReceivedFrame) {
        let bytes = native_frame_payload_bytes(&received.frame);
        if self.deferred_native_bytes.saturating_add(bytes) > self.max_deferred_native_bytes {
            return;
        }
        let deadline = match &received.frame {
            Frame::DatagramData { .. } | Frame::IpPacket { .. } => {
                match received.association_deadline {
                    Some(deadline) if deadline > std::time::Instant::now() => deadline,
                    _ => return,
                }
            }
            _ => return,
        };
        self.deferred_native_bytes = self.deferred_native_bytes.saturating_add(bytes);
        self.deferred_native.push_back(DeferredNative {
            frame: received.frame,
            deadline,
        });
    }

    fn expire_deferred_native(&mut self) {
        let now = std::time::Instant::now();
        let mut retained_bytes = 0usize;
        self.deferred_native.retain(|deferred| {
            let retain = deferred.deadline > now;
            if retain {
                retained_bytes =
                    retained_bytes.saturating_add(native_frame_payload_bytes(&deferred.frame));
            }
            retain
        });
        self.deferred_native_bytes = retained_bytes;
    }

    fn purge_deferred_datagrams(&mut self, closed_flow_id: DatagramFlowId) {
        let mut retained_bytes = 0usize;
        self.deferred_native.retain(|deferred| {
            let retain = !matches!(
                deferred.frame,
                Frame::DatagramData { flow_id, .. } if flow_id == closed_flow_id
            );
            if retain {
                retained_bytes =
                    retained_bytes.saturating_add(native_frame_payload_bytes(&deferred.frame));
            }
            retain
        });
        self.deferred_native_bytes = retained_bytes;
    }

    fn purge_deferred_ip_packets(&mut self, closed_tunnel_id: IpTunnelId) {
        let mut retained_bytes = 0usize;
        self.deferred_native.retain(|deferred| {
            let retain = !matches!(
                deferred.frame,
                Frame::IpPacket { tunnel_id, .. } if tunnel_id == closed_tunnel_id
            );
            if retain {
                retained_bytes =
                    retained_bytes.saturating_add(native_frame_payload_bytes(&deferred.frame));
            }
            retain
        });
        self.deferred_native_bytes = retained_bytes;
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum NativeFrameState {
    Ready,
    Pending,
    Closed,
}

fn native_frame_payload_bytes(frame: &Frame) -> usize {
    match frame {
        Frame::DatagramData { payload, .. } | Frame::IpPacket { payload, .. } => payload.len(),
        _ => 0,
    }
}

fn decode_exact_frame_header(
    frame_slice: &[u8],
    limits: CodecLimits,
) -> Result<crate::protocol::codec::DecodedFrameHeader, CodecError> {
    if frame_slice.len() < FRAME_HEADER_LEN {
        return Err(CodecError::UnexpectedEof);
    }
    if frame_slice.len() > limits.max_frame_bytes {
        return Err(CodecError::FrameTooLarge {
            actual: frame_slice.len(),
            limit: limits.max_frame_bytes,
        });
    }
    let header = decode_frame_header(&frame_slice[..FRAME_HEADER_LEN], limits)?;
    let expected_len = header.frame_len()?;
    match frame_slice.len().cmp(&expected_len) {
        std::cmp::Ordering::Less => Err(CodecError::UnexpectedEof),
        std::cmp::Ordering::Greater => Err(CodecError::TrailingBytes),
        std::cmp::Ordering::Equal => Ok(header),
    }
}

fn decode_ready_h3_frame(
    pending: &mut Bytes,
    limits: CodecLimits,
) -> Result<Option<Frame>, QuicCarrierError> {
    if pending.len() < FRAME_LEN_BYTES {
        return Ok(None);
    }
    let frame_len = u32::from_be_bytes([pending[0], pending[1], pending[2], pending[3]]) as usize;
    if frame_len > limits.max_frame_bytes {
        return Err(QuicCarrierError::FrameTooLarge);
    }
    let record_len = FRAME_LEN_BYTES.saturating_add(frame_len);
    if pending.len() < record_len {
        return Ok(None);
    }

    let frame_slice = &pending[FRAME_LEN_BYTES..record_len];
    let header = decode_exact_frame_header(frame_slice, limits)?;
    let Some(prefix_len) = header.data_payload_prefix_len() else {
        let frame = decode_frame_body_slice(header, &frame_slice[FRAME_HEADER_LEN..], limits)?;
        if pending.len() == record_len {
            *pending = Bytes::new();
        } else {
            pending.advance(record_len);
        }
        return Ok(Some(frame));
    };
    if header.payload_len() < prefix_len {
        let frame = decode_frame_body_slice(header, &frame_slice[FRAME_HEADER_LEN..], limits)?;
        if pending.len() == record_len {
            *pending = Bytes::new();
        } else {
            pending.advance(record_len);
        }
        return Ok(Some(frame));
    }

    let prefix = decode_payload_frame_prefix(
        header,
        &frame_slice[FRAME_HEADER_LEN..FRAME_HEADER_LEN + prefix_len],
        limits,
    )?;
    let payload_start = FRAME_LEN_BYTES + FRAME_HEADER_LEN + prefix_len;
    let DecodedPayloadPrefix::StreamData {
        stream_id,
        offset,
        data_len,
    } = prefix
    else {
        let payload = if pending.len() == record_len {
            let mut owned = std::mem::take(pending);
            owned.advance(payload_start);
            if owned.is_unique() {
                owned
            } else {
                Bytes::copy_from_slice(&owned)
            }
        } else {
            let payload = Bytes::copy_from_slice(&pending[payload_start..record_len]);
            pending.advance(record_len);
            payload
        };
        return Ok(Some(prefix.into_frame(payload)));
    };

    let frame_overhead = frame_len.saturating_sub(data_len);
    let mut total_payload_len = data_len;
    let mut coalesced_ranges = smallvec::SmallVec::<[(usize, usize); 8]>::new();
    let mut scan_offset = record_len;
    loop {
        let rest = &pending[scan_offset..];
        if rest.len() < FRAME_LEN_BYTES {
            break;
        }
        let next_frame_len = u32::from_be_bytes([rest[0], rest[1], rest[2], rest[3]]) as usize;
        if next_frame_len > limits.max_frame_bytes {
            break;
        }
        let next_record_len = FRAME_LEN_BYTES.saturating_add(next_frame_len);
        if rest.len() < next_record_len {
            break;
        }
        let next_slice = &rest[FRAME_LEN_BYTES..next_record_len];
        let Ok(next_header) = decode_exact_frame_header(next_slice, limits) else {
            break;
        };
        let Some(next_prefix_len) = next_header.data_payload_prefix_len() else {
            break;
        };
        if next_header.payload_len() < next_prefix_len {
            break;
        }
        let Ok(DecodedPayloadPrefix::StreamData {
            stream_id: next_stream_id,
            offset: next_offset,
            data_len: next_data_len,
        }) = decode_payload_frame_prefix(
            next_header,
            &next_slice[FRAME_HEADER_LEN..FRAME_HEADER_LEN + next_prefix_len],
            limits,
        )
        else {
            break;
        };
        let Some(expected_offset) = offset.checked_add(total_payload_len as u64) else {
            break;
        };
        if next_stream_id != stream_id || next_offset != expected_offset {
            break;
        }
        let Some(next_total_payload_len) = total_payload_len.checked_add(next_data_len) else {
            break;
        };
        let within_frame_limit = frame_overhead
            .checked_add(next_total_payload_len)
            .is_some_and(|len| len <= limits.max_frame_bytes);
        if next_total_payload_len > limits.max_payload_bytes || !within_frame_limit {
            break;
        }

        let piece_start = scan_offset + FRAME_LEN_BYTES + FRAME_HEADER_LEN + next_prefix_len;
        let piece_end = scan_offset + next_record_len;
        coalesced_ranges.push((piece_start, piece_end));
        total_payload_len = next_total_payload_len;
        scan_offset = piece_end;
    }

    let final_payload = if coalesced_ranges.is_empty() {
        if pending.len() == record_len {
            let mut owned = std::mem::take(pending);
            owned.advance(payload_start);
            if owned.is_unique() {
                owned
            } else {
                Bytes::copy_from_slice(&owned)
            }
        } else {
            let payload = Bytes::copy_from_slice(&pending[payload_start..record_len]);
            pending.advance(record_len);
            payload
        }
    } else {
        let mut combined = Vec::with_capacity(total_payload_len);
        combined.extend_from_slice(&pending[payload_start..record_len]);
        for (start, end) in coalesced_ranges {
            combined.extend_from_slice(&pending[start..end]);
        }
        if pending.len() == scan_offset {
            *pending = Bytes::new();
        } else {
            pending.advance(scan_offset);
        }
        Bytes::from(combined)
    };

    Ok(Some(Frame::StreamData {
        stream_id,
        offset,
        payload: final_payload,
    }))
}

/// Decode-time local custody. Only DATAGRAM_DATA reads the clock and carries
/// expiry metadata. Reliable bulk takes no new clock read or allocation.
/// Runtime datagram mailboxes must retain this deadline instead of restamping TTL.
#[derive(Debug)]
pub enum ReceivedFrame {
    Frame(Frame),
    Datagram {
        flow_id: DatagramFlowId,
        datagram_id: crate::protocol::DatagramId,
        payload: Bytes,
        expires_at: std::time::Instant,
    },
}

impl ReceivedFrame {
    fn decoded(frame: Frame) -> Self {
        match frame {
            Frame::DatagramData {
                flow_id,
                datagram_id,
                ttl_ms,
                payload,
            } => Self::Datagram {
                flow_id,
                datagram_id,
                payload,
                expires_at: std::time::Instant::now()
                    + std::time::Duration::from_millis(u64::from(ttl_ms)),
            },
            frame => Self::Frame(frame),
        }
    }

    fn native(received: NativeReceivedFrame) -> Option<Self> {
        Some(match received.frame {
            Frame::DatagramData {
                flow_id,
                datagram_id,
                payload,
                ..
            } => Self::Datagram {
                flow_id,
                datagram_id,
                payload,
                // Native's first-fragment clock is authoritative, including
                // time spent copying the complete payload or awaiting OPEN.
                expires_at: received.association_deadline?,
            },
            frame => Self::Frame(frame),
        })
    }

    /// Legacy direct readers receive a conservatively rounded remaining TTL.
    /// Owner readers retain the exact absolute deadline in ReceivedFrame.
    fn into_current_frame(self) -> Option<Frame> {
        match self {
            Self::Frame(frame) => Some(frame),
            Self::Datagram {
                flow_id,
                datagram_id,
                payload,
                expires_at,
            } => {
                let remaining = expires_at
                    .saturating_duration_since(std::time::Instant::now())
                    .as_millis()
                    .min(u128::from(u32::MAX)) as u32;
                if remaining == 0 {
                    return None;
                }
                Some(Frame::DatagramData {
                    flow_id,
                    datagram_id,
                    payload,
                    ttl_ms: remaining,
                })
            }
        }
    }
}

pub async fn read_frame(
    recv: &mut RecvStream,
    limits: CodecLimits,
) -> Result<Frame, QuicCarrierError> {
    loop {
        if let Some(frame) = read_frame_with_deadline(recv, limits)
            .await?
            .into_current_frame()
        {
            return Ok(frame);
        }
    }
}

pub async fn read_frame_with_deadline(
    recv: &mut RecvStream,
    limits: CodecLimits,
) -> Result<ReceivedFrame, QuicCarrierError> {
    if let Err(error) = recv.stream.ensure_success_response().await {
        recv.native.retire_route();
        return Err(error);
    }
    loop {
        if let Some(frame) = recv.pop_buffered_frame(limits)? {
            return Ok(ReceivedFrame::decoded(frame));
        }
        if let Some(received) = recv.pop_ready_native()
            && let Some(received) = ReceivedFrame::native(received)
        {
            return Ok(received);
        }
        if !recv.pending_h3_data.is_empty() {
            if recv.read_buffer.is_empty() {
                if let Some(frame) = recv.pop_pending_h3_frame(limits)? {
                    return Ok(ReceivedFrame::decoded(frame));
                }
                if recv.pending_h3_data.len() >= FRAME_LEN_BYTES {
                    // `pop_pending_h3_frame` validated the header and saw the
                    // frame spans multiple H3 chunks. Allocate the exact record
                    // size once so we avoid a 4-byte header allocation + realloc
                    // without pinning multiple frames in an oversized slab.
                    let frame_len = u32::from_be_bytes([
                        recv.pending_h3_data[0],
                        recv.pending_h3_data[1],
                        recv.pending_h3_data[2],
                        recv.pending_h3_data[3],
                    ]) as usize;
                    let record_len = FRAME_LEN_BYTES.saturating_add(frame_len);
                    if recv.read_buffer.capacity() < record_len {
                        recv.read_buffer = BytesMut::with_capacity(record_len);
                    }
                    let chunk = std::mem::take(&mut recv.pending_h3_data);
                    recv.read_buffer.extend_from_slice(&chunk);
                    continue;
                }
            }
            let required = match recv.buffered_frame_len(limits)? {
                Some(frame_len) => {
                    let needed = FRAME_LEN_BYTES
                        .saturating_add(frame_len)
                        .saturating_sub(recv.read_buffer.len());
                    // Pre-reserve the full remaining record in one step so
                    // multi-chunk reads never trigger a 2-3x BytesMut doubling cascade.
                    recv.read_buffer.reserve(needed);
                    needed
                }
                None => FRAME_LEN_BYTES.saturating_sub(recv.read_buffer.len()),
            };
            let copy_len = required.min(recv.pending_h3_data.len());
            recv.read_buffer
                .extend_from_slice(&recv.pending_h3_data[..copy_len]);
            if copy_len == recv.pending_h3_data.len() {
                recv.pending_h3_data = Bytes::new();
            } else {
                recv.pending_h3_data.advance(copy_len);
            }
            continue;
        }

        tokio::select! {
            data = recv.stream.recv_data() => {
                let data = match data {
                    Ok(Some(data)) => data,
                    Ok(None) => {
                        recv.native.retire_route();
                        return if recv.read_buffer.is_empty() {
                            Err(QuicCarrierError::StreamFinished)
                        } else {
                            Err(QuicCarrierError::UnexpectedEnd)
                        };
                    }
                    Err(error) => {
                        recv.native.retire_route();
                        return Err(error);
                    }
                };
                if data.is_empty() {
                    continue;
                }
                // H3 DATA boundaries are independent from MPP record
                // boundaries. Retain the adapter-owned chunk and copy only
                // enough to complete the current length-prefixed record so
                // read_buffer itself never exceeds the configured frame cap.
                recv.pending_h3_data = data;
            }
            frame = recv.native.recv_frame(limits) => {
                let received = match frame {
                    Ok(frame) => frame,
                    Err(error) => {
                        recv.native.retire_route();
                        return Err(error);
                    }
                };
                match recv.native_frame_state(&received.frame) {
                    NativeFrameState::Ready => {
                        if let Some(received) = ReceivedFrame::native(received) {
                            return Ok(received);
                        }
                    },
                    NativeFrameState::Closed => {
                        // RFC 9297 requires datagrams associated with a closed
                        // request direction to be silently dropped. MPP also
                        // closes each inner flow reliably before this state.
                    }
                    NativeFrameState::Pending => {
                        // QUIC DATAGRAM can legally overtake the reliable
                        // association DATA. Keep only a bounded amount until
                        // its reliable open/ready transition is decoded; there
                        // is no cross-flow reliable HOL.
                        recv.defer_native(received);
                    }
                }
            }
        }
    }
}

pub async fn finish_stream(send: &mut SendStream) -> Result<(), QuicCarrierError> {
    send.stream.finish().await
}

#[cfg(test)]
#[path = "tests_stream.rs"]
mod tests;
