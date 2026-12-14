//! RFC 9297 HTTP Datagrams associated with an HTTP/3 request stream.
//!
//! Quinn owns unreliable delivery. This adapter adds only the Quarter Stream
//! ID and bounded, versioned fragment envelopes so an MPP application datagram
//! or IP packet keeps one directional identity when it exceeds the path MTU.

use super::QuicCarrierError;
use crate::protocol::codec::CodecLimits;
use crate::protocol::{DatagramFlowId, DatagramId, Frame, IpPacketId, IpTunnelId};
use bytes::{Buf, Bytes};
use quinn::Connection;
use std::collections::{BTreeSet, HashMap, HashSet, VecDeque};
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};
use tokio::sync::mpsc;

const NATIVE_DATAGRAM_VERSION: u8 = 1;
const NATIVE_FRAGMENT_HEADER_BYTES: usize = 1 + 8 + 8 + 4 + 2 + 2 + 4;
const NATIVE_IP_PACKET_VERSION: u8 = 2;
const NATIVE_IP_FRAGMENT_HEADER_BYTES: usize = 1 + 8 + 8 + 2 + 2 + 4;
const MAX_NATIVE_FRAGMENTS: usize = 64;
const MAX_QUARTER_STREAM_ID: u64 = (1_u64 << 60) - 1;

#[cfg(test)]
#[path = "tests_ip_observation.rs"]
mod ip_observation;
#[cfg(test)]
pub(super) use ip_observation::{IpEventKind, IpRejectReason, NativeIpTestObservation};

#[derive(Debug)]
struct Route {
    generation: u64,
    retired: Arc<AtomicBool>,
    tx: mpsc::Sender<BudgetedPacket>,
    ip_tx: Option<mpsc::UnboundedSender<BudgetedPacket>>,
}

#[derive(Debug, Default)]
struct RoutingTable {
    active: HashMap<u64, Route>,
    pending: HashMap<u64, VecDeque<PendingPacket>>,
    retired: HashSet<u64>,
    retired_order: VecDeque<u64>,
}

#[derive(Debug)]
struct PendingPacket {
    deadline: Instant,
    packet: BudgetedPacket,
}

#[derive(Debug)]
struct HubState {
    #[cfg(test)]
    ip_observation: Arc<std::sync::OnceLock<NativeIpTestObservation>>,
    routing: Mutex<RoutingTable>,
    next_generation: AtomicU64,
    buffered_bytes: Arc<AtomicUsize>,
    max_buffered_bytes: usize,
    max_routes: usize,
    max_pending_packets_per_route: usize,
    reassemblies: Mutex<ReassemblyPool>,
    active_partials: AtomicUsize,
    max_payload_bytes: usize,
    max_active_reassemblies: usize,
    dropped_packets: AtomicU64,
}

#[derive(Debug, Clone)]
pub(super) struct NativeDatagramHub {
    connection: Connection,
    state: Arc<HubState>,
    route_queue: usize,
}

#[derive(Debug, Clone)]
pub(super) struct NativeDatagramSender {
    #[cfg(test)]
    ip_observation: Arc<std::sync::OnceLock<NativeIpTestObservation>>,
    connection: Connection,
    request_stream_id: u64,
}

#[derive(Debug)]
pub(super) struct NativeDatagramReceiver {
    request_stream_id: u64,
    generation: u64,
    retired: Arc<AtomicBool>,
    state: Arc<HubState>,
    rx: mpsc::Receiver<BudgetedPacket>,
    ip_rx: Option<mpsc::UnboundedReceiver<BudgetedPacket>>,
}

#[derive(Debug)]
pub(super) struct NativeReceivedFrame {
    pub(super) frame: Frame,
    /// Receiver-owned absolute expiry: the first UDP fragment's lifetime, or
    /// the IP packet's bound while it overtakes reliable tunnel readiness.
    /// This survives reassembly and reliable-association deferral.
    pub(super) association_deadline: Option<Instant>,
}

#[derive(Debug)]
struct BudgetedPacket {
    bytes: Bytes,
    buffered_bytes: Arc<AtomicUsize>,
    received_at: Instant,
    ip_deadline: Option<Instant>,
}

impl Drop for BudgetedPacket {
    fn drop(&mut self) {
        self.buffered_bytes
            .fetch_sub(self.bytes.len(), Ordering::AcqRel);
    }
}

#[derive(Debug)]
struct Reassembly {
    admitted_at: Instant,
    deadline: Instant,
    ttl_ms: u32,
    total_len: usize,
    received_len: usize,
    parts: Vec<Option<BudgetedPacket>>,
}

#[derive(Debug)]
struct Fragment {
    flow_id: DatagramFlowId,
    datagram_id: DatagramId,
    ttl_ms: u32,
    index: usize,
    count: usize,
    total_len: usize,
    packet: BudgetedPacket,
    payload_offset: usize,
    received_at: Instant,
}

#[derive(Debug)]
struct IpReassembly {
    admitted_at: Instant,
    deadline: Instant,
    total_len: usize,
    received_len: usize,
    parts: Vec<Option<BudgetedPacket>>,
}

#[derive(Debug)]
struct IpFragment {
    tunnel_id: IpTunnelId,
    packet_id: IpPacketId,
    index: usize,
    count: usize,
    total_len: usize,
    packet: BudgetedPacket,
    payload_offset: usize,
    deadline: Instant,
}

// Exact pool custody includes kind and registration generation. Byte custody
// can leave the pool, so only that budget retains its shared atomic counter.
type UdpAssemblyKey = (u64, u64, DatagramFlowId, DatagramId);
type IpAssemblyKey = (u64, u64, IpTunnelId, IpPacketId);
type AssemblyOwner = (u64, u64);

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
enum AssemblyKey {
    Udp(UdpAssemblyKey),
    Ip(IpAssemblyKey),
}

impl AssemblyKey {
    fn owner(self) -> AssemblyOwner {
        match self {
            Self::Udp(key) => (key.0, key.1),
            Self::Ip(key) => (key.0, key.1),
        }
    }
}

#[derive(Debug)]
enum PartialAssembly {
    Udp(Reassembly),
    Ip(IpReassembly),
}

#[derive(Debug, Default)]
struct ReassemblyPool {
    udp: HashMap<UdpAssemblyKey, Reassembly>,
    ip: HashMap<IpAssemblyKey, IpReassembly>,
    // Exact entries, never lazy tombstones. This length is the shared partial
    // count authority; no independent counter/permit can diverge or own us.
    age: BTreeSet<(Instant, AssemblyKey)>,
    deadlines: HashMap<AssemblyOwner, BTreeSet<(Instant, AssemblyKey)>>,
}

impl ReassemblyPool {
    fn index_insert(&mut self, key: AssemblyKey, admitted_at: Instant, deadline: Instant) {
        assert!(
            self.age.insert((admitted_at, key)),
            "one age entry per partial"
        );
        assert!(
            self.deadlines
                .entry(key.owner())
                .or_default()
                .insert((deadline, key)),
            "one deadline entry per partial"
        );
    }

    fn index_remove(&mut self, key: AssemblyKey, admitted_at: Instant, deadline: Instant) {
        assert!(
            self.age.remove(&(admitted_at, key)),
            "exact partial age exists"
        );
        let deadlines = self
            .deadlines
            .get_mut(&key.owner())
            .expect("partial owner exists");
        assert!(
            deadlines.remove(&(deadline, key)),
            "exact partial deadline exists"
        );
        if deadlines.is_empty() {
            self.deadlines.remove(&key.owner());
        }
    }

    fn insert_udp(&mut self, state: &HubState, key: UdpAssemblyKey, entry: Reassembly) {
        self.index_insert(AssemblyKey::Udp(key), entry.admitted_at, entry.deadline);
        assert!(
            self.udp.insert(key, entry).is_none(),
            "new UDP partial identity"
        );
        state.active_partials.fetch_add(1, Ordering::Release);
    }

    fn insert_ip(&mut self, state: &HubState, key: IpAssemblyKey, entry: IpReassembly) {
        self.index_insert(AssemblyKey::Ip(key), entry.admitted_at, entry.deadline);
        assert!(
            self.ip.insert(key, entry).is_none(),
            "new IP partial identity"
        );
        state.active_partials.fetch_add(1, Ordering::Release);
    }

    fn remove_udp(&mut self, state: &HubState, key: UdpAssemblyKey) -> Option<Reassembly> {
        let entry = self.udp.remove(&key)?;
        self.index_remove(AssemblyKey::Udp(key), entry.admitted_at, entry.deadline);
        state.active_partials.fetch_sub(1, Ordering::AcqRel);
        Some(entry)
    }

    fn remove_ip(&mut self, state: &HubState, key: IpAssemblyKey) -> Option<IpReassembly> {
        let entry = self.ip.remove(&key)?;
        self.index_remove(AssemblyKey::Ip(key), entry.admitted_at, entry.deadline);
        state.active_partials.fetch_sub(1, Ordering::AcqRel);
        Some(entry)
    }

    fn remove(&mut self, state: &HubState, key: AssemblyKey) -> Option<PartialAssembly> {
        match key {
            AssemblyKey::Udp(key) => self.remove_udp(state, key).map(PartialAssembly::Udp),
            AssemblyKey::Ip(key) => self.remove_ip(state, key).map(PartialAssembly::Ip),
        }
    }

    fn shorten_deadline(&mut self, key: AssemblyKey, deadline: Instant) {
        let old = match key {
            AssemblyKey::Udp(key) => self.udp.get(&key).expect("UDP partial exists").deadline,
            AssemblyKey::Ip(key) => self.ip.get(&key).expect("IP partial exists").deadline,
        };
        if deadline >= old {
            return;
        }
        let deadlines = self
            .deadlines
            .get_mut(&key.owner())
            .expect("partial owner exists");
        assert!(deadlines.remove(&(old, key)), "exact old deadline exists");
        assert!(
            deadlines.insert((deadline, key)),
            "new exact deadline entry"
        );
        match key {
            AssemblyKey::Udp(key) => {
                self.udp.get_mut(&key).expect("UDP partial exists").deadline = deadline
            }
            AssemblyKey::Ip(key) => {
                self.ip.get_mut(&key).expect("IP partial exists").deadline = deadline
            }
        }
    }

    fn evict_oldest(&mut self, state: &HubState) -> bool {
        let Some((_, key)) = self.age.first().copied() else {
            return false;
        };
        let entry = self.remove(state, key).expect("indexed partial exists");
        let dropped_parts = match &entry {
            PartialAssembly::Udp(entry) => entry.parts.iter().filter(|part| part.is_some()).count(),
            PartialAssembly::Ip(entry) => entry.parts.iter().filter(|part| part.is_some()).count(),
        };
        // Actual buffers leave custody now; no revoked payload waits in idle
        // receivers. The index has no native buffers/leases of its own.
        drop(entry);
        state
            .dropped_packets
            .fetch_add(dropped_parts as u64, Ordering::Relaxed);
        true
    }

    fn make_room(&mut self, state: &HubState) -> bool {
        while self.age.len() >= state.max_active_reassemblies {
            if !self.evict_oldest(state) {
                return false;
            }
        }
        true
    }

    fn next_expiry(&self, owner: AssemblyOwner) -> Option<Instant> {
        self.deadlines
            .get(&owner)?
            .first()
            .map(|(deadline, _)| *deadline)
    }

    fn remove_expired(
        &mut self,
        state: &HubState,
        owner: AssemblyOwner,
        now: Instant,
    ) -> Option<(AssemblyKey, PartialAssembly)> {
        let (deadline, key) = self.deadlines.get(&owner)?.first().copied()?;
        if deadline > now {
            return None;
        }
        Some((
            key,
            self.remove(state, key).expect("indexed partial exists"),
        ))
    }

    fn clear_owner(&mut self, state: &HubState, stream: u64, generation: u64) {
        while let Some(key) = self
            .deadlines
            .get(&(stream, generation))
            .and_then(|deadlines| deadlines.first())
            .map(|(_, key)| *key)
        {
            drop(self.remove(state, key).expect("indexed partial exists"));
        }
    }
}

impl NativeDatagramHub {
    pub(super) fn new(
        connection: Connection,
        max_buffered_bytes: usize,
        max_routes: usize,
        route_queue: usize,
        max_payload_bytes: usize,
    ) -> Self {
        let state = Arc::new(HubState {
            #[cfg(test)]
            ip_observation: Arc::new(std::sync::OnceLock::new()),
            routing: Mutex::new(RoutingTable::default()),
            next_generation: AtomicU64::new(1),
            buffered_bytes: Arc::new(AtomicUsize::new(0)),
            max_buffered_bytes: max_buffered_bytes.max(1),
            max_routes: max_routes.max(1),
            max_pending_packets_per_route: route_queue.max(1),
            reassemblies: Mutex::new(ReassemblyPool::default()),
            active_partials: AtomicUsize::new(0),
            max_payload_bytes,
            max_active_reassemblies: (max_buffered_bytes / 1_200).clamp(16, 256),
            dropped_packets: AtomicU64::new(0),
        });
        let hub = Self {
            connection: connection.clone(),
            state: state.clone(),
            route_queue: route_queue.max(1),
        };
        tokio::spawn(run_datagram_router(connection, state));
        hub
    }

    pub(super) fn sender(&self, request_stream_id: u64) -> NativeDatagramSender {
        NativeDatagramSender {
            #[cfg(test)]
            ip_observation: self.state.ip_observation.clone(),
            connection: self.connection.clone(),
            request_stream_id,
        }
    }

    #[cfg(test)]
    pub(super) fn observe_ip(&self, observation: NativeIpTestObservation) {
        self.state
            .ip_observation
            .set(observation)
            .expect("one native IP test observer");
    }

    pub(super) fn register(
        &self,
        request_stream_id: u64,
    ) -> Result<NativeDatagramReceiver, QuicCarrierError> {
        let generation = self.state.next_generation.fetch_add(1, Ordering::Relaxed);
        let (tx, rx) = mpsc::channel(self.route_queue);
        let retired = Arc::new(AtomicBool::new(false));
        let mut routing = self
            .state
            .routing
            .lock()
            .expect("native datagram route lock");
        let replacing_active = routing.active.contains_key(&request_stream_id);
        let pending = routing.pending.remove(&request_stream_id);
        if !replacing_active && !make_room_for_active_route(&self.state, &mut routing) {
            return Err(QuicCarrierError::NativeDatagramRoutesExhausted);
        }
        if let Some(pending) = pending {
            let now = Instant::now();
            for pending in pending {
                if pending.deadline <= now
                    || route_active_packet(&tx, None, pending.packet).is_err()
                {
                    self.state.dropped_packets.fetch_add(1, Ordering::Relaxed);
                }
            }
        }
        // Publish the active route only after the pre-route queue is drained
        // while holding the same lock used by the router. A newly arriving
        // packet therefore cannot jump ahead of the retained first flight.
        replace_active_route(
            &self.state,
            &mut routing,
            request_stream_id,
            Route {
                generation,
                retired: retired.clone(),
                tx,
                ip_tx: None,
            },
        );
        drop(routing);
        Ok(NativeDatagramReceiver {
            request_stream_id,
            generation,
            retired,
            state: self.state.clone(),
            rx,
            ip_rx: None,
        })
    }

    #[cfg(test)]
    pub(super) fn routing_counts(&self) -> (usize, usize, u64) {
        let routing = self
            .state
            .routing
            .lock()
            .expect("native datagram route lock");
        (
            routing.active.len(),
            routing.pending.len(),
            self.state.dropped_packets.load(Ordering::Acquire),
        )
    }
}

fn replace_active_route(
    state: &HubState,
    routing: &mut RoutingTable,
    request_stream_id: u64,
    route: Route,
) {
    if let Some(previous) = routing.active.insert(request_stream_id, route) {
        let mut pool = state.reassemblies.lock().expect("native partial pool lock");
        previous.retired.store(true, Ordering::Release);
        pool.clear_owner(state, request_stream_id, previous.generation);
    }
}

fn make_room_for_active_route(state: &HubState, routing: &mut RoutingTable) -> bool {
    while routing.active.len().saturating_add(routing.pending.len()) >= state.max_routes {
        // A resolved H3 request is authoritative. Prefer it over an
        // unregistered Quarter Stream ID that may be attacker-selected, and
        // evict the pending route closest to expiry. Dropping its packets
        // releases the shared byte budget immediately.
        let Some(pending_id) = routing
            .pending
            .iter()
            .filter_map(|(request_stream_id, packets)| {
                packets
                    .front()
                    .map(|packet| (packet.deadline, *request_stream_id))
            })
            .min()
            .map(|(_, request_stream_id)| request_stream_id)
        else {
            return false;
        };
        let packets = routing
            .pending
            .remove(&pending_id)
            .expect("selected pending native route exists");
        state
            .dropped_packets
            .fetch_add(packets.len() as u64, Ordering::Relaxed);
    }
    true
}

/// Whole-message native admission, distinct from transmission or peer receipt.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum NativeDatagramAdmission {
    Admitted,
    Blocked,
    QueueTooSmall,
    TooLarge,
    Expired,
}

/// Immutable framing geometry minted by the exact native H3 sender.
///
/// Retains only a weak native cursor, validated request identity and codec
/// limit. It grants no output authority and reserves no Product/native bytes.
#[derive(Debug, Clone)]
pub struct NativeDatagramEncodingGeometry {
    quarter_stream_id: u64,
    max_payload_bytes: usize,
    sizing_capacity: quinn::DatagramCapacityCursor,
}

impl NativeDatagramEncodingGeometry {
    /// Exact writer framing identity, independent of release/capability state.
    /// A new sizing cursor from this writer must not be confused with another
    /// H3 request on the same native connection or different codec limits.
    pub fn same_framing(&self, other: &Self) -> bool {
        self.quarter_stream_id == other.quarter_stream_id
            && self.max_payload_bytes == other.max_payload_bytes
            && self.sizing_capacity.same_connection(&other.sizing_capacity)
    }

    /// Capability actually used when this geometry was captured. A later
    /// atomic refusal has its own same-lock cursor and may differ.
    pub fn sizing_capacity(&self) -> &quinn::DatagramCapacityCursor {
        &self.sizing_capacity
    }

    /// Recompute prospective encoding with fresh evidence from the same exact
    /// native connection. This quantity is never a positive admission promise.
    pub fn plan(
        &self,
        payload_bytes: usize,
        capacity: &quinn::DatagramCapacityCursor,
    ) -> Result<NativeDatagramEncodingPlan, NativeDatagramPlanRefusal> {
        if !self.sizing_capacity.same_connection(capacity) {
            return Err(NativeDatagramPlanRefusal::WrongConnection);
        }
        NativeDatagramEncodingPlan::new(
            self.quarter_stream_id,
            self.max_payload_bytes,
            payload_bytes,
            capacity
                .max_datagram_size()
                .ok_or(NativeDatagramPlanRefusal::Unavailable)?,
        )
    }
}

/// Structural planning outcomes, distinct from occupied native queue bytes.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum NativeDatagramPlanRefusal {
    WrongConnection,
    Unavailable,
    PayloadLimit,
    FragmentPayload,
    FragmentCount,
    LengthOverflow,
}

/// Checked plan used by the production encoder itself. No payload or native
/// owner is retained; all fields are immutable and private.
#[derive(Debug, Clone)]
pub struct NativeDatagramEncodingPlan {
    quarter_stream_id_bytes: [u8; 8],
    quarter_stream_id_len: usize,
    payload_len: u32,
    fragment_payload_bytes: usize,
    fragment_count: u16,
    encoded_bytes: usize,
    timed_charge: quinn::DatagramBatchCharge,
}

impl NativeDatagramEncodingPlan {
    fn new(
        quarter_stream_id: u64,
        max_payload_bytes: usize,
        payload_bytes: usize,
        maximum: usize,
    ) -> Result<Self, NativeDatagramPlanRefusal> {
        if payload_bytes > max_payload_bytes {
            return Err(NativeDatagramPlanRefusal::PayloadLimit);
        }
        let (quarter_stream_id_bytes, quarter_stream_id_len) =
            encoded_varint_parts(quarter_stream_id)
                .map_err(|_| NativeDatagramPlanRefusal::LengthOverflow)?;
        let envelope_bytes = quarter_stream_id_len + NATIVE_FRAGMENT_HEADER_BYTES;
        let fragment_payload_bytes = maximum
            .checked_sub(envelope_bytes)
            .filter(|value| *value > 0)
            .ok_or(NativeDatagramPlanRefusal::FragmentPayload)?;
        let fragment_count = payload_bytes.max(1).div_ceil(fragment_payload_bytes);
        if fragment_count > MAX_NATIVE_FRAGMENTS {
            return Err(NativeDatagramPlanRefusal::FragmentCount);
        }
        let payload_len =
            u32::try_from(payload_bytes).map_err(|_| NativeDatagramPlanRefusal::LengthOverflow)?;
        let encoded_bytes = fragment_count
            .checked_mul(envelope_bytes)
            .and_then(|headers| headers.checked_add(payload_bytes))
            .ok_or(NativeDatagramPlanRefusal::LengthOverflow)?;
        let timed_charge = quinn::timed_datagram_batch_charge(encoded_bytes, fragment_count);
        Ok(Self {
            quarter_stream_id_bytes,
            quarter_stream_id_len,
            payload_len,
            fragment_payload_bytes,
            fragment_count: fragment_count as u16, // Existing bound is 64.
            encoded_bytes,
            timed_charge,
        })
    }

    pub fn fragment_count(&self) -> usize {
        usize::from(self.fragment_count)
    }
    pub fn encoded_bytes(&self) -> usize {
        self.encoded_bytes
    }
    pub fn timed_charge(&self) -> quinn::DatagramBatchCharge {
        self.timed_charge
    }

    fn encode(
        &self,
        flow_id: DatagramFlowId,
        datagram_id: DatagramId,
        ttl_ms: u32,
        payload: &Bytes,
    ) -> Vec<Bytes> {
        assert_eq!(
            payload.len(),
            self.payload_len as usize,
            "encoding plan payload changed"
        );
        let mut packets = Vec::with_capacity(self.fragment_count());
        for index in 0..self.fragment_count() {
            let start = index * self.fragment_payload_bytes;
            let end = start
                .saturating_add(self.fragment_payload_bytes)
                .min(payload.len());
            let mut packet = Vec::with_capacity(
                self.quarter_stream_id_len + NATIVE_FRAGMENT_HEADER_BYTES + end - start,
            );
            packet
                .extend_from_slice(&self.quarter_stream_id_bytes[8 - self.quarter_stream_id_len..]);
            packet.push(NATIVE_DATAGRAM_VERSION);
            packet.extend_from_slice(&flow_id.0.to_be_bytes());
            packet.extend_from_slice(&datagram_id.0.to_be_bytes());
            packet.extend_from_slice(&ttl_ms.to_be_bytes());
            packet.extend_from_slice(&(index as u16).to_be_bytes());
            packet.extend_from_slice(&self.fragment_count.to_be_bytes());
            packet.extend_from_slice(&self.payload_len.to_be_bytes());
            packet.extend_from_slice(&payload[start..end]);
            packets.push(Bytes::from(packet));
        }
        packets
    }
}

/// Optional exact native refusal observation; existing request outcomes stay unchanged.
#[derive(Debug, Clone)]
pub struct ObservedNativeDatagramAdmission {
    pub admission: NativeDatagramAdmission,
    pub capacity: Option<quinn::DatagramCapacityCursor>,
    /// Actual sizing identity/geometry; never substitute a later refusal cursor
    /// for this baseline when an encoded layout crosses a capability change.
    pub geometry: Option<NativeDatagramEncodingGeometry>,
    /// Exact native preflight charge, present only for Blocked/QueueTooSmall.
    /// Overflow remains explicit. This is negative evidence, not a permit.
    pub charge: Option<quinn::DatagramBatchCharge>,
}

impl ObservedNativeDatagramAdmission {
    pub(super) fn plain(admission: NativeDatagramAdmission) -> Self {
        Self {
            admission,
            capacity: None,
            geometry: None,
            charge: None,
        }
    }
}

impl NativeDatagramSender {
    pub(super) fn send_frame(
        &self,
        frame: &Frame,
        limits: CodecLimits,
    ) -> Result<(), QuicCarrierError> {
        let Frame::DatagramData {
            flow_id,
            datagram_id,
            ttl_ms,
            ..
        } = frame
        else {
            return Err(QuicCarrierError::InvalidNativeDatagram(
                "only DATAGRAM_DATA may use an HTTP Datagram",
            ));
        };
        if *ttl_ms == 0 {
            return Err(QuicCarrierError::InvalidNativeDatagram(
                "expired datagram cannot be transmitted",
            ));
        }
        let Frame::DatagramData { payload, .. } = frame else {
            unreachable!("DATAGRAM_DATA checked above");
        };
        if payload.len() > limits.max_payload_bytes {
            return Err(QuicCarrierError::NativeDatagramTooLarge);
        }
        let quarter_stream_id = self.request_stream_id.checked_div(4).ok_or(
            QuicCarrierError::InvalidNativeDatagram("invalid HTTP/3 request stream ID"),
        )?;
        if !self.request_stream_id.is_multiple_of(4) {
            return Err(QuicCarrierError::InvalidNativeDatagram(
                "HTTP Datagram must reference a client request stream",
            ));
        }
        let mut quarter_stream_id_bytes = Vec::with_capacity(8);
        encode_varint(quarter_stream_id, &mut quarter_stream_id_bytes)?;
        let maximum = self
            .connection
            .max_datagram_size()
            .ok_or(QuicCarrierError::NativeDatagramUnavailable)?;
        let fragment_payload_bytes = maximum
            .checked_sub(quarter_stream_id_bytes.len() + NATIVE_FRAGMENT_HEADER_BYTES)
            .filter(|value| *value > 0)
            .ok_or(QuicCarrierError::NativeDatagramTooLarge)?;
        let fragment_count = payload.len().max(1).div_ceil(fragment_payload_bytes);
        if fragment_count > MAX_NATIVE_FRAGMENTS {
            return Err(QuicCarrierError::NativeDatagramTooLarge);
        }
        let fragment_count_u16 =
            u16::try_from(fragment_count).map_err(|_| QuicCarrierError::NativeDatagramTooLarge)?;
        let total_len =
            u32::try_from(payload.len()).map_err(|_| QuicCarrierError::NativeDatagramTooLarge)?;

        for index in 0..fragment_count {
            let start = index.saturating_mul(fragment_payload_bytes);
            let end = start
                .saturating_add(fragment_payload_bytes)
                .min(payload.len());
            let mut packet = Vec::with_capacity(
                quarter_stream_id_bytes.len() + NATIVE_FRAGMENT_HEADER_BYTES + end - start,
            );
            packet.extend_from_slice(&quarter_stream_id_bytes);
            packet.push(NATIVE_DATAGRAM_VERSION);
            packet.extend_from_slice(&flow_id.0.to_be_bytes());
            packet.extend_from_slice(&datagram_id.0.to_be_bytes());
            packet.extend_from_slice(&ttl_ms.to_be_bytes());
            packet.extend_from_slice(&(index as u16).to_be_bytes());
            packet.extend_from_slice(&fragment_count_u16.to_be_bytes());
            packet.extend_from_slice(&total_len.to_be_bytes());
            packet.extend_from_slice(&payload[start..end]);
            self.connection
                .send_datagram(Bytes::from(packet))
                .map_err(QuicCarrierError::from)?;
        }
        Ok(())
    }

    pub(super) fn try_send_frame(
        &self,
        frame: &Frame,
        limits: CodecLimits,
        expires_at: tokio::time::Instant,
    ) -> Result<NativeDatagramAdmission, QuicCarrierError> {
        self.try_send_frame_inner(frame, limits, expires_at, false)
            .map(|result| result.admission)
    }

    pub(super) fn try_send_frame_observed(
        &self,
        frame: &Frame,
        limits: CodecLimits,
        expires_at: tokio::time::Instant,
    ) -> Result<ObservedNativeDatagramAdmission, QuicCarrierError> {
        self.try_send_frame_inner(frame, limits, expires_at, true)
    }

    pub(super) fn encoding_geometry(
        &self,
        limits: CodecLimits,
    ) -> Result<NativeDatagramEncodingGeometry, QuicCarrierError> {
        let quarter_stream_id = self.checked_quarter_stream_id()?;
        Ok(NativeDatagramEncodingGeometry {
            quarter_stream_id,
            max_payload_bytes: limits.max_payload_bytes,
            sizing_capacity: self.connection.datagram_capacity_cursor(),
        })
    }

    fn checked_quarter_stream_id(&self) -> Result<u64, QuicCarrierError> {
        if !self.request_stream_id.is_multiple_of(4) {
            return Err(QuicCarrierError::InvalidNativeDatagram(
                "HTTP Datagram must reference a client request stream",
            ));
        }
        let quarter_stream_id = self.request_stream_id / 4;
        // Division bounds every u64 input to the native varint's 62-bit range.
        Ok(quarter_stream_id)
    }

    fn try_send_frame_inner(
        &self,
        frame: &Frame,
        limits: CodecLimits,
        expires_at: tokio::time::Instant,
        observed: bool,
    ) -> Result<ObservedNativeDatagramAdmission, QuicCarrierError> {
        let Frame::DatagramData {
            flow_id,
            datagram_id,
            ttl_ms,
            payload,
        } = frame
        else {
            return Err(QuicCarrierError::InvalidNativeDatagram(
                "only DATAGRAM_DATA may use an HTTP Datagram",
            ));
        };
        if *ttl_ms == 0 {
            return Err(QuicCarrierError::InvalidNativeDatagram(
                "expired datagram cannot be transmitted",
            ));
        }
        if payload.len() > limits.max_payload_bytes {
            return Ok(ObservedNativeDatagramAdmission::plain(
                NativeDatagramAdmission::TooLarge,
            ));
        }
        let quarter_stream_id = self.checked_quarter_stream_id()?;
        // Unobserved callers do not activate native cursor accounting. The
        // same immutable plan drives both observed and ordinary encoding.
        let geometry = observed.then(|| NativeDatagramEncodingGeometry {
            quarter_stream_id,
            max_payload_bytes: limits.max_payload_bytes,
            sizing_capacity: self.connection.datagram_capacity_cursor(),
        });
        let maximum = match geometry.as_ref() {
            Some(geometry) => geometry.sizing_capacity.max_datagram_size(),
            None => self.connection.max_datagram_size(),
        }
        .ok_or(QuicCarrierError::NativeDatagramUnavailable)?;
        let plan = match NativeDatagramEncodingPlan::new(
            quarter_stream_id,
            limits.max_payload_bytes,
            payload.len(),
            maximum,
        ) {
            Ok(plan) => plan,
            Err(
                NativeDatagramPlanRefusal::FragmentPayload
                | NativeDatagramPlanRefusal::FragmentCount,
            ) => {
                return Ok(ObservedNativeDatagramAdmission {
                    admission: NativeDatagramAdmission::TooLarge,
                    capacity: geometry
                        .as_ref()
                        .map(|geometry| geometry.sizing_capacity.clone()),
                    geometry,
                    charge: None,
                });
            }
            Err(_) => return Err(QuicCarrierError::NativeDatagramTooLarge),
        };
        let packets = plan.encode(*flow_id, *datagram_id, *ttl_ms, payload);
        if expires_at <= tokio::time::Instant::now() {
            return Ok(ObservedNativeDatagramAdmission::plain(
                NativeDatagramAdmission::Expired,
            ));
        }
        use quinn::SendDatagramBatchError as BatchError;
        let result = if observed {
            self.connection
                .try_send_datagram_batch_until_observed(packets, expires_at.into_std())
                .map_err(|error| (error.error, Some(error.capacity), error.charge))
        } else {
            self.connection
                .try_send_datagram_batch_until(packets, expires_at.into_std())
                .map_err(|error| (error, None, None))
        };
        match result {
            Ok(()) => Ok(ObservedNativeDatagramAdmission::plain(
                NativeDatagramAdmission::Admitted,
            )),
            Err((BatchError::Expired, _, _)) => Ok(ObservedNativeDatagramAdmission::plain(
                NativeDatagramAdmission::Expired,
            )),
            Err((BatchError::Blocked, capacity, charge)) => Ok(ObservedNativeDatagramAdmission {
                admission: NativeDatagramAdmission::Blocked,
                capacity,
                geometry,
                charge,
            }),
            Err((BatchError::BufferTooSmall, capacity, charge)) => {
                Ok(ObservedNativeDatagramAdmission {
                    admission: NativeDatagramAdmission::QueueTooSmall,
                    capacity,
                    geometry,
                    charge,
                })
            }
            Err((BatchError::TooLarge, capacity, _)) => Ok(ObservedNativeDatagramAdmission {
                admission: NativeDatagramAdmission::TooLarge,
                capacity,
                geometry,
                charge: None,
            }),
            Err((BatchError::Disabled, _, _)) => Err(quinn::SendDatagramError::Disabled.into()),
            Err((BatchError::UnsupportedByPeer, _, _)) => {
                Err(quinn::SendDatagramError::UnsupportedByPeer.into())
            }
            Err((BatchError::ConnectionLost(error), _, _)) => {
                Err(quinn::SendDatagramError::ConnectionLost(error).into())
            }
        }
    }
    pub(super) async fn send_ip_packet(
        &self,
        frame: &Frame,
        limits: CodecLimits,
    ) -> Result<(), QuicCarrierError> {
        let Frame::IpPacket {
            tunnel_id,
            packet_id,
            payload,
        } = frame
        else {
            return Err(QuicCarrierError::InvalidNativeDatagram(
                "only IP_PACKET may use the native IP envelope",
            ));
        };
        if payload.is_empty() || payload.len() > limits.max_payload_bytes {
            return Err(QuicCarrierError::NativeDatagramTooLarge);
        }
        let quarter_stream_id = self.request_stream_id.checked_div(4).ok_or(
            QuicCarrierError::InvalidNativeDatagram("invalid HTTP/3 request stream ID"),
        )?;
        if !self.request_stream_id.is_multiple_of(4) {
            return Err(QuicCarrierError::InvalidNativeDatagram(
                "HTTP Datagram must reference a client request stream",
            ));
        }
        let mut quarter_stream_id_bytes = Vec::with_capacity(8);
        encode_varint(quarter_stream_id, &mut quarter_stream_id_bytes)?;
        let maximum = self
            .connection
            .max_datagram_size()
            .ok_or(QuicCarrierError::NativeDatagramUnavailable)?;
        let fragment_payload_bytes = maximum
            .checked_sub(quarter_stream_id_bytes.len() + NATIVE_IP_FRAGMENT_HEADER_BYTES)
            .filter(|value| *value > 0)
            .ok_or(QuicCarrierError::NativeDatagramTooLarge)?;
        let fragment_count = payload.len().div_ceil(fragment_payload_bytes);
        if fragment_count > MAX_NATIVE_FRAGMENTS {
            return Err(QuicCarrierError::NativeDatagramTooLarge);
        }
        let fragment_count_u16 =
            u16::try_from(fragment_count).map_err(|_| QuicCarrierError::NativeDatagramTooLarge)?;
        let total_len =
            u32::try_from(payload.len()).map_err(|_| QuicCarrierError::NativeDatagramTooLarge)?;

        #[cfg(test)]
        if let Some(observation) = self.ip_observation.get() {
            observation.record(
                self.request_stream_id,
                *tunnel_id,
                *packet_id,
                Instant::now(),
                IpEventKind::Geometry {
                    count: fragment_count,
                    fragment_bytes: fragment_payload_bytes,
                    total_bytes: payload.len(),
                },
            );
        }

        for index in 0..fragment_count {
            let start = index.saturating_mul(fragment_payload_bytes);
            let end = start
                .saturating_add(fragment_payload_bytes)
                .min(payload.len());
            let mut packet = Vec::with_capacity(
                quarter_stream_id_bytes.len() + NATIVE_IP_FRAGMENT_HEADER_BYTES + end - start,
            );
            packet.extend_from_slice(&quarter_stream_id_bytes);
            packet.push(NATIVE_IP_PACKET_VERSION);
            packet.extend_from_slice(&tunnel_id.0.to_be_bytes());
            packet.extend_from_slice(&packet_id.0.to_be_bytes());
            packet.extend_from_slice(&(index as u16).to_be_bytes());
            packet.extend_from_slice(&fragment_count_u16.to_be_bytes());
            packet.extend_from_slice(&total_len.to_be_bytes());
            packet.extend_from_slice(&payload[start..end]);
            self.connection
                .send_datagram_wait(Bytes::from(packet))
                .await?;
            #[cfg(test)]
            if let Some(observation) = self.ip_observation.get() {
                observation.record(
                    self.request_stream_id,
                    *tunnel_id,
                    *packet_id,
                    Instant::now(),
                    IpEventKind::Accepted { index },
                );
            }
        }
        #[cfg(test)]
        if let Some(observation) = self.ip_observation.get() {
            observation.record(
                self.request_stream_id,
                *tunnel_id,
                *packet_id,
                Instant::now(),
                IpEventKind::SendComplete,
            );
        }
        Ok(())
    }
}

impl NativeDatagramReceiver {
    pub(super) fn enable_ip_packets(&mut self) -> Result<(), QuicCarrierError> {
        if self.ip_rx.is_some() {
            return Ok(());
        }
        let (ip_tx, ip_rx) = mpsc::unbounded_channel();
        let mut routing = self
            .state
            .routing
            .lock()
            .expect("native datagram route lock");
        let route = routing
            .active
            .get_mut(&self.request_stream_id)
            .filter(|route| route.generation == self.generation)
            .ok_or(QuicCarrierError::H3DriverClosed)?;
        route.ip_tx = Some(ip_tx);
        self.ip_rx = Some(ip_rx);
        Ok(())
    }

    pub(super) fn retire_route(&self) {
        let mut routing = self
            .state
            .routing
            .lock()
            .expect("native datagram route lock");
        if routing
            .active
            .get(&self.request_stream_id)
            .is_some_and(|route| route.generation == self.generation)
        {
            routing.active.remove(&self.request_stream_id);
            remember_retired_route(&self.state, &mut routing, self.request_stream_id);
        }
        // Publish terminal state under the same fence used by insertion, then
        // purge custody even if another generation has replaced this route.
        let mut pool = self
            .state
            .reassemblies
            .lock()
            .expect("native partial pool lock");
        self.retired.store(true, Ordering::Release);
        pool.clear_owner(&self.state, self.request_stream_id, self.generation);
    }

    pub(super) async fn recv_frame(
        &mut self,
        limits: CodecLimits,
    ) -> Result<NativeReceivedFrame, QuicCarrierError> {
        loop {
            if self.retired.load(Ordering::Acquire) {
                return Err(QuicCarrierError::H3DriverClosed);
            }
            let deadline = self.expire_reassemblies();
            let packet = if let Some(ip_rx) = self.ip_rx.as_mut() {
                if let Some(deadline) = deadline {
                    tokio::select! {
                        packet = self.rx.recv() => packet,
                        packet = ip_rx.recv() => packet,
                        () = tokio::time::sleep_until(tokio::time::Instant::from_std(deadline)) => {
                            continue;
                        }
                    }
                } else {
                    tokio::select! {
                        packet = self.rx.recv() => packet,
                        packet = ip_rx.recv() => packet,
                    }
                }
            } else if let Some(deadline) = deadline {
                tokio::select! {
                    packet = self.rx.recv() => packet,
                    () = tokio::time::sleep_until(tokio::time::Instant::from_std(deadline)) => {
                        continue;
                    }
                }
            } else {
                self.rx.recv().await
            }
            .ok_or(QuicCarrierError::H3DriverClosed)?;
            match packet.bytes.first().copied() {
                Some(NATIVE_DATAGRAM_VERSION) => match decode_fragment(packet, limits) {
                    Ok(fragment) => {
                        if let Some((frame, deadline)) = self.insert_fragment(fragment) {
                            return Ok(NativeReceivedFrame {
                                frame,
                                association_deadline: Some(deadline),
                            });
                        }
                    }
                    Err(()) => {
                        self.state.dropped_packets.fetch_add(1, Ordering::Relaxed);
                    }
                },
                Some(NATIVE_IP_PACKET_VERSION) => match decode_ip_fragment(packet, limits) {
                    Ok(fragment) => {
                        if let Some((frame, association_deadline)) =
                            self.insert_ip_fragment(fragment)
                        {
                            return Ok(NativeReceivedFrame {
                                frame,
                                association_deadline: Some(association_deadline),
                            });
                        }
                    }
                    Err(()) => {
                        self.state.dropped_packets.fetch_add(1, Ordering::Relaxed);
                    }
                },
                _ => {
                    self.state.dropped_packets.fetch_add(1, Ordering::Relaxed);
                }
            }
        }
    }

    fn insert_fragment(&mut self, fragment: Fragment) -> Option<(Frame, Instant)> {
        let now = Instant::now();
        let fragment_deadline =
            fragment.received_at + Duration::from_millis(u64::from(fragment.ttl_ms));
        if fragment_deadline <= now {
            self.state.dropped_packets.fetch_add(1, Ordering::Relaxed);
            return None;
        }
        let key = (
            self.request_stream_id,
            self.generation,
            fragment.flow_id,
            fragment.datagram_id,
        );
        if fragment.count == 1 && self.state.active_partials.load(Ordering::Acquire) == 0 {
            if self.retired.load(Ordering::Acquire) {
                return None;
            }
            let remaining_ttl_ms = fragment_deadline
                .saturating_duration_since(Instant::now())
                .as_millis()
                .min(u128::from(u32::MAX)) as u32;
            if remaining_ttl_ms == 0 {
                return None;
            }
            return Some((
                Frame::DatagramData {
                    flow_id: fragment.flow_id,
                    datagram_id: fragment.datagram_id,
                    ttl_ms: remaining_ttl_ms,
                    payload: fragment.packet.bytes.slice(fragment.payload_offset..),
                },
                fragment_deadline,
            ));
        }
        let mut pool = self
            .state
            .reassemblies
            .lock()
            .expect("native partial pool lock");
        if self.retired.load(Ordering::Acquire) {
            return None;
        }
        if !pool.udp.contains_key(&key) {
            if fragment.count == 1 {
                drop(pool);
                let remaining_ttl_ms = fragment_deadline
                    .saturating_duration_since(Instant::now())
                    .as_millis()
                    .min(u128::from(u32::MAX)) as u32;
                if remaining_ttl_ms == 0 {
                    return None;
                }
                return Some((
                    Frame::DatagramData {
                        flow_id: fragment.flow_id,
                        datagram_id: fragment.datagram_id,
                        ttl_ms: remaining_ttl_ms,
                        payload: fragment.packet.bytes.slice(fragment.payload_offset..),
                    },
                    fragment_deadline,
                ));
            }
            if !pool.make_room(&self.state) {
                self.state.dropped_packets.fetch_add(1, Ordering::Relaxed);
                return None;
            }
            pool.insert_udp(
                &self.state,
                key,
                Reassembly {
                    admitted_at: fragment.received_at,
                    deadline: fragment_deadline,
                    ttl_ms: fragment.ttl_ms,
                    total_len: fragment.total_len,
                    received_len: 0,
                    parts: (0..fragment.count).map(|_| None).collect(),
                },
            );
        }
        let entry = pool.udp.get(&key).expect("native reassembly inserted");
        if entry.ttl_ms != fragment.ttl_ms
            || entry.total_len != fragment.total_len
            || entry.parts.len() != fragment.count
        {
            pool.remove_udp(&self.state, key);
            self.state.dropped_packets.fetch_add(1, Ordering::Relaxed);
            return None;
        }
        pool.shorten_deadline(AssemblyKey::Udp(key), fragment_deadline);
        let entry = pool.udp.get_mut(&key).expect("native reassembly inserted");
        let Some(slot) = entry.parts.get_mut(fragment.index) else {
            pool.remove_udp(&self.state, key);
            self.state.dropped_packets.fetch_add(1, Ordering::Relaxed);
            return None;
        };
        if slot.is_none() {
            let payload_len = fragment
                .packet
                .bytes
                .len()
                .saturating_sub(fragment.payload_offset);
            entry.received_len = entry.received_len.saturating_add(payload_len);
            *slot = Some(fragment.packet);
        }
        if entry.received_len != entry.total_len || entry.parts.iter().any(Option::is_none) {
            return None;
        }
        let complete = pool
            .remove_udp(&self.state, key)
            .expect("completed native reassembly exists");
        drop(pool);
        let remaining_ttl_ms = complete
            .deadline
            .saturating_duration_since(Instant::now())
            .as_millis()
            .min(u128::from(u32::MAX)) as u32;
        if remaining_ttl_ms == 0 {
            return None;
        }
        let mut payload = Vec::with_capacity(complete.total_len);
        for part in complete.parts {
            let part = part.expect("native reassembly completeness checked");
            payload.extend_from_slice(&part.bytes[NATIVE_FRAGMENT_HEADER_BYTES..]);
        }
        if payload.len() != complete.total_len {
            self.state.dropped_packets.fetch_add(1, Ordering::Relaxed);
            return None;
        }
        Some((
            Frame::DatagramData {
                flow_id: key.2,
                datagram_id: key.3,
                ttl_ms: remaining_ttl_ms,
                payload: Bytes::from(payload),
            },
            complete.deadline,
        ))
    }

    fn insert_ip_fragment(&mut self, fragment: IpFragment) -> Option<(Frame, Instant)> {
        let now = Instant::now();
        #[cfg(test)]
        let observation = self.state.ip_observation.get().cloned();
        #[cfg(test)]
        let record = |at, kind| {
            if let Some(observation) = observation.as_ref() {
                observation.record(
                    self.request_stream_id,
                    fragment.tunnel_id,
                    fragment.packet_id,
                    at,
                    kind,
                );
            }
        };
        #[cfg(test)]
        if let Some(observation) = observation.as_ref() {
            record(
                now,
                IpEventKind::InsertCheck {
                    index: fragment.index,
                    deadline: observation.elapsed(fragment.deadline),
                },
            );
        }
        if fragment.deadline <= now {
            #[cfg(test)]
            record(
                now,
                IpEventKind::Rejected {
                    index: fragment.index,
                    reason: IpRejectReason::Expired,
                },
            );
            self.state.dropped_packets.fetch_add(1, Ordering::Relaxed);
            return None;
        }
        let key = (
            self.request_stream_id,
            self.generation,
            fragment.tunnel_id,
            fragment.packet_id,
        );
        if fragment.count == 1 && self.state.active_partials.load(Ordering::Acquire) == 0 {
            if self.retired.load(Ordering::Acquire) {
                return None;
            }
            #[cfg(test)]
            record(
                Instant::now(),
                IpEventKind::Inserted {
                    index: fragment.index,
                    parts: 1,
                    bytes: fragment.total_len,
                },
            );
            if fragment.deadline <= Instant::now() {
                #[cfg(test)]
                if let Some(observation) = observation.as_ref() {
                    record(
                        Instant::now(),
                        IpEventKind::AssemblyExpired {
                            parts: 1,
                            bytes: fragment.total_len,
                            deadline: observation.elapsed(fragment.deadline),
                        },
                    );
                }
                return None;
            }
            let payload = fragment.packet.bytes.slice(fragment.payload_offset..);
            #[cfg(test)]
            record(
                Instant::now(),
                IpEventKind::Complete {
                    bytes: payload.len(),
                },
            );
            return Some((
                Frame::IpPacket {
                    tunnel_id: fragment.tunnel_id,
                    packet_id: fragment.packet_id,
                    payload,
                },
                fragment.deadline,
            ));
        }
        let mut pool = self
            .state
            .reassemblies
            .lock()
            .expect("native partial pool lock");
        if self.retired.load(Ordering::Acquire) {
            return None;
        }
        if !pool.ip.contains_key(&key) {
            if fragment.count == 1 {
                drop(pool);
                #[cfg(test)]
                record(
                    Instant::now(),
                    IpEventKind::Inserted {
                        index: fragment.index,
                        parts: 1,
                        bytes: fragment.total_len,
                    },
                );
                if fragment.deadline <= Instant::now() {
                    #[cfg(test)]
                    if let Some(observation) = observation.as_ref() {
                        record(
                            Instant::now(),
                            IpEventKind::AssemblyExpired {
                                parts: 1,
                                bytes: fragment.total_len,
                                deadline: observation.elapsed(fragment.deadline),
                            },
                        );
                    }
                    return None;
                }
                let payload = fragment.packet.bytes.slice(fragment.payload_offset..);
                #[cfg(test)]
                record(
                    Instant::now(),
                    IpEventKind::Complete {
                        bytes: payload.len(),
                    },
                );
                return Some((
                    Frame::IpPacket {
                        tunnel_id: fragment.tunnel_id,
                        packet_id: fragment.packet_id,
                        payload,
                    },
                    fragment.deadline,
                ));
            }
            if !pool.make_room(&self.state) {
                #[cfg(test)]
                record(
                    Instant::now(),
                    IpEventKind::Rejected {
                        index: fragment.index,
                        reason: IpRejectReason::NoCapacity,
                    },
                );
                self.state.dropped_packets.fetch_add(1, Ordering::Relaxed);
                return None;
            }
            pool.insert_ip(
                &self.state,
                key,
                IpReassembly {
                    admitted_at: fragment.packet.received_at,
                    deadline: fragment.deadline,
                    total_len: fragment.total_len,
                    received_len: 0,
                    parts: (0..fragment.count).map(|_| None).collect(),
                },
            );
        }
        let entry = pool.ip.get(&key).expect("native IP reassembly inserted");
        if entry.total_len != fragment.total_len || entry.parts.len() != fragment.count {
            #[cfg(test)]
            record(
                Instant::now(),
                IpEventKind::Rejected {
                    index: fragment.index,
                    reason: IpRejectReason::ShapeMismatch,
                },
            );
            pool.remove_ip(&self.state, key);
            self.state.dropped_packets.fetch_add(1, Ordering::Relaxed);
            return None;
        }
        pool.shorten_deadline(AssemblyKey::Ip(key), fragment.deadline);
        let entry = pool
            .ip
            .get_mut(&key)
            .expect("native IP reassembly inserted");
        let Some(slot) = entry.parts.get_mut(fragment.index) else {
            #[cfg(test)]
            record(
                Instant::now(),
                IpEventKind::Rejected {
                    index: fragment.index,
                    reason: IpRejectReason::InvalidIndex,
                },
            );
            pool.remove_ip(&self.state, key);
            self.state.dropped_packets.fetch_add(1, Ordering::Relaxed);
            return None;
        };
        if slot.is_none() {
            let payload_len = fragment
                .packet
                .bytes
                .len()
                .saturating_sub(fragment.payload_offset);
            entry.received_len = entry.received_len.saturating_add(payload_len);
            *slot = Some(fragment.packet);
        }
        #[cfg(test)]
        record(
            Instant::now(),
            IpEventKind::Inserted {
                index: fragment.index,
                parts: ip_part_mask(&entry.parts),
                bytes: entry.received_len,
            },
        );
        if entry.received_len != entry.total_len || entry.parts.iter().any(Option::is_none) {
            return None;
        }
        let complete = pool
            .remove_ip(&self.state, key)
            .expect("completed native IP reassembly exists");
        drop(pool);
        if complete.deadline <= Instant::now() {
            #[cfg(test)]
            if let Some(observation) = observation.as_ref() {
                record(
                    Instant::now(),
                    IpEventKind::AssemblyExpired {
                        parts: ip_part_mask(&complete.parts),
                        bytes: complete.received_len,
                        deadline: observation.elapsed(complete.deadline),
                    },
                );
            }
            return None;
        }
        let mut payload = Vec::with_capacity(complete.total_len);
        for part in complete.parts {
            let part = part.expect("native IP reassembly completeness checked");
            payload.extend_from_slice(&part.bytes[NATIVE_IP_FRAGMENT_HEADER_BYTES..]);
        }
        if payload.len() != complete.total_len {
            #[cfg(test)]
            record(
                Instant::now(),
                IpEventKind::Rejected {
                    index: fragment.index,
                    reason: IpRejectReason::BadLength,
                },
            );
            self.state.dropped_packets.fetch_add(1, Ordering::Relaxed);
            return None;
        }
        #[cfg(test)]
        record(
            Instant::now(),
            IpEventKind::Complete {
                bytes: payload.len(),
            },
        );
        Some((
            Frame::IpPacket {
                tunnel_id: key.2,
                packet_id: key.3,
                payload: Bytes::from(payload),
            },
            complete.deadline,
        ))
    }

    fn expire_reassemblies(&mut self) -> Option<Instant> {
        if self.state.active_partials.load(Ordering::Acquire) == 0 {
            return None;
        }
        let now = Instant::now();
        let mut pool = self
            .state
            .reassemblies
            .lock()
            .expect("native partial pool lock");
        while let Some((key, entry)) =
            pool.remove_expired(&self.state, (self.request_stream_id, self.generation), now)
        {
            #[cfg(test)]
            if let (AssemblyKey::Ip(key), PartialAssembly::Ip(entry)) = (key, &entry)
                && let Some(observation) = self.state.ip_observation.get()
            {
                observation.record(
                    key.0,
                    key.2,
                    key.3,
                    now,
                    IpEventKind::AssemblyExpired {
                        parts: ip_part_mask(&entry.parts),
                        bytes: entry.received_len,
                        deadline: observation.elapsed(entry.deadline),
                    },
                );
            }
            let _ = key;
            drop(entry);
        }
        pool.next_expiry((self.request_stream_id, self.generation))
    }

    #[cfg(test)]
    fn next_reassembly_expiry(&self) -> Option<Instant> {
        self.state
            .reassemblies
            .lock()
            .expect("native partial pool lock")
            .next_expiry((self.request_stream_id, self.generation))
    }
}

impl Drop for NativeDatagramReceiver {
    fn drop(&mut self) {
        self.retire_route();
    }
}

async fn run_datagram_router(connection: Connection, state: Arc<HubState>) {
    loop {
        let next_expiry = next_pending_route_expiry(&state);
        let packet = if let Some(deadline) = next_expiry {
            tokio::select! {
                packet = connection.read_datagram() => packet,
                () = tokio::time::sleep_until(tokio::time::Instant::from_std(deadline)) => {
                    expire_pending_routes(&state, Instant::now());
                    continue;
                }
            }
        } else {
            connection.read_datagram().await
        };
        let Ok(packet) = packet else {
            return;
        };
        if route_datagram(&connection, &state, packet).is_err() {
            connection.close(
                quinn::VarInt::from_u32(h3::error::Code::H3_DATAGRAM_ERROR.value() as u32),
                b"",
            );
            return;
        }
    }
}

fn route_datagram(
    connection: &Connection,
    state: &HubState,
    packet: Bytes,
) -> Result<(), QuarterStreamIdError> {
    let (request_stream_id, header_len) = decode_quarter_stream_id(&packet).inspect_err(|_| {
        state.dropped_packets.fetch_add(1, Ordering::Relaxed);
    })?;
    route_native_payload(
        state,
        request_stream_id,
        packet.slice(header_len..),
        Instant::now(),
        || pending_route_wait(connection),
    );
    Ok(())
}

fn route_native_payload(
    state: &HubState,
    request_stream_id: u64,
    payload: Bytes,
    now: Instant,
    route_wait: impl FnOnce() -> Duration,
) {
    // Before pressure can discard unrelated work, apply the same envelope
    // rules as the receiver, including the actual configured payload bound.
    let Ok(header) = decode_native_header(&payload, state.max_payload_bytes) else {
        state.dropped_packets.fetch_add(1, Ordering::Relaxed);
        return;
    };
    if header
        .count
        .checked_mul(header.payload_offset)
        .and_then(|overhead| overhead.checked_add(header.total_len))
        .is_none_or(|complete_bytes| complete_bytes > state.max_buffered_bytes)
    {
        state.dropped_packets.fetch_add(1, Ordering::Relaxed);
        return;
    }
    let mut route_wait = Some(route_wait);
    let ip_deadline = (header.kind == NATIVE_IP_PACKET_VERSION)
        .then(|| now + route_wait.take().expect("one native route wait")());
    let mut routing = state.routing.lock().expect("native datagram route lock");
    if let Some(route) = routing.active.get(&request_stream_id) {
        // Keep exact route generation/retirement stable through publication.
        // A bounded destination slot is reserved before any partial eviction.
        if header.kind == NATIVE_IP_PACKET_VERSION
            && let Some(ip_tx) = route.ip_tx.as_ref()
        {
            if !ip_tx.is_closed()
                && let Some(packet) = admit_native_payload(
                    state,
                    request_stream_id,
                    Some(route.generation),
                    payload,
                    header,
                    now,
                    ip_deadline,
                )
                && ip_tx.send(packet).is_ok()
            {
                return;
            }
        } else if let Ok(permit) = route.tx.try_reserve()
            && let Some(packet) = admit_native_payload(
                state,
                request_stream_id,
                Some(route.generation),
                payload,
                header,
                now,
                ip_deadline,
            )
        {
            permit.send(packet);
            return;
        }
        state.dropped_packets.fetch_add(1, Ordering::Relaxed);
        return;
    }
    if routing.retired.contains(&request_stream_id)
        || (!routing.pending.contains_key(&request_stream_id)
            && routing.active.len().saturating_add(routing.pending.len()) >= state.max_routes)
        || routing
            .pending
            .get(&request_stream_id)
            .is_some_and(|queue| queue.len() >= state.max_pending_packets_per_route)
    {
        state.dropped_packets.fetch_add(1, Ordering::Relaxed);
        return;
    }
    // RFC 9297 permits bounded retention while a request stream is created.
    // Keep the existing route/byte/queue/deadline policy for unknown IDs.
    let deadline = ip_deadline.unwrap_or_else(|| {
        pending_packet_deadline(
            &payload,
            now,
            route_wait.take().expect("one native route wait")(),
        )
    });
    let Some(packet) = admit_native_payload(
        state,
        request_stream_id,
        None,
        payload,
        header,
        now,
        ip_deadline,
    ) else {
        state.dropped_packets.fetch_add(1, Ordering::Relaxed);
        return;
    };
    routing
        .pending
        .entry(request_stream_id)
        .or_default()
        .push_back(PendingPacket { deadline, packet });
}

fn admit_native_payload(
    state: &HubState,
    request_stream_id: u64,
    generation: Option<u64>,
    payload: Bytes,
    header: NativeFragmentHeader,
    now: Instant,
    ip_deadline: Option<Instant>,
) -> Option<BudgetedPacket> {
    if !reserve_buffered_bytes(state, payload.len()) {
        // The only nested order is routing -> partial pool. Receiver insertion
        // and expiry take only the pool. Retirement/replacement use this same
        // order. No native calls, awaits or payload assembly under the pool.
        let mut pool = state.reassemblies.lock().expect("native partial pool lock");
        if let Some(generation) = generation {
            // A conflicting single-fragment shape must not turn into a new
            // complete message merely because byte pressure erased its key.
            if header.kind == NATIVE_DATAGRAM_VERSION {
                let key = (
                    request_stream_id,
                    generation,
                    DatagramFlowId(header.owner_id),
                    DatagramId(header.message_id),
                );
                if pool.udp.get(&key).is_some_and(|entry| {
                    entry.ttl_ms != header.ttl_ms
                        || entry.total_len != header.total_len
                        || entry.parts.len() != header.count
                }) {
                    pool.remove_udp(state, key);
                    return None;
                }
            } else {
                let key = (
                    request_stream_id,
                    generation,
                    IpTunnelId(header.owner_id),
                    IpPacketId(header.message_id),
                );
                if pool.ip.get(&key).is_some_and(|entry| {
                    entry.total_len != header.total_len || entry.parts.len() != header.count
                }) {
                    pool.remove_ip(state, key);
                    return None;
                }
            }
        }
        while !reserve_buffered_bytes(state, payload.len()) {
            if !pool.evict_oldest(state) {
                return None;
            }
        }
    }
    #[cfg(test)]
    observe_native_ip_ingress(state, request_stream_id, &payload, now, ip_deadline);
    Some(BudgetedPacket {
        bytes: payload,
        buffered_bytes: state.buffered_bytes.clone(),
        received_at: now,
        ip_deadline,
    })
}

#[cfg(test)]
fn observe_native_ip_ingress(
    state: &HubState,
    request_stream_id: u64,
    payload: &Bytes,
    received_at: Instant,
    deadline: Option<Instant>,
) {
    let Some(observation) = state.ip_observation.get() else {
        return;
    };
    let Some(deadline) = deadline else {
        return;
    };
    if payload.len() < NATIVE_IP_FRAGMENT_HEADER_BYTES || payload[0] != NATIVE_IP_PACKET_VERSION {
        return;
    }
    let mut cursor = payload.slice(1..);
    let tunnel_id = IpTunnelId(cursor.get_u64());
    let packet_id = IpPacketId(cursor.get_u64());
    let index = usize::from(cursor.get_u16());
    let count = usize::from(cursor.get_u16());
    let total_bytes = cursor.get_u32() as usize;
    // This is admission into the adapter's shared byte budget, before route
    // delivery. Native frame parsing and prior budget drops remain separately
    // visible in the connection/routing counters; this is not wire receipt.
    observation.record(
        request_stream_id,
        tunnel_id,
        packet_id,
        received_at,
        IpEventKind::Ingress {
            index,
            count,
            total_bytes,
            deadline: observation.elapsed(deadline),
        },
    );
}

#[cfg(test)]
fn ip_part_mask(parts: &[Option<BudgetedPacket>]) -> u64 {
    parts.iter().enumerate().fold(0, |mask, (index, part)| {
        if part.is_some() {
            mask | (1_u64 << index)
        } else {
            mask
        }
    })
}

fn route_active_packet(
    tx: &mpsc::Sender<BudgetedPacket>,
    ip_tx: Option<&mpsc::UnboundedSender<BudgetedPacket>>,
    packet: BudgetedPacket,
) -> Result<(), ()> {
    if packet.bytes.first().copied() == Some(NATIVE_IP_PACKET_VERSION)
        && let Some(ip_tx) = ip_tx
    {
        ip_tx.send(packet).map_err(|_| ())
    } else {
        tx.try_send(packet).map_err(|_| ())
    }
}

fn remember_retired_route(state: &HubState, routing: &mut RoutingTable, request_stream_id: u64) {
    if !routing.retired.insert(request_stream_id) {
        return;
    }
    routing.retired_order.push_back(request_stream_id);
    while routing.retired_order.len() > state.max_routes {
        let retired = routing
            .retired_order
            .pop_front()
            .expect("retired native route length checked");
        routing.retired.remove(&retired);
    }
}

fn pending_route_wait(connection: &Connection) -> Duration {
    connection
        .rtt()
        .saturating_mul(2)
        .clamp(Duration::from_millis(25), Duration::from_millis(250))
}

fn pending_packet_deadline(payload: &Bytes, now: Instant, route_wait: Duration) -> Instant {
    const TTL_OFFSET: usize = 1 + 8 + 8;
    if payload.first().copied() != Some(NATIVE_DATAGRAM_VERSION) {
        return now + route_wait;
    }
    let ttl = payload
        .get(TTL_OFFSET..TTL_OFFSET + 4)
        .and_then(|encoded| <[u8; 4]>::try_from(encoded).ok())
        .map(u32::from_be_bytes)
        .filter(|ttl_ms| *ttl_ms > 0)
        .map(|ttl_ms| Duration::from_millis(u64::from(ttl_ms)));
    now + ttl.map_or(route_wait, |ttl| ttl.min(route_wait))
}

fn next_pending_route_expiry(state: &HubState) -> Option<Instant> {
    let routing = state.routing.lock().expect("native datagram route lock");
    routing
        .pending
        .values()
        .filter_map(|packets| packets.front().map(|packet| packet.deadline))
        .min()
}

fn expire_pending_routes(state: &HubState, now: Instant) {
    let mut routing = state.routing.lock().expect("native datagram route lock");
    routing.pending.retain(|_, packets| {
        while packets
            .front()
            .is_some_and(|pending| pending.deadline <= now)
        {
            let _ = packets.pop_front();
            state.dropped_packets.fetch_add(1, Ordering::Relaxed);
        }
        !packets.is_empty()
    });
}

fn reserve_buffered_bytes(state: &HubState, bytes: usize) -> bool {
    state
        .buffered_bytes
        .fetch_update(Ordering::AcqRel, Ordering::Acquire, |current| {
            current
                .checked_add(bytes)
                .filter(|next| *next <= state.max_buffered_bytes)
        })
        .is_ok()
}

#[derive(Clone, Copy)]
struct NativeFragmentHeader {
    kind: u8,
    owner_id: u64,
    message_id: u64,
    ttl_ms: u32,
    index: usize,
    count: usize,
    total_len: usize,
    payload_offset: usize,
}

fn decode_native_header(
    bytes: &Bytes,
    max_payload_bytes: usize,
) -> Result<NativeFragmentHeader, ()> {
    let kind = *bytes.first().ok_or(())?;
    let payload_offset = match kind {
        NATIVE_DATAGRAM_VERSION => NATIVE_FRAGMENT_HEADER_BYTES,
        NATIVE_IP_PACKET_VERSION => NATIVE_IP_FRAGMENT_HEADER_BYTES,
        _ => return Err(()),
    };
    if bytes.len() < payload_offset {
        return Err(());
    }
    let mut cursor = bytes.slice(1..);
    let owner_id = cursor.get_u64();
    let message_id = cursor.get_u64();
    let ttl_ms = if kind == NATIVE_DATAGRAM_VERSION {
        cursor.get_u32()
    } else {
        0
    };
    let index = usize::from(cursor.get_u16());
    let count = usize::from(cursor.get_u16());
    let total_len = cursor.get_u32() as usize;
    if (kind == NATIVE_DATAGRAM_VERSION && ttl_ms == 0)
        || (kind == NATIVE_IP_PACKET_VERSION && total_len == 0)
        || count == 0
        || count > MAX_NATIVE_FRAGMENTS
        || index >= count
        || total_len > max_payload_bytes
        || (total_len > 0 && count > total_len)
        || (total_len == 0 && (count != 1 || index != 0))
        || cursor.remaining() > total_len
        || (count == 1 && cursor.remaining() != total_len)
    {
        return Err(());
    }
    Ok(NativeFragmentHeader {
        kind,
        owner_id,
        message_id,
        ttl_ms,
        index,
        count,
        total_len,
        payload_offset,
    })
}

fn decode_fragment(packet: BudgetedPacket, limits: CodecLimits) -> Result<Fragment, ()> {
    let header = decode_native_header(&packet.bytes, limits.max_payload_bytes)?;
    if header.kind != NATIVE_DATAGRAM_VERSION {
        return Err(());
    }
    Ok(Fragment {
        flow_id: DatagramFlowId(header.owner_id),
        datagram_id: DatagramId(header.message_id),
        ttl_ms: header.ttl_ms,
        index: header.index,
        count: header.count,
        total_len: header.total_len,
        payload_offset: header.payload_offset,
        received_at: packet.received_at,
        packet,
    })
}

fn decode_ip_fragment(packet: BudgetedPacket, limits: CodecLimits) -> Result<IpFragment, ()> {
    let deadline = packet.ip_deadline.ok_or(())?;
    let header = decode_native_header(&packet.bytes, limits.max_payload_bytes)?;
    if header.kind != NATIVE_IP_PACKET_VERSION {
        return Err(());
    }
    Ok(IpFragment {
        tunnel_id: IpTunnelId(header.owner_id),
        packet_id: IpPacketId(header.message_id),
        index: header.index,
        count: header.count,
        total_len: header.total_len,
        payload_offset: header.payload_offset,
        deadline,
        packet,
    })
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum QuarterStreamIdError {
    Truncated,
    OutOfRange,
}

fn decode_quarter_stream_id(packet: &Bytes) -> Result<(u64, usize), QuarterStreamIdError> {
    let first = *packet.first().ok_or(QuarterStreamIdError::Truncated)?;
    let len = 1usize << (first >> 6);
    if packet.len() < len {
        return Err(QuarterStreamIdError::Truncated);
    }
    let mut value = u64::from(first & 0x3f);
    for byte in &packet[1..len] {
        value = (value << 8) | u64::from(*byte);
    }
    if value > MAX_QUARTER_STREAM_ID {
        return Err(QuarterStreamIdError::OutOfRange);
    }
    Ok((value << 2, len))
}

fn encoded_varint_parts(value: u64) -> Result<([u8; 8], usize), QuicCarrierError> {
    let (len, marker) = match value {
        0..=63 => (1, 0b00),
        64..=16_383 => (2, 0b01),
        16_384..=1_073_741_823 => (4, 0b10),
        1_073_741_824..=4_611_686_018_427_387_903 => (8, 0b11),
        _ => return Err(QuicCarrierError::NativeDatagramTooLarge),
    };
    let encoded = value | ((marker as u64) << ((len * 8) - 2));
    Ok((encoded.to_be_bytes(), len))
}

fn encode_varint(value: u64, output: &mut Vec<u8>) -> Result<(), QuicCarrierError> {
    let (encoded, len) = encoded_varint_parts(value)?;
    output.extend_from_slice(&encoded[8 - len..]);
    Ok(())
}

#[cfg(test)]
#[path = "tests_native_datagram.rs"]
mod tests;

#[cfg(test)]
#[path = "tests_ip_observation_calibration.rs"]
mod ip_observation_calibration;

#[cfg(test)]
#[path = "tests_native_freshness.rs"]
mod freshness_diagnostic;

#[cfg(test)]
#[path = "tests_reassembly_pressure.rs"]
mod reassembly_pressure;
