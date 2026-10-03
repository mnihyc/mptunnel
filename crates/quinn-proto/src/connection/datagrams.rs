use std::collections::VecDeque;

use bytes::Bytes;
use thiserror::Error;
use tracing::{debug, trace};

use super::Connection;
use crate::{
    TransportError,
    connection::timer::Timer,
    frame::{Datagram, FrameStruct},
};

/// Accounted native outgoing-queue footprint of a complete datagram batch.
///
/// This is a quantity, not an admission permit or a current-capacity observation.
/// A projection does not validate fragment sizes, peer support, expiry or free space.
/// `bytes() == None` records arithmetic overflow rather than a saturated byte count.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct DatagramBatchCharge {
    bytes: Option<usize>,
}

impl DatagramBatchCharge {
    const ZERO: Self = Self { bytes: Some(0) };

    /// Exact accounted bytes, or `None` if the nonnegative sum exceeds `usize`.
    pub fn bytes(self) -> Option<usize> {
        self.bytes
    }

    /// Whether the accounted footprint exceeded the representable byte range.
    pub fn is_overflow(self) -> bool {
        self.bytes.is_none()
    }

    // The atomic preflight calls this after each fragment's size check. The
    // projection calls it once with the caller's totals. Both use the queue's
    // actual metadata charge, with no independent adapter layout assumption.
    fn add_entries(self, encoded_bytes: usize, count: usize, timed: bool) -> Self {
        Self {
            bytes: self.bytes.and_then(|used| {
                count
                    .checked_mul(OutgoingDatagrams::entry_overhead(timed))
                    .and_then(|metadata| used.checked_add(metadata))
                    .and_then(|used| used.checked_add(encoded_bytes))
            }),
        }
    }
}

/// Project the accounted native queue footprint of a timed datagram batch.
///
/// `total_encoded_bytes` is the sum of the lengths of the `Bytes` entries passed
/// to the native batch API, including any application envelope. `datagram_count`
/// includes empty entries. The native queue owns the metadata charge; callers
/// must not substitute payload bytes or QUIC wire bytes for this quantity.
///
/// This pure quantity does not establish valid geometry or permission to send.
/// Only an actual atomic refusal supplies same-attempt admission evidence.
pub fn timed_datagram_batch_charge(
    total_encoded_bytes: usize,
    datagram_count: usize,
) -> DatagramBatchCharge {
    DatagramBatchCharge::ZERO.add_entries(total_encoded_bytes, datagram_count, true)
}

/// API to control datagram traffic
pub struct Datagrams<'a> {
    pub(super) conn: &'a mut Connection,
}

impl Datagrams<'_> {
    /// Queue an unreliable, unordered datagram for immediate transmission
    ///
    /// If `drop` is true, previously queued datagrams which are still unsent may be discarded to
    /// make space for this datagram, in order of oldest to newest. If `drop` is false, and there
    /// isn't enough space due to previously queued datagrams, this function will return
    /// `SendDatagramError::Blocked`. `Event::DatagramsUnblocked` will be emitted once datagrams
    /// have been sent.
    ///
    /// Returns `Err` iff a `len`-byte datagram cannot currently be sent.
    pub fn send(&mut self, data: Bytes, drop: bool) -> Result<(), SendDatagramError> {
        if self.conn.config.datagram_receive_buffer_size.is_none() {
            return Err(SendDatagramError::Disabled);
        }
        let max = self
            .max_size()
            .ok_or(SendDatagramError::UnsupportedByPeer)?;
        let send_buffer_size = self.conn.config.datagram_send_buffer_size;
        let Some(memory_after_push) = data
            .len()
            .checked_add(OutgoingDatagrams::entry_overhead(false))
        else {
            return Err(SendDatagramError::TooLarge);
        };
        // The peer's frame-size limit applies to payload. The local send-buffer limit applies to
        // the complete queued entry, including the metadata accounted by `memory_used()`.
        if data.len() > max || memory_after_push > send_buffer_size {
            return Err(SendDatagramError::TooLarge);
        }
        if drop {
            self.conn
                .datagrams
                .make_space_for(data.len(), send_buffer_size);
        } else if !self
            .conn
            .datagrams
            .has_send_buffer_space(data.len(), send_buffer_size)
        {
            self.conn.datagrams.send_blocked = true;
            return Err(SendDatagramError::Blocked(data));
        }
        self.conn
            .datagrams
            .outgoing
            .push_back(Datagram { data }, None);
        self.conn.refresh_datagram_expiry_timer();
        Ok(())
    }

    /// Atomically queue a batch without evicting any previously queued datagrams.
    ///
    /// Every fragment and the total accounted queue footprint are validated before any
    /// fragment is appended. A returned error means this call queued none of the batch.
    /// `Blocked` is a current-capacity refusal; `BufferTooSmall` means the complete batch
    /// cannot fit even in an empty configured buffer. This method does not register a waiter.
    ///
    /// Admission does not imply transmission or delivery. Later evicting sends, path MTU
    /// changes, connection loss and network loss may still discard admitted datagrams.
    /// Callers must bound the input batch; this operation validates and appends it synchronously.
    pub fn try_send_batch(&mut self, data: Vec<Bytes>) -> Result<(), SendDatagramBatchError> {
        self.try_send_batch_inner(data, None)
            .map_err(|(error, _charge)| error)
    }

    /// Atomically admit a batch whose still-unpacketized entries expire at `expires_at`.
    ///
    /// Both instants must come from the connection runtime's monotonic clock. At or after
    /// expiry no entry is admitted. Later local expiry is neither delivery nor path failure.
    /// All entries share the deadline; packets already encoded are not retracted.
    pub fn try_send_batch_until(
        &mut self,
        data: Vec<Bytes>,
        expires_at: crate::Instant,
        now: crate::Instant,
    ) -> Result<(), SendDatagramBatchError> {
        self.try_send_batch_until_with_charge(data, expires_at, now)
            .map_err(|(error, _charge)| error)
    }

    /// Timed atomic admission with the original preflight's queue-charge evidence.
    ///
    /// `Some(charge)` is returned only with `Blocked` or `BufferTooSmall`. A
    /// representable charge follows validation of every fragment. An overflow
    /// charge proves the batch cannot fit; as in the ordinary API, validation
    /// stops at the first overflowing prefix. Other errors carry no charge.
    /// No second batch scan, admission attempt or custody mutation is performed.
    pub fn try_send_batch_until_with_charge(
        &mut self,
        data: Vec<Bytes>,
        expires_at: crate::Instant,
        now: crate::Instant,
    ) -> Result<(), (SendDatagramBatchError, Option<DatagramBatchCharge>)> {
        if expires_at <= now {
            return Err((SendDatagramBatchError::Expired, None));
        }
        self.try_send_batch_inner(data, Some(expires_at))
    }

    fn try_send_batch_inner(
        &mut self,
        data: Vec<Bytes>,
        expires_at: Option<crate::Instant>,
    ) -> Result<(), (SendDatagramBatchError, Option<DatagramBatchCharge>)> {
        if self.conn.config.datagram_receive_buffer_size.is_none() {
            return Err((SendDatagramBatchError::Disabled, None));
        }
        let max = self
            .max_size()
            .ok_or((SendDatagramBatchError::UnsupportedByPeer, None))?;
        let send_buffer_size = self.conn.config.datagram_send_buffer_size;
        let mut required = 0usize;
        for datagram in &data {
            if datagram.len() > max {
                return Err((SendDatagramBatchError::TooLarge, None));
            }
            let charge = DatagramBatchCharge {
                bytes: Some(required),
            }
            .add_entries(datagram.len(), 1, expires_at.is_some());
            required = charge
                .bytes()
                .ok_or((SendDatagramBatchError::BufferTooSmall, Some(charge)))?;
        }
        let charge = DatagramBatchCharge {
            bytes: Some(required),
        };
        if required > send_buffer_size {
            return Err((SendDatagramBatchError::BufferTooSmall, Some(charge)));
        }
        let after = self
            .conn
            .datagrams
            .outgoing
            .memory_used()
            .checked_add(required)
            .ok_or((SendDatagramBatchError::Blocked, Some(charge)))?;
        if after > send_buffer_size {
            return Err((SendDatagramBatchError::Blocked, Some(charge)));
        }
        // Reserve before appending so no allocation is needed midway through the commit.
        // As elsewhere in this queue, allocation failure is not a recoverable send error.
        self.conn
            .datagrams
            .outgoing
            .reserve(data.len(), expires_at.is_some());
        for data in data {
            self.conn
                .datagrams
                .outgoing
                .push_back(Datagram { data }, expires_at);
        }
        self.conn.refresh_datagram_expiry_timer();
        Ok(())
    }

    /// Compute the maximum size of datagrams that may passed to `send_datagram`
    ///
    /// Returns `None` if datagrams are unsupported by the peer or disabled locally.
    ///
    /// This may change over the lifetime of a connection according to variation in the path MTU
    /// estimate. The peer can also enforce an arbitrarily small fixed limit, but if the peer's
    /// limit is large this is guaranteed to be a little over a kilobyte at minimum.
    ///
    /// Not necessarily the maximum size of received datagrams.
    pub fn max_size(&self) -> Option<usize> {
        // We use the conservative overhead bound for any packet number, reducing the budget by at
        // most 3 bytes, so that PN size fluctuations don't cause users sending maximum-size
        // datagrams to suffer avoidable packet loss.
        let max_size = self.conn.path.current_mtu() as usize
            - self.conn.predict_1rtt_overhead(None)
            - Datagram::SIZE_BOUND;
        let limit = self
            .conn
            .peer_params
            .max_datagram_frame_size?
            .into_inner()
            .saturating_sub(Datagram::SIZE_BOUND as u64);
        Some(limit.min(max_size as u64) as usize)
    }

    /// Receive an unreliable, unordered datagram
    pub fn recv(&mut self) -> Option<Bytes> {
        self.conn.datagrams.recv()
    }

    /// Bytes available in the outgoing datagram buffer
    ///
    /// When greater than zero, [`send`](Self::send)ing a datagram of at most this size is
    /// guaranteed not to cause older datagrams to be dropped.
    pub fn send_buffer_space(&self) -> usize {
        self.conn
            .config
            .datagram_send_buffer_size
            .saturating_sub(self.conn.datagrams.outgoing.memory_used())
            .saturating_sub(OutgoingDatagrams::entry_overhead(false))
    }
}

#[derive(Default)]
pub(super) struct DatagramState {
    pub(super) incoming: DatagramBuffer,
    pub(super) outgoing: OutgoingDatagrams,
    pub(super) send_blocked: bool,
}

impl DatagramState {
    pub(super) fn received(
        &mut self,
        datagram: Datagram,
        window: &Option<usize>,
    ) -> Result<bool, TransportError> {
        let window = match window {
            None => {
                return Err(TransportError::PROTOCOL_VIOLATION(
                    "unexpected DATAGRAM frame",
                ));
            }
            Some(x) => *x,
        };

        let size_with_overhead = datagram.data.len() + size_of::<Datagram>();

        if size_with_overhead > window {
            return Err(TransportError::PROTOCOL_VIOLATION("oversized datagram"));
        }

        let was_empty = self.incoming.is_empty();
        while self.incoming.memory_used() + size_with_overhead > window {
            debug!("dropping stale datagram");
            self.recv();
        }

        self.incoming.push_back(datagram);
        Ok(was_empty)
    }

    fn make_space_for(&mut self, datagram_len: usize, send_buffer_size: usize) {
        while !self.has_send_buffer_space(datagram_len, send_buffer_size) {
            let Some(prev) = self.outgoing.pop_front() else {
                break;
            };
            trace!(len = prev.data.len(), "dropping outgoing datagram");
        }
    }

    fn has_send_buffer_space(&self, datagram_len: usize, send_buffer_size: usize) -> bool {
        let Some(total) = self
            .outgoing
            .memory_used()
            .checked_add(OutgoingDatagrams::entry_overhead(false))
            .and_then(|used| used.checked_add(datagram_len))
        else {
            return false;
        };

        total <= send_buffer_size
    }

    /// Discard outgoing datagrams with a payload larger than `max_payload` bytes
    ///
    /// Used to ensure that reductions in MTU don't get us stuck in a state where we have a datagram
    /// queued but can't send it.
    pub(super) fn drop_oversized(&mut self, max_payload: usize) {
        self.outgoing.drop_oversized(max_payload);
    }

    /// Reject due entries before encoding, even when transmit precedes timeout handling.
    /// Cleanup itself belongs to the bounded expiry timer; a due front never blocks control.
    pub(super) fn write(
        &mut self,
        now: crate::Instant,
        buf: &mut Vec<u8>,
        max_size: usize,
    ) -> bool {
        if self.outgoing.front_expired(now) {
            return false;
        }
        let Some(datagram) = self.outgoing.front() else {
            return false;
        };
        if buf.len() + datagram.size(true) > max_size {
            return false;
        }
        let datagram = self.outgoing.pop_front().expect("checked outgoing front");
        trace!(len = datagram.data.len(), "DATAGRAM");
        datagram.encode(true, buf);
        true
    }

    pub(super) fn recv(&mut self) -> Option<Bytes> {
        let x = self.incoming.pop_front()?.data;
        Some(x)
    }
}

impl Connection {
    pub(super) fn refresh_datagram_expiry_timer(&mut self) {
        if !self.state.is_closed() {
            if let Some(deadline) = self.datagrams.outgoing.next_expiry() {
                self.timers.set(Timer::DatagramExpiry, deadline);
                return;
            }
        }
        self.timers.stop(Timer::DatagramExpiry);
    }

    pub(super) fn expire_datagrams(&mut self, now: crate::Instant, remaining: &mut usize) {
        if !self.state.is_closed() {
            let released = self.datagrams.outgoing.expire(now, remaining);
            if released && self.datagrams.send_blocked {
                self.events.push_back(crate::Event::DatagramsUnblocked);
                self.datagrams.send_blocked = false;
            }
        }
        self.refresh_datagram_expiry_timer();
    }

    #[cfg(test)]
    pub(crate) fn test_outgoing_datagram_overhead(expires: bool) -> usize {
        OutgoingDatagrams::entry_overhead(expires)
    }

    #[cfg(test)]
    pub(crate) fn test_datagram_expiry_timer(&self) -> Option<crate::Instant> {
        self.timers.get(Timer::DatagramExpiry)
    }

    #[cfg(test)]
    pub(crate) fn test_drop_oversized_datagrams(&mut self, max_payload: usize) {
        self.datagrams.drop_oversized(max_payload);
        self.refresh_datagram_expiry_timer();
    }
}

// Outgoing-only storage. Incoming DATAGRAM accounting and representation stay unchanged.
// Links encode slot_index + 1. No external identity survives removal: the heap key is
// removed before its slot becomes reusable. Vector lengths cannot wrap an index.
type QueueLink = Option<std::num::NonZeroUsize>;

fn queue_link(index: usize) -> QueueLink {
    Some(std::num::NonZeroUsize::new(index.checked_add(1).expect("queue index overflow")).unwrap())
}

fn queue_index(link: QueueLink) -> Option<usize> {
    link.map(|value| value.get() - 1)
}

#[derive(Default)]
struct OutgoingSlot {
    datagram: Option<Datagram>,
    previous: QueueLink,
    // Also serves as the free-list link when datagram is None.
    next: QueueLink,
    expiry_position: QueueLink,
}

type ExpiryKey = (crate::Instant, usize);

#[derive(Default)]
pub(super) struct OutgoingDatagrams {
    slots: Vec<OutgoingSlot>,
    free: QueueLink,
    head: QueueLink,
    tail: QueueLink,
    live: usize,
    payload_bytes: usize,
    expiry_heap: Vec<ExpiryKey>,
    // Lazy, connection-wide observation; no per-entry charge or allocation.
    capacity_progress: Option<DatagramCapacityProgress>,
}

impl OutgoingDatagrams {
    fn entry_overhead(expires: bool) -> usize {
        size_of::<OutgoingSlot>() + if expires { size_of::<ExpiryKey>() } else { 0 }
    }

    fn memory_used(&self) -> usize {
        self.payload_bytes
            .saturating_add(self.live.saturating_mul(size_of::<OutgoingSlot>()))
            .saturating_add(
                self.expiry_heap
                    .len()
                    .saturating_mul(size_of::<ExpiryKey>()),
            )
    }

    fn reserve(&mut self, count: usize, expires: bool) {
        let free_slots = self.slots.len() - self.live;
        self.slots.reserve(count.saturating_sub(free_slots));
        if expires {
            self.expiry_heap.reserve(count);
        }
    }

    fn push_back(&mut self, datagram: Datagram, expires_at: Option<crate::Instant>) {
        let index = if let Some(index) = queue_index(self.free) {
            self.free = self.slots[index].next;
            index
        } else {
            let index = self.slots.len();
            self.slots.push(OutgoingSlot::default());
            index
        };
        self.payload_bytes += datagram.data.len();
        self.live += 1;
        self.slots[index] = OutgoingSlot {
            datagram: Some(datagram),
            previous: self.tail,
            next: None,
            expiry_position: None,
        };
        if let Some(tail) = queue_index(self.tail) {
            self.slots[tail].next = queue_link(index);
        } else {
            self.head = queue_link(index);
        }
        self.tail = queue_link(index);
        if let Some(deadline) = expires_at {
            let position = self.expiry_heap.len();
            self.expiry_heap.push((deadline, index));
            self.slots[index].expiry_position = queue_link(position);
            self.sift_up(position);
        }
    }

    fn front(&self) -> Option<&Datagram> {
        self.slots.get(queue_index(self.head)?)?.datagram.as_ref()
    }

    fn front_expired(&self, now: crate::Instant) -> bool {
        queue_index(self.head)
            .and_then(|head| queue_index(self.slots[head].expiry_position))
            .is_some_and(|position| self.expiry_heap[position].0 <= now)
    }

    fn pop_front(&mut self) -> Option<Datagram> {
        Some(self.remove(queue_index(self.head)?))
    }

    fn remove(&mut self, index: usize) -> Datagram {
        if let Some(position) = queue_index(self.slots[index].expiry_position) {
            self.remove_expiry(position);
        }
        let previous = self.slots[index].previous;
        let next = self.slots[index].next;
        if let Some(previous) = queue_index(previous) {
            self.slots[previous].next = next;
        } else {
            self.head = next;
        }
        if let Some(next) = queue_index(next) {
            self.slots[next].previous = previous;
        } else {
            self.tail = previous;
        }
        let datagram = self.slots[index]
            .datagram
            .take()
            .expect("live outgoing slot");
        self.payload_bytes -= datagram.data.len();
        self.live -= 1;
        self.slots[index].previous = None;
        self.slots[index].expiry_position = None;
        self.slots[index].next = self.free;
        self.free = queue_link(index);
        if let Some(progress) = &mut self.capacity_progress {
            progress.release();
        }
        datagram
    }

    fn swap_expiry(&mut self, a: usize, b: usize) {
        self.expiry_heap.swap(a, b);
        self.slots[self.expiry_heap[a].1].expiry_position = queue_link(a);
        self.slots[self.expiry_heap[b].1].expiry_position = queue_link(b);
    }

    fn sift_up(&mut self, mut position: usize) {
        while position > 0 {
            let parent = (position - 1) / 2;
            if self.expiry_heap[parent] <= self.expiry_heap[position] {
                break;
            }
            self.swap_expiry(parent, position);
            position = parent;
        }
    }

    fn sift_down(&mut self, mut position: usize) {
        // position < len/2 means it has a left child and avoids index overflow.
        while position < self.expiry_heap.len() / 2 {
            let left = 2 * position + 1;
            let right = left + 1;
            let child = if right < self.expiry_heap.len()
                && self.expiry_heap[right] < self.expiry_heap[left]
            {
                right
            } else {
                left
            };
            if self.expiry_heap[position] <= self.expiry_heap[child] {
                break;
            }
            self.swap_expiry(position, child);
            position = child;
        }
    }

    fn remove_expiry(&mut self, position: usize) {
        let removed_slot = self.expiry_heap[position].1;
        let last = self.expiry_heap.pop().expect("indexed expiry");
        self.slots[removed_slot].expiry_position = None;
        if position == self.expiry_heap.len() {
            return;
        }
        self.expiry_heap[position] = last;
        self.slots[last.1].expiry_position = queue_link(position);
        if position > 0 && self.expiry_heap[position] < self.expiry_heap[(position - 1) / 2] {
            self.sift_up(position);
        } else {
            self.sift_down(position);
        }
    }

    pub(super) fn next_expiry(&self) -> Option<crate::Instant> {
        self.expiry_heap.first().map(|key| key.0)
    }

    pub(super) fn expire(&mut self, now: crate::Instant, remaining: &mut usize) -> bool {
        let mut released = false;
        while *remaining > 0 {
            let Some(&(deadline, index)) = self.expiry_heap.first() else {
                break;
            };
            if deadline > now {
                break;
            }
            self.remove(index);
            *remaining -= 1;
            released = true;
        }
        released
    }

    fn drop_oversized(&mut self, max_payload: usize) {
        let mut next = queue_index(self.head);
        while let Some(index) = next {
            next = queue_index(self.slots[index].next);
            // Preserve the existing boundary predicate; changing MTU policy is separate.
            if self.slots[index].datagram.as_ref().unwrap().data.len() >= max_payload {
                self.remove(index);
            }
        }
    }

    pub(super) fn can_send_1rtt(&self, now: crate::Instant, max_size: usize) -> bool {
        !self.front_expired(now)
            && self
                .front()
                .is_some_and(|datagram| datagram.size(true) <= max_size)
    }

    pub(super) fn is_empty(&self) -> bool {
        self.live == 0
    }
}

#[derive(Default)]
pub(super) struct DatagramBuffer {
    queue: VecDeque<Datagram>,
    payload_bytes: usize,
}

impl DatagramBuffer {
    fn push_back(&mut self, datagram: Datagram) {
        self.payload_bytes += datagram.data.len();
        self.queue.push_back(datagram);
    }

    fn pop_front(&mut self) -> Option<Datagram> {
        let datagram = self.queue.pop_front()?;
        self.payload_bytes -= datagram.data.len();
        Some(datagram)
    }

    fn memory_used(&self) -> usize {
        self.payload_bytes
            .saturating_add(self.queue.len() * size_of::<Datagram>())
    }

    pub(super) fn is_empty(&self) -> bool {
        self.queue.is_empty()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn make_space_for_accounts_for_new_datagram() {
        let mut state = DatagramState::default();
        state.outgoing.push_back(
            Datagram {
                data: Bytes::from_static(&[0; 7]),
            },
            None,
        );
        state.outgoing.push_back(
            Datagram {
                data: Bytes::from_static(&[0; 2]),
            },
            None,
        );

        state.make_space_for(4, 10 + 2 * OutgoingDatagrams::entry_overhead(false));

        assert_eq!(state.outgoing.live, 1);
        assert_eq!(state.outgoing.front().unwrap().data.len(), 2);
        assert_eq!(state.outgoing.payload_bytes, 2);
    }

    #[test]
    fn make_space_for_handles_overflowing_capacity_check() {
        let mut state = DatagramState::default();
        state.outgoing.push_back(
            Datagram {
                data: Bytes::from_static(&[0]),
            },
            None,
        );
        state.outgoing.payload_bytes = usize::MAX - 1;

        state.make_space_for(2, usize::MAX);

        assert!(state.outgoing.is_empty());
        assert_eq!(state.outgoing.payload_bytes, usize::MAX - 2);
    }

    #[test]
    fn empty_frame_flood_limit() {
        let mut state = DatagramState::default();
        let datagram = Datagram { data: Bytes::new() };
        let window = 100;
        loop {
            let initial_count = state.incoming.queue.len();
            state.received(datagram.clone(), &Some(window)).unwrap();
            assert!(state.incoming.queue.len() * size_of::<Datagram>() <= window);
            if state.incoming.queue.len() == initial_count {
                // Datagrams are getting dropped
                break;
            }
        }
    }
}

/// Errors that can arise when sending a datagram
#[derive(Debug, Error, Clone, Eq, PartialEq, Ord, PartialOrd, Hash)]
pub enum SendDatagramError {
    /// The peer does not support receiving datagram frames
    #[error("datagrams not supported by peer")]
    UnsupportedByPeer,
    /// Datagram support is disabled locally
    #[error("datagram support disabled")]
    Disabled,
    /// The datagram is larger than the connection can currently accommodate
    ///
    /// Indicates that the path MTU minus overhead or the limit advertised by the peer has been
    /// exceeded.
    #[error("datagram too large")]
    TooLarge,
    /// Send would block
    #[error("datagram send blocked")]
    Blocked(Bytes),
}

/// A batch was refused without admitting any of its datagrams.
#[derive(Debug, Error, Clone, Copy, Eq, PartialEq, Ord, PartialOrd, Hash)]
pub enum SendDatagramBatchError {
    /// The optional absolute deadline elapsed before any batch entry was admitted.
    #[error("datagram batch expired")]
    Expired,
    /// The peer does not support receiving datagram frames.
    #[error("datagrams not supported by peer")]
    UnsupportedByPeer,
    /// Datagram support is disabled locally.
    #[error("datagram support disabled")]
    Disabled,
    /// A fragment exceeds the current peer or path payload maximum.
    #[error("datagram fragment too large")]
    TooLarge,
    /// The complete batch, including entry metadata, cannot fit the configured queue.
    #[error("datagram batch exceeds send buffer")]
    BufferTooSmall,
    /// The batch fits the configured queue, but not its currently available space.
    #[error("datagram batch send blocked")]
    Blocked,
}

#[cfg(test)]
mod indexed_outgoing_tests {
    use super::*;

    fn payload(id: u64) -> Datagram {
        Datagram {
            data: Bytes::copy_from_slice(&id.to_be_bytes()),
        }
    }

    fn ids(queue: &OutgoingDatagrams) -> Vec<u64> {
        let mut result = Vec::new();
        let mut next = queue_index(queue.head);
        while let Some(index) = next {
            assert!(result.len() < queue.live, "FIFO cycle");
            result.push(u64::from_be_bytes(
                queue.slots[index].datagram.as_ref().unwrap().data[..]
                    .try_into()
                    .unwrap(),
            ));
            next = queue_index(queue.slots[index].next);
        }
        result
    }

    fn check(queue: &OutgoingDatagrams, reference: &VecDeque<(u64, Option<crate::Instant>)>) {
        assert_eq!(
            ids(queue),
            reference.iter().map(|entry| entry.0).collect::<Vec<_>>()
        );
        assert_eq!(
            queue.next_expiry(),
            reference.iter().filter_map(|entry| entry.1).min()
        );
        let expiring = reference.iter().filter(|entry| entry.1.is_some()).count();
        assert_eq!(
            queue.memory_used(),
            reference.len() * (8 + size_of::<OutgoingSlot>()) + expiring * size_of::<ExpiryKey>()
        );
        assert_eq!(queue.expiry_heap.len(), expiring);
        for (position, &(_, slot)) in queue.expiry_heap.iter().enumerate() {
            assert_eq!(
                queue_index(queue.slots[slot].expiry_position),
                Some(position)
            );
            assert!(queue.slots[slot].datagram.is_some());
            if position > 0 {
                assert!(queue.expiry_heap[(position - 1) / 2] <= queue.expiry_heap[position]);
            }
        }
        let mut free_count = 0;
        let mut next = queue_index(queue.free);
        while let Some(slot) = next {
            assert!(free_count < queue.slots.len(), "free-list cycle");
            assert!(queue.slots[slot].datagram.is_none());
            assert!(queue.slots[slot].expiry_position.is_none());
            next = queue_index(queue.slots[slot].next);
            free_count += 1;
        }
        assert_eq!(free_count + queue.live, queue.slots.len());
    }

    #[test]
    fn indexed_expiry_matches_independent_fifo_filter_under_reuse() {
        let start = crate::Instant::now();
        let mut queue = OutgoingDatagrams::default();
        let mut reference = VecDeque::new();
        let mut random = 1u64;
        let mut identity = 0u64;
        // Finite deterministic operation coverage, not a production queue/count policy.
        for step in 0..4096 {
            random = random.wrapping_mul(6364136223846793005).wrapping_add(1);
            match random % 4 {
                0 | 1 => {
                    identity += 1;
                    let expiry = (random & 8 != 0)
                        .then(|| start + std::time::Duration::from_nanos(identity));
                    queue.reserve(1, expiry.is_some());
                    queue.push_back(payload(identity), expiry);
                    reference.push_back((identity, expiry));
                }
                2 => {
                    let actual = queue
                        .pop_front()
                        .map(|entry| u64::from_be_bytes(entry.data[..].try_into().unwrap()));
                    assert_eq!(actual, reference.pop_front().map(|entry| entry.0));
                }
                _ => {
                    let now = start
                        + std::time::Duration::from_nanos(
                            identity.saturating_sub((step % 17) as u64),
                        );
                    let units = (step % 21) as usize;
                    let mut expected_remaining = units;
                    while expected_remaining > 0 {
                        let next = reference
                            .iter()
                            .enumerate()
                            .filter_map(|(index, entry)| {
                                entry
                                    .1
                                    .filter(|deadline| *deadline <= now)
                                    .map(|deadline| (deadline, index))
                            })
                            .min();
                        let Some((_, index)) = next else { break };
                        reference.remove(index);
                        expected_remaining -= 1;
                    }
                    let mut remaining = units;
                    queue.expire(now, &mut remaining);
                    assert_eq!(remaining, expected_remaining);
                }
            }
            check(&queue, &reference);
        }
        while let Some(expected) = reference.pop_front() {
            assert_eq!(queue.pop_front().unwrap().data, payload(expected.0).data);
            check(&queue, &reference);
        }
        assert!(queue.is_empty());
        assert!(queue.expiry_heap.is_empty());
    }

    #[test]
    fn indexed_expiry_equal_deadlines_and_middle_mtu_removals_leave_no_stale_keys() {
        let now = crate::Instant::now();
        let mut queue = OutgoingDatagrams::default();
        queue.reserve(5, true);
        for (size, expiry) in [
            (1, None),
            (3, Some(now)),
            (2, Some(now)),
            (4, None),
            (1, Some(now)),
        ] {
            queue.push_back(
                Datagram {
                    data: Bytes::from(vec![size as u8; size]),
                },
                expiry,
            );
        }
        queue.drop_oversized(3);
        assert_eq!(queue.live, 3);
        assert_eq!(queue.expiry_heap.len(), 2);
        let mut budget = 1;
        assert!(queue.expire(now, &mut budget));
        assert_eq!(budget, 0);
        assert_eq!(queue.expiry_heap.len(), 1);
        assert!(queue.expire(now, &mut 1));
        assert_eq!(queue.pop_front().unwrap().data, Bytes::from_static(&[1]));
        assert!(queue.is_empty());
        assert_eq!(queue.memory_used(), 0);
        assert_eq!(queue.next_expiry(), None);
        queue.push_back(payload(99), None);
        assert!(!queue.expire(now, &mut 20));
        assert_eq!(queue.pop_front().unwrap().data, payload(99).data);
    }

    #[test]
    #[ignore = "release-only task-local cost fixture; serialize with root's traffic/build schedule"]
    fn indexed_expiry_cost_fixture() {
        use std::{
            hint::black_box,
            time::{Duration, Instant},
        };
        const QUEUE_BYTES: usize = 16 * 1024 * 1024; // Current application native budget.
        const BATCH: usize = 64; // Current application maximum multipart count.
        const REPEATS: usize = 7; // Adjacent reversal pairs expose repeat variability.
        let now = crate::Instant::now();
        for payload_size in [0, 64, 1200] {
            let data = Bytes::from(vec![0x31; payload_size]);
            let full = QUEUE_BYTES / (OutgoingDatagrams::entry_overhead(true) + payload_size);
            for count in [1, BATCH, full] {
                for repeat in 0..REPEATS {
                    let order = if repeat % 2 == 0 {
                        [false, true]
                    } else {
                        [true, false]
                    };
                    for indexed in order {
                        let start = Instant::now();
                        let mut batches = 0;
                        let mut checksum = 0usize;
                        // Minimum observation duration is fixture precision, never runtime policy.
                        while start.elapsed() < Duration::from_millis(20) || batches == 0 {
                            if indexed {
                                let mut queue = OutgoingDatagrams::default();
                                queue.reserve(count, false);
                                for _ in 0..count {
                                    queue.push_back(Datagram { data: data.clone() }, None);
                                }
                                while let Some(entry) = queue.pop_front() {
                                    checksum = checksum.wrapping_add(entry.data.len() + 1);
                                }
                                black_box(queue);
                            } else {
                                // Existing incoming representation is exactly the legacy outgoing
                                // VecDeque/accounting machinery. Benchmark reference only.
                                let mut queue = DatagramBuffer::default();
                                queue.queue.reserve(count);
                                for _ in 0..count {
                                    queue.push_back(Datagram { data: data.clone() });
                                }
                                while let Some(entry) = queue.pop_front() {
                                    checksum = checksum.wrapping_add(entry.data.len() + 1);
                                }
                                black_box(queue);
                            }
                            batches += 1;
                        }
                        let elapsed = start.elapsed().as_nanos();
                        black_box(checksum);
                        eprintln!(
                            "{{\"fixture\":\"native_expiry_queue_cost\",\"case\":\"setup_fifo_drop\",\"indexed\":{indexed},\"payload\":{payload_size},\"count\":{count},\"repeat\":{repeat},\"batches\":{batches},\"elapsed_ns\":{elapsed}}}"
                        );
                    }
                    for pattern in ["same", "reverse", "tail_after_none"] {
                        let start = Instant::now();
                        let mut batches = 0;
                        let mut turns = 0;
                        while start.elapsed() < Duration::from_millis(20) || batches == 0 {
                            let mut queue = OutgoingDatagrams::default();
                            queue.reserve(count + usize::from(pattern == "tail_after_none"), true);
                            if pattern == "tail_after_none" {
                                queue.push_back(Datagram { data: data.clone() }, None);
                            }
                            for index in 0..count {
                                let deadline = if pattern == "reverse" {
                                    now + Duration::from_nanos((count - index) as u64)
                                } else {
                                    now
                                };
                                queue.push_back(Datagram { data: data.clone() }, Some(deadline));
                            }
                            let expired = now + Duration::from_nanos(count as u64);
                            while queue.next_expiry().is_some() {
                                let mut remaining = 20; // Same existing driver turn allowance.
                                queue.expire(expired, &mut remaining);
                                turns += 1;
                            }
                            black_box(queue);
                            batches += 1;
                        }
                        let elapsed = start.elapsed().as_nanos();
                        eprintln!(
                            "{{\"fixture\":\"native_expiry_queue_cost\",\"case\":\"setup_expire_drop\",\"pattern\":\"{pattern}\",\"payload\":{payload_size},\"count\":{count},\"repeat\":{repeat},\"batches\":{batches},\"logical_turns\":{turns},\"elapsed_ns\":{elapsed}}}"
                        );
                    }
                }
            }
        }
        eprintln!(
            "{{\"fixture\":\"native_expiry_queue_layout\",\"plain_charge\":{},\"timed_charge\":{},\"legacy_charge\":{}}}",
            OutgoingDatagrams::entry_overhead(false),
            OutgoingDatagrams::entry_overhead(true),
            size_of::<Datagram>()
        );
    }
}

/// Opaque native outgoing-custody and capability observation.
///
/// Equality is meaningful only for one queue lifetime. Release history is not a
/// delivery signal, byte reservation, throughput estimate, or numerical clock.
#[derive(Clone, Debug)]
pub struct DatagramCapacitySnapshot {
    epoch: std::sync::Arc<()>,
    released: u64,
    enabled: bool,
    max_payload: Option<usize>,
    buffer_bytes: usize,
}

impl DatagramCapacitySnapshot {
    /// Whether the admission capability is equal, ignoring custody releases.
    /// The wrapper must additionally check exact native connection identity.
    pub fn same_capability(&self, other: &Self) -> bool {
        self.enabled == other.enabled
            && self.max_payload == other.max_payload
            && self.buffer_bytes == other.buffer_bytes
    }

    /// Captured payload maximum, including local enablement and peer support.
    pub fn max_datagram_size(&self) -> Option<usize> {
        self.enabled.then_some(self.max_payload).flatten()
    }
}

impl PartialEq for DatagramCapacitySnapshot {
    fn eq(&self, other: &Self) -> bool {
        std::sync::Arc::ptr_eq(&self.epoch, &other.epoch)
            && self.released == other.released
            && self.same_capability(other)
    }
}

impl Eq for DatagramCapacitySnapshot {}

#[derive(Debug)]
struct DatagramCapacityProgress {
    epoch: std::sync::Arc<()>,
    released: u64,
}

impl Default for DatagramCapacityProgress {
    fn default() -> Self {
        Self {
            epoch: std::sync::Arc::new(()),
            released: 0,
        }
    }
}

impl DatagramCapacityProgress {
    fn release(&mut self) {
        if let Some(next) = self.released.checked_add(1) {
            self.released = next;
        } else {
            // A retained old snapshot keeps its epoch allocation alive. Changing
            // epoch therefore cannot alias an old cursor, including at wrap.
            self.epoch = std::sync::Arc::new(());
            self.released = 0;
        }
    }
}

impl Datagrams<'_> {
    /// Start or sample native-capacity observation. The initial observation is
    /// captured atomically with the caller's native admission decision.
    /// No release before the first observation needs to be retained.
    pub fn observe_capacity(&mut self) -> DatagramCapacitySnapshot {
        self.conn
            .datagrams
            .outgoing
            .capacity_progress
            .get_or_insert_with(Default::default);
        let progress = self
            .conn
            .datagrams
            .outgoing
            .capacity_progress
            .as_ref()
            .unwrap();
        DatagramCapacitySnapshot {
            epoch: progress.epoch.clone(),
            released: progress.released,
            enabled: self.conn.config.datagram_receive_buffer_size.is_some(),
            max_payload: self.max_size(),
            buffer_bytes: self.conn.config.datagram_send_buffer_size,
        }
    }

    /// Compare without allocating or cloning an epoch on an unchanged poll.
    pub fn capacity_matches(&self, observed: &DatagramCapacitySnapshot) -> bool {
        self.capacity_release_matches(observed) && self.capacity_capability_matches(observed)
    }

    /// Compare current enabled/peer/MTU/overhead/buffer capability only.
    pub fn capacity_capability_matches(&self, observed: &DatagramCapacitySnapshot) -> bool {
        observed.enabled == self.conn.config.datagram_receive_buffer_size.is_some()
            && observed.max_payload == self.max_size()
            && observed.buffer_bytes == self.conn.config.datagram_send_buffer_size
    }

    fn capacity_release_matches(&self, observed: &DatagramCapacitySnapshot) -> bool {
        self.conn
            .datagrams
            .outgoing
            .capacity_progress
            .as_ref()
            .is_some_and(|progress| {
                std::sync::Arc::ptr_eq(&progress.epoch, &observed.epoch)
                    && progress.released == observed.released
            })
    }
}

#[cfg(test)]
mod capacity_progress_tests {
    use super::*;

    fn observed(state: &mut DatagramState) -> (std::sync::Arc<()>, u64) {
        let progress = state
            .outgoing
            .capacity_progress
            .get_or_insert_with(Default::default);
        (progress.epoch.clone(), progress.released)
    }

    fn assert_revision(state: &mut DatagramState, before: &(std::sync::Arc<()>, u64), delta: u64) {
        let after = observed(state);
        assert!(std::sync::Arc::ptr_eq(&before.0, &after.0));
        assert_eq!(after.1, before.1 + delta);
    }

    #[test]
    fn capacity_release_is_lazy_and_admission_or_empty_pops_do_not_advance() {
        let mut state = DatagramState::default();
        state
            .outgoing
            .push_back(Datagram { data: Bytes::new() }, None);
        state.outgoing.pop_front().unwrap();
        assert!(state.outgoing.capacity_progress.is_none());
        let before = observed(&mut state);
        state
            .outgoing
            .push_back(Datagram { data: Bytes::new() }, None);
        assert_revision(&mut state, &before, 0);
        state.outgoing.pop_front().unwrap();
        assert_revision(&mut state, &before, 1);
        assert!(state.outgoing.pop_front().is_none());
        assert_revision(&mut state, &before, 1);
    }

    #[test]
    fn capacity_real_write_expiry_eviction_and_mtu_discard_each_advance_once() {
        let mut state = DatagramState::default();
        let now = crate::Instant::now();
        let before = observed(&mut state);
        state
            .outgoing
            .push_back(Datagram { data: Bytes::new() }, None);
        assert!(state.write(now, &mut Vec::new(), 1200));
        assert_revision(&mut state, &before, 1);
        // A non-expiring head cannot hide a due tail's metadata release.
        state.outgoing.push_back(
            Datagram {
                data: Bytes::from_static(b"x"),
            },
            None,
        );
        state
            .outgoing
            .push_back(Datagram { data: Bytes::new() }, Some(now));
        let mut remaining = 1;
        assert!(state.outgoing.expire(now, &mut remaining));
        assert_eq!(remaining, 0);
        assert_revision(&mut state, &before, 2);
        state.make_space_for(1, OutgoingDatagrams::entry_overhead(false) + 1);
        assert_revision(&mut state, &before, 3);
        state.outgoing.push_back(
            Datagram {
                data: Bytes::from_static(b"xx"),
            },
            None,
        );
        state.drop_oversized(1);
        assert_revision(&mut state, &before, 4);
    }

    #[test]
    fn capacity_epoch_rotation_cannot_alias_retained_cursor() {
        let mut progress = DatagramCapacityProgress::default();
        let old_epoch = progress.epoch.clone();
        progress.released = u64::MAX;
        progress.release();
        assert_eq!(progress.released, 0);
        assert!(!std::sync::Arc::ptr_eq(&old_epoch, &progress.epoch));
        let new_epoch = progress.epoch.clone();
        progress.release();
        assert_eq!(progress.released, 1);
        assert!(std::sync::Arc::ptr_eq(&new_epoch, &progress.epoch));
    }

    #[test]
    fn capacity_snapshot_separates_release_and_capability_without_arc_value_equality() {
        let a = DatagramCapacitySnapshot {
            epoch: std::sync::Arc::new(()),
            released: 0,
            enabled: true,
            max_payload: Some(1200),
            buffer_bytes: 16 * 1024,
        };
        let mut b = a.clone();
        assert_eq!(a, b);
        b.released += 1;
        assert_ne!(a, b);
        assert!(a.same_capability(&b));
        b = a.clone();
        b.epoch = std::sync::Arc::new(());
        assert_ne!(a, b, "equal Arc<()> values must not alias identity");
        b = a.clone();
        b.max_payload = Some(1300);
        assert!(!a.same_capability(&b));
        b = a.clone();
        b.enabled = false;
        assert_eq!(b.max_datagram_size(), None);
        assert!(!a.same_capability(&b));
        b = a.clone();
        b.buffer_bytes += 1;
        assert!(!a.same_capability(&b));
    }
}

#[cfg(test)]
#[path = "tests_datagram_charge_reference.rs"]
mod cost_reference;
