use super::authority::NativeCarrierRateAuthorityHandle;
use super::commands::ReliablePathCommand;
#[cfg(test)]
use super::commands::{RequestTcpCapacityProbeRequest, TcpCapacityProbeCommand};
use super::native_commitment::NativeOperationCommitment;
use super::prepared::{
    PreparedOriginalWait, PreparedOriginalWork, PreparedWriterMarks, VersionedNotify,
};
use super::writer_boundary::{ReliableWriterBoundary, ReliableWriterReadyGuard};
#[cfg(feature = "lab-diagnostics")]
use crate::lab_diagnostics::{lab_diagnostic, lab_perf_record};
use crate::model::capacity::{reliable_relay_buffer_len, reliable_relay_scheduler_quantum_cap};
use crate::model::path::CarrierPathInstanceId;
use crate::mux::MuxLimits;
use crate::protocol::frame::reliable_path_frame_pacing_bytes;
use crate::protocol::{DatagramFlowId, Frame, ResetReason, StreamId};
use crate::runtime::error::RuntimeError;
#[cfg(test)]
use crate::runtime::path::tcp::capacity::RequestTcpCapacityProbeLease;
use crate::runtime::recent_ids::RecentIdCache;
use crate::scheduler::TrafficClass;
use futures::{StreamExt, stream::FuturesUnordered};
use std::collections::{HashMap, VecDeque};
use std::sync::{
    Arc, Mutex, RwLock, Weak,
    atomic::{AtomicBool, AtomicU8, AtomicU64, Ordering},
};
use std::task::{Context, Poll};
use std::time::{Duration, Instant};
#[cfg(test)]
use tokio::sync::watch;
use tokio::sync::{Notify, mpsc};

type TcpPeerServiceValue = Option<(
    CarrierPathInstanceId,
    Option<super::tcp::peer_service::TcpPeerServiceSnapshot>,
    super::custody::CarrierCustody,
)>;

// Bounded, traffic-class-separated transfer from carrier-neutral scheduling to TCP or
// QUIC writers. Control keeps independent capacity; a typed carrier probe remains
// one data-lane command so its token and frozen proof contract cannot split.

const RELIABLE_PATH_PRIORITY_HEADROOM_LANES: [TrafficClass; 3] = [
    TrafficClass::Control,
    TrafficClass::Latency,
    TrafficClass::RealtimeDatagram,
];

#[derive(Clone)]
pub(in crate::runtime) struct ReliablePathCommandSender {
    prepared_waits: mpsc::UnboundedSender<PreparedOriginalWait>,
    retirement: mpsc::UnboundedSender<ReliablePathRetirementCommand>,
    control: mpsc::Sender<QueuedReliablePathCommand>,
    feedback: mpsc::Sender<QueuedReliablePathCommand>,
    priority: mpsc::Sender<QueuedReliablePathCommand>,
    reinjection: mpsc::Sender<QueuedReliablePathCommand>,
    data: mpsc::Sender<QueuedReliablePathCommand>,
    metrics: Arc<ReliablePathCommandQueueMetrics>,
    native_rate_authority: Option<Arc<NativeCarrierRateAuthorityHandle>>,
    attachment: Option<Arc<ReliablePathAttachmentFence>>,
    peer_timing: Option<super::peer_round_trip::PeerRoundTripReader>,
}

/// A physical handoff refusal applies to every source on this TCP writer.
/// Reopening one slot must serve the oldest waiting notice in its class.
/// A notice owns no payload, queue credit, Product lock or strong registration.
#[derive(Default)]
struct RefusedSources {
    priority: VecDeque<PreparedOriginalWork>,
    data: VecDeque<PreparedOriginalWork>,
}

impl RefusedSources {
    fn precedes(&self, lane: TrafficClass) -> bool {
        !self.priority.is_empty()
            || (!reliable_path_frame_uses_priority_queue(lane) && !self.data.is_empty())
    }

    fn park(&mut self, work: PreparedOriginalWork) {
        let lane = if reliable_path_frame_uses_priority_queue(work.lane()) {
            &mut self.priority
        } else {
            &mut self.data
        };
        // One notice per live registration. Reclaim cancelled registrations
        // before growing, even if a carrier remains blocked across many opens.
        if lane.len() == lane.capacity() {
            lane.retain(PreparedOriginalWork::registration_live);
            // Keep at least one free slot per survivor. A near-full lane
            // with one short-lived registration must not rescan all live
            // waiters on every arrival.
            lane.reserve(lane.len());
        }
        lane.push_back(work);
    }
}

pub(in crate::runtime) struct ReliablePathCommandReceivers {
    // Allocated only after actual TCP backpressure.
    refused: Option<Box<RefusedSources>>,
    // These Send-only waits belong to the exclusive physical writer. Async
    // writer helpers retain &mut Self, not a shared receiver across await.
    prepared_waits: mpsc::UnboundedReceiver<PreparedOriginalWait>,
    deferred_prepared: FuturesUnordered<CooperativePreparedWait>,
    // One capability belongs to this physical writer, not a metadata claim
    // or logical stream. Refused claims leave the same idle epoch current.
    writer_ready: Option<ReliableWriterReadyGuard>,
    retirement: mpsc::UnboundedReceiver<ReliablePathRetirementCommand>,
    pending_retirement_close: Option<(StreamId, bool)>,
    control: mpsc::Receiver<QueuedReliablePathCommand>,
    feedback: mpsc::Receiver<QueuedReliablePathCommand>,
    priority: mpsc::Receiver<QueuedReliablePathCommand>,
    reinjection: Option<mpsc::Receiver<QueuedReliablePathCommand>>,
    repair_owner: Option<(StreamId, tokio::sync::watch::Sender<bool>)>,
    data: mpsc::Receiver<QueuedReliablePathCommand>,
    // Suppress late submissions for recent logical IDs. Queued and
    // reserved work has its own lifetime independent of this cache.
    closed_streams: RecentIdCache<StreamId>,
    metrics: Arc<ReliablePathCommandQueueMetrics>,
    dequeued_unreleased_bytes: AtomicU64,
    path_drain_phase: Option<ReliablePathCommandDrainPhase>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ReliablePathCommandDrainPhase {
    Retirement,
    Control,
    Feedback,
    Priority,
    Reinjection,
    Data,
    Complete,
}

/// Backlogged logical-flow demand for one ordered carrier writer queue.
///
/// TCP multiplexed streams share this registration domain. Native QUIC streams
/// use separate writer queues, so independent QUIC streams do not create false
/// head-of-line pressure for each other.
#[derive(Debug, Clone)]
pub(in crate::runtime) struct ReliablePathLoadRegistration {
    inner: Arc<ReliablePathLoadRegistrationInner>,
}

#[derive(Debug)]
struct ReliablePathLoadRegistrationInner {
    metrics: Arc<ReliablePathCommandQueueMetrics>,
    lane: Mutex<TrafficClass>,
    active: AtomicBool,
}

impl ReliablePathLoadRegistration {
    pub(in crate::runtime) fn set_lane(&self, lane: TrafficClass) {
        let mut current = self.lane();
        let previous = *current;
        if previous == lane {
            return;
        }
        // Activation/deactivation also serialize on `lane`, so the packed
        // queue counts always move from the exact lane that owns them.
        if self.inner.active.load(Ordering::Acquire) {
            self.inner.metrics.change_flow_lane(previous, lane);
        }
        *current = lane;
    }

    pub(in crate::runtime) fn activate(&self) {
        if self.inner.active.load(Ordering::Acquire) {
            return;
        }
        let lane = self.lane();
        if !self.inner.active.load(Ordering::Relaxed) {
            self.inner.metrics.register_flow(*lane);
            self.inner.active.store(true, Ordering::Release);
        }
    }

    pub(in crate::runtime) fn deactivate(&self) {
        if !self.inner.active.load(Ordering::Acquire) {
            return;
        }
        let lane = self.lane();
        if self.inner.active.load(Ordering::Relaxed) {
            self.inner.metrics.release_flow(*lane);
            self.inner.active.store(false, Ordering::Release);
        }
    }

    #[cfg(test)]
    pub(in crate::runtime) fn is_active(&self) -> bool {
        self.inner.active.load(Ordering::Acquire)
    }

    fn lane(&self) -> std::sync::MutexGuard<'_, TrafficClass> {
        self.inner
            .lane
            .lock()
            .expect("reliable path load registration lock")
    }
}

impl Drop for ReliablePathLoadRegistrationInner {
    fn drop(&mut self) {
        let lane = *self
            .lane
            .get_mut()
            .expect("reliable path load registration lock");
        if *self.active.get_mut() {
            self.metrics.release_flow(lane);
        }
    }
}

/// Immutable queue readiness captured at an observe boundary. Policy may rank
/// this value, but only the command owner may resolve a sender and enqueue.
#[derive(Debug, Clone, Copy)]
pub(in crate::runtime) struct ReliablePathCommandQueueSnapshot {
    control_ready: bool,
    priority_ready: bool,
    reinjection_ready: bool,
    data_ready: bool,
}

impl ReliablePathCommandQueueSnapshot {
    fn queue_ready(self, lane: TrafficClass) -> bool {
        if lane == TrafficClass::Control {
            self.control_ready
        } else if reliable_path_frame_uses_priority_queue(lane) {
            self.priority_ready
        } else {
            self.data_ready
        }
    }

    pub(in crate::runtime) fn can_enqueue_lane(self, lane: TrafficClass) -> bool {
        self.queue_ready(lane)
    }

    pub(in crate::runtime) fn can_enqueue_frame(self, frame: &Frame, lane: TrafficClass) -> bool {
        let effective_lane = reliable_path_effective_frame_lane(frame, lane);
        self.queue_ready(effective_lane)
    }

    pub(in crate::runtime) fn can_enqueue_stream_ordered_frame(self) -> bool {
        self.can_enqueue_lane(reliable_path_stream_ordered_queue_lane())
    }

    /// One slot admits one repair command. Product byte limits and the
    /// final native reservation are checked independently.
    pub(in crate::runtime) fn has_reinjection_slot(self) -> bool {
        self.reinjection_ready
    }
}

/// A carrier-owned terminal transaction for accepted Product state. It is
/// intentionally separate from bounded work: queue pressure must not leak a
/// peer binding or its local actor entry. The carrier's accepted stream and
/// datagram-flow limits bound outstanding retirements.
#[derive(Debug, Clone)]
enum ReliablePathRetirementCommand {
    RetireAcceptedStream {
        stream_id: StreamId,
        attachment: Option<Arc<ReliablePathAttachmentFence>>,
    },
    ResetAcceptedStream {
        stream_id: StreamId,
        reason: ResetReason,
    },
    RetireDatagramAttachment(u64),
    RetireServerDatagramFlow {
        flow_id: DatagramFlowId,
        _fence: Arc<ReliablePathDatagramRetirementFence>,
    },
}

/// One attachment's lifetime, retained by every reservation and queued
/// command from that attempt. Unlike a bounded ID cache, the fence cannot expire
/// while an older reservation still owns work. Logical terminal state is separate.
#[derive(Debug)]
struct ReliablePathAttachmentFence {
    stream_id: StreamId,
    retired: AtomicBool,
    logical: Arc<StreamLifetime>,
}

impl ReliablePathAttachmentFence {
    fn is_retired(&self) -> bool {
        self.retired.load(Ordering::Acquire) || self.logical.closed.load(Ordering::Acquire)
    }
}

/// A terminal action can overtake any number of bounded commands on
/// this carrier. The last sender, reservation or queued frame releases
/// the identity. Attachment-local detach never sets this bit.
#[derive(Debug)]
struct StreamLifetime {
    stream_id: StreamId,
    closed: AtomicBool,
    owner: Weak<ReliablePathCommandQueueMetrics>,
}

impl Drop for StreamLifetime {
    fn drop(&mut self) {
        let Some(owner) = self.owner.upgrade() else {
            return;
        };
        let mut live = owner.streams.lock().expect("carrier stream lifetime lock");
        if live
            .get(&self.stream_id)
            .is_some_and(|entry| std::ptr::eq(entry.as_ptr(), self))
        {
            live.remove(&self.stream_id);
        }
    }
}

/// Per-flow admission fence shared by queue reservations and the authoritative
/// server-side retirement command. The registry retains only weak entries, so
/// its size is bounded by outstanding queue reservations and retirement work.
#[derive(Debug)]
struct ReliablePathDatagramRetirementFence {
    flow_id: DatagramFlowId,
    owner: Weak<ReliablePathCommandQueueMetrics>,
    retired: AtomicBool,
}

impl Drop for ReliablePathDatagramRetirementFence {
    fn drop(&mut self) {
        let Some(owner) = self.owner.upgrade() else {
            return;
        };
        let mut retirements = owner
            .datagram_retirements
            .lock()
            .expect("reliable path datagram retirement lock");
        if retirements
            .get(&self.flow_id)
            .is_some_and(|retirement| retirement.upgrade().is_none())
        {
            retirements.remove(&self.flow_id);
        }
    }
}

/// Weak identity for this exact priority queue. No carrier/attachment/native
/// owner or payload is retained while the response owner has no pending wait.
#[derive(Clone)]
pub(in crate::runtime) struct ServerDatagramPriorityQueue {
    queue: mpsc::WeakSender<QueuedReliablePathCommand>,
    // Exactly one priority channel is constructed for each metrics allocation.
    // Holding Weak prevents allocation ABA without retaining native fields.
    identity: Weak<ReliablePathCommandQueueMetrics>,
}

impl std::fmt::Debug for ServerDatagramPriorityQueue {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ServerDatagramPriorityQueue")
            .field("identity", &self.identity.as_ptr())
            .finish_non_exhaustive()
    }
}
impl PartialEq for ServerDatagramPriorityQueue {
    fn eq(&self, other: &Self) -> bool {
        self.same_queue(other)
    }
}
impl Eq for ServerDatagramPriorityQueue {}
impl std::hash::Hash for ServerDatagramPriorityQueue {
    fn hash<H: std::hash::Hasher>(&self, state: &mut H) {
        std::ptr::hash(self.identity.as_ptr(), state);
    }
}

// A Tokio reservation may already own the semaphore grant while its
// future is still pending. On cancellation the channel releases its
// grant before ordinary admission waiters get this notification.
struct CapacityReturn(Option<Weak<ReliablePathCommandQueueMetrics>>);

impl Drop for CapacityReturn {
    fn drop(&mut self) {
        if let Some(metrics) = self.0.take().and_then(|owner| owner.upgrade()) {
            metrics.capacity_released.notify_waiters();
        }
    }
}

pub(in crate::runtime) struct ServerDatagramPrioritySlot {
    // Drop order matters on refusal and cancellation.
    permit: mpsc::OwnedPermit<QueuedReliablePathCommand>,
    returned: CapacityReturn,
}

impl ServerDatagramPriorityQueue {
    pub(in crate::runtime) fn same_queue(&self, other: &Self) -> bool {
        Weak::ptr_eq(&self.identity, &other.identity)
    }

    /// One native semaphore wait per exact queue within the response owner.
    /// Owner cancellation must drop this future/ready slot when demand or its
    /// last live source disappears. The future owns only the raw mpsc sender.
    pub(in crate::runtime) async fn reserve(
        self,
    ) -> Result<ServerDatagramPrioritySlot, RuntimeError> {
        let queue = self
            .queue
            .upgrade()
            .ok_or(RuntimeError::ReliablePathSessionClosed)?;
        let returned = CapacityReturn(Some(self.identity));
        let permit = queue
            .reserve_owned()
            .await
            .map_err(|_| RuntimeError::ReliablePathSessionClosed)?;
        Ok(ServerDatagramPrioritySlot { permit, returned })
    }
}

/// One application cursor on one physical feedback queue. Ordinary
/// publication borrows an immediately available slot. Only pressure
/// creates a waiter, and only its owner needs a wake on assignment.
#[derive(Default)]
pub(in crate::runtime) struct FeedbackTurn {
    ready: std::sync::OnceLock<Arc<FeedbackReady>>,
    pending: Option<PendingFeedbackTurn>,
}

#[derive(Default)]
struct FeedbackReady(VersionedNotify);

impl futures::task::ArcWake for FeedbackReady {
    fn wake_by_ref(ready: &Arc<Self>) {
        ready.0.notify_waiters();
    }
}

type FeedbackSlot = mpsc::OwnedPermit<QueuedReliablePathCommand>;

struct PendingFeedbackTurn {
    // Drop the permit or its open reservation before waking raw slot waiters.
    claim: std::pin::Pin<Box<dyn Future<Output = Option<FeedbackSlot>> + Send + Sync>>,
    returned: CapacityReturn,
}

impl FeedbackTurn {
    pub(in crate::runtime) fn ready(&self) -> VersionedNotify {
        self.ready.get_or_init(Arc::default).0.clone()
    }

    pub(in crate::runtime) fn cancel(&mut self) {
        self.pending = None;
    }

    /// The cursor supplies the next frame when the permit is collected.
    /// No copy of an earlier ACK or superseded receive grant is retained.
    pub(in crate::runtime) fn publish(
        &mut self,
        commands: &ReliablePathCommandSender,
        frame: Frame,
    ) -> bool {
        debug_assert!(matches!(
            frame,
            Frame::StreamAck { .. }
                | Frame::StreamMaxData { .. }
                | Frame::StreamFeedbackReceipt { .. }
        ));
        let bind = |slot| {
            commands
                .bind_frame_permit(
                    frame,
                    TrafficClass::Control,
                    TrafficClass::Control,
                    "feedback",
                    slot,
                )
                .map(|p| p.commit())
                .is_ok()
        };
        if self.pending.is_none() {
            match commands.feedback.try_reserve() {
                Ok(permit) => return bind(FrameQueuePermit::Borrowed(permit)),
                Err(mpsc::error::TrySendError::Closed(_)) => return false,
                Err(mpsc::error::TrySendError::Full(_)) => {}
            }
            let sender = commands.feedback.clone();
            self.pending = Some(PendingFeedbackTurn {
                // Register one FIFO wait even if this caller has used up
                // its task budget. No loop, data work or await under a lock.
                claim: Box::pin(tokio::task::coop::unconstrained(async move {
                    sender.reserve_owned().await.ok()
                })),
                returned: CapacityReturn(Some(Arc::downgrade(&commands.metrics))),
            });
        }
        let wait = self.pending.as_mut().expect("registered feedback turn");
        let wake = futures::task::waker_ref(self.ready.get_or_init(Arc::default));
        let Poll::Ready(slot) = wait.claim.as_mut().poll(&mut Context::from_waker(&wake)) else {
            return false;
        };
        let Some(slot) = slot else {
            self.pending = None;
            return false;
        };
        if !slot.same_channel_as_sender(&commands.feedback) {
            drop(slot);
            self.pending = None;
            return false;
        }
        let accepted = bind(FrameQueuePermit::Owned(slot));
        if accepted {
            wait.returned.0 = None;
        }
        self.pending = None;
        accepted
    }
}

enum FrameQueuePermit<'a> {
    Borrowed(mpsc::Permit<'a, QueuedReliablePathCommand>),
    Owned(mpsc::OwnedPermit<QueuedReliablePathCommand>),
}
impl FrameQueuePermit<'_> {
    fn send(self, command: QueuedReliablePathCommand) {
        match self {
            Self::Borrowed(permit) => permit.send(command),
            Self::Owned(permit) => {
                drop(permit.send(command));
            }
        }
    }
}

/// Holds queue capacity without publishing a frame. Response transactions use
/// this to make their metadata visible before the carrier can dequeue work.
pub(in crate::runtime) struct ReliablePathFrameReservation<'a> {
    permit: Option<FrameQueuePermit<'a>>,
    frame: Option<Frame>,
    datagram_retirement: Option<Arc<ReliablePathDatagramRetirementFence>>,
    accounted_bytes: Option<usize>,
    metrics: Arc<ReliablePathCommandQueueMetrics>,
    attachment: Option<Arc<ReliablePathAttachmentFence>>,
    #[cfg(feature = "lab-diagnostics")]
    lane: TrafficClass,
    effective_lane: TrafficClass,
    #[cfg(feature = "lab-diagnostics")]
    queue_name: &'static str,
}

impl ReliablePathFrameReservation<'_> {
    pub(in crate::runtime) fn commit(self) {
        self.commit_with_datagram_settlement(None);
    }

    pub(in crate::runtime) fn commit_server_datagram(
        self,
        expires_at: tokio::time::Instant,
        settlement: super::commands::ServerDatagramWriteGuard,
    ) {
        assert!(matches!(
            self.frame.as_ref(),
            Some(Frame::DatagramData { .. })
        ));
        self.commit_with_datagram_settlement(Some((expires_at, settlement)));
    }

    fn commit_with_datagram_settlement(
        mut self,
        settlement: Option<(
            tokio::time::Instant,
            super::commands::ServerDatagramWriteGuard,
        )>,
    ) {
        #[cfg(feature = "lab-diagnostics")]
        let frame_kind =
            reliable_path_frame_kind(self.frame.as_ref().expect("reserved reliable path frame"));
        #[cfg(feature = "lab-diagnostics")]
        let stream_id = reliable_path_frame_stream_id(
            self.frame.as_ref().expect("reserved reliable path frame"),
        )
        .unwrap_or(StreamId(0));
        let accounted_bytes = self
            .accounted_bytes
            .take()
            .expect("reserved reliable path byte ownership");
        let frame = self.frame.take().expect("reserved reliable path frame");
        let command = match settlement {
            Some((expires_at, settlement)) => ReliablePathCommand::SendServerDatagram {
                frame,
                expires_at,
                settlement,
            },
            None => ReliablePathCommand::SendFrame(frame),
        };
        self.permit
            .take()
            .expect("reserved reliable path queue permit")
            .send(
                QueuedReliablePathCommand::new(
                    command,
                    accounted_bytes,
                    self.metrics.clone(),
                    self.attachment.take(),
                )
                .with_frame_context(self.effective_lane, self.datagram_retirement.take()),
            );
        #[cfg(feature = "lab-diagnostics")]
        lab_diagnostic(
            "path_command_queue_send",
            format_args!(
                "queue={} frame_kind={} stream_id={} lane={:?} effective_lane={:?} pacing_bytes={} wait_ms=0 result=queued",
                self.queue_name,
                frame_kind,
                stream_id.0,
                self.lane,
                self.effective_lane,
                accounted_bytes,
            ),
        );
    }
}

impl Drop for ReliablePathFrameReservation<'_> {
    fn drop(&mut self) {
        if let Some(accounted_bytes) = self.accounted_bytes.take() {
            // Return the slot before a cancelled reservation wakes a retry.
            drop(self.permit.take());
            self.metrics.release_accounted_bytes(accounted_bytes as u64);
        }
    }
}

#[derive(Debug, Default)]
struct ReliablePathCommandQueueMetrics {
    peer_probe: Mutex<Option<super::proof::PeerProbeWindow>>,
    pending_bytes: AtomicU64,
    writer_pending_bytes: AtomicU64,
    writer_boundary: Arc<ReliableWriterBoundary>,
    /// Prepared-notice responsibilities resting on this writer alone. Kept
    /// beside its boundary: the writer reads both without any Product lock.
    prepared_marks: PreparedWriterMarks,
    /// Where the loop that owns these receivers stands (rule P).
    writer_loop: ReliableWriterLoopState,
    /// Exact capability for this exclusive FIFO, when supplied by its adapter.
    /// Absence means unavailable, never an empty native queue observation.
    has_native_commitment: AtomicBool,
    has_prepared_activity: AtomicBool,
    native_commitment: Mutex<Option<NativeOperationCommitment>>,
    native_custody_revision: std::sync::OnceLock<Arc<AtomicU64>>,
    /// Upper/lower 32 bits hold total and latency-sensitive live flows.
    flow_counts: AtomicU64,
    peer_service: TcpPeerServicePublication,
    capacity_released: VersionedNotify,
    tcp_capacity_probe: TcpCapacityProbeLeaseState,
    lifecycle: ReliablePathCarrierLifecycle,
    datagram_retirements: Mutex<HashMap<DatagramFlowId, Weak<ReliablePathDatagramRetirementFence>>>,
    streams: Mutex<HashMap<StreamId, Weak<StreamLifetime>>>,
    #[cfg(test)]
    last_accepted_open_stream: AtomicU64,
}

impl ReliablePathCommandQueueMetrics {
    /// The published epoch ends for good: drain, failure or retirement. This
    /// writer will not return to what it answered for alone, so queued source
    /// and recovery watch both go back to the siblings (`prepared::SOLE`, S2
    /// and W). End the epoch first, read the mark set second.
    fn invalidate_writer_boundary(&self) {
        self.writer_boundary.invalidate();
        self.prepared_marks.release_for_absent_writer();
    }
}

/// What rule P of `prepared::SOLE` knows about one physical writer loop.
#[derive(Debug, Default)]
struct ReliableWriterLoopState {
    // The loop's task is inside `recv_reliable_path_command`: it waits for its
    // own commands and dequeues a notice without waiting on anything else.
    // Written and read on that task only.
    receiving: AtomicBool,
    // The loop returned `Pending` outside that receive, or it ended: it is not
    // looking at its command queue. Raced against the mark set exactly as the
    // boundary generation is (`ReliableWriterBoundary`): the writer stores
    // this and THEN reads the set, an armer enrols and THEN reads this. Both
    // stores and both loads are `SeqCst`.
    suspended: AtomicBool,
}

/// Held by `recv_reliable_path_command` for as long as its future lives, so a
/// receive cancelled by a sibling `select!` arm stops counting at once.
struct ReliableWriterReceiving(Arc<ReliablePathCommandQueueMetrics>);

impl ReliableWriterReceiving {
    fn enter(receivers: &ReliablePathCommandReceivers) -> Self {
        let metrics = receivers.metrics.clone();
        metrics.writer_loop.receiving.store(true, Ordering::Relaxed);
        Self(metrics)
    }
}

impl Drop for ReliableWriterReceiving {
    fn drop(&mut self) {
        self.0.writer_loop.receiving.store(false, Ordering::Relaxed);
    }
}

/// Rule P of `prepared::SOLE` for one physical writer loop.
pub(in crate::runtime) struct ReliableWriterSuspension {
    metrics: Arc<ReliablePathCommandQueueMetrics>,
}

impl ReliableWriterSuspension {
    /// Drives one writer loop and decides, each time it returns `Pending`,
    /// whether the responsibilities resting on this writer alone may stay.
    ///
    /// They stay only when the loop is parked inside its own command receive
    /// with a ready epoch published: a queued notice is then dequeued and
    /// claimed without waiting on anything else. Any other `Pending` is a
    /// wait on other work (a socket, input routing, a timer, a cooperative
    /// yield) and re-offers every `SOLE` and `WATCH` enrolled here, whether
    /// or not an epoch is still published. The rule therefore does not depend
    /// on every await in a writer loop having withdrawn its epoch first: an
    /// await that did not is treated as what it is.
    ///
    /// A suspension outside the receive also marks the loop suspended until
    /// its next poll, and `writer_is_ready_for` refuses to let a new `SOLE`
    /// rest on it meanwhile. When the loop ends or is cancelled the mark
    /// stays set and everything enrolled is re-offered, so teardown after
    /// the loop needs no audit either.
    ///
    /// Cost: parked in the receive, one load, plus one more when something is
    /// enrolled. Suspended elsewhere, one `SeqCst` store and one load, and
    /// one store at the next poll.
    ///
    /// The loop is passed already pinned (`std::pin::pin!` at the call site,
    /// or a box), so guarding it adds one pointer and never a second copy of
    /// the loop's state. An `async fn` wrapper would store its argument and
    /// the future it awaits side by side, and these loops are the largest
    /// futures in the runtime.
    pub(in crate::runtime) fn guard<F: std::future::Future + Unpin>(
        self,
        future: F,
    ) -> GuardedWriterLoop<F> {
        GuardedWriterLoop {
            suspension: self,
            future,
        }
    }

    /// One stretch of a writer loop that goes on afterwards: the same rule at
    /// every `Pending`, and no release when `future` completes. Production
    /// loops run whole under `guard`; a test harness that drives one writer
    /// run at a time keeps the handle and guards each run with this.
    #[cfg(test)]
    pub(in crate::runtime) fn guard_stretch<'a, F>(
        &'a self,
        mut future: F,
    ) -> impl std::future::Future<Output = F::Output> + 'a
    where
        F: std::future::Future + Unpin + 'a,
    {
        std::future::poll_fn(move |context| {
            self.poll_stretch(std::pin::Pin::new(&mut future), context)
        })
    }

    fn poll_stretch<F: std::future::Future>(
        &self,
        future: std::pin::Pin<&mut F>,
        context: &mut Context<'_>,
    ) -> Poll<F::Output> {
        self.resume();
        let poll = future.poll(context);
        if poll.is_pending() {
            self.release_at_suspension();
        }
        poll
    }

    /// The loop runs again. Marks may rest on it until its next suspension;
    /// the flag is only ever set by this same task.
    fn resume(&self) {
        let suspended = &self.metrics.writer_loop.suspended;
        if suspended.load(Ordering::Relaxed) {
            suspended.store(false, Ordering::SeqCst);
        }
    }

    fn release_at_suspension(&self) {
        let state = &self.metrics.writer_loop;
        let marks = &self.metrics.prepared_marks;
        if state.receiving.load(Ordering::Relaxed) {
            // Parked for its own commands. Outside a ready epoch even that
            // wait claims nothing. The epoch ended earlier on this same task;
            // read the mark set, then the boundary.
            if marks.any_enrolled() && !self.metrics.writer_boundary.is_ready() {
                marks.release_for_absent_writer();
            }
            return;
        }
        // Waiting on other work: publish that first, read the mark set second.
        state.suspended.store(true, Ordering::SeqCst);
        marks.release_for_absent_writer();
    }

    /// The guarded loop ended or was cancelled: nothing polls these receivers
    /// from here on, whatever its teardown still does with them.
    fn end(&self) {
        self.metrics
            .writer_loop
            .suspended
            .store(true, Ordering::SeqCst);
        self.metrics.prepared_marks.release_for_absent_writer();
    }
}

impl Drop for ReliableWriterSuspension {
    fn drop(&mut self) {
        self.end();
    }
}

/// A writer loop running under rule P; see `ReliableWriterSuspension::guard`.
///
/// The loop ends when it completes, even if its caller keeps this value
/// alive while it waits on something else, or when this value is dropped
/// first. The handle is the first field, so it is dropped before the loop it
/// owns or points to: while the loop's own drop glue runs, the writer is
/// already marked suspended and refuses to let a new `SOLE` rest on it.
pub(in crate::runtime) struct GuardedWriterLoop<F> {
    suspension: ReliableWriterSuspension,
    future: F,
}

impl<F: std::future::Future + Unpin> std::future::Future for GuardedWriterLoop<F> {
    type Output = F::Output;

    fn poll(self: std::pin::Pin<&mut Self>, context: &mut Context<'_>) -> Poll<F::Output> {
        let this = self.get_mut();
        let poll = this
            .suspension
            .poll_stretch(std::pin::Pin::new(&mut this.future), context);
        if poll.is_ready() {
            this.suspension.end();
        }
        poll
    }
}

#[derive(Debug, Default)]
struct TcpCapacityProbeLeaseState {
    active: AtomicBool,
    #[cfg(test)]
    attempts: AtomicU8,
}

/// Internal synchronous hook for carrier-local state that must cross the
/// lifecycle's drain linearization point. Implementations must not re-enter
/// this command queue; the callback runs under the lifecycle transition lock.
pub(in crate::runtime::path) trait ReliablePathDrainObserver:
    Send + Sync
{
    fn begin_path_drain(&self);
}

/// One exact carrier-instance fence for new application work.
///
/// The lifecycle check after queue reservation is the admission boundary.
/// Work whose reservation crossed it before retirement remains owned by the
/// ordered queue and is drained; later work is rejected and can migrate.
#[derive(Debug)]
struct ReliablePathCarrierLifecycle {
    phase: AtomicU8,
    // This lock is also the transition lock. Publishing Draining and recording
    // its monotonic start are one transaction. The synchronous internal hook
    // first fences exact-carrier liveness; lock order is lifecycle -> owner,
    // and observers must never re-enter queue lifecycle while holding owner
    // state. Neither a competing failure nor a duplicate request can extend
    // the retirement budget.
    drain_state: Mutex<ReliablePathCarrierDrainState>,
    changed: Notify,
}

#[derive(Default)]
struct ReliablePathCarrierDrainState {
    started_at: Option<tokio::time::Instant>,
    observer: Option<Arc<dyn ReliablePathDrainObserver>>,
}

impl std::fmt::Debug for ReliablePathCarrierDrainState {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ReliablePathCarrierDrainState")
            .field("started_at", &self.started_at)
            .field("observer_registered", &self.observer.is_some())
            .finish()
    }
}

const RELIABLE_PATH_CARRIER_ACTIVE: u8 = 0;
const RELIABLE_PATH_CARRIER_DRAINING: u8 = 1;
const RELIABLE_PATH_CARRIER_TERMINAL_FAILED: u8 = 2;
const RELIABLE_PATH_CARRIER_TERMINAL_RETIRED: u8 = 3;

/// Sticky terminal classification for one exact fixed carrier output.
///
/// Input fan-in observes this independently from command-channel ownership so
/// it can freeze input admission, drain every frame accepted before terminal,
/// and publish one ordered fallback when the input producer cannot do so.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(in crate::runtime) enum ReliablePathCarrierTerminalCause {
    Failed,
    Retired,
}

impl ReliablePathCarrierTerminalCause {
    pub(in crate::runtime) fn into_error(self) -> RuntimeError {
        match self {
            Self::Failed => RuntimeError::ReliablePathSessionClosed,
            Self::Retired => RuntimeError::ReliablePathRetired,
        }
    }
}

impl Default for ReliablePathCarrierLifecycle {
    fn default() -> Self {
        Self {
            phase: AtomicU8::new(RELIABLE_PATH_CARRIER_ACTIVE),
            drain_state: Mutex::new(ReliablePathCarrierDrainState::default()),
            changed: Notify::new(),
        }
    }
}

impl ReliablePathCarrierLifecycle {
    fn is_active(&self) -> bool {
        self.phase.load(Ordering::Acquire) == RELIABLE_PATH_CARRIER_ACTIVE
    }

    /// The queue reservation is the admission linearization point. Active
    /// carriers accept every command, planned drains retain only settlement
    /// and control, and terminal carriers accept no new work of either kind.
    fn admits_new_command(&self, requires_product_admission: bool) -> bool {
        match self.phase.load(Ordering::Acquire) {
            RELIABLE_PATH_CARRIER_ACTIVE => true,
            RELIABLE_PATH_CARRIER_DRAINING => !requires_product_admission,
            RELIABLE_PATH_CARRIER_TERMINAL_FAILED | RELIABLE_PATH_CARRIER_TERMINAL_RETIRED => false,
            _ => false,
        }
    }

    fn begin_drain(&self) {
        let mut drain_state = self
            .drain_state
            .lock()
            .expect("reliable path carrier lifecycle transition lock");
        if self.phase.load(Ordering::Acquire) == RELIABLE_PATH_CARRIER_ACTIVE {
            if let Some(observer) = &drain_state.observer {
                observer.begin_path_drain();
            }
            drain_state.started_at = Some(tokio::time::Instant::now());
            self.phase
                .store(RELIABLE_PATH_CARRIER_DRAINING, Ordering::Release);
            self.changed.notify_waiters();
        }
    }

    fn drain_started_at(&self) -> Option<tokio::time::Instant> {
        self.drain_state
            .lock()
            .expect("reliable path carrier lifecycle transition lock")
            .started_at
    }

    fn bind_drain_observer(&self, observer: Arc<dyn ReliablePathDrainObserver>) {
        let mut drain_state = self
            .drain_state
            .lock()
            .expect("reliable path carrier lifecycle transition lock");
        drain_state.observer = Some(observer.clone());
        if drain_state.started_at.is_some() {
            observer.begin_path_drain();
        }
    }

    fn is_terminal(&self) -> bool {
        self.phase.load(Ordering::Acquire) >= RELIABLE_PATH_CARRIER_TERMINAL_FAILED
    }

    fn terminal_cause(&self) -> Option<ReliablePathCarrierTerminalCause> {
        match self.phase.load(Ordering::Acquire) {
            RELIABLE_PATH_CARRIER_TERMINAL_FAILED => Some(ReliablePathCarrierTerminalCause::Failed),
            RELIABLE_PATH_CARRIER_TERMINAL_RETIRED => {
                Some(ReliablePathCarrierTerminalCause::Retired)
            }
            _ => None,
        }
    }

    fn finish_failed(&self) {
        let _transition = self
            .drain_state
            .lock()
            .expect("reliable path carrier lifecycle transition lock");
        if self.phase.load(Ordering::Acquire) < RELIABLE_PATH_CARRIER_TERMINAL_FAILED {
            self.phase
                .store(RELIABLE_PATH_CARRIER_TERMINAL_FAILED, Ordering::Release);
            self.changed.notify_waiters();
        }
    }

    fn finish_planned_retirement(&self) -> bool {
        let _transition = self
            .drain_state
            .lock()
            .expect("reliable path carrier lifecycle transition lock");
        let finished = self.phase.load(Ordering::Acquire) == RELIABLE_PATH_CARRIER_DRAINING;
        if finished {
            self.phase
                .store(RELIABLE_PATH_CARRIER_TERMINAL_RETIRED, Ordering::Release);
            self.changed.notify_waiters();
        }
        finished
    }

    async fn wait_for_drain(&self) {
        loop {
            let changed = self.changed.notified();
            tokio::pin!(changed);
            changed.as_mut().enable();
            if !self.is_active() {
                return;
            }
            changed.await;
        }
    }

    async fn wait_for_terminal(&self) -> ReliablePathCarrierTerminalCause {
        loop {
            let changed = self.changed.notified();
            tokio::pin!(changed);
            changed.as_mut().enable();
            if let Some(cause) = self.terminal_cause() {
                return cause;
            }
            changed.await;
        }
    }
}

#[derive(Clone)]
pub(in crate::runtime) struct ReliablePathDrainSignal {
    metrics: Arc<ReliablePathCommandQueueMetrics>,
}

impl ReliablePathDrainSignal {
    pub(in crate::runtime) async fn wait(&self) {
        self.metrics.lifecycle.wait_for_drain().await;
    }

    pub(in crate::runtime) fn is_terminal(&self) -> bool {
        self.metrics.lifecycle.is_terminal()
    }

    /// Monotonic start of this exact carrier's first planned drain request.
    /// Direct native failure has no drain start, and repeated requests retain
    /// the original value.
    pub(in crate::runtime) fn drain_started_at(&self) -> Option<tokio::time::Instant> {
        self.metrics.lifecycle.drain_started_at()
    }

    pub(in crate::runtime) fn drain_deadline(
        &self,
        retention_timeout: Duration,
    ) -> Option<tokio::time::Instant> {
        self.drain_started_at()
            .map(|started_at| started_at + retention_timeout)
    }

    /// Waits for the first planned drain and then for its absolute,
    /// non-restarting retention ceiling. Direct terminal failure never creates
    /// a planned-drain deadline.
    pub(in crate::runtime) async fn wait_for_drain_deadline(&self, retention_timeout: Duration) {
        self.wait().await;
        match self.drain_deadline(retention_timeout) {
            Some(deadline) => tokio::time::sleep_until(deadline).await,
            None => std::future::pending::<()>().await,
        }
    }
}

/// Cloneable exact-carrier terminal observer retained by an attachment's input
/// forwarder after the carrier command owner itself has gone away.
#[derive(Debug, Clone)]
pub(in crate::runtime) struct ReliablePathCarrierTerminalSignal {
    metrics: Arc<ReliablePathCommandQueueMetrics>,
}

impl ReliablePathCarrierTerminalSignal {
    pub(in crate::runtime) fn cause(&self) -> Option<ReliablePathCarrierTerminalCause> {
        self.metrics.lifecycle.terminal_cause()
    }

    pub(in crate::runtime) async fn wait(&self) -> ReliablePathCarrierTerminalCause {
        self.metrics.lifecycle.wait_for_terminal().await
    }
}

#[derive(Debug)]
pub(in crate::runtime) struct TcpCapacityProbeLease {
    state: Arc<ReliablePathCommandQueueMetrics>,
}

impl Drop for TcpCapacityProbeLease {
    fn drop(&mut self) {
        self.state
            .tcp_capacity_probe
            .active
            .store(false, Ordering::Release);
        self.state.capacity_released.notify_waiters();
    }
}

struct QueuedReliablePathCommand {
    command: Option<ReliablePathCommand>,
    // The channel selects the MPP writer. Native stream priority needs
    // the class of the admitted payload even on the separate repair FIFO.
    frame_class: Option<TrafficClass>,
    accounted_bytes: usize,
    metrics: Arc<ReliablePathCommandQueueMetrics>,
    datagram_retirement: Option<Arc<ReliablePathDatagramRetirementFence>>,
    attachment: Option<Arc<ReliablePathAttachmentFence>>,
}

impl QueuedReliablePathCommand {
    fn new(
        command: ReliablePathCommand,
        accounted_bytes: usize,
        metrics: Arc<ReliablePathCommandQueueMetrics>,
        attachment: Option<Arc<ReliablePathAttachmentFence>>,
    ) -> Self {
        let attachment = attachment.or_else(|| {
            reliable_path_command_stream_id(&command).map(|id| metrics.stream_attachment(id))
        });
        Self {
            command: Some(command),
            frame_class: None,
            accounted_bytes,
            metrics,
            datagram_retirement: None,
            attachment,
        }
    }

    fn with_frame_context(
        mut self,
        class: TrafficClass,
        retirement: Option<Arc<ReliablePathDatagramRetirementFence>>,
    ) -> Self {
        self.frame_class = Some(class);
        self.datagram_retirement = retirement;
        self
    }

    fn retired_server_datagram_work(&self) -> bool {
        self.datagram_retirement
            .as_ref()
            .is_some_and(|retirement| retirement.retired.load(Ordering::Acquire))
    }

    fn retired_attachment_work(&self) -> bool {
        // These commands terminate the logical stream even when its original
        // attachment has already retired. Attachment-local retirement uses the
        // separate carrier-owned lane and never creates one of these envelopes.
        if matches!(
            self.command(),
            ReliablePathCommand::CloseStream(_) | ReliablePathCommand::ResetAndCloseStream { .. }
        ) {
            return false;
        }
        self.attachment
            .as_ref()
            .is_some_and(|attachment| attachment.is_retired())
    }

    fn into_parts(mut self) -> (ReliablePathCommand, usize) {
        // Dequeue transfers the byte charge to the receiver. It remains visible
        // until the writer hands the command to carrier/product accounting.
        let accounted_bytes = self.accounted_bytes;
        self.accounted_bytes = 0;
        (
            self.command.take().expect("queued reliable path command"),
            accounted_bytes,
        )
    }

    fn command(&self) -> &ReliablePathCommand {
        self.command.as_ref().expect("queued reliable path command")
    }

    fn into_rejected_command(mut self) -> ReliablePathCommand {
        if self.accounted_bytes > 0 {
            self.metrics
                .release_accounted_bytes(self.accounted_bytes as u64);
        }
        self.accounted_bytes = 0;
        self.command.take().expect("queued reliable path command")
    }
}

impl Drop for QueuedReliablePathCommand {
    fn drop(&mut self) {
        if self.accounted_bytes > 0
            || matches!(&self.command,Some(ReliablePathCommand::SendFrame(frame)) if reliable_path_effective_frame_lane(frame, TrafficClass::Throughput)==TrafficClass::Control)
        {
            self.metrics
                .release_accounted_bytes(self.accounted_bytes as u64);
        }
    }
}

impl ReliablePathCommandQueueMetrics {
    // Bind once on each real attachment. Unbound control users take
    // the same lifetime when they reserve work for a stream.
    fn stream_attachment(
        self: &Arc<Self>,
        stream_id: StreamId,
    ) -> Arc<ReliablePathAttachmentFence> {
        let mut live = self.streams.lock().expect("carrier stream lifetime lock");
        let logical = live
            .get(&stream_id)
            .and_then(Weak::upgrade)
            .unwrap_or_else(|| {
                let logical = Arc::new(StreamLifetime {
                    stream_id,
                    closed: AtomicBool::new(false),
                    owner: Arc::downgrade(self),
                });
                live.insert(stream_id, Arc::downgrade(&logical));
                logical
            });
        drop(live);
        Arc::new(ReliablePathAttachmentFence {
            stream_id,
            retired: AtomicBool::new(false),
            logical,
        })
    }

    fn close_logical_stream(&self, stream_id: StreamId) {
        let lifetime = self
            .streams
            .lock()
            .expect("carrier stream lifetime lock")
            .get(&stream_id)
            .and_then(Weak::upgrade);
        if let Some(lifetime) = lifetime {
            lifetime.closed.store(true, Ordering::Release);
        }
    }

    fn datagram_retirement_fence(
        self: &Arc<Self>,
        flow_id: DatagramFlowId,
    ) -> Arc<ReliablePathDatagramRetirementFence> {
        let mut retirements = self
            .datagram_retirements
            .lock()
            .expect("reliable path datagram retirement lock");
        if let Some(retirement) = retirements.get(&flow_id).and_then(Weak::upgrade) {
            return retirement;
        }
        let retirement = Arc::new(ReliablePathDatagramRetirementFence {
            flow_id,
            owner: Arc::downgrade(self),
            retired: AtomicBool::new(false),
        });
        retirements.insert(flow_id, Arc::downgrade(&retirement));
        retirement
    }

    fn admit_datagram_frame(
        self: &Arc<Self>,
        frame: &Frame,
    ) -> Result<Option<Arc<ReliablePathDatagramRetirementFence>>, RuntimeError> {
        let Some(flow_id) = reliable_path_retirable_datagram_flow_id(frame) else {
            return Ok(None);
        };
        let retirement = self.datagram_retirement_fence(flow_id);
        if retirement.retired.load(Ordering::Acquire) {
            return Err(RuntimeError::ReliablePathRetired);
        }
        Ok(Some(retirement))
    }

    fn retire_datagram_flow(
        self: &Arc<Self>,
        flow_id: DatagramFlowId,
    ) -> Arc<ReliablePathDatagramRetirementFence> {
        let retirement = self.datagram_retirement_fence(flow_id);
        retirement.retired.store(true, Ordering::Release);
        retirement
    }

    fn update_flow_counts(&self, update: impl Fn(u32, u32) -> (u32, u32)) {
        let _ = self
            .flow_counts
            .fetch_update(Ordering::AcqRel, Ordering::Acquire, |current| {
                let active = (current >> 32) as u32;
                let latency = current as u32;
                let (active, latency) = update(active, latency);
                Some((u64::from(active) << 32) | u64::from(latency.min(active)))
            });
        self.capacity_released.notify_waiters();
    }

    fn register_flow(&self, lane: TrafficClass) {
        self.update_flow_counts(|active, latency| {
            (
                active.saturating_add(1),
                latency.saturating_add(u32::from(lane.is_latency_sensitive())),
            )
        });
    }

    fn release_flow(&self, lane: TrafficClass) {
        self.update_flow_counts(|active, latency| {
            (
                active.saturating_sub(1),
                latency.saturating_sub(u32::from(lane.is_latency_sensitive())),
            )
        });
    }

    fn change_flow_lane(&self, previous: TrafficClass, lane: TrafficClass) {
        self.update_flow_counts(|active, latency| {
            let latency = match (previous.is_latency_sensitive(), lane.is_latency_sensitive()) {
                (true, false) => latency.saturating_sub(1),
                (false, true) => latency.saturating_add(1),
                _ => latency,
            };
            (active, latency)
        });
    }

    fn flow_counts(&self) -> (u32, u32) {
        let counts = self.flow_counts.load(Ordering::Acquire);
        ((counts >> 32) as u32, counts as u32)
    }

    fn add_pending_bytes(&self, bytes: usize) {
        self.pending_bytes.fetch_add(bytes as u64, Ordering::AcqRel);
    }

    fn release_accounted_bytes(&self, pending_bytes: u64) {
        if pending_bytes > 0 {
            let _ =
                self.pending_bytes
                    .fetch_update(Ordering::Relaxed, Ordering::Relaxed, |current| {
                        Some(current.saturating_sub(pending_bytes))
                    });
        }
        self.capacity_released.notify_waiters();
    }

    fn add_writer_pending_bytes(&self, bytes: u64) {
        self.writer_pending_bytes
            .fetch_add(bytes, Ordering::Relaxed);
    }

    fn release_writer_pending_bytes(&self, bytes: u64) {
        if bytes > 0 {
            let _ = self.writer_pending_bytes.fetch_update(
                Ordering::Relaxed,
                Ordering::Relaxed,
                |current| Some(current.saturating_sub(bytes)),
            );
        }
    }

    #[cfg_attr(not(any(test, feature = "lab-diagnostics")), allow(dead_code))]
    fn pending_bytes(&self) -> u64 {
        self.pending_bytes.load(Ordering::Relaxed)
    }

    #[cfg(test)]
    fn writer_pending_bytes(&self) -> u64 {
        self.writer_pending_bytes.load(Ordering::Relaxed)
    }

    #[cfg(test)]
    fn try_reserve_tcp_capacity_probe(
        self: &Arc<Self>,
    ) -> Result<TcpCapacityProbeLease, RuntimeError> {
        if self
            .tcp_capacity_probe
            .active
            .compare_exchange(false, true, Ordering::AcqRel, Ordering::Acquire)
            .is_err()
        {
            return Err(RuntimeError::SenderServiceBlocked);
        }
        let attempt = self.tcp_capacity_probe.attempts.fetch_update(
            Ordering::AcqRel,
            Ordering::Acquire,
            |attempts| (attempts == 0).then_some(1),
        );
        if attempt.is_err() {
            self.tcp_capacity_probe
                .active
                .store(false, Ordering::Release);
            return Err(RuntimeError::SenderServiceBlocked);
        }
        Ok(TcpCapacityProbeLease {
            state: Arc::clone(self),
        })
    }
}

fn tcp_peer_service_only_sent_advanced(
    cached: TcpPeerServiceValue,
    instance: CarrierPathInstanceId,
    snapshot: Option<super::tcp::peer_service::TcpPeerServiceSnapshot>,
    custody: super::custody::CarrierCustody,
) -> bool {
    let Some((cached_instance, cached_snapshot, cached_custody)) = cached else {
        return false;
    };
    if cached_instance != instance {
        return false;
    }
    if custody.sent_bytes < cached_custody.sent_bytes {
        return false;
    }
    if (cached_custody.sent_bytes > cached_custody.delivered_bytes)
        != (custody.sent_bytes > custody.delivered_bytes)
    {
        return false;
    }
    let normalized_custody = super::custody::CarrierCustody {
        sent_bytes: cached_custody.sent_bytes,
        ..custody
    };
    if normalized_custody != cached_custody {
        return false;
    }
    match (cached_snapshot, snapshot) {
        (None, None) => true,
        (Some(prev), Some(next)) => {
            prev.outstanding_bytes
                == cached_custody
                    .sent_bytes
                    .saturating_sub(cached_custody.delivered_bytes)
                && prev.rate_bps == next.rate_bps
                && prev.app_limited == next.app_limited
                && prev.sustained == next.sustained
                && prev.rate_observed_at == next.rate_observed_at
                && next.outstanding_bytes
                    == custody.sent_bytes.saturating_sub(custody.delivered_bytes)
        }
        _ => false,
    }
}

/// Both sides of the command channel refer to the same physical writer.
/// Keep the cold custody record and its hot projections in a single publication.
/// Only the sent cursor can advance independently, while work stays outstanding.
#[derive(Debug)]
struct TcpPeerServicePublication {
    cached: RwLock<TcpPeerServiceValue>,
    #[cfg(test)]
    changed: watch::Sender<()>,
    changed_notify: Arc<Notify>,
    epoch: Instant,
    version: AtomicU64,
    instance: AtomicU64,
    sent: AtomicU64,
    delivered: AtomicU64,
    rate_bits: AtomicU64,
    rate_observed_at_nanos: AtomicU64,
    app_limited: AtomicBool,
    sustained: AtomicBool,
}

impl Default for TcpPeerServicePublication {
    fn default() -> Self {
        Self {
            cached: RwLock::new(None),
            #[cfg(test)]
            changed: watch::Sender::new(()),
            changed_notify: Arc::new(Notify::new()),
            epoch: Instant::now(),
            version: AtomicU64::new(0),
            instance: AtomicU64::new(0),
            sent: AtomicU64::new(0),
            delivered: AtomicU64::new(0),
            rate_bits: AtomicU64::new(0),
            rate_observed_at_nanos: AtomicU64::new(0),
            app_limited: AtomicBool::new(false),
            sustained: AtomicBool::new(false),
        }
    }
}

impl TcpPeerServicePublication {
    fn publish(
        &self,
        id: CarrierPathInstanceId,
        snapshot: Option<super::tcp::peer_service::TcpPeerServiceSnapshot>,
        custody: super::custody::CarrierCustody,
    ) {
        let next = Some((id, snapshot, custody));
        {
            let cache = self.cached.read().expect("tcp peer service cache");
            if *cache == next || tcp_peer_service_only_sent_advanced(*cache, id, snapshot, custody)
            {
                self.sent.store(custody.sent_bytes, Ordering::Release);
                return;
            }
        }

        let valid_snapshot = snapshot.filter(|s| {
            s.outstanding_bytes == custody.sent_bytes.saturating_sub(custody.delivered_bytes)
                && s.rate_bps.is_finite()
                && s.rate_bps > 0.0
        });
        let rate_bits = valid_snapshot.map_or(0, |s| s.rate_bps.to_bits());
        // Store nanoseconds relative to `self.epoch` (+1 sentinel) for exact
        // lock-free `Instant` round-tripping; backdated synthetic test instants
        // store 0 and fall back cleanly to `self.observe()`.
        let rate_observed_at_nanos = valid_snapshot
            .and_then(|s| s.rate_observed_at.checked_duration_since(self.epoch))
            .and_then(|d| u64::try_from(d.as_nanos()).ok())
            .and_then(|n| n.checked_add(1))
            .unwrap_or(0);
        {
            let mut cache = self.cached.write().expect("tcp peer service cache");
            let previous = self.version.load(Ordering::Relaxed);
            // Readers observing any new field must also see the odd version
            // or the complete publication. Contention falls back to the lock.
            self.version
                .store(previous.wrapping_add(1), Ordering::Release);
            *cache = next;
            self.instance.store(id.as_u64(), Ordering::Release);
            self.sent.store(custody.sent_bytes, Ordering::Release);
            self.delivered
                .store(custody.delivered_bytes, Ordering::Release);
            self.rate_bits.store(rate_bits, Ordering::Release);
            self.rate_observed_at_nanos
                .store(rate_observed_at_nanos, Ordering::Release);
            self.app_limited
                .store(snapshot.is_some_and(|s| s.app_limited), Ordering::Release);
            self.sustained
                .store(snapshot.is_some_and(|s| s.sustained), Ordering::Release);
            self.version
                .store(previous.wrapping_add(2), Ordering::Release);
        }
        // A waiter subscribing after this notification sees the new version
        // when it rechecks the value sampled before its scheduling decision.
        #[cfg(test)]
        self.changed.send_replace(());
        self.changed_notify.notify_waiters();
    }

    fn observe(&self, id: CarrierPathInstanceId) -> TcpPeerServiceValue {
        let cache = self.cached.read().expect("tcp peer service cache");
        let (current, mut service, mut custody) = (*cache)?;
        if current != id {
            return None;
        }
        let sent = self.sent.load(Ordering::Acquire);
        if sent != custody.sent_bytes {
            // The silent update requires a synchronized service snapshot.
            if let Some(snapshot) = &mut service {
                snapshot.outstanding_bytes = sent.saturating_sub(custody.delivered_bytes);
            }
            custody.sent_bytes = sent;
        }
        Some((current, service, custody))
    }

    fn service(
        &self,
        id: CarrierPathInstanceId,
    ) -> Option<super::tcp::peer_service::TcpPeerServiceSnapshot> {
        let version = self.version.load(Ordering::Acquire);
        if version & 1 == 0 && self.instance.load(Ordering::Acquire) == id.as_u64() {
            let rate = self.rate_bits.load(Ordering::Acquire);
            let sent = self.sent.load(Ordering::Acquire);
            let delivered = self.delivered.load(Ordering::Acquire);
            let rate_observed_nanos = self.rate_observed_at_nanos.load(Ordering::Acquire);
            let app_limited = self.app_limited.load(Ordering::Acquire);
            let sustained = self.sustained.load(Ordering::Acquire);
            if rate != 0
                && rate_observed_nanos != 0
                && self.version.load(Ordering::Acquire) == version
            {
                return Some(super::tcp::peer_service::TcpPeerServiceSnapshot {
                    rate_bps: f64::from_bits(rate),
                    outstanding_bytes: sent.saturating_sub(delivered),
                    app_limited,
                    sustained,
                    rate_observed_at: self.epoch
                        + std::time::Duration::from_nanos(rate_observed_nanos - 1),
                });
            }
        }
        self.observe(id)?.1
    }

    fn position(&self, id: CarrierPathInstanceId) -> Option<u64> {
        let version = self.version.load(Ordering::Acquire);
        if version & 1 == 0 && self.instance.load(Ordering::Acquire) == id.as_u64() {
            let sent = self.sent.load(Ordering::Acquire);
            if self.version.load(Ordering::Acquire) == version {
                return Some(sent);
            }
        }
        self.observe(id).map(|(_, _, custody)| custody.sent_bytes)
    }
}

impl ReliablePathCommandReceivers {
    pub(in crate::runtime) fn publish_tcp_peer_service(
        &self,
        instance: CarrierPathInstanceId,
        snapshot: Option<super::tcp::peer_service::TcpPeerServiceSnapshot>,
        custody: super::custody::CarrierCustody,
    ) {
        self.metrics
            .peer_service
            .publish(instance, snapshot, custody);
    }

    pub(in crate::runtime) fn bind_native_commitment(
        &mut self,
        commitment: NativeOperationCommitment,
    ) -> Result<(), RuntimeError> {
        let mut current = self
            .metrics
            .native_commitment
            .lock()
            .expect("native commitment binding");
        if current.is_some() {
            return Err(RuntimeError::Protocol("native FIFO commitment bound twice"));
        }
        let custody_revision = commitment.custody_revision_handle();
        *current = Some(commitment);
        let _ = self.metrics.native_custody_revision.set(custody_revision);
        self.metrics
            .has_native_commitment
            .store(true, Ordering::Release);
        Ok(())
    }

    /// Moves the existing recovery queue to an independently polled native
    /// ordering domain. Only a single-stream attachment may use this split.
    /// Capacity, reservations and byte accounting are not duplicated.
    pub(in crate::runtime) fn take_repair_receiver(
        &mut self,
        stream_id: StreamId,
    ) -> ReliablePathRepairReceiver {
        let receiver = self.reinjection.take().expect("repair queue split once");
        let (closed, lifetime) = tokio::sync::watch::channel(false);
        self.repair_owner = Some((stream_id, closed));
        ReliablePathRepairReceiver {
            receiver,
            stream_id,
            lifetime,
        }
    }

    pub(in crate::runtime) fn path_drain_signal(&self) -> ReliablePathDrainSignal {
        ReliablePathDrainSignal {
            metrics: self.metrics.clone(),
        }
    }

    /// Binds the carrier-specific synchronous half of planned drain. The
    /// observer is installed once for the queue lifetime and must not re-enter
    /// queue lifecycle while invoked.
    pub(in crate::runtime::path) fn bind_path_drain_observer(
        &self,
        observer: Arc<dyn ReliablePathDrainObserver>,
    ) {
        self.metrics.lifecycle.bind_drain_observer(observer);
    }

    pub(in crate::runtime) fn terminal_signal(&self) -> ReliablePathCarrierTerminalSignal {
        ReliablePathCarrierTerminalSignal {
            metrics: self.metrics.clone(),
        }
    }

    /// Stops new admission while preserving every already reserved command.
    ///
    /// Tokio keeps a closed channel alive until outstanding permits resolve.
    /// `recv_reliable_path_command_during_drain` therefore remains the sole
    /// terminal test after this operation.
    pub(in crate::runtime) fn close_for_path_drain(&mut self) {
        if self.path_drain_phase.is_some() {
            return;
        }
        self.metrics.lifecycle.begin_drain();
        self.withdraw_writer_ready();
        // This writer serves no further claim. A recovery watch held by a
        // notice still queued here goes back too; the parked ones below
        // re-offer through their own drop.
        self.metrics.prepared_marks.release_for_absent_writer();
        self.prepared_waits.close();
        self.deferred_prepared.clear();
        self.refused = None;
        while self.prepared_waits.try_recv().is_ok() {}
        self.retirement.close();
        self.control.close();
        self.feedback.close();
        self.priority.close();
        if let Some(receiver) = &mut self.reinjection {
            receiver.close();
        }
        self.data.close();
        self.path_drain_phase = Some(ReliablePathCommandDrainPhase::Retirement);
    }

    /// Publishes the authoritative terminal reason only after ordered drain
    /// completed. A later receiver drop cannot overwrite planned retirement
    /// with generic carrier failure.
    pub(in crate::runtime) fn finish_planned_path_retirement(&self) -> bool {
        self.metrics.invalidate_writer_boundary();
        self.metrics.lifecycle.finish_planned_retirement()
    }

    /// Called by the physical writer only at an idle/imminent-action boundary.
    /// Metadata refusal does not end idleness. Borrow the one current capability
    /// synchronously; never retain this borrow across receiver I/O or await.
    pub(in crate::runtime) fn has_prepared_activity(&self) -> bool {
        self.metrics.has_prepared_activity.load(Ordering::Acquire)
    }

    fn current_turn(&self, instance: CarrierPathInstanceId) -> bool {
        self.writer_ready.as_ref().is_some_and(|guard| {
            let receipt = guard.receipt();
            receipt.instance() == instance && receipt.is_current()
        })
    }

    /// A native check belongs only to the initial selection at the
    /// matching writer boundary. A separately visited idle epoch does
    /// not establish that the socket still has room.
    pub(in crate::runtime) fn tcp_prepared_handoff(
        &mut self,
        work: PreparedOriginalWork,
        instance: CarrierPathInstanceId,
        verified: bool,
        mut can_handoff: impl FnMut() -> Result<bool, RuntimeError>,
    ) -> Result<Option<(PreparedOriginalWork, &ReliableWriterReadyGuard)>, RuntimeError> {
        let work = if (verified && self.current_turn(instance)) || can_handoff()? {
            work
        } else {
            let Some(work) =
                self.park_refused_prepared_work(work, || can_handoff().map(|ready| !ready))?
            else {
                return Ok(None);
            };
            work
        };
        Ok(self
            .writer_ready_boundary(instance)
            .map(|ready| (work, ready)))
    }

    pub(in crate::runtime) fn writer_ready_boundary(
        &mut self,
        instance: CarrierPathInstanceId,
    ) -> Option<&ReliableWriterReadyGuard> {
        if !self.metrics.lifecycle.is_active() {
            self.withdraw_writer_ready();
            return None;
        }
        if !self.current_turn(instance) {
            if self.metrics.writer_boundary.replaces_instance(instance) {
                // A new carrier incarnation takes over this queue. The old
                // one will not return to anything it answered for alone.
                drop(self.writer_ready.take());
                self.metrics.prepared_marks.release_for_absent_writer();
            } else {
                // A claim spent the previous epoch and its successor is
                // published here for the next queued notice: nothing is
                // released for that (S4).
                self.end_writer_turn_before_own_work();
            }
            self.writer_ready = self.metrics.writer_boundary.publish(instance);
        }
        if !self.metrics.lifecycle.is_active() {
            self.withdraw_writer_ready();
            return None;
        }
        self.writer_ready.as_ref()
    }

    /// Real work occupies the physical writer. Logical cancellation alone
    /// does not: another stream may still claim at this same idle boundary.
    ///
    /// S2 of `prepared::SOLE`: whatever this writer does next is not the
    /// notices queued on it, so every sole notice enrolled here goes back to
    /// its siblings. The epoch ends first and the mark set is read second;
    /// with nothing enrolled that read is one atomic load.
    pub(in crate::runtime) fn withdraw_writer_ready(&mut self) {
        drop(self.writer_ready.take());
        self.metrics.prepared_marks.release_for_turn_loss();
    }

    /// The writer turns to frames its own claims produced, or republishes
    /// after such a claim. A claim that spent the epoch has already released
    /// every sole notice queued here (S4 of `prepared::SOLE`). An epoch that
    /// is still published (a refused or busy claim left it current) ends
    /// here, and that is an ordinary turn loss.
    pub(in crate::runtime) fn end_writer_turn_before_own_work(&mut self) {
        let ended_published_epoch = self
            .writer_ready
            .take()
            .is_some_and(|guard| guard.try_consume());
        if ended_published_epoch {
            self.metrics.prepared_marks.release_for_turn_loss();
        }
    }

    /// Rule P handle for the loop that owns these receivers.
    pub(in crate::runtime) fn writer_suspension(&self) -> ReliableWriterSuspension {
        ReliableWriterSuspension {
            metrics: self.metrics.clone(),
        }
    }

    /// (`SOLE` entries, `WATCH` entries) enrolled on this writer.
    #[cfg(test)]
    pub(in crate::runtime) fn prepared_marks_for_test(&self) -> (usize, usize) {
        self.metrics.prepared_marks.enrolled_for_test()
    }

    fn take_queued_command(&self, command: QueuedReliablePathCommand) -> ReliablePathCommand {
        let (command, accounted_bytes) = command.into_parts();
        self.register_writer_pending_bytes(accounted_bytes);
        command
    }

    fn register_writer_pending_bytes(&self, bytes: usize) {
        self.dequeued_unreleased_bytes
            .fetch_add(bytes as u64, Ordering::Relaxed);
        self.metrics.add_writer_pending_bytes(bytes as u64);
    }

    /// Charges an already claimed frame handed directly to this writer, without
    /// a Data queue envelope. This is accounting, not admission or ownership:
    /// the caller must register each successful claim exactly once and release
    /// it through `release_pending_command_bytes` after the writer transaction.
    /// Receiver drop reconciles a cancelled or failed transaction's remainder.
    pub(in crate::runtime) fn register_claimed_writer_frame(&self, frame: &Frame) -> usize {
        let bytes = reliable_path_frame_pacing_bytes(frame);
        self.metrics.add_pending_bytes(bytes);
        self.register_writer_pending_bytes(bytes);
        bytes
    }

    fn take_live_queued_command(
        &mut self,
        queued: QueuedReliablePathCommand,
    ) -> Option<ReliablePathCommand> {
        // A parked or stale notice may never have a writer byte
        // receipt. An actual control transaction retains its normal
        // completion wake, including one with no pacing debt.
        if matches!(queued.command(), ReliablePathCommand::PreparedOriginal(_)) {
            self.metrics.capacity_released.notify_waiters();
        }
        if matches!(queued.command(), ReliablePathCommand::PreparedOriginal(_))
            && !self.metrics.lifecycle.is_active()
        {
            return None;
        }
        if queued.retired_server_datagram_work() || queued.retired_attachment_work() {
            // The flow-scoped retirement command overtakes bounded work. Drop
            // only older work carrying its exact fence; the envelope returns
            // its queue-byte charge and unrelated Product work remains live.
            return None;
        }
        if reliable_path_command_stream_id(queued.command())
            .is_some_and(|stream_id| self.closed_streams.contains(&stream_id))
        {
            // The envelope owns queue bytes until a writer accepts it, so
            // dropping the stale command reconciles the charge.
            return None;
        }
        let command = self.take_queued_command(queued);
        // An input or a later command within a write batch may reach this
        // queue without a published handoff. New work cannot take the place
        // of a previously refused notice. Control and repair still pass.
        if let ReliablePathCommand::PreparedOriginal(work) = command {
            // A just-completed permit wait can fill the only slot. Offer
            // that slot to older pending reservations before a winner
            // can publish its own successor.
            if !self.prepared_waits.is_empty() || !self.deferred_prepared.is_empty() {
                poll_ready_prepared_waits(self);
            }
            if let Some(waiting) = &mut self.refused
                && waiting.precedes(work.lane())
            {
                work.release_for_refusal();
                waiting.park(work);
                return None;
            }
            return Some(ReliablePathCommand::PreparedOriginal(work));
        }
        self.record_terminal_command(&command);
        Some(command)
    }

    fn record_terminal_command(&mut self, command: &ReliablePathCommand) {
        match command {
            ReliablePathCommand::ResetAndCloseStream { stream_id, .. }
            | ReliablePathCommand::CloseStream(stream_id) => {
                self.metrics.close_logical_stream(*stream_id);
                self.closed_streams.insert(*stream_id);
                self.notify_stream_closed(*stream_id);
            }
            _ => {}
        }
    }

    fn notify_stream_closed(&self, stream_id: StreamId) {
        if let Some((owner, closed)) = &self.repair_owner
            && owner == &stream_id
        {
            closed.send_replace(true);
        }
    }

    fn take_retirement_close(&mut self) -> Option<ReliablePathCommand> {
        let (stream_id, terminal) = self.pending_retirement_close.take()?;
        let command = ReliablePathCommand::CloseStream(stream_id);
        if terminal {
            // Legacy unbound owners have no attachment identity with which to
            // distinguish old queued work, so retain their existing fence.
            self.record_terminal_command(&command);
        } else {
            self.notify_stream_closed(stream_id);
        }
        Some(command)
    }

    pub(in crate::runtime) fn release_pending_command_bytes(&self, bytes: usize) {
        let requested_pending = bytes as u64;
        let previous_pending = self
            .dequeued_unreleased_bytes
            .fetch_update(Ordering::Relaxed, Ordering::Relaxed, |current| {
                Some(current.saturating_sub(requested_pending))
            })
            .expect("dequeued byte update always succeeds");
        self.metrics
            .release_writer_pending_bytes(previous_pending.min(requested_pending));
        self.metrics
            .release_accounted_bytes(previous_pending.min(requested_pending));
    }

    /// Input has its own synchronous command opportunity. The normal
    /// receive loop also publishes readiness, but continuous inbound traffic
    /// can select input first on every turn. Recheck only for waiting work.
    pub(in crate::runtime::path) fn resume_after_input(
        &mut self,
        instance: CarrierPathInstanceId,
        can_handoff: impl FnOnce() -> Result<bool, RuntimeError>,
    ) -> Result<(), RuntimeError> {
        if self
            .refused
            .as_ref()
            .is_some_and(|q| q.precedes(TrafficClass::Throughput))
            && can_handoff()?
        {
            self.writer_ready_boundary(instance);
        }
        Ok(())
    }

    fn refused_source(&mut self, priority: bool) -> Option<ReliablePathCommand> {
        let pending = self.refused.as_mut()?;
        let lane = if priority {
            &mut pending.priority
        } else {
            &mut pending.data
        };
        if lane.is_empty() {
            return None;
        }
        let receipt = self.writer_ready.as_ref()?.receipt();
        if !receipt.is_current() || !self.metrics.lifecycle.is_active() {
            return None;
        }
        while let Some(work) = lane.pop_front() {
            if !self.closed_streams.contains(&work.stream_id())
                && work.eligible_on(receipt.instance())
            {
                return Some(ReliablePathCommand::PreparedOriginal(work));
            }
        }
        None
    }

    /// The writer, not each blocked stream, owns the next physical wake.
    /// A Product-specific refusal still uses its own independently armed wait.
    pub(in crate::runtime) fn park_refused_prepared_work<E>(
        &mut self,
        work: PreparedOriginalWork,
        still_refused: impl FnOnce() -> Result<bool, E>,
    ) -> Result<Option<PreparedOriginalWork>, E> {
        work.release_for_refusal();
        self.withdraw_writer_ready();
        if !still_refused()? {
            return Ok(Some(work));
        }
        self.refused.get_or_insert_with(Default::default).park(work);
        Ok(None)
    }

    /// The actual writer yields this weak notice while its already armed
    /// owner wait is pending. Completion republishes in the original lane.
    pub(in crate::runtime) fn defer_prepared_work(
        &mut self,
        work: PreparedOriginalWork,
        wait: impl std::future::Future<Output = ()> + Send + 'static,
    ) {
        self.deferred_prepared
            .push(CooperativePreparedWait(work.after_wait(Box::pin(wait))));
    }

    #[cfg(feature = "lab-diagnostics")]
    pub(in crate::runtime) fn pending_bytes(&self) -> u64 {
        self.metrics.pending_bytes()
    }
}

/// The parent receiver remains the sole attachment terminal owner. Dropping
/// this split receiver releases queued envelopes, not a physical carrier.
pub(in crate::runtime) struct ReliablePathRepairReceiver {
    receiver: mpsc::Receiver<QueuedReliablePathCommand>,
    stream_id: StreamId,
    lifetime: tokio::sync::watch::Receiver<bool>,
}

pub(in crate::runtime) struct ReliablePathRepairWork {
    pub(in crate::runtime) class: TrafficClass,
    frame: Frame,
    bytes: usize,
    metrics: Arc<ReliablePathCommandQueueMetrics>,
}

impl ReliablePathRepairWork {
    pub(in crate::runtime) fn frame(&self) -> &Frame {
        &self.frame
    }
}

impl Drop for ReliablePathRepairWork {
    fn drop(&mut self) {
        self.metrics.release_writer_pending_bytes(self.bytes as u64);
        self.metrics.release_accounted_bytes(self.bytes as u64);
    }
}

impl ReliablePathRepairReceiver {
    pub(in crate::runtime) async fn recv(
        &mut self,
    ) -> Result<Option<ReliablePathRepairWork>, RuntimeError> {
        loop {
            if *self.lifetime.borrow() || self.lifetime.has_changed().is_err() {
                return Ok(None);
            }
            let queued = tokio::select! {
                biased;
                changed = self.lifetime.changed() => {
                    if changed.is_err() || *self.lifetime.borrow() {
                        return Ok(None);
                    }
                    continue;
                }
                queued = self.receiver.recv() => match queued {
                    Some(queued) => queued,
                    None => return Ok(None),
                },
            };
            let queued = repair_dequeued(&self.receiver, queued);
            if queued.retired_attachment_work() {
                continue;
            }
            let class = match (queued.command(), queued.frame_class) {
                (
                    ReliablePathCommand::SendFrame(
                        Frame::StreamData { stream_id, .. }
                        | Frame::StreamRequalifyData { stream_id, .. },
                    ),
                    Some(class),
                ) if *stream_id == self.stream_id => class,
                _ => return Err(RuntimeError::Protocol("repair queue attachment mismatch")),
            };
            let metrics = queued.metrics.clone();
            let (command, bytes) = queued.into_parts();
            let ReliablePathCommand::SendFrame(frame) = command else {
                unreachable!("validated repair command")
            };
            metrics.add_writer_pending_bytes(bytes as u64);
            return Ok(Some(ReliablePathRepairWork {
                class,
                frame,
                bytes,
                metrics,
            }));
        }
    }
}

impl Drop for ReliablePathCommandReceivers {
    fn drop(&mut self) {
        self.metrics.lifecycle.finish_failed();
        self.metrics.invalidate_writer_boundary();
        // Retired sender handles must not retain the old native stream through
        // this capability. Readiness is invalidated before removing the binding.
        self.metrics
            .has_native_commitment
            .store(false, Ordering::Release);
        self.metrics
            .native_commitment
            .lock()
            .expect("native commitment binding")
            .take();
        // Queued envelopes reconcile themselves. This covers a command already
        // removed from mpsc when a writer exits through an async error path.
        let outstanding = self.dequeued_unreleased_bytes.swap(0, Ordering::Relaxed);
        self.metrics.release_writer_pending_bytes(outstanding);
        self.metrics.release_accounted_bytes(outstanding);
    }
}

impl ReliablePathCommandSender {
    pub(in crate::runtime) fn publish_tcp_peer_service(
        &self,
        instance: CarrierPathInstanceId,
        snapshot: Option<super::tcp::peer_service::TcpPeerServiceSnapshot>,
        custody: super::custody::CarrierCustody,
    ) {
        self.metrics
            .peer_service
            .publish(instance, snapshot, custody);
    }

    pub(in crate::runtime) fn tcp_peer_service_version(&self) -> u64 {
        self.metrics.peer_service.version.load(Ordering::Acquire)
    }

    #[cfg(test)]
    pub(in crate::runtime) fn tcp_peer_service_changes(&self) -> watch::Receiver<()> {
        self.metrics.peer_service.changed.subscribe()
    }

    pub(in crate::runtime) fn tcp_peer_service_notify(&self) -> Arc<Notify> {
        self.metrics.peer_service.changed_notify.clone()
    }

    /// Multipath placement consumes both the physical rate and the FIFO
    /// receipt. Keep the two projections on one publication, including any
    /// sent-only advance. Single-purpose users retain their scalar read.
    pub(in crate::runtime) fn tcp_service_and_custody(
        &self,
        id: CarrierPathInstanceId,
    ) -> Option<(
        Option<super::tcp::peer_service::TcpPeerServiceSnapshot>,
        super::custody::CarrierCustody,
    )> {
        self.metrics
            .peer_service
            .observe(id)
            .map(|(_, rate, fifo)| (rate, fifo))
    }

    pub(in crate::runtime) fn tcp_peer_service(
        &self,
        instance: CarrierPathInstanceId,
    ) -> Option<super::tcp::peer_service::TcpPeerServiceSnapshot> {
        self.metrics.peer_service.service(instance)
    }

    /// Payload position after every StreamData byte this exact carrier FIFO
    /// accepted for writing: the TCP carrier's published written prefix, or
    /// the QUIC stream writer's staged and written payload.
    pub(in crate::runtime) fn carrier_fifo_position(
        &self,
        instance: CarrierPathInstanceId,
    ) -> Option<u64> {
        self.metrics.peer_service.position(instance).or_else(|| {
            self.native_commitment()
                .map(|commitment| commitment.fifo_position())
        })
    }

    /// Current custody of this exact carrier FIFO: published by a TCP
    /// carrier, or observed from a QUIC stream's native acknowledgements.
    pub(in crate::runtime) fn carrier_custody(
        &self,
        instance: CarrierPathInstanceId,
    ) -> Option<super::custody::CarrierCustody> {
        self.metrics
            .peer_service
            .observe(instance)
            .map(|(_, _, custody)| custody)
            .or_else(|| {
                self.native_commitment()
                    .and_then(|commitment| commitment.carrier_custody())
            })
    }

    /// Lock-hierarchy-safe custody read for scheduling inside Product or
    /// `ControllerActivationFence`: reads published TCP peer service or the
    /// QUIC FIFO custody refreshed during pre-fence `NativeOperationCommitment::capture()`,
    /// without locking Quinn `conn.state`.
    pub(in crate::runtime) fn cached_carrier_custody(
        &self,
        instance: CarrierPathInstanceId,
    ) -> Option<super::custody::CarrierCustody> {
        self.metrics
            .peer_service
            .observe(instance)
            .map(|(_, _, custody)| custody)
            .or_else(|| {
                self.native_commitment()
                    .and_then(|commitment| commitment.cached_carrier_custody())
            })
    }

    pub(in crate::runtime) fn with_peer_timing(
        mut self,
        timing: super::peer_round_trip::PeerRoundTripReader,
    ) -> Self {
        self.peer_timing = Some(timing);
        self
    }

    pub(in crate::runtime) fn peer_timing_at(
        &self,
        now: std::time::Instant,
    ) -> Option<crate::model::timing::PeerTiming> {
        self.peer_timing
            .as_ref()
            .map(|timing| timing.timing_at(now))
    }

    pub(in crate::runtime) fn peer_timing_revision_at(&self, now: Instant) -> Option<u64> {
        self.peer_timing
            .as_ref()
            .map_or(Some(0), |timing| timing.revision_at(now))
    }

    pub(in crate::runtime) fn native_custody_revision(&self) -> u64 {
        self.metrics
            .native_custody_revision
            .get()
            .map_or(0, |rev| rev.load(Ordering::Acquire).wrapping_add(1))
    }

    pub(in crate::runtime) fn peer_timing_change(
        &self,
    ) -> Option<impl Future<Output = ()> + Send + 'static> {
        self.peer_timing.as_ref().map(|timing| timing.changed())
    }

    /// Bind before publishing OPEN so pending cleanup and accepted Product work
    /// retain the same attachment lifetime. Carrier-level senders stay unbound.
    pub(in crate::runtime) fn for_new_attachment(&self, stream_id: StreamId) -> Self {
        let mut sender = self.clone();
        sender.attachment = Some(self.metrics.stream_attachment(stream_id));
        sender
    }

    pub(in crate::runtime) fn has_native_commitment(&self) -> bool {
        self.metrics.has_native_commitment.load(Ordering::Acquire)
    }

    pub(in crate::runtime) fn native_commitment(&self) -> Option<NativeOperationCommitment> {
        if !self.metrics.has_native_commitment.load(Ordering::Acquire) {
            return None;
        }
        self.metrics
            .native_commitment
            .lock()
            .expect("native commitment binding")
            .clone()
    }

    /// The peer already retired this exact attachment. Do not send a
    /// second DETACH or revoke a sibling's logical stream.
    pub(in crate::runtime) fn withdraw_attachment(&self) {
        if let Some(attachment) = &self.attachment {
            attachment.retired.store(true, Ordering::Release);
        }
    }

    pub(in crate::runtime::path) fn source_attached(&self) -> bool {
        !self.attachment.as_ref().is_some_and(|f| f.is_retired())
    }

    /// Preserves the existing Original lane and queue capacity. A full queue
    /// owns only one weak registration wait, never a reserved source payload.
    pub(in crate::runtime::path) fn enqueue_prepared_work(&self, work: PreparedOriginalWork) {
        if !self.metrics.lifecycle.admits_new_command(true) {
            return;
        }
        if !self.metrics.has_prepared_activity.load(Ordering::Relaxed) {
            self.metrics
                .has_prepared_activity
                .store(true, Ordering::Release);
        }
        let queue = if reliable_path_frame_uses_priority_queue(work.lane()) {
            &self.priority
        } else {
            &self.data
        };
        match queue.try_reserve() {
            Ok(permit) => {
                if self.metrics.lifecycle.admits_new_command(true) {
                    permit.send(QueuedReliablePathCommand::new(
                        ReliablePathCommand::PreparedOriginal(work),
                        0,
                        self.metrics.clone(),
                        self.attachment.clone(),
                    ));
                }
            }
            Err(mpsc::error::TrySendError::Closed(_)) => {}
            Err(mpsc::error::TrySendError::Full(_)) => {
                let Some(cancelled) = work.cancellation_wait() else {
                    return;
                };
                let queue = queue.clone();
                let metrics = self.metrics.clone();
                let attachment = self.attachment.clone();
                let wait: PreparedOriginalWait = Box::pin(async move {
                    let mut returned = CapacityReturn(Some(Arc::downgrade(&metrics)));
                    tokio::select! {
                        biased;
                        () = cancelled => {}
                        permit = queue.reserve_owned() => {
                            if let Ok(permit) = permit
                                && metrics.lifecycle.admits_new_command(true) {
                                returned.0=None;
                                permit.send(QueuedReliablePathCommand::new(
                                    ReliablePathCommand::PreparedOriginal(work), 0, metrics, attachment,
                                ));
                            }
                        }
                    }
                });
                let _ = self.prepared_waits.send(wait);
            }
        }
    }

    pub(in crate::runtime) fn writer_boundary(&self) -> Arc<ReliableWriterBoundary> {
        self.metrics.writer_boundary.clone()
    }

    /// Prepared-notice responsibilities resting on this sender's writer.
    pub(in crate::runtime) fn prepared_marks(&self) -> &PreparedWriterMarks {
        &self.metrics.prepared_marks
    }

    /// The armer's read of S1, taken after it enrolled its mark: the writer
    /// is inside a ready epoch of `instance` and its loop is not suspended in
    /// other work. See `ReliableWriterBoundary` and `ReliableWriterSuspension`
    /// for the two races this read is one half of.
    pub(in crate::runtime::path) fn writer_is_ready_for(
        &self,
        instance: CarrierPathInstanceId,
    ) -> bool {
        self.metrics.writer_boundary.is_ready_for(instance)
            && !self.metrics.writer_loop.suspended.load(Ordering::SeqCst)
    }

    /// Attach the physical QUIC connection's one native rate authority before
    /// this sender is cloned into Product scheduling state.
    pub(in crate::runtime) fn with_native_rate_authority(
        mut self,
        authority: Arc<NativeCarrierRateAuthorityHandle>,
    ) -> Self {
        self.native_rate_authority = Some(authority);
        self
    }

    /// Native QUIC scheduling authority, absent for generic and TCP queues.
    pub(in crate::runtime) fn native_rate_authority(
        &self,
    ) -> Option<&Arc<NativeCarrierRateAuthorityHandle>> {
        self.native_rate_authority.as_ref()
    }

    /// Stops fresh application work at the carrier-instance boundary without
    /// preventing ordered control needed to settle work already admitted.
    pub(in crate::runtime) fn begin_path_drain(&self) {
        self.metrics.lifecycle.begin_drain();
        self.metrics.invalidate_writer_boundary();
        self.metrics.capacity_released.notify_waiters();
    }

    pub(in crate::runtime) fn path_drain_signal(&self) -> ReliablePathDrainSignal {
        ReliablePathDrainSignal {
            metrics: self.metrics.clone(),
        }
    }

    /// Stops admission and wakes the carrier actor for immediate failure
    /// settlement. Unlike planned drain, no failed physical connection is
    /// retained to exchange ordered retirement frames.
    pub(in crate::runtime) fn terminate_failed_path(&self) {
        self.metrics.lifecycle.finish_failed();
        self.metrics.invalidate_writer_boundary();
        self.metrics.capacity_released.notify_waiters();
    }

    pub(in crate::runtime) fn terminal_signal(&self) -> ReliablePathCarrierTerminalSignal {
        ReliablePathCarrierTerminalSignal {
            metrics: self.metrics.clone(),
        }
    }

    /// Retains a flow's lane without publishing demand until unique original
    /// data is committed to this exact writer queue.
    pub(in crate::runtime) fn register_inactive_flow(
        &self,
        lane: TrafficClass,
    ) -> ReliablePathLoadRegistration {
        ReliablePathLoadRegistration {
            inner: Arc::new(ReliablePathLoadRegistrationInner {
                metrics: self.metrics.clone(),
                lane: Mutex::new(lane),
                active: AtomicBool::new(false),
            }),
        }
    }

    pub(in crate::runtime) fn active_flow_counts(&self) -> (u32, u32) {
        self.metrics.flow_counts()
    }

    pub(in crate::runtime) fn queue_snapshot(&self) -> ReliablePathCommandQueueSnapshot {
        let product_open = self.metrics.lifecycle.is_active();
        let priority_open = !self.priority.is_closed();
        let data_open = !self.data.is_closed();
        ReliablePathCommandQueueSnapshot {
            control_ready: product_open
                && !self.feedback.is_closed()
                && self.feedback.capacity() > 0,
            priority_ready: product_open && priority_open && self.priority.capacity() > 0,
            reinjection_ready: product_open
                && !self.reinjection.is_closed()
                && self.reinjection.capacity() > 0,
            data_ready: product_open && data_open && self.data.capacity() > 0,
        }
    }

    #[cfg(test)]
    pub(in crate::runtime) fn open_stream_command_accepted_for_test(
        &self,
        stream_id: StreamId,
    ) -> bool {
        self.metrics
            .last_accepted_open_stream
            .load(Ordering::Acquire)
            == stream_id.0
    }

    #[cfg(test)]
    pub(in crate::runtime) fn occupy_control_slots_for_test(&self) -> impl Sized + '_ {
        self.control
            .try_reserve_many(self.control.max_capacity())
            .unwrap()
            .collect::<Vec<_>>()
    }

    #[cfg(test)]
    pub(in crate::runtime) fn control_queue_len_for_test(&self) -> usize {
        self.control
            .max_capacity()
            .saturating_sub(self.control.capacity())
    }

    fn ensure_new_command_admitted(
        &self,
        requires_product_admission: bool,
    ) -> Result<(), RuntimeError> {
        if self
            .metrics
            .lifecycle
            .admits_new_command(requires_product_admission)
        {
            Ok(())
        } else {
            Err(RuntimeError::ReliablePathSessionClosed)
        }
    }

    /// Waits for bounded queue capacity without becoming blind to a carrier
    /// lifecycle transition. The second admission check, after reservation,
    /// is the linearization boundary for a transition racing queue capacity.
    async fn reserve_command_queue<'a>(
        &'a self,
        queue: &'a mpsc::Sender<QueuedReliablePathCommand>,
        requires_product_admission: bool,
    ) -> Option<mpsc::Permit<'a, QueuedReliablePathCommand>> {
        loop {
            let changed = self.metrics.lifecycle.changed.notified();
            tokio::pin!(changed);
            changed.as_mut().enable();
            if !self
                .metrics
                .lifecycle
                .admits_new_command(requires_product_admission)
            {
                return None;
            }

            let mut returned = CapacityReturn(Some(Arc::downgrade(&self.metrics)));
            tokio::select! {
                permit = queue.reserve() => {
                    let permit = permit.ok()?;
                    if self
                        .metrics
                        .lifecycle
                        .admits_new_command(requires_product_admission)
                    {
                        returned.0=None;
                        return Some(permit);
                    }
                    drop(permit);
                    return None;
                }
                _ = &mut changed => {}
            }
        }
    }

    /// Orders DETACH before native close for one peer-visible OPEN. The peer's
    /// first MAX is not required when a fully submitted pending open withdraws.
    pub(in crate::runtime) fn retire_accepted_stream(
        &self,
        stream_id: StreamId,
    ) -> Result<(), RuntimeError> {
        self.ensure_new_command_admitted(false)?;
        if self
            .attachment
            .as_ref()
            .is_some_and(|attachment| attachment.stream_id != stream_id)
        {
            return Err(RuntimeError::Protocol(
                "retirement attachment identity mismatch",
            ));
        }
        self.retirement
            .send(ReliablePathRetirementCommand::RetireAcceptedStream {
                stream_id,
                attachment: self.attachment.clone(),
            })
            .map_err(|_| RuntimeError::ReliablePathSessionClosed)
    }

    /// Transfers an accepted stream's terminal reset to the carrier-owned
    /// retirement lane without waiting for bounded Product queue capacity.
    pub(in crate::runtime) fn reset_accepted_stream(
        &self,
        stream_id: StreamId,
        reason: ResetReason,
    ) -> Result<(), RuntimeError> {
        self.ensure_new_command_admitted(false)?;
        self.retirement
            .send(ReliablePathRetirementCommand::ResetAcceptedStream { stream_id, reason })
            .map_err(|_| RuntimeError::ReliablePathSessionClosed)
    }

    pub(in crate::runtime) fn retire_datagram_attachment(
        &self,
        attachment_id: u64,
    ) -> Result<(), RuntimeError> {
        self.ensure_new_command_admitted(false)?;
        self.retirement
            .send(ReliablePathRetirementCommand::RetireDatagramAttachment(
                attachment_id,
            ))
            .map_err(|_| RuntimeError::ReliablePathSessionClosed)
    }

    pub(in crate::runtime) fn retire_server_datagram_flow(
        &self,
        flow_id: DatagramFlowId,
    ) -> Result<(), RuntimeError> {
        self.ensure_new_command_admitted(false)?;
        let retirement = self.metrics.retire_datagram_flow(flow_id);
        self.retirement
            .send(ReliablePathRetirementCommand::RetireServerDatagramFlow {
                flow_id,
                _fence: retirement,
            })
            .map_err(|_| RuntimeError::ReliablePathSessionClosed)
    }

    pub(in crate::runtime) async fn send_control(
        &self,
        command: ReliablePathCommand,
    ) -> Result<(), mpsc::error::SendError<ReliablePathCommand>> {
        #[cfg(feature = "lab-diagnostics")]
        let command_kind = reliable_path_command_kind(&command);
        #[cfg(feature = "lab-diagnostics")]
        let stream_id = reliable_path_command_stream_id(&command).unwrap_or(StreamId(0));
        #[cfg(feature = "lab-diagnostics")]
        let started = Instant::now();
        #[cfg(test)]
        let accepted_open_stream = match &command {
            ReliablePathCommand::OpenStream { stream_id, .. } => Some(*stream_id),
            _ => None,
        };
        let requires_product_admission = reliable_path_command_requires_product_admission(&command);
        let result = match self
            .reserve_command_queue(&self.control, requires_product_admission)
            .await
        {
            Some(permit) => {
                permit.send(QueuedReliablePathCommand::new(
                    command,
                    0,
                    self.metrics.clone(),
                    self.attachment.clone(),
                ));
                #[cfg(test)]
                if let Some(stream_id) = accepted_open_stream {
                    self.metrics
                        .last_accepted_open_stream
                        .store(stream_id.0, Ordering::Release);
                }
                Ok(())
            }
            None => Err(mpsc::error::SendError(command)),
        };
        #[cfg(feature = "lab-diagnostics")]
        {
            let elapsed = started.elapsed();
            lab_perf_record("runtime.path_queue.control_send", elapsed, 0);
            lab_diagnostic(
                "path_command_queue_send",
                format_args!(
                    "queue=control command_kind={} stream_id={} pacing_bytes=0 wait_ms={} result={}",
                    command_kind,
                    stream_id.0,
                    elapsed.as_millis(),
                    if result.is_ok() { "queued" } else { "closed" },
                ),
            );
        }
        result
    }

    pub(in crate::runtime) async fn send_stream_ordered_frame(
        &self,
        frame: Frame,
        lane: TrafficClass,
    ) -> Result<(), mpsc::error::SendError<ReliablePathCommand>> {
        self.send_stream_ordered_command(ReliablePathCommand::SendFrame(frame), lane)
            .await
    }

    /// Non-blocking fast path for datagram frame admission onto the priority
    /// queue, avoiding a timer registration when the channel has capacity.
    #[allow(
        clippy::type_complexity,
        clippy::result_large_err,
        reason = "returns original frame and response channel intact on backpressure without boxing"
    )]
    pub(in crate::runtime) fn try_send_datagram_frame(
        &self,
        attachment_id: u64,
        frame: Frame,
        write_deadline: tokio::time::Instant,
        expires_at: Option<tokio::time::Instant>,
        response: tokio::sync::oneshot::Sender<Result<(), RuntimeError>>,
    ) -> Result<
        (),
        mpsc::error::TrySendError<(
            Frame,
            tokio::sync::oneshot::Sender<Result<(), RuntimeError>>,
        )>,
    > {
        let command = ReliablePathCommand::SendDatagramFrame {
            attachment_id,
            frame,
            write_deadline,
            expires_at,
            response,
        };
        let requires_product_admission = reliable_path_command_requires_product_admission(&command);
        let extract = |command: ReliablePathCommand| match command {
            ReliablePathCommand::SendDatagramFrame {
                frame, response, ..
            } => (frame, response),
            _ => unreachable!("send_datagram_frame command variant"),
        };
        if !self
            .metrics
            .lifecycle
            .admits_new_command(requires_product_admission)
        {
            return Err(mpsc::error::TrySendError::Closed(extract(command)));
        }
        let permit = match self.priority.try_reserve() {
            Ok(permit) => permit,
            Err(mpsc::error::TrySendError::Full(())) => {
                return Err(mpsc::error::TrySendError::Full(extract(command)));
            }
            Err(mpsc::error::TrySendError::Closed(())) => {
                return Err(mpsc::error::TrySendError::Closed(extract(command)));
            }
        };
        if !self
            .metrics
            .lifecycle
            .admits_new_command(requires_product_admission)
        {
            drop(permit);
            return Err(mpsc::error::TrySendError::Closed(extract(command)));
        }
        let pending_bytes = reliable_path_command_pending_bytes(&command);
        self.metrics.add_pending_bytes(pending_bytes);
        let queued = QueuedReliablePathCommand::new(
            command,
            pending_bytes,
            self.metrics.clone(),
            self.attachment.clone(),
        );
        permit.send(queued);
        Ok(())
    }

    pub(in crate::runtime) async fn send_datagram_frame(
        &self,
        attachment_id: u64,
        frame: Frame,
        write_deadline: tokio::time::Instant,
        expires_at: Option<tokio::time::Instant>,
        response: tokio::sync::oneshot::Sender<Result<(), RuntimeError>>,
    ) -> Result<(), mpsc::error::SendError<ReliablePathCommand>> {
        let command = ReliablePathCommand::SendDatagramFrame {
            attachment_id,
            frame,
            write_deadline,
            expires_at,
            response,
        };
        let pending_bytes = reliable_path_command_pending_bytes(&command);
        let requires_product_admission = reliable_path_command_requires_product_admission(&command);
        self.metrics.add_pending_bytes(pending_bytes);
        let queued = QueuedReliablePathCommand::new(
            command,
            pending_bytes,
            self.metrics.clone(),
            self.attachment.clone(),
        );
        let permit = match self
            .reserve_command_queue(&self.priority, requires_product_admission)
            .await
        {
            Some(permit) => permit,
            None => {
                return Err(mpsc::error::SendError(queued.into_rejected_command()));
            }
        };
        permit.send(queued);
        Ok(())
    }

    pub(in crate::runtime) async fn send_stream_ordered_close(
        &self,
        stream_id: StreamId,
        lane: TrafficClass,
    ) -> Result<(), mpsc::error::SendError<ReliablePathCommand>> {
        self.send_stream_ordered_command(ReliablePathCommand::CloseStream(stream_id), lane)
            .await
    }

    pub(in crate::runtime) async fn send_stream_ordered_reset_and_close(
        &self,
        stream_id: StreamId,
        reason: ResetReason,
        lane: TrafficClass,
    ) -> Result<(), mpsc::error::SendError<ReliablePathCommand>> {
        self.send_stream_ordered_command(
            ReliablePathCommand::ResetAndCloseStream { stream_id, reason },
            lane,
        )
        .await
    }

    async fn send_stream_ordered_command(
        &self,
        command: ReliablePathCommand,
        _lane: TrafficClass,
    ) -> Result<(), mpsc::error::SendError<ReliablePathCommand>> {
        let pending_bytes = reliable_path_command_pending_bytes(&command);
        #[cfg(feature = "lab-diagnostics")]
        let command_kind = reliable_path_command_kind(&command);
        #[cfg(feature = "lab-diagnostics")]
        let stream_id = reliable_path_command_stream_id(&command).unwrap_or(StreamId(0));
        #[cfg(feature = "lab-diagnostics")]
        let ordered_lane = reliable_path_stream_ordered_queue_lane();
        let queue = &self.data;
        #[cfg(feature = "lab-diagnostics")]
        let started = Instant::now();
        let requires_product_admission = reliable_path_command_requires_product_admission(&command);
        self.metrics.add_pending_bytes(pending_bytes);
        let queued = QueuedReliablePathCommand::new(
            command,
            pending_bytes,
            self.metrics.clone(),
            self.attachment.clone(),
        );
        let result = match self
            .reserve_command_queue(queue, requires_product_admission)
            .await
        {
            Some(permit) => {
                permit.send(queued);
                Ok(())
            }
            None => Err(mpsc::error::SendError(queued.into_rejected_command())),
        };
        #[cfg(feature = "lab-diagnostics")]
        {
            let elapsed = started.elapsed();
            lab_diagnostic(
                "path_command_queue_send",
                format_args!(
                    "queue=data command_kind={} stream_id={} lane={:?} effective_lane={:?} pacing_bytes={} wait_ms={} result={}",
                    command_kind,
                    stream_id.0,
                    _lane,
                    ordered_lane,
                    pending_bytes,
                    elapsed.as_millis(),
                    if result.is_ok() { "queued" } else { "closed" },
                ),
            );
        }
        result
    }

    pub(super) fn confirmation(
        &self,
        probe: super::proof::PeerProbeWindow,
    ) -> Option<super::proof::PeerConfirmation> {
        self.peer_timing
            .as_ref()
            .map(|timing| timing.confirmation(probe))
    }

    /// The physical queue coalesces overlapping last-attempt decisions
    /// across all its flows. An occupied control queue creates no wait.
    pub(in crate::runtime) fn check_tcp_service(
        &self,
        instance: CarrierPathInstanceId,
        path_id: crate::protocol::PathId,
        max_payload: usize,
        budget: Duration,
    ) -> Option<super::proof::PeerProbeWindow> {
        let now = tokio::time::Instant::now();
        let until = now.checked_add(budget)?;
        let mut current = self.metrics.peer_probe.lock().expect("peer probe");
        if let Some(window) = *current
            && window.instance == instance
            && now < window.until
        {
            return Some(super::proof::PeerProbeWindow {
                until: window.until.min(until),
                ..window
            });
        }
        let (_, frame) = super::proof::allocate_challenge(path_id, max_payload)?;
        let slot = self
            .try_reserve_admitted_frame(frame, TrafficClass::Control)
            .ok()?;
        let window = super::proof::PeerProbeWindow {
            instance,
            since: now,
            until,
        };
        *current = Some(window);
        drop(current);
        slot.commit();
        Some(window)
    }

    pub(in crate::runtime) fn try_enqueue_admitted_frame(
        &self,
        frame: Frame,
        lane: TrafficClass,
    ) -> Result<(), RuntimeError> {
        let reservation = self.try_reserve_admitted_frame(frame, lane)?;
        reservation.commit();
        Ok(())
    }

    /// Reserves the frame's traffic-class queue before a response transaction
    /// publishes its matching Data Sequence ownership.
    pub(in crate::runtime) fn try_reserve_admitted_frame(
        &self,
        frame: Frame,
        lane: TrafficClass,
    ) -> Result<ReliablePathFrameReservation<'_>, RuntimeError> {
        self.try_reserve_admitted_frame_with_effective_lane(frame, lane, None)
    }

    /// Waits for ordinary capacity on the frame's effective bounded lane.
    /// The prearmed notification closes the release-before-wait race; carrier
    /// retirement still terminates admission through the normal lifecycle.
    #[cfg(test)]
    pub(in crate::runtime) async fn enqueue_admitted_frame(
        &self,
        frame: Frame,
        lane: TrafficClass,
    ) -> Result<(), RuntimeError> {
        loop {
            let mut capacity_wait = Box::pin(self.capacity_notify().notified_owned());
            capacity_wait.as_mut().enable();

            match self.try_enqueue_admitted_frame(frame.clone(), lane) {
                Ok(()) => return Ok(()),
                Err(RuntimeError::SenderServiceBlocked) => capacity_wait.await,
                Err(error) => return Err(error),
            }
        }
    }

    /// Waits for bounded queue capacity without extending the product deadline.
    /// Registering the wakeup before each admission attempt prevents a queue
    /// release from being lost between the two.
    #[cfg(test)]
    pub(in crate::runtime) async fn enqueue_admitted_frame_until(
        &self,
        frame: Frame,
        lane: TrafficClass,
        deadline: tokio::time::Instant,
    ) -> Result<(), RuntimeError> {
        loop {
            let mut capacity_wait = Box::pin(self.capacity_notify().notified_owned());
            capacity_wait.as_mut().enable();

            match self.try_enqueue_admitted_frame(frame.clone(), lane) {
                Ok(()) => return Ok(()),
                Err(RuntimeError::SenderServiceBlocked) => {}
                Err(error) => return Err(error),
            }
            if tokio::time::Instant::now() >= deadline {
                return Err(RuntimeError::SenderServiceBlocked);
            }

            tokio::select! {
                _ = capacity_wait => {}
                _ = tokio::time::sleep_until(deadline) => {
                    return Err(RuntimeError::SenderServiceBlocked);
                }
            }
        }
    }

    /// Queues one client-to-server TCP carrier proof with no product offset.
    #[cfg(test)]
    pub(in crate::runtime) fn try_enqueue_request_tcp_capacity_probe(
        &self,
        request: RequestTcpCapacityProbeRequest,
        session_lease: RequestTcpCapacityProbeLease,
    ) -> Result<(), RuntimeError> {
        let permit = match self.data.try_reserve() {
            Ok(permit) => permit,
            Err(tokio::sync::mpsc::error::TrySendError::Full(_)) => {
                if !self.metrics.lifecycle.is_active() {
                    return Err(RuntimeError::ReliablePathSessionClosed);
                }
                return Err(RuntimeError::SenderServiceBlocked);
            }
            Err(tokio::sync::mpsc::error::TrySendError::Closed(_)) => {
                return Err(RuntimeError::ReliablePathSessionClosed);
            }
        };
        if !self.metrics.lifecycle.is_active() {
            drop(permit);
            return Err(RuntimeError::ReliablePathSessionClosed);
        }
        let lease = self.metrics.try_reserve_tcp_capacity_probe()?;
        let pending_bytes = usize::try_from(request.train_payload_bytes).unwrap_or(usize::MAX);
        let probe = TcpCapacityProbeCommand {
            stream_id: request.stream_id,
            path_instance: request.path_instance,
            path_id: request.path_id,
            measurement_id: request.measurement_id,
            train_payload_bytes: request.train_payload_bytes,
            sample_floor_bytes: request.sample_floor_bytes,
            warmup_carrier_bytes: request.warmup_carrier_bytes,
            timing_slack_bytes: request.timing_slack_bytes,
            required_timed_carrier_bytes: request.required_timed_carrier_bytes,
            baseline_expires_at: request.baseline_expires_at,
            write_expires_at: request.write_expires_at,
            expires_at: request.expires_at,
            request_lease: session_lease,
            _lease: lease,
        };
        self.metrics.add_pending_bytes(pending_bytes);
        permit.send(QueuedReliablePathCommand::new(
            ReliablePathCommand::SendTcpCapacityProbe(probe),
            pending_bytes,
            self.metrics.clone(),
            self.attachment.clone(),
        ));
        #[cfg(feature = "lab-diagnostics")]
        lab_diagnostic(
            "path_command_queue_send",
            format_args!(
                "queue=data command_kind=request_tcp_capacity_probe stream_id={} lane={:?} effective_lane={:?} pacing_bytes={} wait_ms=0 result=queued measurement_id={}",
                request.stream_id.0,
                TrafficClass::Throughput,
                TrafficClass::Throughput,
                pending_bytes,
                request.measurement_id,
            ),
        );
        Ok(())
    }

    pub(in crate::runtime) fn try_enqueue_stream_ordered_frame(
        &self,
        frame: Frame,
        lane: TrafficClass,
    ) -> Result<(), RuntimeError> {
        let reservation = self.try_reserve_admitted_frame_with_effective_lane(
            frame,
            lane,
            Some(reliable_path_stream_ordered_queue_lane()),
        )?;
        reservation.commit();
        Ok(())
    }

    pub(in crate::runtime) fn try_reserve_stream_ordered_frame(
        &self,
        frame: Frame,
        lane: TrafficClass,
    ) -> Result<ReliablePathFrameReservation<'_>, RuntimeError> {
        self.try_reserve_admitted_frame_with_effective_lane(
            frame,
            lane,
            Some(reliable_path_stream_ordered_queue_lane()),
        )
    }

    /// Reserves carrier work for a repeated Data Sequence range. Reinjection is
    /// drained after latency/control traffic but before fresh bulk data.
    pub(in crate::runtime) fn try_reserve_reinjection_frame(
        &self,
        frame: Frame,
        lane: TrafficClass,
    ) -> Result<ReliablePathFrameReservation<'_>, RuntimeError> {
        let effective_lane = reliable_path_effective_frame_lane(&frame, lane);
        self.try_reserve_frame_on_queue(
            frame,
            lane,
            effective_lane,
            &self.reinjection,
            "reinjection",
        )
    }

    #[cfg(test)]
    pub(in crate::runtime) fn try_enqueue_reinjection_frame(
        &self,
        frame: Frame,
        lane: TrafficClass,
    ) -> Result<(), RuntimeError> {
        let reservation = self.try_reserve_reinjection_frame(frame, lane)?;
        reservation.commit();
        Ok(())
    }

    fn try_reserve_admitted_frame_with_effective_lane(
        &self,
        frame: Frame,
        lane: TrafficClass,
        effective_lane_override: Option<TrafficClass>,
    ) -> Result<ReliablePathFrameReservation<'_>, RuntimeError> {
        let effective_lane = effective_lane_override
            .unwrap_or_else(|| reliable_path_effective_frame_lane(&frame, lane));
        let (queue, queue_name) = if effective_lane == TrafficClass::Control {
            (&self.feedback, "feedback")
        } else if reliable_path_frame_uses_priority_queue(effective_lane) {
            (&self.priority, "priority")
        } else {
            (&self.data, "data")
        };
        self.try_reserve_frame_on_queue(frame, lane, effective_lane, queue, queue_name)
    }

    fn try_reserve_frame_on_queue<'a>(
        &'a self,
        frame: Frame,
        lane: TrafficClass,
        effective_lane: TrafficClass,
        queue: &'a mpsc::Sender<QueuedReliablePathCommand>,
        queue_name: &'static str,
    ) -> Result<ReliablePathFrameReservation<'a>, RuntimeError> {
        #[cfg(not(feature = "lab-diagnostics"))]
        let _ = (lane, effective_lane, queue_name);
        if reliable_path_frame_requires_capacity_command(&frame) {
            return Err(RuntimeError::Protocol(
                "PATH_CAPACITY_* requires an explicit typed carrier command",
            ));
        }
        let requires_product_admission = reliable_path_frame_requires_product_admission(&frame);
        #[cfg(feature = "lab-diagnostics")]
        let bytes = reliable_path_frame_pacing_bytes(&frame);
        #[cfg(feature = "lab-diagnostics")]
        let frame_kind = reliable_path_frame_kind(&frame);
        #[cfg(feature = "lab-diagnostics")]
        let stream_id = reliable_path_frame_stream_id(&frame).unwrap_or(StreamId(0));
        let permit = match queue.try_reserve() {
            Ok(permit) => permit,
            Err(err) => {
                let error = match err {
                    tokio::sync::mpsc::error::TrySendError::Full(_) => {
                        if !self
                            .metrics
                            .lifecycle
                            .admits_new_command(requires_product_admission)
                        {
                            RuntimeError::ReliablePathSessionClosed
                        } else {
                            RuntimeError::SenderServiceBlocked
                        }
                    }
                    tokio::sync::mpsc::error::TrySendError::Closed(_) => {
                        RuntimeError::ReliablePathSessionClosed
                    }
                };
                #[cfg(feature = "lab-diagnostics")]
                lab_diagnostic(
                    "path_command_queue_send",
                    format_args!(
                        "queue={} frame_kind={} stream_id={} lane={:?} effective_lane={:?} pacing_bytes={} wait_ms=0 result={}",
                        queue_name,
                        frame_kind,
                        stream_id.0,
                        lane,
                        effective_lane,
                        bytes,
                        if matches!(&error, RuntimeError::SenderServiceBlocked) {
                            "blocked"
                        } else {
                            "closed"
                        },
                    ),
                );
                return Err(error);
            }
        };
        self.bind_frame_permit(
            frame,
            lane,
            effective_lane,
            queue_name,
            FrameQueuePermit::Borrowed(permit),
        )
    }

    /// Exact new-response admission boundary. Unlike generic Product data
    /// readiness this observes the actual priority channel consumed by UDP.
    pub(in crate::runtime) fn server_datagram_admission_open(&self) -> bool {
        !self.priority.is_closed() && self.metrics.lifecycle.admits_new_command(true)
    }

    pub(in crate::runtime) fn datagram_priority_queue(&self) -> ServerDatagramPriorityQueue {
        ServerDatagramPriorityQueue {
            queue: self.priority.downgrade(),
            identity: Arc::downgrade(&self.metrics),
        }
    }

    /// A ready raw slot has not admitted Product work. Bind it once to the
    /// exact current queue and frame, then use the ordinary final flow fence.
    pub(in crate::runtime) fn bind_datagram_priority_slot(
        &self,
        mut slot: ServerDatagramPrioritySlot,
        frame: Frame,
    ) -> Result<ReliablePathFrameReservation<'_>, RuntimeError> {
        if !matches!(frame, Frame::DatagramData { .. }) {
            return Err(RuntimeError::Protocol(
                "response slot requires DatagramData",
            ));
        }
        if !slot.permit.same_channel_as_sender(&self.priority) {
            return Err(RuntimeError::Protocol(
                "response slot belongs to another priority queue",
            ));
        }
        // OwnedPermit::send is allowed after receiver.close(); unbound queue
        // credit must not turn into new Product admission after that boundary.
        if self.priority.is_closed() {
            return Err(RuntimeError::ReliablePathSessionClosed);
        }
        let reserved = self.bind_frame_permit(
            frame,
            TrafficClass::RealtimeDatagram,
            TrafficClass::RealtimeDatagram,
            "priority",
            FrameQueuePermit::Owned(slot.permit),
        )?;
        slot.returned.0 = None;
        Ok(reserved)
    }

    fn bind_frame_permit<'a>(
        &'a self,
        frame: Frame,
        lane: TrafficClass,
        effective_lane: TrafficClass,
        queue_name: &'static str,
        permit: FrameQueuePermit<'a>,
    ) -> Result<ReliablePathFrameReservation<'a>, RuntimeError> {
        #[cfg(not(feature = "lab-diagnostics"))]
        let _ = (lane, queue_name);
        let requires_product_admission = reliable_path_frame_requires_product_admission(&frame);
        let bytes = reliable_path_frame_pacing_bytes(&frame);
        if !self
            .metrics
            .lifecycle
            .admits_new_command(requires_product_admission)
        {
            drop(permit);
            return Err(RuntimeError::ReliablePathSessionClosed);
        }
        let datagram_retirement = match self.metrics.admit_datagram_frame(&frame) {
            Ok(retirement) => retirement,
            Err(error) => {
                drop(permit);
                return Err(error);
            }
        };
        let attachment = self.attachment.clone().or_else(|| {
            reliable_path_frame_stream_id(&frame).map(|id| self.metrics.stream_attachment(id))
        });
        self.metrics.add_pending_bytes(bytes);
        Ok(ReliablePathFrameReservation {
            permit: Some(permit),
            frame: Some(frame),
            datagram_retirement,
            accounted_bytes: Some(bytes),
            metrics: self.metrics.clone(),
            attachment,
            #[cfg(feature = "lab-diagnostics")]
            lane,
            effective_lane,
            #[cfg(feature = "lab-diagnostics")]
            queue_name,
        })
    }

    pub(in crate::runtime) fn can_enqueue_frame_now(
        &self,
        frame: &Frame,
        lane: TrafficClass,
    ) -> bool {
        self.queue_snapshot().can_enqueue_frame(frame, lane)
    }

    pub(in crate::runtime) fn can_enqueue_stream_ordered_frame_now(
        &self,
        lane: TrafficClass,
    ) -> bool {
        let _ = lane;
        self.can_enqueue_lane_now(reliable_path_stream_ordered_queue_lane())
    }

    pub(in crate::runtime) fn has_reinjection_slot(&self) -> bool {
        self.queue_snapshot().has_reinjection_slot()
    }

    pub(in crate::runtime) fn can_enqueue_lane_now(&self, lane: TrafficClass) -> bool {
        self.queue_snapshot().can_enqueue_lane(lane)
    }

    pub(in crate::runtime) fn capacity_notify(&self) -> Arc<Notify> {
        self.metrics.capacity_released.notify_arc()
    }

    pub(in crate::runtime) fn capacity_versioned_notify(&self) -> VersionedNotify {
        self.metrics.capacity_released.clone()
    }

    pub(in crate::runtime) fn control_frame_admission_is_closed(&self) -> bool {
        self.feedback.is_closed() || !self.metrics.lifecycle.admits_new_command(false)
    }

    pub(in crate::runtime) fn reinjection_frame_queue_is_closed(&self) -> bool {
        self.reinjection.is_closed()
    }

    pub(in crate::runtime) fn capacity_notifies(&self) -> Vec<Arc<Notify>> {
        vec![self.capacity_notify()]
    }

    #[cfg_attr(not(any(test, feature = "lab-diagnostics")), allow(dead_code))]
    pub(in crate::runtime) fn pending_bytes(&self) -> u64 {
        self.metrics.pending_bytes()
    }

    /// Bytes removed from the bounded queues but not yet released by the
    /// carrier writer. Queued fresh data is excluded because repair may still
    /// precede it in the priority queues.
    #[cfg(test)]
    pub(in crate::runtime) fn writer_pending_bytes(&self) -> u64 {
        self.metrics.writer_pending_bytes()
    }

    pub(in crate::runtime) fn is_closed(&self) -> bool {
        self.retirement.is_closed()
            && self.control.is_closed()
            && self.feedback.is_closed()
            && self.priority.is_closed()
            && self.reinjection.is_closed()
            && self.data.is_closed()
    }

    #[cfg(test)]
    pub(in crate::runtime) fn is_terminal(&self) -> bool {
        self.metrics.lifecycle.is_terminal()
    }

    #[cfg(test)]
    pub(in crate::runtime) fn is_planned_retirement(&self) -> bool {
        matches!(
            self.metrics.lifecycle.terminal_cause(),
            Some(ReliablePathCarrierTerminalCause::Retired)
        )
    }

    pub(in crate::runtime) fn product_admission_active(&self) -> bool {
        self.metrics.lifecycle.is_active() && !self.data.is_closed()
    }

    pub(in crate::runtime) fn same_channel(&self, other: &Self) -> bool {
        self.retirement.same_channel(&other.retirement)
            && self.control.same_channel(&other.control)
            && self.feedback.same_channel(&other.feedback)
            && self.priority.same_channel(&other.priority)
            && self.reinjection.same_channel(&other.reinjection)
            && self.data.same_channel(&other.data)
    }
}

pub(in crate::runtime) fn reliable_path_frame_uses_priority_queue(lane: TrafficClass) -> bool {
    lane.is_latency_sensitive()
}

pub(in crate::runtime) fn reliable_path_stream_ordered_queue_lane() -> TrafficClass {
    TrafficClass::Throughput
}

pub(in crate::runtime) fn reliable_path_effective_frame_lane(
    frame: &Frame,
    stream_lane: TrafficClass,
) -> TrafficClass {
    match frame {
        Frame::StreamData { .. }
        | Frame::StreamRequalifyData { .. }
        | Frame::PathCapacityData { .. }
        | Frame::PathCapacityFinish { .. } => stream_lane,
        Frame::DatagramClose { .. } if stream_lane == TrafficClass::RealtimeDatagram => {
            TrafficClass::RealtimeDatagram
        }
        Frame::DatagramData { .. } | Frame::DatagramFeedback { .. } | Frame::IpPacket { .. } => {
            TrafficClass::RealtimeDatagram
        }
        _ => TrafficClass::Control,
    }
}

/// Capacity records use shared wire frames but carrier-specific commands and proof authority.
pub(in crate::runtime) fn reliable_path_frame_requires_capacity_command(frame: &Frame) -> bool {
    matches!(
        frame,
        Frame::PathCapacityData { .. }
            | Frame::PathCapacityFinish { .. }
            | Frame::PathCapacityReceipt { .. }
    )
}

fn reliable_path_frame_requires_product_admission(frame: &Frame) -> bool {
    matches!(
        frame,
        Frame::OpenStream { .. }
            | Frame::StreamData { .. }
            | Frame::StreamRequalifyData { .. }
            | Frame::StreamFin { .. }
            | Frame::OpenDatagramFlow { .. }
            | Frame::DatagramData { .. }
            | Frame::OpenIpTunnel { .. }
            | Frame::IpPacket { .. }
            | Frame::PathProofData { .. }
            | Frame::PathProofAck { .. }
            | Frame::PathCapacityData { .. }
            | Frame::PathCapacityFinish { .. }
            | Frame::PathCapacityReceipt { .. }
    )
}

fn reliable_path_retirable_datagram_flow_id(frame: &Frame) -> Option<DatagramFlowId> {
    match frame {
        Frame::DatagramData { flow_id, .. } | Frame::DatagramFeedback { flow_id, .. } => {
            Some(*flow_id)
        }
        _ => None,
    }
}

fn reliable_path_command_requires_product_admission(command: &ReliablePathCommand) -> bool {
    match command {
        ReliablePathCommand::PreparedOriginal(_) => true,
        #[cfg(test)]
        ReliablePathCommand::SendTcpCapacityProbe(_) => true,
        ReliablePathCommand::PrepareConnection { .. }
        | ReliablePathCommand::OpenStream { .. }
        | ReliablePathCommand::OpenDatagramAttachment { .. }
        | ReliablePathCommand::OpenDatagramFlow { .. } => true,
        ReliablePathCommand::SendDatagramFrame { frame, .. }
        | ReliablePathCommand::SendServerDatagram { frame, .. }
        | ReliablePathCommand::SendFrame(frame) => {
            reliable_path_frame_requires_product_admission(frame)
        }
        ReliablePathCommand::CancelTcpOpen { .. }
        | ReliablePathCommand::CloseDatagramAttachment { .. }
        | ReliablePathCommand::ResetAndCloseStream { .. }
        | ReliablePathCommand::CloseStream(_) => false,
    }
}

pub(in crate::runtime) fn reliable_path_command_channels(
    queue: usize,
) -> (ReliablePathCommandSender, ReliablePathCommandReceivers) {
    let queue = queue.max(1);
    let (retirement_tx, retirement_rx) = mpsc::unbounded_channel();
    let (control_tx, control_rx) = mpsc::channel(queue);
    let (feedback_tx, feedback_rx) = mpsc::channel(queue);
    let (priority_tx, priority_rx) = mpsc::channel(queue);
    let reinjection_queue = reliable_path_priority_headroom_frames().min(queue).max(1);
    let (reinjection_tx, reinjection_rx) = mpsc::channel(reinjection_queue);
    let (data_tx, data_rx) = mpsc::channel(queue);
    let (prepared_waits_tx, prepared_waits_rx) = mpsc::unbounded_channel();
    let metrics = Arc::new(ReliablePathCommandQueueMetrics::default());
    (
        ReliablePathCommandSender {
            prepared_waits: prepared_waits_tx,
            retirement: retirement_tx,
            control: control_tx,
            feedback: feedback_tx,
            priority: priority_tx,
            reinjection: reinjection_tx,
            data: data_tx,
            metrics: metrics.clone(),
            native_rate_authority: None,
            attachment: None,
            peer_timing: None,
        },
        ReliablePathCommandReceivers {
            prepared_waits: prepared_waits_rx,
            deferred_prepared: FuturesUnordered::new(),
            refused: None,
            writer_ready: None,
            retirement: retirement_rx,
            pending_retirement_close: None,
            control: control_rx,
            feedback: feedback_rx,
            priority: priority_rx,
            reinjection: Some(reinjection_rx),
            repair_owner: None,
            data: data_rx,
            closed_streams: RecentIdCache::new(
                queue
                    .saturating_mul(reliable_path_writer_lane_count())
                    .saturating_add(1),
            ),
            metrics,
            dequeued_unreleased_bytes: AtomicU64::new(0),
            path_drain_phase: None,
        },
    )
}

fn path_command_receiver_may_recv<T>(receiver: &mpsc::Receiver<T>) -> bool {
    !receiver.is_closed() || !receiver.is_empty()
}

/// Charge actual metadata polls even when an owned wait stays Pending. Notify
/// and custom observation futures need not consume Tokio's cooperative budget.
/// Keep the wrapper inline in FuturesUnordered, without another boxed future.
struct CooperativePreparedWait(PreparedOriginalWait);

impl std::future::Future for CooperativePreparedWait {
    type Output = ();

    fn poll(mut self: std::pin::Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<()> {
        let budget = match tokio::task::coop::poll_proceed(cx) {
            Poll::Ready(budget) => budget,
            Poll::Pending => {
                // Tokio defers its cooperative wake until this task yields.
                // Mark this child ready now as well: FuturesUnordered can then
                // recognize a yielding child instead of scanning the remaining
                // ready cohort with zero budget. The child stays owned here.
                cx.waker().wake_by_ref();
                return Poll::Pending;
            }
        };
        budget.made_progress();
        drop(budget);
        std::future::Future::poll(self.0.as_mut(), cx)
    }
}

enum PreparedWaitLimit<'a> {
    #[cfg(test)]
    Unlimited,
    StopWhenQueued(
        &'a mpsc::Receiver<QueuedReliablePathCommand>,
        &'a mpsc::Receiver<QueuedReliablePathCommand>,
    ),
    StopAfterFirstCompletion,
}

/// Polling these owned waits only republishes notices into their existing
/// lanes. Interleave admissions with deferred work so a continuously ready
/// metadata channel cannot consume every turn before existing waits are polled.
/// Both admissions and actual child polls consume the existing task budget.
fn poll_prepared_waits(
    waits: &mut mpsc::UnboundedReceiver<PreparedOriginalWait>,
    deferred: &mut FuturesUnordered<CooperativePreparedWait>,
    limit: PreparedWaitLimit<'_>,
    cx: &mut Context<'_>,
) -> Poll<()> {
    let mut progressed = false;
    loop {
        if !tokio::task::coop::has_budget_remaining() {
            // This may precede registration of the next channel/child waker.
            // Async receive installs its real waker again after a synchronous
            // try-receive (whose Context deliberately uses a noop waker).
            cx.waker().wake_by_ref();
            break;
        }
        let admitted = match waits.poll_recv(cx) {
            Poll::Ready(Some(wait)) => {
                deferred.push(CooperativePreparedWait(wait));
                true
            }
            Poll::Ready(None) | Poll::Pending => false,
        };
        let completed = matches!(deferred.poll_next_unpin(cx), Poll::Ready(Some(())));
        progressed |= admitted || completed;
        if !admitted && !completed {
            break;
        }
        match limit {
            #[cfg(test)]
            PreparedWaitLimit::Unlimited => {}
            PreparedWaitLimit::StopWhenQueued(priority, data) => {
                if !priority.is_empty() || !data.is_empty() {
                    break;
                }
            }
            PreparedWaitLimit::StopAfterFirstCompletion => {
                if completed {
                    break;
                }
            }
        }
    }
    if progressed {
        Poll::Ready(())
    } else {
        Poll::Pending
    }
}

fn poll_ready_prepared_waits(receivers: &mut ReliablePathCommandReceivers) {
    let mut cx = Context::from_waker(std::task::Waker::noop());
    let _ = poll_prepared_waits(
        &mut receivers.prepared_waits,
        &mut receivers.deferred_prepared,
        PreparedWaitLimit::StopWhenQueued(&receivers.priority, &receivers.data),
        &mut cx,
    );
}

fn repair_receiver_may_recv(receivers: &ReliablePathCommandReceivers) -> bool {
    receivers
        .reinjection
        .as_ref()
        .is_some_and(path_command_receiver_may_recv)
}

/// Receiving a command gives its slot back before a possibly blocked
/// write. Advertise the first free slot to pre-armed recovery waiters.
/// A concurrent reservation may take it first. Its own dequeue or
/// cancellation will publish capacity again. Bytes stay charged.
fn repair_dequeued(
    receiver: &mpsc::Receiver<QueuedReliablePathCommand>,
    queued: QueuedReliablePathCommand,
) -> QueuedReliablePathCommand {
    if receiver.capacity() == 1 {
        queued.metrics.capacity_released.notify_waiters();
    }
    queued
}

async fn recv_ordinary_repair_queue(
    receiver: &mut Option<mpsc::Receiver<QueuedReliablePathCommand>>,
) -> Option<QueuedReliablePathCommand> {
    let receiver = receiver.as_mut()?;
    let queued = receiver.recv().await?;
    Some(repair_dequeued(receiver, queued))
}

fn retirement_receiver_may_recv<T>(receiver: &mpsc::UnboundedReceiver<T>) -> bool {
    !receiver.is_closed() || !receiver.is_empty()
}

pub(in crate::runtime) fn reliable_path_receivers_closed(
    receivers: &ReliablePathCommandReceivers,
) -> bool {
    receivers.pending_retirement_close.is_none()
        && !retirement_receiver_may_recv(&receivers.retirement)
        && !path_command_receiver_may_recv(&receivers.control)
        && !path_command_receiver_may_recv(&receivers.feedback)
        && !path_command_receiver_may_recv(&receivers.priority)
        && !repair_receiver_may_recv(receivers)
        && !path_command_receiver_may_recv(&receivers.data)
}

pub(in crate::runtime) async fn recv_reliable_path_command(
    receivers: &mut ReliablePathCommandReceivers,
) -> Option<ReliablePathCommand> {
    // Keep the queued command inline: this receive path handles every data
    // frame, while the extra custody handle belongs to the OPEN envelope.
    // Boxing this branch would allocate for ordinary data as well as OPEN.
    #[allow(clippy::large_enum_variant)]
    enum ReceivedCommand {
        Retirement(Option<ReliablePathRetirementCommand>),
        Queued(Option<QueuedReliablePathCommand>),
        PreparedWake,
    }

    // Rule P of `prepared::SOLE`: from here until this future completes or is
    // dropped, the loop is waiting for its own commands.
    let _receiving = ReliableWriterReceiving::enter(receivers);
    loop {
        // A ready priority lane must not bypass every cooperative checkpoint.
        // The existing executor budget also preserves multiple commands/turn.
        tokio::task::coop::consume_budget().await;
        if let Some(command) = recv_ready_control_command(receivers) {
            return Some(command);
        }
        if !receivers.prepared_waits.is_empty() || !receivers.deferred_prepared.is_empty() {
            std::future::poll_fn(|cx| {
                let _ = poll_prepared_waits(
                    &mut receivers.prepared_waits,
                    &mut receivers.deferred_prepared,
                    PreparedWaitLimit::StopWhenQueued(&receivers.priority, &receivers.data),
                    cx,
                );
                Poll::Ready(())
            })
            .await;
        }
        if let Some(command) = recv_ready_priority_command(receivers) {
            return Some(command);
        }
        // Metadata can spend the remaining cooperative budget. Still admit
        // one already queued data command before the next turn; otherwise a
        // continuing metadata backlog can starve data.recv() at budget zero.
        if let Some(command) = receivers.refused_source(false) {
            return Some(command);
        }
        if let Ok(queued) = receivers.data.try_recv() {
            if let Some(command) = receivers.take_live_queued_command(queued) {
                return Some(command);
            }
            continue;
        }
        if reliable_path_receivers_closed(receivers) {
            // Weak retry bookkeeping alone never retains an otherwise closed
            // physical command owner.
            return None;
        }
        let retirement_may_recv = retirement_receiver_may_recv(&receivers.retirement);
        let control_may_recv = path_command_receiver_may_recv(&receivers.control);
        let feedback_may_recv = path_command_receiver_may_recv(&receivers.feedback);
        let priority_may_recv = path_command_receiver_may_recv(&receivers.priority);
        let reinjection_may_recv = repair_receiver_may_recv(receivers);
        let data_may_recv = path_command_receiver_may_recv(&receivers.data);
        let prepared_may_recv = !receivers.prepared_waits.is_closed()
            || !receivers.prepared_waits.is_empty()
            || !receivers.deferred_prepared.is_empty();
        let received = tokio::select! {
            biased;
            command = receivers.retirement.recv(), if retirement_may_recv => {
                ReceivedCommand::Retirement(command)
            }
            command = receivers.control.recv(), if control_may_recv => {
                ReceivedCommand::Queued(command)
            }
            command = receivers.feedback.recv(), if feedback_may_recv => {
                ReceivedCommand::Queued(command)
            }
            command = receivers.priority.recv(), if priority_may_recv => {
                ReceivedCommand::Queued(command)
            }
            command = recv_ordinary_repair_queue(&mut receivers.reinjection), if reinjection_may_recv => {
                ReceivedCommand::Queued(command)
            }
            command = receivers.data.recv(), if data_may_recv => {
                ReceivedCommand::Queued(command)
            }
            () = std::future::poll_fn(|cx| poll_prepared_waits(
                &mut receivers.prepared_waits,
                &mut receivers.deferred_prepared,
                PreparedWaitLimit::StopAfterFirstCompletion,
                cx,
            )), if prepared_may_recv => ReceivedCommand::PreparedWake,
            else => return None,
        };
        match received {
            ReceivedCommand::Retirement(Some(command)) => {
                if let Some(command) = begin_reliable_path_retirement(receivers, command) {
                    return Some(command);
                }
            }
            ReceivedCommand::Queued(Some(command)) => {
                if let Some(command) = receivers.take_live_queued_command(command) {
                    return Some(command);
                }
            }
            ReceivedCommand::Retirement(None)
            | ReceivedCommand::Queued(None)
            | ReceivedCommand::PreparedWake => {}
        }
    }
}

/// Drains every command and every outstanding queue reservation after path
/// admission has been closed.
pub(in crate::runtime) async fn recv_reliable_path_command_during_drain(
    receivers: &mut ReliablePathCommandReceivers,
) -> Option<ReliablePathCommand> {
    loop {
        match receivers
            .path_drain_phase
            .expect("path drain must close command admission first")
        {
            ReliablePathCommandDrainPhase::Retirement => {
                if let Some(command) = receivers.take_retirement_close() {
                    return Some(command);
                }
                match receivers.retirement.recv().await {
                    Some(command) => {
                        if let Some(command) = begin_reliable_path_retirement(receivers, command) {
                            return Some(command);
                        }
                    }
                    None => {
                        receivers.path_drain_phase = Some(ReliablePathCommandDrainPhase::Control);
                    }
                }
            }
            ReliablePathCommandDrainPhase::Control => match receivers.control.recv().await {
                Some(command) => {
                    if let Some(command) = receivers.take_live_queued_command(command) {
                        return Some(command);
                    }
                }
                None => {
                    receivers.path_drain_phase = Some(ReliablePathCommandDrainPhase::Feedback);
                }
            },
            ReliablePathCommandDrainPhase::Feedback => match receivers.feedback.recv().await {
                Some(command) => {
                    if let Some(command) = receivers.take_live_queued_command(command) {
                        return Some(command);
                    }
                }
                None => {
                    receivers.path_drain_phase = Some(ReliablePathCommandDrainPhase::Priority);
                }
            },
            ReliablePathCommandDrainPhase::Priority => match receivers.priority.recv().await {
                Some(command) => {
                    if let Some(command) = receivers.take_live_queued_command(command) {
                        return Some(command);
                    }
                }
                None => {
                    receivers.path_drain_phase = Some(ReliablePathCommandDrainPhase::Reinjection);
                }
            },
            ReliablePathCommandDrainPhase::Reinjection => {
                match recv_ordinary_repair_queue(&mut receivers.reinjection).await {
                    Some(command) => {
                        if let Some(command) = receivers.take_live_queued_command(command) {
                            return Some(command);
                        }
                    }
                    None => {
                        receivers.path_drain_phase = Some(ReliablePathCommandDrainPhase::Data);
                    }
                }
            }
            ReliablePathCommandDrainPhase::Data => match receivers.data.recv().await {
                Some(command) => {
                    if let Some(command) = receivers.take_live_queued_command(command) {
                        return Some(command);
                    }
                }
                None => {
                    receivers.path_drain_phase = Some(ReliablePathCommandDrainPhase::Complete);
                }
            },
            ReliablePathCommandDrainPhase::Complete => return None,
        }
    }
}

pub(in crate::runtime) fn try_recv_reliable_path_command(
    receivers: &mut ReliablePathCommandReceivers,
) -> Option<ReliablePathCommand> {
    if let Some(command) = recv_ready_control_command(receivers) {
        return Some(command);
    }
    poll_ready_prepared_waits(receivers);
    loop {
        if let Some(command) = recv_ready_priority_command(receivers) {
            return Some(command);
        }
        if let Some(command) = receivers.refused_source(false) {
            return Some(command);
        }
        let queued = receivers.data.try_recv().ok()?;
        if let Some(command) = receivers.take_live_queued_command(queued) {
            return Some(command);
        }
    }
}

/// Frames whose content is an idempotent snapshot of receiver state: Data ACK,
/// receive credit and path-prefix receipts. Several such snapshots queued at
/// once may share one protected write; each still keeps its own frame.
pub(in crate::runtime) fn reliable_path_feedback_frame(frame: &Frame) -> bool {
    matches!(
        frame,
        Frame::StreamAck { .. } | Frame::StreamMaxData { .. } | Frame::PathProofAck { .. }
    )
}

/// Feedback frames joined to one transaction. Feedback is published per
/// changed fact and per attachment, so one data arrival can queue several;
/// a bound keeps one write from deferring lifecycle lanes for long.
pub(in crate::runtime) const RELIABLE_PATH_FEEDBACK_COALESCE_FRAMES: usize = 64;

/// Only the Control lane participates in an open feedback transaction.
/// Stop at its next non-feedback head. Leave prepared work and repair
/// to the next arbitration after the protected write.
pub(in crate::runtime) fn try_recv_reliable_path_feedback_command(
    receivers: &mut ReliablePathCommandReceivers,
) -> Option<Result<(Frame, usize), ReliablePathCommand>> {
    let command = recv_ready_control_command(receivers)?;
    let pending_bytes = reliable_path_command_pending_bytes(&command);
    Some(match command {
        ReliablePathCommand::SendFrame(frame) if reliable_path_feedback_frame(&frame) => {
            Ok((frame, pending_bytes))
        }
        command => Err(command),
    })
}

pub(in crate::runtime) fn try_recv_reliable_path_priority_command(
    receivers: &mut ReliablePathCommandReceivers,
) -> Option<ReliablePathCommand> {
    if let Some(command) = recv_ready_control_command(receivers) {
        return Some(command);
    }
    poll_ready_prepared_waits(receivers);
    recv_ready_priority_command(receivers)
}

pub(in crate::runtime) fn reliable_path_writer_should_coalesce_partial_bulk_run(
    sent_items: usize,
    sent_bytes: usize,
    byte_budget: usize,
    item_budget: usize,
) -> bool {
    sent_items > 0 && sent_bytes > 0 && sent_bytes < byte_budget && sent_items < item_budget
}

pub(in crate::runtime) async fn try_coalesce_reliable_path_writer_run(
    receivers: &mut ReliablePathCommandReceivers,
    next_command: &mut Option<ReliablePathCommand>,
    sent_items: usize,
    sent_bytes: usize,
    byte_budget: usize,
    item_budget: usize,
) -> bool {
    if !reliable_path_writer_should_coalesce_partial_bulk_run(
        sent_items,
        sent_bytes,
        byte_budget,
        item_budget,
    ) {
        return false;
    }
    tokio::task::yield_now().await;
    if let Some(command) = try_recv_reliable_path_command(receivers) {
        *next_command = Some(command);
        return true;
    }
    false
}

pub(in crate::runtime) fn reliable_path_command_writer_run_budget_bytes(
    mux_limits: MuxLimits,
) -> usize {
    let frame_payload =
        reliable_relay_scheduler_quantum_cap(None, TrafficClass::Throughput, mux_limits)
            .min(mux_limits.max_reliable_relay_chunk_bytes)
            .min(mux_limits.max_payload_bytes)
            .max(1);
    let stream_data_frame_overhead = crate::protocol::codec::FRAME_HEADER_LEN
        .saturating_add(8) // stream_id
        .saturating_add(8) // offset
        .saturating_add(1) // stream flags
        .saturating_add(4); // payload length
    let encoded_frame_bytes = frame_payload
        .saturating_add(stream_data_frame_overhead)
        .max(1);
    let frames_per_record = mux_limits
        .max_payload_bytes
        .checked_div(encoded_frame_bytes)
        .unwrap_or(0)
        .max(1);
    frame_payload
        .saturating_mul(frames_per_record)
        .max(reliable_relay_buffer_len(mux_limits))
        .max(1)
}

pub(in crate::runtime) fn reliable_path_command_writer_run_budget_items(
    mux_limits: MuxLimits,
) -> usize {
    reliable_path_command_queue(mux_limits).max(1)
}

pub(in crate::runtime) fn reliable_path_command_queue(mux_limits: MuxLimits) -> usize {
    let frame_payload = reliable_path_command_queue_payload(mux_limits);
    reliable_path_command_queue_for_payload(mux_limits, frame_payload)
}

pub(in crate::runtime) fn reliable_path_command_queue_for_payload(
    mux_limits: MuxLimits,
    frame_payload_bytes: usize,
) -> usize {
    let frame_payload = frame_payload_bytes.min(mux_limits.max_payload_bytes).max(1);
    let priority_headroom = reliable_path_priority_headroom_frames();
    let inflight_frames = mux_limits
        .max_path_flight_bytes
        .saturating_add(frame_payload - 1)
        / frame_payload;
    inflight_frames
        .saturating_add(priority_headroom)
        .max(priority_headroom)
        .min(reliable_path_writer_frame_queue_for_payload(
            mux_limits,
            frame_payload,
        ))
}

pub(in crate::runtime) fn reliable_path_writer_frame_queue(mux_limits: MuxLimits) -> usize {
    let frame_payload = reliable_path_command_queue_payload(mux_limits);
    reliable_path_writer_frame_queue_for_payload(mux_limits, frame_payload)
}

fn reliable_path_command_queue_payload(mux_limits: MuxLimits) -> usize {
    reliable_relay_scheduler_quantum_cap(None, TrafficClass::Throughput, mux_limits)
        .min(mux_limits.max_reliable_relay_chunk_bytes)
        .min(mux_limits.max_payload_bytes)
        .max(1)
}

pub(in crate::runtime) fn reliable_path_writer_frame_queue_for_payload(
    mux_limits: MuxLimits,
    frame_payload_bytes: usize,
) -> usize {
    reliable_stream_frame_queue_for_payload(mux_limits, frame_payload_bytes)
        .saturating_mul(reliable_path_writer_lane_count())
        .max(reliable_path_writer_lane_count())
}

pub(in crate::runtime) fn reliable_stream_frame_queue(mux_limits: MuxLimits) -> usize {
    let frame_payload = mux_limits
        .max_reliable_relay_chunk_bytes
        .min(mux_limits.max_payload_bytes)
        .max(1);
    reliable_stream_frame_queue_for_payload(mux_limits, frame_payload)
}

pub(in crate::runtime) fn reliable_stream_frame_queue_for_payload(
    mux_limits: MuxLimits,
    frame_payload_bytes: usize,
) -> usize {
    let frame_payload = frame_payload_bytes.min(mux_limits.max_payload_bytes).max(1);
    let priority_headroom = reliable_path_priority_headroom_frames();
    (mux_limits.max_reorder_bytes / frame_payload)
        .saturating_add(priority_headroom)
        .max(priority_headroom)
}

pub(in crate::runtime) fn reliable_path_priority_headroom_frames() -> usize {
    RELIABLE_PATH_PRIORITY_HEADROOM_LANES.len()
}

fn reliable_path_writer_lane_count() -> usize {
    RELIABLE_PATH_PRIORITY_HEADROOM_LANES
        .len()
        .saturating_add(1)
}

fn recv_ready_control_command(
    receivers: &mut ReliablePathCommandReceivers,
) -> Option<ReliablePathCommand> {
    loop {
        if let Some(command) = receivers.take_retirement_close() {
            return Some(command);
        }
        if let Ok(command) = receivers.retirement.try_recv() {
            if let Some(command) = begin_reliable_path_retirement(receivers, command) {
                return Some(command);
            }
            continue;
        }
        let queued = receivers
            .control
            .try_recv()
            .or_else(|_| receivers.feedback.try_recv())
            .ok()?;
        if let Some(command) = receivers.take_live_queued_command(queued) {
            return Some(command);
        }
    }
}

fn recv_ready_priority_command(
    receivers: &mut ReliablePathCommandReceivers,
) -> Option<ReliablePathCommand> {
    loop {
        if let Some(command) = recv_ready_control_command(receivers) {
            return Some(command);
        }
        if let Some(priority) = receivers.refused_source(true) {
            return Some(priority);
        }
        let queued = receivers.priority.try_recv().ok().or_else(|| {
            let receiver = receivers.reinjection.as_mut()?;
            let queued = receiver.try_recv().ok()?;
            Some(repair_dequeued(receiver, queued))
        })?;
        if let Some(command) = receivers.take_live_queued_command(queued) {
            return Some(command);
        }
    }
}

fn begin_reliable_path_retirement(
    receivers: &mut ReliablePathCommandReceivers,
    command: ReliablePathRetirementCommand,
) -> Option<ReliablePathCommand> {
    let command = match command {
        ReliablePathRetirementCommand::RetireAcceptedStream {
            stream_id,
            attachment,
        } => {
            if attachment
                .as_ref()
                .is_some_and(|attachment| attachment.retired.swap(true, Ordering::AcqRel))
            {
                // An older handle must not detach a replacement on this carrier.
                return None;
            }
            debug_assert!(receivers.pending_retirement_close.is_none());
            receivers.pending_retirement_close = Some((stream_id, attachment.is_none()));
            ReliablePathCommand::SendFrame(Frame::StreamDetach { stream_id })
        }
        ReliablePathRetirementCommand::ResetAcceptedStream { stream_id, reason } => {
            ReliablePathCommand::ResetAndCloseStream { stream_id, reason }
        }
        ReliablePathRetirementCommand::RetireDatagramAttachment(attachment_id) => {
            ReliablePathCommand::CloseDatagramAttachment {
                attachment_id,
                response: None,
            }
        }
        ReliablePathRetirementCommand::RetireServerDatagramFlow { flow_id, _fence: _ } => {
            ReliablePathCommand::SendFrame(Frame::DatagramClose { flow_id })
        }
    };
    receivers.record_terminal_command(&command);
    Some(command)
}

pub(in crate::runtime) fn reliable_path_command_pending_bytes(
    command: &ReliablePathCommand,
) -> usize {
    match command {
        ReliablePathCommand::PreparedOriginal(_) => 0,
        ReliablePathCommand::SendFrame(frame)
        | ReliablePathCommand::SendDatagramFrame { frame, .. }
        | ReliablePathCommand::SendServerDatagram { frame, .. } => {
            reliable_path_frame_pacing_bytes(frame)
        }
        #[cfg(test)]
        ReliablePathCommand::SendTcpCapacityProbe(probe) => {
            usize::try_from(probe.train_payload_bytes).unwrap_or(usize::MAX)
        }
        ReliablePathCommand::ResetAndCloseStream { stream_id, reason } => {
            reliable_path_frame_pacing_bytes(&Frame::StreamReset {
                stream_id: *stream_id,
                reason: *reason,
            })
        }
        ReliablePathCommand::OpenStream { .. }
        | ReliablePathCommand::PrepareConnection { .. }
        | ReliablePathCommand::CancelTcpOpen { .. }
        | ReliablePathCommand::OpenDatagramAttachment { .. }
        | ReliablePathCommand::OpenDatagramFlow { .. }
        | ReliablePathCommand::CloseDatagramAttachment { .. }
        | ReliablePathCommand::CloseStream(_) => 0,
    }
}

pub(in crate::runtime) fn reliable_path_command_writer_run_bytes(
    command: &ReliablePathCommand,
) -> usize {
    match command {
        ReliablePathCommand::PreparedOriginal(_) => 0,
        ReliablePathCommand::SendFrame(frame)
        | ReliablePathCommand::SendDatagramFrame { frame, .. }
        | ReliablePathCommand::SendServerDatagram { frame, .. } => {
            crate::protocol::codec::encoded_frame_capacity_hint(frame).max(1)
        }
        #[cfg(test)]
        ReliablePathCommand::SendTcpCapacityProbe(probe) => {
            usize::try_from(probe.train_payload_bytes)
                .unwrap_or(usize::MAX)
                .max(1)
        }
        ReliablePathCommand::ResetAndCloseStream { stream_id, reason } => {
            crate::protocol::codec::encoded_frame_capacity_hint(&Frame::StreamReset {
                stream_id: *stream_id,
                reason: *reason,
            })
            .max(1)
        }
        ReliablePathCommand::OpenStream { .. }
        | ReliablePathCommand::PrepareConnection { .. }
        | ReliablePathCommand::CancelTcpOpen { .. }
        | ReliablePathCommand::OpenDatagramAttachment { .. }
        | ReliablePathCommand::OpenDatagramFlow { .. }
        | ReliablePathCommand::CloseDatagramAttachment { .. }
        | ReliablePathCommand::CloseStream(_) => 1,
    }
}

fn reliable_path_command_stream_id(command: &ReliablePathCommand) -> Option<StreamId> {
    match command {
        ReliablePathCommand::PreparedOriginal(work) => Some(work.stream_id()),
        ReliablePathCommand::SendFrame(frame) => reliable_path_frame_stream_id(frame),
        ReliablePathCommand::SendDatagramFrame { .. }
        | ReliablePathCommand::SendServerDatagram { .. }
        | ReliablePathCommand::OpenDatagramAttachment { .. }
        | ReliablePathCommand::OpenDatagramFlow { .. }
        | ReliablePathCommand::CloseDatagramAttachment { .. } => None,
        #[cfg(test)]
        ReliablePathCommand::SendTcpCapacityProbe(probe) => Some(probe.stream_id),
        ReliablePathCommand::PrepareConnection { .. } => None,
        ReliablePathCommand::OpenStream { stream_id, .. }
        | ReliablePathCommand::CancelTcpOpen { stream_id, .. }
        | ReliablePathCommand::ResetAndCloseStream { stream_id, .. }
        | ReliablePathCommand::CloseStream(stream_id) => Some(*stream_id),
    }
}

fn reliable_path_frame_stream_id(frame: &Frame) -> Option<StreamId> {
    match frame {
        Frame::OpenStream { stream_id, .. }
        | Frame::StreamData { stream_id, .. }
        | Frame::StreamAck { stream_id, .. }
        | Frame::StreamRequalifyData { stream_id, .. }
        | Frame::StreamRequalifyAck { stream_id, .. }
        | Frame::StreamMaxData { stream_id, .. }
        | Frame::StreamFeedbackProbe { stream_id, .. }
        | Frame::StreamFeedbackReceipt { stream_id, .. }
        | Frame::StreamReturnPlanFinal { stream_id, .. }
        | Frame::StreamFin { stream_id, .. }
        | Frame::StreamDetach { stream_id }
        | Frame::StreamReset { stream_id, .. } => Some(*stream_id),
        _ => None,
    }
}

#[cfg(feature = "lab-diagnostics")]
fn reliable_path_command_kind(command: &ReliablePathCommand) -> &'static str {
    match command {
        ReliablePathCommand::PreparedOriginal(_) => "prepared_original",
        ReliablePathCommand::PrepareConnection { .. } => "prepare_connection",
        ReliablePathCommand::OpenStream { .. } => "open_stream",
        ReliablePathCommand::CancelTcpOpen { .. } => "cancel_tcp_open",
        ReliablePathCommand::OpenDatagramAttachment { .. } => "open_datagram_attachment",
        ReliablePathCommand::OpenDatagramFlow { .. } => "open_datagram_flow",
        ReliablePathCommand::SendDatagramFrame { frame, .. }
        | ReliablePathCommand::SendServerDatagram { frame, .. } => reliable_path_frame_kind(frame),
        ReliablePathCommand::CloseDatagramAttachment { .. } => "close_datagram_attachment",
        ReliablePathCommand::SendFrame(frame) => reliable_path_frame_kind(frame),
        #[cfg(test)]
        ReliablePathCommand::SendTcpCapacityProbe(_) => "tcp_capacity_probe",
        ReliablePathCommand::ResetAndCloseStream { .. } => "reset_and_close_stream",
        ReliablePathCommand::CloseStream(_) => "close_stream",
    }
}

#[cfg(feature = "lab-diagnostics")]
fn reliable_path_frame_kind(frame: &Frame) -> &'static str {
    match frame {
        Frame::SessionHello { .. } => "session_hello",
        Frame::SessionAuth { .. } => "session_auth",
        Frame::SessionReady => "session_ready",
        Frame::SessionClose { .. } => "session_close",
        Frame::PathJoin { .. } => "path_join",
        Frame::PathStatus { .. } => "path_status",
        Frame::PathDrain { .. } => "path_drain",
        Frame::PathClose { .. } => "path_close",
        Frame::PathProofData { .. } => "path_proof_data",
        Frame::PathProofAck { .. } => "path_proof_ack",
        Frame::PathCapacityData { .. } => "path_capacity_data",
        Frame::PathCapacityFinish { .. } => "path_capacity_finish",
        Frame::PathCapacityReceipt { .. } => "path_capacity_receipt",
        Frame::OpenStream { .. } => "open_stream",
        Frame::OpenStreamRepair { .. } => "open_stream_repair",
        Frame::StreamData { .. } => "stream_data",
        Frame::StreamAck { .. } => "stream_ack",
        Frame::StreamRequalifyData { .. } => "stream_requalify_data",
        Frame::StreamRequalifyAck { .. } => "stream_requalify_ack",
        Frame::StreamMaxData { .. } => "stream_max_data",
        Frame::StreamFeedbackProbe { .. } => "stream_feedback_probe",
        Frame::StreamFeedbackReceipt { .. } => "stream_feedback_receipt",
        Frame::StreamReturnPlanFinal { .. } => "stream_return_plan_final",
        Frame::StreamFin { .. } => "stream_fin",
        Frame::StreamDetach { .. } => "stream_detach",
        Frame::StreamReset { .. } => "stream_reset",
        Frame::OpenDatagramFlow { .. } => "open_dgram_flow",
        Frame::DatagramData { .. } => "datagram_data",
        Frame::DatagramClose { .. } => "datagram_close",
        Frame::DatagramFeedback { .. } => "datagram_feedback",
        Frame::OpenIpTunnel { .. } => "open_ip_tunnel",
        Frame::IpTunnelReady { .. } => "ip_tunnel_ready",
        Frame::IpPacket { .. } => "ip_packet",
        Frame::IpTunnelClose { .. } => "ip_tunnel_close",
        Frame::PathMetrics { .. } => "path_metrics",
        Frame::Ping { .. } => "ping",
        Frame::Pong { .. } => "pong",
        Frame::PeerStatusRequest { .. } => "peer_status_request",
        Frame::PeerStatusResponse { .. } => "peer_status_response",
    }
}

#[cfg(test)]
#[path = "tests_queue.rs"]
mod tests;

// Kept beside the implementation so queue-credit/lifetime assertions need no
// production accessor into Tokio channels or native-owner fields.
#[cfg(test)]
mod datagram_priority_slot_tests {
    use super::*;
    use crate::model::carrier_rate_authority::CarrierRateAuthorityScope;
    use crate::protocol::{DatagramId, PathMetricDirection};
    use bytes::Bytes;
    use std::future::Future;

    fn response(flow: u64) -> Frame {
        Frame::DatagramData {
            flow_id: DatagramFlowId(flow),
            datagram_id: DatagramId(1),
            ttl_ms: 1000,
            payload: Bytes::from_static(b"response"),
        }
    }

    fn native_authority() -> Arc<NativeCarrierRateAuthorityHandle> {
        NativeCarrierRateAuthorityHandle::from_observation_for_test(
            CarrierRateAuthorityScope::new(
                CarrierPathInstanceId::from_raw(1701),
                PathMetricDirection::ServerToClient,
            ),
            8_000_000,
            1,
            1,
            Some(8_000_000),
        )
        .unwrap()
    }

    #[tokio::test]
    async fn response_slot_wakes_on_dequeue_before_writer_releases_bytes() {
        let (commands, mut receivers) = reliable_path_command_channels(1);
        commands
            .try_enqueue_admitted_frame(
                Frame::StreamData {
                    stream_id: StreamId(1),
                    offset: 0,
                    payload: Bytes::from_static(b"held by the exclusive writer"),
                },
                TrafficClass::Latency,
            )
            .unwrap();
        let queue = commands.datagram_priority_queue();
        let (parked_tx, parked_rx) = tokio::sync::oneshot::channel();
        let waiter = tokio::spawn(async move {
            let wait = queue.reserve();
            tokio::pin!(wait);
            let mut parked = Some(parked_tx);
            std::future::poll_fn(|cx| {
                let poll = wait.as_mut().poll(cx);
                if let Some(parked) = parked.take() {
                    assert!(poll.is_pending(), "priority queue starts full");
                    parked.send(()).unwrap();
                }
                poll
            })
            .await
        });
        parked_rx.await.unwrap();
        let notify = commands.capacity_notify();
        let accounting_changed = notify.notified();
        tokio::pin!(accounting_changed);
        assert!(futures::poll!(&mut accounting_changed).is_pending());
        let held_write = try_recv_reliable_path_command(&mut receivers).unwrap();
        let held_bytes = reliable_path_command_pending_bytes(&held_write);
        assert!(held_bytes > 0);
        let slot = tokio::time::timeout(Duration::from_secs(5), waiter)
            .await
            .expect("real dequeue must wake semaphore waiter")
            .unwrap()
            .unwrap();
        assert_eq!(commands.pending_bytes(), held_bytes as u64);
        assert_eq!(commands.writer_pending_bytes(), held_bytes as u64);
        assert!(
            futures::poll!(&mut accounting_changed).is_pending(),
            "no writer-byte release or synthetic accounting wake was needed"
        );
        commands
            .bind_datagram_priority_slot(slot, response(2))
            .unwrap()
            .commit();
        let queued = try_recv_reliable_path_command(&mut receivers).unwrap();
        assert!(matches!(
            queued,
            ReliablePathCommand::SendFrame(Frame::DatagramData {
                flow_id: DatagramFlowId(2),
                ..
            })
        ));
        receivers.release_pending_command_bytes(reliable_path_command_pending_bytes(&queued));
        receivers.release_pending_command_bytes(held_bytes);
        drop(held_write);
        assert_eq!(commands.pending_bytes(), 0);
    }

    #[tokio::test]
    async fn raw_slot_release_wakes_the_frame_lane_even_before_reserve_returns() {
        for collected in [true, false] {
            let (commands, mut rx) = reliable_path_command_channels(1);
            let queue = commands.datagram_priority_queue();
            let held = queue.clone().reserve().await.unwrap();
            let mut pending = Box::pin(queue.reserve());
            assert!(futures::poll!(&mut pending).is_pending());
            drop(held);
            // The grant is assigned but the future has not been polled.
            let mut wait = std::pin::pin!(
                commands.enqueue_admitted_frame(response(1), TrafficClass::RealtimeDatagram)
            );
            assert!(futures::poll!(&mut wait).is_pending());
            if collected {
                drop(pending.await.unwrap());
            } else {
                drop(pending);
            }
            assert!(matches!(
                futures::poll!(wait),
                std::task::Poll::Ready(Ok(()))
            ));
            assert!(try_recv_reliable_path_command(&mut rx).is_some());
        }
    }
    #[tokio::test]
    async fn cancelling_pending_and_ready_response_slots_returns_exact_credit() {
        let (commands, mut receivers) = reliable_path_command_channels(1);
        commands
            .try_enqueue_admitted_frame(response(1), TrafficClass::RealtimeDatagram)
            .unwrap();
        let queue = commands.datagram_priority_queue();
        let mut cancelled = Box::pin(queue.clone().reserve());
        let mut survivor = Box::pin(queue.clone().reserve());
        assert!(futures::poll!(&mut cancelled).is_pending());
        assert!(futures::poll!(&mut survivor).is_pending());
        drop(cancelled);
        let queued = try_recv_reliable_path_command(&mut receivers).unwrap();
        receivers.release_pending_command_bytes(reliable_path_command_pending_bytes(&queued));
        let slot = tokio::time::timeout(Duration::from_secs(5), survivor)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(commands.priority.capacity(), 0);
        assert!(
            commands
                .metrics
                .datagram_retirements
                .lock()
                .unwrap()
                .is_empty(),
            "raw queue credit must not create Product flow admission"
        );
        let mut next = Box::pin(queue.reserve());
        assert!(futures::poll!(&mut next).is_pending());
        drop(slot);
        let returned = tokio::time::timeout(Duration::from_secs(5), next)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(commands.priority.capacity(), 0);
        drop(returned);
        assert_eq!(commands.priority.capacity(), 1);
        assert_eq!(commands.pending_bytes(), 0);
    }

    #[tokio::test]
    async fn response_slot_rejects_other_queue_and_non_datagram_without_leaking_credit() {
        let (a, mut incoming_a) = reliable_path_command_channels(1);
        let (b, mut incoming_b) = reliable_path_command_channels(1);
        let slot = a.datagram_priority_queue().reserve().await.unwrap();
        assert!(matches!(
            b.bind_datagram_priority_slot(slot, response(1)),
            Err(RuntimeError::Protocol(
                "response slot belongs to another priority queue"
            ))
        ));
        assert_eq!(a.priority.capacity(), 1);
        assert_eq!(b.priority.capacity(), 1);
        let slot = a.datagram_priority_queue().reserve().await.unwrap();
        assert!(matches!(
            a.bind_datagram_priority_slot(slot, Frame::Ping { nonce: 1 }),
            Err(RuntimeError::Protocol(
                "response slot requires DatagramData"
            ))
        ));
        assert_eq!(a.priority.capacity(), 1);
        assert!(try_recv_reliable_path_command(&mut incoming_a).is_none());
        assert!(try_recv_reliable_path_command(&mut incoming_b).is_none());
    }

    #[tokio::test]
    async fn raw_ready_response_slot_is_not_admission_after_close_drain_or_failure() {
        for transition in 0..3 {
            let (commands, mut receivers) = reliable_path_command_channels(1);
            let slot = commands.datagram_priority_queue().reserve().await.unwrap();
            match transition {
                // Exercise Tokio receiver.close independently of Product state.
                0 => receivers.priority.close(),
                1 => commands.begin_path_drain(),
                _ => commands.terminate_failed_path(),
            }
            assert!(matches!(
                commands.bind_datagram_priority_slot(slot, response(1)),
                Err(RuntimeError::ReliablePathSessionClosed)
            ));
            assert!(try_recv_reliable_path_command(&mut receivers).is_none());
            assert_eq!(commands.pending_bytes(), 0);
            assert!(
                commands
                    .metrics
                    .datagram_retirements
                    .lock()
                    .unwrap()
                    .is_empty()
            );
        }
    }

    #[tokio::test]
    async fn already_bound_borrowed_and_owned_response_reservations_keep_planned_drain() {
        for owned in [false, true] {
            let (commands, mut receivers) = reliable_path_command_channels(1);
            let reservation = if owned {
                let slot = commands.datagram_priority_queue().reserve().await.unwrap();
                commands
                    .bind_datagram_priority_slot(slot, response(1))
                    .unwrap()
            } else {
                commands
                    .try_reserve_admitted_frame(response(1), TrafficClass::RealtimeDatagram)
                    .unwrap()
            };
            receivers.close_for_path_drain();
            reservation.commit();
            let command = recv_reliable_path_command_during_drain(&mut receivers)
                .await
                .unwrap();
            assert!(matches!(
                command,
                ReliablePathCommand::SendFrame(Frame::DatagramData { .. })
            ));
            receivers.release_pending_command_bytes(reliable_path_command_pending_bytes(&command));
            assert!(
                recv_reliable_path_command_during_drain(&mut receivers)
                    .await
                    .is_none()
            );
            assert_eq!(commands.pending_bytes(), 0);
        }
    }

    #[tokio::test]
    async fn raw_response_slot_cannot_bypass_flow_retirement_and_sibling_still_works() {
        let (commands, mut receivers) = reliable_path_command_channels(1);
        let slot = commands.datagram_priority_queue().reserve().await.unwrap();
        commands
            .retire_server_datagram_flow(DatagramFlowId(1))
            .unwrap();
        assert!(matches!(
            commands.bind_datagram_priority_slot(slot, response(1)),
            Err(RuntimeError::ReliablePathRetired)
        ));
        let sibling = commands.datagram_priority_queue().reserve().await.unwrap();
        commands
            .bind_datagram_priority_slot(sibling, response(2))
            .unwrap()
            .commit();
        let close = try_recv_reliable_path_command(&mut receivers).unwrap();
        assert!(matches!(
            close,
            ReliablePathCommand::SendFrame(Frame::DatagramClose {
                flow_id: DatagramFlowId(1)
            })
        ));
        receivers.release_pending_command_bytes(reliable_path_command_pending_bytes(&close));
        let command = try_recv_reliable_path_command(&mut receivers).unwrap();
        assert!(matches!(
            command,
            ReliablePathCommand::SendFrame(Frame::DatagramData {
                flow_id: DatagramFlowId(2),
                ..
            })
        ));
        receivers.release_pending_command_bytes(reliable_path_command_pending_bytes(&command));
    }

    #[tokio::test]
    async fn response_queue_identity_follows_writer_not_shared_native_authority() {
        let native = native_authority();
        let (a, _incoming_a) = reliable_path_command_channels(1);
        let (b, _incoming_b) = reliable_path_command_channels(1);
        let a = a.with_native_rate_authority(native.clone());
        let b = b.with_native_rate_authority(native);
        let sibling = a.for_new_attachment(StreamId(2));
        assert!(Arc::ptr_eq(
            a.native_rate_authority().unwrap(),
            b.native_rate_authority().unwrap()
        ));
        assert!(
            a.datagram_priority_queue()
                .same_queue(&sibling.datagram_priority_queue())
        );
        assert!(
            !a.datagram_priority_queue()
                .same_queue(&b.datagram_priority_queue())
        );
        let held_a = a.datagram_priority_queue().reserve().await.unwrap();
        let mut same = Box::pin(sibling.datagram_priority_queue().reserve());
        assert!(futures::poll!(&mut same).is_pending());
        let held_b = tokio::time::timeout(
            Duration::from_secs(5),
            b.datagram_priority_queue().reserve(),
        )
        .await
        .unwrap()
        .unwrap();
        drop(held_a);
        drop(
            tokio::time::timeout(Duration::from_secs(5), same)
                .await
                .unwrap()
                .unwrap(),
        );
        drop(held_b);
    }

    #[tokio::test]
    async fn weak_response_queue_alone_does_not_keep_actor_input_open() {
        let (commands, mut receivers) = reliable_path_command_channels(1);
        let queue = commands.datagram_priority_queue();
        drop(commands);
        assert!(
            tokio::time::timeout(Duration::from_secs(5), receivers.priority.recv())
                .await
                .unwrap()
                .is_none()
        );
        assert!(matches!(
            queue.reserve().await,
            Err(RuntimeError::ReliablePathSessionClosed)
        ));
    }

    #[tokio::test]
    async fn retired_zero_byte_envelope_releases_slot_without_accounting_notification() {
        let (commands, mut receivers) = reliable_path_command_channels(1);
        commands
            .try_enqueue_admitted_frame(response(1), TrafficClass::RealtimeDatagram)
            .unwrap();
        commands
            .retire_server_datagram_flow(DatagramFlowId(1))
            .unwrap();
        let close = try_recv_reliable_path_command(&mut receivers).unwrap();
        assert!(matches!(
            close,
            ReliablePathCommand::SendFrame(Frame::DatagramClose { .. })
        ));
        receivers.release_pending_command_bytes(reliable_path_command_pending_bytes(&close));
        assert_eq!(commands.priority.capacity(), 0);
        let mut wait = Box::pin(commands.datagram_priority_queue().reserve());
        assert!(futures::poll!(&mut wait).is_pending());
        let notify = commands.capacity_notify();
        let accounting_changed = notify.notified();
        tokio::pin!(accounting_changed);
        assert!(futures::poll!(&mut accounting_changed).is_pending());
        // Actual actor dequeue discards the retired envelope. Its pacing charge
        // is zero, so the generic byte-release Notify is deliberately silent.
        assert!(try_recv_reliable_path_command(&mut receivers).is_none());
        let slot = tokio::time::timeout(Duration::from_secs(5), wait)
            .await
            .unwrap()
            .unwrap();
        assert!(futures::poll!(&mut accounting_changed).is_pending());
        commands
            .bind_datagram_priority_slot(slot, response(2))
            .unwrap()
            .commit();
        assert!(matches!(
            try_recv_reliable_path_command(&mut receivers),
            Some(ReliablePathCommand::SendFrame(Frame::DatagramData {
                flow_id: DatagramFlowId(2),
                ..
            }))
        ));
    }

    #[tokio::test]
    async fn weak_queue_pending_wait_and_ready_slot_do_not_pin_sender_native_or_attachment() {
        for pending in [false, true] {
            let native = native_authority();
            let weak_native = Arc::downgrade(&native);
            let (commands, receivers) = reliable_path_command_channels(1);
            let commands = commands
                .with_native_rate_authority(native)
                .for_new_attachment(StreamId(1));
            let weak_attachment = Arc::downgrade(commands.attachment.as_ref().unwrap());
            let weak_metrics = Arc::downgrade(&commands.metrics);
            if pending {
                // Fill the actual queue without a sender attachment/native owner.
                // Queued envelopes legitimately retain their own metrics until drop.
                assert!(
                    commands
                        .priority
                        .try_send(QueuedReliablePathCommand::new(
                            ReliablePathCommand::SendFrame(response(1)),
                            0,
                            commands.metrics.clone(),
                            None,
                        ))
                        .is_ok()
                );
            }
            let queue = commands.datagram_priority_queue();
            let mut wait = Box::pin(queue.clone().reserve());
            let ready = if pending {
                assert!(futures::poll!(&mut wait).is_pending());
                None
            } else {
                Some(wait.as_mut().await.unwrap())
            };
            drop(commands);
            assert!(weak_native.upgrade().is_none());
            assert!(weak_attachment.upgrade().is_none());
            drop(receivers);
            assert!(
                weak_metrics.upgrade().is_none(),
                "raw channel credit must not retain receiver/native-commitment metadata"
            );
            if pending {
                assert!(matches!(
                    wait.await,
                    Err(RuntimeError::ReliablePathSessionClosed)
                ));
            }
            drop(ready);
            assert!(matches!(
                queue.reserve().await,
                Err(RuntimeError::ReliablePathSessionClosed)
            ));
        }
    }
}

#[cfg(test)]
mod datagram_source_identity_tests {
    use super::*;

    #[test]
    #[allow(
        clippy::mutable_key_type,
        reason = "hash and equality use immutable allocation identity, independently of queue contents"
    )]
    fn response_source_uses_actual_priority_lane_and_weak_exact_queue_identity() {
        let (commands, mut incoming) = reliable_path_command_channels(1);
        let (other, _other_incoming) = reliable_path_command_channels(1);
        let key = commands.datagram_priority_queue();
        let allocation = Arc::downgrade(&commands.metrics);
        let mut keys = std::collections::HashSet::new();
        assert!(keys.insert(key.clone()));
        assert!(!keys.insert(commands.clone().datagram_priority_queue()));
        assert!(keys.insert(other.datagram_priority_queue()));
        assert!(commands.server_datagram_admission_open());
        incoming.data.close();
        assert!(!commands.product_admission_active());
        assert!(
            commands.server_datagram_admission_open(),
            "data-only closure is not priority termination evidence"
        );
        incoming.priority.close();
        assert!(!commands.server_datagram_admission_open());
        drop(commands);
        drop(incoming);
        assert!(
            allocation.upgrade().is_none(),
            "queue keys retain no metrics/native owner"
        );
        assert!(
            keys.contains(&key),
            "allocation Weak preserves hash identity after destruction"
        );
    }
}
