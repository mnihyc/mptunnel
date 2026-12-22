use crate::model::multipath::OwnerFallbackClock;
use crate::model::path::RelayPathInstance;
use crate::model::timing::{ReliableDataAckGapTiming, reliable_path_stale_interval};
use crate::mux::stream::{
    ReceiveOutcome, ReliableRecvStream, ReliableSendStream, StreamError, ValidatedStreamAck,
    validate_stream_ack,
};
use crate::protocol::frame::{
    normalize_offset_ranges, offset_ranges_not_covered, reliable_stream_frame_extent,
};
use crate::protocol::{Frame, OffsetRange, StreamId, UnderlayProtocol};
use crate::runtime::error::RuntimeError;
use crate::runtime::sender::ServerReinjectionOutputIdentity;
use crate::scheduler::PathSnapshot;
use bytes::Bytes;
use smallvec::SmallVec;
use std::time::{Duration, Instant};
use tokio::io::{AsyncRead, AsyncReadExt};
#[cfg(test)]
use tokio::io::{AsyncWrite, AsyncWriteExt};

// Relay I/O orchestrates reads, writes, and feedback timing. It observes queue
// counters but delegates product admission limits to their policy modules.

/// Starts one relay ACK transaction by freezing its send-assignment extent.
///
/// Both client and server actors call this before touching any ACK-owned state.
pub(in crate::runtime) fn begin_reliable_stream_ack(
    send_stream: &ReliableSendStream,
    scope_start: Option<u64>,
    ranges: Vec<OffsetRange>,
) -> Result<ValidatedStreamAck, StreamError> {
    validate_stream_ack(scope_start, ranges, send_stream.next_offset())
}

pub(in crate::runtime) fn stream_ack_gap_reinjection_allowed(
    has_multipath_reinjection_alternative: bool,
    ack_gap_reinjection_ready: bool,
) -> bool {
    if !has_multipath_reinjection_alternative {
        return false;
    }
    ack_gap_reinjection_ready
}

pub(in crate::runtime) fn stream_ack_ranges_expose_authoritative_gap(gaps: &[OffsetRange]) -> bool {
    !gaps.is_empty()
}

/// Explicit, still-unacknowledged negative evidence for one Product direction.
/// Positive coverage is owned by the send cache's complement, not duplicated
/// here. Disjoint scopes never authorize the unknown interval between them.
/// Each surviving gap ends at acknowledged coverage, so within one normalized
/// retained-cache component it can cover only a suffix. Gap state is therefore
/// bounded by current cache support, not the number of lifetime ACK reports.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub(in crate::runtime) struct AuthoritativeStreamAckSnapshot {
    gaps: Vec<OffsetRange>,
}

/// A scoped receiver report for one exact retained frontier quantum.
///
/// Only `AuthoritativeStreamAckSnapshot` constructs this evidence. Applied gap
/// facts survive until positive Product ACK removes their bytes. A holder MUST
/// still revalidate the exact retained frame and Original assignment identities
/// at Apply: matching the stream/frontier here does not prove that an interior
/// partial ACK left every byte outstanding. No native or timer fact grants this
/// authority, and growing a disjoint ACK scope does not refresh its identity.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(in crate::runtime) struct ReportedFrontierGap {
    stream_id: StreamId,
    range: OffsetRange,
}

impl ReportedFrontierGap {
    pub(in crate::runtime) fn matches_frontier(
        self,
        send_stream: &ReliableSendStream,
        range: OffsetRange,
    ) -> bool {
        self.stream_id == send_stream.stream_id()
            && self.range == range
            && range.start == send_stream.data_ack_frontier()
    }
}

impl AuthoritativeStreamAckSnapshot {
    /// Only the earliest normalized gap can contain the current retained head.
    /// Unknown or unscoped positive receipt does not establish this predicate.
    pub(in crate::runtime) fn reports_frontier(&self, send_stream: &ReliableSendStream) -> bool {
        self.first_gap().is_some_and(|gap| {
            gap.start <= send_stream.data_ack_frontier()
                && gap.end > send_stream.data_ack_frontier()
        })
    }

    pub(in crate::runtime) fn prove_frontier_gap(
        &self,
        send_stream: &ReliableSendStream,
        range: OffsetRange,
    ) -> Option<ReportedFrontierGap> {
        (range.start == send_stream.data_ack_frontier()
            && range.end > range.start
            && range.end <= send_stream.next_offset()
            && self
                .first_gap()
                .is_some_and(|gap| gap.start <= range.start && gap.end >= range.end))
        .then_some(ReportedFrontierGap {
            stream_id: send_stream.stream_id(),
            range,
        })
    }

    pub(in crate::runtime) fn has_gaps(&self) -> bool {
        !self.gaps.is_empty()
    }

    pub(in crate::runtime) fn gaps(&self) -> &[OffsetRange] {
        &self.gaps
    }

    pub(in crate::runtime) fn first_gap(&self) -> Option<OffsetRange> {
        self.gaps.first().copied()
    }

    pub(in crate::runtime) fn gap_at(&self, offset: u64) -> Option<OffsetRange> {
        self.gaps
            .iter()
            .copied()
            .find(|gap| gap.start <= offset && offset < gap.end)
    }

    /// Returns true when this logical stream has already applied every
    /// positive and negative fact carried by `ack`.
    ///
    /// Retained ACK state is shared across attachments. Redundant publication
    /// must therefore be idempotent at this owner rather than re-running
    /// cache, flight, and recovery mutations once per carrier.
    pub(in crate::runtime) fn subsumes(
        &self,
        ack: &ValidatedStreamAck,
        send_stream: &ReliableSendStream,
    ) -> bool {
        if send_stream.has_unacknowledged_ranges(ack.ranges()) {
            return false;
        }
        let Some(scope) = validated_ack_scope(ack) else {
            return true;
        };
        offset_ranges_not_covered(&send_stream.retained_ranges_in_scope(scope), &self.gaps)
            .is_empty()
    }

    fn update(&mut self, ack: &ValidatedStreamAck, send_stream: &ReliableSendStream) -> bool {
        let mut next = offset_ranges_not_covered(&self.gaps, ack.ranges());
        if let Some(scope) = validated_ack_scope(ack) {
            next.extend(send_stream.retained_ranges_in_scope(scope));
        }
        let next = normalize_offset_ranges(next);
        let changed = next != self.gaps;
        self.gaps = next;
        changed
    }
}

fn validated_ack_scope(ack: &ValidatedStreamAck) -> Option<OffsetRange> {
    Some(OffsetRange {
        start: ack.scope_start()?,
        end: ack.ranges().last()?.end,
    })
}

pub(in crate::runtime) fn update_reinjection_authoritative_ack_snapshot(
    stored: &mut AuthoritativeStreamAckSnapshot,
    ack: &ValidatedStreamAck,
    send_stream_after_ack: &ReliableSendStream,
) -> bool {
    stored.update(ack, send_stream_after_ack)
}

#[cfg(test)]
pub(in crate::runtime) fn stream_ack_gap_reinjection_frames(
    send_stream: &ReliableSendStream,
    ranges: &[OffsetRange],
    byte_limit: usize,
    has_multipath_reinjection_alternative: bool,
    ack_gap_reinjection_ready: bool,
) -> Vec<Frame> {
    if stream_ack_ranges_expose_authoritative_gap(ranges)
        && stream_ack_gap_reinjection_allowed(
            has_multipath_reinjection_alternative,
            ack_gap_reinjection_ready,
        )
    {
        send_stream.retransmission_frames_for_ranges(ranges, byte_limit)
    } else {
        Vec::new()
    }
}

#[cfg(test)]
pub(in crate::runtime) fn stream_ack_gap_reinjection_frames_normalized(
    send_stream: &ReliableSendStream,
    ranges: &[OffsetRange],
    byte_limit: usize,
    frontier_frame_limit: usize,
    has_multipath_reinjection_alternative: bool,
    ack_gap_reinjection_ready: bool,
) -> Vec<Frame> {
    if stream_ack_ranges_expose_authoritative_gap(ranges)
        && stream_ack_gap_reinjection_allowed(
            has_multipath_reinjection_alternative,
            ack_gap_reinjection_ready,
        )
    {
        preserve_reinjection_frontier_quantum(
            send_stream.retransmission_frames_for_ranges(ranges, byte_limit),
            frontier_frame_limit,
        )
    } else {
        Vec::new()
    }
}

/// Builds only the exact lowest omitted Product extent. For a live owner this
/// ranked frontier is also the complete Apply extent; target headroom cannot
/// widen it after selection.
pub(in crate::runtime) fn stream_ack_gap_frontier_reinjection_frames_normalized(
    send_stream: &ReliableSendStream,
    ranges: &[OffsetRange],
    byte_limit: usize,
    has_multipath_reinjection_alternative: bool,
    ack_gap_reinjection_ready: bool,
) -> Vec<Frame> {
    if !stream_ack_ranges_expose_authoritative_gap(ranges)
        || !stream_ack_gap_reinjection_allowed(
            has_multipath_reinjection_alternative,
            ack_gap_reinjection_ready,
        )
    {
        return Vec::new();
    }
    let Some((start, end)) = first_proven_ack_gap(ranges) else {
        return Vec::new();
    };
    send_stream.retransmission_frames_for_ranges(&[OffsetRange { start, end }], byte_limit)
}

/// Keeps recovery observe/decide/apply on the same lowest-missing quantum.
///
/// The caller must already bound the total Apply range. This helper preserves
/// the first scoring-quantum boundary when a retained storage frame crosses
/// it; any supplied suffix remains present and therefore gains no authority
/// from this helper.
pub(in crate::runtime) fn preserve_reinjection_frontier_quantum(
    frames: Vec<Frame>,
    frontier_frame_limit: usize,
) -> Vec<Frame> {
    let mut frames = frames.into_iter();
    let Some(first) = frames.next() else {
        return Vec::new();
    };
    let mut preserved = Vec::with_capacity(frames.len().saturating_add(2));
    match first {
        Frame::StreamData {
            stream_id,
            offset,
            payload,
        } if payload.len() > frontier_frame_limit.max(1) => {
            let split = frontier_frame_limit.max(1);
            preserved.push(Frame::StreamData {
                stream_id,
                offset,
                payload: payload.slice(..split),
            });
            preserved.push(Frame::StreamData {
                stream_id,
                offset: offset.saturating_add(split as u64),
                payload: payload.slice(split..),
            });
        }
        first => preserved.push(first),
    }
    preserved.extend(frames);
    preserved
}

/// Returns the cached frames for one exact contiguous Product range, or fails
/// closed if retained cache coverage has any hole.
///
/// Frame boundaries are storage details: callers score the requested byte
/// extent, then use the real first frame only as the native enqueue witness.
pub(in crate::runtime) fn exact_contiguous_retransmission_frames(
    send_stream: &ReliableSendStream,
    range: OffsetRange,
) -> Option<Vec<Frame>> {
    if range.is_empty() {
        return None;
    }
    let byte_limit = usize::try_from(range.end.saturating_sub(range.start)).ok()?;
    let frames = send_stream.retransmission_frames_for_ranges(&[range], byte_limit);
    let mut cursor = range.start;
    for frame in &frames {
        let (start, end, _) = reliable_stream_frame_extent(frame)?;
        if start != cursor || end > range.end || start >= end {
            return None;
        }
        cursor = end;
    }
    (cursor == range.end).then_some(frames)
}

#[cfg(test)]
pub(in crate::runtime) fn stream_final_offset_tail_reinjection_frames_normalized(
    send_stream: &ReliableSendStream,
    ranges: &[OffsetRange],
    byte_limit: usize,
    final_offset_known: bool,
    final_tail_stall_ready: bool,
) -> Vec<Frame> {
    if !final_offset_known || !final_tail_stall_ready || byte_limit == 0 {
        return Vec::new();
    }
    let next_offset = send_stream.next_offset();
    let Some(largest_ack_end) = ranges.iter().map(|range| range.end).max() else {
        return send_stream.retransmission_frames_for_ranges(
            &[OffsetRange {
                start: 0,
                end: next_offset,
            }],
            byte_limit,
        );
    };
    if largest_ack_end >= next_offset {
        return Vec::new();
    }
    send_stream.retransmission_frames_after_normalized_ack_frontier(ranges, byte_limit)
}

/// Persistent-gap identity and its immutable first-recovery deadline.
#[derive(Debug, Default)]
pub(in crate::runtime) struct ReliableAckGapReinjectionProgress {
    first_gap_start: Option<u64>,
    original_assignment_at: Option<Instant>,
    loss_at: Option<Instant>,
    fallback: OwnerFallbackClock,
    candidate_deadline: Option<Instant>,
}

/// Reconciles the actor's durable accepted-copy wake with one exact ledger
/// observation. A prior due deadline is returned once, while the observation
/// atomically installs any disjoint still-live successor deadline.
pub(in crate::runtime) fn reconcile_accepted_copy_wake(
    wake_at: &mut Option<Instant>,
    observed: Option<Instant>,
    now: Instant,
) -> bool {
    let due = accepted_copy_wake_is_due(*wake_at, now);
    *wake_at = observed;
    due
}

/// A committed accepted-copy deadline takes precedence over topology work at
/// the exact due boundary.
pub(in crate::runtime) fn accepted_copy_wake_is_due(
    wake_at: Option<Instant>,
    now: Instant,
) -> bool {
    wake_at.is_some_and(|deadline| deadline <= now)
}

/// Retains the earliest deadline returned by successful carrier commits in
/// the current actor turn. This closes the interval between command commit
/// and the next ledger observation, including when the deadline has already
/// elapsed before that observation.
pub(in crate::runtime) fn retain_accepted_copy_wake(
    wake_at: &mut Option<Instant>,
    accepted_copy_deadline: Instant,
) {
    *wake_at = Some(wake_at.map_or(accepted_copy_deadline, |current| {
        current.min(accepted_copy_deadline)
    }));
}

/// One exact attachment with authoritative outstanding OriginalData.
#[derive(Debug, Clone, Copy)]
pub(in crate::runtime) struct ReliablePathStalenessObservation<Candidate> {
    candidate: Candidate,
    persistence: Duration,
    has_reinjection_path: bool,
}

impl<Candidate> ReliablePathStalenessObservation<Candidate> {
    pub(in crate::runtime) fn new(
        candidate: Candidate,
        has_reinjection_path: bool,
        underlay: Option<UnderlayProtocol>,
        path: Option<PathSnapshot>,
    ) -> Self {
        Self {
            candidate,
            persistence: reliable_path_stale_interval(underlay, path),
            has_reinjection_path,
        }
    }

    #[cfg(test)]
    fn with_persistence(
        candidate: Candidate,
        has_reinjection_path: bool,
        persistence: Duration,
    ) -> Self {
        Self {
            candidate,
            persistence,
            has_reinjection_path,
        }
    }
}

/// Tracks an independent persistence clock for every exact attachment
/// incarnation.
///
/// TCP and QUIC recovery remain path-local. This state only decides when
/// connection-level reinjection may stop assigning new OriginalData to an
/// attachment. Gap repair or frontier movement on another attachment cannot
/// restart its clock.
#[derive(Debug)]
pub(in crate::runtime) struct ReliablePathStaleness<Candidate> {
    clocks: SmallVec<[ReliablePathStalenessClock<Candidate>; 4]>,
    next_deadline: Option<Instant>,
}

#[derive(Debug)]
struct ReliablePathStalenessClock<Candidate> {
    candidate: Candidate,
    deadline: Instant,
}

impl<Candidate> Default for ReliablePathStaleness<Candidate> {
    fn default() -> Self {
        Self {
            clocks: SmallVec::new(),
            next_deadline: None,
        }
    }
}

pub(in crate::runtime) type ReliableRequestPathStaleness = ReliablePathStaleness<RelayPathInstance>;
pub(in crate::runtime) type ReliableResponsePathStaleness =
    ReliablePathStaleness<ServerReinjectionOutputIdentity>;

impl<Candidate: Copy + Eq> ReliablePathStaleness<Candidate> {
    fn refresh_next_deadline(&mut self) {
        self.next_deadline = self.clocks.iter().map(|clock| clock.deadline).min();
    }

    pub(in crate::runtime) fn stale_paths(
        &mut self,
        observations: &[ReliablePathStalenessObservation<Candidate>],
        made_progress: &[Candidate],
    ) -> SmallVec<[Candidate; 4]> {
        self.stale_paths_at(observations, made_progress, Instant::now())
    }

    pub(in crate::runtime) fn next_deadline(&self) -> Option<Instant> {
        self.next_deadline
    }

    fn stale_paths_at(
        &mut self,
        observations: &[ReliablePathStalenessObservation<Candidate>],
        made_progress: &[Candidate],
        now: Instant,
    ) -> SmallVec<[Candidate; 4]> {
        self.clocks.retain(|clock| {
            observations.iter().any(|observation| {
                observation.candidate == clock.candidate && observation.has_reinjection_path
            })
        });

        let mut stale = SmallVec::<[Candidate; 4]>::new();
        for observation in observations
            .iter()
            .filter(|observation| observation.has_reinjection_path)
        {
            if stale.contains(&observation.candidate) {
                continue;
            }
            let Some(clock) = self
                .clocks
                .iter_mut()
                .find(|clock| clock.candidate == observation.candidate)
            else {
                self.clocks.push(ReliablePathStalenessClock {
                    candidate: observation.candidate,
                    deadline: now + observation.persistence,
                });
                continue;
            };
            if made_progress.contains(&observation.candidate) {
                clock.deadline = now + observation.persistence;
            }
            if clock.deadline <= now {
                stale.push(observation.candidate);
            }
        }
        self.refresh_next_deadline();
        stale
    }
}

impl ReliableAckGapReinjectionProgress {
    // One observation must carry its full causal timing envelope atomically.
    #[allow(clippy::too_many_arguments)]
    pub(in crate::runtime) fn observe_recovery_timing(
        &mut self,
        normalized_ranges: &[OffsetRange],
        has_multipath_reinjection_alternative: bool,
        observed_timing: Option<ReliableDataAckGapTiming>,
        alternate_completion: Option<Duration>,
        owner_completion: Option<Duration>,
        observed_at: Instant,
    ) -> Option<Instant> {
        if !self.retain_gap_identity(normalized_ranges, has_multipath_reinjection_alternative) {
            self.candidate_deadline = None;
            return None;
        }
        if let Some(observed_timing) = observed_timing {
            if self.original_assignment_at != Some(observed_timing.assignment_at) {
                self.original_assignment_at = Some(observed_timing.assignment_at);
                self.loss_at = None;
                self.fallback = OwnerFallbackClock::default();
                self.candidate_deadline = None;
            }
            if let Some(loss_at) = observed_timing.loss_at {
                self.loss_at = Some(self.loss_at.map_or(loss_at, |current| current.min(loss_at)));
            }
        }
        let fallback = self
            .fallback
            .observe(observed_timing.map(|timing| timing.fallback_at));

        // Owner clocks remain monotonic for the exact assignment, but target
        // eligibility is current. A slower replacement must not inherit an
        // early target's completion claim.
        self.candidate_deadline = fallback.and_then(|fallback_at| {
            ReliableDataAckGapTiming {
                assignment_at: self.original_assignment_at?,
                loss_at: self.loss_at,
                fallback_at,
            }
            .target_deadline(alternate_completion, owner_completion, observed_at)
        });
        self.candidate_deadline
    }

    pub(in crate::runtime) fn reinjection_ready(
        &mut self,
        normalized_ranges: &[OffsetRange],
        has_multipath_reinjection_alternative: bool,
        measured_reinjection_ready: bool,
    ) -> bool {
        self.reinjection_ready_at(
            normalized_ranges,
            has_multipath_reinjection_alternative,
            measured_reinjection_ready,
            Instant::now(),
        )
    }

    fn reinjection_ready_at(
        &mut self,
        normalized_ranges: &[OffsetRange],
        has_multipath_reinjection_alternative: bool,
        measured_reinjection_ready: bool,
        _now: Instant,
    ) -> bool {
        if !self.retain_gap_identity(normalized_ranges, has_multipath_reinjection_alternative) {
            return false;
        }
        if !measured_reinjection_ready {
            return false;
        }
        true
    }

    pub(in crate::runtime) fn next_reinjection_deadline(&self) -> Option<Instant> {
        self.candidate_deadline
    }

    /// The owner's carrier custody holds the gap until `until` (RFC 15.2.4):
    /// no repair is due before then, and the retained wake follows the hold.
    /// Only this wake is deferred. The next observation rechecks custody.
    pub(in crate::runtime) fn hold_until(&mut self, until: Instant) {
        self.candidate_deadline = Some(self.candidate_deadline.map_or(until, |at| at.max(until)));
        self.fallback.hold_until(until);
    }

    pub(in crate::runtime) fn original_owner_recovery_deadline(&self) -> Option<Instant> {
        self.fallback.deadline()
    }

    fn clear(&mut self) {
        *self = Self::default();
    }

    fn retain_gap_identity(
        &mut self,
        normalized_ranges: &[OffsetRange],
        has_multipath_reinjection_alternative: bool,
    ) -> bool {
        let Some(first_gap) = first_proven_ack_gap(normalized_ranges) else {
            self.clear();
            return false;
        };
        if self.first_gap_start != Some(first_gap.0) {
            self.clear();
            self.first_gap_start = Some(first_gap.0);
        }
        has_multipath_reinjection_alternative
    }
}

pub(in crate::runtime) fn first_proven_ack_gap(gaps: &[OffsetRange]) -> Option<(u64, u64)> {
    gaps.first().map(|gap| (gap.start, gap.end))
}

/// Re-enter session admission on reader wake. The local read is a
/// cancellation-safe single poll, including the opportunistic read path.
pub(super) async fn read_admitted_payload<S: AsyncRead + Unpin>(
    local: &mut S,
    buffer: &mut bytes::BytesMut,
    waiter: &mut crate::runtime::stream::SessionSendBufferWaiter,
    demand: &mut super::flow::ReliableRelayFlowDemandTracker,
    maximum: usize,
) -> (
    std::io::Result<(usize, Option<Bytes>)>,
    crate::runtime::stream::SessionSendBufferPermit,
) {
    #[cfg(feature = "lab-diagnostics")]
    let mut started = None;
    let (result, permit) = waiter
        .poll_with_capacity(maximum, |cx, bytes| {
            #[cfg(feature = "lab-diagnostics")]
            started.get_or_insert_with(Instant::now);
            let poll = std::pin::pin!(read_reliable_relay_payload(local, buffer, bytes, maximum))
                .as_mut()
                .poll(cx);
            let used = match &poll {
                std::task::Poll::Ready(Ok((n, _))) => *n,
                _ => 0,
            };
            demand.observe_read(maximum, bytes, used);
            poll
        })
        .await;
    #[cfg(feature = "lab-diagnostics")]
    if let (Some(at), Ok((read, _))) = (started, &result) {
        crate::lab_diagnostics::lab_perf_record("relay.local_read_wait", at.elapsed(), *read);
    }
    (result, permit)
}

pub(in crate::runtime) async fn read_reliable_relay_payload<S>(
    local: &mut S,
    buffer: &mut bytes::BytesMut,
    read_budget: usize,
    source_read_maximum: usize,
) -> std::io::Result<(usize, Option<Bytes>)>
where
    S: AsyncRead + Unpin,
{
    buffer.clear();
    // The grant limits this read; the pre-reservation source maximum sizes an
    // exhausted backing for subsequent reads. Consume all existing spare first:
    // previously split payloads may still own it, so early growth can pin mostly
    // unused allocations. A small grant must not become a separate chunk cap.
    if buffer.capacity() == 0 {
        buffer.reserve(source_read_maximum.max(read_budget).max(1));
    }
    let read = (&mut *local)
        .take(read_budget.max(1) as u64)
        .read_buf(buffer)
        .await?;
    if read == 0 {
        Ok((0, None))
    } else {
        Ok((read, Some(buffer.split_to(read).freeze())))
    }
}

#[cfg(test)]
pub(in crate::runtime) async fn write_delivered_payloads<S>(
    local: &mut S,
    delivered: &[Bytes],
) -> std::io::Result<usize>
where
    S: AsyncWrite + Unpin,
{
    let total_bytes = delivered
        .iter()
        .map(|chunk| chunk.len())
        .fold(0usize, usize::saturating_add);
    match delivered {
        [] => return Ok(0),
        [single] => {
            local.write_all(single).await?;
            return Ok(total_bytes);
        }
        _ => {}
    }

    let mut chunk_index = 0usize;
    let mut chunk_offset = 0usize;
    while chunk_index < delivered.len() {
        let mut slices = smallvec::SmallVec::<[std::io::IoSlice<'_>; 8]>::new();
        if chunk_offset < delivered[chunk_index].len() {
            slices.push(std::io::IoSlice::new(
                &delivered[chunk_index][chunk_offset..],
            ));
        }
        for chunk in delivered.iter().skip(chunk_index + 1) {
            if !chunk.is_empty() {
                slices.push(std::io::IoSlice::new(chunk.as_ref()));
                if slices.len() >= 8 {
                    break;
                }
            }
        }
        if slices.is_empty() {
            break;
        }
        let mut written = local.write_vectored(&slices).await?;
        if written == 0 {
            return Err(std::io::ErrorKind::WriteZero.into());
        }
        while written > 0 && chunk_index < delivered.len() {
            let remaining = delivered[chunk_index].len().saturating_sub(chunk_offset);
            if written < remaining {
                chunk_offset = chunk_offset.saturating_add(written);
                written = 0;
            } else {
                written = written.saturating_sub(remaining);
                chunk_index = chunk_index.saturating_add(1);
                chunk_offset = 0;
            }
        }
    }
    Ok(total_bytes)
}

/// Frames removed from one bounded relay-input queue in a single ready-only
/// turn. Payload ownership stays in the original items, so collecting a batch
/// never copies stream bytes or erases ingress-path metadata.
pub(in crate::runtime) struct ReadyStreamDataBatch<T> {
    // One frame is the normal latency-sensitive path and stays inline. A
    // stream that observes a real ready backlog grows this storage once and
    // reuses it for the rest of the relay lifetime.
    items: SmallVec<[T; 1]>,
    payload_bytes: usize,
    // Match the existing write_delivered_payloads vectored-write span. Larger
    // batches grow once per relay and retain their allocation.
    delivered: SmallVec<[Bytes; 8]>,
}

impl<T> ReadyStreamDataBatch<T> {
    pub(in crate::runtime) fn new() -> Self {
        Self {
            items: SmallVec::new(),
            payload_bytes: 0,
            delivered: SmallVec::new(),
        }
    }

    #[cfg(test)]
    pub(in crate::runtime) fn len(&self) -> usize {
        self.items.len()
    }

    #[cfg(test)]
    pub(in crate::runtime) fn payload_bytes(&self) -> usize {
        self.payload_bytes
    }

    fn prepare_collect(&mut self) {
        debug_assert!(self.items.is_empty());
        debug_assert!(self.delivered.is_empty());
        self.payload_bytes = 0;
    }

    /// Transfer validated contiguous payload to a persistent delivery cursor.
    /// The receive actor can then reuse its bounded collector while the target
    /// is blocked, without retaining a second queue of raw protocol frames.
    pub(super) fn take_delivery(&mut self) -> SmallVec<[Bytes; 8]> {
        self.payload_bytes = 0;
        std::mem::take(&mut self.delivered)
    }

    #[cfg(test)]
    fn item_capacity(&self) -> usize {
        self.items.capacity()
    }

    #[cfg(test)]
    fn items_spilled(&self) -> bool {
        self.items.spilled()
    }

    #[cfg(test)]
    fn delivered_spilled(&self) -> bool {
        self.delivered.spilled()
    }
}

#[derive(Debug, Clone, Copy)]
pub(in crate::runtime) struct ReadyStreamDataBatchBounds {
    pub(in crate::runtime) stream_id: StreamId,
    pub(in crate::runtime) receive_frontier: u64,
    pub(in crate::runtime) receive_limit: u64,
    pub(in crate::runtime) payload_limit: usize,
    pub(in crate::runtime) ready_items: usize,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(in crate::runtime) enum ReadyStreamDataDirection {
    ClientDownload,
    ServerUpload,
}

#[cfg(all(test, feature = "lab-diagnostics"))]
impl ReadyStreamDataDirection {
    fn metric(self) -> &'static str {
        match self {
            Self::ClientDownload => "relay.ready_stream_data_batch.client_download",
            Self::ServerUpload => "relay.ready_stream_data_batch.server_upload",
        }
    }

    fn label(self) -> &'static str {
        match self {
            Self::ClientDownload => "client_download",
            Self::ServerUpload => "server_upload",
        }
    }
}

/// Receive-state application completed for one ready batch, while local
/// delivery remains pending.
///
/// The deferred error remains owned here so the delivery owner can report it
/// after every successfully applied prefix has been transferred.
#[must_use = "an applied ready batch state must be consumed by its delivery owner"]
pub(in crate::runtime) struct ReadyStreamDataBatchApplyState {
    apply_error: Option<RuntimeError>,
    #[cfg(test)]
    flush_empty: bool,
    #[cfg(all(test, feature = "lab-diagnostics"))]
    direction: ReadyStreamDataDirection,
    #[cfg(all(test, feature = "lab-diagnostics"))]
    source_frames: usize,
    #[cfg(all(test, feature = "lab-diagnostics"))]
    source_payload_bytes: usize,
    #[cfg(all(test, feature = "lab-diagnostics"))]
    batch_started: Instant,
}

impl ReadyStreamDataBatchApplyState {
    #[cfg(test)]
    pub(in crate::runtime) fn has_apply_error(&self) -> bool {
        self.apply_error.is_some()
    }

    /// A persistent target cursor keeps the successful prefix; its owner must
    /// report this error only after that prefix has been written and flushed.
    pub(super) fn into_apply_error(self) -> Option<RuntimeError> {
        self.apply_error
    }
}

/// Collects only the exact in-order STREAM_DATA backlog visible after the
/// first dequeue. `ready_items` must be a queue-length snapshot taken at entry.
///
/// The caller supplies a borrowed frame view so attributed client items and
/// server registry items retain their native ownership shape. The first
/// non-data or non-contiguous item is returned unchanged as an ordering
/// boundary.
pub(in crate::runtime) fn collect_ready_stream_data_batch<T, N, V>(
    batch: &mut ReadyStreamDataBatch<T>,
    first: T,
    bounds: ReadyStreamDataBatchBounds,
    mut try_next: N,
    view: V,
) -> Option<T>
where
    N: FnMut() -> Option<T>,
    V: Fn(&T) -> Option<(StreamId, u64, usize)>,
{
    let ReadyStreamDataBatchBounds {
        stream_id,
        receive_frontier,
        receive_limit,
        payload_limit,
        ready_items,
    } = bounds;
    batch.prepare_collect();
    let Some((first_stream_id, first_offset, first_payload_bytes)) = view(&first) else {
        batch.items.push(first);
        return None;
    };
    let first_end = first_offset.checked_add(first_payload_bytes as u64);
    let first_is_eligible = first_stream_id == stream_id
        && first_offset == receive_frontier
        && first_payload_bytes > 0
        && first_payload_bytes <= payload_limit
        && first_end.is_some_and(|end| end <= receive_limit);
    batch.items.push(first);
    if !first_is_eligible {
        batch.payload_bytes = first_payload_bytes;
        return None;
    }
    let mut payload_bytes = first_payload_bytes;
    let mut expected_offset = first_end.expect("eligible STREAM_DATA has an end offset");
    let mut deferred = None;

    for _ in 0..ready_items {
        let Some(next) = try_next() else {
            break;
        };
        let Some((next_stream_id, next_offset, next_payload_bytes)) = view(&next) else {
            deferred = Some(next);
            break;
        };
        let next_total = payload_bytes.checked_add(next_payload_bytes);
        let next_end = next_offset.checked_add(next_payload_bytes as u64);
        let eligible = next_stream_id == stream_id
            && next_offset == expected_offset
            && next_payload_bytes > 0
            && next_total.is_some_and(|total| total <= payload_limit)
            && next_end.is_some_and(|end| end <= receive_limit);
        if !eligible {
            deferred = Some(next);
            break;
        }
        payload_bytes = next_total.expect("eligible ready batch payload is bounded");
        expected_offset = next_end.expect("eligible STREAM_DATA has an end offset");
        batch.items.push(next);
    }

    batch.payload_bytes = payload_bytes;
    deferred
}

/// Applies each original frame to RFC receive state without taking local-I/O
/// ownership. Delivered payload remains in the reusable batch until the one
/// write/flush phase consumes the returned state.
pub(in crate::runtime) fn apply_ready_stream_data_batch<T, A>(
    recv_stream: &mut ReliableRecvStream,
    batch: &mut ReadyStreamDataBatch<T>,
    _direction: ReadyStreamDataDirection,
    flush_empty: bool,
    mut apply: A,
) -> ReadyStreamDataBatchApplyState
where
    A: FnMut(&mut ReliableRecvStream, T) -> Result<ReceiveOutcome, RuntimeError>,
{
    #[cfg(not(test))]
    let _ = flush_empty;
    #[cfg(all(test, feature = "lab-diagnostics"))]
    let batch_started = Instant::now();
    #[cfg(all(test, feature = "lab-diagnostics"))]
    let source_frames = batch.len();
    #[cfg(all(test, feature = "lab-diagnostics"))]
    let source_payload_bytes = batch.payload_bytes();
    let mut apply_error = None;
    {
        let items = &mut batch.items;
        let delivered = &mut batch.delivered;
        for item in items.drain(..) {
            let outcome = match apply(recv_stream, item) {
                Ok(outcome) => outcome,
                Err(err) => {
                    apply_error = Some(err);
                    break;
                }
            };
            delivered.extend(outcome.delivered);
        }
    }

    ReadyStreamDataBatchApplyState {
        apply_error,
        #[cfg(test)]
        flush_empty,
        #[cfg(all(test, feature = "lab-diagnostics"))]
        direction: _direction,
        #[cfg(all(test, feature = "lab-diagnostics"))]
        source_frames,
        #[cfg(all(test, feature = "lab-diagnostics"))]
        source_payload_bytes,
        #[cfg(all(test, feature = "lab-diagnostics"))]
        batch_started,
    }
}

/// Performs the single local write/flush transaction for an already-applied
/// ready batch. Callers that interleave protocol control while local delivery
/// is pending must construct this future once and keep polling that same
/// future; rebuilding it after a partial write would duplicate payload.
#[cfg(test)]
pub(in crate::runtime) async fn write_applied_ready_stream_data_batch<S, T>(
    local: &mut S,
    batch: &mut ReadyStreamDataBatch<T>,
    applied: ReadyStreamDataBatchApplyState,
) -> Result<usize, RuntimeError>
where
    S: AsyncWrite + Unpin,
{
    let ReadyStreamDataBatchApplyState {
        apply_error,
        flush_empty,
        #[cfg(all(test, feature = "lab-diagnostics"))]
        direction,
        #[cfg(all(test, feature = "lab-diagnostics"))]
        source_frames,
        #[cfg(all(test, feature = "lab-diagnostics"))]
        source_payload_bytes,
        #[cfg(all(test, feature = "lab-diagnostics"))]
        batch_started,
    } = applied;

    #[cfg(all(test, feature = "lab-diagnostics"))]
    let write_started = Instant::now();
    let delivered_bytes = match write_delivered_payloads(local, batch.delivered.as_slice()).await {
        Ok(delivered_bytes) => delivered_bytes,
        Err(err) => {
            batch.delivered.clear();
            batch.payload_bytes = 0;
            return Err(RuntimeError::Io(err));
        }
    };
    #[cfg(all(test, feature = "lab-diagnostics"))]
    crate::lab_diagnostics::lab_perf_record(
        "relay.local_write_wait",
        write_started.elapsed(),
        delivered_bytes,
    );
    if !batch.delivered.is_empty() || (flush_empty && apply_error.is_none()) {
        #[cfg(all(test, feature = "lab-diagnostics"))]
        let flush_started = Instant::now();
        if let Err(err) = local.flush().await {
            batch.delivered.clear();
            batch.payload_bytes = 0;
            return Err(RuntimeError::Io(err));
        }
        #[cfg(all(test, feature = "lab-diagnostics"))]
        crate::lab_diagnostics::lab_perf_record(
            "relay.local_flush_wait",
            flush_started.elapsed(),
            0,
        );
    }
    #[cfg(all(test, feature = "lab-diagnostics"))]
    if source_frames > 1 && apply_error.is_none() {
        crate::lab_diagnostics::lab_perf_record(
            direction.metric(),
            batch_started.elapsed(),
            delivered_bytes,
        );
        crate::lab_diagnostics::lab_diagnostic(
            "relay_ready_stream_data_batch",
            format_args!(
                "direction={} source_frames={} source_payload_bytes={} delivered_bytes={}",
                direction.label(),
                source_frames,
                source_payload_bytes,
                delivered_bytes,
            ),
        );
    }

    batch.delivered.clear();
    batch.payload_bytes = 0;
    if let Some(err) = apply_error {
        return Err(err);
    }
    Ok(delivered_bytes)
}

/// Test convenience for applying and delivering a batch without interleaved
/// control. Runtime callers use the split helpers to service feedback during I/O.
#[cfg(test)]
pub(in crate::runtime) async fn apply_and_write_ready_stream_data_batch<S, T, A>(
    local: &mut S,
    recv_stream: &mut ReliableRecvStream,
    batch: &mut ReadyStreamDataBatch<T>,
    direction: ReadyStreamDataDirection,
    flush_empty: bool,
    apply: A,
) -> Result<usize, RuntimeError>
where
    S: AsyncWrite + Unpin,
    A: FnMut(&mut ReliableRecvStream, T) -> Result<ReceiveOutcome, RuntimeError>,
{
    let applied = apply_ready_stream_data_batch(recv_stream, batch, direction, flush_empty, apply);
    write_applied_ready_stream_data_batch(local, batch, applied).await
}

/// `remote_open` stays true until delivery and shutdown commit at the accepted
/// final offset. A false result also covers an already committed matching FIN:
/// it must not create another pending shutdown transition.
pub(in crate::runtime) fn receive_stream_fin(
    recv_stream: &ReliableRecvStream,
    pending_final_offset: &mut Option<u64>,
    remote_open: bool,
    final_offset: u64,
) -> Result<bool, RuntimeError> {
    if final_offset < recv_stream.ack_range_summary().largest_end {
        return Err(RuntimeError::Protocol(
            "stream FIN final offset is behind received data",
        ));
    }
    if !remote_open {
        // Shutdown commits only at the contiguous, flushed final frontier.
        // Closed receivers admit no new DATA, so that frontier remains the
        // authoritative final offset after pending shutdown work is cleared.
        if final_offset != recv_stream.next_offset() {
            return Err(RuntimeError::Protocol(
                "conflicting stream FIN final offsets",
            ));
        }
        return Ok(false);
    }
    if let Some(existing) = *pending_final_offset {
        if existing != final_offset {
            return Err(RuntimeError::Protocol(
                "conflicting stream FIN final offsets",
            ));
        }
    } else {
        // The FIN remains pending until its receive progress is published and
        // the local half-close commits, including across carrier reattachment.
        *pending_final_offset = Some(final_offset);
    }
    Ok(final_offset == recv_stream.next_offset())
}

pub(in crate::runtime) fn validate_stream_data_final_offset(
    pending_final_offset: Option<u64>,
    offset: u64,
    payload_len: usize,
) -> Result<(), RuntimeError> {
    let Some(final_offset) = pending_final_offset else {
        return Ok(());
    };
    let payload_len = u64::try_from(payload_len)
        .map_err(|_| RuntimeError::Protocol("stream data length exceeds offset space"))?;
    let end = offset
        .checked_add(payload_len)
        .ok_or(RuntimeError::Protocol("stream data range overflows"))?;
    if end > final_offset {
        return Err(RuntimeError::Protocol(
            "stream data exceeds declared final offset",
        ));
    }
    Ok(())
}

pub(in crate::runtime) fn stream_data_range_already_delivered(
    recv_stream: &ReliableRecvStream,
    offset: u64,
    payload_len: usize,
) -> bool {
    offset.saturating_add(payload_len as u64) <= recv_stream.next_offset()
}

pub(in crate::runtime) fn pending_stream_fin_ready(
    recv_stream: &ReliableRecvStream,
    pending_final_offset: Option<u64>,
) -> bool {
    pending_final_offset.is_some_and(|final_offset| recv_stream.next_offset() == final_offset)
}

pub(in crate::runtime) fn stream_terminal_fin_replay_required(
    fin_sent: bool,
    fin_replayed: bool,
    sender_queue_empty: bool,
) -> bool {
    fin_sent && !fin_replayed && sender_queue_empty
}

#[cfg(test)]
#[path = "tests_io.rs"]
mod tests;
