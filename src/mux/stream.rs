use crate::model::revision::StateRevision;
use crate::mux::MuxLimits;
use crate::protocol::frame::{normalize_offset_ranges, normalized_offset_ranges};
use crate::protocol::{Frame, OffsetRange, StreamId};
use bytes::Bytes;
use smallvec::SmallVec;
use std::collections::BTreeMap;

#[cfg(test)]
thread_local! {
    static RECOVERY_CHUNK_VISITS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ReliableSendStream {
    stream_id: StreamId,
    next_offset: u64,
    max_offset: u64,
    reinjection_bytes: usize,
    reinjection_cache: BTreeMap<u64, SentChunk>,
    retained_revision: StateRevision,
    limits: MuxLimits,
}

impl ReliableSendStream {
    pub fn new(stream_id: StreamId, limits: MuxLimits) -> Self {
        Self::new_with_initial_max_offset(stream_id, limits, limits.max_stream_window_bytes)
    }

    /// Create a send-side product stream with explicit peer flow-control credit.
    ///
    /// Runtime relays use `initial_max_offset=0` and then apply the peer's
    /// `STREAM_MAX_DATA`/open credit before sending. Keeping the public test
    /// constructor above at the configured window avoids rewriting older unit
    /// tests, but production paths must not manufacture the configured credit
    /// before the receiver advertises it. An uncredited window could otherwise
    /// queue data above QUIC before the application receiver creates matching
    /// credit.
    pub fn new_with_initial_max_offset(
        stream_id: StreamId,
        limits: MuxLimits,
        initial_max_offset: u64,
    ) -> Self {
        Self {
            stream_id,
            next_offset: 0,
            max_offset: initial_max_offset,
            reinjection_bytes: 0,
            reinjection_cache: BTreeMap::new(),
            retained_revision: StateRevision::default(),
            limits,
        }
    }

    pub fn stream_id(&self) -> StreamId {
        self.stream_id
    }

    pub fn next_offset(&self) -> u64 {
        self.next_offset
    }

    pub fn send_credit_bytes(&self) -> usize {
        usize::try_from(self.max_offset.saturating_sub(self.next_offset)).unwrap_or(usize::MAX)
    }

    /// Exact peer-advertised bound, without platform-width credit saturation.
    pub(crate) fn peer_max_offset(&self) -> u64 {
        self.max_offset
    }

    pub fn reinjection_bytes(&self) -> usize {
        self.reinjection_bytes
    }

    /// Receipt for exact retained geometry/bytes under this stream's owner.
    /// Offsets alone cannot distinguish commit followed by rollback.
    pub(crate) fn retained_revision(&self) -> Option<std::num::NonZeroU64> {
        self.retained_revision.receipt()
    }

    #[cfg(test)]
    pub(crate) fn exhaust_retained_revision_on_next_change(&mut self) {
        self.retained_revision.exhaust_on_next_change();
    }

    #[cfg(test)]
    pub(crate) fn reinjection_chunks(&self) -> usize {
        self.reinjection_cache.len()
    }

    /// Lowest Data Sequence offset not yet acknowledged by the peer.
    ///
    /// Positive-only STREAM_ACK chunks are still affirmative delivery evidence.
    /// Deriving this frontier from the remaining send cache lets those chunks
    /// release connection credit without granting unreported gap authority.
    pub(crate) fn data_ack_frontier(&self) -> u64 {
        self.reinjection_cache
            .first_key_value()
            .map_or(self.next_offset, |(offset, _)| *offset)
    }

    /// Exact retained, unacknowledged coverage inside a validated ACK scope.
    /// Assigned bytes absent from this cache have already received positive
    /// acknowledgment; a delayed negative proof must never resurrect them.
    pub(crate) fn retained_ranges_in_scope(&self, scope: OffsetRange) -> Vec<OffsetRange> {
        if scope.start >= scope.end || self.reinjection_cache.is_empty() {
            return Vec::new();
        }
        if let (Some((&first_start, _)), Some((&last_start, last_chunk))) = (
            self.reinjection_cache.first_key_value(),
            self.reinjection_cache.last_key_value(),
        ) {
            let last_end = last_start.saturating_add(last_chunk.payload.len() as u64);
            // Chunks in `reinjection_cache` are non-overlapping, so total bytes equaling the
            // outer span proves the entire retained region is one contiguous interval.
            if last_end.saturating_sub(first_start) == self.reinjection_bytes as u64 {
                let start = first_start.max(scope.start);
                let end = last_end.min(scope.end);
                return if start < end {
                    vec![OffsetRange { start, end }]
                } else {
                    Vec::new()
                };
            }
        }
        let mut retained: Vec<OffsetRange> = Vec::new();
        let Some(first) =
            first_overlapping_reinjection_chunk(&self.reinjection_cache, scope.start, scope.end)
        else {
            return retained;
        };
        for (&start, chunk) in self.reinjection_cache.range(first..scope.end) {
            let end = start
                .saturating_add(chunk.payload.len() as u64)
                .min(scope.end);
            let start = start.max(scope.start);
            if start >= end {
                continue;
            }
            if let Some(previous) = retained.last_mut()
                && previous.end == start
            {
                previous.end = end;
            } else {
                retained.push(OffsetRange { start, end });
            }
        }
        retained
    }

    /// Returns only the first contiguous retained interval overlapping `scope`,
    /// stopping at the first hole without allocating a `Vec`.
    pub(crate) fn first_retained_range_in_scope(&self, scope: OffsetRange) -> Option<OffsetRange> {
        if scope.start >= scope.end || self.reinjection_cache.is_empty() {
            return None;
        }
        if let (Some((&first_start, _)), Some((&last_start, last_chunk))) = (
            self.reinjection_cache.first_key_value(),
            self.reinjection_cache.last_key_value(),
        ) {
            let last_end = last_start.saturating_add(last_chunk.payload.len() as u64);
            if last_end.saturating_sub(first_start) == self.reinjection_bytes as u64 {
                let start = first_start.max(scope.start);
                let end = last_end.min(scope.end);
                return (start < end).then_some(OffsetRange { start, end });
            }
        }
        let first =
            first_overlapping_reinjection_chunk(&self.reinjection_cache, scope.start, scope.end)?;
        let mut run: Option<OffsetRange> = None;
        for (&start, chunk) in self.reinjection_cache.range(first..scope.end) {
            let end = start
                .saturating_add(chunk.payload.len() as u64)
                .min(scope.end);
            let start = start.max(scope.start);
            if start >= end {
                continue;
            }
            if let Some(current) = &mut run {
                if current.end == start {
                    current.end = end;
                } else {
                    return Some(*current);
                }
            } else {
                run = Some(OffsetRange { start, end });
            }
        }
        run
    }

    /// Returns the first contiguous retained interval in `scope` not covered by
    /// the sorted, disjoint `covered` ranges, without allocating.
    pub(crate) fn first_retained_range_not_covered(
        &self,
        scope: OffsetRange,
        covered: &[OffsetRange],
    ) -> Option<OffsetRange> {
        if scope.start >= scope.end || self.reinjection_cache.is_empty() {
            return None;
        }
        if covered.is_empty() {
            return self.first_retained_range_in_scope(scope);
        }
        if let (Some((&first_start, _)), Some((&last_start, last_chunk))) = (
            self.reinjection_cache.first_key_value(),
            self.reinjection_cache.last_key_value(),
        ) {
            let last_end = last_start.saturating_add(last_chunk.payload.len() as u64);
            if last_end.saturating_sub(first_start) == self.reinjection_bytes as u64 {
                let mut cursor = first_start.max(scope.start);
                let limit = last_end.min(scope.end);
                if cursor >= limit {
                    return None;
                }
                for cov in covered {
                    if cov.end <= cursor {
                        continue;
                    }
                    if cov.start > cursor {
                        return Some(OffsetRange {
                            start: cursor,
                            end: limit.min(cov.start),
                        });
                    }
                    cursor = cov.end;
                    if cursor >= limit {
                        return None;
                    }
                }
                return (cursor < limit).then_some(OffsetRange {
                    start: cursor,
                    end: limit,
                });
            }
        }
        let first =
            first_overlapping_reinjection_chunk(&self.reinjection_cache, scope.start, scope.end)?;
        let mut cov_idx = 0usize;
        let mut run: Option<OffsetRange> = None;
        for (&raw_start, chunk) in self.reinjection_cache.range(first..scope.end) {
            let mut s = raw_start.max(scope.start);
            let e = raw_start
                .saturating_add(chunk.payload.len() as u64)
                .min(scope.end);
            if s >= e {
                continue;
            }
            while covered.get(cov_idx).is_some_and(|cov| cov.end <= s) {
                cov_idx += 1;
            }
            while s < e {
                match covered.get(cov_idx) {
                    Some(cov) if cov.start <= s => {
                        s = cov.end.min(e);
                        if cov.end <= e {
                            cov_idx += 1;
                        }
                    }
                    Some(cov) if cov.start < e => {
                        if let Some(current) = &mut run {
                            if current.end == s {
                                current.end = cov.start;
                            }
                            return Some(*current);
                        }
                        return Some(OffsetRange {
                            start: s,
                            end: cov.start,
                        });
                    }
                    _ => {
                        if let Some(current) = &mut run {
                            if current.end == s {
                                current.end = e;
                            } else {
                                return Some(*current);
                            }
                        } else {
                            run = Some(OffsetRange { start: s, end: e });
                        }
                        break;
                    }
                }
            }
        }
        run
    }

    pub(crate) fn has_unacknowledged_ranges(&self, ranges: &[OffsetRange]) -> bool {
        ranges.iter().any(|range| {
            first_overlapping_reinjection_chunk(&self.reinjection_cache, range.start, range.end)
                .is_some()
        })
    }

    pub fn update_max_offset(&mut self, max_offset: u64) {
        self.max_offset = self.max_offset.max(max_offset);
    }

    pub fn send_data(&mut self, payload: Bytes) -> Result<Frame, StreamError> {
        let frame = self.prepare_data(payload)?;
        self.commit_prepared_data(&frame)?;
        Ok(frame)
    }

    pub fn prepare_data(&self, payload: Bytes) -> Result<Frame, StreamError> {
        if payload.is_empty() {
            return Err(StreamError::EmptyPayload);
        }
        if payload.len() > self.limits.max_payload_bytes {
            return Err(StreamError::PayloadTooLarge {
                actual: payload.len(),
                limit: self.limits.max_payload_bytes,
            });
        }
        let end = self
            .next_offset
            .checked_add(payload.len() as u64)
            .ok_or(StreamError::OffsetOverflow)?;
        if end > self.max_offset {
            return Err(StreamError::FlowControlBlocked {
                end,
                max: self.max_offset,
            });
        }
        let new_reinjection_bytes = self.reinjection_bytes.checked_add(payload.len()).ok_or(
            StreamError::ReinjectionCacheFull {
                actual: usize::MAX,
                limit: self.limits.max_repair_bytes,
            },
        )?;
        if new_reinjection_bytes > self.limits.max_repair_bytes {
            return Err(StreamError::ReinjectionCacheFull {
                actual: new_reinjection_bytes,
                limit: self.limits.max_repair_bytes,
            });
        }
        let new_reinjection_chunks = self.reinjection_cache.len().checked_add(1).ok_or(
            StreamError::TooManyReinjectionCacheChunks {
                actual: usize::MAX,
                limit: self.limits.max_reinjection_cache_chunks,
            },
        )?;
        if new_reinjection_chunks > self.limits.max_reinjection_cache_chunks {
            return Err(StreamError::TooManyReinjectionCacheChunks {
                actual: new_reinjection_chunks,
                limit: self.limits.max_reinjection_cache_chunks,
            });
        }

        let offset = self.next_offset;
        Ok(Frame::StreamData {
            stream_id: self.stream_id,
            offset,
            payload,
        })
    }

    pub fn commit_prepared_data(&mut self, frame: &Frame) -> Result<(), StreamError> {
        let Frame::StreamData {
            stream_id,
            offset,
            payload,
        } = frame
        else {
            return Err(StreamError::InvalidPreparedFrame);
        };
        if *stream_id != self.stream_id || *offset != self.next_offset {
            return Err(StreamError::InvalidPreparedFrame);
        }
        let end = self
            .next_offset
            .checked_add(payload.len() as u64)
            .ok_or(StreamError::OffsetOverflow)?;
        if end > self.max_offset {
            return Err(StreamError::FlowControlBlocked {
                end,
                max: self.max_offset,
            });
        }
        let new_reinjection_bytes = self.reinjection_bytes.checked_add(payload.len()).ok_or(
            StreamError::ReinjectionCacheFull {
                actual: usize::MAX,
                limit: self.limits.max_repair_bytes,
            },
        )?;
        if new_reinjection_bytes > self.limits.max_repair_bytes {
            return Err(StreamError::ReinjectionCacheFull {
                actual: new_reinjection_bytes,
                limit: self.limits.max_repair_bytes,
            });
        }
        let new_reinjection_chunks = self.reinjection_cache.len().checked_add(1).ok_or(
            StreamError::TooManyReinjectionCacheChunks {
                actual: usize::MAX,
                limit: self.limits.max_reinjection_cache_chunks,
            },
        )?;
        if new_reinjection_chunks > self.limits.max_reinjection_cache_chunks {
            return Err(StreamError::TooManyReinjectionCacheChunks {
                actual: new_reinjection_chunks,
                limit: self.limits.max_reinjection_cache_chunks,
            });
        }
        self.next_offset = end;
        self.reinjection_bytes = new_reinjection_bytes;
        self.reinjection_cache.insert(
            *offset,
            SentChunk {
                offset: *offset,
                payload: payload.clone(),
            },
        );
        self.retained_revision.advance();
        Ok(())
    }

    pub fn rollback_committed_data(&mut self, frame: &Frame) -> Result<(), StreamError> {
        let Frame::StreamData {
            stream_id,
            offset,
            payload,
            ..
        } = frame
        else {
            return Err(StreamError::InvalidPreparedFrame);
        };
        let end = offset
            .checked_add(payload.len() as u64)
            .ok_or(StreamError::OffsetOverflow)?;
        if *stream_id != self.stream_id || end != self.next_offset {
            return Err(StreamError::InvalidPreparedFrame);
        }
        let Some(chunk) = self.reinjection_cache.remove(offset) else {
            return Err(StreamError::InvalidPreparedFrame);
        };
        // Removal owns invalidation even if the later validation returns Err.
        self.retained_revision.advance();
        if chunk.payload.len() != payload.len() || chunk.offset != *offset {
            return Err(StreamError::InvalidPreparedFrame);
        }
        self.next_offset = *offset;
        self.reinjection_bytes = self.reinjection_bytes.saturating_sub(payload.len());
        Ok(())
    }

    pub fn apply_ack(&mut self, ranges: &[OffsetRange]) -> Result<AckOutcome, StreamError> {
        let ack = validate_stream_ack(None, ranges.to_vec(), self.next_offset)?;
        self.apply_validated_ack(&ack)
    }

    /// Applies ACK evidence that was validated against one immutable send
    /// assignment horizon.
    ///
    /// Data may be assigned after validation while an ACK transaction is
    /// retained for later use. The validated ranges remain safe because they
    /// cannot extend beyond `assigned_end`.
    pub(crate) fn apply_validated_ack(
        &mut self,
        ack: &ValidatedStreamAck,
    ) -> Result<AckOutcome, StreamError> {
        debug_assert!(ack.assigned_end <= self.next_offset);
        self.apply_normalized_ack(ack.ranges())
    }

    fn apply_normalized_ack(&mut self, ranges: &[OffsetRange]) -> Result<AckOutcome, StreamError> {
        if ranges.is_empty() || self.reinjection_cache.is_empty() {
            return Ok(AckOutcome {
                released_bytes: 0,
                released_chunks: 0,
                remaining_reinjection_bytes: self.reinjection_bytes,
            });
        }

        // One normalized ACK interval can split at most one retained chunk, so
        // the O(1) conservative bound covers the normal hot path. Only a cache
        // already close to its node ceiling pays for the exact read-only
        // preview needed to accept ACKs that also release enough chunks.
        let conservative_chunks = self.reinjection_cache.len().saturating_add(ranges.len());
        if conservative_chunks > self.limits.max_reinjection_cache_chunks {
            let actual = reinjection_chunk_count_after_ack(&self.reinjection_cache, ranges);
            if actual > self.limits.max_reinjection_cache_chunks {
                return Err(StreamError::TooManyReinjectionCacheChunks {
                    actual,
                    limit: self.limits.max_reinjection_cache_chunks,
                });
            }
        }

        let mut released_chunks = 0usize;
        let previous_reinjection_bytes = self.reinjection_bytes;
        let mut released_bytes = 0usize;
        for range in ranges {
            while let Some(offset) =
                first_overlapping_reinjection_chunk(&self.reinjection_cache, range.start, range.end)
            {
                let Some(chunk) = self.reinjection_cache.remove(&offset) else {
                    break;
                };
                let chunk_start = chunk.offset;
                let chunk_end = chunk.offset.saturating_add(chunk.payload.len() as u64);
                let acked_start = chunk_start.max(range.start);
                let acked_end = chunk_end.min(range.end);
                if acked_start >= acked_end {
                    self.reinjection_cache.insert(chunk.offset, chunk);
                    break;
                }
                released_bytes = released_bytes.saturating_add(
                    usize::try_from(acked_end.saturating_sub(acked_start)).unwrap_or(usize::MAX),
                );
                if acked_start == chunk_start && acked_end == chunk_end {
                    released_chunks += 1;
                    continue;
                }
                if let Some(left) = sent_chunk_slice(&chunk, chunk_start, acked_start) {
                    self.reinjection_cache.insert(left.offset, left);
                }
                if let Some(right) = sent_chunk_slice(&chunk, acked_end, chunk_end) {
                    self.reinjection_cache.insert(right.offset, right);
                }
            }
        }
        self.reinjection_bytes = previous_reinjection_bytes.saturating_sub(released_bytes);
        if released_bytes > 0 {
            self.retained_revision.advance();
        }
        Ok(AckOutcome {
            released_bytes,
            released_chunks,
            remaining_reinjection_bytes: self.reinjection_bytes,
        })
    }

    pub fn retransmission_frames_for_ack_gaps(
        &self,
        ranges: &[OffsetRange],
        byte_limit: usize,
    ) -> Vec<Frame> {
        if byte_limit == 0 {
            return Vec::new();
        }
        let ranges = normalized_offset_ranges(ranges);
        self.retransmission_frames_for_normalized_ack_gaps(&ranges, byte_limit)
    }

    pub fn retransmission_frames_for_normalized_ack_gaps(
        &self,
        ranges: &[OffsetRange],
        byte_limit: usize,
    ) -> Vec<Frame> {
        if byte_limit == 0 {
            return Vec::new();
        }
        let Some(largest_acked_end) = ranges.iter().map(|range| range.end).max() else {
            return Vec::new();
        };

        let mut frames = Vec::new();
        let mut emitted_bytes = 0usize;
        for chunk in self.reinjection_cache.values() {
            let chunk_start = chunk.offset;
            let chunk_end = chunk.offset.saturating_add(chunk.payload.len() as u64);
            if chunk_start >= largest_acked_end {
                break;
            }
            let reinjection_end = chunk_end.min(largest_acked_end);
            let mut cursor = chunk_start;
            let mut range_index = ranges.partition_point(|range| range.end <= chunk_start);
            while range_index < ranges.len() {
                let range = ranges[range_index];
                if range.start >= reinjection_end {
                    break;
                }
                if range.start > cursor
                    && !push_retransmission_slice(
                        &mut frames,
                        self.stream_id,
                        chunk,
                        cursor,
                        range.start.min(reinjection_end),
                        byte_limit,
                        &mut emitted_bytes,
                    )
                {
                    return frames;
                }
                cursor = cursor.max(range.end).min(reinjection_end);
                if cursor >= reinjection_end {
                    break;
                }
                range_index += 1;
            }
            if cursor < reinjection_end
                && !push_retransmission_slice(
                    &mut frames,
                    self.stream_id,
                    chunk,
                    cursor,
                    reinjection_end,
                    byte_limit,
                    &mut emitted_bytes,
                )
            {
                return frames;
            }
        }
        frames
    }

    pub fn retransmission_frames_after_ack_frontier(
        &self,
        ranges: &[OffsetRange],
        byte_limit: usize,
    ) -> Vec<Frame> {
        if byte_limit == 0 || self.reinjection_cache.is_empty() {
            return Vec::new();
        }
        let ranges = normalized_offset_ranges(ranges);
        self.retransmission_frames_after_normalized_ack_frontier(&ranges, byte_limit)
    }

    pub fn retransmission_frames_after_normalized_ack_frontier(
        &self,
        ranges: &[OffsetRange],
        byte_limit: usize,
    ) -> Vec<Frame> {
        if byte_limit == 0 || self.reinjection_cache.is_empty() {
            return Vec::new();
        }
        let Some(largest_acked_end) = ranges.iter().map(|range| range.end).max() else {
            return Vec::new();
        };
        if largest_acked_end >= self.next_offset {
            return Vec::new();
        }
        self.retransmission_frames_for_ranges(
            &[OffsetRange {
                start: largest_acked_end,
                end: self.next_offset,
            }],
            byte_limit,
        )
    }

    /// The first retained cache slice intersecting an exact recovery range.
    /// This is the single-frame equivalent of `retransmission_frames_for_ranges`;
    /// it does not walk or materialize the retained suffix.
    pub(crate) fn first_retransmission_frame_for_range(
        &self,
        range: OffsetRange,
        byte_limit: usize,
    ) -> Option<Frame> {
        if byte_limit == 0 {
            return None;
        }
        let key =
            first_overlapping_reinjection_chunk(&self.reinjection_cache, range.start, range.end)?;
        let chunk = self.reinjection_cache.get(&key)?;
        let start = range.start.max(chunk.offset);
        let end = range.end.min(start.saturating_add(byte_limit as u64));
        let slice = sent_chunk_slice(chunk, start, end)?;
        Some(Frame::StreamData {
            stream_id: self.stream_id,
            offset: slice.offset,
            payload: slice.payload,
        })
    }

    #[cfg(test)]
    pub(crate) fn take_recovery_chunk_visits_for_test() -> usize {
        RECOVERY_CHUNK_VISITS.with(|visits| visits.replace(0))
    }

    pub fn retransmission_frames_for_ranges(
        &self,
        ranges: &[OffsetRange],
        byte_limit: usize,
    ) -> Vec<Frame> {
        if byte_limit == 0 || ranges.is_empty() {
            return Vec::new();
        }
        let ranges = normalized_offset_ranges(ranges);
        let mut frames = Vec::new();
        let mut emitted_bytes = 0usize;
        let (Some(first_range), Some(last_range)) = (ranges.first(), ranges.last()) else {
            return frames;
        };
        // Unique source-cache chunks never overlap. One predecessor/successor
        // seek excludes unrelated prefix and suffix storage. Keep the existing
        // chunk-first merge for multiple requested ranges; do not add a tree
        // lookup per range or change exact slice order and budget cut points.
        let Some(first) = first_overlapping_reinjection_chunk(
            &self.reinjection_cache,
            first_range.start,
            last_range.end,
        ) else {
            return frames;
        };
        let mut range_index = 0usize;
        for chunk in self
            .reinjection_cache
            .range(first..last_range.end)
            .map(|(_, chunk)| chunk)
        {
            #[cfg(test)]
            RECOVERY_CHUNK_VISITS.with(|visits| visits.set(visits.get() + 1));
            while range_index < ranges.len() {
                if ranges[range_index].end <= chunk.offset {
                    range_index += 1;
                } else {
                    break;
                }
            }
            let chunk_end = chunk.offset.saturating_add(chunk.payload.len() as u64);
            for range in &ranges[range_index..] {
                if range.start >= chunk_end {
                    break;
                }
                if range.end > chunk.offset
                    && !push_retransmission_slice(
                        &mut frames,
                        self.stream_id,
                        chunk,
                        range.start.max(chunk.offset),
                        range.end.min(chunk_end),
                        byte_limit,
                        &mut emitted_bytes,
                    )
                {
                    return frames;
                }
            }
        }
        frames
    }
}

fn sent_chunk_slice(chunk: &SentChunk, start: u64, end: u64) -> Option<SentChunk> {
    if start >= end {
        return None;
    }
    let slice_start = usize::try_from(start.saturating_sub(chunk.offset)).unwrap_or(usize::MAX);
    let slice_end = usize::try_from(end.saturating_sub(chunk.offset)).unwrap_or(usize::MAX);
    let slice_end = slice_end.min(chunk.payload.len());
    if slice_start >= slice_end {
        return None;
    }
    Some(SentChunk {
        offset: start,
        payload: chunk.payload.slice(slice_start..slice_end),
    })
}

fn first_overlapping_reinjection_chunk(
    reinjection_cache: &BTreeMap<u64, SentChunk>,
    start: u64,
    end: u64,
) -> Option<u64> {
    if start >= end {
        return None;
    }
    if let Some((&offset, chunk)) = reinjection_cache.range(..=start).next_back()
        && chunk.offset.saturating_add(chunk.payload.len() as u64) > start
    {
        return Some(offset);
    }
    reinjection_cache
        .range(start..end)
        .next()
        .map(|(&offset, _)| offset)
}

fn reinjection_chunk_count_after_ack(
    reinjection_cache: &BTreeMap<u64, SentChunk>,
    ranges: &[OffsetRange],
) -> usize {
    reinjection_cache
        .values()
        .try_fold(0usize, |total, chunk| {
            total.checked_add(unacked_segments_after_ranges(chunk, ranges))
        })
        .unwrap_or(usize::MAX)
}

fn unacked_segments_after_ranges(chunk: &SentChunk, ranges: &[OffsetRange]) -> usize {
    let chunk_start = chunk.offset;
    let chunk_end = chunk
        .offset
        .saturating_add(u64::try_from(chunk.payload.len()).unwrap_or(u64::MAX));
    let mut cursor = chunk_start;
    let mut segments = 0usize;
    let mut range_index = ranges.partition_point(|range| range.end <= chunk_start);

    while range_index < ranges.len() {
        let range = ranges[range_index];
        if range.start >= chunk_end {
            break;
        }
        if range.start > cursor {
            segments = segments.saturating_add(1);
        }
        cursor = cursor.max(range.end).min(chunk_end);
        if cursor >= chunk_end {
            break;
        }
        range_index += 1;
    }
    if cursor < chunk_end {
        segments = segments.saturating_add(1);
    }
    segments
}

fn push_retransmission_slice(
    frames: &mut Vec<Frame>,
    stream_id: StreamId,
    chunk: &SentChunk,
    start: u64,
    end: u64,
    byte_limit: usize,
    emitted_bytes: &mut usize,
) -> bool {
    if start >= end || *emitted_bytes >= byte_limit {
        return false;
    }
    let chunk_end = chunk.offset.saturating_add(chunk.payload.len() as u64);
    let start = start.max(chunk.offset).min(chunk_end);
    let end = end.max(start).min(chunk_end);
    let available = usize::try_from(end.saturating_sub(start)).unwrap_or(usize::MAX);
    let remaining = byte_limit.saturating_sub(*emitted_bytes);
    let len = available.min(remaining);
    if len == 0 {
        return false;
    }
    let slice_start = usize::try_from(start.saturating_sub(chunk.offset)).unwrap_or(usize::MAX);
    let slice_end = slice_start.saturating_add(len).min(chunk.payload.len());
    if slice_start >= slice_end {
        return false;
    }
    frames.push(Frame::StreamData {
        stream_id,
        offset: start,
        payload: chunk.payload.slice(slice_start..slice_end),
    });
    *emitted_bytes = (*emitted_bytes).saturating_add(slice_end - slice_start);
    *emitted_bytes < byte_limit
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct SentChunk {
    offset: u64,
    payload: Bytes,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct AckOutcome {
    pub released_bytes: usize,
    pub released_chunks: usize,
    pub remaining_reinjection_bytes: usize,
}

/// Canonical peer ACK evidence tied to the send extent that existed when its
/// transaction began.
///
/// Construction validates every original range before normalization. This is
/// deliberate: normalization discards empty/inverted ranges and can merge an
/// invalid crossing range into otherwise valid evidence.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct ValidatedStreamAck {
    scope_start: Option<u64>,
    ranges: Vec<OffsetRange>,
    assigned_end: u64,
}

impl ValidatedStreamAck {
    pub(crate) fn scope_start(&self) -> Option<u64> {
        self.scope_start
    }

    pub(crate) fn ranges(&self) -> &[OffsetRange] {
        &self.ranges
    }

    /// Exclusive DSN horizon assigned at the start of this ACK transaction.
    #[cfg(test)]
    pub(crate) fn assigned_end(&self) -> u64 {
        self.assigned_end
    }
}

/// Validates and canonicalizes one peer ACK without mutating stream state.
///
/// Callers must capture `assigned_end` exactly once from
/// `ReliableSendStream::next_offset()` before changing cache, flight, queue,
/// reservation, or recovery evidence.
pub(crate) fn validate_stream_ack(
    scope_start: Option<u64>,
    ranges: Vec<OffsetRange>,
    assigned_end: u64,
) -> Result<ValidatedStreamAck, StreamError> {
    for range in &ranges {
        if range.start >= range.end {
            return Err(StreamError::InvalidAckRange {
                start: range.start,
                end: range.end,
            });
        }
        if range.end > assigned_end {
            return Err(StreamError::AckRangeBeyondAssigned {
                start: range.start,
                end: range.end,
                assigned_end,
            });
        }
    }
    if let Some(start) = scope_start
        && !ranges.iter().any(|range| start < range.end)
    {
        return Err(StreamError::InvalidAckRange {
            start,
            end: ranges.iter().map(|range| range.end).max().unwrap_or(0),
        });
    }
    Ok(ValidatedStreamAck {
        scope_start,
        ranges: normalize_offset_ranges(ranges),
        assigned_end,
    })
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ReliableRecvStream {
    stream_id: StreamId,
    next_offset: u64,
    published_max_offset: u64,
    reorder_bytes: usize,
    buffered: BTreeMap<u64, RecvChunk>,
    received_ranges: RangeSet,
    ack_high_water: u64,
    limits: MuxLimits,
}

impl ReliableRecvStream {
    #[cfg(test)]
    pub fn new(stream_id: StreamId, limits: MuxLimits) -> Self {
        // Unit tests that exercise ordering/ACK mechanics begin with a complete
        // local window. Production actors must use the explicit constructor
        // below so peer-visible credit cannot be manufactured accidentally.
        Self::new_with_initial_max_offset(stream_id, limits, limits.max_stream_window_bytes)
    }

    /// Create a receive stream with the greatest peer-visible product credit
    /// already committed by the caller.
    ///
    /// Production owners must start at zero unless an opening/control frame
    /// carrying `initial_max_offset` was successfully queued.
    pub(crate) fn new_with_initial_max_offset(
        stream_id: StreamId,
        limits: MuxLimits,
        initial_max_offset: u64,
    ) -> Self {
        Self {
            stream_id,
            next_offset: 0,
            published_max_offset: initial_max_offset,
            reorder_bytes: 0,
            buffered: BTreeMap::new(),
            received_ranges: RangeSet::default(),
            ack_high_water: 0,
            limits,
        }
    }

    pub fn next_offset(&self) -> u64 {
        self.next_offset
    }

    pub(crate) fn published_max_offset(&self) -> u64 {
        self.published_max_offset
    }

    /// Commits a successfully queued STREAM_MAX_DATA ceiling.
    ///
    /// Credit is connection-level and monotonic across path changes.
    pub(crate) fn commit_max_data(&mut self, max_offset: u64) {
        self.published_max_offset = self.published_max_offset.max(max_offset);
    }

    pub fn reorder_bytes(&self) -> usize {
        self.reorder_bytes
    }

    #[cfg(test)]
    pub(crate) fn reorder_chunks(&self) -> usize {
        self.buffered.len()
    }

    pub fn receive_data(
        &mut self,
        offset: u64,
        payload: Bytes,
    ) -> Result<ReceiveOutcome, StreamError> {
        if payload.is_empty() {
            return Err(StreamError::EmptyPayload);
        }
        if payload.len() > self.limits.max_payload_bytes {
            return Err(StreamError::PayloadTooLarge {
                actual: payload.len(),
                limit: self.limits.max_payload_bytes,
            });
        }
        let end = offset
            .checked_add(payload.len() as u64)
            .ok_or(StreamError::OffsetOverflow)?;
        if end > self.published_max_offset {
            return Err(StreamError::FlowControlViolation {
                end,
                max: self.published_max_offset,
            });
        }
        if self.received_ranges.covers(offset, end) {
            return Ok(ReceiveOutcome::default());
        }
        let missing_ranges = self.received_ranges.uncovered_ranges(offset, end);
        if missing_ranges.is_empty() {
            return Ok(ReceiveOutcome::default());
        }
        let conservative_receive_ranges = self.received_ranges.len().saturating_add(1);
        if conservative_receive_ranges > self.limits.max_retained_receive_ranges {
            let actual = self.received_ranges.range_count_after_insert(offset, end);
            if actual > self.limits.max_retained_receive_ranges {
                return Err(StreamError::TooManyReceiveRanges {
                    actual,
                    limit: self.limits.max_retained_receive_ranges,
                });
            }
        }
        if offset == self.next_offset
            && missing_ranges.len() == 1
            && missing_ranges[0].start == offset
            && missing_ranges[0].end == end
        {
            self.received_ranges.insert(offset, end);
            self.next_offset = end;
            let mut delivered = SmallVec::new();
            delivered.push(payload);
            while let Some(chunk) = self.buffered.remove(&self.next_offset) {
                self.reorder_bytes = self.reorder_bytes.saturating_sub(chunk.payload.len());
                self.next_offset = self.next_offset.saturating_add(chunk.payload.len() as u64);
                delivered.push(chunk.payload);
            }
            return Ok(ReceiveOutcome { delivered });
        }
        let missing_bytes = missing_ranges
            .iter()
            .map(|range| usize::try_from(range.len()).unwrap_or(usize::MAX))
            .try_fold(0usize, |total, len| total.checked_add(len))
            .ok_or(StreamError::ReorderBufferFull {
                actual: usize::MAX,
                limit: self.limits.max_reorder_bytes,
            })?;
        let new_reorder_bytes = self.reorder_bytes.checked_add(missing_bytes).ok_or(
            StreamError::ReorderBufferFull {
                actual: usize::MAX,
                limit: self.limits.max_reorder_bytes,
            },
        )?;
        if new_reorder_bytes > self.limits.max_reorder_bytes {
            return Err(StreamError::ReorderBufferFull {
                actual: new_reorder_bytes,
                limit: self.limits.max_reorder_bytes,
            });
        }
        let conservative_reorder_chunks = self.buffered.len().saturating_add(missing_ranges.len());
        if conservative_reorder_chunks > self.limits.max_reorder_buffer_chunks {
            let actual = self.reorder_chunk_count_after_receive(&missing_ranges);
            if actual > self.limits.max_reorder_buffer_chunks {
                return Err(StreamError::TooManyReorderBufferChunks {
                    actual,
                    limit: self.limits.max_reorder_buffer_chunks,
                });
            }
        }

        self.received_ranges.insert(offset, end);
        self.reorder_bytes = new_reorder_bytes;
        let mut delivered = SmallVec::new();
        for range in missing_ranges {
            let start = usize::try_from(range.start.saturating_sub(offset)).unwrap_or(usize::MAX);
            let stop = usize::try_from(range.end.saturating_sub(offset)).unwrap_or(usize::MAX);
            let stop = stop.min(payload.len());
            if start >= stop {
                continue;
            }
            let chunk = RecvChunk {
                payload: payload.slice(start..stop),
            };
            if range.start == self.next_offset {
                self.reorder_bytes = self.reorder_bytes.saturating_sub(chunk.payload.len());
                self.next_offset = self
                    .next_offset
                    .saturating_add(u64::try_from(chunk.payload.len()).unwrap_or(u64::MAX));
                delivered.push(chunk.payload);
                while let Some(chunk) = self.buffered.remove(&self.next_offset) {
                    self.reorder_bytes = self.reorder_bytes.saturating_sub(chunk.payload.len());
                    self.next_offset = self
                        .next_offset
                        .saturating_add(u64::try_from(chunk.payload.len()).unwrap_or(u64::MAX));
                    delivered.push(chunk.payload);
                }
            } else {
                let previous = self.buffered.insert(range.start, chunk);
                debug_assert!(previous.is_none());
            }
        }

        Ok(ReceiveOutcome { delivered })
    }

    fn reorder_chunk_count_after_receive(&self, missing_ranges: &[OffsetRange]) -> usize {
        let mut retained = self.buffered.len().saturating_add(missing_ranges.len());
        let mut cursor = self.next_offset;
        let mut missing_index = 0usize;

        loop {
            while missing_index < missing_ranges.len()
                && missing_ranges[missing_index].end <= cursor
            {
                missing_index += 1;
            }
            if missing_index < missing_ranges.len() && missing_ranges[missing_index].start == cursor
            {
                cursor = missing_ranges[missing_index].end;
                missing_index += 1;
                retained = retained.saturating_sub(1);
                continue;
            }
            let Some(chunk) = self.buffered.get(&cursor) else {
                break;
            };
            cursor = cursor.saturating_add(u64::try_from(chunk.payload.len()).unwrap_or(u64::MAX));
            retained = retained.saturating_sub(1);
        }

        retained
    }

    pub fn ack_ranges(&self) -> Vec<OffsetRange> {
        self.received_ranges.ranges()
    }

    pub fn ack_range_summary(&self) -> AckRangeSummary {
        self.received_ranges.summary()
    }

    pub fn ack_ranges_limited(&self, limit: usize) -> Vec<OffsetRange> {
        if limit == 0 {
            return Vec::new();
        }
        self.received_ranges.ranges_limited(limit)
    }

    /// A bounded prefix of cumulative evidence. Omission authority stops at
    /// this frame's own highest positive end, never at an omitted later chunk.
    pub fn ack_frame(&self) -> Frame {
        let ranges = self.ack_ranges_limited(self.limits.stream_ack_range_limit().max(1));
        Frame::StreamAck {
            stream_id: self.stream_id,
            scope_start: ranges
                .last()
                .is_some_and(|range| range.start > 0)
                .then_some(0),
            ranges,
        }
    }

    /// Independently truthful cumulative chunks cover adjacent scopes. Neither
    /// decoding nor gap authority depends on another chunk arriving first.
    pub fn ack_frames(&self) -> Vec<Frame> {
        self.scoped_ack_frames(self.ack_ranges(), 0)
    }

    /// Materialize one Product publication boundary, not one receive call.
    /// Merged dirty nodes are truthful positive supersets of every new byte
    /// since the previous boundary; unchanged islands need not be repeated.
    pub(crate) fn take_ack_update(&mut self) -> Vec<Frame> {
        let ranges = self.received_ranges.take_changed_ranges();
        let frames = self.scoped_ack_frames(ranges, self.ack_high_water);
        self.ack_high_water = self.ack_range_summary().largest_end;
        frames
    }

    fn scoped_ack_frames(&self, ranges: Vec<OffsetRange>, mut high_water: u64) -> Vec<Frame> {
        let chunk_size = self.limits.stream_ack_range_limit().max(1);
        if ranges.is_empty() {
            return vec![Frame::StreamAck {
                stream_id: self.stream_id,
                scope_start: None,
                ranges,
            }];
        }
        if ranges.len() <= chunk_size {
            let last_range = ranges.last().expect("nonempty ACK chunk");
            let scope_start = (last_range.start > high_water).then_some(high_water);
            return vec![Frame::StreamAck {
                stream_id: self.stream_id,
                scope_start,
                ranges,
            }];
        }
        ranges
            .chunks(chunk_size)
            .map(|chunk| {
                let last_range = chunk.last().expect("nonempty ACK chunk");
                let end = last_range.end;
                // If this last positive covers the whole proposed scope,
                // there are no omission facts to encode. Positive release is
                // identical and needs no empty negative-authority header.
                let scope_start = (last_range.start > high_water).then_some(high_water);
                high_water = high_water.max(end);
                Frame::StreamAck {
                    stream_id: self.stream_id,
                    scope_start,
                    ranges: chunk.to_vec(),
                }
            })
            .collect()
    }

    pub fn max_data_offset(&self) -> u64 {
        self.max_data_offset_with_window(self.limits.max_stream_window_bytes)
    }

    pub fn max_data_offset_with_window(&self, window_bytes: u64) -> u64 {
        self.next_offset.saturating_add(window_bytes.max(1))
    }

    pub fn max_data_frame(&self) -> Frame {
        self.max_data_frame_with_window(self.limits.max_stream_window_bytes)
    }

    pub fn max_data_frame_with_window(&self, window_bytes: u64) -> Frame {
        Frame::StreamMaxData {
            stream_id: self.stream_id,
            max_offset: self.max_data_offset_with_window(window_bytes),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct RecvChunk {
    payload: Bytes,
}

#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct ReceiveOutcome {
    pub delivered: SmallVec<[Bytes; 1]>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct AckRangeSummary {
    pub count: usize,
    pub largest_end: u64,
}

#[derive(Debug, Clone, PartialEq, Eq, Default)]
struct RangeSet {
    ranges: BTreeMap<u64, ReceivedRange>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct ReceivedRange {
    end: u64,
    dirty: bool,
}

impl RangeSet {
    fn len(&self) -> usize {
        self.ranges.len()
    }

    /// Return the exact retained-node count after inserting one range without
    /// mutating the tree. This is only needed at the configured ceiling; the
    /// normal receive path uses the O(1) `len + 1` upper bound.
    fn range_count_after_insert(&self, start: u64, end: u64) -> usize {
        if start >= end {
            return self.ranges.len();
        }

        let mut merged_end = end;
        let mut removed = 0usize;
        let mut lower_bound = std::ops::Bound::Included(start);
        if let Some((&previous_start, previous)) = self.ranges.range(..=start).next_back()
            && previous.end >= start
        {
            merged_end = merged_end.max(previous.end);
            removed = 1;
            lower_bound = std::ops::Bound::Excluded(previous_start);
        }
        for (&range_start, range) in self.ranges.range((lower_bound, std::ops::Bound::Unbounded)) {
            if range_start > merged_end {
                break;
            }
            removed = removed.saturating_add(1);
            merged_end = merged_end.max(range.end);
        }

        self.ranges.len().saturating_sub(removed).saturating_add(1)
    }

    fn insert(&mut self, start: u64, end: u64) {
        if start >= end {
            return;
        }

        let mut merged_start = start;
        let mut merged_end = end;

        if let Some((&prev_start, previous)) = self.ranges.range(..=start).next_back()
            && previous.end >= start
        {
            merged_start = prev_start;
            merged_end = merged_end.max(previous.end);
            self.ranges.remove(&prev_start);
        }

        loop {
            let next = self
                .ranges
                .range(start..=merged_end)
                .next()
                .map(|(&range_start, range)| (range_start, range.end));
            let Some((range_start, range_end)) = next else {
                break;
            };
            merged_end = merged_end.max(range_end);
            self.ranges.remove(&range_start);
        }

        self.ranges.insert(
            merged_start,
            ReceivedRange {
                end: merged_end,
                dirty: true,
            },
        );
    }

    fn covers(&self, start: u64, end: u64) -> bool {
        self.ranges
            .range(..=start)
            .next_back()
            .is_some_and(|(_, range)| range.end >= end)
    }

    fn uncovered_ranges(&self, start: u64, end: u64) -> Vec<OffsetRange> {
        if start >= end {
            return Vec::new();
        }
        let mut cursor = start;
        let mut ranges = Vec::new();
        if let Some((_, range)) = self.ranges.range(..=start).next_back()
            && range.end > cursor
        {
            cursor = range.end.min(end);
        }
        for (&range_start, range) in self.ranges.range(start..) {
            if cursor >= end || range_start >= end {
                break;
            }
            if range_start > cursor
                && let Some(range) = OffsetRange::new(cursor, range_start.min(end))
            {
                ranges.push(range);
            }
            cursor = cursor.max(range.end.min(end));
        }
        if cursor < end
            && let Some(range) = OffsetRange::new(cursor, end)
        {
            ranges.push(range);
        }
        ranges
    }

    fn ranges(&self) -> Vec<OffsetRange> {
        self.ranges_limited(usize::MAX)
    }

    fn ranges_limited(&self, limit: usize) -> Vec<OffsetRange> {
        let count = self.ranges.len().min(limit);
        let mut out = Vec::with_capacity(count);
        for (&start, range) in self.ranges.iter().take(limit) {
            if let Some(item) = OffsetRange::new(start, range.end) {
                out.push(item);
            }
        }
        out
    }

    fn take_changed_ranges(&mut self) -> Vec<OffsetRange> {
        let mut out = Vec::new();
        for (&start, range) in &mut self.ranges {
            if std::mem::take(&mut range.dirty) {
                out.push(OffsetRange {
                    start,
                    end: range.end,
                });
            }
        }
        out
    }

    fn summary(&self) -> AckRangeSummary {
        AckRangeSummary {
            count: self.ranges.len(),
            largest_end: self
                .ranges
                .last_key_value()
                .map_or(0, |(_, range)| range.end),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum StreamError {
    EmptyPayload,
    PayloadTooLarge {
        actual: usize,
        limit: usize,
    },
    FlowControlBlocked {
        end: u64,
        max: u64,
    },
    FlowControlViolation {
        end: u64,
        max: u64,
    },
    ReinjectionCacheFull {
        actual: usize,
        limit: usize,
    },
    TooManyReinjectionCacheChunks {
        actual: usize,
        limit: usize,
    },
    ReorderBufferFull {
        actual: usize,
        limit: usize,
    },
    TooManyReorderBufferChunks {
        actual: usize,
        limit: usize,
    },
    TooManyReceiveRanges {
        actual: usize,
        limit: usize,
    },
    TooManyAckRanges {
        actual: usize,
        limit: usize,
    },
    InvalidAckRange {
        start: u64,
        end: u64,
    },
    AckRangeBeyondAssigned {
        start: u64,
        end: u64,
        assigned_end: u64,
    },
    OverlappingData,
    OffsetOverflow,
    InvalidPreparedFrame,
}

impl std::fmt::Display for StreamError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::EmptyPayload => write!(f, "stream data payload must not be empty"),
            Self::PayloadTooLarge { actual, limit } => {
                write!(f, "stream payload is {actual} bytes, limit is {limit}")
            }
            Self::FlowControlBlocked { end, max } => {
                write!(f, "stream offset {end} exceeds max data {max}")
            }
            Self::FlowControlViolation { end, max } => {
                write!(
                    f,
                    "received stream offset {end} exceeds published max data {max}"
                )
            }
            Self::ReinjectionCacheFull { actual, limit } => {
                write!(
                    f,
                    "reinjection cache would hold {actual} bytes, limit is {limit}"
                )
            }
            Self::TooManyReinjectionCacheChunks { actual, limit } => {
                write!(
                    f,
                    "reinjection cache would hold {actual} chunks, limit is {limit}"
                )
            }
            Self::ReorderBufferFull { actual, limit } => {
                write!(
                    f,
                    "reorder buffer would hold {actual} bytes, limit is {limit}"
                )
            }
            Self::TooManyReorderBufferChunks { actual, limit } => {
                write!(
                    f,
                    "reorder buffer would hold {actual} chunks, limit is {limit}"
                )
            }
            Self::TooManyReceiveRanges { actual, limit } => {
                write!(
                    f,
                    "stream would retain {actual} receive ranges, limit is {limit}"
                )
            }
            Self::TooManyAckRanges { actual, limit } => {
                write!(f, "stream has {actual} ACK ranges, limit is {limit}")
            }
            Self::InvalidAckRange { start, end } => {
                write!(f, "stream ACK range {start}..{end} is empty or inverted")
            }
            Self::AckRangeBeyondAssigned {
                start,
                end,
                assigned_end,
            } => {
                write!(
                    f,
                    "stream ACK range {start}..{end} exceeds assigned data end {assigned_end}"
                )
            }
            Self::OverlappingData => write!(f, "stream data overlaps an existing range"),
            Self::OffsetOverflow => write!(f, "stream offset overflow"),
            Self::InvalidPreparedFrame => {
                write!(f, "prepared stream frame does not match send stream state")
            }
        }
    }
}

impl std::error::Error for StreamError {}

#[cfg(test)]
#[path = "tests_stream.rs"]
mod tests;

#[cfg(test)]
#[path = "tests_recovery_seek.rs"]
mod tests_recovery_seek;

#[cfg(test)]
#[path = "tests_recv_flow_control.rs"]
mod recv_flow_control_tests;
