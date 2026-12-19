//! Positive UDP admission, shared by both directions. The carrier owns
//! the wake and the immutable frame after a batch is taken.
use crate::model::capacity::{
    DATAGRAM_FEEDBACK_COALESCE_DELAY, DATAGRAM_FEEDBACK_COALESCE_MAX_PACKETS,
};
use crate::protocol::codec::{CodecLimits, FRAME_HEADER_LEN};
use crate::protocol::{DatagramId, OffsetRange};
use crate::runtime::error::RuntimeError;
use std::{collections::BTreeMap, mem::size_of};
use tokio::time::Instant;

// DATAGRAM_FEEDBACK encodes u64 flow, u16 count, then two u64 values per range.
// Match all encoder limits, including narrow custom frames and the wire count.
pub(in crate::runtime) fn feedback_range_limit(limits: CodecLimits) -> usize {
    let fixed = FRAME_HEADER_LEN + size_of::<u64>() + size_of::<u16>();
    let range_bytes = 2 * size_of::<u64>();
    limits
        .max_ack_ranges
        .min(usize::from(u16::MAX))
        .min(limits.max_frame_bytes.saturating_sub(fixed) / range_bytes)
}

#[derive(Default)]
pub(in crate::runtime) struct FeedbackBatch {
    ranges: BTreeMap<u64, u64>,
    count: usize,
    last_publication: Option<Instant>,
    deadline: Option<Instant>,
}
impl FeedbackBatch {
    pub(in crate::runtime) fn record(
        &mut self,
        id: DatagramId,
        limit: usize,
        now: Instant,
    ) -> Result<(), RuntimeError> {
        let already_ready = self.ready();
        self.accept(id, limit)?;
        if self.ranges.is_empty() {
            return Ok(());
        }
        self.count = self.count.saturating_add(1);
        let idle = self.last_publication.is_none_or(|last| {
            now.saturating_duration_since(last) >= DATAGRAM_FEEDBACK_COALESCE_DELAY
        });
        if already_ready
            || idle
            || self.count >= DATAGRAM_FEEDBACK_COALESCE_MAX_PACKETS
            || self.ranges.len() >= limit
        {
            self.deadline = None;
        } else {
            // Subsequent arrivals cannot restart the first pending receipt.
            self.deadline
                .get_or_insert(now + DATAGRAM_FEEDBACK_COALESCE_DELAY);
        }
        Ok(())
    }

    pub(in crate::runtime) fn ready(&self) -> bool {
        !self.ranges.is_empty() && self.deadline.is_none()
    }

    pub(in crate::runtime) fn deadline(&self) -> Option<Instant> {
        self.deadline
    }

    pub(in crate::runtime) fn promote_due(&mut self, now: Instant) {
        if self.deadline.is_some_and(|at| at <= now) {
            self.deadline = None;
        }
    }

    pub(in crate::runtime) fn take(&mut self, now: Instant) -> Vec<OffsetRange> {
        debug_assert!(self.ready());
        self.last_publication = Some(now);
        self.count = 0;
        std::mem::take(&mut self.ranges)
            .into_iter()
            .map(|(start, end)| OffsetRange { start, end })
            .collect()
    }

    #[cfg(test)]
    pub(in crate::runtime) fn ranges(&self) -> &BTreeMap<u64, u64> {
        &self.ranges
    }

    fn accept(&mut self, id: DatagramId, limit: usize) -> Result<(), RuntimeError> {
        let mut start = id.0;
        let mut end = start
            .checked_add(1)
            .ok_or(RuntimeError::Protocol("datagram feedback range overflow"))?;
        if let Some((&lower, &upper)) = self.ranges.range(..=start).next_back()
            && upper >= start
        {
            start = lower;
            end = end.max(upper);
            self.ranges.remove(&lower);
        }
        while let Some((&lower, &upper)) = self.ranges.range(start..).next() {
            if lower > end {
                break;
            }
            end = end.max(upper);
            self.ranges.remove(&lower);
        }
        self.ranges.insert(start, end);
        // Forget only positive evidence. Never cover a missing ID to reduce
        // range count. This is bounded feedback loss, not target data loss.
        while self.ranges.len() > limit {
            self.ranges.pop_first();
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::protocol::DatagramFlowId;
    #[test]
    fn feedback_union_forgets_only_oldest_positive_ranges_and_rejects_max_id() {
        let mut feedback = FeedbackBatch::default();
        for id in [0, 4, 8] {
            feedback.accept(DatagramId(id), 2).unwrap();
        }
        assert_eq!(feedback.ranges, BTreeMap::from([(4, 5), (8, 9)]));
        feedback.accept(DatagramId(5), 2).unwrap();
        feedback.accept(DatagramId(7), 2).unwrap();
        assert_eq!(
            feedback.ranges,
            BTreeMap::from([(4, 6), (7, 9)]),
            "missing 6 is never ACKed"
        );
        feedback.accept(DatagramId(6), 2).unwrap();
        feedback.accept(DatagramId(8), 2).unwrap();
        assert_eq!(feedback.ranges, BTreeMap::from([(4, 9)]));
        let before = feedback.ranges.clone();
        assert!(feedback.accept(DatagramId(u64::MAX), 2).is_err());
        assert_eq!(
            feedback.ranges, before,
            "overflow cannot synthesize a range"
        );
        feedback.accept(DatagramId(u64::MAX - 1), 2).unwrap();
        assert_eq!(feedback.ranges.get(&(u64::MAX - 1)), Some(&u64::MAX));
    }

    #[test]
    fn feedback_range_bound_matches_all_actual_encoder_limits() {
        use crate::protocol::{Frame, codec::encode_frame};
        let fixed = FRAME_HEADER_LEN + 8 + 2;
        let limits = CodecLimits {
            max_ack_ranges: 9,
            max_frame_bytes: fixed + 2 * 16,
            ..CodecLimits::default()
        };
        assert_eq!(feedback_range_limit(limits), 2);
        let mut feedback = FeedbackBatch::default();
        for id in [0, 2, 4] {
            feedback
                .accept(DatagramId(id), feedback_range_limit(limits))
                .unwrap();
        }
        let received = feedback
            .ranges
            .into_iter()
            .map(|(start, end)| OffsetRange { start, end })
            .collect();
        let encoded = encode_frame(
            &Frame::DatagramFeedback {
                flow_id: DatagramFlowId(1),
                received,
            },
            limits,
        )
        .unwrap();
        assert_eq!(encoded.len(), limits.max_frame_bytes);
        assert!(
            encode_frame(
                &Frame::DatagramFeedback {
                    flow_id: DatagramFlowId(1),
                    received: vec![
                        OffsetRange { start: 0, end: 1 },
                        OffsetRange { start: 2, end: 3 },
                        OffsetRange { start: 4, end: 5 },
                    ]
                },
                limits
            )
            .is_err(),
            "one additional sparse range exceeds the actual wire frame"
        );
        assert_eq!(
            feedback_range_limit(CodecLimits {
                max_ack_ranges: 1,
                ..limits
            }),
            1
        );
        assert_eq!(
            feedback_range_limit(CodecLimits {
                max_ack_ranges: usize::MAX,
                max_frame_bytes: usize::MAX,
                ..limits
            }),
            usize::from(u16::MAX)
        );
        assert_eq!(
            feedback_range_limit(CodecLimits {
                max_frame_bytes: fixed + 15,
                ..limits
            }),
            0
        );
    }
}
