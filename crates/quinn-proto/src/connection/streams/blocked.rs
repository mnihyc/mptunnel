use std::{cmp::Reverse, collections::BTreeSet};

use super::Send;
use crate::StreamId;

/// Streams whose last write was refused for lack of connection-level credit, in wake order
///
/// Invariant: this holds exactly the live send streams whose `Send::connection_blocked` is set,
/// each of them once. Blocking, a priority change, and discarding a stream each update the queue
/// at that moment, so it never carries stale entries and is never larger than the number of
/// blocked streams.
///
/// The first entry is the next stream to be told that credit returned: the highest priority
/// first and, within one priority, the stream that blocked earliest. Every operation is
/// O(log n) in the number of blocked streams, and the queue cannot be reached except through
/// them: nothing scans it, which is what keeps reporting all n streams after one credit increase
/// at O(n log n) instead of O(n^2).
pub(super) struct BlockedStreams {
    /// `(priority, order in which the stream blocked, stream)`, smallest first
    queue: BTreeSet<(Reverse<i32>, u64, StreamId)>,
    /// The place in line handed to the next stream that blocks
    ///
    /// Only ever incremented, once per stream that blocks, so it cannot wrap in practice.
    next: u64,
    /// Queue operations performed so far, so tests can bound what a drain costs
    #[cfg(test)]
    ops: u64,
}

impl BlockedStreams {
    pub(super) fn new() -> Self {
        Self {
            queue: BTreeSet::new(),
            next: 0,
            #[cfg(test)]
            ops: 0,
        }
    }

    /// Queue a stream whose write was just refused, unless it is already waiting
    pub(super) fn block(&mut self, id: StreamId, stream: &mut Send) {
        if stream.connection_blocked.is_some() {
            return;
        }
        let order = self.next;
        self.next += 1;
        stream.connection_blocked = Some(order);
        self.insert((Reverse(stream.priority), order, id));
    }

    /// Change a stream's priority, moving it within the queue if it is waiting
    ///
    /// The stream keeps the place in line it took when it blocked, now among the streams of its
    /// new priority.
    pub(super) fn set_priority(&mut self, id: StreamId, stream: &mut Send, priority: i32) {
        if let Some(order) = stream.connection_blocked {
            if stream.priority != priority {
                self.remove((Reverse(stream.priority), order, id));
                self.insert((Reverse(priority), order, id));
            }
        }
        stream.priority = priority;
    }

    /// Forget a stream that is being discarded
    pub(super) fn discard(&mut self, id: StreamId, stream: &Send) {
        if let Some(order) = stream.connection_blocked {
            self.remove((Reverse(stream.priority), order, id));
        }
    }

    /// Take the next stream to report, which the caller must then mark as no longer waiting
    pub(super) fn pop(&mut self) -> Option<StreamId> {
        self.count_op();
        self.queue.pop_first().map(|(_, _, id)| id)
    }

    fn insert(&mut self, entry: (Reverse<i32>, u64, StreamId)) {
        self.count_op();
        let inserted = self.queue.insert(entry);
        debug_assert!(inserted, "a stream is queued at most once");
    }

    fn remove(&mut self, entry: (Reverse<i32>, u64, StreamId)) {
        self.count_op();
        let removed = self.queue.remove(&entry);
        debug_assert!(removed, "a waiting stream is always queued");
    }

    #[inline]
    fn count_op(&mut self) {
        #[cfg(test)]
        {
            self.ops += 1;
        }
    }

    #[cfg(test)]
    pub(super) fn len(&self) -> usize {
        self.queue.len()
    }

    /// How many times the queue has been read or changed
    #[cfg(test)]
    pub(super) fn ops(&self) -> u64 {
        self.ops
    }
}
