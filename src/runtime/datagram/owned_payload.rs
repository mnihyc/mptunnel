//! Shared Product custody for a pending identity and its retained native job.
//! Carrier/native queues retain their existing independent admission budgets.

use crate::mux::MuxLimits;
use crate::protocol::{DatagramFlowId, DatagramId};
use std::sync::{
    Arc, Mutex,
    atomic::{AtomicBool, Ordering},
};

pub(super) struct DatagramPayloadBudget {
    state: Arc<Mutex<State>>,
}
struct State {
    bytes: usize,
    entries: usize,
    max_bytes: usize,
    max_entries: usize,
}

/// One identity is charged once even while both pending Product state and an
/// owned writer retain it. Only the last holder returns its Product budget.
pub(super) struct DatagramPayloadLease {
    state: Arc<Mutex<State>>,
    flow_id: DatagramFlowId,
    datagram_id: DatagramId,
    bytes: usize,
    interested: AtomicBool,
}

impl DatagramPayloadBudget {
    pub(super) fn new(limits: MuxLimits) -> Self {
        // Exactly the existing pending_entry_limit and payload-byte ceiling;
        // no new count, repair allowance or per-route quota.
        Self {
            state: Arc::new(Mutex::new(State {
                bytes: 0,
                entries: 0,
                max_bytes: limits.max_datagram_queue_bytes,
                max_entries: limits
                    .max_streams
                    .min(limits.max_datagram_queue_bytes.saturating_div(64))
                    .max(1),
            })),
        }
    }

    /// Parent prunes expired/oldest pending entries with its existing indexes
    /// before retrying acquisition. A Started job's live charge cannot be stolen
    /// by evicting its map entry. Full is local overload, never carrier failure.
    pub(super) fn try_acquire(
        &self,
        flow_id: DatagramFlowId,
        datagram_id: DatagramId,
        bytes: usize,
    ) -> Option<Arc<DatagramPayloadLease>> {
        let mut state = self.state.lock().expect("datagram Product custody budget");
        if bytes > state.max_bytes.saturating_sub(state.bytes) || state.entries >= state.max_entries
        {
            return None;
        }
        state.bytes += bytes;
        state.entries += 1;
        Some(Arc::new(DatagramPayloadLease {
            state: self.state.clone(),
            flow_id,
            datagram_id,
            bytes,
            interested: AtomicBool::new(true),
        }))
    }

    #[cfg(test)]
    fn retained(&self) -> (usize, usize) {
        let state = self.state.lock().unwrap();
        (state.bytes, state.entries)
    }
}

impl DatagramPayloadLease {
    pub(super) fn retire_interest(&self) {
        self.interested.store(false, Ordering::Release);
    }
    pub(super) fn is_interested(&self) -> bool {
        self.interested.load(Ordering::Acquire)
    }
    pub(super) fn covers(
        &self,
        flow_id: DatagramFlowId,
        datagram_id: DatagramId,
        bytes: usize,
    ) -> bool {
        self.flow_id == flow_id && self.datagram_id == datagram_id && self.bytes == bytes
    }
}
impl Drop for DatagramPayloadLease {
    fn drop(&mut self) {
        // No callback, I/O, wake loop or task is run under this short ledger lock.
        let mut state = self
            .state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        state.bytes = state
            .bytes
            .checked_sub(self.bytes)
            .expect("owned payload byte charge");
        state.entries = state
            .entries
            .checked_sub(1)
            .expect("owned payload entry charge");
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn acknowledged_or_expired_map_entry_cannot_refund_started_writer_custody() {
        let budget = DatagramPayloadBudget::new(MuxLimits {
            max_datagram_queue_bytes: 64,
            max_streams: 1,
            ..MuxLimits::default()
        });
        let pending = budget
            .try_acquire(DatagramFlowId(1), DatagramId(2), 64)
            .unwrap();
        let writer = pending.clone();
        drop(pending); // ACK/expiry/oldest eviction may remove only this holder.
        assert_eq!(budget.retained(), (64, 1));
        assert!(
            budget
                .try_acquire(DatagramFlowId(1), DatagramId(3), 1)
                .is_none()
        );
        drop(writer);
        assert_eq!(budget.retained(), (0, 0));
        assert!(
            budget
                .try_acquire(DatagramFlowId(1), DatagramId(3), 64)
                .is_some()
        );
    }
    #[test]
    fn two_possible_copies_share_one_original_identity_charge() {
        let budget = DatagramPayloadBudget::new(MuxLimits {
            max_datagram_queue_bytes: 128,
            max_streams: 2,
            ..MuxLimits::default()
        });
        let pending = budget
            .try_acquire(DatagramFlowId(1), DatagramId(2), 7)
            .unwrap();
        let first = pending.clone();
        let alternate = pending.clone();
        assert_eq!(budget.retained(), (7, 1));
        assert!(pending.covers(DatagramFlowId(1), DatagramId(2), 7));
        assert!(!pending.covers(DatagramFlowId(1), DatagramId(3), 7));
        assert!(!pending.covers(DatagramFlowId(9), DatagramId(2), 7));
        drop(pending);
        drop(first);
        assert_eq!(budget.retained(), (7, 1));
        drop(alternate);
        assert_eq!(budget.retained(), (0, 0));
    }
    #[test]
    fn zero_length_messages_keep_the_existing_entry_bound() {
        let budget = DatagramPayloadBudget::new(MuxLimits {
            max_datagram_queue_bytes: 128,
            max_streams: 2,
            ..MuxLimits::default()
        });
        let one = budget
            .try_acquire(DatagramFlowId(1), DatagramId(1), 0)
            .unwrap();
        let two = budget
            .try_acquire(DatagramFlowId(1), DatagramId(2), 0)
            .unwrap();
        assert!(
            budget
                .try_acquire(DatagramFlowId(1), DatagramId(3), 0)
                .is_none()
        );
        drop(one);
        drop(two);
        assert_eq!(budget.retained(), (0, 0));
    }
}
