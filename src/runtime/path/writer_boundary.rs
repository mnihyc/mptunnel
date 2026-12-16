//! Exact physical-writer availability, not queue capacity or path health.

use crate::model::path::CarrierPathInstanceId;
use std::sync::{
    Arc,
    atomic::{AtomicU64, Ordering},
};
use tokio::sync::Notify;

/// One ordered writer owns publication. Cloned command senders share only an
/// observation handle; they cannot manufacture a ready guard.
///
/// A prepared-notice mark (`prepared::SOLE`) may rest on this writer only
/// while it is inside a ready epoch. Two parties race over that: the party
/// arming a mark enrols it in the writer's mark set and THEN reads this
/// boundary (`is_ready_for`); the writer ends its epoch (`try_consume`,
/// `invalidate`) and THEN reads the mark set. Each side stores to one atomic
/// and loads the other, so at least one of them must see the other's store.
/// That holds only under one total order: these two stores and two loads are
/// `SeqCst`. Everything else here keeps its weaker ordering.
#[derive(Debug, Default)]
pub(in crate::runtime) struct ReliableWriterBoundary {
    // Even generations are occupied; odd generations name one ready epoch.
    generation: AtomicU64,
    instance: AtomicU64,
    // Notified when a ready epoch is published (or invalidated on retirement).
    changed: Arc<Notify>,
    // Notified when a ready epoch becomes occupied (consumed or invalidated).
    occupied: Arc<Notify>,
}

#[derive(Debug, Clone)]
pub(in crate::runtime) struct ReliableWriterReadyReceipt {
    boundary: Arc<ReliableWriterBoundary>,
    generation: u64,
    instance: CarrierPathInstanceId,
}

/// Owns one ready epoch without borrowing the command receiver. A selected
/// handler withdraws it before any occupying work or awaited input routing.
#[derive(Debug)]
pub(in crate::runtime) struct ReliableWriterReadyGuard {
    receipt: ReliableWriterReadyReceipt,
}

impl ReliableWriterBoundary {
    pub(in crate::runtime::path) fn publish(
        self: &Arc<Self>,
        instance: CarrierPathInstanceId,
    ) -> Option<ReliableWriterReadyGuard> {
        let current = self.generation.load(Ordering::Acquire);
        if current & 1 != 0 {
            return None;
        }
        // Keep a successor occupied generation available. Exhaustion cannot
        // wrap an old receipt into current authority.
        let ready = current
            .checked_add(1)
            .filter(|ready| ready.checked_add(1).is_some())?;
        self.instance.store(instance.as_u64(), Ordering::Release);
        self.generation
            .compare_exchange(current, ready, Ordering::AcqRel, Ordering::Acquire)
            .ok()?;
        self.changed.notify_waiters();
        Some(ReliableWriterReadyGuard {
            receipt: ReliableWriterReadyReceipt {
                boundary: self.clone(),
                generation: ready,
                instance,
            },
        })
    }

    pub(in crate::runtime) fn snapshot(self: &Arc<Self>) -> Option<ReliableWriterReadyReceipt> {
        let generation = self.generation.load(Ordering::Acquire);
        if generation & 1 == 0 {
            return None;
        }
        let instance = CarrierPathInstanceId::from_raw(self.instance.load(Ordering::Acquire));
        (self.generation.load(Ordering::Acquire) == generation).then(|| {
            ReliableWriterReadyReceipt {
                boundary: self.clone(),
                generation,
                instance,
            }
        })
    }

    pub(in crate::runtime) fn generation(&self) -> u64 {
        self.generation.load(Ordering::Acquire)
    }

    /// The armer's half of the race described on this type: called only after
    /// the mark was enrolled. `SeqCst` loads.
    pub(in crate::runtime::path) fn is_ready_for(&self, instance: CarrierPathInstanceId) -> bool {
        let generation = self.generation.load(Ordering::SeqCst);
        generation & 1 != 0
            && self.instance.load(Ordering::Acquire) == instance.as_u64()
            && self.generation.load(Ordering::SeqCst) == generation
    }

    /// Whether an epoch was ever published here for another carrier instance:
    /// publishing for `instance` then means a new incarnation took over this
    /// writer's queue, and the previous one will not return.
    pub(in crate::runtime::path) fn replaces_instance(
        &self,
        instance: CarrierPathInstanceId,
    ) -> bool {
        self.generation.load(Ordering::Acquire) != 0
            && self.instance.load(Ordering::Acquire) != instance.as_u64()
    }

    /// Whether any ready epoch is published. The writer's own question when
    /// it suspends; `SeqCst` for the same reason as `is_ready_for`.
    pub(in crate::runtime::path) fn is_ready(&self) -> bool {
        self.generation.load(Ordering::SeqCst) & 1 != 0
    }

    pub(in crate::runtime) fn change_notify(&self) -> Arc<Notify> {
        self.changed.clone()
    }

    pub(in crate::runtime) fn occupied_notify(&self) -> Arc<Notify> {
        self.occupied.clone()
    }

    /// Ends a published epoch for good. `SeqCst`: one of the two stores of the
    /// race described on this type. The caller reads the mark set afterwards.
    pub(in crate::runtime::path) fn invalidate(&self) {
        if self
            .generation
            .fetch_update(Ordering::SeqCst, Ordering::Acquire, |current| {
                (current & 1 != 0).then(|| current + 1)
            })
            .is_ok()
        {
            self.changed.notify_waiters();
            self.occupied.notify_waiters();
        }
    }
}

impl ReliableWriterReadyReceipt {
    pub(in crate::runtime) fn instance(&self) -> CarrierPathInstanceId {
        self.instance
    }

    pub(in crate::runtime) fn is_current(&self) -> bool {
        self.boundary.generation.load(Ordering::Acquire) == self.generation
            && self.boundary.instance.load(Ordering::Acquire) == self.instance.as_u64()
    }
}

impl PartialEq for ReliableWriterReadyReceipt {
    fn eq(&self, other: &Self) -> bool {
        Arc::ptr_eq(&self.boundary, &other.boundary)
            && self.generation == other.generation
            && self.instance == other.instance
    }
}

impl Eq for ReliableWriterReadyReceipt {}

impl ReliableWriterReadyGuard {
    pub(in crate::runtime) fn receipt(&self) -> ReliableWriterReadyReceipt {
        self.receipt.clone()
    }

    /// Only the actual writer consumes its epoch, immediately before the
    /// synchronous claim transaction. This grants no Product/Native authority.
    /// `SeqCst`: this store ends the ready turn; see `ReliableWriterBoundary`.
    pub(in crate::runtime) fn try_consume(&self) -> bool {
        let consumed = self
            .receipt
            .boundary
            .generation
            .compare_exchange(
                self.receipt.generation,
                self.receipt.generation + 1,
                Ordering::SeqCst,
                Ordering::Acquire,
            )
            .is_ok();
        if consumed {
            self.receipt.boundary.occupied.notify_waiters();
        }
        consumed
    }
}

impl Drop for ReliableWriterReadyGuard {
    fn drop(&mut self) {
        self.try_consume();
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn ready_receipts_fence_occupation_replacement_and_old_guard_drop() {
        let boundary = Arc::new(ReliableWriterBoundary::default());
        let instance = CarrierPathInstanceId::from_raw(1);
        assert!(boundary.snapshot().is_none());
        let first = boundary.publish(instance).unwrap();
        let receipt = first.receipt();
        assert_eq!(boundary.snapshot(), Some(receipt.clone()));
        assert!(boundary.publish(instance).is_none());
        assert!(first.try_consume());
        assert!(!receipt.is_current());
        assert!(!first.try_consume());
        let second = boundary.publish(instance).unwrap();
        assert_ne!(receipt, second.receipt());
        drop(first);
        assert!(second.receipt().is_current());
        boundary.invalidate();
        let replacement = boundary
            .publish(CarrierPathInstanceId::from_raw(2))
            .unwrap();
        drop(second);
        assert!(replacement.receipt().is_current());
        assert_eq!(
            replacement.receipt().instance(),
            CarrierPathInstanceId::from_raw(2)
        );
        drop(replacement);
        assert!(boundary.snapshot().is_none());
    }

    #[tokio::test]
    async fn ready_publication_wakes_a_prearmed_waiter() {
        let boundary = Arc::new(ReliableWriterBoundary::default());
        let mut changed = Box::pin(boundary.change_notify().notified_owned());
        changed.as_mut().enable();
        let _ready = boundary
            .publish(CarrierPathInstanceId::from_raw(1))
            .unwrap();
        assert!(futures::poll!(&mut changed).is_ready());
    }

    #[tokio::test]
    async fn publish_and_consume_wake_only_their_directional_waiters() {
        let boundary = Arc::new(ReliableWriterBoundary::default());
        let mut on_ready = Box::pin(boundary.change_notify().notified_owned());
        on_ready.as_mut().enable();
        let mut on_occupied = Box::pin(boundary.occupied_notify().notified_owned());
        on_occupied.as_mut().enable();

        let guard = boundary
            .publish(CarrierPathInstanceId::from_raw(1))
            .unwrap();
        assert!(futures::poll!(&mut on_ready).is_ready());
        assert!(futures::poll!(&mut on_occupied).is_pending());

        let mut on_ready2 = Box::pin(boundary.change_notify().notified_owned());
        on_ready2.as_mut().enable();
        assert!(guard.try_consume());
        assert!(futures::poll!(&mut on_occupied).is_ready());
        assert!(futures::poll!(&mut on_ready2).is_pending());

        let _guard2 = boundary
            .publish(CarrierPathInstanceId::from_raw(2))
            .unwrap();
        let mut on_ready3 = Box::pin(boundary.change_notify().notified_owned());
        on_ready3.as_mut().enable();
        let mut on_occupied2 = Box::pin(boundary.occupied_notify().notified_owned());
        on_occupied2.as_mut().enable();
        boundary.invalidate();
        assert!(futures::poll!(&mut on_ready3).is_ready());
        assert!(futures::poll!(&mut on_occupied2).is_ready());
    }
}
