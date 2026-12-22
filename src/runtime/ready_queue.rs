//! Metadata-only child readiness with synchronous, exact membership cancellation.
//!
//! Native operations remain directly owned by their actor. A child waker owns
//! only a key and weak queue reference, so it cannot retain native or payload
//! custody. Owners poll/drop native operations only outside the queue mutex.
//! Indexed queued slots make individual cancellation constant work. Pop returns
//! the slot immediately; backing storage follows peak queued, not live, members.
use futures::task::AtomicWaker;
use std::num::NonZeroUsize;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, Weak};
use std::task::{Wake, Waker};

type SlotId = NonZeroUsize;

pub(super) struct ReadyQueue<K: Copy> {
    state: Mutex<ReadyState<K>>,
    parent: AtomicWaker,
    closed: AtomicBool,
}
struct ReadyState<K: Copy> {
    slots: Vec<ReadySlot<K>>,
    free: Option<SlotId>,
    head: Option<SlotId>,
    tail: Option<SlotId>,
    queued: usize,
}
struct ReadySlot<K: Copy> {
    // Occupied means queued. Idle live memberships consume no slot.
    row: Option<Arc<ReadyKey<K>>>,
    previous: Option<SlotId>,
    // FIFO successor when occupied, free-list successor otherwise.
    next: Option<SlotId>,
}
/// The actor's sole membership owner. Place this before native-owned fields so
/// ordinary field destruction cancels queued readiness before native Drop.
pub(super) struct ReadyMembership<K: Copy>(Arc<ReadyKey<K>>);
/// Cloneable wake metadata, never the actor's native operation or membership.
pub(super) struct ReadyKey<K: Copy> {
    key: K,
    queue: Weak<ReadyQueue<K>>,
    closed: AtomicBool,
    // Zero means unqueued; otherwise one-based index. Every access after
    // construction holds this queue's mutex. Atomic provides shared interior
    // mutability only; the mutex, not its memory ordering, serializes indices.
    // The indexed row must also have this exact Arc identity before removal.
    slot: AtomicUsize,
}
impl<K: Copy> Default for ReadyQueue<K> {
    fn default() -> Self {
        Self {
            state: Mutex::new(ReadyState {
                slots: Vec::new(),
                free: None,
                head: None,
                tail: None,
                queued: 0,
            }),
            parent: AtomicWaker::new(),
            closed: AtomicBool::new(false),
        }
    }
}
impl<K: Copy> ReadyState<K> {
    fn reserve(&mut self) -> SlotId {
        if let Some(index) = self.free {
            let slot = &mut self.slots[index.get() - 1];
            debug_assert!(slot.row.is_none() && slot.previous.is_none());
            self.free = slot.next.take();
            index
        } else {
            let index = self
                .slots
                .len()
                .checked_add(1)
                .and_then(NonZeroUsize::new)
                .expect("ready slot index exhausted");
            self.slots.push(ReadySlot {
                row: None,
                previous: None,
                next: None,
            });
            index
        }
    }
    fn index_of(&self, key: &ReadyKey<K>) -> Option<SlotId> {
        let index = NonZeroUsize::new(key.slot.load(Ordering::Relaxed))?;
        let row = self.slots.get(index.get() - 1)?.row.as_ref()?;
        std::ptr::eq(row.as_ref(), key).then_some(index)
    }
    fn matches(&self, key: &ReadyKey<K>) -> bool {
        self.index_of(key).is_some()
    }
    fn append(&mut self, index: SlotId) {
        let slot = &mut self.slots[index.get() - 1];
        debug_assert!(slot.row.is_some());
        slot.previous = self.tail;
        slot.next = None;
        if let Some(tail) = self.tail {
            self.slots[tail.get() - 1].next = Some(index);
        } else {
            self.head = Some(index);
        }
        self.tail = Some(index);
        self.queued += 1;
    }
    fn remove(&mut self, index: SlotId) -> Arc<ReadyKey<K>> {
        let slot = &mut self.slots[index.get() - 1];
        let row = slot.row.take().expect("queued ready slot");
        let previous = slot.previous.take();
        let next = slot.next.take();
        debug_assert_eq!(row.slot.load(Ordering::Relaxed), index.get());
        // Clear the key before making this location reusable. Both operations
        // share the fence with schedule/cancel, including wake during pop.
        row.slot.store(0, Ordering::Relaxed);
        if let Some(previous) = previous {
            self.slots[previous.get() - 1].next = next;
        } else {
            self.head = next;
        }
        if let Some(next) = next {
            self.slots[next.get() - 1].previous = previous;
        } else {
            self.tail = previous;
        }
        self.queued -= 1;
        self.slots[index.get() - 1].next = self.free;
        self.free = Some(index);
        row
    }
    fn release(&mut self, key: &ReadyKey<K>) -> Option<Arc<ReadyKey<K>>> {
        let index = self.index_of(key)?;
        Some(self.remove(index))
    }
}
impl<K: Copy> ReadyQueue<K> {
    pub(super) fn insert(self: &Arc<Self>, key: K) -> ReadyMembership<K> {
        let row = Arc::new(ReadyKey {
            key,
            queue: Arc::downgrade(self),
            closed: AtomicBool::new(false),
            slot: AtomicUsize::new(0),
        });
        row.schedule();
        ReadyMembership(row)
    }
    /// Register before pop/recheck. Earlier publication remains in the queue;
    /// later publication either appears in pop or wakes this registered parent.
    pub(super) fn register(&self, waker: &Waker) {
        self.parent.register(waker);
    }
    pub(super) fn pop(&self) -> Option<Arc<ReadyKey<K>>> {
        let mut state = self.state.lock().expect("child ready queue");
        let index = state.head?;
        Some(state.remove(index))
    }
    /// One fence and O(number of supplied memberships) unlink work. The iterator
    /// must inspect only owner metadata, with no native polling/drop or callback.
    pub(super) fn cancel_many<'a>(&self, members: impl IntoIterator<Item = &'a ReadyMembership<K>>)
    where
        K: 'a,
    {
        let mut state = self.state.lock().expect("child ready queue");
        for member in members {
            assert!(
                std::ptr::eq(member.0.queue.as_ptr(), self),
                "foreign ready membership"
            );
            member.0.closed.store(true, Ordering::Release);
            // This borrow retains the key Arc, so releasing the slot's metadata
            // reference cannot run even a key destructor under the fence.
            drop(state.release(member.0.as_ref()));
        }
    }
    pub(super) fn close(&self) {
        let slots = {
            let mut state = self.state.lock().expect("child ready queue");
            self.closed.store(true, Ordering::Release);
            for slot in &state.slots {
                if let Some(row) = &slot.row {
                    row.closed.store(true, Ordering::Release);
                    row.slot.store(0, Ordering::Relaxed);
                }
            }
            state.free = None;
            state.head = None;
            state.tail = None;
            state.queued = 0;
            std::mem::take(&mut state.slots)
        };
        // Idle keys observe queue.closed just as before; no registry of them is
        // needed. Release only metadata/backing storage here, outside the fence.
        drop(slots);
    }
    pub(super) fn len(&self) -> usize {
        self.state.lock().expect("child ready queue").queued
    }
    #[cfg(test)]
    pub(super) fn contains(&self, member: &ReadyMembership<K>) -> bool {
        self.state
            .lock()
            .expect("child ready queue")
            .matches(member.0.as_ref())
    }
}
impl<K: Copy> ReadyMembership<K> {
    pub(super) fn handle(&self) -> &Arc<ReadyKey<K>> {
        &self.0
    }
    pub(super) fn matches(&self, key: &Arc<ReadyKey<K>>) -> bool {
        Arc::ptr_eq(&self.0, key)
    }
    pub(super) fn is_closed(&self) -> bool {
        self.0.closed.load(Ordering::Acquire)
            || self
                .0
                .queue
                .upgrade()
                .is_none_or(|queue| queue.closed.load(Ordering::Acquire))
    }
    /// Keep a partially visited, finite search at the head of its own
    /// queue. This never schedules new work, revives a cancelled owner
    /// or changes the slot identity used by concurrent wakeups.
    pub(super) fn continue_head(&self) {
        let Some(queue) = self.0.queue.upgrade() else {
            return;
        };
        let mut state = queue.state.lock().expect("child ready queue");
        let Some(index) = state.index_of(&self.0) else {
            return;
        };
        let slot = &mut state.slots[index.get() - 1];
        let Some(previous) = slot.previous.take() else {
            return;
        };
        let next = slot.next;
        state.slots[previous.get() - 1].next = next;
        if let Some(next) = next {
            state.slots[next.get() - 1].previous = Some(previous);
        } else {
            state.tail = Some(previous);
        }
        let head = state.head.replace(index).expect("live queued head");
        state.slots[head.get() - 1].previous = Some(index);
        state.slots[index.get() - 1].next = Some(head);
    }
    pub(super) fn schedule(&self) {
        self.0.schedule();
    }
}
impl<K: Copy> Drop for ReadyMembership<K> {
    fn drop(&mut self) {
        self.0.cancel();
    }
}
impl<K: Copy> ReadyKey<K> {
    pub(super) fn key(&self) -> K {
        self.key
    }
    pub(super) fn schedule(self: &Arc<Self>) {
        let Some(queue) = self.queue.upgrade() else {
            return;
        };
        {
            let mut state = queue.state.lock().expect("child ready queue");
            if queue.closed.load(Ordering::Acquire) {
                self.closed.store(true, Ordering::Release);
                return;
            }
            if self.closed.load(Ordering::Acquire) {
                return;
            }
            if self.slot.load(Ordering::Relaxed) != 0 {
                debug_assert!(state.matches(self), "queued ready identity");
                return;
            }
            let index = state.reserve();
            state.slots[index.get() - 1].row = Some(self.clone());
            self.slot.store(index.get(), Ordering::Relaxed);
            state.append(index);
        }
        queue.parent.wake();
    }
    fn cancel(&self) {
        if self.closed.load(Ordering::Acquire) {
            return;
        }
        if let Some(queue) = self.queue.upgrade() {
            let removed = {
                let mut state = queue.state.lock().expect("child ready queue");
                self.closed.store(true, Ordering::Release);
                state.release(self)
            };
            drop(removed);
        } else {
            self.closed.store(true, Ordering::Release);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::AtomicUsize;

    struct ObserveWake {
        queue: Weak<ReadyQueue<u64>>,
        wakes: AtomicUsize,
    }
    impl Wake for ObserveWake {
        fn wake(self: Arc<Self>) {
            self.wake_by_ref();
        }
        fn wake_by_ref(self: &Arc<Self>) {
            let queue = self.queue.upgrade().unwrap();
            assert!(
                queue.state.try_lock().is_ok(),
                "callback outside queue fence"
            );
            self.wakes.fetch_add(1, Ordering::Relaxed);
        }
    }

    #[test]
    fn continuing_a_policy_walk_preserves_exact_membership_and_other_fifo_order() {
        let q = Arc::new(ReadyQueue::default());
        let a = q.insert(1u64);
        let b = q.insert(2);
        let c = q.insert(3);
        let d = q.insert(4);
        c.continue_head();
        c.continue_head();
        assert_eq!(q.len(), 4);
        assert!(c.matches(&q.pop().unwrap()));
        c.continue_head();
        assert!(!q.contains(&c), "an unlinked member has no continuation");
        d.continue_head();
        let stale = Waker::from(d.handle().clone());
        drop(d);
        let replacement = q.insert(4);
        stale.wake_by_ref();
        assert_eq!(q.len(), 3);
        for expected in [a, b, replacement] {
            assert!(expected.matches(&q.pop().unwrap()));
        }
        assert!(q.pop().is_none());
    }

    #[test]
    fn publication_survives_parent_registration_and_exact_replacement() {
        let queue = Arc::new(ReadyQueue::default());
        let old = queue.insert(7);
        let stale = Waker::from(old.handle().clone());
        let observer = Arc::new(ObserveWake {
            queue: Arc::downgrade(&queue),
            wakes: AtomicUsize::new(0),
        });
        queue.register(&Waker::from(observer.clone()));
        let selected = queue.pop().unwrap();
        assert!(
            old.matches(&selected),
            "pre-registration readiness retained"
        );
        stale.wake_by_ref();
        stale.wake_by_ref();
        assert_eq!(queue.len(), 1, "wake during a poll has one durable entry");
        assert_eq!(observer.wakes.load(Ordering::Relaxed), 1);
        drop(old);
        let replacement = queue.insert(7);
        stale.wake_by_ref();
        assert_eq!(queue.len(), 1);
        assert!(queue.contains(&replacement));
        assert!(!replacement.matches(&selected));
    }

    #[test]
    fn batch_and_terminal_cancellation_cover_selected_and_queued_members() {
        let queue = Arc::new(ReadyQueue::default());
        let a = queue.insert(1);
        let b = queue.insert(2);
        let c = queue.insert(3);
        let selected = queue.pop().unwrap();
        queue.cancel_many([&a, &b]);
        selected.schedule();
        b.schedule();
        assert!(a.is_closed() && b.is_closed());
        assert_eq!(queue.len(), 1);
        assert!(queue.contains(&c));
        let selected = queue.pop().unwrap();
        queue.close();
        assert!(
            c.is_closed(),
            "selected metadata observes whole-owner close"
        );
        selected.schedule();
        let late = queue.insert(4);
        assert!(late.is_closed(), "post-close insertion cannot appear live");
        assert_eq!(queue.len(), 0);
    }

    #[test]
    fn membership_drops_before_native_callback_and_retains_no_native_owner() {
        struct NativeDrop(Waker, Arc<AtomicUsize>);
        impl Drop for NativeDrop {
            fn drop(&mut self) {
                self.0.wake_by_ref();
                self.1.fetch_add(1, Ordering::Relaxed);
            }
        }
        struct Row {
            _membership: ReadyMembership<u64>,
            _native: NativeDrop,
        }
        let queue = Arc::new(ReadyQueue::default());
        let membership = queue.insert(1);
        let stale = Waker::from(membership.handle().clone());
        let drops = Arc::new(AtomicUsize::new(0));
        let row = Row {
            _membership: membership,
            _native: NativeDrop(stale.clone(), drops.clone()),
        };
        drop(row);
        stale.wake_by_ref();
        assert_eq!(drops.load(Ordering::Relaxed), 1);
        assert_eq!(
            queue.len(),
            0,
            "native Drop cannot recreate retired custody"
        );
    }
}
impl<K: Copy + Send + Sync + 'static> Wake for ReadyKey<K> {
    fn wake(self: Arc<Self>) {
        self.schedule();
    }
    fn wake_by_ref(self: &Arc<Self>) {
        self.schedule();
    }
}

#[cfg(test)]
mod indexed_tests {
    use super::*;
    use std::collections::BTreeSet;
    use std::sync::atomic::AtomicUsize;
    use std::sync::{Barrier, mpsc};
    use std::time::Duration;

    fn assert_lists(queue: &ReadyQueue<usize>) {
        let state = queue.state.lock().unwrap();
        let mut ready = BTreeSet::new();
        let (mut cursor, mut previous) = (state.head, None);
        while let Some(index) = cursor {
            assert!(ready.insert(index), "FIFO cycle");
            let slot = &state.slots[index.get() - 1];
            assert!(slot.row.is_some());
            assert_eq!(slot.previous, previous);
            assert_eq!(
                slot.row.as_ref().unwrap().slot.load(Ordering::Relaxed),
                index.get()
            );
            previous = Some(index);
            cursor = slot.next;
        }
        assert_eq!(previous, state.tail);
        assert_eq!(ready.len(), state.queued);
        let mut free = BTreeSet::new();
        cursor = state.free;
        while let Some(index) = cursor {
            assert!(free.insert(index), "free-list cycle");
            assert!(!ready.contains(&index));
            let slot = &state.slots[index.get() - 1];
            assert!(slot.row.is_none() && slot.previous.is_none());
            cursor = slot.next;
        }
        for (offset, slot) in state.slots.iter().enumerate() {
            let index = NonZeroUsize::new(offset + 1).unwrap();
            if let Some(row) = &slot.row {
                assert_eq!(row.slot.load(Ordering::Relaxed), index.get());
                assert!(ready.contains(&index));
                assert!(!row.closed.load(Ordering::Acquire));
            } else {
                assert!(free.contains(&index), "free slot was lost");
            }
        }
        assert_eq!(ready.len() + free.len(), state.slots.len());
    }

    fn slot_of(queue: &ReadyQueue<usize>, member: &ReadyMembership<usize>) -> usize {
        let _state = queue.state.lock().unwrap();
        member.handle().slot.load(Ordering::Relaxed)
    }

    #[test]
    fn individual_front_middle_back_and_only_cancellation_preserve_fifo() {
        let queue = Arc::new(ReadyQueue::default());
        let mut members: Vec<_> = (0..5).map(|key| Some(queue.insert(key))).collect();
        for index in [2, 0, 4] {
            drop(members[index].take());
            assert_lists(&queue);
        }
        assert_eq!(queue.pop().unwrap().key(), 1);
        assert_eq!(queue.pop().unwrap().key(), 3);
        assert!(queue.pop().is_none());
        drop(members);
        assert_lists(&queue);
        let only = queue.insert(8);
        drop(only);
        assert!(queue.pop().is_none());
        assert_lists(&queue);
    }

    #[test]
    fn popped_key_and_stale_waker_cannot_touch_equal_key_in_reused_slot() {
        let queue = Arc::new(ReadyQueue::default());
        let old = queue.insert(7usize);
        let index = slot_of(&queue, &old);
        let selected = queue.pop().unwrap();
        assert_eq!(slot_of(&queue, &old), 0, "pop already released storage");
        let stale = Waker::from(old.handle().clone());
        drop(old);
        let replacement = queue.insert(7);
        assert_eq!(slot_of(&queue, &replacement), index, "actual index reuse");
        assert!(!replacement.matches(&selected));
        selected.schedule();
        stale.wake_by_ref();
        assert_eq!(queue.len(), 1);
        assert!(replacement.matches(&queue.pop().unwrap()));
        // Removed metadata has no index and cannot release any current row.
        // All legitimate index loads and mutations hold this same fence.
        {
            let mut state = queue.state.lock().unwrap();
            assert!(!state.matches(selected.as_ref()));
            assert!(state.release(selected.as_ref()).is_none());
        }
        replacement.schedule();
        assert!(queue.contains(&replacement));
        assert_lists(&queue);
    }

    #[test]
    fn selected_queued_and_repeated_batch_cancellation_do_not_double_free_slots() {
        let queue = Arc::new(ReadyQueue::default());
        let members: Vec<_> = (0..6).map(|key| queue.insert(key)).collect();
        let selected = queue.pop().unwrap();
        queue.cancel_many([&members[0], &members[2], &members[4], &members[2]]);
        selected.schedule();
        queue.cancel_many([&members[0], &members[4]]);
        assert_lists(&queue);
        for expected in [1, 3, 5] {
            assert_eq!(queue.pop().unwrap().key(), expected);
        }
        let replacements: Vec<_> = (10..13).map(|key| queue.insert(key)).collect();
        assert_eq!(queue.state.lock().unwrap().slots.len(), 6);
        drop(members);
        assert_lists(&queue);
        for member in &replacements {
            assert!(queue.contains(member));
        }
    }

    #[test]
    fn wake_racing_cancellation_and_index_reuse_retains_only_live_replacement() {
        let queue = Arc::new(ReadyQueue::default());
        let old = queue.insert(1usize);
        let selected = queue.pop().unwrap();
        let barrier = Arc::new(Barrier::new(3));
        let (done_tx, done_rx) = mpsc::channel();
        let mut threads = Vec::new();
        for _ in 0..2 {
            let key = selected.clone();
            let barrier = barrier.clone();
            let done = done_tx.clone();
            threads.push(std::thread::spawn(move || {
                barrier.wait();
                for _ in 0..256 {
                    key.schedule();
                }
                done.send(()).unwrap();
            }));
        }
        barrier.wait();
        drop(old);
        let replacement = queue.insert(1);
        for _ in 0..2 {
            // Test watchdog only; this duration is not runtime policy.
            done_rx
                .recv_timeout(Duration::from_secs(5))
                .expect("wake thread completed");
        }
        for thread in threads {
            thread.join().unwrap();
        }
        assert_eq!(queue.len(), 1);
        assert!(replacement.matches(&queue.pop().unwrap()));
        selected.schedule();
        assert!(queue.pop().is_none());
        assert_lists(&queue);
    }

    struct ParentDrop {
        queue: Weak<ReadyQueue<usize>>,
        callbacks: Arc<AtomicUsize>,
        drops: Arc<AtomicUsize>,
    }
    impl Wake for ParentDrop {
        fn wake(self: Arc<Self>) {
            assert!(self.queue.upgrade().unwrap().state.try_lock().is_ok());
            self.callbacks.fetch_add(1, Ordering::Relaxed);
        }
    }
    impl Drop for ParentDrop {
        fn drop(&mut self) {
            if let Some(queue) = self.queue.upgrade() {
                assert!(queue.state.try_lock().is_ok(), "parent Drop outside fence");
            }
            self.drops.fetch_add(1, Ordering::Relaxed);
        }
    }

    #[test]
    fn parent_callback_and_last_parent_waker_drop_run_outside_ready_fence() {
        let queue = Arc::new(ReadyQueue::default());
        let member = queue.insert(1usize);
        let selected = queue.pop().unwrap();
        let callbacks = Arc::new(AtomicUsize::new(0));
        let drops = Arc::new(AtomicUsize::new(0));
        queue.register(&Waker::from(Arc::new(ParentDrop {
            queue: Arc::downgrade(&queue),
            callbacks: callbacks.clone(),
            drops: drops.clone(),
        })));
        selected.schedule();
        assert_eq!(callbacks.load(Ordering::Relaxed), 1);
        assert_eq!(drops.load(Ordering::Relaxed), 1);
        assert!(queue.contains(&member));
    }

    #[test]
    fn terminal_close_racing_wake_releases_peak_storage_and_rejects_late_insert() {
        let queue = Arc::new(ReadyQueue::default());
        let members: Vec<_> = (0..64).map(|key| queue.insert(key)).collect();
        let key = queue.pop().unwrap();
        let (done_tx, done_rx) = mpsc::channel();
        let thread = std::thread::spawn(move || {
            for _ in 0..256 {
                key.schedule();
            }
            done_tx.send(()).unwrap();
        });
        queue.close();
        done_rx
            .recv_timeout(Duration::from_secs(5))
            .expect("close-race thread completed");
        thread.join().unwrap();
        assert!(members.iter().all(ReadyMembership::is_closed));
        assert!(queue.pop().is_none());
        for key in 0..64 {
            assert!(queue.insert(key).is_closed());
        }
        {
            let state = queue.state.lock().unwrap();
            assert!(state.slots.is_empty());
            assert_eq!(state.slots.capacity(), 0);
        }
        assert_lists(&queue);
    }

    #[test]
    fn repeated_idle_churn_reuses_slots_even_while_old_metadata_is_retained() {
        let queue = Arc::new(ReadyQueue::default());
        let mut stale = Vec::new();
        for _ in 0..256 {
            let member = queue.insert(7usize);
            stale.push(queue.pop().unwrap());
            drop(member);
            assert_eq!(queue.state.lock().unwrap().slots.len(), 1);
        }
        let live = queue.insert(7);
        for key in &stale {
            key.schedule();
        }
        assert_eq!(queue.len(), 1);
        assert!(queue.contains(&live));
        assert_lists(&queue);
        queue.close();
        assert!(queue.state.lock().unwrap().slots.is_empty());
    }

    #[test]
    fn external_key_does_not_keep_queue_or_native_membership_alive() {
        let queue = Arc::new(ReadyQueue::default());
        let weak = Arc::downgrade(&queue);
        let member = queue.insert(1usize);
        let key = queue.pop().unwrap();
        drop(queue);
        assert!(weak.upgrade().is_none());
        assert!(member.is_closed());
        key.schedule();
        drop(member);
        let other = Arc::new(ReadyQueue::default());
        let new = other.insert(1);
        key.schedule();
        assert_eq!(other.len(), 1);
        assert!(other.contains(&new));
    }

    #[test]
    fn live_selected_key_requeues_after_its_former_slot_is_reused() {
        let queue = Arc::new(ReadyQueue::default());
        let first = queue.insert(1usize);
        let former = slot_of(&queue, &first);
        let selected = queue.pop().unwrap();
        let second = queue.insert(2);
        assert_eq!(slot_of(&queue, &second), former, "actual pop-time reuse");
        selected.schedule();
        assert_ne!(slot_of(&queue, &first), former);
        // Duplicate wake coalesces; cancelling the new location leaves the
        // unrelated member in the old location untouched.
        selected.schedule();
        assert_eq!(queue.len(), 2);
        drop(first);
        assert_eq!(queue.len(), 1);
        assert!(second.matches(&queue.pop().unwrap()));
        selected.schedule();
        assert!(queue.pop().is_none());
        assert_lists(&queue);
    }

    #[test]
    fn many_live_idle_members_share_peak_queued_storage_and_cancel_independently() {
        let queue = Arc::new(ReadyQueue::default());
        let mut members = Vec::new();
        for key in 0..1024 {
            let member = queue.insert(key);
            assert!(member.matches(&queue.pop().unwrap()));
            assert_eq!(slot_of(&queue, &member), 0);
            members.push(member);
        }
        assert_eq!(queue.state.lock().unwrap().slots.len(), 1);
        let current = queue.insert(1024);
        // Old idle keys have no claim on the one occupied slot.
        drop(members.pop());
        queue.cancel_many(members.iter().take(512));
        assert!(queue.contains(&current));
        assert_eq!(queue.state.lock().unwrap().slots.len(), 1);
        queue.close();
        assert!(members.iter().all(ReadyMembership::is_closed));
        assert!(current.is_closed());
        for member in &members {
            member.schedule();
        }
        assert!(queue.pop().is_none());
        assert_eq!(queue.state.lock().unwrap().slots.capacity(), 0);
    }

    #[test]
    fn index_alone_cannot_remove_another_membership() {
        let queue = Arc::new(ReadyQueue::default());
        let member = queue.insert(7usize);
        let mut state = queue.state.lock().unwrap();
        // Defensive identity check: a forged obsolete index is unreachable via
        // the locked public API, but must still never authorize a removal.
        let impostor = ReadyKey {
            key: 7,
            queue: Arc::downgrade(&queue),
            closed: AtomicBool::new(false),
            slot: AtomicUsize::new(member.handle().slot.load(Ordering::Relaxed)),
        };
        assert!(!state.matches(&impostor));
        assert!(state.release(&impostor).is_none());
        assert!(state.matches(member.handle()));
        assert_eq!(state.queued, 1);
        drop(state);
        assert!(member.matches(&queue.pop().unwrap()));
    }
}
