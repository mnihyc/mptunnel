//! Payload-free wake ownership for either direction's shared prepared source.

use super::commands::ReliablePathCommandSender;
use super::native_commitment::{
    NativeCommitmentError, NativeCommitmentView, NativeOperationCommitment,
};
use super::writer_boundary::ReliableWriterReadyGuard;
use crate::model::path::{CarrierPathInstanceId, RelayPathInstance};
use crate::protocol::{Frame, StreamId};
use crate::runtime::error::RuntimeError;
use crate::runtime::path::ClientPathContext;
use crate::runtime::sender::{
    WeakSharedRequestProduct, WeakSharedResponseProduct, claim_prepared_request_data,
    claim_prepared_response_data,
};
use crate::runtime::stream::response::ResponseAcquisitionOutputId;
use crate::scheduler::TrafficClass;
use smallvec::SmallVec;
use std::future::Future;
use std::pin::Pin;
use std::sync::{
    Arc, Mutex, Weak,
    atomic::{AtomicU8, AtomicU64, Ordering},
};
use tokio::sync::Notify;

/// `Arc<Notify>` paired with a monotonic generation counter bumped on every
/// `notify_waiters()`, allowing hot paths to snapshot a `u64` and defer
/// `OwnedNotified` allocation until an actual blocked return.
#[derive(Debug, Clone)]
pub(in crate::runtime) struct VersionedNotify {
    notify: Arc<Notify>,
    generation: Arc<AtomicU64>,
}

impl Default for VersionedNotify {
    fn default() -> Self {
        Self::new()
    }
}

impl VersionedNotify {
    pub(in crate::runtime) fn new() -> Self {
        Self {
            notify: Arc::new(Notify::new()),
            generation: Arc::new(AtomicU64::new(0)),
        }
    }

    pub(in crate::runtime) fn notify_arc(&self) -> Arc<Notify> {
        self.notify.clone()
    }

    pub(in crate::runtime) fn ptr_eq(&self, other: &Self) -> bool {
        Arc::ptr_eq(&self.notify, &other.notify)
    }

    pub(in crate::runtime) fn generation(&self) -> u64 {
        self.generation.load(Ordering::Acquire)
    }

    pub(in crate::runtime) fn notify_waiters(&self) {
        self.generation.fetch_add(1, Ordering::Release);
        self.notify.notify_waiters();
    }

    pub(in crate::runtime) fn notified(&self) -> tokio::sync::futures::Notified<'_> {
        self.notify.notified()
    }

    pub(in crate::runtime) fn notified_owned(&self) -> tokio::sync::futures::OwnedNotified {
        self.notify.clone().notified_owned()
    }
}

/// Narrowed writer-boundary wake scope for a blocked prepared-original claim.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(in crate::runtime) enum BoundaryWakeScope<Id> {
    /// Another ready output beat the invoking writer; only wake on that winner
    /// leaving its ready epoch (`occupied_notify`).
    Competitor(Id),
    /// Blocked on stream-level or non-competitor state (no source, flow control,
    /// reinjection budget, or no selectable path); no other writer's boundary
    /// transition can unblock this output.
    None,
    /// Conservative fallback for early or revalidation exits: watch any other
    /// output that was ready when captured.
    AnyReady,
}

pub(in crate::runtime) async fn await_any_notified(
    mut waits: SmallVec<[Pin<Box<tokio::sync::futures::OwnedNotified>>; 4]>,
) {
    if waits.is_empty() {
        std::future::pending::<()>().await;
    }
    std::future::poll_fn(|cx| {
        for wait in &mut waits {
            if wait.as_mut().poll(cx).is_ready() {
                return std::task::Poll::Ready(());
            }
        }
        std::task::Poll::Pending
    })
    .await;
}

macro_rules! select_watch_arms {
    ($iter:ident, $($name:ident),+ $(,)?) => {{
        $(let mut $name = $iter.next().expect("watch entry");)+
        tokio::select! {
            $(_ = $name.changed() => {},)+
        }
    }};
}

#[inline(never)]
async fn await_many_watches<T: Send + Sync + 'static>(
    watches: SmallVec<[tokio::sync::watch::Receiver<T>; 4]>,
) {
    let boxed: Vec<PreparedOriginalWait> = watches
        .into_iter()
        .map(|mut w| {
            Box::pin(async move {
                let _ = w.changed().await;
            }) as PreparedOriginalWait
        })
        .collect();
    let _ = futures::future::select_all(boxed).await;
}

pub(in crate::runtime) async fn await_any_watch<T: Send + Sync + 'static>(
    watches: SmallVec<[tokio::sync::watch::Receiver<T>; 4]>,
) {
    let mut iter = watches.into_iter();
    match iter.len() {
        0 => std::future::pending::<()>().await,
        1 => select_watch_arms!(iter, w0),
        2 => select_watch_arms!(iter, w0, w1),
        3 => select_watch_arms!(iter, w0, w1, w2),
        4 => select_watch_arms!(iter, w0, w1, w2, w3),
        _ => {
            let remaining: SmallVec<[tokio::sync::watch::Receiver<T>; 4]> = iter.collect();
            Box::pin(await_many_watches(remaining)).await;
        }
    }
}

const OUTSTANDING: u8 = 1;
const NOTIFIED_AGAIN: u8 = 2;
const DEFERRED_WAIT: u8 = 4;
/// Sole-notice responsibility: the publisher told ONLY this registration.
///
/// A publisher may wake one registration instead of every registration of its
/// Product: for fresh queued source (the targeted wake) and for a quiet
/// ACK/credit update that only a recovery watcher needs (the single
/// quiet-recovery notice). It marks that notice `SOLE`. The bit is only ever
/// set together with `OUTSTANDING`, so the notice exists: queued in its
/// writer's lane, waiting for lane capacity, deferred, or held by the writer.
///
/// Principle: a sole responsibility may rest only with a party that will act
/// without waiting on other work. Otherwise every sibling is told, which is
/// the behaviour without this optimisation. Telling them is a re-offer
/// (`release_marks`): one ordinary notice to every sibling registration
/// through `PreparedOriginalPeers`, taken once by `fetch_and`, never sent to
/// the releasing registration, and needing no Product lock, so a contended
/// Product owner cannot lose it. The rules, by name:
///
/// * S1, arm then revalidate (`arm_sole`). Every arming (`notify_sole`, the
///   single forward in `notify_selected`, a successor notice in `Drop`)
///   publishes the bit and the notice, enrols the registration in its
///   writer's `PreparedWriterMarks`, and only then re-reads the writer
///   (`writer_is_ready_for`). Not inside a ready epoch of this instance at
///   that instant, or its loop suspended in other work: release.
///   `ReliableWriterBoundary` and `ReliableWriterSuspension` carry the
///   ordering arguments.
/// * S2, turn loss (`ReliablePathCommandReceivers::withdraw_writer_ready`,
///   boundary invalidation). Real non-notice work, inbound routing, a refusal
///   or a drain occupies the writer: every `SOLE` enrolled on it is released.
/// * S3, own claim (`PreparedOriginalWork::try_claim`). `Busy` keeps the bit:
///   the Product was not observed and the turn was not spent, so S2 and P
///   still cover it. A claim discharges under the Product lock when nothing
///   is left to answer for: the queued source is drained and, for a quiet
///   notice, this registration took the recovery watch, or an active watcher
///   exists, or nothing is retained. A selection mismatch forwards once
///   (`FORWARDED`), re-armed on the selected writer under S1. Every other
///   outcome that still holds the bit releases it, including a commit that
///   left source queued: that turn is spent, so the rest goes to everyone.
/// * S4, foreign claims. A claim that spends the writer's turn also releases
///   the `SOLE` notices of OTHER registrations still queued on it: each was
///   nominated for that turn. The writer still reaches them in FIFO order;
///   the siblings no longer wait for it to.
/// * P, suspension (`ReliableWriterSuspension`). A writer loop may keep what
///   it answers for alone across a `Pending` only while it is parked inside
///   its own command receive with a ready epoch published. Every other
///   `Pending`, and the end of the loop, releases every `SOLE` and `WATCH`
///   enrolled on it. This is enforced where the loop is polled, not by
///   auditing each await for a preceding withdrawal.
///
/// Only the Product owner removes a registration, and that membership
/// publication notifies all remaining registrations.
const SOLE: u8 = 8;
/// Qualifies `SOLE`: this notice already used the single forward, so a second
/// selection mismatch re-offers to every sibling. Bounds one publication to
/// 1 (nominee) + 1 (forward) + N-1 (re-offer) notices.
const FORWARDED: u8 = 16;
/// This registration answers for its Product's recovery watch.
///
/// A quiet stream (nothing queued, no ACK gap, credit left) keeps one writer's
/// notice parked on the recovery deadline, and every other writer's claim
/// returns `Empty` on seeing that active watcher. The watch is a sole
/// responsibility like `SOLE`, so it is marked: under the Product lock where
/// a claim records the watcher, and where an Original commit leaves the
/// stream quiet with no other active watcher, because the committer's
/// requeued notice is then the only party that will take the watch
/// (`take_recovery_watch`). Like `SOLE` it exists only with `OUTSTANDING`.
/// At most one registration of a Product holds it: taking it clears every
/// other holder under the Product lock. A recorded watcher counts as active
/// only while it holds the mark, so a released watch is retaken by the next
/// claimant instead of being left with a writer that already gave it up.
///
/// W: unlike `SOLE`, plain turn loss (S2) does not release it. Nothing is
/// queued for the lost turn, the watch is a timer, and inbound traffic on the
/// watcher's own path would hand it off on every frame. It is released, each
/// time with one re-offer, by P (the watcher's writer suspends in other
/// work), by a refusal (`writer_change_wait`), by boundary invalidation, and
/// when its notice is dropped (`Drop for PreparedOriginalWork`: cancelled,
/// replaced, queue closed). It is discharged silently under the Product lock
/// when another registration takes the watch or when nothing is retained.
/// A bare reset of the Product's record does not clear it: the holder's
/// parked notice is still the only party, and stays covered by these rules
/// until another registration takes the watch.
const WATCH: u8 = 32;

pub(in crate::runtime) type PreparedOriginalWait =
    Pin<Box<dyn Future<Output = ()> + Send + 'static>>;

/// Native reads happen before final Product ownership. The exact FIFO's captured
/// acceptance/packetization boundary then qualifies new Original opportunity.
pub(in crate::runtime) struct PreparedNativeCommitmentInputs<K> {
    entries: SmallVec<[(K, Result<NativeCommitmentView, NativeCommitmentError>); 8]>,
}

impl<K: Copy + Eq> PreparedNativeCommitmentInputs<K> {
    pub(in crate::runtime) fn empty() -> Self {
        Self {
            entries: SmallVec::new(),
        }
    }

    pub(in crate::runtime) fn capture(
        handles: impl IntoIterator<Item = (K, Option<NativeOperationCommitment>)>,
    ) -> Self {
        Self {
            entries: handles
                .into_iter()
                .filter_map(|(key, handle)| handle.map(|handle| (key, handle.capture())))
                .collect(),
        }
    }

    /// Surface only the invoking FIFO's failure through its physical writer.
    /// This uses only the captured Native result; it never queries Native while
    /// the final Product owner is held.
    pub(in crate::runtime) fn check_selected(
        &self,
        identity: K,
    ) -> Result<(), NativeCommitmentError> {
        let Some((_, captured)) = self
            .entries
            .iter()
            .find(|(current, _)| *current == identity)
        else {
            return Ok(());
        };
        captured.as_ref().map(|_| ()).map_err(Clone::clone)
    }

    /// Subscribe to the invoking send half even when no operation is blocked.
    /// Future construction performs no Native read; the writer polls it after
    /// releasing Product ownership. Unsupported FIFOs supply no fabricated wake.
    pub(in crate::runtime) fn selected_terminal_wait(
        &self,
        identity: K,
    ) -> Option<PreparedOriginalWait> {
        let (_, captured) = self
            .entries
            .iter()
            .find(|(current, _)| *current == identity)?;
        Some(match captured {
            Ok(view) => {
                let terminal = view.wait_until_terminated();
                Box::pin(async move {
                    let _ = terminal.await;
                })
            }
            Err(_) => Box::pin(std::future::ready(())),
        })
    }

    pub(in crate::runtime) fn original_ready(
        &self,
        ready: &[K],
        waits: &mut Vec<PreparedOriginalWait>,
    ) -> SmallVec<[K; 16]> {
        ready
            .iter()
            .copied()
            .filter(|key| {
                let Some((_, captured)) = self.entries.iter().find(|(current, _)| current == key)
                else {
                    // No exact capability was supplied. This is not an empty-FIFO
                    // receipt; all the existing Product/native authorities remain.
                    return true;
                };
                let Ok(view) = captured else {
                    // The invoking writer surfaces its own failure through
                    // check_selected. Other FIFOs remain excluded here until
                    // their own notice or lifecycle retires them.
                    return false;
                };
                match view.barrier() {
                    None => true,
                    Some(barrier) => {
                        waits.push(Box::pin(async move {
                            let _ = barrier.wait_until_packetized().await;
                        }));
                        false
                    }
                }
            })
            .collect()
    }
}

pub(in crate::runtime) fn prepared_wait_with_native_commitment(
    ordinary: PreparedOriginalWait,
    mut native: Vec<PreparedOriginalWait>,
) -> PreparedOriginalWait {
    if native.is_empty() {
        return ordinary;
    }
    native.push(ordinary);
    Box::pin(async move {
        let _ = futures::future::select_all(native).await;
    })
}

pub(in crate::runtime) fn prepared_wait_with_recovery_deadline(
    ordinary: PreparedOriginalWait,
    deadline: Option<std::time::Instant>,
) -> PreparedOriginalWait {
    let Some(deadline) = deadline else {
        return ordinary;
    };
    Box::pin(async move {
        tokio::select! {
            () = ordinary => {}
            () = tokio::time::sleep_until(deadline.into()) => {}
        }
    })
}

pub(in crate::runtime) enum PreparedOriginalClaim {
    Claimed {
        frame: Frame,
        /// Exact source observation after this prefix was committed; not admission credit.
        source_backlogged: bool,
        requeue_needed: bool,
    },
    /// Failure belongs to the invoking FIFO, not the shared Product source.
    CarrierFailed(RuntimeError),
    /// One exact repair queue/copy Apply committed; no Original was claimed.
    RecoveryQueued,
    Busy(PreparedOriginalWait),
    Blocked(PreparedOriginalWait),
    Empty,
}

// Stored once in an Arc registration; queued and waiting notices hold only Weak.
// Keep the request context inline rather than adding a second allocation solely
// to equalize variants. This does not enlarge each queued notice.
#[allow(clippy::large_enum_variant)]
enum PreparedOriginalSource {
    Request {
        product: WeakSharedRequestProduct,
        context: ClientPathContext,
        instance: RelayPathInstance,
    },
    Response {
        product: WeakSharedResponseProduct,
        instance: ResponseAcquisitionOutputId,
    },
}

#[derive(Debug, Clone, Copy)]
enum PreparedOriginalInstance {
    Request(RelayPathInstance),
    Response(ResponseAcquisitionOutputId),
}

impl PreparedOriginalInstance {
    fn path_instance_id(self) -> CarrierPathInstanceId {
        match self {
            Self::Request(instance) => instance.path_instance_id,
            Self::Response(instance) => instance.path_instance_id,
        }
    }
}

/// Every live registration one Product source has issued. A writer reaches its
/// siblings here without the Product lock; see `SOLE`.
#[derive(Default)]
pub(in crate::runtime) struct PreparedOriginalPeers {
    // Leaf lock: held only to copy or edit this handle list, never across a
    // notice, a claim or another lock acquisition.
    members: Mutex<SmallVec<[Weak<PreparedOriginalRegistration>; 4]>>,
}

impl PreparedOriginalPeers {
    fn enroll(&self, registration: &Arc<PreparedOriginalRegistration>) {
        let mut members = self.members.lock().expect("prepared peer set");
        // Replaced registrations leave dead handles; prune them here so the
        // list stays bounded by the live registrations of this source.
        members.retain(|member| member.strong_count() > 0);
        members.push(Arc::downgrade(registration));
    }

    fn others(
        &self,
        registration: &PreparedOriginalRegistration,
    ) -> SmallVec<[Arc<PreparedOriginalRegistration>; 8]> {
        self.members
            .lock()
            .expect("prepared peer set")
            .iter()
            .filter_map(Weak::upgrade)
            .filter(|member| !std::ptr::eq(member.as_ref(), registration))
            .collect()
    }
}

/// What a writer's mark set needs from a registration. The set lives in the
/// command queue's shared state; a trait object keeps that type from
/// structurally containing every Product type a registration refers to.
trait MarkedRegistration: Send + Sync {
    fn release_marks(&self, marks: u8);
}

type MarkedRegistrationHandle = Weak<dyn MarkedRegistration>;

/// The `SOLE` and `WATCH` marks resting on one physical writer, kept with its
/// boundary so the writer reaches them without any Product lock.
///
/// The registration's state bits are the truth and are taken once by
/// `fetch_and`. This list is their index: every change of a mark is followed
/// by `sync` from the same thread, so the last `sync` leaves the entry equal
/// to the bits. A stale entry costs one slow path and releases nothing.
#[derive(Debug, Default)]
pub(in crate::runtime) struct PreparedWriterMarks {
    // Entries holding `SOLE` in the low half, `WATCH` in the high half.
    // Written under `members` with `SeqCst` (see `ReliableWriterBoundary`);
    // zero is the common case and costs the writer one load.
    enrolled: AtomicU64,
    // Leaf lock: held only to copy or edit this handle list, never across a
    // notice, a claim or another lock acquisition.
    members: Mutex<SmallVec<[(MarkedRegistrationHandle, u8); 4]>>,
}

impl PreparedWriterMarks {
    const WATCH_SHIFT: u32 = 32;

    fn count_mask(marks: u8) -> u64 {
        let sole = if marks & SOLE != 0 {
            u64::from(u32::MAX)
        } else {
            0
        };
        let watch = if marks & WATCH != 0 {
            u64::from(u32::MAX) << Self::WATCH_SHIFT
        } else {
            0
        };
        sole | watch
    }

    /// The writer's half of the race: called only after it ended its turn.
    fn holds(&self, marks: u8) -> bool {
        self.enrolled.load(Ordering::SeqCst) & Self::count_mask(marks) != 0
    }

    fn publish_counts(&self, members: &[(MarkedRegistrationHandle, u8)]) {
        let mut enrolled = 0u64;
        for (_, held) in members {
            enrolled += u64::from(held & SOLE != 0);
            enrolled += u64::from(held & WATCH != 0) << Self::WATCH_SHIFT;
        }
        if self.enrolled.load(Ordering::Relaxed) != enrolled {
            self.enrolled.store(enrolled, Ordering::SeqCst);
        }
    }

    /// Make `registration`'s entry equal to the marks it holds now.
    fn sync(&self, registration: &PreparedOriginalRegistration) {
        let mut members = self.members.lock().expect("prepared writer marks");
        let held = registration.state.load(Ordering::Acquire) & (SOLE | WATCH);
        let position = members
            .iter()
            .position(|(member, _)| std::ptr::addr_eq(member.as_ptr(), registration));
        match position {
            Some(position) if held == 0 => {
                members.swap_remove(position);
            }
            Some(position) => members[position].1 = held,
            None if held == 0 => return,
            None => {
                // Replaced registrations leave dead handles; prune them here
                // so the list stays bounded by the live marks on this writer.
                members.retain(|(member, _)| member.strong_count() > 0);
                members.push((registration.this.clone(), held));
            }
        }
        self.publish_counts(&members);
    }

    fn forget(&self, registration: &PreparedOriginalRegistration) {
        let mut members = self.members.lock().expect("prepared writer marks");
        members.retain(|(member, _)| !std::ptr::addr_eq(member.as_ptr(), registration));
        self.publish_counts(&members);
    }

    /// Every registration enrolled for any of `marks`, with those marks
    /// removed from its entry. The caller releases each outside this lock.
    fn take(&self, marks: u8) -> SmallVec<[Arc<dyn MarkedRegistration>; 4]> {
        let mut taken = SmallVec::new();
        let mut members = self.members.lock().expect("prepared writer marks");
        members.retain(|(member, held)| {
            if *held & marks == 0 {
                return true;
            }
            let Some(registration) = member.upgrade() else {
                return false;
            };
            taken.push(registration);
            *held &= !marks;
            *held != 0
        });
        self.publish_counts(&members);
        taken
    }

    /// Re-offer every `marks` responsibility resting on this writer. The
    /// caller is the writer after ending its turn, or whoever invalidated its
    /// boundary. No Product lock; one load when nothing is enrolled.
    fn release(&self, marks: u8) {
        if !self.holds(marks) {
            return;
        }
        for registration in self.take(marks) {
            registration.release_marks(marks);
        }
    }

    /// S2: real work, a refusal or a drain took the writer's turn.
    pub(in crate::runtime::path) fn release_for_turn_loss(&self) {
        self.release(SOLE);
    }

    /// P and boundary invalidation: the writer waits on other work, or will
    /// never return. `WATCH` goes too (W).
    pub(in crate::runtime::path) fn release_for_absent_writer(&self) {
        self.release(SOLE | WATCH);
    }

    /// P's question before it reads the boundary.
    pub(in crate::runtime::path) fn any_enrolled(&self) -> bool {
        self.holds(SOLE | WATCH)
    }

    /// (`SOLE` entries, `WATCH` entries) enrolled on this writer.
    #[cfg(test)]
    pub(in crate::runtime) fn enrolled_for_test(&self) -> (usize, usize) {
        let enrolled = self.enrolled.load(Ordering::SeqCst);
        (
            (enrolled & u64::from(u32::MAX)) as usize,
            (enrolled >> Self::WATCH_SHIFT) as usize,
        )
    }
}

/// Product alone retains this registration. A queued or waiting notice holds
/// only Weak, so carrier work cannot keep cancelled logical source alive.
pub(in crate::runtime) struct PreparedOriginalRegistration {
    source: PreparedOriginalSource,
    stream_id: StreamId,
    instance: PreparedOriginalInstance,
    commands: ReliablePathCommandSender,
    lane: TrafficClass,
    state: AtomicU8,
    notified: Arc<Notify>,
    dropped: Arc<Notify>,
    peers: Arc<PreparedOriginalPeers>,
    // The handle a writer's mark set keeps for this registration.
    this: MarkedRegistrationHandle,
    #[cfg(test)]
    reoffers: std::sync::atomic::AtomicUsize,
}

impl std::fmt::Debug for PreparedOriginalRegistration {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("PreparedOriginalRegistration")
            .field("stream_id", &self.stream_id)
            .field("instance", &self.instance)
            .field("lane", &self.lane)
            .finish_non_exhaustive()
    }
}

impl PreparedOriginalRegistration {
    pub(in crate::runtime) fn new(
        product: WeakSharedRequestProduct,
        context: ClientPathContext,
        stream_id: StreamId,
        instance: RelayPathInstance,
        commands: ReliablePathCommandSender,
        lane: TrafficClass,
        peers: &Arc<PreparedOriginalPeers>,
    ) -> Arc<Self> {
        let registration = Arc::new_cyclic(|this| Self {
            source: PreparedOriginalSource::Request {
                product,
                context,
                instance,
            },
            stream_id,
            instance: PreparedOriginalInstance::Request(instance),
            commands,
            lane,
            state: AtomicU8::new(0),
            notified: Arc::new(Notify::new()),
            dropped: Arc::new(Notify::new()),
            peers: peers.clone(),
            this: Weak::<Self>::clone(this),
            #[cfg(test)]
            reoffers: std::sync::atomic::AtomicUsize::new(0),
        });
        peers.enroll(&registration);
        registration
    }

    pub(in crate::runtime) fn new_response(
        product: WeakSharedResponseProduct,
        stream_id: StreamId,
        instance: ResponseAcquisitionOutputId,
        commands: ReliablePathCommandSender,
        lane: TrafficClass,
        peers: &Arc<PreparedOriginalPeers>,
    ) -> Arc<Self> {
        let registration = Arc::new_cyclic(|this| Self {
            source: PreparedOriginalSource::Response { product, instance },
            stream_id,
            instance: PreparedOriginalInstance::Response(instance),
            commands,
            lane,
            state: AtomicU8::new(0),
            notified: Arc::new(Notify::new()),
            dropped: Arc::new(Notify::new()),
            peers: peers.clone(),
            this: Weak::<Self>::clone(this),
            #[cfg(test)]
            reoffers: std::sync::atomic::AtomicUsize::new(0),
        });
        peers.enroll(&registration);
        registration
    }

    pub(in crate::runtime) fn request_instance(&self) -> Option<RelayPathInstance> {
        match self.instance {
            PreparedOriginalInstance::Request(instance) => Some(instance),
            PreparedOriginalInstance::Response(_) => None,
        }
    }

    pub(in crate::runtime) fn response_instance(&self) -> Option<ResponseAcquisitionOutputId> {
        match self.instance {
            PreparedOriginalInstance::Response(instance) => Some(instance),
            PreparedOriginalInstance::Request(_) => None,
        }
    }
    pub(in crate::runtime) fn lane(&self) -> TrafficClass {
        self.lane
    }

    pub(in crate::runtime) fn is_writer_ready(&self) -> bool {
        self.commands
            .writer_boundary()
            .snapshot()
            .is_some_and(|ready| ready.instance() == self.instance.path_instance_id())
    }

    pub(in crate::runtime) fn is_idle_tcp_writer(&self) -> bool {
        let is_tcp = match self.instance {
            PreparedOriginalInstance::Response(id) => {
                id.key.underlay == crate::protocol::UnderlayProtocol::Tcp
            }
            PreparedOriginalInstance::Request(id) => {
                id.key.underlay == crate::protocol::UnderlayProtocol::Tcp
            }
        };
        is_tcp && self.commands.pending_bytes() == 0 && self.commands.active_flow_counts().0 <= 2
    }

    pub(in crate::runtime) fn is_tcp_writer_unloaded(&self) -> bool {
        let is_tcp = match self.instance {
            PreparedOriginalInstance::Response(id) => {
                id.key.underlay == crate::protocol::UnderlayProtocol::Tcp
            }
            PreparedOriginalInstance::Request(id) => {
                id.key.underlay == crate::protocol::UnderlayProtocol::Tcp
            }
        };
        is_tcp && self.commands.pending_bytes() == 0
    }

    pub(in crate::runtime) fn is_deferred_waiting(&self) -> bool {
        self.state.load(Ordering::Acquire) & DEFERRED_WAIT != 0
    }

    /// Under the Product lock: whether this registration answers for the
    /// recovery watch. A recorded watcher without the mark gave the watch up.
    pub(in crate::runtime) fn holds_recovery_watch(&self) -> bool {
        self.state.load(Ordering::Acquire) & WATCH != 0
    }

    pub(in crate::runtime) fn notify(self: &Arc<Self>) {
        self.publish_notice(0);
    }

    /// Publisher only, under the Product lock: this registration alone is told
    /// about the queued source or the quiet update. Its notice answers for
    /// that; see `SOLE`.
    pub(in crate::runtime) fn notify_sole(self: &Arc<Self>) {
        self.publish_notice(SOLE);
    }

    /// `mark` is 0, `SOLE` (fresh nomination) or `SOLE | FORWARDED`. The mark
    /// and the notice are one atomic update, so `SOLE` never exists without an
    /// outstanding notice to carry it.
    fn publish_notice(self: &Arc<Self>, mark: u8) {
        #[cfg(test)]
        PUBLISHED_NOTICES.with(|count| count.set(count.get() + 1));
        let previous = self
            .state
            .fetch_update(Ordering::AcqRel, Ordering::Acquire, |state| {
                // A fresh nomination restores the single forward.
                let state = if mark == SOLE {
                    state & !FORWARDED
                } else {
                    state
                };
                Some(if state & OUTSTANDING == 0 {
                    (state & (SOLE | FORWARDED | WATCH)) | OUTSTANDING | mark
                } else {
                    state | NOTIFIED_AGAIN | mark
                })
            })
            .expect("prepared notice state update always succeeds");
        if previous & OUTSTANDING != 0 {
            self.notified.notify_waiters();
        } else {
            self.commands.enqueue_prepared_work(PreparedOriginalWork {
                registration: Arc::downgrade(self),
                stream_id: self.stream_id,
                instance: self.instance,
                lane: self.lane,
            });
        }
        if mark & SOLE != 0 {
            self.arm_sole();
        }
    }

    /// S1. The bit and the notice are published; enrol, and only then read
    /// the writer. A writer that left its ready epoch, or suspended in other
    /// work, before this read either sees the enrolment when it reads its
    /// mark set (it ends the epoch, or marks itself suspended, first) or is
    /// seen here as unable to answer. Either way the siblings are told. A
    /// publisher reaches the release while it holds the Product lock, exactly
    /// as its broadcast branch notifies under that lock.
    fn arm_sole(&self) {
        self.commands.prepared_marks().sync(self);
        if !self
            .commands
            .writer_is_ready_for(self.instance.path_instance_id())
        {
            self.release_marks(SOLE);
        }
    }

    /// Claimant, after releasing the Product: the scheduler selected another
    /// registration for the source this notice was woken for. A sole
    /// responsibility moves with the notice once, re-armed on the selected
    /// writer under S1; a second mismatch tells every sibling. Without a
    /// registration for the selected output the bit stays here and
    /// `try_claim` re-offers it.
    pub(in crate::runtime) fn notify_selected(&self, selected: Option<&Arc<Self>>) {
        let Some(selected) = selected else {
            return;
        };
        let previous = if self.state.load(Ordering::Acquire) & SOLE != 0 {
            let previous = self.state.fetch_and(!(SOLE | FORWARDED), Ordering::AcqRel);
            if previous & SOLE != 0 {
                self.commands.prepared_marks().sync(self);
            }
            previous
        } else {
            0
        };
        if previous & SOLE == 0 {
            selected.publish_notice(0);
        } else if previous & FORWARDED == 0 {
            selected.publish_notice(SOLE | FORWARDED);
        } else {
            // Every sibling, the selected one included.
            self.reoffer_to_peers();
        }
    }

    /// Under the Product lock, after an Original commit left no queued source:
    /// nothing remains for a sole notice to answer for. A silent clear is only
    /// legal under that lock, which orders it before any later nomination.
    pub(in crate::runtime) fn discharge_sole_notice(&self) {
        self.discharge_marks(SOLE);
    }

    /// Under the Product lock: neither queued source nor retained data is
    /// left, so there is nothing to answer for and nothing to watch.
    pub(in crate::runtime) fn discharge_idle_source(&self) {
        self.discharge_marks(SOLE | WATCH);
    }

    /// Under the Product lock: this registration answers for the recovery
    /// watch from here on, and every other registration of the Product is
    /// silently relieved of it. `source_drained` (nothing is queued) also
    /// discharges this notice's `SOLE`: the watch is all that was left to
    /// answer for. The caller is the claimant inside its own claim, so its
    /// writer reads the mark set only afterwards; no revalidation is needed.
    pub(in crate::runtime) fn take_recovery_watch(
        &self,
        registrations: &[Arc<Self>],
        source_drained: bool,
    ) {
        let discharged = if source_drained { SOLE | FORWARDED } else { 0 };
        let state = self.state.load(Ordering::Acquire);
        if state & WATCH != 0 && state & discharged & SOLE == 0 {
            // Already the one holder; see `WATCH`.
            return;
        }
        if state & WATCH == 0 {
            for other in registrations {
                if !std::ptr::eq(other.as_ref(), self) {
                    other.discharge_marks(WATCH);
                }
            }
        }
        let previous = self
            .state
            .fetch_update(Ordering::AcqRel, Ordering::Acquire, |state| {
                let state = state & !discharged;
                Some(if state & OUTSTANDING != 0 {
                    state | WATCH
                } else {
                    state
                })
            })
            .expect("prepared watch state update always succeeds");
        let current = self.state.load(Ordering::Acquire);
        if (previous ^ current) & (SOLE | WATCH) != 0 {
            self.commands.prepared_marks().sync(self);
        }
    }

    /// Silent clear. Only legal under the Product lock, when another party
    /// answers or nothing is left to answer for.
    fn discharge_marks(&self, marks: u8) {
        if self.state.load(Ordering::Acquire) & marks == 0 {
            return;
        }
        let cleared = if marks & SOLE != 0 {
            marks | FORWARDED
        } else {
            marks
        };
        if self.state.fetch_and(!cleared, Ordering::AcqRel) & marks != 0 {
            self.commands.prepared_marks().sync(self);
        }
    }

    fn reoffer_to_peers(&self) {
        #[cfg(test)]
        {
            SOLE_REOFFERS.with(|count| count.set(count.get() + 1));
            self.reoffers
                .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        }
        for peer in self.peers.others(self) {
            peer.notify();
        }
    }

    #[cfg(test)]
    pub(in crate::runtime) fn sole_notice_pending(&self) -> bool {
        self.state.load(Ordering::Acquire) & SOLE != 0
    }

    /// Re-offers this registration performed so far, on any thread.
    #[cfg(test)]
    pub(in crate::runtime) fn reoffers_for_test(&self) -> usize {
        self.reoffers.load(std::sync::atomic::Ordering::Relaxed)
    }
}

#[cfg(test)]
thread_local! {
    static SOLE_REOFFERS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
    static PUBLISHED_NOTICES: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

/// Notices told to any registration so far on the calling test thread, by a
/// publisher, a forward or a re-offer, whether queued or coalesced.
#[cfg(test)]
pub(in crate::runtime) fn notices_published_on_this_thread() -> usize {
    PUBLISHED_NOTICES.with(std::cell::Cell::get)
}

/// Sole-notice re-offers performed so far on the calling test thread.
#[cfg(test)]
pub(in crate::runtime) fn sole_reoffers_on_this_thread() -> usize {
    SOLE_REOFFERS.with(std::cell::Cell::get)
}

impl MarkedRegistration for PreparedOriginalRegistration {
    /// This registration can no longer answer alone. Exactly one caller takes
    /// the bits and tells every sibling once, even when both marks go; no
    /// Product lock.
    fn release_marks(&self, marks: u8) {
        if self.state.load(Ordering::Acquire) & marks == 0 {
            return;
        }
        let cleared = if marks & SOLE != 0 {
            marks | FORWARDED
        } else {
            marks
        };
        if self.state.fetch_and(!cleared, Ordering::AcqRel) & marks != 0 {
            self.commands.prepared_marks().sync(self);
            self.reoffer_to_peers();
        }
    }
}

impl Drop for PreparedOriginalRegistration {
    fn drop(&mut self) {
        if *self.state.get_mut() & (SOLE | WATCH) != 0 {
            // Removed by the Product owner with a notice still outstanding;
            // that membership publication tells the remaining registrations.
            self.commands.prepared_marks().forget(self);
        }
        self.dropped.notify_waiters();
    }
}

/// Exact identifiers are metadata, not a payload, DSN, target reservation or
/// Product owner. One token spans queueing, deferred waiting and writer use.
pub(in crate::runtime) struct PreparedOriginalWork {
    registration: Weak<PreparedOriginalRegistration>,
    stream_id: StreamId,
    instance: PreparedOriginalInstance,
    lane: TrafficClass,
}

impl PreparedOriginalWork {
    pub(in crate::runtime) fn stream_id(&self) -> StreamId {
        self.stream_id
    }
    pub(in crate::runtime) fn path_instance_id(&self) -> CarrierPathInstanceId {
        self.instance.path_instance_id()
    }
    pub(in crate::runtime) fn request_instance(&self) -> Option<RelayPathInstance> {
        match self.instance {
            PreparedOriginalInstance::Request(instance) => Some(instance),
            PreparedOriginalInstance::Response(_) => None,
        }
    }
    pub(in crate::runtime) fn response_instance(&self) -> Option<ResponseAcquisitionOutputId> {
        match self.instance {
            PreparedOriginalInstance::Response(instance) => Some(instance),
            PreparedOriginalInstance::Request(_) => None,
        }
    }
    pub(in crate::runtime) fn lane(&self) -> TrafficClass {
        self.lane
    }

    pub(in crate::runtime) fn try_claim(
        &self,
        ready: &ReliableWriterReadyGuard,
    ) -> PreparedOriginalClaim {
        let Some(registration) = self.registration.upgrade() else {
            return PreparedOriginalClaim::Empty;
        };
        // A fresh claim observes all work notifications preceding this point.
        // A later notification survives in NOTIFIED_AGAIN until token release.
        registration
            .state
            .fetch_and(!NOTIFIED_AGAIN, Ordering::AcqRel);
        let claim = match &registration.source {
            PreparedOriginalSource::Request {
                product,
                context,
                instance,
            } => match product.upgrade() {
                Some(product) => {
                    claim_prepared_request_data(&product, context, *instance, ready, &registration)
                }
                None => PreparedOriginalClaim::Empty,
            },
            PreparedOriginalSource::Response { product, instance } => match product.upgrade() {
                Some(product) => {
                    claim_prepared_response_data(&product, *instance, ready, &registration)
                }
                None => PreparedOriginalClaim::Empty,
            },
        };
        // S3. `Busy`: the Product was not observed and this writer's turn was
        // not spent; the same notice retries on unlock and keeps answering.
        // Every other outcome either discharged the bit under the Product
        // lock, forwarded it, or leaves this notice unable to answer alone:
        // blocked, empty or failed, and also committed with source left,
        // because the commit spent the turn this notice was nominated for.
        if !matches!(claim, PreparedOriginalClaim::Busy(_)) {
            registration.release_marks(SOLE);
        }
        // S4. This writer's turn is spent, normally by the commit above, and
        // every other `SOLE` notice still queued on it was nominated for that
        // turn.
        if !ready.receipt().is_current() {
            registration
                .commands
                .prepared_marks()
                .release_for_turn_loss();
        }
        claim
    }

    pub(in crate::runtime) fn requeue(self) {
        if let Some(registration) = self.registration.upgrade() {
            registration.commands.enqueue_prepared_work(self);
        }
    }

    /// The writer refuses this notice before any claim. Whatever it answered
    /// for alone, queued source and recovery watch, returns to every sibling
    /// with one re-offer. Call this before the writer's own turn-loss release
    /// so one refusal tells the siblings once.
    pub(in crate::runtime::path) fn release_for_refusal(&self) {
        if let Some(registration) = self.registration.upgrade() {
            registration.release_marks(SOLE | WATCH);
        }
    }

    /// An occupied writer has observed this notice without claiming source.
    /// Wait for its next physical boundary; retain no source or registration.
    /// Only this writer can move that boundary, so the notice first returns
    /// what it answered for alone to every sibling: this is the one way to
    /// obtain the wait.
    pub(in crate::runtime::path) fn writer_change_wait(&self) -> Option<PreparedOriginalWait> {
        let registration = self.registration.upgrade()?;
        registration
            .state
            .fetch_and(!NOTIFIED_AGAIN, Ordering::AcqRel);
        registration.release_marks(SOLE | WATCH);
        let mut wait = Box::pin(
            registration
                .commands
                .writer_boundary()
                .change_notify()
                .notified_owned(),
        );
        wait.as_mut().enable();
        Some(wait)
    }

    /// Arm while holding a temporary upgrade, then retain no strong owner in
    /// the wait. Registration removal cannot race past cancellation arming.
    pub(in crate::runtime::path) fn cancellation_wait(&self) -> Option<PreparedOriginalWait> {
        let registration = self.registration.upgrade()?;
        let mut dropped = Box::pin(registration.dropped.clone().notified_owned());
        dropped.as_mut().enable();
        Some(dropped)
    }

    pub(in crate::runtime::path) fn after_wait(
        self,
        wait: PreparedOriginalWait,
    ) -> PreparedOriginalWait {
        struct DeferredWaitGuard {
            registration: Weak<PreparedOriginalRegistration>,
        }
        impl Drop for DeferredWaitGuard {
            fn drop(&mut self) {
                if let Some(registration) = self.registration.upgrade() {
                    registration
                        .state
                        .fetch_and(!DEFERRED_WAIT, Ordering::AcqRel);
                }
            }
        }
        let cancellation = self.cancellation_wait();
        let notification = self.registration.upgrade().map(|registration| {
            registration.state.fetch_or(DEFERRED_WAIT, Ordering::AcqRel);
            let mut notified = Box::pin(registration.notified.clone().notified_owned());
            notified.as_mut().enable();
            let already_notified = registration.state.load(Ordering::Acquire) & NOTIFIED_AGAIN != 0;
            // The registration is released before returning this owned wait.
            async move {
                if !already_notified {
                    notified.await;
                }
            }
        });
        let deferred_guard = DeferredWaitGuard {
            registration: self.registration.clone(),
        };
        Box::pin(async move {
            let _deferred_guard = deferred_guard;
            let (Some(cancelled), Some(notified)) = (cancellation, notification) else {
                return;
            };
            tokio::select! {
                biased;
                () = cancelled => {}
                () = notified => self.requeue(),
                () = wait => self.requeue(),
            }
        })
    }
}

impl Drop for PreparedOriginalWork {
    fn drop(&mut self) {
        if let Some(registration) = self.registration.upgrade() {
            let previous = registration.state.swap(0, Ordering::AcqRel);
            if previous & (SOLE | WATCH) != 0 {
                registration.commands.prepared_marks().sync(&registration);
            }
            let succeeded = previous & NOTIFIED_AGAIN != 0;
            // A dropped watch always goes to the siblings (W). They are then
            // all told, so a successor has no sole responsibility to inherit.
            let reoffer = previous & WATCH != 0 || (previous & SOLE != 0 && !succeeded);
            if succeeded {
                // The successor notice inherits a sole responsibility that
                // arrived while this one was held, re-armed under S1.
                registration.publish_notice(if previous & SOLE != 0 && !reoffer {
                    previous & (SOLE | FORWARDED)
                } else {
                    0
                });
            }
            if reoffer {
                // Dropped unclaimed: cancelled, replaced or queue closed.
                registration.reoffer_to_peers();
            }
        }
    }
}

#[cfg(test)]
pub(in crate::runtime) mod test_support {
    use super::*;
    use crate::runtime::path::commands::{
        ReliablePathCommand, ReliablePathCommandReceivers, recv_reliable_path_command,
        reliable_path_command_pending_bytes,
    };

    /// Committed Originals: stream offset and payload, in commit order per writer.
    pub(in crate::runtime) type Commits = Arc<Mutex<Vec<(u64, bytes::Bytes)>>>;

    /// A writer task for race tests. It runs under the production suspension
    /// guard and treats each notice the way the real loops do, while a fixed
    /// pseudo-random sequence makes it lose its turn (S2) or suspend outside
    /// its ready epoch (P) before some claims and after some commits.
    pub(in crate::runtime) async fn run_racing_writer(
        mut receivers: ReliablePathCommandReceivers,
        instance: CarrierPathInstanceId,
        commits: Commits,
        mut seed: u64,
    ) {
        let suspension = receivers.writer_suspension();
        suspension
            .guard(Box::pin(async move {
                loop {
                    if receivers.writer_ready_boundary(instance).is_none() {
                        return;
                    }
                    let Some(command) = recv_reliable_path_command(&mut receivers).await else {
                        return;
                    };
                    seed = seed
                        .wrapping_mul(6_364_136_223_846_793_005)
                        .wrapping_add(1_442_695_040_888_963_407);
                    let choice = (seed >> 60) as u8;
                    let ReliablePathCommand::PreparedOriginal(notice) = command else {
                        // Unrelated work takes the turn.
                        receivers.withdraw_writer_ready();
                        receivers.release_pending_command_bytes(
                            reliable_path_command_pending_bytes(&command),
                        );
                        continue;
                    };
                    match choice % 4 {
                        0 => receivers.withdraw_writer_ready(),
                        1 => {
                            receivers.withdraw_writer_ready();
                            tokio::task::yield_now().await;
                        }
                        _ => {}
                    }
                    let Some(ready) = receivers.writer_ready_boundary(instance) else {
                        return;
                    };
                    match notice.try_claim(ready) {
                        PreparedOriginalClaim::Claimed { frame, .. } => {
                            let Frame::StreamData {
                                offset, payload, ..
                            } = frame
                            else {
                                panic!("an Original claim yields stream data");
                            };
                            commits.lock().expect("commit log").push((offset, payload));
                            notice.requeue();
                            if choice >= 8 {
                                // The claimed write waits on its socket.
                                tokio::task::yield_now().await;
                            }
                        }
                        PreparedOriginalClaim::RecoveryQueued => notice.requeue(),
                        PreparedOriginalClaim::Busy(wait)
                        | PreparedOriginalClaim::Blocked(wait) => {
                            receivers.defer_prepared_work(notice, wait);
                        }
                        PreparedOriginalClaim::Empty => {}
                        PreparedOriginalClaim::CarrierFailed(error) => {
                            panic!("test carrier failed: {error}")
                        }
                    }
                }
            }))
            .await;
    }
}

#[cfg(test)]
mod deadline_tests {
    use super::*;

    #[tokio::test]
    async fn recovery_deadline_crossed_during_handoff_still_wakes() {
        // The query returned a future assignment deadline; task descheduling
        // consumed that interval before its wait was constructed.
        let deadline = std::time::Instant::now();
        let wait =
            prepared_wait_with_recovery_deadline(Box::pin(std::future::pending()), Some(deadline));
        tokio::time::timeout(std::time::Duration::from_secs(1), wait)
            .await
            .expect("crossed immutable deadline must retry without unrelated input");
    }
}
