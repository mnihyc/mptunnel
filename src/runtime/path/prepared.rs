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
/// Sole-notice responsibility of a targeted single-writer wake.
///
/// A publisher may wake ONE registration for queued source instead of every
/// registration of its Product. It then marks that notice `SOLE`. While the
/// bit is set exactly one party answers for the queued source: the single
/// outstanding notice of this registration. The bit is only ever set together
/// with `OUTSTANDING`, so that notice exists: queued in its writer's lane,
/// waiting for lane capacity, deferred behind a busy Product, or held by the
/// writer for a claim. Responsibility leaves the notice only by
///   * discharge: an Original commit drained the queued source, under the
///     Product lock (`discharge_sole_notice`);
///   * forward: its claim found another registration selected and moved the
///     bit to that registration's notice, once (`notify_selected`);
///   * re-offer (`release_sole_notice`): every other end of the notice. The
///     writer cannot take it now (`writer_change_wait`), its claim was
///     refused, empty or failed (`try_claim`), or the notice was dropped
///     unclaimed (closed or draining queue, retired path, replaced
///     incarnation). Re-offer notifies every sibling registration through
///     `PreparedOriginalPeers`, which needs no Product lock, so a contended
///     Product owner cannot lose it.
///
/// The bit stays while the same notice is certain to attempt again: `Busy`
/// (the Product was not observed; the notice retries on its unlock) and a
/// commit that left source queued (the writer requeues the notice). Only the
/// Product owner removes a registration, and that membership publication
/// notifies all remaining registrations.
const SOLE: u8 = 8;
/// Qualifies `SOLE`: this notice already used the single forward, so a second
/// selection mismatch re-offers to every sibling. Bounds one publication to
/// 1 (nominee) + 1 (forward) + N-1 (re-offer) notices.
const FORWARDED: u8 = 16;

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
        let registration = Arc::new(Self {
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
        let registration = Arc::new(Self {
            source: PreparedOriginalSource::Response { product, instance },
            stream_id,
            instance: PreparedOriginalInstance::Response(instance),
            commands,
            lane,
            state: AtomicU8::new(0),
            notified: Arc::new(Notify::new()),
            dropped: Arc::new(Notify::new()),
            peers: peers.clone(),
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

    pub(in crate::runtime) fn notify(self: &Arc<Self>) {
        self.publish_notice(0);
    }

    /// Publisher only, under the Product lock: this registration alone is told
    /// about the queued source. Its notice answers for that source; see `SOLE`.
    pub(in crate::runtime) fn notify_sole(self: &Arc<Self>) {
        self.publish_notice(SOLE);
    }

    /// `mark` is 0, `SOLE` (fresh nomination) or `SOLE | FORWARDED`. The mark
    /// and the notice are one atomic update, so `SOLE` never exists without an
    /// outstanding notice to carry it.
    fn publish_notice(self: &Arc<Self>, mark: u8) {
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
                    (state & (SOLE | FORWARDED)) | OUTSTANDING | mark
                } else {
                    state | NOTIFIED_AGAIN | mark
                })
            })
            .expect("prepared notice state update always succeeds");
        if previous & OUTSTANDING != 0 {
            self.notified.notify_waiters();
            return;
        }
        self.commands.enqueue_prepared_work(PreparedOriginalWork {
            registration: Arc::downgrade(self),
            stream_id: self.stream_id,
            instance: self.instance,
            lane: self.lane,
        });
    }

    /// Claimant, after releasing the Product: the scheduler selected another
    /// registration for the source this notice was woken for. A sole
    /// responsibility moves with the notice once; a second mismatch tells
    /// every sibling. Without a registration for the selected output the bit
    /// stays here and `try_claim` re-offers it.
    pub(in crate::runtime) fn notify_selected(&self, selected: Option<&Arc<Self>>) {
        let Some(selected) = selected else {
            return;
        };
        let previous = if self.state.load(Ordering::Acquire) & SOLE != 0 {
            self.state.fetch_and(!(SOLE | FORWARDED), Ordering::AcqRel)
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
    /// legal here, ordered by the Product lock before any later nomination.
    pub(in crate::runtime) fn discharge_sole_notice(&self) {
        if self.state.load(Ordering::Acquire) & SOLE != 0 {
            self.state.fetch_and(!(SOLE | FORWARDED), Ordering::AcqRel);
        }
    }

    /// This notice can no longer answer alone for the queued source. Exactly
    /// one caller observes the bit and tells every sibling; no Product lock.
    fn release_sole_notice(&self) {
        if self.state.load(Ordering::Acquire) & SOLE != 0
            && self.state.fetch_and(!(SOLE | FORWARDED), Ordering::AcqRel) & SOLE != 0
        {
            self.reoffer_to_peers();
        }
    }

    fn reoffer_to_peers(&self) {
        #[cfg(test)]
        SOLE_REOFFERS.with(|count| count.set(count.get() + 1));
        for peer in self.peers.others(self) {
            peer.notify();
        }
    }

    #[cfg(test)]
    pub(in crate::runtime) fn sole_notice_pending(&self) -> bool {
        self.state.load(Ordering::Acquire) & SOLE != 0
    }
}

#[cfg(test)]
thread_local! {
    static SOLE_REOFFERS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

/// Sole-notice re-offers performed so far on the calling test thread.
#[cfg(test)]
pub(in crate::runtime) fn sole_reoffers_on_this_thread() -> usize {
    SOLE_REOFFERS.with(std::cell::Cell::get)
}

impl Drop for PreparedOriginalRegistration {
    fn drop(&mut self) {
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
        match &claim {
            // The Product was not observed; this same notice retries on unlock
            // and keeps answering for the queued source.
            PreparedOriginalClaim::Busy(_) => {}
            // A drained source was discharged by the commit under the Product
            // lock. Otherwise every writer requeues this same notice behind
            // its one-frame transaction, so it keeps answering for the rest.
            PreparedOriginalClaim::Claimed { .. } | PreparedOriginalClaim::RecoveryQueued => {}
            // Refused, empty or failed: the notice parks on a wait that need
            // not cover its siblings, or ends. They must learn of the source.
            PreparedOriginalClaim::Blocked(_)
            | PreparedOriginalClaim::Empty
            | PreparedOriginalClaim::CarrierFailed(_) => registration.release_sole_notice(),
        }
        claim
    }

    pub(in crate::runtime) fn requeue(self) {
        if let Some(registration) = self.registration.upgrade() {
            registration.commands.enqueue_prepared_work(self);
        }
    }

    /// An occupied writer has observed this notice without claiming source.
    /// Wait for its next physical boundary; retain no source or registration.
    /// Only this writer can move that boundary, so a sole notice first returns
    /// its source to every sibling: this is the one way to obtain the wait.
    pub(in crate::runtime::path) fn writer_change_wait(&self) -> Option<PreparedOriginalWait> {
        let registration = self.registration.upgrade()?;
        registration
            .state
            .fetch_and(!NOTIFIED_AGAIN, Ordering::AcqRel);
        registration.release_sole_notice();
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
            if previous & NOTIFIED_AGAIN != 0 {
                // The successor notice inherits a sole responsibility that
                // arrived while this one was held.
                registration.publish_notice(if previous & SOLE != 0 {
                    previous & (SOLE | FORWARDED)
                } else {
                    0
                });
            } else if previous & SOLE != 0 {
                // Dropped unclaimed with nothing to succeed it.
                registration.reoffer_to_peers();
            }
        }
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
