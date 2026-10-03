//! Exact settlement for one server Product datagram writer command.
//!
//! Queue custody is not native admission. The cache owns the only receipt;
//! dropping it may cancel Queued work but never retracts a Started operation.

use std::sync::{
    Arc, OnceLock,
    atomic::{AtomicU8, Ordering},
};
#[cfg(test)]
use tokio::sync::Notify;
use tokio::time::Instant;

const QUEUED: u8 = 0;
const STARTED: u8 = 1;
const ADMITTED: u8 = 2;
const NOT_ADMITTED: u8 = 3;
const UNCERTAIN: u8 = 4;
const CANCELLED: u8 = 5;
const EXPIRED: u8 = 6;
const ABANDONED: u8 = 7;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(in crate::runtime) enum ServerDatagramWriteOutcome {
    Admitted,
    NotAdmitted,
    EmissionUncertain,
}

/// Definite no-emission reason, published before the terminal release store.
/// Native observations are exact connection capabilities, never Product queue
/// notifications, estimated rates or caller-created numerical generations.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(in crate::runtime) enum ServerDatagramWriteRefusal {
    Unspecified,
    CancelledQueued,
    Expired,
    Abandoned,
    NativeBlocked(quinn::DatagramCapacityCursor),
    NativeQueueTooSmall(quinn::DatagramCapacityCursor),
    NativePayloadTooLarge(Option<quinn::DatagramCapacityCursor>),
    NativeTerminal,
    EncodingFailed,
    OperationFailed,
}

/// Negative evidence from the same actual atomic native preflight as the
/// accompanying refusal. Construction stays at the observed writer boundary.
#[derive(Debug, Clone)]
pub(in crate::runtime) struct ServerDatagramNativeRefusal {
    capacity: quinn::DatagramCapacityCursor,
    geometry: crate::transport::quic::NativeDatagramEncodingGeometry,
    charge: Option<quinn::DatagramBatchCharge>,
}
impl ServerDatagramNativeRefusal {
    pub(in crate::runtime) fn capacity(&self) -> &quinn::DatagramCapacityCursor {
        &self.capacity
    }
    pub(in crate::runtime) fn geometry(
        &self,
    ) -> &crate::transport::quic::NativeDatagramEncodingGeometry {
        &self.geometry
    }
    pub(in crate::runtime) fn charge(&self) -> Option<quinn::DatagramBatchCharge> {
        self.charge
    }

    fn from_observed(
        reason: &ServerDatagramWriteRefusal,
        observation: crate::transport::quic::ObservedNativeDatagramAdmission,
    ) -> Result<Option<Self>, crate::runtime::error::RuntimeError> {
        use crate::transport::quic::NativeDatagramAdmission as Admission;
        use ServerDatagramWriteRefusal as Refusal;
        let expected = match (reason, observation.admission) {
            (Refusal::NativeBlocked(cursor), Admission::Blocked)
            | (Refusal::NativeQueueTooSmall(cursor), Admission::QueueTooSmall) => {
                Some((cursor, true))
            }
            (Refusal::NativePayloadTooLarge(Some(cursor)), Admission::TooLarge) => {
                Some((cursor, false))
            }
            (Refusal::NativePayloadTooLarge(None), Admission::TooLarge)
            | (Refusal::Expired, Admission::Expired)
                if observation.capacity.is_none()
                    && observation.geometry.is_none()
                    && observation.charge.is_none() =>
            {
                None
            }
            _ => {
                return Err(crate::runtime::error::RuntimeError::Protocol(
                    "native refusal observation disagrees with outcome",
                ));
            }
        };
        let Some((expected, needs_charge)) = expected else {
            return Ok(None);
        };
        let (Some(capacity), Some(geometry)) = (observation.capacity, observation.geometry) else {
            return Err(crate::runtime::error::RuntimeError::Protocol(
                "native refusal lost producer evidence",
            ));
        };
        if &capacity != expected
            || !capacity.same_connection(geometry.sizing_capacity())
            || observation.charge.is_some() != needs_charge
        {
            return Err(crate::runtime::error::RuntimeError::Protocol(
                "native refusal evidence has wrong source or charge",
            ));
        }
        Ok(Some(Self {
            capacity,
            geometry,
            charge: observation.charge,
        }))
    }
}

// One cold allocation on a definite writer refusal. Healthy/uncertain/Drop
// terminal tags keep no failure box; native evidence adds no inline State cell.
struct FailureDetail {
    reason: ServerDatagramWriteRefusal,
    native: Option<ServerDatagramNativeRefusal>,
}

enum ReceiptWake {
    #[cfg(test)]
    Notify(Arc<Notify>),
    Keyed(std::task::Waker),
}
impl ReceiptWake {
    fn notify(&self) {
        match self {
            #[cfg(test)]
            Self::Notify(changed) => changed.notify_one(),
            Self::Keyed(waker) => waker.wake_by_ref(),
        }
    }
}

struct State {
    resolution: AtomicU8,
    changed: ReceiptWake,
    admitted_at: OnceLock<Instant>,
    failure: OnceLock<Box<FailureDetail>>,
}

pub(in crate::runtime) struct ServerDatagramWriteGuard {
    state: Arc<State>,
}

pub(in crate::runtime) struct ServerDatagramWriteReceipt {
    state: Arc<State>,
}

impl ServerDatagramWriteGuard {
    #[cfg(test)]
    pub(in crate::runtime) fn new(changed: Arc<Notify>) -> (Self, ServerDatagramWriteReceipt) {
        Self::with_wake(ReceiptWake::Notify(changed))
    }

    /// Only an existing metadata-only ReadyKey can become a receipt wake.
    /// There is no arbitrary callback/Waker that may capture native custody.
    pub(in crate::runtime) fn new_keyed<K: Copy + Send + Sync + 'static>(
        member: &crate::runtime::ready_queue::ReadyMembership<K>,
    ) -> (Self, ServerDatagramWriteReceipt) {
        Self::with_wake(ReceiptWake::Keyed(std::task::Waker::from(
            member.handle().clone(),
        )))
    }

    fn with_wake(changed: ReceiptWake) -> (Self, ServerDatagramWriteReceipt) {
        let state = Arc::new(State {
            resolution: AtomicU8::new(QUEUED),
            changed,
            admitted_at: OnceLock::new(),
            failure: OnceLock::new(),
        });
        (
            Self {
                state: state.clone(),
            },
            ServerDatagramWriteReceipt { state },
        )
    }

    /// Linearizes writer custody against cache removal. Expiry before this
    /// boundary proves no emission. Starting alone does not prove admission.
    pub(in crate::runtime) fn try_start(&mut self, expires_at: Instant) -> bool {
        if expires_at <= Instant::now() {
            if self
                .state
                .resolution
                .compare_exchange(QUEUED, EXPIRED, Ordering::AcqRel, Ordering::Acquire)
                .is_ok()
            {
                self.state.changed.notify();
            }
            return false;
        }
        self.state
            .resolution
            .compare_exchange(QUEUED, STARTED, Ordering::AcqRel, Ordering::Acquire)
            .is_ok()
    }

    pub(in crate::runtime) fn admitted(self) {
        debug_assert_eq!(self.state.resolution.load(Ordering::Acquire), STARTED);
        self.state
            .admitted_at
            .set(Instant::now())
            .expect("one admission timestamp");
        self.publish(ADMITTED);
    }

    /// May follow Started only when the adapter affirmatively proves that no
    /// fragment/write was admitted. Never infer it from dropped TCP receipts.
    #[cfg(test)]
    pub(in crate::runtime) fn not_admitted(self) {
        self.not_admitted_because(ServerDatagramWriteRefusal::Unspecified);
    }

    pub(in crate::runtime) fn not_admitted_because(self, reason: ServerDatagramWriteRefusal) {
        self.publish_refusal(reason, None);
    }

    /// The actual QUIC writer passes its original observed result here. No
    /// native resampling or projected charge can stand in for this preflight.
    pub(in crate::runtime::path) fn not_admitted_observed(
        self,
        reason: ServerDatagramWriteRefusal,
        observation: crate::transport::quic::ObservedNativeDatagramAdmission,
    ) -> Result<(), crate::runtime::error::RuntimeError> {
        if observation.admission == crate::transport::quic::NativeDatagramAdmission::Admitted {
            // An internal mismatched handoff cannot refund actual native
            // ownership. Retain possible emission while returning the error.
            self.publish(UNCERTAIN);
            return Err(crate::runtime::error::RuntimeError::Protocol(
                "native admission passed to refusal settlement",
            ));
        }
        match ServerDatagramNativeRefusal::from_observed(&reason, observation) {
            Ok(native) => {
                self.publish_refusal(reason, native);
                Ok(())
            }
            Err(error) => {
                self.publish_refusal(ServerDatagramWriteRefusal::OperationFailed, None);
                Err(error)
            }
        }
    }

    fn publish_refusal(
        self,
        reason: ServerDatagramWriteRefusal,
        native: Option<ServerDatagramNativeRefusal>,
    ) {
        // Cancellation may already have won. Avoid even the cold allocation
        // then. A racing later cancellation still hides this writer detail.
        if !matches!(
            self.state.resolution.load(Ordering::Acquire),
            QUEUED | STARTED
        ) {
            return;
        }
        // One writer publishes detail before the terminal release store/wake.
        assert!(
            self.state
                .failure
                .set(Box::new(FailureDetail { reason, native }))
                .is_ok(),
            "one no-emission reason"
        );
        self.publish(NOT_ADMITTED);
    }

    fn publish(&self, outcome: u8) {
        let current = self.state.resolution.load(Ordering::Acquire);
        if matches!(current, QUEUED | STARTED)
            && self
                .state
                .resolution
                .compare_exchange(current, outcome, Ordering::AcqRel, Ordering::Acquire)
                .is_ok()
        {
            self.state.changed.notify();
        }
    }
}

impl Drop for ServerDatagramWriteGuard {
    fn drop(&mut self) {
        match self.state.resolution.load(Ordering::Acquire) {
            QUEUED => self.publish(ABANDONED),
            STARTED => self.publish(UNCERTAIN),
            _ => {}
        }
    }
}

impl ServerDatagramWriteReceipt {
    pub(in crate::runtime) fn admitted_at(&self) -> Option<Instant> {
        (self.state.resolution.load(Ordering::Acquire) == ADMITTED)
            .then(|| self.state.admitted_at.get().copied())
            .flatten()
    }

    pub(in crate::runtime) fn refusal(&self) -> Option<ServerDatagramWriteRefusal> {
        use ServerDatagramWriteRefusal as Refusal;
        match self.state.resolution.load(Ordering::Acquire) {
            CANCELLED => Some(Refusal::CancelledQueued),
            EXPIRED => Some(Refusal::Expired),
            ABANDONED => Some(Refusal::Abandoned),
            NOT_ADMITTED => Some(
                self.state
                    .failure
                    .get()
                    .map(|failure| failure.reason.clone())
                    .unwrap_or(Refusal::Unspecified),
            ),
            _ => None,
        }
    }

    pub(in crate::runtime) fn native_refusal(&self) -> Option<ServerDatagramNativeRefusal> {
        // A cancellation/expiry/uncertain winner never exposes late detail.
        if self.state.resolution.load(Ordering::Acquire) != NOT_ADMITTED {
            return None;
        }
        self.state
            .failure
            .get()
            .and_then(|failure| failure.native.clone())
    }

    #[cfg(test)]
    pub(in crate::runtime) fn cancel_queued(&self) -> bool {
        if self
            .state
            .resolution
            .compare_exchange(QUEUED, CANCELLED, Ordering::AcqRel, Ordering::Acquire)
            .is_ok()
        {
            self.state.changed.notify();
            true
        } else {
            false
        }
    }

    pub(in crate::runtime) fn outcome(&self) -> Option<ServerDatagramWriteOutcome> {
        match self.state.resolution.load(Ordering::Acquire) {
            ADMITTED => Some(ServerDatagramWriteOutcome::Admitted),
            NOT_ADMITTED | CANCELLED | EXPIRED | ABANDONED => {
                Some(ServerDatagramWriteOutcome::NotAdmitted)
            }
            UNCERTAIN => Some(ServerDatagramWriteOutcome::EmissionUncertain),
            QUEUED | STARTED => None,
            _ => unreachable!("server datagram write settlement state"),
        }
    }
}

impl Drop for ServerDatagramWriteReceipt {
    fn drop(&mut self) {
        let _ = self.state.resolution.compare_exchange(
            QUEUED,
            CANCELLED,
            Ordering::AcqRel,
            Ordering::Acquire,
        );
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::Duration;

    #[test]
    fn queued_owner_cancel_prevents_start_and_started_drop_is_uncertain() {
        let (mut writer, receipt) = ServerDatagramWriteGuard::new(Arc::new(Notify::new()));
        drop(receipt);
        assert!(!writer.try_start(Instant::now() + Duration::from_secs(1)));
        let (mut writer, receipt) = ServerDatagramWriteGuard::new(Arc::new(Notify::new()));
        assert!(writer.try_start(Instant::now() + Duration::from_secs(1)));
        drop(writer);
        assert_eq!(
            receipt.outcome(),
            Some(ServerDatagramWriteOutcome::EmissionUncertain)
        );
    }

    #[test]
    fn dropping_unstarted_writer_is_definite_refusal_and_expiry_never_starts() {
        let (writer, receipt) = ServerDatagramWriteGuard::new(Arc::new(Notify::new()));
        drop(writer);
        assert_eq!(
            receipt.outcome(),
            Some(ServerDatagramWriteOutcome::NotAdmitted)
        );
        let (mut writer, receipt) = ServerDatagramWriteGuard::new(Arc::new(Notify::new()));
        assert!(!writer.try_start(Instant::now()));
        assert_eq!(
            receipt.outcome(),
            Some(ServerDatagramWriteOutcome::NotAdmitted)
        );
    }

    #[test]
    fn late_settlement_after_owner_removal_cannot_restore_custody() {
        let (mut writer, receipt) = ServerDatagramWriteGuard::new(Arc::new(Notify::new()));
        assert!(writer.try_start(Instant::now() + Duration::from_secs(1)));
        drop(receipt);
        writer.admitted();
        let (mut writer, receipt) = ServerDatagramWriteGuard::new(Arc::new(Notify::new()));
        assert!(writer.try_start(Instant::now() + Duration::from_secs(1)));
        writer.not_admitted();
        assert_eq!(
            receipt.outcome(),
            Some(ServerDatagramWriteOutcome::NotAdmitted)
        );
    }
}

#[cfg(test)]
mod observation_tests {
    use super::*;
    use std::time::Duration;

    #[tokio::test(start_paused = true)]
    async fn server_datagram_receipt_publishes_original_admission_time_and_exact_cancellation_reason()
     {
        let (mut guard, receipt) = ServerDatagramWriteGuard::new(Arc::new(Notify::new()));
        let deadline = Instant::now() + Duration::from_secs(10);
        assert!(guard.try_start(deadline));
        let accepted_at = Instant::now();
        guard.admitted();
        tokio::time::advance(Duration::from_secs(1)).await;
        assert_eq!(receipt.admitted_at(), Some(accepted_at));
        assert_eq!(receipt.refusal(), None);

        let (guard, receipt) = ServerDatagramWriteGuard::new(Arc::new(Notify::new()));
        assert!(receipt.cancel_queued());
        guard.not_admitted_because(ServerDatagramWriteRefusal::OperationFailed);
        assert_eq!(
            receipt.refusal(),
            Some(ServerDatagramWriteRefusal::CancelledQueued),
            "late writer detail cannot overwrite the winning queued cancellation"
        );
        let (mut guard, receipt) = ServerDatagramWriteGuard::new(Arc::new(Notify::new()));
        assert!(!guard.try_start(Instant::now()));
        assert_eq!(receipt.refusal(), Some(ServerDatagramWriteRefusal::Expired));
        drop(guard);
        assert_eq!(receipt.refusal(), Some(ServerDatagramWriteRefusal::Expired));
        let (mut guard, receipt) = ServerDatagramWriteGuard::new(Arc::new(Notify::new()));
        assert!(guard.try_start(deadline));
        drop(guard);
        assert_eq!(
            receipt.outcome(),
            Some(ServerDatagramWriteOutcome::EmissionUncertain)
        );
        assert_eq!(
            receipt.refusal(),
            None,
            "Started drop has no no-emission authority"
        );
    }
}

#[cfg(test)]
#[allow(dead_code)]
#[path = "tests_datagram_write_baseline.rs"]
mod receipt_baseline;

#[cfg(test)]
mod producer_tests {
    use super::*;
    use crate::runtime::ready_queue::ReadyQueue;
    use std::time::Duration;

    #[test]
    fn keyed_receipt_publishes_outcome_before_exact_ready_and_retains_no_owner() {
        let queue = Arc::new(ReadyQueue::default());
        let member = queue.insert(7u64);
        assert!(member.matches(&queue.pop().unwrap()));
        let (mut guard, receipt) = ServerDatagramWriteGuard::new_keyed(&member);
        assert!(guard.try_start(Instant::now() + Duration::from_secs(1)));
        let admitted_at = Instant::now();
        guard.admitted();
        assert!(member.matches(&queue.pop().expect("receipt scheduled exact membership")));
        assert_eq!(
            receipt.outcome(),
            Some(ServerDatagramWriteOutcome::Admitted)
        );
        assert!(receipt.admitted_at().unwrap() >= admitted_at);
        assert!(receipt.native_refusal().is_none());
        assert!(receipt.state.failure.get().is_none());
        assert!(queue.pop().is_none());
        let weak = Arc::downgrade(&queue);
        drop(queue);
        assert!(
            weak.upgrade().is_none(),
            "receipt Waker has only weak owner metadata"
        );
    }

    #[test]
    fn keyed_receipt_late_wake_cannot_republish_removed_or_replaced_response() {
        let queue = Arc::new(ReadyQueue::default());
        let old = queue.insert(7u64);
        queue.pop().unwrap();
        let (guard, receipt) = ServerDatagramWriteGuard::new_keyed(&old);
        drop(old);
        let replacement = queue.insert(7u64);
        let new_ready = queue.pop().unwrap();
        assert!(replacement.matches(&new_ready));
        drop(guard);
        assert_eq!(
            receipt.refusal(),
            Some(ServerDatagramWriteRefusal::Abandoned)
        );
        assert!(
            queue.pop().is_none(),
            "old exact membership cannot schedule a numeric replacement"
        );
        assert!(
            receipt.state.failure.get().is_none(),
            "Drop tags do not allocate failure detail"
        );
        let (mut guard, receipt) = ServerDatagramWriteGuard::new_keyed(&replacement);
        assert!(guard.try_start(Instant::now() + Duration::from_secs(1)));
        drop(guard);
        assert!(replacement.matches(&queue.pop().unwrap()));
        assert_eq!(
            receipt.outcome(),
            Some(ServerDatagramWriteOutcome::EmissionUncertain)
        );
        assert!(receipt.state.failure.get().is_none());
    }

    #[test]
    fn keyed_receipt_cancel_and_expiry_need_no_failure_allocation() {
        let queue = Arc::new(ReadyQueue::default());
        let member = queue.insert(1u64);
        queue.pop().unwrap();
        let (guard, receipt) = ServerDatagramWriteGuard::new_keyed(&member);
        assert!(receipt.cancel_queued());
        guard.not_admitted_because(ServerDatagramWriteRefusal::OperationFailed);
        assert!(member.matches(&queue.pop().unwrap()));
        assert!(queue.pop().is_none());
        assert_eq!(
            receipt.refusal(),
            Some(ServerDatagramWriteRefusal::CancelledQueued)
        );
        assert!(
            receipt.state.failure.get().is_none(),
            "known cancellation skips cold allocation"
        );
        let (mut guard, receipt) = ServerDatagramWriteGuard::new_keyed(&member);
        assert!(!guard.try_start(Instant::now()));
        assert!(member.matches(&queue.pop().unwrap()));
        assert_eq!(receipt.refusal(), Some(ServerDatagramWriteRefusal::Expired));
        assert!(receipt.state.failure.get().is_none());
    }

    #[test]
    fn mismatched_positive_native_observation_never_refunds_emission() {
        let (mut guard, receipt) = ServerDatagramWriteGuard::new(Arc::new(Notify::new()));
        assert!(guard.try_start(Instant::now() + Duration::from_secs(1)));
        assert!(matches!(
            guard.not_admitted_observed(
                ServerDatagramWriteRefusal::OperationFailed,
                crate::transport::quic::ObservedNativeDatagramAdmission {
                    admission: crate::transport::quic::NativeDatagramAdmission::Admitted,
                    capacity: None,
                    geometry: None,
                    charge: None,
                }
            ),
            Err(crate::runtime::error::RuntimeError::Protocol(_))
        ));
        assert_eq!(
            receipt.outcome(),
            Some(ServerDatagramWriteOutcome::EmissionUncertain)
        );
        assert!(receipt.refusal().is_none());
        assert!(receipt.native_refusal().is_none());
        assert!(receipt.state.failure.get().is_none());
    }

    #[test]
    fn receipt_layout_reports_actual_old_and_cold_evidence_cells() {
        // Layout-only rejected alternative: independently inline the unchanged
        // reason and rich evidence on every receipt. It has no runtime role.
        #[allow(dead_code)]
        struct InlineEvidenceState {
            resolution: AtomicU8,
            changed: ReceiptWake,
            admitted_at: OnceLock<Instant>,
            refusal: OnceLock<ServerDatagramWriteRefusal>,
            native: OnceLock<ServerDatagramNativeRefusal>,
        }
        eprintln!(
            "receipt_layout legacy_state={:?} candidate_state=({}, {}) inline_evidence_state=({}, {}) cold_failure=({}, {}) refusal={} native_evidence={} wake={}",
            receipt_baseline::state_layout(),
            std::mem::size_of::<State>(),
            std::mem::align_of::<State>(),
            std::mem::size_of::<InlineEvidenceState>(),
            std::mem::align_of::<InlineEvidenceState>(),
            std::mem::size_of::<FailureDetail>(),
            std::mem::align_of::<FailureDetail>(),
            std::mem::size_of::<ServerDatagramWriteRefusal>(),
            std::mem::size_of::<ServerDatagramNativeRefusal>(),
            std::mem::size_of::<ReceiptWake>()
        );
    }

    #[test]
    #[ignore = "receipt-only cost control; run in root-serialized release validation"]
    fn receipt_common_and_plain_refusal_cost() {
        // Six raw samples rotate all three implementations equally through
        // first/second/third position. These are sampling coordinates, not a
        // runtime threshold or an acceptance assertion.
        for count in [1usize, 256, 4096] {
            for kind in ["healthy", "started_drop", "queued_drop", "plain_refusal"] {
                for round in 0..6 {
                    for position in 0..3 {
                        let variant = (round + position) % 3;
                        let notify = Arc::new(Notify::new());
                        let ready = Arc::new(ReadyQueue::default());
                        // 16,384 complete lifecycles amortize timer overhead
                        // even at retained=1; peak custody stays exactly count.
                        let cycles = 16_384 / count;
                        let start = std::time::Instant::now();
                        for _ in 0..cycles {
                            if variant == 0 {
                                let mut rows = Vec::with_capacity(count);
                                for _ in 0..count {
                                    rows.push(receipt_baseline::ServerDatagramWriteGuard::new(
                                        notify.clone(),
                                    ));
                                }
                                for (mut guard, receipt) in rows {
                                    match kind {
                                    "healthy" => { assert!(guard.try_start(Instant::now() + Duration::from_secs(60))); guard.admitted(); }
                                    "started_drop" => { assert!(guard.try_start(Instant::now() + Duration::from_secs(60))); drop(guard); }
                                    "plain_refusal" => guard.not_admitted_because(receipt_baseline::ServerDatagramWriteRefusal::OperationFailed),
                                    _ => drop(guard),
                                }
                                    std::hint::black_box(receipt.outcome());
                                    std::hint::black_box(receipt.refusal());
                                }
                            } else {
                                let mut rows = Vec::with_capacity(count);
                                let mut memberships =
                                    Vec::with_capacity(if variant == 2 { count } else { 0 });
                                for id in 0..count {
                                    if variant == 2 {
                                        let member = ready.insert(id);
                                        ready.pop().unwrap();
                                        rows.push(ServerDatagramWriteGuard::new_keyed(&member));
                                        memberships.push(member);
                                    } else {
                                        rows.push(ServerDatagramWriteGuard::new(notify.clone()));
                                    }
                                }
                                for (mut guard, receipt) in rows {
                                    match kind {
                                        "healthy" => {
                                            assert!(guard.try_start(
                                                Instant::now() + Duration::from_secs(60)
                                            ));
                                            guard.admitted();
                                        }
                                        "started_drop" => {
                                            assert!(guard.try_start(
                                                Instant::now() + Duration::from_secs(60)
                                            ));
                                            drop(guard);
                                        }
                                        "plain_refusal" => guard.not_admitted_because(
                                            ServerDatagramWriteRefusal::OperationFailed,
                                        ),
                                        _ => drop(guard),
                                    }
                                    std::hint::black_box(receipt.outcome());
                                    std::hint::black_box(receipt.refusal());
                                }
                                if variant == 2 {
                                    for member in &memberships {
                                        assert!(member.matches(&ready.pop().unwrap()));
                                    }
                                    ready.cancel_many(memberships.iter());
                                }
                            }
                        }
                        eprintln!(
                            "receipt_cost kind={kind} retained={count} cycles={cycles} receipts={} round={round} position={position} variant={} ns={}",
                            cycles * count,
                            ["legacy_notify", "cold_notify", "cold_keyed_with_membership"][variant],
                            start.elapsed().as_nanos()
                        );
                    }
                }
            }
        }
    }
}

/// Receipt-only pressure cost, opt-in from the actual native writer fixture.
/// Replays one immutable real refusal through the receipt boundary; this does
/// not execute or benchmark repeated native admission attempts.
#[cfg(test)]
pub(in crate::runtime::path) fn native_receipt_cost_for_test(
    evidence: &ServerDatagramNativeRefusal,
) {
    for count in [1usize, 256, 4096] {
        for round in 0..6 {
            for position in 0..2 {
                let candidate = (round + position) % 2 == 1;
                let notify = Arc::new(Notify::new());
                let cycles = 16_384 / count;
                let start = std::time::Instant::now();
                for _ in 0..cycles {
                    if !candidate {
                        let mut rows = Vec::with_capacity(count);
                        for _ in 0..count {
                            rows.push(receipt_baseline::ServerDatagramWriteGuard::new(
                                notify.clone(),
                            ));
                        }
                        for (guard, receipt) in rows {
                            guard.not_admitted_because(
                                receipt_baseline::ServerDatagramWriteRefusal::NativeBlocked(
                                    evidence.capacity().clone(),
                                ),
                            );
                            std::hint::black_box(receipt.outcome());
                            std::hint::black_box(receipt.refusal());
                        }
                    } else {
                        let mut rows = Vec::with_capacity(count);
                        for _ in 0..count {
                            rows.push(ServerDatagramWriteGuard::new(notify.clone()));
                        }
                        for (guard, receipt) in rows {
                            guard.not_admitted_observed(ServerDatagramWriteRefusal::NativeBlocked(evidence.capacity().clone()),
                            crate::transport::quic::ObservedNativeDatagramAdmission {
                                admission: crate::transport::quic::NativeDatagramAdmission::Blocked,
                                capacity: Some(evidence.capacity().clone()), geometry: Some(evidence.geometry().clone()), charge: evidence.charge(),
                            }).unwrap();
                            std::hint::black_box(receipt.outcome());
                            std::hint::black_box(receipt.refusal());
                            std::hint::black_box(receipt.native_refusal());
                        }
                    }
                }
                eprintln!(
                    "receipt_native_cost retained={count} cycles={cycles} receipts={} round={round} position={position} variant={} ns={}",
                    cycles * count,
                    if candidate {
                        "cold_rich"
                    } else {
                        "legacy_cursor"
                    },
                    start.elapsed().as_nanos()
                );
            }
        }
    }
}
