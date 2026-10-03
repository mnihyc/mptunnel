// Frozen receipt implementation from producer-layer/base; SHA256 28e119173f0cf8fe8da84ef90422953f2d76b0ee9f6d10de97077900e27d7050
//! Exact settlement for one server Product datagram writer command.
//!
//! Queue custody is not native admission. The cache owns the only receipt;
//! dropping it may cancel Queued work but never retracts a Started operation.

use std::sync::{
    Arc, OnceLock,
    atomic::{AtomicU8, Ordering},
};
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

struct State {
    resolution: AtomicU8,
    changed: Arc<Notify>,
    admitted_at: OnceLock<Instant>,
    refusal: OnceLock<ServerDatagramWriteRefusal>,
}

pub(in crate::runtime) struct ServerDatagramWriteGuard {
    state: Arc<State>,
}

pub(in crate::runtime) struct ServerDatagramWriteReceipt {
    state: Arc<State>,
}

impl ServerDatagramWriteGuard {
    pub(in crate::runtime) fn new(changed: Arc<Notify>) -> (Self, ServerDatagramWriteReceipt) {
        let state = Arc::new(State {
            resolution: AtomicU8::new(QUEUED),
            changed,
            admitted_at: OnceLock::new(),
            refusal: OnceLock::new(),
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
                self.state.changed.notify_one();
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
    pub(in crate::runtime) fn not_admitted(self) {
        self.not_admitted_because(ServerDatagramWriteRefusal::Unspecified);
    }

    pub(in crate::runtime) fn not_admitted_because(self, reason: ServerDatagramWriteRefusal) {
        // The writer is the sole producer of this cell. Receipt cancellation
        // changes only resolution; if it won, the cell is never interpreted.
        self.state
            .refusal
            .set(reason)
            .expect("one no-emission reason");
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
            self.state.changed.notify_one();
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
                    .refusal
                    .get()
                    .cloned()
                    .unwrap_or(Refusal::Unspecified),
            ),
            _ => None,
        }
    }

    pub(in crate::runtime) fn cancel_queued(&self) -> bool {
        if self
            .state
            .resolution
            .compare_exchange(QUEUED, CANCELLED, Ordering::AcqRel, Ordering::Acquire)
            .is_ok()
        {
            self.state.changed.notify_one();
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

pub(super) fn state_layout() -> (usize, usize) {
    (std::mem::size_of::<State>(), std::mem::align_of::<State>())
}
