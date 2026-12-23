//! Exact first-packetization opportunity on one established native FIFO.
//!
//! Native progress is captured outside Product ownership. Its immutable view
//! can then gate a new Original transaction without reading Native or retaining
//! Product ranges. Already claimed work keeps its ownership through the existing
//! bounded writer operation; this component never cancels an accepted write.

use super::custody::{CarrierCustody, NativeFifoCustody};
use crate::protocol::Frame;
use quinn::{
    SendStreamCustody, SendStreamObservationError, SendStreamObserver, SendStreamProgress,
};
use std::future::Future;
use std::sync::{Arc, Mutex};
use std::time::Instant;

#[derive(Debug, Clone, PartialEq, Eq)]
pub(in crate::runtime) enum NativeCommitmentError {
    Native(SendStreamObservationError),
    InvalidNativeProgress,
}

impl std::fmt::Display for NativeCommitmentError {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Native(error) => write!(formatter, "native stream progress: {error}"),
            Self::InvalidNativeProgress => {
                formatter.write_str("native progress exceeds its accepted end")
            }
        }
    }
}

impl std::error::Error for NativeCommitmentError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::Native(error) => Some(error),
            Self::InvalidNativeProgress => None,
        }
    }
}

impl From<SendStreamObservationError> for NativeCommitmentError {
    fn from(error: SendStreamObservationError) -> Self {
        Self::Native(error)
    }
}

/// One established observer for an exclusive native writer.
///
/// Clones share observation, not permission for concurrent writes. A captured
/// empty FIFO is usable only while the caller preserves that writer's current
/// Ready ownership. Opposite directions and independent FIFOs stay separate.
/// The writer also keeps the FIFO's payload custody here, so recovery can ask
/// the exact stream what its peer acknowledged.
#[derive(Debug, Clone)]
pub(in crate::runtime) struct NativeOperationCommitment {
    observer: Arc<NativeObserver>,
    custody: Arc<Mutex<NativeFifoCustody>>,
}

#[derive(Debug)]
enum NativeObserver {
    Quic(SendStreamObserver),
    #[cfg(test)]
    Controlled(Arc<tests::ControlledObserver>),
}

impl NativeObserver {
    fn snapshot(&self) -> Result<SendStreamProgress, SendStreamObservationError> {
        match self {
            Self::Quic(observer) => observer.snapshot(),
            #[cfg(test)]
            Self::Controlled(observer) => observer.snapshot(),
        }
    }

    fn snapshot_and_custody(
        &self,
    ) -> Result<(SendStreamProgress, Option<SendStreamCustody>), SendStreamObservationError> {
        match self {
            Self::Quic(observer) => {
                let (progress, custody) = observer.snapshot_and_custody()?;
                Ok((progress, Some(custody)))
            }
            #[cfg(test)]
            Self::Controlled(observer) => {
                let progress = observer.snapshot()?;
                Ok((progress, observer.custody().ok()))
            }
        }
    }

    fn custody_revision_handle(&self) -> Arc<std::sync::atomic::AtomicU64> {
        match self {
            Self::Quic(observer) => observer.custody_revision_handle(),
            #[cfg(test)]
            Self::Controlled(observer) => observer.custody_revision_handle(),
        }
    }

    async fn wait_until_terminated(&self) -> SendStreamObservationError {
        match self {
            Self::Quic(observer) => observer.wait_until_terminated().await,
            #[cfg(test)]
            Self::Controlled(observer) => observer.wait_until_terminated().await,
        }
    }

    async fn wait_until_packetized(
        &self,
        end: u64,
    ) -> Result<SendStreamProgress, SendStreamObservationError> {
        match self {
            Self::Quic(observer) => observer.wait_until_packetized(end).await,
            #[cfg(test)]
            Self::Controlled(observer) => observer.wait_until_packetized(end).await,
        }
    }
}

/// One coherent native snapshot; evaluating it performs no further Native read.
#[derive(Debug, Clone)]
pub(in crate::runtime) struct NativeCommitmentView {
    observer: Arc<NativeObserver>,
    progress: SendStreamProgress,
}

/// Wait for the accepted end from one captured FIFO snapshot, not for an ACK.
#[derive(Debug, Clone)]
pub(in crate::runtime) struct NativeCommitmentBarrier {
    observer: Arc<NativeObserver>,
    native_end: u64,
}

fn checked_progress(
    result: Result<SendStreamProgress, SendStreamObservationError>,
) -> Result<SendStreamProgress, NativeCommitmentError> {
    match result {
        Ok(progress) if progress.first_unpacketized <= progress.accepted_end => Ok(progress),
        Ok(_) => Err(NativeCommitmentError::InvalidNativeProgress),
        Err(error) => Err(error.into()),
    }
}

impl NativeOperationCommitment {
    pub(in crate::runtime) fn new(
        observer: SendStreamObserver,
    ) -> Result<Self, NativeCommitmentError> {
        Self::from_observer(NativeObserver::Quic(observer))
    }

    fn from_observer(observer: NativeObserver) -> Result<Self, NativeCommitmentError> {
        checked_progress(observer.snapshot())?;
        Ok(Self {
            observer: Arc::new(observer),
            custody: Arc::default(),
        })
    }

    /// Payload position after every StreamData byte this FIFO's writer has
    /// staged or written. Only a claim inside the writer's imminent
    /// transaction ends exactly at this position plus its own payload.
    pub(in crate::runtime) fn fifo_position(&self) -> u64 {
        self.custody
            .lock()
            .expect("native FIFO custody")
            .fifo_position()
    }

    /// The writer added `frame` to its imminent transaction. Native progress
    /// is applied first, so a FIFO that drained since the last observation
    /// starts a new busy period.
    pub(in crate::runtime) fn stage(&self, frame: &Frame) {
        if !matches!(frame, Frame::StreamData { .. }) {
            return;
        }
        let native = self.observer.snapshot_and_custody();
        let now = Instant::now();
        let mut custody = self.custody.lock().expect("native FIFO custody");
        match native {
            Ok((progress, Some(native))) => {
                custody.observe_at_cursor(native, progress.first_unpacketized)
            }
            _ => {
                custody.clear_observed();
                return;
            }
        };
        custody.stage(frame, now);
    }

    /// The writer wrote `frames` as one transaction.
    pub(in crate::runtime) fn record_written(&self, frames: &[Frame]) {
        if !frames
            .iter()
            .any(|frame| matches!(frame, Frame::StreamData { .. }))
        {
            return;
        }
        // An unobservable stream has no custody to keep; recovery then keeps
        // its time-threshold epochs.
        let Ok(progress) = self.observer.snapshot() else {
            self.custody
                .lock()
                .expect("native FIFO custody")
                .clear_observed();
            return;
        };
        self.custody
            .lock()
            .expect("native FIFO custody")
            .record_written(frames, progress.accepted_end, Instant::now());
    }

    /// What the peer acknowledged of this FIFO, as carrier custody.
    pub(in crate::runtime) fn carrier_custody(&self) -> Option<CarrierCustody> {
        let Ok((progress, Some(native))) = self.observer.snapshot_and_custody() else {
            self.custody
                .lock()
                .expect("native FIFO custody")
                .clear_observed();
            return None;
        };
        Some(
            self.custody
                .lock()
                .expect("native FIFO custody")
                .observe_at_cursor(native, progress.first_unpacketized),
        )
    }

    /// Cached carrier custody refreshed during pre-fence `capture()`, `stage()`,
    /// or `carrier_custody()`. Acquires only the leaf custody mutex and never
    /// locks Quinn's `conn.state`, preserving lock hierarchy under
    /// `ControllerActivationFence`.
    pub(in crate::runtime) fn cached_carrier_custody(&self) -> Option<CarrierCustody> {
        self.custody
            .lock()
            .expect("native FIFO custody")
            .cached_custody()
    }

    /// Lock-free monotonic revision bumped on native send-stream loss
    /// detection, stream finish/stop/reset, or connection termination.
    pub(in crate::runtime) fn custody_revision_handle(&self) -> Arc<std::sync::atomic::AtomicU64> {
        self.observer.custody_revision_handle()
    }

    /// Capture outside Product ownership and before the final writer Ready check.
    /// Reads both packetization progress and peer-ack custody in one lock
    /// acquisition and refreshes the cached FIFO custody for subsequent
    /// in-fence scheduling reads.
    pub(in crate::runtime) fn capture(
        &self,
    ) -> Result<NativeCommitmentView, NativeCommitmentError> {
        let (progress, native_custody) = match self.observer.snapshot_and_custody() {
            Ok(captured) => captured,
            Err(error) => {
                self.custody
                    .lock()
                    .expect("native FIFO custody")
                    .clear_observed();
                return Err(error.into());
            }
        };
        let progress = match checked_progress(Ok(progress)) {
            Ok(progress) => progress,
            Err(error) => {
                self.custody
                    .lock()
                    .expect("native FIFO custody")
                    .clear_observed();
                return Err(error);
            }
        };
        if let Some(native) = native_custody {
            self.custody
                .lock()
                .expect("native FIFO custody")
                .observe_at_cursor(native, progress.first_unpacketized);
        }
        Ok(NativeCommitmentView {
            observer: self.observer.clone(),
            progress,
        })
    }
}

impl NativeCommitmentView {
    pub(super) fn request_idle_rtt(&self) {
        match self.observer.as_ref() {
            NativeObserver::Quic(observer) => {
                observer.request_idle_rtt();
            }
            #[cfg(test)]
            NativeObserver::Controlled(_) => {}
        }
    }

    /// Retain a terminal wake even when no packetization target is outstanding.
    /// Creating it performs no Native read; polling belongs outside Product.
    pub(in crate::runtime) fn wait_until_terminated(
        &self,
    ) -> impl Future<Output = NativeCommitmentError> + Send + 'static {
        let observer = self.observer.clone();
        async move { observer.wait_until_terminated().await.into() }
    }

    /// A busy snapshot stays conservative if packetization advances meanwhile.
    /// Its wait then completes immediately. An empty snapshot grants no reusable
    /// permission across another writer operation; Ready must still be current.
    pub(in crate::runtime) fn barrier(&self) -> Option<NativeCommitmentBarrier> {
        (self.progress.first_unpacketized < self.progress.accepted_end).then(|| {
            NativeCommitmentBarrier {
                observer: self.observer.clone(),
                native_end: self.progress.accepted_end,
            }
        })
    }
}

impl NativeCommitmentBarrier {
    #[cfg(test)]
    pub(in crate::runtime) fn native_end(&self) -> u64 {
        self.native_end
    }

    pub(in crate::runtime) async fn wait_until_packetized(
        self,
    ) -> Result<SendStreamProgress, NativeCommitmentError> {
        checked_progress(self.observer.wait_until_packetized(self.native_end).await)
    }
}

#[cfg(test)]
#[path = "tests_native_commitment.rs"]
pub(in crate::runtime) mod tests;
