#[cfg(feature = "lab-diagnostics")]
use crate::lab_diagnostics::lab_diagnostic;
use crate::mux::MuxLimits;
use crate::protocol::{Frame, PathId};
use crate::runtime::error::RuntimeError;
use crate::runtime::path::commands::ReliablePathCommandSender;
use crate::scheduler::TrafficClass;
use bytes::Bytes;
use std::collections::{HashMap, VecDeque};
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant};

static NEXT_PATH_PROOF_ID: AtomicU64 = AtomicU64::new(1);
const PATH_PROOF_TOKEN_BYTES: usize = 8;

pub(in crate::runtime) type PeerConfirmation =
    std::pin::Pin<Box<dyn Future<Output = ()> + Send + Sync>>;

/// An advisory observation window on one authenticated TCP FIFO.
/// Cloning the value retains no queue slot, payload or physical owner.
#[derive(Debug, Clone, Copy)]
pub(in crate::runtime) struct PeerProbeWindow {
    pub(in crate::runtime) instance: crate::model::path::CarrierPathInstanceId,
    pub(in crate::runtime) since: tokio::time::Instant,
    pub(in crate::runtime) until: tokio::time::Instant,
}

impl PeerProbeWindow {
    /// A paid datagram timed out on this FIFO. A real, later exchange
    /// releases the advisory order. If its correlation is lost, the hint
    /// cannot survive the original demand or the next heartbeat horizon.
    pub(in crate::runtime) fn for_missed_feedback(
        self,
        deadline: tokio::time::Instant,
        horizon: Duration,
    ) -> Self {
        Self {
            until: self
                .since
                .checked_add(horizon)
                .map_or(deadline, |t| t.min(deadline)),
            ..self
        }
    }

    pub(in crate::runtime) fn unanswered(
        self,
        sample: Option<super::peer_round_trip::PeerRoundTripObservation>,
        now: tokio::time::Instant,
    ) -> bool {
        now < self.until && !self.confirmed(sample, now)
    }

    pub(in crate::runtime) fn confirmed(
        self,
        sample: Option<super::peer_round_trip::PeerRoundTripObservation>,
        now: tokio::time::Instant,
    ) -> bool {
        sample.is_some_and(|s| {
            s.observed_at <= now.into_std()
                && s.observed_at
                    .checked_sub(s.elapsed)
                    .is_some_and(|t| t >= self.since.into_std())
        })
    }
}

#[derive(Debug, Clone, Copy)]
pub(in crate::runtime) struct PathProofObservation {
    pub(in crate::runtime) proof_id: u64,
    pub(in crate::runtime) elapsed: Duration,
    pub(in crate::runtime) sent_at: Instant,
}

pub(in crate::runtime) struct PathProofTracker {
    pending: HashMap<(PathId, u64), PendingPathProof>,
    order: VecDeque<(PathId, u64)>,
    limit: usize,
}

struct PendingPathProof {
    bytes: u32,
    sent_at: Instant,
}

impl PathProofTracker {
    pub(in crate::runtime) fn from_limits(mux_limits: MuxLimits) -> Self {
        Self {
            pending: HashMap::new(),
            order: VecDeque::new(),
            // Proof replies are control acknowledgements. Reusing the
            // configured ACK-range envelope gives this correlation state the
            // same finite sparse-control budget without adding byte-path work.
            limit: mux_limits.max_ack_ranges.max(1),
        }
    }

    pub(in crate::runtime) fn record_sent_frame(&mut self, frame: &Frame) {
        let Frame::PathProofData {
            path_id,
            proof_id,
            payload,
        } = frame
        else {
            return;
        };
        let bytes = u32::try_from(payload.len()).unwrap_or(u32::MAX);
        let key = (*path_id, *proof_id);
        while self.pending.len() >= self.limit {
            let Some(oldest) = self.order.pop_front() else {
                self.pending.clear();
                break;
            };
            self.pending.remove(&oldest);
        }
        let replaced = self.pending.insert(
            key,
            PendingPathProof {
                bytes,
                sent_at: Instant::now(),
            },
        );
        if replaced.is_none() {
            self.order.push_back(key);
        }
        #[cfg(feature = "lab-diagnostics")]
        lab_diagnostic(
            "path_proof_tracker",
            format_args!(
                "phase=sent path_id={} proof_id={} payload_bytes={} pending={}",
                path_id.0,
                proof_id,
                bytes,
                self.pending.len(),
            ),
        );
    }

    pub(in crate::runtime) fn acknowledge(
        &mut self,
        path_id: PathId,
        proof_id: u64,
        payload_bytes: u32,
    ) -> Option<PathProofObservation> {
        let key = (path_id, proof_id);
        let Some(pending) = self.pending.remove(&key) else {
            #[cfg(feature = "lab-diagnostics")]
            lab_diagnostic(
                "path_proof_tracker",
                format_args!(
                    "phase=ack_miss path_id={} proof_id={} payload_bytes={} pending={}",
                    path_id.0,
                    proof_id,
                    payload_bytes,
                    self.pending.len(),
                ),
            );
            return None;
        };
        if let Some(index) = self.order.iter().position(|candidate| *candidate == key) {
            self.order.remove(index);
        }
        let bytes = pending.bytes.min(payload_bytes);
        #[cfg(feature = "lab-diagnostics")]
        lab_diagnostic(
            "path_proof_tracker",
            format_args!(
                "phase=ack path_id={} proof_id={} payload_bytes={} acknowledged_bytes={} elapsed_us={} pending={}",
                path_id.0,
                proof_id,
                payload_bytes,
                bytes,
                pending.sent_at.elapsed().as_micros(),
                self.pending.len(),
            ),
        );
        (bytes > 0).then_some(PathProofObservation {
            proof_id,
            elapsed: pending.sent_at.elapsed(),
            sent_at: pending.sent_at,
        })
    }

    /// Cancels measurement-only proof state when its exact carrier drains.
    pub(in crate::runtime) fn cancel_for_path_drain(&mut self) {
        self.pending.clear();
        self.order.clear();
    }

    pub(in crate::runtime) fn is_idle(&self) -> bool {
        self.pending.is_empty()
    }

    #[cfg(test)]
    pub(super) fn pending_len(&self) -> usize {
        self.pending.len()
    }
}

impl Default for PathProofTracker {
    fn default() -> Self {
        Self::from_limits(MuxLimits::default())
    }
}

// Zero is the permanent exhausted state. A final MAX is usable exactly once.
fn next_proof_id(sequence: &AtomicU64) -> Option<u64> {
    sequence
        .fetch_update(Ordering::Relaxed, Ordering::Relaxed, |id| {
            (id != 0).then(|| id.wrapping_add(1))
        })
        .ok()
}

#[cfg(test)]
#[path = "tests_proof_ids.rs"]
mod tests_proof_ids;

pub(in crate::runtime) fn allocated_path_proof_data_frame(
    path_id: PathId,
    mux_limits: MuxLimits,
) -> Option<(u64, Frame)> {
    allocate_challenge(path_id, mux_limits.max_payload_bytes)
}

pub(super) fn allocate_challenge(path_id: PathId, max_bytes: usize) -> Option<(u64, Frame)> {
    let payload_bytes = path_proof_payload_bytes(max_bytes);
    let proof_id = next_proof_id(&NEXT_PATH_PROOF_ID)?;
    let frame = Frame::PathProofData {
        path_id,
        proof_id,
        payload: Bytes::from(vec![0u8; payload_bytes]),
    };
    Some((proof_id, frame))
}

pub(in crate::runtime) fn path_proof_ack_frame(
    path_id: PathId,
    proof_id: u64,
    payload_len: usize,
) -> Frame {
    Frame::PathProofAck {
        path_id,
        proof_id,
        payload_bytes: u32::try_from(payload_len).unwrap_or(u32::MAX),
    }
}

pub(in crate::runtime) fn enqueue_path_proof_frame(
    commands: &ReliablePathCommandSender,
    path_id: PathId,
    mux_limits: MuxLimits,
) -> Result<u64, RuntimeError> {
    let (proof_id, frame) = allocated_path_proof_data_frame(path_id, mux_limits)
        .ok_or(RuntimeError::Protocol("path proof identity exhausted"))?;
    commands.try_enqueue_admitted_frame(frame, TrafficClass::Control)?;
    Ok(proof_id)
}

fn path_proof_payload_bytes(max_bytes: usize) -> usize {
    // Reachability validation is a challenge/response, not a capacity sample.
    // Eight bytes matches QUIC PATH_CHALLENGE while the authenticated carrier
    // continues to own MTU discovery, congestion control, and loss recovery.
    PATH_PROOF_TOKEN_BYTES.min(max_bytes).max(1)
}
