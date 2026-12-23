//! Targeted observation of native initial STREAM frame construction.

use std::{future::Future, pin::pin, sync::Arc};

use proto::{
    ClosedStream, ConnectionError, Dir, SendStreamDelivery, SendStreamProgress, StreamId, VarInt,
};
use thiserror::Error;

use crate::connection::{ConnectionRef, PacketizationObserverCell, State};

/// Native progress for one established send-stream lifetime.
///
/// Clones and independently created observers of the same native stream share
/// one notification cell. Proto holds only its earliest armed end; after that
/// end crosses, concurrent later waiters recheck and rearm. No per-write registry
/// or polling task is created. Dropping a waiter cannot withdraw another's arm;
/// the last observer removes the cell and any remaining arm.
#[derive(Clone, Debug)]
pub struct SendStreamObserver {
    conn: ConnectionRef,
    stream: StreamId,
    // Taken only on drop, so retirement and the last handle's reference
    // release happen under the same connection lock.
    cell: Option<Arc<PacketizationObserverCell>>,
}

impl SendStreamObserver {
    pub(crate) fn new(
        conn: ConnectionRef,
        stream: StreamId,
    ) -> Result<Self, SendStreamObservationError> {
        let cell = {
            let mut state = conn.state.lock("observe_send_stream");
            progress(&mut state, stream)?;
            let cell = state
                .packetization_observers
                .entry(stream)
                .or_default()
                .clone();
            state
                .inner
                .send_stream(stream)
                .set_custody_revision(Some(Arc::clone(&cell.custody_revision)));
            cell
        };
        Ok(Self {
            conn,
            stream,
            cell: Some(cell),
        })
    }

    fn cell(&self) -> &PacketizationObserverCell {
        self.cell.as_deref().expect("live observer holds a cell")
    }

    /// Ask the native path to refresh a withheld writer's RTT if idle.
    /// No stream data is added. Only the native connection may schedule
    /// the PING, shared by every stream on this path.
    pub fn request_idle_rtt(&self) -> bool {
        let mut state = self.conn.state.lock("request_idle_rtt");
        if progress(&mut state, self.stream).is_err() || !state.inner.request_idle_rtt() {
            return false;
        }
        state.wake();
        true
    }

    /// Return one coherent native-stream snapshot, including adapter headers.
    ///
    /// Initial packet construction can precede UDP socket emission. This is
    /// neither a native ACK nor Product delivery/credit observation.
    pub fn snapshot(&self) -> Result<SendStreamProgress, SendStreamObservationError> {
        progress(
            &mut self.conn.state.lock("send_stream_progress"),
            self.stream,
        )
    }

    /// Return what the peer acknowledged of this stream, with the connection's
    /// minimum RTT, read under one connection lock.
    ///
    /// Acknowledgement is native receipt by the peer QUIC stack, not delivery
    /// to the peer application.
    pub fn custody(&self) -> Result<SendStreamCustody, SendStreamObservationError> {
        let mut state = self.conn.state.lock("send_stream_custody");
        let delivery = delivery(&mut state, self.stream)?;
        Ok(SendStreamCustody {
            delivery,
            min_rtt: state.inner.min_rtt(),
        })
    }

    /// Return both native packetization progress and peer acknowledgement
    /// custody under one connection lock, allowing pre-fence capture without
    /// acquiring `conn.state` again inside `ControllerActivationFence`.
    pub fn snapshot_and_custody(
        &self,
    ) -> Result<(SendStreamProgress, SendStreamCustody), SendStreamObservationError> {
        let mut state = self.conn.state.lock("send_stream_snapshot_and_custody");
        let progress = progress(&mut state, self.stream)?;
        // The lifetime and STOP_SENDING checks above cover both reads
        // under this guard. Do not query packetization a second time.
        let delivery = state.inner.send_stream(self.stream).delivery_progress()?;
        Ok((
            progress,
            SendStreamCustody {
                delivery,
                min_rtt: state.inner.min_rtt(),
            },
        ))
    }

    /// Per-stream lock-free monotonic revision bumped on native packet-loss
    /// detection (`lost_at`), stream finish/stop/reset, or connection
    /// termination. Losses on other streams of the same connection never bump
    /// this counter.
    pub fn custody_revision_handle(&self) -> Arc<std::sync::atomic::AtomicU64> {
        Arc::clone(&self.cell().custody_revision)
    }

    /// Wait for this send half to stop, reset, finish, or lose its connection.
    ///
    /// This works with no accepted bytes or pending packetization target. It
    /// uses the same stream-local notification cell without arming a native
    /// offset. Cancelling the owned future leaves all native service and other
    /// observers unchanged. The returned error identifies the ended lifetime.
    pub fn wait_until_terminated(
        &self,
    ) -> impl Future<Output = SendStreamObservationError> + Send + 'static {
        let observer = self.clone();
        async move {
            loop {
                // Register before checking under the same connection lock used
                // to publish terminal events. A stop cannot fall between them.
                let mut changed = pin!(observer.cell().notify.notified());
                changed.as_mut().enable();
                if let Err(error) = observer.snapshot() {
                    return error;
                }
                changed.await;
            }
        }
    }

    /// Wait until the already accepted `end` has been initially packetized.
    ///
    /// The target is validated when first polled. A past crossing returns
    /// immediately; reset, peer stop, or connection termination returns an error.
    /// Retransmission does not advance this cursor. Cancelling this future leaves
    /// stream transmission and other observers untouched. An earlier cancelled
    /// target may cause one same-stream recheck, but never false completion.
    pub fn wait_until_packetized(
        &self,
        end: u64,
    ) -> impl Future<Output = Result<SendStreamProgress, SendStreamObservationError>> + Send + 'static
    {
        let observer = self.clone();
        async move {
            loop {
                // Register before examining/arming under the connection lock.
                // The packetizer and event forwarding use that same lock, so a
                // crossing cannot disappear between the check and this wait.
                let mut changed = pin!(observer.cell().notify.notified());
                changed.as_mut().enable();
                {
                    let mut state = observer.conn.state.lock("wait_stream_packetized");
                    let snapshot = progress(&mut state, observer.stream)?;
                    if end > snapshot.accepted_end {
                        return Err(SendStreamObservationError::UnacceptedEnd {
                            accepted_end: snapshot.accepted_end,
                        });
                    }
                    if snapshot.first_unpacketized >= end {
                        return Ok(snapshot);
                    }
                    state
                        .inner
                        .send_stream(observer.stream)
                        .request_packetization_notification(end)?;
                }
                changed.await;
            }
        }
    }
}

impl Drop for SendStreamObserver {
    fn drop(&mut self) {
        let mut state = self.conn.state.lock("drop_send_stream_observer");
        let Some(cell) = self.cell.take() else {
            return;
        };
        // Only this handle and the map retain the cell. Pending wait futures
        // each own a cloned observer and therefore prevent this last-drop path.
        if Arc::strong_count(&cell) == 2
            && state
                .packetization_observers
                .get(&self.stream)
                .is_some_and(|live| Arc::ptr_eq(live, &cell))
        {
            state.packetization_observers.remove(&self.stream);
            state
                .inner
                .send_stream(self.stream)
                .cancel_packetization_notification();
        }
        // Rust drops fields after this method returns. Waiting for that
        // would let two concurrent final drops each count the other.
        drop(cell);
    }
}

fn progress(
    state: &mut State,
    stream: StreamId,
) -> Result<SendStreamProgress, SendStreamObservationError> {
    if let Some(error) = &state.error {
        return Err(SendStreamObservationError::ConnectionLost(error.clone()));
    }
    if state.inner.is_handshaking() {
        return Err(SendStreamObservationError::NotEstablished);
    }
    if stream.dir() == Dir::Uni && stream.initiator() != state.inner.side() {
        return Err(SendStreamObservationError::ClosedStream);
    }
    let sender = state.inner.send_stream(stream);
    if let Some(reason) = sender.stopped()? {
        return Err(SendStreamObservationError::Stopped(reason));
    }
    Ok(sender.packetization_progress()?)
}

fn delivery(
    state: &mut State,
    stream: StreamId,
) -> Result<SendStreamDelivery, SendStreamObservationError> {
    // The same lifetime checks as packetization progress.
    progress(state, stream)?;
    Ok(state.inner.send_stream(stream).delivery_progress()?)
}

/// One native custody observation of a send stream.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SendStreamCustody {
    /// What the peer acknowledged of this stream.
    pub delivery: SendStreamDelivery,
    /// Minimum round-trip time of the connection's current path.
    pub min_rtt: crate::Duration,
}

/// Failure to observe one established native send-stream lifetime.
#[derive(Debug, Error, Clone, PartialEq, Eq)]
pub enum SendStreamObservationError {
    /// Early data can rewind native offsets; observation is unavailable then.
    #[error("send-stream observation requires an established connection")]
    NotEstablished,
    /// The native stream was reset, removed, or does not exist.
    #[error("native send stream is reset or closed")]
    ClosedStream,
    /// The peer asked that transmission stop.
    #[error("native send stream stopped by peer: {0}")]
    Stopped(VarInt),
    /// The connection lifetime ended.
    #[error("native connection lost: {0}")]
    ConnectionLost(ConnectionError),
    /// The requested end had not been accepted when the wait was checked.
    #[error("packetization target exceeds accepted end {accepted_end}")]
    UnacceptedEnd {
        /// Current end of native accepted bytes.
        accepted_end: u64,
    },
}

impl From<ClosedStream> for SendStreamObservationError {
    fn from(_: ClosedStream) -> Self {
        Self::ClosedStream
    }
}
