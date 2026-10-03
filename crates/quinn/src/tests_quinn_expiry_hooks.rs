//! Suggested cfg(test) child module of quinn/src/connection.rs; not integrated.
//! See TESTS_QUINN_EXPIRY.md. This replaces socket write readiness only. It never
//! holds the connection mutex across an await, suspends the driver, changes its
//! clock, calls protocol timers, or constructs a packet outside the real driver.

use super::*;
use std::sync::Mutex as StdMutex;
use tokio::sync::watch;

#[derive(Debug)]
struct GateState {
    original: Option<Pin<Box<dyn UdpPoller>>>,
    permits: usize,
    blocked_count: u64,
    driver_waker: Option<Waker>,
}

#[derive(Debug)]
struct GatePoller {
    state: Arc<StdMutex<GateState>>,
    blocked: watch::Sender<u64>,
}

impl UdpPoller for GatePoller {
    fn poll_writable(self: Pin<&mut Self>, cx: &mut Context) -> Poll<io::Result<()>> {
        let mut gate = self.state.lock().unwrap();
        if gate.permits != 0 {
            match gate
                .original
                .as_mut()
                .expect("installed real poller")
                .as_mut()
                .poll_writable(cx)
            {
                Poll::Pending => return Poll::Pending,
                Poll::Ready(Err(error)) => return Poll::Ready(Err(error)),
                Poll::Ready(Ok(())) => {
                    gate.permits -= 1;
                    return Poll::Ready(Ok(()));
                }
            }
        }
        gate.driver_waker = Some(cx.waker().clone());
        gate.blocked_count = gate.blocked_count.checked_add(1).expect("finite fixture");
        self.blocked.send_replace(gate.blocked_count);
        Poll::Pending
    }
}

#[derive(Debug)]
pub(crate) struct ExpiryGateSnapshot {
    pub(crate) now: Instant,
    pub(crate) datagrams_encoded: u64,
    pub(crate) queue_space: usize,
    pub(crate) buffered_wire: Option<Vec<u8>>,
    pub(crate) buffered_segments: usize,
    pub(crate) connection_failed: bool,
}

/// Restores the exact pre-existing poller and wakes the driver, including on panic.
pub(crate) struct ExpirySocketGate {
    connection: Connection,
    shared: Arc<StdMutex<GateState>>,
    blocked: watch::Receiver<u64>,
    installed: bool,
}

impl Connection {
    pub(crate) fn test_expiry_socket_gate(&self) -> ExpirySocketGate {
        let mut state = self.0.state.lock("test_expiry_install_socket_gate");
        let (blocked_tx, blocked_rx) = watch::channel(0);
        let shared = Arc::new(StdMutex::new(GateState {
            original: None,
            permits: 0,
            blocked_count: 0,
            driver_waker: None,
        }));
        let original = std::mem::replace(
            &mut state.io_poller,
            Box::pin(GatePoller {
                state: shared.clone(),
                blocked: blocked_tx,
            }),
        );
        shared.lock().unwrap().original = Some(original);
        state.wake();
        ExpirySocketGate {
            connection: self.clone(),
            shared,
            blocked: blocked_rx,
            installed: true,
        }
    }
}

impl ExpirySocketGate {
    pub(crate) fn snapshot(&self) -> ExpiryGateSnapshot {
        let mut state = self.connection.0.state.lock("test_expiry_gate_snapshot");
        let buffered_wire = state
            .buffered_transmit
            .as_ref()
            .map(|transmit| state.send_buffer[..transmit.size].to_vec());
        let buffered_segments = state.buffered_transmit.as_ref().map_or(0, |transmit| {
            transmit
                .segment_size
                .map_or(1, |size| transmit.size.div_ceil(size))
        });
        ExpiryGateSnapshot {
            now: state.runtime.now(),
            datagrams_encoded: state.inner.stats().frame_tx.datagram,
            queue_space: state.inner.datagrams().send_buffer_space(),
            buffered_wire,
            buffered_segments,
            connection_failed: state.error.is_some(),
        }
    }

    pub(crate) async fn blocked_after(&mut self, previous: u64) -> u64 {
        loop {
            let observed = *self.blocked.borrow_and_update();
            if observed > previous {
                return observed;
            }
            self.blocked
                .changed()
                .await
                .expect("installed gate sender remains alive");
        }
    }

    /// Allow exactly one real socket readiness result for buffered warmup/control.
    /// A spurious socket WouldBlock simply causes another gate stop on that packet.
    /// The caller verifies that no test DATAGRAM has yet been encoded before use.
    pub(crate) fn permit_one_buffered_control(&mut self) {
        let mut state = self
            .connection
            .0
            .state
            .lock("test_expiry_gate_control_permit");
        let waker = {
            let mut gate = self.shared.lock().unwrap();
            assert_eq!(gate.permits, 0);
            gate.permits = 1;
            gate.driver_waker.take()
        };
        state.wake();
        drop(state);
        if let Some(waker) = waker {
            waker.wake();
        }
    }

    pub(crate) fn release(&mut self) {
        if !self.installed {
            return;
        }
        let mut state = self
            .connection
            .0
            .state
            .lock("test_expiry_restore_socket_poller");
        let (original, waker) = {
            let mut gate = self.shared.lock().unwrap();
            (
                gate.original.take().expect("restore once"),
                gate.driver_waker.take(),
            )
        };
        state.io_poller = original;
        self.installed = false;
        state.wake();
        drop(state);
        if let Some(waker) = waker {
            waker.wake();
        }
    }
}

impl Drop for ExpirySocketGate {
    fn drop(&mut self) {
        self.release();
    }
}
