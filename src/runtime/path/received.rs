//! Decode-time DATA lifetime and retained completed-inbox custody.
//! Ordinary frames incur no new timestamp or per-frame allocation.

use crate::protocol::{DatagramFlowId, DatagramId, Frame};
use bytes::Bytes;
use std::sync::{
    Arc, Mutex,
    atomic::{AtomicBool, Ordering},
};
use std::task::{Context, Poll};
use tokio::{sync::mpsc, time::Instant};

#[derive(Debug)]
pub(in crate::runtime) enum ReceivedPathFrame {
    Frame(Frame),
    Datagram(ReceivedDatagram),
}

#[derive(Debug)]
pub(in crate::runtime) struct ReceivedDatagram {
    pub(in crate::runtime) flow_id: DatagramFlowId,
    pub(in crate::runtime) datagram_id: DatagramId,
    pub(in crate::runtime) payload: Bytes,
    pub(in crate::runtime) expires_at: Instant,
    // Payload is destroyed before its move-only charge by declaration order.
    credit: Option<InputCredit>,
}

#[cfg(test)]
#[derive(Debug, Default)]
pub(in crate::runtime) struct InputSelection(Arc<AtomicBool>);
#[derive(Debug)]
struct InboxState {
    slots: usize,
    max_payload: usize,
    usage: Mutex<(usize, usize)>,
}
#[derive(Debug, Clone)]
pub(in crate::runtime) struct InputInbox(Arc<InboxState>);
#[derive(Debug)]
struct InputCredit {
    inbox: Arc<InboxState>,
    bytes: usize,
    selected: Option<Arc<AtomicBool>>,
}

impl InputInbox {
    pub(in crate::runtime) fn new(slots: usize, max_payload: usize) -> Self {
        assert!(
            slots > 0 && max_payload > 0,
            "existing decoded inbox limits"
        );
        Self(Arc::new(InboxState {
            slots,
            max_payload,
            usage: Mutex::new((0, 0)),
        }))
    }

    /// Transfer a decoded DATA envelope into one existing bounded logical
    /// inbox. A concrete destination mailbox slot is reserved before this call.
    /// New logical custody is published before refunding the physical reader's
    /// credit. No payload clone, TTL reconstruction, or await occurs here.
    pub(in crate::runtime) fn handoff_reserved<T>(
        &self,
        mut data: ReceivedDatagram,
        permit: mpsc::Permit<'_, T>,
        wrap: impl FnOnce(ReceivedDatagram) -> T,
    ) -> bool {
        if data.expires_at <= Instant::now() || data.payload.len() > self.0.max_payload {
            return false;
        }
        assert!(
            data.credit.is_some(),
            "logical handoff requires decoded source custody"
        );
        let bytes = data.payload.len();
        let mut usage = self.0.usage.lock().expect("decoded input custody");
        if usage.0 == self.0.slots {
            return false;
        }
        let Some(total_bytes) = usage.1.checked_add(bytes) else {
            return false;
        };
        usage.0 += 1;
        usage.1 = total_bytes;
        drop(usage);
        let source_credit = data.credit.replace(InputCredit {
            inbox: self.0.clone(),
            bytes,
            selected: None,
        });
        permit.send(wrap(data));
        drop(source_credit);
        true
    }

    /// No wait for DATA credit: fresh excess DATA is discarded so subsequent
    /// authenticated control can be decoded. This grants no ACK authority.
    pub(in crate::runtime) fn admit(&self, frame: ReceivedPathFrame) -> Option<ReceivedPathFrame> {
        let ReceivedPathFrame::Datagram(mut data) = frame else {
            return Some(frame);
        };
        if data.expires_at <= Instant::now() || data.payload.len() > self.0.max_payload {
            return None;
        }
        let bytes = data.payload.len();
        let mut usage = self.0.usage.lock().expect("decoded input custody");
        if usage.0 == self.0.slots {
            return None;
        }
        let total_bytes = usage.1.checked_add(bytes)?;
        usage.0 += 1;
        usage.1 = total_bytes;
        drop(usage);
        // Only decoder/source admission may mint this original inbox charge.
        assert!(data.credit.is_none(), "input already owns a queue credit");
        data.credit = Some(InputCredit {
            inbox: self.0.clone(),
            bytes,
            selected: None,
        });
        Some(ReceivedPathFrame::Datagram(data))
    }
}

impl ReceivedPathFrame {
    pub(in crate::runtime) fn decoded_at(frame: Frame, decoded_at: Option<Instant>) -> Self {
        match frame {
            Frame::DatagramData {
                flow_id,
                datagram_id,
                ttl_ms,
                payload,
            } => Self::Datagram(ReceivedDatagram {
                flow_id,
                datagram_id,
                payload,
                expires_at: decoded_at.expect("DATA timestamp at authenticated decode")
                    + std::time::Duration::from_millis(u64::from(ttl_ms)),
                credit: None,
            }),
            frame => Self::Frame(frame),
        }
    }

    pub(in crate::runtime) fn from_quic(frame: crate::transport::quic::ReceivedFrame) -> Self {
        match frame {
            crate::transport::quic::ReceivedFrame::Frame(frame) => Self::Frame(frame),
            crate::transport::quic::ReceivedFrame::Datagram {
                flow_id,
                datagram_id,
                payload,
                expires_at,
            } => Self::Datagram(ReceivedDatagram {
                flow_id,
                datagram_id,
                payload,
                expires_at: Instant::from_std(expires_at),
                credit: None,
            }),
        }
    }

    /// Compatibility for readers that complete dispatch before their next
    /// receive. Retained/deferred DATA owners must keep this envelope instead.
    pub(in crate::runtime) fn into_current_frame(self) -> Option<Frame> {
        match self {
            Self::Frame(frame) => Some(frame),
            Self::Datagram(data) => {
                let ttl_ms = data
                    .expires_at
                    .saturating_duration_since(Instant::now())
                    .as_millis()
                    .min(u128::from(u32::MAX)) as u32;
                if ttl_ms == 0 {
                    return None;
                }
                Some(Frame::DatagramData {
                    flow_id: data.flow_id,
                    datagram_id: data.datagram_id,
                    payload: data.payload,
                    ttl_ms,
                })
            }
        }
    }
}

impl ReceivedDatagram {
    /// The caller owns ONE InputSelection per carrier actor or per whole
    /// client association, shared across all its route inboxes.
    #[cfg(test)]
    pub(in crate::runtime) fn try_select(&mut self, selected: &InputSelection) -> bool {
        let Some(credit) = self.credit.as_mut() else {
            return false;
        };
        if let Some(current) = credit.selected.as_ref() {
            return Arc::ptr_eq(current, &selected.0);
        }
        if selected
            .0
            .compare_exchange(false, true, Ordering::AcqRel, Ordering::Acquire)
            .is_err()
        {
            return false;
        }
        let mut usage = credit.inbox.usage.lock().expect("decoded input custody");
        usage.0 -= 1;
        usage.1 -= credit.bytes;
        credit.selected = Some(selected.0.clone());
        true
    }

    /// A synchronous bounded admission replaces source custody only after its
    /// decision/publication returns. An error discards payload before credit.
    pub(in crate::runtime) fn handoff_sync<T>(
        self,
        handoff: impl FnOnce(DatagramFlowId, DatagramId, Bytes, Instant) -> T,
    ) -> T {
        let Self {
            flow_id,
            datagram_id,
            payload,
            expires_at,
            credit,
        } = self;
        let result = handoff(flow_id, datagram_id, payload, expires_at);
        drop(credit);
        result
    }

    /// A reserved existing bounded recipient replaces source custody. The
    /// caller must perform exact generation/retirement/expiry checks first.
    pub(in crate::runtime) fn handoff_reserved<T>(
        self,
        permit: mpsc::Permit<'_, T>,
        wrap: impl FnOnce(DatagramFlowId, DatagramId, Bytes, Instant) -> T,
    ) {
        let Self {
            flow_id,
            datagram_id,
            payload,
            expires_at,
            credit,
        } = self;
        permit.send(wrap(flow_id, datagram_id, payload, expires_at));
        drop(credit);
    }
}

impl Drop for InputCredit {
    fn drop(&mut self) {
        if let Some(selected) = self.selected.as_ref() {
            selected.store(false, Ordering::Release);
        } else {
            let mut usage = self.inbox.usage.lock().expect("decoded input custody");
            usage.0 -= 1;
            usage.1 -= self.bytes;
        }
    }
}

pub(in crate::runtime) struct PathFrameReceiver<E> {
    frames: mpsc::Receiver<Result<ReceivedPathFrame, E>>,
}
impl<E> PathFrameReceiver<E> {
    pub(in crate::runtime) fn new(frames: mpsc::Receiver<Result<ReceivedPathFrame, E>>) -> Self {
        Self { frames }
    }
    pub(in crate::runtime) fn len(&self) -> usize {
        self.frames.len()
    }
    pub(in crate::runtime) fn try_recv_received(
        &mut self,
    ) -> Result<Result<ReceivedPathFrame, E>, mpsc::error::TryRecvError> {
        self.frames.try_recv()
    }
    pub(in crate::runtime) fn poll_recv_received(
        &mut self,
        cx: &mut Context<'_>,
    ) -> Poll<Option<Result<ReceivedPathFrame, E>>> {
        self.frames.poll_recv(cx)
    }
    pub(in crate::runtime) async fn recv_received(
        &mut self,
    ) -> Option<Result<ReceivedPathFrame, E>> {
        self.frames.recv().await
    }
    pub(in crate::runtime) fn poll_recv(
        &mut self,
        cx: &mut Context<'_>,
    ) -> Poll<Option<Result<Frame, E>>> {
        loop {
            match self.frames.poll_recv(cx) {
                Poll::Ready(Some(Ok(frame))) => {
                    if let Some(frame) = frame.into_current_frame() {
                        return Poll::Ready(Some(Ok(frame)));
                    }
                }
                Poll::Ready(Some(Err(error))) => return Poll::Ready(Some(Err(error))),
                Poll::Ready(None) => return Poll::Ready(None),
                Poll::Pending => return Poll::Pending,
            }
        }
    }
    pub(in crate::runtime) async fn recv(&mut self) -> Option<Result<Frame, E>> {
        std::future::poll_fn(|cx| self.poll_recv(cx)).await
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::Duration;
    fn data(id: u64) -> ReceivedPathFrame {
        ReceivedPathFrame::decoded_at(
            Frame::DatagramData {
                flow_id: DatagramFlowId(1),
                datagram_id: DatagramId(id),
                ttl_ms: 60_000,
                payload: Bytes::from_static(b"data"),
            },
            Some(Instant::now()),
        )
    }
    #[test]
    fn held_deferred_data_retains_inbox_credit_but_control_remains_admissible() {
        let inbox = InputInbox::new(1, 4);
        let held = inbox.admit(data(1)).unwrap();
        assert!(inbox.admit(data(2)).is_none());
        assert!(matches!(
            inbox.admit(ReceivedPathFrame::Frame(Frame::Ping { nonce: 9 })),
            Some(ReceivedPathFrame::Frame(Frame::Ping { nonce: 9 }))
        ));
        drop(held);
        assert!(inbox.admit(data(3)).is_some());
    }
    #[test]
    fn selected_grant_is_global_and_reserved_handoff_replaces_custody() {
        let selected = InputSelection::default();
        let a = InputInbox::new(1, 4);
        let b = InputInbox::new(1, 4);
        let ReceivedPathFrame::Datagram(mut first) = a.admit(data(1)).unwrap() else {
            unreachable!()
        };
        let ReceivedPathFrame::Datagram(mut second) = b.admit(data(2)).unwrap() else {
            unreachable!()
        };
        assert!(first.try_select(&selected));
        assert!(!second.try_select(&selected));
        let refill = a.admit(data(3)).unwrap();
        let (tx, mut rx) = mpsc::channel(1);
        first.handoff_reserved(tx.try_reserve().unwrap(), |_, id, payload, deadline| {
            (id, payload, deadline)
        });
        assert!(second.try_select(&selected));
        assert_eq!(rx.try_recv().unwrap().0, DatagramId(1));
        drop((second, refill));
        assert_eq!(*a.0.usage.lock().unwrap(), (0, 0));
        assert_eq!(*b.0.usage.lock().unwrap(), (0, 0));
    }
    #[tokio::test]
    async fn decoder_deadline_survives_real_mailbox_and_expiry_does_not_hide_control() {
        let inbox = InputInbox::new(1, 4);
        let original = Instant::now() + Duration::from_millis(10);
        let frame = ReceivedPathFrame::from_quic(crate::transport::quic::ReceivedFrame::Datagram {
            flow_id: DatagramFlowId(1),
            datagram_id: DatagramId(1),
            payload: Bytes::from_static(b"data"),
            expires_at: original.into_std(),
        });
        let (tx, rx) = mpsc::channel(2);
        tx.send(Ok::<_, ()>(inbox.admit(frame).unwrap()))
            .await
            .unwrap();
        tx.send(Ok(ReceivedPathFrame::Frame(Frame::Ping { nonce: 2 })))
            .await
            .unwrap();
        let mut receiver = PathFrameReceiver::new(rx);
        tokio::time::sleep_until(original).await;
        assert_eq!(receiver.recv().await, Some(Ok(Frame::Ping { nonce: 2 })));
        assert_eq!(*inbox.0.usage.lock().unwrap(), (0, 0));
    }
}

#[cfg(test)]
mod transfer_tests {
    use super::*;
    use std::time::Duration;

    fn admitted(inbox: &InputInbox, id: u64, bytes: usize, ttl_ms: u32) -> ReceivedDatagram {
        let frame = ReceivedPathFrame::decoded_at(
            Frame::DatagramData {
                flow_id: DatagramFlowId(1),
                datagram_id: DatagramId(id),
                ttl_ms,
                payload: Bytes::from(vec![b'x'; bytes]),
            },
            Some(Instant::now()),
        );
        let ReceivedPathFrame::Datagram(data) = inbox.admit(frame).unwrap() else {
            unreachable!()
        };
        data
    }

    #[tokio::test(start_paused = true)]
    async fn physical_to_logical_transfer_keeps_absolute_expiry_and_moves_payload() {
        let physical = InputInbox::new(1, 4);
        let logical = InputInbox::new(1, 4);
        let (tx, mut rx) = mpsc::channel(1);
        let data = admitted(&physical, 1, 4, 1000);
        let original_deadline = data.expires_at;
        let original_payload = data.payload.as_ptr();
        tokio::time::advance(Duration::from_millis(300)).await;
        assert!(
            logical.handoff_reserved(data, tx.try_reserve().unwrap(), |data| {
                assert_eq!(
                    *physical.0.usage.lock().unwrap(),
                    (1, 4),
                    "source held until publication"
                );
                assert_eq!(
                    *logical.0.usage.lock().unwrap(),
                    (1, 4),
                    "destination already charged"
                );
                data
            })
        );
        assert_eq!(*physical.0.usage.lock().unwrap(), (0, 0));
        let held = rx.try_recv().unwrap();
        assert_eq!(held.expires_at, original_deadline);
        assert_eq!(held.payload.as_ptr(), original_payload);
        assert_eq!(
            *logical.0.usage.lock().unwrap(),
            (1, 4),
            "dequeue is not custody release"
        );
        let next = admitted(&physical, 2, 4, 1000);
        assert!(!logical.handoff_reserved(next, tx.try_reserve().unwrap(), |data| data));
        assert_eq!(*physical.0.usage.lock().unwrap(), (0, 0));
        drop(held);
        assert_eq!(*logical.0.usage.lock().unwrap(), (0, 0));
        assert!(logical.handoff_reserved(
            admitted(&physical, 3, 4, 1000),
            tx.try_reserve().unwrap(),
            |data| data
        ));
    }

    #[tokio::test(start_paused = true)]
    async fn expired_or_oversized_logical_transfer_refunds_only_owned_source_credit() {
        let physical = InputInbox::new(1, 8);
        let logical = InputInbox::new(1, 4);
        let (tx, mut rx) = mpsc::channel(1);
        let expired = admitted(&physical, 1, 4, 10);
        tokio::time::advance(Duration::from_millis(10)).await;
        assert!(!logical.handoff_reserved(expired, tx.try_reserve().unwrap(), |data| data));
        assert_eq!(*physical.0.usage.lock().unwrap(), (0, 0));
        assert_eq!(*logical.0.usage.lock().unwrap(), (0, 0));
        assert!(!logical.handoff_reserved(
            admitted(&physical, 2, 8, 1000),
            tx.try_reserve().unwrap(),
            |data| data
        ));
        assert_eq!(*physical.0.usage.lock().unwrap(), (0, 0));
        assert_eq!(*logical.0.usage.lock().unwrap(), (0, 0));
        assert!(matches!(
            rx.try_recv(),
            Err(mpsc::error::TryRecvError::Empty)
        ));
    }

    #[tokio::test(start_paused = true)]
    async fn selected_physical_credit_handoff_releases_exact_global_selection_after_publication() {
        let physical = InputInbox::new(1, 4);
        let logical = InputInbox::new(1, 4);
        let selection = InputSelection::default();
        let (tx, mut rx) = mpsc::channel(1);
        let mut data = admitted(&physical, 1, 4, 1000);
        assert!(data.try_select(&selection));
        let mut next = admitted(&physical, 2, 4, 1000);
        assert!(!next.try_select(&selection));
        assert!(logical.handoff_reserved(data, tx.try_reserve().unwrap(), |data| data));
        assert!(next.try_select(&selection));
        let held = rx.try_recv().unwrap();
        assert_eq!(*logical.0.usage.lock().unwrap(), (1, 4));
        drop((next, held));
        assert!(!selection.0.load(Ordering::Acquire));
        assert_eq!(*logical.0.usage.lock().unwrap(), (0, 0));
    }
}
