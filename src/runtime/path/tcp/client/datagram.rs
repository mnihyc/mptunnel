//! Datagram attachments multiplexed by the shared client TCP carrier.
//!
//! The path actor owns wire ordering and flow routes. Product associations keep
//! datagram identity, feedback, retry, and cross-path policy outside this layer.

use crate::model::path::CarrierPathInstanceId;
use crate::protocol::{DatagramFlowId, Frame, TargetAddr};
use crate::runtime::error::RuntimeError;
use crate::runtime::path::commands::{
    ClientTcpOpenedDatagramAttachment, ReliablePathCommand, ReliablePathCommandSender,
};
use crate::runtime::path::received::{InputInbox, ReceivedPathFrame};
use crate::runtime::ready_queue::{ReadyMembership, ReadyQueue};
use crate::runtime::recent_ids::RecentIdCache;
use crate::scheduler::PathSnapshot;
use std::collections::HashMap;
use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::task::{Context, Poll, Waker};
use tokio::sync::{mpsc, oneshot};

static NEXT_CLIENT_TCP_DATAGRAM_ATTACHMENT_ID: AtomicU64 = AtomicU64::new(1);

#[derive(Debug)]
pub(in crate::runtime) enum ClientTcpDatagramWriteError {
    NotAdmitted(RuntimeError),
    EmissionUncertain(RuntimeError),
}

impl ClientTcpDatagramWriteError {
    #[cfg(test)]
    fn into_runtime(self) -> RuntimeError {
        match self {
            Self::NotAdmitted(error) | Self::EmissionUncertain(error) => error,
        }
    }
}

pub(in crate::runtime) struct ClientTcpDatagramInbound {
    // Metadata credit lasts only until mpsc dequeue. DATA instead travels
    // with its existing InputCredit through logical delivery or disposal.
    pub(super) feedback_slot: Option<tokio::sync::OwnedSemaphorePermit>,
    pub(in crate::runtime) frame: ReceivedPathFrame,
    pub(in crate::runtime) received_at: tokio::time::Instant,
}

pub(in crate::runtime::path::tcp) struct ClientTcpDatagramAttachmentChannels {
    pub(in crate::runtime::path::tcp) data_slots: usize,
    pub(in crate::runtime::path::tcp) attachment_id: u64,
    pub(in crate::runtime::path::tcp) frames_tx:
        mpsc::Sender<Result<ClientTcpDatagramInbound, RuntimeError>>,
    pub(in crate::runtime::path::tcp) frames_rx:
        mpsc::Receiver<Result<ClientTcpDatagramInbound, RuntimeError>>,
    pub(in crate::runtime::path::tcp) failure_tx: oneshot::Sender<()>,
    pub(in crate::runtime::path::tcp) failure_rx: oneshot::Receiver<()>,
}

pub(in crate::runtime::path::tcp) struct ClientTcpDatagramOpenCancellation {
    commands: ReliablePathCommandSender,
    attachment_id: u64,
    armed: bool,
    response: Option<oneshot::Receiver<Result<ClientTcpOpenedDatagramAttachment, RuntimeError>>>,
}

impl ClientTcpDatagramOpenCancellation {
    pub(in crate::runtime::path::tcp) fn new(
        commands: ReliablePathCommandSender,
        attachment_id: u64,
        response: oneshot::Receiver<Result<ClientTcpOpenedDatagramAttachment, RuntimeError>>,
    ) -> Self {
        Self {
            commands,
            attachment_id,
            armed: true,
            response: Some(response),
        }
    }

    pub(in crate::runtime::path::tcp) async fn response(
        &mut self,
    ) -> Result<Result<ClientTcpOpenedDatagramAttachment, RuntimeError>, oneshot::error::RecvError>
    {
        self.response
            .as_mut()
            .expect("owned datagram open response")
            .await
    }

    pub(in crate::runtime::path::tcp) fn disarm(&mut self) {
        self.armed = false;
    }
}

impl Drop for ClientTcpDatagramOpenCancellation {
    fn drop(&mut self) {
        if !self.armed {
            return;
        }
        // Close response custody BEFORE publishing an overtaking retirement.
        // A queued Open then fails the actor's response.is_closed check; an
        // already accepted Open is removed by this exact attachment retirement.
        // Never create a task that parks behind the bounded control queue.
        drop(self.response.take());
        let _ = self.commands.retire_datagram_attachment(self.attachment_id);
    }
}

fn next_client_tcp_datagram_attachment_id() -> u64 {
    let mut id = NEXT_CLIENT_TCP_DATAGRAM_ATTACHMENT_ID.fetch_add(1, Ordering::Relaxed);
    if id == 0 {
        id = NEXT_CLIENT_TCP_DATAGRAM_ATTACHMENT_ID.fetch_add(1, Ordering::Relaxed);
    }
    id
}

pub(in crate::runtime) struct ClientTcpDatagramAttachment {
    attachment_id: u64,
    path_instance_id: CarrierPathInstanceId,
    path_snapshot: PathSnapshot,
    commands: ReliablePathCommandSender,
    inbound: Option<ClientTcpDatagramInboundOwner>,
    retired: bool,
}

/// The unique input half of one exact TCP datagram attachment. Extraction does
/// not clone native ownership or create a second carrier session. The original
/// attachment still owns the synchronous exact retirement lane.
pub(in crate::runtime) struct ClientTcpDatagramInboundOwner {
    // Preserve the exact identities on the moved input half; producer tests
    // verify extraction never substitutes a sibling attachment or incarnation.
    #[allow(dead_code)]
    attachment_id: u64,
    #[allow(dead_code)]
    path_instance_id: CarrierPathInstanceId,
    frames: mpsc::Receiver<Result<ClientTcpDatagramInbound, RuntimeError>>,
    failure: oneshot::Receiver<()>,
}

impl ClientTcpDatagramInboundOwner {
    #[cfg(test)]
    pub(in crate::runtime) fn attachment_id(&self) -> u64 {
        self.attachment_id
    }
    #[cfg(test)]
    pub(in crate::runtime) fn path_instance_id(&self) -> CarrierPathInstanceId {
        self.path_instance_id
    }

    pub(in crate::runtime) fn poll_frame(
        &mut self,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<Result<ClientTcpDatagramInbound, RuntimeError>> {
        // Preserve the existing biased receiver ordering: already queued input
        // is observed before terminal carrier failure.
        if let std::task::Poll::Ready(mut frame) = self.frames.poll_recv(cx) {
            if let Some(Ok(inbound)) = &mut frame {
                inbound.feedback_slot.take();
            }
            return std::task::Poll::Ready(
                frame.unwrap_or(Err(RuntimeError::ReliablePathSessionClosed)),
            );
        }
        if std::future::Future::poll(std::pin::Pin::new(&mut self.failure), cx).is_ready() {
            return std::task::Poll::Ready(Err(RuntimeError::ReliablePathSessionClosed));
        }
        std::task::Poll::Pending
    }

    #[cfg(test)]
    pub(in crate::runtime) async fn next_frame(
        &mut self,
    ) -> Result<ClientTcpDatagramInbound, RuntimeError> {
        std::future::poll_fn(|cx| self.poll_frame(cx)).await
    }
}

impl ClientTcpDatagramAttachment {
    pub(in crate::runtime::path::tcp) fn channel(
        data_slots: usize,
        feedback_slots: usize,
    ) -> ClientTcpDatagramAttachmentChannels {
        let attachment_id = next_client_tcp_datagram_attachment_id();
        // One FIFO preserves wire order. The sum reserves room for both
        // classes without charging native UDP messages as stream records.
        let data_slots = data_slots.clamp(1, tokio::sync::Semaphore::MAX_PERMITS / 2);
        let feedback_slots = feedback_slots.clamp(1, data_slots);
        let (frames_tx, frames_rx) = mpsc::channel(data_slots + feedback_slots);
        let (failure_tx, failure_rx) = oneshot::channel();
        ClientTcpDatagramAttachmentChannels {
            attachment_id,
            data_slots,
            frames_tx,
            frames_rx,
            failure_tx,
            failure_rx,
        }
    }

    pub(in crate::runtime::path::tcp) fn new(
        attachment_id: u64,
        path_instance_id: CarrierPathInstanceId,
        path_snapshot: PathSnapshot,
        commands: ReliablePathCommandSender,
        frames: mpsc::Receiver<Result<ClientTcpDatagramInbound, RuntimeError>>,
        failure: oneshot::Receiver<()>,
    ) -> Self {
        Self {
            attachment_id,
            path_instance_id,
            path_snapshot,
            commands,
            inbound: Some(ClientTcpDatagramInboundOwner {
                attachment_id,
                path_instance_id,
                frames,
                failure,
            }),
            retired: false,
        }
    }

    pub(in crate::runtime) fn id(&self) -> u64 {
        self.attachment_id
    }

    pub(in crate::runtime) fn path_instance_id(&self) -> CarrierPathInstanceId {
        self.path_instance_id
    }

    pub(in crate::runtime) fn path_snapshot(&self) -> PathSnapshot {
        self.path_snapshot
    }

    pub(in crate::runtime) async fn open_flow(
        &self,
        flow_id: DatagramFlowId,
        target: TargetAddr,
        open_deadline: tokio::time::Instant,
    ) -> Result<(), RuntimeError> {
        let (response_tx, response_rx) = oneshot::channel();
        tokio::select! {
            biased;
            result = self.commands.send_control(ReliablePathCommand::OpenDatagramFlow {
                attachment_id: self.attachment_id,
                flow_id,
                target,
                open_deadline,
                response: response_tx,
            }) => result.map_err(|_| RuntimeError::ReliablePathSessionClosed)?,
            _ = tokio::time::sleep_until(open_deadline) => {
                return Err(RuntimeError::PathOpenTimedOut);
            }
        }
        tokio::select! {
            biased;
            response = response_rx => {
                response.map_err(|_| RuntimeError::ReliablePathSessionClosed)?
            }
            _ = tokio::time::sleep_until(open_deadline) => {
                Err(RuntimeError::PathOpenTimedOut)
            }
        }
    }

    #[cfg(test)]
    pub(in crate::runtime) async fn send_frame(
        &self,
        frame: Frame,
        write_deadline: tokio::time::Instant,
        expires_at: Option<tokio::time::Instant>,
    ) -> Result<(), RuntimeError> {
        self.send_frame_with_outcome(frame, write_deadline, expires_at)
            .await
            .map_err(ClientTcpDatagramWriteError::into_runtime)
    }

    pub(in crate::runtime) async fn send_frame_with_outcome(
        &self,
        frame: Frame,
        write_deadline: tokio::time::Instant,
        expires_at: Option<tokio::time::Instant>,
    ) -> Result<(), ClientTcpDatagramWriteError> {
        send_datagram_frame_with_outcome(
            &self.commands,
            self.attachment_id,
            frame,
            write_deadline,
            expires_at,
        )
        .await
    }

    /// Move the only receiver into the association's input driver. The caller
    /// must retain this attachment owner until input and writer work are closed.
    pub(in crate::runtime) fn take_inbound(
        &mut self,
    ) -> Result<ClientTcpDatagramInboundOwner, RuntimeError> {
        self.inbound.take().ok_or(RuntimeError::Protocol(
            "TCP datagram receiver already transferred",
        ))
    }

    #[cfg(test)]
    pub(in crate::runtime) async fn next_frame(
        &mut self,
    ) -> Result<ClientTcpDatagramInbound, RuntimeError> {
        self.inbound
            .as_mut()
            .ok_or(RuntimeError::Protocol(
                "TCP datagram receiver already transferred",
            ))?
            .next_frame()
            .await
    }

    #[cfg(test)]
    pub(in crate::runtime) async fn close(
        &mut self,
        close_deadline: tokio::time::Instant,
    ) -> Result<(), RuntimeError> {
        if self.retired {
            return Ok(());
        }
        let (response_tx, response_rx) = oneshot::channel();
        tokio::select! {
            biased;
            result = self.commands.send_control(ReliablePathCommand::CloseDatagramAttachment {
                attachment_id: self.attachment_id,
                response: Some(response_tx),
            }) => result.map_err(|_| RuntimeError::ReliablePathSessionClosed)?,
            _ = tokio::time::sleep_until(close_deadline) => {
                return Err(RuntimeError::PathOpenTimedOut);
            }
        }
        let result = tokio::select! {
            biased;
            response = response_rx => {
                response.map_err(|_| RuntimeError::ReliablePathSessionClosed)?
            }
            _ = tokio::time::sleep_until(close_deadline) => {
                Err(RuntimeError::PathOpenTimedOut)
            }
        };
        if result.is_ok() {
            self.retired = true;
        }
        result
    }
}

impl Drop for ClientTcpDatagramAttachment {
    fn drop(&mut self) {
        if !self.retired {
            let _ = self.commands.retire_datagram_attachment(self.attachment_id);
        }
    }
}

struct ClientTcpDatagramAttachmentRoute {
    frames: mpsc::Sender<Result<ClientTcpDatagramInbound, RuntimeError>>,
    // The existing attachment queue, shared by all flow IDs on this attachment.
    // Physical reader custody remains one separate queue per actual carrier.
    inbox: InputInbox,
    feedback: Arc<tokio::sync::Semaphore>,
    failure: Option<oneshot::Sender<()>>,
}

struct ClientTcpDatagramFlowRoute {
    attachment_id: u64,
    target: TargetAddr,
    pending_close: Option<Box<PendingDatagramClose>>,
}

struct PendingDatagramClose {
    // Cancel exact readiness before dropping its capacity wait. A stale waker
    // owns no route and cannot enqueue work for a replacement with the same ID.
    ready: ReadyMembership<DatagramFlowId>,
    send: Pin<Box<dyn Future<Output = bool> + Send>>,
}

pub(in crate::runtime::path::tcp) struct ClientTcpDatagramState {
    attachments: HashMap<u64, ClientTcpDatagramAttachmentRoute>,
    flows: HashMap<DatagramFlowId, ClientTcpDatagramFlowRoute>,
    closed_flows: RecentIdCache<DatagramFlowId>,
    close_ready: Arc<ReadyQueue<DatagramFlowId>>,
    pending_close_count: usize,
    flow_limit: usize,
}

impl ClientTcpDatagramState {
    pub(in crate::runtime::path::tcp) fn new(flow_limit: usize, closed_flow_limit: usize) -> Self {
        Self {
            attachments: HashMap::new(),
            flows: HashMap::new(),
            closed_flows: RecentIdCache::new(closed_flow_limit),
            close_ready: Arc::new(ReadyQueue::default()),
            pending_close_count: 0,
            flow_limit: flow_limit.max(1),
        }
    }

    pub(in crate::runtime::path::tcp) fn attach(
        &mut self,
        attachment_id: u64,
        data_slots: usize,
        frames: mpsc::Sender<Result<ClientTcpDatagramInbound, RuntimeError>>,
        failure: oneshot::Sender<()>,
        max_payload: usize,
    ) -> Result<(), RuntimeError> {
        if frames.is_closed() {
            return Err(RuntimeError::ReliablePathSessionClosed);
        }
        if self.attachments.contains_key(&attachment_id) {
            return Err(RuntimeError::Protocol("duplicate TCP datagram attachment"));
        }
        if self.attachments.len() >= self.flow_limit {
            return Err(RuntimeError::Datagram(
                crate::mux::datagram::DatagramError::FlowLimitExceeded {
                    limit: self.flow_limit,
                },
            ));
        }
        self.attachments.insert(
            attachment_id,
            ClientTcpDatagramAttachmentRoute {
                // Match the native receive buffer at the server. An
                // oversized peer DATA frame gets no logical slot or ACK.
                inbox: InputInbox::new(data_slots, max_payload.min(u16::MAX as usize)),
                feedback: Arc::new(tokio::sync::Semaphore::new(
                    frames.max_capacity().saturating_sub(data_slots).max(1),
                )),
                frames,
                failure: Some(failure),
            },
        );
        Ok(())
    }

    pub(in crate::runtime::path::tcp) fn validate_open_flow(
        &self,
        attachment_id: u64,
        flow_id: DatagramFlowId,
        target: &TargetAddr,
    ) -> Result<bool, RuntimeError> {
        if !self.attachments.contains_key(&attachment_id) {
            return Err(RuntimeError::ReliablePathSessionClosed);
        }
        if let Some(flow) = self.flows.get(&flow_id) {
            if flow.pending_close.is_some() {
                return Err(RuntimeError::ReliablePathSessionClosed);
            }
            return if flow.attachment_id == attachment_id && flow.target == *target {
                Ok(false)
            } else {
                Err(RuntimeError::Protocol("TCP datagram flow owner changed"))
            };
        }
        if self.flows.len() >= self.flow_limit {
            return Err(RuntimeError::Datagram(
                crate::mux::datagram::DatagramError::FlowLimitExceeded {
                    limit: self.flow_limit,
                },
            ));
        }
        Ok(true)
    }

    pub(in crate::runtime::path::tcp) fn commit_open_flow(
        &mut self,
        attachment_id: u64,
        flow_id: DatagramFlowId,
        target: TargetAddr,
    ) {
        self.flows.insert(
            flow_id,
            ClientTcpDatagramFlowRoute {
                attachment_id,
                target,
                pending_close: None,
            },
        );
    }

    pub(in crate::runtime::path::tcp) fn validate_outbound(
        &self,
        attachment_id: u64,
        frame: &Frame,
    ) -> Result<(), RuntimeError> {
        let flow_id = match frame {
            Frame::DatagramData { flow_id, .. }
            | Frame::DatagramFeedback { flow_id, .. }
            | Frame::DatagramClose { flow_id } => *flow_id,
            _ => {
                return Err(RuntimeError::Protocol(
                    "TCP datagram attachment received a non-datagram frame",
                ));
            }
        };
        match self.flows.get(&flow_id) {
            Some(flow) if flow.attachment_id == attachment_id && flow.pending_close.is_none() => {
                Ok(())
            }
            _ => Err(RuntimeError::ReliablePathSessionClosed),
        }
    }

    pub(in crate::runtime::path::tcp) fn commit_close_flow(&mut self, flow_id: DatagramFlowId) {
        if let Some(flow) = self.flows.remove(&flow_id)
            && flow.pending_close.is_some()
        {
            self.pending_close_count -= 1;
        }
        self.closed_flows.insert(flow_id);
    }

    /// Closing routes retain their existing flow slot until the bounded inbox
    /// accepts the terminal event. Only capacity/closure wakes are polled; this
    /// never waits inside the shared carrier's ordinary input handler.
    pub(in crate::runtime::path::tcp) fn poll_closes(&mut self, cx: &mut Context<'_>) -> Poll<()> {
        // Maintain this count at route mutation, avoiding readiness locking or
        // a flow scan on every healthy carrier event when no close is waiting.
        if self.pending_close_count == 0 {
            return Poll::Pending;
        }
        self.close_ready.register(cx.waker());
        // A cooperative channel wait may self-wake while returning Pending.
        // Poll only the ready set present on entry, so it cannot monopolize a
        // carrier turn by immediately reentering its own freshly queued key.
        let ready_count = self.close_ready.len();
        for _ in 0..ready_count {
            let Some(key) = self.close_ready.pop() else {
                break;
            };
            let flow_id = key.key();
            let Some(flow) = self.flows.get_mut(&flow_id) else {
                continue;
            };
            let Some(close) = &mut flow.pending_close else {
                continue;
            };
            if !close.ready.matches(&key) {
                continue;
            }
            let waker = Waker::from(key);
            let mut child = Context::from_waker(&waker);
            if let Poll::Ready(sent) = close.send.as_mut().poll(&mut child) {
                let attachment_id = flow.attachment_id;
                if sent {
                    self.commit_close_flow(flow_id);
                } else {
                    // The entire attachment receiver is gone, so every route
                    // belonging to that receiver has lost its consumer.
                    self.remove_attachment(attachment_id);
                }
                return Poll::Ready(());
            }
        }
        Poll::Pending
    }

    /// Preserve already-observed terminal delivery while a native write waits.
    /// The operation stays pinned across wakes; no partial write is canceled.
    pub(in crate::runtime::path::tcp) async fn drive_closes_until<F: Future>(
        &mut self,
        operation: F,
    ) -> F::Output {
        tokio::pin!(operation);
        loop {
            tokio::select! {
                biased;
                result = &mut operation => return result,
                _ = std::future::poll_fn(|cx| self.poll_closes(cx)) => {}
            }
        }
    }

    pub(in crate::runtime::path::tcp) fn route_inbound(
        &mut self,
        frame: ReceivedPathFrame,
    ) -> Result<(), RuntimeError> {
        // Includes time spent in physical inboxes, deferred interlocks and the
        // caller's initial pending-open cleanup await. Expiry grants no ACK.
        if matches!(&frame, ReceivedPathFrame::Datagram(data) if data.expires_at <= tokio::time::Instant::now())
        {
            return Ok(());
        }
        let (flow_id, terminal) = match &frame {
            ReceivedPathFrame::Datagram(data) => (data.flow_id, false),
            ReceivedPathFrame::Frame(Frame::DatagramFeedback { flow_id, .. }) => (*flow_id, false),
            ReceivedPathFrame::Frame(Frame::DatagramClose { flow_id }) => (*flow_id, true),
            _ => {
                return Err(RuntimeError::Protocol(
                    "TCP datagram router requires decoded DATA lifetime or datagram control",
                ));
            }
        };
        let Some(route) = self.flows.get(&flow_id) else {
            return if self.closed_flows.contains(&flow_id) {
                Ok(())
            } else {
                Err(RuntimeError::Protocol("unknown TCP datagram flow"))
            };
        };
        if route.pending_close.is_some() {
            // Terminal authority is already known; neither duplicate closes
            // nor late input may create work behind this exact close.
            return Ok(());
        }
        let attachment_id = route.attachment_id;
        let Some(attachment) = self.attachments.get(&attachment_id) else {
            return Err(RuntimeError::Protocol(
                "TCP datagram flow lost its attachment",
            ));
        };
        let closed = match attachment.frames.try_reserve() {
            Ok(permit) => {
                let received_at = tokio::time::Instant::now();
                match frame {
                    ReceivedPathFrame::Datagram(data) => {
                        // Exact route and concrete bounded destination precede
                        // source credit refund. Retained logical DATA continues
                        // consuming this same attachment's Q after mpsc dequeue.
                        attachment.inbox.handoff_reserved(data, permit, |data| {
                            Ok(ClientTcpDatagramInbound {
                                feedback_slot: None,
                                frame: ReceivedPathFrame::Datagram(data),
                                received_at,
                            })
                        });
                    }
                    frame => {
                        // Only revocable positive feedback consumes metadata
                        // credit. A close has its own existing flow admission
                        // and, if the mailbox is full, its own capacity wake.
                        let feedback_slot = if terminal {
                            None
                        } else {
                            let Ok(slot) = attachment.feedback.clone().try_acquire_owned() else {
                                return Ok(());
                            };
                            Some(slot)
                        };
                        permit.send(Ok(ClientTcpDatagramInbound {
                            frame,
                            received_at,
                            feedback_slot,
                        }));
                    }
                }
                false
            }
            Err(mpsc::error::TrySendError::Full(_)) if terminal => {
                let frames = attachment.frames.clone();
                let received_at = tokio::time::Instant::now();
                let close = PendingDatagramClose {
                    ready: self.close_ready.insert(flow_id),
                    send: Box::pin(async move {
                        frames
                            .send(Ok(ClientTcpDatagramInbound {
                                frame,
                                received_at,
                                feedback_slot: None,
                            }))
                            .await
                            .is_ok()
                    }),
                };
                self.flows
                    .get_mut(&flow_id)
                    .expect("exact closing route")
                    .pending_close = Some(Box::new(close));
                self.pending_close_count += 1;
                // Keep this slot charged. Custody has not yet reached the
                // receiver, so removing the route here would lose its wake.
                return Ok(());
            }
            Err(mpsc::error::TrySendError::Full(_)) => false,
            Err(mpsc::error::TrySendError::Closed(_)) => true,
        };
        if closed {
            self.remove_attachment(attachment_id);
            return Ok(());
        }
        if terminal {
            self.commit_close_flow(flow_id);
        }
        Ok(())
    }

    pub(in crate::runtime::path::tcp) fn attachment_flow_ids(
        &self,
        attachment_id: u64,
    ) -> Vec<DatagramFlowId> {
        self.flows
            .iter()
            .filter_map(|(flow_id, flow)| (flow.attachment_id == attachment_id).then_some(*flow_id))
            .collect()
    }

    pub(in crate::runtime::path::tcp) fn flow_ids(&self) -> Vec<DatagramFlowId> {
        self.flows.keys().copied().collect()
    }

    pub(in crate::runtime::path::tcp) fn is_empty(&self) -> bool {
        self.attachments.is_empty() && self.flows.is_empty()
    }

    pub(in crate::runtime::path::tcp) fn remove_attachment(&mut self, attachment_id: u64) {
        self.attachments.remove(&attachment_id);
        let flow_ids = self.attachment_flow_ids(attachment_id);
        for flow_id in flow_ids {
            self.commit_close_flow(flow_id);
        }
    }

    pub(in crate::runtime::path::tcp) fn clear(&mut self) {
        self.flows.clear();
        self.pending_close_count = 0;
        for (_, mut attachment) in self.attachments.drain() {
            if let Some(failure) = attachment.failure.take() {
                let _ = failure.send(());
            }
        }
    }
}

#[cfg(test)]
#[path = "tests_datagram.rs"]
mod tests;

async fn send_datagram_frame_with_outcome(
    commands: &ReliablePathCommandSender,
    attachment_id: u64,
    frame: Frame,
    write_deadline: tokio::time::Instant,
    expires_at: Option<tokio::time::Instant>,
) -> Result<(), ClientTcpDatagramWriteError> {
    let (response_tx, response_rx) = oneshot::channel();
    if write_deadline <= tokio::time::Instant::now() {
        return Err(ClientTcpDatagramWriteError::NotAdmitted(
            RuntimeError::PathOpenTimedOut,
        ));
    }
    match commands.try_send_datagram_frame(
        attachment_id,
        frame,
        write_deadline,
        expires_at,
        response_tx,
    ) {
        Ok(()) => {}
        Err(mpsc::error::TrySendError::Closed(_)) => {
            return Err(ClientTcpDatagramWriteError::NotAdmitted(
                RuntimeError::ReliablePathSessionClosed,
            ));
        }
        Err(mpsc::error::TrySendError::Full((frame, response_tx))) => {
            tokio::select! {
                biased;
                result = commands.send_datagram_frame(
                    attachment_id,
                    frame,
                    write_deadline,
                    expires_at,
                    response_tx,
                ) => result.map_err(|_| ClientTcpDatagramWriteError::NotAdmitted(RuntimeError::ReliablePathSessionClosed))?,
                _ = tokio::time::sleep_until(write_deadline) => {
                    return Err(ClientTcpDatagramWriteError::NotAdmitted(RuntimeError::PathOpenTimedOut));
                }
            }
        }
    }
    tokio::select! {
        biased;
        response = response_rx => {
            // The current writer replies Err only before its first write. Write/flush
            // errors drop the sender instead, and therefore remain uncertain here.
            response.map_err(|_| ClientTcpDatagramWriteError::EmissionUncertain(
                RuntimeError::ReliablePathSessionClosed,
            ))?.map_err(ClientTcpDatagramWriteError::NotAdmitted)
        }
        _ = tokio::time::sleep_until(write_deadline) => {
            Err(ClientTcpDatagramWriteError::EmissionUncertain(RuntimeError::PathOpenTimedOut))
        }
    }
}
