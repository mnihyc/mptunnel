//! Fixed carrier-owned receipt driver and bounded positive request feedback.
//!
//! Remove a flow's entire collection at its membership boundary. No cancelled
//! node or late result can survive close and become a same-ID replacement's ACK.

use super::{
    AcceptedServerDatagramFlow, ServerDatagramPendingAdmission, ServerDatagramRequest,
    ServerDatagramSendOutcome,
};
use crate::protocol::codec::{CodecLimits, FRAME_HEADER_LEN};
use crate::protocol::{DatagramFlowId, DatagramId, OffsetRange};
use crate::runtime::error::RuntimeError;
use futures::{Stream, stream::FuturesUnordered};
use std::{
    collections::{BTreeMap, BTreeSet},
    future::Future,
    mem::size_of,
    ops::Bound,
    pin::Pin,
    sync::{Arc, Mutex},
    task::{Context, Poll},
};
use tokio::sync::Notify;

pub(super) struct ServerDatagramAdmissionCompletion {
    pub(super) flow_id: DatagramFlowId,
    pub(super) received: Vec<OffsetRange>,
    pub(super) result: Result<ServerDatagramSendOutcome, RuntimeError>,
}

// DATAGRAM_FEEDBACK encodes u64 flow, u16 count, then two u64 values per range.
// Match all encoder limits, including narrow custom frames and the wire count.
fn feedback_range_limit(limits: CodecLimits) -> usize {
    let fixed = FRAME_HEADER_LEN + size_of::<u64>() + size_of::<u16>();
    let range_bytes = 2 * size_of::<u64>();
    limits
        .max_ack_ranges
        .min(usize::from(u16::MAX))
        .min(limits.max_frame_bytes.saturating_sub(fixed) / range_bytes)
}

#[derive(Default)]
struct Feedback {
    ranges: BTreeMap<u64, u64>,
    terminal: Option<Result<ServerDatagramSendOutcome, RuntimeError>>,
}

impl Feedback {
    fn accept(&mut self, id: DatagramId, limit: usize) -> Result<(), RuntimeError> {
        let mut start = id.0;
        let mut end = start
            .checked_add(1)
            .ok_or(RuntimeError::Protocol("datagram feedback range overflow"))?;
        if let Some((&lower, &upper)) = self.ranges.range(..=start).next_back()
            && upper >= start
        {
            start = lower;
            end = end.max(upper);
            self.ranges.remove(&lower);
        }
        while let Some((&lower, &upper)) = self.ranges.range(start..).next() {
            if lower > end {
                break;
            }
            end = end.max(upper);
            self.ranges.remove(&lower);
        }
        self.ranges.insert(start, end);
        // Forget only positive evidence. Never cover a missing ID to reduce
        // range count. This is bounded feedback loss, not target data loss.
        while self.ranges.len() > limit {
            self.ranges.pop_first();
        }
        Ok(())
    }
}

#[derive(Default)]
struct DriverState {
    pending: PendingAdmissions,
    feedback: BTreeMap<DatagramFlowId, Feedback>,
    ready: BTreeSet<DatagramFlowId>,
    last_feedback: Option<DatagramFlowId>,
    closed: bool,
    failed: bool,
    max_ranges: usize,
}

impl DriverState {
    fn apply(&mut self, completion: RawAdmissionCompletion) -> Option<FuturesUnordered<Pending>> {
        let RawAdmissionCompletion {
            flow_id,
            datagram_id,
            result,
        } = completion;
        let feedback = self.feedback.get_mut(&flow_id)?;
        if feedback.terminal.is_some() {
            return None;
        }
        let mut retired = None;
        match result {
            Ok(ServerDatagramSendOutcome::Accepted) => {
                if let Err(error) = feedback.accept(datagram_id, self.max_ranges) {
                    feedback.terminal = Some(Err(error));
                    feedback.ranges.clear();
                    retired = self.pending.flows.remove(&flow_id);
                }
                self.ready.insert(flow_id);
            }
            Ok(ServerDatagramSendOutcome::Retired | ServerDatagramSendOutcome::Full) => {}
            terminal => {
                // First exact terminal completion supersedes all pending ACKs
                // and cancels sibling receipts. Keep flow membership charged
                // until the carrier consumes the terminal event.
                feedback.ranges.clear();
                feedback.terminal = Some(terminal);
                retired = self.pending.flows.remove(&flow_id);
                self.ready.insert(flow_id);
            }
        }
        retired
    }

    fn take_ready(&mut self) -> Result<Option<ServerDatagramAdmissionCompletion>, RuntimeError> {
        if self.failed {
            return Err(RuntimeError::Protocol(
                "server datagram completion driver stopped",
            ));
        }
        let after = self.last_feedback.map_or(Bound::Unbounded, Bound::Excluded);
        let flow_id = self
            .ready
            .range((after, Bound::Unbounded))
            .next()
            .copied()
            .or_else(|| self.ready.first().copied());
        let Some(flow_id) = flow_id else {
            return Ok(None);
        };
        self.ready.remove(&flow_id);
        self.last_feedback = Some(flow_id);
        let feedback = self
            .feedback
            .get_mut(&flow_id)
            .expect("ready feedback owner");
        let received = std::mem::take(&mut feedback.ranges)
            .into_iter()
            .map(|(start, end)| OffsetRange { start, end })
            .collect();
        let result = feedback
            .terminal
            .take()
            .unwrap_or(Ok(ServerDatagramSendOutcome::Accepted));
        // The main carrier applies this event synchronously before receiving
        // another membership change, then retains its one immutable wire frame.
        Ok(Some(ServerDatagramAdmissionCompletion {
            flow_id,
            received,
            result,
        }))
    }

    fn clear(&mut self) -> (PendingAdmissions, BTreeMap<DatagramFlowId, Feedback>) {
        self.closed = true;
        self.ready.clear();
        (
            std::mem::take(&mut self.pending),
            std::mem::take(&mut self.feedback),
        )
    }
}

/// Exactly one fixed child consumes request receipts while its carrier is in
/// any slow operation. It never performs target/native writes or owns payloads.
pub(super) struct ServerDatagramAdmissions {
    state: Arc<Mutex<DriverState>>,
    changed: Arc<Notify>,
    ready: Arc<Notify>,
    domain: Option<quinn::ExecutionDomain>,
    task: Option<tokio::task::JoinHandle<()>>,
}

impl Default for ServerDatagramAdmissions {
    fn default() -> Self {
        Self {
            state: Arc::new(Mutex::new(DriverState::default())),
            changed: Arc::new(Notify::new()),
            ready: Arc::new(Notify::new()),
            domain: None,
            task: None,
        }
    }
}

impl ServerDatagramAdmissions {
    pub(super) fn start(
        &mut self,
        domain: quinn::ExecutionDomain,
        limits: CodecLimits,
    ) -> Result<(), RuntimeError> {
        let max_ranges = feedback_range_limit(limits);
        if let Some(current) = &self.domain {
            return if current.same_domain(&domain)
                && self
                    .state
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner)
                    .max_ranges
                    == max_ranges
            {
                Ok(())
            } else {
                Err(RuntimeError::Protocol(
                    "datagram completion owner limits changed",
                ))
            };
        }
        if max_ranges == 0 {
            return Err(RuntimeError::Protocol(
                "datagram feedback encoder has no range capacity",
            ));
        }
        self.state
            .lock()
            .expect("datagram completion state")
            .max_ranges = max_ranges;
        let state = self.state.clone();
        let changed = self.changed.clone();
        let ready = self.ready.clone();
        // Capture cleanup before spawning: even an unpolled aborted child owns it.
        let cleanup = DriverCleanup {
            state: state.clone(),
            ready: ready.clone(),
        };
        self.task = Some(tokio::spawn(domain.wrap(async move {
            let _cleanup = cleanup;
            loop {
                // One completion is one transition. Constrained runtime polls
                // yield before another transition; no independent item cap.
                tokio::task::coop::consume_budget().await;
                let completion = std::future::poll_fn(|cx| {
                    let mut state = state.lock().expect("datagram completion state");
                    if state.closed {
                        return Poll::Ready(None);
                    }
                    match state.pending.poll_next(cx) {
                        Poll::Ready(completion) => {
                            // Membership removal and publication linearize under
                            // this same short boundary; no result escapes first.
                            let retired = state.apply(completion);
                            Poll::Ready(Some(retired))
                        }
                        Poll::Pending => Poll::Pending,
                    }
                });
                tokio::select! {
                    progressed = completion => {
                        let Some(retired) = progressed else { break; };
                        drop(retired);
                        // Never invoke notification callbacks under state lock.
                        ready.notify_one();
                    }
                    _ = changed.notified() => {}
                }
            }
        })));
        self.domain = Some(domain);
        Ok(())
    }

    #[cfg(test)]
    pub(super) fn submit(
        &self,
        flow: &AcceptedServerDatagramFlow,
        request: ServerDatagramRequest,
    ) -> Result<(), ServerDatagramSendOutcome> {
        let expires_at = tokio::time::Instant::now()
            + std::time::Duration::from_millis(u64::from(request.ttl_ms));
        self.submit_until(flow, request, expires_at)
    }

    pub(super) fn submit_until(
        &self,
        flow: &AcceptedServerDatagramFlow,
        request: ServerDatagramRequest,
        expires_at: tokio::time::Instant,
    ) -> Result<(), ServerDatagramSendOutcome> {
        let mut state = self
            .state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if self.task.is_none()
            || state.closed
            || state
                .feedback
                .get(&flow.flow_id())
                .is_some_and(|item| item.terminal.is_some())
        {
            return Err(ServerDatagramSendOutcome::Closed);
        }
        state.pending.submit_until(flow, request, expires_at)?;
        state.feedback.entry(flow.flow_id()).or_default();
        drop(state);
        self.changed.notify_one();
        Ok(())
    }

    pub(super) fn remove(&self, flow_id: DatagramFlowId) {
        let retired = {
            let mut state = self
                .state
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            let feedback = state.feedback.remove(&flow_id);
            state.ready.remove(&flow_id);
            (state.pending.flows.remove(&flow_id), feedback)
        };
        // Close caller receipt custody before returning to membership release;
        // no cancellation/destructor callback runs under the state lock.
        drop(retired);
        self.changed.notify_one();
    }

    pub(super) async fn next(&self) -> Result<ServerDatagramAdmissionCompletion, RuntimeError> {
        loop {
            let ready = self.ready.notified();
            tokio::pin!(ready);
            ready.as_mut().enable();
            if let Some(completion) = self
                .state
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .take_ready()?
            {
                return Ok(completion);
            }
            ready.await;
        }
    }

    pub(super) async fn take_ready(
        &self,
    ) -> Result<Option<ServerDatagramAdmissionCompletion>, RuntimeError> {
        self.state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .take_ready()
    }
}

impl Drop for ServerDatagramAdmissions {
    fn drop(&mut self) {
        let clear = || {
            let retired = self
                .state
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .clear();
            // The lock guard has gone before cancelling receipt/permit custody.
            drop(retired);
        };
        if let Some(domain) = &self.domain {
            domain.with_exclusive(clear);
        } else {
            clear();
        }
        self.changed.notify_one();
        if let Some(task) = self.task.take() {
            task.abort();
        }
    }
}

struct DriverCleanup {
    state: Arc<Mutex<DriverState>>,
    ready: Arc<Notify>,
}

impl Drop for DriverCleanup {
    fn drop(&mut self) {
        let retired = {
            let mut state = self
                .state
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            if !state.closed {
                state.failed = true;
            }
            state.clear()
        };
        drop(retired);
        self.ready.notify_one();
    }
}

struct RawAdmissionCompletion {
    pub(super) flow_id: DatagramFlowId,
    pub(super) datagram_id: DatagramId,
    pub(super) result: Result<ServerDatagramSendOutcome, RuntimeError>,
}

struct Pending {
    datagram_id: DatagramId,
    admission: ServerDatagramPendingAdmission,
}

impl Future for Pending {
    type Output = (DatagramId, Result<ServerDatagramSendOutcome, RuntimeError>);

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        // oneshot polling consumes Tokio's existing budget. At zero, make the
        // FuturesUnordered child immediately self-woken instead of letting its
        // deferred wake cause a scan of every remaining ready receipt.
        if !tokio::task::coop::has_budget_remaining() {
            cx.waker().wake_by_ref();
            return Poll::Pending;
        }
        let this = self.get_mut();
        Pin::new(&mut this.admission)
            .poll(cx)
            .map(|result| (this.datagram_id, result))
    }
}

#[derive(Default)]
struct PendingAdmissions {
    flows: BTreeMap<DatagramFlowId, FuturesUnordered<Pending>>,
    last_serviced: Option<DatagramFlowId>,
}

impl PendingAdmissions {
    pub(super) fn submit_until(
        &mut self,
        flow: &AcceptedServerDatagramFlow,
        request: ServerDatagramRequest,
        expires_at: tokio::time::Instant,
    ) -> Result<(), ServerDatagramSendOutcome> {
        let datagram_id = request.datagram_id;
        let admission = flow.begin_send_until(request, expires_at)?;
        // The original request permit follows this handle until the fixed
        // driver consumes it. A drained mailbox cannot create extra custody.
        self.flows.entry(flow.flow_id()).or_default().push(Pending {
            datagram_id,
            admission,
        });
        Ok(())
    }

    fn poll_next(&mut self, cx: &mut Context<'_>) -> Poll<RawAdmissionCompletion> {
        let after = self.last_serviced.map_or(Bound::Unbounded, Bound::Excluded);
        let mut ready = None;
        for (flow_id, pending) in self.flows.range_mut((after, Bound::Unbounded)) {
            if !tokio::task::coop::has_budget_remaining() {
                cx.waker().wake_by_ref();
                return Poll::Pending;
            }
            if let Poll::Ready(Some((datagram_id, result))) = Pin::new(pending).poll_next(cx) {
                ready = Some((*flow_id, datagram_id, result));
                break;
            }
        }
        if ready.is_none()
            && let Some(last) = self.last_serviced
        {
            for (flow_id, pending) in self.flows.range_mut(..=last) {
                if !tokio::task::coop::has_budget_remaining() {
                    cx.waker().wake_by_ref();
                    return Poll::Pending;
                }
                if let Poll::Ready(Some((datagram_id, result))) = Pin::new(pending).poll_next(cx) {
                    ready = Some((*flow_id, datagram_id, result));
                    break;
                }
            }
        }
        let Some((flow_id, datagram_id, result)) = ready else {
            return Poll::Pending;
        };
        if self
            .flows
            .get(&flow_id)
            .is_some_and(FuturesUnordered::is_empty)
        {
            self.flows.remove(&flow_id);
        }
        self.last_serviced = Some(flow_id);
        Poll::Ready(RawAdmissionCompletion {
            flow_id,
            datagram_id,
            result,
        })
    }
}

#[cfg(test)]
pub(super) mod tests {
    use super::*;
    use crate::runtime::path::{
        ServerDatagramOpenError, ServerDatagramOpenRequest, ServerDatagramPortBackend,
        ServerDatagramWorkerMessage,
    };
    use std::sync::Arc;
    use tokio::sync::{Semaphore, mpsc};

    // A held real admission receipt, not a claimed kernel-send backpressure
    // fixture. Carrier tests prove progress while this exact receipt is pending.
    pub(in crate::runtime::path) struct HeldDatagramBackend {
        requests: mpsc::Sender<ServerDatagramWorkerMessage>,
        slots: Arc<Semaphore>,
    }

    impl HeldDatagramBackend {
        #[cfg(any(target_os = "linux", target_os = "android"))]
        pub(in crate::runtime::path) fn available_request_slots(&self) -> usize {
            self.slots.available_permits()
        }

        pub(in crate::runtime::path) fn new()
        -> (Arc<Self>, mpsc::Receiver<ServerDatagramWorkerMessage>) {
            let (requests, receiver) = mpsc::channel(2);
            (
                Arc::new(Self {
                    requests,
                    slots: Arc::new(Semaphore::new(2 + 1)),
                }),
                receiver,
            )
        }
    }

    impl ServerDatagramPortBackend for HeldDatagramBackend {
        fn open<'a>(
            &'a self,
            request: ServerDatagramOpenRequest,
        ) -> Pin<
            Box<
                dyn Future<Output = Result<AcceptedServerDatagramFlow, ServerDatagramOpenError>>
                    + Send
                    + 'a,
            >,
        > {
            Box::pin(async move {
                Ok(request.carrier.accept_for_test(
                    request.flow_id,
                    self.requests.clone(),
                    self.slots.clone(),
                ))
            })
        }
    }

    fn accepted_flow_fixture(
        flow_id: DatagramFlowId,
        requests: mpsc::Sender<ServerDatagramWorkerMessage>,
        slots: Arc<Semaphore>,
        commands: crate::runtime::path::commands::ReliablePathCommandSender,
    ) -> AcceptedServerDatagramFlow {
        let owner =
            Arc::new(crate::runtime::stream::ServerReliableStreamRegistry::new(8)).path_port();
        let registration = owner.register_test_carrier_path(
            crate::protocol::SessionId(1),
            crate::protocol::UnderlayProtocol::Tcp,
            crate::protocol::PathId(1),
            crate::runtime::path::ServerLocalPathProperties::default(),
        );
        // accept_for_test retains this real registration with the accepted
        // attachment and obtains its actual session domain/retirement watch.
        owner
            .datagram_carrier_for_test(&registration, commands)
            .accept_for_test(flow_id, requests, slots)
    }

    #[tokio::test]
    async fn admission_collections_retain_completion_leases_and_eagerly_cancel_membership() {
        use crate::runtime::path::commands::reliable_path_command_channels;
        let (requests, mut worker) = mpsc::channel(2);
        let slots = Arc::new(Semaphore::new(2 + 1));
        let (commands, _commands_rx) = reliable_path_command_channels(2);
        let flow = accepted_flow_fixture(DatagramFlowId(1), requests, slots.clone(), commands);
        let request = |id| ServerDatagramRequest {
            datagram_id: DatagramId(id),
            ttl_ms: 30_000,
            payload: bytes::Bytes::from_static(b"held"),
        };
        let mut owner = ServerDatagramAdmissions::default();
        owner
            .start(quinn::ExecutionDomain::default(), CodecLimits::default())
            .unwrap();
        owner.submit(&flow, request(0)).unwrap();
        let ServerDatagramWorkerMessage::Request {
            admission: first,
            request_lease: first_work,
            ..
        } = worker.recv().await.unwrap()
        else {
            panic!("first request");
        };
        owner.submit(&flow, request(1)).unwrap();
        let ServerDatagramWorkerMessage::Request {
            admission: second,
            request_lease: second_work,
            ..
        } = worker.recv().await.unwrap()
        else {
            panic!("second request");
        };
        owner.submit(&flow, request(2)).unwrap();
        assert_eq!(
            owner.submit(&flow, request(3)),
            Err(ServerDatagramSendOutcome::Full)
        );
        first.send(Ok(ServerDatagramSendOutcome::Accepted)).unwrap();
        drop(first_work);
        assert_eq!(
            slots.available_permits(),
            0,
            "completed unpolled child retains the original lease"
        );
        let completion = owner.next().await.unwrap();
        assert_eq!(completion.received, vec![OffsetRange { start: 0, end: 1 }]);
        assert_eq!(
            completion.result.unwrap(),
            ServerDatagramSendOutcome::Accepted
        );
        assert_eq!(slots.available_permits(), 1);
        owner.remove(flow.flow_id());
        assert!(
            owner.state.lock().unwrap().pending.flows.is_empty(),
            "close eagerly removes nodes, not only result visibility"
        );
        assert!(second.is_closed());
        drop(second);
        drop(second_work);
        let ServerDatagramWorkerMessage::Request {
            admission,
            request_lease,
            ..
        } = worker.recv().await.unwrap()
        else {
            panic!("third request");
        };
        assert!(admission.is_closed());
        drop(admission);
        drop(request_lease);
        assert_eq!(slots.available_permits(), 3);
        assert!(owner.take_ready().await.unwrap().is_none());
        owner.submit(&flow, request(9)).unwrap();
        let ServerDatagramWorkerMessage::Request {
            admission,
            request_lease,
            ..
        } = worker.recv().await.unwrap()
        else {
            panic!("replacement request");
        };
        let mut next = Box::pin(owner.next());
        assert!(futures::poll!(&mut next).is_pending());
        admission
            .send(Ok(ServerDatagramSendOutcome::Accepted))
            .unwrap();
        drop(request_lease);
        let completion = next.await.unwrap();
        assert_eq!(
            completion.received,
            vec![OffsetRange { start: 9, end: 10 }],
            "same-ID replacement sees no stale admission"
        );
        assert_eq!(slots.available_permits(), 3);
    }

    #[tokio::test]
    async fn original_decoder_deadline_is_retained_through_worker_request_custody() {
        let (flow, mut worker, slots) = test_flow(791);
        let mut pending = PendingAdmissions::default();
        let expired = tokio::time::Instant::now() - std::time::Duration::from_secs(1);
        assert!(matches!(
            pending.submit_until(&flow, request(1), expired),
            Err(ServerDatagramSendOutcome::Full)
        ));
        assert_eq!(slots.available_permits(), 3);
        assert!(
            worker.try_recv().is_err(),
            "expired-before-admission cannot enter worker or create positive feedback"
        );
        let original = tokio::time::Instant::now() + std::time::Duration::from_secs(1);
        pending.submit_until(&flow, request(2), original).unwrap();
        let ServerDatagramWorkerMessage::Request {
            expires_at,
            admission,
            request_lease,
            ..
        } = worker.recv().await.unwrap()
        else {
            panic!("target request");
        };
        assert_eq!(
            expires_at, original,
            "30-second wire TTL must not replace the original one-second remainder"
        );
        drop(pending);
        assert!(admission.is_closed());
        assert_eq!(
            slots.available_permits(),
            2,
            "worker custody still holds the exact existing lease"
        );
        drop((admission, request_lease));
        assert_eq!(slots.available_permits(), 3);
    }

    fn test_flow(
        id: u64,
    ) -> (
        AcceptedServerDatagramFlow,
        mpsc::Receiver<ServerDatagramWorkerMessage>,
        Arc<Semaphore>,
    ) {
        use crate::runtime::path::commands::reliable_path_command_channels;
        let (requests, worker) = mpsc::channel(2);
        let slots = Arc::new(Semaphore::new(2 + 1));
        let (commands, _commands_rx) = reliable_path_command_channels(2);
        let flow = accepted_flow_fixture(DatagramFlowId(id), requests, slots.clone(), commands);
        (flow, worker, slots)
    }

    fn request(id: u64) -> ServerDatagramRequest {
        ServerDatagramRequest {
            datagram_id: DatagramId(id),
            ttl_ms: 30_000,
            payload: bytes::Bytes::from_static(b"request"),
        }
    }

    fn accepted(flow: u64, id: u64) -> RawAdmissionCompletion {
        RawAdmissionCompletion {
            flow_id: DatagramFlowId(flow),
            datagram_id: DatagramId(id),
            result: Ok(ServerDatagramSendOutcome::Accepted),
        }
    }

    #[test]
    fn feedback_union_forgets_only_oldest_positive_ranges_and_rejects_max_id() {
        let mut feedback = Feedback::default();
        for id in [0, 4, 8] {
            feedback.accept(DatagramId(id), 2).unwrap();
        }
        assert_eq!(feedback.ranges, BTreeMap::from([(4, 5), (8, 9)]));
        feedback.accept(DatagramId(5), 2).unwrap();
        feedback.accept(DatagramId(7), 2).unwrap();
        assert_eq!(
            feedback.ranges,
            BTreeMap::from([(4, 6), (7, 9)]),
            "missing 6 is never ACKed"
        );
        feedback.accept(DatagramId(6), 2).unwrap();
        feedback.accept(DatagramId(8), 2).unwrap();
        assert_eq!(feedback.ranges, BTreeMap::from([(4, 9)]));
        let before = feedback.ranges.clone();
        assert!(feedback.accept(DatagramId(u64::MAX), 2).is_err());
        assert_eq!(
            feedback.ranges, before,
            "overflow cannot synthesize a range"
        );
        feedback.accept(DatagramId(u64::MAX - 1), 2).unwrap();
        assert_eq!(feedback.ranges.get(&(u64::MAX - 1)), Some(&u64::MAX));
    }

    #[test]
    fn feedback_range_bound_matches_all_actual_encoder_limits() {
        use crate::protocol::{Frame, codec::encode_frame};
        let fixed = FRAME_HEADER_LEN + 8 + 2;
        let limits = CodecLimits {
            max_ack_ranges: 9,
            max_frame_bytes: fixed + 2 * 16,
            ..CodecLimits::default()
        };
        assert_eq!(feedback_range_limit(limits), 2);
        let mut feedback = Feedback::default();
        for id in [0, 2, 4] {
            feedback
                .accept(DatagramId(id), feedback_range_limit(limits))
                .unwrap();
        }
        let received = feedback
            .ranges
            .into_iter()
            .map(|(start, end)| OffsetRange { start, end })
            .collect();
        let encoded = encode_frame(
            &Frame::DatagramFeedback {
                flow_id: DatagramFlowId(1),
                received,
            },
            limits,
        )
        .unwrap();
        assert_eq!(encoded.len(), limits.max_frame_bytes);
        assert!(
            encode_frame(
                &Frame::DatagramFeedback {
                    flow_id: DatagramFlowId(1),
                    received: vec![
                        OffsetRange { start: 0, end: 1 },
                        OffsetRange { start: 2, end: 3 },
                        OffsetRange { start: 4, end: 5 },
                    ]
                },
                limits
            )
            .is_err(),
            "one additional sparse range exceeds the actual wire frame"
        );
        assert_eq!(
            feedback_range_limit(CodecLimits {
                max_ack_ranges: 1,
                ..limits
            }),
            1
        );
        assert_eq!(
            feedback_range_limit(CodecLimits {
                max_ack_ranges: usize::MAX,
                max_frame_bytes: usize::MAX,
                ..limits
            }),
            usize::from(u16::MAX)
        );
        assert_eq!(
            feedback_range_limit(CodecLimits {
                max_frame_bytes: fixed + 15,
                ..limits
            }),
            0
        );
    }

    #[test]
    fn feedback_snapshot_successor_fairness_and_close_are_bounded() {
        let mut state = DriverState {
            max_ranges: 2,
            ..DriverState::default()
        };
        for flow in [1, 2] {
            state.feedback.entry(DatagramFlowId(flow)).or_default();
        }
        for (flow, id) in [(1, 0), (1, 2), (2, 10)] {
            state.apply(accepted(flow, id));
        }
        let snapshot = state.take_ready().unwrap().unwrap();
        assert_eq!(snapshot.flow_id, DatagramFlowId(1));
        assert_eq!(
            snapshot.received,
            vec![
                OffsetRange { start: 0, end: 1 },
                OffsetRange { start: 2, end: 3 }
            ]
        );
        for id in [4, 6, 8] {
            state.apply(accepted(1, id));
        }
        assert_eq!(
            state.feedback[&DatagramFlowId(1)].ranges,
            BTreeMap::from([(6, 7), (8, 9)])
        );
        assert_eq!(
            snapshot.received.len(),
            2,
            "one immutable native-writer snapshot"
        );
        assert_eq!(
            state.take_ready().unwrap().unwrap().flow_id,
            DatagramFlowId(2),
            "hot flow cannot monopolize ready-feedback selection"
        );
        state.apply(RawAdmissionCompletion {
            flow_id: DatagramFlowId(1),
            datagram_id: DatagramId(9),
            result: Ok(ServerDatagramSendOutcome::Closed),
        });
        state.apply(accepted(1, 10));
        assert!(state.feedback[&DatagramFlowId(1)].ranges.is_empty());
        assert_eq!(
            state.feedback.len(),
            2,
            "closing membership stays charged until selected"
        );
        let close = state.take_ready().unwrap().unwrap();
        assert!(
            close.received.is_empty(),
            "Close supersedes unsent successor ACKs"
        );
        assert_eq!(close.result.unwrap(), ServerDatagramSendOutcome::Closed);
        assert!(state.take_ready().unwrap().is_none());
        // A selected snapshot is already owned by the sole writer. It cannot be
        // revoked halfway through a protected frame, and precedes this Close.
        assert_eq!(snapshot.received[0], OffsetRange { start: 0, end: 1 });
    }

    #[tokio::test]
    async fn completion_driver_releases_all_leases_without_carrier_poll_and_yields_domain() {
        tokio::time::timeout(std::time::Duration::from_secs(5), async {
            let (flow, mut worker, slots) = test_flow(10);
            let domain = quinn::ExecutionDomain::default();
            let mut owner = ServerDatagramAdmissions::default();
            owner.start(domain.clone(), CodecLimits::default()).unwrap();
            let mut held = Vec::new();
            for id in 0..3 {
                owner.submit(&flow, request(id)).unwrap();
                held.push(worker.recv().await.unwrap());
            }
            assert_eq!(slots.available_permits(), 0);
            // Child polls under the same execution domain. Pending releases that
            // domain, so another member can service unrelated work before any receipt.
            domain
                .wrap(async {
                    tokio::task::yield_now().await;
                })
                .await;
            assert!(
                owner.take_ready().await.unwrap().is_none(),
                "no pre-admission ACK"
            );
            for work in held {
                let ServerDatagramWorkerMessage::Request {
                    admission,
                    request_lease,
                    ..
                } = work
                else {
                    panic!("request");
                };
                admission
                    .send(Ok(ServerDatagramSendOutcome::Accepted))
                    .unwrap();
                drop(request_lease);
            }
            // Deliberately never poll owner.next/take_ready while waiting. The
            // actual task waker must resume child receipt polling on its own.
            domain
                .wrap(async {
                    while slots.available_permits() != 3 {
                        tokio::task::yield_now().await;
                    }
                })
                .await;
            let completion = owner.take_ready().await.unwrap().unwrap();
            assert_eq!(completion.received, vec![OffsetRange { start: 0, end: 3 }]);
            assert!(owner.state.lock().unwrap().pending.flows.is_empty());
            assert!(!owner.task.as_ref().unwrap().is_finished());
        })
        .await
        .expect("independent completion/domain progress watchdog");
    }

    #[tokio::test]
    async fn completion_owner_drop_cancels_receipts_synchronously_but_not_worker_lease() {
        let (flow, mut worker, slots) = test_flow(11);
        let mut owner = ServerDatagramAdmissions::default();
        owner
            .start(quinn::ExecutionDomain::default(), CodecLimits::default())
            .unwrap();
        owner.submit(&flow, request(0)).unwrap();
        let ServerDatagramWorkerMessage::Request {
            admission,
            request_lease,
            ..
        } = worker.recv().await.unwrap()
        else {
            panic!("request");
        };
        owner.submit(&flow, request(1)).unwrap();
        drop(owner);
        assert!(
            admission.is_closed(),
            "owner Drop cancels before scheduling child abort"
        );
        assert_eq!(
            slots.available_permits(),
            1,
            "queued and active work retain original leases"
        );
        assert!(
            admission
                .send(Ok(ServerDatagramSendOutcome::Accepted))
                .is_err()
        );
        drop(request_lease);
        let ServerDatagramWorkerMessage::Request {
            admission,
            request_lease,
            ..
        } = worker.try_recv().unwrap()
        else {
            panic!("queued request");
        };
        assert!(
            admission.is_closed(),
            "queued work sees cancellation before target start"
        );
        assert_eq!(slots.available_permits(), 2);
        drop(request_lease);
        assert_eq!(slots.available_permits(), 3);
    }

    #[tokio::test]
    async fn unexpected_driver_abort_cancels_receipts_and_wakes_typed_failure() {
        tokio::time::timeout(std::time::Duration::from_secs(5), async {
            let (flow, mut worker, slots) = test_flow(12);
            let mut owner = ServerDatagramAdmissions::default();
            owner
                .start(quinn::ExecutionDomain::default(), CodecLimits::default())
                .unwrap();
            owner.submit(&flow, request(0)).unwrap();
            let ServerDatagramWorkerMessage::Request {
                admission,
                request_lease,
                ..
            } = worker.recv().await.unwrap()
            else {
                panic!("request");
            };
            owner.task.as_ref().unwrap().abort();
            assert!(matches!(
                owner.next().await,
                Err(RuntimeError::Protocol(
                    "server datagram completion driver stopped"
                ))
            ));
            assert!(admission.is_closed());
            assert_eq!(slots.available_permits(), 2);
            drop(request_lease);
            assert_eq!(slots.available_permits(), 3);
        })
        .await
        .expect("aborted fixed driver cleanup watchdog");
    }

    #[tokio::test]
    async fn poisoned_driver_state_fails_and_releases_custody_without_double_panic() {
        tokio::time::timeout(std::time::Duration::from_secs(5), async {
            let (flow, mut worker, slots) = test_flow(13);
            let mut owner = ServerDatagramAdmissions::default();
            owner
                .start(quinn::ExecutionDomain::default(), CodecLimits::default())
                .unwrap();
            owner.submit(&flow, request(0)).unwrap();
            let ServerDatagramWorkerMessage::Request {
                admission,
                request_lease,
                ..
            } = worker.recv().await.unwrap()
            else {
                panic!("request");
            };
            let state = owner.state.clone();
            let poison = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                let _guard = state.lock().unwrap();
                panic!("deliberate completion-state poison");
            }));
            assert!(poison.is_err());
            assert!(matches!(
                owner.next().await,
                Err(RuntimeError::Protocol(
                    "server datagram completion driver stopped"
                ))
            ));
            assert!(admission.is_closed());
            drop(request_lease);
            assert_eq!(slots.available_permits(), 3);
            drop(owner);
        })
        .await
        .expect("poisoned state cleanup watchdog");
    }

    #[tokio::test]
    async fn pending_flow_does_not_block_other_completion_or_retirement() {
        tokio::time::timeout(std::time::Duration::from_secs(5), async {
            let (slow, mut slow_worker, slow_slots) = test_flow(20);
            let (fast, mut fast_worker, fast_slots) = test_flow(21);
            let mut owner = ServerDatagramAdmissions::default();
            owner
                .start(quinn::ExecutionDomain::default(), CodecLimits::default())
                .unwrap();
            owner.submit(&slow, request(0)).unwrap();
            let ServerDatagramWorkerMessage::Request {
                admission: slow_admission,
                request_lease: slow_work,
                ..
            } = slow_worker.recv().await.unwrap()
            else {
                panic!("slow request");
            };
            owner.submit(&fast, request(7)).unwrap();
            let ServerDatagramWorkerMessage::Request {
                admission,
                request_lease,
                ..
            } = fast_worker.recv().await.unwrap()
            else {
                panic!("fast request");
            };
            // Park the driver on both pending children before publishing fast.
            tokio::task::yield_now().await;
            admission
                .send(Ok(ServerDatagramSendOutcome::Accepted))
                .unwrap();
            drop(request_lease);
            let completion = owner.next().await.unwrap();
            assert_eq!(completion.flow_id, fast.flow_id());
            assert_eq!(completion.received, vec![OffsetRange { start: 7, end: 8 }]);
            assert_eq!(fast_slots.available_permits(), 3);
            assert_eq!(slow_slots.available_permits(), 2);
            owner.remove(slow.flow_id());
            assert!(slow_admission.is_closed());
            assert_eq!(
                slow_slots.available_permits(),
                2,
                "owned slow work is not refunded"
            );
            drop(slow_work);
            assert_eq!(slow_slots.available_permits(), 3);
            assert!(owner.take_ready().await.unwrap().is_none());
        })
        .await
        .expect("cross-flow completion and synchronous retirement watchdog");
    }
}
