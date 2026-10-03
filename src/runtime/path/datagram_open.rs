//! Actor-owned, exactly removable UDP opening operations and original input custody.

use super::received::ReceivedDatagram;
use super::{
    AcceptedServerDatagramFlow, ServerDatagramOpenError, ServerDatagramOpenRequest,
    ServerDatagramPort,
};
use crate::protocol::{DatagramFlowId, OffsetRange, SessionId};
use crate::runtime::ready_queue::{ReadyMembership, ReadyQueue};
use std::{
    collections::{BTreeMap, VecDeque},
    future::{Future, poll_fn},
    pin::Pin,
    sync::Arc,
    task::{Context, Poll},
};
use tokio::time::Instant;

type OpenResult = Result<AcceptedServerDatagramFlow, ServerDatagramOpenError>;
type OpenFuture = Pin<Box<dyn Future<Output = OpenResult> + Send>>;

struct Opening {
    ready: ReadyMembership<DatagramFlowId>,
    session_id: SessionId,
    generation: Arc<()>,
    future: Option<OpenFuture>,
    duplicate_seen: bool,
    data: VecDeque<ReceivedDatagram>,
    feedback: BTreeMap<u64, u64>,
}

#[cfg(test)]
mod tests {
    use super::super::received::{InputInbox, ReceivedPathFrame};
    use super::*;
    use crate::protocol::{DatagramId, Frame};
    use bytes::Bytes;
    use std::{
        future::pending,
        sync::atomic::{AtomicUsize, Ordering},
        time::Duration,
    };

    fn install(owner: &mut PendingServerDatagramOpens, id: u64, future: OpenFuture) {
        owner.openings.insert(
            DatagramFlowId(id),
            Opening {
                ready: owner.ready.insert(DatagramFlowId(id)),
                session_id: SessionId(10),
                generation: Arc::new(()),
                future: Some(future),
                duplicate_seen: false,
                data: VecDeque::new(),
                feedback: BTreeMap::new(),
            },
        );
    }
    fn data(inbox: &InputInbox, flow: u64, id: u64, ttl_ms: u32) -> Option<ReceivedDatagram> {
        match inbox.admit(ReceivedPathFrame::decoded_at(
            Frame::DatagramData {
                flow_id: DatagramFlowId(flow),
                datagram_id: DatagramId(id),
                ttl_ms,
                payload: Bytes::from_static(b"payload"),
            },
            Some(Instant::now()),
        ))? {
            ReceivedPathFrame::Datagram(data) => Some(data),
            _ => unreachable!(),
        }
    }

    #[tokio::test(start_paused = true)]
    async fn opening_retains_original_shared_credit_until_expiry_or_sync_handoff() {
        let inbox = InputInbox::new(1, 7);
        let mut owner = PendingServerDatagramOpens::default();
        install(&mut owner, 1, Box::pin(pending()));
        let original = data(&inbox, 1, 10, 20).unwrap();
        let deadline = original.expires_at;
        owner.retain_data(original).unwrap();
        assert!(
            data(&inbox, 2, 11, 20).is_none(),
            "retained setup DATA still owns inbox slot"
        );
        assert!(
            inbox
                .admit(ReceivedPathFrame::Frame(Frame::Ping { nonce: 1 }))
                .is_some()
        );
        assert_eq!(owner.next_deadline(), Some(deadline));
        tokio::time::sleep_until(deadline).await;
        owner.expire(Instant::now());
        assert!(
            owner.contains(DatagramFlowId(1)),
            "expiry does not cancel healthy target setup"
        );
        let fresh = data(&inbox, 2, 12, 20).unwrap();
        fresh.handoff_sync(|flow, id, payload, expires_at| {
            assert_eq!(
                (flow, id, payload),
                (
                    DatagramFlowId(2),
                    DatagramId(12),
                    Bytes::from_static(b"payload")
                )
            );
            assert!(expires_at > Instant::now());
            assert!(
                data(&inbox, 2, 13, 20).is_none(),
                "source credit survives synchronous admission decision"
            );
        });
        assert!(data(&inbox, 2, 14, 20).is_some());
    }

    #[tokio::test]
    async fn selected_old_completion_cannot_take_reopened_numeric_flow() {
        let mut owner = PendingServerDatagramOpens::default();
        install(
            &mut owner,
            1,
            Box::pin(async { Err(ServerDatagramOpenError::capacity()) }),
        );
        let old = owner.next().await;
        owner.remove(DatagramFlowId(1));
        install(&mut owner, 1, Box::pin(pending()));
        assert!(owner.take(old).is_none());
        assert!(owner.contains(DatagramFlowId(1)));
    }

    #[tokio::test]
    async fn duplicate_coalescing_and_positive_feedback_are_bounded_and_exact() {
        let mut owner = PendingServerDatagramOpens::default();
        install(
            &mut owner,
            1,
            Box::pin(async { Err(ServerDatagramOpenError::capacity()) }),
        );
        for _ in 0..1024 {
            assert!(owner.note_duplicate(DatagramFlowId(1)));
        }
        owner.retain_feedback(
            DatagramFlowId(1),
            &[
                OffsetRange { start: 0, end: 1 },
                OffsetRange { start: 8, end: 9 },
                OffsetRange { start: 3, end: 4 },
                OffsetRange { start: 4, end: 5 },
            ],
            2,
        );
        let completed = owner.next().await;
        let completed = owner.take(completed).unwrap();
        assert!(completed.duplicate_seen);
        assert_eq!(
            completed.feedback,
            vec![
                OffsetRange { start: 3, end: 5 },
                OffsetRange { start: 8, end: 9 }
            ]
        );
        assert_eq!(owner.len(), 0);
    }

    #[tokio::test]
    async fn a_large_idle_pass_finishes_across_cooperative_yields_without_self_spin() {
        // Test cardinality, not a runtime phase cap; exceeds a normal task budget.
        let count = 1024;
        let polls = Arc::new(AtomicUsize::new(0));
        let finished = Arc::new(tokio::sync::Notify::new());
        let mut owner = PendingServerDatagramOpens::default();
        for id in 0..count {
            let polls = polls.clone();
            let finished = finished.clone();
            install(
                &mut owner,
                id as u64,
                Box::pin(poll_fn(move |_| {
                    if polls.fetch_add(1, Ordering::Relaxed) + 1 == count {
                        finished.notify_one();
                    }
                    Poll::Pending
                })),
            );
        }
        let task = tokio::spawn(async move {
            owner.next().await;
        });
        tokio::time::timeout(Duration::from_secs(5), finished.notified())
            .await
            .unwrap();
        // A timer gives the spawned task additional scheduling opportunity. No
        // child future woke it, so a second full pass would be a busy-loop bug.
        tokio::time::sleep(Duration::from_millis(10)).await;
        assert_eq!(polls.load(Ordering::Relaxed), count);
        task.abort();
        assert!(task.await.unwrap_err().is_cancelled());
    }

    #[tokio::test]
    async fn earlier_open_wake_consumed_by_budget_continuation_must_not_be_lost() {
        use std::sync::atomic::AtomicBool;
        use std::task::{Wake, Waker};
        struct CountWake(AtomicUsize);
        impl Wake for CountWake {
            fn wake(self: Arc<Self>) {
                self.0.fetch_add(1, Ordering::Relaxed);
            }
            fn wake_by_ref(self: &Arc<Self>) {
                self.0.fetch_add(1, Ordering::Relaxed);
            }
        }
        let mut owner = PendingServerDatagramOpens::default();
        let a_ready = Arc::new(AtomicBool::new(false));
        let saved = Arc::new(std::sync::Mutex::new(None::<Waker>));
        let ready = a_ready.clone();
        let save = saved.clone();
        install(
            &mut owner,
            1,
            Box::pin(poll_fn(move |cx| {
                if ready.load(Ordering::Acquire) {
                    Poll::Ready(Err(ServerDatagramOpenError::capacity()))
                } else {
                    *save.lock().unwrap() = Some(cx.waker().clone());
                    Poll::Pending
                }
            })),
        );
        install(&mut owner, 2, Box::pin(pending()));
        let mut first = true;
        poll_fn(|cx| {
            if first {
                // Keep exactly one budget unit: A is polled, B is deferred.
                loop {
                    let budget=match tokio::task::coop::poll_proceed(cx){Poll::Ready(b)=>b,Poll::Pending=>panic!("last unit was preserved")};
                    if !tokio::task::coop::has_budget_remaining(){drop(budget);break;}
                    budget.made_progress();
                }
                assert!(owner.poll_next(cx).is_pending());
                assert!(saved.lock().unwrap().is_some(), "A was actually polled before budget yield");
                assert_eq!(owner.ready.len(), 1, "B remains ready for its first poll");
                // The executor coalesces these readiness and cooperative wakes
                // into the next outer poll. A is now ready before that poll.
                a_ready.store(true,Ordering::Release);saved.lock().unwrap().as_ref().unwrap().wake_by_ref();
                first=false;return Poll::Pending;
            }
            let counter=Arc::new(CountWake(AtomicUsize::new(0)));let waker=Waker::from(counter.clone());let mut next=Context::from_waker(&waker);
            let result=owner.poll_next(&mut next);
            assert!(result.is_ready()||counter.0.load(Ordering::Relaxed)>0,
                "A readiness consumed to resume B must produce A completion or durable continuation; suffix-only Pending loses it");
            Poll::Ready(())
        }).await;
    }
}

pub(super) struct PendingServerDatagramOpenCompletion {
    pub(super) flow_id: DatagramFlowId,
    session_id: SessionId,
    generation: Arc<()>,
    result: OpenResult,
}

pub(super) struct CompletedServerDatagramOpen {
    pub(super) flow_id: DatagramFlowId,
    pub(super) session_id: SessionId,
    pub(super) result: OpenResult,
    pub(super) duplicate_seen: bool,
    pub(super) data: VecDeque<ReceivedDatagram>,
    pub(super) feedback: Vec<OffsetRange>,
}

#[derive(Default)]
pub(super) struct PendingServerDatagramOpens {
    openings: BTreeMap<DatagramFlowId, Opening>,
    ready: Arc<ReadyQueue<DatagramFlowId>>,
}

impl PendingServerDatagramOpens {
    pub(super) fn len(&self) -> usize {
        self.openings.len()
    }
    pub(super) fn contains(&self, flow_id: DatagramFlowId) -> bool {
        self.openings.contains_key(&flow_id)
    }

    /// The actor has already checked accepted+opening against its existing cap.
    pub(super) fn insert(&mut self, port: ServerDatagramPort, request: ServerDatagramOpenRequest) {
        let flow_id = request.flow_id;
        assert!(
            !self.contains(flow_id),
            "opening membership checked by actor"
        );
        self.openings.insert(
            flow_id,
            Opening {
                ready: self.ready.insert(flow_id),
                session_id: request.session_id,
                generation: Arc::new(()),
                future: Some(Box::pin(async move { port.open(request).await })),
                duplicate_seen: false,
                data: VecDeque::new(),
                feedback: BTreeMap::new(),
            },
        );
    }

    pub(super) fn note_duplicate(&mut self, flow_id: DatagramFlowId) -> bool {
        let Some(opening) = self.openings.get_mut(&flow_id) else {
            return false;
        };
        opening.duplicate_seen = true;
        true
    }

    /// No second payload allowance: the original decoder InputInbox charge is
    /// still attached. Returning Err leaves ownership with the caller.
    pub(super) fn retain_data(&mut self, data: ReceivedDatagram) -> Result<(), ReceivedDatagram> {
        let Some(opening) = self.openings.get_mut(&data.flow_id) else {
            return Err(data);
        };
        if data.expires_at > Instant::now() {
            opening.data.push_back(data);
        }
        Ok(())
    }

    /// Authenticated positive intervals only, bounded by the existing codec
    /// range limit. Forgetting a range never invents an acknowledgement.
    pub(super) fn retain_feedback(
        &mut self,
        flow_id: DatagramFlowId,
        received: &[OffsetRange],
        max_ranges: usize,
    ) -> bool {
        let Some(opening) = self.openings.get_mut(&flow_id) else {
            return false;
        };
        for range in received {
            let (mut start, mut end) = (range.start, range.end);
            if start >= end {
                continue;
            }
            if let Some((&lower, &upper)) = opening.feedback.range(..=start).next_back()
                && upper >= start
            {
                start = lower;
                end = end.max(upper);
                opening.feedback.remove(&lower);
            }
            while let Some((&lower, &upper)) = opening.feedback.range(start..).next() {
                if lower > end {
                    break;
                }
                end = end.max(upper);
                opening.feedback.remove(&lower);
            }
            opening.feedback.insert(start, end);
            while opening.feedback.len() > max_ranges {
                opening.feedback.pop_first();
            }
        }
        true
    }

    pub(super) fn remove(&mut self, flow_id: DatagramFlowId) {
        self.openings.remove(&flow_id);
    }

    /// Prune current members using external lifecycle evidence. Evaluate the
    /// predicate outside the metadata fence, then cancel the doomed readiness
    /// in one pass before dropping any native operation. No quadratic teardown.
    pub(super) fn retain(&mut self, mut current: impl FnMut(DatagramFlowId) -> bool) {
        let doomed = self
            .openings
            .keys()
            .copied()
            .filter(|id| !current(*id))
            .collect::<Vec<_>>();
        if doomed.is_empty() {
            return;
        }
        self.ready.cancel_many(
            doomed
                .iter()
                .filter_map(|id| self.openings.get(id).map(|opening| &opening.ready)),
        );
        for id in doomed {
            self.openings.remove(&id);
        }
    }

    pub(super) fn clear(&mut self) {
        self.ready
            .cancel_many(self.openings.values().map(|row| &row.ready));
        self.openings.clear();
    }

    pub(super) fn next_deadline(&self) -> Option<Instant> {
        self.openings
            .values()
            .flat_map(|entry| entry.data.iter())
            .map(|data| data.expires_at)
            .min()
    }

    pub(super) fn expire(&mut self, now: Instant) {
        for opening in self.openings.values_mut() {
            opening.data.retain(|data| data.expires_at > now);
        }
    }

    pub(super) fn poll_next(
        &mut self,
        cx: &mut Context<'_>,
    ) -> Poll<PendingServerDatagramOpenCompletion> {
        self.ready.register(cx.waker());
        while let Some(ready) = self.ready.pop() {
            let budget = match tokio::task::coop::poll_proceed(cx) {
                Poll::Ready(budget) => budget,
                Poll::Pending => {
                    // The ready key was removed before budget admission. Keep
                    // its exact readiness durable across the cooperative wake.
                    ready.schedule();
                    return Poll::Pending;
                }
            };
            let key = ready.key();
            let Some(opening) = self
                .openings
                .get_mut(&key)
                .filter(|opening| opening.ready.matches(&ready))
            else {
                budget.made_progress();
                continue;
            };
            let child_waker = std::task::Waker::from(ready);
            let mut child_cx = Context::from_waker(&child_waker);
            let result = opening
                .future
                .as_mut()
                .map(|future| future.as_mut().poll(&mut child_cx));
            budget.made_progress();
            if let Some(Poll::Ready(result)) = result {
                opening.future = None;
                return Poll::Ready(PendingServerDatagramOpenCompletion {
                    flow_id: key,
                    session_id: opening.session_id,
                    generation: opening.generation.clone(),
                    result,
                });
            }
        }
        Poll::Pending
    }

    pub(super) async fn next(&mut self) -> PendingServerDatagramOpenCompletion {
        poll_fn(|cx| self.poll_next(cx)).await
    }

    /// Only the current insertion may accept a selected result. A late old
    /// completion drops its accepted attachment without touching a replacement.
    pub(super) fn take(
        &mut self,
        completion: PendingServerDatagramOpenCompletion,
    ) -> Option<CompletedServerDatagramOpen> {
        let current = self.openings.get(&completion.flow_id)?;
        if current.session_id != completion.session_id
            || !Arc::ptr_eq(&current.generation, &completion.generation)
        {
            return None;
        }
        let entry = self
            .openings
            .remove(&completion.flow_id)
            .expect("checked current insertion");
        Some(CompletedServerDatagramOpen {
            flow_id: completion.flow_id,
            session_id: entry.session_id,
            result: completion.result,
            duplicate_seen: entry.duplicate_seen,
            data: entry.data,
            feedback: entry
                .feedback
                .into_iter()
                .map(|(start, end)| OffsetRange { start, end })
                .collect(),
        })
    }
}

impl Drop for PendingServerDatagramOpens {
    fn drop(&mut self) {
        // Close once before per-row cancellation/native Drop: whole-owner
        // teardown is linear even if every child is queued or wakes in Drop.
        self.ready.close();
    }
}
