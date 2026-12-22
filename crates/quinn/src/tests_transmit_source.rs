use super::*;
use std::sync::Mutex as StdMutex;

/// Records every poll; stays ready (self-wakes) until `complete_after` polls.
/// With a shared `budget`, it reports progress only while budget remains,
/// like a Tokio cooperative budget shared by one driver turn.
struct Probe {
    id: usize,
    log: Arc<StdMutex<Vec<usize>>>,
    budget: Option<Arc<StdMutex<usize>>>,
    progress: Arc<StdMutex<Vec<usize>>>,
    complete_after: Option<usize>,
    polls: usize,
}

impl Future for Probe {
    type Output = ();

    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<()> {
        self.polls += 1;
        self.log.lock().unwrap().push(self.id);
        let progressed = match &self.budget {
            Some(budget) => {
                let mut budget = budget.lock().unwrap();
                let progressed = *budget > 0;
                *budget = budget.saturating_sub(1);
                progressed
            }
            None => true,
        };
        if progressed {
            self.progress.lock().unwrap().push(self.id);
        }
        if self.complete_after.is_some_and(|limit| self.polls >= limit) {
            return Poll::Ready(());
        }
        cx.waker().wake_by_ref();
        Poll::Pending
    }
}

struct Harness {
    sources: TransmitSources,
    log: Arc<StdMutex<Vec<usize>>>,
    progress: Arc<StdMutex<Vec<usize>>>,
    _registrations: mpsc::UnboundedSender<TransmitSource>,
}

fn harness(
    count: usize,
    budget: Option<Arc<StdMutex<usize>>>,
    complete_after: impl Fn(usize) -> Option<usize>,
) -> Harness {
    let (registrations, receiver) = mpsc::unbounded_channel();
    let mut sources = TransmitSources::new(receiver);
    let log = Arc::new(StdMutex::new(Vec::new()));
    let progress = Arc::new(StdMutex::new(Vec::new()));
    for id in 0..count {
        sources.insert(Box::pin(Probe {
            id,
            log: log.clone(),
            budget: budget.clone(),
            progress: progress.clone(),
            complete_after: complete_after(id),
            polls: 0,
        }));
    }
    Harness {
        sources,
        log,
        progress,
        _registrations: registrations,
    }
}

fn pass(harness: &mut Harness) -> Vec<usize> {
    harness.log.lock().unwrap().clear();
    harness
        .sources
        .poll_ready(&mut Context::from_waker(Waker::noop()));
    harness.log.lock().unwrap().clone()
}

#[test]
fn each_pass_polls_every_ready_source_once_from_a_rotating_start() {
    let mut harness = harness(4, None, |_| None);
    assert_eq!(pass(&mut harness), vec![0, 1, 2, 3]);
    assert_eq!(pass(&mut harness), vec![1, 2, 3, 0]);
    assert_eq!(pass(&mut harness), vec![2, 3, 0, 1]);
    assert_eq!(pass(&mut harness), vec![3, 0, 1, 2]);
    assert_eq!(pass(&mut harness), vec![0, 1, 2, 3]);
}

#[test]
fn completed_sources_leave_without_skipping_their_neighbours() {
    let mut harness = harness(4, None, |id| (id == 1).then_some(1));
    assert_eq!(pass(&mut harness), vec![0, 1, 2, 3]);
    let mut second = pass(&mut harness);
    second.sort_unstable();
    assert_eq!(second, vec![0, 2, 3], "every survivor is polled once");
}

#[test]
fn a_shared_turn_budget_reaches_every_source_round_robin() {
    // One unit of shared budget per pass: under a fixed start the first source
    // would take every unit and the others would never progress.
    let budget = Arc::new(StdMutex::new(0));
    let mut harness = harness(4, Some(budget.clone()), |_| None);
    for _ in 0..4 {
        *budget.lock().unwrap() = 1;
        pass(&mut harness);
    }
    let mut progressed = harness.progress.lock().unwrap().clone();
    progressed.sort_unstable();
    assert_eq!(progressed, vec![0, 1, 2, 3]);
}

#[cfg(feature = "runtime-tokio")]
fn spend_remaining(cx: &mut Context<'_>) {
    while tokio::task::coop::has_budget_remaining() {
        let turn = tokio::task::coop::consume_budget();
        assert!(std::pin::pin!(turn).poll(cx).is_ready());
    }
}

#[cfg(feature = "runtime-tokio")]
#[tokio::test]
async fn empty_inline_passes_cannot_steal_a_real_source_turn() {
    use tokio::task::coop::has_budget_remaining;

    let progress = tokio::spawn(async {
        let (_tx, rx) = mpsc::unbounded_channel();
        let mut sources = TransmitSources::new(rx);
        let serviced = Arc::new(StdMutex::new(Vec::new()));
        // Each willing producer can use one entire executor allowance.
        // A producer can also be polled after a native event in the same
        // driver turn. This cannot give it another executor allowance.
        let count = 4;
        for id in 0..count {
            let progress = serviced.clone();
            sources.insert(Box::pin(std::future::poll_fn(move |cx| {
                if has_budget_remaining() {
                    progress.lock().unwrap().push(id);
                    spend_remaining(cx);
                }
                cx.waker().wake_by_ref();
                Poll::<()>::Pending
            })));
        }
        for _ in 0..count {
            tokio::task::yield_now().await;
            assert!(has_budget_remaining());
            // Exactly one cycle of the former pass counter. It returned
            // to the very same producer at every real executor boundary.
            for _ in 0..count {
                sources.poll_ready(&mut Context::from_waker(Waker::noop()));
            }
        }
        let order = serviced.lock().unwrap().clone();
        order
    })
    .await
    .unwrap();
    assert_eq!(progress, [0, 1, 2, 3]);
}

#[cfg(feature = "runtime-tokio")]
#[tokio::test]
async fn missed_turn_follows_a_survivor_moved_by_removal() {
    tokio::spawn(async {
        let (_tx, rx) = mpsc::unbounded_channel();
        let mut sources = TransmitSources::new(rx);
        let serviced = Arc::new(StdMutex::new(Vec::new()));
        for index in 0..4 {
            let progress = serviced.clone();
            sources.insert(Box::pin(std::future::poll_fn(move |cx| {
                if tokio::task::coop::has_budget_remaining() {
                    progress.lock().unwrap().push(index);
                    spend_remaining(cx);
                }
                if index == 0 || index == 2 {
                    Poll::Ready(())
                } else {
                    cx.waker().wake_by_ref();
                    Poll::Pending
                }
            })));
        }
        // 0 consumes the allowance and exits. 1 sleeps through the pass,
        // 2 can terminate with no budget and 3 is moved to fill its slot,
        // then to fill 0's slot. A new wake from 1 cannot pass 3.
        let sleeper = sources.sources[1].wake.clone();
        sleeper.ready.store(false, Ordering::Release);
        sources.poll_ready(&mut Context::from_waker(Waker::noop()));
        assert_eq!(sources.sources.len(), 2);
        sleeper.wake_by_ref();
        tokio::task::yield_now().await;
        sources.poll_ready(&mut Context::from_waker(Waker::noop()));
        assert_eq!(*serviced.lock().unwrap(), [0, 3]);
    })
    .await
    .unwrap();
}

#[cfg(feature = "runtime-tokio")]
#[tokio::test]
async fn a_deferred_budget_wake_keeps_its_place_through_an_empty_pass() {
    tokio::spawn(async {
        let (_tx, rx) = mpsc::unbounded_channel();
        let mut sources = TransmitSources::new(rx);
        let serviced = Arc::new(StdMutex::new(Vec::new()));
        for index in 0..2 {
            let progress = serviced.clone();
            sources.insert(Box::pin(std::future::poll_fn(move |cx| {
                let turn = tokio::task::coop::consume_budget();
                if std::pin::pin!(turn).poll(cx).is_ready() {
                    progress.lock().unwrap().push(index);
                    spend_remaining(cx);
                    cx.waker().wake_by_ref();
                } else if index == 0 {
                    // The other actor relies on the executor's deferred
                    // wake. Only this one wakes before the next inline pass.
                    cx.waker().wake_by_ref();
                }
                Poll::<()>::Pending
            })));
        }
        sources.poll_ready(&mut Context::from_waker(Waker::noop()));
        assert!(sources.sources[0].wake.ready.load(Ordering::Acquire));
        assert!(!sources.sources[1].wake.ready.load(Ordering::Acquire));
        sources.poll_ready(&mut Context::from_waker(Waker::noop()));
        tokio::task::yield_now().await;
        assert!(sources.sources[1].wake.ready.load(Ordering::Acquire));
        sources.poll_ready(&mut Context::from_waker(Waker::noop()));
        assert_eq!(*serviced.lock().unwrap(), [0, 1]);
    })
    .await
    .unwrap();
}

#[cfg(feature = "runtime-tokio")]
#[tokio::test]
async fn continuous_connection_input_leaves_service_for_waiting_writers() {
    tokio::spawn(async {
        let (events, mut inbox) = mpsc::unbounded_channel();
        events.send(()).unwrap();
        let (_tx, rx) = mpsc::unbounded_channel();
        let mut sources = TransmitSources::new(rx);
        let serviced = Arc::new(StdMutex::new(Vec::new()));
        for index in 0..2 {
            let progress = serviced.clone();
            sources.insert(Box::pin(std::future::poll_fn(move |cx| {
                if tokio::task::coop::has_budget_remaining() {
                    progress.lock().unwrap().push(index);
                    spend_remaining(cx);
                }
                cx.waker().wake_by_ref();
                Poll::<()>::Pending
            })));
        }
        for _ in 0..4 {
            tokio::task::yield_now().await;
            let mut cx = Context::from_waker(Waker::noop());
            let mut handled = 0;
            while let Poll::Ready(Some(())) = inbox.poll_recv(&mut cx) {
                handled += 1;
                events.send(()).unwrap();
                if sources.yield_after_event(&cx) {
                    break;
                }
            }
            assert!(handled > 0);
            sources.poll_ready(&mut cx);
        }
        assert_eq!(*serviced.lock().unwrap(), [0, 1]);
    })
    .await
    .unwrap();
}
