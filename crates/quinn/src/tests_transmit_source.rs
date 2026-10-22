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
