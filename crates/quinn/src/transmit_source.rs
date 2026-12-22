//! Opt-in producer futures owned by the connection driver, never by native state.

use std::{
    fmt,
    future::Future,
    pin::Pin,
    sync::{
        atomic::{AtomicBool, Ordering},
        Arc,
    },
    task::{Context, Poll, Wake, Waker},
};

use tokio::sync::mpsc;

use crate::mutex::Mutex;

pub(super) type TransmitSource = Pin<Box<dyn Future<Output = ()> + Send + 'static>>;

struct SourceWake {
    ready: AtomicBool,
    any_ready: Arc<AtomicBool>,
    driver: Arc<Mutex<Option<Waker>>>,
}

impl Wake for SourceWake {
    fn wake(self: Arc<Self>) {
        self.wake_by_ref();
    }

    fn wake_by_ref(self: &Arc<Self>) {
        self.ready.store(true, Ordering::Release);
        self.any_ready.store(true, Ordering::Release);
        let driver = self.driver.lock("transmit_source_wake").clone();
        if let Some(driver) = driver {
            driver.wake();
        }
    }
}

struct Source {
    future: TransmitSource,
    wake: Arc<SourceWake>,
}

pub(super) struct TransmitSources {
    receiver: mpsc::UnboundedReceiver<TransmitSource>,
    sources: Vec<Source>,
    any_ready: Arc<AtomicBool>,
    driver: Arc<Mutex<Option<Waker>>>,
    cached_waker: Option<Waker>,
    /// One driver invocation can run several passes on the same executor
    /// allowance. Keep the first source that missed it at the front.
    cursor: usize,
    /// The preceding inline pass started with an exhausted task.
    awaiting_turn: bool,
}

impl fmt::Debug for TransmitSources {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("TransmitSources")
            .field("active", &self.sources.len())
            .field("queued", &self.receiver.len())
            .finish()
    }
}

#[inline]
fn service_available() -> bool {
    #[cfg(feature = "runtime-tokio")]
    {
        tokio::task::coop::has_budget_remaining()
    }
    #[cfg(not(feature = "runtime-tokio"))]
    {
        true
    }
}

impl TransmitSources {
    pub(super) fn new(receiver: mpsc::UnboundedReceiver<TransmitSource>) -> Self {
        Self {
            receiver,
            sources: Vec::new(),
            any_ready: Arc::new(AtomicBool::new(false)),
            driver: Arc::new(Mutex::new(None)),
            cached_waker: None,
            cursor: 0,
            awaiting_turn: false,
        }
    }

    fn insert(&mut self, future: TransmitSource) {
        self.any_ready.store(true, Ordering::Release);
        self.sources.push(Source {
            future,
            wake: Arc::new(SourceWake {
                ready: AtomicBool::new(true),
                any_ready: self.any_ready.clone(),
                driver: self.driver.clone(),
            }),
        });
    }

    pub(super) fn receive(&mut self, cx: &mut Context<'_>) {
        // Bound this pass by already queued registrations. Concurrent producers
        // cannot keep the driver indefinitely inside a channel-draining loop.
        let queued = self.receiver.len();
        for _ in 0..queued {
            match self.receiver.try_recv() {
                Ok(source) => self.insert(source),
                Err(_) => break,
            }
        }
        // Register the driver for subsequent registrations, including arrivals
        // racing the bounded drain. A ready extra entry schedules another pass.
        if let Poll::Ready(Some(source)) = self.receiver.poll_recv(cx) {
            self.insert(source);
            cx.waker().wake_by_ref();
        }
    }

    pub(super) fn is_empty(&self) -> bool {
        self.sources.is_empty()
    }

    #[inline]
    pub(super) fn needs_poll(&self, cx: &Context<'_>) -> bool {
        if self.sources.is_empty() {
            return false;
        }
        self.any_ready.load(Ordering::Acquire)
            || self
                .cached_waker
                .as_ref()
                .is_none_or(|old| !old.will_wake(cx.waker()))
    }

    /// A constantly replenished inbox could otherwise consume every
    /// replenishment. Keep the FIFO head first, then offer a previously
    /// missed source a turn. We have not polled the inbox to Pending,
    /// so the driver owns the continuation.
    #[inline]
    pub(super) fn yield_after_event(&self, cx: &Context<'_>) -> bool {
        if self.awaiting_turn && self.any_ready.load(Ordering::Acquire) && service_available() {
            cx.waker().wake_by_ref();
            return true;
        }
        false
    }

    /// Poll each signaled source at most once, with no native mutex held.
    /// Even with no remaining allowance, a poll can observe termination or
    /// register a wake. Such a pass cannot spend a waiting source's turn.
    pub(super) fn poll_ready(&mut self, cx: &mut Context<'_>) {
        let len = self.sources.len();
        if len == 0 {
            return;
        }
        if self
            .cached_waker
            .as_ref()
            .is_none_or(|old| !old.will_wake(cx.waker()))
        {
            let waker = cx.waker().clone();
            *self.driver.lock("transmit_source_driver") = Some(waker.clone());
            self.cached_waker = Some(waker);
        }
        if !self.any_ready.swap(false, Ordering::AcqRel) {
            return;
        }
        let start = self.cursor % len;
        // An executor wake can be deferred until after this whole driver
        // turn. A pass with no budget may see other sources ready first.
        // Keep the starting slot even while its wake is still outstanding.
        self.awaiting_turn = !service_available();
        let mut missed = self.awaiting_turn.then_some(start);
        let mut completed = Vec::new();
        for step in 0..len {
            let index = (start + step) % len;
            let source = &mut self.sources[index];
            if source.wake.ready.load(Ordering::Relaxed)
                && source.wake.ready.swap(false, Ordering::AcqRel)
            {
                let empty = missed.is_none() && !service_available();
                let waker = Waker::from(source.wake.clone());
                if source
                    .future
                    .as_mut()
                    .poll(&mut Context::from_waker(&waker))
                    .is_ready()
                {
                    completed.push(index);
                } else if empty {
                    missed = Some(index);
                }
            }
        }
        // Highest index first keeps every pending swap_remove index valid.
        completed.sort_unstable_by(|left, right| right.cmp(left));
        for index in completed {
            if missed == Some(self.sources.len() - 1) {
                missed = Some(index);
            }
            self.sources.swap_remove(index);
        }
        self.cursor = missed.unwrap_or(start + 1);
    }

    /// Closing the receiver also breaks queued future -> Connection references.
    /// This method and implicit driver destruction must occur outside native state.
    pub(super) fn close(&mut self) {
        self.receiver.close();
        while self.receiver.try_recv().is_ok() {}
        self.sources.clear();
        self.awaiting_turn = false;
    }
}

#[cfg(test)]
#[path = "tests_transmit_source.rs"]
mod tests;
