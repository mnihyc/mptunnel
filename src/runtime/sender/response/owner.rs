//! Synchronous ownership of response source, separate from received requests.

use super::prepared::ResponseProductState;
use crate::runtime::path::prepared::PreparedOriginalWait;
use crate::runtime::stream::response::ResponseStreamBinding;
use std::ops::{Deref, DerefMut};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, TryLockError, Weak};
use tokio::sync::Notify;

pub(in crate::runtime) type ResponseProductLockWait = PreparedOriginalWait;

struct Inner {
    state: Mutex<ResponseProductState>,
    binding: Arc<ResponseStreamBinding>,
    unlocked: Arc<Notify>,
    unlock_generation: AtomicU64,
    #[cfg(test)]
    writer_claims: std::sync::atomic::AtomicUsize,
}

#[derive(Clone)]
pub(in crate::runtime) struct SharedResponseProduct(Arc<Inner>);

#[derive(Clone)]
pub(in crate::runtime) struct WeakSharedResponseProduct(Weak<Inner>);

impl WeakSharedResponseProduct {
    #[cfg(test)]
    pub(in crate::runtime) fn empty() -> Self {
        Self(Weak::new())
    }

    pub(in crate::runtime) fn upgrade(&self) -> Option<SharedResponseProduct> {
        self.0.upgrade().map(SharedResponseProduct)
    }
}

impl SharedResponseProduct {
    pub(in crate::runtime) fn new(
        state: ResponseProductState,
        binding: Arc<ResponseStreamBinding>,
    ) -> Self {
        Self(Arc::new(Inner {
            state: Mutex::new(state),
            binding,
            unlocked: Arc::new(Notify::new()),
            unlock_generation: AtomicU64::new(0),
            #[cfg(test)]
            writer_claims: std::sync::atomic::AtomicUsize::new(0),
        }))
    }

    pub(in crate::runtime) fn binding(&self) -> &Arc<ResponseStreamBinding> {
        &self.0.binding
    }

    pub(in crate::runtime) fn downgrade(&self) -> WeakSharedResponseProduct {
        WeakSharedResponseProduct(Arc::downgrade(&self.0))
    }

    pub(in crate::runtime) fn actor_lifetime(&self) -> ResponseProductActorLifetime {
        ResponseProductActorLifetime(self.clone())
    }

    /// Actor-only synchronous access. The guard must end lexically before I/O.
    pub(in crate::runtime) fn lock(&self) -> ResponseProductGuard<'_> {
        ResponseProductGuard {
            state: Some(
                self.0
                    .state
                    .lock()
                    .expect("response Product owner poisoned"),
            ),
            unlocked: &self.0.unlocked,
            unlock_generation: &self.0.unlock_generation,
        }
    }

    /// Every native writer access, including advisory reads, is nonblocking.
    pub(in crate::runtime) fn arm_claim(&self) -> ResponseProductClaimAttempt<'_> {
        #[cfg(test)]
        self.0
            .writer_claims
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        let unlock_gen = self.0.unlock_generation.load(Ordering::Acquire);
        ResponseProductClaimAttempt {
            owner: self,
            unlock_gen,
        }
    }

    #[cfg(test)]
    pub(super) fn writer_claims_for_test(&self) -> usize {
        self.0
            .writer_claims
            .load(std::sync::atomic::Ordering::Relaxed)
    }
}

pub(in crate::runtime) struct ResponseProductActorLifetime(SharedResponseProduct);

impl Drop for ResponseProductActorLifetime {
    fn drop(&mut self) {
        let mut state = self.0.lock();
        state.prepared.claims_active = false;
        state.prepared.published_membership = None;
        state.prepared.recovery_watcher = None;
        state.prepared.registrations.clear();
        state.prepared.work_changed.notify_waiters();
        state.prepared.actor_changed.notify_waiters();
        state.prepared.actor_urgent.notify_waiters();
    }
}

pub(in crate::runtime) struct ResponseProductClaimAttempt<'a> {
    owner: &'a SharedResponseProduct,
    unlock_gen: u64,
}

impl<'a> ResponseProductClaimAttempt<'a> {
    pub(in crate::runtime) fn try_lock(
        self,
    ) -> Result<ResponseProductGuard<'a>, ResponseProductLockWait> {
        match self.owner.0.state.try_lock() {
            Ok(state) => Ok(ResponseProductGuard {
                state: Some(state),
                unlocked: &self.owner.0.unlocked,
                unlock_generation: &self.owner.0.unlock_generation,
            }),
            Err(TryLockError::WouldBlock) => {
                if self.owner.0.unlock_generation.load(Ordering::Acquire) != self.unlock_gen {
                    return Err(Box::pin(std::future::ready(())));
                }
                let mut wait = Box::pin(self.owner.0.unlocked.clone().notified_owned());
                wait.as_mut().enable();
                if self.owner.0.unlock_generation.load(Ordering::Acquire) != self.unlock_gen {
                    return Err(Box::pin(std::future::ready(())));
                }
                match self.owner.0.state.try_lock() {
                    Ok(state) => Ok(ResponseProductGuard {
                        state: Some(state),
                        unlocked: &self.owner.0.unlocked,
                        unlock_generation: &self.owner.0.unlock_generation,
                    }),
                    Err(TryLockError::WouldBlock) => Err(wait),
                    Err(TryLockError::Poisoned(_)) => panic!("response Product owner poisoned"),
                }
            }
            Err(TryLockError::Poisoned(_)) => panic!("response Product owner poisoned"),
        }
    }
}

pub(in crate::runtime) struct ResponseProductGuard<'a> {
    state: Option<MutexGuard<'a, ResponseProductState>>,
    unlocked: &'a Notify,
    unlock_generation: &'a AtomicU64,
}

impl Deref for ResponseProductGuard<'_> {
    type Target = ResponseProductState;
    fn deref(&self) -> &Self::Target {
        self.state.as_deref().expect("live response guard")
    }
}

impl DerefMut for ResponseProductGuard<'_> {
    fn deref_mut(&mut self) -> &mut Self::Target {
        self.state.as_deref_mut().expect("live response guard")
    }
}

impl Drop for ResponseProductGuard<'_> {
    fn drop(&mut self) {
        drop(self.state.take());
        self.unlock_generation.fetch_add(1, Ordering::Release);
        self.unlocked.notify_waiters();
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::mux::stream::ReliableSendStream;
    use crate::protocol::{PathId, SessionId, StreamId, UnderlayProtocol};
    use crate::runtime::path::commands::{
        ReliablePathCommandReceivers, reliable_path_command_channels,
    };
    use crate::runtime::sender::{PreparedResponseSource, ServerResponseSenderService};
    use crate::scheduler::TrafficClass;
    use futures::FutureExt;

    fn shared_product() -> (SharedResponseProduct, ReliablePathCommandReceivers) {
        let stream_id = StreamId(732);
        let lane = TrafficClass::Throughput;
        let (commands, receivers) = reliable_path_command_channels(8);
        let binding = ResponseStreamBinding::new(
            SessionId(732),
            UnderlayProtocol::Tcp,
            PathId(0),
            commands,
            lane,
        );
        let owner = SharedResponseProduct::new(
            ResponseProductState {
                sender: ServerResponseSenderService::new(binding.session_id(), stream_id),
                send_stream: ReliableSendStream::new(stream_id, binding.mux_limits()),
                last_send_ack: Default::default(),
                prepared: PreparedResponseSource::new(lane, 1024),
            },
            binding,
        );
        (owner, receivers)
    }

    #[tokio::test]
    async fn unpolled_response_claim_retains_unlock_before_a_replacement_owner() {
        let (owner, _receivers) = shared_product();
        let first = owner.lock();
        let attempt = owner.arm_claim();
        drop(first);
        let replacement = owner.lock();
        let wait = match attempt.try_lock() {
            Ok(_) => panic!("replacement retains ownership"),
            Err(wait) => wait,
        };
        assert_eq!(wait.now_or_never(), Some(()));
        let mut fresh = match owner.arm_claim().try_lock() {
            Ok(_) => panic!("replacement retains ownership"),
            Err(wait) => wait,
        };
        assert!(fresh.as_mut().now_or_never().is_none());
        drop(replacement);
        assert_eq!(fresh.now_or_never(), Some(()));
    }

    #[tokio::test]
    async fn response_owner_unlock_wakes_all_claims_before_first_poll() {
        let (owner, _receivers) = shared_product();
        let guard = owner.lock();
        let waits = (0..2)
            .map(|_| match owner.arm_claim().try_lock() {
                Ok(_) => panic!("guard retains ownership"),
                Err(wait) => wait,
            })
            .collect::<Vec<_>>();
        drop(guard);
        for wait in waits {
            assert_eq!(wait.now_or_never(), Some(()));
        }
        assert!(owner.arm_claim().try_lock().is_ok());
    }

    #[tokio::test]
    async fn cancelling_a_polled_busy_response_claim_preserves_other_unlock_wakes() {
        let (owner, _receivers) = shared_product();
        let guard = owner.lock();
        let mut cancelled = match owner.arm_claim().try_lock() {
            Ok(_) => panic!("guard retains ownership"),
            Err(wait) => wait,
        };
        let mut retained = match owner.arm_claim().try_lock() {
            Ok(_) => panic!("guard retains ownership"),
            Err(wait) => wait,
        };
        assert!(cancelled.as_mut().now_or_never().is_none());
        assert!(retained.as_mut().now_or_never().is_none());
        drop(cancelled);
        drop(guard);
        assert_eq!(retained.now_or_never(), Some(()));
        assert!(owner.arm_claim().try_lock().is_ok());
    }
}
