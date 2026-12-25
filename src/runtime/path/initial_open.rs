//! Initial-only submitted-open deadline custody; selection stays in relay/open.
//!
//! One logical owner separates the original lifetime from an alternative-start
//! decision and arbitrates actual first MAX with the next attempt's first poll.
//! Native users retain weak, exact capabilities.

#[cfg(test)]
#[path = "tests_initial_open.rs"]
mod tests;

use crate::model::path::{CarrierPathInstanceId, RelayPathKey};
use crate::model::timing::PeerTiming;
use crate::protocol::{SessionId, StreamId};
use crate::runtime::error::RuntimeError;
use crate::runtime::path::peer_round_trip::PeerRoundTrip;
use std::future::Future;
use std::pin::Pin;
use std::sync::{Arc, Mutex, Weak};
use std::time::Duration;
use tokio::sync::Notify;
use tokio::time::Instant;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Phase {
    Setup,
    Submitted,
    DecisionDue,
    Admitted(Instant),
    // Still admitted under T. Only noncreating enrollment can cover a
    // missing service witness, and a new generation starts in Setup.
    GrantUnconfirmed,
    Expired,
    Settled,
}

struct Slot {
    key: RelayPathKey,
    // An elected carrier survives backend-generation changes as a
    // constraint. Only a genuinely cold slot may choose a new identity.
    expected: Option<CarrierPathInstanceId>,
    // Immutable setup/unretained S, also inherited by later backend generations.
    nominal: Instant,
    // Monotone alternative-start D until admission.
    decision: Instant,
    // One generation's measured wait for the already joined TCP actor.
    // This can authorize a competitor, never extend or expire setup.
    live_offer: Option<Instant>,
    budget: Duration,
    admission_budget: Duration,
    may_start_successor: bool,
    generation: u64,
    carrier: Option<CarrierPathInstanceId>,
    phase: Phase,
    terminal_deadline: Option<Instant>,
    // Full submissions can outlive S through T after a successor starts, no
    // successor can be attempted, or the peer sends the first MAX. Setup stays
    // bounded by S.
    retained: bool,
}

#[derive(Clone, Copy)]
struct PhaseObservation {
    ordinal: u8,
    key: RelayPathKey,
    generation: u64,
    carrier: Option<CarrierPathInstanceId>,
    phase: &'static str,
    retained: bool,
    nominal: Instant,
    observed_at: Instant,
}

impl Slot {
    fn expire_at(&mut self, at: Instant) {
        self.phase = Phase::Expired;
        self.terminal_deadline = Some(
            self.terminal_deadline
                .map_or(at, |previous| previous.min(at)),
        );
    }

    fn observation(&self, ordinal: u8, phase: &'static str) -> PhaseObservation {
        #[cfg(feature = "lab-diagnostics")]
        let observed_at = Instant::now();
        #[cfg(not(feature = "lab-diagnostics"))]
        let observed_at = self.nominal;
        PhaseObservation {
            ordinal,
            key: self.key,
            generation: self.generation,
            carrier: self.carrier,
            phase,
            retained: self.retained,
            nominal: self.nominal,
            observed_at,
        }
    }

    fn retain_until_logical_deadline(&mut self) {
        if self.phase == Phase::DecisionDue {
            self.phase = Phase::Submitted;
        }
        self.retained = true;
    }
}

/// One admitted TCP channel, with no second first-MAX receipt.
pub(in crate::runtime) struct GrantWait {
    pub(in crate::runtime) ordinal: u8,
    pub(in crate::runtime) key: RelayPathKey,
    pub(in crate::runtime) carrier: CarrierPathInstanceId,
    pub(in crate::runtime) admitted: Instant,
    pub(in crate::runtime) prior: Duration,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum NextLaunch {
    Create,
    Enroll,
    Wait,
}

struct State {
    closed: bool,
    admission_epoch: u64,
    slots: Vec<Option<Slot>>,
}

impl State {
    fn next_launch(&self) -> NextLaunch {
        let mut action = NextLaunch::Create;
        for slot in self.slots.iter().flatten() {
            match slot.phase {
                Phase::Admitted(_) => return NextLaunch::Wait,
                Phase::GrantUnconfirmed => action = NextLaunch::Enroll,
                _ => {}
            }
        }
        action
    }
}

struct Inner {
    session_id: SessionId,
    stream_id: StreamId,
    deadline: Instant,
    state: Mutex<State>,
    changed: Notify,
}

/// This value alone owns acquisition lifetime. It holds no native resources.
pub(in crate::runtime) struct InitialOpenAcquisition(Arc<Inner>);

#[derive(Clone)]
pub(in crate::runtime) struct InitialOpenAttempt {
    inner: Weak<Inner>,
    ordinal: u8,
}

/// A retry gets a new generation even on the same physical carrier.
#[derive(Clone)]
pub(in crate::runtime) struct InitialOpenBackend {
    attempt: InitialOpenAttempt,
    generation: u64,
}

impl Inner {
    fn event(&self, observation: PhaseObservation) {
        #[cfg(feature = "lab-diagnostics")]
        crate::lab_diagnostics::lab_diagnostic(
            "initial_acquisition",
            format_args!(
                "session_id={} stream_id={} ordinal={} underlay={:?} path_index={} generation={} carrier={:?} phase={} retained={} nominal_remaining_us={} logical_remaining_us={} observation_age_us={}",
                self.session_id.0,
                self.stream_id.0,
                observation.ordinal,
                observation.key.underlay,
                observation.key.index,
                observation.generation,
                observation.carrier,
                observation.phase,
                observation.retained,
                observation
                    .nominal
                    .saturating_duration_since(observation.observed_at)
                    .as_micros(),
                self.deadline
                    .saturating_duration_since(observation.observed_at)
                    .as_micros(),
                Instant::now()
                    .saturating_duration_since(observation.observed_at)
                    .as_micros(),
            ),
        );
        #[cfg(not(feature = "lab-diagnostics"))]
        let _ = (
            self.session_id,
            self.stream_id,
            observation.ordinal,
            observation.key,
            observation.generation,
            observation.carrier,
            observation.phase,
            observation.retained,
            observation.nominal,
            observation.observed_at,
        );
    }

    fn update_deadline(
        &self,
        ordinal: u8,
        slot: &mut Slot,
        now: Instant,
        observation: &mut Option<PhaseObservation>,
    ) -> Instant {
        if now >= self.deadline {
            slot.expire_at(self.deadline);
        } else if slot.phase == Phase::Setup && now >= slot.nominal {
            // Early retention can precede another backend generation. Its
            // new pair allocation/partial writes still own the original S.
            slot.expire_at(slot.nominal);
            *observation = Some(slot.observation(ordinal, "expired"));
        } else if slot.phase == Phase::Submitted && !slot.retained {
            if slot.may_start_successor && now >= slot.decision {
                slot.phase = Phase::DecisionDue;
                *observation = Some(slot.observation(ordinal, "decision_due"));
            } else if now >= slot.nominal {
                slot.expire_at(slot.nominal);
                *observation = Some(slot.observation(ordinal, "expired"));
            }
        }
        match slot.phase {
            Phase::Expired | Phase::Settled => {
                slot.terminal_deadline.expect("terminal initial deadline")
            }
            Phase::DecisionDue => self.deadline,
            Phase::Submitted | Phase::Admitted(_) | Phase::GrantUnconfirmed if slot.retained => {
                self.deadline
            }
            Phase::Submitted if slot.may_start_successor => slot.decision,
            _ => slot.nominal,
        }
    }
}

impl InitialOpenAcquisition {
    pub(in crate::runtime) fn new(
        session_id: SessionId,
        stream_id: StreamId,
        deadline: Instant,
        candidate_total: usize,
    ) -> Self {
        Self(Arc::new(Inner {
            session_id,
            stream_id,
            deadline,
            state: Mutex::new(State {
                closed: false,
                admission_epoch: 0,
                slots: (0..candidate_total).map(|_| None).collect(),
            }),
            changed: Notify::new(),
        }))
    }

    pub(in crate::runtime) fn launch_handle(&self) -> InitialOpenLaunch {
        let state = self.0.state.lock().expect("initial open lock");
        InitialOpenLaunch {
            inner: Arc::downgrade(&self.0),
            admission_epoch: state.admission_epoch,
            mode: state.next_launch(),
        }
    }

    pub(in crate::runtime) fn changed(&self) -> tokio::sync::futures::Notified<'_> {
        self.0.changed.notified()
    }

    pub(in crate::runtime) fn decision_deadline(&self, ordinal: u8) -> Option<Instant> {
        self.0
            .state
            .lock()
            .expect("initial open lock")
            .slots
            .get(usize::from(ordinal))
            .and_then(Option::as_ref)
            .and_then(|slot| match slot.phase {
                Phase::Setup if slot.may_start_successor => {
                    Some(slot.live_offer.unwrap_or(slot.nominal))
                }
                Phase::Setup => Some(slot.nominal),
                Phase::Submitted | Phase::DecisionDue if !slot.retained => {
                    Some(if slot.may_start_successor {
                        slot.decision
                    } else {
                        slot.nominal
                    })
                }
                Phase::Expired => slot.terminal_deadline,
                _ => None,
            })
    }

    #[cfg(test)]
    pub(in crate::runtime) fn has_admission(&self) -> bool {
        self.0
            .state
            .lock()
            .expect("initial open lock")
            .next_launch()
            != NextLaunch::Create
    }

    pub(in crate::runtime) fn admission_blocks_entry(&self) -> bool {
        self.0
            .state
            .lock()
            .expect("initial open lock")
            .next_launch()
            == NextLaunch::Wait
    }

    pub(in crate::runtime) fn sole_grant_wait(&self) -> Option<GrantWait> {
        let state = self.0.state.lock().expect("initial open lock");
        if state.admission_epoch != 1 {
            return None;
        }
        state.slots.iter().enumerate().find_map(|(index, slot)| {
            let slot = slot.as_ref()?;
            let Phase::Admitted(admitted) = slot.phase else {
                return None;
            };
            if slot.key.underlay != crate::protocol::UnderlayProtocol::Tcp {
                return None;
            }
            Some(GrantWait {
                ordinal: index as u8,
                key: slot.key,
                carrier: slot.carrier?,
                admitted,
                prior: slot.admission_budget,
            })
        })
    }

    /// The original remains admitted under T. Only a noncreating enrollment
    /// may enter, and the next actual first MAX immediately fences it again.
    pub(in crate::runtime) fn cover_unconfirmed_delivery(
        &self,
        wait: &GrantWait,
        probe: super::proof::PeerProbeWindow,
    ) -> bool {
        let mut state = self.0.state.lock().expect("initial open lock");
        let now = Instant::now();
        if state.closed
            || now >= self.0.deadline
            || probe.instance != wait.carrier
            || probe.since < wait.admitted
            || probe.until <= probe.since
            || now < probe.until
            || state.admission_epoch != 1
        {
            return false;
        }
        let Some(slot) = state
            .slots
            .get_mut(usize::from(wait.ordinal))
            .and_then(Option::as_mut)
            .filter(|s| {
                s.phase == Phase::Admitted(wait.admitted)
                    && s.carrier == Some(wait.carrier)
                    && s.key == wait.key
            })
        else {
            return false;
        };
        let observation = slot.observation(wait.ordinal, "grant_unconfirmed");
        slot.phase = Phase::GrantUnconfirmed;
        drop(state);
        self.0.event(observation);
        true
    }

    pub(in crate::runtime) fn expire_unsubmitted(&self, ordinal: u8) -> bool {
        let mut state = self.0.state.lock().expect("initial open lock");
        let now = Instant::now();
        let observation = state
            .slots
            .get_mut(usize::from(ordinal))
            .and_then(Option::as_mut)
            .filter(|slot| {
                matches!(slot.phase, Phase::Setup | Phase::Expired) && now >= slot.nominal
            })
            .map(|slot| {
                slot.expire_at(slot.nominal);
                slot.observation(ordinal, "setup_expired")
            });
        drop(state);
        let expired = observation.is_some();
        if let Some(observation) = observation {
            self.0.event(observation);
        }
        if expired {
            self.0.changed.notify_waiters();
        }
        expired
    }

    /// Finite reservation traversal found no actual successor. A fully
    /// submitted attempt then owns the existing logical deadline T; unsubmitted
    /// setup remains bounded by its original S. Return true only when the
    /// applicable terminal bound already expired.
    pub(in crate::runtime) fn exhaust_successors(&self, ordinal: u8) -> bool {
        let mut state = self.0.state.lock().expect("initial open lock");
        let mut observation = None;
        let expired = if let Some(slot) = state
            .slots
            .get_mut(usize::from(ordinal))
            .and_then(Option::as_mut)
            && !matches!(
                slot.phase,
                Phase::Settled | Phase::Admitted(_) | Phase::GrantUnconfirmed
            ) {
            let fully_submitted = matches!(slot.phase, Phase::Submitted | Phase::DecisionDue);
            slot.may_start_successor = false;
            if fully_submitted {
                slot.retain_until_logical_deadline();
            }
            observation = Some(slot.observation(ordinal, "alternatives_exhausted"));
            self.0
                .update_deadline(ordinal, slot, Instant::now(), &mut observation);
            slot.phase == Phase::Expired
        } else {
            false
        };
        drop(state);
        if let Some(observation) = observation {
            self.0.event(observation);
        }
        self.0.changed.notify_waiters();
        expired
    }

    pub(in crate::runtime) fn settle(&self, ordinal: u8) {
        let mut state = self.0.state.lock().expect("initial open lock");
        let observation = if let Some(slot) = state
            .slots
            .get_mut(usize::from(ordinal))
            .and_then(Option::as_mut)
        {
            slot.phase = Phase::Settled;
            let now = Instant::now();
            slot.terminal_deadline = Some(
                slot.terminal_deadline
                    .map_or(now, |previous| previous.min(now)),
            );
            Some(slot.observation(ordinal, "settled"))
        } else {
            None
        };
        drop(state);
        if let Some(observation) = observation {
            self.0.event(observation);
        }
        self.0.changed.notify_waiters();
    }

    /// A reserved successor can fail before its first-poll launch transition.
    /// Such a preparation must not orphan the predecessor's Due decision.
    pub(in crate::runtime) fn unstarted_predecessor(
        &self,
        ordinal: u8,
        predecessor: Option<u8>,
    ) -> Option<u8> {
        let state = self.0.state.lock().expect("initial open lock");
        if state
            .slots
            .get(usize::from(ordinal))
            .is_some_and(Option::is_some)
        {
            return None;
        }
        predecessor.filter(|previous| {
            state
                .slots
                .get(usize::from(*previous))
                .and_then(Option::as_ref)
                .is_some_and(|slot| slot.phase != Phase::Settled)
        })
    }

    pub(in crate::runtime) fn started_ordinals(&self) -> Vec<u8> {
        self.0
            .state
            .lock()
            .expect("initial open lock")
            .slots
            .iter()
            .enumerate()
            .filter_map(|(ordinal, slot)| slot.as_ref().map(|_| ordinal as u8))
            .collect()
    }

    pub(in crate::runtime) fn winner(&self, ordinal: u8) {
        let state = self.0.state.lock().expect("initial open lock");
        let observation = state
            .slots
            .get(usize::from(ordinal))
            .and_then(Option::as_ref)
            .map(|slot| slot.observation(ordinal, "winner"));
        drop(state);
        if let Some(observation) = observation {
            self.0.event(observation);
        }
    }
}

impl Drop for InitialOpenAcquisition {
    fn drop(&mut self) {
        self.0.state.lock().expect("initial open lock").closed = true;
        self.0.changed.notify_waiters();
    }
}

/// Prepared launch authority, used only at the successor future's first poll.
#[derive(Clone)]
pub(in crate::runtime) struct InitialOpenLaunch {
    inner: Weak<Inner>,
    admission_epoch: u64,
    mode: NextLaunch,
}

impl InitialOpenLaunch {
    pub(in crate::runtime) fn is_enrollment(&self) -> bool {
        self.mode == NextLaunch::Enroll
    }

    #[cfg(test)]
    pub(in crate::runtime) fn begin(
        &self,
        ordinal: u8,
        key: RelayPathKey,
        budget: Duration,
        admission_budget: Duration,
        may_start_successor: bool,
        predecessor: Option<u8>,
    ) -> Result<Option<InitialOpenAttempt>, RuntimeError> {
        self.begin_candidate(
            crate::runtime::stream::ReliableRelayReturnCandidate {
                ordinal,
                key,
                path_instance_id: None,
            },
            budget,
            admission_budget,
            may_start_successor,
            predecessor,
        )
    }

    pub(in crate::runtime) fn begin_candidate(
        &self,
        candidate: crate::runtime::stream::ReliableRelayReturnCandidate,
        budget: Duration,
        admission_budget: Duration,
        may_start_successor: bool,
        predecessor: Option<u8>,
    ) -> Result<Option<InitialOpenAttempt>, RuntimeError> {
        let inner = self
            .inner
            .upgrade()
            .ok_or(RuntimeError::ReliablePathRetired)?;
        let mut state = inner.state.lock().expect("initial open lock");
        let now = Instant::now();
        if state.closed || now >= inner.deadline {
            return Err(RuntimeError::PathOpenTimedOut);
        }
        let crate::runtime::stream::ReliableRelayReturnCandidate {
            key,
            ordinal,
            path_instance_id: expected,
        } = candidate;
        let mode = state.next_launch();
        #[cfg(feature = "lab-diagnostics")]
        let live_admission = mode != NextLaunch::Create;
        let intervening_admission = (predecessor.is_some() || self.is_enrollment())
            && state.admission_epoch != self.admission_epoch;
        if mode == NextLaunch::Wait || mode != self.mode || intervening_admission {
            // Any actual first MAX since this nominal decision fences its
            // prepared successor, including a retained publisher that settled
            // before this future's first poll. A new decision can retry.
            #[cfg(feature = "lab-diagnostics")]
            let observation = (state.admission_epoch, Instant::now());
            drop(state);
            #[cfg(feature = "lab-diagnostics")]
            crate::lab_diagnostics::lab_diagnostic(
                "initial_acquisition_fenced",
                format_args!(
                    "session_id={} stream_id={} ordinal={} underlay={:?} path_index={} predecessor={:?} decision_admission_epoch={} current_admission_epoch={} live_admission={} observation_age_us={}",
                    inner.session_id.0,
                    inner.stream_id.0,
                    ordinal,
                    key.underlay,
                    key.index,
                    predecessor,
                    self.admission_epoch,
                    observation.0,
                    live_admission,
                    Instant::now()
                        .saturating_duration_since(observation.1)
                        .as_micros(),
                ),
            );
            return Ok(None);
        }
        if state
            .slots
            .get(usize::from(ordinal))
            .is_none_or(Option::is_some)
        {
            return Err(RuntimeError::Protocol("initial ordinal launched twice"));
        }
        let mut previous_observation = None;
        if let Some(previous) = predecessor
            && let Some(slot) = state
                .slots
                .get_mut(usize::from(previous))
                .and_then(Option::as_mut)
        {
            inner.update_deadline(previous, slot, now, &mut previous_observation);
            if slot.phase == Phase::DecisionDue {
                slot.retain_until_logical_deadline();
                previous_observation = Some(slot.observation(previous, "retained"));
            } else if slot.phase == Phase::Setup
                && slot.may_start_successor
                && slot.live_offer.is_some_and(|at| now >= at)
            {
                // Publication to the actor can still be waiting for queue
                // space or for an earlier flush. It owns S, not T. Only
                // full submission can promote it to retained service.
                slot.may_start_successor = false;
                previous_observation = Some(slot.observation(previous, "competitor_entered"));
            } else if matches!(slot.phase, Phase::Setup | Phase::Submitted) {
                // A new backend can re-enter Setup before S while a nominal
                // successor is only prepared. Revalidate full submission at
                // actual entry; neither its reservation nor old D promotes it.
                drop(state);
                if let Some(observation) = previous_observation {
                    inner.event(observation);
                    inner.changed.notify_waiters();
                }
                return Ok(None);
            }
        }
        let nominal = (now + budget).min(inner.deadline);
        let slot = Slot {
            key,
            expected,
            nominal,
            decision: nominal,
            live_offer: None,
            budget,
            admission_budget,
            may_start_successor,
            generation: 0,
            carrier: None,
            phase: Phase::Setup,
            terminal_deadline: None,
            retained: false,
        };
        let observation = slot.observation(ordinal, "launched");
        state.slots[usize::from(ordinal)] = Some(slot);
        drop(state);
        if let Some(previous) = previous_observation {
            inner.event(previous);
        }
        inner.event(observation);
        inner.changed.notify_waiters();
        Ok(Some(InitialOpenAttempt {
            inner: Arc::downgrade(&inner),
            ordinal,
        }))
    }
}

impl InitialOpenAttempt {
    fn deadline(&self) -> Result<Instant, RuntimeError> {
        let inner = self
            .inner
            .upgrade()
            .ok_or(RuntimeError::ReliablePathRetired)?;
        let mut state = inner.state.lock().expect("initial open lock");
        if state.closed {
            return Err(RuntimeError::ReliablePathRetired);
        }
        let slot = state
            .slots
            .get_mut(usize::from(self.ordinal))
            .and_then(Option::as_mut)
            .ok_or(RuntimeError::ReliablePathRetired)?;
        let mut observation = None;
        let deadline = inner.update_deadline(self.ordinal, slot, Instant::now(), &mut observation);
        drop(state);
        if let Some(observation) = observation {
            inner.event(observation);
            inner.changed.notify_waiters();
        }
        Ok(deadline)
    }

    async fn expired(&self) -> RuntimeError {
        loop {
            let Some(inner) = self.inner.upgrade() else {
                return RuntimeError::ReliablePathRetired;
            };
            let changed = inner.changed.notified();
            tokio::pin!(changed);
            changed.as_mut().enable();
            let deadline = match self.deadline() {
                Ok(deadline) => deadline,
                Err(error) => return error,
            };
            if deadline <= Instant::now() {
                return RuntimeError::PathOpenTimedOut;
            }
            tokio::select! {
                biased;
                _ = &mut changed => {},
                _ = tokio::time::sleep_until(deadline) => {},
            }
        }
    }

    /// Covers raw acquisition and physical settlement, ending before the
    /// existing positive-target-credit wait. The caller owns/drop-scopes it.
    pub(in crate::runtime) async fn complete<T>(
        &self,
        mut operation: Pin<&mut impl Future<Output = Result<T, RuntimeError>>>,
    ) -> Result<T, RuntimeError> {
        tokio::select! {
            biased;
            result = &mut operation => result,
            error = self.expired() => Err(error),
        }
    }

    pub(in crate::runtime) fn validate(
        &self,
        session_id: SessionId,
        stream_id: StreamId,
    ) -> Result<(), RuntimeError> {
        let inner = self
            .inner
            .upgrade()
            .ok_or(RuntimeError::ReliablePathRetired)?;
        if inner.session_id != session_id || inner.stream_id != stream_id {
            return Err(RuntimeError::Protocol(
                "initial acquisition identity mismatch",
            ));
        }
        Ok(())
    }

    pub(in crate::runtime) fn timing(&self) -> Result<(Instant, Duration), RuntimeError> {
        let inner = self
            .inner
            .upgrade()
            .ok_or(RuntimeError::ReliablePathRetired)?;
        let state = inner.state.lock().expect("initial open lock");
        if state.closed {
            return Err(RuntimeError::ReliablePathRetired);
        }
        state
            .slots
            .get(usize::from(self.ordinal))
            .and_then(Option::as_ref)
            .map(|slot| (slot.nominal, slot.budget))
            .ok_or(RuntimeError::ReliablePathRetired)
    }

    pub(in crate::runtime) fn begin_backend(&self) -> Result<InitialOpenBackend, RuntimeError> {
        self.start_backend(None)
    }

    pub(super) fn begin_tcp_backend(
        &self,
        carrier: CarrierPathInstanceId,
        clock: Option<&PeerRoundTrip>,
    ) -> Result<InitialOpenBackend, RuntimeError> {
        let offer = clock.and_then(tcp_opportunity).map(|p| (carrier, p));
        self.start_backend(offer)
    }

    fn start_backend(
        &self,
        offer: Option<(CarrierPathInstanceId, Duration)>,
    ) -> Result<InitialOpenBackend, RuntimeError> {
        let inner = self
            .inner
            .upgrade()
            .ok_or(RuntimeError::ReliablePathRetired)?;
        let mut state = inner.state.lock().expect("initial open lock");
        if state.closed {
            return Err(RuntimeError::ReliablePathRetired);
        }
        let slot = state
            .slots
            .get_mut(usize::from(self.ordinal))
            .and_then(Option::as_mut)
            .ok_or(RuntimeError::ReliablePathRetired)?;
        if Instant::now() >= slot.nominal || matches!(slot.phase, Phase::Expired | Phase::Settled) {
            return Err(RuntimeError::PathOpenTimedOut);
        }
        slot.generation = slot
            .generation
            .checked_add(1)
            .ok_or(RuntimeError::Protocol(
                "initial backend generation exhausted",
            ))?;
        let live_offer = offer.and_then(|(id, interval)| {
            if !slot.may_start_successor
                || slot.expected != Some(id)
                || slot.key.underlay != crate::protocol::UnderlayProtocol::Tcp
            {
                return None;
            }
            Instant::now()
                .checked_add(interval.min(slot.admission_budget))
                .filter(|&at| at < slot.nominal)
        });
        let deadline_changed = slot.phase != Phase::Setup || slot.live_offer != live_offer;
        slot.live_offer = live_offer;
        slot.carrier = None;
        slot.phase = Phase::Setup;
        slot.terminal_deadline = None;
        let generation = slot.generation;
        drop(state);
        if deadline_changed {
            inner.changed.notify_waiters();
        }
        Ok(InitialOpenBackend {
            attempt: self.clone(),
            generation,
        })
    }
}

fn tcp_opportunity(clock: &PeerRoundTrip) -> Option<Duration> {
    clock
        .fresh_exchange_at(std::time::Instant::now())
        .map(|(sample, paired)| {
            // Use the same first-observation variation as the peer
            // estimator on a newly recovered carrier.
            let r = sample.elapsed.as_secs_f64() * 1000.0;
            paired.pto().min(PeerTiming::new(r, r / 2.0).pto())
        })
}

impl InitialOpenBackend {
    fn with_slot<T>(
        &self,
        update: impl FnOnce(
            &Inner,
            &mut Slot,
            &mut u64,
            &mut Option<PhaseObservation>,
        ) -> Result<T, RuntimeError>,
    ) -> Result<T, RuntimeError> {
        let inner = self
            .attempt
            .inner
            .upgrade()
            .ok_or(RuntimeError::ReliablePathRetired)?;
        let mut state = inner.state.lock().expect("initial open lock");
        if state.closed {
            return Err(RuntimeError::ReliablePathRetired);
        }
        let State {
            slots,
            admission_epoch,
            ..
        } = &mut *state;
        let slot = slots
            .get_mut(usize::from(self.attempt.ordinal))
            .and_then(Option::as_mut)
            .filter(|slot| slot.generation == self.generation)
            .ok_or(RuntimeError::ReliablePathRetired)?;
        let mut observation = None;
        let result = update(&inner, slot, admission_epoch, &mut observation);
        drop(state);
        if let Some(observation) = observation {
            inner.event(observation);
            inner.changed.notify_waiters();
        }
        result
    }

    pub(in crate::runtime) fn bind(
        &self,
        carrier: CarrierPathInstanceId,
    ) -> Result<(), RuntimeError> {
        self.with_slot(|_, slot, _, _| {
            if slot.expected.is_some_and(|id| id != carrier)
                || slot.carrier.is_some_and(|bound| bound != carrier)
            {
                return Err(RuntimeError::ReliablePathRetired);
            }
            if Instant::now() >= slot.nominal || slot.phase != Phase::Setup {
                return Err(RuntimeError::PathOpenTimedOut);
            }
            slot.carrier = Some(carrier);
            Ok(())
        })
    }

    pub(in crate::runtime) fn submitted(&self) -> Result<(), RuntimeError> {
        self.record_submission(None)
    }

    /// Only the TCP writer that flushed OPEN and MAX can supply this
    /// observation. A proxy's socket RTT does not reach the MPP peer.
    pub(super) fn submitted_tcp(
        &self,
        carrier: CarrierPathInstanceId,
        clock: &PeerRoundTrip,
    ) -> Result<(), RuntimeError> {
        let bound = tcp_opportunity(clock);
        self.record_submission(Some((carrier, bound)))
    }

    fn record_submission(
        &self,
        tcp: Option<(CarrierPathInstanceId, Option<Duration>)>,
    ) -> Result<(), RuntimeError> {
        self.with_slot(|_inner, slot, _, observation| {
            let now = Instant::now();
            if now >= slot.nominal || slot.phase != Phase::Setup || slot.carrier.is_none() {
                return Err(RuntimeError::PathOpenTimedOut);
            }
            let mut allowance = slot.admission_budget;
            if let Some((carrier, bound)) = tcp {
                if slot.key.underlay != crate::protocol::UnderlayProtocol::Tcp
                    || slot.carrier != Some(carrier)
                {
                    return Err(RuntimeError::ReliablePathRetired);
                }
                if let Some(duration) = bound {
                    allowance = allowance.min(duration);
                }
            }
            // Transport/path setup and both local OPEN/MAX writes are complete.
            // Price only the remaining admission exchange when another frozen
            // candidate can compete. D contracts, while setup S remains fixed.
            // If no successor exists, this complete native submission is
            // retained to T. A later backend cannot restart D, and Setup masks
            // retention until another full submission completes.
            if slot.may_start_successor {
                if let Some(at) = slot.live_offer.take() {
                    slot.decision = slot.decision.min(at);
                }
                slot.decision = now
                    .checked_add(allowance)
                    .map_or(slot.decision, |deadline| slot.decision.min(deadline));
            } else {
                slot.retained = true;
            }
            slot.phase = Phase::Submitted;
            *observation = Some(slot.observation(self.attempt.ordinal, "submitted"));
            Ok(())
        })
    }

    pub(in crate::runtime) fn admission(&self) -> Result<Instant, RuntimeError> {
        self.with_slot(|inner, slot, admission_epoch, observation| {
            let now = Instant::now();
            if matches!(slot.phase, Phase::Expired | Phase::Settled) || now >= inner.deadline {
                return Err(RuntimeError::PathOpenTimedOut);
            }
            if !matches!(slot.phase, Phase::Submitted | Phase::DecisionDue) {
                return Err(RuntimeError::Protocol(
                    "first MAX before submitted initial open",
                ));
            }
            *admission_epoch = admission_epoch
                .checked_add(1)
                .ok_or(RuntimeError::Protocol(
                    "initial admission observation exhausted",
                ))?;
            slot.phase = Phase::Admitted(now);
            // An actual first MAX proves that the remote peer accepted this
            // fully submitted open. Give its target-credit wait the existing
            // logical T even if coordinator work crossed its nominal S.
            slot.retained = true;
            *observation = Some(slot.observation(self.attempt.ordinal, "first_max"));
            Ok(inner.deadline)
        })
    }

    pub(in crate::runtime) fn deadline(&self) -> Result<Instant, RuntimeError> {
        self.with_slot(|inner, slot, _, observation| {
            Ok(inner.update_deadline(self.attempt.ordinal, slot, Instant::now(), observation))
        })
    }

    pub(in crate::runtime) async fn expired(&self) -> RuntimeError {
        loop {
            let Some(inner) = self.attempt.inner.upgrade() else {
                return RuntimeError::ReliablePathRetired;
            };
            let changed = inner.changed.notified();
            tokio::pin!(changed);
            changed.as_mut().enable();
            let deadline = match self.deadline() {
                Ok(deadline) => deadline,
                Err(error) => return error,
            };
            if deadline <= Instant::now() {
                return RuntimeError::PathOpenTimedOut;
            }
            tokio::select! {
                biased;
                _ = &mut changed => {},
                _ = tokio::time::sleep_until(deadline) => {},
            }
        }
    }

    /// The caller keeps/drop-scopes the native operation; no owned nesting.
    pub(in crate::runtime) async fn complete<T>(
        &self,
        mut operation: Pin<&mut impl Future<Output = Result<T, RuntimeError>>>,
    ) -> Result<T, RuntimeError> {
        tokio::select! {
            biased;
            result = &mut operation => result,
            error = self.expired() => Err(error),
        }
    }
}
