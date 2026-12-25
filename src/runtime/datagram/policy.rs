//! Carrier-neutral datagram deadlines, retry decisions, and errors.

use crate::model::capacity::{DATAGRAM_RESPONSE_DEADLINE_MULTIPLIER, TRANSPORT_TIMER_GRANULARITY};
use crate::runtime::error::RuntimeError;
use std::time::Duration;

/// One of two already eligible alternatives can first demonstrate
/// end-to-end service. This does not reserve a third payload transmission.
pub(super) struct RecoveryChoice<K> {
    pub(super) tested: K,
    pub(super) other: K,
    pub(super) proof: crate::runtime::path::proof::PeerProbeWindow,
    pub(super) answer: Option<crate::runtime::path::proof::PeerConfirmation>,
}

impl<K> RecoveryChoice<K> {
    /// An answer or the existing deadline permits the owner to recheck
    /// its choices. Neither gives the waiter an emission reservation.
    pub(super) fn ready(&mut self, now: tokio::time::Instant, waker: std::task::Waker) -> bool {
        if now >= self.proof.until {
            return true;
        }
        let Some(answer) = &mut self.answer else {
            return false;
        };
        if answer
            .as_mut()
            .poll(&mut std::task::Context::from_waker(&waker))
            .is_pending()
        {
            return false;
        }
        self.answer = None;
        true
    }
}

pub(super) fn check_budget(
    a: (
        crate::protocol::UnderlayProtocol,
        crate::model::timing::PeerTiming,
    ),
    b: (
        crate::protocol::UnderlayProtocol,
        crate::model::timing::PeerTiming,
    ),
    remaining: Duration,
) -> Option<(usize, Duration)> {
    use crate::model::timing::DatagramResponsePrice;
    let left = DatagramResponsePrice::measured(a.1)?;
    let right = DatagramResponsePrice::measured(b.1)?;
    if a.0 == crate::protocol::UnderlayProtocol::Tcp
        && let Some(wait) = left.validation_budget(right, remaining)
    {
        return Some((0, wait));
    }
    if b.0 == crate::protocol::UnderlayProtocol::Tcp
        && let Some(wait) = right.validation_budget(left, remaining)
    {
        return Some((1, wait));
    }
    None
}

pub(in crate::runtime) fn datagram_feedback_retry_budget(
    feedback_timeout: Duration,
    ttl_ms: u32,
    has_unattempted_alternative: bool,
) -> Duration {
    let ttl_budget = datagram_useful_ttl_budget(ttl_ms);
    if ttl_budget.is_zero() {
        return ttl_budget;
    }
    let feedback_timeout = feedback_timeout
        .max(TRANSPORT_TIMER_GRANULARITY)
        .min(ttl_budget);
    if has_unattempted_alternative {
        // One modeled pre-feedback response timeout leaves the remaining product
        // deadline for another path. The final attempt keeps the larger budget.
        feedback_timeout
    } else {
        feedback_timeout
            .saturating_mul(DATAGRAM_RESPONSE_DEADLINE_MULTIPLIER)
            .min(ttl_budget)
    }
}

fn datagram_useful_ttl_budget(ttl_ms: u32) -> Duration {
    let ttl = Duration::from_millis(u64::from(ttl_ms));
    if ttl.is_zero() {
        return ttl;
    }
    ttl
}

pub(in crate::runtime) fn datagram_remaining_ttl_ms(expires_at: tokio::time::Instant) -> u32 {
    let remaining = expires_at.saturating_duration_since(tokio::time::Instant::now());
    if remaining.is_zero() {
        return 0;
    }
    remaining.as_millis().max(1).min(u128::from(u32::MAX)) as u32
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(in crate::runtime) enum DatagramLocalRefusal {
    QueuePressure,
    QueueTooSmall,
    PacketTooLarge,
}

impl DatagramLocalRefusal {
    pub(in crate::runtime) fn description(self) -> &'static str {
        match self {
            Self::QueuePressure => "native datagram queue is occupied",
            Self::QueueTooSmall => "whole datagram exceeds native queue capacity",
            Self::PacketTooLarge => "datagram exceeds native packetization limits",
        }
    }
}

pub(in crate::runtime) enum DatagramPathSendError {
    /// A bounded local refusal. It grants no carrier or endpoint failure authority.
    NotAdmitted(DatagramLocalRefusal),
    /// Payload custody crossed an asynchronous writer; its outcome is not provably zero.
    EmissionUncertain(RuntimeError),
    PayloadLimitExceeded {
        limit: usize,
    },
    Timeout,
    /// QUIC Product-open settlement already applied its endpoint/exact scope.
    /// The association may reselect, but must not publish a second failure.
    #[cfg(test)]
    UdpPathOpen(RuntimeError),
    Runtime(RuntimeError),
}

impl DatagramPathSendError {
    pub(in crate::runtime) fn may_have_emitted(&self) -> bool {
        matches!(self, Self::EmissionUncertain(_))
    }

    pub(in crate::runtime) fn runtime(source: RuntimeError) -> Self {
        Self::Runtime(source)
    }
}
