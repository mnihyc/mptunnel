use std::time::{Duration, Instant};

use super::flow::ReliableRelayFlowDecision;
use super::lifecycle::has_unattached_automatic_bulk_path;
use crate::model::capacity::min_reliable_service_quantum_bytes;
use crate::runtime::path::ClientPathContext;
use crate::runtime::stream::ReliableRelayRemoteSet;
use crate::scheduler::PathSnapshot;

/// Produced by real advances of one Product frontier. The duration is frozen
/// on the first byte, so another RTT sample cannot renew old work.
struct Turn {
    began: Instant,
    duration: Duration,
    bytes: u64,
}

#[derive(Default)]
struct Activity {
    current: Option<Turn>,
    previous: Option<(Instant, u64)>,
}

impl Activity {
    fn record(&mut self, now: Instant, period: Duration, delta: u64) {
        if delta == 0 {
            return;
        }
        if let Some(turn) = self.current.as_mut() {
            if now.saturating_duration_since(turn.began) < turn.duration {
                turn.bytes = turn.bytes.saturating_add(delta);
                return;
            }
            // Carry one complete period across a partial window. The
            // previous sample keeps its own absolute expiration.
            self.previous = turn
                .began
                .checked_add(turn.duration.saturating_mul(2))
                .filter(|&expires| now < expires)
                .map(|expires| (expires, turn.bytes));
        }
        self.current = Some(Turn {
            began: now,
            duration: period,
            bytes: delta,
        });
    }

    fn recent(&self, now: Instant) -> u64 {
        let Some(turn) = &self.current else {
            return 0;
        };
        let age = now.saturating_duration_since(turn.began);
        if age >= turn.duration.saturating_mul(2) {
            return 0;
        }
        if age >= turn.duration {
            return turn.bytes;
        }
        self.previous
            .filter(|&(until, _)| now < until)
            .map_or(turn.bytes, |(_, bytes)| turn.bytes.max(bytes))
    }
}

/// A stream owns its ordinary invitations. No reduction of this estimate
/// withdraws a pending attempt, revokes credit, or limits repair.
#[derive(Default)]
pub(super) struct OrdinaryDiscovery {
    request: Activity,
    response: Activity,
    response_began: Option<Instant>,
    topology: Option<(u64, bool)>,
    watching: bool,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(super) enum Invitations {
    All,
    AtMost(usize),
}

#[derive(Clone, Copy)]
pub(super) struct CurrentWork {
    pub(super) bytes: u64,
    pub(super) response_work: bool,
}

impl OrdinaryDiscovery {
    // A frame on a thin route may take longer than the priority
    // idle timeout. Account the first scoring flight once per response,
    // but accept support only from the current turn and active epoch.
    fn has_response_work(
        &mut self,
        now: Instant,
        period: Duration,
        advance: u64,
        received: u64,
        active: u64,
        quantum: usize,
    ) -> bool {
        if advance == 0 {
            return false;
        }
        let first = *self.response_began.get_or_insert(now);
        let turn = self.response.current.as_ref().map_or(0, |t| t.bytes);
        let surplus = received.saturating_sub(crate::model::capacity::PATH_OPEN_SCORE_BYTES as u64);
        now.saturating_duration_since(first) >= period
            && turn.min(active).min(surplus) >= quantum as u64
    }

    /// An absent observation leaves the ordinary opportunity unchanged.
    pub(super) fn observe(
        &mut self,
        now: Instant,
        timing: Option<PathSnapshot>,
        request: ReliableRelayFlowDecision,
        response: ReliableRelayFlowDecision,
        received: u64,
        quantum: usize,
    ) -> Option<CurrentWork> {
        let peer = timing?.peer_timing();
        if !peer.is_observed() || !peer.srtt_ms().is_finite() || peer.srtt_ms() <= 0.0 {
            return None;
        }
        let period = peer.pto();
        self.request.record(now, period, request.advance);
        self.response.record(now, period, response.advance);
        // Existing and recent demand overlap. The same membership can
        // serve both directions, so do not sum them either.
        Some(CurrentWork {
            bytes: self
                .request
                .recent(now)
                .max(self.response.recent(now))
                .max(request.outstanding as u64)
                .max(response.outstanding as u64),
            response_work: self.has_response_work(
                now,
                period,
                response.advance,
                received,
                response.current_epoch_bytes,
                quantum,
            ),
        })
    }

    pub(super) fn invitations(
        &mut self,
        context: &ClientPathContext,
        remotes: &ReliableRelayRemoteSet,
        work: Option<u64>,
        pending: usize,
    ) -> Invitations {
        // Only configuration and membership determine whether any slot
        // exists. Recheck actual authority whenever a proposal might use it.
        let generation = remotes.membership_generation();
        if self.topology.is_none_or(|(g, _)| g != generation) {
            self.topology = Some((
                generation,
                has_unattached_automatic_bulk_path(context, remotes),
            ));
        }
        if matches!(self.topology, Some((_, false))) {
            self.watching = false;
            return Invitations::AtMost(0);
        }
        let Some(bytes) = work else {
            return Invitations::All;
        };
        if !remotes.paths.iter().any(|r| {
            r.stream.product_admission_active()
                && !r.stream.request_control_frame_admission_is_closed()
                && context.relay_path_allows_automatic_bulk_use(r.key())
        }) {
            return Invitations::All;
        }
        self.watching = true;
        Invitations::AtMost(remaining(
            bytes,
            min_reliable_service_quantum_bytes(context.mux_limits),
            remotes.accepted_path_count(),
            pending,
        ))
    }

    /// A pause without a known missing range can be application silence.
    /// Always permit the first recovery attempt. On a subsequent turn,
    /// recent ordered TCP service can spare another speculative attachment.
    /// This observation cannot withhold any ACK, MAX, or copy opportunity.
    pub(super) fn check_silence(
        &self,
        context: &ClientPathContext,
        remotes: &ReliableRelayRemoteSet,
        delivered_at: Instant,
        attempted: Option<Instant>,
    ) -> bool {
        if !self.watching
            || remotes.accepted_path_count() >= context.tcp_paths.len() + context.udp_paths.len()
        {
            return false;
        }
        let since = attempted.unwrap_or(delivered_at);
        let mut live = 0;
        let mut verified = false;
        let mut measure = smallvec::SmallVec::<[_; 4]>::new();
        {
            let mut health = context.health().lock().expect("client path health lock");
            let now = Instant::now();
            for member in &remotes.paths {
                if member.stream.request_control_frame_admission_is_closed()
                    || !member.stream.product_admission_active()
                {
                    continue;
                }
                live += 1;
                let key = member.key();
                // QUIC control progress need not cover its data streams.
                if key.underlay != crate::protocol::UnderlayProtocol::Tcp
                    || !context.relay_path_allows_automatic_bulk_use(key)
                {
                    continue;
                }
                if let Some(record) = health.path_record_mut(key)
                    && let Some(view) = record.observe_silent_tcp(
                        member.path_instance_id,
                        member.attached_at,
                        since,
                        now,
                    )
                {
                    verified |= view.confirmed;
                    if view.request {
                        measure.push(&member.stream);
                    }
                }
            }
        }
        // A dropped request may cost another ordinary attempt. It cannot
        // supply a confirmation or grant an additional wait.
        for stream in measure {
            let _ = stream.enqueue_path_proof();
        }
        attempted.is_some() && live > 1 && verified
    }

    pub(super) fn watches_response(&self, received: u64, context: &ClientPathContext) -> bool {
        self.watching && received >= min_reliable_service_quantum_bytes(context.mux_limits) as u64
    }
}

fn remaining(bytes: u64, quantum: usize, accepted: usize, pending: usize) -> usize {
    // The first service already exists. Every proactive member beyond
    // it needs one minimum service quantum. Reserve once at launch.
    let additional = usize::try_from(bytes / quantum as u64).unwrap_or(usize::MAX);
    additional
        .saturating_add(1)
        .saturating_sub(accepted.saturating_add(pending))
}

#[cfg(test)]
#[path = "tests_service_demand.rs"]
mod tests;
