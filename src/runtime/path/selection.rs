//! Path snapshots, ranking, and atomic selection.
//!
//! Selection consumes immutable evidence and keeps snapshot-rank-reserve
//! operations under one health lock when admission must be race-free.

use super::set::ClientPathContext;
#[cfg(all(test, feature = "lab-diagnostics"))]
use crate::lab_diagnostics::lab_diagnostic;
use crate::model::admission::{
    BulkPathCandidate, bulk_scheduling_horizon_bytes, bulk_striping_admitted_candidates,
};
use crate::model::capacity::{PATH_OPEN_SCORE_BYTES, reliable_bulk_product_windows};
use crate::model::carrier_rate_authority::CarrierRateAuthorityStamp;
use crate::model::path::{
    CarrierPathInstanceId, RelayPathInstance, RelayPathKey, RelayPathProofEpoch,
};
use crate::protocol::{PathMetricDirection, PathMetrics, UnderlayProtocol};
use crate::runtime::path::health::{ClientPathHealth, ClientPathHealthRecord, RelayPathLoadOwner};

use crate::runtime::path::model::{
    ClientPathObservation, PacketPathCandidate, PacketPathSelectionInput, UdpPathCandidate,
    UdpPathRuntimeModel, apply_bulk_latency_isolation, bulk_candidate_has_bulk_rate_evidence,
    bulk_candidate_has_fresh_native_carrier_rate_evidence, bulk_path_candidate,
    endpoint_only_reliable_startup_should_preserve_configured_order, health_observations,
    health_observations_inline, ordered_path_scores, ordered_path_scores_for_ttl,
    packet_path_snapshot, path_allows_automatic_bulk_use, path_can_be_auto_discovered,
    path_is_endpoint_only, path_metrics_from_snapshot, path_snapshot,
    reliable_reservation_should_use_endpoint_only_startup_order, reliable_stream_path_candidates,
    reliable_stream_startup_path_scores, udp_datagram_payload_limit_bytes,
    udp_observation_has_datagram_feedback, udp_path_has_realtime_model,
    udp_reliable_stream_loss_reinjection_penalty_ms,
};
use crate::runtime::path::state::RelayPathLoadLease;
use crate::runtime::stream::ReliableRelayReturnCandidate;
use crate::scheduler::{self, PathSnapshot, PathState as SchedulerPathState, TrafficClass};
use crate::transport::RateHint;
use smallvec::SmallVec;
use std::time::Instant;

enum OpeningInventory {
    FrozenPlan,
    Recovery,
}

struct OpeningQuote<T> {
    candidate: T,
    key: RelayPathKey,
    receipt_since: Option<Instant>,
    class: (bool, bool),
    owner: Option<RelayPathLoadOwner>,
    suspect: bool,
    cost_ms: f64,
    load: (u32, u32),
}

struct BulkPathCandidatesWithSnapshots {
    candidates: SmallVec<[BulkPathCandidate; 4]>,
    tcp_snapshots: Vec<PathSnapshot>,
    udp_snapshots: Vec<PathSnapshot>,
}

/// Queue and peer service belong to the attachment, outside the health lock.
/// Until the sender samples that output, both command lanes remain closed.
#[derive(Debug, Default, Clone, Copy)]
pub(in crate::runtime) struct RequestRelayOutputObservation {
    pub(in crate::runtime) tcp_peer_service:
        Option<crate::runtime::path::tcp::peer_service::TcpPeerServiceSnapshot>,
    pub(in crate::runtime) can_enqueue_frame: bool,
    pub(in crate::runtime) can_enqueue_stream_lane: bool,
    pub(in crate::runtime) carrier_pending_bytes: Option<u64>,
    pub(in crate::runtime) load_owned: bool,
}

/// One row per attached instance. The path owner records health and Native
/// authority together. The sender completes the same row after unlocking and
/// revalidates the selected intent before committing any work.
#[derive(Debug, Clone, Copy)]
pub(in crate::runtime) struct RequestRelayPathObservation {
    pub(in crate::runtime) output: RequestRelayOutputObservation,
    pub(in crate::runtime) instance: RelayPathInstance,
    pub(in crate::runtime) shared_snapshot: Option<PathSnapshot>,
    /// Only the configured rate can be borrowed from startup. Timing, load
    /// and service evidence belong to the live observation above.
    pub(in crate::runtime) initial_rate: Option<RateHint>,
    pub(in crate::runtime) has_bulk_model_evidence: bool,
    /// Only present for a fresh native sample validated against this attachment.
    pub(in crate::runtime) native_rate_proof_expires_at: Option<Instant>,
    pub(in crate::runtime) fresh_proof: Option<RelayPathProofEpoch>,
    /// Exact central Native token captured with the scheduling shape.
    pub(in crate::runtime) native_authority_stamp: Option<CarrierRateAuthorityStamp>,
    pub(in crate::runtime) native_authority_unavailable: bool,
    /// Optional per-candidate sliced payload quantum (<= the prepared frame's
    /// payload) when Guard-1 cold-path 1-RTT native quantum sizing narrows an
    /// unqualified multi-path QUIC (`0.9 * cwnd`) or higher-RTT TCP
    /// (`floor(0.9 * PATH_OPEN_SCORE_BYTES) + delivered_bytes`, capped by
    /// `0.9 * cwnd`) candidate (RFC Section 15.1).
    pub(in crate::runtime) sized_payload_bytes: Option<usize>,
    pub(in crate::runtime) guard1_ramp_limited: bool,
    pub(in crate::runtime) config_ordinal: usize,
    pub(in crate::runtime) member_ordinal: u16,
}

/// Exact attachment-owned Native input for one reliable request observation.
/// `Unavailable` is distinct from `NotApplicable`: a publish-capable QUIC
/// attachment must not borrow a stale health-cache shape while its own
/// authority is between activation and coherent-shape publication.
#[derive(Debug, Clone, Copy)]
// Keeping the validated native snapshot inline preserves a copy-only apply
// decision and avoids allocation in the path-selection ownership boundary.
#[allow(clippy::large_enum_variant)]
pub(in crate::runtime) enum ReliableRequestNativeShape {
    NotApplicable,
    Current(crate::runtime::path::authority::NativeCarrierSchedulingShapeSnapshot),
    Unavailable,
}

/// Recovery prices already enrolled outputs. Only new bulk placement needs
/// to rank the full configured fleet against them.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(in crate::runtime) enum RequestPathEvidenceScope {
    Attached,
    PreparedRecovery,
    BulkAdmission(usize),
}

impl RequestPathEvidenceScope {
    pub(in crate::runtime) fn for_original(payload_bytes: usize, bulk: bool) -> Self {
        if bulk {
            Self::BulkAdmission(payload_bytes)
        } else {
            Self::Attached
        }
    }
}

/// Coherent request-path evidence captured under one path-state lock.
#[derive(Debug)]
pub(in crate::runtime) struct ReliableRequestPathBatchObservation {
    pub(in crate::runtime) paths: SmallVec<[RequestRelayPathObservation; 4]>,
    pub(in crate::runtime) bulk_candidates: SmallVec<[BulkPathCandidate; 4]>,
    pub(in crate::runtime) latency_pressure: bool,
}

impl ClientPathContext {
    /// Observes packet-service-ready attachments under one coherent health
    /// lock and ranks them without reserving Product load or mutating queues.
    pub(in crate::runtime) fn ordered_packet_path_candidates(
        &self,
        inputs: &[PacketPathSelectionInput],
        packet_bytes: usize,
    ) -> Vec<PacketPathCandidate> {
        let now = Instant::now();
        let health = self.state.health().lock().expect("client path health lock");
        let mut candidates = inputs
            .iter()
            .copied()
            .filter_map(|input| {
                let attachment = input.attachment;
                let path = match attachment.key.underlay {
                    UnderlayProtocol::Tcp => self.tcp_path_spec(attachment.key.index),
                    UnderlayProtocol::Udp => self.udp_paths.get(attachment.key.index),
                }?;
                let mut observation = health
                    .path_record(attachment.key)?
                    .observation_for_instance_at(attachment.path_instance_id, now)?;
                let native_authority_stamp = match attachment.key.underlay {
                    UnderlayProtocol::Tcp => {
                        if input.native_scheduling_shape.is_some() {
                            return None;
                        }
                        None
                    }
                    UnderlayProtocol::Udp => {
                        if let Some(shape) = input.native_scheduling_shape {
                            let scope = shape.stamp().scope();
                            if scope.carrier_instance_id() != attachment.path_instance_id
                                || scope.direction() != PathMetricDirection::ClientToServer
                            {
                                return None;
                            }
                            // The ready attachment owns the exact authority.
                            // Use its coherent read directly so first-packet
                            // ranking does not wait for diagnostic health.
                            observation.native_scheduling_shape = Some(shape);
                            Some(shape.stamp())
                        } else {
                            // Generic projection callers may inspect a QUIC
                            // candidate without publishing packet ownership.
                            // The packet service always supplies the exact
                            // attachment authority and rejects `None` at its
                            // commit boundary.
                            None
                        }
                    }
                };
                let mut snapshot = packet_path_snapshot(path, attachment.key.index, observation);
                snapshot.active_flows = input.active_flows;
                let eta_ms =
                    scheduler::score_path(snapshot, TrafficClass::RealtimeDatagram, packet_bytes)?
                        .eta_ms;
                Some(PacketPathCandidate {
                    attachment,
                    snapshot,
                    eta_ms,
                    native_authority_stamp,
                })
            })
            .collect::<Vec<_>>();
        candidates.sort_by(|left, right| {
            scheduler::path_tier(left.snapshot)
                .cmp(&scheduler::path_tier(right.snapshot))
                .then_with(|| left.eta_ms.total_cmp(&right.eta_ms))
                .then_with(|| self.relay_path_key_order(left.attachment.key, right.attachment.key))
        });
        candidates
    }

    fn ranked_reliable_paths(
        &self,
        health: &ClientPathHealth,
        now: Instant,
        lane: TrafficClass,
        payload_bytes: usize,
    ) -> Vec<BulkPathCandidate> {
        let mut tcp = health_observations(&health.tcp, now);
        let mut udp = health_observations(&health.udp, now);
        apply_bulk_latency_isolation(&mut tcp, lane, self.mux_limits);
        apply_bulk_latency_isolation(&mut udp, lane, self.mux_limits);
        let mut candidates = reliable_stream_path_candidates(
            &self.tcp_paths,
            &tcp,
            &self.udp_paths,
            &udp,
            lane,
            payload_bytes,
        );
        let evidence_free_startup = reliable_reservation_should_use_endpoint_only_startup_order(
            &self.tcp_paths,
            &tcp,
            &self.udp_paths,
            &udp,
        );
        let no_bulk_delivery_yet = self
            .tcp_paths
            .iter()
            .chain(self.udp_paths.iter())
            .all(|path| path.metadata.initial_rate == crate::transport::RateHint::Unknown)
            && self.tcp_paths.iter().enumerate().all(|(index, path)| {
                !super::model::bulk_candidate_has_bulk_rate_evidence(
                    path,
                    tcp.get(index).copied().unwrap_or_default(),
                )
            })
            && self.udp_paths.iter().enumerate().all(|(index, path)| {
                !super::model::bulk_candidate_has_bulk_rate_evidence(
                    path,
                    udp.get(index).copied().unwrap_or_default(),
                )
            });
        let joined = |key| {
            health
                .path_record(key)
                .is_some_and(|record| record.can_open_on_current_carrier(now))
        };
        let use_initial_open_cost =
            lane.is_latency_sensitive() && (evidence_free_startup || no_bulk_delivery_yet);
        let class_idx = |snapshot: scheduler::PathSnapshot| {
            (usize::from(scheduler::path_is_backup(snapshot)) << 1)
                | usize::from(snapshot.policy.expensive)
        };
        let mut min_open_cost = [None::<f64>; 4];
        if use_initial_open_cost || lane == TrafficClass::Latency {
            for candidate in candidates.iter_mut().filter(|c| joined(c.key)) {
                if use_initial_open_cost {
                    candidate.eta_ms = scheduler::initial_open_cost_ms(candidate.snapshot, lane);
                }
                if lane == TrafficClass::Latency
                    && candidate.key.underlay == UnderlayProtocol::Udp
                    && health
                        .path_record(candidate.key)
                        .is_some_and(|r| r.quic_open_loss_is_current(now))
                {
                    // With no serialized payload, the ACK-eliciting
                    // opening itself is one packet in the loss model.
                    let bytes = if use_initial_open_cost {
                        0
                    } else {
                        payload_bytes
                    };
                    candidate.eta_ms +=
                        scheduler::quic_open_loss_increment_ms(candidate.snapshot, bytes);
                }
                let cost = candidate.eta_ms;
                if use_initial_open_cost && cost.is_finite() {
                    let slot = &mut min_open_cost[class_idx(candidate.snapshot)];
                    *slot = Some(slot.map_or(cost, |cur| cur.min(cost)));
                }
            }
        }
        candidates.sort_by(|left, right| {
            let left_live = joined(left.key);
            let right_live = joined(right.key);
            let common = scheduler::path_is_backup(left.snapshot)
                .cmp(&scheduler::path_is_backup(right.snapshot))
                .then_with(|| {
                    left.snapshot
                        .policy
                        .expensive
                        .cmp(&right.snapshot.policy.expensive)
                })
                .then_with(|| right_live.cmp(&left_live));
            let ranked = if evidence_free_startup || use_initial_open_cost {
                common
                    .then_with(|| {
                        if use_initial_open_cost && left_live && right_live {
                            let slot_min = min_open_cost[class_idx(left.snapshot)];
                            let left_slower = slot_min.is_some_and(|min| left.eta_ms > min * 1.25);
                            let right_slower =
                                slot_min.is_some_and(|min| right.eta_ms > min * 1.25);
                            left_slower.cmp(&right_slower).then_with(|| {
                                if left_slower {
                                    left.eta_ms.total_cmp(&right.eta_ms)
                                } else {
                                    std::cmp::Ordering::Equal
                                }
                            })
                        } else {
                            std::cmp::Ordering::Equal
                        }
                    })
                    .then_with(|| {
                        left.snapshot
                            .active_latency_sensitive_flows
                            .cmp(&right.snapshot.active_latency_sensitive_flows)
                    })
                    .then_with(|| left.snapshot.active_flows.cmp(&right.snapshot.active_flows))
            } else {
                common.then_with(|| left.eta_ms.total_cmp(&right.eta_ms))
            };
            ranked.then_with(|| self.relay_path_key_order(left.key, right.key))
        });
        candidates
    }

    pub(in crate::runtime) fn relay_path_allows_automatic_bulk_use(
        &self,
        key: RelayPathKey,
    ) -> bool {
        match key.underlay {
            UnderlayProtocol::Tcp => self.tcp_path_spec(key.index),
            UnderlayProtocol::Udp => self.udp_paths.get(key.index),
        }
        .is_some_and(path_allows_automatic_bulk_use)
    }

    #[cfg(test)]
    pub(in crate::runtime) fn automatic_bulk_path_count(
        &self,
        underlay: UnderlayProtocol,
        service_index: Option<usize>,
    ) -> usize {
        let paths = match underlay {
            UnderlayProtocol::Tcp => &self.tcp_paths,
            UnderlayProtocol::Udp => &self.udp_paths,
        };
        paths
            .iter()
            .enumerate()
            .filter(|(index, path)| {
                Some(*index) != service_index && path_allows_automatic_bulk_use(path)
            })
            .count()
    }

    pub(in crate::runtime) fn ordered_tcp_path_indices(
        &self,
        lane: TrafficClass,
        payload_bytes: usize,
    ) -> Vec<usize> {
        let observations = self.tcp_health_observations_for_lane(lane);
        let configured = endpoint_only_reliable_startup_should_preserve_configured_order(
            &self.tcp_paths,
            &observations,
            lane,
        );
        // TTL, attempted slots and physical admission are still outstanding.
        // Keep a complete inventory even when the first tier is known.
        let mut scores = if configured {
            ordered_path_scores(&self.tcp_paths, &observations, lane, payload_bytes)
        } else {
            reliable_stream_startup_path_scores(&self.tcp_paths, &observations, lane, payload_bytes)
        };
        scores.sort_by(|left, right| {
            let left_snapshot = path_snapshot(
                &self.tcp_paths[left.0],
                left.0,
                observations.get(left.0).copied().unwrap_or_default(),
            );
            let right_snapshot = path_snapshot(
                &self.tcp_paths[right.0],
                right.0,
                observations.get(right.0).copied().unwrap_or_default(),
            );
            scheduler::path_tier(left_snapshot)
                .cmp(&scheduler::path_tier(right_snapshot))
                .then_with(|| {
                    if configured {
                        std::cmp::Ordering::Equal
                    } else {
                        left.1.total_cmp(&right.1)
                    }
                })
                .then_with(|| {
                    self.relay_path_key_order(
                        RelayPathKey {
                            underlay: UnderlayProtocol::Tcp,
                            index: left.0,
                        },
                        RelayPathKey {
                            underlay: UnderlayProtocol::Tcp,
                            index: right.0,
                        },
                    )
                })
        });
        scores.into_iter().map(|(index, _)| index).collect()
    }

    pub(in crate::runtime) fn try_reserve_relay_path_load_if_unchanged(
        &self,
        instance: RelayPathInstance,
        lane: TrafficClass,
        expected_active_flows: u32,
        expected_active_latency_sensitive_flows: u32,
    ) -> Option<RelayPathLoadLease> {
        let now = Instant::now();
        let mut health = self.state.health().lock().expect("client path health lock");
        let current = health.path_record_mut(instance.key)?;
        // Topology and carrier credit are revalidated by the sender. This
        // conditional claim fences only the shared load that influenced the
        // score; a still-attached Suspect path remains usable as before.
        if current.active_flows != expected_active_flows
            || current.active_latency_sensitive_flows != expected_active_latency_sensitive_flows
        {
            return None;
        }
        let owner = RelayPathLoadOwner::ExactInstance(instance.path_instance_id);
        if !current.reserve_load_for_owner(owner, lane, now) {
            return None;
        }
        drop(health);
        Some(RelayPathLoadLease::new(
            self.state.clone(),
            instance.key,
            owner,
            lane,
            self.tcp_carrier_groups.clone(),
        ))
    }

    #[cfg(test)]
    pub(in crate::runtime) fn reserve_reliable_stream_path(
        &self,
        lane: TrafficClass,
        payload_bytes: usize,
        excluded: &[RelayPathKey],
    ) -> Option<RelayPathLoadLease> {
        let mut health = self.state.health().lock().expect("client path health lock");
        let now = Instant::now();
        let mut candidates = self.ranked_reliable_paths(&health, now, lane, payload_bytes);
        candidates.retain(|candidate| !excluded.contains(&candidate.key));
        #[cfg(feature = "lab-diagnostics")]
        for (rank, candidate) in candidates.iter().enumerate() {
            lab_diagnostic(
                "reliable_stream_initial_path_candidate",
                format_args!(
                    "lane={:?} payload_bytes={} rank={} path_underlay={:?} path_index={} eta_ms={:.3} state={:?} active_flows={} active_latency_flows={} queue_bytes={} data_level_queue_bytes={} bytes_in_flight={} inflight_limit={} delivery_rate_bps={:.0} pacing_rate_bps={:.0} app_limited={} liveness_evidence={} path_proof_evidence={} ack_data_evidence={} bulk_rate_evidence={} sender_delivery_evidence={}",
                    lane,
                    payload_bytes,
                    rank,
                    candidate.key.underlay,
                    candidate.key.index,
                    candidate.eta_ms,
                    candidate.snapshot.state,
                    candidate.snapshot.active_flows,
                    candidate.snapshot.active_latency_sensitive_flows,
                    candidate.snapshot.queue_bytes,
                    candidate.snapshot.data_level_queue_bytes,
                    candidate.snapshot.bytes_in_flight,
                    candidate.snapshot.carrier_inflight_limit_bytes,
                    candidate.snapshot.delivery_rate_bps,
                    candidate.snapshot.pacing_rate_bps,
                    candidate.snapshot.app_limited,
                    candidate.has_liveness_evidence,
                    candidate.has_path_proof_evidence,
                    candidate.has_ack_data_evidence,
                    candidate.has_bulk_rate_evidence,
                    candidate.has_sender_delivery_evidence,
                ),
            );
        }
        let selected = candidates.first()?.key;
        let owner = match selected.underlay {
            UnderlayProtocol::Tcp => health
                .tcp
                .get_mut(selected.index)?
                .reserve_current_load(lane, now),
            UnderlayProtocol::Udp => health
                .udp
                .get_mut(selected.index)?
                .reserve_current_load(lane, now),
        };
        let owner = owner?;
        #[cfg(feature = "lab-diagnostics")]
        lab_diagnostic(
            "reliable_stream_initial_path_selected",
            format_args!(
                "lane={:?} payload_bytes={} path_underlay={:?} path_index={} candidate_count={}",
                lane,
                payload_bytes,
                selected.underlay,
                selected.index,
                candidates.len(),
            ),
        );
        Some(RelayPathLoadLease::new(
            self.state.clone(),
            selected,
            owner,
            lane,
            self.tcp_carrier_groups.clone(),
        ))
    }

    pub(in crate::runtime) fn ordered_reliable_path_keys(
        &self,
        lane: TrafficClass,
        payload_bytes: usize,
    ) -> Vec<RelayPathKey> {
        let health = self.state.health().lock().expect("client path health lock");
        self.ranked_reliable_paths(&health, Instant::now(), lane, payload_bytes)
            .into_iter()
            .map(|candidate| candidate.key)
            .collect()
    }

    /// CREATE and a new attachment for a stalled interactive exchange
    /// both need a round trip before the new member is useful. The caller
    /// owns the inventory and still revalidates the actual reservation.
    fn latency_open_order<T: Copy>(
        &self,
        slots: &[T],
        inventory: OpeningInventory,
        identify: impl Fn(T) -> (RelayPathKey, Option<CarrierPathInstanceId>),
    ) -> Vec<T> {
        let health = self.state.health().lock().expect("client path health lock");
        let now = Instant::now();
        let mut quotes = Vec::with_capacity(slots.len());
        for &candidate in slots {
            let (key, frozen_instance) = identify(candidate);
            let record = health.path_record(key).expect("configured return slot");
            let path = match key.underlay {
                UnderlayProtocol::Tcp => &self.tcp_paths[key.index],
                UnderlayProtocol::Udp => &self.udp_paths[key.index],
            };
            let owner = record
                .available_load_owner_at(now)
                .filter(|_| frozen_instance.is_none_or(|id| record.path_instance_id() == Some(id)));
            // A CREATE plan accounts for every elected ordinal, even
            // one that has become unavailable. Recovery can spend only
            // one turn. Exclude a slot that cannot reserve its load.
            if owner.is_none() && matches!(inventory, OpeningInventory::Recovery) {
                continue;
            }
            let backup = path.metadata.policy.backup
                || record.peer_usage == Some(crate::protocol::PathUsage::Backup);
            let class = (backup, path.metadata.policy.expensive);
            let mut quote = OpeningQuote {
                candidate,
                key,
                receipt_since: None,
                class,
                owner,
                suspect: false,
                cost_ms: f64::INFINITY,
                load: (record.active_latency_sensitive_flows, record.active_flows),
            };
            if matches!(owner, Some(RelayPathLoadOwner::ExactInstance(_))) {
                let observation = record.observation_at(now);
                let (snapshot, bytes) =
                    super::model::opening_projection(path, key.index, observation);
                let peer = snapshot.peer_timing();
                let mut measured = None;
                if key.underlay == UnderlayProtocol::Tcp
                    && let Some(clock) = &record.peer_timing
                {
                    (measured, quote.receipt_since) = clock.opening_exchange(now, peer);
                }
                quote.suspect = snapshot.state == SchedulerPathState::Suspect;
                quote.cost_ms = scheduler::exchange_cost_ms(
                    snapshot,
                    measured.unwrap_or_else(|| peer.srtt_ms()),
                    bytes,
                    key.underlay == UnderlayProtocol::Udp && record.quic_open_loss_is_current(now),
                );
            }
            quotes.push(quote);
        }
        drop(health);
        // Replacement takes the member lock before health. Read the
        // exact FIFO only after releasing health. Its RTT can already
        // include waiting charged by the native quote, so take the max.
        for q in &mut quotes {
            if let Some(since) = q.receipt_since
                && let Some(RelayPathLoadOwner::ExactInstance(id)) = q.owner
                && let Some(ms) = self.tcp_sessions[q.key.index].busy_exchange_ms(id, since, now)
            {
                q.cost_ms = q.cost_ms.max(ms);
            }
        }
        quotes.sort_unstable_by(|a, b| {
            let setup = |q: &OpeningQuote<T>| q.owner == Some(RelayPathLoadOwner::ProspectiveOpen);
            a.class
                .cmp(&b.class)
                .then_with(|| a.owner.is_none().cmp(&b.owner.is_none()))
                .then_with(|| setup(a).cmp(&setup(b)))
                .then_with(|| a.suspect.cmp(&b.suspect))
                .then_with(|| a.cost_ms.total_cmp(&b.cost_ms))
                .then_with(|| a.load.cmp(&b.load))
                .then_with(|| self.relay_path_key_order(a.key, b.key))
        });
        quotes.into_iter().map(|q| q.candidate).collect()
    }

    fn path_slot_index(&self, key: RelayPathKey) -> usize {
        match key.underlay {
            UnderlayProtocol::Tcp => key.index,
            UnderlayProtocol::Udp => self.tcp_paths.len() + key.index,
        }
    }

    /// Initial CREATE uses every elected ordinal. Ordinary discovery can
    /// exclude all backups while a regular carrier is still establishing.
    /// Latency prices the elected exchanges. Other lanes retain their
    /// discovery preference. Neither changes the signed return plan.
    pub(in crate::runtime) fn initial_open_order(
        &self,
        frozen: &[ReliableRelayReturnCandidate],
        lane: TrafficClass,
    ) -> Vec<ReliableRelayReturnCandidate> {
        if lane == TrafficClass::Latency {
            return self.latency_open_order(frozen, OpeningInventory::FrozenPlan, |slot| {
                (slot.key, slot.path_instance_id)
            });
        }
        let health = self.state.health().lock().expect("client path health lock");
        let now = Instant::now();
        let ranked = self.ranked_reliable_paths(&health, now, lane, PATH_OPEN_SCORE_BYTES);
        let mut priorities = vec![None; self.tcp_paths.len() + self.udp_paths.len()];
        for (i, row) in ranked.iter().enumerate() {
            priorities[self.path_slot_index(row.key)] = Some(i);
        }
        let mut rows = frozen
            .iter()
            .map(|&candidate| {
                let key = candidate.key;
                let record = health.path_record(key).expect("configured return slot");
                let policy = match key.underlay {
                    UnderlayProtocol::Tcp => self.tcp_paths[key.index].metadata.policy,
                    UnderlayProtocol::Udp => self.udp_paths[key.index].metadata.policy,
                };
                let class = (
                    policy.backup || record.peer_usage == Some(crate::protocol::PathUsage::Backup),
                    policy.expensive,
                );
                let owner = record.available_load_owner_at(now).filter(|_| {
                    candidate
                        .path_instance_id
                        .is_none_or(|id| record.path_instance_id() == Some(id))
                });
                let priority = priorities[self.path_slot_index(key)]
                    .unwrap_or(ranked.len() + usize::from(candidate.ordinal));
                (priority, class, owner, candidate)
            })
            .collect::<Vec<_>>();
        drop(health);
        rows.sort_unstable_by_key(|row| (row.1, row.0));
        let mut order = Vec::with_capacity(frozen.len());
        for group in rows.chunk_by(|a, b| a.1 == b.1) {
            let mut eligible = group
                .iter()
                .filter(|row| matches!(row.2, Some(RelayPathLoadOwner::ExactInstance(_))))
                .chain(
                    group
                        .iter()
                        .filter(|row| row.2 == Some(RelayPathLoadOwner::ProspectiveOpen)),
                );
            for row in group {
                // Ineligible slots retain their position for independent
                // reservation checks. No scoring observation settles a slot.
                let selected = if row.2.is_some() {
                    eligible.next().expect("one row for each eligible ordinal")
                } else {
                    row
                };
                order.push(selected.3);
            }
        }
        order
    }

    pub(in crate::runtime) fn ordered_tcp_reinjection_path_indices(
        &self,
        current_path_index: Option<usize>,
        lane: TrafficClass,
        payload_bytes: usize,
    ) -> Vec<usize> {
        let observations = self.tcp_health_observations_for_lane(lane);
        let scores = ordered_path_scores(&self.tcp_paths, &observations, lane, payload_bytes);
        if lane != TrafficClass::Throughput {
            return scores.into_iter().map(|(index, _)| index).collect();
        }
        let current_eta = current_path_index.and_then(|current_path_index| {
            scores
                .iter()
                .find_map(|(index, eta)| (*index == current_path_index).then_some(*eta))
        });
        let has_active_survivor = scores.iter().any(|(index, _)| {
            Some(*index) != current_path_index
                && observations
                    .get(*index)
                    .is_some_and(|observation| observation.state == SchedulerPathState::Active)
        });
        scores
            .into_iter()
            .filter(|(index, eta)| {
                Some(*index) != current_path_index
                    && current_eta.is_none_or(|current| *eta < current)
                    && (!has_active_survivor
                        || observations.get(*index).is_some_and(|observation| {
                            observation.state == SchedulerPathState::Active
                        }))
            })
            .map(|(index, _)| index)
            .collect()
    }

    pub(in crate::runtime) fn ordered_udp_stream_reinjection_path_indices(
        &self,
        current_path_index: Option<usize>,
        lane: TrafficClass,
        payload_bytes: usize,
    ) -> Vec<usize> {
        let now = Instant::now();
        let mut observations = health_observations(
            &self
                .state
                .health()
                .lock()
                .expect("client path health lock")
                .udp,
            now,
        );
        apply_bulk_latency_isolation(&mut observations, lane, self.mux_limits);
        let mut scores = ordered_path_scores(&self.udp_paths, &observations, lane, payload_bytes);
        if endpoint_only_reliable_startup_should_preserve_configured_order(
            &self.udp_paths,
            &observations,
            lane,
        ) {
            scores.sort_by_key(|&(index, _)| {
                let path = path_snapshot(&self.udp_paths[index], index, observations[index]);
                (scheduler::path_tier(path), index)
            });
        }
        scores
            .into_iter()
            .filter(|(index, _)| Some(*index) != current_path_index)
            .filter(|(index, _)| {
                lane != TrafficClass::Throughput
                    || !observations
                        .iter()
                        .enumerate()
                        .any(|(candidate, observation)| {
                            Some(candidate) != current_path_index
                                && observation.state == SchedulerPathState::Active
                        })
                    || observations
                        .get(*index)
                        .is_some_and(|observation| observation.state == SchedulerPathState::Active)
            })
            .map(|(index, _)| index)
            .collect()
    }

    pub(in crate::runtime) fn ordered_reliable_reinjection_path_keys(
        &self,
        current_tcp_path_index: Option<usize>,
        current_udp_path_index: Option<usize>,
        lane: TrafficClass,
        payload_bytes: usize,
    ) -> Vec<RelayPathKey> {
        let candidates = self
            .ordered_tcp_reinjection_path_indices(current_tcp_path_index, lane, payload_bytes)
            .into_iter()
            .map(|index| RelayPathKey {
                underlay: UnderlayProtocol::Tcp,
                index,
            })
            .chain(
                self.ordered_udp_stream_reinjection_path_indices(
                    current_udp_path_index,
                    lane,
                    payload_bytes,
                )
                .into_iter()
                .map(|index| RelayPathKey {
                    underlay: UnderlayProtocol::Udp,
                    index,
                }),
            )
            .collect::<Vec<_>>();
        if lane == TrafficClass::Latency {
            return self
                .latency_open_order(&candidates, OpeningInventory::Recovery, |key| (key, None));
        }
        // A telemetry publisher may change the next observation. Price
        // every survivor once, before sorting, on one health read.
        let health = self.state.health().lock().expect("client path health lock");
        let now = Instant::now();
        let mut ranked = candidates
            .into_iter()
            .filter_map(|key| {
                let path = match key.underlay {
                    UnderlayProtocol::Tcp => self.tcp_path_spec(key.index)?,
                    UnderlayProtocol::Udp => self.udp_paths.get(key.index)?,
                };
                let record = health.path_record(key)?;
                // A failed exact instance can still be Suspect. A
                // prospective OPEN, unlike that instance, can take a lease.
                record.available_load_owner_at(now)?;
                let snapshot = path_snapshot(path, key.index, record.observation_at(now));
                let score = scheduler::score_path(snapshot, lane, payload_bytes)?;
                Some((key, scheduler::path_tier(snapshot), score.eta_ms))
            })
            .collect::<Vec<_>>();
        drop(health);
        ranked.sort_by(|a, b| {
            a.1.cmp(&b.1)
                .then_with(|| a.2.total_cmp(&b.2))
                .then_with(|| self.relay_path_key_order(a.0, b.0))
        });
        ranked.into_iter().map(|(key, _, _)| key).collect()
    }

    pub(in crate::runtime) fn ordered_reliable_bulk_striping_path_keys(
        &self,
        payload_bytes: usize,
    ) -> Vec<RelayPathKey> {
        let health = self.state.health().lock().expect("client path health lock");
        let candidates = self.reliable_bulk_path_candidates(&health, payload_bytes);
        drop(health);
        self.admitted_bulk_keys(candidates, payload_bytes)
    }

    fn admitted_bulk_keys(
        &self,
        candidates: SmallVec<[BulkPathCandidate; 4]>,
        payload_bytes: usize,
    ) -> Vec<RelayPathKey> {
        bulk_striping_admitted_candidates(
            candidates,
            payload_bytes,
            self.mux_limits,
            |left, right| self.relay_path_key_order(left, right),
        )
        .into_iter()
        .map(|candidate| candidate.key)
        .collect()
    }

    /// One observation supplies both the established opening order and
    /// the remaining opportunities to acquire a proof. A reliable
    /// claimant can acquire proof. A datagram lease cannot, even though
    /// its load and priority still count in every service decision.
    pub(in crate::runtime) fn reliable_bulk_invitations(
        &self,
    ) -> (
        Vec<RelayPathKey>,
        Vec<(RelayPathKey, CarrierPathInstanceId)>,
    ) {
        let health = self.state.health().lock().expect("client path health lock");
        let candidates = self.reliable_bulk_path_candidates(&health, PATH_OPEN_SCORE_BYTES);
        let regular = candidates
            .iter()
            .any(|c| !scheduler::path_is_backup(c.snapshot));
        let mut unmeasured = candidates
            .iter()
            .filter(|c| {
                !c.has_bulk_rate_evidence && (!regular || !scheduler::path_is_backup(c.snapshot))
            })
            .filter(|c| {
                c.snapshot.active_flows == 0
                    || (!c.has_path_proof_evidence
                        && health
                            .path_record(c.key)
                            .is_some_and(ClientPathHealthRecord::datagram_load_only))
            })
            .map(|c| {
                (
                    c.key,
                    c.eta_ms,
                    c.snapshot.active_flows == 0,
                    health
                        .path_record(c.key)
                        .and_then(|record| record.path_instance_id()),
                )
            })
            .collect::<SmallVec<[_; 4]>>();
        drop(health);
        let mut ranked = self.admitted_bulk_keys(candidates, PATH_OPEN_SCORE_BYTES);
        if unmeasured.is_empty() {
            return (ranked, Vec::new());
        }
        unmeasured.sort_unstable_by(|a, b| {
            a.1.total_cmp(&b.1)
                .then_with(|| self.relay_path_key_order(a.0, b.0))
        });
        let mut named: SmallVec<[bool; 16]> =
            smallvec::smallvec![false; self.tcp_paths.len() + self.udp_paths.len()];
        let mut claim = |key| !std::mem::replace(&mut named[self.path_slot_index(key)], true);
        let mut first = Vec::with_capacity(ranked.len() + unmeasured.len());
        for &(key, _, idle, _) in &unmeasured {
            if idle && claim(key) {
                first.push(key);
            }
        }
        ranked.retain(|&key| claim(key));
        first.extend(ranked);
        // Keep these behind every existing choice, including the usual
        // preferred transport. Only spare invitations can reach them.
        let remaining = unmeasured
            .into_iter()
            .filter_map(|(key, _, _, instance)| claim(key).then_some((key, instance?)))
            .collect();
        (first, remaining)
    }

    /// Revalidate the conditional tail offer while holding the same
    /// health lock that will charge the lease. A peer can change its
    /// preference between the invitation and this attempt.
    pub(super) fn can_claim_datagram_invitation(
        &self,
        health: &ClientPathHealth,
        key: RelayPathKey,
        expected: CarrierPathInstanceId,
    ) -> bool {
        let Some(record) = health.path_record(key) else {
            return false;
        };
        if record.path_instance_id() != Some(expected)
            || !record.datagram_load_only()
            || record.path_proof_success
        {
            return false;
        }
        let Some(path) = (match key.underlay {
            UnderlayProtocol::Tcp => self.tcp_path_spec(key.index),
            UnderlayProtocol::Udp => self.udp_paths.get(key.index),
        }) else {
            return false;
        };
        let now = Instant::now();
        let observed = record.observation_at(now);
        if !path_can_be_auto_discovered(path, observed)
            || bulk_candidate_has_bulk_rate_evidence(path, observed)
        {
            return false;
        }
        // Only a peer backup depends on every other available choice.
        // Test the same eligibility as discovery, without sorting again.
        record.peer_usage != Some(crate::protocol::PathUsage::Backup)
            || !self
                .tcp_paths
                .iter()
                .zip(&health.tcp)
                .chain(self.udp_paths.iter().zip(&health.udp))
                .any(|(path, candidate)| {
                    candidate.peer_usage != Some(crate::protocol::PathUsage::Backup)
                        && path_can_be_auto_discovered(path, candidate.observation_at(now))
                })
    }

    fn reliable_bulk_path_candidates(
        &self,
        health: &ClientPathHealth,
        payload_bytes: usize,
    ) -> SmallVec<[BulkPathCandidate; 4]> {
        let now = Instant::now();
        let tcp_observations = health_observations_inline(&health.tcp, now);
        let udp_observations = health_observations_inline(&health.udp, now);
        self.reliable_bulk_path_candidates_and_snapshots_from_observations(
            payload_bytes,
            &tcp_observations,
            &udp_observations,
        )
        .candidates
    }

    fn reliable_bulk_path_candidates_and_snapshots_from_observations(
        &self,
        payload_bytes: usize,
        tcp_observations: &[ClientPathObservation],
        udp_observations: &[ClientPathObservation],
    ) -> BulkPathCandidatesWithSnapshots {
        let scoring_payload_bytes = bulk_scheduling_horizon_bytes(payload_bytes, self.mux_limits);
        let per_output_limit =
            reliable_bulk_product_windows(self.mux_limits).per_output_product_limit_bytes;
        let mut tcp_snapshots = Vec::with_capacity(self.tcp_paths.len());
        tcp_snapshots.extend(self.tcp_paths.iter().enumerate().map(|(index, path)| {
            let observation = tcp_observations.get(index).copied().unwrap_or_default();
            path_snapshot(path, index, observation)
        }));
        let mut udp_snapshots = Vec::with_capacity(self.udp_paths.len());
        udp_snapshots.extend(self.udp_paths.iter().enumerate().map(|(index, path)| {
            let observation = udp_observations.get(index).copied().unwrap_or_default();
            path_snapshot(path, index, observation)
        }));
        let mut tcp_scores =
            SmallVec::<[(usize, f64, bool); 16]>::with_capacity(tcp_snapshots.len());
        tcp_scores.extend(
            tcp_snapshots
                .iter()
                .enumerate()
                .filter_map(|(index, &snapshot)| {
                    scheduler::score_path(snapshot, TrafficClass::Throughput, scoring_payload_bytes)
                        .map(|score| (index, score.eta_ms, scheduler::path_is_backup(snapshot)))
                }),
        );
        tcp_scores.sort_by(|left, right| {
            left.2.cmp(&right.2).then_with(|| {
                left.1
                    .total_cmp(&right.1)
                    .then_with(|| left.0.cmp(&right.0))
            })
        });
        let mut udp_scores =
            SmallVec::<[(usize, f64, bool); 16]>::with_capacity(udp_snapshots.len());
        udp_scores.extend(
            udp_snapshots
                .iter()
                .enumerate()
                .filter_map(|(index, &snapshot)| {
                    scheduler::score_path(snapshot, TrafficClass::Throughput, scoring_payload_bytes)
                        .map(|score| (index, score.eta_ms, scheduler::path_is_backup(snapshot)))
                }),
        );
        udp_scores.sort_by(|left, right| {
            left.2.cmp(&right.2).then_with(|| {
                left.1
                    .total_cmp(&right.1)
                    .then_with(|| left.0.cmp(&right.0))
            })
        });
        let mut candidates = SmallVec::with_capacity(tcp_scores.len() + udp_scores.len());
        candidates.extend(
            tcp_scores
                .into_iter()
                .filter_map(|(index, eta_ms, _)| {
                    let path = self.tcp_paths.get(index)?;
                    let observation = tcp_observations.get(index).copied().unwrap_or_default();
                    let mut snapshot = tcp_snapshots[index];
                    // Global discovery has no exact stream/output debt yet. Publish the
                    // configured Product envelope only as its planning projection; the
                    // request-local snapshot and apply transaction later replace it
                    // with exact-instance authority and debt.
                    snapshot.data_level_limit_bytes = per_output_limit;
                    path_can_be_auto_discovered(path, observation).then_some(bulk_path_candidate(
                        RelayPathKey {
                            underlay: UnderlayProtocol::Tcp,
                            index,
                        },
                        eta_ms,
                        path,
                        observation,
                        snapshot,
                    ))
                })
                .chain(udp_scores.into_iter().filter_map(|(index, eta_ms, _)| {
                    let path = self.udp_paths.get(index)?;
                    let observation = udp_observations.get(index).copied().unwrap_or_default();
                    let mut snapshot = udp_snapshots[index];
                    snapshot.data_level_limit_bytes = per_output_limit;
                    path_can_be_auto_discovered(path, observation).then_some(bulk_path_candidate(
                        RelayPathKey {
                            underlay: UnderlayProtocol::Udp,
                            index,
                        },
                        eta_ms
                            + udp_reliable_stream_loss_reinjection_penalty_ms(
                                snapshot,
                                payload_bytes,
                            ),
                        path,
                        observation,
                        snapshot,
                    ))
                })),
        );
        BulkPathCandidatesWithSnapshots {
            candidates,
            tcp_snapshots,
            udp_snapshots,
        }
    }

    /// Captures carrier health for one request decision under one state lock.
    pub(in crate::runtime) fn observe_reliable_request_paths<I>(
        &self,
        attached_paths: I,
        scope: RequestPathEvidenceScope,
    ) -> ReliableRequestPathBatchObservation
    where
        I: IntoIterator<
            Item = (
                RelayPathInstance,
                Option<RelayPathProofEpoch>,
                ReliableRequestNativeShape,
            ),
        >,
    {
        let now = Instant::now();
        let mut health = self.state.health().lock().expect("client path health lock");
        let qualified = scope != RequestPathEvidenceScope::Attached;
        if qualified {
            for record in health.tcp_records_mut() {
                record.mutate_eligibility(|record| record.maintain(now));
            }
            for record in &mut health.udp {
                record.mutate_eligibility(|record| record.maintain(now));
            }
        }
        // Full configured-path vectors are needed only for multipath admission.
        // Ordinary and single-path sends sample attached records directly.
        let (bulk_candidates, latency_pressure, bulk_cache) =
            if let RequestPathEvidenceScope::BulkAdmission(payload_bytes) = scope {
                let tcp = health_observations_inline(&health.tcp, now);
                let udp = health_observations_inline(&health.udp, now);
                let BulkPathCandidatesWithSnapshots {
                    candidates,
                    tcp_snapshots,
                    udp_snapshots,
                } = self.reliable_bulk_path_candidates_and_snapshots_from_observations(
                    payload_bytes,
                    &tcp,
                    &udp,
                );
                let pressure = health
                    .tcp_records()
                    .chain(&health.udp)
                    .any(|record| record.active_latency_sensitive_flows > 0);
                (
                    candidates,
                    pressure,
                    Some((tcp, udp, tcp_snapshots, udp_snapshots)),
                )
            } else {
                (SmallVec::new(), false, None)
            };
        let paths = attached_paths
            .into_iter()
            .map(|(instance, proof, exact_native_shape)| {
                let key = instance.key;
                let observed = match key.underlay {
                    UnderlayProtocol::Tcp => self
                        .tcp_path_spec(key.index)
                        .zip(health.tcp_record(key.index))
                        .and_then(|(path, record)| {
                            let (observation, cached_snapshot) =
                                if let Some((ref tcp_obs, _, ref tcp_snapshots, _)) = bulk_cache {
                                    if !record.matches_live_instance(instance.path_instance_id) {
                                        return None;
                                    }
                                    (
                                        tcp_obs
                                            .get(key.index)
                                            .copied()
                                            .unwrap_or_else(|| record.observation_at(now)),
                                        tcp_snapshots.get(key.index).copied(),
                                    )
                                } else {
                                    (
                                        record.observation_for_instance_at(
                                            instance.path_instance_id,
                                            now,
                                        )?,
                                        None,
                                    )
                                };
                            Some((path, observation, record, cached_snapshot))
                        }),
                    UnderlayProtocol::Udp => self
                        .udp_paths
                        .get(key.index)
                        .zip(health.udp.get(key.index))
                        .and_then(|(path, record)| {
                            let (observation, cached_snapshot) =
                                if let Some((_, ref udp_obs, _, ref udp_snapshots)) = bulk_cache {
                                    if !record.matches_live_instance(instance.path_instance_id) {
                                        return None;
                                    }
                                    (
                                        udp_obs
                                            .get(key.index)
                                            .copied()
                                            .unwrap_or_else(|| record.observation_at(now)),
                                        udp_snapshots.get(key.index).copied(),
                                    )
                                } else {
                                    (
                                        record.observation_for_instance_at(
                                            instance.path_instance_id,
                                            now,
                                        )?,
                                        None,
                                    )
                                };
                            Some((path, observation, record, cached_snapshot))
                        }),
                };
                let unavailable = |native_authority_unavailable| RequestRelayPathObservation {
                    output: RequestRelayOutputObservation::default(),
                    instance,
                    shared_snapshot: None,
                    initial_rate: None,
                    has_bulk_model_evidence: false,
                    native_rate_proof_expires_at: None,
                    fresh_proof: None,
                    native_authority_stamp: None,
                    native_authority_unavailable,
                    sized_payload_bytes: None,
                    guard1_ramp_limited: false,
                    config_ordinal: self.relay_path_config_ordinal(key),
                    member_ordinal: self.relay_path_member_ordinal(key),
                };
                let Some((path, mut observation, record, cached_snapshot)) = observed else {
                    return unavailable(false);
                };
                let mut shape_overridden = false;
                let native_authority_stamp = match (key.underlay, exact_native_shape) {
                    (UnderlayProtocol::Tcp, ReliableRequestNativeShape::NotApplicable) => None,
                    (UnderlayProtocol::Tcp, _) => {
                        return unavailable(false);
                    }
                    (UnderlayProtocol::Udp, ReliableRequestNativeShape::Current(shape)) => {
                        let scope = shape.stamp().scope();
                        if scope.carrier_instance_id() != instance.path_instance_id
                            || scope.direction() != PathMetricDirection::ClientToServer
                        {
                            return unavailable(false);
                        }
                        if observation.native_scheduling_shape != Some(shape) {
                            observation.native_scheduling_shape = Some(shape);
                            shape_overridden = true;
                        }
                        Some(shape.stamp())
                    }
                    (UnderlayProtocol::Udp, ReliableRequestNativeShape::NotApplicable) => {
                        observation
                            .native_scheduling_shape
                            .map(|shape| shape.stamp())
                    }
                    (UnderlayProtocol::Udp, ReliableRequestNativeShape::Unavailable) => {
                        return unavailable(true);
                    }
                };
                let fresh_proof = proof.filter(|proof| {
                    qualified
                        && observation.state == SchedulerPathState::Active
                        && !observation.manual_disabled
                        && record.path_proof_generation() == proof.proof_generation
                        && record
                            .successful_path_proof_acked_at(proof.proof_id, proof.attached_at, now)
                            .is_some()
                });
                let mut snapshot = if !shape_overridden {
                    cached_snapshot.unwrap_or_else(|| path_snapshot(path, key.index, observation))
                } else {
                    path_snapshot(path, key.index, observation)
                };
                if scope == RequestPathEvidenceScope::PreparedRecovery
                    && let ReliableRequestNativeShape::Current(shape) = exact_native_shape
                {
                    if !shape.srtt().is_zero() {
                        snapshot.set_timing(crate::model::timing::PathTiming::quic(
                            crate::model::timing::TransportTiming::new(
                                shape.srtt().as_secs_f64() * 1000.0,
                                shape.rttvar().as_secs_f64() * 1000.0,
                            ),
                        ));
                    }
                    snapshot.bytes_in_flight = shape.bytes_in_flight();
                    snapshot.carrier_inflight_limit_bytes = shape
                        .congestion_window()
                        .max(u64::from(shape.current_mtu()));
                    snapshot.app_limited = shape.app_limited();
                    snapshot.quic_in_startup = shape.in_startup();
                    snapshot.bulk_quic_loss = shape.bulk_quic_loss();
                }
                RequestRelayPathObservation {
                    output: RequestRelayOutputObservation::default(),
                    instance,
                    shared_snapshot: Some(snapshot),
                    initial_rate: Some(path.metadata.initial_rate),
                    has_bulk_model_evidence: qualified
                        && bulk_candidate_has_bulk_rate_evidence(path, observation),
                    native_rate_proof_expires_at: fresh_proof
                        .filter(|proof| {
                            bulk_candidate_has_fresh_native_carrier_rate_evidence(
                                path,
                                observation,
                                proof.attached_at,
                                now,
                            )
                        })
                        .and(observation.carrier_bulk_proof_expires_at),
                    fresh_proof,
                    native_authority_stamp,
                    native_authority_unavailable: false,
                    sized_payload_bytes: None,
                    guard1_ramp_limited: false,
                    config_ordinal: self.relay_path_config_ordinal(key),
                    member_ordinal: self.relay_path_member_ordinal(key),
                }
            })
            .collect();
        ReliableRequestPathBatchObservation {
            paths,
            bulk_candidates,
            latency_pressure,
        }
    }

    pub(in crate::runtime) fn tcp_health_observations_for_lane(
        &self,
        lane: TrafficClass,
    ) -> Vec<ClientPathObservation> {
        let now = Instant::now();
        let mut observations = health_observations(
            &self
                .state
                .health()
                .lock()
                .expect("client path health lock")
                .tcp,
            now,
        );
        apply_bulk_latency_isolation(&mut observations, lane, self.mux_limits);
        observations
    }

    pub(in crate::runtime) fn tcp_path_snapshot(&self, index: usize) -> Option<PathSnapshot> {
        let now = Instant::now();
        let path = self.tcp_path_spec(index)?;
        let observation = self
            .state
            .health()
            .lock()
            .expect("client path health lock")
            .tcp_record(index)?
            .observation_at(now);
        Some(path_snapshot(path, index, observation))
    }

    pub(in crate::runtime) fn udp_path_snapshot(&self, index: usize) -> Option<PathSnapshot> {
        let now = Instant::now();
        let path = self.udp_paths.get(index)?;
        let observation = self
            .state
            .health()
            .lock()
            .expect("client path health lock")
            .udp
            .get(index)?
            .observation_at(now);
        Some(path_snapshot(path, index, observation))
    }

    pub(in crate::runtime) fn reliable_path_snapshot(
        &self,
        key: RelayPathKey,
    ) -> Option<PathSnapshot> {
        match key.underlay {
            UnderlayProtocol::Tcp => self.tcp_path_snapshot(key.index),
            UnderlayProtocol::Udp => self.udp_path_snapshot(key.index),
        }
    }

    pub(in crate::runtime) fn reliable_path_snapshot_for_instance(
        &self,
        instance: RelayPathInstance,
    ) -> Option<PathSnapshot> {
        self.path_snapshot_for_carrier(instance.key, instance.path_instance_id)
    }

    /// Observes a single live TCP attachment for steady-state unmature recovery
    /// checks without scanning or locking across every configured carrier path.
    pub(in crate::runtime) fn observe_single_tcp_request_path(
        &self,
        instance: RelayPathInstance,
        proof: Option<RelayPathProofEpoch>,
    ) -> Option<RequestRelayPathObservation> {
        if instance.key.underlay != UnderlayProtocol::Tcp {
            return None;
        }
        let path = self.tcp_path_spec(instance.key.index)?;
        let now = Instant::now();
        let mut health = self.state.health().lock().expect("client path health lock");
        let record = health.tcp_record_mut(instance.key.index)?;
        record.mutate_eligibility(|record| record.maintain(now));
        let observation = record.observation_for_instance_at(instance.path_instance_id, now)?;
        let fresh_proof = proof.filter(|proof| {
            observation.state == SchedulerPathState::Active
                && !observation.manual_disabled
                && record.path_proof_generation() == proof.proof_generation
                && record
                    .successful_path_proof_acked_at(proof.proof_id, proof.attached_at, now)
                    .is_some()
        });
        let snapshot = path_snapshot(path, instance.key.index, observation);
        Some(RequestRelayPathObservation {
            output: RequestRelayOutputObservation::default(),
            instance,
            shared_snapshot: Some(snapshot),
            initial_rate: Some(path.metadata.initial_rate),
            has_bulk_model_evidence: bulk_candidate_has_bulk_rate_evidence(path, observation),
            native_rate_proof_expires_at: fresh_proof
                .filter(|proof| {
                    bulk_candidate_has_fresh_native_carrier_rate_evidence(
                        path,
                        observation,
                        proof.attached_at,
                        now,
                    )
                })
                .and(observation.carrier_bulk_proof_expires_at),
            fresh_proof,
            native_authority_stamp: None,
            native_authority_unavailable: false,
            sized_payload_bytes: None,
            guard1_ramp_limited: false,
            config_ordinal: self.relay_path_config_ordinal(instance.key),
            member_ordinal: self.relay_path_member_ordinal(instance.key),
        })
    }

    /// Collects live `(instance, snapshot)` pairs for all requested carrier
    /// instances under one single `health` lock and one `Instant::now()` read.
    pub(in crate::runtime) fn reliable_path_instance_snapshots(
        &self,
        instances: impl IntoIterator<Item = RelayPathInstance>,
    ) -> smallvec::SmallVec<[(RelayPathInstance, PathSnapshot); 16]> {
        let now = Instant::now();
        let health = self.state.health().lock().expect("client path health lock");
        let mut snapshots = smallvec::SmallVec::new();
        for instance in instances {
            let Some(path) = (match instance.key.underlay {
                UnderlayProtocol::Tcp => self.tcp_path_spec(instance.key.index),
                UnderlayProtocol::Udp => self.udp_paths.get(instance.key.index),
            }) else {
                continue;
            };
            let Some(record) = health.path_record(instance.key) else {
                continue;
            };
            if let Some(observation) =
                record.observation_for_instance_at(instance.path_instance_id, now)
            {
                snapshots.push((
                    instance,
                    path_snapshot(path, instance.key.index, observation),
                ));
            }
        }
        snapshots
    }

    /// Collects live snapshots for all requested carrier instances under one
    /// single `health` lock and one `Instant::now()` read.
    pub(in crate::runtime) fn reliable_path_snapshots_for_instances(
        &self,
        instances: impl IntoIterator<Item = RelayPathInstance>,
    ) -> smallvec::SmallVec<[PathSnapshot; 16]> {
        let now = Instant::now();
        let health = self.state.health().lock().expect("client path health lock");
        let mut snapshots = smallvec::SmallVec::new();
        for instance in instances {
            let Some(path) = (match instance.key.underlay {
                UnderlayProtocol::Tcp => self.tcp_path_spec(instance.key.index),
                UnderlayProtocol::Udp => self.udp_paths.get(instance.key.index),
            }) else {
                continue;
            };
            let Some(record) = health.path_record(instance.key) else {
                continue;
            };
            if let Some(observation) =
                record.observation_for_instance_at(instance.path_instance_id, now)
            {
                snapshots.push(path_snapshot(path, instance.key.index, observation));
            }
        }
        snapshots
    }

    /// Arm the same peer clock used by request recovery before reobserving
    /// it. A native TCP RTT can belong to a nearby terminating proxy.
    pub(in crate::runtime) fn observe_tcp_assignment_clock(
        &self,
        instance: RelayPathInstance,
    ) -> Option<(PathSnapshot, impl Future<Output = ()> + Send + 'static)> {
        if instance.key.underlay != UnderlayProtocol::Tcp {
            return None;
        }
        let path = self.tcp_path_spec(instance.key.index)?;
        let health = self.state.health().lock().expect("client path health lock");
        let record = health.path_record(instance.key)?;
        if !record.accepts_product_commit(instance.path_instance_id) {
            return None;
        }
        let changed = record.peer_timing.as_ref()?.reader().changed();
        let observation = record.observation_at(Instant::now());
        Some((
            path_snapshot(path, instance.key.index, observation),
            changed,
        ))
    }

    /// Timing belongs to the exact carrier, independently of a reliable-stream
    /// attachment. DATAGRAM owners must not fabricate a stream attachment ID.
    pub(in crate::runtime) fn path_snapshot_for_carrier(
        &self,
        key: RelayPathKey,
        instance: CarrierPathInstanceId,
    ) -> Option<PathSnapshot> {
        let path = match key.underlay {
            UnderlayProtocol::Tcp => self.tcp_path_spec(key.index),
            UnderlayProtocol::Udp => self.udp_paths.get(key.index),
        }?;
        let observation = self
            .state
            .health()
            .lock()
            .expect("client path health lock")
            .path_record(key)?
            .observation_for_instance_at(instance, Instant::now())?;
        Some(path_snapshot(path, key.index, observation))
    }

    pub(in crate::runtime) fn reliable_path_rtt_is_observed(&self, key: RelayPathKey) -> bool {
        self.reliable_path_snapshot(key)
            .is_some_and(|snapshot| snapshot.peer_timing().is_observed())
    }

    pub(in crate::runtime) fn reliable_relay_path_eta_ms(
        &self,
        key: RelayPathKey,
        lane: TrafficClass,
        payload_bytes: usize,
    ) -> Option<f64> {
        self.reliable_path_snapshot(key).and_then(|snapshot| {
            scheduler::score_path(snapshot, lane, payload_bytes).map(|score| score.eta_ms)
        })
    }

    /// Never label an accepted QUIC request with the replacement
    /// carrier's locally observed metrics.
    pub(in crate::runtime) fn opened_quic_path_metrics(
        &self,
        index: usize,
        instance: CarrierPathInstanceId,
    ) -> Option<PathMetrics> {
        let path = self.udp_paths.get(index)?;
        let observation = self
            .state
            .health()
            .lock()
            .expect("client path health lock")
            .udp
            .get(index)?
            .observation_for_instance_at(instance, Instant::now())?;
        let metrics = path_metrics_from_snapshot(
            path_snapshot(path, index, observation),
            observation,
            PathMetricDirection::ClientToServer,
        );
        self.udp_sessions
            .get(index)?
            .path_metrics_fit(metrics)
            .then_some(metrics)
    }

    pub(in crate::runtime) fn ordered_udp_path_candidates_for_ttl(
        &self,
        payload_bytes: usize,
        ttl_ms: u32,
    ) -> Vec<UdpPathCandidate> {
        if ttl_ms == 0 {
            return Vec::new();
        }
        let now = Instant::now();
        let observations = health_observations(
            &self
                .state
                .health()
                .lock()
                .expect("client path health lock")
                .udp,
            now,
        );
        let evidence_free_startup = self.udp_paths.iter().all(path_is_endpoint_only)
            && !observations
                .iter()
                .any(udp_observation_has_datagram_feedback);
        let mut candidates = ordered_path_scores_for_ttl(
            &self.udp_paths,
            &observations,
            TrafficClass::RealtimeDatagram,
            payload_bytes,
            ttl_ms,
        )
        .into_iter()
        .map(|(path_index, eta_ms)| UdpPathCandidate {
            path_index,
            eta_ms,
            preferred: true,
        })
        .collect::<Vec<_>>();
        let tier = |candidate: &UdpPathCandidate| {
            scheduler::path_tier(path_snapshot(
                &self.udp_paths[candidate.path_index],
                candidate.path_index,
                observations
                    .get(candidate.path_index)
                    .copied()
                    .unwrap_or_default(),
            ))
        };
        // This is the acquisition inventory, not just the preferred head.
        // Missing measurements cannot remove a configured fallback. Keep the
        // original startup/model preference within the regular/backup tiers;
        // association ranking still owns readiness, suppression and hysteresis.
        if evidence_free_startup {
            candidates.sort_by_key(|candidate| (tier(candidate), candidate.path_index));
            for (rank, candidate) in candidates.iter_mut().enumerate() {
                candidate.preferred = rank == 0;
            }
        } else {
            let has_model = candidates.iter().any(|candidate| {
                self.udp_path_candidate_has_realtime_model(*candidate, &observations)
            });
            for candidate in &mut candidates {
                candidate.preferred = !has_model
                    || self.udp_path_candidate_has_realtime_model(*candidate, &observations);
            }
            candidates.sort_by_key(|candidate| (tier(candidate), !candidate.preferred));
        }
        candidates
    }

    pub(in crate::runtime) fn udp_path_candidate_has_realtime_model(
        &self,
        candidate: UdpPathCandidate,
        observations: &[ClientPathObservation],
    ) -> bool {
        let Some(path) = self.udp_paths.get(candidate.path_index) else {
            return false;
        };
        observations
            .get(candidate.path_index)
            .copied()
            .is_some_and(|observation| udp_path_has_realtime_model(path, observation))
    }

    pub(in crate::runtime) fn udp_path_eta_for_ttl(
        &self,
        index: usize,
        payload_bytes: usize,
        ttl_ms: u32,
        discount_open_udp_session: bool,
    ) -> Option<f64> {
        if ttl_ms == 0 {
            return None;
        }
        let path = self.udp_paths.get(index)?;
        let now = Instant::now();
        let mut observation = self
            .state
            .health()
            .lock()
            .expect("client path health lock")
            .udp
            .get(index)?
            .observation_at(now);
        if discount_open_udp_session {
            observation.active_flows = observation.active_flows.saturating_sub(1);
        }
        let score = scheduler::score_path(
            path_snapshot(path, index, observation),
            TrafficClass::RealtimeDatagram,
            payload_bytes,
        )?;
        let freshness_budget_ms = f64::from(ttl_ms);
        (score.eta_ms <= freshness_budget_ms).then_some(score.eta_ms)
    }

    pub(in crate::runtime) fn udp_path_runtime_model(
        &self,
        index: usize,
        ttl_ms: u32,
    ) -> Option<UdpPathRuntimeModel> {
        if ttl_ms == 0 {
            return None;
        }
        let path = self.udp_paths.get(index)?;
        let now = Instant::now();
        let observation = self
            .state
            .health()
            .lock()
            .expect("client path health lock")
            .udp
            .get(index)?
            .observation_at(now);
        let snapshot = path_snapshot(path, index, observation);
        scheduler::score_path(snapshot, TrafficClass::RealtimeDatagram, 1)?;
        Some(UdpPathRuntimeModel::from_snapshot(
            snapshot,
            ttl_ms,
            udp_datagram_payload_limit_bytes(path, self.mux_limits.max_payload_bytes),
        ))
    }

    #[cfg(test)]
    pub(in crate::runtime) fn relay_path_has_bulk_model_evidence(
        &self,
        underlay: UnderlayProtocol,
        index: usize,
    ) -> bool {
        let now = Instant::now();
        let health = self.state.health().lock().expect("client path health lock");
        match underlay {
            UnderlayProtocol::Tcp => {
                let Some(path) = self.tcp_path_spec(index) else {
                    return false;
                };
                health
                    .tcp_record(index)
                    .map(|record| {
                        bulk_candidate_has_bulk_rate_evidence(path, record.observation_at(now))
                    })
                    .unwrap_or(false)
            }
            UnderlayProtocol::Udp => {
                let Some(path) = self.udp_paths.get(index) else {
                    return false;
                };
                health
                    .udp
                    .get(index)
                    .map(|record| {
                        bulk_candidate_has_bulk_rate_evidence(path, record.observation_at(now))
                    })
                    .unwrap_or(false)
            }
        }
    }

    pub(in crate::runtime) fn relay_path_instance_has_bulk_model_evidence(
        &self,
        instance: RelayPathInstance,
    ) -> bool {
        let path = match instance.key.underlay {
            UnderlayProtocol::Tcp => self.tcp_path_spec(instance.key.index),
            UnderlayProtocol::Udp => self.udp_paths.get(instance.key.index),
        };
        let Some(path) = path else {
            return false;
        };
        let observation = self
            .state
            .health()
            .lock()
            .expect("client path health lock")
            .path_record(instance.key)
            .and_then(|record| {
                record.observation_for_instance_at(instance.path_instance_id, Instant::now())
            });
        observation
            .map(|observation| bulk_candidate_has_bulk_rate_evidence(path, observation))
            .unwrap_or(false)
    }

    #[cfg(test)]
    pub(in crate::runtime) fn install_relay_path_instance_for_test(
        &self,
        instance: RelayPathInstance,
    ) {
        self.state.install_peer_path_usage(
            instance.key.underlay,
            instance.key.index,
            instance.path_instance_id,
            0,
            crate::protocol::PathUsage::Available,
        );
    }

    #[cfg(test)]
    pub(in crate::runtime) fn update_relay_path_usage_for_test(
        &self,
        instance: RelayPathInstance,
        sequence: u64,
        usage: crate::protocol::PathUsage,
    ) -> bool {
        self.state.update_peer_path_usage(
            instance.key.underlay,
            instance.key.index,
            instance.path_instance_id,
            sequence,
            usage,
        )
    }

    #[cfg(test)]
    pub(in crate::runtime) fn relay_path_has_fresh_proof(
        &self,
        underlay: UnderlayProtocol,
        index: usize,
        proof_id: u64,
        attached_at: Instant,
    ) -> bool {
        self.relay_path_has_fresh_proof_as_of(
            underlay,
            index,
            proof_id,
            attached_at,
            Instant::now(),
        )
    }

    #[cfg(test)]
    pub(in crate::runtime) fn relay_path_has_fresh_proof_as_of(
        &self,
        underlay: UnderlayProtocol,
        index: usize,
        proof_id: u64,
        attached_at: Instant,
        now: Instant,
    ) -> bool {
        self.relay_path_fresh_proof_acked_as_of(underlay, index, proof_id, attached_at, now)
            .is_some()
    }

    pub(in crate::runtime) fn relay_path_proof_generation(
        &self,
        underlay: UnderlayProtocol,
        index: usize,
    ) -> Option<u64> {
        let health = self.state.health().lock().expect("client path health lock");
        health
            .path_record(RelayPathKey { underlay, index })
            .map(ClientPathHealthRecord::path_proof_generation)
    }

    /// Revalidates the exact proof epoch at the apply linearization point.
    pub(in crate::runtime) fn relay_path_proof_epoch_is_current(
        &self,
        key: RelayPathKey,
        proof: RelayPathProofEpoch,
    ) -> bool {
        let now = Instant::now();
        let health = self.state.health().lock().expect("client path health lock");
        health.path_record(key).is_some_and(|record| {
            let observation = record.observation_at(now);
            observation.state == SchedulerPathState::Active
                && !observation.manual_disabled
                && record.path_proof_generation() == proof.proof_generation
                && record
                    .successful_path_proof_acked_at(proof.proof_id, proof.attached_at, now)
                    .is_some()
        })
    }

    #[cfg(test)]
    pub(in crate::runtime) fn relay_path_fresh_proof_acked_as_of(
        &self,
        underlay: UnderlayProtocol,
        index: usize,
        proof_id: u64,
        attached_at: Instant,
        now: Instant,
    ) -> Option<Instant> {
        let health = self.state.health().lock().expect("client path health lock");
        health
            .path_record(RelayPathKey { underlay, index })
            .and_then(|record| {
                let observation = record.observation_at(now);
                (observation.state == SchedulerPathState::Active && !observation.manual_disabled)
                    .then(|| record.successful_path_proof_acked_at(proof_id, attached_at, now))
                    .flatten()
            })
    }

    #[cfg(test)]
    pub(in crate::runtime) fn reliable_relay_has_latency_pressure(&self) -> bool {
        let now = Instant::now();
        let health = self.state.health().lock().expect("client path health lock");
        let tcp_pressure = health
            .tcp_records()
            .any(|record| record.observation_at(now).active_latency_sensitive_flows > 0);
        tcp_pressure
            || health
                .udp
                .iter()
                .any(|record| record.observation_at(now).active_latency_sensitive_flows > 0)
    }
}

#[cfg(test)]
#[path = "tests_selection.rs"]
mod tests;
