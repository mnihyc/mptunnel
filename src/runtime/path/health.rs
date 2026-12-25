//! Carrier-neutral path health and evidence lifecycle.
//!
//! One record combines liveness, load, product delivery, native carrier
//! observations, and proof epochs so scheduling observes one coherent state.

use super::model::{
    ClientPathObservation, UdpDatagramPathObservation, path_record_failure_cooldown,
};
use super::peer_round_trip::{PeerRoundTripObservation, PeerRoundTripSource};
use super::proof::PathProofObservation;
use super::quic::metrics::{QuicFeedbackTotals, UdpPathMetrics};
use super::tcp::capacity::RequestTcpCapacityRecord;
use super::tcp::metrics::TcpNativeObservation;
use crate::model::advisory_score::{
    DirectionalRoundTripTime, DirectionalTiming, DirectionalTimingEpoch,
    DirectionalTimingEpochIssuer, DirectionalTimingVariation,
};
#[cfg(test)]
use crate::model::capacity::TcpCapacityProofCandidate;
use crate::model::capacity::{PathRateSample, RELIABLE_INITIAL_RTT};
use crate::model::carrier_rate_authority::{CarrierRateAuthorityBasis, CarrierRateAuthorityStamp};
#[cfg(test)]
use crate::model::path::RelayPathInstance;
use crate::model::path::{CarrierPathInstanceId, RelayPathKey};
use crate::model::service_rate::DirectionalServiceRateScope;
use crate::model::timing::transport_rate_sample_freshness_horizon;
use crate::protocol::{PathId, PathMetricDirection, PathUsage, UnderlayProtocol};
use crate::runtime::path::CarrierNativeWindowSample;
use crate::runtime::path::authority::NativeCarrierSchedulingShapeSnapshot;
use crate::scheduler::{PathState as SchedulerPathState, TrafficClass};
use std::collections::{HashMap, VecDeque};
use std::sync::Arc;
use std::time::{Duration, Instant};

#[derive(Debug)]
pub(in crate::runtime) struct ClientPathHealth {
    /// Configured bounded-pool TCP members. Their stable indices are positional.
    pub(in crate::runtime) tcp: Vec<ClientPathHealthRecord>,
    pub(in crate::runtime) udp: Vec<ClientPathHealthRecord>,
}

/// Physical ownership of one scheduler-load reservation.
///
/// A cold open has no carrier incarnation yet, so its anti-stampede claim stays
/// prospective until that open either rolls back or binds to its authenticated
/// carrier. All other load belongs to one exact physical incarnation.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum RelayPathLoadOwner {
    ProspectiveOpen,
    ExactInstance(CarrierPathInstanceId),
}

#[derive(Debug)]
struct QuicOpenLossValidity {
    epoch: u64,
    feedback: QuicFeedbackTotals,
    expires_at: Instant,
}

pub(in crate::runtime) struct SilentTcpObservation {
    pub(in crate::runtime) confirmed: bool,
    pub(in crate::runtime) request: bool,
}

#[derive(Debug)]
pub(in crate::runtime) struct ClientPathHealthRecord {
    silence_check_at: Option<Instant>,
    pub(super) peer_round_trip: Option<PeerRoundTripObservation>,
    pub(super) peer_timing: Option<Arc<super::peer_round_trip::PeerRoundTrip>>,
    pub(in crate::runtime) native_delivery: Option<crate::protocol::NativeDeliverySnapshot>,
    pub(in crate::runtime) state: SchedulerPathState,
    pub(in crate::runtime) manual_disabled: bool,
    data_plane_failure_instance_id: Option<CarrierPathInstanceId>,
    wire_path_id: Option<PathId>,
    pub(in crate::runtime) peer_usage: Option<PathUsage>,
    path_instance_id: Option<CarrierPathInstanceId>,
    peer_usage_sequence: Option<u64>,
    /// Native controller lifetime within `path_instance_id`. QUIC publishes
    /// Quinn's exact controller path epoch; TCP keeps zero for the complete
    /// physical-socket lifetime. Ordinary metric refreshes never alter it.
    native_capacity_epoch: u64,
    /// Exact central Native authority stamp of the current QUIC shape.
    native_authority_stamp: Option<CarrierRateAuthorityStamp>,
    /// Typed provenance of the central Native value. This is scheduling
    /// authority in its own right and must never be relabeled as ACK proof.
    native_authority_basis: Option<CarrierRateAuthorityBasis>,
    /// Non-expiring central C0/Bop projection for the live QUIC activation.
    native_authority_rate_bps: Option<f64>,
    /// Complete activation-coherent typed C0/Bop and native transport shape.
    native_scheduling_shape: Option<NativeCarrierSchedulingShapeSnapshot>,
    /// Pacing belongs to the matching activation-local shape, not rate
    /// authority. It is retained only while `native_authority_stamp` is live.
    native_authority_pacing_rate_bps: Option<f64>,
    native_authority_inflight_limit_bytes: Option<u64>,
    /// Exact structural-eligibility lifetime over
    /// `ClientPathEligibilityFingerprint`.
    eligibility_epoch: Option<u64>,
    pub(in crate::runtime) consecutive_failures: u32,
    pub(in crate::runtime) measured_srtt_ms: Option<f64>,
    pub(in crate::runtime) measured_jitter_ms: Option<f64>,
    /// Coherent liveness/proof timing for the current physical carrier.
    measured_timing: Option<DirectionalTiming>,
    measured_timing_epochs: DirectionalTimingEpochIssuer,
    pub(in crate::runtime) measured_rate_bps: Option<f64>,
    pub(in crate::runtime) measured_loss_rate: Option<f64>,
    /// Generic path-delivery evidence (for example UDP datagram feedback).
    pub(in crate::runtime) delivery_samples: u32,
    pub(in crate::runtime) delivery_sample_bytes: u64,
    // Reliable Product delivery owns an independent evidence epoch.
    pub(in crate::runtime) product_delivery_rate_bps: Option<f64>,
    pub(in crate::runtime) product_delivery_samples: u32,
    pub(in crate::runtime) product_delivery_sample_bytes: u64,
    pub(in crate::runtime) datagram_feedback_samples: u32,
    pub(in crate::runtime) last_delivery_at: Option<Instant>,
    pub(in crate::runtime) delivery_rate_expires_at: Option<Instant>,
    pub(in crate::runtime) product_last_delivery_at: Option<Instant>,
    pub(in crate::runtime) product_delivery_rate_expires_at: Option<Instant>,
    pub(in crate::runtime) failed_until: Option<Instant>,
    pub(in crate::runtime) active_flows: u32,
    pub(in crate::runtime) active_latency_sensitive_flows: u32,
    /// Subset of active flows bound to this instance that cannot
    /// initiate a reliable path proof. Prospective opens never qualify.
    bound_datagrams: u32,
    prospective_active_flows: u32,
    prospective_active_latency_sensitive_flows: u32,
    pub(in crate::runtime) relay_bytes_in_flight: u64,
    pub(in crate::runtime) relay_queue_bytes: u64,
    pub(in crate::runtime) carrier_srtt_ms: Option<f64>,
    pub(in crate::runtime) carrier_rttvar_ms: Option<f64>,
    /// Coherent native-carrier timing for the current physical carrier.
    carrier_timing: Option<DirectionalTiming>,
    #[cfg(test)]
    carrier_timing_epochs: DirectionalTimingEpochIssuer,
    pub(in crate::runtime) carrier_loss_rate: Option<f64>,
    pub(in crate::runtime) carrier_ecn_rate: Option<f64>,
    /// Monotonic receipt times for retained native loss/ECN observations.
    /// An unavailable same-instance poll retains the prior value and age;
    /// a physical/native epoch reset clears both.
    carrier_loss_observed_at: Option<Instant>,
    /// A loss sample can price a reliable QUIC opening only within the
    /// native epoch and freshness horizon observed at publication.
    quic_open_loss_validity: Option<QuicOpenLossValidity>,
    carrier_ecn_observed_at: Option<Instant>,
    pub(in crate::runtime) carrier_delivery_rate_bps: Option<f64>,
    pub(in crate::runtime) carrier_pacing_rate_bps: Option<f64>,
    pub(in crate::runtime) carrier_approximate_delivery_rate_bps: Option<u64>,
    pub(in crate::runtime) carrier_approximate_pacing_rate_bps: Option<u64>,
    pub(in crate::runtime) carrier_approximate_loss_ppm: Option<u32>,
    carrier_approximate_observed_at: Option<Instant>,
    pub(in crate::runtime) carrier_bytes_in_flight: u64,
    pub(in crate::runtime) carrier_bytes_in_flight_observed: bool,
    pub(in crate::runtime) carrier_queue_bytes: u64,
    pub(in crate::runtime) carrier_queue_bytes_observed: bool,
    pub(in crate::runtime) carrier_inflight_limit_bytes: u64,
    /// Placement authority for the retained diagnostic native window.
    /// Its deadline is frozen with the observation that supplied `C`.
    pub(in crate::runtime) carrier_native_window_sample: Option<CarrierNativeWindowSample>,
    pub(in crate::runtime) native_drain_observed: bool,
    pub(in crate::runtime) carrier_delivery_samples: u32,
    pub(in crate::runtime) carrier_delivery_sample_bytes: u64,
    pub(in crate::runtime) carrier_delivery_window_covered: bool,
    pub(in crate::runtime) carrier_last_delivery_at: Option<Instant>,
    pub(in crate::runtime) carrier_bulk_proof_expires_at: Option<Instant>,
    /// Application-limited provenance of the retained delivery-rate epoch.
    /// This is immutable with that epoch and is not live controller state.
    pub(in crate::runtime) carrier_app_limited: bool,
    /// Current exact local native-controller state. `None` means the carrier
    /// has not exposed this capability in its current physical lifetime.
    pub(in crate::runtime) carrier_current_app_limited: Option<bool>,
    pub(in crate::runtime) carrier_ack_derived_data_seen: bool,
    pub(in crate::runtime::path) tcp_capacity: RequestTcpCapacityRecord,
    pub(in crate::runtime) path_proof_success: bool,
    path_proof_generation: u64,
    path_proof_valid_after: Instant,
    successful_path_proofs: HashMap<u64, SuccessfulPathProof>,
    latest_successful_path_proof: Option<SuccessfulPathProof>,
    successful_path_proof_order: VecDeque<u64>,
    successful_path_proof_limit: usize,
}

/// Raw rate evidence retained for diagnostics after its placement authority
/// expires. Every field is copied from the health record without applying a
/// freshness policy or fabricating evidence that the source does not expose.
#[derive(Debug, Clone, Copy, PartialEq)]
pub(in crate::runtime) struct ClientPathRateDiagnostics {
    pub(in crate::runtime) measured_rate_bps: Option<f64>,
    pub(in crate::runtime) product_delivery_rate_bps: Option<f64>,
    pub(in crate::runtime) delivery_samples: u32,
    pub(in crate::runtime) delivery_sample_bytes: u64,
    pub(in crate::runtime) product_delivery_samples: u32,
    pub(in crate::runtime) product_delivery_sample_bytes: u64,
    pub(in crate::runtime) datagram_feedback_samples: u32,
    pub(in crate::runtime) last_delivery_at: Option<Instant>,
    pub(in crate::runtime) delivery_rate_expires_at: Option<Instant>,
    pub(in crate::runtime) product_last_delivery_at: Option<Instant>,
    pub(in crate::runtime) product_delivery_rate_expires_at: Option<Instant>,
    pub(in crate::runtime) carrier_delivery_rate_bps: Option<f64>,
    pub(in crate::runtime) carrier_pacing_rate_bps: Option<f64>,
    pub(in crate::runtime) carrier_delivery_samples: u32,
    pub(in crate::runtime) carrier_delivery_sample_bytes: u64,
    pub(in crate::runtime) carrier_delivery_window_covered: bool,
    pub(in crate::runtime) carrier_last_delivery_at: Option<Instant>,
    pub(in crate::runtime) carrier_bulk_proof_expires_at: Option<Instant>,
    pub(in crate::runtime) carrier_app_limited: bool,
    pub(in crate::runtime) carrier_ack_derived_data_seen: bool,
}

/// Non-queue facts that decide whether one configured carrier may provide
/// ordinary Product service. Rate, RTT, loss, proof, load, queue, and flight
/// evidence are intentionally excluded.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(in crate::runtime) struct ClientPathEligibilityFingerprint {
    state: SchedulerPathState,
    manual_disabled: bool,
    path_instance_id: Option<CarrierPathInstanceId>,
    data_plane_failure_instance_id: Option<CarrierPathInstanceId>,
    peer_usage: Option<PathUsage>,
}

/// One lock-coherent carrier-authority view for request reconciliation.
/// Controllers consume only exact transaction identities from this snapshot.
#[cfg(test)]
pub(in crate::runtime) struct RequestCapacityReconciliationView {
    pub(super) observed_at: Instant,
    pub(super) tcp_proofs: HashMap<RelayPathInstance, TcpCapacityProofCandidate>,
}

#[cfg(test)]
impl RequestCapacityReconciliationView {
    pub(in crate::runtime) fn observed_at(&self) -> Instant {
        self.observed_at
    }

    pub(in crate::runtime) fn tcp_proof(
        &self,
        target: RelayPathInstance,
    ) -> Option<TcpCapacityProofCandidate> {
        self.tcp_proofs.get(&target).copied()
    }
}

#[derive(Debug, Clone, Copy)]
struct SuccessfulPathProof {
    proof_id: u64,
    sent_at: Instant,
    acked_at: Instant,
}

impl Default for ClientPathHealthRecord {
    fn default() -> Self {
        Self {
            peer_round_trip: None,
            silence_check_at: None,
            peer_timing: None,
            state: SchedulerPathState::Active,
            manual_disabled: false,
            data_plane_failure_instance_id: None,
            wire_path_id: None,
            peer_usage: None,
            path_instance_id: None,
            peer_usage_sequence: None,
            native_capacity_epoch: 0,
            native_authority_stamp: None,
            native_authority_basis: None,
            native_authority_rate_bps: None,
            native_scheduling_shape: None,
            native_authority_pacing_rate_bps: None,
            native_authority_inflight_limit_bytes: None,
            eligibility_epoch: Some(0),
            consecutive_failures: 0,
            measured_srtt_ms: None,
            measured_jitter_ms: None,
            measured_timing: None,
            measured_timing_epochs: DirectionalTimingEpochIssuer::default(),
            measured_rate_bps: None,
            measured_loss_rate: None,
            delivery_samples: 0,
            delivery_sample_bytes: 0,
            product_delivery_rate_bps: None,
            product_delivery_samples: 0,
            product_delivery_sample_bytes: 0,
            datagram_feedback_samples: 0,
            last_delivery_at: None,
            delivery_rate_expires_at: None,
            product_last_delivery_at: None,
            product_delivery_rate_expires_at: None,
            failed_until: None,
            active_flows: 0,
            active_latency_sensitive_flows: 0,
            bound_datagrams: 0,
            prospective_active_flows: 0,
            prospective_active_latency_sensitive_flows: 0,
            relay_bytes_in_flight: 0,
            relay_queue_bytes: 0,
            carrier_srtt_ms: None,
            carrier_rttvar_ms: None,
            carrier_timing: None,
            #[cfg(test)]
            carrier_timing_epochs: DirectionalTimingEpochIssuer::default(),
            carrier_loss_rate: None,
            carrier_ecn_rate: None,
            carrier_loss_observed_at: None,
            quic_open_loss_validity: None,
            carrier_ecn_observed_at: None,
            carrier_delivery_rate_bps: None,
            carrier_pacing_rate_bps: None,
            carrier_approximate_delivery_rate_bps: None,
            carrier_approximate_pacing_rate_bps: None,
            carrier_approximate_loss_ppm: None,
            carrier_approximate_observed_at: None,
            carrier_bytes_in_flight: 0,
            carrier_bytes_in_flight_observed: false,
            carrier_queue_bytes: 0,
            carrier_queue_bytes_observed: false,
            carrier_inflight_limit_bytes: 0,
            carrier_native_window_sample: None,
            native_delivery: None,
            native_drain_observed: false,
            carrier_delivery_samples: 0,
            carrier_delivery_sample_bytes: 0,
            carrier_delivery_window_covered: false,
            carrier_last_delivery_at: None,
            carrier_bulk_proof_expires_at: None,
            carrier_app_limited: true,
            carrier_current_app_limited: None,
            carrier_ack_derived_data_seen: false,
            tcp_capacity: RequestTcpCapacityRecord::default(),
            path_proof_success: false,
            path_proof_generation: 0,
            path_proof_valid_after: Instant::now(),
            successful_path_proofs: HashMap::new(),
            latest_successful_path_proof: None,
            successful_path_proof_order: VecDeque::new(),
            successful_path_proof_limit: 1,
        }
    }
}

impl ClientPathHealth {
    pub(in crate::runtime) fn new(
        tcp: Vec<ClientPathHealthRecord>,
        udp: Vec<ClientPathHealthRecord>,
    ) -> Self {
        Self { tcp, udp }
    }

    pub(in crate::runtime) fn is_product_quiescent(&self) -> bool {
        self.tcp_records()
            .chain(&self.udp)
            .all(ClientPathHealthRecord::has_no_product_work)
    }

    pub(in crate::runtime) fn tcp_record(&self, index: usize) -> Option<&ClientPathHealthRecord> {
        self.tcp.get(index)
    }

    pub(in crate::runtime) fn tcp_record_mut(
        &mut self,
        index: usize,
    ) -> Option<&mut ClientPathHealthRecord> {
        self.tcp.get_mut(index)
    }

    pub(in crate::runtime) fn path_record(
        &self,
        key: RelayPathKey,
    ) -> Option<&ClientPathHealthRecord> {
        match key.underlay {
            UnderlayProtocol::Tcp => self.tcp_record(key.index),
            UnderlayProtocol::Udp => self.udp.get(key.index),
        }
    }

    pub(in crate::runtime) fn path_record_mut(
        &mut self,
        key: RelayPathKey,
    ) -> Option<&mut ClientPathHealthRecord> {
        match key.underlay {
            UnderlayProtocol::Tcp => self.tcp_record_mut(key.index),
            UnderlayProtocol::Udp => self.udp.get_mut(key.index),
        }
    }

    pub(in crate::runtime) fn tcp_records(&self) -> impl Iterator<Item = &ClientPathHealthRecord> {
        self.tcp.iter()
    }

    pub(in crate::runtime) fn tcp_records_mut(
        &mut self,
    ) -> impl Iterator<Item = &mut ClientPathHealthRecord> {
        self.tcp.iter_mut()
    }

    pub(in crate::runtime) fn tcp_records_with_indices(
        &self,
    ) -> impl Iterator<Item = (usize, &ClientPathHealthRecord)> {
        self.tcp.iter().enumerate()
    }

    /// A failure may fence `failed` only while another configured path of
    /// either underlay holds a live carrier that can take new work. Reliable
    /// streams and datagram associations schedule over TCP and QUIC carriers
    /// alike, so a sole QUIC path beside live TCP paths still earns its
    /// failure cooldown, and the session never fences its last live carrier.
    pub(in crate::runtime) fn has_schedulable_alternative(
        &self,
        failed: RelayPathKey,
        now: Instant,
    ) -> bool {
        let tcp = self.tcp.iter().enumerate().map(|(index, record)| {
            let key = RelayPathKey {
                underlay: UnderlayProtocol::Tcp,
                index,
            };
            (key, record)
        });
        let udp = self.udp.iter().enumerate().map(|(index, record)| {
            let key = RelayPathKey {
                underlay: UnderlayProtocol::Udp,
                index,
            };
            (key, record)
        });
        tcp.chain(udp).any(|(key, record)| {
            key != failed
                && record.has_live_authenticated_carrier()
                && !matches!(
                    record.observation_at(now).state,
                    SchedulerPathState::Failed | SchedulerPathState::Draining
                )
        })
    }
}

impl ClientPathHealthRecord {
    /// One physical request may cover several interrupted streams. The
    /// request timestamp controls only coalescing. A deferral needs an
    /// actual exchange that began after both the attachment and the stall.
    pub(in crate::runtime) fn observe_silent_tcp(
        &mut self,
        owner: CarrierPathInstanceId,
        attached_at: Instant,
        since: Instant,
        now: Instant,
    ) -> Option<SilentTcpObservation> {
        if self.path_instance_id != Some(owner)
            || self.state != SchedulerPathState::Active
            || self.peer_usage == Some(PathUsage::Backup)
            || !self.can_open_on_current_carrier(now)
        {
            return None;
        }
        let sent = self
            .peer_timing
            .as_ref()
            .and_then(|p| p.fresh_exchange_at(now))
            .and_then(|(latest, _)| latest.observed_at.checked_sub(latest.elapsed))
            .filter(|&t| t >= self.path_proof_valid_after);
        let pending = self
            .silence_check_at
            .is_some_and(|asked| asked >= since && sent.is_none_or(|t| t < asked));
        if !pending {
            self.silence_check_at = Some(now);
        }
        Some(SilentTcpObservation {
            confirmed: sent.is_some_and(|t| t >= since.max(attached_at)),
            request: !pending,
        })
    }

    pub(in crate::runtime) fn authenticated_exchange_at(
        &self,
        now: Instant,
    ) -> Option<(PeerRoundTripObservation, crate::model::timing::PeerTiming)> {
        self.peer_timing.as_ref()?.fresh_exchange_at(now)
    }

    pub(in crate::runtime) fn last_peer_round_trip(&self) -> Option<PeerRoundTripObservation> {
        self.peer_timing
            .as_ref()
            .and_then(|timing| timing.last())
            .or(self.peer_round_trip)
    }

    #[cfg(test)]
    pub(in crate::runtime) fn set_peer_timing_for_test(
        &mut self,
        srtt_ms: f64,
        rttvar_ms: f64,
    ) -> Arc<super::peer_round_trip::PeerRoundTrip> {
        let timing = super::peer_round_trip::PeerRoundTrip::for_test(srtt_ms, rttvar_ms);
        self.peer_timing = Some(timing.clone());
        timing
    }

    fn current_timing_scope(&self) -> Option<DirectionalServiceRateScope> {
        self.path_instance_id.map(|path_instance_id| {
            DirectionalServiceRateScope::new(path_instance_id, PathMetricDirection::ClientToServer)
        })
    }

    #[cfg(test)]
    fn timing_from_durations(
        scope: DirectionalServiceRateScope,
        epoch: DirectionalTimingEpoch,
        round_trip_time: Duration,
        variation: Option<Duration>,
    ) -> DirectionalTiming {
        DirectionalTiming::checked_from_parts(
            DirectionalRoundTripTime::from_duration(scope, epoch, round_trip_time),
            variation.map(|value| DirectionalTimingVariation::from_duration(scope, epoch, value)),
        )
        .expect("one health publication binds timing to one scope and epoch")
    }

    fn publish_measured_timing(&mut self, variation: Option<Duration>) {
        let Some(scope) = self.current_timing_scope() else {
            return;
        };
        let Some(round_trip_time_ms) = self.measured_srtt_ms else {
            return;
        };
        let Some(epoch) = self.measured_timing_epochs.issue() else {
            return;
        };
        let Ok(round_trip_time) =
            DirectionalRoundTripTime::checked_from_millis(scope, epoch, round_trip_time_ms)
        else {
            return;
        };
        let variation =
            variation.map(|value| DirectionalTimingVariation::from_duration(scope, epoch, value));
        let Ok(timing) = DirectionalTiming::checked_from_parts(round_trip_time, variation) else {
            return;
        };
        self.measured_timing = Some(timing);
    }

    fn publish_carrier_timing_from_millis(
        &mut self,
        scope: DirectionalServiceRateScope,
        epoch: DirectionalTimingEpoch,
        round_trip_time_ms: f64,
        variation_ms: Option<f64>,
    ) -> bool {
        if self.current_timing_scope() != Some(scope) {
            return false;
        }
        let Ok(round_trip_time) =
            DirectionalRoundTripTime::checked_from_millis(scope, epoch, round_trip_time_ms)
        else {
            return false;
        };
        let variation = match variation_ms {
            Some(value) => {
                let Ok(variation) =
                    DirectionalTimingVariation::checked_from_millis(scope, epoch, value)
                else {
                    return false;
                };
                Some(variation)
            }
            None => None,
        };
        let Ok(timing) = DirectionalTiming::checked_from_parts(round_trip_time, variation) else {
            return false;
        };
        self.carrier_timing = Some(timing);
        true
    }

    #[cfg(test)]
    fn publish_carrier_timing_from_durations(
        &mut self,
        round_trip_time: Duration,
        variation: Option<Duration>,
    ) {
        let Some(scope) = self.current_timing_scope() else {
            return;
        };
        let Some(epoch) = self.carrier_timing_epochs.issue() else {
            return;
        };
        self.carrier_timing = Some(Self::timing_from_durations(
            scope,
            epoch,
            round_trip_time,
            variation,
        ));
    }

    #[cfg(test)]
    pub(in crate::runtime) fn publish_carrier_timing_for_test(
        &mut self,
        path_instance_id: CarrierPathInstanceId,
        round_trip_time_ms: f64,
        variation_ms: Option<f64>,
    ) -> bool {
        if !self.accepts_native_carrier_observation(path_instance_id) {
            return false;
        }
        let Some(epoch) = self.carrier_timing_epochs.issue() else {
            return false;
        };
        self.publish_carrier_timing_from_millis(
            DirectionalServiceRateScope::new(path_instance_id, PathMetricDirection::ClientToServer),
            epoch,
            round_trip_time_ms,
            variation_ms,
        )
    }

    pub(in crate::runtime) fn rate_diagnostics(&self) -> ClientPathRateDiagnostics {
        ClientPathRateDiagnostics {
            measured_rate_bps: self.measured_rate_bps,
            product_delivery_rate_bps: self.product_delivery_rate_bps,
            delivery_samples: self.delivery_samples,
            delivery_sample_bytes: self.delivery_sample_bytes,
            product_delivery_samples: self.product_delivery_samples,
            product_delivery_sample_bytes: self.product_delivery_sample_bytes,
            datagram_feedback_samples: self.datagram_feedback_samples,
            last_delivery_at: self.last_delivery_at,
            delivery_rate_expires_at: self.delivery_rate_expires_at,
            product_last_delivery_at: self.product_last_delivery_at,
            product_delivery_rate_expires_at: self.product_delivery_rate_expires_at,
            carrier_delivery_rate_bps: self
                .native_authority_rate_bps
                .or(self.carrier_delivery_rate_bps),
            carrier_pacing_rate_bps: self
                .native_authority_pacing_rate_bps
                .or(self.carrier_pacing_rate_bps),
            carrier_delivery_samples: self.carrier_delivery_samples,
            carrier_delivery_sample_bytes: self.carrier_delivery_sample_bytes,
            carrier_delivery_window_covered: self.carrier_delivery_window_covered,
            carrier_last_delivery_at: self.carrier_last_delivery_at,
            carrier_bulk_proof_expires_at: self.carrier_bulk_proof_expires_at,
            carrier_app_limited: self.carrier_app_limited,
            carrier_ack_derived_data_seen: self.carrier_ack_derived_data_seen,
        }
    }

    pub(in crate::runtime) fn wire_path_id(&self) -> Option<PathId> {
        self.wire_path_id
    }

    pub(in crate::runtime) fn path_instance_id(&self) -> Option<CarrierPathInstanceId> {
        self.path_instance_id
    }

    fn record_quic_loss(&mut self, loss_ppm: u32, feedback: QuicFeedbackTotals, at: Instant) {
        self.carrier_loss_rate = Some(f64::from(loss_ppm) / 1_000_000.0);
        self.carrier_loss_observed_at = Some(at);
        // Keep reporting the current cumulative ratio. A scheduled poll,
        // new send or RTT change cannot by itself renew an opening price.
        // Retain the previous watermark even when its deadline has passed.
        let epoch = self.native_capacity_epoch;
        if self
            .quic_open_loss_validity
            .as_ref()
            .is_some_and(|last| last.epoch == epoch && last.feedback == feedback)
        {
            return;
        }
        self.quic_open_loss_validity =
            at.checked_add(self.rate_sample_freshness_horizon())
                .map(|expires_at| QuicOpenLossValidity {
                    epoch,
                    feedback,
                    expires_at,
                });
    }

    pub(super) fn quic_open_loss_is_current(&self, now: Instant) -> bool {
        self.carrier_loss_observed_at.is_some_and(|at| at <= now)
            && self.quic_open_loss_validity.as_ref().is_some_and(|sample| {
                sample.epoch == self.native_capacity_epoch && now < sample.expires_at
            })
    }

    #[cfg(test)]
    pub(super) fn set_quic_loss_for_test(&mut self, loss_ppm: u32, at: Instant) {
        let acked_bytes = self
            .quic_open_loss_validity
            .as_ref()
            .map_or(1, |s| s.feedback.acked_bytes + 1);
        self.record_quic_loss(
            loss_ppm,
            QuicFeedbackTotals {
                acked_bytes,
                lost_bytes: u64::from(loss_ppm),
            },
            at,
        );
    }

    pub(in crate::runtime) fn carrier_loss_observed_at(&self) -> Option<Instant> {
        self.carrier_loss_observed_at
    }

    pub(in crate::runtime) fn carrier_ecn_observed_at(&self) -> Option<Instant> {
        self.carrier_ecn_observed_at
    }

    #[cfg(test)]
    pub(in crate::runtime) fn native_capacity_epoch(&self) -> u64 {
        self.native_capacity_epoch
    }

    pub(in crate::runtime) fn eligibility_epoch(&self) -> Option<u64> {
        self.eligibility_epoch
    }

    fn current_eligibility_fingerprint(&self) -> ClientPathEligibilityFingerprint {
        ClientPathEligibilityFingerprint {
            state: self.state,
            manual_disabled: self.manual_disabled,
            path_instance_id: self.path_instance_id,
            data_plane_failure_instance_id: self.data_plane_failure_instance_id,
            peer_usage: self.peer_usage,
        }
    }

    #[cfg(test)]
    pub(in crate::runtime) fn eligibility_fingerprint(&self) -> ClientPathEligibilityFingerprint {
        self.current_eligibility_fingerprint()
    }

    /// Applies one lock-owned eligibility transaction. The epoch advances
    /// exactly once if and only if the complete structural fingerprint differs
    /// at commit. Metric, proof, and transient-load mutations are therefore
    /// invisible to structural owners by construction.
    pub(in crate::runtime) fn mutate_eligibility<R>(
        &mut self,
        mutation: impl FnOnce(&mut Self) -> R,
    ) -> R {
        let before = self.current_eligibility_fingerprint();
        let result = mutation(self);
        if self.current_eligibility_fingerprint() != before {
            // Exhaustion is permanent and non-fatal. `None` makes the path
            // ineligible for learned marginal authority because later
            // structural transitions can no longer be named exactly.
            self.eligibility_epoch = self
                .eligibility_epoch
                .and_then(|epoch| epoch.checked_add(1));
        }
        result
    }

    pub(in crate::runtime) fn install_peer_usage(
        &mut self,
        path_instance_id: CarrierPathInstanceId,
        sequence: u64,
        usage: PathUsage,
    ) {
        if self.path_instance_id != Some(path_instance_id) {
            self.clear_physical_carrier_state();
        }
        self.path_instance_id = Some(path_instance_id);
        self.peer_usage_sequence = Some(sequence);
        self.peer_usage = Some(usage);
        self.mark_liveness_success();
    }

    pub(in crate::runtime) fn install_udp_peer_usage(
        &mut self,
        wire_path_id: PathId,
        path_instance_id: CarrierPathInstanceId,
        native_capacity_epoch: u64,
        sequence: u64,
        usage: PathUsage,
    ) {
        self.install_peer_usage(path_instance_id, sequence, usage);
        self.wire_path_id = Some(wire_path_id);
        self.native_capacity_epoch = native_capacity_epoch;
    }

    pub(in crate::runtime) fn install_tcp_peer_usage(
        &mut self,
        wire_path_id: PathId,
        path_instance_id: CarrierPathInstanceId,
        sequence: u64,
        usage: PathUsage,
    ) {
        self.install_peer_usage(path_instance_id, sequence, usage);
        self.wire_path_id = Some(wire_path_id);
    }

    pub(in crate::runtime) fn begin_planned_retirement(&mut self) {
        if self.path_instance_id.is_some() && self.state != SchedulerPathState::Draining {
            self.state = SchedulerPathState::Draining;
            self.failed_until = None;
            self.invalidate_path_proofs();
        }
    }

    pub(in crate::runtime) fn begin_planned_instance_retirement(
        &mut self,
        path_instance_id: CarrierPathInstanceId,
    ) -> bool {
        if self.path_instance_id != Some(path_instance_id) {
            return false;
        }
        self.begin_planned_retirement();
        true
    }

    pub(in crate::runtime) fn retire_planned_instance(
        &mut self,
        path_instance_id: CarrierPathInstanceId,
    ) -> bool {
        if self.path_instance_id != Some(path_instance_id) {
            return false;
        }
        self.clear_physical_carrier_state();
        true
    }

    pub(in crate::runtime) fn has_physical_carrier(&self) -> bool {
        self.path_instance_id.is_some()
    }

    pub(in crate::runtime) fn has_live_authenticated_carrier(&self) -> bool {
        self.path_instance_id.is_some()
            && self.data_plane_failure_instance_id != self.path_instance_id
    }

    /// A temporary failure can expire while the same carrier is still
    /// authenticated. An actual terminal failure needs a new incarnation.
    pub(in crate::runtime) fn live_carrier_cooldown(&self) -> Option<Instant> {
        if self.state == SchedulerPathState::Failed
            && !self.manual_disabled
            && self.has_live_authenticated_carrier()
        {
            self.failed_until
        } else {
            None
        }
    }

    pub(in crate::runtime) fn accepts_endpoint_failure_for_expected_owner(
        &self,
        expected_path_instance_id: Option<CarrierPathInstanceId>,
    ) -> bool {
        match expected_path_instance_id {
            Some(expected) => {
                self.path_instance_id == Some(expected)
                    && self.data_plane_failure_instance_id != Some(expected)
            }
            None => self.path_instance_id.is_none(),
        }
    }

    /// Whether this exact authenticated physical instance may become a
    /// Product owner. This is lifecycle state only; sampled telemetry is not
    /// part of the commit decision.
    pub(in crate::runtime) fn accepts_product_commit(
        &self,
        path_instance_id: CarrierPathInstanceId,
    ) -> bool {
        !self.manual_disabled
            && self.path_instance_id == Some(path_instance_id)
            && self.data_plane_failure_instance_id != Some(path_instance_id)
            && !matches!(
                self.state,
                SchedulerPathState::Failed | SchedulerPathState::Draining
            )
    }

    /// Product admission owns these counters from before carrier I/O until the
    /// exact logical attachment releases them. Planned physical replacement
    /// may therefore use this lock-coherent boundary without an idle timer.
    pub(in crate::runtime) fn is_product_quiescent_for_instance(
        &self,
        path_instance_id: CarrierPathInstanceId,
    ) -> bool {
        self.path_instance_id == Some(path_instance_id)
            && self.data_plane_failure_instance_id != Some(path_instance_id)
            && !self.manual_disabled
            && matches!(
                self.state,
                SchedulerPathState::Active | SchedulerPathState::Suspect
            )
            && self.active_flows == 0
            && self.relay_bytes_in_flight == 0
            && self.relay_queue_bytes == 0
    }

    fn has_no_product_work(&self) -> bool {
        self.active_flows == 0 && self.relay_bytes_in_flight == 0 && self.relay_queue_bytes == 0
    }

    pub(in crate::runtime) fn update_peer_usage(
        &mut self,
        path_instance_id: CarrierPathInstanceId,
        sequence: u64,
        usage: PathUsage,
    ) -> bool {
        if self.path_instance_id != Some(path_instance_id) {
            return false;
        }
        if self
            .peer_usage_sequence
            .is_some_and(|current| sequence <= current)
        {
            return false;
        }
        self.peer_usage_sequence = Some(sequence);
        self.peer_usage = Some(usage);
        true
    }

    pub(super) fn with_path_proof_limit(limit: usize) -> Self {
        Self {
            successful_path_proof_limit: limit.max(1),
            ..Self::default()
        }
    }

    pub(super) fn path_proof_generation(&self) -> u64 {
        self.path_proof_generation
    }

    pub(super) fn successful_path_proof_acked_at(
        &self,
        proof_id: u64,
        attached_at: Instant,
        now: Instant,
    ) -> Option<Instant> {
        let proof = match self.latest_successful_path_proof {
            Some(proof) if proof.proof_id == proof_id => Some(proof),
            _ => self.successful_path_proofs.get(&proof_id).copied(),
        };
        proof
            .filter(|proof| {
                proof.proof_id == proof_id && proof.sent_at >= attached_at && proof.acked_at <= now
            })
            .map(|proof| proof.acked_at)
    }

    fn rate_sample_freshness_horizon(&self) -> Duration {
        let srtt = Duration::from_secs_f64(
            self.carrier_srtt_ms
                .or(self.measured_srtt_ms)
                .unwrap_or(RELIABLE_INITIAL_RTT.as_secs_f64() * 1_000.0)
                .max(0.001)
                / 1_000.0,
        );
        let rttvar = self
            .carrier_rttvar_ms
            .or(self.measured_jitter_ms)
            .map(|rttvar_ms| Duration::from_secs_f64(rttvar_ms.max(0.0) / 1_000.0))
            .unwrap_or_default()
            .max(srtt / 8);
        transport_rate_sample_freshness_horizon(srtt, rttvar)
    }

    fn delivery_rate_evidence_is_fresh_at(&self, now: Instant) -> bool {
        self.last_delivery_at
            .zip(self.delivery_rate_expires_at)
            .is_some_and(|(sample_at, expires_at)| sample_at <= now && now < expires_at)
    }

    fn product_delivery_rate_evidence_is_fresh_at(&self, now: Instant) -> bool {
        self.product_last_delivery_at
            .zip(self.product_delivery_rate_expires_at)
            .is_some_and(|(sample_at, expires_at)| sample_at <= now && now < expires_at)
    }

    fn carrier_rate_evidence_is_fresh_at(&self, now: Instant) -> bool {
        self.carrier_bulk_proof_expires_at
            .zip(self.carrier_last_delivery_at)
            .is_some_and(|(expires_at, sample_at)| sample_at <= now && now < expires_at)
    }

    fn clear_delivery_rate_evidence(&mut self) {
        self.measured_rate_bps = None;
        self.delivery_samples = 0;
        self.delivery_sample_bytes = 0;
        self.datagram_feedback_samples = 0;
        self.last_delivery_at = None;
        self.delivery_rate_expires_at = None;
    }

    fn clear_product_delivery_rate_evidence(&mut self) {
        self.product_delivery_rate_bps = None;
        self.product_delivery_samples = 0;
        self.product_delivery_sample_bytes = 0;
        self.product_last_delivery_at = None;
        self.product_delivery_rate_expires_at = None;
    }

    fn clear_native_delivery_rate_evidence(&mut self) {
        self.carrier_delivery_rate_bps = None;
        self.carrier_pacing_rate_bps = None;
        self.carrier_delivery_samples = 0;
        self.carrier_delivery_sample_bytes = 0;
        self.carrier_delivery_window_covered = false;
        self.carrier_last_delivery_at = None;
        self.carrier_bulk_proof_expires_at = None;
        self.carrier_app_limited = true;
        self.carrier_ack_derived_data_seen = false;
    }

    pub(in crate::runtime) fn mark_tcp_transport_state(
        &mut self,
        path_instance_id: CarrierPathInstanceId,
        observation: TcpNativeObservation,
    ) -> bool {
        self.mark_tcp_transport_state_at(path_instance_id, observation, Instant::now())
    }

    fn mark_tcp_transport_state_at(
        &mut self,
        path_instance_id: CarrierPathInstanceId,
        observation: TcpNativeObservation,
        now: Instant,
    ) -> bool {
        if !self.accepts_native_carrier_observation(path_instance_id)
            || observation.direction() != PathMetricDirection::ClientToServer
            || self
                .wire_path_id
                .is_some_and(|wire_path_id| wire_path_id != observation.path_id())
        {
            return false;
        }
        self.mark_liveness_success();
        self.native_drain_observed = observation.has_native_drain_evidence();
        self.native_delivery = observation.native_delivery();
        // TCP owns congestion and delivery measurement. MPP retains these
        // same-socket samples for ranking without turning them into Data ACKs.
        if let Some(srtt_us) = observation.srtt_us() {
            self.carrier_srtt_ms = Some(f64::from(srtt_us.max(1)) / 1_000.0);
        }
        if let Some(rttvar_us) = observation.rttvar_us() {
            self.carrier_rttvar_ms = Some(f64::from(rttvar_us) / 1_000.0);
        }
        if let (Some(epoch), Some(srtt_us)) = (observation.timing_epoch(), observation.srtt_us()) {
            let _ = self.publish_carrier_timing_from_millis(
                DirectionalServiceRateScope::new(
                    path_instance_id,
                    PathMetricDirection::ClientToServer,
                ),
                epoch,
                f64::from(srtt_us) / 1_000.0,
                observation
                    .rttvar_us()
                    .map(|rttvar_us| f64::from(rttvar_us) / 1_000.0),
            );
        }
        self.carrier_bytes_in_flight_observed = observation.bytes_in_flight().is_some();
        self.carrier_queue_bytes_observed = observation.queue_bytes().is_some();
        if let Some(bytes_in_flight) = observation.bytes_in_flight() {
            self.carrier_bytes_in_flight = bytes_in_flight;
        }
        if let Some(inflight_limit_bytes) = observation.inflight_limit_bytes() {
            self.carrier_inflight_limit_bytes = inflight_limit_bytes;
            self.carrier_native_window_sample = CarrierNativeWindowSample::new(
                inflight_limit_bytes,
                now,
                self.rate_sample_freshness_horizon(),
            );
        }
        if let Some(queue_bytes) = observation.queue_bytes() {
            self.carrier_queue_bytes = queue_bytes;
        }
        match observation.loss_ppm() {
            Some(loss_ppm) => {
                self.carrier_loss_rate = Some(f64::from(loss_ppm) / 1_000_000.0);
                self.carrier_loss_observed_at = Some(now);
                self.quic_open_loss_validity = None;
            }
            None => {
                self.carrier_loss_rate = None;
                self.carrier_loss_observed_at = None;
                self.quic_open_loss_validity = None;
            }
        }
        if observation.has_approximate_sample() {
            if let Some(rate) = observation.approximate_delivery_rate_bps() {
                self.carrier_approximate_delivery_rate_bps = Some(rate);
            }
            if let Some(rate) = observation.approximate_pacing_rate_bps() {
                self.carrier_approximate_pacing_rate_bps = Some(rate);
            }
            if let Some(loss_ppm) = observation.approximate_loss_ppm() {
                self.carrier_approximate_loss_ppm = Some(loss_ppm);
            }
            self.carrier_approximate_observed_at = Some(now);
        }
        if let Some(app_limited) = observation.app_limited() {
            self.carrier_current_app_limited = Some(app_limited);
        }
        if observation.app_limited() == Some(false)
            && let Some(newly_acked_bytes) =
                observation.newly_acked_bytes().filter(|bytes| *bytes > 0)
            && let Some(delivery_rate_bps) = observation.delivery_rate_bps()
        {
            if self.carrier_last_delivery_at.is_some()
                && !self.carrier_rate_evidence_is_fresh_at(now)
            {
                // A fresh ACK epoch must earn its own coverage and confidence;
                // one post-idle ACK cannot revive accumulated stale capacity.
                self.clear_native_delivery_rate_evidence();
            }
            self.carrier_delivery_rate_bps = Some(delivery_rate_bps as f64);
            self.carrier_app_limited = false;
            // Pacing is an optional member of this exact native-delivery
            // epoch. A new qualifying sample that omits it must not relabel a
            // prior epoch's pacing value with the new sample time and expiry.
            self.carrier_pacing_rate_bps = observation
                .pacing_rate_bps()
                .filter(|rate| *rate > 0)
                .map(|pacing_rate_bps| pacing_rate_bps as f64);
            self.carrier_delivery_samples = self.carrier_delivery_samples.saturating_add(1);
            self.carrier_delivery_sample_bytes = self
                .carrier_delivery_sample_bytes
                .saturating_add(newly_acked_bytes);
            self.carrier_delivery_window_covered |= observation.delivery_window_covered();
            self.carrier_last_delivery_at = Some(now);
            self.carrier_bulk_proof_expires_at = Some(
                now.checked_add(self.rate_sample_freshness_horizon())
                    .unwrap_or(now),
            );
        }
        true
    }

    /// Applies time-driven lifecycle transitions. Observation remains pure.
    pub(in crate::runtime) fn maintain(&mut self, now: Instant) {
        self.tcp_capacity.maintain(now);
        if self.state == SchedulerPathState::Failed
            && self.failed_until.is_some_and(|deadline| now >= deadline)
        {
            self.state = SchedulerPathState::Suspect;
            self.failed_until = None;
        }
    }

    fn state_at(&self, now: Instant) -> SchedulerPathState {
        if self.manual_disabled {
            SchedulerPathState::Failed
        } else if self.state == SchedulerPathState::Failed
            && self.failed_until.is_some_and(|deadline| now >= deadline)
        {
            SchedulerPathState::Suspect
        } else {
            self.state
        }
    }

    /// The owner a new reservation could take at this observation. The actual
    /// lease still revalidates under the health lock at commit.
    pub(super) fn available_load_owner_at(&self, now: Instant) -> Option<RelayPathLoadOwner> {
        if !matches!(
            self.state_at(now),
            SchedulerPathState::Active | SchedulerPathState::Suspect
        ) {
            return None;
        }
        match self.path_instance_id {
            Some(id) if self.has_live_authenticated_carrier() => {
                Some(RelayPathLoadOwner::ExactInstance(id))
            }
            Some(_) => None,
            None => Some(RelayPathLoadOwner::ProspectiveOpen),
        }
    }

    pub(in crate::runtime) fn can_open_on_current_carrier(&self, now: Instant) -> bool {
        matches!(
            self.available_load_owner_at(now),
            Some(RelayPathLoadOwner::ExactInstance(_))
        )
    }

    pub(in crate::runtime) fn observation_at(&self, now: Instant) -> ClientPathObservation {
        let state = self.state_at(now);
        let tcp_proof = (!self.manual_disabled)
            .then(|| self.tcp_capacity.proof_candidate_at(now))
            .flatten();
        let proof_rate_bps = tcp_proof.map(|proof| proof.rate_bps as f64);
        let proof_sample_bytes = tcp_proof.map(|proof| proof.rate_sample_bytes);
        let proof_accepted_at = tcp_proof.map(|proof| proof.accepted_at);
        let proof_expires_at = tcp_proof.map(|proof| proof.expires_at);
        // This legacy proof bit is ACK/receipt-backed TCP authority. Native
        // QUIC C0/Bop has its own typed provenance below and must not fabricate
        // ACK samples, ACK freshness, or delivery-window qualification.
        let explicit_carrier_capacity_proof = proof_rate_bps.is_some();
        let delivery_rate_fresh = self.delivery_rate_evidence_is_fresh_at(now);
        let product_delivery_rate_fresh = self.product_delivery_rate_evidence_is_fresh_at(now);
        let carrier_rate_fresh = self.carrier_rate_evidence_is_fresh_at(now);
        let native_window = self
            .carrier_native_window_sample
            .filter(|sample| sample.fresh_at(now));
        let fresh_carrier_rate = carrier_rate_fresh
            .then_some(self.carrier_delivery_rate_bps)
            .flatten();
        let fresh_carrier_pacing = carrier_rate_fresh
            .then_some(self.carrier_pacing_rate_bps)
            .flatten();
        let fresh_carrier_samples = if carrier_rate_fresh {
            self.carrier_delivery_samples
        } else {
            0
        };
        let fresh_carrier_sample_bytes = if carrier_rate_fresh {
            self.carrier_delivery_sample_bytes
        } else {
            0
        };
        let carrier_approximate_age_us = self
            .carrier_approximate_observed_at
            .map(|observed_at| {
                u32::try_from(now.saturating_duration_since(observed_at).as_micros())
                    .unwrap_or(u32::MAX)
            })
            .unwrap_or(0);
        ClientPathObservation {
            peer_timing: self
                .peer_timing
                .as_ref()
                .and_then(|timing| timing.timing_at(now)),
            native_delivery: self.native_delivery,
            state,
            manual_disabled: self.manual_disabled,
            wire_path_id: self.wire_path_id,
            path_instance_id: self.path_instance_id,
            peer_usage: self.peer_usage,
            measured_srtt_ms: self.measured_srtt_ms,
            measured_jitter_ms: self.measured_jitter_ms,
            measured_rate_bps: delivery_rate_fresh
                .then_some(self.measured_rate_bps)
                .flatten(),
            measured_loss_rate: self.measured_loss_rate,
            delivery_samples: if delivery_rate_fresh {
                self.delivery_samples
            } else {
                0
            },
            delivery_sample_bytes: if delivery_rate_fresh {
                self.delivery_sample_bytes
            } else {
                0
            },
            product_delivery_rate_bps: product_delivery_rate_fresh
                .then_some(self.product_delivery_rate_bps)
                .flatten(),
            product_delivery_samples: if product_delivery_rate_fresh {
                self.product_delivery_samples
            } else {
                0
            },
            product_delivery_sample_bytes: if product_delivery_rate_fresh {
                self.product_delivery_sample_bytes
            } else {
                0
            },
            #[cfg(test)]
            datagram_feedback_samples: if delivery_rate_fresh {
                self.datagram_feedback_samples
            } else {
                0
            },
            last_delivery_at: delivery_rate_fresh
                .then_some(self.last_delivery_at)
                .flatten(),
            delivery_rate_expires_at: delivery_rate_fresh
                .then_some(self.delivery_rate_expires_at)
                .flatten(),
            product_last_delivery_at: product_delivery_rate_fresh
                .then_some(self.product_last_delivery_at)
                .flatten(),
            product_delivery_rate_expires_at: product_delivery_rate_fresh
                .then_some(self.product_delivery_rate_expires_at)
                .flatten(),
            active_flows: self.active_flows,
            active_latency_sensitive_flows: self.active_latency_sensitive_flows,
            relay_bytes_in_flight: self.relay_bytes_in_flight,
            relay_queue_bytes: self.relay_queue_bytes,
            // Consume the accepted coherent native tuple, including absent
            // variation. An older/rejected publication cannot mix its scalar
            // fields into the current projection.
            carrier_srtt_ms: self
                .carrier_timing
                .map(|timing| timing.round_trip_time().as_secs_f64() * 1000.0)
                .or(self.carrier_srtt_ms),
            carrier_rttvar_ms: self
                .carrier_timing
                .map_or(self.carrier_rttvar_ms, |timing| {
                    timing
                        .variation()
                        .map(|variation| variation.as_secs_f64() * 1000.0)
                }),
            directional_timing: self.carrier_timing.or(self.measured_timing),
            carrier_loss_rate: self.carrier_loss_rate,
            carrier_ecn_rate: self.carrier_ecn_rate,
            carrier_delivery_rate_bps: proof_rate_bps
                .or_else(|| {
                    (self.native_authority_basis
                        == Some(CarrierRateAuthorityBasis::NativeOperational))
                    .then_some(self.native_authority_rate_bps)
                    .flatten()
                })
                .or(fresh_carrier_rate),
            carrier_pacing_rate_bps: (self.native_authority_basis
                == Some(CarrierRateAuthorityBasis::NativeOperational))
            .then_some(self.native_authority_pacing_rate_bps)
            .flatten()
            .or(fresh_carrier_pacing),
            carrier_approximate_delivery_rate_bps: self.carrier_approximate_delivery_rate_bps,
            carrier_approximate_pacing_rate_bps: self.carrier_approximate_pacing_rate_bps,
            carrier_approximate_loss_ppm: self.carrier_approximate_loss_ppm,
            carrier_approximate_age_us,
            carrier_bytes_in_flight: self.carrier_bytes_in_flight,
            carrier_bytes_in_flight_observed: self.carrier_bytes_in_flight_observed,
            carrier_queue_bytes: self.carrier_queue_bytes,
            carrier_queue_bytes_observed: self.carrier_queue_bytes_observed,
            carrier_inflight_limit_bytes: self
                .native_authority_inflight_limit_bytes
                .unwrap_or_else(|| native_window.map_or(0, |sample| sample.inflight_limit_bytes)),
            carrier_delivery_samples: if explicit_carrier_capacity_proof {
                fresh_carrier_samples.max(1)
            } else {
                fresh_carrier_samples
            },
            carrier_delivery_sample_bytes: proof_sample_bytes
                .map_or(fresh_carrier_sample_bytes, |sample_bytes| {
                    fresh_carrier_sample_bytes.max(sample_bytes)
                }),
            carrier_delivery_window_covered: carrier_rate_fresh
                && self.carrier_delivery_window_covered,
            carrier_last_delivery_at: proof_accepted_at.or_else(|| {
                carrier_rate_fresh
                    .then_some(self.carrier_last_delivery_at)
                    .flatten()
            }),
            carrier_bulk_proof_expires_at: proof_expires_at.or_else(|| {
                carrier_rate_fresh
                    .then_some(self.carrier_bulk_proof_expires_at)
                    .flatten()
                    .filter(|expires_at| *expires_at > now)
            }),
            carrier_app_limited: !explicit_carrier_capacity_proof
                && (!carrier_rate_fresh || self.carrier_app_limited),
            carrier_current_app_limited: self.carrier_current_app_limited,
            carrier_ack_derived_data_seen: explicit_carrier_capacity_proof
                || (carrier_rate_fresh && self.carrier_ack_derived_data_seen),
            explicit_carrier_capacity_proof,
            native_carrier_authority_basis: self.native_authority_basis,
            native_scheduling_shape: self.native_scheduling_shape,
            path_proof_success: self.path_proof_success,
        }
    }

    /// Returns evidence only while it still belongs to the requested physical
    /// carrier. A stable configured path may publish a replacement instance at
    /// any time, so attachment owners must never infer this identity from its
    /// current record after opening.
    pub(in crate::runtime) fn matches_live_instance(
        &self,
        path_instance_id: CarrierPathInstanceId,
    ) -> bool {
        self.path_instance_id == Some(path_instance_id)
            && self.data_plane_failure_instance_id != Some(path_instance_id)
    }

    pub(in crate::runtime) fn observation_for_instance_at(
        &self,
        path_instance_id: CarrierPathInstanceId,
        now: Instant,
    ) -> Option<ClientPathObservation> {
        self.matches_live_instance(path_instance_id)
            .then(|| self.observation_at(now))
    }

    pub(in crate::runtime) fn mark_success(&mut self, elapsed: Duration) {
        if self.manual_disabled {
            return;
        }
        self.record_success(elapsed);
    }

    pub(in crate::runtime) fn mark_success_for_instance(
        &mut self,
        path_instance_id: CarrierPathInstanceId,
        elapsed: Duration,
    ) -> bool {
        if !self.accepts_liveness_sample(path_instance_id) {
            return false;
        }
        self.mark_success(elapsed);
        true
    }

    /// Only the authenticated readiness exchange has this observation scope.
    /// Generic product-open success may include target dialing and must not be
    /// relabeled as a peer round trip.
    pub(in crate::runtime) fn mark_readiness_round_trip_for_instance(
        &mut self,
        path_instance_id: CarrierPathInstanceId,
        elapsed: Duration,
    ) -> bool {
        if !self.mark_success_for_instance(path_instance_id, elapsed) {
            return false;
        }
        if self.peer_timing.is_none() {
            PeerRoundTripObservation::accept(
                &mut self.peer_round_trip,
                elapsed,
                Instant::now(),
                PeerRoundTripSource::Readiness,
            );
        }
        true
    }

    fn record_success(&mut self, elapsed: Duration) {
        self.record_success_diagnostics(elapsed);
        self.publish_measured_timing(None);
    }

    fn record_success_diagnostics(&mut self, elapsed: Duration) {
        self.mark_liveness_success();
        let sample_ms = elapsed.as_secs_f64() * 1000.0;
        self.measured_srtt_ms = Some(match self.measured_srtt_ms {
            Some(previous) => previous.mul_add(0.875, sample_ms * 0.125),
            None => sample_ms,
        });
    }

    pub(in crate::runtime) fn mark_path_proof_success(
        &mut self,
        path_instance_id: CarrierPathInstanceId,
        observation: PathProofObservation,
    ) -> bool {
        if !self.accepts_liveness_sample(path_instance_id)
            || observation.sent_at < self.path_proof_valid_after
        {
            return false;
        }
        self.mark_success(observation.elapsed);
        if let Some(observed_at) = observation.sent_at.checked_add(observation.elapsed) {
            if let Some(timing) = &self.peer_timing {
                timing.record(
                    observation.elapsed,
                    observed_at,
                    PeerRoundTripSource::PathProof,
                );
            } else {
                PeerRoundTripObservation::accept(
                    &mut self.peer_round_trip,
                    observation.elapsed,
                    observed_at,
                    PeerRoundTripSource::PathProof,
                );
            }
        }
        self.path_proof_success = true;
        let proof = SuccessfulPathProof {
            proof_id: observation.proof_id,
            sent_at: observation.sent_at,
            acked_at: Instant::now(),
        };
        self.latest_successful_path_proof = Some(proof);
        if self
            .successful_path_proofs
            .insert(observation.proof_id, proof)
            .is_none()
        {
            self.successful_path_proof_order
                .push_back(observation.proof_id);
        }
        while self.successful_path_proofs.len() > self.successful_path_proof_limit {
            if let Some(proof_id) = self.successful_path_proof_order.pop_front() {
                self.successful_path_proofs.remove(&proof_id);
                if self
                    .latest_successful_path_proof
                    .is_some_and(|latest| latest.proof_id == proof_id)
                {
                    self.latest_successful_path_proof = None;
                }
            }
        }
        true
    }

    pub(in crate::runtime) fn invalidate_path_proofs(&mut self) {
        self.silence_check_at = None;
        self.path_proof_success = false;
        self.latest_successful_path_proof = None;
        self.successful_path_proofs.clear();
        self.successful_path_proof_order.clear();
        self.path_proof_generation = self.path_proof_generation.wrapping_add(1);
        self.path_proof_valid_after = Instant::now();
    }

    pub(in crate::runtime) fn mark_liveness_success(&mut self) {
        if self.manual_disabled {
            return;
        }
        // Retirement is a one-way owner transition. Same-instance native
        // telemetry and Product ACKs may remain useful diagnostics while the
        // carrier drains, but they cannot reopen Product admission. A genuine
        // successor first publishes a different physical instance, which
        // clears the retired state before reporting liveness.
        if self.state != SchedulerPathState::Draining {
            self.state = SchedulerPathState::Active;
        }
        self.consecutive_failures = 0;
        self.failed_until = None;
    }

    #[cfg(test)]
    pub(in crate::runtime) fn mark_open_success(
        &mut self,
        _elapsed: Duration,
        _lane: TrafficClass,
    ) {
        if self.manual_disabled {
            return;
        }
        self.mark_liveness_success();
    }

    #[cfg(test)]
    pub(in crate::runtime) fn mark_open_success_for_instance(
        &mut self,
        path_instance_id: CarrierPathInstanceId,
        elapsed: Duration,
        lane: TrafficClass,
    ) -> bool {
        if !self.accepts_liveness_sample(path_instance_id) {
            return false;
        }
        self.mark_open_success(elapsed, lane);
        true
    }

    #[cfg(test)]
    pub(in crate::runtime) fn reserve_load(&mut self, lane: TrafficClass, now: Instant) -> bool {
        let owner = self.path_instance_id.map_or(
            RelayPathLoadOwner::ProspectiveOpen,
            RelayPathLoadOwner::ExactInstance,
        );
        self.reserve_load_for_owner(owner, lane, now)
    }

    pub(super) fn datagram_load_only(&self) -> bool {
        self.bound_datagrams > 0 && self.active_flows == self.bound_datagrams
    }

    fn add_bound_lane(&mut self, lane: TrafficClass) {
        if lane == TrafficClass::RealtimeDatagram {
            self.bound_datagrams += 1;
        }
    }

    fn release_bound_lane(&mut self, lane: TrafficClass) {
        if lane == TrafficClass::RealtimeDatagram {
            self.bound_datagrams = self
                .bound_datagrams
                .checked_sub(1)
                .expect("datagram load must balance its physical lease");
        }
    }

    pub(super) fn reserve_current_load(
        &mut self,
        lane: TrafficClass,
        now: Instant,
    ) -> Option<RelayPathLoadOwner> {
        let owner = self.path_instance_id.map_or(
            RelayPathLoadOwner::ProspectiveOpen,
            RelayPathLoadOwner::ExactInstance,
        );
        self.reserve_load_for_owner(owner, lane, now)
            .then_some(owner)
    }

    pub(super) fn reserve_load_for_owner(
        &mut self,
        owner: RelayPathLoadOwner,
        lane: TrafficClass,
        now: Instant,
    ) -> bool {
        // Selection may precede an asynchronous open. Revalidate at the
        // reservation commit point so a concurrent disable or failure cannot
        // publish load onto a path that is no longer schedulable.
        self.maintain(now);
        if self.available_load_owner_at(now) != Some(owner) {
            return false;
        }
        self.active_flows = self.active_flows.saturating_add(1);
        if lane.is_latency_sensitive() {
            self.active_latency_sensitive_flows =
                self.active_latency_sensitive_flows.saturating_add(1);
        }
        if owner == RelayPathLoadOwner::ProspectiveOpen {
            self.prospective_active_flows = self.prospective_active_flows.saturating_add(1);
            if lane.is_latency_sensitive() {
                self.prospective_active_latency_sensitive_flows = self
                    .prospective_active_latency_sensitive_flows
                    .saturating_add(1);
            }
        } else {
            self.add_bound_lane(lane);
        }
        true
    }

    pub(in crate::runtime) fn mark_reserved_open_success(&mut self, _elapsed: Duration) {
        self.mark_liveness_success();
    }

    pub(in crate::runtime) fn mark_reserved_open_success_for_instance(
        &mut self,
        path_instance_id: CarrierPathInstanceId,
        elapsed: Duration,
    ) -> bool {
        if !self.accepts_liveness_sample(path_instance_id) {
            return false;
        }
        self.mark_reserved_open_success(elapsed);
        true
    }

    #[cfg(test)]
    pub(in crate::runtime) fn release_load(&mut self, lane: TrafficClass) {
        let owner = self.path_instance_id.map_or(
            RelayPathLoadOwner::ProspectiveOpen,
            RelayPathLoadOwner::ExactInstance,
        );
        let _ = self.release_load_for_owner(owner, lane);
    }

    pub(super) fn release_load_for_owner(
        &mut self,
        owner: RelayPathLoadOwner,
        lane: TrafficClass,
    ) -> bool {
        match owner {
            RelayPathLoadOwner::ProspectiveOpen => {
                if self.prospective_active_flows == 0 {
                    return false;
                }
                self.prospective_active_flows -= 1;
                if lane.is_latency_sensitive() {
                    self.prospective_active_latency_sensitive_flows = self
                        .prospective_active_latency_sensitive_flows
                        .checked_sub(1)
                        .expect("prospective latency load must balance its lease");
                }
            }
            RelayPathLoadOwner::ExactInstance(path_instance_id) => {
                if self.path_instance_id != Some(path_instance_id) {
                    return false;
                }
                self.release_bound_lane(lane);
            }
        }
        self.active_flows = self
            .active_flows
            .checked_sub(1)
            .expect("active path load must balance its lease");
        if lane.is_latency_sensitive() {
            self.active_latency_sensitive_flows = self
                .active_latency_sensitive_flows
                .checked_sub(1)
                .expect("active latency load must balance its lease");
        }
        true
    }

    pub(super) fn change_lane_load_for_owner(
        &mut self,
        owner: RelayPathLoadOwner,
        from: TrafficClass,
        to: TrafficClass,
    ) -> bool {
        if from == to {
            return true;
        }
        match owner {
            RelayPathLoadOwner::ProspectiveOpen if self.prospective_active_flows == 0 => {
                return false;
            }
            RelayPathLoadOwner::ExactInstance(path_instance_id)
                if self.path_instance_id != Some(path_instance_id) =>
            {
                return false;
            }
            RelayPathLoadOwner::ProspectiveOpen | RelayPathLoadOwner::ExactInstance(_) => {}
        }
        if matches!(owner, RelayPathLoadOwner::ExactInstance(_)) {
            self.release_bound_lane(from);
            self.add_bound_lane(to);
        }
        if from.is_latency_sensitive() && !to.is_latency_sensitive() {
            self.active_latency_sensitive_flows = self
                .active_latency_sensitive_flows
                .checked_sub(1)
                .expect("reclassified latency load must exist");
            if owner == RelayPathLoadOwner::ProspectiveOpen {
                self.prospective_active_latency_sensitive_flows = self
                    .prospective_active_latency_sensitive_flows
                    .checked_sub(1)
                    .expect("reclassified prospective latency load must exist");
            }
        } else if !from.is_latency_sensitive() && to.is_latency_sensitive() {
            self.active_latency_sensitive_flows =
                self.active_latency_sensitive_flows.saturating_add(1);
            if owner == RelayPathLoadOwner::ProspectiveOpen {
                self.prospective_active_latency_sensitive_flows = self
                    .prospective_active_latency_sensitive_flows
                    .saturating_add(1);
            }
        }
        true
    }

    pub(super) fn bind_load_to_instance(
        &mut self,
        owner: RelayPathLoadOwner,
        path_instance_id: CarrierPathInstanceId,
        lane: TrafficClass,
    ) -> bool {
        if !self.accepts_product_commit(path_instance_id) {
            return false;
        }
        match owner {
            RelayPathLoadOwner::ExactInstance(current) if current == path_instance_id => true,
            RelayPathLoadOwner::ProspectiveOpen => {
                self.prospective_active_flows = self
                    .prospective_active_flows
                    .checked_sub(1)
                    .expect("bound prospective load must exist");
                if lane.is_latency_sensitive() {
                    self.prospective_active_latency_sensitive_flows = self
                        .prospective_active_latency_sensitive_flows
                        .checked_sub(1)
                        .expect("bound prospective latency load must exist");
                }
                self.add_bound_lane(lane);
                true
            }
            RelayPathLoadOwner::ExactInstance(_) => false,
        }
    }

    fn prepare_delivery_rate_sample(&mut self, now: Instant) {
        if self.last_delivery_at.is_some() && !self.delivery_rate_evidence_is_fresh_at(now) {
            // A fresh generic epoch must earn its own rate and confidence.
            self.clear_delivery_rate_evidence();
        }
    }

    fn prepare_product_delivery_rate_sample(&mut self, now: Instant) {
        if self.product_last_delivery_at.is_some()
            && !self.product_delivery_rate_evidence_is_fresh_at(now)
        {
            // A fresh Product epoch must independently earn its own byte floor
            // and confidence; unrelated generic feedback cannot revive it.
            self.clear_product_delivery_rate_evidence();
        }
    }

    #[cfg(test)]
    fn mark_delivery_at(&mut self, sample: PathRateSample, now: Instant) {
        self.mark_delivery_at_with_expiry(sample, now, None);
    }

    fn mark_delivery_at_with_expiry(
        &mut self,
        sample: PathRateSample,
        now: Instant,
        explicit_expires_at: Option<Instant>,
    ) {
        self.mark_liveness_success();
        self.delivery_samples = self.delivery_samples.saturating_add(1);
        self.delivery_sample_bytes = self.delivery_sample_bytes.saturating_add(sample.bytes());
        self.last_delivery_at = Some(now);
        self.delivery_rate_expires_at =
            explicit_expires_at.or_else(|| now.checked_add(self.rate_sample_freshness_horizon()));
        let sample_bps = sample.rate_bps();
        self.measured_rate_bps = Some(match self.measured_rate_bps {
            Some(previous) => previous.mul_add(0.75, sample_bps * 0.25),
            None => sample_bps,
        });
    }

    #[cfg(test)]
    pub(in crate::runtime) fn mark_delivery(&mut self, sample: PathRateSample) {
        if self.manual_disabled {
            return;
        }
        let now = Instant::now();
        self.prepare_delivery_rate_sample(now);
        self.mark_delivery_at(sample, now);
    }

    pub(in crate::runtime) fn mark_product_delivery(&mut self, sample: PathRateSample) {
        if self.manual_disabled {
            return;
        }
        let now = Instant::now();
        self.mark_product_delivery_at(sample, now, false);
    }

    fn mark_product_delivery_at(
        &mut self,
        sample: PathRateSample,
        now: Instant,
        replace_rate: bool,
    ) {
        self.prepare_product_delivery_rate_sample(now);
        let sample_bps = sample.rate_bps();
        self.product_delivery_rate_bps = Some(if replace_rate {
            sample_bps
        } else {
            match self.product_delivery_rate_bps {
                Some(previous) => previous.mul_add(0.75, sample_bps * 0.25),
                None => sample_bps,
            }
        });
        self.product_delivery_sample_bytes = self
            .product_delivery_sample_bytes
            .saturating_add(sample.bytes());
        self.mark_liveness_success();
        self.product_delivery_samples = self.product_delivery_samples.saturating_add(1);
        self.product_last_delivery_at = Some(now);
        let horizon = self.peer_timing.as_ref().map_or_else(
            || self.rate_sample_freshness_horizon(),
            |timing| timing.timing_or_prior_at(now).rate_freshness_horizon(),
        );
        self.product_delivery_rate_expires_at = now.checked_add(horizon);
    }

    pub(in crate::runtime) fn mark_product_delivery_for_instance(
        &mut self,
        path_instance_id: CarrierPathInstanceId,
        sample: PathRateSample,
    ) {
        if self.accepts_native_carrier_observation(path_instance_id) {
            self.mark_product_delivery(sample);
        }
    }

    pub(in crate::runtime) fn mark_product_delivery_replacing_rate(
        &mut self,
        sample: PathRateSample,
    ) {
        if self.manual_disabled {
            return;
        }
        let now = Instant::now();
        self.mark_product_delivery_at(sample, now, true);
    }

    pub(in crate::runtime) fn mark_product_delivery_replacing_rate_for_instance(
        &mut self,
        path_instance_id: CarrierPathInstanceId,
        sample: PathRateSample,
    ) {
        if self.accepts_native_carrier_observation(path_instance_id) {
            self.mark_product_delivery_replacing_rate(sample);
        }
    }

    pub(in crate::runtime) fn mark_udp_datagram_feedback(
        &mut self,
        observation: UdpDatagramPathObservation,
    ) {
        self.mark_udp_datagram_feedback_at(observation, Instant::now());
    }

    pub(in crate::runtime) fn mark_udp_datagram_feedback_at(
        &mut self,
        observation: UdpDatagramPathObservation,
        now: Instant,
    ) {
        self.record_success_diagnostics(observation.rtt);
        if let Some(sample) = observation.rate_sample {
            self.prepare_delivery_rate_sample(now);
            self.mark_delivery_at_with_expiry(sample, now, observation.rate_sample_expires_at);
            self.datagram_feedback_samples = self.datagram_feedback_samples.saturating_add(1);
        }
        let sample_jitter_ms = observation.jitter.as_secs_f64() * 1000.0;
        self.measured_jitter_ms = Some(match self.measured_jitter_ms {
            Some(previous) => previous.mul_add(0.875, sample_jitter_ms * 0.125),
            None => sample_jitter_ms,
        });
        self.publish_measured_timing(
            self.measured_jitter_ms
                .map(|milliseconds| Duration::from_secs_f64(milliseconds.max(0.0) / 1_000.0)),
        );
        if let Some(loss_rate) = observation.loss_rate {
            self.measured_loss_rate = Some(match self.measured_loss_rate {
                Some(previous) => previous.mul_add(0.875, loss_rate * 0.125),
                None => loss_rate,
            });
        }
    }

    pub(in crate::runtime) fn mark_udp_datagram_feedback_for_instance(
        &mut self,
        path_instance_id: CarrierPathInstanceId,
        observation: UdpDatagramPathObservation,
    ) -> bool {
        if !self.accepts_liveness_sample(path_instance_id) {
            return false;
        }
        self.mark_udp_datagram_feedback(observation);
        true
    }

    #[cfg(test)]
    pub(in crate::runtime) fn mark_quic_path_metrics(
        &mut self,
        path_instance_id: CarrierPathInstanceId,
        metrics: UdpPathMetrics,
    ) {
        if !self.accepts_liveness_sample(path_instance_id) {
            return;
        }
        let observed_at = Instant::now();
        if metrics.controller_path_epoch < self.native_capacity_epoch {
            // The connection's controller epoch is monotonic. A late poll from
            // an older epoch has no authority to relabel either capacity or
            // diagnostics after a reset/migration has already been observed.
            return;
        }
        if metrics.controller_path_epoch > self.native_capacity_epoch {
            // A controller path epoch is a native network-path lifetime, not
            // an ordinary sample generation. No diagnostic from the previous
            // lifetime may be retained when the first new-epoch poll exposes
            // only a subset of native capabilities.
            self.clear_native_carrier_state();
        }
        // This is Quinn's exact native network-path lifetime. Capturing it at
        // physical publication prevents cold-start aliasing; later polls may
        // only preserve it or publish a genuine controller reset/migration.
        self.native_capacity_epoch = metrics.controller_path_epoch;
        self.native_delivery = metrics.native_delivery;
        self.mark_liveness_success();
        if metrics.rtt_observed {
            self.carrier_srtt_ms = Some(metrics.srtt.as_secs_f64() * 1000.0);
            self.carrier_rttvar_ms = Some(metrics.rttvar.as_secs_f64() * 1000.0);
            self.publish_carrier_timing_from_durations(metrics.srtt, Some(metrics.rttvar));
        }
        if let Some(loss_ppm) = metrics.loss_ppm {
            // `Some(0)` is an observed zero. `None` is an unavailable partial
            // capability and must not erase an earlier same-instance sample.
            self.record_quic_loss(loss_ppm, metrics.feedback_totals, observed_at);
        }
        if let Some(ecn_ppm) = metrics.ecn_ppm {
            // ECN has the same partial-capability semantics as native loss:
            // retain a same-instance observation across unavailable polls.
            self.carrier_ecn_rate = Some(f64::from(ecn_ppm) / 1_000_000.0);
            self.carrier_ecn_observed_at = Some(observed_at);
        }
        match (
            metrics.last_delivery_sample_at,
            metrics.bulk_proof_expires_at,
        ) {
            (None, _) => {
                // Before this native path covers a complete delivery window it
                // exposes shape only. A new controller epoch was cleared above;
                // ordinary same-epoch polls cannot manufacture rate authority.
            }
            (Some(observed_at), Some(expires_at)) => {
                if self.carrier_last_delivery_at != Some(observed_at) {
                    // This bundle is connection-wide native carrier evidence.
                    // It deliberately says nothing about which H3 stream or
                    // Product frame contributed the acknowledged packets.
                    self.carrier_delivery_rate_bps = (metrics.delivery_sample_count > 0)
                        .then_some(metrics.delivery_rate_bps.max(1.0));
                    self.carrier_pacing_rate_bps = (metrics.delivery_sample_count > 0)
                        .then_some(metrics.pacing_rate_bps.max(1.0));
                    self.carrier_delivery_samples =
                        u32::try_from(metrics.delivery_sample_count).unwrap_or(u32::MAX);
                    self.carrier_delivery_sample_bytes = metrics.delivery_sample_bytes;
                    self.carrier_delivery_window_covered = metrics.delivery_sample_bytes > 0;
                    self.carrier_last_delivery_at = Some(observed_at);
                    self.carrier_bulk_proof_expires_at = Some(expires_at);
                    // The estimator publishes only completed non-application-
                    // limited native delivery epochs. Current controller
                    // underfill is retained independently below.
                    self.carrier_app_limited = false;
                }
            }
            (Some(_), None) => {
                // Expiry revokes authority in `observation_at`; retain the
                // immutable diagnostic epoch until a native path reset.
            }
        }
        if metrics.ack_derived_data_seen {
            // Historical name: this is native ACK-derived carrier evidence,
            // never MPP Product delivery or completion.
            self.carrier_ack_derived_data_seen = true;
        }
        self.carrier_bytes_in_flight = metrics.bytes_in_flight as u64;
        self.carrier_bytes_in_flight_observed = true;
        self.carrier_queue_bytes = metrics
            .pending_bytes
            .saturating_sub(metrics.bytes_in_flight) as u64;
        self.carrier_queue_bytes_observed = true;
        self.carrier_inflight_limit_bytes = metrics.inflight_hi as u64;
        let native_window_observed_at = Instant::now();
        self.carrier_native_window_sample = CarrierNativeWindowSample::new(
            self.carrier_inflight_limit_bytes,
            native_window_observed_at,
            self.rate_sample_freshness_horizon(),
        );
        self.carrier_current_app_limited = Some(metrics.app_limited);
    }

    /// Apply the production NativeMode projection for one exact QUIC sender.
    ///
    /// The central C0/Bop rate does not expire and is never replaced by the
    /// wrapper ACK estimator. Activation-local RTT/window/flight/pacing comes
    /// from the matching stamped Quinn shape. Shared lineage ACK/loss fields
    /// remain diagnostics and cannot mint rate or Product authority here.
    pub(in crate::runtime) fn mark_quic_native_authority_metrics(
        &mut self,
        path_instance_id: CarrierPathInstanceId,
        metrics: UdpPathMetrics,
        shape: NativeCarrierSchedulingShapeSnapshot,
    ) {
        if !self.accepts_liveness_sample(path_instance_id) {
            return;
        }
        let observed_at = Instant::now();
        let scope = shape.stamp().scope();
        if scope.carrier_instance_id() != path_instance_id
            || scope.direction() != PathMetricDirection::ClientToServer
        {
            return;
        }
        self.native_authority_stamp = Some(shape.stamp());
        self.native_delivery = metrics.native_delivery;
        self.native_authority_basis = Some(shape.basis());
        self.native_scheduling_shape = Some(shape);
        self.native_authority_rate_bps = shape.finite_rate_bps().map(|rate| rate as f64);
        self.native_authority_pacing_rate_bps =
            shape.pacing_rate_bps().map(|rate| rate.max(1) as f64);
        self.native_authority_inflight_limit_bytes = Some(
            shape
                .congestion_window()
                .max(u64::from(shape.current_mtu())),
        );
        self.native_capacity_epoch = metrics.controller_path_epoch;
        self.mark_liveness_success();

        self.carrier_timing = shape.directional_timing();
        self.carrier_srtt_ms = self
            .carrier_timing
            .map(|_| shape.srtt().as_secs_f64() * 1000.0);
        self.carrier_rttvar_ms = self
            .carrier_timing
            .map(|_| shape.rttvar().as_secs_f64() * 1000.0);
        if let Some(loss_ppm) = metrics.loss_ppm {
            self.record_quic_loss(loss_ppm, metrics.feedback_totals, observed_at);
        }
        if let Some(ecn_ppm) = metrics.ecn_ppm {
            self.carrier_ecn_rate = Some(f64::from(ecn_ppm) / 1_000_000.0);
            self.carrier_ecn_observed_at = Some(observed_at);
        }
        self.carrier_bytes_in_flight = shape.bytes_in_flight();
        self.carrier_bytes_in_flight_observed = true;
        // Command pending bytes are sampled outside Quinn's activation-local
        // shape. Do not combine them with stamped flight into one scheduling
        // queue. The command queue remains an exact admission authority at
        // enqueue; this shared snapshot reports the mixed value unavailable.
        self.carrier_queue_bytes = 0;
        self.carrier_queue_bytes_observed = false;
        self.carrier_inflight_limit_bytes = shape
            .congestion_window()
            .max(u64::from(shape.current_mtu()));
        self.carrier_current_app_limited = Some(shape.app_limited());
    }

    fn accepts_native_carrier_observation(&self, path_instance_id: CarrierPathInstanceId) -> bool {
        !self.manual_disabled
            && self.path_instance_id == Some(path_instance_id)
            && self.data_plane_failure_instance_id != Some(path_instance_id)
    }

    fn accepts_liveness_sample(&self, path_instance_id: CarrierPathInstanceId) -> bool {
        self.state != SchedulerPathState::Draining
            && self.accepts_native_carrier_observation(path_instance_id)
    }

    pub(in crate::runtime) fn mark_failure(
        &mut self,
        now: Instant,
        has_schedulable_alternative: bool,
    ) {
        self.consecutive_failures = self.consecutive_failures.saturating_add(1);
        self.relay_bytes_in_flight = 0;
        self.relay_queue_bytes = 0;
        self.invalidate_path_proofs();
        if self.consecutive_failures == 1 || !has_schedulable_alternative {
            self.state = SchedulerPathState::Suspect;
            self.failed_until = None;
        } else {
            self.state = SchedulerPathState::Failed;
            self.failed_until = Some(now + path_record_failure_cooldown(self));
        }
    }

    pub(in crate::runtime) fn mark_data_plane_failure(
        &mut self,
        path_instance_id: CarrierPathInstanceId,
        now: Instant,
        has_schedulable_alternative: bool,
    ) -> bool {
        if self.path_instance_id != Some(path_instance_id)
            || self.data_plane_failure_instance_id == Some(path_instance_id)
        {
            return false;
        }
        self.data_plane_failure_instance_id = Some(path_instance_id);
        self.consecutive_failures = self.consecutive_failures.saturating_add(1);
        self.relay_bytes_in_flight = 0;
        self.relay_queue_bytes = 0;
        // Product and native carrier evidence belongs to the failed association.
        self.clear_product_delivery_rate_evidence();
        self.clear_native_carrier_state();
        self.tcp_capacity.reset_after_data_plane_failure();
        self.invalidate_path_proofs();
        if has_schedulable_alternative {
            self.state = SchedulerPathState::Failed;
            self.failed_until = Some(now + path_record_failure_cooldown(self));
        } else {
            self.state = SchedulerPathState::Suspect;
            self.failed_until = None;
        }
        true
    }

    fn clear_native_carrier_state(&mut self) {
        self.native_delivery = None;
        self.native_authority_stamp = None;
        self.native_authority_basis = None;
        self.native_authority_rate_bps = None;
        self.native_scheduling_shape = None;
        self.native_authority_pacing_rate_bps = None;
        self.native_authority_inflight_limit_bytes = None;
        self.carrier_srtt_ms = None;
        self.carrier_rttvar_ms = None;
        self.carrier_timing = None;
        self.carrier_loss_rate = None;
        self.carrier_ecn_rate = None;
        self.carrier_loss_observed_at = None;
        self.quic_open_loss_validity = None;
        self.carrier_ecn_observed_at = None;
        self.carrier_approximate_delivery_rate_bps = None;
        self.carrier_approximate_pacing_rate_bps = None;
        self.carrier_approximate_loss_ppm = None;
        self.carrier_approximate_observed_at = None;
        self.carrier_bytes_in_flight = 0;
        self.carrier_bytes_in_flight_observed = false;
        self.carrier_queue_bytes = 0;
        self.carrier_queue_bytes_observed = false;
        self.carrier_inflight_limit_bytes = 0;
        self.carrier_native_window_sample = None;
        self.native_drain_observed = false;
        self.clear_native_delivery_rate_evidence();
        self.carrier_current_app_limited = None;
    }

    fn clear_physical_carrier_state(&mut self) {
        self.peer_round_trip = None;
        self.peer_timing = None;
        self.data_plane_failure_instance_id = None;
        self.wire_path_id = None;
        self.peer_usage = None;
        self.path_instance_id = None;
        self.peer_usage_sequence = None;
        self.native_capacity_epoch = 0;
        self.consecutive_failures = 0;
        self.measured_srtt_ms = None;
        self.measured_jitter_ms = None;
        self.measured_timing = None;
        self.measured_loss_rate = None;
        self.clear_delivery_rate_evidence();
        self.clear_product_delivery_rate_evidence();
        self.failed_until = None;
        // Configured slots do not own Product load. Preserve only cold opens
        // that have not authenticated a carrier yet; predecessor-incarnation
        // demand must never be projected onto its successor.
        self.bound_datagrams = 0;
        self.active_flows = self.prospective_active_flows;
        self.active_latency_sensitive_flows = self.prospective_active_latency_sensitive_flows;
        self.relay_bytes_in_flight = 0;
        self.relay_queue_bytes = 0;
        self.clear_native_carrier_state();
        self.tcp_capacity.reset_after_data_plane_failure();
        self.invalidate_path_proofs();
        self.state = if self.manual_disabled {
            SchedulerPathState::Failed
        } else {
            SchedulerPathState::Suspect
        };
    }

    pub(in crate::runtime) fn record_relay_send(
        &mut self,
        path_instance_id: CarrierPathInstanceId,
        bytes: usize,
    ) {
        if !self.accepts_native_carrier_observation(path_instance_id) {
            return;
        }
        self.relay_bytes_in_flight = self.relay_bytes_in_flight.saturating_add(bytes as u64);
    }

    pub(in crate::runtime) fn release_relay_inflight(
        &mut self,
        path_instance_id: CarrierPathInstanceId,
        bytes: usize,
    ) -> bool {
        if self.path_instance_id != Some(path_instance_id) {
            return false;
        }
        self.relay_bytes_in_flight = self.relay_bytes_in_flight.saturating_sub(bytes as u64);
        self.is_product_quiescent_for_instance(path_instance_id)
    }
}

#[cfg(test)]
#[path = "tests_health.rs"]
mod tests;
