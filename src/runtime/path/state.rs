//! Shared client-path evidence and carrier-neutral capacity budgets.
//!
//! One health lock makes mixed TCP/QUIC observations coherent. Each carrier
//! module owns its reservation, proof, and rollback transaction.

use super::client_session::{ClientSessionLifecycle, ClientSessionRetirement};
#[cfg(test)]
use super::commands::CapacityProbeCommandTicket;
#[cfg(test)]
use super::health::RequestCapacityReconciliationView;
use super::health::{ClientPathHealth, ClientPathHealthRecord, RelayPathLoadOwner};
#[cfg(test)]
use super::model::PathDeliveryStats;
use super::model::{
    ClientPathObservation, UdpDatagramPathObservation, path_observation_is_idle_for_probe,
    path_record_failure_cooldown,
};
#[cfg(test)]
use super::proof::PathProofObservation;
use super::set::ClientPathContext;
use super::tcp::capacity::RequestTcpCapacityProbeSession;
#[cfg(test)]
use super::tcp::capacity::{RequestTcpCapacityProbeLease, RequestTcpCapacityProofQuery};
use super::tcp::group::{ClientTcpCarrierGroups, ClientTcpEndpointPolicy};
use super::webhook::{ClientPathWebhookObserver, ConfiguredPathObservation, ProbeTrigger};
#[cfg(test)]
use super::*;
use crate::model::capacity::PathRateSample;
#[cfg(test)]
use crate::model::capacity::reliable_capacity_measurement_session_limit_bytes;
use crate::model::path::{CarrierPathInstanceId, RelayPathInstance, RelayPathKey};
use crate::model::timing::path_open_pto_multiplier;
use crate::protocol::{DatagramFlowId, PathId, PathUsage, StreamId, UnderlayProtocol};
use crate::runtime::error::RuntimeError;
use crate::scheduler::TrafficClass;
#[cfg(test)]
use std::collections::HashMap;
use std::future::Future;
use std::pin::Pin;
use std::sync::{
    Arc, Mutex, OnceLock,
    atomic::{AtomicU64, Ordering},
};
use std::time::{Duration, Instant};
use tokio::sync::Notify;

pub(in crate::runtime) type ArmedClientPathModelPublication =
    Pin<Box<dyn Future<Output = ()> + Send>>;

pub(in crate::runtime) struct ClientTcpCarrierPublication {
    pub(in crate::runtime) path_index: usize,
    pub(in crate::runtime) path_id: PathId,
    pub(in crate::runtime) path_instance_id: CarrierPathInstanceId,
    pub(in crate::runtime) peer_usage_sequence: u64,
    pub(in crate::runtime) peer_usage: PathUsage,
    pub(in crate::runtime) readiness_rtt: Option<Duration>,
    pub(super) peer_timing: Option<Arc<super::peer_round_trip::PeerRoundTrip>>,
    pub(in crate::runtime) local_addr: Option<std::net::SocketAddr>,
    pub(in crate::runtime) peer_addr: Option<std::net::SocketAddr>,
}

/// Coherent health/load state plus a narrow physical-lifecycle transaction.
#[derive(Debug)]
pub(in crate::runtime) struct ClientPathState {
    // Serializes only authority-bearing physical-carrier publication,
    // retirement, failure, and Product-open commit. Sampled RTT/rate/loss
    // telemetry remains on `health` alone and cannot delay lifecycle commits.
    carrier_lifecycle: Mutex<()>,
    health: Mutex<ClientPathHealth>,
    session_lifecycle: ClientSessionLifecycle,
    // Accessed only while `health` is locked so logical Product ownership and
    // physical replacement share one transaction boundary.
    active_product_flows: AtomicU64,
    next_reliable_stream_id: Mutex<u64>,
    next_datagram_flow_id: Mutex<u64>,
    request_tcp_capacity_probe: RequestTcpCapacityProbeSession,
    // Measurement and eligibility publication is separate from transient
    // Product load mutation. A blocked ACK-gap owner needs the former to make
    // a newly measured alternate selectable, while the latter would create a
    // self-wake loop during ordinary queue/in-flight accounting.
    path_model_generation: AtomicU64,
    path_structural_generation: AtomicU64,
    path_model_publication: Arc<Notify>,
    path_structural_publication: Arc<Notify>,
    // Setup, policy or recovery of an existing carrier can resolve an
    // initial tier. Ordinary traffic samples must not wake all openers.
    initial_tier_changed: Notify,
    // Physical maintenance drives setup independently of a Product open.
    // Count its owners, never the number of joined or healthy members.
    carrier_maintenance: AtomicU64,
    webhook_observer: OnceLock<Arc<ClientPathWebhookObserver>>,
}

impl ClientPathState {
    pub(in crate::runtime) fn new(health: ClientPathHealth) -> Arc<Self> {
        let tcp_path_count = health.tcp.len();
        Arc::new(Self {
            carrier_lifecycle: Mutex::new(()),
            health: Mutex::new(health),
            session_lifecycle: ClientSessionLifecycle::new(),
            active_product_flows: AtomicU64::new(0),
            next_reliable_stream_id: Mutex::new(0),
            next_datagram_flow_id: Mutex::new(0),
            request_tcp_capacity_probe: RequestTcpCapacityProbeSession::new(tcp_path_count),
            path_model_generation: AtomicU64::new(0),
            path_structural_generation: AtomicU64::new(0),
            path_model_publication: Arc::new(Notify::new()),
            path_structural_publication: Arc::new(Notify::new()),
            initial_tier_changed: Notify::new(),
            carrier_maintenance: AtomicU64::new(0),
            webhook_observer: OnceLock::new(),
        })
    }

    pub(in crate::runtime) fn attach_webhook_publisher(
        &self,
        publisher: crate::runtime::webhook::EventPublisher,
        outbound: String,
        session_id: crate::protocol::SessionId,
        paths: Vec<ConfiguredPathObservation>,
    ) -> Arc<ClientPathWebhookObserver> {
        self.webhook_observer
            .get_or_init(|| ClientPathWebhookObserver::new(publisher, outbound, session_id, paths))
            .clone()
    }

    fn webhook_observer(&self) -> Option<&Arc<ClientPathWebhookObserver>> {
        self.webhook_observer.get()
    }

    pub(in crate::runtime) fn webhook_wants_carrier_details(&self) -> bool {
        self.webhook_observer()
            .is_some_and(|observer| observer.wants_carrier_details())
    }

    pub(in crate::runtime) fn webhook_wants_validated_addresses(&self) -> bool {
        self.webhook_observer()
            .is_some_and(|observer| observer.wants_validated_addresses())
    }

    pub(in crate::runtime) fn update_webhook_path_policy(
        &self,
        config_ordinal: usize,
        policy: &'static str,
        actor: &'static str,
    ) {
        if let Some(observer) = self.webhook_observer() {
            observer.update_path_policy(config_ordinal, policy, actor);
        }
    }

    pub(in crate::runtime) fn publish_validated_udp_peer_address(
        &self,
        index: usize,
        path_instance_id: CarrierPathInstanceId,
        revision: u64,
        peer: std::net::SocketAddr,
        skipped_revisions: u64,
    ) {
        let _lifecycle = self
            .carrier_lifecycle
            .lock()
            .expect("client carrier lifecycle lock");
        let current = self
            .health
            .lock()
            .expect("client path health lock")
            .udp
            .get(index)
            .is_some_and(|record| record.path_instance_id() == Some(path_instance_id));
        if current && let Some(observer) = self.webhook_observer() {
            observer.update_peer_address(
                RelayPathKey {
                    underlay: UnderlayProtocol::Udp,
                    index,
                },
                path_instance_id,
                revision,
                peer,
                skipped_revisions,
            );
        }
    }

    pub(in crate::runtime) fn begin_background_probe(
        &self,
        underlay: UnderlayProtocol,
        index: usize,
        trigger: ProbeTrigger,
    ) -> Option<super::webhook::ClientProbeAttempt> {
        self.webhook_observer()?
            .begin_probe(RelayPathKey { underlay, index }, trigger)
    }

    pub(in crate::runtime) fn health(&self) -> &Mutex<ClientPathHealth> {
        &self.health
    }

    pub(in crate::runtime) fn session_lifecycle(&self) -> &ClientSessionLifecycle {
        &self.session_lifecycle
    }

    pub(in crate::runtime) fn execution_domain(&self) -> quinn::ExecutionDomain {
        self.session_lifecycle.execution_domain()
    }

    pub(in crate::runtime) fn session_retirement(&self) -> ClientSessionRetirement {
        self.session_lifecycle.retirement()
    }

    /// Applies one path mutation while owning the coherent health lock.
    pub(in crate::runtime) fn mutate_path_eligibility<R>(
        &self,
        key: RelayPathKey,
        mutation: impl FnOnce(&mut ClientPathHealthRecord) -> R,
    ) -> Option<R> {
        self.mutate_eligible_path_if(key, |_| true, mutation)
    }

    fn mutate_eligible_path_if<R>(
        &self,
        key: RelayPathKey,
        eligible: impl FnOnce(&ClientPathHealth) -> bool,
        mutation: impl FnOnce(&mut ClientPathHealthRecord) -> R,
    ) -> Option<R> {
        let mut health = self.health.lock().expect("client path health lock");
        if !eligible(&health) {
            return None;
        }
        let record = health.path_record_mut(key)?;
        let cooling = record.live_carrier_cooldown().is_some();
        let result = record.mutate_eligibility(mutation);
        if cooling && record.live_carrier_cooldown().is_none() {
            drop(health);
            self.initial_tier_changed.notify_waiters();
        }
        Some(result)
    }

    /// Publishes a measurement/eligibility mutation after releasing the
    /// coherent health lock. Transient Product load accounting deliberately
    /// continues to use `mutate_path_eligibility` directly.
    pub(in crate::runtime) fn mutate_path_model<R>(
        &self,
        key: RelayPathKey,
        mutation: impl FnOnce(&mut ClientPathHealthRecord) -> R,
    ) -> Option<R> {
        let result = self.mutate_path_eligibility(key, mutation)?;
        self.path_structural_generation
            .fetch_add(1, Ordering::Release);
        self.path_structural_publication.notify_waiters();
        self.path_model_generation.fetch_add(1, Ordering::Release);
        self.path_model_publication.notify_waiters();
        Some(result)
    }

    /// Publishes routine steady-state telemetry while advancing
    /// `path_structural_generation` only if structural eligibility, evidence
    /// presence, or carrier recovery status changed.
    pub(in crate::runtime) fn mutate_path_model_telemetry<R>(
        &self,
        key: RelayPathKey,
        force_structural: bool,
        mutation: impl FnOnce(&mut ClientPathHealthRecord) -> R,
    ) -> Option<R> {
        let mut structural_changed = force_structural;
        let result = self.mutate_path_eligibility(key, |record| {
            let before = (
                record.eligibility_epoch(),
                record.product_delivery_samples > 0,
                record.carrier_srtt_ms.is_some(),
            );
            let out = mutation(record);
            let after = (
                record.eligibility_epoch(),
                record.product_delivery_samples > 0,
                record.carrier_srtt_ms.is_some(),
            );
            if before != after {
                structural_changed = true;
            }
            out
        })?;
        if structural_changed {
            self.path_structural_generation
                .fetch_add(1, Ordering::Release);
            self.path_structural_publication.notify_waiters();
        }
        self.path_model_generation.fetch_add(1, Ordering::Release);
        self.path_model_publication.notify_waiters();
        Some(result)
    }

    pub(in crate::runtime) fn path_model_generation(&self) -> u64 {
        self.path_model_generation.load(Ordering::Acquire)
    }

    pub(in crate::runtime) fn path_structural_generation(&self) -> u64 {
        self.path_structural_generation.load(Ordering::Acquire)
    }

    /// Arms the notification before re-reading the generation. This covers
    /// both publication-before-arm and publication-after-arm without polling.
    pub(in crate::runtime) fn arm_path_model_publication(
        &self,
        observed_generation: u64,
    ) -> ArmedClientPathModelPublication {
        let mut publication = Box::pin(self.path_model_publication.clone().notified_owned());
        publication.as_mut().enable();
        if self.path_model_generation() != observed_generation {
            Box::pin(std::future::ready(()))
        } else {
            publication
        }
    }

    pub(in crate::runtime) fn arm_path_structural_publication(
        &self,
        observed_generation: u64,
    ) -> ArmedClientPathModelPublication {
        let mut publication = Box::pin(self.path_structural_publication.clone().notified_owned());
        publication.as_mut().enable();
        if self.path_structural_generation() != observed_generation {
            Box::pin(std::future::ready(()))
        } else {
            publication
        }
    }

    pub(in crate::runtime) fn tcp_path_observation_for_instance(
        &self,
        index: usize,
        path_instance_id: CarrierPathInstanceId,
    ) -> Option<(
        ClientPathObservation,
        Option<crate::runtime::path::CarrierNativeWindowSample>,
    )> {
        let health = self.health.lock().expect("client path health lock");
        let record = health.tcp_record(index)?;
        let at = Instant::now();
        let observation = record.observation_for_instance_at(path_instance_id, at)?;
        Some((
            observation,
            record
                .carrier_native_window_sample
                .filter(|sample| sample.fresh_at(at)),
        ))
    }

    /// Installs the first preference from a newly authenticated carrier. A new
    /// carrier instance restarts its sequence space at zero.
    #[cfg(test)]
    pub(in crate::runtime) fn install_peer_path_usage(
        &self,
        underlay: UnderlayProtocol,
        index: usize,
        path_instance_id: CarrierPathInstanceId,
        sequence: u64,
        usage: PathUsage,
    ) {
        let _lifecycle = self
            .carrier_lifecycle
            .lock()
            .expect("client carrier lifecycle lock");
        let mut health = self.health.lock().expect("client path health lock");
        if let Some(record) = health.path_record_mut(RelayPathKey { underlay, index }) {
            record.mutate_eligibility(|record| {
                record.install_peer_usage(path_instance_id, sequence, usage);
            });
        }
    }

    pub(in crate::runtime) fn path_instance_id(
        &self,
        underlay: UnderlayProtocol,
        index: usize,
    ) -> Option<CarrierPathInstanceId> {
        self.health
            .lock()
            .expect("client path health lock")
            .path_record(RelayPathKey { underlay, index })
            .and_then(ClientPathHealthRecord::path_instance_id)
    }

    /// Publishes the physical QUIC owner and its scheduler identity in one
    /// owner-held lifecycle transaction. The caller already owns the QUIC
    /// connection slot, establishing the global order
    /// `connection owner -> carrier lifecycle -> health`.
    #[allow(clippy::too_many_arguments)]
    pub(in crate::runtime) fn publish_udp_peer_path_usage_committed(
        &self,
        index: usize,
        path_id: PathId,
        path_instance_id: CarrierPathInstanceId,
        native_capacity_epoch: u64,
        sequence: u64,
        usage: PathUsage,
        address_revision: u64,
        local_addr: Option<std::net::SocketAddr>,
        peer_addr: Option<std::net::SocketAddr>,
        carrier_is_live: impl FnOnce() -> bool,
        publish_owner: impl FnOnce(),
    ) -> bool {
        let _lifecycle = self
            .carrier_lifecycle
            .lock()
            .expect("client carrier lifecycle lock");
        let mut health = self.health.lock().expect("client path health lock");
        if !carrier_is_live() {
            return false;
        }
        let Some(record) = health.udp.get_mut(index) else {
            return false;
        };
        record.mutate_eligibility(|record| {
            record.install_udp_peer_usage(
                path_id,
                path_instance_id,
                native_capacity_epoch,
                sequence,
                usage,
            );
        });
        publish_owner();
        drop(health);
        self.initial_tier_changed.notify_waiters();
        if let Some(observer) = self.webhook_observer() {
            observer.publish_ready(
                RelayPathKey {
                    underlay: UnderlayProtocol::Udp,
                    index,
                },
                path_instance_id,
                path_id,
                local_addr,
                peer_addr,
                address_revision,
                usage,
            );
        }
        drop(_lifecycle);
        true
    }

    /// Publishes exact physical failure and removes the matching QUIC owner in
    /// the same lifecycle transaction. `retire_owner` must not wait or acquire
    /// another lock; the caller already holds the connection-owner mutex.
    pub(in crate::runtime) fn settle_udp_path_instance_failure(
        &self,
        index: usize,
        path_instance_id: CarrierPathInstanceId,
        retire_owner: impl FnOnce(),
    ) -> bool {
        let _lifecycle = self
            .carrier_lifecycle
            .lock()
            .expect("client carrier lifecycle lock");
        let now = Instant::now();
        let mut health = self.health.lock().expect("client path health lock");
        let has_schedulable_alternative = health.has_schedulable_alternative(
            RelayPathKey {
                underlay: UnderlayProtocol::Udp,
                index,
            },
            now,
        );
        let marked = health.udp.get_mut(index).is_some_and(|record| {
            record.mutate_eligibility(|record| {
                record.mark_data_plane_failure(path_instance_id, now, has_schedulable_alternative)
            })
        });
        // The connection owner is authoritative for physical membership even
        // when an exact callback already published the same health failure.
        retire_owner();
        drop(health);
        if let Some(observer) = self.webhook_observer() {
            observer.close(
                RelayPathKey {
                    underlay: UnderlayProtocol::Udp,
                    index,
                },
                path_instance_id,
                false,
                "carrier_lost",
            );
        }
        drop(_lifecycle);
        marked
    }

    /// Freezes the complete establishment-transaction clock from the exact
    /// live owner before failure clears its native RTT variation. This clock
    /// bounds successor attempts; it is not a probe period or health sample.
    pub(in crate::runtime) fn udp_path_owner_reconciliation_interval_for_instance(
        &self,
        index: usize,
        path_instance_id: CarrierPathInstanceId,
    ) -> Option<Duration> {
        let health = self.health.lock().expect("client path health lock");
        let record = health
            .udp
            .get(index)
            .filter(|record| record.path_instance_id() == Some(path_instance_id))?;
        Some(path_record_failure_cooldown(record).saturating_mul(path_open_pto_multiplier(None)))
    }

    pub(in crate::runtime) fn mark_udp_path_establishment_failure_if_current(
        &self,
        index: usize,
        expected_path_instance_id: Option<CarrierPathInstanceId>,
    ) -> bool {
        let _lifecycle = self
            .carrier_lifecycle
            .lock()
            .expect("client carrier lifecycle lock");
        let now = Instant::now();
        let mut health = self.health.lock().expect("client path health lock");
        let has_schedulable_alternative = health.has_schedulable_alternative(
            RelayPathKey {
                underlay: UnderlayProtocol::Udp,
                index,
            },
            now,
        );
        let Some(current) = health.udp.get_mut(index) else {
            return false;
        };
        if !current.accepts_endpoint_failure_for_expected_owner(expected_path_instance_id) {
            return false;
        }
        current.mutate_eligibility(|current| {
            current.mark_failure(now, has_schedulable_alternative);
        });
        drop(health);
        self.initial_tier_changed.notify_waiters();
        if let Some(observer) = self.webhook_observer() {
            observer.mark_establishment_failure(
                RelayPathKey {
                    underlay: UnderlayProtocol::Udp,
                    index,
                },
                "establishment_failed",
            );
        }
        drop(_lifecycle);
        true
    }

    /// Publishes while the caller owns the matching endpoint-policy
    /// commitment. This permits the carrier-group owner to swap its
    /// physical command owner in the same health transaction.
    pub(in crate::runtime) fn publish_tcp_peer_path_usage_committed(
        &self,
        publication: ClientTcpCarrierPublication,
        publish_readiness: impl FnOnce(),
    ) {
        let _lifecycle = self
            .carrier_lifecycle
            .lock()
            .expect("client carrier lifecycle lock");
        {
            let mut health = self.health.lock().expect("client path health lock");
            let record = health
                .tcp
                .get_mut(publication.path_index)
                .expect("TCP carrier actor must have one health record");
            record.mutate_eligibility(|record| {
                record.install_tcp_peer_usage(
                    publication.path_id,
                    publication.path_instance_id,
                    publication.peer_usage_sequence,
                    publication.peer_usage,
                );
                record.peer_timing = publication.peer_timing.clone();
            });
            publish_readiness();
            drop(health);
        }
        self.initial_tier_changed.notify_waiters();
        if let Some(observer) = self.webhook_observer() {
            observer.publish_ready(
                RelayPathKey {
                    underlay: UnderlayProtocol::Tcp,
                    index: publication.path_index,
                },
                publication.path_instance_id,
                publication.path_id,
                publication.local_addr,
                publication.peer_addr,
                0,
                publication.peer_usage,
            );
        }
        drop(_lifecycle);
        if let Some(readiness_rtt) = publication.readiness_rtt {
            let _ = self.mutate_path_model(
                RelayPathKey {
                    underlay: UnderlayProtocol::Tcp,
                    index: publication.path_index,
                },
                |record| {
                    record.mark_readiness_round_trip_for_instance(
                        publication.path_instance_id,
                        readiness_rtt,
                    )
                },
            );
        }
    }

    /// Commits an authenticated TCP successor only while the expected
    /// predecessor still owns the stable member.
    ///
    /// Product admission uses this same health lock. Work committed before
    /// the swap remains fenced to the predecessor and follows ordinary ordered
    /// retirement; work committed after it observes only the successor.
    pub(in crate::runtime) fn publish_tcp_replacement_if_current(
        &self,
        predecessor_instance_id: CarrierPathInstanceId,
        publication: ClientTcpCarrierPublication,
        publish_readiness: impl FnOnce(),
    ) -> bool {
        let _lifecycle = self
            .carrier_lifecycle
            .lock()
            .expect("client carrier lifecycle lock");
        {
            let mut health = self.health.lock().expect("client path health lock");
            let record = health
                .tcp
                .get_mut(publication.path_index)
                .expect("TCP carrier actor must have one health record");
            if record.path_instance_id() != Some(predecessor_instance_id) {
                return false;
            }
            record.mutate_eligibility(|record| {
                record.install_tcp_peer_usage(
                    publication.path_id,
                    publication.path_instance_id,
                    publication.peer_usage_sequence,
                    publication.peer_usage,
                );
                record.peer_timing = publication.peer_timing.clone();
            });
            publish_readiness();
            drop(health);
        }
        self.initial_tier_changed.notify_waiters();
        if let Some(observer) = self.webhook_observer() {
            observer.replace_ready(
                RelayPathKey {
                    underlay: UnderlayProtocol::Tcp,
                    index: publication.path_index,
                },
                predecessor_instance_id,
                publication.path_instance_id,
                publication.path_id,
                publication.local_addr,
                publication.peer_addr,
                0,
                publication.peer_usage,
            );
        }
        drop(_lifecycle);
        if let Some(readiness_rtt) = publication.readiness_rtt {
            let _ = self.mutate_path_model(
                RelayPathKey {
                    underlay: UnderlayProtocol::Tcp,
                    index: publication.path_index,
                },
                |record| {
                    record.mark_readiness_round_trip_for_instance(
                        publication.path_instance_id,
                        readiness_rtt,
                    )
                },
            );
        }
        true
    }

    fn acquire_product_flow(&self) {
        let _health = self.health.lock().expect("client path health lock");
        self.active_product_flows
            .fetch_update(Ordering::Relaxed, Ordering::Relaxed, |active| {
                active.checked_add(1)
            })
            .expect("bounded Product flow count cannot overflow");
    }

    fn release_product_flow(&self) -> bool {
        let health = self.health.lock().expect("client path health lock");
        let previous = self.active_product_flows.fetch_sub(1, Ordering::Relaxed);
        assert!(previous > 0, "Product flow ownership released exactly once");
        previous == 1 && health.is_product_quiescent()
    }

    pub(in crate::runtime) fn mark_tcp_path_establishment_failure_for_endpoint_generation(
        &self,
        index: usize,
        endpoint_policy: &ClientTcpEndpointPolicy,
        endpoint_generation: u64,
    ) -> bool {
        let marked = endpoint_policy.with_current(endpoint_generation, || {
            let _lifecycle = self
                .carrier_lifecycle
                .lock()
                .expect("client carrier lifecycle lock");
            let now = Instant::now();
            let mut health = self.health.lock().expect("client path health lock");
            let has_schedulable_alternative = health.has_schedulable_alternative(
                RelayPathKey {
                    underlay: UnderlayProtocol::Tcp,
                    index,
                },
                now,
            );
            let record = health
                .tcp
                .get_mut(index)
                .expect("TCP carrier actor must have one health record");
            record.mutate_eligibility(|record| {
                record.mark_failure(now, has_schedulable_alternative);
            });
            drop(health);
            self.initial_tier_changed.notify_waiters();
            if let Some(observer) = self.webhook_observer() {
                observer.mark_establishment_failure(
                    RelayPathKey {
                        underlay: UnderlayProtocol::Tcp,
                        index,
                    },
                    "establishment_failed",
                );
            }
            true
        });
        marked.unwrap_or(false)
    }

    pub(in crate::runtime) fn update_peer_path_usage(
        &self,
        underlay: UnderlayProtocol,
        index: usize,
        path_instance_id: CarrierPathInstanceId,
        sequence: u64,
        usage: PathUsage,
    ) -> bool {
        let key = RelayPathKey { underlay, index };
        let _lifecycle = self
            .carrier_lifecycle
            .lock()
            .expect("client carrier lifecycle lock");
        let outcome = self.mutate_path_model(key, |record| {
            let before = record.peer_usage;
            let accepted = record.update_peer_usage(path_instance_id, sequence, usage);
            (accepted, before)
        });
        let Some((accepted, before)) = outcome else {
            return false;
        };
        if accepted
            && before != Some(usage)
            && let Some(observer) = self.webhook_observer()
        {
            observer.update_peer_usage(key, path_instance_id, usage);
        }
        drop(_lifecycle);
        accepted
    }

    pub(in crate::runtime) fn peer_path_usage(
        &self,
        underlay: UnderlayProtocol,
        index: usize,
    ) -> Option<PathUsage> {
        let health = self.health.lock().expect("client path health lock");
        health
            .path_record(RelayPathKey { underlay, index })
            .and_then(|record| record.peer_usage)
    }

    /// Publishes an unexpected carrier loss once. Relay cleanup may observe the
    /// same loss later, so the health record deduplicates repeated reports.
    pub(in crate::runtime) fn mark_path_instance_data_plane_failure(
        &self,
        key: RelayPathKey,
        path_instance_id: CarrierPathInstanceId,
    ) -> bool {
        self.mark_path_instance_data_plane_failure_with_reason(
            key,
            path_instance_id,
            "carrier_lost",
        )
    }

    pub(in crate::runtime) fn mark_path_instance_data_plane_failure_with_reason(
        &self,
        key: RelayPathKey,
        path_instance_id: CarrierPathInstanceId,
        reason: &'static str,
    ) -> bool {
        let _lifecycle = self
            .carrier_lifecycle
            .lock()
            .expect("client carrier lifecycle lock");
        let now = Instant::now();
        let mut health = self.health.lock().expect("client path health lock");
        let has_schedulable_alternative = health.has_schedulable_alternative(key, now);
        let Some(current) = health.path_record_mut(key) else {
            return false;
        };
        let marked = current.mutate_eligibility(|current| {
            current.mark_data_plane_failure(path_instance_id, now, has_schedulable_alternative)
        });
        drop(health);
        if let Some(observer) = self.webhook_observer() {
            observer.close(key, path_instance_id, false, reason);
        }
        drop(_lifecycle);
        marked
    }

    pub(in crate::runtime) fn retire_path_instance_planned(
        &self,
        key: RelayPathKey,
        path_instance_id: CarrierPathInstanceId,
    ) -> bool {
        let _lifecycle = self
            .carrier_lifecycle
            .lock()
            .expect("client carrier lifecycle lock");
        let mut health = self.health.lock().expect("client path health lock");
        let Some(record) = health.path_record_mut(key) else {
            return false;
        };
        let retired =
            record.mutate_eligibility(|record| record.retire_planned_instance(path_instance_id));
        drop(health);
        if let Some(observer) = self.webhook_observer() {
            observer.close(key, path_instance_id, true, "planned_retirement");
        }
        drop(_lifecycle);
        retired
    }

    pub(in crate::runtime) fn begin_path_instance_planned_retirement(
        &self,
        key: RelayPathKey,
        path_instance_id: CarrierPathInstanceId,
    ) -> bool {
        let _lifecycle = self
            .carrier_lifecycle
            .lock()
            .expect("client carrier lifecycle lock");
        let mut health = self.health.lock().expect("client path health lock");
        let Some(record) = health.path_record_mut(key) else {
            return false;
        };
        let draining = record.mutate_eligibility(|record| {
            record.begin_planned_instance_retirement(path_instance_id)
        });
        drop(health);
        if draining && let Some(observer) = self.webhook_observer() {
            observer.begin_retirement(key, path_instance_id);
        }
        drop(_lifecycle);
        draining
    }

    /// Linearization point between an accepted Product value and physical
    /// carrier replacement/failure. A successful return makes the accepted
    /// value the durable owner; a later replacement is subsequent lifecycle,
    /// not grounds for retroactively rejecting that value.
    pub(in crate::runtime) fn try_commit_path_instance(
        &self,
        key: RelayPathKey,
        path_instance_id: CarrierPathInstanceId,
    ) -> bool {
        let _lifecycle = self
            .carrier_lifecycle
            .lock()
            .expect("client carrier lifecycle lock");
        self.health
            .lock()
            .expect("client path health lock")
            .path_record(key)
            .is_some_and(|record| record.accepts_product_commit(path_instance_id))
    }

    pub(in crate::runtime::path) fn request_tcp_capacity_probe_session(
        &self,
    ) -> &RequestTcpCapacityProbeSession {
        &self.request_tcp_capacity_probe
    }

    fn release_relay_path_load(
        &self,
        key: RelayPathKey,
        owner: RelayPathLoadOwner,
        lane: TrafficClass,
    ) -> bool {
        let mut health = self.health.lock().expect("client path health lock");
        let Some(record) = health.path_record_mut(key) else {
            return false;
        };
        if !record.release_load_for_owner(owner, lane) {
            return false;
        }
        self.active_product_flows.load(Ordering::Relaxed) == 0 && health.is_product_quiescent()
    }

    fn change_relay_path_lane_load(
        &self,
        key: RelayPathKey,
        owner: RelayPathLoadOwner,
        from: TrafficClass,
        to: TrafficClass,
    ) -> bool {
        self.health
            .lock()
            .expect("client path health lock")
            .path_record_mut(key)
            .is_some_and(|record| record.change_lane_load_for_owner(owner, from, to))
    }

    fn bind_relay_path_load_to_instance(
        &self,
        key: RelayPathKey,
        owner: RelayPathLoadOwner,
        path_instance_id: CarrierPathInstanceId,
        lane: TrafficClass,
    ) -> bool {
        self.health
            .lock()
            .expect("client path health lock")
            .path_record_mut(key)
            .is_some_and(|record| record.bind_load_to_instance(owner, path_instance_id, lane))
    }
}

#[derive(Debug)]
pub(in crate::runtime::path) struct RequestCapacityProbeBudget {
    spent_bytes: AtomicU64,
    path_spent_bytes: Box<[AtomicU64]>,
    #[cfg(test)]
    candidate_share_bytes: AtomicU64,
}

impl RequestCapacityProbeBudget {
    pub(in crate::runtime::path) fn new(path_count: usize) -> Self {
        Self {
            spent_bytes: AtomicU64::new(0),
            path_spent_bytes: (0..path_count)
                .map(|_| AtomicU64::new(0))
                .collect::<Vec<_>>()
                .into_boxed_slice(),
            #[cfg(test)]
            candidate_share_bytes: AtomicU64::new(0),
        }
    }

    #[cfg(test)]
    pub(in crate::runtime::path) fn remaining_bytes(&self, limit: u64) -> u64 {
        limit.saturating_sub(self.spent_bytes.load(Ordering::Acquire))
    }

    #[cfg(test)]
    pub(in crate::runtime::path) fn effective_candidate_share_bytes(
        &self,
        proposed_path_limit: u64,
        session_limit: u64,
    ) -> u64 {
        let frozen_limit = self.candidate_share_bytes.load(Ordering::Acquire);
        if frozen_limit == 0 {
            proposed_path_limit.min(session_limit)
        } else {
            frozen_limit
        }
    }

    #[cfg(test)]
    pub(in crate::runtime::path) fn path_remaining_bytes(
        &self,
        path_index: usize,
        proposed_path_limit: u64,
        session_limit: u64,
    ) -> u64 {
        let Some(spent) = self.path_spent_bytes.get(path_index) else {
            return 0;
        };
        let frozen_limit = self.candidate_share_bytes.load(Ordering::Acquire);
        let path_limit = if frozen_limit == 0 {
            proposed_path_limit.min(session_limit)
        } else {
            frozen_limit
        };
        path_limit.saturating_sub(spent.load(Ordering::Acquire))
    }

    #[cfg(test)]
    pub(in crate::runtime::path) fn try_reserve(
        &self,
        path_index: usize,
        bytes: u64,
        proposed_path_limit: u64,
        session_limit: u64,
    ) -> bool {
        let Some(path_spent) = self.path_spent_bytes.get(path_index) else {
            return false;
        };
        let proposed_path_limit = proposed_path_limit.min(session_limit);
        if proposed_path_limit == 0 {
            return false;
        }
        let path_limit = match self.candidate_share_bytes.compare_exchange(
            0,
            proposed_path_limit,
            Ordering::AcqRel,
            Ordering::Acquire,
        ) {
            Ok(_) => proposed_path_limit,
            Err(frozen_limit) => frozen_limit,
        };
        if path_spent
            .fetch_update(Ordering::AcqRel, Ordering::Acquire, |spent| {
                spent.checked_add(bytes).filter(|next| *next <= path_limit)
            })
            .is_err()
        {
            return false;
        }
        if self
            .spent_bytes
            .fetch_update(Ordering::AcqRel, Ordering::Acquire, |spent| {
                spent
                    .checked_add(bytes)
                    .filter(|next| *next <= session_limit)
            })
            .is_err()
        {
            path_spent.fetch_sub(bytes, Ordering::AcqRel);
            return false;
        }
        true
    }

    pub(in crate::runtime::path) fn refund(&self, path_index: usize, bytes: u64) {
        if let Some(path_spent) = self.path_spent_bytes.get(path_index) {
            path_spent.fetch_sub(bytes, Ordering::AcqRel);
            self.spent_bytes.fetch_sub(bytes, Ordering::AcqRel);
        }
    }
}

/// One logical flow may spend one candidate share per protocol. The session
/// retains the full envelope so later flows can still discover other paths.
#[derive(Debug, Default)]
pub(in crate::runtime) struct RequestCapacityProbeCampaignBudget {
    spent_bytes: AtomicU64,
    #[cfg(test)]
    limit_bytes: AtomicU64,
}

impl RequestCapacityProbeCampaignBudget {
    #[cfg(test)]
    pub(in crate::runtime) fn remaining_bytes(&self, proposed_limit: u64) -> u64 {
        let frozen_limit = self.limit_bytes.load(Ordering::Acquire);
        let limit = if frozen_limit == 0 {
            proposed_limit
        } else {
            frozen_limit
        };
        limit.saturating_sub(self.spent_bytes.load(Ordering::Acquire))
    }

    #[cfg(test)]
    pub(in crate::runtime::path) fn try_reserve(&self, bytes: u64, proposed_limit: u64) -> bool {
        if proposed_limit == 0 {
            return false;
        }
        let limit = match self.limit_bytes.compare_exchange(
            0,
            proposed_limit,
            Ordering::AcqRel,
            Ordering::Acquire,
        ) {
            Ok(_) => proposed_limit,
            Err(frozen_limit) => frozen_limit,
        };
        self.spent_bytes
            .fetch_update(Ordering::AcqRel, Ordering::Acquire, |spent| {
                spent.checked_add(bytes).filter(|next| *next <= limit)
            })
            .is_ok()
    }

    pub(in crate::runtime::path) fn refund(&self, bytes: u64) {
        self.spent_bytes.fetch_sub(bytes, Ordering::AcqRel);
    }
}

/// Cancellation-safe ownership of one logical flow's shared path load.
///
/// Opening an attachment acquires a prospective lease before I/O, but retains
/// it only while that open transaction is in flight. An attachment owns path
/// load only after unique product bytes commit. Dropping any transaction owner
/// rolls the scheduler load back.
pub(in crate::runtime) struct RelayPathLoadLease {
    state: Arc<ClientPathState>,
    key: RelayPathKey,
    owner: RelayPathLoadOwner,
    lane: TrafficClass,
    tcp_carrier_groups: Arc<ClientTcpCarrierGroups>,
}

/// Session-owned logical Product lifetime, independent of telemetry and exact
/// physical attachment membership. It covers peer-direction work, retention,
/// and recovery until the Product flow itself becomes terminal.
pub(in crate::runtime) struct ClientSessionProductFlowLease {
    state: Arc<ClientPathState>,
    tcp_carrier_groups: Arc<ClientTcpCarrierGroups>,
}

impl Drop for ClientSessionProductFlowLease {
    fn drop(&mut self) {
        if self.state.release_product_flow() {
            self.tcp_carrier_groups.publish_change();
        }
    }
}

impl RelayPathLoadLease {
    pub(super) fn new(
        state: Arc<ClientPathState>,
        key: RelayPathKey,
        owner: RelayPathLoadOwner,
        lane: TrafficClass,
        tcp_carrier_groups: Arc<ClientTcpCarrierGroups>,
    ) -> Self {
        Self {
            state,
            key,
            owner,
            lane,
            tcp_carrier_groups,
        }
    }

    pub(in crate::runtime) fn set_recorded_lane(&mut self, lane: TrafficClass) {
        if self.lane == lane {
            return;
        }
        let _ = self
            .state
            .change_relay_path_lane_load(self.key, self.owner, self.lane, lane);
        self.lane = lane;
    }

    /// Converts an open-phase anti-stampede claim into exact physical demand.
    /// A concurrent replacement makes the bind fail rather than projecting the
    /// claim onto an unrelated successor.
    pub(in crate::runtime) fn bind_to_instance(
        &mut self,
        path_instance_id: CarrierPathInstanceId,
    ) -> bool {
        if !self.state.bind_relay_path_load_to_instance(
            self.key,
            self.owner,
            path_instance_id,
            self.lane,
        ) {
            return false;
        }
        self.owner = RelayPathLoadOwner::ExactInstance(path_instance_id);
        true
    }

    pub(in crate::runtime) fn key(&self) -> RelayPathKey {
        self.key
    }
}

impl Drop for RelayPathLoadLease {
    fn drop(&mut self) {
        let product_quiescent = self
            .state
            .release_relay_path_load(self.key, self.owner, self.lane);
        if product_quiescent {
            self.tcp_carrier_groups.publish_change();
        }
    }
}

impl ClientPathContext {
    /// Either transport's policy can settle an outstanding choice before
    /// CREATE. Publish only after committing the change and releasing its locks.
    pub(in crate::runtime) fn path_control_committed(&self) {
        self.state.initial_tier_changed.notify_waiters();
    }

    pub(in crate::runtime) fn initial_tier_changed(&self) -> tokio::sync::futures::Notified<'_> {
        self.state.initial_tier_changed.notified()
    }

    /// Physical setup can progress independently of demand while the
    /// maintenance service is running. On shutdown its last owner returns
    /// progress to the opener, including during runtime retirement.
    pub(in crate::runtime) fn track_carrier_maintenance(&self) -> impl Drop + '_ {
        struct Owner<'a>(&'a ClientPathState);
        impl Drop for Owner<'_> {
            fn drop(&mut self) {
                if self.0.carrier_maintenance.fetch_sub(1, Ordering::AcqRel) == 1 {
                    self.0.initial_tier_changed.notify_waiters();
                }
            }
        }
        self.state
            .carrier_maintenance
            .fetch_add(1, Ordering::AcqRel);
        Owner(&self.state)
    }

    #[cfg(test)]
    pub(in crate::runtime) fn publish_udp_join_for_test(
        &self,
        index: usize,
        path_id: PathId,
        instance: CarrierPathInstanceId,
    ) {
        // Exercise the real join publication, including notification of openers.
        // Installing an isolated scheduling record skips that transition.
        assert!(self.state.publish_udp_peer_path_usage_committed(
            index,
            path_id,
            instance,
            1,
            0,
            PathUsage::Available,
            0,
            None,
            None,
            || true,
            || {},
        ));
    }

    pub(in crate::runtime) fn carrier_maintenance_active(&self) -> bool {
        self.state.carrier_maintenance.load(Ordering::Acquire) != 0
    }

    pub(in crate::runtime) fn execution_domain(&self) -> quinn::ExecutionDomain {
        self.state.execution_domain()
    }

    pub(in crate::runtime) fn health(&self) -> &Mutex<ClientPathHealth> {
        self.state.health()
    }

    pub(in crate::runtime) fn path_model_generation(&self) -> u64 {
        self.state.path_model_generation()
    }

    pub(in crate::runtime) fn path_structural_generation(&self) -> u64 {
        self.state.path_structural_generation()
    }

    pub(in crate::runtime) fn arm_path_model_publication(
        &self,
        observed_generation: u64,
    ) -> ArmedClientPathModelPublication {
        self.state.arm_path_model_publication(observed_generation)
    }

    pub(in crate::runtime) fn arm_path_structural_publication(
        &self,
        observed_generation: u64,
    ) -> ArmedClientPathModelPublication {
        self.state
            .arm_path_structural_publication(observed_generation)
    }

    pub(in crate::runtime) fn session_retirement(&self) -> ClientSessionRetirement {
        self.state.session_retirement()
    }

    pub(in crate::runtime) fn ensure_session_active(&self) -> Result<(), RuntimeError> {
        self.state.session_lifecycle().ensure_active()
    }

    /// Completes one outward Product operation against the sticky SessionId
    /// terminal. The first terminal reason owns a concurrently ready result and
    /// is checked again after ordinary settlement.
    pub(in crate::runtime) async fn complete_session_operation<T>(
        &self,
        operation: impl std::future::Future<Output = Result<T, RuntimeError>>,
    ) -> Result<T, RuntimeError> {
        let retirement = self.session_retirement();
        let terminal = retirement.clone().wait();
        tokio::pin!(terminal);
        tokio::pin!(operation);
        tokio::select! {
            biased;
            reason = &mut terminal => Err(RuntimeError::RemoteClosed(reason)),
            result = &mut operation => match retirement.reason() {
                Some(reason) => Err(RuntimeError::RemoteClosed(reason)),
                None => result,
            },
        }
    }

    pub(in crate::runtime) fn commit_if_session_active<T>(
        &self,
        commit: impl FnOnce() -> T,
    ) -> Result<T, RuntimeError> {
        self.state
            .session_lifecycle()
            .commit_if_active(commit)
            .map_err(RuntimeError::RemoteClosed)
    }

    #[cfg(test)]
    pub(in crate::runtime) fn retire_session(
        &self,
        reason: crate::protocol::CloseReason,
    ) -> crate::protocol::CloseReason {
        self.state.session_lifecycle().retire(reason)
    }

    pub(in crate::runtime) fn reserve_session_product_flow(
        &self,
    ) -> Result<ClientSessionProductFlowLease, RuntimeError> {
        self.commit_if_session_active(|| self.state.acquire_product_flow())?;
        Ok(ClientSessionProductFlowLease {
            state: self.state.clone(),
            tcp_carrier_groups: self.tcp_carrier_groups.clone(),
        })
    }

    #[cfg(test)]
    pub(in crate::runtime) fn request_tcp_capacity_probe_remaining_bytes(&self) -> u64 {
        self.state.request_tcp_capacity_probe_remaining_bytes(
            reliable_capacity_measurement_session_limit_bytes(self.mux_limits),
        )
    }

    #[cfg(test)]
    pub(in crate::runtime) fn request_tcp_capacity_probe_candidate_share_bytes(
        &self,
        proposed_path_limit: u64,
    ) -> u64 {
        self.state.request_tcp_capacity_probe_candidate_share_bytes(
            proposed_path_limit,
            reliable_capacity_measurement_session_limit_bytes(self.mux_limits),
        )
    }

    #[cfg(test)]
    pub(in crate::runtime) fn request_tcp_capacity_probe_path_remaining_bytes(
        &self,
        path_index: usize,
        path_limit: u64,
    ) -> u64 {
        self.state.request_tcp_capacity_probe_path_remaining_bytes(
            path_index,
            path_limit,
            reliable_capacity_measurement_session_limit_bytes(self.mux_limits),
        )
    }

    #[cfg(test)]
    #[allow(clippy::too_many_arguments)]
    pub(in crate::runtime) fn try_reserve_request_tcp_capacity_probe(
        &self,
        stream_id: StreamId,
        path_index: usize,
        path_instance: RelayPathInstance,
        token: u64,
        train_bytes: u64,
        path_limit_bytes: u64,
        campaign: Arc<RequestCapacityProbeCampaignBudget>,
        required_timed_bytes: u64,
        valid_after: Instant,
        expires_at: Instant,
        ticket: CapacityProbeCommandTicket,
    ) -> Option<RequestTcpCapacityProbeLease> {
        self.state.try_reserve_request_tcp_capacity_probe(
            stream_id,
            path_index,
            path_instance,
            token,
            train_bytes,
            path_limit_bytes,
            reliable_capacity_measurement_session_limit_bytes(self.mux_limits),
            campaign,
            required_timed_bytes,
            valid_after,
            expires_at,
            ticket,
        )
    }

    #[cfg(test)]
    pub(in crate::runtime) fn request_capacity_reconciliation_view(
        &self,
        stream_id: StreamId,
        tcp_queries: impl Iterator<Item = RequestTcpCapacityProofQuery>,
        now: Instant,
    ) -> RequestCapacityReconciliationView {
        let mut tcp_queries = tcp_queries.peekable();
        if tcp_queries.peek().is_none() {
            return RequestCapacityReconciliationView {
                observed_at: now,
                tcp_proofs: HashMap::new(),
            };
        }
        let health = self.state.health.lock().expect("client path health lock");
        let tcp_proofs = tcp_queries
            .filter_map(|query| {
                health
                    .tcp_record(query.target.key.index)
                    .and_then(|record| {
                        record.tcp_capacity.exact_proof_candidate_at(
                            stream_id,
                            query.target,
                            query.token,
                            now,
                        )
                    })
                    .map(|proof| (query.target, proof))
            })
            .collect();
        RequestCapacityReconciliationView {
            observed_at: now,
            tcp_proofs,
        }
    }

    pub(in crate::runtime) fn allocate_reliable_stream_id(&self) -> Result<StreamId, RuntimeError> {
        self.commit_if_session_active(|| {
            let mut next = self
                .state
                .next_reliable_stream_id
                .lock()
                .expect("client reliable stream ID lock");
            let stream_id = StreamId(*next);
            *next = next
                .checked_add(1)
                .ok_or(RuntimeError::Protocol("reliable stream ID overflow"))?;
            Ok(stream_id)
        })?
    }

    /// Allocates one data-level flow identity shared by every carrier retry.
    pub(in crate::runtime) fn allocate_datagram_flow_id(
        &self,
    ) -> Result<DatagramFlowId, RuntimeError> {
        self.commit_if_session_active(|| {
            let mut next = self
                .state
                .next_datagram_flow_id
                .lock()
                .expect("client datagram flow ID lock");
            let flow_id = DatagramFlowId(*next);
            *next = next
                .checked_add(1)
                .ok_or(RuntimeError::Protocol("datagram flow ID overflow"))?;
            Ok(flow_id)
        })?
    }

    /// Returns the only owner of the newly published scheduler load.
    pub(in crate::runtime) fn try_commit_initial_carrier(
        &self,
        key: RelayPathKey,
        instance: CarrierPathInstanceId,
    ) -> bool {
        self.state.try_commit_path_instance(key, instance)
    }

    pub(in crate::runtime) fn reserve_relay_path_load(
        &self,
        key: RelayPathKey,
        lane: TrafficClass,
    ) -> Option<RelayPathLoadLease> {
        self.reserve_reliable_invitation(key, lane, None)
    }

    /// The last discovery slot is conditional. Two independent stream
    /// selectors can both see a carrier used only by datagrams. Only the
    /// first claimant can take that opportunity on this exact instance.
    pub(in crate::runtime) fn reserve_reliable_invitation(
        &self,
        key: RelayPathKey,
        lane: TrafficClass,
        datagram_only: Option<CarrierPathInstanceId>,
    ) -> Option<RelayPathLoadLease> {
        let owner = self
            .commit_if_session_active(|| {
                self.state
                    .mutate_eligible_path_if(
                        key,
                        |health| {
                            datagram_only.is_none_or(|expected| {
                                self.can_claim_datagram_invitation(health, key, expected)
                            })
                        },
                        |record| record.reserve_current_load(lane, Instant::now()),
                    )
                    .flatten()
            })
            .ok()??;
        Some(RelayPathLoadLease::new(
            self.state.clone(),
            key,
            owner,
            lane,
            self.tcp_carrier_groups.clone(),
        ))
    }

    #[cfg(test)]
    pub(in crate::runtime) fn mark_tcp_path_open_success(
        &self,
        index: usize,
        elapsed: Duration,
        lane: TrafficClass,
    ) {
        if let Some(current) = self
            .state
            .health
            .lock()
            .expect("client path health lock")
            .tcp
            .get_mut(index)
        {
            current.mutate_eligibility(|current| current.mark_open_success(elapsed, lane));
        }
    }

    #[cfg(test)]
    pub(in crate::runtime) fn mark_tcp_path_reserved_open_success(
        &self,
        index: usize,
        elapsed: Duration,
    ) {
        if let Some(current) = self
            .state
            .health
            .lock()
            .expect("client path health lock")
            .tcp
            .get_mut(index)
        {
            current.mutate_eligibility(|current| current.mark_reserved_open_success(elapsed));
        }
    }

    pub(in crate::runtime) fn mark_tcp_path_reserved_open_success_for_instance(
        &self,
        index: usize,
        path_instance_id: CarrierPathInstanceId,
        elapsed: Duration,
    ) -> bool {
        self.commit_if_session_active(|| {
            self.state
                .mutate_path_model(
                    RelayPathKey {
                        underlay: UnderlayProtocol::Tcp,
                        index,
                    },
                    |current| {
                        current.mark_reserved_open_success_for_instance(path_instance_id, elapsed)
                    },
                )
                .unwrap_or(false)
        })
        .unwrap_or(false)
    }

    #[cfg(test)]
    pub(in crate::runtime) fn mark_tcp_path_probe_success(&self, index: usize, elapsed: Duration) {
        if let Some(current) = self
            .state
            .health
            .lock()
            .expect("client path health lock")
            .tcp
            .get_mut(index)
        {
            current.mutate_eligibility(|current| current.mark_success(elapsed));
        }
    }

    #[cfg(test)]
    pub(in crate::runtime) fn should_probe_tcp_path(&self, index: usize) -> bool {
        let now = Instant::now();
        self.state
            .health
            .lock()
            .expect("client path health lock")
            .tcp
            .get_mut(index)
            .is_some_and(|record| {
                record.mutate_eligibility(|record| record.maintain(now));
                !record.manual_disabled
                    && path_observation_is_idle_for_probe(record.observation_at(now))
            })
    }

    pub(in crate::runtime) fn mark_udp_stream_reserved_open_success_for_instance(
        &self,
        index: usize,
        path_instance_id: CarrierPathInstanceId,
        elapsed: Duration,
        accepted: bool,
    ) -> bool {
        if !accepted {
            return false;
        }
        self.commit_if_session_active(|| {
            self.state
                .mutate_path_model(
                    RelayPathKey {
                        underlay: UnderlayProtocol::Udp,
                        index,
                    },
                    |current| {
                        current.mark_reserved_open_success_for_instance(path_instance_id, elapsed)
                    },
                )
                .unwrap_or(false)
        })
        .unwrap_or(false)
    }

    pub(in crate::runtime) fn mark_relay_path_data_plane_failure(&self, path: RelayPathInstance) {
        if !self
            .state
            .mark_path_instance_data_plane_failure(path.key, path.path_instance_id)
            || path.key.underlay != UnderlayProtocol::Tcp
        {
            return;
        }

        if let Some(session) = self.tcp_sessions.get(path.key.index) {
            session.terminate_failed_instance(path.path_instance_id);
        }
    }

    pub(in crate::runtime) fn record_relay_path_send(
        &self,
        instance: RelayPathInstance,
        bytes: usize,
    ) {
        if bytes == 0 {
            return;
        }
        let mut health = self.state.health.lock().expect("client path health lock");
        if let Some(current) = health.path_record_mut(instance.key) {
            current.record_relay_send(instance.path_instance_id, bytes);
        }
    }

    pub(in crate::runtime) fn release_relay_path_inflight(
        &self,
        instance: RelayPathInstance,
        bytes: usize,
    ) {
        if bytes == 0 {
            return;
        }
        let mut health = self.state.health.lock().expect("client path health lock");
        let product_quiescent = health.path_record_mut(instance.key).is_some_and(|current| {
            current.release_relay_inflight(instance.path_instance_id, bytes)
        }) && self.state.active_product_flows.load(Ordering::Relaxed) == 0
            && health.is_product_quiescent();
        drop(health);
        if product_quiescent {
            self.tcp_carrier_groups.publish_change();
        }
    }

    pub(in crate::runtime) fn mark_relay_path_rate_sample(
        &self,
        instance: RelayPathInstance,
        sample: PathRateSample,
    ) {
        let _ = self
            .state
            .mutate_path_model_telemetry(instance.key, false, |current| {
                current.mark_product_delivery_for_instance(instance.path_instance_id, sample);
            });
    }

    #[cfg(test)]
    pub(in crate::runtime) fn mark_relay_path_rate_sample_for_test(
        &self,
        key: RelayPathKey,
        sample: PathRateSample,
    ) {
        let _ = self
            .state
            .mutate_path_model(key, |current| current.mark_product_delivery(sample));
    }

    pub(in crate::runtime) fn mark_relay_path_ack_clock_rate_sample(
        &self,
        instance: RelayPathInstance,
        sample: PathRateSample,
        replace_startup_rate: bool,
    ) {
        let _ =
            self.state
                .mutate_path_model_telemetry(instance.key, replace_startup_rate, |current| {
                    if replace_startup_rate {
                        current.mark_product_delivery_replacing_rate_for_instance(
                            instance.path_instance_id,
                            sample,
                        );
                    } else {
                        current
                            .mark_product_delivery_for_instance(instance.path_instance_id, sample);
                    }
                });
    }

    #[cfg(test)]
    pub(in crate::runtime) fn mark_relay_path_proof_observation(
        &self,
        underlay: UnderlayProtocol,
        index: usize,
        path_instance_id: CarrierPathInstanceId,
        observation: PathProofObservation,
    ) {
        let mut health = self.state.health.lock().expect("client path health lock");
        let records = match underlay {
            UnderlayProtocol::Tcp => &mut health.tcp,
            UnderlayProtocol::Udp => &mut health.udp,
        };
        if let Some(current) = records.get_mut(index) {
            current.mark_path_proof_success(path_instance_id, observation);
        }
    }

    #[cfg(test)]
    pub(in crate::runtime) fn mark_tcp_path_delivery(
        &self,
        index: usize,
        stats: PathDeliveryStats,
    ) {
        let Some(sample) = stats.rate_sample() else {
            return;
        };
        if let Some(current) = self
            .state
            .health
            .lock()
            .expect("client path health lock")
            .tcp
            .get_mut(index)
        {
            current.mark_product_delivery(sample);
        }
    }

    #[cfg(test)]
    pub(in crate::runtime) fn mark_tcp_path_failure(&self, index: usize) {
        let now = Instant::now();
        let mut health = self.state.health.lock().expect("client path health lock");
        let has_schedulable_alternative = health.has_schedulable_alternative(
            RelayPathKey {
                underlay: UnderlayProtocol::Tcp,
                index,
            },
            now,
        );
        if let Some(current) = health.tcp_record_mut(index) {
            current.mutate_eligibility(|current| {
                current.mark_failure(now, has_schedulable_alternative);
            });
        }
    }

    pub(in crate::runtime) fn mark_udp_path_reserved_open_success_for_instance(
        &self,
        index: usize,
        path_instance_id: CarrierPathInstanceId,
        elapsed: Duration,
    ) -> bool {
        self.state
            .mutate_path_model(
                RelayPathKey {
                    underlay: UnderlayProtocol::Udp,
                    index,
                },
                |current| {
                    current.mark_reserved_open_success_for_instance(path_instance_id, elapsed)
                },
            )
            .unwrap_or(false)
    }

    #[cfg(test)]
    pub(in crate::runtime) fn mark_udp_path_open_success(&self, index: usize, elapsed: Duration) {
        let _ = self.commit_if_session_active(|| {
            let _ = self.state.mutate_path_model(
                RelayPathKey {
                    underlay: UnderlayProtocol::Udp,
                    index,
                },
                |current| current.mark_open_success(elapsed, TrafficClass::RealtimeDatagram),
            );
        });
    }

    pub(in crate::runtime) fn mark_udp_path_probe_success_for_instance(
        &self,
        index: usize,
        path_instance_id: CarrierPathInstanceId,
        elapsed: Duration,
    ) -> bool {
        self.state
            .mutate_path_model(
                RelayPathKey {
                    underlay: UnderlayProtocol::Udp,
                    index,
                },
                |current| current.mark_success_for_instance(path_instance_id, elapsed),
            )
            .unwrap_or(false)
    }

    #[cfg(test)]
    pub(in crate::runtime) fn mark_udp_path_probe_success(&self, index: usize, elapsed: Duration) {
        let _ = self.commit_if_session_active(|| {
            let _ = self.state.mutate_path_model(
                RelayPathKey {
                    underlay: UnderlayProtocol::Udp,
                    index,
                },
                |current| current.mark_success(elapsed),
            );
        });
    }

    /// Returns the exact physical carrier observed at the probe decision, or
    /// `None` inside `Some` when probing an endpoint without a carrier.
    pub(in crate::runtime) fn udp_path_probe_expected_instance(
        &self,
        index: usize,
    ) -> Option<Option<CarrierPathInstanceId>> {
        let now = Instant::now();
        self.state
            .mutate_path_model(
                RelayPathKey {
                    underlay: UnderlayProtocol::Udp,
                    index,
                },
                |record| {
                    record.maintain(now);
                    (!record.manual_disabled
                        && path_observation_is_idle_for_probe(record.observation_at(now)))
                    .then(|| record.path_instance_id())
                },
            )
            .flatten()
    }

    #[cfg(test)]
    pub(in crate::runtime) fn mark_udp_datagram_path_delivery(
        &self,
        index: usize,
        stats: PathDeliveryStats,
    ) {
        let Some(sample) = stats.rate_sample() else {
            return;
        };
        let _ = self.state.mutate_path_model(
            RelayPathKey {
                underlay: UnderlayProtocol::Udp,
                index,
            },
            |current| current.mark_delivery(sample),
        );
    }

    pub(in crate::runtime) fn mark_udp_path_feedback_for_instance(
        &self,
        index: usize,
        path_instance_id: CarrierPathInstanceId,
        observation: UdpDatagramPathObservation,
    ) -> bool {
        self.state
            .mutate_path_model(
                RelayPathKey {
                    underlay: UnderlayProtocol::Udp,
                    index,
                },
                |current| {
                    current.mark_udp_datagram_feedback_for_instance(path_instance_id, observation)
                },
            )
            .unwrap_or(false)
    }

    #[cfg(test)]
    pub(in crate::runtime) fn mark_udp_path_feedback(
        &self,
        index: usize,
        observation: UdpDatagramPathObservation,
    ) {
        let _ = self.state.mutate_path_model(
            RelayPathKey {
                underlay: UnderlayProtocol::Udp,
                index,
            },
            |current| current.mark_udp_datagram_feedback(observation),
        );
    }

    #[cfg(test)]
    pub(in crate::runtime) fn mark_udp_path_failure(&self, index: usize) {
        let now = Instant::now();
        let mut health = self.state.health.lock().expect("client path health lock");
        let has_schedulable_alternative = health.has_schedulable_alternative(
            RelayPathKey {
                underlay: UnderlayProtocol::Udp,
                index,
            },
            now,
        );
        if let Some(current) = health.udp.get_mut(index) {
            current.mutate_eligibility(|current| {
                current.mark_failure(now, has_schedulable_alternative);
            });
        }
    }
}

#[cfg(test)]
#[path = "tests_state.rs"]
mod tests;
