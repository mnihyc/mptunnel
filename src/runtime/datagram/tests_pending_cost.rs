//! Ignored release cost fixture: actual indexed methods versus frozen scan methods.
use super::*;
use crate::config::{ClientSecurityConfig, SharedSecret};
use crate::performance::ResourceLimits;
use crate::protocol::OffsetRange;
use std::hint::black_box;

// Exact method bodies copied from frozen U6/U14 association.rs, with names and
// calls to those renamed methods changed only. See BASE_SHA256.json in the draft.
// Both sides use the actual PendingProductDatagram and BTreeMap. The scan side
// leaves candidate-only secondary indexes empty; it does not benchmark a toy map.
impl DatagramClientAssociation {
    fn scan_retain_pending(
        &mut self,
        flow_id: DatagramFlowId,
        datagram_id: DatagramId,
        pending: PendingProductDatagram,
    ) {
        if pending.payload.len() > self.context.mux_limits.max_datagram_queue_bytes {
            return;
        }
        let key = (flow_id.0, datagram_id.0);
        if let Some(previous) = self.pending.insert(key, pending) {
            self.pending_bytes = self.pending_bytes.saturating_sub(previous.payload.len());
        }
        self.pending_bytes = self
            .pending_bytes
            .saturating_add(self.pending[&key].payload.len());
        while self.pending.len() > self.pending_entry_limit()
            || self.pending_bytes > self.context.mux_limits.max_datagram_queue_bytes
        {
            let Some(oldest_key) = self
                .pending
                .iter()
                .min_by_key(|(_, pending)| pending.expires_at)
                .map(|(key, _)| *key)
            else {
                break;
            };
            self.scan_remove_pending(oldest_key);
        }
    }

    fn scan_remove_pending(&mut self, key: (u64, u64)) -> Option<PendingProductDatagram> {
        let pending = self.pending.remove(&key)?;
        self.pending_bytes = self.pending_bytes.saturating_sub(pending.payload.len());
        Some(pending)
    }

    fn scan_prune_pending(&mut self, now: tokio::time::Instant) {
        let expired = self
            .pending
            .iter()
            .filter_map(|(key, pending)| (pending.expires_at <= now).then_some(*key))
            .collect::<Vec<_>>();
        for key in expired {
            self.scan_remove_pending(key);
        }
    }

    fn scan_next_retry_deadline(&self) -> Option<tokio::time::Instant> {
        self.pending
            .values()
            .map(|pending| pending.retry_at.min(pending.expires_at))
            .min()
    }

    fn scan_acknowledge_pending(
        &mut self,
        flow_id: DatagramFlowId,
        received: &[crate::protocol::OffsetRange],
    ) {
        let acknowledged = self
            .pending
            .keys()
            .filter(|(pending_flow_id, datagram_id)| {
                *pending_flow_id == flow_id.0
                    && received
                        .iter()
                        .any(|range| *datagram_id >= range.start && *datagram_id < range.end)
            })
            .copied()
            .collect::<Vec<_>>();
        for key in acknowledged {
            self.scan_remove_pending(key);
        }
    }

    fn scan_schedule_reinjection_after_path_failure(&mut self, key: RelayPathKey) {
        let now = tokio::time::Instant::now();
        for pending in self.pending.values_mut() {
            if pending.emissions < MAX_DATAGRAM_EMISSIONS && pending.attempted_paths.contains(&key)
            {
                pending.retry_at = now;
            }
        }
        self.refresh_detached_flows(now);
    }

    fn scan_complete_product_lifetime(&mut self) {
        self.pending.clear();
        self.pending_bytes = 0;
        for flow in self.product_flows.drain(..) {
            flow.telemetry_flow.complete();
        }
    }

    fn scan_next_due_pending_key(&self, now: tokio::time::Instant) -> Option<(u64, u64)> {
        self.pending
            .iter()
            .filter(|(_, pending)| pending.retry_at <= now)
            .min_by_key(|(_, pending)| pending.retry_at)
            .map(|(key, _)| *key)
    }

    fn scan_set_pending_retry_at(&mut self, key: (u64, u64), retry_at: tokio::time::Instant) {
        if let Some(pending) = self.pending.get_mut(&key) {
            pending.retry_at = retry_at;
        }
    }
}

async fn cost_association(cardinality: usize) -> DatagramClientAssociation {
    let security = ClientSecurityConfig::for_test(
        SharedSecret::new(b"0123456789abcdef0123456789abcdef".to_vec()).unwrap(),
    );
    // The context supplies real resource/identity authorities but opens no
    // carrier: this fixture invokes retained-policy methods, never a send.
    let context = ClientPathContext::new(
        vec!["tcp://127.0.0.1:16243?max-tcp-carriers=1".parse().unwrap()],
        security,
        ResourceLimits {
            max_streams: cardinality,
            max_datagram_queue_bytes: ResourceLimits::default()
                .max_datagram_queue_bytes
                .max(cardinality * 64),
            ..ResourceLimits::default()
        },
    )
    .unwrap();
    let association = DatagramClientAssociation::new(context).await.unwrap();
    assert_eq!(association.pending_entry_limit(), cardinality);
    association
}

fn cost_pending(origin: tokio::time::Instant, id: usize) -> PendingProductDatagram {
    PendingProductDatagram {
        target: TargetAddr::Ip("203.0.113.90:53".parse().unwrap()),
        payload: Bytes::copy_from_slice(&[7; 64]),
        traffic_class: TrafficClass::RealtimeDatagram,
        expires_at: origin + Duration::from_secs(1 + (id % 4) as u64),
        retry_at: origin + Duration::from_millis(1 + (id % 8) as u64),
        observation: RetryObservation::default(),
        attempted_paths: vec![RelayPathKey {
            underlay: UnderlayProtocol::Tcp,
            index: 0,
        }],
        emissions: 1,
        custody: None,
    }
}

fn retain_cost_entry(
    association: &mut DatagramClientAssociation,
    indexed: bool,
    origin: tokio::time::Instant,
    id: usize,
) {
    let flow = DatagramFlowId((id % 8) as u64);
    let id_value = DatagramId(id as u64);
    let pending = cost_pending(origin, id);
    let association = black_box(association);
    if indexed {
        association.retain_pending(flow, id_value, pending);
    } else {
        association.scan_retain_pending(flow, id_value, pending);
    }
}

fn run_pending_phase(
    mut association: DatagramClientAssociation,
    indexed: bool,
    phase: &str,
    cardinality: usize,
    operations: usize,
    origin: tokio::time::Instant,
) -> (u128, Option<DatagramClientAssociation>) {
    if phase != "fill" {
        for id in 0..cardinality {
            retain_cost_entry(&mut association, indexed, origin, id);
        }
    }
    if phase == "failure_half" {
        // A mixed attempted-route cohort is prepared identically outside the
        // timer, so full-failure rebuild wins cannot conceal partial costs.
        for ((_, id), pending) in &mut association.pending {
            pending.attempted_paths[0].index = (*id % 2) as usize;
        }
    }
    // Complete identity list is prepared outside the explicit-remove timer.
    let keys = association.pending.keys().copied().collect::<Vec<_>>();
    let started = std::time::Instant::now();
    match phase {
        "fill" => {
            for id in 0..cardinality {
                retain_cost_entry(&mut association, indexed, origin, id);
            }
        }
        "replace" => {
            for id in 0..operations {
                retain_cost_entry(&mut association, indexed, origin, id % cardinality);
            }
        }
        "insert_evict" => {
            for id in cardinality..cardinality + operations {
                retain_cost_entry(&mut association, indexed, origin, id);
            }
        }
        "deadline_query" => {
            for _ in 0..operations {
                let _ = black_box(if indexed {
                    black_box(&association).next_retry_deadline()
                } else {
                    black_box(&association).scan_next_retry_deadline()
                });
            }
        }
        "due_query" => {
            for _ in 0..operations {
                let now = origin + Duration::from_millis(9);
                let _ = black_box(if indexed {
                    black_box(&association).next_due_pending_key(now)
                } else {
                    black_box(&association).scan_next_due_pending_key(now)
                });
            }
        }
        "prune_none" => {
            for _ in 0..operations {
                if indexed {
                    black_box(&mut association).prune_pending(origin);
                } else {
                    black_box(&mut association).scan_prune_pending(origin);
                }
            }
        }
        "retry_change" | "retry_unchanged" => {
            for index in 0..operations {
                let id = index % cardinality;
                let key = ((id % 8) as u64, id as u64);
                let retry_at = if phase == "retry_unchanged" {
                    association.pending[&key].retry_at
                } else {
                    origin + Duration::from_millis(100 + index as u64)
                };
                if indexed {
                    black_box(&mut association).set_pending_retry_at(key, retry_at);
                } else {
                    black_box(&mut association).scan_set_pending_retry_at(key, retry_at);
                }
            }
        }
        "ack_sparse" => {
            for index in 0..operations {
                let id = (index % cardinality) as u64;
                let flow = DatagramFlowId(id % 8);
                let range = [OffsetRange {
                    start: id,
                    end: id + 1,
                }];
                if indexed {
                    black_box(&mut association).acknowledge_pending(flow, &range);
                } else {
                    black_box(&mut association).scan_acknowledge_pending(flow, &range);
                }
            }
        }
        "ack_all" => {
            for flow in 0..8 {
                let range = [OffsetRange {
                    start: 0,
                    end: u64::MAX,
                }];
                if indexed {
                    black_box(&mut association).acknowledge_pending(DatagramFlowId(flow), &range);
                } else {
                    black_box(&mut association)
                        .scan_acknowledge_pending(DatagramFlowId(flow), &range);
                }
            }
        }
        "expiry_half" | "expiry_all" => {
            let now = origin + Duration::from_secs(if phase == "expiry_half" { 2 } else { 4 });
            if indexed {
                black_box(&mut association).prune_pending(now);
            } else {
                black_box(&mut association).scan_prune_pending(now);
            }
        }
        "failure_all" | "failure_half" | "failure_none" => {
            let path = RelayPathKey {
                underlay: UnderlayProtocol::Tcp,
                index: if phase == "failure_none" { 1 } else { 0 },
            };
            if indexed {
                black_box(&mut association).schedule_reinjection_after_path_failure(path);
            } else {
                black_box(&mut association).scan_schedule_reinjection_after_path_failure(path);
            }
        }
        "remove_all" => {
            for key in keys {
                drop(black_box(if indexed {
                    black_box(&mut association).remove_pending(key)
                } else {
                    black_box(&mut association).scan_remove_pending(key)
                }));
            }
        }
        "lifetime_cleanup" => {
            if indexed {
                black_box(&mut association).complete_product_lifetime();
            } else {
                black_box(&mut association).scan_complete_product_lifetime();
            }
        }
        "retain_query_ack_cycle" => {
            for offset in 0..operations {
                let id = cardinality + offset;
                retain_cost_entry(&mut association, indexed, origin, id);
                if indexed {
                    black_box(&mut association).prune_pending(origin);
                    let _ = black_box(black_box(&association).next_retry_deadline());
                    let _ = black_box(
                        black_box(&association)
                            .next_due_pending_key(origin + Duration::from_millis(9)),
                    );
                    black_box(&mut association).acknowledge_pending(
                        DatagramFlowId((id % 8) as u64),
                        &[OffsetRange {
                            start: id as u64,
                            end: id as u64 + 1,
                        }],
                    );
                } else {
                    black_box(&mut association).scan_prune_pending(origin);
                    let _ = black_box(black_box(&association).scan_next_retry_deadline());
                    let _ = black_box(
                        black_box(&association)
                            .scan_next_due_pending_key(origin + Duration::from_millis(9)),
                    );
                    black_box(&mut association).scan_acknowledge_pending(
                        DatagramFlowId((id % 8) as u64),
                        &[OffsetRange {
                            start: id as u64,
                            end: id as u64 + 1,
                        }],
                    );
                }
            }
        }
        "drop_cleanup" => {
            drop(black_box(association));
            return (started.elapsed().as_nanos(), None);
        }
        _ => unreachable!(),
    }
    (started.elapsed().as_nanos(), Some(association))
}

fn assert_cost_state(old: &DatagramClientAssociation, new: &DatagramClientAssociation) {
    assert_eq!(old.pending_bytes, new.pending_bytes);
    assert_eq!(old.pending.len(), new.pending.len());
    assert_eq!(new.pending_expirations.len(), new.pending.len());
    assert_eq!(new.pending_retries.len(), new.pending.len());
    assert!(old.pending_expirations.is_empty() && old.pending_retries.is_empty());
    for (key, entry) in &old.pending {
        let actual = &new.pending[key];
        assert_eq!(entry.target, actual.target);
        assert_eq!(entry.payload, actual.payload);
        assert_eq!(entry.traffic_class, actual.traffic_class);
        assert_eq!(entry.expires_at, actual.expires_at);
        assert_eq!(entry.retry_at, actual.retry_at);
        assert_eq!(entry.attempted_paths, actual.attempted_paths);
        assert_eq!(entry.emissions, actual.emissions);
        assert!(new.pending_expirations.contains(&(actual.expires_at, *key)));
        assert!(new.pending_retries.contains(&(actual.retry_at, *key)));
    }
}

#[tokio::test(start_paused = true)]
#[ignore = "manual counterbalanced release U9 pending costs; run serialized with --nocapture"]
#[allow(
    clippy::assertions_on_constants,
    reason = "reject an explicit debug invocation without preventing ordinary debug tests from compiling"
)]
async fn datagram_pending_indexes_release_cost_fixture() {
    // Fail only if this ignored cost fixture is explicitly run in a debug build.
    assert!(
        !cfg!(debug_assertions),
        "cost fixture requires a release build"
    );
    let resources = ResourceLimits::default();
    let default_limit = resources
        .max_streams
        .min(resources.max_datagram_queue_bytes / 64)
        .max(1);
    // Tiny history, actual default ceiling (currently 65,536), and twice the
    // default with a matching configured stream count. Payload and both index
    // costs are included; this does not propose changing production limits.
    let cardinalities = [8, default_limit, default_limit.checked_mul(2).unwrap()];
    let phases = [
        "fill",
        "replace",
        "insert_evict",
        "deadline_query",
        "due_query",
        "prune_none",
        "retry_change",
        "retry_unchanged",
        "ack_sparse",
        "ack_all",
        "expiry_half",
        "expiry_all",
        "failure_all",
        "failure_half",
        "failure_none",
        "remove_all",
        "lifetime_cleanup",
        "drop_cleanup",
        "retain_query_ack_cycle",
    ];
    let operations = 64;
    for cardinality in cardinalities {
        for (phase_index, phase) in phases.iter().enumerate() {
            for round in 0..4 {
                let origin = tokio::time::Instant::now();
                let order = if (round + phase_index) % 2 == 0 {
                    [false, true]
                } else {
                    [true, false]
                };
                let mut old = None;
                let mut new = None;
                for indexed in order {
                    let association = cost_association(cardinality).await;
                    let (elapsed_ns, state) = run_pending_phase(
                        association,
                        indexed,
                        phase,
                        cardinality,
                        operations,
                        origin,
                    );
                    let retained = state.as_ref().map_or(0, |state| state.pending.len());
                    let calls = match *phase {
                        "fill" | "remove_all" => cardinality,
                        "ack_all" => 8,
                        "expiry_half" | "expiry_all" | "failure_all" | "failure_half"
                        | "failure_none" | "lifetime_cleanup" | "drop_cleanup" => 1,
                        "retain_query_ack_cycle" => operations * 5,
                        _ => operations,
                    };
                    println!(
                        "U9_PENDING_COST {{\"phase\":\"{phase}\",\"cardinality\":{cardinality},\"calls\":{calls},\"batch_operations\":{operations},\"round\":{round},\"indexed\":{indexed},\"elapsed_ns\":{elapsed_ns},\"retained\":{retained}}}"
                    );
                    if indexed {
                        new = state;
                    } else {
                        old = state;
                    }
                }
                match (old, new) {
                    (Some(old), Some(new)) => assert_cost_state(&old, &new),
                    (None, None) => assert_eq!(*phase, "drop_cleanup"),
                    _ => panic!("mismatched cleanup outcomes"),
                }
            }
        }
    }
}
