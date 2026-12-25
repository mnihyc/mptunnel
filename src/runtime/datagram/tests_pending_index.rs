//! Differential policy oracle for the eager pending deadline indexes.

use super::*;
use crate::config::{ClientSecurityConfig, SharedSecret};
use crate::performance::ResourceLimits;
use crate::protocol::OffsetRange;

pub(super) fn assert_pending_indexes(association: &DatagramClientAssociation) {
    let expirations = association
        .pending
        .iter()
        .map(|(key, pending)| (pending.expires_at, *key))
        .collect::<BTreeSet<_>>();
    let retries = association
        .pending
        .iter()
        .map(|(key, pending)| (pending.retry_at, *key))
        .collect::<BTreeSet<_>>();
    assert_eq!(association.pending_expirations, expirations);
    assert_eq!(association.pending_retries, retries);
    assert_eq!(
        association.pending_bytes,
        association
            .pending
            .values()
            .map(|pending| pending.payload.len())
            .sum::<usize>(),
    );
}

fn copy_pending(pending: &PendingProductDatagram) -> PendingProductDatagram {
    // The policy oracle has no clock listeners to transfer.
    assert!(matches!(pending.observation, RetryObservation::None));
    PendingProductDatagram {
        target: pending.target.clone(),
        payload: pending.payload.clone(),
        traffic_class: pending.traffic_class,
        expires_at: pending.expires_at,
        retry_at: pending.retry_at,
        observation: RetryObservation::default(),
        attempted_paths: pending.attempted_paths.clone(),
        emissions: pending.emissions,
        custody: pending.custody.clone(),
    }
}

fn assert_scan_equivalence(
    association: &DatagramClientAssociation,
    reference: &BTreeMap<(u64, u64), PendingProductDatagram>,
    now: tokio::time::Instant,
) {
    assert_pending_indexes(association);
    assert_eq!(
        association.pending.keys().collect::<Vec<_>>(),
        reference.keys().collect::<Vec<_>>()
    );
    for (key, expected) in reference {
        let actual = &association.pending[key];
        assert_eq!(actual.target, expected.target);
        assert_eq!(actual.payload, expected.payload);
        assert_eq!(actual.traffic_class, expected.traffic_class);
        assert_eq!(actual.expires_at, expected.expires_at);
        assert_eq!(actual.retry_at, expected.retry_at);
        assert_eq!(actual.attempted_paths, expected.attempted_paths);
        assert_eq!(actual.emissions, expected.emissions);
    }
    assert_eq!(
        association.next_retry_deadline(),
        reference
            .values()
            .map(|pending| pending.retry_at.min(pending.expires_at))
            .min(),
    );
    assert_eq!(
        association.next_due_pending_key(now),
        reference
            .iter()
            .filter(|(_, pending)| pending.retry_at <= now)
            .min_by_key(|(_, pending)| pending.retry_at)
            .map(|(key, _)| *key),
    );
}

async fn association_with_small_pending_limits() -> DatagramClientAssociation {
    let security = ClientSecurityConfig::for_test(
        SharedSecret::new(b"0123456789abcdef0123456789abcdef".to_vec()).unwrap(),
    );
    let path = "tcp://127.0.0.1:16240?max-tcp-carriers=1".parse().unwrap();
    let mut context =
        ClientPathContext::new(vec![path], security, ResourceLimits::default()).unwrap();
    // Direct container exercise: three entries and 256 payload bytes make
    // count/byte eviction and empty-payload cases observable with few values.
    context.mux_limits.max_streams = 3;
    context.mux_limits.max_datagram_queue_bytes = 256;
    DatagramClientAssociation::new(context).await.unwrap()
}

#[tokio::test(start_paused = true)]
async fn pending_indexes_match_scan_policy_through_replacement_eviction_ack_and_expiry() {
    enum Op {
        Retain((u64, u64), usize, u64, u64, usize),
        Retry((u64, u64), u64),
        Remove((u64, u64)),
        Expire(u64),
        Ack(u64, Vec<OffsetRange>),
        FailedPath,
        Retire,
    }
    use Op::*;
    let mut association = association_with_small_pending_limits().await;
    let mut reference = BTreeMap::<(u64, u64), PendingProductDatagram>::new();
    let origin = tokio::time::Instant::now();
    let path = RelayPathKey {
        underlay: UnderlayProtocol::Tcp,
        index: 0,
    };
    let operations = [
        Retain((2, 3), 32, 10, 30, 1),
        Retain((1, 8), 64, 10, 30, 1), // equal-time tie is ordered by identity
        Retain((1, 2), 0, 5, 40, 1),
        Retain((3, 0), 16, 50, 10, 1), // newest insertion evicts itself
        Retain((1, 8), 192, 7, 30, 1), // replacement changes time and byte debt
        Retain((4, 0), 240, 8, 50, 1), // evicts several earlier-expiring entries
        Retain((4, 0), 257, 0, 0, 1),  // oversized replacement leaves old state
        Retry((4, 0), 60),             // expiry can precede retry
        Retry((99, 99), 0),
        FailedPath,
        Ack(
            4,
            vec![OffsetRange {
                start: 0,
                end: u64::MAX,
            }],
        ),
        Retain((2, 9), 64, 5, 30, MAX_DATAGRAM_EMISSIONS),
        Retain((2, 7), 64, 5, 30, 1),
        FailedPath, // exhausted entries keep their previous deadline
        Ack(
            2,
            vec![
                OffsetRange { start: 8, end: 10 },
                OffsetRange { start: 7, end: 9 },
                OffsetRange { start: 7, end: 9 },
            ],
        ),
        Ack(
            99,
            vec![OffsetRange {
                start: 0,
                end: u64::MAX,
            }],
        ),
        Ack(1, Vec::new()),
        Retain((1, u64::MAX - 1), 1, 2, 20, 1),
        Retain((1, 0), 1, 2, 21, 1),
        Remove((7, 7)),
        Expire(20), // exact expiry boundary
        Expire(40),
        Retain((8, 1), 1, 60, 90, 1),
        Retire,
        Retain((9, 1), 0, 60, 90, 1),
        Remove((9, 1)),
    ];
    for operation in operations {
        match operation {
            Retain(key, bytes, retry_ms, expiry_ms, emissions) => {
                let pending = PendingProductDatagram {
                    target: TargetAddr::Ip("203.0.113.90:53".parse().unwrap()),
                    payload: Bytes::from(vec![key.1 as u8; bytes]),
                    traffic_class: TrafficClass::RealtimeDatagram,
                    expires_at: origin + Duration::from_millis(expiry_ms),
                    retry_at: origin + Duration::from_millis(retry_ms),
                    observation: RetryObservation::default(),
                    attempted_paths: vec![path],
                    emissions,
                    custody: None,
                };
                if bytes <= association.context.mux_limits.max_datagram_queue_bytes {
                    reference.insert(key, copy_pending(&pending));
                    while reference.len() > association.pending_entry_limit()
                        || reference
                            .values()
                            .map(|entry| entry.payload.len())
                            .sum::<usize>()
                            > association.context.mux_limits.max_datagram_queue_bytes
                    {
                        let oldest = *reference
                            .iter()
                            .min_by_key(|(_, entry)| entry.expires_at)
                            .unwrap()
                            .0;
                        reference.remove(&oldest);
                    }
                }
                association.retain_pending(DatagramFlowId(key.0), DatagramId(key.1), pending);
            }
            Retry(key, millis) => {
                let retry_at = origin + Duration::from_millis(millis);
                if let Some(pending) = reference.get_mut(&key) {
                    pending.retry_at = retry_at;
                }
                association.set_pending_retry_at(key, retry_at);
            }
            Remove(key) => {
                reference.remove(&key);
                association.remove_pending(key);
            }
            Expire(millis) => {
                let now = origin + Duration::from_millis(millis);
                reference.retain(|_, pending| pending.expires_at > now);
                association.prune_pending(now);
            }
            Ack(flow_id, ranges) => {
                reference.retain(|(flow, id), _| {
                    *flow != flow_id
                        || !ranges
                            .iter()
                            .any(|range| range.start <= *id && *id < range.end)
                });
                association.acknowledge_pending(DatagramFlowId(flow_id), &ranges);
            }
            FailedPath => {
                let now = tokio::time::Instant::now();
                for pending in reference.values_mut() {
                    if pending.emissions < MAX_DATAGRAM_EMISSIONS
                        && pending.attempted_paths.contains(&path)
                    {
                        pending.retry_at = now;
                    }
                }
                association.schedule_reinjection_after_path_failure(path);
            }
            Retire => {
                reference.clear();
                association.complete_product_lifetime();
            }
        }
        for millis in [0, 5, 10, 20, 30, 40, 60, 90] {
            assert_scan_equivalence(
                &association,
                &reference,
                origin + Duration::from_millis(millis),
            );
        }
    }
}

#[tokio::test(start_paused = true)]
async fn pending_retry_rescheduling_retains_one_index_key_and_expiry_parks_exhausted_work() {
    let mut association = association_with_small_pending_limits().await;
    let origin = tokio::time::Instant::now();
    let expires_at = origin + Duration::from_secs(1);
    let key = (1, 1);
    association.retain_pending(
        DatagramFlowId(key.0),
        DatagramId(key.1),
        PendingProductDatagram {
            target: TargetAddr::Ip("203.0.113.91:53".parse().unwrap()),
            payload: Bytes::new(),
            traffic_class: TrafficClass::RealtimeDatagram,
            expires_at,
            retry_at: origin,
            observation: RetryObservation::default(),
            attempted_paths: Vec::new(),
            emissions: MAX_DATAGRAM_EMISSIONS,
            custody: None,
        },
    );
    for millis in 0..512 {
        association.set_pending_retry_at(key, origin + Duration::from_millis(millis));
        assert_pending_indexes(&association);
        assert_eq!(association.pending_retries.len(), 1);
    }
    association.set_pending_retry_at(key, origin);
    association.retry_due_datagram().await.unwrap();
    assert_pending_indexes(&association);
    assert_eq!(association.next_retry_deadline(), Some(expires_at));
    assert_eq!(association.pending[&key].emissions, MAX_DATAGRAM_EMISSIONS);
    tokio::time::advance(Duration::from_secs(1)).await;
    association.retry_due_datagram().await.unwrap();
    assert_pending_indexes(&association);
    assert_eq!(association.next_retry_deadline(), None);
    assert!(association.pending.is_empty());
}
