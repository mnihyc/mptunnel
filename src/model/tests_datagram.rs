use super::*;

fn identity(payload: &'static [u8]) -> DatagramPayloadIdentity {
    DatagramPayloadIdentity::new(payload)
}

#[test]
fn sparse_jump_preserves_unseen_lower_ids_until_actual_history_pressure() {
    let mut window = DatagramReceiveWindow::new(3);
    let payload = identity(b"payload");
    for id in [0, u64::MAX - 1, 1] {
        assert_eq!(window.admit(id, payload), Ok(DatagramAdmission::Fresh));
    }
    assert_eq!(window.retired_through, None);
    assert_eq!(window.admit(0, payload), Ok(DatagramAdmission::Duplicate));
    assert_eq!(window.admit(1, identity(b"changed")), Err(()));

    assert_eq!(window.admit(2, payload), Ok(DatagramAdmission::Fresh));
    assert_eq!(window.retired_through, Some(0));
    assert_eq!(window.admit(0, payload), Ok(DatagramAdmission::Retired));
    assert_eq!(window.admit(1, payload), Ok(DatagramAdmission::Duplicate));
}

#[test]
fn retired_prefix_distinguishes_unknown_ids_from_positive_admission_evidence() {
    let mut window = DatagramReceiveWindow::new(2);
    let payload = identity(b"payload");
    for id in [2, 8, 9] {
        assert_eq!(window.admit(id, payload), Ok(DatagramAdmission::Fresh));
    }
    assert_eq!(window.retired_through, Some(2));
    // IDs 0 and 1 were never admitted. ID 2 was, but its exact identity is gone.
    for id in [0, 1, 2] {
        for bytes in [b"payload".as_slice(), b"changed".as_slice()] {
            assert_eq!(
                window.admit(id, identity(bytes)),
                Ok(DatagramAdmission::Retired)
            );
        }
    }
    assert_eq!(window.admit(8, payload), Ok(DatagramAdmission::Duplicate));
    assert_eq!(window.admit(8, identity(b"changed")), Err(()));
    assert_eq!(window.admit(3, payload), Ok(DatagramAdmission::Fresh));
    // A fresh low ID can itself be the smallest excess entry. It is admitted
    // once, then permanently excluded; this does not reopen older identities.
    assert_eq!(window.retired_through, Some(3));
    assert_eq!(window.admit(3, payload), Ok(DatagramAdmission::Retired));
    assert_eq!(
        window.retained.keys().copied().collect::<Vec<_>>(),
        vec![8, 9]
    );
}

#[test]
fn classify_without_recording_does_not_consume_history_or_retire_an_id() {
    let mut window = DatagramReceiveWindow::new(1);
    let payload = identity(b"");
    assert_eq!(window.admit(1, payload), Ok(DatagramAdmission::Fresh));
    for _ in 0..2 {
        assert_eq!(window.classify(2, payload), Ok(DatagramAdmission::Fresh));
        assert_eq!(window.retired_through, None);
        assert_eq!(window.admit(1, payload), Ok(DatagramAdmission::Duplicate));
    }
    // The server records only after target admission. Classification before a
    // refused target send must not evict previous admission evidence.
    window.record_fresh(2, payload);
    assert_eq!(window.retired_through, Some(1));
    assert_eq!(window.admit(1, payload), Ok(DatagramAdmission::Retired));
}

#[test]
fn zero_capacity_keeps_existing_one_entry_fallback_and_max_ids_do_not_wrap() {
    for configured in [0, 1] {
        let mut window = DatagramReceiveWindow::new(configured);
        let payload = identity(b"");
        // u64::MAX is still rejected by the wire contract. The model also
        // handles directly constructed boundary inputs without wraparound.
        for id in [u64::MAX - 1, u64::MAX] {
            assert_eq!(window.admit(id, payload), Ok(DatagramAdmission::Fresh));
        }
        assert_eq!(window.retired_through, Some(u64::MAX - 1));
        assert_eq!(window.admit(0, payload), Ok(DatagramAdmission::Retired));
        assert_eq!(
            window.admit(u64::MAX - 1, payload),
            Ok(DatagramAdmission::Retired)
        );
        assert_eq!(
            window.admit(u64::MAX, payload),
            Ok(DatagramAdmission::Duplicate)
        );
        assert_eq!(window.admit(u64::MAX, identity(b"changed")), Err(()));
        assert_eq!(window.retained.len(), 1);
    }
}

// Independent oracle: never delete admitted history. Derive the retained set
// and retired prefix by order statistics over that entire history, rather
// than reproducing the implementation's pop-first update.
#[derive(Default)]
struct FullHistory {
    admitted: BTreeMap<u64, DatagramPayloadIdentity>,
}

impl FullHistory {
    fn retired_through(&self, limit: usize) -> Option<u64> {
        self.admitted.keys().rev().nth(limit.max(1)).copied()
    }

    fn classify(
        &self,
        limit: usize,
        id: u64,
        payload: DatagramPayloadIdentity,
    ) -> Result<DatagramAdmission, ()> {
        if self
            .retired_through(limit)
            .is_some_and(|retired| id <= retired)
        {
            return Ok(DatagramAdmission::Retired);
        }
        match self.admitted.get(&id) {
            Some(previous) if *previous == payload => Ok(DatagramAdmission::Duplicate),
            Some(_) => Err(()),
            None => Ok(DatagramAdmission::Fresh),
        }
    }
}

fn check_trace(limit: usize, operations: &[(u64, DatagramPayloadIdentity)]) {
    let mut actual = DatagramReceiveWindow::new(limit);
    let mut oracle = FullHistory::default();
    let mut previous_floor = None;
    for (index, &(id, payload)) in operations.iter().enumerate() {
        let expected = oracle.classify(limit, id, payload);
        let before = (actual.retired_through, actual.retained.clone());
        assert_eq!(
            actual.classify(id, payload),
            expected,
            "limit={limit} step={index}"
        );
        assert_eq!((actual.retired_through, actual.retained.clone()), before);
        assert_eq!(
            actual.admit(id, payload),
            expected,
            "limit={limit} step={index}"
        );
        if expected == Ok(DatagramAdmission::Fresh) {
            assert!(
                oracle.admitted.insert(id, payload).is_none(),
                "no identity is admitted twice"
            );
        }
        let retained = oracle
            .admitted
            .iter()
            .rev()
            .take(limit.max(1))
            .map(|(&id, &payload)| (id, payload))
            .collect::<BTreeMap<_, _>>();
        assert_eq!(actual.retained, retained, "limit={limit} step={index}");
        assert_eq!(actual.retired_through, oracle.retired_through(limit));
        assert!(
            actual.retired_through >= previous_floor,
            "retirement cannot move backward"
        );
        assert!(actual.retained.len() <= limit.max(1));
        assert!(
            actual
                .retained
                .keys()
                .all(|id| actual.retired_through.is_none_or(|floor| *id > floor))
        );
        previous_floor = actual.retired_through;
    }
}

#[test]
fn count_history_matches_full_history_for_finite_operation_traces() {
    let original = identity(b"original");
    let changed = identity(b"changed");
    let alphabet = [
        (0, original),
        (0, changed),
        (1, original),
        (4, original),
        (u64::MAX - 1, original),
        (u64::MAX, original),
    ];
    // Every four-operation sequence over zero, sparse, conflict and upper
    // boundary inputs. This is a finite deterministic correctness oracle,
    // not a workload sample or a timing test.
    for limit in [0, 1, 2, 3, 4, 256, usize::MAX] {
        for a in alphabet {
            for b in alphabet {
                for c in alphabet {
                    for d in alphabet {
                        check_trace(limit, &[a, b, c, d]);
                    }
                }
            }
        }
        let mut longer = Vec::new();
        // Cross the historical default cardinality; revisit old and new IDs
        // with equal/conflicting payloads after repeated retirement.
        for id in 0..=256_u64 {
            longer.push((id * 2, original));
        }
        for id in (0..=256_u64).rev() {
            longer.extend([
                (id * 2, original),
                (id * 2, changed),
                (id * 2 + 1, original),
            ]);
        }
        longer.extend([(u64::MAX, original), (u64::MAX - 1, original), (0, changed)]);
        check_trace(limit, &longer);
    }
}
