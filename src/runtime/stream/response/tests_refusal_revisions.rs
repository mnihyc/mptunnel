use super::*;
use crate::protocol::{PathId, SessionId, StreamId};
use crate::runtime::path::commands::reliable_path_command_channels;
use bytes::Bytes;

#[test]
fn refusal_flight_receipt_covers_structural_clock_and_compaction_changes_only() {
    let key = CarrierPathKey {
        underlay: UnderlayProtocol::Tcp,
        path_id: PathId(0),
    };
    let other = CarrierPathKey {
        underlay: UnderlayProtocol::Tcp,
        path_id: PathId(1),
    };
    let mut ledger = ResponseProductFlightLedger::default();
    let at = Instant::now();
    let first = ledger.recovery_revision.receipt();
    ledger.publish(
        0,
        CarrierPathFlight::fixed_output(key, 8, 8, at, CarrierWorkKind::OriginalData, None),
    );
    let published = ledger.recovery_revision.receipt();
    assert_ne!(first, published);
    let timing = ReliableDataAckGapTiming {
        assignment_at: at,
        loss_at: Some(at + Duration::from_secs(1)),
        fallback_at: at + Duration::from_secs(10),
    };
    ledger.tighten_original_recovery_timing(key, 0, at, OffsetRange { start: 0, end: 8 }, timing);
    let initialized = ledger.recovery_revision.receipt();
    assert_ne!(initialized, published);
    ledger.tighten_original_recovery_timing(key, 0, at, OffsetRange { start: 0, end: 8 }, timing);
    ledger.tighten_owner_fallback_deadline(0, key, 0, at, at + Duration::from_secs(20));
    ledger.invalidate_evidence(key, 0);
    assert_eq!(
        ledger.recovery_revision.receipt(),
        initialized,
        "same clocks/evidence eligibility are outside invalidation"
    );
    ledger.tighten_owner_fallback_deadline(0, key, 0, at, at + Duration::from_secs(5));
    assert_ne!(ledger.recovery_revision.receipt(), initialized);
    for end in [8, 12] {
        ledger.publish(
            0,
            CarrierPathFlight::fixed_output(
                other,
                end,
                end as usize,
                at,
                CarrierWorkKind::ReinjectedData,
                Some(Duration::from_secs(1)),
            ),
        );
    }
    let before_compact = ledger.recovery_revision.receipt();
    assert_eq!(ledger.retire_and_compact_copies(other, 0, &[]), 1);
    let compacted = ledger.recovery_revision.receipt();
    assert_ne!(compacted, before_compact);
    assert_eq!(ledger.retire_and_compact_copies(other, 0, &[]), 0);
    assert_eq!(ledger.recovery_revision.receipt(), compacted);
    assert!(
        !ledger
            .release(&[OffsetRange { start: 2, end: 4 }])
            .is_empty()
    );
    let released = ledger.recovery_revision.receipt();
    assert_ne!(released, compacted);
    assert!(
        ledger
            .release(&[OffsetRange { start: 2, end: 4 }])
            .is_empty()
    );
    assert_eq!(ledger.recovery_revision.receipt(), released);
}

#[test]
fn refusal_membership_receipt_changes_even_without_flight_removal() {
    let (commands, _receiver) = reliable_path_command_channels(8);
    let binding = ResponseStreamBinding::new(
        SessionId(992),
        UnderlayProtocol::Tcp,
        PathId(0),
        commands,
        TrafficClass::Throughput,
    );
    let initial = binding.response_recovery_revision();
    let (commands, _other_receiver) = reliable_path_command_channels(8);
    binding.attach(
        UnderlayProtocol::Tcp,
        PathId(1),
        commands,
        TrafficClass::Throughput,
    );
    assert_ne!(binding.response_recovery_revision(), initial);
    let id = binding.prepared_outputs()[1].identity;
    let frame = Frame::StreamData {
        stream_id: StreamId(992),
        offset: 0,
        payload: Bytes::from_static(b"retained"),
    };
    binding.record_original_flight(id.key, &frame);
    let before = binding.recovery_flight_state_for_test();
    let attached = binding.response_recovery_revision();
    binding
        .begin_path_detach(id.key, id.path_instance_id)
        .unwrap();
    let withdrawn = binding.response_recovery_revision();
    assert_ne!(withdrawn, attached);
    assert_eq!(
        binding.recovery_flight_state_for_test(),
        before,
        "withdrawal is not flight release"
    );
    binding
        .begin_path_detach(id.key, id.path_instance_id)
        .unwrap();
    assert_eq!(binding.response_recovery_revision(), withdrawn);
    binding.complete_path_detach(id.key, id.path_instance_id, id.incarnation);
    let retired = binding.response_recovery_revision();
    assert_ne!(retired, withdrawn);
    binding.complete_path_detach(id.key, id.path_instance_id, id.incarnation);
    assert_eq!(binding.response_recovery_revision(), retired);
}
