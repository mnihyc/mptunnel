//! Actual prepared-entry tests; no actor turn, TLS receipt, or external memo.

use super::*;
use crate::model::path::CarrierPathKey;
use crate::mux::MuxLimits;
use crate::mux::stream::validate_stream_ack;
use crate::protocol::{OffsetRange, PathId, ResetReason, SessionId, StreamId};
use crate::runtime::path::commands::{
    ReliablePathCommandReceivers, reliable_path_command_channels,
};
use crate::runtime::path::native_commitment::tests::{
    ControlledObserver, fixture as native_fixture,
};
use crate::runtime::relay::io::update_reinjection_authoritative_ack_snapshot;
use crate::runtime::stream::response::test_support::native_response_binding_fixture;
use crate::runtime::stream::response::{ResponseStreamAttachOutcome, ResponseStreamBinding};
use futures::FutureExt;
use std::time::Duration;

struct Fixture {
    owner: SharedResponseProduct,
    receivers: Vec<Option<ReliablePathCommandReceivers>>,
    selected: usize,
    original: CarrierPathKey,
    copy: CarrierPathKey,
    native: Option<Arc<ControlledObserver>>,
}

fn fixture(
    paths: usize,
    covered: bool,
    frames: usize,
    lane: TrafficClass,
    native: bool,
) -> Fixture {
    let mut receivers = Vec::new();
    let mut observer = None;
    let binding = if native {
        let mut fixture = native_response_binding_fixture(8, Some(100_000_000));
        let (commitment, control) = native_fixture();
        fixture
            .receivers
            .bind_native_commitment(commitment)
            .unwrap();
        observer = Some(control);
        receivers.push(Some(fixture.receivers));
        fixture.binding
    } else {
        let (commands, receiver) = reliable_path_command_channels(8);
        receivers.push(Some(receiver));
        ResponseStreamBinding::new(
            SessionId(991),
            UnderlayProtocol::Tcp,
            PathId(0),
            commands,
            lane,
        )
    };
    for index in 1..paths {
        let (commands, receiver) = reliable_path_command_channels(8);
        assert_eq!(
            binding.attach(UnderlayProtocol::Tcp, PathId(index as u16), commands, lane),
            ResponseStreamAttachOutcome::Attached
        );
        receivers.push(Some(receiver));
    }
    let outputs = binding.prepared_outputs();
    for output in outputs.iter() {
        if output.identity.key.underlay == UnderlayProtocol::Tcp {
            binding.set_output_product_model_for_test(output.identity.key, 40_000_000.0, 100.0);
            binding.set_output_peer_timing_for_test(output.identity.key, 100.0, 12.5);
        }
    }
    let original = outputs[usize::from(native && paths > 1)].identity.key;
    let copy = outputs[paths - 1].identity.key;
    if covered && copy.underlay == UnderlayProtocol::Tcp {
        // A deliberately long suppression clock isolates interleaving from
        // wall-clock expiry. Deadline service has a separate short-clock test.
        binding.set_output_peer_timing_for_test(copy, 5_000.0, 625.0);
    }
    let mut stream = ReliableSendStream::new_with_initial_max_offset(
        StreamId(991),
        MuxLimits::default(),
        1 << 30,
    );
    for _ in 0..frames {
        let frame = stream.send_data(Bytes::from(vec![7; 4096])).unwrap();
        binding.record_original_flight(original, &frame);
        if covered {
            binding.record_reinjected_flight(copy, &frame);
        }
    }
    let owner = SharedResponseProduct::new(
        ResponseProductState {
            sender: ServerResponseSenderService::new(binding.session_id(), StreamId(991)),
            send_stream: stream,
            last_send_ack: Default::default(),
            prepared: PreparedResponseSource::new(lane, 4096),
        },
        binding,
    );
    publish_prepared_response_work(&mut owner.lock(), &owner, lane, 4096, true);
    Fixture {
        owner,
        receivers,
        selected: if native { 0 } else { paths - 1 },
        original,
        copy,
        native: observer,
    }
}

fn registration(owner: &SharedResponseProduct, index: usize) -> Arc<PreparedOriginalRegistration> {
    let id = owner.binding().prepared_outputs()[index].identity;
    owner
        .lock()
        .prepared
        .registrations
        .iter()
        .find(|reg| reg.response_instance() == Some(id))
        .unwrap()
        .clone()
}

fn claim(
    owner: &SharedResponseProduct,
    reg: &PreparedOriginalRegistration,
    receiver: &mut ReliablePathCommandReceivers,
) -> PreparedOriginalClaim {
    let id = reg.response_instance().unwrap();
    let ready = receiver.writer_ready_boundary(id.path_instance_id).unwrap();
    claim_prepared_response_data(owner, id, ready, reg)
}

fn pending(result: PreparedOriginalClaim) {
    let PreparedOriginalClaim::Blocked(mut wait) = result else {
        panic!("expected negative observation");
    };
    assert!(wait.as_mut().now_or_never().is_none());
}

#[tokio::test]
async fn refusal_coverage_preserves_effects_with_two_existing_claims() {
    for lane in [
        TrafficClass::Control,
        TrafficClass::Latency,
        TrafficClass::Throughput,
        TrafficClass::RealtimeDatagram,
    ] {
        for native in [false, true] {
            let mut f = fixture(4, true, 16, lane, native);
            let reg = registration(&f.owner, f.selected);
            let mut receiver = f.receivers[f.selected].take().unwrap();
            let before = f.owner.binding().recovery_flight_state_for_test();
            for expected_hits in 0..3 {
                let claims = f.owner.writer_claims_for_test();
                pending(claim(&f.owner, &reg, &mut receiver));
                let expected_claims = if !native && expected_hits == 0 { 1 } else { 2 };
                assert_eq!(
                    f.owner.writer_claims_for_test() - claims,
                    expected_claims,
                    "lookup/publication must not create another Product acquisition"
                );
                let state = f.owner.lock();
                assert_eq!(state.prepared.refusal_hits, expected_hits);
                assert_eq!(state.prepared.refusal_constructions, 0);
                assert!(matches!(
                    state.prepared.refusal,
                    Some(ResponseRefusal::Proven(_))
                ));
            }
            assert_eq!(before, f.owner.binding().recovery_flight_state_for_test());
        }
    }
}

#[tokio::test]
async fn refusal_covered_wait_ignores_sibling_ready_and_preserves_product_and_membership_wakes() {
    for membership_change in [false, true] {
        let mut f = fixture(3, true, 1, TrafficClass::Throughput, false);
        let reg = registration(&f.owner, f.selected);
        let mut receiver = f.receivers[f.selected].take().unwrap();
        pending(claim(&f.owner, &reg, &mut receiver));
        let PreparedOriginalClaim::Blocked(mut wait) = claim(&f.owner, &reg, &mut receiver) else {
            panic!("expected a reusable covered refusal");
        };
        assert_eq!(f.owner.lock().prepared.refusal_hits, 1);
        let sibling = registration(&f.owner, 0).response_instance().unwrap();
        let other = f.receivers[0]
            .as_mut()
            .unwrap()
            .writer_ready_boundary(sibling.path_instance_id)
            .unwrap();
        assert!(other.try_consume());
        assert!(wait.as_mut().now_or_never().is_none());

        if membership_change {
            let (commands, _receiver) = reliable_path_command_channels(8);
            f.owner.binding().attach(
                UnderlayProtocol::Tcp,
                PathId(99),
                commands,
                TrafficClass::Throughput,
            );
        } else {
            let mut product = f.owner.lock();
            product.sender.enqueue_data_for_lane(
                Bytes::from_static(b"next response"),
                TrafficClass::Throughput,
            );
            publish_prepared_response_work(
                &mut product,
                &f.owner,
                TrafficClass::Throughput,
                4096,
                true,
            );
        }
        assert!(wait.as_mut().now_or_never().is_some());
    }
}

#[tokio::test]
async fn temporal_wait_responds_to_the_assignment_clock_and_ignores_sibling_ready() {
    use crate::runtime::path::peer_round_trip::PeerRoundTripSource;

    let mut f = fixture(4, false, 1, TrafficClass::Throughput, true);
    let owner = f
        .owner
        .binding()
        .set_output_peer_timing_for_test(f.original, 100.0, 12.5);
    let peer = f
        .owner
        .binding()
        .set_output_peer_timing_for_test(f.copy, 100.0, 12.5);
    let reg = registration(&f.owner, f.selected);
    let mut receiver = f.receivers[f.selected].take().unwrap();
    pending(claim(&f.owner, &reg, &mut receiver));
    let PreparedOriginalClaim::Blocked(mut wait) = claim(&f.owner, &reg, &mut receiver) else {
        panic!("one unchanged assignment must wait");
    };
    assert_eq!(f.owner.lock().prepared.refusal_hits, 1);
    let sibling = registration(&f.owner, 2).response_instance().unwrap();
    let turn = f.receivers[2]
        .as_mut()
        .unwrap()
        .writer_ready_boundary(sibling.path_instance_id)
        .unwrap();
    assert!(turn.try_consume());
    peer.record(
        Duration::from_millis(20),
        Instant::now(),
        PeerRoundTripSource::Heartbeat,
    );
    assert!(
        wait.as_mut().now_or_never().is_none(),
        "another writer cannot shorten the owner's fallback"
    );
    owner.record(
        Duration::from_millis(20),
        Instant::now(),
        PeerRoundTripSource::Heartbeat,
    );
    assert!(
        wait.as_mut().now_or_never().is_some(),
        "an exact peer observation may tighten the assignment"
    );
    assert!(
        receiver
            .writer_ready_boundary(reg.response_instance().unwrap().path_instance_id)
            .unwrap()
            .receipt()
            .is_current()
    );
    let before = f.owner.lock().prepared.refusal_hits;
    pending(claim(&f.owner, &reg, &mut receiver));
    assert_eq!(
        f.owner.lock().prepared.refusal_hits,
        before,
        "the older clock proof must not be used again"
    );
}

#[tokio::test]
async fn temporal_wait_keeps_owner_cancellation_publication_and_selected_native() {
    for mode in ["owner", "product", "member", "native"] {
        let mut f = fixture(4, false, 1, TrafficClass::Throughput, true);
        let reg = registration(&f.owner, f.selected);
        let mut receiver = f.receivers[f.selected].take().unwrap();
        pending(claim(&f.owner, &reg, &mut receiver));
        let PreparedOriginalClaim::Blocked(mut wait) = claim(&f.owner, &reg, &mut receiver) else {
            panic!("expected a waiting assignment");
        };
        assert_eq!(f.owner.lock().prepared.refusal_hits, 1);
        match mode {
            "owner" => drop(f.receivers[1].take().unwrap()),
            "product" => f.owner.lock().prepared.work_changed.notify_waiters(),
            "member" => {
                let (commands, _receiver) = reliable_path_command_channels(8);
                f.owner.binding().attach(
                    UnderlayProtocol::Tcp,
                    PathId(99),
                    commands,
                    TrafficClass::Throughput,
                );
            }
            "native" => f
                .native
                .as_ref()
                .unwrap()
                .publish(Err(quinn::SendStreamObservationError::ClosedStream)),
            _ => unreachable!(),
        }
        assert!(
            wait.as_mut().now_or_never().is_some(),
            "{mode} before the first poll"
        );
    }
}

#[tokio::test]
async fn refusal_temporal_constructor_runs_once_and_failed_factory_stays_canonical() {
    for frames in [1, 2] {
        let mut f = fixture(4, false, frames, TrafficClass::Throughput, true);
        let reg = registration(&f.owner, f.selected);
        let mut receiver = f.receivers[f.selected].take().unwrap();
        pending(claim(&f.owner, &reg, &mut receiver));
        assert!(matches!(
            f.owner.lock().prepared.refusal,
            Some(ResponseRefusal::TemporalHint(_))
        ));
        // This is the Original source quantum, not the positive recovery quantum.
        f.owner.lock().prepared.data_quantum_bytes = 0;
        for _ in 0..5 {
            let claims = f.owner.writer_claims_for_test();
            let snapshots = f.native.as_ref().unwrap().snapshot_count();
            let result = claim(&f.owner, &reg, &mut receiver);
            assert_eq!(f.owner.writer_claims_for_test() - claims, 2);
            assert_eq!(
                f.native.as_ref().unwrap().snapshot_count() - snapshots,
                1,
                "failure must precede speculative Native handover, not duplicate it"
            );
            pending(result);
        }
        let state = f.owner.lock();
        assert_eq!(state.prepared.refusal_constructions, 1);
        if frames == 1 {
            assert_eq!(state.prepared.refusal_hits, 5);
        } else {
            assert_eq!(state.prepared.refusal_hits, 0);
            assert!(matches!(
                state.prepared.refusal,
                Some(ResponseRefusal::Unsupported(_))
            ));
        }
    }
}

#[tokio::test]
async fn refusal_source_arrival_uses_this_writer_without_actor_resumption() {
    let mut f = fixture(1, true, 1, TrafficClass::Throughput, false);
    let reg = registration(&f.owner, 0);
    let mut receiver = f.receivers[0].take().unwrap();
    pending(claim(&f.owner, &reg, &mut receiver));
    f.owner
        .lock()
        .sender
        .enqueue_data_for_lane(Bytes::from_static(b"new source"), TrafficClass::Throughput);
    let PreparedOriginalClaim::Claimed { frame, .. } = claim(&f.owner, &reg, &mut receiver) else {
        panic!("current source must reach the actual writer without an actor turn");
    };
    assert!(
        matches!(frame, Frame::StreamData { offset: 4096, payload, .. } if payload.as_ref() == b"new source")
    );
    assert_eq!(f.owner.lock().prepared.refusal_hits, 0);
}

#[tokio::test]
async fn refusal_deadline_queues_real_recovery_at_the_current_ready() {
    let mut f = fixture(2, false, 1, TrafficClass::Throughput, false);
    let reg = registration(&f.owner, f.selected);
    let mut receiver = f.receivers[f.selected].take().unwrap();
    pending(claim(&f.owner, &reg, &mut receiver));
    pending(claim(&f.owner, &reg, &mut receiver));
    let Some(ResponseRefusal::Proven(proof)) = f.owner.lock().prepared.refusal else {
        panic!("temporal proof");
    };
    tokio::time::sleep_until((proof.wake() + Duration::from_millis(1)).into()).await;
    assert!(matches!(
        claim(&f.owner, &reg, &mut receiver),
        PreparedOriginalClaim::RecoveryQueued
    ));
    let command =
        crate::runtime::path::commands::try_recv_reliable_path_command(&mut receiver).unwrap();
    assert!(
        matches!(command, crate::runtime::path::commands::ReliablePathCommand::SendFrame(
        Frame::StreamData { offset: 0, payload, .. }) if payload.as_ref() == vec![7;4096])
    );
    assert_eq!(f.owner.lock().prepared.refusal_hits, 1);
}

#[tokio::test]
async fn refusal_current_peer_timing_preserves_canonical_clock_effects() {
    let mut f = fixture(2, false, 1, TrafficClass::Throughput, false);
    let reg = registration(&f.owner, f.selected);
    let mut receiver = f.receivers[f.selected].take().unwrap();
    pending(claim(&f.owner, &reg, &mut receiver));
    pending(claim(&f.owner, &reg, &mut receiver));
    let revision = f.owner.binding().response_recovery_revision();
    let before = f.owner.binding().recovery_flight_state_for_test();
    f.owner
        .binding()
        .set_output_peer_timing_for_test(f.original, 5.0, 0.0);
    assert_eq!(
        f.owner.binding().response_recovery_revision(),
        revision,
        "a new timing input has no fabricated ledger mutation"
    );
    let _ = claim(&f.owner, &reg, &mut receiver);
    assert_eq!(f.owner.lock().prepared.refusal_hits, 1);
    assert_ne!(before, f.owner.binding().recovery_flight_state_for_test());
    assert_ne!(revision, f.owner.binding().response_recovery_revision());
}

#[tokio::test]
async fn refusal_new_ack_gap_defeats_reuse_without_new_positive_release() {
    for covered in [false, true] {
        let mut f = fixture(2, covered, 1, TrafficClass::Throughput, false);
        let ranges = vec![OffsetRange {
            start: 2048,
            end: 4096,
        }];
        {
            let mut state = f.owner.lock();
            state.send_stream.apply_ack(&ranges).unwrap();
            f.owner.binding().release_normalized_acked_ranges(&ranges);
        }
        let reg = registration(&f.owner, f.selected);
        let mut receiver = f.receivers[f.selected].take().unwrap();
        pending(claim(&f.owner, &reg, &mut receiver));
        pending(claim(&f.owner, &reg, &mut receiver));
        let retained = f.owner.lock().send_stream.retained_revision();
        let recovery = f.owner.binding().response_recovery_revision();
        {
            let mut state = f.owner.lock();
            let ack = validate_stream_ack(Some(0), ranges.clone(), state.send_stream.next_offset())
                .unwrap();
            assert_eq!(
                state
                    .send_stream
                    .apply_validated_ack(&ack)
                    .unwrap()
                    .released_bytes,
                0
            );
            f.owner
                .binding()
                .release_normalized_acked_ranges(ack.ranges());
            let ResponseProductState {
                last_send_ack,
                send_stream,
                ..
            } = &mut *state;
            assert!(update_reinjection_authoritative_ack_snapshot(
                last_send_ack,
                &ack,
                send_stream
            ));
        }
        assert_eq!(retained, f.owner.lock().send_stream.retained_revision());
        assert_eq!(recovery, f.owner.binding().response_recovery_revision());
        let _ = claim(&f.owner, &reg, &mut receiver);
        assert_eq!(f.owner.lock().prepared.refusal_hits, 1);
        assert!(
            f.owner.lock().prepared.refusal.is_none(),
            "reported/exceptional frontier remains canonical"
        );
    }
}

#[tokio::test]
async fn refusal_exhausted_owners_disable_reuse_in_the_actual_entry() {
    for retained in [false, true] {
        let mut f = fixture(2, true, 1, TrafficClass::Throughput, false);
        let reg = registration(&f.owner, f.selected);
        let mut receiver = f.receivers[f.selected].take().unwrap();
        pending(claim(&f.owner, &reg, &mut receiver));
        let extra_receiver;
        if retained {
            let mut state = f.owner.lock();
            state.send_stream.exhaust_retained_revision_on_next_change();
            let frame = state
                .send_stream
                .send_data(Bytes::from_static(b"additional bytes"))
                .unwrap();
            f.owner.binding().record_original_flight(f.original, &frame);
            f.owner.binding().record_reinjected_flight(f.copy, &frame);
            assert_eq!(state.send_stream.retained_revision(), None);
            extra_receiver = None;
        } else {
            f.owner.binding().exhaust_recovery_revision_on_next_change();
            let (commands, receiver) = reliable_path_command_channels(8);
            f.owner.binding().attach(
                UnderlayProtocol::Tcp,
                PathId(99),
                commands,
                TrafficClass::Throughput,
            );
            extra_receiver = Some(receiver);
            assert_eq!(f.owner.binding().response_recovery_revision(), None);
        }
        for _ in 0..3 {
            pending(claim(&f.owner, &reg, &mut receiver));
        }
        assert_eq!(f.owner.lock().prepared.refusal_hits, 0);
        assert!(f.owner.lock().prepared.refusal.is_none());
        drop(extra_receiver);
    }
}

#[tokio::test]
async fn refusal_expired_copy_keeps_accepted_debt() {
    let mut f = fixture(2, true, 1, TrafficClass::Throughput, false);
    let reg = registration(&f.owner, f.selected);
    let mut receiver = f.receivers[f.selected].take().unwrap();
    pending(claim(&f.owner, &reg, &mut receiver));
    let id = reg.response_instance().unwrap();
    let output = crate::runtime::sender::ServerReinjectionOutputIdentity {
        key: id.key,
        incarnation: id.incarnation,
    };
    let before = f
        .owner
        .binding()
        .accepted_reinjected_data_in_flight_bytes_at(output);
    f.owner
        .binding()
        .age_reinjected_flights_for_test(Duration::from_secs(30));
    let _ = claim(&f.owner, &reg, &mut receiver);
    assert_eq!(f.owner.lock().prepared.refusal_hits, 0);
    assert_eq!(
        f.owner
            .binding()
            .accepted_reinjected_data_in_flight_bytes_at(output),
        before
    );
    assert_eq!(before, 4096);
}

#[tokio::test]
async fn refusal_local_ready_failure_and_native_owner_do_not_create_metadata() {
    let mut f = fixture(2, true, 1, TrafficClass::Throughput, false);
    let reg = registration(&f.owner, f.selected);
    let id = reg.response_instance().unwrap();
    let mut receiver = f.receivers[f.selected].take().unwrap();
    let ready = receiver.writer_ready_boundary(id.path_instance_id).unwrap();
    assert!(ready.try_consume());
    pending(claim_prepared_response_data(&f.owner, id, ready, &reg));
    assert!(f.owner.lock().prepared.refusal.is_none());

    let mut f = fixture(1, false, 1, TrafficClass::Throughput, true);
    let reg = registration(&f.owner, 0);
    let mut receiver = f.receivers[0].take().unwrap();
    for _ in 0..3 {
        let _ = claim(&f.owner, &reg, &mut receiver);
    }
    assert!(f.owner.lock().prepared.refusal.is_none());
    assert_eq!(f.owner.lock().prepared.refusal_constructions, 0);
}

#[tokio::test]
async fn refusal_wait_and_registration_do_not_retain_product_after_cancellation() {
    let mut f = fixture(2, true, 1, TrafficClass::Throughput, false);
    let reg = registration(&f.owner, f.selected);
    let mut receiver = f.receivers[f.selected].take().unwrap();
    pending(claim(&f.owner, &reg, &mut receiver));
    let PreparedOriginalClaim::Blocked(wait) = claim(&f.owner, &reg, &mut receiver) else {
        panic!("refusal");
    };
    let weak = f.owner.downgrade();
    drop(f.owner.actor_lifetime());
    drop(f.owner);
    assert!(weak.upgrade().is_none());
    assert!(
        wait.now_or_never().is_some(),
        "cancellation remains pending before first poll"
    );
    drop(reg);
}

#[tokio::test]
async fn refusal_native_termination_before_capture_and_before_first_poll() {
    for after_capture in [false, true] {
        let mut f = fixture(4, true, 1, TrafficClass::Latency, true);
        let reg = registration(&f.owner, f.selected);
        let mut receiver = f.receivers[f.selected].take().unwrap();
        pending(claim(&f.owner, &reg, &mut receiver));
        let observer = f.native.as_ref().unwrap();
        if after_capture {
            let (entered, resume) = observer.pause_next_snapshot();
            let handle = tokio::runtime::Handle::current();
            let result = std::thread::scope(|scope| {
                let worker = scope.spawn(|| {
                    let _entered = handle.enter();
                    claim(&f.owner, &reg, &mut receiver)
                });
                entered.recv_timeout(Duration::from_secs(5)).unwrap();
                observer.publish(Err(quinn::SendStreamObservationError::ClosedStream));
                resume.send(()).unwrap();
                worker.join().unwrap()
            });
            let PreparedOriginalClaim::Blocked(wait) = result else {
                panic!("captured view precedes termination");
            };
            assert!(wait.now_or_never().is_some());
        } else {
            observer.publish(Err(quinn::SendStreamObservationError::ClosedStream));
        }
        assert!(matches!(
            claim(&f.owner, &reg, &mut receiver),
            PreparedOriginalClaim::CarrierFailed(_)
        ));
        assert!(
            f.owner.lock().prepared.claims_active,
            "failure belongs to this physical writer"
        );
    }
}

#[tokio::test]
async fn refusal_old_native_observer_keeps_newer_shared_publication_and_pending_event() {
    let mut f = fixture(4, true, 1, TrafficClass::Throughput, true);
    let reg_a = registration(&f.owner, 0);
    let reg_b = registration(&f.owner, 1);
    let reg_c = registration(&f.owner, 2);
    let mut receiver_a = f.receivers[0].take().unwrap();
    let mut receiver_b = f.receivers[1].take().unwrap();
    let mut receiver_c = f.receivers[2].take().unwrap();
    pending(claim(&f.owner, &reg_a, &mut receiver_a));
    let old = f.owner.lock().prepared.refusal;
    let observer = f.native.as_ref().unwrap();
    let (entered, resume) = observer.pause_next_snapshot();
    let handle = tokio::runtime::Handle::current();
    let claims = f.owner.writer_claims_for_test();
    std::thread::scope(|scope| {
        let worker = scope.spawn(|| {
            let _entered = handle.enter();
            claim(&f.owner, &reg_a, &mut receiver_a)
        });
        entered.recv_timeout(Duration::from_secs(5)).unwrap();
        // Actual membership producer; no actor turn or synthetic generation.
        let (commands, _new_receiver) = reliable_path_command_channels(8);
        f.owner.binding().attach(
            UnderlayProtocol::Tcp,
            PathId(99),
            commands,
            TrafficClass::Throughput,
        );
        pending(claim(&f.owner, &reg_b, &mut receiver_b));
        let newer = f.owner.lock().prepared.refusal;
        assert_ne!(newer, old);
        assert!(matches!(newer, Some(ResponseRefusal::Proven(_))));
        let (fallback_entered, fallback_resume) = observer.pause_next_snapshot();
        resume.send(()).unwrap();
        fallback_entered
            .recv_timeout(Duration::from_secs(5))
            .unwrap();
        assert_eq!(
            f.owner.lock().prepared.refusal,
            newer,
            "A's local miss must not erase B's completed query"
        );
        pending(claim(&f.owner, &reg_c, &mut receiver_c));
        assert_eq!(f.owner.lock().prepared.refusal_hits, 1);
        fallback_resume.send(()).unwrap();
        let PreparedOriginalClaim::Blocked(wait) = worker.join().unwrap() else {
            panic!("coverage persists");
        };
        assert!(
            wait.now_or_never().is_some(),
            "old membership event survives full fallback"
        );
    });
    assert_eq!(
        f.owner.writer_claims_for_test() - claims,
        8,
        "A uses fast+canonical; B canonical and C fast each use two claims"
    );
}

#[tokio::test]
async fn refusal_handover_rechecks_source_lifetime_lane_quantum_ready_and_close() {
    for change in 0..6 {
        let mut f = fixture(4, true, 1, TrafficClass::Throughput, true);
        let reg = registration(&f.owner, 0);
        let id = reg.response_instance().unwrap();
        let mut receiver = f.receivers[0].take().unwrap();
        pending(claim(&f.owner, &reg, &mut receiver));
        let ready = receiver.writer_ready_boundary(id.path_instance_id).unwrap();
        let (entered, resume) = f.native.as_ref().unwrap().pause_next_snapshot();
        let handle = tokio::runtime::Handle::current();
        let result = std::thread::scope(|scope| {
            let worker = scope.spawn(|| {
                let _entered = handle.enter();
                claim_prepared_response_data(&f.owner, id, ready, &reg)
            });
            entered.recv_timeout(Duration::from_secs(5)).unwrap();
            // This lock must remain available while Native observation is paused.
            match change {
                0 => {
                    let mut state = f.owner.lock();
                    state.sender.enqueue_data_for_lane(
                        Bytes::from_static(b"arrived"),
                        TrafficClass::Throughput,
                    );
                    state.prepared.work_changed.notify_waiters();
                }
                1 => drop(f.owner.actor_lifetime()),
                2 => publish_prepared_response_work(
                    &mut f.owner.lock(),
                    &f.owner,
                    TrafficClass::Latency,
                    4096,
                    false,
                ),
                3 => publish_prepared_response_work(
                    &mut f.owner.lock(),
                    &f.owner,
                    TrafficClass::Throughput,
                    2048,
                    false,
                ),
                4 => {
                    assert!(ready.try_consume());
                }
                _ => f
                    .owner
                    .binding()
                    .retire_stream_with_reset(StreamId(991), ResetReason::TimedOut),
            }
            resume.send(()).unwrap();
            worker.join().unwrap()
        });
        assert_eq!(f.owner.lock().prepared.refusal_hits, 0);
        match change {
            0 => assert!(matches!(
                result,
                PreparedOriginalClaim::Claimed { .. } | PreparedOriginalClaim::Blocked(_)
            )),
            1 | 2 | 5 => assert!(matches!(result, PreparedOriginalClaim::Empty)),
            3 => {
                let PreparedOriginalClaim::Blocked(wait) = result else {
                    panic!("changed quantum");
                };
                assert!(wait.now_or_never().is_some());
            }
            _ => pending(result),
        }
    }
}

#[tokio::test]
async fn steady_state_quiet_recovery_deduplicates_to_single_deferred_watcher() {
    let mut f = fixture(4, false, 1, TrafficClass::Throughput, false);
    // Simulate steady-state after an original commit on path 0.
    let p0 = registration(&f.owner, 0);
    let p1 = registration(&f.owner, 1);
    let p2 = registration(&f.owner, 2);
    f.owner.lock().prepared.last_original_winner = p0.response_instance();
    let mut rx1 = f.receivers[1].take().unwrap();
    let mut rx2 = f.receivers[2].take().unwrap();

    // Drain any initial prepared notices, then enqueue one notice on rx1 and park it.
    let _ = rx1.writer_ready_boundary(p1.response_instance().unwrap().path_instance_id);
    let _ = rx2.writer_ready_boundary(p2.response_instance().unwrap().path_instance_id);
    let work1 = loop {
        match crate::runtime::path::commands::try_recv_reliable_path_command(&mut rx1) {
            Some(crate::runtime::path::commands::ReliablePathCommand::PreparedOriginal(w)) => {
                break w;
            }
            Some(_) => continue,
            None => panic!("expected prepared work on rx1"),
        }
    };
    let ready1 = rx1
        .writer_ready_boundary(p1.response_instance().unwrap().path_instance_id)
        .unwrap();
    let PreparedOriginalClaim::Blocked(wait1) = work1.try_claim(ready1) else {
        panic!("first quiet watcher must park");
    };
    rx1.defer_prepared_work(work1, wait1);
    assert!(p1.is_deferred_waiting());

    // A second quiet writer sees p1 actively deferred-waiting and exits with Empty
    // instead of duplicating a parked recovery wait across all N paths.
    let ready2 = rx2
        .writer_ready_boundary(p2.response_instance().unwrap().path_instance_id)
        .unwrap();
    let res2 = claim_prepared_response_data(&f.owner, p2.response_instance().unwrap(), ready2, &p2);
    assert!(matches!(res2, PreparedOriginalClaim::Empty));
}

/// A sole notice whose claim finds another output selected. With `second_mismatch`
/// the forwarded notice meets a second selection mismatch instead of claiming.
/// Returns false when the nominated output was itself the scheduler's choice.
fn sole_notice_follows_selection(nominee: usize, second_mismatch: bool) -> bool {
    use crate::runtime::path::commands::{ReliablePathCommand, try_recv_reliable_path_command};
    use crate::runtime::path::prepared::sole_reoffers_on_this_thread;
    let mut f = fixture(3, false, 0, TrafficClass::Throughput, false);
    let regs: Vec<_> = (0..3).map(|index| registration(&f.owner, index)).collect();
    let ids: Vec<_> = regs
        .iter()
        .map(|reg| reg.response_instance().unwrap())
        .collect();
    let mut rx: Vec<_> = f
        .receivers
        .iter_mut()
        .map(|receiver| receiver.take().unwrap())
        .collect();
    for (id, rx) in ids.iter().zip(&mut rx) {
        rx.writer_ready_boundary(id.path_instance_id).unwrap();
    }
    {
        let mut state = f.owner.lock();
        state.prepared.last_original_winner = Some(ids[nominee]);
        state
            .sender
            .enqueue_data_for_lane(Bytes::from(vec![0x66; 1024]), TrafficClass::Throughput);
        publish_prepared_response_work(&mut state, &f.owner, TrafficClass::Throughput, 4096, true);
    }
    assert!(regs[nominee].sole_notice_pending());
    let reoffers = sole_reoffers_on_this_thread();
    let Some(ReliablePathCommand::PreparedOriginal(work)) =
        try_recv_reliable_path_command(&mut rx[nominee])
    else {
        panic!("the last winner alone is told");
    };
    for index in (0..3).filter(|index| *index != nominee) {
        assert!(try_recv_reliable_path_command(&mut rx[index]).is_none());
    }
    let ready = rx[nominee]
        .writer_ready_boundary(ids[nominee].path_instance_id)
        .unwrap();
    let wait = match work.try_claim(ready) {
        PreparedOriginalClaim::Claimed { .. } => return false,
        PreparedOriginalClaim::Blocked(wait) => wait,
        _ => panic!("a ready nominee claims or defers to the selected output"),
    };
    rx[nominee].defer_prepared_work(work, wait);

    // One further notice: the selected output inherits the responsibility.
    let selected = (0..3)
        .find(|index| regs[*index].sole_notice_pending())
        .expect("the selected output answers for the source now");
    assert_ne!(selected, nominee);
    let other = 3 - nominee - selected;
    assert_eq!(sole_reoffers_on_this_thread(), reoffers);
    assert!(
        try_recv_reliable_path_command(&mut rx[other]).is_none(),
        "forwarding wakes the selected writer, not every sibling"
    );
    let Some(ReliablePathCommand::PreparedOriginal(forwarded)) =
        try_recv_reliable_path_command(&mut rx[selected])
    else {
        panic!("the selected output holds the forwarded notice");
    };
    assert!(try_recv_reliable_path_command(&mut rx[selected]).is_none());

    if second_mismatch {
        // The forward is spent: a second mismatch tells every sibling.
        regs[selected].notify_selected(Some(&regs[other]));
        assert_eq!(sole_reoffers_on_this_thread(), reoffers + 1);
        assert!(regs.iter().all(|reg| !reg.sole_notice_pending()));
        // Held like a writer holds them: a dropped notice would be succeeded.
        let mut held = vec![forwarded];
        for index in [nominee, other] {
            let Some(ReliablePathCommand::PreparedOriginal(notice)) =
                try_recv_reliable_path_command(&mut rx[index])
            else {
                panic!("every sibling is told after the second mismatch");
            };
            held.push(notice);
            assert!(
                try_recv_reliable_path_command(&mut rx[index]).is_none(),
                "one publication costs each writer at most one further wake"
            );
        }
        assert!(try_recv_reliable_path_command(&mut rx[selected]).is_none());
        assert_eq!(f.owner.lock().sender.data_bytes(), 1024);
        return true;
    }

    let ready = rx[selected]
        .writer_ready_boundary(ids[selected].path_instance_id)
        .unwrap();
    assert!(matches!(
        forwarded.try_claim(ready),
        PreparedOriginalClaim::Claimed {
            source_backlogged: false,
            ..
        }
    ));
    assert_eq!(f.owner.lock().sender.data_bytes(), 0);
    assert!(regs.iter().all(|reg| !reg.sole_notice_pending()));
    assert_eq!(sole_reoffers_on_this_thread(), reoffers);
    assert!(try_recv_reliable_path_command(&mut rx[other]).is_none());
    true
}

#[tokio::test]
async fn sole_notice_is_forwarded_once_to_the_selected_output_then_reoffered() {
    for second_mismatch in [false, true] {
        // The scheduler prefers one output; nominating either of two others
        // exercises a nominee that is not selected whatever that preference is.
        let exercised = [0, 1]
            .into_iter()
            .filter(|nominee| sole_notice_follows_selection(*nominee, second_mismatch))
            .count();
        assert!(exercised >= 1);
    }
}
