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
    // Make the exchange boundary independent of wall time spent in the
    // fixture. Both arrivals have the same RTT. Only the second began
    // at or after the last round ended.
    let rtt = Duration::from_millis(20);
    let independent = Instant::now();
    let previous = independent - rtt;
    let overlap = previous + rtt / 2;
    let owner = f
        .owner
        .binding()
        .set_output_peer_timing_at_for_test(f.original, 100.0, 12.5, previous);
    let peer = f
        .owner
        .binding()
        .set_output_peer_timing_at_for_test(f.copy, 100.0, 12.5, previous);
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
    peer.record(rtt, independent, PeerRoundTripSource::Heartbeat);
    assert_eq!(peer.timing_at(independent).unwrap().srtt_ms(), 90.0);
    assert!(
        wait.as_mut().now_or_never().is_none(),
        "another writer cannot shorten the owner's fallback"
    );
    owner.record(rtt, overlap, PeerRoundTripSource::Heartbeat);
    assert_eq!(owner.timing_at(overlap).unwrap().srtt_ms(), 100.0);
    assert!(
        wait.as_mut().now_or_never().is_some(),
        "a fresh observation wakes the exact owner even on overlap"
    );
    let before = f.owner.lock().prepared.refusal_hits;
    let PreparedOriginalClaim::Blocked(mut wait) = claim(&f.owner, &reg, &mut receiver) else {
        panic!("overlap has not shortened the assignment");
    };
    assert_eq!(
        f.owner.lock().prepared.refusal_hits,
        before + 1,
        "an unchanged assignment clock still supports the proof"
    );
    assert!(wait.as_mut().now_or_never().is_none());

    owner.record(rtt, independent, PeerRoundTripSource::Heartbeat);
    assert_eq!(owner.timing_at(independent).unwrap().srtt_ms(), 90.0);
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

/// What a writer does with one notice it dequeued.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Ran {
    /// Committed `len` Original bytes at `offset` and requeued behind the write.
    Claimed {
        offset: u64,
        len: usize,
    },
    RecoveryQueued,
    /// Deferred on the wait its claim returned.
    Parked,
    Empty,
}

fn next_notice(
    rx: &mut ReliablePathCommandReceivers,
) -> Option<crate::runtime::path::prepared::PreparedOriginalWork> {
    use crate::runtime::path::commands::{ReliablePathCommand, try_recv_reliable_path_command};
    match try_recv_reliable_path_command(rx)? {
        ReliablePathCommand::PreparedOriginal(work) => Some(work),
        _ => panic!("a response source publishes only weak notices"),
    }
}

fn run_notice(
    rx: &mut ReliablePathCommandReceivers,
    id: ResponseAcquisitionOutputId,
    notice: crate::runtime::path::prepared::PreparedOriginalWork,
) -> Ran {
    let ready = rx.writer_ready_boundary(id.path_instance_id).unwrap();
    match notice.try_claim(ready) {
        PreparedOriginalClaim::Claimed { frame, .. } => {
            notice.requeue();
            let Frame::StreamData {
                offset, payload, ..
            } = frame
            else {
                panic!("an Original claim yields stream data");
            };
            Ran::Claimed {
                offset,
                len: payload.len(),
            }
        }
        PreparedOriginalClaim::RecoveryQueued => {
            notice.requeue();
            Ran::RecoveryQueued
        }
        PreparedOriginalClaim::Busy(wait) | PreparedOriginalClaim::Blocked(wait) => {
            rx.defer_prepared_work(notice, wait);
            Ran::Parked
        }
        PreparedOriginalClaim::Empty => Ran::Empty,
        PreparedOriginalClaim::CarrierFailed(error) => panic!("fixture carrier failed: {error}"),
    }
}

/// Runs every notice queued on this writer, including a requeued successor.
fn run_queued(rx: &mut ReliablePathCommandReceivers, id: ResponseAcquisitionOutputId) -> Vec<Ran> {
    let mut ran = Vec::new();
    while let Some(notice) = next_notice(rx) {
        ran.push(run_notice(rx, id, notice));
        assert!(ran.len() <= 8, "a notice must not keep requeueing itself");
    }
    ran
}

struct SoleNoticeFixture {
    f: Fixture,
    regs: Vec<Arc<PreparedOriginalRegistration>>,
    ids: Vec<ResponseAcquisitionOutputId>,
    rx: Vec<ReliablePathCommandReceivers>,
}

impl SoleNoticeFixture {
    /// `count` ready TCP outputs of one response stream, nothing queued.
    fn ready(count: usize) -> Self {
        let mut f = fixture(count, false, 0, TrafficClass::Throughput, false);
        let regs: Vec<_> = (0..count)
            .map(|index| registration(&f.owner, index))
            .collect();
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
        Self { f, regs, ids, rx }
    }

    /// One small write. With `last_winner` the publisher is told who won the
    /// previous quantum, as after a real commit.
    fn write(&self, fill: u8, last_winner: Option<usize>) {
        let mut state = self.f.owner.lock();
        if let Some(winner) = last_winner {
            state.prepared.last_original_winner = Some(self.ids[winner]);
        }
        state
            .sender
            .enqueue_data_for_lane(Bytes::from(vec![fill; 1024]), TrafficClass::Throughput);
        publish_prepared_response_work(
            &mut state,
            &self.f.owner,
            TrafficClass::Throughput,
            4096,
            true,
        );
    }

    fn acknowledge(&self, start: u64, end: u64) {
        let ranges = [OffsetRange { start, end }];
        let mut state = self.f.owner.lock();
        state.send_stream.apply_ack(&ranges).unwrap();
        self.f
            .owner
            .binding()
            .release_normalized_acked_ranges(&ranges);
        publish_prepared_response_work(
            &mut state,
            &self.f.owner,
            TrafficClass::Throughput,
            4096,
            true,
        );
    }

    fn sole(&self) -> Vec<usize> {
        (0..self.regs.len())
            .filter(|index| self.regs[*index].sole_notice_pending())
            .collect()
    }

    /// Indices that answer for the recovery watch, and the recorded watcher.
    fn watch(&self) -> (Vec<usize>, Option<usize>) {
        let holders = (0..self.regs.len())
            .filter(|index| self.regs[*index].holds_recovery_watch())
            .collect();
        let recorded = self.f.owner.lock().prepared.recovery_watcher;
        (
            holders,
            recorded.and_then(|watcher| self.ids.iter().position(|id| *id == watcher)),
        )
    }

    fn run(&mut self, index: usize) -> Vec<Ran> {
        run_queued(&mut self.rx[index], self.ids[index])
    }

    fn queued_bytes(&self) -> usize {
        self.f.owner.lock().sender.data_bytes()
    }

    fn committed(&self) -> u64 {
        self.f.owner.lock().send_stream.next_offset()
    }

    /// A write published while every output is ready, with `nominee` as the
    /// last winner, driven until one writer committed it and parked on the
    /// recovery deadline. Returns that writer.
    fn commit_one_write(&mut self, fill: u8, nominee: usize) -> usize {
        let before = self.committed();
        self.write(fill, Some(nominee));
        let mut winner = None;
        for _ in 0..3 {
            for index in 0..self.rx.len() {
                for ran in self.run(index) {
                    if matches!(ran, Ran::Claimed { .. }) {
                        assert!(winner.replace(index).is_none(), "one writer commits");
                    }
                }
            }
        }
        assert_eq!(self.queued_bytes(), 0);
        assert_eq!(self.committed(), before + 1024);
        winner.expect("the write was committed")
    }
}

/// Test 3 of the sole-notice contract. One publication under writers that
/// keep losing and regaining their turn: the nominee forwards once, then the
/// responsible writer goes busy and ready again K times, and so do its
/// siblings. The publication costs its own notice, the forward and one notice
/// per sibling, never more; the release happens once; the releasing writer is
/// not told about its own release; and the system settles.
#[tokio::test]
async fn sole_notice_forwarding_stays_bounded_while_the_responsible_writer_toggles() {
    use crate::runtime::path::prepared::{
        notices_published_on_this_thread, sole_reoffers_on_this_thread,
    };
    const WRITERS: usize = 3;
    const TOGGLES: usize = 8;
    let mut s = SoleNoticeFixture::ready(WRITERS);
    // The scheduler's stable choice among ready outputs.
    let chosen = s.commit_one_write(0x11, 0);
    s.acknowledge(0, 1024);
    for index in 0..WRITERS {
        for ran in s.run(index) {
            assert_eq!(ran, Ran::Empty);
        }
    }
    let nominee = (chosen + 1) % WRITERS;
    let mut offset = 1024;

    for round in 0..4u8 {
        let published = notices_published_on_this_thread();
        let reoffers = sole_reoffers_on_this_thread();
        let released: Vec<_> = s.regs.iter().map(|reg| reg.reoffers_for_test()).collect();
        s.write(0x20 + round, Some(nominee));
        assert_eq!(s.sole(), [nominee], "round {round}");

        // The nominee is not the scheduler's choice: one forward.
        assert_eq!(s.run(nominee), [Ran::Parked], "round {round}");
        assert_eq!(s.sole(), [chosen], "round {round}: forwarded once");
        assert_eq!(notices_published_on_this_thread(), published + 2);

        // Ready -> busy -> ready, on the responsible writer and its siblings.
        for toggle in 0..TOGGLES {
            for index in (0..WRITERS).rev() {
                s.rx[index].withdraw_writer_ready();
                s.rx[index]
                    .writer_ready_boundary(s.ids[index].path_instance_id)
                    .unwrap();
            }
            assert_eq!(s.sole(), [] as [usize; 0], "round {round} toggle {toggle}");
            assert_eq!(
                sole_reoffers_on_this_thread(),
                reoffers + 1,
                "round {round} toggle {toggle}: a release is never repeated"
            );
            assert_eq!(
                notices_published_on_this_thread(),
                published + 1 + 1 + (WRITERS - 1),
                "round {round} toggle {toggle}"
            );
        }
        for (index, reg) in s.regs.iter().enumerate() {
            assert_eq!(
                reg.reoffers_for_test() - released[index],
                usize::from(index == chosen),
                "round {round}: only the responsible writer released"
            );
        }

        // No notice to self: the responsible writer holds its one forwarded
        // notice and nothing else. It commits the source; its siblings each
        // run the one notice they were told and find nothing queued.
        let ran = s.run(chosen);
        assert!(
            matches!(
                ran[..],
                [Ran::Claimed { offset: at, len: 1024 }, Ran::Parked] if at == offset
            ),
            "round {round}: {ran:?}"
        );
        for index in (0..WRITERS).filter(|index| *index != chosen) {
            assert_eq!(s.run(index), [Ran::Empty], "round {round} writer {index}");
        }
        assert_eq!(s.queued_bytes(), 0);
        assert_eq!(s.committed(), offset + 1024);
        assert_eq!(s.watch(), (vec![chosen], Some(chosen)));
        assert_eq!(
            notices_published_on_this_thread(),
            published + 1 + 1 + (WRITERS - 1),
            "round {round}: one publication, one forward, one notice per sibling"
        );

        // Quiescence: nothing queued, nobody spinning, however often the
        // writers lose and regain their turns.
        for _ in 0..TOGGLES {
            for index in 0..WRITERS {
                s.rx[index].withdraw_writer_ready();
                s.rx[index]
                    .writer_ready_boundary(s.ids[index].path_instance_id)
                    .unwrap();
                assert!(next_notice(&mut s.rx[index]).is_none(), "round {round}");
            }
        }
        assert_eq!(sole_reoffers_on_this_thread(), reoffers + 1);
        assert_eq!(
            notices_published_on_this_thread(),
            published + 1 + 1 + (WRITERS - 1)
        );

        s.acknowledge(offset, offset + 1024);
        offset += 1024;
        for index in 0..WRITERS {
            for ran in s.run(index) {
                assert_eq!(ran, Ran::Empty, "round {round}");
            }
            assert!(!s.regs[index].sole_notice_pending());
        }
        assert_eq!(s.watch().0, [] as [usize; 0]);
    }
}

/// The single quiet-recovery notice of a response stream carries the same
/// responsibility: refused by its writer, it hands the update and the
/// recovery watch to the siblings with one re-offer.
#[tokio::test]
async fn sole_notice_for_quiet_recovery_refused_by_its_writer_hands_the_watch_to_a_sibling() {
    use crate::runtime::path::prepared::{
        notices_published_on_this_thread, sole_reoffers_on_this_thread,
    };
    let mut s = SoleNoticeFixture::ready(3);
    let watcher = s.commit_one_write(0x31, 0);
    assert_eq!(s.watch(), (vec![watcher], Some(watcher)));
    for index in 0..3 {
        assert!(next_notice(&mut s.rx[index]).is_none());
    }

    // Half of the retained quantum is acknowledged: a quiet update with data
    // still retained wakes one writer, the watcher.
    let published = notices_published_on_this_thread();
    s.acknowledge(0, 512);
    assert_eq!(notices_published_on_this_thread(), published + 1);
    assert_eq!(s.sole(), [watcher], "the quiet notice is a sole notice");

    // Its writer refuses the notice before any claim.
    let wake = next_notice(&mut s.rx[watcher]).expect("the watcher holds the quiet notice");
    let reoffers = sole_reoffers_on_this_thread();
    assert!(matches!(
        s.rx[watcher].park_refused_prepared_work(wake, || Ok::<bool, RuntimeError>(true)),
        Ok(None)
    ));
    assert_eq!(
        sole_reoffers_on_this_thread(),
        reoffers + 1,
        "update and watch go back together, once"
    );
    assert_eq!(s.sole(), [] as [usize; 0]);
    assert_eq!(s.watch().0, [] as [usize; 0]);

    // Every sibling is told once. The first to look becomes the recorded
    // watcher of the remaining bytes; the next finds it watching.
    let siblings: Vec<_> = (0..3).filter(|index| *index != watcher).collect();
    let mut told = Vec::new();
    for index in &siblings {
        told.push(next_notice(&mut s.rx[*index]).expect("every sibling is told"));
        assert!(
            next_notice(&mut s.rx[*index]).is_none(),
            "one notice per sibling"
        );
    }
    let mut told = told.into_iter();
    assert_eq!(
        run_notice(
            &mut s.rx[siblings[0]],
            s.ids[siblings[0]],
            told.next().unwrap()
        ),
        Ran::Parked
    );
    assert_eq!(s.watch(), (vec![siblings[0]], Some(siblings[0])));
    assert_eq!(
        run_notice(
            &mut s.rx[siblings[1]],
            s.ids[siblings[1]],
            told.next().unwrap()
        ),
        Ran::Empty
    );
    assert_eq!(s.watch(), (vec![siblings[0]], Some(siblings[0])));
    assert_eq!(sole_reoffers_on_this_thread(), reoffers + 1);
    for index in 0..3 {
        assert!(
            next_notice(&mut s.rx[index]).is_none(),
            "nothing is left polling"
        );
    }
}

/// Rule S1 in the response direction: the turn ended between the publisher's
/// observation and arming. Arming re-reads the boundary and tells everyone.
#[tokio::test]
async fn sole_notice_armed_after_its_writer_lost_the_turn_is_released_at_once() {
    use crate::runtime::path::prepared::sole_reoffers_on_this_thread;
    let mut s = SoleNoticeFixture::ready(3);
    {
        let mut state = s.f.owner.lock();
        state
            .sender
            .enqueue_data_for_lane(Bytes::from(vec![0x41; 1024]), TrafficClass::Throughput);
    }
    s.rx[0].withdraw_writer_ready();
    let reoffers = sole_reoffers_on_this_thread();

    // A publisher that observed the earlier ready epoch nominates now.
    s.regs[0].notify_sole();
    assert!(
        !s.regs[0].sole_notice_pending(),
        "a writer outside its ready epoch cannot answer alone"
    );
    assert_eq!(sole_reoffers_on_this_thread(), reoffers + 1);
    assert_eq!(s.rx[0].prepared_marks_for_test(), (0, 0));

    // Every sibling holds one notice; the source is committed exactly once.
    let mut claims = 0;
    for _ in 0..2 {
        for index in [1, 2, 0] {
            claims += s
                .run(index)
                .iter()
                .filter(|ran| matches!(ran, Ran::Claimed { .. }))
                .count();
        }
    }
    assert_eq!(claims, 1);
    assert_eq!(s.queued_bytes(), 0);
    assert_eq!(s.committed(), 1024);
    assert_eq!(sole_reoffers_on_this_thread(), reoffers + 1);
}

/// The direct path stays one wake in the response direction. Twelve ready
/// outputs, the last winner is the scheduler's choice: a small write and a
/// partial acknowledgement each tell exactly one writer, the final
/// acknowledgement tells nobody, and nothing is ever re-offered.
#[tokio::test]
async fn sole_notice_steady_state_tells_one_of_twelve_outputs_per_write_and_per_ack() {
    use crate::runtime::path::prepared::{
        notices_published_on_this_thread, sole_reoffers_on_this_thread,
    };
    let mut s = SoleNoticeFixture::ready(12);
    // The scheduler's stable choice among twelve ready outputs.
    let chosen = s.commit_one_write(0x51, 0);
    s.acknowledge(0, 1024);
    for index in 0..12 {
        for ran in s.run(index) {
            assert_eq!(ran, Ran::Empty);
        }
    }
    let reoffers = sole_reoffers_on_this_thread();
    let mut published = notices_published_on_this_thread();
    let mut offset = 1024;

    for round in 0..4u8 {
        s.write(0x60 + round, None);
        assert_eq!(
            notices_published_on_this_thread(),
            published + 1,
            "round {round}: one small write tells one writer"
        );
        published += 1;
        assert_eq!(s.sole(), [chosen]);
        let ran = s.run(chosen);
        assert!(
            matches!(ran[..], [Ran::Claimed { .. }, Ran::Parked]),
            "round {round}: {ran:?}"
        );
        assert_eq!(s.watch(), (vec![chosen], Some(chosen)));

        s.acknowledge(offset, offset + 512);
        assert_eq!(
            notices_published_on_this_thread(),
            published + 1,
            "round {round}: one quiet acknowledgement tells one writer"
        );
        published += 1;
        assert_eq!(s.run(chosen), [Ran::Parked], "round {round}");
        assert_eq!(s.watch(), (vec![chosen], Some(chosen)));

        s.acknowledge(offset + 512, offset + 1024);
        assert_eq!(notices_published_on_this_thread(), published);
        assert_eq!(s.run(chosen), [Ran::Empty], "round {round}");
        assert_eq!(s.watch().0, [] as [usize; 0]);
        offset += 1024;

        for index in 0..12 {
            assert!(next_notice(&mut s.rx[index]).is_none(), "round {round}");
            assert_eq!(s.rx[index].prepared_marks_for_test(), (0, 0));
        }
        assert_eq!(sole_reoffers_on_this_thread(), reoffers, "round {round}");
    }
    assert_eq!(s.committed(), offset);
}

/// Releases race claims on real threads, response direction. Every writer
/// runs as a task of a multi-threaded runtime under the production suspension
/// guard, loses turns and suspends at arbitrary points while the producer
/// publishes. Every published byte is committed exactly once.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn sole_notice_source_is_committed_exactly_once_while_releases_race_claims() {
    use crate::runtime::path::prepared::test_support::{Commits, run_racing_writer};
    const CHUNKS: usize = 48;
    const CHUNK: usize = 512;
    let SoleNoticeFixture { f, regs, ids, rx } = SoleNoticeFixture::ready(3);
    f.owner.lock().prepared.last_original_winner = Some(ids[0]);
    let commits = Commits::default();
    let mut expected = Vec::new();
    let mut tasks = Vec::new();
    for (index, (receivers, id)) in rx.into_iter().zip(&ids).enumerate() {
        tasks.push(tokio::spawn(run_racing_writer(
            receivers,
            id.path_instance_id,
            commits.clone(),
            0x2545_f491_4f6c_dd1d ^ index as u64,
        )));
    }

    let deadline = std::time::Instant::now() + Duration::from_secs(60);
    for chunk in 0..CHUNKS {
        {
            let mut state = f.owner.lock();
            let fill = 0x80 | chunk as u8;
            state
                .sender
                .enqueue_data_for_lane(Bytes::from(vec![fill; CHUNK]), TrafficClass::Throughput);
            expected.extend(std::iter::repeat_n(fill, CHUNK));
            publish_prepared_response_work(
                &mut state,
                &f.owner,
                TrafficClass::Throughput,
                4096,
                true,
            );
        }
        if chunk % 4 != 3 {
            // Mostly one small quantum at a time: the targeted wake.
            while f.owner.lock().sender.data_bytes() != 0 {
                assert!(
                    std::time::Instant::now() < deadline,
                    "published source is claimed without a later publication"
                );
                tokio::task::yield_now().await;
            }
        }
    }
    let end = expected.len() as u64;
    while f.owner.lock().send_stream.next_offset() != end {
        assert!(std::time::Instant::now() < deadline, "the source drains");
        tokio::task::yield_now().await;
    }
    for task in &tasks {
        task.abort();
    }
    for task in tasks {
        if let Err(error) = task.await {
            assert!(error.is_cancelled(), "a writer task failed: {error}");
        }
    }

    let mut commits = commits.lock().unwrap().clone();
    commits.sort_by_key(|(offset, _)| *offset);
    let mut next = 0u64;
    for (offset, payload) in &commits {
        assert_eq!(*offset, next, "every byte is committed exactly once");
        let from = *offset as usize;
        assert_eq!(payload[..], expected[from..from + payload.len()]);
        next += payload.len() as u64;
    }
    assert_eq!(next, end, "bytes committed equal bytes published");
    let state = f.owner.lock();
    let queued = state.sender.data_bytes();
    let committed = state.send_stream.next_offset();
    drop(state);
    assert_eq!(queued, 0);
    assert_eq!(committed, end);
    let released: usize = regs.iter().map(|reg| reg.reoffers_for_test()).sum();
    assert!(released > 0, "the run exercised releases against claims");
}

#[tokio::test]
async fn ecf_suppressed_response_writer_ignores_fast_path_commits_and_wakes_on_structural_or_backlog_threshold()
 {
    let mut f = fixture(2, false, 0, TrafficClass::Throughput, true);
    let binding = f.owner.binding().clone();
    let outputs = binding.prepared_outputs();
    assert_eq!(outputs.len(), 2);
    let fast_id = outputs[0].identity; // Native QUIC (100 Mbps, 30 ms)
    let slow_id = outputs[1].identity; // TCP

    // Qualify both outputs via exact Original assignment + ACK so fast Native
    // QUIC participates as a Product-qualified ECF reference.
    {
        let floor =
            crate::model::capacity::reliable_path_startup_sample_limit_bytes(binding.mux_limits());
        let mut state = f.owner.lock();
        for key in [fast_id.key, slow_id.key] {
            let start = state.send_stream.next_offset();
            let frame = state
                .send_stream
                .send_data(Bytes::from(vec![0x33; floor as usize]))
                .expect("qualifying frame");
            binding.record_original_flight(key, &frame);
            let range = OffsetRange {
                start,
                end: start + floor,
            };
            binding.release_normalized_acked_ranges(&[range]);
            state.send_stream.apply_ack(&[range]).expect("qualify ack");
        }
    }
    let native = f.native.as_ref().expect("native observer");
    let now = Instant::now();
    native.publish(Ok(quinn::SendStreamProgress {
        accepted_end: 200_000,
        first_unpacketized: 200_000,
    }));
    let fast_frame = Frame::StreamData {
        stream_id: StreamId(991),
        offset: 0,
        payload: Bytes::from(vec![0x11; 199_900]),
    };
    outputs[0]
        .commands
        .native_commitment()
        .expect("fast native commitment")
        .record_written(&[fast_frame]);
    native.publish_custody(quinn::SendStreamCustody {
        delivery: quinn::SendStreamDelivery {
            prefix_acked_at: None,
            accepted_end: 200_000,
            acked_end: 100_000,
            acked_at: Some(now),
            lost_at: None,
        },
        min_rtt: Duration::from_millis(80),
    });

    // Configure slow TCP (20 Mbps, 400 ms RTT) against 80 ms / 100 Mbps Native
    // QUIC and keep ONLY slow TCP ready.
    let slow_baseline = crate::protocol::PathMetrics {
        path_id: slow_id.key.path_id,
        underlay: UnderlayProtocol::Tcp,
        direction: crate::protocol::PathMetricDirection::ServerToClient,
        metric_epoch: 1,
        metric_age_us: 0,
        rate_valid_for_us: 1_000_000,
        srtt_us: 400_000,
        rttvar_us: 10_000,
        jitter_us: 0,
        loss_ppm: 0,
        ecn_ppm: 0,
        loss_observed: true,
        ecn_observed: false,
        rate_observed: true,
        pacing_rate_observed: true,
        delivery_rate_bps: 20_000_000,
        pacing_rate_bps: 20_000_000,
        bytes_in_flight_observed: true,
        queue_observed: false,
        bytes_in_flight: 0,
        queue_bytes: 0,
        inflight_limit_bytes: 512_000,
        inflight_hi_bytes: 512_000,
        confidence_ppm: 1_000_000,
        app_limited: false,
        has_ack_derived_data_sample: true,
        data_sample_count: 10,
        data_sample_bytes: 512_000,
        approximate_metrics: 0,
    };
    binding.update_path_metrics_for_instance(
        slow_id.key,
        slow_id.path_instance_id,
        slow_baseline,
        crate::runtime::stream::response::ServerPathMetricsSource::LocalSender,
    );
    binding.set_output_product_model_for_test(slow_id.key, 20_000_000.0, 400.0);
    binding.set_output_peer_timing_for_test(slow_id.key, 400.0, 10.0);

    let quantum = 64 * 1024;
    {
        let mut state = f.owner.lock();
        state.sender.enqueue_data_for_lane(
            Bytes::from(vec![0xAB; 2 * quantum]),
            TrafficClass::Throughput,
        );
        publish_prepared_response_work(
            &mut state,
            &f.owner,
            TrafficClass::Throughput,
            quantum,
            true,
        );
    }
    let slow_reg = f
        .owner
        .lock()
        .prepared
        .registrations
        .iter()
        .find(|reg| reg.response_instance() == Some(slow_id))
        .expect("slow registration")
        .clone();

    let slow_rx = f.receivers[1].as_mut().expect("slow receiver");
    let slow_ready = slow_rx
        .writer_ready_boundary(slow_id.path_instance_id)
        .expect("slow writer ready");
    // Give the slow registration the recovery watch first; parking under ECF
    // suppression must drop `recovery_watcher` and `WATCH` so it never masks
    // an unwatched quiet recovery stream while ignoring `work_changed`.
    {
        let mut state = f.owner.lock();
        slow_reg.take_recovery_watch(&state.prepared.registrations, false);
        state.prepared.recovery_watcher = Some(slow_id);
    }
    assert!(slow_reg.holds_recovery_watch());

    // Fast receiver is deliberately NOT ready (simulating in-flight write).
    let mut wait = match claim_prepared_response_data(&f.owner, slow_id, slow_ready, &slow_reg) {
        PreparedOriginalClaim::Blocked(wait) => wait,
        other => panic!(
            "slow 400ms writer must be ECF-suppressed while 80ms Native QUIC is progressing, got {}",
            std::any::type_name_of_val(&other)
        ),
    };
    assert!(
        slow_reg.is_ecf_suppressed(),
        "ECF-suppressed writer must arm steady-state backlog filter"
    );
    {
        let state = f.owner.lock();
        assert_eq!(
            state.prepared.recovery_watcher, None,
            "parking under ECF suppression must clear recovery_watcher"
        );
        assert!(
            !slow_reg.holds_recovery_watch(),
            "parking under ECF suppression must discharge WATCH"
        );
        assert!(
            !other_active_recovery_watcher(&state, fast_id),
            "an ECF-suppressed writer must not count as an active recovery watcher"
        );
    }
    assert!(
        !slow_reg.should_notify_for_steady_backlog((3 * quantum) as u64),
        "small steady-state backlog refill below threshold must not wake ECF-suppressed slow writer"
    );
    assert!(
        slow_reg.should_notify_for_steady_backlog(16 * 1024 * 1024),
        "large backlog exceeding unblock threshold must immediately notify slow writer"
    );

    // Must remain Pending across fast-path commits (`work_changed`) and routine
    // non-structural updates (<= 25% SRTT jitter that bumps `updates` without
    // advancing `evidence_generation`).
    assert!(wait.as_mut().now_or_never().is_none());
    f.owner.lock().prepared.work_changed.notify_waiters();
    binding.update_path_metrics_for_instance(
        slow_id.key,
        slow_id.path_instance_id,
        crate::protocol::PathMetrics {
            metric_epoch: 2,
            srtt_us: 410_000,
            ..slow_baseline
        },
        crate::runtime::stream::response::ServerPathMetricsSource::LocalSender,
    );
    tokio::task::yield_now().await;
    assert!(
        wait.as_mut().now_or_never().is_none(),
        "ECF-suppressed wait must NOT wake on fast-path work_changed commits or routine non-structural updates"
    );

    // Structural evidence change (e.g. >25% SRTT jump) must wake immediately.
    binding.update_path_metrics_for_instance(
        slow_id.key,
        slow_id.path_instance_id,
        crate::protocol::PathMetrics {
            metric_epoch: 9,
            srtt_us: 20_000,
            rttvar_us: 2_000,
            delivery_rate_bps: 150_000_000,
            pacing_rate_bps: 150_000_000,
            ..slow_baseline
        },
        crate::runtime::stream::response::ServerPathMetricsSource::LocalSender,
    );
    tokio::task::yield_now().await;
    assert!(
        wait.as_mut().now_or_never().is_some(),
        "structural evidence_generation change must wake ECF-suppressed wait immediately"
    );

    // Quiet policy/quantum change with zero newly queued data must still clear
    // any retained ECF suppression threshold on all registrations.
    assert!(slow_reg.is_ecf_suppressed());
    {
        let mut state = f.owner.lock();
        publish_prepared_response_work(
            &mut state,
            &f.owner,
            TrafficClass::Throughput,
            quantum + 1,
            false,
        );
    }
    assert!(
        !slow_reg.is_ecf_suppressed(),
        "quiet policy/quantum transition must clear retained ECF suppression threshold"
    );
}
