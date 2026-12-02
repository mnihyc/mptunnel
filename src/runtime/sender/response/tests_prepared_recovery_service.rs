use super::*;
use crate::protocol::{PathId, UnderlayProtocol};
use crate::runtime::path::commands::{
    ReliablePathCommand, reliable_path_command_channels, try_recv_reliable_path_command,
};
use crate::runtime::stream::response::ResponseStreamAttachOutcome;

#[path = "tests_reported_frontier.rs"]
mod reported_frontier;

struct CreditFrontierFixture {
    binding: std::sync::Arc<ResponseStreamBinding>,
    stream: ReliableSendStream,
    sender: ServerResponseSenderService,
    receivers: Vec<crate::runtime::path::commands::ReliablePathCommandReceivers>,
    frames: [Frame; 2],
}

fn credit_frontier_fixture(max_offset: u64, age: Duration) -> CreditFrontierFixture {
    credit_frontier_fixture_with_owner(UnderlayProtocol::Tcp, max_offset, age)
}

/// Output 0 owns both Originals on `owner_underlay`; outputs 1 and 2 are TCP.
fn credit_frontier_fixture_with_owner(
    owner_underlay: UnderlayProtocol,
    max_offset: u64,
    age: Duration,
) -> CreditFrontierFixture {
    let limits = MuxLimits::default();
    let lane = TrafficClass::Throughput;
    let (commands, receiver) = reliable_path_command_channels(8);
    let binding = ResponseStreamBinding::new_with_limits(
        SessionId(55),
        owner_underlay,
        PathId(0),
        commands,
        lane,
        limits,
    );
    let mut receivers = vec![receiver];
    for id in 1..=2 {
        let (commands, receiver) = reliable_path_command_channels(8);
        assert_eq!(
            binding.attach(UnderlayProtocol::Tcp, PathId(id), commands, lane),
            ResponseStreamAttachOutcome::Attached
        );
        receivers.push(receiver);
    }
    for (id, rate, rtt) in [
        (0, 5_000_000.0, 100.0),
        (1, 5_000_000.0, 6_000.0),
        (2, 100_000_000.0, 10.0),
    ] {
        binding.set_output_product_model_for_test(
            CarrierPathKey {
                underlay: if id == 0 {
                    owner_underlay
                } else {
                    UnderlayProtocol::Tcp
                },
                path_id: PathId(id),
            },
            rate,
            rtt,
        );
    }
    let mut stream =
        ReliableSendStream::new_with_initial_max_offset(StreamId(55), limits, max_offset);
    let frames = [
        stream.send_data(Bytes::from(vec![1; 4096])).unwrap(),
        stream.send_data(Bytes::from(vec![2; 4096])).unwrap(),
    ];
    let owner = CarrierPathKey {
        underlay: owner_underlay,
        path_id: PathId(0),
    };
    for frame in &frames {
        binding.record_original_flight(owner, frame);
    }
    binding.age_original_flights_for_test(age);
    binding.record_reinjected_flight(
        CarrierPathKey {
            underlay: UnderlayProtocol::Tcp,
            path_id: PathId(1),
        },
        &frames[0],
    );
    CreditFrontierFixture {
        binding,
        stream,
        sender: ServerResponseSenderService::new(SessionId(55), StreamId(55)),
        receivers,
        frames,
    }
}

fn credit_frontier_target(binding: &ResponseStreamBinding, id: u16) -> ResponseAcquisitionOutputId {
    binding
        .sender_path_targets(TrafficClass::Throughput, 4096)
        .iter()
        .find(|target| target.observation.key.path_id == PathId(id))
        .map(ResponseAcquisitionOutputId::from)
        .unwrap()
}

#[test]
fn prepared_credit_frontier_commits_covered_head_without_regranting_an_occupied_slot() {
    let mut fixture = credit_frontier_fixture(8192, Duration::from_secs(10));
    let identity = credit_frontier_target(&fixture.binding, 2);
    let mut candidate = fixture
        .sender
        .next_prepared_recovery(
            &fixture.binding,
            &fixture.stream,
            &AuthoritativeStreamAckSnapshot::default(),
            TrafficClass::Throughput,
            &fixture
                .binding
                .sender_path_targets(TrafficClass::Throughput, 4096),
            &[identity],
            Instant::now(),
        )
        .candidate
        .expect("mature covered credit frontier has a vacant target");
    assert_eq!(candidate.frame, fixture.frames[0]);
    assert!(candidate.authority.early_lane().is_none());
    assert!(
        fixture
            .binding
            .reinjection_suppression_deadline(&candidate.frame)
            .is_some()
    );
    let proof = std::mem::replace(&mut candidate.authority, ResponseCopyAuthority::Due);
    assert!(matches!(proof, ResponseCopyAuthority::CreditFrontier(_)));
    let before = fixture.sender.optional_reinjection.reinjected_bytes();
    let ready = fixture.receivers[2]
        .writer_ready_boundary(identity.path_instance_id)
        .unwrap();
    assert!(
        fixture
            .sender
            .commit_prepared_recovery(&fixture.binding, &fixture.stream, &candidate, ready, None)
            .is_err(),
        "normal Apply retains the global veto for this same covered frame"
    );
    assert!(ready.receipt().is_current());
    assert_eq!(
        fixture.sender.optional_reinjection.reinjected_bytes(),
        before
    );
    candidate.authority = proof;
    fixture
        .sender
        .commit_prepared_recovery(&fixture.binding, &fixture.stream, &candidate, ready, None)
        .unwrap();
    assert!(!ready.receipt().is_current());
    let ReliablePathCommand::SendFrame(sent) =
        try_recv_reliable_path_command(&mut fixture.receivers[2]).unwrap()
    else {
        panic!("actual repair command");
    };
    assert_eq!(sent, fixture.frames[0]);
    fixture.receivers[2].release_pending_command_bytes(
        crate::protocol::frame::reliable_path_frame_pacing_bytes(&sent),
    );
    assert_eq!(
        fixture.sender.optional_reinjection.reinjected_bytes() - before,
        4096
    );
    assert_eq!(fixture.stream.next_offset(), 8192);
    assert_eq!(fixture.stream.data_ack_frontier(), 0);
    assert_eq!(fixture.stream.reinjection_bytes(), 8192);
    let accepted = fixture.binding.accepted_reinjected_data_in_flight_bytes_at(
        ServerReinjectionOutputIdentity {
            key: identity.key,
            incarnation: identity.incarnation,
        },
    );
    assert_eq!(accepted, 4096);
    let ready = fixture.receivers[2]
        .writer_ready_boundary(identity.path_instance_id)
        .unwrap();
    assert!(
        fixture
            .sender
            .commit_prepared_recovery(&fixture.binding, &fixture.stream, &candidate, ready, None)
            .is_err()
    );
    assert!(ready.receipt().is_current());
    assert_eq!(
        fixture.sender.optional_reinjection.reinjected_bytes() - before,
        4096
    );
    assert!(try_recv_reliable_path_command(&mut fixture.receivers[2]).is_none());
}

#[test]
fn prepared_credit_frontier_revalidates_max_ack_and_exact_target_before_publication() {
    for changed in ["max", "ack", "target", "owner"] {
        let mut fixture = credit_frontier_fixture(8192, Duration::from_secs(10));
        let identity = credit_frontier_target(&fixture.binding, 2);
        let mut candidate = fixture
            .sender
            .next_prepared_recovery(
                &fixture.binding,
                &fixture.stream,
                &AuthoritativeStreamAckSnapshot::default(),
                TrafficClass::Throughput,
                &fixture
                    .binding
                    .sender_path_targets(TrafficClass::Throughput, 4096),
                &[identity],
                Instant::now(),
            )
            .candidate
            .unwrap();
        match changed {
            "max" => fixture.stream.update_max_offset(8193),
            "ack" => {
                let ranges = [OffsetRange {
                    start: 0,
                    end: 1024,
                }];
                fixture.stream.apply_ack(&ranges).unwrap();
                fixture.binding.release_normalized_acked_ranges(&ranges);
            }
            "target" => candidate.target.incarnation += 1,
            "owner" => {
                let ResponseCopyAuthority::CreditFrontier(proof) = &mut candidate.authority else {
                    panic!("expected a credit frontier");
                };
                proof.owner.incarnation += 1
            }
            _ => unreachable!(),
        }
        let before = fixture.sender.optional_reinjection.reinjected_bytes();
        let ready = fixture.receivers[2]
            .writer_ready_boundary(identity.path_instance_id)
            .unwrap();
        assert!(
            fixture
                .sender
                .commit_prepared_recovery(
                    &fixture.binding,
                    &fixture.stream,
                    &candidate,
                    ready,
                    None
                )
                .is_err(),
            "{changed}"
        );
        assert!(
            ready.receipt().is_current(),
            "refusal preserves Ready: {changed}"
        );
        assert_eq!(
            fixture.sender.optional_reinjection.reinjected_bytes(),
            before,
            "{changed}"
        );
        assert_eq!(
            fixture.binding.accepted_reinjected_data_in_flight_bytes_at(
                ServerReinjectionOutputIdentity {
                    key: identity.key,
                    incarnation: identity.incarnation
                }
            ),
            0,
            "{changed}"
        );
        assert!(try_recv_reliable_path_command(&mut fixture.receivers[2]).is_none());
    }
}

#[test]
fn prepared_credit_frontier_preserves_wake_and_later_mature_owner_recovery() {
    let young = credit_frontier_fixture(8192, Duration::ZERO);
    let identity = credit_frontier_target(&young.binding, 2);
    let now = Instant::now();
    let stopped = young.sender.next_prepared_recovery(
        &young.binding,
        &young.stream,
        &AuthoritativeStreamAckSnapshot::default(),
        TrafficClass::Throughput,
        &young
            .binding
            .sender_path_targets(TrafficClass::Throughput, 4096),
        &[identity],
        now,
    );
    assert!(stopped.candidate.is_none());
    let fallback = stopped
        .next_deadline
        .expect("the covered head's original fallback arms a wake");
    assert!(fallback > now);
    assert!(
        fallback
            < young
                .binding
                .reinjection_suppression_deadline(&young.frames[0])
                .unwrap(),
        "the slow copy's suppression is not the only wake"
    );

    for max_offset in [8192, 8193] {
        let mut fixture = credit_frontier_fixture(max_offset, Duration::from_secs(10));
        // With no new credit, this target already holds the head. With one byte
        // of credit, the exception is unavailable independently of staging U.
        let target = if max_offset == 8192 { 1 } else { 2 };
        let identity = credit_frontier_target(&fixture.binding, target);
        let candidate = fixture
            .sender
            .next_prepared_recovery(
                &fixture.binding,
                &fixture.stream,
                &AuthoritativeStreamAckSnapshot::default(),
                TrafficClass::Throughput,
                &fixture
                    .binding
                    .sender_path_targets(TrafficClass::Throughput, 4096),
                &[identity],
                Instant::now(),
            )
            .candidate
            .expect(
                "full recovery maturity opens later repair without a head ACK or stale transition",
            );
        assert_eq!(candidate.frame, fixture.frames[1]);
        assert!(candidate.authority.credit_frontier().is_none());
        let ready = fixture.receivers[target as usize]
            .writer_ready_boundary(identity.path_instance_id)
            .unwrap();
        fixture
            .sender
            .commit_prepared_recovery(&fixture.binding, &fixture.stream, &candidate, ready, None)
            .unwrap();
        let ReliablePathCommand::SendFrame(sent) =
            try_recv_reliable_path_command(&mut fixture.receivers[target as usize]).unwrap()
        else {
            panic!("normal later repair");
        };
        assert_eq!(sent, fixture.frames[1]);
    }
}

#[test]
fn prepared_unproven_later_recovery_obeys_exact_assignment_fallback() {
    // One spare byte disables exceptional credit-frontier rescue. The accepted
    // head stays outstanding throughout; only the later extent's clock advances.
    let fixture = credit_frontier_fixture(8193, Duration::ZERO);
    let lane = TrafficClass::Throughput;
    let targets = fixture.binding.sender_path_targets(lane, 4096);
    let identity = credit_frontier_target(&fixture.binding, 2);
    let (timing, _) = fixture
        .binding
        .observe_prepared_recovery_timing(
            OffsetRange {
                start: 4096,
                end: 8192,
            },
            |owner| {
                targets
                    .iter()
                    .find(|target| {
                        target.observation.key == owner.key
                            && target.observation.incarnation == owner.incarnation
                    })
                    .map(response_completion_snapshot)
            },
        )
        .unwrap();
    let before = fixture.sender.next_prepared_recovery(
        &fixture.binding,
        &fixture.stream,
        &AuthoritativeStreamAckSnapshot::default(),
        lane,
        &targets,
        &[identity],
        timing.fallback_at - Duration::from_nanos(1),
    );
    assert!(before.candidate.is_none());
    assert_eq!(before.next_deadline, Some(timing.fallback_at));
    let due = fixture
        .sender
        .next_prepared_recovery(
            &fixture.binding,
            &fixture.stream,
            &AuthoritativeStreamAckSnapshot::default(),
            lane,
            &targets,
            &[identity],
            timing.fallback_at,
        )
        .candidate
        .expect("the existing recovery epoch does not require stale membership");
    assert_eq!(due.frame, fixture.frames[1]);
    assert_eq!(fixture.stream.data_ack_frontier(), 0);
    assert!(
        targets
            .iter()
            .all(|target| !target.observation.stale_for_original_data)
    );
    assert_eq!(
        fixture.binding.accepted_reinjected_data_in_flight_bytes_at(
            ServerReinjectionOutputIdentity {
                key: identity.key,
                incarnation: identity.incarnation
            }
        ),
        0
    );
}

#[test]
fn prepared_recovery_keeps_suppression_deadline_without_debt_demand() {
    let fixture = credit_frontier_fixture(8192, Duration::from_secs(10));
    let lane = TrafficClass::Throughput;
    let targets = fixture.binding.sender_path_targets(lane, 4096);
    let identity = credit_frontier_target(&fixture.binding, 2);

    let now = Instant::now();
    let expected_deadline = fixture
        .binding
        .observe_prepared_copy_work(now, true)
        .next_deadline;
    let no_ready = fixture.sender.next_prepared_recovery(
        &fixture.binding,
        &fixture.stream,
        &AuthoritativeStreamAckSnapshot::default(),
        lane,
        &targets,
        &[],
        now,
    );
    assert!(no_ready.candidate.is_none());
    assert_eq!(no_ready.next_deadline, expected_deadline);

    // Keep the binding's retained physical copies while presenting an empty
    // logical send cache. Recovery has no source range, but the existing
    // suppression deadline remains part of the returned wake behavior.
    let empty_stream =
        ReliableSendStream::new_with_initial_max_offset(StreamId(55), MuxLimits::default(), 8192);
    let now = Instant::now();
    let expected_deadline = fixture
        .binding
        .observe_prepared_copy_work(now, true)
        .next_deadline;
    let no_retained_range = fixture.sender.next_prepared_recovery(
        &fixture.binding,
        &empty_stream,
        &AuthoritativeStreamAckSnapshot::default(),
        lane,
        &targets,
        &[identity],
        now,
    );
    assert!(no_retained_range.candidate.is_none());
    assert_eq!(no_retained_range.next_deadline, expected_deadline);
}

#[test]
fn prepared_recovery_pipelines_mature_live_owner_without_ack() {
    let lane = TrafficClass::Throughput;
    let limits = MuxLimits::default();
    let stream_id = StreamId(53);
    let owner = CarrierPathKey {
        underlay: UnderlayProtocol::Tcp,
        path_id: PathId(0),
    };
    let alternate = CarrierPathKey {
        underlay: UnderlayProtocol::Tcp,
        path_id: PathId(1),
    };
    let (owner_commands, _owner_receivers) = reliable_path_command_channels(8);
    let binding = ResponseStreamBinding::new_with_limits(
        SessionId(53),
        owner.underlay,
        owner.path_id,
        owner_commands,
        lane,
        limits,
    );
    let (commands, mut receivers) = reliable_path_command_channels(8);
    assert_eq!(
        binding.attach(alternate.underlay, alternate.path_id, commands, lane),
        ResponseStreamAttachOutcome::Attached
    );
    binding.set_output_product_model_for_test(owner, 5_000_000.0, 100.0);
    binding.set_output_product_model_for_test(alternate, 100_000_000.0, 10.0);
    let mut send_stream = ReliableSendStream::new(stream_id, limits);
    let first = send_stream.send_data(Bytes::from(vec![1; 4096])).unwrap();
    let second = send_stream.send_data(Bytes::from(vec![2; 4096])).unwrap();
    binding.record_original_flight(owner, &first);
    binding.record_original_flight(owner, &second);
    binding.age_original_flights_for_test(Duration::from_secs(10));
    let young = send_stream.send_data(Bytes::from(vec![3; 4096])).unwrap();
    binding.record_original_flight(owner, &young);
    let ack = AuthoritativeStreamAckSnapshot::default();
    let mut sender = ServerResponseSenderService::new(SessionId(53), stream_id);
    sender.enqueue_data_for_lane(Bytes::from_static(b"unassigned source"), lane);
    let source_bytes = sender.data_bytes();
    let retained_bytes = send_stream.reinjection_bytes();
    let original_end = send_stream.next_offset();
    let identity = binding
        .sender_path_targets(lane, 4096)
        .iter()
        .find(|target| target.observation.key == alternate)
        .map(ResponseAcquisitionOutputId::from)
        .unwrap();

    // Provisional Product intent is a barrier. It must not license selection
    // of the next range before the first has an accepted copy.
    sender.enqueue_critical_reinjection_frame_with_cause(
        first.clone(),
        RelaySendCause::TailReinjection,
    );
    assert!(
        sender
            .next_prepared_recovery(
                &binding,
                &send_stream,
                &ack,
                lane,
                &binding.sender_path_targets(lane, 4096),
                &[identity],
                Instant::now()
            )
            .candidate
            .is_none()
    );
    sender.queue.commit_front_reinjection().unwrap();
    let counted_before = sender.optional_reinjection.reinjected_bytes();

    for expected in [&first, &second] {
        let ready = receivers
            .writer_ready_boundary(identity.path_instance_id)
            .unwrap();
        let observation = sender.next_prepared_recovery(
            &binding,
            &send_stream,
            &ack,
            lane,
            &binding.sender_path_targets(lane, 4096),
            &[identity],
            Instant::now(),
        );
        let candidate = observation
            .candidate
            .expect("independently due next extent");
        assert_eq!(&candidate.frame, expected);
        assert_eq!(candidate.target.key, alternate);
        sender
            .commit_prepared_recovery(&binding, &send_stream, &candidate, ready, None)
            .expect("same Ready target receives normal carrier repair Apply");
        assert!(!ready.receipt().is_current());
        let ReliablePathCommand::SendFrame(sent) =
            try_recv_reliable_path_command(&mut receivers).unwrap()
        else {
            panic!("normal repair queue frame");
        };
        assert_eq!(&sent, expected);
        receivers.release_pending_command_bytes(
            crate::protocol::frame::reliable_path_frame_pacing_bytes(&sent),
        );
        assert_eq!(
            send_stream.data_ack_frontier(),
            0,
            "no Product ACK was applied"
        );
        assert_eq!(send_stream.reinjection_bytes(), retained_bytes);
        assert_eq!(send_stream.next_offset(), original_end);
        assert_eq!(sender.data_bytes(), source_bytes);
    }
    assert_eq!(
        sender.optional_reinjection.reinjected_bytes() - counted_before,
        8192
    );
    assert_eq!(
        binding.accepted_reinjected_data_in_flight_bytes_at(ServerReinjectionOutputIdentity {
            key: identity.key,
            incarnation: identity.incarnation
        }),
        8192
    );
    let observed_at = Instant::now();
    let stopped = sender.next_prepared_recovery(
        &binding,
        &send_stream,
        &ack,
        lane,
        &binding.sender_path_targets(lane, 4096),
        &[identity],
        observed_at,
    );
    assert!(
        stopped.candidate.is_none(),
        "accepted older copies do not age the young assignment"
    );
    assert!(
        stopped
            .next_deadline
            .is_some_and(|deadline| deadline > observed_at)
    );
    assert!(try_recv_reliable_path_command(&mut receivers).is_none());
}

#[test]
fn prepared_latency_completion_uses_one_copy_before_fallback_without_changing_throughput() {
    for lane in [TrafficClass::Latency, TrafficClass::Throughput] {
        let limits = MuxLimits::default();
        let stream_id = StreamId(54);
        let owner = CarrierPathKey {
            underlay: UnderlayProtocol::Tcp,
            path_id: PathId(0),
        };
        let alternate = CarrierPathKey {
            underlay: UnderlayProtocol::Tcp,
            path_id: PathId(1),
        };
        let (owner_commands, _owner_receivers) = reliable_path_command_channels(8);
        let binding = ResponseStreamBinding::new_with_limits(
            SessionId(54),
            owner.underlay,
            owner.path_id,
            owner_commands,
            lane,
            limits,
        );
        let (commands, mut receivers) = reliable_path_command_channels(8);
        binding.attach(
            alternate.underlay,
            alternate.path_id,
            commands.clone(),
            lane,
        );
        binding.set_output_product_model_for_test(owner, 5_000_000.0, 5_000.0);
        binding.set_output_product_model_for_test(alternate, 100_000_000.0, 10.0);
        let mut send_stream = ReliableSendStream::new(stream_id, limits);
        let original = send_stream.send_data(Bytes::from(vec![7; 4096])).unwrap();
        binding.record_original_flight(owner, &original);
        let ack = AuthoritativeStreamAckSnapshot::default();
        let mut sender = ServerResponseSenderService::new(SessionId(54), stream_id);
        let targets = binding.sender_path_targets(lane, 4096);
        let identity = targets
            .iter()
            .find(|target| target.observation.key == alternate)
            .map(ResponseAcquisitionOutputId::from)
            .unwrap();
        let now = Instant::now();
        let observation = sender.next_prepared_recovery(
            &binding,
            &send_stream,
            &ack,
            lane,
            &targets,
            &[identity],
            now,
        );
        if lane == TrafficClass::Throughput {
            assert!(observation.candidate.is_none());
            assert!(observation.next_deadline.is_some_and(|at| at > now));
            continue;
        }
        let candidate = observation
            .candidate
            .expect("Latency can spend an early completion copy");
        assert!(candidate.authority.early_lane() == Some(TrafficClass::Latency));
        assert_eq!(candidate.frame, original);
        assert!(
            binding
                .observe_prepared_recovery_timing(
                    OffsetRange {
                        start: 0,
                        end: 4096
                    },
                    |owner| targets
                        .iter()
                        .find(|t| t.observation.key == owner.key)
                        .map(response_completion_snapshot),
                )
                .unwrap()
                .0
                .fallback_at
                > now
        );
        let counted = sender.optional_reinjection.reinjected_bytes();
        let ready = receivers
            .writer_ready_boundary(identity.path_instance_id)
            .unwrap();
        // A later lane promotion invalidates the speculative proposal, without
        // consuming copy credit or preventing its valid retry.
        binding.set_lane(TrafficClass::Throughput);
        assert!(
            sender
                .commit_prepared_recovery(&binding, &send_stream, &candidate, ready, None)
                .is_err()
        );
        assert_eq!(sender.optional_reinjection.reinjected_bytes(), counted);
        assert_eq!(
            binding.uncopied_completion_prefix(OffsetRange {
                start: 0,
                end: 4096
            }),
            Some(OffsetRange {
                start: 0,
                end: 4096
            })
        );
        binding.set_lane(TrafficClass::Latency);
        sender
            .commit_prepared_recovery(&binding, &send_stream, &candidate, ready, None)
            .unwrap();
        assert!(!ready.receipt().is_current());
        assert_eq!(
            sender.optional_reinjection.reinjected_bytes() - counted,
            4096
        );
        assert_eq!(
            binding.uncopied_completion_prefix(OffsetRange {
                start: 0,
                end: 4096
            }),
            None
        );
        let ReliablePathCommand::SendFrame(copy) =
            try_recv_reliable_path_command(&mut receivers).unwrap()
        else {
            panic!("normal repair command");
        };
        assert_eq!(copy, original);
        assert_eq!(send_stream.next_offset(), 4096);
        assert_eq!(send_stream.data_ack_frontier(), 0);
        assert_eq!(send_stream.reinjection_bytes(), 4096);
        assert!(
            sender
                .commit_prepared_recovery(
                    &binding,
                    &send_stream,
                    &candidate,
                    receivers
                        .writer_ready_boundary(identity.path_instance_id)
                        .unwrap(),
                    None
                )
                .is_err()
        );
        // A copy accepted elsewhere after a proposal spends early authority
        // even when it is now expired and detached. Its old slot is not the
        // rejection reason for this otherwise fresh third output.
        binding.age_reinjected_flights_for_test(Duration::from_secs(10));
        binding.detach(alternate, &commands);
        let third = CarrierPathKey {
            underlay: UnderlayProtocol::Tcp,
            path_id: PathId(2),
        };
        let (third_commands, mut third_receivers) = reliable_path_command_channels(8);
        binding.attach(third.underlay, third.path_id, third_commands, lane);
        binding.set_output_product_model_for_test(third, 100_000_000.0, 10.0);
        let third_target = binding
            .sender_path_targets(lane, 4096)
            .into_iter()
            .find(|t| t.observation.key == third)
            .unwrap();
        let stale_proposal = ResponsePreparedRecoveryCandidate {
            authority: ResponseCopyAuthority::LatencyCompletion,
            frame: original.clone(),
            lane,
            target: ResponseDispatchTarget::from(&third_target),
            cause: RelaySendCause::response_completion_tail_reinjection(
                ServerReinjectionOutputIdentity {
                    key: third,
                    incarnation: third_target.observation.incarnation,
                },
                response_completion_snapshot(&third_target),
            ),
        };
        assert!(
            binding
                .reinjection_suppression_deadline(&original)
                .is_none()
        );
        let third_ready = third_receivers
            .writer_ready_boundary(third_target.observation.path_instance_id)
            .unwrap();
        assert!(
            sender
                .commit_prepared_recovery(
                    &binding,
                    &send_stream,
                    &stale_proposal,
                    third_ready,
                    None
                )
                .is_err()
        );
        assert!(
            third_ready.receipt().is_current(),
            "raw-copy refusal must preserve idle authority"
        );
        assert!(try_recv_reliable_path_command(&mut third_receivers).is_none());
        assert_eq!(
            sender.optional_reinjection.reinjected_bytes() - counted,
            4096
        );
    }
}
