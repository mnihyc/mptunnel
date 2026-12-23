use super::{
    ReliablePathCommand, recv_reliable_path_command, recv_reliable_path_command_during_drain,
    reliable_path_command_channels, reliable_path_command_pending_bytes,
    reliable_path_effective_frame_lane, reliable_path_frame_uses_priority_queue,
    try_recv_reliable_path_command,
};
use crate::protocol::{
    DatagramFlowId, Frame, PathId, PathUsage, ResetReason, StreamDemandHint, StreamId, TargetAddr,
};
use crate::scheduler::TrafficClass;
use bytes::Bytes;

#[tokio::test]
async fn tcp_peer_service_publication_wakes_before_poll_and_fences_incarnations() {
    let (commands, receiver) = reliable_path_command_channels(1);
    let old = crate::model::path::CarrierPathInstanceId::from_raw(8101);
    let successor = crate::model::path::CarrierPathInstanceId::from_raw(8102);
    let sample = crate::runtime::path::tcp::peer_service::TcpPeerServiceSnapshot {
        rate_bps: 100_000_000.0,
        outstanding_bytes: 524_288,
        app_limited: false,
        sustained: true,
        rate_observed_at: std::time::Instant::now(),
    };
    let mut changes = commands.tcp_peer_service_changes();
    receiver.publish_tcp_peer_service(old, Some(sample), Default::default());
    assert!(
        futures::poll!(Box::pin(changes.changed())).is_ready(),
        "publication before first poll is retained"
    );
    assert_eq!(commands.tcp_peer_service(old), Some(sample));
    assert_eq!(commands.tcp_peer_service(successor), None);
    receiver.publish_tcp_peer_service(old, Some(sample), Default::default());
    assert!(
        !changes.has_changed().unwrap(),
        "unchanged snapshots must not create work"
    );
    commands.publish_tcp_peer_service(successor, Some(sample), Default::default());
    assert!(futures::poll!(Box::pin(changes.changed())).is_ready());
    assert_eq!(commands.tcp_peer_service(old), None);
    assert_eq!(commands.tcp_peer_service(successor), Some(sample));
    let drained = crate::runtime::path::tcp::peer_service::TcpPeerServiceSnapshot {
        outstanding_bytes: 0,
        ..sample
    };
    commands.publish_tcp_peer_service(successor, Some(drained), Default::default());
    assert!(
        futures::poll!(Box::pin(changes.changed())).is_ready(),
        "receipt changes are an independent wake authority"
    );
}

fn push_test_prepared_wait(
    receivers: &mut super::ReliablePathCommandReceivers,
    wait: super::PreparedOriginalWait,
) {
    receivers
        .deferred_prepared
        .push(super::CooperativePreparedWait(wait));
}

#[tokio::test]
async fn ready_control_precedes_prepared_maintenance_in_each_receive_path() {
    for receive_kind in 0..3 {
        let (commands, mut receivers) = reliable_path_command_channels(1);
        push_test_prepared_wait(
            &mut receivers,
            Box::pin(std::future::poll_fn(|_| -> std::task::Poll<()> {
                panic!("ready control must precede metadata polling");
            })),
        );
        commands
            .send_control(ReliablePathCommand::CloseStream(StreamId(800)))
            .await
            .unwrap();
        let command = match receive_kind {
            0 => recv_reliable_path_command(&mut receivers).await,
            1 => try_recv_reliable_path_command(&mut receivers),
            _ => super::try_recv_reliable_path_priority_command(&mut receivers),
        };
        assert!(matches!(
            command,
            Some(ReliablePathCommand::CloseStream(StreamId(800)))
        ));
    }
}

#[tokio::test]
async fn ready_control_receive_cooperates_before_draining_a_large_cohort() {
    // Spawn: the Runtime::block_on root future need not have a task budget.
    tokio::spawn(async {
        const COMMANDS: usize = 4096;
        let (commands, mut receivers) = reliable_path_command_channels(COMMANDS);
        for index in 0..COMMANDS {
            assert!(
                commands
                    .control
                    .try_send(super::QueuedReliablePathCommand::new(
                        ReliablePathCommand::CloseStream(StreamId(900 + index as u64)),
                        0,
                        commands.metrics.clone(),
                        None,
                    ))
                    .is_ok()
            );
        }
        let consumed = std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let observed = consumed.clone();
        let drain = async {
            for _ in 0..COMMANDS {
                assert!(matches!(
                    recv_reliable_path_command(&mut receivers).await,
                    Some(ReliablePathCommand::CloseStream(_))
                ));
                consumed.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            }
        };
        tokio::pin!(drain);
        assert!(futures::poll!(&mut drain).is_pending());
        let first_turn = observed.load(std::sync::atomic::Ordering::Relaxed);
        assert!(first_turn > 0 && first_turn < COMMANDS);
        drain.await;
        assert_eq!(
            observed.load(std::sync::atomic::Ordering::Relaxed),
            COMMANDS
        );
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn prepared_pending_polls_spend_budget_and_rearm_after_noop_poll() {
    tokio::time::timeout(
        std::time::Duration::from_secs(3),
        tokio::spawn(async {
            const WAITS: usize = 4096;
            let (commands, mut receivers) = reliable_path_command_channels(1);
            let receipt = receivers
                .writer_ready_boundary(crate::model::path::CarrierPathInstanceId::from_raw(801))
                .unwrap()
                .receipt();
            let polls = std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0));
            for _ in 0..WAITS {
                let polls = polls.clone();
                push_test_prepared_wait(
                    &mut receivers,
                    Box::pin(std::future::poll_fn(move |_| {
                        polls.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                        std::task::Poll::Pending
                    })),
                );
            }
            super::poll_ready_prepared_waits(&mut receivers);
            let first_turn = polls.load(std::sync::atomic::Ordering::Relaxed);
            assert!(first_turn > 0 && first_turn < WAITS);
            assert!(
                receipt.is_current(),
                "maintenance retains exact idle authority"
            );

            // No child publishes a readiness event. Continuation must come from
            // the exhausted cooperative polls, now using the real task waker.
            std::future::poll_fn(|cx| {
                let _ = super::poll_prepared_waits(
                    &mut receivers.prepared_waits,
                    &mut receivers.deferred_prepared,
                    super::PreparedWaitLimit::Unlimited,
                    cx,
                );
                if polls.load(std::sync::atomic::Ordering::Relaxed) == WAITS {
                    std::task::Poll::Ready(())
                } else {
                    std::task::Poll::Pending
                }
            })
            .await;
            assert_eq!(commands.writer_boundary().snapshot(), Some(receipt.clone()));
            receivers.close_for_path_drain();
            assert!(!receipt.is_current());
            assert!(receivers.deferred_prepared.is_empty());
        }),
    )
    .await
    .expect("real waker must resume waits after synchronous maintenance")
    .unwrap();
}

#[tokio::test]
async fn queued_data_is_served_after_metadata_exhausts_the_task_budget() {
    tokio::spawn(async {
        const WAITS: usize = 4096;
        let (commands, mut receivers) = reliable_path_command_channels(1);
        let polls = std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0));
        for _ in 0..WAITS {
            let polls = polls.clone();
            push_test_prepared_wait(
                &mut receivers,
                Box::pin(std::future::poll_fn(move |_| {
                    polls.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                    std::task::Poll::Ready(())
                })),
            );
        }
        commands
            .try_enqueue_admitted_frame(stream_data_frame(802, 64), TrafficClass::Throughput)
            .unwrap();
        let receive = recv_reliable_path_command(&mut receivers);
        tokio::pin!(receive);
        let result = futures::poll!(&mut receive);
        assert!(matches!(
            result,
            std::task::Poll::Ready(Some(ReliablePathCommand::SendFrame(Frame::StreamData {
                stream_id: StreamId(802),
                ..
            })))
        ));
        let polled = polls.load(std::sync::atomic::Ordering::Relaxed);
        assert!(polled > 0 && polled < WAITS);
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn prepared_admissions_do_not_spend_a_turn_before_existing_waits() {
    tokio::spawn(async {
        let (commands, mut receivers) = reliable_path_command_channels(1);
        let completed = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
        let observed = completed.clone();
        push_test_prepared_wait(
            &mut receivers,
            Box::pin(async move {
                completed.store(true, std::sync::atomic::Ordering::Relaxed);
            }),
        );
        for _ in 0..4096 {
            assert!(
                commands
                    .prepared_waits
                    .send(Box::pin(std::future::pending()))
                    .is_ok()
            );
        }
        super::poll_ready_prepared_waits(&mut receivers);
        assert!(observed.load(std::sync::atomic::Ordering::Relaxed));
        assert!(!receivers.prepared_waits.is_empty());
    })
    .await
    .unwrap();
}

fn stream_data_frame(stream_id: u64, bytes: usize) -> Frame {
    Frame::StreamData {
        stream_id: StreamId(stream_id),
        offset: 0,
        payload: Bytes::from(vec![0; bytes]),
    }
}

#[tokio::test]
async fn repair_split_follows_each_admission_class_across_an_open_stream() {
    let classes = [
        TrafficClass::Latency,
        TrafficClass::Throughput,
        TrafficClass::Latency,
    ];
    let (commands, mut ordinary) = reliable_path_command_channels(classes.len());
    let mut repair = ordinary.take_repair_receiver(StreamId(1));
    // Both changes are pending before the reader takes its first turn.
    // Looking up the current connection class at dequeue would be wrong.
    for class in classes {
        commands
            .try_enqueue_reinjection_frame(stream_data_frame(1, 64), class)
            .unwrap();
    }
    for class in classes {
        let work = repair.recv().await.unwrap().unwrap();
        assert_eq!(work.class, class);
    }
    assert_eq!(commands.metrics.pending_bytes(), 0);
    assert_eq!(commands.metrics.writer_pending_bytes(), 0);
}

#[tokio::test]
async fn repair_split_keeps_existing_capacity_and_cancellation_charges() {
    let (commands, mut ordinary) = reliable_path_command_channels(1);
    let mut repair = ordinary.take_repair_receiver(StreamId(1));
    commands
        .try_enqueue_reinjection_frame(stream_data_frame(1, 64), TrafficClass::Throughput)
        .unwrap();
    assert!(
        commands
            .try_reserve_reinjection_frame(stream_data_frame(1, 64), TrafficClass::Throughput)
            .is_err()
    );
    assert!(try_recv_reliable_path_command(&mut ordinary).is_none());
    let mut slot = Box::pin(commands.capacity_notify().notified_owned());
    slot.as_mut().enable();
    let work = repair.recv().await.unwrap().unwrap();
    assert!(
        futures::poll!(slot.as_mut()).is_ready(),
        "the separate QUIC writer is still holding the work when the slot becomes available"
    );
    assert_eq!(work.frame(), &stream_data_frame(1, 64));
    assert_eq!(commands.metrics.pending_bytes(), 64);
    assert_eq!(commands.metrics.writer_pending_bytes(), 64);
    let reserved = commands
        .try_reserve_reinjection_frame(stream_data_frame(1, 32), TrafficClass::Throughput)
        .unwrap();
    drop(ordinary);
    reserved.commit();
    assert!(repair.recv().await.unwrap().is_none());
    drop(repair);
    assert_eq!(
        commands.metrics.pending_bytes(),
        64,
        "in-flight work retains its own charge"
    );
    drop(work);
    assert_eq!(commands.metrics.pending_bytes(), 0);
    assert_eq!(commands.metrics.writer_pending_bytes(), 0);
}

#[tokio::test]
async fn repair_split_close_wakes_receiver_and_rejects_wrong_attachment() {
    let (commands, mut ordinary) = reliable_path_command_channels(2);
    let mut repair = ordinary.take_repair_receiver(StreamId(1));
    commands
        .try_enqueue_reinjection_frame(stream_data_frame(2, 32), TrafficClass::Throughput)
        .unwrap();
    assert!(repair.recv().await.is_err());
    assert_eq!(commands.metrics.pending_bytes(), 0);
    let blocked = repair.recv();
    tokio::pin!(blocked);
    assert!(futures::poll!(&mut blocked).is_pending());
    commands
        .send_control(ReliablePathCommand::CloseStream(StreamId(1)))
        .await
        .unwrap();
    let close = recv_reliable_path_command(&mut ordinary).await.unwrap();
    ordinary.release_pending_command_bytes(reliable_path_command_pending_bytes(&close));
    assert!(blocked.await.unwrap().is_none());
}

fn datagram_data_frame(datagram_id: u64, bytes: usize) -> Frame {
    datagram_data_frame_for_flow(1, datagram_id, bytes)
}

fn datagram_data_frame_for_flow(flow_id: u64, datagram_id: u64, bytes: usize) -> Frame {
    Frame::DatagramData {
        flow_id: DatagramFlowId(flow_id),
        datagram_id: crate::protocol::DatagramId(datagram_id),
        ttl_ms: 1_000,
        payload: Bytes::from(vec![0; bytes]),
    }
}

#[test]
fn ordered_writer_flow_load_tracks_lane_changes_and_lifetime() {
    let (commands, _receivers) = reliable_path_command_channels(1);
    assert_eq!(commands.active_flow_counts(), (0, 0));

    let throughput = commands.register_inactive_flow(TrafficClass::Throughput);
    throughput.activate();
    let latency = commands.register_inactive_flow(TrafficClass::Latency);
    latency.activate();
    assert_eq!(commands.active_flow_counts(), (2, 1));

    throughput.set_lane(TrafficClass::Latency);
    assert_eq!(commands.active_flow_counts(), (2, 2));

    latency.deactivate();
    assert_eq!(commands.active_flow_counts(), (1, 1));
    drop(latency);
    assert_eq!(commands.active_flow_counts(), (1, 1));

    drop(throughput);
    assert_eq!(commands.active_flow_counts(), (0, 0));
}

#[test]
fn inactive_writer_flow_retains_lane_and_counts_only_while_demanding_service() {
    let (commands, _receivers) = reliable_path_command_channels(1);
    let registration = commands.register_inactive_flow(TrafficClass::Throughput);
    assert!(!registration.is_active());
    assert_eq!(commands.active_flow_counts(), (0, 0));

    registration.set_lane(TrafficClass::Latency);
    assert_eq!(commands.active_flow_counts(), (0, 0));
    registration.activate();
    registration.activate();
    assert!(registration.is_active());
    assert_eq!(commands.active_flow_counts(), (1, 1));

    registration.set_lane(TrafficClass::Throughput);
    assert_eq!(commands.active_flow_counts(), (1, 0));
    registration.deactivate();
    registration.deactivate();
    assert_eq!(commands.active_flow_counts(), (0, 0));

    registration.set_lane(TrafficClass::Latency);
    registration.activate();
    assert_eq!(commands.active_flow_counts(), (1, 1));
    drop(registration);
    assert_eq!(commands.active_flow_counts(), (0, 0));
}

#[test]
fn writer_flow_lane_and_demand_transitions_are_concurrency_exact() {
    let (commands, _receivers) = reliable_path_command_channels(1);
    for _ in 0..64 {
        let registration = commands.register_inactive_flow(TrafficClass::Throughput);
        let start = std::sync::Arc::new(std::sync::Barrier::new(2));
        std::thread::scope(|scope| {
            let activate = registration.clone();
            let activate_start = start.clone();
            scope.spawn(move || {
                activate_start.wait();
                activate.activate();
            });
            let change_lane = registration.clone();
            scope.spawn(move || {
                start.wait();
                change_lane.set_lane(TrafficClass::Latency);
            });
        });
        assert_eq!(
            commands.active_flow_counts(),
            (1, 1),
            "activation and lane publication linearize to one exact latency flow"
        );

        let start = std::sync::Arc::new(std::sync::Barrier::new(2));
        std::thread::scope(|scope| {
            let deactivate = registration.clone();
            let deactivate_start = start.clone();
            scope.spawn(move || {
                deactivate_start.wait();
                deactivate.deactivate();
            });
            let change_lane = registration.clone();
            scope.spawn(move || {
                start.wait();
                change_lane.set_lane(TrafficClass::Throughput);
            });
        });
        assert_eq!(
            commands.active_flow_counts(),
            (0, 0),
            "deactivation releases the lane that owns the packed count without underflow"
        );
    }
}

#[tokio::test]
async fn path_drain_closes_admission_and_waits_for_preexisting_reservations() {
    let (commands, mut receivers) = reliable_path_command_channels(1);
    let reservation = commands
        .try_reserve_admitted_frame(stream_data_frame(1, 1024), TrafficClass::Throughput)
        .expect("pre-drain data reservation");

    commands.begin_path_drain();
    assert!(!commands.product_admission_active());
    assert!(matches!(
        commands.try_reserve_admitted_frame(stream_data_frame(2, 1024), TrafficClass::Throughput),
        Err(crate::runtime::error::RuntimeError::ReliablePathSessionClosed)
    ));
    commands
        .try_enqueue_admitted_frame(
            Frame::StreamAck {
                stream_id: StreamId(1),
                scope_start: None,
                ranges: Vec::new(),
            },
            TrafficClass::Control,
        )
        .expect("crossing settlement control remains ordered after the application fence");
    receivers.close_for_path_drain();
    assert!(commands.is_closed(), "path drain stops all queue admission");
    assert!(
        !commands.is_terminal(),
        "closed drain admission is not unexpected carrier failure"
    );
    let mut draining = Box::pin(recv_reliable_path_command_during_drain(&mut receivers));
    let control = draining
        .as_mut()
        .await
        .expect("crossing settlement control is preserved");
    drop(draining);
    assert!(matches!(
        control,
        ReliablePathCommand::SendFrame(Frame::StreamAck {
            stream_id: StreamId(1),
            ..
        })
    ));
    receivers.release_pending_command_bytes(reliable_path_command_pending_bytes(&control));

    let mut draining = Box::pin(recv_reliable_path_command_during_drain(&mut receivers));
    tokio::select! {
        biased;
        _ = draining.as_mut() => panic!("outstanding reservation ended path drain early"),
        _ = std::future::ready(()) => {}
    }

    reservation.commit();
    let command = draining.await.expect("pre-drain reservation is preserved");
    assert!(matches!(
        &command,
        ReliablePathCommand::SendFrame(Frame::StreamData {
            stream_id: StreamId(1),
            ..
        })
    ));
    receivers.release_pending_command_bytes(reliable_path_command_pending_bytes(&command));
    assert!(
        recv_reliable_path_command_during_drain(&mut receivers)
            .await
            .is_none(),
        "terminal drain follows every accepted queue reservation"
    );
    assert!(receivers.finish_planned_path_retirement());
    assert!(commands.is_terminal());
    assert!(commands.is_planned_retirement());
}

#[tokio::test]
async fn path_drain_retains_exact_requalification_ack_recovery_control() {
    let (commands, mut receivers) = reliable_path_command_channels(2);
    commands.begin_path_drain();

    let ack = Frame::StreamRequalifyAck {
        stream_id: StreamId(3),
        probe_id: 7,
        offset: 4096,
        payload_bytes: 1024,
    };
    commands
        .try_enqueue_admitted_frame(ack.clone(), TrafficClass::Control)
        .expect(
            "carrier drain rejects new Product placement but retains recovery and ordered-control processing",
        );

    receivers.close_for_path_drain();
    assert!(matches!(
        recv_reliable_path_command_during_drain(&mut receivers).await,
        Some(ReliablePathCommand::SendFrame(frame)) if frame == ack
    ));
}

#[test]
fn failed_path_terminal_rejects_new_unbounded_retirement_handoffs() {
    let (commands, mut receivers) = reliable_path_command_channels(4);
    commands.terminate_failed_path();

    assert!(matches!(
        commands.retire_accepted_stream(StreamId(31)),
        Err(crate::runtime::error::RuntimeError::ReliablePathSessionClosed)
    ));
    assert!(matches!(
        commands.reset_accepted_stream(StreamId(32), ResetReason::Refused),
        Err(crate::runtime::error::RuntimeError::ReliablePathSessionClosed)
    ));
    assert!(matches!(
        commands.retire_datagram_attachment(33),
        Err(crate::runtime::error::RuntimeError::ReliablePathSessionClosed)
    ));
    assert!(matches!(
        commands.retire_server_datagram_flow(DatagramFlowId(34)),
        Err(crate::runtime::error::RuntimeError::ReliablePathSessionClosed)
    ));
    assert!(
        try_recv_reliable_path_command(&mut receivers).is_none(),
        "a terminal carrier cannot report ownership transfer to an unserviceable retirement lane",
    );
}

#[tokio::test]
async fn planned_drain_retains_unbounded_retirement_handoff() {
    let (commands, mut receivers) = reliable_path_command_channels(4);
    let stream_id = StreamId(35);
    commands.begin_path_drain();
    commands
        .retire_accepted_stream(stream_id)
        .expect("planned drain retains queue-independent settlement handoff");

    receivers.close_for_path_drain();
    assert!(matches!(
        recv_reliable_path_command_during_drain(&mut receivers).await,
        Some(ReliablePathCommand::SendFrame(Frame::StreamDetach {
            stream_id: detached,
        })) if detached == stream_id
    ));
    assert!(matches!(
        recv_reliable_path_command_during_drain(&mut receivers).await,
        Some(ReliablePathCommand::CloseStream(closed)) if closed == stream_id
    ));
    assert!(
        recv_reliable_path_command_during_drain(&mut receivers)
            .await
            .is_none()
    );
}

#[tokio::test]
async fn failed_path_termination_fences_admission_and_signals_terminal() {
    let (commands, receivers) = reliable_path_command_channels(1);
    let signal = receivers.path_drain_signal();

    commands.terminate_failed_path();
    signal.wait().await;

    assert!(signal.is_terminal());
    assert_eq!(
        signal.drain_started_at(),
        None,
        "native failure does not manufacture a planned-drain budget"
    );
    commands.begin_path_drain();
    assert_eq!(
        signal.drain_started_at(),
        None,
        "a late drain request cannot relabel terminal failure as planned retirement"
    );
    assert!(matches!(
        commands.try_reserve_admitted_frame(stream_data_frame(1, 1024), TrafficClass::Throughput),
        Err(crate::runtime::error::RuntimeError::ReliablePathSessionClosed)
    ));
}

#[tokio::test]
async fn terminal_failure_releases_a_full_non_product_control_waiter() {
    let (commands, _receivers) = reliable_path_command_channels(1);
    commands
        .send_control(ReliablePathCommand::SendFrame(Frame::Ping { nonce: 1 }))
        .await
        .expect("fill bounded control queue");

    let mut waiting =
        Box::pin(commands.send_control(ReliablePathCommand::SendFrame(Frame::Pong { nonce: 2 })));
    tokio::select! {
        biased;
        result = waiting.as_mut() => panic!("full control queue accepted waiter early: {result:?}"),
        () = std::future::ready(()) => {}
    }

    commands.terminate_failed_path();
    tokio::select! {
        biased;
        result = waiting.as_mut() => assert!(
            result.is_err(),
            "known-terminal control admission unexpectedly succeeded",
        ),
        () = std::future::ready(()) => {
            panic!("known-terminal control waiter remained parked on queue capacity")
        }
    }
}

#[tokio::test(start_paused = true)]
async fn path_drain_deadline_starts_at_request_boundary_and_never_restarts() {
    let (commands, receivers) = reliable_path_command_channels(1);
    let signal = receivers.path_drain_signal();
    let retention = std::time::Duration::from_secs(10);
    let requested_at = tokio::time::Instant::now();

    commands.begin_path_drain();
    assert_eq!(signal.drain_started_at(), Some(requested_at));
    assert_eq!(
        signal.drain_deadline(retention),
        Some(requested_at + retention)
    );

    let deadline = signal.wait_for_drain_deadline(retention);
    tokio::pin!(deadline);
    tokio::select! {
        biased;
        () = &mut deadline => panic!("drain expired at its request boundary"),
        () = std::future::ready(()) => {}
    }

    tokio::time::advance(std::time::Duration::from_secs(4)).await;
    commands.begin_path_drain();
    assert_eq!(
        signal.drain_deadline(retention),
        Some(requested_at + retention),
        "duplicate drain request extended the absolute retention ceiling"
    );

    tokio::time::advance(std::time::Duration::from_millis(5_999)).await;
    tokio::select! {
        biased;
        () = &mut deadline => panic!("drain expired before its absolute ceiling"),
        () = std::future::ready(()) => {}
    }
    tokio::time::advance(std::time::Duration::from_millis(1)).await;
    deadline.await;
}

#[test]
fn control_and_ack_frames_never_use_throughput_lane() {
    let priority_frames = [
        (
            Frame::OpenStream {
                stream_id: StreamId(1),
                target: TargetAddr::Domain {
                    host: "example.test".to_string(),
                    port: 443,
                },
                demand: StreamDemandHint::throughput(),
                return_plan: Default::default(),
            },
            TrafficClass::Control,
        ),
        (
            Frame::PathStatus {
                path_id: PathId(1),
                sequence: 4,
                usage: PathUsage::Backup,
            },
            TrafficClass::Control,
        ),
        (
            Frame::StreamAck {
                stream_id: StreamId(1),
                scope_start: None,
                ranges: vec![],
            },
            TrafficClass::Control,
        ),
        (
            Frame::StreamMaxData {
                stream_id: StreamId(1),
                max_offset: 1024,
            },
            TrafficClass::Control,
        ),
        (
            Frame::StreamFin {
                stream_id: StreamId(1),
                final_offset: 64,
            },
            TrafficClass::Control,
        ),
        (
            Frame::StreamReset {
                stream_id: StreamId(1),
                reason: ResetReason::RemoteClosed,
            },
            TrafficClass::Control,
        ),
        (
            Frame::StreamDetach {
                stream_id: StreamId(1),
            },
            TrafficClass::Control,
        ),
        (
            Frame::DatagramFeedback {
                flow_id: DatagramFlowId(1),
                received: vec![],
            },
            TrafficClass::RealtimeDatagram,
        ),
        (
            Frame::DatagramClose {
                flow_id: DatagramFlowId(1),
            },
            TrafficClass::Control,
        ),
    ];

    for (frame, expected_lane) in priority_frames {
        let effective_lane = reliable_path_effective_frame_lane(&frame, TrafficClass::Throughput);
        assert_eq!(effective_lane, expected_lane);
        assert!(reliable_path_frame_uses_priority_queue(effective_lane));
    }
}

#[tokio::test]
async fn terminal_reset_and_close_uses_one_ordered_queue_item() {
    let stream_id = StreamId(2);
    let (commands, mut receivers) = reliable_path_command_channels(1);
    commands
        .try_enqueue_admitted_frame(
            Frame::StreamData {
                stream_id,
                offset: 0,
                payload: Bytes::from_static(b"bulk"),
            },
            TrafficClass::Throughput,
        )
        .expect("fill ordered data queue");

    let (terminal_result, first) = tokio::join!(
        commands.send_stream_ordered_reset_and_close(
            stream_id,
            ResetReason::Refused,
            TrafficClass::Throughput,
        ),
        recv_reliable_path_command(&mut receivers),
    );
    assert!(
        terminal_result.is_ok(),
        "queue terminal transaction after prior data"
    );
    let first = first.expect("prior ordered data");
    assert!(matches!(
        &first,
        ReliablePathCommand::SendFrame(Frame::StreamData {
            stream_id: data_stream_id,
            ..
        }) if *data_stream_id == stream_id
    ));
    receivers.release_pending_command_bytes(reliable_path_command_pending_bytes(&first));

    let terminal = recv_reliable_path_command(&mut receivers)
        .await
        .expect("single terminal transaction");
    assert!(matches!(
        &terminal,
        ReliablePathCommand::ResetAndCloseStream {
            stream_id: reset_stream_id,
            reason: ResetReason::Refused,
        } if *reset_stream_id == stream_id
    ));
    assert_eq!(
        commands.pending_bytes(),
        u64::try_from(reliable_path_command_pending_bytes(&terminal))
            .expect("terminal pacing debt fits queue metrics")
    );
    receivers.release_pending_command_bytes(reliable_path_command_pending_bytes(&terminal));
    assert_eq!(commands.pending_bytes(), 0);
    assert!(try_recv_reliable_path_command(&mut receivers).is_none());
}

#[tokio::test]
async fn control_close_discards_stale_stream_data_and_releases_queue_bytes() {
    let closed_stream = StreamId(20);
    let live_stream = StreamId(21);
    let (commands, mut receivers) = reliable_path_command_channels(4);

    commands
        .try_reserve_admitted_frame(
            stream_data_frame(closed_stream.0, 64 * 1024),
            TrafficClass::Throughput,
        )
        .expect("reserve data that becomes stale")
        .commit();
    commands
        .try_enqueue_stream_ordered_frame(
            stream_data_frame(live_stream.0, 64 * 1024),
            TrafficClass::Throughput,
        )
        .expect("queue live sibling data");
    commands
        .send_control(ReliablePathCommand::CloseStream(closed_stream))
        .await
        .expect("queue preempting close");
    assert!(matches!(
        recv_reliable_path_command(&mut receivers).await,
        Some(ReliablePathCommand::CloseStream(stream_id)) if stream_id == closed_stream
    ));

    let live = recv_reliable_path_command(&mut receivers)
        .await
        .expect("stale data is skipped in front of live sibling data");
    assert!(matches!(
        &live,
        ReliablePathCommand::SendFrame(Frame::StreamData { stream_id, .. })
            if *stream_id == live_stream
    ));
    assert_eq!(
        commands.pending_bytes(),
        reliable_path_command_pending_bytes(&live) as u64,
        "discarding stale data must return its queue byte charge"
    );
    receivers.release_pending_command_bytes(reliable_path_command_pending_bytes(&live));
    assert_eq!(commands.pending_bytes(), 0);
}

#[tokio::test]
async fn attachment_retirement_allows_reopen_and_keeps_old_work_fenced() {
    let queue = 4;
    let stream_id = StreamId(22);
    let (carrier, mut receivers) = reliable_path_command_channels(queue);
    let old = carrier.for_new_attachment(stream_id);
    old.try_enqueue_admitted_frame(stream_data_frame(22, 64), TrafficClass::Throughput)
        .unwrap();
    let crossing = old
        .try_reserve_admitted_frame(stream_data_frame(22, 32), TrafficClass::Throughput)
        .unwrap();
    old.retire_accepted_stream(stream_id).unwrap();
    assert_attachment_retirement(&mut receivers, stream_id);

    let fresh = carrier.for_new_attachment(stream_id);
    let (open, _response) = attachment_test_open(&fresh, stream_id);
    fresh.send_control(open).await.unwrap();
    assert!(
        matches!(
            try_recv_reliable_path_command(&mut receivers),
            Some(ReliablePathCommand::OpenStream { stream_id: id, .. }) if id == stream_id
        ),
        "attachment retirement must not make a legal same-ID OPEN terminal"
    );

    // A reservation can outlive more unrelated retirements than all queue lanes
    // can hold. A bounded recent-token cache cannot protect this old work.
    for id in 100..100 + queue * super::reliable_path_writer_lane_count() + 2 {
        let id = StreamId(id as u64);
        let other = carrier.for_new_attachment(id);
        other.retire_accepted_stream(id).unwrap();
        assert_attachment_retirement(&mut receivers, id);
    }
    crossing.commit();
    fresh
        .try_enqueue_admitted_frame(stream_data_frame(22, 16), TrafficClass::Throughput)
        .unwrap();
    let frame = try_recv_reliable_path_command(&mut receivers).expect("fresh data survives");
    assert!(
        matches!(&frame, ReliablePathCommand::SendFrame(Frame::StreamData { payload, .. }) if payload.len() == 16)
    );
    receivers.release_pending_command_bytes(reliable_path_command_pending_bytes(&frame));
    assert_eq!(
        carrier.pending_bytes(),
        0,
        "both old queue charges are released"
    );

    old.retire_accepted_stream(stream_id).unwrap();
    fresh
        .try_enqueue_admitted_frame(stream_data_frame(22, 8), TrafficClass::Throughput)
        .unwrap();
    let frame =
        try_recv_reliable_path_command(&mut receivers).expect("late old retirement is idempotent");
    assert!(
        matches!(&frame, ReliablePathCommand::SendFrame(Frame::StreamData { payload, .. }) if payload.len() == 8)
    );
    receivers.release_pending_command_bytes(reliable_path_command_pending_bytes(&frame));
    assert_eq!(carrier.pending_bytes(), 0);

    // Logical completion still wins, including when reported by a retired owner.
    old.send_stream_ordered_close(stream_id, TrafficClass::Throughput)
        .await
        .unwrap();
    assert!(
        matches!(try_recv_reliable_path_command(&mut receivers), Some(ReliablePathCommand::CloseStream(id)) if id == stream_id)
    );
    let (open, _response) = attachment_test_open(&fresh, stream_id);
    fresh.send_control(open).await.unwrap();
    assert!(try_recv_reliable_path_command(&mut receivers).is_none());
}

#[tokio::test]
async fn retired_attachment_reset_remains_logical_and_fences_replacement() {
    let stream_id = StreamId(23);
    let (carrier, mut receivers) = reliable_path_command_channels(2);
    let old = carrier.for_new_attachment(stream_id);
    old.retire_accepted_stream(stream_id).unwrap();
    assert_attachment_retirement(&mut receivers, stream_id);
    let fresh = carrier.for_new_attachment(stream_id);
    let (open, _response) = attachment_test_open(&fresh, stream_id);
    fresh.send_control(open).await.unwrap();
    old.reset_accepted_stream(stream_id, ResetReason::Refused)
        .unwrap();
    let reset =
        try_recv_reliable_path_command(&mut receivers).expect("logical reset retains priority");
    assert!(
        matches!(reset, ReliablePathCommand::ResetAndCloseStream { stream_id: id, reason: ResetReason::Refused } if id == stream_id)
    );
    receivers.release_pending_command_bytes(reliable_path_command_pending_bytes(&reset));
    assert!(try_recv_reliable_path_command(&mut receivers).is_none());
    assert_eq!(carrier.pending_bytes(), 0);
}

#[tokio::test]
async fn attachment_retirement_fences_split_repair_before_local_close() {
    let stream_id = StreamId(25);
    let (carrier, mut receivers) = reliable_path_command_channels(2);
    let attachment = carrier.for_new_attachment(stream_id);
    let mut repair = receivers.take_repair_receiver(stream_id);
    attachment
        .try_enqueue_reinjection_frame(stream_data_frame(25, 64), TrafficClass::Throughput)
        .unwrap();
    attachment.retire_accepted_stream(stream_id).unwrap();
    assert!(
        matches!(try_recv_reliable_path_command(&mut receivers), Some(ReliablePathCommand::SendFrame(Frame::StreamDetach { stream_id: id })) if id == stream_id)
    );

    // The ordinary writer has not consumed local CloseStream yet, so the
    // repair receiver's close watch alone cannot fence this queued payload.
    let receive = repair.recv();
    tokio::pin!(receive);
    assert!(futures::poll!(&mut receive).is_pending());
    assert_eq!(
        carrier.pending_bytes(),
        0,
        "retired repair work was discarded"
    );
    assert!(
        matches!(try_recv_reliable_path_command(&mut receivers), Some(ReliablePathCommand::CloseStream(id)) if id == stream_id)
    );
    assert!(receive.await.unwrap().is_none());
}

#[tokio::test]
async fn attachment_retirement_drain_releases_old_work_and_stops_repair() {
    let stream_id = StreamId(24);
    let (carrier, mut receivers) = reliable_path_command_channels(2);
    let attachment = carrier.for_new_attachment(stream_id);
    let mut repair = receivers.take_repair_receiver(stream_id);
    let crossing = attachment
        .try_reserve_admitted_frame(stream_data_frame(24, 32), TrafficClass::Throughput)
        .unwrap();
    attachment
        .try_enqueue_reinjection_frame(stream_data_frame(24, 64), TrafficClass::Throughput)
        .unwrap();
    attachment.begin_path_drain();
    attachment.retire_accepted_stream(stream_id).unwrap();
    attachment.retire_accepted_stream(stream_id).unwrap();
    receivers.close_for_path_drain();
    crossing.commit();
    assert!(
        matches!(recv_reliable_path_command_during_drain(&mut receivers).await, Some(ReliablePathCommand::SendFrame(Frame::StreamDetach { stream_id: id })) if id == stream_id)
    );
    assert!(
        matches!(recv_reliable_path_command_during_drain(&mut receivers).await, Some(ReliablePathCommand::CloseStream(id)) if id == stream_id)
    );
    assert!(
        recv_reliable_path_command_during_drain(&mut receivers)
            .await
            .is_none()
    );
    assert!(repair.recv().await.unwrap().is_none());
    drop(repair);
    assert_eq!(carrier.pending_bytes(), 0);
}

fn assert_attachment_retirement(
    receivers: &mut super::ReliablePathCommandReceivers,
    stream_id: StreamId,
) {
    assert!(
        matches!(try_recv_reliable_path_command(receivers), Some(ReliablePathCommand::SendFrame(Frame::StreamDetach { stream_id: id })) if id == stream_id)
    );
    assert!(
        matches!(try_recv_reliable_path_command(receivers), Some(ReliablePathCommand::CloseStream(id)) if id == stream_id)
    );
}

fn attachment_test_open(
    commands: &super::ReliablePathCommandSender,
    stream_id: StreamId,
) -> (
    ReliablePathCommand,
    tokio::sync::oneshot::Receiver<crate::runtime::path::commands::ClientTcpOpenResponse>,
) {
    let (response, receiver) = tokio::sync::oneshot::channel();
    (
        ReliablePathCommand::OpenStream {
            stream_id,
            terminal: None,
            initial: None,
            attempt_id: crate::runtime::path::commands::ClientTcpOpenAttemptId(stream_id.0),
            observed_carrier_instance: 7,
            target: TargetAddr::Domain {
                host: "reattach.example".to_string(),
                port: 443,
            },
            lane: TrafficClass::Throughput,
            initial_demand: StreamDemandHint::throughput(),
            return_plan: Default::default(),
            advertised_recv_max_offset: 0,
            open_deadlines: crate::runtime::path::commands::ClientTcpOpenDeadlines::fixed(
                tokio::time::Instant::now() + std::time::Duration::from_secs(1),
            ),
            session_commands: commands.clone(),
            response,
        },
        receiver,
    )
}

#[tokio::test]
async fn server_datagram_retirement_discards_only_preaccepted_same_flow_work() {
    let retired_flow = DatagramFlowId(30);
    let sibling_flow = DatagramFlowId(31);
    let (commands, mut receivers) = reliable_path_command_channels(4);

    // Keep one reservation uncommitted across the retirement boundary to
    // prove the fence follows admission ownership rather than send timing.
    let crossing = commands
        .try_reserve_admitted_frame(
            datagram_data_frame_for_flow(retired_flow.0, 1, 4096),
            TrafficClass::RealtimeDatagram,
        )
        .expect("reserve same-flow work before retirement");
    commands
        .try_enqueue_admitted_frame(
            datagram_data_frame_for_flow(sibling_flow.0, 2, 2048),
            TrafficClass::RealtimeDatagram,
        )
        .expect("queue unrelated flow work");
    commands
        .retire_server_datagram_flow(retired_flow)
        .expect("publish queue-independent retirement");

    let close = recv_reliable_path_command(&mut receivers)
        .await
        .expect("retirement close");
    assert!(matches!(
        close,
        ReliablePathCommand::SendFrame(Frame::DatagramClose { flow_id })
            if flow_id == retired_flow
    ));

    crossing.commit();
    let sibling = recv_reliable_path_command(&mut receivers)
        .await
        .expect("unrelated queued work survives the flow fence");
    assert!(matches!(
        &sibling,
        ReliablePathCommand::SendFrame(Frame::DatagramData { flow_id, .. })
            if *flow_id == sibling_flow
    ));
    receivers.release_pending_command_bytes(reliable_path_command_pending_bytes(&sibling));
    assert!(try_recv_reliable_path_command(&mut receivers).is_none());
    assert_eq!(
        commands.pending_bytes(),
        0,
        "discarding retired work returns its queue-byte charge"
    );
}

#[tokio::test]
async fn cancelling_waiting_terminal_reset_releases_queue_debt() {
    let stream_id = StreamId(3);
    let (commands, mut receivers) = reliable_path_command_channels(1);
    commands
        .try_enqueue_admitted_frame(
            Frame::StreamData {
                stream_id,
                offset: 0,
                payload: Bytes::from_static(b"bulk"),
            },
            TrafficClass::Throughput,
        )
        .expect("fill ordered data queue");
    let queued_bytes = commands.pending_bytes();
    let terminal_bytes = u64::try_from(reliable_path_command_pending_bytes(
        &ReliablePathCommand::ResetAndCloseStream {
            stream_id,
            reason: ResetReason::Refused,
        },
    ))
    .expect("terminal pacing debt fits queue metrics");

    let mut terminal_send = Box::pin(commands.send_stream_ordered_reset_and_close(
        stream_id,
        ResetReason::Refused,
        TrafficClass::Throughput,
    ));
    tokio::select! {
        biased;
        _ = terminal_send.as_mut() => panic!("full queue admitted terminal transaction"),
        _ = std::future::ready(()) => {}
    }
    assert_eq!(
        commands.pending_bytes(),
        queued_bytes.saturating_add(terminal_bytes)
    );

    drop(terminal_send);
    assert_eq!(commands.pending_bytes(), queued_bytes);
    let queued = recv_reliable_path_command(&mut receivers)
        .await
        .expect("prior ordered data");
    receivers.release_pending_command_bytes(reliable_path_command_pending_bytes(&queued));
    assert_eq!(commands.pending_bytes(), 0);
}

#[tokio::test]
async fn deadline_admission_wakes_after_queue_release() {
    let (commands, mut receivers) = reliable_path_command_channels(1);
    commands
        .try_enqueue_admitted_frame(datagram_data_frame(1, 512), TrafficClass::RealtimeDatagram)
        .expect("fill realtime queue");

    let waiting_commands = commands.clone();
    let waiting = tokio::spawn(async move {
        waiting_commands
            .enqueue_admitted_frame_until(
                datagram_data_frame(2, 512),
                TrafficClass::RealtimeDatagram,
                tokio::time::Instant::now() + std::time::Duration::from_secs(1),
            )
            .await
    });
    tokio::task::yield_now().await;
    assert!(!waiting.is_finished());

    let first = recv_reliable_path_command(&mut receivers)
        .await
        .expect("first realtime datagram");
    receivers.release_pending_command_bytes(reliable_path_command_pending_bytes(&first));
    tokio::time::timeout(std::time::Duration::from_millis(200), waiting)
        .await
        .expect("queue admission wakeup")
        .expect("admission task")
        .expect("realtime datagram admission");
    let datagram = recv_reliable_path_command(&mut receivers)
        .await
        .expect("admitted realtime datagram");
    assert!(matches!(
        datagram,
        ReliablePathCommand::SendFrame(Frame::DatagramData {
            datagram_id: crate::protocol::DatagramId(2),
            ..
        })
    ));
}

#[tokio::test]
async fn deadline_admission_expires_when_priority_headroom_stays_full() {
    let (commands, _receivers) = reliable_path_command_channels(1);
    commands
        .try_enqueue_admitted_frame(datagram_data_frame(2, 512), TrafficClass::RealtimeDatagram)
        .expect("fill bounded realtime queue");

    let result = commands
        .enqueue_admitted_frame_until(
            datagram_data_frame(3, 512),
            TrafficClass::RealtimeDatagram,
            tokio::time::Instant::now() + std::time::Duration::from_millis(20),
        )
        .await;

    assert!(matches!(
        result,
        Err(crate::runtime::RuntimeError::SenderServiceBlocked)
    ));
}

#[test]
fn reinjection_headroom_precedes_fresh_bulk_data() {
    let (commands, mut receivers) = reliable_path_command_channels(1);
    let fresh = stream_data_frame(40, 4096);
    let repair = stream_data_frame(41, 4096);

    commands
        .try_enqueue_stream_ordered_frame(fresh, TrafficClass::Throughput)
        .expect("fill fresh-data queue");
    assert!(!commands.can_enqueue_stream_ordered_frame_now(TrafficClass::Throughput));
    assert!(commands.has_reinjection_slot());
    commands
        .try_enqueue_reinjection_frame(repair, TrafficClass::Throughput)
        .expect("reinjection keeps independent bounded headroom");

    assert!(matches!(
        try_recv_reliable_path_command(&mut receivers),
        Some(ReliablePathCommand::SendFrame(Frame::StreamData {
            stream_id: StreamId(41),
            ..
        }))
    ));
    assert!(matches!(
        try_recv_reliable_path_command(&mut receivers),
        Some(ReliablePathCommand::SendFrame(Frame::StreamData {
            stream_id: StreamId(40),
            ..
        }))
    ));
}

#[test]
fn reinjection_headroom_is_bounded() {
    let (commands, _receivers) = reliable_path_command_channels(1);
    commands
        .try_enqueue_reinjection_frame(stream_data_frame(42, 4096), TrafficClass::Throughput)
        .expect("first reinjection uses bounded headroom");
    let second = stream_data_frame(43, 4096);

    assert!(!commands.has_reinjection_slot());
    assert!(matches!(
        commands.try_enqueue_reinjection_frame(second, TrafficClass::Throughput),
        Err(crate::runtime::RuntimeError::SenderServiceBlocked)
    ));
}

#[tokio::test]
async fn frame_reservation_owns_byte_charge_from_reserve_through_writer_release() {
    let (commands, mut receivers) = reliable_path_command_channels(4);
    let quantum = 64 * 1024;

    let cancelled = commands
        .try_reserve_admitted_frame(stream_data_frame(50, quantum), TrafficClass::Throughput)
        .expect("reserve one exact carrier command");
    assert_eq!(
        commands.pending_bytes(),
        quantum as u64,
        "reservation must precharge the carrier before Product publishes ownership"
    );
    let mut capacity_released = Box::pin(commands.capacity_notify().notified_owned());
    capacity_released.as_mut().enable();
    drop(cancelled);
    tokio::time::timeout(std::time::Duration::from_millis(200), capacity_released)
        .await
        .expect("dropping a precharged reservation wakes blocked admission");
    assert_eq!(
        commands.pending_bytes(),
        0,
        "dropping an unpublished reservation must return its charge"
    );

    let committed = commands
        .try_reserve_admitted_frame(stream_data_frame(51, quantum), TrafficClass::Throughput)
        .expect("reserve replacement carrier command");
    committed.commit();
    assert_eq!(
        commands.pending_bytes(),
        quantum as u64,
        "commit transfers, rather than duplicates or releases, byte ownership"
    );

    let command =
        try_recv_reliable_path_command(&mut receivers).expect("committed OriginalData command");
    assert_eq!(
        commands.pending_bytes(),
        quantum as u64,
        "dequeue retains the charge until the carrier writer releases it"
    );
    assert_eq!(commands.writer_pending_bytes(), quantum as u64);
    receivers.release_pending_command_bytes(reliable_path_command_pending_bytes(&command));
    assert_eq!(commands.pending_bytes(), 0);
    assert_eq!(commands.writer_pending_bytes(), 0);
}

#[test]
fn physical_writer_boundary_is_shared_and_invalidated_by_queue_lifecycle() {
    use crate::model::path::CarrierPathInstanceId;

    for drain in [false, true] {
        let (commands, mut receivers) = reliable_path_command_channels(4);
        let sibling = commands.clone();
        let boundary = commands.writer_boundary();
        assert!(
            boundary.snapshot().is_none(),
            "an empty queue is not a ready writer"
        );
        let receipt = receivers
            .writer_ready_boundary(CarrierPathInstanceId::from_raw(1))
            .unwrap()
            .receipt();
        assert_eq!(sibling.writer_boundary().snapshot(), Some(receipt.clone()));
        assert_eq!(
            receivers
                .writer_ready_boundary(CarrierPathInstanceId::from_raw(1))
                .unwrap()
                .receipt(),
            receipt,
            "reobserving the same idle physical owner does not republish readiness",
        );
        if drain {
            sibling.begin_path_drain();
            assert!(
                receivers
                    .writer_ready_boundary(CarrierPathInstanceId::from_raw(1))
                    .is_none()
            );
            drop(receivers);
        } else {
            drop(receivers);
        }
        // A claim borrowing the receiver-owned guard after receiver Drop is
        // unrepresentable. The surviving observation cannot retain authority.
        assert!(!receipt.is_current());
        assert!(boundary.snapshot().is_none());
    }
}

#[test]
fn direct_claimed_frames_release_only_their_writer_charge() {
    let (commands, mut receivers) = reliable_path_command_channels(4);
    commands
        .try_reserve_admitted_frame(stream_data_frame(50, 32), TrafficClass::Throughput)
        .unwrap()
        .commit();
    let remaining_slots = commands.data.capacity();
    let first = receivers.register_claimed_writer_frame(&stream_data_frame(51, 64));
    let second = receivers.register_claimed_writer_frame(&stream_data_frame(51, 96));
    assert_eq!((first, second), (64, 96));
    assert_eq!(commands.data.capacity(), remaining_slots);
    assert_eq!(commands.pending_bytes(), 32 + 64 + 96);
    assert_eq!(commands.writer_pending_bytes(), 64 + 96);

    receivers.release_pending_command_bytes(first);
    assert_eq!(commands.pending_bytes(), 32 + 96);
    assert_eq!(commands.writer_pending_bytes(), 96);
    receivers.release_pending_command_bytes(second);
    assert_eq!(commands.pending_bytes(), 32);
    assert_eq!(commands.writer_pending_bytes(), 0);

    let queued = try_recv_reliable_path_command(&mut receivers).unwrap();
    assert!(
        matches!(queued, ReliablePathCommand::SendFrame(ref frame) if frame == &stream_data_frame(50, 32))
    );
    receivers.release_pending_command_bytes(reliable_path_command_pending_bytes(&queued));
    assert!(try_recv_reliable_path_command(&mut receivers).is_none());
    assert_eq!(commands.pending_bytes(), 0);
    assert_eq!(commands.writer_pending_bytes(), 0);
}

#[tokio::test]
async fn cancelled_direct_claim_keeps_charge_until_receiver_drop() {
    let (commands, mut receivers) = reliable_path_command_channels(4);
    let remaining_slots = commands.data.capacity();
    let mut transaction = Box::pin(async {
        let bytes = receivers.register_claimed_writer_frame(&stream_data_frame(52, 64));
        std::future::pending::<()>().await;
        receivers.release_pending_command_bytes(bytes);
    });
    assert!(futures::poll!(&mut transaction).is_pending());
    assert_eq!(commands.pending_bytes(), 64);
    assert_eq!(commands.writer_pending_bytes(), 64);
    drop(transaction);
    assert_eq!(commands.data.capacity(), remaining_slots);
    assert!(try_recv_reliable_path_command(&mut receivers).is_none());
    assert_eq!(commands.pending_bytes(), 64);
    assert_eq!(commands.writer_pending_bytes(), 64);
    drop(receivers);
    assert_eq!(commands.pending_bytes(), 0);
    assert_eq!(commands.writer_pending_bytes(), 0);
}

#[test]
fn cloned_senders_pipeline_original_data_in_the_shared_bounded_queue() {
    let (commands, mut receivers) = reliable_path_command_channels(4);
    let first = commands.clone();
    let second = commands.clone();
    let start = std::sync::Arc::new(std::sync::Barrier::new(2));
    let attempted = std::sync::Arc::new(std::sync::Barrier::new(2));
    let quantum = 64 * 1024;

    let (first_admitted, second_admitted) = std::thread::scope(|scope| {
        let first_start = start.clone();
        let first_attempted = attempted.clone();
        let first_thread = scope.spawn(move || {
            first_start.wait();
            let reservation = first.try_reserve_admitted_frame(
                stream_data_frame(60, quantum),
                TrafficClass::Throughput,
            );
            first_attempted.wait();
            match reservation {
                Ok(reservation) => {
                    reservation.commit();
                    true
                }
                Err(crate::runtime::RuntimeError::SenderServiceBlocked) => false,
                Err(error) => panic!("unexpected first reservation error: {error}"),
            }
        });

        let second_start = start.clone();
        let second_attempted = attempted.clone();
        let second_thread = scope.spawn(move || {
            second_start.wait();
            let reservation = second.try_reserve_admitted_frame(
                stream_data_frame(61, quantum),
                TrafficClass::Throughput,
            );
            second_attempted.wait();
            match reservation {
                Ok(reservation) => {
                    reservation.commit();
                    true
                }
                Err(crate::runtime::RuntimeError::SenderServiceBlocked) => false,
                Err(error) => panic!("unexpected second reservation error: {error}"),
            }
        });

        (
            first_thread.join().expect("first reservation thread"),
            second_thread.join().expect("second reservation thread"),
        )
    });

    assert_eq!(
        usize::from(first_admitted) + usize::from(second_admitted),
        2,
        "the shared bounded queue, not a one-quantum stop-and-wait lease, serializes Product actors"
    );
    assert_eq!(commands.pending_bytes(), (2 * quantum) as u64);
    for _ in 0..2 {
        let command = try_recv_reliable_path_command(&mut receivers)
            .expect("both admitted OriginalData commands remain bounded and ordered");
        receivers.release_pending_command_bytes(reliable_path_command_pending_bytes(&command));
    }
    assert!(try_recv_reliable_path_command(&mut receivers).is_none());
    assert_eq!(commands.pending_bytes(), 0);
}

#[tokio::test]
async fn zero_budget_prepared_waits_do_not_visit_the_whole_ready_cohort() {
    tokio::spawn(async {
        struct CountWrapperVisits {
            wait: super::CooperativePreparedWait,
            visits: std::sync::Arc<std::sync::atomic::AtomicUsize>,
        }
        impl std::future::Future for CountWrapperVisits {
            type Output = ();

            fn poll(
                mut self: std::pin::Pin<&mut Self>,
                cx: &mut std::task::Context<'_>,
            ) -> std::task::Poll<()> {
                self.visits
                    .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                std::future::Future::poll(std::pin::Pin::new(&mut self.wait), cx)
            }
        }
        const WAITS: usize = 4096;
        let visits = std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let inner_polls = std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let mut deferred = futures::stream::FuturesUnordered::new();
        for _ in 0..WAITS {
            let inner_polls = inner_polls.clone();
            deferred.push(CountWrapperVisits {
                wait: super::CooperativePreparedWait(Box::pin(std::future::poll_fn(move |_| {
                    inner_polls.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                    std::task::Poll::Pending
                }))),
                visits: visits.clone(),
            });
        }
        // Count visits outside the cooperative wrapper: the original R4 test
        // counted only inner polls and missed a zero-budget collection scan.
        let first = std::future::poll_fn(|cx| {
            std::task::Poll::Ready(futures::Stream::poll_next(
                std::pin::Pin::new(&mut deferred),
                cx,
            ))
        })
        .await;
        assert!(first.is_pending());
        let actual = inner_polls.load(std::sync::atomic::Ordering::Relaxed);
        let visited = visits.load(std::sync::atomic::Ordering::Relaxed);
        assert!(actual > 0 && actual < WAITS);
        assert!(
            visited < WAITS,
            "zero-budget wrapper visits scanned the cohort"
        );
        // Cargo.lock's FuturesUnordered 0.3.33 yields after two synchronously
        // self-woken Pending children; this is a dependency behavior check,
        // not an MPP work quota or a hardcoded Tokio budget size.
        assert!(visited <= actual + 2);
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn control_published_by_prepared_maintenance_precedes_data_and_fences_stale_work() {
    tokio::spawn(async {
        let (commands, mut receivers) = reliable_path_command_channels(4);
        commands
            .try_enqueue_admitted_frame(stream_data_frame(810, 64), TrafficClass::Throughput)
            .unwrap();
        commands
            .try_enqueue_admitted_frame(stream_data_frame(811, 32), TrafficClass::Throughput)
            .unwrap();
        let publish = commands.clone();
        push_test_prepared_wait(
            &mut receivers,
            Box::pin(async move {
                assert!(
                    publish
                        .control
                        .try_send(super::QueuedReliablePathCommand::new(
                            ReliablePathCommand::CloseStream(StreamId(810)),
                            0,
                            publish.metrics.clone(),
                            None,
                        ))
                        .is_ok()
                );
            }),
        );
        assert!(matches!(
            recv_reliable_path_command(&mut receivers).await,
            Some(ReliablePathCommand::CloseStream(StreamId(810)))
        ));
        let live = recv_reliable_path_command(&mut receivers).await.unwrap();
        assert!(matches!(
            &live,
            ReliablePathCommand::SendFrame(Frame::StreamData {
                stream_id: StreamId(811),
                ..
            })
        ));
        assert_eq!(
            commands.pending_bytes(),
            32,
            "stale data returned its charge"
        );
        receivers.release_pending_command_bytes(reliable_path_command_pending_bytes(&live));
        assert_eq!(commands.pending_bytes(), 0);
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn typed_server_datagram_retirement_refuses_queued_custody_and_releases_bytes() {
    use crate::runtime::path::commands::{ServerDatagramWriteGuard, ServerDatagramWriteOutcome};
    let (commands, mut receiver) = reliable_path_command_channels(8);
    let flow_id = crate::protocol::DatagramFlowId(991);
    let frame = Frame::DatagramData {
        flow_id,
        datagram_id: crate::protocol::DatagramId(0),
        ttl_ms: 1_000,
        payload: bytes::Bytes::from_static(b"queued response"),
    };
    let (guard, receipt) =
        ServerDatagramWriteGuard::new(std::sync::Arc::new(tokio::sync::Notify::new()));
    commands
        .try_reserve_admitted_frame(frame, TrafficClass::RealtimeDatagram)
        .unwrap()
        .commit_server_datagram(
            tokio::time::Instant::now() + std::time::Duration::from_secs(1),
            guard,
        );
    commands.retire_server_datagram_flow(flow_id).unwrap();
    let close = recv_reliable_path_command(&mut receiver).await.unwrap();
    assert!(
        matches!(close, ReliablePathCommand::SendFrame(Frame::DatagramClose { flow_id: actual }) if actual == flow_id)
    );
    receiver.release_pending_command_bytes(reliable_path_command_pending_bytes(&close));
    assert!(try_recv_reliable_path_command(&mut receiver).is_none());
    assert_eq!(
        receipt.outcome(),
        Some(ServerDatagramWriteOutcome::NotAdmitted)
    );
    assert_eq!(commands.pending_bytes(), 0);
    assert_eq!(commands.writer_pending_bytes(), 0);
    commands
        .try_enqueue_admitted_frame(Frame::Ping { nonce: 991 }, TrafficClass::Control)
        .unwrap();
    let ping = recv_reliable_path_command(&mut receiver).await.unwrap();
    assert!(matches!(
        ping,
        ReliablePathCommand::SendFrame(Frame::Ping { nonce: 991 })
    ));
    receiver.release_pending_command_bytes(reliable_path_command_pending_bytes(&ping));
    assert!(commands.terminal_signal().cause().is_none());
}

#[tokio::test]
async fn queued_feedback_joins_its_head_and_any_other_head_is_returned_unchanged() {
    let (commands, mut receivers) = reliable_path_command_channels(8);
    let ack = |stream: u64| Frame::StreamAck {
        stream_id: StreamId(stream),
        scope_start: None,
        ranges: vec![crate::protocol::OffsetRange { start: 0, end: 1 }],
    };
    for frame in [
        ack(1),
        Frame::StreamMaxData {
            stream_id: StreamId(1),
            max_offset: 4096,
        },
        Frame::PathProofAck {
            path_id: PathId(3),
            proof_id: 9,
            payload_bytes: 8,
        },
    ] {
        commands
            .send_control(ReliablePathCommand::SendFrame(frame))
            .await
            .unwrap();
    }
    commands
        .send_control(ReliablePathCommand::CloseStream(StreamId(2)))
        .await
        .unwrap();
    commands
        .send_control(ReliablePathCommand::SendFrame(ack(3)))
        .await
        .unwrap();
    let mut joined = Vec::new();
    let stopped = loop {
        match super::try_recv_reliable_path_feedback_command(&mut receivers) {
            Some(Ok((frame, bytes))) => {
                assert_eq!(
                    bytes,
                    super::reliable_path_frame_pacing_bytes(&frame),
                    "every joined frame keeps its own queue charge"
                );
                joined.push(frame);
            }
            other => break other,
        }
    };
    assert_eq!(joined.len(), 3);
    assert!(joined.iter().all(super::reliable_path_feedback_frame));
    // The lifecycle head that stopped coalescing comes back unchanged as the
    // next head; later feedback stays queued behind it in order.
    assert!(matches!(
        stopped,
        Some(Err(ReliablePathCommand::CloseStream(StreamId(2))))
    ));
    assert!(matches!(
        try_recv_reliable_path_command(&mut receivers),
        Some(ReliablePathCommand::SendFrame(Frame::StreamAck {
            stream_id: StreamId(3),
            ..
        }))
    ));
    assert!(!super::reliable_path_feedback_frame(&Frame::StreamData {
        stream_id: StreamId(1),
        offset: 0,
        payload: Bytes::from_static(b"x"),
    }));
}

#[test]
fn tcp_peer_service_version_is_visible_at_notification() {
    use std::sync::{
        Arc,
        atomic::{AtomicU64, Ordering},
    };
    use std::task::{Context, Wake, Waker};
    struct Subscriber {
        sender: super::ReliablePathCommandSender,
        captured: AtomicU64,
    }
    impl Wake for Subscriber {
        fn wake(self: Arc<Self>) {
            self.captured
                .store(self.sender.tcp_peer_service_version(), Ordering::Release);
        }
    }

    // The pending future is an old subscriber. As soon as it wakes, a new
    // subscriber can observe this watch value as already seen. The version
    // that fences the gap between observation and subscription must be live.
    let (commands, receiver) = reliable_path_command_channels(1);
    let id = crate::model::path::CarrierPathInstanceId::from_raw(8301);
    let subscriber = Arc::new(Subscriber {
        sender: commands.clone(),
        captured: AtomicU64::new(u64::MAX),
    });
    let wake = Waker::from(subscriber.clone());
    let mut changes = commands.tcp_peer_service_changes();
    let mut wait = Box::pin(changes.changed());
    assert!(
        wait.as_mut()
            .poll(&mut Context::from_waker(&wake))
            .is_pending()
    );
    let before = commands.tcp_peer_service_version();
    receiver.publish_tcp_peer_service(id, None, Default::default());
    let after = commands.tcp_peer_service_version();
    assert_ne!(before, after);
    assert_eq!(subscriber.captured.load(Ordering::Acquire), after);
}

#[test]
fn tcp_peer_service_silent_fifo_advance_preserves_feedback_and_owner() {
    use crate::model::path::CarrierPathInstanceId;
    use crate::runtime::path::custody::CarrierCustody;
    use crate::runtime::path::tcp::peer_service::TcpPeerServiceSnapshot;
    let (commands, receiver) = reliable_path_command_channels(1);
    let id = CarrierPathInstanceId::from_raw(8302);
    let replacement = CarrierPathInstanceId::from_raw(8303);
    let observed_at = std::time::Instant::now();
    let publish = |instance, sent, delivered| {
        let custody = CarrierCustody {
            sent_bytes: sent,
            delivered_bytes: delivered,
            ..Default::default()
        };
        let snapshot = TcpPeerServiceSnapshot {
            rate_bps: 1_000_000.0,
            outstanding_bytes: sent - delivered,
            app_limited: false,
            sustained: false,
            rate_observed_at: observed_at,
        };
        receiver.publish_tcp_peer_service(instance, Some(snapshot), custody);
        assert_eq!(commands.carrier_fifo_position(instance), Some(sent));
        assert_eq!(commands.tcp_peer_service(instance), Some(snapshot));
        assert_eq!(commands.carrier_custody(instance), Some(custody));
    };
    publish(id, 10, 0);
    let changes = commands.tcp_peer_service_changes();
    let start = commands.tcp_peer_service_version();
    publish(id, 20, 0);
    assert_eq!(commands.tcp_peer_service_version(), start);
    assert!(!changes.has_changed().unwrap());
    publish(id, 20, 10);
    assert!(changes.has_changed().unwrap());
    let changes = commands.tcp_peer_service_changes();
    publish(replacement, 0, 0);
    assert!(changes.has_changed().unwrap());
    assert_eq!(commands.tcp_peer_service(id), None);
    assert_eq!(commands.carrier_custody(id), None);
    assert_eq!(commands.carrier_fifo_position(id), None);
}

mod refused_sources {
    use super::*;
    use crate::model::path::{CarrierPathInstanceId, CarrierPathKey};
    use crate::protocol::UnderlayProtocol;
    use crate::runtime::path::commands::{ReliablePathCommandReceivers, ReliablePathCommandSender};
    use crate::runtime::path::prepared::{
        PreparedOriginalPeers, PreparedOriginalRegistration, PreparedOriginalWork,
    };
    use crate::runtime::sender::WeakSharedResponseProduct;
    use crate::runtime::stream::response::ResponseAcquisitionOutputId;
    use std::sync::Arc;

    fn register(
        commands: &ReliablePathCommandSender,
        instance: CarrierPathInstanceId,
        id: u64,
        lane: TrafficClass,
    ) -> Arc<PreparedOriginalRegistration> {
        PreparedOriginalRegistration::new_response(
            WeakSharedResponseProduct::empty(),
            StreamId(id),
            ResponseAcquisitionOutputId {
                key: CarrierPathKey {
                    underlay: UnderlayProtocol::Tcp,
                    path_id: PathId(1),
                },
                incarnation: 1,
                path_instance_id: instance,
            },
            commands.clone(),
            lane,
            &Arc::new(PreparedOriginalPeers::default()),
        )
    }

    fn next(rx: &mut ReliablePathCommandReceivers) -> PreparedOriginalWork {
        let Some(ReliablePathCommand::PreparedOriginal(work)) = try_recv_reliable_path_command(rx)
        else {
            panic!("expected a prepared source");
        };
        work
    }

    fn refuse(rx: &mut ReliablePathCommandReceivers) {
        let work = next(rx);
        assert!(
            rx.park_refused_prepared_work(work, || Ok::<_, ()>(true))
                .unwrap()
                .is_none()
        );
    }

    #[tokio::test]
    async fn refused_sources_cannot_overtake_a_real_ack_or_credit() {
        for waiting in [false, true] {
            let (commands, mut rx) = reliable_path_command_channels(4);
            let id = CarrierPathInstanceId::from_raw(71);
            let first = register(&commands, id, 11, TrafficClass::Latency);
            let later = register(&commands, id, 12, TrafficClass::Latency);
            first.notify();
            if waiting {
                refuse(&mut rx);
            }
            later.notify();
            let feedback = [
                Frame::StreamAck {
                    stream_id: StreamId(19),
                    scope_start: None,
                    ranges: Vec::new(),
                },
                Frame::StreamMaxData {
                    stream_id: StreamId(19),
                    max_offset: 8192,
                },
            ];
            for frame in &feedback {
                commands
                    .try_enqueue_admitted_frame(frame.clone(), TrafficClass::Control)
                    .unwrap();
            }
            rx.writer_ready_boundary(id).unwrap();
            assert!(matches!(try_recv_reliable_path_command(&mut rx),
                Some(ReliablePathCommand::SendFrame(frame)) if frame == feedback[0]));
            rx.withdraw_writer_ready();
            assert!(
                matches!(super::super::try_recv_reliable_path_feedback_command(&mut rx),
                Some(Ok((frame,_))) if frame == feedback[1])
            );
            // No priority work can be taken past the feedback transaction.
            assert!(super::super::try_recv_reliable_path_feedback_command(&mut rx).is_none());
            rx.writer_ready_boundary(id).unwrap();
            assert_eq!(next(&mut rx).stream_id(), StreamId(11));
            assert_eq!(next(&mut rx).stream_id(), StreamId(12));
        }
    }

    #[tokio::test]
    async fn control_capacity_is_independent_of_unrelated_lifecycle_and_payload() {
        let (commands, mut rx) = reliable_path_command_channels(1);
        let id = CarrierPathInstanceId::from_raw(7);
        let work = register(&commands, id, 10, TrafficClass::Latency);
        work.notify();
        commands
            .send_control(ReliablePathCommand::SendFrame(Frame::Ping { nonce: 39 }))
            .await
            .unwrap();
        let data = Frame::StreamMaxData {
            stream_id: StreamId(6),
            max_offset: 100,
        };
        assert!(commands.can_enqueue_frame_now(&data, TrafficClass::Control));
        assert!(!commands.can_enqueue_lane_now(TrafficClass::Latency));
        commands
            .try_enqueue_admitted_frame(data.clone(), TrafficClass::Control)
            .unwrap();
        assert!(!commands.can_enqueue_frame_now(&data, TrafficClass::Control));
        assert!(matches!(
            recv_reliable_path_command(&mut rx).await,
            Some(ReliablePathCommand::SendFrame(Frame::Ping { nonce: 39 }))
        ));
        assert!(matches!(recv_reliable_path_command(&mut rx).await,
            Some(ReliablePathCommand::SendFrame(frame)) if frame==data));
        assert_eq!(next(&mut rx).stream_id(), StreamId(10));
    }

    #[tokio::test]
    async fn feedback_transaction_spends_the_prior_handoff_opportunity() {
        let (commands, mut rx) = reliable_path_command_channels(2);
        let id = CarrierPathInstanceId::from_raw(72);
        let source = register(&commands, id, 15, TrafficClass::Latency);
        rx.writer_ready_boundary(id).unwrap();
        commands
            .try_enqueue_admitted_frame(
                Frame::StreamMaxData {
                    stream_id: StreamId(12),
                    max_offset: 4096,
                },
                TrafficClass::Control,
            )
            .unwrap();
        source.notify();
        assert!(matches!(
            recv_reliable_path_command(&mut rx).await,
            Some(ReliablePathCommand::SendFrame(Frame::StreamMaxData { .. }))
        ));
        rx.withdraw_writer_ready();
        let work = next(&mut rx);
        let mut attempts = 0;
        assert!(
            rx.tcp_prepared_handoff(work, id, true, || {
                attempts += 1;
                Ok(false)
            })
            .unwrap()
            .is_none()
        );
        assert_eq!(
            attempts, 2,
            "fresh check and independent post-refusal check"
        );
        assert!(try_recv_reliable_path_command(&mut rx).is_none());
        rx.resume_after_input(id, || Ok(true)).unwrap();
        let work = next(&mut rx);
        assert!(
            rx.tcp_prepared_handoff(work, id, true, || panic!(
                "current guard supplies this opportunity"
            ))
            .unwrap()
            .is_some()
        );
    }

    #[tokio::test]
    async fn refused_sources_release_slots_even_without_a_write() {
        for lane in [TrafficClass::Throughput, TrafficClass::Latency] {
            for cancelled in [false, true] {
                let (commands, mut rx) = reliable_path_command_channels(1);
                let id = CarrierPathInstanceId::from_raw(101);
                let mut reg = Some(register(&commands, id, 11, lane));
                reg.as_ref().unwrap().notify();
                let mut wait =
                    std::pin::pin!(commands.enqueue_admitted_frame(stream_data_frame(7, 42), lane));
                assert!(futures::poll!(&mut wait).is_pending());
                let capacity = commands.capacity_versioned_notify();
                let before = capacity.generation();
                if cancelled {
                    drop(reg.take());
                    drop(try_recv_reliable_path_command(&mut rx));
                } else {
                    refuse(&mut rx);
                }
                assert_ne!(
                    before,
                    capacity.generation(),
                    "no payload transaction follows this notice"
                );
                assert!(futures::poll!(wait).is_ready());
            }
        }
    }

    #[tokio::test]
    async fn refused_sources_compaction_leaves_room_for_churn() {
        let (commands, mut rx) = reliable_path_command_channels(8);
        let id = CarrierPathInstanceId::from_raw(81);
        let mut live = vec![register(&commands, id, 1, TrafficClass::Throughput)];
        live[0].notify();
        refuse(&mut rx);
        let initial = rx.refused.as_ref().unwrap().data.capacity();
        // Keep all but one slot in a full deque alive. Replacing just
        // the dead tail must not cause another full scan per arrival.
        for n in 1..initial - 1 {
            live.push(register(
                &commands,
                id,
                n as u64 + 1,
                TrafficClass::Throughput,
            ));
            live[n].notify();
            assert!(try_recv_reliable_path_command(&mut rx).is_none());
        }
        let mut scans = 0;
        for n in 0..initial * 8 {
            let lane = &rx.refused.as_ref().unwrap().data;
            if lane.len() == lane.capacity() {
                scans += lane.len();
            }
            let next = register(
                &commands,
                id,
                (n + initial) as u64,
                TrafficClass::Throughput,
            );
            next.notify();
            assert!(try_recv_reliable_path_command(&mut rx).is_none());
        }
        assert!(
            scans <= initial * 16,
            "{scans} checks for {} registrations",
            initial * 8
        );
        rx.writer_ready_boundary(id).unwrap();
        for n in 1..initial {
            assert_eq!(next(&mut rx).stream_id(), StreamId(n as u64));
        }
        assert!(try_recv_reliable_path_command(&mut rx).is_none());
    }

    #[tokio::test]
    async fn refused_sources_full_priority_queue_services_an_older_waiter() {
        for receive in 0..3 {
            let (commands, mut rx) = reliable_path_command_channels(1);
            let id = CarrierPathInstanceId::from_raw(83);
            let first = register(&commands, id, 101, TrafficClass::Latency);
            let second = register(&commands, id, 102, TrafficClass::Latency);
            first.notify();
            second.notify();
            for expected in [101, 102, 101, 102] {
                tokio::task::yield_now().await;
                let command = match receive {
                    0 => try_recv_reliable_path_command(&mut rx),
                    1 => recv_reliable_path_command(&mut rx).await,
                    _ => super::super::try_recv_reliable_path_priority_command(&mut rx),
                };
                let Some(ReliablePathCommand::PreparedOriginal(work)) = command else {
                    panic!("both sources are ready")
                };
                assert_eq!(
                    work.stream_id(),
                    StreamId(expected),
                    "receive mode {receive}"
                );
                work.requeue();
            }
        }
    }

    #[tokio::test]
    async fn refused_sources_resume_in_order_before_a_winners_second_turn() {
        let (commands, mut rx) = reliable_path_command_channels(8);
        let id = CarrierPathInstanceId::from_raw(1);
        let a = register(&commands, id, 11, TrafficClass::Throughput);
        let b = register(&commands, id, 12, TrafficClass::Throughput);
        let c = register(&commands, id, 13, TrafficClass::Throughput);
        rx.writer_ready_boundary(id).unwrap();
        a.notify();
        b.notify();
        c.notify();
        refuse(&mut rx);
        assert!(try_recv_reliable_path_command(&mut rx).is_none());
        for expected in [11, 12, 13, 11, 12, 13] {
            rx.resume_after_input(id, || Ok(true)).unwrap();
            let work = next(&mut rx);
            assert_eq!(work.stream_id(), StreamId(expected));
            rx.withdraw_writer_ready();
            work.requeue();
            assert!(try_recv_reliable_path_command(&mut rx).is_none());
        }
    }

    #[tokio::test]
    async fn refused_sources_preserve_control_priority_repair_and_data_order() {
        let (commands, mut rx) = reliable_path_command_channels(8);
        let id = CarrierPathInstanceId::from_raw(3);
        let bulk = register(&commands, id, 14, TrafficClass::Throughput);
        let prompt = register(&commands, id, 15, TrafficClass::Latency);
        bulk.notify();
        refuse(&mut rx);
        prompt.notify();
        refuse(&mut rx);
        commands
            .send_control(ReliablePathCommand::SendFrame(Frame::Ping { nonce: 7 }))
            .await
            .unwrap();
        commands
            .try_enqueue_reinjection_frame(stream_data_frame(16, 32), TrafficClass::Throughput)
            .unwrap();
        rx.writer_ready_boundary(id).unwrap();
        assert!(matches!(
            recv_reliable_path_command(&mut rx).await,
            Some(ReliablePathCommand::SendFrame(Frame::Ping { nonce: 7 }))
        ));
        let Some(ReliablePathCommand::PreparedOriginal(first)) =
            recv_reliable_path_command(&mut rx).await
        else {
            panic!()
        };
        assert_eq!(first.stream_id(), StreamId(15));
        assert!(matches!(
            try_recv_reliable_path_command(&mut rx),
            Some(ReliablePathCommand::SendFrame(Frame::StreamData {
                stream_id: StreamId(16),
                ..
            }))
        ));
        assert_eq!(next(&mut rx).stream_id(), StreamId(14));
    }

    #[tokio::test]
    async fn refused_sources_discard_retired_attachment_but_not_its_successor() {
        let (commands, mut rx) = reliable_path_command_channels(8);
        let id = CarrierPathInstanceId::from_raw(4);
        let old = commands.for_new_attachment(StreamId(18));
        let current = commands.for_new_attachment(StreamId(18));
        let a = register(&old, id, 18, TrafficClass::Throughput);
        let b = register(&current, id, 18, TrafficClass::Throughput);
        a.notify();
        refuse(&mut rx);
        old.retire_accepted_stream(StreamId(18)).unwrap();
        b.notify();
        assert!(matches!(
            try_recv_reliable_path_command(&mut rx),
            Some(ReliablePathCommand::SendFrame(Frame::StreamDetach {
                stream_id: StreamId(18)
            }))
        ));
        assert!(matches!(
            try_recv_reliable_path_command(&mut rx),
            Some(ReliablePathCommand::CloseStream(StreamId(18)))
        ));
        assert!(try_recv_reliable_path_command(&mut rx).is_none());
        rx.writer_ready_boundary(id).unwrap();
        let recovered = next(&mut rx);
        assert_eq!(recovered.stream_id(), StreamId(18));
        assert!(try_recv_reliable_path_command(&mut rx).is_none());
    }

    #[tokio::test]
    async fn refused_sources_expire_on_cancellation_replacement_and_drain() {
        let (commands, mut rx) = reliable_path_command_channels(8);
        let id = CarrierPathInstanceId::from_raw(7);
        let successor = CarrierPathInstanceId::from_raw(8);
        let live = register(&commands, id, 23, TrafficClass::Throughput);
        live.notify();
        refuse(&mut rx);
        let initial_capacity = rx.refused.as_ref().unwrap().data.capacity();
        for n in 0..256 {
            let item = register(&commands, id, n + 24, TrafficClass::Throughput);
            item.notify();
            assert!(try_recv_reliable_path_command(&mut rx).is_none());
            drop(item);
        }
        let parked = rx.refused.as_ref().unwrap();
        assert_eq!(parked.data.capacity(), initial_capacity);
        assert_eq!(
            parked.data.iter().filter(|w| w.registration_live()).count(),
            1
        );
        rx.writer_ready_boundary(successor).unwrap();
        assert!(try_recv_reliable_path_command(&mut rx).is_none());
        let waiting = register(&commands, successor, 300, TrafficClass::Throughput);
        waiting.notify();
        refuse(&mut rx);
        rx.close_for_path_drain();
        assert!(rx.refused.is_none());
        assert!(
            recv_reliable_path_command_during_drain(&mut rx)
                .await
                .is_none()
        );
    }
}

#[tokio::test]
async fn unrelated_terminal_traffic_cannot_unfence_queued_or_reserved_stream_work() {
    for exact in [false, true] {
        for cross in [false, true] {
            for reset in [false, true] {
                let (carrier, mut rx) = reliable_path_command_channels(1);
                let key = StreamId(1);
                let path = if exact {
                    carrier.for_new_attachment(key)
                } else {
                    carrier.clone()
                };
                let mut held = Some(
                    path.try_reserve_admitted_frame(
                        Frame::StreamMaxData {
                            stream_id: key,
                            max_offset: 4096,
                        },
                        TrafficClass::Control,
                    )
                    .unwrap(),
                );
                if !cross {
                    held.take().unwrap().commit();
                }
                if reset {
                    path.reset_accepted_stream(key, ResetReason::Refused)
                        .unwrap();
                } else {
                    path.send_control(ReliablePathCommand::CloseStream(key))
                        .await
                        .unwrap();
                }
                let close = try_recv_reliable_path_command(&mut rx).unwrap();
                assert!(matches!(
                    close,
                    ReliablePathCommand::ResetAndCloseStream {
                        stream_id: StreamId(1),
                        ..
                    } | ReliablePathCommand::CloseStream(StreamId(1))
                ));
                rx.release_pending_command_bytes(reliable_path_command_pending_bytes(&close));
                for number in 2..=16 {
                    carrier
                        .reset_accepted_stream(StreamId(number), ResetReason::Refused)
                        .unwrap();
                    let other = try_recv_reliable_path_command(&mut rx).unwrap();
                    assert!(
                        matches!(other,ReliablePathCommand::ResetAndCloseStream{stream_id,..}if stream_id==StreamId(number))
                    );
                    rx.release_pending_command_bytes(reliable_path_command_pending_bytes(&other));
                }
                if let Some(late) = held.take() {
                    late.commit();
                }
                assert!(
                    try_recv_reliable_path_command(&mut rx).is_none(),
                    "stale MAX after close, bound={exact} reserved={cross} reset={reset}"
                );
                assert_eq!(carrier.pending_bytes(), 0);
            }
        }
    }
}
