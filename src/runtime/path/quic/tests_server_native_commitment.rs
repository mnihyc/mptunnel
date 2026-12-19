use super::*;
use crate::mux::stream::ReliableRecvStream;
use crate::runtime::path::prepared::PreparedOriginalClaim;
use std::task::Poll;

/// Exercise the actual shared-source notice and ordinary H3 writer. This child
/// uses the existing server fixture; all native coordinates come from its real
/// observer and successful adapter write, without reconstructing framing sizes.
#[tokio::test(flavor = "current_thread")]
async fn server_quic_prepared_original_waits_for_unacknowledged_native_bytes() {
    let stream_id = StreamId(409);
    let (mut fixture, _accepted_rx) =
        ServerUdpTerminalWriterFixture::open_with_native_authority(stream_id, None, true).await;
    fixture.drain_zero_credit_admission().await;
    let commitment = fixture
        .server_send
        .as_mut()
        .unwrap()
        .bind_native_commitment()
        .unwrap();
    fixture
        .commands_rx
        .as_mut()
        .unwrap()
        .bind_native_commitment(commitment.clone())
        .unwrap();
    let payload = Bytes::from_static(b"fresh source after packetization");
    let prefix = Bytes::from_static(b"still unacknowledged predecessor");
    let (owner, _stream) = fixture.publish_latency_source(payload.clone()).await;
    let binding = owner.binding();
    let key = binding.sender_path_targets(TrafficClass::Latency, payload.len())[0]
        .observation
        .key;
    let mut receiver = ReliableRecvStream::new(stream_id, fixture.context.mux_limits);

    // An earlier accepted Product assignment is still unacknowledged. Native
    // acceptance must close the next Original opportunity before Product ACK.
    let late_original = {
        let mut state = owner.lock();
        let frame = state.send_stream.send_data(prefix.clone()).unwrap();
        binding.record_original_flight(key, &frame);
        assert_eq!(state.send_stream.data_ack_frontier(), 0);
        assert_eq!(state.send_stream.reinjection_bytes(), prefix.len());
        frame
    };

    // Do not yield between acceptance and the prepared claim: the actual Quinn
    // driver cannot packetize this new H3 operation on a current-thread runtime.
    let mut write = Box::pin(udp_path_write_frame(
        fixture.server_send.as_mut().unwrap(),
        &late_original,
        fixture.context.codec_limits,
    ));
    assert!(matches!(futures::poll!(&mut write), Poll::Ready(Ok(()))));
    drop(write);
    let barrier = commitment
        .capture()
        .unwrap()
        .barrier()
        .expect("unpacketized native work blocks even without a Product ACK");
    let predecessor_native_end = barrier.native_end();
    let mut crossing = Box::pin(barrier.wait_until_packetized());
    assert!(futures::poll!(&mut crossing).is_pending());

    // Publish the actual current Native shape through the same stage/fanout
    // authorities as the ordinary cadence service. No synthetic rate, stamp,
    // or pacing allowance is introduced to make Original selection succeed.
    let authority = fixture.commands_tx.native_rate_authority().unwrap();
    let scope = crate::model::carrier_rate_authority::CarrierRateAuthorityScope::new(
        fixture._path_registration.path_instance_id(),
        crate::protocol::PathMetricDirection::ServerToClient,
    );
    let shape = authority.refresh_scheduling_shape(scope).unwrap();
    assert!(
        authority
            .commit_if_current(shape.stamp(), || {
                fixture
                    .context
                    .reliable_streams
                    .stage_native_scheduling_shape(&fixture._path_registration, shape)
            })
            .unwrap()
    );
    fixture
        .context
        .reliable_streams
        .fanout_native_scheduling_shape(&fixture._path_registration, shape);

    let instance = fixture._path_registration.path_instance_id();
    let commands = fixture.commands_rx.as_mut().unwrap();
    let notice = try_recv_reliable_path_priority_command(commands)
        .expect("the actual publisher queued a payload-free latency notice");
    let ReliablePathCommand::PreparedOriginal(work) = notice else {
        panic!("expected actual shared-source notice");
    };
    let ready = commands.writer_ready_boundary(instance).unwrap();
    let receipt = ready.receipt();
    let PreparedOriginalClaim::Blocked(wait) = work.try_claim(ready) else {
        panic!("unacknowledged native predecessor must refuse the actual Original claim");
    };
    assert!(receipt.is_current(), "refusal does not consume Ready");
    commands.defer_prepared_work(work, wait);
    assert!(try_recv_reliable_path_priority_command(commands).is_none());
    {
        let state = owner.lock();
        assert_eq!(state.sender.data_bytes(), payload.len());
        assert_eq!(state.send_stream.next_offset(), prefix.len() as u64);
        assert_eq!(state.send_stream.data_ack_frontier(), 0);
        assert_eq!(state.send_stream.reinjection_bytes(), prefix.len());
        assert!(state.prepared.pending_error.is_none());
    }
    assert_eq!(
        binding.sender_path_targets(TrafficClass::Latency, payload.len())[0]
            .observation
            .original_data_in_flight_bytes,
        prefix.len() as u64
    );
    assert_eq!(fixture.commands_tx.pending_bytes(), 0);
    assert_eq!(fixture.commands_tx.writer_pending_bytes(), 0);
    assert!(futures::poll!(&mut crossing).is_pending());
    drop(crossing);

    // The existing one-command control escape remains executable while fresh
    // source is blocked. Normal batching deliberately yields to coalesce, so it
    // cannot be used to keep Quinn unpolled for this isolated crossing proof.
    let control = Frame::Ping { nonce: 409 };
    fixture
        .commands_tx
        .try_enqueue_admitted_frame(control.clone(), TrafficClass::Control)
        .unwrap();
    let command = try_recv_reliable_path_priority_command(fixture.commands_rx.as_mut().unwrap())
        .expect("queued control bypasses the parked Original notice");
    assert!(matches!(&command, ReliablePathCommand::SendFrame(frame) if frame == &control));
    let mut control_proofs = PathProofTracker::default();
    let mut control_write = Box::pin(drain_one_server_udp_command_while_input_deferred(
        command,
        fixture.commands_rx.as_mut().unwrap(),
        fixture.server_send.as_mut().unwrap(),
        &fixture.context,
        stream_id,
        &fixture._path_registration,
        &fixture.retirement,
        &mut control_proofs,
    ));
    let control_poll = futures::poll!(&mut control_write);
    assert!(
        matches!(control_poll, Poll::Ready(Ok(false))),
        "single-command control producer: {control_poll:?}"
    );
    drop(control_write);
    assert_eq!(fixture.commands_tx.pending_bytes(), 0);
    assert_eq!(fixture.commands_tx.writer_pending_bytes(), 0);
    {
        let state = owner.lock();
        assert_eq!(state.sender.data_bytes(), payload.len());
        assert_eq!(state.send_stream.next_offset(), prefix.len() as u64);
        assert_eq!(state.send_stream.data_ack_frontier(), 0);
        assert_eq!(state.send_stream.reinjection_bytes(), prefix.len());
    }
    let barrier = commitment.capture().unwrap().barrier().unwrap();
    assert!(barrier.native_end() > predecessor_native_end);
    let mut crossing = Box::pin(barrier.wait_until_packetized());
    assert!(futures::poll!(&mut crossing).is_pending());
    // Settle a possible control-service notification before testing the Native
    // crossing wake. An unchanged unpacketized queue must still park the source.
    let commands = fixture.commands_rx.as_mut().unwrap();
    if let Some(command) = try_recv_reliable_path_priority_command(commands) {
        let ReliablePathCommand::PreparedOriginal(work) = command else {
            panic!("only the existing weak source notice can remain");
        };
        let ready = commands.writer_ready_boundary(instance).unwrap();
        let PreparedOriginalClaim::Blocked(wait) = work.try_claim(ready) else {
            panic!("control completion does not make unpacketized data an empty FIFO");
        };
        commands.defer_prepared_work(work, wait);
    }
    assert!(try_recv_reliable_path_priority_command(commands).is_none());

    tokio::time::timeout(Duration::from_secs(5), crossing)
        .await
        .expect("actual native packetization crossing")
        .unwrap();
    assert!(commitment.capture().unwrap().barrier().is_none());
    let mut notice = Some(
        try_recv_reliable_path_priority_command(fixture.commands_rx.as_mut().unwrap())
            .expect("crossing wakes and requeues the same weak prepared notice"),
    );
    assert!(matches!(
        notice,
        Some(ReliablePathCommand::PreparedOriginal(_))
    ));

    // Use the existing Native cadence while the actual writer completes any
    // genuine publication retry, then verify the new offset and receiver data.
    {
        let metrics = crate::runtime::path::quic::metrics::run_server_quic_path_metrics(
            fixture.context.clone(),
            fixture._path_registration.clone(),
            fixture._server_connection.clone(),
        );
        let service = async {
            let expected_end = (prefix.len() + payload.len()) as u64;
            while owner.lock().send_stream.next_offset() != expected_end {
                let command = match notice.take() {
                    Some(command) => command,
                    None => recv_reliable_path_command(fixture.commands_rx.as_mut().unwrap())
                        .await
                        .expect("Native cadence retries the same source notice"),
                };
                assert!(matches!(&command, ReliablePathCommand::PreparedOriginal(_)));
                assert!(!fixture.drain_normal_command(command).await.unwrap());
            }
            assert_eq!(
                udp_path_read_frame(
                    fixture.client_recv.as_mut().unwrap(),
                    fixture.context.codec_limits
                )
                .await
                .unwrap(),
                late_original
            );
            assert_eq!(
                receiver
                    .receive_data(0, prefix.clone())
                    .unwrap()
                    .delivered
                    .as_slice(),
                std::slice::from_ref(&prefix)
            );
            assert_eq!(
                udp_path_read_frame(
                    fixture.client_recv.as_mut().unwrap(),
                    fixture.context.codec_limits
                )
                .await
                .unwrap(),
                control
            );
            let fresh = udp_path_read_frame(
                fixture.client_recv.as_mut().unwrap(),
                fixture.context.codec_limits,
            )
            .await
            .unwrap();
            assert_eq!(
                fresh,
                Frame::StreamData {
                    stream_id,
                    offset: prefix.len() as u64,
                    payload: payload.clone(),
                }
            );
            assert_eq!(
                receiver
                    .receive_data(prefix.len() as u64, payload.clone())
                    .unwrap()
                    .delivered
                    .as_slice(),
                std::slice::from_ref(&payload)
            );
        };
        tokio::pin!(metrics, service);
        tokio::time::timeout(Duration::from_secs(5), async {
            tokio::select! {
                () = &mut service => {}
                () = &mut metrics => panic!("Native cadence ended before actual H3 completion"),
            }
        })
        .await
        .expect("existing server fixture completion watchdog");
    }
    assert!(
        !receipt.is_current(),
        "subsequent carrier service consumes Ready"
    );
    let state = owner.lock();
    assert_eq!(state.sender.data_bytes(), 0);
    assert_eq!(
        state.send_stream.next_offset(),
        (prefix.len() + payload.len()) as u64
    );
    assert_eq!(state.send_stream.data_ack_frontier(), 0);
    assert_eq!(
        state.send_stream.reinjection_bytes(),
        prefix.len() + payload.len()
    );
    assert_eq!(fixture.commands_tx.pending_bytes(), 0);
    assert_eq!(fixture.commands_tx.writer_pending_bytes(), 0);
}

/// A QUIC `PreparedOriginal` drain must flush after one bulk service quantum
/// (`64 KiB`) instead of batching all `512 KiB` before calling `write_frames`,
/// so `NativeOperationCommitment` (`first_unpacketized == accepted_end`) can
/// observe Quinn's `cwnd`/pacing frontier without multi-RTT HOL over-commitment.
#[tokio::test(flavor = "current_thread")]
async fn server_quic_prepared_original_flushes_at_one_bulk_quantum_for_native_commitment() {
    let stream_id = StreamId(410);
    let (mut fixture, _accepted_rx) =
        ServerUdpTerminalWriterFixture::open_with_native_authority(stream_id, None, true).await;
    fixture.drain_zero_credit_admission().await;
    let commitment = fixture
        .server_send
        .as_mut()
        .unwrap()
        .bind_native_commitment()
        .unwrap();
    fixture
        .commands_rx
        .as_mut()
        .unwrap()
        .bind_native_commitment(commitment.clone())
        .unwrap();

    let bulk_quantum = crate::model::capacity::reliable_bulk_carrier_feed_quantum_bytes(
        fixture.context.mux_limits,
    );
    assert_eq!(bulk_quantum, 64 * 1024);

    // Stage 4 * 64 KiB (256 KiB) on a real Throughput prepared source (same
    // setup as `publish_latency_source`, using `TrafficClass::Throughput`).
    let mut stream = fixture.accepted.take_stream();
    let ReliablePathStreamOutput::Switchable(binding) = &stream.output else {
        panic!("shared response binding");
    };
    let binding = binding.clone();
    let limits = fixture.context.mux_limits;
    let mut send_stream = ReliableSendStream::new_with_initial_max_offset(stream_id, limits, 0);
    fixture
        .context
        .reliable_streams
        .route_frame(
            &fixture._path_registration,
            stream_id,
            Frame::StreamMaxData {
                stream_id,
                max_offset: limits.max_stream_window_bytes,
            },
        )
        .await
        .expect("route actual response receive credit");
    let Frame::StreamMaxData { max_offset, .. } =
        stream.recv_frame().await.expect("receive routed credit")
    else {
        panic!("expected response receive credit");
    };
    send_stream.update_max_offset(max_offset);
    let owner = SharedResponseProduct::new(
        ResponseProductState {
            sender: ServerResponseSenderService::new(fixture.session_id, stream_id),
            send_stream,
            last_send_ack: Default::default(),
            prepared: PreparedResponseSource::new(TrafficClass::Throughput, bulk_quantum),
        },
        binding,
    );
    {
        let mut state = owner.lock();
        for _ in 0..4 {
            state.sender.enqueue_data_for_lane(
                Bytes::from(vec![0xcd; bulk_quantum]),
                TrafficClass::Throughput,
            );
        }
        publish_prepared_response_work(
            &mut state,
            &owner,
            TrafficClass::Throughput,
            bulk_quantum,
            true,
        );
    }

    // Publish coherent native scheduling shape so the sole QUIC output is admissible.
    let authority = fixture.commands_tx.native_rate_authority().unwrap();
    let scope = crate::model::carrier_rate_authority::CarrierRateAuthorityScope::new(
        fixture._path_registration.path_instance_id(),
        crate::protocol::PathMetricDirection::ServerToClient,
    );
    let shape = authority.refresh_scheduling_shape(scope).unwrap();
    assert!(
        authority
            .commit_if_current(shape.stamp(), || {
                fixture
                    .context
                    .reliable_streams
                    .stage_native_scheduling_shape(&fixture._path_registration, shape)
            })
            .unwrap()
    );
    fixture
        .context
        .reliable_streams
        .fanout_native_scheduling_shape(&fixture._path_registration, shape);

    let mut notice = try_recv_reliable_path_priority_command(fixture.commands_rx.as_mut().unwrap())
        .or_else(|| {
            crate::runtime::path::commands::try_recv_reliable_path_command(
                fixture.commands_rx.as_mut().unwrap(),
            )
        });

    // Run with the real Native cadence until one `drain_normal_command` claims
    // and flushes from the 4-quantum (256 KiB) staged backlog; that single
    // drain run must stop after exactly ONE 64 KiB quantum (leaving 3 quanta
    // staged) instead of batching all 256 KiB before writing to Quinn.
    {
        let metrics = crate::runtime::path::quic::metrics::run_server_quic_path_metrics(
            fixture.context.clone(),
            fixture._path_registration.clone(),
            fixture._server_connection.clone(),
        );
        let service = async {
            while owner.lock().send_stream.next_offset() == 0 {
                let command = match notice.take() {
                    Some(command) => command,
                    None => recv_reliable_path_command(fixture.commands_rx.as_mut().unwrap())
                        .await
                        .expect("Native cadence retries the bulk prepared notice"),
                };
                assert!(matches!(&command, ReliablePathCommand::PreparedOriginal(_)));
                assert!(!fixture.drain_normal_command(command).await.unwrap());
            }
        };
        tokio::pin!(metrics, service);
        tokio::time::timeout(Duration::from_secs(5), async {
            tokio::select! {
                () = &mut service => {}
                () = &mut metrics => panic!("Native cadence ended before first bulk flush"),
            }
        })
        .await
        .expect("bulk prepared flush watchdog");
    }
    let state = owner.lock();
    assert_eq!(
        state.send_stream.next_offset(),
        bulk_quantum as u64,
        "one QUIC PreparedOriginal drain must flush at 1 bulk quantum (64 KiB), not batch 4..8 quanta before NativeOperationCommitment re-checks"
    );
    assert_eq!(
        state.sender.data_bytes(),
        3 * bulk_quantum,
        "remaining 3 quanta must stay staged until NativeOperationCommitment confirms packetization"
    );
}
