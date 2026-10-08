use super::{
    ClientTcpDatagramOpenCancellation, ClientTcpDatagramState, ClientTcpDatagramWriteError,
    send_datagram_frame_with_outcome,
};
use crate::protocol::{DatagramFlowId, DatagramId, Frame, TargetAddr};
use crate::runtime::error::RuntimeError;
use crate::runtime::path::commands::{ReliablePathCommand, reliable_path_command_channels};
use bytes::Bytes;
use tokio::sync::{mpsc, oneshot};

#[test]
fn explicit_datagram_close_keeps_sibling_route_and_absorbs_late_feedback() {
    use crate::runtime::path::received::ReceivedPathFrame;
    let mut state = ClientTcpDatagramState::new(2, 4);
    let (frames, _closed_rx) = mpsc::channel(2);
    let (failure, _closed_failure) = oneshot::channel();
    state.attach(11, frames, failure, 1024).unwrap();
    let (frames, mut sibling_rx) = mpsc::channel(2);
    let (failure, _sibling_failure) = oneshot::channel();
    state.attach(22, frames, failure, 1024).unwrap();
    let target = TargetAddr::Ip("127.0.0.1:53".parse().unwrap());
    state.commit_open_flow(11, DatagramFlowId(1), target.clone());
    state.commit_open_flow(22, DatagramFlowId(2), target);
    let close = Frame::DatagramClose {
        flow_id: DatagramFlowId(1),
    };
    assert!(
        state.validate_outbound(22, &close).is_err(),
        "no sibling close authority"
    );
    state.validate_outbound(11, &close).unwrap();
    // Writer commits only after close's successful write/flush.
    state.commit_close_flow(DatagramFlowId(1));
    let feedback = |flow_id| Frame::DatagramFeedback {
        flow_id,
        received: vec![],
    };
    assert!(
        state
            .validate_outbound(11, &feedback(DatagramFlowId(1)))
            .is_err()
    );
    state
        .route_inbound(ReceivedPathFrame::Frame(feedback(DatagramFlowId(1))))
        .unwrap();
    state.remove_attachment(11);
    state
        .validate_outbound(22, &feedback(DatagramFlowId(2)))
        .unwrap();
    state
        .route_inbound(ReceivedPathFrame::Frame(feedback(DatagramFlowId(2))))
        .unwrap();
    assert!(sibling_rx.try_recv().unwrap().is_ok());
}

#[test]
fn cancelled_attachment_open_closes_custody_before_overtaking_full_control_queue() {
    use crate::runtime::path::commands::try_recv_reliable_path_command;
    // No runtime exists: cleanup must be synchronous, without spawning a
    // detached task or requiring one more bounded control-queue slot.
    let (commands, mut receivers) = reliable_path_command_channels(1);
    let (frames, _frame_rx) = mpsc::channel(1);
    let (failure, _failure_rx) = oneshot::channel();
    let (response, response_rx) = oneshot::channel();
    let command = ReliablePathCommand::OpenDatagramAttachment {
        attachment_id: 41,
        frames,
        failure,
        open_deadline: tokio::time::Instant::now() + std::time::Duration::from_secs(1),
        response,
    };
    let mut enqueue = Box::pin(commands.send_control(command));
    let mut cx = std::task::Context::from_waker(futures::task::noop_waker_ref());
    assert!(std::future::Future::poll(enqueue.as_mut(), &mut cx).is_ready());
    drop(enqueue);
    let mut full =
        Box::pin(commands.send_control(ReliablePathCommand::SendFrame(Frame::Ping { nonce: 1 })));
    assert!(
        std::future::Future::poll(full.as_mut(), &mut cx).is_pending(),
        "control queue really full"
    );
    drop(full);
    drop(ClientTcpDatagramOpenCancellation::new(
        commands,
        41,
        response_rx,
    ));
    assert!(matches!(
        try_recv_reliable_path_command(&mut receivers),
        Some(ReliablePathCommand::CloseDatagramAttachment {
            attachment_id: 41,
            response: None
        })
    ));
    let Some(ReliablePathCommand::OpenDatagramAttachment { response, .. }) =
        try_recv_reliable_path_command(&mut receivers)
    else {
        panic!("original queued open");
    };
    assert!(
        response.is_closed(),
        "actor cannot admit an Open after its retirement overtook it"
    );
    assert!(try_recv_reliable_path_command(&mut receivers).is_none());
}

#[tokio::test]
async fn completed_but_unclaimed_open_is_retired_exactly_once_and_success_disarms() {
    use crate::model::path::CarrierPathInstanceId;
    use crate::runtime::path::commands::{
        ClientTcpOpenedDatagramAttachment, try_recv_reliable_path_command,
    };
    let (commands, mut receivers) = reliable_path_command_channels(1);
    let (response, response_rx) = oneshot::channel();
    let owner = ClientTcpDatagramOpenCancellation::new(commands.clone(), 42, response_rx);
    response
        .send(Ok(ClientTcpOpenedDatagramAttachment {
            path_instance_id: CarrierPathInstanceId::from_raw(42),
            path_snapshot: crate::scheduler::PathSnapshot::new(
                crate::protocol::PathId(0),
                crate::protocol::UnderlayProtocol::Tcp,
                10.0,
                1_000_000.0,
            ),
        }))
        .unwrap();
    drop(owner);
    assert!(matches!(
        try_recv_reliable_path_command(&mut receivers),
        Some(ReliablePathCommand::CloseDatagramAttachment {
            attachment_id: 42,
            response: None
        })
    ));
    assert!(try_recv_reliable_path_command(&mut receivers).is_none());
    let (response, response_rx) = oneshot::channel();
    let mut owner = ClientTcpDatagramOpenCancellation::new(commands, 43, response_rx);
    response
        .send(Ok(ClientTcpOpenedDatagramAttachment {
            path_instance_id: CarrierPathInstanceId::from_raw(43),
            path_snapshot: crate::scheduler::PathSnapshot::new(
                crate::protocol::PathId(0),
                crate::protocol::UnderlayProtocol::Tcp,
                10.0,
                1_000_000.0,
            ),
        }))
        .unwrap();
    assert_eq!(
        owner.response().await.unwrap().unwrap().path_instance_id,
        CarrierPathInstanceId::from_raw(43)
    );
    owner.disarm();
    drop(owner);
    assert!(try_recv_reliable_path_command(&mut receivers).is_none());
}

#[tokio::test(start_paused = true)]
async fn inbound_datagram_is_timestamped_before_attachment_queueing() {
    let attachment_id = 7;
    let flow_id = DatagramFlowId(9);
    let target = TargetAddr::Ip("127.0.0.1:53".parse().expect("target"));
    let (frames, mut frame_rx) = mpsc::channel(1);
    let (failure, _failure_rx) = oneshot::channel();
    let mut state = ClientTcpDatagramState::new(4, 4);
    state
        .attach(
            attachment_id,
            frames,
            failure,
            crate::protocol::codec::CodecLimits::default().max_payload_bytes,
        )
        .expect("attach route");
    state.commit_open_flow(attachment_id, flow_id, target);

    let routed_after = tokio::time::Instant::now();
    let physical = crate::runtime::path::received::InputInbox::new(1, 8);
    let decoded = crate::runtime::path::received::ReceivedPathFrame::decoded_at(
        Frame::DatagramData {
            flow_id,
            datagram_id: DatagramId(3),
            ttl_ms: 5,
            payload: Bytes::from_static(b"response"),
        },
        Some(routed_after),
    );
    state
        .route_inbound(physical.admit(decoded).unwrap())
        .expect("route response");
    tokio::time::sleep(std::time::Duration::from_millis(10)).await;
    let inbound = frame_rx
        .recv()
        .await
        .expect("queued response")
        .expect("valid response");

    assert!(inbound.received_at >= routed_after);
    assert!(inbound.received_at < tokio::time::Instant::now());
}

#[tokio::test]
async fn datagram_write_outcome_distinguishes_real_queue_custody_and_receipt_loss() {
    use crate::protocol::DatagramId;
    use crate::runtime::path::commands::{
        recv_reliable_path_command, reliable_path_command_channels,
        reliable_path_command_pending_bytes,
    };
    for settlement in 0..3 {
        let (commands, mut receiver) = reliable_path_command_channels(1);
        let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(30);
        let frame = Frame::DatagramData {
            flow_id: DatagramFlowId(1),
            datagram_id: DatagramId(2),
            ttl_ms: 30_000,
            payload: bytes::Bytes::from_static(b"request"),
        };
        let mut send = Box::pin(send_datagram_frame_with_outcome(
            &commands,
            17,
            frame,
            deadline,
            Some(deadline),
        ));
        assert!(futures::poll!(&mut send).is_pending());
        let command = recv_reliable_path_command(&mut receiver).await.unwrap();
        let charged = reliable_path_command_pending_bytes(&command);
        let ReliablePathCommand::SendDatagramFrame {
            attachment_id,
            response,
            ..
        } = command
        else {
            panic!("expected exact typed datagram command");
        };
        assert_eq!(attachment_id, 17);
        match settlement {
            0 => {
                response
                    .send(Err(RuntimeError::Protocol("prewrite refusal")))
                    .unwrap();
            }
            1 => {
                response.send(Ok(())).unwrap();
            }
            _ => drop(response),
        }
        receiver.release_pending_command_bytes(charged);
        let outcome = send.await;
        match settlement {
            0 => assert!(matches!(
                outcome,
                Err(ClientTcpDatagramWriteError::NotAdmitted(
                    RuntimeError::Protocol("prewrite refusal")
                ))
            )),
            1 => assert!(outcome.is_ok()),
            _ => assert!(matches!(
                outcome,
                Err(ClientTcpDatagramWriteError::EmissionUncertain(
                    RuntimeError::ReliablePathSessionClosed
                ))
            )),
        }
    }
    let (commands, receiver) = reliable_path_command_channels(1);
    drop(receiver);
    let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(30);
    let result =
        send_datagram_frame_with_outcome(&commands, 17, Frame::Ping { nonce: 1 }, deadline, None)
            .await;
    assert!(matches!(
        result,
        Err(ClientTcpDatagramWriteError::NotAdmitted(
            RuntimeError::ReliablePathSessionClosed
        ))
    ));
}

#[tokio::test(start_paused = true)]
async fn datagram_write_receipt_timeout_after_custody_is_uncertain() {
    use crate::runtime::path::commands::{
        recv_reliable_path_command, reliable_path_command_channels,
        reliable_path_command_pending_bytes,
    };
    let (commands, mut receiver) = reliable_path_command_channels(1);
    let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(1);
    let mut send = Box::pin(send_datagram_frame_with_outcome(
        &commands,
        17,
        Frame::Ping { nonce: 1 },
        deadline,
        None,
    ));
    assert!(futures::poll!(&mut send).is_pending());
    let command = recv_reliable_path_command(&mut receiver).await.unwrap();
    let charged = reliable_path_command_pending_bytes(&command);
    let ReliablePathCommand::SendDatagramFrame { response, .. } = command else {
        panic!("typed payload command");
    };
    tokio::time::advance(std::time::Duration::from_secs(1)).await;
    assert!(matches!(
        send.await,
        Err(ClientTcpDatagramWriteError::EmissionUncertain(
            RuntimeError::PathOpenTimedOut
        ))
    ));
    assert!(
        response.is_closed(),
        "cancelled receipt prevents a not-yet-started writer from writing"
    );
    receiver.release_pending_command_bytes(charged);
}

#[tokio::test]
async fn extracted_tcp_datagram_receiver_progresses_while_writer_receipt_is_held() {
    use super::{ClientTcpDatagramAttachment, ClientTcpDatagramInbound};
    use crate::model::path::CarrierPathInstanceId;
    use crate::runtime::path::commands::{
        recv_reliable_path_command, reliable_path_command_pending_bytes,
        try_recv_reliable_path_command,
    };
    let (commands, mut commands_rx) = reliable_path_command_channels(1);
    let (frames_tx, frames_rx) = mpsc::channel(1);
    let (failure_tx, failure_rx) = oneshot::channel();
    let instance = CarrierPathInstanceId::from_raw(63);
    let mut attachment = ClientTcpDatagramAttachment::new(
        62,
        instance,
        crate::scheduler::PathSnapshot::new(
            crate::protocol::PathId(0),
            crate::protocol::UnderlayProtocol::Tcp,
            10.0,
            1_000_000.0,
        ),
        commands,
        frames_rx,
        failure_rx,
    );
    let mut inbound = attachment.take_inbound().unwrap();
    assert_eq!(inbound.attachment_id(), 62);
    assert_eq!(inbound.path_instance_id(), instance);
    assert!(matches!(
        attachment.take_inbound(),
        Err(RuntimeError::Protocol(_))
    ));
    let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(10);
    let mut write = Box::pin(attachment.send_frame_with_outcome(
        Frame::DatagramData {
            flow_id: DatagramFlowId(64),
            datagram_id: DatagramId(65),
            ttl_ms: 10_000,
            payload: Bytes::from_static(b"held request"),
        },
        deadline,
        Some(deadline),
    ));
    assert!(futures::poll!(&mut write).is_pending());
    let command = recv_reliable_path_command(&mut commands_rx).await.unwrap();
    let charged = reliable_path_command_pending_bytes(&command);
    let ReliablePathCommand::SendDatagramFrame { response, .. } = command else {
        panic!("owned native writer receipt");
    };
    let received_at = tokio::time::Instant::now();
    frames_tx
        .send(Ok(ClientTcpDatagramInbound {
            received_at,
            frame: crate::runtime::path::received::ReceivedPathFrame::Frame(
                Frame::DatagramFeedback {
                    flow_id: DatagramFlowId(64),
                    received: vec![crate::protocol::OffsetRange { start: 65, end: 66 }],
                },
            ),
        }))
        .await
        .unwrap();
    let event = inbound.next_frame().await.unwrap();
    assert_eq!(event.received_at, received_at);
    assert!(matches!(
        event.frame,
        crate::runtime::path::received::ReceivedPathFrame::Frame(Frame::DatagramFeedback {
            flow_id: DatagramFlowId(64),
            ..
        })
    ));
    assert!(
        futures::poll!(&mut write).is_pending(),
        "input did not settle or cancel writer custody"
    );
    drop(response);
    commands_rx.release_pending_command_bytes(charged);
    assert!(matches!(
        write.await,
        Err(ClientTcpDatagramWriteError::EmissionUncertain(_))
    ));
    drop(attachment);
    assert!(matches!(
        try_recv_reliable_path_command(&mut commands_rx),
        Some(ReliablePathCommand::CloseDatagramAttachment {
            attachment_id: 62,
            response: None
        })
    ));
    drop(failure_tx);
    assert!(matches!(
        inbound.next_frame().await,
        Err(RuntimeError::ReliablePathSessionClosed)
    ));
}

#[test]
fn extracted_tcp_datagram_receiver_does_not_own_or_duplicate_exact_retirement() {
    use super::ClientTcpDatagramAttachment;
    use crate::model::path::CarrierPathInstanceId;
    use crate::runtime::path::commands::try_recv_reliable_path_command;
    let (commands, mut commands_rx) = reliable_path_command_channels(1);
    let (_frames_tx, frames_rx) = mpsc::channel(1);
    let (_failure_tx, failure_rx) = oneshot::channel();
    let mut attachment = ClientTcpDatagramAttachment::new(
        67,
        CarrierPathInstanceId::from_raw(68),
        crate::scheduler::PathSnapshot::new(
            crate::protocol::PathId(0),
            crate::protocol::UnderlayProtocol::Tcp,
            10.0,
            1_000_000.0,
        ),
        commands,
        frames_rx,
        failure_rx,
    );
    drop(attachment.take_inbound().unwrap());
    assert!(try_recv_reliable_path_command(&mut commands_rx).is_none());
    drop(attachment);
    assert!(matches!(
        try_recv_reliable_path_command(&mut commands_rx),
        Some(ReliablePathCommand::CloseDatagramAttachment {
            attachment_id: 67,
            response: None
        })
    ));
    assert!(try_recv_reliable_path_command(&mut commands_rx).is_none());
}

fn decoded_datagram_for_route(
    physical: &crate::runtime::path::received::InputInbox,
    flow_id: DatagramFlowId,
    id: u64,
    ttl_ms: u32,
) -> crate::runtime::path::received::ReceivedPathFrame {
    physical
        .admit(
            crate::runtime::path::received::ReceivedPathFrame::decoded_at(
                Frame::DatagramData {
                    flow_id,
                    datagram_id: DatagramId(id),
                    ttl_ms,
                    payload: Bytes::from_static(b"data"),
                },
                Some(tokio::time::Instant::now()),
            ),
        )
        .unwrap()
}

#[tokio::test(start_paused = true)]
async fn tcp_logical_inbox_credit_is_shared_across_flows_and_survives_dequeue() {
    use crate::runtime::path::received::{InputInbox, ReceivedPathFrame};
    let physical = InputInbox::new(1, 4);
    let mut state = ClientTcpDatagramState::new(4, 4);
    let (frames, mut receiver) = mpsc::channel(1);
    let (failure, _failed) = oneshot::channel();
    state.attach(7, frames, failure, 4).unwrap();
    for flow in [DatagramFlowId(9), DatagramFlowId(10)] {
        state.commit_open_flow(7, flow, TargetAddr::Ip("127.0.0.1:53".parse().unwrap()));
    }
    state
        .route_inbound(decoded_datagram_for_route(
            &physical,
            DatagramFlowId(9),
            1,
            1000,
        ))
        .unwrap();
    let held = receiver.try_recv().unwrap().unwrap();
    // Physical credit was transferred, so the actual shared carrier can decode
    // again. A second flow does not mint another allowance in this attachment.
    state
        .route_inbound(decoded_datagram_for_route(
            &physical,
            DatagramFlowId(10),
            2,
            1000,
        ))
        .unwrap();
    assert!(matches!(
        receiver.try_recv(),
        Err(mpsc::error::TryRecvError::Empty)
    ));
    state
        .route_inbound(ReceivedPathFrame::Frame(Frame::DatagramFeedback {
            flow_id: DatagramFlowId(10),
            received: Vec::new(),
        }))
        .unwrap();
    assert!(matches!(
        receiver.try_recv().unwrap().unwrap().frame,
        ReceivedPathFrame::Frame(Frame::DatagramFeedback { .. })
    ));
    drop(held);
    state
        .route_inbound(decoded_datagram_for_route(
            &physical,
            DatagramFlowId(10),
            3,
            1000,
        ))
        .unwrap();
    assert!(matches!(receiver.try_recv().unwrap().unwrap().frame,
        ReceivedPathFrame::Datagram(data) if data.datagram_id == DatagramId(3)));
}

#[tokio::test(start_paused = true)]
async fn tcp_deferred_data_expires_before_route_without_deadline_renewal() {
    use crate::runtime::path::received::{InputInbox, ReceivedPathFrame};
    let physical = InputInbox::new(1, 4);
    let mut state = ClientTcpDatagramState::new(4, 4);
    let (frames, mut receiver) = mpsc::channel(1);
    let (failure, _failed) = oneshot::channel();
    state.attach(7, frames, failure, 4).unwrap();
    state.commit_open_flow(
        7,
        DatagramFlowId(9),
        TargetAddr::Ip("127.0.0.1:53".parse().unwrap()),
    );
    let deferred = decoded_datagram_for_route(&physical, DatagramFlowId(9), 1, 10);
    let original_deadline = match &deferred {
        ReceivedPathFrame::Datagram(data) => data.expires_at,
        _ => unreachable!(),
    };
    tokio::time::sleep_until(original_deadline).await;
    state.route_inbound(deferred).unwrap();
    assert!(matches!(
        receiver.try_recv(),
        Err(mpsc::error::TryRecvError::Empty)
    ));
    // Expired routing refunded physical custody and did not create a logical
    // frame or feedback. The next decoded envelope keeps its exact deadline.
    let fresh = decoded_datagram_for_route(&physical, DatagramFlowId(9), 2, 1000);
    let deadline = match &fresh {
        ReceivedPathFrame::Datagram(data) => data.expires_at,
        _ => unreachable!(),
    };
    tokio::time::advance(std::time::Duration::from_millis(200)).await;
    state.route_inbound(fresh).unwrap();
    assert!(matches!(receiver.try_recv().unwrap().unwrap().frame,
        ReceivedPathFrame::Datagram(data) if data.expires_at == deadline));
}

#[tokio::test(start_paused = true)]
async fn tcp_retired_or_full_attachment_drops_owned_envelope_and_releases_physical_credit() {
    use crate::runtime::path::received::{InputInbox, ReceivedPathFrame};
    let physical = InputInbox::new(1, 4);
    let mut state = ClientTcpDatagramState::new(4, 4);
    let (frames, mut receiver) = mpsc::channel(1);
    let (failure, _failed) = oneshot::channel();
    state.attach(7, frames, failure, 4).unwrap();
    state.commit_open_flow(
        7,
        DatagramFlowId(9),
        TargetAddr::Ip("127.0.0.1:53".parse().unwrap()),
    );
    state
        .route_inbound(ReceivedPathFrame::Frame(Frame::DatagramFeedback {
            flow_id: DatagramFlowId(9),
            received: Vec::new(),
        }))
        .unwrap();
    state
        .route_inbound(decoded_datagram_for_route(
            &physical,
            DatagramFlowId(9),
            1,
            1000,
        ))
        .unwrap();
    receiver.try_recv().unwrap().unwrap();
    state.remove_attachment(7);
    state
        .route_inbound(decoded_datagram_for_route(
            &physical,
            DatagramFlowId(9),
            2,
            1000,
        ))
        .unwrap();
    // This admission fails if either discarded envelope leaked its one physical credit.
    drop(decoded_datagram_for_route(
        &physical,
        DatagramFlowId(9),
        3,
        1000,
    ));
}
