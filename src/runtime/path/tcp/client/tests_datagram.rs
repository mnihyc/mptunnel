use super::{ClientTcpDatagramOpenCancellation, ClientTcpDatagramState};
use crate::protocol::{DatagramFlowId, DatagramId, Frame, TargetAddr};
use crate::runtime::path::commands::{ReliablePathCommand, reliable_path_command_channels};
use bytes::Bytes;
use tokio::sync::{mpsc, oneshot};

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

#[tokio::test]
async fn inbound_datagram_is_timestamped_before_attachment_queueing() {
    let attachment_id = 7;
    let flow_id = DatagramFlowId(9);
    let target = TargetAddr::Ip("127.0.0.1:53".parse().expect("target"));
    let (frames, mut frame_rx) = mpsc::channel(1);
    let (failure, _failure_rx) = oneshot::channel();
    let mut state = ClientTcpDatagramState::new(4, 4);
    state
        .attach(attachment_id, frames, failure)
        .expect("attach route");
    state.commit_open_flow(attachment_id, flow_id, target);

    let routed_after = tokio::time::Instant::now();
    state
        .route_inbound(Frame::DatagramData {
            flow_id,
            datagram_id: DatagramId(3),
            ttl_ms: 5,
            payload: Bytes::from_static(b"response"),
        })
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
