//! Actual OPEN acknowledgements bound retained inventory under attachment churn.
use super::*;

#[tokio::test]
async fn server_response_inventory_reaps_old_attachment_before_next_open_ack() {
    // Real-time guard bounds a failed loopback fixture, not owner policy.
    tokio::time::timeout(Duration::from_secs(5), async {
        let target = UdpSocket::bind("127.0.0.1:0").await.unwrap();
        let datagrams = test_server_datagram_port_with_retention(
            RuntimeTelemetry::new(8),
            crate::config::SessionConfig::default().retention_timeout,
        );
        let session = SessionId(971);
        let flow_id = DatagramFlowId(972);
        let request = |commands| TestServerDatagramOpenRequest {
            session_id: session,
            flow_id,
            principal_permit: crate::product::PrincipalPermit::for_test("test-peer"),
            target: TargetAddr::Ip(target.local_addr().unwrap()),
            commands,
        };
        let (anchor_commands, _anchor_receiver) = reliable_path_command_channels(1);
        let anchor = datagrams.open(request(anchor_commands)).await.unwrap();
        let slot = datagrams
            .service
            .flows
            .lock()
            .unwrap()
            .get(&(session, flow_id))
            .unwrap()
            .clone();
        let mut current = None;
        for _ in 0..64 {
            drop(current.take()); // Actual Accepted lifetime and queue receiver Drop.
            let (commands, receiver) = reliable_path_command_channels(1);
            let flow = datagrams.open(request(commands)).await.unwrap();
            let counts = *slot.response_inventory_at_ack.lock().unwrap();
            assert_eq!(
                counts,
                Some([2, 2, 1, 0]),
                "actual OPEN acknowledgement must follow exact prior lifetime debt cleanup"
            );
            assert_eq!(
                slot.attachments.load(Ordering::Acquire),
                2,
                "two actual Accepted owners, no lifetime-rotation population growth"
            );
            current = Some((flow, receiver));
        }
        drop(current);
        drop(anchor);
        datagrams.service.retire_session(session);
    })
    .await
    .expect("finite actual worker attachment churn");
}
