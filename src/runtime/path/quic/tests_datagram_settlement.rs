//! Uses an actual HTTP/3 stream and native queue at the server response writer.
use super::*;
use crate::mux::MuxLimits;
use crate::protocol::{DatagramId, codec::CodecLimits};
use crate::runtime::path::commands::{
    ServerDatagramWriteGuard, ServerDatagramWriteOutcome, ServerDatagramWriteRefusal,
};
use crate::transport::quic::{self as transport, Endpoint};
use bytes::Bytes;
use std::sync::Arc;
use std::time::Duration;

#[tokio::test]
async fn server_native_blocked_and_cancelled_responses_settle_without_carrier_failure() {
    tokio::time::timeout(Duration::from_secs(5), async {
        let limits = CodecLimits::default();
        let mux = MuxLimits {
            max_payload_bytes: 2048,
            max_datagram_queue_bytes: 4096,
            max_reliable_relay_chunk_bytes: 2048,
            ..MuxLimits::default()
        };
        let server = Endpoint::bind_server(
            "127.0.0.1:0".parse().unwrap(),
            &crate::transport::encrypted::test_server_tls_config(),
            transport::test_candidate_verifier(),
            mux,
        )
        .await
        .unwrap();
        let client = Endpoint::bind_client(
            "127.0.0.1:0".parse().unwrap(),
            &crate::transport::encrypted::test_client_tls_config(),
            transport::test_candidate_selector(),
            mux,
        )
        .await
        .unwrap();
        let (client_connection, server_connection) = tokio::join!(
            client.connect(server.local_addr().unwrap()),
            server.accept(),
        );
        let client_connection = client_connection.unwrap();
        let server_connection = server_connection.unwrap();
        let (client_stream, server_stream) =
            tokio::join!(client_connection.open_bi(), server_connection.accept_bi(),);
        let (mut client_send, mut client_recv) = client_stream.unwrap();
        let (mut server_send, mut server_recv) = server_stream.unwrap();
        transport::write_frame(
            &mut client_send,
            &Frame::OpenDatagramFlow {
                flow_id: DatagramFlowId(42),
                target: TargetAddr::Ip("127.0.0.1:53".parse().unwrap()),
            },
            limits,
        )
        .await
        .unwrap();
        assert!(matches!(
            transport::read_frame(&mut server_recv, limits)
                .await
                .unwrap(),
            Frame::OpenDatagramFlow {
                flow_id: DatagramFlowId(42),
                ..
            }
        ));
        transport::write_frame(&mut server_send, &Frame::Pong { nonce: 1 }, limits)
            .await
            .unwrap();
        assert_eq!(
            transport::read_frame(&mut client_recv, limits)
                .await
                .unwrap(),
            Frame::Pong { nonce: 1 }
        );
        let native = server_send.native_connection_for_test();
        let quarter = server_send.request_stream_id() / 4;
        assert!(quarter < 64);
        let mut send = UdpPathSendStream::from_transport_for_test(server_send);
        let deadline = tokio::time::Instant::now() + Duration::from_secs(30);
        let warm = Frame::DatagramData {
            flow_id: DatagramFlowId(42),
            datagram_id: DatagramId(999),
            ttl_ms: 30_000,
            payload: Bytes::from_static(b"warm"),
        };
        let (guard, receipt) = ServerDatagramWriteGuard::new(Arc::new(tokio::sync::Notify::new()));
        write_server_udp_datagram_response(&mut send, &warm, limits, deadline, guard)
            .await
            .unwrap();
        assert_eq!(
            receipt.outcome(),
            Some(ServerDatagramWriteOutcome::Admitted)
        );
        assert!(matches!(
            transport::read_frame(&mut client_recv, limits)
                .await
                .unwrap(),
            Frame::DatagramData {
                datagram_id: DatagramId(999),
                ..
            }
        ));

        // A complete multipart group exceeding the configured native queue is
        // a structural refusal with actual geometry and exact batch charge.
        let oversize_payload = vec![b'B'; mux.max_datagram_queue_bytes + 1];
        let oversized = Frame::DatagramData {
            flow_id: DatagramFlowId(42), datagram_id: DatagramId(1001), ttl_ms: 30_000,
            payload: Bytes::from(oversize_payload),
        };
        let before_oversized = native.datagram_send_buffer_space();
        let (guard, oversized_receipt) = ServerDatagramWriteGuard::new(Arc::new(tokio::sync::Notify::new()));
        let mut oversized_write = Box::pin(write_server_udp_datagram_response(
            &mut send, &oversized, limits, deadline, guard));
        assert!(matches!(futures::poll!(&mut oversized_write),
            std::task::Poll::Ready(Ok(ServerDatagramWriteOutcome::NotAdmitted))));
        drop(oversized_write);
        let Some(ServerDatagramWriteRefusal::NativeQueueTooSmall(oversized_cursor)) = oversized_receipt.refusal() else {
            panic!("actual multipart batch exceeds native queue independent of current occupancy");
        };
        let oversized_evidence = oversized_receipt.native_refusal().unwrap();
        assert_eq!(oversized_evidence.capacity(), &oversized_cursor);
        let actual_plan = oversized_evidence.geometry().plan(mux.max_datagram_queue_bytes + 1, &oversized_cursor).unwrap();
        assert!(actual_plan.fragment_count() > 1);
        assert_eq!(oversized_evidence.charge(), Some(actual_plan.timed_charge()));
        assert_eq!(native.datagram_send_buffer_space(), before_oversized);

        // Derive the first >64-fragment payload from this actual writer's
        // immutable geometry and captured native maximum. This avoids assumed
        // envelope overhead, MTU mutation, or an oversized arbitrary payload.
        let source = send.datagram_response_source(limits).unwrap();
        let sizing = source.geometry().sizing_capacity().clone();
        let mut lower = 0usize;
        let mut upper = limits.max_payload_bytes;
        assert!(matches!(source.geometry().plan(upper, &sizing),
            Err(transport::NativeDatagramPlanRefusal::FragmentCount)));
        while lower < upper {
            let middle = lower + (upper - lower) / 2;
            match source.geometry().plan(middle, &sizing) {
                Ok(_) => lower = middle + 1,
                Err(transport::NativeDatagramPlanRefusal::FragmentCount) => upper = middle,
                Err(other) => panic!("unexpected actual geometry boundary: {other:?}"),
            }
        }
        assert!(lower > 0);
        assert_eq!(source.geometry().plan(lower - 1, &sizing).unwrap().fragment_count(), 64);
        assert!(matches!(source.geometry().plan(lower, &sizing),
            Err(transport::NativeDatagramPlanRefusal::FragmentCount)));
        let too_fragmented = Frame::DatagramData {
            flow_id: DatagramFlowId(42), datagram_id: DatagramId(1002), ttl_ms: 30_000,
            payload: Bytes::from(vec![b'F'; lower]),
        };
        let before_fragments = native.datagram_send_buffer_space();
        let (guard, fragment_receipt) = ServerDatagramWriteGuard::new(Arc::new(tokio::sync::Notify::new()));
        let mut fragment_write = Box::pin(write_server_udp_datagram_response(
            &mut send, &too_fragmented, limits, deadline, guard));
        assert!(matches!(futures::poll!(&mut fragment_write),
            std::task::Poll::Ready(Ok(ServerDatagramWriteOutcome::NotAdmitted))));
        drop(fragment_write);
        let Some(ServerDatagramWriteRefusal::NativePayloadTooLarge(Some(refused))) = fragment_receipt.refusal() else {
            panic!("actual geometry rejection must retain sizing/native authority");
        };
        let evidence = fragment_receipt.native_refusal().unwrap();
        assert_eq!(evidence.capacity(), &refused);
        assert_eq!(refused, sizing);
        assert!(source.geometry().same_framing(evidence.geometry()));
        assert_eq!(evidence.charge(), None, "no full native preflight exists for rejected geometry");
        assert_eq!(native.datagram_send_buffer_space(), before_fragments);
        assert_eq!(sizing.current().unwrap(), sizing, "geometry refusal cannot manufacture release progress");
        assert!(native.close_reason().is_none());

        // A codec refusal never fabricates a native charge/cursor.
        let tiny_codec = CodecLimits { max_payload_bytes: 1, ..limits };
        let (guard, codec_receipt) = ServerDatagramWriteGuard::new(Arc::new(tokio::sync::Notify::new()));
        let mut codec_write = Box::pin(write_server_udp_datagram_response(
            &mut send, &warm, tiny_codec, deadline, guard));
        assert!(matches!(futures::poll!(&mut codec_write),
            std::task::Poll::Ready(Ok(ServerDatagramWriteOutcome::NotAdmitted))));
        drop(codec_write);
        assert_eq!(codec_receipt.refusal(), Some(ServerDatagramWriteRefusal::NativePayloadTooLarge(None)));
        assert!(codec_receipt.native_refusal().is_none());
        assert_eq!(native.datagram_send_buffer_space(), before_oversized);

        // No driver poll occurs during this synchronous fill and first writer poll.
        // Valid existing MPP envelopes prevent malformed filler from affecting H3.
        let maximum = native.max_datagram_size().unwrap();
        let mut filler_id = 0u64;
        loop {
            let available = native.datagram_send_buffer_space();
            if available < 30 {
                break;
            }
            let length = available.min(maximum);
            let payload = length - 30;
            let mut packet = Vec::with_capacity(length);
            packet.push(quarter as u8);
            packet.push(1);
            packet.extend_from_slice(&42u64.to_be_bytes());
            packet.extend_from_slice(&filler_id.to_be_bytes());
            packet.extend_from_slice(&30_000u32.to_be_bytes());
            packet.extend_from_slice(&0u16.to_be_bytes());
            packet.extend_from_slice(&1u16.to_be_bytes());
            packet.extend_from_slice(&(payload as u32).to_be_bytes());
            packet.resize(length, 0);
            native.send_datagram(packet.into()).unwrap();
            filler_id += 1;
        }
        assert!(filler_id > 0);
        let before = native.datagram_send_buffer_space();
        let frame = Frame::DatagramData {
            flow_id: DatagramFlowId(42),
            datagram_id: DatagramId(1000),
            ttl_ms: 30_000,
            payload: Bytes::from_static(b"response after pressure"),
        };
        let (guard, receipt) = ServerDatagramWriteGuard::new(Arc::new(tokio::sync::Notify::new()));
        let mut write = Box::pin(write_server_udp_datagram_response(
            &mut send, &frame, limits, deadline, guard,
        ));
        assert!(matches!(
            futures::poll!(&mut write),
            std::task::Poll::Ready(Ok(ServerDatagramWriteOutcome::NotAdmitted))
        ));
        drop(write);
        assert_eq!(
            receipt.outcome(),
            Some(ServerDatagramWriteOutcome::NotAdmitted)
        );
        assert_eq!(native.datagram_send_buffer_space(), before);
        assert!(native.close_reason().is_none());
        let Some(ServerDatagramWriteRefusal::NativeBlocked(cursor)) = receipt.refusal() else {
            panic!("actual atomic refusal must retain its same-lock native cursor");
        };
        let evidence = receipt.native_refusal().expect("actual atomic refusal includes producer evidence");
        assert_eq!(evidence.capacity(), &cursor);
        let source = send.datagram_response_source(limits).unwrap();
        assert!(source.geometry().same_framing(evidence.geometry()));
        let expected = source.geometry().plan(b"response after pressure".len(), &cursor).unwrap();
        assert_eq!(evidence.charge(), Some(expected.timed_charge()));
        if std::env::var_os("MPTUNNEL_TEST_RECEIPT_COST").is_some() {
            crate::runtime::path::datagram_write::native_receipt_cost_for_test(&evidence);
        }
        // Inject only malformed receipt handoffs, using the actual refusal
        // as the positive control. Missing/foreign evidence is a typed internal
        // error, never a panic or forged native capacity authorization.
        for fault in 0..4 {
            let mut observation = transport::ObservedNativeDatagramAdmission {
                admission: transport::NativeDatagramAdmission::Blocked,
                capacity: Some(cursor.clone()), geometry: Some(evidence.geometry().clone()),
                charge: evidence.charge(),
            };
            match fault {
                0 => observation.capacity = None,
                1 => observation.geometry = None,
                2 => observation.charge = None,
                _ => observation.geometry = Some(client_send.native_datagram_encoding_geometry(limits).unwrap()),
            }
            let (mut guard, failed) = ServerDatagramWriteGuard::new(Arc::new(tokio::sync::Notify::new()));
            assert!(guard.try_start(deadline));
            assert!(matches!(guard.not_admitted_observed(
                ServerDatagramWriteRefusal::NativeBlocked(cursor.clone()), observation),
                Err(RuntimeError::Protocol(_))));
            assert_eq!(failed.refusal(), Some(ServerDatagramWriteRefusal::OperationFailed));
            assert!(failed.native_refusal().is_none());
        }
        assert_eq!(native.datagram_send_buffer_space(), before);
        assert_eq!(cursor.current().unwrap(), cursor, "receipt processing cannot manufacture native progress");
        let native_progress = cursor.changed();
        tokio::pin!(native_progress);
        let native_capability = cursor.capability_changed();
        tokio::pin!(native_capability);
        assert!(futures::poll!(&mut native_progress).is_pending());
        assert!(futures::poll!(&mut native_capability).is_pending());

        let (guard, receipt) = ServerDatagramWriteGuard::new(Arc::new(tokio::sync::Notify::new()));
        drop(receipt); // Cache ACK/eviction/expiry while still Queued.
        write_server_udp_datagram_response(&mut send, &frame, limits, deadline, guard)
            .await
            .unwrap();
        assert_eq!(native.datagram_send_buffer_space(), before);
        assert!(
            futures::poll!(&mut native_progress).is_pending(),
            "own receipt cancellation is not native capacity progress"
        );
        assert!(futures::poll!(&mut native_capability).is_pending());
        udp_path_write_frame(&mut send, &Frame::Ping { nonce: 2 }, limits)
            .await
            .unwrap();
        loop {
            if transport::read_frame(&mut client_recv, limits)
                .await
                .unwrap()
                == (Frame::Ping { nonce: 2 })
            {
                break;
            }
        }
        let advanced = native_progress.await.unwrap();
        assert!(cursor.same_connection(&advanced));
        assert_ne!(
            cursor, advanced,
            "real packetization releases native custody without another request"
        );
        while native.datagram_send_buffer_space() < 30 + b"response after pressure".len() {
            tokio::task::yield_now().await;
        }
        let (guard, receipt) = ServerDatagramWriteGuard::new(Arc::new(tokio::sync::Notify::new()));
        write_server_udp_datagram_response(&mut send, &frame, limits, deadline, guard)
            .await
            .unwrap();
        assert_eq!(
            receipt.outcome(),
            Some(ServerDatagramWriteOutcome::Admitted)
        );
        loop {
            if matches!(transport::read_frame(&mut client_recv, limits).await.unwrap(),
                Frame::DatagramData { datagram_id: DatagramId(1000), payload, .. }
                    if payload == Bytes::from_static(b"response after pressure"))
            {
                break;
            }
        }
        assert!(native.close_reason().is_none());

        // A real command is queued while authorized; actual peer Close is
        // decoded before the writer begins. Ending just this request-flow's
        // native authorization must not become a connection failure.
        let (commands, mut receivers) = reliable_path_command_channels(1);
        // Bind the producer descriptor through real registry-issued route
        // authority, retaining every exact registration/attachment fence.
        let registry = Arc::new(crate::runtime::stream::ServerReliableStreamRegistry::new(8));
        let owner = registry.path_port();
        let session_id = crate::protocol::SessionId(445);
        let registration = owner.register_carrier_path_with_observed_peer_and_authority(
            session_id, crate::protocol::UnderlayProtocol::Udp, crate::protocol::PathId(1),
            crate::protocol::ConfiguredMemberSlot(1), crate::runtime::path::ServerLocalPathProperties::default(),
            crate::protocol::PathUsage::Available, 1, crate::product::PrincipalPermit::for_test("native-source-fixture"),
            crate::runtime::path::ServerCarrierPeer::fixed("203.0.113.7:51000".parse().unwrap()), None,
        ).unwrap();
        let flow = crate::runtime::path::ServerDatagramFlowAuthority::for_slot(
            &owner, session_id, DatagramFlowId(42), Arc::new(()),
            Arc::new(std::sync::atomic::AtomicBool::new(false)), registration.session_retirement(),
            owner.session_execution_domain(session_id).unwrap(),
        ).unwrap();
        let attachment = crate::runtime::path::ServerDatagramAttachmentLifetime::new();
        let carrier = owner.datagram_carrier_authority(&registration).unwrap()
            .bind_quic_commands(commands.clone(), send.datagram_response_source(limits).unwrap()).unwrap();
        let route = carrier.bind_flow(&flow, &attachment).unwrap();
        assert_eq!(route.source_end(), None);
        assert!(route.native_encoding_geometry().unwrap().same_framing(evidence.geometry()));
        let (guard, receipt) = ServerDatagramWriteGuard::new(Arc::new(tokio::sync::Notify::new()));
        commands.try_reserve_admitted_frame(frame.clone(), crate::scheduler::TrafficClass::RealtimeDatagram)
            .unwrap().commit_server_datagram(deadline, guard);
        transport::write_frame(&mut client_send, &Frame::DatagramClose { flow_id: DatagramFlowId(42) }, limits).await.unwrap();
        assert_eq!(transport::read_frame(&mut server_recv, limits).await.unwrap(),
            Frame::DatagramClose { flow_id: DatagramFlowId(42) });
        let command = recv_reliable_path_command(&mut receivers).await.unwrap();
        let pending = reliable_path_command_pending_bytes(&command);
        let ReliablePathCommand::SendServerDatagram { frame, expires_at, settlement } = command else { panic!("queued response command"); };
        let space = native.datagram_send_buffer_space();
        assert_eq!(write_server_udp_datagram_response(&mut send, &frame, limits, expires_at, settlement).await.unwrap(),
            ServerDatagramWriteOutcome::NotAdmitted);
        receivers.release_pending_command_bytes(pending);
        assert_eq!(receipt.refusal(), Some(ServerDatagramWriteRefusal::Abandoned));
        assert_eq!(route.source_end(), Some(crate::runtime::path::ServerDatagramResponseSourceEnd::QuicLogicalClosed));
        assert_eq!(native.datagram_send_buffer_space(), space);
        assert!(native.close_reason().is_none());

        let sibling = DatagramFlowId(43);
        transport::write_frame(&mut client_send, &Frame::OpenDatagramFlow {
            flow_id: sibling, target: TargetAddr::Ip("127.0.0.1:54".parse().unwrap()),
        }, limits).await.unwrap();
        assert!(matches!(transport::read_frame(&mut server_recv, limits).await.unwrap(),
            Frame::OpenDatagramFlow { flow_id, .. } if flow_id == sibling));
        let sibling_response = Frame::DatagramData {
            flow_id: sibling, datagram_id: DatagramId(1001), ttl_ms: 30_000,
            payload: Bytes::from_static(b"healthy sibling after peer Close"),
        };
        let (guard, receipt) = ServerDatagramWriteGuard::new(Arc::new(tokio::sync::Notify::new()));
        write_server_udp_datagram_response(&mut send, &sibling_response, limits, deadline, guard).await.unwrap();
        assert_eq!(receipt.outcome(), Some(ServerDatagramWriteOutcome::Admitted));
        assert!(matches!(transport::read_frame(&mut client_recv, limits).await.unwrap(),
            Frame::DatagramData { flow_id, datagram_id: DatagramId(1001), payload, .. }
                if flow_id == sibling && payload == Bytes::from_static(b"healthy sibling after peer Close")));
        assert!(native.close_reason().is_none());

        // Construct the same resource owner captured by a retained operation,
        // then drop that operation before its first poll. An unanswered H3
        // request must be explicitly cancelled, never the generic public404.
        let (mut unopened_send, mut unopened_recv) = client_connection.open_bi().await.unwrap();
        transport::write_frame(&mut unopened_send, &Frame::OpenDatagramFlow {
            flow_id: DatagramFlowId(44), target: TargetAddr::Ip("127.0.0.1:55".parse().unwrap()),
        }, limits).await.unwrap();
        let (unanswered_send, mut unanswered_recv) = server_connection.accept_bi().await.unwrap();
        assert!(matches!(transport::read_frame(&mut unanswered_recv, limits).await.unwrap(), Frame::OpenDatagramFlow { .. }));
        let (_command_sender, command_receiver) = reliable_path_command_channels(1);
        let mut resources = ServerUdpDatagramWriterResources {
            send: UdpPathSendStream::from_transport_for_test(unanswered_send),
            commands: command_receiver, pending_frames: Vec::new(),
        };
        let operation = Box::pin(async move {
            let result = udp_path_write_frame(&mut resources.send, &Frame::Pong { nonce: 44 }, limits).await;
            drop(resources);
            result
        });
        drop(operation);
        let result = transport::read_frame(&mut unopened_recv, limits).await;
        assert!(matches!(&result, Err(transport::QuicCarrierError::H3Stream(
            h3::error::StreamError::RemoteTerminate { code })) if *code == h3::error::Code::H3_REQUEST_CANCELLED),
            "unpolled owned writer cancels exactly its unanswered request: {result:?}");
        udp_path_write_frame(&mut send, &Frame::Ping { nonce: 45 }, limits).await.unwrap();
        assert_eq!(transport::read_frame(&mut client_recv, limits).await.unwrap(), Frame::Ping { nonce: 45 });
        assert!(native.close_reason().is_none());
    })
    .await
    .expect("bounded local QUIC response settlement fixture");
}
