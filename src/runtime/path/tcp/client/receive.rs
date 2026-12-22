//! Inbound reliable TCP frame classification and delegation.
//!
//! This owner validates path-level frame roles, then delegates product stream
//! lifecycle and typed capacity receipts to their respective state owners.

use super::capacity::handle_client_tcp_capacity_frame;
use super::datagram::ClientTcpDatagramState;
use super::state::{ClientTcpPathConnection, ClientTcpPathSessionRuntime};
use super::stream::{
    ClientTcpPathStreams, expire_client_tcp_pending_opens, handle_client_tcp_stream_frame,
};
use crate::protocol::{Frame, StreamId, UnderlayProtocol};
use crate::runtime::error::RuntimeError;
use crate::runtime::path::peer_round_trip::PeerRoundTripSource;
use crate::runtime::path::proof::path_proof_ack_frame;
use crate::runtime::path::received::ReceivedPathFrame;
use crate::runtime::recent_ids::RecentIdCache;

fn client_tcp_inbound_frame_is_product_stream(frame: &Frame) -> bool {
    matches!(
        frame,
        Frame::StreamMaxData { .. }
            | Frame::StreamReset { .. }
            | Frame::StreamData { .. }
            | Frame::StreamAck { .. }
            | Frame::StreamFeedbackProbe { .. }
            | Frame::StreamFeedbackReceipt { .. }
            | Frame::StreamRequalifyData { .. }
            | Frame::StreamRequalifyAck { .. }
            | Frame::StreamFin { .. }
            | Frame::StreamDetach { .. }
    )
}

pub(in crate::runtime::path::tcp) async fn handle_client_tcp_path_frame(
    frame: ReceivedPathFrame,
    connection: &mut ClientTcpPathConnection,
    commands: Option<&mut crate::runtime::path::commands::ReliablePathCommandReceivers>,
    streams: &mut ClientTcpPathStreams,
    closed_streams: &mut RecentIdCache<StreamId>,
    datagrams: &mut ClientTcpDatagramState,
    runtime: &ClientTcpPathSessionRuntime,
) -> Result<(), RuntimeError> {
    // Keep absolute decode expiry and physical credit across this possible await.
    expire_client_tcp_pending_opens(runtime.mux_limits, connection, streams, closed_streams)
        .await?;
    let frame = match frame {
        ReceivedPathFrame::Datagram(data) => {
            runtime.observe_sender_transport_state_on_inbound(connection);
            // route_inbound checks the original deadline again after the await.
            return datagrams.route_inbound(ReceivedPathFrame::Datagram(data));
        }
        ReceivedPathFrame::Frame(frame) => frame,
    };
    let path_id = runtime.path_id();
    match &frame {
        Frame::PathCapacityData { .. }
        | Frame::PathCapacityFinish { .. }
        | Frame::PathCapacityReceipt { .. } => {}
        Frame::PathProofAck {
            path_id: proof_path_id,
            ..
        } if *proof_path_id == path_id => {
            runtime.observe_sender_transport_state(connection, true);
        }
        _ => runtime.observe_sender_transport_state_on_inbound(connection),
    }
    match frame {
        frame if client_tcp_inbound_frame_is_product_stream(&frame) => {
            handle_client_tcp_stream_frame(frame, connection, streams, closed_streams, runtime)
                .await
        }
        frame @ (Frame::DatagramData { .. }
        | Frame::DatagramFeedback { .. }
        | Frame::DatagramClose { .. }) => datagrams.route_inbound(ReceivedPathFrame::Frame(frame)),
        frame @ (Frame::IpTunnelReady { .. }
        | Frame::IpPacket { .. }
        | Frame::IpTunnelClose { .. }) => {
            let packet_data = matches!(frame, Frame::IpPacket { .. });
            let result = runtime
                .ip_tunnels
                .route(crate::runtime::tun_l3::ClientIpTunnelEvent {
                    path: crate::model::path::RelayPathKey {
                        underlay: UnderlayProtocol::Tcp,
                        index: runtime.path_index,
                    },
                    path_instance_id: connection.path_instance_id,
                    frame,
                });
            match result {
                Err(RuntimeError::SenderServiceBlocked) if packet_data => Ok(()),
                result => result,
            }
        }
        Frame::Ping { nonce } => {
            connection
                .carrier
                .writer
                .write_frame(&Frame::Pong { nonce })
                .await?;
            connection.carrier.writer.flush().await?;
            Ok(())
        }
        Frame::PathProofData {
            path_id: proof_path_id,
            proof_id,
            payload,
        } if proof_path_id == path_id => {
            connection
                .carrier
                .writer
                .write_frame(&path_proof_ack_frame(path_id, proof_id, payload.len()))
                .await?;
            connection.carrier.writer.flush().await?;
            Ok(())
        }
        Frame::PathProofAck {
            path_id: proof_path_id,
            proof_id,
            payload_bytes,
        } if proof_path_id == path_id => {
            let now = std::time::Instant::now();
            if let Some(receipt) =
                connection
                    .peer_service
                    .acknowledge(path_id, proof_id, payload_bytes, now)
            {
                // A post-input transaction can run before the next
                // receive. Publish this prefix before that handoff.
                if let Some(commands) = commands {
                    commands.publish_tcp_peer_service(
                        connection.path_instance_id,
                        connection.peer_service.snapshot(),
                        connection.peer_service.custody(),
                    );
                }
                // A separated request can be the only fresh exchange on a
                // recovered carrier. Preserve its timing without granting
                // path validation, Product qualification or another receipt.
                if let Some(rtt) = receipt.unloaded_rtt {
                    connection
                        .carrier
                        .peer_timing
                        .record(rtt, now, PeerRoundTripSource::PathProof);
                }
                return Ok(());
            }
            if let Some(observation) =
                connection
                    .path_proofs
                    .acknowledge(path_id, proof_id, payload_bytes)
            {
                let _ = runtime.state.mutate_path_model(
                    crate::model::path::RelayPathKey {
                        underlay: crate::protocol::UnderlayProtocol::Tcp,
                        index: runtime.path_index,
                    },
                    |record| {
                        record.mark_path_proof_success(connection.path_instance_id, observation)
                    },
                );
            }
            Ok(())
        }
        frame @ (Frame::PathCapacityData { .. }
        | Frame::PathCapacityFinish { .. }
        | Frame::PathCapacityReceipt { .. }) => {
            handle_client_tcp_capacity_frame(frame, connection, runtime).await
        }
        Frame::Pong { .. } => Err(RuntimeError::Protocol(
            "TCP path heartbeat response bypassed authenticated observer",
        )),
        Frame::PathStatus {
            path_id: status_path_id,
            sequence,
            usage,
        } if status_path_id == path_id => {
            if runtime.state.update_peer_path_usage(
                UnderlayProtocol::Tcp,
                runtime.path_index,
                connection.path_instance_id,
                sequence,
                usage,
            ) {
                connection.startup_snapshot.peer_usage = Some(usage);
            }
            Ok(())
        }
        Frame::PathStatus { .. } => Err(RuntimeError::Protocol(
            "TCP path usage advertisement path mismatch",
        )),
        Frame::PeerStatusRequest { request_id } => {
            let response =
                connection
                    .peer_status
                    .response_frame(request_id, runtime.codec_limits, || {
                        runtime.peer_status_snapshot.snapshot()
                    });
            connection.carrier.writer.write_frame(&response).await?;
            connection.carrier.writer.flush().await?;
            Ok(())
        }
        Frame::PeerStatusResponse {
            request_id,
            code,
            paths,
        } => {
            let _ = connection
                .peer_status
                .receive_response(request_id, code, paths);
            Ok(())
        }
        Frame::SessionClose { reason } => {
            let reason = runtime.state.session_lifecycle().retire(reason);
            Err(RuntimeError::RemoteClosed(reason))
        }
        Frame::PathDrain { .. } => Err(RuntimeError::Protocol(
            "TCP client received peer path drain request",
        )),
        Frame::PathClose { .. } => Err(RuntimeError::Protocol(
            "TCP path close preceded a client drain request",
        )),
        Frame::OpenIpTunnel { .. } => Err(RuntimeError::Protocol(
            "TCP client received IP tunnel open request",
        )),
        _ => Err(RuntimeError::Protocol("unexpected TCP path session frame")),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use bytes::Bytes;

    #[test]
    fn idle_tcp_receive_routes_feedback_markers_to_the_logical_stream_owner() {
        let stream_id = StreamId(74);
        for frame in [
            Frame::StreamFeedbackProbe {
                stream_id,
                token: 7,
                max_offset: 11,
            },
            Frame::StreamFeedbackReceipt {
                stream_id,
                token: 7,
            },
        ] {
            assert!(client_tcp_inbound_frame_is_product_stream(&frame));
        }
    }

    #[test]
    fn idle_tcp_receive_classifies_both_requalification_frames_as_product_stream_work() {
        let stream_id = StreamId(73);
        assert!(client_tcp_inbound_frame_is_product_stream(
            &Frame::StreamRequalifyData {
                stream_id,
                probe_id: 61,
                offset: 0,
                payload: Bytes::from_static(b"probe"),
            }
        ));
        assert!(client_tcp_inbound_frame_is_product_stream(
            &Frame::StreamRequalifyAck {
                stream_id,
                probe_id: 61,
                offset: 0,
                payload_bytes: 5,
            }
        ));
    }
}
