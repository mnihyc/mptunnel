//! Shared encrypted TCP I/O primitives.
//!
//! Both TCP roles use the same framed halves and close classification; keeping
//! them here prevents client policy from becoming an accidental server API.

#[cfg(feature = "lab-diagnostics")]
use crate::lab_diagnostics::lab_perf_record;
use crate::protocol::Frame;
#[cfg(feature = "lab-diagnostics")]
use crate::protocol::frame::reliable_path_frame_pacing_bytes;
use crate::transport::encrypted::{
    EncryptedFramedReader, EncryptedFramedTransportError, EncryptedFramedWriter,
};
#[cfg(feature = "lab-diagnostics")]
use std::time::Instant;
use tokio::net::TcpStream;
use tokio::sync::{mpsc, oneshot};

pub(in crate::runtime) type EncryptedTcpReader = EncryptedFramedReader<TcpStream>;
pub(in crate::runtime) type EncryptedTcpWriter = EncryptedFramedWriter<TcpStream>;

/// Decides whether an authenticated frame enters the bounded actor queue.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(in crate::runtime::path::tcp) enum AuthenticatedFrameDisposition {
    Forward,
    Consume,
}

/// Observes an authenticated frame and may consume it before bounded actor
/// delivery. This is used for carrier-local control that must not wait behind
/// an actor blocked on ordered writes.
#[cfg(test)]
pub(in crate::runtime::path::tcp) fn spawn_encrypted_tcp_reader_with_filtered_observer<Observe>(
    reader: EncryptedTcpReader,
    queue_size: usize,
    observe: Observe,
) -> mpsc::Receiver<Result<Frame, EncryptedFramedTransportError>>
where
    Observe: FnMut(&Frame) -> AuthenticatedFrameDisposition + Send + 'static,
{
    spawn_encrypted_tcp_reader_mapped(reader, queue_size, observe, |frame, _| Some(frame))
}

pub(in crate::runtime::path::tcp) fn spawn_encrypted_tcp_reader_with_received_observer<Observe>(
    reader: EncryptedTcpReader,
    queue_size: usize,
    max_payload: usize,
    observe: Observe,
) -> crate::runtime::path::received::PathFrameReceiver<EncryptedFramedTransportError>
where
    Observe: FnMut(&Frame) -> AuthenticatedFrameDisposition + Send + 'static,
{
    use crate::runtime::path::received::{InputInbox, PathFrameReceiver, ReceivedPathFrame};
    let inbox = InputInbox::new(queue_size, max_payload);
    PathFrameReceiver::new(spawn_encrypted_tcp_reader_mapped(
        reader,
        queue_size,
        observe,
        move |frame, at| inbox.admit(ReceivedPathFrame::decoded_at(frame, at)),
    ))
}

pub(in crate::runtime::path::tcp) fn spawn_encrypted_tcp_reader_mapped<Observe, T, Map>(
    mut reader: EncryptedTcpReader,
    queue_size: usize,
    mut observe: Observe,
    mut map: Map,
) -> mpsc::Receiver<Result<T, EncryptedFramedTransportError>>
where
    Observe: FnMut(&Frame) -> AuthenticatedFrameDisposition + Send + 'static,
    T: Send + 'static,
    Map: FnMut(Frame, Option<tokio::time::Instant>) -> Option<T> + Send + 'static,
{
    let (frames_tx, frames_rx) = mpsc::channel(queue_size);
    tokio::spawn(async move {
        loop {
            let frame = tokio::select! {
                _ = frames_tx.closed() => break,
                frame = reader.read_frame() => frame,
            };
            let decoded_at =
                matches!(&frame, Ok(Frame::DatagramData { .. })).then(tokio::time::Instant::now);
            let disposition = if let Ok(frame) = frame.as_ref() {
                observe(frame)
            } else {
                AuthenticatedFrameDisposition::Forward
            };
            let done = frame.is_err();
            if disposition == AuthenticatedFrameDisposition::Consume {
                continue;
            }
            #[cfg(feature = "lab-diagnostics")]
            let bytes = frame
                .as_ref()
                .ok()
                .map(reliable_path_frame_pacing_bytes)
                .unwrap_or(0);
            #[cfg(feature = "lab-diagnostics")]
            let started = Instant::now();
            let frame = match frame {
                Ok(frame) => match map(frame, decoded_at) {
                    Some(frame) => Ok(frame),
                    None => continue,
                },
                Err(error) => Err(error),
            };
            let send_result = frames_tx.send(frame).await;
            #[cfg(feature = "lab-diagnostics")]
            lab_perf_record("runtime.tcp_reader.queue_send", started.elapsed(), bytes);
            if send_result.is_err() || done {
                break;
            }
        }
    });
    frames_rx
}

/// Separates successful ordered frames from the server's owned native result.
///
/// The exact transport error is published before the terminal callback freezes
/// Product admission. A consumer observing that failure fence can therefore
/// recover its owned result even if it polled the result plane before publication.
/// A full ordered frame queue cannot delay this terminal publication.
#[cfg(test)]
pub(in crate::runtime) fn spawn_encrypted_tcp_reader_with_terminal_result<
    Observe,
    ObserveTerminal,
>(
    reader: EncryptedTcpReader,
    queue_size: usize,
    mut observe: Observe,
    observe_terminal: ObserveTerminal,
) -> (
    mpsc::Receiver<Result<Frame, EncryptedFramedTransportError>>,
    oneshot::Receiver<EncryptedFramedTransportError>,
)
where
    Observe: FnMut(&Frame) + Send + 'static,
    ObserveTerminal: FnMut() + Send + 'static,
{
    spawn_encrypted_tcp_reader_with_filtered_terminal_result(
        reader,
        queue_size,
        move |frame| {
            observe(frame);
            AuthenticatedFrameDisposition::Forward
        },
        observe_terminal,
    )
}

/// Terminal-result reader with an authenticated pre-queue consume boundary.
/// Existing terminal publication ordering is preserved for transport errors.
#[cfg(test)]
pub(in crate::runtime::path::tcp) fn spawn_encrypted_tcp_reader_with_filtered_terminal_result<
    Observe,
    ObserveTerminal,
>(
    reader: EncryptedTcpReader,
    queue_size: usize,
    observe: Observe,
    observe_terminal: ObserveTerminal,
) -> (
    mpsc::Receiver<Result<Frame, EncryptedFramedTransportError>>,
    oneshot::Receiver<EncryptedFramedTransportError>,
)
where
    Observe: FnMut(&Frame) -> AuthenticatedFrameDisposition + Send + 'static,
    ObserveTerminal: FnMut() + Send + 'static,
{
    spawn_encrypted_tcp_reader_terminal_mapped(
        reader,
        queue_size,
        observe,
        observe_terminal,
        |frame, _| Some(frame),
    )
}

pub(in crate::runtime::path::tcp) fn spawn_encrypted_tcp_reader_with_received_terminal_result<
    Observe,
    ObserveTerminal,
>(
    reader: EncryptedTcpReader,
    queue_size: usize,
    max_payload: usize,
    observe: Observe,
    observe_terminal: ObserveTerminal,
) -> (
    crate::runtime::path::received::PathFrameReceiver<EncryptedFramedTransportError>,
    oneshot::Receiver<EncryptedFramedTransportError>,
)
where
    Observe: FnMut(&Frame) -> AuthenticatedFrameDisposition + Send + 'static,
    ObserveTerminal: FnMut() + Send + 'static,
{
    use crate::runtime::path::received::{InputInbox, PathFrameReceiver, ReceivedPathFrame};
    let inbox = InputInbox::new(queue_size, max_payload);
    let (frames, terminal) = spawn_encrypted_tcp_reader_terminal_mapped(
        reader,
        queue_size,
        observe,
        observe_terminal,
        move |frame, at| inbox.admit(ReceivedPathFrame::decoded_at(frame, at)),
    );
    (PathFrameReceiver::new(frames), terminal)
}

pub(in crate::runtime::path::tcp) fn spawn_encrypted_tcp_reader_terminal_mapped<
    Observe,
    ObserveTerminal,
    T,
    Map,
>(
    mut reader: EncryptedTcpReader,
    queue_size: usize,
    mut observe: Observe,
    mut observe_terminal: ObserveTerminal,
    mut map: Map,
) -> (
    mpsc::Receiver<Result<T, EncryptedFramedTransportError>>,
    oneshot::Receiver<EncryptedFramedTransportError>,
)
where
    Observe: FnMut(&Frame) -> AuthenticatedFrameDisposition + Send + 'static,
    ObserveTerminal: FnMut() + Send + 'static,
    T: Send + 'static,
    Map: FnMut(Frame, Option<tokio::time::Instant>) -> Option<T> + Send + 'static,
{
    let (frames_tx, frames_rx) = mpsc::channel(queue_size);
    let (terminal_tx, terminal_rx) = oneshot::channel();
    tokio::spawn(async move {
        loop {
            let frame = tokio::select! {
                _ = frames_tx.closed() => break,
                frame = reader.read_frame() => frame,
            };
            match frame {
                Ok(frame) => {
                    let decoded_at = matches!(&frame, Frame::DatagramData { .. })
                        .then(tokio::time::Instant::now);
                    if observe(&frame) == AuthenticatedFrameDisposition::Consume {
                        continue;
                    }
                    #[cfg(feature = "lab-diagnostics")]
                    let bytes = reliable_path_frame_pacing_bytes(&frame);
                    #[cfg(feature = "lab-diagnostics")]
                    let started = Instant::now();
                    let Some(frame) = map(frame, decoded_at) else {
                        continue;
                    };
                    let send_result = frames_tx.send(Ok(frame)).await;
                    #[cfg(feature = "lab-diagnostics")]
                    lab_perf_record("runtime.tcp_reader.queue_send", started.elapsed(), bytes);
                    if send_result.is_err() {
                        break;
                    }
                }
                Err(error) => {
                    let _ = terminal_tx.send(error);
                    // Fence admission even when the result recipient has already
                    // retired. The callback retains its own lifecycle handle.
                    observe_terminal();
                    break;
                }
            }
        }
    });
    (frames_rx, terminal_rx)
}

pub(in crate::runtime) fn encrypted_framed_peer_closed(
    err: &EncryptedFramedTransportError,
) -> bool {
    matches!(
        err,
        EncryptedFramedTransportError::Io(io)
            if matches!(
                io.kind(),
                std::io::ErrorKind::BrokenPipe
                    | std::io::ErrorKind::ConnectionAborted
                    | std::io::ErrorKind::ConnectionReset
                    | std::io::ErrorKind::UnexpectedEof
            )
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::protocol::Frame;
    use crate::runtime::CodecLimits;
    use crate::runtime::path::tcp::heartbeat::{
        TcpCarrierHeartbeat, TcpCarrierHeartbeatClaim, TcpCarrierHeartbeatFrameDisposition,
    };
    use crate::transport::encrypted::EncryptedFramedStream;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::time::Duration;
    use tokio::net::{TcpListener, TcpStream};
    use tokio::sync::oneshot;

    #[tokio::test]
    async fn authenticated_reader_consumes_matching_pong_while_actor_queue_is_full() {
        let listener = TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind TCP reader test");
        let client_socket = TcpStream::connect(listener.local_addr().expect("listener address"));
        let server_socket = listener.accept();
        let (client_socket, server_socket) = tokio::join!(client_socket, server_socket);
        let client_socket = client_socket.expect("connect TCP reader test");
        let (server_socket, _) = server_socket.expect("accept TCP reader test");
        let client_tls = crate::transport::encrypted::test_client_tls_config();
        let server_tls = crate::transport::encrypted::test_server_tls_config();
        let codec_limits = CodecLimits::default();
        let (client, server) = tokio::join!(
            EncryptedFramedStream::connect(client_socket, &client_tls, codec_limits),
            EncryptedFramedStream::accept(server_socket, &server_tls, codec_limits),
        );
        let mut client = client.expect("client protected carrier");
        let server = server.expect("server protected carrier");
        let (server_reader, _server_writer) = server.split().expect("split protected carrier");
        let started_at = tokio::time::Instant::now() - Duration::from_secs(10);
        let heartbeat = std::sync::Arc::new(TcpCarrierHeartbeat::new(
            Duration::from_secs(10),
            Duration::from_secs(30),
            started_at,
            0,
        ));
        assert!(matches!(
            heartbeat.claim_due_ping(tokio::time::Instant::now(), || Ok(73)),
            TcpCarrierHeartbeatClaim::Claimed(_)
        ));
        let observed_heartbeat = heartbeat.clone();
        let sample_calls = std::sync::Arc::new(AtomicUsize::new(0));
        let observed_sample_calls = sample_calls.clone();
        let mut frames =
            spawn_encrypted_tcp_reader_with_filtered_observer(server_reader, 1, move |frame| {
                match observed_heartbeat.observe_authenticated_frame(frame, || {
                    observed_sample_calls.fetch_add(1, Ordering::Relaxed);
                    Ok(0)
                }) {
                    TcpCarrierHeartbeatFrameDisposition::Consume => {
                        AuthenticatedFrameDisposition::Consume
                    }
                    TcpCarrierHeartbeatFrameDisposition::Forward => {
                        AuthenticatedFrameDisposition::Forward
                    }
                }
            });

        client
            .write_frame(&Frame::Ping { nonce: 74 })
            .await
            .expect("write ordinary frame");
        client.flush().await.expect("flush ordinary frame");
        tokio::time::timeout(Duration::from_secs(5), async {
            while frames.capacity() != 0 {
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("ordinary frame did not fill bounded actor queue");

        client
            .write_frame(&Frame::Pong { nonce: 73 })
            .await
            .expect("write matching PONG");
        client.flush().await.expect("flush matching PONG");

        tokio::time::timeout(Duration::from_secs(5), async {
            while heartbeat.next_due_at().is_none() && heartbeat.current_failure().is_none() {
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("reader did not decode the matching PONG");
        assert_eq!(heartbeat.current_failure(), None);
        assert!(
            heartbeat.next_due_at().is_some(),
            "matching PONG did not clear challenge"
        );
        assert_eq!(sample_calls.load(Ordering::Relaxed), 1);

        let received = tokio::time::timeout(Duration::from_secs(5), frames.recv())
            .await
            .expect("ordinary authenticated frame delivery timeout")
            .expect("reader dropped before ordinary frame");
        assert!(matches!(received, Ok(Frame::Ping { nonce: 74 })));
        assert!(
            frames.try_recv().is_err(),
            "consumed PONG entered actor queue"
        );
    }

    #[tokio::test]
    async fn native_terminal_is_published_before_error_delivery_blocks_on_a_full_actor_queue() {
        let listener = TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind TCP reader test");
        let client_socket = TcpStream::connect(listener.local_addr().expect("listener address"));
        let server_socket = listener.accept();
        let (client_socket, server_socket) = tokio::join!(client_socket, server_socket);
        let client_socket = client_socket.expect("connect TCP reader test");
        let (server_socket, _) = server_socket.expect("accept TCP reader test");
        let client_tls = crate::transport::encrypted::test_client_tls_config();
        let server_tls = crate::transport::encrypted::test_server_tls_config();
        let codec_limits = CodecLimits::default();
        let (client, server) = tokio::join!(
            EncryptedFramedStream::connect(client_socket, &client_tls, codec_limits),
            EncryptedFramedStream::accept(server_socket, &server_tls, codec_limits),
        );
        let mut client = client.expect("client protected carrier");
        let server = server.expect("server protected carrier");
        let (server_reader, _server_writer) = server.split().expect("split protected carrier");
        let (observed_terminal_tx, observed_terminal_rx) = oneshot::channel();
        let mut observed_terminal_tx = Some(observed_terminal_tx);
        let (mut frames, native_terminal) = spawn_encrypted_tcp_reader_with_terminal_result(
            server_reader,
            1,
            |_| {},
            move || {
                if let Some(observed_terminal_tx) = observed_terminal_tx.take() {
                    let _ = observed_terminal_tx.send(());
                }
            },
        );

        client
            .write_frame(&Frame::Ping { nonce: 91 })
            .await
            .expect("write frame before native terminal");
        client.flush().await.expect("flush frame before terminal");

        // Local flush does not prove that the peer decoded the frame. Establish
        // the full-queue precondition before inducing the platform-native EOF.
        tokio::time::timeout(Duration::from_secs(5), async {
            while frames.capacity() != 0 {
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("decoded frame did not fill the actor queue");
        drop(client);

        tokio::time::timeout(Duration::from_secs(5), observed_terminal_rx)
            .await
            .expect("native terminal observer timeout")
            .expect("native terminal observer dropped");
        let native_error = tokio::time::timeout(Duration::from_secs(5), native_terminal)
            .await
            .expect("native terminal result timeout")
            .expect("native terminal result dropped");
        assert!(
            encrypted_framed_peer_closed(&native_error),
            "ordinary authenticated peer EOF must retain its exact close classification"
        );
        assert!(matches!(
            frames
                .try_recv()
                .expect("actor queue retains decoded frame"),
            Ok(Frame::Ping { nonce: 91 })
        ));
    }
}

#[cfg(test)]
mod received_tests {
    use super::*;
    use crate::protocol::codec::CodecLimits;
    use crate::protocol::{DatagramFlowId, DatagramId};
    use crate::runtime::path::received::ReceivedPathFrame;
    use crate::transport::encrypted::EncryptedFramedStream;
    use bytes::Bytes;
    use std::time::Duration;
    use tokio::net::TcpListener;

    #[tokio::test]
    async fn decoded_tcp_data_held_outside_mailbox_keeps_credit_and_drops_new_to_expose_control() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let (client, server) = tokio::join!(
            TcpStream::connect(listener.local_addr().unwrap()),
            listener.accept()
        );
        let client_tls = crate::transport::encrypted::test_client_tls_config();
        let server_tls = crate::transport::encrypted::test_server_tls_config();
        let limits = CodecLimits::default();
        let (client, server) = tokio::join!(
            EncryptedFramedStream::connect(client.unwrap(), &client_tls, limits),
            EncryptedFramedStream::accept(server.unwrap().0, &server_tls, limits)
        );
        let mut client = client.unwrap();
        let (reader, _writer) = server.unwrap().split().unwrap();
        let mut frames = spawn_encrypted_tcp_reader_with_received_observer(
            reader,
            1,
            limits.max_payload_bytes,
            |_| AuthenticatedFrameDisposition::Forward,
        );
        let data = |id| Frame::DatagramData {
            flow_id: DatagramFlowId(1),
            datagram_id: DatagramId(id),
            ttl_ms: 5_000,
            payload: Bytes::from_static(b"data"),
        };
        client.write_frame(&data(1)).await.unwrap();
        client.flush().await.unwrap();
        let held = tokio::time::timeout(Duration::from_secs(5), frames.recv_received())
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        assert!(
            matches!(&held, ReceivedPathFrame::Datagram(data) if data.datagram_id == DatagramId(1))
        );
        client.write_frame(&data(2)).await.unwrap();
        client.write_frame(&Frame::Ping { nonce: 3 }).await.unwrap();
        client.flush().await.unwrap();
        let control = tokio::time::timeout(Duration::from_secs(5), frames.recv_received())
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        assert!(
            matches!(control, ReceivedPathFrame::Frame(Frame::Ping { nonce: 3 })),
            "dequeue must not refund DATA credit; new DATA cannot hide following control"
        );
        drop(held);
        client.write_frame(&data(4)).await.unwrap();
        client.flush().await.unwrap();
        let next = tokio::time::timeout(Duration::from_secs(5), frames.recv_received())
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        assert!(
            matches!(next, ReceivedPathFrame::Datagram(data) if data.datagram_id == DatagramId(4))
        );
    }
}
