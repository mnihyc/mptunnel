//! QUIC path endpoint, stream framing, and carrier-local I/O helpers.

use super::client::ClientUdpPathSessionRuntime;
use crate::mux::MuxLimits;
use crate::protocol::codec::CodecLimits;
use crate::protocol::{CloseReason, DatagramFlowId, Frame};
use crate::runtime::error::RuntimeError;
use crate::runtime::path::authority::{
    NativeCarrierRateAuthorityBinding, NativeCarrierRateAuthorityHandle,
    NativeCarrierRateAuthorityRuntimeError,
};
use crate::runtime::path::commands::{
    reliable_path_command_queue, reliable_stream_frame_queue_for_payload,
};
use crate::runtime::path::input::{CarrierInputRoute, PendingMailboxFrame};
use crate::runtime::path::native_commitment::NativeOperationCommitment;
use crate::runtime::path::proof::PathProofTracker;
use crate::runtime::path::server_context::ServerPathContext;
use crate::scheduler::TrafficClass;
use crate::transport::PathSpec;
use crate::transport::quic as quic_transport;
use crate::transport::udp::UdpTransportError;
use std::net::{IpAddr, SocketAddr};
use std::sync::Arc;
use tokio::net::lookup_host;
use tokio::sync::mpsc;

#[derive(Debug, Clone)]
pub(in crate::runtime) struct UdpPathEndpoint {
    endpoint: quic_transport::Endpoint,
}

#[derive(Debug, Clone)]
pub(in crate::runtime) struct UdpPathConnection {
    pub(super) connection: quic_transport::Connection,
    native_rate_authority: NativeCarrierRateAuthorityBinding,
    reliable_pair_open: Arc<tokio::sync::Mutex<()>>,
}

#[derive(Debug)]
pub(in crate::runtime) struct UdpPathSendStream {
    stream: quic_transport::SendStream,
    native_commitment: Option<NativeOperationCommitment>,
    /// This writer alone sets priority on this half of the HTTP/3 stream.
    /// Forget the cached value with the native stream, even on reattachment.
    priority: Option<i32>,
}

#[derive(Debug)]
pub(in crate::runtime) struct UdpPathRecvStream {
    stream: quic_transport::RecvStream,
}

#[derive(Debug, Clone)]
pub(in crate::runtime) struct UdpIpPacketSender {
    sender: quic_transport::IpPacketSender,
    limits: CodecLimits,
}

impl UdpIpPacketSender {
    pub(super) async fn send(&self, frame: &Frame) -> Result<(), RuntimeError> {
        match self.sender.send(frame, self.limits).await {
            Ok(()) => Ok(()),
            Err(quic_transport::QuicCarrierError::NativeDatagram(
                quinn::SendDatagramError::ConnectionLost(_),
            )) => Err(RuntimeError::ReliablePathRetired),
            Err(error) => Err(error.into()),
        }
    }
}

const QUIC_DEFAULT_STREAM_PRIORITY: i32 = 0;
const QUIC_LATENCY_STREAM_PRIORITY: i32 = 1;

fn quic_stream_priority(lane: TrafficClass) -> i32 {
    if lane.is_latency_sensitive() {
        QUIC_LATENCY_STREAM_PRIORITY
    } else {
        QUIC_DEFAULT_STREAM_PRIORITY
    }
}

impl UdpPathSendStream {
    pub(super) fn datagram_response_source(
        &self,
        limits: CodecLimits,
    ) -> Result<quic_transport::DatagramResponseSource, RuntimeError> {
        Ok(self.stream.datagram_response_source(limits)?)
    }

    pub(super) fn datagram_flow_view(&self) -> quic_transport::DatagramFlowView {
        self.stream.datagram_flow_view()
    }

    pub(super) fn retire_datagram_flow(
        &mut self,
        flow_id: DatagramFlowId,
    ) -> Result<(), RuntimeError> {
        self.stream.retire_datagram_flow(flow_id)?;
        Ok(())
    }

    pub(super) fn datagram_flow_is_terminal(&self, flow_id: DatagramFlowId) -> bool {
        self.stream.datagram_flow_is_terminal(flow_id)
    }

    pub(in crate::runtime) fn datagrams_negotiated_ready(&self) -> bool {
        self.stream.datagrams_negotiated_ready()
    }

    pub(super) fn new(stream: quic_transport::SendStream) -> Self {
        Self {
            stream,
            native_commitment: None,
            priority: None,
        }
    }

    #[cfg(test)]
    pub(super) fn native_priority(&self) -> i32 {
        self.stream.priority().expect("live native send stream")
    }

    #[cfg(test)]
    pub(super) fn native_progress_observer_for_test(
        &self,
    ) -> Result<quinn::SendStreamObserver, quinn::SendStreamObservationError> {
        self.stream.native_progress_observer()
    }

    pub(super) fn native_peer_stopped(&self) -> bool {
        matches!(
            self.stream
                .native_progress_observer()
                .and_then(|observer| observer.snapshot()),
            Err(quinn::SendStreamObservationError::Stopped(_))
        )
    }

    pub(super) fn native_source_registration(&self) -> quic_transport::NativeSourceRegistration {
        self.stream.native_source_registration()
    }

    pub(super) fn bind_native_commitment(
        &mut self,
    ) -> Result<NativeOperationCommitment, RuntimeError> {
        if self.native_commitment.is_some() {
            return Err(RuntimeError::Protocol("QUIC native commitment bound twice"));
        }
        let observer = self
            .stream
            .native_progress_observer()
            .map_err(RuntimeError::from)?;
        let commitment = NativeOperationCommitment::new(observer).map_err(RuntimeError::from)?;
        self.native_commitment = Some(commitment.clone());
        Ok(commitment)
    }

    /// The writer added `frame` to its imminent transaction on this FIFO.
    pub(super) fn stage_custody(&self, frame: &Frame) {
        if let Some(commitment) = &self.native_commitment {
            commitment.stage(frame);
        }
    }

    pub(super) fn request_stream_id(&self) -> u64 {
        self.stream.request_stream_id()
    }

    pub(super) fn set_repair_priority(&mut self) -> Result<(), RuntimeError> {
        self.set_traffic_class(TrafficClass::Latency)
    }

    /// QUIC stream priority orders locally buffered streams only. Quinn still
    /// owns connection flow control, congestion control, pacing, and recovery.
    pub(super) fn set_traffic_class(&mut self, lane: TrafficClass) -> Result<(), RuntimeError> {
        let priority = quic_stream_priority(lane);
        if self.priority != Some(priority) {
            self.stream.set_priority(priority)?;
            self.priority = Some(priority);
        }
        Ok(())
    }

    /// The committed source owns the class for the next native turn. OPEN
    /// may have preceded bulk classification, or arrived on a different path.
    /// Keep a refused notice and ordinary feedback out of this decision.
    pub(super) fn stage_original(
        &mut self,
        frame: &Frame,
        lane: TrafficClass,
    ) -> Result<(), RuntimeError> {
        self.set_traffic_class(lane)?;
        self.stage_custody(frame);
        Ok(())
    }

    pub(super) async fn ip_packet_sender(
        &mut self,
        limits: CodecLimits,
    ) -> Result<UdpIpPacketSender, RuntimeError> {
        Ok(UdpIpPacketSender {
            sender: self.stream.ip_packet_sender().await?,
            limits,
        })
    }

    /// Cancels only a still-unanswered HTTP/3 request stream. Once an MPP
    /// response has started this is a no-op, preserving sibling flows sharing
    /// the same native datagram request stream.
    pub(super) fn cancel_pending_response(&mut self) -> bool {
        self.stream.cancel_pending_response()
    }
}

impl UdpPathRecvStream {
    pub(super) fn enable_ip_packets(&mut self) -> Result<(), RuntimeError> {
        self.stream.enable_ip_packets()?;
        Ok(())
    }
}

impl UdpPathEndpoint {
    pub(super) async fn bind_server(
        path: &PathSpec,
        context: &ServerPathContext,
    ) -> Result<Self, RuntimeError> {
        let addrs = resolve_udp_server_path_socket_addrs(path).await?;
        let mut last_error = None;
        for addr in addrs {
            match quic_transport::Endpoint::bind_server_for_path(
                addr,
                &context.tls,
                context.credential_admission.clone(),
                context.mux_limits,
                &path.metadata,
            )
            .await
            {
                Ok(endpoint) => return Ok(Self { endpoint }),
                Err(err) => last_error = Some(err),
            }
        }
        Err(last_error
            .map(RuntimeError::from)
            .unwrap_or(RuntimeError::Protocol(
                "QUIC UDP path endpoint resolved no bindable socket addresses",
            )))
    }

    pub(super) async fn bind_client(
        socket: crate::transport::CarrierSocket,
        runtime: &ClientUdpPathSessionRuntime,
    ) -> Result<Self, RuntimeError> {
        Ok(Self {
            endpoint: quic_transport::Endpoint::bind_client_socket_for_path(
                socket,
                runtime.tls(),
                runtime.candidate_selector.clone(),
                runtime.mux_limits,
                &runtime.path().metadata,
            )
            .await?,
        })
    }

    pub(super) async fn connect(
        &self,
        remote_addr: SocketAddr,
    ) -> Result<UdpPathConnection, RuntimeError> {
        Ok(UdpPathConnection::new(
            self.endpoint.connect(remote_addr).await?,
        ))
    }

    pub(super) fn migrate_destination_port(
        &self,
        socket: crate::transport::CarrierSocket,
        canonical_remote: SocketAddr,
        selected_remote: SocketAddr,
    ) -> Result<impl Future<Output = ()> + use<>, RuntimeError> {
        let receipt =
            self.endpoint
                .rebind_client_socket(socket, canonical_remote, selected_remote)?;
        Ok(receipt.wait())
    }

    pub(super) async fn accept(&self) -> Option<UdpPathConnection> {
        self.endpoint.accept().await.map(UdpPathConnection::new)
    }

    #[cfg(test)]
    pub(in crate::runtime) async fn accept_for_test(&self) -> Option<UdpPathConnection> {
        self.accept().await
    }

    pub(in crate::runtime) fn local_addr(&self) -> Result<SocketAddr, std::io::Error> {
        self.endpoint.local_addr()
    }
}

impl UdpPathConnection {
    /// Fence the pre-authentication driver before this carrier can serve Product work.
    pub(super) fn bind_execution_domain(
        &self,
        domain: quinn::ExecutionDomain,
    ) -> Result<(), RuntimeError> {
        self.connection.bind_execution_domain(domain)?;
        Ok(())
    }

    fn new(connection: quic_transport::Connection) -> Self {
        Self {
            connection,
            native_rate_authority: NativeCarrierRateAuthorityBinding::default(),
            reliable_pair_open: Arc::new(tokio::sync::Mutex::new(())),
        }
    }

    /// Bind this physical connection's local-sender direction exactly once.
    /// Every clone shares the same OnceLock and therefore the same coordinator.
    pub(super) async fn bind_native_rate_authority(
        &self,
        scope: crate::model::carrier_rate_authority::CarrierRateAuthorityScope,
        startup_hint: crate::transport::RateHint,
    ) -> Result<Arc<NativeCarrierRateAuthorityHandle>, NativeCarrierRateAuthorityRuntimeError> {
        if let Some(bound) = self.native_rate_authority.requested_scope_is_bound(scope)? {
            return Ok(bound);
        }

        // All callers reach this bind point only after the MPP authentication
        // and path handshake. Establish the controller's post-authentication
        // packet boundary before constructing the native rate authority.
        self.connection.mark_application_ready();

        loop {
            let candidate = match NativeCarrierRateAuthorityHandle::construct(
                scope,
                startup_hint,
                self.connection.clone(),
            ) {
                Ok(candidate) => candidate,
                Err(error) if error.is_retryable_publication() => {
                    // Construction races a controller install/rollback. Yield
                    // so the enclosing connection/authentication deadline and
                    // shutdown futures remain pollable under sustained churn.
                    tokio::task::yield_now().await;
                    continue;
                }
                Err(error) => return Err(error),
            };
            let (bound, won_initialization) =
                self.native_rate_authority.install(scope, candidate)?;
            if won_initialization {
                self.spawn_native_rate_authority_publisher(bound.clone());
            }
            return Ok(bound);
        }
    }

    pub(super) fn native_rate_authority(&self) -> Option<Arc<NativeCarrierRateAuthorityHandle>> {
        self.native_rate_authority.get()
    }

    fn spawn_native_rate_authority_publisher(
        &self,
        authority: Arc<NativeCarrierRateAuthorityHandle>,
    ) {
        let connection = self.clone();
        let changed = self.connection.native_controller_authority_notify();
        tokio::spawn(async move {
            loop {
                tokio::select! {
                    biased;
                    _ = changed.notified() => {}
                    _ = connection.wait_closed() => return,
                }
                loop {
                    match authority.refresh() {
                        Ok(publication) => {
                            // Keep this accepted result available at the
                            // boundary for the next-stage registry fanout.
                            let _accepted_snapshot = publication.snapshot();
                            if publication.transition()
                                == crate::model::carrier_rate_authority::CarrierRateAuthorityTransition::Terminal
                            {
                                return;
                            }
                            break;
                        }
                        Err(error) if error.is_retryable_publication() => {
                            tokio::select! {
                                _ = tokio::task::yield_now() => {}
                                _ = connection.wait_closed() => return,
                            }
                            continue;
                        }
                        Err(error) if error.is_transport_terminal() => return,
                        Err(NativeCarrierRateAuthorityRuntimeError::Authority(
                            crate::model::carrier_rate_authority::CarrierRateAuthorityError::WrongMode,
                        )) => return,
                        Err(error) => {
                            // A malformed source or broken serialization
                            // contract must not leave this carrier selectable
                            // with stale Native authority.
                            crate::observability::process_event!(
                                Warn,
                                "quic",
                                "native_rate_authority_failed",
                                "native QUIC carrier-rate authority failed closed: {error:?}"
                            );
                            connection.close();
                            return;
                        }
                    }
                }
            }
        });
    }

    pub(super) fn remote_address(&self) -> SocketAddr {
        self.connection.remote_address()
    }

    pub(super) fn write_activity_notify(&self) -> Arc<tokio::sync::Notify> {
        self.connection.write_activity_notify()
    }

    #[cfg(any(test, feature = "lab-diagnostics"))]
    pub(super) fn is_locally_closed(&self) -> bool {
        self.connection.is_locally_closed()
    }

    #[cfg(feature = "lab-diagnostics")]
    pub(super) fn close_reason(&self) -> Option<String> {
        self.connection.close_reason()
    }

    pub(super) async fn open_bi(
        &self,
    ) -> Result<(UdpPathSendStream, UdpPathRecvStream), RuntimeError> {
        let (send, recv) = self.connection.open_bi().await?;
        Ok((
            UdpPathSendStream::new(send),
            UdpPathRecvStream { stream: recv },
        ))
    }

    pub(super) async fn accept_bi(
        &self,
    ) -> Result<(UdpPathSendStream, UdpPathRecvStream), RuntimeError> {
        let (send, recv) = self.connection.accept_bi().await?;
        Ok((
            UdpPathSendStream::new(send),
            UdpPathRecvStream { stream: recv },
        ))
    }

    /// Serialize only native pair allocation, not peer acceptance or data I/O.
    /// Otherwise simultaneous opens can each hold one half of exhausted
    /// stream credit and wait forever for the second half of their pair.
    pub(super) async fn open_reliable_pair(
        &self,
    ) -> Result<
        (
            (UdpPathSendStream, UdpPathRecvStream),
            (UdpPathSendStream, UdpPathRecvStream),
        ),
        RuntimeError,
    > {
        let _allocation = self.reliable_pair_open.lock().await;
        let ordinary = self.open_bi().await?;
        let repair = self.open_bi().await?;
        Ok((ordinary, repair))
    }

    pub(super) fn close(&self) {
        self.connection.close();
    }

    pub(super) fn is_closed(&self) -> bool {
        self.connection.is_closed()
    }

    pub(super) async fn wait_closed(&self) {
        self.connection.wait_closed().await;
    }

    pub(super) fn rtt(&self) -> std::time::Duration {
        self.connection.rtt()
    }
}

pub(in crate::runtime) async fn udp_path_read_frame(
    recv: &mut UdpPathRecvStream,
    codec_limits: CodecLimits,
) -> Result<Frame, RuntimeError> {
    Ok(quic_transport::read_frame(&mut recv.stream, codec_limits).await?)
}

pub(in crate::runtime) async fn udp_path_write_frame(
    send: &mut UdpPathSendStream,
    frame: &Frame,
    codec_limits: CodecLimits,
) -> Result<(), RuntimeError> {
    udp_path_write_frames(send, std::slice::from_ref(frame), codec_limits).await
}

pub(in crate::runtime) async fn udp_path_try_write_datagram_frame(
    send: &mut UdpPathSendStream,
    frame: &Frame,
    codec_limits: CodecLimits,
    expires_at: tokio::time::Instant,
) -> Result<quic_transport::NativeDatagramAdmission, RuntimeError> {
    Ok(
        quic_transport::try_write_datagram_frame(&mut send.stream, frame, codec_limits, expires_at)
            .await?,
    )
}

pub(in crate::runtime) fn udp_path_try_write_datagram_frame_if_ready(
    send: &mut UdpPathSendStream,
    frame: &Frame,
    codec_limits: CodecLimits,
    expires_at: tokio::time::Instant,
) -> Option<Result<quic_transport::NativeDatagramAdmission, RuntimeError>> {
    quic_transport::try_write_datagram_frame_if_ready(
        &mut send.stream,
        frame,
        codec_limits,
        expires_at,
    )
    .map(|result| result.map_err(RuntimeError::from))
}

pub(in crate::runtime) async fn udp_path_try_write_datagram_frame_observed(
    send: &mut UdpPathSendStream,
    frame: &Frame,
    codec_limits: CodecLimits,
    expires_at: tokio::time::Instant,
) -> Result<quic_transport::ObservedNativeDatagramAdmission, RuntimeError> {
    Ok(quic_transport::try_write_datagram_frame_observed(
        &mut send.stream,
        frame,
        codec_limits,
        expires_at,
    )
    .await?)
}

pub(in crate::runtime) fn udp_path_try_write_datagram_frame_observed_if_ready(
    send: &mut UdpPathSendStream,
    frame: &Frame,
    codec_limits: CodecLimits,
    expires_at: tokio::time::Instant,
) -> Option<Result<quic_transport::ObservedNativeDatagramAdmission, RuntimeError>> {
    quic_transport::try_write_datagram_frame_observed_if_ready(
        &mut send.stream,
        frame,
        codec_limits,
        expires_at,
    )
    .map(|result| result.map_err(RuntimeError::from))
}

pub(super) fn udp_path_prepare_datagram_refusal(
    send: &mut UdpPathSendStream,
    flow_id: DatagramFlowId,
    evicted: Option<DatagramFlowId>,
    max_refusals: usize,
) -> Result<quic_transport::PreparedDatagramRefusal, RuntimeError> {
    Ok(quic_transport::prepare_datagram_refusal(
        &mut send.stream,
        flow_id,
        evicted,
        max_refusals,
    )?)
}

pub(super) async fn udp_path_write_prepared_datagram_refusal(
    send: &mut UdpPathSendStream,
    prepared: quic_transport::PreparedDatagramRefusal,
    limits: CodecLimits,
) -> Result<(), RuntimeError> {
    quic_transport::write_prepared_datagram_refusal(&mut send.stream, prepared, limits).await?;
    Ok(())
}

#[cfg(test)]
pub(super) fn udp_path_retain_datagram_denial(
    send: &mut UdpPathSendStream,
    flow_id: DatagramFlowId,
    evicted: Option<DatagramFlowId>,
    max_refusals: usize,
) -> Result<(), RuntimeError> {
    quic_transport::retain_datagram_denial(&mut send.stream, flow_id, evicted, max_refusals)?;
    Ok(())
}

async fn udp_path_write_frames(
    send: &mut UdpPathSendStream,
    frames: &[Frame],
    codec_limits: CodecLimits,
) -> Result<(), RuntimeError> {
    ensure_quic_data_plane_frames(frames)?;
    quic_transport::write_frames(&mut send.stream, frames, codec_limits).await?;
    if let Some(commitment) = &send.native_commitment {
        commitment.record_written(frames);
    }
    Ok(())
}

fn ensure_quic_data_plane_frames(frames: &[Frame]) -> Result<(), RuntimeError> {
    if frames.iter().any(Frame::is_path_capacity) {
        return Err(RuntimeError::Protocol(
            "PATH_CAPACITY frames are not valid on QUIC carriers",
        ));
    }
    Ok(())
}

pub(super) async fn flush_udp_frame_batch(
    send: &mut UdpPathSendStream,
    frames: &mut Vec<Frame>,
    codec_limits: CodecLimits,
) -> Result<(), RuntimeError> {
    if frames.is_empty() {
        return Ok(());
    }
    udp_path_write_frames(send, frames, codec_limits).await?;
    frames.clear();
    Ok(())
}

pub(super) async fn flush_udp_frame_batch_with_path_proofs(
    send: &mut UdpPathSendStream,
    frames: &mut Vec<Frame>,
    codec_limits: CodecLimits,
    path_proofs: &mut PathProofTracker,
) -> Result<(), RuntimeError> {
    if frames.is_empty() {
        return Ok(());
    }
    udp_path_write_frames(send, frames, codec_limits).await?;
    for frame in frames.iter() {
        path_proofs.record_sent_frame(frame);
    }
    frames.clear();
    Ok(())
}

pub(super) async fn flush_udp_frame_batch_with_path_proofs_interlocked<F>(
    send: &mut UdpPathSendStream,
    frames: &mut Vec<Frame>,
    codec_limits: CodecLimits,
    path_proofs: &mut PathProofTracker,
    carrier_frames: &mut mpsc::Receiver<Result<Frame, RuntimeError>>,
    deferred_input: &mut Option<Result<Frame, RuntimeError>>,
    try_route_frame: F,
) -> Result<usize, RuntimeError>
where
    F: FnMut(Frame) -> Result<CarrierInputRoute, RuntimeError>,
{
    if frames.is_empty() {
        return Ok(0);
    }
    debug_assert!(deferred_input.is_none());
    let write = udp_path_write_frames(send, frames, codec_limits);
    let (write_result, routed_frames) = await_udp_write_while_routing_stream_frames(
        write,
        carrier_frames,
        deferred_input,
        try_route_frame,
    )
    .await;
    write_result?;
    for frame in frames.iter() {
        path_proofs.record_sent_frame(frame);
    }
    frames.clear();
    Ok(routed_frames)
}

pub(super) async fn await_udp_write_while_routing_stream_frames<W, T, F>(
    write: W,
    carrier_frames: &mut mpsc::Receiver<Result<Frame, RuntimeError>>,
    deferred_input: &mut Option<Result<Frame, RuntimeError>>,
    mut try_route_frame: F,
) -> (T, usize)
where
    W: std::future::Future<Output = T>,
    F: FnMut(Frame) -> Result<CarrierInputRoute, RuntimeError>,
{
    tokio::pin!(write);
    let mut routed_frames = 0usize;
    let mut mailbox: Option<PendingMailboxFrame> = None;
    loop {
        tokio::select! {
            biased;
            result = &mut write => {
                if let Some(pending) = mailbox.take() {
                    *deferred_input = Some(Ok(pending.into_frame()));
                }
                return (result, routed_frames);
            }
            _ = async {
                mailbox.as_mut().expect("pending mailbox").deliver().await
            },
                if mailbox.is_some() => {
                mailbox = None;
                routed_frames = routed_frames.saturating_add(1);
            }
            incoming = carrier_frames.recv(), if deferred_input.is_none() && mailbox.is_none() => {
                match incoming {
                    Some(Ok(frame)) => match try_route_frame(frame) {
                        Ok(CarrierInputRoute::Routed) => routed_frames = routed_frames.saturating_add(1),
                        Ok(CarrierInputRoute::Barrier(frame)) => {
                            *deferred_input = Some(Ok(frame));
                        }
                        Ok(CarrierInputRoute::Mailbox(pending)) => {
                            mailbox = Some(pending);
                        }
                        Err(err) => *deferred_input = Some(Err(err)),
                    },
                    Some(Err(err)) => *deferred_input = Some(Err(err)),
                    None => {
                        *deferred_input = Some(Err(RuntimeError::ReliablePathSessionClosed));
                    }
                }
            }
        }
    }
}

pub(in crate::runtime) async fn udp_path_finish_stream(
    send: &mut UdpPathSendStream,
) -> Result<(), RuntimeError> {
    Ok(quic_transport::finish_stream(&mut send.stream).await?)
}

pub(in crate::runtime) async fn udp_path_reject_stream(
    send: &mut UdpPathSendStream,
) -> Result<(), RuntimeError> {
    Ok(send.stream.reject().await?)
}

// Product-level UDP reliable frame size. This is intentionally the same kind of
// BDP/service quantum used by TCP. Do not cap this to a QUIC packet train: doing
// so turns the carrier record size into the application pacing unit and
// underfeeds QUIC. QUIC-specific recordization is performed inside
// transport::quic while preserving this product quantum.
pub(super) fn udp_path_max_stream_payload_bytes(
    codec_limits: CodecLimits,
    mux_limits: MuxLimits,
) -> usize {
    codec_limits
        .max_payload_bytes
        .max(1)
        .min(mux_limits.max_reliable_relay_chunk_bytes)
        .max(1)
}

pub(super) fn udp_reliable_stream_frame_queue(
    codec_limits: CodecLimits,
    mux_limits: MuxLimits,
) -> usize {
    reliable_stream_frame_queue_for_payload(
        mux_limits,
        udp_path_max_stream_payload_bytes(codec_limits, mux_limits),
    )
}

pub(super) fn udp_path_frame_finished(err: &RuntimeError) -> bool {
    matches!(
        err,
        RuntimeError::QuicCarrier(
            quic_transport::QuicCarrierError::Read(_)
                | quic_transport::QuicCarrierError::Connection(_)
        )
    )
}

pub(super) fn udp_path_input_finished(err: &RuntimeError) -> bool {
    matches!(
        err,
        RuntimeError::QuicCarrier(quic_transport::QuicCarrierError::StreamFinished)
    )
}

fn udp_runtime_error_is_expected_shutdown(err: &RuntimeError) -> bool {
    matches!(
        err,
        RuntimeError::QuicCarrier(
            quic_transport::QuicCarrierError::Read(_)
                | quic_transport::QuicCarrierError::StreamFinished
                | quic_transport::QuicCarrierError::Connection(_)
        ) | RuntimeError::RemoteClosed(CloseReason::Normal)
    )
}

fn udp_operation_error_is_expected_shutdown(err: &RuntimeError) -> bool {
    udp_runtime_error_is_expected_shutdown(err)
        || matches!(
            err,
            RuntimeError::QuicCarrier(error)
                if error.is_peer_stream_abandonment_without_error()
        )
}

pub(super) fn warn_unexpected_udp_runtime_error(message: &str, err: &RuntimeError) {
    if !udp_runtime_error_is_expected_shutdown(err) {
        crate::observability::process_event!(Warn, "quic", "runtime_error", "{message}: {err}");
    }
}

/// Reports one operation-scoped request-stream failure without mistaking the
/// peer's error-free abandonment of that exact direction for carrier failure.
pub(super) fn warn_unexpected_udp_operation_error(message: &str, err: &RuntimeError) {
    if !udp_operation_error_is_expected_shutdown(err) {
        crate::observability::process_event!(Warn, "quic", "runtime_error", "{message}: {err}");
    }
}

pub(super) fn udp_path_command_queue(mux_limits: MuxLimits, _codec_limits: CodecLimits) -> usize {
    // This queue is a sender-service work queue, not a QUIC record-buffer queue.
    // QUIC reliable streams may split OriginalData into smaller records to reduce
    // stream head-of-line burst size, but that packetization detail must not
    // multiply the number of commands admitted above the carrier. Otherwise a
    // 12--32 KiB QUIC record cap would inflate the queue from the logical
    // product-flight budget to thousands of commands and recreate the hidden
    // backlog that caused zero-goodput bursts.  Keep queue capacity tied to the
    // logical sender quantum; the QUIC writer/flow-control path performs the
    // lower-level pacing.
    reliable_path_command_queue(mux_limits)
}

/// Server listeners use local host resolution; client carriers resolve through
/// their host-selected network before applying QUIC's address-attempt policy.
async fn resolve_udp_server_path_socket_addrs(
    path: &PathSpec,
) -> Result<Vec<SocketAddr>, RuntimeError> {
    if !path.endpoint.ports().is_single() {
        return Err(RuntimeError::Io(std::io::Error::new(
            std::io::ErrorKind::InvalidInput,
            "server carrier paths require one listener port; forward any advertised port range to that listener",
        )));
    }
    let resolved = lookup_host((path.endpoint.host.as_str(), path.endpoint.ports().first()))
        .await?
        .collect::<Vec<_>>();
    usable_udp_path_socket_addrs(path, resolved)
}

pub(super) fn usable_udp_path_socket_addrs(
    path: &PathSpec,
    resolved: Vec<SocketAddr>,
) -> Result<Vec<SocketAddr>, RuntimeError> {
    if resolved.is_empty() {
        return Err(RuntimeError::Udp(UdpTransportError::ResolutionEmpty(
            path.endpoint.authority(),
        )));
    }
    let compatible = compatible_udp_path_socket_addrs(resolved, path.binding.source_ip);
    if compatible.is_empty() {
        Err(RuntimeError::Udp(UdpTransportError::NoCompatibleAddress))
    } else {
        Ok(compatible)
    }
}

fn compatible_udp_path_socket_addrs(
    resolved: impl IntoIterator<Item = SocketAddr>,
    source_ip: Option<IpAddr>,
) -> Vec<SocketAddr> {
    let mut compatible = Vec::new();
    for addr in resolved {
        if source_ip.is_some_and(|source| source.is_ipv4() != addr.is_ipv4())
            || compatible.contains(&addr)
        {
            continue;
        }
        compatible.push(addr);
    }
    compatible
}

pub(super) fn spawn_quic_path_reader(
    mut recv: UdpPathRecvStream,
    codec_limits: CodecLimits,
    queue_size: usize,
) -> mpsc::Receiver<Result<Frame, RuntimeError>> {
    let (frames_tx, frames_rx) = mpsc::channel(queue_size);
    tokio::spawn(async move {
        loop {
            let received = tokio::select! {
                _ = frames_tx.closed() => return,
                received = udp_path_read_frame(&mut recv, codec_limits) => received,
            };
            let frame = match received {
                Ok(frame) => Ok(frame),
                Err(err) if udp_path_input_finished(&err) => Err(err),
                Err(err) if udp_path_frame_finished(&err) => {
                    #[cfg(feature = "lab-diagnostics")]
                    crate::lab_diagnostics::lab_diagnostic(
                        "quic_path_reader_terminal",
                        format_args!("error={err}"),
                    );
                    Err(RuntimeError::ReliablePathSessionClosed)
                }
                Err(err) => Err(err),
            };
            let done = frame.is_err();
            let send_result = frames_tx.send(frame).await;
            if send_result.is_err() || done {
                return;
            }
        }
    });
    frames_rx
}

/// DATA decoder lifetime and custody survive mailbox/owner deferral. Reliable
/// readers keep their existing API; datagram owners use this metadata variant.
pub(super) fn spawn_quic_path_reader_with_received(
    mut recv: UdpPathRecvStream,
    codec_limits: CodecLimits,
    queue_size: usize,
) -> crate::runtime::path::received::PathFrameReceiver<RuntimeError> {
    use crate::runtime::path::received::{InputInbox, PathFrameReceiver, ReceivedPathFrame};
    let inbox = InputInbox::new(queue_size, codec_limits.max_payload_bytes);
    let (frames_tx, frames_rx) = mpsc::channel(queue_size);
    tokio::spawn(async move {
        loop {
            let received = tokio::select! {
                _ = frames_tx.closed() => return,
                received = quic_transport::read_frame_with_deadline(&mut recv.stream, codec_limits) => received.map_err(RuntimeError::from),
            };
            let frame = match received {
                Ok(frame) => match inbox.admit(ReceivedPathFrame::from_quic(frame)) {
                    Some(frame) => Ok(frame),
                    None => continue, // Full/expired DATA cannot hide later control.
                },
                Err(err) if udp_path_input_finished(&err) => Err(err),
                Err(err) if udp_path_frame_finished(&err) => {
                    Err(RuntimeError::ReliablePathSessionClosed)
                }
                Err(err) => Err(err),
            };
            let done = frame.is_err();
            if frames_tx.send(frame).await.is_err() || done {
                return;
            }
        }
    });
    PathFrameReceiver::new(frames_rx)
}

#[cfg(test)]
#[path = "tests_io.rs"]
mod tests;

#[cfg(test)]
#[path = "tests_native_commitment_producer.rs"]
mod native_commitment_producer_tests;
