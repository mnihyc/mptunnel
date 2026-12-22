//! Authenticated server TCP actor and exact carrier lifetime.
//!
//! The registration guard, substates, and biased input loop live together so
//! no stream, datagram, or proof can outlive the TCP carrier that owns it.

use super::super::heartbeat::{
    TcpCarrierHeartbeat, TcpCarrierHeartbeatClaim, TcpCarrierHeartbeatFailure,
};
use super::super::io::encrypted_framed_peer_closed;
use super::datagram::{ServerTcpDatagramEffect, ServerTcpDatagramState, ServerTcpDatagramWork};
use super::evidence::ServerTcpEvidenceState;
use super::ip_tunnel::ServerTcpIpTunnelState;
use super::stream::ServerTcpStreamState;
use super::writer::ServerTcpWriter;
#[cfg(feature = "lab-diagnostics")]
use crate::lab_diagnostics::lab_diagnostic;
use crate::protocol::{CloseReason, Frame, PathId, PeerPathState, SessionId};
use crate::runtime::error::RuntimeError;
#[cfg(feature = "lab-diagnostics")]
use crate::runtime::path::commands::reliable_path_command_writer_run_bytes;
use crate::runtime::path::commands::{
    RELIABLE_PATH_FEEDBACK_COALESCE_FRAMES, ReliablePathCarrierTerminalCause, ReliablePathCommand,
    ReliablePathCommandReceivers, ReliablePathCommandSender, recv_reliable_path_command,
    recv_reliable_path_command_during_drain, reliable_path_command_pending_bytes,
    reliable_path_command_writer_run_budget_bytes, reliable_path_command_writer_run_budget_items,
    reliable_path_feedback_frame, reliable_path_frame_requires_capacity_command,
    reliable_path_receivers_closed, try_coalesce_reliable_path_writer_run,
    try_recv_reliable_path_command, try_recv_reliable_path_feedback_command,
};
use crate::runtime::path::input::PendingMailboxFrame;
use crate::runtime::path::prepared::PreparedOriginalClaim;
use crate::runtime::path::received::{PathFrameReceiver, ReceivedPathFrame};
use crate::runtime::path::server_context::ServerPathContext;
use crate::runtime::path::{ServerCarrierPathRegistration, ServerStreamFrameRoute};
use crate::runtime::peer_status::PeerStatusCarrier;
use crate::transport::encrypted::EncryptedFramedTransportError;
use std::sync::Arc;
#[cfg(feature = "lab-diagnostics")]
use std::time::Instant;
use tokio::sync::mpsc;

fn server_tcp_native_result(error: EncryptedFramedTransportError) -> Result<(), RuntimeError> {
    if encrypted_framed_peer_closed(&error) {
        Ok(())
    } else {
        Err(RuntimeError::Encrypted(error))
    }
}

fn server_tcp_heartbeat_failure(
    heartbeat: &TcpCarrierHeartbeat,
    failure: TcpCarrierHeartbeatFailure,
) -> Result<(), RuntimeError> {
    match failure {
        TcpCarrierHeartbeatFailure::SendProgressTimeout
        | TcpCarrierHeartbeatFailure::ReplyTimeout => Ok(()),
        TcpCarrierHeartbeatFailure::ProtocolViolation
        | TcpCarrierHeartbeatFailure::RandomSourceFailure => Err(heartbeat.runtime_error(failure)),
    }
}

enum ServerTcpSessionDisposition {
    Continue,
    Stop,
}

enum ServerTcpFrameDisposition {
    Continue,
    BeginPathDrain,
    SkipCommandPoll,
    Stop,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum ServerTcpCarrierState {
    Active,
    Draining,
    Terminal,
}

enum ServerTcpPathEvent {
    Frame(ReceivedPathFrame),
    Command(ReliablePathCommand),
    PeerStatusRequest(u64),
    SenderObservationDue,
    HeartbeatDue,
    DatagramWork(ServerTcpDatagramWork),
}

enum ServerTcpPathDrainEvent {
    Incoming(Option<Result<ReceivedPathFrame, EncryptedFramedTransportError>>),
    Command(Option<ReliablePathCommand>),
}

/// Owned state transferred from authenticated admission into the long-lived actor.
pub(in crate::runtime::path::tcp) struct ServerTcpPathAdmission {
    pub(in crate::runtime::path::tcp) context: ServerPathContext,
    pub(in crate::runtime::path::tcp) session_id: SessionId,
    pub(in crate::runtime::path::tcp) path_id: PathId,
    pub(in crate::runtime::path::tcp) path_registration: ServerCarrierPathRegistration,
    pub(in crate::runtime::path::tcp) writer: ServerTcpWriter,
    pub(in crate::runtime::path::tcp) path_frames: PathFrameReceiver<EncryptedFramedTransportError>,
    pub(in crate::runtime::path::tcp) native_terminal:
        Option<tokio::sync::oneshot::Receiver<EncryptedFramedTransportError>>,
    pub(in crate::runtime::path::tcp) heartbeat: Arc<TcpCarrierHeartbeat>,
    pub(in crate::runtime::path::tcp) commands_tx: ReliablePathCommandSender,
    pub(in crate::runtime::path::tcp) commands_rx: ReliablePathCommandReceivers,
    pub(in crate::runtime::path::tcp) evidence: ServerTcpEvidenceState,
    pub(in crate::runtime::path::tcp) peer_status: PeerStatusCarrier,
}

pub(in crate::runtime::path::tcp) struct ServerTcpPathSession {
    session_id: SessionId,
    path_id: PathId,
    state: ServerTcpCarrierState,
    // Field order releases probe/flow RAII before queues and registration.
    evidence: ServerTcpEvidenceState,
    datagrams: ServerTcpDatagramState,
    ip_tunnels: ServerTcpIpTunnelState,
    streams: ServerTcpStreamState,
    commands_rx: ReliablePathCommandReceivers,
    commands_tx: ReliablePathCommandSender,
    path_frames: PathFrameReceiver<EncryptedFramedTransportError>,
    native_terminal: Option<tokio::sync::oneshot::Receiver<EncryptedFramedTransportError>>,
    heartbeat: Arc<TcpCarrierHeartbeat>,
    deferred_input: Option<ReceivedPathFrame>,
    writer: ServerTcpWriter,
    peer_status: PeerStatusCarrier,
    path_registration: ServerCarrierPathRegistration,
    context: ServerPathContext,
}

impl ServerTcpPathSession {
    pub(in crate::runtime::path::tcp) fn new(admission: ServerTcpPathAdmission) -> Self {
        let max_udp_flows_per_session = admission.context.max_udp_flows_per_session;
        #[cfg(feature = "lab-diagnostics")]
        let admission = {
            let mut admission = admission;
            // Noise read halves never emit native writes; TLS read-side
            // protocol output would invalidate this exclusive-writer bracket.
            if admission.context.tls.shared_transport_secret_configured() {
                admission.evidence.lab_enable_wire_frontier((
                    admission.session_id.0,
                    u64::from(admission.path_id.0),
                    admission.path_registration.path_instance_id().as_u64(),
                ));
            }
            admission
        };
        let mut admission = admission;
        admission.writer.peer_path_id = Some(admission.path_id);
        Self {
            session_id: admission.session_id,
            path_id: admission.path_id,
            state: ServerTcpCarrierState::Active,
            evidence: admission.evidence,
            datagrams: ServerTcpDatagramState::new(max_udp_flows_per_session),
            ip_tunnels: ServerTcpIpTunnelState::new(),
            streams: ServerTcpStreamState::new(),
            commands_rx: admission.commands_rx,
            commands_tx: admission.commands_tx,
            path_frames: admission.path_frames,
            native_terminal: admission.native_terminal,
            heartbeat: admission.heartbeat,
            deferred_input: None,
            writer: admission.writer,
            peer_status: admission.peer_status,
            path_registration: admission.path_registration,
            context: admission.context,
        }
    }

    pub(in crate::runtime::path::tcp) async fn run(self) -> Result<(), RuntimeError> {
        let execution_domain = self
            .context
            .reliable_streams
            .session_execution_domain(self.session_id)?;
        execution_domain.wrap(self.run_in_session()).await
    }

    async fn run_in_session(mut self) -> Result<(), RuntimeError> {
        let retirement = self
            .context
            .wait_for_credential_retirement(self.path_registration.principal_permit().clone());
        tokio::pin!(retirement);
        let session_retirement = self.path_registration.session_retirement().wait();
        tokio::pin!(session_retirement);
        let drain_signal = self.commands_tx.path_drain_signal();
        let drain_expiry =
            drain_signal.wait_for_drain_deadline(self.context.session_retention_timeout);
        tokio::pin!(drain_expiry);
        let carrier_terminal_signal = self.commands_tx.terminal_signal();
        let carrier_terminal = carrier_terminal_signal.wait();
        tokio::pin!(carrier_terminal);
        let heartbeat_owner = self.heartbeat.clone();
        let heartbeat_failure = heartbeat_owner.clone().failure_future();
        tokio::pin!(heartbeat_failure);
        let mut native_terminal = self.native_terminal.take();
        let suspension = self.commands_rx.writer_suspension();
        let (mut result, reconcile_native, mut retirement_reason) = {
            let native_result = async {
                match native_terminal.as_mut() {
                    Some(receiver) => match receiver.await {
                        Ok(error) => error,
                        // Reader cancellation without an owned transport result is
                        // not a new result class. The shared lifecycle signal owns
                        // any external failure or planned retirement instead.
                        Err(_) => std::future::pending::<EncryptedFramedTransportError>().await,
                    },
                    None => std::future::pending::<EncryptedFramedTransportError>().await,
                }
            };
            tokio::pin!(native_result);
            // Rule P of the prepared sole notice: a writer loop that
            // suspends anywhere but in its own command receive, or ends,
            // hands back what it answered for alone.
            let active = std::pin::pin!(self.run_active());
            let active = suspension.guard(active);
            tokio::select! {
                biased;
                reason = &mut session_retirement => (Err(RuntimeError::RemoteClosed(reason)), false, "session_retired"),
                () = &mut retirement => (Ok(()), false, "credential_retired"),
                error = &mut native_result => (server_tcp_native_result(error), false, "transport_closed"),
                cause = &mut carrier_terminal => match cause {
                    ReliablePathCarrierTerminalCause::Failed => {
                        (Err(RuntimeError::ReliablePathSessionClosed), true, "transport_error")
                    }
                    ReliablePathCarrierTerminalCause::Retired => (Ok(()), false, "planned_retirement"),
                },
                () = &mut drain_expiry => (Err(RuntimeError::ReliablePathSessionClosed), false, "drain_timeout"),
                failure = &mut heartbeat_failure => (
                    server_tcp_heartbeat_failure(&heartbeat_owner, failure),
                    false,
                    failure.reason(),
                ),
                result = active => {
                    // Native readiness can observe a carrier close before a
                    // framed write or the reader does. It has the same terminal
                    // scope; unrelated application I/O is never normalized here.
                    let result = match result {
                        Err(RuntimeError::Encrypted(error)) if encrypted_framed_peer_closed(&error) => Ok(()),
                        result => result,
                    };
                    let reconcile = matches!(result, Ok(()) | Err(RuntimeError::ReliablePathSessionClosed));
                    (result, reconcile, "actor_completed")
                },
            }
        };
        if retirement_reason == "actor_completed"
            && result.is_ok()
            && let Some(failure) = heartbeat_owner.current_failure()
        {
            retirement_reason = failure.reason();
            result = server_tcp_heartbeat_failure(&heartbeat_owner, failure);
        }
        let result = if reconcile_native {
            // A biased select is not an atomic snapshot. The reader may publish
            // its result and failure fence after the native branch polls Pending,
            // but before the carrier or closed frame mailbox is polled. Take a
            // ready result directly: another Future poll could still be deferred
            // by cooperative task budgeting. Never wait for an external failure
            // to produce a native result. Explicit terminal outcomes keep priority.
            match native_terminal
                .as_mut()
                .and_then(|receiver| receiver.try_recv().ok())
            {
                Some(error) => server_tcp_native_result(error),
                None => result,
            }
        } else {
            result
        };
        // Native EOF/error, credential expiry, session retirement, and drain
        // expiry all retire this exact registry instance explicitly. Ordered
        // successful drain already began the same idempotent transaction and
        // remains the only path that writes PATH_CLOSE.
        self.commands_rx.withdraw_writer_ready();
        self.path_registration.retirement_reason(retirement_reason);
        let _ = self.path_registration.begin_retirement();
        result
    }

    async fn run_active(&mut self) -> Result<(), RuntimeError> {
        let mut last_handoff_check_at = None::<std::time::Instant>;
        loop {
            // A deferred requalification barrier can retry without reaching
            // event receive. Cooperate between completed writer runs, before
            // taking deferred input or synchronously queued priority work.
            tokio::task::coop::consume_budget().await;
            let mut handoff_verified = false;
            let event = if let Some(frame) = self.deferred_input.take() {
                self.commands_rx.withdraw_writer_ready();
                Some(ServerTcpPathEvent::Frame(frame))
            } else {
                self.commands_tx.publish_tcp_peer_service(
                    self.path_registration.path_instance_id(),
                    self.evidence.peer_service.snapshot(),
                    self.evidence.peer_service.custody(),
                );
                let has_reliable_work =
                    !self.streams.is_empty() || self.commands_rx.has_prepared_activity();
                let peer_handoff = self.evidence.peer_service.allows_handoff();
                let need_handoff_poll = peer_handoff
                    && (has_reliable_work
                        || last_handoff_check_at.is_none_or(|prev| {
                            prev.elapsed() >= std::time::Duration::from_millis(5)
                        }));
                let may_handoff = if need_handoff_poll {
                    let allowed = self.writer.allows_original_handoff()?;
                    last_handoff_check_at = Some(std::time::Instant::now());
                    allowed
                } else {
                    peer_handoff && !has_reliable_work
                };
                handoff_verified = need_handoff_poll && may_handoff;
                if has_reliable_work && may_handoff {
                    let _ = self
                        .commands_rx
                        .writer_ready_boundary(self.path_registration.path_instance_id());
                } else {
                    self.commands_rx.withdraw_writer_ready();
                }
                tokio::select! {
                    biased;
                    // Probe deadlines are independent of outbound product
                    // activity. Service an already-due challenge before a
                    // continuously ready command queue can monopolize actor
                    // turns. Accepted PATH_DRAIN was published by the
                    // authenticated reader before it entered this mailbox,
                    // so graceful drain still suppresses new probes.
                    _ = self.heartbeat.wait_until_due() => {
                        Some(ServerTcpPathEvent::HeartbeatDue)
                    }
                    event = recv_server_tcp_path_event(
                        &mut self.path_frames,
                        &mut self.commands_rx,
                        &mut self.peer_status,
                        self.evidence.next_sender_observation_at(),
                    ) => event?,
                    completion = self.datagrams.next_work() => {
                        Some(ServerTcpPathEvent::DatagramWork(completion?))
                    }
                    result = self.writer.native_writable(), if !may_handoff && peer_handoff => {
                        result?;
                        // One carrier wake, not a claimed stream's wait.
                        // Recheck and republish before ordinary arbitration.
                        continue;
                    }
                }
            };
            let Some(event) = event else {
                return Ok(());
            };
            if !matches!(
                &event,
                ServerTcpPathEvent::Command(ReliablePathCommand::PreparedOriginal(_))
            ) {
                self.commands_rx.withdraw_writer_ready();
            }
            #[cfg(feature = "lab-diagnostics")]
            self.evidence
                .lab_set_wire_written(|| self.writer.lab_wire_bytes_written());
            self.evidence
                .observe_periodic(&self.context, &self.path_registration, self.path_id);
            match event {
                ServerTcpPathEvent::Command(command) => {
                    if matches!(
                        self.write_command_run::<true>(command, handoff_verified)
                            .await?,
                        ServerTcpSessionDisposition::Stop
                    ) {
                        return Ok(());
                    }
                }
                ServerTcpPathEvent::Frame(frame) => {
                    match self.handle_ready_input(frame).await? {
                        ServerTcpFrameDisposition::Continue => {}
                        ServerTcpFrameDisposition::BeginPathDrain => {
                            return self.run_path_drain().await;
                        }
                        ServerTcpFrameDisposition::SkipCommandPoll => {
                            if matches!(
                                self.service_ready_datagram_work().await?,
                                ServerTcpSessionDisposition::Stop
                            ) {
                                return Ok(());
                            }
                            continue;
                        }
                        ServerTcpFrameDisposition::Stop => return Ok(()),
                    }
                    self.commands_rx.resume_after_input(
                        self.path_registration.path_instance_id(),
                        || {
                            Ok(self.evidence.peer_service.allows_handoff()
                                && self.writer.allows_original_handoff()?)
                        },
                    )?;
                    if let Some(command) = try_recv_reliable_path_command(&mut self.commands_rx)
                        && matches!(
                            self.drain_commands(command).await?,
                            ServerTcpSessionDisposition::Stop
                        )
                    {
                        return Ok(());
                    }
                }
                ServerTcpPathEvent::PeerStatusRequest(request_id) => {
                    if matches!(
                        self.write_reply(Frame::PeerStatusRequest { request_id })
                            .await?,
                        ServerTcpFrameDisposition::Stop
                    ) {
                        return Ok(());
                    }
                }
                ServerTcpPathEvent::DatagramWork(completion) => {
                    let effect = self
                        .datagrams
                        .finish_work(&self.context, completion)
                        .await?;
                    if matches!(
                        self.apply_datagram_effect(effect).await?,
                        ServerTcpFrameDisposition::Stop
                    ) {
                        return Ok(());
                    }
                }
                ServerTcpPathEvent::SenderObservationDue => {}
                ServerTcpPathEvent::HeartbeatDue => match self.send_due_heartbeat().await? {
                    ServerTcpSessionDisposition::Continue => {}
                    ServerTcpSessionDisposition::Stop => return Ok(()),
                },
            }
            if matches!(
                self.service_ready_datagram_work().await?,
                ServerTcpSessionDisposition::Stop
            ) {
                return Ok(());
            }
        }
    }

    /// Service only the feedback prefix already queued when this input turn
    /// starts. Original frames retain FIFO, validation and recipient ownership;
    /// the first other frame is the existing writer/input ordering boundary.
    async fn handle_ready_input(
        &mut self,
        frame: ReceivedPathFrame,
    ) -> Result<ServerTcpFrameDisposition, RuntimeError> {
        let ready = if matches!(
            frame,
            ReceivedPathFrame::Frame(Frame::StreamAck { .. } | Frame::StreamMaxData { .. })
        ) {
            self.path_frames.len()
        } else {
            0
        };
        let disposition = self.handle_received_frame(frame).await?;
        if !matches!(disposition, ServerTcpFrameDisposition::Continue) {
            return Ok(disposition);
        }
        for _ in 0..ready {
            // A missing or closed Product may route synchronously without a
            // channel poll. Such input must still respect cooperative service.
            tokio::task::coop::consume_budget().await;
            match self.path_frames.try_recv_received() {
                Ok(Ok(
                    frame @ ReceivedPathFrame::Frame(
                        Frame::StreamAck { .. } | Frame::StreamMaxData { .. },
                    ),
                )) => {
                    let disposition = self.handle_received_frame(frame).await?;
                    if !matches!(disposition, ServerTcpFrameDisposition::Continue) {
                        return Ok(disposition);
                    }
                }
                Ok(Ok(boundary)) => {
                    self.deferred_input = Some(boundary);
                    break;
                }
                Ok(Err(error)) if encrypted_framed_peer_closed(&error) => {
                    return Ok(ServerTcpFrameDisposition::Stop);
                }
                Ok(Err(error)) => return Err(RuntimeError::Encrypted(error)),
                Err(mpsc::error::TryRecvError::Empty | mpsc::error::TryRecvError::Disconnected) => {
                    break;
                }
            }
        }
        Ok(ServerTcpFrameDisposition::Continue)
    }

    async fn send_due_heartbeat(&mut self) -> Result<ServerTcpSessionDisposition, RuntimeError> {
        let claim = self.heartbeat.claim_due_ping(
            tokio::time::Instant::now(),
            crate::runtime::identity::random_u64_sample,
        );
        let ping = match claim {
            TcpCarrierHeartbeatClaim::Claimed(ping) => ping,
            TcpCarrierHeartbeatClaim::Failed(_) => {
                return Ok(ServerTcpSessionDisposition::Stop);
            }
            TcpCarrierHeartbeatClaim::NotDue | TcpCarrierHeartbeatClaim::Draining => {
                return Ok(ServerTcpSessionDisposition::Continue);
            }
        };
        if !self
            .writer
            .write_frame(&Frame::Ping { nonce: ping.nonce })
            .await?
        {
            return Ok(ServerTcpSessionDisposition::Stop);
        }
        if self
            .heartbeat
            .mark_ping_flushed(ping.nonce, tokio::time::Instant::now())
            .is_err()
        {
            return Ok(ServerTcpSessionDisposition::Stop);
        }
        Ok(ServerTcpSessionDisposition::Continue)
    }

    async fn run_path_drain(&mut self) -> Result<(), RuntimeError> {
        self.commands_rx.withdraw_writer_ready();
        self.datagrams.cancel_openings();
        let deadline = self
            .commands_tx
            .path_drain_signal()
            .drain_deadline(self.context.session_retention_timeout)
            .ok_or(RuntimeError::Protocol(
                "TCP path drain is missing its committed lifecycle start",
            ))?;
        tokio::time::timeout_at(deadline, self.complete_path_drain())
            .await
            .map_err(|_| RuntimeError::ReliablePathSessionClosed)?
    }

    async fn complete_path_drain(&mut self) -> Result<(), RuntimeError> {
        debug_assert!(self.state == ServerTcpCarrierState::Draining);
        let retirement = self.path_registration.begin_retirement().wait();
        tokio::pin!(retirement);

        loop {
            let event = if let Some(frame) = self.deferred_input.take() {
                Some(ServerTcpPathEvent::Frame(frame))
            } else {
                tokio::select! {
                    biased;
                    () = &mut retirement => break,
                    event = recv_server_tcp_path_event(
                        &mut self.path_frames,
                        &mut self.commands_rx,
                        &mut self.peer_status,
                        self.evidence.next_sender_observation_at(),
                    ) => event?,
                    completion = self.datagrams.next_work() => {
                        Some(ServerTcpPathEvent::DatagramWork(completion?))
                    }
                }
            };
            let Some(event) = event else {
                return Ok(());
            };
            match event {
                ServerTcpPathEvent::Command(command) => {
                    if matches!(
                        self.drain_path_command(command).await?,
                        ServerTcpSessionDisposition::Stop
                    ) {
                        return Ok(());
                    }
                }
                ServerTcpPathEvent::Frame(frame) => {
                    match self.handle_received_frame(frame).await? {
                        ServerTcpFrameDisposition::Continue
                        | ServerTcpFrameDisposition::BeginPathDrain => {}
                        ServerTcpFrameDisposition::SkipCommandPoll => {
                            if matches!(
                                self.service_ready_datagram_work().await?,
                                ServerTcpSessionDisposition::Stop
                            ) {
                                return Ok(());
                            }
                            continue;
                        }
                        ServerTcpFrameDisposition::Stop => return Ok(()),
                    }
                }
                ServerTcpPathEvent::PeerStatusRequest(request_id) => {
                    if matches!(
                        self.write_reply(Frame::PeerStatusRequest { request_id })
                            .await?,
                        ServerTcpFrameDisposition::Stop
                    ) {
                        return Ok(());
                    }
                }
                ServerTcpPathEvent::DatagramWork(completion) => {
                    let effect = self
                        .datagrams
                        .finish_work(&self.context, completion)
                        .await?;
                    if matches!(
                        self.apply_datagram_effect(effect).await?,
                        ServerTcpFrameDisposition::Stop
                    ) {
                        return Ok(());
                    }
                }
                ServerTcpPathEvent::SenderObservationDue => {}
                ServerTcpPathEvent::HeartbeatDue => {}
            }
            if matches!(
                self.service_ready_datagram_work().await?,
                ServerTcpSessionDisposition::Stop
            ) {
                return Ok(());
            }
        }

        self.commands_rx.close_for_path_drain();

        loop {
            if let Some(frame) = self.deferred_input.take() {
                match self.handle_received_frame(frame).await? {
                    ServerTcpFrameDisposition::Continue
                    | ServerTcpFrameDisposition::BeginPathDrain
                    | ServerTcpFrameDisposition::SkipCommandPoll => continue,
                    ServerTcpFrameDisposition::Stop => return Ok(()),
                }
            }

            let event = {
                let command = recv_reliable_path_command_during_drain(&mut self.commands_rx);
                tokio::pin!(command);
                tokio::select! {
                    biased;
                    incoming = self.path_frames.recv_received() => {
                        ServerTcpPathDrainEvent::Incoming(incoming)
                    }
                    command = &mut command => ServerTcpPathDrainEvent::Command(command),
                }
            };
            match event {
                ServerTcpPathDrainEvent::Incoming(incoming) => {
                    let frame = match incoming {
                        Some(Ok(frame)) => frame,
                        Some(Err(err)) if encrypted_framed_peer_closed(&err) => return Ok(()),
                        Some(Err(err)) => return Err(RuntimeError::Encrypted(err)),
                        None => return Ok(()),
                    };
                    match self.handle_received_frame(frame).await? {
                        ServerTcpFrameDisposition::Continue
                        | ServerTcpFrameDisposition::BeginPathDrain
                        | ServerTcpFrameDisposition::SkipCommandPoll => {}
                        ServerTcpFrameDisposition::Stop => return Ok(()),
                    }
                }
                ServerTcpPathDrainEvent::Command(command) => {
                    let Some(command) = command else {
                        break;
                    };
                    if matches!(
                        self.drain_path_command(command).await?,
                        ServerTcpSessionDisposition::Stop
                    ) {
                        return Ok(());
                    }
                }
            }
        }

        if !self.streams.is_empty() || !self.datagrams.is_empty() || !self.ip_tunnels.is_empty() {
            return Err(RuntimeError::Protocol(
                "TCP path drain preceded product attachment retirement",
            ));
        }
        debug_assert!(self.evidence.is_idle());
        self.state = ServerTcpCarrierState::Terminal;
        if !self
            .writer
            .write_frame_unflushed(&Frame::PathClose {
                path_id: self.path_id,
                reason: CloseReason::Normal,
            })
            .await?
        {
            return Ok(());
        }
        if !self.writer.flush().await? {
            return Ok(());
        }
        let _ = self.commands_rx.finish_planned_path_retirement();
        Ok(())
    }

    async fn handle_received_frame(
        &mut self,
        frame: ReceivedPathFrame,
    ) -> Result<ServerTcpFrameDisposition, RuntimeError> {
        match frame {
            ReceivedPathFrame::Frame(frame) => self.handle_frame(frame).await,
            ReceivedPathFrame::Datagram(data) => {
                #[cfg(feature = "lab-diagnostics")]
                lab_diagnostic(
                    "server_tcp_datagram_request_received",
                    format_args!(
                        "session_id={} path_id={} flow_id={} datagram_id={} payload_bytes={} remaining_ttl_ms={}",
                        self.session_id.0,
                        self.path_id.0,
                        data.flow_id.0,
                        data.datagram_id.0,
                        data.payload.len(),
                        data.expires_at
                            .saturating_duration_since(tokio::time::Instant::now())
                            .as_millis(),
                    ),
                );
                let effect = self.datagrams.handle_received_data(data)?;
                self.apply_datagram_effect(effect).await
            }
        }
    }

    async fn handle_frame(
        &mut self,
        frame: Frame,
    ) -> Result<ServerTcpFrameDisposition, RuntimeError> {
        match frame {
            Frame::OpenStream { stream_id, .. }
                if self.context.forwarding_mode == crate::config::ForwardingMode::L3 =>
            {
                self.write_reply(Frame::StreamDetach { stream_id }).await
            }
            Frame::OpenStream {
                stream_id,
                target,
                demand,
                return_plan,
            } if self.state == ServerTcpCarrierState::Active => {
                let reply = self
                    .streams
                    .open(
                        &self.context,
                        &self.path_registration,
                        &self.commands_tx,
                        self.session_id,
                        stream_id,
                        target,
                        demand,
                        return_plan,
                    )
                    .await?;
                let accepted = matches!(&reply, Some(Frame::StreamMaxData { .. }));
                let disposition = self.write_optional_reply(reply).await?;
                if !accepted || matches!(disposition, ServerTcpFrameDisposition::Stop) {
                    return Ok(disposition);
                }
                self.write_path_validation().await
            }
            Frame::OpenStream { stream_id, .. } => {
                self.write_reply(Frame::StreamDetach { stream_id }).await
            }
            Frame::OpenDatagramFlow { flow_id, .. }
                if self.context.forwarding_mode == crate::config::ForwardingMode::L3 =>
            {
                self.write_reply(Frame::DatagramClose { flow_id }).await
            }
            Frame::OpenDatagramFlow {
                flow_id, target, ..
            } if self.state == ServerTcpCarrierState::Active => {
                // The physical actor binds its own writer queue once into
                // this opening capability; downstream routes cannot substitute
                // a different sender for this authenticated registration.
                let carrier = self
                    .context
                    .reliable_streams
                    .datagram_carrier_authority(&self.path_registration)?
                    .bind_tcp_commands(self.commands_tx.clone())?;
                let effect = self
                    .datagrams
                    .open(&self.context, carrier.open_request(flow_id, target)?)
                    .await?;
                self.apply_datagram_effect(effect).await
            }
            Frame::OpenDatagramFlow { flow_id, .. } => {
                self.write_reply(Frame::DatagramClose { flow_id }).await
            }
            Frame::DatagramData {
                flow_id,
                datagram_id,
                ttl_ms,
                payload,
            } => {
                #[cfg(feature = "lab-diagnostics")]
                lab_diagnostic(
                    "server_tcp_datagram_request_received",
                    format_args!(
                        "session_id={} path_id={} flow_id={} datagram_id={} payload_bytes={} ttl_ms={}",
                        self.session_id.0,
                        self.path_id.0,
                        flow_id.0,
                        datagram_id.0,
                        payload.len(),
                        ttl_ms,
                    ),
                );
                let effect = self
                    .datagrams
                    .handle_data(flow_id, datagram_id, ttl_ms, payload)?;
                self.apply_datagram_effect(effect).await
            }
            Frame::DatagramFeedback { flow_id, received } => {
                self.datagrams.handle_feedback(
                    flow_id,
                    received,
                    self.context.codec_limits.max_ack_ranges,
                )?;
                Ok(ServerTcpFrameDisposition::Continue)
            }
            Frame::DatagramClose { flow_id } => {
                self.datagrams.remove(flow_id);
                Ok(ServerTcpFrameDisposition::Continue)
            }
            Frame::OpenIpTunnel { tunnel_id } if self.state == ServerTcpCarrierState::Active => {
                let reply = self.ip_tunnels.open(
                    &self.context,
                    &self.path_registration,
                    &self.commands_tx,
                    tunnel_id,
                )?;
                self.write_reply(reply).await
            }
            Frame::OpenIpTunnel { tunnel_id } => {
                self.write_reply(Frame::IpTunnelClose {
                    tunnel_id,
                    reason: CloseReason::PolicyRejected,
                })
                .await
            }
            Frame::IpPacket {
                tunnel_id,
                packet_id,
                payload,
            } => {
                self.ip_tunnels.receive(tunnel_id, packet_id, payload)?;
                Ok(ServerTcpFrameDisposition::Continue)
            }
            Frame::IpTunnelClose { tunnel_id, .. } => {
                self.ip_tunnels.close(tunnel_id);
                Ok(ServerTcpFrameDisposition::Continue)
            }
            Frame::IpTunnelReady { .. } => Err(RuntimeError::Protocol(
                "TCP server received IP tunnel readiness",
            )),
            frame @ Frame::StreamRequalifyData { stream_id, .. } => {
                match self.streams.try_route_frame(
                    &self.context,
                    &self.path_registration,
                    self.path_id,
                    stream_id,
                    frame,
                )? {
                    ServerStreamFrameRoute::Routed => {}
                    ServerStreamFrameRoute::Barrier(frame) => {
                        self.deferred_input = Some(ReceivedPathFrame::Frame(frame));
                    }
                    ServerStreamFrameRoute::Mailbox(_) => {
                        unreachable!("requalification uses reply credit, not the Product mailbox");
                    }
                }
                Ok(ServerTcpFrameDisposition::Continue)
            }
            frame @ (Frame::StreamData { stream_id, .. }
            | Frame::StreamAck { stream_id, .. }
            | Frame::StreamFeedbackProbe { stream_id, .. }
            | Frame::StreamFeedbackReceipt { stream_id, .. }
            | Frame::StreamReturnPlanFinal { stream_id, .. }
            | Frame::StreamRequalifyAck { stream_id, .. }
            | Frame::StreamMaxData { stream_id, .. }
            | Frame::StreamFin { stream_id, .. }
            | Frame::StreamReset { stream_id, .. }) => {
                self.streams
                    .route_frame(
                        &self.context,
                        &self.path_registration,
                        self.path_id,
                        stream_id,
                        frame,
                    )
                    .await?;
                Ok(ServerTcpFrameDisposition::Continue)
            }
            Frame::StreamDetach { stream_id } => {
                self.streams
                    .detach(&self.context, &self.path_registration, stream_id)?;
                Ok(ServerTcpFrameDisposition::Continue)
            }
            Frame::Ping { nonce } => self.write_reply(Frame::Pong { nonce }).await,
            Frame::PathProofData {
                path_id: proof_path_id,
                proof_id,
                payload,
            } if proof_path_id == self.path_id && self.state == ServerTcpCarrierState::Active => {
                let reply =
                    self.evidence
                        .handle_path_proof_data(self.path_id, proof_id, payload.len());
                self.write_reply(reply).await
            }
            Frame::PathProofAck {
                path_id: proof_path_id,
                proof_id,
                payload_bytes,
            } if proof_path_id == self.path_id && self.state == ServerTcpCarrierState::Active => {
                self.evidence.handle_path_proof_ack(
                    &self.context,
                    &self.path_registration,
                    self.path_id,
                    proof_id,
                    payload_bytes,
                );
                self.commands_tx.publish_tcp_peer_service(
                    self.path_registration.path_instance_id(),
                    self.evidence.peer_service.snapshot(),
                    self.evidence.peer_service.custody(),
                );
                Ok(ServerTcpFrameDisposition::Continue)
            }
            Frame::PathCapacityData {
                path_id: capacity_path_id,
                measurement_id,
                payload,
            } if capacity_path_id == self.path_id
                && self.state == ServerTcpCarrierState::Active =>
            {
                self.evidence
                    .handle_request_capacity_data(measurement_id, payload.len())?;
                Ok(ServerTcpFrameDisposition::Continue)
            }
            Frame::PathCapacityFinish {
                path_id: capacity_path_id,
                measurement_id,
                payload_bytes,
            } if capacity_path_id == self.path_id
                && self.state == ServerTcpCarrierState::Active =>
            {
                let reply = self.evidence.handle_request_capacity_finish(
                    self.path_id,
                    measurement_id,
                    payload_bytes,
                )?;
                self.write_reply(reply).await
            }
            Frame::PathProofData {
                path_id: measurement_path_id,
                ..
            }
            | Frame::PathProofAck {
                path_id: measurement_path_id,
                ..
            }
            | Frame::PathCapacityData {
                path_id: measurement_path_id,
                ..
            }
            | Frame::PathCapacityFinish {
                path_id: measurement_path_id,
                ..
            }
            | Frame::PathCapacityReceipt {
                path_id: measurement_path_id,
                ..
            } if measurement_path_id == self.path_id
                && self.state == ServerTcpCarrierState::Draining =>
            {
                Ok(ServerTcpFrameDisposition::Continue)
            }
            Frame::PathMetrics { metrics } if metrics.path_id == self.path_id => {
                self.evidence
                    .record_peer_metrics(&self.context, &self.path_registration, metrics);
                Ok(ServerTcpFrameDisposition::Continue)
            }
            Frame::PathStatus {
                path_id: status_path_id,
                sequence,
                usage,
            } if status_path_id == self.path_id => {
                self.context.reliable_streams.record_peer_path_usage(
                    &self.path_registration,
                    sequence,
                    usage,
                );
                Ok(ServerTcpFrameDisposition::Continue)
            }
            Frame::PathStatus { .. } => Err(RuntimeError::Protocol(
                "TCP path usage advertisement path mismatch",
            )),
            Frame::PeerStatusRequest { request_id } => {
                let response =
                    self.peer_status
                        .response_frame(request_id, self.context.codec_limits, || {
                            Some(self.context.peer_status_snapshot(self.session_id))
                        });
                self.write_reply(response).await
            }
            Frame::PeerStatusResponse {
                request_id,
                code,
                paths,
            } => {
                let _ = self.peer_status.receive_response(request_id, code, paths);
                Ok(ServerTcpFrameDisposition::Continue)
            }
            Frame::PathDrain {
                path_id: drain_path_id,
            } if drain_path_id == self.path_id => match self.state {
                ServerTcpCarrierState::Active => {
                    self.ip_tunnels.clear();
                    self.commands_tx.begin_path_drain();
                    self.state = ServerTcpCarrierState::Draining;
                    self.path_registration.set_state(PeerPathState::Draining);
                    self.evidence.cancel_for_path_drain();
                    Ok(ServerTcpFrameDisposition::BeginPathDrain)
                }
                ServerTcpCarrierState::Draining | ServerTcpCarrierState::Terminal => {
                    Err(RuntimeError::Protocol("duplicate TCP path drain request"))
                }
            },
            Frame::PathDrain { .. } => Err(RuntimeError::Protocol(
                "TCP path drain request path mismatch",
            )),
            Frame::PathClose { .. } => Err(RuntimeError::Protocol(
                "TCP server received peer path close",
            )),
            Frame::SessionClose { reason } => {
                self.context.retire_session(self.session_id, reason);
                Ok(ServerTcpFrameDisposition::Stop)
            }
            _ => Err(RuntimeError::Protocol("unexpected TCP path session frame")),
        }
    }

    async fn drain_commands(
        &mut self,
        first_command: ReliablePathCommand,
    ) -> Result<ServerTcpSessionDisposition, RuntimeError> {
        self.write_command_run::<true>(first_command, false).await
    }

    async fn drain_path_command(
        &mut self,
        command: ReliablePathCommand,
    ) -> Result<ServerTcpSessionDisposition, RuntimeError> {
        let pending_bytes = reliable_path_command_pending_bytes(&command);
        match command {
            ReliablePathCommand::SendFrame(frame)
                if server_tcp_frame_is_measurement_only(&frame) =>
            {
                self.commands_rx
                    .release_pending_command_bytes(pending_bytes);
                Ok(ServerTcpSessionDisposition::Continue)
            }
            #[cfg(test)]
            ReliablePathCommand::SendTcpCapacityProbe(probe) => {
                drop(probe);
                self.commands_rx
                    .release_pending_command_bytes(pending_bytes);
                Ok(ServerTcpSessionDisposition::Continue)
            }
            command => self.write_command_run::<false>(command, false).await,
        }
    }

    async fn write_command_run<const POLL_READY: bool>(
        &mut self,
        first_command: ReliablePathCommand,
        mut handoff_verified: bool,
    ) -> Result<ServerTcpSessionDisposition, RuntimeError> {
        #[cfg(feature = "lab-diagnostics")]
        let drain_started = Instant::now();
        let byte_budget = reliable_path_command_writer_run_budget_bytes(self.context.mux_limits);
        let item_budget = reliable_path_command_writer_run_budget_items(self.context.mux_limits);
        let mut next_command = Some(first_command);
        self.writer.begin_transaction()?;
        #[cfg(feature = "lab-diagnostics")]
        let mut sent_bytes = 0usize;
        #[cfg(not(feature = "lab-diagnostics"))]
        let sent_bytes = 0usize;
        let mut sent_items = 0usize;
        let mut writer_pending_bytes = 0usize;

        loop {
            let Some(command) = next_command.take().or_else(|| {
                POLL_READY
                    .then(|| try_recv_reliable_path_command(&mut self.commands_rx))
                    .flatten()
            }) else {
                if POLL_READY
                    && try_coalesce_reliable_path_writer_run(
                        &mut self.commands_rx,
                        &mut next_command,
                        sent_items,
                        sent_bytes,
                        byte_budget,
                        item_budget,
                    )
                    .await
                {
                    continue;
                }
                break;
            };
            let pending_bytes = reliable_path_command_pending_bytes(&command);
            if !matches!(&command, ReliablePathCommand::PreparedOriginal(_)) {
                self.commands_rx.withdraw_writer_ready();
            }
            #[cfg(feature = "lab-diagnostics")]
            let writer_run_bytes = reliable_path_command_writer_run_bytes(&command);
            if let ReliablePathCommand::SendFrame(Frame::DatagramClose { flow_id }) = &command {
                self.datagrams.remove(*flow_id);
            }
            match command {
                ReliablePathCommand::PreparedOriginal(work) => {
                    let instance = self.path_registration.path_instance_id();
                    if !POLL_READY
                        || self.state != ServerTcpCarrierState::Active
                        || work.response_instance().is_none()
                        || work.path_instance_id() != instance
                    {
                        break;
                    }
                    let already_verified = std::mem::replace(&mut handoff_verified, false);
                    let work = if !already_verified
                        && (!self.evidence.peer_service.allows_handoff()
                            || !self.writer.allows_original_handoff()?)
                    {
                        // Preserve the notice's position, releasing any exclusive
                        // responsibility before the fresh handoff check.
                        let peer_service = &self.evidence.peer_service;
                        let writer = &self.writer;
                        let Some(work) =
                            self.commands_rx.park_refused_prepared_work(work, || {
                                Ok::<_, RuntimeError>(
                                    !peer_service.allows_handoff()
                                        || !writer.allows_original_handoff()?,
                                )
                            })?
                        else {
                            break;
                        };
                        work
                    } else {
                        work
                    };
                    let Some(ready) = self.commands_rx.writer_ready_boundary(instance) else {
                        break;
                    };
                    match work.try_claim(ready) {
                        PreparedOriginalClaim::Claimed {
                            frame,
                            source_backlogged,
                            requeue_needed,
                        } => {
                            self.evidence
                                .peer_service
                                .record_original_source_backlog(source_backlogged);
                            let bytes = self.commands_rx.register_claimed_writer_frame(&frame);
                            writer_pending_bytes = writer_pending_bytes.checked_add(bytes).ok_or(
                                RuntimeError::Protocol(
                                    "server TCP writer transaction byte overflow",
                                ),
                            )?;
                            #[cfg(feature = "lab-diagnostics")]
                            {
                                sent_bytes = sent_bytes.saturating_add(
                                    crate::protocol::codec::encoded_frame_capacity_hint(&frame)
                                        .max(1),
                                );
                                sent_items = sent_items.saturating_add(1);
                            }
                            self.writer.stage_transaction_frame(frame)?;
                            if requeue_needed {
                                work.requeue();
                            } else {
                                drop(work);
                            }
                            if matches!(
                                self.commit_transaction_respecting_deferred_input(
                                    &mut writer_pending_bytes
                                )
                                .await?,
                                ServerTcpSessionDisposition::Stop
                            ) {
                                return Ok(ServerTcpSessionDisposition::Stop);
                            }
                        }
                        PreparedOriginalClaim::RecoveryQueued => {
                            work.requeue();
                            if matches!(
                                self.commit_transaction_respecting_deferred_input(
                                    &mut writer_pending_bytes,
                                )
                                .await?,
                                ServerTcpSessionDisposition::Stop
                            ) {
                                return Ok(ServerTcpSessionDisposition::Stop);
                            }
                        }
                        PreparedOriginalClaim::Busy(wait) => {
                            self.commands_rx.defer_prepared_work(work, wait)
                        }
                        PreparedOriginalClaim::CarrierFailed(error) => return Err(error),
                        PreparedOriginalClaim::Blocked(wait) => {
                            self.commands_rx.defer_prepared_work(work, wait)
                        }
                        PreparedOriginalClaim::Empty => {}
                    }
                    // A source notice is not a future payload queue. Successful
                    // claims use the same one-frame protected transaction;
                    // refusals preserve the idle epoch and defer on real change.
                    break;
                }
                ReliablePathCommand::SendServerDatagram {
                    mut frame,
                    expires_at,
                    mut settlement,
                } => {
                    let Frame::DatagramData { ttl_ms, .. } = &mut frame else {
                        self.commands_rx
                            .release_pending_command_bytes(pending_bytes);
                        settlement.not_admitted_because(crate::runtime::path::commands::ServerDatagramWriteRefusal::EncodingFailed);
                        return Err(RuntimeError::Protocol(
                            "server datagram command is not payload",
                        ));
                    };
                    if !settlement.try_start(expires_at) {
                        self.commands_rx
                            .release_pending_command_bytes(pending_bytes);
                        break;
                    }
                    *ttl_ms = expires_at
                        .saturating_duration_since(tokio::time::Instant::now())
                        .as_millis()
                        .max(1)
                        .min(u128::from(u32::MAX)) as u32;
                    writer_pending_bytes = writer_pending_bytes.checked_add(pending_bytes).ok_or(
                        RuntimeError::Protocol("server TCP writer transaction byte overflow"),
                    )?;
                    if let Err(error) = self.writer.stage_transaction_frame(frame) {
                        settlement.not_admitted_because(crate::runtime::path::commands::ServerDatagramWriteRefusal::EncodingFailed);
                        return Err(error);
                    }
                    #[cfg(feature = "lab-diagnostics")]
                    {
                        sent_bytes = sent_bytes.saturating_add(writer_run_bytes);
                        sent_items = sent_items.saturating_add(1);
                    }
                    // Once commit starts, cancellation/early carrier stop cannot
                    // prove zero bytes. Dropping the started guard publishes that
                    // uncertainty; never retry a partial TCP frame on this carrier.
                    match self
                        .commit_transaction_respecting_deferred_input(&mut writer_pending_bytes)
                        .await?
                    {
                        ServerTcpSessionDisposition::Continue => settlement.admitted(),
                        ServerTcpSessionDisposition::Stop => {
                            return Ok(ServerTcpSessionDisposition::Stop);
                        }
                    }
                    break;
                }
                ReliablePathCommand::SendFrame(frame)
                    if reliable_path_frame_requires_capacity_command(&frame) =>
                {
                    self.commands_rx
                        .release_pending_command_bytes(pending_bytes);
                    return Err(RuntimeError::Protocol(
                        "server TCP path received an untyped capacity frame",
                    ));
                }
                ReliablePathCommand::SendFrame(frame) => {
                    writer_pending_bytes = writer_pending_bytes.checked_add(pending_bytes).ok_or(
                        RuntimeError::Protocol("server TCP writer transaction byte overflow"),
                    )?;
                    #[cfg(feature = "lab-diagnostics")]
                    {
                        sent_bytes = sent_bytes.saturating_add(writer_run_bytes);
                        sent_items = sent_items.saturating_add(1);
                    }
                    let feedback = reliable_path_feedback_frame(&frame);
                    self.writer.stage_transaction_frame(frame)?;
                    // Feedback snapshots already queued behind this one share
                    // its protected write instead of one syscall each.
                    let mut staged = 1;
                    while POLL_READY && feedback && staged < RELIABLE_PATH_FEEDBACK_COALESCE_FRAMES
                    {
                        match try_recv_reliable_path_feedback_command(&mut self.commands_rx) {
                            Some(Ok((frame, bytes))) => {
                                writer_pending_bytes = writer_pending_bytes
                                    .checked_add(bytes)
                                    .ok_or(RuntimeError::Protocol(
                                        "server TCP writer transaction byte overflow",
                                    ))?;
                                self.writer.stage_coalesced_feedback_frame(frame)?;
                                staged += 1;
                            }
                            Some(Err(command)) => {
                                next_command = Some(command);
                                break;
                            }
                            None => break,
                        }
                    }
                    if matches!(
                        self.commit_transaction_respecting_deferred_input(
                            &mut writer_pending_bytes,
                        )
                        .await?,
                        ServerTcpSessionDisposition::Stop
                    ) {
                        return Ok(ServerTcpSessionDisposition::Stop);
                    }
                    // One ordinary frame (or one feedback batch) is one
                    // irreversible transaction. A head already taken while
                    // coalescing was queued before any input deferred during
                    // this write; it is the actor's next arbitration.
                    if next_command.is_some() {
                        continue;
                    }
                    break;
                }
                #[cfg(test)]
                ReliablePathCommand::SendTcpCapacityProbe(probe) => {
                    drop(probe);
                    self.commands_rx
                        .release_pending_command_bytes(pending_bytes);
                    return Err(RuntimeError::Protocol(
                        "server TCP path received request capacity command",
                    ));
                }
                ReliablePathCommand::ResetAndCloseStream { stream_id, reason } => {
                    // A TCP session is shared, so retire only this attachment
                    // after its reset has entered the ordered carrier writer.
                    writer_pending_bytes = writer_pending_bytes.checked_add(pending_bytes).ok_or(
                        RuntimeError::Protocol("server TCP writer transaction byte overflow"),
                    )?;
                    #[cfg(feature = "lab-diagnostics")]
                    {
                        sent_bytes = sent_bytes.saturating_add(writer_run_bytes);
                        sent_items = sent_items.saturating_add(1);
                    }
                    self.writer
                        .stage_transaction_frame(Frame::StreamReset { stream_id, reason })?;
                    if matches!(
                        self.commit_transaction_respecting_deferred_input(
                            &mut writer_pending_bytes,
                        )
                        .await?,
                        ServerTcpSessionDisposition::Stop
                    ) {
                        return Ok(ServerTcpSessionDisposition::Stop);
                    }
                    self.streams
                        .detach(&self.context, &self.path_registration, stream_id)?;
                    break;
                }
                ReliablePathCommand::CloseStream(stream_id) => {
                    if matches!(
                        self.commit_transaction_respecting_deferred_input(
                            &mut writer_pending_bytes,
                        )
                        .await?,
                        ServerTcpSessionDisposition::Stop
                    ) {
                        return Ok(ServerTcpSessionDisposition::Stop);
                    }
                    self.streams
                        .detach(&self.context, &self.path_registration, stream_id)?;
                    self.commands_rx
                        .release_pending_command_bytes(pending_bytes);
                    sent_items = sent_items.saturating_add(1);
                    if self.deferred_input.is_some() {
                        break;
                    }
                }
                ReliablePathCommand::PrepareConnection { .. }
                | ReliablePathCommand::OpenStream { .. }
                | ReliablePathCommand::OpenDatagramAttachment { .. }
                | ReliablePathCommand::OpenDatagramFlow { .. }
                | ReliablePathCommand::SendDatagramFrame { .. }
                | ReliablePathCommand::CloseDatagramAttachment { .. } => {
                    if matches!(
                        self.commit_transaction_respecting_deferred_input(
                            &mut writer_pending_bytes,
                        )
                        .await?,
                        ServerTcpSessionDisposition::Stop
                    ) {
                        return Ok(ServerTcpSessionDisposition::Stop);
                    }
                    return Err(RuntimeError::Protocol(
                        "server TCP path received client session command",
                    ));
                }
                ReliablePathCommand::CancelTcpOpen { .. } => {
                    if matches!(
                        self.commit_transaction_respecting_deferred_input(
                            &mut writer_pending_bytes,
                        )
                        .await?,
                        ServerTcpSessionDisposition::Stop
                    ) {
                        return Ok(ServerTcpSessionDisposition::Stop);
                    }
                    return Err(RuntimeError::Protocol(
                        "server TCP path received client open cancellation",
                    ));
                }
            }
            if sent_bytes >= byte_budget || sent_items >= item_budget {
                break;
            }
        }

        if self.deferred_input.is_none() {
            if matches!(
                self.commit_transaction_respecting_deferred_input(&mut writer_pending_bytes)
                    .await?,
                ServerTcpSessionDisposition::Stop
            ) {
                return Ok(ServerTcpSessionDisposition::Stop);
            }
        } else {
            // The exact probe retained in `deferred_input` already owns the
            // sole carrier-input slot, so commit this transaction without
            // the receive interlock and leave that input untouched.
            if matches!(
                self.commit_transaction_respecting_deferred_input(&mut writer_pending_bytes)
                    .await?,
                ServerTcpSessionDisposition::Stop
            ) {
                return Ok(ServerTcpSessionDisposition::Stop);
            }
        }

        #[cfg(feature = "lab-diagnostics")]
        lab_diagnostic(
            "path_writer_drain",
            format_args!(
                "role=server underlay=Tcp path_id={} sent_items={} sent_bytes={} byte_budget={} item_budget={} pending_bytes_after={} elapsed_us={} hit_byte_budget={} hit_item_budget={}",
                self.path_id.0,
                sent_items,
                sent_bytes,
                byte_budget,
                item_budget,
                self.commands_rx.pending_bytes(),
                drain_started.elapsed().as_micros(),
                sent_bytes >= byte_budget,
                sent_items >= item_budget,
            ),
        );
        Ok(ServerTcpSessionDisposition::Continue)
    }

    /// Commits the current writer transaction without polling the carrier input
    /// when that exact input slot already retains a backpressured frame.
    async fn commit_transaction_respecting_deferred_input(
        &mut self,
        writer_pending_bytes: &mut usize,
    ) -> Result<ServerTcpSessionDisposition, RuntimeError> {
        if self.deferred_input.is_none() {
            return self
                .commit_transaction_interlocked(writer_pending_bytes)
                .await;
        }
        let wrote = self.writer.commit_transaction(&mut self.evidence).await?;
        if wrote && *writer_pending_bytes > 0 {
            #[cfg(feature = "lab-diagnostics")]
            self.evidence
                .lab_set_wire_written(|| self.writer.lab_wire_bytes_written());
            self.evidence
                .observe_after_write(&self.context, &self.path_registration, self.path_id);
        }
        if wrote {
            self.commands_rx
                .release_pending_command_bytes(std::mem::take(writer_pending_bytes));
        }
        Ok(if wrote {
            ServerTcpSessionDisposition::Continue
        } else {
            ServerTcpSessionDisposition::Stop
        })
    }

    async fn commit_transaction_interlocked(
        &mut self,
        writer_pending_bytes: &mut usize,
    ) -> Result<ServerTcpSessionDisposition, RuntimeError> {
        debug_assert!(self.deferred_input.is_none());
        let mut routed_frames = 0usize;
        let mut mailbox: Option<PendingMailboxFrame> = None;
        let write_result = {
            let write = self.writer.commit_transaction(&mut self.evidence);
            tokio::pin!(write);
            loop {
                tokio::select! {
                    biased;
                    result = &mut write => {
                        if let Some(pending) = mailbox.take() {
                            self.deferred_input = Some(ReceivedPathFrame::Frame(pending.into_frame()));
                        }
                        break result?;
                    }
                    _ = async { mailbox.as_mut().expect("pending mailbox").deliver().await },
                        if mailbox.is_some() => {
                        mailbox = None;
                        routed_frames = routed_frames.saturating_add(1);
                    }
                    incoming = self.path_frames.recv_received(), if self.deferred_input.is_none() && mailbox.is_none() => {
                        let frame = match incoming {
                            Some(Ok(frame)) => frame,
                            Some(Err(err)) if encrypted_framed_peer_closed(&err) => {
                                return Ok(ServerTcpSessionDisposition::Stop);
                            }
                            Some(Err(err)) => return Err(RuntimeError::Encrypted(err)),
                            None => return Ok(ServerTcpSessionDisposition::Stop),
                        };
                        let frame = match frame {
                            ReceivedPathFrame::Frame(frame) => frame,
                            data @ ReceivedPathFrame::Datagram(_) => {
                                self.deferred_input = Some(data);
                                continue;
                            }
                        };
                        let stream_id = match &frame {
                            Frame::StreamData { stream_id, .. }
                            | Frame::StreamAck { stream_id, .. }
                            | Frame::StreamFeedbackProbe { stream_id, .. }
                            | Frame::StreamFeedbackReceipt { stream_id, .. }
                            | Frame::StreamReturnPlanFinal { stream_id, .. }
                            | Frame::StreamRequalifyData { stream_id, .. }
                            | Frame::StreamRequalifyAck { stream_id, .. }
                            | Frame::StreamMaxData { stream_id, .. }
                            | Frame::StreamFin { stream_id, .. }
                            | Frame::StreamReset { stream_id, .. } => Some(*stream_id),
                            _ => None,
                        };
                        match stream_id {
                            Some(stream_id) => match self.streams.try_route_frame(
                                &self.context,
                                &self.path_registration,
                                self.path_id,
                                stream_id,
                                frame,
                            )? {
                                ServerStreamFrameRoute::Routed => {
                                    routed_frames = routed_frames.saturating_add(1);
                                }
                                ServerStreamFrameRoute::Barrier(frame) => {
                                    self.deferred_input = Some(ReceivedPathFrame::Frame(frame));
                                }
                                ServerStreamFrameRoute::Mailbox(pending) => mailbox = Some(pending),
                            },
                            None => self.deferred_input = Some(ReceivedPathFrame::Frame(frame)),
                        }
                    }
                }
            }
        };
        if write_result {
            if *writer_pending_bytes > 0 {
                #[cfg(feature = "lab-diagnostics")]
                self.evidence
                    .lab_set_wire_written(|| self.writer.lab_wire_bytes_written());
                self.evidence.observe_after_write(
                    &self.context,
                    &self.path_registration,
                    self.path_id,
                );
            }
            self.commands_rx
                .release_pending_command_bytes(std::mem::take(writer_pending_bytes));
        }
        #[cfg(not(feature = "lab-diagnostics"))]
        let _ = routed_frames;
        #[cfg(feature = "lab-diagnostics")]
        if routed_frames > 0 || self.deferred_input.is_some() {
            lab_diagnostic(
                "server_tcp_write_feedback_interlock",
                format_args!(
                    "path_id={} routed_frames={} deferred_frames={}",
                    self.path_id.0,
                    routed_frames,
                    usize::from(self.deferred_input.is_some()),
                ),
            );
        }
        if write_result {
            Ok(ServerTcpSessionDisposition::Continue)
        } else {
            Ok(ServerTcpSessionDisposition::Stop)
        }
    }

    async fn service_ready_datagram_work(
        &mut self,
    ) -> Result<ServerTcpSessionDisposition, RuntimeError> {
        // Do not step ahead of the existing deferred input/writer barrier.
        if self.deferred_input.is_none()
            && let Some(completion) = self.datagrams.take_ready_work().await?
        {
            // A refused prepared notice leaves the idle epoch published. This
            // completion and its reply occupy the writer like any command.
            self.commands_rx.withdraw_writer_ready();
            let effect = self
                .datagrams
                .finish_work(&self.context, completion)
                .await?;
            if matches!(
                self.apply_datagram_effect(effect).await?,
                ServerTcpFrameDisposition::Stop
            ) {
                return Ok(ServerTcpSessionDisposition::Stop);
            }
        }
        Ok(ServerTcpSessionDisposition::Continue)
    }

    async fn apply_datagram_effect(
        &mut self,
        effect: ServerTcpDatagramEffect,
    ) -> Result<ServerTcpFrameDisposition, RuntimeError> {
        match effect {
            ServerTcpDatagramEffect::None => Ok(ServerTcpFrameDisposition::Continue),
            ServerTcpDatagramEffect::Reply(frame) => self.write_reply(frame).await,
            ServerTcpDatagramEffect::ReplyAndSkipCommandPoll(frame) => {
                if self.writer.write_frame(&frame).await? {
                    Ok(ServerTcpFrameDisposition::SkipCommandPoll)
                } else {
                    Ok(ServerTcpFrameDisposition::Stop)
                }
            }
        }
    }

    async fn write_optional_reply(
        &mut self,
        frame: Option<Frame>,
    ) -> Result<ServerTcpFrameDisposition, RuntimeError> {
        match frame {
            Some(frame) => self.write_reply(frame).await,
            None => Ok(ServerTcpFrameDisposition::Continue),
        }
    }

    async fn write_path_validation(&mut self) -> Result<ServerTcpFrameDisposition, RuntimeError> {
        let Some(challenge) = self
            .path_registration
            .path_validation_challenge(self.context.mux_limits)
        else {
            return Ok(ServerTcpFrameDisposition::Continue);
        };
        if !self.writer.write_frame(&challenge).await? {
            return Ok(ServerTcpFrameDisposition::Stop);
        }
        self.evidence.record_sent_frame(&challenge);
        Ok(ServerTcpFrameDisposition::Continue)
    }

    async fn write_reply(
        &mut self,
        frame: Frame,
    ) -> Result<ServerTcpFrameDisposition, RuntimeError> {
        if self.writer.write_frame(&frame).await? {
            Ok(ServerTcpFrameDisposition::Continue)
        } else {
            Ok(ServerTcpFrameDisposition::Stop)
        }
    }
}

fn server_tcp_frame_is_measurement_only(frame: &Frame) -> bool {
    matches!(
        frame,
        Frame::PathProofData { .. }
            | Frame::PathProofAck { .. }
            | Frame::PathCapacityData { .. }
            | Frame::PathCapacityFinish { .. }
            | Frame::PathCapacityReceipt { .. }
    )
}

async fn recv_server_tcp_path_event(
    path_frames: &mut PathFrameReceiver<EncryptedFramedTransportError>,
    commands_rx: &mut ReliablePathCommandReceivers,
    peer_status: &mut PeerStatusCarrier,
    sender_observation_at: Option<std::time::Instant>,
) -> Result<Option<ServerTcpPathEvent>, RuntimeError> {
    let sender_observation_timer = async move {
        match sender_observation_at {
            Some(deadline) => {
                tokio::time::sleep_until(tokio::time::Instant::from_std(deadline)).await;
            }
            None => std::future::pending::<()>().await,
        }
    };
    tokio::pin!(sender_observation_timer);
    loop {
        let command_may_recv = !reliable_path_receivers_closed(commands_rx);
        tokio::select! {
            biased;
            request_id = peer_status.recv_request() => {
                if let Some(request_id) = request_id {
                    return Ok(Some(ServerTcpPathEvent::PeerStatusRequest(request_id)));
                }
            }
            frame = path_frames.recv_received() => {
                return match frame {
                    Some(Ok(frame)) => Ok(Some(ServerTcpPathEvent::Frame(frame))),
                    Some(Err(err)) if encrypted_framed_peer_closed(&err) => Ok(None),
                    Some(Err(err)) => Err(RuntimeError::Encrypted(err)),
                    // The reader task is the sole producer. Exhaustion means
                    // the carrier is gone; actor drop guards retire its path
                    // and streams regardless of transport close ordering.
                    None => Ok(None),
                };
            }
            command = recv_reliable_path_command(commands_rx), if command_may_recv => {
                match command {
                    Some(command) => return Ok(Some(ServerTcpPathEvent::Command(command))),
                    None if reliable_path_receivers_closed(commands_rx) => return Ok(None),
                    None => continue,
                }
            }
            _ = &mut sender_observation_timer => {
                return Ok(Some(ServerTcpPathEvent::SenderObservationDue));
            }
        }
    }
}

#[cfg(test)]
#[path = "tests_session.rs"]
mod tests;
