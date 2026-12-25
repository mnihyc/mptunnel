//! Public handle for the reliable TCP path actor.
//!
//! Callers provide the work's traffic class and enqueue typed commands here;
//! connection, stream, receive, capacity, and writer state remain with their
//! runtime owners.

mod capacity;
pub(in crate::runtime) mod connection;
mod datagram;
mod receive;
pub(super) mod session;
pub(super) mod state;
mod stream;
#[cfg(test)]
#[path = "client/tests_connection.rs"]
mod tests_connection;
mod writer;

use self::datagram::ClientTcpDatagramOpenCancellation;
pub(in crate::runtime) use self::datagram::{
    ClientTcpDatagramAttachment, ClientTcpDatagramInbound, ClientTcpDatagramInboundOwner,
    ClientTcpDatagramWriteError,
};
use self::session::{
    apply_authenticated_readiness_to_startup_evidence, connect_client_tcp_path,
    publish_client_tcp_replacement_connection_committed, run_client_tcp_path_session,
    run_client_tcp_path_session_with_connection,
};
pub(in crate::runtime) use self::state::ClientTcpPathSessionRuntime;
use self::stream::{ClientTcpOpenCancellation, next_client_tcp_open_attempt_id};
use crate::model::path::{
    CarrierPathInstanceId, RelayPathKey, carrier_path_instance_identity_is_available,
};
use crate::performance::ResourceLimits;
use crate::protocol::{
    CloseReason, Frame, IpPacketId, IpTunnelId, PathId, StreamDemandHint, StreamId, TargetAddr,
    UnderlayProtocol,
};
use crate::runtime::error::RuntimeError;
use crate::runtime::path::WebhookProbeTrigger;
use crate::runtime::path::commands::{
    ClientTcpOpenDeadlines, ClientTcpOpenResponse, ReliablePathCommand, ReliablePathCommandSender,
    reliable_path_command_channels, reliable_path_command_queue,
};
use crate::runtime::path::ports::OpenedReliableCarrierStream;
use crate::scheduler::TrafficClass;
use bytes::Bytes;
use std::sync::atomic::{AtomicBool, AtomicU32, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio::sync::oneshot;

pub(in crate::runtime) struct ClientTcpIpTunnelAttachment {
    handle: ClientTcpPathSessionHandle,
    commands: ReliablePathCommandSender,
    tunnel_id: IpTunnelId,
    path_instance_id: CarrierPathInstanceId,
    opened: AtomicBool,
}

impl ClientTcpIpTunnelAttachment {
    pub(in crate::runtime) fn path_instance_id(&self) -> CarrierPathInstanceId {
        self.path_instance_id
    }

    pub(in crate::runtime) fn is_current(&self) -> bool {
        self.handle.connection_instance_id() == Some(self.path_instance_id)
    }

    pub(in crate::runtime) async fn start(
        &self,
        open_deadline: tokio::time::Instant,
    ) -> Result<(), RuntimeError> {
        self.handle
            .runtime
            .state
            .session_lifecycle()
            .ensure_active()?;
        if !self.is_current() {
            return Err(RuntimeError::ReliablePathRetired);
        }
        self.opened.store(true, Ordering::Release);
        let queued = tokio::select! {
            result = self.commands.send_control(ReliablePathCommand::SendFrame(
                Frame::OpenIpTunnel { tunnel_id: self.tunnel_id },
            )) => result,
            _ = tokio::time::sleep_until(open_deadline) => {
                self.opened.store(false, Ordering::Release);
                return Err(RuntimeError::PathOpenTimedOut);
            }
        };
        if queued.is_err() {
            self.opened.store(false, Ordering::Release);
            return Err(RuntimeError::ReliablePathSessionClosed);
        }
        if !self.is_current() {
            return Err(RuntimeError::ReliablePathRetired);
        }
        Ok(())
    }

    pub(in crate::runtime) fn try_send(
        &self,
        packet_id: IpPacketId,
        payload: Bytes,
    ) -> Result<(), RuntimeError> {
        self.handle
            .runtime
            .state
            .session_lifecycle()
            .ensure_active()?;
        if !self.is_current() {
            return Err(RuntimeError::ReliablePathRetired);
        }
        self.commands.try_enqueue_admitted_frame(
            Frame::IpPacket {
                tunnel_id: self.tunnel_id,
                packet_id,
                payload,
            },
            TrafficClass::RealtimeDatagram,
        )
    }

    pub(in crate::runtime) async fn wait_retired(&self) {
        let mut changes = self.handle.runtime.carrier_groups.subscribe();
        while self.is_current() && changes.changed().await.is_ok() {}
    }
}

impl Drop for ClientTcpIpTunnelAttachment {
    fn drop(&mut self) {
        if self.opened.load(Ordering::Acquire) && self.is_current() {
            let _ = self.commands.try_enqueue_admitted_frame(
                Frame::IpTunnelClose {
                    tunnel_id: self.tunnel_id,
                    reason: CloseReason::Normal,
                },
                TrafficClass::Control,
            );
        }
    }
}

pub(in crate::runtime) struct ClientTcpPathSessionHandle {
    runtime: ClientTcpPathSessionRuntime,
    ready_carrier_instance: Arc<AtomicU64>,
    ready_remote_port: Arc<AtomicU32>,
    member: Arc<Mutex<ClientTcpCarrierMember>>,
}

#[derive(Clone)]
struct ClientTcpPathSessionSlot {
    commands: ReliablePathCommandSender,
    terminal: Arc<AtomicBool>,
    path_id: PathId,
}

struct ClientTcpCarrierMember {
    current: Option<ClientTcpPathSessionSlot>,
    successor_establishing: bool,
    retiring_predecessor: Option<ClientTcpPathSessionSlot>,
}

struct ClientTcpSuccessorClaim {
    member: Arc<Mutex<ClientTcpCarrierMember>>,
    carrier_groups: Arc<super::group::ClientTcpCarrierGroups>,
    predecessor_path_id: PathId,
    committed: bool,
}

impl ClientTcpSuccessorClaim {
    fn commit(&mut self) {
        self.committed = true;
    }
}

impl Drop for ClientTcpSuccessorClaim {
    fn drop(&mut self) {
        if self.committed {
            return;
        }
        let mut member = self.member.lock().expect("TCP carrier member lock");
        if member.current.as_ref().map(|slot| slot.path_id) == Some(self.predecessor_path_id) {
            member.successor_establishing = false;
        }
        drop(member);
        if carrier_path_instance_identity_is_available() {
            self.carrier_groups.publish_change();
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(in crate::runtime) struct ClientTcpCarrierReplacement {
    pub(in crate::runtime) group_index: usize,
    pub(in crate::runtime) predecessor_path_id: PathId,
    pub(in crate::runtime) successor_path_id: PathId,
    pub(in crate::runtime) predecessor_instance_id: CarrierPathInstanceId,
    pub(in crate::runtime) successor_instance_id: CarrierPathInstanceId,
    pub(in crate::runtime) predecessor_port: u16,
    pub(in crate::runtime) successor_port: u16,
    pub(in crate::runtime) readiness_rtt: Duration,
}

impl std::fmt::Debug for ClientTcpPathSessionHandle {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ClientTcpPathSessionHandle")
            .finish_non_exhaustive()
    }
}

impl Clone for ClientTcpPathSessionHandle {
    fn clone(&self) -> Self {
        Self {
            runtime: self.runtime.clone(),
            ready_carrier_instance: self.ready_carrier_instance.clone(),
            ready_remote_port: self.ready_remote_port.clone(),
            member: self.member.clone(),
        }
    }
}

impl ClientTcpPathSessionHandle {
    pub(in crate::runtime) fn new(runtime: ClientTcpPathSessionRuntime) -> Self {
        Self {
            runtime,
            ready_carrier_instance: Arc::new(AtomicU64::new(0)),
            ready_remote_port: Arc::new(AtomicU32::new(0)),
            member: Arc::new(Mutex::new(ClientTcpCarrierMember {
                current: None,
                successor_establishing: false,
                retiring_predecessor: None,
            })),
        }
    }

    /// Exact local encoder limits for this immutable configured member. Used
    /// by bounded datagram feedback accumulation; MuxLimits alone omits the
    /// maximum encoded frame size and cannot reconstruct this ceiling.
    pub(in crate::runtime) fn datagram_codec_limits(&self) -> crate::protocol::codec::CodecLimits {
        self.runtime.codec_limits
    }

    async fn complete_session_operation<T>(
        &self,
        operation: impl std::future::Future<Output = Result<T, RuntimeError>>,
    ) -> Result<T, RuntimeError> {
        let retirement = self.runtime.state.session_retirement().wait();
        tokio::pin!(retirement);
        tokio::pin!(operation);
        tokio::select! {
            biased;
            reason = &mut retirement => Err(RuntimeError::RemoteClosed(reason)),
            result = &mut operation => match self.runtime.state.session_lifecycle().reason() {
                Some(reason) => Err(RuntimeError::RemoteClosed(reason)),
                None => result,
            },
        }
    }

    // The open boundary transfers the complete logical-stream ownership envelope.
    #[cfg(test)]
    #[allow(clippy::too_many_arguments)]
    pub(in crate::runtime) async fn open_stream_with_deadlines(
        &self,
        stream_id: StreamId,
        target: TargetAddr,
        lane: TrafficClass,
        initial_demand: StreamDemandHint,
        return_plan: crate::protocol::StreamReturnPlan,
        open_deadlines: ClientTcpOpenDeadlines,
        advertised_recv_max_offset: u64,
    ) -> Result<OpenedReliableCarrierStream, RuntimeError> {
        self.open_stream_with_deadlines_scoped(
            stream_id,
            target,
            lane,
            initial_demand,
            return_plan,
            open_deadlines,
            advertised_recv_max_offset,
            None,
            None,
        )
        .await
    }

    #[allow(clippy::too_many_arguments)]
    pub(in crate::runtime) async fn open_stream_with_deadlines_scoped(
        &self,
        stream_id: StreamId,
        target: TargetAddr,
        lane: TrafficClass,
        initial_demand: StreamDemandHint,
        return_plan: crate::protocol::StreamReturnPlan,
        open_deadlines: ClientTcpOpenDeadlines,
        advertised_recv_max_offset: u64,
        terminal: Option<crate::runtime::path::ClientStreamTerminalScope>,
        initial: Option<crate::runtime::path::InitialOpenAttempt>,
    ) -> Result<OpenedReliableCarrierStream, RuntimeError> {
        if let Some(initial) = &initial {
            initial.validate(self.runtime.session_id, stream_id)?;
        }
        let (terminal, owner) = crate::runtime::path::ClientStreamTerminalScope::for_open(
            terminal,
            self.runtime.session_id,
            stream_id,
        )?;
        let mut opened = {
            let opening = self.open_stream_with_deadlines_active(
                stream_id,
                target,
                lane,
                initial_demand,
                return_plan,
                open_deadlines,
                advertised_recv_max_offset,
                &terminal,
                initial.as_ref(),
            );
            tokio::pin!(opening);
            self.complete_session_operation(terminal.complete(opening.as_mut()))
                .await
        }?;
        opened.terminal_owner = owner;
        Ok(opened)
    }

    // This private continuation deliberately mirrors the public ownership envelope.
    #[allow(clippy::too_many_arguments)]
    async fn open_stream_with_deadlines_active(
        &self,
        stream_id: StreamId,
        target: TargetAddr,
        lane: TrafficClass,
        initial_demand: StreamDemandHint,
        return_plan: crate::protocol::StreamReturnPlan,
        open_deadlines: ClientTcpOpenDeadlines,
        advertised_recv_max_offset: u64,
        terminal: &crate::runtime::path::ClientStreamTerminalScope,
        initial: Option<&crate::runtime::path::InitialOpenAttempt>,
    ) -> Result<OpenedReliableCarrierStream, RuntimeError> {
        let mut changes = self.runtime.carrier_groups.subscribe();
        loop {
            terminal.ensure_active()?;
            let (session, observed_carrier_instance) = self
                .wait_for_ready_session_slot(&mut changes, open_deadlines.setup)
                .await?;
            let commands = session.commands.for_new_attachment(stream_id);
            let (response_tx, response_rx) = oneshot::channel();
            let attempt_id = next_client_tcp_open_attempt_id();
            let initial_backend = if let Some(initial) = initial {
                let carrier = CarrierPathInstanceId::from_raw(observed_carrier_instance);
                let clock = self.current_peer_clock(carrier);
                Some(initial.begin_tcp_backend(carrier, clock.as_deref())?)
            } else {
                None
            };
            let wait_for_deadline = || async {
                tokio::time::sleep_until(open_deadlines.live).await;
                if !self.session_slot_is_current(session.path_id) {
                    tokio::time::sleep_until(open_deadlines.setup).await;
                }
            };
            let queued = tokio::select! {
                biased;
                result = commands.send_control(ReliablePathCommand::OpenStream {
                    stream_id,
                    terminal: Some(terminal.pending_input()),
                    initial: initial_backend.clone(),
                    attempt_id,
                    observed_carrier_instance,
                    target: target.clone(),
                    lane,
                    initial_demand,
                    return_plan,
                    advertised_recv_max_offset,
                    open_deadlines,
                    session_commands: commands.clone(),
                    response: response_tx,
                }) => result,
                _ = wait_for_deadline() => return Err(RuntimeError::PathOpenTimedOut),
            };
            if queued.is_err() {
                if !self.session_slot_is_current(session.path_id) {
                    continue;
                }
                return Err(RuntimeError::ReliablePathSessionClosed);
            }

            // Tokio mpsc send is cancellation-safe. Arm cleanup only after the
            // exact actor owns the command, never for an unqueued attempt.
            let mut cancellation =
                ClientTcpOpenCancellation::new(commands.clone(), stream_id, attempt_id);
            let response = tokio::select! {
                biased;
                response = response_rx => match response {
                    Ok(response) => response,
                    Err(_) if !self.session_slot_is_current(session.path_id) => {
                        return Err(RuntimeError::ReliablePathRetired);
                    }
                    Err(_) => return Err(RuntimeError::ReliablePathSessionClosed),
                },
                error = async {
                    match &initial_backend {
                        Some(initial) => initial.expired().await,
                        None => {
                            wait_for_deadline().await;
                            RuntimeError::PathOpenTimedOut
                        }
                    }
                } => return Err(error),
            };
            match response {
                ClientTcpOpenResponse::Opened(mut opened) => {
                    // The response now leaves the cancellation guard's custody.
                    // Preserve ordered retirement if a logical terminal or an
                    // outer owner discards this accepted value before attach.
                    opened = opened.guard_retirement();
                    cancellation.disarm();
                    if self.try_commit_opened_stream(session.path_id, opened.path_instance_id) {
                        return Ok(opened);
                    }
                    // The actor accepted the stream on N, but exact native
                    // failure published N+1 before this owner received the
                    // response. Retire only N's accepted attachment and retry
                    // within the existing setup deadline.
                    let _ = opened.retire_uncommitted();
                    continue;
                }
                ClientTcpOpenResponse::RejectedWithoutOpen(_)
                    if !self.session_slot_is_current(session.path_id) =>
                {
                    cancellation.disarm();
                    continue;
                }
                ClientTcpOpenResponse::RejectedWithoutOpen(err) => {
                    cancellation.disarm();
                    return Err(err);
                }
                ClientTcpOpenResponse::FailedAfterOpen(err @ RuntimeError::RemoteReset(_)) => {
                    return Err(err);
                }
                ClientTcpOpenResponse::FailedAfterOpen(_)
                    if !self.session_slot_is_current(session.path_id) =>
                {
                    return Err(RuntimeError::ReliablePathRetired);
                }
                ClientTcpOpenResponse::FailedAfterOpen(err) => return Err(err),
            }
        }
    }

    /// Registers a product-datagram route on this path's existing TCP actor.
    pub(in crate::runtime) async fn open_datagram_attachment(
        &self,
        open_deadline: tokio::time::Instant,
        data_slots: usize,
    ) -> Result<ClientTcpDatagramAttachment, RuntimeError> {
        self.complete_session_operation(
            self.open_datagram_attachment_active(open_deadline, data_slots),
        )
        .await
    }

    async fn open_datagram_attachment_active(
        &self,
        open_deadline: tokio::time::Instant,
        data_slots: usize,
    ) -> Result<ClientTcpDatagramAttachment, RuntimeError> {
        let mut changes = self.runtime.carrier_groups.subscribe();
        loop {
            let (session, _) = self
                .wait_for_ready_session_slot(&mut changes, open_deadline)
                .await?;
            let commands = session.commands.clone();
            let channels = ClientTcpDatagramAttachment::channel(
                data_slots,
                self.runtime.mux_limits.datagram_frame_slots(),
            );
            let attachment_id = channels.attachment_id;
            let (response_tx, response_rx) = oneshot::channel();
            let queued = tokio::select! {
                biased;
                result = commands.send_control(ReliablePathCommand::OpenDatagramAttachment {
                    attachment_id,
                    data_slots: channels.data_slots,
                    frames: channels.frames_tx,
                    failure: channels.failure_tx,
                    open_deadline,
                    response: response_tx,
                }) => result,
                _ = tokio::time::sleep_until(open_deadline) => {
                    return Err(RuntimeError::PathOpenTimedOut);
                }
            };
            if queued.is_err() {
                if !self.session_slot_is_current(session.path_id) {
                    continue;
                }
                return Err(RuntimeError::ReliablePathSessionClosed);
            }

            // Cancellation owns the response receiver. It closes that receiver
            // synchronously before sending the exact attachment retirement,
            // so retirement may overtake an Open still in the bounded queue.
            let mut cancellation = ClientTcpDatagramOpenCancellation::new(
                commands.clone(),
                attachment_id,
                response_rx,
            );
            let response = tokio::select! {
                biased;
                response = cancellation.response() => response,
                _ = tokio::time::sleep_until(open_deadline) => {
                    return Err(RuntimeError::PathOpenTimedOut);
                }
            };
            let opened = match response {
                Ok(Ok(opened)) => opened,
                Ok(Err(_)) | Err(_) if !self.session_slot_is_current(session.path_id) => {
                    cancellation.disarm();
                    continue;
                }
                Ok(Err(error)) => {
                    cancellation.disarm();
                    return Err(error);
                }
                Err(_) => return Err(RuntimeError::ReliablePathSessionClosed),
            };
            let attachment = ClientTcpDatagramAttachment::new(
                attachment_id,
                opened.path_instance_id,
                opened.path_snapshot,
                commands,
                channels.frames_rx,
                channels.failure_rx,
            );
            cancellation.disarm();
            return Ok(attachment);
        }
    }

    pub(in crate::runtime) async fn prepare_ip_tunnel_attachment(
        &self,
        tunnel_id: IpTunnelId,
        open_deadline: tokio::time::Instant,
    ) -> Result<ClientTcpIpTunnelAttachment, RuntimeError> {
        self.complete_session_operation(
            self.prepare_ip_tunnel_attachment_active(tunnel_id, open_deadline),
        )
        .await
    }

    async fn prepare_ip_tunnel_attachment_active(
        &self,
        tunnel_id: IpTunnelId,
        open_deadline: tokio::time::Instant,
    ) -> Result<ClientTcpIpTunnelAttachment, RuntimeError> {
        let mut changes = self.runtime.carrier_groups.subscribe();
        loop {
            let (session, observed_instance) = self
                .wait_for_ready_session_slot(&mut changes, open_deadline)
                .await?;
            let commands = session.commands.clone();
            let path_instance_id = CarrierPathInstanceId::from_raw(observed_instance);
            if self.connection_instance_id() != Some(path_instance_id) {
                continue;
            }
            return Ok(ClientTcpIpTunnelAttachment {
                handle: self.clone(),
                commands,
                tunnel_id,
                path_instance_id,
                opened: AtomicBool::new(false),
            });
        }
    }

    /// Establishes the durable carrier without creating a product stream.
    #[cfg(test)]
    pub(in crate::runtime) async fn prepare_connection(
        &self,
        open_deadline: tokio::time::Instant,
    ) -> Result<Option<Duration>, RuntimeError> {
        let policy = self.runtime.endpoint_policy.snapshot();
        if !policy.enabled {
            return Err(RuntimeError::NoSchedulableTcpPath);
        }
        self.prepare_connection_for_endpoint_generation_on_port(
            open_deadline,
            policy.generation,
            None,
        )
        .await
    }

    #[cfg(test)]
    pub(in crate::runtime) async fn prepare_connection_for_endpoint_generation_on_port(
        &self,
        open_deadline: tokio::time::Instant,
        endpoint_generation: u64,
        remote_port: Option<u16>,
    ) -> Result<Option<Duration>, RuntimeError> {
        self.prepare_connection_for_endpoint_generation_on_port_with_probe(
            open_deadline,
            endpoint_generation,
            remote_port,
            None,
        )
        .await
    }

    pub(in crate::runtime) async fn prepare_connection_for_endpoint_generation_on_port_with_probe(
        &self,
        open_deadline: tokio::time::Instant,
        endpoint_generation: u64,
        remote_port: Option<u16>,
        probe_trigger: Option<WebhookProbeTrigger>,
    ) -> Result<Option<Duration>, RuntimeError> {
        self.complete_session_operation(
            self.prepare_connection_for_endpoint_generation_on_port_active(
                open_deadline,
                endpoint_generation,
                remote_port,
                probe_trigger,
            ),
        )
        .await
    }

    async fn prepare_connection_for_endpoint_generation_on_port_active(
        &self,
        open_deadline: tokio::time::Instant,
        endpoint_generation: u64,
        remote_port: Option<u16>,
        probe_trigger: Option<WebhookProbeTrigger>,
    ) -> Result<Option<Duration>, RuntimeError> {
        self.runtime.state.session_lifecycle().ensure_active()?;
        if !self.runtime.endpoint_policy.allows(endpoint_generation) {
            return Err(RuntimeError::NoSchedulableTcpPath);
        }
        let session =
            self.ensure_session_slot_for_endpoint_generation(endpoint_generation, remote_port)?;
        let commands = session.commands.clone();
        let (response_tx, response_rx) = oneshot::channel();
        tokio::select! {
            biased;
            result = commands.send_control(ReliablePathCommand::PrepareConnection {
                open_deadline,
                endpoint_generation,
                probe_trigger,
                response: response_tx,
            }) => result.map_err(|_| RuntimeError::ReliablePathSessionClosed)?,
            _ = tokio::time::sleep_until(open_deadline) => {
                return Err(RuntimeError::PathOpenTimedOut);
            }
        }
        tokio::select! {
            biased;
            response = response_rx => {
                response.map_err(|_| RuntimeError::ReliablePathSessionClosed)?
            }
            _ = tokio::time::sleep_until(open_deadline) => {
                Err(RuntimeError::PathOpenTimedOut)
            }
        }
    }

    /// Establishes and atomically publishes one planned carrier-member
    /// successor before ordering retirement of its predecessor.
    #[cfg(test)]
    pub(in crate::runtime) async fn replace_connection_for_endpoint_generation(
        &self,
        open_deadline: tokio::time::Instant,
        endpoint_generation: u64,
        remote_port: u16,
    ) -> Result<ClientTcpCarrierReplacement, RuntimeError> {
        self.replace_connection_for_endpoint_generation_inner(
            open_deadline,
            endpoint_generation,
            remote_port,
            None,
        )
        .await
    }

    pub(in crate::runtime) async fn replace_connection_for_endpoint_generation_with_probe(
        &self,
        open_deadline: tokio::time::Instant,
        endpoint_generation: u64,
        remote_port: u16,
        probe_trigger: WebhookProbeTrigger,
    ) -> Result<ClientTcpCarrierReplacement, RuntimeError> {
        self.replace_connection_for_endpoint_generation_inner(
            open_deadline,
            endpoint_generation,
            remote_port,
            Some(probe_trigger),
        )
        .await
    }

    async fn replace_connection_for_endpoint_generation_inner(
        &self,
        open_deadline: tokio::time::Instant,
        endpoint_generation: u64,
        remote_port: u16,
        probe_trigger: Option<WebhookProbeTrigger>,
    ) -> Result<ClientTcpCarrierReplacement, RuntimeError> {
        self.complete_session_operation(self.replace_connection_for_endpoint_generation_active(
            open_deadline,
            endpoint_generation,
            remote_port,
            probe_trigger,
        ))
        .await
    }

    async fn replace_connection_for_endpoint_generation_active(
        &self,
        open_deadline: tokio::time::Instant,
        endpoint_generation: u64,
        remote_port: u16,
        probe_trigger: Option<WebhookProbeTrigger>,
    ) -> Result<ClientTcpCarrierReplacement, RuntimeError> {
        self.runtime.state.session_lifecycle().ensure_active()?;
        if !self.runtime.endpoint_policy.allows(endpoint_generation) {
            return Err(RuntimeError::NoSchedulableTcpPath);
        }
        let expected_instance = self
            .connection_instance_id()
            .ok_or(RuntimeError::NoSchedulableTcpPath)?;
        let predecessor_port = self
            .connection_remote_port()
            .ok_or(RuntimeError::NoSchedulableTcpPath)?;
        let (predecessor, mut successor_claim) = {
            let mut member = self.member.lock().expect("TCP carrier member lock");
            clear_terminal_tcp_predecessor(&mut member);
            let current = member
                .current
                .as_ref()
                .filter(|slot| !slot.terminal.load(Ordering::Acquire))
                .cloned()
                .ok_or(RuntimeError::NoSchedulableTcpPath)?;
            if member.successor_establishing || member.retiring_predecessor.is_some() {
                return Err(RuntimeError::NoSchedulableTcpPath);
            }
            member.successor_establishing = true;
            let claim = ClientTcpSuccessorClaim {
                member: self.member.clone(),
                carrier_groups: self.runtime.carrier_groups.clone(),
                predecessor_path_id: current.path_id,
                committed: false,
            };
            (current, claim)
        };

        let Some(reservation) = self
            .runtime
            .carrier_groups
            .reserve_planned_replacement(self.runtime.config_index, predecessor.path_id)
        else {
            return Err(RuntimeError::NoSchedulableTcpPath);
        };
        let runtime = self
            .runtime
            .for_carrier(reservation.path_id(), Some(remote_port));
        let mut probe_attempt = probe_trigger.and_then(|trigger| {
            runtime
                .state
                .begin_background_probe(UnderlayProtocol::Tcp, runtime.path_index, trigger)
        });
        let mut connection =
            match connect_client_tcp_path(&runtime, open_deadline, endpoint_generation).await {
                Ok(connection) => connection,
                Err(error) => {
                    if let Some(probe_attempt) = probe_attempt.take() {
                        probe_attempt.finish("failure", false);
                    }
                    return Err(error);
                }
            };
        let readiness_rtt = connection.carrier.readiness_rtt;
        apply_authenticated_readiness_to_startup_evidence(
            &mut connection.startup_snapshot,
            &connection.carrier.peer_timing.reader(),
        );
        let successor_instance_id = connection.path_instance_id;
        let successor_port = connection.carrier.remote_port;
        let (commands, receivers) = reliable_path_command_channels(runtime.command_queue);
        let terminal = Arc::new(AtomicBool::new(false));
        let successor = ClientTcpPathSessionSlot {
            commands,
            terminal: terminal.clone(),
            path_id: reservation.path_id(),
        };

        let promoted = self
            .runtime
            .state
            .session_lifecycle()
            .commit_if_active(|| {
                self.runtime
                    .endpoint_policy
                    .with_current(endpoint_generation, || {
                        let mut member = self.member.lock().expect("TCP carrier member lock");
                        if !member.successor_establishing
                            || member.current.as_ref().map(|slot| slot.path_id)
                                != Some(predecessor.path_id)
                        {
                            return false;
                        }
                        if !publish_client_tcp_replacement_connection_committed(
                            &runtime,
                            &mut connection,
                            expected_instance,
                            Some(readiness_rtt),
                            |path_instance_id, selected_port| {
                                let current = self.ready_carrier_instance.load(Ordering::Acquire);
                                assert!(
                                    current == 0 || current == expected_instance.as_u64(),
                                    "carrier member cannot publish two concurrent successors"
                                );
                                self.ready_carrier_instance
                                    .store(path_instance_id.as_u64(), Ordering::Release);
                                self.ready_remote_port
                                    .store(u32::from(selected_port), Ordering::Release);
                                member.retiring_predecessor = Some(predecessor.clone());
                                member.current = Some(successor.clone());
                                member.successor_establishing = false;
                                self.runtime.carrier_groups.publish_change();
                            },
                        ) {
                            return false;
                        }
                        true
                    })
            })
            .map_err(RuntimeError::RemoteClosed)?
            .unwrap_or(false);
        if !promoted {
            if let Some(probe_attempt) = probe_attempt.take() {
                probe_attempt.finish("success", false);
            }
            return Err(RuntimeError::NoSchedulableTcpPath);
        }
        if let Some(probe_attempt) = probe_attempt.take() {
            probe_attempt.finish("success", true);
        }
        successor_claim.commit();

        let execution_domain = runtime.state.execution_domain();
        let actor = run_client_tcp_path_session_with_connection(
            runtime,
            receivers,
            self.ready_carrier_instance.clone(),
            self.ready_remote_port.clone(),
            terminal,
            reservation,
            connection,
        );
        tokio::spawn(execution_domain.wrap(actor));
        predecessor.commands.begin_path_drain();
        Ok(ClientTcpCarrierReplacement {
            group_index: self.runtime.config_index,
            predecessor_path_id: predecessor.path_id,
            successor_path_id: successor.path_id,
            predecessor_instance_id: expected_instance,
            successor_instance_id,
            predecessor_port,
            successor_port,
            readiness_rtt,
        })
    }

    pub(in crate::runtime) fn connection_instance_id(&self) -> Option<CarrierPathInstanceId> {
        match self.ready_carrier_instance.load(Ordering::Acquire) {
            0 => None,
            instance_id => Some(CarrierPathInstanceId::from_raw(instance_id)),
        }
    }

    pub(in crate::runtime) async fn wait_for_connection_instance_change(
        &self,
        previous: CarrierPathInstanceId,
    ) {
        let mut changes = self.runtime.carrier_groups.subscribe();
        while self.connection_instance_id() == Some(previous) && changes.changed().await.is_ok() {}
    }

    #[cfg(test)]
    pub(in crate::runtime) fn is_connection_ready(&self) -> bool {
        self.connection_instance_id().is_some()
    }

    /// Holds one actual native-loss cleanup after readiness withdrawal. The
    /// fixture owns `release`; dropping it also releases the actor's wait.
    #[cfg(test)]
    pub(in crate::runtime) fn pause_native_retirement_for_test(
        &self,
        expected_instance: CarrierPathInstanceId,
    ) -> (
        oneshot::Receiver<CarrierPathInstanceId>,
        oneshot::Sender<()>,
        ReliablePathCommandSender,
    ) {
        let commands = {
            let member = self.member.lock().expect("TCP carrier member lock");
            assert_eq!(self.connection_instance_id(), Some(expected_instance));
            let current = member.current.as_ref().expect("ready TCP actor slot");
            assert!(!current.terminal.load(Ordering::Acquire));
            current.commands.clone()
        };
        let (reached, observed) = oneshot::channel();
        let (release, released) = oneshot::channel();
        let mut pause = self
            .runtime
            .native_retirement_pause
            .lock()
            .expect("test native retirement pause lock");
        assert!(
            pause.is_none(),
            "one exact native retirement pause per fixture"
        );
        *pause = Some(state::ClientTcpNativeRetirementPause {
            path_instance_id: expected_instance,
            reached,
            release: released,
        });
        (observed, release, commands)
    }

    pub(in crate::runtime) fn connection_remote_port(&self) -> Option<u16> {
        u16::try_from(self.ready_remote_port.load(Ordering::Acquire))
            .ok()
            .filter(|port| *port != 0)
    }

    pub(in crate::runtime) fn begin_path_drain(&self) {
        let mut member = self.member.lock().expect("TCP carrier member lock");
        self.ready_carrier_instance.store(0, Ordering::Release);
        self.ready_remote_port.store(0, Ordering::Release);
        clear_terminal_tcp_predecessor(&mut member);
        if let Some(session) = member.current.as_ref()
            && !session.terminal.load(Ordering::Acquire)
        {
            session.commands.begin_path_drain();
        }
        if let Some(session) = member.retiring_predecessor.as_ref()
            && !session.terminal.load(Ordering::Acquire)
        {
            session.commands.begin_path_drain();
        }
    }

    /// Terminates only the currently published failed physical instance.
    /// Stale failure reports cannot affect a replacement occupying this
    /// durable carrier member later.
    pub(in crate::runtime) fn terminate_failed_instance(
        &self,
        path_instance_id: CarrierPathInstanceId,
    ) -> bool {
        let mut member = self.member.lock().expect("TCP carrier member lock");
        if self
            .ready_carrier_instance
            .compare_exchange(
                path_instance_id.as_u64(),
                0,
                Ordering::AcqRel,
                Ordering::Acquire,
            )
            .is_err()
        {
            return false;
        }
        self.ready_remote_port.store(0, Ordering::Release);
        clear_terminal_tcp_predecessor(&mut member);
        let Some(current) = member
            .current
            .as_ref()
            .filter(|session| !session.terminal.load(Ordering::Acquire))
        else {
            return false;
        };
        current.commands.terminate_failed_path();
        drop(member);
        self.runtime.carrier_groups.publish_change();
        true
    }

    pub(in crate::runtime) fn can_plan_replacement(&self) -> bool {
        if self.runtime.state.session_lifecycle().reason().is_some()
            || !carrier_path_instance_identity_is_available()
        {
            return false;
        }
        let mut member = self.member.lock().expect("TCP carrier member lock");
        clear_terminal_tcp_predecessor(&mut member);
        !member.successor_establishing
            && member.retiring_predecessor.is_none()
            && member
                .current
                .as_ref()
                .is_some_and(|slot| !slot.terminal.load(Ordering::Acquire))
    }

    pub(in crate::runtime) fn can_establish(&self) -> bool {
        if self.runtime.state.session_lifecycle().reason().is_some()
            || !carrier_path_instance_identity_is_available()
        {
            return false;
        }
        let member = self.member.lock().expect("TCP carrier member lock");
        member
            .current
            .as_ref()
            .is_none_or(|slot| slot.terminal.load(Ordering::Acquire))
            && !member.successor_establishing
    }

    async fn wait_for_ready_session_slot(
        &self,
        changes: &mut tokio::sync::watch::Receiver<()>,
        deadline: tokio::time::Instant,
    ) -> Result<(ClientTcpPathSessionSlot, u64), RuntimeError> {
        loop {
            self.runtime.state.session_lifecycle().ensure_active()?;
            if !self.runtime.endpoint_policy.snapshot().enabled {
                return Err(RuntimeError::NoSchedulableTcpPath);
            }
            if let Some(slot) = self.current_ready_session_slot() {
                return Ok(slot);
            }
            tokio::select! {
                biased;
                changed = changes.changed() => {
                    changed.map_err(|_| RuntimeError::ReliablePathSessionClosed)?;
                }
                _ = tokio::time::sleep_until(deadline) => {
                    return Err(RuntimeError::PathOpenTimedOut);
                }
            }
        }
    }

    /// Caller holds no health lock. Neither a replacement session nor a
    /// stale publication on the same command queue can supply this quote.
    pub(in crate::runtime::path) fn busy_exchange_ms(
        &self,
        id: CarrierPathInstanceId,
        since: std::time::Instant,
        now: std::time::Instant,
    ) -> Option<f64> {
        let (slot, instance) = self.current_ready_session_slot()?;
        if instance != id.as_u64() {
            return None;
        }
        let (_, fifo) = slot.commands.tcp_service_and_custody(id)?;
        fifo.busy_exchange_ms(since, now)
    }

    pub(in crate::runtime) fn service_confirmation(
        &self,
        probe: crate::runtime::path::proof::PeerProbeWindow,
    ) -> Option<crate::runtime::path::proof::PeerConfirmation> {
        Some(
            self.current_peer_clock(probe.instance)?
                .reader()
                .confirmation(probe),
        )
    }

    /// The client slot's channels predate authentication. The ready
    /// carrier publishes the clock in path state, independently of any
    /// stream attachment that later receives its own reader capability.
    fn current_peer_clock(
        &self,
        carrier: CarrierPathInstanceId,
    ) -> Option<Arc<crate::runtime::path::peer_round_trip::PeerRoundTrip>> {
        self.runtime
            .state
            .health()
            .lock()
            .expect("client path health lock")
            .path_record(RelayPathKey {
                underlay: crate::protocol::UnderlayProtocol::Tcp,
                index: self.runtime.path_index,
            })
            .filter(|record| record.path_instance_id() == Some(carrier))
            .and_then(|record| record.peer_timing.clone())
    }

    pub(in crate::runtime) fn check_peer_service(
        &self,
        id: CarrierPathInstanceId,
        budget: Duration,
    ) -> Option<crate::runtime::path::proof::PeerProbeWindow> {
        let (slot, active) = self.current_ready_session_slot()?;
        if active != id.as_u64() {
            return None;
        }
        slot.commands.check_tcp_service(
            id,
            slot.path_id,
            self.runtime.mux_limits.max_payload_bytes,
            budget,
        )
    }

    fn current_ready_session_slot(&self) -> Option<(ClientTcpPathSessionSlot, u64)> {
        let member = self.member.lock().expect("TCP carrier member lock");
        let current = member
            .current
            .as_ref()
            .filter(|slot| !slot.terminal.load(Ordering::Acquire))?
            .clone();
        let instance = self.ready_carrier_instance.load(Ordering::Acquire);
        (instance != 0).then_some((current, instance))
    }

    fn session_slot_is_current(&self, path_id: PathId) -> bool {
        self.member
            .lock()
            .expect("TCP carrier member lock")
            .current
            .as_ref()
            .is_some_and(|slot| slot.path_id == path_id && !slot.terminal.load(Ordering::Acquire))
    }

    /// Commits an accepted value while holding the same member lock used by
    /// TCP replacement publication. The state-level lifecycle transaction
    /// then orders this commit against exact failure/publication.
    fn try_commit_opened_stream(
        &self,
        path_id: PathId,
        path_instance_id: CarrierPathInstanceId,
    ) -> bool {
        let member = self.member.lock().expect("TCP carrier member lock");
        if !member
            .current
            .as_ref()
            .is_some_and(|slot| slot.path_id == path_id && !slot.terminal.load(Ordering::Acquire))
            || self.connection_instance_id() != Some(path_instance_id)
        {
            return false;
        }
        self.runtime.state.try_commit_path_instance(
            RelayPathKey {
                underlay: UnderlayProtocol::Tcp,
                index: self.runtime.path_index,
            },
            path_instance_id,
        )
    }

    fn ensure_session_slot_for_endpoint_generation(
        &self,
        endpoint_generation: u64,
        remote_port: Option<u16>,
    ) -> Result<ClientTcpPathSessionSlot, RuntimeError> {
        let (session, pending_actor) = self
            .runtime
            .state
            .session_lifecycle()
            .commit_if_active(|| {
                self.runtime
                    .endpoint_policy
                    .with_current(endpoint_generation, || {
                        let mut member = self.member.lock().expect("TCP carrier member lock");
                        if let Some(session) = member.current.as_ref()
                            && !session.terminal.load(Ordering::Acquire)
                        {
                            return Ok((session.clone(), None));
                        }
                        if member.successor_establishing {
                            return Err(RuntimeError::NoSchedulableTcpPath);
                        }

                        let (commands, receivers) =
                            reliable_path_command_channels(self.runtime.command_queue);
                        let terminal = Arc::new(AtomicBool::new(false));
                        let reservation = self
                            .runtime
                            .carrier_groups
                            .reserve(self.runtime.config_index)
                            .ok_or(RuntimeError::NoSchedulableTcpPath)?;
                        let path_id = reservation.path_id();
                        let runtime = self.runtime.for_carrier(path_id, remote_port);
                        let execution_domain = runtime.state.execution_domain();
                        let actor = run_client_tcp_path_session(
                            runtime,
                            receivers,
                            self.ready_carrier_instance.clone(),
                            self.ready_remote_port.clone(),
                            terminal.clone(),
                            reservation,
                        );
                        let session = ClientTcpPathSessionSlot {
                            commands,
                            terminal,
                            path_id,
                        };
                        member.current = Some(session.clone());
                        Ok((session, Some((execution_domain, actor))))
                    })
            })
            .map_err(RuntimeError::RemoteClosed)?
            .ok_or(RuntimeError::NoSchedulableTcpPath)??;
        if let Some((execution_domain, actor)) = pending_actor {
            // Tokio can synchronously destroy a new task during shutdown.
            // Entering its destruction domain must happen after releasing the
            // lifecycle, endpoint-generation, and member commitment locks.
            // Publication still commits exactly once above; as with a queued
            // task, commands may arrive before its first poll. No await splits
            // that publication from this spawn.
            tokio::spawn(execution_domain.wrap(actor));
        }
        Ok(session)
    }
}

fn clear_terminal_tcp_predecessor(member: &mut ClientTcpCarrierMember) {
    if member
        .retiring_predecessor
        .as_ref()
        .is_some_and(|slot| slot.terminal.load(Ordering::Acquire))
    {
        member.retiring_predecessor = None;
    }
}

pub(in crate::runtime) fn tcp_session_command_queue(resources: ResourceLimits) -> usize {
    reliable_path_command_queue(resources.into())
}
