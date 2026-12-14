//! Server application-datagram stream lifecycle over QUIC.

use super::io::{
    UdpPathRecvStream, UdpPathSendStream, flush_udp_frame_batch,
    spawn_quic_path_reader_with_received, udp_path_command_queue, udp_path_finish_stream,
    udp_path_prepare_datagram_refusal, udp_path_try_write_datagram_frame_observed,
    udp_path_try_write_datagram_frame_observed_if_ready, udp_path_write_frame,
    udp_path_write_prepared_datagram_refusal,
};
#[cfg(feature = "lab-diagnostics")]
use crate::lab_diagnostics::lab_diagnostic;
use crate::protocol::{DatagramFlowId, Frame, SessionId, TargetAddr};
use crate::runtime::error::RuntimeError;
use crate::runtime::path::commands::{
    ReliablePathCommand, ReliablePathCommandReceivers, recv_reliable_path_command,
    reliable_path_command_channels, reliable_path_command_pending_bytes,
    reliable_path_command_writer_run_budget_bytes, reliable_path_command_writer_run_budget_items,
    reliable_path_command_writer_run_bytes, reliable_path_frame_requires_capacity_command,
    reliable_path_receivers_closed, try_coalesce_reliable_path_writer_run,
    try_recv_reliable_path_command,
};
use crate::runtime::path::datagram_admission::{
    ServerDatagramAdmissionCompletion, ServerDatagramAdmissions,
};
use crate::runtime::path::datagram_open::{
    PendingServerDatagramOpenCompletion, PendingServerDatagramOpens,
};
use crate::runtime::path::received::{PathFrameReceiver, ReceivedDatagram, ReceivedPathFrame};
use crate::runtime::path::server_context::ServerPathContext;
use crate::runtime::path::{
    AcceptedServerDatagramFlow, ServerDatagramCarrierAuthority, ServerDatagramCarrierContext,
    ServerDatagramOpenFailure, ServerDatagramRequest, ServerDatagramSendOutcome,
    ServerDatagramTombstone, ServerDatagramTombstoneCache,
};
use crate::transport::quic::DatagramFlowView;
#[cfg(feature = "lab-diagnostics")]
use std::time::Instant;
use std::{
    collections::HashMap,
    future::Future,
    pin::Pin,
    sync::{
        Mutex,
        atomic::{AtomicBool, Ordering},
    },
};

pub(super) struct ServerUdpDatagramStreamContext {
    pub(super) session_id: SessionId,
    pub(super) carrier_authority: ServerDatagramCarrierAuthority,
    pub(super) flow_id: DatagramFlowId,
    pub(super) target: TargetAddr,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum ServerUdpDatagramOpenOutcome {
    Opening,
    Opened,
    Rejected,
    Dropped,
    Retired,
}

/// The only sharing added between actor input and its retained exclusive write.
/// Locks cover synchronous lookup/publication only; attachment destructors are
/// deliberately invoked after the lock has been released.
#[derive(Default)]
struct ServerUdpDatagramFlows(Mutex<HashMap<DatagramFlowId, AcceptedServerDatagramFlow>>);
impl ServerUdpDatagramFlows {
    fn len(&self) -> usize {
        self.0.lock().expect("datagram membership").len()
    }
    fn contains(&self, id: DatagramFlowId) -> bool {
        self.0
            .lock()
            .expect("datagram membership")
            .contains_key(&id)
    }
    fn with_flow<T>(
        &self,
        id: DatagramFlowId,
        f: impl FnOnce(&AcceptedServerDatagramFlow) -> T,
    ) -> Option<T> {
        let flows = self.0.lock().expect("datagram membership");
        flows.get(&id).map(f)
    }
    fn insert(&self, flow: AcceptedServerDatagramFlow) {
        self.0
            .lock()
            .expect("datagram membership")
            .insert(flow.flow_id(), flow);
    }
    fn remove(&self, id: DatagramFlowId) {
        let retired = self.0.lock().expect("datagram membership").remove(&id);
        drop(retired);
    }
    fn take_terminal(&self, view: &DatagramFlowView) -> Vec<AcceptedServerDatagramFlow> {
        let mut retired = Vec::new();
        let mut flows = self.0.lock().expect("datagram membership");
        let terminal_ids = flows
            .keys()
            .copied()
            .filter(|id| view.is_terminal(*id))
            .collect::<smallvec::SmallVec<[DatagramFlowId; 8]>>();
        for id in terminal_ids {
            if let Some(flow) = flows.remove(&id) {
                retired.push(flow);
            }
        }
        retired
    }
}

/// At most one required effect may wait behind an already-owned write. The
/// input lane stops selecting at this point, using its original bounded inbox.
enum ServerUdpDatagramControl {
    Frame(Frame),
    Refusal {
        flow_id: DatagramFlowId,
        evicted: Option<DatagramFlowId>,
        silent: bool,
    },
    Finish {
        cancel_unanswered: bool,
    },
}
struct ServerUdpDatagramOpenDecision {
    outcome: ServerUdpDatagramOpenOutcome,
    control: Option<ServerUdpDatagramControl>,
}
impl ServerUdpDatagramOpenDecision {
    fn plain(outcome: ServerUdpDatagramOpenOutcome) -> Self {
        Self {
            outcome,
            control: None,
        }
    }
}

struct ServerUdpDatagramWriterResources {
    send: UdpPathSendStream,
    commands: ReliablePathCommandReceivers,
    pending_frames: Vec<Frame>,
}
impl Drop for ServerUdpDatagramWriterResources {
    fn drop(&mut self) {
        // Covers cancellation before the owned async operation is first polled.
        // A partial write's existing H3SendOperation has its own reset guard.
        let _ = self.send.cancel_pending_response();
    }
}
type ServerUdpDatagramWriteFuture<'a> = Pin<
    Box<
        dyn Future<Output = (ServerUdpDatagramWriterResources, Result<bool, RuntimeError>)>
            + Send
            + 'a,
    >,
>;
enum ServerUdpDatagramWriterEvent {
    Command(Option<ReliablePathCommand>),
    Completed(Result<bool, RuntimeError>),
}
struct ServerUdpDatagramWriter<'a> {
    idle: Option<ServerUdpDatagramWriterResources>,
    operation: Option<ServerUdpDatagramWriteFuture<'a>>,
    closing: bool,
    needs_initial_poll: bool,
    context: &'a ServerPathContext,
    flows: &'a ServerUdpDatagramFlows,
    admissions: &'a ServerDatagramAdmissions,
    session_id: SessionId,
    input_ended: &'a AtomicBool,
}
impl<'a> ServerUdpDatagramWriter<'a> {
    fn new(
        send: UdpPathSendStream,
        commands: ReliablePathCommandReceivers,
        context: &'a ServerPathContext,
        flows: &'a ServerUdpDatagramFlows,
        admissions: &'a ServerDatagramAdmissions,
        session_id: SessionId,
        input_ended: &'a AtomicBool,
    ) -> Self {
        Self {
            idle: Some(ServerUdpDatagramWriterResources {
                send,
                commands,
                pending_frames: Vec::new(),
            }),
            operation: None,
            closing: false,
            needs_initial_poll: false,
            context,
            flows,
            admissions,
            session_id,
            input_ended,
        }
    }
    fn is_idle(&self) -> bool {
        self.idle.is_some()
    }
    fn may_poll(&self) -> bool {
        self.operation.is_some()
            || self
                .idle
                .as_ref()
                .is_some_and(|idle| !reliable_path_receivers_closed(&idle.commands))
    }
    async fn next(&mut self) -> ServerUdpDatagramWriterEvent {
        if let Some(operation) = &mut self.operation {
            let (resources, result) = operation.await;
            self.operation = None;
            self.idle = Some(resources);
            return ServerUdpDatagramWriterEvent::Completed(result);
        }
        let idle = self.idle.as_mut().expect("exclusive writer has one owner");
        ServerUdpDatagramWriterEvent::Command(recv_reliable_path_command(&mut idle.commands).await)
    }
    /// Give newly selected output one real-waker opportunity before choosing
    /// buffered EOF/input. Never await a blocked protected operation here.
    async fn take_initial_ready(&mut self) -> Option<Result<bool, RuntimeError>> {
        if !std::mem::take(&mut self.needs_initial_poll) {
            return None;
        }
        std::future::poll_fn(|cx| {
            let operation = self.operation.as_mut().expect("new writer operation");
            match operation.as_mut().poll(cx) {
                std::task::Poll::Pending => std::task::Poll::Ready(None),
                std::task::Poll::Ready((resources, result)) => {
                    self.operation = None;
                    self.idle = Some(resources);
                    std::task::Poll::Ready(Some(result))
                }
            }
        })
        .await
    }

    fn start_command(&mut self, command: ReliablePathCommand) {
        let mut resources = self
            .idle
            .take()
            .expect("writer command starts only while idle");
        self.needs_initial_poll = true;
        let (context, flows, admissions, input_ended) =
            (self.context, self.flows, self.admissions, self.input_ended);
        self.operation = Some(Box::pin(async move {
            let result = drain_server_udp_datagram_commands(
                command,
                &mut resources.commands,
                &mut resources.send,
                context,
                flows,
                admissions,
                &mut resources.pending_frames,
                input_ended,
            )
            .await;
            (resources, result)
        }));
    }
    /// Publish native lifecycle synchronously before input becomes eligible.
    /// No protected write is polled/restarted just to make this transition.
    fn start_control(&mut self, control: ServerUdpDatagramControl) -> Result<(), RuntimeError> {
        let mut resources = self
            .idle
            .take()
            .expect("selected control starts only while idle");
        let prepared = match &control {
            ServerUdpDatagramControl::Refusal {
                flow_id, evicted, ..
            } => Some(udp_path_prepare_datagram_refusal(
                &mut resources.send,
                *flow_id,
                *evicted,
                self.context.max_udp_flows_per_session,
            )?),
            ServerUdpDatagramControl::Frame(Frame::DatagramClose { flow_id }) => {
                resources.send.retire_datagram_flow(*flow_id)?;
                self.admissions.remove(*flow_id);
                self.flows.remove(*flow_id);
                None
            }
            _ => None,
        };
        if matches!(
            control,
            ServerUdpDatagramControl::Refusal { silent: true, .. }
        ) {
            self.idle = Some(resources);
            return Ok(());
        }
        self.closing = matches!(control, ServerUdpDatagramControl::Finish { .. });
        self.needs_initial_poll = true;
        let limits = self.context.codec_limits;
        let session_id = self.session_id;
        self.operation = Some(Box::pin(async move {
            let result = match control {
                ServerUdpDatagramControl::Frame(frame) => {
                    let result = udp_path_write_frame(&mut resources.send, &frame, limits).await;
                    #[cfg(feature = "lab-diagnostics")]
                    if result.is_ok()
                        && let Frame::DatagramFeedback { flow_id, .. } = &frame
                    {
                        lab_diagnostic(
                            "server_udp_datagram_feedback_written",
                            format_args!(
                                "session_id={} flow_id={} feedback={:?}",
                                session_id.0, flow_id.0, frame
                            ),
                        );
                    }
                    #[cfg(not(feature = "lab-diagnostics"))]
                    let _ = session_id;
                    result.map(|()| false)
                }
                ServerUdpDatagramControl::Refusal { silent: false, .. } => {
                    udp_path_write_prepared_datagram_refusal(
                        &mut resources.send,
                        prepared.expect("native refusal prepared by this writer"),
                        limits,
                    )
                    .await
                    .map(|()| false)
                }
                ServerUdpDatagramControl::Refusal { silent: true, .. } => {
                    unreachable!("silent decision completed synchronously")
                }
                ServerUdpDatagramControl::Finish { cancel_unanswered } => {
                    if !cancel_unanswered || !resources.send.cancel_pending_response() {
                        let _ = udp_path_finish_stream(&mut resources.send).await;
                    }
                    Ok(true)
                }
            };
            (resources, result)
        }));
        Ok(())
    }
}

pub(super) async fn handle_server_udp_datagram_stream(
    send: UdpPathSendStream,
    recv: UdpPathRecvStream,
    context: ServerPathContext,
    stream_context: ServerUdpDatagramStreamContext,
) -> Result<(), RuntimeError> {
    let carrier_frames = spawn_quic_path_reader_with_received(
        recv,
        context.codec_limits,
        udp_path_command_queue(context.mux_limits, context.codec_limits),
    );
    run_server_udp_datagram_actor(send, carrier_frames, context, stream_context).await
}

/// Original decoder custody enters here; the native entry point owns its reader.
pub(super) async fn run_server_udp_datagram_actor(
    send: UdpPathSendStream,
    carrier_frames: PathFrameReceiver<RuntimeError>,
    context: ServerPathContext,
    stream_context: ServerUdpDatagramStreamContext,
) -> Result<(), RuntimeError> {
    let (commands_tx, commands_rx) = reliable_path_command_channels(udp_path_command_queue(
        context.mux_limits,
        context.codec_limits,
    ));
    let carrier = stream_context
        .carrier_authority
        .clone()
        .bind_quic_commands(
            commands_tx,
            send.datagram_response_source(context.codec_limits)?,
        )?;
    // Reverse local-drop order is intentional: writer, input/open custody,
    // receipt driver, then accepted target attachments.
    let flows = ServerUdpDatagramFlows::default();
    let mut admissions = ServerDatagramAdmissions::default();
    admissions.start(
        context
            .reliable_streams
            .session_execution_domain(stream_context.session_id)?,
        context.codec_limits,
    )?;
    let mut openings = PendingServerDatagramOpens::default();
    let mut carrier_frames = carrier_frames;
    let mut tombstones = ServerDatagramTombstoneCache::new(context.max_udp_flows_per_session);
    let view = send.datagram_flow_view();
    let input_ended = AtomicBool::new(false);
    let mut writer = ServerUdpDatagramWriter::new(
        send,
        commands_rx,
        &context,
        &flows,
        &admissions,
        stream_context.session_id,
        &input_ended,
    );
    let initial = open_server_udp_datagram_flow(
        &context,
        &view,
        &flows,
        &admissions,
        &mut openings,
        &mut tombstones,
        &carrier,
        stream_context.flow_id,
        stream_context.target,
    )
    .await?;
    let mut saw_silent_drop = initial.outcome == ServerUdpDatagramOpenOutcome::Dropped;
    let mut saw_retired_open = initial.outcome == ServerUdpDatagramOpenOutcome::Retired;
    let mut selected = initial.control;
    loop {
        tokio::task::coop::consume_budget().await;
        if writer.is_idle()
            && let Some(control) = selected.take()
        {
            writer.start_control(control)?;
        }
        if let Some(result) = writer.take_initial_ready().await
            && (result? || input_ended.load(Ordering::Acquire))
        {
            return Ok(());
        }
        openings.expire(tokio::time::Instant::now());
        let input_deadline = openings.next_deadline();
        let may_input =
            !input_ended.load(Ordering::Acquire) && selected.is_none() && !writer.closing;
        let may_admission = may_input && writer.is_idle();
        let may_writer = writer.may_poll();
        tokio::select! {
            frame = carrier_frames.recv_received(), if may_input => {
                match frame {
                    Some(Ok(ReceivedPathFrame::Frame(Frame::OpenDatagramFlow { flow_id, target, .. }))) => {
                        let decision = open_server_udp_datagram_flow(&context, &view, &flows, &admissions,
                            &mut openings, &mut tombstones, &carrier, flow_id, target).await?;
                        saw_silent_drop |= decision.outcome == ServerUdpDatagramOpenOutcome::Dropped;
                        saw_retired_open |= decision.outcome == ServerUdpDatagramOpenOutcome::Retired;
                        selected = decision.control;
                    }
                    Some(Ok(ReceivedPathFrame::Datagram(data))) => {
                        #[cfg(feature = "lab-diagnostics")]
                        lab_diagnostic("server_udp_datagram_request_received", format_args!(
                            "session_id={} flow_id={} datagram_id={} payload_bytes={} remaining_ttl_ms={}",
                            stream_context.session_id.0, data.flow_id.0, data.datagram_id.0, data.payload.len(),
                            data.expires_at.saturating_duration_since(tokio::time::Instant::now()).as_millis(),
                        ));
                        if !view.is_terminal(data.flow_id) && let Err(data) = openings.retain_data(data) {
                            selected = submit_decoded_server_udp_datagram(data, &flows, &admissions, &view)?;
                        }
                    }
                    Some(Ok(ReceivedPathFrame::Frame(Frame::DatagramFeedback { flow_id, received }))) => {
                        if !openings.retain_feedback(flow_id, &received, context.codec_limits.max_ack_ranges) {
                            flows.with_flow(flow_id, |flow| flow.acknowledge_response(received));
                        }
                    }
                    Some(Ok(ReceivedPathFrame::Frame(Frame::DatagramClose { flow_id }))) => {
                        let cancelled_open = openings.contains(flow_id);
                        openings.remove(flow_id);
                        admissions.remove(flow_id);
                        flows.remove(flow_id);
                        tombstones.remove(flow_id);
                        if flows.len() == 0 && openings.len() == 0 && tombstones.is_empty() {
                            selected = Some(ServerUdpDatagramControl::Finish {
                                cancel_unanswered: saw_silent_drop || saw_retired_open || cancelled_open,
                            });
                        }
                    }
                    Some(Ok(ReceivedPathFrame::Frame(Frame::Ping { nonce }))) => {
                        selected = Some(ServerUdpDatagramControl::Frame(Frame::Pong { nonce }));
                    }
                    Some(Ok(ReceivedPathFrame::Frame(Frame::SessionClose { reason }))) => {
                        context.retire_session(stream_context.session_id, reason);
                        return Err(RuntimeError::RemoteClosed(reason));
                    }
                    Some(Ok(_)) => return Err(RuntimeError::Protocol("unexpected server QUIC UDP path datagram stream frame")),
                    Some(Err(err)) if super::io::udp_path_input_finished(&err) => {
                        openings.clear();
                        if writer.is_idle() { return Ok(()); }
                        // Request FIN does not revoke response bytes already
                        // owned by this finite writer run. No new run is selected.
                        input_ended.store(true, Ordering::Release);
                    }
                    Some(Err(RuntimeError::ReliablePathSessionClosed)) | None => {
                        openings.clear();
                        if writer.is_idle() { return Ok(()); }
                        input_ended.store(true, Ordering::Release);
                    },
                    Some(Err(err)) => return Err(err),
                }
            }
            event = writer.next(), if may_writer => match event {
                ServerUdpDatagramWriterEvent::Command(Some(command)) => writer.start_command(command),
                ServerUdpDatagramWriterEvent::Command(None) => {},
                ServerUdpDatagramWriterEvent::Completed(result) => if result? || input_ended.load(Ordering::Acquire) { return Ok(()); },
            },
            completion = openings.next(), if may_input && openings.len() > 0 => {
                let decision = complete_server_udp_datagram_open(completion, &mut openings, &flows,
                    &admissions, &mut tombstones, &view, &context).await?;
                saw_silent_drop |= decision.outcome == ServerUdpDatagramOpenOutcome::Dropped;
                saw_retired_open |= decision.outcome == ServerUdpDatagramOpenOutcome::Retired;
                selected = decision.control;
            }
            _ = async {
                match input_deadline {
                    Some(deadline) => tokio::time::sleep_until(deadline).await,
                    None => std::future::pending::<()>().await,
                }
            } => { openings.expire(tokio::time::Instant::now()); }
            _ = view.changed() => {
                let before = openings.len();
                openings.retain(|id| !view.is_terminal(id));
                saw_retired_open |= openings.len() < before;
                for flow in flows.take_terminal(&view) {
                    admissions.remove(flow.flow_id());
                    drop(flow);
                }
            }
            completion = admissions.next(), if may_admission => {
                selected = finish_server_udp_datagram_admission(completion?, &flows)?;
            }
        }
        // One finite real-waker completion opportunity, never another control
        // selection behind the one already retained. Initial setup is polled
        // before input; a pending target does not become an inline await.
        if !input_ended.load(Ordering::Acquire)
            && selected.is_none()
            && !writer.closing
            && let Some(completion) = take_ready_server_udp_datagram_open(&mut openings).await
        {
            let decision = complete_server_udp_datagram_open(
                completion,
                &mut openings,
                &flows,
                &admissions,
                &mut tombstones,
                &view,
                &context,
            )
            .await?;
            saw_silent_drop |= decision.outcome == ServerUdpDatagramOpenOutcome::Dropped;
            saw_retired_open |= decision.outcome == ServerUdpDatagramOpenOutcome::Retired;
            selected = decision.control;
        }
        // Pending output must not pull receipts out of their original bounded
        // driver or use a ready ACK to halt otherwise healthy input immediately.
        if !input_ended.load(Ordering::Acquire)
            && writer.is_idle()
            && selected.is_none()
            && !writer.closing
            && let Some(completion) = admissions.take_ready().await?
        {
            selected = finish_server_udp_datagram_admission(completion, &flows)?;
        }
    }
}

/// Keep decoder credit until synchronous target admission reserves its own lease.
fn submit_decoded_server_udp_datagram(
    data: ReceivedDatagram,
    flows: &ServerUdpDatagramFlows,
    admissions: &ServerDatagramAdmissions,
    view: &DatagramFlowView,
) -> Result<Option<ServerUdpDatagramControl>, RuntimeError> {
    let flow_id = data.flow_id;
    if data.expires_at <= tokio::time::Instant::now() || view.is_terminal(flow_id) {
        return Ok(None);
    }
    let result = flows.with_flow(flow_id, |flow| {
        data.handoff_sync(|_, datagram_id, payload, expires_at| {
            let ttl_ms = expires_at
                .saturating_duration_since(tokio::time::Instant::now())
                .as_millis()
                .max(1)
                .min(u128::from(u32::MAX)) as u32;
            admissions.submit_until(
                flow,
                ServerDatagramRequest {
                    datagram_id,
                    ttl_ms,
                    payload,
                },
                expires_at,
            )
        })
    });
    if let Some(Err(outcome)) = result {
        return finish_server_udp_datagram_admission(
            ServerDatagramAdmissionCompletion {
                flow_id,
                received: Vec::new(),
                result: Ok(outcome),
            },
            flows,
        );
    }
    Ok(None)
}

fn finish_server_udp_datagram_admission(
    completion: ServerDatagramAdmissionCompletion,
    flows: &ServerUdpDatagramFlows,
) -> Result<Option<ServerUdpDatagramControl>, RuntimeError> {
    let ServerDatagramAdmissionCompletion {
        flow_id,
        received,
        result,
    } = completion;
    if !flows.contains(flow_id) {
        return Ok(None);
    }
    Ok(match result? {
        ServerDatagramSendOutcome::Accepted => {
            Some(ServerUdpDatagramControl::Frame(Frame::DatagramFeedback {
                flow_id,
                received,
            }))
        }
        ServerDatagramSendOutcome::Retired => None,
        ServerDatagramSendOutcome::Full => {
            crate::observability::process_event!(
                Warn,
                "quic_datagram",
                "worker_queue_full",
                "QUIC UDP path datagram worker queue full; dropping request"
            );
            None
        }
        // Native terminal publication and membership release occur together at
        // exclusive writer launch; selecting this effect gates further input.
        ServerDatagramSendOutcome::Closed => {
            Some(ServerUdpDatagramControl::Frame(Frame::DatagramClose {
                flow_id,
            }))
        }
    })
}

// These borrowed custody, admission and terminal owners must remain explicit;
// a lint-only refactor must not introduce new allocation or lifetime coupling.
#[allow(clippy::too_many_arguments)]
async fn drain_server_udp_datagram_commands(
    first_command: ReliablePathCommand,
    commands: &mut ReliablePathCommandReceivers,
    send: &mut UdpPathSendStream,
    context: &ServerPathContext,
    flows: &ServerUdpDatagramFlows,
    admissions: &ServerDatagramAdmissions,
    pending_frames: &mut Vec<Frame>,
    input_ended: &AtomicBool,
) -> Result<bool, RuntimeError> {
    #[cfg(feature = "lab-diagnostics")]
    let drain_started = Instant::now();
    let byte_budget = reliable_path_command_writer_run_budget_bytes(context.mux_limits);
    let item_budget = reliable_path_command_writer_run_budget_items(context.mux_limits);
    let mut next_command = Some(first_command);
    pending_frames.clear();
    let mut sent_bytes = 0usize;
    let mut sent_items = 0usize;
    let mut pending_frame_command_bytes = 0usize;

    loop {
        let Some(command) = next_command.take().or_else(|| {
            (!input_ended.load(Ordering::Acquire))
                .then(|| try_recv_reliable_path_command(commands))
                .flatten()
        }) else {
            // Half-close stops acquisition even if it arrives during the
            // existing coalescer's yield. Cancelling this metadata wait never
            // cancels a protected frame or an already-owned native operation.
            let coalesced = {
                let coalesce = try_coalesce_reliable_path_writer_run(
                    commands,
                    &mut next_command,
                    sent_items,
                    sent_bytes,
                    byte_budget,
                    item_budget,
                );
                tokio::pin!(coalesce);
                std::future::poll_fn(|cx| {
                    if input_ended.load(Ordering::Acquire) {
                        return std::task::Poll::Ready(false);
                    }
                    coalesce.as_mut().poll(cx)
                })
                .await
            };
            if coalesced {
                continue;
            }
            flush_server_udp_datagram_frame_batch(
                send,
                pending_frames,
                context.codec_limits,
                commands,
                &mut pending_frame_command_bytes,
            )
            .await?;
            #[cfg(feature = "lab-diagnostics")]
            lab_diagnostic(
                "path_writer_drain",
                format_args!(
                    "role=server underlay=Udp datagram=true sent_items={} sent_bytes={} byte_budget={} item_budget={} pending_bytes_after={} elapsed_us={} hit_byte_budget={} hit_item_budget={}",
                    sent_items,
                    sent_bytes,
                    byte_budget,
                    item_budget,
                    commands.pending_bytes(),
                    drain_started.elapsed().as_micros(),
                    false,
                    false,
                ),
            );
            return Ok(false);
        };
        let pending_bytes = reliable_path_command_pending_bytes(&command);
        let writer_run_bytes = reliable_path_command_writer_run_bytes(&command);
        let should_close = match command {
            ReliablePathCommand::SendServerDatagram {
                frame,
                expires_at,
                settlement,
            } => {
                let result = async {
                    flush_server_udp_datagram_frame_batch(
                        send,
                        pending_frames,
                        context.codec_limits,
                        commands,
                        &mut pending_frame_command_bytes,
                    )
                    .await?;
                    write_server_udp_datagram_response(
                        send,
                        &frame,
                        context.codec_limits,
                        expires_at,
                        settlement,
                    )
                    .await
                }
                .await;
                if let Err(error) = result {
                    commands.release_pending_command_bytes(pending_bytes);
                    return Err(error);
                }
                sent_bytes = sent_bytes.saturating_add(writer_run_bytes);
                false
            }
            ReliablePathCommand::SendFrame(frame)
                if reliable_path_frame_requires_capacity_command(&frame) =>
            {
                commands.release_pending_command_bytes(pending_bytes);
                return Err(RuntimeError::Protocol(
                    "server QUIC datagram writer received capacity data",
                ));
            }
            ReliablePathCommand::SendFrame(frame) => {
                if let Frame::DatagramClose { flow_id } = frame {
                    // A real local Close is terminal before a blocked wire write
                    // releases actor input. Refused OPENs use a separate path.
                    send.retire_datagram_flow(flow_id)?;
                    admissions.remove(flow_id);
                    flows.remove(flow_id);
                }
                pending_frames.push(frame);
                pending_frame_command_bytes =
                    pending_frame_command_bytes.saturating_add(pending_bytes);
                sent_bytes = sent_bytes.saturating_add(writer_run_bytes);
                sent_items = sent_items.saturating_add(1);
                if sent_bytes >= byte_budget || sent_items >= item_budget {
                    flush_server_udp_datagram_frame_batch(
                        send,
                        pending_frames,
                        context.codec_limits,
                        commands,
                        &mut pending_frame_command_bytes,
                    )
                    .await?;
                    #[cfg(feature = "lab-diagnostics")]
                    lab_diagnostic(
                        "path_writer_drain",
                        format_args!(
                            "role=server underlay=Udp datagram=true sent_items={} sent_bytes={} byte_budget={} item_budget={} pending_bytes_after={} elapsed_us={} hit_byte_budget={} hit_item_budget={}",
                            sent_items,
                            sent_bytes,
                            byte_budget,
                            item_budget,
                            commands.pending_bytes(),
                            drain_started.elapsed().as_micros(),
                            true,
                            sent_items >= item_budget,
                        ),
                    );
                    return Ok(false);
                }
                continue;
            }
            #[cfg(test)]
            ReliablePathCommand::SendTcpCapacityProbe(_) => {
                commands.release_pending_command_bytes(pending_bytes);
                return Err(RuntimeError::Protocol(
                    "server QUIC datagram writer received TCP capacity command",
                ));
            }
            ReliablePathCommand::ResetAndCloseStream { .. } => {
                commands.release_pending_command_bytes(pending_bytes);
                return Err(RuntimeError::Protocol(
                    "server QUIC datagram writer received reliable terminal command",
                ));
            }
            ReliablePathCommand::CloseStream(_) => {
                flush_server_udp_datagram_frame_batch(
                    send,
                    pending_frames,
                    context.codec_limits,
                    commands,
                    &mut pending_frame_command_bytes,
                )
                .await?;
                let _ = udp_path_finish_stream(send).await;
                true
            }
            ReliablePathCommand::PrepareConnection { .. }
            | ReliablePathCommand::PreparedOriginal(_)
            | ReliablePathCommand::OpenStream { .. }
            | ReliablePathCommand::OpenDatagramAttachment { .. }
            | ReliablePathCommand::OpenDatagramFlow { .. }
            | ReliablePathCommand::SendDatagramFrame { .. }
            | ReliablePathCommand::CloseDatagramAttachment { .. } => {
                return Err(RuntimeError::Protocol(
                    "server QUIC UDP datagram stream received client TCP session command",
                ));
            }
            ReliablePathCommand::CancelTcpOpen { .. } => {
                return Err(RuntimeError::Protocol(
                    "server QUIC UDP datagram stream received TCP open cancellation",
                ));
            }
        };
        commands.release_pending_command_bytes(pending_bytes);
        if should_close {
            #[cfg(feature = "lab-diagnostics")]
            lab_diagnostic(
                "path_writer_drain",
                format_args!(
                    "role=server underlay=Udp datagram=true sent_items={} sent_bytes={} byte_budget={} item_budget={} pending_bytes_after={} elapsed_us={} hit_byte_budget={} hit_item_budget={}",
                    sent_items,
                    sent_bytes,
                    byte_budget,
                    item_budget,
                    commands.pending_bytes(),
                    drain_started.elapsed().as_micros(),
                    false,
                    false,
                ),
            );
            return Ok(true);
        }
        sent_items = sent_items.saturating_add(1);
        if sent_bytes >= byte_budget || sent_items >= item_budget {
            flush_server_udp_datagram_frame_batch(
                send,
                pending_frames,
                context.codec_limits,
                commands,
                &mut pending_frame_command_bytes,
            )
            .await?;
            #[cfg(feature = "lab-diagnostics")]
            lab_diagnostic(
                "path_writer_drain",
                format_args!(
                    "role=server underlay=Udp datagram=true sent_items={} sent_bytes={} byte_budget={} item_budget={} pending_bytes_after={} elapsed_us={} hit_byte_budget={} hit_item_budget={}",
                    sent_items,
                    sent_bytes,
                    byte_budget,
                    item_budget,
                    commands.pending_bytes(),
                    drain_started.elapsed().as_micros(),
                    true,
                    sent_items >= item_budget,
                ),
            );
            return Ok(false);
        }
    }
}

/// Sole actual native writer owner for carrier-neutral response-owner tests.
/// Keeps the ordinary observed-admission/settlement path and exclusive write
/// custody; callers cannot construct refusal evidence from a projection.
#[cfg(test)]
pub(in crate::runtime) struct ServerUdpDatagramResponseWriterForTest {
    send: UdpPathSendStream,
}

#[cfg(test)]
impl ServerUdpDatagramResponseWriterForTest {
    pub(in crate::runtime) fn new(stream: crate::transport::quic::SendStream) -> Self {
        Self {
            send: UdpPathSendStream::from_transport_for_test(stream),
        }
    }

    pub(in crate::runtime) fn source(
        &self,
        limits: crate::protocol::codec::CodecLimits,
    ) -> Result<crate::transport::quic::DatagramResponseSource, RuntimeError> {
        self.send.datagram_response_source(limits)
    }

    pub(in crate::runtime) async fn write(
        &mut self,
        frame: &Frame,
        limits: crate::protocol::codec::CodecLimits,
        deadline: tokio::time::Instant,
        guard: crate::runtime::path::commands::ServerDatagramWriteGuard,
    ) -> Result<crate::runtime::path::commands::ServerDatagramWriteOutcome, RuntimeError> {
        write_server_udp_datagram_response(&mut self.send, frame, limits, deadline, guard).await
    }
}

#[cfg(test)]
impl Drop for ServerUdpDatagramResponseWriterForTest {
    fn drop(&mut self) {
        // Match the actual writer-resource cancellation boundary even if a
        // fixture drops this owner before its first protected response poll.
        self.send.cancel_pending_response();
    }
}

/// Exact logical response settlement, separate from generic control batching.
async fn write_server_udp_datagram_response(
    send: &mut UdpPathSendStream,
    frame: &Frame,
    codec_limits: crate::protocol::codec::CodecLimits,
    expires_at: tokio::time::Instant,
    mut settlement: crate::runtime::path::commands::ServerDatagramWriteGuard,
) -> Result<crate::runtime::path::commands::ServerDatagramWriteOutcome, RuntimeError> {
    use crate::runtime::path::commands::{
        ServerDatagramWriteOutcome, ServerDatagramWriteRefusal as Refusal,
    };
    use crate::transport::quic::NativeDatagramAdmission as Admission;
    if !settlement.try_start(expires_at) {
        return Ok(ServerDatagramWriteOutcome::NotAdmitted);
    }
    // A real native Close can precede an already-queued response command.
    // Its exact local authorization ended; this is no carrier-health verdict.
    // Unknown/wrong-flow and actual native errors keep their existing authority.
    if let Frame::DatagramData { flow_id, .. } = frame
        && send.datagram_flow_is_terminal(*flow_id)
    {
        settlement.not_admitted_because(Refusal::Abandoned);
        return Ok(ServerDatagramWriteOutcome::NotAdmitted);
    }
    // This operation performs all awaits before its single atomic native commit;
    // any error/timeout returned here affirmatively admits no fragment.
    // Avoid registering a Tokio timer wheel entry once H3 DATAGRAM negotiation
    // has completed and the native write is strictly synchronous.
    let attempt = match udp_path_try_write_datagram_frame_observed_if_ready(
        send,
        frame,
        codec_limits,
        expires_at,
    ) {
        Some(result) => Ok(result),
        None => {
            tokio::time::timeout_at(
                expires_at,
                udp_path_try_write_datagram_frame_observed(send, frame, codec_limits, expires_at),
            )
            .await
        }
    };
    match attempt {
        Ok(Ok(observation)) => {
            let reason = match observation.admission {
                Admission::Admitted => {
                    settlement.admitted();
                    return Ok(ServerDatagramWriteOutcome::Admitted);
                }
                Admission::Blocked | Admission::QueueTooSmall => {
                    let Some(cursor) = observation.capacity.clone() else {
                        settlement.not_admitted_because(Refusal::OperationFailed);
                        return Err(RuntimeError::Protocol(
                            "observed native refusal lost its capacity cursor",
                        ));
                    };
                    if observation.admission == Admission::Blocked {
                        Refusal::NativeBlocked(cursor)
                    } else {
                        Refusal::NativeQueueTooSmall(cursor)
                    }
                }
                Admission::TooLarge => Refusal::NativePayloadTooLarge(observation.capacity.clone()),
                Admission::Expired => Refusal::Expired,
            };
            settlement.not_admitted_observed(reason, observation)?;
            Ok(ServerDatagramWriteOutcome::NotAdmitted)
        }
        Err(_) => {
            settlement.not_admitted_because(Refusal::Expired);
            Ok(ServerDatagramWriteOutcome::NotAdmitted)
        }
        Ok(Err(error)) => {
            let reason = if matches!(
                &error,
                RuntimeError::QuicCarrier(
                    crate::transport::quic::QuicCarrierError::NativeDatagram(
                        quinn::SendDatagramError::ConnectionLost(_)
                    )
                )
            ) {
                Refusal::NativeTerminal
            } else {
                Refusal::OperationFailed
            };
            // Preserve the actual operation error and its existing terminal
            // authority; no queue/TTL refusal is promoted to path failure.
            settlement.not_admitted_because(reason);
            Err(error)
        }
    }
}

async fn flush_server_udp_datagram_frame_batch(
    send: &mut UdpPathSendStream,
    pending_frames: &mut Vec<Frame>,
    codec_limits: crate::protocol::codec::CodecLimits,
    commands: &mut ReliablePathCommandReceivers,
    pending_frame_command_bytes: &mut usize,
) -> Result<(), RuntimeError> {
    let result = flush_udp_frame_batch(send, pending_frames, codec_limits).await;
    commands.release_pending_command_bytes(std::mem::take(pending_frame_command_bytes));
    result
}

#[allow(clippy::too_many_arguments)]
async fn open_server_udp_datagram_flow(
    context: &ServerPathContext,
    view: &DatagramFlowView,
    flows: &ServerUdpDatagramFlows,
    admissions: &ServerDatagramAdmissions,
    openings: &mut PendingServerDatagramOpens,
    tombstones: &mut ServerDatagramTombstoneCache,
    carrier: &ServerDatagramCarrierContext,
    flow_id: DatagramFlowId,
    target: TargetAddr,
) -> Result<ServerUdpDatagramOpenDecision, RuntimeError> {
    if view.is_terminal(flow_id) {
        return Ok(ServerUdpDatagramOpenDecision::plain(
            ServerUdpDatagramOpenOutcome::Retired,
        ));
    }
    if flows.contains(flow_id) {
        return Err(RuntimeError::Protocol(
            "duplicate QUIC UDP path datagram flow",
        ));
    }
    if openings.note_duplicate(flow_id) {
        return Ok(ServerUdpDatagramOpenDecision::plain(
            ServerUdpDatagramOpenOutcome::Opening,
        ));
    }
    if let Some(tombstone) = tombstones.get(flow_id) {
        return Ok(select_server_udp_datagram_tombstone(
            flow_id, tombstone, None,
        ));
    }
    if flows.len().saturating_add(openings.len()) >= context.max_udp_flows_per_session {
        let tombstone = ServerDatagramTombstone::CapacityReject;
        let evicted = tombstones.insert_with_eviction(flow_id, tombstone);
        return Ok(select_server_udp_datagram_tombstone(
            flow_id, tombstone, evicted,
        ));
    }
    let datagrams = context.datagrams.as_ref().ok_or(RuntimeError::Protocol(
        "L4 datagram service is unavailable for this MPP inbound",
    ))?;
    openings.insert(datagrams.clone(), carrier.open_request(flow_id, target)?);
    // One real polling opportunity before buffered EOF; never await target I/O.
    if let Some(completion) = take_ready_server_udp_datagram_open(openings).await {
        return complete_server_udp_datagram_open(
            completion, openings, flows, admissions, tombstones, view, context,
        )
        .await;
    }
    Ok(ServerUdpDatagramOpenDecision::plain(
        ServerUdpDatagramOpenOutcome::Opening,
    ))
}

async fn take_ready_server_udp_datagram_open(
    openings: &mut PendingServerDatagramOpens,
) -> Option<PendingServerDatagramOpenCompletion> {
    match std::future::poll_fn(|cx| std::task::Poll::Ready(openings.poll_next(cx))).await {
        std::task::Poll::Ready(completion) => Some(completion),
        std::task::Poll::Pending => None,
    }
}

#[allow(clippy::too_many_arguments)]
async fn complete_server_udp_datagram_open(
    completion: PendingServerDatagramOpenCompletion,
    openings: &mut PendingServerDatagramOpens,
    flows: &ServerUdpDatagramFlows,
    admissions: &ServerDatagramAdmissions,
    tombstones: &mut ServerDatagramTombstoneCache,
    view: &DatagramFlowView,
    _context: &ServerPathContext,
) -> Result<ServerUdpDatagramOpenDecision, RuntimeError> {
    let Some(completed) = openings.take(completion) else {
        return Ok(ServerUdpDatagramOpenDecision::plain(
            ServerUdpDatagramOpenOutcome::Retired,
        ));
    };
    let flow_id = completed.flow_id;
    if view.is_terminal(flow_id) {
        return Ok(ServerUdpDatagramOpenDecision::plain(
            ServerUdpDatagramOpenOutcome::Retired,
        ));
    }
    let flow = match completed.result {
        Ok(flow) => flow,
        Err(failure) => {
            let tombstone = match failure.into_failure() {
                ServerDatagramOpenFailure::Capacity => ServerDatagramTombstone::CapacityReject,
                ServerDatagramOpenFailure::AttachmentUnavailable
                | ServerDatagramOpenFailure::TargetUnavailable(_) => {
                    ServerDatagramTombstone::Unavailable
                }
                ServerDatagramOpenFailure::Runtime(RuntimeError::RouteRejected) => {
                    ServerDatagramTombstone::Reject
                }
                ServerDatagramOpenFailure::Runtime(RuntimeError::RouteDropped) => {
                    ServerDatagramTombstone::Drop
                }
                ServerDatagramOpenFailure::Runtime(error) => return Err(error),
            };
            let evicted = tombstones.insert_with_eviction(flow_id, tombstone);
            return Ok(select_server_udp_datagram_tombstone(
                flow_id, tombstone, evicted,
            ));
        }
    };
    if completed.duplicate_seen {
        return Err(RuntimeError::Protocol(
            "duplicate QUIC UDP path datagram flow",
        ));
    }
    if !completed.feedback.is_empty() {
        flow.acknowledge_response(completed.feedback);
    }
    flows.insert(flow);
    let mut control = None;
    for data in completed.data {
        control = submit_decoded_server_udp_datagram(data, flows, admissions, view)?;
        if control.is_some() {
            break;
        }
        tokio::task::consume_budget().await;
    }
    Ok(ServerUdpDatagramOpenDecision {
        outcome: ServerUdpDatagramOpenOutcome::Opened,
        control,
    })
}

fn select_server_udp_datagram_tombstone(
    flow_id: DatagramFlowId,
    tombstone: ServerDatagramTombstone,
    evicted: Option<DatagramFlowId>,
) -> ServerUdpDatagramOpenDecision {
    let silent = matches!(tombstone, ServerDatagramTombstone::Drop);
    ServerUdpDatagramOpenDecision {
        outcome: if silent {
            ServerUdpDatagramOpenOutcome::Dropped
        } else {
            ServerUdpDatagramOpenOutcome::Rejected
        },
        control: Some(ServerUdpDatagramControl::Refusal {
            flow_id,
            evicted,
            silent,
        }),
    }
}

#[cfg(test)]
#[path = "tests_datagram_settlement.rs"]
mod settlement_tests;
