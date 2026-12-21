//! Serialized writes and bounded command draining for a reliable TCP carrier.
//!
//! Only this owner batches commands or interlocks reads with a pending write,
//! preserving frame order without allowing feedback backpressure to deadlock.

#[cfg(test)]
use super::capacity::{ClientTcpCapacityProbeWriteOutcome, client_write_tcp_capacity_probe};
use super::datagram::ClientTcpDatagramState;
use super::receive::handle_client_tcp_path_frame;
use super::state::{ClientTcpPathConnection, ClientTcpPathSessionRuntime};
use super::stream::{
    ClientTcpOpenStreamRequest, ClientTcpPathStreams, client_tcp_inbound_frame_retires_attachment,
    flush_open_retirements, open_client_tcp_stream_on_connection, remove_matching_client_tcp_open,
};
#[cfg(feature = "lab-diagnostics")]
use crate::lab_diagnostics::lab_diagnostic;
#[cfg(test)]
use crate::model::capacity::reliable_capacity_measurement_session_limit_bytes;
use crate::mux::MuxLimits;
#[cfg(feature = "lab-diagnostics")]
use crate::protocol::frame::stream_ack_contiguous_frontier;
use crate::protocol::{Frame, StreamId, UnderlayProtocol};
use crate::runtime::error::RuntimeError;
#[cfg(feature = "lab-diagnostics")]
use crate::runtime::path::commands::reliable_path_command_writer_run_bytes;
use crate::runtime::path::commands::{
    ClientTcpOpenedDatagramAttachment, RELIABLE_PATH_FEEDBACK_COALESCE_FRAMES, ReliablePathCommand,
    ReliablePathCommandReceivers, reliable_path_command_pending_bytes,
    reliable_path_command_writer_run_budget_bytes, reliable_path_command_writer_run_budget_items,
    reliable_path_feedback_frame, reliable_path_frame_requires_capacity_command,
    try_coalesce_reliable_path_writer_run, try_recv_reliable_path_command,
    try_recv_reliable_path_feedback_command,
};
#[cfg(test)]
use crate::runtime::path::commands::{TcpCapacityProbeCommand, reliable_path_writer_frame_queue};
use crate::runtime::path::input::PendingMailboxFrame;
use crate::runtime::path::received::ReceivedPathFrame;
use crate::runtime::recent_ids::RecentIdCache;
use crate::runtime::sender::PreparedOriginalClaim;
#[cfg(any(test, feature = "lab-diagnostics"))]
use std::time::Instant;
use tokio::sync::mpsc;

#[derive(Clone, Copy)]
struct ClientTcpCommandOptions {
    carrier_instance: u64,
    stream_frame_queue: usize,
    flush_after_frame: bool,
}

#[allow(clippy::too_many_arguments)]
pub(in crate::runtime::path::tcp) async fn handle_connected_client_tcp_command_run<
    const POLL_ADDITIONAL: bool,
>(
    first_command: ReliablePathCommand,
    commands: &mut ReliablePathCommandReceivers,
    connection: &mut ClientTcpPathConnection,
    streams: &mut ClientTcpPathStreams,
    closed_streams: &mut RecentIdCache<StreamId>,
    datagrams: &mut ClientTcpDatagramState,
    runtime: &ClientTcpPathSessionRuntime,
    carrier_instance: u64,
    stream_frame_queue: usize,
    mux_limits: MuxLimits,
    pending_frames: &mut Vec<Frame>,
    mut handoff_verified: bool,
) -> Result<(), RuntimeError> {
    #[cfg(feature = "lab-diagnostics")]
    let drain_started = Instant::now();
    let byte_budget = reliable_path_command_writer_run_budget_bytes(mux_limits);
    let item_budget = reliable_path_command_writer_run_budget_items(mux_limits);
    let mut next_command = Some(first_command);
    ensure_client_tcp_transaction_closed(pending_frames, 0)?;
    #[cfg(feature = "lab-diagnostics")]
    let mut sent_bytes = 0usize;
    #[cfg(not(feature = "lab-diagnostics"))]
    let sent_bytes = 0usize;
    let mut sent_items = 0usize;
    let mut terminal_stream_id = None;
    let mut writer_pending_bytes = 0usize;
    let mut deferred_frame = None;

    loop {
        let Some(command) = next_command.take().or_else(|| {
            POLL_ADDITIONAL
                .then(|| try_recv_reliable_path_command(commands))
                .flatten()
        }) else {
            if POLL_ADDITIONAL
                && try_coalesce_reliable_path_writer_run(
                    commands,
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
        #[cfg(feature = "lab-diagnostics")]
        let writer_run_bytes = reliable_path_command_writer_run_bytes(&command);
        if !matches!(&command, ReliablePathCommand::PreparedOriginal(_)) {
            commands.withdraw_writer_ready();
        }
        match command {
            ReliablePathCommand::PreparedOriginal(work) => {
                // A notice carries no payload or offset. Only this physical
                // writer, after higher lanes have arbitrated, may claim it.
                if work.request_instance().is_none()
                    || work.path_instance_id() != connection.path_instance_id
                    || streams
                        .get(&work.stream_id())
                        .is_none_or(|_| streams.is_pending(&work.stream_id()))
                {
                    break;
                }
                let already_verified = std::mem::replace(&mut handoff_verified, false);
                let work = if !already_verified
                    && (!connection.peer_service.allows_handoff()
                        || !connection.carrier.allows_original_handoff()?)
                {
                    // Parking returns a sole notice's source to the sibling
                    // writers; the fresh check runs after the wait is armed.
                    let Some(work) = commands.park_refused_prepared_work(work, || {
                        Ok::<_, RuntimeError>(
                            !connection.peer_service.allows_handoff()
                                || !connection.carrier.allows_original_handoff()?,
                        )
                    })?
                    else {
                        break;
                    };
                    work
                } else {
                    work
                };
                let Some(ready) = commands.writer_ready_boundary(connection.path_instance_id)
                else {
                    break;
                };
                match work.try_claim(ready) {
                    PreparedOriginalClaim::Claimed {
                        frame,
                        source_backlogged,
                        requeue_needed: _,
                    } => {
                        connection
                            .peer_service
                            .record_original_source_backlog(source_backlogged);
                        let bytes = commands.register_claimed_writer_frame(&frame);
                        #[cfg(feature = "lab-diagnostics")]
                        let encoded_bytes =
                            crate::protocol::codec::encoded_frame_capacity_hint(&frame).max(1);
                        writer_pending_bytes = writer_pending_bytes.checked_add(bytes).ok_or(
                            RuntimeError::Protocol("client TCP writer transaction byte overflow"),
                        )?;
                        pending_frames.push(frame);
                        #[cfg(feature = "lab-diagnostics")]
                        {
                            sent_bytes = sent_bytes.saturating_add(encoded_bytes);
                            sent_items = sent_items.saturating_add(1);
                        }
                        // Successor work remains a weak source notice, never
                        // a fixed-target payload waiting behind this write.
                        work.requeue();
                        commit_client_tcp_command_frame_transaction(
                            connection,
                            pending_frames,
                            streams,
                            closed_streams,
                            datagrams,
                            runtime,
                            commands,
                            &mut writer_pending_bytes,
                            &mut deferred_frame,
                        )
                        .await?;
                    }
                    PreparedOriginalClaim::RecoveryQueued => {
                        work.requeue();
                        commit_client_tcp_command_frame_transaction(
                            connection,
                            pending_frames,
                            streams,
                            closed_streams,
                            datagrams,
                            runtime,
                            commands,
                            &mut writer_pending_bytes,
                            &mut deferred_frame,
                        )
                        .await?;
                    }
                    PreparedOriginalClaim::Busy(wait) => {
                        commands.defer_prepared_work(work, wait);
                    }
                    PreparedOriginalClaim::CarrierFailed(error) => return Err(error),
                    PreparedOriginalClaim::Blocked(wait) => {
                        commands.defer_prepared_work(work, wait);
                    }
                    PreparedOriginalClaim::Empty => {}
                }
                // Preserve one protected TCP transaction, then arbitrate all
                // lanes and streams again without a Product actor roundtrip.
                break;
            }
            ReliablePathCommand::SendFrame(frame)
                if reliable_path_frame_requires_capacity_command(&frame) =>
            {
                commands.release_pending_command_bytes(pending_bytes);
                return Err(RuntimeError::Protocol(
                    "client TCP path received an untyped capacity frame",
                ));
            }
            ReliablePathCommand::SendFrame(frame) => {
                #[cfg(feature = "lab-diagnostics")]
                if let Frame::StreamAck {
                    stream_id,
                    scope_start,
                    ranges,
                } = &frame
                {
                    lab_diagnostic(
                        "client_tcp_stream_ack_dequeue",
                        format_args!(
                            "stream_id={} path_index={} scope_start={:?} ranges={} frontier={} largest_end={} pending_bytes_after={}",
                            stream_id.0,
                            runtime.path_index,
                            scope_start,
                            ranges.len(),
                            stream_ack_contiguous_frontier(ranges),
                            ranges.last().map_or(0, |range| range.end),
                            commands.pending_bytes(),
                        ),
                    );
                }
                writer_pending_bytes = writer_pending_bytes.checked_add(pending_bytes).ok_or(
                    RuntimeError::Protocol("client TCP writer transaction byte overflow"),
                )?;
                let feedback = reliable_path_feedback_frame(&frame);
                pending_frames.push(frame);
                #[cfg(feature = "lab-diagnostics")]
                {
                    sent_bytes = sent_bytes.saturating_add(writer_run_bytes);
                    sent_items = sent_items.saturating_add(1);
                }
                // Feedback snapshots already queued behind this one share its
                // protected write instead of one syscall each.
                while POLL_ADDITIONAL
                    && feedback
                    && pending_frames.len() < RELIABLE_PATH_FEEDBACK_COALESCE_FRAMES
                {
                    match try_recv_reliable_path_feedback_command(commands) {
                        Some(Ok((frame, bytes))) => {
                            writer_pending_bytes = writer_pending_bytes.checked_add(bytes).ok_or(
                                RuntimeError::Protocol(
                                    "client TCP writer transaction byte overflow",
                                ),
                            )?;
                            pending_frames.push(frame);
                        }
                        Some(Err(command)) => {
                            next_command = Some(command);
                            break;
                        }
                        None => break,
                    }
                }
                commit_client_tcp_command_frame_transaction(
                    connection,
                    pending_frames,
                    streams,
                    closed_streams,
                    datagrams,
                    runtime,
                    commands,
                    &mut writer_pending_bytes,
                    &mut deferred_frame,
                )
                .await?;
                // One ordinary frame (or one feedback batch) is one
                // irreversible transaction. Return to the actor so all lanes
                // arbitrate the next head, unless coalescing already took it.
                if next_command.is_some() {
                    continue;
                }
                break;
            }
            #[cfg(test)]
            ReliablePathCommand::SendTcpCapacityProbe(probe) => {
                let stream_id = probe.stream_id;
                let path_instance = probe.path_instance;
                let request_current = probe.request_lease().is_current();
                let stream_is_attached = streams
                    .get(&stream_id)
                    .is_some_and(|_| !streams.is_pending(&stream_id));
                if !request_current || !stream_is_attached {
                    // A planner may revoke a queued probe after the stream or
                    // proof epoch changes, or the product stream may detach
                    // before dequeue. With no carrier bytes, both are normal
                    // canceled transactions rather than shared-path failures.
                    probe.request_lease().refund_if_unwritten();
                    commands.release_pending_command_bytes(pending_bytes);
                    commit_client_tcp_command_frame_transaction(
                        connection,
                        pending_frames,
                        streams,
                        closed_streams,
                        datagrams,
                        runtime,
                        commands,
                        &mut writer_pending_bytes,
                        &mut deferred_frame,
                    )
                    .await?;
                    ensure_client_tcp_transaction_closed(pending_frames, writer_pending_bytes)?;
                    return Ok(());
                }
                if probe.path_id != runtime.path_id()
                    || path_instance.key.underlay != UnderlayProtocol::Tcp
                    || path_instance.key.index != runtime.path_index
                    || probe.train_payload_bytes < probe.sample_floor_bytes
                    || probe.train_payload_bytes
                        > reliable_capacity_measurement_session_limit_bytes(mux_limits)
                    || !probe.valid_request_tcp_train()
                    || connection.capacity.has_pending_request()
                {
                    commands.release_pending_command_bytes(pending_bytes);
                    return Err(RuntimeError::Protocol(
                        "request TCP capacity command does not match its writer",
                    ));
                }
                if let Err(error) = commit_client_tcp_command_frame_transaction(
                    connection,
                    pending_frames,
                    streams,
                    closed_streams,
                    datagrams,
                    runtime,
                    commands,
                    &mut writer_pending_bytes,
                    &mut deferred_frame,
                )
                .await
                {
                    commands.release_pending_command_bytes(pending_bytes);
                    return Err(error);
                }
                if Instant::now() >= probe.expires_at {
                    probe.request_lease().refund_if_unwritten();
                    commands.release_pending_command_bytes(pending_bytes);
                    ensure_client_tcp_transaction_closed(pending_frames, writer_pending_bytes)?;
                    return Ok(());
                }
                let measurement_result = client_write_tcp_capacity_probe_interlocked(
                    connection,
                    &probe,
                    mux_limits.max_payload_bytes,
                    ClientTcpCapacityProbeInterlock {
                        streams,
                        closed_streams,
                        datagrams,
                        runtime,
                        mux_limits,
                    },
                )
                .await;
                commands.release_pending_command_bytes(pending_bytes);
                let (write_outcome, deferred_frames) = measurement_result?;
                match write_outcome {
                    ClientTcpCapacityProbeWriteOutcome::NoWire => {
                        probe.request_lease().refund_if_unwritten();
                        #[cfg(feature = "lab-diagnostics")]
                        lab_diagnostic(
                            "request_tcp_capacity_probe",
                            format_args!(
                                "phase=discarded reason=no_wire stream_id={} path_index={} instance_id={} measurement_id={}",
                                stream_id.0,
                                runtime.path_index,
                                path_instance.attachment_id,
                                probe.measurement_id,
                            ),
                        );
                    }
                    ClientTcpCapacityProbeWriteOutcome::Measured(measurement) => {
                        #[cfg(feature = "lab-diagnostics")]
                        lab_diagnostic(
                            "request_tcp_capacity_probe",
                            format_args!(
                                "phase=sent stream_id={} path_index={} instance_id={} measurement_id={} train_bytes={} train_wire_bytes={} sample_floor_bytes={} warmup_bytes={} timing_slack_bytes={} required_timed_bytes={}",
                                stream_id.0,
                                runtime.path_index,
                                path_instance.attachment_id,
                                probe.measurement_id,
                                probe.train_payload_bytes,
                                measurement.train_wire_bytes,
                                probe.sample_floor_bytes,
                                probe.warmup_carrier_bytes,
                                probe.timing_slack_bytes,
                                probe.required_timed_carrier_bytes,
                            ),
                        );
                        connection.capacity.publish_request(probe, measurement);
                    }
                }
                for frame in deferred_frames {
                    handle_client_tcp_path_frame(
                        frame,
                        connection,
                        streams,
                        closed_streams,
                        datagrams,
                        runtime,
                    )
                    .await?;
                }
                ensure_client_tcp_transaction_closed(pending_frames, writer_pending_bytes)?;
                return Ok(());
            }
            ReliablePathCommand::ResetAndCloseStream { stream_id, reason } => {
                let frame = Frame::StreamReset { stream_id, reason };
                writer_pending_bytes = writer_pending_bytes.checked_add(pending_bytes).ok_or(
                    RuntimeError::Protocol("client TCP writer transaction byte overflow"),
                )?;
                pending_frames.push(frame);
                #[cfg(feature = "lab-diagnostics")]
                {
                    sent_bytes = sent_bytes.saturating_add(writer_run_bytes);
                    sent_items = sent_items.saturating_add(1);
                }
                terminal_stream_id = Some(stream_id);
                break;
            }
            command => {
                commit_client_tcp_command_frame_transaction(
                    connection,
                    pending_frames,
                    streams,
                    closed_streams,
                    datagrams,
                    runtime,
                    commands,
                    &mut writer_pending_bytes,
                    &mut deferred_frame,
                )
                .await?;
                handle_connected_client_tcp_command(
                    command,
                    connection,
                    streams,
                    closed_streams,
                    datagrams,
                    runtime,
                    ClientTcpCommandOptions {
                        carrier_instance,
                        stream_frame_queue,
                        flush_after_frame: false,
                    },
                )
                .await?;
                commands.release_pending_command_bytes(pending_bytes);
            }
        }
        sent_items = sent_items.saturating_add(1);
        if sent_bytes >= byte_budget || sent_items >= item_budget {
            break;
        }
    }

    commit_client_tcp_command_frame_transaction(
        connection,
        pending_frames,
        streams,
        closed_streams,
        datagrams,
        runtime,
        commands,
        &mut writer_pending_bytes,
        &mut deferred_frame,
    )
    .await?;
    ensure_client_tcp_transaction_closed(pending_frames, writer_pending_bytes)?;
    if let Some(stream_id) = terminal_stream_id {
        // TCP sessions are shared: terminal product state retires only this
        // stream after its reset is committed to the carrier writer.
        streams.remove(&stream_id);
        closed_streams.insert(stream_id);
    }

    #[cfg(feature = "lab-diagnostics")]
    lab_diagnostic(
        "path_writer_drain",
        format_args!(
            "role=client underlay=Tcp sent_items={} sent_bytes={} byte_budget={} item_budget={} pending_bytes_after={} elapsed_us={} hit_byte_budget={} hit_item_budget={}",
            sent_items,
            sent_bytes,
            byte_budget,
            item_budget,
            commands.pending_bytes(),
            drain_started.elapsed().as_micros(),
            sent_bytes >= byte_budget,
            sent_items >= item_budget,
        ),
    );
    runtime.observe_sender_transport_state(connection, false);
    Ok(())
}

/// Commits one client command transaction to the protected TCP writer before
/// releasing the byte charge transferred from the command queues.
///
/// A failed write deliberately leaves the charge with `commands`; the
/// receiver's terminal `Drop` reconciles every dequeued-but-unreleased byte.
fn release_client_tcp_writer_transaction_charge(
    commands: &ReliablePathCommandReceivers,
    writer_pending_bytes: &mut usize,
) {
    commands.release_pending_command_bytes(std::mem::take(writer_pending_bytes));
}

#[allow(clippy::too_many_arguments)]
async fn commit_client_tcp_command_frame_transaction(
    connection: &mut ClientTcpPathConnection,
    frames: &mut Vec<Frame>,
    streams: &mut ClientTcpPathStreams,
    closed_streams: &mut RecentIdCache<StreamId>,
    datagrams: &mut ClientTcpDatagramState,
    runtime: &ClientTcpPathSessionRuntime,
    commands: &mut ReliablePathCommandReceivers,
    writer_pending_bytes: &mut usize,
    deferred_frame: &mut Option<Frame>,
) -> Result<(), RuntimeError> {
    if frames.is_empty() {
        return ensure_client_tcp_transaction_closed(frames, *writer_pending_bytes);
    }
    // Ordinary commands withdrew before producing these frames. A claimed
    // frame arrives with its epoch already spent by the claim, which does not
    // release the sole notices of other streams queued on this writer.
    commands.end_writer_turn_before_own_work();
    commit_client_tcp_frame_transaction_interlocked(
        connection,
        frames,
        streams,
        closed_streams,
        datagrams,
        runtime,
        deferred_frame,
    )
    .await?;
    // Publish the exact post-commit native state before releasing private
    // writer debt; that release can wake admission and scheduling waiters.
    let now = std::time::Instant::now();
    let force_observe = connection.last_write_at.is_none_or(|prev| {
        now.saturating_duration_since(prev) >= std::time::Duration::from_millis(25)
    });
    connection.last_write_at = Some(now);
    runtime.observe_sender_transport_state(connection, force_observe);
    release_client_tcp_writer_transaction_charge(commands, writer_pending_bytes);
    if let Some(frame) = deferred_frame.take() {
        handle_client_tcp_path_frame(
            ReceivedPathFrame::Frame(frame),
            connection,
            streams,
            closed_streams,
            datagrams,
            runtime,
        )
        .await?;
    }
    Ok(())
}

fn ensure_client_tcp_transaction_closed(
    frames: &[Frame],
    writer_pending_bytes: usize,
) -> Result<(), RuntimeError> {
    if frames.is_empty() && writer_pending_bytes == 0 {
        Ok(())
    } else {
        Err(RuntimeError::Protocol(
            "client TCP writer returned with an uncommitted transaction",
        ))
    }
}

/// Commits one ordinary head, or the explicitly ordered terminal drain, with
/// one protected encode/write and one flush. Sent evidence and queue ownership
/// remain unpublished until both operations succeed.
#[allow(clippy::too_many_arguments)]
async fn commit_client_tcp_frame_transaction_interlocked(
    connection: &mut ClientTcpPathConnection,
    frames: &mut Vec<Frame>,
    streams: &mut ClientTcpPathStreams,
    closed_streams: &mut RecentIdCache<StreamId>,
    datagrams: &mut ClientTcpDatagramState,
    runtime: &ClientTcpPathSessionRuntime,
    deferred_frame: &mut Option<Frame>,
) -> Result<(), RuntimeError> {
    let mut routed_frames = 0usize;
    // These committed frames either finish on this exact carrier or retire
    // with it. The marker is in the same cancellation-safe write transaction.
    for frame in frames.iter() {
        connection
            .peer_service
            .record_written(frame, std::time::Instant::now());
    }
    if let Some(marker) = connection
        .peer_service
        .marker_for_write(runtime.path_id(), std::time::Instant::now())?
    {
        frames.push(marker);
    }
    if deferred_frame.is_some() {
        datagrams
            .drive_closes_until(async {
                connection.carrier.writer.write_frames(frames).await?;
                connection.carrier.writer.flush().await
            })
            .await?;
    } else {
        let commit = async {
            connection.carrier.writer.write_frames(frames).await?;
            connection.carrier.writer.flush().await
        };
        tokio::pin!(commit);
        let mut mailbox: Option<(PendingMailboxFrame, StreamId, bool)> = None;
        loop {
            tokio::select! {
                biased;
                result = &mut commit => {
                    if let Some((pending, _, _)) = mailbox.take() {
                        *deferred_frame = Some(pending.into_frame());
                    }
                    break result?;
                }
                delivered = async { mailbox.as_mut().expect("pending mailbox").0.deliver().await },
                    if mailbox.is_some() => {
                    let (_, stream_id, retires_attachment) = mailbox.take().expect("pending mailbox");
                    if !delivered || retires_attachment {
                        streams.remove(&stream_id);
                        closed_streams.insert(stream_id);
                    }
                    routed_frames = routed_frames.saturating_add(1);
                }
                _ = std::future::poll_fn(|cx| datagrams.poll_closes(cx)) => {}
                incoming = connection.carrier.frames.recv_received(), if deferred_frame.is_none() && mailbox.is_none() => {
                    match incoming {
                        Some(Ok(frame)) => match try_route_client_tcp_frame_during_write_for_session(
                            frame,
                            streams,
                            closed_streams,
                            datagrams,
                            runtime,
                            connection.path_instance_id,
                        )? {
                            ClientTcpWriteFrameRoute::Routed => {
                                routed_frames = routed_frames.saturating_add(1);
                            }
                            ClientTcpWriteFrameRoute::Barrier(frame) => {
                                *deferred_frame = Some(frame);
                            }
                            ClientTcpWriteFrameRoute::Mailbox { pending, stream_id, retires_attachment } => {
                                mailbox = Some((pending, stream_id, retires_attachment));
                            }
                        },
                        Some(Err(err)) => return Err(RuntimeError::Encrypted(err)),
                        None => return Err(RuntimeError::ReliablePathSessionClosed),
                    }
                }
            }
        }
    }
    // The successful write+flush is the transaction boundary.
    publish_client_tcp_frame_transaction(connection, frames, runtime);
    #[cfg(not(feature = "lab-diagnostics"))]
    let _ = routed_frames;
    #[cfg(feature = "lab-diagnostics")]
    if routed_frames > 0 || deferred_frame.is_some() {
        lab_diagnostic(
            "client_tcp_write_feedback_interlock",
            format_args!(
                "path_index={} routed_frames={} deferred_frames={}",
                runtime.path_index,
                routed_frames,
                usize::from(deferred_frame.is_some()),
            ),
        );
    }
    Ok(())
}

/// Writes one ordered frame batch while preserving an inbound barrier for the
/// caller that owns the next lifecycle transition. The batch is one commit:
/// neither proof evidence nor frame ownership moves before the final flush.
pub(in crate::runtime::path::tcp) async fn write_client_tcp_frame_batch_interlocked(
    connection: &mut ClientTcpPathConnection,
    frames: &mut Vec<Frame>,
    streams: &mut ClientTcpPathStreams,
    closed_streams: &mut RecentIdCache<StreamId>,
    datagrams: &mut ClientTcpDatagramState,
    runtime: &ClientTcpPathSessionRuntime,
) -> Result<Option<Frame>, RuntimeError> {
    if frames.is_empty() {
        return Ok(None);
    }
    let mut deferred_frame = None;
    commit_client_tcp_frame_transaction_interlocked(
        connection,
        frames,
        streams,
        closed_streams,
        datagrams,
        runtime,
        &mut deferred_frame,
    )
    .await?;
    Ok(deferred_frame)
}

fn publish_client_tcp_frame_transaction(
    connection: &mut ClientTcpPathConnection,
    frames: &mut Vec<Frame>,
    runtime: &ClientTcpPathSessionRuntime,
) {
    #[cfg(not(feature = "lab-diagnostics"))]
    let _ = runtime;
    #[cfg(feature = "lab-diagnostics")]
    for frame in frames.iter() {
        if let Frame::StreamAck {
            stream_id,
            scope_start,
            ranges,
        } = frame
        {
            lab_diagnostic(
                "client_tcp_stream_ack_write_complete",
                format_args!(
                    "stream_id={} path_index={} scope_start={:?} ranges={} frontier={} largest_end={}",
                    stream_id.0,
                    runtime.path_index,
                    scope_start,
                    ranges.len(),
                    stream_ack_contiguous_frontier(ranges),
                    ranges.last().map_or(0, |range| range.end),
                ),
            );
        }
    }
    for frame in frames.iter() {
        if !connection.peer_service.owns_marker(frame) {
            connection.path_proofs.record_sent_frame(frame);
        }
    }
    frames.clear();
}

#[cfg(test)]
struct ClientTcpCapacityProbeInterlock<'a> {
    streams: &'a mut ClientTcpPathStreams,
    closed_streams: &'a mut RecentIdCache<StreamId>,
    datagrams: &'a mut ClientTcpDatagramState,
    runtime: &'a ClientTcpPathSessionRuntime,
    mux_limits: MuxLimits,
}

#[cfg(test)]
async fn client_write_tcp_capacity_probe_interlocked(
    connection: &mut ClientTcpPathConnection,
    probe: &TcpCapacityProbeCommand,
    max_payload_bytes: usize,
    interlock: ClientTcpCapacityProbeInterlock<'_>,
) -> Result<(ClientTcpCapacityProbeWriteOutcome, Vec<ReceivedPathFrame>), RuntimeError> {
    let ClientTcpCapacityProbeInterlock {
        streams,
        closed_streams,
        datagrams,
        runtime,
        mux_limits,
    } = interlock;
    let write = client_write_tcp_capacity_probe(
        &mut connection.carrier.writer,
        connection.carrier.tcp_metrics.as_ref(),
        probe,
        max_payload_bytes,
    );
    tokio::pin!(write);
    let deferred_limit = reliable_path_writer_frame_queue(mux_limits).max(1);
    let mut deferred_frames = Vec::new();
    let mut defer_all = false;
    let mut routed_frames = 0usize;
    #[cfg(feature = "lab-diagnostics")]
    let mut first_barrier_reason = None;
    let mut deferred_error = None;
    let mut reader_open = true;
    let mut mailbox: Option<(PendingMailboxFrame, StreamId, bool)> = None;
    let measurement = loop {
        tokio::select! {
            biased;
            result = &mut write => {
                if let Some((pending, _, _)) = mailbox.take() {
                    deferred_frames.push(ReceivedPathFrame::Frame(pending.into_frame()));
                }
                break result;
            }
            delivered = async { mailbox.as_mut().expect("pending mailbox").0.deliver().await },
                if mailbox.is_some() => {
                let (_, stream_id, retires_attachment) = mailbox.take().expect("pending mailbox");
                if !delivered || retires_attachment {
                    streams.remove(&stream_id);
                    closed_streams.insert(stream_id);
                }
                routed_frames = routed_frames.saturating_add(1);
            }
            _ = std::future::poll_fn(|cx| datagrams.poll_closes(cx)) => {}
            incoming = connection.carrier.frames.recv_received(), if reader_open && mailbox.is_none() => {
                let frame = match incoming {
                    Some(Ok(frame)) => frame,
                    Some(Err(error)) => {
                        deferred_error.get_or_insert(RuntimeError::Encrypted(error));
                        reader_open = false;
                        continue;
                    }
                    None => {
                        deferred_error.get_or_insert(RuntimeError::ReliablePathSessionClosed);
                        reader_open = false;
                        continue;
                    }
                };
                if deferred_error.is_some() {
                    continue;
                }
                if !defer_all {
                    match try_route_client_tcp_frame_during_write_for_session(
                        frame,
                        streams,
                        closed_streams,
                        datagrams,
                        runtime,
                        connection.path_instance_id,
                    )? {
                        ClientTcpWriteFrameRoute::Routed => {
                            routed_frames = routed_frames.saturating_add(1);
                            continue;
                        }
                        ClientTcpWriteFrameRoute::Barrier(frame) => {
                            #[cfg(feature = "lab-diagnostics")]
                            {
                                first_barrier_reason = Some(client_tcp_write_barrier_reason(
                                    &frame,
                                    streams,
                                ));
                            }
                            defer_all = true;
                            deferred_frames.push(ReceivedPathFrame::Frame(frame));
                        }
                        ClientTcpWriteFrameRoute::Mailbox { pending, stream_id, retires_attachment } => {
                            mailbox = Some((pending, stream_id, retires_attachment));
                        }
                    }
                } else if deferred_frames.len() < deferred_limit {
                    deferred_frames.push(frame);
                } else {
                    #[cfg(feature = "lab-diagnostics")]
                    lab_diagnostic(
                        "request_tcp_capacity_feedback_interlock",
                        format_args!(
                            "phase=overflow first_barrier_reason={} deferred_limit={} routed_frames={} overflow_frame_kind={}",
                            first_barrier_reason.unwrap_or("unknown"),
                            deferred_limit,
                            routed_frames,
                            match &frame { ReceivedPathFrame::Frame(frame) => frame.kind_name(), ReceivedPathFrame::Datagram(_) => "DGRAM_DATA" },
                        ),
                    );
                    // Continue draining so the peer can read the in-progress
                    // probe, then fail the carrier and let reliable reinjection own
                    // any product frames that could not remain ordered here.
                    deferred_error.get_or_insert(RuntimeError::Protocol(
                        "request TCP capacity feedback interlock overflowed",
                    ));
                    deferred_frames.clear();
                }
            }
        }
    }?;
    if let Some(error) = deferred_error {
        return Err(error);
    }
    #[cfg(feature = "lab-diagnostics")]
    if routed_frames > 0 || !deferred_frames.is_empty() {
        lab_diagnostic(
            "request_tcp_capacity_feedback_interlock",
            format_args!(
                "routed_frames={} deferred_frames={}",
                routed_frames,
                deferred_frames.len(),
            ),
        );
    }
    Ok((measurement, deferred_frames))
}

#[cfg(all(test, feature = "lab-diagnostics"))]
fn client_tcp_write_barrier_reason(frame: &Frame, streams: &ClientTcpPathStreams) -> &'static str {
    let stream_id = match frame {
        Frame::StreamMaxData { stream_id, .. }
        | Frame::StreamReset { stream_id, .. }
        | Frame::StreamData { stream_id, .. }
        | Frame::StreamAck { stream_id, .. }
        | Frame::StreamFeedbackProbe { stream_id, .. }
        | Frame::StreamFeedbackReceipt { stream_id, .. }
        | Frame::StreamRequalifyData { stream_id, .. }
        | Frame::StreamRequalifyAck { stream_id, .. }
        | Frame::StreamFin { stream_id, .. }
        | Frame::StreamDetach { stream_id } => Some(*stream_id),
        _ => None,
    };
    match stream_id {
        Some(stream_id) if streams.is_pending(&stream_id) => "pending_stream_open",
        Some(stream_id) if streams.contains_key(&stream_id) => "stream_delivery_backpressure",
        Some(_) => "retired_stream",
        None => "carrier_control",
    }
}

enum ClientTcpWriteFrameRoute {
    Routed,
    Barrier(Frame),
    Mailbox {
        pending: PendingMailboxFrame,
        stream_id: StreamId,
        retires_attachment: bool,
    },
}

fn try_route_client_tcp_frame_during_write_for_session(
    frame: ReceivedPathFrame,
    streams: &mut ClientTcpPathStreams,
    closed_streams: &mut RecentIdCache<StreamId>,
    datagrams: &mut ClientTcpDatagramState,
    runtime: &ClientTcpPathSessionRuntime,
    path_instance_id: crate::model::path::CarrierPathInstanceId,
) -> Result<ClientTcpWriteFrameRoute, RuntimeError> {
    let frame = match frame {
        ReceivedPathFrame::Datagram(data) => {
            datagrams.route_inbound(ReceivedPathFrame::Datagram(data))?;
            return Ok(ClientTcpWriteFrameRoute::Routed);
        }
        ReceivedPathFrame::Frame(frame) => frame,
    };
    if matches!(
        &frame,
        Frame::DatagramData { .. } | Frame::DatagramFeedback { .. } | Frame::DatagramClose { .. }
    ) {
        datagrams.route_inbound(ReceivedPathFrame::Frame(frame))?;
        return Ok(ClientTcpWriteFrameRoute::Routed);
    }
    if matches!(
        &frame,
        Frame::IpTunnelReady { .. } | Frame::IpPacket { .. } | Frame::IpTunnelClose { .. }
    ) {
        let packet_data = matches!(&frame, Frame::IpPacket { .. });
        let result = runtime
            .ip_tunnels
            .route(crate::runtime::tun_l3::ClientIpTunnelEvent {
                path: crate::model::path::RelayPathKey {
                    underlay: UnderlayProtocol::Tcp,
                    index: runtime.path_index,
                },
                path_instance_id,
                frame,
            });
        return match result {
            Ok(()) | Err(RuntimeError::SenderServiceBlocked) if packet_data => {
                Ok(ClientTcpWriteFrameRoute::Routed)
            }
            Ok(()) => Ok(ClientTcpWriteFrameRoute::Routed),
            Err(error) => Err(error),
        };
    }
    try_route_client_tcp_frame_during_write(frame, streams, closed_streams, datagrams)
}

fn try_route_client_tcp_frame_during_write(
    frame: Frame,
    streams: &mut ClientTcpPathStreams,
    closed_streams: &mut RecentIdCache<StreamId>,
    datagrams: &mut ClientTcpDatagramState,
) -> Result<ClientTcpWriteFrameRoute, RuntimeError> {
    if matches!(
        &frame,
        Frame::DatagramData { .. } | Frame::DatagramFeedback { .. } | Frame::DatagramClose { .. }
    ) {
        datagrams.route_inbound(ReceivedPathFrame::Frame(frame))?;
        return Ok(ClientTcpWriteFrameRoute::Routed);
    }
    let stream_id = match &frame {
        Frame::StreamMaxData { stream_id, .. }
        | Frame::StreamReset { stream_id, .. }
        | Frame::StreamData { stream_id, .. }
        | Frame::StreamAck { stream_id, .. }
        | Frame::StreamFeedbackProbe { stream_id, .. }
        | Frame::StreamFeedbackReceipt { stream_id, .. }
        | Frame::StreamRequalifyData { stream_id, .. }
        | Frame::StreamRequalifyAck { stream_id, .. }
        | Frame::StreamFin { stream_id, .. } => *stream_id,
        Frame::StreamDetach { stream_id } => {
            if streams.is_pending(stream_id) {
                return Ok(ClientTcpWriteFrameRoute::Barrier(Frame::StreamDetach {
                    stream_id: *stream_id,
                }));
            }
            streams.remove(stream_id);
            closed_streams.insert(*stream_id);
            return Ok(ClientTcpWriteFrameRoute::Routed);
        }
        _ => return Ok(ClientTcpWriteFrameRoute::Barrier(frame)),
    };
    if streams.is_pending(&stream_id) {
        return Ok(ClientTcpWriteFrameRoute::Barrier(frame));
    }
    let retires_attachment = client_tcp_inbound_frame_retires_attachment(&frame);
    let Some(state) = streams.get_mut(&stream_id) else {
        closed_streams.insert(stream_id);
        return Ok(ClientTcpWriteFrameRoute::Routed);
    };
    let send_result = state.frames.try_send(Ok(frame));
    match send_result {
        Ok(()) => {
            if retires_attachment {
                streams.remove(&stream_id);
                closed_streams.insert(stream_id);
            }
            Ok(ClientTcpWriteFrameRoute::Routed)
        }
        Err(mpsc::error::TrySendError::Full(Ok(frame))) => Ok(ClientTcpWriteFrameRoute::Mailbox {
            pending: PendingMailboxFrame::new(frame, state.frames.clone(), Ok),
            stream_id,
            retires_attachment,
        }),
        Err(mpsc::error::TrySendError::Closed(_)) => {
            streams.remove(&stream_id);
            closed_streams.insert(stream_id);
            Ok(ClientTcpWriteFrameRoute::Routed)
        }
        Err(mpsc::error::TrySendError::Full(Err(_))) => {
            unreachable!("client TCP interlock only routes successful frames")
        }
    }
}

async fn handle_connected_client_tcp_command(
    command: ReliablePathCommand,
    connection: &mut ClientTcpPathConnection,
    streams: &mut ClientTcpPathStreams,
    closed_streams: &mut RecentIdCache<StreamId>,
    datagrams: &mut ClientTcpDatagramState,
    runtime: &ClientTcpPathSessionRuntime,
    options: ClientTcpCommandOptions,
) -> Result<(), RuntimeError> {
    let ClientTcpCommandOptions {
        carrier_instance,
        stream_frame_queue,
        flush_after_frame,
    } = options;
    match command {
        ReliablePathCommand::PrepareConnection { response, .. } => {
            let _ = response.send(Ok(None));
            Ok(())
        }
        ReliablePathCommand::OpenStream {
            stream_id,
            terminal,
            initial,
            attempt_id,
            observed_carrier_instance,
            target,
            lane,
            initial_demand,
            return_plan,
            advertised_recv_max_offset,
            open_deadlines,
            session_commands,
            response,
        } => {
            let open_deadline =
                open_deadlines.for_carrier_instance(observed_carrier_instance, carrier_instance);
            let open = ClientTcpOpenStreamRequest {
                stream_id,
                terminal,
                initial,
                attempt_id,
                target,
                lane,
                initial_demand,
                return_plan,
                advertised_recv_max_offset,
                open_deadline,
                session_commands,
                response,
            };
            open_client_tcp_stream_on_connection(
                connection,
                open,
                streams,
                closed_streams,
                stream_frame_queue,
            )
            .await?;
            Ok(())
        }
        ReliablePathCommand::CancelTcpOpen {
            stream_id,
            attempt_id,
        } => {
            let Some(unanswered_initial) =
                remove_matching_client_tcp_open(streams, stream_id, attempt_id)
            else {
                return Ok(());
            };
            closed_streams.insert(stream_id);
            connection
                .carrier
                .writer
                .write_frame(&Frame::StreamDetach { stream_id })
                .await?;
            flush_open_retirements(connection, runtime.mux_limits, unanswered_initial).await
        }
        ReliablePathCommand::OpenDatagramAttachment {
            attachment_id,
            data_slots,
            frames,
            failure,
            open_deadline,
            response,
        } => {
            if response.is_closed() || open_deadline <= tokio::time::Instant::now() {
                let _ = response.send(Err(RuntimeError::PathOpenTimedOut));
                return Ok(());
            }
            if let Err(err) = datagrams.attach(
                attachment_id,
                data_slots,
                frames,
                failure,
                runtime.codec_limits.max_payload_bytes,
            ) {
                let _ = response.send(Err(err));
                return Ok(());
            }
            let evidence = runtime.attachment_evidence(connection);
            if response
                .send(Ok(ClientTcpOpenedDatagramAttachment {
                    path_instance_id: connection.path_instance_id,
                    path_snapshot: evidence.snapshot,
                }))
                .is_err()
            {
                datagrams.remove_attachment(attachment_id);
            }
            Ok(())
        }
        ReliablePathCommand::OpenDatagramFlow {
            attachment_id,
            flow_id,
            target,
            open_deadline,
            response,
        } => {
            if response.is_closed() || open_deadline <= tokio::time::Instant::now() {
                let _ = response.send(Err(RuntimeError::PathOpenTimedOut));
                return Ok(());
            }
            let should_write = match datagrams.validate_open_flow(attachment_id, flow_id, &target) {
                Ok(should_write) => should_write,
                Err(err) => {
                    let _ = response.send(Err(err));
                    return Ok(());
                }
            };
            if should_write {
                let frame = Frame::OpenDatagramFlow {
                    flow_id,
                    target: target.clone(),
                };
                // Keep validation -> OPEN publication -> route commitment one
                // actor transaction. Driving a failed older close here could
                // remove this attachment before commit_open_flow, resurrecting
                // a route without its consumer. No inbound work runs here.
                connection.carrier.writer.write_frame(&frame).await?;
                connection.carrier.writer.flush().await?;
                connection.path_proofs.record_sent_frame(&frame);
                datagrams.commit_open_flow(attachment_id, flow_id, target);
            }
            let _ = response.send(Ok(()));
            Ok(())
        }
        ReliablePathCommand::SendDatagramFrame {
            attachment_id,
            frame,
            write_deadline,
            expires_at,
            response,
        } => {
            if response.is_closed() || write_deadline <= tokio::time::Instant::now() {
                let _ = response.send(Err(RuntimeError::PathOpenTimedOut));
                return Ok(());
            }
            if let Err(err) = datagrams.validate_outbound(attachment_id, &frame) {
                let _ = response.send(Err(err));
                return Ok(());
            }
            let frame = match refresh_client_tcp_datagram_ttl(frame, expires_at) {
                Ok(frame) => frame,
                Err(err) => {
                    let _ = response.send(Err(err));
                    return Ok(());
                }
            };
            datagrams
                .drive_closes_until(async {
                    connection.carrier.writer.write_frame(&frame).await?;
                    connection.carrier.writer.flush().await
                })
                .await?;
            connection.path_proofs.record_sent_frame(&frame);
            if let Frame::DatagramClose { flow_id } = &frame {
                // Only successful native publication retires this route. Late
                // DATA/feedback then belongs to its closed-flow tombstone,
                // while sibling attachments keep their carrier and routes.
                datagrams.commit_close_flow(*flow_id);
            }
            let _ = response.send(Ok(()));
            Ok(())
        }
        ReliablePathCommand::CloseDatagramAttachment {
            attachment_id,
            response,
        } => {
            let flow_ids = datagrams.attachment_flow_ids(attachment_id);
            let wrote_close = !flow_ids.is_empty();
            datagrams
                .drive_closes_until(async {
                    for flow_id in flow_ids {
                        let frame = Frame::DatagramClose { flow_id };
                        connection.carrier.writer.write_frame(&frame).await?;
                        connection.path_proofs.record_sent_frame(&frame);
                    }
                    if wrote_close {
                        connection.carrier.writer.flush().await?;
                    }
                    Ok::<(), RuntimeError>(())
                })
                .await?;
            datagrams.remove_attachment(attachment_id);
            if let Some(response) = response {
                let _ = response.send(Ok(()));
            }
            Ok(())
        }
        ReliablePathCommand::SendFrame(frame)
            if reliable_path_frame_requires_capacity_command(&frame) =>
        {
            Err(RuntimeError::Protocol(
                "client TCP path received an untyped capacity frame",
            ))
        }
        ReliablePathCommand::SendServerDatagram { .. } => Err(RuntimeError::Protocol(
            "client TCP writer received a server datagram command",
        )),
        ReliablePathCommand::PreparedOriginal(_) => Err(RuntimeError::Protocol(
            "prepared Original requires the TCP writer claim transaction",
        )),
        ReliablePathCommand::SendFrame(frame) => {
            connection.carrier.writer.write_frame(&frame).await?;
            connection.path_proofs.record_sent_frame(&frame);
            if flush_after_frame {
                connection.carrier.writer.flush().await?;
            }
            Ok(())
        }
        #[cfg(test)]
        ReliablePathCommand::SendTcpCapacityProbe(_) => Err(RuntimeError::Protocol(
            "client TCP path received server capacity command",
        )),
        ReliablePathCommand::ResetAndCloseStream { stream_id, reason } => {
            let reset = Frame::StreamReset { stream_id, reason };
            connection.carrier.writer.write_frame(&reset).await?;
            connection.path_proofs.record_sent_frame(&reset);
            connection.carrier.writer.flush().await?;
            streams.remove(&stream_id);
            closed_streams.insert(stream_id);
            Ok(())
        }
        ReliablePathCommand::CloseStream(stream_id) => {
            streams.remove(&stream_id);
            closed_streams.insert(stream_id);
            Ok(())
        }
    }
}

fn refresh_client_tcp_datagram_ttl(
    frame: Frame,
    expires_at: Option<tokio::time::Instant>,
) -> Result<Frame, RuntimeError> {
    let (flow_id, datagram_id, payload) = match frame {
        Frame::DatagramData {
            flow_id,
            datagram_id,
            ttl_ms: _,
            payload,
        } => (flow_id, datagram_id, payload),
        frame => {
            if expires_at.is_some() {
                return Err(RuntimeError::Protocol(
                    "TCP datagram feedback carried a product deadline",
                ));
            }
            return Ok(frame);
        }
    };
    let expires_at = expires_at.ok_or(RuntimeError::Protocol(
        "TCP datagram data omitted its product deadline",
    ))?;
    let remaining = expires_at.saturating_duration_since(tokio::time::Instant::now());
    if remaining.is_zero() {
        return Err(RuntimeError::PathOpenTimedOut);
    }
    let ttl_ms = remaining.as_millis().max(1).min(u128::from(u32::MAX)) as u32;
    Ok(Frame::DatagramData {
        flow_id,
        datagram_id,
        ttl_ms,
        payload,
    })
}

#[cfg(test)]
#[path = "tests_writer.rs"]
mod tests;
