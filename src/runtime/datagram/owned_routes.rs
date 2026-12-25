//! One retained native route owner per configured member of one logical flow.
//!
//! This module is a staged dependency of the MPP edge actor. It creates no task:
//! the existing lane task polls openings, receivers and retained writers. A
//! packet waiter never owns these futures. The parent owns Product accounting,
//! candidate policy, feedback evidence and bounded downstream delivery.

use super::association::DatagramPathSend;
use super::owned_evidence::RouteEvidence;
use super::owned_payload::DatagramPayloadLease;
use super::policy::{DatagramLocalRefusal, DatagramPathSendError, datagram_remaining_ttl_ms};
use crate::model::path::{CarrierPathInstanceId, RelayPathKey};
use crate::protocol::{DatagramFlowId, Frame, TargetAddr, UnderlayProtocol};
use crate::runtime::error::RuntimeError;
use crate::runtime::path::quic::client::{
    ClientUdpDatagramStream, ClientUdpPathSessionHandle, ClientUdpPathSessionRuntime,
};
use crate::runtime::path::quic::io::{
    UdpPathSendStream, udp_path_try_write_datagram_frame,
    udp_path_try_write_datagram_frame_if_ready, udp_path_write_frame,
};
use crate::runtime::path::received::ReceivedPathFrame;
use crate::runtime::path::tcp::client::{
    ClientTcpDatagramAttachment, ClientTcpDatagramInboundOwner, ClientTcpDatagramWriteError,
};
use crate::runtime::path::{ClientPathContext, ClientSessionProductFlowLease, RelayPathLoadLease};
use crate::runtime::ready_queue::{ReadyKey, ReadyMembership, ReadyQueue};
use crate::scheduler::TrafficClass;
use crate::transport::quic::NativeDatagramAdmission;
use std::future::Future;
use std::pin::Pin;
use std::sync::{
    Arc,
    atomic::{AtomicBool, Ordering},
};
use std::task::{Context, Poll};
use tokio::time::Instant;

type Opening = Pin<Box<dyn Future<Output = Result<OpenedRoute, RuntimeError>> + Send>>;
type Writing =
    Pin<Box<dyn Future<Output = (NativeWriter, Result<(), DatagramPathSendError>, bool)> + Send>>;

#[allow(
    clippy::large_enum_variant,
    reason = "synchronous QUIC datagram completion avoids per-packet Box::pin and timer allocation"
)]
enum PendingRouteWrite {
    Ready(Option<(NativeWriter, Result<(), DatagramPathSendError>, bool)>),
    Future(Writing),
}

/// A capability for one association/flow/slot incarnation, not a Vec position.
#[derive(Clone)]
pub(super) struct OwnedRouteToken {
    owner: Arc<OwnerIdentity>,
    slot: Arc<AtomicBool>,
    key: RelayPathKey,
}

struct OwnerIdentity {
    closed: AtomicBool,
    payload_retired: AtomicBool,
    flow_id: DatagramFlowId,
}

impl OwnedRouteToken {
    pub(super) fn same_incarnation(&self, other: &Self) -> bool {
        Arc::ptr_eq(&self.owner, &other.owner) && Arc::ptr_eq(&self.slot, &other.slot)
    }
    pub(super) fn key(&self) -> RelayPathKey {
        self.key
    }
    pub(super) fn flow_id(&self) -> DatagramFlowId {
        self.owner.flow_id
    }
    pub(super) fn is_retired(&self) -> bool {
        self.owner.closed.load(Ordering::Acquire) || self.slot.load(Ordering::Acquire)
    }
}

/// Source identity is fixed when native ownership is accepted. QUIC request
/// identity is the exact slot token, in addition to its physical instance.
#[derive(Clone)]
pub(super) struct OwnedRouteSource {
    pub(super) token: OwnedRouteToken,
    pub(super) instance: CarrierPathInstanceId,
    #[allow(
        dead_code,
        reason = "preserve the exact TCP attachment provenance alongside the common slot and physical instance"
    )]
    pub(super) tcp_attachment_id: Option<u64>,
    // The captured native session handle, paired with instance above. Parent
    // error settlement must never reread a replacement by configured index.
    pub(super) quic_owner: Option<ClientUdpPathSessionHandle>,
    pub(super) evidence: Option<Arc<RouteEvidence>>,
}

pub(super) enum OwnedRouteEvent {
    Opened {
        source: OwnedRouteSource,
    },
    OpenFailed {
        token: OwnedRouteToken,
        error: RuntimeError,
    },
    Frame {
        source: OwnedRouteSource,
        frame: Result<ReceivedPathFrame, RuntimeError>,
        #[allow(
            dead_code,
            reason = "preserve the reader-supplied timestamp sidecar; DATA deadline authority remains its decoded envelope"
        )]
        received_at: Instant,
    },
    WriteFinished {
        source: OwnedRouteSource,
        kind: OwnedWriteKind,
        result: Result<(), DatagramPathSendError>,
        /// Reliable QUIC OPEN/control may have partially framed before error.
        /// Payload can be definite-no-emission while this writer is unusable.
        writer_retired: bool,
    },
    Settled {
        token: OwnedRouteToken,
    },
    SessionClosed(RuntimeError),
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum OwnedWriteKind {
    Payload(crate::protocol::DatagramId),
    Bind,
    Control,
}

pub(super) enum OwnedRouteWrite {
    Bind {
        flow_id: DatagramFlowId,
        target: TargetAddr,
        deadline: Instant,
    },
    Payload {
        send: DatagramPathSend,
        custody: Arc<DatagramPayloadLease>,
    },
    Control {
        frame: Frame,
        deadline: Instant,
    },
}

enum NativeWriteWork {
    Bind {
        flow_id: DatagramFlowId,
        target: TargetAddr,
        deadline: Instant,
    },
    Payload(DatagramPathSend, Arc<DatagramPayloadLease>),
    Control {
        frame: Frame,
        deadline: Instant,
    },
}

pub(super) enum StartOwnedRouteWriteError {
    /// Intact caller custody; no native operation or possible emission started.
    Busy(OwnedRouteWrite),
    Retired(
        #[allow(
            dead_code,
            reason = "intact caller custody must survive refusal until the caller consumes or drops the error"
        )]
        OwnedRouteWrite,
    ),
    Invalid(
        #[allow(
            dead_code,
            reason = "intact caller custody must survive refusal until the caller consumes or drops the error"
        )]
        OwnedRouteWrite,
        RuntimeError,
    ),
}

struct RouteRow {
    token: OwnedRouteToken,
    ready: ReadyMembership<(u8, usize)>,
    // No direct receivers/writers exist until this owned operation finishes.
    opening: Option<Opening>,
    settling: Option<Pin<Box<dyn Future<Output = ()> + Send>>>,
    source: Option<OwnedRouteSource>,
    // Declaration order is cancellation order: close the reader and every
    // native writer before releasing the already-reserved exact member lease.
    reader: Option<NativeReader>,
    writing: Option<PendingRouteWrite>,
    writer: Option<NativeWriter>,
    write_custody: Option<Arc<DatagramPayloadLease>>,
    write_kind: Option<OwnedWriteKind>,
    lease: Option<RelayPathLoadLease>,
    // A failed incarnation cannot silently reacquire. The parent must consume
    // its result and retire it before another logical request can open anew.
    failed: bool,
    settlement_started: bool,
    prefer_write: bool,
}

struct OpenedRoute {
    reader: NativeReader,
    writer: NativeWriter,
    lease: RelayPathLoadLease,
    instance: CarrierPathInstanceId,
    tcp_attachment_id: Option<u64>,
    quic_owner: Option<ClientUdpPathSessionHandle>,
    evidence: Arc<RouteEvidence>,
}

enum NativeReader {
    Tcp(ClientTcpDatagramInboundOwner),
    Quic(crate::runtime::path::received::PathFrameReceiver<RuntimeError>),
    #[cfg(test)]
    Test(tokio::sync::mpsc::Receiver<Result<Frame, RuntimeError>>),
    #[cfg(test)]
    TestIdle(Arc<std::sync::atomic::AtomicUsize>),
}

impl NativeReader {
    fn poll_frame(
        &mut self,
        cx: &mut Context<'_>,
    ) -> Poll<(Result<ReceivedPathFrame, RuntimeError>, Instant)> {
        match self {
            Self::Tcp(input) => match input.poll_frame(cx) {
                Poll::Ready(Ok(input)) => Poll::Ready((Ok(input.frame), input.received_at)),
                Poll::Ready(Err(error)) => Poll::Ready((Err(error), Instant::now())),
                Poll::Pending => Poll::Pending,
            },
            Self::Quic(input) => input.poll_recv_received(cx).map(|frame| {
                (
                    frame.unwrap_or(Err(RuntimeError::ReliablePathSessionClosed)),
                    Instant::now(),
                )
            }),
            #[cfg(test)]
            Self::Test(input) => Self::poll_quic_input(input, cx),
            #[cfg(test)]
            Self::TestIdle(polls) => {
                polls.fetch_add(1, Ordering::Relaxed);
                Poll::Pending
            }
        }
    }

    #[cfg(test)]
    fn poll_quic_input(
        input: &mut tokio::sync::mpsc::Receiver<Result<Frame, RuntimeError>>,
        cx: &mut Context<'_>,
    ) -> Poll<(Result<ReceivedPathFrame, RuntimeError>, Instant)> {
        input.poll_recv(cx).map(|frame| {
            let frame = frame
                .unwrap_or(Err(RuntimeError::ReliablePathSessionClosed))
                .map(|frame| {
                    let decoded_at =
                        matches!(&frame, Frame::DatagramData { .. }).then(Instant::now);
                    ReceivedPathFrame::decoded_at(frame, decoded_at)
                });
            (frame, Instant::now())
        })
    }
}

struct NativeWriter {
    native: NativeWriterKind,
    // Exactly one fixed logical flow per production MPP edge lane. This is
    // committed only after that same writer completed its OPEN operation.
    opened_flow: bool,
    evidence: Option<Arc<RouteEvidence>>,
}

#[allow(
    clippy::large_enum_variant,
    reason = "keep one owned writer inline; boxing would add allocation and alter the measured route hot path"
)]
enum NativeWriterKind {
    Tcp(ClientTcpDatagramAttachment),
    Quic {
        send: UdpPathSendStream,
        runtime: ClientUdpPathSessionRuntime,
    },
    #[cfg(test)]
    Test {
        release: Option<tokio::sync::oneshot::Receiver<()>>,
        dropped: Arc<std::sync::atomic::AtomicUsize>,
        custody_at_drop: Option<(std::sync::Weak<DatagramPayloadLease>, Arc<AtomicBool>)>,
    },
}

impl NativeWriter {
    fn can_write_payload_sync(&self) -> bool {
        self.opened_flow
            && matches!(
                &self.native,
                NativeWriterKind::Quic { send, .. } if send.datagrams_negotiated_ready()
            )
    }

    fn write_payload_sync(
        &mut self,
        send: DatagramPathSend,
        custody: &DatagramPayloadLease,
    ) -> Result<(), DatagramPathSendError> {
        let key = (send.flow_id, send.datagram_id);
        let sample = send.allow_rtt_sample;
        let result = self.payload_sync_inner(send, custody);
        if let Some(evidence) = &self.evidence {
            evidence.settled(key.0, key.1, &result, sample);
        }
        result
    }

    fn payload_sync_inner(
        &mut self,
        send: DatagramPathSend,
        custody: &DatagramPayloadLease,
    ) -> Result<(), DatagramPathSendError> {
        let now = Instant::now();
        if !custody.is_interested() || send.product_deadline <= now || send.setup_deadline <= now {
            return Err(DatagramPathSendError::Timeout);
        }
        let ttl_ms = datagram_remaining_ttl_ms(send.product_deadline);
        if ttl_ms == 0 || !custody.is_interested() {
            return Err(DatagramPathSendError::Timeout);
        }
        if let Some(evidence) = &self.evidence {
            evidence.started(send.flow_id, send.datagram_id, send.payload.len(), ttl_ms);
        }
        let frame = Frame::DatagramData {
            flow_id: send.flow_id,
            datagram_id: send.datagram_id,
            ttl_ms,
            payload: send.payload,
        };
        let NativeWriterKind::Quic {
            send: writer,
            runtime,
        } = &mut self.native
        else {
            unreachable!("can_write_payload_sync verified negotiated QUIC writer");
        };
        let outcome = udp_path_try_write_datagram_frame_if_ready(
            writer,
            &frame,
            runtime.codec_limits,
            send.product_deadline,
        )
        .expect("negotiated QUIC writer supports synchronous datagram send")
        .map_err(DatagramPathSendError::runtime)?;
        map_native_datagram_admission(outcome)
    }

    async fn write(
        mut self,
        work: NativeWriteWork,
    ) -> (Self, Result<(), DatagramPathSendError>, bool) {
        let mut reusable = true;
        let result = match work {
            NativeWriteWork::Bind {
                flow_id,
                target,
                deadline,
            } => self.bind(flow_id, target, deadline, &mut reusable).await,
            NativeWriteWork::Payload(send, custody) => {
                let key = (send.flow_id, send.datagram_id);
                let sample = send.allow_rtt_sample;
                let result = self.payload(send, &custody, &mut reusable).await;
                if let Some(evidence) = &self.evidence {
                    evidence.settled(key.0, key.1, &result, sample);
                }
                result
            }
            NativeWriteWork::Control { frame, deadline } => {
                self.control(frame, deadline, &mut reusable).await
            }
        };
        (self, result, reusable)
    }

    async fn control(
        &mut self,
        frame: Frame,
        deadline: Instant,
        reusable: &mut bool,
    ) -> Result<(), DatagramPathSendError> {
        if deadline <= Instant::now() {
            return Err(DatagramPathSendError::Timeout);
        }
        match &mut self.native {
            NativeWriterKind::Tcp(attachment) => attachment
                .send_frame_with_outcome(frame, deadline, None)
                .await
                .map_err(map_tcp_write_error),
            NativeWriterKind::Quic { send, runtime } => {
                // A cancelled/failed ordered frame can leave its record prefix
                // in native custody. Only a successful complete write restores
                // reuse; this is separate from DATAGRAM payload emission.
                *reusable = false;
                tokio::time::timeout_at(
                    deadline,
                    udp_path_write_frame(send, &frame, runtime.codec_limits),
                )
                .await
                .map_err(|_| DatagramPathSendError::Timeout)?
                .map_err(DatagramPathSendError::runtime)?;
                *reusable = true;
                Ok(())
            }
            #[cfg(test)]
            NativeWriterKind::Test { release, .. } => {
                if let Some(release) = release.take() {
                    let _ = release.await;
                }
                Ok(())
            }
        }
    }

    async fn bind(
        &mut self,
        flow_id: DatagramFlowId,
        target: TargetAddr,
        deadline: Instant,
        reusable: &mut bool,
    ) -> Result<(), DatagramPathSendError> {
        if deadline <= Instant::now() {
            return Err(DatagramPathSendError::Timeout);
        }
        if !self.opened_flow {
            match &mut self.native {
                NativeWriterKind::Tcp(attachment) => attachment
                    .open_flow(flow_id, target.clone(), deadline)
                    .await
                    .map_err(DatagramPathSendError::runtime)?,
                NativeWriterKind::Quic {
                    send: writer,
                    runtime,
                } => {
                    *reusable = false;
                    tokio::time::timeout_at(
                        deadline,
                        udp_path_write_frame(
                            writer,
                            &Frame::OpenDatagramFlow {
                                flow_id,
                                target: target.clone(),
                            },
                            runtime.codec_limits,
                        ),
                    )
                    .await
                    .map_err(|_| DatagramPathSendError::Timeout)?
                    .map_err(DatagramPathSendError::runtime)?;
                    *reusable = true;
                }
                #[cfg(test)]
                NativeWriterKind::Test { release, .. } => {
                    if let Some(release) = release.take() {
                        let _ = release.await;
                    }
                }
            }
            self.opened_flow = true;
            if let Some(evidence) = &self.evidence {
                evidence.mark_bound();
            }
        }
        Ok(())
    }

    async fn payload(
        &mut self,
        send: DatagramPathSend,
        custody: &DatagramPayloadLease,
        reusable: &mut bool,
    ) -> Result<(), DatagramPathSendError> {
        if !custody.is_interested()
            || send.product_deadline <= Instant::now()
            || send.setup_deadline <= Instant::now()
        {
            return Err(DatagramPathSendError::Timeout);
        }
        self.bind(
            send.flow_id,
            send.target.clone(),
            send.setup_deadline,
            reusable,
        )
        .await?;
        let ttl_ms = datagram_remaining_ttl_ms(send.product_deadline);
        if ttl_ms == 0 || !custody.is_interested() {
            return Err(DatagramPathSendError::Timeout);
        }
        if let Some(evidence) = &self.evidence {
            evidence.started(send.flow_id, send.datagram_id, send.payload.len(), ttl_ms);
        }
        let frame = Frame::DatagramData {
            flow_id: send.flow_id,
            datagram_id: send.datagram_id,
            ttl_ms,
            payload: send.payload,
        };
        match &mut self.native {
            NativeWriterKind::Tcp(attachment) => attachment
                .send_frame_with_outcome(frame, send.setup_deadline, Some(send.product_deadline))
                .await
                .map_err(map_tcp_write_error),
            NativeWriterKind::Quic {
                send: writer,
                runtime,
            } => {
                let outcome = match udp_path_try_write_datagram_frame_if_ready(
                    writer,
                    &frame,
                    runtime.codec_limits,
                    send.product_deadline,
                ) {
                    Some(result) => result.map_err(DatagramPathSendError::runtime)?,
                    None => tokio::time::timeout_at(
                        send.setup_deadline,
                        udp_path_try_write_datagram_frame(
                            writer,
                            &frame,
                            runtime.codec_limits,
                            send.product_deadline,
                        ),
                    )
                    .await
                    .map_err(|_| DatagramPathSendError::Timeout)?
                    .map_err(DatagramPathSendError::runtime)?,
                };
                map_native_datagram_admission(outcome)
            }
            #[cfg(test)]
            NativeWriterKind::Test { release, .. } => {
                if let Some(release) = release.take() {
                    let _ = release.await;
                }
                Ok(())
            }
        }
    }
}

#[cfg(test)]
impl Drop for NativeWriterKind {
    fn drop(&mut self) {
        if let Self::Test {
            dropped,
            custody_at_drop,
            ..
        } = self
        {
            dropped.fetch_add(1, Ordering::AcqRel);
            if let Some((custody, observed)) = custody_at_drop {
                observed.store(custody.upgrade().is_some(), Ordering::Release);
            }
        }
    }
}

fn map_native_datagram_admission(
    outcome: NativeDatagramAdmission,
) -> Result<(), DatagramPathSendError> {
    match outcome {
        NativeDatagramAdmission::Admitted => Ok(()),
        NativeDatagramAdmission::Blocked => Err(DatagramPathSendError::NotAdmitted(
            DatagramLocalRefusal::QueuePressure,
        )),
        NativeDatagramAdmission::QueueTooSmall => Err(DatagramPathSendError::NotAdmitted(
            DatagramLocalRefusal::QueueTooSmall,
        )),
        NativeDatagramAdmission::TooLarge => Err(DatagramPathSendError::NotAdmitted(
            DatagramLocalRefusal::PacketTooLarge,
        )),
        NativeDatagramAdmission::Expired => Err(DatagramPathSendError::Timeout),
    }
}

fn map_tcp_write_error(error: ClientTcpDatagramWriteError) -> DatagramPathSendError {
    match error {
        ClientTcpDatagramWriteError::EmissionUncertain(error) => {
            DatagramPathSendError::EmissionUncertain(error)
        }
        ClientTcpDatagramWriteError::NotAdmitted(RuntimeError::PathOpenTimedOut) => {
            DatagramPathSendError::Timeout
        }
        ClientTcpDatagramWriteError::NotAdmitted(error) => DatagramPathSendError::runtime(error),
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum RouteScanPhase {
    Enter,
    Settling,
    Opening,
    First,
    Second,
    Next,
}
struct RouteScan {
    ready: Arc<ReadyKey<(u8, usize)>>,
    phase: RouteScanPhase,
    first_is_writer: bool,
}

pub(super) struct OwnedDatagramRoutes {
    context: ClientPathContext,
    owner: Arc<OwnerIdentity>,
    target: TargetAddr,
    // Only demanded configured members allocate a row. The immutable context
    // validates membership; no per-flow copy of the entire inventory is made.
    rows: std::collections::BTreeMap<(u8, usize), RouteRow>,
    cursor: Option<(u8, usize)>,
    reply_slot_busy: bool,
    scan: Option<RouteScan>,
    ready: Arc<ReadyQueue<(u8, usize)>>,
    resume_readers: Option<Option<(u8, usize)>>,
    // The ALREADY admitted logical flow lease, moved here rather than reserving
    // an additional flow. Drop/retire clears native rows before this field.
    _flow_lease: Option<ClientSessionProductFlowLease>,
}

impl OwnedDatagramRoutes {
    pub(super) fn new(
        context: ClientPathContext,
        flow_id: DatagramFlowId,
        target: TargetAddr,
        flow_lease: ClientSessionProductFlowLease,
    ) -> Result<Self, RuntimeError> {
        context.ensure_session_active()?;
        Ok(Self {
            context,
            owner: Arc::new(OwnerIdentity {
                closed: AtomicBool::new(false),
                payload_retired: AtomicBool::new(false),
                flow_id,
            }),
            target,
            rows: std::collections::BTreeMap::new(),
            cursor: None,
            reply_slot_busy: false,
            scan: None,
            ready: Arc::new(ReadyQueue::default()),
            resume_readers: None,
            _flow_lease: Some(flow_lease),
        })
    }

    fn position(&self, key: RelayPathKey) -> Option<(u8, usize)> {
        match key.underlay {
            UnderlayProtocol::Tcp => self
                .context
                .tcp_paths
                .get(key.index)
                .map(|_| (0, key.index)),
            UnderlayProtocol::Udp => self
                .context
                .udp_paths
                .get(key.index)
                .map(|_| (1, key.index)),
        }
    }
    pub(super) fn is_current(&self, token: &OwnedRouteToken) -> bool {
        !token.is_retired()
            && Arc::ptr_eq(&self.owner, &token.owner)
            && self
                .position(token.key)
                .and_then(|position| self.rows.get(&position))
                .is_some_and(|row| Arc::ptr_eq(&row.token.slot, &token.slot))
    }

    /// The returned token is only receipt interest. Dropping it cannot cancel
    /// the operation in rows. Repeated demand inherits the ORIGINAL deadline.
    pub(super) fn ensure_open(
        &mut self,
        key: RelayPathKey,
        deadline: Instant,
        payload_bytes: usize,
    ) -> Result<OwnedRouteToken, RuntimeError> {
        self.context.ensure_session_active()?;
        if self.owner.closed.load(Ordering::Acquire) {
            return Err(RuntimeError::ReliablePathRetired);
        }
        let position = self.position(key).ok_or(RuntimeError::NoDatagramPath)?;
        if let Some(row) = self.rows.get(&position) {
            return Ok(row.token.clone());
        }
        if deadline <= Instant::now() {
            return Err(RuntimeError::PathOpenTimedOut);
        }
        if key.underlay == UnderlayProtocol::Tcp {
            let eta = self
                .context
                .reliable_relay_path_eta_ms(key, TrafficClass::RealtimeDatagram, payload_bytes)
                .unwrap_or(f64::INFINITY);
            if eta
                > deadline
                    .saturating_duration_since(Instant::now())
                    .as_secs_f64()
                    * 1000.0
            {
                return Err(RuntimeError::PathOpenTimedOut);
            }
        }
        let lease = self
            .context
            .reserve_relay_path_load(key, TrafficClass::RealtimeDatagram)
            .ok_or(RuntimeError::NoDatagramPath)?;
        let context = self.context.clone();
        let token = OwnedRouteToken {
            owner: self.owner.clone(),
            slot: Arc::new(AtomicBool::new(false)),
            key,
        };
        self.reset_scan();
        self.rows.insert(
            position,
            RouteRow {
                token: token.clone(),
                ready: self.ready.insert(position),
                opening: Some(Box::pin(open_native_route(context, key, deadline, lease))),
                settling: None,
                source: None,
                reader: None,
                writing: None,
                writer: None,
                write_custody: None,
                write_kind: None,
                lease: None,
                failed: false,
                settlement_started: false,
                prefer_write: false,
            },
        );
        Ok(token)
    }

    #[allow(
        clippy::result_large_err,
        reason = "refusal returns intact request custody without allocating a separate error box"
    )]
    pub(super) fn start_write(
        &mut self,
        token: &OwnedRouteToken,
        work: OwnedRouteWrite,
    ) -> Result<(), StartOwnedRouteWriteError> {
        if !self.is_current(token) {
            return Err(StartOwnedRouteWriteError::Retired(work));
        }
        if let OwnedRouteWrite::Bind {
            flow_id, target, ..
        } = &work
            && (self.owner.payload_retired.load(Ordering::Acquire)
                || *flow_id != self.owner.flow_id
                || *target != self.target)
        {
            return Err(StartOwnedRouteWriteError::Retired(work));
        }
        if let OwnedRouteWrite::Payload { send, custody } = &work {
            if self.owner.payload_retired.load(Ordering::Acquire) {
                return Err(StartOwnedRouteWriteError::Retired(work));
            }
            if !custody.covers(send.flow_id, send.datagram_id, send.payload.len()) {
                return Err(StartOwnedRouteWriteError::Invalid(
                    work,
                    RuntimeError::Protocol("datagram writer custody does not match identity"),
                ));
            }
            if send.flow_id != self.owner.flow_id || send.target != self.target {
                return Err(StartOwnedRouteWriteError::Invalid(
                    work,
                    RuntimeError::Protocol("datagram owner flow/target changed"),
                ));
            }
            if send.payload.len() > self.context.mux_limits.max_payload_bytes {
                let error =
                    RuntimeError::Datagram(crate::mux::datagram::DatagramError::PayloadTooLarge {
                        actual: send.payload.len(),
                        limit: self.context.mux_limits.max_payload_bytes,
                    });
                return Err(StartOwnedRouteWriteError::Invalid(work, error));
            }
        }
        if let OwnedRouteWrite::Control { frame, .. } = &work {
            let valid = match frame {
                Frame::DatagramFeedback { flow_id, .. } | Frame::DatagramClose { flow_id } => {
                    *flow_id == self.owner.flow_id
                }
                Frame::Pong { .. } => true,
                _ => false,
            };
            if !valid {
                return Err(StartOwnedRouteWriteError::Invalid(
                    work,
                    RuntimeError::Protocol("foreign or non-control datagram owner write"),
                ));
            }
        }
        let position = self.position(token.key).expect("validated configured slot");
        let row = self.rows.get_mut(&position).expect("validated row");
        if row.failed {
            return Err(StartOwnedRouteWriteError::Retired(work));
        }
        let Some(mut writer) = row.writer.take() else {
            return Err(StartOwnedRouteWriteError::Busy(work));
        };
        row.write_kind = Some(match &work {
            OwnedRouteWrite::Bind { .. } => OwnedWriteKind::Bind,
            OwnedRouteWrite::Payload { send, .. } => OwnedWriteKind::Payload(send.datagram_id),
            OwnedRouteWrite::Control { .. } => OwnedWriteKind::Control,
        });
        row.writing = match work {
            OwnedRouteWrite::Payload { send, custody } if writer.can_write_payload_sync() => {
                let result = writer.write_payload_sync(send, &custody);
                row.write_custody = Some(custody);
                Some(PendingRouteWrite::Ready(Some((writer, result, true))))
            }
            other => {
                let work = match other {
                    OwnedRouteWrite::Bind {
                        flow_id,
                        target,
                        deadline,
                    } => NativeWriteWork::Bind {
                        flow_id,
                        target,
                        deadline,
                    },
                    OwnedRouteWrite::Payload { send, custody } => {
                        row.write_custody = Some(custody.clone());
                        NativeWriteWork::Payload(send, custody)
                    }
                    OwnedRouteWrite::Control { frame, deadline } => {
                        NativeWriteWork::Control { frame, deadline }
                    }
                };
                Some(PendingRouteWrite::Future(Box::pin(writer.write(work))))
            }
        };
        row.ready.schedule();
        self.reset_scan();
        Ok(())
    }

    fn reset_scan(&mut self) {
        if let Some(scan) = self.scan.take() {
            scan.ready.schedule();
        }
    }
    /// Each ready row is selected once, and every native phase retains its
    /// continuation across budget yields. A child wake republishes only that
    /// exact row; no full-inventory rescan or synthetic idle wake is needed.
    fn poll_event_owned(&mut self, cx: &mut Context<'_>) -> Poll<OwnedRouteEvent> {
        if self.owner.closed.load(Ordering::Acquire) {
            return Poll::Pending;
        }
        if let Err(error) = self.context.ensure_session_active() {
            self.retire_all_owned();
            return Poll::Ready(OwnedRouteEvent::SessionClosed(error));
        }
        self.ready.register(cx.waker());
        loop {
            if self.scan.is_none() {
                // Reader unpause is a finite metadata pass, interleaved with
                // ready native work and continued across cooperative yields.
                if let Some(after) = self.resume_readers {
                    let budget = match tokio::task::coop::poll_proceed(cx) {
                        Poll::Ready(b) => b,
                        Poll::Pending => {
                            cx.waker().wake_by_ref();
                            return Poll::Pending;
                        }
                    };
                    budget.made_progress();
                    // A monotonic walk cannot let newly inserted members spend
                    // an old suffix's finite count. Keys below the cursor are
                    // new rows that already published their own readiness;
                    // original paused rows above it remain discoverable.
                    use std::ops::Bound::{Excluded, Unbounded};
                    let position = match after {
                        None => self.rows.first_key_value().map(|(key, _)| *key),
                        Some(key) => self
                            .rows
                            .range((Excluded(key), Unbounded))
                            .next()
                            .map(|(key, _)| *key),
                    };
                    self.resume_readers = position.map(Some);
                    if let Some(position) = position
                        && let Some(row) = self.rows.get(&position)
                    {
                        row.ready.schedule();
                    }
                }
                let Some(ready) = self.ready.pop() else {
                    if self.resume_readers.is_some() {
                        continue;
                    }
                    return Poll::Pending;
                };
                self.scan = Some(RouteScan {
                    ready,
                    phase: RouteScanPhase::Enter,
                    first_is_writer: false,
                });
            }
            let mut scan = self.scan.take().expect("selected ready row");
            let position = scan.ready.key();
            if scan.phase == RouteScanPhase::Next {
                continue;
            }
            if scan.phase == RouteScanPhase::Enter {
                let budget = match tokio::task::coop::poll_proceed(cx) {
                    Poll::Ready(b) => b,
                    Poll::Pending => {
                        self.scan = Some(scan);
                        cx.waker().wake_by_ref();
                        return Poll::Pending;
                    }
                };
                budget.made_progress();
                let Some(row) = self
                    .rows
                    .get(&position)
                    .filter(|row| row.ready.matches(&scan.ready))
                else {
                    continue;
                };
                scan.first_is_writer = row.prefer_write;
                scan.phase = RouteScanPhase::Settling;
                self.cursor = Some(position);
            }
            let Some(row) = self
                .rows
                .get_mut(&position)
                .filter(|row| row.ready.matches(&scan.ready))
            else {
                continue;
            };
            let child_waker = std::task::Waker::from(row.ready.handle().clone());
            let mut child_cx = Context::from_waker(&child_waker);
            match scan.phase {
                RouteScanPhase::Settling => {
                    if let Some(settling) = &mut row.settling {
                        let budget = match tokio::task::coop::poll_proceed(cx) {
                            Poll::Ready(budget) => budget,
                            Poll::Pending => {
                                self.scan = Some(scan);
                                cx.waker().wake_by_ref();
                                return Poll::Pending;
                            }
                        };
                        budget.made_progress();
                        if settling.as_mut().poll(&mut child_cx).is_ready() {
                            row.settling = None;
                            row.ready.schedule();
                            return Poll::Ready(OwnedRouteEvent::Settled {
                                token: row.token.clone(),
                            });
                        }
                        // A child may itself hit Tokio's zero-budget boundary
                        // before registering its real resource waker. Resume
                        // that same phase once with replenished budget.
                        if !tokio::task::coop::has_budget_remaining() {
                            self.scan = Some(scan);
                            cx.waker().wake_by_ref();
                            return Poll::Pending;
                        }
                    }
                    scan.phase = RouteScanPhase::Opening;
                }
                RouteScanPhase::Opening => {
                    if let Some(opening) = &mut row.opening {
                        let budget = match tokio::task::coop::poll_proceed(cx) {
                            Poll::Ready(budget) => budget,
                            Poll::Pending => {
                                self.scan = Some(scan);
                                cx.waker().wake_by_ref();
                                return Poll::Pending;
                            }
                        };
                        budget.made_progress();
                        if let Poll::Ready(result) = opening.as_mut().poll(&mut child_cx) {
                            row.opening = None;
                            row.ready.schedule();
                            return Poll::Ready(match result {
                                Ok(opened) => {
                                    let source = OwnedRouteSource {
                                        token: row.token.clone(),
                                        instance: opened.instance,
                                        tcp_attachment_id: opened.tcp_attachment_id,
                                        quic_owner: opened.quic_owner,
                                        evidence: Some(opened.evidence),
                                    };
                                    row.source = Some(source.clone());
                                    row.reader = Some(opened.reader);
                                    row.writer = Some(opened.writer);
                                    row.lease = Some(opened.lease);
                                    OwnedRouteEvent::Opened { source }
                                }
                                Err(error) => {
                                    row.failed = true;
                                    OwnedRouteEvent::OpenFailed {
                                        token: row.token.clone(),
                                        error,
                                    }
                                }
                            });
                        }
                        if !tokio::task::coop::has_budget_remaining() {
                            self.scan = Some(scan);
                            cx.waker().wake_by_ref();
                            return Poll::Pending;
                        }
                        scan.phase = RouteScanPhase::Next;
                    } else {
                        scan.phase = RouteScanPhase::First;
                    }
                }
                RouteScanPhase::First | RouteScanPhase::Second => {
                    let writer_turn = if scan.phase == RouteScanPhase::First {
                        scan.first_is_writer
                    } else {
                        !scan.first_is_writer
                    };
                    if writer_turn {
                        if let Some(writing) = &mut row.writing {
                            let budget = match tokio::task::coop::poll_proceed(cx) {
                                Poll::Ready(budget) => budget,
                                Poll::Pending => {
                                    self.scan = Some(scan);
                                    cx.waker().wake_by_ref();
                                    return Poll::Pending;
                                }
                            };
                            budget.made_progress();
                            row.prefer_write = false;
                            let poll_result = match writing {
                                PendingRouteWrite::Ready(ready) => {
                                    Poll::Ready(ready.take().expect("ready route write result"))
                                }
                                PendingRouteWrite::Future(future) => {
                                    future.as_mut().poll(&mut child_cx)
                                }
                            };
                            if let Poll::Ready((writer, result, reusable)) = poll_result {
                                row.writing = None;
                                let reusable = reusable && !row.failed;
                                if reusable {
                                    row.writer = Some(writer);
                                } else {
                                    row.reader = None;
                                    drop(writer);
                                    row.failed = true;
                                }
                                drop(row.write_custody.take());
                                let kind = row.write_kind.take().expect("owned write kind");
                                let source =
                                    row.source.as_ref().expect("established source").clone();
                                row.ready.schedule();
                                return Poll::Ready(OwnedRouteEvent::WriteFinished {
                                    source,
                                    kind,
                                    result,
                                    writer_retired: !reusable,
                                });
                            }
                            if !tokio::task::coop::has_budget_remaining() {
                                self.scan = Some(scan);
                                cx.waker().wake_by_ref();
                                return Poll::Pending;
                            }
                        }
                    } else if (!self.reply_slot_busy || row.writer.is_some())
                        && let Some(reader) = &mut row.reader
                    {
                        let budget = match tokio::task::coop::poll_proceed(cx) {
                            Poll::Ready(budget) => budget,
                            Poll::Pending => {
                                self.scan = Some(scan);
                                cx.waker().wake_by_ref();
                                return Poll::Pending;
                            }
                        };
                        budget.made_progress();
                        row.prefer_write = true;
                        if let Poll::Ready((frame, received_at)) = reader.poll_frame(&mut child_cx)
                        {
                            let source = row.source.as_ref().expect("established source").clone();
                            if frame.is_err() {
                                row.reader = None;
                            }
                            row.ready.schedule();
                            return Poll::Ready(OwnedRouteEvent::Frame {
                                source,
                                frame,
                                received_at,
                            });
                        }
                        if !tokio::task::coop::has_budget_remaining() {
                            self.scan = Some(scan);
                            cx.waker().wake_by_ref();
                            return Poll::Pending;
                        }
                    }
                    scan.phase = if scan.phase == RouteScanPhase::First {
                        RouteScanPhase::Second
                    } else {
                        RouteScanPhase::Next
                    };
                }
                RouteScanPhase::Enter | RouteScanPhase::Next => unreachable!(),
            }
            self.scan = Some(scan);
        }
    }

    pub(super) async fn next_event(&mut self) -> OwnedRouteEvent {
        let retirement = self.context.session_retirement();
        let domain = self.context.execution_domain();
        // Fair asynchronous domain admission covers each finite poll, not the
        // await lifetime. Cancelling this borrowing waiter does not own/drop
        // any operation stored in self.rows.
        domain
            .wrap(async {
                tokio::select! {
                    biased;
                    reason = retirement.wait() => {
                        self.retire_all_owned();
                        OwnedRouteEvent::SessionClosed(RuntimeError::RemoteClosed(reason))
                    }
                    event = std::future::poll_fn(|cx| self.poll_event_owned(cx)) => event,
                }
            })
            .await
    }

    pub(super) fn set_reply_slot_busy(&mut self, busy: bool) {
        if self.reply_slot_busy != busy {
            self.reply_slot_busy = busy;
            if !busy {
                self.resume_readers = Some(None);
            }
        }
    }
    pub(super) fn owns_flow(&self, token: &OwnedRouteToken) -> bool {
        !self.owner.closed.load(Ordering::Acquire) && Arc::ptr_eq(&self.owner, &token.owner)
    }
    pub(super) fn is_usable(&self, token: &OwnedRouteToken) -> bool {
        self.is_current(token)
            && self
                .position(token.key)
                .and_then(|p| self.rows.get(&p))
                .is_some_and(|row| !row.failed)
    }
    pub(super) fn can_retire(&self, token: &OwnedRouteToken) -> bool {
        self.is_current(token)
            && self
                .position(token.key)
                .and_then(|p| self.rows.get(&p))
                .is_some_and(|row| row.writing.is_none() && row.settling.is_none())
    }
    pub(super) fn is_empty(&self) -> bool {
        self.rows.is_empty()
    }
    pub(super) fn source(&self, key: RelayPathKey) -> Option<OwnedRouteSource> {
        self.position(key)
            .and_then(|position| self.rows.get(&position))
            .filter(|row| !row.failed && !row.token.is_retired())
            .and_then(|row| row.source.clone())
    }
    /// A native payload can still hold this row after its association turn.
    /// Control writes keep their existing arbitration with a waiting payload.
    pub(super) fn owns_payload(&self, key: RelayPathKey) -> bool {
        self.position(key)
            .and_then(|position| self.rows.get(&position))
            .is_some_and(|row| matches!(row.write_kind, Some(OwnedWriteKind::Payload(_))))
    }
    pub(super) fn can_write(&self, token: &OwnedRouteToken) -> bool {
        self.is_current(token)
            && self
                .position(token.key)
                .and_then(|p| self.rows.get(&p))
                .is_some_and(|row| !row.failed && row.writer.is_some())
    }
    pub(super) fn has_route(&self, key: RelayPathKey) -> bool {
        self.position(key)
            .is_some_and(|position| self.rows.contains_key(&position))
    }
    pub(super) fn has_bound(&self, key: RelayPathKey) -> bool {
        self.source(key)
            .and_then(|s| s.evidence)
            .is_some_and(|e| e.is_bound())
    }
    pub(super) fn has_open_udp(&self) -> bool {
        self.rows
            .range((1, 0)..)
            .any(|(_, row)| !row.failed && !row.token.is_retired() && row.source.is_some())
    }
    pub(super) fn has_open(&self, key: RelayPathKey) -> bool {
        self.source(key).is_some()
    }
    pub(super) fn invalidate_sample(&self, flow: DatagramFlowId, id: crate::protocol::DatagramId) {
        for row in self.rows.values() {
            if let Some(evidence) = row
                .source
                .as_ref()
                .and_then(|source| source.evidence.as_ref())
            {
                evidence.invalidate(flow, id);
            }
        }
    }
    /// Native halves are synchronously retired, while an exact-instance health
    /// settlement remains in this configured row and cannot block other input.
    pub(super) fn settle_error(
        &mut self,
        source: &OwnedRouteSource,
        disposition: crate::runtime::path::quic::client::ClientUdpErrorDisposition,
    ) {
        if !self.is_current(&source.token) {
            return;
        }
        let position = self.position(source.token.key).expect("current row");
        let domain = self.context.execution_domain();
        domain.with_exclusive(|| {
            let row = self.rows.get_mut(&position).expect("current row");
            if row.settlement_started {
                return;
            }
            row.settlement_started = true;
            row.ready.schedule();
            row.failed = true;
            row.opening = None;
            row.reader = None;
            row.writer = None;
            // The Started writer remains driven to its typed receipt; native
            // cancellation must not erase a possible-emission reservation.
            if let Some(owner) = source.quic_owner.clone() {
                let instance = source.instance;
                row.settling = Some(Box::pin(async move {
                    owner
                        .settle_established_disposition(instance, disposition)
                        .await;
                }));
            }
        });
    }
    /// Renewal destroys every old native owner before transferring the already
    /// admitted logical lease. There is no release/re-reserve capacity race.
    /// Logical retirement cancels owned establishment/Started operations now.
    /// Only an idle reusable writer is retained for bounded best-effort CLOSE.
    pub(super) fn prepare_close(&mut self) {
        let domain = self.context.execution_domain();
        domain.with_exclusive(|| {
            self.reset_scan();
            self.owner.payload_retired.store(true, Ordering::Release);
            // Batch the membership fence: mark only exact doomed metadata,
            // remove its ready nodes once, then drop native ownership unlocked.
            self.ready.cancel_many(self.rows.values().filter_map(|row| {
                let keep = !row.failed
                    && row.opening.is_none()
                    && row.writing.is_none()
                    && row.settling.is_none()
                    && row.writer.is_some();
                if keep {
                    None
                } else {
                    row.token.slot.store(true, Ordering::Release);
                    Some(&row.ready)
                }
            }));
            self.rows.retain(|_, row| !row.ready.is_closed());
            // No native payload/setup operation remains. Idle transport-only
            // CLOSE publication keeps its member lease, not Product admission.
            drop(self._flow_lease.take());
        });
    }

    pub(super) fn take_flow_lease(&mut self) -> Option<ClientSessionProductFlowLease> {
        let domain = self.context.execution_domain();
        domain.with_exclusive(|| {
            self.reset_scan();
            self.owner.closed.store(true, Ordering::Release);
            self.ready.close();
            for row in self.rows.values() {
                row.token.slot.store(true, Ordering::Release);
            }
            self.rows.clear();
            self._flow_lease.take()
        })
    }

    pub(super) fn retire(&mut self, token: &OwnedRouteToken) -> bool {
        if !self.is_current(token) {
            return false;
        }
        let position = self.position(token.key).expect("owned configured slot");
        let domain = self.context.execution_domain();
        domain.with_exclusive(|| {
            self.reset_scan();
            token.slot.store(true, Ordering::Release);
            drop(self.rows.remove(&position));
        });
        true
    }

    fn retire_all_owned(&mut self) {
        self.reset_scan();
        self.owner.closed.store(true, Ordering::Release);
        self.ready.close();
        for row in self.rows.values() {
            row.token.slot.store(true, Ordering::Release);
        }
        self.rows.clear();
        drop(self._flow_lease.take());
    }

    pub(super) fn retire_all(&mut self) {
        let domain = self.context.execution_domain();
        domain.with_exclusive(|| self.retire_all_owned());
    }
}

impl Drop for OwnedDatagramRoutes {
    fn drop(&mut self) {
        self.retire_all();
    }
}

async fn open_native_route(
    context: ClientPathContext,
    key: RelayPathKey,
    deadline: Instant,
    mut lease: RelayPathLoadLease,
) -> Result<OpenedRoute, RuntimeError> {
    let started = std::time::Instant::now();
    match key.underlay {
        UnderlayProtocol::Tcp => {
            let data_slots = context.mux_limits.udp_payload_queue_slots();
            let mut attachment = context
                .tcp_sessions
                .get(key.index)
                .ok_or(RuntimeError::NoSchedulableTcpPath)?
                .open_datagram_attachment(deadline, data_slots)
                .await?;
            let instance = attachment.path_instance_id();
            if !lease.bind_to_instance(instance) {
                return Err(RuntimeError::ReliablePathRetired);
            }
            #[cfg(test)]
            context.hold_owned_tcp_datagram_route_settlement_for_test(key.index);
            // The owner checked session retirement before polling this job; a
            // SESSION_CLOSE published since then must not gain an attachment.
            context.ensure_session_active()?;
            let evidence = Arc::new(RouteEvidence::tcp(
                context.tcp_sessions[key.index].datagram_codec_limits(),
                attachment.path_snapshot(),
                context.mux_limits,
            ));
            let input = attachment.take_inbound()?;
            let id = attachment.id();
            context.mark_tcp_path_reserved_open_success_for_instance(
                key.index,
                instance,
                started.elapsed(),
            );
            Ok(OpenedRoute {
                reader: NativeReader::Tcp(input),
                writer: NativeWriter {
                    native: NativeWriterKind::Tcp(attachment),
                    opened_flow: false,
                    evidence: Some(evidence.clone()),
                },
                lease,
                instance,
                tcp_attachment_id: Some(id),
                quic_owner: None,
                evidence,
            })
        }
        UnderlayProtocol::Udp => {
            let owner = context
                .udp_sessions
                .get(key.index)
                .cloned()
                .ok_or(RuntimeError::NoSchedulableUdpPath)?;
            let stream = owner.open_datagram_stream(deadline).await?;
            let instance = stream.path_instance_id;
            if !lease.bind_to_instance(instance) {
                return Err(RuntimeError::ReliablePathRetired);
            }
            context.ensure_session_active()?;
            context.mark_udp_path_reserved_open_success_for_instance(
                key.index,
                instance,
                started.elapsed(),
            );
            let ClientUdpDatagramStream {
                send,
                frames,
                runtime,
                path_id,
                ..
            } = stream;
            let evidence = Arc::new(RouteEvidence::quic(
                &context,
                runtime.clone(),
                path_id,
                instance,
            ));
            Ok(OpenedRoute {
                reader: NativeReader::Quic(frames),
                writer: NativeWriter {
                    native: NativeWriterKind::Quic { send, runtime },
                    opened_flow: false,
                    evidence: Some(evidence.clone()),
                },
                lease,
                instance,
                tcp_attachment_id: None,
                quic_owner: Some(owner),
                evidence,
            })
        }
    }
}

#[cfg(test)]
#[path = "tests_owned_routes.rs"]
mod tests;

#[cfg(test)]
impl OwnedDatagramRoutes {
    /// Controlled native boundary for actor scheduling tests; payload inbox is
    /// real and callers must provide its actual DATA custody envelope.
    pub(super) fn install_controlled_route(
        &mut self,
        key: RelayPathKey,
        input: crate::runtime::path::received::PathFrameReceiver<RuntimeError>,
        released: Option<tokio::sync::oneshot::Receiver<()>>,
    ) -> (OwnedRouteSource, Arc<std::sync::atomic::AtomicUsize>) {
        let position = self.position(key).unwrap();
        assert!(!self.rows.contains_key(&position));
        let token = OwnedRouteToken {
            owner: self.owner.clone(),
            slot: Arc::new(AtomicBool::new(false)),
            key,
        };
        let evidence = Arc::new(RouteEvidence::tcp(
            crate::protocol::codec::CodecLimits::default(),
            self.context.tcp_path_snapshot(0).unwrap(),
            self.context.mux_limits,
        ));
        evidence.mark_bound();
        let source = OwnedRouteSource {
            token: token.clone(),
            instance: CarrierPathInstanceId::from_raw(901),
            tcp_attachment_id: Some(901),
            quic_owner: None,
            evidence: Some(evidence.clone()),
        };
        let dropped = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        self.reset_scan();
        self.rows.insert(
            position,
            RouteRow {
                token,
                ready: self.ready.insert(position),
                opening: None,
                settling: None,
                source: Some(source.clone()),
                reader: Some(NativeReader::Quic(input)),
                writing: None,
                writer: Some(NativeWriter {
                    native: NativeWriterKind::Test {
                        release: released,
                        dropped: dropped.clone(),
                        custody_at_drop: None,
                    },
                    opened_flow: true,
                    evidence: Some(evidence),
                }),
                write_custody: None,
                write_kind: None,
                lease: None,
                failed: false,
                settlement_started: false,
                prefer_write: false,
            },
        );
        (source, dropped)
    }
    pub(super) fn mark_controlled_route_unbound(&mut self, key: RelayPathKey) {
        let position = self.position(key).unwrap();
        let row = self.rows.get_mut(&position).unwrap();
        let evidence = Arc::new(RouteEvidence::tcp(
            crate::protocol::codec::CodecLimits::default(),
            self.context.tcp_path_snapshot(0).unwrap(),
            self.context.mux_limits,
        ));
        row.source.as_mut().unwrap().evidence = Some(evidence.clone());
        let writer = row.writer.as_mut().unwrap();
        writer.opened_flow = false;
        writer.evidence = Some(evidence);
    }
}
