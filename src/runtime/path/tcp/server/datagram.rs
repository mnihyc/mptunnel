//! Application-datagram lifecycle carried by one server TCP session.
//!
//! The carrier owns flow membership and wire replies; accepted target workers
//! and their policy lifetime arrive through the neutral datagram port.

use crate::protocol::{DatagramFlowId, DatagramId, Frame};
use crate::runtime::error::RuntimeError;
use crate::runtime::path::datagram_admission::{
    ServerDatagramAdmissionCompletion, ServerDatagramAdmissions,
};
use crate::runtime::path::datagram_open::{
    PendingServerDatagramOpenCompletion, PendingServerDatagramOpens,
};
use crate::runtime::path::received::{ReceivedDatagram, ReceivedPathFrame};
use crate::runtime::path::server_context::ServerPathContext;
use crate::runtime::path::{
    AcceptedServerDatagramFlow, ServerDatagramOpenFailure, ServerDatagramOpenRequest,
    ServerDatagramRequest, ServerDatagramSendOutcome, ServerDatagramTombstone,
    ServerDatagramTombstoneCache,
};
use std::{
    future::{Future, poll_fn},
    task::Poll,
};
use tokio::time::Instant;

pub(in crate::runtime::path::tcp) enum ServerTcpDatagramEffect {
    None,
    Reply(Frame),
    ReplyAndSkipCommandPoll(Frame),
}

pub(in crate::runtime::path::tcp) enum ServerTcpDatagramWork {
    Open(PendingServerDatagramOpenCompletion),
    Admission(ServerDatagramAdmissionCompletion),
    Expired,
}

pub(in crate::runtime::path::tcp) struct ServerTcpDatagramState {
    // Synchronous receipt cancellation precedes accepted membership release.
    admissions: ServerDatagramAdmissions,
    openings: PendingServerDatagramOpens,
    flows: Vec<AcceptedServerDatagramFlow>,
    tombstones: ServerDatagramTombstoneCache,
}

impl ServerTcpDatagramState {
    pub(in crate::runtime::path::tcp) fn new(max_tombstones: usize) -> Self {
        Self {
            openings: PendingServerDatagramOpens::default(),
            flows: Vec::new(),
            tombstones: ServerDatagramTombstoneCache::new(max_tombstones),
            admissions: ServerDatagramAdmissions::default(),
        }
    }

    pub(in crate::runtime::path::tcp) fn is_empty(&self) -> bool {
        self.flows.is_empty() && self.openings.len() == 0
    }

    pub(in crate::runtime::path::tcp) async fn open(
        &mut self,
        context: &ServerPathContext,
        request: ServerDatagramOpenRequest,
    ) -> Result<ServerTcpDatagramEffect, RuntimeError> {
        let flow_id = request.flow_id;
        if self.flows.iter().any(|flow| flow.flow_id() == flow_id) {
            return Err(RuntimeError::Protocol("duplicate TCP datagram flow"));
        }
        if self.openings.note_duplicate(flow_id) {
            // First immutable target/result owns an overlapping OPEN group.
            return Ok(ServerTcpDatagramEffect::None);
        }
        if let Some(tombstone) = self.tombstones.get(flow_id) {
            return Ok(tombstone_effect(flow_id, tombstone));
        }
        if self.flows.len() + self.openings.len() >= context.max_udp_flows_per_session {
            let tombstone = ServerDatagramTombstone::CapacityReject;
            self.tombstones.insert(flow_id, tombstone);
            return Ok(tombstone_effect(flow_id, tombstone));
        }
        let datagrams = context.datagrams.as_ref().ok_or(RuntimeError::Protocol(
            "L4 datagram service is unavailable for this MPP inbound",
        ))?;
        self.openings.insert(datagrams.clone(), request);
        // Preserve synchronous immediate completion, but NEVER await target
        // setup. This poll uses the real actor waker and stores Pending owners.
        if let Some(work) = self.take_ready_work().await? {
            return self.finish_work(context, work).await;
        }
        Ok(ServerTcpDatagramEffect::None)
    }

    pub(in crate::runtime::path::tcp) fn cancel_openings(&mut self) {
        self.openings.clear();
    }

    pub(in crate::runtime::path::tcp) async fn next_work(
        &mut self,
    ) -> Result<ServerTcpDatagramWork, RuntimeError> {
        let deadline = self.openings.next_deadline();
        tokio::select! {
            _ = async {
                match deadline {
                    Some(deadline) => tokio::time::sleep_until(deadline).await,
                    None => std::future::pending().await,
                }
            } => {
                self.openings.expire(Instant::now());
                Ok(ServerTcpDatagramWork::Expired)
            }
            completion = self.openings.next() => Ok(ServerTcpDatagramWork::Open(completion)),
            completion = self.admissions.next() => completion.map(ServerTcpDatagramWork::Admission),
        }
    }

    pub(in crate::runtime::path::tcp) async fn take_ready_work(
        &mut self,
    ) -> Result<Option<ServerTcpDatagramWork>, RuntimeError> {
        let work = self.next_work();
        tokio::pin!(work);
        match poll_fn(|cx| Poll::Ready(work.as_mut().poll(cx))).await {
            Poll::Ready(result) => result.map(Some),
            Poll::Pending => Ok(None),
        }
    }

    pub(in crate::runtime::path::tcp) async fn finish_work(
        &mut self,
        context: &ServerPathContext,
        work: ServerTcpDatagramWork,
    ) -> Result<ServerTcpDatagramEffect, RuntimeError> {
        let completion = match work {
            ServerTcpDatagramWork::Expired => return Ok(ServerTcpDatagramEffect::None),
            ServerTcpDatagramWork::Admission(completion) => {
                return self.finish_admission(completion);
            }
            ServerTcpDatagramWork::Open(completion) => completion,
        };
        let Some(completion) = self.openings.take(completion) else {
            return Ok(ServerTcpDatagramEffect::None);
        };
        let flow_id = completion.flow_id;
        let flow = match completion.result {
            Ok(flow) => {
                if completion.duplicate_seen {
                    return Err(RuntimeError::Protocol("duplicate TCP datagram flow"));
                }
                flow
            }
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
                self.tombstones.insert(flow_id, tombstone);
                return Ok(tombstone_effect(flow_id, tombstone));
            }
        };
        self.admissions.start(
            context
                .reliable_streams
                .session_execution_domain(completion.session_id)?,
            context.codec_limits,
        )?;
        if !completion.feedback.is_empty() {
            flow.acknowledge_response(completion.feedback);
        }
        self.flows.push(flow);
        let mut effect = ServerTcpDatagramEffect::None;
        // Original same-flow DATA precedes any later actor input. Each dispatch
        // is synchronous bounded admission; only scheduler cooperation awaits.
        for data in completion.data {
            tokio::task::coop::consume_budget().await;
            let next = self.handle_received_data(data)?;
            if !matches!(next, ServerTcpDatagramEffect::None) {
                effect = next;
            }
        }
        Ok(effect)
    }

    pub(in crate::runtime::path::tcp) fn handle_received_data(
        &mut self,
        data: ReceivedDatagram,
    ) -> Result<ServerTcpDatagramEffect, RuntimeError> {
        let data = match self.openings.retain_data(data) {
            Ok(()) => return Ok(ServerTcpDatagramEffect::None),
            Err(data) => data,
        };
        let remaining = data.expires_at.saturating_duration_since(Instant::now());
        let ttl_ms = remaining.as_millis().min(u128::from(u32::MAX)) as u32;
        if ttl_ms == 0 {
            return Ok(ServerTcpDatagramEffect::None);
        }
        let Some(flow) = self
            .flows
            .iter()
            .find(|flow| flow.flow_id() == data.flow_id)
        else {
            return Ok(ServerTcpDatagramEffect::None);
        };
        let flow_id = data.flow_id;
        let submitted = data.handoff_sync(|_, datagram_id, payload, expires_at| {
            self.admissions.submit_until(
                flow,
                ServerDatagramRequest {
                    datagram_id,
                    ttl_ms,
                    payload,
                },
                expires_at,
            )
        });
        match submitted {
            Ok(()) => Ok(ServerTcpDatagramEffect::None),
            Err(outcome) => self.finish_admission(ServerDatagramAdmissionCompletion {
                flow_id,
                received: Vec::new(),
                result: Ok(outcome),
            }),
        }
    }

    // Compatibility for direct existing test dispatch. Production input always
    // arrives as ReceivedDatagram from the authenticated decode-time envelope.
    pub(in crate::runtime::path::tcp) fn handle_data(
        &mut self,
        flow_id: DatagramFlowId,
        datagram_id: DatagramId,
        ttl_ms: u32,
        payload: bytes::Bytes,
    ) -> Result<ServerTcpDatagramEffect, RuntimeError> {
        let ReceivedPathFrame::Datagram(data) = ReceivedPathFrame::decoded_at(
            Frame::DatagramData {
                flow_id,
                datagram_id,
                ttl_ms,
                payload,
            },
            Some(Instant::now()),
        ) else {
            unreachable!()
        };
        self.handle_received_data(data)
    }

    #[cfg(test)]
    pub(in crate::runtime::path::tcp) fn pending_open_count(&self) -> usize {
        self.openings.len()
    }

    #[cfg(test)]
    pub(in crate::runtime::path::tcp) async fn next_admission(
        &mut self,
    ) -> Result<ServerDatagramAdmissionCompletion, RuntimeError> {
        self.admissions.next().await
    }

    pub(in crate::runtime::path::tcp) fn finish_admission(
        &mut self,
        completion: ServerDatagramAdmissionCompletion,
    ) -> Result<ServerTcpDatagramEffect, RuntimeError> {
        let ServerDatagramAdmissionCompletion {
            flow_id,
            received,
            result,
        } = completion;
        // Completion collections are removed with flow membership. No await
        // occurs between selecting a completion and this exact membership check.
        if !self.flows.iter().any(|flow| flow.flow_id() == flow_id) {
            return Ok(ServerTcpDatagramEffect::None);
        }
        let effect = match result? {
            ServerDatagramSendOutcome::Accepted => {
                ServerTcpDatagramEffect::Reply(Frame::DatagramFeedback { flow_id, received })
            }
            ServerDatagramSendOutcome::Retired => ServerTcpDatagramEffect::None,
            ServerDatagramSendOutcome::Full => {
                crate::observability::process_event!(
                    Warn,
                    "tcp_datagram",
                    "worker_queue_full",
                    "TCP datagram worker queue full; dropping request"
                );
                ServerTcpDatagramEffect::None
            }
            ServerDatagramSendOutcome::Closed => {
                self.remove(flow_id);
                ServerTcpDatagramEffect::Reply(Frame::DatagramClose { flow_id })
            }
        };
        Ok(effect)
    }

    pub(in crate::runtime::path::tcp) fn handle_feedback(
        &mut self,
        flow_id: DatagramFlowId,
        received: Vec<crate::protocol::OffsetRange>,
        max_ranges: usize,
    ) -> Result<(), RuntimeError> {
        if self
            .openings
            .retain_feedback(flow_id, &received, max_ranges)
        {
            return Ok(());
        }
        let Some(flow) = self.flows.iter().find(|flow| flow.flow_id() == flow_id) else {
            return Ok(());
        };
        flow.acknowledge_response(received);
        Ok(())
    }

    pub(in crate::runtime::path::tcp) fn remove(&mut self, flow_id: DatagramFlowId) {
        self.openings.remove(flow_id);
        self.admissions.remove(flow_id);
        self.flows.retain(|flow| flow.flow_id() != flow_id);
        self.tombstones.remove(flow_id);
    }

    #[cfg(test)]
    pub(in crate::runtime::path::tcp) fn tombstone_count(&self) -> usize {
        self.tombstones.len()
    }
}

fn tombstone_effect(
    flow_id: DatagramFlowId,
    tombstone: ServerDatagramTombstone,
) -> ServerTcpDatagramEffect {
    match tombstone {
        ServerDatagramTombstone::Reject
        | ServerDatagramTombstone::CapacityReject
        | ServerDatagramTombstone::Unavailable => {
            ServerTcpDatagramEffect::ReplyAndSkipCommandPoll(Frame::DatagramClose { flow_id })
        }
        ServerDatagramTombstone::Drop => ServerTcpDatagramEffect::None,
    }
}
