//! Exact-incarnation evidence shared by one retained writer and its reader.
//! The short mutex protects only bounded metadata; no I/O or await occurs in it.

use super::{SentDatagram, SentDatagramEvidence, datagram_id_is_in_ranges};
use crate::model::capacity::TRANSPORT_TIMER_GRANULARITY;
use crate::model::path::{CarrierPathInstanceId, RelayPathKey};
use crate::mux::MuxLimits;
use crate::protocol::codec::CodecLimits;
use crate::protocol::{DatagramFlowId, DatagramId, OffsetRange, PathId, PathUsage};
use crate::runtime::error::RuntimeError;
use crate::runtime::path::ClientPathContext;
use crate::runtime::path::quic::client::ClientUdpPathSessionRuntime;
use crate::scheduler::PathSnapshot;
use std::sync::{
    Mutex,
    atomic::{AtomicBool, Ordering},
};
use std::time::{Duration, Instant};

pub(super) struct RouteEvidence {
    pub(super) codec: CodecLimits,
    kind: Kind,
    state: Mutex<Evidence>,
    opened_flow: AtomicBool,
}
#[allow(
    clippy::large_enum_variant,
    reason = "capture one exact source inline; boxing adds allocation without changing the bounded source inventory"
)]
enum Kind {
    Tcp(PathSnapshot),
    Quic {
        runtime: ClientUdpPathSessionRuntime,
        path_id: PathId,
        timing: ExactUdpResponseTiming,
    },
}
struct Evidence {
    sent: SentDatagramEvidence,
    rtt: Option<Duration>,
    rttvar: Option<Duration>,
}
impl RouteEvidence {
    pub(super) fn tcp(codec: CodecLimits, snapshot: PathSnapshot, limits: MuxLimits) -> Self {
        Self::new(codec, Kind::Tcp(snapshot), limits)
    }
    pub(super) fn quic(
        context: &ClientPathContext,
        runtime: ClientUdpPathSessionRuntime,
        path_id: PathId,
        instance: CarrierPathInstanceId,
    ) -> Self {
        let timing = ExactUdpResponseTiming::new(context, runtime.path_index, path_id, instance);
        Self::new(
            runtime.codec_limits,
            Kind::Quic {
                runtime: runtime.clone(),
                path_id,
                timing,
            },
            runtime.mux_limits,
        )
    }
    fn new(codec: CodecLimits, kind: Kind, limits: MuxLimits) -> Self {
        Self {
            codec,
            kind,
            opened_flow: AtomicBool::new(false),
            state: Mutex::new(Evidence {
                sent: SentDatagramEvidence::new(limits),
                rtt: None,
                rttvar: None,
            }),
        }
    }
    pub(super) fn mark_bound(&self) {
        self.opened_flow.store(true, Ordering::Release);
    }
    pub(super) fn is_bound(&self) -> bool {
        self.opened_flow.load(Ordering::Acquire)
    }
    /// Called after OPEN and immediately before handing the DATA to native.
    pub(super) fn started(&self, flow: DatagramFlowId, id: DatagramId, bytes: usize, ttl_ms: u32) {
        let mut state = self.state.lock().expect("route evidence");
        let now = Instant::now();
        state.sent.expire(now);
        state.sent.insert(
            (flow, id),
            SentDatagram {
                sent_at: now,
                bytes,
                ttl: Duration::from_millis(u64::from(ttl_ms)),
                sample_rtt: false,
            },
        );
    }
    pub(super) fn settled(
        &self,
        flow: DatagramFlowId,
        id: DatagramId,
        result: &Result<(), super::policy::DatagramPathSendError>,
        sample: bool,
    ) {
        let mut state = self.state.lock().expect("route evidence");
        match result {
            Ok(()) => state.sent.set_rtt_sample(&(flow, id), sample),
            Err(error) if !error.may_have_emitted() => {
                state.sent.remove(&(flow, id));
            }
            Err(_) => {} // Correlation remains, ambiguous timing never becomes a sample.
        }
    }
    pub(super) fn invalidate(&self, flow: DatagramFlowId, id: DatagramId) {
        self.state
            .lock()
            .expect("route evidence")
            .sent
            .set_rtt_sample(&(flow, id), false);
    }
    pub(super) fn feedback(
        &self,
        context: &ClientPathContext,
        index: usize,
        instance: CarrierPathInstanceId,
        flow: DatagramFlowId,
        ranges: &[OffsetRange],
    ) {
        let mut state = self.state.lock().expect("route evidence");
        let now = Instant::now();
        match &self.kind {
            Kind::Quic { .. } => {
                let Evidence { sent, rtt, .. } = &mut *state;
                let observation = super::quic_session::retire_datagram_feedback_observation(
                    sent, rtt, flow, ranges, now,
                );
                drop(state);
                if let Some(observation) = observation {
                    context.mark_udp_path_feedback_for_instance(index, instance, observation);
                }
            }
            Kind::Tcp(_) => {
                state.sent.expire(now);
                // Preserve released HashMap iteration/sample order and exact smoothing.
                let keys = state
                    .sent
                    .keys()
                    .copied()
                    .filter(|(f, id)| *f == flow && datagram_id_is_in_ranges(*id, ranges))
                    .collect::<Vec<_>>();
                for key in keys {
                    if let Some(sent) = state.sent.remove(&key)
                        && sent.sample_rtt
                    {
                        let rtt = now
                            .duration_since(sent.sent_at)
                            .max(TRANSPORT_TIMER_GRANULARITY);
                        let sample_var = state
                            .rtt
                            .map(|old| old.abs_diff(rtt))
                            .unwrap_or_else(|| rtt.div_f64(2.0));
                        state.rttvar = Some(
                            state
                                .rttvar
                                .map(|old| old.mul_f64(0.75) + sample_var.mul_f64(0.25))
                                .unwrap_or(sample_var),
                        );
                        state.rtt = Some(
                            state
                                .rtt
                                .map(|old| old.mul_f64(0.875) + rtt.mul_f64(0.125))
                                .unwrap_or(rtt),
                        );
                    }
                }
            }
        }
    }
    pub(super) fn response_timeout(
        &self,
        context: &ClientPathContext,
        _index: usize,
        ttl_ms: u32,
    ) -> Duration {
        match &self.kind {
            Kind::Tcp(snapshot) => {
                let state = self.state.lock().expect("route evidence");
                super::tcp::tcp_datagram_response_timeout(
                    *snapshot,
                    state.rtt,
                    state.rttvar,
                    ttl_ms,
                )
            }
            Kind::Quic { timing, .. } => timing.response_timeout(context, ttl_ms),
        }
    }
    pub(super) fn path_status(
        &self,
        index: usize,
        instance: CarrierPathInstanceId,
        path_id: PathId,
        sequence: u64,
        usage: PathUsage,
    ) -> Result<(), RuntimeError> {
        let Kind::Quic {
            runtime,
            path_id: expected,
            ..
        } = &self.kind
        else {
            return Err(RuntimeError::Protocol(
                "TCP attachment received QUIC status",
            ));
        };
        super::quic_session::apply_client_udp_datagram_path_status(
            &runtime.state,
            index,
            instance,
            *expected,
            path_id,
            sequence,
            usage,
        )?;
        Ok(())
    }
    pub(super) fn session_close(&self, reason: crate::protocol::CloseReason) -> RuntimeError {
        match &self.kind {
            Kind::Quic { runtime, .. } => {
                RuntimeError::RemoteClosed(runtime.state.session_lifecycle().retire(reason))
            }
            Kind::Tcp(_) => RuntimeError::RemoteClosed(reason),
        }
    }
}

/// The coherent getter either observes this exact incarnation or returns None.
/// Replacement cannot retime old accepted work. Its last matching snapshot (or
/// the existing configured startup snapshot for this actual instance) remains
/// an opportunity estimate, never replacement authority or invented evidence.
struct ExactUdpResponseTiming {
    key: RelayPathKey,
    instance: CarrierPathInstanceId,
    snapshot: Mutex<PathSnapshot>,
}
impl ExactUdpResponseTiming {
    fn new(
        context: &ClientPathContext,
        index: usize,
        path_id: PathId,
        instance: CarrierPathInstanceId,
    ) -> Self {
        let key = RelayPathKey {
            underlay: crate::protocol::UnderlayProtocol::Udp,
            index,
        };
        let snapshot = context
            .path_snapshot_for_carrier(key, instance)
            .unwrap_or_else(|| {
                crate::runtime::path::model::path_startup_snapshot_for_instance(
                    &context.udp_paths[index],
                    path_id,
                    instance,
                    crate::protocol::PathMetricDirection::ClientToServer,
                )
            });
        Self {
            key,
            instance,
            snapshot: Mutex::new(snapshot),
        }
    }
    fn response_timeout(&self, context: &ClientPathContext, ttl_ms: u32) -> Duration {
        let current = context.path_snapshot_for_carrier(self.key, self.instance);
        let mut snapshot = self.snapshot.lock().expect("exact UDP response timing");
        if let Some(current) = current {
            *snapshot = current;
        }
        crate::runtime::path::model::UdpPathRuntimeModel::from_snapshot(
            *snapshot,
            ttl_ms,
            context.mux_limits.max_payload_bytes,
        )
        .response_timeout
    }
}

#[cfg(test)]
mod exact_timing_tests {
    use super::*;
    #[test]
    fn retained_quic_response_timing_cannot_read_replacement_instance() {
        let security = crate::config::ClientSecurityConfig::for_test(
            crate::config::SharedSecret::new(b"0123456789abcdef0123456789abcdef".to_vec()).unwrap(),
        );
        let context = ClientPathContext::new(
            vec![
                "quic://127.0.0.1:16271?initial-srtt-s=0.02&initial-rate-mbps=100"
                    .parse()
                    .unwrap(),
            ],
            security,
            crate::performance::ResourceLimits::default(),
        )
        .unwrap();
        let old = CarrierPathInstanceId::from_raw(701);
        let replacement = CarrierPathInstanceId::from_raw(702);
        {
            let mut health = context.health().lock().unwrap();
            health.udp[0].install_peer_usage(old, 0, PathUsage::Available);
            // QUIC response PTO consumes the native RTT/variation tuple;
            // readiness elapsed time below is a distinct diagnostic boundary.
            health.udp[0].carrier_srtt_ms = Some(20.0);
            health.udp[0].carrier_rttvar_ms = Some(20.0 / 4.0);
            assert!(
                health.udp[0]
                    .mark_readiness_round_trip_for_instance(old, Duration::from_millis(20))
            );
        }
        let timing = ExactUdpResponseTiming::new(&context, 0, PathId(71), old);
        let before = timing.response_timeout(&context, 60_000);
        {
            let mut health = context.health().lock().unwrap();
            health.udp[0].install_peer_usage(replacement, 0, PathUsage::Available);
            // QUIC response PTO consumes the native RTT/variation tuple;
            // readiness elapsed time below is a distinct diagnostic boundary.
            health.udp[0].carrier_srtt_ms = Some(5_000.0);
            health.udp[0].carrier_rttvar_ms = Some(5_000.0 / 4.0);
            assert!(
                health.udp[0]
                    .mark_readiness_round_trip_for_instance(replacement, Duration::from_secs(5))
            );
        }
        let replacement_timing = ExactUdpResponseTiming::new(&context, 0, PathId(72), replacement)
            .response_timeout(&context, 60_000);
        assert!(replacement_timing > before);
        assert_eq!(
            timing.response_timeout(&context, 60_000),
            before,
            "configured index cannot redirect old timing"
        );
        assert_eq!(
            timing.response_timeout(&context, 1),
            Duration::from_millis(1),
            "original caller remaining lifetime still clips the opportunity"
        );
    }
}
