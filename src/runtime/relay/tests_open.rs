use super::*;
use crate::config::{ClientSecurityConfig, ResourceLimits, SharedSecret};
use crate::model::capacity::reliable_relay_buffer_len;
use crate::model::path::{RelayPathInstance, next_carrier_path_instance_id};
use crate::mux::MuxLimits;
use crate::protocol::PathId;
use crate::runtime::path::commands::{
    ReliablePathCommand, ReliablePathCommandReceivers, recv_reliable_path_command,
    reliable_path_command_channels, try_recv_reliable_path_command,
};
use crate::runtime::path::tcp::group::ClientTcpEndpointControlState;
use crate::runtime::stream::ReliablePathStreamOutput;
use crate::transport::PathSpec;
use tokio::sync::mpsc;

fn security() -> ClientSecurityConfig {
    ClientSecurityConfig::for_test(
        SharedSecret::new(b"0123456789abcdef0123456789abcdef".to_vec()).expect("secret"),
    )
}

fn pending_stream_for_test(
    stream_id: StreamId,
    underlay: UnderlayProtocol,
    path_index: usize,
) -> (OpenedRemoteStream, ReliablePathCommandReceivers) {
    let mux_limits = MuxLimits::default();
    let (commands, command_rx) = reliable_path_command_channels(4);
    let (_frames_tx, frames_rx) = mpsc::channel(4);
    (
        OpenedRemoteStream::pending(
            ReliablePathStream {
                stream_id,
                max_offset: mux_limits.max_stream_window_bytes,
                lane: TrafficClass::Throughput,
                underlay,
                max_frame_payload_bytes: reliable_relay_buffer_len(mux_limits),
                output: ReliablePathStreamOutput::fixed(
                    underlay,
                    PathId(path_index as u16),
                    commands,
                    mux_limits,
                ),
                frames: frames_rx.into(),
            },
            path_index,
        ),
        command_rx,
    )
}

fn unsettled_initial_stream_for_test(
    stream_id: StreamId,
) -> (
    ReliablePathStream,
    mpsc::Sender<Result<Frame, RuntimeError>>,
    ReliablePathCommandReceivers,
) {
    let mux_limits = MuxLimits::default();
    let (commands, command_rx) = reliable_path_command_channels(4);
    let (frames_tx, frames_rx) = mpsc::channel(4);
    (
        ReliablePathStream {
            stream_id,
            max_offset: 0,
            lane: TrafficClass::Latency,
            underlay: UnderlayProtocol::Udp,
            max_frame_payload_bytes: reliable_relay_buffer_len(mux_limits),
            output: ReliablePathStreamOutput::fixed(
                UnderlayProtocol::Udp,
                PathId(0),
                commands,
                mux_limits,
            ),
            frames: frames_rx.into(),
        },
        frames_tx,
        command_rx,
    )
}

#[test]
fn creation_permission_is_explicit_and_not_inferred_from_ordinal() {
    let plan = Arc::new(
        ReliableRelayReturnPlan::new(
            58_400,
            PathUsage::Available,
            vec![
                (
                    RelayPathKey {
                        underlay: UnderlayProtocol::Tcp,
                        index: 0,
                    },
                    None,
                ),
                (
                    RelayPathKey {
                        underlay: UnderlayProtocol::Udp,
                        index: 0,
                    },
                    None,
                ),
            ],
        )
        .unwrap(),
    );
    let spec = ReliableRelayOpenSpec::for_initial_plan(
        TargetAddr::Ip("192.0.2.1:443".parse().unwrap()),
        TrafficClass::Throughput,
        plan,
    );
    for ordinal in [0, 1] {
        assert_eq!(
            spec.for_creation_ordinal(ordinal).return_plan().phase,
            StreamAttachmentPhase::Create
        );
        assert_eq!(
            spec.for_startup_ordinal(ordinal).return_plan().phase,
            StreamAttachmentPhase::Startup
        );
    }
    assert_eq!(
        spec.for_ordinary_attachment().return_plan().phase,
        StreamAttachmentPhase::Ordinary
    );
    let singleton = ReliableRelayOpenSpec::new(spec.target.clone(), TrafficClass::Latency);
    assert_eq!(singleton.return_plan().phase, StreamAttachmentPhase::Create);
    assert_eq!(
        singleton.for_ordinary_attachment().return_plan().phase,
        StreamAttachmentPhase::Ordinary
    );
}

#[test]
fn return_plan_freezes_active_and_pending_configured_slots() {
    let context = ClientPathContext::new(
        [
            "tcp://127.0.0.1:11101?max-tcp-carriers=1",
            "quic://127.0.0.1:11102",
        ]
        .into_iter()
        .map(|path| path.parse::<PathSpec>().expect("test path"))
        .collect(),
        security(),
        ResourceLimits::default(),
    )
    .expect("context");
    let tcp = RelayPathKey {
        underlay: UnderlayProtocol::Tcp,
        index: 0,
    };
    let tcp_instance = RelayPathInstance {
        key: tcp,
        path_instance_id: next_carrier_path_instance_id(),
        attachment_id: 0,
    };
    context.install_relay_path_instance_for_test(tcp_instance);

    let plan = freeze_reliable_relay_return_plan(&context, TrafficClass::Throughput)
        .now_or_never()
        .expect("a single tier without independent setup can freeze immediately")
        .expect("configured return slots");

    assert_eq!(plan.candidates().len(), 2);
    assert_eq!(plan.trigger_bytes(), 58_400);
    assert_eq!(plan.candidate_tier(), PathUsage::Available);
    assert_eq!(plan.candidates()[0].key, tcp);
    assert_eq!(
        plan.candidates()[0].path_instance_id,
        Some(tcp_instance.path_instance_id),
    );
    assert_eq!(
        plan.candidates()[1].key,
        RelayPathKey {
            underlay: UnderlayProtocol::Udp,
            index: 0,
        },
    );
    assert_eq!(
        plan.candidates()[1].path_instance_id,
        None,
        "a configured pending slot remains in the immutable candidate total",
    );
}

#[test]
fn expensive_policy_adds_cost_without_removing_return_membership() {
    let context = ClientPathContext::new(
        [
            "tcp://127.0.0.1:11103?max-tcp-carriers=1",
            "quic://127.0.0.1:11104?expensive=true",
        ]
        .into_iter()
        .map(|path| path.parse::<PathSpec>().expect("test path"))
        .collect(),
        security(),
        ResourceLimits::default(),
    )
    .expect("context");

    let plan = freeze_reliable_relay_return_plan(&context, TrafficClass::Throughput)
        .now_or_never()
        .expect("a single tier without independent setup can freeze immediately")
        .expect("configured return slots");

    assert_eq!(plan.candidates().len(), 2);
    assert_eq!(plan.trigger_bytes(), 58_400);
}

#[tokio::test]
async fn return_plan_uses_a_live_standby_only_until_a_regular_member_can_open() {
    let context = ClientPathContext::new(
        [
            "tcp://127.0.0.1:11110?max-tcp-carriers=1",
            "tcp://127.0.0.1:11111?max-tcp-carriers=1&backup=true",
            "quic://127.0.0.1:11112?backup=true&expensive=true",
        ]
        .into_iter()
        .map(|path| path.parse::<PathSpec>().unwrap())
        .collect(),
        security(),
        ResourceLimits::default(),
    )
    .unwrap();
    let install = |underlay, index| {
        let instance = RelayPathInstance {
            key: RelayPathKey { underlay, index },
            path_instance_id: next_carrier_path_instance_id(),
            attachment_id: 0,
        };
        context.install_relay_path_instance_for_test(instance);
        instance
    };
    let plan = || freeze_reliable_relay_return_plan(&context, TrafficClass::Latency).now_or_never();
    assert!(plan().is_none());
    let standby = install(UnderlayProtocol::Udp, 0);
    // The operator's normal path is still starting. Do not select the
    // faster standby before its first outcome.
    let pending = freeze_reliable_relay_return_plan(&context, TrafficClass::Latency);
    tokio::pin!(pending);
    assert!(futures::poll!(&mut pending).is_pending());
    context.set_tcp_endpoint_control(0, ClientTcpEndpointControlState::Suspect);
    let before = pending.as_mut().now_or_never().unwrap().unwrap();
    assert_eq!(before.candidate_tier(), PathUsage::Backup);
    assert_eq!(before.candidates().len(), 2);
    assert_eq!(before.candidates()[0].path_instance_id, None);
    assert_eq!(
        before.candidates()[1].path_instance_id,
        Some(standby.path_instance_id)
    );
    let active = install(UnderlayProtocol::Tcp, 0);
    let after = plan().unwrap().unwrap();
    assert_eq!(after.candidate_tier(), PathUsage::Available);
    assert_eq!(after.candidates().len(), 1);
    assert_eq!(
        after.candidates()[0].path_instance_id,
        Some(active.path_instance_id)
    );
    assert_eq!(before.candidate_tier(), PathUsage::Backup);
    assert_eq!(before.candidates().len(), 2);
}

fn return_plan_with_cooled_primary() -> (ClientPathContext, RelayPathInstance) {
    let context = ClientPathContext::new(
        [
            "tcp://127.0.0.1:11119?max-tcp-carriers=1",
            "quic://127.0.0.1:11120?backup=true",
        ]
        .into_iter()
        .map(|path| path.parse::<PathSpec>().unwrap())
        .collect(),
        security(),
        ResourceLimits::default(),
    )
    .unwrap();
    let primary = RelayPathInstance {
        key: RelayPathKey {
            underlay: UnderlayProtocol::Tcp,
            index: 0,
        },
        path_instance_id: next_carrier_path_instance_id(),
        attachment_id: 0,
    };
    context.install_relay_path_instance_for_test(primary);
    // Administrative Failed retains the authenticated physical instance.
    // The disabled and terminal cases do not inherit this opportunity.
    context.set_tcp_endpoint_control(0, ClientTcpEndpointControlState::Failed);
    (context, primary)
}

#[tokio::test(start_paused = true)]
async fn return_plan_recovers_same_instance_before_backup_setup() {
    let (context, primary) = return_plan_with_cooled_primary();
    let wait = freeze_reliable_relay_return_plan(&context, TrafficClass::Latency);
    tokio::pin!(wait);
    assert!(futures::poll!(&mut wait).is_pending());
    assert!(!context.mark_tcp_path_reserved_open_success_for_instance(
        0,
        next_carrier_path_instance_id(),
        Duration::from_millis(50)
    ));
    assert!(futures::poll!(&mut wait).is_pending());
    assert!(context.mark_tcp_path_reserved_open_success_for_instance(
        0,
        primary.path_instance_id,
        Duration::from_millis(50)
    ));
    assert!(
        context.health().lock().unwrap().tcp[0].accepts_product_commit(primary.path_instance_id)
    );
    let plan = wait
        .as_mut()
        .now_or_never()
        .expect("recovered same-instance primary left tier election asleep")
        .unwrap();
    assert_eq!(plan.candidate_tier(), PathUsage::Available);
    assert_eq!(
        plan.candidates()[0].path_instance_id,
        Some(primary.path_instance_id)
    );
}

#[tokio::test(start_paused = true)]
async fn return_plan_recovers_after_live_primary_cooldown_without_publication() {
    let (context, primary) = return_plan_with_cooled_primary();
    let deadline = context.health().lock().unwrap().tcp[0]
        .failed_until
        .unwrap();
    let wait = freeze_reliable_relay_return_plan(&context, TrafficClass::Latency);
    tokio::pin!(wait);
    assert!(futures::poll!(&mut wait).is_pending());
    tokio::time::sleep_until(deadline.into()).await;
    assert_eq!(
        context.health().lock().unwrap().tcp[0]
            .observation_at(tokio::time::Instant::now().into_std())
            .state,
        crate::scheduler::PathState::Suspect
    );
    let plan = wait
        .as_mut()
        .now_or_never()
        .expect("eligible cooldown had no wake before standby completion")
        .unwrap();
    assert_eq!(plan.candidate_tier(), PathUsage::Available);
    assert_eq!(
        plan.candidates()[0].path_instance_id,
        Some(primary.path_instance_id)
    );
}

#[tokio::test(start_paused = true)]
async fn return_plan_recovers_only_a_live_carrier_at_cooldown() {
    let (context, primary) = return_plan_with_cooled_primary();
    let deadline = context.health().lock().unwrap().tcp[0]
        .failed_until
        .unwrap();
    let wait = freeze_reliable_relay_return_plan(&context, TrafficClass::Latency);
    tokio::pin!(wait);
    assert!(futures::poll!(&mut wait).is_pending());
    context.mark_relay_path_data_plane_failure(primary);
    tokio::time::sleep_until(deadline.into()).await;
    assert!(futures::poll!(&mut wait).is_pending());
    context.set_tcp_endpoint_control(0, ClientTcpEndpointControlState::Disabled);
    let plan = wait
        .as_mut()
        .now_or_never()
        .expect("disable must release pending tier choice")
        .unwrap();
    assert_eq!(plan.candidate_tier(), PathUsage::Backup);
    assert_eq!(plan.candidates()[0].path_instance_id, None);
}

#[tokio::test]
async fn return_plan_recovers_before_backup_and_leaves_reservation_to_the_owner() {
    let (context, primary) = return_plan_with_cooled_primary();
    context.install_relay_path_instance_for_test(RelayPathInstance {
        key: RelayPathKey {
            underlay: UnderlayProtocol::Udp,
            index: 0,
        },
        path_instance_id: next_carrier_path_instance_id(),
        attachment_id: 0,
    });
    let standby = freeze_reliable_relay_return_plan(&context, TrafficClass::Latency)
        .await
        .unwrap();
    assert_eq!(standby.candidate_tier(), PathUsage::Backup);
    context.health().lock().unwrap().tcp[0].failed_until = Some(Instant::now());
    let active = freeze_reliable_relay_return_plan(&context, TrafficClass::Latency)
        .await
        .unwrap();
    assert_eq!(active.candidate_tier(), PathUsage::Available);
    {
        let health = context.health().lock().unwrap();
        assert_eq!(health.tcp[0].state, crate::scheduler::PathState::Failed);
        assert_eq!(health.tcp[0].active_flows, 0);
    }
    let lease = context
        .reserve_relay_path_load(primary.key, TrafficClass::Latency)
        .expect("the due cooldown must be applied at reservation");
    assert_eq!(context.health().lock().unwrap().tcp[0].active_flows, 1);
    drop(lease);
    assert_eq!(context.health().lock().unwrap().tcp[0].active_flows, 0);
    assert_eq!(standby.candidate_tier(), PathUsage::Backup);
}

#[tokio::test]
async fn return_plan_filters_ineligible_standby_before_electing_a_tier() {
    let context = ClientPathContext::new(
        [
            "tcp://127.0.0.1:11113?max-tcp-carriers=1",
            "tcp://127.0.0.1:11114?max-tcp-carriers=1&backup=true&allow-bulk=false",
        ]
        .into_iter()
        .map(|path| path.parse::<PathSpec>().unwrap())
        .collect(),
        security(),
        ResourceLimits::default(),
    )
    .unwrap();
    let standby = RelayPathInstance {
        key: RelayPathKey {
            underlay: UnderlayProtocol::Tcp,
            index: 1,
        },
        path_instance_id: next_carrier_path_instance_id(),
        attachment_id: 0,
    };
    context.install_relay_path_instance_for_test(standby);
    context.set_tcp_endpoint_control(0, ClientTcpEndpointControlState::Suspect);
    let tier = |lane| {
        freeze_reliable_relay_return_plan(&context, lane)
            .now_or_never()
            .unwrap()
            .unwrap()
            .candidate_tier()
    };
    assert_eq!(tier(TrafficClass::Latency), PathUsage::Backup);
    assert_eq!(tier(TrafficClass::Throughput), PathUsage::Available);
    context.set_tcp_endpoint_control(1, ClientTcpEndpointControlState::Disabled);
    assert_eq!(tier(TrafficClass::Latency), PathUsage::Available);
}

#[tokio::test(start_paused = true)]
async fn return_plan_wait_for_regular_setup_is_finite_and_non_sliding() {
    let context = ClientPathContext::new(
        [
            "tcp://127.0.0.1:11117?max-tcp-carriers=1",
            "tcp://127.0.0.1:11118?max-tcp-carriers=1&backup=true",
        ]
        .into_iter()
        .map(|path| path.parse::<PathSpec>().unwrap())
        .collect(),
        security(),
        ResourceLimits::default(),
    )
    .unwrap();
    let key = RelayPathKey {
        underlay: UnderlayProtocol::Tcp,
        index: 0,
    };
    context.install_relay_path_instance_for_test(RelayPathInstance {
        key: RelayPathKey { index: 1, ..key },
        path_instance_id: next_carrier_path_instance_id(),
        attachment_id: 0,
    });
    let (total, admission) = reliable_initial_open_budgets(&context, key, true);
    let setup = total - admission;
    let pending = freeze_reliable_relay_return_plan(&context, TrafficClass::Latency);
    tokio::pin!(pending);
    assert!(futures::poll!(&mut pending).is_pending());
    tokio::time::advance(setup / 2).await;
    context.set_tcp_endpoint_control(1, ClientTcpEndpointControlState::Suspect);
    assert!(futures::poll!(&mut pending).is_pending());
    tokio::time::advance(setup - setup / 2).await;
    let plan = pending.as_mut().now_or_never().unwrap().unwrap();
    assert_eq!(plan.candidate_tier(), PathUsage::Backup);
    assert_eq!(plan.candidates().len(), 1);
    // Expiry grants this stream a tier. It cannot change carrier health.
    assert_eq!(
        context.health().lock().unwrap().tcp[0].state,
        crate::scheduler::PathState::Active
    );
}

#[tokio::test(start_paused = true)]
async fn return_plan_wait_uses_the_caller_deadline_before_reserving_any_path() {
    let context = ClientPathContext::new(
        [
            "tcp://127.0.0.1:11115?max-tcp-carriers=1",
            "quic://127.0.0.1:11116?backup=true",
        ]
        .into_iter()
        .map(|path| path.parse::<PathSpec>().unwrap())
        .collect(),
        security(),
        ResourceLimits::default(),
    )
    .unwrap();
    let until = tokio::time::Instant::now() + Duration::from_secs(2);
    let opening = open_remote_stream_until(
        &context,
        TargetAddr::Ip(([127, 0, 0, 1], 80).into()),
        TrafficClass::Latency,
        until,
    );
    tokio::pin!(opening);
    assert!(futures::poll!(&mut opening).is_pending());
    tokio::time::advance(Duration::from_secs(2)).await;
    assert!(matches!(
        opening.await,
        Err(RuntimeError::OutboundConnect(
            crate::outbound::OutboundConnectError::ConnectTimeout
        ))
    ));
    let health = context.health().lock().unwrap();
    assert_eq!(health.tcp[0].active_flows, 0);
    assert_eq!(health.udp[0].active_flows, 0);
}

#[test]
fn backup_only_config_freezes_a_backup_singleton() {
    let context = ClientPathContext::new(
        vec![
            "tcp://127.0.0.1:11105?backup=true&max-tcp-carriers=1"
                .parse::<PathSpec>()
                .expect("backup path"),
        ],
        security(),
        ResourceLimits::default(),
    )
    .expect("context");

    let plan = freeze_reliable_relay_return_plan(&context, TrafficClass::Throughput)
        .now_or_never()
        .expect("a single tier without independent setup can freeze immediately")
        .expect("backup return slot");

    assert_eq!(plan.candidates().len(), 1);
    assert_eq!(plan.trigger_bytes(), 0);
    assert_eq!(plan.candidate_tier(), PathUsage::Backup);
}

#[tokio::test]
async fn manually_disabled_slot_is_excluded_while_suspect_pending_slot_remains() {
    let context = ClientPathContext::new(
        [
            "tcp://127.0.0.1:11106?max-tcp-carriers=1",
            "quic://127.0.0.1:11107",
        ]
        .into_iter()
        .map(|path| path.parse::<PathSpec>().expect("test path"))
        .collect(),
        security(),
        ResourceLimits::default(),
    )
    .expect("context");
    context.set_tcp_endpoint_control(0, ClientTcpEndpointControlState::Disabled);

    let plan = freeze_reliable_relay_return_plan(&context, TrafficClass::Throughput)
        .now_or_never()
        .expect("a single tier without independent setup can freeze immediately")
        .expect("pending QUIC slot remains eligible");

    assert_eq!(plan.candidates().len(), 1);
    assert_eq!(plan.trigger_bytes(), 0);
    assert_eq!(
        plan.candidates()[0],
        ReliableRelayReturnCandidate {
            key: RelayPathKey {
                underlay: UnderlayProtocol::Udp,
                index: 0,
            },
            path_instance_id: None,
            ordinal: 0,
        },
    );
}

#[tokio::test]
async fn disabled_available_slot_falls_back_to_configured_backup_tier() {
    let context = ClientPathContext::new(
        [
            "tcp://127.0.0.1:11108?max-tcp-carriers=1",
            "quic://127.0.0.1:11109?backup=true",
        ]
        .into_iter()
        .map(|path| path.parse::<PathSpec>().expect("test path"))
        .collect(),
        security(),
        ResourceLimits::default(),
    )
    .expect("context");
    context.set_tcp_endpoint_control(0, ClientTcpEndpointControlState::Disabled);

    let plan = freeze_reliable_relay_return_plan(&context, TrafficClass::Throughput)
        .now_or_never()
        .expect("a single tier without independent setup can freeze immediately")
        .expect("enabled backup slot remains eligible");

    assert_eq!(plan.candidate_tier(), PathUsage::Backup);
    assert_eq!(plan.candidates().len(), 1);
    assert_eq!(plan.candidates()[0].key.underlay, UnderlayProtocol::Udp);
    assert_eq!(plan.candidates()[0].path_instance_id, None);
}

#[tokio::test(start_paused = true)]
async fn initial_zero_credit_waits_beyond_carrier_pto_for_target_acceptance() {
    let stream_id = StreamId(90);
    let (mut stream, frames, _commands) = unsettled_initial_stream_for_test(stream_id);
    let settlement = tokio::spawn(async move {
        await_reliable_initial_target_acceptance(&mut stream)
            .await
            .map(|()| stream.max_offset)
    });

    tokio::task::yield_now().await;
    tokio::time::advance(Duration::from_secs(60)).await;
    assert!(
        !settlement.is_finished(),
        "target establishment must not inherit a second carrier-PTO deadline",
    );

    frames
        .send(Ok(Frame::StreamMaxData {
            stream_id,
            max_offset: 4096,
        }))
        .await
        .expect("publish target-established credit");
    assert_eq!(
        settlement
            .await
            .expect("settlement task")
            .expect("logical target acceptance"),
        4096,
    );
}

#[tokio::test]
async fn initial_target_reset_is_terminal_after_zero_credit_admission() {
    let stream_id = StreamId(91);
    let (mut stream, frames, _commands) = unsettled_initial_stream_for_test(stream_id);
    frames
        .send(Ok(Frame::StreamReset {
            stream_id,
            reason: crate::protocol::ResetReason::Refused,
        }))
        .await
        .expect("publish target failure");

    assert!(matches!(
        await_reliable_initial_target_acceptance(&mut stream).await,
        Err(RuntimeError::RemoteReset(
            crate::protocol::ResetReason::Refused
        ))
    ));
}

#[tokio::test]
async fn relay_attach_open_timeout_bounds_pending_connection_setup() {
    let result = relay_path_open_with_deadline(
        tokio::time::Instant::now() + Duration::from_millis(1),
        std::future::pending::<Result<(), RuntimeError>>(),
    )
    .await;

    assert!(matches!(result, Err(RuntimeError::PathOpenTimedOut)));
}

#[test]
fn attachment_refusal_does_not_classify_the_carrier_as_failed() {
    let error = RuntimeError::ReliablePathAttachmentRefused;
    assert!(!stream_open_error_is_path_retryable(&error));
    assert!(!udp_stream_open_error_is_path_retryable(&error));
}

#[test]
fn cold_quic_attachment_budget_covers_serialized_setup_exchanges() {
    let path = "quic://127.0.0.1:11095"
        .parse::<PathSpec>()
        .expect("UDP path");
    let context =
        ClientPathContext::new(vec![path], security(), ResourceLimits::default()).expect("context");
    context.mark_udp_path_probe_success(0, Duration::from_millis(180));
    let key = RelayPathKey {
        underlay: UnderlayProtocol::Udp,
        index: 0,
    };
    let snapshot = context.reliable_path_snapshot(key);
    let timeouts = reliable_relay_attach_open_timeouts(&context, key);

    assert_eq!(timeouts.live, peer_pto_from_snapshot(snapshot));
    assert_eq!(
        timeouts.setup,
        path_open_pto(snapshot, true).saturating_mul(path_open_serialized_exchanges(snapshot)),
    );
    assert!(timeouts.setup > timeouts.live);
}

#[test]
fn initial_setup_and_admission_share_existing_pto_evidence_and_floor() {
    for underlay in [UnderlayProtocol::Tcp, UnderlayProtocol::Udp] {
        let address = if underlay == UnderlayProtocol::Tcp {
            "tcp://127.0.0.1:11095"
        } else {
            "quic://127.0.0.1:11095"
        };
        let path = address.parse::<PathSpec>().unwrap();
        let context =
            ClientPathContext::new(vec![path], security(), ResourceLimits::default()).unwrap();
        let key = RelayPathKey { underlay, index: 0 };
        for observed in [false, true] {
            if observed {
                // Existing probe-success producer supplies the same below-floor
                // sample to both carriers; TCP keeps its existing bootstrap rule.
                match underlay {
                    UnderlayProtocol::Tcp => {
                        context.mark_tcp_path_probe_success(0, Duration::from_millis(180))
                    }
                    UnderlayProtocol::Udp => {
                        context.mark_udp_path_probe_success(0, Duration::from_millis(180))
                    }
                }
            }
            let snapshot = context.reliable_path_snapshot(key);
            let rtt_observed =
                underlay == UnderlayProtocol::Udp && context.reliable_path_rtt_is_observed(key);
            let (setup, admission) = reliable_initial_open_budgets(&context, key, true);
            assert_eq!(admission, path_open_pto(snapshot, rtt_observed));
            assert_eq!(
                setup,
                admission.saturating_mul(path_open_serialized_exchanges(snapshot))
            );
            if underlay == UnderlayProtocol::Tcp {
                assert!(admission >= crate::model::timing::default_transport_pto());
            }
            let (terminal, terminal_basis) = reliable_initial_open_budgets(&context, key, false);
            assert_eq!(terminal_basis, admission);
            assert_eq!(
                terminal,
                crate::model::timing::path_open_timeout(snapshot, rtt_observed)
            );
            assert_eq!(
                reliable_initial_open_timeout(&context, key, false),
                terminal
            );
        }
    }
}

#[test]
fn accepted_retirement_transfers_once_through_explicit_or_product_cleanup() {
    for transfer_to_product in [false, true] {
        let stream_id = StreamId(94);
        let mux_limits = MuxLimits::default();
        let (commands, mut receivers) = reliable_path_command_channels(4);
        let (_frames_tx, frames_rx) = mpsc::channel(4);
        let startup = crate::scheduler::PathSnapshot::new(
            PathId(0),
            UnderlayProtocol::Udp,
            crate::runtime::path::model::default_path_srtt_ms(),
            crate::runtime::path::model::default_path_rate_bps(),
        );
        let carrier = crate::runtime::path::OpenedReliableCarrierStream {
            retirement: None,
            terminal: None,
            terminal_owner: None,
            stream_id,
            path_instance_id: next_carrier_path_instance_id(),
            max_offset: 0,
            lane: TrafficClass::Throughput,
            underlay: UnderlayProtocol::Udp,
            max_frame_payload_bytes: reliable_relay_buffer_len(mux_limits),
            portable_startup: startup,
            startup,
            startup_native_window: None,
            startup_rate_lifetime: None,
            commands,
            mux_limits,
            frames: frames_rx,
        }
        .guard_retirement();
        assert!(try_recv_reliable_path_command(&mut receivers).is_none());

        if transfer_to_product {
            let opened = OpenedRemoteStream::from_opened_carrier(carrier, 0, 0);
            assert!(
                try_recv_reliable_path_command(&mut receivers).is_none(),
                "installing the pending Product owner must leave its carrier live",
            );
            drop(opened);
        } else {
            carrier
                .retire_uncommitted()
                .expect("explicit accepted retirement");
        }

        assert!(matches!(
            try_recv_reliable_path_command(&mut receivers),
            Some(ReliablePathCommand::SendFrame(Frame::StreamDetach { stream_id: id })) if id == stream_id
        ));
        assert!(matches!(
            try_recv_reliable_path_command(&mut receivers),
            Some(ReliablePathCommand::CloseStream(id)) if id == stream_id
        ));
        assert!(
            try_recv_reliable_path_command(&mut receivers).is_none(),
            "the transferred capability must not enqueue a second retirement",
        );
    }
}

#[tokio::test(start_paused = true)]
async fn logical_terminal_survives_outer_deadline_discarding_raw_success() {
    use crate::protocol::SessionId;
    use crate::runtime::path::{ClientStreamTerminalScope, OpenedReliableCarrierStream};
    use futures::FutureExt;

    let stream_id = StreamId(95);
    let (scope, _owner) =
        ClientStreamTerminalScope::for_open(None, SessionId(95), stream_id).unwrap();
    let publisher = scope.pending_input();
    let mux_limits = MuxLimits::default();
    let (commands, mut receivers) = reliable_path_command_channels(4);
    let (_frames_tx, frames_rx) = mpsc::channel(4);
    let startup = crate::scheduler::PathSnapshot::new(
        PathId(0),
        UnderlayProtocol::Udp,
        crate::runtime::path::model::default_path_srtt_ms(),
        crate::runtime::path::model::default_path_rate_bps(),
    );
    let carrier = OpenedReliableCarrierStream {
        retirement: None,
        terminal: Some(publisher.clone()),
        terminal_owner: None,
        stream_id,
        path_instance_id: next_carrier_path_instance_id(),
        max_offset: 0,
        lane: TrafficClass::Throughput,
        underlay: UnderlayProtocol::Udp,
        max_frame_payload_bytes: reliable_relay_buffer_len(mux_limits),
        portable_startup: startup,
        startup,
        startup_native_window: None,
        startup_rate_lifetime: None,
        commands,
        mux_limits,
        frames: frames_rx,
    }
    .guard_retirement();
    let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
    {
        let operation = relay_path_open_with_deadline(deadline, async move {
            std::future::pending::<()>().await;
            Ok(carrier)
        });
        tokio::pin!(operation);
        let opening = scope.complete(operation.as_mut());
        tokio::pin!(opening);
        assert!(opening.as_mut().now_or_never().is_none());
        // The raw accepted value is already in the operation. Neither publishing
        // this reason nor expiry polls the owner; both are ready on its next poll.
        publisher.publish_reset(stream_id, crate::protocol::ResetReason::RemoteClosed);
        tokio::time::advance(Duration::from_secs(10)).await;
        assert!(matches!(
            opening.await,
            Err(RuntimeError::RemoteReset(
                crate::protocol::ResetReason::RemoteClosed
            )),
        ));
    }
    assert!(matches!(
        try_recv_reliable_path_command(&mut receivers),
        Some(ReliablePathCommand::SendFrame(Frame::StreamDetach { stream_id: id })) if id == stream_id
    ));
    assert!(matches!(
        try_recv_reliable_path_command(&mut receivers),
        Some(ReliablePathCommand::CloseStream(id)) if id == stream_id
    ));
    assert!(try_recv_reliable_path_command(&mut receivers).is_none());
}

#[test]
fn dropped_pending_attachment_queues_detach_and_local_close() {
    let stream_id = StreamId(92);
    let (opened, mut receivers) = pending_stream_for_test(stream_id, UnderlayProtocol::Udp, 0);
    drop(opened);

    assert!(matches!(
        try_recv_reliable_path_command(&mut receivers),
        Some(ReliablePathCommand::SendFrame(Frame::StreamDetach { stream_id: id })) if id == stream_id
    ));
    assert!(matches!(
        try_recv_reliable_path_command(&mut receivers),
        Some(ReliablePathCommand::CloseStream(id)) if id == stream_id
    ));
}

#[tokio::test]
async fn explicitly_retired_pending_attachment_detaches_before_local_close() {
    let stream_id = StreamId(93);
    let (opened, mut receivers) = pending_stream_for_test(stream_id, UnderlayProtocol::Udp, 0);
    opened.retire_uncommitted();

    assert!(matches!(
        recv_reliable_path_command(&mut receivers).await,
        Some(ReliablePathCommand::SendFrame(Frame::StreamDetach { stream_id: id })) if id == stream_id
    ));
    assert!(matches!(
        recv_reliable_path_command(&mut receivers).await,
        Some(ReliablePathCommand::CloseStream(id)) if id == stream_id
    ));
}

#[test]
fn dropping_initial_open_attempt_rolls_back_scheduler_load() {
    let path = "tcp://127.0.0.1:11096"
        .parse::<PathSpec>()
        .expect("tcp path");
    let context =
        ClientPathContext::new(vec![path], security(), ResourceLimits::default()).expect("context");
    let mut attempted = Vec::new();
    let stream_id = context
        .allocate_reliable_stream_id()
        .expect("allocate logical stream ID");
    let attempt = reserve_reliable_initial_open_attempt(
        &context,
        stream_id,
        TrafficClass::Throughput,
        PATH_OPEN_SCORE_BYTES,
        &mut attempted,
    )
    .expect("reserve attempt")
    .expect("candidate");
    assert_eq!(
        context.health().lock().expect("path health").tcp[0].active_flows,
        1
    );

    drop(attempt);
    assert_eq!(
        context.health().lock().expect("path health").tcp[0].active_flows,
        0
    );
}

#[test]
fn dropping_pending_attachment_releases_load_before_stream_cleanup() {
    let path = "quic://127.0.0.1:11097"
        .parse::<PathSpec>()
        .expect("udp path");
    let context =
        ClientPathContext::new(vec![path], security(), ResourceLimits::default()).expect("context");
    let key = RelayPathKey {
        underlay: UnderlayProtocol::Udp,
        index: 0,
    };
    let lease = context
        .reserve_relay_path_load(key, TrafficClass::Throughput)
        .expect("load lease");
    let stream_id = StreamId(94);
    let (opened, mut receivers) = pending_stream_for_test(stream_id, UnderlayProtocol::Udp, 0);
    let opened = opened.with_load_lease(lease);

    drop(opened);
    assert_eq!(
        context.health().lock().expect("path health").udp[0].active_flows,
        0
    );
    assert!(matches!(
        try_recv_reliable_path_command(&mut receivers),
        Some(ReliablePathCommand::SendFrame(Frame::StreamDetach { stream_id: id })) if id == stream_id
    ));
}

#[test]
fn initial_open_retry_reuses_one_logical_stream_id() {
    let context = ClientPathContext::new(
        vec![
            "tcp://127.0.0.1:10132?initial-srtt-s=0.02&initial-rate-mbps=100"
                .parse()
                .expect("first path"),
            "tcp://127.0.0.1:10133?initial-srtt-s=0.08&initial-rate-mbps=200"
                .parse()
                .expect("second path"),
        ],
        security(),
        ResourceLimits::default(),
    )
    .expect("context");
    let mut attempted = Vec::new();
    let stream_id = context
        .allocate_reliable_stream_id()
        .expect("allocate logical stream ID");
    let first = reserve_reliable_initial_open_attempt(
        &context,
        stream_id,
        TrafficClass::Latency,
        PATH_OPEN_SCORE_BYTES,
        &mut attempted,
    )
    .expect("first attempt")
    .expect("first candidate");
    let first_key = first.key;
    let first_stream_id = first.stream_id;
    drop(first);

    let second = reserve_reliable_initial_open_attempt(
        &context,
        stream_id,
        TrafficClass::Latency,
        PATH_OPEN_SCORE_BYTES,
        &mut attempted,
    )
    .expect("second attempt")
    .expect("second candidate");
    assert_eq!(first_stream_id, second.stream_id);
    assert_ne!(first_key, second.key);
}

#[tokio::test(start_paused = true)]
async fn stale_prepared_initial_successor_retains_predecessor_until_logical_deadline() {
    for early_decision in [false, true] {
        let context = ClientPathContext::new(
            vec![
                "tcp://127.0.0.1:10132?max-tcp-carriers=1".parse().unwrap(),
                "tcp://127.0.0.1:10133?max-tcp-carriers=1".parse().unwrap(),
            ],
            security(),
            ResourceLimits::default(),
        )
        .unwrap();
        let key = |index| RelayPathKey {
            underlay: UnderlayProtocol::Tcp,
            index,
        };
        let original_instance = next_carrier_path_instance_id();
        let frozen_instance = RelayPathInstance {
            key: key(1),
            path_instance_id: next_carrier_path_instance_id(),
            attachment_id: 0,
        };
        context.install_relay_path_instance_for_test(frozen_instance);
        let stream_id = context.allocate_reliable_stream_id().unwrap();
        let logical = tokio::time::Instant::now() + Duration::from_secs(30);
        let acquisition = crate::runtime::path::InitialOpenAcquisition::new(
            context.session_id,
            stream_id,
            logical,
            2,
        );
        let original = acquisition
            .launch_handle()
            .begin(
                0,
                key(0),
                Duration::from_secs(10),
                if early_decision {
                    Duration::from_secs(1)
                } else {
                    Duration::from_secs(10)
                },
                true,
                None,
            )
            .unwrap()
            .unwrap();
        let backend = original.begin_backend().unwrap();
        backend.bind(original_instance).unwrap();
        backend.submitted().unwrap();
        tokio::time::advance(if early_decision {
            Duration::from_secs(1)
        } else {
            Duration::from_secs(10)
        })
        .await;
        assert!(backend.deadline().unwrap() > tokio::time::Instant::now());
        let candidate = ReliableRelayReturnCandidate {
            ordinal: 1,
            key: key(1),
            path_instance_id: Some(frozen_instance.path_instance_id),
        };
        let attempt = reserve_reliable_initial_plan_attempt(
            &context,
            stream_id,
            TrafficClass::Latency,
            candidate,
        )
        .unwrap();
        context.install_relay_path_instance_for_test(RelayPathInstance {
            path_instance_id: next_carrier_path_instance_id(),
            ..frozen_instance
        });
        let (_abort, registration) = AbortHandle::new_pair();
        let completion = open_initial_candidate(
            &context,
            attempt,
            ReliableRelayOpenSpec::new(
                TargetAddr::Ip(([127, 0, 0, 1], 80).into()),
                TrafficClass::Latency,
            ),
            TrafficClass::Latency,
            candidate,
            1,
            false,
            Some(0),
            acquisition.launch_handle(),
            registration,
        )
        .await;
        assert!(matches!(
            completion.result,
            Err(RuntimeError::ReliablePathRetired)
        ));
        let predecessor =
            acquisition.unstarted_predecessor(completion.candidate.ordinal, completion.predecessor);
        assert_eq!(
            predecessor,
            Some(0),
            "a reservation that never entered cannot orphan original Due ownership"
        );
        assert_eq!(acquisition.started_ordinals(), [0]);
        assert!(
            reserve_reliable_initial_plan_attempt(
                &context,
                stream_id,
                TrafficClass::Latency,
                candidate
            )
            .is_none(),
            "the sole remaining frozen instance cannot be reserved"
        );
        // A stale reservation cannot start a successor. Once traversal is
        // exhausted, the submitted predecessor keeps the caller's existing T.
        assert!(!acquisition.exhaust_successors(predecessor.unwrap()));
        assert_eq!(backend.deadline().unwrap(), logical);
        assert_eq!(acquisition.decision_deadline(0), None);
        if early_decision {
            let original_deadline = original.timing().unwrap().0;
            tokio::time::advance(original_deadline - tokio::time::Instant::now()).await;
        }
        assert_eq!(backend.deadline().unwrap(), logical);
        tokio::time::advance(logical - tokio::time::Instant::now()).await;
        assert!(backend.deadline().unwrap() <= tokio::time::Instant::now());
    }
}

#[tokio::test(start_paused = true)]
async fn renewed_setup_fence_releases_prepared_load_and_keeps_ordinal_available() {
    let context = ClientPathContext::new(
        vec![
            "tcp://127.0.0.1:10134?max-tcp-carriers=1".parse().unwrap(),
            "tcp://127.0.0.1:10135?max-tcp-carriers=1".parse().unwrap(),
        ],
        security(),
        ResourceLimits::default(),
    )
    .unwrap();
    let key = |index| RelayPathKey {
        underlay: UnderlayProtocol::Tcp,
        index,
    };
    let frozen_instance = RelayPathInstance {
        key: key(1),
        path_instance_id: next_carrier_path_instance_id(),
        attachment_id: 0,
    };
    context.install_relay_path_instance_for_test(frozen_instance);
    let stream_id = context.allocate_reliable_stream_id().unwrap();
    let pto = crate::model::timing::default_transport_pto();
    let setup = pto.saturating_mul(path_open_serialized_exchanges(None));
    let acquisition = crate::runtime::path::InitialOpenAcquisition::new(
        context.session_id,
        stream_id,
        tokio::time::Instant::now() + Duration::from_secs(30),
        2,
    );
    let original = acquisition
        .launch_handle()
        .begin(0, key(0), setup, pto, true, None)
        .unwrap()
        .unwrap();
    let backend = original.begin_backend().unwrap();
    backend.bind(next_carrier_path_instance_id()).unwrap();
    backend.submitted().unwrap();
    tokio::time::advance(pto).await;
    let launch = acquisition.launch_handle();
    let candidate = ReliableRelayReturnCandidate {
        ordinal: 1,
        key: key(1),
        path_instance_id: Some(frozen_instance.path_instance_id),
    };
    let attempt = reserve_reliable_initial_plan_attempt(
        &context,
        stream_id,
        TrafficClass::Latency,
        candidate,
    )
    .unwrap();
    assert_eq!(context.health().lock().unwrap().tcp[1].active_flows, 1);
    let retry = original.begin_backend().unwrap();
    let (_abort, registration) = AbortHandle::new_pair();
    let completion = open_initial_candidate(
        &context,
        attempt,
        ReliableRelayOpenSpec::new(
            TargetAddr::Ip(([127, 0, 0, 1], 80).into()),
            TrafficClass::Latency,
        ),
        TrafficClass::Latency,
        candidate,
        1,
        false,
        Some(0),
        launch,
        registration,
    )
    .await;
    assert!(matches!(completion.result, Ok(None)));
    assert_eq!(context.health().lock().unwrap().tcp[1].active_flows, 0);
    assert_eq!(acquisition.started_ordinals(), [0]);
    assert_eq!(
        acquisition.unstarted_predecessor(candidate.ordinal, completion.predecessor),
        Some(0)
    );
    assert_eq!(
        acquisition.decision_deadline(0),
        Some(original.timing().unwrap().0)
    );
    let reserved_again = reserve_reliable_initial_plan_attempt(
        &context,
        stream_id,
        TrafficClass::Latency,
        candidate,
    )
    .unwrap();
    retry.bind(next_carrier_path_instance_id()).unwrap();
    retry.submitted().unwrap();
    assert!(
        acquisition
            .launch_handle()
            .begin(1, key(1), setup, pto, false, Some(0))
            .unwrap()
            .is_some()
    );
    assert_eq!(acquisition.started_ordinals(), [0, 1]);
    drop(reserved_again);
    assert_eq!(context.health().lock().unwrap().tcp[1].active_flows, 0);
}

#[tokio::test(start_paused = true)]
async fn initial_open_ranks_the_elected_standbys_even_if_regular_discovery_is_nonempty() {
    for lane in [TrafficClass::Throughput, TrafficClass::Latency] {
        let context = ClientPathContext::new(
            [
                "tcp://127.0.0.1:11151?max-tcp-carriers=1",
                "tcp://127.0.0.1:11152?backup=true&max-tcp-carriers=1",
                "quic://127.0.0.1:11153?backup=true",
            ]
            .into_iter()
            .map(|s| s.parse::<PathSpec>().unwrap())
            .collect(),
            security(),
            ResourceLimits::default(),
        )
        .unwrap();
        let live = RelayPathInstance {
            key: RelayPathKey {
                underlay: UnderlayProtocol::Udp,
                index: 0,
            },
            path_instance_id: next_carrier_path_instance_id(),
            attachment_id: 0,
        };
        context.install_relay_path_instance_for_test(live);
        let (whole, admission) = reliable_initial_open_budgets(
            &context,
            RelayPathKey {
                underlay: UnderlayProtocol::Tcp,
                index: 0,
            },
            true,
        );
        let election = freeze_reliable_relay_return_plan(&context, lane);
        tokio::pin!(election);
        assert!(futures::poll!(&mut election).is_pending());
        tokio::time::advance(whole - admission).await;
        let plan = election.await.unwrap();
        assert_eq!(plan.candidate_tier(), PathUsage::Backup);
        let frozen = plan.candidates();
        assert_eq!(frozen.len(), 2);
        assert_eq!(frozen[0].path_instance_id, None);
        let order = context.initial_open_order(frozen, lane);
        assert_eq!(order, [frozen[1], frozen[0]]);
        let held =
            reserve_reliable_initial_plan_attempt(&context, StreamId(1), lane, order[0]).unwrap();
        assert_eq!(held.key, live.key);
        assert_eq!(order[0].ordinal, 1);
        assert_eq!(frozen[0].ordinal, 0);
    }
}

#[tokio::test]
async fn initial_open_promotes_recoverable_carriers_without_crossing_cost_or_identity() {
    for (suffix, promote) in [("", true), ("&expensive=true", false)] {
        let context = ClientPathContext::new(
            [
                "tcp://127.0.0.1:11154?max-tcp-carriers=1".to_owned(),
                format!("tcp://127.0.0.1:11155?max-tcp-carriers=1{suffix}"),
            ]
            .into_iter()
            .map(|s| s.parse::<PathSpec>().unwrap())
            .collect(),
            security(),
            ResourceLimits::default(),
        )
        .unwrap();
        let endpoint = RelayPathInstance {
            key: RelayPathKey {
                underlay: UnderlayProtocol::Tcp,
                index: 1,
            },
            path_instance_id: next_carrier_path_instance_id(),
            attachment_id: 0,
        };
        let lane = TrafficClass::Latency;
        let pending = freeze_reliable_relay_return_plan(&context, lane)
            .await
            .unwrap();
        assert_eq!(
            context.initial_open_order(pending.candidates(), lane),
            pending.candidates()
        );
        context.install_relay_path_instance_for_test(endpoint);
        context.set_tcp_endpoint_control(1, ClientTcpEndpointControlState::Suspect);
        let frozen = freeze_reliable_relay_return_plan(&context, lane)
            .await
            .unwrap();
        for plan in [&pending, &frozen] {
            let order = context.initial_open_order(plan.candidates(), lane);
            assert_eq!(order[0].key.index, usize::from(promote));
        }
        let replacement = RelayPathInstance {
            path_instance_id: next_carrier_path_instance_id(),
            ..endpoint
        };
        context.install_relay_path_instance_for_test(replacement);
        assert!(
            reserve_reliable_initial_plan_attempt(
                &context,
                StreamId(2),
                lane,
                frozen.candidates()[1]
            )
            .is_none()
        );
    }
}

#[tokio::test]
async fn positive_grant_cannot_elect_an_already_replaced_output() {
    for underlay in [UnderlayProtocol::Tcp, UnderlayProtocol::Udp] {
        let c = cold_regular_context(false);
        let (opened, _commands) = pending_stream_for_test(StreamId(73), underlay, 0);
        let key = RelayPathKey { underlay, index: 0 };
        let instance = RelayPathInstance {
            key,
            path_instance_id: opened.path_instance_id(),
            attachment_id: 1,
        };
        c.install_relay_path_instance_for_test(instance);
        let candidate = ReliableRelayReturnCandidate {
            key,
            ordinal: 0,
            path_instance_id: Some(instance.path_instance_id),
        };
        assert!(initial_credit_is_current(&c, candidate, &opened));
        c.install_relay_path_instance_for_test(RelayPathInstance {
            path_instance_id: next_carrier_path_instance_id(),
            ..instance
        });
        assert!(!initial_credit_is_current(&c, candidate, &opened));
        assert!(!initial_credit_is_current(
            &c,
            ReliableRelayReturnCandidate {
                path_instance_id: None,
                ..candidate
            },
            &opened
        ));
    }
}

fn cold_regular_context(backup: bool) -> ClientPathContext {
    let extra = if backup { "&backup=true" } else { "" };
    let quic = if backup { "?backup=true" } else { "" };
    ClientPathContext::new(
        [
            format!("tcp://127.0.0.1:11137?max-tcp-carriers=1{extra}"),
            format!("quic://127.0.0.1:11138{quic}"),
        ]
        .into_iter()
        .map(|s| s.parse::<PathSpec>().unwrap())
        .collect(),
        security(),
        ResourceLimits::default(),
    )
    .unwrap()
}

#[tokio::test(start_paused = true)]
async fn independent_join_waits_for_a_sibling_before_reserving_any_stream_slot() {
    for backup in [false, true] {
        let context = cold_regular_context(backup);
        let _owner = context.track_carrier_maintenance();
        let pending = freeze_reliable_relay_return_plan(&context, TrafficClass::Latency);
        tokio::pin!(pending);
        assert!(futures::poll!(&mut pending).is_pending());
        let key = RelayPathKey {
            underlay: UnderlayProtocol::Udp,
            index: 0,
        };
        let instance = next_carrier_path_instance_id();
        context.publish_udp_join_for_test(key.index, PathId(47), instance);
        let plan = pending
            .as_mut()
            .now_or_never()
            .expect("join wakes election")
            .unwrap();
        assert_eq!(
            plan.candidate_tier(),
            if backup {
                PathUsage::Backup
            } else {
                PathUsage::Available
            }
        );
        assert_eq!(plan.candidates().len(), 2);
        assert_eq!(plan.candidates()[0].path_instance_id, None);
        assert_eq!(plan.candidates()[1].path_instance_id, Some(instance));
        let ordered = context.initial_open_order(plan.candidates(), TrafficClass::Latency);
        assert_eq!(ordered[0].key, key);
        let health = context.health().lock().unwrap();
        assert_eq!(health.tcp[0].active_flows, 0);
        assert_eq!(health.udp[0].active_flows, 0);
    }
}

#[tokio::test(start_paused = true)]
async fn independent_join_keeps_the_first_bound_across_rechecks() {
    let context = cold_regular_context(false);
    let _owner = context.track_carrier_maintenance();
    let duration = [UnderlayProtocol::Tcp, UnderlayProtocol::Udp]
        .into_iter()
        .map(|underlay| {
            let (total, admission) =
                reliable_initial_open_budgets(&context, RelayPathKey { underlay, index: 0 }, true);
            total - admission
        })
        .min()
        .unwrap();
    assert!(duration > Duration::ZERO);
    let pending = freeze_reliable_relay_return_plan(&context, TrafficClass::Throughput);
    tokio::pin!(pending);
    assert!(futures::poll!(&mut pending).is_pending());
    tokio::time::advance(duration / 2).await;
    context.path_control_committed();
    assert!(futures::poll!(&mut pending).is_pending());
    tokio::time::advance(duration - duration / 2).await;
    let answer = pending.as_mut().now_or_never().unwrap().unwrap();
    assert_eq!(answer.candidates().len(), 2);
    assert!(
        answer
            .candidates()
            .iter()
            .all(|c| c.path_instance_id.is_none())
    );
}

#[tokio::test(start_paused = true)]
async fn independent_join_progress_returns_to_demand_on_last_owner_drop() {
    let context = cold_regular_context(false);
    let now = tokio::time::Instant::now();
    let opening = || freeze_reliable_relay_return_plan(&context, TrafficClass::Latency);
    assert!(opening().now_or_never().unwrap().is_ok());
    let first = context.track_carrier_maintenance();
    let last = context.track_carrier_maintenance();
    let mut wait = Box::pin(opening());
    assert!(futures::poll!(&mut wait).is_pending());
    drop(first);
    assert!(futures::poll!(&mut wait).is_pending());
    drop(last);
    assert!(wait.await.is_ok());
    assert_eq!(now, tokio::time::Instant::now());
}

#[tokio::test(start_paused = true)]
async fn independent_join_setup_failure_and_caller_timeout_release_election() {
    let context = cold_regular_context(false);
    let _owner = context.track_carrier_maintenance();
    let until = tokio::time::Instant::now() + Duration::from_millis(1);
    let pending = tokio::time::timeout_at(
        until,
        freeze_reliable_relay_return_plan(&context, TrafficClass::Latency),
    );
    assert!(pending.await.is_err());
    let pending = freeze_reliable_relay_return_plan(&context, TrafficClass::Latency);
    tokio::pin!(pending);
    assert!(futures::poll!(&mut pending).is_pending());
    context.set_tcp_endpoint_control(0, ClientTcpEndpointControlState::Suspect);
    let plan = pending.as_mut().now_or_never().unwrap().unwrap();
    assert_eq!(plan.candidate_tier(), PathUsage::Available);
    let health = context.health().lock().unwrap();
    assert_eq!(health.tcp[0].active_flows, 0);
    assert_eq!(health.udp[0].active_flows, 0);
}

#[test]
fn return_plan_keeps_a_ready_last_slot_at_the_wire_boundary() {
    let last = next_carrier_path_instance_id();
    for count in [255, 256] {
        let keys = (0..count)
            .map(|index| RelayPathKey {
                underlay: UnderlayProtocol::Tcp,
                index,
            })
            .collect::<Vec<_>>();
        let mut slots = keys
            .iter()
            .copied()
            .map(|key| (key, None))
            .collect::<Vec<_>>();
        slots[count - 1].1 = Some(last);
        bound_return_slots(&mut slots, &keys, |_, id| id == Some(last));
        let plan = ReliableRelayReturnPlan::new(1, PathUsage::Available, slots).unwrap();
        assert_eq!(plan.candidates().len(), 255);
        let at = if count == 255 { 254 } else { 0 };
        assert_eq!(plan.candidates()[at].key, keys[count - 1]);
        assert_eq!(plan.candidates()[at].path_instance_id, Some(last));
    }
}

#[tokio::test]
async fn quic_open_metrics_yield_to_real_control_pressure_but_preserve_closure() {
    let (opened, mut rx) = pending_stream_for_test(StreamId(35), UnderlayProtocol::Udp, 0);
    let stream = opened.stream();
    let metrics = crate::runtime::path::model::path_startup_metrics(
        &"quic://127.0.0.1:4120".parse().unwrap(),
        PathId(0),
        crate::protocol::PathMetricDirection::ClientToServer,
    );
    let mut queued = 0;
    loop {
        match stream.try_enqueue_request_control_frame(Frame::Ping { nonce: queued }) {
            Ok(()) => queued += 1,
            Err(RuntimeError::SenderServiceBlocked) => break,
            Err(err) => panic!("unexpected queue result {err}"),
        }
    }
    assert!(queued > 0);
    publish_quic_open_metrics(stream, metrics).unwrap();
    // An advisory miss neither displaces existing frames nor changes
    // the contract for reliable control.
    assert!(matches!(
        stream.try_enqueue_request_control_frame(Frame::StreamFin {
            stream_id: stream.stream_id,
            final_offset: 0
        }),
        Err(RuntimeError::SenderServiceBlocked)
    ));
    for i in 0..queued {
        assert!(matches!(try_recv_reliable_path_command(&mut rx),
            Some(ReliablePathCommand::SendFrame(Frame::Ping{nonce}))if nonce==i));
    }
    assert!(try_recv_reliable_path_command(&mut rx).is_none());
    publish_quic_open_metrics(stream, metrics).unwrap();
    assert!(matches!(try_recv_reliable_path_command(&mut rx),
        Some(ReliablePathCommand::SendFrame(Frame::PathMetrics{metrics:m}))if m==metrics));
    drop(rx);
    assert!(matches!(
        publish_quic_open_metrics(stream, metrics),
        Err(RuntimeError::ReliablePathSessionClosed)
    ));
}

#[test]
fn opening_diagnostics_use_the_codec_width_at_the_exact_boundary() {
    use crate::protocol::codec::{CodecLimits, encode_frame};
    for path in [
        "tcp://127.0.0.1:4122?max-tcp-carriers=1",
        "quic://127.0.0.1:4123",
    ] {
        let metrics = crate::runtime::path::model::path_startup_metrics(
            &path.parse().unwrap(),
            PathId(0),
            crate::protocol::PathMetricDirection::ClientToServer,
        );
        for size in [120, 126, 127, 128] {
            let limits = CodecLimits {
                max_frame_bytes: size,
                max_payload_bytes: 64,
                ..CodecLimits::default()
            };
            let fits = crate::runtime::path::model::path_metrics_fit(metrics, limits);
            assert_eq!(fits, size >= 127);
            assert_eq!(
                fits,
                encode_frame(&Frame::PathMetrics { metrics }, limits).is_ok()
            );
        }
    }
}

#[tokio::test(start_paused = true)]
async fn delivery_watch_uses_measured_service_after_admission_and_preserves_cold_setup() {
    use crate::model::timing::{PeerTiming, default_transport_pto};
    use crate::protocol::SessionId;
    use crate::runtime::path::InitialOpenAcquisition;
    let context = ClientPathContext::new(
        [
            "tcp://127.0.0.1:11131?max-tcp-carriers=1",
            "tcp://127.0.0.1:11132?max-tcp-carriers=1",
        ]
        .into_iter()
        .map(|s| s.parse::<PathSpec>().unwrap())
        .collect(),
        security(),
        ResourceLimits::default(),
    )
    .unwrap();
    let member = RelayPathInstance {
        key: RelayPathKey {
            underlay: UnderlayProtocol::Tcp,
            index: 0,
        },
        path_instance_id: next_carrier_path_instance_id(),
        attachment_id: 0,
    };
    context.install_relay_path_instance_for_test(member);
    context.health().lock().unwrap().tcp[0].set_peer_timing_for_test(40.0, 5.0);
    // The test clock uses real Instant for the measurement and Tokio for
    // opening. Place admission after the measurement on both clocks.
    tokio::time::advance(Duration::from_secs(1)).await;
    let start = tokio::time::Instant::now();
    let prior = default_transport_pto();
    let measured = PeerTiming::new(40.0, 5.0).pto();
    let deadline = start + prior * 5;
    let owner = InitialOpenAcquisition::new(SessionId(1107), StreamId(11), deadline, 2);
    let primary = owner
        .launch_handle()
        .begin(0, member.key, prior * 3, prior, true, None)
        .unwrap()
        .unwrap();
    let backend = primary.begin_backend().unwrap();
    backend.bind(member.path_instance_id).unwrap();
    assert_eq!(backend.deadline().unwrap(), start + prior * 3);
    backend.submitted().unwrap();
    assert_eq!(backend.admission().unwrap(), deadline);
    let mut watch = GrantDelivery::default();
    let Some(GrantOpportunity::CheckAt(due)) = watch.next(&context, &owner, deadline) else {
        panic!("observe the admitted channel")
    };
    assert_eq!(due, start + measured);
    assert!(due < start + prior);
    tokio::time::advance(measured).await;
    // The fixture has timing but no actual writer. Failed proof admission
    // cannot advance the frozen candidate pass or start a new CREATE.
    assert!(
        matches!(watch.next(&context,&owner,deadline),Some(GrantOpportunity::CheckAt(t)) if t>due)
    );
    assert!(owner.admission_blocks_entry());
    assert_eq!(backend.deadline().unwrap(), deadline);
    assert_eq!(primary.timing().unwrap(), (start + prior * 3, prior * 3));
}
