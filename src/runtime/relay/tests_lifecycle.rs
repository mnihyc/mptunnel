use super::*;
use crate::config::{ClientSecurityConfig, ResourceLimits, SharedSecret};
use crate::model::path::{RelayPathInstance, next_carrier_path_instance_id};
use crate::protocol::{PathId, PathUsage, StreamAttachmentPhase, TargetAddr};
use crate::runtime::path::commands::{
    ReliablePathCommand, ReliablePathCommandSender, recv_reliable_path_command,
    reliable_path_command_channels, try_recv_reliable_path_command,
};
use crate::runtime::relay::io::accepted_copy_wake_is_due;
use crate::runtime::stream::{
    ReliablePathStream, ReliablePathStreamOutput, ReliableRelayRemoteInput,
};
use crate::transport::PathSpec;
use std::time::Duration;

fn test_stream(
    stream_id: StreamId,
    underlay: UnderlayProtocol,
    path_index: usize,
    commands: ReliablePathCommandSender,
    lane: TrafficClass,
) -> ReliablePathStream {
    let (_frames_tx, frames_rx) = mpsc::channel(1);
    ReliablePathStream {
        stream_id,
        max_offset: MuxLimits::default().max_stream_window_bytes,
        lane,
        underlay,
        max_frame_payload_bytes: reliable_relay_buffer_len(MuxLimits::default()),
        output: ReliablePathStreamOutput::fixed(
            underlay,
            PathId(path_index as u16),
            commands,
            MuxLimits::default(),
        ),
        frames: frames_rx.into(),
    }
}

fn singleton_return_plan(remotes: &ReliableRelayRemoteSet) -> ClientReliableReturnPlan {
    let opening = remotes.paths[0].instance();
    ClientReliableReturnPlan::from_initial_open(
        ReliableRelayOpenedStartup {
            plan: Arc::new(
                ReliableRelayReturnPlan::new(
                    0,
                    PathUsage::Available,
                    vec![(opening.key, Some(opening.path_instance_id))],
                )
                .expect("singleton return plan"),
            ),
            opening_ordinal: 0,
            failed_ordinals: Vec::new(),
        },
        opening,
    )
    .expect("singleton client return state")
}

fn relay_key(underlay: UnderlayProtocol, index: usize) -> RelayPathKey {
    RelayPathKey { underlay, index }
}

#[tokio::test]
async fn restart_unbound_startup_candidate_cannot_recreate_missing_stream() {
    use crate::protocol::{SessionId, StreamDemandHint};
    use crate::runtime::path::{
        ServerLocalPathProperties, ServerStreamOpenRequest, ServerStreamPathAttachment,
    };
    use crate::runtime::stream::{ServerReliableStreamOpen, ServerReliableStreamRegistry};

    // An accepted stream has not reached h when its server loses all state.
    // A configured but previously unbound candidate then becomes ready.
    for underlay in [UnderlayProtocol::Tcp, UnderlayProtocol::Udp] {
        let stream_id = StreamId(620);
        let first_key = relay_key(UnderlayProtocol::Tcp, 0);
        let later_key = relay_key(underlay, 1);
        let (commands, _receivers) = reliable_path_command_channels(8);
        let first = OpenedRemoteStream::pending(
            test_stream(
                stream_id,
                first_key.underlay,
                first_key.index,
                commands,
                TrafficClass::Latency,
            ),
            first_key.index,
        );
        let (remotes, _remote_input) = ReliableRelayRemoteSet::new(first, 8);
        let first_instance = remotes.paths[0].instance();
        let plan = Arc::new(
            ReliableRelayReturnPlan::new(
                58_400,
                PathUsage::Available,
                vec![
                    (first_key, Some(first_instance.path_instance_id)),
                    (later_key, None),
                ],
            )
            .expect("frozen plan includes not-yet-bound configured slot"),
        );
        let mut startup = ClientReliableReturnPlan::from_initial_open(
            ReliableRelayOpenedStartup {
                plan: plan.clone(),
                opening_ordinal: 0,
                failed_ordinals: Vec::new(),
            },
            first_instance,
        )
        .expect("already accepted client stream");
        assert!(!startup.observe_response_frontier(0));
        drop(remotes);
        let later_instance = RelayPathInstance {
            key: later_key,
            path_instance_id: next_carrier_path_instance_id(),
            attachment_id: 2,
        };
        let ordinal = startup
            .begin_candidate_for_open(later_key, Some(later_instance.path_instance_id))
            .expect("disconnected recovery still assigns a STARTUP ordinal");
        assert_eq!(ordinal, 1);

        let registry = Arc::new(ServerReliableStreamRegistry::new(8));
        let session_id = SessionId(620);
        let registration = registry.path_port().register_test_carrier_path(
            session_id,
            underlay,
            PathId(1),
            ServerLocalPathProperties::default(),
        );
        let (commands, _receivers) = reliable_path_command_channels(8);
        let outcome = registry
            .open_or_attach(ServerStreamOpenRequest {
                session_id,
                stream_id,
                target: TargetAddr::Ip(([127, 0, 0, 1], 80).into()),
                initial_demand: StreamDemandHint::Latency,
                return_plan: plan.wire(StreamAttachmentPhase::Startup, ordinal),
                attachment: ServerStreamPathAttachment {
                    path_registration: registration,
                    commands,
                    max_frame_payload_bytes: MuxLimits::default().max_payload_bytes,
                },
                mux_limits: MuxLimits::default(),
            })
            .expect("valid later enrollment returns a stream-local outcome");
        assert!(
            matches!(
                outcome,
                ServerReliableStreamOpen::Terminal(crate::protocol::ResetReason::RemoteClosed)
            ),
            "enrollment of an accepted stream requires retained server state"
        );
    }
}

#[tokio::test]
async fn restart_terminal_reset_is_propagated_by_recovery_open() {
    for underlay in [UnderlayProtocol::Tcp, UnderlayProtocol::Udp] {
        let stream_id = StreamId(617);
        let (commands, _receivers) = reliable_path_command_channels(8);
        let initial = OpenedRemoteStream::pending(
            test_stream(stream_id, underlay, 0, commands, TrafficClass::Latency),
            0,
        );
        let (mut remotes, _remote_input) = ReliableRelayRemoteSet::new(initial, 8);
        let old_instance = remotes.paths[0].instance();
        drop(
            remotes
                .remove_path_instance(old_instance)
                .expect("carrier lost"),
        );
        assert!(remotes.is_empty());
        let mut send_stream = ReliableSendStream::new(stream_id, MuxLimits::default());
        let mut last_progress = Instant::now();
        let terminal = RuntimeError::RemoteReset(crate::protocol::ResetReason::RemoteClosed);
        assert!(!relay_path_open_error_is_retryable(underlay, &terminal));

        let result = try_handle_additional_path_open_result(
            stream_id,
            &mut remotes,
            &mut send_stream,
            false,
            TrafficClass::Latency,
            RelayAdditionalPathOpenResult {
                key: relay_key(underlay, 0),
                generation: next_relay_additional_path_open_generation(),
                mode: ReliableRelayAttachMode::Recovery,
                startup_ordinal: None,
                startup_expected_instance: None,
                result: Err(terminal),
            },
            0,
            &mut last_progress,
        );
        assert!(
            matches!(
                result,
                Err(RuntimeError::RemoteReset(
                    crate::protocol::ResetReason::RemoteClosed
                ))
            ),
            "terminal stream reset must stop recovery for {underlay:?}"
        );
        assert!(
            remotes.is_empty(),
            "terminal result does not attach a new path"
        );
    }
}

#[tokio::test]
async fn restart_terminal_reset_survives_obsolete_open_generation() {
    for underlay in [UnderlayProtocol::Tcp, UnderlayProtocol::Udp] {
        let stream_id = StreamId(618);
        let (commands, _receivers) = reliable_path_command_channels(8);
        let initial = OpenedRemoteStream::pending(
            test_stream(stream_id, underlay, 0, commands, TrafficClass::Latency),
            0,
        );
        let (mut remotes, _remote_input) = ReliableRelayRemoteSet::new(initial, 8);
        let mut startup = singleton_return_plan(&remotes);
        let mut send_stream = ReliableSendStream::new(stream_id, MuxLimits::default());
        let mut last_progress = Instant::now();
        let mut pending = HashMap::new();
        let (tx, mut rx) = mpsc::channel(1);
        tx.send(RelayAdditionalPathOpenResult {
            key: relay_key(underlay, 0),
            generation: next_relay_additional_path_open_generation(),
            mode: ReliableRelayAttachMode::Recovery,
            startup_ordinal: None,
            startup_expected_instance: None,
            result: Err(RuntimeError::RemoteReset(
                crate::protocol::ResetReason::RemoteClosed,
            )),
        })
        .await
        .expect("completed cancelled-generation result");
        assert!(matches!(
            try_drain_completed_additional_path_opens(
                stream_id,
                &mut startup,
                &mut remotes,
                &mut send_stream,
                false,
                TrafficClass::Latency,
                &mut pending,
                &mut rx,
                &mut last_progress,
            ),
            Err(RuntimeError::RemoteReset(
                crate::protocol::ResetReason::RemoteClosed
            ))
        ));
        assert_eq!(
            remotes.paths.len(),
            1,
            "reset does not fabricate carrier failure"
        );
    }
}

#[tokio::test]
async fn accepted_result_keeps_routed_reset_across_obsolete_generation() {
    use crate::protocol::{ResetReason, SessionId};
    use crate::runtime::path::{ClientStreamTerminalScope, OpenedReliableCarrierStream};

    for underlay in [UnderlayProtocol::Tcp, UnderlayProtocol::Udp] {
        let stream_id = StreamId(619);
        let (scope, _owner) =
            ClientStreamTerminalScope::for_open(None, SessionId(619), stream_id).unwrap();
        let publisher = scope.pending_input();
        let (commands, _receivers) = reliable_path_command_channels(8);
        let initial = OpenedRemoteStream::pending(
            test_stream(stream_id, underlay, 0, commands, TrafficClass::Latency),
            0,
        );
        let (mut remotes, _remote_input) = ReliableRelayRemoteSet::new(initial, 8);
        let mut startup = singleton_return_plan(&remotes);
        let mut send_stream = ReliableSendStream::new(stream_id, MuxLimits::default());
        let mut last_progress = Instant::now();
        let mut pending = HashMap::new();
        let (commands, mut retired) = reliable_path_command_channels(8);
        let (_frames_tx, frames_rx) = mpsc::channel(4);
        let mux_limits = MuxLimits::default();
        let snapshot = crate::scheduler::PathSnapshot::new(
            PathId(1),
            underlay,
            crate::runtime::path::model::default_path_srtt_ms(),
            crate::runtime::path::model::default_path_rate_bps(),
        );
        let accepted = OpenedReliableCarrierStream {
            retirement: None,
            terminal: Some(publisher.clone()),
            terminal_owner: None,
            stream_id,
            path_instance_id: next_carrier_path_instance_id(),
            max_offset: 0,
            lane: TrafficClass::Latency,
            underlay,
            max_frame_payload_bytes: reliable_relay_buffer_len(mux_limits),
            portable_startup: snapshot,
            startup: snapshot,
            startup_native_window: None,
            startup_rate_lifetime: None,
            commands,
            mux_limits,
            frames: frames_rx,
        }
        .guard_retirement();
        let accepted = OpenedRemoteStream::from_opened_carrier(accepted, 1, 0);
        let (tx, mut rx) = mpsc::channel(1);
        assert!(
            tx.send(RelayAdditionalPathOpenResult {
                key: relay_key(underlay, 1),
                generation: next_relay_additional_path_open_generation(),
                mode: ReliableRelayAttachMode::Recovery,
                startup_ordinal: None,
                startup_expected_instance: Some(next_carrier_path_instance_id()),
                result: Ok(accepted),
            })
            .await
            .is_ok(),
            "raw success is published before a terminal arrives"
        );
        publisher.publish_reset(stream_id, ResetReason::RemoteClosed);
        assert!(matches!(
            try_drain_completed_additional_path_opens(
                stream_id,
                &mut startup,
                &mut remotes,
                &mut send_stream,
                false,
                TrafficClass::Latency,
                &mut pending,
                &mut rx,
                &mut last_progress,
            ),
            Err(RuntimeError::RemoteReset(ResetReason::RemoteClosed)),
        ));
        assert_eq!(
            remotes.paths.len(),
            1,
            "terminal does not replace an independent carrier membership"
        );
        assert!(matches!(
            try_recv_reliable_path_command(&mut retired),
            Some(ReliablePathCommand::SendFrame(Frame::StreamDetach { stream_id: id })) if id == stream_id
        ));
        assert!(matches!(
            try_recv_reliable_path_command(&mut retired),
            Some(ReliablePathCommand::CloseStream(id)) if id == stream_id
        ));
        assert!(try_recv_reliable_path_command(&mut retired).is_none());
        assert!(matches!(
            scope.reset_error(),
            Some(RuntimeError::RemoteReset(ResetReason::RemoteClosed))
        ));
    }
}

fn accepted_two_candidate_return_plan(
    stream_id: StreamId,
) -> (
    ClientReliableReturnPlan,
    ReliableRelayRemoteSet,
    ReliableRelayRemoteInput,
    RelayPathInstance,
) {
    let first_key = relay_key(UnderlayProtocol::Tcp, 0);
    let second_key = relay_key(UnderlayProtocol::Udp, 0);
    let (first_commands, _first_receivers) = reliable_path_command_channels(8);
    let first = OpenedRemoteStream::pending(
        test_stream(
            stream_id,
            first_key.underlay,
            first_key.index,
            first_commands,
            TrafficClass::Throughput,
        ),
        first_key.index,
    );
    let first_path_instance_id = first.path_instance_id();
    let (second_commands, _second_receivers) = reliable_path_command_channels(8);
    let second = OpenedRemoteStream::pending(
        test_stream(
            stream_id,
            second_key.underlay,
            second_key.index,
            second_commands,
            TrafficClass::Throughput,
        ),
        second_key.index,
    );
    let plan = Arc::new(
        ReliableRelayReturnPlan::new(
            58_400,
            PathUsage::Available,
            vec![
                (first_key, Some(first_path_instance_id)),
                (second_key, None),
            ],
        )
        .expect("two-candidate return plan"),
    );
    let startup = ReliableRelayOpenedStartup {
        plan,
        opening_ordinal: 0,
        failed_ordinals: Vec::new(),
    };
    let (mut remotes, _remote_input) = ReliableRelayRemoteSet::new(first, 8);
    let opening = remotes.paths[0].instance();
    let mut return_plan =
        ClientReliableReturnPlan::from_initial_open(startup, opening).expect("client return state");
    assert_eq!(
        return_plan.begin_candidate_for_open(second_key, None),
        Some(1),
    );
    assert_eq!(
        remotes.attach_candidate(second),
        ReliableRelayAttachOutcome::Attached,
    );
    let second_instance = remotes
        .path_instance_for_key(second_key)
        .expect("committed second attachment");
    return_plan
        .settle_accepted(1, second_instance)
        .expect("settle second startup candidate");
    (return_plan, remotes, _remote_input, second_instance)
}

async fn expect_return_plan_final(
    receivers: &mut crate::runtime::path::commands::ReliablePathCommandReceivers,
    stream_id: StreamId,
    expected: &[u8],
) {
    for _ in 0..8 {
        let command = recv_reliable_path_command(receivers)
            .await
            .expect("request control command");
        if let ReliablePathCommand::SendFrame(Frame::StreamReturnPlanFinal {
            stream_id: actual_stream_id,
            retained_ordinals,
        }) = command
        {
            assert_eq!(actual_stream_id, stream_id);
            assert_eq!(retained_ordinals, expected);
            return;
        }
    }
    panic!("STREAM_RETURN_PLAN_FINAL was not queued");
}

#[test]
fn immutable_return_plan_preserves_ordinals_tier_and_wire_phase() {
    let tcp = relay_key(UnderlayProtocol::Tcp, 0);
    let quic = relay_key(UnderlayProtocol::Udp, 0);
    let plan = ReliableRelayReturnPlan::new(
        58_400,
        PathUsage::Available,
        vec![(tcp, Some(next_carrier_path_instance_id())), (quic, None)],
    )
    .expect("return plan");

    assert_eq!(plan.candidates()[0].ordinal, 0);
    assert_eq!(plan.candidates()[1].ordinal, 1);
    assert_eq!(plan.candidates()[1].path_instance_id, None);
    assert_eq!(plan.candidate_tier(), PathUsage::Available);
    assert_eq!(
        plan.wire(StreamAttachmentPhase::Startup, 1),
        crate::protocol::StreamReturnPlan {
            trigger_bytes: 58_400,
            candidate_total: 2,
            candidate_tier: PathUsage::Available,
            phase: StreamAttachmentPhase::Startup,
            candidate_ordinal: 1,
        },
    );
}

#[test]
fn backup_only_singleton_preserves_backup_tier_without_a_gate() {
    let key = relay_key(UnderlayProtocol::Tcp, 0);
    let plan = ReliableRelayReturnPlan::new(0, PathUsage::Backup, vec![(key, None)])
        .expect("backup singleton");
    let wire = plan.wire(StreamAttachmentPhase::Startup, 0);

    assert_eq!(wire.trigger_bytes, 0);
    assert_eq!(wire.candidate_total, 1);
    assert_eq!(wire.candidate_tier, PathUsage::Backup);
}

#[tokio::test]
async fn exact_successor_cannot_inherit_a_frozen_startup_ordinal() {
    let stream_id = StreamId(40);
    let first_key = relay_key(UnderlayProtocol::Tcp, 0);
    let frozen_key = relay_key(UnderlayProtocol::Udp, 0);
    let (commands, _receivers) = reliable_path_command_channels(8);
    let first = OpenedRemoteStream::pending(
        test_stream(
            stream_id,
            first_key.underlay,
            first_key.index,
            commands,
            TrafficClass::Throughput,
        ),
        first_key.index,
    );
    let first_path_instance_id = first.path_instance_id();
    let frozen = next_carrier_path_instance_id();
    let successor = next_carrier_path_instance_id();
    let plan = Arc::new(
        ReliableRelayReturnPlan::new(
            58_400,
            PathUsage::Available,
            vec![
                (first_key, Some(first_path_instance_id)),
                (frozen_key, Some(frozen)),
            ],
        )
        .expect("exact return plan"),
    );
    let (remotes, _remote_input) = ReliableRelayRemoteSet::new(first, 8);
    let opening = remotes.paths[0].instance();
    let mut startup = ClientReliableReturnPlan::from_initial_open(
        ReliableRelayOpenedStartup {
            plan,
            opening_ordinal: 0,
            failed_ordinals: Vec::new(),
        },
        opening,
    )
    .expect("client return state");

    assert_eq!(
        startup.begin_candidate_for_open(frozen_key, Some(successor)),
        None,
    );
    assert!(startup.observe_response_frontier(58_400));
    startup.omit_unfinished_candidates_at_response_trigger();
    assert_eq!(
        startup.settlement(1),
        Some(ReliableReturnCandidateSettlement::Omitted),
    );
    assert_eq!(startup.prepare_final(&remotes), Some(&[0][..]));
}

#[tokio::test]
async fn terminal_plan_classifies_later_request_attachments_as_ordinary() {
    let stream_id = StreamId(401);
    let opening_key = relay_key(UnderlayProtocol::Tcp, 0);
    let pending_key = relay_key(UnderlayProtocol::Udp, 0);
    let (commands, _receivers) = reliable_path_command_channels(8);
    let opening = OpenedRemoteStream::pending(
        test_stream(
            stream_id,
            opening_key.underlay,
            opening_key.index,
            commands,
            TrafficClass::Throughput,
        ),
        opening_key.index,
    );
    let opening_instance = RelayPathInstance {
        key: opening_key,
        path_instance_id: opening.path_instance_id(),
        attachment_id: 0,
    };
    let mut startup = ClientReliableReturnPlan::from_initial_open(
        ReliableRelayOpenedStartup {
            plan: Arc::new(
                ReliableRelayReturnPlan::new(
                    58_400,
                    PathUsage::Available,
                    vec![
                        (opening_key, Some(opening_instance.path_instance_id)),
                        (pending_key, None),
                    ],
                )
                .expect("return plan"),
            ),
            opening_ordinal: 0,
            failed_ordinals: Vec::new(),
        },
        opening_instance,
    )
    .expect("client return state");

    startup.observe_response_terminal(1_000, 1_000);

    assert!(startup.is_done());
    assert_eq!(startup.begin_candidate_for_open(pending_key, None), None);
}

#[tokio::test]
async fn pending_slot_request_open_binds_startup_and_finalizes_before_h() {
    let (mut startup, remotes, _remote_input, _second) =
        accepted_two_candidate_return_plan(StreamId(41));
    let base = ReliableRelayOpenSpec::new(
        TargetAddr::Ip("127.0.0.1:9".parse().expect("target")),
        TrafficClass::Throughput,
    )
    .with_startup_plan(startup.plan().clone());
    let wire = base.for_startup_ordinal(1).return_plan();

    assert_eq!(wire.phase, StreamAttachmentPhase::Startup);
    assert_eq!(wire.candidate_ordinal, 1);
    assert_eq!(startup.prepare_final(&remotes), Some(&[0, 1][..]));
    assert!(
        !startup.observe_response_frontier(58_400),
        "an early immutable FINAL leaves no h-trigger work",
    );
    assert_eq!(
        startup.begin_candidate_for_open(relay_key(UnderlayProtocol::Udp, 0), None),
        None
    );
}

#[tokio::test]
async fn recovery_open_on_a_frozen_pending_slot_keeps_its_startup_ordinal() {
    let context = ClientPathContext::new(
        [
            "tcp://127.0.0.1:11121?max-tcp-carriers=1",
            "quic://127.0.0.1:11122",
        ]
        .into_iter()
        .map(|path| path.parse::<PathSpec>().expect("test path"))
        .collect(),
        ClientSecurityConfig::for_test(
            SharedSecret::new(b"0123456789abcdef0123456789abcdef".to_vec()).expect("secret"),
        ),
        ResourceLimits::default(),
    )
    .expect("client context");
    let stream_id = StreamId(47);
    let tcp = relay_key(UnderlayProtocol::Tcp, 0);
    let quic = relay_key(UnderlayProtocol::Udp, 0);
    let (commands, _receivers) = reliable_path_command_channels(8);
    let opening = OpenedRemoteStream::pending(
        test_stream(
            stream_id,
            tcp.underlay,
            tcp.index,
            commands,
            TrafficClass::Throughput,
        ),
        tcp.index,
    );
    let opening_path_instance_id = opening.path_instance_id();
    context.install_relay_path_instance_for_test(RelayPathInstance {
        key: tcp,
        path_instance_id: opening_path_instance_id,
        attachment_id: 0,
    });
    let plan = Arc::new(
        ReliableRelayReturnPlan::new(
            58_400,
            PathUsage::Available,
            vec![(tcp, Some(opening_path_instance_id)), (quic, None)],
        )
        .expect("return plan"),
    );
    let (remotes, _remote_input) = ReliableRelayRemoteSet::new(opening, 8);
    let mut startup = ClientReliableReturnPlan::from_initial_open(
        ReliableRelayOpenedStartup {
            plan: plan.clone(),
            opening_ordinal: 0,
            failed_ordinals: Vec::new(),
        },
        remotes.paths[0].instance(),
    )
    .expect("client return state");
    let spec = ReliableRelayOpenSpec::new(
        TargetAddr::Ip("127.0.0.1:9".parse().expect("target")),
        TrafficClass::Throughput,
    )
    .with_startup_plan(plan);
    let send_stream = ReliableSendStream::new(stream_id, context.mux_limits);
    let mut pending = HashMap::new();
    let (result_tx, _result_rx) = mpsc::channel(1);

    assert!(spawn_reliable_relay_recovery_path_open(
        &context,
        &spec,
        &mut startup,
        ReliableRelayPathLanes::same(TrafficClass::Throughput),
        &remotes,
        &send_stream,
        &ClientRelayPathOpenSuppressions::default(),
        RecoveryOpportunity::Timed(None),
        &mut HashSet::new(),
        &mut pending,
        &result_tx,
    ));
    let task = pending.get(&quic).expect("pending QUIC recovery open");
    assert_eq!(task.startup_ordinal, Some(1));
    assert_eq!(task.startup_expected_instance, None);
    cancel_pending_additional_path_opens(stream_id, &mut pending);
}

#[tokio::test]
async fn exact_h_omits_opening_once_and_delayed_fin_preserves_completion() {
    let stream_id = StreamId(42);
    let opening_key = relay_key(UnderlayProtocol::Tcp, 0);
    let pending_key = relay_key(UnderlayProtocol::Udp, 0);
    let (commands, _receivers) = reliable_path_command_channels(8);
    let opening = OpenedRemoteStream::pending(
        test_stream(
            stream_id,
            opening_key.underlay,
            opening_key.index,
            commands,
            TrafficClass::Throughput,
        ),
        opening_key.index,
    );
    let opening_path_instance_id = opening.path_instance_id();
    let plan = Arc::new(
        ReliableRelayReturnPlan::new(
            58_400,
            PathUsage::Available,
            vec![
                (opening_key, Some(opening_path_instance_id)),
                (pending_key, None),
            ],
        )
        .expect("return plan"),
    );
    let (remotes, _remote_input) = ReliableRelayRemoteSet::new(opening, 8);
    let opening_instance = remotes.paths[0].instance();
    let mut startup = ClientReliableReturnPlan::from_initial_open(
        ReliableRelayOpenedStartup {
            plan,
            opening_ordinal: 0,
            failed_ordinals: Vec::new(),
        },
        opening_instance,
    )
    .expect("client return state");

    assert!(!startup.observe_response_frontier(58_399));
    assert_eq!(startup.begin_candidate_for_open(pending_key, None), Some(1),);
    assert!(startup.observe_response_frontier(58_400));
    startup.omit_unfinished_candidates_at_response_trigger();
    assert_eq!(
        startup.settlement(1),
        Some(ReliableReturnCandidateSettlement::Omitted)
    );
    assert_eq!(startup.prepare_final(&remotes), Some(&[0][..]));
    assert!(!startup.observe_response_frontier(58_400));
    startup.observe_response_terminal(58_400, 58_400);
    assert!(startup.is_done());
}

#[tokio::test]
async fn fin_before_missing_ghost_data_requires_final_settlement() {
    let stream_id = StreamId(48);
    let opening_key = relay_key(UnderlayProtocol::Tcp, 0);
    let opening_pending_key = relay_key(UnderlayProtocol::Udp, 0);
    let never_opened_key = relay_key(UnderlayProtocol::Tcp, 1);
    let (commands, _receivers) = reliable_path_command_channels(8);
    let opening = OpenedRemoteStream::pending(
        test_stream(
            stream_id,
            opening_key.underlay,
            opening_key.index,
            commands,
            TrafficClass::Throughput,
        ),
        opening_key.index,
    );
    let opening_path_instance_id = opening.path_instance_id();
    let plan = Arc::new(
        ReliableRelayReturnPlan::new(
            58_400,
            PathUsage::Available,
            vec![
                (opening_key, Some(opening_path_instance_id)),
                (opening_pending_key, None),
                (never_opened_key, None),
            ],
        )
        .expect("return plan"),
    );
    let (remotes, _remote_input) = ReliableRelayRemoteSet::new(opening, 8);
    let mut startup = ClientReliableReturnPlan::from_initial_open(
        ReliableRelayOpenedStartup {
            plan,
            opening_ordinal: 0,
            failed_ordinals: Vec::new(),
        },
        remotes.paths[0].instance(),
    )
    .expect("client return state");
    assert_eq!(
        startup.begin_candidate_for_open(opening_pending_key, None),
        Some(1),
    );

    startup.observe_response_terminal(1_000, 0);

    assert!(!startup.is_done());
    assert_eq!(
        startup.settlement(2),
        Some(ReliableReturnCandidateSettlement::Failed),
        "FIN forbids launching a never-opened slot",
    );
    assert_eq!(
        startup.begin_candidate_for_open(never_opened_key, None),
        None
    );
    assert_eq!(startup.prepare_final(&remotes), None);
    startup
        .settle_failed(1)
        .expect("lost early acceptance settles as omitted");
    assert_eq!(startup.prepare_final(&remotes), Some(&[0][..]));
}

#[tokio::test]
async fn final_linearization_omits_preexisting_detach_but_is_immutable_afterward() {
    let (mut before, mut before_remotes, _before_remote_input, before_second) =
        accepted_two_candidate_return_plan(StreamId(43));
    drop(
        before_remotes
            .remove_path_instance(before_second)
            .expect("detach before FINAL"),
    );
    assert_eq!(before.prepare_final(&before_remotes), Some(&[0][..]));

    let (mut after, mut after_remotes, _after_remote_input, after_second) =
        accepted_two_candidate_return_plan(StreamId(44));
    assert_eq!(after.prepare_final(&after_remotes), Some(&[0, 1][..]));
    drop(
        after_remotes
            .remove_path_instance(after_second)
            .expect("detach after FINAL"),
    );
    assert_eq!(
        after.prepare_final(&after_remotes),
        Some(&[0, 1][..]),
        "serialized FINAL retries keep the same receipt",
    );
}

#[tokio::test]
async fn late_startup_failed_attempt_can_remain_in_flight_after_final_publication() {
    let stream_id = StreamId(149);
    let opening_key = relay_key(UnderlayProtocol::Tcp, 0);
    let delayed_key = relay_key(UnderlayProtocol::Tcp, 1);
    let (commands, mut receivers) = reliable_path_command_channels(8);
    let opening = OpenedRemoteStream::pending(
        test_stream(
            stream_id,
            UnderlayProtocol::Tcp,
            0,
            commands,
            TrafficClass::Throughput,
        ),
        0,
    );
    let instance = opening.path_instance_id();
    let plan = Arc::new(
        ReliableRelayReturnPlan::new(
            58_400,
            PathUsage::Available,
            vec![(opening_key, Some(instance)), (delayed_key, None)],
        )
        .expect("frozen two-carrier plan"),
    );
    let (mut remotes, _remote_input) = ReliableRelayRemoteSet::new(opening, 8);
    let mut startup = ClientReliableReturnPlan::from_initial_open(
        ReliableRelayOpenedStartup {
            plan: plan.clone(),
            opening_ordinal: 0,
            failed_ordinals: Vec::new(),
        },
        remotes.paths[0].instance(),
    )
    .expect("requester owns startup settlement");
    assert_eq!(startup.begin_candidate_for_open(delayed_key, None), Some(1));
    // The real opener freezes this wire phase before publication. A completed
    // native write does not mean the independent carrier's peer has read it.
    let delayed_open = plan.wire(StreamAttachmentPhase::Startup, 1);
    assert!(startup.prepare_final(&remotes).is_none());
    assert!(startup.observe_response_frontier(58_400));
    startup.omit_unfinished_candidates_at_response_trigger();
    let retained = startup
        .prepare_final(&remotes)
        .expect("h closes the exact retained subset before the old open settles")
        .to_vec();
    assert_eq!(retained, vec![0]);
    remotes
        .publish_return_plan_final(&retained)
        .expect("publish on surviving carrier");
    expect_return_plan_final(&mut receivers, stream_id, &[0]).await;
    assert_eq!(delayed_open.phase, StreamAttachmentPhase::Startup);
    assert_eq!(delayed_open.candidate_ordinal, 1);
    assert_eq!(startup.prepare_final(&remotes), Some(&[0][..]));
}

#[tokio::test]
async fn final_can_publish_empty_after_all_startup_members_leave() {
    let (mut startup, mut remotes, _remote_input, second) =
        accepted_two_candidate_return_plan(StreamId(45));
    let first = remotes.paths[0].instance();
    drop(
        remotes
            .remove_path_instance(second)
            .expect("remove second startup member"),
    );
    drop(
        remotes
            .remove_path_instance(first)
            .expect("remove first startup member"),
    );
    let ordinary_key = relay_key(UnderlayProtocol::Tcp, 2);
    let (commands, _receivers) = reliable_path_command_channels(8);
    assert_eq!(
        remotes.attach_candidate(OpenedRemoteStream::pending(
            test_stream(
                StreamId(45),
                ordinary_key.underlay,
                ordinary_key.index,
                commands,
                TrafficClass::Throughput,
            ),
            ordinary_key.index,
        )),
        ReliableRelayAttachOutcome::Attached,
    );

    assert_eq!(startup.prepare_final(&remotes), Some(&[][..]));
    assert!(
        remotes.publish_return_plan_final(&[]).is_ok(),
        "an empty client-commit receipt is a valid FINAL",
    );
}

#[tokio::test]
async fn immutable_final_retries_once_per_attachment_membership_wave() {
    let stream_id = StreamId(46);
    let first_key = relay_key(UnderlayProtocol::Tcp, 0);
    let (first_commands, mut first_receivers) = reliable_path_command_channels(8);
    let first = OpenedRemoteStream::pending(
        test_stream(
            stream_id,
            first_key.underlay,
            first_key.index,
            first_commands,
            TrafficClass::Throughput,
        ),
        first_key.index,
    );
    let (mut remotes, _remote_input) = ReliableRelayRemoteSet::new(first, 8);

    assert!(
        remotes
            .publish_return_plan_final(&[0])
            .expect("publish FINAL"),
    );
    expect_return_plan_final(&mut first_receivers, stream_id, &[0]).await;
    assert!(
        !remotes
            .publish_return_plan_final(&[0])
            .expect("idempotent FINAL retry"),
    );

    let second_key = relay_key(UnderlayProtocol::Udp, 0);
    let (second_commands, mut second_receivers) = reliable_path_command_channels(8);
    assert_eq!(
        remotes.attach_candidate(OpenedRemoteStream::pending(
            test_stream(
                stream_id,
                second_key.underlay,
                second_key.index,
                second_commands,
                TrafficClass::Throughput,
            ),
            second_key.index,
        )),
        ReliableRelayAttachOutcome::Attached,
    );
    assert!(remotes.has_pending_return_plan_final_publication());
    assert!(remotes.retry_pending_return_plan_final());
    expect_return_plan_final(&mut second_receivers, stream_id, &[0]).await;
    assert!(
        try_recv_reliable_path_command(&mut first_receivers).is_none(),
        "an attachment that published this immutable FINAL is not duplicated",
    );
}

#[tokio::test]
async fn immediate_post_create_closure_publishes_final_before_h_and_uses_ordinary() {
    let stream_id = StreamId(150);
    let lost_key = relay_key(UnderlayProtocol::Tcp, 0);
    let winner_key = relay_key(UnderlayProtocol::Tcp, 1);
    let unused_key = relay_key(UnderlayProtocol::Udp, 0);
    let (commands, mut receivers) = reliable_path_command_channels(8);
    let opening = OpenedRemoteStream::pending(
        test_stream(
            stream_id,
            winner_key.underlay,
            winner_key.index,
            commands,
            TrafficClass::Latency,
        ),
        winner_key.index,
    );
    let winner_instance = opening.path_instance_id();
    let plan = Arc::new(
        ReliableRelayReturnPlan::new(
            58_400,
            PathUsage::Available,
            vec![
                (lost_key, None),
                (winner_key, Some(winner_instance)),
                (unused_key, None),
            ],
        )
        .expect("three-candidate return plan"),
    );
    let (mut remotes, _remote_input) = ReliableRelayRemoteSet::new(opening, 8);
    let mut startup = ClientReliableReturnPlan::from_initial_open(
        ReliableRelayOpenedStartup {
            plan,
            opening_ordinal: 1,
            failed_ordinals: vec![0],
        },
        remotes.paths[0].instance(),
    )
    .expect("requester owns startup settlement");

    startup.omit_unstarted_candidates_after_create();
    let retained = startup
        .prepare_final(&remotes)
        .expect("post-CREATE closure prepares FINAL immediately without waiting for h")
        .to_vec();
    assert_eq!(retained, vec![1]);
    assert_eq!(
        startup.begin_candidate_for_open(unused_key, None),
        None,
        "post-acceptance additional opens must use ORDINARY once FINAL is prepared",
    );
    assert!(
        remotes
            .publish_return_plan_final(&retained)
            .expect("publish FINAL immediately on opening carrier"),
    );
    expect_return_plan_final(&mut receivers, stream_id, &[1]).await;
    assert!(!startup.is_done());
    assert!(!startup.observe_response_frontier(58_400));
    assert!(!startup.is_done());
    assert!(!startup.observe_response_frontier(58_401));
    assert!(
        startup.is_done(),
        "FINAL retention clears only once the response frontier passes h",
    );
}

#[test]
fn live_demand_class_change_updates_lane_accounting() {
    assert!(reliable_relay_lane_changed(
        TrafficClass::Latency,
        TrafficClass::Throughput,
    ));
    assert!(reliable_relay_lane_changed(
        TrafficClass::Throughput,
        TrafficClass::Latency,
    ));
    assert!(!reliable_relay_lane_changed(
        TrafficClass::Throughput,
        TrafficClass::Throughput,
    ));
}

#[test]
fn pending_fin_waits_for_the_ordered_sender_queue() {
    assert!(reliable_relay_can_send_pending_fin(true, true));
    assert!(!reliable_relay_can_send_pending_fin(true, false));
    assert!(!reliable_relay_can_send_pending_fin(false, true));
}

#[tokio::test]
async fn bulk_discovery_rechecks_a_vacated_pool_member_after_full_attachment() {
    let context = ClientPathContext::new(
        [
            "tcp://127.0.0.1:10908?max-tcp-carriers=2",
            "quic://127.0.0.1:10909",
        ]
        .into_iter()
        .map(|p| p.parse::<PathSpec>().unwrap())
        .collect(),
        ClientSecurityConfig::for_test(
            SharedSecret::new(b"0123456789abcdef0123456789abcdef".to_vec()).unwrap(),
        ),
        ResourceLimits::default(),
    )
    .unwrap();
    let tcp0 = relay_key(UnderlayProtocol::Tcp, 0);
    let tcp1 = relay_key(UnderlayProtocol::Tcp, 1);
    let quic = relay_key(UnderlayProtocol::Udp, 0);
    let mut receivers = Vec::new();
    let mut member = |key: RelayPathKey| {
        let (tx, rx) = reliable_path_command_channels(1);
        receivers.push(rx);
        OpenedRemoteStream::pending(
            test_stream(
                StreamId(4),
                key.underlay,
                key.index,
                tx,
                TrafficClass::Latency,
            ),
            key.index,
        )
    };
    let (mut remotes, _input) = ReliableRelayRemoteSet::new(member(tcp0), 8);
    let candidates = |remotes: &ReliableRelayRemoteSet| {
        reliable_relay_additional_path_open_candidates(&context, remotes)
            .into_iter()
            .map(|(key, _)| key)
            .collect::<Vec<_>>()
    };
    assert_eq!(
        remotes.attach_candidate(member(quic)),
        ReliableRelayAttachOutcome::Attached
    );
    assert_eq!(candidates(&remotes), [tcp1]);
    assert_eq!(
        remotes.attach_candidate(member(tcp1)),
        ReliableRelayAttachOutcome::Attached
    );
    assert_eq!(
        remotes.attach_candidate(member(tcp1)),
        ReliableRelayAttachOutcome::RejectedDuplicate
    );
    assert!(candidates(&remotes).is_empty());
    let old = remotes.path_instance_for_key(tcp1).unwrap();
    drop(remotes.remove_path_instance(old).unwrap());
    assert_eq!(candidates(&remotes), [tcp1]);
    assert_eq!(
        remotes.attach_candidate(member(tcp1)),
        ReliableRelayAttachOutcome::Attached
    );
    assert_ne!(remotes.path_instance_for_key(tcp1), Some(old));
    assert!(candidates(&remotes).is_empty());
}

#[test]
fn bulk_path_opens_do_not_serialize_tcp_and_quic() {
    let candidates = vec![
        RelayPathKey {
            underlay: UnderlayProtocol::Tcp,
            index: 1,
        },
        RelayPathKey {
            underlay: UnderlayProtocol::Udp,
            index: 0,
        },
        RelayPathKey {
            underlay: UnderlayProtocol::Udp,
            index: 1,
        },
    ];

    assert_eq!(
        reliable_relay_available_path_open_candidates(candidates.clone(), &HashMap::new()),
        candidates,
    );
}

#[test]
fn bulk_path_open_does_not_bypass_stream_local_failure_suppression() {
    let context = ClientPathContext::new(
        vec![
            "quic://127.0.0.1:10908"
                .parse::<PathSpec>()
                .expect("test path"),
        ],
        ClientSecurityConfig::for_test(
            SharedSecret::new(b"0123456789abcdef0123456789abcdef".to_vec()).expect("secret"),
        ),
        ResourceLimits::default(),
    )
    .expect("client context");
    let failed = RelayPathKey {
        underlay: UnderlayProtocol::Udp,
        index: 0,
    };
    let failed_instance = RelayPathInstance {
        key: failed,
        path_instance_id: next_carrier_path_instance_id(),
        attachment_id: 1,
    };
    context.install_relay_path_instance_for_test(failed_instance);
    let mut suppressions = ClientRelayPathOpenSuppressions::default();
    suppressions.suppress(
        failed_instance,
        tokio::time::Instant::now() + Duration::from_secs(60),
    );
    let candidates =
        eligible_additional_opens(&context, vec![failed], &suppressions, &HashMap::new());

    assert!(
        candidates.is_empty(),
        "bulk expansion must consult the same logical-stream retry bound as recovery"
    );
}

#[test]
fn scheduled_sender_retry_blocks_immediate_redispatch() {
    assert!(reliable_relay_queued_send_blocked_for_retry(
        false,
        Some(tokio::time::Instant::now()),
    ));
    assert!(!reliable_relay_queued_send_blocked_for_retry(
        true,
        Some(tokio::time::Instant::now()),
    ));
    assert!(!reliable_relay_queued_send_blocked_for_retry(false, None));
}

#[test]
fn expected_response_arms_stall_watch_independent_of_demand_class() {
    let send_stream = ReliableSendStream::new(StreamId(1), MuxLimits::default());
    let recv_stream = ReliableRecvStream::new(StreamId(1), MuxLimits::default());

    for lane in [TrafficClass::Latency, TrafficClass::Throughput] {
        assert!(reliable_relay_stall_watch_active(
            &send_stream,
            &recv_stream,
            true,
            lane,
            true,
            MuxLimits::default(),
        ));
    }
}

#[test]
fn response_stall_anchor_ignores_unrelated_request_progress() {
    let recv_stream = ReliableRecvStream::new(StreamId(1), MuxLimits::default());
    let started = Instant::now();
    let last_delivery = started;
    let last_reinjection = started + Duration::from_millis(100);
    let later_request_progress = started + Duration::from_secs(5);

    assert_eq!(
        reliable_relay_stall_progress_anchor(
            later_request_progress,
            last_delivery,
            last_reinjection,
            &recv_stream,
            true,
            TrafficClass::Latency,
            true,
            MuxLimits::default(),
        ),
        last_reinjection,
    );
}

#[test]
fn request_silence_survives_new_writes_response_turns_and_rtt_growth() {
    let now = Instant::now();
    let path = PathSnapshot::new(PathId(1), UnderlayProtocol::Udp, 40.0, 1_000_000.0);
    let initial = peer_pto_from_snapshot(Some(path));
    let mut delayed = path;
    delayed.set_rtt_for_test(4000.0);
    let mut pass = RecoveryPass::default();
    let waiting = Some((0, 1));
    let start = pass.request_opportunity(waiting, now, Some(path)).unwrap();
    assert_eq!(start, (now, (now + initial).into()));

    // The local source keeps writing and the other direction advances.
    // The earliest unconfirmed request byte still has no new receipt.
    for i in 1..=4 {
        pass.at(RecoveryFrontier::Response(i));
        let next = now + initial * (i as u32) / 4;
        let ordinary = reliable_relay_product_stall_deadline(next, None, Some(delayed));
        let persistent = pass
            .request_opportunity(waiting, next, Some(delayed))
            .unwrap();
        assert_eq!(persistent, start);
        assert!(persistent.1 < ordinary);
    }

    let attempt = now + initial;
    assert!(
        pass.begin_stall(attempt, Some(attempt.into()), None)
            .superseded_before
            .is_none()
    );
    let retry = pass
        .request_opportunity(waiting, attempt, Some(delayed))
        .unwrap();
    assert_eq!(
        retry.1,
        tokio::time::Instant::from_std(
            attempt + initial.saturating_mul(QUIC_PERSISTENT_CONGESTION_THRESHOLD),
        ),
    );
    assert!(retry.1 > start.1);
}

#[test]
fn request_silence_requires_one_continuous_unconfirmed_frontier() {
    let path = PathSnapshot::new(PathId(1), UnderlayProtocol::Tcp, 20.0, 1_000_000.0);
    let now = Instant::now();
    let interval = peer_pto_from_snapshot(Some(path));
    let mut pass = RecoveryPass::default();
    assert!(pass.request_opportunity(None, now, Some(path)).is_none());
    let first = pass
        .request_opportunity(Some((20, 1)), now, Some(path))
        .unwrap();
    let ack_at = now + interval;
    let advanced = pass
        .request_opportunity(Some((21, 1)), ack_at, Some(path))
        .unwrap();
    assert_eq!(advanced, (ack_at, (ack_at + interval).into()));
    assert!(advanced.1 > first.1);
    // Replacing the sole attachment changes its clock even if the
    // application offset is unchanged.
    let replacement = ack_at + interval;
    let replaced = pass
        .request_opportunity(Some((21, 2)), replacement, None)
        .unwrap();
    assert_eq!(replaced.0, replacement);
    assert_eq!(
        replaced.1,
        tokio::time::Instant::from_std(replacement + peer_pto_from_snapshot(None))
    );
    // Release of the last retained byte or a new alternative disarms
    // the watch. It cannot supply an old deadline on later re-entry.
    assert!(pass.request_opportunity(None, replacement, None).is_none());
    let resumed = replacement + interval;
    let fresh = pass
        .request_opportunity(Some((21, 2)), resumed, Some(path))
        .unwrap();
    assert_eq!(fresh, (resumed, (resumed + interval).into()));
}

#[test]
fn repeated_stall_attempts_use_a_future_bounded_deadline() {
    let started = Instant::now();
    let pto = peer_pto_from_snapshot(None);
    assert_eq!(
        reliable_relay_product_stall_deadline(started, None, None),
        tokio::time::Instant::from_std(started + pto),
    );

    let last_attempt = started + pto;
    assert_eq!(
        reliable_relay_product_stall_deadline(started, Some(last_attempt), None),
        tokio::time::Instant::from_std(
            last_attempt + pto.saturating_mul(QUIC_PERSISTENT_CONGESTION_THRESHOLD),
        ),
    );

    let later_progress = last_attempt + Duration::from_secs(1);
    assert_eq!(
        reliable_relay_product_stall_deadline(later_progress, Some(last_attempt), None),
        tokio::time::Instant::from_std(later_progress + pto),
    );
}

#[tokio::test]
async fn product_stall_preserves_an_existing_multipath_attachment_set() {
    let (tcp_commands, _tcp_receivers) = reliable_path_command_channels(1);
    let (udp_commands, _udp_receivers) = reliable_path_command_channels(1);
    let first = OpenedRemoteStream::pending(
        test_stream(
            StreamId(1),
            UnderlayProtocol::Tcp,
            0,
            tcp_commands,
            TrafficClass::Latency,
        ),
        0,
    );
    let second = OpenedRemoteStream::pending(
        test_stream(
            StreamId(1),
            UnderlayProtocol::Udp,
            0,
            udp_commands,
            TrafficClass::Latency,
        ),
        0,
    );
    let (mut remotes, _remote_input) = ReliableRelayRemoteSet::new(first, 4);
    assert_eq!(
        remotes.attach_candidate(second),
        ReliableRelayAttachOutcome::Attached
    );
    let membership = remotes.path_instances();

    assert!(reliable_relay_product_stall_preserves_attached_path_set(
        &remotes
    ));
    assert!(!reliable_relay_product_stall_should_try_alternate_attach(
        &remotes
    ));
    assert!(
        reliable_relay_should_open_recovery_path(&remotes),
        "persistent stream-local recovery may add one unattached configured carrier"
    );
    assert_eq!(remotes.path_instances(), membership);
}

#[tokio::test]
async fn product_stall_on_a_sole_carrier_requests_an_alternative() {
    let (commands, _receivers) = reliable_path_command_channels(1);
    let opened = OpenedRemoteStream::pending(
        test_stream(
            StreamId(1),
            UnderlayProtocol::Tcp,
            0,
            commands,
            TrafficClass::Latency,
        ),
        0,
    );
    let (remotes, _remote_input) = ReliableRelayRemoteSet::new(opened, 4);

    assert!(reliable_relay_product_stall_should_try_alternate_attach(
        &remotes
    ));
    assert!(reliable_relay_should_open_recovery_path(&remotes));
    assert!(!reliable_relay_product_stall_preserves_attached_path_set(
        &remotes
    ));
}

#[tokio::test]
async fn recovery_open_adds_one_unattached_path_to_an_existing_set() {
    let security = ClientSecurityConfig::for_test(
        SharedSecret::new(b"0123456789abcdef0123456789abcdef".to_vec()).expect("secret"),
    );
    let context = ClientPathContext::new(
        [
            "tcp://127.0.0.1:11171",
            "quic://127.0.0.1:11172?initial-srtt-s=0.18&initial-rate-mbps=500",
            "tcp://127.0.0.1:11173?initial-srtt-s=0.04&initial-rate-mbps=500",
        ]
        .into_iter()
        .map(|path| path.parse::<PathSpec>().expect("test path"))
        .collect(),
        security,
        ResourceLimits::default(),
    )
    .expect("client context");
    let (commands, _receivers) = reliable_path_command_channels(1);
    let opened = OpenedRemoteStream::pending(
        test_stream(
            StreamId(2),
            UnderlayProtocol::Tcp,
            0,
            commands,
            TrafficClass::Latency,
        ),
        0,
    );
    let (mut remotes, _remote_input) = ReliableRelayRemoteSet::new(opened, 4);
    let (second_commands, _second_receivers) = reliable_path_command_channels(1);
    assert_eq!(
        remotes.attach_candidate(OpenedRemoteStream::pending(
            test_stream(
                StreamId(2),
                UnderlayProtocol::Udp,
                0,
                second_commands,
                TrafficClass::Latency,
            ),
            0,
        )),
        ReliableRelayAttachOutcome::Attached
    );
    assert_eq!(remotes.accepted_path_count(), 2);
    let mut startup = singleton_return_plan(&remotes);
    let mut send_stream = ReliableSendStream::new(StreamId(2), context.mux_limits);
    let spec = ReliableRelayOpenSpec::new(
        TargetAddr::Ip("127.0.0.1:9".parse().expect("test target")),
        TrafficClass::Latency,
    );
    let mut pending = HashMap::new();
    let (result_tx, _result_rx) = mpsc::channel(1);

    assert!(spawn_reliable_relay_recovery_path_open(
        &context,
        &spec,
        &mut startup,
        ReliableRelayPathLanes::same(TrafficClass::Latency),
        &remotes,
        &send_stream,
        &ClientRelayPathOpenSuppressions::default(),
        RecoveryOpportunity::Timed(None),
        &mut HashSet::new(),
        &mut pending,
        &result_tx,
    ));
    assert_eq!(pending.len(), 1);
    assert!(pending.contains_key(&RelayPathKey {
        underlay: UnderlayProtocol::Tcp,
        index: 1,
    }));
    cancel_pending_additional_path_opens(StreamId(2), &mut pending);

    let third = RelayPathKey {
        underlay: UnderlayProtocol::Tcp,
        index: 1,
    };
    let (third_commands, _third_receivers) = reliable_path_command_channels(1);
    let mut last_stream_progress_at = Instant::now();
    assert!(matches!(
        handle_additional_path_open_result(
            StreamId(2),
            &mut remotes,
            &mut send_stream,
            false,
            TrafficClass::Throughput,
            RelayAdditionalPathOpenResult {
                key: third,
                generation: next_relay_additional_path_open_generation(),
                mode: ReliableRelayAttachMode::Recovery,
                startup_ordinal: None,
                startup_expected_instance: None,
                result: Ok(OpenedRemoteStream::pending(
                    test_stream(
                        StreamId(2),
                        UnderlayProtocol::Tcp,
                        1,
                        third_commands,
                        TrafficClass::Latency,
                    ),
                    1,
                )),
            },
            0,
            &mut last_stream_progress_at,
        ),
        Some(ReliableRelayAttachMode::Recovery)
    ));
    assert_eq!(remotes.accepted_path_count(), 3);
    assert!(
        remotes
            .paths
            .iter()
            .all(|path| path.stream.lane == TrafficClass::Throughput),
        "a completed open inherits current request demand, not its captured lane"
    );
}

#[tokio::test]
async fn credited_queue_keeps_its_admission_opportunity_through_first_assignment() {
    // At 10 Hz new input may keep the response-interest clock moving while
    // the initial TCP FIFO has no spare service. No DATA has been assigned.
    let context = ClientPathContext::new(
        [
            "tcp://127.0.0.1:11174?max-tcp-carriers=1",
            "quic://127.0.0.1:11175?initial-srtt-s=0.02",
        ]
        .into_iter()
        .map(|path| path.parse::<PathSpec>().unwrap())
        .collect(),
        ClientSecurityConfig::for_test(
            SharedSecret::new(b"0123456789abcdef0123456789abcdef".to_vec()).unwrap(),
        ),
        ResourceLimits::default(),
    )
    .unwrap();
    let stream_id = StreamId(0);
    let (commands, _receive) = reliable_path_command_channels(1);
    let (remotes, _input) = ReliableRelayRemoteSet::new(
        OpenedRemoteStream::pending(
            test_stream(
                stream_id,
                UnderlayProtocol::Tcp,
                0,
                commands,
                TrafficClass::Latency,
            ),
            0,
        ),
        4,
    );
    let mut request =
        ReliableSendStream::new_with_initial_max_offset(stream_id, context.mux_limits, 0);
    let mut queue = crate::runtime::sender::ReliableRelaySenderQueue::default();
    let mut pass = RecoveryPass::default();
    let now = Instant::now();
    let period = peer_pto_from_snapshot(None);
    let first = bytes::Bytes::from_static(&[1; 128]);
    queue.push_data_for_lane(first.clone(), TrafficClass::Latency);
    assert_eq!(
        unconfirmed_request(&context, &remotes, &request, queue.data_bytes()),
        None,
        "an extra carrier cannot manufacture flow-control credit"
    );
    request.update_max_offset(4096);
    let first_byte = unconfirmed_request(&context, &remotes, &request, queue.data_bytes());
    assert_eq!(first_byte, Some((0, remotes.membership_generation())));
    let (began, due) = pass.request_opportunity(first_byte, now, None).unwrap();
    assert_eq!(began, now);
    assert_eq!(due.into_std(), now + period);
    queue.push_data_for_lane(first.clone(), TrafficClass::Latency);
    let waiting = unconfirmed_request(&context, &remotes, &request, queue.data_bytes());
    assert_eq!(
        pass.request_opportunity(waiting, now + period / 2, None),
        Some((began, due))
    );
    assert_eq!(request.next_offset(), 0);
    assert_eq!(request.reinjection_bytes(), 0);
    let spec = ReliableRelayOpenSpec::new(
        TargetAddr::Ip("127.0.0.1:9".parse().unwrap()),
        TrafficClass::Latency,
    );
    let (tx, _rx) = mpsc::channel(1);
    let mut pending = HashMap::new();
    let mut startup = singleton_return_plan(&remotes);
    let turn = pass.begin_stall(now + period, None, None);
    assert!(turn.request_due && !turn.ordinary_due);
    assert!(spawn_reliable_relay_recovery_path_open(
        &context,
        &spec,
        &mut startup,
        ReliableRelayPathLanes::same(TrafficClass::Latency),
        &remotes,
        &request,
        &ClientRelayPathOpenSuppressions::default(),
        RecoveryOpportunity::Timed(turn.superseded_before),
        pass.at(RecoveryFrontier::Request(0)),
        &mut pending,
        &tx
    ));
    assert!(pending.contains_key(&RelayPathKey {
        underlay: UnderlayProtocol::Udp,
        index: 0
    }));
    assert_eq!(request.next_offset(), 0);
    assert_eq!(queue.data_bytes(), 256);
    cancel_pending_additional_path_opens(stream_id, &mut pending);
    request.send_data(first).unwrap();
    queue.commit_front().unwrap();
    let assigned = unconfirmed_request(&context, &remotes, &request, queue.data_bytes());
    assert_eq!(assigned, first_byte);
    let (at, _) = pass
        .request_opportunity(assigned, now + period * 2, None)
        .unwrap();
    assert_eq!(
        at, began,
        "assignment cannot restart the wait for the same byte"
    );
    request
        .apply_ack(&[crate::protocol::OffsetRange { start: 0, end: 128 }])
        .unwrap();
    let next = unconfirmed_request(&context, &remotes, &request, queue.data_bytes());
    assert_eq!(next, Some((128, remotes.membership_generation())));
    assert_eq!(
        pass.request_opportunity(next, now + period * 3, None)
            .unwrap()
            .0,
        now + period * 3
    );
    queue.commit_front().unwrap();
    assert_eq!(
        unconfirmed_request(&context, &remotes, &request, queue.data_bytes()),
        None
    );
}

#[tokio::test]
async fn unanswered_request_can_seek_a_third_carrier_past_two_attached_writers() {
    // Two members at the same endpoint can both lack service without
    // either writer closing. Quoting only attached alternates cannot
    // discover the third carrier.
    let context = ClientPathContext::new(
        [
            "tcp://127.0.0.1:11174?max-tcp-carriers=2",
            "quic://127.0.0.1:11175?initial-srtt-s=0.02",
        ]
        .into_iter()
        .map(|p| p.parse::<PathSpec>().unwrap())
        .collect(),
        ClientSecurityConfig::for_test(
            SharedSecret::new(b"0123456789abcdef0123456789abcdef".to_vec()).unwrap(),
        ),
        ResourceLimits::default(),
    )
    .unwrap();
    let stream_id = StreamId(3);
    let mut receivers = Vec::new();
    let mut member = |underlay, index| {
        let (commands, rx) = reliable_path_command_channels(1);
        receivers.push(rx);
        OpenedRemoteStream::pending(
            test_stream(stream_id, underlay, index, commands, TrafficClass::Latency),
            index,
        )
    };
    let (mut remotes, _input) = ReliableRelayRemoteSet::new(member(UnderlayProtocol::Tcp, 0), 4);
    assert_eq!(
        remotes.attach_candidate(member(UnderlayProtocol::Tcp, 1)),
        ReliableRelayAttachOutcome::Attached
    );
    let mut request = ReliableSendStream::new(stream_id, context.mux_limits);
    assert!(unconfirmed_request(&context, &remotes, &request, 0).is_none());
    let mut pass = RecoveryPass::default();
    let now = Instant::now();
    let period = peer_pto_from_snapshot(None);
    let mut startup = singleton_return_plan(&remotes);
    for step in 0..=4 {
        request
            .send_data(bytes::Bytes::from_static(&[1; 64]))
            .unwrap();
        let activity = now + (period * step) / 4;
        let watch = unconfirmed_request(&context, &remotes, &request, 0);
        let (started, deadline) = pass.request_opportunity(watch, activity, None).unwrap();
        assert_eq!(started, now);
        assert_eq!(deadline, tokio::time::Instant::from_std(now + period));
    }
    let spec = ReliableRelayOpenSpec::new(
        TargetAddr::Ip("127.0.0.1:9".parse().unwrap()),
        TrafficClass::Latency,
    );
    let (tx, _rx) = mpsc::channel(1);
    let mut pending = HashMap::new();
    let before = request.reinjection_bytes();
    assert!(spawn_reliable_relay_recovery_path_open(
        &context,
        &spec,
        &mut startup,
        ReliableRelayPathLanes::same(TrafficClass::Latency),
        &remotes,
        &request,
        &ClientRelayPathOpenSuppressions::default(),
        RecoveryOpportunity::Timed(
            pass.begin_stall(now + period, Some((now + period).into()), None)
                .superseded_before
        ),
        pass.at(RecoveryFrontier::Request(request.data_ack_frontier())),
        &mut pending,
        &tx,
    ));
    assert_eq!(pending.len(), 1);
    assert!(pending.contains_key(&RelayPathKey {
        underlay: UnderlayProtocol::Udp,
        index: 0
    }));
    assert_eq!(request.reinjection_bytes(), before);
    assert_eq!(remotes.accepted_path_count(), 2);
    cancel_pending_additional_path_opens(stream_id, &mut pending);
    assert_eq!(
        remotes.attach_candidate(member(UnderlayProtocol::Udp, 0)),
        ReliableRelayAttachOutcome::Attached
    );
    assert!(unconfirmed_request(&context, &remotes, &request, 0).is_none());
}

#[tokio::test]
async fn persistent_stall_staggers_past_a_stale_pending_recovery_open() {
    let context = ClientPathContext::new(
        [
            "tcp://127.0.0.1:11174?max-tcp-carriers=1",
            "quic://127.0.0.1:11175?initial-srtt-s=0.02&initial-rate-mbps=500",
            "tcp://127.0.0.1:11176?max-tcp-carriers=1&initial-srtt-s=0.08&initial-rate-mbps=500",
        ]
        .into_iter()
        .map(|path| path.parse::<PathSpec>().expect("test path"))
        .collect(),
        ClientSecurityConfig::for_test(
            SharedSecret::new(b"0123456789abcdef0123456789abcdef".to_vec()).expect("secret"),
        ),
        ResourceLimits::default(),
    )
    .expect("client context");
    let stream_id = StreamId(3);
    let (commands, _receivers) = reliable_path_command_channels(1);
    let (remotes, _remote_input) = ReliableRelayRemoteSet::new(
        OpenedRemoteStream::pending(
            test_stream(
                stream_id,
                UnderlayProtocol::Tcp,
                0,
                commands,
                TrafficClass::Latency,
            ),
            0,
        ),
        4,
    );
    let mut startup = singleton_return_plan(&remotes);
    let send_stream = ReliableSendStream::new(stream_id, context.mux_limits);
    let spec = ReliableRelayOpenSpec::new(
        TargetAddr::Ip("127.0.0.1:9".parse().expect("test target")),
        TrafficClass::Latency,
    );
    let suppressions = ClientRelayPathOpenSuppressions::default();
    let mut pending = HashMap::new();
    let (result_tx, _result_rx) = mpsc::channel(4);
    let mut attempts = HashSet::new();
    let mut spawn = |superseded_before, pending: &mut HashMap<_, _>| {
        spawn_reliable_relay_recovery_path_open(
            &context,
            &spec,
            &mut startup,
            ReliableRelayPathLanes::same(TrafficClass::Latency),
            &remotes,
            &send_stream,
            &suppressions,
            RecoveryOpportunity::Timed(superseded_before),
            &mut attempts,
            pending,
            &result_tx,
        )
    };

    let interval = peer_pto_from_snapshot(None);
    let mut pass = RecoveryPass::default();
    let first_turn = Instant::now();
    let key = Some((0, remotes.membership_generation()));
    let _ = pass.request_opportunity(key, first_turn - interval, None);
    assert_eq!(
        pass.begin_stall(first_turn, Some(first_turn.into()), None)
            .superseded_before,
        None
    );
    let before_first_open = first_turn - Duration::from_millis(1);
    assert!(spawn(None, &mut pending), "the first stall opens one path");
    assert_eq!(pending.len(), 1);
    let first = *pending.keys().next().expect("first recovery open");
    let issued = Instant::now();
    pass.opened(issued);
    // A write halfway through the next interval rearms activity. The
    // subsequent ordinary check cannot postpone the actual pending turn.
    let ordinary =
        reliable_relay_product_stall_deadline(issued + interval / 2, Some(issued), None).into_std();
    assert_eq!(ordinary, issued + interval + interval / 2);
    assert_eq!(
        pass.begin_stall(ordinary, Some(ordinary.into()), None)
            .superseded_before,
        None
    );
    assert!(!spawn(None, &mut pending));
    let (_, retry) = pass.request_opportunity(key, ordinary, None).unwrap();
    assert_eq!(
        retry.into_std(),
        issued + interval * QUIC_PERSISTENT_CONGESTION_THRESHOLD
    );
    assert_eq!(
        pass.begin_stall(
            retry.into_std() - Duration::from_nanos(1),
            Some(retry),
            None
        )
        .superseded_before,
        None
    );
    assert!(
        !spawn(None, &mut pending),
        "a first stall keeps waiting for the open it already started",
    );
    assert!(
        !spawn(Some(before_first_open), &mut pending),
        "an open younger than the persistent interval still holds the stream",
    );
    assert_eq!(pending.len(), 1);

    assert!(
        spawn(
            pass.begin_stall(retry.into_std(), Some(retry + interval), Some(ordinary))
                .superseded_before,
            &mut pending
        ),
        "an open that outlived one persistent interval releases the next path",
    );
    assert_eq!(pending.len(), 2);
    assert!(
        pending.contains_key(&first),
        "the stale open keeps its claim"
    );
    assert!(
        !spawn(Some(Instant::now()), &mut pending),
        "attached and pending carrier members bound the stagger",
    );
    cancel_pending_additional_path_opens(stream_id, &mut pending);
}

#[test]
fn asynchronous_recovery_open_selects_one_non_suppressed_path() {
    let tcp0 = RelayPathKey {
        underlay: UnderlayProtocol::Tcp,
        index: 0,
    };
    let tcp1 = RelayPathKey {
        underlay: UnderlayProtocol::Tcp,
        index: 1,
    };
    let udp0 = RelayPathKey {
        underlay: UnderlayProtocol::Udp,
        index: 0,
    };
    let pending = HashMap::new();
    let context = ClientPathContext::new(
        [
            "tcp://127.0.0.1:10909",
            "tcp://127.0.0.1:10910",
            "quic://127.0.0.1:10911",
        ]
        .into_iter()
        .map(|path| path.parse::<PathSpec>().expect("test path"))
        .collect(),
        ClientSecurityConfig::for_test(
            SharedSecret::new(b"0123456789abcdef0123456789abcdef".to_vec()).expect("secret"),
        ),
        ResourceLimits::default(),
    )
    .expect("client context");
    let tcp0_instance = RelayPathInstance {
        key: tcp0,
        path_instance_id: next_carrier_path_instance_id(),
        attachment_id: 1,
    };
    context.install_relay_path_instance_for_test(tcp0_instance);
    let mut suppressions = ClientRelayPathOpenSuppressions::default();
    suppressions.suppress(
        tcp0_instance,
        tokio::time::Instant::now() + Duration::from_secs(60),
    );

    assert_eq!(
        reliable_relay_recovery_path_open_candidate(
            &context,
            RecoveryOpportunity::Timed(None),
            vec![tcp0, tcp1, udp0],
            &ClientRelayPathOpenSuppressions::default(),
            &pending,
            &mut HashSet::new(),
        ),
        Some(tcp0),
    );
    assert_eq!(
        reliable_relay_recovery_path_open_candidate(
            &context,
            RecoveryOpportunity::Timed(None),
            vec![tcp0, tcp1, udp0],
            &suppressions,
            &pending,
            &mut HashSet::new(),
        ),
        Some(tcp1),
    );
}

#[tokio::test(start_paused = true)]
async fn disconnected_path_open_waits_for_exact_suppression_deadline() {
    let context = ClientPathContext::new(
        vec![
            "quic://127.0.0.1:10912"
                .parse::<PathSpec>()
                .expect("test path"),
        ],
        ClientSecurityConfig::for_test(
            SharedSecret::new(b"0123456789abcdef0123456789abcdef".to_vec()).expect("secret"),
        ),
        ResourceLimits::default(),
    )
    .expect("client context");
    let stream_id = StreamId(908);
    let (commands, _receivers) = reliable_path_command_channels(1);
    let opened = OpenedRemoteStream::pending(
        test_stream(
            stream_id,
            UnderlayProtocol::Udp,
            0,
            commands,
            TrafficClass::Latency,
        ),
        0,
    );
    let (mut remotes, _remote_input) = ReliableRelayRemoteSet::new(opened, 4);
    let mut startup = singleton_return_plan(&remotes);
    let failed = remotes.paths[0].instance();
    context.install_relay_path_instance_for_test(failed);
    drop(
        remotes
            .remove_path_instance(failed)
            .expect("remove failed attachment"),
    );
    let retry_delay = Duration::from_secs(1);
    let mut suppressions = ClientRelayPathOpenSuppressions::default();
    suppressions.suppress(failed, tokio::time::Instant::now() + retry_delay);
    let spec = ReliableRelayOpenSpec::new(
        TargetAddr::Ip("127.0.0.1:9".parse().expect("test target")),
        TrafficClass::Latency,
    );
    let send_stream = ReliableSendStream::new(stream_id, context.mux_limits);
    let mut attempted = HashSet::new();
    let mut pending = HashMap::new();
    let (result_tx, _result_rx) = mpsc::channel(1);

    assert!(!spawn_reliable_relay_disconnected_path_open(
        &context,
        &spec,
        &mut startup,
        ReliableRelayPathLanes::same(TrafficClass::Latency),
        &remotes,
        &send_stream,
        &suppressions,
        &mut attempted,
        &mut pending,
        &result_tx,
    ));
    tokio::time::advance(retry_delay).await;
    assert!(spawn_reliable_relay_disconnected_path_open(
        &context,
        &spec,
        &mut startup,
        ReliableRelayPathLanes::same(TrafficClass::Latency),
        &remotes,
        &send_stream,
        &suppressions,
        &mut attempted,
        &mut pending,
        &result_tx,
    ));
    cancel_pending_additional_path_opens(stream_id, &mut pending);
}

#[tokio::test]
async fn stale_additional_path_result_cannot_consume_replacement_open() {
    let key = RelayPathKey {
        underlay: UnderlayProtocol::Tcp,
        index: 0,
    };
    let stale_generation = next_relay_additional_path_open_generation();
    let current_generation = next_relay_additional_path_open_generation();
    let mut pending = HashMap::from([(
        key,
        RelayAdditionalPathOpenTask {
            generation: current_generation,
            startup_ordinal: None,
            spawned_at: Instant::now(),
            startup_expected_instance: None,
            #[cfg(feature = "lab-diagnostics")]
            lane: TrafficClass::Throughput,
            handle: tokio::spawn(std::future::pending()),
        },
    )]);

    assert!(
        take_matching_additional_path_open(&mut pending, key, stale_generation).is_none(),
        "a delayed result must not consume a newer open for the same path"
    );
    assert_eq!(pending.len(), 1);

    take_matching_additional_path_open(&mut pending, key, current_generation)
        .expect("exact open generation")
        .handle
        .abort();
    assert!(pending.is_empty());
}

#[tokio::test(start_paused = true)]
async fn completed_open_cleanup_cannot_hold_actor_past_accepted_copy_deadline() {
    let stream_id = StreamId(909);
    let key = RelayPathKey {
        underlay: UnderlayProtocol::Tcp,
        index: 1,
    };
    let stale_generation = next_relay_additional_path_open_generation();
    let current_generation = next_relay_additional_path_open_generation();
    let (initial_commands, _initial_receivers) = reliable_path_command_channels(1);
    let initial = OpenedRemoteStream::pending(
        test_stream(
            stream_id,
            UnderlayProtocol::Tcp,
            0,
            initial_commands,
            TrafficClass::Throughput,
        ),
        0,
    );
    let (mut remotes, _remote_input) = ReliableRelayRemoteSet::new(initial, 4);
    let mut startup = singleton_return_plan(&remotes);
    let mut send_stream = ReliableSendStream::new(stream_id, MuxLimits::default());
    let mut last_stream_progress_at = Instant::now();
    let mut pending = HashMap::from([(
        key,
        RelayAdditionalPathOpenTask {
            generation: current_generation,
            startup_ordinal: None,
            spawned_at: Instant::now(),
            startup_expected_instance: None,
            #[cfg(feature = "lab-diagnostics")]
            lane: TrafficClass::Throughput,
            handle: tokio::spawn(std::future::pending()),
        },
    )]);
    let (stale_commands, mut stale_receivers) = reliable_path_command_channels(1);
    stale_commands
        .send_control(ReliablePathCommand::CloseStream(StreamId(999)))
        .await
        .expect("fill bounded control queue");
    let stale = OpenedRemoteStream::pending(
        test_stream(
            stream_id,
            UnderlayProtocol::Tcp,
            key.index,
            stale_commands,
            TrafficClass::Throughput,
        ),
        key.index,
    );
    let (result_tx, mut result_rx) = mpsc::channel(1);
    result_tx
        .send(RelayAdditionalPathOpenResult {
            key,
            generation: stale_generation,
            mode: ReliableRelayAttachMode::Recovery,
            startup_ordinal: None,
            startup_expected_instance: None,
            result: Ok(stale),
        })
        .await
        .expect("publish stale completed open");
    let accepted_copy_deadline = tokio::time::Instant::now() + Duration::from_millis(10);

    assert!(!drain_completed_additional_path_opens(
        stream_id,
        &mut startup,
        &mut remotes,
        &mut send_stream,
        false,
        TrafficClass::Throughput,
        &mut pending,
        &mut result_rx,
        &mut last_stream_progress_at,
    ));
    assert_eq!(
        pending.get(&key).map(|task| task.generation),
        Some(current_generation),
        "a stale completion must not consume the replacement open",
    );

    tokio::time::advance(Duration::from_millis(10)).await;
    assert!(accepted_copy_wake_is_due(
        Some(accepted_copy_deadline.into_std()),
        tokio::time::Instant::now().into_std(),
    ));

    assert!(matches!(
        recv_reliable_path_command(&mut stale_receivers).await,
        Some(ReliablePathCommand::SendFrame(Frame::StreamDetach {
            stream_id: retired,
        })) if retired == stream_id
    ));
    assert!(matches!(
        recv_reliable_path_command(&mut stale_receivers).await,
        Some(ReliablePathCommand::CloseStream(retired)) if retired == stream_id
    ));
    cancel_pending_additional_path_opens(stream_id, &mut pending);
}

#[tokio::test]
async fn additional_attachment_timeout_preserves_live_carrier_health_and_work_accounting() {
    let security = ClientSecurityConfig::for_test(
        SharedSecret::new(b"0123456789abcdef0123456789abcdef".to_vec()).expect("secret"),
    );
    let context = ClientPathContext::new(
        ["tcp://127.0.0.1:11173", "tcp://127.0.0.1:11174"]
            .into_iter()
            .map(|path| path.parse::<PathSpec>().expect("test path"))
            .collect(),
        security,
        ResourceLimits::default(),
    )
    .expect("client context");
    let candidate = RelayPathKey {
        underlay: UnderlayProtocol::Tcp,
        index: 1,
    };
    let candidate_instance = next_carrier_path_instance_id();
    let before = {
        let mut health = context.health().lock().expect("path health");
        let record = health
            .tcp_record_mut(candidate.index)
            .expect("candidate record");
        record.install_peer_usage(candidate_instance, 0, PathUsage::Available);
        record.relay_bytes_in_flight = 65_536;
        record.relay_queue_bytes = 131_072;
        record.product_delivery_rate_bps = Some(250_000_000.0);
        record.product_delivery_sample_bytes = 1_048_576;
        record.path_proof_success = true;
        (
            record.eligibility_fingerprint(),
            record.consecutive_failures,
            record.failed_until,
            record.active_flows,
            record.relay_bytes_in_flight,
            record.relay_queue_bytes,
            record.product_delivery_rate_bps,
            record.product_delivery_sample_bytes,
            record.path_proof_success,
        )
    };

    let stream_id = StreamId(5);
    let (commands, _receivers) = reliable_path_command_channels(1);
    let opened = OpenedRemoteStream::pending(
        test_stream(
            stream_id,
            UnderlayProtocol::Tcp,
            0,
            commands,
            TrafficClass::Throughput,
        ),
        0,
    );
    let (mut remotes, _remote_input) = ReliableRelayRemoteSet::new(opened, 4);
    let membership = remotes.path_instances();
    let mut send_stream = ReliableSendStream::new(stream_id, context.mux_limits);
    let mut last_stream_progress_at = Instant::now();

    assert!(
        handle_additional_path_open_result(
            stream_id,
            &mut remotes,
            &mut send_stream,
            false,
            TrafficClass::Throughput,
            RelayAdditionalPathOpenResult {
                key: candidate,
                generation: next_relay_additional_path_open_generation(),
                mode: ReliableRelayAttachMode::BulkStriping,
                startup_ordinal: None,
                startup_expected_instance: None,
                result: Err(RuntimeError::PathOpenTimedOut),
            },
            0,
            &mut last_stream_progress_at,
        )
        .is_none()
    );
    assert_eq!(remotes.path_instances(), membership);

    let after = {
        let health = context.health().lock().expect("path health");
        let record = health
            .tcp_record(candidate.index)
            .expect("candidate record");
        (
            record.eligibility_fingerprint(),
            record.consecutive_failures,
            record.failed_until,
            record.active_flows,
            record.relay_bytes_in_flight,
            record.relay_queue_bytes,
            record.product_delivery_rate_bps,
            record.product_delivery_sample_bytes,
            record.path_proof_success,
        )
    };
    assert_eq!(after, before);
}

#[test]
fn receive_hole_reinjection_requires_live_remote_and_buffered_gap() {
    let mut recv_stream = ReliableRecvStream::new(StreamId(4), MuxLimits::default());
    recv_stream
        .receive_data(0, bytes::Bytes::from_static(b"prefix"))
        .expect("contiguous prefix");
    recv_stream
        .receive_data(1024, bytes::Bytes::from_static(b"gap"))
        .expect("out-of-order data");

    assert!(reliable_relay_receive_hole_reinjection_active(
        &recv_stream,
        true
    ));
    assert!(!reliable_relay_receive_hole_reinjection_active(
        &recv_stream,
        false
    ));
}

#[tokio::test]
async fn withdrawn_startup_preserves_terminal_result_before_and_after_publication_wait() {
    for native_result_ready in [false, true] {
        let stream_id = StreamId(58_403);
        let key = relay_key(UnderlayProtocol::Udp, 0);
        let generation = next_relay_additional_path_open_generation();
        let (result_tx, mut result_rx) = mpsc::channel(1);
        result_tx
            .send(RelayAdditionalPathOpenResult {
                key,
                generation: next_relay_additional_path_open_generation(),
                mode: ReliableRelayAttachMode::Recovery,
                startup_ordinal: None,
                startup_expected_instance: None,
                result: Err(RuntimeError::ReliablePathSessionClosed),
            })
            .await
            .expect("fill bounded result channel");
        let (native_done_tx, native_done_rx) = tokio::sync::oneshot::channel();
        let (publishing_tx, publishing_rx) = tokio::sync::oneshot::channel();
        let handle = tokio::spawn(async move {
            native_done_rx.await.expect("complete native operation");
            let _ = publishing_tx.send(());
            result_tx
                .send(RelayAdditionalPathOpenResult {
                    key,
                    generation,
                    mode: ReliableRelayAttachMode::Recovery,
                    startup_ordinal: Some(1),
                    startup_expected_instance: None,
                    result: Err(RuntimeError::RemoteReset(
                        crate::protocol::ResetReason::RemoteClosed,
                    )),
                })
                .await
                .expect("preserve authenticated terminal publication");
        });
        let mut pending = HashMap::from([(
            key,
            RelayAdditionalPathOpenTask {
                generation,
                startup_ordinal: Some(1),
                spawned_at: Instant::now(),
                startup_expected_instance: None,
                #[cfg(feature = "lab-diagnostics")]
                lane: TrafficClass::Latency,
                handle,
            },
        )]);
        let mut native_done_tx = Some(native_done_tx);
        let mut publishing_rx = Some(publishing_rx);
        if native_result_ready {
            native_done_tx.take().unwrap().send(()).unwrap();
            tokio::time::timeout(Duration::from_secs(1), publishing_rx.take().unwrap())
                .await
                .expect("publisher reaches full channel")
                .expect("publication started");
        }
        let mut withdrawn = WithdrawnStartupPathOpens::default();
        withdraw_pending_startup_path_opens(stream_id, &mut pending, &mut withdrawn);
        assert!(pending.is_empty());
        assert_eq!(withdrawn.tasks.len(), 1);
        assert!(
            !withdrawn.tasks[0].is_finished(),
            "h changes eligibility, not native/result lifetime"
        );
        if !native_result_ready {
            native_done_tx
                .take()
                .unwrap()
                .send(())
                .expect("native operation survives withdrawal");
            tokio::time::timeout(Duration::from_secs(1), publishing_rx.take().unwrap())
                .await
                .expect("post-withdraw publisher starts")
                .expect("publication started");
        }
        let filler = result_rx
            .recv()
            .await
            .expect("release original channel occupant");
        assert!(matches!(
            filler.result,
            Err(RuntimeError::ReliablePathSessionClosed)
        ));
        let terminal = tokio::time::timeout(Duration::from_secs(1), result_rx.recv())
            .await
            .expect("terminal result survives full publication channel")
            .expect("terminal result");
        assert_eq!(terminal.generation, generation);
        assert!(matches!(
            terminal.terminal_error(),
            Some(RuntimeError::RemoteReset(
                crate::protocol::ResetReason::RemoteClosed
            ))
        ));
        withdrawn
            .tasks
            .pop()
            .unwrap()
            .await
            .expect("publisher completed without cancellation");
    }
}

#[tokio::test]
async fn withdrawn_startup_remains_owned_until_logical_drop_without_cancelling_ordinary() {
    let stream_id = StreamId(58_404);
    let startup_key = relay_key(UnderlayProtocol::Udp, 0);
    let ordinary_key = relay_key(UnderlayProtocol::Tcp, 1);
    let (started_tx, started_rx) = tokio::sync::oneshot::channel();
    let startup_handle = tokio::spawn(async move {
        let _ = started_tx.send(());
        std::future::pending::<()>().await;
    });
    let startup_abort = startup_handle.abort_handle();
    let ordinary_handle = tokio::spawn(std::future::pending::<()>());
    let ordinary_abort = ordinary_handle.abort_handle();
    let mut pending = HashMap::from([
        (
            startup_key,
            RelayAdditionalPathOpenTask {
                generation: next_relay_additional_path_open_generation(),
                startup_ordinal: Some(1),
                spawned_at: Instant::now(),
                startup_expected_instance: None,
                #[cfg(feature = "lab-diagnostics")]
                lane: TrafficClass::Latency,
                handle: startup_handle,
            },
        ),
        (
            ordinary_key,
            RelayAdditionalPathOpenTask {
                generation: next_relay_additional_path_open_generation(),
                startup_ordinal: None,
                spawned_at: Instant::now(),
                startup_expected_instance: None,
                #[cfg(feature = "lab-diagnostics")]
                lane: TrafficClass::Latency,
                handle: ordinary_handle,
            },
        ),
    ]);
    started_rx.await.expect("native task started");
    let mut withdrawn = WithdrawnStartupPathOpens::default();
    withdraw_pending_startup_path_opens(stream_id, &mut pending, &mut withdrawn);
    assert_eq!(pending.len(), 1);
    assert!(pending.contains_key(&ordinary_key));
    assert_eq!(withdrawn.tasks.len(), 1);
    assert!(!startup_abort.is_finished());
    assert!(!ordinary_abort.is_finished());
    withdraw_pending_startup_path_opens(stream_id, &mut pending, &mut withdrawn);
    assert_eq!(
        withdrawn.tasks.len(),
        1,
        "repeated prefix observation cannot duplicate ownership"
    );
    drop(withdrawn);
    tokio::time::timeout(Duration::from_secs(1), async {
        while !startup_abort.is_finished() {
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("logical-owner drop aborts the unfinished native task");
    assert!(
        !ordinary_abort.is_finished(),
        "withdrawn lifetime does not own an ordinary attempt"
    );
    let ordinary = pending.remove(&ordinary_key).unwrap();
    ordinary.handle.abort();
    assert!(ordinary.handle.await.unwrap_err().is_cancelled());
}

#[tokio::test]
async fn unattached_automatic_bulk_path_ignores_backup_and_non_bulk_paths() {
    let context = ClientPathContext::new(
        vec![
            "tcp://127.0.0.1:12910?max-tcp-carriers=1"
                .parse()
                .expect("regular tcp"),
            "tcp://127.0.0.1:12911?backup=true&max-tcp-carriers=1"
                .parse()
                .expect("backup tcp"),
            "quic://127.0.0.1:12912?allow-bulk=false"
                .parse()
                .expect("non-bulk quic"),
        ],
        ClientSecurityConfig::for_test(
            SharedSecret::new(b"0123456789abcdef0123456789abcdef".to_vec()).expect("secret"),
        ),
        ResourceLimits::default(),
    )
    .expect("context");
    let stream_id = StreamId(77_201);
    let (commands, _receivers) = reliable_path_command_channels(1);
    let opened = OpenedRemoteStream::pending(
        test_stream(
            stream_id,
            UnderlayProtocol::Tcp,
            0,
            commands,
            TrafficClass::Latency,
        ),
        0,
    );
    let (mut remotes, _remote_input) = ReliableRelayRemoteSet::new(opened, 4);
    assert!(
        !has_unattached_automatic_bulk_path(&context, &remotes),
        "once the sole automatic-bulk path is attached, backup and non-bulk paths must not trigger preopen discovery"
    );
    assert!(reliable_relay_additional_path_open_candidates(&context, &remotes).is_empty());
    // Detaching the regular path restores eligibility immediately.
    remotes.remove_path_at(0);
    assert!(has_unattached_automatic_bulk_path(&context, &remotes));
}

#[tokio::test]
async fn ordinary_membership_tracks_actual_owners_and_reopens_a_vacated_slot() {
    use crate::runtime::relay::discovery::{Invitations, OrdinaryDiscovery};
    let context = ClientPathContext::new(
        [
            "tcp://127.0.0.1:12913?max-tcp-carriers=1",
            "tcp://127.0.0.1:12914?max-tcp-carriers=1",
            "quic://127.0.0.1:12915?backup=true",
        ]
        .into_iter()
        .map(|p| p.parse::<PathSpec>().unwrap())
        .collect(),
        ClientSecurityConfig::for_test(
            SharedSecret::new(b"0123456789abcdef0123456789abcdef".to_vec()).unwrap(),
        ),
        ResourceLimits::default(),
    )
    .unwrap();
    let mut discovery = OrdinaryDiscovery::default();
    let q = crate::model::capacity::min_reliable_service_quantum_bytes(context.mux_limits) as u64;
    let mut receivers = Vec::new();
    let mut attach = |underlay, index| {
        let (tx, rx) = reliable_path_command_channels(1);
        receivers.push(rx);
        OpenedRemoteStream::pending(
            test_stream(StreamId(100), underlay, index, tx, TrafficClass::Latency),
            index,
        )
    };
    let (mut remotes, _inbox) = ReliableRelayRemoteSet::new(attach(UnderlayProtocol::Udp, 0), 4);
    // A surviving backup cannot prevent return to ordinary service.
    assert_eq!(
        discovery.invitations(&context, &remotes, Some(0), 0),
        Invitations::All
    );
    assert_eq!(
        remotes.attach_candidate(attach(UnderlayProtocol::Tcp, 0)),
        ReliableRelayAttachOutcome::Attached
    );
    assert_eq!(
        discovery.invitations(&context, &remotes, None, 0),
        Invitations::All
    );
    assert_eq!(
        discovery.invitations(&context, &remotes, Some(2 * q - 1), 0),
        Invitations::AtMost(0)
    );
    assert!(discovery.watches_response(q, &context));
    assert!(!discovery.watches_response(q - 1, &context));
    assert_eq!(
        discovery.invitations(&context, &remotes, Some(2 * q), 0),
        Invitations::AtMost(1)
    );
    assert_eq!(
        discovery.invitations(&context, &remotes, Some(2 * q), 1),
        Invitations::AtMost(0)
    );
    assert_eq!(
        remotes.attach_candidate(attach(UnderlayProtocol::Tcp, 1)),
        ReliableRelayAttachOutcome::Attached
    );
    assert_eq!(
        discovery.invitations(&context, &remotes, Some(8 * q), 0),
        Invitations::AtMost(0)
    );
    assert!(!discovery.watches_response(q, &context));
    let instance = remotes
        .path_instance_for_key(relay_key(UnderlayProtocol::Tcp, 1))
        .unwrap();
    drop(remotes.remove_path_instance(instance).unwrap());
    assert_eq!(
        discovery.invitations(&context, &remotes, Some(2 * q), 0),
        Invitations::AtMost(1)
    );
    drop(receivers);
    assert_eq!(
        discovery.invitations(&context, &remotes, Some(0), 0),
        Invitations::All
    );
}

#[test]
fn stalled_recovery_visits_each_eligible_slot_even_after_provisional_failure() {
    let a = RelayPathKey {
        underlay: UnderlayProtocol::Tcp,
        index: 0,
    };
    let b = RelayPathKey {
        underlay: UnderlayProtocol::Tcp,
        index: 1,
    };
    let c = RelayPathKey {
        underlay: UnderlayProtocol::Udp,
        index: 0,
    };
    let mut pass = RecoveryPass::default();
    let mut launch = |frontier, slots: &[RelayPathKey]| {
        let tried = pass.at(frontier);
        let next = next_untried_path(slots, tried).or_else(|| slots.first().copied())?;
        tried.insert(next);
        Some(next)
    };
    let miss = RecoveryFrontier::Response(1);
    // Each pending claim has already failed when the next timer fires.
    // The highest-ranked slot can alternate. Neither gets another turn
    // while c is still untried and continuously eligible.
    assert_eq!(launch(miss, &[a, b, c]), Some(a));
    assert_eq!(launch(miss, &[a, b, c]), Some(b));
    assert_eq!(launch(miss, &[]), None);
    assert_eq!(launch(miss, &[b, a, c]), Some(c));
    assert_eq!(launch(miss, &[b, a, c]), Some(b));
    assert_eq!(
        launch(miss, &[b]),
        Some(b),
        "one survivor never waits for a new round"
    );
    assert_eq!(launch(RecoveryFrontier::Response(2), &[b, c]), Some(b));
    assert_eq!(launch(RecoveryFrontier::Request(2), &[b, c]), Some(b));
    assert_eq!(launch(RecoveryFrontier::Request(2), &[b, c]), Some(c));
}

#[test]
fn an_unserved_open_can_continue_once_and_never_repeat_the_pass() {
    let now = Instant::now();
    let mut pass = RecoveryPass::default();
    let current = Some((4, 5));
    let choices = [0, 1].map(|index| RelayPathKey {
        underlay: UnderlayProtocol::Tcp,
        index,
    });
    let (_, at) = pass.request_opportunity(current, now, None).unwrap();
    let first = pass.begin_stall(at.into_std(), None, None);
    let initial = pass.claim(&first, true).unwrap();
    assert!(matches!(initial, RecoveryOpportunity::Timed(_)));
    let slot = initial.select(&choices, pass.for_stall(0)).unwrap();
    assert!(pass.for_stall(0).insert(slot));
    let t = at.into_std();
    pass.opened(t);
    let (_, retry) = pass.request_opportunity(current, t, None).unwrap();
    let early = pass.begin_stall(t, None, None);
    assert!(!pass.unserved(false));
    assert_eq!(
        pass.claim(&early, false),
        None,
        "pending work still owns the turn"
    );
    assert!(pass.unserved(true));
    assert_eq!(
        pass.claim(&early, true),
        Some(RecoveryOpportunity::Unserved)
    );
    assert_eq!(pass.claim(&early, true), None);
    let other = RecoveryOpportunity::Unserved
        .select(&choices, pass.for_stall(0))
        .unwrap();
    assert_ne!(other, slot);
    assert!(pass.for_stall(0).insert(other));
    pass.opened(t);
    assert_eq!(
        pass.claim(&early, true)
            .unwrap()
            .select(&choices, pass.for_stall(0)),
        None
    );
    assert_eq!(pass.claim(&early, true), None);
    assert_eq!(pass.request_opportunity(current, t, None).unwrap().1, retry);
    let due = pass.begin_stall(retry.into_std(), None, None);
    assert_eq!(
        pass.claim(&due, true)
            .unwrap()
            .select(&choices, pass.for_stall(0)),
        Some(slot)
    );
    for next in [None, Some((5, 5)), Some((4, 6))] {
        pass.request_opportunity(current, t, None);
        pass.opened(t);
        pass.request_opportunity(next, t, None);
        assert!(
            !pass.unserved(true),
            "a new frontier or member cannot inherit a return"
        );
    }
}

#[test]
fn ordinary_first_opening_spends_the_waiting_requests_recovery_pass() {
    let now = Instant::now();
    let mut pass = RecoveryPass::default();
    let keys = [0, 1].map(|index| RelayPathKey {
        underlay: UnderlayProtocol::Tcp,
        index,
    });
    let (_, due) = pass.request_opportunity(Some((18, 1)), now, None).unwrap();
    let turn = pass.begin_stall(now, Some(now.into()), None);
    assert!(turn.ordinary_due && !turn.request_due);
    assert!(pass.for_stall(0).insert(keys[0]));
    pass.opened(now);
    let at = due.into_std();
    let (_, later) = pass.request_opportunity(Some((18, 1)), at, None).unwrap();
    assert!(pass.begin_stall(later.into_std(), None, None).request_due);
    assert_eq!(next_untried_path(&keys, pass.for_stall(18)), Some(keys[1]));
    assert!(pass.at(RecoveryFrontier::Response(0)).is_empty());
    pass.request_opportunity(None, at, None);
    assert!(pass.for_stall(18).is_empty());
}

#[test]
fn alternating_holes_keep_independent_recovery_passes() {
    let slots = [0, 1].map(|index| RelayPathKey {
        underlay: UnderlayProtocol::Tcp,
        index,
    });
    let mut pass = RecoveryPass::default();
    let request = RecoveryFrontier::Request(8);
    let response = RecoveryFrontier::Response(8);
    for expected in slots {
        for direction in [request, response] {
            let tried = pass.at(direction);
            assert_eq!(next_untried_path(&slots, tried), Some(expected));
            tried.insert(expected);
            assert_eq!(next_untried_path(&[], tried), None);
        }
    }
    assert!(pass.at(RecoveryFrontier::Request(9)).is_empty());
    assert_eq!(pass.at(response).len(), 2);
}

#[tokio::test]
async fn datagram_lease_cannot_hide_a_reliable_invitation_or_grant_payload_credit() {
    use crate::model::capacity::{MAX_RELIABLE_SERVICE_QUANTUM_BYTES, PATH_OPEN_SCORE_BYTES};
    let context = ClientPathContext::new(
        [
            "tcp://127.0.0.1:12300?max-tcp-carriers=1",
            "tcp://127.0.0.1:12301?max-tcp-carriers=1&expensive=true",
            "tcp://127.0.0.1:12302?max-tcp-carriers=1&allow-bulk=false",
            "tcp://127.0.0.1:12303?max-tcp-carriers=1&backup=true",
            "quic://127.0.0.1:12304",
        ]
        .into_iter()
        .map(|s| s.parse::<PathSpec>().unwrap())
        .collect(),
        ClientSecurityConfig::for_test(
            SharedSecret::new(b"0123456789abcdef0123456789abcdef".to_vec()).unwrap(),
        ),
        ResourceLimits::default(),
    )
    .unwrap();
    let tcp = relay_key(UnderlayProtocol::Tcp, 0);
    let quic = relay_key(UnderlayProtocol::Udp, 0);
    let (main_tx, _main_rx) = reliable_path_command_channels(8);
    let main = OpenedRemoteStream::pending(
        test_stream(
            StreamId(41),
            quic.underlay,
            0,
            main_tx,
            TrafficClass::Throughput,
        ),
        0,
    );
    let (mut remotes, _input) = ReliableRelayRemoteSet::new(main, 4);
    context.install_relay_path_instance_for_test(remotes.path_instance_for_key(quic).unwrap());
    for index in 0..4 {
        context.install_relay_path_instance_for_test(RelayPathInstance {
            key: relay_key(UnderlayProtocol::Tcp, index),
            path_instance_id: next_carrier_path_instance_id(),
            attachment_id: 0,
        });
    }
    {
        let mut h = context.health().lock().unwrap();
        let q = &mut h.udp[0];
        let now = std::time::Instant::now();
        q.carrier_srtt_ms = Some(200.);
        q.carrier_delivery_rate_bps = Some(75_000_000.);
        q.carrier_delivery_samples = 1;
        q.carrier_delivery_sample_bytes = MAX_RELIABLE_SERVICE_QUANTUM_BYTES as u64;
        q.carrier_last_delivery_at = Some(now);
        q.carrier_bulk_proof_expires_at = Some(now + Duration::from_secs(60));
        q.carrier_ack_derived_data_seen = true;
        h.tcp[0].set_peer_timing_for_test(40., 1.);
    }
    let discover = |remotes: &ReliableRelayRemoteSet| {
        reliable_relay_additional_path_open_candidates(&context, remotes)
            .into_iter()
            .map(|(key, _)| key)
            .collect::<Vec<_>>()
    };
    let admitted = || context.ordered_reliable_bulk_striping_path_keys(PATH_OPEN_SCORE_BYTES);
    assert_eq!(admitted(), [quic]);
    assert_eq!(discover(&remotes), [tcp]);
    let other = context
        .reserve_relay_path_load(tcp, TrafficClass::RealtimeDatagram)
        .unwrap();
    assert_eq!(admitted(), [quic]);
    assert_eq!(
        discover(&remotes),
        [tcp],
        "an unrelated datagram lease hid the only untried reliable member"
    );
    let lat = context
        .reserve_relay_path_load(tcp, TrafficClass::Latency)
        .unwrap();
    assert!(
        discover(&remotes).is_empty(),
        "a pending reliable claimant can supply proof"
    );
    {
        let h = context.health().lock().unwrap();
        assert_eq!(h.tcp[0].active_flows, 2);
        assert!(!h.tcp[0].path_proof_success);
    }
    drop(lat);
    assert_eq!(discover(&remotes), [tcp]);
    drop(other);
    assert_eq!(discover(&remotes), [tcp]);
    let (tx, _rx) = reliable_path_command_channels(8);
    let accepted = OpenedRemoteStream::pending(
        test_stream(StreamId(41), tcp.underlay, 0, tx, TrafficClass::Throughput),
        0,
    );
    assert_eq!(
        remotes.attach_candidate(accepted),
        ReliableRelayAttachOutcome::Attached
    );
    assert!(discover(&remotes).is_empty());
}

#[test]
fn unanswered_request_does_not_defer_an_independent_response_retry() {
    let now = Instant::now();
    let period = peer_pto_from_snapshot(None);
    let response_retry = reliable_relay_product_stall_deadline(now, Some(now), None);
    let mut pass = RecoveryPass::default();
    // An ACK on the request advances the frontier while a response is still
    // pending. The first turn for the new head precedes the response retry.
    let new_head = now + period + period / 2;
    let (_, due) = pass
        .request_opportunity(Some((1024, 1)), new_head, None)
        .unwrap();
    assert!(due < response_retry);
    let early = pass.begin_stall(due.into_std(), Some(response_retry), Some(now));
    assert!(early.request_due && !early.ordinary_due);
    assert_eq!(early.superseded_before, None);
    assert!(!early.charge_ordinary(false));
    assert!(early.charge_ordinary(true));
    let retry = pass.begin_stall(response_retry.into_std(), Some(response_retry), Some(now));
    assert!(retry.ordinary_due && !retry.request_due);
    assert_eq!(retry.superseded_before, Some(now));
}

#[test]
fn a_shared_stall_wake_keeps_the_latest_mature_cutoff() {
    let now = Instant::now();
    let period = peer_pto_from_snapshot(None);
    let ordinary = reliable_relay_product_stall_deadline(now, Some(now), None);
    let mut pass = RecoveryPass::default();
    let (_, due) = pass
        .request_opportunity(Some((1024, 1)), ordinary.into_std() - period, None)
        .unwrap();
    assert_eq!(ordinary, due);
    let both = pass.begin_stall(due.into_std(), Some(ordinary), Some(now));
    assert!(both.request_due && both.ordinary_due);
    assert_eq!(both.superseded_before, Some(now));
    // A delayed wake may find two different, fully earned cutoffs.
    let later = due.into_std() + period;
    let next = reliable_relay_product_stall_deadline(later, Some(later), None);
    let both = pass.begin_stall(next.into_std(), Some(next), Some(later));
    assert!(both.request_due && both.ordinary_due);
    assert_eq!(both.superseded_before, Some(later));
}
