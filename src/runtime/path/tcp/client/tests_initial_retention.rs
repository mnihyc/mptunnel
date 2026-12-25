//! Real authenticated TCP producers exercise the finite initial coordinator.
use super::*;
use crate::model::path::RelayPathKey;
use crate::protocol::{ResetReason, StreamReturnPlan};
use crate::runtime::relay::open::{open_remote_stream_until, reliable_initial_open_timeout};
use futures::stream::FuturesUnordered;
use futures::{FutureExt, StreamExt};

type Peer = EncryptedFramedStream<TcpStream>;

struct Fixture {
    context: ClientPathContext,
    peers: Vec<Peer>,
}

impl Fixture {
    async fn new() -> Self {
        Self::new_with_path_count(2).await
    }

    async fn new_with_path_count(path_count: usize) -> Self {
        let mut listeners = Vec::new();
        let mut paths = Vec::new();
        for _ in 0..path_count {
            let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let address = listener.local_addr().unwrap();
            paths.push(
                format!("tcp://{address}?max-tcp-carriers=1")
                    .parse()
                    .unwrap(),
            );
            listeners.push(listener);
        }
        let secret = SharedSecret::new(b"0123456789abcdef0123456789abcdef".to_vec()).unwrap();
        let server = crate::runtime::node::server::new_identity_runtime(
            Vec::new(),
            OutboundConfig::Direct,
            crate::config::DEFAULT_OUTBOUND_CONNECT_TIMEOUT,
            ServerSecurityConfig::for_test(secret.clone()),
            MppPerformanceConfig::default(),
            ResourceLimits::default(),
        );
        let context = ClientPathContext::new(
            paths,
            ClientSecurityConfig::for_test(secret),
            ResourceLimits::default(),
        )
        .unwrap();
        let mut peers = Vec::new();
        for (index, listener) in listeners.iter().enumerate() {
            let (ready, (peer, _)) = tokio::time::timeout(PEER_GUARD, async {
                tokio::join!(
                    context.tcp_sessions[index]
                        .prepare_connection(tokio::time::Instant::now() + Duration::from_secs(10)),
                    accept_authenticated_peer(listener, &server.paths, context.session_id),
                )
            })
            .await
            .expect("authenticate both real candidates");
            ready.unwrap();
            peers.push(peer);
        }
        Self { context, peers }
    }
}

async fn submitted_peer(mut peer: Peer, index: usize) -> (Peer, usize, StreamId, StreamReturnPlan) {
    assert!(matches!(
        peer.read_frame().await.unwrap(),
        Frame::PathMetrics { .. }
    ));
    let (stream_id, plan) = match peer.read_frame().await.unwrap() {
        Frame::OpenStream {
            stream_id,
            return_plan,
            ..
        } => (stream_id, return_plan),
        frame => panic!("expected actual CREATE, got {frame:?}"),
    };
    assert_eq!(plan.phase, crate::protocol::StreamAttachmentPhase::Create);
    assert!(
        matches!(peer.read_frame().await.unwrap(), Frame::StreamMaxData { stream_id: id, max_offset } if id == stream_id && max_offset > 0)
    );
    (peer, index, stream_id, plan)
}

async fn grant(peer: &mut Peer, stream_id: StreamId, max_offset: u64) {
    peer.write_frame(&Frame::StreamMaxData {
        stream_id,
        max_offset,
    })
    .await
    .unwrap();
    peer.flush().await.unwrap();
}

async fn routed(peer: &mut Peer, nonce: u64) {
    peer.write_frame(&Frame::Ping { nonce }).await.unwrap();
    peer.flush().await.unwrap();
    loop {
        match peer.read_frame().await.unwrap() {
            Frame::Pong { nonce: received } if received == nonce => return,
            Frame::Ping { nonce } => {
                peer.write_frame(&Frame::Pong { nonce }).await.unwrap();
                peer.flush().await.unwrap();
            }
            Frame::PathMetrics { .. } | Frame::PathProofData { .. } | Frame::Pong { .. } => {}
            frame => panic!("unexpected frame while waiting for routed Pong: {frame:?}"),
        }
    }
}

async fn detached(peer: &mut Peer, stream_id: StreamId) {
    loop {
        match peer.read_frame().await.unwrap() {
            Frame::StreamDetach { stream_id: id } => {
                assert_eq!(id, stream_id);
                return;
            }
            Frame::Ping { nonce } => {
                peer.write_frame(&Frame::Pong { nonce }).await.unwrap();
                peer.flush().await.unwrap();
            }
            Frame::PathMetrics { .. } | Frame::PathProofData { .. } => {}
            frame => panic!("unexpected retirement output: {frame:?}"),
        }
    }
}

async fn settle_actors(context: &ClientPathContext) {
    let terminals: Vec<_> = context
        .tcp_sessions
        .iter()
        .map(|handle| {
            handle
                .member
                .lock()
                .unwrap()
                .current
                .as_ref()
                .unwrap()
                .terminal
                .clone()
        })
        .collect();
    context.tcp_sessions[0]
        .runtime
        .state
        .session_lifecycle()
        .retire(CloseReason::Normal);
    tokio::time::timeout(PEER_GUARD, async {
        while terminals
            .iter()
            .any(|terminal| !terminal.load(Ordering::Acquire))
        {
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("all real carrier actor owners settle");
}

#[tokio::test]
async fn tcp_datagram_close_after_full_inbox_keeps_carrier_and_sibling_usable() {
    use crate::protocol::DatagramFlowId;
    use crate::runtime::path::received::ReceivedPathFrame;
    let Fixture { context, mut peers } = Fixture::new_with_path_count(1).await;
    let mut peer = peers.pop().unwrap();
    let session = &context.tcp_sessions[0];
    let instance = session.connection_instance_id();
    let deadline = tokio::time::Instant::now() + PEER_GUARD;
    let mut attachment = session.open_datagram_attachment(deadline, 1).await.unwrap();
    for flow_id in [DatagramFlowId(1), DatagramFlowId(2)] {
        attachment
            .open_flow(
                flow_id,
                TargetAddr::Ip(([127, 0, 0, 1], 53).into()),
                deadline,
            )
            .await
            .unwrap();
        loop {
            match tokio::time::timeout(PEER_GUARD, peer.read_frame())
                .await
                .unwrap()
                .unwrap()
            {
                Frame::OpenDatagramFlow { flow_id: id, .. } => {
                    assert_eq!(id, flow_id);
                    break;
                }
                Frame::PathMetrics { .. } | Frame::PathProofData { .. } | Frame::Pong { .. } => {}
                Frame::Ping { nonce } => {
                    peer.write_frame(&Frame::Pong { nonce }).await.unwrap();
                    peer.flush().await.unwrap();
                }
                frame => panic!("unexpected flow-open frame: {frame:?}"),
            }
        }
    }
    let feedback = Frame::DatagramFeedback {
        flow_id: DatagramFlowId(2),
        received: vec![],
    };
    peer.write_frame(&feedback).await.unwrap();
    peer.write_frame(&Frame::DatagramData {
        flow_id: DatagramFlowId(2),
        datagram_id: crate::protocol::DatagramId(1),
        ttl_ms: 10_000,
        payload: bytes::Bytes::from_static(b"reply"),
    })
    .await
    .unwrap();
    peer.write_frame(&Frame::DatagramClose {
        flow_id: DatagramFlowId(1),
    })
    .await
    .unwrap();
    // Pong witnesses the actor processing the entire prefix. The
    // consumer has left both metadata and DATA slots occupied.
    tokio::time::timeout(PEER_GUARD, routed(&mut peer, 301))
        .await
        .unwrap();
    assert!(matches!(
        attachment.next_frame().await.unwrap().frame,
        ReceivedPathFrame::Frame(Frame::DatagramFeedback {
            flow_id: DatagramFlowId(2),
            ..
        })
    ));
    assert!(matches!(
        attachment.next_frame().await.unwrap().frame,
        ReceivedPathFrame::Datagram(data) if data.payload.as_ref()==b"reply"
    ));
    let close = tokio::time::timeout(PEER_GUARD, attachment.next_frame())
        .await
        .expect("actual carrier actor resumes the retained close on capacity")
        .unwrap();
    assert!(matches!(
        close.frame,
        ReceivedPathFrame::Frame(Frame::DatagramClose {
            flow_id: DatagramFlowId(1)
        })
    ));
    peer.write_frame(&feedback).await.unwrap();
    tokio::time::timeout(PEER_GUARD, routed(&mut peer, 302))
        .await
        .unwrap();
    assert!(matches!(
        attachment.next_frame().await.unwrap().frame,
        ReceivedPathFrame::Frame(Frame::DatagramFeedback {
            flow_id: DatagramFlowId(2),
            ..
        })
    ));
    assert_eq!(session.connection_instance_id(), instance);
    drop(attachment);
    settle_actors(&context).await;
}

async fn retained_race(original_wins: bool) {
    let Fixture { context, peers } = Fixture::new().await;
    let identities: Vec<_> = context
        .tcp_sessions
        .iter()
        .map(|handle| handle.connection_instance_id())
        .collect();
    let mut submitted = FuturesUnordered::new();
    for (index, peer) in peers.into_iter().enumerate() {
        submitted.push(submitted_peer(peer, index));
    }
    let opening = open_remote_stream_until(
        &context,
        TargetAddr::Ip(([127, 0, 0, 1], 80).into()),
        TrafficClass::Latency,
        tokio::time::Instant::now() + Duration::from_secs(10),
    );
    tokio::pin!(opening);
    let peers = async {
        let (mut first, first_index, stream_id, first_plan) = submitted.next().await.unwrap();
        // Actual second OPEN/MAX, not elapsed time, proves the nominal successor entered.
        let (mut second, second_index, second_id, second_plan) = submitted.next().await.unwrap();
        assert_eq!(second_id, stream_id);
        assert_ne!(first_plan.candidate_ordinal, second_plan.candidate_ordinal);
        assert_eq!(first_plan.candidate_total, 2);
        assert_eq!(second_plan.candidate_total, 2);
        let (winner, winner_index) = if original_wins {
            (&mut first, first_index)
        } else {
            (&mut second, second_index)
        };
        grant(
            winner,
            stream_id,
            context.mux_limits.max_stream_window_bytes,
        )
        .await;
        (first, second, stream_id, winner_index)
    };
    let (opened, (mut first, mut second, stream_id, winner_index)) =
        tokio::time::timeout(PEER_GUARD, async { tokio::join!(&mut opening, peers) })
            .await
            .expect("actual retained/fallback peer race settles");
    let opened = opened.expect("the selected actual grant wins");
    assert_eq!(opened.path_index(), winner_index);
    assert_eq!(opened.stream().stream_id, stream_id);
    opened.retire_uncommitted();
    tokio::time::timeout(PEER_GUARD, async {
        tokio::join!(
            detached(&mut first, stream_id),
            detached(&mut second, stream_id)
        );
    })
    .await
    .expect("winner and submitted loser each retire through DETACH");
    let loser = if original_wins {
        &mut second
    } else {
        &mut first
    };
    tokio::time::timeout(PEER_GUARD, async {
        let Frame::PathProofData {
            path_id,
            proof_id,
            payload,
        } = loser.read_frame().await.unwrap()
        else {
            panic!("a withdrawn initial opening must obtain its own timing sample")
        };
        loser
            .write_frame(&crate::runtime::path::proof::path_proof_ack_frame(
                path_id,
                proof_id,
                payload.len(),
            ))
            .await
            .unwrap();
        // An authenticated exchange on this exact actor fences the previous ACK.
        routed(loser, 77).await;
    })
    .await
    .expect("unanswered opening challenges the peer without a heartbeat delay");
    let other = usize::from(winner_index == 0);
    let sample = context.health().lock().unwrap().tcp[other]
        .last_peer_round_trip()
        .unwrap();
    assert_eq!(
        sample.source,
        crate::runtime::path::peer_round_trip::PeerRoundTripSource::PathProof
    );

    for (handle, identity) in context.tcp_sessions.iter().zip(identities) {
        assert_eq!(handle.connection_instance_id(), identity);
    }
    settle_actors(&context).await;
}

#[tokio::test]
async fn withdrawn_initials_share_only_their_current_carrier_measurement() {
    let Fixture { context, peers } = Fixture::new_with_path_count(1).await;
    let mut peer = peers.into_iter().next().unwrap();
    let mut ack = None;
    tokio::time::timeout(PEER_GUARD, async {
        for step in 0..3 {
            let mut opening = Box::pin(open_remote_stream_until(
                &context,
                TargetAddr::Ip(([127, 0, 0, 1], 80).into()),
                TrafficClass::Latency,
                tokio::time::Instant::now() + Duration::from_secs(10),
            ));
            let (mut current, _, stream, _) = tokio::select! {
                submitted=submitted_peer(peer,0)=>submitted,
                _=&mut opening=>panic!("a silent peer cannot grant the request"),
            };
            drop(opening);
            detached(&mut current, stream).await;
            if step == 1 {
                // A response on the same actor fences the previous detach.
                // A second challenge before this PONG would be a duplicate.
                current
                    .write_frame(&Frame::Ping { nonce: 82 })
                    .await
                    .unwrap();
                current.flush().await.unwrap();
                assert!(matches!(
                    current.read_frame().await.unwrap(),
                    Frame::Pong { nonce: 82 }
                ));
                current.write_frame(&ack.take().unwrap()).await.unwrap();
                routed(&mut current, 83).await;
            } else {
                let Frame::PathProofData {
                    path_id,
                    proof_id,
                    payload,
                } = current.read_frame().await.unwrap()
                else {
                    panic!("no fresh observation after retiring the pending attempt")
                };
                ack = Some(crate::runtime::path::proof::path_proof_ack_frame(
                    path_id,
                    proof_id,
                    payload.len(),
                ));
            }
            peer = current;
        }
    })
    .await
    .expect("same-carrier cancellation and renewed sampling");
    settle_actors(&context).await;
}

#[tokio::test]
async fn tcp_initial_retained_original_wins_after_actual_fallback_submission() {
    retained_race(true).await;
}

#[tokio::test]
async fn tcp_initial_fallback_wins_and_retires_original() {
    retained_race(false).await;
}

#[tokio::test]
async fn tcp_initial_zero_max_before_nominal_decision_suppresses_fallback() {
    let Fixture { context, peers } = Fixture::new().await;
    let mut submitted = FuturesUnordered::new();
    for (index, peer) in peers.into_iter().enumerate() {
        submitted.push(submitted_peer(peer, index));
    }
    let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
    let opening = open_remote_stream_until(
        &context,
        TargetAddr::Ip(([127, 0, 0, 1], 80).into()),
        TrafficClass::Latency,
        deadline,
    );
    tokio::pin!(opening);
    let (mut peer, index, stream_id, _) = tokio::time::timeout(PEER_GUARD, async {
        tokio::select! { first = submitted.next() => first.unwrap(), _ = &mut opening => panic!("no peer MAX yet"), }
    }).await.unwrap();
    grant(&mut peer, stream_id, 0).await;
    // The logical opener stays unpolled while the actual actor handles MAX/Ping.
    tokio::time::timeout(PEER_GUARD, routed(&mut peer, 1510))
        .await
        .unwrap();
    let nominal = reliable_initial_open_timeout(
        &context,
        RelayPathKey {
            underlay: UnderlayProtocol::Tcp,
            index,
        },
        true,
    );
    tokio::time::pause();
    tokio::time::advance(nominal).await;
    assert!(
        opening.as_mut().now_or_never().is_none(),
        "zero admission is not logical success"
    );
    assert_eq!(
        context.reliable_selection_passes_for_test(),
        1,
        "actual first MAX suppresses timer-driven next CREATE"
    );
    tokio::time::resume();
    grant(
        &mut peer,
        stream_id,
        context.mux_limits.max_stream_window_bytes,
    )
    .await;
    let opened = tokio::time::timeout(PEER_GUARD, &mut opening)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(opened.path_index(), index);
    opened.retire_uncommitted();
    tokio::time::timeout(PEER_GUARD, detached(&mut peer, stream_id))
        .await
        .unwrap();
    drop(submitted);
    settle_actors(&context).await;
}

async fn logical_deadline_with_terminal(reset: bool) {
    let Fixture { context, peers } = Fixture::new().await;
    let mut submitted = FuturesUnordered::new();
    for (index, peer) in peers.into_iter().enumerate() {
        submitted.push(submitted_peer(peer, index));
    }
    let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
    let opening = open_remote_stream_until(
        &context,
        TargetAddr::Ip(([127, 0, 0, 1], 80).into()),
        TrafficClass::Latency,
        deadline,
    );
    tokio::pin!(opening);
    let (mut peer, _, stream_id, _) = tokio::time::timeout(PEER_GUARD, async {
        tokio::select! { first = submitted.next() => first.unwrap(), _ = &mut opening => panic!("no peer MAX yet"), }
    }).await.unwrap();
    grant(&mut peer, stream_id, 0).await;
    if reset {
        peer.write_frame(&Frame::StreamReset {
            stream_id,
            reason: ResetReason::RemoteClosed,
        })
        .await
        .unwrap();
    }
    tokio::time::timeout(PEER_GUARD, routed(&mut peer, 1511))
        .await
        .unwrap();
    // Advance only after actual authenticated processing. No production budget is changed.
    tokio::time::pause();
    tokio::time::advance(deadline.saturating_duration_since(tokio::time::Instant::now())).await;
    let result = opening.await;
    tokio::time::resume();
    let error = match result {
        Ok(opened) => {
            opened.retire_uncommitted();
            panic!("no positive target grant");
        }
        Err(error) => error,
    };
    if reset {
        assert!(
            matches!(error, RuntimeError::RemoteReset(ResetReason::RemoteClosed)),
            "{error:?}"
        );
    } else {
        assert!(
            matches!(
                error,
                RuntimeError::OutboundConnect(
                    crate::outbound::OutboundConnectError::ConnectTimeout
                )
            ),
            "{error:?}"
        );
    }
    drop(submitted);
    settle_actors(&context).await;
}

#[tokio::test]
async fn tcp_initial_singleton_accepts_first_max_after_setup_allowance() {
    let Fixture { context, peers } = Fixture::new_with_path_count(1).await;
    let peer = peers.into_iter().next().expect("single candidate peer");
    let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
    let opening = open_remote_stream_until(
        &context,
        TargetAddr::Ip(([127, 0, 0, 1], 80).into()),
        TrafficClass::Latency,
        deadline,
    );
    tokio::pin!(opening);
    let (mut peer, index, stream_id, plan) = tokio::time::timeout(PEER_GUARD, async {
        tokio::select! {
            request = submitted_peer(peer, 0) => request,
            _ = &mut opening => panic!("single-candidate open completed before peer MAX"),
        }
    })
    .await
    .expect("single candidate submits its native CREATE/MAX");
    assert_eq!(plan.candidate_total, 1);
    assert_eq!(plan.candidate_ordinal, 0);

    let setup = reliable_initial_open_timeout(
        &context,
        RelayPathKey {
            underlay: UnderlayProtocol::Tcp,
            index,
        },
        false,
    );
    tokio::time::pause();
    tokio::time::advance(setup + Duration::from_millis(1)).await;
    assert!(
        opening.as_mut().now_or_never().is_none(),
        "a fully submitted final candidate remains live beyond its setup allowance"
    );
    tokio::time::resume();

    grant(
        &mut peer,
        stream_id,
        context.mux_limits.max_stream_window_bytes,
    )
    .await;
    let opened = tokio::time::timeout(PEER_GUARD, &mut opening)
        .await
        .expect("late first MAX settles before the original logical deadline")
        .expect("late first MAX admits the still-live final candidate");
    assert_eq!(opened.path_index(), index);
    assert_eq!(opened.stream().stream_id, stream_id);
    assert_eq!(context.reliable_selection_passes_for_test(), 1);
    opened.retire_uncommitted();
    tokio::time::timeout(PEER_GUARD, detached(&mut peer, stream_id))
        .await
        .expect("the one accepted CREATE retires in order");
    settle_actors(&context).await;
}

#[tokio::test]
async fn tcp_initial_singleton_reset_after_setup_allowance_is_not_swallowed() {
    let Fixture { context, peers } = Fixture::new_with_path_count(1).await;
    let peer = peers.into_iter().next().expect("single candidate peer");
    let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
    let opening = open_remote_stream_until(
        &context,
        TargetAddr::Ip(([127, 0, 0, 1], 80).into()),
        TrafficClass::Latency,
        deadline,
    );
    tokio::pin!(opening);
    let (mut peer, index, stream_id, plan) = tokio::time::timeout(PEER_GUARD, async {
        tokio::select! {
            request = submitted_peer(peer, 0) => request,
            _ = &mut opening => panic!("single-candidate open completed before peer terminal"),
        }
    })
    .await
    .expect("single candidate submits its native CREATE/MAX");
    assert_eq!(plan.candidate_total, 1);
    let setup = reliable_initial_open_timeout(
        &context,
        RelayPathKey {
            underlay: UnderlayProtocol::Tcp,
            index,
        },
        false,
    );
    tokio::time::pause();
    tokio::time::advance(setup + Duration::from_millis(1)).await;
    assert!(
        opening.as_mut().now_or_never().is_none(),
        "the submitted request remains pending before its logical deadline"
    );
    tokio::time::resume();

    peer.write_frame(&Frame::StreamReset {
        stream_id,
        reason: ResetReason::Refused,
    })
    .await
    .unwrap();
    peer.flush().await.unwrap();
    let result = tokio::time::timeout(PEER_GUARD, &mut opening)
        .await
        .expect("authenticated RESET is handled before T");
    let error = match result {
        Ok(opened) => {
            opened.retire_uncommitted();
            panic!("a refused target must not be reported as success");
        }
        Err(error) => error,
    };
    assert!(
        matches!(error, RuntimeError::RemoteReset(ResetReason::Refused)),
        "the exact target refusal survives retention: {error:?}"
    );
    assert_eq!(context.reliable_selection_passes_for_test(), 1);
    tokio::time::timeout(PEER_GUARD, routed(&mut peer, 1512))
        .await
        .expect("carrier remains routable after the terminal stream reset");
    settle_actors(&context).await;
}

#[tokio::test]
async fn tcp_initial_logical_deadline_is_not_path_nominal_timeout() {
    logical_deadline_with_terminal(false).await;
}

#[tokio::test]
async fn tcp_initial_routed_reset_precedes_logical_deadline() {
    logical_deadline_with_terminal(true).await;
}

/// Reserve every priority permit only after the actual OPEN and its
/// initial credit have arrived. Neither an unaccepted request nor a
/// failed carrier can explain a failure beyond this point.
#[tokio::test]
async fn tcp_grant_settles_without_another_priority_slot_for_telemetry() {
    let Fixture { context, peers } = Fixture::new_with_path_count(1).await;
    let peer = peers.into_iter().next().unwrap();
    let opening = open_remote_stream_until(
        &context,
        TargetAddr::Ip(([127, 0, 0, 1], 80).into()),
        TrafficClass::Latency,
        tokio::time::Instant::now() + Duration::from_secs(10),
    );
    tokio::pin!(opening);
    let (mut peer, _, stream_id, _) = tokio::time::timeout(PEER_GUARD, async {
        tokio::select! {
            submitted=submitted_peer(peer,0)=>submitted,
            _=&mut opening=>panic!("cannot settle without positive target credit")
        }
    })
    .await
    .expect("authenticated submission");
    let (slot, active) = context.tcp_sessions[0]
        .current_ready_session_slot()
        .unwrap();
    let mut reservations = Vec::new();
    loop {
        match slot
            .commands
            .try_reserve_admitted_frame(Frame::Ping { nonce: 1 }, TrafficClass::Control)
        {
            Ok(reserved) => reservations.push(reserved),
            Err(RuntimeError::SenderServiceBlocked) => break,
            Err(error) => panic!("a live priority lane must report only exhaustion: {error}"),
        }
    }
    assert!(!reservations.is_empty());
    grant(
        &mut peer,
        stream_id,
        context.mux_limits.max_stream_window_bytes,
    )
    .await;
    let opened = tokio::time::timeout(PEER_GUARD, &mut opening)
        .await
        .expect("diagnostic publication must not wait for capacity")
        .expect("the accepted logical stream must survive telemetry pressure");
    assert_eq!(opened.stream().stream_id, stream_id);
    assert_eq!(
        opened.stream().max_offset,
        context.mux_limits.max_stream_window_bytes
    );
    assert!(matches!(
        opened
            .stream()
            .try_enqueue_request_control_frame(Frame::Ping { nonce: 2 }),
        Err(RuntimeError::SenderServiceBlocked)
    ));
    drop(reservations);
    assert_eq!(
        context.tcp_sessions[0]
            .connection_instance_id()
            .unwrap()
            .as_u64(),
        active
    );
    tokio::time::timeout(PEER_GUARD, routed(&mut peer, 3))
        .await
        .expect("same carrier remains usable");
    opened.retire_uncommitted();
    tokio::time::timeout(PEER_GUARD, detached(&mut peer, stream_id))
        .await
        .expect("ordered retirement");
    settle_actors(&context).await;
}

#[tokio::test]
async fn busy_peer_receipt_prices_both_new_exchanges_on_only_its_live_instance() {
    use crate::runtime::path::custody::CarrierCustody;
    use crate::runtime::stream::ReliableRelayReturnCandidate;
    use std::time::Instant;

    let fixture = Fixture::new().await;
    let paths = &fixture.context;
    let slot = |index: usize| ReliableRelayReturnCandidate {
        ordinal: index as u8,
        key: RelayPathKey {
            underlay: UnderlayProtocol::Tcp,
            index,
        },
        path_instance_id: paths.tcp_sessions[index].connection_instance_id(),
    };
    let slots = [slot(0), slot(1)];
    let fast = slots[0].path_instance_id.unwrap();
    let (writer, _) = paths.tcp_sessions[0].current_ready_session_slot().unwrap();
    let set_timing = || {
        let mut health = paths.state.health().lock().unwrap();
        for (index, ms) in [40., 200.].into_iter().enumerate() {
            health.tcp[index].set_peer_timing_for_test(ms, ms / 8.);
        }
    };
    let check = |first: usize| {
        let lane = TrafficClass::Latency;
        let order = paths.initial_open_order(&slots, lane);
        assert_eq!(order, [slots[first], slots[1 - first]]);
        assert_eq!(
            paths.ordered_reliable_reinjection_path_keys(None, None, lane, 64),
            [slots[first].key, slots[1 - first].key]
        );
    };
    set_timing();
    check(0);
    // Keep an actual ready association and vary only the prefix
    // publication. No Product proof, rate or local timestamp is invented
    // from the simulated marker and its receipt.
    let now = Instant::now();
    let busy = CarrierCustody {
        sent_bytes: 4096,
        delivered_bytes: 2048,
        progress_at: Some(now),
        confirmed_marker_at: Some(now - Duration::from_millis(600)),
        ..Default::default()
    };
    writer.commands.publish_tcp_peer_service(fast, None, busy);
    check(1);
    writer.commands.publish_tcp_peer_service(
        fast,
        None,
        CarrierCustody {
            delivered_bytes: busy.sent_bytes,
            ..busy
        },
    );
    check(0);
    writer
        .commands
        .publish_tcp_peer_service(slots[1].path_instance_id.unwrap(), None, busy);
    check(0);
    writer.commands.publish_tcp_peer_service(fast, None, busy);
    check(1);
    set_timing();
    check(0);
}

async fn open_through_initial_probes(
    mut peer: Peer,
    index: usize,
) -> (Peer, usize, StreamId, StreamReturnPlan) {
    loop {
        match peer.read_frame().await.unwrap() {
            Frame::OpenStream {
                stream_id,
                return_plan,
                ..
            } => {
                assert!(
                    matches!(peer.read_frame().await.unwrap(),Frame::StreamMaxData{stream_id:id,..} if id==stream_id)
                );
                return (peer, index, stream_id, return_plan);
            }
            Frame::PathMetrics { .. } | Frame::Pong { .. } => {}
            Frame::PathProofData {
                path_id,
                proof_id,
                payload,
            } => {
                peer.write_frame(&Frame::PathProofAck {
                    path_id,
                    proof_id,
                    payload_bytes: payload.len() as u32,
                })
                .await
                .unwrap();
                peer.flush().await.unwrap();
            }
            Frame::Ping { nonce } => {
                peer.write_frame(&Frame::Pong { nonce }).await.unwrap();
                peer.flush().await.unwrap();
            }
            other => panic!("unexpected enrollment frame {other:?}"),
        }
    }
}

#[tokio::test]
async fn unavailable_sole_grant_channel_can_only_enroll_a_noncreating_sibling() {
    use crate::protocol::StreamAttachmentPhase;
    let Fixture { context, peers } = Fixture::new().await;
    let mut submissions = FuturesUnordered::new();
    for (index, peer) in peers.into_iter().enumerate() {
        submissions.push(open_through_initial_probes(peer, index));
    }
    let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
    let opening = open_remote_stream_until(
        &context,
        TargetAddr::Ip(([127, 0, 0, 1], 80).into()),
        TrafficClass::Latency,
        deadline,
    );
    tokio::pin!(opening);
    let (mut original,first,id,plan)=tokio::time::timeout(PEER_GUARD,async{
        tokio::select!{ value=submissions.next()=>value.unwrap(), _=&mut opening=>panic!("no admission yet") }
    }).await.unwrap();
    assert_eq!(plan.phase, StreamAttachmentPhase::Create);
    grant(&mut original, id, 0).await;
    tokio::time::timeout(PEER_GUARD, routed(&mut original, 1560))
        .await
        .unwrap();
    // Keep the accepted first FIFO alive but stop serving every frame on it.
    let (mut other,second,other_id,mut other_plan)=tokio::time::timeout(PEER_GUARD,async{
        tokio::select! {value=submissions.next()=>value.unwrap(),_=&mut opening=>panic!("zero never wins")}
    }).await.expect("a pending target grant needs a working delivery route");
    assert_ne!(first, second);
    assert_eq!(id, other_id);
    assert_eq!(other_plan.phase, StreamAttachmentPhase::Startup);
    assert_ne!(other_plan.candidate_ordinal, plan.candidate_ordinal);
    other_plan.phase = plan.phase;
    other_plan.candidate_ordinal = plan.candidate_ordinal;
    assert_eq!(other_plan, plan);
    grant(&mut other, id, 0).await;
    tokio::time::timeout(PEER_GUARD, routed(&mut other, 1561))
        .await
        .unwrap();
    assert!(
        opening.as_mut().now_or_never().is_none(),
        "two zero grants are still zero"
    );
    grant(&mut other, id, context.mux_limits.max_stream_window_bytes).await;
    let opened = tokio::time::timeout(PEER_GUARD, &mut opening)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(opened.path_index(), second);
    opened.retire_uncommitted();
    tokio::time::timeout(PEER_GUARD, async {
        tokio::join!(detached(&mut original, id), detached(&mut other, id))
    })
    .await
    .unwrap();
    settle_actors(&context).await;
}

#[tokio::test]
async fn busy_authenticated_command_queue_cannot_hide_a_free_sibling() {
    let Fixture { context, mut peers } = Fixture::new().await;
    let other = peers.pop().unwrap();
    let mut primary = peers.pop().unwrap();
    let (writer, _) = context.tcp_sessions[0]
        .current_ready_session_slot()
        .unwrap();
    {
        let mut h = context.state.health().lock().unwrap();
        h.tcp[0].set_peer_timing_for_test(40.0, 5.0);
        h.tcp[1].set_peer_timing_for_test(200.0, 25.0);
    }
    let slots = writer.commands.occupy_control_slots_for_test();
    let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
    let opening = open_remote_stream_until(
        &context,
        TargetAddr::Ip(([127, 0, 0, 1], 80).into()),
        TrafficClass::Latency,
        deadline,
    );
    tokio::pin!(opening);
    assert!(opening.as_mut().now_or_never().is_none());
    assert_eq!(context.reliable_selection_passes_for_test(), 1);
    let mut submission = Box::pin(submitted_peer(other, 1));
    let competing = async {
        tokio::select! { result=&mut submission=>result, _=&mut opening=>panic!("cannot be accepted without a remote reply") }
    };
    // One bootstrap opportunity exceeds this measured live exchange.
    // The full setup allowance for an actual cold session is longer.
    let allowance = crate::model::timing::default_transport_pto();
    let (mut second, _, id, _) = tokio::time::timeout(allowance, competing)
        .await
        .expect("an occupied writer must leave the other live actor usable");
    assert_eq!(context.reliable_selection_passes_for_test(), 2);
    grant(&mut second, id, context.mux_limits.max_stream_window_bytes).await;
    let opened = tokio::time::timeout(PEER_GUARD, &mut opening)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(opened.path_index(), 1);
    drop(slots);
    // A control claim which never entered the original mpsc channel must
    // publish neither a late OPEN nor DETACH after the winner is elected.
    tokio::time::timeout(PEER_GUARD, routed(&mut primary, 1571))
        .await
        .unwrap();
    opened.retire_uncommitted();
    tokio::time::timeout(PEER_GUARD, detached(&mut second, id))
        .await
        .unwrap();
    settle_actors(&context).await;
}
