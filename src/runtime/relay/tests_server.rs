use super::*;
use crate::config::ProductPolicyConfig;
use crate::model::capacity::MAX_RELIABLE_SERVICE_QUANTUM_BYTES;
use crate::model::path::CarrierPathKey;
use crate::model::timing::{
    reliable_data_ack_gap_timing_for_assignments, transport_pto_from_snapshot,
};
use crate::mux::stream::validate_stream_ack;
use crate::outbound::OutboundConfig;
use crate::performance::ResourceLimits;
use crate::product::{
    EgressAction, InboundId, InitialDemand, RouteAction, RouteMatchSpec, RouteRuleSpec, RouteStage,
    RuleId,
};
use crate::protocol::frame::stream_ack_contiguous_frontier;
use crate::protocol::{PathId, PathMetricDirection, PathMetrics, StreamDemandHint, TargetAddr};
use crate::runtime::outbound_registry::{RuntimeOutboundLeaf, RuntimeOutboundRegistry};
use crate::runtime::path::commands::{
    ReliablePathCommand, recv_reliable_path_command, reliable_path_command_channels,
    reliable_path_command_pending_bytes, try_recv_reliable_path_command,
};
use crate::runtime::path::model::metric_epoch_now;
use crate::runtime::path::{
    ServerLocalPathProperties, ServerStreamOpenOutcome, ServerStreamOpenRequest,
    ServerStreamPathAttachment,
};
use crate::runtime::sender_optional_reinjection_startup_floor_bytes;
use crate::runtime::stream::ReliablePathStreamOutput;
use crate::runtime::stream::response::{
    ResponseStreamAttachOutcome, ResponseStreamBinding, ServerPathMetricsSource,
};
use bytes::Bytes;
use tokio::io::{AsyncReadExt, AsyncWriteExt};

#[tokio::test]
async fn server_data_ack_is_offered_before_first_target_write_completes() {
    use std::pin::Pin;
    use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
    use std::task::{Context, Poll};

    struct WriteObserved {
        inner: tokio::io::DuplexStream,
        accepted: Arc<AtomicUsize>,
        pending: Arc<AtomicBool>,
    }
    impl AsyncRead for WriteObserved {
        fn poll_read(
            mut self: Pin<&mut Self>,
            cx: &mut Context<'_>,
            buffer: &mut tokio::io::ReadBuf<'_>,
        ) -> Poll<std::io::Result<()>> {
            Pin::new(&mut self.inner).poll_read(cx, buffer)
        }
    }
    impl AsyncWrite for WriteObserved {
        fn poll_write(
            mut self: Pin<&mut Self>,
            cx: &mut Context<'_>,
            bytes: &[u8],
        ) -> Poll<std::io::Result<usize>> {
            let result = Pin::new(&mut self.inner).poll_write(cx, bytes);
            match &result {
                Poll::Ready(Ok(bytes)) => {
                    self.accepted.fetch_add(*bytes, Ordering::Release);
                }
                Poll::Pending => self.pending.store(true, Ordering::Release),
                Poll::Ready(Err(_)) => {}
            }
            result
        }
        fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<std::io::Result<()>> {
            Pin::new(&mut self.inner).poll_flush(cx)
        }
        fn poll_shutdown(
            mut self: Pin<&mut Self>,
            cx: &mut Context<'_>,
        ) -> Poll<std::io::Result<()>> {
            Pin::new(&mut self.inner).poll_shutdown(cx)
        }
    }

    let limits = MuxLimits::default();
    let session_id = SessionId(717);
    let stream_id = StreamId(717);
    let lane = TrafficClass::Throughput;
    let (commands, mut receivers) = reliable_path_command_channels(8);
    let binding = ResponseStreamBinding::new_with_limits(
        session_id,
        UnderlayProtocol::Tcp,
        PathId(0),
        commands.clone(),
        lane,
        limits,
    );
    let (frames_tx, frames_rx) = mpsc::channel(1);
    let mut path_stream = ReliablePathStream {
        stream_id,
        max_offset: limits.max_stream_window_bytes,
        lane,
        underlay: UnderlayProtocol::Tcp,
        max_frame_payload_bytes: limits.max_payload_bytes,
        output: ReliablePathStreamOutput::Switchable(binding.clone()),
        frames: frames_rx.into(),
    };
    // Use the same initial grant as a successful target open. No receipt is
    // published by the fixture: only the actual DATA actor may create one.
    let initial_grant =
        reliable_stream_initial_advertised_window_bytes(path_stream.underlay, lane, limits);
    assert_eq!(
        path_stream
            .publish_max_data(initial_grant)
            .max_data
            .published_offset,
        Some(initial_grant),
    );
    let initial = try_recv_reliable_path_command(&mut receivers).expect("initial target grant");
    receivers.release_pending_command_bytes(reliable_path_command_pending_bytes(&initial));
    assert!(
        matches!(initial, ReliablePathCommand::SendFrame(Frame::StreamMaxData {
        stream_id: id, max_offset,
    }) if id == stream_id && max_offset == initial_grant)
    );
    assert!(try_recv_reliable_path_command(&mut receivers).is_none());
    assert_eq!(binding.feedback_status().ack_generation, 0);

    let outbound_id = crate::product::OutboundId::parse("test-direct").expect("outbound ID");
    let outbound_registry = RuntimeOutboundRegistry::compile(
        [RuntimeOutboundLeaf::Local {
            id: outbound_id.clone(),
            config: OutboundConfig::Direct,
            connect_timeout: Duration::from_secs(1),
            native_sockets: Arc::new(crate::transport::SystemNativeSocketConfigurator),
        }],
        &[],
        crate::runtime::outbound_registry::test_dns_generation(),
    )
    .expect("outbound registry");
    let router = ClientIngressRouter::new(
        &ProductPolicyConfig {
            generation: 1,
            routes: vec![RouteRuleSpec::new(
                RuleId::parse("default").expect("route ID"),
                RouteMatchSpec::default(),
                RouteAction::allow_restricted(
                    EgressAction::Outbound(outbound_id),
                    None,
                    InitialDemand::Automatic,
                ),
            )],
        },
        outbound_registry,
    )
    .expect("router");
    let context = ServerReliableRelayContext {
        router,
        inbound: InboundId::parse("test-inbound").expect("inbound ID"),
        performance: MppPerformanceConfig::default(),
        mux_limits: limits,
        max_response_prefetch_bytes: None,
        max_paths_per_session: ResourceLimits::default().max_paths,
        session_retention_timeout: Duration::from_secs(60),
        flow_idle_timeout: None,
        telemetry: RuntimeTelemetry::new(1),
    };
    let (mut application, relay_side) = tokio::io::duplex(1);
    let accepted = Arc::new(AtomicUsize::new(0));
    let pending = Arc::new(AtomicBool::new(false));
    let payload = Bytes::from_static(b"ab");
    assert!(payload.len() as u64 <= initial_grant);
    frames_tx
        .send(Ok(Frame::StreamData {
            stream_id,
            offset: 0,
            payload: payload.clone(),
        }))
        .await
        .expect("first legal DATA through the actor input");
    let mut close = ServerRelayClose { sent: false, lane };
    let mut relay = Box::pin(relay_reliable_stream_body(
        WriteObserved {
            inner: relay_side,
            accepted: accepted.clone(),
            pending: pending.clone(),
        },
        &mut path_stream,
        &context,
        session_id,
        crate::runtime::stream::SessionSendBuffer::from_limits(limits),
        &mut close,
    ));
    tokio::time::timeout(Duration::from_secs(1), async {
        while !pending.load(Ordering::Acquire) {
            tokio::select! {
                result = relay.as_mut() => panic!("live target must retain the actor: {result:?}"),
                () = tokio::task::yield_now() => {}
            }
        }
    })
    .await
    .expect("actual target write reaches backpressure");
    assert_eq!(accepted.load(Ordering::Acquire), 1);

    let mut acknowledgements = Vec::new();
    while let Some(command) = try_recv_reliable_path_command(&mut receivers) {
        receivers.release_pending_command_bytes(reliable_path_command_pending_bytes(&command));
        if let ReliablePathCommand::SendFrame(frame @ Frame::StreamAck { .. }) = command {
            acknowledgements.push(frame);
        }
    }
    // The first receipt is urgent under the existing policy. This is the
    // offer-before-park boundary, not a byte threshold or ACK-cadence test.
    assert_eq!(
        acknowledgements,
        vec![Frame::StreamAck {
            stream_id,
            scope_start: None,
            ranges: vec![OffsetRange { start: 0, end: 2 }],
        }],
        "new DATA receipt must be offered before its target write completes",
    );
    assert_eq!(binding.feedback_status().ack_generation, 1);
    assert_eq!(
        binding.feedback_status().max_data.published_offset,
        Some(initial_grant),
        "a blocked receipt ACK must not grant the whole undelivered batch",
    );

    let mut delivered = [0_u8; 2];
    tokio::time::timeout(Duration::from_secs(1), async {
        tokio::select! {
            result = relay.as_mut() => panic!("open stream must remain live: {result:?}"),
            result = application.read_exact(&mut delivered) => result.expect("release retained write"),
        }
    })
    .await
    .expect("the same retained write completes when the target drains");
    assert_eq!(&delivered, payload.as_ref());
    assert_eq!(accepted.load(Ordering::Acquire), 2);

    // The real postwrite grant is a barrier: the first transaction, including
    // its postwrite feedback call, must finish before the next DATA arrives.
    tokio::time::timeout(Duration::from_secs(1), async {
        while binding.feedback_status().max_data.published_offset != Some(initial_grant + 2) {
            tokio::select! {
                result = relay.as_mut() => panic!("open stream must remain live: {result:?}"),
                () = tokio::task::yield_now() => {}
            }
        }
    })
    .await
    .expect("first write reaches its ordinary postwrite grant");
    let grant = try_recv_reliable_path_command(&mut receivers).expect("postwrite grant");
    receivers.release_pending_command_bytes(reliable_path_command_pending_bytes(&grant));
    assert!(
        matches!(grant, ReliablePathCommand::SendFrame(Frame::StreamMaxData {
        stream_id: id, max_offset,
    }) if id == stream_id && max_offset == initial_grant + 2)
    );
    assert!(try_recv_reliable_path_command(&mut receivers).is_none());
    assert_eq!(binding.feedback_status().ack_generation, 1);

    // The second two-byte receipt is no longer a first-ACK case. Also occupy
    // every ordinary control slot so its new generation must retain and wake
    // from real carrier capacity while the SAME target write remains blocked.
    for nonce in 0..8 {
        commands
            .try_enqueue_admitted_frame(Frame::Ping { nonce }, TrafficClass::Control)
            .expect("fill the existing eight-slot control queue");
    }
    pending.store(false, Ordering::Release);
    frames_tx
        .send(Ok(Frame::StreamData {
            stream_id,
            offset: 2,
            payload: Bytes::from_static(b"cd"),
        }))
        .await
        .expect("established subquantum DATA through the actor input");
    tokio::time::timeout(Duration::from_secs(1), async {
        while !pending.load(Ordering::Acquire) {
            tokio::select! {
                result = relay.as_mut() => panic!("live target must retain the actor: {result:?}"),
                () = tokio::task::yield_now() => {}
            }
        }
    })
    .await
    .expect("second real target write reaches backpressure");
    assert_eq!(accepted.load(Ordering::Acquire), 3);
    let blocked = binding.feedback_status();
    assert_eq!(
        blocked.ack_generation, 2,
        "established receipt is materialized before parking"
    );
    assert!(blocked.ack.pending && !blocked.ack.published);
    assert_eq!(blocked.max_data.published_offset, Some(initial_grant + 2));
    for nonce in 0..8 {
        let filler = try_recv_reliable_path_command(&mut receivers).expect("held control slot");
        receivers.release_pending_command_bytes(reliable_path_command_pending_bytes(&filler));
        assert!(
            matches!(filler, ReliablePathCommand::SendFrame(Frame::Ping { nonce: actual })
            if actual == nonce)
        );
    }
    assert!(try_recv_reliable_path_command(&mut receivers).is_none());
    tokio::time::timeout(Duration::from_secs(1), async {
        while !binding.feedback_status().ack.published {
            tokio::select! {
                result = relay.as_mut() => panic!("target is still blocked: {result:?}"),
                () = tokio::task::yield_now() => {}
            }
        }
    })
    .await
    .expect("carrier capacity alone retries the newly pending generation");
    let ack = try_recv_reliable_path_command(&mut receivers).expect("retried second receipt");
    receivers.release_pending_command_bytes(reliable_path_command_pending_bytes(&ack));
    assert!(
        matches!(ack, ReliablePathCommand::SendFrame(Frame::StreamAck {
        stream_id: id, scope_start: None, ranges,
    }) if id == stream_id && ranges == vec![OffsetRange { start: 0, end: 4 }])
    );
    assert!(try_recv_reliable_path_command(&mut receivers).is_none());
    assert_eq!(binding.feedback_status().ack_generation, 2);
    assert_eq!(
        binding.feedback_status().max_data.published_offset,
        Some(initial_grant + 2)
    );
    assert_eq!(
        accepted.load(Ordering::Acquire),
        3,
        "ACK retry did not drain the target"
    );

    let mut second = [0_u8; 2];
    tokio::time::timeout(Duration::from_secs(1), async {
        tokio::select! {
            result = relay.as_mut() => panic!("open stream must remain live: {result:?}"),
            result = application.read_exact(&mut second) => result.expect("release second write"),
        }
    })
    .await
    .expect("second retained write completes when the target drains");
    assert_eq!(&second, b"cd");
    assert_eq!(accepted.load(Ordering::Acquire), 4);

    // A ready target must not delay receipt more than a blocked target. Wait
    // for the preceding flush, then admit one byte that fits without Pending.
    // The next MAX_DATA publication is a real actor barrier, not a timer.
    tokio::time::timeout(Duration::from_secs(1), async {
        while binding.feedback_status().max_data.published_offset != Some(initial_grant + 4) {
            tokio::select! {
                result = relay.as_mut() => panic!("open stream must remain live: {result:?}"),
                () = tokio::task::yield_now() => {}
            }
        }
    })
    .await
    .expect("second write flushes");
    while let Some(command) = try_recv_reliable_path_command(&mut receivers) {
        receivers.release_pending_command_bytes(reliable_path_command_pending_bytes(&command));
    }
    pending.store(false, Ordering::Release);
    frames_tx
        .send(Ok(Frame::StreamData {
            stream_id,
            offset: 4,
            payload: Bytes::from_static(b"e"),
        }))
        .await
        .expect("subthreshold receipt into ready target");
    tokio::time::timeout(Duration::from_secs(1), async {
        while binding.feedback_status().max_data.published_offset != Some(initial_grant + 5) {
            tokio::select! {
                result = relay.as_mut() => panic!("open stream must remain live: {result:?}"),
                () = tokio::task::yield_now() => {}
            }
        }
    })
    .await
    .expect("ready target write flushes");
    assert!(!pending.load(Ordering::Acquire));
    assert_eq!(
        binding.feedback_status().ack_generation,
        3,
        "each received batch publishes new receipt without waiting for peer PTO or target backpressure"
    );
    let ack = try_recv_reliable_path_command(&mut receivers).expect("ready-target receipt");
    receivers.release_pending_command_bytes(reliable_path_command_pending_bytes(&ack));
    assert!(
        matches!(ack, ReliablePathCommand::SendFrame(Frame::StreamAck {
        stream_id: id, scope_start: None, ranges,
    }) if id == stream_id && ranges == vec![OffsetRange { start: 0, end: 5 }])
    );
    let mut third = [0_u8; 1];
    application
        .read_exact(&mut third)
        .await
        .expect("ready target byte");
    assert_eq!(&third, b"e");
    drop(relay);
    let mut extra = Vec::new();
    application
        .read_to_end(&mut extra)
        .await
        .expect("target EOF");
    assert!(
        extra.is_empty(),
        "partial target writes must not be replayed"
    );
}

#[tokio::test]
async fn server_feedback_fanout_retries_blocked_sibling_during_retained_write() {
    use std::pin::Pin;
    use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
    use std::task::{Context, Poll};

    struct WriteObserved {
        inner: tokio::io::DuplexStream,
        accepted: Arc<AtomicUsize>,
        pending: Arc<AtomicBool>,
    }
    impl AsyncRead for WriteObserved {
        fn poll_read(
            mut self: Pin<&mut Self>,
            cx: &mut Context<'_>,
            buffer: &mut tokio::io::ReadBuf<'_>,
        ) -> Poll<std::io::Result<()>> {
            Pin::new(&mut self.inner).poll_read(cx, buffer)
        }
    }
    impl AsyncWrite for WriteObserved {
        fn poll_write(
            mut self: Pin<&mut Self>,
            cx: &mut Context<'_>,
            bytes: &[u8],
        ) -> Poll<std::io::Result<usize>> {
            let result = Pin::new(&mut self.inner).poll_write(cx, bytes);
            match &result {
                Poll::Ready(Ok(bytes)) => {
                    self.accepted.fetch_add(*bytes, Ordering::Release);
                }
                Poll::Pending => self.pending.store(true, Ordering::Release),
                Poll::Ready(Err(_)) => {}
            }
            result
        }
        fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<std::io::Result<()>> {
            Pin::new(&mut self.inner).poll_flush(cx)
        }
        fn poll_shutdown(
            mut self: Pin<&mut Self>,
            cx: &mut Context<'_>,
        ) -> Poll<std::io::Result<()>> {
            Pin::new(&mut self.inner).poll_shutdown(cx)
        }
    }

    async fn drive_until<F, T>(mut relay: Pin<&mut F>, ready: impl Fn() -> bool)
    where
        F: std::future::Future<Output = Result<T, RuntimeError>>,
        T: std::fmt::Debug,
    {
        std::future::poll_fn(|cx| {
            if ready() {
                return Poll::Ready(());
            }
            if let Poll::Ready(result) = relay.as_mut().poll(cx) {
                panic!("open Product unexpectedly completed: {result:?}");
            }
            if ready() {
                Poll::Ready(())
            } else {
                Poll::Pending
            }
        })
        .await;
    }

    fn drain(
        receivers: &mut crate::runtime::path::commands::ReliablePathCommandReceivers,
    ) -> Vec<Frame> {
        let mut frames = Vec::new();
        while let Some(command) = try_recv_reliable_path_command(receivers) {
            receivers.release_pending_command_bytes(reliable_path_command_pending_bytes(&command));
            let ReliablePathCommand::SendFrame(frame) = command else {
                panic!("ordinary feedback")
            };
            frames.push(frame);
        }
        frames
    }

    let limits = MuxLimits::default();
    let session_id = SessionId(714);
    let stream_id = StreamId(714);
    let lane = TrafficClass::Throughput;
    let (a_tx, mut a_rx) = reliable_path_command_channels(8);
    let binding = ResponseStreamBinding::new_with_limits(
        session_id,
        UnderlayProtocol::Tcp,
        PathId(0),
        a_tx,
        lane,
        limits,
    );
    let (b_tx, mut b_rx) = reliable_path_command_channels(8);
    assert_eq!(
        binding.attach(UnderlayProtocol::Tcp, PathId(1), b_tx.clone(), lane),
        ResponseStreamAttachOutcome::Attached
    );
    let (input_tx, input_rx) = mpsc::channel(1);
    let mut path_stream = ReliablePathStream {
        stream_id,
        max_offset: limits.max_stream_window_bytes,
        lane,
        underlay: UnderlayProtocol::Tcp,
        max_frame_payload_bytes: limits.max_payload_bytes,
        output: ReliablePathStreamOutput::Switchable(binding.clone()),
        frames: input_rx.into(),
    };
    let initial_grant =
        reliable_stream_initial_advertised_window_bytes(path_stream.underlay, lane, limits);
    assert_eq!(
        path_stream
            .publish_max_data(initial_grant)
            .max_data
            .published_offset,
        Some(initial_grant),
    );
    drain(&mut a_rx);
    drain(&mut b_rx);
    let outbound_id = crate::product::OutboundId::parse("test-direct").expect("outbound ID");
    let outbound_registry = RuntimeOutboundRegistry::compile(
        [RuntimeOutboundLeaf::Local {
            id: outbound_id.clone(),
            config: OutboundConfig::Direct,
            connect_timeout: Duration::from_secs(1),
            native_sockets: Arc::new(crate::transport::SystemNativeSocketConfigurator),
        }],
        &[],
        crate::runtime::outbound_registry::test_dns_generation(),
    )
    .expect("outbound registry");
    let router = ClientIngressRouter::new(
        &ProductPolicyConfig {
            generation: 1,
            routes: vec![RouteRuleSpec::new(
                RuleId::parse("default").expect("route ID"),
                RouteMatchSpec::default(),
                RouteAction::allow_restricted(
                    EgressAction::Outbound(outbound_id),
                    None,
                    InitialDemand::Automatic,
                ),
            )],
        },
        outbound_registry,
    )
    .expect("router");
    let context = ServerReliableRelayContext {
        router,
        inbound: InboundId::parse("test-inbound").expect("inbound ID"),
        performance: MppPerformanceConfig::default(),
        mux_limits: limits,
        max_response_prefetch_bytes: None,
        max_paths_per_session: ResourceLimits::default().max_paths,
        session_retention_timeout: Duration::from_secs(60),
        flow_idle_timeout: None,
        telemetry: RuntimeTelemetry::new(1),
    };
    let (mut target, relay_side) = tokio::io::duplex(1);
    let accepted = Arc::new(AtomicUsize::new(0));
    let pending = Arc::new(AtomicBool::new(false));
    let mut close = ServerRelayClose { sent: false, lane };
    let mut relay = Box::pin(relay_reliable_stream_body(
        WriteObserved {
            inner: relay_side,
            accepted: accepted.clone(),
            pending: pending.clone(),
        },
        &mut path_stream,
        &context,
        session_id,
        crate::runtime::stream::SessionSendBuffer::from_limits(limits),
        &mut close,
    ));

    tokio::time::timeout(Duration::from_secs(1), async {
        input_tx
            .send(Ok(Frame::StreamData {
                stream_id,
                offset: 0,
                payload: Bytes::from_static(b"a"),
            }))
            .await
            .expect("first actual DATA");
        drive_until(relay.as_mut(), || {
            binding.feedback_status().ack_generation == 1
                && binding.feedback_status().max_data.published_offset == Some(initial_grant + 1)
        })
        .await;
        assert_eq!(accepted.load(Ordering::Acquire), 1);
        drain(&mut a_rx);
        drain(&mut b_rx);

        // An actual out-of-order receipt creates an ACK on each current output.
        input_tx
            .send(Ok(Frame::StreamData {
                stream_id,
                offset: 2,
                payload: Bytes::from_static(b"c"),
            }))
            .await
            .expect("actual out-of-order DATA");
        drive_until(relay.as_mut(), || {
            binding.feedback_status().ack_generation == 2
        })
        .await;
        for receiver in [&mut a_rx, &mut b_rx] {
            let frames = drain(receiver);
            assert!(
                frames
                    .iter()
                    .any(|frame| matches!(frame, Frame::StreamAck { ranges, .. }
                if ranges.contains(&OffsetRange { start: 2, end: 3 })))
            );
            assert!(
                frames
                    .iter()
                    .all(|frame| !matches!(frame, Frame::StreamFeedbackProbe { .. }))
            );
        }
        // Old-peer receipts remain valid input but carry no grant or route authority.
        input_tx
            .send(Ok(Frame::StreamFeedbackReceipt {
                stream_id,
                token: 73,
            }))
            .await
            .unwrap();
        drive_until(relay.as_mut(), || input_tx.capacity() == 1).await;
        assert!(drain(&mut a_rx).is_empty());
        assert!(drain(&mut b_rx).is_empty());
        for nonce in 0..8 {
            b_tx.try_enqueue_admitted_frame(Frame::Ping { nonce }, TrafficClass::Control)
                .unwrap();
        }

        // Closing the receive gap creates generation 3. The one-byte target
        // still holds `a`, so writing the ready `bc` suffix really polls Pending.
        input_tx
            .send(Ok(Frame::StreamData {
                stream_id,
                offset: 1,
                payload: Bytes::from_static(b"b"),
            }))
            .await
            .expect("fill the actual receive gap");
        drive_until(relay.as_mut(), || {
            binding.feedback_status().ack_generation == 3 && pending.load(Ordering::Acquire)
        })
        .await;
    })
    .await
    .expect("actual DATA and blocked sibling reach a pending target write");

    assert_eq!(accepted.load(Ordering::Acquire), 1);
    let available = drain(&mut a_rx);
    assert!(available.iter().any(|frame| matches!(frame,
        Frame::StreamAck { ranges, .. } if ranges == &vec![OffsetRange { start: 0, end: 3 }]
    )));
    assert_eq!(
        drain(&mut b_rx),
        (0..8)
            .map(|nonce| Frame::Ping { nonce })
            .collect::<Vec<_>>()
    );
    let command = tokio::time::timeout(Duration::from_secs(1), async {
        tokio::select! {
            result = relay.as_mut() => panic!("blocked target must retain the Product: {result:?}"),
            command = recv_reliable_path_command(&mut b_rx) => command.expect("capacity-retried ACK"),
        }
    }).await.expect("one sibling's actual capacity wake is serviced during the target write");
    b_rx.release_pending_command_bytes(reliable_path_command_pending_bytes(&command));
    assert!(
        matches!(command, ReliablePathCommand::SendFrame(Frame::StreamAck { ranges, .. })
        if ranges == vec![OffsetRange { start: 0, end: 3 }])
    );
    assert_eq!(
        accepted.load(Ordering::Acquire),
        1,
        "feedback service does not consume target data"
    );
    assert_eq!(
        binding.feedback_status().max_data.published_offset,
        Some(initial_grant + 1),
        "ACKed but undelivered `bc` cannot manufacture receive credit",
    );

    let mut delivered = [0_u8; 3];
    tokio::time::timeout(Duration::from_secs(1), async {
        tokio::select! {
            result = relay.as_mut() => panic!("open Product must remain live: {result:?}"),
            result = target.read_exact(&mut delivered) => { result.expect("release retained target delivery"); },
        }
        drive_until(relay.as_mut(), || {
            binding.feedback_status().max_data.published_offset == Some(initial_grant + 3)
        }).await;
    }).await.expect("retained target suffix completes when its consumer resumes");
    assert_eq!(&delivered, b"abc");
    assert_eq!(accepted.load(Ordering::Acquire), 3);
    drop(relay);
    let mut extra = Vec::new();
    target.read_to_end(&mut extra).await.unwrap();
    assert!(
        extra.is_empty(),
        "continuing target delivery must not replay a prefix"
    );
}

fn tail_recovery_candidate(start: u64, sent_at: Instant) -> ReliableRelayTailRecoveryCandidate {
    ReliableRelayTailRecoveryCandidate::Untracked {
        start,
        end: start + 64,
        sent_at,
    }
}

fn tracked_tail_recovery_candidate(
    start: u64,
    sent_at: Instant,
    underlay: UnderlayProtocol,
) -> ReliableRelayTailRecoveryCandidate {
    ReliableRelayTailRecoveryCandidate::Tracked(ResponseDataAckRecoveryCandidate {
        start,
        end: start + 64,
        key: CarrierPathKey {
            underlay,
            path_id: PathId(0),
        },
        output_incarnation: 1,
        sent_at,
    })
}

#[tokio::test]
async fn response_binding_update_does_not_republish_unchanged_source_work() {
    use crate::runtime::path::prepared::PreparedOriginalClaim;
    use futures::FutureExt;

    let limits = MuxLimits::default();
    let session_id = SessionId(718);
    let stream_id = StreamId(718);
    let lane = TrafficClass::Latency;
    let key = CarrierPathKey {
        underlay: UnderlayProtocol::Tcp,
        path_id: PathId(0),
    };
    let (commands, mut receivers) = reliable_path_command_channels(8);
    let binding = ResponseStreamBinding::new_with_limits(
        session_id,
        key.underlay,
        key.path_id,
        commands,
        lane,
        limits,
    );
    let (_frames_tx, frames_rx) = mpsc::channel(8);
    let mut path_stream = ReliablePathStream {
        stream_id,
        max_offset: limits.max_stream_window_bytes,
        lane,
        underlay: key.underlay,
        max_frame_payload_bytes: limits.max_payload_bytes,
        output: ReliablePathStreamOutput::Switchable(binding.clone()),
        frames: frames_rx.into(),
    };
    let outbound_id = crate::product::OutboundId::parse("test-direct").expect("outbound ID");
    let outbound_registry = RuntimeOutboundRegistry::compile(
        [RuntimeOutboundLeaf::Local {
            id: outbound_id.clone(),
            config: OutboundConfig::Direct,
            connect_timeout: Duration::from_secs(1),
            native_sockets: Arc::new(crate::transport::SystemNativeSocketConfigurator),
        }],
        &[],
        crate::runtime::outbound_registry::test_dns_generation(),
    )
    .expect("outbound registry");
    let router = ClientIngressRouter::new(
        &ProductPolicyConfig {
            generation: 1,
            routes: vec![RouteRuleSpec::new(
                RuleId::parse("default").expect("route ID"),
                RouteMatchSpec::default(),
                RouteAction::allow_restricted(
                    EgressAction::Outbound(outbound_id),
                    None,
                    InitialDemand::Automatic,
                ),
            )],
        },
        outbound_registry,
    )
    .expect("router");
    let context = ServerReliableRelayContext {
        router,
        inbound: InboundId::parse("test-inbound").expect("inbound ID"),
        performance: MppPerformanceConfig::default(),
        mux_limits: limits,
        max_response_prefetch_bytes: None,
        max_paths_per_session: ResourceLimits::default().max_paths,
        session_retention_timeout: Duration::from_secs(60),
        flow_idle_timeout: None,
        telemetry: RuntimeTelemetry::new(1),
    };
    let (mut application, relay_side) = tokio::io::duplex(4096);
    application.write_all(b"retained response").await.unwrap();
    let mut close = ServerRelayClose { sent: false, lane };
    let mut relay = Box::pin(relay_reliable_stream_body(
        relay_side,
        &mut path_stream,
        &context,
        session_id,
        crate::runtime::stream::SessionSendBuffer::from_limits(limits),
        &mut close,
    ));
    let work = tokio::time::timeout(Duration::from_secs(1), async {
        loop {
            let command = tokio::select! {
                result = relay.as_mut() => panic!("live response actor ended: {result:?}"),
                command = recv_reliable_path_command(&mut receivers) => command.unwrap(),
            };
            if let ReliablePathCommand::PreparedOriginal(work) = command {
                break work;
            }
            receivers.release_pending_command_bytes(reliable_path_command_pending_bytes(&command));
        }
    })
    .await
    .expect("actual actor publishes source notice");
    let ready = receivers
        .writer_ready_boundary(work.path_instance_id())
        .unwrap();
    let PreparedOriginalClaim::Claimed { frame, .. } = work.try_claim(ready) else {
        panic!("claim the actual source");
    };
    let bytes = receivers.register_claimed_writer_frame(&frame);
    receivers.release_pending_command_bytes(bytes);

    // Settle the actor's genuine source commit and queue publication. These
    // bounded scheduler turns are test driving, not a runtime polling policy.
    for _ in 0..8 {
        assert!(relay.as_mut().now_or_never().is_none());
        tokio::task::yield_now().await;
    }
    let ready = receivers
        .writer_ready_boundary(work.path_instance_id())
        .unwrap();
    let PreparedOriginalClaim::Blocked(old_wait) = work.try_claim(ready) else {
        panic!("quiet source retains unACKed Original");
    };
    record_server_delivery_and_peer_timing(&binding, key, 1_000_000);
    assert!(
        old_wait.now_or_never().is_some(),
        "binding publication wakes the writer directly"
    );

    // The writer consumes the new path observation before the actor handles
    // that same publication. The later actor turn must not manufacture a
    // second source event when no queue/credit/registration has changed.
    let ready = receivers
        .writer_ready_boundary(work.path_instance_id())
        .unwrap();
    let PreparedOriginalClaim::Blocked(wait) = work.try_claim(ready) else {
        panic!("path timing alone cannot release or replace retained bytes");
    };
    while let Some(command) = try_recv_reliable_path_command(&mut receivers) {
        assert!(!matches!(command, ReliablePathCommand::PreparedOriginal(_)));
        receivers.release_pending_command_bytes(reliable_path_command_pending_bytes(&command));
    }
    receivers.defer_prepared_work(work, wait);
    assert!(
        recv_reliable_path_command(&mut receivers)
            .now_or_never()
            .is_none()
    );
    for _ in 0..8 {
        assert!(relay.as_mut().now_or_never().is_none());
        tokio::task::yield_now().await;
        assert!(
            recv_reliable_path_command(&mut receivers)
                .now_or_never()
                .is_none(),
            "an already observed binding event must not be republished as source work"
        );
    }

    // Actual source arrival must still wake the retained notice, without a
    // timer, new path metric, or unrelated carrier event.
    application.write_all(b"next response").await.unwrap();
    tokio::time::timeout(Duration::from_secs(1), async {
        tokio::select! {
            result = relay.as_mut() => panic!("source actor ended: {result:?}"),
            command = recv_reliable_path_command(&mut receivers) => {
                assert!(matches!(command, Some(ReliablePathCommand::PreparedOriginal(_))));
            }
        }
    })
    .await
    .expect("new source wakes its existing notice");
}

#[tokio::test]
async fn response_actor_eof_waits_for_prepared_original_and_retains_post_fin_recovery() {
    use crate::runtime::path::prepared::PreparedOriginalClaim;
    use std::pin::Pin;
    use std::sync::atomic::{AtomicBool, Ordering};
    use std::task::{Context, Poll};

    // Observe the actual target read's EOF, not a hand-built pending-FIN flag.
    struct EofObserved {
        inner: tokio::io::DuplexStream,
        eof: Arc<AtomicBool>,
    }
    impl AsyncRead for EofObserved {
        fn poll_read(
            mut self: Pin<&mut Self>,
            cx: &mut Context<'_>,
            buffer: &mut tokio::io::ReadBuf<'_>,
        ) -> Poll<std::io::Result<()>> {
            let before = buffer.filled().len();
            let had_room = buffer.remaining() > 0;
            let result = Pin::new(&mut self.inner).poll_read(cx, buffer);
            if matches!(result, Poll::Ready(Ok(()))) && had_room && buffer.filled().len() == before
            {
                self.eof.store(true, Ordering::Release);
            }
            result
        }
    }
    impl AsyncWrite for EofObserved {
        fn poll_write(
            mut self: Pin<&mut Self>,
            cx: &mut Context<'_>,
            bytes: &[u8],
        ) -> Poll<std::io::Result<usize>> {
            Pin::new(&mut self.inner).poll_write(cx, bytes)
        }
        fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<std::io::Result<()>> {
            Pin::new(&mut self.inner).poll_flush(cx)
        }
        fn poll_shutdown(
            mut self: Pin<&mut Self>,
            cx: &mut Context<'_>,
        ) -> Poll<std::io::Result<()>> {
            Pin::new(&mut self.inner).poll_shutdown(cx)
        }
    }

    let limits = MuxLimits::default();
    let session_id = SessionId(716);
    let stream_id = StreamId(716);
    let lane = TrafficClass::Latency;
    let original_key = CarrierPathKey {
        underlay: UnderlayProtocol::Tcp,
        path_id: PathId(0),
    };
    let (commands, mut receivers) = reliable_path_command_channels(8);
    let binding = ResponseStreamBinding::new_with_limits(
        session_id,
        original_key.underlay,
        original_key.path_id,
        commands.clone(),
        lane,
        limits,
    );
    let repair_key = CarrierPathKey {
        underlay: UnderlayProtocol::Tcp,
        path_id: PathId(1),
    };
    let (repair_commands, mut repair_receivers) = reliable_path_command_channels(8);
    assert_eq!(
        binding.attach(
            repair_key.underlay,
            repair_key.path_id,
            repair_commands,
            lane
        ),
        ResponseStreamAttachOutcome::Attached,
    );
    let (frames_tx, frames_rx) = mpsc::channel(8);
    let mut path_stream = ReliablePathStream {
        stream_id,
        max_offset: limits.max_stream_window_bytes,
        lane,
        underlay: original_key.underlay,
        max_frame_payload_bytes: limits.max_payload_bytes,
        output: ReliablePathStreamOutput::Switchable(binding.clone()),
        frames: frames_rx.into(),
    };
    let outbound_id = crate::product::OutboundId::parse("test-direct").expect("outbound ID");
    let outbound_registry = RuntimeOutboundRegistry::compile(
        [RuntimeOutboundLeaf::Local {
            id: outbound_id.clone(),
            config: OutboundConfig::Direct,
            connect_timeout: Duration::from_secs(1),
            native_sockets: Arc::new(crate::transport::SystemNativeSocketConfigurator),
        }],
        &[],
        crate::runtime::outbound_registry::test_dns_generation(),
    )
    .expect("outbound registry");
    let router = ClientIngressRouter::new(
        &ProductPolicyConfig {
            generation: 1,
            routes: vec![RouteRuleSpec::new(
                RuleId::parse("default").expect("route ID"),
                RouteMatchSpec::default(),
                RouteAction::allow_restricted(
                    EgressAction::Outbound(outbound_id),
                    None,
                    InitialDemand::Automatic,
                ),
            )],
        },
        outbound_registry,
    )
    .expect("router");
    let context = ServerReliableRelayContext {
        router,
        inbound: InboundId::parse("test-inbound").expect("inbound ID"),
        performance: MppPerformanceConfig::default(),
        mux_limits: limits,
        max_response_prefetch_bytes: None,
        max_paths_per_session: ResourceLimits::default().max_paths,
        session_retention_timeout: Duration::from_secs(60),
        flow_idle_timeout: None,
        telemetry: RuntimeTelemetry::new(1),
    };
    let (mut application, relay_side) = tokio::io::duplex(4096);
    let payload = Bytes::from(vec![0x5a; 128]);
    application
        .write_all(&payload)
        .await
        .expect("target response source");
    application.shutdown().await.expect("target EOF");
    let eof = Arc::new(AtomicBool::new(false));
    let mut close = ServerRelayClose { sent: false, lane };
    let mut relay = Box::pin(relay_reliable_stream_body(
        EofObserved {
            inner: relay_side,
            eof: eof.clone(),
        },
        &mut path_stream,
        &context,
        session_id,
        crate::runtime::stream::SessionSendBuffer::from_limits(limits),
        &mut close,
    ));
    tokio::time::timeout(Duration::from_secs(1), async {
        while !eof.load(Ordering::Acquire) {
            tokio::select! {
                result = relay.as_mut() => panic!("unclaimed source must retain actor: {result:?}"),
                () = tokio::task::yield_now() => {}
            }
        }
    })
    .await
    .expect("actor observes real EOF with U retained");

    let mut notice = None;
    for (original_output, receiver) in [(true, &mut receivers), (false, &mut repair_receivers)] {
        while let Some(command) = try_recv_reliable_path_command(receiver) {
            let bytes = reliable_path_command_pending_bytes(&command);
            match command {
                ReliablePathCommand::PreparedOriginal(work) => {
                    if original_output {
                        assert!(
                            notice.replace(work).is_none(),
                            "one coalesced source notice"
                        );
                    }
                }
                ReliablePathCommand::SendFrame(
                    Frame::StreamFin { .. } | Frame::StreamData { .. },
                ) => {
                    panic!(
                        "EOF must not publish FIN or bind prepared source before a writer claim"
                    );
                }
                ReliablePathCommand::SendFrame(
                    Frame::PathProofData { .. } | Frame::StreamMaxData { .. },
                ) => {}
                _ => panic!("unexpected setup command"),
            }
            receiver.release_pending_command_bytes(bytes);
        }
    }
    assert_eq!(
        binding
            .sender_path_targets(lane, payload.len())
            .iter()
            .map(|target| target.observation.original_data_in_flight_bytes)
            .sum::<u64>(),
        0,
        "actual EOF has not manufactured Original ownership",
    );
    let notice = notice.expect("actual actor publishes prepared source");
    let ready = receivers
        .writer_ready_boundary(notice.path_instance_id())
        .expect("actual idle writer");
    let original = match notice.try_claim(ready) {
        PreparedOriginalClaim::Claimed { frame, .. } => frame,
        _ => panic!("unchanged initial writer may claim the retained source after EOF"),
    };
    assert!(
        matches!(&original, Frame::StreamData { stream_id: id, offset: 0, payload: bytes }
        if *id == stream_id && *bytes == payload)
    );
    let pending_bytes = receivers.register_claimed_writer_frame(&original);
    assert!(pending_bytes > 0);

    tokio::time::timeout(Duration::from_secs(1), async {
        loop {
            let (command, on_repair_output) = tokio::select! {
                result = relay.as_mut() => panic!("unacknowledged Original must retain actor: {result:?}"),
                command = recv_reliable_path_command(&mut receivers) => (command, false),
                command = recv_reliable_path_command(&mut repair_receivers) => (command, true),
            };
            let command = command.expect("live response carrier");
            let bytes = reliable_path_command_pending_bytes(&command);
            let fin = matches!(command, ReliablePathCommand::SendFrame(Frame::StreamFin {
                stream_id: id, final_offset: 128,
            }) if id == stream_id);
            if on_repair_output {
                repair_receivers.release_pending_command_bytes(bytes);
            } else {
                receivers.release_pending_command_bytes(bytes);
            }
            // FIN keeps the existing output selection policy; it need not
            // follow the output that claimed the final Original.
            if fin {
                break;
            }
        }
    }).await.expect("last real source claim wakes FIN publication at exact C");
    assert_eq!(
        binding
            .sender_path_targets(lane, payload.len())
            .iter()
            .map(|target| target.observation.original_data_in_flight_bytes)
            .sum::<u64>(),
        128,
        "FIN does not discard unacknowledged Original ownership",
    );
    receivers.release_pending_command_bytes(pending_bytes);

    // A real attachment loss after FIN still recovers retained bytes. No new
    // source, forged ACK horizon, shortened recovery timer, or direct helper
    // enqueue substitutes for the actor's existing failed-owner path.
    binding.detach(original_key, &commands);
    let repair = tokio::time::timeout(Duration::from_secs(2), async {
        loop {
            tokio::select! {
                result = relay.as_mut() => panic!("retained post-FIN bytes must recover: {result:?}"),
                command = recv_reliable_path_command(&mut repair_receivers) => {
                    let command = command.expect("live replacement response output");
                    let bytes = reliable_path_command_pending_bytes(&command);
                    repair_receivers.release_pending_command_bytes(bytes);
                    if let ReliablePathCommand::SendFrame(frame @ Frame::StreamData { .. }) = command {
                        break frame;
                    }
                }
            }
        }
    }).await.expect("actual post-FIN failed-owner recovery dispatch");
    assert_eq!(repair, original);
    let mut peer = ReliableRecvStream::new_with_initial_max_offset(stream_id, limits, u64::MAX);
    let Frame::StreamData {
        offset,
        payload: repair_payload,
        ..
    } = repair
    else {
        unreachable!()
    };
    let received = peer
        .receive_data(offset, repair_payload)
        .expect("ordered peer delivery");
    assert_eq!(received.delivered.concat().as_slice(), payload.as_ref());
    frames_tx
        .send(Ok(Frame::StreamAck {
            stream_id,
            scope_start: Some(0),
            ranges: vec![OffsetRange { start: 0, end: 128 }],
        }))
        .await
        .expect("exact Product ACK");
    frames_tx
        .send(Ok(Frame::StreamFin {
            stream_id,
            final_offset: 0,
        }))
        .await
        .expect("request half closes independently");
    let stats = tokio::time::timeout(Duration::from_secs(1), relay.as_mut())
        .await
        .expect("both Product directions finish")
        .expect("clean actor result");
    assert_eq!(
        stats.payload_bytes, 128,
        "Original C delta counted once, repair excluded"
    );
    assert!(
        binding
            .sender_path_targets(lane, 1)
            .iter()
            .all(|target| target.observation.original_data_in_flight_bytes == 0)
    );
}

#[test]
fn server_ack_gap_timer_uses_the_evaluation_epoch() {
    let now = Instant::now();
    let observed_at = now - Duration::from_millis(2);
    let deadline = now - Duration::from_millis(1);

    assert_eq!(
        server_ack_gap_timer_deadline(Some(deadline), observed_at),
        Some(tokio::time::Instant::from_std(deadline)),
        "a deadline future at evaluation must remain armed even if it crosses during synchronous loop work",
    );
    assert_eq!(
        server_ack_gap_timer_deadline(Some(deadline), deadline),
        None,
        "a deadline already due at evaluation belongs to the current evaluation rather than a new timer",
    );
}

#[test]
fn live_owner_wake_retains_cause_and_successor_epoch_without_losing_due_state() {
    let observed_at = Instant::now();
    let cause_deadline = tokio::time::Instant::from_std(observed_at + Duration::from_millis(10));
    let epoch_deadline = observed_at + Duration::from_millis(20);

    assert_eq!(
        server_live_owner_recovery_wake(Some(cause_deadline), Some(epoch_deadline), observed_at,),
        LiveOwnerRecoveryWake {
            due: false,
            deadline: Some(cause_deadline.into_std()),
        },
        "the retained cause clock remains the first structural recovery wake",
    );
    assert_eq!(
        server_live_owner_recovery_wake(
            Some(cause_deadline),
            Some(epoch_deadline),
            observed_at + Duration::from_millis(15),
        ),
        LiveOwnerRecoveryWake {
            due: true,
            deadline: Some(epoch_deadline),
        },
        "a due structural cause remains visible while the immutable successor epoch stays armed",
    );

    let due_at = observed_at + Duration::from_millis(30);
    assert_eq!(
        server_live_owner_recovery_wake(Some(cause_deadline), Some(epoch_deadline), due_at),
        LiveOwnerRecoveryWake {
            due: true,
            deadline: None,
        },
        "a due epoch remains an explicit evaluation fact instead of disappearing with its past timer",
    );
    assert_eq!(
        server_live_owner_recovery_wake(None, Some(epoch_deadline), due_at),
        LiveOwnerRecoveryWake {
            due: false,
            deadline: None,
        },
        "the shared epoch is only a gate and cannot wake without a retained recovery cause",
    );
}

#[test]
fn live_owner_cause_does_not_wait_for_the_frontier_floor_epoch() {
    let observed_at = Instant::now();
    let due_cause = tokio::time::Instant::from_std(observed_at - Duration::from_millis(1));
    let epoch_deadline = observed_at + Duration::from_millis(20);

    assert_eq!(
        server_live_owner_recovery_wake(Some(due_cause), Some(epoch_deadline), observed_at),
        LiveOwnerRecoveryWake {
            due: true,
            deadline: Some(epoch_deadline),
        },
        "structural recovery remains actionable while the successor floor epoch is closed",
    );
}

#[test]
fn server_ack_gap_capacity_wait_is_limited_to_unready_multipath_gaps() {
    assert!(server_ack_gap_capacity_wait_arm_active(true, true));
    assert!(!server_ack_gap_capacity_wait_arm_active(false, true));
    assert!(!server_ack_gap_capacity_wait_arm_active(true, false));

    assert!(server_ack_gap_missing_target_wait_active(true, true, false));
    assert!(!server_ack_gap_missing_target_wait_active(
        false, true, false,
    ));
    assert!(!server_ack_gap_missing_target_wait_active(
        true, false, false,
    ));
    assert!(!server_ack_gap_missing_target_wait_active(true, true, true));
}

#[tokio::test]
async fn prearmed_server_ack_gap_capacity_wait_retains_release_before_select_poll() {
    let capacity = Arc::new(tokio::sync::Notify::new());
    let wait = arm_carrier_capacity_notifies(vec![capacity.clone()])
        .expect("one server reinjection-capacity notification");

    // This is the exact negative-selection race: the actor has already armed
    // the carrier notification, target selection reports no current target,
    // and the writer releases capacity before `select!` polls the waiter.
    assert!(server_ack_gap_missing_target_wait_active(true, true, false));
    capacity.notify_waiters();

    tokio::time::timeout(Duration::from_millis(50), wait)
        .await
        .expect("a pre-armed server ACK-gap capacity release must not be lost");
}

#[tokio::test]
async fn prearmed_server_response_capacity_wait_retains_release_before_credit_check() {
    let capacity = Arc::new(tokio::sync::Notify::new());
    let wait = arm_response_sender_capacity_wait(vec![capacity.clone()])
        .expect("one server response carrier-capacity notification");

    // This is the exact response-writer race: the actor has armed the edge,
    // synchronous credit revalidation observes a full handoff, and the writer
    // releases it before `select!` polls the retained waiter.
    capacity.notify_waiters();

    tokio::time::timeout(Duration::from_millis(50), wait)
        .await
        .expect("a pre-armed response-writer release must not fall back to the retry timer");
}

#[tokio::test]
async fn stream_owned_requalification_ack_capacity_release_wakes_an_idle_response_actor() {
    let limits = MuxLimits::default();
    let session_id = SessionId(714);
    let stream_id = StreamId(714);
    let key = CarrierPathKey {
        underlay: UnderlayProtocol::Tcp,
        path_id: PathId(0),
    };
    let (commands, mut receivers) = reliable_path_command_channels(1);
    let binding = ResponseStreamBinding::new_with_limits(
        session_id,
        key.underlay,
        key.path_id,
        commands.clone(),
        TrafficClass::Throughput,
        limits,
    );
    let path_instance_id = binding
        .sender_path_targets(TrafficClass::Throughput, 1)
        .first()
        .expect("initial response attachment")
        .observation
        .path_instance_id;
    commands
        .try_enqueue_admitted_frame(Frame::Ping { nonce: 714 }, TrafficClass::Control)
        .expect("fill the only return control queue");

    let (frames_tx, frames_rx) = mpsc::channel(4);
    let path_stream = ReliablePathStream {
        stream_id,
        max_offset: u64::MAX,
        lane: TrafficClass::Throughput,
        underlay: key.underlay,
        max_frame_payload_bytes: limits.max_payload_bytes,
        output: ReliablePathStreamOutput::Switchable(binding.clone()),
        frames: frames_rx.into(),
    };
    let outbound_id = crate::product::OutboundId::parse("test-direct").expect("outbound ID");
    let outbound_registry = RuntimeOutboundRegistry::compile(
        [RuntimeOutboundLeaf::Local {
            id: outbound_id.clone(),
            config: OutboundConfig::Direct,
            connect_timeout: Duration::from_secs(1),
            native_sockets: Arc::new(crate::transport::SystemNativeSocketConfigurator),
        }],
        &[],
        crate::runtime::outbound_registry::test_dns_generation(),
    )
    .expect("outbound registry");
    let router = ClientIngressRouter::new(
        &ProductPolicyConfig {
            generation: 1,
            routes: vec![RouteRuleSpec::new(
                RuleId::parse("default").expect("route ID"),
                RouteMatchSpec::default(),
                RouteAction::allow_restricted(
                    EgressAction::Outbound(outbound_id),
                    None,
                    InitialDemand::Automatic,
                ),
            )],
        },
        outbound_registry,
    )
    .expect("router");
    let context = Arc::new(ServerReliableRelayContext {
        router,
        inbound: InboundId::parse("test-inbound").expect("inbound ID"),
        performance: MppPerformanceConfig::default(),
        mux_limits: limits,
        max_response_prefetch_bytes: None,
        max_paths_per_session: crate::performance::ResourceLimits::default().max_paths,
        session_retention_timeout: Duration::from_secs(60),
        flow_idle_timeout: None,
        telemetry: RuntimeTelemetry::new(1),
    });
    let (application, relay_side) = tokio::io::duplex(4096);
    let relay_context = context.clone();
    let relay = tokio::spawn(async move {
        relay_reliable_stream(
            relay_side,
            path_stream,
            &relay_context,
            session_id,
            crate::runtime::stream::SessionSendBuffer::from_limits(limits),
        )
        .await
    });
    for _ in 0..4 {
        tokio::task::yield_now().await;
    }

    let probe = crate::model::requalification::StreamRequalificationProbe {
        id: 1,
        offset: 4096,
        payload_bytes: 512,
    };
    binding
        .accept_request_requalification_probe(key, path_instance_id, stream_id, probe)
        .expect("the idle response actor owns the blocked exact ACK");
    assert!(binding.has_pending_request_requalification_ack());

    let filler = recv_reliable_path_command(&mut receivers)
        .await
        .expect("queued filler command");
    let filler_bytes = reliable_path_command_pending_bytes(&filler);
    assert!(matches!(
        filler,
        ReliablePathCommand::SendFrame(Frame::Ping { nonce: 714 })
    ));
    receivers.release_pending_command_bytes(filler_bytes);

    tokio::time::timeout(Duration::from_millis(100), async {
        loop {
            let command = recv_reliable_path_command(&mut receivers)
                .await
                .expect("live return command queue");
            let pending_bytes = reliable_path_command_pending_bytes(&command);
            let exact_ack = matches!(
                command,
                ReliablePathCommand::SendFrame(Frame::StreamRequalifyAck {
                    stream_id: ack_stream_id,
                    probe_id: 1,
                    offset: 4096,
                    payload_bytes: 512,
                }) if ack_stream_id == stream_id
            );
            receivers.release_pending_command_bytes(pending_bytes);
            if exact_ack {
                break;
            }
        }
    })
    .await
    .expect("capacity release wakes the idle actor's stream-owned ACK retry");
    assert!(!binding.has_pending_request_requalification_ack());

    relay.abort();
    let _ = relay.await;
    drop(application);
    drop(frames_tx);
}

#[tokio::test]
async fn exact_requalification_capacity_release_wakes_an_open_idle_source() {
    use crate::runtime::path::prepared::PreparedOriginalClaim;

    let limits = MuxLimits::default();
    let session_id = SessionId(713);
    let stream_id = StreamId(713);
    let tcp = CarrierPathKey {
        underlay: UnderlayProtocol::Tcp,
        path_id: PathId(0),
    };
    let quic = CarrierPathKey {
        underlay: UnderlayProtocol::Udp,
        path_id: PathId(1),
    };
    let (tcp_commands, mut tcp_receivers) = reliable_path_command_channels(8);
    let binding = ResponseStreamBinding::new_with_limits(
        session_id,
        tcp.underlay,
        tcp.path_id,
        tcp_commands,
        TrafficClass::Throughput,
        limits,
    );
    let (quic_commands, mut quic_receivers) = reliable_path_command_channels(1);
    assert_eq!(
        binding.attach(
            quic.underlay,
            quic.path_id,
            quic_commands.clone(),
            TrafficClass::Throughput,
        ),
        ResponseStreamAttachOutcome::Attached,
    );
    let quic_identity = binding
        .sender_path_targets(TrafficClass::Throughput, 1)
        .into_iter()
        .find(|target| target.observation.key == quic)
        .map(|target| ServerReinjectionOutputIdentity {
            key: quic,
            incarnation: target.observation.incarnation,
        })
        .expect("attached QUIC response target");
    assert!(binding.mark_output_stale(quic_identity, TrafficClass::Throughput,));
    quic_commands
        .try_enqueue_reinjection_frame(
            Frame::StreamData {
                stream_id: StreamId(999),
                offset: 0,
                payload: Bytes::from_static(b"fill-stale-quic"),
            },
            TrafficClass::Throughput,
        )
        .expect("fill the exact stale target queue");

    let (_frames_tx, frames_rx) = mpsc::channel(4);
    let path_stream = ReliablePathStream {
        stream_id,
        max_offset: u64::MAX,
        lane: TrafficClass::Throughput,
        underlay: UnderlayProtocol::Tcp,
        max_frame_payload_bytes: limits.max_payload_bytes,
        output: ReliablePathStreamOutput::Switchable(binding),
        frames: frames_rx.into(),
    };
    let outbound_id = crate::product::OutboundId::parse("test-direct").expect("outbound ID");
    let outbound_registry = RuntimeOutboundRegistry::compile(
        [RuntimeOutboundLeaf::Local {
            id: outbound_id.clone(),
            config: OutboundConfig::Direct,
            connect_timeout: Duration::from_secs(1),
            native_sockets: Arc::new(crate::transport::SystemNativeSocketConfigurator),
        }],
        &[],
        crate::runtime::outbound_registry::test_dns_generation(),
    )
    .expect("outbound registry");
    let router = ClientIngressRouter::new(
        &ProductPolicyConfig {
            generation: 1,
            routes: vec![RouteRuleSpec::new(
                RuleId::parse("default").expect("route ID"),
                RouteMatchSpec::default(),
                RouteAction::allow_restricted(
                    EgressAction::Outbound(outbound_id),
                    None,
                    InitialDemand::Automatic,
                ),
            )],
        },
        outbound_registry,
    )
    .expect("router");
    let context = Arc::new(ServerReliableRelayContext {
        router,
        inbound: InboundId::parse("test-inbound").expect("inbound ID"),
        performance: MppPerformanceConfig::default(),
        mux_limits: limits,
        max_response_prefetch_bytes: None,
        max_paths_per_session: crate::performance::ResourceLimits::default().max_paths,
        session_retention_timeout: Duration::from_secs(60),
        flow_idle_timeout: None,
        telemetry: RuntimeTelemetry::new(1),
    });
    let (mut application, relay_side) = tokio::io::duplex(4096);
    let relay_context = context.clone();
    let relay = tokio::spawn(async move {
        relay_reliable_stream(
            relay_side,
            path_stream,
            &relay_context,
            session_id,
            crate::runtime::stream::SessionSendBuffer::from_limits(limits),
        )
        .await
    });

    application
        .write_all(b"retained response source")
        .await
        .expect("seed one retained response range");
    tokio::time::timeout(Duration::from_secs(1), async {
        loop {
            let command = recv_reliable_path_command(&mut tcp_receivers)
                .await
                .expect("healthy TCP command queue");
            if let ReliablePathCommand::PreparedOriginal(work) = command {
                let ready = tcp_receivers
                    .writer_ready_boundary(work.path_instance_id())
                    .expect("healthy TCP reaches an actual idle writer boundary");
                match work.try_claim(ready) {
                    PreparedOriginalClaim::Claimed { frame, .. } => {
                        assert!(matches!(
                            &frame,
                            Frame::StreamData { stream_id: id, offset: 0, payload }
                                if *id == stream_id
                                    && payload == &Bytes::from_static(b"retained response source")
                        ));
                        let bytes = tcp_receivers.register_claimed_writer_frame(&frame);
                        tcp_receivers.release_pending_command_bytes(bytes);
                        break;
                    }
                    PreparedOriginalClaim::Busy(wait) => {
                        tcp_receivers.defer_prepared_work(work, wait);
                    }
                    PreparedOriginalClaim::Blocked(wait) => {
                        tcp_receivers.defer_prepared_work(work, wait);
                    }
                    PreparedOriginalClaim::CarrierFailed(error) => {
                        panic!("unexpected fixture carrier failure: {error}")
                    }
                    PreparedOriginalClaim::RecoveryQueued => {
                        panic!("fixture has no independently due alternate recovery");
                    }
                    PreparedOriginalClaim::Empty => {}
                }
                continue;
            }
            let pending_bytes = reliable_path_command_pending_bytes(&command);
            assert!(
                !matches!(
                    command,
                    ReliablePathCommand::SendFrame(Frame::StreamData { .. })
                ),
                "Original source must be claimed rather than prebound in a Data command"
            );
            tcp_receivers.release_pending_command_bytes(pending_bytes);
        }
    })
    .await
    .expect("healthy TCP must accept the retained source");

    // Let the actor observe the full stale queue and enter its idle read wait.
    // The application endpoint deliberately stays open but sends no more data.
    for _ in 0..4 {
        tokio::task::yield_now().await;
    }
    loop {
        let command = recv_reliable_path_command(&mut quic_receivers)
            .await
            .expect("stale QUIC command queue");
        let pending_bytes = reliable_path_command_pending_bytes(&command);
        let filler = matches!(
            command,
            ReliablePathCommand::SendFrame(Frame::StreamData {
                stream_id: StreamId(999),
                ..
            })
        );
        quic_receivers.release_pending_command_bytes(pending_bytes);
        if filler {
            break;
        }
    }

    let probe = tokio::time::timeout(Duration::from_millis(100), async {
        loop {
            let command = recv_reliable_path_command(&mut quic_receivers)
                .await
                .expect("stale QUIC command queue remains live");
            let pending_bytes = reliable_path_command_pending_bytes(&command);
            let probe = matches!(
                command,
                ReliablePathCommand::SendFrame(Frame::StreamRequalifyData { .. })
            );
            quic_receivers.release_pending_command_bytes(pending_bytes);
            if probe {
                break;
            }
        }
    })
    .await;

    relay.abort();
    let _ = relay.await;
    drop(application);
    assert!(
        probe.is_ok(),
        "the exact stale-target capacity release must wake requalification while the open local source is idle",
    );
}

#[test]
fn server_feedback_joint_retry_preserves_credit_and_current_terminal_fence() {
    let limits = MuxLimits {
        max_ack_ranges: 1,
        ..MuxLimits::default()
    };
    let stream_id = StreamId(714);
    let key = CarrierPathKey {
        underlay: UnderlayProtocol::Tcp,
        path_id: PathId(0),
    };
    let (commands, mut receivers) = reliable_path_command_channels(1);
    let binding = ResponseStreamBinding::new_with_limits(
        SessionId(714),
        key.underlay,
        key.path_id,
        commands,
        TrafficClass::Throughput,
        limits,
    );
    let instance = binding.sender_path_targets(TrafficClass::Control, 1)[0]
        .observation
        .path_instance_id;
    let (_frames_tx, frames_rx) = mpsc::channel(1);
    let path_stream = ReliablePathStream {
        stream_id,
        max_offset: 0,
        lane: TrafficClass::Throughput,
        underlay: key.underlay,
        max_frame_payload_bytes: limits.max_payload_bytes,
        output: ReliablePathStreamOutput::Switchable(binding.clone()),
        frames: frames_rx.into(),
    };
    let mut take_frame = || {
        let command =
            try_recv_reliable_path_command(&mut receivers).expect("one admitted feedback frame");
        receivers.release_pending_command_bytes(reliable_path_command_pending_bytes(&command));
        let ReliablePathCommand::SendFrame(frame) = command else {
            panic!("expected ordinary feedback");
        };
        assert!(try_recv_reliable_path_command(&mut receivers).is_none());
        frame
    };
    let mut received = ReliableRecvStream::new_with_initial_max_offset(stream_id, limits, 0);
    let mut progress = ReliableRecvProgress::default();
    let mut status = ServerAckPublicationState::default();
    status.record_feedback(path_stream.publish_max_data(5), &mut received);
    assert_eq!(
        take_frame(),
        Frame::StreamMaxData {
            stream_id,
            max_offset: 5
        }
    );
    for offset in [0, 2] {
        received
            .receive_data(offset, Bytes::from_static(b"x"))
            .unwrap();
    }
    assert!(progress.should_send_ack(&received, None, TrafficClass::Throughput, limits, true));
    let cumulative = received.ack_frames();
    assert_eq!(cumulative.len(), 2);
    let first = path_stream.publish_ack(1, &received.take_ack_update(), cumulative);
    assert!(first.ack.accepted && first.ack.pending && !first.ack.published);
    status.record_feedback(first, &mut received);

    received.receive_data(4, Bytes::from_static(b"x")).unwrap();
    assert!(progress.should_send_ack(&received, None, TrafficClass::Throughput, limits, true));
    let latest = received.ack_frames();
    assert_eq!(latest.len(), 3);
    status.record_feedback(
        path_stream.publish_ack(2, &received.take_ack_update(), latest.clone()),
        &mut received,
    );
    let blocked = path_stream.publish_max_data(6);
    assert!(blocked.ack.pending && blocked.max_data.pending);
    assert_eq!(blocked.max_data.published_offset, None);
    status.record_feedback(blocked, &mut received);
    assert_eq!(received.published_max_offset(), 5);
    assert!(matches!(take_frame(), Frame::StreamAck { ranges, .. }
        if ranges == vec![OffsetRange { start: 0, end: 1 }]));

    let max_only = path_stream.retry_pending_ack();
    assert!(!max_only.ack.accepted && !max_only.ack.published && max_only.ack.pending);
    assert_eq!(max_only.max_data.published_offset, Some(6));
    status.record_feedback(max_only, &mut received);
    assert_eq!(
        received.published_max_offset(),
        6,
        "ACK retry must commit admitted MAX"
    );
    assert!(
        !status.current_generation_is_fully_published(),
        "MAX alone cannot finalize ACK state"
    );
    assert_eq!(
        take_frame(),
        Frame::StreamMaxData {
            stream_id,
            max_offset: 6
        }
    );

    let old_tail = path_stream.retry_pending_max_data();
    assert_eq!(old_tail.ack_generation, 2);
    assert!(old_tail.ack.accepted && old_tail.ack.pending && !old_tail.ack.published);
    status.record_feedback(old_tail, &mut received);
    assert!(
        !status.current_generation_is_fully_published(),
        "finishing generation 1 cannot finalize generation 2"
    );
    assert!(matches!(take_frame(), Frame::StreamAck { ranges, .. }
        if ranges == vec![OffsetRange { start: 2, end: 3 }]));
    for expected in &latest {
        let publication = path_stream.retry_pending_max_data();
        status.record_feedback(publication, &mut received);
        assert_eq!(&take_frame(), expected);
    }
    assert!(
        status.current_generation_is_fully_published(),
        "MAX retry also reconciles complete latest ACK service"
    );

    // Like registry attachment replay, this admission happens outside the
    // actor's local state. Remove its advertising output before reconciliation.
    let external = path_stream.publish_max_data(7);
    assert_eq!(external.max_data.published_offset, Some(7));
    assert_eq!(
        take_frame(),
        Frame::StreamMaxData {
            stream_id,
            max_offset: 7
        }
    );
    binding.detach_path_instance(key, instance);
    assert!(!binding.has_live_output());
    assert_eq!(received.published_max_offset(), 6);
    let observed = path_stream.feedback_status();
    assert!(
        !observed.ack.accepted,
        "status observation is not new transmission"
    );
    assert_eq!(observed.max_data.published_offset, Some(7));
    status.record_feedback(observed, &mut received);
    received
        .receive_data(6, Bytes::from_static(b"x"))
        .expect("DATA obeying actually advertised credit remains valid after detach");
}

#[test]
fn server_completion_waits_for_every_live_ack_publication() {
    let mut publication = ServerAckPublicationState::default();
    publication.record_status(1, true, true);
    assert!(
        !publication.current_generation_is_fully_published(),
        "one accepted copy cannot retire retained state for a blocked attachment"
    );

    publication.record_status(1, true, false);
    assert!(publication.current_generation_is_fully_published());
}

#[derive(Clone, Copy)]
enum TerminalReconciliationWake {
    LastDetach,
    AckCapacity,
    FinAfterDetach,
}

async fn assert_server_terminal_reconciliation(wake: TerminalReconciliationWake) {
    let limits = MuxLimits::default();
    let session_id = SessionId(715);
    let stream_id = StreamId(715);
    let key = CarrierPathKey {
        underlay: UnderlayProtocol::Tcp,
        path_id: PathId(0),
    };
    let (commands, mut receivers) = reliable_path_command_channels(1);
    let binding = ResponseStreamBinding::new_with_limits(
        session_id,
        key.underlay,
        key.path_id,
        commands.clone(),
        TrafficClass::Latency,
        limits,
    );
    let (frames_tx, frames_rx) = mpsc::channel(4);
    let mut path_stream = ReliablePathStream {
        stream_id,
        max_offset: limits.max_stream_window_bytes,
        lane: TrafficClass::Latency,
        underlay: key.underlay,
        max_frame_payload_bytes: limits.max_payload_bytes,
        output: ReliablePathStreamOutput::Switchable(binding.clone()),
        frames: frames_rx.into(),
    };
    let outbound_id = crate::product::OutboundId::parse("test-direct").expect("outbound ID");
    let outbound_registry = RuntimeOutboundRegistry::compile(
        [RuntimeOutboundLeaf::Local {
            id: outbound_id.clone(),
            config: OutboundConfig::Direct,
            connect_timeout: Duration::from_secs(1),
            native_sockets: Arc::new(crate::transport::SystemNativeSocketConfigurator),
        }],
        &[],
        crate::runtime::outbound_registry::test_dns_generation(),
    )
    .expect("outbound registry");
    let router = ClientIngressRouter::new(
        &ProductPolicyConfig {
            generation: 1,
            routes: vec![RouteRuleSpec::new(
                RuleId::parse("default").expect("route ID"),
                RouteMatchSpec::default(),
                RouteAction::allow_restricted(
                    EgressAction::Outbound(outbound_id),
                    None,
                    InitialDemand::Automatic,
                ),
            )],
        },
        outbound_registry,
    )
    .expect("router");
    let context = ServerReliableRelayContext {
        router,
        inbound: InboundId::parse("test-inbound").expect("inbound ID"),
        performance: MppPerformanceConfig::default(),
        mux_limits: limits,
        max_response_prefetch_bytes: None,
        max_paths_per_session: ResourceLimits::default().max_paths,
        session_retention_timeout: Duration::from_secs(60),
        flow_idle_timeout: None,
        telemetry: RuntimeTelemetry::new(1),
    };
    let (mut application, relay_side) = tokio::io::duplex(4096);
    let mut close = ServerRelayClose {
        sent: false,
        lane: TrafficClass::Latency,
    };
    let mut relay = Box::pin(relay_reliable_stream_body(
        relay_side,
        &mut path_stream,
        &context,
        session_id,
        crate::runtime::stream::SessionSendBuffer::from_limits(limits),
        &mut close,
    ));

    application.shutdown().await.expect("target response EOF");
    // Observe both the original FIN and its terminal replay before changing
    // membership. No timer or attachment loss substitutes for either EOF.
    tokio::time::timeout(Duration::from_secs(1), async {
        let mut fins = 0;
        while fins < 2 {
            tokio::select! {
                result = relay.as_mut() => panic!("request half remains open: {result:?}"),
                command = recv_reliable_path_command(&mut receivers) => {
                    let command = command.expect("live carrier output");
                    let bytes = reliable_path_command_pending_bytes(&command);
                    if matches!(command, ReliablePathCommand::SendFrame(Frame::StreamFin { .. })) {
                        fins += 1;
                    }
                    receivers.release_pending_command_bytes(bytes);
                }
            }
        }
    })
    .await
    .expect("response FIN publication");
    assert!(futures::poll!(relay.as_mut()).is_pending());

    if matches!(wake, TerminalReconciliationWake::FinAfterDetach) {
        binding.detach(key, &commands);
        assert!(
            futures::poll!(relay.as_mut()).is_pending(),
            "last detach must preserve an open request half",
        );
    } else {
        commands
            .try_enqueue_admitted_frame(Frame::Ping { nonce: 715 }, TrafficClass::Control)
            .expect("occupy the final ACK's exact carrier queue");
    }
    frames_tx
        .send(Ok(Frame::StreamFin {
            stream_id,
            final_offset: 0,
        }))
        .await
        .expect("ordered request FIN");

    if !matches!(wake, TerminalReconciliationWake::FinAfterDetach) {
        assert!(futures::poll!(relay.as_mut()).is_pending());
        let mut byte = [0_u8; 1];
        assert_eq!(
            application.read(&mut byte).await.expect("request EOF"),
            0,
            "both Product halves are closed before the final wake",
        );
        assert!(
            futures::poll!(relay.as_mut()).is_pending(),
            "a live blocked final ACK must retain the Product owner",
        );
        match wake {
            TerminalReconciliationWake::LastDetach => binding.detach(key, &commands),
            TerminalReconciliationWake::AckCapacity => {
                let command = try_recv_reliable_path_command(&mut receivers)
                    .expect("the exact control queue remains full");
                assert!(matches!(
                    command,
                    ReliablePathCommand::SendFrame(Frame::Ping { nonce: 715 })
                ));
                receivers
                    .release_pending_command_bytes(reliable_path_command_pending_bytes(&command));
            }
            TerminalReconciliationWake::FinAfterDetach => unreachable!(),
        }
    }

    // The final wake must both reconcile its obligation and reconsider
    // completion. A second Product frame or retention timer is not required.
    tokio::time::timeout(Duration::from_millis(100), relay.as_mut())
        .await
        .expect("terminal reconciliation must not park an already completed Product")
        .expect("graceful Product completion");
    if matches!(wake, TerminalReconciliationWake::AckCapacity) {
        assert!(matches!(
            try_recv_reliable_path_command(&mut receivers),
            Some(ReliablePathCommand::SendFrame(Frame::StreamAck { stream_id: id, .. })) if id == stream_id
        ));
    }
}

#[tokio::test]
async fn server_terminal_reconciliation_fin_before_last_detach() {
    assert_server_terminal_reconciliation(TerminalReconciliationWake::LastDetach).await;
}

#[tokio::test]
async fn server_terminal_reconciliation_fin_after_last_detach() {
    assert_server_terminal_reconciliation(TerminalReconciliationWake::FinAfterDetach).await;
}

#[tokio::test]
async fn server_terminal_reconciliation_after_final_ack_capacity() {
    assert_server_terminal_reconciliation(TerminalReconciliationWake::AckCapacity).await;
}

async fn assert_post_resolution_denial_is_logical_stream_local(
    denial: RouteAction,
    silently_dropped: bool,
) {
    let limits = MuxLimits::default();
    let outbound_id = crate::product::OutboundId::parse("post-dns-direct").expect("outbound ID");
    let dns = crate::dns::DnsGeneration::from_test_answers(HashMap::from([(
        "denied.example".to_string(),
        vec!["8.8.8.8".parse().expect("post-resolution address")],
    )]));
    let outbound_registry = RuntimeOutboundRegistry::compile(
        [RuntimeOutboundLeaf::Local {
            id: outbound_id.clone(),
            config: OutboundConfig::Direct,
            connect_timeout: Duration::from_secs(1),
            native_sockets: Arc::new(crate::transport::SystemNativeSocketConfigurator),
        }],
        &[],
        dns,
    )
    .expect("post-resolution registry");
    let router = ClientIngressRouter::new(
        &ProductPolicyConfig {
            generation: 1,
            routes: vec![
                RouteRuleSpec::new(
                    RuleId::parse("resolved-denial").expect("route ID"),
                    RouteMatchSpec {
                        destination_cidrs: vec!["8.8.8.8/32".parse().expect("route CIDR")],
                        stages: vec![RouteStage::PostResolution],
                        ..RouteMatchSpec::default()
                    },
                    denial,
                ),
                RouteRuleSpec::new(
                    RuleId::parse("provisional-direct").expect("route ID"),
                    RouteMatchSpec::default(),
                    RouteAction::allow(
                        EgressAction::Outbound(outbound_id),
                        None,
                        InitialDemand::Automatic,
                    ),
                ),
            ],
        },
        outbound_registry,
    )
    .expect("post-resolution router");
    let context = Arc::new(ServerReliableRelayContext {
        router,
        inbound: InboundId::parse("test-inbound").expect("inbound ID"),
        performance: MppPerformanceConfig::default(),
        mux_limits: limits,
        max_response_prefetch_bytes: None,
        max_paths_per_session: crate::performance::ResourceLimits::default().max_paths,
        session_retention_timeout: Duration::from_secs(1),
        flow_idle_timeout: None,
        telemetry: RuntimeTelemetry::new(4),
    });
    let (registry, mut accepted_rx) = ServerReliableStreamRegistry::new_accepting_with_limits(
        limits,
        crate::performance::ResourceLimits::default().max_paths,
    );
    let port = registry.path_port();
    let session_id = SessionId(if silently_dropped { 722 } else { 721 });
    let registration = port.register_test_carrier_path(
        session_id,
        UnderlayProtocol::Tcp,
        PathId(0),
        ServerLocalPathProperties::default(),
    );
    let (commands, mut command_rx) = reliable_path_command_channels(8);
    let denied_stream_id = StreamId(1);
    let sibling_stream_id = StreamId(2);
    for (stream_id, target) in [
        (
            denied_stream_id,
            TargetAddr::Domain {
                host: "denied.example".to_string(),
                port: 443,
            },
        ),
        (
            sibling_stream_id,
            TargetAddr::Ip("1.1.1.1:443".parse().expect("sibling target")),
        ),
    ] {
        assert!(matches!(
            port.open_or_attach(ServerStreamOpenRequest {
                session_id,
                stream_id,
                target,
                initial_demand: StreamDemandHint::Latency,
                return_plan: Default::default(),
                attachment: ServerStreamPathAttachment {
                    path_registration: registration.clone(),
                    commands: commands.clone(),
                    max_frame_payload_bytes: limits.max_payload_bytes,
                },
                mux_limits: limits,
            })
            .await
            .expect("open logical stream"),
            ServerStreamOpenOutcome::New(_)
        ));
    }
    for expected_stream_id in [denied_stream_id, sibling_stream_id] {
        let admission = recv_reliable_path_command(&mut command_rx)
            .await
            .expect("zero-credit carrier admission");
        let pending_bytes = reliable_path_command_pending_bytes(&admission);
        assert!(matches!(
            admission,
            ReliablePathCommand::SendFrame(Frame::StreamMaxData {
                stream_id,
                max_offset: 0,
            }) if stream_id == expected_stream_id
        ));
        command_rx.release_pending_command_bytes(pending_bytes);
    }
    let denied = accepted_rx.recv().await.expect("denied accepted stream");
    let sibling = accepted_rx.recv().await.expect("sibling accepted stream");
    assert_eq!(registry.management_snapshot().active_streams, 2);

    relay_accepted_stream(context, denied)
        .await
        .expect("apply post-resolution denial");
    let first = tokio::time::timeout(
        Duration::from_secs(1),
        recv_reliable_path_command(&mut command_rx),
    )
    .await
    .expect("logical denial command timeout")
    .expect("logical denial command");
    let terminal = if silently_dropped {
        first
    } else {
        let pending_bytes = reliable_path_command_pending_bytes(&first);
        assert!(matches!(
            first,
            ReliablePathCommand::SendFrame(Frame::PathProofData {
                path_id: proof_path_id,
                payload,
                ..
            }) if proof_path_id == PathId(0) && !payload.is_empty()
        ));
        command_rx.release_pending_command_bytes(pending_bytes);
        recv_reliable_path_command(&mut command_rx)
            .await
            .expect("logical rejection terminal command")
    };
    if silently_dropped {
        assert!(
            matches!(
                terminal,
                ReliablePathCommand::CloseStream(stream_id) if stream_id == denied_stream_id
            ),
            "drop must detach locally without a refusal frame"
        );
    } else {
        assert!(matches!(
            terminal,
            ReliablePathCommand::ResetAndCloseStream {
                stream_id,
                reason: ResetReason::Refused,
            } if stream_id == denied_stream_id
        ));
    }
    assert_eq!(
        registry.management_snapshot().active_streams,
        1,
        "post-resolution denial must retire only its logical stream",
    );
    assert_eq!(sibling.stream().stream_id, sibling_stream_id);
}

#[tokio::test]
async fn post_resolution_reject_and_drop_preserve_sibling_logical_streams() {
    assert_post_resolution_denial_is_logical_stream_local(RouteAction::reject(), false).await;
    assert_post_resolution_denial_is_logical_stream_local(RouteAction::drop(), true).await;
}

#[tokio::test]
async fn server_relay_expires_only_after_its_absolute_no_output_interval() {
    let limits = MuxLimits::default();
    let stream_id = StreamId(611);
    let (commands, command_receivers) = reliable_path_command_channels(4);
    drop(command_receivers);
    let binding = ResponseStreamBinding::new(
        SessionId(611),
        UnderlayProtocol::Tcp,
        PathId(0),
        commands,
        TrafficClass::Latency,
    );
    let (frames_tx, frames_rx) = mpsc::channel(1);
    let path_stream = ReliablePathStream {
        stream_id,
        max_offset: limits.max_stream_window_bytes,
        lane: TrafficClass::Latency,
        underlay: UnderlayProtocol::Tcp,
        max_frame_payload_bytes: reliable_relay_buffer_len(limits),
        output: ReliablePathStreamOutput::Switchable(binding),
        frames: frames_rx.into(),
    };
    let id = crate::product::OutboundId::parse("test-direct").expect("outbound");
    let outbound_registry = RuntimeOutboundRegistry::compile(
        [RuntimeOutboundLeaf::Local {
            id: id.clone(),
            config: OutboundConfig::Direct,
            connect_timeout: Duration::from_secs(1),
            native_sockets: Arc::new(crate::transport::SystemNativeSocketConfigurator),
        }],
        &[],
        crate::runtime::outbound_registry::test_dns_generation(),
    )
    .expect("registry");
    let router = ClientIngressRouter::new(
        &ProductPolicyConfig {
            generation: 1,
            routes: vec![RouteRuleSpec::new(
                RuleId::parse("default").expect("route ID"),
                RouteMatchSpec::default(),
                RouteAction::allow_restricted(
                    EgressAction::Outbound(id),
                    None,
                    InitialDemand::Automatic,
                ),
            )],
        },
        outbound_registry,
    )
    .expect("router");
    let context = ServerReliableRelayContext {
        router,
        inbound: InboundId::parse("test-inbound").expect("inbound ID"),
        performance: MppPerformanceConfig::default(),
        mux_limits: limits,
        max_response_prefetch_bytes: None,
        max_paths_per_session: crate::performance::ResourceLimits::default().max_paths,
        session_retention_timeout: Duration::from_millis(100),
        flow_idle_timeout: None,
        telemetry: RuntimeTelemetry::new(1),
    };
    let (application, relay_side) = tokio::io::duplex(4096);
    let send_buffer = crate::runtime::stream::SessionSendBuffer::from_limits(limits);
    let mut relay = Box::pin(relay_reliable_stream(
        relay_side,
        path_stream,
        &context,
        SessionId(611),
        send_buffer,
    ));

    assert!(
        tokio::time::timeout(Duration::from_millis(30), relay.as_mut())
            .await
            .is_err(),
        "server relay expired before its configured retention interval"
    );
    let result = tokio::time::timeout(Duration::from_secs(1), relay.as_mut())
        .await
        .expect("server retention expiry");
    assert!(matches!(result, Err(RuntimeError::SessionRetentionTimeout)));

    drop(application);
    drop(frames_tx);
}

#[tokio::test]
async fn server_relay_applies_path_detach_after_request_half_close_without_response_flight() {
    let limits = MuxLimits::default();
    let stream_id = StreamId(612);
    let session_id = SessionId(612);
    let path_id = PathId(0);
    let id = crate::product::OutboundId::parse("test-direct").expect("outbound");
    let outbound_registry = RuntimeOutboundRegistry::compile(
        [RuntimeOutboundLeaf::Local {
            id: id.clone(),
            config: OutboundConfig::Direct,
            connect_timeout: Duration::from_secs(1),
            native_sockets: Arc::new(crate::transport::SystemNativeSocketConfigurator),
        }],
        &[],
        crate::runtime::outbound_registry::test_dns_generation(),
    )
    .expect("registry");
    let router = ClientIngressRouter::new(
        &ProductPolicyConfig {
            generation: 1,
            routes: vec![RouteRuleSpec::new(
                RuleId::parse("default").expect("route ID"),
                RouteMatchSpec::default(),
                RouteAction::allow_restricted(
                    EgressAction::Outbound(id),
                    None,
                    InitialDemand::Automatic,
                ),
            )],
        },
        outbound_registry,
    )
    .expect("router");
    let context = Arc::new(ServerReliableRelayContext {
        router,
        inbound: InboundId::parse("test-inbound").expect("inbound ID"),
        performance: MppPerformanceConfig::default(),
        mux_limits: limits,
        max_response_prefetch_bytes: None,
        max_paths_per_session: crate::performance::ResourceLimits::default().max_paths,
        // This test must observe lifecycle progress without relying on Product
        // expiry to close the actor's ordered event receiver.
        session_retention_timeout: Duration::from_secs(60),
        flow_idle_timeout: None,
        telemetry: RuntimeTelemetry::new(1),
    });
    let (registry, mut accepted_rx) = ServerReliableStreamRegistry::new_accepting_with_limits(
        limits,
        crate::performance::ResourceLimits::default().max_paths,
    );
    let port = registry.path_port();
    let registration = port.register_test_carrier_path(
        session_id,
        UnderlayProtocol::Tcp,
        path_id,
        ServerLocalPathProperties::default(),
    );
    let path_instance_id = registration.path_instance_id();
    let (commands, mut command_rx) = reliable_path_command_channels(8);
    assert!(matches!(
        port.open_or_attach(ServerStreamOpenRequest {
            session_id,
            stream_id,
            target: TargetAddr::Ip("127.0.0.1:443".parse().expect("target")),
            initial_demand: StreamDemandHint::Latency,
            return_plan: Default::default(),
            attachment: ServerStreamPathAttachment {
                path_registration: registration.clone(),
                commands,
                max_frame_payload_bytes: limits.max_payload_bytes,
            },
            mux_limits: limits,
        })
        .await
        .expect("open logical stream"),
        ServerStreamOpenOutcome::New(_)
    ));
    let admission = recv_reliable_path_command(&mut command_rx)
        .await
        .expect("zero-credit carrier admission");
    let admission_bytes = reliable_path_command_pending_bytes(&admission);
    assert!(matches!(
        admission,
        ReliablePathCommand::SendFrame(Frame::StreamMaxData {
            stream_id: admitted_stream,
            max_offset: 0,
        }) if admitted_stream == stream_id
    ));
    command_rx.release_pending_command_bytes(admission_bytes);

    let mut accepted = accepted_rx.recv().await.expect("accepted stream");
    let stream_retirement = accepted.supervise();
    let session_send_buffer = accepted.session_send_buffer();
    let path_stream = accepted.take_stream();
    let binding = match &path_stream.output {
        ReliablePathStreamOutput::Switchable(binding) => binding.clone(),
        ReliablePathStreamOutput::Fixed(_) => panic!("server relay output must be switchable"),
    };
    let key = CarrierPathKey {
        underlay: UnderlayProtocol::Tcp,
        path_id,
    };
    let output_incarnation = binding
        .sender_path_targets(TrafficClass::Latency, 1)
        .into_iter()
        .find(|target| target.observation.path_instance_id == path_instance_id)
        .expect("opening output")
        .observation
        .incarnation;
    drop(accepted);

    let (mut application, relay_side) = tokio::io::duplex(4096);
    let relay_context = context.clone();
    let relay = tokio::spawn(async move {
        relay_reliable_stream(
            relay_side,
            path_stream,
            &relay_context,
            session_id,
            session_send_buffer,
        )
        .await
    });
    port.route_frame(
        &registration,
        stream_id,
        Frame::StreamFin {
            stream_id,
            final_offset: 0,
        },
    )
    .await
    .expect("route request FIN");
    let mut byte = [0_u8; 1];
    assert_eq!(
        tokio::time::timeout(Duration::from_secs(1), application.read(&mut byte))
            .await
            .expect("request half-close propagation timeout")
            .expect("read request half-close"),
        0,
        "request FIN must half-close the target before carrier retirement",
    );
    let carrier_retirement = registration.begin_retirement();
    tokio::time::timeout(Duration::from_secs(1), carrier_retirement.wait())
        .await
        .expect("carrier retirement must not wait for Product expiry or target closure");
    assert!(
        !binding.has_output_incarnation(key, output_incarnation),
        "ordered PathDetached must be applied before carrier retirement completes",
    );
    assert!(
        !relay.is_finished(),
        "path detach must preserve the response-only Product stream",
    );

    relay.abort();
    let _ = relay.await;
    stream_retirement.retire().await;
    drop(application);
}

fn record_server_delivery_evidence(binding: &ResponseStreamBinding, key: CarrierPathKey) {
    record_server_delivery_and_peer_timing(binding, key, 40_000);
}

fn record_server_delivery_and_peer_timing(
    binding: &ResponseStreamBinding,
    key: CarrierPathKey,
    srtt_us: u32,
) {
    binding.set_output_peer_timing_for_test(key, f64::from(srtt_us) / 1000.0, 5.0);
    binding.update_path_metrics(
        key,
        PathMetrics {
            path_id: key.path_id,
            underlay: key.underlay,
            direction: PathMetricDirection::ServerToClient,
            metric_epoch: metric_epoch_now(),
            metric_age_us: 0,
            rate_valid_for_us: 10_000_000,
            rate_observed: true,
            srtt_us,
            rttvar_us: 5_000,
            jitter_us: 5_000,
            delivery_rate_bps: 100_000_000,
            pacing_rate_bps: 100_000_000,
            pacing_rate_observed: true,
            loss_ppm: 0,
            ecn_ppm: 0,
            loss_observed: false,
            ecn_observed: false,
            bytes_in_flight_observed: false,
            queue_observed: false,
            bytes_in_flight: 0,
            queue_bytes: 0,
            inflight_limit_bytes: 0,
            inflight_hi_bytes: 0,
            confidence_ppm: 1_000_000,
            app_limited: false,
            has_ack_derived_data_sample: true,
            data_sample_count: 1,
            data_sample_bytes: 65_536,
            approximate_metrics: 0,
        },
        ServerPathMetricsSource::LocalSender,
    );
}

#[test]
fn ambiguous_prefix_ack_cannot_withdraw_a_fresh_response_tail_beyond_the_horizon() {
    let limits = MuxLimits::default();
    let stream_id = StreamId(613);
    let quic = CarrierPathKey {
        underlay: UnderlayProtocol::Udp,
        path_id: PathId(0),
    };
    let tcp = CarrierPathKey {
        underlay: UnderlayProtocol::Tcp,
        path_id: PathId(1),
    };
    let (quic_commands, _quic_receivers) = reliable_path_command_channels(8);
    let binding = ResponseStreamBinding::new(
        SessionId(613),
        quic.underlay,
        quic.path_id,
        quic_commands,
        TrafficClass::Throughput,
    );
    let (tcp_commands, _tcp_receivers) = reliable_path_command_channels(8);
    assert_eq!(
        binding.attach(
            tcp.underlay,
            tcp.path_id,
            tcp_commands,
            TrafficClass::Throughput,
        ),
        ResponseStreamAttachOutcome::Attached
    );
    binding.mark_output_path_proven_for_test(quic);
    binding.mark_output_path_proven_for_test(tcp);
    record_server_delivery_and_peer_timing(&binding, quic, 1_000);
    record_server_delivery_and_peer_timing(&binding, tcp, 1_000);

    let (_frame_tx, frame_rx) = mpsc::channel(1);
    let path_stream = ReliablePathStream {
        stream_id,
        max_offset: u64::MAX,
        lane: TrafficClass::Throughput,
        underlay: quic.underlay,
        max_frame_payload_bytes: reliable_relay_buffer_len(limits),
        output: ReliablePathStreamOutput::Switchable(binding.clone()),
        frames: frame_rx.into(),
    };
    let quic_identity = binding
        .sender_path_targets(TrafficClass::Throughput, 1)
        .into_iter()
        .find(|target| target.observation.key == quic)
        .map(|target| ServerReinjectionOutputIdentity {
            key: quic,
            incarnation: target.observation.incarnation,
        })
        .expect("attached QUIC response output");
    let mut send_stream =
        ReliableSendStream::new_with_initial_max_offset(stream_id, limits, u64::MAX);
    let prefix = send_stream
        .send_data(Bytes::from_static(b"acked-prefix"))
        .expect("send ACKed prefix");
    let horizon = reliable_stream_frame_extent(&prefix)
        .expect("prefix extent")
        .1;
    let tail = send_stream
        .send_data(Bytes::from_static(b"silent-tail"))
        .expect("send silent tail");
    let tail_end = reliable_stream_frame_extent(&tail).expect("tail extent").1;
    binding.record_original_flight(quic, &prefix);
    binding.record_reinjected_flight(tcp, &prefix);
    binding.record_original_flight(quic, &tail);
    let ack_ranges = [OffsetRange::new(0, horizon).expect("prefix ACK range")];
    let _ = send_stream.apply_ack(&ack_ranges);
    let ack_release = binding.release_normalized_acked_ranges(&ack_ranges);
    assert!(
        ack_release.path_progress_outputs.is_empty(),
        "delivery of an overlapping original and reinjection has no exact owner attribution",
    );
    let mut staleness = ReliableResponsePathStaleness::default();
    let candidates = path_stream.data_ack_recovery_candidates(&[], TrafficClass::Throughput);
    assert!(
        candidates.is_empty(),
        "a positively acknowledged prefix does not prove that its fresh tail is missing",
    );
    assert!(!mark_response_path_staleness(
        &mut staleness,
        &path_stream,
        &candidates,
        ack_release.path_progress_outputs.as_slice(),
        TrafficClass::Throughput,
    ));
    assert_eq!(staleness.next_deadline(), None);
    assert!(!binding.output_is_stale(quic_identity));
    let later_horizon_candidates = path_stream.data_ack_recovery_candidates(
        &[OffsetRange {
            start: horizon,
            end: tail_end,
        }],
        TrafficClass::Throughput,
    );
    assert_eq!(later_horizon_candidates.len(), 1);
    assert_eq!(
        response_recovery_output_identity(later_horizon_candidates[0]),
        quic_identity,
        "the same retained tail is eligible only when explicit gap evidence covers it",
    );
}

#[test]
fn reliable_recv_progress_sends_scoped_updates_for_both_carriers_without_delay() {
    let mux_limits = MuxLimits {
        max_ack_ranges: 16,
        max_stream_window_bytes: 64 * 1024,
        max_repair_bytes: 64 * 1024,
        max_reorder_bytes: 64 * 1024,
        max_path_flight_bytes: 64 * 1024,
        max_reliable_relay_chunk_bytes: 64 * 1024,
        ..MuxLimits::default()
    };
    let tcp = PathSnapshot::new(PathId(0), UnderlayProtocol::Tcp, 180.0, 500_000_000.0);
    let udp = PathSnapshot::new(PathId(1), UnderlayProtocol::Udp, 180.0, 500_000_000.0);

    for path in [tcp, udp] {
        let mut recv_stream = ReliableRecvStream::new(StreamId(24), mux_limits);
        let mut progress = ReliableRecvProgress::default();
        recv_stream
            .receive_data(0, Bytes::from(vec![0x11; 1024]))
            .expect("contiguous prefix");
        assert!(progress.should_send_ack(
            &recv_stream,
            Some(path),
            TrafficClass::Throughput,
            mux_limits,
            false,
        ));
        assert_eq!(recv_stream.take_ack_update().len(), 1);

        let mut frames = Vec::new();
        for offset in [8192, 32768, 16384, 12288] {
            recv_stream
                .receive_data(offset, Bytes::from(vec![0x22; 1024]))
                .expect("sparse range");
            assert!(
                progress.should_send_ack(
                    &recv_stream,
                    Some(path),
                    TrafficClass::Throughput,
                    mux_limits,
                    false,
                ),
                "range-shape feedback cadence must not be weakened"
            );
            frames = recv_stream.take_ack_update();
        }
        assert_eq!(frames.len(), 1);
        let Frame::StreamAck {
            scope_start,
            ranges,
            ..
        } = &frames[0]
        else {
            panic!("receive progress must emit STREAM_ACK");
        };
        assert_eq!(
            *scope_start, None,
            "a fill below the existing high-water adds no omission"
        );
        assert_eq!(ranges, &[OffsetRange::new(12288, 13312).unwrap()]);
    }
}

#[test]
fn tail_stall_reinjection_retransmits_same_frontier_only_after_stall_evidence() {
    let stream_id = StreamId(34);
    let (commands, _receivers) = reliable_path_command_channels(4);
    let binding = ResponseStreamBinding::new(
        SessionId(34),
        UnderlayProtocol::Tcp,
        PathId(0),
        commands,
        TrafficClass::Throughput,
    );
    let (_frame_tx, frame_rx) = mpsc::channel(1);
    let path_stream = ReliablePathStream {
        stream_id,
        max_offset: 1024,
        lane: TrafficClass::Throughput,
        underlay: UnderlayProtocol::Tcp,
        max_frame_payload_bytes: reliable_relay_buffer_len(MuxLimits::default()),
        output: ReliablePathStreamOutput::Switchable(binding.clone()),
        frames: frame_rx.into(),
    };
    let frame = Frame::StreamData {
        stream_id,
        offset: 128,
        payload: Bytes::from_static(b"frontier"),
    };
    binding.record_original_flight(
        CarrierPathKey {
            underlay: UnderlayProtocol::Tcp,
            path_id: PathId(0),
        },
        &frame,
    );
    let later_frame = Frame::StreamData {
        stream_id,
        offset: 136,
        payload: Bytes::from_static(b"later"),
    };

    let (without_stall, blocked_offset) = prefix_reinjection_frames_with_available_output(
        &path_stream,
        vec![frame.clone(), later_frame.clone()],
        false,
    );
    assert!(without_stall.is_empty());
    assert_eq!(blocked_offset, Some(128));

    let (with_stall, blocked_offset) = prefix_reinjection_frames_with_available_output(
        &path_stream,
        vec![frame, later_frame],
        true,
    );
    assert_eq!(blocked_offset, None);
    assert_eq!(with_stall.len(), 1);
    assert!(matches!(
        &with_stall[0],
        Frame::StreamData {
            offset: 128,
            payload,
            ..
        } if payload.as_ref() == b"frontier"
    ));
}

#[test]
fn response_sender_wait_state_blocks_immediately_without_carrier_credit() {
    let now = tokio::time::Instant::now();
    let retry_delay = Duration::from_millis(10);

    let state = response_sender_wait_state(true, true, false, None, now, retry_delay);

    assert!(state.blocked);
    assert!(!state.ready);
    assert!(state.subscribe_capacity);
    assert_eq!(state.retry_at, Some(now + retry_delay));
}

#[test]
fn response_sender_wait_state_allows_admission_when_carrier_has_credit() {
    let now = tokio::time::Instant::now();
    let retry_delay = Duration::from_millis(10);

    let state = response_sender_wait_state(true, true, true, None, now, retry_delay);

    assert!(!state.blocked);
    assert!(state.ready);
    assert!(
        !state.subscribe_capacity,
        "product-ordering pressure is handled by sender admission, not carrier pipe exhaustion"
    );
    assert_eq!(state.retry_at, None);
}

#[test]
fn response_sender_wait_state_preserves_pending_retry_with_carrier_credit() {
    let now = tokio::time::Instant::now();
    let retry_delay = Duration::from_millis(10);
    let retry_at = now + retry_delay;

    let state = response_sender_wait_state(true, true, true, Some(retry_at), now, retry_delay);

    assert!(state.blocked);
    assert!(!state.ready);
    assert!(state.subscribe_capacity);
    assert_eq!(state.retry_at, Some(retry_at));
}

#[test]
fn tail_timer_reinjection_allows_only_authoritative_or_failed_original_reinjection() {
    assert!(
        stream_tail_timer_reinjection_allowed(false, true),
        "after the original-transmission path output is gone, the remaining output is the failover path even though it is no longer a second live alternative"
    );
    assert!(!stream_tail_timer_reinjection_allowed(false, false));
    assert!(
        stream_tail_timer_reinjection_allowed(true, false),
        "authoritative ACK-frontier tail reinjection may use a live alternate"
    );
}

#[test]
fn positive_ack_updates_after_a_snapshot_do_not_add_negative_authority() {
    let limits = MuxLimits::default();
    let mut send_stream =
        ReliableSendStream::new_with_initial_max_offset(StreamId(312), limits, u64::MAX);
    send_stream
        .send_data(Bytes::from(vec![0x11; 1024]))
        .expect("send response data before snapshot");

    let mut authoritative = AuthoritativeStreamAckSnapshot::default();
    let complete_prefix = [OffsetRange {
        start: 0,
        end: 1024,
    }];
    let complete_ack =
        validate_stream_ack(Some(0), complete_prefix.to_vec(), send_stream.next_offset())
            .expect("complete prefix stays within assigned data");
    send_stream
        .apply_validated_ack(&complete_ack)
        .expect("complete ACK fits retained send chunks");
    update_reinjection_authoritative_ack_snapshot(&mut authoritative, &complete_ack, &send_stream);

    for value in [0x22, 0x33] {
        send_stream
            .send_data(Bytes::from(vec![value; 1024]))
            .expect("send response data after snapshot");
    }
    let incomplete_progress = [OffsetRange {
        start: 1024,
        end: 3072,
    }];
    let incomplete_ack = validate_stream_ack(
        None,
        incomplete_progress.to_vec(),
        send_stream.next_offset(),
    )
    .expect("incomplete progress stays within assigned data");
    send_stream
        .apply_validated_ack(&incomplete_ack)
        .expect("incomplete ACK fits retained send chunks");
    update_reinjection_authoritative_ack_snapshot(
        &mut authoritative,
        &incomplete_ack,
        &send_stream,
    );
    assert!(authoritative.gaps().is_empty());
    assert_eq!(send_stream.data_ack_frontier(), 3072);
    assert_eq!(
        reliable_relay_current_data_ack_outstanding_bytes(
            TrafficClass::Throughput,
            &send_stream,
            send_stream.data_ack_frontier(),
        ),
        0,
        "positive incomplete ACK chunks must not leave stale tail-guard debt",
    );
}

#[test]
fn scoped_later_gap_does_not_classify_the_unknown_contiguous_frontier() {
    let mut send_stream = ReliableSendStream::new(StreamId(313), MuxLimits::default());
    send_stream.send_data(Bytes::from(vec![0x31; 300])).unwrap();
    let mut evidence = AuthoritativeStreamAckSnapshot::default();
    let ack = begin_reliable_stream_ack(
        &send_stream,
        Some(100),
        vec![OffsetRange {
            start: 200,
            end: 300,
        }],
    )
    .unwrap();
    send_stream.apply_validated_ack(&ack).unwrap();
    update_reinjection_authoritative_ack_snapshot(&mut evidence, &ack, &send_stream);
    assert_eq!(
        evidence.gaps(),
        &[OffsetRange {
            start: 100,
            end: 200
        }]
    );
    assert_eq!(send_stream.data_ack_frontier(), 0);
    assert_eq!(
        server_data_ack_frontier_state(&evidence, &send_stream),
        ReliableDataAckFrontierState::Live
    );

    let prefix =
        begin_reliable_stream_ack(&send_stream, None, vec![OffsetRange { start: 0, end: 100 }])
            .unwrap();
    send_stream.apply_validated_ack(&prefix).unwrap();
    update_reinjection_authoritative_ack_snapshot(&mut evidence, &prefix, &send_stream);
    assert_eq!(send_stream.data_ack_frontier(), 100);
    assert_eq!(
        server_data_ack_frontier_state(&evidence, &send_stream),
        ReliableDataAckFrontierState::AuthoritativeGap
    );
}

enum ResponseRetainedFixtureHistory {
    Fragmented { aligned: bool },
    NoAck,
    Appended { both_mature: bool },
}

fn response_retained_frontier_after_ack_history(
    history: ResponseRetainedFixtureHistory,
    final_offset_known: bool,
    quantum: usize,
    lane: TrafficClass,
    expected_copy_bytes: usize,
) {
    let (aligned_snapshot, appended) = match history {
        ResponseRetainedFixtureHistory::Fragmented { aligned } => (Some(aligned), None),
        ResponseRetainedFixtureHistory::NoAck => (None, None),
        ResponseRetainedFixtureHistory::Appended { both_mature } => (None, Some(both_mature)),
    };
    // The supported one-range limit realizes ACK fragmentation with one hole;
    // the default limit requires the same producer with more disjoint ranges.
    let limits = MuxLimits {
        max_ack_ranges: 1,
        ..MuxLimits::default()
    };
    let session_id = SessionId(314);
    let stream_id = StreamId(314);
    let phase = if final_offset_known {
        ResponseRetainedFrontierPhase::FinalDrain
    } else {
        ResponseRetainedFrontierPhase::Active
    };
    let owner_key = CarrierPathKey {
        underlay: UnderlayProtocol::Tcp,
        path_id: PathId(0),
    };
    let alternate_key = CarrierPathKey {
        underlay: UnderlayProtocol::Tcp,
        path_id: PathId(1),
    };
    let (owner_commands, mut owner_receivers) = reliable_path_command_channels(8);
    let binding = ResponseStreamBinding::new(
        session_id,
        owner_key.underlay,
        owner_key.path_id,
        owner_commands,
        lane,
    );
    let (_frame_tx, frame_rx) = mpsc::channel(1);
    let path_stream = ReliablePathStream {
        stream_id,
        max_offset: u64::MAX,
        lane,
        underlay: owner_key.underlay,
        max_frame_payload_bytes: reliable_relay_buffer_len(limits),
        output: ReliablePathStreamOutput::Switchable(binding.clone()),
        frames: frame_rx.into(),
    };
    let mut send_stream =
        ReliableSendStream::new_with_initial_max_offset(stream_id, limits, u64::MAX);
    let mut sender = ServerResponseSenderService::new(session_id, stream_id);
    let mut authoritative = AuthoritativeStreamAckSnapshot::default();
    let mut recv_stream = ReliableRecvStream::new(stream_id, limits);
    let mut originals = Vec::new();

    // Use ordinary sender admission and its exact OriginalData commit, rather
    // than injecting ownership or qualification into a synthetic flight ledger.
    let original_count = if aligned_snapshot.is_some() {
        4
    } else if appended.is_some() {
        2
    } else {
        1
    };
    for index in 0..original_count {
        if appended.is_some() && index == 1 {
            age_retained_response_originals_for_test(&binding, &path_stream, &send_stream);
        }
        sender.enqueue_data_for_lane(Bytes::from(vec![0x61; quantum]), lane);
        let outstanding = send_stream.reinjection_bytes();
        let dispatch = sender
            .dispatch_next_with_data_ack_outstanding(
                &path_stream,
                &mut send_stream,
                lane,
                limits,
                outstanding,
            )
            .expect("ordinary response OriginalData must pass admission");
        assert_eq!(dispatch.lane, ReliableWorkClass::Data);
        assert_eq!(dispatch.selected_path, Some(owner_key));
        let command = try_recv_reliable_path_command(&mut owner_receivers)
            .expect("original response must reach its selected native queue");
        owner_receivers
            .release_pending_command_bytes(reliable_path_command_pending_bytes(&command));
        let ReliablePathCommand::SendFrame(Frame::StreamData {
            offset, payload, ..
        }) = command
        else {
            panic!("ordinary response must publish StreamData");
        };
        assert_eq!(offset, (index * quantum) as u64);
        assert_eq!(payload.len(), quantum);
        originals.push((offset, payload));
    }

    // Both receivers get the same bytes. Only the control publishes its
    // complete prefix before the later suffix makes ack_frames fragment.
    for index in [0, 1, 3] {
        let Some(aligned_snapshot) = aligned_snapshot else {
            break;
        };
        let (offset, payload) = &originals[index];
        recv_stream
            .receive_data(*offset, payload.clone())
            .expect("receive actual published data");
        if index == 1 && !aligned_snapshot {
            continue;
        }
        let frames = recv_stream.ack_frames();
        assert_eq!(frames.len(), if index == 3 { 2 } else { 1 });
        for frame in frames {
            let Frame::StreamAck {
                stream_id: ack_stream_id,
                scope_start,
                ranges,
            } = frame
            else {
                panic!("receiver must produce StreamAck");
            };
            assert_eq!(ack_stream_id, stream_id);
            assert!(scope_start.is_none() || index == 3);
            let ack = begin_reliable_stream_ack(&send_stream, scope_start, ranges)
                .expect("producer ACK must validate against the actual assigned extent");
            if authoritative.subsumes(&ack, &send_stream) {
                continue;
            }
            let release = send_stream
                .apply_validated_ack(&ack)
                .expect("positive response ACK releases actual retained cache bytes");
            sender.record_delivered_data(release.released_bytes);
            path_stream.release_normalized_acked_ranges(ack.ranges());
            sender.release_normalized_acked_reinjections(ack.ranges());
            update_reinjection_authoritative_ack_snapshot(&mut authoritative, &ack, &send_stream);
        }
    }

    let expected_gaps = if aligned_snapshot.is_some() {
        vec![OffsetRange {
            start: (2 * quantum) as u64,
            end: (3 * quantum) as u64,
        }]
    } else {
        vec![]
    };
    let expected_frontier = if aligned_snapshot.is_some() {
        (2 * quantum) as u64
    } else {
        0
    };
    assert_eq!(authoritative.gaps(), expected_gaps);
    assert_eq!(send_stream.data_ack_frontier(), expected_frontier);
    assert_eq!(send_stream.next_offset(), (quantum * original_count) as u64);
    let retained_bytes = quantum * if appended.is_some() { 2 } else { 1 };
    assert_eq!(send_stream.reinjection_bytes(), retained_bytes);
    assert!(sender.is_empty());
    if final_offset_known {
        sender.enqueue_final_control_frame(Frame::StreamFin {
            stream_id,
            final_offset: send_stream.next_offset(),
        });
    } else {
        assert!(
            send_stream
                .prepare_data(Bytes::from_static(b"more response data"))
                .is_ok(),
            "the active source remains writable and has not published FIN"
        );
    }
    let queued_control_bytes = sender.bytes();

    let (alternate_commands, mut alternate_receivers) = reliable_path_command_channels(8);
    assert_eq!(
        binding.attach(
            alternate_key.underlay,
            alternate_key.path_id,
            alternate_commands,
            lane,
        ),
        ResponseStreamAttachOutcome::Attached,
    );
    let range = OffsetRange {
        start: expected_frontier,
        end: expected_frontier + retained_bytes as u64,
    };
    let fresh_owner = binding
        .live_owner_uniform_frontier(range)
        .expect("the exact retained prefix has one live publication owner");
    assert_eq!(fresh_owner.range, range);
    assert_eq!(fresh_owner.owners.len(), 1);
    let owner = fresh_owner.owners[0];
    assert_eq!(owner.key, owner_key);
    assert_eq!(fresh_owner.avoid, fresh_owner.owners);
    let owner_snapshot = path_stream.response_output_snapshot(owner, lane);
    let interval = reliable_data_retransmission_interval(Some(owner_key.underlay), owner_snapshot);
    let base_limit = adaptive_reliable_relay_reinjection_bytes(owner_snapshot, lane, limits);
    let mut matured_observation = None;
    if aligned_snapshot.is_none() && appended.is_none() {
        let observed_at = Instant::now();
        let fresh = enqueue_live_response_retained_frontier_reinjection(
            &mut sender,
            &path_stream,
            &send_stream,
            base_limit,
            phase,
            limits,
            observed_at,
        );
        assert_eq!(fresh.queued, 0);
        assert!(
            fresh
                .owner_fallback_deadline
                .is_some_and(|deadline| deadline > observed_at),
            "unacknowledged fresh work must retain its owner deadline, not copy immediately"
        );
        assert_eq!(sender.bytes(), queued_control_bytes);
        matured_observation = fresh
            .owner_fallback_deadline
            .map(|deadline| deadline + Duration::from_millis(1));
    }
    if appended != Some(false) && matured_observation.is_none() {
        binding.age_original_flights_for_test(interval + Duration::from_millis(1));
    }
    // Once D exists, advance only the supplied observation time. Rewriting an
    // initialized assignment/deadline would conceal the ownership contract.
    let observed_at = matured_observation.unwrap_or_else(Instant::now);
    let aged_owner = binding
        .live_owner_uniform_frontier(range)
        .expect("aging cannot change the exact retained owner geometry");
    assert_eq!(aged_owner.range, range);
    assert_eq!(aged_owner.owners, fresh_owner.owners);
    let timing =
        reliable_data_ack_gap_timing_for_assignments(&aged_owner.owner_assignments, |identity| {
            (
                identity.key.underlay,
                path_stream.response_output_snapshot(identity, lane),
            )
        })
        .expect("retained assignments supply the actual owner fallback clock");
    if appended == Some(false) {
        assert!(
            observed_at < timing.fallback_at,
            "the newly appended suffix must remain fresh at the comparison"
        );
        let old_head = binding
            .live_owner_uniform_frontier(OffsetRange {
                start: 0,
                end: quantum as u64,
            })
            .expect("the old prefix has its own actual assignment age");
        let old_timing =
            reliable_data_ack_gap_timing_for_assignments(&old_head.owner_assignments, |identity| {
                (
                    identity.key.underlay,
                    path_stream.response_output_snapshot(identity, lane),
                )
            })
            .expect("old prefix timing");
        assert!(
            observed_at >= old_timing.fallback_at,
            "the original head must already be mature independently of the fresh suffix"
        );
    } else {
        assert!(observed_at >= timing.fallback_at);
    }
    let preview = exact_contiguous_retransmission_frames(&send_stream, range)
        .expect("the exact unacknowledged prefix remains in the send cache")
        .into_iter()
        .next()
        .expect("nonempty retained prefix");
    let (target, target_snapshot) = sender
        .reinjection_path_snapshot_for_frame(
            &path_stream,
            &send_stream,
            &preview,
            RelaySendCause::TailReinjection,
        )
        .expect("the distinct alternate has real Native/Product repair admission");
    assert_eq!(target.key, alternate_key);
    assert!(
        sender.reinjection_service_limit_for_target(
            &path_stream,
            &send_stream,
            target,
            target_snapshot,
            false,
            limits,
        ) >= retained_bytes,
        "the alternate must have real service for the whole original before testing either phase's copy quantity"
    );
    assert!(
        path_stream
            .failed_original_recovery_state()
            .uncovered_ranges
            .is_empty()
    );

    // This is the exact retained helper used by the actor for active and final
    // sources. It derives F and the owner clock itself; no snapshot is supplied.
    let outcome = enqueue_live_response_retained_frontier_reinjection(
        &mut sender,
        &path_stream,
        &send_stream,
        base_limit,
        phase,
        limits,
        observed_at,
    );
    assert_eq!(authoritative.gaps(), expected_gaps);
    assert_eq!(send_stream.data_ack_frontier(), expected_frontier);
    assert_eq!(send_stream.reinjection_bytes(), retained_bytes);
    assert_eq!(
        outcome.queued,
        expected_copy_bytes.div_ceil(quantum),
        "a mature exact retained prefix and admitted alternate must not depend on an older negative ACK horizon or EOF"
    );
    assert_eq!(outcome.service_limit, expected_copy_bytes);
    assert_eq!(sender.bytes(), queued_control_bytes + expected_copy_bytes);
    assert_eq!(
        sender.bound_reinjection_deadline().is_some(),
        final_offset_known,
        "active retains unbound full-frame dispatch; final drain keeps its bound target plan"
    );
    let mut dispatched_bytes = 0;
    while dispatched_bytes < expected_copy_bytes {
        let outstanding = send_stream.reinjection_bytes();
        let dispatch = sender
            .dispatch_next_with_data_ack_outstanding(
                &path_stream,
                &mut send_stream,
                lane,
                limits,
                outstanding,
            )
            .expect("the admitted exact retained repair must dispatch");
        assert_eq!(dispatch.lane, ReliableWorkClass::Reinjection);
        assert_eq!(dispatch.selected_path, Some(alternate_key));
        let Some(ReliablePathCommand::SendFrame(Frame::StreamData {
            offset, payload, ..
        })) = try_recv_reliable_path_command(&mut alternate_receivers)
        else {
            panic!("exact repair must reach its native target");
        };
        assert_eq!(offset, expected_frontier + dispatched_bytes as u64);
        dispatched_bytes += payload.len();
    }
    assert_eq!(dispatched_bytes, expected_copy_bytes);
    assert!(try_recv_reliable_path_command(&mut owner_receivers).is_none());

    for (offset, payload) in originals {
        recv_stream
            .receive_data(offset, payload)
            .expect("complete the receiver prefix");
    }
    for frame in recv_stream.ack_frames() {
        let Frame::StreamAck {
            scope_start,
            ranges,
            ..
        } = frame
        else {
            unreachable!()
        };
        let ack = begin_reliable_stream_ack(&send_stream, scope_start, ranges)
            .expect("final positive ACK");
        let _ = send_stream
            .apply_validated_ack(&ack)
            .expect("release all retained data");
        path_stream.release_normalized_acked_ranges(ack.ranges());
        sender.release_normalized_acked_reinjections(ack.ranges());
    }
    assert_eq!(send_stream.reinjection_bytes(), 0);
    let complete = enqueue_live_response_retained_frontier_reinjection(
        &mut sender,
        &path_stream,
        &send_stream,
        base_limit,
        phase,
        limits,
        Instant::now(),
    );
    assert_eq!(complete.queued, 0);
    assert_eq!(
        complete.owner_fallback_deadline, None,
        "no debt must leave no retained-owner wake"
    );
}

#[tokio::test]
async fn active_response_retained_frontier_survives_partial_ack_beyond_horizon() {
    response_retained_frontier_after_ack_history(
        ResponseRetainedFixtureHistory::Fragmented { aligned: false },
        false,
        64,
        TrafficClass::Latency,
        64,
    );
}

#[tokio::test]
async fn active_response_retained_frontier_aligned_snapshot_control() {
    response_retained_frontier_after_ack_history(
        ResponseRetainedFixtureHistory::Fragmented { aligned: true },
        false,
        64,
        TrafficClass::Latency,
        64,
    );
}

#[tokio::test]
async fn active_response_retained_frontier_recovers_without_any_ack() {
    response_retained_frontier_after_ack_history(
        ResponseRetainedFixtureHistory::NoAck,
        false,
        64,
        TrafficClass::Latency,
        64,
    );
}

#[tokio::test]
async fn final_response_retained_frontier_survives_partial_ack_beyond_horizon() {
    response_retained_frontier_after_ack_history(
        ResponseRetainedFixtureHistory::Fragmented { aligned: false },
        true,
        64,
        TrafficClass::Latency,
        64,
    );
}

#[tokio::test]
async fn response_retained_frontier_preserves_active_and_final_dispatch_quantities() {
    // Identical admitted original/alternate service. Only the existing active
    // versus final-drain quantity differs; neither changes retained authority.
    response_retained_frontier_after_ack_history(
        ResponseRetainedFixtureHistory::NoAck,
        false,
        65_536,
        TrafficClass::Throughput,
        65_536,
    );
    response_retained_frontier_after_ack_history(
        ResponseRetainedFixtureHistory::NoAck,
        true,
        65_536,
        TrafficClass::Throughput,
        14_600,
    );
}

#[tokio::test]
async fn active_response_retained_frontier_fresh_append_cannot_postpone_mature_head() {
    response_retained_frontier_after_ack_history(
        ResponseRetainedFixtureHistory::Appended { both_mature: false },
        false,
        64,
        TrafficClass::Latency,
        64,
    );
}

#[tokio::test]
async fn active_response_retained_frontier_both_appends_mature_control() {
    response_retained_frontier_after_ack_history(
        ResponseRetainedFixtureHistory::Appended { both_mature: true },
        false,
        64,
        TrafficClass::Latency,
        128,
    );
}

#[tokio::test]
async fn active_response_retained_frontier_preserves_multiframe_unbound_dispatch() {
    response_retained_frontier_after_ack_history(
        ResponseRetainedFixtureHistory::Appended { both_mature: true },
        false,
        32_768,
        TrafficClass::Throughput,
        65_536,
    );
}

fn with_response_retained_clock_fixture(
    check: impl FnOnce(Arc<ResponseStreamBinding>, ReliableSendStream, CarrierPathKey),
) {
    let limits = MuxLimits::default();
    let key = CarrierPathKey {
        underlay: UnderlayProtocol::Tcp,
        path_id: PathId(0),
    };
    let (commands, _receivers) = reliable_path_command_channels(8);
    let binding = ResponseStreamBinding::new(
        SessionId(315),
        key.underlay,
        key.path_id,
        commands,
        TrafficClass::Latency,
    );
    record_server_delivery_and_peer_timing(&binding, key, 40_000);
    let mut send_stream =
        ReliableSendStream::new_with_initial_max_offset(StreamId(315), limits, u64::MAX);
    let frame = send_stream
        .send_data(Bytes::from(vec![0x61; 64]))
        .expect("retain original data");
    // This existing shim invokes Product flight admission, not a native writer.
    // The separate sender fixtures above prove real Original/repair dispatch.
    binding.record_original_flight(key, &frame);
    check(binding, send_stream, key);
}

#[test]
fn response_retained_owner_deadlines_survive_rtt_growth_but_fresh_assignments_use_it() {
    with_response_retained_clock_fixture(|binding, mut send_stream, key| {
        let lane = TrafficClass::Latency;
        let head = OffsetRange { start: 0, end: 64 };
        let old = binding
            .data_ack_recovery_candidate(0)
            .expect("actual old assignment");
        let initial_interval = reliable_data_retransmission_interval(
            Some(key.underlay),
            binding.tail_reinjection_snapshot(0, lane),
        );
        let first = binding
            .observe_live_owner_retained_frontier(head, lane, Instant::now())
            .expect("fresh owner observation");
        let old_deadline = first.owner_fallback_deadline;
        assert_eq!(old_deadline, old.sent_at + initial_interval);
        assert!(first.mature_frontier.is_none());

        record_server_delivery_and_peer_timing(&binding, key, 800_000);
        let longer_interval = reliable_data_retransmission_interval(
            Some(key.underlay),
            binding.tail_reinjection_snapshot(0, lane),
        );
        assert!(
            longer_interval > initial_interval,
            "the real owner timing input must actually grow"
        );
        let changed = binding
            .observe_live_owner_retained_frontier(head, lane, Instant::now())
            .expect("same original remains live");
        assert_eq!(
            changed.owner_fallback_deadline, old_deadline,
            "a worse later R cannot renew the old obligation"
        );

        let frame = send_stream
            .send_data(Bytes::from(vec![0x62; 64]))
            .expect("append a new assignment after timing changed");
        binding.record_original_flight(key, &frame);
        let fresh = binding
            .data_ack_recovery_candidate(64)
            .expect("actual new assignment");
        let suffix = binding
            .observe_live_owner_retained_frontier(
                OffsetRange {
                    start: 64,
                    end: 128,
                },
                lane,
                Instant::now(),
            )
            .expect("fresh suffix observation");
        let suffix_deadline = suffix.owner_fallback_deadline;
        assert_eq!(
            suffix_deadline,
            fresh.sent_at + longer_interval,
            "a fresh assignment must not inherit its older sibling's shorter R"
        );
        let between = old_deadline + Duration::from_millis(1);
        assert!(between < suffix_deadline);
        let old_due = binding
            .observe_live_owner_retained_frontier(OffsetRange { start: 0, end: 128 }, lane, between)
            .expect("old head remains the wake owner");
        assert_eq!(old_due.owner_fallback_deadline, old_deadline);
        assert_eq!(
            old_due.mature_frontier.expect("old head is due").range,
            head
        );
        let both_due = binding
            .observe_live_owner_retained_frontier(
                OffsetRange { start: 0, end: 128 },
                lane,
                suffix_deadline + Duration::from_millis(1),
            )
            .expect("both assignments still live");
        assert_eq!(
            both_due
                .mature_frontier
                .expect("both old assignments are due")
                .range,
            OffsetRange { start: 0, end: 128 }
        );
    });
}

#[test]
fn response_retained_owner_ack_fragments_keep_one_assignment_deadline() {
    for observe_before_split in [false, true] {
        with_response_retained_clock_fixture(|binding, mut send_stream, key| {
            let lane = TrafficClass::Latency;
            let original_deadline = observe_before_split.then(|| {
                binding
                    .observe_live_owner_retained_frontier(
                        OffsetRange { start: 0, end: 64 },
                        lane,
                        Instant::now(),
                    )
                    .expect("observe original before split")
                    .owner_fallback_deadline
            });
            let middle = begin_reliable_stream_ack(
                &send_stream,
                Some(0),
                vec![OffsetRange { start: 16, end: 32 }],
            )
            .expect("valid middle coverage");
            send_stream
                .apply_validated_ack(&middle)
                .expect("split actual retained cache");
            binding.release_normalized_acked_ranges(middle.ranges());
            assert_eq!(send_stream.reinjection_bytes(), 48);
            let left = binding
                .observe_live_owner_retained_frontier(
                    OffsetRange { start: 0, end: 16 },
                    lane,
                    Instant::now(),
                )
                .expect("observe left retained fragment");
            let deadline = left.owner_fallback_deadline;
            if let Some(original_deadline) = original_deadline {
                assert_eq!(deadline, original_deadline);
            }
            record_server_delivery_and_peer_timing(&binding, key, 800_000);
            let right = binding
                .observe_live_owner_retained_frontier(
                    OffsetRange { start: 32, end: 64 },
                    lane,
                    Instant::now(),
                )
                .expect("observe right retained fragment after R grew");
            assert_eq!(
                right.owner_fallback_deadline, deadline,
                "ACK siblings share D even when splitting preceded the first selected-fragment observation"
            );

            let prefix = begin_reliable_stream_ack(
                &send_stream,
                Some(0),
                vec![OffsetRange { start: 0, end: 32 }],
            )
            .expect("positive prefix coverage");
            send_stream
                .apply_validated_ack(&prefix)
                .expect("release left fragment");
            binding.release_normalized_acked_ranges(prefix.ranges());
            assert_eq!(send_stream.data_ack_frontier(), 32);
            let promoted = binding
                .observe_live_owner_retained_frontier(
                    OffsetRange { start: 32, end: 64 },
                    lane,
                    deadline + Duration::from_millis(1),
                )
                .expect("remaining right fragment becomes the head");
            assert_eq!(promoted.owner_fallback_deadline, deadline);
            assert_eq!(
                promoted
                    .mature_frontier
                    .expect("inherited deadline is due")
                    .range,
                OffsetRange { start: 32, end: 64 }
            );
            let all = begin_reliable_stream_ack(
                &send_stream,
                Some(0),
                vec![OffsetRange { start: 0, end: 64 }],
            )
            .expect("complete coverage");
            send_stream
                .apply_validated_ack(&all)
                .expect("release final retained fragment");
            binding.release_normalized_acked_ranges(all.ranges());
            assert!(
                binding
                    .observe_live_owner_retained_frontier(
                        OffsetRange { start: 32, end: 64 },
                        lane,
                        deadline + Duration::from_millis(1)
                    )
                    .is_none(),
                "removed ownership must remove its wake"
            );
        });
    }
}

fn age_retained_response_originals_for_test(
    binding: &ResponseStreamBinding,
    path_stream: &ReliablePathStream,
    send_stream: &ReliableSendStream,
) {
    // Move the fixture's exact assignment epochs past their real owner
    // intervals. This is not a test of epoch-clock monotonicity.
    let frontier = binding
        .live_owner_uniform_frontier(OffsetRange {
            start: send_stream.data_ack_frontier(),
            end: send_stream.next_offset(),
        })
        .expect("retained original owner must exist before aging");
    let interval = frontier
        .owners
        .iter()
        .map(|owner| {
            reliable_data_retransmission_interval(
                Some(owner.key.underlay),
                path_stream.response_output_snapshot(*owner, path_stream.current_lane()),
            )
        })
        .max()
        .expect("at least one exact original owner");
    binding.age_original_flights_for_test(interval + Duration::from_millis(1));
}

#[test]
fn response_source_staging_uses_exact_retained_product_debt_in_every_lane() {
    let limits = MuxLimits {
        max_path_flight_bytes: 2 * 1024 * 1024,
        max_repair_bytes: 8 * 1024 * 1024,
        max_reorder_bytes: 8 * 1024 * 1024,
        max_stream_window_bytes: 8 * 1024 * 1024,
        ..MuxLimits::default()
    };
    let aggregate_product_window = 4 * 1024 * 1024;
    let retained_product_debt = aggregate_product_window - 32 * 1024;
    let queued_original_data = 16 * 1024;

    for lane in [TrafficClass::Latency, TrafficClass::Throughput] {
        assert_eq!(
            reliable_relay_response_source_staging_headroom(
                lane,
                aggregate_product_window,
                retained_product_debt,
                queued_original_data,
                None,
            ),
            16 * 1024,
            "retained exact Product O and queued OriginalData consume the same aggregate P before assignment in {lane:?}",
        );
        assert_eq!(
            reliable_relay_response_source_staging_headroom(
                lane,
                aggregate_product_window,
                0,
                queued_original_data,
                None,
            ),
            aggregate_product_window - queued_original_data,
            "MPP DataACK release must reopen source reads in {lane:?}",
        );
    }

    let mut send_stream =
        ReliableSendStream::new_with_initial_max_offset(StreamId(313), limits, u64::MAX);
    send_stream
        .send_data(Bytes::from(vec![0x44; 32 * 1024]))
        .expect("retain exact Product bytes");
    for lane in [TrafficClass::Latency, TrafficClass::Throughput] {
        assert_eq!(
            reliable_relay_current_data_ack_outstanding_bytes(lane, &send_stream, 0),
            32 * 1024,
        );
    }
    let ack = validate_stream_ack(
        None,
        vec![OffsetRange {
            start: 0,
            end: 32 * 1024,
        }],
        send_stream.next_offset(),
    )
    .expect("exact retained range ACK");
    send_stream
        .apply_validated_ack(&ack)
        .expect("DataACK releases exact retained bytes");
    for lane in [TrafficClass::Latency, TrafficClass::Throughput] {
        assert_eq!(
            reliable_relay_current_data_ack_outstanding_bytes(lane, &send_stream, 0),
            0,
        );
    }
}

#[test]
fn response_prefetch_cap_limits_only_unassigned_source_queue_bytes() {
    let lane = TrafficClass::Throughput;

    assert_eq!(
        reliable_relay_response_source_staging_headroom(lane, 100, 10, 20, None),
        70,
        "omitting the option preserves the legacy Product headroom",
    );
    for latency_sensitive_lane in [
        TrafficClass::Control,
        TrafficClass::Latency,
        TrafficClass::RealtimeDatagram,
    ] {
        assert_eq!(
            reliable_relay_response_source_staging_headroom(
                latency_sensitive_lane,
                100,
                10,
                20,
                Some(50),
            ),
            70,
            "the bulk-prefetch option does not change {latency_sensitive_lane:?} reads",
        );
    }
    assert_eq!(
        reliable_relay_response_source_staging_headroom(lane, 100, 10, 20, Some(50)),
        30,
        "the local cap reserves only the remaining Q allowance",
    );
    assert_eq!(
        reliable_relay_response_source_staging_headroom(lane, 100, 10, 50, Some(50)),
        0,
        "a full queue stops further source reads",
    );
    assert_eq!(
        reliable_relay_response_source_staging_headroom(lane, 100, 10, 60, Some(50)),
        0,
        "saturating headroom remains zero if queued bytes already exceed the cap",
    );
    assert_eq!(
        reliable_relay_response_source_staging_headroom(lane, 25, 10, 10, Some(100)),
        5,
        "the existing Product authority remains the tighter bound",
    );
    assert_eq!(
        reliable_relay_response_source_staging_headroom(lane, 100, 80, 0, Some(50)),
        20,
        "the prefetch ceiling does not cap retained Product debt I",
    );
}

#[tokio::test]
async fn tiny_response_prefetch_cap_reopens_reads_before_observing_eof() {
    let cap = 64;
    let source_bytes = Bytes::from(vec![0x6d; 160]);
    let (mut target, mut source) = tokio::io::duplex(source_bytes.len());
    target
        .write_all(&source_bytes)
        .await
        .expect("write target response bytes");
    target.shutdown().await.expect("target response EOF");

    let mut buffer = bytes::BytesMut::with_capacity(cap);
    let mut queued_original_bytes = 0;
    let mut retained_product_bytes = 0;
    let mut observed_source_bytes = bytes::BytesMut::new();
    let mut observed_eof = false;

    for _ in 0..8 {
        let read_budget = reliable_relay_response_source_staging_headroom(
            TrafficClass::Throughput,
            1024,
            retained_product_bytes,
            queued_original_bytes,
            Some(cap),
        )
        .min(cap);
        if read_budget == 0 {
            assert_eq!(queued_original_bytes, cap);
            assert!(!observed_eof);
            // Model a normal prepared-original claim: Q leaves the source
            // queue and becomes retained Product debt I without releasing P.
            retained_product_bytes += queued_original_bytes;
            queued_original_bytes = 0;
            continue;
        }

        let (read, payload) =
            read_reliable_relay_payload(&mut source, &mut buffer, read_budget, read_budget)
                .await
                .expect("bounded target response read");
        if read == 0 {
            observed_eof = true;
            break;
        }
        assert!(read <= read_budget);
        queued_original_bytes += read;
        assert!(queued_original_bytes <= cap);
        observed_source_bytes.extend_from_slice(
            payload
                .as_deref()
                .expect("positive source read returns payload"),
        );
    }

    assert!(observed_eof, "space reopened enough times to reach EOF");
    assert_eq!(observed_source_bytes.as_ref(), source_bytes.as_ref());
    assert_eq!(
        queued_original_bytes, 32,
        "EOF leaves the final staged suffix queued"
    );
    assert_eq!(retained_product_bytes, 2 * cap);
}

#[test]
fn tail_reinjection_uses_single_pto_stall_timeout() {
    let original_sent_at = Instant::now();
    let deadline = reliable_relay_tail_reinjection_deadline(original_sent_at, None, None);
    let expected =
        tokio::time::Instant::from_std(original_sent_at + transport_pto_from_snapshot(None));

    assert_eq!(deadline, expected);
}

#[test]
fn tail_reinjection_timer_is_lane_neutral_after_stall_evidence() {
    assert!(
        reliable_relay_tail_reinjection_timer_active(64, true, false),
        "a complete stalled original-transmission path suffix must use bounded alternate-output reinjection in every reliable lane"
    );
    assert!(
        reliable_relay_tail_reinjection_timer_active(64, false, true),
        "failed-original-transmission path correctness reinjection must not depend on the product lane"
    );
    assert!(
        !reliable_relay_tail_reinjection_timer_active(64, false, false),
        "an outstanding suffix without an eligible alternate must remain with its carrier"
    );
    assert!(
        !reliable_relay_tail_reinjection_timer_active(0, true, true),
        "a fully acknowledged stream must not arm the reinjection timer"
    );
}

#[tokio::test]
async fn latency_tail_reinjection_dispatches_suffix_on_distinct_reinjection_without_fin() {
    let limits = MuxLimits::default();
    let stream_id = StreamId(118);
    let original_key = CarrierPathKey {
        underlay: UnderlayProtocol::Tcp,
        path_id: PathId(0),
    };
    let reinjection_key = CarrierPathKey {
        underlay: UnderlayProtocol::Tcp,
        path_id: PathId(1),
    };
    let (original_commands, mut original_receivers) = reliable_path_command_channels(8);
    let binding = ResponseStreamBinding::new(
        SessionId(118),
        original_key.underlay,
        original_key.path_id,
        original_commands,
        TrafficClass::Latency,
    );
    let (reinjection_commands, mut reinjection_receivers) = reliable_path_command_channels(8);
    assert_eq!(
        binding.attach(
            reinjection_key.underlay,
            reinjection_key.path_id,
            reinjection_commands,
            TrafficClass::Latency,
        ),
        ResponseStreamAttachOutcome::Attached
    );
    let (_frame_tx, frame_rx) = mpsc::channel(1);
    let path_stream = ReliablePathStream {
        stream_id,
        max_offset: u64::MAX,
        lane: TrafficClass::Latency,
        underlay: original_key.underlay,
        max_frame_payload_bytes: reliable_relay_buffer_len(limits),
        output: ReliablePathStreamOutput::Switchable(binding.clone()),
        frames: frame_rx.into(),
    };
    let mut send_stream =
        ReliableSendStream::new_with_initial_max_offset(stream_id, limits, u64::MAX);
    for value in [0x41, 0x42, 0x43] {
        let frame = send_stream
            .send_data(Bytes::from(vec![value; 64]))
            .expect("seed original-transmission path response data");
        binding.record_original_flight(original_key, &frame);
    }
    let ack_ranges = [OffsetRange { start: 0, end: 128 }];
    let _ = send_stream.apply_ack(&ack_ranges);
    assert_eq!(send_stream.next_offset(), 192);
    assert_eq!(send_stream.reinjection_bytes(), 64);
    assert!(reliable_relay_tail_reinjection_timer_active(
        send_stream.reinjection_bytes(),
        true,
        false,
    ));

    let mut response_sender = ServerResponseSenderService::new_with_performance(
        SessionId(118),
        stream_id,
        MppPerformanceConfig {
            optional_reinjection_budget_percent: 5,
        },
    );
    response_sender.record_delivered_data(128);
    path_stream.release_normalized_acked_ranges(&ack_ranges);
    age_retained_response_originals_for_test(&binding, &path_stream, &send_stream);
    let outcome = enqueue_live_response_retained_frontier_reinjection(
        &mut response_sender,
        &path_stream,
        &send_stream,
        path_stream.max_frame_payload_bytes,
        ResponseRetainedFrontierPhase::Active,
        limits,
        Instant::now(),
    );
    assert_eq!(outcome.queued, 1);
    assert!(!outcome.pending);

    let data_ack_outstanding_bytes = send_stream.reinjection_bytes();
    let dispatch = response_sender
        .dispatch_next_with_data_ack_outstanding(
            &path_stream,
            &mut send_stream,
            TrafficClass::Latency,
            limits,
            data_ack_outstanding_bytes,
        )
        .expect("latency tail reinjection must dispatch on a distinct output");
    assert_eq!(dispatch.lane, ReliableWorkClass::Reinjection);
    assert_eq!(dispatch.selected_path, Some(reinjection_key));

    let reinjection_frame = match try_recv_reliable_path_command(&mut reinjection_receivers) {
        Some(ReliablePathCommand::SendFrame(frame)) => {
            assert!(matches!(
                &frame,
                Frame::StreamData {
                    offset: 128,
                    payload,
                    ..
                } if payload.len() == 64
            ));
            frame
        }
        _ => panic!("expected the nonterminal 64-byte reinjected suffix"),
    };
    assert!(try_recv_reliable_path_command(&mut original_receivers).is_none());
    let original_outputs = binding.original_flight_outputs_overlapping_frame(&reinjection_frame);
    assert_eq!(original_outputs.len(), 1);
    assert_eq!(original_outputs[0].0, original_key);
    assert!(
        binding.has_output_incarnation(original_outputs[0].0, original_outputs[0].1),
        "reinjection must preserve the exact original-output attribution",
    );
    assert!(path_stream.has_recent_reinjection_overlap(&reinjection_frame));
}

#[test]
fn sparse_authoritative_ack_reinjects_the_lowest_live_path_gap() {
    let limits = MuxLimits::default();
    let stream_id = StreamId(119);
    let original_key = CarrierPathKey {
        underlay: UnderlayProtocol::Tcp,
        path_id: PathId(0),
    };
    let reinjection_key = CarrierPathKey {
        underlay: UnderlayProtocol::Udp,
        path_id: PathId(1),
    };
    let (original_commands, _original_receivers) = reliable_path_command_channels(8);
    let binding = ResponseStreamBinding::new(
        SessionId(119),
        original_key.underlay,
        original_key.path_id,
        original_commands,
        TrafficClass::Latency,
    );
    let (reinjection_commands, _reinjection_receivers) = reliable_path_command_channels(8);
    assert_eq!(
        binding.attach(
            reinjection_key.underlay,
            reinjection_key.path_id,
            reinjection_commands.clone(),
            TrafficClass::Latency,
        ),
        ResponseStreamAttachOutcome::Attached
    );
    record_server_delivery_evidence(&binding, reinjection_key);

    let (_frame_tx, frame_rx) = mpsc::channel(1);
    let path_stream = ReliablePathStream {
        stream_id,
        max_offset: u64::MAX,
        lane: TrafficClass::Latency,
        underlay: original_key.underlay,
        max_frame_payload_bytes: reliable_relay_buffer_len(limits),
        output: ReliablePathStreamOutput::Switchable(binding.clone()),
        frames: frame_rx.into(),
    };
    let mut send_stream =
        ReliableSendStream::new_with_initial_max_offset(stream_id, limits, u64::MAX);
    for value in [0x41, 0x42, 0x43, 0x44] {
        let frame = send_stream
            .send_data(Bytes::from(vec![value; 64]))
            .expect("seed original-transmission path response data");
        binding.record_original_flight(original_key, &frame);
    }
    let ack_ranges = [
        OffsetRange { start: 0, end: 64 },
        OffsetRange {
            start: 128,
            end: 192,
        },
    ];
    let _ = send_stream.apply_ack(&ack_ranges);
    assert_eq!(stream_ack_contiguous_frontier(&ack_ranges), 64);
    assert!(stream_ack_ranges_expose_authoritative_gap(&[OffsetRange {
        start: 64,
        end: 128
    }]));
    assert_eq!(send_stream.reinjection_bytes(), 128);

    let mut response_sender = ServerResponseSenderService::new_with_performance(
        SessionId(119),
        stream_id,
        MppPerformanceConfig {
            optional_reinjection_budget_percent: 5,
        },
    );
    let outcome = enqueue_reliable_tail_reinjection(
        &mut response_sender,
        &path_stream,
        stream_id,
        &send_stream,
        &[OffsetRange {
            start: 64,
            end: 128,
        }],
        None,
        TrafficClass::Latency,
        limits,
        MppPerformanceConfig {
            optional_reinjection_budget_percent: 5,
        },
        path_stream.max_frame_payload_bytes,
        64,
    );

    assert_eq!(outcome.queued, 1);
    assert!(!outcome.pending);
    assert_eq!(response_sender.bytes(), 64);
}

#[tokio::test]
async fn sparse_ack_failed_original_reinjection_starts_at_lowest_hole() {
    let limits = MuxLimits::default();
    let stream_id = StreamId(120);
    let original_key = CarrierPathKey {
        underlay: UnderlayProtocol::Tcp,
        path_id: PathId(0),
    };
    let reinjection_key = CarrierPathKey {
        underlay: UnderlayProtocol::Tcp,
        path_id: PathId(1),
    };
    let (original_commands, _original_receivers) = reliable_path_command_channels(8);
    let binding = ResponseStreamBinding::new(
        SessionId(120),
        original_key.underlay,
        original_key.path_id,
        original_commands.clone(),
        TrafficClass::Latency,
    );
    let (reinjection_commands, mut reinjection_receivers) = reliable_path_command_channels(8);
    assert_eq!(
        binding.attach(
            reinjection_key.underlay,
            reinjection_key.path_id,
            reinjection_commands,
            TrafficClass::Latency,
        ),
        ResponseStreamAttachOutcome::Attached
    );
    let (_frame_tx, frame_rx) = mpsc::channel(1);
    let path_stream = ReliablePathStream {
        stream_id,
        max_offset: u64::MAX,
        lane: TrafficClass::Latency,
        underlay: original_key.underlay,
        max_frame_payload_bytes: reliable_relay_buffer_len(limits),
        output: ReliablePathStreamOutput::Switchable(binding.clone()),
        frames: frame_rx.into(),
    };
    let mut send_stream =
        ReliableSendStream::new_with_initial_max_offset(stream_id, limits, u64::MAX);
    for value in [0x51, 0x52, 0x53, 0x54] {
        let frame = send_stream
            .send_data(Bytes::from(vec![value; 64]))
            .expect("seed failed-original-transmission path response data");
        binding.record_original_flight(original_key, &frame);
    }
    let ack_ranges = [
        OffsetRange { start: 0, end: 64 },
        OffsetRange {
            start: 128,
            end: 192,
        },
    ];
    let _ = send_stream.apply_ack(&ack_ranges);
    binding.release_normalized_acked_ranges(&ack_ranges);
    binding.detach(original_key, &original_commands);

    let mut response_sender = ServerResponseSenderService::new_with_performance(
        SessionId(120),
        stream_id,
        MppPerformanceConfig {
            optional_reinjection_budget_percent: 5,
        },
    );
    let outcome = enqueue_reliable_tail_reinjection(
        &mut response_sender,
        &path_stream,
        stream_id,
        &send_stream,
        &[OffsetRange {
            start: 64,
            end: 128,
        }],
        None,
        TrafficClass::Latency,
        limits,
        MppPerformanceConfig {
            optional_reinjection_budget_percent: 5,
        },
        path_stream.max_frame_payload_bytes,
        64,
    );
    assert!(outcome.queued > 0);
    let data_ack_outstanding_bytes = send_stream.reinjection_bytes();
    let dispatch = response_sender
        .dispatch_next_with_data_ack_outstanding(
            &path_stream,
            &mut send_stream,
            TrafficClass::Latency,
            limits,
            data_ack_outstanding_bytes,
        )
        .expect("dispatch lowest failed-original-transmission path hole");
    assert_eq!(dispatch.selected_path, Some(reinjection_key));
    assert!(matches!(
        try_recv_reliable_path_command(&mut reinjection_receivers),
        Some(ReliablePathCommand::SendFrame(Frame::StreamData {
            offset: 64,
            payload,
            ..
        })) if payload.len() == 64
    ));
}

#[test]
fn tail_reinjection_repeats_after_one_recovery_interval_without_progress() {
    let original_sent_at = Instant::now();
    let last_reinjection = original_sent_at + transport_pto_from_snapshot(None);
    let deadline =
        reliable_relay_tail_reinjection_deadline(original_sent_at, Some(last_reinjection), None);
    let expected =
        tokio::time::Instant::from_std(last_reinjection + transport_pto_from_snapshot(None));

    assert_eq!(deadline, expected);
}

#[test]
fn tail_reinjection_deadline_does_not_move_with_metrics_for_the_same_gap() {
    let original_sent_at = Instant::now();
    let fast_snapshot = PathSnapshot::new(PathId(1), UnderlayProtocol::Tcp, 20.0, 1.0);
    let slow_snapshot = PathSnapshot::new(PathId(1), UnderlayProtocol::Tcp, 800.0, 1.0);
    let mut timer = ReliableRelayTailReinjectionTimer::default();

    let candidate = tail_recovery_candidate(0, original_sent_at);
    let armed = timer.observe(
        Some(candidate),
        original_sent_at,
        Some(fast_snapshot),
        false,
    );
    let refreshed = timer.observe(
        Some(candidate),
        original_sent_at,
        Some(slow_snapshot),
        false,
    );

    assert_eq!(refreshed, armed);
}

#[test]
fn data_ack_recovery_deadline_shortens_but_does_not_postpone_tail_timer() {
    let original_sent_at = Instant::now();
    let slow_snapshot = PathSnapshot::new(PathId(1), UnderlayProtocol::Tcp, 800.0, 1.0);
    let mut timer = ReliableRelayTailReinjectionTimer::default();
    let candidate = tail_recovery_candidate(0, original_sent_at);

    let generic_deadline = timer.observe(
        Some(candidate),
        original_sent_at,
        Some(slow_snapshot),
        false,
    );
    let recovery_deadline = original_sent_at + Duration::from_millis(200);
    assert!(tokio::time::Instant::from_std(recovery_deadline) < generic_deadline);

    timer.arm_recovery_deadline(candidate, recovery_deadline);
    assert_eq!(
        timer.observe(
            Some(candidate),
            original_sent_at,
            Some(slow_snapshot),
            false,
        ),
        tokio::time::Instant::from_std(recovery_deadline)
    );

    timer.arm_recovery_deadline(candidate, original_sent_at + Duration::from_millis(300));
    assert_eq!(
        timer.observe(
            Some(candidate),
            original_sent_at,
            Some(slow_snapshot),
            false,
        ),
        tokio::time::Instant::from_std(recovery_deadline)
    );
}

#[test]
fn tail_reinjection_timer_clears_without_an_authoritative_candidate() {
    let sent_at = Instant::now();
    let mut timer = ReliableRelayTailReinjectionTimer::default();
    let _ = timer.observe(
        Some(tail_recovery_candidate(0, sent_at)),
        sent_at,
        None,
        false,
    );
    assert!(timer.candidate.is_some());
    assert!(timer.deadline.is_some());

    let _ = timer.observe(None, sent_at, None, false);

    assert_eq!(timer.candidate, None);
    assert_eq!(timer.deadline, None);
    assert_eq!(timer.last_attempt_at, None);
}

#[test]
fn tail_reinjection_candidate_uses_the_latest_flight_or_data_ack_progress_time() {
    let first_original_sent_at = Instant::now();
    let first_snapshot = PathSnapshot::new(PathId(1), UnderlayProtocol::Tcp, 20.0, 1.0);
    let next_snapshot = PathSnapshot::new(PathId(1), UnderlayProtocol::Tcp, 800.0, 1.0);
    let mut timer = ReliableRelayTailReinjectionTimer::default();
    let first_deadline = timer.observe(
        Some(tail_recovery_candidate(0, first_original_sent_at)),
        first_original_sent_at,
        Some(first_snapshot),
        false,
    );

    let next_original_sent_at = first_original_sent_at + Duration::from_secs(1);
    let next_candidate = tail_recovery_candidate(64, next_original_sent_at);
    let progress_deadline = timer.observe(
        Some(next_candidate),
        next_original_sent_at,
        Some(next_snapshot),
        false,
    );
    assert!(progress_deadline > first_deadline);

    let attempted_at = next_original_sent_at + Duration::from_secs(1);
    timer.record_attempt_at(attempted_at);
    let attempt_deadline = timer.observe(
        Some(next_candidate),
        next_original_sent_at,
        Some(first_snapshot),
        false,
    );
    assert_eq!(
        attempt_deadline,
        reliable_relay_tail_reinjection_deadline(
            next_original_sent_at,
            Some(attempted_at),
            Some(first_snapshot),
        )
    );
}

#[test]
fn new_original_flight_does_not_inherit_pre_send_data_ack_stall_time() {
    let data_ack_progress_at = Instant::now();
    let original_sent_at = data_ack_progress_at + Duration::from_millis(250);
    let mut timer = ReliableRelayTailReinjectionTimer::default();
    let deadline = timer.observe(
        Some(tail_recovery_candidate(0, original_sent_at)),
        data_ack_progress_at,
        None,
        false,
    );

    assert_eq!(
        deadline,
        tokio::time::Instant::from_std(original_sent_at + transport_pto_from_snapshot(None)),
        "recovery time begins when the blocking range exists, not when the stream last had no data",
    );
}

#[test]
fn untracked_data_ack_progress_rearms_live_path_recovery_for_an_old_original_flight() {
    let original_sent_at = Instant::now() - Duration::from_secs(2);
    let data_ack_progress_at = Instant::now();
    let mut timer = ReliableRelayTailReinjectionTimer::default();
    let deadline = timer.observe(
        Some(tail_recovery_candidate(64, original_sent_at)),
        data_ack_progress_at,
        None,
        false,
    );

    assert_eq!(
        deadline,
        tokio::time::Instant::from_std(data_ack_progress_at + transport_pto_from_snapshot(None)),
        "live-path Data ACK progress starts a new connection-level recovery interval"
    );
}

#[test]
fn proof_exact_completion_deadline_prevents_slow_progress_from_postponing_old_frontier() {
    let now = Instant::now();
    let original_sent_at = now - Duration::from_secs(2);
    let owner = PathSnapshot::new(PathId(0), UnderlayProtocol::Tcp, 100.0, 2_000_000.0);
    let candidate = tracked_tail_recovery_candidate(64, original_sent_at, UnderlayProtocol::Tcp);

    let legacy_deadline = reliable_relay_tail_reinjection_deadline(now, None, Some(owner));
    assert!(legacy_deadline > tokio::time::Instant::from_std(now));

    let measured_alternate_completion = Duration::from_millis(55);
    let exact_deadline = reliable_data_ack_recovery_deadline(
        Some(original_sent_at),
        Some(UnderlayProtocol::Tcp),
        Some(owner),
        Some(measured_alternate_completion),
    )
    .expect("measured alternate beats native owner recovery");
    assert!(
        exact_deadline < now,
        "the newly exposed range is already overdue"
    );

    let mut exact = ReliableRelayTailReinjectionTimer::default();
    let preserved = exact.observe(Some(candidate), now, Some(owner), false);
    println!(
        "old-frontier sent_age_ms={} legacy_due_in_ms={} exact_due_age_ms={} completion_rescue_due=true",
        now.saturating_duration_since(original_sent_at).as_millis(),
        legacy_deadline
            .saturating_duration_since(tokio::time::Instant::from_std(now))
            .as_millis(),
        now.saturating_duration_since(exact_deadline).as_millis(),
    );
    assert_eq!(preserved, tokio::time::Instant::from_std(exact_deadline));
    assert!(preserved <= tokio::time::Instant::from_std(now));
}

#[test]
fn tracked_old_frontier_assignments_keep_exact_age_across_multiple_progress_events() {
    let now = Instant::now();
    let owner = PathSnapshot::new(PathId(0), UnderlayProtocol::Tcp, 100.0, 2_000_000.0);
    let recovery = reliable_relay_tail_reinjection_delay(Some(owner));
    let assignments = [
        (0_u64, now - Duration::from_secs(3)),
        (64_u64, now - Duration::from_secs(2)),
        (128_u64, now - Duration::from_secs(1)),
    ];

    for (index, (start, sent_at)) in assignments.into_iter().enumerate() {
        let progress_at = now + Duration::from_millis((index as u64 + 1) * 10);
        let mut timer = ReliableRelayTailReinjectionTimer::default();
        let deadline = timer.observe(
            Some(tracked_tail_recovery_candidate(
                start,
                sent_at,
                UnderlayProtocol::Tcp,
            )),
            progress_at,
            Some(owner),
            false,
        );
        assert_eq!(
            deadline,
            tokio::time::Instant::from_std(sent_at + recovery),
            "frontier movement must not rewrite the next tracked flight's assignment epoch",
        );
        assert!(deadline <= tokio::time::Instant::from_std(progress_at));
    }
}

#[test]
fn tracked_fresh_frontier_and_untracked_fallback_do_not_fire_early() {
    let now = Instant::now();
    let owner = PathSnapshot::new(PathId(0), UnderlayProtocol::Tcp, 100.0, 2_000_000.0);
    let recovery = reliable_relay_tail_reinjection_delay(Some(owner));

    let mut tracked = ReliableRelayTailReinjectionTimer::default();
    let tracked_deadline = tracked.observe(
        Some(tracked_tail_recovery_candidate(
            0,
            now,
            UnderlayProtocol::Tcp,
        )),
        now + Duration::from_millis(10),
        Some(owner),
        false,
    );
    assert_eq!(
        tracked_deadline,
        tokio::time::Instant::from_std(now + recovery),
    );
    assert!(tracked_deadline > tokio::time::Instant::from_std(now));

    let progress_at = now + Duration::from_millis(50);
    let mut untracked = ReliableRelayTailReinjectionTimer::default();
    let untracked_deadline = untracked.observe(
        Some(ReliableRelayTailRecoveryCandidate::Untracked {
            start: 0,
            end: 64,
            sent_at: now,
        }),
        progress_at,
        Some(owner),
        false,
    );
    assert_eq!(
        untracked_deadline,
        tokio::time::Instant::from_std(progress_at + recovery),
        "unknown assignment ownership retains the conservative progress bound",
    );

    let mut failed_owner = ReliableRelayTailReinjectionTimer::default();
    let failed_deadline = failed_owner.observe(
        Some(tracked_tail_recovery_candidate(
            0,
            now - Duration::from_secs(1),
            UnderlayProtocol::Tcp,
        )),
        progress_at,
        Some(owner),
        true,
    );
    assert_eq!(
        failed_deadline,
        tokio::time::Instant::from_std(progress_at),
        "confirmed owner failure retains the existing immediate failover clock",
    );
}

#[test]
fn tracked_frontier_repair_is_paced_across_candidate_changes_without_duplicate_burst() {
    let now = Instant::now();
    let owner = PathSnapshot::new(PathId(0), UnderlayProtocol::Tcp, 100.0, 2_000_000.0);
    let recovery = reliable_relay_tail_reinjection_delay(Some(owner));
    let mut timer = ReliableRelayTailReinjectionTimer::default();

    let first =
        tracked_tail_recovery_candidate(0, now - Duration::from_secs(2), UnderlayProtocol::Tcp);
    assert!(
        timer.observe(Some(first), now, Some(owner), false) <= tokio::time::Instant::from_std(now)
    );
    timer.record_attempt_at(now);

    let next =
        tracked_tail_recovery_candidate(64, now - Duration::from_secs(1), UnderlayProtocol::Tcp);
    let next_progress_at = now + Duration::from_millis(10);
    let next_deadline = timer.observe(Some(next), next_progress_at, Some(owner), false);
    assert_eq!(
        next_deadline,
        tokio::time::Instant::from_std(next_progress_at + recovery),
        "after one repair, frontier progress starts a full quiet interval before the next repair",
    );
    let same_deadline = timer.observe(Some(next), next_progress_at, Some(owner), false);
    assert_eq!(same_deadline, next_deadline);
}

#[test]
fn actor_flight_ledger_preserves_first_age_then_paces_next_frontier_from_ack_progress() {
    let limits = MuxLimits::default();
    let stream_id = StreamId(123);
    let original_key = CarrierPathKey {
        underlay: UnderlayProtocol::Tcp,
        path_id: PathId(0),
    };
    let (commands, _receivers) = reliable_path_command_channels(8);
    let binding = ResponseStreamBinding::new(
        SessionId(123),
        original_key.underlay,
        original_key.path_id,
        commands,
        TrafficClass::Throughput,
    );
    let (_frame_tx, frame_rx) = mpsc::channel(1);
    let path_stream = ReliablePathStream {
        stream_id,
        max_offset: u64::MAX,
        lane: TrafficClass::Throughput,
        underlay: original_key.underlay,
        max_frame_payload_bytes: reliable_relay_buffer_len(limits),
        output: ReliablePathStreamOutput::Switchable(binding.clone()),
        frames: frame_rx.into(),
    };
    let mut send_stream =
        ReliableSendStream::new_with_initial_max_offset(stream_id, limits, u64::MAX);
    for value in [0x51, 0x52] {
        let frame = send_stream
            .send_data(Bytes::from(vec![value; 64]))
            .expect("seed tracked OriginalData flight");
        binding.record_original_flight(original_key, &frame);
    }

    let first = path_stream
        .data_ack_recovery_candidate(0)
        .expect("first tracked flight is reachable from the actor ledger");
    assert_eq!((first.start, first.end), (0, 64));
    let recovery = reliable_relay_tail_reinjection_delay(None);
    let first_observed_at = first.sent_at + Duration::from_secs(2);
    let mut timer = ReliableRelayTailReinjectionTimer::default();
    assert_eq!(
        timer.observe(
            Some(ReliableRelayTailRecoveryCandidate::Tracked(first)),
            first_observed_at,
            None,
            false,
        ),
        tokio::time::Instant::from_std(first.sent_at + recovery),
        "the first tracked repair inherits the immutable ledger assignment age",
    );
    timer.record_attempt_at(first_observed_at);

    let acknowledged = [OffsetRange { start: 0, end: 64 }];
    let _ = send_stream.apply_ack(&acknowledged);
    path_stream.release_normalized_acked_ranges(&acknowledged);
    let next_frontier = send_stream.data_ack_frontier();
    assert_eq!(next_frontier, 64);
    let next = path_stream
        .data_ack_recovery_candidate(next_frontier)
        .expect("ACK progress exposes the next tracked ledger flight");
    assert_eq!((next.start, next.end), (64, 128));
    let ack_progress_at = first_observed_at + Duration::from_millis(10);
    timer.arm_recovery_deadline(
        ReliableRelayTailRecoveryCandidate::Tracked(next),
        next.sent_at + recovery,
    );
    assert_eq!(
        timer.observe(
            Some(ReliableRelayTailRecoveryCandidate::Tracked(next)),
            ack_progress_at,
            None,
            false,
        ),
        tokio::time::Instant::from_std(ack_progress_at + recovery),
        "after a repair, the newly exposed frontier waits one quiet interval after Data ACK progress",
    );
}

#[test]
fn failed_original_retry_keeps_pacing_across_ack_progress() {
    let original_sent_at = Instant::now() - Duration::from_secs(2);
    let attempted_at = Instant::now();
    let mut timer = ReliableRelayTailReinjectionTimer::default();
    let first = tracked_tail_recovery_candidate(0, original_sent_at, UnderlayProtocol::Tcp);
    let _ = timer.observe(Some(first), original_sent_at, None, true);
    timer.record_attempt_at(attempted_at);

    let next = tracked_tail_recovery_candidate(64, original_sent_at, UnderlayProtocol::Tcp);
    timer.arm_recovery_deadline(next, original_sent_at + transport_pto_from_snapshot(None));
    let deadline = timer.observe(Some(next), attempted_at, None, true);

    assert_eq!(
        deadline,
        tokio::time::Instant::from_std(attempted_at + transport_pto_from_snapshot(None)),
        "ACK progress on a failed carrier must not trigger an unpaced retry cascade"
    );
}

#[test]
fn empty_tail_reinjection_scan_retries_after_one_recovery_interval() {
    let sent_at = Instant::now();
    let mut timer = ReliableRelayTailReinjectionTimer::default();
    let candidate = tail_recovery_candidate(0, sent_at);
    let _ = timer.observe(Some(candidate), sent_at, None, false);

    let scan_started_at = Instant::now();
    timer.record_scan();
    let retry_deadline = timer.observe(Some(candidate), sent_at, None, false);

    assert!(
        retry_deadline
            >= tokio::time::Instant::from_std(
                scan_started_at + reliable_relay_tail_reinjection_delay(None),
            ),
        "an empty scan remains time-wakeable when carrier capacity changes without a model update",
    );
}

#[test]
fn live_tail_reinjection_timer_uses_blocking_original_snapshot() {
    let limits = MuxLimits::default();
    let stream_id = StreamId(110);
    let original_key = CarrierPathKey {
        underlay: UnderlayProtocol::Tcp,
        path_id: PathId(1),
    };
    let fast_alternate = CarrierPathKey {
        underlay: UnderlayProtocol::Udp,
        path_id: PathId(0),
    };
    let (original_commands, _original_receivers) = reliable_path_command_channels(8);
    let binding = ResponseStreamBinding::new(
        SessionId(110),
        original_key.underlay,
        original_key.path_id,
        original_commands,
        TrafficClass::Throughput,
    );
    let (alternate_commands, _alternate_receivers) = reliable_path_command_channels(8);
    assert_eq!(
        binding.attach(
            fast_alternate.underlay,
            fast_alternate.path_id,
            alternate_commands,
            TrafficClass::Throughput,
        ),
        ResponseStreamAttachOutcome::Attached
    );

    let slow_original_metrics = PathMetrics {
        path_id: original_key.path_id,
        underlay: original_key.underlay,
        direction: PathMetricDirection::ServerToClient,
        metric_epoch: metric_epoch_now(),
        metric_age_us: 0,
        rate_valid_for_us: 10_000_000,
        rate_observed: true,
        srtt_us: 500_000,
        rttvar_us: 60_000,
        jitter_us: 60_000,
        delivery_rate_bps: 80_000_000,
        pacing_rate_bps: 80_000_000,
        pacing_rate_observed: true,
        loss_ppm: 0,
        ecn_ppm: 0,
        loss_observed: false,
        ecn_observed: false,
        bytes_in_flight_observed: false,
        queue_observed: false,
        bytes_in_flight: 0,
        queue_bytes: 0,
        inflight_limit_bytes: 0,
        inflight_hi_bytes: 0,
        confidence_ppm: 1_000_000,
        app_limited: false,
        has_ack_derived_data_sample: true,
        data_sample_count: 1,
        data_sample_bytes: 65_536,
        approximate_metrics: 0,
    };
    let fast_alternate_metrics = PathMetrics {
        path_id: fast_alternate.path_id,
        underlay: fast_alternate.underlay,
        srtt_us: 25_000,
        rttvar_us: 2_000,
        jitter_us: 2_000,
        delivery_rate_bps: 200_000_000,
        pacing_rate_bps: 200_000_000,
        ..slow_original_metrics
    };
    binding.update_path_metrics(
        original_key,
        slow_original_metrics,
        ServerPathMetricsSource::LocalSender,
    );
    binding.update_path_metrics(
        fast_alternate,
        fast_alternate_metrics,
        ServerPathMetricsSource::LocalSender,
    );

    let (_frame_tx, frame_rx) = mpsc::channel(1);
    let path_stream = ReliablePathStream {
        stream_id,
        max_offset: u64::MAX,
        lane: TrafficClass::Throughput,
        underlay: original_key.underlay,
        max_frame_payload_bytes: reliable_relay_buffer_len(limits),
        output: ReliablePathStreamOutput::Switchable(binding.clone()),
        frames: frame_rx.into(),
    };
    let original_frame = Frame::StreamData {
        stream_id,
        offset: 1024,
        payload: Bytes::from(vec![0x55; 65_536]),
    };
    binding.record_original_flight(original_key, &original_frame);

    let snapshot = path_stream
        .tail_reinjection_snapshot(1024, TrafficClass::Throughput, 65_536)
        .expect("blocking original-transmission path path is still attached");

    assert_eq!(snapshot.id, original_key.path_id);
    assert_eq!(snapshot.underlay, original_key.underlay);
    assert!(
        transport_pto_from_snapshot(Some(snapshot))
            > transport_pto_from_snapshot(
                path_stream.send_path_snapshot(TrafficClass::Throughput, 65_536)
            ),
        "tail reinjection timing must follow the blocking OriginalData path, not the fastest attached alternate"
    );
}

#[test]
fn failed_original_tail_reinjection_is_immediate_after_original_path_detaches() {
    let limits = MuxLimits::default();
    let stream_id = StreamId(111);
    let original_key = CarrierPathKey {
        underlay: UnderlayProtocol::Tcp,
        path_id: PathId(0),
    };
    let failover_key = CarrierPathKey {
        underlay: UnderlayProtocol::Tcp,
        path_id: PathId(1),
    };
    let (original_commands, _original_receivers) = reliable_path_command_channels(8);
    let binding = ResponseStreamBinding::new(
        SessionId(111),
        original_key.underlay,
        original_key.path_id,
        original_commands.clone(),
        TrafficClass::Throughput,
    );
    let (failover_commands, _failover_receivers) = reliable_path_command_channels(8);
    assert_eq!(
        binding.attach(
            failover_key.underlay,
            failover_key.path_id,
            failover_commands,
            TrafficClass::Throughput,
        ),
        ResponseStreamAttachOutcome::Attached
    );
    let (_frame_tx, frame_rx) = mpsc::channel(1);
    let path_stream = ReliablePathStream {
        stream_id,
        max_offset: u64::MAX,
        lane: TrafficClass::Throughput,
        underlay: failover_key.underlay,
        max_frame_payload_bytes: reliable_relay_buffer_len(limits),
        output: ReliablePathStreamOutput::Switchable(binding.clone()),
        frames: frame_rx.into(),
    };
    let mut send_stream =
        ReliableSendStream::new_with_initial_max_offset(stream_id, limits, u64::MAX);
    let frame = send_stream
        .prepare_data(Bytes::from(vec![0x51; 4096]))
        .expect("prepare original-transmission path data");
    send_stream
        .commit_prepared_data(&frame)
        .expect("commit original-transmission path data");
    binding.record_original_flight(original_key, &frame);
    binding.detach(original_key, &original_commands);
    let ack_ranges = [OffsetRange {
        start: 0,
        end: 1024,
    }];
    let _ = send_stream.apply_ack(&ack_ranges);

    let original_sent_at = Instant::now();
    let generic_deadline = reliable_relay_tail_reinjection_deadline(original_sent_at, None, None);
    let failover_deadline = reliable_relay_effective_tail_reinjection_deadline(
        original_sent_at,
        None,
        None,
        reliable_failed_original_tail_reinjection_ready(
            &path_stream.failed_original_recovery_state(),
            &send_stream,
        ),
    );

    assert_eq!(
        failover_deadline,
        tokio::time::Instant::from_std(original_sent_at),
        "detached-original-transmission path tail reinjection should not wait a generic PTO before failing over"
    );
    assert!(
        failover_deadline < generic_deadline,
        "failed-original-transmission path reinjection timing must be faster than live-original-transmission path tail reinjection"
    );
}

#[test]
fn failed_original_tail_reinjection_retry_uses_single_pto_not_persistent_backoff() {
    let original_sent_at = Instant::now();
    let last_reinjection = original_sent_at + Duration::from_millis(1);
    let slow_stale_original = PathSnapshot::new(PathId(9), UnderlayProtocol::Tcp, 20.0, 1.0);

    let deadline = reliable_relay_effective_tail_reinjection_deadline(
        original_sent_at,
        Some(last_reinjection),
        Some(slow_stale_original),
        true,
    );
    let expected =
        tokio::time::Instant::from_std(last_reinjection + transport_pto_from_snapshot(None));

    assert_eq!(
        deadline, expected,
        "failed-original-transmission path reinjection may fire immediately once, then retries one bounded reinjection quantum per PTO; persistent backoff is for live original-transmission path congestion recovery, not detached-original-transmission path failover"
    );
}

#[test]
fn live_tail_reinjection_is_one_product_quantum_for_every_underlay() {
    let limits = MuxLimits::default();
    for underlay in [UnderlayProtocol::Tcp, UnderlayProtocol::Udp] {
        let path = PathSnapshot::new(PathId(3), underlay, 180.0, 500_000_000.0);
        let base =
            adaptive_reliable_relay_reinjection_bytes(Some(path), TrafficClass::Throughput, limits);
        assert_eq!(
            reliable_critical_tail_reinjection_limit_bytes(base, limits.max_repair_bytes, limits,),
            base,
            "live-tail recovery must not synthesize a transport-sized flight above native recovery",
        );
    }
}

#[test]
fn generic_tail_stall_reinjection_requires_a_structural_recovery_cause() {
    let limits = MuxLimits::default();
    let stream_id = StreamId(98);
    let base_limit = MAX_RELIABLE_SERVICE_QUANTUM_BYTES.min(reliable_relay_buffer_len(limits));
    let reinjection_debt = base_limit.saturating_mul(8);
    let mut response_sender = ServerResponseSenderService::new_with_performance(
        SessionId(98),
        stream_id,
        MppPerformanceConfig {
            optional_reinjection_budget_percent: 1,
        },
    );
    let (commands, _receivers) = reliable_path_command_channels(8);
    let (_frame_tx, frame_rx) = mpsc::channel(1);
    let path_stream = ReliablePathStream {
        stream_id,
        max_offset: u64::MAX,
        lane: TrafficClass::Throughput,
        underlay: UnderlayProtocol::Tcp,
        max_frame_payload_bytes: reliable_relay_buffer_len(limits),
        output: ReliablePathStreamOutput::fixed(UnderlayProtocol::Tcp, PathId(0), commands, limits),
        frames: frame_rx.into(),
    };
    let mut send_stream =
        ReliableSendStream::new_with_initial_max_offset(stream_id, limits, u64::MAX);
    send_stream
        .send_data(Bytes::from(vec![0x32; reinjection_debt]))
        .expect("original-transmission path data");
    let ack_frontier = base_limit as u64;

    let outcome = enqueue_reliable_tail_reinjection(
        &mut response_sender,
        &path_stream,
        stream_id,
        &send_stream,
        &[],
        None,
        TrafficClass::Throughput,
        limits,
        MppPerformanceConfig {
            optional_reinjection_budget_percent: 1,
        },
        path_stream.max_frame_payload_bytes,
        ack_frontier,
    );

    assert_eq!(
        outcome.queued, 0,
        "the generic failure/negative-ACK helper cannot supply retained-owner authority"
    );
    assert!(!outcome.pending);
    assert!(
        !outcome.has_reinjection_attempt(),
        "an empty scan must wait for carrier-state change without rewriting the recovery clock"
    );
}

#[test]
fn failed_original_tail_reinjection_uses_remaining_output_after_persistent_stall() {
    let limits = MuxLimits::default();
    let stream_id = StreamId(99);
    let original_key = CarrierPathKey {
        underlay: UnderlayProtocol::Tcp,
        path_id: PathId(0),
    };
    let failover_key = CarrierPathKey {
        underlay: UnderlayProtocol::Tcp,
        path_id: PathId(1),
    };
    let (original_commands, _original_receivers) = reliable_path_command_channels(8);
    let binding = ResponseStreamBinding::new(
        SessionId(99),
        original_key.underlay,
        original_key.path_id,
        original_commands.clone(),
        TrafficClass::Throughput,
    );
    let (failover_commands, _failover_receivers) = reliable_path_command_channels(8);
    assert_eq!(
        binding.attach(
            failover_key.underlay,
            failover_key.path_id,
            failover_commands,
            TrafficClass::Throughput,
        ),
        ResponseStreamAttachOutcome::Attached
    );
    let (_frame_tx, frame_rx) = mpsc::channel(1);
    let path_stream = ReliablePathStream {
        stream_id,
        max_offset: u64::MAX,
        lane: TrafficClass::Throughput,
        underlay: failover_key.underlay,
        max_frame_payload_bytes: reliable_relay_buffer_len(limits),
        output: ReliablePathStreamOutput::Switchable(binding.clone()),
        frames: frame_rx.into(),
    };
    let mut send_stream =
        ReliableSendStream::new_with_initial_max_offset(stream_id, limits, u64::MAX);
    let frame = send_stream
        .prepare_data(Bytes::from(vec![0x42; 4096]))
        .expect("prepare original-transmission path data");
    send_stream
        .commit_prepared_data(&frame)
        .expect("commit original-transmission path data");
    binding.record_original_flight(original_key, &frame);
    binding.detach(original_key, &original_commands);
    let ack_ranges = [OffsetRange {
        start: 0,
        end: 1024,
    }];
    let _ = send_stream.apply_ack(&ack_ranges);

    let mut response_sender = ServerResponseSenderService::new_with_performance(
        SessionId(99),
        stream_id,
        MppPerformanceConfig {
            optional_reinjection_budget_percent: 5,
        },
    );
    response_sender.record_delivered_data(1024);

    let outcome = enqueue_reliable_tail_reinjection(
        &mut response_sender,
        &path_stream,
        stream_id,
        &send_stream,
        &[],
        None,
        TrafficClass::Throughput,
        limits,
        MppPerformanceConfig {
            optional_reinjection_budget_percent: 5,
        },
        path_stream.max_frame_payload_bytes,
        1024,
    );

    assert_eq!(
        outcome.queued, 1,
        "a detached original-transmission path path turns a persistent contiguous tail into failover reinjection on the remaining output"
    );
    assert!(!outcome.pending);
}

#[test]
fn failed_original_tail_reinjection_queues_one_bounded_target_flight() {
    let limits = MuxLimits::default();
    let stream_id = StreamId(121);
    let original_key = CarrierPathKey {
        underlay: UnderlayProtocol::Tcp,
        path_id: PathId(0),
    };
    let failover_key = CarrierPathKey {
        underlay: UnderlayProtocol::Tcp,
        path_id: PathId(1),
    };
    let (original_commands, _original_receivers) = reliable_path_command_channels(8);
    let binding = ResponseStreamBinding::new(
        SessionId(121),
        original_key.underlay,
        original_key.path_id,
        original_commands.clone(),
        TrafficClass::Throughput,
    );
    let (failover_commands, _failover_receivers) = reliable_path_command_channels(8);
    assert_eq!(
        binding.attach(
            failover_key.underlay,
            failover_key.path_id,
            failover_commands,
            TrafficClass::Throughput,
        ),
        ResponseStreamAttachOutcome::Attached
    );
    let (_frame_tx, frame_rx) = mpsc::channel(1);
    let path_stream = ReliablePathStream {
        stream_id,
        max_offset: u64::MAX,
        lane: TrafficClass::Throughput,
        underlay: failover_key.underlay,
        max_frame_payload_bytes: reliable_relay_buffer_len(limits),
        output: ReliablePathStreamOutput::Switchable(binding.clone()),
        frames: frame_rx.into(),
    };
    let mut send_stream =
        ReliableSendStream::new_with_initial_max_offset(stream_id, limits, u64::MAX);
    let unresolved_payload_len = reliable_relay_buffer_len(limits);
    assert!(
        unresolved_payload_len > MAX_RELIABLE_SERVICE_QUANTUM_BYTES,
        "fixture requires one valid relay quantum larger than the 64 KiB service quantum",
    );
    let mut remaining = unresolved_payload_len;
    while remaining > 0 {
        let chunk = remaining.min(reliable_relay_buffer_len(limits));
        let frame = send_stream
            .prepare_data(Bytes::from(vec![0x52; chunk]))
            .expect("prepare original-transmission path data");
        send_stream
            .commit_prepared_data(&frame)
            .expect("commit original-transmission path data");
        binding.record_original_flight(original_key, &frame);
        remaining = remaining.saturating_sub(chunk);
    }
    binding.detach(original_key, &original_commands);
    let ack_ranges = [OffsetRange {
        start: 0,
        end: 1024,
    }];
    let _ = send_stream.apply_ack(&ack_ranges);

    let mut response_sender = ServerResponseSenderService::new_with_performance(
        SessionId(121),
        stream_id,
        MppPerformanceConfig {
            optional_reinjection_budget_percent: 5,
        },
    );
    response_sender.record_delivered_data(1024);

    let outcome = enqueue_reliable_tail_reinjection(
        &mut response_sender,
        &path_stream,
        stream_id,
        &send_stream,
        &[],
        None,
        TrafficClass::Throughput,
        limits,
        MppPerformanceConfig {
            optional_reinjection_budget_percent: 5,
        },
        path_stream.max_frame_payload_bytes,
        1024,
    );

    assert_eq!(outcome.queued, 1);
    assert!(
        response_sender.bytes() > MAX_RELIABLE_SERVICE_QUANTUM_BYTES,
        "path failure recovery must not serialize a modeled target flight into 64 KiB PTO steps"
    );
    assert!(
        response_sender.bytes() <= limits.max_path_flight_bytes.min(limits.max_repair_bytes),
        "failed-path reinjection remains bounded by the configured product flight envelope"
    );
}

#[test]
fn unknown_original_tail_reinjection_uses_remaining_output_after_persistent_stall() {
    let limits = MuxLimits::default();
    let stream_id = StreamId(119);
    let original_key = CarrierPathKey {
        underlay: UnderlayProtocol::Tcp,
        path_id: PathId(0),
    };
    let failover_key = CarrierPathKey {
        underlay: UnderlayProtocol::Tcp,
        path_id: PathId(1),
    };
    let (original_commands, _original_receivers) = reliable_path_command_channels(8);
    let binding = ResponseStreamBinding::new(
        SessionId(119),
        original_key.underlay,
        original_key.path_id,
        original_commands.clone(),
        TrafficClass::Throughput,
    );
    let (failover_commands, _failover_receivers) = reliable_path_command_channels(8);
    assert_eq!(
        binding.attach(
            failover_key.underlay,
            failover_key.path_id,
            failover_commands,
            TrafficClass::Throughput,
        ),
        ResponseStreamAttachOutcome::Attached
    );
    binding.detach(original_key, &original_commands);

    let (_frame_tx, frame_rx) = mpsc::channel(1);
    let path_stream = ReliablePathStream {
        stream_id,
        max_offset: u64::MAX,
        lane: TrafficClass::Throughput,
        underlay: failover_key.underlay,
        max_frame_payload_bytes: reliable_relay_buffer_len(limits),
        output: ReliablePathStreamOutput::Switchable(binding.clone()),
        frames: frame_rx.into(),
    };
    let mut send_stream =
        ReliableSendStream::new_with_initial_max_offset(stream_id, limits, u64::MAX);
    let frame = send_stream
        .prepare_data(Bytes::from(vec![0x43; 4096]))
        .expect("prepare original-transmission path data");
    send_stream
        .commit_prepared_data(&frame)
        .expect("commit original-transmission path data");
    // A positive prefix alone cannot prove the assigned tail missing. Anchor
    // the actual omission with a later receipt; the old test wrapper silently
    // substituted next_offset for a receiver-proven horizon.
    let ack = validate_stream_ack(
        Some(0),
        vec![
            OffsetRange {
                start: 0,
                end: 1024,
            },
            OffsetRange {
                start: 4095,
                end: 4096,
            },
        ],
        send_stream.next_offset(),
    )
    .expect("independently scoped unknown-owner gap");
    send_stream.apply_validated_ack(&ack).unwrap();
    let mut evidence = AuthoritativeStreamAckSnapshot::default();
    update_reinjection_authoritative_ack_snapshot(&mut evidence, &ack, &send_stream);
    assert_eq!(
        evidence.gaps(),
        &[OffsetRange {
            start: 1024,
            end: 4095
        }]
    );

    let mut response_sender = ServerResponseSenderService::new_with_performance(
        SessionId(119),
        stream_id,
        MppPerformanceConfig {
            optional_reinjection_budget_percent: 5,
        },
    );
    response_sender.record_delivered_data(1025);

    let outcome = enqueue_reliable_tail_reinjection(
        &mut response_sender,
        &path_stream,
        stream_id,
        &send_stream,
        evidence.gaps(),
        None,
        TrafficClass::Throughput,
        limits,
        MppPerformanceConfig {
            optional_reinjection_budget_percent: 5,
        },
        path_stream.max_frame_payload_bytes,
        1024,
    );

    assert_eq!(
        outcome.queued, 1,
        "when retained original-transmission path bytes have no live original-transmission path and no path-flight record, persistent tail reinjection must still use a live survivor instead of deadlocking"
    );
    assert!(!outcome.pending);
}

#[tokio::test]
async fn unknown_original_tail_reinjection_dispatches_as_path_failure_reinjection() {
    let limits = MuxLimits::default();
    let stream_id = StreamId(120);
    let original_key = CarrierPathKey {
        underlay: UnderlayProtocol::Tcp,
        path_id: PathId(0),
    };
    let failover_key = CarrierPathKey {
        underlay: UnderlayProtocol::Tcp,
        path_id: PathId(1),
    };
    let (original_commands, _original_receivers) = reliable_path_command_channels(8);
    let binding = ResponseStreamBinding::new(
        SessionId(120),
        original_key.underlay,
        original_key.path_id,
        original_commands.clone(),
        TrafficClass::Throughput,
    );
    let (failover_commands, mut failover_receivers) = reliable_path_command_channels(8);
    assert_eq!(
        binding.attach(
            failover_key.underlay,
            failover_key.path_id,
            failover_commands,
            TrafficClass::Throughput,
        ),
        ResponseStreamAttachOutcome::Attached
    );
    binding.detach(original_key, &original_commands);

    let (_frame_tx, frame_rx) = mpsc::channel(1);
    let path_stream = ReliablePathStream {
        stream_id,
        max_offset: u64::MAX,
        lane: TrafficClass::Throughput,
        underlay: failover_key.underlay,
        max_frame_payload_bytes: reliable_relay_buffer_len(limits),
        output: ReliablePathStreamOutput::Switchable(binding),
        frames: frame_rx.into(),
    };
    let mut send_stream =
        ReliableSendStream::new_with_initial_max_offset(stream_id, limits, u64::MAX);
    let frame = send_stream
        .prepare_data(Bytes::from(vec![0x43; 4096]))
        .expect("prepare original-transmission path data");
    send_stream
        .commit_prepared_data(&frame)
        .expect("commit original-transmission path data");
    let ack = validate_stream_ack(
        Some(0),
        vec![
            OffsetRange {
                start: 0,
                end: 1024,
            },
            OffsetRange {
                start: 4095,
                end: 4096,
            },
        ],
        send_stream.next_offset(),
    )
    .expect("receiver-proven gap, not an invented assignment horizon");
    send_stream.apply_validated_ack(&ack).unwrap();
    let mut evidence = AuthoritativeStreamAckSnapshot::default();
    update_reinjection_authoritative_ack_snapshot(&mut evidence, &ack, &send_stream);
    assert_eq!(
        evidence.gaps(),
        &[OffsetRange {
            start: 1024,
            end: 4095
        }]
    );

    let mut response_sender = ServerResponseSenderService::new_with_performance(
        SessionId(120),
        stream_id,
        MppPerformanceConfig {
            optional_reinjection_budget_percent: 5,
        },
    );
    response_sender.record_delivered_data(1025);

    let outcome = enqueue_reliable_tail_reinjection(
        &mut response_sender,
        &path_stream,
        stream_id,
        &send_stream,
        evidence.gaps(),
        None,
        TrafficClass::Throughput,
        limits,
        MppPerformanceConfig {
            optional_reinjection_budget_percent: 5,
        },
        path_stream.max_frame_payload_bytes,
        1024,
    );
    assert_eq!(outcome.queued, 1);

    let data_ack_outstanding_bytes = send_stream.reinjection_bytes();
    let dispatch = response_sender
        .dispatch_next_with_data_ack_outstanding(
            &path_stream,
            &mut send_stream,
            TrafficClass::Throughput,
            limits,
            data_ack_outstanding_bytes,
        )
        .expect(
            "unknown-original-transmission path tail reinjection must be failover-dispatchable",
        );

    assert_eq!(dispatch.lane, ReliableWorkClass::Reinjection);
    assert_eq!(dispatch.selected_path, Some(failover_key));
    assert!(matches!(
        try_recv_reliable_path_command(&mut failover_receivers),
        Some(ReliablePathCommand::SendFrame(Frame::StreamData { .. }))
    ));
}

#[test]
fn generic_live_original_without_data_ack_waits_for_authoritative_gap() {
    let limits = MuxLimits::default();
    let stream_id = StreamId(121);
    let original_key = CarrierPathKey {
        underlay: UnderlayProtocol::Tcp,
        path_id: PathId(0),
    };
    let reinjection_key = CarrierPathKey {
        underlay: UnderlayProtocol::Tcp,
        path_id: PathId(1),
    };
    let (original_commands, _original_receivers) = reliable_path_command_channels(8);
    let binding = ResponseStreamBinding::new(
        SessionId(121),
        original_key.underlay,
        original_key.path_id,
        original_commands,
        TrafficClass::Throughput,
    );
    let (reinjection_commands, _reinjection_receivers) = reliable_path_command_channels(8);
    assert_eq!(
        binding.attach(
            reinjection_key.underlay,
            reinjection_key.path_id,
            reinjection_commands.clone(),
            TrafficClass::Throughput,
        ),
        ResponseStreamAttachOutcome::Attached
    );
    let (_frame_tx, frame_rx) = mpsc::channel(1);
    let path_stream = ReliablePathStream {
        stream_id,
        max_offset: u64::MAX,
        lane: TrafficClass::Throughput,
        underlay: reinjection_key.underlay,
        max_frame_payload_bytes: reliable_relay_buffer_len(limits),
        output: ReliablePathStreamOutput::Switchable(binding.clone()),
        frames: frame_rx.into(),
    };
    let mut send_stream =
        ReliableSendStream::new_with_initial_max_offset(stream_id, limits, u64::MAX);
    let frame = send_stream
        .prepare_data(Bytes::from(vec![0x48; 4096]))
        .expect("prepare original-transmission path data");
    send_stream
        .commit_prepared_data(&frame)
        .expect("commit original-transmission path data");
    binding.record_original_flight(original_key, &frame);

    let mut response_sender = ServerResponseSenderService::new_with_performance(
        SessionId(121),
        stream_id,
        MppPerformanceConfig {
            optional_reinjection_budget_percent: 5,
        },
    );
    let outcome = enqueue_reliable_tail_reinjection(
        &mut response_sender,
        &path_stream,
        stream_id,
        &send_stream,
        &[],
        None,
        TrafficClass::Throughput,
        limits,
        MppPerformanceConfig {
            optional_reinjection_budget_percent: 5,
        },
        path_stream.max_frame_payload_bytes,
        0,
    );

    assert_eq!(
        outcome.queued, 0,
        "no ACK is not negative omission or failed-owner authority; the actor's distinct retained-owner helper handles mature live work"
    );
    assert!(!outcome.pending);
}

#[test]
fn generic_live_original_without_data_ack_does_not_probe_prefix() {
    let limits = MuxLimits::default();
    let stream_id = StreamId(122);
    let original_key = CarrierPathKey {
        underlay: UnderlayProtocol::Tcp,
        path_id: PathId(0),
    };
    let reinjection_key = CarrierPathKey {
        underlay: UnderlayProtocol::Tcp,
        path_id: PathId(1),
    };
    let (original_commands, _original_receivers) = reliable_path_command_channels(8);
    let binding = ResponseStreamBinding::new(
        SessionId(122),
        original_key.underlay,
        original_key.path_id,
        original_commands,
        TrafficClass::Throughput,
    );
    let (reinjection_commands, _reinjection_receivers) = reliable_path_command_channels(8);
    assert_eq!(
        binding.attach(
            reinjection_key.underlay,
            reinjection_key.path_id,
            reinjection_commands,
            TrafficClass::Throughput,
        ),
        ResponseStreamAttachOutcome::Attached
    );

    let (_frame_tx, frame_rx) = mpsc::channel(1);
    let path_stream = ReliablePathStream {
        stream_id,
        max_offset: u64::MAX,
        lane: TrafficClass::Throughput,
        underlay: reinjection_key.underlay,
        max_frame_payload_bytes: reliable_relay_buffer_len(limits),
        output: ReliablePathStreamOutput::Switchable(binding.clone()),
        frames: frame_rx.into(),
    };
    let mut send_stream =
        ReliableSendStream::new_with_initial_max_offset(stream_id, limits, u64::MAX);
    let total = reliable_relay_buffer_len(limits).saturating_mul(4);
    let mut remaining = total;
    while remaining > 0 {
        let chunk = remaining.min(reliable_relay_buffer_len(limits));
        let frame = send_stream
            .prepare_data(Bytes::from(vec![0x48; chunk]))
            .expect("prepare original-transmission path data");
        send_stream
            .commit_prepared_data(&frame)
            .expect("commit original-transmission path data");
        binding.record_original_flight(original_key, &frame);
        remaining = remaining.saturating_sub(chunk);
    }

    let mut response_sender = ServerResponseSenderService::new_with_performance(
        SessionId(122),
        stream_id,
        MppPerformanceConfig {
            optional_reinjection_budget_percent: 5,
        },
    );
    let outcome = enqueue_reliable_tail_reinjection(
        &mut response_sender,
        &path_stream,
        stream_id,
        &send_stream,
        &[],
        None,
        TrafficClass::Throughput,
        limits,
        MppPerformanceConfig {
            optional_reinjection_budget_percent: 5,
        },
        path_stream.max_frame_payload_bytes,
        0,
    );

    assert_eq!(
        outcome.queued, 0,
        "the generic negative-ACK helper cannot invent omission from retained no-ACK work"
    );
    assert!(!outcome.pending);
    assert_eq!(response_sender.bytes(), 0);
}

#[test]
fn unknown_original_tail_reinjection_without_ack_frontier_waits() {
    let limits = MuxLimits::default();
    let stream_id = StreamId(120);
    let original_key = CarrierPathKey {
        underlay: UnderlayProtocol::Tcp,
        path_id: PathId(0),
    };
    let failover_key = CarrierPathKey {
        underlay: UnderlayProtocol::Tcp,
        path_id: PathId(1),
    };
    let (original_commands, _original_receivers) = reliable_path_command_channels(8);
    let binding = ResponseStreamBinding::new(
        SessionId(120),
        original_key.underlay,
        original_key.path_id,
        original_commands.clone(),
        TrafficClass::Throughput,
    );
    let (failover_commands, _failover_receivers) = reliable_path_command_channels(8);
    assert_eq!(
        binding.attach(
            failover_key.underlay,
            failover_key.path_id,
            failover_commands,
            TrafficClass::Throughput,
        ),
        ResponseStreamAttachOutcome::Attached
    );
    binding.detach(original_key, &original_commands);

    let (_frame_tx, frame_rx) = mpsc::channel(1);
    let path_stream = ReliablePathStream {
        stream_id,
        max_offset: u64::MAX,
        lane: TrafficClass::Throughput,
        underlay: failover_key.underlay,
        max_frame_payload_bytes: reliable_relay_buffer_len(limits),
        output: ReliablePathStreamOutput::Switchable(binding),
        frames: frame_rx.into(),
    };
    let mut send_stream =
        ReliableSendStream::new_with_initial_max_offset(stream_id, limits, u64::MAX);
    let frame = send_stream
        .prepare_data(Bytes::from(vec![0x44; 4096]))
        .expect("prepare original-transmission path data");
    send_stream
        .commit_prepared_data(&frame)
        .expect("commit original-transmission path data");

    let mut response_sender = ServerResponseSenderService::new_with_performance(
        SessionId(120),
        stream_id,
        MppPerformanceConfig {
            optional_reinjection_budget_percent: 5,
        },
    );

    let outcome = enqueue_reliable_tail_reinjection(
        &mut response_sender,
        &path_stream,
        stream_id,
        &send_stream,
        &[],
        None,
        TrafficClass::Throughput,
        limits,
        MppPerformanceConfig {
            optional_reinjection_budget_percent: 5,
        },
        path_stream.max_frame_payload_bytes,
        0,
    );

    assert_eq!(
        outcome.queued, 0,
        "unknown-original-transmission path reinjection needs an ACK frontier; without one it can duplicate the entire startup tail and inflate overhead"
    );
    assert!(!outcome.pending);
}

#[test]
fn failed_original_tail_reinjection_does_not_duplicate_queued_reinjection_range() {
    let limits = MuxLimits::default();
    let stream_id = StreamId(109);
    let original_key = CarrierPathKey {
        underlay: UnderlayProtocol::Tcp,
        path_id: PathId(0),
    };
    let failover_key = CarrierPathKey {
        underlay: UnderlayProtocol::Tcp,
        path_id: PathId(1),
    };
    let (original_commands, _original_receivers) = reliable_path_command_channels(8);
    let binding = ResponseStreamBinding::new(
        SessionId(109),
        original_key.underlay,
        original_key.path_id,
        original_commands.clone(),
        TrafficClass::Throughput,
    );
    let (failover_commands, _failover_receivers) = reliable_path_command_channels(8);
    assert_eq!(
        binding.attach(
            failover_key.underlay,
            failover_key.path_id,
            failover_commands,
            TrafficClass::Throughput,
        ),
        ResponseStreamAttachOutcome::Attached
    );

    let (_frame_tx, frame_rx) = mpsc::channel(1);
    let path_stream = ReliablePathStream {
        stream_id,
        max_offset: u64::MAX,
        lane: TrafficClass::Throughput,
        underlay: failover_key.underlay,
        max_frame_payload_bytes: reliable_relay_buffer_len(limits),
        output: ReliablePathStreamOutput::Switchable(binding.clone()),
        frames: frame_rx.into(),
    };
    let mut send_stream =
        ReliableSendStream::new_with_initial_max_offset(stream_id, limits, u64::MAX);
    let frame = send_stream
        .prepare_data(Bytes::from(vec![0x43; 4096]))
        .expect("prepare original-transmission path data");
    send_stream
        .commit_prepared_data(&frame)
        .expect("commit original-transmission path data");
    binding.record_original_flight(original_key, &frame);
    binding.detach(original_key, &original_commands);
    let ack_ranges = [OffsetRange {
        start: 0,
        end: 1024,
    }];
    let _ = send_stream.apply_ack(&ack_ranges);

    let mut response_sender = ServerResponseSenderService::new_with_performance(
        SessionId(109),
        stream_id,
        MppPerformanceConfig {
            optional_reinjection_budget_percent: 5,
        },
    );
    response_sender.record_delivered_data(1024);
    let performance = MppPerformanceConfig {
        optional_reinjection_budget_percent: 5,
    };

    let first = enqueue_reliable_tail_reinjection(
        &mut response_sender,
        &path_stream,
        stream_id,
        &send_stream,
        &[],
        None,
        TrafficClass::Throughput,
        limits,
        performance,
        path_stream.max_frame_payload_bytes,
        1024,
    );
    let queued_bytes_after_first = response_sender.bytes();
    let second = enqueue_reliable_tail_reinjection(
        &mut response_sender,
        &path_stream,
        stream_id,
        &send_stream,
        &[],
        None,
        TrafficClass::Throughput,
        limits,
        performance,
        path_stream.max_frame_payload_bytes,
        1024,
    );

    assert_eq!(first.queued, 1);
    assert!(!first.pending);
    assert_eq!(
        second.queued, 0,
        "tail reinjection must not enqueue the same ReinjectedData range while it is already queued"
    );
    assert!(
        second.pending,
        "already queued ReinjectedData should count as a pending reinjection attempt so the tail timer backs off"
    );
    assert_eq!(response_sender.bytes(), queued_bytes_after_first);
}

#[test]
fn failed_original_tail_scan_skips_an_overlapped_range_but_repairs_a_later_range() {
    let limits = MuxLimits::default();
    let stream_id = StreamId(229);
    let failed_key = CarrierPathKey {
        underlay: UnderlayProtocol::Tcp,
        path_id: PathId(0),
    };
    let surviving_key = CarrierPathKey {
        underlay: UnderlayProtocol::Udp,
        path_id: PathId(1),
    };
    let (failed_commands, _failed_receivers) = reliable_path_command_channels(8);
    let binding = ResponseStreamBinding::new(
        SessionId(229),
        failed_key.underlay,
        failed_key.path_id,
        failed_commands.clone(),
        TrafficClass::Throughput,
    );
    let (surviving_commands, _surviving_receivers) = reliable_path_command_channels(8);
    assert_eq!(
        binding.attach(
            surviving_key.underlay,
            surviving_key.path_id,
            surviving_commands,
            TrafficClass::Throughput,
        ),
        ResponseStreamAttachOutcome::Attached,
    );
    let (_frame_tx, frame_rx) = mpsc::channel(1);
    let path_stream = ReliablePathStream {
        stream_id,
        max_offset: u64::MAX,
        lane: TrafficClass::Throughput,
        underlay: surviving_key.underlay,
        max_frame_payload_bytes: reliable_relay_buffer_len(limits),
        output: ReliablePathStreamOutput::Switchable(binding.clone()),
        frames: frame_rx.into(),
    };
    let mut send_stream =
        ReliableSendStream::new_with_initial_max_offset(stream_id, limits, u64::MAX);
    let first = send_stream
        .prepare_data(Bytes::from(vec![0x41; 64]))
        .expect("prepare first failed range");
    send_stream
        .commit_prepared_data(&first)
        .expect("commit first failed range");
    let middle = send_stream
        .prepare_data(Bytes::from(vec![0x42; 64]))
        .expect("prepare surviving range");
    send_stream
        .commit_prepared_data(&middle)
        .expect("commit surviving range");
    let later = send_stream
        .prepare_data(Bytes::from(vec![0x43; 64]))
        .expect("prepare later failed range");
    send_stream
        .commit_prepared_data(&later)
        .expect("commit later failed range");
    binding.record_original_flight(failed_key, &first);
    binding.record_original_flight(surviving_key, &middle);
    binding.record_original_flight(failed_key, &later);
    binding.detach(failed_key, &failed_commands);

    let mut response_sender = ServerResponseSenderService::new(SessionId(229), stream_id);
    response_sender.enqueue_critical_reinjection_frame_with_cause(
        first,
        RelaySendCause::PathFailureReinjection,
    );
    let queued_before = response_sender.bytes();
    let outcome = enqueue_reliable_tail_reinjection(
        &mut response_sender,
        &path_stream,
        stream_id,
        &send_stream,
        &[],
        None,
        TrafficClass::Throughput,
        limits,
        MppPerformanceConfig::default(),
        path_stream.max_frame_payload_bytes,
        0,
    );

    assert_eq!(outcome.queued, 1);
    assert!(outcome.pending);
    assert_eq!(
        response_sender.bytes(),
        queued_before + 64,
        "an overlap in the first failed range cannot suppress disjoint later failed-owner repair",
    );
}

#[test]
fn tail_reinjection_defers_live_inflight_reinjection_to_the_accepted_copy_wake() {
    let limits = MuxLimits::default();
    let stream_id = StreamId(127);
    let original_key = CarrierPathKey {
        underlay: UnderlayProtocol::Tcp,
        path_id: PathId(0),
    };
    let reinjection_key = CarrierPathKey {
        underlay: UnderlayProtocol::Tcp,
        path_id: PathId(1),
    };
    let (original_commands, _original_receivers) = reliable_path_command_channels(8);
    let binding = ResponseStreamBinding::new(
        SessionId(127),
        original_key.underlay,
        original_key.path_id,
        original_commands,
        TrafficClass::Throughput,
    );
    let (reinjection_commands, _reinjection_receivers) = reliable_path_command_channels(8);
    assert_eq!(
        binding.attach(
            reinjection_key.underlay,
            reinjection_key.path_id,
            reinjection_commands,
            TrafficClass::Throughput,
        ),
        ResponseStreamAttachOutcome::Attached
    );

    let (_frame_tx, frame_rx) = mpsc::channel(1);
    let path_stream = ReliablePathStream {
        stream_id,
        max_offset: u64::MAX,
        lane: TrafficClass::Throughput,
        underlay: original_key.underlay,
        max_frame_payload_bytes: reliable_relay_buffer_len(limits),
        output: ReliablePathStreamOutput::Switchable(binding.clone()),
        frames: frame_rx.into(),
    };
    let mut send_stream =
        ReliableSendStream::new_with_initial_max_offset(stream_id, limits, u64::MAX);
    let frame = send_stream
        .prepare_data(Bytes::from(vec![0x49; 4096]))
        .expect("prepare original-transmission path data");
    send_stream
        .commit_prepared_data(&frame)
        .expect("commit original-transmission path data");
    binding.record_original_flight(original_key, &frame);
    let ack_ranges = [OffsetRange {
        start: 0,
        end: 1024,
    }];
    let _ = send_stream.apply_ack(&ack_ranges);
    let inflight_reinjection = send_stream
        .retransmission_frames_after_ack_frontier(&ack_ranges, 1024)
        .into_iter()
        .next()
        .expect("expected frontier reinjection frame");
    binding.record_reinjected_flight(reinjection_key, &inflight_reinjection);

    let mut response_sender = ServerResponseSenderService::new_with_performance(
        SessionId(127),
        stream_id,
        MppPerformanceConfig {
            optional_reinjection_budget_percent: 5,
        },
    );
    response_sender.record_delivered_data(1024);

    path_stream.release_normalized_acked_ranges(&ack_ranges);
    age_retained_response_originals_for_test(&binding, &path_stream, &send_stream);
    let outcome = enqueue_live_response_retained_frontier_reinjection(
        &mut response_sender,
        &path_stream,
        &send_stream,
        path_stream.max_frame_payload_bytes,
        ResponseRetainedFrontierPhase::Active,
        limits,
        Instant::now(),
    );

    assert_eq!(
        outcome.queued, 0,
        "live in-flight ReinjectedData for the same range must not be stacked"
    );
    assert!(
        !outcome.pending,
        "the generic tail timer must not claim ownership of an accepted-copy wait"
    );
    assert!(
        binding
            .earliest_reinjection_suppression_deadline()
            .is_some(),
        "the immutable accepted-copy wake owns reevaluation of this live repair",
    );
    assert_eq!(response_sender.bytes(), 0);
}

#[test]
fn persistent_tail_reinjection_defers_a_live_copy_to_its_accepted_copy_wake() {
    let limits = MuxLimits::default();
    let stream_id = StreamId(105);
    let original_key = CarrierPathKey {
        underlay: UnderlayProtocol::Tcp,
        path_id: PathId(0),
    };
    let reinjection_key = CarrierPathKey {
        underlay: UnderlayProtocol::Tcp,
        path_id: PathId(1),
    };
    let (original_commands, _original_receivers) = reliable_path_command_channels(8);
    let binding = ResponseStreamBinding::new(
        SessionId(105),
        original_key.underlay,
        original_key.path_id,
        original_commands,
        TrafficClass::Throughput,
    );
    let (reinjection_commands, _reinjection_receivers) = reliable_path_command_channels(8);
    assert_eq!(
        binding.attach(
            reinjection_key.underlay,
            reinjection_key.path_id,
            reinjection_commands,
            TrafficClass::Throughput,
        ),
        ResponseStreamAttachOutcome::Attached
    );

    let (_frame_tx, frame_rx) = mpsc::channel(1);
    let path_stream = ReliablePathStream {
        stream_id,
        max_offset: u64::MAX,
        lane: TrafficClass::Throughput,
        underlay: original_key.underlay,
        max_frame_payload_bytes: reliable_relay_buffer_len(limits),
        output: ReliablePathStreamOutput::Switchable(binding.clone()),
        frames: frame_rx.into(),
    };
    let mut send_stream =
        ReliableSendStream::new_with_initial_max_offset(stream_id, limits, u64::MAX);
    let frame = send_stream
        .prepare_data(Bytes::from(vec![0x48; 4096]))
        .expect("prepare original-transmission path data");
    send_stream
        .commit_prepared_data(&frame)
        .expect("commit original-transmission path data");
    binding.record_original_flight(original_key, &frame);
    binding.record_reinjected_flight(reinjection_key, &frame);
    let ack_ranges = [OffsetRange {
        start: 0,
        end: 1024,
    }];
    let _ = send_stream.apply_ack(&ack_ranges);

    let mut response_sender = ServerResponseSenderService::new_with_performance(
        SessionId(105),
        stream_id,
        MppPerformanceConfig {
            optional_reinjection_budget_percent: 5,
        },
    );
    response_sender.record_delivered_data(1024);

    path_stream.release_normalized_acked_ranges(&ack_ranges);
    age_retained_response_originals_for_test(&binding, &path_stream, &send_stream);
    let outcome = enqueue_live_response_retained_frontier_reinjection(
        &mut response_sender,
        &path_stream,
        &send_stream,
        path_stream.max_frame_payload_bytes,
        ResponseRetainedFrontierPhase::Active,
        limits,
        Instant::now(),
    );

    assert_eq!(
        outcome.queued, 0,
        "persistent tail reinjection must not stack another copy while a live ReinjectedData flight already covers the frontier range"
    );
    assert!(
        !outcome.pending,
        "the generic persistent-tail timer must not claim an accepted-copy wait"
    );
    assert!(
        binding
            .earliest_reinjection_suppression_deadline()
            .is_some(),
        "the immutable accepted-copy wake owns reevaluation of this live repair",
    );
    assert_eq!(response_sender.bytes(), 0);
}

#[test]
fn stale_live_reinjection_flight_allows_terminal_tail_retry_on_a_distinct_output() {
    let limits = MuxLimits::default();
    let stream_id = StreamId(106);
    let original_key = CarrierPathKey {
        underlay: UnderlayProtocol::Tcp,
        path_id: PathId(0),
    };
    let reinjection_key = CarrierPathKey {
        underlay: UnderlayProtocol::Tcp,
        path_id: PathId(1),
    };
    let retry_key = CarrierPathKey {
        underlay: UnderlayProtocol::Tcp,
        path_id: PathId(2),
    };
    let (original_commands, _original_receivers) = reliable_path_command_channels(8);
    let binding = ResponseStreamBinding::new(
        SessionId(106),
        original_key.underlay,
        original_key.path_id,
        original_commands,
        TrafficClass::Throughput,
    );
    let (reinjection_commands, _reinjection_receivers) = reliable_path_command_channels(8);
    assert_eq!(
        binding.attach(
            reinjection_key.underlay,
            reinjection_key.path_id,
            reinjection_commands,
            TrafficClass::Throughput,
        ),
        ResponseStreamAttachOutcome::Attached
    );
    let (retry_commands, _retry_receivers) = reliable_path_command_channels(8);
    assert_eq!(
        binding.attach(
            retry_key.underlay,
            retry_key.path_id,
            retry_commands,
            TrafficClass::Throughput,
        ),
        ResponseStreamAttachOutcome::Attached
    );

    let (_frame_tx, frame_rx) = mpsc::channel(1);
    let path_stream = ReliablePathStream {
        stream_id,
        max_offset: u64::MAX,
        lane: TrafficClass::Throughput,
        underlay: original_key.underlay,
        max_frame_payload_bytes: reliable_relay_buffer_len(limits),
        output: ReliablePathStreamOutput::Switchable(binding.clone()),
        frames: frame_rx.into(),
    };
    let mut send_stream =
        ReliableSendStream::new_with_initial_max_offset(stream_id, limits, u64::MAX);
    let frame = send_stream
        .prepare_data(Bytes::from(vec![0x4a; 4096]))
        .expect("prepare original-transmission path data");
    send_stream
        .commit_prepared_data(&frame)
        .expect("commit original-transmission path data");
    binding.record_original_flight(original_key, &frame);
    let ack_ranges = [OffsetRange {
        start: 0,
        end: 1024,
    }];
    let _ = send_stream.apply_ack(&ack_ranges);
    let inflight_reinjection = send_stream
        .retransmission_frames_after_ack_frontier(&ack_ranges, 1024)
        .into_iter()
        .next()
        .expect("expected frontier reinjection frame");
    binding.record_reinjected_flight(reinjection_key, &inflight_reinjection);
    binding.age_reinjected_flights_for_test(
        reliable_relay_tail_reinjection_delay(None).saturating_add(Duration::from_millis(1)),
    );

    let mut response_sender = ServerResponseSenderService::new_with_performance(
        SessionId(106),
        stream_id,
        MppPerformanceConfig {
            optional_reinjection_budget_percent: 5,
        },
    );
    response_sender.record_delivered_data(1024);

    path_stream.release_normalized_acked_ranges(&ack_ranges);
    age_retained_response_originals_for_test(&binding, &path_stream, &send_stream);
    let outcome = enqueue_live_response_retained_frontier_reinjection(
        &mut response_sender,
        &path_stream,
        &send_stream,
        path_stream.max_frame_payload_bytes,
        ResponseRetainedFrontierPhase::Active,
        limits,
        Instant::now(),
    );

    assert_eq!(
        outcome.queued, 1,
        "expired native suppression may recover on a distinct exact output without minting same-target K"
    );
    assert!(
        !outcome.pending,
        "stale ReinjectedData should be retried instead of keeping the tail timer backed off"
    );
    assert!(response_sender.bytes() > 0);
}

#[tokio::test]
async fn live_tail_reinjection_uses_repair_headroom_before_new_data() {
    let limits = MuxLimits::default();
    let stream_id = StreamId(127);
    let original_key = CarrierPathKey {
        underlay: UnderlayProtocol::Tcp,
        path_id: PathId(0),
    };
    let reinjection_key = CarrierPathKey {
        underlay: UnderlayProtocol::Tcp,
        path_id: PathId(1),
    };
    let (original_commands, _original_receivers) = reliable_path_command_channels(8);
    let binding = ResponseStreamBinding::new(
        SessionId(127),
        original_key.underlay,
        original_key.path_id,
        original_commands,
        TrafficClass::Throughput,
    );
    let (reinjection_commands, mut reinjection_receivers) = reliable_path_command_channels(1);
    let reinjection_commands_for_fill = reinjection_commands.clone();
    assert_eq!(
        binding.attach(
            reinjection_key.underlay,
            reinjection_key.path_id,
            reinjection_commands,
            TrafficClass::Throughput,
        ),
        ResponseStreamAttachOutcome::Attached
    );
    binding.mark_output_path_proven_for_test(original_key);
    binding.mark_output_path_proven_for_test(reinjection_key);
    reinjection_commands_for_fill
        .try_enqueue_admitted_frame(
            Frame::StreamData {
                stream_id,
                offset: 4096,
                payload: Bytes::from_static(b"queued"),
            },
            TrafficClass::Throughput,
        )
        .expect("test setup fills alternate data queue");

    let (_frame_tx, frame_rx) = mpsc::channel(1);
    let path_stream = ReliablePathStream {
        stream_id,
        max_offset: u64::MAX,
        lane: TrafficClass::Throughput,
        underlay: original_key.underlay,
        max_frame_payload_bytes: reliable_relay_buffer_len(limits),
        output: ReliablePathStreamOutput::Switchable(binding.clone()),
        frames: frame_rx.into(),
    };
    let mut send_stream =
        ReliableSendStream::new_with_initial_max_offset(stream_id, limits, u64::MAX);
    let frame = send_stream
        .prepare_data(Bytes::from(vec![0x55; 4096]))
        .expect("prepare original-transmission path data");
    send_stream
        .commit_prepared_data(&frame)
        .expect("commit original-transmission path data");
    binding.record_original_flight(original_key, &frame);
    let ack_ranges = [OffsetRange {
        start: 0,
        end: 1024,
    }];
    let _ = send_stream.apply_ack(&ack_ranges);

    let mut response_sender = ServerResponseSenderService::new_with_performance(
        SessionId(127),
        stream_id,
        MppPerformanceConfig {
            optional_reinjection_budget_percent: 5,
        },
    );
    response_sender.record_delivered_data(1024);
    response_sender.enqueue_data_for_lane(
        Bytes::from_static(b"new response data"),
        TrafficClass::Throughput,
    );

    path_stream.release_normalized_acked_ranges(&ack_ranges);
    age_retained_response_originals_for_test(&binding, &path_stream, &send_stream);
    let outcome = enqueue_live_response_retained_frontier_reinjection(
        &mut response_sender,
        &path_stream,
        &send_stream,
        path_stream.max_frame_payload_bytes,
        ResponseRetainedFrontierPhase::Active,
        limits,
        Instant::now(),
    );

    assert_eq!(outcome.queued, 1);
    assert!(!outcome.pending);
    let data_ack_outstanding_bytes = send_stream.reinjection_bytes();
    let dispatch = response_sender
        .dispatch_next_with_data_ack_outstanding(
            &path_stream,
            &mut send_stream,
            TrafficClass::Throughput,
            limits,
            data_ack_outstanding_bytes,
        )
        .expect("repair remains dispatchable despite a full fresh-data queue");
    assert_eq!(dispatch.lane, ReliableWorkClass::Reinjection);
    assert_eq!(dispatch.selected_path, Some(reinjection_key));
    assert!(matches!(
        try_recv_reliable_path_command(&mut reinjection_receivers),
        Some(ReliablePathCommand::SendFrame(Frame::StreamData {
            offset: 1024,
            ..
        }))
    ));
    assert!(matches!(
        try_recv_reliable_path_command(&mut reinjection_receivers),
        Some(ReliablePathCommand::SendFrame(Frame::StreamData {
            offset: 4096,
            ..
        }))
    ));

    let dispatch = response_sender
        .dispatch_next_with_data_ack_outstanding(
            &path_stream,
            &mut send_stream,
            TrafficClass::Throughput,
            limits,
            data_ack_outstanding_bytes,
        )
        .expect("new data follows the dispatched repair");
    assert_eq!(dispatch.lane, ReliableWorkClass::Data);
}

#[tokio::test]
async fn persistent_tail_reinjection_waits_when_distinct_alternate_lacks_repair_headroom() {
    let limits = MuxLimits::default();
    let stream_id = StreamId(124);
    let original_key = CarrierPathKey {
        underlay: UnderlayProtocol::Tcp,
        path_id: PathId(0),
    };
    let reinjection_key = CarrierPathKey {
        underlay: UnderlayProtocol::Tcp,
        path_id: PathId(1),
    };
    let (original_commands, mut original_receivers) = reliable_path_command_channels(8);
    let binding = ResponseStreamBinding::new(
        SessionId(124),
        original_key.underlay,
        original_key.path_id,
        original_commands,
        TrafficClass::Throughput,
    );
    let (reinjection_commands, _reinjection_receivers) = reliable_path_command_channels(1);
    let reinjection_commands_for_fill = reinjection_commands.clone();
    assert_eq!(
        binding.attach(
            reinjection_key.underlay,
            reinjection_key.path_id,
            reinjection_commands,
            TrafficClass::Throughput,
        ),
        ResponseStreamAttachOutcome::Attached
    );

    let (_frame_tx, frame_rx) = mpsc::channel(1);
    let path_stream = ReliablePathStream {
        stream_id,
        max_offset: u64::MAX,
        lane: TrafficClass::Throughput,
        underlay: original_key.underlay,
        max_frame_payload_bytes: reliable_relay_buffer_len(limits),
        output: ReliablePathStreamOutput::Switchable(binding.clone()),
        frames: frame_rx.into(),
    };
    let mut send_stream =
        ReliableSendStream::new_with_initial_max_offset(stream_id, limits, u64::MAX);
    let frame = send_stream
        .prepare_data(Bytes::from(vec![0x55; 4096]))
        .expect("prepare original-transmission path data");
    send_stream
        .commit_prepared_data(&frame)
        .expect("commit original-transmission path data");
    binding.record_original_flight(original_key, &frame);
    let ack_ranges = [OffsetRange {
        start: 0,
        end: 1024,
    }];
    let _ = send_stream.apply_ack(&ack_ranges);

    let mut response_sender = ServerResponseSenderService::new_with_performance(
        SessionId(124),
        stream_id,
        MppPerformanceConfig {
            optional_reinjection_budget_percent: 5,
        },
    );
    response_sender.record_delivered_data(1024);

    path_stream.release_normalized_acked_ranges(&ack_ranges);
    age_retained_response_originals_for_test(&binding, &path_stream, &send_stream);
    let outcome = enqueue_live_response_retained_frontier_reinjection(
        &mut response_sender,
        &path_stream,
        &send_stream,
        path_stream.max_frame_payload_bytes,
        ResponseRetainedFrontierPhase::Active,
        limits,
        Instant::now(),
    );
    assert_eq!(outcome.queued, 1);

    reinjection_commands_for_fill
        .try_enqueue_reinjection_frame(
            Frame::StreamData {
                stream_id,
                offset: 4096,
                payload: Bytes::from_static(b"queued"),
            },
            TrafficClass::Throughput,
        )
        .expect("test setup fills alternate repair headroom");

    let dispatch = response_sender.dispatch_next_with_data_ack_outstanding(
        &path_stream,
        &mut send_stream,
        TrafficClass::Throughput,
        limits,
        0,
    );

    assert!(matches!(dispatch, Err(RuntimeError::SenderServiceBlocked)));
    assert!(
        try_recv_reliable_path_command(&mut original_receivers).is_none(),
        "live-original-transmission path tail reinjection must wait rather than retransmit on its original-transmission path"
    );
    let completed = [OffsetRange {
        start: 0,
        end: send_stream.next_offset(),
    }];
    let _ = send_stream.apply_ack(&completed);
    path_stream.release_normalized_acked_ranges(&completed);
    response_sender.release_normalized_acked_reinjections(&completed);
    assert!(
        response_sender.is_empty(),
        "original-transmission path ACK progress must remove a blocked queued live-tail reinjection before FIN or later data"
    );
}

#[tokio::test]
async fn live_owner_final_tail_does_not_become_path_failure_when_alternate_lacks_capacity() {
    let limits = MuxLimits::default();
    let stream_id = StreamId(125);
    let original_key = CarrierPathKey {
        underlay: UnderlayProtocol::Tcp,
        path_id: PathId(0),
    };
    let reinjection_key = CarrierPathKey {
        underlay: UnderlayProtocol::Udp,
        path_id: PathId(1),
    };
    let (original_commands, mut original_receivers) = reliable_path_command_channels(8);
    let binding = ResponseStreamBinding::new(
        SessionId(125),
        original_key.underlay,
        original_key.path_id,
        original_commands,
        TrafficClass::Latency,
    );
    let (reinjection_commands, mut reinjection_receivers) = reliable_path_command_channels(1);
    let reinjection_commands_for_fill = reinjection_commands.clone();
    assert_eq!(
        binding.attach(
            reinjection_key.underlay,
            reinjection_key.path_id,
            reinjection_commands,
            TrafficClass::Latency,
        ),
        ResponseStreamAttachOutcome::Attached
    );

    let (_frame_tx, frame_rx) = mpsc::channel(1);
    let path_stream = ReliablePathStream {
        stream_id,
        max_offset: u64::MAX,
        lane: TrafficClass::Latency,
        underlay: original_key.underlay,
        max_frame_payload_bytes: reliable_relay_buffer_len(limits),
        output: ReliablePathStreamOutput::Switchable(binding.clone()),
        frames: frame_rx.into(),
    };
    let mut send_stream =
        ReliableSendStream::new_with_initial_max_offset(stream_id, limits, u64::MAX);
    let frame = send_stream
        .prepare_data(Bytes::from(vec![0x56; 192]))
        .expect("prepare original-transmission path data");
    send_stream
        .commit_prepared_data(&frame)
        .expect("commit original-transmission path data");
    binding.record_original_flight(original_key, &frame);
    let ack_ranges = [
        OffsetRange { start: 0, end: 64 },
        OffsetRange {
            start: 80,
            end: 128,
        },
    ];
    let _ = send_stream.apply_ack(&ack_ranges);
    path_stream.release_normalized_acked_ranges(&ack_ranges);

    let mut response_sender = ServerResponseSenderService::new_with_performance(
        SessionId(125),
        stream_id,
        MppPerformanceConfig {
            optional_reinjection_budget_percent: 5,
        },
    );
    response_sender.record_delivered_data(128);
    binding.age_original_flights_for_test(Duration::from_secs(1));

    let accepted_at = Instant::now();
    let outcome = enqueue_live_response_retained_frontier_reinjection(
        &mut response_sender,
        &path_stream,
        &send_stream,
        64,
        ResponseRetainedFrontierPhase::FinalDrain,
        limits,
        accepted_at,
    );
    assert_eq!(outcome.blocked_frontier_offset, None);
    assert_eq!(outcome.frontier_limit, 16);
    assert_eq!(
        outcome.service_limit, outcome.frontier_limit,
        "larger target Product headroom must not widen the exact lowest owner-uniform FIN frontier",
    );
    assert_eq!(
        outcome.queued, 1,
        "one bound decision cannot cross the acknowledged coverage hole into a disjoint owner interval",
    );
    assert_eq!(response_sender.bytes(), outcome.frontier_limit);
    assert!(
        !response_sender.live_owner_frontier_floor_ready(accepted_at),
        "accepted live-owner FIN-tail work must consume the gap/tail shared epoch",
    );

    reinjection_commands_for_fill
        .try_enqueue_reinjection_frame(
            Frame::StreamData {
                stream_id,
                offset: 192,
                payload: Bytes::from_static(b"queued"),
            },
            TrafficClass::Latency,
        )
        .expect("test setup fills alternate repair headroom");

    assert!(matches!(
        response_sender.dispatch_next_with_data_ack_outstanding(
            &path_stream,
            &mut send_stream,
            TrafficClass::Latency,
            limits,
            0,
        ),
        Err(RuntimeError::SenderServiceBlocked)
    ));
    assert!(
        try_recv_reliable_path_command(&mut original_receivers).is_none(),
        "a live owner's FIN tail cannot acquire path-failure authority to retransmit on its original carrier",
    );
    response_sender.clear_queued_work_for_test();
    assert!(
        try_recv_reliable_path_command(&mut reinjection_receivers).is_some(),
        "fixture must release the alternate carrier's command credit",
    );
    let same_epoch = enqueue_live_response_retained_frontier_reinjection(
        &mut response_sender,
        &path_stream,
        &send_stream,
        64,
        ResponseRetainedFrontierPhase::FinalDrain,
        limits,
        Instant::now(),
    );
    assert_eq!(
        same_epoch.queued, 1,
        "a rejected native Apply leaves the stable Product slot vacant, so restored target capacity must admit the retained recovery cause",
    );
}

#[tokio::test]
async fn bound_response_fin_capacity_release_wakes_and_retries_the_exact_tail() {
    let limits = MuxLimits::default();
    let stream_id = StreamId(230);
    let owner_key = CarrierPathKey {
        underlay: UnderlayProtocol::Tcp,
        path_id: PathId(0),
    };
    let alternate_key = CarrierPathKey {
        underlay: UnderlayProtocol::Udp,
        path_id: PathId(1),
    };
    let (owner_commands, _owner_receivers) = reliable_path_command_channels(8);
    let binding = ResponseStreamBinding::new(
        SessionId(230),
        owner_key.underlay,
        owner_key.path_id,
        owner_commands,
        TrafficClass::Throughput,
    );
    let (alternate_commands, mut alternate_receivers) = reliable_path_command_channels(1);
    assert_eq!(
        binding.attach(
            alternate_key.underlay,
            alternate_key.path_id,
            alternate_commands.clone(),
            TrafficClass::Throughput,
        ),
        ResponseStreamAttachOutcome::Attached,
    );
    for key in [owner_key, alternate_key] {
        binding.mark_output_path_proven_for_test(key);
        record_server_delivery_evidence(&binding, key);
    }
    alternate_commands
        .try_enqueue_reinjection_frame(
            Frame::StreamData {
                stream_id,
                offset: 4096,
                payload: Bytes::from_static(b"full"),
            },
            TrafficClass::Throughput,
        )
        .expect("fill the sole alternate native queue");

    let (_frame_tx, frame_rx) = mpsc::channel(1);
    let path_stream = ReliablePathStream {
        stream_id,
        max_offset: u64::MAX,
        lane: TrafficClass::Throughput,
        underlay: owner_key.underlay,
        max_frame_payload_bytes: reliable_relay_buffer_len(limits),
        output: ReliablePathStreamOutput::Switchable(binding.clone()),
        frames: frame_rx.into(),
    };
    let mut send_stream =
        ReliableSendStream::new_with_initial_max_offset(stream_id, limits, u64::MAX);
    let tail = send_stream
        .prepare_data(Bytes::from(vec![0x55; 4096]))
        .expect("prepare final response tail");
    send_stream
        .commit_prepared_data(&tail)
        .expect("commit final response tail");
    binding.record_original_flight(owner_key, &tail);
    binding.age_original_flights_for_test(Duration::from_secs(1));
    let mut response_sender = ServerResponseSenderService::new(SessionId(230), stream_id);

    // The actor arms this exact edge before synchronous target selection.
    let wait = arm_carrier_capacity_notifies(path_stream.response_recovery_capacity_notifies())
        .expect("bound FIN has an alternate carrier capacity edge");
    let blocked = enqueue_live_response_retained_frontier_reinjection(
        &mut response_sender,
        &path_stream,
        &send_stream,
        4096,
        ResponseRetainedFrontierPhase::FinalDrain,
        limits,
        Instant::now(),
    );
    assert_eq!(blocked.queued, 0);
    assert!(blocked.blocked_for_carrier_capacity);

    let filler = try_recv_reliable_path_command(&mut alternate_receivers)
        .expect("release the full alternate queue");
    alternate_receivers.release_pending_command_bytes(reliable_path_command_pending_bytes(&filler));
    tokio::time::timeout(Duration::from_millis(50), wait)
        .await
        .expect("the pre-armed bound-FIN capacity wake cannot be lost");

    let retried = enqueue_live_response_retained_frontier_reinjection(
        &mut response_sender,
        &path_stream,
        &send_stream,
        4096,
        ResponseRetainedFrontierPhase::FinalDrain,
        limits,
        Instant::now(),
    );
    assert_eq!(retried.queued, 1);
    assert!(!retried.blocked_for_carrier_capacity);
}

#[test]
fn response_fin_keeps_its_exact_decide_target_across_metric_churn() {
    let limits = MuxLimits::default();
    let stream_id = StreamId(226);
    let owner_key = CarrierPathKey {
        underlay: UnderlayProtocol::Tcp,
        path_id: PathId(0),
    };
    let selected_key = CarrierPathKey {
        underlay: UnderlayProtocol::Tcp,
        path_id: PathId(1),
    };
    let challenger_key = CarrierPathKey {
        underlay: UnderlayProtocol::Tcp,
        path_id: PathId(2),
    };
    let (owner_commands, _owner_receivers) = reliable_path_command_channels(8);
    let binding = ResponseStreamBinding::new(
        SessionId(226),
        owner_key.underlay,
        owner_key.path_id,
        owner_commands,
        TrafficClass::Throughput,
    );
    let (selected_commands, mut selected_receivers) = reliable_path_command_channels(8);
    assert_eq!(
        binding.attach(
            selected_key.underlay,
            selected_key.path_id,
            selected_commands,
            TrafficClass::Throughput,
        ),
        ResponseStreamAttachOutcome::Attached,
    );
    let (challenger_commands, mut challenger_receivers) = reliable_path_command_channels(8);
    assert_eq!(
        binding.attach(
            challenger_key.underlay,
            challenger_key.path_id,
            challenger_commands,
            TrafficClass::Throughput,
        ),
        ResponseStreamAttachOutcome::Attached,
    );
    for key in [owner_key, selected_key, challenger_key] {
        binding.mark_output_path_proven_for_test(key);
    }
    record_server_delivery_and_peer_timing(&binding, owner_key, 300_000);
    record_server_delivery_and_peer_timing(&binding, selected_key, 10_000);
    record_server_delivery_and_peer_timing(&binding, challenger_key, 100_000);

    let (_frame_tx, frame_rx) = mpsc::channel(1);
    let path_stream = ReliablePathStream {
        stream_id,
        max_offset: u64::MAX,
        lane: TrafficClass::Throughput,
        underlay: owner_key.underlay,
        max_frame_payload_bytes: reliable_relay_buffer_len(limits),
        output: ReliablePathStreamOutput::Switchable(binding.clone()),
        frames: frame_rx.into(),
    };
    let mut send_stream =
        ReliableSendStream::new_with_initial_max_offset(stream_id, limits, u64::MAX);
    let frame = send_stream
        .prepare_data(Bytes::from(vec![0x5a; 4096]))
        .expect("prepare final response tail");
    send_stream
        .commit_prepared_data(&frame)
        .expect("commit final response tail");
    binding.record_original_flight(owner_key, &frame);
    binding.age_original_flights_for_test(Duration::from_secs(1));

    let mut zero_authority_sender = ServerResponseSenderService::new(SessionId(226), stream_id);
    let zero_authority = enqueue_live_response_retained_frontier_reinjection(
        &mut zero_authority_sender,
        &path_stream,
        &send_stream,
        0,
        ResponseRetainedFrontierPhase::FinalDrain,
        limits,
        Instant::now(),
    );
    assert_eq!(zero_authority.queued, 0);
    assert_eq!(zero_authority.frontier_limit, 0);
    assert_eq!(zero_authority.owner_fallback_deadline, None);
    for zero_resource_limits in [
        MuxLimits {
            max_repair_bytes: 0,
            ..limits
        },
        MuxLimits {
            max_path_flight_bytes: 0,
            ..limits
        },
    ] {
        let mut zero_resource_sender = ServerResponseSenderService::new(SessionId(226), stream_id);
        let outcome = enqueue_live_response_retained_frontier_reinjection(
            &mut zero_resource_sender,
            &path_stream,
            &send_stream,
            4096,
            ResponseRetainedFrontierPhase::FinalDrain,
            zero_resource_limits,
            Instant::now(),
        );
        assert_eq!(outcome.queued, 0);
        assert_eq!(outcome.frontier_limit, 0);
        assert_eq!(
            outcome.owner_fallback_deadline, None,
            "zero Product authority cannot manufacture M=1 or arm an owner wake",
        );
    }

    let mut response_sender = ServerResponseSenderService::new(SessionId(226), stream_id);
    let response_targets = binding.sender_path_targets(TrafficClass::Throughput, 4096);
    let identity_for = |key| {
        response_targets
            .iter()
            .find(|candidate| candidate.observation.key == key)
            .map(|candidate| ServerReinjectionOutputIdentity {
                key,
                incarnation: candidate.observation.incarnation,
            })
            .expect("attached response identity")
    };
    let owner_identity = identity_for(owner_key);
    let selected_identity = identity_for(selected_key);
    let owner_interval = reliable_data_retransmission_interval(
        Some(owner_key.underlay),
        path_stream.response_output_snapshot(owner_identity, path_stream.current_lane()),
    );
    let selected_snapshot = path_stream
        .response_output_snapshot(selected_identity, path_stream.current_lane())
        .expect("selected response snapshot");
    let selected_interval =
        reliable_data_retransmission_interval(Some(selected_key.underlay), Some(selected_snapshot));
    assert!(
        selected_interval < owner_interval,
        "fixture requires asymmetric owner and selected-target R",
    );
    let observed_at = Instant::now();
    let outcome = enqueue_live_response_retained_frontier_reinjection(
        &mut response_sender,
        &path_stream,
        &send_stream,
        4096,
        ResponseRetainedFrontierPhase::FinalDrain,
        limits,
        observed_at,
    );
    assert_eq!(outcome.queued, 1);
    let accepted_by = Instant::now();
    let successor_deadline = response_sender
        .live_owner_frontier_floor_deadline()
        .expect("accepted response FIN records successor G");
    assert!(
        successor_deadline >= observed_at + selected_interval
            && successor_deadline <= accepted_by + selected_interval
            && successor_deadline < observed_at + owner_interval,
        "response FIN successor G uses selected target R_t rather than owner R",
    );

    record_server_delivery_and_peer_timing(&binding, selected_key, 200_000);
    record_server_delivery_and_peer_timing(&binding, challenger_key, 1_000);
    let data_ack_outstanding_bytes = send_stream.reinjection_bytes();
    let dispatch = response_sender
        .dispatch_next_with_data_ack_outstanding(
            &path_stream,
            &mut send_stream,
            TrafficClass::Throughput,
            limits,
            data_ack_outstanding_bytes,
        )
        .expect("the exact FIN target remains dispatchable");
    assert_eq!(dispatch.selected_path, Some(selected_key));
    assert!(matches!(
        try_recv_reliable_path_command(&mut selected_receivers),
        Some(ReliablePathCommand::SendFrame(Frame::StreamData {
            offset: 0,
            ref payload,
            ..
        })) if payload.len() == 4096
    ));
    assert!(
        try_recv_reliable_path_command(&mut challenger_receivers).is_none(),
        "Apply/dispatch cannot reselect the now-better path after FIN bound its Decide target",
    );
}

#[test]
fn response_live_fin_tail_stops_at_an_already_queued_frontier_copy() {
    let limits = MuxLimits::default();
    let stream_id = StreamId(225);
    let original_key = CarrierPathKey {
        underlay: UnderlayProtocol::Tcp,
        path_id: PathId(0),
    };
    let reinjection_key = CarrierPathKey {
        underlay: UnderlayProtocol::Udp,
        path_id: PathId(1),
    };
    let (original_commands, _original_receivers) = reliable_path_command_channels(8);
    let binding = ResponseStreamBinding::new(
        SessionId(225),
        original_key.underlay,
        original_key.path_id,
        original_commands,
        TrafficClass::Latency,
    );
    let (reinjection_commands, _reinjection_receivers) = reliable_path_command_channels(8);
    assert_eq!(
        binding.attach(
            reinjection_key.underlay,
            reinjection_key.path_id,
            reinjection_commands,
            TrafficClass::Latency,
        ),
        ResponseStreamAttachOutcome::Attached,
    );
    record_server_delivery_evidence(&binding, reinjection_key);

    let (_frame_tx, frame_rx) = mpsc::channel(1);
    let path_stream = ReliablePathStream {
        stream_id,
        max_offset: u64::MAX,
        lane: TrafficClass::Latency,
        underlay: original_key.underlay,
        max_frame_payload_bytes: reliable_relay_buffer_len(limits),
        output: ReliablePathStreamOutput::Switchable(binding.clone()),
        frames: frame_rx.into(),
    };
    let mut send_stream =
        ReliableSendStream::new_with_initial_max_offset(stream_id, limits, u64::MAX);
    let prefix = send_stream
        .prepare_data(Bytes::from(vec![0x51; 64]))
        .expect("prepare acknowledged prefix");
    send_stream
        .commit_prepared_data(&prefix)
        .expect("commit acknowledged prefix");
    let first_tail = send_stream
        .prepare_data(Bytes::from(vec![0x52; 64]))
        .expect("prepare lowest tail frame");
    send_stream
        .commit_prepared_data(&first_tail)
        .expect("commit lowest tail frame");
    let later_tail = send_stream
        .prepare_data(Bytes::from(vec![0x53; 64]))
        .expect("prepare later tail frame");
    send_stream
        .commit_prepared_data(&later_tail)
        .expect("commit later tail frame");
    for frame in [&prefix, &first_tail, &later_tail] {
        binding.record_original_flight(original_key, frame);
    }
    let ack_ranges = [OffsetRange { start: 0, end: 64 }];
    let _ = send_stream.apply_ack(&ack_ranges);
    path_stream.release_normalized_acked_ranges(&ack_ranges);

    let mut response_sender = ServerResponseSenderService::new(SessionId(225), stream_id);
    response_sender
        .enqueue_critical_reinjection_frame_with_cause(first_tail, RelaySendCause::TailReinjection);
    let queued_before = response_sender.bytes();
    binding.age_original_flights_for_test(Duration::from_secs(1));
    let outcome = enqueue_live_response_retained_frontier_reinjection(
        &mut response_sender,
        &path_stream,
        &send_stream,
        128,
        ResponseRetainedFrontierPhase::FinalDrain,
        limits,
        Instant::now(),
    );
    assert_eq!(outcome.queued, 0);
    assert!(outcome.pending);
    assert_eq!(
        response_sender.bytes(),
        queued_before,
        "an occupied lowest frontier must stop the FIN batch; later tail extents cannot consume the live-owner opportunity",
    );
}

#[test]
fn detached_response_owner_uses_its_own_underlay_recovery_default() {
    let limits = MuxLimits::default();
    let stream_id = StreamId(227);
    let owner_key = CarrierPathKey {
        underlay: UnderlayProtocol::Tcp,
        path_id: PathId(0),
    };
    let current_key = CarrierPathKey {
        underlay: UnderlayProtocol::Udp,
        path_id: PathId(1),
    };
    let (owner_commands, _owner_receivers) = reliable_path_command_channels(8);
    let binding = ResponseStreamBinding::new(
        SessionId(227),
        owner_key.underlay,
        owner_key.path_id,
        owner_commands.clone(),
        TrafficClass::Latency,
    );
    let (current_commands, _current_receivers) = reliable_path_command_channels(8);
    assert_eq!(
        binding.attach(
            current_key.underlay,
            current_key.path_id,
            current_commands,
            TrafficClass::Latency,
        ),
        ResponseStreamAttachOutcome::Attached,
    );
    let (_frame_tx, frame_rx) = mpsc::channel(1);
    let path_stream = ReliablePathStream {
        stream_id,
        max_offset: u64::MAX,
        lane: TrafficClass::Latency,
        underlay: current_key.underlay,
        max_frame_payload_bytes: reliable_relay_buffer_len(limits),
        output: ReliablePathStreamOutput::Switchable(binding.clone()),
        frames: frame_rx.into(),
    };
    let mut send_stream =
        ReliableSendStream::new_with_initial_max_offset(stream_id, limits, u64::MAX);
    let frame = send_stream
        .prepare_data(Bytes::from(vec![0x61; 64]))
        .expect("prepare owner frame");
    send_stream
        .commit_prepared_data(&frame)
        .expect("commit owner frame");
    binding.record_original_flight(owner_key, &frame);
    binding.detach(owner_key, &owner_commands);

    let unrelated_current = PathSnapshot::new(
        current_key.path_id,
        current_key.underlay,
        20.0,
        500_000_000.0,
    );
    assert_eq!(
        response_live_owner_recovery_interval_for_frame(
            &path_stream,
            &frame,
            Some(unrelated_current),
        ),
        reliable_data_retransmission_interval(Some(UnderlayProtocol::Tcp), None),
        "a missing exact owner observation must retain that owner's transport clock instead of borrowing the current output's snapshot",
    );
}

#[tokio::test]
async fn exact_terminal_tail_reinjection_waits_while_only_current_owner_remains() {
    let limits = MuxLimits::default();
    let stream_id = StreamId(126);
    let original_key = CarrierPathKey {
        underlay: UnderlayProtocol::Tcp,
        path_id: PathId(0),
    };
    let (original_commands, mut original_receivers) = reliable_path_command_channels(8);
    let binding = ResponseStreamBinding::new(
        SessionId(126),
        original_key.underlay,
        original_key.path_id,
        original_commands,
        TrafficClass::Latency,
    );

    let (_frame_tx, frame_rx) = mpsc::channel(1);
    let path_stream = ReliablePathStream {
        stream_id,
        max_offset: u64::MAX,
        lane: TrafficClass::Latency,
        underlay: original_key.underlay,
        max_frame_payload_bytes: reliable_relay_buffer_len(limits),
        output: ReliablePathStreamOutput::Switchable(binding.clone()),
        frames: frame_rx.into(),
    };
    let mut send_stream =
        ReliableSendStream::new_with_initial_max_offset(stream_id, limits, u64::MAX);
    let frame = send_stream
        .prepare_data(Bytes::from(vec![0x57; 192]))
        .expect("prepare original-transmission path data");
    send_stream
        .commit_prepared_data(&frame)
        .expect("commit original-transmission path data");
    binding.record_original_flight(original_key, &frame);
    let ack_ranges = [OffsetRange { start: 0, end: 128 }];
    let _ = send_stream.apply_ack(&ack_ranges);

    let mut response_sender = ServerResponseSenderService::new_with_performance(
        SessionId(126),
        stream_id,
        MppPerformanceConfig {
            optional_reinjection_budget_percent: 5,
        },
    );
    response_sender.record_delivered_data(128);

    let (reinjection_frames, blocked_frontier_offset, same_output_frontier_retransmit) =
        prefix_final_tail_reinjection_frames_with_available_output(
            &path_stream,
            stream_final_offset_tail_reinjection_frames_normalized(
                &send_stream,
                &ack_ranges,
                64,
                true,
                true,
            ),
        );
    assert_eq!(blocked_frontier_offset, None);
    assert!(same_output_frontier_retransmit);
    assert_eq!(reinjection_frames.len(), 1);
    for frame in reinjection_frames {
        response_sender.enqueue_critical_reinjection_frame_with_cause(
            frame,
            RelaySendCause::PathFailureReinjection,
        );
    }

    assert!(
        response_sender.live_owner_frontier_floor_ready(Instant::now()),
        "exact terminal-failure repair remains independent of the live-owner epoch",
    );

    assert!(matches!(
        response_sender.dispatch_next_with_data_ack_outstanding(
            &path_stream,
            &mut send_stream,
            TrafficClass::Latency,
            limits,
            0,
        ),
        Err(RuntimeError::SenderServiceBlocked),
    ));
    assert!(
        try_recv_reliable_path_command(&mut original_receivers).is_none(),
        "a terminal cause cannot publish a second copy while its only current target still owns the same Product range and configured slot",
    );
}

#[tokio::test]
async fn failed_original_reinjection_without_ack_frontier_starts_at_zero() {
    let limits = MuxLimits::default();
    let stream_id = StreamId(103);
    let original_key = CarrierPathKey {
        underlay: UnderlayProtocol::Tcp,
        path_id: PathId(0),
    };
    let failover_key = CarrierPathKey {
        underlay: UnderlayProtocol::Tcp,
        path_id: PathId(1),
    };
    let (original_commands, _original_receivers) = reliable_path_command_channels(8);
    let binding = ResponseStreamBinding::new(
        SessionId(103),
        original_key.underlay,
        original_key.path_id,
        original_commands.clone(),
        TrafficClass::Throughput,
    );
    let (failover_commands, mut failover_receivers) = reliable_path_command_channels(8);
    assert_eq!(
        binding.attach(
            failover_key.underlay,
            failover_key.path_id,
            failover_commands,
            TrafficClass::Throughput,
        ),
        ResponseStreamAttachOutcome::Attached
    );

    let (_frame_tx, frame_rx) = mpsc::channel(1);
    let path_stream = ReliablePathStream {
        stream_id,
        max_offset: u64::MAX,
        lane: TrafficClass::Throughput,
        underlay: failover_key.underlay,
        max_frame_payload_bytes: reliable_relay_buffer_len(limits),
        output: ReliablePathStreamOutput::Switchable(binding.clone()),
        frames: frame_rx.into(),
    };
    let mut send_stream =
        ReliableSendStream::new_with_initial_max_offset(stream_id, limits, u64::MAX);
    let frame = send_stream
        .prepare_data(Bytes::from(vec![0x46; 4096]))
        .expect("prepare original-transmission path data");
    send_stream
        .commit_prepared_data(&frame)
        .expect("commit original-transmission path data");
    binding.record_original_flight(original_key, &frame);
    binding.detach(original_key, &original_commands);

    let mut response_sender = ServerResponseSenderService::new_with_performance(
        SessionId(103),
        stream_id,
        MppPerformanceConfig {
            optional_reinjection_budget_percent: 5,
        },
    );

    let outcome = enqueue_reliable_tail_reinjection(
        &mut response_sender,
        &path_stream,
        stream_id,
        &send_stream,
        &[],
        None,
        TrafficClass::Throughput,
        limits,
        MppPerformanceConfig {
            optional_reinjection_budget_percent: 5,
        },
        path_stream.max_frame_payload_bytes,
        0,
    );

    assert_eq!(
        outcome.queued, 1,
        "failed-original-transmission path reinjection must retransmit from offset zero when no response ACK frontier exists"
    );
    assert!(!outcome.pending);
    response_sender
        .dispatch_next_with_data_ack_outstanding(
            &path_stream,
            &mut send_stream,
            TrafficClass::Throughput,
            limits,
            0,
        )
        .expect("dispatch failed-original-transmission path reinjection");
    let command =
        try_recv_reliable_path_command(&mut failover_receivers).expect("reinjection frame");
    match command {
        ReliablePathCommand::SendFrame(Frame::StreamData {
            offset, payload, ..
        }) => {
            assert_eq!(offset, 0);
            assert!(!payload.is_empty());
        }
        _ => panic!("expected failed-original-transmission path reinjection STREAM_DATA"),
    }
}

#[test]
fn generic_unowned_tail_without_ack_frontier_does_not_reinject_on_alternate() {
    let limits = MuxLimits::default();
    let stream_id = StreamId(104);
    let original_key = CarrierPathKey {
        underlay: UnderlayProtocol::Tcp,
        path_id: PathId(0),
    };
    let alternative_key = CarrierPathKey {
        underlay: UnderlayProtocol::Tcp,
        path_id: PathId(1),
    };
    let (original_commands, _original_receivers) = reliable_path_command_channels(8);
    let binding = ResponseStreamBinding::new(
        SessionId(104),
        original_key.underlay,
        original_key.path_id,
        original_commands,
        TrafficClass::Throughput,
    );
    let (alternative_commands, _alternative_receivers) = reliable_path_command_channels(8);
    assert_eq!(
        binding.attach(
            alternative_key.underlay,
            alternative_key.path_id,
            alternative_commands,
            TrafficClass::Throughput,
        ),
        ResponseStreamAttachOutcome::Attached
    );

    let (_frame_tx, frame_rx) = mpsc::channel(1);
    let path_stream = ReliablePathStream {
        stream_id,
        max_offset: u64::MAX,
        lane: TrafficClass::Throughput,
        underlay: original_key.underlay,
        max_frame_payload_bytes: reliable_relay_buffer_len(limits),
        output: ReliablePathStreamOutput::Switchable(binding),
        frames: frame_rx.into(),
    };
    let mut send_stream =
        ReliableSendStream::new_with_initial_max_offset(stream_id, limits, u64::MAX);
    let frame = send_stream
        .prepare_data(Bytes::from(vec![0x47; 4096]))
        .expect("prepare original-transmission path data");
    send_stream
        .commit_prepared_data(&frame)
        .expect("commit original-transmission path data");

    let mut response_sender = ServerResponseSenderService::new_with_performance(
        SessionId(104),
        stream_id,
        MppPerformanceConfig {
            optional_reinjection_budget_percent: 5,
        },
    );

    let outcome = enqueue_reliable_tail_reinjection(
        &mut response_sender,
        &path_stream,
        stream_id,
        &send_stream,
        &[],
        None,
        TrafficClass::Throughput,
        limits,
        MppPerformanceConfig {
            optional_reinjection_budget_percent: 5,
        },
        path_stream.max_frame_payload_bytes,
        0,
    );

    assert_eq!(
        outcome.queued, 0,
        "without negative ACK authority, failed ownership or an exact original commit, the generic helper cannot authorize repair"
    );
    assert!(!outcome.pending);
}

#[test]
fn failed_original_tail_reinjection_uses_structural_failure_authority() {
    let limits = MuxLimits::default();
    let stream_id = StreamId(101);
    let original_key = CarrierPathKey {
        underlay: UnderlayProtocol::Tcp,
        path_id: PathId(0),
    };
    let failover_key = CarrierPathKey {
        underlay: UnderlayProtocol::Tcp,
        path_id: PathId(1),
    };
    let (original_commands, _original_receivers) = reliable_path_command_channels(8);
    let binding = ResponseStreamBinding::new(
        SessionId(101),
        original_key.underlay,
        original_key.path_id,
        original_commands.clone(),
        TrafficClass::Throughput,
    );
    let (failover_commands, _failover_receivers) = reliable_path_command_channels(8);
    assert_eq!(
        binding.attach(
            failover_key.underlay,
            failover_key.path_id,
            failover_commands,
            TrafficClass::Throughput,
        ),
        ResponseStreamAttachOutcome::Attached
    );

    let (_frame_tx, frame_rx) = mpsc::channel(1);
    let path_stream = ReliablePathStream {
        stream_id,
        max_offset: u64::MAX,
        lane: TrafficClass::Throughput,
        underlay: failover_key.underlay,
        max_frame_payload_bytes: reliable_relay_buffer_len(limits),
        output: ReliablePathStreamOutput::Switchable(binding.clone()),
        frames: frame_rx.into(),
    };
    let mut send_stream =
        ReliableSendStream::new_with_initial_max_offset(stream_id, limits, u64::MAX);
    let frame = send_stream
        .prepare_data(Bytes::from(vec![0x44; 4096]))
        .expect("prepare original-transmission path data");
    send_stream
        .commit_prepared_data(&frame)
        .expect("commit original-transmission path data");
    binding.record_original_flight(original_key, &frame);
    binding.detach(original_key, &original_commands);
    let ack_ranges = [OffsetRange {
        start: 0,
        end: 1024,
    }];
    let _ = send_stream.apply_ack(&ack_ranges);

    let mut response_sender = ServerResponseSenderService::new_with_performance(
        SessionId(101),
        stream_id,
        MppPerformanceConfig {
            optional_reinjection_budget_percent: 5,
        },
    );
    let outcome = enqueue_reliable_tail_reinjection(
        &mut response_sender,
        &path_stream,
        stream_id,
        &send_stream,
        &[],
        None,
        TrafficClass::Throughput,
        limits,
        MppPerformanceConfig {
            optional_reinjection_budget_percent: 5,
        },
        path_stream.max_frame_payload_bytes,
        1024,
    );

    assert!(
        outcome.queued > 0,
        "failed-original-transmission path tail recovery is correctness reinjection and must not depend on optional duplicate/probe budget"
    );
    assert!(!outcome.pending);
}

#[test]
fn authoritative_gap_recovery_uses_a_vacant_structural_target() {
    let limits = MuxLimits::default();
    let stream_id = StreamId(102);
    let original_key = CarrierPathKey {
        underlay: UnderlayProtocol::Tcp,
        path_id: PathId(0),
    };
    let reinjection_key = CarrierPathKey {
        underlay: UnderlayProtocol::Tcp,
        path_id: PathId(1),
    };
    let (original_commands, _original_receivers) = reliable_path_command_channels(8);
    let binding = ResponseStreamBinding::new(
        SessionId(102),
        original_key.underlay,
        original_key.path_id,
        original_commands,
        TrafficClass::Throughput,
    );
    let (reinjection_commands, _reinjection_receivers) = reliable_path_command_channels(8);
    assert_eq!(
        binding.attach(
            reinjection_key.underlay,
            reinjection_key.path_id,
            reinjection_commands.clone(),
            TrafficClass::Throughput,
        ),
        ResponseStreamAttachOutcome::Attached
    );
    record_server_delivery_evidence(&binding, reinjection_key);

    let (_frame_tx, frame_rx) = mpsc::channel(1);
    let path_stream = ReliablePathStream {
        stream_id,
        max_offset: u64::MAX,
        lane: TrafficClass::Throughput,
        underlay: original_key.underlay,
        max_frame_payload_bytes: reliable_relay_buffer_len(limits),
        output: ReliablePathStreamOutput::Switchable(binding.clone()),
        frames: frame_rx.into(),
    };
    let mut send_stream =
        ReliableSendStream::new_with_initial_max_offset(stream_id, limits, u64::MAX);
    let frame = send_stream
        .prepare_data(Bytes::from(vec![0x45; 4096]))
        .expect("prepare original-transmission path data");
    send_stream
        .commit_prepared_data(&frame)
        .expect("commit original-transmission path data");
    binding.record_original_flight(original_key, &frame);
    let ack_ranges = [
        OffsetRange {
            start: 0,
            end: 1024,
        },
        OffsetRange {
            start: 2048,
            end: 4096,
        },
    ];
    let _ = send_stream.apply_ack(&ack_ranges);
    let ack_frontier = send_stream.data_ack_frontier();
    assert_eq!(ack_frontier, 1024);

    let mut response_sender = ServerResponseSenderService::new_with_performance(
        SessionId(102),
        stream_id,
        MppPerformanceConfig {
            optional_reinjection_budget_percent: 5,
        },
    );
    let outcome = enqueue_reliable_tail_reinjection(
        &mut response_sender,
        &path_stream,
        stream_id,
        &send_stream,
        &[OffsetRange {
            start: 1024,
            end: 2048,
        }],
        None,
        TrafficClass::Throughput,
        limits,
        MppPerformanceConfig {
            optional_reinjection_budget_percent: 5,
        },
        path_stream.max_frame_payload_bytes,
        ack_frontier,
    );

    assert_eq!(
        outcome.queued, 1,
        "a due authoritative gap with a vacant target slot admits its exact retained frontier",
    );
    assert!(!outcome.pending);
    assert_eq!(
        response_sender.bytes(),
        1024,
        "the generic gap clock remains bounded by its exact blocking frontier",
    );

    response_sender.clear_queued_work_for_test();
    binding.detach(reinjection_key, &reinjection_commands);
    let replacement_key = CarrierPathKey {
        underlay: UnderlayProtocol::Tcp,
        path_id: PathId(2),
    };
    let (replacement_commands, _replacement_receivers) = reliable_path_command_channels(8);
    assert_eq!(
        binding.attach(
            replacement_key.underlay,
            replacement_key.path_id,
            replacement_commands,
            TrafficClass::Throughput,
        ),
        ResponseStreamAttachOutcome::Attached,
    );
    record_server_delivery_evidence(&binding, replacement_key);
    let switched_target = enqueue_reliable_tail_reinjection(
        &mut response_sender,
        &path_stream,
        stream_id,
        &send_stream,
        &[OffsetRange {
            start: 1024,
            end: 2048,
        }],
        None,
        TrafficClass::Throughput,
        limits,
        MppPerformanceConfig {
            optional_reinjection_budget_percent: 5,
        },
        path_stream.max_frame_payload_bytes,
        ack_frontier,
    );
    assert_eq!(
        switched_target.queued, 1,
        "a queued copy that never reached Apply owns no stable publication slot; a distinct vacant replacement remains eligible",
    );

    let changed_evidence = enqueue_reliable_tail_reinjection(
        &mut response_sender,
        &path_stream,
        stream_id,
        &send_stream,
        &[],
        None,
        TrafficClass::Throughput,
        limits,
        MppPerformanceConfig {
            optional_reinjection_budget_percent: 5,
        },
        path_stream.max_frame_payload_bytes,
        ack_frontier,
    );
    assert_eq!(
        changed_evidence.queued, 0,
        "the already queued exact frontier prevents an overlapping second Product transaction",
    );
}

#[test]
fn response_ack_gap_planner_extent_is_percentage_invariant() {
    let limits = MuxLimits::default();
    let stream_id = StreamId(232);
    let original_key = CarrierPathKey {
        underlay: UnderlayProtocol::Tcp,
        path_id: PathId(0),
    };
    let reinjection_key = CarrierPathKey {
        underlay: UnderlayProtocol::Tcp,
        path_id: PathId(1),
    };
    let (original_commands, _original_receivers) = reliable_path_command_channels(8);
    let binding = ResponseStreamBinding::new(
        SessionId(232),
        original_key.underlay,
        original_key.path_id,
        original_commands,
        TrafficClass::Throughput,
    );
    let (reinjection_commands, _reinjection_receivers) = reliable_path_command_channels(8);
    assert_eq!(
        binding.attach(
            reinjection_key.underlay,
            reinjection_key.path_id,
            reinjection_commands,
            TrafficClass::Throughput,
        ),
        ResponseStreamAttachOutcome::Attached,
    );
    record_server_delivery_evidence(&binding, reinjection_key);

    let targets = binding.sender_path_targets(TrafficClass::Throughput, 1);
    let instance_for = |key| {
        targets
            .iter()
            .find(|target| target.observation.key == key)
            .map(|target| target.observation.path_instance_id)
            .expect("current response attachment")
    };
    let original_slot = binding
        .configured_slot_for_instance_for_test(instance_for(original_key))
        .expect("original configured member slot");
    let reinjection_slot = binding
        .configured_slot_for_instance_for_test(instance_for(reinjection_key))
        .expect("reinjection configured member slot");
    assert_ne!(
        original_slot, reinjection_slot,
        "the paired fixture requires one structurally vacant target slot",
    );

    let (_frame_tx, frame_rx) = mpsc::channel(1);
    let path_stream = ReliablePathStream {
        stream_id,
        max_offset: u64::MAX,
        lane: TrafficClass::Throughput,
        underlay: original_key.underlay,
        max_frame_payload_bytes: reliable_relay_buffer_len(limits),
        output: ReliablePathStreamOutput::Switchable(binding.clone()),
        frames: frame_rx.into(),
    };
    let mut send_stream =
        ReliableSendStream::new_with_initial_max_offset(stream_id, limits, u64::MAX);
    let original = send_stream
        .prepare_data(Bytes::from(vec![0x46; 4096]))
        .expect("prepare one owner-uniform response range");
    send_stream
        .commit_prepared_data(&original)
        .expect("commit one owner-uniform response range");
    binding.record_original_flight(original_key, &original);
    let ack_ranges = [
        OffsetRange {
            start: 0,
            end: 1024,
        },
        OffsetRange {
            start: 2048,
            end: 4096,
        },
    ];
    let _ = send_stream.apply_ack(&ack_ranges);
    let ack_frontier = send_stream.data_ack_frontier();
    assert_eq!(ack_frontier, 1024);

    let startup_floor = sender_optional_reinjection_startup_floor_bytes(limits);
    let delivered_bytes = 1_000_000usize;
    let default_percent = MppPerformanceConfig::default().optional_reinjection_budget_percent;
    let shared_epoch = Instant::now();
    let mut observations = Vec::new();
    for percent in [0, default_percent, 200] {
        let performance = MppPerformanceConfig {
            optional_reinjection_budget_percent: percent,
        };
        let mut sender = ServerResponseSenderService::new_with_performance(
            SessionId(232),
            stream_id,
            performance,
        );
        sender.record_delivered_data(delivered_bytes);
        sender.record_reinjection_for_test(startup_floor);
        sender.record_live_owner_frontier_floor_attempt(shared_epoch, Duration::from_secs(60));

        let outcome = enqueue_reliable_tail_reinjection(
            &mut sender,
            &path_stream,
            stream_id,
            &send_stream,
            &[OffsetRange {
                start: 1024,
                end: 2048,
            }],
            None,
            TrafficClass::Throughput,
            limits,
            performance,
            path_stream.max_frame_payload_bytes,
            ack_frontier,
        );
        observations.push((percent, outcome.queued, outcome.pending, sender.bytes()));
    }

    for (percent, queued, pending, queued_bytes) in observations {
        assert_eq!(
            queued, 1,
            "percentage {percent} must not alter ACK-gap recovery eligibility",
        );
        assert!(!pending);
        assert_eq!(
            queued_bytes, 1024,
            "percentage {percent} must not alter the exact owner-uniform ACK-gap extent",
        );
    }
}

#[test]
fn persistent_response_ack_gap_commits_only_the_ranked_frontier_quantum() {
    let limits = MuxLimits::default();
    let stream_id = StreamId(103);
    let original_key = CarrierPathKey {
        underlay: UnderlayProtocol::Tcp,
        path_id: PathId(0),
    };
    let reinjection_key = CarrierPathKey {
        underlay: UnderlayProtocol::Tcp,
        path_id: PathId(1),
    };
    let (original_commands, _original_receivers) = reliable_path_command_channels(8);
    let binding = ResponseStreamBinding::new(
        SessionId(103),
        original_key.underlay,
        original_key.path_id,
        original_commands,
        TrafficClass::Throughput,
    );
    let (reinjection_commands, mut reinjection_receivers) = reliable_path_command_channels(1);
    let reinjection_commands_for_clock_churn = reinjection_commands.clone();
    assert_eq!(
        binding.attach(
            reinjection_key.underlay,
            reinjection_key.path_id,
            reinjection_commands,
            TrafficClass::Throughput,
        ),
        ResponseStreamAttachOutcome::Attached
    );
    record_server_delivery_and_peer_timing(&binding, original_key, 80_000);
    record_server_delivery_and_peer_timing(&binding, reinjection_key, 100_000);

    let (_frame_tx, frame_rx) = mpsc::channel(1);
    let path_stream = ReliablePathStream {
        stream_id,
        max_offset: u64::MAX,
        lane: TrafficClass::Throughput,
        underlay: original_key.underlay,
        max_frame_payload_bytes: reliable_relay_buffer_len(limits),
        output: ReliablePathStreamOutput::Switchable(binding.clone()),
        frames: frame_rx.into(),
    };
    let mut send_stream =
        ReliableSendStream::new_with_initial_max_offset(stream_id, limits, u64::MAX);
    let quantum = MAX_RELIABLE_SERVICE_QUANTUM_BYTES;
    for _ in 0..4 {
        let qualification_frame = send_stream
            .prepare_data(Bytes::from(vec![0x50; quantum]))
            .expect("prepare alternate qualification flight");
        send_stream
            .commit_prepared_data(&qualification_frame)
            .expect("commit alternate qualification flight");
        binding.record_original_flight(reinjection_key, &qualification_frame);
    }
    let qualification_ack = [OffsetRange {
        start: 0,
        end: (quantum * 4) as u64,
    }];
    let _ = send_stream.apply_ack(&qualification_ack);
    binding.release_normalized_acked_ranges(&qualification_ack);

    for _ in 0..9 {
        let frame = send_stream
            .prepare_data(Bytes::from(vec![0x51; quantum]))
            .expect("prepare sparse ACK-gap flight");
        send_stream
            .commit_prepared_data(&frame)
            .expect("commit sparse ACK-gap flight");
        binding.record_original_flight(original_key, &frame);
    }
    binding.age_original_flights_for_test(Duration::from_millis(150));
    let ack_frontier = (quantum * 5) as u64;
    let ack_ranges = [
        OffsetRange {
            start: 0,
            end: ack_frontier,
        },
        OffsetRange {
            start: (quantum * 6) as u64,
            end: (quantum * 7) as u64,
        },
        OffsetRange {
            start: (quantum * 8) as u64,
            end: (quantum * 9) as u64,
        },
        OffsetRange {
            start: (quantum * 10) as u64,
            end: (quantum * 11) as u64,
        },
        OffsetRange {
            start: (quantum * 12) as u64,
            end: (quantum * 13) as u64,
        },
    ];
    let validated_ack = begin_reliable_stream_ack(&send_stream, Some(0), ack_ranges.to_vec())
        .expect("validate sparse ACK-gap snapshot");
    let _ = send_stream.apply_validated_ack(&validated_ack);
    let mut authoritative_ack = AuthoritativeStreamAckSnapshot::default();
    update_reinjection_authoritative_ack_snapshot(
        &mut authoritative_ack,
        &validated_ack,
        &send_stream,
    );
    let modeled_path = PathSnapshot::new(PathId(1), UnderlayProtocol::Tcp, 500.0, 400_000_000.0);
    let slow_send_path = PathSnapshot::new(
        original_key.path_id,
        original_key.underlay,
        100.0,
        1_500_000.0,
    );
    let scored_frontier_bytes = adaptive_reliable_relay_reinjection_bytes(
        Some(slow_send_path),
        TrafficClass::Throughput,
        limits,
    )
    .min(path_stream.max_frame_payload_bytes);
    assert!(scored_frontier_bytes < quantum);

    let clock_sender = ServerResponseSenderService::new(SessionId(103), stream_id);
    let present = clock_sender
        .ack_gap_reinjection_path_snapshot(
            &path_stream,
            &send_stream,
            authoritative_ack.gaps(),
            scored_frontier_bytes,
        )
        .expect("exact-M owner timing remains observable with a target");
    assert!(present.target.is_some());
    assert!(present.owner_completion.is_some());
    let mut clock_progress = ReliableAckGapReinjectionProgress::default();
    let clock_observed_at = Instant::now();
    let _ = clock_progress.observe_recovery_timing(
        authoritative_ack.gaps(),
        true,
        Some(present.owner_recovery_timing),
        present.target.map(|target| target.completion),
        present.owner_completion,
        clock_observed_at,
    );
    let retained_owner_deadline = clock_progress
        .original_owner_recovery_deadline()
        .expect("first exact-M observation installs immutable owner fallback");
    reinjection_commands_for_clock_churn
        .try_enqueue_reinjection_frame(
            Frame::StreamData {
                stream_id,
                offset: u64::MAX - 1,
                payload: Bytes::from_static(b"full"),
            },
            TrafficClass::Throughput,
        )
        .expect("fill the only exact alternate after timing observation");
    record_server_delivery_and_peer_timing(&binding, original_key, 500_000);
    let absent = clock_sender
        .ack_gap_reinjection_path_snapshot(
            &path_stream,
            &send_stream,
            authoritative_ack.gaps(),
            scored_frontier_bytes,
        )
        .expect("target loss cannot erase exact-M owner timing");
    assert!(absent.target.is_none());
    let _ = clock_progress.observe_recovery_timing(
        authoritative_ack.gaps(),
        true,
        Some(absent.owner_recovery_timing),
        None,
        absent.owner_completion,
        Instant::now(),
    );
    assert_eq!(
        clock_progress.original_owner_recovery_deadline(),
        Some(retained_owner_deadline),
        "target disappearance and worse mutable owner metrics cannot postpone T_f",
    );
    let filler = try_recv_reliable_path_command(&mut reinjection_receivers)
        .expect("release exact alternate after target-loss observation");
    reinjection_receivers
        .release_pending_command_bytes(reliable_path_command_pending_bytes(&filler));
    let reappeared = clock_sender
        .ack_gap_reinjection_path_snapshot(
            &path_stream,
            &send_stream,
            authoritative_ack.gaps(),
            scored_frontier_bytes,
        )
        .expect("owner timing remains observable when target returns");
    assert!(reappeared.target.is_some());
    let _ = clock_progress.observe_recovery_timing(
        authoritative_ack.gaps(),
        true,
        Some(reappeared.owner_recovery_timing),
        reappeared.target.map(|target| target.completion),
        reappeared.owner_completion,
        Instant::now(),
    );
    assert_eq!(
        clock_progress.original_owner_recovery_deadline(),
        Some(retained_owner_deadline),
        "target reappearance cannot begin a later owner epoch",
    );
    record_server_delivery_and_peer_timing(&binding, original_key, 80_000);

    for zero_authority_limits in [
        MuxLimits::from(ResourceLimits {
            max_repair_bytes: 0,
            ..ResourceLimits::default()
        }),
        MuxLimits::from(ResourceLimits {
            max_path_flight_bytes: 0,
            ..ResourceLimits::default()
        }),
    ] {
        let mut zero_sender = ServerResponseSenderService::new(SessionId(103), stream_id);
        let mut zero_progress = ReliableAckGapReinjectionProgress::default();
        let zero = evaluate_server_data_ack_reinjection(
            &mut zero_sender,
            &path_stream,
            &send_stream,
            &mut zero_progress,
            &authoritative_ack,
            ack_frontier,
            Some(modeled_path),
            TrafficClass::Throughput,
            zero_authority_limits,
            stream_id,
        );
        assert_eq!(zero.frame_count, 0);
        assert_eq!(zero.queued, 0);
        assert_eq!(zero_progress.next_reinjection_deadline(), None);
        assert_eq!(zero_sender.live_owner_frontier_floor_deadline(), None);
    }

    let mut early_response_sender = ServerResponseSenderService::new_with_performance(
        SessionId(103),
        stream_id,
        MppPerformanceConfig {
            optional_reinjection_budget_percent: 100,
        },
    );
    let mut early_progress = ReliableAckGapReinjectionProgress::default();
    let early_observation = early_response_sender
        .ack_gap_reinjection_path_snapshot(
            &path_stream,
            &send_stream,
            authoritative_ack.gaps(),
            scored_frontier_bytes,
        )
        .expect("live response owner and measured alternate");
    let expected_owner_completion = early_observation
        .owner_snapshot
        .and_then(|snapshot| crate::scheduler::score_path(snapshot, TrafficClass::Throughput, 0))
        .filter(|score| score.eta_ms.is_finite())
        .map(|score| Duration::from_secs_f64(score.eta_ms.max(0.0) / 1000.0));
    assert_eq!(
        early_observation.owner_completion, expected_owner_completion,
        "the already-accepted response frontier must not be charged as a new payload a second time",
    );
    assert!(
        early_observation
            .target
            .map(|target| target.completion)
            .zip(early_observation.owner_completion)
            .is_some_and(|(alternate, owner)| alternate < owner),
        "the response integration fixture requires a completion-winning alternate",
    );
    let early = evaluate_server_data_ack_reinjection(
        &mut early_response_sender,
        &path_stream,
        &send_stream,
        &mut early_progress,
        &authoritative_ack,
        ack_frontier,
        Some(modeled_path),
        TrafficClass::Throughput,
        limits,
        stream_id,
    );
    assert!(
        early.queued > 0,
        "a completion-winning response alternate must not wait for fallback firing",
    );
    assert_eq!(
        early_response_sender.live_owner_frontier_floor_deadline(),
        None,
        "a pre-fallback structural response race must not consume the post-fallback successor epoch",
    );

    let mut response_sender = ServerResponseSenderService::new_with_performance(
        SessionId(103),
        stream_id,
        MppPerformanceConfig {
            optional_reinjection_budget_percent: 100,
        },
    );
    let mut progress = ReliableAckGapReinjectionProgress::default();

    binding.age_original_flights_for_test(Duration::from_secs(1));
    let frontier_frame = send_stream
        .retransmission_frames_for_ranges(authoritative_ack.gaps(), scored_frontier_bytes)
        .into_iter()
        .next()
        .expect("frontier repair frame");
    let mut blocked_response_sender = ServerResponseSenderService::new_with_performance(
        SessionId(103),
        stream_id,
        MppPerformanceConfig {
            optional_reinjection_budget_percent: 100,
        },
    );
    blocked_response_sender.record_delivered_data(quantum.saturating_mul(9));
    blocked_response_sender.enqueue_critical_reinjection_frame_with_cause(
        frontier_frame,
        RelaySendCause::AckGapReinjection,
    );
    let blocked_bytes = blocked_response_sender.bytes();
    let blocked = evaluate_server_data_ack_reinjection(
        &mut blocked_response_sender,
        &path_stream,
        &send_stream,
        &mut progress,
        &authoritative_ack,
        ack_frontier,
        Some(slow_send_path),
        TrafficClass::Throughput,
        limits,
        stream_id,
    );
    assert_eq!(
        blocked.frame_count, 1,
        "the target-bound live-owner transaction may plan only its ranked frontier quantum",
    );
    assert_eq!(
        blocked.queued, 0,
        "a blocked frontier quantum must not enqueue later service-window repairs"
    );
    assert_eq!(
        blocked_response_sender.bytes(),
        blocked_bytes,
        "later repair ranges must remain untouched until the frontier commits"
    );

    blocked_response_sender.clear_queued_work_for_test();
    let candidate_frames = stream_ack_gap_reinjection_frames_normalized(
        &send_stream,
        authoritative_ack.gaps(),
        quantum.saturating_mul(5),
        scored_frontier_bytes,
        true,
        true,
    );
    assert!(candidate_frames.len() >= 3);
    blocked_response_sender.enqueue_critical_reinjection_frame_with_cause(
        candidate_frames[1].clone(),
        RelaySendCause::AckGapReinjection,
    );
    let middle_blocked_bytes = blocked_response_sender.bytes();
    let middle_blocked = evaluate_server_data_ack_reinjection(
        &mut blocked_response_sender,
        &path_stream,
        &send_stream,
        &mut progress,
        &authoritative_ack,
        ack_frontier,
        Some(slow_send_path),
        TrafficClass::Throughput,
        limits,
        stream_id,
    );
    assert_eq!(
        middle_blocked.frame_count, 1,
        "an unscored suffix cannot join the live-owner frontier transaction",
    );
    assert_eq!(middle_blocked.queued, 1);
    assert_eq!(
        blocked_response_sender.bytes(),
        middle_blocked_bytes.saturating_add(scored_frontier_bytes),
        "a blocked middle response chunk may retain the committed frontier but must stop before later omitted ranges",
    );

    let outcome = evaluate_server_data_ack_reinjection(
        &mut response_sender,
        &path_stream,
        &send_stream,
        &mut progress,
        &authoritative_ack,
        ack_frontier,
        Some(slow_send_path),
        TrafficClass::Throughput,
        limits,
        stream_id,
    );

    assert_eq!(
        outcome.queued, 1,
        "one live-owner recovery decision may commit only the quantum it ranked",
    );
    assert_eq!(
        response_sender.bytes(),
        scored_frontier_bytes,
        "target Product headroom must not widen Apply beyond the ranked frontier quantum",
    );
    assert!(outcome.persistent_ready);
    assert!(progress.next_reinjection_deadline().is_some());
    let data_ack_outstanding_bytes = send_stream.reinjection_bytes();
    let dispatch = response_sender
        .dispatch_next_with_data_ack_outstanding(
            &path_stream,
            &mut send_stream,
            TrafficClass::Throughput,
            limits,
            data_ack_outstanding_bytes,
        )
        .expect("frontier repair dispatch");
    assert_eq!(dispatch.selected_path, Some(reinjection_key));
    assert!(matches!(
        try_recv_reliable_path_command(&mut reinjection_receivers),
        Some(ReliablePathCommand::SendFrame(Frame::StreamData {
            offset,
            payload,
            ..
        })) if offset == ack_frontier && payload.len() == scored_frontier_bytes
    ));
}

#[test]
fn draining_response_owner_retains_one_distinct_ack_gap_recovery_target() {
    let limits = MuxLimits::default();
    let stream_id = StreamId(104);
    let original_key = CarrierPathKey {
        underlay: UnderlayProtocol::Udp,
        path_id: PathId(0),
    };
    let reinjection_key = CarrierPathKey {
        // UDP accepts the local sender sample below as completion evidence.
        // A TCP target would require Product-derived receipt evidence and
        // would therefore contradict this test's measured-target premise.
        underlay: UnderlayProtocol::Udp,
        path_id: PathId(1),
    };
    let (original_commands, _original_receivers) = reliable_path_command_channels(8);
    let binding = ResponseStreamBinding::new(
        SessionId(104),
        original_key.underlay,
        original_key.path_id,
        original_commands.clone(),
        TrafficClass::Throughput,
    );
    let (reinjection_commands, _reinjection_receivers) = reliable_path_command_channels(8);
    assert_eq!(
        binding.attach(
            reinjection_key.underlay,
            reinjection_key.path_id,
            reinjection_commands,
            TrafficClass::Throughput,
        ),
        ResponseStreamAttachOutcome::Attached,
    );
    record_server_delivery_and_peer_timing(&binding, reinjection_key, 100_000);

    let (_frame_tx, frame_rx) = mpsc::channel(1);
    let path_stream = ReliablePathStream {
        stream_id,
        max_offset: u64::MAX,
        lane: TrafficClass::Throughput,
        underlay: original_key.underlay,
        max_frame_payload_bytes: reliable_relay_buffer_len(limits),
        output: ReliablePathStreamOutput::Switchable(binding.clone()),
        frames: frame_rx.into(),
    };
    let mut send_stream =
        ReliableSendStream::new_with_initial_max_offset(stream_id, limits, u64::MAX);
    let quantum = MAX_RELIABLE_SERVICE_QUANTUM_BYTES;
    let frame = send_stream
        .prepare_data(Bytes::from(vec![0x52; quantum * 2]))
        .expect("prepare response flight");
    send_stream
        .commit_prepared_data(&frame)
        .expect("commit response flight");
    binding.record_original_flight(original_key, &frame);
    binding.age_original_flights_for_test(Duration::from_secs(1));

    let ack_ranges = vec![OffsetRange {
        start: quantum as u64,
        end: (quantum * 2) as u64,
    }];
    let validated_ack = begin_reliable_stream_ack(&send_stream, Some(0), ack_ranges)
        .expect("validate later response range");
    let _ = send_stream.apply_validated_ack(&validated_ack);
    let mut authoritative_ack = AuthoritativeStreamAckSnapshot::default();
    update_reinjection_authoritative_ack_snapshot(
        &mut authoritative_ack,
        &validated_ack,
        &send_stream,
    );

    original_commands.begin_path_drain();
    let target_snapshot = PathSnapshot::new(
        reinjection_key.path_id,
        reinjection_key.underlay,
        100.0,
        100_000_000.0,
    );
    let mut response_sender = ServerResponseSenderService::new_with_performance(
        SessionId(104),
        stream_id,
        MppPerformanceConfig {
            optional_reinjection_budget_percent: 5,
        },
    );
    let mut progress = ReliableAckGapReinjectionProgress::default();
    let outcome = evaluate_server_data_ack_reinjection(
        &mut response_sender,
        &path_stream,
        &send_stream,
        &mut progress,
        &authoritative_ack,
        0,
        Some(target_snapshot),
        TrafficClass::Throughput,
        limits,
        stream_id,
    );

    assert!(
        outcome.has_multipath_alternative,
        "the one healthy output is a distinct structural target after excluding the draining owner",
    );
    assert!(outcome.has_measured_target);
    assert!(outcome.persistent_ready);
    assert!(outcome.queued > 0);
}

#[test]
fn persistent_tail_reinjection_preserves_original_flight_attribution() {
    let limits = MuxLimits::default();
    let stream_id = StreamId(100);
    let original_key = CarrierPathKey {
        underlay: UnderlayProtocol::Tcp,
        path_id: PathId(0),
    };
    let alternative_key = CarrierPathKey {
        underlay: UnderlayProtocol::Tcp,
        path_id: PathId(1),
    };
    let (original_commands, _original_receivers) = reliable_path_command_channels(8);
    let binding = ResponseStreamBinding::new(
        SessionId(100),
        original_key.underlay,
        original_key.path_id,
        original_commands,
        TrafficClass::Throughput,
    );
    let (alternative_commands, _alternative_receivers) = reliable_path_command_channels(8);
    assert_eq!(
        binding.attach(
            alternative_key.underlay,
            alternative_key.path_id,
            alternative_commands,
            TrafficClass::Throughput,
        ),
        ResponseStreamAttachOutcome::Attached
    );

    let (_frame_tx, frame_rx) = mpsc::channel(1);
    let path_stream = ReliablePathStream {
        stream_id,
        max_offset: u64::MAX,
        lane: TrafficClass::Throughput,
        underlay: original_key.underlay,
        max_frame_payload_bytes: reliable_relay_buffer_len(limits),
        output: ReliablePathStreamOutput::Switchable(binding.clone()),
        frames: frame_rx.into(),
    };
    let mut send_stream =
        ReliableSendStream::new_with_initial_max_offset(stream_id, limits, u64::MAX);
    let reinjection_debt = reliable_relay_buffer_len(limits).saturating_mul(4);
    let mut remaining = reinjection_debt;
    while remaining > 0 {
        let chunk = remaining.min(reliable_relay_buffer_len(limits));
        let frame = send_stream
            .send_data(Bytes::from(vec![0x43; chunk]))
            .expect("seed original-transmission path data");
        binding.record_original_flight(original_key, &frame);
        remaining = remaining.saturating_sub(chunk);
    }
    let ack_ranges = [OffsetRange {
        start: 0,
        end: 1024,
    }];
    let _ = send_stream.apply_ack(&ack_ranges);
    assert!(
        send_stream.reinjection_bytes() > reliable_relay_buffer_len(limits),
        "test must cover a retained tail larger than one bounded reinjection event"
    );

    let mut response_sender = ServerResponseSenderService::new_with_performance(
        SessionId(100),
        stream_id,
        MppPerformanceConfig {
            optional_reinjection_budget_percent: 5,
        },
    );
    response_sender.record_delivered_data(1024);

    path_stream.release_normalized_acked_ranges(&ack_ranges);
    age_retained_response_originals_for_test(&binding, &path_stream, &send_stream);
    let outcome = enqueue_live_response_retained_frontier_reinjection(
        &mut response_sender,
        &path_stream,
        &send_stream,
        path_stream.max_frame_payload_bytes,
        ResponseRetainedFrontierPhase::Active,
        limits,
        Instant::now(),
    );

    assert_eq!(
        outcome.queued, 1,
        "a persistent original-transmission stall should reinject the lowest blocked range on an alternate output without changing original-flight attribution"
    );
    assert!(!outcome.pending);
    let first_unacknowledged_byte = Frame::StreamData {
        stream_id,
        offset: 1024,
        payload: Bytes::from_static(&[0]),
    };
    let original_outputs =
        binding.original_flight_outputs_overlapping_frame(&first_unacknowledged_byte);
    assert_eq!(original_outputs.len(), 1);
    assert_eq!(original_outputs[0].0, original_key);
    assert!(
        binding.has_output_incarnation(original_outputs[0].0, original_outputs[0].1),
        "reinjection must not rewrite exact original-output attribution",
    );
}

#[test]
fn retained_frontier_custody_hold_survives_partial_ack_and_releases_on_native_loss() {
    use crate::model::timing::OrderedCarrierCustodyMark;
    use crate::runtime::path::native_commitment::tests::fixture as native_fixture;
    use quinn::{SendStreamCustody, SendStreamDelivery, SendStreamProgress};

    let limits = MuxLimits::default();
    let stream_id = StreamId(101);
    let quic_key = CarrierPathKey {
        underlay: UnderlayProtocol::Udp,
        path_id: PathId(0),
    };
    let tcp_key = CarrierPathKey {
        underlay: UnderlayProtocol::Tcp,
        path_id: PathId(1),
    };
    let (quic_commands, mut quic_receivers) = reliable_path_command_channels(8);
    let (commitment, native) = native_fixture();
    quic_receivers
        .bind_native_commitment(commitment.clone())
        .expect("bind native QUIC commitment");
    let binding = ResponseStreamBinding::new(
        SessionId(101),
        quic_key.underlay,
        quic_key.path_id,
        quic_commands,
        TrafficClass::Throughput,
    );
    let (tcp_commands, _tcp_receivers) = reliable_path_command_channels(8);
    assert_eq!(
        binding.attach(
            tcp_key.underlay,
            tcp_key.path_id,
            tcp_commands,
            TrafficClass::Throughput,
        ),
        ResponseStreamAttachOutcome::Attached
    );
    let quic_instance = binding
        .output_path_instance_for_test(quic_key)
        .expect("QUIC owner output instance");

    let (_frame_tx, frame_rx) = mpsc::channel(1);
    let path_stream = ReliablePathStream {
        stream_id,
        max_offset: u64::MAX,
        lane: TrafficClass::Throughput,
        underlay: quic_key.underlay,
        max_frame_payload_bytes: reliable_relay_buffer_len(limits),
        output: ReliablePathStreamOutput::Switchable(binding.clone()),
        frames: frame_rx.into(),
    };
    let mut send_stream =
        ReliableSendStream::new_with_initial_max_offset(stream_id, limits, u64::MAX);
    let first = send_stream
        .send_data(Bytes::from(vec![0x11; 4096]))
        .expect("seed first frame");
    let second = send_stream
        .send_data(Bytes::from(vec![0x22; 4096]))
        .expect("seed second frame");
    binding.record_original_flight(quic_key, &first);
    binding.record_original_flight(quic_key, &second);

    let mut native_end = 0u64;
    for frame in [&first, &second] {
        let Frame::StreamData { payload, .. } = frame else {
            unreachable!()
        };
        native_end += payload.len() as u64 + 64;
        native.publish(Ok(SendStreamProgress {
            accepted_end: native_end,
            first_unpacketized: native_end,
        }));
        commitment.record_written(std::slice::from_ref(frame));
    }
    binding.mark_original_custody_for_test(OrderedCarrierCustodyMark {
        instance: quic_instance,
        fifo_end: 8192,
    });

    let ack_ranges = [OffsetRange {
        start: 0,
        end: 4096,
    }];
    let _ = send_stream.apply_ack(&ack_ranges);
    path_stream.release_normalized_acked_ranges(&ack_ranges);
    age_retained_response_originals_for_test(&binding, &path_stream, &send_stream);

    let now = Instant::now() + Duration::from_millis(50);
    // Publish live progressing QUIC custody with no native loss yet.
    native.publish_custody(SendStreamCustody {
        delivery: SendStreamDelivery {
            prefix_acked_at: None,
            accepted_end: native_end,
            acked_end: 4096 + 64,
            acked_at: Some(now - Duration::from_millis(1)),
            lost_at: None,
        },
        min_rtt: Duration::from_millis(10),
    });

    let mut response_sender = ServerResponseSenderService::new_with_performance(
        SessionId(101),
        stream_id,
        MppPerformanceConfig {
            optional_reinjection_budget_percent: 5,
        },
    );
    response_sender.record_delivered_data(4096);
    response_sender.enqueue_data_for_lane(
        Bytes::from_static(b"bulk source waiting"),
        TrafficClass::Throughput,
    );

    let held = enqueue_live_response_retained_frontier_reinjection(
        &mut response_sender,
        &path_stream,
        &send_stream,
        path_stream.max_frame_payload_bytes,
        ResponseRetainedFrontierPhase::Active,
        limits,
        now,
    );
    assert_eq!(
        held.queued, 0,
        "progressing bulk custody holds optional repair"
    );
    assert!(
        held.held_by_custody,
        "a live custody hold reports held_by_custody for urgent source-drain wakes"
    );
    assert!(held.owner_fallback_deadline.is_some_and(|at| at > now));
    let stamp_while_held = binding
        .admission_and_custody_stamp()
        .expect("stamp while custody is live");

    // A partial receipt in the next transaction changes the native ACK
    // position but leaves the loss revision and the admission stamp alone.
    let partial = SendStreamCustody {
        delivery: SendStreamDelivery {
            prefix_acked_at: None,
            accepted_end: native_end,
            acked_end: 4096 + 64 + 1,
            acked_at: Some(now),
            lost_at: None,
        },
        min_rtt: Duration::from_millis(10),
    };
    native.publish_custody(partial);
    assert_eq!(
        binding.admission_and_custody_stamp(),
        Some(stamp_while_held)
    );

    // The next visit must reject the cached hold after this stream's loss.
    native.publish_custody(SendStreamCustody {
        delivery: SendStreamDelivery {
            lost_at: Some(now),
            ..partial.delivery
        },
        ..partial
    });
    let stamp_after_loss = binding
        .admission_and_custody_stamp()
        .expect("stamp after native loss");
    assert_eq!(
        stamp_after_loss.0, stamp_while_held.0,
        "native QUIC packet loss must not bust advisory admission_state_stamp"
    );
    assert_ne!(
        stamp_after_loss.1, stamp_while_held.1,
        "native QUIC loss must immediately invalidate per-stream custody revision"
    );
    let rescued = enqueue_live_response_retained_frontier_reinjection(
        &mut response_sender,
        &path_stream,
        &send_stream,
        path_stream.max_frame_payload_bytes,
        ResponseRetainedFrontierPhase::Active,
        limits,
        now,
    );
    assert!(!rescued.held_by_custody);
    assert_eq!(
        rescued.queued, 1,
        "native loss abstention must release the custody hold immediately"
    );
}

#[test]
fn admission_state_stamp_invalidates_on_peer_round_trip_record_and_replacement() {
    use crate::runtime::path::peer_round_trip::PeerRoundTripSource;

    let key = CarrierPathKey {
        underlay: UnderlayProtocol::Tcp,
        path_id: PathId(91),
    };
    let (commands, _receivers) = reliable_path_command_channels(8);
    let binding = ResponseStreamBinding::new(
        SessionId(102),
        key.underlay,
        key.path_id,
        commands,
        TrafficClass::Throughput,
    );
    let stamp_initial = binding
        .admission_state_stamp()
        .expect("single-output binding stamp");
    let peer_timing = binding.set_output_peer_timing_for_test(key, 40.0, 5.0);
    let stamp_after_install = binding
        .admission_state_stamp()
        .expect("stamp after installing peer timing");
    assert_ne!(
        stamp_after_install, stamp_initial,
        "attaching a PeerRoundTrip reader must change admission_state_stamp"
    );

    peer_timing.record(
        Duration::from_millis(120),
        Instant::now() + Duration::from_millis(10),
        PeerRoundTripSource::Heartbeat,
    );
    let stamp_after_record = binding
        .admission_state_stamp()
        .expect("stamp after PeerRoundTrip::record");
    assert_ne!(
        stamp_after_record, stamp_after_install,
        "recording a fresh TCP PeerRoundTrip heartbeat must invalidate admission_state_stamp immediately"
    );

    let _replacement = binding.set_output_peer_timing_for_test(key, 40.0, 5.0);
    let stamp_after_replace = binding
        .admission_state_stamp()
        .expect("stamp after replacing peer timing");
    assert_ne!(
        stamp_after_replace, stamp_after_record,
        "replacing PeerRoundTrip with a fresh instance must also invalidate admission_state_stamp"
    );
}

#[test]
fn tcp_multipath_progress_timer_stays_enabled_with_reinjection_alternatives() {
    assert!(reliable_relay_recv_progress_timer_enabled(
        UnderlayProtocol::Udp,
        false,
    ));
    assert!(reliable_relay_recv_progress_timer_enabled(
        UnderlayProtocol::Tcp,
        true,
    ));
    assert!(!reliable_relay_recv_progress_timer_enabled(
        UnderlayProtocol::Tcp,
        false,
    ));
}

#[test]
fn subthreshold_receive_tail_retains_one_existing_ack_deadline() {
    let limits = MuxLimits::default();
    let mut recv_stream = ReliableRecvStream::new(StreamId(25), limits);
    let mut progress = ReliableRecvProgress::default();
    recv_stream
        .receive_data(0, Bytes::from_static(b"first"))
        .expect("first validation input");
    assert!(progress.should_send_ack(&recv_stream, None, TrafficClass::Throughput, limits, true,));
    assert!(!progress.ack_update_pending());

    recv_stream
        .receive_data(5, Bytes::from_static(b"tail"))
        .expect("validation tail");
    assert!(
        !progress.should_send_ack(&recv_stream, None, TrafficClass::Throughput, limits, false,)
    );
    assert!(progress.ack_update_pending());
    assert!(progress.should_send_ack(&recv_stream, None, TrafficClass::Throughput, limits, true,));
    assert!(!progress.ack_update_pending());
}

// Diagnostic of current behavior; refusal assertions are not permanent policy.
// Shared real Product/registry producer; no native socket, QUIC, or H3 claim.
// One-byte duplex capacity is the smallest deterministic partial-write device:
// two source bytes produce an observed successful prefix followed by Pending.
// The existing one-second relay-fixture settlement guard is unchanged in meaning.
//
// Controlled event order after the first target write parks:
//   ACK(actual response Original), DATA("cd"), PathDetached(exact old owner).
// The second pending target write is a barrier proving that ACK has been applied
// and DATA removed from input; the only remaining input is then PathDetached.

// All source/registry/ACK producers are real. The one-byte duplex forces actual
// partial write + Pending; it is test scheduling geometry, not production policy.
// ACK attribution is deliberately staged before requesting detach, so its real
// flight release is observed while the exact output exists. This test does not
// claim a same-poll snapshot of ACK-before-detach when both events were prequeued.
// Existing registry FIFO coverage supplies that separate ordering assertion.

#[tokio::test]
async fn server_target_backpressure_services_ack_and_detach_before_target_delivery() {
    use crate::protocol::{StreamAttachmentPhase, StreamReturnPlan};
    use crate::runtime::path::prepared::PreparedOriginalClaim;
    use std::future::{Future, poll_fn};
    use std::pin::Pin;
    use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
    use std::task::{Context, Poll};

    struct ScriptedReader {
        receiver: tokio::sync::mpsc::UnboundedReceiver<Bytes>,
        remainder: Option<Bytes>,
        bytes_read: Arc<AtomicUsize>,
        pending_observed: Arc<AtomicBool>,
    }
    impl AsyncRead for ScriptedReader {
        fn poll_read(
            mut self: Pin<&mut Self>,
            cx: &mut Context<'_>,
            buffer: &mut tokio::io::ReadBuf<'_>,
        ) -> Poll<std::io::Result<()>> {
            if buffer.remaining() == 0 {
                return Poll::Ready(Ok(()));
            }
            let bytes = match self.remainder.take() {
                Some(bytes) => bytes,
                None => match Pin::new(&mut self.receiver).poll_recv(cx) {
                    Poll::Pending => {
                        self.pending_observed.store(true, Ordering::Release);
                        return Poll::Pending;
                    }
                    Poll::Ready(None) => return Poll::Ready(Ok(())),
                    Poll::Ready(Some(bytes)) => bytes,
                },
            };
            let count = buffer.remaining().min(bytes.len());
            buffer.put_slice(&bytes[..count]);
            self.bytes_read.fetch_add(count, Ordering::Release);
            if count < bytes.len() {
                self.remainder = Some(bytes.slice(count..));
            }
            Poll::Ready(Ok(()))
        }
    }

    struct WriteObserved {
        inner: tokio::io::DuplexStream,
        reader: ScriptedReader,
        accepted: Arc<AtomicUsize>,
        pending_polls: Arc<AtomicUsize>,
        flushed: Arc<AtomicUsize>,
        binding: Arc<ResponseStreamBinding>,
        receive_window: u64,
    }
    impl WriteObserved {
        fn assert_credit_follows_flush(&self) {
            let grant = self
                .binding
                .feedback_status()
                .max_data
                .published_offset
                .expect("the successful target already has an advertised grant");
            assert!(
                grant <= self.receive_window + self.flushed.load(Ordering::Acquire) as u64,
                "published receive credit outran the actual successful target flush"
            );
        }
    }
    impl AsyncRead for WriteObserved {
        fn poll_read(
            mut self: Pin<&mut Self>,
            cx: &mut Context<'_>,
            buffer: &mut tokio::io::ReadBuf<'_>,
        ) -> Poll<std::io::Result<()>> {
            Pin::new(&mut self.reader).poll_read(cx, buffer)
        }
    }
    impl AsyncWrite for WriteObserved {
        fn poll_write(
            mut self: Pin<&mut Self>,
            cx: &mut Context<'_>,
            bytes: &[u8],
        ) -> Poll<std::io::Result<usize>> {
            self.assert_credit_follows_flush();
            let result = Pin::new(&mut self.inner).poll_write(cx, bytes);
            match &result {
                Poll::Ready(Ok(bytes)) => {
                    self.accepted.fetch_add(*bytes, Ordering::Release);
                }
                Poll::Pending => {
                    self.pending_polls.fetch_add(1, Ordering::Release);
                }
                Poll::Ready(Err(_)) => {}
            }
            result
        }
        fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<std::io::Result<()>> {
            self.assert_credit_follows_flush();
            let result = Pin::new(&mut self.inner).poll_flush(cx);
            if matches!(result, Poll::Ready(Ok(()))) {
                self.flushed
                    .store(self.accepted.load(Ordering::Acquire), Ordering::Release);
            }
            result
        }
        fn poll_shutdown(
            mut self: Pin<&mut Self>,
            cx: &mut Context<'_>,
        ) -> Poll<std::io::Result<()>> {
            Pin::new(&mut self.inner).poll_shutdown(cx)
        }
    }

    // Drive the real actor and inspect a synchronous producer observation after
    // its poll. Pending is never inferred from a sleep or an elapsed deadline.
    async fn drive_until<F, T>(mut relay: Pin<&mut F>, ready: impl Fn() -> bool)
    where
        F: Future<Output = T>,
        T: std::fmt::Debug,
    {
        poll_fn(|cx| {
            if ready() {
                return Poll::Ready(());
            }
            if let Poll::Ready(result) = relay.as_mut().poll(cx) {
                panic!("open Product unexpectedly completed: {result:?}");
            }
            if ready() {
                Poll::Ready(())
            } else {
                Poll::Pending
            }
        })
        .await;
    }

    tokio::time::timeout(Duration::from_secs(1), async {
        let limits = MuxLimits::default();
        let session_id = SessionId(718);
        let stream_id = StreamId(718);
        let lane = TrafficClass::Throughput;
        let id = crate::product::OutboundId::parse("test-direct").expect("outbound");
        let outbound_registry = RuntimeOutboundRegistry::compile(
            [RuntimeOutboundLeaf::Local {
                id: id.clone(),
                config: OutboundConfig::Direct,
                connect_timeout: Duration::from_secs(1),
                native_sockets: Arc::new(crate::transport::SystemNativeSocketConfigurator),
            }], &[], crate::runtime::outbound_registry::test_dns_generation(),
        ).expect("registry");
        let router = ClientIngressRouter::new(
            &ProductPolicyConfig {
                generation: 1,
                routes: vec![RouteRuleSpec::new(
                    RuleId::parse("default").expect("route ID"),
                    RouteMatchSpec::default(),
                    RouteAction::allow_restricted(
                        EgressAction::Outbound(id), None, InitialDemand::Automatic,
                    ),
                )],
            }, outbound_registry,
        ).expect("router");
        let context = ServerReliableRelayContext {
            router,
            inbound: InboundId::parse("test-inbound").expect("inbound"),
            performance: MppPerformanceConfig::default(),
            mux_limits: limits,
            max_response_prefetch_bytes: Some(64),
            max_paths_per_session: ResourceLimits::default().max_paths,
            // As in the existing lifecycle fixture, expiry must not supply the
            // observed detach completion. No Product idle timeout is installed.
            session_retention_timeout: Duration::from_secs(60),
            flow_idle_timeout: None,
            telemetry: RuntimeTelemetry::new(1),
        };
        let (registry, mut accepted_rx) = ServerReliableStreamRegistry::new_accepting_with_limits(
            limits, ResourceLimits::default().max_paths,
        );
        let port = registry.path_port();
        let registration = port.register_test_carrier_path(
            session_id, UnderlayProtocol::Tcp, PathId(0), ServerLocalPathProperties::default(),
        );
        let key = CarrierPathKey { underlay: registration.underlay(), path_id: registration.path_id() };
        let path_instance = registration.path_instance_id();
        let target = TargetAddr::Ip("127.0.0.1:443".parse().expect("target identity"));
        let open = |commands, phase| ServerStreamOpenRequest {
            session_id,
            stream_id,
            target: target.clone(),
            initial_demand: StreamDemandHint::Throughput,
            return_plan: StreamReturnPlan { phase, ..Default::default() },
            attachment: ServerStreamPathAttachment {
                path_registration: registration.clone(), commands,
                max_frame_payload_bytes: limits.max_payload_bytes,
            },
            mux_limits: limits,
        };
        let (commands, mut receiver) = reliable_path_command_channels(8);
        assert!(matches!(
            port.open_or_attach(open(commands, StreamAttachmentPhase::Create)).await.unwrap(),
            ServerStreamOpenOutcome::New(_),
        ));
        let zero = recv_reliable_path_command(&mut receiver).await.expect("initial acceptance");
        receiver.release_pending_command_bytes(reliable_path_command_pending_bytes(&zero));
        assert!(matches!(zero, ReliablePathCommand::SendFrame(Frame::StreamMaxData {
            stream_id: id, max_offset: 0,
        }) if id == stream_id));
        let mut accepted = accepted_rx.recv().await.expect("accepted Product");
        let retirement = accepted.supervise();
        let send_buffer = accepted.session_send_buffer();
        // Leave one bounded source-read window for the relay while occupying the
        // rest with a real session permit. This exercises actual refund and
        // cancellation behavior at the production reserve/read boundary.
        let available_for_source = 4;
        assert!(send_buffer.limit_bytes() > available_for_source);
        let held_bytes = send_buffer.limit_bytes() - available_for_source;
        let mut held_waiter = send_buffer.subscribe();
        let held_permit = send_buffer.reserve(&mut held_waiter, held_bytes).await;
        assert_eq!(held_permit.bytes(), held_bytes);
        let mut path_stream = accepted.take_stream();
        let ReliablePathStreamOutput::Switchable(binding) = &path_stream.output else {
            panic!("registry-backed Product output");
        };
        let binding = binding.clone();
        let old = binding.sender_path_targets(lane, 1)[0].observation;
        assert_eq!(old.path_instance_id, path_instance);
        drop(accepted);

        // Supply the ordinary successful-target request grant, exactly as the
        // existing WriteObserved relay-body fixture does. Response credit is a
        // real routed peer frame, not a send-state mutation.
        let initial_grant = reliable_stream_initial_advertised_window_bytes(key.underlay, lane, limits);
        assert!(initial_grant >= 4);
        assert_eq!(path_stream.publish_max_data(initial_grant).max_data.published_offset, Some(initial_grant));
        port.route_frame(&registration, stream_id, Frame::StreamMaxData { stream_id, max_offset: 64 })
            .await.expect("peer permits the bounded actual response reads");
        let (source_tx, source_rx) = tokio::sync::mpsc::unbounded_channel();
        source_tx.send(Bytes::from_static(b"r")).expect("first ready target chunk");
        source_tx.send(Bytes::from_static(b"s")).expect("second ready target chunk");
        let source_bytes_read = Arc::new(AtomicUsize::new(0));
        let source_pending = Arc::new(AtomicBool::new(false));
        let (mut application, relay_side) = tokio::io::duplex(1);
        let written = Arc::new(AtomicUsize::new(0));
        let pending = Arc::new(AtomicUsize::new(0));
        let flushed = Arc::new(AtomicUsize::new(0));
        let mut close = ServerRelayClose { sent: false, lane };
        let mut relay = Box::pin(relay_reliable_stream_body(
            WriteObserved {
                inner: relay_side,
                reader: ScriptedReader {
                    receiver: source_rx,
                    remainder: None,
                    bytes_read: source_bytes_read.clone(),
                    pending_observed: source_pending.clone(),
                },
                accepted: written.clone(), pending_polls: pending.clone(),
                flushed: flushed.clone(), binding: binding.clone(), receive_window: initial_grant,
            },
            &mut path_stream, &context, session_id, send_buffer.clone(), &mut close,
        ));

        // Claim actual prepared Originals before waking the source again. The
        // asserted output bytes are independent of how many reads this actor's
        // current item budget schedules in a single selection.
        let mut originals = Vec::new();
        let mut response_bytes = Vec::new();
        while response_bytes.len() < 2 {
            let command = tokio::select! {
                result = relay.as_mut() => panic!("response source Product ended: {result:?}"),
                command = recv_reliable_path_command(&mut receiver) => command.expect("response command"),
            };
            if let ReliablePathCommand::PreparedOriginal(work) = command {
                let ready = receiver.writer_ready_boundary(work.path_instance_id()).expect("idle writer boundary");
                match work.try_claim(ready) {
                    PreparedOriginalClaim::Claimed { frame, .. } => {
                        let bytes = receiver.register_claimed_writer_frame(&frame);
                        receiver.release_pending_command_bytes(bytes);
                        // The real writer requeues the coalesced source notice
                        // after staging each successful claim. This fixture
                        // completes the claimed frame immediately, so preserve
                        // that transition before waiting for the next source
                        // chunk.
                        work.requeue();
                        let Frame::StreamData { stream_id: id, offset, payload } = &frame else {
                            panic!("prepared response claim is DATA");
                        };
                        assert_eq!(*id, stream_id);
                        assert_eq!(*offset, response_bytes.len() as u64);
                        assert_eq!(binding.original_flight_outputs_overlapping_frame(&frame), vec![(key, old.incarnation)]);
                        response_bytes.extend_from_slice(payload);
                        originals.push(frame);
                    }
                    PreparedOriginalClaim::Busy(wait) => {
                        receiver.defer_prepared_work(work, wait);
                    }
                    PreparedOriginalClaim::Blocked(wait) => {
                        receiver.defer_prepared_work(work, wait);
                    }
                    PreparedOriginalClaim::Empty => {}
                    PreparedOriginalClaim::CarrierFailed(error) => panic!("fixture carrier: {error}"),
                    PreparedOriginalClaim::RecoveryQueued => panic!("no earlier recovery source"),
                }
            } else {
                receiver.release_pending_command_bytes(reliable_path_command_pending_bytes(&command));
                assert!(!matches!(command, ReliablePathCommand::SendFrame(Frame::StreamData { .. })));
            }
        }
        assert_eq!(response_bytes, b"rs");

        // Wait for the real source to report Pending before waking it. This is a
        // reader event, not a presumed number of inner or outer polls. The held
        // session quota leaves at most two bytes for the next successful read.
        drive_until(relay.as_mut(), || source_pending.load(Ordering::Acquire)).await;
        assert_eq!(source_bytes_read.load(Ordering::Acquire), 2);
        source_tx.send(Bytes::from_static(b"xy")).expect("wake the outer source read");
        let third_original: Frame = loop {
            let command = tokio::select! {
                result = relay.as_mut() => panic!("response source Product ended: {result:?}"),
                command = recv_reliable_path_command(&mut receiver) => command.expect("response command"),
            };
            if let ReliablePathCommand::PreparedOriginal(work) = command {
                let ready = receiver.writer_ready_boundary(work.path_instance_id()).expect("idle writer boundary");
                match work.try_claim(ready) {
                    PreparedOriginalClaim::Claimed { frame, .. } => {
                        let bytes = receiver.register_claimed_writer_frame(&frame);
                        receiver.release_pending_command_bytes(bytes);
                        work.requeue();
                        let Frame::StreamData { stream_id: id, offset, payload } = &frame else {
                            panic!("prepared response claim is DATA");
                        };
                        assert_eq!((*id, *offset, payload.as_ref()), (stream_id, 2, b"xy".as_slice()));
                        assert_eq!(binding.original_flight_outputs_overlapping_frame(&frame), vec![(key, old.incarnation)]);
                        break frame;
                    }
                    PreparedOriginalClaim::Busy(wait) => receiver.defer_prepared_work(work, wait),
                    PreparedOriginalClaim::Blocked(wait) => receiver.defer_prepared_work(work, wait),
                    PreparedOriginalClaim::Empty => {}
                    PreparedOriginalClaim::CarrierFailed(error) => panic!("fixture carrier: {error}"),
                    PreparedOriginalClaim::RecoveryQueued => panic!("no earlier recovery source"),
                }
            } else {
                receiver.release_pending_command_bytes(reliable_path_command_pending_bytes(&command));
                assert!(!matches!(command, ReliablePathCommand::SendFrame(Frame::StreamData { .. })));
            }
        };
        originals.push(third_original);
        assert_eq!(source_bytes_read.load(Ordering::Acquire), 4,
            "the real relay resumes from the source wake within its two-byte session allowance");

        let mut peer = ReliableRecvStream::new_with_initial_max_offset(stream_id, limits, 64);
        let mut delivered_bytes = Vec::new();
        for frame in &originals {
            let Frame::StreamData { offset, payload, .. } = frame else { unreachable!() };
            let delivered = peer.receive_data(*offset, payload.clone()).expect("peer receives real response");
            delivered_bytes.extend_from_slice(&delivered.delivered.concat());
        }
        assert_eq!(delivered_bytes, b"rsxy");
        let response_ack = peer.ack_frames().into_iter().next().expect("actual peer receipt");

        port.route_frame(&registration, stream_id, Frame::StreamData {
            stream_id, offset: 0, payload: Bytes::from_static(b"ab"),
        }).await.expect("first request batch");
        drive_until(relay.as_mut(), || pending.load(Ordering::Acquire) > 0).await;
        assert_eq!(written.load(Ordering::Acquire), 1, "actual partial target write");

        assert_eq!(flushed.load(Ordering::Acquire), 0);
        assert_eq!(binding.feedback_status().max_data.published_offset, Some(initial_grant),
            "a partial native write does not release the request window");

        // Stage the real ACK alone. Its actual flight release is observable while
        // the exact old output still exists, without racing detach destruction.
        // This proves ACK service under a Pending target write. The registry's
        // existing queued_ack_precedes_following_path_detach_at_stream_actor test
        // separately checks FIFO when ACK and detach are already queued together.
        port.route_frame(&registration, stream_id, response_ack).await.expect("actual response ACK");
        drive_until(relay.as_mut(), || originals.iter().all(|frame| binding.original_flight_outputs_overlapping_frame(frame).is_empty())).await;
        assert!(binding.has_output_incarnation(key, old.incarnation),
            "the ACK releases the real Original while its exact output still exists");
        assert!(source_pending.load(Ordering::Acquire),
            "the scripted source reported Pending before the later Ready wake");
        assert_eq!(written.load(Ordering::Acquire), 1, "target reads are still withheld");
        assert_eq!(flushed.load(Ordering::Acquire), 0);
        assert_eq!(binding.feedback_status().max_data.published_offset, Some(initial_grant));

        // Keep earlier DATA ahead of detach. The actor must admit it into the
        // existing receive envelope and advance lifecycle while the original
        // partially written target prefix remains owned and blocked.
        port.route_frame(&registration, stream_id, Frame::StreamData {
            stream_id, offset: 2, payload: Bytes::from_static(b"cd"),
        }).await.expect("earlier DATA before retirement");
        port.detach_path(&registration, stream_id).expect("exact output retirement");
        assert!(!binding.has_live_output());
        assert!(binding.has_output_incarnation(key, old.incarnation));
        drive_until(relay.as_mut(), || !binding.has_output_incarnation(key, old.incarnation)).await;
        assert_eq!(written.load(Ordering::Acquire), 1,
            "ordered retirement cannot depend on the target consuming another byte");
        assert_eq!(flushed.load(Ordering::Acquire), 0);
        assert_eq!(binding.feedback_status().max_data.published_offset, Some(initial_grant),
            "DATA receipt and completed lifecycle do not manufacture receive credit");
        assert!(originals.iter().all(|frame| binding.original_flight_outputs_overlapping_frame(frame).is_empty()));

        let (replacement, mut replacement_receiver) = reliable_path_command_channels(8);
        assert!(matches!(
            port.open_or_attach(open(replacement, StreamAttachmentPhase::Ordinary)).await.unwrap(),
            ServerStreamOpenOutcome::Existing(_),
        ), "the same physical registration admits a fresh owner while target write remains Pending");
        let fresh = binding.sender_path_targets(lane, 1)[0].observation;
        assert_eq!(fresh.path_instance_id, path_instance);
        assert_ne!(fresh.incarnation, old.incarnation);
        assert_eq!(written.load(Ordering::Acquire), 1);
        assert_eq!(flushed.load(Ordering::Acquire), 0);
        assert_eq!(binding.feedback_status().max_data.published_offset, Some(initial_grant));
        assert!(originals.iter().all(|frame| binding.original_flight_outputs_overlapping_frame(frame).is_empty()),
            "fresh output cannot inherit acknowledged predecessor flight");

        // Existing attachment replay carries the real cumulative request receipt
        // onto the fresh output, still without any target-delivery credit.
        let mut request_receipt = None;
        while let Some(command) = try_recv_reliable_path_command(&mut replacement_receiver) {
            replacement_receiver.release_pending_command_bytes(reliable_path_command_pending_bytes(&command));
            match command {
                ReliablePathCommand::SendFrame(Frame::StreamAck { stream_id: id, ranges, .. }) if id == stream_id => {
                    request_receipt = Some(ranges);
                }
                ReliablePathCommand::SendFrame(Frame::StreamMaxData { stream_id: id, max_offset }) if id == stream_id => {
                    assert_eq!(max_offset, initial_grant);
                }
                _ => {}
            }
        }
        assert_eq!(request_receipt, Some(vec![OffsetRange { start: 0, end: 4 }]),
            "both real request DATA batches were admitted without waiting for target writes");

        let mut received = [0; 4];
        tokio::select! {
            result = relay.as_mut() => panic!("open Product ended during target drain: {result:?}"),
            result = application.read_exact(&mut received) => { result.expect("release target reads"); },
        }
        assert_eq!(&received, b"abcd");
        drive_until(relay.as_mut(), || flushed.load(Ordering::Acquire) == 4
            && binding.feedback_status().max_data.published_offset == Some(initial_grant + 4)).await;
        assert_eq!(written.load(Ordering::Acquire), 4, "no partial-prefix replay");
        assert_eq!(flushed.load(Ordering::Acquire), 4);
        assert_eq!(binding.feedback_status().max_data.published_offset, Some(initial_grant + 4),
            "only the actually flushed request prefix releases receive credit");
        assert!(originals.iter().all(|frame| binding.original_flight_outputs_overlapping_frame(frame).is_empty()));

        // The Product remains open throughout. Destruction/supervision is
        // cleanup after the decisive observations, not the cause of admission.
        drop(relay);
        assert_eq!(send_buffer.used_bytes(), held_bytes,
            "ACK and actor cancellation release all session reservations from the ready/pending source path");
        drop(held_permit);
        assert_eq!(send_buffer.used_bytes(), 0, "the test's session permit is released");
        drop(path_stream);
        retirement.retire().await;
        drop(application);
    }).await.expect("existing one-second real-relay fixture settlement guard");
}

// Full real server relay, including its ordinary-return close wrapper. Input
// uses the same bounded frame channel as existing Product relay tests; this is
// not an additional native transport/registry admission test.
// One byte of target capacity makes a two-byte actual DATA write return Pending.
// RESET must finish the actor before reads are released, drop the retained owner,
// and leave only the already accepted byte visible at the target.

#[tokio::test]
async fn server_reset_terminates_pending_target_write_and_releases_retained_suffix() {
    use crate::protocol::ResetReason;
    use std::future::{Future, poll_fn};
    use std::pin::Pin;
    use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
    use std::task::{Context, Poll};

    struct PayloadOwner {
        bytes: [u8; 2],
        drops: Arc<AtomicUsize>,
    }
    impl AsRef<[u8]> for PayloadOwner {
        fn as_ref(&self) -> &[u8] {
            &self.bytes
        }
    }
    impl Drop for PayloadOwner {
        fn drop(&mut self) {
            self.drops.fetch_add(1, Ordering::Release);
        }
    }
    struct WriteObserved {
        inner: tokio::io::DuplexStream,
        accepted: Arc<AtomicUsize>,
        pending: Arc<AtomicBool>,
        drops: Arc<AtomicUsize>,
    }
    impl AsyncRead for WriteObserved {
        fn poll_read(
            mut self: Pin<&mut Self>,
            cx: &mut Context<'_>,
            buffer: &mut tokio::io::ReadBuf<'_>,
        ) -> Poll<std::io::Result<()>> {
            Pin::new(&mut self.inner).poll_read(cx, buffer)
        }
    }
    impl AsyncWrite for WriteObserved {
        fn poll_write(
            mut self: Pin<&mut Self>,
            cx: &mut Context<'_>,
            bytes: &[u8],
        ) -> Poll<std::io::Result<usize>> {
            let result = Pin::new(&mut self.inner).poll_write(cx, bytes);
            match &result {
                Poll::Ready(Ok(bytes)) => {
                    self.accepted.fetch_add(*bytes, Ordering::Release);
                }
                Poll::Pending => self.pending.store(true, Ordering::Release),
                Poll::Ready(Err(_)) => {}
            }
            result
        }
        fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<std::io::Result<()>> {
            Pin::new(&mut self.inner).poll_flush(cx)
        }
        fn poll_shutdown(
            mut self: Pin<&mut Self>,
            cx: &mut Context<'_>,
        ) -> Poll<std::io::Result<()>> {
            Pin::new(&mut self.inner).poll_shutdown(cx)
        }
    }
    impl Drop for WriteObserved {
        fn drop(&mut self) {
            self.drops.fetch_add(1, Ordering::Release);
        }
    }

    // Same one-second convergence guard used by the adjacent relay producers;
    // it is not a protocol timeout and supplies no runtime progress.
    tokio::time::timeout(Duration::from_secs(1), async {
        let limits = MuxLimits::default();
        let session_id = SessionId(719);
        let stream_id = StreamId(719);
        let lane = TrafficClass::Throughput;
        let (commands, _receivers) = reliable_path_command_channels(8);
        let binding = ResponseStreamBinding::new_with_limits(
            session_id,
            UnderlayProtocol::Tcp,
            PathId(0),
            commands,
            lane,
            limits,
        );
        let (frames_tx, frames_rx) = mpsc::channel(2);
        let path_stream = ReliablePathStream {
            stream_id,
            max_offset: 0,
            lane,
            underlay: UnderlayProtocol::Tcp,
            max_frame_payload_bytes: limits.max_payload_bytes,
            output: ReliablePathStreamOutput::Switchable(binding),
            frames: frames_rx.into(),
        };
        let initial_grant =
            reliable_stream_initial_advertised_window_bytes(path_stream.underlay, lane, limits);
        assert!(initial_grant >= 2);
        assert_eq!(
            path_stream
                .publish_max_data(initial_grant)
                .max_data
                .published_offset,
            Some(initial_grant)
        );
        let id = crate::product::OutboundId::parse("test-direct").expect("outbound");
        let outbound_registry = RuntimeOutboundRegistry::compile(
            [RuntimeOutboundLeaf::Local {
                id: id.clone(),
                config: OutboundConfig::Direct,
                connect_timeout: Duration::from_secs(1),
                native_sockets: Arc::new(crate::transport::SystemNativeSocketConfigurator),
            }],
            &[],
            crate::runtime::outbound_registry::test_dns_generation(),
        )
        .expect("registry");
        let router = ClientIngressRouter::new(
            &ProductPolicyConfig {
                generation: 1,
                routes: vec![RouteRuleSpec::new(
                    RuleId::parse("default").expect("route"),
                    RouteMatchSpec::default(),
                    RouteAction::allow_restricted(
                        EgressAction::Outbound(id),
                        None,
                        InitialDemand::Automatic,
                    ),
                )],
            },
            outbound_registry,
        )
        .expect("router");
        let context = ServerReliableRelayContext {
            router,
            inbound: InboundId::parse("test-inbound").expect("inbound"),
            performance: MppPerformanceConfig::default(),
            mux_limits: limits,
            max_response_prefetch_bytes: None,
            max_paths_per_session: ResourceLimits::default().max_paths,
            session_retention_timeout: Duration::from_secs(60),
            flow_idle_timeout: None,
            telemetry: RuntimeTelemetry::new(1),
        };
        let (mut application, relay_side) = tokio::io::duplex(1);
        let accepted = Arc::new(AtomicUsize::new(0));
        let pending = Arc::new(AtomicBool::new(false));
        let writer_drops = Arc::new(AtomicUsize::new(0));
        let payload_drops = Arc::new(AtomicUsize::new(0));
        frames_tx
            .send(Ok(Frame::StreamData {
                stream_id,
                offset: 0,
                // This owner is moved into the actual input. No fixture clone keeps
                // it alive after the relay releases its retained target suffix.
                payload: Bytes::from_owner(PayloadOwner {
                    bytes: *b"ab",
                    drops: payload_drops.clone(),
                }),
            }))
            .await
            .expect("real Product DATA");
        let mut relay = Box::pin(relay_reliable_stream(
            WriteObserved {
                inner: relay_side,
                accepted: accepted.clone(),
                pending: pending.clone(),
                drops: writer_drops.clone(),
            },
            path_stream,
            &context,
            session_id,
            crate::runtime::stream::SessionSendBuffer::from_limits(limits),
        ));
        poll_fn(|cx| {
            if let Poll::Ready(result) = relay.as_mut().poll(cx) {
                panic!("Product ended before injected RESET: {result:?}");
            }
            if pending.load(Ordering::Acquire) {
                Poll::Ready(())
            } else {
                Poll::Pending
            }
        })
        .await;
        assert_eq!(
            accepted.load(Ordering::Acquire),
            1,
            "observed partial target write"
        );
        assert_eq!(
            payload_drops.load(Ordering::Acquire),
            0,
            "unwritten suffix is still owned"
        );
        assert_eq!(writer_drops.load(Ordering::Acquire), 0);

        frames_tx
            .send(Ok(Frame::StreamReset {
                stream_id,
                reason: ResetReason::RemoteClosed,
            }))
            .await
            .expect("terminal input while target is blocked");
        let result = relay.as_mut().await;
        assert!(
            matches!(
                result,
                Err(RuntimeError::RemoteReset(ResetReason::RemoteClosed))
            ),
            "actual RESET must end the Product without target reads, carrier failure, or expiry"
        );
        assert_eq!(
            accepted.load(Ordering::Acquire),
            1,
            "RESET must not write the retained suffix"
        );
        assert_eq!(
            payload_drops.load(Ordering::Acquire),
            1,
            "RESET releases the actual DATA owner"
        );
        assert_eq!(
            writer_drops.load(Ordering::Acquire),
            1,
            "completed actor releases target ownership"
        );

        // Only now allow target reads. Native acceptance of the first byte is
        // irrevocable; the unwritten suffix must neither leak nor be replayed.
        let mut delivered = Vec::new();
        application
            .read_to_end(&mut delivered)
            .await
            .expect("target after RESET");
        assert_eq!(delivered, b"a");
    })
    .await
    .expect("existing one-second server relay settlement guard");
}

#[test]
fn ready_prefetch_requires_explicit_bulk_policy_before_product_observation() {
    let buffer = bytes::BytesMut::with_capacity(64);
    assert!(buffer.is_empty());
    assert!(buffer.capacity() >= 64);
    for lane in [
        TrafficClass::Control,
        TrafficClass::Latency,
        TrafficClass::RealtimeDatagram,
    ] {
        assert_eq!(response_ready_prefetch_capacity(lane, Some(64), &buffer), 0);
    }
    assert_eq!(
        response_ready_prefetch_capacity(TrafficClass::Throughput, None, &buffer),
        0,
        "default policy must not enter a second source-read observation",
    );
    assert_eq!(
        response_ready_prefetch_capacity(TrafficClass::Throughput, Some(64), &buffer),
        buffer.capacity(),
        "empty initialized length is not empty private spare capacity",
    );
}

#[test]
fn exhausted_prefetch_backing_returns_to_outer_selection() {
    let mut buffer = bytes::BytesMut::with_capacity(64);
    let capacity = buffer.capacity();
    buffer.resize(capacity, 0x5a);
    let retained = buffer.split_to(capacity).freeze();
    assert_eq!(buffer.len(), 0);
    assert_eq!(buffer.capacity(), 0);
    assert_eq!(
        response_ready_prefetch_capacity(TrafficClass::Throughput, Some(4096), &buffer),
        0,
        "a larger staging allowance must not renew backing inside the ready drain",
    );
    assert!(retained.iter().all(|&byte| byte == 0x5a));
}

#[tokio::test]
async fn ready_prefetch_packs_one_private_suffix_then_observes_real_eof() {
    let mut buffer = bytes::BytesMut::with_capacity(64);
    let capacity = buffer.capacity();
    let expected: Vec<_> = (0..capacity).map(|i| (i % 251) as u8).collect();
    let (mut target, mut source) = tokio::io::duplex(capacity);
    target.write_all(&expected).await.expect("source bytes");
    target.shutdown().await.expect("source EOF");
    let (first, payload) = read_reliable_relay_payload(&mut source, &mut buffer, 16, capacity)
        .await
        .expect("first read");
    assert_eq!(first, 16);
    let mut retained = vec![payload.expect("positive first read")];
    assert!(buffer.is_empty());
    let spare_at_turn_start = buffer.capacity();
    assert_eq!(spare_at_turn_start, capacity - first);
    let mut additional = 0;
    loop {
        let spare =
            response_ready_prefetch_capacity(TrafficClass::Throughput, Some(capacity * 2), &buffer);
        if spare == 0 {
            break;
        }
        let cursor = buffer.as_ptr();
        let grant = spare.min(7);
        let (read, payload) = read_reliable_relay_payload(&mut source, &mut buffer, grant, spare)
            .await
            .expect("ready suffix read");
        let payload = payload.expect("suffix contains source data");
        assert_eq!(read, grant);
        assert_eq!(
            payload.as_ptr(),
            cursor,
            "no replacement backing in this turn"
        );
        assert_eq!(read + buffer.capacity(), spare);
        assert!(buffer.is_empty());
        additional += read;
        retained.push(payload);
    }
    assert_eq!(additional, spare_at_turn_start);
    let assembled: Vec<_> = retained.iter().flat_map(|p| p.iter().copied()).collect();
    assert_eq!(assembled, expected);
    // Exhausted local spare is not EOF. Only a subsequent outer read observes it.
    let (read, payload) = read_reliable_relay_payload(&mut source, &mut buffer, 16, capacity)
        .await
        .expect("real EOF");
    assert_eq!(read, 0);
    assert!(payload.is_none());
    let after: Vec<_> = retained.iter().flat_map(|p| p.iter().copied()).collect();
    assert_eq!(
        after, expected,
        "replenishment cannot mutate published payloads"
    );
}
