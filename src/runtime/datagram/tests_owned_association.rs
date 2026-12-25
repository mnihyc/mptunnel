use super::*;
use crate::protocol::OffsetRange;
use crate::runtime::path::received::{InputInbox, PathFrameReceiver};
use std::sync::atomic::Ordering;

async fn multi_endpoint_owner() -> OwnedDatagramAssociation {
    let security = crate::config::ClientSecurityConfig::for_test(
        crate::config::SharedSecret::new(b"0123456789abcdef0123456789abcdef".to_vec()).unwrap(),
    );
    let context = ClientPathContext::new(
        vec![
            "tcp://127.0.0.1:16192?max-tcp-carriers=2&initial-srtt-s=0.02&initial-rate-mbps=100"
                .parse()
                .unwrap(),
            "tcp://127.0.0.1:16193?max-tcp-carriers=1&initial-srtt-s=0.15&initial-rate-mbps=100"
                .parse()
                .unwrap(),
        ],
        security,
        crate::performance::ResourceLimits::default(),
    )
    .unwrap();
    let mut owner = OwnedDatagramAssociation::new(
        DatagramClientAssociation::new(context).await.unwrap(),
        TargetAddr::Ip("203.0.113.9:53".parse().unwrap()),
    );
    owner
        .start(
            Bytes::from_static(b"turn"),
            Instant::now() + Duration::from_secs(10),
            TrafficClass::RealtimeDatagram,
        )
        .unwrap();
    owner
}
fn member(index: usize) -> RelayPathKey {
    RelayPathKey {
        underlay: UnderlayProtocol::Tcp,
        index,
    }
}

#[tokio::test(start_paused = true)]
async fn standby_can_spread_without_using_topology_as_evidence_for_a_paid_retry() {
    let mut owner = multi_endpoint_owner().await;
    let active = owner.active.take().unwrap();
    assert_eq!(active.candidates.front(), Some(&member(0)));
    let (a, _input, _) = install(&mut owner, member(0), None);
    owner.arm_standby(&a, TrafficClass::RealtimeDatagram);
    assert!(owner.advance_standby());
    let Standby::Preparing(ref prep) = owner.standby else {
        panic!("standby")
    };
    assert_eq!(prep.candidates, VecDeque::from([member(1), member(2)]));
    let key = active.key;
    let original = owner
        .core
        .reserve_datagram_attempt(key, member(0), true)
        .unwrap();
    owner.core.settle_datagram_attempt(key, &Ok(()));
    owner.core.schedule_pending_feedback(key, Duration::ZERO);
    owner.begin_due_retry();
    let retry = owner.active.as_ref().unwrap();
    assert_eq!(retry.key, key);
    assert_eq!(retry.expires_at, original.product_deadline);
    assert_eq!(retry.candidates, VecDeque::from([member(2), member(1)]));
    assert_eq!(owner.core.pending[&key].emissions, 1);
}

#[tokio::test(start_paused = true)]
async fn ongoing_return_traffic_can_prepare_a_choice_without_granting_a_third_emission() {
    use crate::model::path::{RelayPathInstance, next_carrier_path_instance_id};
    let mut owner = multi_endpoint_owner().await;
    let active = owner.active.take().unwrap();
    let lane = TrafficClass::RealtimeDatagram;
    for key in [member(0), member(1), member(2)] {
        owner
            .core
            .context
            .install_relay_path_instance_for_test(RelayPathInstance {
                key,
                path_instance_id: next_carrier_path_instance_id(),
                attachment_id: 0,
            });
    }
    let (a, _a_in, _) = install(&mut owner, member(0), None);
    let (b, _b_in, _) = install(&mut owner, member(1), None);
    let (c, _c_in, _) = install(&mut owner, member(2), None);
    owner
        .routes
        .as_mut()
        .unwrap()
        .mark_controlled_route_unbound(member(2));
    owner.arm_standby(&a, lane);
    assert!(owner.advance_standby());
    assert!(owner.advance_standby());
    assert!(!owner.advance_standby());
    let inbox = InputInbox::new(4, 256);
    let flow = a.token.flow_id();
    let expiry = Instant::now() + Duration::from_secs(10);
    owner
        .receive(a.clone(), data(&inbox, flow, 7, expiry))
        .unwrap();
    owner
        .receive(b.clone(), data(&inbox, flow, 7, expiry))
        .unwrap();
    assert!(
        !owner.advance_standby(),
        "one answer and its duplicate are not continuous service"
    );
    assert!(!owner.routes.as_ref().unwrap().has_bound(member(2)));
    owner
        .receive(a.clone(), data(&inbox, flow, 8, expiry))
        .unwrap();
    assert!(
        owner.advance_standby(),
        "real return demand should reveal a further live choice"
    );
    assert!(owner.advance_standby());
    assert!(owner.advance_standby());
    let event = owner.routes.as_mut().unwrap().next_event().await;
    assert!(
        matches!(&event, OwnedRouteEvent::WriteFinished {kind: OwnedWriteKind::Bind, result:Ok(()),source,..}if source.token.same_incarnation(&c.token))
    );
    assert!(matches!(owner.route_event(event), OwnerEvent::Progress));
    assert!(matches!(owner.standby, Standby::Complete));
    assert!(owner.routes.as_ref().unwrap().has_bound(member(2)));
    assert_eq!(owner.core.pending[&active.key].emissions, 0);
    assert!(owner.core.pending[&active.key].attempted_paths.is_empty());
    assert_eq!(
        owner.core.pending[&active.key].expires_at,
        active.expires_at
    );
    owner
        .receive(b.clone(), data(&inbox, flow, 9, expiry))
        .unwrap();
    assert!(!owner.advance_standby(), "no periodic maintenance pass");
}

#[tokio::test(start_paused = true)]
async fn continued_response_preparation_cannot_reopen_a_spent_member_or_cross_policy() {
    use crate::model::path::{RelayPathInstance, next_carrier_path_instance_id};
    let mut owner = multi_endpoint_owner().await;
    owner.active = None;
    let lane = TrafficClass::RealtimeDatagram;
    for key in [member(0), member(1), member(2)] {
        owner
            .core
            .context
            .install_relay_path_instance_for_test(RelayPathInstance {
                key,
                path_instance_id: next_carrier_path_instance_id(),
                attachment_id: 0,
            });
    }
    let (a, _a_in, _) = install(&mut owner, member(0), None);
    let (b, _b_in, _) = install(&mut owner, member(1), None);
    owner.arm_standby(&a, lane);
    assert!(owner.advance_standby());
    assert!(owner.advance_standby());
    let current = owner.ranked_candidates(64, 5000, lane, DatagramRoutePurpose::BindControl);
    for reason in ["cold", "backup", "expensive", "eligible"] {
        let mut choices = current.clone();
        let other = choices.iter_mut().find(|c| c.key == member(2)).unwrap();
        match reason {
            "cold" => other.live_carrier = false,
            "backup" => other.backup = true,
            "expensive" => other.expensive = true,
            _ => {}
        }
        owner.remaining_response_choices(member(0), member(1), &mut choices);
        assert_eq!(choices.len(), usize::from(reason == "eligible"), "{reason}");
    }
    owner.routes.as_mut().unwrap().retire(&b.token);
    let mut choices = current;
    owner.remaining_response_choices(member(0), member(1), &mut choices);
    assert!(choices.is_empty(), "an earlier alternative disappeared");
    owner.begin_close();
    assert!(!owner.advance_standby());
}

#[tokio::test(start_paused = true)]
async fn only_live_requests_leave_a_shared_wait_when_tcp_answers() {
    use crate::model::path::{RelayPathInstance, next_carrier_path_instance_id};
    use crate::runtime::datagram::policy::RecoveryChoice;
    use crate::runtime::path::peer_round_trip::PeerRoundTripSource;
    use crate::runtime::path::proof::PeerProbeWindow;
    use futures::FutureExt;
    for answered_before_poll in [false, true] {
        let mut owner = multi_endpoint_owner().await;
        let instances = [0, 1, 2].map(|i| RelayPathInstance {
            key: member(i),
            path_instance_id: next_carrier_path_instance_id(),
            attachment_id: 0,
        });
        for i in instances {
            owner.core.context.install_relay_path_instance_for_test(i);
        }
        let clock =
            owner.core.context.health().lock().unwrap().tcp[1].set_peer_timing_for_test(40., 10.);
        let since = Instant::now();
        let ms = Duration::from_millis;
        let proof = PeerProbeWindow {
            instance: instances[1].path_instance_id,
            since,
            until: since + ms(500),
        };
        let watch = |owner: &mut OwnedDatagramAssociation| {
            let active = owner.active.take().unwrap();
            let key = active.key;
            let _reservation = owner
                .core
                .reserve_datagram_attempt(key, member(0), true)
                .unwrap();
            owner.core.settle_datagram_attempt(key, &Ok(()));
            owner.watch_check(
                key,
                RecoveryChoice {
                    tested: member(1),
                    other: member(2),
                    proof,
                    answer: owner.core.context.tcp_sessions[1].service_confirmation(proof),
                },
                active.expires_at,
            );
            key
        };
        // Resolve through the real client session handle. Giving the
        // fixture its own reader would bypass the physical owner lookup.
        let session = &owner.core.context.tcp_sessions[1];
        assert!(
            session.service_confirmation(proof).is_some(),
            "a joined client must observe the published physical clock"
        );
        assert!(
            session
                .service_confirmation(PeerProbeWindow {
                    instance: instances[0].path_instance_id,
                    ..proof
                })
                .is_none()
        );
        let one = watch(&mut owner);
        owner
            .start(
                Bytes::from_static(b"second"),
                since + ms(5000),
                TrafficClass::RealtimeDatagram,
            )
            .unwrap();
        let two = watch(&mut owner);
        if !answered_before_poll {
            for _ in 0..2 {
                assert!(matches!(owner.next_event().await, OwnerEvent::Progress));
            }
            assert!(owner.next_event().now_or_never().is_none());
            tokio::time::advance(ms(5)).await;
            clock.record(
                ms(20),
                Instant::now().into_std(),
                PeerRoundTripSource::PathProof,
            );
            for _ in 0..2 {
                assert!(matches!(owner.next_event().await, OwnerEvent::Progress));
            }
            assert_eq!(owner.core.pending[&two].retry_at, proof.until);
            assert!(owner.next_event().now_or_never().is_none());
        }
        tokio::time::advance(ms(40)).await;
        clock.record(
            ms(40),
            Instant::now().into_std(),
            PeerRoundTripSource::Heartbeat,
        );
        owner.core.acknowledge_pending(
            DatagramFlowId(one.0),
            &[OffsetRange {
                start: one.1,
                end: one.1 + 1,
            }],
        );
        assert_eq!(
            owner.checks.upgrade().unwrap().len(),
            1,
            "ACK cancels just its queued comparison"
        );
        assert!(matches!(
            owner.next_event().now_or_never(),
            Some(OwnerEvent::Progress)
        ));
        assert_eq!(owner.core.pending[&two].retry_at, Instant::now());
        assert_eq!(owner.core.pending[&two].emissions, 1);
        owner.begin_due_retry();
        let next = owner.active.as_ref().unwrap();
        assert_eq!(next.key, two);
        assert_eq!(next.candidates.front(), Some(&member(1)));
        assert!(Instant::now() < proof.until);
        assert!(
            owner.checks.upgrade().is_none(),
            "no permanent listener for this flow"
        );
    }
}

async fn owner() -> OwnedDatagramAssociation {
    let security = crate::config::ClientSecurityConfig::for_test(
        crate::config::SharedSecret::new(b"0123456789abcdef0123456789abcdef".to_vec()).unwrap(),
    );
    let context = ClientPathContext::new(
        vec![
            "tcp://127.0.0.1:16192?max-tcp-carriers=1&initial-srtt-s=0.02&initial-rate-mbps=100"
                .parse()
                .unwrap(),
            "quic://127.0.0.1:16193?initial-srtt-s=0.02&initial-rate-mbps=100"
                .parse()
                .unwrap(),
        ],
        security,
        crate::performance::ResourceLimits::default(),
    )
    .unwrap();
    let mut owner = OwnedDatagramAssociation::new(
        DatagramClientAssociation::new(context).await.unwrap(),
        TargetAddr::Ip("203.0.113.9:53".parse().unwrap()),
    );
    assert!(matches!(
        owner.start(
            Bytes::from_static(b"request"),
            Instant::now() + Duration::from_secs(10),
            TrafficClass::RealtimeDatagram
        ),
        Ok(None)
    ));
    owner.active.as_mut().unwrap().candidates = VecDeque::from([RelayPathKey {
        underlay: UnderlayProtocol::Tcp,
        index: 0,
    }]);
    owner
}
fn install(
    owner: &mut OwnedDatagramAssociation,
    key: RelayPathKey,
    release: Option<tokio::sync::oneshot::Receiver<()>>,
) -> (
    OwnedRouteSource,
    mpsc::Sender<Result<ReceivedPathFrame, RuntimeError>>,
    Arc<std::sync::atomic::AtomicUsize>,
) {
    let (tx, rx) = mpsc::channel(2);
    let (source, drops) = owner.routes.as_mut().unwrap().install_controlled_route(
        key,
        PathFrameReceiver::new(rx),
        release,
    );
    owner.controls.insert(
        OwnedDatagramAssociation::position(key),
        Controls {
            source: Some(source.clone()),
            ..Controls::default()
        },
    );
    (source, tx, drops)
}
fn data(inbox: &InputInbox, flow: DatagramFlowId, id: u64, expires: Instant) -> DecodedDatagram {
    let ReceivedPathFrame::Datagram(mut data) = ReceivedPathFrame::decoded_at(
        Frame::DatagramData {
            flow_id: flow,
            datagram_id: DatagramId(id),
            ttl_ms: 10_000,
            payload: Bytes::from_static(b"response"),
        },
        Some(Instant::now()),
    ) else {
        unreachable!()
    };
    data.expires_at = expires;
    let Some(ReceivedPathFrame::Datagram(data)) = inbox.admit(ReceivedPathFrame::Datagram(data))
    else {
        panic!("test inbox has credit")
    };
    data
}

#[tokio::test]
async fn actor_controlled_started_write_keeps_receipt_when_reader_fails_and_reverse_admission_can_progress()
 {
    let mut owner = owner().await;
    let (release, released) = tokio::sync::oneshot::channel();
    let (source, input, drops) = install(
        &mut owner,
        RelayPathKey {
            underlay: UnderlayProtocol::Tcp,
            index: 0,
        },
        Some(released),
    );
    assert!(matches!(owner.next_event().await, OwnerEvent::Progress)); // reserve
    assert!(matches!(owner.next_event().await, OwnerEvent::Progress)); // start native job
    let mut waiting = Box::pin(owner.next_event());
    assert!(futures::poll!(&mut waiting).is_pending());
    drop(waiting);
    input
        .send(Err(RuntimeError::ReliablePathSessionClosed))
        .await
        .unwrap();
    assert!(matches!(owner.next_event().await, OwnerEvent::Progress));
    assert_eq!(
        drops.load(Ordering::Acquire),
        0,
        "receive failure cannot erase Started receipt"
    );
    assert!(
        owner
            .active
            .as_ref()
            .unwrap()
            .attempt
            .as_ref()
            .unwrap()
            .send
            .is_none()
    );
    release.send(()).unwrap();
    let result = tokio::time::timeout(Duration::from_secs(1), async {
        loop {
            if let OwnerEvent::RequestFinished(result) = owner.next_event().await {
                break result;
            }
        }
    })
    .await
    .unwrap();
    assert!(matches!(result, Ok(DatagramClientSendOutcome::Submitted)));
    assert_eq!(drops.load(Ordering::Acquire), 1);
    assert!(!owner.routes.as_ref().unwrap().is_usable(&source.token));
}

#[tokio::test]
async fn actor_duplicate_waiting_for_completion_is_not_acked_and_original_flow_data_survives_source_retirement()
 {
    let mut owner = owner().await;
    // No request attempt is needed to exercise real decoded queue/completion custody.
    owner.active = None;
    let (a, _a_input, _) = install(
        &mut owner,
        RelayPathKey {
            underlay: UnderlayProtocol::Tcp,
            index: 0,
        },
        None,
    );
    let (b, _b_input, _) = install(
        &mut owner,
        RelayPathKey {
            underlay: UnderlayProtocol::Udp,
            index: 0,
        },
        None,
    );
    let inbox_a = InputInbox::new(1, 64);
    let inbox_b = InputInbox::new(1, 64);
    let expiry = Instant::now() + Duration::from_secs(10);
    owner
        .receive(a.clone(), data(&inbox_a, a.token.flow_id(), 71, expiry))
        .unwrap();
    assert!(owner.has_delivery());
    owner
        .receive(b.clone(), data(&inbox_b, b.token.flow_id(), 71, expiry))
        .unwrap();
    assert!(
        owner
            .controls
            .values()
            .all(|c| c.feedback.ranges().is_empty()),
        "pending custody is not positive admission"
    );
    owner.routes.as_mut().unwrap().retire(&a.token);
    let (tx, mut rx) = mpsc::channel(1);
    let permit = tx.reserve().await.unwrap();
    assert!(
        owner.publish_delivery(permit, |payload| payload),
        "live exact flow keeps original authenticated data"
    );
    assert_eq!(rx.recv().await.unwrap(), Bytes::from_static(b"response"));
    assert!(
        owner.controls[&OwnedDatagramAssociation::position(a.token.key())]
            .feedback
            .ranges()
            .is_empty(),
        "retired A cannot write via replacement A"
    );
    owner
        .receive(b.clone(), data(&inbox_b, b.token.flow_id(), 71, expiry))
        .unwrap();
    assert_eq!(
        owner.controls[&OwnedDatagramAssociation::position(b.token.key())]
            .feedback
            .ranges()
            .get(&71),
        Some(&72)
    );
    assert!(
        !owner.has_delivery(),
        "duplicate cannot produce a second local payload"
    );
}

#[tokio::test(start_paused = true)]
async fn actor_original_decode_deadline_prevents_late_completion_and_feedback() {
    let mut owner = owner().await;
    owner.active = None;
    let (a, _input, _) = install(
        &mut owner,
        RelayPathKey {
            underlay: UnderlayProtocol::Tcp,
            index: 0,
        },
        None,
    );
    let inbox = InputInbox::new(1, 64);
    owner
        .receive(
            a.clone(),
            data(
                &inbox,
                a.token.flow_id(),
                72,
                Instant::now() + Duration::from_millis(1),
            ),
        )
        .unwrap();
    let (tx, mut rx) = mpsc::channel(1);
    tx.send(Bytes::from_static(b"occupied")).await.unwrap();
    tokio::time::advance(Duration::from_millis(2)).await;
    assert_eq!(rx.recv().await.unwrap(), Bytes::from_static(b"occupied"));
    let permit = tx.reserve().await.unwrap();
    assert!(!owner.publish_delivery(permit, |payload| payload));
    assert!(rx.try_recv().is_err());
    assert!(
        owner
            .controls
            .values()
            .all(|c| c.feedback.ranges().is_empty())
    );
    assert!(owner.response_ids.is_empty());
}

async fn start_held_payload(
    owner: &mut OwnedDatagramAssociation,
    source: &OwnedRouteSource,
) -> Duration {
    let expires = owner.active.as_ref().unwrap().expires_at;
    let ttl = datagram_remaining_ttl_ms(expires);
    let response = source.evidence.as_ref().unwrap().response_timeout(
        &owner.core.context,
        source.token.key().index,
        ttl,
    );
    assert!(matches!(owner.next_event().await, OwnerEvent::Progress));
    assert!(matches!(owner.next_event().await, OwnerEvent::Progress));
    let mut waiting = Box::pin(owner.next_event());
    assert!(futures::poll!(&mut waiting).is_pending());
    datagram_feedback_retry_budget(response, ttl, true)
}

fn confirm_request(owner: &mut OwnedDatagramAssociation, source: &OwnedRouteSource, key: Key) {
    owner
        .control_frame(
            source,
            Frame::DatagramFeedback {
                flow_id: DatagramFlowId(key.0),
                received: vec![OffsetRange {
                    start: key.1,
                    end: key.1 + 1,
                }],
            },
        )
        .unwrap();
}

#[tokio::test(start_paused = true)]
async fn bound_writer_keeps_custody_while_another_writer_can_serve_the_flow() {
    let mut owner = multi_endpoint_owner().await;
    let (release, released) = tokio::sync::oneshot::channel();
    let (a, _a_in, _) = install(&mut owner, member(0), Some(released));
    let (b, _b_in, _) = install(&mut owner, member(2), None);
    let key = owner.active.as_ref().unwrap().key;
    let lease = Arc::downgrade(owner.core.pending[&key].custody.as_ref().unwrap());
    let wait = start_held_payload(&mut owner, &a).await;
    let cutoff = Instant::now() + wait;
    assert!(owner.advance().is_none());
    let expired = tokio::time::timeout(wait + Duration::from_millis(5), async {
        loop {
            match owner.next_event().await {
                OwnerEvent::RequestFinished(Ok(DatagramClientSendOutcome::EmissionUncertain)) => {
                    break;
                }
                OwnerEvent::Progress => {}
                _ => panic!("a silent writer cannot report success or kill the flow"),
            }
        }
    })
    .await;
    assert!(
        expired.is_ok(),
        "an unfinished flush blocked the association past its feedback opportunity"
    );
    assert!(Instant::now() >= cutoff);
    assert_eq!(owner.core.pending[&key].emissions, 1);
    owner.begin_due_retry();
    assert_eq!(owner.active.as_ref().unwrap().key, key);
    assert!(matches!(owner.advance(), Some(OwnerEvent::Progress)));
    assert_eq!(
        owner.core.pending[&key].attempted_paths,
        vec![member(0), member(2)]
    );
    assert!(matches!(owner.advance(), Some(OwnerEvent::Progress)));
    assert!(matches!(owner.next_event().await, OwnerEvent::Progress));
    assert!(owner.can_start());
    assert_eq!(owner.core.pending[&key].emissions, MAX_DATAGRAM_EMISSIONS);
    confirm_request(&mut owner, &b, key);
    assert!(
        lease.upgrade().is_some(),
        "unsettled native attempt still owns the original charge"
    );
    assert!(owner.core.pending.is_empty());

    owner
        .start(
            Bytes::from_static(b"second"),
            Instant::now() + Duration::from_secs(10),
            TrafficClass::RealtimeDatagram,
        )
        .unwrap();
    owner.initial_candidates_for_test(vec![member(0), member(2)]);
    let next = owner.active.as_ref().unwrap().key;
    assert!(matches!(owner.advance(), Some(OwnerEvent::Progress)));
    assert_eq!(owner.core.pending[&next].attempted_paths, vec![member(2)]);
    release.send(()).unwrap();
    let late = owner.routes.as_mut().unwrap().next_event().await;
    assert!(matches!(owner.route_event(late), OwnerEvent::Progress));
    assert_eq!(owner.active.as_ref().unwrap().key, next);
    assert!(
        lease.upgrade().is_none(),
        "late receipt must free the last holder"
    );
    assert!(!owner.core.pending.contains_key(&key));
    let timeout = a
        .evidence
        .as_ref()
        .unwrap()
        .response_timeout(&owner.core.context, 0, 10_000);
    confirm_request(&mut owner, &a, key);
    assert_eq!(
        a.evidence
            .as_ref()
            .unwrap()
            .response_timeout(&owner.core.context, 0, 10_000),
        timeout,
        "the late first completion cannot restore an ambiguous RTT sample"
    );
}

#[tokio::test(start_paused = true)]
async fn overlapping_writes_keep_the_same_emission_limit_and_refund_only_definite_refusal() {
    let mut owner = multi_endpoint_owner().await;
    let (release, released) = tokio::sync::oneshot::channel();
    let (a, _a_in, _) = install(&mut owner, member(0), Some(released));
    let (second, other) = tokio::sync::oneshot::channel();
    let (b, _b_in, _) = install(&mut owner, member(2), Some(other));
    let key = owner.active.as_ref().unwrap().key;
    let wait = start_held_payload(&mut owner, &a).await;
    tokio::time::advance(wait).await;
    assert!(matches!(
        owner.advance(),
        Some(OwnerEvent::RequestFinished(Ok(
            DatagramClientSendOutcome::EmissionUncertain
        )))
    ));
    owner.begin_due_retry();
    let wait = start_held_payload(&mut owner, &b).await;
    tokio::time::advance(wait).await;
    assert!(matches!(owner.advance(), Some(OwnerEvent::Progress)));
    owner.begin_due_retry();
    assert!(owner.can_start());
    assert_eq!(owner.core.pending[&key].emissions, MAX_DATAGRAM_EMISSIONS);
    assert_eq!(
        owner.core.pending[&key].attempted_paths,
        vec![member(0), member(2)]
    );
    assert_eq!(
        owner.core.pending[&key].retry_at,
        owner.core.pending[&key].expires_at
    );

    for (done, error, remaining) in [
        (
            release,
            DatagramPathSendError::EmissionUncertain(RuntimeError::PathOpenTimedOut),
            2,
        ),
        (second, DatagramPathSendError::Timeout, 1),
    ] {
        done.send(()).unwrap();
        let mut receipt = owner.routes.as_mut().unwrap().next_event().await;
        let OwnedRouteEvent::WriteFinished { result, .. } = &mut receipt else {
            panic!("native receipt")
        };
        *result = Err(error);
        assert!(matches!(owner.route_event(receipt), OwnerEvent::Progress));
        assert_eq!(owner.core.pending[&key].emissions, remaining);
        assert!(
            owner.current(&a) && owner.current(&b),
            "operation deadlines have no carrier authority"
        );
    }
    owner.begin_due_retry();
    let retry = owner
        .active
        .as_ref()
        .expect("definite refusal freed a charge");
    assert_eq!(retry.key, key);
    assert_eq!(retry.candidates, VecDeque::from([member(1)]));
}

#[tokio::test(start_paused = true)]
async fn prior_ack_or_flow_retirement_stops_replay_while_the_bound_writer_is_busy() {
    for confirmed in [false, true] {
        let mut owner = multi_endpoint_owner().await;
        let (release, released) = tokio::sync::oneshot::channel();
        let (a, _a_in, _) = install(&mut owner, member(0), Some(released));
        let key = owner.active.as_ref().unwrap().key;
        let wait = start_held_payload(&mut owner, &a).await;
        if confirmed {
            confirm_request(&mut owner, &a, key);
            assert!(matches!(
                owner.advance(),
                Some(OwnerEvent::RequestFinished(Ok(
                    DatagramClientSendOutcome::Submitted
                )))
            ));
            release.send(()).unwrap();
            assert!(matches!(owner.next_event().await, OwnerEvent::Progress));
        } else {
            owner.begin_close();
            assert!(release.send(()).is_err());
        }
        tokio::time::advance(wait).await;
        owner.begin_due_retry();
        assert!(owner.active.is_none());
        assert!(owner.core.pending.is_empty());
        assert!(owner.core.next_retry_deadline().is_none());
    }
}

#[tokio::test(start_paused = true)]
async fn a_cold_or_single_attempt_keeps_its_original_settlement_wait() {
    for cold in [false, true] {
        let mut owner = if cold {
            multi_endpoint_owner().await
        } else {
            owner().await
        };
        let (release, released) = tokio::sync::oneshot::channel();
        let (mut a, _a_in, _) = install(&mut owner, member(0), Some(released));
        if cold {
            let routes = owner.routes.as_mut().unwrap();
            routes.mark_controlled_route_unbound(member(0));
            a = routes.source(member(0)).unwrap();
        }
        let wait = start_held_payload(&mut owner, &a).await;
        tokio::time::advance(wait).await;
        assert!(owner.advance().is_none());
        release.send(()).unwrap();
        assert!(matches!(
            owner.next_event().await,
            OwnerEvent::RequestFinished(Ok(DatagramClientSendOutcome::Submitted))
        ));
    }
}

#[tokio::test]
async fn actor_payload_budget_stays_charged_after_ack_until_controlled_native_receipt() {
    let mut owner = owner().await;
    let (release, released) = tokio::sync::oneshot::channel();
    let (a, _input, _) = install(
        &mut owner,
        RelayPathKey {
            underlay: UnderlayProtocol::Tcp,
            index: 0,
        },
        Some(released),
    );
    owner.next_event().await;
    owner.next_event().await;
    let mut waiting = Box::pin(owner.next_event());
    assert!(futures::poll!(&mut waiting).is_pending());
    drop(waiting);
    let key = owner.active.as_ref().unwrap().key;
    let lease = Arc::downgrade(owner.core.pending[&key].custody.as_ref().unwrap());
    owner
        .control_frame(
            &a,
            Frame::DatagramFeedback {
                flow_id: DatagramFlowId(key.0),
                received: vec![OffsetRange {
                    start: key.1,
                    end: key.1 + 1,
                }],
            },
        )
        .unwrap();
    assert!(!owner.core.pending.contains_key(&key));
    assert!(owner.core.pending_expirations.is_empty());
    assert!(owner.core.pending_retries.is_empty());
    assert!(
        lease.upgrade().is_some(),
        "native writer still retains the original charge"
    );
    release.send(()).unwrap();
    loop {
        if matches!(owner.next_event().await, OwnerEvent::RequestFinished(_)) {
            break;
        }
    }
    assert!(lease.upgrade().is_none());
    assert!(
        owner.core.pending.is_empty(),
        "late success never recreates ACKed identity"
    );
}

#[tokio::test]
async fn actor_full_local_data_recipient_keeps_original_q_and_does_not_block_request_ack() {
    let mut owner = owner().await;
    let (_release, released) = tokio::sync::oneshot::channel();
    let (a, input, _) = install(
        &mut owner,
        RelayPathKey {
            underlay: UnderlayProtocol::Tcp,
            index: 0,
        },
        Some(released),
    );
    owner.next_event().await;
    owner.next_event().await;
    let inbox = InputInbox::new(1, 64);
    owner
        .receive(
            a.clone(),
            data(
                &inbox,
                a.token.flow_id(),
                81,
                Instant::now() + Duration::from_secs(10),
            ),
        )
        .unwrap();
    let next = ReceivedPathFrame::decoded_at(
        Frame::DatagramData {
            flow_id: a.token.flow_id(),
            datagram_id: DatagramId(82),
            ttl_ms: 10_000,
            payload: Bytes::from_static(b"next"),
        },
        Some(Instant::now()),
    );
    assert!(
        inbox.admit(next).is_none(),
        "selected DATA still consumes original Q, no minted extra payload slot"
    );
    let key = owner.active.as_ref().unwrap().key;
    input
        .send(Ok(ReceivedPathFrame::Frame(Frame::DatagramFeedback {
            flow_id: DatagramFlowId(key.0),
            received: vec![OffsetRange {
                start: key.1,
                end: key.1 + 1,
            }],
        })))
        .await
        .unwrap();
    assert!(matches!(
        tokio::time::timeout(Duration::from_secs(1), owner.next_event())
            .await
            .unwrap(),
        OwnerEvent::Progress
    ));
    assert!(
        !owner.core.pending.contains_key(&key),
        "reverse request ACK progresses while local response is unadmitted"
    );
    assert!(owner.has_delivery());
    assert!(
        owner
            .controls
            .values()
            .all(|c| c.feedback.ranges().is_empty())
    );
}

#[tokio::test]
async fn actor_one_selected_required_reply_backpressures_busy_source_but_idle_sibling_feedback_progresses()
 {
    let mut owner = owner().await;
    let (_release, released) = tokio::sync::oneshot::channel();
    let (a, input_a, _) = install(
        &mut owner,
        RelayPathKey {
            underlay: UnderlayProtocol::Tcp,
            index: 0,
        },
        Some(released),
    );
    let (b, input_b, _) = install(
        &mut owner,
        RelayPathKey {
            underlay: UnderlayProtocol::Udp,
            index: 0,
        },
        None,
    );
    owner.next_event().await;
    owner.next_event().await;
    let mut pending = Box::pin(owner.next_event());
    assert!(futures::poll!(&mut pending).is_pending());
    drop(pending);
    input_a
        .send(Ok(ReceivedPathFrame::Frame(Frame::Ping { nonce: 991 })))
        .await
        .unwrap();
    owner.next_event().await;
    assert_eq!(
        owner.selected_pong.as_ref().map(|(_, nonce)| *nonce),
        Some(991)
    );
    let key = owner.active.as_ref().unwrap().key;
    input_b
        .send(Ok(ReceivedPathFrame::Frame(Frame::DatagramFeedback {
            flow_id: b.token.flow_id(),
            received: vec![OffsetRange {
                start: key.1,
                end: key.1 + 1,
            }],
        })))
        .await
        .unwrap();
    owner.next_event().await;
    assert!(!owner.core.pending.contains_key(&key));
    assert!(
        owner
            .selected_pong
            .as_ref()
            .unwrap()
            .0
            .token
            .same_incarnation(&a.token)
    );
    owner.begin_close();
    assert!(owner.selected_pong.is_none());
    assert!(owner.core.product_flows.is_empty());
}

#[tokio::test(start_paused = true)]
async fn actor_short_deferred_response_expires_behind_long_selected_and_releases_full_inbox_without_ack()
 {
    let mut owner = owner().await;
    owner.active = None;
    owner.core.clear_pending();
    let (a, _input, _) = install(
        &mut owner,
        RelayPathKey {
            underlay: UnderlayProtocol::Tcp,
            index: 0,
        },
        None,
    );
    let inbox = InputInbox::new(2, 64);
    owner
        .receive(
            a.clone(),
            data(
                &inbox,
                a.token.flow_id(),
                91,
                Instant::now() + Duration::from_secs(100),
            ),
        )
        .unwrap();
    owner
        .receive(
            a.clone(),
            data(
                &inbox,
                a.token.flow_id(),
                92,
                Instant::now() + Duration::from_millis(1),
            ),
        )
        .unwrap();
    assert_eq!(owner.response_expirations.len(), 2);
    assert_eq!(
        owner.selected.as_ref().unwrap().1.data.datagram_id,
        DatagramId(91)
    );
    let replacement = || {
        ReceivedPathFrame::decoded_at(
            Frame::DatagramData {
                flow_id: a.token.flow_id(),
                datagram_id: DatagramId(93),
                ttl_ms: 10_000,
                payload: Bytes::from_static(b"new"),
            },
            Some(Instant::now()),
        )
    };
    assert!(
        inbox.admit(replacement()).is_none(),
        "both original Q credits occupied"
    );
    // The minimum timer is the deferred item's expiry, not the selected item.
    let expected = owner.response_expirations.first().unwrap().0;
    assert!(expected < owner.selected.as_ref().unwrap().1.data.expires_at);
    tokio::time::advance(Duration::from_millis(2)).await;
    assert!(matches!(owner.next_event().await, OwnerEvent::Progress));
    assert_eq!(owner.response_expirations.len(), 1);
    assert!(!owner.response_ids.contains_key(&(a.token.flow_id().0, 92)));
    assert_eq!(
        owner.selected.as_ref().unwrap().1.data.datagram_id,
        DatagramId(91)
    );
    assert!(
        owner
            .controls
            .values()
            .all(|c| c.feedback.ranges().is_empty())
    );
    let Some(ReceivedPathFrame::Datagram(new)) = inbox.admit(replacement()) else {
        panic!("expired deferred DATA must promptly refund original credit")
    };
    owner.receive(a.clone(), new).unwrap();
    assert_eq!(
        owner.responses.len() + usize::from(owner.selected.is_some()),
        owner.response_expirations.len()
    );
    let (tx, _rx) = mpsc::channel(1);
    assert!(owner.publish_delivery(tx.reserve().await.unwrap(), |payload| payload));
    assert_eq!(owner.response_expirations.len(), 1);
    owner.begin_close();
    assert!(owner.response_expirations.is_empty());
    assert!(owner.response_ids.is_empty());
}

#[tokio::test(start_paused = true)]
async fn actor_quic_acquisition_keeps_released_cap_separate_from_payload_setup_deadline() {
    let mut owner = owner().await;
    let key = owner.active.as_ref().unwrap().key;
    let path = RelayPathKey {
        underlay: UnderlayProtocol::Udp,
        index: 0,
    };
    let send = owner
        .core
        .reserve_datagram_attempt(key, path, false)
        .unwrap();
    let payload_deadline = send.setup_deadline;
    let now = Instant::now();
    assert!(payload_deadline > now + Duration::from_secs(2));
    assert_eq!(
        owner
            .native_open_deadline(path, &send)
            .unwrap_or_else(|_| panic!("eligible native acquisition must have a deadline")),
        now + Duration::from_secs(2)
    );
    assert_eq!(
        send.setup_deadline, payload_deadline,
        "the acquisition cap cannot shorten protected OPEN/DATA handoff custody"
    );
    owner
        .core
        .settle_datagram_attempt(key, &Err(DatagramPathSendError::Timeout));
    let mut send = send;
    send.has_unattempted_alternative = true;
    send.setup_deadline = owner
        .core
        .path_setup_deadline(path, true, send.product_deadline);
    let ttl = datagram_remaining_ttl_ms(send.product_deadline);
    let model = owner.core.context.udp_path_runtime_model(0, ttl).unwrap();
    let expected =
        crate::runtime::datagram::quic::udp_datagram_path_open_timeout(false, true, model, ttl)
            .min(send.setup_deadline.saturating_duration_since(now));
    assert_eq!(
        owner
            .native_open_deadline(path, &send)
            .unwrap_or_else(|_| panic!("eligible native acquisition must have a deadline")),
        now + expected
    );
    let mut expired = send;
    expired.product_deadline = now;
    assert!(matches!(
        owner.native_open_deadline(path, &expired),
        Err(DatagramPathSendError::Timeout)
    ));
}

#[tokio::test]
async fn actor_bounded_close_preserves_typed_control_failure_after_logical_retirement() {
    let mut owner = owner().await;
    owner.active = None;
    let (source, _input, _) = install(
        &mut owner,
        RelayPathKey {
            underlay: UnderlayProtocol::Tcp,
            index: 0,
        },
        None,
    );
    owner.begin_close();
    owner.route_event(OwnedRouteEvent::WriteFinished {
        source,
        kind: OwnedWriteKind::Control,
        result: Err(DatagramPathSendError::Timeout),
        writer_retired: true,
    });
    assert!(matches!(
        owner.close().await,
        Err(RuntimeError::PathOpenTimedOut)
    ));
    assert!(owner.routes.as_ref().unwrap().is_empty());
}

#[tokio::test]
async fn standby_bind_is_open_only_after_ack_and_same_slot_demand_coalesces() {
    let mut owner = owner().await;
    let (a, _a_input, _) = install(
        &mut owner,
        RelayPathKey {
            underlay: UnderlayProtocol::Tcp,
            index: 0,
        },
        None,
    );
    let (_release, released) = tokio::sync::oneshot::channel();
    let b = RelayPathKey {
        underlay: UnderlayProtocol::Udp,
        index: 0,
    };
    let (_b, _b_input, _) = install(&mut owner, b, Some(released));
    owner
        .routes
        .as_mut()
        .unwrap()
        .mark_controlled_route_unbound(b);
    owner.next_event().await;
    owner.next_event().await;
    loop {
        if matches!(
            owner.next_event().await,
            OwnerEvent::RequestFinished(Ok(DatagramClientSendOutcome::Submitted))
        ) {
            break;
        }
    }
    let pending = *owner.core.pending.keys().next().unwrap();
    owner
        .control_frame(
            &a,
            Frame::DatagramFeedback {
                flow_id: DatagramFlowId(pending.0),
                received: vec![OffsetRange {
                    start: pending.1,
                    end: pending.1 + 1,
                }],
            },
        )
        .unwrap();
    assert!(owner.core.pending.is_empty());
    assert!(owner.advance_standby());
    assert!(owner.advance_standby());
    assert!(owner.advance_standby());
    let Standby::Preparing(prep) = &owner.standby else {
        panic!("one retained preparation")
    };
    let operation = prep.attempt.as_ref().unwrap();
    assert!(operation.started);
    let token = operation.token.clone();
    let deadline = operation.deadline;
    let same = owner
        .routes
        .as_mut()
        .unwrap()
        .ensure_open(b, deadline + Duration::from_secs(1), 4)
        .unwrap();
    assert!(
        same.same_incarnation(&token),
        "concurrent fallback inherits one existing route operation"
    );
    assert!(
        owner.core.pending.is_empty(),
        "OPEN-only preparation cannot recreate ACKed identity or charge emissions"
    );
    assert!(!owner.has_delivery());
    owner.begin_close();
    assert!(matches!(owner.standby, Standby::Complete));
    assert!(!owner.routes.as_ref().unwrap().is_current(&token));
}

#[tokio::test]
async fn standby_stalled_bind_keeps_a_response_admission_and_logical_retirement_independent() {
    let mut owner = owner().await;
    owner.active = None;
    owner.core.clear_pending();
    let (a, _a_input, _) = install(
        &mut owner,
        RelayPathKey {
            underlay: UnderlayProtocol::Tcp,
            index: 0,
        },
        None,
    );
    let (_release, released) = tokio::sync::oneshot::channel();
    let b = RelayPathKey {
        underlay: UnderlayProtocol::Udp,
        index: 0,
    };
    let (_b, _b_input, drops) = install(&mut owner, b, Some(released));
    owner
        .routes
        .as_mut()
        .unwrap()
        .mark_controlled_route_unbound(b);
    owner.arm_standby(&a, TrafficClass::RealtimeDatagram);
    owner.advance_standby();
    owner.advance_standby();
    owner.advance_standby();
    let mut next = Box::pin(owner.next_event());
    assert!(futures::poll!(&mut next).is_pending());
    drop(next);
    let inbox = InputInbox::new(1, 64);
    owner
        .receive(
            a.clone(),
            data(
                &inbox,
                a.token.flow_id(),
                123,
                Instant::now() + Duration::from_secs(1),
            ),
        )
        .unwrap();
    let (tx, mut rx) = mpsc::channel(1);
    assert!(owner.publish_delivery(tx.reserve().await.unwrap(), |payload| payload));
    assert_eq!(rx.recv().await.unwrap(), Bytes::from_static(b"response"));
    assert!(
        matches!(&owner.standby,Standby::Preparing(prep) if prep.attempt.as_ref().is_some_and(|attempt|attempt.started))
    );
    owner.begin_close();
    assert_eq!(
        drops.load(Ordering::Acquire),
        1,
        "logical retirement synchronously cancels retained Bind native future"
    );
    assert!(matches!(owner.standby, Standby::Complete));
}

#[tokio::test(start_paused = true)]
async fn standby_lifetime_is_live_flow_owned_after_initiating_request_expires() {
    let mut owner = owner().await;
    let flow = owner.core.product_flows[0].flow_id;
    let expires = owner.active.as_ref().unwrap().expires_at;
    owner.active = None;
    owner.core.clear_pending();
    let (a, _a_input, _) = install(
        &mut owner,
        RelayPathKey {
            underlay: UnderlayProtocol::Tcp,
            index: 0,
        },
        None,
    );
    let b = RelayPathKey {
        underlay: UnderlayProtocol::Udp,
        index: 0,
    };
    let (_b, _b_input, _) = install(&mut owner, b, None);
    owner
        .routes
        .as_mut()
        .unwrap()
        .mark_controlled_route_unbound(b);
    tokio::time::advance(
        expires.saturating_duration_since(Instant::now()) + Duration::from_millis(1),
    )
    .await;
    // The test arms using the still-live flow, deliberately without request
    // deadline/identity authority. Production arms at successful local handoff.
    owner.arm_standby(&a, TrafficClass::RealtimeDatagram);
    assert_eq!(a.token.flow_id(), flow);
    owner.advance_standby();
    owner.advance_standby();
    let Standby::Preparing(prep) = &owner.standby else {
        panic!("live retained flow prepares")
    };
    assert!(prep.attempt.as_ref().unwrap().deadline > Instant::now());
    assert!(owner.core.pending.is_empty());
    owner.begin_close();
    assert!(!owner.advance_standby());
}

#[tokio::test]
async fn standby_allocation_bound_does_not_cap_concurrent_demand_to_two_routes() {
    let security = crate::config::ClientSecurityConfig::for_test(
        crate::config::SharedSecret::new(b"0123456789abcdef0123456789abcdef".to_vec()).unwrap(),
    );
    let context = ClientPathContext::new(
        vec![
            "tcp://127.0.0.1:16192?max-tcp-carriers=1&initial-srtt-s=0.02&initial-rate-mbps=100"
                .parse()
                .unwrap(),
            "tcp://127.0.0.1:16194?max-tcp-carriers=1&initial-srtt-s=0.02&initial-rate-mbps=100"
                .parse()
                .unwrap(),
            "quic://127.0.0.1:16193?initial-srtt-s=0.02&initial-rate-mbps=100"
                .parse()
                .unwrap(),
        ],
        security,
        crate::performance::ResourceLimits::default(),
    )
    .unwrap();
    let mut owner = OwnedDatagramAssociation::new(
        DatagramClientAssociation::new(context).await.unwrap(),
        TargetAddr::Ip("203.0.113.9:53".parse().unwrap()),
    );
    assert!(matches!(
        owner.start(
            Bytes::from_static(b"first"),
            Instant::now() + Duration::from_secs(10),
            TrafficClass::RealtimeDatagram
        ),
        Ok(None)
    ));
    owner.active = None;
    owner.core.clear_pending();
    let (a, _a_input, _) = install(
        &mut owner,
        RelayPathKey {
            underlay: UnderlayProtocol::Tcp,
            index: 0,
        },
        None,
    );
    let b = RelayPathKey {
        underlay: UnderlayProtocol::Udp,
        index: 0,
    };
    let (release, released) = tokio::sync::oneshot::channel();
    let (_b, _b_input, _) = install(&mut owner, b, Some(released));
    owner
        .routes
        .as_mut()
        .unwrap()
        .mark_controlled_route_unbound(b);
    owner.arm_standby(&a, TrafficClass::RealtimeDatagram);
    owner.advance_standby(); // capture actual OPEN work before fixing this race inventory
    if let Standby::Preparing(prep) = &mut owner.standby {
        prep.candidates = VecDeque::from([b]);
        prep.ranked = true;
    }
    owner.advance_standby();
    owner.advance_standby();
    owner.advance_standby();
    let mut next = Box::pin(owner.next_event());
    assert!(futures::poll!(&mut next).is_pending());
    drop(next);
    let c = RelayPathKey {
        underlay: UnderlayProtocol::Tcp,
        index: 1,
    };
    let (_c, _c_input, _) = install(&mut owner, c, None);
    assert!(matches!(
        owner.start(
            Bytes::from_static(b"demand-C"),
            Instant::now() + Duration::from_secs(10),
            TrafficClass::RealtimeDatagram
        ),
        Ok(None)
    ));
    owner.active.as_mut().unwrap().candidates = VecDeque::from([c]);
    loop {
        if matches!(
            owner.next_event().await,
            OwnerEvent::RequestFinished(Ok(DatagramClientSendOutcome::Submitted))
        ) {
            break;
        }
    }
    assert!(
        matches!(&owner.standby,Standby::Preparing(prep) if prep.attempt.as_ref().is_some_and(|attempt|attempt.started))
    );
    assert!(owner.routes.as_ref().unwrap().has_bound(a.token.key()));
    assert!(owner.routes.as_ref().unwrap().has_bound(c));
    release.send(()).unwrap();
    while !matches!(owner.standby, Standby::Complete) {
        owner.next_event().await;
    }
    assert!(
        owner.routes.as_ref().unwrap().has_bound(b),
        "one prep B may finish beside independently demanded A/C; this is not a total-two membership cap"
    );
    owner.begin_close();
    assert!(!owner.advance_standby());
}

#[tokio::test(start_paused = true)]
async fn standby_cannot_open_after_detached_logical_flow_retention_ends() {
    let mut owner = owner().await;
    owner.active = None;
    owner.core.clear_pending();
    let flow = owner.core.product_flows[0].flow_id;
    owner.core.product_flows[0].detached_since = Some(Instant::now());
    let (a, _input, _) = install(
        &mut owner,
        RelayPathKey {
            underlay: UnderlayProtocol::Tcp,
            index: 0,
        },
        None,
    );
    assert_eq!(a.token.flow_id(), flow);
    owner.arm_standby(&a, TrafficClass::RealtimeDatagram);
    owner.routes.as_mut().unwrap().retire(&a.token);
    tokio::time::advance(owner.core.context.session_retention_timeout).await;
    assert!(owner.advance_standby());
    assert!(matches!(owner.standby, Standby::Complete));
    assert!(owner.routes.as_ref().unwrap().is_empty());
}

#[tokio::test]
async fn standby_control_ranking_uses_open_work_instead_of_original_payload_limit() {
    let security = crate::config::ClientSecurityConfig::for_test(
        crate::config::SharedSecret::new(b"0123456789abcdef0123456789abcdef".to_vec()).unwrap(),
    );
    let context=ClientPathContext::new(vec![
        "tcp://127.0.0.1:16192?max-tcp-carriers=1&initial-srtt-s=0.02&initial-rate-mbps=100".parse().unwrap(),
        "quic://127.0.0.1:16193?max-datagram-payload-bytes=512&initial-srtt-s=0.02&initial-rate-mbps=100".parse().unwrap(),
    ],security,crate::performance::ResourceLimits::default()).unwrap();
    let mut owner = OwnedDatagramAssociation::new(
        DatagramClientAssociation::new(context).await.unwrap(),
        TargetAddr::Ip("203.0.113.9:53".parse().unwrap()),
    );
    assert!(matches!(
        owner.start(
            Bytes::from(vec![0x51; 1500]),
            Instant::now() + Duration::from_secs(10),
            TrafficClass::RealtimeDatagram
        ),
        Ok(None)
    ));
    owner.active = None;
    owner.core.clear_pending();
    let (a, _input, _) = install(
        &mut owner,
        RelayPathKey {
            underlay: UnderlayProtocol::Tcp,
            index: 0,
        },
        None,
    );
    let b = RelayPathKey {
        underlay: UnderlayProtocol::Udp,
        index: 0,
    };
    let bytes = crate::protocol::codec::encode_frame(
        &Frame::OpenDatagramFlow {
            flow_id: a.token.flow_id(),
            target: owner.target.clone(),
        },
        a.evidence.as_ref().unwrap().codec,
    )
    .unwrap()
    .len();
    assert!(
        bytes < 512,
        "actual OPEN is small; reverse response size is unknown"
    );
    assert!(
        !owner
            .ranked(1500, 10_000, TrafficClass::RealtimeDatagram)
            .contains(&b),
        "ordinary 1500-byte payload ranking still enforces B's configured 512-byte cap"
    );
    assert!(
        owner
            .ranked_for_purpose(
                bytes,
                10_000,
                TrafficClass::RealtimeDatagram,
                DatagramRoutePurpose::BindControl
            )
            .contains(&b),
        "reliable OPEN admission is independent of DATAGRAM payload size"
    );
    owner.arm_standby(&a, TrafficClass::RealtimeDatagram);
    assert!(owner.advance_standby());
    let Standby::Preparing(prep) = &owner.standby else {
        panic!("retained live flow prepares")
    };
    assert_eq!(
        prep.control_bytes, bytes,
        "ranking consumes actual encoded OPEN length"
    );
    assert!(prep.candidates.contains(&b));
    // A controlled writer verifies acquisition uses only the OPEN work;
    // final real native/codec handoff is covered by the asymmetric peer test.
    let (_b, _input, _) = install(&mut owner, b, None);
    owner
        .routes
        .as_mut()
        .unwrap()
        .mark_controlled_route_unbound(b);
    assert!(owner.advance_standby());
    assert!(matches!(&owner.standby,Standby::Preparing(prep) if prep.attempt.is_some()));
}

#[tokio::test(start_paused = true)]
async fn standby_late_open_success_after_reader_failure_preserves_original_detach_retention() {
    let mut owner = owner().await;
    owner.active = None;
    owner.core.clear_pending();
    let (a, _a_input, _) = install(
        &mut owner,
        RelayPathKey {
            underlay: UnderlayProtocol::Tcp,
            index: 0,
        },
        None,
    );
    let b = RelayPathKey {
        underlay: UnderlayProtocol::Udp,
        index: 0,
    };
    let (release, released) = tokio::sync::oneshot::channel();
    let (b_source, b_input, drops) = install(&mut owner, b, Some(released));
    owner
        .routes
        .as_mut()
        .unwrap()
        .mark_controlled_route_unbound(b);
    owner.arm_standby(&a, TrafficClass::RealtimeDatagram);
    assert!(owner.advance_standby());
    assert!(owner.advance_standby());
    assert!(owner.advance_standby());
    let mut native = Box::pin(owner.routes.as_mut().unwrap().next_event());
    assert!(futures::poll!(&mut native).is_pending());
    drop(native);
    assert_eq!(drops.load(Ordering::Acquire), 0);
    owner.route_failed(&a, &RuntimeError::ReliablePathSessionClosed);
    let detached = owner.core.product_flows[0]
        .detached_since
        .expect("A lost; B has not completed OPEN");
    b_input
        .send(Err(RuntimeError::ReliablePathSessionClosed))
        .await
        .unwrap();
    let event = owner.routes.as_mut().unwrap().next_event().await;
    assert!(matches!(
        &event,
        OwnedRouteEvent::Frame { frame: Err(_), .. }
    ));
    owner.route_event(event);
    assert!(!owner.routes.as_ref().unwrap().is_usable(&b_source.token));
    assert_eq!(
        drops.load(Ordering::Acquire),
        0,
        "retained Started Bind survives reader failure until receipt"
    );
    tokio::time::advance(Duration::from_millis(2)).await;
    release.send(()).unwrap();
    let event = owner.routes.as_mut().unwrap().next_event().await;
    assert!(
        matches!(
            &event,
            OwnedRouteEvent::WriteFinished {
                kind: OwnedWriteKind::Bind,
                result: Ok(()),
                writer_retired: true,
                ..
            }
        ),
        "real retained writer succeeds after the reader failed"
    );
    owner.route_event(event);
    assert_eq!(drops.load(Ordering::Acquire), 1);
    assert_eq!(
        owner.core.product_flows[0].detached_since,
        Some(detached),
        "late OPEN cannot mint a new detach lifetime"
    );
    assert!(
        !matches!(owner.standby, Standby::Complete),
        "retired reader is not a successful standby attachment"
    );
    let until = detached + owner.core.context.session_retention_timeout;
    tokio::time::advance(until.saturating_duration_since(Instant::now())).await;
    assert!(owner.advance_standby());
    assert!(matches!(owner.standby, Standby::Complete));
    assert!(owner.routes.as_ref().unwrap().is_empty());
}

#[tokio::test]
async fn standby_session_open_failure_is_terminal_without_an_active_request() {
    let mut owner = owner().await;
    owner.active = None;
    owner.core.clear_pending();
    let (a, _a_input, _) = install(
        &mut owner,
        RelayPathKey {
            underlay: UnderlayProtocol::Tcp,
            index: 0,
        },
        None,
    );
    let b = RelayPathKey {
        underlay: UnderlayProtocol::Udp,
        index: 0,
    };
    let (source, _b_input, _) = install(&mut owner, b, None);
    owner
        .routes
        .as_mut()
        .unwrap()
        .mark_controlled_route_unbound(b);
    owner.arm_standby(&a, TrafficClass::RealtimeDatagram);
    owner.advance_standby();
    owner.advance_standby();
    let event = owner.route_event(OwnedRouteEvent::OpenFailed {
        token: source.token.clone(),
        error: RuntimeError::RemoteClosed(crate::protocol::CloseReason::PolicyRejected),
    });
    assert!(matches!(
        event,
        OwnerEvent::Terminal(RuntimeError::RemoteClosed(
            crate::protocol::CloseReason::PolicyRejected
        ))
    ));
    assert!(!owner.routes.as_ref().unwrap().is_current(&source.token));
    assert!(owner.active.is_none());
}

#[tokio::test(start_paused = true)]
async fn actor_coalesces_burst_response_feedback_after_idle_immediate_first_packet() {
    use crate::model::capacity::{
        DATAGRAM_FEEDBACK_COALESCE_DELAY, DATAGRAM_FEEDBACK_COALESCE_MAX_PACKETS,
    };

    let mut owner = owner().await;
    owner.active = None;
    owner.core.clear_pending();
    let (a, _input, _) = install(
        &mut owner,
        RelayPathKey {
            underlay: UnderlayProtocol::Tcp,
            index: 0,
        },
        None,
    );
    let pos = OwnedDatagramAssociation::position(a.token.key());

    // The first response after idle is eligible without a timer.
    owner.accept_feedback(&a, DatagramId(1)).unwrap();
    assert!(owner.controls[&pos].feedback.ready());
    assert!(owner.drive_control(&mut None));
    assert!(owner.controls[&pos].feedback.ranges().is_empty());
    // Settle the in-flight control write before the next emission.
    owner.next_event().await;

    // The receipt count can make the batch ready before the timer expires.
    tokio::time::advance(Duration::from_millis(1)).await;
    for id in 2..=DATAGRAM_FEEDBACK_COALESCE_MAX_PACKETS as u64 {
        owner.accept_feedback(&a, DatagramId(id)).unwrap();
        assert!(
            !owner.drive_control(&mut None),
            "burst feedback packet {id} must coalesce before batch/timer threshold"
        );
    }
    assert_eq!(
        *owner.controls[&pos].feedback.ranges(),
        BTreeMap::from([(2, DATAGRAM_FEEDBACK_COALESCE_MAX_PACKETS as u64 + 1)])
    );
    owner
        .accept_feedback(
            &a,
            DatagramId(DATAGRAM_FEEDBACK_COALESCE_MAX_PACKETS as u64 + 1),
        )
        .unwrap();
    assert!(
        owner.drive_control(&mut None),
        "the count makes feedback ready when the writer is available"
    );
    assert!(owner.controls[&pos].feedback.ranges().is_empty());
    owner.next_event().await;

    // Trailing partial burst flushes cleanly once the 5 ms coalesce timer elapses.
    tokio::time::advance(Duration::from_millis(1)).await;
    owner.accept_feedback(&a, DatagramId(50)).unwrap();
    assert!(!owner.drive_control(&mut None));
    tokio::time::advance(DATAGRAM_FEEDBACK_COALESCE_DELAY).await;
    assert!(
        owner.drive_control(&mut None),
        "coalesce timer expiry must flush trailing DATAGRAM_FEEDBACK"
    );
    assert!(owner.controls[&pos].feedback.ranges().is_empty());
    owner.next_event().await;

    // If the coalesce timer expires while a route write is still in flight
    // promote it to ready and retire the expired deadline. No write can
    // start until the route becomes writable again.
    tokio::time::advance(DATAGRAM_FEEDBACK_COALESCE_DELAY + Duration::from_millis(1)).await;
    owner.accept_feedback(&a, DatagramId(60)).unwrap();
    assert!(
        owner.drive_control(&mut None),
        "idle write starts an in-flight control write"
    );
    assert!(!owner.routes.as_ref().unwrap().can_write(&a.token));
    // Admit a second response while the first write is still in flight; its
    // 5 ms coalesce timer expires before the write finishes.
    tokio::time::advance(Duration::from_millis(1)).await;
    owner.accept_feedback(&a, DatagramId(61)).unwrap();
    assert!(owner.controls[&pos].feedback.deadline().is_some());
    tokio::time::advance(DATAGRAM_FEEDBACK_COALESCE_DELAY + Duration::from_millis(1)).await;
    // `next_event()` must promote the expired timer cleanly and consume the
    // route's WriteFinished event rather than returning a past-timer busy-spin.
    let event = owner.next_event().await;
    assert!(matches!(event, OwnerEvent::Progress));
    assert!(
        owner.controls[&pos].feedback.deadline().is_none(),
        "expired coalesce timer must be cleared even while route is busy"
    );
    assert!(
        owner.controls[&pos].feedback.ready(),
        "expired coalesce timer must promote pending ranges for immediate flush"
    );
    assert!(
        owner.drive_control(&mut None),
        "promoted feedback must flush immediately once route becomes writable"
    );
    assert!(owner.controls[&pos].feedback.ranges().is_empty());
}

#[tokio::test(start_paused = true)]
async fn unanswered_service_can_reorder_only_the_live_tier_of_its_exact_tcp_flow() {
    use crate::model::path::{RelayPathInstance, next_carrier_path_instance_id};
    use crate::protocol::PathUsage;
    use crate::runtime::path::proof::PeerProbeWindow;
    let mut owner = multi_endpoint_owner().await;
    owner.active = None;
    let instances = [0, 1, 2].map(|index| RelayPathInstance {
        key: member(index),
        path_instance_id: next_carrier_path_instance_id(),
        attachment_id: 0,
    });
    for item in instances {
        owner
            .core
            .context
            .install_relay_path_instance_for_test(item);
    }
    let lane = TrafficClass::RealtimeDatagram;
    let before = owner.ranked(128, 5000, lane);
    assert_eq!(before.len(), 3);
    let primary = before[0];
    let other = before[1];
    let costlier = before[2];
    let instance = instances[primary.index];
    let now = Instant::now();
    let interval = Duration::from_secs(1);
    let pending = PeerProbeWindow {
        instance: instance.path_instance_id,
        since: now,
        until: now + interval,
    };
    owner.unanswered.insert(primary.index, pending);
    assert_eq!(
        owner.ranked(128, 5000, lane),
        VecDeque::from([other, costlier, primary])
    );
    assert!(owner.core.context.update_relay_path_usage_for_test(
        instances[costlier.index],
        1,
        PathUsage::Backup
    ));
    assert_eq!(
        owner.ranked(128, 5000, lane),
        VecDeque::from([other, primary, costlier])
    );
    assert!(owner.core.context.update_relay_path_usage_for_test(
        instances[other.index],
        1,
        PathUsage::Backup
    ));
    assert_eq!(owner.ranked(128, 5000, lane)[0], primary);
    tokio::time::advance(interval).await;
    let _ = owner.ranked(128, 5000, lane);
    assert!(owner.unanswered.is_empty());
    let now = Instant::now();
    owner.unanswered.insert(
        primary.index,
        PeerProbeWindow {
            since: now,
            until: now + interval,
            ..pending
        },
    );
    owner
        .core
        .context
        .install_relay_path_instance_for_test(RelayPathInstance {
            path_instance_id: next_carrier_path_instance_id(),
            ..instance
        });
    let _ = owner.ranked(128, 5000, lane);
    assert!(
        owner.unanswered.is_empty(),
        "no evidence crosses a carrier replacement"
    );
}

#[tokio::test(start_paused = true)]
async fn forced_reselection_has_no_unanswered_timer_authority() {
    let mut owner = multi_endpoint_owner().await;
    let pending = owner.active.take().unwrap().key;
    let handoff = owner
        .core
        .reserve_datagram_attempt(pending, member(0), true)
        .unwrap();
    owner.core.settle_datagram_attempt(pending, &Ok(()));
    owner.core.pending.get_mut(&pending).unwrap().observation =
        RetryObservation::FirstTcp(crate::model::path::next_carrier_path_instance_id());
    owner
        .core
        .schedule_pending_feedback(pending, Duration::from_secs(1));
    owner
        .core
        .schedule_reinjection_after_path_failure(member(0));
    let entry = &owner.core.pending[&pending];
    assert!(matches!(entry.observation, RetryObservation::None));
    assert_eq!(entry.emissions, 1);
    assert_eq!(entry.expires_at, handoff.product_deadline);
    assert_eq!(
        owner.core.next_due_pending_key(Instant::now()),
        Some(pending)
    );
}
