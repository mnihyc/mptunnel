//! Model-trial tests, not assertions that the previous credit-only RFC was
//! implemented incorrectly. The old model excludes a reported covered head
//! whenever one byte of assignment credit remains.
use super::*;
use crate::model::capacity::reliable_path_startup_sample_limit_bytes;
use crate::runtime::relay::io::{
    begin_reliable_stream_ack, update_reinjection_authoritative_ack_snapshot,
};

// The old credit-only fixture has a rate prior but no qualified Product bytes
// on the alternate. A proven-gap route deliberately requires qualified service.
// Establish that through exact Original assignment and ACK rather than changing
// eligibility or inventing a has_bulk_rate_evidence flag.
fn qualify_reported_target(fixture: &mut CreditFrontierFixture) {
    qualify_reported_output(fixture, 2);
}
fn qualify_reported_output(fixture: &mut CreditFrontierFixture, id: u16) {
    let floor = reliable_path_startup_sample_limit_bytes(fixture.binding.mux_limits());
    let start = fixture.stream.next_offset();
    fixture.stream.update_max_offset(start + floor + 1);
    let frame = fixture
        .stream
        .send_data(Bytes::from(vec![0x41; floor as usize]))
        .unwrap();
    let target = credit_frontier_target(&fixture.binding, id);
    fixture.binding.record_original_flight(target.key, &frame);
    let ack = begin_reliable_stream_ack(
        &fixture.stream,
        None,
        vec![OffsetRange {
            start,
            end: start + floor,
        }],
    )
    .unwrap();
    fixture
        .binding
        .release_normalized_acked_ranges(ack.ranges());
    fixture.stream.apply_ack(ack.ranges()).unwrap();
    if id == 2 {
        fixture
            .binding
            .set_output_product_model_for_test(target.key, 100_000_000.0, 10.0);
    }
    let targets = fixture
        .binding
        .sender_path_targets(TrafficClass::Throughput, 4096);
    let observation = &targets
        .iter()
        .find(|t| t.observation.key == target.key)
        .unwrap()
        .observation;
    assert!(observation.product_assignment_qualified);
    if id == 2 {
        assert!(observation.has_bulk_rate_evidence);
    }
}

fn report_response_ack(
    fixture: &mut CreditFrontierFixture,
    state: &mut AuthoritativeStreamAckSnapshot,
    scope: Option<u64>,
    range: OffsetRange,
) {
    let ack = begin_reliable_stream_ack(&fixture.stream, scope, vec![range]).unwrap();
    fixture.stream.apply_ack(ack.ranges()).unwrap();
    fixture
        .binding
        .release_normalized_acked_ranges(ack.ranges());
    update_reinjection_authoritative_ack_snapshot(state, &ack, &fixture.stream);
}

// Use the measured scheduler service interval, including its startup and
// queued-work components. Native RTT alone is not the alternate delivery ETA.
fn age_reported_head_to_alternate_service(fixture: &CreditFrontierFixture) {
    let targets = fixture
        .binding
        .sender_path_targets(TrafficClass::Throughput, 4096);
    let alternative = targets
        .iter()
        .find(|t| t.observation.key.path_id == PathId(2))
        .unwrap();
    let service = repair_completion(alternative, TrafficClass::Throughput, 4096).unwrap();
    fixture.binding.age_original_flights_for_test(service);
}

#[test]
fn reported_unqualified_head_races_once_on_a_proven_ready_output() {
    let mut fixture = credit_frontier_fixture(8193, Duration::ZERO);
    qualify_reported_target(&mut fixture);
    let mut ack = AuthoritativeStreamAckSnapshot::default();
    report_response_ack(
        &mut fixture,
        &mut ack,
        None,
        OffsetRange {
            start: 0,
            end: 4096,
        },
    );
    let end = fixture.stream.next_offset();
    report_response_ack(
        &mut fixture,
        &mut ack,
        Some(4096),
        OffsetRange { start: 8192, end },
    );
    assert_eq!(fixture.stream.data_ack_frontier(), 4096);
    assert!(ack.reports_frontier(&fixture.stream));
    let lane = TrafficClass::Throughput;
    let target = credit_frontier_target(&fixture.binding, 2);
    age_reported_head_to_alternate_service(&fixture);
    let targets = fixture.binding.sender_path_targets(lane, 4096);
    let query = |evidence: &AuthoritativeStreamAckSnapshot,
                 ready: &[ResponseAcquisitionOutputId]| {
        fixture.sender.next_prepared_recovery(
            &fixture.binding,
            &fixture.stream,
            evidence,
            lane,
            &targets,
            ready,
            Instant::now(),
        )
    };
    assert!(
        query(&AuthoritativeStreamAckSnapshot::default(), &[target])
            .candidate
            .is_none()
    );
    assert!(query(&ack, &[]).candidate.is_none());
    assert!(
        query(&ack, &[credit_frontier_target(&fixture.binding, 1)])
            .candidate
            .is_none()
    );
    let candidate = query(&ack, &[target])
        .candidate
        .expect("early peer-reported head");
    assert!(matches!(
        candidate.authority,
        ResponseCopyAuthority::ReportedHead { .. }
    ));
    assert_eq!(candidate.frame, fixture.frames[1]);
    let ready = fixture.receivers[2]
        .writer_ready_boundary(target.path_instance_id)
        .unwrap();
    let before = fixture.sender.optional_reinjection.reinjected_bytes();
    fixture
        .sender
        .commit_prepared_recovery(&fixture.binding, &fixture.stream, &candidate, ready, None)
        .unwrap();
    assert!(!ready.receipt().is_current());
    assert_eq!(
        fixture.sender.optional_reinjection.reinjected_bytes() - before,
        4096
    );
    assert!(
        matches!(try_recv_reliable_path_command(&mut fixture.receivers[2]),
        Some(ReliablePathCommand::SendFrame(frame)) if frame==candidate.frame)
    );
    assert_eq!(fixture.stream.data_ack_frontier(), 4096);
    fixture
        .binding
        .age_reinjected_flights_for_test(Duration::from_secs(10));
    let targets = fixture.binding.sender_path_targets(lane, 4096);
    assert!(
        fixture
            .sender
            .next_prepared_recovery(
                &fixture.binding,
                &fixture.stream,
                &ack,
                lane,
                &targets,
                &[target],
                Instant::now()
            )
            .candidate
            .is_none()
    );
}

#[test]
fn reported_head_refusals_preserve_writer_ready_and_copy_budget() {
    for changed in [
        "frontier",
        "owner",
        "qualification",
        "target",
        "copy",
        "expiry",
    ] {
        let mut fixture = credit_frontier_fixture(8193, Duration::ZERO);
        qualify_reported_target(&mut fixture);
        let mut ack = AuthoritativeStreamAckSnapshot::default();
        report_response_ack(
            &mut fixture,
            &mut ack,
            None,
            OffsetRange {
                start: 0,
                end: 4096,
            },
        );
        let end = fixture.stream.next_offset();
        report_response_ack(
            &mut fixture,
            &mut ack,
            Some(4096),
            OffsetRange { start: 8192, end },
        );
        age_reported_head_to_alternate_service(&fixture);
        let lane = TrafficClass::Throughput;
        let target = credit_frontier_target(&fixture.binding, 2);
        let targets = fixture.binding.sender_path_targets(lane, 4096);
        let mut candidate = fixture
            .sender
            .next_prepared_recovery(
                &fixture.binding,
                &fixture.stream,
                &ack,
                lane,
                &targets,
                &[target],
                Instant::now(),
            )
            .candidate
            .unwrap();
        let ResponseCopyAuthority::ReportedHead {
            owner,
            owner_qualified,
            expires_at,
            ..
        } = &mut candidate.authority
        else {
            panic!("expected early head");
        };
        match changed {
            "frontier" => report_response_ack(
                &mut fixture,
                &mut ack,
                None,
                OffsetRange {
                    start: 4096,
                    end: 4097,
                },
            ),
            "owner" => owner.incarnation += 1,
            "qualification" => *owner_qualified = true,
            "target" => candidate.target.incarnation += 1,
            "copy" => fixture.binding.record_reinjected_flight(
                credit_frontier_target(&fixture.binding, 1).key,
                &candidate.frame,
            ),
            "expiry" => *expires_at = Instant::now(),
            _ => unreachable!(),
        }
        let before = fixture.sender.optional_reinjection.reinjected_bytes();
        let ready = fixture.receivers[2]
            .writer_ready_boundary(target.path_instance_id)
            .unwrap();
        assert!(
            fixture
                .sender
                .commit_prepared_recovery(
                    &fixture.binding,
                    &fixture.stream,
                    &candidate,
                    ready,
                    None
                )
                .is_err(),
            "{changed}"
        );
        assert!(ready.receipt().is_current(), "{changed}");
        assert_eq!(
            fixture.sender.optional_reinjection.reinjected_bytes(),
            before
        );
        assert!(try_recv_reliable_path_command(&mut fixture.receivers[2]).is_none());
    }
}

#[test]
fn later_reported_gap_can_use_faster_alternate_at_loss_boundary_before_fallback() {
    let mut fixture = credit_frontier_fixture(8193, Duration::ZERO);
    qualify_reported_target(&mut fixture);
    let mut ack = AuthoritativeStreamAckSnapshot::default();
    // Scope starts after the head: it proves only the second extent missing,
    // without authorizing the exceptional covered-head rescue.
    let end = fixture.stream.next_offset();
    report_response_ack(
        &mut fixture,
        &mut ack,
        Some(4096),
        OffsetRange { start: 8192, end },
    );
    assert!(!ack.reports_frontier(&fixture.stream));
    let lane = TrafficClass::Throughput;
    let targets = fixture.binding.sender_path_targets(lane, 4096);
    let target = credit_frontier_target(&fixture.binding, 2);
    let (timing, _) = fixture
        .binding
        .observe_prepared_recovery_timing(
            OffsetRange {
                start: 4096,
                end: 8192,
            },
            |owner| {
                targets
                    .iter()
                    .find(|t| {
                        t.observation.key == owner.key
                            && t.observation.incarnation == owner.incarnation
                    })
                    .map(response_completion_snapshot)
            },
        )
        .unwrap();
    let loss_at = timing.loss_at.unwrap();
    assert!(loss_at < timing.fallback_at);
    let observe = |ack: &AuthoritativeStreamAckSnapshot, now| {
        fixture.sender.next_prepared_recovery(
            &fixture.binding,
            &fixture.stream,
            ack,
            lane,
            &targets,
            &[target],
            now,
        )
    };
    assert!(
        observe(&ack, loss_at - Duration::from_nanos(1))
            .candidate
            .is_none()
    );
    assert!(
        observe(&AuthoritativeStreamAckSnapshot::default(), loss_at)
            .candidate
            .is_none()
    );
    let due = observe(&ack, loss_at)
        .candidate
        .expect("scoped loss and a faster qualified target allow pipelined repair");
    assert_eq!(due.frame, fixture.frames[1]);
    assert!(due.authority.early_lane().is_none());
    assert!(due.authority.credit_frontier().is_none());
    assert_eq!(fixture.stream.data_ack_frontier(), 0);
    assert!(
        targets
            .iter()
            .all(|t| !t.observation.stale_for_original_data)
    );
}

#[test]
fn a_tcp_prefix_wait_needs_a_reported_lower_hole_and_ends_on_head_advance() {
    use crate::model::timing::OrderedCarrierCustodyMark;
    use crate::runtime::path::custody::CarrierCustody;

    let mut fixture = credit_frontier_fixture(8193, Duration::ZERO);
    qualify_reported_target(&mut fixture);
    let owner = credit_frontier_target(&fixture.binding, 0);
    let target = credit_frontier_target(&fixture.binding, 2);
    // The lower range already has copies on both alternatives. It cannot
    // use an exceptional third opportunity. The second range remains free.
    fixture
        .binding
        .record_reinjected_flight(target.key, &fixture.frames[0]);
    let lane = TrafficClass::Throughput;
    let mut ack = AuthoritativeStreamAckSnapshot::default();
    let end = fixture.stream.next_offset();
    report_response_ack(
        &mut fixture,
        &mut ack,
        Some(0),
        OffsetRange { start: 8192, end },
    );
    assert!(ack.reports_frontier(&fixture.stream));
    let targets = fixture.binding.sender_path_targets(lane, 4096);
    let range = OffsetRange {
        start: 4096,
        end: 8192,
    };
    fixture
        .binding
        .mark_original_custody_for_test(OrderedCarrierCustodyMark {
            instance: owner.path_instance_id,
            fifo_end: range.end,
        });
    let (timing, _) = fixture
        .binding
        .observe_prepared_recovery_timing(range, |identity| {
            targets
                .iter()
                .find(|t| {
                    t.observation.key == identity.key
                        && t.observation.incarnation == identity.incarnation
                })
                .map(response_completion_snapshot)
        })
        .unwrap();
    let now = timing.loss_at.unwrap();
    let progress = now - Duration::from_millis(1);
    let rtt = Duration::from_millis(10);
    fixture.receivers[0].publish_tcp_peer_service(
        owner.path_instance_id,
        None,
        CarrierCustody {
            native_prefix: None,
            sent_bytes: 16_384,
            delivered_bytes: 4096,
            progress_at: Some(progress),
            confirmed_marker_at: timing.assignment_at.checked_sub(Duration::from_millis(1)),
            pace_bps: 100_000_000.0,
            min_rtt: Some(rtt),
            native_repair_at: None,
            sustained: true,
        },
    );
    let held = fixture.sender.next_prepared_recovery(
        &fixture.binding,
        &fixture.stream,
        &ack,
        lane,
        &targets,
        &[target],
        now,
    );
    assert!(held.candidate.is_none());
    assert_eq!(
        held.next_deadline,
        Some((progress + rtt).min(timing.fallback_at))
    );
    // No new timing, capacity, or timer tick is necessary when the peer
    // exposes the second range as the first missing byte.
    report_response_ack(
        &mut fixture,
        &mut ack,
        None,
        OffsetRange {
            start: 0,
            end: 4096,
        },
    );
    assert_eq!(fixture.stream.data_ack_frontier(), 4096);
    let targets = fixture.binding.sender_path_targets(lane, 4096);
    let due = fixture
        .sender
        .next_prepared_recovery(
            &fixture.binding,
            &fixture.stream,
            &ack,
            lane,
            &targets,
            &[target],
            now,
        )
        .candidate
        .expect("an exposed head keeps its original loss opportunity");
    assert_eq!(due.frame, fixture.frames[1]);
}

fn active_tcp_alternate(
    fixture: &mut CreditFrontierFixture,
    now: Instant,
) -> (
    ResponseAcquisitionOutputId,
    crate::runtime::path::custody::CarrierCustody,
) {
    use crate::runtime::path::custody::CarrierCustody;
    let target = credit_frontier_target(&fixture.binding, 2);
    fixture
        .binding
        .set_output_peer_timing_for_test(target.key, 40.0, 0.0);
    // One 100 Mbps x 40 ms pipe is outside the sender's local queue.
    let fifo = CarrierCustody {
        native_prefix: None,
        sent_bytes: 1_000_000,
        delivered_bytes: 500_000,
        progress_at: Some(now - Duration::from_millis(1)),
        confirmed_marker_at: Some(now - Duration::from_millis(41)),
        pace_bps: 100_000_000.,
        min_rtt: Some(Duration::from_millis(40)),
        sustained: false,
        native_repair_at: None,
    };
    (target, fifo)
}

fn publish_alternate(
    fixture: &CreditFrontierFixture,
    target: ResponseAcquisitionOutputId,
    fifo: crate::runtime::path::custody::CarrierCustody,
    now: Instant,
) {
    use crate::runtime::path::tcp::peer_service::TcpPeerServiceSnapshot;
    fixture.receivers[2].publish_tcp_peer_service(
        target.path_instance_id,
        Some(TcpPeerServiceSnapshot {
            rate_bps: 100_000_000.,
            outstanding_bytes: fifo.outstanding_bytes(),
            app_limited: false,
            sustained: false,
            rate_observed_at: now,
        }),
        fifo,
    );
}

#[test]
fn live_tcp_alternate_may_advance_only_an_actual_reported_head() {
    let mut fixture = credit_frontier_fixture(8193, Duration::ZERO);
    qualify_reported_target(&mut fixture);
    let mut ack = AuthoritativeStreamAckSnapshot::default();
    report_response_ack(
        &mut fixture,
        &mut ack,
        None,
        OffsetRange {
            start: 0,
            end: 4096,
        },
    );
    let end = fixture.stream.next_offset();
    report_response_ack(
        &mut fixture,
        &mut ack,
        Some(4096),
        OffsetRange { start: 8192, end },
    );
    let owner = credit_frontier_target(&fixture.binding, 0);
    fixture
        .binding
        .set_output_peer_timing_for_test(owner.key, 120., 10.);
    let lane = TrafficClass::Throughput;
    let targets = fixture.binding.sender_path_targets(lane, 4096);
    let range = OffsetRange {
        start: 4096,
        end: 8192,
    };
    let (timing, _) = fixture
        .binding
        .observe_prepared_recovery_timing(range, |identity| {
            targets
                .iter()
                .find(|t| {
                    t.observation.key == identity.key
                        && t.observation.incarnation == identity.incarnation
                })
                .map(response_completion_snapshot)
        })
        .unwrap();
    // Age is past an idle-pipe append and before a complete drain. This
    // uses the assignment's actual timestamp and no sleep.
    let now = timing.assignment_at + Duration::from_millis(35);
    let (id, mut fifo) = active_tcp_alternate(&mut fixture, now);
    publish_alternate(&fixture, id, fifo, now);
    let mut targets = fixture.binding.sender_path_targets(lane, 4096);
    let index = targets
        .iter()
        .position(|t| t.observation.key == id.key)
        .unwrap();
    let service = measured_head_service(&targets[index], 4096, now).unwrap();
    let full = repair_completion(&targets[index], lane, 4096).unwrap();
    assert!(service.0 < now - timing.assignment_at && now - timing.assignment_at < full);
    assert_eq!(service.1, now + Duration::from_millis(39));
    let query = |ack: &AuthoritativeStreamAckSnapshot,
                 list: &[ResponseSenderPathTarget],
                 ready: &[ResponseAcquisitionOutputId],
                 at| {
        fixture.sender.next_prepared_recovery(
            &fixture.binding,
            &fixture.stream,
            ack,
            lane,
            list,
            ready,
            at,
        )
    };
    assert!(
        query(&Default::default(), &targets, &[id], now)
            .candidate
            .is_none()
    );
    assert!(query(&ack, &targets, &[], now).candidate.is_none());
    let candidate = query(&ack, &targets, &[id], now)
        .candidate
        .expect("timely observed append");
    assert_eq!(candidate.frame, fixture.frames[1]);
    let ResponseCopyAuthority::ReportedHead { expires_at, .. } = candidate.authority else {
        panic!("expected a revocable head race")
    };
    assert!(expires_at > now && expires_at <= service.1);
    // A prior busy period or the first credible retransmission invalidates
    // the marginal quote without changing the existing loss clock.
    targets[index].observation.has_tcp_progress = false;
    assert!(query(&ack, &targets, &[id], now).candidate.is_none());
    let loss = timing.loss_at.unwrap();
    let original = query(&ack, &targets, &[id], loss).candidate.unwrap();
    targets[index].observation.has_tcp_progress = true;
    let same = query(&ack, &targets, &[id], loss).candidate.unwrap();
    assert_eq!(original.frame, same.frame);
    assert!(matches!(same.authority, ResponseCopyAuthority::Due));
    fifo.native_repair_at = Some(now);
    publish_alternate(&fixture, id, fifo, now);
    let late = fixture.binding.sender_path_targets(lane, 4096);
    assert!(!late[index].observation.has_tcp_progress);
    assert!(query(&ack, &late, &[id], now).candidate.is_none());
}

#[test]
fn tcp_alternate_service_requires_local_progress_resolved_on_the_same_output() {
    let mut fixture = credit_frontier_fixture(8193, Duration::ZERO);
    qualify_reported_target(&mut fixture);
    let now = Instant::now();
    let (id, fifo) = active_tcp_alternate(&mut fixture, now);
    let target = |candidate| {
        publish_alternate(&fixture, id, candidate, now);
        fixture
            .binding
            .sender_path_targets(TrafficClass::Throughput, 4096)
            .into_iter()
            .find(|t| t.observation.key == id.key)
            .unwrap()
    };
    let t = target(fifo);
    let (eta, until) = measured_head_service(&t, 4096, now).unwrap();
    assert!(measured_head_service(&t, 4096, until).is_none());
    let mut q = t.clone();
    q.observation.ecf_rate_expires_at = Some(now + Duration::from_millis(2));
    assert_eq!(
        measured_head_service(&q, 4096, now).unwrap().1,
        now + Duration::from_millis(2)
    );
    assert!(measured_head_service(&q, 4096, now + Duration::from_millis(2)).is_none());
    for property in 0..10 {
        let mut alt = t.clone();
        let m = &mut alt.observation;
        match property {
            0 => m.snapshot.active_latency_sensitive_flows = 1,
            1 => m.has_fresh_tcp_peer_rate = false,
            2 => m.product_assignment_qualified = false,
            3 => m.snapshot.policy.backup = true,
            4 => m.snapshot.policy.expensive = true,
            5 => m.snapshot.state = scheduler::PathState::Suspect,
            6 => m.custody.progress_at = Some(now + Duration::from_micros(1)),
            7 => m.custody.min_rtt = None,
            8 => m.ecf_rate_expires_at = None,
            _ => m.snapshot.tcp_peer_unconfirmed_bytes = None,
        }
        assert!(
            measured_head_service(&alt, 4096, now).is_none(),
            "guard {property}"
        );
    }
    for property in 0..6 {
        let mut held = fifo;
        match property {
            0 => held.confirmed_marker_at = None,
            1 => held.delivered_bytes = 0,
            2 => held.sent_bytes = held.delivered_bytes,
            3 => held.pace_bps = 0.,
            4 => held.pace_bps = f64::INFINITY,
            _ => held.native_repair_at = Some(now),
        }
        assert!(
            measured_head_service(&target(held), 4096, now).is_none(),
            "receipt {property}"
        );
    }
    // A real unsent queue still counts. Marginal pricing can discount only
    // the pipeline and cannot erase a backlog in the selected writer.
    let mut loaded = t;
    loaded.observation.snapshot.queue_bytes = 500_000;
    assert!(
        measured_head_service(&loaded, 4096, now).unwrap().0 >= eta + Duration::from_millis(39)
    );
}

#[test]
fn bulk_ordered_owner_custody_replaces_reorder_and_age_repair() {
    use crate::model::timing::OrderedCarrierCustodyMark;
    use crate::runtime::path::custody::CarrierCustody;
    let mut fixture = credit_frontier_fixture(8193, Duration::ZERO);
    qualify_reported_target(&mut fixture);
    let mut ack = AuthoritativeStreamAckSnapshot::default();
    let end = fixture.stream.next_offset();
    report_response_ack(
        &mut fixture,
        &mut ack,
        Some(4096),
        OffsetRange { start: 8192, end },
    );
    let lane = TrafficClass::Throughput;
    let targets = fixture.binding.sender_path_targets(lane, 4096);
    let target = credit_frontier_target(&fixture.binding, 2);
    let owner = credit_frontier_target(&fixture.binding, 0);
    let range = OffsetRange {
        start: 4096,
        end: 8192,
    };
    fixture
        .binding
        .mark_original_custody_for_test(OrderedCarrierCustodyMark {
            instance: owner.path_instance_id,
            fifo_end: 8192,
        });
    let (timing, _) = fixture
        .binding
        .observe_prepared_recovery_timing(range, |identity| {
            targets
                .iter()
                .find(|t| {
                    t.observation.key == identity.key
                        && t.observation.incarnation == identity.incarnation
                })
                .map(response_completion_snapshot)
        })
        .unwrap();
    let loss_at = timing.loss_at.unwrap();
    let progressing = |now: Instant| CarrierCustody {
        native_prefix: None,
        sent_bytes: 16_384,
        delivered_bytes: 4096,
        progress_at: Some(now - Duration::from_millis(1)),
        confirmed_marker_at: timing.assignment_at.checked_sub(Duration::from_millis(1)),
        pace_bps: 100_000_000.0,
        min_rtt: Some(Duration::from_millis(10)),
        native_repair_at: None,
        sustained: true,
    };
    fixture.receivers[0].publish_tcp_peer_service(
        owner.path_instance_id,
        None,
        progressing(loss_at),
    );
    assert!(
        fixture
            .sender
            .next_prepared_recovery(
                &fixture.binding,
                &fixture.stream,
                &ack,
                lane,
                &targets,
                &[target],
                loss_at,
            )
            .candidate
            .is_some(),
        "a drained source keeps the completion race at the loss boundary"
    );
    fixture.receivers[0].publish_tcp_peer_service(
        owner.path_instance_id,
        None,
        CarrierCustody {
            confirmed_marker_at: Some(timing.assignment_at + Duration::from_micros(1)),
            ..progressing(loss_at)
        },
    );
    assert!(
        fixture
            .sender
            .next_prepared_recovery(
                &fixture.binding,
                &fixture.stream,
                &ack,
                lane,
                &targets,
                &[target],
                loss_at,
            )
            .candidate
            .is_none(),
        "bytes the peer already read are never raced, even at completion"
    );
    fixture
        .sender
        .enqueue_data_for_lane(Bytes::from(vec![7; 4096]), lane);
    let publish = |custody| {
        fixture.receivers[0].publish_tcp_peer_service(owner.path_instance_id, None, custody)
    };
    let observe = |now| {
        fixture
            .sender
            .next_prepared_recovery(
                &fixture.binding,
                &fixture.stream,
                &ack,
                lane,
                &targets,
                &[target],
                now,
            )
            .candidate
    };
    for now in [
        loss_at,
        timing.fallback_at,
        timing.fallback_at + Duration::from_secs(5),
    ] {
        publish(progressing(now));
        assert!(
            observe(now).is_none(),
            "a later ACK and the assignment's age are not loss while its FIFO progresses"
        );
    }
    let stalled_at = timing.assignment_at + Duration::from_secs(3);
    publish(CarrierCustody {
        progress_at: Some(timing.assignment_at),
        ..progressing(stalled_at)
    });
    let due = observe(stalled_at).expect("custody lapses after an RTO of silence");
    assert!(
        fixture.frames.contains(&due.frame),
        "repair resumes on the stalled owner's own ranges"
    );
    let delivered = CarrierCustody {
        confirmed_marker_at: Some(timing.assignment_at + Duration::from_micros(1)),
        ..progressing(timing.fallback_at)
    };
    publish(delivered);
    assert!(
        observe(timing.fallback_at).is_none(),
        "read by the peer: only its Data ACK is outstanding"
    );
    let backstop = timing.fallback_at + (timing.fallback_at - timing.assignment_at);
    assert!(
        observe(backstop).is_some(),
        "a missing Data ACK still recovers"
    );
}

#[test]
fn bulk_native_owner_custody_replaces_reorder_and_age_repair() {
    use crate::model::timing::OrderedCarrierCustodyMark;
    use crate::runtime::path::native_commitment::tests::fixture as native_fixture;
    use quinn::{SendStreamCustody, SendStreamDelivery, SendStreamProgress};
    let mut fixture =
        credit_frontier_fixture_with_owner(UnderlayProtocol::Udp, 8193, Duration::ZERO);
    let (commitment, native) = native_fixture();
    fixture.receivers[0]
        .bind_native_commitment(commitment.clone())
        .unwrap();
    qualify_reported_target(&mut fixture);
    let mut ack = AuthoritativeStreamAckSnapshot::default();
    let end = fixture.stream.next_offset();
    report_response_ack(
        &mut fixture,
        &mut ack,
        Some(4096),
        OffsetRange { start: 8192, end },
    );
    let lane = TrafficClass::Throughput;
    let targets = fixture.binding.sender_path_targets(lane, 4096);
    let target = credit_frontier_target(&fixture.binding, 2);
    let owner_instance = fixture
        .binding
        .output_path_instance_for_test(CarrierPathKey {
            underlay: UnderlayProtocol::Udp,
            path_id: PathId(0),
        })
        .expect("QUIC owner output");
    let range = OffsetRange {
        start: 4096,
        end: 8192,
    };
    // The owner's stream wrote two earlier transactions and then both
    // Originals, each with 64 native bytes of framing. The second Original
    // ends at payload position 2 MiB + 8 KiB.
    let earlier = || Frame::StreamData {
        stream_id: StreamId(55),
        offset: 0,
        payload: Bytes::from(vec![0; 1 << 20]),
    };
    let mut native_end = 0;
    for frame in [
        earlier(),
        earlier(),
        fixture.frames[0].clone(),
        fixture.frames[1].clone(),
    ] {
        let Frame::StreamData { payload, .. } = &frame else {
            unreachable!()
        };
        native_end += payload.len() as u64 + 64;
        native.publish(Ok(SendStreamProgress {
            accepted_end: native_end,
            first_unpacketized: native_end,
        }));
        commitment.record_written(std::slice::from_ref(&frame));
    }
    let fifo_end = (2 << 20) + 8192;
    fixture
        .binding
        .mark_original_custody_for_test(OrderedCarrierCustodyMark {
            instance: owner_instance,
            fifo_end,
        });
    let (timing, _) = fixture
        .binding
        .observe_prepared_recovery_timing(range, |identity| {
            targets
                .iter()
                .find(|t| {
                    t.observation.key == identity.key
                        && t.observation.incarnation == identity.incarnation
                })
                .map(response_completion_snapshot)
        })
        .unwrap();
    let loss_at = timing.loss_at.unwrap();
    let acknowledged = |acked_end: u64, acked_at: Instant| SendStreamCustody {
        delivery: SendStreamDelivery {
            prefix_acked_at: None,
            accepted_end: native_end,
            acked_end,
            acked_at: Some(acked_at),
            lost_at: None,
        },
        min_rtt: Duration::from_millis(10),
    };
    let observe = |fixture: &CreditFrontierFixture, now: Instant| {
        fixture
            .sender
            .next_prepared_recovery(
                &fixture.binding,
                &fixture.stream,
                &ack,
                lane,
                &targets,
                &[target],
                now,
            )
            .candidate
    };
    // Two native acknowledgements a sample apart measure the stream's pace.
    let first_ack = loss_at - Duration::from_millis(30);
    native.publish_custody(acknowledged((1 << 20) + 64, first_ack));
    observe(&fixture, first_ack);
    native.publish_custody(acknowledged(
        (2 << 20) + 128,
        first_ack + Duration::from_millis(20),
    ));
    let progressing = |now: Instant| acknowledged((2 << 20) + 128, now - Duration::from_millis(1));
    native.publish_custody(progressing(loss_at));
    assert!(
        observe(&fixture, loss_at).is_some(),
        "a drained source keeps the completion race at the loss boundary"
    );
    fixture
        .sender
        .enqueue_data_for_lane(Bytes::from(vec![7; 4096]), lane);
    for now in [
        loss_at,
        timing.fallback_at,
        timing.fallback_at + Duration::from_secs(5),
    ] {
        native.publish_custody(progressing(now));
        assert!(
            observe(&fixture, now).is_none(),
            "a later ACK and the assignment's age are not loss while the stream progresses"
        );
    }
    // A native retransmission invalidates the old projection, but the
    // post-claim contiguous receipt still proves this owner is working.
    // The prepared and independent queued producers must agree even at
    // the original fallback and for a gap scoped above the frontier.
    let now = timing.fallback_at;
    let advanced = now - Duration::from_millis(1);
    let mut partial = acknowledged((2 << 20) + 129, advanced);
    partial.delivery.prefix_acked_at = Some(advanced);
    partial.delivery.lost_at = Some(advanced);
    native.publish_custody(partial);
    let credit = fixture.stream.send_credit_bytes();
    assert!(credit > 0);
    assert!(observe(&fixture, now).is_none());
    let queued_until = |at| {
        fixture.binding.queued_repair_hold_until(
            range,
            crate::runtime::path::custody::QueuedRepair::new(lane, fixture.sender.data_bytes(), at)
                .credited(credit, timing.fallback_at),
        )
    };
    let until = advanced + (timing.fallback_at - timing.assignment_at);
    assert_eq!(queued_until(now), Some(until));
    assert_eq!(queued_until(until), None);
    assert!(observe(&fixture, until).is_some());
    let stalled_at = timing.fallback_at + Duration::from_secs(8);
    native.publish_custody(acknowledged(
        (2 << 20) + 128,
        timing.fallback_at + Duration::from_secs(5),
    ));
    let due = observe(&fixture, stalled_at).expect("custody lapses after a PTO of silence");
    assert!(
        fixture.frames.contains(&due.frame),
        "repair resumes on the stalled owner's own ranges"
    );
    native.publish_custody(acknowledged(native_end, timing.fallback_at));
    assert!(
        observe(&fixture, timing.fallback_at).is_none(),
        "natively acknowledged: only its Data ACK is outstanding"
    );
    let backstop = timing.fallback_at + (timing.fallback_at - timing.assignment_at);
    assert!(
        observe(&fixture, backstop).is_some(),
        "a missing Data ACK still recovers"
    );
}

#[test]
fn queued_repair_holds_while_native_owner_custody_vouches() {
    use crate::model::timing::OrderedCarrierCustodyMark;
    use crate::runtime::path::native_commitment::tests::fixture as native_fixture;
    use quinn::{SendStreamCustody, SendStreamDelivery, SendStreamProgress};
    let mut fixture =
        credit_frontier_fixture_with_owner(UnderlayProtocol::Udp, 8193, Duration::ZERO);
    let (commitment, native) = native_fixture();
    fixture.receivers[0]
        .bind_native_commitment(commitment.clone())
        .unwrap();
    let owner_instance = fixture
        .binding
        .output_path_instance_for_test(CarrierPathKey {
            underlay: UnderlayProtocol::Udp,
            path_id: PathId(0),
        })
        .expect("QUIC owner output");
    let range = OffsetRange {
        start: 4096,
        end: 8192,
    };
    let lane = TrafficClass::Throughput;
    let hold = |now: Instant, waiting: usize| {
        fixture.binding.queued_repair_hold_until(
            range,
            crate::runtime::path::custody::QueuedRepair::new(lane, waiting, now),
        )
    };
    let now = Instant::now() + Duration::from_millis(50);
    assert_eq!(hold(now, 4096), None, "unmarked Originals keep the epochs");
    let mut native_end = 0;
    for frame in fixture.frames.iter() {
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
    fixture
        .binding
        .mark_original_custody_for_test(OrderedCarrierCustodyMark {
            instance: owner_instance,
            fifo_end: 8192,
        });
    let acknowledged = |acked_end: u64, acked_at: Instant| SendStreamCustody {
        delivery: SendStreamDelivery {
            prefix_acked_at: None,
            accepted_end: native_end,
            acked_end,
            acked_at: Some(acked_at),
            lost_at: None,
        },
        min_rtt: Duration::from_millis(10),
    };
    // The first Original is acknowledged natively; the second is in transit
    // on a stream that keeps confirming.
    native.publish_custody(acknowledged(4096 + 64, now - Duration::from_millis(1)));
    let held = hold(now, 4096).expect("progressing bulk custody holds the frontier");
    assert!(held > now);
    assert_eq!(
        hold(now, 0),
        None,
        "a completing transfer keeps the time-threshold race"
    );
    assert_eq!(
        hold(held, 4096),
        None,
        "silence for a recovery interval lapses the hold"
    );
    native.publish_custody(acknowledged(native_end, now));
    let delivered = hold(now, 0).expect("natively received bytes wait for their Data ACK");
    assert!(delivered > now);
    assert_eq!(
        hold(delivered, 0),
        None,
        "a missing Data ACK still recovers"
    );
}

#[test]
fn tcp_prefix_alone_cannot_hold_an_unpriced_queue() {
    use crate::model::timing::OrderedCarrierCustodyMark;
    use crate::runtime::path::custody::CarrierCustody;
    let fixture = credit_frontier_fixture(8193, Duration::ZERO);
    let owner = credit_frontier_target(&fixture.binding, 0);
    assert_eq!(owner.key.underlay, UnderlayProtocol::Tcp);
    let range = OffsetRange {
        start: 4096,
        end: 8192,
    };
    fixture
        .binding
        .mark_original_custody_for_test(OrderedCarrierCustodyMark {
            instance: owner.path_instance_id,
            fifo_end: 8192,
        });
    let now = Instant::now() + Duration::from_millis(50);
    let progressing = CarrierCustody {
        native_prefix: None,
        sent_bytes: 16_384,
        delivered_bytes: 4096,
        progress_at: Some(now - Duration::from_millis(1)),
        confirmed_marker_at: None,
        pace_bps: 100_000_000.0,
        min_rtt: Some(Duration::from_millis(10)),
        native_repair_at: None,
        sustained: true,
    };
    // An unpriced tail has no alternate service comparison.
    fixture.receivers[0].publish_tcp_peer_service(owner.path_instance_id, None, progressing);
    assert_eq!(
        fixture.binding.queued_repair_hold_until(
            range,
            crate::runtime::path::custody::QueuedRepair::new(TrafficClass::Throughput, 4096, now)
        ),
        None
    );
    fixture.receivers[0].publish_tcp_peer_service(
        owner.path_instance_id,
        None,
        CarrierCustody {
            delivered_bytes: 8192,
            ..progressing
        },
    );
    assert_eq!(
        fixture.binding.queued_repair_hold_until(
            range,
            crate::runtime::path::custody::QueuedRepair::new(TrafficClass::Throughput, 0, now)
        ),
        None
    );
}

#[test]
fn model_trial_reported_frontier_response_partial_ack_and_stale_identity_revoke_apply() {
    for change in [
        "interior_ack",
        "prefix_ack",
        "frame",
        "owner",
        "target",
        "max",
    ] {
        let mut fixture = credit_frontier_fixture(8193, Duration::from_secs(10));
        qualify_reported_target(&mut fixture);
        let mut ack_state = AuthoritativeStreamAckSnapshot::default();
        report_response_ack(
            &mut fixture,
            &mut ack_state,
            Some(0),
            OffsetRange {
                start: 4096,
                end: 8192,
            },
        );
        let target = credit_frontier_target(&fixture.binding, 2);
        let mut candidate = fixture
            .sender
            .next_prepared_recovery(
                &fixture.binding,
                &fixture.stream,
                &ack_state,
                TrafficClass::Throughput,
                &fixture
                    .binding
                    .sender_path_targets(TrafficClass::Throughput, 4096),
                &[target],
                Instant::now(),
            )
            .candidate
            .unwrap();
        assert!(
            candidate
                .authority
                .credit_frontier()
                .unwrap()
                .reported_gap
                .is_some()
        );
        match change {
            "interior_ack" => report_response_ack(
                &mut fixture,
                &mut ack_state,
                Some(0),
                OffsetRange {
                    start: 512,
                    end: 1024,
                },
            ),
            "prefix_ack" => report_response_ack(
                &mut fixture,
                &mut ack_state,
                Some(0),
                OffsetRange {
                    start: 0,
                    end: 1024,
                },
            ),
            "frame" => candidate.frame = fixture.frames[1].clone(),
            "owner" => {
                let ResponseCopyAuthority::CreditFrontier(proof) = &mut candidate.authority else {
                    panic!("expected a credit frontier");
                };
                proof.owner.incarnation += 1
            }
            "target" => candidate.target.incarnation += 1,
            "max" => fixture
                .stream
                .update_max_offset(fixture.stream.peer_max_offset() + 4096),
            _ => unreachable!(),
        }
        if change == "interior_ack" {
            assert_eq!(
                fixture.stream.data_ack_frontier(),
                0,
                "F equality alone cannot validate an interior-ACK-stale proof"
            );
        }
        let before = fixture.sender.optional_reinjection.reinjected_bytes();
        let ready = fixture.receivers[2]
            .writer_ready_boundary(target.path_instance_id)
            .unwrap();
        let result = fixture.sender.commit_prepared_recovery(
            &fixture.binding,
            &fixture.stream,
            &candidate,
            ready,
            None,
        );
        if change == "max" {
            result.expect("new MAX does not erase an already reported, still-retained gap");
            assert!(!ready.receipt().is_current());
            let command = try_recv_reliable_path_command(&mut fixture.receivers[2]).unwrap();
            assert!(
                matches!(command,ReliablePathCommand::SendFrame(ref frame) if *frame==fixture.frames[0])
            );
            fixture.receivers[2].release_pending_command_bytes(
                crate::protocol::frame::reliable_path_frame_pacing_bytes(&fixture.frames[0]),
            );
        } else {
            assert!(result.is_err(), "stale {change} proof must not publish");
            assert!(ready.receipt().is_current());
            assert_eq!(
                fixture.sender.optional_reinjection.reinjected_bytes(),
                before
            );
            assert!(try_recv_reliable_path_command(&mut fixture.receivers[2]).is_none());
        }
    }
}

#[test]
fn model_trial_reported_frontier_response_requires_fallback_scope_and_real_ready() {
    for blocked in ["young", "scope_above_head", "not_ready"] {
        let mut fixture = credit_frontier_fixture(
            8193,
            if blocked == "young" {
                Duration::ZERO
            } else {
                Duration::from_secs(10)
            },
        );
        qualify_reported_target(&mut fixture);
        let mut ack_state = AuthoritativeStreamAckSnapshot::default();
        let (scope, range) = if blocked == "scope_above_head" {
            (
                Some(4096),
                OffsetRange {
                    start: 6144,
                    end: 8192,
                },
            )
        } else {
            (
                Some(0),
                OffsetRange {
                    start: 4096,
                    end: 8192,
                },
            )
        };
        report_response_ack(&mut fixture, &mut ack_state, scope, range);
        let target = credit_frontier_target(&fixture.binding, 2);
        let selected = if blocked == "not_ready" {
            vec![]
        } else {
            vec![target]
        };
        let now = Instant::now();
        let result = fixture.sender.next_prepared_recovery(
            &fixture.binding,
            &fixture.stream,
            &ack_state,
            TrafficClass::Latency,
            &fixture
                .binding
                .sender_path_targets(TrafficClass::Latency, 4096),
            &selected,
            now,
        );
        if blocked == "scope_above_head" {
            assert!(!ack_state.reports_frontier(&fixture.stream));
            assert!(result.candidate.is_none_or(|c| {
                crate::protocol::frame::reliable_stream_frame_extent(&c.frame)
                    .is_some_and(|(start, _, _)| start >= 4096)
            }));
        } else {
            assert!(
                result.candidate.is_none(),
                "{blocked} cannot publish covered head"
            );
            if blocked == "young" {
                assert!(result.next_deadline.is_some_and(|at| at > now));
            }
        }
    }
}

#[test]
fn model_trial_reported_frontier_response_uses_scoped_gap_not_spare_credit() {
    for scoped in [false, true] {
        let mut fixture = credit_frontier_fixture(8193, Duration::from_secs(10));
        qualify_reported_target(&mut fixture);
        let mut ack_state = AuthoritativeStreamAckSnapshot::default();
        let ack = begin_reliable_stream_ack(
            &fixture.stream,
            scoped.then_some(0),
            vec![OffsetRange {
                start: 4096,
                end: 8192,
            }],
        )
        .unwrap();
        fixture.stream.apply_ack(ack.ranges()).unwrap();
        fixture
            .binding
            .release_normalized_acked_ranges(ack.ranges());
        update_reinjection_authoritative_ack_snapshot(&mut ack_state, &ack, &fixture.stream);
        assert_eq!(ack_state.has_gaps(), scoped);
        assert_eq!(fixture.stream.data_ack_frontier(), 0);
        assert_eq!(
            fixture.stream.next_offset() + 1,
            fixture.stream.peer_max_offset()
        );
        let target = credit_frontier_target(&fixture.binding, 2);
        // Real writer occupancy, not a fabricated Ready counter.
        let ready = fixture.receivers[2]
            .writer_ready_boundary(target.path_instance_id)
            .unwrap();
        let now = Instant::now();
        let old_deadline = fixture
            .binding
            .reinjection_suppression_deadline(&fixture.frames[0])
            .unwrap();
        assert!(
            old_deadline > now,
            "the old accepted copy still suppresses the head"
        );
        let result = fixture.sender.next_prepared_recovery(
            &fixture.binding,
            &fixture.stream,
            &ack_state,
            TrafficClass::Throughput,
            &fixture
                .binding
                .sender_path_targets(TrafficClass::Throughput, 4096),
            &[target],
            now,
        );
        if !scoped {
            assert!(
                result.candidate.is_none(),
                "positive receipt without scope proves no missing head"
            );
            assert!(ready.receipt().is_current());
            continue;
        }
        let candidate = result.candidate.expect(
            "model trial: mature reported head can use a vacant slot despite spare assignment credit",
        );
        assert_eq!(candidate.frame, fixture.frames[0]);
        assert!(candidate.authority.credit_frontier().is_some());
        assert!(candidate.authority.early_lane().is_none());
        fixture
            .sender
            .commit_prepared_recovery(&fixture.binding, &fixture.stream, &candidate, ready, None)
            .unwrap();
        assert!(!ready.receipt().is_current());
        let command = try_recv_reliable_path_command(&mut fixture.receivers[2]).unwrap();
        assert!(
            matches!(&command, ReliablePathCommand::SendFrame(frame) if *frame == fixture.frames[0])
        );
        fixture.receivers[2].release_pending_command_bytes(
            crate::protocol::frame::reliable_path_frame_pacing_bytes(&fixture.frames[0]),
        );
        for index in [1, 2] {
            let identity = credit_frontier_target(&fixture.binding, index);
            assert_eq!(
                fixture.binding.accepted_reinjected_data_in_flight_bytes_at(
                    ServerReinjectionOutputIdentity {
                        key: identity.key,
                        incarnation: identity.incarnation
                    },
                ),
                4096,
                "old and new copies keep their own current debt"
            );
        }
        let next_ready = fixture.receivers[2]
            .writer_ready_boundary(target.path_instance_id)
            .unwrap();
        assert!(
            fixture
                .sender
                .commit_prepared_recovery(
                    &fixture.binding,
                    &fixture.stream,
                    &candidate,
                    next_ready,
                    None,
                )
                .is_err(),
            "the accepted slot is not renewed by another frontier query"
        );
        assert!(next_ready.receipt().is_current());
    }
}

#[test]
fn reported_unqualified_quic_head_races_slow_progressing_custody_but_not_fast_or_delivered() {
    use crate::model::timing::OrderedCarrierCustodyMark;
    use crate::runtime::path::native_commitment::tests::fixture as native_fixture;
    use quinn::{SendStreamCustody, SendStreamDelivery, SendStreamProgress};

    let mut fixture =
        credit_frontier_fixture_with_owner(UnderlayProtocol::Udp, 8193, Duration::ZERO);
    let (commitment, native) = native_fixture();
    fixture.receivers[0]
        .bind_native_commitment(commitment.clone())
        .unwrap();
    qualify_reported_target(&mut fixture);
    let mut ack = AuthoritativeStreamAckSnapshot::default();
    report_response_ack(
        &mut fixture,
        &mut ack,
        None,
        OffsetRange {
            start: 0,
            end: 4096,
        },
    );
    let end = fixture.stream.next_offset();
    report_response_ack(
        &mut fixture,
        &mut ack,
        Some(4096),
        OffsetRange { start: 8192, end },
    );
    assert_eq!(fixture.stream.data_ack_frontier(), 4096);
    assert!(ack.reports_frontier(&fixture.stream));
    let lane = TrafficClass::Throughput;
    let target = credit_frontier_target(&fixture.binding, 2);
    let owner_key = CarrierPathKey {
        underlay: UnderlayProtocol::Udp,
        path_id: PathId(0),
    };
    let owner_instance = fixture
        .binding
        .output_path_instance_for_test(owner_key)
        .expect("QUIC owner output");
    // Give the slow QUIC owner 1.0 s local RTT (`loss_at = 1125 ms`) so the
    // speculative ReportedHead window `[ready_at ~ 219 ms, loss_at - alt ~ 906 ms]`
    // is wide open around `slow_now = now + 305 ms` while staying well before `loss_at`.
    let slow_owner_metrics = delayed_native_metrics();
    fixture.binding.update_path_metrics_for_instance(
        owner_key,
        owner_instance,
        slow_owner_metrics,
        crate::runtime::stream::response::ServerPathMetricsSource::LocalSender,
    );
    // Seed a small initial probe frame so its ACK establishes a live `pace_bps`
    // in `NativeFifoCustody` (producing real `OrderedCarrierCustody::Progressing`),
    // followed by a 512 KiB backlog ahead of the reported head.
    let seed_probe = Frame::StreamData {
        stream_id: StreamId(55),
        offset: 0,
        payload: Bytes::from(vec![0; 4 * 1024]),
    };
    let backlog_chunk = || Frame::StreamData {
        stream_id: StreamId(55),
        offset: 0,
        payload: Bytes::from(vec![0; 256 * 1024]),
    };
    let mut native_end = 0u64;
    let mut seed_native_end = 0u64;
    for (idx, frame) in [
        seed_probe,
        backlog_chunk(),
        backlog_chunk(),
        fixture.frames[0].clone(),
        fixture.frames[1].clone(),
    ]
    .into_iter()
    .enumerate()
    {
        let Frame::StreamData { payload, .. } = &frame else {
            unreachable!()
        };
        native_end += payload.len() as u64 + 64;
        if idx == 0 {
            seed_native_end = native_end;
        }
        native.publish(Ok(SendStreamProgress {
            accepted_end: native_end,
            first_unpacketized: native_end,
        }));
        commitment.record_written(std::slice::from_ref(&frame));
    }
    let fifo_end = (4 * 1024) + (512 * 1024) + 8192;
    fixture
        .binding
        .mark_original_custody_for_test(OrderedCarrierCustodyMark {
            instance: owner_instance,
            fifo_end,
        });
    fixture
        .sender
        .enqueue_data_for_lane(Bytes::from(vec![7; 4096]), lane);
    let targets = fixture.binding.sender_path_targets(lane, 4096);
    let now = Instant::now();
    // Acknowledge `seed_probe` (4 KiB) over 300 ms (>= `min_rtt = 250 ms`) -> ~109 kbps
    // `pace_bps`, giving ~39 s FIFO backlog (`base >> 2 * min_rtt = 500 ms`) with
    // fresh `progress_at`, while `slow_now = now + 305 ms` sits cleanly inside the
    // speculative `[ready_at ~ 219 ms, loss_at - alt ~ 906 ms]` ReportedHead window.
    let min_rtt = Duration::from_millis(250);
    native.publish_custody(SendStreamCustody {
        delivery: SendStreamDelivery {
            prefix_acked_at: None,
            accepted_end: native_end,
            acked_end: seed_native_end,
            acked_at: Some(now + Duration::from_millis(300)),
            lost_at: None,
        },
        min_rtt,
    });
    let slow_now = now + Duration::from_millis(305);
    let candidate = fixture
        .sender
        .next_prepared_recovery(
            &fixture.binding,
            &fixture.stream,
            &ack,
            lane,
            &targets,
            &[target],
            slow_now,
        )
        .candidate
        .expect("slow progressing unqualified QUIC head must race on faster qualified alternate");
    assert!(matches!(
        candidate.authority,
        ResponseCopyAuthority::ReportedHead { .. }
    ));
    assert_eq!(candidate.frame, fixture.frames[1]);

    // A healthy fast-progressing clean high-RTT QUIC owner (`base <= 2 * min_rtt`,
    // `silence == 0`) must NOT be speculatively raced during its normal 1-RTT
    // propagation window (avoiding qualification starvation on asymmetric RTTs).
    let mut fast_fixture =
        credit_frontier_fixture_with_owner(UnderlayProtocol::Udp, 8193, Duration::ZERO);
    let (fast_commitment, fast_native) = native_fixture();
    fast_fixture.receivers[0]
        .bind_native_commitment(fast_commitment.clone())
        .unwrap();
    qualify_reported_target(&mut fast_fixture);
    let mut fast_ack = AuthoritativeStreamAckSnapshot::default();
    report_response_ack(
        &mut fast_fixture,
        &mut fast_ack,
        None,
        OffsetRange {
            start: 0,
            end: 4096,
        },
    );
    let fast_end = fast_fixture.stream.next_offset();
    report_response_ack(
        &mut fast_fixture,
        &mut fast_ack,
        Some(4096),
        OffsetRange {
            start: 8192,
            end: fast_end,
        },
    );
    let fast_target = credit_frontier_target(&fast_fixture.binding, 2);
    let fast_owner_instance = fast_fixture
        .binding
        .output_path_instance_for_test(CarrierPathKey {
            underlay: UnderlayProtocol::Udp,
            path_id: PathId(0),
        })
        .expect("QUIC owner output");
    // Seed a 1 MiB frame ACKed in 300 ms (~28 Mbps) followed by only 8 KiB
    // (`base = min_rtt = 250 ms <= 2 * min_rtt = 500 ms`, `silence = 0`).
    let fast_seed = Frame::StreamData {
        stream_id: StreamId(56),
        offset: 0,
        payload: Bytes::from(vec![0; 1024 * 1024]),
    };
    let mut fast_native_end = 0u64;
    let mut fast_seed_end = 0u64;
    for (idx, frame) in [
        fast_seed,
        fast_fixture.frames[0].clone(),
        fast_fixture.frames[1].clone(),
    ]
    .into_iter()
    .enumerate()
    {
        let Frame::StreamData { payload, .. } = &frame else {
            unreachable!()
        };
        fast_native_end += payload.len() as u64 + 64;
        if idx == 0 {
            fast_seed_end = fast_native_end;
        }
        fast_native.publish(Ok(SendStreamProgress {
            accepted_end: fast_native_end,
            first_unpacketized: fast_native_end,
        }));
        fast_commitment.record_written(std::slice::from_ref(&frame));
    }
    fast_fixture
        .binding
        .mark_original_custody_for_test(OrderedCarrierCustodyMark {
            instance: fast_owner_instance,
            fifo_end: (1024 * 1024) + 8192,
        });
    fast_fixture
        .sender
        .enqueue_data_for_lane(Bytes::from(vec![7; 4096]), lane);
    fast_fixture.binding.update_path_metrics_for_instance(
        owner_key,
        fast_owner_instance,
        slow_owner_metrics,
        crate::runtime::stream::response::ServerPathMetricsSource::LocalSender,
    );
    let fast_targets = fast_fixture.binding.sender_path_targets(lane, 4096);
    let fast_now = Instant::now();
    fast_native.publish_custody(SendStreamCustody {
        delivery: SendStreamDelivery {
            prefix_acked_at: None,
            accepted_end: fast_native_end,
            acked_end: fast_seed_end,
            acked_at: Some(fast_now + Duration::from_millis(300)),
            lost_at: None,
        },
        min_rtt,
    });
    assert!(
        fast_fixture
            .sender
            .next_prepared_recovery(
                &fast_fixture.binding,
                &fast_fixture.stream,
                &fast_ack,
                lane,
                &fast_targets,
                &[fast_target],
                fast_now + Duration::from_millis(305),
            )
            .candidate
            .is_none(),
        "healthy fast-progressing high-RTT QUIC within 1-RTT propagation must not be head-raced"
    );

    // Once native peer delivery is confirmed (`Delivered`), head_race must stop immediately.
    native.publish_custody(SendStreamCustody {
        delivery: SendStreamDelivery {
            prefix_acked_at: None,
            accepted_end: native_end,
            acked_end: native_end,
            acked_at: Some(slow_now),
            lost_at: None,
        },
        min_rtt,
    });
    assert!(
        fixture
            .sender
            .next_prepared_recovery(
                &fixture.binding,
                &fixture.stream,
                &ack,
                lane,
                &targets,
                &[target],
                slow_now,
            )
            .candidate
            .is_none(),
        "Delivered custody must never trigger speculative ReportedHead racing",
    );
}

#[test]
fn reported_head_window_enforces_pending_wake_healthy_progress_and_draining_regime() {
    use super::super::{ReportedHeadRace, reported_head_window};
    use crate::model::timing::{OrderedCarrierCustody, ReliableDataAckGapTiming};

    let now = Instant::now();
    let alt = Duration::from_millis(20);
    let timing = ReliableDataAckGapTiming {
        assignment_at: now - Duration::from_millis(5),
        loss_at: Some(now + Duration::from_millis(200)),
        fallback_at: now + Duration::from_millis(600),
    };

    // 1. Slow progressing custody (`base = 500ms > 2 * 100ms`) BEFORE
    //    `assignment_at + alt` returns `Pending { ready_at }`.
    let slow_progressing = OrderedCarrierCustody::Progressing {
        base: Duration::from_millis(500),
        progress_at: now,
        grace: Duration::from_millis(100),
        lapses_at: now + Duration::from_millis(400),
    };
    let pending = reported_head_window(
        timing,
        Some(Duration::from_millis(500)),
        Some(slow_progressing),
        Some(slow_progressing),
        Duration::from_millis(10),
        alt,
        now,
    );
    assert_eq!(
        pending,
        Some(ReportedHeadRace::Pending {
            ready_at: timing.assignment_at + alt,
        })
    );

    // 2. Healthy fast-progressing high-RTT owner (`base = 120ms <= 2 * 120ms`,
    //    `silence == 0`) must NOT race during normal 1-RTT propagation plus
    //    bounded RTT jitter (`min_rtt + min(rttvar, min_rtt)`), yet must return
    //    `Pending { ready_at: progress_at + grace + min(rttvar, grace) }` so a silent
    //    owner wakes cleanly without needing another ACK, and become `Ready`
    //    once `grace + min(rttvar, grace)` elapses.
    let healthy_high_rtt = OrderedCarrierCustody::Progressing {
        base: Duration::from_millis(120),
        progress_at: now,
        grace: Duration::from_millis(120),
        lapses_at: now + Duration::from_millis(400),
    };
    let owner_rttvar = Duration::from_millis(10);
    let aged_timing = ReliableDataAckGapTiming {
        assignment_at: now - Duration::from_millis(30),
        ..timing
    };
    assert_eq!(
        reported_head_window(
            aged_timing,
            Some(Duration::from_millis(120)),
            Some(healthy_high_rtt),
            Some(healthy_high_rtt),
            owner_rttvar,
            alt,
            now,
        ),
        Some(ReportedHeadRace::Pending {
            ready_at: now + Duration::from_millis(130),
        }),
        "healthy progressing owner within 1-RTT + rttvar propagation must defer via Pending"
    );
    assert_eq!(
        reported_head_window(
            aged_timing,
            Some(Duration::from_millis(120)),
            Some(healthy_high_rtt),
            Some(healthy_high_rtt),
            owner_rttvar,
            alt,
            now + Duration::from_millis(120),
        ),
        Some(ReportedHeadRace::Pending {
            ready_at: now + Duration::from_millis(130),
        }),
        "normal jitter at bare min_rtt must still remain Pending until min_rtt + rttvar"
    );
    assert!(
        matches!(
            reported_head_window(
                aged_timing,
                Some(Duration::from_millis(120)),
                Some(healthy_high_rtt),
                Some(healthy_high_rtt),
                owner_rttvar,
                alt,
                now + Duration::from_millis(130),
            ),
            Some(ReportedHeadRace::Ready { .. })
        ),
        "once min_rtt + rttvar silence elapses with no further ACKs, reported_head_window must transition to Ready"
    );

    // 3. Draining regime (`effective_custody = None`, `owner_custody = Some(Progressing)`):
    //    uses consistent non-custody `owner_completion` and `target_deadline`,
    //    never mixing `owner_custody` (`loss_at`) with `effective_custody = None`.
    let draining_timing = ReliableDataAckGapTiming {
        assignment_at: now - Duration::from_millis(30),
        loss_at: Some(now + Duration::from_millis(120)),
        fallback_at: now + Duration::from_millis(400),
    };
    // With optimistic scheduler `owner_completion = 50 ms`, `loss_at + alt`
    // (now + 140 ms) does NOT beat `now + 50 ms`, so `target_deadline` returns
    // `fallback_at` (not `loss_at`, which `custody_deadline` on `slow_progressing`
    // would have returned). Draining race therefore fires with `fallback_at - alt`.
    let draining = reported_head_window(
        draining_timing,
        Some(Duration::from_millis(50)),
        None,
        Some(slow_progressing),
        Duration::ZERO,
        alt,
        now,
    );
    assert_eq!(
        draining,
        Some(ReportedHeadRace::Ready {
            expires_at: draining_timing.fallback_at - alt,
        })
    );
    // Even in draining regime (`effective_custody = None`), `Delivered` owner
    // custody must never be speculatively raced.
    assert_eq!(
        reported_head_window(
            draining_timing,
            Some(Duration::from_millis(50)),
            None,
            Some(OrderedCarrierCustody::Delivered),
            Duration::ZERO,
            alt,
            now,
        ),
        None
    );
}

#[test]
fn reported_head_race_widens_to_full_uniform_bulk_chunk_in_one_rtt() {
    use crate::model::capacity::reliable_bulk_carrier_feed_quantum_bytes;

    let mut fixture = credit_frontier_fixture(256 * 1024, Duration::ZERO);
    qualify_reported_target(&mut fixture);
    // Clear the two initial 4 KiB fixture frames so the frontier starts at a
    // full 64 KiB Original chunk owned by unqualified slow PathId(0).
    let initial_end = fixture.stream.next_offset();
    let mut ack = AuthoritativeStreamAckSnapshot::default();
    report_response_ack(
        &mut fixture,
        &mut ack,
        None,
        OffsetRange {
            start: 0,
            end: initial_end,
        },
    );

    let bulk_quantum = reliable_bulk_carrier_feed_quantum_bytes(fixture.binding.mux_limits());
    assert!(bulk_quantum > 14_600);
    let head_start = fixture.stream.next_offset();
    fixture
        .stream
        .update_max_offset(head_start + bulk_quantum as u64 + 8192);
    let owner = CarrierPathKey {
        underlay: UnderlayProtocol::Tcp,
        path_id: PathId(0),
    };
    let target = credit_frontier_target(&fixture.binding, 2);
    let make_metrics =
        |path_id: PathId, srtt_us: u32, rate_bps: u64| crate::protocol::PathMetrics {
            path_id,
            underlay: UnderlayProtocol::Tcp,
            direction: crate::protocol::PathMetricDirection::ServerToClient,
            metric_epoch: 1,
            metric_age_us: 0,
            rate_valid_for_us: 5_000_000,
            rate_observed: true,
            srtt_us,
            rttvar_us: srtt_us / 20,
            jitter_us: srtt_us / 40,
            delivery_rate_bps: rate_bps,
            pacing_rate_bps: rate_bps,
            pacing_rate_observed: true,
            loss_ppm: 0,
            ecn_ppm: 0,
            loss_observed: false,
            ecn_observed: false,
            bytes_in_flight_observed: true,
            queue_observed: true,
            bytes_in_flight: 0,
            queue_bytes: 0,
            inflight_limit_bytes: 2 * 1024 * 1024,
            inflight_hi_bytes: 2 * 1024 * 1024,
            confidence_ppm: 1_000_000,
            app_limited: false,
            has_ack_derived_data_sample: true,
            data_sample_count: 10,
            data_sample_bytes: 65_536,
            approximate_metrics: 0,
        };
    let owner_instance = fixture
        .binding
        .output_path_instance_for_test(owner)
        .expect("slow owner output");
    fixture.binding.update_path_metrics_for_instance(
        owner,
        owner_instance,
        make_metrics(PathId(0), 200_000, 5_000_000),
        crate::runtime::stream::response::ServerPathMetricsSource::LocalSender,
    );
    fixture.binding.update_path_metrics_for_instance(
        target.key,
        target.path_instance_id,
        make_metrics(PathId(2), 40_000, 150_000_000),
        crate::runtime::stream::response::ServerPathMetricsSource::LocalSender,
    );
    let blocked_frame = fixture
        .stream
        .send_data(Bytes::from(vec![0x5a; bulk_quantum]))
        .unwrap();
    fixture
        .binding
        .record_original_flight(owner, &blocked_frame);
    let tail_frame = fixture
        .stream
        .send_data(Bytes::from(vec![0x6b; 4096]))
        .unwrap();
    fixture
        .binding
        .record_original_flight(target.key, &tail_frame);
    // Report the tail beyond the blocked 64 KiB chunk as delivered so the peer
    // proves the full [head_start .. head_start + bulk_quantum] head gap.
    let tail_end = fixture.stream.next_offset();
    report_response_ack(
        &mut fixture,
        &mut ack,
        Some(head_start),
        OffsetRange {
            start: head_start + bulk_quantum as u64,
            end: tail_end,
        },
    );
    assert_eq!(fixture.stream.data_ack_frontier(), head_start);
    assert!(ack.reports_frontier(&fixture.stream));

    let lane = TrafficClass::Throughput;
    let targets = fixture.binding.sender_path_targets(lane, bulk_quantum);
    let alternative = targets
        .iter()
        .find(|t| t.observation.key.path_id == PathId(2))
        .unwrap();
    let full_service = repair_completion(alternative, lane, bulk_quantum).unwrap();
    fixture.binding.age_original_flights_for_test(full_service);
    let candidate = fixture
        .sender
        .next_prepared_recovery(
            &fixture.binding,
            &fixture.stream,
            &ack,
            lane,
            &targets,
            &[target],
            Instant::now(),
        )
        .candidate
        .expect("head_race must rescue full uniform 64 KiB blocked chunk");
    assert!(matches!(
        candidate.authority,
        ResponseCopyAuthority::ReportedHead { .. }
    ));
    assert_eq!(
        candidate.frame, blocked_frame,
        "widened head_race must carry the full 64 KiB uniform chunk instead of slicing at 14.6 KiB"
    );
    let ready = fixture.receivers[2]
        .writer_ready_boundary(target.path_instance_id)
        .unwrap();
    fixture
        .sender
        .commit_prepared_recovery(&fixture.binding, &fixture.stream, &candidate, ready, None)
        .expect("widened head_race candidate must commit cleanly without refusal");
}

#[test]
fn bulk_repair_withholds_slow_ready_target_while_faster_active_peer_is_busy_then_fails_over_on_lapse()
 {
    let fixture = credit_frontier_fixture(256 * 1024, Duration::ZERO);
    let owner = CarrierPathKey {
        underlay: UnderlayProtocol::Tcp,
        path_id: PathId(0),
    };
    let fast_peer = credit_frontier_target(&fixture.binding, 1);
    let slow_ready = credit_frontier_target(&fixture.binding, 2);

    let make_metrics = |path_id: PathId, srtt_us: u32, rate_bps: u64, loss_ppm: u32| {
        crate::protocol::PathMetrics {
            path_id,
            underlay: UnderlayProtocol::Tcp,
            direction: crate::protocol::PathMetricDirection::ServerToClient,
            metric_epoch: 1,
            metric_age_us: 0,
            rate_valid_for_us: 5_000_000,
            rate_observed: true,
            srtt_us,
            rttvar_us: srtt_us / 20,
            jitter_us: srtt_us / 40,
            delivery_rate_bps: rate_bps,
            pacing_rate_bps: rate_bps,
            pacing_rate_observed: true,
            loss_ppm,
            ecn_ppm: 0,
            loss_observed: loss_ppm > 0,
            ecn_observed: false,
            bytes_in_flight_observed: true,
            queue_observed: true,
            bytes_in_flight: 0,
            queue_bytes: 0,
            inflight_limit_bytes: 2 * 1024 * 1024,
            inflight_hi_bytes: 2 * 1024 * 1024,
            confidence_ppm: 1_000_000,
            app_limited: false,
            has_ack_derived_data_sample: true,
            data_sample_count: 10,
            data_sample_bytes: 65_536,
            approximate_metrics: 0,
        }
    };
    let owner_inst = fixture
        .binding
        .output_path_instance_for_test(owner)
        .expect("owner instance");
    // Owner: slow 200 ms / 5 Mbps TCP; fast_peer: 40 ms / 150 Mbps TCP;
    // slow_ready: degraded 250 ms / 2 Mbps / 8% loss alternate.
    fixture.binding.update_path_metrics_for_instance(
        owner,
        owner_inst,
        make_metrics(PathId(0), 200_000, 5_000_000, 0),
        crate::runtime::stream::response::ServerPathMetricsSource::LocalSender,
    );
    fixture.binding.update_path_metrics_for_instance(
        fast_peer.key,
        fast_peer.path_instance_id,
        make_metrics(PathId(1), 40_000, 150_000_000, 0),
        crate::runtime::stream::response::ServerPathMetricsSource::LocalSender,
    );
    fixture.binding.update_path_metrics_for_instance(
        slow_ready.key,
        slow_ready.path_instance_id,
        make_metrics(PathId(2), 250_000, 2_000_000, 80_000),
        crate::runtime::stream::response::ServerPathMetricsSource::LocalSender,
    );

    // Age owner's existing original flight past fast_peer's service time, and
    // age past slow_ready's repair threshold so a non-head-race bulk repair
    // would be eligible onto slow_ready if fast_peer were ignored.
    fixture
        .binding
        .age_original_flights_for_test(Duration::from_secs(5));
    let ack = AuthoritativeStreamAckSnapshot::default();
    let lane = TrafficClass::Throughput;
    let mut targets = fixture.binding.sender_path_targets(lane, 14_600);
    let now = Instant::now();
    // Give owner active non-stalled custody (progress_at = now) AND give
    // fast_peer active non-stalled custody (merely busy draining a frame, not
    // in `ready`).
    for t in &mut targets {
        if t.observation.key == owner {
            t.observation.custody.outstanding_bytes = 14_600;
            t.observation.custody.progress_at = Some(now);
            t.observation.custody.min_rtt = Some(Duration::from_millis(200));
        } else if t.observation.key == fast_peer.key {
            t.observation.custody.outstanding_bytes = 65_536;
            t.observation.custody.progress_at = Some(now);
            t.observation.custody.min_rtt = Some(Duration::from_millis(40));
        }
    }

    // 1. Only slow_ready is in `ready`; fast_peer is strictly faster and has an
    //    active non-stalled custody clock -> repair must withhold slow_ready
    //    and arm a finite next_deadline.
    let withheld = fixture.sender.next_prepared_recovery(
        &fixture.binding,
        &fixture.stream,
        &ack,
        lane,
        &targets,
        &[slow_ready],
        now,
    );
    assert!(
        withheld.candidate.is_none(),
        "bulk repair must not dump onto massively slower ready alternate while a strictly faster active peer is busy draining"
    );
    assert!(
        withheld.next_deadline.is_some(),
        "withholding slow repair target must arm a finite crossing/lapse wakeup deadline"
    );

    // 2. Once fast_peer's custody lapses (now >= progress_at + peer_pto),
    //    deadlock-free failover releases the repair onto slow_ready.
    let lapsed_at = now + Duration::from_secs(5);
    let failover = fixture.sender.next_prepared_recovery(
        &fixture.binding,
        &fixture.stream,
        &ack,
        lane,
        &targets,
        &[slow_ready],
        lapsed_at,
    );
    assert!(
        failover
            .candidate
            .is_some_and(|c| c.target.key == slow_ready.key),
        "once faster non-ready peer lapses, bulk repair must fail over cleanly to slow_ready"
    );
}

#[test]
fn queued_tcp_response_price_tracks_the_exact_owner_and_its_lifetime() {
    let f = credit_frontier_fixture(8193, Duration::ZERO);
    let owner = credit_frontier_target(&f.binding, 0);
    let range = OffsetRange {
        start: 4096,
        end: 8192,
    };
    let claimed = f
        .binding
        .data_ack_recovery_candidate(range.start)
        .unwrap()
        .sent_at;
    f.binding
        .mark_original_custody_for_test(crate::model::timing::OrderedCarrierCustodyMark {
            instance: owner.path_instance_id,
            fifo_end: 8192,
        });

    let now = claimed + Duration::from_millis(70);
    let fallback = claimed + Duration::from_millis(200);
    let review =
        crate::runtime::path::custody::QueuedRepair::new(TrafficClass::Throughput, 4096, now)
            .priced_gap(
                crate::model::timing::ReliableDataAckGapTiming {
                    assignment_at: claimed,
                    loss_at: Some(claimed + Duration::from_millis(50)),
                    fallback_at: fallback,
                },
                Duration::from_millis(50),
                1,
            );
    let fifo = crate::runtime::path::custody::CarrierCustody {
        sent_bytes: 16_384,
        delivered_bytes: 4096,
        confirmed_marker_at: Some(claimed),
        progress_at: Some(now - Duration::from_millis(1)),
        min_rtt: Some(Duration::from_millis(40)),
        pace_bps: 10_000_000.0,
        sustained: true,
        ..Default::default()
    };
    let expected = Some(now + Duration::from_millis(39));

    f.receivers[0].publish_tcp_peer_service(owner.path_instance_id, None, fifo);
    let price = |range| f.binding.queued_repair_hold_until(range, review);
    assert_eq!(price(range), expected);
    assert_eq!(price(OffsetRange { end: 8193, ..range }), None);
    let other = credit_frontier_target(&f.binding, 1);
    f.receivers[0].publish_tcp_peer_service(other.path_instance_id, None, fifo);
    assert_eq!(price(range), None);
    f.receivers[0].publish_tcp_peer_service(owner.path_instance_id, None, fifo);
    assert!(f.binding.mark_output_stale(
        crate::runtime::sender::ServerReinjectionOutputIdentity {
            key: owner.key,
            incarnation: owner.incarnation,
        },
        TrafficClass::Throughput
    ));
    assert_eq!(price(range), None);
}

fn delayed_native_metrics() -> crate::protocol::PathMetrics {
    crate::protocol::PathMetrics {
        path_id: PathId(0),
        underlay: UnderlayProtocol::Udp,
        direction: crate::protocol::PathMetricDirection::ServerToClient,
        metric_epoch: 1,
        metric_age_us: 0,
        rate_valid_for_us: 5_000_000,
        rate_observed: true,
        srtt_us: 1_000_000,
        rttvar_us: 50_000,
        jitter_us: 25_000,
        delivery_rate_bps: 5_000_000,
        pacing_rate_bps: 5_000_000,
        pacing_rate_observed: true,
        loss_ppm: 0,
        ecn_ppm: 0,
        loss_observed: false,
        ecn_observed: false,
        bytes_in_flight_observed: true,
        queue_observed: true,
        bytes_in_flight: 0,
        queue_bytes: 0,
        inflight_limit_bytes: 256 * 1024,
        inflight_hi_bytes: 256 * 1024,
        confidence_ppm: 1_000_000,
        app_limited: false,
        has_ack_derived_data_sample: true,
        data_sample_count: 10,
        data_sample_bytes: 65_536,
        approximate_metrics: 0,
    }
}

#[test]
fn response_established_native_head_revalidates_its_earlier_window() {
    use crate::runtime::path::native_commitment::tests::fixture as native_fixture;
    use quinn::{SendStreamCustody, SendStreamDelivery, SendStreamProgress};
    let mut f = credit_frontier_fixture_with_owner(UnderlayProtocol::Udp, 8193, Duration::ZERO);
    let mut ack = AuthoritativeStreamAckSnapshot::default();
    report_response_ack(
        &mut f,
        &mut ack,
        None,
        OffsetRange {
            start: 0,
            end: 8192,
        },
    );
    qualify_reported_output(&mut f, 0);
    let lane = TrafficClass::Throughput;
    let owner = credit_frontier_target(&f.binding, 0);
    let target = credit_frontier_target(&f.binding, 2);
    let (commitment, native) = native_fixture();
    f.receivers[0]
        .bind_native_commitment(commitment.clone())
        .unwrap();
    let start = f.stream.next_offset();
    f.stream.update_max_offset(start + 4097);
    let frame = f.stream.send_data(Bytes::from(vec![3; 4096])).unwrap();
    f.binding.record_original_flight(owner.key, &frame);
    let end = f.stream.next_offset();
    qualify_reported_target(&mut f);
    let last = f.stream.next_offset();
    report_response_ack(
        &mut f,
        &mut ack,
        Some(start),
        OffsetRange {
            start: end,
            end: last,
        },
    );
    assert_eq!(f.stream.data_ack_frontier(), start);
    f.binding.update_path_metrics_for_instance(
        owner.key,
        owner.path_instance_id,
        delayed_native_metrics(),
        crate::runtime::stream::response::ServerPathMetricsSource::LocalSender,
    );
    native.publish(Ok(SendStreamProgress {
        accepted_end: 4160,
        first_unpacketized: 4160,
    }));
    commitment.record_written(&[frame]);
    f.binding
        .mark_original_custody_for_test(crate::model::timing::OrderedCarrierCustodyMark {
            instance: owner.path_instance_id,
            fifo_end: 4096,
        });
    let now = Instant::now() + Duration::from_millis(400);
    native.publish_custody(SendStreamCustody {
        delivery: SendStreamDelivery {
            accepted_end: 4160,
            acked_end: 512,
            acked_at: Some(now),
            prefix_acked_at: Some(now),
            lost_at: None,
        },
        min_rtt: Duration::from_millis(20),
    });
    f.sender
        .enqueue_data_for_lane(Bytes::from_static(b"further data"), lane);
    let targets = f.binding.sender_path_targets(lane, 4096);
    let query = |f: &CreditFrontierFixture, at| {
        f.sender
            .next_prepared_recovery(&f.binding, &f.stream, &ack, lane, &targets, &[target], at)
            .candidate
    };
    let mut attempt = query(&f, now).expect("delayed, qualified response position");
    let ResponseCopyAuthority::ReportedHead {
        owner_qualified: true,
        expires_at,
        ..
    } = &mut attempt.authority
    else {
        panic!("expected a timed qualified race")
    };
    *expires_at = Instant::now();
    let ready = f.receivers[2]
        .writer_ready_boundary(target.path_instance_id)
        .unwrap();
    let before = f.sender.optional_reinjection.reinjected_bytes();
    assert!(
        f.sender
            .commit_prepared_recovery(&f.binding, &f.stream, &attempt, ready, None)
            .is_err()
    );
    assert!(ready.receipt().is_current());
    assert_eq!(before, f.sender.optional_reinjection.reinjected_bytes());
    assert!(matches!(
        query(&f, now + Duration::from_secs(5))
            .expect("ordinary recovery")
            .authority,
        ResponseCopyAuthority::Due
    ));
}

#[test]
fn response_trial_cannot_spend_an_early_copy_on_a_policy_fallback() {
    for (backup, expensive) in [(false, false), (true, false), (false, true)] {
        let mut fixture = credit_frontier_fixture(8193, Duration::ZERO);
        qualify_reported_target(&mut fixture);
        let mut ack = AuthoritativeStreamAckSnapshot::default();
        report_response_ack(
            &mut fixture,
            &mut ack,
            None,
            OffsetRange {
                start: 0,
                end: 4096,
            },
        );
        let end = fixture.stream.next_offset();
        report_response_ack(
            &mut fixture,
            &mut ack,
            Some(4096),
            OffsetRange { start: 8192, end },
        );
        age_reported_head_to_alternate_service(&fixture);
        let ready = credit_frontier_target(&fixture.binding, 2);
        let lane = TrafficClass::Throughput;
        let now = Instant::now();
        let mut targets = fixture.binding.sender_path_targets(lane, 4096);
        let target = targets
            .iter_mut()
            .find(|t| t.observation.key == ready.key)
            .unwrap();
        target.observation.snapshot.policy.backup = backup;
        target.observation.snapshot.policy.expensive = expensive;
        let quote = fixture.sender.next_prepared_recovery(
            &fixture.binding,
            &fixture.stream,
            &ack,
            lane,
            &targets,
            &[ready],
            now,
        );
        assert_eq!(quote.candidate.is_some(), !backup && !expensive);
        // A later ordinary repair can still use the only eligible fallback.
        assert!(
            fixture
                .sender
                .next_prepared_recovery(
                    &fixture.binding,
                    &fixture.stream,
                    &ack,
                    lane,
                    &targets,
                    &[ready],
                    now + Duration::from_secs(5)
                )
                .candidate
                .is_some()
        );
    }
}

#[test]
fn a_busy_peer_without_gap_evidence_cannot_veto_measured_response_service() {
    for qualified in [false, true] {
        let mut fixture = credit_frontier_fixture(8193, Duration::ZERO);
        qualify_reported_target(&mut fixture);
        if qualified {
            qualify_reported_output(&mut fixture, 1);
        }
        let mut ack = AuthoritativeStreamAckSnapshot::default();
        let end = fixture.stream.next_offset();
        report_response_ack(
            &mut fixture,
            &mut ack,
            Some(4096),
            OffsetRange { start: 8192, end },
        );
        let lane = TrafficClass::Throughput;
        let mut targets = fixture.binding.sender_path_targets(lane, 4096);
        let fast = credit_frontier_target(&fixture.binding, 1);
        let measured = credit_frontier_target(&fixture.binding, 2);
        let owner = credit_frontier_target(&fixture.binding, 0);
        let (timing, _) = fixture
            .binding
            .observe_prepared_recovery_timing(
                OffsetRange {
                    start: 4096,
                    end: 8192,
                },
                |id| {
                    targets
                        .iter()
                        .find(|t| {
                            t.observation.key == id.key
                                && t.observation.incarnation == id.incarnation
                        })
                        .map(response_completion_snapshot)
                },
            )
            .unwrap();
        let now = timing.fallback_at;
        for t in &mut targets {
            let obs = &mut t.observation;
            if obs.key == fast.key {
                obs.snapshot.set_rtt_for_test(10.0);
                obs.snapshot.set_rttvar_for_test(1.0);
                obs.snapshot.delivery_rate_bps = 100_000_000.0;
                obs.snapshot.pacing_rate_bps = 100_000_000.0;
                obs.custody.outstanding_bytes = 65_536;
                obs.custody.progress_at = Some(now);
                obs.custody.min_rtt = Some(Duration::from_millis(10));
                assert_eq!(obs.snapshot.has_durable_product_progress, qualified);
                if !qualified {
                    assert!(!obs.has_bulk_rate_evidence);
                }
            } else if obs.key == measured.key {
                obs.snapshot.set_rtt_for_test(150.0);
            } else if obs.key == owner.key {
                obs.custody.outstanding_bytes = 4096;
                obs.custody.progress_at = Some(now);
                obs.custody.min_rtt = Some(Duration::from_millis(200));
            }
        }
        if qualified {
            // This time an actual stream-local receipt allows deferral.
            let wait = fixture.sender.next_prepared_recovery(
                &fixture.binding,
                &fixture.stream,
                &ack,
                lane,
                &targets,
                &[measured],
                now,
            );
            assert!(wait.candidate.is_none() && wait.next_deadline.is_some());
            continue;
        }
        for ready in [&[fast, measured][..], &[measured][..]] {
            let decision = fixture.sender.next_prepared_recovery(
                &fixture.binding,
                &fixture.stream,
                &ack,
                lane,
                &targets,
                ready,
                now,
            );
            assert_eq!(
                decision.candidate.map(|c| c.target.key),
                Some(measured.key),
                "removing Ready from a peer with no evidence must not block an eligible repair"
            );
        }
    }
}
