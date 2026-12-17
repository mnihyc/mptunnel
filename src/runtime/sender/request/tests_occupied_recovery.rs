//! Same-pass ownership reuse must preserve clocks even when no target exists.
use super::*;
use crate::model::work::observe_frontier_span_visits_for_test;
use crate::runtime::sender::request::{
    FORCE_CANONICAL_OCCUPIED_RECOVERY, RECOVERY_CLOCK_RANGES, RECOVERY_MODEL_WORK,
    RequestDataAckGapService,
};

struct CanonicalMode(bool);
impl CanonicalMode {
    fn new(enabled: bool) -> Self {
        Self(FORCE_CANONICAL_OCCUPIED_RECOVERY.with(|mode| mode.replace(enabled)))
    }
}
impl Drop for CanonicalMode {
    fn drop(&mut self) {
        FORCE_CANONICAL_OCCUPIED_RECOVERY.with(|mode| mode.set(self.0));
    }
}

fn occupied_gap(fragments: usize) -> PreparedCompletionFixture {
    assert!(fragments >= 2);
    let context = client_test_context_with_paths(&[
        "tcp://127.0.0.1:10671?initial-srtt-s=0.02&initial-rate-mbps=200",
        "tcp://127.0.0.1:10672?initial-srtt-s=0.02&initial-rate-mbps=200",
        "tcp://127.0.0.1:10673?initial-srtt-s=0.02&initial-rate-mbps=200",
    ]);
    let credit = context.mux_limits.max_stream_window_bytes;
    let mut f = PreparedCompletionFixture::with_initial_credit(context, credit, 8);
    for _ in 1..fragments {
        let frame = f
            .send_stream
            .send_data(Bytes::from_static(b"fragment"))
            .unwrap();
        f.sender.record_original_frame_for_test(f.owner, &frame);
    }
    let end = f.send_stream.next_offset();
    // Expired suppression leaves accepted target custody intact. This is a
    // ledger/service fixture; the later test exercises a real new commitment.
    f.sender
        .multipath
        .request
        .flights
        .record_reinjection_frame_instance(
            f.target,
            &data_frame(f.remotes.stream_id(), 0, end as usize),
        );
    f.sender
        .multipath
        .request
        .flights
        .age_reinjected_flights_for_test(Duration::from_secs(60));
    f.ack(
        Some(0),
        vec![OffsetRange {
            start: end - 8,
            end,
        }],
    );
    seed_client_bulk_evidence_for_test(&f.context, f.owner);
    seed_client_bulk_evidence_for_test(&f.context, f.target);
    // Lightweight attachment fixtures do not create the physical carrier's
    // shared peer-timing producer. Supply its initial observation explicitly;
    // later PATH_PROOF samples must update this same producer used by models.
    f.context.health().lock().unwrap().tcp[f.owner.key.index].set_peer_timing_for_test(20.0, 2.5);
    f
}

fn service(f: &mut PreparedCompletionFixture, at: Instant) -> RequestDataAckGapService {
    f.sender.data_ack_gap_reinjection_service(
        &f.context,
        &f.remotes,
        &f.send_stream,
        &f.queue,
        f.ack.gaps(),
        64,
        TrafficClass::Throughput,
        at,
    )
}

async fn increase_owner_peer_rtt(f: &PreparedCompletionFixture) {
    let proof_id = f
        .remotes
        .paths
        .iter()
        .find(|p| p.instance() == f.owner)
        .unwrap()
        .path_proof_id
        .unwrap();
    // Open success owns liveness, not peer RTT. Exercise the actual exact-path
    // proof timing producer after a real elapsed interval. 500ms exceeds the
    // fixture's 20ms prior and its short TCP fallback; it is no runtime constant.
    let sent_at = Instant::now();
    tokio::time::sleep(Duration::from_millis(500)).await;
    f.context.mark_relay_path_proof_observation(
        f.owner.key.underlay,
        f.owner.key.index,
        f.owner.path_instance_id,
        crate::runtime::path::proof::PathProofObservation {
            proof_id,
            sent_at,
            elapsed: sent_at.elapsed(),
        },
    );
}

fn compare_service_and_clocks(
    f: &mut PreparedCompletionFixture,
    at: Instant,
) -> RequestDataAckGapService {
    let (fast, fast_visits, canonical_visits, _, _) = compare_discovery(f, at);
    assert!(
        fast_visits < canonical_visits,
        "same full service removes repeated canonical reconstruction: {fast_visits}/{canonical_visits}"
    );
    fast
}

type DiscoveryComparison = (
    RequestDataAckGapService,
    usize,
    usize,
    (usize, usize),
    (usize, usize),
);

fn compare_discovery(f: &mut PreparedCompletionFixture, at: Instant) -> DiscoveryComparison {
    let before = f.sender.multipath.request.flights.clone();
    RECOVERY_MODEL_WORK.with(|work| work.set((0, 0)));
    RECOVERY_CLOCK_RANGES.with(|ranges| *ranges.borrow_mut() = Some(Vec::new()));
    let (fast, fast_visits) = observe_frontier_span_visits_for_test(|| service(f, at));
    let fast_work = RECOVERY_MODEL_WORK.with(|work| work.replace((0, 0)));
    let fast_ranges = RECOVERY_CLOCK_RANGES.with(|ranges| ranges.borrow_mut().replace(Vec::new()));
    let after_fast = f.sender.multipath.request.flights.clone();
    f.sender.multipath.request.flights = before;
    let (canonical, canonical_visits) = {
        let _mode = CanonicalMode::new(true);
        observe_frontier_span_visits_for_test(|| service(f, at))
    };
    let canonical_work = RECOVERY_MODEL_WORK.with(|work| work.replace((0, 0)));
    let canonical_ranges = RECOVERY_CLOCK_RANGES.with(|ranges| ranges.borrow_mut().take());
    assert!(
        fast_ranges.as_ref().unwrap().len() <= canonical_ranges.as_ref().unwrap().len(),
        "a region summary removes overlapping queries; complete ledger effects below remain exact"
    );
    assert_eq!(
        format!("{fast:?}"),
        format!("{canonical:?}"),
        "every service/model field"
    );
    assert_eq!(
        format!("{after_fast:?}"),
        format!("{:?}", f.sender.multipath.request.flights),
        "all stored assignments, sibling clocks, copy deadlines and debt must agree"
    );
    (
        fast,
        fast_visits,
        canonical_visits,
        fast_work,
        canonical_work,
    )
}

#[tokio::test]
async fn occupied_recovery_summary_replaces_candidate_queries_but_keeps_clock_effects() {
    let mut f = occupied_gap(128);
    for at in [Instant::now(), Instant::now() + Duration::from_secs(5)] {
        let (result, _, _, fast, canonical) = compare_discovery(&mut f, at);
        assert!(!result.ready && !result.has_measured_target);
        assert_eq!(fast.0, 1, "one negative model for the uniform region");
        assert_eq!(
            fast.1, 0,
            "the occupied region is folded without candidate retries"
        );
        assert_eq!(canonical.1, 0);
        assert!(
            canonical.0 > 100,
            "canonical service still exercises the actual old loop"
        );
        assert!(
            result.range.is_none(),
            "no candidate without a ready action"
        );
    }
}

#[tokio::test]
async fn occupied_recovery_region_respects_owner_cache_and_vacancy_boundaries() {
    // These are model/ledger geometries; actual subsequent Apply is checked in
    // the third/replacement-output test below. Keep cache and assignment chunks
    // deliberately different, with nonmonotone offset/time assignment order.
    for extra_target in [false, true] {
        for case in [
            "uniform",
            "wide_cache",
            "owners",
            "vacant_suffix",
            "detached",
            "cache_hole",
            "ineligible",
        ] {
            let mut f = occupied_gap(16);
            let stream_id = f.remotes.stream_id();
            if case == "wide_cache" {
                f.send_stream = ReliableSendStream::new_with_initial_max_offset(
                    stream_id,
                    f.context.mux_limits,
                    f.context.mux_limits.max_stream_window_bytes,
                );
                f.send_stream
                    .send_data(Bytes::from(vec![0x5a; 128]))
                    .unwrap();
                f.send_stream
                    .apply_ack(&[OffsetRange {
                        start: 120,
                        end: 128,
                    }])
                    .unwrap();
            }
            f.sender.multipath.request.flights = RequestFlightLedger::default();
            let old = RelayPathInstance {
                path_instance_id: next_carrier_path_instance_id(),
                ..f.owner
            };
            // Offsets are ordered by storage, not by assignment time. The 16B
            // assignments cross the cache's independent 8B chunk boundaries.
            for start in [64, 0, 96, 32, 16, 80, 48, 112] {
                let owner = if case == "owners" && start >= 64 {
                    f.target
                } else {
                    f.owner
                };
                f.sender
                    .multipath
                    .request
                    .flights
                    .record_original_frame_instance(owner, &data_frame(stream_id, start, 16));
            }
            let copy_end = if case == "vacant_suffix" { 64 } else { 128 };
            f.sender
                .multipath
                .request
                .flights
                .record_reinjection_frame_instance(f.target, &data_frame(stream_id, 0, copy_end));
            if case == "owners" {
                f.sender
                    .multipath
                    .request
                    .flights
                    .record_reinjection_frame_instance(f.owner, &data_frame(stream_id, 64, 64));
            }
            if case == "detached" {
                f.sender
                    .multipath
                    .request
                    .flights
                    .record_original_frame_instance(old, &data_frame(stream_id, 24, 64));
            }
            if case == "cache_hole" {
                // A delayed omission view cannot manufacture acknowledged bytes.
                // Keep the old gap input while releasing a positive cache interval.
                f.send_stream
                    .apply_ack(&[OffsetRange { start: 24, end: 40 }])
                    .unwrap();
            }
            if case == "ineligible" {
                assert!(f.sender.multipath.mark_path_stale(f.owner));
            }
            // Match the positive ACK already applied by occupied_gap while keeping
            // each survivor's immutable full assignment extent.
            f.sender
                .multipath
                .request
                .flights
                .release_normalized_acked_ranges(&[OffsetRange {
                    start: 120,
                    end: 128,
                }]);
            f.sender
                .multipath
                .request
                .flights
                .age_reinjected_flights_for_test(Duration::from_secs(60));
            // Also exercise the same adverse ownership/cache geometries with a
            // measured vacant target and future-loss clocks. This invokes G's
            // proof or refusal, while comparing the whole canonical service.
            let _extra_receiver = if extra_target {
                let (commands, mut receiver) = reliable_path_command_channels(8);
                f.remotes.attach_candidate(opened_test_relay_stream(
                    f.remotes.stream_id(),
                    2,
                    commands,
                ));
                consume_client_path_proof_for_test(&mut receiver);
                seed_client_bulk_evidence_for_test(
                    &f.context,
                    f.remotes.paths.last().unwrap().instance(),
                );
                let mut health = f.context.health().lock().unwrap();
                health.tcp[f.owner.key.index].set_peer_timing_for_test(5_000.0, 625.0);
                health.tcp[f.target.key.index].set_peer_timing_for_test(5_000.0, 625.0);
                Some(receiver)
            } else {
                None
            };
            if case == "wide_cache" {
                let model = f.sender.data_ack_gap_reinjection_model(
                    &f.context,
                    &f.remotes,
                    &f.send_stream,
                    &f.queue,
                    f.ack.gaps(),
                    64,
                    TrafficClass::Throughput,
                );
                assert!(model.has_live_original_path);
                assert!(
                    model.original_underlay.is_none(),
                    "range union is not a whole-frame witness"
                );
            }
            for at in [
                Instant::now(),
                Instant::now() + Duration::from_secs(if extra_target { 30 } else { 5 }),
            ] {
                let (result, _, _, fast, canonical) = compare_discovery(&mut f, at);
                assert_eq!(canonical.1, 0);
                if !extra_target && matches!(case, "uniform" | "wide_cache" | "owners") {
                    assert_eq!(fast.1, 0, "{case} uses the region summary");
                    assert!(fast.0 < canonical.0, "{case} removes candidate evaluations");
                    assert!(!result.ready);
                }
                if !extra_target && case == "vacant_suffix" && result.due_recovery_work {
                    assert!(
                        result.ready,
                        "occupied prefix cannot hide a later real target"
                    );
                    assert!(result.range.unwrap().start >= 64);
                    assert_eq!(
                        result.observation.reinjection_target.unwrap().0.instance(),
                        f.target
                    );
                }
                if case == "ineligible" {
                    assert_eq!(fast.1, 0, "occupancy cannot lend owner eligibility");
                    assert!(!result.ready);
                }
            }
        }
    }
}

#[tokio::test]
async fn occupied_recovery_summary_preserves_service_and_persistent_clock_observations() {
    let mut f = occupied_gap(128);
    let at = Instant::now();
    let initial = compare_service_and_clocks(&mut f, at);
    assert!(!initial.ready && !initial.has_measured_target && initial.range.is_none());
    assert!(
        !initial.target_service_exhausted,
        "occupancy is not queue exhaustion"
    );
    let before_rtt = f
        .context
        .reliable_path_snapshot_for_instance(f.owner)
        .unwrap()
        .peer_timing()
        .srtt_ms();
    let initial_clocks = f
        .sender
        .multipath
        .request
        .flights
        .original_clock_observations_for_test();
    assert!(!initial_clocks.is_empty());
    assert!(initial_clocks.iter().all(|(_, _, timing)| timing.is_some()));
    // Fragmenting an ACK must retain the full assignment clock on both siblings.
    f.ack(Some(0), vec![OffsetRange { start: 2, end: 5 }]);
    let fragmented = compare_service_and_clocks(&mut f, at);
    assert!(fragmented.range.is_none() && !fragmented.ready);
    let before_growth = f
        .sender
        .multipath
        .request
        .flights
        .original_clock_observations_for_test();
    increase_owner_peer_rtt(&f).await;
    let later = compare_service_and_clocks(&mut f, at);
    assert!(
        f.context
            .reliable_path_snapshot_for_instance(f.owner)
            .unwrap()
            .peer_timing()
            .srtt_ms()
            > before_rtt,
        "real exact-owner RTT producer changed"
    );
    assert_eq!(
        before_growth,
        f.sender
            .multipath
            .request
            .flights
            .original_clock_observations_for_test(),
        "worse RTT cannot postpone any retained assignment clock"
    );
    assert_eq!(later.next_deadline, fragmented.next_deadline);
}

#[tokio::test]
async fn occupied_recovery_reuse_allows_actual_third_and_replacement_output_dispatch() {
    let mut f = occupied_gap(16);
    let policy_at = Instant::now();
    let first = compare_service_and_clocks(&mut f, policy_at);
    let deadline = first.next_deadline.expect("clock-bearing occupied refusal");
    increase_owner_peer_rtt(&f).await;
    let after_growth = compare_service_and_clocks(&mut f, policy_at);
    assert_eq!(after_growth.next_deadline, Some(deadline));
    assert!(after_growth.range.is_none() && !after_growth.ready);
    tokio::time::sleep_until(tokio::time::Instant::from_std(deadline)).await;
    // First add a third path, then replace the old occupied second path. Both
    // must observe/rank the new target and really publish a repair, even when
    // the pure ownership geometry no longer needs a canonical reconstruction.
    for index in [2, 1] {
        if index == 1 {
            drop(f.remotes.remove_path_instance(f.target));
        }
        let (commands, mut receiver) = reliable_path_command_channels(8);
        f.remotes.attach_candidate(opened_test_relay_stream(
            f.remotes.stream_id(),
            index,
            commands,
        ));
        consume_client_path_proof_for_test(&mut receiver);
        let new = f.remotes.paths.last().unwrap().instance();
        assert_ne!(new, f.target);
        seed_client_bulk_evidence_for_test(&f.context, new);
        seed_client_bulk_evidence_for_test(&f.context, f.owner);
        let (result, visits, canonical_visits, _, _) = compare_discovery(&mut f, Instant::now());
        assert!(
            visits < canonical_visits,
            "identical new-target service and clocks use the existing geometry proof"
        );
        assert!(result.ready && result.has_measured_target);
        let (target, snapshot) = result.observation.reinjection_target.unwrap();
        assert_eq!(target.instance(), new);
        let range = result.range.unwrap();
        let frame = f
            .send_stream
            .retransmission_frames_for_ranges(&[range], 64)
            .remove(0);
        f.sender.enqueue_reinjection_frame_with_priority(
            &mut f.queue,
            frame.clone(),
            RelaySendCause::persistent_client_ack_gap_reinjection(target, snapshot),
            true,
        );
        assert!(matches!(
            f.sender
                .dispatch_client_repair_work(
                    &f.context,
                    TrafficClass::Throughput,
                    &mut f.remotes,
                    &mut f.queue,
                )
                .unwrap(),
            Some(crate::runtime::sender::request::ClientQueuedDispatch::Reinjection { .. })
        ));
        let command = try_recv_reliable_path_command(&mut receiver).expect("actual repair command");
        assert!(matches!(&command, ReliablePathCommand::SendFrame(sent) if *sent == frame));
        receiver.release_pending_command_bytes(reliable_path_command_pending_bytes(&command));
        assert!(f.sender.multipath.accepted_reinjected_data_bytes(new) > 0);
        f.sender
            .multipath
            .request
            .flights
            .age_reinjected_flights_for_test(Duration::from_secs(60));
    }
}

#[tokio::test]
async fn future_fallback_region_folds_models_and_preserves_expiry_service() {
    for fragments in [4, 16, 128, 1024] {
        let mut f = occupied_gap(fragments);
        let (commands, mut receiver) = reliable_path_command_channels(8);
        f.remotes
            .attach_candidate(opened_test_relay_stream(f.remotes.stream_id(), 2, commands));
        consume_client_path_proof_for_test(&mut receiver);
        let target = f.remotes.paths.last().unwrap().instance();
        // The Product sample freezes its lifetime when it is recorded.
        // Install the exact carrier and its simulated timing first. Otherwise
        // the bootstrap lifetime can expire during the large reference scan.
        f.context.install_relay_path_instance_for_test(target);
        {
            let mut health = f.context.health().lock().unwrap();
            health.tcp[f.owner.key.index].set_peer_timing_for_test(2_000.0, 250.0);
            health.tcp[target.key.index].set_peer_timing_for_test(10_000.0, 1_250.0);
        }
        f.context.mark_relay_path_rate_sample(
            target,
            PathRateSample::new(4 * 1024 * 1024, Duration::from_millis(20)).unwrap(),
        );
        let at = Instant::now();
        let (future, _, _, fast, canonical) = compare_discovery(&mut f, at);
        assert!(future.has_measured_target && !future.ready && !future.due_recovery_work);
        assert!(!future.target_service_exhausted);
        assert_eq!(
            fast.0, 1,
            "one model before the proved future fallback region"
        );
        assert!(canonical.0 > fast.0);
        let deadline = future.next_deadline.unwrap();
        assert!(deadline > at);
        let target_expiry = f.context.health().lock().unwrap().tcp[target.key.index]
            .product_delivery_rate_expires_at
            .expect("target sample owns a fixed deadline");
        assert!(target_expiry > deadline);
        eprintln!(
            "future_fallback_cost fragments={fragments} models={} canonical_models={}",
            fast.0, canonical.0
        );
        let clocks = f
            .sender
            .multipath
            .request
            .flights
            .original_clock_observations_for_test();
        f.context.health().lock().unwrap().tcp[f.owner.key.index]
            .set_peer_timing_for_test(3_000.0, 375.0);
        let (later, _, _, fast, _) = compare_discovery(&mut f, at);
        assert_eq!(later.next_deadline, Some(deadline));
        assert_eq!(fast.0, 1);
        assert_eq!(
            clocks,
            f.sender
                .multipath
                .request
                .flights
                .original_clock_observations_for_test()
        );
        // Larger RTT growth also raises the owner's latency-pressure cost.
        // The alternate's zero-byte bound now beats the owner, so the proof
        // must refuse even though the retained fallback cannot move later.
        f.context.health().lock().unwrap().tcp[f.owner.key.index]
            .set_peer_timing_for_test(4_000.0, 500.0);
        let model = f.sender.data_ack_gap_reinjection_model(
            &f.context,
            &f.remotes,
            &f.send_stream,
            &f.queue,
            f.ack.gaps(),
            64,
            TrafficClass::Throughput,
        );
        assert!(model.reinjection_completion.unwrap() < model.owner_completion.unwrap());
        let (unbounded, _, _, fast, canonical) = compare_discovery(&mut f, at);
        assert_eq!(unbounded.next_deadline, Some(deadline));
        assert_eq!(
            fast.0, canonical.0,
            "invalid bound keeps ordinary candidate questions"
        );
        let before_due = f.sender.multipath.request.flights.clone();
        let (due, _, _, _, _) = compare_discovery(&mut f, deadline);
        assert!(due.ready && due.has_measured_target && due.due_recovery_work);
        assert_eq!(
            due.observation.reinjection_target.unwrap().0.instance(),
            target
        );
        assert_eq!(due.range.unwrap().start, 0);
        // A due repair alone grants no permission to use a stale target.
        // Hold the original assignment and synthetic recovery time constant.
        if fragments == 1024 {
            f.sender.multipath.request.flights = before_due;
            f.context.health().lock().unwrap().tcp[target.key.index]
                .product_delivery_rate_expires_at = Some(Instant::now());
            let (expired, _, _, _, _) = compare_discovery(&mut f, deadline);
            assert!(expired.due_recovery_work);
            assert!(!expired.ready && !expired.has_measured_target);
        }
        if fragments == 4 {
            tokio::time::sleep_until(tokio::time::Instant::from_std(deadline)).await;
            seed_client_bulk_evidence_for_test(&f.context, f.owner);
            seed_client_bulk_evidence_for_test(&f.context, target);
            let due = service(&mut f, Instant::now());
            assert!(due.ready);
            let (output, snapshot) = due.observation.reinjection_target.unwrap();
            let frame = f
                .send_stream
                .retransmission_frames_for_ranges(&[due.range.unwrap()], 64)
                .remove(0);
            f.sender.enqueue_reinjection_frame_with_priority(
                &mut f.queue,
                frame.clone(),
                RelaySendCause::persistent_client_ack_gap_reinjection(output, snapshot),
                true,
            );
            assert!(matches!(
                f.sender
                    .dispatch_client_repair_work(
                        &f.context,
                        TrafficClass::Throughput,
                        &mut f.remotes,
                        &mut f.queue,
                    )
                    .unwrap(),
                Some(crate::runtime::sender::request::ClientQueuedDispatch::Reinjection { .. })
            ));
            let command =
                try_recv_reliable_path_command(&mut receiver).expect("actual post-summary repair");
            assert!(matches!(&command, ReliablePathCommand::SendFrame(sent) if *sent == frame));
            receiver.release_pending_command_bytes(reliable_path_command_pending_bytes(&command));
            assert!(f.sender.multipath.accepted_reinjected_data_bytes(target) > 0);
        }
    }
}

#[tokio::test]
async fn future_recovery_dominated_deadline_keeps_service_and_complete_clocks() {
    for fragments in [4, 16, 128, 1024] {
        let mut f = occupied_gap(fragments);
        let (commands, mut receiver) = reliable_path_command_channels(8);
        f.remotes
            .attach_candidate(opened_test_relay_stream(f.remotes.stream_id(), 2, commands));
        consume_client_path_proof_for_test(&mut receiver);
        let target = f.remotes.paths.last().unwrap().instance();
        // A sample takes its lifetime from the peer timing at publication.
        // Model a faster alternate whose three-PTO horizon still covers the
        // owner's first recovery deadline, including the slow reference walk.
        let owner_rtt = 5_000.0;
        let target_rtt = owner_rtt / 2.0;
        f.context.install_relay_path_instance_for_test(target);
        {
            let mut health = f.context.health().lock().unwrap();
            health.tcp[f.owner.key.index].set_peer_timing_for_test(owner_rtt, owner_rtt / 8.0);
            health.tcp[target.key.index].set_peer_timing_for_test(target_rtt, target_rtt / 8.0);
        }
        f.context.mark_relay_path_rate_sample(
            target,
            PathRateSample::new(4 * 1024 * 1024, Duration::from_millis(20)).unwrap(),
        );
        let at = Instant::now();
        let (future, fast_visits, canonical_visits, fast, canonical) =
            compare_discovery(&mut f, at);
        assert!(future.has_measured_target && !future.ready);
        let deadline = future.next_deadline.expect("future owner deadline");
        assert!(deadline > at);
        let target_expiry = f.context.health().lock().unwrap().tcp[target.key.index]
            .product_delivery_rate_expires_at
            .expect("exact target rate evidence");
        assert!(target_expiry > deadline);
        assert!(future.range.is_none());
        assert!(
            fast.0 <= 2,
            "full and short query establish the actual earliest deadline"
        );
        assert!(
            fast.0 < canonical.0,
            "later models cannot improve that deadline"
        );
        assert!(fast_visits < canonical_visits);
        eprintln!(
            "future_recovery_cost fragments={fragments} models={} geometry_visits={fast_visits} canonical_geometry_visits={canonical_visits}",
            fast.0,
        );
        let before_due = f.sender.multipath.request.flights.clone();
        let due_at = at + Duration::from_secs(30);
        let (due, _, _, _, _) = compare_discovery(&mut f, due_at);
        assert!(due.ready && due.has_measured_target);
        assert_eq!(
            due.observation.reinjection_target.unwrap().0.instance(),
            target
        );
        assert_eq!(due.range.unwrap().start, 0);
        if fragments == 1024 {
            // Moving the evaluation clock cannot renew expired rate evidence.
            f.sender.multipath.request.flights = before_due;
            f.context.health().lock().unwrap().tcp[target.key.index]
                .product_delivery_rate_expires_at = Some(Instant::now());
            let (expired, _, _, _, _) = compare_discovery(&mut f, due_at);
            assert!(expired.due_recovery_work);
            assert!(!expired.ready && !expired.has_measured_target);
        }
        if fragments == 4 {
            tokio::time::sleep_until(tokio::time::Instant::from_std(deadline)).await;
            // A new physical incarnation must obtain fresh evidence and Apply
            // permission; the preceding negative summary retains neither.
            drop(f.remotes.remove_path_instance(target));
            let (commands, mut replacement_receiver) = reliable_path_command_channels(8);
            f.remotes.attach_candidate(opened_test_relay_stream(
                f.remotes.stream_id(),
                2,
                commands,
            ));
            consume_client_path_proof_for_test(&mut replacement_receiver);
            let replacement = f.remotes.paths.last().unwrap().instance();
            assert_ne!(replacement, target);
            seed_client_bulk_evidence_for_test(&f.context, f.owner);
            seed_client_bulk_evidence_for_test(&f.context, replacement);
            let due = service(&mut f, Instant::now());
            assert!(due.ready);
            let (output, snapshot) = due.observation.reinjection_target.unwrap();
            assert_eq!(output.instance(), replacement);
            let frame = f
                .send_stream
                .retransmission_frames_for_ranges(&[due.range.unwrap()], 64)
                .remove(0);
            f.sender.enqueue_reinjection_frame_with_priority(
                &mut f.queue,
                frame.clone(),
                RelaySendCause::persistent_client_ack_gap_reinjection(output, snapshot),
                true,
            );
            assert!(matches!(
                f.sender
                    .dispatch_client_repair_work(
                        &f.context,
                        TrafficClass::Throughput,
                        &mut f.remotes,
                        &mut f.queue
                    )
                    .unwrap(),
                Some(crate::runtime::sender::request::ClientQueuedDispatch::Reinjection { .. })
            ));
            let command = try_recv_reliable_path_command(&mut replacement_receiver)
                .expect("repair after dominated future region and replacement");
            assert!(matches!(&command, ReliablePathCommand::SendFrame(sent) if *sent == frame));
            replacement_receiver
                .release_pending_command_bytes(reliable_path_command_pending_bytes(&command));
            assert!(
                f.sender
                    .multipath
                    .accepted_reinjected_data_bytes(replacement)
                    > 0
            );
        }
    }
}

// Report whole-pass computation, including index construction, exact assignment
// reads, Native projection and persistent clock updates. No speed threshold is
// a test requirement; ordinary timed traffic remains the acceptance evidence.
#[cfg(target_os = "linux")]
#[tokio::test]
async fn occupied_recovery_complete_pass_cost_probe() {
    fn thread_ns() -> u128 {
        let mut at = std::mem::MaybeUninit::<libc::timespec>::uninit();
        // SAFETY: writable timespec; successful thread CPU clock initializes it.
        assert_eq!(
            unsafe { libc::clock_gettime(libc::CLOCK_THREAD_CPUTIME_ID, at.as_mut_ptr()) },
            0
        );
        // SAFETY: the successful call above initialized both fields.
        let at = unsafe { at.assume_init() };
        at.tv_sec as u128 * 1_000_000_000 + at.tv_nsec as u128
    }
    let repetitions = std::env::var("MPP_TEST_OCCUPIED_COST_REPETITIONS")
        .ok()
        .map(|s| s.parse::<usize>().expect("test repetitions"))
        .unwrap_or(1);
    assert!((1..=64).contains(&repetitions));
    // Explicit synthetic geometry, not a production cap or policy threshold.
    for fragments in [4, 16, 128, 1024] {
        let mut f = occupied_gap(fragments);
        let at = Instant::now();
        let initial = f.sender.multipath.request.flights.clone();
        let mut oracle = None;
        for (sample, canonical) in [true, false, false, true].into_iter().enumerate() {
            let _mode = CanonicalMode::new(canonical);
            let mut cpu_ns = 0;
            let mut spans = 0;
            let mut lookups = 0;
            RECOVERY_MODEL_WORK.with(|work| work.set((0, 0)));
            RECOVERY_PROJECTION_CALLS.with(|calls| calls.set(0));
            for _ in 0..repetitions {
                f.sender.multipath.request.flights = initial.clone();
                seed_client_bulk_evidence_for_test(&f.context, f.owner);
                seed_client_bulk_evidence_for_test(&f.context, f.target);
                RequestFlightLedger::take_recovery_lookup_work_for_test();
                let start = thread_ns();
                let (result, visits) =
                    observe_frontier_span_visits_for_test(|| service(&mut f, at));
                cpu_ns += thread_ns() - start;
                spans += visits;
                lookups += RequestFlightLedger::take_recovery_lookup_work_for_test();
                assert!(!result.ready && !result.has_measured_target && result.range.is_none());
                let result = format!("{result:?}");
                assert_eq!(oracle.get_or_insert_with(|| result.clone()), &result);
            }
            let projections = RECOVERY_PROJECTION_CALLS.with(|calls| calls.replace(0));
            let (models, reuses) = RECOVERY_MODEL_WORK.with(|work| work.replace((0, 0)));
            eprintln!(
                "occupied_cost {{\"fragments\":{fragments},\"sample\":{sample},\"canonical\":{canonical},\"repetitions\":{repetitions},\"thread_cpu_ns\":{cpu_ns},\"canonical_span_visits\":{spans},\"lookup_work\":{lookups},\"native_projections\":{projections},\"models\":{models},\"model_reuses\":{reuses}}}"
            );
            if !canonical {
                assert_eq!(
                    spans, 0,
                    "occupied service retains no canonical reconstruction"
                );
            }
            assert!(projections <= repetitions * f.remotes.paths.len());
        }
    }
}
