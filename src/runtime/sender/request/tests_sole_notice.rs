//! A targeted request wake tells one writer about queued source. These tests
//! hold its notice to the sole-notice contract in `path::prepared`: the
//! nominated writer claims, or every sibling is told, without a Product lock
//! and without a later event.

use super::*;
use crate::model::path::RelayPathInstance;
use crate::runtime::path::ClientPathContext;
use crate::runtime::path::commands::{ReliablePathCommandReceivers, ReliablePathCommandSender};
use crate::runtime::path::prepared::sole_reoffers_on_this_thread;
use crate::runtime::relay::control::publish_prepared_request_work;

const QUANTUM: usize = 4096;
const SOURCE_BYTES: usize = 1024;

type Writers = Vec<(ReliablePathCommandSender, ReliablePathCommandReceivers)>;

fn next_notice(
    receivers: &mut ReliablePathCommandReceivers,
) -> Option<crate::runtime::path::prepared::PreparedOriginalWork> {
    match try_recv_request_command_after_path_proofs_for_test(receivers)? {
        ReliablePathCommand::PreparedOriginal(work) => Some(work),
        _ => panic!("a request source publishes only weak notices"),
    }
}

fn publish(
    shared: &SharedRequestProduct,
    context: &ClientPathContext,
    state: &mut RequestProductState,
) {
    publish_prepared_request_work(
        state,
        shared,
        context,
        TrafficClass::Throughput,
        QUANTUM,
        true,
    );
}

/// Three ready TCP writers. Writer 0 claimed and delivered one quantum, every
/// older notice has drained, and one further small quantum is queued: exactly
/// the steady state in which a publication wakes the last winner alone.
async fn last_winner_alone_is_told() -> (
    ClientPathContext,
    SharedRequestProduct,
    Writers,
    Vec<RelayPathInstance>,
    impl Sized,
) {
    let endpoints = [
        "tcp://127.0.0.1:10741",
        "tcp://127.0.0.1:10742",
        "tcp://127.0.0.1:10743",
    ];
    let context = client_test_context_with_paths(&endpoints);
    let stream_id = StreamId(741);
    let limits = context.mux_limits;
    let capacity = crate::runtime::path::commands::reliable_path_command_queue(limits);
    let mut writers = Writers::new();
    let mut opened = Vec::new();
    let mut inputs = Vec::new();
    for index in 0..endpoints.len() {
        let (commands, receivers) = reliable_path_command_channels(capacity);
        let (path, input) =
            opened_request_stream_with_retained_input(stream_id, index, commands.clone());
        opened.push(path);
        inputs.push(input);
        writers.push((commands, receivers));
    }
    let mut opened = opened.into_iter();
    let (mut remotes, remote_input) = ReliableRelayRemoteSet::new(opened.next().unwrap(), capacity);
    for path in opened {
        assert_eq!(remotes.attach(path), ReliableRelayAttachOutcome::Attached);
    }
    let instances: Vec<RelayPathInstance> = remotes.path_instances().to_vec();
    for (instance, (_, receivers)) in instances.iter().zip(&mut writers) {
        consume_client_path_proof_for_test(receivers);
        context.install_relay_path_instance_for_test(*instance);
    }
    let mut queue = ReliableRelaySenderQueue::default();
    queue.push_data(Bytes::from(vec![0x5a; SOURCE_BYTES]));
    let shared = SharedRequestProduct::new(RequestProductState {
        sender: RequestSenderService::new(stream_id),
        sender_queue: queue,
        send_stream: ReliableSendStream::new(stream_id, limits),
        last_send_ack: Default::default(),
        remotes,
        prepared: RequestPreparedSource::new(TrafficClass::Throughput, QUANTUM),
    });
    let actor_lifetime = shared.actor_lifetime();
    publish(&shared, &context, &mut shared.lock());

    // Only writer 0 is ready, so it wins the first quantum.
    let first = next_notice(&mut writers[0].1).expect("first publication tells every writer");
    let ready = writers[0]
        .1
        .writer_ready_boundary(instances[0].path_instance_id)
        .unwrap();
    assert!(matches!(
        first.try_claim(ready),
        PreparedOriginalClaim::Claimed { .. }
    ));
    drop(first);
    {
        let mut state = shared.lock();
        let ranges = [OffsetRange {
            start: 0,
            end: SOURCE_BYTES as u64,
        }];
        state.send_stream.apply_ack(&ranges).unwrap();
        let RequestProductState {
            sender, remotes, ..
        } = &mut *state;
        sender
            .multipath
            .apply_product_ack(&context, remotes, &ranges, std::time::Instant::now());
        publish(&shared, &context, &mut state);
    }
    for (index, (_, receivers)) in writers.iter_mut().enumerate() {
        receivers
            .writer_ready_boundary(instances[index].path_instance_id)
            .unwrap();
        while let Some(old) = next_notice(receivers) {
            let ready = receivers
                .writer_ready_boundary(instances[index].path_instance_id)
                .unwrap();
            assert!(matches!(old.try_claim(ready), PreparedOriginalClaim::Empty));
        }
    }
    {
        let mut state = shared.lock();
        assert_eq!(state.send_stream.reinjection_bytes(), 0);
        assert!(state.prepared.last_original_winner == Some(instances[0]));
        state
            .sender_queue
            .push_data(Bytes::from(vec![0x6a; SOURCE_BYTES]));
        publish(&shared, &context, &mut state);
        assert!(state.prepared.registrations[0].sole_notice_pending());
    }
    for (_, receivers) in &mut writers[1..] {
        assert!(
            next_notice(receivers).is_none(),
            "a small steady-state quantum wakes one writer"
        );
    }
    (
        context,
        shared,
        writers,
        instances,
        (actor_lifetime, inputs, remote_input),
    )
}

/// Every sibling holds exactly one notice; running them commits the whole
/// source exactly once with no further publication.
fn siblings_commit_the_quiet_source(
    shared: &SharedRequestProduct,
    siblings: &mut [(ReliablePathCommandSender, ReliablePathCommandReceivers)],
    instances: &[RelayPathInstance],
) {
    let mut offered = Vec::new();
    for (_, receivers) in siblings.iter_mut() {
        offered.push(next_notice(receivers).expect("every sibling is told"));
        assert!(next_notice(receivers).is_none(), "one notice per sibling");
    }
    assert_eq!(shared.lock().sender_queue.data_bytes(), SOURCE_BYTES);
    let reoffers = sole_reoffers_on_this_thread();
    let mut claimed = 0;
    for ((notice, (_, receivers)), instance) in offered.into_iter().zip(siblings).zip(instances) {
        let ready = receivers
            .writer_ready_boundary(instance.path_instance_id)
            .unwrap();
        match notice.try_claim(ready) {
            PreparedOriginalClaim::Claimed { .. } => claimed += 1,
            PreparedOriginalClaim::Blocked(wait) => receivers.defer_prepared_work(notice, wait),
            PreparedOriginalClaim::Empty => {}
            _ => panic!("a ready sibling either claims or observes the claimed source"),
        }
    }
    assert_eq!(claimed, 1);
    assert_eq!(shared.lock().sender_queue.data_bytes(), 0);
    assert_eq!(
        sole_reoffers_on_this_thread(),
        reoffers,
        "a re-offered notice is an ordinary notice: it never re-offers again"
    );
}

#[tokio::test]
async fn request_sole_notice_refused_while_product_is_locked_reaches_ready_siblings() {
    let (_context, shared, mut writers, instances, _guards) = last_winner_alone_is_told().await;
    let work = next_notice(&mut writers[0].1).expect("the last winner is told");
    let reoffers = sole_reoffers_on_this_thread();

    // The producer still owns Product while its notice reaches a writer whose
    // peer service or native admission no longer allows a hand-off. This is
    // the transition both TCP writers run on that refusal. Observations are
    // taken under the lock and asserted after it, so a failure unwinds cleanly.
    let producer = shared.lock();
    let parked = writers[0]
        .1
        .park_refused_prepared_work(work, || Ok::<_, RuntimeError>(true));
    let reoffered = sole_reoffers_on_this_thread() - reoffers;
    let still_sole = producer.prepared.registrations[0].sole_notice_pending();
    let queued_bytes = producer.sender_queue.data_bytes();
    let told_while_locked: Vec<_> = writers[1..]
        .iter_mut()
        .map(|(_, receivers)| next_notice(receivers))
        .collect();
    drop(producer);
    assert!(matches!(parked, Ok(None)));
    assert_eq!(reoffered, 1);
    assert!(!still_sole);
    assert_eq!(queued_bytes, SOURCE_BYTES);
    // Nothing is owed at unlock: every sibling was told while it was held.
    for notice in told_while_locked {
        notice
            .expect("sibling told under a locked Product")
            .requeue();
    }

    siblings_commit_the_quiet_source(&shared, &mut writers[1..], &instances[1..]);
    assert!(
        next_notice(&mut writers[0].1).is_none(),
        "the refused notice stays parked on its own writer; it does not poll"
    );
    assert_eq!(sole_reoffers_on_this_thread(), reoffers + 1);
}

#[tokio::test]
async fn request_sole_notice_stays_one_wake_through_a_busy_product() {
    let (context, shared, mut writers, instances, _guards) = last_winner_alone_is_told().await;
    {
        // A second small read lands before the writer runs: two queued chunks,
        // still one quantum, still one writer told.
        let mut state = shared.lock();
        state
            .sender_queue
            .push_data(Bytes::from(vec![0x7a; SOURCE_BYTES]));
        publish(&shared, &context, &mut state);
    }
    let work = next_notice(&mut writers[0].1).expect("the last winner is told");
    let reoffers = sole_reoffers_on_this_thread();

    // Only the nominated writer is ready, so its claim is also the selection.
    for (_, receivers) in &mut writers[1..] {
        receivers.withdraw_writer_ready();
    }
    let producer = shared.lock();
    let ready = writers[0]
        .1
        .writer_ready_boundary(instances[0].path_instance_id)
        .unwrap();
    let mut claim = work.try_claim(ready);
    let waits_for_unlock = match &mut claim {
        PreparedOriginalClaim::Busy(wait) => futures::FutureExt::now_or_never(wait).is_none(),
        _ => false,
    };
    let sole_while_busy = producer.prepared.registrations[0].sole_notice_pending();
    drop(producer);
    let PreparedOriginalClaim::Busy(mut wait) = claim else {
        panic!("the producer owned Product");
    };
    assert!(waits_for_unlock);
    assert!(
        sole_while_busy,
        "an unobserved Product leaves this notice answering for the source"
    );
    assert!(
        futures::FutureExt::now_or_never(&mut wait).is_some(),
        "the unlock is the notice's armed retry"
    );

    // The first chunk leaves source queued: the same notice is requeued behind
    // the writer's transaction and keeps answering, without waking anyone.
    let ready = writers[0]
        .1
        .writer_ready_boundary(instances[0].path_instance_id)
        .unwrap();
    assert!(matches!(
        work.try_claim(ready),
        PreparedOriginalClaim::Claimed {
            source_backlogged: true,
            ..
        }
    ));
    assert!(shared.lock().prepared.registrations[0].sole_notice_pending());
    work.requeue();
    let work = next_notice(&mut writers[0].1).expect("the requeued notice");
    let ready = writers[0]
        .1
        .writer_ready_boundary(instances[0].path_instance_id)
        .unwrap();
    assert!(matches!(
        work.try_claim(ready),
        PreparedOriginalClaim::Claimed {
            source_backlogged: false,
            ..
        }
    ));
    drop(work);
    let state = shared.lock();
    assert_eq!(state.sender_queue.data_bytes(), 0);
    assert!(
        state
            .prepared
            .registrations
            .iter()
            .all(|registration| !registration.sole_notice_pending())
    );
    drop(state);
    for (_, receivers) in &mut writers {
        assert!(
            next_notice(receivers).is_none(),
            "one published quantum woke one writer and left nothing polling"
        );
    }
    assert_eq!(sole_reoffers_on_this_thread(), reoffers);
}

#[tokio::test]
async fn request_sole_notice_of_a_retired_writer_reaches_ready_siblings() {
    let (_context, shared, mut writers, instances, _guards) = last_winner_alone_is_told().await;
    let reoffers = sole_reoffers_on_this_thread();

    // The nominated carrier retires with the notice still queued: its command
    // receivers go away with the writer. No Product owner turn follows.
    let (_retired_sender, retired) = writers.remove(0);
    drop(retired);
    assert_eq!(sole_reoffers_on_this_thread(), reoffers + 1);

    siblings_commit_the_quiet_source(&shared, &mut writers, &instances[1..]);
}

#[tokio::test]
async fn request_sole_notice_for_a_replaced_incarnation_reaches_ready_siblings() {
    let (_context, shared, mut writers, instances, _guards) = last_winner_alone_is_told().await;
    let work = next_notice(&mut writers[0].1).expect("the last winner is told");
    let reoffers = sole_reoffers_on_this_thread();

    // The carrier reconnected: its writer now publishes a ready epoch for a
    // new incarnation, while the queued notice names the replaced one.
    let replacement = crate::model::path::next_carrier_path_instance_id();
    assert_ne!(replacement, instances[0].path_instance_id);
    let ready = writers[0].1.writer_ready_boundary(replacement).unwrap();
    assert!(matches!(
        work.try_claim(ready),
        PreparedOriginalClaim::Empty
    ));
    drop(work);
    assert_eq!(sole_reoffers_on_this_thread(), reoffers + 1);

    siblings_commit_the_quiet_source(&shared, &mut writers[1..], &instances[1..]);
    assert!(next_notice(&mut writers[0].1).is_none());
}
