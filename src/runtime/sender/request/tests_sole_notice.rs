//! A targeted request wake tells one writer about queued source, and a quiet
//! stream keeps one writer watching its recovery deadline. These tests hold
//! both to the contract in `path::prepared` (`SOLE`, `WATCH`): the one writer
//! that was told acts without waiting on other work, or every sibling is
//! told, without a Product lock and without a later event.

use super::*;
use crate::model::path::RelayPathInstance;
use crate::runtime::path::ClientPathContext;
use crate::runtime::path::commands::{
    ReliablePathCommandReceivers, ReliablePathCommandSender, recv_reliable_path_command,
};
use crate::runtime::path::prepared::{
    PreparedOriginalWork, notices_published_on_this_thread, sole_reoffers_on_this_thread,
};
use crate::runtime::relay::control::publish_prepared_request_work;

const QUANTUM: usize = 4096;
const SOURCE_BYTES: usize = 1024;

type Writers = Vec<(ReliablePathCommandSender, ReliablePathCommandReceivers)>;

fn next_notice(receivers: &mut ReliablePathCommandReceivers) -> Option<PreparedOriginalWork> {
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

fn acknowledge(shared: &SharedRequestProduct, context: &ClientPathContext, start: u64, end: u64) {
    let mut state = shared.lock();
    let ranges = [OffsetRange { start, end }];
    state.send_stream.apply_ack(&ranges).unwrap();
    let RequestProductState {
        sender, remotes, ..
    } = &mut *state;
    sender
        .multipath
        .apply_product_ack(context, remotes, &ranges, std::time::Instant::now());
    publish(shared, context, &mut state);
}

/// What the client TCP writer does with one notice it dequeued.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Ran {
    /// Committed `len` Original bytes at `offset` and requeued behind the write.
    Claimed {
        offset: u64,
        len: usize,
        backlogged: bool,
    },
    RecoveryQueued,
    /// Deferred on the wait its claim returned.
    Parked,
    Empty,
}

fn run_notice(
    receivers: &mut ReliablePathCommandReceivers,
    instance: RelayPathInstance,
    notice: PreparedOriginalWork,
) -> Ran {
    let ready = receivers
        .writer_ready_boundary(instance.path_instance_id)
        .expect("an active writer publishes its idle boundary");
    match notice.try_claim(ready) {
        PreparedOriginalClaim::Claimed {
            frame,
            source_backlogged,
            ..
        } => {
            notice.requeue();
            let Frame::StreamData {
                offset, payload, ..
            } = frame
            else {
                panic!("an Original claim yields stream data");
            };
            Ran::Claimed {
                offset,
                len: payload.len(),
                backlogged: source_backlogged,
            }
        }
        PreparedOriginalClaim::RecoveryQueued => {
            notice.requeue();
            Ran::RecoveryQueued
        }
        PreparedOriginalClaim::Busy(wait) | PreparedOriginalClaim::Blocked(wait) => {
            receivers.defer_prepared_work(notice, wait);
            Ran::Parked
        }
        PreparedOriginalClaim::Empty => Ran::Empty,
        PreparedOriginalClaim::CarrierFailed(error) => panic!("fixture carrier failed: {error}"),
    }
}

/// Runs every notice queued on this writer, including a requeued successor.
fn run_queued(
    receivers: &mut ReliablePathCommandReceivers,
    instance: RelayPathInstance,
) -> Vec<Ran> {
    let mut ran = Vec::new();
    while let Some(notice) = next_notice(receivers) {
        ran.push(run_notice(receivers, instance, notice));
        assert!(ran.len() <= 8, "a notice must not keep requeueing itself");
    }
    ran
}

/// Indices of the registrations that answer for the recovery watch, and the
/// index of the Product's recorded watcher.
fn recovery_watch(shared: &SharedRequestProduct) -> (Vec<usize>, Option<usize>) {
    let state = shared.lock();
    let holders = state
        .prepared
        .registrations
        .iter()
        .enumerate()
        .filter(|(_, registration)| registration.holds_recovery_watch())
        .map(|(index, _)| index)
        .collect();
    let recorded = state.prepared.recovery_watcher.and_then(|watcher| {
        state
            .prepared
            .registrations
            .iter()
            .position(|registration| registration.request_instance() == Some(watcher))
    });
    (holders, recorded)
}

fn sole_notices(shared: &SharedRequestProduct) -> Vec<usize> {
    shared
        .lock()
        .prepared
        .registrations
        .iter()
        .enumerate()
        .filter(|(_, registration)| registration.sole_notice_pending())
        .map(|(index, _)| index)
        .collect()
}

/// `count` ready TCP writers. Writer 0 claimed and delivered one quantum,
/// every older notice has drained, and one further small quantum is queued:
/// exactly the steady state in which a publication wakes the last winner
/// alone.
async fn steady_state(
    count: usize,
) -> (
    ClientPathContext,
    SharedRequestProduct,
    Writers,
    Vec<RelayPathInstance>,
    impl Sized,
) {
    let endpoints: Vec<String> = (0..count)
        .map(|index| format!("tcp://127.0.0.1:{}", 10741 + index))
        .collect();
    let endpoints: Vec<&str> = endpoints.iter().map(String::as_str).collect();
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
    assert!(matches!(
        run_notice(&mut writers[0].1, instances[0], first),
        Ran::Claimed { offset: 0, .. }
    ));
    acknowledge(&shared, &context, 0, SOURCE_BYTES as u64);
    for (index, (_, receivers)) in writers.iter_mut().enumerate() {
        receivers
            .writer_ready_boundary(instances[index].path_instance_id)
            .unwrap();
        // Nothing is queued or retained: every older notice finds that.
        for ran in run_queued(receivers, instances[index]) {
            assert_eq!(ran, Ran::Empty);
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
    }
    assert_eq!(sole_notices(&shared), [0]);
    assert_eq!(recovery_watch(&shared).0, [] as [usize; 0]);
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

async fn last_winner_alone_is_told() -> (
    ClientPathContext,
    SharedRequestProduct,
    Writers,
    Vec<RelayPathInstance>,
    impl Sized,
) {
    steady_state(3).await
}

/// The same fixture one step later: writer 0 committed the queued quantum and
/// parked on the recovery deadline. Nothing is queued, `SOURCE_BYTES` are
/// retained, and writer 0 alone answers for the recovery watch.
async fn last_winner_alone_watches() -> (
    ClientPathContext,
    SharedRequestProduct,
    Writers,
    Vec<RelayPathInstance>,
    impl Sized,
) {
    let (context, shared, mut writers, instances, guards) = last_winner_alone_is_told().await;
    // Only the nominated writer is ready, so its claim is also the selection.
    for (_, receivers) in &mut writers[1..] {
        receivers.withdraw_writer_ready();
    }
    let ran = run_queued(&mut writers[0].1, instances[0]);
    assert!(
        matches!(ran[..], [Ran::Claimed { .. }, Ran::Parked]),
        "{ran:?}"
    );
    for ((_, receivers), instance) in writers.iter_mut().zip(&instances).skip(1) {
        receivers
            .writer_ready_boundary(instance.path_instance_id)
            .unwrap();
    }
    assert_eq!(recovery_watch(&shared), (vec![0], Some(0)));
    assert_eq!(sole_notices(&shared), [] as [usize; 0]);
    assert_eq!(shared.lock().send_stream.reinjection_bytes(), SOURCE_BYTES);
    for (_, receivers) in &mut writers[1..] {
        assert!(next_notice(receivers).is_none());
    }
    (context, shared, writers, instances, guards)
}

/// Every sibling holds exactly one notice. Running them the way a writer does
/// commits the whole source exactly once with no further publication, and
/// leaves exactly one of them answering for the recovery watch.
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
    for ((notice, (_, receivers)), instance) in
        offered.into_iter().zip(siblings.iter_mut()).zip(instances)
    {
        if matches!(
            run_notice(receivers, *instance, notice),
            Ran::Claimed { .. }
        ) {
            claimed += 1;
        }
    }
    // The committer requeued behind its write. The second looks settle who
    // watches the retained quantum; nobody finds more source.
    for _ in 0..2 {
        for ((_, receivers), instance) in siblings.iter_mut().zip(instances) {
            for ran in run_queued(receivers, *instance) {
                assert!(matches!(ran, Ran::Parked | Ran::Empty), "{ran:?}");
            }
        }
    }
    assert_eq!(claimed, 1);
    assert_eq!(shared.lock().sender_queue.data_bytes(), 0);
    let (holders, recorded) = recovery_watch(shared);
    assert_eq!(holders.len(), 1, "one writer watches the retained quantum");
    assert_eq!(recorded, Some(holders[0]));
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

/// Rule S3. A busy Product was not observed and the writer's turn was not
/// spent: the notice keeps answering alone. A commit that leaves source
/// queued spent the turn: the remainder goes to every sibling, once.
#[tokio::test]
async fn request_sole_notice_survives_a_busy_product_and_is_released_once_its_turn_is_spent() {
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
    assert_eq!(sole_reoffers_on_this_thread(), reoffers);
    for (_, receivers) in &mut writers[1..] {
        assert!(next_notice(receivers).is_none(), "busy tells nobody");
    }

    // The first chunk leaves source queued. That commit spent the nominated
    // turn, so the rest is everyone's: each sibling is told exactly once.
    assert_eq!(
        run_notice(&mut writers[0].1, instances[0], work),
        Ran::Claimed {
            offset: SOURCE_BYTES as u64,
            len: SOURCE_BYTES,
            backlogged: true,
        }
    );
    assert_eq!(sole_notices(&shared), [] as [usize; 0]);
    assert_eq!(sole_reoffers_on_this_thread(), reoffers + 1);
    let mut told = Vec::new();
    for (_, receivers) in &mut writers[1..] {
        told.push(next_notice(receivers).expect("every sibling learns of the remainder"));
        assert!(next_notice(receivers).is_none(), "one notice per sibling");
    }

    // The committer's requeued notice drains the remainder itself; the
    // siblings then find nothing queued. Every byte was committed once.
    assert!(matches!(
        run_queued(&mut writers[0].1, instances[0])[..],
        [
            Ran::Claimed {
                offset: 2048,
                len: SOURCE_BYTES,
                backlogged: false,
            },
            Ran::Parked
        ]
    ));
    for ((notice, (_, receivers)), instance) in
        told.into_iter().zip(&mut writers[1..]).zip(&instances[1..])
    {
        assert_eq!(run_notice(receivers, *instance, notice), Ran::Empty);
    }
    let state = shared.lock();
    assert_eq!(state.sender_queue.data_bytes(), 0);
    assert_eq!(state.send_stream.next_offset(), 3 * SOURCE_BYTES as u64);
    drop(state);
    assert_eq!(recovery_watch(&shared), (vec![0], Some(0)));
    for (_, receivers) in &mut writers {
        assert!(next_notice(receivers).is_none(), "nothing is left polling");
    }
    assert_eq!(sole_reoffers_on_this_thread(), reoffers + 1);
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

/// The same refusal with the Product held by another OS thread than the
/// refusing writer's: the re-offer needs neither that lock nor that thread.
#[tokio::test]
async fn request_sole_notice_refused_on_another_thread_reaches_ready_siblings() {
    let (_context, shared, mut writers, instances, _guards) = last_winner_alone_is_told().await;
    let notice = next_notice(&mut writers[0].1).expect("the last winner is told");
    let nominee = shared.lock().prepared.registrations[0].clone();
    let reoffers = nominee.reoffers_for_test();

    let producer = shared.lock();
    let (refusing, siblings) = writers.split_at_mut(1);
    let parked = std::thread::scope(|scope| {
        scope
            .spawn(move || {
                refusing[0]
                    .1
                    .park_refused_prepared_work(notice, || Ok::<bool, RuntimeError>(true))
                    .map(|returned| returned.is_none())
            })
            .join()
    });
    let queued_bytes = producer.sender_queue.data_bytes();
    drop(producer);
    assert!(matches!(parked, Ok(Ok(true))));
    assert_eq!(queued_bytes, SOURCE_BYTES);
    assert!(!nominee.sole_notice_pending());
    assert_eq!(nominee.reoffers_for_test(), reoffers + 1);

    siblings_commit_the_quiet_source(&shared, siblings, &instances[1..]);
}

/// Rule S2. Unrelated work takes the nominated writer's turn before it
/// dequeues the notice. Nobody holds the Product; no later event follows.
#[tokio::test]
async fn request_sole_notice_of_a_writer_that_lost_its_turn_reaches_ready_siblings() {
    let (_context, shared, mut writers, instances, _guards) = last_winner_alone_is_told().await;
    let reoffers = sole_reoffers_on_this_thread();
    assert_eq!(writers[0].0.prepared_marks().enrolled_for_test(), (1, 0));

    // Every client branch that serves other work runs this one transition.
    writers[0].1.withdraw_writer_ready();
    assert_eq!(sole_reoffers_on_this_thread(), reoffers + 1);
    assert_eq!(sole_notices(&shared), [] as [usize; 0]);
    assert_eq!(writers[0].0.prepared_marks().enrolled_for_test(), (0, 0));
    assert_eq!(shared.lock().sender_queue.data_bytes(), SOURCE_BYTES);

    siblings_commit_the_quiet_source(&shared, &mut writers[1..], &instances[1..]);

    // The nominee's own notice is still queued. When its writer returns it
    // finds the source committed and a sibling watching; losing further turns
    // releases nothing more.
    assert_eq!(run_queued(&mut writers[0].1, instances[0]), [Ran::Empty]);
    for _ in 0..4 {
        writers[0].1.withdraw_writer_ready();
        writers[0]
            .1
            .writer_ready_boundary(instances[0].path_instance_id)
            .unwrap();
    }
    assert_eq!(sole_reoffers_on_this_thread(), reoffers + 1);
    for (_, receivers) in &mut writers {
        assert!(next_notice(receivers).is_none(), "nothing is left polling");
    }
}

/// Two streams on the same three ready TCP writers. Writer 0 won the first
/// quantum of each, everything was acknowledged and drained, and then each
/// stream queued one small quantum: both publications told writer 0 alone.
async fn two_streams_nominate_one_writer() -> (
    SharedRequestProduct,
    SharedRequestProduct,
    Writers,
    Vec<RelayPathInstance>,
    impl Sized,
) {
    let endpoints = [
        "tcp://127.0.0.1:10751",
        "tcp://127.0.0.1:10752",
        "tcp://127.0.0.1:10753",
    ];
    let context = client_test_context_with_paths(&endpoints);
    let limits = context.mux_limits;
    let capacity = crate::runtime::path::commands::reliable_path_command_queue(limits);
    let mut writers: Writers = (0..endpoints.len())
        .map(|_| reliable_path_command_channels(capacity))
        .collect();
    let mut instances: Vec<RelayPathInstance> = Vec::new();
    let mut products = Vec::new();
    let mut guards = Vec::new();
    for stream_id in [StreamId(751), StreamId(752)] {
        let mut opened = Vec::new();
        let mut inputs = Vec::new();
        for (index, (commands, _)) in writers.iter().enumerate() {
            let (path, input) =
                opened_request_stream_with_retained_input(stream_id, index, commands.clone());
            // The second stream opens on the first stream's carriers.
            let path = match instances.get(index) {
                Some(instance) => path.on_carrier_for_test(instance.path_instance_id),
                None => path,
            };
            opened.push(path);
            inputs.push(input);
        }
        let mut opened = opened.into_iter();
        let (mut remotes, remote_input) =
            ReliableRelayRemoteSet::new(opened.next().unwrap(), capacity);
        for path in opened {
            assert_eq!(remotes.attach(path), ReliableRelayAttachOutcome::Attached);
        }
        // A path's instance is its carrier's, whichever stream opened it.
        let opened_instances = remotes.path_instances().to_vec();
        assert!(instances.is_empty() || instances == opened_instances);
        instances = opened_instances;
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
        guards.push((shared.actor_lifetime(), inputs, remote_input));
        publish(&shared, &context, &mut shared.lock());
        products.push(shared);
    }
    // Only writer 0 runs, so it wins both first quanta.
    for stream in 0..products.len() {
        let first = next_notice(&mut writers[0].1).expect("a first publication tells every writer");
        let ran = run_notice(&mut writers[0].1, instances[0], first);
        assert!(
            matches!(ran, Ran::Claimed { offset: 0, .. }),
            "stream {stream}: {ran:?}"
        );
    }
    for shared in &products {
        acknowledge(shared, &context, 0, SOURCE_BYTES as u64);
    }
    for (index, (_, receivers)) in writers.iter_mut().enumerate() {
        receivers
            .writer_ready_boundary(instances[index].path_instance_id)
            .unwrap();
        for ran in run_queued(receivers, instances[index]) {
            assert_eq!(ran, Ran::Empty);
        }
    }
    for shared in &products {
        let mut state = shared.lock();
        assert!(state.prepared.last_original_winner == Some(instances[0]));
        state
            .sender_queue
            .push_data(Bytes::from(vec![0x6a; SOURCE_BYTES]));
        publish(shared, &context, &mut state);
        drop(state);
        assert_eq!(sole_notices(shared), [0]);
    }
    assert_eq!(writers[0].0.prepared_marks().enrolled_for_test(), (2, 0));
    for (_, receivers) in &mut writers[1..] {
        assert!(
            next_notice(receivers).is_none(),
            "each small quantum wakes writer 0 alone"
        );
    }
    let second = products.pop().unwrap();
    let first = products.pop().unwrap();
    (first, second, writers, instances, (context, guards))
}

/// Rule S4. Writer 0 holds the sole notices of two streams. Its claim of the
/// first commits and so spends the turn both were nominated for: the second
/// stream's siblings are told at once instead of waiting for writer 0 to
/// reach its notice.
#[tokio::test]
async fn request_claim_that_spends_the_turn_releases_another_streams_sole_notice() {
    let (first, second, mut writers, instances, _guards) = two_streams_nominate_one_writer().await;
    // Only writer 0 is ready, so its claim is also the selection.
    for (_, receivers) in &mut writers[1..] {
        receivers.withdraw_writer_ready();
    }
    let reoffers = sole_reoffers_on_this_thread();

    let notice = next_notice(&mut writers[0].1).expect("the first stream's notice");
    let ran = run_notice(&mut writers[0].1, instances[0], notice);
    assert!(matches!(ran, Ran::Claimed { .. }), "{ran:?}");
    assert_eq!(first.lock().sender_queue.data_bytes(), 0);
    assert_eq!(sole_notices(&second), [] as [usize; 0]);
    assert_eq!(sole_reoffers_on_this_thread(), reoffers + 1);
    // No sole notice is left on writer 0; the first stream's committer now
    // watches its retained quantum.
    assert_eq!(writers[0].0.prepared_marks().enrolled_for_test(), (0, 1));
    assert_eq!(second.lock().sender_queue.data_bytes(), SOURCE_BYTES);

    siblings_commit_the_quiet_source(&second, &mut writers[1..], &instances[1..]);

    // Writer 0 still reaches the second notice in FIFO order and finds the
    // source committed; nothing more is re-offered.
    let ran = run_queued(&mut writers[0].1, instances[0]);
    assert!(
        !ran.iter().any(|ran| matches!(ran, Ran::Claimed { .. })),
        "{ran:?}"
    );
    assert_eq!(second.lock().sender_queue.data_bytes(), 0);
    assert_eq!(sole_reoffers_on_this_thread(), reoffers + 1);
}

/// The single quiet-recovery notice carries the same responsibility: refused
/// by its writer, it hands the update and the recovery watch to the siblings.
#[tokio::test]
async fn request_quiet_recovery_notice_refused_by_its_writer_hands_the_watch_to_a_sibling() {
    let (context, shared, mut writers, instances, _guards) = last_winner_alone_watches().await;

    // Half of the retained quantum is acknowledged: a quiet update with data
    // still retained wakes one writer, the watcher.
    let published = notices_published_on_this_thread();
    acknowledge(
        &shared,
        &context,
        SOURCE_BYTES as u64,
        SOURCE_BYTES as u64 + 512,
    );
    assert_eq!(shared.lock().send_stream.reinjection_bytes(), 512);
    assert_eq!(notices_published_on_this_thread(), published + 1);
    assert_eq!(
        sole_notices(&shared),
        [0],
        "the quiet notice is a sole notice"
    );
    for (_, receivers) in &mut writers[1..] {
        assert!(next_notice(receivers).is_none());
    }

    // Its writer refuses the notice before any claim.
    let wake = next_notice(&mut writers[0].1).expect("the watcher holds the quiet notice");
    let reoffers = sole_reoffers_on_this_thread();
    assert!(matches!(
        writers[0]
            .1
            .park_refused_prepared_work(wake, || Ok::<bool, RuntimeError>(true)),
        Ok(None)
    ));
    assert_eq!(
        sole_reoffers_on_this_thread(),
        reoffers + 1,
        "update and watch go back together, once"
    );
    assert_eq!(sole_notices(&shared), [] as [usize; 0]);
    assert_eq!(recovery_watch(&shared).0, [] as [usize; 0]);
    assert_eq!(writers[0].0.prepared_marks().enrolled_for_test(), (0, 0));

    // Every sibling is told once. The first to look becomes the recorded
    // watcher of the remaining 512 bytes; the next finds it watching.
    let mut told = Vec::new();
    for (_, receivers) in &mut writers[1..] {
        told.push(next_notice(receivers).expect("every sibling is told"));
        assert!(next_notice(receivers).is_none(), "one notice per sibling");
    }
    let mut told = told.into_iter();
    assert_eq!(
        run_notice(&mut writers[1].1, instances[1], told.next().unwrap()),
        Ran::Parked
    );
    assert_eq!(recovery_watch(&shared), (vec![1], Some(1)));
    assert_eq!(
        run_notice(&mut writers[2].1, instances[2], told.next().unwrap()),
        Ran::Empty
    );
    assert_eq!(recovery_watch(&shared), (vec![1], Some(1)));
    assert_eq!(sole_reoffers_on_this_thread(), reoffers + 1);
    for (_, receivers) in &mut writers {
        assert!(next_notice(receivers).is_none(), "nothing is left polling");
    }
}

/// Rule S1, deterministically: the publisher saw the writer ready, and the
/// turn ended before the mark was armed. Arming re-reads the boundary.
#[tokio::test]
async fn request_sole_notice_armed_after_its_writer_lost_the_turn_is_released_at_once() {
    let (_context, shared, mut writers, instances, _guards) = last_winner_alone_is_told().await;
    let nominee = shared.lock().prepared.registrations[0].clone();
    // The first nomination is released by the turn loss itself.
    writers[0].1.withdraw_writer_ready();
    assert!(!nominee.sole_notice_pending());
    let reoffers = sole_reoffers_on_this_thread();

    // A publisher that observed the earlier ready epoch nominates again.
    nominee.notify_sole();
    assert!(
        !nominee.sole_notice_pending(),
        "a writer outside its ready epoch cannot answer alone"
    );
    assert_eq!(sole_reoffers_on_this_thread(), reoffers + 1);
    assert_eq!(writers[0].0.prepared_marks().enrolled_for_test(), (0, 0));

    // Both releases coalesced into each sibling's one outstanding notice.
    siblings_commit_the_quiet_source(&shared, &mut writers[1..], &instances[1..]);
}

/// Rule P does not rest on the writer having withdrawn its epoch. The
/// nominated writer awaits other work with its ready epoch still published,
/// an await no loop is supposed to contain. The suspension itself returns
/// the notice to the siblings, and S1 reads the same fact: a publisher that
/// still sees the published epoch and nominates again does not leave a mark.
#[tokio::test]
async fn request_sole_notice_leaves_a_writer_suspended_with_its_epoch_still_published() {
    let (_context, shared, mut writers, instances, _guards) = last_winner_alone_is_told().await;
    let nominee = shared.lock().prepared.registrations[0].clone();
    let reoffers = sole_reoffers_on_this_thread();
    let (suspended, siblings) = writers.split_at_mut(1);
    let (sender, receivers) = &mut suspended[0];
    assert_eq!(sender.prepared_marks().enrolled_for_test(), (1, 0));

    let socket = tokio::sync::Notify::new();
    let suspension = receivers.writer_suspension();
    let mut unrelated = std::pin::pin!(suspension.guard(Box::pin(async {
        // No withdrawal: the epoch stays published across this wait.
        socket.notified().await;
    })));
    assert!(futures::poll!(&mut unrelated).is_pending());
    assert!(
        nominee.is_writer_ready(),
        "the epoch is still published while the loop waits elsewhere"
    );
    assert!(!nominee.sole_notice_pending());
    assert_eq!(sole_reoffers_on_this_thread(), reoffers + 1);
    assert_eq!(sender.prepared_marks().enrolled_for_test(), (0, 0));

    nominee.notify_sole();
    assert!(
        !nominee.sole_notice_pending(),
        "a writer suspended in other work cannot answer alone"
    );
    assert_eq!(sole_reoffers_on_this_thread(), reoffers + 2);
    assert_eq!(sender.prepared_marks().enrolled_for_test(), (0, 0));

    // Both releases coalesced into each sibling's one outstanding notice.
    siblings_commit_the_quiet_source(&shared, siblings, &instances[1..]);
}

/// The other half of rule P. Parked in its own command receive with a ready
/// epoch published, a writer keeps what it answers for across `Pending`: the
/// watch it took, and a quiet notice nominated while it is parked. Nothing
/// is re-offered and no sibling is told.
#[tokio::test]
async fn request_marks_rest_on_a_writer_parked_in_its_own_receive() {
    let (context, shared, mut writers, instances, _guards) = last_winner_alone_is_told().await;
    let reoffers = sole_reoffers_on_this_thread();
    let (parked, siblings) = writers.split_at_mut(1);
    let (sender, receivers) = &mut parked[0];
    let ran = std::cell::RefCell::new(Vec::new());
    // Only the nominated writer is ready, so its claim is also the selection.
    for (_, receivers) in siblings.iter_mut() {
        receivers.withdraw_writer_ready();
    }

    // The loop every production writer runs: publish, receive, claim.
    let suspension = receivers.writer_suspension();
    let mut run = std::pin::pin!(suspension.guard(Box::pin(async {
        loop {
            receivers
                .writer_ready_boundary(instances[0].path_instance_id)
                .unwrap();
            let Some(ReliablePathCommand::PreparedOriginal(notice)) =
                recv_reliable_path_command(receivers).await
            else {
                panic!("a request source publishes only weak notices");
            };
            let outcome = run_notice(receivers, instances[0], notice);
            ran.borrow_mut().push(outcome);
        }
    })));

    // The nominated writer commits the quantum, takes the watch and parks.
    assert!(futures::poll!(&mut run).is_pending());
    assert!(
        matches!(ran.borrow()[..], [Ran::Claimed { .. }, Ran::Parked]),
        "{:?}",
        ran.borrow()
    );
    assert_eq!(sender.prepared_marks().enrolled_for_test(), (0, 1));
    assert_eq!(recovery_watch(&shared), (vec![0], Some(0)));
    assert_eq!(sole_reoffers_on_this_thread(), reoffers);

    // A quiet update arrives while it is parked: one notice, to the watcher.
    let published = notices_published_on_this_thread();
    acknowledge(
        &shared,
        &context,
        SOURCE_BYTES as u64,
        SOURCE_BYTES as u64 + 512,
    );
    assert_eq!(notices_published_on_this_thread(), published + 1);
    assert_eq!(sole_notices(&shared), [0], "the nomination rests");
    assert_eq!(sender.prepared_marks().enrolled_for_test(), (1, 1));
    assert_eq!(sole_reoffers_on_this_thread(), reoffers);

    // Its own receive returns the notice; the claim keeps the watch.
    assert!(futures::poll!(&mut run).is_pending());
    assert_eq!(ran.borrow().len(), 3, "{:?}", ran.borrow());
    assert_eq!(ran.borrow()[2], Ran::Parked);
    assert_eq!(sole_notices(&shared), [] as [usize; 0]);
    assert_eq!(sender.prepared_marks().enrolled_for_test(), (0, 1));
    assert_eq!(recovery_watch(&shared), (vec![0], Some(0)));
    assert_eq!(sole_reoffers_on_this_thread(), reoffers);
    assert_eq!(notices_published_on_this_thread(), published + 1);
    for (_, receivers) in siblings.iter_mut() {
        assert!(next_notice(receivers).is_none(), "nobody else is told");
    }
}

/// Rule P at the end of a loop. The guarded loop returns with its ready epoch
/// still published and a sole notice queued. Nothing polls that queue any
/// more, whatever teardown follows, so the notice returns to the siblings
/// and a later nomination cannot rest there either.
#[tokio::test]
async fn request_sole_notice_leaves_a_writer_whose_loop_ended() {
    let (_context, shared, mut writers, instances, _guards) = last_winner_alone_is_told().await;
    let nominee = shared.lock().prepared.registrations[0].clone();
    let reoffers = sole_reoffers_on_this_thread();
    {
        let (sender, receivers) = &mut writers[0];
        let suspension = receivers.writer_suspension();
        // The loop ends without touching its queue or its epoch.
        suspension.guard(Box::pin(async {})).await;
        assert!(nominee.is_writer_ready(), "the epoch is still published");
        assert_eq!(sender.prepared_marks().enrolled_for_test(), (0, 0));
    }
    assert!(!nominee.sole_notice_pending());
    assert_eq!(sole_reoffers_on_this_thread(), reoffers + 1);

    nominee.notify_sole();
    assert!(
        !nominee.sole_notice_pending(),
        "no loop is left to answer alone"
    );
    assert_eq!(sole_reoffers_on_this_thread(), reoffers + 2);
    assert_eq!(writers[0].0.prepared_marks().enrolled_for_test(), (0, 0));

    // Both releases coalesced into each sibling's one outstanding notice.
    siblings_commit_the_quiet_source(&shared, &mut writers[1..], &instances[1..]);
}

/// The same at cancellation, for the watch. The watcher's loop is parked in
/// its own receive, where a watch may rest, and its session then drops it.
/// Its recovery timer is no longer polled, so the watch moves to a sibling.
#[tokio::test]
async fn request_recovery_watch_leaves_a_writer_whose_loop_was_cancelled() {
    let (_context, shared, mut writers, instances, _guards) = last_winner_alone_watches().await;
    let reoffers = sole_reoffers_on_this_thread();
    let (cancelled, siblings) = writers.split_at_mut(1);
    {
        let (sender, receivers) = &mut cancelled[0];
        let suspension = receivers.writer_suspension();
        let mut parked = std::pin::pin!(suspension.guard(Box::pin(async {
            receivers
                .writer_ready_boundary(instances[0].path_instance_id)
                .unwrap();
            recv_reliable_path_command(receivers).await
        })));
        assert!(futures::poll!(&mut parked).is_pending());
        assert_eq!(sender.prepared_marks().enrolled_for_test(), (0, 1));
        assert_eq!(sole_reoffers_on_this_thread(), reoffers);
    }
    assert_eq!(sole_reoffers_on_this_thread(), reoffers + 1);
    assert_eq!(recovery_watch(&shared).0, [] as [usize; 0]);
    assert_eq!(cancelled[0].0.prepared_marks().enrolled_for_test(), (0, 0));

    assert_eq!(
        first_sibling_takes_the_watch(&shared, siblings, &instances[1..]),
        1
    );
    let served = notice_at_recovery_deadline(&mut siblings[0].1).await;
    let ran = run_notice(&mut siblings[0].1, instances[1], served);
    assert!(matches!(ran, Ran::Parked | Ran::RecoveryQueued), "{ran:?}");
    assert_eq!(recovery_watch(&shared), (vec![1], Some(1)));
    assert_eq!(sole_reoffers_on_this_thread(), reoffers + 1);
}

/// Rule S1 on real threads: one thread arms the mark while the writer's own
/// thread ends its turn. Whatever the interleaving, the siblings are told
/// exactly once and no mark is left on a writer outside its ready epoch.
#[tokio::test]
async fn request_sole_notice_arming_races_the_end_of_a_turn_on_real_threads() {
    const ROUNDS: usize = 400;
    let (_context, shared, mut writers, instances, _guards) = last_winner_alone_is_told().await;
    let nominee = shared.lock().prepared.registrations[0].clone();
    let instance = instances[0].path_instance_id;
    // Start from a clean slate: no mark, no notice of the nominee queued.
    writers[0].1.withdraw_writer_ready();
    drop(next_notice(&mut writers[0].1));
    let (racing, _siblings) = writers.split_at_mut(1);
    let (sender, receivers) = &mut racing[0];

    for round in 0..ROUNDS {
        receivers.writer_ready_boundary(instance).unwrap();
        let before = nominee.reoffers_for_test();
        let start = std::sync::Barrier::new(2);
        std::thread::scope(|scope| {
            scope.spawn(|| {
                start.wait();
                nominee.notify_sole();
            });
            start.wait();
            // Stagger the two sides differently from round to round.
            for _ in 0..round % 7 {
                std::hint::spin_loop();
            }
            receivers.withdraw_writer_ready();
        });
        assert!(
            !nominee.sole_notice_pending(),
            "round {round}: the writer left its epoch, so the mark cannot stay"
        );
        assert_eq!(
            nominee.reoffers_for_test(),
            before + 1,
            "round {round}: exactly one side tells the siblings"
        );
        assert_eq!(sender.prepared_marks().enrolled_for_test(), (0, 0));
        drop(next_notice(receivers).expect("the nominee's own notice was queued"));
        assert!(next_notice(receivers).is_none());
    }
}

/// The direct path stays one wake. Twelve registrations, the scheduler keeps
/// choosing the last winner (its eleven siblings are backups): a small write
/// and a partial acknowledgement each tell exactly one writer, the final
/// acknowledgement tells nobody, and nothing is ever re-offered.
#[tokio::test]
async fn request_steady_state_tells_one_of_twelve_writers_per_write_and_per_ack() {
    let (context, shared, mut writers, instances, _guards) = steady_state(12).await;
    assert_eq!(shared.lock().prepared.registrations.len(), 12);
    for instance in &instances[1..] {
        assert!(context.update_relay_path_usage_for_test(
            *instance,
            1,
            crate::protocol::PathUsage::Backup
        ));
    }
    let reoffers = sole_reoffers_on_this_thread();
    let mut published = notices_published_on_this_thread();
    let mut offset = SOURCE_BYTES as u64;

    for round in 0..4 {
        if round > 0 {
            let mut state = shared.lock();
            state
                .sender_queue
                .push_data(Bytes::from(vec![0x40 + round; SOURCE_BYTES]));
            publish(&shared, &context, &mut state);
            drop(state);
            assert_eq!(
                notices_published_on_this_thread(),
                published + 1,
                "one small write tells one writer"
            );
            published += 1;
        }
        // The write: one claim, then the same notice parks on the deadline.
        let ran = run_queued(&mut writers[0].1, instances[0]);
        assert!(
            matches!(ran[..], [Ran::Claimed { .. }, Ran::Parked]),
            "round {round}: {ran:?}"
        );
        assert_eq!(recovery_watch(&shared), (vec![0], Some(0)));
        assert_eq!(writers[0].0.prepared_marks().enrolled_for_test(), (0, 1));

        // A partial acknowledgement: the watcher alone is told.
        acknowledge(&shared, &context, offset, offset + 512);
        assert_eq!(
            notices_published_on_this_thread(),
            published + 1,
            "one quiet acknowledgement tells one writer"
        );
        published += 1;
        assert_eq!(run_queued(&mut writers[0].1, instances[0]), [Ran::Parked]);
        assert_eq!(recovery_watch(&shared), (vec![0], Some(0)));

        // The final acknowledgement: nothing is retained and nobody is told.
        acknowledge(&shared, &context, offset + 512, offset + 1024);
        assert_eq!(notices_published_on_this_thread(), published);
        assert_eq!(run_queued(&mut writers[0].1, instances[0]), [Ran::Empty]);
        assert_eq!(recovery_watch(&shared).0, [] as [usize; 0]);
        offset += SOURCE_BYTES as u64;

        for (sender, receivers) in &mut writers {
            assert!(next_notice(receivers).is_none(), "round {round}");
            assert_eq!(sender.prepared_marks().enrolled_for_test(), (0, 0));
        }
        assert_eq!(sole_reoffers_on_this_thread(), reoffers, "round {round}");
    }
    assert_eq!(shared.lock().send_stream.next_offset(), offset);
}

/// Twelve identical ready writers: the scheduler rotates, so the last winner
/// is never the next choice. A small write then costs the nomination and its
/// one forward, never a third notice and never a re-offer.
#[tokio::test]
async fn request_rotating_selection_costs_one_forward_per_write_among_twelve_writers() {
    let (context, shared, mut writers, instances, _guards) = steady_state(12).await;
    let reoffers = sole_reoffers_on_this_thread();
    // The fixture's queued quantum was published before this count starts.
    let mut published = notices_published_on_this_thread() - 1;
    let mut offset = SOURCE_BYTES as u64;
    let mut winners = Vec::new();

    for round in 0..13 {
        if round > 0 {
            let mut state = shared.lock();
            state
                .sender_queue
                .push_data(Bytes::from(vec![0x40 + round; SOURCE_BYTES]));
            publish(&shared, &context, &mut state);
        }
        for _ in 0..3 {
            for (index, (_, receivers)) in writers.iter_mut().enumerate() {
                for ran in run_queued(receivers, instances[index]) {
                    if matches!(ran, Ran::Claimed { .. }) {
                        winners.push(index);
                    }
                }
            }
        }
        assert_eq!(winners.len(), round as usize + 1, "one writer commits");
        assert_eq!(
            notices_published_on_this_thread(),
            published + 2,
            "round {round}: the nomination and one forward"
        );
        published += 2;
        let (holders, recorded) = recovery_watch(&shared);
        assert_eq!(holders.len(), 1, "round {round}: one writer watches");
        assert_eq!(recorded, Some(holders[0]));

        // The peer acknowledges the quantum; the watcher finds nothing left.
        acknowledge(&shared, &context, offset, offset + SOURCE_BYTES as u64);
        assert_eq!(notices_published_on_this_thread(), published);
        for _ in 0..2 {
            for (index, (_, receivers)) in writers.iter_mut().enumerate() {
                for ran in run_queued(receivers, instances[index]) {
                    assert_eq!(ran, Ran::Empty, "round {round}");
                }
            }
        }
        offset += SOURCE_BYTES as u64;
        for (sender, _) in &writers {
            assert_eq!(sender.prepared_marks().enrolled_for_test(), (0, 0));
        }
        assert_eq!(sole_reoffers_on_this_thread(), reoffers, "round {round}");
    }
    let distinct: std::collections::BTreeSet<_> = winners.iter().copied().collect();
    assert!(distinct.len() > 1, "the selection moved: {winners:?}");
    assert_eq!(shared.lock().send_stream.next_offset(), offset);
}

/// Waits in real time until this writer's parked notice comes back. Nothing
/// is published meanwhile, so only the recovery deadline its wait carries can
/// return it.
async fn notice_at_recovery_deadline(
    receivers: &mut ReliablePathCommandReceivers,
) -> PreparedOriginalWork {
    let started = std::time::Instant::now();
    loop {
        if let Some(notice) = next_notice(receivers) {
            return notice;
        }
        assert!(
            started.elapsed() < std::time::Duration::from_secs(10),
            "the recorded watcher serves the recovery deadline"
        );
        tokio::time::sleep(std::time::Duration::from_millis(5)).await;
    }
}

/// Each of these writers holds exactly one notice. The first to look becomes
/// the recorded watcher of the retained quantum; the next finds it watching.
fn first_sibling_takes_the_watch(
    shared: &SharedRequestProduct,
    siblings: &mut [(ReliablePathCommandSender, ReliablePathCommandReceivers)],
    instances: &[RelayPathInstance],
) -> usize {
    let mut told = Vec::new();
    for (_, receivers) in siblings.iter_mut() {
        told.push(next_notice(receivers).expect("every sibling is told"));
        assert!(next_notice(receivers).is_none(), "one notice per sibling");
    }
    let mut ran = Vec::new();
    for ((notice, (_, receivers)), instance) in
        told.into_iter().zip(siblings.iter_mut()).zip(instances)
    {
        ran.push(run_notice(receivers, *instance, notice));
    }
    assert_eq!(ran[0], Ran::Parked, "{ran:?}");
    assert!(ran[1..].iter().all(|ran| *ran == Ran::Empty), "{ran:?}");
    let (holders, recorded) = recovery_watch(shared);
    assert_eq!(holders.len(), 1, "one writer watches the retained quantum");
    assert_eq!(recorded, Some(holders[0]));
    assert_eq!(siblings[0].0.prepared_marks().enrolled_for_test(), (0, 1));
    holders[0]
}

/// Rule P for the watch. The watcher's writer suspends in unrelated work
/// while the source is quiet. Its task no longer polls the recovery timer,
/// so the watch returns to the siblings: one becomes the recorded watcher
/// and its notice comes back at the recovery deadline.
#[tokio::test]
async fn request_recovery_watch_leaves_a_writer_suspended_in_unrelated_work() {
    let (_context, shared, mut writers, instances, _guards) = last_winner_alone_watches().await;
    let watcher = shared.lock().prepared.registrations[0].clone();
    let reoffers = sole_reoffers_on_this_thread();
    let (suspended, siblings) = writers.split_at_mut(1);
    let (sender, receivers) = &mut suspended[0];

    // The production loops run under this guard. Other work ends the ready
    // epoch first and then waits on a socket that does not drain.
    let socket = tokio::sync::Notify::new();
    let suspension = receivers.writer_suspension();
    let mut unrelated = std::pin::pin!(suspension.guard(Box::pin(async {
        receivers.withdraw_writer_ready();
        socket.notified().await;
    })));
    assert!(futures::poll!(&mut unrelated).is_pending());
    assert!(!watcher.holds_recovery_watch());
    assert_eq!(sole_reoffers_on_this_thread(), reoffers + 1);
    assert_eq!(sender.prepared_marks().enrolled_for_test(), (0, 0));

    assert_eq!(
        first_sibling_takes_the_watch(&shared, siblings, &instances[1..]),
        1
    );
    // Still suspended: polling the same wait again hands off nothing more.
    assert!(futures::poll!(&mut unrelated).is_pending());
    assert_eq!(sole_reoffers_on_this_thread(), reoffers + 1);
    assert!(next_notice(&mut siblings[1].1).is_none());

    // The sibling serves the deadline the suspended writer cannot poll.
    let served = notice_at_recovery_deadline(&mut siblings[0].1).await;
    let ran = run_notice(&mut siblings[0].1, instances[1], served);
    assert!(matches!(ran, Ran::Parked | Ran::RecoveryQueued), "{ran:?}");
    assert_eq!(recovery_watch(&shared), (vec![1], Some(1)));
    assert_eq!(sole_reoffers_on_this_thread(), reoffers + 1);
}

/// Rule W. Synchronous unrelated work costs the watcher turns, not its task:
/// nothing is queued for a turn and the timer is still polled. No hand-off,
/// and the watcher serves its own deadline.
#[tokio::test]
async fn request_recovery_watch_stays_through_synchronous_unrelated_work() {
    let (_context, shared, mut writers, instances, _guards) = last_winner_alone_watches().await;
    let reoffers = sole_reoffers_on_this_thread();
    let published = notices_published_on_this_thread();
    // One stretch of a loop that goes on: the handle outlives it.
    let suspension = writers[0].1.writer_suspension();
    {
        let (sender, receivers) = &mut writers[0];
        let mut run = std::pin::pin!(suspension.guard_stretch(Box::pin(async {
            for _ in 0..4 {
                // Other lanes' commands and inbound routing, never awaiting.
                receivers.withdraw_writer_ready();
            }
            // Back at the idle boundary, waiting for the next command.
            receivers
                .writer_ready_boundary(instances[0].path_instance_id)
                .unwrap();
            recv_reliable_path_command(receivers).await
        })));
        assert!(futures::poll!(&mut run).is_pending());
        assert_eq!(sender.prepared_marks().enrolled_for_test(), (0, 1));
    }
    assert_eq!(sole_reoffers_on_this_thread(), reoffers);
    assert_eq!(notices_published_on_this_thread(), published);
    assert_eq!(recovery_watch(&shared), (vec![0], Some(0)));
    for (_, receivers) in &mut writers[1..] {
        assert!(next_notice(receivers).is_none(), "nobody else is told");
    }

    let served = notice_at_recovery_deadline(&mut writers[0].1).await;
    let ran = run_notice(&mut writers[0].1, instances[0], served);
    assert!(matches!(ran, Ran::Parked | Ran::RecoveryQueued), "{ran:?}");
    assert_eq!(recovery_watch(&shared), (vec![0], Some(0)));
    assert_eq!(sole_reoffers_on_this_thread(), reoffers);
    for (_, receivers) in &mut writers[1..] {
        assert!(next_notice(receivers).is_none(), "nobody else is told");
    }
}

/// Rule P, own write. The nominated writer commits the quantum, which leaves
/// the stream quiet, and its write suspends before the requeued notice could
/// take the watch. Until that write returns nobody else would watch, so the
/// suspension hands the watch to the siblings.
#[tokio::test]
async fn request_recovery_watch_leaves_a_committing_writer_whose_write_suspends() {
    let (_context, shared, mut writers, instances, _guards) = last_winner_alone_is_told().await;
    let committer = shared.lock().prepared.registrations[0].clone();
    let reoffers = sole_reoffers_on_this_thread();
    // Only the nominated writer is ready, so its claim is also the selection.
    for (_, receivers) in &mut writers[1..] {
        receivers.withdraw_writer_ready();
    }
    let (committing, siblings) = writers.split_at_mut(1);
    {
        let (sender, receivers) = &mut committing[0];
        let notice = next_notice(receivers).expect("the last winner is told");
        let socket = tokio::sync::Notify::new();
        let suspension = receivers.writer_suspension();
        let mut write = std::pin::pin!(suspension.guard(Box::pin(async {
            let ran = run_notice(receivers, instances[0], notice);
            // The claimed frame now waits on a socket that does not drain.
            socket.notified().await;
            ran
        })));
        assert!(futures::poll!(&mut write).is_pending());
        assert_eq!(shared.lock().sender_queue.data_bytes(), 0);
        assert!(!committer.sole_notice_pending());
        assert!(!committer.holds_recovery_watch());
        assert_eq!(sole_reoffers_on_this_thread(), reoffers + 1);
        assert_eq!(sender.prepared_marks().enrolled_for_test(), (0, 0));

        assert_eq!(
            first_sibling_takes_the_watch(&shared, siblings, &instances[1..]),
            1
        );

        // The write returns; nothing more is handed off.
        socket.notify_one();
        let std::task::Poll::Ready(ran) = futures::poll!(&mut write) else {
            panic!("the socket drained");
        };
        assert!(
            matches!(
                ran,
                Ran::Claimed {
                    backlogged: false,
                    ..
                }
            ),
            "{ran:?}"
        );
    }
    // The committer's requeued notice finds a sibling watching.
    assert_eq!(run_queued(&mut committing[0].1, instances[0]), [Ran::Empty]);
    assert_eq!(recovery_watch(&shared), (vec![1], Some(1)));
    assert_eq!(sole_reoffers_on_this_thread(), reoffers + 1);
    assert!(next_notice(&mut siblings[1].1).is_none());
}

/// Membership change while a sole notice is queued: the nominated path leaves
/// the stream. The membership publication is the hand-off; it tells every
/// remaining writer.
#[tokio::test]
async fn request_sole_notice_of_a_removed_path_reaches_the_remaining_writers() {
    let (context, shared, mut writers, instances, _guards) = last_winner_alone_is_told().await;
    let reoffers = sole_reoffers_on_this_thread();
    assert_eq!(writers[0].0.prepared_marks().enrolled_for_test(), (1, 0));
    {
        let mut state = shared.lock();
        drop(state.remotes.remove_path_instance(instances[0]));
        publish(&shared, &context, &mut state);
    }
    assert_eq!(shared.lock().prepared.registrations.len(), 2);
    assert_eq!(writers[0].0.prepared_marks().enrolled_for_test(), (0, 0));
    assert_eq!(
        sole_reoffers_on_this_thread(),
        reoffers,
        "the publication itself told the remaining writers"
    );

    siblings_commit_the_quiet_source(&shared, &mut writers[1..], &instances[1..]);
    // The removed path's queued notice names no registration any more.
    assert_eq!(run_queued(&mut writers[0].1, instances[0]), [Ran::Empty]);
    assert_eq!(sole_reoffers_on_this_thread(), reoffers);
}

/// Proof expiry while a sole notice is queued: whatever the nominated
/// writer's claim decides for a path without a valid proof, the source is
/// committed exactly once with no further publication.
#[tokio::test]
async fn request_sole_notice_whose_path_proof_expired_is_still_committed_once() {
    let (context, shared, mut writers, instances, _guards) = last_winner_alone_is_told().await;
    let published = notices_published_on_this_thread();
    context.health().lock().expect("path health").tcp[0].invalidate_path_proofs();

    let mut claims = Vec::new();
    for _ in 0..3 {
        for (index, (_, receivers)) in writers.iter_mut().enumerate() {
            for ran in run_queued(receivers, instances[index]) {
                if matches!(ran, Ran::Claimed { .. }) {
                    claims.push(index);
                }
            }
        }
    }
    assert_eq!(claims.len(), 1, "{claims:?}");
    let state = shared.lock();
    let queued = state.sender_queue.data_bytes();
    let committed = state.send_stream.next_offset();
    drop(state);
    assert_eq!(queued, 0);
    assert_eq!(committed, 2 * SOURCE_BYTES as u64);
    assert_eq!(sole_notices(&shared), [] as [usize; 0]);
    let (holders, recorded) = recovery_watch(&shared);
    assert_eq!(holders.len(), 1);
    assert_eq!(recorded, Some(holders[0]));
    assert!(
        notices_published_on_this_thread() - published <= 1 + 2,
        "one forward or one re-offer"
    );
    for (_, receivers) in &mut writers {
        assert!(next_notice(receivers).is_none(), "nothing is left polling");
    }
}

/// Membership change while the watch is pending: the watcher's path leaves
/// the stream. Its registration goes with it, and the membership publication
/// tells every remaining writer. Without a last winner there is no single
/// watcher: each of them parks on its own wait.
#[tokio::test]
async fn request_recovery_watch_of_a_removed_path_returns_to_every_remaining_writer() {
    let (context, shared, mut writers, instances, _guards) = last_winner_alone_watches().await;
    let reoffers = sole_reoffers_on_this_thread();
    {
        let mut state = shared.lock();
        drop(state.remotes.remove_path_instance(instances[0]));
        publish(&shared, &context, &mut state);
    }
    assert_eq!(writers[0].0.prepared_marks().enrolled_for_test(), (0, 0));
    assert_eq!(recovery_watch(&shared), (Vec::new(), None));

    for ((_, receivers), instance) in writers[1..].iter_mut().zip(&instances[1..]) {
        let notice = next_notice(receivers).expect("every remaining writer is told");
        assert!(next_notice(receivers).is_none(), "one notice per writer");
        assert_eq!(run_notice(receivers, *instance, notice), Ran::Parked);
    }
    assert_eq!(recovery_watch(&shared), (Vec::new(), None));
    // The removed path's parked notice was cancelled with its registration.
    assert!(next_notice(&mut writers[0].1).is_none());
    assert_eq!(sole_reoffers_on_this_thread(), reoffers);
    for (sender, _) in &writers {
        assert_eq!(sender.prepared_marks().enrolled_for_test(), (0, 0));
    }
}

/// Cancellation while the watch is pending: the watcher's writer retires.
#[tokio::test]
async fn request_recovery_watch_of_a_retired_writer_moves_to_a_sibling() {
    let (_context, shared, mut writers, instances, _guards) = last_winner_alone_watches().await;
    let reoffers = sole_reoffers_on_this_thread();

    let (_retired_sender, retired) = writers.remove(0);
    drop(retired);
    assert_eq!(
        sole_reoffers_on_this_thread(),
        reoffers + 1,
        "one hand-off for the retired watcher"
    );
    assert_eq!(recovery_watch(&shared).0, [] as [usize; 0]);

    assert_eq!(
        first_sibling_takes_the_watch(&shared, &mut writers, &instances[1..]),
        1
    );
    assert_eq!(sole_reoffers_on_this_thread(), reoffers + 1);
}

/// Replacement while the watch is pending: the watcher's carrier reconnected
/// and its writer publishes a ready epoch for the new incarnation.
#[tokio::test]
async fn request_recovery_watch_for_a_replaced_incarnation_moves_to_a_sibling() {
    let (_context, shared, mut writers, instances, _guards) = last_winner_alone_watches().await;
    let reoffers = sole_reoffers_on_this_thread();

    let replacement = crate::model::path::next_carrier_path_instance_id();
    assert_ne!(replacement, instances[0].path_instance_id);
    writers[0].1.writer_ready_boundary(replacement).unwrap();
    assert_eq!(sole_reoffers_on_this_thread(), reoffers + 1);
    assert_eq!(recovery_watch(&shared).0, [] as [usize; 0]);
    assert_eq!(writers[0].0.prepared_marks().enrolled_for_test(), (0, 0));

    assert_eq!(
        first_sibling_takes_the_watch(&shared, &mut writers[1..], &instances[1..]),
        1
    );
    assert_eq!(sole_reoffers_on_this_thread(), reoffers + 1);
}

/// Proof expiry while the watch is pending: the watch is not orphaned. One
/// registration answers for it, the Product records that one, and its notice
/// comes back at the recovery deadline.
#[tokio::test]
async fn request_recovery_watch_is_still_served_after_proof_expiry() {
    let (context, shared, mut writers, instances, _guards) = last_winner_alone_watches().await;
    context.health().lock().expect("path health").tcp[0].invalidate_path_proofs();
    for _ in 0..2 {
        for (index, (_, receivers)) in writers.iter_mut().enumerate() {
            for ran in run_queued(receivers, instances[index]) {
                assert!(matches!(ran, Ran::Parked | Ran::Empty), "{ran:?}");
            }
        }
    }
    let (holders, recorded) = recovery_watch(&shared);
    assert_eq!(holders.len(), 1);
    assert_eq!(recorded, Some(holders[0]));
    let holder = holders[0];

    let served = notice_at_recovery_deadline(&mut writers[holder].1).await;
    let ran = run_notice(&mut writers[holder].1, instances[holder], served);
    assert!(matches!(ran, Ran::Parked | Ran::RecoveryQueued), "{ran:?}");
    let (holders, recorded) = recovery_watch(&shared);
    assert_eq!(holders.len(), 1);
    assert_eq!(recorded, Some(holders[0]));
}

/// Releases race claims on real threads. Every writer runs as a task of a
/// multi-threaded runtime under the production suspension guard, loses turns
/// and suspends at arbitrary points while the producer publishes. Every
/// published byte is committed exactly once.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn request_source_is_committed_exactly_once_while_releases_race_claims() {
    use crate::runtime::path::prepared::test_support::{Commits, run_racing_writer};
    const CHUNKS: usize = 40;
    const CHUNK: usize = 512;
    let (context, shared, writers, instances, _guards) = last_winner_alone_is_told().await;
    let registrations: Vec<_> = shared.lock().prepared.registrations.to_vec();
    let commits = Commits::default();
    // The fixture's queued quantum starts at this stream offset.
    let start = SOURCE_BYTES;
    let mut expected = vec![0x6a; SOURCE_BYTES];
    let mut senders = Vec::new();
    let mut tasks = Vec::new();
    for (index, ((sender, receivers), instance)) in writers.into_iter().zip(&instances).enumerate()
    {
        senders.push(sender);
        tasks.push(tokio::spawn(run_racing_writer(
            receivers,
            instance.path_instance_id,
            commits.clone(),
            0x9e37_79b9_7f4a_7c15 ^ index as u64,
        )));
    }

    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(60);
    for chunk in 0..CHUNKS {
        {
            let mut state = shared.lock();
            let fill = 0x80 | chunk as u8;
            state.sender_queue.push_data(Bytes::from(vec![fill; CHUNK]));
            expected.extend(std::iter::repeat_n(fill, CHUNK));
            publish(&shared, &context, &mut state);
        }
        if chunk % 4 != 3 {
            // Mostly one small quantum at a time: the targeted wake.
            while shared.lock().sender_queue.data_bytes() != 0 {
                assert!(
                    std::time::Instant::now() < deadline,
                    "published source is claimed without a later publication"
                );
                tokio::task::yield_now().await;
            }
        }
    }
    let end = (start + expected.len()) as u64;
    while shared.lock().send_stream.next_offset() != end {
        assert!(std::time::Instant::now() < deadline, "the source drains");
        tokio::task::yield_now().await;
    }
    for task in &tasks {
        task.abort();
    }
    for task in tasks {
        if let Err(error) = task.await {
            assert!(error.is_cancelled(), "a writer task failed: {error}");
        }
    }

    let mut commits = commits.lock().unwrap().clone();
    commits.sort_by_key(|(offset, _)| *offset);
    let mut next = start as u64;
    for (offset, payload) in &commits {
        assert_eq!(*offset, next, "every byte is committed exactly once");
        let from = *offset as usize - start;
        assert_eq!(payload[..], expected[from..from + payload.len()]);
        next += payload.len() as u64;
    }
    assert_eq!(next, end, "bytes committed equal bytes published");
    let state = shared.lock();
    let queued = state.sender_queue.data_bytes();
    let committed = state.send_stream.next_offset();
    drop(state);
    assert_eq!(queued, 0);
    assert_eq!(committed, end);
    let released: usize = registrations
        .iter()
        .map(|registration| registration.reoffers_for_test())
        .sum();
    assert!(released > 0, "the run exercised releases against claims");
    drop(senders);
}

#[tokio::test]
async fn request_quiet_notice_turn_loss_keeps_one_watch_and_releases_only_once() {
    let (context, shared, mut writers, instances, _guards) = last_winner_alone_watches().await;
    acknowledge(
        &shared,
        &context,
        SOURCE_BYTES as u64,
        SOURCE_BYTES as u64 + 512,
    );
    let reoffers = sole_reoffers_on_this_thread();
    assert_eq!(writers[0].0.prepared_marks().enrolled_for_test(), (1, 1));
    writers[0].1.withdraw_writer_ready();
    assert_eq!(writers[0].0.prepared_marks().enrolled_for_test(), (0, 1));
    assert!(sole_notices(&shared).is_empty());
    assert_eq!(recovery_watch(&shared), (vec![0], Some(0)));
    assert_eq!(sole_reoffers_on_this_thread(), reoffers + 1);
    // Taking the same turn again has no effect. A sibling now owns recovery.
    writers[0].1.withdraw_writer_ready();
    assert_eq!(sole_reoffers_on_this_thread(), reoffers + 1);
    let work = next_notice(&mut writers[1].1).expect("quiet reoffer to ready peer");
    assert_eq!(
        run_notice(&mut writers[1].1, instances[1], work),
        Ran::Parked
    );
    assert_eq!(writers[0].0.prepared_marks().enrolled_for_test(), (0, 0));
    assert_eq!(writers[1].0.prepared_marks().enrolled_for_test(), (0, 1));
    assert_eq!(recovery_watch(&shared), (vec![1], Some(1)));
    assert_eq!(shared.lock().send_stream.reinjection_bytes(), 512);
}
