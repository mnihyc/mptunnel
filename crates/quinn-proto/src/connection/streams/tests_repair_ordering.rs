//! Native ordering capability proofs, not an MPP repair-channel implementation.

use super::*;
use crate::{connection::State as ConnState, connection::Streams, SendStream, WriteError};

const WINDOW: u32 = 1024 * 1024;
const BULK: usize = 512 * 1024;

fn fixture() -> (StreamsState, StreamId, StreamId) {
    let mut state = StreamsState::new(
        Side::Server,
        2u32.into(),
        2u32.into(),
        u64::from(WINDOW),
        WINDOW.into(),
        WINDOW.into(),
    );
    state.set_params(&TransportParameters {
        initial_max_streams_bidi: 2u32.into(),
        initial_max_data: (WINDOW * 4).into(),
        initial_max_stream_data_bidi_remote: (WINDOW * 4).into(),
        ..TransportParameters::default()
    });
    let mut streams = Streams {
        state: &mut state,
        conn_state: &ConnState::Established,
    };
    let bulk = streams.open(Dir::Bi).unwrap();
    let repair = streams.open(Dir::Bi).unwrap();
    (state, bulk, repair)
}

fn write(
    state: &mut StreamsState,
    id: StreamId,
    priority: i32,
    data: &[u8],
) -> Result<usize, WriteError> {
    let mut pending = Retransmits::default();
    let mut stream = SendStream {
        id,
        state,
        pending: &mut pending,
        conn_state: &ConnState::Established,
    };
    stream.set_priority(priority).unwrap();
    stream.write(data)
}

#[test]
fn repair_ordering_same_stream_priority_cannot_overtake_unsent_bulk() {
    let (mut state, bulk, _) = fixture();
    assert_eq!(write(&mut state, bulk, 0, &vec![1; BULK]), Ok(BULK));
    assert_eq!(write(&mut state, bulk, 1, b"repair"), Ok(6));
    let mut packet = Vec::new();
    let frames = state.write_stream_frames(&mut packet, 1200, true);
    assert_eq!(frames[0].id, bulk);
    assert_eq!(frames[0].offsets.start, 0);
    assert!(frames[0].offsets.end < BULK as u64);
    assert_eq!(
        state.send[&bulk].as_ref().unwrap().pending.offset(),
        BULK as u64 + 6
    );
}

#[test]
fn repair_ordering_independent_priority_serves_before_unsent_bulk() {
    let (mut state, bulk, repair) = fixture();
    assert_eq!(write(&mut state, bulk, 0, &vec![1; BULK]), Ok(BULK));
    assert_eq!(write(&mut state, repair, 1, b"repair"), Ok(6));
    let mut packet = Vec::new();
    let frames = state.write_stream_frames(&mut packet, 1200, true);
    assert_eq!(frames[0].id, repair);
    assert_eq!(frames[0].offsets, 0..6);
    assert!(frames.iter().skip(1).any(|frame| frame.id == bulk));
    assert!(state.send[&bulk].as_ref().unwrap().is_pending());
}

#[test]
fn repair_ordering_independent_stream_does_not_mint_send_credit() {
    let (mut state, bulk, repair) = fixture();
    assert_eq!(
        write(&mut state, bulk, 0, &vec![1; WINDOW as usize]),
        Ok(WINDOW as usize)
    );
    assert_eq!(
        write(&mut state, repair, 1, b"repair"),
        Err(WriteError::Blocked)
    );
    let mut packet = Vec::new();
    let frames = state.write_stream_frames(&mut packet, 1200, true);
    let first = frames.into_iter().next().unwrap();
    assert_eq!(first.id, bulk);
    state.received_ack_of(first);
    assert_eq!(write(&mut state, repair, 1, b"repair"), Ok(6));
    packet.clear();
    assert_eq!(
        state.write_stream_frames(&mut packet, 1200, true)[0].id,
        repair
    );
}

#[test]
fn connection_blocked_wakes_higher_priority_stream_before_bulk() {
    let mut state = StreamsState::new(
        Side::Server,
        4u32.into(),
        4u32.into(),
        u64::from(WINDOW),
        WINDOW.into(),
        WINDOW.into(),
    );
    state.set_params(&TransportParameters {
        initial_max_streams_bidi: 4u32.into(),
        initial_max_data: (WINDOW * 4).into(),
        initial_max_stream_data_bidi_remote: (WINDOW * 4).into(),
        ..TransportParameters::default()
    });
    let mut streams = Streams {
        state: &mut state,
        conn_state: &ConnState::Established,
    };
    let bulk_a = streams.open(Dir::Bi).unwrap();
    let priority_stream = streams.open(Dir::Bi).unwrap();
    let bulk_b = streams.open(Dir::Bi).unwrap();

    // Fill the entire send_window with bulk_a, then block priority_stream
    // followed by bulk_b (so bulk_b sits at the tail of connection_blocked).
    assert_eq!(
        write(&mut state, bulk_a, 0, &vec![1; WINDOW as usize]),
        Ok(WINDOW as usize)
    );
    assert_eq!(
        write(&mut state, priority_stream, 1, b"latency"),
        Err(WriteError::Blocked)
    );
    assert_eq!(
        write(&mut state, bulk_b, 0, b"bulk"),
        Err(WriteError::Blocked)
    );

    let mut packet = Vec::new();
    let first = state
        .write_stream_frames(&mut packet, 1200, true)
        .into_iter()
        .next()
        .unwrap();
    state.received_ack_of(first);

    assert_eq!(
        state.poll(),
        Some(StreamEvent::Writable {
            id: priority_stream
        }),
        "priority > 0 stream must wake before bulk streams when send_window opens"
    );
    assert_eq!(
        state.poll(),
        Some(StreamEvent::Writable { id: bulk_b }),
        "blocked bulk streams still wake after higher-priority streams"
    );
}

/// A connection whose send window one filler stream has used up, with `streams` more streams
/// that will block on their first write.
fn congested(streams: u32) -> (StreamsState, Vec<StreamId>) {
    let max = streams + 1;
    let mut state = StreamsState::new(
        Side::Server,
        max.into(),
        max.into(),
        u64::from(WINDOW),
        WINDOW.into(),
        WINDOW.into(),
    );
    state.set_params(&TransportParameters {
        initial_max_streams_bidi: max.into(),
        initial_max_data: (WINDOW * 4).into(),
        initial_max_stream_data_bidi_remote: (WINDOW * 4).into(),
        ..TransportParameters::default()
    });
    let mut streams_api = Streams {
        state: &mut state,
        conn_state: &ConnState::Established,
    };
    let filler = streams_api.open(Dir::Bi).unwrap();
    let ids = (0..streams)
        .map(|_| streams_api.open(Dir::Bi).unwrap())
        .collect();
    assert_eq!(
        write(&mut state, filler, 0, &vec![1; WINDOW as usize]),
        Ok(WINDOW as usize)
    );
    assert_eq!(state.write_limit(), 0);
    (state, ids)
}

/// Acknowledge one packet's worth of sent data, handing back a little connection credit.
fn open_credit(state: &mut StreamsState) {
    let mut packet = Vec::new();
    let first = state
        .write_stream_frames(&mut packet, 1200, true)
        .into_iter()
        .next()
        .unwrap();
    state.received_ack_of(first);
    assert!(state.write_limit() > 0);
}

fn with_stream<T>(
    state: &mut StreamsState,
    id: StreamId,
    f: impl FnOnce(&mut SendStream<'_>) -> T,
) -> T {
    f(&mut SendStream {
        id,
        state,
        pending: &mut Retransmits::default(),
        conn_state: &ConnState::Established,
    })
}

fn events(state: &mut StreamsState) -> Vec<StreamEvent> {
    std::iter::from_fn(|| state.poll()).collect()
}

/// Drain every event, all of which must report a stream as writable.
fn writable(state: &mut StreamsState) -> Vec<StreamId> {
    events(state)
        .into_iter()
        .map(|event| match event {
            StreamEvent::Writable { id } => id,
            other => panic!("unexpected {other:?}"),
        })
        .collect()
}

/// The queue holds exactly the live streams that are marked as waiting, and nothing else.
fn assert_queue_matches_streams(state: &StreamsState) {
    let waiting = state
        .send
        .values()
        .filter(|stream| {
            stream
                .as_ref()
                .is_some_and(|stream| stream.connection_blocked.is_some())
        })
        .count();
    assert_eq!(state.connection_blocked.len(), waiting);
}

#[test]
fn connection_blocked_wakes_equal_priority_streams_in_blocking_order() {
    let (mut state, ids) = congested(6);
    // Block in an order unrelated to stream IDs, alternating between two priorities.
    let order = [ids[3], ids[0], ids[5], ids[1], ids[4], ids[2]];
    for (i, id) in order.into_iter().enumerate() {
        assert_eq!(
            write(&mut state, id, (i % 2) as i32, b"x"),
            Err(WriteError::Blocked)
        );
    }
    open_credit(&mut state);
    assert_eq!(
        writable(&mut state),
        [order[1], order[3], order[5], order[0], order[2], order[4]],
        "priority 1 in the order it blocked, then priority 0 in the order it blocked"
    );
}

#[test]
fn connection_blocked_follows_priority_changed_while_blocked() {
    let (mut state, ids) = congested(5);
    for id in &ids {
        assert_eq!(write(&mut state, *id, 0, b"x"), Err(WriteError::Blocked));
    }
    // Raised: overtakes the streams that blocked before it.
    with_stream(&mut state, ids[3], |s| s.set_priority(2)).unwrap();
    // Raised, then lowered below everything else: reported last although it blocked first.
    with_stream(&mut state, ids[0], |s| s.set_priority(5)).unwrap();
    with_stream(&mut state, ids[0], |s| s.reprioritize(-1)).unwrap();
    // Raised and restored: back at the place it blocked at, not behind the later streams.
    with_stream(&mut state, ids[1], |s| s.reprioritize(7)).unwrap();
    with_stream(&mut state, ids[1], |s| s.set_priority(0)).unwrap();
    assert_queue_matches_streams(&state);

    open_credit(&mut state);
    assert_eq!(
        writable(&mut state),
        [ids[3], ids[1], ids[2], ids[4], ids[0]]
    );
    assert_queue_matches_streams(&state);
    // With nothing waiting, a priority change has no queue to maintain.
    let ops = state.connection_blocked.ops();
    with_stream(&mut state, ids[2], |s| s.set_priority(9)).unwrap();
    assert_eq!(state.connection_blocked.ops(), ops);
}

#[test]
fn connection_blocked_queue_stays_as_small_as_the_blocked_set() {
    let (mut state, ids) = congested(3);
    for round in 0..1000 {
        for id in &ids {
            // Repeated refusals and priority flips of a stream that is already waiting.
            assert_eq!(
                write(&mut state, *id, round % 3 - 1, b"x"),
                Err(WriteError::Blocked)
            );
            with_stream(&mut state, *id, |s| s.set_priority(round % 5)).unwrap();
            with_stream(&mut state, *id, |s| s.reprioritize(-(round % 7))).unwrap();
        }
        assert_eq!(state.connection_blocked.len(), ids.len());
    }
    // Block, unblock and block again: every cycle empties the queue and refills it.
    for _ in 0..100 {
        open_credit(&mut state);
        let mut woken = writable(&mut state);
        woken.sort();
        assert_eq!(woken, ids);
        assert_eq!(state.connection_blocked.len(), 0);
        let credit = state.write_limit() as usize;
        assert_eq!(write(&mut state, ids[0], 0, &vec![0; credit]), Ok(credit));
        for id in &ids {
            assert_eq!(write(&mut state, *id, 0, b"x"), Err(WriteError::Blocked));
        }
        assert_eq!(state.connection_blocked.len(), ids.len());
    }
    assert_queue_matches_streams(&state);
}

#[test]
fn connection_blocked_queues_a_stream_once_however_it_blocks() {
    // The peer allows 48 bytes on the connection and 16 on each stream, so three streams that
    // each fill their own window also use up the connection's.
    let mut state = StreamsState::new(
        Side::Server,
        3u32.into(),
        3u32.into(),
        u64::from(WINDOW),
        WINDOW.into(),
        WINDOW.into(),
    );
    state.set_params(&TransportParameters {
        initial_max_streams_bidi: 3u32.into(),
        initial_max_data: 48u32.into(),
        initial_max_stream_data_bidi_remote: 16u32.into(),
        ..TransportParameters::default()
    });
    let mut streams = Streams {
        state: &mut state,
        conn_state: &ConnState::Established,
    };
    let ids = [(); 3].map(|()| streams.open(Dir::Bi).unwrap());
    for id in ids {
        assert_eq!(write(&mut state, id, 0, &[0; 16]), Ok(16));
    }
    assert_eq!(state.write_limit(), 0);

    // First a refused write, then stream credit that arrives while the connection is blocked.
    assert_eq!(write(&mut state, ids[0], 0, b"x"), Err(WriteError::Blocked));
    assert_eq!(write(&mut state, ids[0], 0, b"x"), Err(WriteError::Blocked));
    state.received_max_stream_data(ids[0], 32).unwrap();
    // The same two ways in, in the other order.
    state.received_max_stream_data(ids[1], 32).unwrap();
    assert_eq!(write(&mut state, ids[1], 0, b"x"), Err(WriteError::Blocked));
    // Refused for connection credit, but still at its own stream limit when credit returns.
    assert_eq!(write(&mut state, ids[2], 0, b"x"), Err(WriteError::Blocked));
    assert_eq!(state.connection_blocked.len(), 3);
    assert_queue_matches_streams(&state);

    state.received_max_data(96u32.into());
    assert_eq!(writable(&mut state), [ids[0], ids[1]]);
    assert_eq!(state.connection_blocked.len(), 0);
    assert_queue_matches_streams(&state);
}

#[test]
fn connection_blocked_skips_streams_that_stopped_waiting() {
    let (mut state, ids) = congested(6);
    for id in &ids {
        assert_eq!(write(&mut state, *id, 0, b"x"), Err(WriteError::Blocked));
    }
    // Reset locally, the peer has not acknowledged it: still a stream, no longer writable.
    with_stream(&mut state, ids[0], |s| s.reset(0u32.into())).unwrap();
    // Finished: nothing more can be written to it.
    with_stream(&mut state, ids[1], |s| s.finish()).unwrap();
    // Reset and acknowledged: the stream is discarded while it is queued.
    with_stream(&mut state, ids[2], |s| s.reset(0u32.into())).unwrap();
    state.reset_acked(ids[2]);
    assert!(!state.send.contains_key(&ids[2]));
    assert_eq!(state.connection_blocked.len(), 5, "its entry goes with it");
    // Stopped by the peer: still reported, so that its writer finds out.
    state.received_stop_sending(ids[3], 7u32.into());
    assert_queue_matches_streams(&state);

    open_credit(&mut state);
    assert_eq!(
        events(&mut state),
        [
            StreamEvent::Writable { id: ids[3] },
            StreamEvent::Writable { id: ids[4] },
            StreamEvent::Writable { id: ids[5] },
            StreamEvent::Stopped {
                id: ids[3],
                error_code: 7u32.into()
            },
        ]
    );
    assert_eq!(state.connection_blocked.len(), 0);
    assert_queue_matches_streams(&state);
    // Discarding a stream that is no longer queued leaves the queue alone.
    let ops = state.connection_blocked.ops();
    state.reset_acked(ids[0]);
    assert!(!state.send.contains_key(&ids[0]));
    assert_eq!(state.connection_blocked.ops(), ops);
}

#[test]
fn connection_blocked_forgets_a_stream_that_completes_while_blocked() {
    // An eight byte send window: `done` fills it, then waits for more, then finishes instead.
    let mut state = StreamsState::new(
        Side::Server,
        2u32.into(),
        2u32.into(),
        8,
        WINDOW.into(),
        WINDOW.into(),
    );
    state.set_params(&TransportParameters {
        initial_max_streams_bidi: 2u32.into(),
        initial_max_data: WINDOW.into(),
        initial_max_stream_data_bidi_remote: WINDOW.into(),
        ..TransportParameters::default()
    });
    let mut streams = Streams {
        state: &mut state,
        conn_state: &ConnState::Established,
    };
    let done = streams.open(Dir::Bi).unwrap();
    let waiting = streams.open(Dir::Bi).unwrap();
    assert_eq!(write(&mut state, done, 0, &[0; 8]), Ok(8));
    assert_eq!(write(&mut state, done, 0, b"x"), Err(WriteError::Blocked));
    assert_eq!(
        write(&mut state, waiting, 0, b"x"),
        Err(WriteError::Blocked)
    );
    with_stream(&mut state, done, |s| s.finish()).unwrap();

    let mut packet = Vec::new();
    let frames = state.write_stream_frames(&mut packet, 1200, true);
    assert_eq!(frames.len(), 1);
    assert!(frames[0].fin);
    // The acknowledgement both completes `done` and frees the send window.
    state.received_ack_of(frames.into_iter().next().unwrap());
    assert!(!state.send.contains_key(&done));
    assert_eq!(state.connection_blocked.len(), 1, "its entry goes with it");
    assert_queue_matches_streams(&state);
    assert_eq!(
        events(&mut state),
        [
            StreamEvent::Writable { id: waiting },
            StreamEvent::Finished { id: done },
        ]
    );
}

#[test]
fn connection_blocked_reports_each_stream_exactly_once_per_drain() {
    let (mut state, ids) = congested(257);
    let priority = |i: usize| (i % 4) as i32 - 1;
    for (i, id) in ids.iter().enumerate() {
        assert_eq!(
            write(&mut state, *id, priority(i), b"x"),
            Err(WriteError::Blocked)
        );
    }
    assert_eq!(state.poll(), None, "nothing is reported without credit");
    assert_eq!(state.connection_blocked.len(), ids.len());

    open_credit(&mut state);
    let mut expected: Vec<usize> = (0..ids.len()).collect();
    // Stable, so streams of one priority stay in the order they blocked.
    expected.sort_by_key(|&i| std::cmp::Reverse(priority(i)));
    let expected: Vec<StreamId> = expected.into_iter().map(|i| ids[i]).collect();
    assert_eq!(writable(&mut state), expected);
    assert_eq!(writable(&mut state), [], "and none of them a second time");
    assert_eq!(state.connection_blocked.len(), 0);
    assert_queue_matches_streams(&state);
}

#[test]
fn connection_blocked_keeps_unreported_streams_queued_when_credit_runs_out() {
    let (mut state, ids) = congested(3);
    for id in &ids {
        assert_eq!(write(&mut state, *id, 0, b"x"), Err(WriteError::Blocked));
    }
    // A consumer that lets each reported stream write before it asks for the next event, with
    // every stream taking all the credit there is and at once wanting more.
    let serve = |state: &mut StreamsState, priority: i32| {
        open_credit(state);
        let Some(StreamEvent::Writable { id }) = state.poll() else {
            panic!("a stream is waiting and there is credit");
        };
        let credit = state.write_limit() as usize;
        assert_eq!(write(state, id, priority, &vec![0; credit]), Ok(credit));
        assert_eq!(write(state, id, priority, b"x"), Err(WriteError::Blocked));
        assert_eq!(state.poll(), None, "nobody is reported credit that is gone");
        assert_eq!(state.connection_blocked.len(), 3);
        id
    };
    let served: Vec<StreamId> = (0..6).map(|_| serve(&mut state, 0)).collect();
    assert_eq!(
        served,
        [ids[0], ids[1], ids[2], ids[0], ids[1], ids[2]],
        "a stream that blocks again queues behind the ones still waiting"
    );
    // Priority is strict: a higher-priority stream that keeps asking keeps being served.
    with_stream(&mut state, ids[1], |s| s.set_priority(1)).unwrap();
    let served: Vec<StreamId> = (0..3).map(|_| serve(&mut state, 1)).collect();
    assert_eq!(served, [ids[1]; 3]);
}

#[test]
fn connection_blocked_drain_costs_one_queue_operation_per_stream() {
    for n in [64u32, 4096] {
        let (mut state, ids) = congested(n);
        for (i, id) in ids.iter().enumerate() {
            assert_eq!(
                write(&mut state, *id, (i % 2) as i32, b"x"),
                Err(WriteError::Blocked)
            );
            // Blocking again is free.
            assert_eq!(
                write(&mut state, *id, (i % 2) as i32, b"x"),
                Err(WriteError::Blocked)
            );
        }
        assert_eq!(state.connection_blocked.ops(), u64::from(n));
        assert_eq!(state.poll(), None);
        assert_eq!(
            state.connection_blocked.ops(),
            u64::from(n),
            "the queue is not touched while there is no credit"
        );

        open_credit(&mut state);
        let before = state.connection_blocked.ops();
        let mut woken = 0;
        while let Some(event) = state.poll() {
            assert!(matches!(event, StreamEvent::Writable { .. }));
            woken += 1;
            assert_eq!(state.connection_blocked.ops() - before, woken);
        }
        assert_eq!(woken, u64::from(n));
        // One pop for each stream and one that finds the queue empty. Looking at every waiting
        // stream to choose each one to report would be n * (n + 1) / 2 looks instead, which is
        // 8,390,656 for 4,096 streams.
        assert_eq!(state.connection_blocked.ops() - before, u64::from(n) + 1);
    }
}
