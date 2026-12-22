//! Actual STREAM frame producer checks; no ACK or invented progress publication.

use super::*;
use crate::{
    connection::State as ConnState, connection::Streams, Duration, Instant, SendStream,
    SendStreamDelivery, SendStreamProgress,
};

fn fixture(window: u32) -> (StreamsState, StreamId, StreamId) {
    let mut state = StreamsState::new(
        Side::Client,
        2u32.into(),
        2u32.into(),
        u64::from(window),
        window.into(),
        window.into(),
    );
    state.set_params(&TransportParameters {
        initial_max_streams_bidi: 2u32.into(),
        initial_max_data: window.into(),
        initial_max_stream_data_bidi_remote: window.into(),
        ..TransportParameters::default()
    });
    let mut streams = Streams {
        state: &mut state,
        conn_state: &ConnState::Established,
    };
    let first = streams.open(Dir::Bi).unwrap();
    let second = streams.open(Dir::Bi).unwrap();
    (state, first, second)
}

fn with_sender<T>(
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

fn snapshot(state: &mut StreamsState, id: StreamId) -> SendStreamProgress {
    with_sender(state, id, |sender| sender.packetization_progress().unwrap())
}

#[test]
fn send_progress_actual_packetizer_crosses_without_ack_and_ignores_retransmission() {
    // Four packet-sized pieces make below-end progress observable. This is a
    // fixture geometry, not a production limit or congestion configuration.
    let (mut state, id, _) = fixture(4096);
    with_sender(&mut state, id, |sender| {
        assert_eq!(sender.write(&[7; 4096]), Ok(4096));
        sender.request_packetization_notification(4096).unwrap();
    });
    assert_eq!(
        snapshot(&mut state, id),
        SendStreamProgress {
            accepted_end: 4096,
            first_unpacketized: 0
        }
    );
    assert!(state.poll().is_none());

    let mut packet = Vec::new();
    let frames = state.write_stream_frames(&mut packet, 1200, true);
    let first = frames.into_iter().next().unwrap();
    let below = snapshot(&mut state, id);
    assert!(0 < below.first_unpacketized && below.first_unpacketized < 4096);
    assert!(state.poll().is_none());

    state.retransmit(first.clone());
    packet.clear();
    // Exactly the first frame's original space: only its retransmission fits.
    let replay = state.write_stream_frames(&mut packet, 1200, true);
    assert_eq!(replay[0].offsets, first.offsets);
    assert_eq!(snapshot(&mut state, id), below);
    assert!(state.poll().is_none());

    while snapshot(&mut state, id).first_unpacketized < 4096 {
        packet.clear();
        assert!(!state
            .write_stream_frames(&mut packet, 1200, true)
            .is_empty());
    }
    assert_eq!(state.poll(), Some(StreamEvent::PacketizationChanged { id }));
    assert!(state.poll().is_none());
    // Native ACK accounting did not move; every byte remains unacknowledged.
    assert_eq!(state.unacked_data, 4096);
    assert_eq!(state.send[&id].as_ref().unwrap().pending.unacked(), 4096);
    with_sender(&mut state, id, |sender| {
        sender.request_packetization_notification(4096).unwrap();
    });
    assert!(state.send[&id]
        .as_ref()
        .unwrap()
        .packetization_target
        .is_none());
}

#[test]
fn send_progress_partial_acceptance_exact_targets_and_independent_streams() {
    let (mut state, id, other) = fixture(1024);
    with_sender(&mut state, other, |sender| {
        assert_eq!(sender.write(&[2; 32]), Ok(32));
        sender.set_priority(1).unwrap();
    });
    with_sender(&mut state, id, |sender| {
        assert_eq!(sender.write(&[1; 2048]), Ok(992));
        assert_eq!(sender.packetization_progress().unwrap().accepted_end, 992);
        // An unaccepted end must not create an unreachable observation arm.
        sender.request_packetization_notification(993).unwrap();
    });
    assert!(state.send[&id]
        .as_ref()
        .unwrap()
        .packetization_target
        .is_none());
    with_sender(&mut state, id, |sender| {
        sender.request_packetization_notification(992).unwrap();
    });
    let mut packet = Vec::new();
    let frames = state.write_stream_frames(&mut packet, 40, true);
    assert_eq!(frames[0].id, other);
    assert_eq!(snapshot(&mut state, id).first_unpacketized, 0);
    assert!(state.poll().is_none());

    // The smaller goal consumes one arm. A later observer rechecks/rearms.
    with_sender(&mut state, id, |sender| {
        sender.request_packetization_notification(1).unwrap();
    });
    packet.clear();
    state.write_stream_frames(&mut packet, 64, true);
    assert_eq!(state.poll(), Some(StreamEvent::PacketizationChanged { id }));
    assert!(snapshot(&mut state, id).first_unpacketized < 992);
    with_sender(&mut state, id, |sender| {
        sender.request_packetization_notification(992).unwrap();
    });
    packet.clear();
    state.write_stream_frames(&mut packet, 1200, true);
    assert_eq!(state.poll(), Some(StreamEvent::PacketizationChanged { id }));
}

#[test]
fn send_progress_reset_and_observer_removal_do_not_change_native_service() {
    let (mut state, id, other) = fixture(2048);
    for stream in [id, other] {
        with_sender(&mut state, stream, |sender| {
            assert_eq!(sender.write(&[3; 128]), Ok(128));
            sender.request_packetization_notification(128).unwrap();
        });
    }
    with_sender(&mut state, other, |sender| {
        sender.cancel_packetization_notification()
    });
    with_sender(&mut state, id, |sender| sender.reset(0u32.into()).unwrap());
    assert_eq!(state.poll(), Some(StreamEvent::PacketizationChanged { id }));
    with_sender(&mut state, id, |sender| {
        assert!(sender.packetization_progress().is_err())
    });
    let mut packet = Vec::new();
    let frames = state.write_stream_frames(&mut packet, 1200, true);
    assert_eq!(frames.len(), 1);
    assert_eq!(frames[0].id, other);
    assert_eq!(snapshot(&mut state, other).first_unpacketized, 128);
    assert!(state.poll().is_none());
}

#[test]
fn delivery_progress_follows_the_contiguous_acknowledged_prefix() {
    let (mut state, id, _) = fixture(4096);
    with_sender(&mut state, id, |sender| {
        assert_eq!(sender.write(&[7; 3000]), Ok(3000));
    });
    let delivery = |state: &mut StreamsState| {
        with_sender(state, id, |sender| sender.delivery_progress().unwrap())
    };
    assert_eq!(
        delivery(&mut state),
        SendStreamDelivery {
            accepted_end: 3000,
            ..SendStreamDelivery::default()
        }
    );
    let mut packet = Vec::new();
    let mut frames = Vec::new();
    while snapshot(&mut state, id).first_unpacketized < 3000 {
        packet.clear();
        frames.extend(state.write_stream_frames(&mut packet, 1200, true));
    }
    assert!(frames.len() >= 3, "{frames:?}");
    let start = Instant::now();
    // A later frame's acknowledgement is progress, not a contiguous prefix.
    state.received_ack_of_at(frames[1].clone(), start);
    let gap = delivery(&mut state);
    assert_eq!(gap.acked_end, 0);
    assert_eq!(gap.acked_at, Some(start));
    assert_eq!(gap.prefix_acked_at, None);
    let lost = start + Duration::from_millis(5);
    state.retransmit_at(frames[0].clone(), lost);
    assert_eq!(delivery(&mut state).lost_at, Some(lost));
    let repaired = lost + Duration::from_millis(5);
    state.received_ack_of_at(frames[0].clone(), repaired);
    let prefix = delivery(&mut state);
    assert_eq!(prefix.acked_end, frames[1].offsets.end);
    assert_eq!(prefix.acked_at, Some(repaired));
    assert_eq!(prefix.prefix_acked_at, Some(repaired));
    assert_eq!(prefix.lost_at, Some(lost));
}

#[test]
fn custody_revision_is_per_stream_and_cleared_on_cancel() {
    use std::sync::{
        Arc,
        atomic::{AtomicU64, Ordering},
    };

    let (mut state, first, second) = fixture(4096);
    let rev_first = Arc::new(AtomicU64::new(0));
    let rev_second = Arc::new(AtomicU64::new(0));
    with_sender(&mut state, first, |s| {
        s.set_custody_revision(Some(Arc::clone(&rev_first)));
        s.write(&[1; 1024]).unwrap();
    });
    with_sender(&mut state, second, |s| {
        s.set_custody_revision(Some(Arc::clone(&rev_second)));
        s.write(&[2; 1024]).unwrap();
    });
    let mut packet = Vec::new();
    let frames = state.write_stream_frames(&mut packet, 4096, true);
    let first_frame = frames
        .iter()
        .find(|f| f.id == first)
        .expect("first stream frame")
        .clone();
    state.retransmit_at(first_frame.clone(), Instant::now());
    assert_eq!(rev_first.load(Ordering::Acquire), 1);
    assert_eq!(
        rev_second.load(Ordering::Acquire),
        0,
        "loss on stream first must not advance sibling stream second's custody revision"
    );
    with_sender(&mut state, first, |s| s.cancel_packetization_notification());
    state.retransmit_at(first_frame, Instant::now());
    assert_eq!(
        rev_first.load(Ordering::Acquire),
        1,
        "cancelling observation must detach the per-stream custody revision handle"
    );
}

#[test]
fn queued_priority_headers_get_the_next_fair_turn_after_promotion() {
    let (mut state, active, header) = fixture(8192);
    with_sender(&mut state, active, |send| {
        send.set_priority(1).unwrap();
        send.write(&[1; 4096]).unwrap();
    });
    with_sender(&mut state, header, |send| {
        // The HTTP adapter writes HEADERS before returning its request ID.
        send.write(&[2; 128]).unwrap();
        send.reprioritize(1).unwrap();
        assert_eq!(send.priority().unwrap(), 1);
    });
    let mut packet = Vec::new();
    let first = state.write_stream_frames(&mut packet, 256, true);
    assert_eq!(first[0].id, active);
    assert_eq!(snapshot(&mut state, header).first_unpacketized, 0);
    packet.clear();
    let second = state.write_stream_frames(&mut packet, 256, true);
    assert_eq!(
        second[0].id, header,
        "old queued priority stranded the promoted headers"
    );
    assert_eq!(snapshot(&mut state, header).first_unpacketized, 128);
    assert!(snapshot(&mut state, active).first_unpacketized < 4096);
}

#[test]
fn queued_priority_demotes_without_changing_age_or_duplicating_work() {
    let (mut state, first, second) = fixture(4096);
    with_sender(&mut state, first, |s| {
        s.set_priority(2).unwrap();
        s.write(&[1; 256]).unwrap();
    });
    with_sender(&mut state, second, |s| {
        s.write(&[2; 256]).unwrap();
    });
    with_sender(&mut state, first, |s| {
        s.reprioritize(-1).unwrap();
        s.reprioritize(0).unwrap();
        s.reprioritize(0).unwrap();
    });
    assert_eq!(state.pending.len(), 2);
    let mut buf = Vec::new();
    let batch = state.write_stream_frames(&mut buf, 1024, true);
    assert_eq!(batch.len(), 2);
    assert_eq!((batch[0].id, batch[1].id), (first, second));
    assert_eq!(state.pending.len(), 0);
    with_sender(&mut state, first, |s| {
        s.reprioritize(1).unwrap();
    });
    assert_eq!(
        state.pending.len(),
        0,
        "an idle stream has no work to insert"
    );
}

#[test]
fn queued_priority_changes_include_pending_fin_and_do_not_revive_a_reset() {
    for reset in [false, true] {
        let (mut state, a, b) = fixture(4096);
        with_sender(&mut state, a, |s| {
            s.set_priority(1).unwrap();
            s.write(&[1; 1024]).unwrap();
            s.reprioritize(-1).unwrap();
            if reset {
                s.reset(0u32.into()).unwrap();
            }
        });
        with_sender(&mut state, b, |s| {
            s.finish().unwrap();
            s.reprioritize(0).unwrap();
        });
        let mut buf = Vec::new();
        let served = state.write_stream_frames(&mut buf, 2048, true);
        assert_eq!(served[0].id, b);
        assert!(served[0].fin);
        assert_eq!(served.len(), if reset { 1 } else { 2 });
        assert_eq!(state.pending.len(), 0);
    }
}

#[test]
fn queued_priority_preserves_an_interrupted_nonfair_turn() {
    let (mut state, first, second) = fixture(4096);
    with_sender(&mut state, first, |s| {
        s.write(&[1; 1024]).unwrap();
    });
    let mut buf = Vec::new();
    let prefix = state.write_stream_frames(&mut buf, 256, false);
    assert_eq!(prefix[0].id, first);
    with_sender(&mut state, first, |s| {
        s.reprioritize(-1).unwrap();
    });
    with_sender(&mut state, second, |s| {
        s.write(&[2; 128]).unwrap();
        s.reprioritize(1).unwrap();
    });
    assert_eq!(state.pending.len(), 2);
    buf.clear();
    let batch = state.write_stream_frames(&mut buf, 2048, false);
    assert_eq!(batch.len(), 2);
    assert_eq!((batch[0].id, batch[1].id), (first, second));
    assert_eq!(state.pending.len(), 0);
}
