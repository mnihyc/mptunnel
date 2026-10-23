use super::*;
use bytes::Bytes;
use quinn::SendStreamDelivery;

fn ms(value: u64) -> Duration {
    Duration::from_millis(value)
}

fn data(bytes: usize) -> Frame {
    Frame::StreamData {
        stream_id: crate::protocol::StreamId(1),
        offset: 0,
        payload: Bytes::from(vec![0; bytes]),
    }
}

fn control() -> Frame {
    Frame::StreamMaxData {
        stream_id: crate::protocol::StreamId(1),
        max_offset: 1 << 20,
    }
}

fn native(acked_end: u64, acked_at: Option<Instant>) -> SendStreamCustody {
    SendStreamCustody {
        delivery: SendStreamDelivery {
            accepted_end: 0,
            acked_end,
            acked_at,
            lost_at: None,
        },
        min_rtt: ms(40),
    }
}

#[test]
fn staged_payload_positions_a_claim_inside_the_imminent_transaction() {
    let start = Instant::now();
    let mut fifo = NativeFifoCustody::default();
    fifo.stage(&data(1000), start);
    fifo.stage(&control(), start);
    assert_eq!(
        fifo.fifo_position(),
        1000,
        "control frames carry no payload"
    );
    fifo.record_written(&[data(1000), control()], 1100, start);
    fifo.stage(&data(500), start);
    assert_eq!(fifo.fifo_position(), 1500);
    let custody = fifo.observe(native(0, None), start);
    assert_eq!(custody.sent_bytes, 1500);
    assert_eq!(custody.delivered_bytes, 0);
    assert_eq!(
        custody.progress_at,
        Some(start),
        "busy since the first payload"
    );
}

#[test]
fn native_acknowledgement_of_a_transaction_end_confirms_its_payload() {
    let start = Instant::now();
    let mut fifo = NativeFifoCustody::default();
    fifo.record_written(&[data(1000)], 1040, start);
    fifo.record_written(&[data(1000)], 2080, start);
    // Adapter headers make native offsets larger; a transaction counts only
    // once its native end is acknowledged.
    assert_eq!(
        fifo.observe(native(1039, Some(start)), start)
            .delivered_bytes,
        0
    );
    let custody = fifo.observe(native(1040, Some(start + ms(5))), start + ms(5));
    assert_eq!(custody.delivered_bytes, 1000);
    assert_eq!(custody.progress_at, Some(start + ms(5)));
    assert_eq!(
        custody
            .project(start, 1000, ms(100), start + ms(5))
            .expect("delivered"),
        OrderedCarrierCustody::Delivered
    );
    let idle = fifo.observe(native(2080, Some(start + ms(9))), start + ms(9));
    assert_eq!(idle.outstanding_bytes(), 0);
    assert!(!idle.sustained);
}

#[test]
fn delivery_pace_samples_span_at_least_one_minimum_rtt() {
    let start = Instant::now();
    let mut fifo = NativeFifoCustody::default();
    for index in 1..=10u64 {
        fifo.record_written(&[data(10_000)], index * 10_000, start);
    }
    assert_eq!(
        fifo.observe(native(10_000, Some(start)), start).pace_bps,
        0.0
    );
    assert_eq!(
        fifo.observe(native(20_000, Some(start + ms(10))), start + ms(10))
            .pace_bps,
        0.0,
        "a sample shorter than the minimum RTT is not a rate"
    );
    let early = fifo.observe(native(30_000, Some(start + ms(50))), start + ms(50));
    assert!((early.pace_bps - 20_000.0 * 8.0 / 0.05).abs() < 1.0);
    assert!(!early.sustained, "fewer than four minimum RTTs of backlog");
    let custody = fifo.observe(native(60_000, Some(start + ms(200))), start + ms(200));
    assert!((custody.pace_bps - 30_000.0 * 8.0 / 0.15).abs() < 1.0);
    assert!(custody.sustained, "four minimum RTTs of backlog");
}

#[test]
fn backlogged_native_stream_projects_progressing_custody() {
    let start = Instant::now();
    let mut fifo = NativeFifoCustody::default();
    for index in 1..=20u64 {
        fifo.record_written(&[data(10_000)], index * 10_000, start);
    }
    fifo.observe(native(10_000, Some(start + ms(100))), start + ms(100));
    let now = start + ms(200);
    let custody = fifo.observe(native(60_000, Some(now)), now);
    // 50 kB per 100 ms = 4 Mbit/s; an Original ending at 160 kB has 100 kB
    // ahead of it: 200 ms of ordered service.
    match custody.project(start + ms(150), 160_000, ms(100), now) {
        Some(OrderedCarrierCustody::Progressing {
            base, progress_at, ..
        }) => {
            assert_eq!(progress_at, now);
            assert!((base.as_secs_f64() - 0.2).abs() < 1e-6, "{base:?}");
        }
        other => panic!("expected progressing custody, got {other:?}"),
    }
    let silent = now + ms(100);
    assert_eq!(
        custody.project(start + ms(150), 160_000, ms(100), silent),
        Some(OrderedCarrierCustody::Stalled),
        "a recovery interval without native acknowledgement lapses custody"
    );
}

#[test]
fn native_loss_repair_abstains_from_projection() {
    let start = Instant::now();
    let mut fifo = NativeFifoCustody::default();
    for index in 1..=20u64 {
        fifo.record_written(&[data(10_000)], index * 10_000, start);
    }
    fifo.observe(native(10_000, Some(start + ms(100))), start + ms(100));
    let now = start + ms(200);
    let mut observation = native(60_000, Some(now));
    observation.delivery.lost_at = Some(now - ms(10));
    let custody = fifo.observe(observation, now);
    assert_eq!(
        custody.project(start + ms(150), 160_000, ms(100), now),
        None
    );
}

#[test]
fn idle_restart_begins_a_new_busy_period() {
    let start = Instant::now();
    let mut fifo = NativeFifoCustody::default();
    for index in 1..=10u64 {
        fifo.record_written(&[data(10_000)], index * 10_000, start);
    }
    fifo.observe(native(10_000, Some(start)), start);
    let drained = fifo.observe(native(100_000, Some(start + ms(200))), start + ms(200));
    assert!(drained.pace_bps > 0.0);
    let restart = start + ms(5_000);
    fifo.stage(&data(1000), restart);
    let custody = fifo.observe(native(100_000, Some(start + ms(200))), restart);
    assert_eq!(custody.progress_at, Some(restart));
    assert_eq!(
        custody.pace_bps, 0.0,
        "the previous period's pace is not reused"
    );
    assert!(!custody.sustained);
}
