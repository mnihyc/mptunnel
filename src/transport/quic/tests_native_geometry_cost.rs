//! Adapter-only common-backend cost contrast; no driver progress while timed.
//! Paired reference already has atomic no-eviction admission and native expiry.
use super::*;
use std::hint::black_box;

#[path = "tests_native_geometry_reference.rs"]
mod reference;

// Existing native-api-cost small payload cell, retained for comparison continuity.
const SMALL_PAYLOAD_BYTES: usize = 64;
const REFUSAL_CALLS: usize = 16_384;
const PREFIX: &str = "NATIVE_GEOMETRY_COST ";

#[derive(Clone, Copy, Debug)]
enum Case {
    Single,
    Multipart,
    Blocked,
    EmptyUnfit,
    Invalid,
    PlainSingle,
    PlainMultipart,
}
impl Case {
    fn name(self) -> &'static str {
        match self {
            Self::Single => "single",
            Self::Multipart => "multipart",
            Self::Blocked => "blocked",
            Self::EmptyUnfit => "empty_unfit",
            Self::Invalid => "invalid_payload",
            Self::PlainSingle => "plain_single",
            Self::PlainMultipart => "plain_multipart",
        }
    }
    fn observed(self) -> bool {
        !matches!(self, Self::PlainSingle | Self::PlainMultipart)
    }
    fn success(self) -> bool {
        matches!(
            self,
            Self::Single | Self::Multipart | Self::PlainSingle | Self::PlainMultipart
        )
    }
}

type Method = fn(
    &NativeDatagramSender,
    &Frame,
    CodecLimits,
    RuntimeInstant,
) -> Result<NativeDatagramAdmission, QuicCarrierError>;
fn current_observed(
    sender: &NativeDatagramSender,
    frame: &Frame,
    limits: CodecLimits,
    deadline: RuntimeInstant,
) -> Result<NativeDatagramAdmission, QuicCarrierError> {
    black_box(sender.try_send_frame_observed(frame, limits, deadline)).map(|value| value.admission)
}
fn reference_observed(
    sender: &NativeDatagramSender,
    frame: &Frame,
    limits: CodecLimits,
    deadline: RuntimeInstant,
) -> Result<NativeDatagramAdmission, QuicCarrierError> {
    black_box(sender.cost_reference_try_send_frame_inner(frame, limits, deadline, true))
        .map(|value| value.admission)
}
fn current_plain(
    sender: &NativeDatagramSender,
    frame: &Frame,
    limits: CodecLimits,
    deadline: RuntimeInstant,
) -> Result<NativeDatagramAdmission, QuicCarrierError> {
    black_box(sender.try_send_frame(frame, limits, deadline))
}
fn reference_plain(
    sender: &NativeDatagramSender,
    frame: &Frame,
    limits: CodecLimits,
    deadline: RuntimeInstant,
) -> Result<NativeDatagramAdmission, QuicCarrierError> {
    black_box(
        sender
            .cost_reference_try_send_frame_inner(frame, limits, deadline, false)
            .map(|value| value.admission),
    )
}
fn method(current: bool, observed: bool) -> Method {
    match (current, observed) {
        (true, true) => current_observed,
        (false, true) => reference_observed,
        (true, false) => current_plain,
        (false, false) => reference_plain,
    }
}

// Same Linux thread CPU ABI as the earlier native-api-cost fixture.
#[cfg(target_os = "linux")]
fn cpu_ns() -> Option<u128> {
    let mut value = libc::timespec {
        tv_sec: 0,
        tv_nsec: 0,
    };
    let result = unsafe { libc::clock_gettime(libc::CLOCK_THREAD_CPUTIME_ID, &mut value) };
    (result == 0 && value.tv_sec >= 0 && (0..1_000_000_000).contains(&value.tv_nsec))
        .then_some(value.tv_sec as u128 * 1_000_000_000 + value.tv_nsec as u128)
}
#[cfg(not(target_os = "linux"))]
fn cpu_ns() -> Option<u128> {
    None
}
struct Clock {
    wall: std::time::Instant,
    cpu: Option<u128>,
}
impl Clock {
    fn start() -> Self {
        Self {
            wall: std::time::Instant::now(),
            cpu: cpu_ns(),
        }
    }
    fn end(self) -> (u128, Option<u128>) {
        let cpu = cpu_ns();
        (
            self.wall.elapsed().as_nanos(),
            self.cpu.zip(cpu).map(|(a, b)| b - a),
        )
    }
}

fn plan(
    sender: &NativeDatagramSender,
    limits: CodecLimits,
    length: usize,
) -> NativeDatagramEncodingPlan {
    // Pure geometry setup: do not activate a native observed cursor on plain cells.
    NativeDatagramEncodingPlan::new(
        sender.request_stream_id / 4,
        limits.max_payload_bytes,
        length,
        sender
            .connection
            .max_datagram_size()
            .expect("negotiated native size"),
    )
    .expect("bounded actual geometry")
}
fn single_boundary(sender: &NativeDatagramSender, limits: CodecLimits) -> usize {
    // Maximum native packet size bounds the search; no copied envelope constant.
    let mut low = 0;
    let mut high = sender
        .connection
        .max_datagram_size()
        .unwrap()
        .min(limits.max_payload_bytes);
    while low < high {
        let mid = low + (high - low).div_ceil(2);
        if plan(sender, limits, mid).fragment_count() == 1 {
            low = mid;
        } else {
            high = mid - 1;
        }
    }
    assert!(low > 0);
    low
}
fn first_unfit(sender: &NativeDatagramSender, limits: CodecLimits, queue: usize) -> usize {
    let mut low = 0;
    let mut high = limits.max_payload_bytes.min(queue * 2);
    assert!(plan(sender, limits, high).timed_charge().bytes().unwrap() > queue);
    while low < high {
        let mid = low + (high - low) / 2;
        if plan(sender, limits, mid).timed_charge().bytes().unwrap() > queue {
            high = mid;
        } else {
            low = mid + 1;
        }
    }
    assert!(low > 0);
    assert!(
        plan(sender, limits, low - 1)
            .timed_charge()
            .bytes()
            .unwrap()
            <= queue
    );
    low
}

#[allow(
    clippy::too_many_arguments,
    reason = "emit the existing exact phase and accounting fields of each cost observation"
)]
fn report(
    repeat: usize,
    current: bool,
    case: Case,
    phase: &str,
    calls: usize,
    duration: (u128, Option<u128>),
    queue: usize,
    payload: usize,
    fragments: usize,
    encoded: usize,
    charge: usize,
    held: usize,
    remaining: usize,
) {
    println!(
        "{PREFIX}{}",
        serde_json::json!({
            "scope": "adapter_common_backend", "repeat": repeat,
            "variant": if current { "current" } else { "pre_geometry" },
            "case": case.name(), "phase": phase, "calls": calls,
            "wall_ns": duration.0, "thread_cpu_ns": duration.1,
            "queue_bytes": queue, "payload_bytes": payload, "fragments_per_call": fragments,
            "encoded_bytes_per_call": encoded, "charge_per_call": charge,
            "native_held_bytes": held, "remaining_reported_space": remaining,
        })
    );
}

async fn cell(repeat: usize, case: Case, current: bool) {
    let queue = if matches!(case, Case::EmptyUnfit) {
        QUEUE_BYTES
    } else {
        crate::mux::MuxLimits::default().max_datagram_queue_bytes
    };
    let fixture = WireFixture::new_with_queue(queue).await;
    let limits = CodecLimits::default();
    let boundary = single_boundary(&fixture.sender, limits);
    assert!(SMALL_PAYLOAD_BYTES <= boundary);
    let length = match case {
        Case::Single | Case::PlainSingle => SMALL_PAYLOAD_BYTES,
        Case::Multipart | Case::PlainMultipart | Case::Blocked => boundary + 1,
        Case::EmptyUnfit => first_unfit(&fixture.sender, limits, queue),
        Case::Invalid => limits.max_payload_bytes.checked_add(1).unwrap(),
    };
    let geometry = (!matches!(case, Case::Invalid)).then(|| plan(&fixture.sender, limits, length));
    let (fragments, encoded, charge) = geometry.as_ref().map_or((0, 0, 0), |p| {
        (
            p.fragment_count(),
            p.encoded_bytes(),
            p.timed_charge().bytes().unwrap(),
        )
    });
    let input = frame(1, length);
    let call = black_box(method(current, case.observed()));
    let clock = PausedClock::new();
    let now = RuntimeInstant::now();
    let deadline = now + Duration::from_millis(u64::from(TTL_MS));
    let tx_before = fixture.client.stats().frame_tx.datagram;
    let empty_space = fixture.client.datagram_send_buffer_space();
    let overhead = queue
        .checked_sub(empty_space)
        .expect("empty native accounting");
    assert!(overhead > 0 && overhead < queue);
    let fit = queue.checked_div(charge).unwrap_or(0);
    let mut held = 0;
    if matches!(case, Case::Blocked) {
        assert!(fit > 0);
        let timing = Clock::start();
        for _ in 0..fit {
            assert_eq!(
                black_box(call(&fixture.sender, &input, limits, deadline)).unwrap(),
                NativeDatagramAdmission::Admitted
            );
        }
        let duration = timing.end();
        held = fit * charge;
        assert_eq!(
            fixture.client.datagram_send_buffer_space(),
            queue.saturating_sub(held + overhead)
        );
        report(
            repeat,
            current,
            case,
            "pressure_setup",
            fit,
            duration,
            queue,
            length,
            fragments,
            encoded,
            charge,
            held,
            fixture.client.datagram_send_buffer_space(),
        );
    }
    let expected = match case {
        Case::Blocked => NativeDatagramAdmission::Blocked,
        Case::EmptyUnfit => NativeDatagramAdmission::QueueTooSmall,
        Case::Invalid => NativeDatagramAdmission::TooLarge,
        _ => NativeDatagramAdmission::Admitted,
    };
    let calls = if case.success() { fit } else { REFUSAL_CALLS };
    assert!(calls > 0);
    let before = fixture.client.datagram_send_buffer_space();
    let timing = Clock::start();
    for _ in 0..calls {
        assert_eq!(
            black_box(call(&fixture.sender, &input, limits, deadline)).unwrap(),
            expected
        );
    }
    let duration = timing.end();
    if case.success() {
        held += calls * charge;
    }
    let after = fixture.client.datagram_send_buffer_space();
    assert_eq!(after, queue.saturating_sub(held + overhead));
    if !case.success() {
        assert_eq!(after, before, "refusal must preserve custody");
    }
    assert_eq!(
        fixture.client.stats().frame_tx.datagram,
        tx_before,
        "no driver packetization during measured preflight"
    );
    assert_eq!(RuntimeInstant::now(), now, "runtime clock stayed frozen");
    report(
        repeat,
        current,
        case,
        "admission",
        calls,
        duration,
        queue,
        length,
        fragments,
        encoded,
        charge,
        held,
        after,
    );
    // No await has occurred since pause. Close both endpoints synchronously
    // before allowing the driver any opportunity to transmit measured payload.
    let teardown = Clock::start();
    fixture
        .client_endpoint
        .close(0u32.into(), b"geometry cost teardown");
    fixture
        .server_endpoint
        .close(0u32.into(), b"geometry cost teardown");
    clock.resume();
    fixture.close().await; // Includes native owned payload/handle destruction.
    let duration = teardown.end();
    report(
        repeat, current, case, "teardown", 1, duration, queue, length, fragments, encoded, charge,
        held, after,
    );
}

#[tokio::test(flavor = "current_thread")]
#[ignore = "manual paired release cost fixture; seven process repeats owned by runner"]
async fn native_geometry_adapter_cost() {
    assert!(
        std::env::var_os("SSLKEYLOGFILE").is_none(),
        "no key logging in fixture"
    );
    let repeat: usize = std::env::var("NATIVE_GEOMETRY_REPEAT")
        .expect("explicit process repeat")
        .parse()
        .expect("integer repeat");
    assert!(repeat < 7);
    let mut cases = [
        Case::Single,
        Case::Multipart,
        Case::Blocked,
        Case::EmptyUnfit,
        Case::Invalid,
        Case::PlainSingle,
        Case::PlainMultipart,
    ];
    let count = cases.len();
    cases.rotate_left(repeat % count);
    for case in cases {
        // Variant order must not depend on the rotated position of this case.
        let first = (repeat + case as usize).is_multiple_of(2);
        for current in [first, !first] {
            cell(repeat, case, current).await;
        }
    }
    println!(
        "NATIVE_GEOMETRY_COMPLETE {{\"scope\":\"adapter_common_backend\",\"repeat\":{repeat},\"cells\":14}}"
    );
}

#[tokio::test(flavor = "current_thread")]
async fn native_geometry_reference_matches_actual_wire_and_refusal_custody() {
    assert!(std::env::var_os("SSLKEYLOGFILE").is_none());
    let limits = CodecLimits::default();
    for current in [false, true] {
        let fixture = WireFixture::new().await;
        let boundary = single_boundary(&fixture.sender, limits);
        let empty_space = fixture.client.datagram_send_buffer_space();
        for (index, length) in [boundary, boundary + 1].into_iter().enumerate() {
            let input = frame(index as u64, length);
            let geometry = plan(&fixture.sender, limits, length);
            let Frame::DatagramData {
                flow_id,
                datagram_id,
                ttl_ms,
                payload,
            } = &input
            else {
                unreachable!()
            };
            let mut expected = geometry.encode(*flow_id, *datagram_id, *ttl_ms, payload);
            assert_eq!(
                method(current, true)(
                    &fixture.sender,
                    &input,
                    limits,
                    RuntimeInstant::now() + Duration::from_millis(u64::from(TTL_MS))
                )
                .unwrap(),
                NativeDatagramAdmission::Admitted
            );
            let mut received = Vec::new();
            timeout(GUARD, async {
                for _ in 0..expected.len() {
                    received.push(fixture.server.read_datagram().await.unwrap());
                }
            })
            .await
            .expect("actual raw native receipt");
            received.sort();
            expected.sort();
            assert_eq!(received, expected, "complete native envelopes and payloads");
        }
        assert_eq!(
            fixture.client.datagram_send_buffer_space(),
            empty_space,
            "all verified wire packets left native custody"
        );
        let clock = PausedClock::new();
        let deadline = RuntimeInstant::now() + Duration::from_millis(u64::from(TTL_MS));
        let sentinel = frame(90, boundary);
        let charge = plan(&fixture.sender, limits, boundary)
            .timed_charge()
            .bytes()
            .unwrap();
        let count = QUEUE_BYTES / charge;
        assert!(count > 0);
        for _ in 0..count {
            assert_eq!(
                method(current, true)(&fixture.sender, &sentinel, limits, deadline).unwrap(),
                NativeDatagramAdmission::Admitted
            );
        }
        let before = fixture.client.datagram_send_buffer_space();
        let tx_before = fixture.client.stats().frame_tx.datagram;
        assert_eq!(
            method(current, true)(&fixture.sender, &sentinel, limits, deadline).unwrap(),
            NativeDatagramAdmission::Blocked
        );
        let too_big = frame(91, first_unfit(&fixture.sender, limits, QUEUE_BYTES));
        assert_eq!(
            method(current, true)(&fixture.sender, &too_big, limits, deadline).unwrap(),
            NativeDatagramAdmission::QueueTooSmall
        );
        assert_eq!(fixture.client.datagram_send_buffer_space(), before);
        assert_eq!(fixture.client.stats().frame_tx.datagram, tx_before);
        clock.resume();
        let mut expected = plan(&fixture.sender, limits, boundary).encode(
            FLOW,
            DatagramId(90),
            TTL_MS,
            &payload(90, boundary),
        );
        assert_eq!(expected.len(), 1);
        let expected = expected.pop().unwrap();
        timeout(GUARD, async {
            for _ in 0..count {
                assert_eq!(fixture.server.read_datagram().await.unwrap(), expected);
            }
        })
        .await
        .expect("refusal preserved each native-owned sentinel");
        fixture.close().await;
    }
}
