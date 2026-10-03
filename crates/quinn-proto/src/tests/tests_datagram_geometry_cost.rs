//! Separately labeled native charge-producer contrast on the current real queue.
//! Exact old timed bodies are test-only methods beside production Datagrams.
use super::*;
use std::hint::black_box;

const BUFFER_BYTES: usize = 16 * 1024 * 1024;
const REFUSAL_CALLS: usize = 16_384;
#[derive(Clone, Copy, Debug)]
enum Case {
    Success,
    Blocked,
    EmptyUnfit,
}
impl Case {
    fn name(self) -> &'static str {
        match self {
            Self::Success => "success",
            Self::Blocked => "blocked",
            Self::EmptyUnfit => "empty_unfit",
        }
    }
}
type Method =
    fn(&mut Datagrams<'_>, Vec<Bytes>, Instant, Instant) -> Result<(), SendDatagramBatchError>;
fn current(
    datagrams: &mut Datagrams<'_>,
    data: Vec<Bytes>,
    deadline: Instant,
    now: Instant,
) -> Result<(), SendDatagramBatchError> {
    black_box(datagrams.try_send_batch_until_with_charge(data, deadline, now))
        .map_err(|(error, _)| error)
}
fn reference(
    datagrams: &mut Datagrams<'_>,
    data: Vec<Bytes>,
    deadline: Instant,
    now: Instant,
) -> Result<(), SendDatagramBatchError> {
    black_box(datagrams.cost_reference_try_send_batch_until(data, deadline, now))
}
fn connected(queue: usize) -> (Pair, ConnectionHandle, ConnectionHandle) {
    assert!(std::env::var_os("SSLKEYLOGFILE").is_none());
    let mut pair = Pair::default();
    let mut config = client_config();
    let mut transport = TransportConfig::default();
    transport
        .mtu_discovery_config(None)
        .datagram_send_buffer_size(queue);
    config.transport_config(Arc::new(transport));
    let (client, server) = pair.connect_with(config);
    (pair, client, server)
}
fn batch(length: usize) -> Vec<Bytes> {
    // The native subset includes actual owned input allocation and destruction,
    // not merely clones of one immortal shared payload. No MPP encoding here.
    vec![
        Bytes::from(vec![0x31; length]),
        Bytes::from(vec![0x32; length]),
    ]
}
#[cfg(target_os = "linux")]
fn cpu_ns() -> Option<u128> {
    #[repr(C)]
    struct Timespec {
        sec: std::os::raw::c_long,
        nsec: std::os::raw::c_long,
    }
    unsafe extern "C" {
        fn clock_gettime(clock: std::os::raw::c_int, out: *mut Timespec) -> std::os::raw::c_int;
    }
    let mut value = Timespec { sec: 0, nsec: 0 };
    let result = unsafe { clock_gettime(3, &mut value) }; // Linux CLOCK_THREAD_CPUTIME_ID.
    (result == 0 && value.sec >= 0 && (0..1_000_000_000).contains(&value.nsec))
        .then_some(value.sec as u128 * 1_000_000_000 + value.nsec as u128)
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
fn report(
    repeat: usize,
    is_current: bool,
    case: Case,
    phase: &str,
    calls: usize,
    duration: (u128, Option<u128>),
    queue: usize,
    payload: usize,
    charge: usize,
    held: usize,
    remaining: usize,
) {
    let variant = if is_current { "current" } else { "pre_charge" };
    let case = case.name();
    let cpu = duration
        .1
        .map_or_else(|| "null".to_owned(), |v| v.to_string());
    println!(
        "NATIVE_GEOMETRY_COST {{\"scope\":\"native_charge_producer\",\"repeat\":{repeat},\"variant\":\"{variant}\",\"case\":\"{case}\",\"phase\":\"{phase}\",\"calls\":{calls},\"wall_ns\":{},\"thread_cpu_ns\":{cpu},\"queue_bytes\":{queue},\"fragments_per_call\":2,\"encoded_bytes_per_call\":{},\"charge_per_call\":{charge},\"native_held_bytes\":{held},\"remaining_reported_space\":{remaining}}}",
        duration.0,
        2 * payload
    );
}
fn cell(repeat: usize, case: Case, is_current: bool) {
    let call: Method = black_box(if is_current {
        current as Method
    } else {
        reference as Method
    });
    // Derive workload from actual negotiated native maximum. This disposable
    // setup connection is outside every timed phase, including final teardown.
    let (mut sizing, sizing_client, _) = connected(BUFFER_BYTES);
    let length = sizing.client_datagrams(sizing_client).max_size().unwrap();
    let charge = timed_datagram_batch_charge(2 * length, 2).bytes().unwrap();
    drop(sizing);
    let queue = if matches!(case, Case::EmptyUnfit) {
        charge - 1
    } else {
        BUFFER_BYTES
    };
    let (mut pair, client, _) = connected(queue);
    assert_eq!(pair.client_datagrams(client).max_size(), Some(length));
    let now = pair.time;
    let deadline = now + Duration::from_secs(60); // Frozen clock, existing native fixture lifetime.
    let tx_before = pair.client_conn_mut(client).stats().frame_tx.datagram;
    let empty_space = pair.client_datagrams(client).send_buffer_space();
    let overhead = queue - empty_space;
    assert!(overhead > 0);
    let fit = queue / charge;
    let mut held = 0;
    if matches!(case, Case::Blocked) {
        let timing = Clock::start();
        for _ in 0..fit {
            assert_eq!(
                black_box(call(
                    &mut pair.client_datagrams(client),
                    batch(length),
                    deadline,
                    now
                )),
                Ok(())
            );
        }
        let duration = timing.end();
        held = fit * charge;
        let space = pair.client_datagrams(client).send_buffer_space();
        assert_eq!(space, queue.saturating_sub(held + overhead));
        report(
            repeat,
            is_current,
            case,
            "pressure_setup",
            fit,
            duration,
            queue,
            length,
            charge,
            held,
            space,
        );
    }
    let expected = match case {
        Case::Success => Ok(()),
        Case::Blocked => Err(SendDatagramBatchError::Blocked),
        Case::EmptyUnfit => Err(SendDatagramBatchError::BufferTooSmall),
    };
    let calls = if matches!(case, Case::Success) {
        fit
    } else {
        REFUSAL_CALLS
    };
    assert!(calls > 0);
    let before = pair.client_datagrams(client).send_buffer_space();
    let timing = Clock::start();
    for _ in 0..calls {
        assert_eq!(
            black_box(call(
                &mut pair.client_datagrams(client),
                batch(length),
                deadline,
                now
            )),
            expected
        );
    }
    let duration = timing.end();
    if matches!(case, Case::Success) {
        held += calls * charge;
    }
    let after = pair.client_datagrams(client).send_buffer_space();
    assert_eq!(after, queue.saturating_sub(held + overhead));
    if !matches!(case, Case::Success) {
        assert_eq!(before, after);
    }
    assert_eq!(pair.time, now);
    assert_eq!(
        pair.client_conn_mut(client).stats().frame_tx.datagram,
        tx_before,
        "no Pair drive during preflight"
    );
    report(
        repeat,
        is_current,
        case,
        "admission",
        calls,
        duration,
        queue,
        length,
        charge,
        held,
        after,
    );
    let teardown = Clock::start();
    drop(pair); // Actual connections, outgoing queue and each owned Bytes allocation.
    report(
        repeat,
        is_current,
        case,
        "teardown",
        1,
        teardown.end(),
        queue,
        length,
        charge,
        held,
        after,
    );
}
#[test]
#[ignore = "manual paired release cost fixture; seven process repeats owned by runner"]
fn native_geometry_charge_cost() {
    let repeat: usize = std::env::var("NATIVE_GEOMETRY_REPEAT")
        .expect("explicit process repeat")
        .parse()
        .unwrap();
    assert!(repeat < 7);
    let mut cases = [Case::Success, Case::Blocked, Case::EmptyUnfit];
    let count = cases.len();
    cases.rotate_left(repeat % count);
    for case in cases {
        // Variant order must not depend on the rotated position of this case.
        let first = (repeat + case as usize).is_multiple_of(2);
        for current in [first, !first] {
            cell(repeat, case, current);
        }
    }
    println!(
        "NATIVE_GEOMETRY_COMPLETE {{\"scope\":\"native_charge_producer\",\"repeat\":{repeat},\"cells\":6}}"
    );
}

#[test]
fn native_geometry_pre_charge_reference_matches_custody_and_fifo() {
    for call in [reference as Method, current as Method] {
        // Native charge here is a checked oracle, not copied metadata constants.
        let data = batch(200);
        let charge = timed_datagram_batch_charge(400, 2).bytes().unwrap();
        let old = Bytes::from_static(b"older-custody");
        let old_charge = old.len() + Connection::test_outgoing_datagram_overhead(false);
        for (queue, expected) in [
            (charge + old_charge, Ok(())),
            (
                charge + old_charge - 1,
                Err(SendDatagramBatchError::Blocked),
            ),
            (charge - 1, Err(SendDatagramBatchError::BufferTooSmall)),
        ] {
            let (mut pair, client, server) = connected(queue);
            pair.client_datagrams(client)
                .send(old.clone(), false)
                .unwrap();
            let before = pair.client_datagrams(client).send_buffer_space();
            let now = pair.time;
            assert_eq!(
                call(
                    &mut pair.client_datagrams(client),
                    data.clone(),
                    now + Duration::from_secs(60),
                    now
                ),
                expected
            );
            if expected.is_err() {
                assert_eq!(pair.client_datagrams(client).send_buffer_space(), before);
            }
            assert!(!pair.drive_bounded());
            assert_eq!(pair.server_datagrams(server).recv(), Some(old.clone()));
            if expected.is_ok() {
                for packet in &data {
                    assert_eq!(pair.server_datagrams(server).recv(), Some(packet.clone()));
                }
            }
            assert_eq!(pair.server_datagrams(server).recv(), None);
        }
    }
}
