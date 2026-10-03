//! Fixed-behavior tests for optional native accepted-write custody expiry.
//! Historical stale-emission observations remain preserved in the task evidence.
//! Raw native receipt exposes the actual MPP adapter envelope without an H3
//! router consuming it first. HTTP/3 negotiation and target UDP are out of scope.

use super::*;
use std::collections::BTreeMap;
use std::sync::mpsc as thread_channel;
use std::thread;
use tokio::time::{Instant as RuntimeInstant, timeout};

// Existing tests_stream.rs pressure geometry and fragmented-message TTL.
// These are fixture resources/lifetimes, not proposed production defaults.
const QUEUE_BYTES: usize = 4096;
const MULTIPART_BYTES: usize = 2048;
const TTL_MS: u32 = 5000;
const GUARD: Duration = Duration::from_secs(5);
const FLOW: DatagramFlowId = DatagramFlowId(42);
const ENVELOPE_BYTES: usize = 1 + NATIVE_FRAGMENT_HEADER_BYTES;

struct DriverHold {
    release: Option<thread_channel::Sender<()>>,
    holder: Option<thread::JoinHandle<()>>,
}

impl DriverHold {
    fn new(connection: &quinn::Connection) -> Self {
        let domain = quinn::ExecutionDomain::default();
        connection
            .bind_execution_domain(domain.clone())
            .expect("bind test driver");
        let (entered_tx, entered_rx) = thread_channel::channel();
        let (release, released) = thread_channel::channel();
        let holder = thread::spawn(move || {
            domain.with_exclusive(|| {
                entered_tx.send(()).expect("observe driver gate");
                released
                    .recv_timeout(GUARD)
                    .expect("release finite driver gate");
            });
        });
        let hold = Self {
            release: Some(release),
            holder: Some(holder),
        };
        entered_rx
            .recv_timeout(GUARD)
            .expect("acquire finite driver gate");
        hold
    }

    fn release(mut self) {
        self.release
            .take()
            .expect("one release")
            .send(())
            .expect("gate alive");
        self.holder
            .take()
            .expect("one holder")
            .join()
            .expect("gate completed");
    }
}

impl Drop for DriverHold {
    fn drop(&mut self) {
        if let Some(release) = self.release.take() {
            let _ = release.send(());
        }
        if let Some(holder) = self.holder.take() {
            // Also releases/joins on assertion failure, without a second panic.
            let _ = holder.join();
        }
    }
}

struct PausedClock(bool);

impl PausedClock {
    fn new() -> Self {
        tokio::time::pause();
        Self(true)
    }

    fn resume(mut self) {
        tokio::time::resume();
        self.0 = false;
    }
}

impl Drop for PausedClock {
    fn drop(&mut self) {
        if self.0 {
            tokio::time::resume();
        }
    }
}

struct WireFixture {
    client_endpoint: quinn::Endpoint,
    server_endpoint: quinn::Endpoint,
    client: quinn::Connection,
    server: quinn::Connection,
    sender: NativeDatagramSender,
    client_send: quinn::SendStream,
    client_recv: quinn::RecvStream,
    server_send: quinn::SendStream,
    server_recv: quinn::RecvStream,
}

impl WireFixture {
    async fn new() -> Self {
        Self::new_with_queue(QUEUE_BYTES).await
    }

    async fn new_with_queue(queue_bytes: usize) -> Self {
        let client_tls = crate::transport::encrypted::test_client_tls_config();
        let server_tls = crate::transport::encrypted::test_server_tls_config();
        let mut client_crypto =
            quinn::crypto::rustls::QuicClientConfig::try_from(client_tls.rustls_config())
                .expect("client QUIC crypto");
        if let Some(secret) = client_tls.quic_initial_secret() {
            client_crypto.initial_packet_secret(secret);
        }
        let mut server_crypto =
            quinn::crypto::rustls::QuicServerConfig::try_from(server_tls.rustls_config())
                .expect("server QUIC crypto");
        if let Some(secret) = server_tls.quic_initial_secret() {
            server_crypto.initial_packet_secret(secret);
        }
        let mut transport = quinn::TransportConfig::default();
        transport
            .datagram_send_buffer_size(queue_bytes)
            // The finite offered workload is at most one full old send queue
            // plus one new message that itself fits that queue. Isolate send
            // custody from an independent receive-buffer eviction confound.
            .datagram_receive_buffer_size(Some(2 * queue_bytes))
            .congestion_controller_factory(Arc::new(
                super::super::InstrumentedBbrConfig::for_path(
                    &crate::transport::PathMetadata::default(),
                    crate::mux::MuxLimits::default().max_quic_loss_journal_bytes,
                ),
            ));
        let transport = Arc::new(transport);
        let mut server_config = quinn::ServerConfig::with_crypto(Arc::new(server_crypto));
        server_config.transport = transport.clone();
        let mut client_config = quinn::ClientConfig::new(Arc::new(client_crypto));
        client_config.transport_config(transport);
        let server_endpoint = quinn::Endpoint::server(
            server_config,
            "127.0.0.1:0".parse().expect("server address"),
        )
        .expect("server endpoint");
        let mut client_endpoint =
            quinn::Endpoint::client("127.0.0.1:0".parse().expect("client address"))
                .expect("client endpoint");
        client_endpoint.set_default_client_config(client_config);
        let (client, server) = timeout(GUARD, async {
            tokio::join!(
                async {
                    client_endpoint
                        .connect(
                            server_endpoint.local_addr().expect("bound server"),
                            &client_tls.quic_server_name_text().expect("server name"),
                        )
                        .expect("start connection")
                        .await
                        .expect("client connected")
                },
                async {
                    server_endpoint
                        .accept()
                        .await
                        .expect("incoming connection")
                        .await
                        .expect("server connected")
                },
            )
        })
        .await
        .expect("connection lifecycle guard");
        let (mut client_send, mut client_recv) = client.open_bi().await.expect("native stream");
        let request_stream_id = u64::from(client_send.id());
        assert_eq!(request_stream_id, 0, "one-byte quarter stream identity");
        let (server_send, server_recv) = timeout(GUARD, async {
            client_send
                .write_all(b"warm")
                .await
                .expect("warm stream write");
            let (mut tx, mut rx) = server.accept_bi().await.expect("accept stream");
            let mut bytes = [0; 4];
            rx.read_exact(&mut bytes)
                .await
                .expect("warm stream receipt");
            assert_eq!(&bytes, b"warm");
            tx.write_all(b"warm").await.expect("warm stream response");
            client_recv
                .read_exact(&mut bytes)
                .await
                .expect("warm response receipt");
            assert_eq!(&bytes, b"warm");
            (tx, rx)
        })
        .await
        .expect("warmup lifecycle guard");
        // No NativeDatagramHub is started: the peer below reads actual decrypted
        // native bytes. The sender is the production adapter, not a packet copy.
        let sender = NativeDatagramSender {
            ip_observation: Arc::new(std::sync::OnceLock::new()),
            connection: client.clone(),
            request_stream_id,
        };
        Self {
            client_endpoint,
            server_endpoint,
            client,
            server,
            sender,
            client_send,
            client_recv,
            server_send,
            server_recv,
        }
    }

    async fn close(self) {
        self.client_endpoint
            .close(0u32.into(), b"freshness diagnostic complete");
        self.server_endpoint
            .close(0u32.into(), b"freshness diagnostic complete");
        // Holding the native clock can inflate RTT and therefore the native
        // three-PTO closing timer beyond the operation watchdog. Observations
        // are already complete: advance only cleanup time automatically. This
        // finite guard allows 15 lifetime units for 3*(RTT + 4*RTTvar), one
        // extra unit for timer slack, and the existing real-operation guard.
        // It is a test watchdog, not a send/expiry or production parameter.
        let paused = PausedClock::new();
        let closing_guard = Duration::from_millis(u64::from(TTL_MS)) * 16 + GUARD;
        timeout(closing_guard, async {
            tokio::join!(
                self.client_endpoint.wait_idle(),
                self.server_endpoint.wait_idle()
            );
        })
        .await
        .expect("endpoint cleanup guard");
        paused.resume();
    }
}

impl Drop for WireFixture {
    fn drop(&mut self) {
        self.client_endpoint
            .close(0u32.into(), b"freshness fixture dropped");
        self.server_endpoint
            .close(0u32.into(), b"freshness fixture dropped");
    }
}

fn payload(id: u64, len: usize) -> Bytes {
    Bytes::from(
        (0..len)
            .map(|index| (id.wrapping_add(index as u64) % 251) as u8)
            .collect::<Vec<_>>(),
    )
}

fn frame(id: u64, len: usize) -> Frame {
    Frame::DatagramData {
        flow_id: FLOW,
        datagram_id: DatagramId(id),
        ttl_ms: TTL_MS,
        payload: payload(id, len),
    }
}

fn event(start: RuntimeInstant, case: &str, kind: &str, detail: serde_json::Value) {
    eprintln!(
        "{}",
        serde_json::json!({
            "fixture": "native_freshness", "case": case, "event": kind,
            "elapsed_ns": RuntimeInstant::now().duration_since(start).as_nanos(),
            "detail": detail,
        })
    );
}

async fn receive_exact(
    connection: &quinn::Connection,
    expected: &BTreeMap<u64, Bytes>,
    start: RuntimeInstant,
    case: &str,
) -> BTreeMap<u64, RuntimeInstant> {
    let mut partial = BTreeMap::<u64, Vec<Option<Bytes>>>::new();
    let mut complete = BTreeMap::new();
    while complete.len() < expected.len() {
        let mut wire = connection.read_datagram().await.expect("native receipt");
        let received_at = RuntimeInstant::now();
        assert!(wire.len() >= ENVELOPE_BYTES);
        assert_eq!(wire.get_u8(), 0, "actual request Quarter Stream ID");
        assert_eq!(wire.get_u8(), NATIVE_DATAGRAM_VERSION);
        assert_eq!(wire.get_u64(), FLOW.0);
        let id = wire.get_u64();
        let ttl_ms = wire.get_u32();
        let index = usize::from(wire.get_u16());
        let count = usize::from(wire.get_u16());
        let total = wire.get_u32() as usize;
        let wanted = expected
            .get(&id)
            .expect("only an admitted identity may arrive");
        assert!(
            !complete.contains_key(&id),
            "no duplicate completed identity"
        );
        assert_eq!(
            ttl_ms, TTL_MS,
            "opaque wire TTL remains unchanged before native expiry"
        );
        assert_eq!(total, wanted.len());
        assert!((1..=MAX_NATIVE_FRAGMENTS).contains(&count));
        assert!(index < count);
        let parts = partial.entry(id).or_insert_with(|| vec![None; count]);
        assert_eq!(parts.len(), count);
        assert!(parts[index].is_none(), "unique fragment receipt");
        event(
            start,
            case,
            "wire_fragment",
            serde_json::json!({
                "id": id, "fragment": index, "fragments": count, "wire_ttl_ms": ttl_ms,
                "payload_bytes": wire.len(), "total_payload_bytes": total,
            }),
        );
        parts[index] = Some(wire);
        if parts.iter().all(Option::is_some) {
            let reconstructed = parts
                .iter()
                .flat_map(|part| part.as_ref().unwrap().iter().copied())
                .collect::<Vec<_>>();
            assert_eq!(
                reconstructed.as_slice(),
                wanted.as_ref(),
                "complete payload identity"
            );
            complete.insert(id, received_at);
            partial.remove(&id);
            event(
                start,
                case,
                "unique_complete",
                serde_json::json!({"id": id}),
            );
        }
    }
    assert!(partial.is_empty());
    complete
}

#[tokio::test]
async fn native_expiry_adapter_before_at_after_original_deadline() {
    let ttl = Duration::from_millis(u64::from(TTL_MS));
    for multipart in [false, true] {
        for dwell in [ttl / 2, ttl, ttl + Duration::from_nanos(1)] {
            let fixture = WireFixture::new().await;
            let maximum = fixture
                .client
                .max_datagram_size()
                .expect("native negotiated");
            let len = if multipart { MULTIPART_BYTES } else { 64 };
            assert_eq!(len > maximum - ENVELOPE_BYTES, multipart);
            let hold = DriverHold::new(&fixture.client);
            let paused = PausedClock::new();
            let start = RuntimeInstant::now();
            let deadline = start + ttl;
            let case = format!(
                "boundary-{}-{}",
                if multipart { "multipart" } else { "single" },
                dwell.as_nanos()
            );
            let tx_before = fixture.client.stats().frame_tx.datagram;
            let empty_space = fixture.client.datagram_send_buffer_space();
            assert_eq!(
                fixture
                    .sender
                    .try_send_frame(&frame(1, len), CodecLimits::default(), deadline)
                    .expect("adapter acceptance"),
                NativeDatagramAdmission::Admitted
            );
            let queued_space = fixture.client.datagram_send_buffer_space();
            event(
                start,
                &case,
                "admitted",
                serde_json::json!({"id": 1, "space": queued_space}),
            );
            tokio::time::advance(dwell).await;
            assert_eq!(RuntimeInstant::now(), start + dwell);
            assert_eq!(
                fixture.client.stats().frame_tx.datagram,
                tx_before,
                "actual driver gate excludes packetization during residence"
            );
            assert_eq!(fixture.client.datagram_send_buffer_space(), queued_space);
            // A still caller-owned expired request cannot enter the same queue.
            assert_eq!(
                fixture
                    .sender
                    .try_send_frame(
                        &frame(2, len),
                        CodecLimits::default(),
                        RuntimeInstant::now()
                    )
                    .expect("explicit expired admission"),
                NativeDatagramAdmission::Expired
            );
            assert_eq!(fixture.client.datagram_send_buffer_space(), queued_space);
            event(
                start,
                &case,
                "release_driver",
                serde_json::json!({
                    "original_deadline_reached": RuntimeInstant::now() >= deadline,
                    "tx_datagrams": fixture.client.stats().frame_tx.datagram - tx_before,
                }),
            );
            hold.release();
            paused.resume();
            if dwell < ttl {
                let expected = BTreeMap::from([(1, payload(1, len))]);
                timeout(
                    GUARD,
                    receive_exact(&fixture.server, &expected, start, &case),
                )
                .await
                .expect("live accepted fragments received");
            } else {
                // DriverHold stopped timers too. Once released, capacity must recover
                // without another application send and without encoding old fragments.
                timeout(GUARD, async {
                    while fixture.client.datagram_send_buffer_space() != empty_space {
                        tokio::task::yield_now().await;
                    }
                })
                .await
                .expect("overdue queue cleanup after driver can run");
                assert_eq!(fixture.client.stats().frame_tx.datagram, tx_before);
                let read = fixture.server.read_datagram();
                tokio::pin!(read);
                assert!(
                    futures::poll!(&mut read).is_pending(),
                    "expired identity did not arrive"
                );
                event(
                    start,
                    &case,
                    "expired_custody_reclaimed",
                    serde_json::json!({"space": empty_space}),
                );
            }
            assert!(fixture.client.close_reason().is_none());
            fixture.close().await;
        }
    }
}

#[tokio::test]
async fn native_expiry_adapter_pressure_reclaims_old_custody_for_fresh_and_control() {
    for multipart in [false, true] {
        let mut fixture = WireFixture::new().await;
        let len = if multipart { MULTIPART_BYTES } else { 64 };
        let hold = DriverHold::new(&fixture.client);
        let paused = PausedClock::new();
        let start = RuntimeInstant::now();
        let deadline = start + Duration::from_millis(u64::from(TTL_MS));
        let case = if multipart {
            "pressure-multipart"
        } else {
            "pressure-single"
        };
        let empty_space = fixture.client.datagram_send_buffer_space();
        let tx_before = fixture.client.stats().frame_tx.datagram;
        // B payload bytes plus real fragment envelopes/entry metadata exceed
        // B even in an empty queue; all fragments must be refused together.
        assert_eq!(
            fixture
                .sender
                .try_send_frame(
                    &frame(u64::MAX - 1, QUEUE_BYTES),
                    CodecLimits::default(),
                    deadline
                )
                .expect("oversized whole native batch"),
            NativeDatagramAdmission::QueueTooSmall
        );
        assert_eq!(fixture.client.datagram_send_buffer_space(), empty_space);
        assert_eq!(
            fixture
                .sender
                .try_send_frame(&frame(1, len), CodecLimits::default(), deadline)
                .expect("first native admission"),
            NativeDatagramAdmission::Admitted
        );
        let after_first = fixture.client.datagram_send_buffer_space();
        assert!(
            after_first > 0,
            "measure unsaturated exact queue accounting"
        );
        let entry_cost = empty_space - after_first;
        let capacity_count = QUEUE_BYTES / entry_cost;
        assert!(capacity_count > 0 && capacity_count <= QUEUE_BYTES / len);
        let mut expected = BTreeMap::from([(1, payload(1, len))]);
        for id in 2..=capacity_count as u64 {
            assert_eq!(
                fixture
                    .sender
                    .try_send_frame(&frame(id, len), CodecLimits::default(), deadline)
                    .expect("bounded burst admission"),
                NativeDatagramAdmission::Admitted
            );
            expected.insert(id, payload(id, len));
        }
        let fresh_id = capacity_count as u64 + 1;
        let queued_space = fixture.client.datagram_send_buffer_space();
        assert_eq!(
            fixture
                .sender
                .try_send_frame(&frame(fresh_id, len), CodecLimits::default(), deadline)
                .expect("whole-message over-capacity refusal"),
            NativeDatagramAdmission::Blocked
        );
        assert_eq!(fixture.client.datagram_send_buffer_space(), queued_space);
        event(
            start,
            case,
            "minimum_burst_exceeds_capacity",
            serde_json::json!({
                "queue_bytes": QUEUE_BYTES, "accounted_message_bytes": entry_cost,
                "admitted_messages": capacity_count, "offered_messages": capacity_count + 1,
                "refused_id": fresh_id,
            }),
        );
        tokio::time::advance(Duration::from_millis(u64::from(TTL_MS)) + Duration::from_nanos(1))
            .await;
        assert_eq!(fixture.client.stats().frame_tx.datagram, tx_before);
        assert_eq!(fixture.client.datagram_send_buffer_space(), queued_space);
        let fresh_deadline = RuntimeInstant::now() + Duration::from_millis(u64::from(TTL_MS));
        assert_eq!(
            fixture
                .sender
                .try_send_frame(
                    &frame(fresh_id, len),
                    CodecLimits::default(),
                    fresh_deadline
                )
                .expect("fresh identity beside expired accepted bytes"),
            NativeDatagramAdmission::Blocked
        );
        // Native DATAGRAM capacity does not consume this established stream's
        // send credit. This is native reliable control, not MPP PING/PONG.
        {
            let write = fixture.client_send.write_all(b"control");
            tokio::pin!(write);
            assert!(matches!(
                futures::poll!(&mut write),
                std::task::Poll::Ready(Ok(()))
            ));
        }
        assert_eq!(
            RuntimeInstant::now(),
            fresh_deadline - Duration::from_millis(u64::from(TTL_MS))
        );
        event(
            start,
            case,
            "fresh_refused_control_buffered",
            serde_json::json!({"id": fresh_id}),
        );
        // Every old identity expires before the driver resumes. Only fresh may arrive.
        expected.clear();
        expected.insert(fresh_id, payload(fresh_id, len));
        hold.release();
        paused.resume();
        timeout(GUARD, async {
            while fixture.client.datagram_send_buffer_space() != empty_space {
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("old custody releases without a new application send");
        assert_eq!(fixture.client.stats().frame_tx.datagram, tx_before);
        let sender = fixture.sender.clone();
        let peer = fixture.server.clone();
        let (received, admitted_at, control_at) = timeout(GUARD, async {
            tokio::join!(
                receive_exact(&peer, &expected, start, case),
                async {
                    loop {
                        match sender
                            .try_send_frame(
                                &frame(fresh_id, len),
                                CodecLimits::default(),
                                fresh_deadline,
                            )
                            .expect("fresh request retry at native admission boundary")
                        {
                            NativeDatagramAdmission::Admitted => {
                                event(
                                    start,
                                    case,
                                    "fresh_admitted",
                                    serde_json::json!({"id": fresh_id}),
                                );
                                break RuntimeInstant::now();
                            }
                            NativeDatagramAdmission::Blocked => tokio::task::yield_now().await,
                            other => panic!("unexpected fresh admission: {other:?}"),
                        }
                    }
                },
                async {
                    let mut bytes = [0; 7];
                    fixture
                        .server_recv
                        .read_exact(&mut bytes)
                        .await
                        .expect("control receive");
                    assert_eq!(&bytes, b"control");
                    fixture
                        .server_send
                        .write_all(&bytes)
                        .await
                        .expect("control echo");
                    fixture
                        .client_recv
                        .read_exact(&mut bytes)
                        .await
                        .expect("control roundtrip");
                    assert_eq!(&bytes, b"control");
                    event(start, case, "control_roundtrip", serde_json::json!({}));
                    RuntimeInstant::now()
                },
            )
        })
        .await
        .expect("fresh identity and reliable control must settle after old expiry");
        let fragment_payload = fixture.client.max_datagram_size().unwrap() - ENVELOPE_BYTES;
        let expected_fragments = len.max(1).div_ceil(fragment_payload) as u64;
        assert_eq!(
            fixture.client.stats().frame_tx.datagram - tx_before,
            expected_fragments,
            "only the fresh identity may produce native DATAGRAM frames"
        );
        {
            let read = fixture.server.read_datagram();
            tokio::pin!(read);
            assert!(
                futures::poll!(&mut read).is_pending(),
                "no extra old fragment queued"
            );
        }
        assert!(admitted_at <= received[&fresh_id]);
        assert!(
            received[&fresh_id] < fresh_deadline,
            "useful fresh native receipt"
        );
        assert!(control_at < fresh_deadline);
        assert!(fixture.client.close_reason().is_none());
        fixture.close().await;
    }
}

#[tokio::test(flavor = "current_thread")]
async fn observed_adapter_charge_matches_actual_native_preflight_and_keeps_geometry_scope() {
    let fixture = WireFixture::new().await;
    let deadline = RuntimeInstant::now() + Duration::from_millis(u64::from(TTL_MS));
    let limits = CodecLimits::default();
    let geometry = fixture.sender.encoding_geometry(limits).unwrap();
    let cursor = geometry.sizing_capacity().clone();
    assert_eq!(
        geometry
            .plan(1, &fixture.server.datagram_capacity_cursor())
            .unwrap_err(),
        NativeDatagramPlanRefusal::WrongConnection
    );

    // Existing fixture budget is 4096. The encoded multipart message plus
    // native timed metadata cannot fit even when its queue is empty.
    let before = fixture.client.datagram_send_buffer_space();
    let rejected = fixture
        .sender
        .try_send_frame_observed(&frame(100, QUEUE_BYTES), limits, deadline)
        .unwrap();
    assert_eq!(rejected.admission, NativeDatagramAdmission::QueueTooSmall);
    let rejected_geometry = rejected.geometry.as_ref().unwrap();
    let plan = rejected_geometry
        .plan(QUEUE_BYTES, rejected_geometry.sizing_capacity())
        .unwrap();
    assert_eq!(rejected.charge, Some(plan.timed_charge()));
    assert!(rejected.charge.unwrap().bytes().unwrap() > QUEUE_BYTES);
    assert_eq!(
        fixture.client.datagram_send_buffer_space(),
        before,
        "failed native batch queues nothing"
    );
    assert!(rejected.capacity.as_ref().unwrap().same_connection(&cursor));
    assert!(
        rejected
            .capacity
            .as_ref()
            .unwrap()
            .same_capability(rejected_geometry.sizing_capacity())
    );

    // Current-thread synchronous calls give the real native driver no poll
    // between these atomic operations. No clock or socket gate is required.
    let large_payload = 1024; // Fixture payload; actual charge includes all envelopes/metadata.
    let small_charge = geometry
        .plan(0, &cursor)
        .unwrap()
        .timed_charge()
        .bytes()
        .unwrap();
    let large_charge = geometry
        .plan(large_payload, &cursor)
        .unwrap()
        .timed_charge()
        .bytes()
        .unwrap();
    assert!(
        QUEUE_BYTES % large_charge >= small_charge,
        "fixture leaves room for a smaller demand"
    );
    let mut blocked = None;
    for id in 0..=QUEUE_BYTES {
        let result = fixture
            .sender
            .try_send_frame_observed(&frame(id as u64, large_payload), limits, deadline)
            .unwrap();
        if result.admission == NativeDatagramAdmission::Blocked {
            blocked = Some(result);
            break;
        }
        assert_eq!(result.admission, NativeDatagramAdmission::Admitted);
        assert!(result.charge.is_none(), "success is not negative evidence");
    }
    let blocked = blocked.expect("finite configured queue fills");
    let geometry = blocked.geometry.as_ref().unwrap();
    let plan = geometry
        .plan(large_payload, geometry.sizing_capacity())
        .unwrap();
    assert_eq!(blocked.charge, Some(plan.timed_charge()));
    assert!(blocked.charge.unwrap().bytes().unwrap() <= QUEUE_BYTES);
    let before = fixture.client.datagram_send_buffer_space();
    let again = fixture
        .sender
        .try_send_frame_observed(&frame(200, large_payload), limits, deadline)
        .unwrap();
    assert_eq!(again.admission, NativeDatagramAdmission::Blocked);
    assert_eq!(
        again.capacity, blocked.capacity,
        "failed attempt is not native progress"
    );
    assert_eq!(again.charge, blocked.charge);
    assert_eq!(fixture.client.datagram_send_buffer_space(), before);

    let smaller = fixture
        .sender
        .try_send_frame_observed(&frame(204, 0), limits, deadline)
        .unwrap();
    assert_eq!(
        smaller.admission,
        NativeDatagramAdmission::Admitted,
        "a shared byte threshold must leave smaller actual demands eligible"
    );
    assert_eq!(
        blocked.capacity.as_ref().unwrap().current().unwrap(),
        *blocked.capacity.as_ref().unwrap(),
        "admission consumes space but is not release progress"
    );
    let larger = fixture
        .sender
        .try_send_frame_observed(&frame(205, large_payload + 1), limits, deadline)
        .unwrap();
    assert_eq!(larger.admission, NativeDatagramAdmission::Blocked);
    assert_eq!(larger.capacity, blocked.capacity);
    assert!(larger.charge.unwrap().bytes().unwrap() >= blocked.charge.unwrap().bytes().unwrap());

    let codec_refusal = fixture
        .sender
        .try_send_frame_observed(
            &frame(201, 2),
            CodecLimits {
                max_payload_bytes: 1,
                ..limits
            },
            deadline,
        )
        .unwrap();
    assert_eq!(codec_refusal.admission, NativeDatagramAdmission::TooLarge);
    assert!(codec_refusal.charge.is_none());
    assert!(codec_refusal.capacity.is_none());
    let expired = fixture
        .sender
        .try_send_frame_observed(&frame(202, 0), limits, RuntimeInstant::now())
        .unwrap();
    assert_eq!(expired.admission, NativeDatagramAdmission::Expired);
    assert!(expired.charge.is_none());
    assert!(expired.capacity.is_none());
    let ordinary = fixture
        .sender
        .try_send_frame(&frame(203, large_payload), limits, deadline)
        .unwrap();
    assert_eq!(
        ordinary,
        NativeDatagramAdmission::Blocked,
        "plain API retains its outcome"
    );
    fixture.close().await;
    assert!(
        geometry.sizing_capacity().current().is_err(),
        "retained geometry observes its exact native termination"
    );
}

#[path = "tests_native_geometry_cost.rs"]
mod geometry_cost;
