use super::*;
use crate::model::capacity::{
    MAX_RELIABLE_SERVICE_QUANTUM_BYTES, PATH_OPEN_SCORE_BYTES,
    adaptive_reliable_relay_reinjection_bytes, data_level_service_window_bytes,
    reliable_bulk_carrier_feed_quantum_bytes, reliable_bulk_product_windows,
    reliable_product_feedback_window_bytes, reliable_product_recovery_window_bytes,
    reliable_relay_buffer_len,
};
use crate::model::path::{CarrierPathInstanceId, RelayPathInstance, RelayPathKey};
use crate::model::timing::{reliable_data_retransmission_interval, transport_pto_from_snapshot};
use crate::model::work::{
    ReliableReinjectionTargetWork, reliable_critical_tail_reinjection_limit_bytes,
    reliable_reinjection_service_limit_bytes,
};
use crate::mux::MuxLimits;
use crate::protocol::frame::reliable_stream_frame_extent;
use crate::protocol::{PathId, StreamId, UnderlayProtocol};
use crate::runtime::stream::reliable_stream_recv_progress_interval;
use crate::scheduler::TrafficClass;
use std::collections::VecDeque;
use std::io::IoSlice;
use std::pin::Pin;
use std::task::{Context, Poll};
use tokio::io::AsyncWrite;

struct ChunkedSourceProbe {
    position: usize,
    end: usize,
    chunk_bytes: usize,
    read_limit: usize,
    pending_once: bool,
}

impl tokio::io::AsyncRead for ChunkedSourceProbe {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        output: &mut tokio::io::ReadBuf<'_>,
    ) -> Poll<std::io::Result<()>> {
        assert!(output.remaining() > 0);
        assert!(output.remaining() <= self.read_limit);
        if self.pending_once {
            self.pending_once = false;
            cx.waker().wake_by_ref();
            return Poll::Pending;
        }
        let read = output
            .remaining()
            .min(self.chunk_bytes)
            .min(self.end - self.position);
        for (index, byte) in output.initialize_unfilled_to(read).iter_mut().enumerate() {
            *byte = ((self.position + index) % 251) as u8;
        }
        output.advance(read);
        self.position += read;
        Poll::Ready(Ok(()))
    }
}

fn assert_source_payload(payload: &Bytes, start: usize) {
    assert!(
        payload
            .iter()
            .enumerate()
            .all(|(offset, byte)| *byte == ((start + offset) % 251) as u8)
    );
}

#[tokio::test]
async fn successful_source_read_transfers_length_but_preserves_private_fill_capacity() {
    use crate::mux::stream::ReliableSendStream;
    use crate::runtime::sender::{
        ReliableRelaySenderQueue, reliable_relay_sender_queue_read_budget,
    };

    let send_stream = ReliableSendStream::new(StreamId(7), MuxLimits::default());
    let queue = ReliableRelaySenderQueue::default();
    for grant in [1, 16, 64] {
        let mut source = ChunkedSourceProbe {
            position: 0,
            end: 128,
            chunk_bytes: 16,
            read_limit: grant,
            pending_once: false,
        };
        let mut buffer = bytes::BytesMut::with_capacity(64);
        let capacity = buffer.capacity();
        let (read, payload) = read_reliable_relay_payload(&mut source, &mut buffer, grant, 64)
            .await
            .expect("first source read");
        let payload = payload.expect("positive source read");
        assert!(read > 0);
        assert_source_payload(&payload, 0);
        assert_eq!(buffer.len(), 0);
        assert_eq!(read + buffer.capacity(), capacity);
        assert_eq!(payload.as_ptr() as usize + read, buffer.as_ptr() as usize);
        assert_eq!(
            reliable_relay_sender_queue_read_budget(&send_stream, &queue, 64, buffer.len()),
            0,
            "the former secondary budget cannot admit a read",
        );
        assert!(
            reliable_relay_sender_queue_read_budget(&send_stream, &queue, 64, buffer.capacity())
                > 0,
            "source credit and private fill capacity still permit progress",
        );
        assert!(source.position < source.end, "an empty buffer is not EOF");
    }
}

#[derive(Clone, Copy)]
struct SourceAllocationInterval {
    start: usize,
    end: usize,
}

impl SourceAllocationInterval {
    fn observe(
        live: &mut Vec<Self>,
        start: *const u8,
        buffer: &bytes::BytesMut,
        payload_bytes: usize,
    ) {
        // After split_to(read), the payload starts at the read's old cursor and
        // BytesMut owns the contiguous unused suffix of that same allocation.
        let start = start as usize;
        let end = buffer.as_ptr() as usize + buffer.capacity();
        if !live.iter().any(|old| old.start <= start && end <= old.end) {
            assert!(live.iter().all(|old| old.end <= start || end <= old.start));
            live.push(Self { start, end });
        }
        let backing_bytes: usize = live.iter().map(|region| region.end - region.start).sum();
        let largest = live
            .iter()
            .map(|region| region.end - region.start)
            .max()
            .unwrap();
        // With all payloads retained, exhausted older allocations are full.
        // Only the current allocation may have unused capacity. This does not
        // claim a bound for sparse ACKs that release interior payload slices.
        assert!(backing_bytes <= payload_bytes + largest);
    }
}

async fn check_retained_source_packing(
    initial_capacity: usize,
    chunk: usize,
    grants_and_maxima: &[(usize, usize)],
) {
    let mut source = ChunkedSourceProbe {
        position: 0,
        end: 128 * chunk + 7,
        chunk_bytes: chunk,
        read_limit: 0,
        pending_once: false,
    };
    let mut buffer = bytes::BytesMut::with_capacity(initial_capacity);
    let mut allocations = Vec::new();
    let mut retained = Vec::new();
    let mut read_index = 0;
    loop {
        let (grant, maximum) = grants_and_maxima[read_index % grants_and_maxima.len()];
        read_index += 1;
        source.read_limit = grant;
        let before = source.position;
        let capacity_before = buffer.capacity();
        let (read, payload) = read_reliable_relay_payload(&mut source, &mut buffer, grant, maximum)
            .await
            .unwrap();
        assert!(buffer.is_empty());
        assert!(read <= grant);
        assert_eq!(source.position, before + read);
        if capacity_before == 0 {
            // Refill follows source capacity, even when the current grant is
            // smaller; the producer still receives only the granted read limit.
            assert!(read + buffer.capacity() >= maximum.max(grant).max(1));
        } else {
            // A changed grant or source maximum cannot cause early replacement.
            assert_eq!(read + buffer.capacity(), capacity_before);
        }
        let Some(payload) = payload else {
            assert_eq!(read, 0);
            assert_eq!(source.position, source.end, "zero read must be actual EOF");
            SourceAllocationInterval::observe(
                &mut allocations,
                buffer.as_ptr(),
                &buffer,
                source.position,
            );
            break;
        };
        assert!(read > 0);
        assert_eq!(payload.len(), read);
        assert_source_payload(&payload, before);
        assert_eq!(payload.as_ptr() as usize + read, buffer.as_ptr() as usize);
        SourceAllocationInterval::observe(
            &mut allocations,
            payload.as_ptr(),
            &buffer,
            source.position,
        );
        retained.push(payload);
    }
    let mut offset = 0;
    for payload in &retained {
        assert_source_payload(payload, offset);
        offset += payload.len();
    }
    assert_eq!(offset, source.end);
}

#[tokio::test]
async fn reliable_source_retained_reads_pack_shared_allocations() {
    const CEILING: usize = 512 * 1024;
    for chunk in [12 * 1024, 16 * 1024] {
        for initial_capacity in [0, PATH_OPEN_SCORE_BYTES, CEILING] {
            // Small admission grants and short source reads under large grants
            // must both consume existing spare capacity before replacement.
            for (grant, maximum) in [(chunk, chunk), (chunk, CEILING), (CEILING, CEILING)] {
                check_retained_source_packing(initial_capacity, chunk, &[(grant, maximum)]).await;
            }
        }
        check_retained_source_packing(
            PATH_OPEN_SCORE_BYTES,
            chunk,
            &[
                (6_000, CEILING),
                (16 * 1024, 64 * 1024),
                (64 * 1024, CEILING),
                (3 * 1024, PATH_OPEN_SCORE_BYTES),
            ],
        )
        .await;
    }
}

#[tokio::test]
async fn reliable_source_pending_cancellation_preserves_bytes_and_actual_eof() {
    let mut source = ChunkedSourceProbe {
        position: 0,
        end: 37,
        chunk_bytes: 16,
        read_limit: 16,
        pending_once: false,
    };
    let mut buffer = bytes::BytesMut::new();
    let mut retained = Vec::new();
    for (grant, maximum) in [(16, 0), (3, 128)] {
        source.read_limit = grant;
        source.pending_once = true;
        let before = source.position;
        // Cancel once with zero initial capacity, then after the first payload
        // exhausts its allocation while remaining owned by the caller.
        assert_eq!(buffer.capacity(), 0);
        let mut read = Box::pin(read_reliable_relay_payload(
            &mut source,
            &mut buffer,
            grant,
            maximum,
        ));
        let mut cx = Context::from_waker(std::task::Waker::noop());
        assert!(std::future::Future::poll(read.as_mut(), &mut cx).is_pending());
        drop(read);
        assert_eq!(source.position, before);
        assert!(buffer.is_empty());
        let reserved_capacity = buffer.capacity();
        assert!(reserved_capacity >= maximum.max(grant));
        // Cancellation may retain newly allocated spare. A larger subsequent
        // source maximum must reuse it while the smaller grant bounds input.
        let (read, payload) =
            read_reliable_relay_payload(&mut source, &mut buffer, grant, maximum.max(grant) * 2)
                .await
                .unwrap();
        assert!(read > 0 && read <= grant);
        assert_eq!(source.position, before + read);
        assert_eq!(read + buffer.capacity(), reserved_capacity);
        retained.push(payload.unwrap());
    }
    source.read_limit = 7;
    loop {
        let before = source.position;
        let (read, payload) = read_reliable_relay_payload(&mut source, &mut buffer, 7, 7)
            .await
            .unwrap();
        assert!(read <= 7);
        assert_eq!(source.position, before + read);
        if let Some(payload) = payload {
            assert!(read > 0);
            retained.push(payload);
        } else {
            assert_eq!(read, 0);
            assert_eq!(source.position, source.end);
            break;
        }
    }
    let mut offset = 0;
    for payload in &retained {
        assert_source_payload(payload, offset);
        offset += payload.len();
    }
    assert_eq!(offset, source.end);
}

#[derive(Default)]
struct VectoredWriteProbe {
    bytes: Vec<u8>,
    scalar_writes: usize,
    vectored_writes: usize,
    flushes: usize,
    max_write_bytes: Option<usize>,
    yield_between_writes: bool,
    yield_next: bool,
}

impl AsyncWrite for VectoredWriteProbe {
    fn poll_write(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<std::io::Result<usize>> {
        if self.yield_next {
            self.yield_next = false;
            cx.waker().wake_by_ref();
            return Poll::Pending;
        }
        self.yield_next = self.yield_between_writes;
        self.scalar_writes = self.scalar_writes.saturating_add(1);
        let written = self.max_write_bytes.unwrap_or(buf.len()).min(buf.len());
        self.bytes.extend_from_slice(&buf[..written]);
        Poll::Ready(Ok(written))
    }

    fn poll_flush(mut self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<std::io::Result<()>> {
        self.flushes = self.flushes.saturating_add(1);
        Poll::Ready(Ok(()))
    }

    fn poll_shutdown(self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<std::io::Result<()>> {
        Poll::Ready(Ok(()))
    }

    fn poll_write_vectored(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        bufs: &[IoSlice<'_>],
    ) -> Poll<std::io::Result<usize>> {
        if self.yield_next {
            self.yield_next = false;
            cx.waker().wake_by_ref();
            return Poll::Pending;
        }
        self.yield_next = self.yield_between_writes;
        self.vectored_writes = self.vectored_writes.saturating_add(1);
        let total: usize = bufs.iter().map(|slice| slice.len()).sum();
        let written = self.max_write_bytes.unwrap_or(total).min(total);
        let mut remaining = written;
        for slice in bufs {
            let take = remaining.min(slice.len());
            self.bytes.extend_from_slice(&slice[..take]);
            remaining -= take;
        }
        Poll::Ready(Ok(written))
    }

    fn is_write_vectored(&self) -> bool {
        true
    }
}

#[tokio::test]
async fn delivered_payload_write_preserves_partial_cursor_across_pending() {
    for chunks in [
        vec![Bytes::from_static(b"abcdefghijkl")],
        vec![Bytes::from_static(b"abcd"), Bytes::from_static(b"efghijkl")],
    ] {
        let mut writer = VectoredWriteProbe {
            max_write_bytes: Some(3),
            yield_between_writes: true,
            ..VectoredWriteProbe::default()
        };
        assert_eq!(
            write_delivered_payloads(&mut writer, &chunks)
                .await
                .unwrap(),
            12
        );
        assert_eq!(writer.bytes, b"abcdefghijkl");
        assert_eq!(writer.scalar_writes + writer.vectored_writes, 4);
        // Partial sink acceptance does not mutate/release the owned batch.
        assert_eq!(chunks.iter().map(Bytes::len).sum::<usize>(), 12);
    }
}

fn attributed_stream_data(
    path: RelayPathInstance,
    stream_id: StreamId,
    offset: u64,
    payload: &'static [u8],
) -> (RelayPathInstance, Frame) {
    (
        path,
        Frame::StreamData {
            stream_id,
            offset,
            payload: Bytes::from_static(payload),
        },
    )
}

fn attributed_stream_data_extent(
    item: &(RelayPathInstance, Frame),
) -> Option<(StreamId, u64, usize)> {
    match &item.1 {
        Frame::StreamData {
            stream_id,
            offset,
            payload,
        } => Some((*stream_id, *offset, payload.len())),
        _ => None,
    }
}

#[tokio::test]
async fn ready_stream_data_batch_preserves_attribution_boundaries_and_vectored_delivery() {
    let stream_id = StreamId(700);
    let tcp_path = RelayPathInstance {
        key: RelayPathKey {
            underlay: UnderlayProtocol::Tcp,
            index: 0,
        },
        path_instance_id: CarrierPathInstanceId::from_raw(70),
        attachment_id: 700,
    };
    let udp_path = RelayPathInstance {
        key: RelayPathKey {
            underlay: UnderlayProtocol::Udp,
            index: 1,
        },
        path_instance_id: CarrierPathInstanceId::from_raw(71),
        attachment_id: 701,
    };
    let first = attributed_stream_data(tcp_path, stream_id, 0, b"abcd");
    let mut queued = VecDeque::from([
        attributed_stream_data(udp_path, stream_id, 4, b"efgh"),
        attributed_stream_data(tcp_path, stream_id, 8, b"ijkl"),
        (
            udp_path,
            Frame::StreamFin {
                stream_id,
                final_offset: 12,
            },
        ),
        attributed_stream_data(tcp_path, stream_id, 12, b"must-not-cross-fin"),
    ]);
    let ready_items = queued.len();
    let mut batch = ReadyStreamDataBatch::new();
    let deferred = collect_ready_stream_data_batch(
        &mut batch,
        first,
        ReadyStreamDataBatchBounds {
            stream_id,
            receive_frontier: 0,
            receive_limit: 12,
            payload_limit: 12,
            ready_items,
        },
        || queued.pop_front(),
        attributed_stream_data_extent,
    );

    assert_eq!(batch.len(), 3);
    assert_eq!(batch.payload_bytes(), 12);
    assert!(
        batch.items_spilled(),
        "a real multi-frame batch grows reusable item storage once"
    );
    let retained_item_capacity = batch.item_capacity();
    assert!(matches!(
        deferred,
        Some((
            path,
            Frame::StreamFin {
                stream_id: received_stream_id,
                final_offset: 12,
            },
        )) if path == udp_path && received_stream_id == stream_id
    ));
    assert_eq!(
        queued.len(),
        1,
        "the collector must stop polling at the first boundary"
    );

    let mut recv_stream = ReliableRecvStream::new(stream_id, MuxLimits::default());
    let mut writer = VectoredWriteProbe::default();
    let mut observed_paths = Vec::new();
    let applied = apply_ready_stream_data_batch(
        &mut recv_stream,
        &mut batch,
        ReadyStreamDataDirection::ClientDownload,
        false,
        |recv_stream, (path, frame)| {
            observed_paths.push(path);
            let Frame::StreamData {
                stream_id: received_stream_id,
                offset,
                payload,
            } = frame
            else {
                unreachable!("collector admitted only STREAM_DATA");
            };
            assert_eq!(received_stream_id, stream_id);
            recv_stream
                .receive_data(offset, payload)
                .map_err(RuntimeError::Stream)
        },
    );
    assert!(!applied.has_apply_error());
    assert_eq!(recv_stream.next_offset(), 12);
    assert!(
        writer.bytes.is_empty(),
        "the synchronous phase must not take local-I/O ownership"
    );
    let written = write_applied_ready_stream_data_batch(&mut writer, &mut batch, applied)
        .await
        .expect("apply and write ready data");

    assert_eq!(observed_paths, vec![tcp_path, udp_path, tcp_path]);
    assert_eq!(written, 12);
    assert_eq!(writer.bytes, b"abcdefghijkl");
    assert_eq!(writer.scalar_writes, 0);
    assert_eq!(writer.vectored_writes, 1);
    assert_eq!(writer.flushes, 1);
    assert!(batch.items_spilled());
    assert_eq!(batch.item_capacity(), retained_item_capacity);
    assert!(
        !batch.delivered_spilled(),
        "the existing eight-iovec span keeps this delivered batch inline"
    );

    let first = attributed_stream_data(udp_path, stream_id, 12, b"mnop");
    let mut queued = VecDeque::from([attributed_stream_data(tcp_path, stream_id, 16, b"qrst")]);
    let deferred = collect_ready_stream_data_batch(
        &mut batch,
        first,
        ReadyStreamDataBatchBounds {
            stream_id,
            receive_frontier: 12,
            receive_limit: 20,
            payload_limit: 8,
            ready_items: queued.len(),
        },
        || queued.pop_front(),
        attributed_stream_data_extent,
    );
    assert!(deferred.is_none());
    assert_eq!(
        batch.item_capacity(),
        retained_item_capacity,
        "later batches reuse the relay-lifetime allocation"
    );
    apply_and_write_ready_stream_data_batch(
        &mut writer,
        &mut recv_stream,
        &mut batch,
        ReadyStreamDataDirection::ServerUpload,
        false,
        |recv_stream, (_, frame)| {
            let Frame::StreamData {
                offset, payload, ..
            } = frame
            else {
                unreachable!("collector admitted only STREAM_DATA");
            };
            recv_stream
                .receive_data(offset, payload)
                .map_err(RuntimeError::Stream)
        },
    )
    .await
    .expect("reuse batch for server-upload direction");
    assert_eq!(recv_stream.next_offset(), 20);
    assert_eq!(writer.bytes, b"abcdefghijklmnopqrst");
    assert_eq!(writer.scalar_writes, 0);
    assert_eq!(writer.vectored_writes, 2);
    assert_eq!(writer.flushes, 2);

    let first = attributed_stream_data(tcp_path, stream_id, 20, b"uvwx");
    let mut queued = VecDeque::from([attributed_stream_data(udp_path, stream_id, 24, b"yz12")]);
    let deferred = collect_ready_stream_data_batch(
        &mut batch,
        first,
        ReadyStreamDataBatchBounds {
            stream_id,
            receive_frontier: 20,
            receive_limit: 28,
            payload_limit: 8,
            ready_items: queued.len(),
        },
        || queued.pop_front(),
        attributed_stream_data_extent,
    );
    assert!(deferred.is_none());
    let mut applied = 0usize;
    let applied_batch = apply_ready_stream_data_batch(
        &mut recv_stream,
        &mut batch,
        ReadyStreamDataDirection::ServerUpload,
        false,
        |recv_stream, (_, frame)| {
            applied = applied.saturating_add(1);
            if applied == 2 {
                return Err(RuntimeError::Protocol("synthetic later-frame failure"));
            }
            let Frame::StreamData {
                offset, payload, ..
            } = frame
            else {
                unreachable!("collector admitted only STREAM_DATA");
            };
            recv_stream
                .receive_data(offset, payload)
                .map_err(RuntimeError::Stream)
        },
    );
    assert!(
        applied_batch.has_apply_error(),
        "the synchronous phase exposes a deferred later-frame failure"
    );
    assert_eq!(
        writer.bytes, b"abcdefghijklmnopqrst",
        "an applied prefix remains pending until the write phase"
    );
    let error = write_applied_ready_stream_data_batch(&mut writer, &mut batch, applied_batch)
        .await
        .expect_err("later apply failure remains terminal");
    assert!(matches!(
        error,
        RuntimeError::Protocol("synthetic later-frame failure")
    ));
    assert_eq!(
        recv_stream.next_offset(),
        24,
        "only successfully applied prefix state commits"
    );
    assert_eq!(
        writer.bytes, b"abcdefghijklmnopqrstuvwx",
        "already committed receive state is written before surfacing a later error"
    );
    assert_eq!(writer.scalar_writes, 1);
    assert_eq!(writer.vectored_writes, 2);
    assert_eq!(writer.flushes, 3);
}

#[test]
fn ready_stream_data_batch_stops_at_every_geometry_and_resource_boundary() {
    #[derive(Clone, Copy)]
    struct Case {
        name: &'static str,
        next_stream_id: StreamId,
        next_offset: u64,
        next_payload: &'static [u8],
        receive_limit: u64,
        payload_limit: usize,
    }

    let stream_id = StreamId(701);
    let path = RelayPathInstance {
        key: RelayPathKey {
            underlay: UnderlayProtocol::Udp,
            index: 0,
        },
        path_instance_id: CarrierPathInstanceId::from_raw(72),
        attachment_id: 702,
    };
    for case in [
        Case {
            name: "gap",
            next_stream_id: stream_id,
            next_offset: 5,
            next_payload: b"efgh",
            receive_limit: u64::MAX,
            payload_limit: 64,
        },
        Case {
            name: "overlap",
            next_stream_id: stream_id,
            next_offset: 3,
            next_payload: b"efgh",
            receive_limit: u64::MAX,
            payload_limit: 64,
        },
        Case {
            name: "different stream",
            next_stream_id: StreamId(702),
            next_offset: 4,
            next_payload: b"efgh",
            receive_limit: u64::MAX,
            payload_limit: 64,
        },
        Case {
            name: "empty payload",
            next_stream_id: stream_id,
            next_offset: 4,
            next_payload: b"",
            receive_limit: u64::MAX,
            payload_limit: 64,
        },
        Case {
            name: "flow or FIN limit",
            next_stream_id: stream_id,
            next_offset: 4,
            next_payload: b"efgh",
            receive_limit: 7,
            payload_limit: 64,
        },
        Case {
            name: "byte limit",
            next_stream_id: stream_id,
            next_offset: 4,
            next_payload: b"efgh",
            receive_limit: u64::MAX,
            payload_limit: 7,
        },
    ] {
        let first = attributed_stream_data(path, stream_id, 0, b"abcd");
        let mut queued = VecDeque::from([attributed_stream_data(
            path,
            case.next_stream_id,
            case.next_offset,
            case.next_payload,
        )]);
        let mut batch = ReadyStreamDataBatch::new();
        let deferred = collect_ready_stream_data_batch(
            &mut batch,
            first,
            ReadyStreamDataBatchBounds {
                stream_id,
                receive_frontier: 0,
                receive_limit: case.receive_limit,
                payload_limit: case.payload_limit,
                ready_items: queued.len(),
            },
            || queued.pop_front(),
            attributed_stream_data_extent,
        );
        assert_eq!(batch.len(), 1, "{}", case.name);
        assert!(deferred.is_some(), "{}", case.name);
        assert!(
            !batch.items_spilled(),
            "single-frame boundary path must stay allocation-free: {}",
            case.name
        );
    }

    let first = attributed_stream_data(path, stream_id, 0, b"abcd");
    let mut queued = VecDeque::from([
        attributed_stream_data(path, stream_id, 4, b"efgh"),
        attributed_stream_data(path, stream_id, 8, b"ijkl"),
    ]);
    let mut batch = ReadyStreamDataBatch::new();
    let deferred = collect_ready_stream_data_batch(
        &mut batch,
        first,
        ReadyStreamDataBatchBounds {
            stream_id,
            receive_frontier: 0,
            receive_limit: u64::MAX,
            payload_limit: 64,
            ready_items: 1,
        },
        || queued.pop_front(),
        attributed_stream_data_extent,
    );
    assert_eq!(batch.len(), 2, "item snapshot admits only one extra frame");
    assert!(deferred.is_none());
    assert_eq!(
        queued.len(),
        1,
        "items beyond the entry snapshot must not be polled"
    );
}

#[test]
fn stream_fin_waits_for_final_offset_before_close() {
    let mut recv_stream = ReliableRecvStream::new(StreamId(1), MuxLimits::default());
    let mut pending_final_offset = None;

    assert!(
        !receive_stream_fin(&recv_stream, &mut pending_final_offset, true, 5)
            .expect("record pending fin")
    );
    assert_eq!(pending_final_offset, Some(5));
    assert!(!pending_stream_fin_ready(
        &recv_stream,
        pending_final_offset
    ));

    recv_stream
        .receive_data(0, Bytes::from_static(b"hello"))
        .expect("tail data");

    assert!(pending_stream_fin_ready(&recv_stream, pending_final_offset));
}

#[test]
fn stream_fin_rejects_final_offset_behind_reordered_data() {
    let mut recv_stream = ReliableRecvStream::new(StreamId(405), MuxLimits::default());
    recv_stream
        .receive_data(8, Bytes::from_static(b"tail"))
        .expect("buffer reordered data");
    let mut pending_final_offset = None;

    assert!(matches!(
        receive_stream_fin(&recv_stream, &mut pending_final_offset, true, 10),
        Err(RuntimeError::Protocol(
            "stream FIN final offset is behind received data"
        ))
    ));
    assert_eq!(pending_final_offset, None);
}

#[test]
fn pending_stream_fin_rejects_data_beyond_final_offset() {
    assert!(validate_stream_data_final_offset(Some(10), 8, 2).is_ok());
    assert!(matches!(
        validate_stream_data_final_offset(Some(10), 8, 3),
        Err(RuntimeError::Protocol(
            "stream data exceeds declared final offset"
        ))
    ));
    assert!(validate_stream_data_final_offset(None, u64::MAX, usize::MAX).is_ok());
}

#[test]
fn in_order_stream_fin_remains_pending_until_feedback_commits() {
    let recv_stream = ReliableRecvStream::new(StreamId(2), MuxLimits::default());
    let mut pending_final_offset = None;

    assert!(
        receive_stream_fin(&recv_stream, &mut pending_final_offset, true, 0)
            .expect("record in-order fin")
    );
    assert_eq!(pending_final_offset, Some(0));
    assert!(pending_stream_fin_ready(&recv_stream, pending_final_offset));
}

#[test]
fn committed_stream_fin_duplicates_are_idempotent_for_empty_and_nonempty_streams() {
    let empty = ReliableRecvStream::new(StreamId(406), MuxLimits::default());
    let mut empty_pending = None;
    assert!(
        !receive_stream_fin(&empty, &mut empty_pending, false, 0)
            .expect("committed empty FIN replay")
    );
    assert_eq!(empty_pending, None, "committed zero FIN stays closed");

    let mut nonempty = ReliableRecvStream::new(StreamId(407), MuxLimits::default());
    nonempty
        .receive_data(0, Bytes::from_static(b"end"))
        .expect("committed receive prefix");
    assert_eq!(nonempty.next_offset(), 3);
    let mut nonempty_pending = None;
    assert!(
        !receive_stream_fin(&nonempty, &mut nonempty_pending, false, 3)
            .expect("committed nonempty FIN replay")
    );
    assert_eq!(
        nonempty_pending, None,
        "a duplicate after local shutdown cannot recreate FIN debt"
    );
}

#[test]
fn committed_stream_fin_rejects_changed_final_offsets() {
    let mut recv_stream = ReliableRecvStream::new(StreamId(408), MuxLimits::default());
    recv_stream
        .receive_data(0, Bytes::from_static(b"x"))
        .expect("committed receive prefix");
    let mut pending_final_offset = None;

    assert!(
        matches!(
            receive_stream_fin(&recv_stream, &mut pending_final_offset, false, 2),
            Err(RuntimeError::Protocol(_)),
        ),
        "a larger second final offset must not extend a committed stream"
    );
    assert_eq!(pending_final_offset, None);
    assert!(
        matches!(
            receive_stream_fin(&recv_stream, &mut pending_final_offset, false, 0),
            Err(RuntimeError::Protocol(_)),
        ),
        "a lower second final offset must not rewrite a committed stream"
    );
    assert_eq!(pending_final_offset, None);
}

#[test]
fn matching_pending_stream_fin_replay_preserves_hole_fill_obligation() {
    let mut recv_stream = ReliableRecvStream::new(StreamId(409), MuxLimits::default());
    recv_stream
        .receive_data(2, Bytes::from_static(b"c"))
        .expect("buffer final extent out of order");
    let mut pending_final_offset = None;

    assert!(
        !receive_stream_fin(&recv_stream, &mut pending_final_offset, true, 3)
            .expect("retain FIN behind missing prefix")
    );
    assert_eq!(pending_final_offset, Some(3));
    assert!(
        !receive_stream_fin(&recv_stream, &mut pending_final_offset, true, 3)
            .expect("matching pending FIN replay")
    );
    assert_eq!(pending_final_offset, Some(3));

    recv_stream
        .receive_data(0, Bytes::from_static(b"ab"))
        .expect("fill the prefix before FIN");
    assert!(pending_stream_fin_ready(&recv_stream, pending_final_offset));
}

#[test]
fn terminal_fin_replay_is_independent_of_payload_ack_progress() {
    assert!(!stream_terminal_fin_replay_required(false, false, true));
    assert!(!stream_terminal_fin_replay_required(true, true, true));
    assert!(!stream_terminal_fin_replay_required(true, false, false));
    assert!(stream_terminal_fin_replay_required(true, false, true));
}

#[test]
fn duplicate_stream_data_below_final_frontier_is_already_delivered() {
    let mut recv_stream = ReliableRecvStream::new(StreamId(1), MuxLimits::default());
    recv_stream
        .receive_data(0, Bytes::from_static(b"hello"))
        .expect("receive data");

    assert!(stream_data_range_already_delivered(&recv_stream, 0, 5));
    assert!(!stream_data_range_already_delivered(&recv_stream, 0, 6));
    assert!(!stream_data_range_already_delivered(&recv_stream, 5, 1));
}

#[test]
fn ack_gap_reinjection_requires_multipath_alternative_and_persistent_gap() {
    assert!(!stream_ack_gap_reinjection_allowed(false, true));
    assert!(!stream_ack_gap_reinjection_allowed(true, false));
    assert!(stream_ack_gap_reinjection_allowed(true, true));
}

#[test]
fn ack_gap_reinjection_requires_explicit_negative_evidence() {
    assert!(!stream_ack_ranges_expose_authoritative_gap(&[]));
    assert!(stream_ack_ranges_expose_authoritative_gap(&[OffsetRange {
        start: 1024,
        end: 2048,
    }],));
    assert!(stream_ack_ranges_expose_authoritative_gap(&[
        OffsetRange {
            start: 1024,
            end: 2048,
        },
        OffsetRange {
            start: 3072,
            end: 4096,
        },
    ],));
}

#[test]
fn exact_cached_prefix_crosses_storage_chunks_without_changing_the_scored_extent() {
    let stream_id = StreamId(776);
    let mut send_stream = ReliableSendStream::new(stream_id, MuxLimits::default());
    send_stream
        .send_data(Bytes::from(vec![0x61; 1024]))
        .expect("cache 1 KiB first chunk");
    send_stream
        .send_data(Bytes::from(vec![0x62; 63 * 1024]))
        .expect("cache 63 KiB second chunk");

    let frames = exact_contiguous_retransmission_frames(
        &send_stream,
        OffsetRange {
            start: 0,
            end: 64 * 1024,
        },
    )
    .expect("storage chunking cannot shorten an exact cached Product prefix");

    assert_eq!(frames.len(), 2);
    assert_eq!(
        reliable_stream_frame_extent(&frames[0]),
        Some((0, 1024, 1024))
    );
    assert_eq!(
        reliable_stream_frame_extent(&frames[1]),
        Some((1024, 64 * 1024, 63 * 1024)),
    );
}

#[test]
fn exact_cached_prefix_fails_closed_at_a_retention_hole() {
    let stream_id = StreamId(777);
    let mut send_stream = ReliableSendStream::new(stream_id, MuxLimits::default());
    send_stream
        .send_data(Bytes::from(vec![0x63; 64 * 1024]))
        .expect("cache Product data");
    send_stream
        .apply_ack(&[OffsetRange {
            start: 1024,
            end: 2048,
        }])
        .expect("release a middle cache slice");

    assert!(
        exact_contiguous_retransmission_frames(
            &send_stream,
            OffsetRange {
                start: 0,
                end: 64 * 1024,
            },
        )
        .is_none(),
        "a range model may not score or bind bytes absent from retained cache",
    );
}

#[test]
fn shared_relay_ack_transaction_rejects_extent_before_stream_mutation() {
    let mut send_stream = ReliableSendStream::new(StreamId(77), MuxLimits::default());
    send_stream
        .send_data(Bytes::from_static(b"abcdefgh"))
        .expect("send assigned relay bytes");
    let before = send_stream.clone();

    let rejected = begin_reliable_stream_ack(
        &send_stream,
        Some(0),
        vec![OffsetRange { start: 4, end: 9 }],
    );

    assert!(matches!(
        rejected,
        Err(StreamError::AckRangeBeyondAssigned {
            start: 4,
            end: 9,
            assigned_end: 8,
        })
    ));
    assert_eq!(send_stream, before);
}

fn scoped_ack_test_sender(bytes: usize) -> ReliableSendStream {
    let mut send_stream = ReliableSendStream::new(StreamId(778), MuxLimits::default());
    send_stream
        .send_data(Bytes::from(vec![0x61; bytes]))
        .expect("assign real retained Product bytes");
    send_stream
}

fn apply_scoped_ack_for_test(
    send_stream: &mut ReliableSendStream,
    evidence: &mut AuthoritativeStreamAckSnapshot,
    scope_start: Option<u64>,
    ranges: Vec<OffsetRange>,
) {
    let ack = begin_reliable_stream_ack(send_stream, scope_start, ranges)
        .expect("ACK fits the real assigned extent");
    send_stream
        .apply_validated_ack(&ack)
        .expect("apply positive evidence before negative evidence");
    update_reinjection_authoritative_ack_snapshot(evidence, &ack, send_stream);
}

#[test]
fn scoped_ack_positive_delta_closes_gap_without_inventing_tail_authority() {
    let mut send_stream = scoped_ack_test_sender(256);
    let mut snapshot = AuthoritativeStreamAckSnapshot::default();
    apply_scoped_ack_for_test(
        &mut send_stream,
        &mut snapshot,
        Some(0),
        vec![
            OffsetRange { start: 0, end: 64 },
            OffsetRange {
                start: 96,
                end: 128,
            },
        ],
    );
    assert_eq!(snapshot.gaps(), &[OffsetRange { start: 64, end: 96 }]);

    apply_scoped_ack_for_test(
        &mut send_stream,
        &mut snapshot,
        None,
        vec![OffsetRange { start: 64, end: 96 }],
    );
    apply_scoped_ack_for_test(
        &mut send_stream,
        &mut snapshot,
        None,
        vec![OffsetRange {
            start: 192,
            end: 256,
        }],
    );

    assert!(!snapshot.has_gaps());
    assert_eq!(snapshot.first_gap(), None);
    assert_eq!(send_stream.data_ack_frontier(), 128);
    assert_eq!(send_stream.reinjection_bytes(), 64);
    assert_eq!(
        send_stream.retained_ranges_in_scope(OffsetRange { start: 0, end: 256 }),
        vec![OffsetRange {
            start: 128,
            end: 192
        }],
        "unknown retained tail remains recoverable by its owner, not ACK-gap authority",
    );
}

#[test]
fn retained_authoritative_ack_state_subsumes_redundant_publication() {
    let mut send_stream = scoped_ack_test_sender(256);
    let mut snapshot = AuthoritativeStreamAckSnapshot::default();
    let initial = begin_reliable_stream_ack(
        &send_stream,
        Some(0),
        vec![
            OffsetRange { start: 0, end: 64 },
            OffsetRange {
                start: 96,
                end: 128,
            },
        ],
    )
    .expect("initial ACK is valid");
    assert!(!snapshot.subsumes(&initial, &send_stream));
    send_stream
        .apply_validated_ack(&initial)
        .expect("release received bytes");
    update_reinjection_authoritative_ack_snapshot(&mut snapshot, &initial, &send_stream);

    let duplicate = begin_reliable_stream_ack(&send_stream, Some(0), initial.ranges().to_vec())
        .expect("redundant scoped ACK is valid");
    let covered_delta =
        begin_reliable_stream_ack(&send_stream, None, vec![OffsetRange { start: 16, end: 48 }])
            .expect("covered positive update is valid");
    let new_positive = begin_reliable_stream_ack(
        &send_stream,
        None,
        vec![OffsetRange {
            start: 128,
            end: 160,
        }],
    )
    .expect("new positive update is valid");
    let newer_snapshot = begin_reliable_stream_ack(
        &send_stream,
        Some(0),
        vec![OffsetRange { start: 0, end: 160 }],
    )
    .expect("newer scoped ACK is valid");

    assert!(snapshot.subsumes(&duplicate, &send_stream));
    assert!(snapshot.subsumes(&covered_delta, &send_stream));
    assert!(!snapshot.subsumes(&new_positive, &send_stream));
    assert!(!snapshot.subsumes(&newer_snapshot, &send_stream));
}

#[test]
fn positive_only_ack_cannot_establish_gap_authority() {
    let mut send_stream = scoped_ack_test_sender(256);
    let mut snapshot = AuthoritativeStreamAckSnapshot::default();
    apply_scoped_ack_for_test(
        &mut send_stream,
        &mut snapshot,
        None,
        vec![OffsetRange {
            start: 192,
            end: 256,
        }],
    );

    assert!(!snapshot.has_gaps());
    assert_eq!(snapshot.first_gap(), None);
    assert_eq!(send_stream.reinjection_bytes(), 192);
}

#[test]
fn scoped_ack_never_infers_an_unobserved_assignment_tail() {
    let mut send_stream = scoped_ack_test_sender(128);
    let mut snapshot = AuthoritativeStreamAckSnapshot::default();
    apply_scoped_ack_for_test(&mut send_stream, &mut snapshot, None, Vec::new());
    assert!(!snapshot.has_gaps());

    apply_scoped_ack_for_test(
        &mut send_stream,
        &mut snapshot,
        Some(0),
        vec![OffsetRange { start: 0, end: 64 }],
    );
    assert!(!snapshot.has_gaps());
    assert_eq!(send_stream.data_ack_frontier(), 64);

    send_stream
        .send_data(Bytes::from(vec![0x62; 128]))
        .expect("assign later tail");
    apply_scoped_ack_for_test(
        &mut send_stream,
        &mut snapshot,
        None,
        vec![OffsetRange {
            start: 128,
            end: 256,
        }],
    );
    assert!(!snapshot.has_gaps());
    assert_eq!(send_stream.reinjection_bytes(), 64);
}

#[test]
fn delayed_scoped_ack_cannot_resurrect_a_newer_positive_fill() {
    let mut send_stream = scoped_ack_test_sender(512);
    let mut snapshot = AuthoritativeStreamAckSnapshot::default();
    apply_scoped_ack_for_test(
        &mut send_stream,
        &mut snapshot,
        None,
        vec![OffsetRange {
            start: 300,
            end: 400,
        }],
    );
    apply_scoped_ack_for_test(
        &mut send_stream,
        &mut snapshot,
        Some(300),
        vec![OffsetRange {
            start: 400,
            end: 500,
        }],
    );

    assert!(
        !snapshot.has_gaps(),
        "older negative evidence cannot resurrect released bytes"
    );
    assert_eq!(send_stream.reinjection_bytes(), 312);
    assert_eq!(
        send_stream.retained_ranges_in_scope(OffsetRange { start: 0, end: 512 }),
        vec![
            OffsetRange { start: 0, end: 300 },
            OffsetRange {
                start: 500,
                end: 512
            }
        ],
    );
}

#[test]
fn disconnected_ack_scopes_do_not_authorize_the_unknown_interval() {
    let mut send_stream = scoped_ack_test_sender(512);
    let mut snapshot = AuthoritativeStreamAckSnapshot::default();
    // Deliberately deliver the later scope first, as can happen across carriers.
    apply_scoped_ack_for_test(
        &mut send_stream,
        &mut snapshot,
        Some(300),
        vec![OffsetRange {
            start: 400,
            end: 500,
        }],
    );
    apply_scoped_ack_for_test(
        &mut send_stream,
        &mut snapshot,
        Some(0),
        vec![OffsetRange {
            start: 64,
            end: 128,
        }],
    );

    assert_eq!(
        snapshot.gaps(),
        &[
            OffsetRange { start: 0, end: 64 },
            OffsetRange {
                start: 300,
                end: 400
            },
        ]
    );
    assert_eq!(snapshot.gap_at(128), None);
    assert_eq!(snapshot.gap_at(299), None);
    assert_eq!(snapshot.gap_at(500), None);
    assert_eq!(send_stream.reinjection_bytes(), 348);
}

#[test]
fn already_known_positive_can_carry_new_gap_authority() {
    let mut send_stream = scoped_ack_test_sender(256);
    let mut snapshot = AuthoritativeStreamAckSnapshot::default();
    let positives = vec![OffsetRange {
        start: 192,
        end: 256,
    }];
    apply_scoped_ack_for_test(&mut send_stream, &mut snapshot, None, positives.clone());
    let gap_only = begin_reliable_stream_ack(&send_stream, Some(160), positives)
        .expect("existing positive with new scope is valid");

    assert!(!snapshot.subsumes(&gap_only, &send_stream));
    let outcome = send_stream
        .apply_validated_ack(&gap_only)
        .expect("duplicate positive is valid");
    assert_eq!(outcome.released_bytes, 0);
    assert!(update_reinjection_authoritative_ack_snapshot(
        &mut snapshot,
        &gap_only,
        &send_stream
    ));
    assert_eq!(
        snapshot.gaps(),
        &[OffsetRange {
            start: 160,
            end: 192
        }]
    );
    assert!(snapshot.subsumes(&gap_only, &send_stream));
    assert_eq!(
        send_stream
            .apply_validated_ack(&gap_only)
            .expect("replayed positive is idempotent")
            .released_bytes,
        0,
    );
    assert!(!update_reinjection_authoritative_ack_snapshot(
        &mut snapshot,
        &gap_only,
        &send_stream
    ));
}

#[test]
fn malformed_scoped_ack_leaves_send_cache_and_gap_authority_unchanged() {
    let mut send_stream = scoped_ack_test_sender(256);
    let mut snapshot = AuthoritativeStreamAckSnapshot::default();
    apply_scoped_ack_for_test(
        &mut send_stream,
        &mut snapshot,
        Some(0),
        vec![OffsetRange {
            start: 64,
            end: 128,
        }],
    );
    let before_send = send_stream.clone();
    let before_snapshot = snapshot.clone();
    for (scope_start, ranges) in [
        (
            Some(192),
            vec![OffsetRange {
                start: 128,
                end: 192,
            }],
        ),
        (Some(0), Vec::new()),
        (None, vec![OffsetRange { start: 32, end: 16 }]),
        (
            Some(0),
            vec![
                OffsetRange { start: 0, end: 32 },
                OffsetRange {
                    start: 255,
                    end: 257,
                },
            ],
        ),
    ] {
        assert!(begin_reliable_stream_ack(&send_stream, scope_start, ranges).is_err());
        assert_eq!(send_stream, before_send);
        assert_eq!(snapshot, before_snapshot);
    }
}

#[test]
fn authoritative_gap_persistence_ignores_an_older_scoped_snapshot() {
    let mut send_stream = scoped_ack_test_sender(16_384);
    let mut snapshot = AuthoritativeStreamAckSnapshot::default();
    let now = Instant::now();
    let persistence = Duration::from_millis(300);
    let mut progress = ReliableAckGapReinjectionProgress::default();

    apply_scoped_ack_for_test(
        &mut send_stream,
        &mut snapshot,
        Some(0),
        vec![
            OffsetRange {
                start: 0,
                end: 4096,
            },
            OffsetRange {
                start: 8192,
                end: 16_384,
            },
        ],
    );
    assert!(!progress.reinjection_ready_at(snapshot.gaps(), true, false, now));

    apply_scoped_ack_for_test(
        &mut send_stream,
        &mut snapshot,
        Some(0),
        vec![
            OffsetRange {
                start: 0,
                end: 2048,
            },
            OffsetRange {
                start: 8192,
                end: 12_288,
            },
        ],
    );
    assert_eq!(
        snapshot.gaps(),
        &[OffsetRange {
            start: 4096,
            end: 8192
        }]
    );
    assert!(progress.reinjection_ready_at(snapshot.gaps(), true, true, now + persistence));
}

#[test]
fn critical_reinjection_limit_uses_one_event_quantum() {
    let limits = MuxLimits::default();
    let base_limit = MAX_RELIABLE_SERVICE_QUANTUM_BYTES.min(reliable_relay_buffer_len(limits));
    let reinjection_debt = base_limit.saturating_mul(32);

    let reinjection_limit =
        reliable_critical_tail_reinjection_limit_bytes(base_limit, reinjection_debt, limits);

    assert_eq!(
        reinjection_limit, base_limit,
        "a caller that grants one critical quantum cannot turn it into an unbounded repair flight"
    );
}

#[test]
fn reinjection_service_fails_closed_without_exact_product_authority() {
    let limits = MuxLimits::default();
    let path = PathSnapshot::new(PathId(1), UnderlayProtocol::Tcp, 40.0, 400_000_000.0);

    assert_eq!(path.data_level_limit_bytes, 0);
    assert_eq!(
        reliable_reinjection_service_limit_bytes(
            ReliableReinjectionTargetWork::new(Some(path), 0, 0),
            limits.max_repair_bytes,
            limits,
        ),
        0,
        "an exact target without published Product authority cannot mint an emergency reserve",
    );
}

#[test]
fn native_window_does_not_rewrite_product_recovery_authority() {
    let limits = MuxLimits::default();
    let mut tcp = PathSnapshot::new(PathId(1), UnderlayProtocol::Tcp, 500.0, 400_000_000.0);
    tcp.product_progress_rate_bps = Some(400_000_000.0);
    tcp.has_durable_product_progress = true;
    let base_limit = reliable_bulk_carrier_feed_quantum_bytes(limits).max(
        adaptive_reliable_relay_reinjection_bytes(Some(tcp), TrafficClass::Throughput, limits),
    );
    let target_flight =
        reliable_product_feedback_window_bytes(Some(tcp), TrafficClass::Throughput, limits);
    tcp.data_level_limit_bytes = target_flight as u64;
    tcp.data_level_bytes_in_flight = target_flight as u64;
    tcp.queue_bytes = target_flight as u64;
    tcp.carrier_inflight_limit_bytes = PATH_OPEN_SCORE_BYTES as u64;
    let retained_product_ceiling =
        reliable_product_feedback_window_bytes(Some(tcp), TrafficClass::Throughput, limits);

    assert_eq!(
        reliable_reinjection_service_limit_bytes(
            ReliableReinjectionTargetWork::new(Some(tcp), 0, 0),
            limits.max_repair_bytes,
            limits,
        ),
        reliable_critical_tail_reinjection_limit_bytes(base_limit, limits.max_repair_bytes, limits,),
        "a full target retains one product work quantum while native congestion gates emission",
    );
    assert_eq!(
        retained_product_ceiling, target_flight,
        "a smaller native window gates the carrier writer; it cannot become a second Product controller",
    );
}

#[test]
fn quic_recovery_does_not_replace_product_authority_with_a_sampled_opportunity() {
    let limits = MuxLimits::default();
    let mut quic = PathSnapshot::new(PathId(1), UnderlayProtocol::Udp, 100.0, 500_000_000.0);
    quic.carrier_inflight_limit_bytes = 1024 * 1024;
    let forward_ceiling =
        reliable_product_feedback_window_bytes(Some(quic), TrafficClass::Throughput, limits);
    quic.data_level_limit_bytes = forward_ceiling as u64;
    let recovery_window =
        reliable_product_recovery_window_bytes(Some(quic), TrafficClass::Throughput, limits);
    let modeled_recovery =
        data_level_service_window_bytes(quic, TrafficClass::Throughput, limits).ceil() as usize;

    assert_eq!(recovery_window, forward_ceiling);
    assert!(
        recovery_window > modeled_recovery,
        "a transient sampled rate must not shrink the exact Product recovery authority",
    );
    assert_eq!(
        reliable_reinjection_service_limit_bytes(
            ReliableReinjectionTargetWork::new(Some(quic), 0, 0),
            limits.max_repair_bytes,
            limits,
        ),
        forward_ceiling,
        "an idle healthy QUIC target keeps the configured Product recovery window",
    );
}

#[test]
fn reinjection_service_is_transport_neutral_above_native_congestion() {
    let limits = MuxLimits::default();
    for underlay in [UnderlayProtocol::Tcp, UnderlayProtocol::Udp] {
        let mut path = PathSnapshot::new(PathId(1), underlay, 40.0, 400_000_000.0);
        let target_flight =
            reliable_product_feedback_window_bytes(Some(path), TrafficClass::Throughput, limits);
        path.data_level_limit_bytes = target_flight as u64;
        assert_eq!(
            reliable_reinjection_service_limit_bytes(
                ReliableReinjectionTargetWork::new(Some(path), 0, 0),
                limits.max_repair_bytes,
                limits,
            ),
            reliable_critical_tail_reinjection_limit_bytes(
                target_flight,
                limits.max_repair_bytes,
                limits,
            ),
            "product reinjection is unified while each target retains native admission"
        );
    }
}

#[test]
fn reinjection_service_counts_only_exact_product_recovery_authority() {
    let limits = MuxLimits::default();
    let mut path = PathSnapshot::new(PathId(1), UnderlayProtocol::Udp, 40.0, 400_000_000.0);
    path.data_level_limit_bytes =
        reliable_product_feedback_window_bytes(Some(path), TrafficClass::Throughput, limits) as u64;
    let target_window =
        reliable_product_recovery_window_bytes(Some(path), TrafficClass::Throughput, limits);
    let emergency_reserve = reliable_bulk_carrier_feed_quantum_bytes(limits).max(
        adaptive_reliable_relay_reinjection_bytes(Some(path), TrafficClass::Throughput, limits),
    );
    let mut occupied = path;
    occupied.data_level_bytes_in_flight = (target_window / 2) as u64;
    let remaining_ordinary = target_window / 2;
    assert!(remaining_ordinary > emergency_reserve);

    assert_eq!(
        reliable_reinjection_service_limit_bytes(
            ReliableReinjectionTargetWork::new(
                Some(occupied),
                remaining_ordinary / 2,
                remaining_ordinary / 2,
            ),
            limits.max_repair_bytes,
            limits,
        ),
        0,
        "exact queued and accepted ReinjectedData consume the remaining target repair authority",
    );

    occupied.queue_bytes = target_window.saturating_mul(2) as u64;
    occupied.bytes_in_flight = target_window.saturating_mul(2) as u64;
    occupied.data_level_queue_bytes = target_window.saturating_mul(2) as u64;
    assert_eq!(
        reliable_reinjection_service_limit_bytes(
            ReliableReinjectionTargetWork::new(Some(occupied), 0, 0),
            limits.max_repair_bytes,
            limits,
        ),
        reliable_critical_tail_reinjection_limit_bytes(
            remaining_ordinary,
            limits.max_repair_bytes,
            limits,
        ),
        "sampled native queue/flight and aggregate Product staging are telemetry, not exact-target repair admission",
    );
}

#[test]
fn native_backlog_cannot_zero_exact_repair_at_500_and_10_mbps() {
    let limits = MuxLimits::default();
    let configured_window =
        usize::try_from(reliable_bulk_product_windows(limits).per_output_product_limit_bytes)
            .unwrap_or(usize::MAX);
    for (rate_bps, carrier_window) in [(500_000_000.0, 6_250_000_u64), (10_000_000.0, 125_000_u64)]
    {
        for underlay in [UnderlayProtocol::Tcp, UnderlayProtocol::Udp] {
            let mut path = PathSnapshot::new(PathId(1), underlay, 100.0, rate_bps);
            path.carrier_delivery_rate_bps = Some(rate_bps);
            path.carrier_inflight_limit_bytes = carrier_window;
            path.data_level_limit_bytes = reliable_product_feedback_window_bytes(
                Some(path),
                TrafficClass::Throughput,
                limits,
            ) as u64;
            let target_window = reliable_product_recovery_window_bytes(
                Some(path),
                TrafficClass::Throughput,
                limits,
            );
            assert_eq!(
                target_window, configured_window,
                "sampled rate and native window cannot rewrite Product recovery authority",
            );

            let emergency_reserve = reliable_bulk_carrier_feed_quantum_bytes(limits).max(
                adaptive_reliable_relay_reinjection_bytes(
                    Some(path),
                    TrafficClass::Throughput,
                    limits,
                ),
            );
            path.queue_bytes = target_window.saturating_add(emergency_reserve) as u64;
            path.bytes_in_flight = target_window.saturating_add(emergency_reserve) as u64;

            assert_eq!(
                reliable_reinjection_service_limit_bytes(
                    ReliableReinjectionTargetWork::new(Some(path), 0, 0),
                    limits.max_repair_bytes,
                    limits,
                ),
                target_window,
                "aggregate native queue+flight is not a Product ledger and cannot veto exact repair",
            );
        }
    }
}

#[test]
fn reinjection_consumes_published_product_authority_without_recomputing_older_c() {
    let limits = MuxLimits::default();
    let mut published = PathSnapshot::new(PathId(1), UnderlayProtocol::Tcp, 100.0, 500_000_000.0);
    published.carrier_inflight_limit_bytes = 1024 * 1024;
    published.product_progress_rate_bps = Some(500_000_000.0);
    published.has_durable_product_progress = true;
    published.data_level_limit_bytes = 9_440_536;

    assert_eq!(
        reliable_product_recovery_window_bytes(Some(published), TrafficClass::Throughput, limits,),
        9_440_536,
        "K consumes the timestamp-coherent published P; it cannot reapply an older 1 MiB C to a newer 500 Mbit/s R",
    );
    assert_eq!(
        reliable_reinjection_service_limit_bytes(
            ReliableReinjectionTargetWork::new(Some(published), 0, 0),
            limits.max_repair_bytes,
            limits,
        ),
        9_440_536,
    );
}

#[test]
fn reinjection_service_emergency_quantum_is_one_target_reserve_not_event_credit() {
    let limits = MuxLimits::default();
    let mut path = PathSnapshot::new(PathId(1), UnderlayProtocol::Tcp, 100.0, 400_000_000.0);
    path.data_level_limit_bytes =
        reliable_product_feedback_window_bytes(Some(path), TrafficClass::Throughput, limits) as u64;
    let target_window =
        reliable_product_recovery_window_bytes(Some(path), TrafficClass::Throughput, limits);
    let emergency_quantum = reliable_bulk_carrier_feed_quantum_bytes(limits).max(
        adaptive_reliable_relay_reinjection_bytes(Some(path), TrafficClass::Throughput, limits),
    );
    path.data_level_bytes_in_flight = target_window as u64;

    assert_eq!(
        reliable_reinjection_service_limit_bytes(
            ReliableReinjectionTargetWork::new(Some(path), 0, 0),
            limits.max_repair_bytes,
            limits,
        ),
        emergency_quantum,
        "a full target retains one bounded liveness reserve",
    );

    assert_eq!(
        reliable_reinjection_service_limit_bytes(
            ReliableReinjectionTargetWork::new(Some(path), 0, emergency_quantum),
            limits.max_repair_bytes,
            limits,
        ),
        0,
        "accepted repair consumes the target reserve instead of renewing it on every recovery event",
    );

    assert_eq!(
        reliable_reinjection_service_limit_bytes(
            ReliableReinjectionTargetWork::new(Some(path), 0, emergency_quantum / 2),
            limits.max_repair_bytes,
            limits,
        ),
        emergency_quantum / 2,
        "only the unoccupied portion of the target reserve remains available",
    );

    assert_eq!(
        reliable_reinjection_service_limit_bytes(
            ReliableReinjectionTargetWork::new(
                Some(path),
                emergency_quantum / 2,
                emergency_quantum / 2,
            ),
            limits.max_repair_bytes,
            limits,
        ),
        0,
        "path-unbound queued repair reserves the same emergency authority before dispatch",
    );

    path.queue_bytes = target_window.saturating_add(emergency_quantum) as u64;
    path.bytes_in_flight = target_window.saturating_add(emergency_quantum) as u64;
    assert_eq!(
        reliable_reinjection_service_limit_bytes(
            ReliableReinjectionTargetWork::new(Some(path), 0, 0),
            limits.max_repair_bytes,
            limits,
        ),
        emergency_quantum,
        "native backlog cannot impersonate accepted ReinjectedData or consume the Product reserve",
    );
}

#[test]
fn data_retransmission_keeps_tcp_and_quic_recovery_clocks_separate() {
    assert_eq!(
        reliable_data_retransmission_interval(Some(UnderlayProtocol::Tcp), None),
        Duration::from_secs(1),
    );
    assert_eq!(
        reliable_data_retransmission_interval(Some(UnderlayProtocol::Udp), None),
        transport_pto_from_snapshot(None),
        "TCP data-level recovery and QUIC PTO must not share one timer formula",
    );
}

#[test]
fn exact_failure_reinjection_limit_is_independent_of_optional_budget() {
    let limits = MuxLimits::default();
    let base_limit = MAX_RELIABLE_SERVICE_QUANTUM_BYTES.min(reliable_relay_buffer_len(limits));
    let small_tail = base_limit.saturating_sub(1024).max(1);

    let reinjection_limit =
        reliable_critical_tail_reinjection_limit_bytes(base_limit, small_tail, limits);

    assert_eq!(
        reinjection_limit, small_tail,
        "exact terminal carrier failure retains correctness-recovery authority after optional credit is exhausted"
    );
    assert_eq!(
        reliable_critical_tail_reinjection_limit_bytes(
            limits.max_repair_bytes.saturating_add(base_limit),
            limits.max_repair_bytes.saturating_add(base_limit),
            limits
        ),
        limits.max_repair_bytes.min(limits.max_path_flight_bytes),
        "exact terminal carrier-failure recovery remains bounded by configured reinjection/path-flight caps"
    );
}

#[test]
fn final_tail_critical_reinjection_limit_can_exceed_optional_budget() {
    let limits = MuxLimits::default();
    let base_limit = MAX_RELIABLE_SERVICE_QUANTUM_BYTES.min(reliable_relay_buffer_len(limits));
    let resource_cap = limits.max_repair_bytes.min(limits.max_path_flight_bytes);
    let small_tail = base_limit.saturating_sub(1024).max(1);
    let reinjection_debt = base_limit.saturating_mul(8);

    assert_eq!(
        reliable_critical_tail_reinjection_limit_bytes(base_limit, small_tail, limits),
        small_tail,
        "terminal original-transmission path-tail reinjection may close a retained final tail even after optional reinjection budget is exhausted"
    );

    assert_eq!(
        reliable_critical_tail_reinjection_limit_bytes(base_limit, reinjection_debt, limits),
        base_limit,
        "terminal original-transmission path-tail reinjection keeps a bounded critical path for final stream closure"
    );
    assert_eq!(
        reliable_critical_tail_reinjection_limit_bytes(
            resource_cap.saturating_add(base_limit),
            resource_cap.saturating_add(base_limit),
            limits
        ),
        resource_cap,
        "critical final-tail reinjection remains bounded by configured reinjection resources"
    );
}

#[test]
fn ack_gap_reinjection_still_reinjections_authoritative_ack_gap() {
    let limits = MuxLimits::default();
    let mut send_stream = ReliableSendStream::new(StreamId(9), limits);
    send_stream
        .send_data(Bytes::from_static(&[7; 4096]))
        .expect("send stream data");
    let mut snapshot = AuthoritativeStreamAckSnapshot::default();
    apply_scoped_ack_for_test(
        &mut send_stream,
        &mut snapshot,
        Some(0),
        vec![
            OffsetRange {
                start: 0,
                end: 1024,
            },
            OffsetRange {
                start: 2048,
                end: 4096,
            },
        ],
    );

    let reinjection_frames =
        stream_ack_gap_reinjection_frames(&send_stream, snapshot.gaps(), 4096, true, true);

    assert_eq!(reinjection_frames.len(), 1);
    assert_eq!(
        reliable_stream_frame_extent(&reinjection_frames[0]),
        Some((1024, 2048, 1024))
    );
}

#[test]
fn final_offset_tail_reinjection_can_recover_unacked_terminal_tail() {
    let limits = MuxLimits::default();
    let mut send_stream = ReliableSendStream::new(StreamId(9), limits);
    send_stream
        .send_data(Bytes::from_static(&[7; 4096]))
        .expect("send stream data");

    let reinjection_frames = stream_final_offset_tail_reinjection_frames_normalized(
        &send_stream,
        &[OffsetRange {
            start: 0,
            end: 1024,
        }],
        4096,
        true,
        true,
    );

    assert_eq!(reinjection_frames.len(), 1);
    assert_eq!(
        reliable_stream_frame_extent(&reinjection_frames[0]),
        Some((1024, 4096, 3072))
    );
}

#[test]
fn final_offset_tail_reinjection_can_use_only_available_path() {
    let limits = MuxLimits::default();
    let mut send_stream = ReliableSendStream::new(StreamId(9), limits);
    send_stream
        .send_data(Bytes::from_static(&[7; 4096]))
        .expect("send stream data");

    let reinjection_frames = stream_final_offset_tail_reinjection_frames_normalized(
        &send_stream,
        &[OffsetRange {
            start: 0,
            end: 1024,
        }],
        4096,
        true,
        true,
    );

    assert_eq!(reinjection_frames.len(), 1);
    assert_eq!(
        reliable_stream_frame_extent(&reinjection_frames[0]),
        Some((1024, 4096, 3072)),
        "terminal final-tail reinjection may use the only available path after stall evidence"
    );
}

#[test]
fn final_offset_tail_reinjection_can_recover_tail_with_no_ack_frontier() {
    let limits = MuxLimits::default();
    let mut send_stream = ReliableSendStream::new(StreamId(9), limits);
    send_stream
        .send_data(Bytes::from_static(&[7; 4096]))
        .expect("send stream data");

    let reinjection_frames =
        stream_final_offset_tail_reinjection_frames_normalized(&send_stream, &[], 4096, true, true);

    assert_eq!(reinjection_frames.len(), 1);
    assert_eq!(
        reliable_stream_frame_extent(&reinjection_frames[0]),
        Some((0, 4096, 4096)),
        "a closed stream with no response ACK frontier must be able to reinjection the retained original-transmission path tail from offset zero"
    );
}

#[test]
fn final_offset_tail_reinjection_waits_for_persistent_stall_evidence() {
    let limits = MuxLimits::default();
    let mut send_stream = ReliableSendStream::new(StreamId(9), limits);
    send_stream
        .send_data(Bytes::from_static(&[7; 4096]))
        .expect("send stream data");

    let reinjection_frames = stream_final_offset_tail_reinjection_frames_normalized(
        &send_stream,
        &[OffsetRange {
            start: 0,
            end: 1024,
        }],
        4096,
        true,
        false,
    );

    assert!(
        reinjection_frames.is_empty(),
        "known final offset is not enough to reinject a contiguous original-transmission path tail before persistent stall/failure evidence"
    );
}

#[test]
fn ack_gap_reinjection_progress_keeps_frontier_identity_when_later_gaps_arrive() {
    let mut progress = ReliableAckGapReinjectionProgress::default();
    let first = [OffsetRange {
        start: 110_098,
        end: 112_318,
    }];
    let grown = [
        OffsetRange {
            start: 110_098,
            end: 112_318,
        },
        OffsetRange {
            start: 114_538,
            end: 115_648,
        },
    ];
    let now = Instant::now();
    let interval = reliable_stream_recv_progress_interval(None);
    let reinjection_delay =
        reliable_data_retransmission_interval(Some(UnderlayProtocol::Udp), None);

    assert!(!progress.reinjection_ready_at(&first, true, false, now,));
    assert!(!progress.reinjection_ready_at(&grown, true, false, now + interval,));
    assert!(
        progress.reinjection_ready_at(&grown, true, true, now + reinjection_delay,),
        "additional authoritative gaps cannot restart the unchanged first gap's identity"
    );
    assert!(progress.reinjection_ready_at(
        &grown,
        true,
        true,
        now + reinjection_delay + Duration::from_millis(1),
    ));
    assert!(
        progress.reinjection_ready_at(
            &grown,
            true,
            true,
            now + reinjection_delay + Duration::from_millis(2),
        ),
        "sender-queue admission is not post-commit repeat authority"
    );
}

#[test]
fn ack_gap_reinjection_progress_accepts_an_advanced_frontier() {
    let mut progress = ReliableAckGapReinjectionProgress::default();
    let first = [OffsetRange {
        start: 1024,
        end: 4096,
    }];
    let advanced = [OffsetRange {
        start: 2048,
        end: 4096,
    }];
    let now = Instant::now();
    let reinjection_delay =
        reliable_data_retransmission_interval(Some(UnderlayProtocol::Udp), None);

    assert!(!progress.reinjection_ready_at(&first, true, false, now,));
    assert!(progress.reinjection_ready_at(&first, true, true, now + reinjection_delay,));
    assert!(progress.reinjection_ready_at(
        &advanced,
        true,
        true,
        now + reinjection_delay + Duration::from_millis(1),
    ));
}

#[test]
fn ack_gap_owner_clocks_are_monotonic_but_target_deadline_is_current() {
    let mut progress = ReliableAckGapReinjectionProgress::default();
    let first = [OffsetRange {
        start: 1024,
        end: 4096,
    }];
    let advanced = [OffsetRange {
        start: 2048,
        end: 4096,
    }];
    let now = Instant::now();
    let assignment_at = now;
    let timing = crate::model::timing::ReliableDataAckGapTiming {
        assignment_at,
        loss_at: Some(now + Duration::from_millis(100)),
        fallback_at: now + Duration::from_millis(200),
    };
    let later_observation = crate::model::timing::ReliableDataAckGapTiming {
        assignment_at,
        loss_at: Some(now + Duration::from_millis(150)),
        fallback_at: now + Duration::from_millis(250),
    };

    assert_eq!(
        progress.observe_recovery_timing(
            &first,
            true,
            Some(timing),
            Some(Duration::from_millis(50)),
            Some(Duration::from_millis(200)),
            now,
        ),
        timing.loss_at,
    );
    assert_eq!(
        progress.observe_recovery_timing(&first, false, None, None, None, now),
        None,
        "temporary absence of an alternate cannot authorize repair",
    );
    assert_eq!(
        progress.next_reinjection_deadline(),
        None,
        "a departed target cannot leave its candidate wake armed",
    );
    assert_eq!(
        progress.observe_recovery_timing(
            &first,
            true,
            Some(later_observation),
            Some(Duration::from_millis(50)),
            Some(Duration::from_millis(200)),
            now,
        ),
        timing.loss_at,
        "a later observation or returning alternate cannot restart exact owner clocks",
    );
    assert_eq!(
        progress.observe_recovery_timing(
            &first,
            true,
            Some(later_observation),
            Some(Duration::from_millis(150)),
            Some(Duration::from_millis(200)),
            now,
        ),
        Some(timing.fallback_at),
        "a slower replacement target must not inherit an earlier target's deadline",
    );
    assert_eq!(
        progress.observe_recovery_timing(&first, true, Some(timing), None, None, now,),
        None,
        "without a current target there is no target-bound repair deadline",
    );
    let advanced_timing = crate::model::timing::ReliableDataAckGapTiming {
        assignment_at: now + Duration::from_millis(10),
        loss_at: Some(now + Duration::from_millis(110)),
        fallback_at: now + Duration::from_millis(210),
    };
    assert_eq!(
        progress.observe_recovery_timing(
            &advanced,
            true,
            Some(advanced_timing),
            Some(Duration::from_millis(50)),
            Some(Duration::from_millis(200)),
            now,
        ),
        advanced_timing.loss_at,
        "an advanced Data ACK frontier starts with its current candidate",
    );
}

#[test]
fn ack_gap_reinjection_requires_measured_loss_but_does_not_own_copy_lifetime() {
    let gaps = [OffsetRange {
        start: 64 * 1024,
        end: 128 * 1024,
    }];
    let now = Instant::now();
    let mut progress = ReliableAckGapReinjectionProgress::default();
    assert!(!progress.reinjection_ready_at(&gaps, true, false, now,));
    assert!(progress.reinjection_ready_at(&gaps, true, true, now,));
    assert!(
        progress.reinjection_ready_at(&gaps, true, true, now + Duration::from_millis(1),),
        "queued overlap owns pre-commit suppression and the exact flight ledger owns post-commit suppression"
    );
}

#[test]
fn accepted_copy_wake_consumes_due_predecessor_without_losing_successor() {
    let now = Instant::now();
    let first = now + Duration::from_millis(10);
    let second = now + Duration::from_millis(30);
    let mut wake = None;

    assert!(!reconcile_accepted_copy_wake(&mut wake, Some(first), now,));
    assert_eq!(wake, Some(first));
    assert!(reconcile_accepted_copy_wake(
        &mut wake,
        Some(second),
        now + Duration::from_millis(11),
    ));
    assert_eq!(
        wake,
        Some(second),
        "consuming D1 must leave a disjoint live D2 armed",
    );
    assert!(!reconcile_accepted_copy_wake(
        &mut wake,
        None,
        now + Duration::from_millis(12),
    ));
    assert_eq!(wake, None, "exact ACK/detach cancels a future wake");
}

#[test]
fn committed_copy_wake_survives_first_observation_after_expiry_and_keeps_batch_minimum() {
    let now = Instant::now();
    let expired = now.checked_sub(Duration::from_millis(1)).unwrap_or(now);
    let later = now + Duration::from_millis(20);
    let mut wake = None;

    retain_accepted_copy_wake(&mut wake, later);
    retain_accepted_copy_wake(&mut wake, expired);
    assert_eq!(
        wake,
        Some(expired),
        "one bounded drain retains its minimum D"
    );
    assert!(
        reconcile_accepted_copy_wake(&mut wake, None, now),
        "a successful commit must remain a due one-shot even when the first ledger observation is already past D",
    );
    assert_eq!(wake, None, "the consumed one-shot does not busy-loop");
}

#[test]
fn accepted_copy_due_boundary_precedes_topology_work() {
    let now = Instant::now();
    assert!(!accepted_copy_wake_is_due(None, now));
    assert!(!accepted_copy_wake_is_due(
        Some(now + Duration::from_millis(1)),
        now,
    ));
    assert!(accepted_copy_wake_is_due(Some(now), now));
    assert!(accepted_copy_wake_is_due(
        Some(now.checked_sub(Duration::from_millis(1)).unwrap_or(now)),
        now,
    ));
}

#[test]
fn request_path_staleness_requires_persistent_missing_data_ack_progress() {
    let path = RelayPathInstance {
        key: RelayPathKey {
            underlay: UnderlayProtocol::Tcp,
            index: 0,
        },
        path_instance_id: CarrierPathInstanceId::from_raw(7),
        attachment_id: 7,
    };
    let now = Instant::now();
    let persistence = Duration::from_millis(300);
    let mut progress = ReliableRequestPathStaleness::default();
    let observation = ReliablePathStalenessObservation::with_persistence(path, true, persistence);

    assert!(progress.stale_paths_at(&[observation], &[], now).is_empty());
    assert_eq!(progress.next_deadline(), Some(now + persistence));
    assert!(
        progress
            .stale_paths_at(
                &[observation],
                &[],
                now + persistence - Duration::from_millis(1),
            )
            .is_empty()
    );
    assert_eq!(
        progress
            .stale_paths_at(&[observation], &[], now + persistence)
            .as_slice(),
        &[path]
    );
    assert!(
        progress
            .stale_paths_at(&[observation], &[path], now + persistence)
            .is_empty(),
        "positive progress on the exact attachment restarts its clock"
    );
    assert_eq!(
        progress
            .stale_paths_at(&[observation], &[], now + persistence * 2)
            .as_slice(),
        &[path],
        "the restarted clock expires after one full persistence interval"
    );
}

#[test]
fn exact_progress_resets_deadline_once_using_the_current_persistence() {
    let path = RelayPathInstance {
        key: RelayPathKey {
            underlay: UnderlayProtocol::Udp,
            index: 6,
        },
        path_instance_id: CarrierPathInstanceId::from_raw(26),
        attachment_id: 26,
    };
    let now = Instant::now();
    let initial =
        ReliablePathStalenessObservation::with_persistence(path, true, Duration::from_millis(100));
    let recovered =
        ReliablePathStalenessObservation::with_persistence(path, true, Duration::from_millis(250));
    let later_degraded =
        ReliablePathStalenessObservation::with_persistence(path, true, Duration::from_secs(2));
    let progress_at = now + Duration::from_millis(50);
    let reset_deadline = progress_at + Duration::from_millis(250);
    let mut progress = ReliableRequestPathStaleness::default();

    assert!(progress.stale_paths_at(&[initial], &[], now).is_empty());
    assert!(
        progress
            .stale_paths_at(&[recovered], &[path], progress_at)
            .is_empty(),
        "exact progress resets the owner clock using the persistence observed at that boundary",
    );
    assert_eq!(progress.next_deadline(), Some(reset_deadline));
    assert_eq!(
        progress
            .stale_paths_at(&[later_degraded], &[], reset_deadline)
            .as_slice(),
        &[path],
        "later metric growth cannot move the new absolute deadline after the exact-progress reset",
    );
}

#[test]
fn request_path_staleness_keeps_independent_attachment_clocks() {
    let first = RelayPathInstance {
        key: RelayPathKey {
            underlay: UnderlayProtocol::Tcp,
            index: 0,
        },
        path_instance_id: CarrierPathInstanceId::from_raw(17),
        attachment_id: 17,
    };
    let second = RelayPathInstance {
        key: RelayPathKey {
            underlay: UnderlayProtocol::Tcp,
            index: 1,
        },
        path_instance_id: CarrierPathInstanceId::from_raw(18),
        attachment_id: 18,
    };
    let now = Instant::now();
    let persistence = Duration::from_millis(300);
    let observations = [
        ReliablePathStalenessObservation::with_persistence(first, true, persistence),
        ReliablePathStalenessObservation::with_persistence(second, true, persistence),
    ];
    let mut progress = ReliableRequestPathStaleness::default();

    assert!(progress.stale_paths_at(&observations, &[], now).is_empty());
    assert!(
        progress
            .stale_paths_at(&observations, &[second], now + Duration::from_millis(200),)
            .is_empty()
    );
    assert_eq!(
        progress
            .stale_paths_at(&observations, &[], now + persistence)
            .as_slice(),
        &[first],
        "progress on the second attachment cannot restart the first clock"
    );
    assert_eq!(
        progress
            .stale_paths_at(
                &observations,
                &[],
                now + persistence + Duration::from_millis(199),
            )
            .as_slice(),
        &[first]
    );
    assert_eq!(
        progress
            .stale_paths_at(
                &observations,
                &[],
                now + persistence + Duration::from_millis(200),
            )
            .as_slice(),
        &[first, second]
    );
}

#[test]
fn request_path_staleness_resets_on_exact_data_ack_progress() {
    let path = RelayPathInstance {
        key: RelayPathKey {
            underlay: UnderlayProtocol::Udp,
            index: 1,
        },
        path_instance_id: CarrierPathInstanceId::from_raw(11),
        attachment_id: 11,
    };
    let now = Instant::now();
    let persistence = Duration::from_millis(200);
    let mut progress = ReliableRequestPathStaleness::default();
    let observation = ReliablePathStalenessObservation::with_persistence(path, true, persistence);

    assert!(progress.stale_paths_at(&[observation], &[], now).is_empty());
    assert!(
        progress
            .stale_paths_at(&[observation], &[path], now + persistence)
            .is_empty()
    );
    assert!(
        progress
            .stale_paths_at(
                &[observation],
                &[],
                now + persistence + persistence - Duration::from_millis(1),
            )
            .is_empty()
    );
    assert_eq!(
        progress
            .stale_paths_at(&[observation], &[], now + persistence + persistence,)
            .as_slice(),
        &[path]
    );
}

#[test]
fn partial_data_ack_does_not_erase_request_path_staleness_evidence() {
    let path = RelayPathInstance {
        key: RelayPathKey {
            underlay: UnderlayProtocol::Tcp,
            index: 2,
        },
        path_instance_id: CarrierPathInstanceId::from_raw(13),
        attachment_id: 13,
    };
    let now = Instant::now();
    let persistence = Duration::from_millis(100);
    let mut progress = ReliableRequestPathStaleness::default();
    let observation = ReliablePathStalenessObservation::with_persistence(path, true, persistence);

    assert!(progress.stale_paths_at(&[observation], &[], now).is_empty());
    assert_eq!(
        progress
            .stale_paths_at(&[observation], &[], now + persistence)
            .as_slice(),
        &[path],
        "an ACK that does not prove progress on this attachment cannot restart it"
    );
}

#[test]
fn ack_gap_hold_does_not_replace_the_original_epoch() {
    let mut progress = ReliableAckGapReinjectionProgress::default();
    let ranges = [OffsetRange {
        start: 1024,
        end: 4096,
    }];
    let assigned = Instant::now();
    let at = |ms| assigned + Duration::from_millis(ms);
    let timing = |ms| crate::model::timing::ReliableDataAckGapTiming {
        assignment_at: assigned,
        loss_at: None,
        fallback_at: at(ms),
    };
    let target = Some(Duration::from_millis(30));
    assert_eq!(
        progress.observe_recovery_timing(&ranges, true, Some(timing(80)), target, None, at(81)),
        Some(at(80))
    );
    progress.hold_until(at(155));
    assert_eq!(progress.next_reinjection_deadline(), Some(at(155)));
    assert_eq!(progress.original_owner_recovery_deadline(), Some(at(155)));
    let resumed =
        progress.observe_recovery_timing(&ranges, true, Some(timing(400)), target, None, at(82));
    assert_eq!(
        resumed,
        Some(at(80)),
        "custody can hold a wake but cannot restart a mature clock on unchanged ownership"
    );

    progress.hold_until(at(170));
    let moved = [OffsetRange {
        start: 2048,
        end: 4096,
    }];
    assert_eq!(
        progress.observe_recovery_timing(&moved, true, Some(timing(400)), target, None, at(83)),
        Some(at(400))
    );
    assert_eq!(progress.original_owner_recovery_deadline(), Some(at(400)));
}

#[tokio::test]
async fn dormant_source_returns_grant_and_reenters_after_real_readiness() {
    use crate::runtime::stream::SessionSendBuffer;
    use tokio::io::AsyncWriteExt;
    let session = SessionSendBuffer::new(1);
    let mut idle = session.subscribe();
    let mut busy = session.subscribe();
    let mut retained = session.stream_reservation();
    let (mut writer, mut source) = tokio::io::duplex(1);
    let mut buf = bytes::BytesMut::new();
    let mut flow = crate::runtime::relay::flow::ReliableRelayFlowDemandTracker::new();
    let mut input = std::pin::pin!(read_admitted_payload(
        &mut source,
        &mut buf,
        &mut idle,
        &mut flow,
        1
    ));
    assert!(futures::poll!(&mut input).is_pending());
    assert_eq!(session.available_bytes(), 1);
    let other = session.reserve(&mut busy, 1).await;
    writer.write_all(b"X").await.unwrap();
    // Readiness cannot create another byte of capacity.
    assert!(futures::poll!(&mut input).is_pending());
    drop(other);
    let (n, grant) = input.await;
    assert_eq!(n.unwrap(), (1, Some(Bytes::from_static(b"X"))));
    grant.retain(&mut retained, 1);
    assert_eq!(session.used_bytes(), 1);
    retained.release(1);
    assert_eq!(session.used_bytes(), 0);
}

#[test]
fn dormant_head_refunds_the_next_reader_before_cancellation() {
    use crate::runtime::stream::SessionSendBuffer;
    let session = SessionSendBuffer::new(1);
    let mut owner = session.subscribe();
    let mut quiet = session.subscribe();
    let mut busy = session.subscribe();
    let mut first = Box::pin(session.reserve(&mut owner, 1));
    let owned = futures::FutureExt::now_or_never(first.as_mut()).unwrap();
    let mut empty = Box::pin(quiet.poll_with_capacity(1, |_, _| std::task::Poll::<()>::Pending));
    let mut other = Box::pin(session.reserve(&mut busy, 1));
    assert!(futures::FutureExt::now_or_never(empty.as_mut()).is_none());
    assert!(futures::FutureExt::now_or_never(other.as_mut()).is_none());
    drop(owned);
    assert!(futures::FutureExt::now_or_never(empty.as_mut()).is_none());
    let permit = futures::FutureExt::now_or_never(other.as_mut())
        .expect("pending head passed the grant to the waiting source");
    drop(empty);
    assert_eq!(session.used_bytes(), 1);
    drop(permit);
    assert_eq!(session.used_bytes(), 0);
}

#[tokio::test]
async fn admission_wait_is_distinct_from_a_pending_local_read() {
    use crate::runtime::relay::flow::{ReliableRelayFlowDemandTracker, ReliableRelayFlowSignals};
    use crate::runtime::stream::SessionSendBuffer;
    use tokio::io::AsyncWriteExt;
    let limits = MuxLimits::default();
    let request =
        crate::runtime::relay::flow::reliable_relay_bulk_path_open_threshold_bytes(None, limits)
            as usize;
    let window = PATH_OPEN_SCORE_BYTES;
    let session = SessionSendBuffer::new(window);
    for local_ready in [true, false] {
        let mut flow = ReliableRelayFlowDemandTracker::new();
        let base = request - window;
        flow.refresh(ReliableRelayFlowSignals::new(base as u64), None, limits);
        let mut mine = session.subscribe();
        let mut other = session.subscribe();
        let (mut writer, mut source) = tokio::io::duplex(request);
        let mut buffer = bytes::BytesMut::with_capacity(request);
        let half = window / 2;
        writer.write_all(&vec![1; half]).await.unwrap();
        let held = session.reserve(&mut other, window - half).await;
        let (read, grant) =
            read_admitted_payload(&mut source, &mut buffer, &mut mine, &mut flow, request).await;
        assert_eq!(read.unwrap().0, half);
        drop(grant);
        flow.refresh(
            ReliableRelayFlowSignals::new((base + half) as u64),
            None,
            limits,
        );
        let rest = session.reserve(&mut other, half).await;
        if local_ready {
            writer.write_all(&vec![1; half]).await.unwrap();
        }
        {
            let mut pending = std::pin::pin!(read_admitted_payload(
                &mut source,
                &mut buffer,
                &mut mine,
                &mut flow,
                request
            ));
            assert!(futures::poll!(&mut pending).is_pending());
            drop(rest);
            if !local_ready {
                assert!(futures::poll!(&mut pending).is_pending());
                writer.write_all(&vec![1; half]).await.unwrap();
            }
            let (read, grant) = pending.await;
            assert_eq!(read.unwrap().0, half);
            drop(grant);
        }
        drop(held);
        assert_eq!(session.available_bytes(), window);
        let decision = flow.refresh(ReliableRelayFlowSignals::new(request as u64), None, limits);
        assert_eq!(
            decision.lane,
            if local_ready {
                TrafficClass::Throughput
            } else {
                TrafficClass::Latency
            }
        );
    }
}
