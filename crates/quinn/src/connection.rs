use std::{
    any::Any,
    fmt,
    future::Future,
    io,
    net::{IpAddr, SocketAddr},
    pin::Pin,
    sync::{
        Arc,
        atomic::{AtomicU64, AtomicUsize, Ordering},
    },
    task::{Context, Poll, Waker, ready},
};

use bytes::Bytes;
use pin_project_lite::pin_project;
use rustc_hash::FxHashMap;
use thiserror::Error;
use tokio::sync::{Notify, futures::Notified, mpsc, oneshot};
use tracing::{Instrument, Span, debug_span};

use crate::{
    ConnectionEvent, Duration, Instant, VarInt,
    mutex::Mutex,
    recv_stream::RecvStream,
    runtime::{AsyncTimer, AsyncUdpSocket, Runtime, UdpPoller},
    send_stream::SendStream,
    udp_transmit,
};
use proto::{
    ActivePathSnapshot, ClosedStream, ConnectionError, ConnectionHandle, ConnectionStats, Dir,
    EndpointEvent, Side, StreamEvent, StreamId, congestion::Controller,
};

#[cfg(all(
    test,
    feature = "runtime-tokio",
    any(feature = "rustls-ring", feature = "rustls-aws-lc-rs")
))]
#[path = "tests_send_stream_observer.rs"]
mod tests_send_stream_observer;

#[path = "transmit_source.rs"]
mod transmit_source;
use transmit_source::{TransmitSource, TransmitSources};

/// In-progress connection attempt future
#[derive(Debug)]
pub struct Connecting {
    conn: Option<ConnectionRef>,
    connected: oneshot::Receiver<bool>,
    handshake_data_ready: Option<oneshot::Receiver<()>>,
}

impl Connecting {
    pub(crate) fn new(
        handle: ConnectionHandle,
        conn: proto::Connection,
        endpoint_events: mpsc::UnboundedSender<(ConnectionHandle, EndpointEvent)>,
        conn_events: mpsc::UnboundedReceiver<ConnectionEvent>,
        socket: Arc<dyn AsyncUdpSocket>,
        runtime: Arc<dyn Runtime>,
    ) -> Self {
        let (on_handshake_data_send, on_handshake_data_recv) = oneshot::channel();
        let (on_connected_send, on_connected_recv) = oneshot::channel();
        let (transmit_sources_tx, transmit_sources_rx) = mpsc::unbounded_channel();
        let conn = ConnectionRef::new(
            handle,
            conn,
            endpoint_events,
            conn_events,
            on_handshake_data_send,
            on_connected_send,
            socket,
            runtime.clone(),
            transmit_sources_tx,
        );

        let driver = ConnectionDriver {
            conn: conn.clone(),
            sources: TransmitSources::new(transmit_sources_rx),
        };
        let driver = conn.execution.wrap(driver);
        runtime.spawn(Box::pin(
            async {
                if let Err(e) = driver.await {
                    tracing::error!("I/O error: {e}");
                }
            }
            .instrument(Span::current()),
        ));

        Self {
            conn: Some(conn),
            connected: on_connected_recv,
            handshake_data_ready: Some(on_handshake_data_recv),
        }
    }

    /// Convert into a 0-RTT or 0.5-RTT connection at the cost of weakened security
    ///
    /// Returns `Ok` immediately if the local endpoint is able to attempt sending 0/0.5-RTT data.
    /// If so, the returned [`Connection`] can be used to send application data without waiting for
    /// the rest of the handshake to complete, at the cost of weakened cryptographic security
    /// guarantees. The returned [`ZeroRttAccepted`] future resolves when the handshake does
    /// complete, at which point subsequently opened streams and written data will have full
    /// cryptographic protection.
    ///
    /// ## Outgoing
    ///
    /// For outgoing connections, the initial attempt to convert to a [`Connection`] which sends
    /// 0-RTT data will proceed if the [`crypto::ClientConfig`][crate::crypto::ClientConfig]
    /// attempts to resume a previous TLS session. However, **the remote endpoint may not actually
    /// _accept_ the 0-RTT data**--yet still accept the connection attempt in general. This
    /// possibility is conveyed through the [`ZeroRttAccepted`] future--when the handshake
    /// completes, it resolves to true if the 0-RTT data was accepted and false if it was rejected.
    /// If it was rejected, the existence of streams opened and other application data sent prior
    /// to the handshake completing will not be conveyed to the remote application, and local
    /// operations on them will return `ZeroRttRejected` errors.
    ///
    /// A server may reject 0-RTT data at its discretion, but accepting 0-RTT data requires the
    /// relevant resumption state to be stored in the server, which servers may limit or lose for
    /// various reasons including not persisting resumption state across server restarts.
    ///
    /// If manually providing a [`crypto::ClientConfig`][crate::crypto::ClientConfig], check your
    /// implementation's docs for 0-RTT pitfalls.
    ///
    /// ## Incoming
    ///
    /// For incoming connections, conversion to 0.5-RTT will always fully succeed. `into_0rtt` will
    /// always return `Ok` and the [`ZeroRttAccepted`] will always resolve to true.
    ///
    /// If manually providing a [`crypto::ServerConfig`][crate::crypto::ServerConfig], check your
    /// implementation's docs for 0-RTT pitfalls.
    ///
    /// ## Security
    ///
    /// On outgoing connections, this enables transmission of 0-RTT data, which is vulnerable to
    /// replay attacks, and should therefore never invoke non-idempotent operations.
    ///
    /// On incoming connections, this enables transmission of 0.5-RTT data, which may be sent
    /// before TLS client authentication has occurred, and should therefore not be used to send
    /// data for which client authentication is being used.
    pub fn into_0rtt(mut self) -> Result<(Connection, ZeroRttAccepted), Self> {
        // This lock borrows `self` and would normally be dropped at the end of this scope, so we'll
        // have to release it explicitly before returning `self` by value.
        let conn = (self.conn.as_mut().unwrap()).state.lock("into_0rtt");

        let is_ok = conn.inner.has_0rtt() || conn.inner.side().is_server();
        drop(conn);

        if is_ok {
            let conn = self.conn.take().unwrap();
            Ok((Connection(conn), ZeroRttAccepted(self.connected)))
        } else {
            Err(self)
        }
    }

    /// Parameters negotiated during the handshake
    ///
    /// The dynamic type returned is determined by the configured
    /// [`Session`](proto::crypto::Session). For the default `rustls` session, the return value can
    /// be [`downcast`](Box::downcast) to a
    /// [`crypto::rustls::HandshakeData`](crate::crypto::rustls::HandshakeData).
    pub async fn handshake_data(&mut self) -> Result<Box<dyn Any>, ConnectionError> {
        // Taking &mut self allows us to use a single oneshot channel rather than dealing with
        // potentially many tasks waiting on the same event. It's a bit of a hack, but keeps things
        // simple.
        if let Some(x) = self.handshake_data_ready.take() {
            let _ = x.await;
        }
        let conn = self.conn.as_ref().unwrap();
        let inner = conn.state.lock("handshake");
        inner
            .inner
            .crypto_session()
            .handshake_data()
            .ok_or_else(|| {
                inner
                    .error
                    .clone()
                    .expect("spurious handshake data ready notification")
            })
    }

    /// The local IP address which was used when the peer established
    /// the connection
    ///
    /// This can be different from the address the endpoint is bound to, in case
    /// the endpoint is bound to a wildcard address like `0.0.0.0` or `::`.
    ///
    /// This will return `None` for clients, or when the platform does not expose this
    /// information. See [`quinn_udp::RecvMeta::dst_ip`](udp::RecvMeta::dst_ip) for a list of
    /// supported platforms when using [`quinn_udp`](udp) for I/O, which is the default.
    ///
    /// Will panic if called after `poll` has returned `Ready`.
    pub fn local_ip(&self) -> Option<IpAddr> {
        let conn = self.conn.as_ref().unwrap();
        let inner = conn.state.lock("local_ip");

        inner.inner.local_ip()
    }

    /// The peer's UDP address
    ///
    /// Will panic if called after `poll` has returned `Ready`.
    pub fn remote_address(&self) -> SocketAddr {
        let conn_ref: &ConnectionRef = self.conn.as_ref().expect("used after yielding Ready");
        conn_ref.state.lock("remote_address").inner.remote_address()
    }
}

impl Future for Connecting {
    type Output = Result<Connection, ConnectionError>;
    fn poll(mut self: Pin<&mut Self>, cx: &mut Context) -> Poll<Self::Output> {
        Pin::new(&mut self.connected).poll(cx).map(|_| {
            let conn = self.conn.take().unwrap();
            let inner = conn.state.lock("connecting");
            if inner.connected {
                drop(inner);
                Ok(Connection(conn))
            } else {
                Err(inner
                    .error
                    .clone()
                    .expect("connected signaled without connection success or error"))
            }
        })
    }
}

/// Future that completes when a connection is fully established
///
/// For clients, the resulting value indicates if 0-RTT was accepted. For servers, the resulting
/// value is meaningless.
pub struct ZeroRttAccepted(oneshot::Receiver<bool>);

impl Future for ZeroRttAccepted {
    type Output = bool;
    fn poll(mut self: Pin<&mut Self>, cx: &mut Context) -> Poll<Self::Output> {
        Pin::new(&mut self.0).poll(cx).map(|x| x.unwrap_or(false))
    }
}

/// A future that drives protocol logic for a connection
///
/// This future handles the protocol logic for a single connection, routing events from the
/// `Connection` API object to the `Endpoint` task and the related stream-related interfaces.
/// It also keeps track of outstanding timeouts for the `Connection`.
///
/// If the connection encounters an error condition, this future will yield an error. It will
/// terminate (yielding `Ok(())`) if the connection was closed without error. Unlike other
/// connection-related futures, this waits for the draining period to complete to ensure that
/// packets still in flight from the peer are handled gracefully.
#[must_use = "connection drivers must be spawned for their connections to function"]
#[derive(Debug)]
struct ConnectionDriver {
    conn: ConnectionRef,
    sources: TransmitSources,
}

impl Future for ConnectionDriver {
    type Output = Result<(), io::Error>;

    fn poll(self: Pin<&mut Self>, cx: &mut Context) -> Poll<Self::Output> {
        let this = self.get_mut();
        this.sources.receive(cx);
        // One budget for the entire driver turn, including inline source refills.
        let mut transmits = 0;
        // Reuse the existing driver's work quantum; do not reset on inline producer refills.
        let mut datagram_expiry_remaining = MAX_TRANSMIT_DATAGRAMS;
        loop {
            let mut conn = this.conn.state.lock("poll");
            let span = debug_span!("drive", id = conn.handle.0);
            let _guard = span.enter();

            if let Err(e) = conn.process_conn_events(&this.conn.shared, &this.sources, cx) {
                conn.terminate(e, &this.conn.shared);
                drop(conn);
                this.sources.close();
                return Poll::Ready(Ok(()));
            }
            if !this.sources.is_empty() {
                // ACK/flow-control and packetization wakes must be forwarded
                // before checking whether any producer became ready.
                conn.forward_app_events(&this.conn.shared);
                let terminal = conn.error.is_some();
                if terminal || this.sources.needs_poll(cx) {
                    if conn
                        .driver
                        .as_ref()
                        .is_none_or(|old| !old.will_wake(cx.waker()))
                    {
                        conn.driver = Some(cx.waker().clone());
                    }
                    drop(conn);
                    if terminal {
                        this.sources.close();
                    } else {
                        this.sources.poll_ready(cx);
                    }
                    conn = this.conn.state.lock("poll_after_source");
                }
            }

            let (mut keep_going, source_ready) = if transmits >= MAX_TRANSMIT_DATAGRAMS {
                (true, false)
            } else {
                match conn.drive_transmit(
                    cx,
                    &this.conn.shared,
                    !this.sources.is_empty(),
                    &mut transmits,
                ) {
                    Ok(result) => result,
                    Err(error) => {
                        // Publish fatal local failure before dropping sources,
                        // including those holding public connection handles.
                        if conn.error.is_none() {
                            conn.terminate(
                                ConnectionError::TransportError(proto::TransportError {
                                    code: proto::TransportErrorCode::INTERNAL_ERROR,
                                    frame: None,
                                    reason: format!("local UDP transmit failed: {error}"),
                                }),
                                &this.conn.shared,
                            );
                        }
                        drop(conn);
                        this.sources.close();
                        return Poll::Ready(Err(error));
                    }
                }
            };
            keep_going |= conn.drive_timer(cx, &mut datagram_expiry_remaining);
            conn.forward_endpoint_events();
            conn.forward_app_events(&this.conn.shared);

            if conn.error.is_some() {
                // A source destructor can wake native work. Publish the driver
                // waker before releasing its mutex, including during draining.
                if conn
                    .driver
                    .as_ref()
                    .is_none_or(|old| !old.will_wake(cx.waker()))
                {
                    conn.driver = Some(cx.waker().clone());
                }
                drop(conn);
                this.sources.close();
                conn = this.conn.state.lock("poll_after_source_close");
            }
            if source_ready && !this.sources.is_empty() {
                // The actual packetization event has now been forwarded. Do
                // not call poll_transmit again until its ready source had the
                // inline opportunity, even at the last datagram of this turn.
                if conn
                    .driver
                    .as_ref()
                    .is_none_or(|old| !old.will_wake(cx.waker()))
                {
                    conn.driver = Some(cx.waker().clone());
                }
                drop(conn);
                continue;
            }
            if !conn.inner.is_drained() {
                if keep_going {
                    cx.waker().wake_by_ref();
                } else if conn
                    .driver
                    .as_ref()
                    .is_none_or(|old| !old.will_wake(cx.waker()))
                {
                    conn.driver = Some(cx.waker().clone());
                }
                return Poll::Pending;
            }
            if conn.error.is_none() {
                unreachable!("drained connections always have an error");
            }
            return Poll::Ready(Ok(()));
        }
    }
}

/// A QUIC connection.
///
/// If all references to a connection (including every clone of the `Connection` handle, streams of
/// incoming streams, and the various stream types) have been dropped, then the connection will be
/// automatically closed with an `error_code` of 0 and an empty `reason`. You can also close the
/// connection explicitly by calling [`Connection::close()`].
///
/// Closing the connection immediately abandons efforts to deliver data to the peer.  Upon
/// receiving CONNECTION_CLOSE the peer *may* drop any stream data not yet delivered to the
/// application. [`Connection::close()`] describes in more detail how to gracefully close a
/// connection without losing application data.
///
/// May be cloned to obtain another handle to the same connection.
///
/// [`Connection::close()`]: Connection::close
#[derive(Debug, Clone)]
pub struct Connection(ConnectionRef);

impl Connection {
    /// Join an authenticated session's execution domain exactly once.
    ///
    /// This fences the entire current unauthenticated driver poll before
    /// returning. Call before publishing application ownership, without holding
    /// Native, Product or source locks. It can wait for one finite driver poll.
    /// Existing children must not be moved between live session domains.
    pub fn bind_execution_domain(
        &self,
        domain: crate::ExecutionDomain,
    ) -> Result<(), crate::ExecutionDomainConflict> {
        self.0.execution.bind(domain)
    }

    /// The bound execution domain, if authentication has established one.
    pub fn execution_domain(&self) -> Option<crate::ExecutionDomain> {
        self.0.execution.domain()
    }

    /// Register an opt-in producer polled by this connection's driver.
    ///
    /// The driver polls this future outside the native connection mutex and
    /// forwards its wakes, including ordinary source availability and native
    /// flow credit. An exact packetization event gives a ready producer an
    /// inline opportunity before the next native transmit poll, within the
    /// existing per-turn datagram budget. Each poll must perform finite,
    /// cooperative work; an in-progress write must stay owned across Pending.
    ///
    /// The driver owns the future until completion or connection termination,
    /// and drops it outside native state. Registering after termination fails.
    /// Native pacing and congestion control remain responsible for transmission.
    pub fn register_transmit_source(
        &self,
        source: Pin<Box<dyn Future<Output = ()> + Send + 'static>>,
    ) -> Result<(), ConnectionError> {
        let state = self.0.state.lock("register_transmit_source");
        if let Some(error) = state.error.clone() {
            drop(state);
            return Err(error);
        }
        // Publication is fenced with termination. Sending only enqueues the
        // future; neither it nor a returned SendError may be dropped while
        // native is locked, because owned stream destructors can lock native.
        let sent = self.0.transmit_sources.send(source);
        drop(state);
        if let Err(rejected) = sent {
            drop(rejected);
            return Err(self
                .close_reason()
                .unwrap_or(ConnectionError::LocallyClosed));
        }
        Ok(())
    }

    /// Initiate a new outgoing unidirectional stream.
    ///
    /// Streams are cheap and instantaneous to open unless blocked by flow control. As a
    /// consequence, the peer won't be notified that a stream has been opened until the stream is
    /// actually used.
    pub fn open_uni(&self) -> OpenUni<'_> {
        OpenUni {
            conn: &self.0,
            notify: self.0.shared.stream_budget_available[Dir::Uni as usize].notified(),
        }
    }

    /// Initiate a new outgoing bidirectional stream.
    ///
    /// Streams are cheap and instantaneous to open unless blocked by flow control. As a
    /// consequence, the peer won't be notified that a stream has been opened until the stream is
    /// actually used. Calling [`open_bi()`] then waiting on the [`RecvStream`] without writing
    /// anything to [`SendStream`] will never succeed.
    ///
    /// [`open_bi()`]: crate::Connection::open_bi
    /// [`SendStream`]: crate::SendStream
    /// [`RecvStream`]: crate::RecvStream
    pub fn open_bi(&self) -> OpenBi<'_> {
        OpenBi {
            conn: &self.0,
            notify: self.0.shared.stream_budget_available[Dir::Bi as usize].notified(),
        }
    }

    /// Accept the next incoming uni-directional stream
    pub fn accept_uni(&self) -> AcceptUni<'_> {
        AcceptUni {
            conn: &self.0,
            notify: self.0.shared.stream_incoming[Dir::Uni as usize].notified(),
        }
    }

    /// Accept the next incoming bidirectional stream
    ///
    /// **Important Note**: The `Connection` that calls [`open_bi()`] must write to its [`SendStream`]
    /// before the other `Connection` is able to `accept_bi()`. Calling [`open_bi()`] then
    /// waiting on the [`RecvStream`] without writing anything to [`SendStream`] will never succeed.
    ///
    /// [`accept_bi()`]: crate::Connection::accept_bi
    /// [`open_bi()`]: crate::Connection::open_bi
    /// [`SendStream`]: crate::SendStream
    /// [`RecvStream`]: crate::RecvStream
    pub fn accept_bi(&self) -> AcceptBi<'_> {
        AcceptBi {
            conn: &self.0,
            notify: self.0.shared.stream_incoming[Dir::Bi as usize].notified(),
        }
    }

    /// Receive an application datagram
    pub fn read_datagram(&self) -> ReadDatagram<'_> {
        ReadDatagram {
            conn: &self.0,
            notify: self.0.shared.datagram_received.notified(),
        }
    }

    /// Wait for the connection to be closed for any reason
    ///
    /// Despite the return type's name, closed connections are often not an error condition at the
    /// application layer. Cases that might be routine include [`ConnectionError::LocallyClosed`]
    /// and [`ConnectionError::ApplicationClosed`].
    pub async fn closed(&self) -> ConnectionError {
        {
            let conn = self.0.state.lock("closed");
            if let Some(error) = conn.error.as_ref() {
                return error.clone();
            }
            // Construct the future while the lock is held to ensure we can't miss a wakeup if
            // the `Notify` is signaled immediately after we release the lock. `await` it after
            // the lock guard is out of scope.
            self.0.shared.closed.notified()
        }
        .await;
        self.0
            .state
            .lock("closed")
            .error
            .as_ref()
            .expect("closed without an error")
            .clone()
    }

    /// If the connection is closed, the reason why.
    ///
    /// Returns `None` if the connection is still open.
    pub fn close_reason(&self) -> Option<ConnectionError> {
        self.0.state.lock("close_reason").error.clone()
    }

    /// Close the connection immediately.
    ///
    /// Pending operations will fail immediately with [`ConnectionError::LocallyClosed`]. No
    /// more data is sent to the peer and the peer may drop buffered data upon receiving
    /// the CONNECTION_CLOSE frame.
    ///
    /// `error_code` and `reason` are not interpreted, and are provided directly to the peer.
    ///
    /// `reason` will be truncated to fit in a single packet with overhead; to improve odds that it
    /// is preserved in full, it should be kept under 1KiB.
    ///
    /// # Gracefully closing a connection
    ///
    /// Only the peer last receiving application data can be certain that all data is
    /// delivered. The only reliable action it can then take is to close the connection,
    /// potentially with a custom error code. The delivery of the final CONNECTION_CLOSE
    /// frame is very likely if both endpoints stay online long enough, and
    /// [`Endpoint::wait_idle()`] can be used to provide sufficient time. Otherwise, the
    /// remote peer will time out the connection, provided that the idle timeout is not
    /// disabled.
    ///
    /// The sending side can not guarantee all stream data is delivered to the remote
    /// application. It only knows the data is delivered to the QUIC stack of the remote
    /// endpoint. Once the local side sends a CONNECTION_CLOSE frame in response to calling
    /// [`close()`] the remote endpoint may drop any data it received but is as yet
    /// undelivered to the application, including data that was acknowledged as received to
    /// the local endpoint.
    ///
    /// [`ConnectionError::LocallyClosed`]: crate::ConnectionError::LocallyClosed
    /// [`Endpoint::wait_idle()`]: crate::Endpoint::wait_idle
    /// [`close()`]: Connection::close
    pub fn close(&self, error_code: VarInt, reason: &[u8]) {
        let conn = &mut *self.0.state.lock("close");
        conn.close(error_code, Bytes::copy_from_slice(reason), &self.0.shared);
    }

    /// Transmit `data` as an unreliable, unordered application datagram
    ///
    /// Application datagrams are a low-level primitive. They may be lost or delivered out of order,
    /// and `data` must both fit inside a single QUIC packet and be smaller than the maximum
    /// dictated by the peer.
    ///
    /// Previously queued datagrams which are still unsent may be discarded to make space for this
    /// datagram, in order of oldest to newest.
    pub fn send_datagram(&self, data: Bytes) -> Result<(), SendDatagramError> {
        let conn = &mut *self.0.state.lock("send_datagram");
        if let Some(ref x) = conn.error {
            return Err(SendDatagramError::ConnectionLost(x.clone()));
        }
        use proto::SendDatagramError::*;
        let result = conn.inner.datagrams().send(data, true);
        if conn.refresh_datagram_capacity() {
            self.0.shared.datagrams_unblocked.notify_waiters();
        }
        match result {
            Ok(()) => {
                conn.wake();
                Ok(())
            }
            Err(e) => Err(match e {
                Blocked(..) => unreachable!(),
                UnsupportedByPeer => SendDatagramError::UnsupportedByPeer,
                Disabled => SendDatagramError::Disabled,
                TooLarge => SendDatagramError::TooLarge,
            }),
        }
    }

    /// Atomically admit a batch of unreliable datagrams without evicting queued data.
    ///
    /// Validation and admission share the connection state lock. An error guarantees that
    /// none of this batch was queued. `Blocked` is a bounded refusal, not a waiter or a
    /// connection failure. Existing queued messages take precedence over newer batches.
    ///
    /// Admission is not transmission or delivery. Later calls to the evicting
    /// [`send_datagram`](Self::send_datagram) API can still discard an admitted batch.
    /// Other native loss and path-MTU rules remain unchanged. Callers must bound batch size.
    pub fn try_send_datagram_batch(&self, data: Vec<Bytes>) -> Result<(), SendDatagramBatchError> {
        self.try_send_datagram_batch_inner(data, None)
    }

    /// Admit one atomic batch with an optional local-custody lifetime boundary.
    ///
    /// `expires_at` must use the connection runtime's monotonic clock. Expiry discards only
    /// entries not yet packetized; an encoded packet can still be sent or received later.
    /// Expiry is a local drop, never a positive delivery signal or connection error.
    pub fn try_send_datagram_batch_until(
        &self,
        data: Vec<Bytes>,
        expires_at: Instant,
    ) -> Result<(), SendDatagramBatchError> {
        self.try_send_datagram_batch_inner(data, Some(expires_at))
    }

    /// Coherent native-capability snapshot for sizing before atomic admission.
    /// The returned cursor owns no live application handle; waiting or refreshing
    /// a closed lifetime returns its terminal reason.
    pub fn datagram_capacity_cursor(&self) -> DatagramCapacityCursor {
        let mut conn = self.0.state.lock("datagram_capacity_cursor");
        DatagramCapacityCursor {
            connection: Arc::downgrade(&self.0.0),
            snapshot: conn.observe_datagram_capacity(&self.0.shared),
        }
    }

    /// Atomically admit a timed batch, or capture its exact same-lock refusal.
    /// A failed call cannot create capacity progress. Existing batch ownership,
    /// expiry, no-eviction and zero-admission error semantics are unchanged.
    pub fn try_send_datagram_batch_until_observed(
        &self,
        data: Vec<Bytes>,
        expires_at: Instant,
    ) -> Result<(), ObservedSendDatagramBatchError> {
        let mut conn = self.0.state.lock("try_send_datagram_batch_until_observed");
        Self::try_send_datagram_batch_locked(&mut conn, data, Some(expires_at)).map_err(
            |(error, charge)| ObservedSendDatagramBatchError {
                error,
                charge,
                capacity: DatagramCapacityCursor {
                    connection: Arc::downgrade(&self.0.0),
                    snapshot: conn.observe_datagram_capacity(&self.0.shared),
                },
            },
        )
    }

    fn try_send_datagram_batch_inner(
        &self,
        data: Vec<Bytes>,
        expires_at: Option<Instant>,
    ) -> Result<(), SendDatagramBatchError> {
        let conn = &mut *self.0.state.lock("try_send_datagram_batch");
        Self::try_send_datagram_batch_locked(conn, data, expires_at)
            .map_err(|(error, _charge)| error)
    }

    fn try_send_datagram_batch_locked(
        conn: &mut State,
        data: Vec<Bytes>,
        expires_at: Option<Instant>,
    ) -> Result<(), (SendDatagramBatchError, Option<proto::DatagramBatchCharge>)> {
        if let Some(ref error) = conn.error {
            return Err((SendDatagramBatchError::ConnectionLost(error.clone()), None));
        }
        use proto::SendDatagramBatchError as ProtoError;
        let result = match expires_at {
            Some(deadline) => {
                let now = conn.runtime.now();
                conn.inner
                    .datagrams()
                    .try_send_batch_until_with_charge(data, deadline, now)
            }
            None => conn
                .inner
                .datagrams()
                .try_send_batch(data)
                .map_err(|error| (error, None)),
        };
        result.map_err(|(error, charge)| {
            let error = match error {
                ProtoError::Expired => SendDatagramBatchError::Expired,
                ProtoError::UnsupportedByPeer => SendDatagramBatchError::UnsupportedByPeer,
                ProtoError::Disabled => SendDatagramBatchError::Disabled,
                ProtoError::TooLarge => SendDatagramBatchError::TooLarge,
                ProtoError::BufferTooSmall => SendDatagramBatchError::BufferTooSmall,
                ProtoError::Blocked => SendDatagramBatchError::Blocked,
            };
            (error, charge)
        })?;
        conn.wake();
        Ok(())
    }

    /// Transmit `data` as an unreliable, unordered application datagram
    ///
    /// Unlike [`send_datagram()`], this method will wait for buffer space during congestion
    /// conditions, which effectively prioritizes old datagrams over new datagrams.
    ///
    /// See [`send_datagram()`] for details.
    ///
    /// [`send_datagram()`]: Connection::send_datagram
    pub fn send_datagram_wait(&self, data: Bytes) -> SendDatagram<'_> {
        SendDatagram {
            conn: &self.0,
            data: Some(data),
            notify: self.0.shared.datagrams_unblocked.notified(),
        }
    }

    /// Compute the maximum size of datagrams that may be passed to [`send_datagram()`].
    ///
    /// Returns `None` if datagrams are unsupported by the peer or disabled locally.
    ///
    /// This may change over the lifetime of a connection according to variation in the path MTU
    /// estimate. The peer can also enforce an arbitrarily small fixed limit, but if the peer's
    /// limit is large this is guaranteed to be a little over a kilobyte at minimum.
    ///
    /// Not necessarily the maximum size of received datagrams.
    ///
    /// [`send_datagram()`]: Connection::send_datagram
    pub fn max_datagram_size(&self) -> Option<usize> {
        self.0
            .state
            .lock("max_datagram_size")
            .inner
            .datagrams()
            .max_size()
    }

    /// Bytes available in the outgoing datagram buffer
    ///
    /// When greater than zero, a datagram of at most this size fits without dropping older
    /// datagrams, provided no other sender consumes buffer space before the send. This is a
    /// snapshot, not a reservation. The peer and path maximum still apply.
    pub fn datagram_send_buffer_space(&self) -> usize {
        self.0
            .state
            .lock("datagram_send_buffer_space")
            .inner
            .datagrams()
            .send_buffer_space()
    }

    /// The side of the connection (client or server)
    pub fn side(&self) -> Side {
        self.0.state.lock("side").inner.side()
    }

    /// The peer's UDP address
    ///
    /// If `ServerConfig::migration` is `true`, clients may change addresses at will, e.g. when
    /// switching to a cellular internet connection.
    pub fn remote_address(&self) -> SocketAddr {
        self.0.state.lock("remote_address").inner.remote_address()
    }

    /// Last validated peer address and a monotonically increasing revision.
    /// Provisional migration and failed validation never replace this value.
    pub fn validated_remote_address(&self) -> Option<(u64, SocketAddr)> {
        self.0
            .state
            .lock("validated_remote_address")
            .inner
            .validated_remote_address()
    }

    /// Wait for a confirmed peer-address observation newer than `after_revision`.
    ///
    /// Initial validation is revision one. This is a latest-state notification:
    /// a slow consumer can observe a revision gap when successive validations
    /// coalesce. No timer or packet polling is installed by this future.
    pub async fn validated_remote_address_changed(
        &self,
        after_revision: u64,
    ) -> Result<(u64, SocketAddr), ConnectionError> {
        loop {
            let notified = {
                let state = self.0.state.lock("validated_remote_address_changed");
                if let Some(observation) = state.inner.validated_remote_address() {
                    if observation.0 > after_revision {
                        return Ok(observation);
                    }
                }
                if let Some(error) = &state.error {
                    return Err(error.clone());
                }
                // Register while holding the driver lock, so neither a path
                // confirmation nor connection termination can be missed.
                self.0.shared.validated_remote_changed.notified()
            };
            notified.await;
        }
    }

    /// The local IP address which was used when the peer established
    /// the connection
    ///
    /// This can be different from the address the endpoint is bound to, in case
    /// the endpoint is bound to a wildcard address like `0.0.0.0` or `::`.
    ///
    /// This will return `None` for clients, or when the platform does not expose this
    /// information. See [`quinn_udp::RecvMeta::dst_ip`](udp::RecvMeta::dst_ip) for a list of
    /// supported platforms when using [`quinn_udp`](udp) for I/O, which is the default.
    pub fn local_ip(&self) -> Option<IpAddr> {
        self.0.state.lock("local_ip").inner.local_ip()
    }

    /// Wait for a path timing observation after an idle RTT request.
    /// For a single metrics reader. Notifications coalesce. Read current
    /// metrics on wake, as the active path may have changed.
    pub async fn idle_rtt_sampled(&self) {
        self.0.shared.idle_rtt_sampled.notified().await;
    }

    /// Current best estimate of this connection's latency (round-trip-time)
    pub fn rtt(&self) -> Duration {
        self.0.state.lock("rtt").inner.rtt()
    }

    /// Returns connection statistics
    pub fn stats(&self) -> ConnectionStats {
        self.0.state.lock("stats").inner.stats()
    }

    /// Current state of the congestion control algorithm, for debugging purposes
    pub fn congestion_state(&self) -> Box<dyn Controller> {
        self.0
            .state
            .lock("congestion_state")
            .inner
            .congestion_state()
            .clone_box()
    }

    /// Snapshot the exact active path and its congestion controller atomically.
    ///
    /// Unlike separate [`Self::stats`] and [`Self::congestion_state`] calls,
    /// the returned RTT, flight, application-limited state, and controller
    /// clone all come from one acquisition of the connection-state lock.
    pub fn active_path_snapshot(&self) -> ActivePathSnapshot {
        self.0
            .state
            .lock("active_path_snapshot")
            .inner
            .active_path_snapshot()
    }

    /// Observe active-path state and its installed congestion controller
    /// without cloning controller state.
    ///
    /// The callback runs synchronously while the connection-state lock is
    /// held. It must be short, return owned data, and must not call back into
    /// this connection. The returned value cannot borrow from the view.
    pub fn with_active_path_snapshot<R>(
        &self,
        observe: impl for<'a> FnOnce(proto::ActivePathSnapshotRef<'a>) -> R,
    ) -> R {
        self.0
            .state
            .lock("with_active_path_snapshot")
            .inner
            .with_active_path_snapshot(observe)
    }

    /// Notify the active congestion controller that authenticated application
    /// traffic may now be offered on this connection.
    ///
    /// The notification is serialized with packet processing and path changes
    /// by the connection-state lock.
    pub fn mark_application_ready(&self) {
        self.0
            .state
            .lock("mark_application_ready")
            .inner
            .mark_application_ready();
    }

    /// Parameters negotiated during the handshake
    ///
    /// Guaranteed to return `Some` on fully established connections or after
    /// [`Connecting::handshake_data()`] succeeds. See that method's documentations for details on
    /// the returned value.
    ///
    /// [`Connection::handshake_data()`]: crate::Connecting::handshake_data
    pub fn handshake_data(&self) -> Option<Box<dyn Any>> {
        self.0
            .state
            .lock("handshake_data")
            .inner
            .crypto_session()
            .handshake_data()
    }

    /// Cryptographic identity of the peer
    ///
    /// The dynamic type returned is determined by the configured
    /// [`Session`](proto::crypto::Session). For the default `rustls` session, the return value can
    /// be [`downcast`](Box::downcast) to a <code>Vec<[rustls::pki_types::CertificateDer]></code>
    pub fn peer_identity(&self) -> Option<Box<dyn Any>> {
        self.0
            .state
            .lock("peer_identity")
            .inner
            .crypto_session()
            .peer_identity()
    }

    /// A stable identifier for this connection
    ///
    /// Peer addresses and connection IDs can change, but this value will remain
    /// fixed for the lifetime of the connection.
    pub fn stable_id(&self) -> usize {
        self.0.stable_id()
    }

    /// Update traffic keys spontaneously
    ///
    /// This primarily exists for testing purposes.
    pub fn force_key_update(&self) {
        let mut conn = self.0.state.lock("force_key_update");
        conn.inner.force_key_update();
        if conn.refresh_datagram_capacity() {
            self.0.shared.datagrams_unblocked.notify_waiters();
        }
    }

    /// Derive keying material from this connection's TLS session secrets.
    ///
    /// When both peers call this method with the same `label` and `context`
    /// arguments and `output` buffers of equal length, they will get the
    /// same sequence of bytes in `output`. These bytes are cryptographically
    /// strong and pseudorandom, and are suitable for use as keying material.
    ///
    /// See [RFC5705](https://tools.ietf.org/html/rfc5705) for more information.
    pub fn export_keying_material(
        &self,
        output: &mut [u8],
        label: &[u8],
        context: &[u8],
    ) -> Result<(), proto::crypto::ExportKeyingMaterialError> {
        self.0
            .state
            .lock("export_keying_material")
            .inner
            .crypto_session()
            .export_keying_material(output, label, context)
    }

    /// Modify the number of remotely initiated unidirectional streams that may be concurrently open
    ///
    /// No streams may be opened by the peer unless fewer than `count` are already open. Large
    /// `count`s increase both minimum and worst-case memory consumption.
    pub fn set_max_concurrent_uni_streams(&self, count: VarInt) {
        let mut conn = self.0.state.lock("set_max_concurrent_uni_streams");
        conn.inner.set_max_concurrent_streams(Dir::Uni, count);
        // May need to send MAX_STREAMS to make progress
        conn.wake();
    }

    /// See [`proto::TransportConfig::send_window()`]
    pub fn set_send_window(&self, send_window: u64) {
        let mut conn = self.0.state.lock("set_send_window");
        conn.inner.set_send_window(send_window);
        conn.wake();
    }

    /// Set the transmission priority of an existing send stream by identity.
    ///
    /// Protocol adapters can learn a stream's identity only after queuing
    /// initial headers. Include those bytes at the next scheduling decision,
    /// preserving packetized data and any interrupted non-fair turn.
    pub fn set_stream_priority(&self, stream: StreamId, priority: i32) -> Result<(), ClosedStream> {
        let mut conn = self.0.state.lock("set_stream_priority");
        conn.inner.send_stream(stream).reprioritize(priority)?;
        Ok(())
    }

    /// Get the transmission priority of an existing send stream by identity.
    pub fn stream_priority(&self, stream: StreamId) -> Result<i32, ClosedStream> {
        self.0
            .state
            .lock("stream_priority")
            .inner
            .send_stream(stream)
            .priority()
    }

    /// Observe acceptance and first packet construction on an existing send stream.
    ///
    /// Creation is unavailable until the handshake completes: rejected 0-RTT can
    /// rewind offsets and reuse stream IDs. The ID must identify the caller's
    /// current established stream, not an abandoned early-data stream. H3 and
    /// other adapters may retain this identity while owning the concrete sender.
    pub fn observe_send_stream(
        &self,
        stream: StreamId,
    ) -> Result<crate::SendStreamObserver, crate::SendStreamObservationError> {
        crate::SendStreamObserver::new(self.0.clone(), stream)
    }

    /// See [`proto::TransportConfig::receive_window()`]
    pub fn set_receive_window(&self, receive_window: VarInt) {
        let mut conn = self.0.state.lock("set_receive_window");
        conn.inner.set_receive_window(receive_window);
        conn.wake();
    }

    /// Modify the number of remotely initiated bidirectional streams that may be concurrently open
    ///
    /// No streams may be opened by the peer unless fewer than `count` are already open. Large
    /// `count`s increase both minimum and worst-case memory consumption.
    pub fn set_max_concurrent_bi_streams(&self, count: VarInt) {
        let mut conn = self.0.state.lock("set_max_concurrent_bi_streams");
        conn.inner.set_max_concurrent_streams(Dir::Bi, count);
        // May need to send MAX_STREAMS to make progress
        conn.wake();
    }
}

pin_project! {
    /// Future produced by [`Connection::open_uni`]
    pub struct OpenUni<'a> {
        conn: &'a ConnectionRef,
        #[pin]
        notify: Notified<'a>,
    }
}

impl Future for OpenUni<'_> {
    type Output = Result<SendStream, ConnectionError>;
    fn poll(self: Pin<&mut Self>, ctx: &mut Context<'_>) -> Poll<Self::Output> {
        let this = self.project();
        let (conn, id, is_0rtt) = ready!(poll_open(ctx, this.conn, this.notify, Dir::Uni))?;
        Poll::Ready(Ok(SendStream::new(conn, id, is_0rtt)))
    }
}

pin_project! {
    /// Future produced by [`Connection::open_bi`]
    pub struct OpenBi<'a> {
        conn: &'a ConnectionRef,
        #[pin]
        notify: Notified<'a>,
    }
}

impl Future for OpenBi<'_> {
    type Output = Result<(SendStream, RecvStream), ConnectionError>;
    fn poll(self: Pin<&mut Self>, ctx: &mut Context<'_>) -> Poll<Self::Output> {
        let this = self.project();
        let (conn, id, is_0rtt) = ready!(poll_open(ctx, this.conn, this.notify, Dir::Bi))?;

        Poll::Ready(Ok((
            SendStream::new(conn.clone(), id, is_0rtt),
            RecvStream::new(conn, id, is_0rtt),
        )))
    }
}

fn poll_open<'a>(
    ctx: &mut Context<'_>,
    conn: &'a ConnectionRef,
    mut notify: Pin<&mut Notified<'a>>,
    dir: Dir,
) -> Poll<Result<(ConnectionRef, StreamId, bool), ConnectionError>> {
    let mut state = conn.state.lock("poll_open");
    if let Some(ref e) = state.error {
        return Poll::Ready(Err(e.clone()));
    } else if let Some(id) = state.inner.streams().open(dir) {
        let is_0rtt = state.inner.side().is_client() && state.inner.is_handshaking();
        drop(state); // Release the lock so clone can take it
        return Poll::Ready(Ok((conn.clone(), id, is_0rtt)));
    }
    loop {
        match notify.as_mut().poll(ctx) {
            // `state` lock ensures we didn't race with readiness
            Poll::Pending => return Poll::Pending,
            // Spurious wakeup, get a new future
            Poll::Ready(()) => {
                notify.set(conn.shared.stream_budget_available[dir as usize].notified())
            }
        }
    }
}

pin_project! {
    /// Future produced by [`Connection::accept_uni`]
    pub struct AcceptUni<'a> {
        conn: &'a ConnectionRef,
        #[pin]
        notify: Notified<'a>,
    }
}

impl Future for AcceptUni<'_> {
    type Output = Result<RecvStream, ConnectionError>;

    fn poll(self: Pin<&mut Self>, ctx: &mut Context<'_>) -> Poll<Self::Output> {
        let this = self.project();
        let (conn, id, is_0rtt) = ready!(poll_accept(ctx, this.conn, this.notify, Dir::Uni))?;
        Poll::Ready(Ok(RecvStream::new(conn, id, is_0rtt)))
    }
}

pin_project! {
    /// Future produced by [`Connection::accept_bi`]
    pub struct AcceptBi<'a> {
        conn: &'a ConnectionRef,
        #[pin]
        notify: Notified<'a>,
    }
}

impl Future for AcceptBi<'_> {
    type Output = Result<(SendStream, RecvStream), ConnectionError>;

    fn poll(self: Pin<&mut Self>, ctx: &mut Context<'_>) -> Poll<Self::Output> {
        let this = self.project();
        let (conn, id, is_0rtt) = ready!(poll_accept(ctx, this.conn, this.notify, Dir::Bi))?;
        Poll::Ready(Ok((
            SendStream::new(conn.clone(), id, is_0rtt),
            RecvStream::new(conn, id, is_0rtt),
        )))
    }
}

fn poll_accept<'a>(
    ctx: &mut Context<'_>,
    conn: &'a ConnectionRef,
    mut notify: Pin<&mut Notified<'a>>,
    dir: Dir,
) -> Poll<Result<(ConnectionRef, StreamId, bool), ConnectionError>> {
    let mut state = conn.state.lock("poll_accept");
    // Check for incoming streams before checking `state.error` so that already-received streams,
    // which are necessarily finite, can be drained from a closed connection.
    if let Some(id) = state.inner.streams().accept(dir) {
        let is_0rtt = state.inner.is_handshaking();
        state.wake(); // To send additional stream ID credit
        drop(state); // Release the lock so clone can take it
        return Poll::Ready(Ok((conn.clone(), id, is_0rtt)));
    } else if let Some(ref e) = state.error {
        return Poll::Ready(Err(e.clone()));
    }
    loop {
        match notify.as_mut().poll(ctx) {
            // `state` lock ensures we didn't race with readiness
            Poll::Pending => return Poll::Pending,
            // Spurious wakeup, get a new future
            Poll::Ready(()) => notify.set(conn.shared.stream_incoming[dir as usize].notified()),
        }
    }
}

pin_project! {
    /// Future produced by [`Connection::read_datagram`]
    pub struct ReadDatagram<'a> {
        conn: &'a ConnectionRef,
        #[pin]
        notify: Notified<'a>,
    }
}

impl Future for ReadDatagram<'_> {
    type Output = Result<Bytes, ConnectionError>;
    fn poll(self: Pin<&mut Self>, ctx: &mut Context<'_>) -> Poll<Self::Output> {
        let mut this = self.project();
        let mut state = this.conn.state.lock("ReadDatagram::poll");
        // Check for buffered datagrams before checking `state.error` so that already-received
        // datagrams, which are necessarily finite, can be drained from a closed connection.
        if let Some(x) = state.inner.datagrams().recv() {
            return Poll::Ready(Ok(x));
        } else if let Some(ref e) = state.error {
            return Poll::Ready(Err(e.clone()));
        }
        loop {
            match this.notify.as_mut().poll(ctx) {
                // `state` lock ensures we didn't race with readiness
                Poll::Pending => return Poll::Pending,
                // Spurious wakeup, get a new future
                Poll::Ready(()) => this
                    .notify
                    .set(this.conn.shared.datagram_received.notified()),
            }
        }
    }
}

pin_project! {
    /// Future produced by [`Connection::send_datagram_wait`]
    pub struct SendDatagram<'a> {
        conn: &'a ConnectionRef,
        data: Option<Bytes>,
        #[pin]
        notify: Notified<'a>,
    }
}

impl Future for SendDatagram<'_> {
    type Output = Result<(), SendDatagramError>;
    fn poll(self: Pin<&mut Self>, ctx: &mut Context<'_>) -> Poll<Self::Output> {
        let mut this = self.project();
        let mut state = this.conn.state.lock("SendDatagram::poll");
        if let Some(ref e) = state.error {
            return Poll::Ready(Err(SendDatagramError::ConnectionLost(e.clone())));
        }
        use proto::SendDatagramError::*;
        match state
            .inner
            .datagrams()
            .send(this.data.take().unwrap(), false)
        {
            Ok(()) => {
                state.wake();
                Poll::Ready(Ok(()))
            }
            Err(e) => Poll::Ready(Err(match e {
                Blocked(data) => {
                    this.data.replace(data);
                    loop {
                        match this.notify.as_mut().poll(ctx) {
                            Poll::Pending => return Poll::Pending,
                            // Spurious wakeup, get a new future
                            Poll::Ready(()) => this
                                .notify
                                .set(this.conn.shared.datagrams_unblocked.notified()),
                        }
                    }
                }
                UnsupportedByPeer => SendDatagramError::UnsupportedByPeer,
                Disabled => SendDatagramError::Disabled,
                TooLarge => SendDatagramError::TooLarge,
            })),
        }
    }
}

#[derive(Debug)]
pub(crate) struct ConnectionRef(Arc<ConnectionInner>);

impl ConnectionRef {
    #[allow(clippy::too_many_arguments)]
    fn new(
        handle: ConnectionHandle,
        conn: proto::Connection,
        endpoint_events: mpsc::UnboundedSender<(ConnectionHandle, EndpointEvent)>,
        conn_events: mpsc::UnboundedReceiver<ConnectionEvent>,
        on_handshake_data: oneshot::Sender<()>,
        on_connected: oneshot::Sender<bool>,
        socket: Arc<dyn AsyncUdpSocket>,
        runtime: Arc<dyn Runtime>,
        transmit_sources: mpsc::UnboundedSender<TransmitSource>,
    ) -> Self {
        Self(Arc::new(ConnectionInner {
            state: Mutex::new(State {
                inner: conn,
                driver: None,
                handle,
                on_handshake_data: Some(on_handshake_data),
                on_connected: Some(on_connected),
                connected: false,
                timer: None,
                timer_deadline: None,
                conn_events,
                endpoint_events,
                blocked_writers: FxHashMap::default(),
                blocked_readers: FxHashMap::default(),
                stopped: FxHashMap::default(),
                packetization_observers: FxHashMap::default(),
                error: None,
                io_poller: socket.clone().create_io_poller(),
                socket,
                runtime,
                send_buffer: Vec::new(),
                buffered_transmit: None,
                datagram_capacity_published: None,
            }),
            shared: Shared::default(),
            transmit_sources,
            execution: Arc::new(crate::execution_binding::ExecutionBinding::default()),
        }))
    }

    fn stable_id(&self) -> usize {
        &*self.0 as *const _ as usize
    }
}

impl Clone for ConnectionRef {
    fn clone(&self) -> Self {
        self.shared.ref_count.fetch_add(1, Ordering::Relaxed);
        Self(self.0.clone())
    }
}

impl Drop for ConnectionRef {
    fn drop(&mut self) {
        if self.shared.ref_count.fetch_sub(1, Ordering::Relaxed) > 1 {
            return;
        }

        let conn = &mut *self.state.lock("drop");

        if !conn.inner.is_closed() {
            // If the driver is alive, it's just it and us, so we'd better shut it down. If it's
            // not, we can't do any harm. If there were any streams being opened, then either
            // the connection will be closed for an unrelated reason or a fresh reference will
            // be constructed for the newly opened stream.
            conn.implicit_close(&self.shared);
        }
    }
}

impl std::ops::Deref for ConnectionRef {
    type Target = ConnectionInner;
    fn deref(&self) -> &Self::Target {
        &self.0
    }
}

#[derive(Debug)]
pub(crate) struct ConnectionInner {
    execution: Arc<crate::execution_binding::ExecutionBinding>,
    transmit_sources: mpsc::UnboundedSender<TransmitSource>,
    pub(crate) state: Mutex<State>,
    pub(crate) shared: Shared,
}

#[derive(Debug, Default)]
pub(crate) struct Shared {
    /// Notified when new streams may be locally initiated due to an increase in stream ID flow
    /// control budget
    stream_budget_available: [Notify; 2],
    /// Notified when the peer has initiated a new stream
    stream_incoming: [Notify; 2],
    datagram_received: Notify,
    datagrams_unblocked: Notify,
    closed: Notify,
    validated_remote_changed: Notify,
    idle_rtt_sampled: Notify,
    /// Number of live handles that can used to initiate or handle I/O; excludes the driver
    ref_count: AtomicUsize,
}

/// Per-stream observer cell shared by `SendStreamObserver` handles.
#[derive(Debug, Default)]
pub(crate) struct PacketizationObserverCell {
    pub(crate) notify: Notify,
    pub(crate) custody_revision: Arc<AtomicU64>,
}

impl PacketizationObserverCell {
    pub(crate) fn notify_terminal(&self) {
        self.custody_revision.fetch_add(1, Ordering::Release);
        self.notify.notify_waiters();
    }
}

pub(crate) struct State {
    pub(crate) inner: proto::Connection,
    driver: Option<Waker>,
    handle: ConnectionHandle,
    on_handshake_data: Option<oneshot::Sender<()>>,
    on_connected: Option<oneshot::Sender<bool>>,
    connected: bool,
    timer: Option<Pin<Box<dyn AsyncTimer>>>,
    timer_deadline: Option<Instant>,
    conn_events: mpsc::UnboundedReceiver<ConnectionEvent>,
    endpoint_events: mpsc::UnboundedSender<(ConnectionHandle, EndpointEvent)>,
    pub(crate) blocked_writers: FxHashMap<StreamId, Waker>,
    pub(crate) blocked_readers: FxHashMap<StreamId, Waker>,
    pub(crate) stopped: FxHashMap<StreamId, Arc<Notify>>,
    /// At most one notification cell per observed native stream, not per write
    /// or target. The final observer drop removes the cell and its proto arm.
    pub(crate) packetization_observers: FxHashMap<StreamId, Arc<PacketizationObserverCell>>,
    /// Always set to Some before the connection becomes drained
    pub(crate) error: Option<ConnectionError>,
    socket: Arc<dyn AsyncUdpSocket>,
    io_poller: Pin<Box<dyn UdpPoller>>,
    runtime: Arc<dyn Runtime>,
    send_buffer: Vec<u8>,
    /// We buffer a transmit when the underlying I/O would block
    buffered_transmit: Option<proto::Transmit>,
    datagram_capacity_published: Option<proto::DatagramCapacitySnapshot>,
}

impl State {
    fn observe_datagram_capacity(&mut self, shared: &Shared) -> proto::DatagramCapacitySnapshot {
        let current = self.inner.datagrams().observe_capacity();
        let changed = self
            .datagram_capacity_published
            .as_ref()
            .is_some_and(|old| old != &current);
        self.datagram_capacity_published = Some(current.clone());
        if changed {
            shared.datagrams_unblocked.notify_waiters();
        }
        current
    }

    fn refresh_datagram_capacity(&mut self) -> bool {
        let Some(old) = &self.datagram_capacity_published else {
            return false;
        };
        let mut datagrams = self.inner.datagrams();
        if datagrams.capacity_matches(old) {
            return false;
        }
        self.datagram_capacity_published = Some(datagrams.observe_capacity());
        true
    }

    fn drive_transmit(
        &mut self,
        cx: &mut Context,
        shared: &Shared,
        interrupt_for_sources: bool,
        transmits: &mut usize,
    ) -> io::Result<(bool, bool)> {
        let max_datagrams = self
            .socket
            .max_transmit_segments()
            .min(MAX_TRANSMIT_SEGMENTS);

        loop {
            // Retry the last transmit, or get a new one.
            let t = match self.buffered_transmit.take() {
                Some(t) => t,
                None => {
                    self.send_buffer.clear();
                    self.send_buffer.reserve(self.inner.current_mtu() as usize);
                    match self.inner.poll_transmit(
                        self.runtime.now(),
                        max_datagrams,
                        &mut self.send_buffer,
                    ) {
                        Some(t) => {
                            *transmits += match t.segment_size {
                                None => 1,
                                Some(s) => t.size.div_ceil(s), // round up
                            };
                            t
                        }
                        None => break,
                    }
                }
            };

            if self.io_poller.as_mut().poll_writable(cx)?.is_pending() {
                // Retry after a future wakeup
                self.buffered_transmit = Some(t);
                let source_ready = interrupt_for_sources && self.forward_app_events(shared);
                return Ok((false, source_ready));
            }

            let len = t.size;
            let retry = match self
                .socket
                .try_send(&udp_transmit(&t, &self.send_buffer[..len]))
            {
                Ok(()) => false,
                Err(ref e) if e.kind() == io::ErrorKind::WouldBlock => true,
                Err(e) => return Err(e),
            };
            if retry {
                // We thought the socket was writable, but it wasn't. Retry so that either another
                // `poll_writable` call determines that the socket is indeed not writable and
                // registers us for a wakeup, or the send succeeds if this really was just a
                // transient failure.
                self.buffered_transmit = Some(t);
                if interrupt_for_sources && self.forward_app_events(shared) {
                    return Ok((false, true));
                }
                continue;
            }

            let source_ready = interrupt_for_sources && self.forward_app_events(shared);
            if *transmits >= MAX_TRANSMIT_DATAGRAMS {
                // TODO: What isn't ideal here yet is that if we don't poll all
                // datagrams that could be sent we don't go into the `app_limited`
                // state and CWND continues to grow until we get here the next time.
                // See https://github.com/quinn-rs/quinn/issues/1126
                return Ok((true, source_ready));
            }
            if source_ready {
                return Ok((false, true));
            }
        }

        Ok((false, false))
    }

    fn forward_endpoint_events(&mut self) {
        while let Some(event) = self.inner.poll_endpoint_events() {
            // If the endpoint driver is gone, noop.
            let _ = self.endpoint_events.send((self.handle, event));
        }
    }

    /// If this returns `Err`, the endpoint is dead, so the driver should exit immediately.
    fn process_conn_events(
        &mut self,
        shared: &Shared,
        sources: &TransmitSources,
        cx: &mut Context,
    ) -> Result<(), ConnectionError> {
        loop {
            match self.conn_events.poll_recv(cx) {
                Poll::Ready(Some(ConnectionEvent::Rebind(socket))) => {
                    self.socket = socket;
                    self.io_poller = self.socket.clone().create_io_poller();
                    self.inner.local_address_changed();
                }
                Poll::Ready(Some(ConnectionEvent::Proto(event))) => {
                    self.inner.handle_event(event);
                }
                Poll::Ready(Some(ConnectionEvent::ProtoBatch(events))) => {
                    for event in events {
                        self.inner.handle_event(event);
                    }
                }
                Poll::Ready(Some(ConnectionEvent::Close { reason, error_code })) => {
                    self.close(error_code, reason, shared);
                }
                Poll::Ready(None) => {
                    return Err(ConnectionError::TransportError(proto::TransportError {
                        code: proto::TransportErrorCode::INTERNAL_ERROR,
                        frame: None,
                        reason: "endpoint driver future was dropped".to_string(),
                    }));
                }
                Poll::Pending => {
                    return Ok(());
                }
            }
            if sources.yield_after_event(cx) {
                return Ok(());
            }
        }
    }

    fn forward_app_events(&mut self, shared: &Shared) -> bool {
        let mut packetization_changed = false;
        let mut datagrams_unblocked = false;
        while let Some(event) = self.inner.poll() {
            use proto::Event::*;
            match event {
                HandshakeDataReady => {
                    if let Some(x) = self.on_handshake_data.take() {
                        let _ = x.send(());
                    }
                }
                Connected => {
                    self.connected = true;
                    shared.validated_remote_changed.notify_waiters();
                    if let Some(x) = self.on_connected.take() {
                        // We don't care if the on-connected future was dropped
                        let _ = x.send(self.inner.accepted_0rtt());
                    }
                    if self.inner.side().is_client() && !self.inner.accepted_0rtt() {
                        // Wake up rejected 0-RTT streams so they can fail immediately with
                        // `ZeroRttRejected` errors.
                        wake_all(&mut self.blocked_writers);
                        wake_all(&mut self.blocked_readers);
                        wake_all_notify(&mut self.stopped);
                    }
                }
                ConnectionLost { reason } => {
                    self.terminate(reason, shared);
                }
                ValidatedRemoteAddressChanged => {
                    shared.validated_remote_changed.notify_waiters();
                }
                IdleRttSampled => shared.idle_rtt_sampled.notify_one(),
                Stream(StreamEvent::Writable { id }) => wake_stream(id, &mut self.blocked_writers),
                Stream(StreamEvent::PacketizationChanged { id }) => {
                    packetization_changed = true;
                    if self.inner.send_stream(id).packetization_progress().is_err() {
                        wake_stream_observer(id, &mut self.packetization_observers);
                        continue;
                    }
                    if let Some(cell) = self.packetization_observers.get(&id) {
                        cell.notify.notify_waiters();
                    }
                }
                Stream(StreamEvent::Opened { dir: Dir::Uni }) => {
                    shared.stream_incoming[Dir::Uni as usize].notify_waiters();
                }
                Stream(StreamEvent::Opened { dir: Dir::Bi }) => {
                    shared.stream_incoming[Dir::Bi as usize].notify_waiters();
                }
                DatagramReceived => {
                    shared.datagram_received.notify_waiters();
                }
                DatagramsUnblocked => {
                    datagrams_unblocked = true;
                    shared.datagrams_unblocked.notify_waiters();
                }
                Stream(StreamEvent::Readable { id }) => wake_stream(id, &mut self.blocked_readers),
                Stream(StreamEvent::Available { dir }) => {
                    // Might mean any number of streams are ready, so we wake up everyone
                    shared.stream_budget_available[dir as usize].notify_waiters();
                }
                Stream(StreamEvent::Finished { id }) => {
                    wake_stream_notify(id, &mut self.stopped);
                    wake_stream_observer(id, &mut self.packetization_observers);
                }
                Stream(StreamEvent::Stopped { id, .. }) => {
                    wake_stream_notify(id, &mut self.stopped);
                    wake_stream(id, &mut self.blocked_writers);
                    wake_stream_observer(id, &mut self.packetization_observers);
                }
            }
        }
        let capacity_changed = self.refresh_datagram_capacity();
        if capacity_changed && !datagrams_unblocked {
            shared.datagrams_unblocked.notify_waiters();
        }
        packetization_changed
    }

    fn drive_timer(&mut self, cx: &mut Context<'_>, datagram_expiry_remaining: &mut usize) -> bool {
        let Some(deadline) = self.inner.poll_timeout() else {
            self.timer_deadline = None;
            return false;
        };

        // Use the clock rather than the async timer to detect expiry: Sleep::poll
        // respects Tokio's cooperative budget and can return Pending for elapsed
        // deadlines.
        let now = self.runtime.now();
        if now >= deadline {
            self.inner
                .handle_timeout_with_datagram_budget(now, datagram_expiry_remaining);
            self.timer_deadline = None;
            return true;
        }

        match &mut self.timer {
            // Avoid resetting the timer when the deadline is unchanged.
            Some(delay) if self.timer_deadline != Some(deadline) => {
                delay.as_mut().reset(deadline);
            }
            None => {
                self.timer = Some(self.runtime.new_timer(deadline));
            }
            _ => {}
        }
        self.timer_deadline = Some(deadline);

        let delay = self
            .timer
            .as_mut()
            .expect("timer must exist in this state")
            .as_mut();
        if delay.poll(cx).is_pending() {
            return false;
        }

        // The deadline elapsed in the window between the clock check and poll.
        self.inner
            .handle_timeout_with_datagram_budget(self.runtime.now(), datagram_expiry_remaining);
        self.timer_deadline = None;
        true
    }

    /// Wake up a blocked `Driver` task to process I/O
    pub(crate) fn wake(&mut self) {
        if let Some(x) = self.driver.take() {
            x.wake();
        }
    }

    /// Used to wake up all blocked futures when the connection becomes closed for any reason
    fn terminate(&mut self, reason: ConnectionError, shared: &Shared) {
        self.error = Some(reason.clone());
        if let Some(x) = self.on_handshake_data.take() {
            let _ = x.send(());
        }
        wake_all(&mut self.blocked_writers);
        wake_all(&mut self.blocked_readers);
        shared.stream_budget_available[Dir::Uni as usize].notify_waiters();
        shared.stream_budget_available[Dir::Bi as usize].notify_waiters();
        shared.stream_incoming[Dir::Uni as usize].notify_waiters();
        shared.stream_incoming[Dir::Bi as usize].notify_waiters();
        shared.datagram_received.notify_waiters();
        shared.datagrams_unblocked.notify_waiters();
        if let Some(x) = self.on_connected.take() {
            let _ = x.send(false);
        }
        wake_all_notify(&mut self.stopped);
        wake_all_observers(&mut self.packetization_observers);
        shared.closed.notify_waiters();
        shared.validated_remote_changed.notify_waiters();
    }

    fn close(&mut self, error_code: VarInt, reason: Bytes, shared: &Shared) {
        self.inner.close(self.runtime.now(), error_code, reason);
        self.terminate(ConnectionError::LocallyClosed, shared);
        self.wake();
    }

    /// Close for a reason other than the application's explicit request
    pub(crate) fn implicit_close(&mut self, shared: &Shared) {
        self.close(0u32.into(), Bytes::new(), shared);
    }

    pub(crate) fn check_0rtt(&self) -> Result<(), ()> {
        if self.inner.is_handshaking()
            || self.inner.accepted_0rtt()
            || self.inner.side().is_server()
        {
            Ok(())
        } else {
            Err(())
        }
    }
}

impl Drop for State {
    fn drop(&mut self) {
        if !self.inner.is_drained() {
            // Ensure the endpoint can tidy up
            let _ = self
                .endpoint_events
                .send((self.handle, proto::EndpointEvent::drained()));
        }
    }
}

impl fmt::Debug for State {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        f.debug_struct("State").field("inner", &self.inner).finish()
    }
}

fn wake_stream(stream_id: StreamId, wakers: &mut FxHashMap<StreamId, Waker>) {
    if let Some(waker) = wakers.remove(&stream_id) {
        waker.wake();
    }
}

fn wake_all(wakers: &mut FxHashMap<StreamId, Waker>) {
    wakers.drain().for_each(|(_, waker)| waker.wake())
}

fn wake_stream_notify(stream_id: StreamId, wakers: &mut FxHashMap<StreamId, Arc<Notify>>) {
    if let Some(notify) = wakers.remove(&stream_id) {
        notify.notify_waiters()
    }
}

fn wake_all_notify(wakers: &mut FxHashMap<StreamId, Arc<Notify>>) {
    wakers
        .drain()
        .for_each(|(_, notify)| notify.notify_waiters())
}

fn wake_stream_observer(
    stream_id: StreamId,
    observers: &mut FxHashMap<StreamId, Arc<PacketizationObserverCell>>,
) {
    if let Some(cell) = observers.remove(&stream_id) {
        cell.notify_terminal();
    }
}

fn wake_all_observers(observers: &mut FxHashMap<StreamId, Arc<PacketizationObserverCell>>) {
    observers
        .drain()
        .for_each(|(_, cell)| cell.notify_terminal())
}

/// Errors that can arise when sending a datagram
#[derive(Debug, Error, Clone, Eq, PartialEq)]
pub enum SendDatagramError {
    /// The peer does not support receiving datagram frames
    #[error("datagrams not supported by peer")]
    UnsupportedByPeer,
    /// Datagram support is disabled locally
    #[error("datagram support disabled")]
    Disabled,
    /// The datagram is larger than the connection can currently accommodate
    ///
    /// Indicates that the path MTU minus overhead or the limit advertised by the peer has been
    /// exceeded.
    #[error("datagram too large")]
    TooLarge,
    /// The connection was lost
    #[error("connection lost")]
    ConnectionLost(#[from] ConnectionError),
}

/// A batch was refused without admitting any of its datagrams.
#[derive(Debug, Error, Clone, Eq, PartialEq)]
pub enum SendDatagramBatchError {
    /// The absolute native deadline elapsed before any batch entry was admitted.
    #[error("datagram batch expired")]
    Expired,
    /// The peer does not support receiving datagram frames.
    #[error("datagrams not supported by peer")]
    UnsupportedByPeer,
    /// Datagram support is disabled locally.
    #[error("datagram support disabled")]
    Disabled,
    /// A fragment exceeds the current peer or path payload maximum.
    #[error("datagram fragment too large")]
    TooLarge,
    /// The complete batch, including entry metadata, cannot fit the configured queue.
    #[error("datagram batch exceeds send buffer")]
    BufferTooSmall,
    /// The batch fits the configured queue, but not its currently available space.
    #[error("datagram batch send blocked")]
    Blocked,
    /// The connection was already lost when this batch attempted admission.
    #[error("connection lost")]
    ConnectionLost(#[from] ConnectionError),
}

/// The maximum amount of datagrams which will be produced in a single `drive_transmit` call
///
/// Sized to emit up to two full 64 KiB GSO bursts per driver turn without excessive
/// `ExecutionDomain` yield churn while still interleaving ACK processing.
const MAX_TRANSMIT_DATAGRAMS: usize = 96;

/// The maximum amount of datagrams that are sent in a single transmit
///
/// Aligned with Linux UDP GSO and BBRv3's 64 KiB `send_quantum` (at ~1.2-1.45 KiB MTU).
const MAX_TRANSMIT_SEGMENTS: usize = 48;

#[cfg(all(
    test,
    feature = "runtime-tokio",
    any(feature = "rustls-ring", feature = "rustls-aws-lc-rs")
))]
#[path = "tests_quinn_expiry_hooks.rs"]
mod tests_quinn_expiry_hooks;

/// Native-capacity observation captured on one exact connection lifetime.
///
/// This does not reserve bytes or keep an application connection handle alive.
/// A change permits rechecking admission; another sender may already have used
/// the released space. Failed admission and Product refunds never advance it.
#[derive(Clone, Debug)]
pub struct DatagramCapacityCursor {
    connection: std::sync::Weak<ConnectionInner>,
    snapshot: proto::DatagramCapacitySnapshot,
}

/// Opaque identity of one native connection allocation. Holding the weak
/// token prevents address reuse; it neither retains a connection nor conveys
/// capacity, revision ordering, or send authority.
#[derive(Clone, Debug)]
pub struct DatagramCapacityIdentity {
    connection: std::sync::Weak<ConnectionInner>,
}

impl PartialEq for DatagramCapacityIdentity {
    fn eq(&self, other: &Self) -> bool {
        self.connection.ptr_eq(&other.connection)
    }
}
impl Eq for DatagramCapacityIdentity {}
impl std::hash::Hash for DatagramCapacityIdentity {
    fn hash<H: std::hash::Hasher>(&self, state: &mut H) {
        std::ptr::hash(self.connection.as_ptr(), state);
    }
}

impl PartialEq for DatagramCapacityCursor {
    fn eq(&self, other: &Self) -> bool {
        self.same_connection(other) && self.snapshot == other.snapshot
    }
}

impl Eq for DatagramCapacityCursor {}

impl DatagramCapacityCursor {
    /// Return the weak identity of this exact native connection allocation.
    /// This token neither retains the connection nor grants send capacity.
    pub fn identity(&self) -> DatagramCapacityIdentity {
        DatagramCapacityIdentity {
            connection: self.connection.clone(),
        }
    }

    /// Test exact allocation lifetime, never a reusable numeric address.
    pub fn same_connection(&self, other: &Self) -> bool {
        self.connection.ptr_eq(&other.connection)
    }

    /// Test admission capability on the same connection, ignoring releases.
    pub fn same_capability(&self, other: &Self) -> bool {
        self.same_connection(other) && self.snapshot.same_capability(&other.snapshot)
    }

    /// Payload maximum from this cursor's coherent native capability sample.
    pub fn max_datagram_size(&self) -> Option<usize> {
        self.snapshot.max_datagram_size()
    }

    /// Refresh under the exact owner lock after applying refusal receipts.
    /// Unequal cached observations alone do not establish which is newer.
    pub fn current(&self) -> Result<Self, DatagramCapacityChangeError> {
        let owner = self
            .connection
            .upgrade()
            .ok_or(DatagramCapacityChangeError::ConnectionGone)?;
        let mut state = owner.state.lock("datagram_capacity_current");
        if let Some(error) = &state.error {
            return Err(DatagramCapacityChangeError::ConnectionLost(error.clone()));
        }
        Ok(Self {
            connection: self.connection.clone(),
            snapshot: state.inner.datagrams().observe_capacity(),
        })
    }

    /// Wait for actual custody release, changed capability, or termination.
    /// Returns a fresh exact-owner cursor. No sender or polling task is spawned.
    pub fn changed(
        &self,
    ) -> impl Future<Output = Result<Self, DatagramCapacityChangeError>> + Send + 'static {
        self.wait_for_change(false)
    }

    /// Wait for changed admission capability or termination, ignoring releases.
    /// This is appropriate for a batch that cannot fit even in an empty queue.
    pub fn capability_changed(
        &self,
    ) -> impl Future<Output = Result<Self, DatagramCapacityChangeError>> + Send + 'static {
        self.wait_for_change(true)
    }

    fn wait_for_change(
        &self,
        capability_only: bool,
    ) -> impl Future<Output = Result<Self, DatagramCapacityChangeError>> + Send + 'static {
        let observed = self.clone();
        async move {
            let owner = observed
                .connection
                .upgrade()
                .ok_or(DatagramCapacityChangeError::ConnectionGone)?;
            loop {
                // Enable first; publishers and the subsequent recheck share the
                // native mutex. Earlier changes remain durable in the cursor.
                let mut changed = std::pin::pin!(owner.shared.datagrams_unblocked.notified());
                changed.as_mut().enable();
                {
                    let mut state = owner.state.lock("datagram_capacity_changed");
                    if let Some(error) = &state.error {
                        return Err(DatagramCapacityChangeError::ConnectionLost(error.clone()));
                    }
                    let mut datagrams = state.inner.datagrams();
                    let unchanged = if capability_only {
                        datagrams.capacity_capability_matches(&observed.snapshot)
                    } else {
                        datagrams.capacity_matches(&observed.snapshot)
                    };
                    if !unchanged {
                        return Ok(Self {
                            connection: observed.connection.clone(),
                            snapshot: datagrams.observe_capacity(),
                        });
                    }
                }
                changed.await;
            }
        }
    }
}

/// A failed native batch together with its same-lock capacity observation.
/// Every failure admitted zero entries. Only actual changed native evidence or
/// an independently eligible replacement can justify retrying a refusal.
#[derive(Clone, Debug, Error)]
#[error("{error}")]
pub struct ObservedSendDatagramBatchError {
    /// Existing native admission error, with unchanged meaning.
    pub error: SendDatagramBatchError,
    /// Exact native observation at this refusal, before releasing its lock.
    pub capacity: DatagramCapacityCursor,
    /// Queue charge produced by this exact atomic preflight, only for `Blocked`
    /// or `BufferTooSmall`. Other errors carry `None`. An overflow charge has
    /// `bytes() == None`; it is not a saturated or partial byte requirement.
    /// This quantity is neither an admission permit nor a capacity reservation.
    pub charge: Option<proto::DatagramBatchCharge>,
}

/// The exact connection can no longer produce usable capacity observations.
#[derive(Clone, Debug, Error, PartialEq, Eq)]
pub enum DatagramCapacityChangeError {
    /// No owner remains for this connection lifetime.
    #[error("native datagram connection no longer exists")]
    ConnectionGone,
    /// This native connection terminated; no capacity promise is made.
    #[error("native datagram connection lost: {0}")]
    ConnectionLost(ConnectionError),
}

#[cfg(all(
    test,
    feature = "runtime-tokio",
    any(feature = "rustls-ring", feature = "rustls-aws-lc-rs")
))]
#[path = "tests_datagram_capacity_capability_hook.rs"]
mod tests_datagram_capacity_capability_hook;
