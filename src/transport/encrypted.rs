//! Carrier cryptographic configuration and protected TCP framing.
//!
//! The shipped profile uses an endpoint-wide shared transport secret for a
//! PSK-gated Noise TCP carrier and private QUIC Initial keys. Omitting the
//! optional secret selects TLS 1.3 TCP and public QUIC Initial packets. MPP
//! client credentials remain an independent admission layer in both profiles.

#[cfg(feature = "lab-diagnostics")]
use crate::lab_diagnostics::lab_perf_record;
use crate::protocol::codec::{
    CodecError, CodecLimits, DecodedFrameHeader, DecodedPayloadPrefix, FRAME_HEADER_LEN,
    MAX_DATA_PAYLOAD_PREFIX_LEN, decode_frame_body_slice, decode_frame_header,
    decode_payload_frame_prefix, encode_frame_into,
};
use crate::protocol::{Frame, UnderlayProtocol};
use bytes::Bytes;
use hmac::{Hmac, KeyInit, Mac};
use rustls::client::WebPkiServerVerifier;
use rustls::client::danger::{HandshakeSignatureValid, ServerCertVerified, ServerCertVerifier};
use rustls::pki_types::{CertificateDer, PrivateKeyDer, ServerName, UnixTime};
use rustls::{ClientConfig, DigitallySignedStruct, RootCertStore, ServerConfig, SignatureScheme};
use sha2::{Digest, Sha256};
use snow::{Builder as NoiseBuilder, HandshakeState, StatelessTransportState, params::NoiseParams};
use std::collections::{BTreeMap, HashMap};
use std::io;
use std::pin::Pin;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, RwLock};
use std::task::{Context, Poll};
use std::time::{Duration, SystemTime, UNIX_EPOCH};
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt, ReadBuf, ReadHalf, WriteHalf};
use tokio_rustls::TlsStream;

/// QUIC presents as the standardized HTTP/3 application protocol. MPP
/// admission is carried only in encrypted HTTP/3 request DATA; TLS-based TCP
/// deliberately negotiates no ALPN.
pub const HTTP_3_ALPN: &[u8] = b"h3";

/// One fixed, encrypted TCP admission request. This is deliberately not a
/// public wire marker: the bytes are written only after carrier protection
/// completes.
pub(crate) const TCP_ADMISSION_PRELUDE_LEN: usize = 131;

const TCP_ADMISSION_BINDING_LEN: usize = 32;
const TCP_ADMISSION_EXPORTER_LABEL: &[u8] = b"EXPORTER-mptunnel-tcp-admission-v1";
const TCP_NOISE_PROTOCOL: &str = "Noise_NNpsk0_25519_AESGCM_SHA256";
const TCP_NOISE_TAG_LEN: usize = 16;
const TCP_NOISE_MAX_CIPHERTEXT: usize = u16::MAX as usize;
const TCP_NOISE_MAX_PLAINTEXT: usize = TCP_NOISE_MAX_CIPHERTEXT - TCP_NOISE_TAG_LEN;
const TCP_NOISE_MIN_PADDING: usize = 8;
const TCP_NOISE_MAX_PADDING: usize = 63;
const TCP_NOISE_EPHEMERAL_LEN: usize = 32;
const TCP_NOISE_MASKED_LENGTH_LEN: usize = 2;
const TCP_NOISE_WIRE_READ_BUF_BYTES: usize = 256 * 1024;
const TCP_TLS_BUFFER_LIMIT_BYTES: usize = 256 * 1024;
const TCP_TLS_WIRE_READ_BUF_BYTES: usize = 256 * 1024;
const TCP_CONTROL_BUF_RETAIN_LIMIT_BYTES: usize = 16 * 1024;
const TCP_NOISE_CLIENT_HELLO_VERSION: u8 = 1;
const TCP_NOISE_CLIENT_HELLO_HEADER_LEN: usize = 1 + 8 + 16;
#[cfg(not(test))]
const TCP_NOISE_REKEY_RECORD_INTERVAL: u64 = 1 << 20;
#[cfg(test)]
const TCP_NOISE_REKEY_RECORD_INTERVAL: u64 = 8;

const TCP_NOISE_CLIENT_HANDSHAKE_LABEL: &[u8] = b"mptunnel noise client handshake length v1";
const TCP_NOISE_SERVER_HANDSHAKE_LABEL: &[u8] = b"mptunnel noise server handshake length v1";
const TCP_NOISE_CLIENT_RECORD_LABEL: &[u8] = b"mptunnel noise client record length v1";
const TCP_NOISE_SERVER_RECORD_LABEL: &[u8] = b"mptunnel noise server record length v1";
const TCP_NOISE_ADMISSION_LABEL: &[u8] = b"mptunnel noise admission binding v1";
const TCP_NOISE_PSK_LABEL: &[u8] = b"mptunnel tcp noise psk v1";
const QUIC_PRIVATE_INITIAL_LABEL: &[u8] = b"mptunnel quic private initial key v1";

/// Operator-facing description of the effective carrier protection selected
/// by the endpoint-wide transport-secret setting.
pub(crate) const fn carrier_security_description(
    underlay: UnderlayProtocol,
    shared_transport_secret: bool,
) -> &'static str {
    match (underlay, shared_transport_secret) {
        (UnderlayProtocol::Tcp, true) => "TCP with Noise (transport_secret configured)",
        (UnderlayProtocol::Tcp, false) => "TCP with TLS 1.3 (transport_secret not configured)",
        (UnderlayProtocol::Udp, true) => {
            "QUIC with TLS 1.3 and private Initial keys (transport_secret configured)"
        }
        (UnderlayProtocol::Udp, false) => {
            "QUIC with TLS 1.3 and standard public Initial keys (transport_secret not configured)"
        }
    }
}

type HmacSha256 = Hmac<Sha256>;

/// Endpoint-wide transport protection material. This is deliberately a
/// distinct type from MPP client credentials and is never used for admission.
#[derive(Clone, PartialEq, Eq)]
pub(crate) struct SharedTransportSecret([u8; 32]);

impl SharedTransportSecret {
    pub(crate) fn new(bytes: [u8; 32]) -> Self {
        Self(bytes)
    }

    fn derive(&self, label: &[u8]) -> [u8; 32] {
        keyed_digest(&self.0, label, &[])
    }
}

#[derive(Debug)]
struct TransportReplayCache {
    capacity: usize,
    entries: HashMap<[u8; 16], u64>,
    expirations: BTreeMap<u64, Vec<[u8; 16]>>,
    observed_unix_secs: u64,
}

impl TransportReplayCache {
    fn new(capacity: usize) -> Self {
        Self {
            capacity: capacity.max(1),
            entries: HashMap::new(),
            expirations: BTreeMap::new(),
            observed_unix_secs: 0,
        }
    }

    fn try_insert(
        &mut self,
        nonce: [u8; 16],
        expires_at_unix_secs: u64,
        now_unix_secs: u64,
    ) -> bool {
        self.observed_unix_secs = self.observed_unix_secs.max(now_unix_secs);
        while let Some((&expiry, _)) = self.expirations.first_key_value() {
            if expiry >= self.observed_unix_secs {
                break;
            }
            let (_, nonces) = self.expirations.pop_first().expect("first expiry exists");
            for expired in nonces {
                if self.entries.get(&expired) == Some(&expiry) {
                    self.entries.remove(&expired);
                }
            }
        }
        if expires_at_unix_secs < self.observed_unix_secs
            || self.entries.contains_key(&nonce)
            || self.entries.len() >= self.capacity
        {
            return false;
        }
        self.entries.insert(nonce, expires_at_unix_secs);
        self.expirations
            .entry(expires_at_unix_secs)
            .or_default()
            .push(nonce);
        true
    }
}

#[derive(Clone)]
struct ServerSharedTransportSecret {
    secret: SharedTransportSecret,
    freshness_window: Duration,
    replay_capacity: usize,
    replay: Arc<Mutex<TransportReplayCache>>,
}

impl PartialEq for ServerSharedTransportSecret {
    fn eq(&self, other: &Self) -> bool {
        self.secret == other.secret
            && self.freshness_window == other.freshness_window
            && self.replay_capacity == other.replay_capacity
    }
}

impl Eq for ServerSharedTransportSecret {}

#[derive(Clone)]
pub struct TcpClientTlsConfig {
    server_name: ServerName<'static>,
    pinned_leaf: CertificateDer<'static>,
    tcp_config: Arc<ClientConfig>,
    config: Arc<ClientConfig>,
    transport_secret: Option<SharedTransportSecret>,
}

impl TcpClientTlsConfig {
    /// Builds TLS 1.3-only client trust from an independently distributed
    /// end-entity certificate and its explicit WebPKI server name.
    pub fn new(
        server_name: impl Into<String>,
        pinned_leaf: CertificateDer<'static>,
    ) -> Result<Self, EncryptedFramedTransportError> {
        let server_name_text = server_name.into();
        let server_name = ServerName::try_from(server_name_text.clone()).map_err(|_| {
            EncryptedFramedTransportError::TlsConfiguration(format!(
                "invalid TLS server name {server_name_text:?}"
            ))
        })?;
        let mut roots = RootCertStore::empty();
        roots.add(pinned_leaf.clone()).map_err(|error| {
            EncryptedFramedTransportError::TlsConfiguration(format!(
                "pinned TLS certificate is not a valid trust anchor: {error}"
            ))
        })?;
        let provider = crate::transport::rustls_crypto_provider();
        let webpki = WebPkiServerVerifier::builder_with_provider(Arc::new(roots), provider.clone())
            .build()
            .map_err(|error| {
                EncryptedFramedTransportError::TlsConfiguration(format!(
                    "failed to build WebPKI verifier: {error}"
                ))
            })?;
        let verifier = Arc::new(ExactLeafVerifier {
            webpki,
            pinned_leaf: pinned_leaf.clone(),
        });
        let mut tcp_config = ClientConfig::builder_with_provider(provider)
            .with_protocol_versions(&[&rustls::version::TLS13])
            .map_err(|error| {
                EncryptedFramedTransportError::TlsConfiguration(format!(
                    "failed to configure TLS 1.3 client: {error}"
                ))
            })?
            .dangerous()
            .with_custom_certificate_verifier(verifier)
            .with_no_client_auth();
        tcp_config.enable_early_data = false;
        tcp_config.alpn_protocols.clear();
        let mut config = tcp_config.clone();
        config.alpn_protocols = vec![HTTP_3_ALPN.to_vec()];
        Ok(Self {
            server_name,
            pinned_leaf,
            tcp_config: Arc::new(tcp_config),
            config: Arc::new(config),
            transport_secret: None,
        })
    }

    pub(crate) fn with_shared_transport_secret(
        mut self,
        transport_secret: SharedTransportSecret,
    ) -> Self {
        self.transport_secret = Some(transport_secret);
        self
    }

    fn shared_transport_secret(&self) -> Option<&SharedTransportSecret> {
        self.transport_secret.as_ref()
    }

    pub(crate) fn shared_transport_secret_configured(&self) -> bool {
        self.transport_secret.is_some()
    }

    /// QUIC-facing TLS identity. TCP uses the separate Noise configuration.
    pub(in crate::transport) fn rustls_config(&self) -> Arc<ClientConfig> {
        self.config.clone()
    }

    pub(in crate::transport) fn quic_initial_secret(&self) -> Option<[u8; 32]> {
        self.transport_secret
            .as_ref()
            .map(|secret| secret.derive(QUIC_PRIVATE_INITIAL_LABEL))
    }

    /// Returns the DNS identity usable as both QUIC SNI and exact HTTP/3
    /// authority. TLS deliberately omits SNI for IP identities, so they remain
    /// valid only for TCP-only path groups.
    pub(crate) fn quic_server_name_text(&self) -> Option<String> {
        match &self.server_name {
            ServerName::DnsName(name) => Some(name.as_ref().to_string()),
            _ => None,
        }
    }

    #[cfg(test)]
    pub(in crate::transport) fn with_rustls_config_for_test(
        mut self,
        config: ClientConfig,
    ) -> Self {
        self.config = Arc::new(config);
        self
    }
}

impl std::fmt::Debug for TcpClientTlsConfig {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("TcpClientTlsConfig")
            .field("server_name", &self.server_name)
            .field("pinned_leaf_len", &self.pinned_leaf.as_ref().len())
            .finish_non_exhaustive()
    }
}

impl PartialEq for TcpClientTlsConfig {
    fn eq(&self, other: &Self) -> bool {
        self.server_name == other.server_name
            && self.pinned_leaf == other.pinned_leaf
            && self.transport_secret == other.transport_secret
    }
}

impl Eq for TcpClientTlsConfig {}

#[derive(Clone)]
pub struct TcpServerTlsConfig {
    certificate_chain: Arc<Vec<CertificateDer<'static>>>,
    private_key_fingerprint: [u8; 32],
    tcp_config: Arc<ServerConfig>,
    config: Arc<ServerConfig>,
    transport_secret: Option<ServerSharedTransportSecret>,
}

impl TcpServerTlsConfig {
    /// Builds a TLS 1.3-only server identity from already loaded secret
    /// material. File handling remains a Product-layer responsibility.
    pub fn new(
        certificate_chain: Vec<CertificateDer<'static>>,
        private_key: PrivateKeyDer<'static>,
    ) -> Result<Self, EncryptedFramedTransportError> {
        if certificate_chain.is_empty() {
            return Err(EncryptedFramedTransportError::TlsConfiguration(
                "TLS certificate chain must not be empty".to_string(),
            ));
        }
        let private_key_fingerprint: [u8; 32] = Sha256::digest(private_key.secret_der()).into();
        let mut tcp_config =
            ServerConfig::builder_with_provider(crate::transport::rustls_crypto_provider())
                .with_protocol_versions(&[&rustls::version::TLS13])
                .map_err(|error| {
                    EncryptedFramedTransportError::TlsConfiguration(format!(
                        "failed to configure TLS 1.3 server: {error}"
                    ))
                })?
                .with_no_client_auth()
                .with_single_cert(certificate_chain.clone(), private_key)
                .map_err(|error| {
                    EncryptedFramedTransportError::TlsConfiguration(format!(
                        "invalid TLS certificate/private-key identity: {error}"
                    ))
                })?;
        tcp_config.max_early_data_size = 0;
        tcp_config.alpn_protocols.clear();
        let mut config = tcp_config.clone();
        config.alpn_protocols = vec![HTTP_3_ALPN.to_vec()];
        Ok(Self {
            certificate_chain: Arc::new(certificate_chain),
            private_key_fingerprint,
            tcp_config: Arc::new(tcp_config),
            config: Arc::new(config),
            transport_secret: None,
        })
    }

    pub(crate) fn with_shared_transport_secret(
        mut self,
        transport_secret: SharedTransportSecret,
        freshness_window: Duration,
        max_pending_authentications: usize,
    ) -> Self {
        let seconds = usize::try_from(freshness_window.as_secs()).unwrap_or(usize::MAX);
        let replay_capacity = max_pending_authentications
            .max(1)
            .saturating_mul(seconds.saturating_add(1).max(1));
        self.transport_secret = Some(ServerSharedTransportSecret {
            secret: transport_secret,
            freshness_window,
            replay_capacity,
            replay: Arc::new(Mutex::new(TransportReplayCache::new(replay_capacity))),
        });
        self
    }

    fn shared_transport_secret(&self) -> Option<&ServerSharedTransportSecret> {
        self.transport_secret.as_ref()
    }

    pub(crate) fn shared_transport_secret_configured(&self) -> bool {
        self.transport_secret.is_some()
    }

    /// Carries only bounded Noise replay authority into an equivalent runtime
    /// generation. Every other TLS, MPP, session, and carrier owner remains
    /// generation-local.
    pub(crate) fn inherit_transport_replay_state(&mut self, previous: &Self) -> bool {
        if self != previous {
            return false;
        }
        let (Some(current), Some(previous)) = (
            self.transport_secret.as_mut(),
            previous.transport_secret.as_ref(),
        ) else {
            return false;
        };
        current.replay = previous.replay.clone();
        true
    }

    /// QUIC-facing TLS identity. TCP uses the separate Noise configuration.
    pub(in crate::transport) fn rustls_config(&self) -> Arc<ServerConfig> {
        self.config.clone()
    }

    pub(in crate::transport) fn quic_initial_secret(&self) -> Option<[u8; 32]> {
        self.transport_secret
            .as_ref()
            .map(|config| config.secret.derive(QUIC_PRIVATE_INITIAL_LABEL))
    }
}

impl std::fmt::Debug for TcpServerTlsConfig {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("TcpServerTlsConfig")
            .field("certificate_chain_len", &self.certificate_chain.len())
            .field("private_key", &"<redacted>")
            .finish_non_exhaustive()
    }
}

impl PartialEq for TcpServerTlsConfig {
    fn eq(&self, other: &Self) -> bool {
        self.certificate_chain == other.certificate_chain
            && self.private_key_fingerprint == other.private_key_fingerprint
            && self.transport_secret == other.transport_secret
    }
}

impl Eq for TcpServerTlsConfig {}

#[derive(Debug)]
struct ExactLeafVerifier {
    webpki: Arc<WebPkiServerVerifier>,
    pinned_leaf: CertificateDer<'static>,
}

impl ServerCertVerifier for ExactLeafVerifier {
    fn verify_server_cert(
        &self,
        end_entity: &CertificateDer<'_>,
        intermediates: &[CertificateDer<'_>],
        server_name: &ServerName<'_>,
        ocsp_response: &[u8],
        now: UnixTime,
    ) -> Result<ServerCertVerified, rustls::Error> {
        self.webpki.verify_server_cert(
            end_entity,
            intermediates,
            server_name,
            ocsp_response,
            now,
        )?;
        if end_entity.as_ref() != self.pinned_leaf.as_ref() {
            return Err(rustls::Error::InvalidCertificate(
                rustls::CertificateError::ApplicationVerificationFailure,
            ));
        }
        Ok(ServerCertVerified::assertion())
    }

    fn verify_tls12_signature(
        &self,
        message: &[u8],
        cert: &CertificateDer<'_>,
        dss: &DigitallySignedStruct,
    ) -> Result<HandshakeSignatureValid, rustls::Error> {
        self.webpki.verify_tls12_signature(message, cert, dss)
    }

    fn verify_tls13_signature(
        &self,
        message: &[u8],
        cert: &CertificateDer<'_>,
        dss: &DigitallySignedStruct,
    ) -> Result<HandshakeSignatureValid, rustls::Error> {
        self.webpki.verify_tls13_signature(message, cert, dss)
    }

    fn supported_verify_schemes(&self) -> Vec<SignatureScheme> {
        self.webpki.supported_verify_schemes()
    }
}

#[derive(Clone, Default)]
struct WireByteCounter(Arc<AtomicU64>);

impl WireByteCounter {
    fn load(&self) -> u64 {
        self.0.load(Ordering::Relaxed)
    }

    fn add(&self, bytes: usize) {
        let bytes = u64::try_from(bytes).unwrap_or(u64::MAX);
        let previous = self.0.fetch_add(bytes, Ordering::Relaxed);
        debug_assert!(previous.checked_add(bytes).is_some());
    }
}

struct CountingIo<S> {
    inner: S,
    written: WireByteCounter,
}

impl<S> CountingIo<S> {
    fn new(inner: S, written: WireByteCounter) -> Self {
        Self { inner, written }
    }
}

/// A syntactically or cryptographically rejected Noise opener whose socket is
/// still owned by the caller. The runtime may retain it to a common rejection
/// deadline without retaining scarce authentication work capacity.
pub(crate) struct RejectedEncryptedStream<S> {
    _stream: CountingIo<S>,
    error: EncryptedFramedTransportError,
}

impl<S> RejectedEncryptedStream<S> {
    pub(crate) fn into_error(self) -> EncryptedFramedTransportError {
        self.error
    }
}

#[allow(
    clippy::large_enum_variant,
    reason = "server admission consumes this stack-local outcome immediately; boxing would allocate on every valid carrier handshake"
)]
pub(crate) enum ServerEncryptedStreamAdmission<S> {
    Accepted(EncryptedFramedStream<S>),
    Rejected(RejectedEncryptedStream<S>),
}

impl<S: AsyncRead + Unpin> AsyncRead for CountingIo<S> {
    fn poll_read(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        Pin::new(&mut self.get_mut().inner).poll_read(cx, buf)
    }
}

impl<S: AsyncWrite + Unpin> AsyncWrite for CountingIo<S> {
    fn poll_write(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<Result<usize, io::Error>> {
        let this = self.get_mut();
        match Pin::new(&mut this.inner).poll_write(cx, buf) {
            Poll::Ready(Ok(written)) => {
                this.written.add(written);
                Poll::Ready(Ok(written))
            }
            other => other,
        }
    }

    fn poll_flush(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Result<(), io::Error>> {
        Pin::new(&mut self.get_mut().inner).poll_flush(cx)
    }

    fn poll_shutdown(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Result<(), io::Error>> {
        Pin::new(&mut self.get_mut().inner).poll_shutdown(cx)
    }

    fn is_write_vectored(&self) -> bool {
        self.inner.is_write_vectored()
    }

    fn poll_write_vectored(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        bufs: &[io::IoSlice<'_>],
    ) -> Poll<Result<usize, io::Error>> {
        let this = self.get_mut();
        match Pin::new(&mut this.inner).poll_write_vectored(cx, bufs) {
            Poll::Ready(Ok(written)) => {
                this.written.add(written);
                Poll::Ready(Ok(written))
            }
            other => other,
        }
    }
}

struct TlsFramedStream<S> {
    stream: TlsStream<CountingIo<S>>,
    limits: CodecLimits,
    wire_bytes: WireByteCounter,
    encode_buffer: Vec<u8>,
}

/// Extraction from rustls fixes record order. The same owner serializes
/// extraction and socket writes, including post-handshake output driven by
/// the reader. A cancelled control flush leaves its exact cursor here.
struct TlsWireWriter<S> {
    socket: CarrierWriteHalf<S>,
    wire: Vec<u8>,
    sent: usize,
    frame_in_progress: bool,
}

impl<S: AsyncWrite + Unpin> TlsWireWriter<S> {
    fn collect(&mut self, conn: &mut rustls::Connection) -> io::Result<()> {
        while conn.wants_write() {
            if conn.write_tls(&mut self.wire)? == 0 {
                return Err(io::ErrorKind::WriteZero.into());
            }
        }
        Ok(())
    }

    async fn drain(&mut self) -> io::Result<()> {
        while self.sent < self.wire.len() {
            let n = self.socket.write(&self.wire[self.sent..]).await?;
            if n == 0 {
                return Err(io::ErrorKind::WriteZero.into());
            }
            self.sent += n;
        }
        self.sent = 0;
        self.wire.clear();
        Ok(())
    }

    async fn flush_control(
        &mut self,
        conn: &Mutex<rustls::Connection>,
    ) -> Result<(), EncryptedFramedTransportError> {
        if self.frame_in_progress {
            return Err(EncryptedFramedTransportError::WriteStatePoisoned);
        }
        {
            let mut connection = conn
                .lock()
                .map_err(|_| io::Error::other("tls connection lock poisoned"))?;
            self.collect(&mut connection)?;
        }
        self.drain().await?;
        Ok(())
    }
}

enum TlsReadStage {
    Header {
        buf: [u8; FRAME_HEADER_LEN],
        filled: usize,
    },
    ControlBody {
        header: DecodedFrameHeader,
    },
    PayloadPrefix {
        header: DecodedFrameHeader,
        prefix_len: usize,
        buf: [u8; MAX_DATA_PAYLOAD_PREFIX_LEN],
        filled: usize,
    },
    PayloadData {
        prefix: DecodedPayloadPrefix,
        buf: Vec<u8>,
    },
}

enum TlsAdvanceOutcome {
    FrameReady,
    NeedMoreBytes,
    Eof,
}

impl TlsReadStage {
    fn header() -> Self {
        Self::Header {
            buf: [0u8; FRAME_HEADER_LEN],
            filled: 0,
        }
    }
}

struct TlsFramedReader<S> {
    read_half: CarrierReadHalf<S>,
    write_half: Arc<tokio::sync::Mutex<TlsWireWriter<S>>>,
    conn: Arc<Mutex<rustls::Connection>>,
    control_pending: bool,
    wire_buf: Vec<u8>,
    wire_pos: usize,
    wire_len: usize,
    stage: TlsReadStage,
    control_buf: Vec<u8>,
    limits: CodecLimits,
}

struct TlsFramedWriter<S> {
    write_half: Arc<tokio::sync::Mutex<TlsWireWriter<S>>>,
    conn: Arc<Mutex<rustls::Connection>>,
    limits: CodecLimits,
    wire_bytes: WireByteCounter,
    wire_baseline: u64,
    encode_buffer: Vec<u8>,
}

impl<S> TlsFramedStream<S>
where
    S: AsyncRead + AsyncWrite + Unpin,
{
    async fn connect(
        stream: S,
        tls: &TcpClientTlsConfig,
        limits: CodecLimits,
    ) -> Result<Self, EncryptedFramedTransportError> {
        let wire_bytes = WireByteCounter::default();
        let stream = CountingIo::new(stream, wire_bytes.clone());
        let mut stream = tokio_rustls::TlsConnector::from(tls.tcp_config.clone())
            .connect(tls.server_name.clone(), stream)
            .await
            .map_err(EncryptedFramedTransportError::TlsHandshake)?;
        stream
            .get_mut()
            .1
            .set_buffer_limit(Some(TCP_TLS_BUFFER_LIMIT_BYTES));
        let stream = TlsStream::Client(stream);
        ensure_no_tcp_alpn(&stream)?;
        Ok(Self {
            stream,
            limits,
            wire_bytes,
            encode_buffer: Vec::new(),
        })
    }

    async fn accept(
        stream: S,
        tls: &TcpServerTlsConfig,
        limits: CodecLimits,
    ) -> Result<Self, EncryptedFramedTransportError> {
        let wire_bytes = WireByteCounter::default();
        let stream = CountingIo::new(stream, wire_bytes.clone());
        let mut stream = tokio_rustls::TlsAcceptor::from(tls.tcp_config.clone())
            .accept(stream)
            .await
            .map_err(EncryptedFramedTransportError::TlsHandshake)?;
        stream
            .get_mut()
            .1
            .set_buffer_limit(Some(TCP_TLS_BUFFER_LIMIT_BYTES));
        let stream = TlsStream::Server(stream);
        ensure_no_tcp_alpn(&stream)?;
        Ok(Self {
            stream,
            limits,
            wire_bytes,
            encode_buffer: Vec::new(),
        })
    }

    fn admission_binding(
        &self,
    ) -> Result<[u8; TCP_ADMISSION_BINDING_LEN], EncryptedFramedTransportError> {
        let output = [0u8; TCP_ADMISSION_BINDING_LEN];
        match &self.stream {
            TlsStream::Client(stream) => stream
                .get_ref()
                .1
                .export_keying_material(output, TCP_ADMISSION_EXPORTER_LABEL, None)
                .map_err(EncryptedFramedTransportError::TlsExporter),
            TlsStream::Server(stream) => stream
                .get_ref()
                .1
                .export_keying_material(output, TCP_ADMISSION_EXPORTER_LABEL, None)
                .map_err(EncryptedFramedTransportError::TlsExporter),
        }
    }

    async fn write_tcp_admission(
        &mut self,
        prelude: &[u8; TCP_ADMISSION_PRELUDE_LEN],
        frames: &[Frame],
    ) -> Result<(), EncryptedFramedTransportError> {
        self.encode_buffer.clear();
        self.encode_buffer.extend_from_slice(prelude);
        for frame in frames {
            encode_frame_into(frame, self.limits, &mut self.encode_buffer)?;
        }
        self.stream.write_all(&self.encode_buffer).await?;
        Ok(())
    }

    async fn read_tcp_admission(
        &mut self,
    ) -> Result<[u8; TCP_ADMISSION_PRELUDE_LEN], EncryptedFramedTransportError> {
        let mut prelude = [0u8; TCP_ADMISSION_PRELUDE_LEN];
        self.stream.read_exact(&mut prelude).await?;
        Ok(prelude)
    }

    async fn read_frame(&mut self) -> Result<Frame, EncryptedFramedTransportError> {
        read_tls_frame_from(&mut self.stream, self.limits).await
    }

    async fn write_frames(
        &mut self,
        frames: &[Frame],
    ) -> Result<(), EncryptedFramedTransportError> {
        write_tls_frames_to(
            &mut self.stream,
            self.limits,
            frames,
            &mut self.encode_buffer,
            None,
        )
        .await
    }

    async fn flush(&mut self) -> Result<(), EncryptedFramedTransportError> {
        flush_stream(&mut self.stream).await
    }

    fn split(self) -> (TlsFramedReader<S>, TlsFramedWriter<S>) {
        self.split_with(|stream| {
            let (read, write) = tokio::io::split(stream);
            (CarrierReadHalf::Split(read), CarrierWriteHalf::Split(write))
        })
    }

    fn split_with(
        self,
        split: impl FnOnce(CountingIo<S>) -> (CarrierReadHalf<S>, CarrierWriteHalf<S>),
    ) -> (TlsFramedReader<S>, TlsFramedWriter<S>) {
        let (counting, conn) = match self.stream {
            TlsStream::Client(stream) => {
                let (io, conn) = stream.into_inner();
                (io, rustls::Connection::Client(conn))
            }
            TlsStream::Server(stream) => {
                let (io, conn) = stream.into_inner();
                (io, rustls::Connection::Server(conn))
            }
        };
        let (read_half, socket) = split(counting);
        let baseline = self.wire_bytes.load();
        let conn = Arc::new(Mutex::new(conn));
        let write_half = Arc::new(tokio::sync::Mutex::new(TlsWireWriter {
            socket,
            wire: Vec::new(),
            sent: 0,
            frame_in_progress: false,
        }));
        (
            TlsFramedReader {
                read_half,
                write_half: write_half.clone(),
                conn: conn.clone(),
                control_pending: false,
                wire_buf: Vec::new(),
                wire_pos: 0,
                wire_len: 0,
                stage: TlsReadStage::header(),
                control_buf: Vec::new(),
                limits: self.limits,
            },
            TlsFramedWriter {
                write_half,
                conn,
                limits: self.limits,
                wire_bytes: self.wire_bytes,
                wire_baseline: baseline,
                encode_buffer: self.encode_buffer,
            },
        )
    }
}

impl TlsFramedStream<tokio::net::TcpStream> {
    fn split_tcp(
        self,
    ) -> (
        TlsFramedReader<tokio::net::TcpStream>,
        TlsFramedWriter<tokio::net::TcpStream>,
    ) {
        self.split_with(|stream| {
            let (read, write) = stream.inner.into_split();
            (
                CarrierReadHalf::OwnedTcp(read),
                CarrierWriteHalf::OwnedTcp(CountingIo::new(write, stream.written)),
            )
        })
    }
}

impl<S> TlsFramedReader<S>
where
    S: AsyncRead + AsyncWrite + Unpin,
{
    async fn flush_tls_writes(&mut self) -> Result<(), EncryptedFramedTransportError> {
        self.control_pending = true;
        self.write_half
            .lock()
            .await
            .flush_control(&self.conn)
            .await?;
        self.control_pending = false;
        Ok(())
    }

    fn advance_stage_from_conn(
        stage: &mut TlsReadStage,
        control_buf: &mut Vec<u8>,
        limits: CodecLimits,
        conn: &mut rustls::Connection,
    ) -> Result<TlsAdvanceOutcome, EncryptedFramedTransportError> {
        use std::io::BufRead as _;

        loop {
            match stage {
                TlsReadStage::ControlBody { header }
                    if control_buf.len() == header.payload_len() =>
                {
                    return Ok(TlsAdvanceOutcome::FrameReady);
                }
                TlsReadStage::PayloadData { prefix, buf } if buf.len() == prefix.data_len() => {
                    return Ok(TlsAdvanceOutcome::FrameReady);
                }
                _ => {}
            }

            let mut reader = conn.reader();
            let chunk = match reader.fill_buf() {
                Ok(&[]) => return Ok(TlsAdvanceOutcome::Eof),
                Ok(chunk) => chunk,
                Err(err) if err.kind() == io::ErrorKind::WouldBlock => {
                    return Ok(TlsAdvanceOutcome::NeedMoreBytes);
                }
                Err(err) => return Err(EncryptedFramedTransportError::Io(err)),
            };

            match stage {
                TlsReadStage::Header { buf, filled } => {
                    let take = chunk.len().min(FRAME_HEADER_LEN - *filled);
                    buf[*filled..*filled + take].copy_from_slice(&chunk[..take]);
                    reader.consume(take);
                    *filled += take;
                    if *filled == FRAME_HEADER_LEN {
                        let header = match decode_frame_header(buf, limits) {
                            Ok(header) => header,
                            Err(err) => {
                                *stage = TlsReadStage::header();
                                return Err(err.into());
                            }
                        };
                        if let Some(prefix_len) = header.data_payload_prefix_len()
                            && header.payload_len() >= prefix_len
                        {
                            *stage = TlsReadStage::PayloadPrefix {
                                header,
                                prefix_len,
                                buf: [0u8; MAX_DATA_PAYLOAD_PREFIX_LEN],
                                filled: 0,
                            };
                        } else {
                            control_buf.clear();
                            control_buf.reserve(header.payload_len());
                            *stage = TlsReadStage::ControlBody { header };
                        }
                    }
                }
                TlsReadStage::ControlBody { header } => {
                    let need = header.payload_len() - control_buf.len();
                    let take = chunk.len().min(need);
                    control_buf.extend_from_slice(&chunk[..take]);
                    reader.consume(take);
                }
                TlsReadStage::PayloadPrefix {
                    header,
                    prefix_len,
                    buf,
                    filled,
                } => {
                    let take = chunk.len().min(*prefix_len - *filled);
                    buf[*filled..*filled + take].copy_from_slice(&chunk[..take]);
                    reader.consume(take);
                    *filled += take;
                    if *filled == *prefix_len {
                        let prefix =
                            match decode_payload_frame_prefix(*header, &buf[..*prefix_len], limits)
                            {
                                Ok(prefix) => prefix,
                                Err(err) => {
                                    *stage = TlsReadStage::header();
                                    return Err(err.into());
                                }
                            };
                        let data_len = prefix.data_len();
                        *stage = TlsReadStage::PayloadData {
                            prefix,
                            buf: Vec::with_capacity(data_len),
                        };
                    }
                }
                TlsReadStage::PayloadData { prefix, buf } => {
                    let need = prefix.data_len() - buf.len();
                    let take = chunk.len().min(need);
                    buf.extend_from_slice(&chunk[..take]);
                    reader.consume(take);
                }
            }
        }
    }

    fn finish_ready_stage(&mut self) -> Result<(Frame, usize), EncryptedFramedTransportError> {
        let stage = std::mem::replace(&mut self.stage, TlsReadStage::header());
        match stage {
            TlsReadStage::ControlBody { header } => {
                let frame_len = header.frame_len()?;
                let frame = decode_frame_body_slice(header, &self.control_buf, self.limits);
                self.control_buf.clear();
                if self.control_buf.capacity() > TCP_CONTROL_BUF_RETAIN_LIMIT_BYTES {
                    self.control_buf = Vec::new();
                }
                Ok((frame?, frame_len))
            }
            TlsReadStage::PayloadData { prefix, buf } => {
                let frame_len = prefix.frame_len();
                Ok((prefix.into_frame(Bytes::from(buf)), frame_len))
            }
            TlsReadStage::Header { .. } | TlsReadStage::PayloadPrefix { .. } => {
                unreachable!("finish_ready_stage called before frame completed")
            }
        }
    }

    async fn read_frame(&mut self) -> Result<Frame, EncryptedFramedTransportError> {
        #[cfg(feature = "lab-diagnostics")]
        let total_started = std::time::Instant::now();
        if self.control_pending {
            self.flush_tls_writes().await?;
        }
        // Keep the per-frame stage across cancelled reads while rustls owns
        // subsequent plaintext until the next frame consumes it. Control frames
        // reuse control_buf; payload frames own an exact-sized Bytes backing.
        loop {
            let mut got_eof = false;
            let mut frame_ready = false;
            let needs_write;
            let mut process_err: Option<EncryptedFramedTransportError> = None;
            let wire_pos_before = self.wire_pos;
            {
                let mut conn = self.conn.lock().map_err(|_| {
                    EncryptedFramedTransportError::Io(io::Error::other(
                        "tls connection lock poisoned",
                    ))
                })?;
                match Self::advance_stage_from_conn(
                    &mut self.stage,
                    &mut self.control_buf,
                    self.limits,
                    &mut conn,
                ) {
                    Ok(TlsAdvanceOutcome::FrameReady) => frame_ready = true,
                    Ok(TlsAdvanceOutcome::Eof) => got_eof = true,
                    Ok(TlsAdvanceOutcome::NeedMoreBytes) => {
                        while self.wire_pos < self.wire_len {
                            let mut slice = &self.wire_buf[self.wire_pos..self.wire_len];
                            let before = slice.len();
                            match conn.read_tls(&mut slice) {
                                Ok(0) => break,
                                Ok(_) => {
                                    self.wire_pos += before - slice.len();
                                    if let Err(tls_err) = conn.process_new_packets() {
                                        process_err = Some(EncryptedFramedTransportError::Io(
                                            io::Error::new(io::ErrorKind::InvalidData, tls_err),
                                        ));
                                        break;
                                    }
                                    match Self::advance_stage_from_conn(
                                        &mut self.stage,
                                        &mut self.control_buf,
                                        self.limits,
                                        &mut conn,
                                    ) {
                                        Ok(TlsAdvanceOutcome::FrameReady) => {
                                            frame_ready = true;
                                            break;
                                        }
                                        Ok(TlsAdvanceOutcome::Eof) => {
                                            got_eof = true;
                                            break;
                                        }
                                        Ok(TlsAdvanceOutcome::NeedMoreBytes) => {
                                            if !conn.wants_read() {
                                                break;
                                            }
                                        }
                                        Err(err) => {
                                            process_err = Some(err);
                                            break;
                                        }
                                    }
                                }
                                Err(err) => {
                                    process_err = Some(EncryptedFramedTransportError::Io(err));
                                    break;
                                }
                            }
                        }
                    }
                    Err(err) => process_err = Some(err),
                }
                needs_write = conn.wants_write();
            }
            if needs_write {
                let result = self.flush_tls_writes().await;
                if process_err.is_none() {
                    result?;
                }
            }
            if let Some(err) = process_err {
                return Err(err);
            }
            if frame_ready {
                let (frame, frame_len) = self.finish_ready_stage()?;
                #[cfg(feature = "lab-diagnostics")]
                lab_perf_record(
                    "transport.tcp.tls_read_frame_total",
                    total_started.elapsed(),
                    frame_len,
                );
                #[cfg(not(feature = "lab-diagnostics"))]
                let _ = frame_len;
                return Ok(frame);
            }
            if got_eof {
                return Err(EncryptedFramedTransportError::Io(io::Error::new(
                    io::ErrorKind::UnexpectedEof,
                    "early eof",
                )));
            }
            if self.wire_pos >= self.wire_len {
                if self.wire_buf.len() < TCP_TLS_WIRE_READ_BUF_BYTES {
                    self.wire_buf.resize(TCP_TLS_WIRE_READ_BUF_BYTES, 0);
                }
                let n = self.read_half.read(&mut self.wire_buf).await?;
                if n == 0 {
                    return Err(EncryptedFramedTransportError::Io(io::Error::new(
                        io::ErrorKind::UnexpectedEof,
                        "tls stream truncated",
                    )));
                }
                self.wire_pos = 0;
                self.wire_len = n;
            } else if !needs_write && self.wire_pos == wire_pos_before {
                return Err(EncryptedFramedTransportError::Io(io::Error::new(
                    io::ErrorKind::UnexpectedEof,
                    "tls connection stopped accepting input",
                )));
            }
        }
    }
}

impl<S> TlsFramedWriter<S>
where
    S: AsyncRead + AsyncWrite + Unpin,
{
    fn wire_bytes_written(&self) -> u64 {
        self.wire_bytes.load().saturating_sub(self.wire_baseline)
    }

    async fn write_frames(
        &mut self,
        frames: &[Frame],
    ) -> Result<(), EncryptedFramedTransportError> {
        use std::io::Write as _;
        if frames.is_empty() {
            return Ok(());
        }
        #[cfg(feature = "lab-diagnostics")]
        let total_started = std::time::Instant::now();
        self.encode_buffer.clear();
        for frame in frames {
            encode_frame_into(frame, self.limits, &mut self.encode_buffer)?;
        }
        let mut writer = self.write_half.lock().await;
        if writer.frame_in_progress {
            return Err(EncryptedFramedTransportError::WriteStatePoisoned);
        }
        // An interrupted frame may have only partly entered rustls. The next
        // operation must reject it. A control record can instead be resumed.
        writer.frame_in_progress = true;
        let mut offset = 0;
        while offset < self.encode_buffer.len() {
            {
                let mut conn = self
                    .conn
                    .lock()
                    .map_err(|_| io::Error::other("tls connection lock poisoned"))?;
                let written = conn.writer().write(&self.encode_buffer[offset..])?;
                if written == 0 && !conn.wants_write() {
                    return Err(io::Error::from(io::ErrorKind::WriteZero).into());
                }
                offset += written;
                writer.collect(&mut conn)?;
            }
            writer.drain().await?;
        }
        writer.frame_in_progress = false;
        #[cfg(feature = "lab-diagnostics")]
        lab_perf_record(
            "transport.tcp.tls_write_frames_total",
            total_started.elapsed(),
            self.encode_buffer.len(),
        );
        Ok(())
    }

    async fn flush(&mut self) -> Result<(), EncryptedFramedTransportError> {
        let mut writer = self.write_half.lock().await;
        writer.flush_control(&self.conn).await?;
        writer.socket.flush().await?;
        Ok(())
    }
}

fn ensure_no_tcp_alpn<S>(
    stream: &TlsStream<CountingIo<S>>,
) -> Result<(), EncryptedFramedTransportError> {
    let negotiated = match stream {
        TlsStream::Client(stream) => stream.get_ref().1.alpn_protocol(),
        TlsStream::Server(stream) => stream.get_ref().1.alpn_protocol(),
    };
    if negotiated.is_some() {
        return Err(EncryptedFramedTransportError::UnexpectedTcpAlpn(
            negotiated.map(ToOwned::to_owned).unwrap_or_default(),
        ));
    }
    Ok(())
}

async fn read_tls_frame_from<R>(
    stream: &mut R,
    limits: CodecLimits,
) -> Result<Frame, EncryptedFramedTransportError>
where
    R: AsyncRead + Unpin,
{
    #[cfg(feature = "lab-diagnostics")]
    let total_started = std::time::Instant::now();
    let mut header_bytes = [0u8; FRAME_HEADER_LEN];
    stream.read_exact(&mut header_bytes).await?;
    let header = decode_frame_header(&header_bytes, limits)?;
    let frame_len = header.frame_len()?;
    let frame = if let Some(prefix_len) = header.data_payload_prefix_len()
        && header.payload_len() >= prefix_len
    {
        let mut prefix_bytes = [0u8; MAX_DATA_PAYLOAD_PREFIX_LEN];
        stream.read_exact(&mut prefix_bytes[..prefix_len]).await?;
        let prefix = decode_payload_frame_prefix(header, &prefix_bytes[..prefix_len], limits)?;
        let mut payload = vec![0u8; prefix.data_len()];
        stream.read_exact(&mut payload).await?;
        prefix.into_frame(Bytes::from(payload))
    } else {
        let mut body = vec![0u8; header.payload_len()];
        stream.read_exact(&mut body).await?;
        decode_frame_body_slice(header, &body, limits)?
    };
    #[cfg(feature = "lab-diagnostics")]
    lab_perf_record(
        "transport.tcp.tls_read_frame_total",
        total_started.elapsed(),
        frame_len,
    );
    #[cfg(not(feature = "lab-diagnostics"))]
    let _ = frame_len;
    Ok(frame)
}

async fn write_tls_frames_to<W>(
    stream: &mut W,
    limits: CodecLimits,
    frames: &[Frame],
    encode_buffer: &mut Vec<u8>,
    mut write_poisoned: Option<&mut bool>,
) -> Result<(), EncryptedFramedTransportError>
where
    W: AsyncWrite + Unpin,
{
    if frames.is_empty() {
        return Ok(());
    }
    #[cfg(feature = "lab-diagnostics")]
    let total_started = std::time::Instant::now();
    encode_buffer.clear();
    for frame in frames {
        encode_frame_into(frame, limits, encode_buffer)?;
    }
    if let Some(poisoned) = write_poisoned.as_deref_mut() {
        *poisoned = true;
    }
    stream.write_all(encode_buffer).await?;
    if let Some(poisoned) = write_poisoned {
        *poisoned = false;
    }
    #[cfg(feature = "lab-diagnostics")]
    lab_perf_record(
        "transport.tcp.tls_write_frames_total",
        total_started.elapsed(),
        encode_buffer.len(),
    );
    Ok(())
}

struct NoiseHandshakeResult {
    transport: Arc<RwLock<StatelessTransportState>>,
    admission_binding: [u8; TCP_ADMISSION_BINDING_LEN],
    read_length_key: [u8; 32],
    write_length_key: [u8; 32],
}

enum NoiseServerHandshakeFailure {
    /// The peer supplied an incomplete, malformed, unauthenticated, stale, or
    /// replayed opener. The caller retains the socket for uniform rejection.
    Rejected(EncryptedFramedTransportError),
    /// Local setup or post-authentication response failed; delaying this does
    /// not hide peer-controlled parser behavior and would mask an operator
    /// fault.
    Fatal(EncryptedFramedTransportError),
}

struct NoiseReadState {
    nonce: u64,
    #[cfg(test)]
    length_key: [u8; 32],
    header_mac: HmacSha256,
    wire_buf: Vec<u8>,
    wire_pos: usize,
    wire_len: usize,
    plaintext: Vec<u8>,
    plaintext_offset: usize,
    control_buf: Vec<u8>,
    poisoned: bool,
    #[cfg(test)]
    direct_record_count: usize,
    #[cfg(test)]
    direct_plaintext_bytes: usize,
    #[cfg(test)]
    copied_plaintext_bytes: usize,
    #[cfg(test)]
    peak_ciphertext_capacity: usize,
    #[cfg(test)]
    peak_plaintext_capacity: usize,
    #[cfg(test)]
    frame_count: usize,
    #[cfg(test)]
    frame_backing_capacity_bytes: usize,
}

impl NoiseReadState {
    fn new(length_key: [u8; 32]) -> Self {
        let mut header_mac = <HmacSha256 as KeyInit>::new_from_slice(&length_key)
            .expect("HMAC accepts arbitrary-length keys");
        header_mac.update(b"mptunnel noise record header v1");
        Self {
            nonce: 0,
            #[cfg(test)]
            length_key,
            header_mac,
            wire_buf: Vec::new(),
            wire_pos: 0,
            wire_len: 0,
            plaintext: Vec::new(),
            plaintext_offset: 0,
            control_buf: Vec::new(),
            poisoned: false,
            #[cfg(test)]
            direct_record_count: 0,
            #[cfg(test)]
            direct_plaintext_bytes: 0,
            #[cfg(test)]
            copied_plaintext_bytes: 0,
            #[cfg(test)]
            peak_ciphertext_capacity: 0,
            #[cfg(test)]
            peak_plaintext_capacity: 0,
            #[cfg(test)]
            frame_count: 0,
            #[cfg(test)]
            frame_backing_capacity_bytes: 0,
        }
    }
}

struct NoiseWriteState {
    nonce: u64,
    header_mac: HmacSha256,
    wire: Vec<u8>,
    poisoned: bool,
}

impl NoiseWriteState {
    fn new(length_key: [u8; 32]) -> Self {
        let mut header_mac = <HmacSha256 as KeyInit>::new_from_slice(&length_key)
            .expect("HMAC accepts arbitrary-length keys");
        header_mac.update(b"mptunnel noise record header v1");
        Self {
            nonce: 0,
            header_mac,
            wire: Vec::new(),
            poisoned: false,
        }
    }
}

struct NoiseFramedStream<S> {
    stream: CountingIo<S>,
    transport: Arc<RwLock<StatelessTransportState>>,
    admission_binding: [u8; TCP_ADMISSION_BINDING_LEN],
    read: NoiseReadState,
    write: NoiseWriteState,
    limits: CodecLimits,
    wire_bytes: WireByteCounter,
    encode_buffer: Vec<u8>,
}

#[allow(
    clippy::large_enum_variant,
    reason = "Noise admission consumes this stack-local outcome immediately; boxing would allocate on every valid carrier handshake"
)]
enum NoiseServerStreamAdmission<S> {
    Accepted(NoiseFramedStream<S>),
    Rejected(RejectedEncryptedStream<S>),
}

enum CarrierReadHalf<S> {
    Split(ReadHalf<CountingIo<S>>),
    OwnedTcp(tokio::net::tcp::OwnedReadHalf),
}

impl<S: AsyncRead + Unpin> AsyncRead for CarrierReadHalf<S> {
    fn poll_read(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        match self.get_mut() {
            Self::Split(stream) => Pin::new(stream).poll_read(cx, buf),
            Self::OwnedTcp(stream) => Pin::new(stream).poll_read(cx, buf),
        }
    }
}

enum CarrierWriteHalf<S> {
    Split(WriteHalf<CountingIo<S>>),
    OwnedTcp(CountingIo<tokio::net::tcp::OwnedWriteHalf>),
}

impl<S: AsyncWrite + Unpin> AsyncWrite for CarrierWriteHalf<S> {
    fn poll_write(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<Result<usize, io::Error>> {
        match self.get_mut() {
            Self::Split(stream) => Pin::new(stream).poll_write(cx, buf),
            Self::OwnedTcp(stream) => Pin::new(stream).poll_write(cx, buf),
        }
    }

    fn poll_flush(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Result<(), io::Error>> {
        match self.get_mut() {
            Self::Split(stream) => Pin::new(stream).poll_flush(cx),
            Self::OwnedTcp(stream) => Pin::new(stream).poll_flush(cx),
        }
    }

    fn poll_shutdown(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Result<(), io::Error>> {
        match self.get_mut() {
            Self::Split(stream) => Pin::new(stream).poll_shutdown(cx),
            Self::OwnedTcp(stream) => Pin::new(stream).poll_shutdown(cx),
        }
    }

    fn is_write_vectored(&self) -> bool {
        match self {
            Self::Split(stream) => stream.is_write_vectored(),
            Self::OwnedTcp(stream) => stream.is_write_vectored(),
        }
    }

    fn poll_write_vectored(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        bufs: &[io::IoSlice<'_>],
    ) -> Poll<Result<usize, io::Error>> {
        match self.get_mut() {
            Self::Split(stream) => Pin::new(stream).poll_write_vectored(cx, bufs),
            Self::OwnedTcp(stream) => Pin::new(stream).poll_write_vectored(cx, bufs),
        }
    }
}

struct NoiseFramedReader<S> {
    stream: CarrierReadHalf<S>,
    transport: Arc<RwLock<StatelessTransportState>>,
    read: NoiseReadState,
    limits: CodecLimits,
}

struct NoiseFramedWriter<S> {
    stream: CarrierWriteHalf<S>,
    transport: Arc<RwLock<StatelessTransportState>>,
    write: NoiseWriteState,
    limits: CodecLimits,
    wire_bytes: WireByteCounter,
    wire_baseline: u64,
    encode_buffer: Vec<u8>,
}

impl<S> std::fmt::Debug for NoiseFramedStream<S> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("EncryptedFramedStream")
            .field("limits", &self.limits)
            .finish_non_exhaustive()
    }
}

impl<S> NoiseFramedStream<S>
where
    S: AsyncRead + AsyncWrite + Unpin,
{
    pub async fn connect(
        stream: S,
        transport_secret: &SharedTransportSecret,
        limits: CodecLimits,
    ) -> Result<Self, EncryptedFramedTransportError> {
        let wire_bytes = WireByteCounter::default();
        let mut stream = CountingIo::new(stream, wire_bytes.clone());
        let handshake = noise_client_handshake(&mut stream, transport_secret).await?;
        Ok(Self {
            stream,
            transport: handshake.transport,
            admission_binding: handshake.admission_binding,
            read: NoiseReadState::new(handshake.read_length_key),
            write: NoiseWriteState::new(handshake.write_length_key),
            limits,
            wire_bytes,
            encode_buffer: Vec::new(),
        })
    }

    pub async fn accept(
        stream: S,
        transport_secret: &ServerSharedTransportSecret,
        limits: CodecLimits,
    ) -> Result<Self, EncryptedFramedTransportError> {
        match Self::accept_for_server_authentication(stream, transport_secret, limits).await? {
            NoiseServerStreamAdmission::Accepted(stream) => Ok(stream),
            NoiseServerStreamAdmission::Rejected(rejected) => Err(rejected.into_error()),
        }
    }

    async fn accept_for_server_authentication(
        stream: S,
        transport_secret: &ServerSharedTransportSecret,
        limits: CodecLimits,
    ) -> Result<NoiseServerStreamAdmission<S>, EncryptedFramedTransportError> {
        let wire_bytes = WireByteCounter::default();
        let mut stream = CountingIo::new(stream, wire_bytes.clone());
        let handshake = match noise_server_handshake(&mut stream, transport_secret).await {
            Ok(handshake) => handshake,
            Err(NoiseServerHandshakeFailure::Rejected(error)) => {
                return Ok(NoiseServerStreamAdmission::Rejected(
                    RejectedEncryptedStream {
                        _stream: stream,
                        error,
                    },
                ));
            }
            Err(NoiseServerHandshakeFailure::Fatal(error)) => return Err(error),
        };
        Ok(NoiseServerStreamAdmission::Accepted(Self {
            stream,
            transport: handshake.transport,
            admission_binding: handshake.admission_binding,
            read: NoiseReadState::new(handshake.read_length_key),
            write: NoiseWriteState::new(handshake.write_length_key),
            limits,
            wire_bytes,
            encode_buffer: Vec::new(),
        }))
    }

    /// Channel binding shared only by the endpoints of this Noise session.
    pub(crate) fn tcp_admission_binding(
        &self,
    ) -> Result<[u8; TCP_ADMISSION_BINDING_LEN], EncryptedFramedTransportError> {
        Ok(self.admission_binding)
    }

    /// Writes the one-time prelude and its immediately following setup frames
    /// in one protected write. This avoids adding a handshake syscall or
    /// record boundary while leaving steady-state frame writes unchanged.
    pub(crate) async fn write_tcp_admission(
        &mut self,
        prelude: &[u8; TCP_ADMISSION_PRELUDE_LEN],
        frames: &[Frame],
    ) -> Result<(), EncryptedFramedTransportError> {
        self.encode_buffer.clear();
        self.encode_buffer.extend_from_slice(prelude);
        for frame in frames {
            encode_frame_into(frame, self.limits, &mut self.encode_buffer)?;
        }
        write_noise_plaintext(
            &mut self.stream,
            &self.transport,
            &mut self.write,
            &self.encode_buffer,
        )
        .await
    }

    /// Reads the one fixed encrypted admission prelude without exposing a
    /// carrier-specific response branch to unauthenticated input.
    pub(crate) async fn read_tcp_admission(
        &mut self,
    ) -> Result<[u8; TCP_ADMISSION_PRELUDE_LEN], EncryptedFramedTransportError> {
        let mut prelude = [0u8; TCP_ADMISSION_PRELUDE_LEN];
        read_noise_exact(
            &mut self.stream,
            &self.transport,
            &mut self.read,
            &mut prelude,
        )
        .await?;
        Ok(prelude)
    }

    pub async fn read_frame(&mut self) -> Result<Frame, EncryptedFramedTransportError> {
        read_noise_frame_from(
            &mut self.stream,
            &self.transport,
            &mut self.read,
            self.limits,
        )
        .await
    }

    pub async fn write_frames(
        &mut self,
        frames: &[Frame],
    ) -> Result<(), EncryptedFramedTransportError> {
        write_noise_frames_to(
            &mut self.stream,
            &self.transport,
            &mut self.write,
            self.limits,
            frames,
            &mut self.encode_buffer,
        )
        .await
    }

    pub async fn flush(&mut self) -> Result<(), EncryptedFramedTransportError> {
        flush_stream(&mut self.stream).await
    }

    fn split(
        self,
    ) -> Result<(NoiseFramedReader<S>, NoiseFramedWriter<S>), EncryptedFramedTransportError> {
        if self.read.poisoned {
            return Err(EncryptedFramedTransportError::ReadStatePoisoned);
        }
        if self.write.poisoned {
            return Err(EncryptedFramedTransportError::WriteStatePoisoned);
        }
        let baseline = self.wire_bytes.load();
        let (reader, writer) = tokio::io::split(self.stream);
        Ok((
            NoiseFramedReader {
                stream: CarrierReadHalf::Split(reader),
                transport: self.transport.clone(),
                read: self.read,
                limits: self.limits,
            },
            NoiseFramedWriter {
                stream: CarrierWriteHalf::Split(writer),
                transport: self.transport,
                write: self.write,
                limits: self.limits,
                wire_bytes: self.wire_bytes,
                wire_baseline: baseline,
                encode_buffer: Vec::new(),
            },
        ))
    }
}

impl NoiseFramedStream<tokio::net::TcpStream> {
    fn split_tcp(
        self,
    ) -> Result<
        (
            NoiseFramedReader<tokio::net::TcpStream>,
            NoiseFramedWriter<tokio::net::TcpStream>,
        ),
        EncryptedFramedTransportError,
    > {
        if self.read.poisoned {
            return Err(EncryptedFramedTransportError::ReadStatePoisoned);
        }
        if self.write.poisoned {
            return Err(EncryptedFramedTransportError::WriteStatePoisoned);
        }
        let baseline = self.wire_bytes.load();
        let (tcp_read, tcp_write) = self.stream.inner.into_split();
        let counting_write = CountingIo::new(tcp_write, self.stream.written);
        Ok((
            NoiseFramedReader {
                stream: CarrierReadHalf::OwnedTcp(tcp_read),
                transport: self.transport.clone(),
                read: self.read,
                limits: self.limits,
            },
            NoiseFramedWriter {
                stream: CarrierWriteHalf::OwnedTcp(counting_write),
                transport: self.transport,
                write: self.write,
                limits: self.limits,
                wire_bytes: self.wire_bytes,
                wire_baseline: baseline,
                encode_buffer: Vec::new(),
            },
        ))
    }
}

impl<S> NoiseFramedReader<S>
where
    S: AsyncRead + AsyncWrite + Unpin,
{
    pub async fn read_frame(&mut self) -> Result<Frame, EncryptedFramedTransportError> {
        read_noise_frame_from(
            &mut self.stream,
            &self.transport,
            &mut self.read,
            self.limits,
        )
        .await
    }
}

impl<S> NoiseFramedWriter<S>
where
    S: AsyncRead + AsyncWrite + Unpin,
{
    /// Raw protected bytes accepted by the underlying socket since this writer was split.
    pub fn wire_bytes_written(&self) -> u64 {
        self.wire_bytes.load().saturating_sub(self.wire_baseline)
    }

    pub async fn write_frames(
        &mut self,
        frames: &[Frame],
    ) -> Result<(), EncryptedFramedTransportError> {
        write_noise_frames_to(
            &mut self.stream,
            &self.transport,
            &mut self.write,
            self.limits,
            frames,
            &mut self.encode_buffer,
        )
        .await
    }

    pub async fn flush(&mut self) -> Result<(), EncryptedFramedTransportError> {
        flush_stream(&mut self.stream).await
    }
}

// The TLS stream already carried this state inline before transport profiles
// were selectable. Boxing only that variant would add a heap allocation to
// every TLS-based TCP carrier solely to equalize enum variant sizes.
#[allow(clippy::large_enum_variant)]
enum EncryptedFramedStreamInner<S> {
    Tls(TlsFramedStream<S>),
    Noise(NoiseFramedStream<S>),
}

#[allow(
    clippy::large_enum_variant,
    reason = "one reader per carrier connection; kept inline to avoid indirection on hot reads"
)]
enum EncryptedFramedReaderInner<S> {
    Tls(TlsFramedReader<S>),
    Noise(NoiseFramedReader<S>),
}

enum EncryptedFramedWriterInner<S> {
    Tls(TlsFramedWriter<S>),
    Noise(NoiseFramedWriter<S>),
}

pub struct EncryptedFramedStream<S> {
    inner: EncryptedFramedStreamInner<S>,
}

pub struct EncryptedFramedReader<S> {
    inner: EncryptedFramedReaderInner<S>,
}

pub struct EncryptedFramedWriter<S> {
    inner: EncryptedFramedWriterInner<S>,
}

pub type EncryptedFramedSplit<S> = (EncryptedFramedReader<S>, EncryptedFramedWriter<S>);

impl<S> std::fmt::Debug for EncryptedFramedStream<S> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("EncryptedFramedStream")
            .field(
                "profile",
                &match &self.inner {
                    EncryptedFramedStreamInner::Tls(_) => "tls",
                    EncryptedFramedStreamInner::Noise(_) => "noise",
                },
            )
            .finish_non_exhaustive()
    }
}

impl<S> EncryptedFramedStream<S>
where
    S: AsyncRead + AsyncWrite + Unpin,
{
    pub async fn connect(
        stream: S,
        tls: &TcpClientTlsConfig,
        limits: CodecLimits,
    ) -> Result<Self, EncryptedFramedTransportError> {
        let inner = match tls.shared_transport_secret() {
            Some(secret) => EncryptedFramedStreamInner::Noise(
                NoiseFramedStream::connect(stream, secret, limits).await?,
            ),
            None => EncryptedFramedStreamInner::Tls(
                TlsFramedStream::connect(stream, tls, limits).await?,
            ),
        };
        Ok(Self { inner })
    }

    pub async fn accept(
        stream: S,
        tls: &TcpServerTlsConfig,
        limits: CodecLimits,
    ) -> Result<Self, EncryptedFramedTransportError> {
        let inner = match tls.shared_transport_secret() {
            Some(secret) => EncryptedFramedStreamInner::Noise(
                NoiseFramedStream::accept(stream, secret, limits).await?,
            ),
            None => {
                EncryptedFramedStreamInner::Tls(TlsFramedStream::accept(stream, tls, limits).await?)
            }
        };
        Ok(Self { inner })
    }

    /// Production server admission preserves rejected Noise socket ownership
    /// so the runtime can enforce a uniform deadline without retaining an
    /// authentication-work slot. TLS retains its native handshake behavior.
    pub(crate) async fn accept_for_server_authentication(
        stream: S,
        tls: &TcpServerTlsConfig,
        limits: CodecLimits,
    ) -> Result<ServerEncryptedStreamAdmission<S>, EncryptedFramedTransportError> {
        match tls.shared_transport_secret() {
            Some(secret) => {
                match NoiseFramedStream::accept_for_server_authentication(stream, secret, limits)
                    .await?
                {
                    NoiseServerStreamAdmission::Accepted(stream) => {
                        Ok(ServerEncryptedStreamAdmission::Accepted(Self {
                            inner: EncryptedFramedStreamInner::Noise(stream),
                        }))
                    }
                    NoiseServerStreamAdmission::Rejected(rejected) => {
                        Ok(ServerEncryptedStreamAdmission::Rejected(rejected))
                    }
                }
            }
            None => Ok(ServerEncryptedStreamAdmission::Accepted(Self {
                inner: EncryptedFramedStreamInner::Tls(
                    TlsFramedStream::accept(stream, tls, limits).await?,
                ),
            })),
        }
    }

    pub fn limits(&self) -> CodecLimits {
        match &self.inner {
            EncryptedFramedStreamInner::Tls(stream) => stream.limits,
            EncryptedFramedStreamInner::Noise(stream) => stream.limits,
        }
    }

    /// Per-carrier channel binding used by MPP admission. The binding comes
    /// from the completed TLS or Noise handshake and never from a client
    /// credential or the endpoint-wide transport secret directly.
    pub(crate) fn tcp_admission_binding(
        &self,
    ) -> Result<[u8; TCP_ADMISSION_BINDING_LEN], EncryptedFramedTransportError> {
        match &self.inner {
            EncryptedFramedStreamInner::Tls(stream) => stream.admission_binding(),
            EncryptedFramedStreamInner::Noise(stream) => stream.tcp_admission_binding(),
        }
    }

    pub(crate) async fn write_tcp_admission(
        &mut self,
        prelude: &[u8; TCP_ADMISSION_PRELUDE_LEN],
        frames: &[Frame],
    ) -> Result<(), EncryptedFramedTransportError> {
        match &mut self.inner {
            EncryptedFramedStreamInner::Tls(stream) => {
                stream.write_tcp_admission(prelude, frames).await
            }
            EncryptedFramedStreamInner::Noise(stream) => {
                stream.write_tcp_admission(prelude, frames).await
            }
        }
    }

    pub(crate) async fn read_tcp_admission(
        &mut self,
    ) -> Result<[u8; TCP_ADMISSION_PRELUDE_LEN], EncryptedFramedTransportError> {
        match &mut self.inner {
            EncryptedFramedStreamInner::Tls(stream) => stream.read_tcp_admission().await,
            EncryptedFramedStreamInner::Noise(stream) => stream.read_tcp_admission().await,
        }
    }

    pub async fn read_frame(&mut self) -> Result<Frame, EncryptedFramedTransportError> {
        match &mut self.inner {
            EncryptedFramedStreamInner::Tls(stream) => stream.read_frame().await,
            EncryptedFramedStreamInner::Noise(stream) => stream.read_frame().await,
        }
    }

    pub async fn write_frame(
        &mut self,
        frame: &Frame,
    ) -> Result<(), EncryptedFramedTransportError> {
        self.write_frames(std::slice::from_ref(frame)).await
    }

    pub async fn write_frames(
        &mut self,
        frames: &[Frame],
    ) -> Result<(), EncryptedFramedTransportError> {
        match &mut self.inner {
            EncryptedFramedStreamInner::Tls(stream) => stream.write_frames(frames).await,
            EncryptedFramedStreamInner::Noise(stream) => stream.write_frames(frames).await,
        }
    }

    pub async fn flush(&mut self) -> Result<(), EncryptedFramedTransportError> {
        match &mut self.inner {
            EncryptedFramedStreamInner::Tls(stream) => stream.flush().await,
            EncryptedFramedStreamInner::Noise(stream) => stream.flush().await,
        }
    }

    pub fn split(self) -> Result<EncryptedFramedSplit<S>, EncryptedFramedTransportError> {
        let (reader, writer) = match self.inner {
            EncryptedFramedStreamInner::Tls(stream) => {
                let (reader, writer) = stream.split();
                (
                    EncryptedFramedReaderInner::Tls(reader),
                    EncryptedFramedWriterInner::Tls(writer),
                )
            }
            EncryptedFramedStreamInner::Noise(stream) => {
                let (reader, writer) = stream.split()?;
                (
                    EncryptedFramedReaderInner::Noise(reader),
                    EncryptedFramedWriterInner::Noise(writer),
                )
            }
        };
        Ok((
            EncryptedFramedReader { inner: reader },
            EncryptedFramedWriter { inner: writer },
        ))
    }
}

impl EncryptedFramedStream<tokio::net::TcpStream> {
    /// Splits a TCP carrier using lock-free owned TCP halves for both TLS and Noise
    /// (avoiding `tokio::io::split` BiLock contention between reader and writer).
    pub fn split_tcp(
        self,
    ) -> Result<EncryptedFramedSplit<tokio::net::TcpStream>, EncryptedFramedTransportError> {
        let (reader, writer) = match self.inner {
            EncryptedFramedStreamInner::Tls(stream) => {
                let (reader, writer) = stream.split_tcp();
                (
                    EncryptedFramedReaderInner::Tls(reader),
                    EncryptedFramedWriterInner::Tls(writer),
                )
            }
            EncryptedFramedStreamInner::Noise(stream) => {
                let (reader, writer) = stream.split_tcp()?;
                (
                    EncryptedFramedReaderInner::Noise(reader),
                    EncryptedFramedWriterInner::Noise(writer),
                )
            }
        };
        Ok((
            EncryptedFramedReader { inner: reader },
            EncryptedFramedWriter { inner: writer },
        ))
    }
}

impl<S> EncryptedFramedReader<S>
where
    S: AsyncRead + AsyncWrite + Unpin,
{
    pub async fn read_frame(&mut self) -> Result<Frame, EncryptedFramedTransportError> {
        match &mut self.inner {
            EncryptedFramedReaderInner::Tls(reader) => reader.read_frame().await,
            EncryptedFramedReaderInner::Noise(reader) => reader.read_frame().await,
        }
    }

    pub async fn read_frames(&mut self) -> Result<Vec<Frame>, EncryptedFramedTransportError> {
        Ok(vec![self.read_frame().await?])
    }
}

impl<S> EncryptedFramedWriter<S>
where
    S: AsyncRead + AsyncWrite + Unpin,
{
    /// Raw protected bytes accepted by the underlying socket since this
    /// writer was split.
    pub fn wire_bytes_written(&self) -> u64 {
        match &self.inner {
            EncryptedFramedWriterInner::Tls(writer) => writer.wire_bytes_written(),
            EncryptedFramedWriterInner::Noise(writer) => writer.wire_bytes_written(),
        }
    }

    pub async fn write_frame(
        &mut self,
        frame: &Frame,
    ) -> Result<(), EncryptedFramedTransportError> {
        self.write_frames(std::slice::from_ref(frame)).await
    }

    pub async fn write_frames(
        &mut self,
        frames: &[Frame],
    ) -> Result<(), EncryptedFramedTransportError> {
        match &mut self.inner {
            EncryptedFramedWriterInner::Tls(writer) => writer.write_frames(frames).await,
            EncryptedFramedWriterInner::Noise(writer) => writer.write_frames(frames).await,
        }
    }

    pub async fn flush(&mut self) -> Result<(), EncryptedFramedTransportError> {
        match &mut self.inner {
            EncryptedFramedWriterInner::Tls(writer) => writer.flush().await,
            EncryptedFramedWriterInner::Noise(writer) => writer.flush().await,
        }
    }
}

fn noise_parameters() -> Result<NoiseParams, EncryptedFramedTransportError> {
    TCP_NOISE_PROTOCOL.parse::<NoiseParams>().map_err(|error| {
        EncryptedFramedTransportError::NoiseConfiguration(format!(
            "invalid TCP Noise protocol definition: {error}"
        ))
    })
}

fn keyed_digest(secret: &[u8], label: &[u8], context: &[u8]) -> [u8; 32] {
    let mut mac = <HmacSha256 as KeyInit>::new_from_slice(secret)
        .expect("HMAC accepts arbitrary-length keys");
    mac.update(label);
    mac.update(context);
    mac.finalize().into_bytes().into()
}

fn masked_length(secret: &[u8], label: &[u8], context: &[u8], length: u16) -> u16 {
    let digest = keyed_digest(secret, label, context);
    length ^ u16::from_be_bytes([digest[0], digest[1]])
}

#[inline]
fn masked_length_with_mac(base_mac: &HmacSha256, nonce: u64, length: u16) -> u16 {
    let mut mac = base_mac.clone();
    mac.update(&nonce.to_be_bytes());
    let digest = mac.finalize().into_bytes();
    length ^ u16::from_be_bytes([digest[0], digest[1]])
}

async fn ensure_noise_wire_bytes<R>(
    stream: &mut R,
    state: &mut NoiseReadState,
    needed: usize,
) -> Result<(), EncryptedFramedTransportError>
where
    R: AsyncRead + Unpin,
{
    if state.wire_len - state.wire_pos >= needed {
        return Ok(());
    }
    if state.wire_pos == state.wire_len {
        state.wire_pos = 0;
        state.wire_len = 0;
    }
    if state.wire_buf.len() < needed {
        state
            .wire_buf
            .resize(needed.max(TCP_NOISE_WIRE_READ_BUF_BYTES), 0);
    }
    if state.wire_buf.len() - state.wire_pos < needed {
        let remaining = state.wire_len - state.wire_pos;
        if remaining > 0 {
            state
                .wire_buf
                .copy_within(state.wire_pos..state.wire_len, 0);
        }
        state.wire_pos = 0;
        state.wire_len = remaining;
    }
    while state.wire_len - state.wire_pos < needed {
        let read_n = stream.read(&mut state.wire_buf[state.wire_len..]).await?;
        if read_n == 0 {
            return Err(EncryptedFramedTransportError::Io(io::Error::new(
                io::ErrorKind::UnexpectedEof,
                "early eof",
            )));
        }
        state.wire_len += read_n;
    }
    Ok(())
}

fn random_handshake_padding() -> Result<Vec<u8>, EncryptedFramedTransportError> {
    let span = TCP_NOISE_MAX_PADDING - TCP_NOISE_MIN_PADDING + 1;
    let unbiased_limit = u8::MAX - (usize::from(u8::MAX) + 1).rem_euclid(span) as u8;
    let length = loop {
        let mut selector = [0u8; 1];
        getrandom::fill(&mut selector).map_err(EncryptedFramedTransportError::Random)?;
        if selector[0] <= unbiased_limit {
            break TCP_NOISE_MIN_PADDING + usize::from(selector[0]) % span;
        }
    };
    let mut padding = vec![0u8; length];
    getrandom::fill(&mut padding).map_err(EncryptedFramedTransportError::Random)?;
    Ok(padding)
}

async fn write_noise_handshake<W>(
    stream: &mut W,
    handshake: &mut HandshakeState,
    handshake_length_key: &[u8; 32],
    direction_label: &[u8],
    payload: &[u8],
) -> Result<(), EncryptedFramedTransportError>
where
    W: AsyncWrite + Unpin,
{
    let mut message = vec![0u8; TCP_NOISE_MAX_CIPHERTEXT];
    let message_len = handshake
        .write_message(payload, &mut message)
        .map_err(EncryptedFramedTransportError::NoiseHandshake)?;
    if message_len < TCP_NOISE_EPHEMERAL_LEN {
        return Err(EncryptedFramedTransportError::InvalidNoiseHandshakeLength(
            message_len,
        ));
    }
    message.truncate(message_len);

    let remaining_len = u16::try_from(message_len - TCP_NOISE_EPHEMERAL_LEN)
        .map_err(|_| EncryptedFramedTransportError::InvalidNoiseHandshakeLength(message_len))?;
    let ephemeral = &message[..TCP_NOISE_EPHEMERAL_LEN];
    let encoded_len = masked_length(
        handshake_length_key,
        direction_label,
        ephemeral,
        remaining_len,
    );
    let mut wire = Vec::with_capacity(message_len + TCP_NOISE_MASKED_LENGTH_LEN);
    wire.extend_from_slice(ephemeral);
    wire.extend_from_slice(&encoded_len.to_be_bytes());
    wire.extend_from_slice(&message[TCP_NOISE_EPHEMERAL_LEN..]);
    stream.write_all(&wire).await?;
    stream.flush().await?;
    Ok(())
}

async fn read_noise_handshake<R>(
    stream: &mut R,
    handshake: &mut HandshakeState,
    handshake_length_key: &[u8; 32],
    direction_label: &[u8],
    minimum_payload_len: usize,
    maximum_payload_len: usize,
) -> Result<Vec<u8>, EncryptedFramedTransportError>
where
    R: AsyncRead + Unpin,
{
    let mut header = [0u8; TCP_NOISE_EPHEMERAL_LEN + TCP_NOISE_MASKED_LENGTH_LEN];
    stream.read_exact(&mut header).await?;
    let ephemeral = &header[..TCP_NOISE_EPHEMERAL_LEN];
    let encoded_len = u16::from_be_bytes([
        header[TCP_NOISE_EPHEMERAL_LEN],
        header[TCP_NOISE_EPHEMERAL_LEN + 1],
    ]);
    let remaining_len = usize::from(masked_length(
        handshake_length_key,
        direction_label,
        ephemeral,
        encoded_len,
    ));
    let message_len = TCP_NOISE_EPHEMERAL_LEN.checked_add(remaining_len).ok_or(
        EncryptedFramedTransportError::InvalidNoiseHandshakeLength(remaining_len),
    )?;
    let minimum_len = TCP_NOISE_EPHEMERAL_LEN + TCP_NOISE_TAG_LEN + minimum_payload_len;
    let maximum_len = TCP_NOISE_EPHEMERAL_LEN + TCP_NOISE_TAG_LEN + maximum_payload_len;
    if !(minimum_len..=maximum_len).contains(&message_len) {
        return Err(EncryptedFramedTransportError::InvalidNoiseHandshakeLength(
            message_len,
        ));
    }

    let mut message = vec![0u8; message_len];
    message[..TCP_NOISE_EPHEMERAL_LEN].copy_from_slice(ephemeral);
    stream
        .read_exact(&mut message[TCP_NOISE_EPHEMERAL_LEN..])
        .await?;
    let mut payload = vec![0u8; message_len];
    let payload_len = handshake
        .read_message(&message, &mut payload)
        .map_err(EncryptedFramedTransportError::NoiseHandshake)?;
    if !(minimum_payload_len..=maximum_payload_len).contains(&payload_len) {
        return Err(EncryptedFramedTransportError::InvalidNoiseHandshakePayloadLength(payload_len));
    }
    payload.truncate(payload_len);
    Ok(payload)
}

fn unix_time_seconds() -> Result<u64, EncryptedFramedTransportError> {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|duration| duration.as_secs())
        .map_err(EncryptedFramedTransportError::SystemClock)
}

fn noise_client_hello() -> Result<Vec<u8>, EncryptedFramedTransportError> {
    let mut nonce = [0u8; 16];
    getrandom::fill(&mut nonce).map_err(EncryptedFramedTransportError::Random)?;
    let padding = random_handshake_padding()?;
    let mut payload = Vec::with_capacity(TCP_NOISE_CLIENT_HELLO_HEADER_LEN + padding.len());
    payload.push(TCP_NOISE_CLIENT_HELLO_VERSION);
    payload.extend_from_slice(&unix_time_seconds()?.to_be_bytes());
    payload.extend_from_slice(&nonce);
    payload.extend_from_slice(&padding);
    Ok(payload)
}

fn admit_noise_client_hello(
    payload: &[u8],
    transport_secret: &ServerSharedTransportSecret,
) -> Result<(), EncryptedFramedTransportError> {
    let header = payload
        .get(..TCP_NOISE_CLIENT_HELLO_HEADER_LEN)
        .ok_or(EncryptedFramedTransportError::NoiseClientHelloRejected)?;
    if header[0] != TCP_NOISE_CLIENT_HELLO_VERSION {
        return Err(EncryptedFramedTransportError::NoiseClientHelloRejected);
    }
    let issued_at_unix_secs = u64::from_be_bytes(
        header[1..9]
            .try_into()
            .map_err(|_| EncryptedFramedTransportError::NoiseClientHelloRejected)?,
    );
    let nonce: [u8; 16] = header[9..TCP_NOISE_CLIENT_HELLO_HEADER_LEN]
        .try_into()
        .map_err(|_| EncryptedFramedTransportError::NoiseClientHelloRejected)?;
    let now_unix_secs = unix_time_seconds()?;
    let freshness_seconds = transport_secret.freshness_window.as_secs();
    if issued_at_unix_secs == 0 || issued_at_unix_secs.abs_diff(now_unix_secs) > freshness_seconds {
        return Err(EncryptedFramedTransportError::NoiseClientHelloRejected);
    }
    let expires_at_unix_secs = issued_at_unix_secs.saturating_add(freshness_seconds);
    let admitted = transport_secret
        .replay
        .lock()
        .map_err(|_| EncryptedFramedTransportError::NoiseReplayStatePoisoned)?
        .try_insert(nonce, expires_at_unix_secs, now_unix_secs);
    if !admitted {
        return Err(EncryptedFramedTransportError::NoiseClientHelloRejected);
    }
    Ok(())
}

fn finish_noise_handshake(
    handshake: HandshakeState,
    transport_secret: &SharedTransportSecret,
    initiator: bool,
) -> Result<NoiseHandshakeResult, EncryptedFramedTransportError> {
    let handshake_hash: [u8; 32] = handshake.get_handshake_hash().try_into().map_err(|_| {
        EncryptedFramedTransportError::NoiseConfiguration(
            "TCP Noise handshake hash is not SHA-256 sized".to_string(),
        )
    })?;
    let admission_binding = keyed_digest(
        &transport_secret.0,
        TCP_NOISE_ADMISSION_LABEL,
        &handshake_hash,
    );
    let client_length_key = keyed_digest(
        &transport_secret.0,
        TCP_NOISE_CLIENT_RECORD_LABEL,
        &handshake_hash,
    );
    let server_length_key = keyed_digest(
        &transport_secret.0,
        TCP_NOISE_SERVER_RECORD_LABEL,
        &handshake_hash,
    );
    let transport = Arc::new(RwLock::new(
        handshake
            .into_stateless_transport_mode()
            .map_err(EncryptedFramedTransportError::NoiseHandshake)?,
    ));
    let (read_length_key, write_length_key) = if initiator {
        (server_length_key, client_length_key)
    } else {
        (client_length_key, server_length_key)
    };
    Ok(NoiseHandshakeResult {
        transport,
        admission_binding,
        read_length_key,
        write_length_key,
    })
}

async fn noise_client_handshake<S>(
    stream: &mut S,
    transport_secret: &SharedTransportSecret,
) -> Result<NoiseHandshakeResult, EncryptedFramedTransportError>
where
    S: AsyncRead + AsyncWrite + Unpin,
{
    let noise_psk = transport_secret.derive(TCP_NOISE_PSK_LABEL);
    let client_length_key = transport_secret.derive(TCP_NOISE_CLIENT_HANDSHAKE_LABEL);
    let server_length_key = transport_secret.derive(TCP_NOISE_SERVER_HANDSHAKE_LABEL);
    let mut handshake = NoiseBuilder::new(noise_parameters()?)
        .prologue(b"mptunnel tcp carrier v1")
        .and_then(|builder| builder.psk(0, &noise_psk))
        .and_then(NoiseBuilder::build_initiator)
        .map_err(EncryptedFramedTransportError::NoiseHandshake)?;
    let client_hello = noise_client_hello()?;
    write_noise_handshake(
        stream,
        &mut handshake,
        &client_length_key,
        TCP_NOISE_CLIENT_HANDSHAKE_LABEL,
        &client_hello,
    )
    .await?;
    read_noise_handshake(
        stream,
        &mut handshake,
        &server_length_key,
        TCP_NOISE_SERVER_HANDSHAKE_LABEL,
        TCP_NOISE_MIN_PADDING,
        TCP_NOISE_MAX_PADDING,
    )
    .await?;
    finish_noise_handshake(handshake, transport_secret, true)
}

async fn noise_server_handshake<S>(
    stream: &mut S,
    transport_secret: &ServerSharedTransportSecret,
) -> Result<NoiseHandshakeResult, NoiseServerHandshakeFailure>
where
    S: AsyncRead + AsyncWrite + Unpin,
{
    let noise_psk = transport_secret.secret.derive(TCP_NOISE_PSK_LABEL);
    let client_length_key = transport_secret
        .secret
        .derive(TCP_NOISE_CLIENT_HANDSHAKE_LABEL);
    let server_length_key = transport_secret
        .secret
        .derive(TCP_NOISE_SERVER_HANDSHAKE_LABEL);
    let mut handshake =
        NoiseBuilder::new(noise_parameters().map_err(NoiseServerHandshakeFailure::Fatal)?)
            .prologue(b"mptunnel tcp carrier v1")
            .and_then(|builder| builder.psk(0, &noise_psk))
            .and_then(NoiseBuilder::build_responder)
            .map_err(EncryptedFramedTransportError::NoiseHandshake)
            .map_err(NoiseServerHandshakeFailure::Fatal)?;
    let client_hello = read_noise_handshake(
        stream,
        &mut handshake,
        &client_length_key,
        TCP_NOISE_CLIENT_HANDSHAKE_LABEL,
        TCP_NOISE_CLIENT_HELLO_HEADER_LEN + TCP_NOISE_MIN_PADDING,
        TCP_NOISE_CLIENT_HELLO_HEADER_LEN + TCP_NOISE_MAX_PADDING,
    )
    .await
    .map_err(NoiseServerHandshakeFailure::Rejected)?;
    if let Err(error) = admit_noise_client_hello(&client_hello, transport_secret) {
        return Err(match error {
            EncryptedFramedTransportError::NoiseClientHelloRejected => {
                NoiseServerHandshakeFailure::Rejected(error)
            }
            _ => NoiseServerHandshakeFailure::Fatal(error),
        });
    }
    let server_padding = random_handshake_padding().map_err(NoiseServerHandshakeFailure::Fatal)?;
    write_noise_handshake(
        stream,
        &mut handshake,
        &server_length_key,
        TCP_NOISE_SERVER_HANDSHAKE_LABEL,
        &server_padding,
    )
    .await
    .map_err(NoiseServerHandshakeFailure::Fatal)?;
    finish_noise_handshake(handshake, &transport_secret.secret, false)
        .map_err(NoiseServerHandshakeFailure::Fatal)
}

fn noise_rekey_boundary(nonce: u64) -> bool {
    nonce != 0 && nonce.is_multiple_of(TCP_NOISE_REKEY_RECORD_INTERVAL)
}

fn read_noise_message(
    transport: &RwLock<StatelessTransportState>,
    nonce: u64,
    ciphertext: &[u8],
    plaintext: &mut [u8],
) -> Result<usize, EncryptedFramedTransportError> {
    if noise_rekey_boundary(nonce) {
        let mut transport = transport
            .write()
            .map_err(|_| EncryptedFramedTransportError::NoiseStatePoisoned)?;
        transport.rekey_incoming();
        transport
            .read_message(nonce, ciphertext, plaintext)
            .map_err(EncryptedFramedTransportError::NoiseRecord)
    } else {
        transport
            .read()
            .map_err(|_| EncryptedFramedTransportError::NoiseStatePoisoned)?
            .read_message(nonce, ciphertext, plaintext)
            .map_err(EncryptedFramedTransportError::NoiseRecord)
    }
}

fn write_noise_message(
    transport: &RwLock<StatelessTransportState>,
    nonce: u64,
    plaintext: &[u8],
    ciphertext: &mut [u8],
) -> Result<usize, EncryptedFramedTransportError> {
    if noise_rekey_boundary(nonce) {
        let mut transport = transport
            .write()
            .map_err(|_| EncryptedFramedTransportError::NoiseStatePoisoned)?;
        transport.rekey_outgoing();
        transport
            .write_message(nonce, plaintext, ciphertext)
            .map_err(EncryptedFramedTransportError::NoiseRecord)
    } else {
        transport
            .read()
            .map_err(|_| EncryptedFramedTransportError::NoiseStatePoisoned)?
            .write_message(nonce, plaintext, ciphertext)
            .map_err(EncryptedFramedTransportError::NoiseRecord)
    }
}

async fn read_next_noise_record_ciphertext<const TRACK_METRICS: bool, R>(
    stream: &mut R,
    state: &mut NoiseReadState,
) -> Result<(u64, u64, usize, usize), EncryptedFramedTransportError>
where
    R: AsyncRead + Unpin,
{
    state.poisoned = true;
    let nonce = state.nonce;
    let next_nonce = nonce
        .checked_add(1)
        .ok_or(EncryptedFramedTransportError::NoiseNonceExhausted)?;
    ensure_noise_wire_bytes(stream, state, TCP_NOISE_MASKED_LENGTH_LEN).await?;
    let encoded_len = u16::from_be_bytes([
        state.wire_buf[state.wire_pos],
        state.wire_buf[state.wire_pos + 1],
    ]);
    state.wire_pos += TCP_NOISE_MASKED_LENGTH_LEN;
    let ciphertext_len = usize::from(masked_length_with_mac(
        &state.header_mac,
        nonce,
        encoded_len,
    ));
    if !((TCP_NOISE_TAG_LEN + 1)..=TCP_NOISE_MAX_CIPHERTEXT).contains(&ciphertext_len) {
        return Err(EncryptedFramedTransportError::InvalidNoiseRecordLength(
            ciphertext_len,
        ));
    }
    ensure_noise_wire_bytes(stream, state, ciphertext_len).await?;
    let ct_start = state.wire_pos;
    state.wire_pos += ciphertext_len;
    #[cfg(test)]
    if TRACK_METRICS {
        state.peak_ciphertext_capacity = state
            .peak_ciphertext_capacity
            .max(state.wire_buf.capacity());
    }
    Ok((nonce, next_nonce, ct_start, ciphertext_len))
}

fn decrypt_noise_record_into_plaintext<const TRACK_METRICS: bool>(
    transport: &RwLock<StatelessTransportState>,
    state: &mut NoiseReadState,
    nonce: u64,
    ct_start: usize,
    ciphertext_len: usize,
) -> Result<(), EncryptedFramedTransportError> {
    state.plaintext.resize(ciphertext_len, 0);
    #[cfg(test)]
    if TRACK_METRICS {
        state.peak_plaintext_capacity = state
            .peak_plaintext_capacity
            .max(state.plaintext.capacity());
    }
    let plaintext_len = read_noise_message(
        transport,
        nonce,
        &state.wire_buf[ct_start..ct_start + ciphertext_len],
        &mut state.plaintext,
    )?;
    state.plaintext.truncate(plaintext_len);
    state.plaintext_offset = 0;
    Ok(())
}

async fn read_noise_exact<R>(
    stream: &mut R,
    transport: &RwLock<StatelessTransportState>,
    state: &mut NoiseReadState,
    output: &mut [u8],
) -> Result<(), EncryptedFramedTransportError>
where
    R: AsyncRead + Unpin,
{
    read_noise_exact_slice::<false, R>(stream, transport, state, output).await
}

async fn read_noise_exact_slice<const TRACK_METRICS: bool, R>(
    stream: &mut R,
    transport: &RwLock<StatelessTransportState>,
    state: &mut NoiseReadState,
    output: &mut [u8],
) -> Result<(), EncryptedFramedTransportError>
where
    R: AsyncRead + Unpin,
{
    if state.poisoned {
        return Err(EncryptedFramedTransportError::ReadStatePoisoned);
    }
    let mut output_offset = 0;
    while output_offset < output.len() {
        if state.plaintext_offset < state.plaintext.len() {
            let available = state.plaintext.len() - state.plaintext_offset;
            let copied = available.min(output.len() - output_offset);
            output[output_offset..output_offset + copied].copy_from_slice(
                &state.plaintext[state.plaintext_offset..state.plaintext_offset + copied],
            );
            state.plaintext_offset += copied;
            output_offset += copied;
            #[cfg(test)]
            if TRACK_METRICS {
                state.copied_plaintext_bytes = state.copied_plaintext_bytes.saturating_add(copied);
            }
            continue;
        }
        let (nonce, next_nonce, ct_start, ciphertext_len) =
            read_next_noise_record_ciphertext::<TRACK_METRICS, R>(stream, state).await?;
        decrypt_noise_record_into_plaintext::<TRACK_METRICS>(
            transport,
            state,
            nonce,
            ct_start,
            ciphertext_len,
        )?;
        state.nonce = next_nonce;
        state.poisoned = false;
    }
    Ok(())
}

async fn read_noise_exact_vec<const DIRECT_RECORDS: bool, const TRACK_METRICS: bool, R>(
    stream: &mut R,
    transport: &RwLock<StatelessTransportState>,
    state: &mut NoiseReadState,
    output: &mut Vec<u8>,
    target_len: usize,
) -> Result<(), EncryptedFramedTransportError>
where
    R: AsyncRead + Unpin,
{
    if state.poisoned {
        return Err(EncryptedFramedTransportError::ReadStatePoisoned);
    }
    while output.len() < target_len {
        if state.plaintext_offset < state.plaintext.len() {
            let available = state.plaintext.len() - state.plaintext_offset;
            let copied = available.min(target_len - output.len());
            output.extend_from_slice(
                &state.plaintext[state.plaintext_offset..state.plaintext_offset + copied],
            );
            state.plaintext_offset += copied;
            #[cfg(test)]
            if TRACK_METRICS {
                state.copied_plaintext_bytes = state.copied_plaintext_bytes.saturating_add(copied);
            }
            continue;
        }
        let (nonce, next_nonce, ct_start, ciphertext_len) =
            read_next_noise_record_ciphertext::<TRACK_METRICS, R>(stream, state).await?;
        let output_remaining = target_len - output.len();
        if DIRECT_RECORDS && ciphertext_len <= output_remaining {
            let cur = output.len();
            output.resize(cur + ciphertext_len, 0);
            let plaintext_len = read_noise_message(
                transport,
                nonce,
                &state.wire_buf[ct_start..ct_start + ciphertext_len],
                &mut output[cur..cur + ciphertext_len],
            )?;
            output.truncate(cur + plaintext_len);
            state.plaintext_offset = state.plaintext.len();
            #[cfg(test)]
            if TRACK_METRICS {
                state.direct_record_count = state.direct_record_count.saturating_add(1);
                state.direct_plaintext_bytes =
                    state.direct_plaintext_bytes.saturating_add(plaintext_len);
            }
        } else {
            decrypt_noise_record_into_plaintext::<TRACK_METRICS>(
                transport,
                state,
                nonce,
                ct_start,
                ciphertext_len,
            )?;
        }
        state.nonce = next_nonce;
        state.poisoned = false;
    }
    Ok(())
}

async fn write_noise_plaintext<W>(
    stream: &mut W,
    transport: &RwLock<StatelessTransportState>,
    state: &mut NoiseWriteState,
    plaintext: &[u8],
) -> Result<(), EncryptedFramedTransportError>
where
    W: AsyncWrite + Unpin,
{
    if state.poisoned {
        return Err(EncryptedFramedTransportError::WriteStatePoisoned);
    }
    if plaintext.is_empty() {
        return Ok(());
    }

    state.poisoned = true;
    let mut active_len = 0;
    for chunk in plaintext.chunks(TCP_NOISE_MAX_PLAINTEXT) {
        let nonce = state.nonce;
        let next_nonce = nonce
            .checked_add(1)
            .ok_or(EncryptedFramedTransportError::NoiseNonceExhausted)?;
        let record_start = active_len;
        let record_capacity_end =
            record_start + TCP_NOISE_MASKED_LENGTH_LEN + chunk.len() + TCP_NOISE_TAG_LEN;
        if state.wire.len() < record_capacity_end {
            state.wire.resize(record_capacity_end, 0);
        }
        let ciphertext_len = write_noise_message(
            transport,
            nonce,
            chunk,
            &mut state.wire[record_start + TCP_NOISE_MASKED_LENGTH_LEN..record_capacity_end],
        )?;
        let record_end = record_start + TCP_NOISE_MASKED_LENGTH_LEN + ciphertext_len;
        let ciphertext_len = u16::try_from(ciphertext_len)
            .map_err(|_| EncryptedFramedTransportError::InvalidNoiseRecordLength(ciphertext_len))?;
        let encoded_len = masked_length_with_mac(&state.header_mac, nonce, ciphertext_len);
        state.wire[record_start..record_start + TCP_NOISE_MASKED_LENGTH_LEN]
            .copy_from_slice(&encoded_len.to_be_bytes());
        active_len = record_end;
        state.nonce = next_nonce;
    }
    stream.write_all(&state.wire[..active_len]).await?;
    state.poisoned = false;
    Ok(())
}

async fn read_noise_frame_from<R>(
    stream: &mut R,
    transport: &RwLock<StatelessTransportState>,
    read: &mut NoiseReadState,
    limits: CodecLimits,
) -> Result<Frame, EncryptedFramedTransportError>
where
    R: AsyncRead + Unpin,
{
    read_noise_frame_from_mode::<true, false, R>(stream, transport, read, limits).await
}

async fn read_noise_frame_from_mode<const DIRECT_BODY_RECORDS: bool, const TRACK_METRICS: bool, R>(
    stream: &mut R,
    transport: &RwLock<StatelessTransportState>,
    read: &mut NoiseReadState,
    limits: CodecLimits,
) -> Result<Frame, EncryptedFramedTransportError>
where
    R: AsyncRead + Unpin,
{
    #[cfg(feature = "lab-diagnostics")]
    let total_started = std::time::Instant::now();
    // A record may span several frames, and a frame may end in the middle of
    // the next record. Keep boundary records on the carrier, reuse control_buf
    // for control frames, and transfer exact-sized Bytes for payload frames.
    let mut header_bytes = [0u8; FRAME_HEADER_LEN];
    read_noise_exact_slice::<TRACK_METRICS, R>(stream, transport, read, &mut header_bytes).await?;
    let header = decode_frame_header(&header_bytes, limits)?;
    let frame_len = header.frame_len()?;
    let frame = if let Some(prefix_len) = header.data_payload_prefix_len()
        && header.payload_len() >= prefix_len
    {
        let mut prefix_bytes = [0u8; MAX_DATA_PAYLOAD_PREFIX_LEN];
        read_noise_exact_slice::<TRACK_METRICS, R>(
            stream,
            transport,
            read,
            &mut prefix_bytes[..prefix_len],
        )
        .await?;
        let prefix = decode_payload_frame_prefix(header, &prefix_bytes[..prefix_len], limits)?;
        let data_len = prefix.data_len();
        let mut payload = Vec::with_capacity(data_len);
        read_noise_exact_vec::<DIRECT_BODY_RECORDS, TRACK_METRICS, R>(
            stream,
            transport,
            read,
            &mut payload,
            data_len,
        )
        .await?;
        #[cfg(test)]
        if TRACK_METRICS {
            read.frame_count = read.frame_count.saturating_add(1);
            read.frame_backing_capacity_bytes = read
                .frame_backing_capacity_bytes
                .saturating_add(payload.capacity());
        }
        prefix.into_frame(Bytes::from(payload))
    } else {
        let payload_len = header.payload_len();
        read.control_buf.clear();
        read.control_buf.reserve(payload_len);
        let mut control_buf = std::mem::take(&mut read.control_buf);
        let read_result = read_noise_exact_vec::<false, TRACK_METRICS, R>(
            stream,
            transport,
            read,
            &mut control_buf,
            payload_len,
        )
        .await;
        let decode_result = read_result.and_then(|()| {
            decode_frame_body_slice(header, &control_buf, limits)
                .map_err(EncryptedFramedTransportError::from)
        });
        control_buf.clear();
        if control_buf.capacity() <= TCP_CONTROL_BUF_RETAIN_LIMIT_BYTES {
            read.control_buf = control_buf;
        }
        let frame = decode_result?;
        #[cfg(test)]
        if TRACK_METRICS {
            read.frame_count = read.frame_count.saturating_add(1);
        }
        frame
    };
    #[cfg(feature = "lab-diagnostics")]
    lab_perf_record(
        "transport.tcp.noise_read_frame_total",
        total_started.elapsed(),
        frame_len,
    );
    #[cfg(not(feature = "lab-diagnostics"))]
    let _ = frame_len;
    Ok(frame)
}

async fn write_noise_frames_to<W>(
    stream: &mut W,
    transport: &RwLock<StatelessTransportState>,
    write: &mut NoiseWriteState,
    limits: CodecLimits,
    frames: &[Frame],
    encode_buffer: &mut Vec<u8>,
) -> Result<(), EncryptedFramedTransportError>
where
    W: AsyncWrite + Unpin,
{
    if frames.is_empty() {
        return Ok(());
    }
    #[cfg(feature = "lab-diagnostics")]
    let total_started = std::time::Instant::now();
    encode_buffer.clear();
    for frame in frames {
        encode_frame_into(frame, limits, encode_buffer)?;
    }
    write_noise_plaintext(stream, transport, write, encode_buffer).await?;
    #[cfg(feature = "lab-diagnostics")]
    lab_perf_record(
        "transport.tcp.noise_write_frames_total",
        total_started.elapsed(),
        encode_buffer.len(),
    );
    Ok(())
}

async fn flush_stream<W>(stream: &mut W) -> Result<(), EncryptedFramedTransportError>
where
    W: AsyncWrite + Unpin,
{
    #[cfg(feature = "lab-diagnostics")]
    let started = std::time::Instant::now();
    stream.flush().await?;
    #[cfg(feature = "lab-diagnostics")]
    lab_perf_record("transport.tcp.flush_wait", started.elapsed(), 0);
    Ok(())
}

#[derive(Debug)]
pub enum EncryptedFramedTransportError {
    Io(io::Error),
    Codec(CodecError),
    TlsConfiguration(String),
    TlsHandshake(io::Error),
    TlsExporter(rustls::Error),
    UnexpectedTcpAlpn(Vec<u8>),
    NoiseConfiguration(String),
    NoiseHandshake(snow::Error),
    NoiseRecord(snow::Error),
    NoiseStatePoisoned,
    NoiseReplayStatePoisoned,
    NoiseClientHelloRejected,
    SystemClock(std::time::SystemTimeError),
    Random(getrandom::Error),
    InvalidNoiseHandshakeLength(usize),
    InvalidNoiseHandshakePayloadLength(usize),
    InvalidNoiseRecordLength(usize),
    NoiseNonceExhausted,
    ReadStatePoisoned,
    WriteStatePoisoned,
    LengthOverflow,
}

impl From<io::Error> for EncryptedFramedTransportError {
    fn from(value: io::Error) -> Self {
        Self::Io(value)
    }
}

impl From<CodecError> for EncryptedFramedTransportError {
    fn from(value: CodecError) -> Self {
        Self::Codec(value)
    }
}

impl std::fmt::Display for EncryptedFramedTransportError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Io(error) => write!(f, "encrypted TCP carrier I/O failed: {error}"),
            Self::Codec(error) => write!(f, "encrypted TCP frame codec failed: {error}"),
            Self::TlsConfiguration(error) => {
                write!(f, "TLS carrier configuration failed: {error}")
            }
            Self::TlsHandshake(error) => write!(f, "TLS 1.3 carrier handshake failed: {error}"),
            Self::TlsExporter(error) => {
                write!(f, "TLS carrier admission exporter failed: {error}")
            }
            Self::UnexpectedTcpAlpn(negotiated) => write!(
                f,
                "TLS TCP carrier unexpectedly negotiated ALPN {:?}",
                String::from_utf8_lossy(negotiated)
            ),
            Self::NoiseConfiguration(error) => {
                write!(f, "TCP Noise configuration failed: {error}")
            }
            Self::NoiseHandshake(error) => write!(f, "TCP Noise handshake failed: {error}"),
            Self::NoiseRecord(error) => write!(f, "TCP Noise record failed: {error}"),
            Self::NoiseStatePoisoned => write!(f, "TCP Noise transport state is poisoned"),
            Self::NoiseReplayStatePoisoned => {
                write!(f, "TCP Noise replay state is poisoned")
            }
            Self::NoiseClientHelloRejected => write!(f, "TCP Noise client hello rejected"),
            Self::SystemClock(error) => write!(f, "system clock is before the Unix epoch: {error}"),
            Self::Random(error) => write!(f, "TCP Noise random padding failed: {error}"),
            Self::InvalidNoiseHandshakeLength(length) => {
                write!(f, "invalid TCP Noise handshake length {length}")
            }
            Self::InvalidNoiseHandshakePayloadLength(length) => {
                write!(f, "invalid TCP Noise handshake payload length {length}")
            }
            Self::InvalidNoiseRecordLength(length) => {
                write!(f, "invalid TCP Noise record length {length}")
            }
            Self::NoiseNonceExhausted => write!(f, "TCP Noise record nonce exhausted"),
            Self::ReadStatePoisoned => {
                write!(
                    f,
                    "TCP Noise read state is unusable after an incomplete record"
                )
            }
            Self::WriteStatePoisoned => {
                write!(
                    f,
                    "TCP Noise write state is unusable after an incomplete write"
                )
            }
            Self::LengthOverflow => write!(f, "encrypted TCP frame length overflow"),
        }
    }
}

impl std::error::Error for EncryptedFramedTransportError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::Io(error) | Self::TlsHandshake(error) => Some(error),
            Self::TlsExporter(error) => Some(error),
            Self::NoiseHandshake(error) | Self::NoiseRecord(error) => Some(error),
            Self::SystemClock(error) => Some(error),
            Self::Codec(error) => Some(error),
            _ => None,
        }
    }
}

#[cfg(test)]
fn test_tls_configs() -> &'static (TcpClientTlsConfig, TcpServerTlsConfig) {
    static CONFIGS: std::sync::OnceLock<(TcpClientTlsConfig, TcpServerTlsConfig)> =
        std::sync::OnceLock::new();
    CONFIGS.get_or_init(|| {
        let rcgen::CertifiedKey { cert, signing_key } =
            rcgen::generate_simple_self_signed(vec!["mptunnel.test".to_string()])
                .expect("generate test TLS identity");
        let certificate = CertificateDer::from(cert);
        let private_key =
            rustls::pki_types::PrivatePkcs8KeyDer::from(signing_key.serialize_der()).into();
        let client = TcpClientTlsConfig::new("mptunnel.test", certificate.clone())
            .expect("build test TLS client config");
        let server = TcpServerTlsConfig::new(vec![certificate], private_key)
            .expect("build test TLS server config");
        (client, server)
    })
}

#[cfg(test)]
pub(crate) fn test_client_tls_config() -> TcpClientTlsConfig {
    test_tls_configs().0.clone()
}

#[cfg(test)]
pub(crate) fn test_client_tls_config_for_server_name(server_name: &str) -> TcpClientTlsConfig {
    TcpClientTlsConfig::new(server_name, test_tls_configs().0.pinned_leaf.clone())
        .expect("build named test TLS client config")
}

#[cfg(test)]
pub(crate) fn test_client_tls_config_for_pinned_leaf(
    pinned_leaf: CertificateDer<'static>,
) -> TcpClientTlsConfig {
    TcpClientTlsConfig::new("mptunnel.test", pinned_leaf)
        .expect("build pinned test TLS client config")
}

#[cfg(test)]
pub(crate) fn test_client_tls_config_with_transport_secret(
    transport_secret: [u8; 32],
) -> TcpClientTlsConfig {
    test_tls_configs()
        .0
        .clone()
        .with_shared_transport_secret(SharedTransportSecret::new(transport_secret))
}

#[cfg(test)]
pub(crate) fn test_server_tls_config() -> TcpServerTlsConfig {
    test_tls_configs().1.clone()
}

#[cfg(test)]
pub(crate) fn test_server_tls_config_with_transport_secret(
    transport_secret: [u8; 32],
) -> TcpServerTlsConfig {
    test_tls_configs().1.clone().with_shared_transport_secret(
        SharedTransportSecret::new(transport_secret),
        Duration::from_secs(300),
        128,
    )
}

#[cfg(test)]
#[path = "tests_encrypted.rs"]
mod tests;
