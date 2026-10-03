use crate::ingress::http_connect::HttpConnectError;
use crate::ingress::socks5::Socks5Error;
use crate::mux::datagram::DatagramError;
use crate::mux::stream::StreamError;
use crate::outbound;
use crate::platform;
use crate::protocol::auth::AuthError;
use crate::protocol::path_capacity::PathCapacityReceiveError;
use crate::protocol::{CloseReason, ResetReason};
use crate::transport::PathSpecParseError;
use crate::transport::encrypted::EncryptedFramedTransportError;
use crate::transport::quic::QuicCarrierError;
use crate::transport::tcp::TcpTransportError;
use crate::transport::udp::UdpTransportError;

#[derive(Debug)]
pub enum RuntimeError {
    Io(std::io::Error),
    /// One immutable target-establishment failure shared by admitted UDP waiters.
    SharedDatagramTargetOpen(std::sync::Arc<RuntimeError>),
    Tcp(TcpTransportError),
    Udp(UdpTransportError),
    Encrypted(EncryptedFramedTransportError),
    QuicCarrier(QuicCarrierError),
    /// Transport failure from the repair companion of an accepted attachment.
    /// Its request-local failures permit attachment migration; the underlying
    /// source still determines whether the physical connection also failed.
    QuicRepairAttachment(QuicCarrierError),
    Auth(AuthError),
    Random(getrandom::Error),
    Socks5(Socks5Error),
    HttpConnect(HttpConnectError),
    Outbound(outbound::OutboundError),
    OutboundConnect(outbound::OutboundConnectError),
    Stream(StreamError),
    Datagram(DatagramError),
    PathSpec(PathSpecParseError),
    TunDevice(std::io::Error),
    TaskJoin(tokio::task::JoinError),
    NoTcpPath,
    NoDatagramPath,
    NoSchedulableReliablePath,
    NoSchedulableTcpPath,
    NoSchedulableUdpPath,
    PathIdOverflow,
    ExactIdentityExhausted,
    PathOpenTimedOut,
    PathHeartbeatTimeout,
    DatagramResponseTimedOut,
    DatagramAdmissionRefused(&'static str),
    SenderServiceBlocked,
    ReliablePathSessionClosed,
    ReliablePathAttachmentRefused,
    ReliablePathRetired,
    SessionRetentionTimeout,
    ProductIdleTimeout,
    ProductPolicy(String),
    GatewayStatePoisoned,
    GatewayUnavailable(String),
    OutboundUnavailable(crate::product::OutboundId),
    DestinationDenied(String),
    RouteRejected,
    RouteDropped,
    RemoteReset(ResetReason),
    /// A carrier-local non-normal `PATH_CLOSE`. Unlike `SESSION_CLOSE`, this
    /// does not make the complete MPP SessionId terminal.
    RemotePathClosed(CloseReason),
    RemoteClosed(CloseReason),
    AuthenticationRejected(&'static str),
    CredentialAdmission(crate::product::CredentialAdmissionError),
    ProductAdmission(crate::product::ProductAdmissionError),
    Protocol(&'static str),
}

/// Carrier failures for which the product relay may preserve queued work and
/// seek another authenticated path.
pub(in crate::runtime) fn reliable_path_error_is_migratable(err: &RuntimeError) -> bool {
    if let RuntimeError::QuicCarrier(err) = err {
        return err.is_path_lifetime_failure();
    }
    matches!(
        err,
        RuntimeError::PathHeartbeatTimeout
            | RuntimeError::QuicRepairAttachment(_)
            | RuntimeError::PathOpenTimedOut
            | RuntimeError::ReliablePathSessionClosed
            | RuntimeError::ReliablePathRetired
            | RuntimeError::Tcp(_)
            | RuntimeError::Encrypted(_)
            | RuntimeError::RemotePathClosed(_)
            | RuntimeError::Protocol(_)
    )
}

impl From<std::io::Error> for RuntimeError {
    fn from(value: std::io::Error) -> Self {
        Self::Io(value)
    }
}

impl From<quinn::SendStreamObservationError> for RuntimeError {
    fn from(error: quinn::SendStreamObservationError) -> Self {
        use quinn::SendStreamObservationError;
        match error {
            // An observer reports the same lifetime as a direct native write.
            // Preserve that authority before generic source/target I/O policy.
            SendStreamObservationError::Stopped(code) => {
                QuicCarrierError::Write(quinn::WriteError::Stopped(code)).into()
            }
            SendStreamObservationError::ClosedStream => {
                QuicCarrierError::Write(quinn::WriteError::ClosedStream).into()
            }
            SendStreamObservationError::ConnectionLost(cause) => {
                QuicCarrierError::Connection(cause).into()
            }
            // Invalid observation does not prove a failed transport lifetime.
            error @ (SendStreamObservationError::NotEstablished
            | SendStreamObservationError::UnacceptedEnd { .. }) => {
                Self::Io(std::io::Error::other(error))
            }
        }
    }
}

impl From<crate::runtime::path::native_commitment::NativeCommitmentError> for RuntimeError {
    fn from(error: crate::runtime::path::native_commitment::NativeCommitmentError) -> Self {
        use crate::runtime::path::native_commitment::NativeCommitmentError;
        match error {
            NativeCommitmentError::Native(error) => error.into(),
            error @ NativeCommitmentError::InvalidNativeProgress => {
                Self::Io(std::io::Error::other(error))
            }
        }
    }
}

impl From<TcpTransportError> for RuntimeError {
    fn from(value: TcpTransportError) -> Self {
        Self::Tcp(value)
    }
}

impl From<UdpTransportError> for RuntimeError {
    fn from(value: UdpTransportError) -> Self {
        Self::Udp(value)
    }
}

impl From<EncryptedFramedTransportError> for RuntimeError {
    fn from(value: EncryptedFramedTransportError) -> Self {
        Self::Encrypted(value)
    }
}

impl From<QuicCarrierError> for RuntimeError {
    fn from(value: QuicCarrierError) -> Self {
        Self::QuicCarrier(value)
    }
}

impl From<AuthError> for RuntimeError {
    fn from(value: AuthError) -> Self {
        Self::Auth(value)
    }
}

impl From<Socks5Error> for RuntimeError {
    fn from(value: Socks5Error) -> Self {
        Self::Socks5(value)
    }
}

impl From<HttpConnectError> for RuntimeError {
    fn from(value: HttpConnectError) -> Self {
        Self::HttpConnect(value)
    }
}

impl From<outbound::OutboundError> for RuntimeError {
    fn from(value: outbound::OutboundError) -> Self {
        Self::Outbound(value)
    }
}

impl From<outbound::OutboundConnectError> for RuntimeError {
    fn from(value: outbound::OutboundConnectError) -> Self {
        Self::OutboundConnect(value)
    }
}

impl From<StreamError> for RuntimeError {
    fn from(value: StreamError) -> Self {
        Self::Stream(value)
    }
}

impl From<DatagramError> for RuntimeError {
    fn from(value: DatagramError) -> Self {
        Self::Datagram(value)
    }
}

impl From<PathSpecParseError> for RuntimeError {
    fn from(value: PathSpecParseError) -> Self {
        Self::PathSpec(value)
    }
}

impl From<PathCapacityReceiveError> for RuntimeError {
    fn from(value: PathCapacityReceiveError) -> Self {
        Self::Protocol(value.message())
    }
}

impl std::fmt::Display for RuntimeError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Io(err) => write!(f, "{err}"),
            Self::SharedDatagramTargetOpen(err) => write!(f, "{err}"),
            Self::Tcp(err) => write!(f, "{err}"),
            Self::Udp(err) => write!(f, "{err}"),
            Self::Encrypted(err) => write!(f, "{err}"),
            Self::QuicCarrier(err) => write!(f, "{err}"),
            Self::QuicRepairAttachment(err) => write!(f, "QUIC repair attachment: {err}"),
            Self::Auth(err) => write!(f, "{err}"),
            Self::Random(err) => write!(f, "random source failed: {err}"),
            Self::Socks5(err) => write!(f, "{err}"),
            Self::HttpConnect(err) => write!(f, "{err}"),
            Self::Outbound(err) => write!(f, "{err}"),
            Self::OutboundConnect(err) => write!(f, "{err}"),
            Self::Stream(err) => write!(f, "{err}"),
            Self::Datagram(err) => write!(f, "{err}"),
            Self::PathSpec(err) => write!(f, "{err}"),
            Self::TunDevice(err) => write!(
                f,
                "failed to create TUN device: {err}; {}",
                platform::tun_privilege_hint()
            ),
            Self::TaskJoin(err) => write!(f, "runtime task failed: {err}"),
            Self::NoTcpPath => write!(f, "runtime operation requires at least one TCP path"),
            Self::NoDatagramPath => {
                write!(
                    f,
                    "runtime operation requires at least one TCP or UDP path for datagram relay"
                )
            }
            Self::NoSchedulableReliablePath => {
                write!(
                    f,
                    "no configured mptunnel path is schedulable for this reliable flow"
                )
            }
            Self::NoSchedulableTcpPath => {
                write!(f, "no configured TCP path is schedulable for this flow")
            }
            Self::NoSchedulableUdpPath => {
                write!(
                    f,
                    "no configured UDP path is schedulable for this datagram flow"
                )
            }
            Self::PathIdOverflow => write!(f, "configured paths exceed protocol path ID space"),
            Self::ExactIdentityExhausted => {
                write!(f, "exact runtime identity space is permanently exhausted")
            }
            Self::PathOpenTimedOut => write!(f, "path stream open timed out"),
            Self::PathHeartbeatTimeout => write!(f, "TCP path heartbeat timed out"),
            Self::DatagramResponseTimedOut => write!(f, "datagram response timed out"),
            Self::DatagramAdmissionRefused(reason) => write!(f, "datagram not admitted: {reason}"),
            Self::SenderServiceBlocked => {
                write!(f, "sender service has no currently admissible path")
            }
            Self::ReliablePathSessionClosed => write!(f, "reliable path session closed"),
            Self::ReliablePathAttachmentRefused => {
                write!(f, "reliable path attachment refused")
            }
            Self::ReliablePathRetired => write!(f, "reliable path retired normally"),
            Self::SessionRetentionTimeout => {
                write!(
                    f,
                    "session retention timeout expired without an available path"
                )
            }
            Self::ProductIdleTimeout => {
                write!(f, "logical Product flow idle timeout expired")
            }
            Self::ProductPolicy(error) => write!(f, "product policy error: {error}"),
            Self::GatewayStatePoisoned => write!(f, "product balancer state lock is poisoned"),
            Self::GatewayUnavailable(error) => write!(f, "product balancer unavailable: {error}"),
            Self::OutboundUnavailable(outbound) => {
                write!(
                    f,
                    "outbound {} has no authenticated carrier",
                    outbound.as_str()
                )
            }
            Self::DestinationDenied(error) => write!(f, "destination denied: {error}"),
            Self::RouteRejected => write!(f, "destination rejected by routing policy"),
            Self::RouteDropped => write!(f, "destination silently dropped by routing policy"),
            Self::RemoteReset(reason) => write!(f, "remote reset stream: {reason:?}"),
            Self::RemotePathClosed(reason) => write!(f, "remote closed carrier path: {reason:?}"),
            Self::RemoteClosed(reason) => write!(f, "remote closed session: {reason:?}"),
            Self::AuthenticationRejected(message) => {
                write!(f, "authentication rejected: {message}")
            }
            Self::CredentialAdmission(error) => {
                write!(f, "credential admission rejected: {error}")
            }
            Self::ProductAdmission(error) => {
                write!(f, "flow resource admission rejected: {error}")
            }
            Self::Protocol(message) => write!(f, "protocol error: {message}"),
        }
    }
}

impl std::error::Error for RuntimeError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::Io(err) => Some(err),
            Self::SharedDatagramTargetOpen(err) => Some(err.as_ref()),
            Self::Tcp(err) => Some(err),
            Self::Udp(err) => Some(err),
            Self::Encrypted(err) => Some(err),
            Self::QuicCarrier(err) => Some(err),
            Self::QuicRepairAttachment(err) => Some(err),
            Self::Auth(err) => Some(err),
            Self::Random(_) => None,
            Self::Socks5(err) => Some(err),
            Self::HttpConnect(err) => Some(err),
            Self::Outbound(err) => Some(err),
            Self::OutboundConnect(err) => Some(err),
            Self::Stream(err) => Some(err),
            Self::Datagram(err) => Some(err),
            Self::PathSpec(err) => Some(err),
            Self::TunDevice(err) => Some(err),
            Self::TaskJoin(err) => Some(err),
            Self::NoTcpPath
            | Self::NoDatagramPath
            | Self::NoSchedulableReliablePath
            | Self::NoSchedulableTcpPath
            | Self::NoSchedulableUdpPath
            | Self::PathIdOverflow
            | Self::ExactIdentityExhausted
            | Self::PathOpenTimedOut
            | Self::PathHeartbeatTimeout
            | Self::DatagramResponseTimedOut
            | Self::DatagramAdmissionRefused(_)
            | Self::SenderServiceBlocked
            | Self::ReliablePathSessionClosed
            | Self::ReliablePathAttachmentRefused
            | Self::ReliablePathRetired
            | Self::SessionRetentionTimeout
            | Self::ProductIdleTimeout
            | Self::ProductPolicy(_)
            | Self::GatewayStatePoisoned
            | Self::GatewayUnavailable(_)
            | Self::OutboundUnavailable(_)
            | Self::DestinationDenied(_)
            | Self::RouteRejected
            | Self::RouteDropped
            | Self::RemoteReset(_)
            | Self::RemotePathClosed(_)
            | Self::RemoteClosed(_)
            | Self::AuthenticationRejected(_)
            | Self::CredentialAdmission(_)
            | Self::ProductAdmission(_)
            | Self::Protocol(_) => None,
        }
    }
}

#[cfg(test)]
#[path = "tests_error.rs"]
mod tests;
