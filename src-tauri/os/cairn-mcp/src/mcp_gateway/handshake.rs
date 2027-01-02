use std::time::Duration;

use rmcp::handler::client::progress::ProgressDispatcher;
use rmcp::model::{ProgressNotificationParam, ProtocolVersion};
use rmcp::service::{
    ClientInitializeError, ClientLifecycleMode, ClientServiceExt, NotificationContext,
    RunningService, ServiceError,
};
use rmcp::transport::streamable_http_client::AuthRequiredError;
use rmcp::transport::IntoTransport;
use rmcp::ClientHandler;
use rmcp::RoleClient;
use tokio::time::timeout;

use cairn_core::internal::gateway::DEFAULT_MCP_TIMEOUT;

pub(super) const MCP_TIMEOUT: Duration = DEFAULT_MCP_TIMEOUT;

pub(super) type Conn = RunningService<RoleClient, GatewayClient>;

#[derive(Clone, Debug, Default)]
pub(super) struct GatewayClient {
    pub(super) progress: ProgressDispatcher,
}

impl ClientHandler for GatewayClient {
    async fn on_progress(
        &self,
        params: ProgressNotificationParam,
        _context: NotificationContext<RoleClient>,
    ) {
        self.progress.handle_notification(params).await;
    }
}

fn is_unauthorized(error: &(dyn std::error::Error + 'static)) -> bool {
    let mut source = Some(error);
    while let Some(current) = source {
        if current.is::<AuthRequiredError>() {
            return true;
        }
        source = current.source();
    }
    false
}

fn handshake_unauthorized(error: &HandshakeError) -> bool {
    let HandshakeError::Initialize(error) = error else {
        return false;
    };
    initialize_unauthorized(error)
}

fn initialize_unauthorized(error: &ClientInitializeError) -> bool {
    match error {
        ClientInitializeError::TransportError { error, .. } => {
            is_unauthorized(error.error.as_ref())
        }
        ClientInitializeError::LegacyFallbackFailed { fallback, .. } => {
            initialize_unauthorized(fallback)
        }
        _ => false,
    }
}

pub(super) fn request_unauthorized(error: &ServiceError) -> bool {
    matches!(error, ServiceError::TransportSend(error) if is_unauthorized(error.error.as_ref()))
}

pub(super) fn preferred_versions() -> Vec<ProtocolVersion> {
    ProtocolVersion::KNOWN_VERSIONS
        .iter()
        .rev()
        .cloned()
        .collect()
}

fn auto_lifecycle() -> ClientLifecycleMode {
    ClientLifecycleMode::Auto {
        preferred_versions: preferred_versions(),
        // WHY: matches what `ClientConfig::default()` sends on the `Initialize` retry, so both
        // legacy paths look alike on the wire.
        legacy_version: Some(ProtocolVersion::V_2025_11_25),
    }
}

pub(super) fn discover_lifecycle_unavailable(error: &HandshakeError) -> bool {
    let HandshakeError::Initialize(error) = error else {
        return false;
    };
    match error.as_ref() {
        ClientInitializeError::JsonRpcError(_)
        | ClientInitializeError::NoCompatibleProtocolVersion { .. }
        | ClientInitializeError::ExpectedInitResult(_)
        | ClientInitializeError::ExpectedInitResponse(_) => true,
        ClientInitializeError::ConnectionClosed(context) => context == "discover response",
        ClientInitializeError::LegacyFallbackFailed { .. } => false,
        _ => false,
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum ConnectAttempt {
    Probe,
    LegacyRetry,
}

impl ConnectAttempt {
    pub(super) fn stdio_verb(self) -> &'static str {
        match self {
            Self::Probe => "spawn",
            Self::LegacyRetry => "respawn",
        }
    }
}

pub(super) async fn connect_with_discover_probe<T, E, A, F, Fut>(
    server: &str,
    make_transport: F,
) -> Result<Conn, ConnectFailure>
where
    F: Fn(ConnectAttempt) -> Fut,
    Fut: std::future::Future<Output = Result<T, String>>,
    T: IntoTransport<RoleClient, E, A>,
    E: std::error::Error + Send + Sync + 'static,
{
    let transport = make_transport(ConnectAttempt::Probe).await?;
    let probe_error = match serve(transport, auto_lifecycle()).await {
        Ok(conn) => return Ok(conn),
        Err(error) if discover_lifecycle_unavailable(&error) => error,
        Err(error) => return Err(ConnectFailure::handshake(server, &error)),
    };

    let transport = make_transport(ConnectAttempt::LegacyRetry)
        .await
        .map_err(|error| with_probe_cause(error, &probe_error))?;
    serve(transport, ClientLifecycleMode::Initialize)
        .await
        .map_err(|legacy_error| ConnectFailure {
            message: with_probe_cause(
                describe_handshake_error(server, &legacy_error),
                &probe_error,
            ),
            unauthorized: handshake_unauthorized(&legacy_error),
        })
}

fn with_probe_cause(error: impl std::fmt::Display, probe_error: impl std::fmt::Display) -> String {
    format!("{error} (its `server/discover` probe failed first: {probe_error})")
}

pub(super) struct ConnectFailure {
    pub(super) message: String,
    pub(super) unauthorized: bool,
}

impl ConnectFailure {
    fn handshake(server: &str, error: &HandshakeError) -> Self {
        Self {
            message: describe_handshake_error(server, error),
            unauthorized: handshake_unauthorized(error),
        }
    }
}

impl From<String> for ConnectFailure {
    fn from(message: String) -> Self {
        Self {
            message,
            unauthorized: false,
        }
    }
}

impl From<ConnectFailure> for String {
    fn from(failure: ConnectFailure) -> Self {
        failure.message
    }
}

#[derive(Debug, thiserror::Error)]
pub(super) enum HandshakeError {
    #[error("handshake timed out")]
    Timeout,
    #[error(transparent)]
    Initialize(Box<ClientInitializeError>),
}

async fn serve<T, E, A>(
    transport: T,
    lifecycle: ClientLifecycleMode,
) -> Result<Conn, HandshakeError>
where
    T: IntoTransport<RoleClient, E, A>,
    E: std::error::Error + Send + Sync + 'static,
{
    timeout(
        MCP_TIMEOUT,
        GatewayClient::default().serve_with_lifecycle(transport, lifecycle),
    )
    .await
    .map_err(|_| HandshakeError::Timeout)?
    .map_err(|error| HandshakeError::Initialize(Box::new(error)))
}

fn describe_handshake_error(server: &str, error: &HandshakeError) -> String {
    match error {
        HandshakeError::Timeout => format!("Timed out connecting to MCP server '{server}'"),
        HandshakeError::Initialize(error) => match error.auth_challenge() {
            Some(challenge) => {
                format!("MCP server '{server}' requires authorization ({challenge})")
            }
            None => match error.as_ref() {
                ClientInitializeError::LegacyFallbackFailed { discover, fallback } => {
                    with_probe_cause(
                        format!("Failed to connect to MCP server '{server}': {fallback}"),
                        discover,
                    )
                }
                _ => format!("Failed to connect to MCP server '{server}': {error}"),
            },
        },
    }
}
