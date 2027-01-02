use std::collections::HashMap;

use reqwest::header::{HeaderMap, HeaderName, HeaderValue};
use rmcp::transport::streamable_http_client::StreamableHttpClientTransportConfig;
use rmcp::transport::StreamableHttpClientTransport;
use tokio::time::timeout;

use cairn_core::config::mcp_servers::McpServerConfig;
use cairn_core::security::mcp_oauth as oauth;
use cairn_core::security::mcp_oauth::store::Rejection;
use cairn_core::security::{broker, BrokeredSecret};

use super::connect::NeedsAuthListener;
use super::handshake::{connect_with_discover_probe, Conn, MCP_TIMEOUT};
use crate::legacy_sse::LegacySseTransport;

#[derive(Debug, PartialEq, Eq)]
pub(super) enum RemoteWire {
    LegacySse,
    StreamableHttp,
}

impl RemoteWire {
    pub(super) fn for_transport(transport: &str) -> Self {
        if transport == "sse" {
            Self::LegacySse
        } else {
            Self::StreamableHttp
        }
    }
}

pub(super) async fn connect_remote(
    server: &str,
    config: &McpServerConfig,
    needs_auth: &NeedsAuthListener,
) -> Result<Conn, String> {
    let transport = config.transport.as_str();
    let url = remote_url(server, config, transport)?;
    let mut may_refresh = true;
    loop {
        let (headers, bearer) = resolve_headers(server, config, url).await?;
        let client = build_http_client(server, &headers)?;
        let connected = match RemoteWire::for_transport(transport) {
            RemoteWire::LegacySse => {
                connect_with_discover_probe(server, |_| {
                    connect_legacy_sse(server, client.clone(), url)
                })
                .await
            }
            RemoteWire::StreamableHttp => {
                connect_with_discover_probe(server, |_| {
                    let client = client.clone();
                    async move {
                        Ok(StreamableHttpClientTransport::with_client(
                            client,
                            StreamableHttpClientTransportConfig::with_uri(url.to_string()),
                        ))
                    }
                })
                .await
            }
        };
        let failure = match connected {
            Ok(conn) => return Ok(conn),
            Err(failure) if failure.unauthorized => failure,
            Err(failure) => return Err(failure.message),
        };
        let presented = bearer.as_ref().map(BrokeredSecret::expose);
        match oauth::store::reject(server, presented, may_refresh).await {
            Rejection::Retry if may_refresh => may_refresh = false,
            Rejection::NeedsAuth => {
                needs_auth(server);
                return Err(format!(
                    "{}. The server refused its stored authorization and it could not be \
                     renewed; authorize it again in Settings → MCP Servers",
                    failure.message
                ));
            }
            Rejection::Unavailable(error) => return Err(format!("{}: {error}", failure.message)),
            Rejection::Retry | Rejection::Unchanged => return Err(failure.message),
        }
    }
}

async fn connect_legacy_sse(
    server: &str,
    client: reqwest::Client,
    url: &str,
) -> Result<LegacySseTransport, String> {
    timeout(MCP_TIMEOUT, LegacySseTransport::connect(client, url))
        .await
        .map_err(|_| format!("Timed out connecting to MCP server '{server}'"))?
        .map_err(|e| format!("Failed to connect to MCP server '{server}' over deprecated SSE: {e}"))
}

fn remote_url<'a>(
    server: &str,
    config: &'a McpServerConfig,
    transport: &str,
) -> Result<&'a str, String> {
    config
        .url
        .as_deref()
        .filter(|u| !u.is_empty())
        .ok_or_else(|| format!("MCP server '{server}' ({transport}) is missing a `url`"))
}

pub(super) async fn resolve_headers(
    server: &str,
    config: &McpServerConfig,
    url: &str,
) -> Result<(HashMap<String, String>, Option<BrokeredSecret>), String> {
    let mut headers = config.headers.clone();
    let bearer = broker::mcp_oauth_token(server, url, "mcp bearer attachment").await?;
    if let Some(token) = &bearer {
        attach_bearer(&mut headers, token.expose());
    }
    Ok((headers, bearer))
}

fn attach_bearer(headers: &mut HashMap<String, String>, token: &str) {
    headers.insert("Authorization".to_string(), format!("Bearer {token}"));
}

pub(super) fn build_http_client(
    server: &str,
    headers: &HashMap<String, String>,
) -> Result<reqwest::Client, String> {
    let mut header_map = HeaderMap::new();
    for (key, value) in headers {
        let name = HeaderName::from_bytes(key.as_bytes()).map_err(|e| {
            format!("MCP server '{server}' has an invalid header name '{key}': {e}")
        })?;
        let value = HeaderValue::from_str(value).map_err(|e| {
            format!("MCP server '{server}' has an invalid value for header '{key}': {e}")
        })?;
        header_map.insert(name, value);
    }
    reqwest::Client::builder()
        .default_headers(header_map)
        .build()
        .map_err(|e| format!("Failed to build HTTP client for MCP server '{server}': {e}"))
}
