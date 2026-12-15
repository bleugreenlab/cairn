//! Deprecated MCP HTTP+SSE client transport retained for the compatibility offramp.
//!
//! This is intentionally isolated from streamable HTTP. Legacy SSE opens a GET
//! event stream, learns a separate POST endpoint from the `endpoint` event, and
//! sends JSON-RPC messages to that endpoint.

use std::future::Future;
use std::pin::Pin;

use futures_util::{Stream, StreamExt};
use reqwest::header::ACCEPT;
use rmcp::model::ServerJsonRpcMessage;
use rmcp::service::TxJsonRpcMessage;
use rmcp::transport::Transport;
use rmcp::RoleClient;
use sse_stream::{Sse, SseStream};
use thiserror::Error;

#[derive(Debug, Error)]
pub enum LegacySseError {
    #[error("HTTP request failed: {0}")]
    Http(#[from] reqwest::Error),
    #[error("SSE stream failed: {0}")]
    Stream(#[from] sse_stream::Error),
    #[error("SSE stream ended before advertising a message endpoint")]
    MissingEndpoint,
    #[error("invalid SSE message endpoint '{endpoint}': {reason}")]
    InvalidEndpoint { endpoint: String, reason: String },
    #[error("invalid JSON-RPC message from SSE server: {0}")]
    Json(#[from] serde_json::Error),
}

type EventStream = Pin<Box<dyn Stream<Item = Result<Sse, sse_stream::Error>> + Send>>;

pub struct LegacySseTransport {
    client: reqwest::Client,
    message_endpoint: reqwest::Url,
    events: EventStream,
}

impl LegacySseTransport {
    pub async fn connect(client: reqwest::Client, uri: &str) -> Result<Self, LegacySseError> {
        let response = client
            .get(uri)
            .header(ACCEPT, "text/event-stream")
            .send()
            .await?
            .error_for_status()?;
        let base = response.url().clone();
        let mut events: EventStream =
            Box::pin(SseStream::from_bytes_stream(response.bytes_stream()));
        let endpoint = loop {
            let event = events
                .next()
                .await
                .ok_or(LegacySseError::MissingEndpoint)??;
            if event.event.as_deref() == Some("endpoint") {
                break event.data.unwrap_or_default();
            }
        };
        let message_endpoint = resolve_endpoint(&base, &endpoint)?;
        Ok(Self {
            client,
            message_endpoint,
            events,
        })
    }
}

fn resolve_endpoint(base: &reqwest::Url, endpoint: &str) -> Result<reqwest::Url, LegacySseError> {
    if endpoint.starts_with('?') {
        let mut resolved = base.clone();
        resolved.set_query(Some(endpoint.trim_start_matches('?')));
        return Ok(resolved);
    }
    base.join(endpoint)
        .map_err(|source| LegacySseError::InvalidEndpoint {
            endpoint: endpoint.to_string(),
            reason: source.to_string(),
        })
}

impl Transport<RoleClient> for LegacySseTransport {
    type Error = LegacySseError;

    fn send(
        &mut self,
        item: TxJsonRpcMessage<RoleClient>,
    ) -> impl Future<Output = Result<(), Self::Error>> + Send + 'static {
        let client = self.client.clone();
        let endpoint = self.message_endpoint.clone();
        async move {
            client
                .post(endpoint)
                .json(&item)
                .send()
                .await?
                .error_for_status()?;
            Ok(())
        }
    }

    async fn receive(&mut self) -> Option<ServerJsonRpcMessage> {
        loop {
            let event = self.events.next().await?;
            match event {
                Ok(event) if event.event.as_deref().is_none_or(|kind| kind == "message") => {
                    let Some(data) = event.data else { continue };
                    match serde_json::from_str(&data) {
                        Ok(message) => return Some(message),
                        Err(error) => {
                            log::warn!("ignoring malformed legacy MCP SSE message: {error}")
                        }
                    }
                }
                Ok(_) => continue,
                Err(error) => {
                    log::warn!("legacy MCP SSE stream ended with an error: {error}");
                    return None;
                }
            }
        }
    }

    async fn close(&mut self) -> Result<(), Self::Error> {
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn resolves_all_legacy_endpoint_forms() {
        let base = reqwest::Url::parse("https://example.test/sse").unwrap();
        assert_eq!(
            resolve_endpoint(&base, "?sessionId=x").unwrap().as_str(),
            "https://example.test/sse?sessionId=x"
        );
        assert_eq!(
            resolve_endpoint(&base, "messages?sessionId=x")
                .unwrap()
                .as_str(),
            "https://example.test/messages?sessionId=x"
        );
        assert_eq!(
            resolve_endpoint(&base, "/messages?sessionId=x")
                .unwrap()
                .as_str(),
            "https://example.test/messages?sessionId=x"
        );
        assert_eq!(
            resolve_endpoint(&base, "https://other.test/messages")
                .unwrap()
                .as_str(),
            "https://other.test/messages"
        );
    }
}
