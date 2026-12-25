use std::time::Duration;

use reqwest::header::{HeaderMap, HeaderName, HeaderValue};
use serde_json::{json, Value};

use super::wire::{DecisionsResponse, WireQuestion};
use crate::withdrawal::{self, SendError, Withdrawal};
use crate::{upstream_error_detail, CompletionError};

#[derive(Clone)]
pub struct DecisionsEndpoint {
    pub provider_name: String,
    pub backend_key: String,
    pub url: String,
    pub headers: Vec<(String, String)>,
    pub context_limits: Option<String>,
    pub connect_timeout: Option<Duration>,
    pub extras: serde_json::Map<String, Value>,
    pub withdrawal: Option<Withdrawal>,
}

impl std::fmt::Debug for DecisionsEndpoint {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("DecisionsEndpoint")
            .field("provider_name", &self.provider_name)
            .field("backend_key", &self.backend_key)
            .field("url", &self.url)
            .field(
                "headers",
                &self
                    .headers
                    .iter()
                    .map(|(name, _)| format!("{name}: <redacted>"))
                    .collect::<Vec<_>>(),
            )
            .field("context_limits", &self.context_limits)
            .field("connect_timeout", &self.connect_timeout)
            .field("extras", &self.extras)
            .field("withdrawal", &self.withdrawal)
            .finish()
    }
}

impl DecisionsEndpoint {
    pub fn sibling(&self, path: &str) -> DecisionsEndpoint {
        let base = self
            .url
            .trim_end_matches('/')
            .rsplit_once('/')
            .map_or(self.url.as_str(), |(base, _)| base);
        DecisionsEndpoint {
            url: format!("{base}/{}", path.trim_start_matches('/')),
            extras: serde_json::Map::new(),
            ..self.clone()
        }
    }

    fn header_map(&self) -> Result<HeaderMap, String> {
        let mut map = HeaderMap::new();
        for (name, value) in &self.headers {
            let name = HeaderName::from_bytes(name.as_bytes())
                .map_err(|error| format!("invalid {} header name: {error}", self.provider_name))?;
            let value = HeaderValue::from_str(value)
                .map_err(|error| format!("invalid {} header value: {error}", self.provider_name))?;
            map.insert(name, value);
        }
        Ok(map)
    }
}

pub fn build_body(model: &str, input: &str, questions: &[WireQuestion]) -> Value {
    json!({
        "model": model,
        "input": input,
        "questions": questions,
    })
}

pub fn post_decisions(
    endpoint: &DecisionsEndpoint,
    body: Value,
    timeout: Duration,
) -> Result<DecisionsResponse, CompletionError> {
    read(&post_whole(endpoint, &body, timeout)?.into_body(endpoint)?)
}

pub(crate) struct WholeReply {
    pub status: reqwest::StatusCode,
    pub text: String,
}

impl WholeReply {
    pub(crate) fn into_body(self, endpoint: &DecisionsEndpoint) -> Result<String, CompletionError> {
        self.into_body_for(endpoint, "decision")
    }

    pub(crate) fn into_body_for(
        self,
        endpoint: &DecisionsEndpoint,
        what: &str,
    ) -> Result<String, CompletionError> {
        if self.status.is_success() {
            return Ok(self.text);
        }
        Err(CompletionError::Upstream(format!(
            "{} {what} returned HTTP {}: {}",
            endpoint.provider_name,
            self.status.as_u16(),
            upstream_error_detail(&self.text)
        )))
    }
}

pub(crate) fn post_whole(
    endpoint: &DecisionsEndpoint,
    body: &Value,
    timeout: Duration,
) -> Result<WholeReply, CompletionError> {
    send_whole(endpoint, timeout, |client| {
        client.post(&endpoint.url).json(body)
    })
}

pub(crate) fn get_whole(
    endpoint: &DecisionsEndpoint,
    timeout: Duration,
) -> Result<WholeReply, CompletionError> {
    send_whole(endpoint, timeout, |client| client.get(&endpoint.url))
}

fn send_whole(
    endpoint: &DecisionsEndpoint,
    timeout: Duration,
    request: impl FnOnce(&reqwest::Client) -> reqwest::RequestBuilder,
) -> Result<WholeReply, CompletionError> {
    let mut client = cairn_tls::client_builder().timeout(timeout);
    if let Some(connect) = endpoint.connect_timeout {
        client = client.connect_timeout(connect);
    }
    let client = client
        .build()
        .map_err(|error| CompletionError::Upstream(error.to_string()))?;
    let request = request(&client).headers(
        endpoint
            .header_map()
            .map_err(CompletionError::InvalidRequest)?,
    );
    let withdrawal = endpoint.withdrawal.as_ref();
    let response = withdrawal::send(request, withdrawal).map_err(|error| match error {
        SendError::Withdrawn => CompletionError::withdrawn(&endpoint.provider_name),
        SendError::Request(error) if endpoint.connect_timeout.is_some() && error.is_connect() => {
            CompletionError::Unreachable(format!(
                "{} could not be reached: {error}",
                endpoint.provider_name
            ))
        }
        SendError::Request(error) if error.is_timeout() => CompletionError::Timeout,
        SendError::Request(error) => CompletionError::Upstream(format!(
            "{} decision request failed: {error}",
            endpoint.provider_name
        )),
    })?;
    let status = response.status();
    let text = response.text().map_err(|error| match error.kind() {
        std::io::ErrorKind::TimedOut => CompletionError::Timeout,
        std::io::ErrorKind::ConnectionAborted
            if withdrawal.is_some_and(Withdrawal::is_withdrawn) =>
        {
            CompletionError::withdrawn(&endpoint.provider_name)
        }
        _ => CompletionError::InvalidResponse(error.to_string()),
    })?;
    Ok(WholeReply { status, text })
}

pub fn read(text: &str) -> Result<DecisionsResponse, CompletionError> {
    serde_json::from_str(text).map_err(|error| {
        CompletionError::InvalidResponse(format!("unreadable decision reply: {error}: {text}"))
    })
}
