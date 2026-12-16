//! The Decisions transport: the request body and its one POST.

use std::time::Duration;

use reqwest::header::{HeaderMap, HeaderName, HeaderValue};
use serde_json::{json, Value};

use super::wire::{DecisionsResponse, WireQuestion};
use crate::withdrawal::{self, SendError, Withdrawal};
use crate::{upstream_error_detail, CompletionError};

/// Where a decision deployment lives and how it authenticates, whichever of
/// the two decision wires it speaks (this one, or [`crate::systemone`]): both
/// are one whole JSON POST to one URL.
#[derive(Clone)]
pub struct DecisionsEndpoint {
    /// What to call this provider in an error a user will read.
    pub provider_name: String,
    /// The backend key usage is attributed to.
    pub backend_key: String,
    /// The full URL a decision is posted to.
    pub url: String,
    pub headers: Vec<(String, String)>,
    /// This deployment's context limits, as a sentence a request that
    /// exceeds them is told (what they are, and what lifts them). `None`
    /// when the provider documents none.
    pub context_limits: Option<String>,
    /// Fields every request body sent here carries beside the wire's own
    /// (OpenRouter's `provider` routing object), merged by
    /// [`crate::merge_extras`].
    pub extras: serde_json::Map<String, Value>,
    /// Set when Cairn can withdraw what serves this endpoint (one of its own
    /// deployments, or one playground call to it): a withdrawn call is cut
    /// off and its connection closed.
    pub withdrawal: Option<Withdrawal>,
}

/// Header values carry bearer keys; only their names are printed.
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
            .field("extras", &self.extras)
            .field("withdrawal", &self.withdrawal)
            .finish()
    }
}

impl DecisionsEndpoint {
    /// The same deployment at a sibling route of its decision URL: the last
    /// path segment of `url` replaced by `path`, so `.../v1/systemone` gives
    /// `.../v1/segments` for `"segments"`. Bodies sent there are not
    /// decisions, so the decision `extras` are not carried.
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

/// Build a Decisions request body. `input` is asked every question.
pub fn build_body(model: &str, input: &str, questions: &[WireQuestion]) -> Value {
    json!({
        "model": model,
        "input": input,
        "questions": questions,
    })
}

/// Post one decision request and read its reply.
pub fn post_decisions(
    endpoint: &DecisionsEndpoint,
    body: Value,
    timeout: Duration,
) -> Result<DecisionsResponse, CompletionError> {
    read(&post_whole(endpoint, &body, timeout)?.into_body(endpoint)?)
}

/// What one decision POST got back, whatever its HTTP status, so a wire can
/// read a failure's body before it becomes an error.
pub(crate) struct WholeReply {
    pub status: reqwest::StatusCode,
    pub text: String,
}

impl WholeReply {
    /// The reply body on success; otherwise the provider's own sentence, as
    /// an upstream error.
    pub(crate) fn into_body(self, endpoint: &DecisionsEndpoint) -> Result<String, CompletionError> {
        self.into_body_for(endpoint, "decision")
    }

    /// [`Self::into_body`] for a request that is not a decision, `what`
    /// naming it in the error (`segment build`, `adapter listing`).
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

/// One decision POST, either wire's. Only a request that never got a reply
/// is an error here; an HTTP failure comes back as its status and body. It is
/// sent through [`withdrawal::send`], so the endpoint's withdrawal cuts it
/// off, connection and all, whether or not its reply has begun.
pub(crate) fn post_whole(
    endpoint: &DecisionsEndpoint,
    body: &Value,
    timeout: Duration,
) -> Result<WholeReply, CompletionError> {
    send_whole(endpoint, timeout, |client| {
        client.post(&endpoint.url).json(body)
    })
}

/// One GET to `endpoint.url`, with the same headers and withdrawal as
/// [`post_whole`]: a management read beside the decision route.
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
    let client = cairn_tls::client_builder()
        .timeout(timeout)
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

/// Decode a Decisions reply body.
pub fn read(text: &str) -> Result<DecisionsResponse, CompletionError> {
    serde_json::from_str(text).map_err(|error| {
        CompletionError::InvalidResponse(format!("unreadable decision reply: {error}: {text}"))
    })
}
