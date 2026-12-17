pub mod gateway;
pub mod openai;

#[cfg(test)]
mod tests;

use std::time::Duration;

use reqwest::header::{HeaderMap, HeaderName, HeaderValue};
use serde_json::Value;

use crate::withdrawal::{self, SendError, Withdrawal};
use crate::{upstream_error_detail, CompletionError};

fn redacted(headers: &[(String, String)]) -> Vec<String> {
    headers
        .iter()
        .map(|(name, _)| format!("{name}: <redacted>"))
        .collect()
}

fn header_map(provider_name: &str, headers: &[(String, String)]) -> Result<HeaderMap, String> {
    let mut map = HeaderMap::new();
    for (name, value) in headers {
        let name = HeaderName::from_bytes(name.as_bytes())
            .map_err(|error| format!("invalid {provider_name} header name: {error}"))?;
        let value = HeaderValue::from_str(value)
            .map_err(|error| format!("invalid {provider_name} header value: {error}"))?;
        map.insert(name, value);
    }
    Ok(map)
}

fn client() -> Result<&'static reqwest::Client, CompletionError> {
    static CLIENT: std::sync::OnceLock<reqwest::Client> = std::sync::OnceLock::new();
    if let Some(client) = CLIENT.get() {
        return Ok(client);
    }
    let built = cairn_tls::client_builder()
        .build()
        .map_err(|error| CompletionError::Upstream(error.to_string()))?;
    Ok(CLIENT.get_or_init(|| built))
}

#[allow(clippy::too_many_arguments)]
fn post(
    provider_name: &str,
    what: &str,
    url: &str,
    headers: &[(String, String)],
    body: &Value,
    timeout: Duration,
    hint: fn(u16) -> Option<&'static str>,
    withdrawal: Option<&Withdrawal>,
) -> Result<String, CompletionError> {
    let request = client()?
        .post(url)
        .timeout(timeout)
        .headers(header_map(provider_name, headers).map_err(CompletionError::InvalidRequest)?)
        .json(body);
    let response = withdrawal::send(request, withdrawal).map_err(|error| match error {
        SendError::Withdrawn => CompletionError::withdrawn(provider_name),
        SendError::Request(error) if error.is_timeout() => CompletionError::Timeout,
        SendError::Request(error) => {
            CompletionError::Unreachable(format!("{provider_name} {what} request failed: {error}"))
        }
    })?;
    let status = response.status();
    let wait = crate::retry_after(response.headers());
    let text = response.text().map_err(|error| match error.kind() {
        std::io::ErrorKind::TimedOut => CompletionError::Timeout,
        std::io::ErrorKind::ConnectionAborted
            if withdrawal.is_some_and(Withdrawal::is_withdrawn) =>
        {
            CompletionError::withdrawn(provider_name)
        }
        _ => CompletionError::InvalidResponse(error.to_string()),
    })?;
    if !status.is_success() {
        let code = status.as_u16();
        let detail = upstream_error_detail(&text);
        if input_too_long(&detail) {
            return Err(CompletionError::ContextExceeded(format!(
                "{provider_name} {what} returned HTTP {code}: {detail}"
            )));
        }
        let hint = hint(code)
            .map(|hint| format!(" ({hint})"))
            .unwrap_or_default();
        return Err(CompletionError::Http {
            status: code,
            message: format!("{provider_name} {what} returned HTTP {code}: {detail}{hint}"),
            retry_after: wait,
        });
    }
    Ok(text)
}

// WHY: servers refuse an over-long input under different statuses (llama.cpp
// and Ollama 500, vLLM and OpenAI 400, TEI 413), so the refusal is matched by
// its sentence.
const TOO_LONG: &[&str] = &[
    "too large to process",
    "maximum context length",
    "context_length_exceeded",
    "input length exceeds",
    "must have less than",
];

pub fn input_too_long(detail: &str) -> bool {
    let detail = detail.to_ascii_lowercase();
    TOO_LONG.iter().any(|sentence| detail.contains(sentence))
}

const STATED_LIMIT: &[&str] = &[
    "current batch size: ",
    "maximum context length is ",
    "maximum context length (",
    "must have less than ",
];

pub fn stated_input_limit(detail: &str) -> Option<u32> {
    let lower = detail.to_ascii_lowercase();
    STATED_LIMIT.iter().find_map(|anchor| {
        let at = lower.find(anchor)? + anchor.len();
        let digits: String = lower[at..]
            .chars()
            .take_while(char::is_ascii_digit)
            .collect();
        digits.parse().ok().filter(|limit| *limit > 0)
    })
}
