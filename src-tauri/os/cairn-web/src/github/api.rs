//! Unauthenticated requests to GitHub's REST API, and what an answer means.

use std::time::Duration;

use reqwest::header::{HeaderMap, ACCEPT};
use serde::de::DeserializeOwned;

/// How long one request may take before the read falls back to the page.
const TIMEOUT: Duration = Duration::from_secs(20);

/// How many pages of 100 a paged request follows.
pub(super) const MAX_PAGES: u32 = 3;

/// Why the API did not answer.
#[derive(Debug)]
pub(super) enum ApiError {
    /// 404 or 410: private, missing, or deleted.
    NotFound(u16),
    /// 422, with GitHub's own explanation: a search naming a repository or
    /// user it cannot see, past the 1,000-result window, or a query the API
    /// does not accept.
    Unprocessable(String),
    /// The unauthenticated budget is spent; `reset` is when, in Unix seconds.
    RateLimited { reset: Option<i64> },
    /// Anything else, as a cause the fallback line names.
    Other(String),
}

/// Items gathered from up to [`MAX_PAGES`] pages.
pub(super) struct Pages<T> {
    pub items: Vec<T>,
    /// Whether a further page exists past the cap.
    pub more: bool,
}

pub(super) struct Api<'a> {
    base: &'a str,
}

impl<'a> Api<'a> {
    pub fn new(base: &'a str) -> Self {
        Self {
            base: base.trim_end_matches('/'),
        }
    }

    pub fn base(&self) -> &str {
        self.base
    }

    /// One decoded answer for `path` (which starts with `/`).
    pub async fn one<T: DeserializeOwned>(&self, path: &str) -> Result<T, ApiError> {
        let url = format!("{}{path}", self.base);
        self.page(&url).await.map(|(value, _)| value)
    }

    /// A paged list, following `Link: rel="next"` up to [`MAX_PAGES`].
    pub async fn pages<T: DeserializeOwned>(&self, path: &str) -> Result<Pages<T>, ApiError> {
        let mut url = format!("{}{path}", self.base);
        let mut items = Vec::new();
        for _ in 0..MAX_PAGES {
            let (page, next): (Vec<T>, _) = self.page(&url).await?;
            items.extend(page);
            match next {
                Some(next) => url = next,
                None => return Ok(Pages { items, more: false }),
            }
        }
        Ok(Pages { items, more: true })
    }

    /// One request: the decoded body and the next page's address, when the
    /// answer names one on this API's own origin.
    async fn page<T: DeserializeOwned>(&self, url: &str) -> Result<(T, Option<String>), ApiError> {
        // The shared client sends Cairn's User-Agent, which GitHub requires.
        // No Authorization header, ever: web reads carry no sign-in.
        let resp = cairn_tls::client()
            .get(url)
            .header(ACCEPT, "application/vnd.github+json")
            .header("X-GitHub-Api-Version", "2022-11-28")
            .timeout(TIMEOUT)
            .send()
            .await
            .map_err(|e| ApiError::Other(format!("the request failed: {e}")))?;
        let status = resp.status().as_u16();
        let headers = resp.headers().clone();
        let body = resp
            .bytes()
            .await
            .map_err(|e| ApiError::Other(format!("the answer did not arrive whole: {e}")))?;
        match status {
            200..=299 => {}
            404 | 410 => return Err(ApiError::NotFound(status)),
            422 => return Err(ApiError::Unprocessable(explanation(&body))),
            403 | 429 if rate_limited(&headers, &body) => {
                return Err(ApiError::RateLimited {
                    reset: reset_at(&headers),
                })
            }
            _ => return Err(ApiError::Other(format!("HTTP {status}"))),
        }
        let value = serde_json::from_slice(&body)
            .map_err(|e| ApiError::Other(format!("an answer that did not decode: {e}")))?;
        let next = next_link(&headers).filter(|next| next.starts_with(self.base));
        Ok((value, next))
    }
}

/// A 422's `message` and each of its `errors[].message`, or the start of the
/// body when it is not GitHub's error shape.
fn explanation(body: &[u8]) -> String {
    let value: serde_json::Value = serde_json::from_slice(body).unwrap_or_default();
    let messages: Vec<&str> = std::iter::once(&value["message"])
        .chain(
            value["errors"]
                .as_array()
                .into_iter()
                .flatten()
                .map(|e| &e["message"]),
        )
        .filter_map(serde_json::Value::as_str)
        .collect();
    if messages.is_empty() {
        String::from_utf8_lossy(body).chars().take(200).collect()
    } else {
        messages.join(": ")
    }
}

/// A 403 or 429 is a rate limit when the budget header reads zero, or when the
/// message says so (the secondary limits send no budget header).
fn rate_limited(headers: &HeaderMap, body: &[u8]) -> bool {
    header(headers, "x-ratelimit-remaining") == Some("0")
        || String::from_utf8_lossy(body)
            .to_ascii_lowercase()
            .contains("rate limit")
}

/// When the budget comes back: the reset header, else `Retry-After` from now.
fn reset_at(headers: &HeaderMap) -> Option<i64> {
    if let Some(reset) = header(headers, "x-ratelimit-reset").and_then(|v| v.parse().ok()) {
        return Some(reset);
    }
    let after: i64 = header(headers, "retry-after")?.parse().ok()?;
    Some(chrono::Utc::now().timestamp() + after)
}

fn header<'h>(headers: &'h HeaderMap, name: &str) -> Option<&'h str> {
    headers.get(name).and_then(|value| value.to_str().ok())
}

/// The `rel="next"` address of a `Link` header.
fn next_link(headers: &HeaderMap) -> Option<String> {
    header(headers, "link")?.split(',').find_map(|part| {
        let (target, params) = part.split_once(';')?;
        params
            .split(';')
            .any(|param| param.trim() == r#"rel="next""#)
            .then(|| {
                target
                    .trim()
                    .trim_start_matches('<')
                    .trim_end_matches('>')
                    .to_string()
            })
    })
}
