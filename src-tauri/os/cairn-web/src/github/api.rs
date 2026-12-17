use std::time::Duration;

use reqwest::header::{HeaderMap, ACCEPT};
use serde::de::DeserializeOwned;

const TIMEOUT: Duration = Duration::from_secs(20);

pub(super) const MAX_PAGES: u32 = 3;

#[derive(Debug)]
pub(super) enum ApiError {
    NotFound(u16),
    Unprocessable(String),
    RateLimited { reset: Option<i64> },
    Other(String),
}

pub(super) struct Pages<T> {
    pub items: Vec<T>,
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

    pub async fn one<T: DeserializeOwned>(&self, path: &str) -> Result<T, ApiError> {
        let url = format!("{}{path}", self.base);
        self.page(&url).await.map(|(value, _)| value)
    }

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

    async fn page<T: DeserializeOwned>(&self, url: &str) -> Result<(T, Option<String>), ApiError> {
        // WHY: GitHub refuses requests without a User-Agent; cairn_tls::client() supplies Cairn's.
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
        let same_origin_next = next_link(&headers).filter(|next| next.starts_with(self.base));
        Ok((value, same_origin_next))
    }
}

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

fn rate_limited(headers: &HeaderMap, body: &[u8]) -> bool {
    header(headers, "x-ratelimit-remaining") == Some("0") || secondary_limit_message(body)
}

fn secondary_limit_message(body: &[u8]) -> bool {
    String::from_utf8_lossy(body)
        .to_ascii_lowercase()
        .contains("rate limit")
}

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
