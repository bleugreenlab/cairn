use std::error::Error;
use std::fmt;
use std::time::{Duration, Instant};

use crate::image_wire::ImageWireError;

const SHOWN_BODY_CHARS: usize = 300;
const REDACTED: &str = "[redacted credential]";
const SHORTEST_SECRET: usize = 8;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DiscoveryFailure {
    pub message: String,
    pub transient: bool,
    pub partial: bool,
    pub retry_after: Option<Duration>,
    pub status: Option<u16>,
}

impl DiscoveryFailure {
    pub fn settled(message: impl Into<String>) -> Self {
        Self {
            message: message.into(),
            transient: false,
            partial: false,
            retry_after: None,
            status: None,
        }
    }

    pub fn transient(message: impl Into<String>) -> Self {
        Self {
            transient: true,
            ..Self::settled(message)
        }
    }

    pub fn transport(context: &str, mut error: reqwest::Error) -> Self {
        if let Some(url) = error.url_mut() {
            url.set_query(None);
            let _ = url.set_username("");
            let _ = url.set_password(None);
        }
        let mut message = format!("{context}: {error}");
        let mut source = error.source();
        while let Some(cause) = source {
            message.push_str(&format!(": {cause}"));
            source = cause.source();
        }
        Self {
            transient: !(error.is_builder() || error.is_redirect()),
            ..Self::settled(message)
        }
    }

    pub fn http(status: u16, retry_after: Option<Duration>, message: impl Into<String>) -> Self {
        Self {
            transient: matches!(status, 408 | 429) || (status >= 500 && status != 501),
            retry_after,
            status: Some(status),
            ..Self::settled(message)
        }
    }

    pub fn image(context: &str, error: ImageWireError) -> Self {
        let message = format!("{context}: {}", shown_body(&error.to_string()));
        match error {
            ImageWireError::Timeout | ImageWireError::Transport(_) => Self::transient(message),
            ImageWireError::Http { status, .. } => Self::http(status, None, message),
            ImageWireError::InvalidRequest(_) | ImageWireError::InvalidResponse(_) => {
                Self::settled(message)
            }
        }
    }

    pub fn partial(mut self) -> Self {
        self.partial = true;
        self
    }

    pub fn reworded(mut self, word: impl FnOnce(String) -> String) -> Self {
        self.message = word(self.message);
        self
    }

    pub fn redacting<'a>(mut self, secrets: impl IntoIterator<Item = &'a str>) -> Self {
        for secret in secrets {
            if secret.len() >= SHORTEST_SECRET {
                self.message = self.message.replace(secret, REDACTED);
            }
        }
        self
    }

    pub fn joined(failures: Vec<Self>) -> Option<Self> {
        if failures.is_empty() {
            return None;
        }
        let transient = failures.iter().any(|failure| failure.transient);
        Some(Self {
            transient,
            partial: failures
                .iter()
                .filter(|failure| failure.transient == transient)
                .all(|failure| failure.partial),
            retry_after: failures
                .iter()
                .filter_map(|failure| failure.retry_after)
                .max(),
            message: failures
                .into_iter()
                .map(|failure| failure.message)
                .collect::<Vec<_>>()
                .join("; "),
            status: None,
        })
    }
}

impl fmt::Display for DiscoveryFailure {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.message)
    }
}

pub fn answered(
    what: &str,
    request: reqwest::blocking::RequestBuilder,
    detail: Option<fn(&str) -> String>,
) -> Result<String, DiscoveryFailure> {
    let response = request
        .send()
        .map_err(|error| DiscoveryFailure::transport(&format!("{what} request failed"), error))?;
    let status = response.status();
    if status.is_success() {
        return response
            .text()
            .map_err(|error| DiscoveryFailure::transport(&format!("{what} body failed"), error));
    }
    // WHY: the headers already say whether this can pass; a body that stalls or breaks
    // may not turn a rejected key into a connection failure.
    let retry_after = crate::wire::retry_after(response.headers());
    let mut message = format!("{what} returned HTTP {}", status.as_u16());
    if let Some(shown) = detail.and_then(|detail| Some(shown_body(&detail(&response.text().ok()?))))
    {
        if !shown.is_empty() {
            message.push_str(&format!(": {shown}"));
        }
    }
    Err(DiscoveryFailure::http(
        status.as_u16(),
        retry_after,
        message,
    ))
}

pub fn shown_body(body: &str) -> String {
    let body = body.trim();
    match body.char_indices().nth(SHOWN_BODY_CHARS) {
        Some((end, _)) => format!("{}...", &body[..end]),
        None => body.to_string(),
    }
}

#[derive(Debug, Clone, Copy)]
pub struct Deadline(Instant);

impl Deadline {
    pub fn after(limit: Duration) -> Self {
        Self(Instant::now() + limit)
    }

    pub fn remaining(self) -> Duration {
        self.0.saturating_duration_since(Instant::now())
    }

    pub fn cap(self, limit: Duration) -> Result<Duration, DiscoveryFailure> {
        let remaining = self.remaining();
        if remaining.is_zero() {
            return Err(DiscoveryFailure::transient(
                "model discovery ran out of time",
            ));
        }
        Ok(remaining.min(limit))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn only_a_status_that_can_pass_is_transient() {
        for status in [408, 429, 500, 502, 503, 504, 529] {
            assert!(
                DiscoveryFailure::http(status, None, "x").transient,
                "{status}"
            );
        }
        for status in [400, 401, 403, 404, 422, 501] {
            assert!(
                !DiscoveryFailure::http(status, None, "x").transient,
                "{status}"
            );
        }
    }

    #[test]
    fn a_refused_connection_is_transient_and_its_url_loses_what_can_hold_a_key() {
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let port = listener.local_addr().unwrap().port();
        drop(listener);
        let error = cairn_tls::blocking_client_builder()
            .build()
            .unwrap()
            .get(format!(
                "http://user:hunter22@127.0.0.1:{port}/models?key=sk-secret"
            ))
            .send()
            .unwrap_err();
        let failure = DiscoveryFailure::transport("listing failed", error);
        assert!(failure.transient);
        assert!(failure.message.contains("/models"), "{failure}");
        for secret in ["hunter22", "sk-secret", "user"] {
            assert!(!failure.message.contains(secret), "{failure}");
        }
    }

    fn serve_broken_body(head: &'static str) -> String {
        use std::io::{Read, Write};
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let url = format!("http://{}", listener.local_addr().unwrap());
        std::thread::spawn(move || {
            let (mut stream, _) = listener.accept().unwrap();
            let _ = stream.read(&mut [0; 4096]);
            let _ = write!(stream, "HTTP/1.1 {head}\r\nContent-Length: 500\r\n\r\npart");
            let _ = stream.flush();
            let _ = stream.read(&mut [0; 1]);
        });
        url
    }

    #[test]
    fn a_stalled_error_body_keeps_the_status_and_retry_after() {
        for detail in [None, Some(str::to_string as fn(&str) -> String)] {
            for (head, transient, retry_after) in [
                ("401 Unauthorized", false, None),
                ("429 Too Many Requests\r\nRetry-After: 300", true, Some(300)),
                ("200 OK", true, None),
            ] {
                let client = cairn_tls::blocking_client_builder()
                    .timeout(Duration::from_millis(400))
                    .build()
                    .unwrap();
                let failure =
                    answered("listing", client.get(serve_broken_body(head)), detail).unwrap_err();
                assert_eq!(failure.transient, transient, "{head}: {failure}");
                assert_eq!(failure.retry_after, retry_after.map(Duration::from_secs));
                assert_eq!(
                    failure.status.is_some(),
                    !head.starts_with("200"),
                    "{failure}"
                );
            }
        }
    }

    #[test]
    fn a_joined_failure_is_partial_only_when_nothing_retryable_lost_its_whole_list() {
        let whole = DiscoveryFailure::transient("host down");
        let record = DiscoveryFailure::transient("one record").partial();
        let settled = DiscoveryFailure::settled("rejected");
        let joined = |parts: &[&DiscoveryFailure]| {
            DiscoveryFailure::joined(parts.iter().map(|part| (*part).clone()).collect()).unwrap()
        };
        assert!(!joined(&[&whole, &record]).partial);
        assert!(joined(&[&record, &settled]).partial);
        assert!(joined(&[&record, &settled]).transient);
        assert!(!joined(&[&settled]).transient);
        assert_eq!(DiscoveryFailure::joined(Vec::new()), None);
    }
}
