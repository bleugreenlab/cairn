pub mod elevenlabs;
pub mod openai_speech;
mod tls;

#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum SpeechWireError {
    #[error("{0}")]
    Auth(String),
    #[error("{0}")]
    RateLimited(String),
    #[error("{0}")]
    QuotaExceeded(String),
    #[error("{0}")]
    InvalidRequest(String),
    #[error("{message}")]
    FormatNotOnPlan { format: String, message: String },
    #[error("{0}")]
    Refused(String),
    #[error("{message}")]
    Upstream { status: u16, message: String },
    #[error("{0}")]
    Transport(String),
    #[error("{0}")]
    InvalidResponse(String),
}

pub(crate) fn percent_encode(value: &str) -> String {
    let mut out = String::with_capacity(value.len());
    for byte in value.bytes() {
        if byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'.' | b'_' | b'~') {
            out.push(char::from(byte));
        } else {
            out.push_str(&format!("%{byte:02X}"));
        }
    }
    out
}

#[cfg(test)]
mod tests {
    #[test]
    fn percent_encoding_keeps_only_unreserved_bytes() {
        assert_eq!(
            super::percent_encode("eleven_flash_v2.5~x"),
            "eleven_flash_v2.5~x"
        );
        assert_eq!(super::percent_encode("a b/c?é"), "a%20b%2Fc%3F%C3%A9");
    }
}
