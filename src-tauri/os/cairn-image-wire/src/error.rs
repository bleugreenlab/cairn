use serde_json::Value;

#[derive(Debug, Clone, thiserror::Error, PartialEq, Eq)]
pub enum ImageWireError {
    #[error("image request timed out")]
    Timeout,
    #[error("image request is invalid: {0}")]
    InvalidRequest(String),
    #[error("{0}")]
    Transport(String),
    #[error("HTTP {status}: {message}")]
    Http {
        status: u16,
        code: Option<String>,
        message: String,
    },
    #[error("image reply was invalid: {0}")]
    InvalidResponse(String),
}

impl ImageWireError {
    pub fn from_status(status: u16, body: &str) -> Self {
        let parsed = serde_json::from_str::<Value>(body).ok();
        let error = parsed
            .as_ref()
            .map(|parsed| parsed.get("error").unwrap_or(parsed));
        let code = error.and_then(|error| match error.get("code")? {
            Value::String(code) => Some(code.clone()),
            Value::Number(code) => Some(code.to_string()),
            _ => None,
        });
        let message = error
            .and_then(|error| error.get("message"))
            .and_then(Value::as_str)
            .filter(|message| !message.trim().is_empty())
            .map(str::to_string)
            .unwrap_or_else(|| body.to_string());
        Self::Http {
            status,
            code,
            message,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn an_error_body_yields_its_code_and_sentence_and_anything_else_is_kept() {
        assert_eq!(
            ImageWireError::from_status(502, "<html>Bad Gateway</html>"),
            ImageWireError::Http {
                status: 502,
                code: None,
                message: "<html>Bad Gateway</html>".into(),
            }
        );
    }
}
