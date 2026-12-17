pub mod error;
mod http;
pub mod openai;
pub mod openrouter;
pub mod sniff;

use base64::Engine;
use serde_json::{Map, Value};

pub use error::ImageWireError;

#[derive(Clone)]
pub struct ImagesEndpoint {
    pub provider_name: String,
    pub backend_key: String,
    pub base_url: String,
    pub headers: Vec<(String, String)>,
}

impl std::fmt::Debug for ImagesEndpoint {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ImagesEndpoint")
            .field("provider_name", &self.provider_name)
            .field("backend_key", &self.backend_key)
            .field("base_url", &self.base_url)
            .field(
                "headers",
                &self
                    .headers
                    .iter()
                    .map(|(name, _)| format!("{name}: <redacted>"))
                    .collect::<Vec<_>>(),
            )
            .finish()
    }
}

impl ImagesEndpoint {
    pub(crate) fn url(&self, path: &str) -> String {
        format!("{}/{path}", self.base_url.trim_end_matches('/'))
    }
}

pub fn merge_extras(
    core: Map<String, Value>,
    extras: &Map<String, Value>,
    core_keys: &[&str],
) -> Result<Map<String, Value>, ImageWireError> {
    if let Some(key) = extras.keys().find(|key| core_keys.contains(&key.as_str())) {
        return Err(ImageWireError::InvalidRequest(format!(
            "extras may not set '{key}': the typed request owns it"
        )));
    }
    let mut merged = extras.clone();
    merged.extend(core);
    Ok(merged)
}

pub fn data_url(media_type: &str, bytes: &[u8]) -> String {
    format!(
        "data:{media_type};base64,{}",
        base64::engine::general_purpose::STANDARD.encode(bytes)
    )
}

pub fn decode_base64(text: &str) -> Result<Vec<u8>, ImageWireError> {
    base64::engine::general_purpose::STANDARD
        .decode(text.trim())
        .map_err(|error| ImageWireError::InvalidResponse(format!("image is not base64: {error}")))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn data_urls_round_trip() {
        let url = data_url("image/png", b"\x89PNG");
        assert_eq!(url, "data:image/png;base64,iVBORw==");
        assert_eq!(decode_base64("iVBORw==").unwrap(), b"\x89PNG");
        assert!(decode_base64("not base64!").is_err());
    }

    #[test]
    fn the_endpoint_never_prints_its_key() {
        let endpoint = ImagesEndpoint {
            provider_name: "OpenRouter".into(),
            backend_key: "openrouter".into(),
            base_url: "https://openrouter.ai/api/v1/".into(),
            headers: vec![("authorization".into(), "Bearer sk-or-test".into())],
        };
        let printed = format!("{endpoint:?}");
        assert!(!printed.contains("sk-or-test"), "{printed}");
        assert!(printed.contains("authorization: <redacted>"), "{printed}");
        assert_eq!(
            endpoint.url("images"),
            "https://openrouter.ai/api/v1/images"
        );
    }
}
