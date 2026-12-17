use base64::Engine;
use serde::{Deserialize, Serialize};
use serde_json::{json, Map, Value};

use crate::SpeechWireError;

#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct VoiceSettings {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub stability: Option<f32>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub similarity_boost: Option<f32>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub style: Option<f32>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub use_speaker_boost: Option<bool>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum TextNormalization {
    Auto,
    On,
    Off,
}

impl TextNormalization {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Auto => "auto",
            Self::On => "on",
            Self::Off => "off",
        }
    }
}

#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
#[serde(default)]
pub struct ElevenLabsExtras {
    pub voice_settings: Option<VoiceSettings>,
    pub chunk_length_schedule: Option<Vec<u16>>,
    pub language_code: Option<String>,
    pub apply_text_normalization: Option<TextNormalization>,
    pub seed: Option<u32>,
    pub auto_mode: Option<bool>,
    pub inactivity_timeout: Option<u16>,
    pub sync_alignment: Option<bool>,
}

impl ElevenLabsExtras {
    pub fn query(&self) -> Vec<(&'static str, String)> {
        let mut query = Vec::new();
        if let Some(seconds) = self.inactivity_timeout {
            query.push(("inactivity_timeout", seconds.to_string()));
        }
        if let Some(sync) = self.sync_alignment {
            query.push(("sync_alignment", sync.to_string()));
        }
        if let Some(code) = &self.language_code {
            query.push(("language_code", code.clone()));
        }
        if let Some(mode) = self.apply_text_normalization {
            query.push(("apply_text_normalization", mode.as_str().to_string()));
        }
        if let Some(seed) = self.seed {
            query.push(("seed", seed.to_string()));
        }
        if let Some(auto) = self.auto_mode {
            query.push(("auto_mode", auto.to_string()));
        }
        query
    }
}

pub fn init_message(extras: &ElevenLabsExtras, speed: Option<f32>) -> Value {
    let mut message = Map::new();
    message.insert("text".into(), json!(" "));
    let mut settings = match &extras.voice_settings {
        Some(settings) => match serde_json::to_value(settings) {
            Ok(Value::Object(map)) => map,
            _ => Map::new(),
        },
        None => Map::new(),
    };
    if let Some(speed) = speed {
        settings.insert("speed".into(), json!(speed));
    }
    if !settings.is_empty() {
        message.insert("voice_settings".into(), Value::Object(settings));
    }
    if let Some(schedule) = &extras.chunk_length_schedule {
        message.insert(
            "generation_config".into(),
            json!({ "chunk_length_schedule": schedule }),
        );
    }
    Value::Object(message)
}

pub fn text_message(text: &str) -> Value {
    json!({ "text": text })
}

pub fn flush_message(text: &str) -> Value {
    let text = if text.is_empty() { " " } else { text };
    json!({ "text": text, "flush": true })
}

pub fn keepalive_message() -> Value {
    json!({ "text": " " })
}

pub fn close_message() -> Value {
    json!({ "text": "" })
}

#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Alignment {
    #[serde(default)]
    pub chars: Vec<String>,
    #[serde(default, alias = "char_start_times_ms")]
    pub char_start_times_ms: Vec<u32>,
    #[serde(default, alias = "char_durations_ms")]
    pub char_durations_ms: Vec<u32>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ServerEvent {
    Audio {
        audio: Vec<u8>,
        alignment: Option<Alignment>,
        normalized_alignment: Option<Alignment>,
    },
    Final,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct RawFrame {
    #[serde(default)]
    audio: Option<String>,
    #[serde(default, alias = "is_final")]
    is_final: Option<bool>,
    #[serde(default)]
    alignment: Option<Alignment>,
    #[serde(default, alias = "normalized_alignment")]
    normalized_alignment: Option<Alignment>,
    #[serde(default)]
    error: Option<Value>,
    #[serde(default)]
    detail: Option<Value>,
}

pub fn decode_frame(text: &str, format: &str) -> Result<Option<ServerEvent>, SpeechWireError> {
    let frame: RawFrame = serde_json::from_str(text).map_err(|error| {
        SpeechWireError::InvalidResponse(format!(
            "ElevenLabs sent an unreadable frame: {error}: {}",
            preview(text)
        ))
    })?;
    if frame.error.is_some() || frame.detail.is_some() {
        return Err(classify_error(Source::Frame, text, format));
    }
    let audio = match frame.audio.as_deref().filter(|audio| !audio.is_empty()) {
        Some(encoded) => Some(
            base64::engine::general_purpose::STANDARD
                .decode(encoded)
                .map_err(|error| {
                    SpeechWireError::InvalidResponse(format!(
                        "ElevenLabs sent audio that is not base64: {error}"
                    ))
                })?,
        ),
        None => None,
    };
    if let Some(audio) = audio {
        // WHY: ElevenLabs sends its final frame with audio: null, so a frame with audio
        // is never the final one.
        return Ok(Some(ServerEvent::Audio {
            audio,
            alignment: frame.alignment,
            normalized_alignment: frame.normalized_alignment,
        }));
    }
    if frame.is_final == Some(true) {
        return Ok(Some(ServerEvent::Final));
    }
    Ok(None)
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Source {
    Http(u16),
    Close(u16),
    Frame,
}

impl Source {
    fn label(self) -> String {
        match self {
            Self::Http(status) => format!("HTTP {status}"),
            Self::Close(code) => format!("close {code}"),
            Self::Frame => "error frame".to_string(),
        }
    }

    fn http(self) -> Option<u16> {
        match self {
            Self::Http(status) => Some(status),
            _ => None,
        }
    }
}

#[derive(Debug, Default)]
struct ErrorFields {
    kind: Option<String>,
    code: Option<String>,
    message: String,
}

fn error_fields(body: &str) -> ErrorFields {
    let text = |value: &Value| value.as_str().map(str::to_string);
    let Ok(parsed) = serde_json::from_str::<Value>(body) else {
        return ErrorFields {
            message: body.trim().to_string(),
            ..ErrorFields::default()
        };
    };
    let detail = parsed.get("detail").unwrap_or(&parsed);
    if let Some(message) = text(detail) {
        return ErrorFields {
            message,
            ..ErrorFields::default()
        };
    }
    let code = detail
        .get("code")
        .and_then(text)
        .or_else(|| detail.get("status").and_then(text))
        .or_else(|| detail.get("error").and_then(text));
    let message = detail
        .get("message")
        .and_then(text)
        .unwrap_or_else(|| body.trim().to_string());
    ErrorFields {
        kind: detail.get("type").and_then(text),
        code,
        message,
    }
}

pub fn classify_error(source: Source, body: &str, format: &str) -> SpeechWireError {
    let fields = error_fields(body);
    let code = fields.code.as_deref().unwrap_or_default();
    let kind = fields.kind.as_deref().unwrap_or_default();
    let lower = fields.message.to_ascii_lowercase();
    let status = source.http();
    let tag = match (fields.code.as_deref(), fields.kind.as_deref()) {
        (Some(code), _) | (None, Some(code)) => format!("{}, {code}", source.label()),
        (None, None) => source.label(),
    };
    let said = format!("ElevenLabs ({tag}): {}", fields.message);

    let plan_gated = matches!(
        code,
        "invalid_output_format" | "feature_not_available" | "subscription_required"
    ) || lower.contains("output_format")
        || lower.contains("output format");
    if plan_gated {
        return SpeechWireError::FormatNotOnPlan {
            format: format.to_string(),
            message: format!(
                "ElevenLabs refused output format {format}: the account's plan may not include \
                 it (ElevenLabs serves pcm_44100 only on Pro and above, and mp3 at 192 kbps only \
                 on Creator and above). Choose another format; Cairn does not switch formats on \
                 its own. {said}"
            ),
        };
    }
    if matches!(
        code,
        "invalid_api_key" | "missing_api_key" | "invalid_authorization_header" | "unauthorized"
    ) || matches!(kind, "authentication_error" | "authorization_error")
        || matches!(status, Some(401 | 403))
    {
        return SpeechWireError::Auth(said);
    }
    if matches!(
        code,
        "rate_limit_exceeded" | "concurrent_limit_exceeded" | "system_busy"
    ) || kind == "rate_limit_error"
        || status == Some(429)
    {
        return SpeechWireError::RateLimited(said);
    }
    if matches!(code, "insufficient_credits" | "quota_exceeded")
        || kind == "payment_required"
        || status == Some(402)
        || lower.contains("quota")
    {
        return SpeechWireError::QuotaExceeded(said);
    }
    if matches!(
        kind,
        "validation_error" | "invalid_request" | "not_found" | "conflict"
    ) || matches!(status, Some(400 | 404 | 409 | 422))
    {
        return SpeechWireError::InvalidRequest(said);
    }
    let status = match source {
        Source::Http(status) | Source::Close(status) => status,
        Source::Frame => 0,
    };
    SpeechWireError::Upstream {
        status,
        message: said,
    }
}

fn preview(text: &str) -> &str {
    let end = text
        .char_indices()
        .nth(200)
        .map_or(text.len(), |(index, _)| index);
    &text[..end]
}
