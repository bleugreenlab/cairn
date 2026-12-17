use std::fmt;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::Duration;

use cairn_models_types::catalog::{Verb, VerbKind, Wire};
use cairn_models_types::usage::MeteredUsage;
use crossbeam_channel::{Receiver, RecvTimeoutError, Sender};
use serde_json::{Map, Value};

pub use cairn_models_types::speech::{
    AudioEncoding, AudioFormat, InputStreaming, SpeechCapabilities, SpeedRange, StyleControl,
};

use super::{Catalog, NoOffer, OfferQuery, SelectedOffer};
use crate::speech_wire::elevenlabs::{ElevenLabsEndpoint, ElevenLabsExtras};
use crate::speech_wire::openai_speech::OpenAiSpeechEndpoint;
pub use crate::speech_wire::SpeechWireError;

pub const SPEECH_FIXES: &str = "To fix it, add a custom provider in Settings → Providers with \
the protocol set to ElevenLabs (an ElevenLabs API key) or OpenAI Speech (OpenAI at \
https://api.openai.com/v1, or a local OpenAI-compatible TTS server such as Kokoro-FastAPI).";

#[derive(Debug, Clone)]
pub enum SpeechRoute {
    ElevenLabs(ElevenLabsEndpoint),
    OpenAiSpeech(OpenAiSpeechEndpoint),
}

impl SpeechRoute {
    pub fn wire(&self) -> Wire {
        match self {
            Self::ElevenLabs(_) => Wire::ElevenLabsStreamInput,
            Self::OpenAiSpeech(_) => Wire::OpenAiSpeech,
        }
    }

    pub fn provider_name(&self) -> &str {
        match self {
            Self::ElevenLabs(_) => "ElevenLabs",
            Self::OpenAiSpeech(endpoint) => &endpoint.provider_name,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Voice {
    pub id: String,
}

impl Voice {
    pub fn new(id: impl Into<String>) -> Self {
        Self { id: id.into() }
    }
}

#[derive(Debug, Clone, Default, PartialEq)]
pub enum SpeechExtras {
    #[default]
    None,
    ElevenLabs(ElevenLabsExtras),
    OpenAiSpeech(Map<String, Value>),
}

#[derive(Debug, Clone, PartialEq)]
pub struct SpeechRequest {
    pub voice: Voice,
    pub formats: Vec<AudioFormat>,
    pub speed: Option<f32>,
    pub instructions: Option<String>,
    pub extras: SpeechExtras,
}

impl SpeechRequest {
    pub fn new(voice: impl Into<String>) -> Self {
        Self {
            voice: Voice::new(voice),
            formats: Vec::new(),
            speed: None,
            instructions: None,
            extras: SpeechExtras::None,
        }
    }
}

pub struct SpeechCall {
    pub route: SpeechRoute,
    pub model: String,
    pub capabilities: SpeechCapabilities,
    pub request: SpeechRequest,
    pub text: SpeechText,
}

pub(crate) enum FeedItem {
    Text(String),
    Flush,
}

pub struct TextFeed {
    sender: Sender<FeedItem>,
}

pub struct SpeechText {
    pub(crate) receiver: Receiver<FeedItem>,
}

pub fn text_feed() -> (TextFeed, SpeechText) {
    let (sender, receiver) = crossbeam_channel::unbounded();
    (TextFeed { sender }, SpeechText { receiver })
}

pub fn whole_text(text: &str) -> SpeechText {
    let (feed, text_in) = text_feed();
    let _ = feed.push(text);
    feed.finish();
    text_in
}

impl TextFeed {
    pub fn push(&self, text: &str) -> Result<(), SpeakError> {
        if text.is_empty() {
            return Ok(());
        }
        self.sender
            .send(FeedItem::Text(text.to_string()))
            .map_err(|_| SpeakError::Closed)
    }

    pub fn flush(&self) {
        let _ = self.sender.send(FeedItem::Flush);
    }

    pub fn finish(self) {}
}

pub struct Speech {
    events: Receiver<Result<SpeechEvent, SpeakError>>,
    cancel: Arc<AtomicBool>,
    format: AudioFormat,
    finished: bool,
}

impl Speech {
    pub(crate) fn new(
        events: Receiver<Result<SpeechEvent, SpeakError>>,
        cancel: Arc<AtomicBool>,
        format: AudioFormat,
    ) -> Self {
        Self {
            events,
            cancel,
            format,
            finished: false,
        }
    }

    pub fn format(&self) -> &AudioFormat {
        &self.format
    }

    pub fn next_timeout(&mut self, timeout: Duration) -> Option<Result<SpeechEvent, SpeakError>> {
        if self.finished {
            return None;
        }
        match self.events.recv_timeout(timeout) {
            Ok(event) => Some(self.observe(event)),
            Err(RecvTimeoutError::Timeout) => None,
            Err(RecvTimeoutError::Disconnected) => self.vanished(),
        }
    }

    pub fn is_finished(&self) -> bool {
        self.finished
    }

    fn observe(
        &mut self,
        event: Result<SpeechEvent, SpeakError>,
    ) -> Result<SpeechEvent, SpeakError> {
        if matches!(event, Ok(SpeechEvent::End { .. }) | Err(_)) {
            self.finished = true;
        }
        event
    }

    fn vanished(&mut self) -> Option<Result<SpeechEvent, SpeakError>> {
        self.finished = true;
        Some(Err(SpeakError::Closed))
    }
}

impl Iterator for Speech {
    type Item = Result<SpeechEvent, SpeakError>;

    fn next(&mut self) -> Option<Self::Item> {
        if self.finished {
            return None;
        }
        match self.events.recv() {
            Ok(event) => Some(self.observe(event)),
            Err(_) => self.vanished(),
        }
    }
}

impl Drop for Speech {
    fn drop(&mut self) {
        self.cancel.store(true, Ordering::SeqCst);
    }
}

#[derive(Debug, Clone, PartialEq)]
pub enum SpeechEvent {
    Audio(AudioChunk),
    End { usage: MeteredUsage },
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AudioChunk {
    pub data: Vec<u8>,
    pub segment: u32,
    pub timing: Option<Vec<CharTiming>>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CharTiming {
    pub text: String,
    pub start_ms: u32,
    pub duration_ms: u32,
}

#[derive(Debug, Clone, PartialEq)]
pub enum SpeakError {
    NoOffer(NoOffer),
    Unsupported(String),
    Wire(SpeechWireError),
    Stalled(String),
    Closed,
}

impl fmt::Display for SpeakError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::NoOffer(refusal) => refusal.fmt(f),
            Self::Unsupported(text) | Self::Stalled(text) => f.write_str(text),
            Self::Wire(error) => error.fmt(f),
            Self::Closed => f.write_str("the utterance has ended, so nothing more can be spoken"),
        }
    }
}

impl std::error::Error for SpeakError {}

impl From<SpeechWireError> for SpeakError {
    fn from(error: SpeechWireError) -> Self {
        Self::Wire(error)
    }
}

impl From<NoOffer> for SpeakError {
    fn from(refusal: NoOffer) -> Self {
        Self::NoOffer(refusal)
    }
}

pub fn admit(
    wire: Wire,
    capabilities: &SpeechCapabilities,
    request: &SpeechRequest,
) -> Result<AudioFormat, SpeakError> {
    let unsupported = |text: String| Err(SpeakError::Unsupported(text));
    let served: Vec<String> = capabilities
        .formats
        .iter()
        .map(ToString::to_string)
        .collect();
    let format = if request.formats.is_empty() {
        match capabilities.formats.first() {
            Some(format) => *format,
            None => return unsupported("this speech offer declares no audio format".into()),
        }
    } else {
        let chosen = request.formats.iter().find_map(|requested| {
            capabilities
                .formats
                .iter()
                .find(|offered| offered.serves(requested))
        });
        match chosen {
            Some(format) => *format,
            None => {
                let asked: Vec<String> = request.formats.iter().map(ToString::to_string).collect();
                return unsupported(format!(
                    "this offer serves none of the requested formats ({}); it serves {}",
                    asked.join(", "),
                    served.join(", ")
                ));
            }
        }
    };
    if let Some(speed) = request.speed {
        match capabilities.speed {
            None => return unsupported("this offer's speed is not settable".into()),
            Some(range) if !range.admits(speed) => {
                return unsupported(format!(
                    "speed {speed} is outside this offer's {}–{}% range",
                    range.min_percent, range.max_percent
                ))
            }
            Some(_) => {}
        }
    }
    if request.instructions.is_some() && capabilities.style != StyleControl::Instructions {
        return unsupported(
            "this offer takes no delivery instructions; choose a model whose style is \
             instructions (OpenAI's gpt-4o-mini-tts, for one)"
                .into(),
        );
    }
    match (&request.extras, wire) {
        (SpeechExtras::None, _) => {}
        (SpeechExtras::ElevenLabs(extras), Wire::ElevenLabsStreamInput) => {
            if let Some(schedule) = &extras.chunk_length_schedule {
                if schedule.iter().any(|entry| !(50..=500).contains(entry)) {
                    return unsupported(format!(
                        "ElevenLabs takes chunk_length_schedule entries from 50 to 500, not {schedule:?}"
                    ));
                }
            }
            if extras
                .inactivity_timeout
                .is_some_and(|seconds| seconds > 180)
            {
                return unsupported(
                    "ElevenLabs allows an inactivity_timeout of at most 180 seconds".into(),
                );
            }
        }
        (SpeechExtras::OpenAiSpeech(extra), Wire::OpenAiSpeech) => {
            if let Some(field) = extra
                .keys()
                .find(|key| crate::speech_wire::openai_speech::TYPED_FIELDS.contains(&key.as_str()))
            {
                return unsupported(format!(
                    "OpenAI speech extras cannot set '{field}': the request's own voice, formats, speed and instructions set it"
                ));
            }
        }
        (SpeechExtras::ElevenLabs(_), other) => {
            return unsupported(format!("ElevenLabs extras cannot ride the {other} wire"))
        }
        (SpeechExtras::OpenAiSpeech(_), other) => {
            return unsupported(format!("OpenAI speech extras cannot ride the {other} wire"))
        }
    }
    Ok(format)
}

const ELEVENLABS_SPEED: SpeedRange = SpeedRange {
    min_percent: 70,
    max_percent: 120,
};

const OPENAI_SPEED: SpeedRange = SpeedRange {
    min_percent: 25,
    max_percent: 400,
};

fn openai_steerable(model: &str) -> bool {
    model.starts_with("gpt-4o-mini-tts")
}

pub fn openai_streams_events(model: &str) -> bool {
    openai_steerable(model)
}

pub fn capabilities(wire: Wire, model: &str) -> Option<SpeechCapabilities> {
    use AudioEncoding::{Mp3, Opus};
    match wire {
        Wire::ElevenLabsStreamInput => {
            // WHY: ElevenLabs gates pcm_44100 and 192 kbps mp3 by plan, which admission cannot
            // see; the refusal arrives as FormatNotOnPlan.
            let mut formats = vec![AudioFormat::fixed(Mp3, 44_100, 128)];
            formats.extend(
                [8_000, 16_000, 22_050, 24_000, 32_000, 44_100, 48_000].map(AudioFormat::pcm),
            );
            formats.extend(
                [
                    (22_050, 32),
                    (24_000, 48),
                    (44_100, 32),
                    (44_100, 64),
                    (44_100, 96),
                    (44_100, 192),
                ]
                .map(|(rate, kbps)| AudioFormat::fixed(Mp3, rate, kbps)),
            );
            formats
                .extend([32, 64, 96, 128, 192].map(|kbps| AudioFormat::fixed(Opus, 48_000, kbps)));
            Some(SpeechCapabilities {
                input: InputStreaming::Native,
                formats,
                speed: Some(ELEVENLABS_SPEED),
                style: StyleControl::None,
            })
        }
        Wire::OpenAiSpeech => Some(SpeechCapabilities {
            input: InputStreaming::Segmented,
            formats: vec![
                AudioFormat::pcm(24_000),
                AudioFormat::any(Mp3),
                AudioFormat::any(Opus),
            ],
            speed: Some(OPENAI_SPEED),
            style: if openai_steerable(model) {
                StyleControl::Instructions
            } else {
                StyleControl::None
            },
        }),
        Wire::OpenAiChatCompletions
        | Wire::AnthropicMessages
        | Wire::OpenAiResponses
        | Wire::OpenAiDecisions
        | Wire::SystemOne
        | Wire::ClaudeStreamJson
        | Wire::AgyAcp
        | Wire::CodexAppServer
        | Wire::OpenRouterImages
        | Wire::OpenAiImages
        | Wire::OpenAiEmbeddings
        | Wire::CairnEmbed => None,
    }
}

// WHY: an OpenAI-compatible /models listing mixes chat and speech ids, so discovery keeps
// only names containing tts or kokoro.
pub fn recognises(wire: Wire, model: &str) -> bool {
    match wire {
        Wire::ElevenLabsStreamInput => true,
        Wire::OpenAiSpeech => {
            let model = model.to_ascii_lowercase();
            model.contains("tts") || model.contains("kokoro")
        }
        _ => false,
    }
}

pub fn offer_capabilities(offer: &SelectedOffer) -> Option<&SpeechCapabilities> {
    match &offer.served.verb {
        Verb::Speak(capabilities) => Some(capabilities),
        _ => None,
    }
}

impl Catalog {
    pub fn speech_offer(
        &self,
        query: OfferQuery<'_>,
        request: &SpeechRequest,
    ) -> Result<(SelectedOffer, AudioFormat), NoOffer> {
        let query = OfferQuery {
            verb: VerbKind::Speak,
            ..query
        };
        self.admitting_offer(query, |offer| match offer_capabilities(offer) {
            Some(capabilities) => admit(offer.served.wire, capabilities, request),
            None => Err(SpeakError::Unsupported("it does not speak".into())),
        })
    }
}

#[derive(Debug, Clone)]
pub struct StreamOpen {
    pub model: String,
    pub voice: Voice,
    pub format: AudioFormat,
    pub speed: Option<f32>,
    pub extras: SpeechExtras,
}

#[derive(Debug, Clone)]
pub struct ClipRequest {
    pub model: String,
    pub voice: Voice,
    pub input: String,
    pub format: AudioFormat,
    pub speed: Option<f32>,
    pub instructions: Option<String>,
    pub extras: SpeechExtras,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum UpstreamEvent {
    Audio {
        data: Vec<u8>,
        timing: Option<Vec<CharTiming>>,
    },
    Final,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct ClipUsage {
    pub input_tokens: u64,
    pub output_tokens: u64,
}

pub trait SpeechTransport: Send + Sync {
    fn open_stream(
        &self,
        route: &SpeechRoute,
        open: &StreamOpen,
    ) -> Result<Box<dyn StreamUpstream>, SpeechWireError>;

    fn clip(
        &self,
        route: &SpeechRoute,
        clip: &ClipRequest,
        cancel: &Arc<AtomicBool>,
    ) -> Result<Box<dyn ClipUpstream>, SpeechWireError>;
}

pub trait StreamUpstream: Send {
    fn send(&mut self, text: &str) -> Result<(), SpeechWireError>;
    fn flush(&mut self, text: &str) -> Result<(), SpeechWireError>;
    fn keepalive(&mut self) -> Result<(), SpeechWireError> {
        Ok(())
    }
    fn finish(&mut self) -> Result<(), SpeechWireError>;
    fn recv(&mut self, timeout: Duration) -> Result<Option<UpstreamEvent>, SpeechWireError>;
}

pub trait ClipUpstream: Send + Iterator<Item = Result<Vec<u8>, SpeechWireError>> {
    fn usage(&self) -> Option<ClipUsage>;
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::speech_wire::elevenlabs::ElevenLabsExtras;

    fn openai(model: &str) -> SpeechCapabilities {
        capabilities(Wire::OpenAiSpeech, model).unwrap()
    }

    #[test]
    fn capabilities_follow_the_wire_and_the_model() {
        let eleven = capabilities(Wire::ElevenLabsStreamInput, "eleven_flash_v2_5").unwrap();
        assert_eq!(eleven.input, InputStreaming::Native);
        assert_eq!(eleven.formats[0].to_string(), "mp3_44100_128");
        assert!(eleven.formats.contains(&AudioFormat::pcm(16_000)));
        assert_eq!(eleven.style, StyleControl::None);
        assert_eq!(openai("gpt-4o-mini-tts").style, StyleControl::Instructions);
        assert_eq!(
            openai("gpt-4o-mini-tts-2025-12-15").style,
            StyleControl::Instructions
        );
        assert_eq!(openai("tts-1").style, StyleControl::None);
        assert_eq!(openai("kokoro").style, StyleControl::None);
        assert_eq!(openai("kokoro").formats[0], AudioFormat::pcm(24_000));
        assert_eq!(openai("kokoro").input, InputStreaming::Segmented);
        assert!(openai_streams_events("gpt-4o-mini-tts"));
        assert!(!openai_streams_events("tts-1-hd") && !openai_streams_events("kokoro"));
        assert_eq!(capabilities(Wire::OpenAiChatCompletions, "gpt-5"), None);
    }

    #[test]
    fn discovery_recognises_speech_ids_in_a_mixed_listing() {
        for id in [
            "tts-1",
            "tts-1-hd",
            "gpt-4o-mini-tts",
            "gpt-4o-mini-tts-2025-12-15",
            "kokoro",
            "Orpheus-TTS",
        ] {
            assert!(recognises(Wire::OpenAiSpeech, id), "{id}");
        }
        for id in [
            "gpt-4o",
            "whisper-1",
            "text-embedding-3-small",
            "gpt-4o-transcribe",
        ] {
            assert!(!recognises(Wire::OpenAiSpeech, id), "{id}");
        }
        assert!(recognises(Wire::ElevenLabsStreamInput, "eleven_flash_v2_5"));
        assert!(!recognises(Wire::OpenAiChatCompletions, "tts-1"));
    }

    #[test]
    fn admission_takes_the_first_requested_format_the_offer_serves() {
        let caps = openai("kokoro");
        let mut request = SpeechRequest::new("af_bella");
        assert_eq!(
            admit(Wire::OpenAiSpeech, &caps, &request).unwrap(),
            AudioFormat::pcm(24_000)
        );
        request.formats = vec!["pcm_16000".parse().unwrap(), "mp3".parse().unwrap()];
        assert_eq!(
            admit(Wire::OpenAiSpeech, &caps, &request).unwrap(),
            AudioFormat::any(AudioEncoding::Mp3)
        );
        request.formats = vec!["pcm".parse().unwrap()];
        assert_eq!(
            admit(Wire::OpenAiSpeech, &caps, &request).unwrap(),
            AudioFormat::pcm(24_000)
        );

        let eleven = capabilities(Wire::ElevenLabsStreamInput, "eleven_flash_v2_5").unwrap();
        request.formats = vec!["mp3_44100".parse().unwrap()];
        assert_eq!(
            admit(Wire::ElevenLabsStreamInput, &eleven, &request)
                .unwrap()
                .to_string(),
            "mp3_44100_128"
        );
    }

    #[test]
    fn admission_refuses_rather_than_degrading() {
        let caps = openai("tts-1");
        let refuse = |request: &SpeechRequest| match admit(Wire::OpenAiSpeech, &caps, request) {
            Err(SpeakError::Unsupported(text)) => text,
            other => panic!("expected a refusal, got {other:?}"),
        };
        let mut request = SpeechRequest::new("alloy");
        request.formats = vec!["pcm_16000".parse().unwrap()];
        let text = refuse(&request);
        assert!(
            text.contains("pcm_16000") && text.contains("it serves pcm_24000, mp3, opus"),
            "{text}"
        );

        let mut request = SpeechRequest::new("alloy");
        request.speed = Some(5.0);
        assert!(refuse(&request).contains("outside this offer's 25–400% range"));

        let mut request = SpeechRequest::new("alloy");
        request.instructions = Some("whisper".into());
        assert!(refuse(&request).contains("no delivery instructions"));
        assert!(admit(Wire::OpenAiSpeech, &openai("gpt-4o-mini-tts"), &request).is_ok());

        let mut request = SpeechRequest::new("alloy");
        request.extras = SpeechExtras::ElevenLabs(ElevenLabsExtras::default());
        assert!(refuse(&request).contains("cannot ride the openai-speech wire"));

        for field in ["response_format", "stream_format", "input", "model"] {
            let mut request = SpeechRequest::new("alloy");
            let mut extra = Map::new();
            extra.insert(field.into(), serde_json::json!("mp3"));
            request.extras = SpeechExtras::OpenAiSpeech(extra);
            let text = refuse(&request);
            assert!(text.contains(&format!("cannot set '{field}'")), "{text}");
        }
        let mut request = SpeechRequest::new("af_bella");
        let mut extra = Map::new();
        extra.insert("lang_code".into(), serde_json::json!("a"));
        request.extras = SpeechExtras::OpenAiSpeech(extra);
        assert!(admit(Wire::OpenAiSpeech, &caps, &request).is_ok());

        let eleven = capabilities(Wire::ElevenLabsStreamInput, "m").unwrap();
        let mut request = SpeechRequest::new("v");
        request.extras = SpeechExtras::OpenAiSpeech(Map::new());
        assert!(admit(Wire::ElevenLabsStreamInput, &eleven, &request).is_err());
        request.extras = SpeechExtras::ElevenLabs(ElevenLabsExtras {
            chunk_length_schedule: Some(vec![20]),
            ..ElevenLabsExtras::default()
        });
        assert!(admit(Wire::ElevenLabsStreamInput, &eleven, &request).is_err());
        request.extras = SpeechExtras::None;
        request.speed = Some(1.5);
        assert!(admit(Wire::ElevenLabsStreamInput, &eleven, &request).is_err());
    }
}
