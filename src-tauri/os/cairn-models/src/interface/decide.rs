use std::fmt;
use std::time::Duration;

use cairn_domain::decision::{DecisionQuestion, MeasuredBy, SegmentSource};
use cairn_models_types::catalog::Wire;
use cairn_models_types::decision::{DecideCapabilities, DecideNeeds};

use super::complete::{CompletionError, CompletionWire};
use super::retention::Requirements;
use super::NoOffer;
use crate::wire::decisions::http::DecisionsEndpoint;
use crate::wire::openai_compat::http::Endpoint;

#[derive(Debug, Clone)]
pub enum DecisionRoute {
    Native(DecisionsEndpoint),
    SystemOne {
        endpoint: DecisionsEndpoint,
        packers: Vec<DecisionsEndpoint>,
        capabilities: DecideCapabilities,
    },
    Logprobs(Endpoint),
}

impl DecisionRoute {
    pub fn completion_wire(&self) -> CompletionWire<'_> {
        match self {
            Self::Native(endpoint) => CompletionWire::Decisions(endpoint),
            Self::SystemOne { endpoint, .. } => CompletionWire::SystemOne(endpoint),
            Self::Logprobs(endpoint) => CompletionWire::Chat(endpoint),
        }
    }

    pub fn measured_by(&self) -> MeasuredBy {
        match self {
            Self::Native(_) => MeasuredBy::Native,
            Self::SystemOne { capabilities, .. } => capabilities.measured_by,
            Self::Logprobs(_) => MeasuredBy::Logprobs,
        }
    }

    pub fn backend_key(&self) -> &str {
        match self {
            Self::Native(endpoint) | Self::SystemOne { endpoint, .. } => &endpoint.backend_key,
            Self::Logprobs(endpoint) => &endpoint.backend_key,
        }
    }

    pub fn provider_name(&self) -> &str {
        match self {
            Self::Native(endpoint) | Self::SystemOne { endpoint, .. } => &endpoint.provider_name,
            Self::Logprobs(endpoint) => &endpoint.provider_name,
        }
    }
}

pub fn read_from_chat(wire: Wire) -> bool {
    wire == Wire::OpenAiChatCompletions
}

#[derive(Debug, Clone, PartialEq, serde::Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct DecideRequest {
    #[serde(default)]
    pub model: Option<String>,
    #[serde(default)]
    pub provider: Option<String>,
    pub input: String,
    pub questions: Vec<DecisionQuestion>,
    #[serde(default)]
    pub requirements: Requirements,
    #[serde(default)]
    pub segments: Vec<SegmentSource>,
    #[serde(default)]
    pub segment_codec: Option<String>,
    #[serde(default)]
    pub segment_frame: Option<String>,
    #[serde(default)]
    pub images: Vec<String>,
    #[serde(default)]
    pub adapter: Option<String>,
}

impl DecideRequest {
    pub fn needs(&self) -> DecideNeeds<'_> {
        DecideNeeds {
            segment_codec: self.segment_codec.as_deref(),
            segment_frame: self.segment_frame.as_deref(),
            ..decide_needs(
                &self.segments,
                &self.images,
                self.adapter.as_deref(),
                &self.questions,
            )
        }
    }
}

pub struct DecisionCall<'a> {
    pub route: &'a DecisionRoute,
    pub model: &'a str,
    pub input: &'a str,
    pub questions: &'a [DecisionQuestion],
    pub timeout: Duration,
    pub segments: &'a [SegmentSource],
    pub segment_codec: Option<&'a str>,
    pub segment_frame: Option<&'a str>,
    pub images: &'a [String],
    pub adapter: Option<&'a str>,
    pub segment_ids: Option<&'a crate::decide::segments::SegmentIds>,
    pub deadline: Option<std::time::Instant>,
    pub segment_stats: Option<&'a std::cell::Cell<crate::decide::segments::SegmentStats>>,
}

impl<'a> DecisionCall<'a> {
    pub fn new(
        route: &'a DecisionRoute,
        model: &'a str,
        input: &'a str,
        questions: &'a [DecisionQuestion],
        timeout: Duration,
    ) -> Self {
        Self {
            route,
            model,
            input,
            questions,
            timeout,
            segments: &[],
            segment_codec: None,
            segment_frame: None,
            images: &[],
            adapter: None,
            segment_ids: None,
            segment_stats: None,
            deadline: None,
        }
    }

    pub fn request_timeout(&self) -> Result<Duration, CompletionError> {
        request_timeout(self.timeout, self.deadline)
    }

    pub fn needs(&self) -> DecideNeeds<'a> {
        DecideNeeds {
            segment_codec: self.segment_codec,
            segment_frame: self.segment_frame,
            ..decide_needs(self.segments, self.images, self.adapter, self.questions)
        }
    }
}

pub(crate) fn request_timeout(
    timeout: Duration,
    deadline: Option<std::time::Instant>,
) -> Result<Duration, CompletionError> {
    match deadline {
        None => Ok(timeout),
        Some(deadline) => {
            let left = deadline.saturating_duration_since(std::time::Instant::now());
            if left.is_zero() {
                Err(CompletionError::Timeout)
            } else {
                Ok(timeout.min(left))
            }
        }
    }
}

pub fn decide_needs(
    segments: &[SegmentSource],
    images: &[String],
    adapter: Option<&str>,
    questions: &[DecisionQuestion],
) -> DecideNeeds<'static> {
    DecideNeeds {
        segments: !segments.is_empty(),
        images: !images.is_empty(),
        adapters: adapter.is_some() || questions.iter().any(|question| question.adapter.is_some()),
        ..DecideNeeds::default()
    }
}

pub const DECISION_FIXES: &str =
    "A decision is answered by a decision model or by a local model's \
logprobs, never by a chat model reporting its own probabilities. To fix it, add a TypeSafe API \
key in Settings → Providers (its Jev models answer over System One), or an OpenRouter API key \
(its decision models, TypeSafe's Jev among them, answer the same way), or add a custom provider \
there: either an OpenAI Decisions API key (https://api.openai.com/v1) \
with the protocol set to Decisions, or an OpenAI-compatible server that returns logprobs (for \
example vLLM) with the protocol set to OpenAI chat.";

#[derive(Debug, PartialEq)]
pub enum DecideError {
    NoOffer(NoOffer),
    InvalidQuestions(Vec<String>),
    NoLogprobs {
        provider: String,
        model: String,
    },
    NotAnswering {
        provider: String,
        model: String,
        began: String,
    },
    Unmeasurable(String),
    Unsupported(String),
    Completion(CompletionError),
}

impl fmt::Display for DecideError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::NoOffer(refusal) => refusal.fmt(f),
            Self::InvalidQuestions(problems) => {
                write!(f, "the decision cannot be asked: {}", problems.join("; "))
            }
            Self::NoLogprobs { provider, model } => write!(
                f,
                "{provider} returned no logprobs for {model}, so it cannot answer a decision. Enable logprobs on that server (vLLM serves them by default), or use a Decisions provider. {DECISION_FIXES}"
            ),
            Self::NotAnswering {
                provider,
                model,
                began,
            } => write!(
                f,
                "{model} on {provider} began '{began}' instead of an answer label, so its logprobs do not measure an answer. A logprobs decision needs a model that answers at once: switch its reasoning off on the server (Cairn asks with reasoning_effort none, which Ollama and vLLM 0.21 or later honour), choose a model without a reasoning channel, or use a Decisions provider. {DECISION_FIXES}"
            ),
            Self::Unmeasurable(text) | Self::Unsupported(text) => f.write_str(text),
            Self::Completion(error) => error.fmt(f),
        }
    }
}

impl std::error::Error for DecideError {}

impl DecideError {
    pub fn incapability(&self) -> Option<String> {
        match self {
            Self::NoLogprobs { .. } => Some("returned no logprobs".to_string()),
            Self::NotAnswering { began, .. } => {
                Some(format!("began '{began}' instead of an answer label"))
            }
            _ => None,
        }
    }

    pub fn refuses_the_request(&self) -> bool {
        matches!(
            self,
            Self::Completion(CompletionError::ContextExceeded(_)) | Self::Unsupported(_)
        )
    }
}

impl From<CompletionError> for DecideError {
    fn from(error: CompletionError) -> Self {
        Self::Completion(error)
    }
}

impl From<NoOffer> for DecideError {
    fn from(refusal: NoOffer) -> Self {
        Self::NoOffer(refusal)
    }
}
