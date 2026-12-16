//! The facet's decision verb: typed questions answered with measured
//! probabilities, sub-second, generating nothing.
//!
//! `decide` is its own verb rather than a Response with a typed contract
//! because its defining property is cost: a Decisions call is an input-only
//! request answered in hundreds of milliseconds, and routing it through the
//! Response path (a process per call, a prompt-text journal row) would throw
//! that away. It shares `complete`'s substrate instead: the same [`Complete`]
//! carries its POST, and the same [`super::Catalog`] chooses its offer
//! ([`super::Catalog::offer_for`] asked for [`VerbKind::Decide`]).
//!
//! An offer declares that it serves `decide` over a wire, and how its answers
//! are measured beside it (`Verb::Decide(DecideCapabilities)`). The two are
//! separate facts: System One carries a decision model's own probabilities
//! from TypeSafe or OpenRouter, and a chat model's logprobs from a server
//! that reads one out over it (oMLX). What the wire alone decides is
//! transport: whether Cairn itself reads a chat endpoint's logprobs
//! ([`read_from_chat`]), which is what limits a question's width and
//! requires an endpoint to be seen answering before it is trusted.
//!
//! [`VerbKind::Decide`]: cairn_models_types::catalog::VerbKind::Decide
//!
//! Questions and answers are `cairn_domain::decision` types; the facet defines
//! no mirror of them. What it adds is how an answer is measured: over one of
//! the two decision wires (OpenAI's Decisions, System One), where the server
//! computes the probabilities, or by Cairn from a chat model's next-token
//! logprobs over a closed label set. A chat model asked to report its own
//! probabilities is not a route: the number would not be a measurement.
//!
//! [`Complete`]: super::complete::Complete

use std::fmt;
use std::time::Duration;

use cairn_domain::decision::{DecisionQuestion, MeasuredBy, SegmentSource};
use cairn_models_types::catalog::Wire;
use cairn_models_types::decision::{DecideCapabilities, DecideNeeds};

use super::complete::{CompletionError, CompletionWire};
use super::NoOffer;
use crate::wire::decisions::http::DecisionsEndpoint;
use crate::wire::openai_compat::http::Endpoint;

/// How a decision is measured, and the deployment that measures it.
#[derive(Debug, Clone)]
pub enum DecisionRoute {
    /// A decision model over OpenAI's Decisions wire.
    Native(DecisionsEndpoint),
    /// A deployment answering over System One, measured as it declares: a
    /// decision model natively (TypeSafe, OpenRouter), or a chat model whose
    /// logprobs the server reads out on its own side (oMLX). Its
    /// capabilities also say which optional inputs (segments, images,
    /// post-context adapters) its server takes.
    SystemOne {
        endpoint: DecisionsEndpoint,
        capabilities: DecideCapabilities,
    },
    /// A chat-completions endpoint that serves next-token logprobs.
    Logprobs(Endpoint),
}

impl DecisionRoute {
    /// The completion route a decision on this deployment is sent over.
    pub fn completion_wire(&self) -> CompletionWire<'_> {
        match self {
            Self::Native(endpoint) => CompletionWire::Decisions(endpoint),
            Self::SystemOne { endpoint, .. } => CompletionWire::SystemOne(endpoint),
            Self::Logprobs(endpoint) => CompletionWire::Chat(endpoint),
        }
    }

    /// How this route's answers are measured.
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

/// Whether a decision over `wire` is Cairn reading a chat endpoint's
/// next-token logprobs. Two transport limits follow from it, whatever the
/// answers are declared to measure: a question can offer no more answers than
/// a server returns alternatives per token, and an endpoint must be seen to
/// answer before it is trusted (it may return no logprobs, or reason first).
/// A decision wire answers by its protocol, including one whose server reads
/// a chat model's logprobs out on its own side.
pub fn read_from_chat(wire: Wire) -> bool {
    wire == Wire::OpenAiChatCompletions
}

/// One decision request.
pub struct DecisionCall<'a> {
    pub route: &'a DecisionRoute,
    /// The id the provider is sent.
    pub model: &'a str,
    /// The text every question is asked about.
    pub input: &'a str,
    pub questions: &'a [DecisionQuestion],
    /// Bounds each provider request.
    pub timeout: Duration,
    /// Context read before `input`, built once on the server and cached, in
    /// order. Only a System One route that declares `supportsSegments` takes
    /// them.
    pub segments: &'a [SegmentSource],
    /// `data:image/...;base64,` URIs every question sees, in order. Only a
    /// System One route that declares `supportsImages` takes them.
    pub images: &'a [String],
    /// The post-context adapter every question is answered under, unless a
    /// question names its own. Only a System One route that declares
    /// `supportsPostContextAdapters` takes it.
    pub adapter: Option<&'a str>,
    /// Where the ids of segments already built are kept across calls. `None`
    /// keeps them for this call only, so every segment is built.
    pub segment_ids: Option<&'a crate::decide::segments::SegmentIds>,
    /// When the caller stops waiting. No request starts after it, and each
    /// request's `timeout` is cut to what is left, so a caller that gave up
    /// is not followed by more uploads or a decision it will never read.
    pub deadline: Option<std::time::Instant>,
}

impl<'a> DecisionCall<'a> {
    /// A call with none of the optional inputs.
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
            images: &[],
            adapter: None,
            segment_ids: None,
            deadline: None,
        }
    }

    /// How long the next request may take: `timeout`, cut to what is left
    /// before `deadline`, or a timeout when nothing is.
    pub fn request_timeout(&self) -> Result<Duration, CompletionError> {
        match self.deadline {
            None => Ok(self.timeout),
            Some(deadline) => {
                let left = deadline.saturating_duration_since(std::time::Instant::now());
                if left.is_zero() {
                    Err(CompletionError::Timeout)
                } else {
                    Ok(self.timeout.min(left))
                }
            }
        }
    }

    /// Which optional inputs this call carries, a question's own adapter
    /// included.
    pub fn needs(&self) -> DecideNeeds {
        decide_needs(self.segments, self.images, self.adapter, self.questions)
    }
}

/// Which optional inputs a decision with these carries.
pub fn decide_needs(
    segments: &[SegmentSource],
    images: &[String],
    adapter: Option<&str>,
    questions: &[DecisionQuestion],
) -> DecideNeeds {
    DecideNeeds {
        segments: !segments.is_empty(),
        images: !images.is_empty(),
        adapters: adapter.is_some() || questions.iter().any(|question| question.adapter.is_some()),
    }
}

/// The fixes every no-offer refusal of a decision names.
pub const DECISION_FIXES: &str =
    "A decision is answered by a decision model or by a local model's \
logprobs, never by a chat model reporting its own probabilities. To fix it, add a TypeSafe API \
key in Settings → Providers (its Jev models answer over System One), or an OpenRouter API key \
(its decision models, TypeSafe's Jev among them, answer the same way), or add a custom provider \
there: either an OpenAI Decisions API key (https://api.openai.com/v1) \
with the protocol set to Decisions, or an OpenAI-compatible server that returns logprobs (for \
example vLLM) with the protocol set to OpenAI chat.";

/// Why a decision produced no answers. A refused question is not an error:
/// it is an answer ([`cairn_domain::decision::DecisionAnswer::Refusal`]).
#[derive(Debug, PartialEq)]
pub enum DecideError {
    NoOffer(NoOffer),
    /// The questions cannot be asked as written.
    InvalidQuestions(Vec<String>),
    /// A logprobs route's endpoint returned no logprobs, so it cannot measure
    /// a decision. Nothing is fabricated in their place.
    NoLogprobs {
        provider: String,
        model: String,
    },
    /// A logprobs route's model generated something other than an answer
    /// label (typically the start of its reasoning), so its logprobs at that
    /// position do not measure an answer.
    NotAnswering {
        provider: String,
        model: String,
        /// The token it generated instead.
        began: String,
    },
    /// A question this route cannot measure.
    Unmeasurable(String),
    /// The call carries an input (segments, images, an adapter) its route
    /// does not take, as a sentence naming the catalog flag it lacks.
    /// Nothing was sent.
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
    /// Why the model this ran on cannot answer decisions at all, as a short
    /// clause, when that is what failed. `None` for a failure that says
    /// nothing about the model (a transport error, a bad request).
    pub fn incapability(&self) -> Option<String> {
        match self {
            Self::NoLogprobs { .. } => Some("returned no logprobs".to_string()),
            Self::NotAnswering { began, .. } => {
                Some(format!("began '{began}' instead of an answer label"))
            }
            _ => None,
        }
    }

    /// Whether only a different request can be answered: the provider
    /// refused this one as asked (longer than the model's context), so
    /// asking it again, or asking it later, cannot succeed. It says nothing
    /// about the model, which still answers shorter requests.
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
