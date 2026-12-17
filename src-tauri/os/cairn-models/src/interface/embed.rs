use std::fmt;
use std::sync::atomic::AtomicBool;
use std::time::Duration;

use cairn_models_types::catalog::{Verb, VerbKind, Wire};
use cairn_models_types::embedding::EmbeddingCapabilities;
use cairn_models_types::usage::MeteredUsage;

use super::complete::{CompletionError, CompletionWire};
use super::{Catalog, NoOffer, OfferQuery, SelectedOffer};
use crate::embed::admit::admit;
use crate::wire::embeddings::gateway::GatewayEmbedEndpoint;
use crate::wire::embeddings::openai::EmbeddingsEndpoint;

pub const EMBED_TIMEOUT: Duration = Duration::from_secs(60);

pub const EMBED_FIXES: &str = "To fix it, add an embedding provider in Settings → Providers: an \
OpenRouter API key, an Ollama host with an embedding model pulled (for example `ollama pull \
nomic-embed-text`), or a custom OpenAI-compatible provider with its embedding models and their \
width declared. Cairn's own gateway (Cohere Embed v4) is offered whenever this device holds a \
Cairn token; when it is missing, no token resolved, so check that Cairn is signed in or that this \
device can reach Cairn's API to register.";

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Purpose {
    Document,
    Query,
}

impl Purpose {
    pub fn input_type(self) -> &'static str {
        match self {
            Self::Document => "search_document",
            Self::Query => "search_query",
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum Width {
    #[default]
    Native,
    Exactly(u32),
    Preferred(u32),
}

impl Width {
    pub fn on(self, capabilities: &EmbeddingCapabilities) -> Option<u32> {
        match admit(capabilities, self) {
            Ok(Some(width)) => Some(width),
            Ok(None) => capabilities.native_dims,
            Err(_) => None,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct EmbedRequest {
    pub texts: Vec<String>,
    pub purpose: Purpose,
    pub width: Width,
}

#[derive(Debug, Clone, PartialEq)]
pub struct Embeddings {
    pub vectors: Vec<Vec<f32>>,
    pub provider: String,
    pub model: String,
    pub dims: u32,
    pub usage: MeteredUsage,
    pub truncated: Vec<usize>,
}

#[derive(Debug, Clone)]
pub enum EmbedRoute {
    OpenAi(EmbeddingsEndpoint),
    Gateway(GatewayEmbedEndpoint),
}

impl EmbedRoute {
    pub fn completion_wire(&self) -> CompletionWire<'_> {
        match self {
            Self::OpenAi(endpoint) => CompletionWire::Embeddings(endpoint),
            Self::Gateway(endpoint) => CompletionWire::GatewayEmbed(endpoint),
        }
    }

    pub fn wire(&self) -> Wire {
        self.completion_wire().wire()
    }

    pub fn backend_key(&self) -> &str {
        match self {
            Self::OpenAi(endpoint) => &endpoint.backend_key,
            Self::Gateway(endpoint) => &endpoint.backend_key,
        }
    }

    pub fn provider_name(&self) -> &str {
        match self {
            Self::OpenAi(endpoint) => &endpoint.provider_name,
            Self::Gateway(endpoint) => &endpoint.provider_name,
        }
    }
}

pub struct EmbedCall<'a> {
    pub route: &'a EmbedRoute,
    pub model: &'a str,
    pub capabilities: &'a EmbeddingCapabilities,
    pub request: &'a EmbedRequest,
    pub timeout: Duration,
    pub cancel: Option<&'a AtomicBool>,
}

#[derive(Debug, PartialEq)]
pub enum EmbedError {
    NoOffer(NoOffer),
    Unsupported(String),
    InvalidRequest(String),
    WidthMismatch { admitted: Option<u32>, got: u32 },
    Completion(CompletionError),
    Cancelled,
}

impl fmt::Display for EmbedError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::NoOffer(refusal) => refusal.fmt(f),
            Self::Unsupported(text) => f.write_str(text),
            Self::InvalidRequest(text) => write!(f, "the embedding request is invalid: {text}"),
            Self::WidthMismatch {
                admitted: Some(admitted),
                got,
            } => write!(
                f,
                "the reply's vectors are {got} wide where {admitted} was admitted, so none were used. A server that ignores `dimensions` answers at its native width; declare this model native-only, at the width it actually returns"
            ),
            Self::WidthMismatch {
                admitted: None,
                got,
            } => write!(
                f,
                "the reply's vectors differ in width (one is {got} wide), so none were used"
            ),
            Self::Completion(error) => error.fmt(f),
            Self::Cancelled => f.write_str("the embedding was cancelled before it finished"),
        }
    }
}

impl EmbedError {
    pub fn is_transient(&self) -> bool {
        matches!(self, Self::Completion(error) if error.is_transient())
    }

    pub fn retry_after(&self) -> Option<Duration> {
        match self {
            Self::Completion(error) => error.retry_after(),
            _ => None,
        }
    }
}

impl std::error::Error for EmbedError {}

impl From<CompletionError> for EmbedError {
    fn from(error: CompletionError) -> Self {
        Self::Completion(error)
    }
}

impl From<NoOffer> for EmbedError {
    fn from(refusal: NoOffer) -> Self {
        Self::NoOffer(refusal)
    }
}

impl Catalog {
    pub fn embedding_offer(
        &self,
        requested: Option<&str>,
        request: &EmbedRequest,
    ) -> Result<(SelectedOffer, EmbeddingCapabilities), EmbedError> {
        self.admitting_offer(
            OfferQuery {
                requested,
                ..OfferQuery::new(VerbKind::Embed)
            },
            |offer| match &offer.served.verb {
                Verb::Embed(capabilities) => {
                    admit(capabilities, request.width).map(|_| capabilities.clone())
                }
                _ => Err(EmbedError::Unsupported("it does not embed".to_string())),
            },
        )
        .map_err(EmbedError::NoOffer)
    }
}
