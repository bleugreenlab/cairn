use std::fmt;
use std::time::Duration;

use cairn_models_types::catalog::{VerbKind, Wire};
use cairn_models_types::image::{Lowering, Orientation, Pixels, Ratio};
use cairn_models_types::usage::MeteredUsage;
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value};

use super::{NoOffer, OfferQuery, SelectedOffer};
use crate::image_wire::openai::wire::ImagesResponse as OpenAiImagesResponse;
use crate::image_wire::openai::EditsForm;
use crate::image_wire::openrouter::wire::ImagesResponse as OpenRouterImagesResponse;
use crate::image_wire::{ImageWireError, ImagesEndpoint};
use crate::wire::codex_app_server::ImageGenerationItem;
use crate::wire::TurnUsage;

pub use cairn_models_types::image::ImageCapabilities;

// WHY: image generation is slow (OpenRouter documents a 94 s example), so this bound sits
// far above a completion's.
pub const IMAGE_TIMEOUT: Duration = Duration::from_secs(180);

pub const IMAGE_FIXES: &str = "Add an OpenRouter API key in Settings → Providers (its image \
models serve this verb), sign in to Codex with a ChatGPT account on a paid plan (Codex draws \
with its own image tool), or add a custom provider with protocol OpenAI Images pointing at an \
OpenAI-compatible /v1/images server: OpenAI at https://api.openai.com/v1, or a local server.";

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ImageInput {
    pub bytes: Vec<u8>,
    pub media_type: String,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Reference {
    pub image: ImageInput,
    pub label: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Edit {
    pub base: ImageInput,
    pub mask: Option<ImageInput>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", tag = "mode", content = "value")]
pub enum ImageShape {
    #[default]
    Auto,
    Pixels(Pixels),
    Aspect(Ratio),
    Orientation(Orientation),
}

#[derive(Debug, Clone, PartialEq)]
pub struct WireExtras {
    pub wire: Wire,
    pub fields: Map<String, Value>,
}

#[derive(Debug, Clone, PartialEq)]
pub struct ImageRequest {
    pub prompt: String,
    pub references: Vec<Reference>,
    pub edit: Option<Edit>,
    pub count: u32,
    pub shape: ImageShape,
    pub extras: Vec<WireExtras>,
}

impl ImageRequest {
    pub fn new(prompt: impl Into<String>) -> Self {
        Self {
            prompt: prompt.into(),
            references: Vec::new(),
            edit: None,
            count: 1,
            shape: ImageShape::Auto,
            extras: Vec::new(),
        }
    }

    pub fn extras_for(&self, wire: Wire) -> Map<String, Value> {
        let mut fields = Map::new();
        for extras in self.extras.iter().filter(|extras| extras.wire == wire) {
            fields.extend(extras.fields.clone());
        }
        fields
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct GeneratedImage {
    pub bytes: Vec<u8>,
    pub media_type: String,
    pub size: Option<Pixels>,
    pub revised_prompt: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct Provenance {
    pub provider: String,
    pub model: String,
    pub wire: Wire,
    pub prompt_sent: String,
    pub lowerings: Vec<Lowering>,
    pub requested: ImageShape,
}

#[derive(Debug, Clone, PartialEq)]
pub struct ImageResult {
    pub images: Vec<GeneratedImage>,
    pub provenance: Provenance,
    pub usage: MeteredUsage,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase")]
pub enum ImageFeature {
    Count,
    Pixels,
    Aspect,
    Orientation,
    References,
    Labels,
    Edit,
    Mask,
}

impl ImageFeature {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Count => "image count",
            Self::Pixels => "exact size",
            Self::Aspect => "aspect ratio",
            Self::Orientation => "orientation",
            Self::References => "reference images",
            Self::Labels => "reference labels",
            Self::Edit => "edit",
            Self::Mask => "mask",
        }
    }
}

impl fmt::Display for ImageFeature {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ImageError {
    NoOffer(NoOffer),
    Unsupported {
        feature: ImageFeature,
        detail: String,
    },
    Refused {
        message: String,
    },
    Quota {
        message: String,
    },
    InvalidRequest(String),
    Timeout,
    Upstream(String),
    InvalidResponse(String),
}

impl fmt::Display for ImageError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::NoOffer(refusal) => refusal.fmt(f),
            Self::Unsupported { feature, detail } => {
                write!(
                    f,
                    "the image request's {feature} cannot be honoured: {detail}"
                )
            }
            Self::Refused { message } => write!(f, "the image was refused: {message}"),
            Self::Quota { message } => write!(f, "the image provider is out of quota: {message}"),
            Self::InvalidRequest(text) => write!(f, "the image request is invalid: {text}"),
            Self::Timeout => write!(
                f,
                "the image request timed out after {} s",
                IMAGE_TIMEOUT.as_secs()
            ),
            Self::Upstream(text) => write!(f, "the image provider failed: {text}"),
            Self::InvalidResponse(text) => write!(f, "the image reply was invalid: {text}"),
        }
    }
}

impl std::error::Error for ImageError {}

impl From<NoOffer> for ImageError {
    fn from(refusal: NoOffer) -> Self {
        Self::NoOffer(refusal)
    }
}

pub(crate) const REFUSAL_CODES: &[&str] = &[
    "moderation_blocked",
    "content_policy_violation",
    "content_filter",
];

impl ImageError {
    pub fn from_wire(provider: &str, error: ImageWireError) -> Self {
        match error {
            ImageWireError::Timeout => Self::Timeout,
            ImageWireError::InvalidRequest(text) => Self::InvalidRequest(text),
            ImageWireError::Transport(text) => Self::Upstream(text),
            ImageWireError::InvalidResponse(text) => {
                Self::InvalidResponse(format!("{provider}: {text}"))
            }
            ImageWireError::Http {
                status,
                code,
                message,
            } => {
                if code
                    .as_deref()
                    .is_some_and(|code| REFUSAL_CODES.contains(&code))
                {
                    Self::Refused {
                        message: format!("{provider}: {message}"),
                    }
                } else if status == 402 || status == 429 {
                    Self::Quota {
                        message: format!("{provider} (HTTP {status}): {message}"),
                    }
                } else if (400..500).contains(&status) {
                    Self::InvalidRequest(format!(
                        "{provider} refused it (HTTP {status}): {message}"
                    ))
                } else {
                    Self::Upstream(format!("{provider} returned HTTP {status}: {message}"))
                }
            }
        }
    }
}

#[derive(Debug, Clone)]
pub enum ImageRoute {
    OpenRouter(ImagesEndpoint),
    OpenAi(ImagesEndpoint),
    Codex(CodexImageRoute),
}

impl ImageRoute {
    pub fn wire(&self) -> Wire {
        match self {
            Self::OpenRouter(_) => Wire::OpenRouterImages,
            Self::OpenAi(_) => Wire::OpenAiImages,
            Self::Codex(_) => Wire::CodexAppServer,
        }
    }

    pub fn provider_name(&self) -> &str {
        match self {
            Self::OpenRouter(endpoint) | Self::OpenAi(endpoint) => &endpoint.provider_name,
            Self::Codex(route) => &route.provider_name,
        }
    }

    pub fn backend_key(&self) -> &str {
        match self {
            Self::OpenRouter(endpoint) | Self::OpenAi(endpoint) => &endpoint.backend_key,
            Self::Codex(route) => &route.backend_key,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CodexImageRoute {
    pub provider_name: String,
    pub backend_key: String,
    pub worker_model: Option<String>,
}

impl CodexImageRoute {
    pub fn chatgpt(worker_model: Option<String>) -> Self {
        Self {
            provider_name: "Codex (ChatGPT)".to_string(),
            backend_key: "codex".to_string(),
            worker_model,
        }
    }
}

#[derive(Debug, Clone)]
pub enum ImageBody {
    OpenRouter(Value),
    OpenAiGenerations(Value),
    OpenAiEdits(EditsForm),
    Codex(CodexImageTurn),
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CodexImageTurn {
    pub instructions: String,
    pub images: Vec<ImageInput>,
    pub text: String,
    pub count: u32,
    pub effort: String,
}

#[derive(Debug)]
pub struct ImagePost<'a> {
    pub route: &'a ImageRoute,
    pub body: ImageBody,
    pub timeout: Duration,
}

#[derive(Debug, Clone, PartialEq)]
pub enum ImageReply {
    OpenRouter(OpenRouterImagesResponse),
    OpenAi(OpenAiImagesResponse),
    Codex(CodexImageReply),
}

#[derive(Debug, Clone, PartialEq)]
pub struct CodexImageReply {
    pub draws: Vec<CodexDrawOutcome>,
}

#[derive(Debug, Clone, PartialEq)]
pub struct CodexDrawOutcome {
    pub image: Option<ImageGenerationItem>,
    pub text: String,
    pub usage: Vec<TurnUsage>,
}

pub trait ImageTransport: Send + Sync {
    fn post(&self, post: ImagePost<'_>) -> Result<ImageReply, ImageWireError>;
}

pub struct ImageCall<'a> {
    pub route: &'a ImageRoute,
    pub model: &'a str,
    pub capabilities: &'a ImageCapabilities,
    pub request: &'a ImageRequest,
    pub timeout: Duration,
}

impl super::Catalog {
    pub fn image_offer(
        &self,
        requested: Option<&str>,
        request: &ImageRequest,
    ) -> Result<(SelectedOffer, ImageCapabilities), ImageError> {
        crate::image::request_problems(request)?;
        self.admitting_offer(
            OfferQuery {
                requested,
                ..OfferQuery::new(VerbKind::Image)
            },
            |offer| {
                let capabilities = offer
                    .served
                    .verb
                    .image()
                    .cloned()
                    .expect("an offer selected for image serves Verb::Image");
                crate::image::admit(&capabilities, offer.served.wire, request).map(|_| capabilities)
            },
        )
        .map_err(ImageError::NoOffer)
    }
}
