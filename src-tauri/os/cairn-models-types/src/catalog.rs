use std::borrow::Cow;
use std::collections::BTreeMap;
use std::fmt;

use serde::{Deserialize, Serialize};

pub use crate::decision::DecideCapabilities;
use crate::embedding::{EmbeddingCapabilities, CAIRN_GATEWAY_KEY};
use crate::image::ImageCapabilities;
use crate::provider_id::ApiProvider;
use crate::speech::SpeechCapabilities;
use crate::usage::{BillingUnit, Charge, Meter, MeteredUsage};

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "lowercase")]
pub enum ProviderCategory {
    Subscription,
    Api,
    Local,
}

#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct ProviderDescriptor {
    // WHY: backend keys are persisted in settings, `jobs.model` and tier
    // defaults, so renaming a shipped key orphans that history.
    pub key: Cow<'static, str>,
    pub display_name: Cow<'static, str>,
    pub category: ProviderCategory,
    pub api_provider: Option<ApiProvider>,
    pub summary: &'static str,
    pub setup_action: &'static str,
    pub setup_requirement: &'static str,
    pub catalog_driven: bool,
    pub supports_mcp_install: bool,
    pub built_in: bool,
    pub opt_in: bool,
    pub keywords: &'static [&'static str],
    pub maker: Option<Cow<'static, str>>,
    pub effort: EffortVocabulary,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct EffortVocabulary {
    pub per_model: bool,
    pub levels: &'static [&'static str],
    pub modes: &'static [&'static str],
}

impl EffortVocabulary {
    pub const NONE: Self = Self {
        per_model: false,
        levels: &[],
        modes: &[],
    };
    pub const DISCOVERED: Self = Self {
        per_model: true,
        levels: &[],
        modes: &[],
    };
}

pub const CLAUDE_EFFORT: EffortVocabulary = EffortVocabulary {
    per_model: false,
    levels: &["low", "medium", "high", "xhigh"],
    modes: &["max"],
};

pub const CODEX_EFFORT: EffortVocabulary = EffortVocabulary {
    per_model: true,
    levels: &["low", "medium", "high", "xhigh"],
    modes: &[],
};

pub const OPENCODE_EFFORT: EffortVocabulary = EffortVocabulary {
    per_model: true,
    levels: &["none", "low", "high", "max"],
    modes: &[],
};

pub const AGY_EFFORT: EffortVocabulary = EffortVocabulary {
    per_model: true,
    levels: &["low", "medium", "high", "xhigh"],
    modes: &[],
};

pub fn openrouter_maker(id: &str) -> Option<String> {
    let (prefix, rest) = id.trim_start_matches('~').split_once('/')?;
    (!prefix.is_empty() && !rest.is_empty() && prefix != "openrouter")
        .then(|| prefix.to_ascii_lowercase())
}

pub const PROVIDER_CATALOG: &[ProviderDescriptor] = &[
    ProviderDescriptor {
        key: Cow::Borrowed("claude"),
        display_name: Cow::Borrowed("Anthropic"),
        category: ProviderCategory::Subscription,
        api_provider: Some(ApiProvider::Anthropic),
        summary: "Claude models through the Claude CLI, on a Cairn-managed sign-in or an API key.",
        setup_action: "Sign in",
        setup_requirement: "Sign in to a Claude account or add an Anthropic API key.",
        catalog_driven: false,
        supports_mcp_install: true,
        built_in: false,
        opt_in: false,
        keywords: &["claude", "anthropic", "opus", "sonnet", "haiku"],
        maker: Some(Cow::Borrowed("anthropic")),
        effort: CLAUDE_EFFORT,
    },
    ProviderDescriptor {
        key: Cow::Borrowed("codex"),
        display_name: Cow::Borrowed("OpenAI"),
        category: ProviderCategory::Subscription,
        api_provider: Some(ApiProvider::OpenAI),
        summary: "GPT and Codex models through the Codex CLI, on a ChatGPT sign-in or an API key.",
        setup_action: "Sign in",
        setup_requirement: "Sign in to a ChatGPT account or add an OpenAI API key.",
        catalog_driven: false,
        supports_mcp_install: true,
        built_in: false,
        opt_in: false,
        keywords: &["codex", "openai", "chatgpt", "gpt"],
        maker: Some(Cow::Borrowed("openai")),
        effort: CODEX_EFFORT,
    },
    ProviderDescriptor {
        key: Cow::Borrowed(AGY_BACKEND_KEY),
        display_name: Cow::Borrowed("Antigravity"),
        category: ProviderCategory::Subscription,
        api_provider: Some(ApiProvider::Agy),
        summary: "Gemini agents through Google's Antigravity CLI, on your own Google sign-in. Agent sessions only: no responses, decisions or embeddings.",
        setup_action: "Sign in with agy",
        setup_requirement: "Sign in by running `agy`.",
        catalog_driven: false,
        supports_mcp_install: false,
        built_in: false,
        opt_in: true,
        keywords: &["antigravity", "agy", "gemini", "google", "neon", "carbon", "hydrogen", "helium"],
        maker: Some(Cow::Borrowed("google")),
        effort: AGY_EFFORT,
    },
    ProviderDescriptor {
        key: Cow::Borrowed("openrouter"),
        display_name: Cow::Borrowed("OpenRouter"),
        category: ProviderCategory::Api,
        api_provider: Some(ApiProvider::OpenRouter),
        summary: "Hundreds of models from every major lab behind one metered API key.",
        setup_action: "Add API key",
        setup_requirement: "Add an OpenRouter API key.",
        catalog_driven: true,
        supports_mcp_install: false,
        built_in: false,
        opt_in: false,
        keywords: &["openrouter", "router", "metered"],
        maker: None,
        effort: EffortVocabulary::DISCOVERED,
    },
    ProviderDescriptor {
        key: Cow::Borrowed(OPENCODE_BACKEND_KEY),
        display_name: Cow::Borrowed("OpenCode Go"),
        category: ProviderCategory::Api,
        api_provider: Some(ApiProvider::OpenCode),
        summary: "Set-price rolling-window access to strong open models, on an OpenCode Zen key.",
        setup_action: "Add API key",
        setup_requirement: "Add an OpenCode Zen API key.",
        catalog_driven: true,
        supports_mcp_install: false,
        built_in: false,
        opt_in: false,
        keywords: &["opencode", "zen", "go", "deepseek", "kimi", "glm"],
        maker: None,
        effort: OPENCODE_EFFORT,
    },
    ProviderDescriptor {
        key: Cow::Borrowed(TYPESAFE_BACKEND_KEY),
        display_name: Cow::Borrowed("TypeSafe"),
        category: ProviderCategory::Api,
        api_provider: Some(ApiProvider::TypeSafe),
        summary: "TypeSafe's Jev decision models, answering typed questions with calibrated probabilities on a metered API key. Decisions only: no agents or responses.",
        setup_action: "Add API key",
        setup_requirement: "Add a TypeSafe API key.",
        catalog_driven: false,
        supports_mcp_install: false,
        built_in: false,
        opt_in: false,
        keywords: &["typesafe", "jev", "decisions", "system one"],
        maker: None,
        effort: EffortVocabulary::NONE,
    },
    ProviderDescriptor {
        key: Cow::Borrowed("ollama"),
        display_name: Cow::Borrowed("Ollama"),
        category: ProviderCategory::Local,
        api_provider: Some(ApiProvider::Ollama),
        summary: "Models served from an Ollama host you run, on your own hardware.",
        setup_action: "Add host",
        setup_requirement: "Add the base URL of an Ollama host.",
        catalog_driven: false,
        supports_mcp_install: false,
        built_in: false,
        opt_in: false,
        keywords: &["ollama", "local", "self-hosted", "private"],
        maker: None,
        effort: EffortVocabulary::DISCOVERED,
    },
    ProviderDescriptor {
        key: Cow::Borrowed(ACTUAL_BACKEND_KEY),
        display_name: Cow::Borrowed("Actual"),
        category: ProviderCategory::Local,
        api_provider: Some(ApiProvider::Actual),
        summary: "Your own devices as an inference cluster, reached locally or through Actual's end-to-end Private Relay. Requires a free Actual account to authorize each device.",
        setup_action: "Add target",
        setup_requirement: "Install Actual and authorize the device against an Actual account, then add its local address or a Private Relay credential.",
        catalog_driven: false,
        supports_mcp_install: false,
        built_in: false,
        opt_in: false,
        keywords: &[
            "actual",
            "local",
            "private",
            "relay",
            "cluster",
            "self-hosted",
        ],
        maker: None,
        effort: EffortVocabulary::DISCOVERED,
    },
    ProviderDescriptor {
        key: Cow::Borrowed(INFERENCE_BACKEND_KEY),
        display_name: Cow::Borrowed("Cairn inference"),
        category: ProviderCategory::Local,
        api_provider: Some(ApiProvider::Custom),
        summary: "The models Cairn's own inference deployments serve, loaded on demand: asking for one that is not loaded loads it.",
        setup_action: "Open inference",
        setup_requirement: "Cairn holds no inference deployments yet. Write them at cairn://inference, which lists them. Its models are listed whenever a profile is deployed; nothing installs it.",
        catalog_driven: false,
        supports_mcp_install: false,
        built_in: true,
        opt_in: false,
        keywords: &[
            "inference",
            "local",
            "deployment",
            "vllm",
            "self-hosted",
        ],
        maker: None,
        effort: EffortVocabulary::DISCOVERED,
    },
];

pub const CUSTOM_KEY_PREFIX: &str = "custom:";

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CustomProvider {
    pub account_id: String,
    pub display_name: String,
}

pub fn custom_key(account_id: &str) -> String {
    format!("{CUSTOM_KEY_PREFIX}{account_id}")
}

pub fn custom_account_id(key: &str) -> Option<&str> {
    let id = key.strip_prefix(CUSTOM_KEY_PREFIX)?;
    let well_formed = !id.is_empty()
        && id
            .chars()
            .all(|c| c.is_ascii_alphanumeric() || c == '_' || c == '-');
    well_formed.then_some(id)
}

pub fn descriptor(key: &str) -> Option<&'static ProviderDescriptor> {
    PROVIDER_CATALOG.iter().find(|entry| entry.key == key)
}

pub fn is_supported(key: &str) -> bool {
    descriptor(key).is_some() || custom_account_id(key).is_some()
}

pub fn supported_keys() -> impl Iterator<Item = &'static str> {
    PROVIDER_CATALOG.iter().map(|entry| entry.key.as_ref())
}

pub fn custom_descriptor(provider: &CustomProvider) -> ProviderDescriptor {
    ProviderDescriptor {
        key: Cow::Owned(custom_key(&provider.account_id)),
        display_name: Cow::Owned(provider.display_name.clone()),
        category: ProviderCategory::Local,
        api_provider: Some(ApiProvider::Custom),
        summary: "An OpenAI-compatible endpoint you run.",
        setup_action: "Edit endpoint",
        setup_requirement: "Give this provider a reachable endpoint URL.",
        catalog_driven: false,
        supports_mcp_install: false,
        built_in: false,
        opt_in: false,
        keywords: &[],
        maker: None,
        effort: EffortVocabulary::DISCOVERED,
    }
}

pub fn cairn_gateway_descriptor() -> ProviderDescriptor {
    ProviderDescriptor {
        key: Cow::Borrowed(CAIRN_GATEWAY_KEY),
        display_name: Cow::Borrowed("Cairn"),
        category: ProviderCategory::Api,
        api_provider: Some(ApiProvider::Custom),
        summary: "Cairn's cloud embedding gateway (Cohere Embed v4), on this device's Cairn token.",
        setup_action: "Sign in",
        setup_requirement: "This device has no Cairn token yet. Sign in to Cairn, or let it reach Cairn's API once to register.",
        catalog_driven: false,
        supports_mcp_install: false,
        built_in: true,
        opt_in: false,
        keywords: &[],
        maker: None,
        effort: EffortVocabulary::NONE,
    }
}

pub fn unknown_descriptor(key: &str) -> ProviderDescriptor {
    ProviderDescriptor {
        key: Cow::Owned(key.to_string()),
        display_name: Cow::Owned(key.to_string()),
        category: ProviderCategory::Api,
        api_provider: Some(ApiProvider::Custom),
        summary: "This version of Cairn does not ship this provider.",
        setup_action: "Connect",
        setup_requirement: "This version of Cairn does not ship this provider. Update Cairn, or remove it from this workspace.",
        catalog_driven: false,
        supports_mcp_install: false,
        built_in: false,
        opt_in: false,
        keywords: &[],
        maker: None,
        effort: EffortVocabulary::DISCOVERED,
    }
}

pub fn is_built_in(key: &str) -> bool {
    descriptor(key).is_some_and(|descriptor| descriptor.built_in)
}

pub fn workspace_catalog(customs: &[CustomProvider]) -> Vec<ProviderDescriptor> {
    PROVIDER_CATALOG
        .iter()
        .cloned()
        .chain(customs.iter().map(custom_descriptor))
        .collect()
}

pub fn in_catalog_order<I, S>(keys: I) -> Vec<String>
where
    I: IntoIterator<Item = S>,
    S: AsRef<str>,
{
    let mut seen: Vec<String> = Vec::new();
    for key in keys {
        let key = key.as_ref().to_string();
        if !seen.contains(&key) {
            seen.push(key);
        }
    }
    let mut ordered: Vec<String> = supported_keys()
        .filter(|key| seen.iter().any(|entry| entry == key))
        .map(|key| key.to_string())
        .collect();
    ordered.extend(
        seen.iter()
            .filter(|key| custom_account_id(key).is_some())
            .cloned(),
    );
    let mut unplaceable: Vec<String> = seen.into_iter().filter(|key| !is_supported(key)).collect();
    unplaceable.sort();
    ordered.extend(unplaceable);
    ordered
}

pub const AGY_BACKEND_KEY: &str = "agy";

pub const AGY_GEMINI_4_CONTEXT_WINDOW: i64 = 1_048_576;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct AgyModelSpec {
    pub id: &'static str,
    pub display_name: &'static str,
    pub default_effort: &'static str,
    pub efforts: &'static [&'static str],
    pub context_window: i64,
}

pub const AGY_MODEL_SPECS: [AgyModelSpec; 4] = [
    AgyModelSpec {
        id: "gemini-4-neon",
        display_name: "Gemini 4 Neon",
        default_effort: "high",
        efforts: &["low", "medium", "high", "xhigh"],
        context_window: AGY_GEMINI_4_CONTEXT_WINDOW,
    },
    AgyModelSpec {
        id: "gemini-4-carbon",
        display_name: "Gemini 4 Carbon",
        default_effort: "high",
        efforts: &["low", "medium", "high"],
        context_window: AGY_GEMINI_4_CONTEXT_WINDOW,
    },
    AgyModelSpec {
        id: "gemini-4-hydrogen",
        display_name: "Gemini 4 Hydrogen",
        default_effort: "high",
        efforts: &["low", "medium", "high", "xhigh"],
        context_window: AGY_GEMINI_4_CONTEXT_WINDOW,
    },
    AgyModelSpec {
        id: "gemini-helium",
        display_name: "Gemini Helium",
        default_effort: "high",
        efforts: &["low", "medium", "high", "xhigh"],
        context_window: AGY_GEMINI_4_CONTEXT_WINDOW,
    },
];

pub const AGY_MODELS: [&str; 4] = [
    "gemini-4-neon",
    "gemini-4-carbon",
    "gemini-4-hydrogen",
    "gemini-helium",
];

pub fn split_agy_slug(model: &str) -> Option<(&'static AgyModelSpec, Option<&'static str>)> {
    let trimmed = model.trim();
    for spec in &AGY_MODEL_SPECS {
        if trimmed == spec.id {
            return Some((spec, None));
        }
        if let Some(rest) = trimmed
            .strip_prefix(spec.id)
            .and_then(|s| s.strip_prefix('-'))
        {
            if let Some(&effort) = spec.efforts.iter().find(|&&level| level == rest) {
                return Some((spec, Some(effort)));
            }
        }
    }
    None
}

pub fn agy_model_spec(model: &str) -> Option<&'static AgyModelSpec> {
    split_agy_slug(model).map(|(spec, _)| spec)
}

pub fn is_agy_model(model: &str) -> bool {
    agy_model_spec(model).is_some()
}
pub const OPENCODE_BACKEND_KEY: &str = "opencode-go";
pub const TYPESAFE_BACKEND_KEY: &str = "typesafe";
pub const ACTUAL_BACKEND_KEY: &str = "actual";
pub const INFERENCE_BACKEND_KEY: &str = "inference";
pub const CLAUDE_FAMILY_BACKEND: &str = "claude";
pub const CODEX_BACKEND: &str = "codex";
const CODEX_MODEL_PREFIXES: &[&str] = &["codex-mini", "gpt-5", "gpt-6"];

pub fn backend_for_model(model: &str) -> Option<&'static str> {
    let lower = model.to_lowercase();
    // WHY: an Ollama tag can contain a slash (`hf.co/user/model`), and this rule
    // reads it as an OpenRouter id; atomic `{backend, model}` selections bypass it.
    if lower == "openrouter/auto" || lower.starts_with('~') || lower.contains('/') {
        return Some("openrouter");
    }
    for prefix in CODEX_MODEL_PREFIXES {
        if lower.starts_with(prefix) {
            return Some("codex");
        }
    }
    None
}

pub fn resolved_backend_for_model(model: &str) -> &'static str {
    backend_for_model(model).unwrap_or(CLAUDE_FAMILY_BACKEND)
}

#[derive(Debug, Clone, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(from = "String", into = "String")]
pub enum Modality {
    Text,
    Image,
    Audio,
    Video,
    File,
    Embeddings,
    Other(String),
}

impl Modality {
    pub fn as_str(&self) -> &str {
        match self {
            Self::Text => "text",
            Self::Image => "image",
            Self::Audio => "audio",
            Self::Video => "video",
            Self::File => "file",
            Self::Embeddings => "embeddings",
            Self::Other(value) => value,
        }
    }
}

impl From<&str> for Modality {
    fn from(value: &str) -> Self {
        match value {
            "text" => Self::Text,
            "image" => Self::Image,
            "audio" => Self::Audio,
            "video" => Self::Video,
            "file" => Self::File,
            "embeddings" => Self::Embeddings,
            other => Self::Other(other.to_string()),
        }
    }
}

impl From<String> for Modality {
    fn from(value: String) -> Self {
        Self::from(value.as_str())
    }
}

impl From<Modality> for String {
    fn from(value: Modality) -> Self {
        match value {
            Modality::Other(value) => value,
            known => known.as_str().to_string(),
        }
    }
}

impl fmt::Display for Modality {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Modalities {
    #[serde(default)]
    pub input: Vec<Modality>,
    #[serde(default)]
    pub output: Vec<Modality>,
}

impl Modalities {
    pub fn outputs(&self, modality: &Modality) -> bool {
        self.output.contains(modality)
    }
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Deserialize)]
pub struct ListedArchitecture {
    #[serde(default)]
    pub input_modalities: Option<Vec<Modality>>,
    #[serde(default)]
    pub output_modalities: Option<Vec<Modality>>,
}

impl ListedArchitecture {
    pub fn modalities(&self) -> Option<Modalities> {
        if self.input_modalities.is_none() && self.output_modalities.is_none() {
            return None;
        }
        Some(Modalities {
            input: self.input_modalities.clone().unwrap_or_default(),
            output: self.output_modalities.clone().unwrap_or_default(),
        })
    }

    pub fn embeds_only(&self) -> bool {
        self.output_modalities.as_deref() == Some(&[Modality::Embeddings])
    }
}

impl fmt::Display for Modalities {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let join = |side: &[Modality]| {
            if side.is_empty() {
                "?".to_string()
            } else {
                side.iter()
                    .map(Modality::as_str)
                    .collect::<Vec<_>>()
                    .join("+")
            }
        };
        write!(f, "{} → {}", join(&self.input), join(&self.output))
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum Wire {
    #[serde(rename = "openai-chat")]
    OpenAiChatCompletions,
    #[serde(rename = "anthropic-messages")]
    AnthropicMessages,
    #[serde(rename = "openai-responses")]
    OpenAiResponses,
    #[serde(rename = "openai-decisions")]
    OpenAiDecisions,
    #[serde(rename = "systemone")]
    SystemOne,
    #[serde(rename = "claude-stream-json")]
    ClaudeStreamJson,
    #[serde(rename = "codex-app-server")]
    CodexAppServer,
    #[serde(rename = "agy-acp")]
    AgyAcp,
    #[serde(rename = "openai-embeddings")]
    OpenAiEmbeddings,
    #[serde(rename = "cairn-embed")]
    CairnEmbed,
    #[serde(rename = "openrouter-images")]
    OpenRouterImages,
    #[serde(rename = "openai-images")]
    OpenAiImages,
    #[serde(rename = "elevenlabs-stream-input")]
    ElevenLabsStreamInput,
    #[serde(rename = "openai-speech")]
    OpenAiSpeech,
}

impl Wire {
    pub fn spawns_process_per_call(self) -> bool {
        match self {
            Self::ClaudeStreamJson | Self::AgyAcp => true,
            Self::CodexAppServer => false,
            Self::OpenAiChatCompletions
            | Self::AnthropicMessages
            | Self::OpenAiResponses
            | Self::OpenAiDecisions
            | Self::SystemOne
            | Self::OpenAiEmbeddings
            | Self::CairnEmbed
            | Self::OpenRouterImages
            | Self::OpenAiImages
            | Self::ElevenLabsStreamInput
            | Self::OpenAiSpeech => false,
        }
    }

    pub fn as_str(self) -> &'static str {
        match self {
            Self::OpenAiChatCompletions => "openai-chat",
            Self::AnthropicMessages => "anthropic-messages",
            Self::OpenAiResponses => "openai-responses",
            Self::OpenAiDecisions => "openai-decisions",
            Self::SystemOne => "systemone",
            Self::ClaudeStreamJson => "claude-stream-json",
            Self::CodexAppServer => "codex-app-server",
            Self::AgyAcp => "agy-acp",
            Self::OpenAiEmbeddings => "openai-embeddings",
            Self::CairnEmbed => "cairn-embed",
            Self::OpenRouterImages => "openrouter-images",
            Self::OpenAiImages => "openai-images",
            Self::ElevenLabsStreamInput => "elevenlabs-stream-input",
            Self::OpenAiSpeech => "openai-speech",
        }
    }
}

impl fmt::Display for Wire {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SegmentCapabilities {
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub supports_segments: bool,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub segment_codecs: Vec<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub segment_frames: Vec<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "verb", rename_all = "lowercase")]
pub enum Verb {
    Complete(SegmentCapabilities),
    Session,
    Decide(DecideCapabilities),
    Embed(EmbeddingCapabilities),
    Image(ImageCapabilities),
    Speak(SpeechCapabilities),
}

impl Verb {
    pub fn kind(&self) -> VerbKind {
        match self {
            Self::Complete(_) => VerbKind::Complete,
            Self::Session => VerbKind::Session,
            Self::Decide(_) => VerbKind::Decide,
            Self::Embed(_) => VerbKind::Embed,
            Self::Image(_) => VerbKind::Image,
            Self::Speak(_) => VerbKind::Speak,
        }
    }

    pub fn decide(&self) -> Option<&DecideCapabilities> {
        match self {
            Self::Decide(capabilities) => Some(capabilities),
            _ => None,
        }
    }

    pub fn image(&self) -> Option<&ImageCapabilities> {
        match self {
            Self::Image(capabilities) => Some(capabilities),
            _ => None,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum VerbKind {
    Complete,
    Session,
    Decide,
    Image,
    Speak,
    Embed,
}

impl VerbKind {
    pub const ALL: [VerbKind; 6] = [
        Self::Complete,
        Self::Session,
        Self::Decide,
        Self::Embed,
        Self::Image,
        Self::Speak,
    ];

    pub fn as_str(self) -> &'static str {
        match self {
            Self::Complete => "complete",
            Self::Session => "session",
            Self::Decide => "decide",
            Self::Embed => "embed",
            Self::Image => "image",
            Self::Speak => "speak",
        }
    }

    pub fn parse(value: &str) -> Option<Self> {
        Self::ALL.into_iter().find(|kind| kind.as_str() == value)
    }
}

impl fmt::Display for VerbKind {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ServedVerb {
    #[serde(flatten)]
    pub verb: Verb,
    pub wire: Wire,
}

impl ServedVerb {
    pub fn conversation(wire: Wire) -> Vec<ServedVerb> {
        vec![
            ServedVerb {
                verb: Verb::Complete(SegmentCapabilities::default()),
                wire,
            },
            ServedVerb {
                verb: Verb::Session,
                wire,
            },
        ]
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Price {
    pub meter: Meter,
    pub usd: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ModelPricing {
    #[serde(default)]
    pub prices: Vec<Price>,
    #[serde(default)]
    pub unplaced: BTreeMap<String, String>,
}

impl ModelPricing {
    pub fn usd_per(
        &self,
        charge: Charge,
        modality: Option<&Modality>,
        unit: BillingUnit,
    ) -> Option<&str> {
        self.prices
            .iter()
            .find(|price| {
                price.meter.charge == charge
                    && price.meter.modality.as_ref() == modality
                    && price.meter.unit == unit
            })
            .map(|price| price.usd.as_str())
    }

    pub fn price(&self, usage: &MeteredUsage) -> Option<f64> {
        let mut total = 0.0;
        let mut measured = false;
        for measure in &usage.measures {
            let meter = &measure.meter;
            if meter.charge == Charge::Reasoning {
                continue;
            }
            measured = true;
            if measure.quantity == 0 {
                continue;
            }
            let usd = self
                .usd_per(meter.charge, meter.modality.as_ref(), meter.unit)
                .or_else(|| {
                    meter
                        .modality
                        .as_ref()
                        .and_then(|_| self.usd_per(meter.charge, None, meter.unit))
                })?
                .parse::<f64>()
                .ok()?;
            total += usd * measure.quantity as f64;
        }
        measured.then_some(total)
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct DiscoveredReasoningEffort {
    pub reasoning_effort: String,
    pub description: Option<String>,
}

// WHY: load state changes between reads, so it is attached when the catalog is
// read and never stored with discovery.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(
    tag = "state",
    rename_all = "camelCase",
    rename_all_fields = "camelCase"
)]
pub enum ModelAvailability {
    Loaded {
        pool: String,
    },
    Loadable {
        pool: String,
        expected_load_ms: Option<u64>,
    },
    Loading {
        pool: String,
        expected_load_ms: Option<u64>,
        elapsed_ms: u64,
    },
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct DiscoveredModel {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub availability: Option<ModelAvailability>,
    #[serde(default, skip_serializing_if = "std::collections::BTreeMap::is_empty")]
    pub availability_by_verb: std::collections::BTreeMap<VerbKind, ModelAvailability>,
    pub id: String,
    pub model: String,
    pub display_name: String,
    pub description: Option<String>,
    #[serde(default)]
    pub hidden: bool,
    #[serde(default)]
    pub is_default: bool,
    pub default_reasoning_effort: Option<String>,
    #[serde(default)]
    pub supported_reasoning_efforts: Vec<DiscoveredReasoningEffort>,
    #[serde(default)]
    pub context_window: Option<i64>,
    #[serde(default)]
    pub canonical_slug: Option<String>,
    #[serde(default)]
    pub serving_account_ids: Vec<String>,
    #[serde(default)]
    pub pricing: Option<ModelPricing>,
    #[serde(default)]
    pub supported_parameters: Vec<String>,
    #[serde(default)]
    pub router: bool,
    #[serde(default)]
    pub modalities: Option<Modalities>,
    #[serde(default)]
    pub serves: Option<Vec<ServedVerb>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub tokenizer: Option<crate::tokenizers::TokenizerRef>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub maker: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct ProviderOptionDescriptor {
    pub key: ProviderOptionKey,
    pub label: String,
    pub kind: OptionKind,
    #[serde(default)]
    pub choices: Vec<OptionChoice>,
    pub default: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct OptionChoice {
    pub value: String,
    pub label: String,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub enum ProviderOptionKey {
    ReasoningEffort,
    FastMode,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "lowercase")]
pub enum OptionKind {
    Enum,
    Boolean,
    String,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct ProviderModelCatalog {
    pub backend: String,
    pub models: Vec<DiscoveredModel>,
    #[serde(default)]
    pub options: Vec<ProviderOptionDescriptor>,
    pub refreshed_at: Option<i64>,
    pub error: Option<String>,
}

pub const CLAUDE_LONG_WINDOW: i64 = 1_000_000;
const CLAUDE_DEFAULT_WINDOW: i64 = 200_000;

// WHY: CLI 2.1.220 reports 200k for every id and resolves bare aliases to older
// generations, while 2.1.302 reports 1M for 5.x. Answer 1M only where every
// observed CLI agrees or the name proves a new CLI.
pub fn claude_context_window(model: &str) -> i64 {
    let model = model.to_ascii_lowercase();
    if model.ends_with("[1m]") || model == "opus" {
        return CLAUDE_LONG_WINDOW;
    }
    match claude_generation(&model) {
        Some(generation) if generation >= (5, 1) => CLAUDE_LONG_WINDOW,
        _ => CLAUDE_DEFAULT_WINDOW,
    }
}

pub fn claude_generation(model: &str) -> Option<(u32, u32)> {
    let model = model.to_ascii_lowercase();
    let rest = ["opus", "sonnet", "haiku", "fable"]
        .iter()
        .find_map(|family| model.split_once(&format!("{family}-")))
        .map(|(_, rest)| rest)?;
    let version = |part: &str| {
        (1..=2)
            .contains(&part.len())
            .then(|| part.parse::<u32>().ok())
            .flatten()
    };
    let mut parts = rest.split(['-', '.', '[']);
    let major = version(parts.next()?)?;
    let minor = parts.next().and_then(version).unwrap_or(0);
    Some((major, minor))
}

pub fn claude_reported_context_window(
    model_usage: &serde_json::Value,
    resolved_model: Option<&str>,
) -> Option<i64> {
    let usage = model_usage.as_object()?;
    let entry = resolved_model
        .and_then(|model| usage.get(model))
        .or_else(|| {
            let mut entries = usage.values();
            entries.next().filter(|_| entries.next().is_none())
        })?;
    entry
        .get("contextWindow")
        .and_then(serde_json::Value::as_i64)
        .filter(|window| *window > 0)
}

pub fn claude_session_window(
    reported_window: Option<i64>,
    resolved_model: Option<&str>,
    selected_model: Option<&str>,
) -> Option<i64> {
    reported_window.or_else(|| resolved_model.or(selected_model).map(claude_context_window))
}

// WHY: aliases stay unversioned because the CLI decides what `opus` means.
pub fn claude_models() -> Vec<DiscoveredModel> {
    [
        ("haiku", "Fast Claude alias", false),
        ("sonnet", "Balanced Claude alias", true),
        ("opus", "High-capability Claude alias", false),
        ("fable", "Most capable Claude alias", false),
    ]
    .into_iter()
    .map(|(alias, description, is_default)| DiscoveredModel {
        maker: None,
        id: alias.to_string(),
        model: alias.to_string(),
        display_name: alias.to_string(),
        description: Some(description.to_string()),
        hidden: false,
        is_default,
        default_reasoning_effort: None,
        supported_reasoning_efforts: vec![],
        context_window: Some(claude_context_window(alias)),
        canonical_slug: None,
        serving_account_ids: Vec::new(),
        pricing: None,
        supported_parameters: Vec::new(),
        router: false,
        modalities: None,
        serves: None,
        availability: None,
        availability_by_verb: Default::default(),
        tokenizer: None,
    })
    .collect()
}

pub fn context_window(
    provider: &str,
    model: Option<&str>,
    discovered: &[DiscoveredModel],
) -> Option<i64> {
    if provider.eq_ignore_ascii_case(CLAUDE_FAMILY_BACKEND) {
        return model.map(claude_context_window);
    }
    if provider.eq_ignore_ascii_case(AGY_BACKEND_KEY) {
        if let Some(window) = model
            .and_then(agy_model_spec)
            .map(|spec| spec.context_window)
        {
            return Some(window);
        }
    }
    if !is_supported(&provider.to_ascii_lowercase()) {
        return None;
    }
    let model = model?;
    discovered
        .iter()
        .find(|entry| entry.model == model || entry.id == model)
        .and_then(|entry| entry.context_window)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::decision::MeasuredBy;

    #[test]
    fn a_modality_is_its_plain_string_and_an_unknown_one_is_kept_verbatim() {
        let modalities: Modalities = serde_json::from_value(serde_json::json!({
            "input": ["text", "image", "hologram"],
            "output": ["text"]
        }))
        .unwrap();
        assert_eq!(
            modalities.input,
            vec![
                Modality::Text,
                Modality::Image,
                Modality::Other("hologram".into())
            ]
        );
        assert_eq!(
            serde_json::to_value(&modalities).unwrap(),
            serde_json::json!({"input": ["text", "image", "hologram"], "output": ["text"]})
        );
    }

    #[test]
    fn a_served_verb_is_one_flat_object_naming_its_verb_and_wire() {
        let served = ServedVerb::conversation(Wire::AnthropicMessages);
        let json = serde_json::to_value(&served).unwrap();
        assert_eq!(
            json,
            serde_json::json!([
                {"verb": "complete", "wire": "anthropic-messages"},
                {"verb": "session", "wire": "anthropic-messages"}
            ])
        );
        assert_eq!(
            serde_json::from_value::<Vec<ServedVerb>>(json).unwrap(),
            served
        );
        let mounted = ServedVerb {
            verb: Verb::Complete(SegmentCapabilities {
                supports_segments: true,
                segment_codecs: vec!["rht_lm_k3v2".into()],
                segment_frames: vec!["inkling-file-v1".into()],
            }),
            wire: Wire::OpenAiChatCompletions,
        };
        let json = serde_json::to_value(&mounted).unwrap();
        assert_eq!(
            json,
            serde_json::json!({"verb": "complete", "wire": "openai-chat",
                "supportsSegments": true, "segmentCodecs": ["rht_lm_k3v2"],
                "segmentFrames": ["inkling-file-v1"]})
        );
        assert_eq!(serde_json::from_value::<ServedVerb>(json).unwrap(), mounted);
        let decide = ServedVerb {
            verb: Verb::Decide(DecideCapabilities::measured(MeasuredBy::Logprobs)),
            wire: Wire::SystemOne,
        };
        let json = serde_json::to_value(&decide).unwrap();
        assert_eq!(
            json,
            serde_json::json!({"verb": "decide", "measuredBy": "logprobs", "wire": "systemone"})
        );
        assert_eq!(serde_json::from_value::<ServedVerb>(json).unwrap(), decide);
        let capable = ServedVerb {
            verb: Verb::Decide(DecideCapabilities {
                supports_segments: true,
                supports_post_context_adapters: true,
                segment_codecs: vec!["codec-a".into()],
                segment_frames: vec!["frame/1".into()],
                ..DecideCapabilities::measured(MeasuredBy::Logprobs)
            }),
            wire: Wire::SystemOne,
        };
        let json = serde_json::to_value(&capable).unwrap();
        assert_eq!(
            json,
            serde_json::json!({"verb": "decide", "measuredBy": "logprobs",
                "supportsSegments": true, "supportsPostContextAdapters": true,
                "segmentCodecs": ["codec-a"], "segmentFrames": ["frame/1"], "wire": "systemone"})
        );
        assert_eq!(serde_json::from_value::<ServedVerb>(json).unwrap(), capable);
        let needs = crate::decision::DecideNeeds {
            segments: true,
            images: true,
            adapters: true,
            ..Default::default()
        };
        assert_eq!(
            capable.verb.decide().unwrap().needs_unmet(&needs),
            ["supportsImages"]
        );
        for wire in [
            Wire::OpenAiChatCompletions,
            Wire::AnthropicMessages,
            Wire::OpenAiResponses,
            Wire::OpenAiDecisions,
            Wire::SystemOne,
            Wire::ClaudeStreamJson,
            Wire::CodexAppServer,
            Wire::OpenAiEmbeddings,
            Wire::CairnEmbed,
            Wire::OpenRouterImages,
            Wire::OpenAiImages,
            Wire::ElevenLabsStreamInput,
            Wire::OpenAiSpeech,
        ] {
            assert_eq!(serde_json::to_value(wire).unwrap(), wire.as_str());
        }
        for kind in VerbKind::ALL {
            assert_eq!(VerbKind::parse(kind.as_str()), Some(kind));
        }
        assert_eq!(VerbKind::parse("speech"), None);
    }

    #[test]
    fn an_image_verb_flattens_its_capabilities_beside_its_tag_and_wire() {
        let served = ServedVerb {
            verb: Verb::Image(ImageCapabilities::openai_images_minimal()),
            wire: Wire::OpenAiImages,
        };
        let json = serde_json::to_value(&served).unwrap();
        assert_eq!(json["verb"], "image");
        assert_eq!(json["wire"], "openai-images");
        assert_eq!(json["maxCount"], 1);
        assert_eq!(json["shape"]["auto"], true);
        assert_eq!(serde_json::from_value::<ServedVerb>(json).unwrap(), served);
    }

    #[test]
    fn an_embed_verb_flattens_its_capabilities_beside_verb_and_wire() {
        let served = ServedVerb {
            verb: Verb::Embed(EmbeddingCapabilities::cairn_gateway()),
            wire: Wire::CairnEmbed,
        };
        let json = serde_json::to_value(&served).unwrap();
        assert_eq!(
            json,
            serde_json::json!({
                "verb": "embed",
                "nativeDims": 1536,
                "widths": "nativeOnly",
                "purpose": "native",
                "limits": {"maxTexts": 96, "maxChars": 48000},
                "wire": "cairn-embed"
            })
        );
        assert_eq!(serde_json::from_value::<ServedVerb>(json).unwrap(), served);
        assert_eq!(
            Modality::from("embeddings"),
            Modality::Embeddings,
            "OpenRouter's embedding output is a known modality"
        );
    }

    #[test]
    fn the_gateway_descriptor_is_never_a_shipped_backend() {
        assert!(descriptor(CAIRN_GATEWAY_KEY).is_none());
        assert!(!is_supported(CAIRN_GATEWAY_KEY));
    }

    #[test]
    fn a_speech_verb_flattens_its_capabilities_beside_its_wire() {
        use crate::speech::{AudioFormat, InputStreaming, StyleControl};
        let served = ServedVerb {
            verb: Verb::Speak(SpeechCapabilities {
                input: InputStreaming::Native,
                formats: vec![AudioFormat::pcm(16_000)],
                speed: None,
                style: StyleControl::None,
            }),
            wire: Wire::ElevenLabsStreamInput,
        };
        let json = serde_json::to_value(&served).unwrap();
        assert_eq!(
            json,
            serde_json::json!({
                "verb": "speak",
                "input": "native",
                "formats": [{"encoding": "pcm-s16le", "sampleRate": 16000}],
                "style": "none",
                "wire": "elevenlabs-stream-input"
            })
        );
        assert_eq!(serde_json::from_value::<ServedVerb>(json).unwrap(), served);
    }

    #[test]
    fn a_price_is_found_on_exactly_its_meter() {
        let pricing = ModelPricing {
            prices: vec![
                Price {
                    meter: Meter::tokens(Charge::Output),
                    usd: "0.000012".into(),
                },
                Price {
                    meter: Meter {
                        charge: Charge::Output,
                        modality: Some(Modality::Image),
                        unit: BillingUnit::Tokens,
                    },
                    usd: "0.00003".into(),
                },
            ],
            unplaced: BTreeMap::new(),
        };
        assert_eq!(
            pricing.usd_per(Charge::Output, None, BillingUnit::Tokens),
            Some("0.000012")
        );
        assert_eq!(
            pricing.usd_per(Charge::Output, Some(&Modality::Image), BillingUnit::Tokens),
            Some("0.00003")
        );
        assert_eq!(
            pricing.usd_per(Charge::Output, Some(&Modality::Image), BillingUnit::Images),
            None
        );
        assert_eq!(
            pricing.usd_per(Charge::Input, None, BillingUnit::Tokens),
            None
        );
    }

    fn provider(account_id: &str, name: &str) -> CustomProvider {
        CustomProvider {
            account_id: account_id.to_string(),
            display_name: name.to_string(),
        }
    }

    #[test]
    fn a_custom_key_round_trips_through_its_account_id() {
        let key = custom_key("acc_7f3a-9c21");
        assert_eq!(key, "custom:acc_7f3a-9c21");
        assert_eq!(custom_account_id(&key), Some("acc_7f3a-9c21"));
    }

    #[test]
    fn a_malformed_custom_key_is_not_a_custom_provider() {
        for key in [
            "custom:",
            "custom",
            "custom:acc 1",
            "custom:acc/1",
            "custom:acc:1",
            "claude",
        ] {
            assert_eq!(custom_account_id(key), None, "for {key}");
        }
    }

    #[test]
    fn every_well_formed_custom_key_is_supported_even_once_removed() {
        assert!(is_supported("custom:acc_never_configured"));
        assert!(!is_supported("custom:"));
    }

    #[test]
    fn shipped_keys_never_include_a_workspaces_own_providers() {
        assert!(supported_keys().all(|key| custom_account_id(key).is_none()));
    }

    #[test]
    fn a_workspace_catalog_is_the_shipped_list_plus_its_own_providers() {
        let catalog = workspace_catalog(&[provider("acc_1", "DGX Spark")]);
        assert_eq!(catalog.len(), PROVIDER_CATALOG.len() + 1);
        assert_eq!(catalog[0].key, PROVIDER_CATALOG[0].key);
    }

    #[test]
    fn ordering_puts_custom_providers_after_shipped_ones_in_the_order_given() {
        let ordered = in_catalog_order(["custom:acc_zeta", "ollama", "custom:acc_alpha", "claude"]);
        assert_eq!(
            ordered,
            vec![
                "claude".to_string(),
                "ollama".to_string(),
                "custom:acc_zeta".to_string(),
                "custom:acc_alpha".to_string(),
            ]
        );
    }

    #[test]
    fn every_descriptor_has_a_unique_key_and_setup_story() {
        let mut keys: Vec<&str> = supported_keys().collect();
        let count = keys.len();
        keys.sort();
        keys.dedup();
        assert_eq!(keys.len(), count, "provider keys must be unique");
    }

    #[test]
    fn catalog_order_survives_arbitrary_input_order_and_keeps_unknowns() {
        let ordered = in_catalog_order(["ollama", "zeta", "claude", "claude", "openrouter"]);
        assert_eq!(ordered, vec!["claude", "openrouter", "ollama", "zeta"]);
    }

    #[test]
    fn antigravity_is_an_opt_in_subscription_never_inferred_from_a_name() {
        let agy = descriptor(AGY_BACKEND_KEY).expect("shipped");
        assert_eq!(agy.display_name, "Antigravity");
        assert_eq!(agy.api_provider, Some(ApiProvider::Agy));
        assert!(agy.opt_in && !agy.built_in && !agy.supports_mcp_install);
        assert_eq!(agy.effort, AGY_EFFORT);
        for slug in [
            "gemini-4-neon",
            "gemini-4-carbon",
            "gemini-4-hydrogen",
            "gemini-4-neon-low",
            "gemini-4-neon-medium",
            "gemini-4-neon-high",
            "gemini-4-neon-xhigh",
            "gemini-4-carbon-low",
            "gemini-4-carbon-medium",
            "gemini-4-carbon-high",
            "gemini-4-hydrogen-low",
            "gemini-4-hydrogen-medium",
            "gemini-4-hydrogen-high",
            "gemini-4-hydrogen-xhigh",
            "gemini-helium",
            "gemini-helium-low",
            "gemini-helium-medium",
            "gemini-helium-high",
            "gemini-helium-xhigh",
        ] {
            assert_eq!(backend_for_model(slug), None, "{slug}");
            assert!(is_agy_model(slug), "{slug}");
            assert_eq!(
                context_window(AGY_BACKEND_KEY, Some(slug), &[]),
                Some(AGY_GEMINI_4_CONTEXT_WINDOW),
                "{slug}"
            );
        }
        assert!(!is_agy_model("gemini-4-carbon-xhigh"));
        assert!(PROVIDER_CATALOG
            .iter()
            .filter(|entry| entry.key != AGY_BACKEND_KEY)
            .all(|entry| entry.api_provider.is_some() && !entry.opt_in));
    }

    #[test]
    fn supported_is_not_a_claim_about_enablement() {
        assert!(is_supported("ollama"));
        assert!(!is_supported("not-a-provider"));
    }

    #[test]
    fn claude_context_window_is_the_window_every_observed_cli_grants() {
        assert_eq!(claude_context_window("claude-fable-5-1"), 1_000_000);
        assert_eq!(claude_context_window("claude-opus-5-6"), 1_000_000);
        assert_eq!(claude_context_window("claude-sonnet-5-6"), 1_000_000);
        assert_eq!(claude_context_window("claude-opus-4-6"), 200_000);
        assert_eq!(claude_context_window("claude-opus-5"), 200_000);
        assert_eq!(claude_context_window("claude-opus-5[1m]"), 1_000_000);
        assert_eq!(claude_context_window("opus"), 1_000_000);
        assert_eq!(claude_context_window("sonnet"), 200_000);
    }

    #[test]
    fn claude_generation_reads_the_version_after_the_family() {
        assert_eq!(claude_generation("claude-haiku-5-5"), Some((5, 5)));
        assert_eq!(claude_generation("claude-opus-5-5[1m]"), Some((5, 5)));
        assert_eq!(claude_generation("claude-opus-5-6"), Some((5, 6)));
        assert_eq!(claude_generation("claude-sonnet-5-6[1m]"), Some((5, 6)));
        assert_eq!(claude_generation("claude-fable-5-1"), Some((5, 1)));
        assert_eq!(claude_generation("claude-opus-5"), Some((5, 0)));
        assert_eq!(
            claude_generation("Claude-Sonnet-4-5-20250929"),
            Some((4, 5))
        );
        assert_eq!(claude_generation("claude-opus-4-20250514"), Some((4, 0)));
        assert_eq!(claude_generation("claude-opus-4.1"), Some((4, 1)));
        assert_eq!(claude_generation("opus"), None);
        assert_eq!(claude_generation("claude-3-5-sonnet-20241022"), None);
    }

    #[test]
    fn the_reported_window_is_the_resolved_models_entry() {
        // WHY: the fixture shape is copied from a CLI 2.1.302 result event.
        let usage = serde_json::json!({
            "claude-opus-5-5[1m]": {"contextWindow": 1_000_000, "maxOutputTokens": 128_000},
            "claude-haiku-4-5-20251001": {"contextWindow": 200_000}
        });
        assert_eq!(
            claude_reported_context_window(&usage, Some("claude-opus-5-5[1m]")),
            Some(1_000_000)
        );
        assert_eq!(
            claude_reported_context_window(&usage, Some("claude-haiku-4-5-20251001")),
            Some(200_000)
        );
        assert_eq!(claude_reported_context_window(&usage, Some("other")), None);
        assert_eq!(claude_reported_context_window(&usage, None), None);

        let single = serde_json::json!({"claude-haiku-5-5": {"contextWindow": 1_000_000}});
        assert_eq!(
            claude_reported_context_window(&single, Some("haiku")),
            Some(1_000_000)
        );
        assert_eq!(
            claude_reported_context_window(&single, None),
            Some(1_000_000)
        );

        let no_window = serde_json::json!({"claude-sonnet-5": {"inputTokens": 1}});
        assert_eq!(claude_reported_context_window(&no_window, None), None);
        let zero = serde_json::json!({"claude-sonnet-5": {"contextWindow": 0}});
        assert_eq!(claude_reported_context_window(&zero, None), None);
        assert_eq!(
            claude_reported_context_window(&serde_json::Value::Null, None),
            None
        );
    }

    #[test]
    fn a_claude_session_window_prefers_the_cli_report_then_the_resolved_model() {
        assert_eq!(
            claude_session_window(Some(200_000), Some("claude-haiku-5-5"), Some("haiku")),
            Some(200_000)
        );
        assert_eq!(
            claude_session_window(None, Some("claude-haiku-5-5"), Some("haiku")),
            Some(1_000_000)
        );
        assert_eq!(
            claude_session_window(None, Some("claude-haiku-4-5-20251001"), Some("haiku")),
            Some(200_000)
        );
        assert_eq!(
            claude_session_window(None, None, Some("sonnet")),
            Some(200_000)
        );
        assert_eq!(claude_session_window(None, None, None), None);
    }

    #[test]
    fn shipped_claude_models_carry_their_windows_and_one_default() {
        let models = claude_models();
        assert_eq!(models.iter().filter(|m| m.is_default).count(), 1);
    }

    fn discovered(id: &str, window: Option<i64>) -> DiscoveredModel {
        let mut model = claude_models().remove(0);
        model.id = id.to_string();
        model.model = id.to_string();
        model.context_window = window;
        model
    }

    #[test]
    fn context_window_reads_claude_from_its_plans_and_others_from_discovery() {
        assert_eq!(context_window("Claude", Some("opus"), &[]), Some(1_000_000));
        assert_eq!(context_window("claude", None, &[]), None);
        let found = [discovered("qwen3:32b", Some(40_960))];
        assert_eq!(
            context_window("ollama", Some("qwen3:32b"), &found),
            Some(40_960)
        );
        assert_eq!(context_window("ollama", Some("missing"), &found), None);
        assert_eq!(context_window("ollama", None, &found), None);
        assert_eq!(context_window("gemini", Some("qwen3:32b"), &found), None);
        assert_eq!(
            context_window("custom:acc_1", Some("qwen3:32b"), &found),
            Some(40_960)
        );
    }
}
