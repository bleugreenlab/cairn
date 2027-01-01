mod account_secrets;
pub mod crypto;
mod handle;
mod plan;
mod provider_migration;
mod routing;
pub mod sign_in;
pub mod store;

pub use cairn_secret_store::{
    lease, unsaved_renewal, CredentialAccess, Expected, Locator, Provenance, SecretRef, SlotKind,
    SlotMeta, SlotState, SlotValue, StoreError, Unavailable, Via,
};

pub use account_secrets::{
    account_secrets, install_account_secrets, AccountSecrets, AccountSlotSnapshot, LoginError,
};
pub use cairn_models_types::usage::{AccountHold, AccountHoldKind};
pub use cairn_models_types::ApiProvider;
pub use handle::{ChangeListener, CredentialStoreHandle};
pub use plan::{jwt_claims, subscription_plan};
pub use provider_migration::{
    provider_locator, provider_slot, ProvenanceSource, ProviderCredentialSource,
};
pub use sign_in::{SignInExpiry, SignInExpirySource, SignInStage};

use cairn_models_types::image::ImageCapabilities;
use serde::{Deserialize, Serialize};

#[derive(Debug, Clone)]
pub struct ProviderCredentials<S = String> {
    pub claude_auth: Option<ClaudeAuth<S>>,
    pub codex_auth: Option<CodexAuth<S>>,
    pub github_token: Option<S>,
}

#[derive(Debug, Clone, Serialize, PartialEq)]
#[serde(rename_all = "camelCase")]
pub struct RoutedAccountDiagnostic {
    pub account_id: String,
    pub auth_type: String,
    pub project_id: Option<String>,
    pub compatible_backends: Vec<String>,
    pub blocked_until: Option<i64>,
    pub live_windows: Vec<cairn_models_types::usage::ProviderUsageWindow>,
    pub rejection: Option<String>,
    pub cause: Option<RejectionCause>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum RejectionCause {
    OutOfScope,
    OtherAccountSelected,
    Excluded,
    NotRoutable,
    IncompatibleBackend,
    SignedOut,
    Held,
    Blocked,
    NoHeadroom,
}

impl RejectionCause {
    pub fn is_supply(self) -> bool {
        matches!(self, Self::Held | Self::Blocked | Self::NoHeadroom)
    }
}

#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub struct CustomSampling {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub repetition_penalty: Option<f64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub temperature: Option<f64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub top_p: Option<f64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub top_k: Option<i64>,
}

impl CustomSampling {
    pub fn is_empty(&self) -> bool {
        self.repetition_penalty.is_none()
            && self.temperature.is_none()
            && self.top_p.is_none()
            && self.top_k.is_none()
    }
}

#[derive(Clone, Serialize, Deserialize)]
#[serde(tag = "type", content = "value", rename_all = "snake_case")]
pub enum ClaudeAuth<S = String> {
    ApiKey(S),
    ManagedProfile { account_id: String },
}

impl<S> std::fmt::Debug for ClaudeAuth<S> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            ClaudeAuth::ApiKey(_) => f.debug_tuple("ApiKey").field(&REDACTED).finish(),
            ClaudeAuth::ManagedProfile { account_id } => f
                .debug_struct("ManagedProfile")
                .field("account_id", account_id)
                .finish(),
        }
    }
}

impl ClaudeAuth {
    pub fn value(&self) -> &str {
        match self {
            ClaudeAuth::ApiKey(v) => v,
            ClaudeAuth::ManagedProfile { account_id } => account_id,
        }
    }
}

#[derive(Clone, Serialize, Deserialize)]
#[serde(tag = "type", content = "value", rename_all = "snake_case")]
pub enum CodexAuth<S = String> {
    ManagedLogin { account_id: String },
    ApiKey(S),
}

impl<S> std::fmt::Debug for CodexAuth<S> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            CodexAuth::ApiKey(_) => f.debug_tuple("ApiKey").field(&REDACTED).finish(),
            CodexAuth::ManagedLogin { account_id } => f
                .debug_struct("ManagedLogin")
                .field("account_id", account_id)
                .finish(),
        }
    }
}

impl CodexAuth {
    pub fn value(&self) -> &str {
        match self {
            CodexAuth::ApiKey(v) => v,
            CodexAuth::ManagedLogin { account_id } => account_id,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum AccountSource {
    Configured,
    Server,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ActualTargetKind {
    Local,
    Relay,
}

impl ActualTargetKind {
    pub fn as_str(self) -> &'static str {
        match self {
            ActualTargetKind::Local => "local",
            ActualTargetKind::Relay => "relay",
        }
    }
}

#[derive(Clone, Serialize, Deserialize)]
#[serde(tag = "type", bound(deserialize = "S: Deserialize<'de>"))]
pub enum ProviderAuth<S = String> {
    #[serde(rename = "agy_profile", rename_all = "camelCase")]
    AgyProfile { host_id: String },
    #[serde(rename = "api_key")]
    ApiKey { value: S },
    #[serde(rename = "oauth_token", alias = "o_auth_token")]
    OAuthToken { value: S },
    #[serde(rename = "base_url")]
    BaseUrl { url: String },
    #[serde(rename = "actual_target", rename_all = "camelCase")]
    ActualTarget {
        kind: ActualTargetKind,
        base_url: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        api_key: Option<S>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        cluster_id: Option<String>,
    },
    #[serde(rename = "claude_profile")]
    ClaudeProfile {
        #[serde(default, skip_serializing_if = "Option::is_none")]
        oauth: Option<S>,
    },
    #[serde(rename = "custom_endpoint", rename_all = "camelCase")]
    CustomEndpoint {
        base_url: String,
        protocol: CustomProtocol,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        api_key: Option<S>,
        #[serde(default, skip_serializing_if = "Vec::is_empty")]
        headers: Vec<CustomHeader<S>>,
        models: CustomModelPolicy,
        #[serde(default, skip_serializing_if = "CustomSampling::is_empty")]
        sampling: CustomSampling,
        #[serde(default = "default_custom_max_output_tokens")]
        max_output_tokens: i64,
        #[serde(default, skip_serializing_if = "Vec::is_empty")]
        embeddings: Vec<CustomEmbeddingModel>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        images: Option<Box<ImageCapabilities>>,
    },
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct CustomEmbeddingModel {
    pub id: String,
    pub dims: u32,
    #[serde(default)]
    pub widths: cairn_models_types::embedding::EmbeddingWidths,
}

const REDACTED: &str = "<redacted>";

impl<S> std::fmt::Debug for ProviderAuth<S> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let redacted = |secret: &Option<S>| secret.as_ref().map(|_| REDACTED);
        match self {
            ProviderAuth::AgyProfile { .. } => f.write_str("AgyProfile"),
            ProviderAuth::ApiKey { .. } => {
                f.debug_struct("ApiKey").field("value", &REDACTED).finish()
            }
            ProviderAuth::OAuthToken { .. } => f
                .debug_struct("OAuthToken")
                .field("value", &REDACTED)
                .finish(),
            ProviderAuth::BaseUrl { url } => f.debug_struct("BaseUrl").field("url", url).finish(),
            ProviderAuth::ActualTarget {
                kind,
                base_url,
                api_key,
                cluster_id,
            } => f
                .debug_struct("ActualTarget")
                .field("kind", kind)
                .field("base_url", base_url)
                .field("api_key", &redacted(api_key))
                .field("cluster_id", cluster_id)
                .finish(),
            ProviderAuth::ClaudeProfile { oauth } => f
                .debug_struct("ClaudeProfile")
                .field("oauth", &redacted(oauth))
                .finish(),
            ProviderAuth::CustomEndpoint {
                base_url,
                protocol,
                api_key,
                headers,
                models,
                sampling,
                max_output_tokens,
                embeddings,
                images,
            } => f
                .debug_struct("CustomEndpoint")
                .field("base_url", base_url)
                .field("protocol", protocol)
                .field("api_key", &redacted(api_key))
                .field(
                    "header_names",
                    &headers.iter().map(|h| h.name.as_str()).collect::<Vec<_>>(),
                )
                .field("models", models)
                .field("sampling", sampling)
                .field("max_output_tokens", max_output_tokens)
                .field("embeddings", embeddings)
                .field("images", images)
                .finish(),
        }
    }
}

pub const DEFAULT_CUSTOM_MAX_OUTPUT_TOKENS: i64 = 32_768;

fn default_custom_max_output_tokens() -> i64 {
    DEFAULT_CUSTOM_MAX_OUTPUT_TOKENS
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum CustomProtocol {
    #[serde(rename = "openai-chat")]
    OpenAiChatCompletions,
    #[serde(rename = "openai-decisions")]
    Decisions,
    #[serde(rename = "openai-images")]
    OpenAiImages,
    #[serde(rename = "openai-speech")]
    OpenAiSpeech,
    #[serde(rename = "elevenlabs")]
    ElevenLabs,
}

impl CustomProtocol {
    pub const ALL: [CustomProtocol; 5] = [
        Self::OpenAiChatCompletions,
        Self::Decisions,
        Self::OpenAiImages,
        Self::OpenAiSpeech,
        Self::ElevenLabs,
    ];

    pub fn as_str(self) -> &'static str {
        match self {
            CustomProtocol::OpenAiChatCompletions => "openai-chat",
            CustomProtocol::Decisions => "openai-decisions",
            CustomProtocol::OpenAiImages => "openai-images",
            CustomProtocol::OpenAiSpeech => "openai-speech",
            CustomProtocol::ElevenLabs => "elevenlabs",
        }
    }

    pub fn parse(value: &str) -> Option<Self> {
        Self::ALL
            .into_iter()
            .find(|protocol| protocol.as_str() == value)
    }

    pub fn is_speech(self) -> bool {
        matches!(self, Self::OpenAiSpeech | Self::ElevenLabs)
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CustomHeader<S = String> {
    pub name: String,
    pub value: S,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "mode", rename_all = "camelCase")]
pub enum CustomModelPolicy {
    Discover,
    Explicit { ids: Vec<String> },
}

impl CustomModelPolicy {
    pub fn mode_str(&self) -> &'static str {
        match self {
            CustomModelPolicy::Discover => "discover",
            CustomModelPolicy::Explicit { .. } => "explicit",
        }
    }
}

const RESERVED_CUSTOM_HEADERS: &[&str] =
    &["authorization", "content-type", "content-length", "host"];

// WHY: every Cairn process on the machine, including older builds, contends on these exact
// names; changing one lets two processes spend the same single-use refresh token.
pub fn account_lease_scope(provider: ApiProvider, account_id: &str) -> String {
    match provider {
        ApiProvider::Anthropic => format!("claude-oauth-{account_id}"),
        ApiProvider::OpenAI => format!("openai-oauth-{account_id}"),
        _ => format!("provider-account-{account_id}"),
    }
}

pub fn login_name<S>(account: &ProviderAccount<S>) -> String {
    let product = match account.api_provider {
        ApiProvider::Anthropic => "Claude",
        ApiProvider::OpenAI => "Codex",
        other => other.as_str(),
    };
    format!("{product} account {}", account.label)
}

// WHY: held for the whole of a Codex sign-in's save, because a new account has no lease of its own yet.
pub const CODEX_SIGN_IN_LEASE: &str = "openai-sign-in";

pub const API_KEY_FIELD: &str = "api_key";
pub const OAUTH_FIELD: &str = "oauth";

pub fn custom_header_field(name: &str) -> String {
    format!("header:{}", name.to_ascii_lowercase())
}

impl<S> ProviderAuth<S> {
    pub fn try_map_secrets<T, E>(
        self,
        mut map: impl FnMut(&str, S) -> Result<T, E>,
    ) -> Result<ProviderAuth<T>, E> {
        Ok(match self {
            Self::AgyProfile { host_id } => ProviderAuth::AgyProfile { host_id },
            Self::ApiKey { value } => ProviderAuth::ApiKey {
                value: map(API_KEY_FIELD, value)?,
            },
            Self::OAuthToken { value } => ProviderAuth::OAuthToken {
                value: map(OAUTH_FIELD, value)?,
            },
            Self::BaseUrl { url } => ProviderAuth::BaseUrl { url },
            Self::ActualTarget {
                kind,
                base_url,
                api_key,
                cluster_id,
            } => ProviderAuth::ActualTarget {
                kind,
                base_url,
                api_key: api_key.map(|value| map(API_KEY_FIELD, value)).transpose()?,
                cluster_id,
            },
            Self::ClaudeProfile { oauth } => ProviderAuth::ClaudeProfile {
                oauth: oauth.map(|value| map(OAUTH_FIELD, value)).transpose()?,
            },
            Self::CustomEndpoint {
                base_url,
                protocol,
                api_key,
                headers,
                models,
                sampling,
                max_output_tokens,
                embeddings,
                images,
            } => ProviderAuth::CustomEndpoint {
                base_url,
                protocol,
                api_key: api_key.map(|value| map(API_KEY_FIELD, value)).transpose()?,
                headers: headers
                    .into_iter()
                    .map(|CustomHeader { name, value }| {
                        let value = map(&custom_header_field(&name), value)?;
                        Ok(CustomHeader { name, value })
                    })
                    .collect::<Result<_, E>>()?,
                models,
                sampling,
                max_output_tokens,
                embeddings,
                images,
            },
        })
    }
}

impl ProviderAuth {
    pub fn base_url(value: &str) -> Result<Self, String> {
        let value = value.trim();
        let parsed = url::Url::parse(value)
            .map_err(|error| format!("invalid base URL '{value}': {error}"))?;
        if !matches!(parsed.scheme(), "http" | "https") {
            return Err(format!(
                "invalid base URL '{value}': expected http or https scheme"
            ));
        }
        Ok(Self::BaseUrl {
            url: parsed.to_string().trim_end_matches('/').to_string(),
        })
    }

    pub fn actual_target(
        kind: ActualTargetKind,
        base_url: &str,
        api_key: Option<&str>,
        cluster_id: Option<&str>,
    ) -> Result<Self, String> {
        let ProviderAuth::BaseUrl { url } = Self::base_url(base_url)? else {
            unreachable!("base_url constructs BaseUrl");
        };
        let api_key = api_key.map(str::trim).filter(|value| !value.is_empty());
        let cluster_id = cluster_id.map(str::trim).filter(|value| !value.is_empty());
        match kind {
            ActualTargetKind::Relay if api_key.is_none() => {
                return Err(
                    "an Actual Private Relay target needs an ac_ inference credential".to_string(),
                )
            }
            ActualTargetKind::Local if api_key.is_some() => {
                return Err(
                    "a local Actual instance takes no per-request credential; leave the key empty"
                        .to_string(),
                )
            }
            _ => {}
        }
        if kind == ActualTargetKind::Local && cluster_id.is_some() {
            return Err(
                "cluster pinning applies to Private Relay targets, not a local instance"
                    .to_string(),
            );
        }
        Ok(Self::ActualTarget {
            kind,
            base_url: url,
            api_key: api_key.map(str::to_string),
            cluster_id: cluster_id.map(str::to_string),
        })
    }

    pub fn custom_endpoint(
        base_url: &str,
        protocol: CustomProtocol,
        api_key: Option<&str>,
        headers: &[(String, String)],
        models: CustomModelPolicy,
        sampling: CustomSampling,
        max_output_tokens: i64,
    ) -> Result<Self, String> {
        if max_output_tokens <= 0 {
            return Err("maximum output tokens must be greater than zero".to_string());
        }
        if protocol == CustomProtocol::Decisions && matches!(models, CustomModelPolicy::Discover) {
            return Err(
                "list the decision model ids for a Decisions provider (for example typesafe-ai/jev); its model listing names chat models that cannot answer decisions"
                    .to_string(),
            );
        }
        if protocol == CustomProtocol::OpenAiImages && matches!(models, CustomModelPolicy::Discover)
        {
            return Err(
                "list the image model ids for an OpenAI Images provider (for example gpt-image-2); its model listing does not say which models draw images"
                    .to_string(),
            );
        }
        let raw = base_url.trim();
        let parsed = url::Url::parse(raw)
            .map_err(|error| format!("invalid endpoint URL '{raw}': {error}"))?;
        if !matches!(parsed.scheme(), "http" | "https") {
            return Err(format!(
                "invalid endpoint URL '{raw}': expected an http or https address"
            ));
        }
        if parsed.host_str().is_none_or(str::is_empty) {
            return Err(format!("invalid endpoint URL '{raw}': no host"));
        }
        if !parsed.username().is_empty() || parsed.password().is_some() {
            return Err(format!(
                "invalid endpoint URL '{raw}': put credentials in the API key field, not the URL"
            ));
        }
        if parsed.query().is_some() || parsed.fragment().is_some() {
            return Err(format!(
                "invalid endpoint URL '{raw}': give the API root, without a query string or fragment"
            ));
        }
        let path = parsed.path().trim_end_matches('/');
        let resolved = format!(
            "{}://{}{}",
            parsed.scheme(),
            parsed
                .host_str()
                .map(|host| match parsed.port() {
                    Some(port) => format!("{host}:{port}"),
                    None => host.to_string(),
                })
                .unwrap_or_default(),
            if path.is_empty() { "/v1" } else { path },
        );

        let api_key = api_key
            .map(str::trim)
            .filter(|value| !value.is_empty())
            .map(str::to_string);

        let mut seen: Vec<String> = Vec::new();
        let mut resolved_headers = Vec::with_capacity(headers.len());
        for (name, value) in headers {
            let name = name.trim();
            let value = value.trim();
            if name.is_empty() {
                return Err("a custom header needs a name".to_string());
            }
            let lowered = name.to_ascii_lowercase();
            if RESERVED_CUSTOM_HEADERS.contains(&lowered.as_str()) {
                return Err(format!(
                    "'{name}' is set by Cairn on every request and cannot be overridden\
                     {}",
                    if lowered == "authorization" {
                        "; use the API key field instead"
                    } else {
                        ""
                    }
                ));
            }
            if seen.contains(&lowered) {
                return Err(format!("header '{name}' is set twice"));
            }
            http::header::HeaderName::from_bytes(name.as_bytes())
                .map_err(|_| format!("'{name}' is not a valid header name"))?;
            http::header::HeaderValue::from_str(value).map_err(|_| {
                format!("the value for header '{name}' is not a valid header value")
            })?;
            seen.push(lowered);
            resolved_headers.push(CustomHeader {
                name: name.to_string(),
                value: value.to_string(),
            });
        }

        let models = match models {
            CustomModelPolicy::Discover => CustomModelPolicy::Discover,
            CustomModelPolicy::Explicit { ids } => {
                let mut resolved_ids: Vec<String> = Vec::with_capacity(ids.len());
                for id in ids {
                    let id = id.trim().to_string();
                    if id.is_empty() {
                        continue;
                    }
                    if !resolved_ids.contains(&id) {
                        resolved_ids.push(id);
                    }
                }
                if resolved_ids.is_empty() {
                    return Err(
                        "list at least one model id, or let Cairn discover them from the endpoint"
                            .to_string(),
                    );
                }
                CustomModelPolicy::Explicit { ids: resolved_ids }
            }
        };

        Ok(Self::CustomEndpoint {
            base_url: resolved,
            protocol,
            api_key,
            headers: resolved_headers,
            models,
            sampling,
            max_output_tokens,
            embeddings: Vec::new(),
            images: None,
        })
    }

    pub fn with_embedding_models(
        mut self,
        models: Vec<CustomEmbeddingModel>,
    ) -> Result<Self, String> {
        let mut resolved: Vec<CustomEmbeddingModel> = Vec::with_capacity(models.len());
        for model in models {
            let id = model.id.trim().to_string();
            if id.is_empty() {
                return Err("an embedding model needs an id".to_string());
            }
            if resolved.iter().any(|known| known.id == id) {
                return Err(format!("embedding model '{id}' is declared twice"));
            }
            if model.dims == 0 {
                return Err(format!(
                    "embedding model '{id}' needs its width (the length of the vectors it returns)"
                ));
            }
            cairn_models_types::embedding::EmbeddingCapabilities {
                native_dims: Some(model.dims),
                widths: model.widths.clone(),
                purpose: cairn_models_types::embedding::PurposeHandling::Ignored,
                limits: Default::default(),
            }
            .validate()
            .map_err(|error| format!("embedding model '{id}': {error}"))?;
            resolved.push(CustomEmbeddingModel { id, ..model });
        }
        if let Self::CustomEndpoint {
            protocol,
            embeddings,
            ..
        } = &mut self
        {
            if *protocol != CustomProtocol::OpenAiChatCompletions && !resolved.is_empty() {
                return Err(format!(
                    "embedding models are declared on an OpenAI chat provider, not an {} one",
                    protocol.as_str()
                ));
            }
            *embeddings = resolved;
        }
        Ok(self)
    }

    pub fn with_image_capabilities(mut self, capabilities: ImageCapabilities) -> Self {
        if let Self::CustomEndpoint { images, .. } = &mut self {
            *images = Some(Box::new(capabilities));
        }
        self
    }

    pub fn image_capabilities(&self) -> Option<ImageCapabilities> {
        match self {
            Self::CustomEndpoint {
                protocol: CustomProtocol::OpenAiImages,
                images,
                ..
            } => Some(
                images
                    .as_deref()
                    .cloned()
                    .unwrap_or_else(ImageCapabilities::openai_images_minimal),
            ),
            _ => None,
        }
    }

    #[cfg(test)]
    fn credential_value(&self) -> Option<&str> {
        self.credential_payload().map(String::as_str)
    }
}

impl<S> ProviderAuth<S> {
    fn credential_payload(&self) -> Option<&S> {
        match self {
            ProviderAuth::ApiKey { value } | ProviderAuth::OAuthToken { value } => Some(value),
            ProviderAuth::ActualTarget { api_key, .. } => api_key.as_ref(),
            ProviderAuth::CustomEndpoint { api_key, .. } => api_key.as_ref(),
            ProviderAuth::BaseUrl { .. }
            | ProviderAuth::ClaudeProfile { .. }
            | ProviderAuth::AgyProfile { .. } => None,
        }
    }

    fn auth_type_label(&self) -> &'static str {
        match self {
            ProviderAuth::AgyProfile { .. } => "agy_profile",
            ProviderAuth::ApiKey { .. } => "api_key",
            ProviderAuth::OAuthToken { .. } => "oauth_token",
            ProviderAuth::BaseUrl { .. } => "base_url",
            ProviderAuth::ActualTarget { .. } => "actual_target",
            ProviderAuth::ClaudeProfile { .. } => "claude_profile",
            ProviderAuth::CustomEndpoint { .. } => "custom_endpoint",
        }
    }
}

#[derive(Debug, Clone, Default, Serialize, Deserialize, PartialEq)]
#[serde(rename_all = "camelCase")]
pub struct ProviderAccountHealth {
    #[serde(default)]
    pub windows: Vec<cairn_models_types::usage::ProviderUsageWindow>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub blocked_until: Option<i64>,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub blocked_until_declared: bool,
    #[serde(default, alias = "depleted", skip_serializing_if = "Option::is_none")]
    pub held: Option<AccountHold>,
    pub captured_at: i64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub windows_captured_at: Option<i64>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AccountBlock {
    Declared(i64),
    Reprobe(i64),
}

impl AccountBlock {
    pub fn until(self) -> i64 {
        match self {
            AccountBlock::Declared(at) | AccountBlock::Reprobe(at) => at,
        }
    }

    pub fn is_declared(self) -> bool {
        matches!(self, AccountBlock::Declared(_))
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum RoutedAvailability {
    Now(String),
    At(i64, String),
    Unknown,
    Unreadable,
    NoCandidates,
}

impl ProviderAccountHealth {
    fn available_at(&self, requested_model: Option<&str>, now: i64) -> Option<i64> {
        if self.held.is_some() {
            return None;
        }
        let mut at = now;
        if let Some(until) = self.blocked_until.filter(|until| *until > now) {
            if !self.blocked_until_declared {
                return None;
            }
            at = at.max(until);
        }
        for window in self
            .windows
            .iter()
            .filter(|window| window.is_live_at(self.captured_at, now))
            .filter(|window| window.matches_model(requested_model))
            .filter(|window| window.remaining_percent <= 0.0)
        {
            at = at.max(window.resets_at?);
        }
        Some(at)
    }

    fn is_blocked(&self, now: i64) -> bool {
        self.held.is_some() || self.blocked_until.is_some_and(|until| until > now)
    }

    fn live_headroom(&self, requested_model: Option<&str>, now: i64) -> Option<f64> {
        let tightest = self
            .windows
            .iter()
            .filter(|window| window.is_live_at(self.captured_at, now))
            .filter(|window| window.matches_model(requested_model))
            .map(|window| window.remaining_percent)
            .fold(f64::INFINITY, f64::min);
        tightest.is_finite().then_some(tightest)
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
#[serde(bound(deserialize = "S: Deserialize<'de>"))]
pub struct ProviderAccount<S = String> {
    pub id: String,
    pub label: String,
    pub api_provider: ApiProvider,
    pub source: AccountSource,
    pub auth: ProviderAuth<S>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub project_id: Option<String>,
    pub sort_order: i32,
    pub created_at: i64,
    pub last_used_at: Option<i64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub email: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub plan: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub plan_choice: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub health: Option<ProviderAccountHealth>,
}

impl<S> ProviderAccount<S> {
    pub fn try_map_secrets<T, E>(
        self,
        map: impl FnMut(&str, S) -> Result<T, E>,
    ) -> Result<ProviderAccount<T>, E> {
        self.try_map_auth(|auth| auth.try_map_secrets(map))
    }

    pub fn try_map_auth<T, E>(
        self,
        map: impl FnOnce(ProviderAuth<S>) -> Result<ProviderAuth<T>, E>,
    ) -> Result<ProviderAccount<T>, E> {
        let Self {
            id,
            label,
            api_provider,
            source,
            auth,
            project_id,
            sort_order,
            created_at,
            last_used_at,
            email,
            plan,
            plan_choice,
            health,
        } = self;
        Ok(ProviderAccount {
            id,
            label,
            api_provider,
            source,
            auth: map(auth)?,
            project_id,
            sort_order,
            created_at,
            last_used_at,
            email,
            plan,
            plan_choice,
            health,
        })
    }

    pub fn is_routed_subscription(&self) -> bool {
        [
            RoutedProvider::Claude,
            RoutedProvider::Codex,
            RoutedProvider::Agy,
        ]
        .into_iter()
        .any(|provider| {
            provider.api_provider() == self.api_provider
                && provider.routes(&self.auth)
                && self.serves_backend(provider.backend())
        })
    }

    pub fn quota_blocks_model(&self, requested_model: Option<&str>, now: i64) -> bool {
        self.health.as_ref().is_some_and(|health| {
            health.blocked_until.is_some_and(|until| until > now)
                || health
                    .live_headroom(requested_model, now)
                    .is_some_and(|headroom| headroom <= 0.0)
        })
    }

    pub fn signed_in_elsewhere(&self) -> bool {
        let ProviderAuth::AgyProfile { host_id } = &self.auth else {
            return false;
        };
        let machine_id = crypto::get_machine_id();
        host_id != &machine_id && host_id != &crypto::machine_marker(&machine_id)
    }

    // WHY: being signed in on another machine is worked out here and never saved, so
    // a store that returns to that machine finds the account usable again.
    pub fn hold(&self) -> Option<AccountHold> {
        if self.signed_in_elsewhere() {
            return Some(AccountHold {
                since: self.created_at,
                kind: AccountHoldKind::SignedInElsewhere,
                detail: "Signed in on another machine. Sign in here to use it.".into(),
            });
        }
        self.health.as_ref().and_then(|health| health.held.clone())
    }

    fn health_with_hold(&self) -> Option<ProviderAccountHealth> {
        if !self.signed_in_elsewhere() {
            return self.health.clone();
        }
        Some(ProviderAccountHealth {
            held: self.hold(),
            ..self.health.clone().unwrap_or_default()
        })
    }

    pub fn compatible_backends(&self) -> Vec<String> {
        let keys: Vec<&str> = match (&self.api_provider, &self.auth) {
            (ApiProvider::Custom, ProviderAuth::CustomEndpoint { .. }) => {
                return vec![cairn_models_types::catalog::custom_key(&self.id)]
            }
            (ApiProvider::Anthropic, ProviderAuth::ApiKey { .. }) => vec!["claude", "native"],
            (ApiProvider::OpenAI, ProviderAuth::ApiKey { .. }) => vec!["codex", "native"],
            (ApiProvider::Agy, ProviderAuth::AgyProfile { .. })
                if self.source == AccountSource::Configured =>
            {
                vec!["agy"]
            }
            (ApiProvider::Google, ProviderAuth::ApiKey { .. }) => vec!["native"],
            (ApiProvider::OpenRouter, ProviderAuth::ApiKey { .. }) => vec!["openrouter"],
            (ApiProvider::OpenCode, ProviderAuth::ApiKey { .. }) => vec!["opencode-go"],
            (ApiProvider::TypeSafe, ProviderAuth::ApiKey { .. }) => {
                vec![cairn_models_types::catalog::TYPESAFE_BACKEND_KEY]
            }
            (ApiProvider::Ollama, ProviderAuth::BaseUrl { .. }) => vec!["ollama"],
            (ApiProvider::Actual, ProviderAuth::ActualTarget { .. }) => vec!["actual"],
            (ApiProvider::GitHub, ProviderAuth::ApiKey { .. }) => vec![],
            (ApiProvider::OpenAI, ProviderAuth::OAuthToken { .. }) => vec!["codex"],
            (ApiProvider::Google, ProviderAuth::OAuthToken { .. }) => vec![],
            (ApiProvider::OpenRouter, ProviderAuth::OAuthToken { .. }) => vec![],
            (ApiProvider::OpenCode, ProviderAuth::OAuthToken { .. }) => vec![],
            (ApiProvider::TypeSafe, ProviderAuth::OAuthToken { .. }) => vec![],
            (ApiProvider::GitHub, ProviderAuth::OAuthToken { .. }) => vec![],
            (ApiProvider::Anthropic, ProviderAuth::OAuthToken { .. }) => vec![],
            (ApiProvider::Anthropic, ProviderAuth::ClaudeProfile { .. }) => vec!["claude"],
            _ => vec![],
        };
        keys.into_iter().map(str::to_string).collect()
    }

    pub fn serves_backend(&self, backend: &str) -> bool {
        self.compatible_backends().iter().any(|key| key == backend)
    }
}

impl ProviderAccount<cairn_secret_store::SecretRef> {
    pub fn resolve_brokered_auth(
        &self,
        broker: &dyn AccountSecrets,
        purpose: &str,
    ) -> Result<ProviderAuth<cairn_common::security::BrokeredSecret>, cairn_secret_store::Unavailable>
    {
        self.resolve_brokered_auth_with_access(broker, purpose, CredentialAccess::PromptAllowed)
    }

    pub fn resolve_brokered_auth_with_access(
        &self,
        broker: &dyn AccountSecrets,
        purpose: &str,
        access: CredentialAccess,
    ) -> Result<ProviderAuth<cairn_common::security::BrokeredSecret>, Unavailable> {
        self.resolve_brokered_auth_version_with_access(broker, purpose, access)
            .map(|(_, auth)| auth)
    }

    pub fn resolve_brokered_auth_version(
        &self,
        broker: &dyn AccountSecrets,
        purpose: &str,
    ) -> Result<
        (
            Option<Expected>,
            ProviderAuth<cairn_common::security::BrokeredSecret>,
        ),
        Unavailable,
    > {
        self.resolve_brokered_auth_version_with_access(
            broker,
            purpose,
            CredentialAccess::PromptAllowed,
        )
    }

    pub fn resolve_brokered_auth_version_with_access(
        &self,
        broker: &dyn AccountSecrets,
        purpose: &str,
        access: CredentialAccess,
    ) -> Result<
        (
            Option<Expected>,
            ProviderAuth<cairn_common::security::BrokeredSecret>,
        ),
        Unavailable,
    > {
        let mut slot = None;
        let mut fields = Vec::new();
        self.auth.clone().try_map_secrets(|field, reference| {
            if slot.as_ref().is_some_and(|previous| previous != &reference) {
                return Err(Unavailable::new(
                    "A provider account refers to different secret slots",
                ));
            }
            slot = Some(reference);
            fields.push(field.to_owned());
            Ok(())
        })?;
        let (version, mut values) = if let Some(slot) = slot {
            let fields: Vec<_> = fields.iter().map(String::as_str).collect();
            let (version, values) = broker
                .read_slot_with_access(
                    &slot,
                    &fields,
                    self.api_provider.as_str(),
                    &self.id,
                    purpose,
                    access,
                )?
                .ok_or_else(|| Unavailable::new("The configured provider slot is missing"))?;
            (Some(version), values)
        } else {
            (None, Default::default())
        };
        let auth = self.auth.clone().try_map_secrets(|field, _| {
            values
                .remove(field)
                .ok_or_else(|| Unavailable::new("The configured provider slot is incomplete"))
        })?;
        Ok((version, auth))
    }
}

use cairn_domain::GitIdentity;

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct RetiredLogin {
    pub label: String,
    pub auth_type: String,
    pub retired_at: i64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RoutedProvider {
    Claude,
    Codex,
    Agy,
}

impl RoutedProvider {
    pub fn for_backend(backend: &str) -> Option<Self> {
        match backend {
            "claude" => Some(Self::Claude),
            "codex" => Some(Self::Codex),
            "agy" => Some(Self::Agy),
            _ => None,
        }
    }

    pub fn api_provider(self) -> ApiProvider {
        match self {
            Self::Claude => ApiProvider::Anthropic,
            Self::Codex => ApiProvider::OpenAI,
            Self::Agy => ApiProvider::Agy,
        }
    }

    pub fn backend(self) -> &'static str {
        match self {
            Self::Claude => "claude",
            Self::Codex => "codex",
            Self::Agy => "agy",
        }
    }

    pub fn routes<S>(self, auth: &ProviderAuth<S>) -> bool {
        match self {
            Self::Claude => matches!(auth, ProviderAuth::ClaudeProfile { .. }),
            Self::Codex => matches!(auth, ProviderAuth::OAuthToken { .. }),
            Self::Agy => matches!(auth, ProviderAuth::AgyProfile { .. }),
        }
    }
}

#[derive(Debug, Clone)]
pub struct OAuthLogin {
    pub value: String,
    pub email: Option<String>,
    pub plan: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
#[serde(bound(deserialize = "S: Deserialize<'de>"))]
pub struct CredentialStore<S = String> {
    pub user_id: String,
    pub accounts: Vec<ProviderAccount<S>>,
    pub git_identities: Vec<GitIdentity>,
    #[serde(default, skip_serializing_if = "std::collections::HashMap::is_empty")]
    pub project_overrides: std::collections::HashMap<String, AccountOverrides>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub retired_logins: Vec<RetiredLogin>,
    #[serde(skip)]
    pub config_dir: std::path::PathBuf,
}

#[derive(Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ProviderMetadata {
    #[serde(flatten)]
    pub store: CredentialStore<cairn_secret_store::SecretRef>,
    #[serde(default, skip_serializing_if = "std::collections::BTreeMap::is_empty")]
    pub subscriptions: std::collections::BTreeMap<String, SubscriptionMetadata>,
}

impl From<CredentialStore<cairn_secret_store::SecretRef>> for ProviderMetadata {
    fn from(store: CredentialStore<cairn_secret_store::SecretRef>) -> Self {
        Self {
            store,
            subscriptions: Default::default(),
        }
    }
}

impl std::ops::Deref for ProviderMetadata {
    type Target = CredentialStore<cairn_secret_store::SecretRef>;

    fn deref(&self) -> &Self::Target {
        &self.store
    }
}

impl std::ops::DerefMut for ProviderMetadata {
    fn deref_mut(&mut self) -> &mut Self::Target {
        &mut self.store
    }
}

impl<S> CredentialStore<S> {
    pub fn lift_account_hold(&mut self, id: &str, kind: AccountHoldKind) -> bool {
        self.accounts
            .iter_mut()
            .find(|account| account.id == id)
            .and_then(|account| account.health.as_mut())
            .and_then(|health| health.held.take_if(|hold| hold.kind == kind))
            .is_some()
    }

    pub fn hold_account(
        &mut self,
        id: &str,
        kind: AccountHoldKind,
        detail: String,
        now: i64,
    ) -> Result<String, String> {
        let account = self
            .accounts
            .iter_mut()
            .find(|account| account.id == id)
            .ok_or_else(|| format!("Account not found: {id}"))?;
        let health = account
            .health
            .get_or_insert_with(ProviderAccountHealth::default);
        health.held = Some(AccountHold {
            since: now,
            kind,
            detail,
        });
        health.captured_at = now;
        Ok(account
            .email
            .clone()
            .unwrap_or_else(|| account.label.clone()))
    }
}

#[derive(Clone, Default, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SubscriptionMetadata {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub sign_in_expiry: Option<sign_in::SignInExpiry>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub rate_limit_tier: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub chatgpt_account_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub expired_slot: Option<ProviderSlotVersion>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ProviderSlotVersion {
    pub slot_ref: cairn_secret_store::SecretRef,
    pub generation: u64,
}

fn holds_oauth_login(
    account: &ProviderAccount,
    api_provider: ApiProvider,
    project_id: Option<&str>,
    same_login: &dyn Fn(&str) -> bool,
) -> bool {
    account.api_provider == api_provider
        && account.source == AccountSource::Configured
        && account.project_id.as_deref() == project_id
        && matches!(&account.auth, ProviderAuth::OAuthToken { value } if same_login(value))
}

impl<S> CredentialStore<S> {
    fn next_sort_order(&self, api_provider: ApiProvider, project_id: Option<&str>) -> i32 {
        self.accounts
            .iter()
            .filter(|account| {
                account.api_provider == api_provider && account.project_id.as_deref() == project_id
            })
            .map(|account| account.sort_order)
            .max()
            .unwrap_or(-1)
            + 1
    }
}

impl CredentialStore {
    pub fn add_account(
        &mut self,
        api_provider: ApiProvider,
        label: String,
        auth: ProviderAuth,
        project_id: Option<String>,
        now: i64,
    ) -> AccountInfo {
        let account = ProviderAccount {
            id: format!("acc_{}", uuid::Uuid::new_v4()),
            label,
            api_provider,
            source: AccountSource::Configured,
            auth,
            sort_order: self.next_sort_order(api_provider, project_id.as_deref()),
            project_id,
            created_at: now,
            last_used_at: None,
            email: None,
            plan: None,
            plan_choice: None,
            health: None,
        };
        let info = AccountInfo::from(&account);
        self.accounts.push(account);
        info
    }
}

impl<S> CredentialStore<S> {
    pub fn agy_account_by_email(&self, email: &str) -> Option<&ProviderAccount<S>> {
        let email = email.trim().to_lowercase();
        self.accounts.iter().find(|account| {
            account.serves_backend("agy")
                && account
                    .email
                    .as_deref()
                    .is_some_and(|known| known.trim().to_lowercase() == email)
        })
    }

    pub fn register_agy_profile(
        &mut self,
        id: String,
        email: &str,
        plan: Option<String>,
        now: i64,
    ) -> Result<AccountInfo, String> {
        let email = email.trim();
        if email.is_empty() {
            return Err("Antigravity sign-in did not verify an email".into());
        }
        if self.agy_account_by_email(email).is_some() {
            return Err("Reconnect the existing Antigravity account".into());
        }
        if cairn_common::paths::parse_agy_account_id(&id).is_none()
            || self.accounts.iter().any(|account| account.id == id)
        {
            return Err("Invalid or duplicate Antigravity account ID".into());
        }
        let account = ProviderAccount {
            id,
            label: email.to_string(),
            api_provider: ApiProvider::Agy,
            source: AccountSource::Configured,
            auth: ProviderAuth::AgyProfile {
                host_id: crypto::machine_marker(&crypto::get_machine_id()),
            },
            project_id: None,
            sort_order: self.next_sort_order(ApiProvider::Agy, None),
            created_at: now,
            last_used_at: None,
            email: Some(email.to_string()),
            plan: plan
                .as_deref()
                .and_then(cairn_models_types::subscription::recognized_agy_plan)
                .map(str::to_string),
            plan_choice: None,
            health: None,
        };
        let plan = plan::plan_from_metadata(&account, account.plan.as_deref(), None).map(
            |(provider, resolution)| {
                cairn_models_types::subscription::settle(provider, &resolution, None)
            },
        );
        let info = AccountInfo::from_metadata_parts(&account, plan, None);
        self.accounts.push(account);
        Ok(info)
    }
}

impl CredentialStore {
    pub fn held_oauth_account(
        &self,
        api_provider: ApiProvider,
        project_id: Option<&str>,
        same_login: impl Fn(&str) -> bool,
    ) -> Option<&ProviderAccount> {
        self.accounts
            .iter()
            .find(|account| holds_oauth_login(account, api_provider, project_id, &same_login))
    }

    pub fn upsert_oauth_account(
        &mut self,
        api_provider: ApiProvider,
        label: String,
        login: OAuthLogin,
        project_id: Option<String>,
        now: i64,
        same_login: impl Fn(&str) -> bool,
    ) -> AccountInfo {
        let label = login.email.clone().unwrap_or(label);
        let existing = self.accounts.iter_mut().find(|account| {
            holds_oauth_login(account, api_provider, project_id.as_deref(), &same_login)
        });
        if let Some(account) = existing {
            account.label = label;
            account.auth = ProviderAuth::OAuthToken { value: login.value };
            account.email = login.email;
            account.plan = login.plan;
            account.last_used_at = Some(now);
            if let Some(health) = account.health.as_mut() {
                health
                    .held
                    .take_if(|hold| hold.kind == AccountHoldKind::SignInExpired);
            }
            return AccountInfo::from(&*account);
        }
        let account = ProviderAccount {
            id: format!("acc_{}", uuid::Uuid::new_v4()),
            label,
            api_provider,
            source: AccountSource::Configured,
            auth: ProviderAuth::OAuthToken { value: login.value },
            sort_order: self.next_sort_order(api_provider, project_id.as_deref()),
            project_id,
            created_at: now,
            last_used_at: Some(now),
            email: login.email,
            plan: login.plan,
            plan_choice: None,
            health: None,
        };
        let info = AccountInfo::from(&account);
        self.accounts.push(account);
        info
    }

    pub fn set_account_metadata(
        &mut self,
        id: &str,
        email: Option<String>,
        plan: Option<String>,
    ) -> Result<AccountInfo, String> {
        let account = self
            .accounts
            .iter_mut()
            .find(|account| account.id == id)
            .ok_or_else(|| format!("Account not found: {id}"))?;
        account.email = email.clone();
        account.plan = plan;
        account.health = None;
        if let Some(email) = email {
            account.label = email;
        }
        Ok(AccountInfo::from(&*account))
    }
}

impl<S> CredentialStore<S> {
    pub fn remove_account(&mut self, id: &str) -> Result<ProviderAccount<S>, String> {
        let index = self
            .accounts
            .iter()
            .position(|account| account.id == id)
            .ok_or_else(|| format!("Account not found: {id}"))?;
        let removed = self.accounts.remove(index);
        for overrides in self.project_overrides.values_mut() {
            if overrides.anthropic_account_id.as_deref() == Some(id) {
                overrides.anthropic_account_id = None;
            }
            if overrides.openai_account_id.as_deref() == Some(id) {
                overrides.openai_account_id = None;
            }
            if overrides.github_account_id.as_deref() == Some(id) {
                overrides.github_account_id = None;
            }
            if overrides.agy_account_id.as_deref() == Some(id) {
                overrides.agy_account_id = None;
            }
        }
        Ok(removed)
    }

    pub fn accounts_for_provider(
        &self,
        provider: ApiProvider,
        project_id: Option<&str>,
    ) -> Vec<&ProviderAccount<S>> {
        let mut private_accounts: Vec<_> = self
            .accounts
            .iter()
            .filter(|a| {
                a.api_provider == provider
                    && project_id.is_some()
                    && a.project_id.as_deref() == project_id
            })
            .collect();
        private_accounts.sort_by(|left, right| {
            left.sort_order
                .cmp(&right.sort_order)
                .then_with(|| left.id.cmp(&right.id))
        });

        let mut shared_accounts: Vec<_> = self
            .accounts
            .iter()
            .filter(|a| a.api_provider == provider && a.project_id.is_none())
            .collect();
        shared_accounts.sort_by(|left, right| {
            left.sort_order
                .cmp(&right.sort_order)
                .then_with(|| left.id.cmp(&right.id))
        });

        let mut accounts = private_accounts;
        accounts.extend(shared_accounts);
        accounts
    }

    pub fn pool_roster(&self, backend: &str, project_id: Option<&str>) -> Vec<&ProviderAccount<S>> {
        if let Some(provider) = RoutedProvider::for_backend(backend) {
            return self
                .accounts_for_provider(provider.api_provider(), project_id)
                .into_iter()
                .filter(|account| provider.routes(&account.auth) && account.serves_backend(backend))
                .collect();
        }
        let mut private: Vec<_> = self
            .accounts
            .iter()
            .filter(|account| {
                project_id.is_some()
                    && account.project_id.as_deref() == project_id
                    && account.serves_backend(backend)
            })
            .collect();
        private.sort_by_key(|account| account.sort_order);
        let mut shared: Vec<_> = self
            .accounts
            .iter()
            .filter(|account| account.project_id.is_none() && account.serves_backend(backend))
            .collect();
        shared.sort_by_key(|account| account.sort_order);
        private.extend(shared);
        private
    }

    pub fn best_account_for(
        &self,
        provider: ApiProvider,
        backend: &str,
        override_id: Option<&str>,
        project_id: Option<&str>,
    ) -> Option<&ProviderAccount<S>> {
        let accounts = self.accounts_for_provider(provider, project_id);

        if let Some(id) = override_id {
            return accounts
                .iter()
                .find(|a| a.id == id && a.serves_backend(backend))
                .copied();
        }

        accounts.into_iter().find(|a| a.serves_backend(backend))
    }
}

impl<S> CredentialStore<S> {
    pub fn routed_project_override(
        &self,
        provider: RoutedProvider,
        project_id: Option<&str>,
    ) -> Option<&str> {
        let overrides = self.project_overrides.get(project_id?)?;
        match provider {
            RoutedProvider::Claude => overrides.anthropic_account_id.as_deref(),
            RoutedProvider::Codex => overrides.openai_account_id.as_deref(),
            RoutedProvider::Agy => overrides.agy_account_id.as_deref(),
        }
    }

    pub fn provider_account_overrides(
        &self,
        backend: &str,
        account_id: &str,
    ) -> Option<AccountOverrides> {
        let (provider, overrides) = match backend {
            "agy" => (
                ApiProvider::Agy,
                AccountOverrides {
                    agy_account_id: Some(account_id.to_string()),
                    ..Default::default()
                },
            ),
            "claude" => (
                ApiProvider::Anthropic,
                AccountOverrides {
                    anthropic_account_id: Some(account_id.to_string()),
                    ..Default::default()
                },
            ),
            "codex" => (
                ApiProvider::OpenAI,
                AccountOverrides {
                    openai_account_id: Some(account_id.to_string()),
                    ..Default::default()
                },
            ),
            _ => return None,
        };
        self.accounts_for_provider(provider, None)
            .into_iter()
            .find(|account| account.id == account_id && account.serves_backend(backend))?;
        Some(overrides)
    }
}

impl<S: Clone> CredentialStore<S> {
    pub fn resolve_auth(
        &self,
        project_id: Option<&str>,
        overrides: Option<&AccountOverrides>,
    ) -> ProviderCredentials<S> {
        let anthropic_override = overrides.and_then(|o| o.anthropic_account_id.as_deref());
        let openai_override = overrides.and_then(|o| o.openai_account_id.as_deref());
        let github_override = overrides.and_then(|o| o.github_account_id.as_deref());

        let claude_auth = self
            .best_account_for(
                ApiProvider::Anthropic,
                "claude",
                anthropic_override,
                project_id,
            )
            .and_then(|a| match &a.auth {
                ProviderAuth::ApiKey { value } => Some(ClaudeAuth::ApiKey(value.clone())),
                ProviderAuth::ClaudeProfile { .. } => Some(ClaudeAuth::ManagedProfile {
                    account_id: a.id.clone(),
                }),
                ProviderAuth::OAuthToken { .. }
                | ProviderAuth::BaseUrl { .. }
                | ProviderAuth::ActualTarget { .. }
                | ProviderAuth::CustomEndpoint { .. }
                | ProviderAuth::AgyProfile { .. } => None,
            });

        let codex_auth = self
            .best_account_for(ApiProvider::OpenAI, "codex", openai_override, project_id)
            .and_then(|a| match &a.auth {
                ProviderAuth::ApiKey { value } => Some(CodexAuth::ApiKey(value.clone())),
                ProviderAuth::OAuthToken { .. } => Some(CodexAuth::ManagedLogin {
                    account_id: a.id.clone(),
                }),
                ProviderAuth::BaseUrl { .. }
                | ProviderAuth::ActualTarget { .. }
                | ProviderAuth::CustomEndpoint { .. }
                | ProviderAuth::ClaudeProfile { .. }
                | ProviderAuth::AgyProfile { .. } => None,
            });

        let github_token = self
            .accounts_for_provider(ApiProvider::GitHub, project_id)
            .into_iter()
            .find(|a| {
                if let Some(id) = github_override {
                    a.id == id
                } else {
                    true
                }
            })
            .and_then(|a| a.auth.credential_payload().cloned());

        ProviderCredentials {
            claude_auth,
            codex_auth,
            github_token,
        }
    }
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct AccountOverrides {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub anthropic_account_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub openai_account_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub agy_account_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub github_account_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub git_identity_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub git_name: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub git_email: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct AccountInfo {
    pub id: String,
    pub label: String,
    pub api_provider: ApiProvider,
    pub source: AccountSource,
    pub auth_type: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    base_url: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    target_kind: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    cluster_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    protocol: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    model_discovery: Option<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    model_ids: Vec<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    max_output_tokens: Option<i64>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    header_names: Vec<String>,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    has_api_key: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    sampling: Option<CustomSampling>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    embedding_models: Vec<CustomEmbeddingModel>,
    compatible_backends: Vec<String>,
    project_id: Option<String>,
    sort_order: i32,
    last_used_at: Option<i64>,
    email: Option<String>,
    plan: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    subscription: Option<cairn_models_types::subscription::AccountPlan>,
    health: Option<ProviderAccountHealth>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    sign_in_expiry: Option<SignInExpiry>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    reconnect_advice: Option<String>,
}

impl AccountInfo {
    pub fn subscription(&self) -> Option<&cairn_models_types::subscription::AccountPlan> {
        self.subscription.as_ref()
    }
}

impl From<&ProviderAccount> for AccountInfo {
    fn from(account: &ProviderAccount) -> Self {
        Self::from_metadata_parts(account, account.account_plan(), account.sign_in_expiry())
    }
}

impl ProviderMetadata {
    pub fn account_plan(
        &self,
        account: &ProviderAccount<cairn_secret_store::SecretRef>,
    ) -> Option<cairn_models_types::subscription::AccountPlan> {
        let tier = self
            .subscriptions
            .get(&account.id)
            .and_then(|value| value.rate_limit_tier.as_deref());
        plan::plan_from_metadata(account, account.plan.as_deref(), tier).map(
            |(provider, resolution)| {
                cairn_models_types::subscription::settle(
                    provider,
                    &resolution,
                    account.plan_choice.as_deref(),
                )
            },
        )
    }

    pub fn account_info(
        &self,
        account: &ProviderAccount<cairn_secret_store::SecretRef>,
    ) -> AccountInfo {
        AccountInfo::from_metadata_parts(
            account,
            self.account_plan(account),
            self.subscriptions
                .get(&account.id)
                .and_then(|value| value.sign_in_expiry),
        )
    }
}

impl AccountInfo {
    fn from_metadata_parts<S>(
        account: &ProviderAccount<S>,
        subscription: Option<cairn_models_types::subscription::AccountPlan>,
        sign_in_expiry: Option<sign_in::SignInExpiry>,
    ) -> Self {
        Self {
            id: account.id.clone(),
            label: account.label.clone(),
            api_provider: account.api_provider,
            source: account.source.clone(),
            auth_type: account.auth.auth_type_label().to_string(),
            base_url: match &account.auth {
                ProviderAuth::BaseUrl { url } => Some(url.clone()),
                ProviderAuth::ActualTarget { base_url, .. } => Some(base_url.clone()),
                ProviderAuth::CustomEndpoint { base_url, .. } => Some(base_url.clone()),
                _ => None,
            },
            protocol: match &account.auth {
                ProviderAuth::CustomEndpoint { protocol, .. } => {
                    Some(protocol.as_str().to_string())
                }
                _ => None,
            },
            model_discovery: match &account.auth {
                ProviderAuth::CustomEndpoint { models, .. } => Some(models.mode_str().to_string()),
                _ => None,
            },
            model_ids: match &account.auth {
                ProviderAuth::CustomEndpoint {
                    models: CustomModelPolicy::Explicit { ids },
                    ..
                } => ids.clone(),
                _ => Vec::new(),
            },
            max_output_tokens: match &account.auth {
                ProviderAuth::CustomEndpoint {
                    max_output_tokens, ..
                } => Some(*max_output_tokens),
                _ => None,
            },
            header_names: match &account.auth {
                ProviderAuth::CustomEndpoint { headers, .. } => {
                    headers.iter().map(|header| header.name.clone()).collect()
                }
                _ => Vec::new(),
            },
            has_api_key: matches!(
                &account.auth,
                ProviderAuth::CustomEndpoint {
                    api_key: Some(_),
                    ..
                }
            ),
            sampling: match &account.auth {
                ProviderAuth::CustomEndpoint { sampling, .. } if !sampling.is_empty() => {
                    Some(sampling.clone())
                }
                _ => None,
            },
            embedding_models: match &account.auth {
                ProviderAuth::CustomEndpoint { embeddings, .. } => embeddings.clone(),
                _ => Vec::new(),
            },
            target_kind: match &account.auth {
                ProviderAuth::ActualTarget { kind, .. } => Some(kind.as_str().to_string()),
                _ => None,
            },
            cluster_id: match &account.auth {
                ProviderAuth::ActualTarget { cluster_id, .. } => cluster_id.clone(),
                _ => None,
            },
            compatible_backends: account
                .compatible_backends()
                .into_iter()
                .map(|s| s.to_string())
                .collect(),
            project_id: account.project_id.clone(),
            sort_order: account.sort_order,
            last_used_at: account.last_used_at,
            email: account.email.clone(),
            plan: account.plan.clone(),
            subscription,
            health: account.health_with_hold(),
            sign_in_expiry,
            reconnect_advice: account.reconnect_advice().map(str::to_string),
        }
    }
}

#[cfg(test)]
mod account_operation_tests {
    use super::*;

    fn empty() -> CredentialStore {
        CredentialStore {
            user_id: "user".to_string(),
            accounts: Vec::new(),
            git_identities: Vec::new(),
            project_overrides: Default::default(),
            retired_logins: Vec::new(),
            config_dir: std::path::PathBuf::new(),
        }
    }

    fn login(value: &str, email: &str) -> OAuthLogin {
        OAuthLogin {
            value: value.to_string(),
            email: Some(email.to_string()),
            plan: Some("pro".to_string()),
        }
    }

    fn same_account(new: &str) -> impl Fn(&str) -> bool + '_ {
        move |existing: &str| existing.split(':').next() == new.split(':').next()
    }

    #[test]
    fn added_accounts_queue_after_their_provider_within_their_scope() {
        let mut store = empty();
        let first = store.add_account(
            ApiProvider::Anthropic,
            "a".into(),
            ProviderAuth::ClaudeProfile { oauth: None },
            None,
            10,
        );
        let second = store.add_account(
            ApiProvider::Anthropic,
            "b".into(),
            ProviderAuth::ClaudeProfile { oauth: None },
            None,
            11,
        );
        let scoped = store.add_account(
            ApiProvider::Anthropic,
            "c".into(),
            ProviderAuth::ClaudeProfile { oauth: None },
            Some("p".into()),
            12,
        );
        let other = store.add_account(
            ApiProvider::OpenAI,
            "d".into(),
            ProviderAuth::ClaudeProfile { oauth: None },
            None,
            13,
        );
        let order = |id: &str| {
            store
                .accounts
                .iter()
                .find(|account| account.id == id)
                .map(|account| (account.sort_order, account.created_at))
                .unwrap()
        };
        assert_eq!(order(&first.id), (0, 10));
        assert_eq!(order(&second.id), (1, 11));
        assert_eq!(order(&scoped.id), (0, 12));
        assert_eq!(order(&other.id), (0, 13));
        assert_ne!(first.id, second.id);
    }

    #[test]
    fn a_repeat_login_replaces_its_account_in_place_and_another_is_added() {
        let mut store = empty();
        let first = store.upsert_oauth_account(
            ApiProvider::OpenAI,
            "Codex OAuth".into(),
            login("one:r0", "one@example.com"),
            None,
            1,
            same_account("one:r0"),
        );
        assert_eq!(first.label, "one@example.com");
        let again = store.upsert_oauth_account(
            ApiProvider::OpenAI,
            "Codex OAuth".into(),
            login("one:r1", "one@example.com"),
            None,
            2,
            same_account("one:r1"),
        );
        assert_eq!(again.id, first.id);
        assert_eq!(store.accounts.len(), 1);
        assert!(matches!(
            &store.accounts[0].auth,
            ProviderAuth::OAuthToken { value } if value == "one:r1"
        ));
        assert_eq!(store.accounts[0].last_used_at, Some(2));

        let other = store.upsert_oauth_account(
            ApiProvider::OpenAI,
            "Codex OAuth".into(),
            login("two:r0", "two@example.com"),
            None,
            3,
            same_account("two:r0"),
        );
        assert_ne!(other.id, first.id);
        assert_eq!(store.accounts.len(), 2);
        assert_eq!(store.accounts[1].sort_order, 1);
    }

    #[test]
    fn sign_in_metadata_relabels_and_clears_stale_health() {
        let mut store = empty();
        let account = store.add_account(
            ApiProvider::Anthropic,
            "Claude".into(),
            ProviderAuth::ClaudeProfile { oauth: None },
            None,
            1,
        );
        store.accounts[0].health = Some(ProviderAccountHealth {
            windows: Vec::new(),
            blocked_until: Some(99),
            blocked_until_declared: false,
            held: None,
            captured_at: 1,
            windows_captured_at: None,
        });
        let updated = store
            .set_account_metadata(
                &account.id,
                Some("me@example.com".into()),
                Some("max".into()),
            )
            .unwrap();
        assert_eq!(updated.label, "me@example.com");
        assert!(store.accounts[0].health.is_none());
        assert_eq!(store.accounts[0].plan.as_deref(), Some("max"));
        assert!(store.set_account_metadata("missing", None, None).is_err());
    }

    #[test]
    fn removing_an_account_clears_the_overrides_that_chose_it() {
        let mut store = empty();
        let account = store.add_account(
            ApiProvider::OpenAI,
            "key".into(),
            ProviderAuth::ClaudeProfile { oauth: None },
            None,
            1,
        );
        store.project_overrides.insert(
            "p".into(),
            AccountOverrides {
                openai_account_id: Some(account.id.clone()),
                ..Default::default()
            },
        );
        let removed = store.remove_account(&account.id).unwrap();
        assert_eq!(removed.id, account.id);
        assert!(store.accounts.is_empty());
        assert!(store.project_overrides["p"].openai_account_id.is_none());
        assert!(store.remove_account(&account.id).is_err());
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn test_account(provider: ApiProvider, auth: ProviderAuth) -> ProviderAccount {
        ProviderAccount {
            id: format!("acc_{}", uuid::Uuid::new_v4()),
            label: "Test".to_string(),
            api_provider: provider,
            source: AccountSource::Configured,
            auth,
            project_id: None,
            sort_order: 0,
            created_at: 0,
            last_used_at: None,
            email: None,
            plan: None,
            plan_choice: None,
            health: None,
        }
    }

    fn api_key_auth(value: &str) -> ProviderAuth {
        ProviderAuth::ApiKey {
            value: value.to_string(),
        }
    }

    fn oauth_auth(value: &str) -> ProviderAuth {
        ProviderAuth::OAuthToken {
            value: value.to_string(),
        }
    }

    fn test_store() -> CredentialStore {
        CredentialStore {
            user_id: "local-test".to_string(),
            accounts: vec![],
            git_identities: vec![GitIdentity {
                id: "gi_1".to_string(),
                label: "Test".to_string(),
                name: "Test User".to_string(),
                email: "test@example.com".to_string(),
                sort_order: 0,
            }],
            project_overrides: Default::default(),
            retired_logins: Vec::new(),
            config_dir: std::path::PathBuf::from("/test-config-root"),
        }
    }

    fn healthy_claude_account(id: &str, remaining: f64, captured_at: i64) -> ProviderAccount {
        let mut account = test_account(
            ApiProvider::Anthropic,
            ProviderAuth::ClaudeProfile { oauth: None },
        );
        account.id = id.to_string();
        account.health = Some(ProviderAccountHealth {
            windows: vec![cairn_models_types::usage::ProviderUsageWindow {
                id: "five-hour".to_string(),
                label: "5h".to_string(),
                scope: cairn_models_types::usage::ProviderUsageScope::Session,
                scope_target: None,
                used_percent: 100.0 - remaining,
                remaining_percent: remaining,
                resets_at: None,
                reset_at_text: None,
                window_duration_mins: Some(300),
            }],
            blocked_until: None,
            blocked_until_declared: false,
            held: None,
            captured_at,
            windows_captured_at: Some(captured_at),
        });
        account
    }

    fn signed_in_until(id: &str, expires_at: i64) -> ProviderAccount {
        let mut account = healthy_claude_account(id, 80.0, 100);
        account.email = Some(format!("{id}@example.com"));
        account.auth = ProviderAuth::ClaudeProfile {
            oauth: Some(
                serde_json::json!({
                    "accessToken": "at",
                    "refreshToken": "rt",
                    sign_in::CLAUDE_REFRESH_EXPIRES_AT_FIELD: expires_at * 1000,
                })
                .to_string(),
            ),
        };
        account
    }

    #[test]
    fn a_lapsed_sign_in_is_never_selected_and_the_next_account_is() {
        let now = 1_000_000;
        let mut store = test_store();
        let mut lapsed = signed_in_until("lapsed", now - 1);
        lapsed.sort_order = 0;
        lapsed.health.as_mut().unwrap().windows[0].remaining_percent = 100.0;
        let mut next = signed_in_until("next", now + 10 * 24 * 60 * 60);
        next.sort_order = 1;
        store.accounts = vec![lapsed, next];

        let chosen = store
            .eligible_routed_accounts(RoutedProvider::Claude, None, None, None, None, now)
            .into_iter()
            .next()
            .map(|account| account.id.as_str());
        assert_eq!(chosen, Some("next"));
        assert!(!store.routed_account_is_available(
            RoutedProvider::Claude,
            None,
            "lapsed",
            None,
            now
        ));
        assert_eq!(
            store.routed_availability(RoutedProvider::Claude, None, Some("lapsed"), None, now),
            RoutedAvailability::Unknown
        );

        let diagnostics =
            store.routed_account_diagnostics(RoutedProvider::Claude, None, None, None, None, now);
        diagnostics
            .iter()
            .find(|d| d.account_id == "lapsed")
            .and_then(|d| d.rejection.clone())
            .expect("a lapsed account names why it was passed over");
        assert!(diagnostics
            .iter()
            .any(|d| d.account_id == "next" && d.rejection.is_none()));

        let info = serde_json::to_value(AccountInfo::from(&store.accounts[1])).unwrap();
        assert_eq!(
            info["signInExpiry"]["expiresAt"],
            serde_json::json!(now + 10 * 24 * 60 * 60)
        );
    }

    #[test]
    fn a_sign_in_expired_hold_names_the_reconnect() {
        let mut store = test_store();
        store.accounts = vec![signed_in_until("dead", i64::MAX / 1000)];
        let label = store
            .hold_account(
                "dead",
                AccountHoldKind::SignInExpired,
                "Refresh token expired".to_string(),
                50,
            )
            .unwrap();
        assert_eq!(label, "dead@example.com");
        assert!(store
            .eligible_routed_accounts(RoutedProvider::Claude, None, None, None, None, 60)
            .into_iter()
            .next()
            .is_none());
        store.routed_account_diagnostics(RoutedProvider::Claude, None, None, None, None, 60)[0]
            .rejection
            .clone()
            .unwrap();
    }

    fn limited(id: &str, window_reset: Option<i64>, block: Option<(i64, bool)>) -> ProviderAccount {
        let mut account = healthy_claude_account(id, 0.0, 100);
        let health = account.health.as_mut().unwrap();
        health.windows[0].resets_at = window_reset;
        if let Some((until, declared)) = block {
            health.blocked_until = Some(until);
            health.blocked_until_declared = declared;
        }
        account
    }

    fn availability(
        store: &CredentialStore,
        explicit: Option<&str>,
        model: Option<&str>,
    ) -> RoutedAvailability {
        store.routed_availability(RoutedProvider::Claude, None, explicit, model, 200)
    }

    #[test]
    fn earliest_availability_takes_the_min_across_accounts_of_each_accounts_max() {
        let mut store = test_store();
        store.accounts = vec![
            limited("a", Some(300), Some((7_400, true))),
            limited("b", Some(5_000), Some((3_800, true))),
        ];
        assert_eq!(
            availability(&store, None, None),
            RoutedAvailability::At(5_000, "b".to_string())
        );
        assert_eq!(
            availability(&store, Some("a"), None),
            RoutedAvailability::At(7_400, "a".to_string())
        );
        store.accounts.push(healthy_claude_account("c", 50.0, 100));
        assert_eq!(
            availability(&store, None, None),
            RoutedAvailability::Now("c".to_string())
        );
    }

    #[test]
    fn credits_and_reprobe_guesses_have_no_availability() {
        let mut store = test_store();
        assert_eq!(
            availability(&store, None, None),
            RoutedAvailability::NoCandidates
        );

        let mut credits = limited("credits", Some(300), None);
        credits.health.as_mut().unwrap().held = Some(AccountHold {
            since: 150,
            kind: AccountHoldKind::Credits,
            detail: "credits_required".to_string(),
        });
        let guess = limited("guess", Some(300), Some((500, false)));
        let no_reset = limited("no-reset", None, None);
        store.accounts = vec![credits, guess, no_reset];
        assert_eq!(
            availability(&store, None, None),
            RoutedAvailability::Unknown
        );

        let legacy: ProviderAccountHealth = serde_json::from_value(serde_json::json!({
            "windows": [], "blockedUntil": 500, "capturedAt": 100
        }))
        .unwrap();
        assert!(!legacy.blocked_until_declared);
    }

    #[test]
    fn a_model_scoped_exhausted_window_counts_only_for_its_model() {
        let mut store = test_store();
        let mut account = healthy_claude_account("a", 80.0, 100);
        let mut fable = account.health.as_ref().unwrap().windows[0].clone();
        fable.id = "weekly_scoped-fable".to_string();
        fable.scope_target = Some("Fable".to_string());
        fable.remaining_percent = 0.0;
        fable.resets_at = Some(9_000);
        account.health.as_mut().unwrap().windows.push(fable);
        store.accounts = vec![account];
        assert_eq!(
            availability(&store, None, Some("claude-fable-5-1")),
            RoutedAvailability::At(9_000, "a".to_string())
        );
        assert_eq!(
            availability(&store, None, Some("claude-opus-4-1")),
            RoutedAvailability::Now("a".to_string())
        );
    }

    #[test]
    fn a_legacy_resetless_terminal_429_allows_a_bounded_reprobe() {
        let mut store = test_store();
        let mut spent = healthy_claude_account("spent", 0.0, 100);
        let health = spent.health.as_mut().unwrap();
        health.windows[0].id = "claude".to_string();
        health.windows[0].resets_at = None;
        store.accounts = vec![spent];

        assert!(store
            .eligible_routed_accounts(RoutedProvider::Claude, None, None, None, None, 399)
            .into_iter()
            .next()
            .is_none());
        assert_eq!(
            store
                .eligible_routed_accounts(RoutedProvider::Claude, None, None, None, None, 400)
                .into_iter()
                .next()
                .map(|account| account.id.as_str()),
            Some("spent")
        );
    }

    #[test]
    fn claude_scoped_exhaustion_only_excludes_the_matching_model() {
        let mut store = test_store();
        let mut terminal_429 = healthy_claude_account("quarantined", 0.0, 100);
        terminal_429.health.as_mut().unwrap().windows[0].resets_at = Some(500);

        let mut model_scoped = healthy_claude_account("fable-spent", 24.0, 100);
        model_scoped.health.as_mut().unwrap().windows.push(
            cairn_models_types::usage::ProviderUsageWindow {
                id: "weekly_scoped-fable".to_string(),
                label: "Current week (Fable)".to_string(),
                scope: cairn_models_types::usage::ProviderUsageScope::Weekly,
                scope_target: Some("Fable".to_string()),
                used_percent: 100.0,
                remaining_percent: 0.0,
                resets_at: Some(800),
                reset_at_text: None,
                window_duration_mins: None,
            },
        );
        store.accounts = vec![terminal_429, model_scoped];

        let opus = store
            .eligible_routed_accounts(RoutedProvider::Claude, None, None, None, Some("opus"), 200)
            .into_iter()
            .next()
            .expect("the profile with global headroom can serve Opus");
        assert_eq!(opus.id, "fable-spent");
        assert!(store.routed_account_is_available(
            RoutedProvider::Claude,
            None,
            "fable-spent",
            Some("claude-opus-4-1"),
            200,
        ));

        assert!(store
            .eligible_routed_accounts(RoutedProvider::Claude, None, None, None, Some("fable"), 200)
            .into_iter()
            .next()
            .is_none());
        assert!(!store.routed_account_is_available(
            RoutedProvider::Claude,
            None,
            "fable-spent",
            Some("claude-fable-1"),
            200,
        ));
    }

    #[test]
    fn a_project_override_limits_eligible_accounts_before_any_costing() {
        let mut store = test_store();
        let mut held = healthy_claude_account("held", 92.0, 100);
        held.health.as_mut().unwrap().blocked_until = Some(300);
        let mut private = healthy_claude_account("private", 35.0, 100);
        private.project_id = Some("p".into());
        let mut right = healthy_claude_account("right", 90.0, 100);
        right.sort_order = 2;
        let mut left = healthy_claude_account("left", 40.0, 100);
        left.sort_order = 2;
        store.accounts = vec![right, held, left, private];
        let ids = |project| {
            store
                .eligible_routed_accounts(
                    RoutedProvider::Claude,
                    project,
                    None,
                    None,
                    Some("opus"),
                    200,
                )
                .into_iter()
                .map(|account| account.id.as_str())
                .collect::<Vec<_>>()
        };
        assert_eq!(ids(None), vec!["left", "right"]);
        assert_eq!(ids(Some("p")), vec!["private", "left", "right"]);
        store.project_overrides.insert(
            "p".into(),
            AccountOverrides {
                anthropic_account_id: Some("held".into()),
                ..Default::default()
            },
        );
        assert!(store
            .eligible_routed_accounts(
                RoutedProvider::Claude,
                Some("p"),
                None,
                None,
                Some("opus"),
                200
            )
            .is_empty());
        let eligible = store.eligible_routed_accounts(
            RoutedProvider::Claude,
            Some("p"),
            Some("private"),
            None,
            Some("opus"),
            200,
        );
        assert_eq!(
            eligible
                .iter()
                .map(|account| account.id.as_str())
                .collect::<Vec<_>>(),
            vec!["private"]
        );
    }

    #[test]
    fn unavailable_explicit_override_does_not_fall_back() {
        let mut store = test_store();
        store.accounts = vec![
            healthy_claude_account("explicit", 0.0, 100),
            healthy_claude_account("fallback", 90.0, 100),
        ];

        assert!(store
            .eligible_routed_accounts(
                RoutedProvider::Claude,
                None,
                Some("explicit"),
                None,
                Some("opus"),
                200
            )
            .into_iter()
            .next()
            .is_none());
    }

    #[test]
    fn explicit_api_key_override_remains_selectable() {
        let mut store = test_store();
        let mut key = test_account(ApiProvider::Anthropic, api_key_auth("sk-ant-project"));
        key.id = "project-key".to_string();
        store.accounts = vec![key, healthy_claude_account("subscription", 90.0, 100)];

        assert_eq!(
            store
                .eligible_routed_accounts(
                    RoutedProvider::Claude,
                    None,
                    Some("project-key"),
                    None,
                    Some("opus"),
                    200
                )
                .into_iter()
                .next()
                .expect("an explicit API-key override is not subscription routing")
                .id,
            "project-key"
        );
    }

    #[test]
    fn pinned_private_profile_is_available_only_inside_its_project() {
        let mut store = test_store();
        let mut private = test_account(
            ApiProvider::Anthropic,
            ProviderAuth::ClaudeProfile { oauth: None },
        );
        private.id = "private-profile".to_string();
        private.project_id = Some("project-a".to_string());
        store.accounts = vec![private];

        assert!(store.routed_account_is_available(
            RoutedProvider::Claude,
            Some("project-a"),
            "private-profile",
            Some("opus"),
            200,
        ));
        assert!(!store.routed_account_is_available(
            RoutedProvider::Claude,
            Some("project-b"),
            "private-profile",
            Some("opus"),
            200,
        ));
    }

    #[test]
    fn a_healthy_pin_remains_available_while_another_account_has_more_headroom() {
        let mut store = test_store();
        store.accounts = vec![
            healthy_claude_account("pinned", 20.0, 100),
            healthy_claude_account("roomier", 90.0, 100),
        ];

        assert!(store.routed_account_is_available(
            RoutedProvider::Claude,
            None,
            "pinned",
            None,
            200
        ));
    }

    #[test]
    fn a_profile_with_no_snapshot_yet_is_selectable() {
        let mut store = test_store();
        let mut fresh = test_account(
            ApiProvider::Anthropic,
            ProviderAuth::ClaudeProfile { oauth: None },
        );
        fresh.id = "fresh".to_string();
        store.accounts = vec![healthy_claude_account("measured", 40.0, 100), fresh];

        assert!(store
            .eligible_routed_accounts(RoutedProvider::Claude, None, None, None, None, 200)
            .iter()
            .any(|account| account.id == "fresh"));
        assert!(store.routed_account_is_available(
            RoutedProvider::Claude,
            None,
            "fresh",
            None,
            200
        ));
    }

    #[test]
    fn a_blocked_profile_is_unavailable_however_stale_its_snapshot() {
        let mut store = test_store();
        let mut blocked = healthy_claude_account("blocked", 90.0, 100);
        blocked.health.as_mut().unwrap().blocked_until = Some(300);
        store.accounts = vec![blocked];

        assert!(store
            .eligible_routed_accounts(RoutedProvider::Claude, None, None, None, None, 200)
            .into_iter()
            .next()
            .is_none());
        assert!(!store.routed_account_is_available(
            RoutedProvider::Claude,
            None,
            "blocked",
            None,
            200
        ));
    }

    #[test]
    fn credit_depletion_stays_unavailable_without_a_time_expiry() {
        let mut store = test_store();
        let mut depleted = healthy_claude_account("depleted", 90.0, 100);
        depleted.health.as_mut().unwrap().held = Some(AccountHold {
            since: 150,
            kind: AccountHoldKind::Credits,
            detail: "credits_required".to_string(),
        });
        store.accounts = vec![depleted];

        assert!(store
            .eligible_routed_accounts(RoutedProvider::Claude, None, None, None, None, i64::MAX)
            .into_iter()
            .next()
            .is_none());
    }

    #[test]
    fn a_hold_persisted_as_depleted_reads_as_credits() {
        let health: ProviderAccountHealth = serde_json::from_value(serde_json::json!({
            "windows": [],
            "depleted": {"since": 150, "detail": "credits_required"},
            "capturedAt": 100
        }))
        .unwrap();

        let hold = health.held.as_ref().expect("legacy hold read");
        assert_eq!(hold.kind, AccountHoldKind::Credits);
        assert!(health.is_blocked(i64::MAX));
        let written = serde_json::to_value(&health).unwrap();
        assert_eq!(written["held"]["kind"], "credits");
        assert!(written.get("depleted").is_none());
    }

    #[test]
    fn an_exhausted_window_stops_excluding_once_it_has_reset() {
        let mut store = test_store();
        let mut spent = healthy_claude_account("spent", 0.0, 100);
        spent.health.as_mut().unwrap().windows[0].resets_at = Some(500);
        store.accounts = vec![spent];

        assert!(
            store
                .eligible_routed_accounts(RoutedProvider::Claude, None, None, None, None, 200)
                .into_iter()
                .next()
                .is_none(),
            "an empty window still standing excludes the account"
        );
        assert!(!store.routed_account_is_available(
            RoutedProvider::Claude,
            None,
            "spent",
            None,
            200
        ));

        assert!(
            store
                .eligible_routed_accounts(RoutedProvider::Claude, None, None, None, None, 600)
                .into_iter()
                .next()
                .is_some(),
            "after the window resets the account becomes eligible again"
        );
        assert!(store.routed_account_is_available(
            RoutedProvider::Claude,
            None,
            "spent",
            None,
            600
        ));
    }

    fn codex_account(id: &str, remaining: Option<f64>, captured_at: i64) -> ProviderAccount {
        let mut account = test_account(ApiProvider::OpenAI, oauth_auth(&format!("{id}-auth-json")));
        account.id = id.to_string();
        account.health = remaining.map(|remaining| ProviderAccountHealth {
            windows: vec![cairn_models_types::usage::ProviderUsageWindow {
                id: "primary".to_string(),
                label: "5-hour window".to_string(),
                scope: cairn_models_types::usage::ProviderUsageScope::Session,
                scope_target: None,
                used_percent: 100.0 - remaining,
                remaining_percent: remaining,
                resets_at: None,
                reset_at_text: None,
                window_duration_mins: Some(300),
            }],
            blocked_until: None,
            blocked_until_declared: false,
            held: None,
            captured_at,
            windows_captured_at: Some(captured_at),
        });
        account
    }

    #[test]
    fn codex_eligibility_excludes_a_blocked_account_until_expiry() {
        let mut store = test_store();
        store.accounts = vec![
            codex_account("busy", Some(15.0), 100),
            codex_account("free", Some(70.0), 100),
        ];

        store.accounts[1].health.as_mut().unwrap().blocked_until = Some(300);
        assert!(!store.routed_account_is_available(RoutedProvider::Codex, None, "free", None, 200));
        assert!(
            store.routed_account_is_available(RoutedProvider::Codex, None, "free", None, 400),
            "the block lifts on its own once it expires"
        );
    }

    #[test]
    fn api_key_fallback_skips_a_blocked_key_and_respects_exclusions() {
        let mut store = test_store();
        let mut first = healthy_claude_account("first", 100.0, 100);
        first.auth = api_key_auth("first-key");
        first.health.as_mut().unwrap().blocked_until = Some(300);
        let mut second = test_account(ApiProvider::Anthropic, api_key_auth("second-key"));
        second.id = "second".into();
        second.sort_order = first.sort_order + 1;
        store.accounts = vec![first, second];

        let fallback = |excluded| {
            store
                .eligible_routed_api_key_fallback(
                    RoutedProvider::Claude,
                    None,
                    excluded,
                    Some("opus"),
                    200,
                )
                .map(|account| account.id.as_str())
        };
        assert_eq!(fallback(None), Some("second"));
        assert_eq!(fallback(Some("second")), None);
    }

    #[test]
    fn an_openai_api_key_is_not_routed_by_usage() {
        let mut store = test_store();
        let mut key = test_account(ApiProvider::OpenAI, api_key_auth("sk-test"));
        key.id = "key".to_string();
        store.accounts = vec![key];

        assert!(store
            .eligible_routed_accounts(RoutedProvider::Codex, None, None, None, None, 200)
            .into_iter()
            .next()
            .is_none());
        assert!(!store.routed_account_is_available(RoutedProvider::Codex, None, "key", None, 200));
    }

    #[test]
    fn routing_never_crosses_providers() {
        let mut store = test_store();
        let mut profile = test_account(
            ApiProvider::Anthropic,
            ProviderAuth::ClaudeProfile { oauth: None },
        );
        profile.id = "claude".to_string();
        store.accounts = vec![profile, codex_account("codex", Some(50.0), 100)];

        assert_eq!(
            store
                .eligible_routed_accounts(RoutedProvider::Codex, None, None, None, None, 200)
                .into_iter()
                .next()
                .unwrap()
                .id,
            "codex"
        );
        assert_eq!(
            store
                .eligible_routed_accounts(RoutedProvider::Claude, None, None, None, None, 200)
                .into_iter()
                .next()
                .unwrap()
                .id,
            "claude"
        );
    }

    #[test]
    fn api_provider_serde_roundtrip() {
        let provider = ApiProvider::Anthropic;
        let json = serde_json::to_string(&provider).unwrap();
        assert_eq!(json, r#""anthropic""#);
    }

    #[test]
    fn accounts_for_provider_sorted() {
        let mut store = test_store();
        let mut acc_b = test_account(ApiProvider::Anthropic, api_key_auth("b"));
        acc_b.sort_order = 1;
        acc_b.label = "B".to_string();
        let mut acc_a = test_account(ApiProvider::Anthropic, api_key_auth("a"));
        acc_a.sort_order = 0;
        acc_a.label = "A".to_string();

        store.accounts.push(acc_b);
        store.accounts.push(acc_a);

        let accounts = store.accounts_for_provider(ApiProvider::Anthropic, None);
        assert_eq!(accounts.len(), 2);
        assert_eq!(accounts[0].label, "A");
        assert_eq!(accounts[1].label, "B");
    }

    fn custom(
        base_url: &str,
        api_key: Option<&str>,
        headers: &[(&str, &str)],
        models: CustomModelPolicy,
    ) -> Result<ProviderAuth, String> {
        let headers: Vec<(String, String)> = headers
            .iter()
            .map(|(name, value)| (name.to_string(), value.to_string()))
            .collect();
        ProviderAuth::custom_endpoint(
            base_url,
            CustomProtocol::OpenAiChatCompletions,
            api_key,
            &headers,
            models,
            CustomSampling::default(),
            DEFAULT_CUSTOM_MAX_OUTPUT_TOKENS,
        )
    }

    #[test]
    fn an_image_provider_lists_its_models_and_defaults_its_capabilities() {
        let images = |models| {
            ProviderAuth::custom_endpoint(
                "http://spark:8080",
                CustomProtocol::OpenAiImages,
                None,
                &[],
                models,
                CustomSampling::default(),
                DEFAULT_CUSTOM_MAX_OUTPUT_TOKENS,
            )
        };
        images(CustomModelPolicy::Discover).unwrap_err();
        let chat = custom("http://host:8000", None, &[], CustomModelPolicy::Discover).unwrap();
        assert_eq!(
            chat.with_image_capabilities(ImageCapabilities::openai_gpt_image())
                .image_capabilities(),
            None
        );
    }

    fn base_url_of(auth: &ProviderAuth) -> &str {
        match auth {
            ProviderAuth::CustomEndpoint { base_url, .. } => base_url,
            _ => panic!("expected a custom endpoint"),
        }
    }

    #[test]
    fn an_explicit_path_is_taken_literally() {
        for (given, expected) in [
            (
                "https://gw.example.com/inference/v2/",
                "https://gw.example.com/inference/v2",
            ),
            (
                "https://gw.example.com/openai",
                "https://gw.example.com/openai",
            ),
        ] {
            let auth = custom(given, None, &[], CustomModelPolicy::Discover).unwrap();
            assert_eq!(base_url_of(&auth), expected, "for {given}");
        }
    }

    #[test]
    fn an_ambiguous_or_unsafe_address_is_refused_at_the_boundary() {
        let cases = [
            ("ftp://host/v1", "http or https"),
            ("not a url", "invalid endpoint URL"),
            ("http://user:pass@host:8000/v1", "API key field"),
            ("http://host:8000/v1?key=abc", "query string"),
            ("http://host:8000/v1#frag", "query string or fragment"),
        ];
        for (given, expected) in cases {
            let error = custom(given, None, &[], CustomModelPolicy::Discover)
                .expect_err(&format!("{given} should be refused"));
            assert!(error.contains(expected), "for {given}: {error}");
        }
    }

    #[test]
    fn a_header_cairn_already_sets_cannot_be_overridden() {
        custom(
            "http://host:8000/v1",
            None,
            &[("Authorization", "Bearer x")],
            CustomModelPolicy::Discover,
        )
        .expect_err("authorization is Cairn's");
    }

    #[test]
    fn a_header_set_twice_or_malformed_is_refused() {
        custom(
            "http://host:8000/v1",
            None,
            &[("x-tenant", "a"), ("X-Tenant", "b")],
            CustomModelPolicy::Discover,
        )
        .expect_err("one header, one value");

        custom(
            "http://host:8000/v1",
            None,
            &[("x tenant", "a")],
            CustomModelPolicy::Discover,
        )
        .expect_err("a space is not a header name");
    }

    #[test]
    fn an_explicit_model_list_keeps_its_ids_exactly() {
        let auth = custom(
            "http://host:8000/v1",
            None,
            &[],
            CustomModelPolicy::Explicit {
                ids: vec![
                    "  qwen3.8-27b  ".into(),
                    "Meta-Llama-3.1-8B-Instruct".into(),
                    "qwen3.8-27b".into(),
                    "   ".into(),
                ],
            },
        )
        .unwrap();
        let ProviderAuth::CustomEndpoint {
            models: CustomModelPolicy::Explicit { ids },
            ..
        } = &auth
        else {
            panic!("expected an explicit list");
        };
        assert_eq!(ids, &["qwen3.8-27b", "Meta-Llama-3.1-8B-Instruct"]);
    }

    fn embedding(id: &str, dims: u32) -> CustomEmbeddingModel {
        CustomEmbeddingModel {
            id: id.into(),
            dims,
            widths: Default::default(),
        }
    }

    #[test]
    fn embedding_models_are_declared_beside_chat_models_and_validated() {
        use cairn_models_types::embedding::EmbeddingWidths;
        let chat = custom(
            "http://hub/v1",
            Some("sk"),
            &[],
            CustomModelPolicy::Discover,
        )
        .unwrap();
        let auth = chat
            .clone()
            .with_embedding_models(vec![embedding("  qwen/qwen3-embedding-4b ", 2560)])
            .unwrap();
        let ProviderAuth::CustomEndpoint { embeddings, .. } = &auth else {
            panic!("a custom endpoint")
        };
        assert_eq!(embeddings, &[embedding("qwen/qwen3-embedding-4b", 2560)]);
        assert!(format!("{auth:?}").contains("qwen/qwen3-embedding-4b"));

        for (models, refusal) in [
            (vec![embedding(" ", 768)], "needs an id"),
            (
                vec![embedding("a", 768), embedding("a", 768)],
                "declared twice",
            ),
            (vec![embedding("a", 0)], "needs its width"),
            (
                vec![CustomEmbeddingModel {
                    widths: EmbeddingWidths::UpTo { min: 1024 },
                    ..embedding("a", 768)
                }],
                "floor of 1024",
            ),
        ] {
            let error = chat.clone().with_embedding_models(models).unwrap_err();
            assert!(error.contains(refusal), "{error}");
        }

        let decisions = ProviderAuth::custom_endpoint(
            "http://gateway/v1",
            CustomProtocol::Decisions,
            None,
            &[],
            CustomModelPolicy::Explicit {
                ids: vec!["typesafe-ai/jev".into()],
            },
            CustomSampling::default(),
            DEFAULT_CUSTOM_MAX_OUTPUT_TOKENS,
        )
        .unwrap();
        assert!(decisions
            .clone()
            .with_embedding_models(vec![embedding("e", 768)])
            .unwrap_err()
            .contains("not an openai-decisions one"));
        assert!(decisions.with_embedding_models(Vec::new()).is_ok());
    }

    #[test]
    fn an_empty_explicit_list_is_a_provider_that_can_never_serve() {
        custom(
            "http://host:8000/v1",
            None,
            &[],
            CustomModelPolicy::Explicit { ids: vec![] },
        )
        .expect_err("nothing to serve");
    }

    #[test]
    fn a_blank_api_key_is_no_key_rather_than_an_empty_bearer() {
        let auth = custom(
            "http://host:8000/v1",
            Some("   "),
            &[],
            CustomModelPolicy::Discover,
        )
        .unwrap();
        assert_eq!(auth.credential_value(), None);
        assert_eq!(auth.auth_type_label(), "custom_endpoint");
    }

    #[test]
    fn a_custom_account_serves_exactly_its_own_backend() {
        let auth = custom(
            "http://host:8000/v1",
            None,
            &[],
            CustomModelPolicy::Discover,
        )
        .unwrap();
        let mut account = test_account(ApiProvider::Custom, auth);
        account.id = "acc_spark".to_string();
        assert!(account.serves_backend("custom:acc_spark"));
        assert!(!account.serves_backend("custom:acc_other"));
        assert!(!account.serves_backend("ollama"));
    }

    #[test]
    fn provider_auth_type_labels() {
        assert_eq!(api_key_auth("x").auth_type_label(), "api_key");
        assert_eq!(oauth_auth("x").auth_type_label(), "oauth_token");
        assert_eq!(
            ProviderAuth::<String>::ClaudeProfile { oauth: None }.auth_type_label(),
            "claude_profile"
        );
    }

    #[test]
    fn api_provider_as_str() {
        assert_eq!(ApiProvider::Anthropic.as_str(), "anthropic");
        assert_eq!(ApiProvider::OpenAI.as_str(), "openai");
        assert_eq!(ApiProvider::Google.as_str(), "google");
        assert_eq!(ApiProvider::GitHub.as_str(), "github");
    }

    #[test]
    fn api_provider_serde_aliases() {
        assert_eq!(
            serde_json::from_str::<ApiProvider>(r#""anthropic""#).unwrap(),
            ApiProvider::Anthropic
        );
        assert_eq!(
            serde_json::from_str::<ApiProvider>(r#""opencode""#).unwrap(),
            ApiProvider::OpenCode
        );
        assert_eq!(
            serde_json::from_str::<ApiProvider>(r#""typesafe""#).unwrap(),
            ApiProvider::TypeSafe
        );
        assert_eq!(
            serde_json::from_str::<ApiProvider>(r#""openai""#).unwrap(),
            ApiProvider::OpenAI
        );
        assert_eq!(
            serde_json::from_str::<ApiProvider>(r#""github""#).unwrap(),
            ApiProvider::GitHub
        );

        assert_eq!(
            serde_json::from_str::<ApiProvider>(r#""open_ai""#).unwrap(),
            ApiProvider::OpenAI,
            "open_ai alias should work"
        );
        assert_eq!(
            serde_json::from_str::<ApiProvider>(r#""open_a_i""#).unwrap(),
            ApiProvider::OpenAI,
            "open_a_i alias should work (serde rename_all mangling)"
        );
        assert_eq!(
            serde_json::from_str::<ApiProvider>(r#""git_hub""#).unwrap(),
            ApiProvider::GitHub,
            "git_hub alias should work"
        );
    }

    #[test]
    fn api_provider_serializes_canonical() {
        assert_eq!(
            serde_json::to_string(&ApiProvider::OpenAI).unwrap(),
            r#""openai""#
        );
        assert_eq!(
            serde_json::to_string(&ApiProvider::GitHub).unwrap(),
            r#""github""#
        );
    }

    #[test]
    fn debug_never_prints_a_secret() {
        let secret = "SENTINEL-SECRET";
        let auths = [
            api_key_auth(secret),
            oauth_auth(secret),
            ProviderAuth::ClaudeProfile {
                oauth: Some(format!(r#"{{"refreshToken":"{secret}"}}"#)),
            },
            relay_target(secret, None),
        ];
        for auth in &auths {
            let debug = format!("{auth:?}");
            assert!(!debug.contains(secret), "{debug}");
            assert!(debug.contains(REDACTED), "{debug}");
        }
        let account = test_account(ApiProvider::Anthropic, auths[2].clone());
        assert!(!format!("{account:?}").contains(secret));
        assert!(!format!("{:?}", CodexAuth::ApiKey(secret)).contains(secret));
        assert!(!format!("{:?}", ClaudeAuth::ApiKey(secret)).contains(secret));
    }

    fn relay_target(api_key: &str, cluster: Option<&str>) -> ProviderAuth {
        ProviderAuth::actual_target(
            ActualTargetKind::Relay,
            "https://api.actual.inc",
            Some(api_key),
            cluster,
        )
        .expect("a relay target with a credential is valid")
    }

    #[test]
    fn a_relay_target_without_a_credential_is_refused_at_the_boundary() {
        for missing in [None, Some("   ")] {
            ProviderAuth::actual_target(
                ActualTargetKind::Relay,
                "https://api.actual.inc",
                missing,
                None,
            )
            .unwrap_err();
        }
    }

    #[test]
    fn a_local_target_refuses_a_credential_and_a_cluster_pin() {
        ProviderAuth::actual_target(
            ActualTargetKind::Local,
            "http://127.0.0.1:8080",
            Some("ac_key"),
            None,
        )
        .unwrap_err();

        ProviderAuth::actual_target(
            ActualTargetKind::Local,
            "http://127.0.0.1:8080",
            None,
            Some("cluster-1"),
        )
        .unwrap_err();
    }

    #[test]
    fn an_actual_target_canonicalizes_its_endpoint_and_trims_blank_fields() {
        let auth = ProviderAuth::actual_target(
            ActualTargetKind::Relay,
            "  https://api.actual.inc/  ",
            Some("  ac_key  "),
            Some("   "),
        )
        .unwrap();
        let ProviderAuth::ActualTarget {
            base_url,
            api_key,
            cluster_id,
            kind,
        } = auth
        else {
            panic!("expected an Actual target");
        };
        assert_eq!(base_url, "https://api.actual.inc");
        assert_eq!(api_key.as_deref(), Some("ac_key"));
        assert_eq!(cluster_id, None);
        assert_eq!(kind, ActualTargetKind::Relay);

        assert!(
            ProviderAuth::actual_target(ActualTargetKind::Local, "not-a-url", None, None).is_err()
        );
    }

    #[test]
    fn account_info_shows_the_target_but_never_the_relay_credential() {
        let account = test_account(
            ApiProvider::Actual,
            relay_target("ac_live_supersecret", Some("cluster-7")),
        );
        let info = AccountInfo::from(&account);
        let json = serde_json::to_string(&info).unwrap();
        assert!(
            !json.contains("ac_live_supersecret"),
            "the relay credential must not reach the frontend: {json}"
        );
        assert_eq!(info.base_url.as_deref(), Some("https://api.actual.inc"));
        assert_eq!(info.target_kind.as_deref(), Some("relay"));
        assert_eq!(info.cluster_id.as_deref(), Some("cluster-7"));
        assert_eq!(info.auth_type, "actual_target");
    }

    #[test]
    fn the_actual_provider_key_is_stable() {
        assert_eq!(ApiProvider::Actual.as_str(), "actual");
        assert_eq!(
            serde_json::to_string(&ApiProvider::Actual).unwrap(),
            r#""actual""#
        );
        assert_eq!(
            serde_json::from_str::<ApiProvider>(r#""actual""#).unwrap(),
            ApiProvider::Actual
        );
    }
}
