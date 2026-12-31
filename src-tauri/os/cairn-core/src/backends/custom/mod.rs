#[doc(hidden)]
pub mod adapter;
#[doc(hidden)]
pub mod models;

use crate::backends::session_login::{refused_login, LoginRefusal};
use crate::backends::{
    AgentBackend, CompletionError, CompletionFailure, CompletionOutcome, CompletionRequest,
    CompletionShape, SessionConfig,
};
use crate::credentials::{
    ApiProvider, CredentialAccess, CustomEmbeddingModel, CustomModelPolicy, CustomProtocol,
    CustomSampling, LoginError, ProviderAccount, ProviderAuth, SecretRef,
};
use crate::orchestrator::Orchestrator;
use cairn_common::security::BrokeredSecret;
use cairn_models::image_wire::ImagesEndpoint;
use cairn_models::interface::decide::DecisionRoute;
use cairn_models::interface::image::ImageRoute;
use cairn_models::interface::speak::SpeechRoute;
use cairn_models::speech_wire::openai_speech::OpenAiSpeechEndpoint;
use cairn_models::types::catalog::DiscoveredModel;
use cairn_models::types::catalog::{self, ServedVerb, Verb, Wire};
use cairn_models::types::decision::MeasuredBy;
use cairn_models::types::image::ImageCapabilities;
use cairn_models::wire::decisions::http::DecisionsEndpoint;
use cairn_models::wire::openai_compat::http::Endpoint;

#[derive(Debug, Clone)]
#[doc(hidden)]
pub struct CustomProviderConfig<H = Vec<(String, String)>> {
    #[doc(hidden)]
    pub account_id: String,
    #[doc(hidden)]
    pub display_name: String,
    #[doc(hidden)]
    pub base_url: String,
    #[doc(hidden)]
    pub protocol: CustomProtocol,
    #[doc(hidden)]
    pub headers: H,
    #[doc(hidden)]
    pub models: CustomModelPolicy,
    #[doc(hidden)]
    pub sampling: CustomSampling,
    #[doc(hidden)]
    pub max_output_tokens: i64,
    #[doc(hidden)]
    pub embeddings: Vec<CustomEmbeddingModel>,
    #[doc(hidden)]
    pub images: Option<ImageCapabilities>,
}

fn configured_account(
    orch: &Orchestrator,
    account_id: &str,
    project_id: Option<&str>,
) -> Result<ProviderAccount<SecretRef>, LoginError> {
    orch.provider_metadata()
        .map_err(LoginError::Unavailable)?
        .and_then(|metadata| {
            metadata
                .accounts_for_provider(ApiProvider::Custom, project_id)
                .into_iter()
                .find(|account| account.id == account_id)
                .cloned()
        })
        .ok_or_else(|| {
            "this custom provider is no longer configured; add it again in Settings → Providers"
                .into()
        })
}

// WHY: an endpoint's URL is in the metadata and its key is in the slot. Writers change both under
// the metadata lease, so reading both under it keeps a new key from going to the old URL.
pub(crate) fn resolve_endpoint(
    orch: &Orchestrator,
    provider: ApiProvider,
    account_id: &str,
    purpose: &str,
    access: CredentialAccess,
) -> Result<ProviderAuth<BrokeredSecret>, LoginError> {
    orch.edit_provider_metadata(|metadata| {
        let account = metadata
            .accounts
            .iter()
            .find(|account| account.id == account_id && account.api_provider == provider)
            .ok_or("The selected provider account is no longer configured")?;
        let auth = match orch.provider_secret_backend() {
            Some(broker) => account
                .resolve_brokered_auth_with_access(&*broker, purpose, access)
                .map_err(LoginError::from),
            None => account.auth.clone().try_map_secrets(|_, _| {
                Err(LoginError::Unavailable(
                    "The provider credential store is unavailable".into(),
                ))
            }),
        };
        Ok((auth, false))
    })?
}

impl CustomProviderConfig<()> {
    fn describe(
        orch: &Orchestrator,
        account_id: &str,
        project_id: Option<&str>,
    ) -> Result<Self, String> {
        let account = configured_account(orch, account_id, project_id)?;
        Self::from_auth(account.id, account.label, account.auth, ())
    }
}

impl CustomProviderConfig {
    pub(crate) fn resolve(
        orch: &Orchestrator,
        account_id: &str,
        project_id: Option<&str>,
    ) -> Result<Self, String> {
        Self::resolve_with_access(
            orch,
            account_id,
            project_id,
            CredentialAccess::PromptAllowed,
        )
        .map_err(String::from)
    }

    pub(crate) fn resolve_with_access(
        orch: &Orchestrator,
        account_id: &str,
        project_id: Option<&str>,
        access: CredentialAccess,
    ) -> Result<Self, LoginError> {
        let account = configured_account(orch, account_id, project_id)?;
        let auth = resolve_endpoint(
            orch,
            ApiProvider::Custom,
            &account.id,
            "custom provider request",
            access,
        )?;
        let headers = match &auth {
            ProviderAuth::CustomEndpoint {
                protocol,
                api_key,
                headers,
                ..
            } => {
                let operator: Vec<(String, String)> = headers
                    .iter()
                    .map(|header| (header.name.clone(), header.value.expose().to_string()))
                    .collect();
                request_headers(
                    *protocol,
                    api_key.as_ref().map(BrokeredSecret::expose),
                    &operator,
                )
            }
            _ => Vec::new(),
        };
        Ok(Self::from_auth(account.id, account.label, auth, headers)?)
    }
}

impl<H> CustomProviderConfig<H> {
    fn from_auth<S>(
        account_id: String,
        display_name: String,
        auth: ProviderAuth<S>,
        headers: H,
    ) -> Result<Self, String> {
        let ProviderAuth::CustomEndpoint {
            base_url,
            protocol,
            models,
            sampling,
            max_output_tokens,
            embeddings,
            images,
            ..
        } = auth
        else {
            return Err(format!("account {account_id} is not a custom endpoint"));
        };
        Ok(Self {
            account_id,
            display_name,
            base_url,
            protocol,
            headers,
            models,
            sampling,
            max_output_tokens,
            embeddings,
            images: images.map(|images| *images),
        })
    }

    pub(crate) fn backend_key(&self) -> String {
        catalog::custom_key(&self.account_id)
    }

    #[doc(hidden)]
    pub fn chat_url(&self) -> String {
        format!("{}/chat/completions", self.base_url)
    }

    #[doc(hidden)]
    pub fn models_url(&self) -> String {
        format!("{}/models", self.base_url)
    }

    pub(crate) fn decisions_url(&self) -> String {
        format!("{}/decisions", self.base_url)
    }

    #[doc(hidden)]
    pub fn require_turns(&self) -> Result<(), String> {
        match self.protocol {
            CustomProtocol::OpenAiChatCompletions => Ok(()),
            CustomProtocol::Decisions => Err(format!(
                "{} speaks the Decisions protocol, which answers decisions only; it cannot run an agent or a response. Choose a chat provider for this.",
                self.display_name
            )),
            CustomProtocol::OpenAiImages => Err(format!(
                "{} speaks the OpenAI Images protocol, which draws images only; it cannot run an agent or a response. Choose a chat provider for this.",
                self.display_name
            )),
            CustomProtocol::OpenAiSpeech | CustomProtocol::ElevenLabs => Err(format!(
                "{} speaks speech only (the {} protocol); it cannot run an agent or a response. Choose a chat provider for this.",
                self.display_name,
                self.protocol.as_str()
            )),
        }
    }

    #[doc(hidden)]
    pub fn serves(&self) -> Vec<ServedVerb> {
        let wire = self.wire();
        let decide = |measured_by| ServedVerb {
            verb: Verb::Decide(cairn_models::types::decision::DecideCapabilities::measured(
                measured_by,
            )),
            wire,
        };
        match self.protocol {
            CustomProtocol::OpenAiChatCompletions => {
                let mut serves = ServedVerb::conversation(wire);
                serves.push(decide(MeasuredBy::Logprobs));
                serves
            }
            CustomProtocol::Decisions => vec![decide(MeasuredBy::Native)],
            CustomProtocol::OpenAiImages => vec![ServedVerb {
                verb: Verb::Image(
                    self.images
                        .clone()
                        .unwrap_or_else(ImageCapabilities::openai_images_minimal),
                ),
                wire,
            }],
            CustomProtocol::OpenAiSpeech | CustomProtocol::ElevenLabs => Vec::new(),
        }
    }

    #[doc(hidden)]
    pub fn wire(&self) -> Wire {
        match self.protocol {
            CustomProtocol::OpenAiChatCompletions => Wire::OpenAiChatCompletions,
            CustomProtocol::Decisions => Wire::OpenAiDecisions,
            CustomProtocol::OpenAiImages => Wire::OpenAiImages,
            CustomProtocol::OpenAiSpeech => Wire::OpenAiSpeech,
            CustomProtocol::ElevenLabs => Wire::ElevenLabsStreamInput,
        }
    }
}

impl CustomProviderConfig {
    #[doc(hidden)]
    pub fn decision_route(&self) -> Result<DecisionRoute, String> {
        let provider_name = self.display_name.clone();
        let backend_key = self.backend_key();
        let headers = self.headers.clone();
        match self.protocol {
            CustomProtocol::OpenAiChatCompletions => Ok(DecisionRoute::Logprobs(Endpoint {
                provider_name,
                backend_key,
                chat_url: self.chat_url(),
                headers,
                withdrawal: None,
            })),
            CustomProtocol::Decisions => Ok(DecisionRoute::Native(DecisionsEndpoint {
                provider_name,
                backend_key,
                url: self.decisions_url(),
                headers,
                context_limits: None,
                connect_timeout: None,
                extras: Default::default(),
                withdrawal: None,
            })),
            CustomProtocol::OpenAiImages => Err(format!(
                "{} speaks the OpenAI Images protocol, which cannot answer a decision",
                self.display_name
            )),
            CustomProtocol::OpenAiSpeech | CustomProtocol::ElevenLabs => Err(format!(
                "{} speaks speech only; it cannot answer a decision",
                self.display_name
            )),
        }
    }

    pub(crate) fn image_route(&self) -> Result<ImageRoute, String> {
        match self.protocol {
            CustomProtocol::OpenAiImages => Ok(ImageRoute::OpenAi(ImagesEndpoint {
                provider_name: self.display_name.clone(),
                backend_key: self.backend_key(),
                base_url: self.base_url.trim_end_matches('/').to_string(),
                headers: self.headers.clone(),
            })),
            protocol => Err(format!(
                "{} speaks the {} protocol, which draws no images",
                self.display_name,
                protocol.as_str()
            )),
        }
    }

    pub(crate) fn speech_route(&self) -> Result<SpeechRoute, String> {
        match self.protocol {
            CustomProtocol::OpenAiSpeech => Ok(SpeechRoute::OpenAiSpeech(OpenAiSpeechEndpoint {
                provider_name: self.display_name.clone(),
                url: format!("{}/audio/speech", self.base_url.trim_end_matches('/')),
                headers: self.headers.clone(),
            })),
            CustomProtocol::ElevenLabs => {
                let key = self
                    .headers
                    .iter()
                    .find(|(name, _)| name.eq_ignore_ascii_case(ELEVENLABS_KEY_HEADER))
                    .map(|(_, value)| value.as_str())
                    .filter(|key| !key.trim().is_empty())
                    .ok_or_else(|| {
                        format!(
                            "{} has no ElevenLabs API key; add one in Settings → Providers",
                            self.display_name
                        )
                    })?;
                Ok(cairn_models::speak::elevenlabs::route_for(
                    key,
                    Some(&self.base_url),
                ))
            }
            protocol => Err(format!(
                "{} speaks the {} protocol, which speaks no audio",
                self.display_name,
                protocol.as_str()
            )),
        }
    }
}

const ELEVENLABS_KEY_HEADER: &str = "xi-api-key";

#[doc(hidden)]
pub fn request_headers(
    protocol: CustomProtocol,
    api_key: Option<&str>,
    operator: &[(String, String)],
) -> Vec<(String, String)> {
    let mut headers = vec![("content-type".to_string(), "application/json".to_string())];
    if let Some(key) = api_key {
        headers.push(match protocol {
            CustomProtocol::ElevenLabs => (ELEVENLABS_KEY_HEADER.to_string(), key.to_string()),
            CustomProtocol::OpenAiChatCompletions
            | CustomProtocol::Decisions
            | CustomProtocol::OpenAiImages
            | CustomProtocol::OpenAiSpeech => {
                ("authorization".to_string(), format!("Bearer {key}"))
            }
        });
    }
    headers.extend(operator.iter().cloned());
    headers
}

#[derive(Debug, Clone)]
pub struct CustomBackend {
    account_id: String,
    key: String,
}

impl CustomBackend {
    pub(crate) fn new(account_id: &str) -> Self {
        Self {
            account_id: account_id.to_string(),
            key: catalog::custom_key(account_id),
        }
    }

    fn described(
        &self,
        orch: &Orchestrator,
        project_id: Option<&str>,
    ) -> Result<CustomProviderConfig<()>, String> {
        CustomProviderConfig::describe(orch, &self.account_id, project_id)
    }

    fn config(
        &self,
        orch: &Orchestrator,
        project_id: Option<&str>,
    ) -> Result<CustomProviderConfig, String> {
        CustomProviderConfig::resolve(orch, &self.account_id, project_id)
    }
}

impl AgentBackend for CustomBackend {
    fn name(&self) -> &str {
        &self.key
    }

    fn tool_result_delivery_bytes(&self, context_window_tokens: Option<i64>) -> usize {
        cairn_common::delivery::window_share_delivery_bytes(context_window_tokens)
    }

    fn is_available(&self) -> Result<(), String> {
        Ok(())
    }

    fn discover_models(&self) -> Result<Vec<DiscoveredModel>, String> {
        Err("a custom provider's models come from its configured endpoint".to_string())
    }

    fn serves(&self, orch: &Orchestrator, project_id: Option<&str>) -> Vec<ServedVerb> {
        self.described(orch, project_id)
            .map(|config| config.serves())
            .unwrap_or_default()
    }

    fn decision_route(
        &self,
        orch: &Orchestrator,
        project_id: Option<&str>,
        offer: &cairn_models::interface::SelectedOffer,
        _admitted: &crate::backends::Admitted,
    ) -> Result<(DecisionRoute, String), crate::models::decision::DecisionFailure> {
        let route = self
            .config(orch, project_id)
            .and_then(|config| config.decision_route())
            .map_err(crate::models::decision::DecisionFailure::Failed)?;
        Ok((route, offer.model.clone()))
    }

    fn zero_data_retention(
        &self,
        orch: &Orchestrator,
        project_id: Option<&str>,
        _provider: &str,
        _model: &str,
    ) -> Result<crate::backends::retention::ZdrMet, String> {
        let config = self.described(orch, project_id)?;
        crate::backends::retention::private_endpoint(&config.display_name, &config.base_url)
    }

    fn response_completion_availability(
        &self,
        orch: &Orchestrator,
        project_id: Option<&str>,
    ) -> Result<(), String> {
        self.described(orch, project_id)?.require_turns()
    }

    fn response_model_availability(
        &self,
        orch: &Orchestrator,
        project_id: Option<&str>,
        model: &str,
    ) -> Result<(), String> {
        let config = self.described(orch, project_id)?;
        if let CustomModelPolicy::Explicit { ids } = &config.models {
            return if ids.iter().any(|id| id == model) {
                Ok(())
            } else {
                Err(format!("{} does not list {model}", config.display_name))
            };
        }
        let key = config.backend_key();
        let discovered = orch
            .get_model_catalog()
            .into_iter()
            .find(|entry| entry.backend == key && entry.error.is_none())
            .map(|entry| {
                entry
                    .models
                    .iter()
                    .any(|entry| entry.model == model || entry.id == model)
            });
        match discovered {
            None => Ok(()),
            Some(true) => Ok(()),
            Some(false) => Err(format!("{} is not serving {model}", config.display_name)),
        }
    }

    fn complete(
        &self,
        request: CompletionRequest,
        orch: &Orchestrator,
        _admitted: crate::backends::Admitted,
    ) -> Result<CompletionOutcome, CompletionFailure> {
        let config = self
            .config(orch, request.project_id.as_deref())
            .map_err(CompletionError::Upstream)?;
        Ok(adapter::CustomAdapter::new(config)
            .complete(orch.models_runtime().complete.as_ref(), request)?)
    }

    fn completion_shape(&self) -> CompletionShape {
        CompletionShape::InProcess
    }

    fn start_session(
        &self,
        config: SessionConfig,
        orch: &Orchestrator,
        _admitted: crate::backends::Admitted,
    ) -> Result<(), String> {
        let provider = CustomProviderConfig::resolve_with_access(
            orch,
            &self.account_id,
            Some(&config.project_id),
            config.login().access,
        )
        .map_err(|error| {
            refused_login(
                orch,
                &config.run_id,
                LoginRefusal::on(&self.account_id)(error),
            )
        })?;
        provider.require_turns()?;
        crate::backends::http_loop::start_session(
            config,
            orch,
            adapter::CustomAdapter::new(provider),
        )
    }

    fn supports_resume(&self) -> bool {
        true
    }

    fn replays_stored_transcript(&self) -> bool {
        true
    }

    fn supports_warm_processes(&self) -> bool {
        false
    }

    fn launch_needs_host_network(
        &self,
        orch: &Orchestrator,
        project_id: Option<&str>,
        _model: Option<&str>,
    ) -> bool {
        self.described(orch, project_id).map_or(true, |config| {
            crate::backends::endpoint_needs_host_network(&config.base_url)
        })
    }

    fn runtime_launch_capability(
        &self,
        _launch: &crate::backends::RuntimeLaunch,
    ) -> Result<crate::backends::RuntimeLaunchCapability, String> {
        Ok(crate::backends::stateless_http_runtime_capability(
            &format!("custom-http:{}", self.account_id),
        ))
    }

    fn call_batch_capability(&self) -> crate::backends::CallBatchCapability {
        crate::backends::CallBatchCapability {
            shape: crate::backends::CallBatchShape::InProcess,
            max_concurrency: None,
        }
    }
}
