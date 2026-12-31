#[doc(hidden)]
pub mod adapter;
#[doc(hidden)]
pub mod http;
pub mod models;
mod usage;

#[cfg(any(test, feature = "test-utils"))]
pub use models::decode_decision_models;
pub(crate) use models::discover_catalog_blocking;
pub use usage::collect_openrouter_usage_snapshot;

pub(crate) const OPENROUTER_API_BASE: &str = "https://openrouter.ai/api/v1";

pub(crate) const OPENROUTER_DECISIONS_BASE: &str = "https://openrouter.ai/api/alpha";

pub(crate) fn embed_route(
    orch: &Orchestrator,
    admitted: &crate::backends::Admitted,
) -> Result<cairn_models::interface::embed::EmbedRoute, String> {
    use cairn_models::interface::embed::EmbedRoute;
    let api_key = openrouter_api_key(orch, CredentialAccess::PromptAllowed)?
        .ok_or_else(|| "needs an OpenRouter API key".to_string())?;
    let mut route = cairn_models::embed::openai::route_for(
        OPENROUTER_BACKEND_KEY,
        OPENROUTER_BACKEND_NAME,
        OPENROUTER_API_BASE,
        None,
        &http::openrouter_headers(api_key.expose()),
    );
    if let EmbedRoute::OpenAi(endpoint) = &mut route {
        endpoint.extras = http::provider_extras(
            &orch.get_settings().openrouter_routing,
            admitted.zero_data_retention(),
            http::Request::Whole,
        );
    }
    Ok(route)
}

fn zero_data_retention_for(
    orch: &Orchestrator,
    model: &str,
) -> Result<crate::backends::retention::ZdrMet, String> {
    use cairn_models::interface::retention::ZdrBasis;
    let model = if model.trim().is_empty() {
        "openrouter/auto"
    } else {
        model.trim()
    };
    let list = orch.models_runtime().openrouter_zdr.list().map_err(|error| {
        format!("OpenRouter's zero-retention list could not be read ({error}), so whether it has a zero-retention endpoint is unknown")
    })?;
    let fetched = chrono::DateTime::from_timestamp(list.fetched_at, 0)
        .map(|at| at.format("%Y-%m-%dT%H:%M:%SZ").to_string())
        .unwrap_or_else(|| list.fetched_at.to_string());
    let serving = list.serving(model);
    if serving.is_empty() {
        return Err(format!(
            "OpenRouter's zero-retention list (fetched {fetched}) has no endpoint for it that retains nothing; Safety Retention endpoints, which may keep prompts to screen for abuse, do not count"
        ));
    }
    let exclude: Vec<String> = list
        .endpoints
        .iter()
        .filter(|endpoint| endpoint.model_id == model && endpoint.safety_retention)
        .filter_map(|endpoint| endpoint.tag.clone())
        .collect();
    let mut providers: Vec<&str> = serving
        .iter()
        .map(|endpoint| endpoint.provider_name.as_str())
        .collect();
    providers.sort_unstable();
    providers.dedup();
    let mut detail = format!(
        "OpenRouter's zero-retention list (fetched {fetched}) has {} endpoint(s) for {model} ({}), and the request carried provider.zdr, which routes only to such endpoints",
        serving.len(),
        providers.join(", ")
    );
    if !exclude.is_empty() {
        detail.push_str(&format!(
            ", ignoring its Safety Retention endpoints ({})",
            exclude.join(", ")
        ));
    }
    Ok(crate::backends::retention::ZdrMet {
        basis: ZdrBasis::OpenRouterZdrRouting,
        detail,
        exclude,
    })
}

use crate::backends::{
    AgentBackend, CompletionError, CompletionFailure, CompletionOutcome, CompletionRequest,
    CompletionShape, SessionConfig,
};
use crate::credentials::{ApiProvider, CredentialAccess, ProviderAuth, SecretRef};
use crate::orchestrator::Orchestrator;
use cairn_common::security::BrokeredSecret;
use cairn_models::types::catalog::{
    DiscoveredModel, OptionChoice, OptionKind, ProviderOptionDescriptor, ProviderOptionKey,
};

pub(crate) const OPENROUTER_BACKEND_NAME: &str = "OpenRouter";
pub(crate) const OPENROUTER_BACKEND_KEY: &str = "openrouter";

#[derive(Debug, Clone, Copy)]
pub struct OpenRouterBackend;

pub(crate) fn openrouter_api_key(
    orch: &Orchestrator,
    access: CredentialAccess,
) -> Result<Option<BrokeredSecret>, String> {
    openrouter_api_account(orch)?
        .map(|(_, slot)| resolve_api_key(orch, &slot, access))
        .transpose()
}

fn resolve_api_key(
    orch: &Orchestrator,
    slot: &SecretRef,
    access: CredentialAccess,
) -> Result<BrokeredSecret, String> {
    orch.resolve_provider_api_key_with_access(
        ApiProvider::OpenRouter,
        slot,
        "OpenRouter request",
        access,
    )
    .map_err(String::from)
}

pub fn openrouter_api_account(orch: &Orchestrator) -> Result<Option<(String, SecretRef)>, String> {
    Ok(orch.provider_metadata()?.and_then(|metadata| {
        let account = metadata.best_account_for(
            ApiProvider::OpenRouter,
            OPENROUTER_BACKEND_KEY,
            None,
            None,
        )?;
        match &account.auth {
            ProviderAuth::ApiKey { value } => Some((account.id.clone(), value.clone())),
            _ => None,
        }
    }))
}

impl AgentBackend for OpenRouterBackend {
    fn name(&self) -> &str {
        OPENROUTER_BACKEND_NAME
    }

    fn tool_result_delivery_bytes(&self, context_window_tokens: Option<i64>) -> usize {
        cairn_common::delivery::window_share_delivery_bytes(context_window_tokens)
    }

    fn relay_route(
        &self,
        orch: &Orchestrator,
        request: crate::backends::relay::RelayRequest<'_>,
        _admitted: crate::backends::Admitted,
    ) -> Result<cairn_models::interface::relay::RelayRoute, crate::backends::relay::RelayRefusal>
    {
        use crate::backends::relay::RelayRefusal;
        let (account_id, slot) = openrouter_api_account(orch)
            .map_err(RelayRefusal::Unavailable)?
            .ok_or_else(|| {
                RelayRefusal::Unavailable("OpenRouter has no API key in this workspace".to_string())
            })?;
        let api_key = resolve_api_key(orch, &slot, CredentialAccess::PromptAllowed)
            .map_err(RelayRefusal::Unavailable)?;
        Ok(cairn_models::interface::relay::RelayRoute {
            base_url: OPENROUTER_API_BASE.to_string(),
            headers: http::openrouter_headers(api_key.expose()),
            backend_key: OPENROUTER_BACKEND_KEY.to_string(),
            provider_name: OPENROUTER_BACKEND_NAME.to_string(),
            sent_model: request.model.to_string(),
            reply_model: None,
            account_id: Some(account_id),
            withdrawal: None,
        })
    }

    fn response_completion_availability(
        &self,
        orch: &Orchestrator,
        _project_id: Option<&str>,
    ) -> Result<(), String> {
        openrouter_api_account(orch)?
            .map(|_| ())
            .ok_or_else(|| "needs an OpenRouter API key".to_string())
    }

    fn complete(
        &self,
        request: CompletionRequest,
        orch: &Orchestrator,
        admitted: crate::backends::Admitted,
    ) -> Result<CompletionOutcome, CompletionFailure> {
        use crate::backends::http_loop::{Connection, WireAdapter};
        use crate::backends::openai_compat::completion_body;
        use cairn_models::interface::complete::{CompletionCall, CompletionReply, CompletionWire};
        use std::time::Instant;

        let api_key = openrouter_api_key(orch, CredentialAccess::PromptAllowed)
            .and_then(|key| key.ok_or_else(|| "needs an OpenRouter API key".to_string()))
            .map_err(CompletionError::Upstream)?;
        let family = adapter::OpenRouterAdapter::new(orch, &admitted)
            .family(&Connection {
                api_key: Some(api_key.expose().to_string()),
            })
            .map_err(CompletionError::InvalidRequest)?;
        let body = completion_body(&request, &family)?;
        let started = Instant::now();
        let response = orch
            .models_runtime()
            .complete
            .complete(CompletionCall::whole(
                CompletionWire::Chat(&family.endpoint),
                body,
                request.timeout,
            ))
            .and_then(CompletionReply::into_chat)?;
        let text = response
            .choices
            .first()
            .and_then(|choice| choice.message.content.as_ref())
            .and_then(|content| content.as_text())
            .ok_or_else(|| CompletionError::InvalidResponse("missing text choice".to_string()))?
            .to_string();
        Ok(CompletionOutcome {
            text,
            reasoning: cairn_models::interface::complete::chat_reasoning_text(&response),
            parsed: None,
            usage: response
                .usage
                .as_ref()
                .map(cairn_models::usage::metered)
                .unwrap_or_default(),
            model: response.model.unwrap_or(request.model),
            latency_ms: started.elapsed().as_millis() as u64,
            account_id: None,
            segment_stats: None,
        })
    }

    fn completion_shape(&self) -> CompletionShape {
        CompletionShape::InProcess
    }

    fn is_available(&self) -> Result<(), String> {
        Ok(())
    }

    fn serves(
        &self,
        _orch: &Orchestrator,
        _project_id: Option<&str>,
    ) -> Vec<cairn_models::types::catalog::ServedVerb> {
        use cairn_models::types::catalog::{ServedVerb, Wire};
        ServedVerb::conversation(Wire::OpenAiChatCompletions)
    }

    fn decision_route(
        &self,
        orch: &Orchestrator,
        _project_id: Option<&str>,
        offer: &cairn_models::interface::SelectedOffer,
        admitted: &crate::backends::Admitted,
    ) -> Result<
        (cairn_models::interface::decide::DecisionRoute, String),
        crate::models::decision::DecisionFailure,
    > {
        use crate::models::decision::DecisionFailure;
        use cairn_models::interface::decide::DecisionRoute;
        use cairn_models::types::catalog::Wire;
        use cairn_models::types::decision::MeasuredBy;
        use cairn_models::wire::decisions::http::DecisionsEndpoint;
        match offer.served.wire {
            Wire::SystemOne => {
                let api_key = openrouter_api_key(orch, CredentialAccess::PromptAllowed)
                    .map_err(DecisionFailure::Failed)?
                    .ok_or_else(|| {
                        DecisionFailure::Failed(
                            "OpenRouter needs an API key to answer a decision".to_string(),
                        )
                    })?;
                let route = DecisionRoute::SystemOne {
                    packers: Vec::new(),
                    endpoint: DecisionsEndpoint {
                        provider_name: OPENROUTER_BACKEND_NAME.to_string(),
                        backend_key: OPENROUTER_BACKEND_KEY.to_string(),
                        url: format!("{OPENROUTER_DECISIONS_BASE}/decisions"),
                        headers: http::openrouter_headers(api_key.expose()),
                        context_limits: None,
                        connect_timeout: None,
                        extras: http::provider_extras(
                            &orch.get_settings().openrouter_routing,
                            admitted.zero_data_retention(),
                            http::Request::Whole,
                        ),
                        withdrawal: None,
                    },
                    capabilities: cairn_models::types::decision::DecideCapabilities::measured(
                        MeasuredBy::Native,
                    ),
                };
                Ok((route, offer.model.clone()))
            }
            wire => Err(DecisionFailure::Failed(format!(
                "OpenRouter answers no decision over {wire}"
            ))),
        }
    }

    fn zero_data_retention(
        &self,
        orch: &Orchestrator,
        _project_id: Option<&str>,
        _provider: &str,
        model: &str,
    ) -> Result<crate::backends::retention::ZdrMet, String> {
        zero_data_retention_for(orch, model)
    }

    fn discover_models(&self) -> Result<Vec<DiscoveredModel>, String> {
        Err(
            "OpenRouter discovery keeps the last listing's models, so it runs from the catalog"
                .to_string(),
        )
    }

    fn option_descriptors(&self) -> Vec<ProviderOptionDescriptor> {
        vec![ProviderOptionDescriptor {
            key: ProviderOptionKey::ReasoningEffort,
            label: "Effort".to_string(),
            kind: OptionKind::Enum,
            choices: ["low", "medium", "high"]
                .into_iter()
                .map(|value| OptionChoice {
                    value: value.to_string(),
                    label: value.to_string(),
                })
                .collect(),
            default: None,
        }]
    }

    fn start_session(
        &self,
        config: SessionConfig,
        orch: &Orchestrator,
        admitted: crate::backends::Admitted,
    ) -> Result<(), String> {
        crate::backends::http_loop::start_session(
            config,
            orch,
            adapter::OpenRouterAdapter::new(orch, &admitted),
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

    fn runtime_launch_capability(
        &self,
        _launch: &crate::backends::RuntimeLaunch,
    ) -> Result<crate::backends::RuntimeLaunchCapability, String> {
        Ok(crate::backends::stateless_http_runtime_capability(
            "openrouter-http",
        ))
    }

    fn call_batch_capability(&self) -> crate::backends::CallBatchCapability {
        crate::backends::CallBatchCapability {
            shape: crate::backends::CallBatchShape::InProcess,
            max_concurrency: None,
        }
    }
}
