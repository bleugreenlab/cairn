#[doc(hidden)]
pub mod adapter;
#[doc(hidden)]
pub mod http;
#[doc(hidden)]
pub mod models;
#[doc(hidden)]
pub mod usage;

pub use usage::collect_opencode_usage_snapshot;

use crate::backends::{
    AgentBackend, CompletionError, CompletionFailure, CompletionOutcome, CompletionRequest,
    CompletionRole, CompletionShape, SessionConfig,
};
use crate::credentials::{ApiProvider, CredentialAccess, ProviderAuth, SecretRef};
use crate::orchestrator::Orchestrator;
use cairn_common::security::BrokeredSecret;
use cairn_models::types::catalog::{
    DiscoveredModel, OptionChoice, OptionKind, ProviderOptionDescriptor, ProviderOptionKey,
    VerbKind, Wire,
};

#[doc(hidden)]
pub use cairn_models::types::catalog::OPENCODE_BACKEND_KEY;
pub(crate) const OPENCODE_BACKEND_NAME: &str = "OpenCode Go";

pub(crate) const DEFAULT_MODEL: &str = "glm-5.2";

#[derive(Debug, Clone, Copy)]
pub struct OpenCodeBackend;

fn opencode_key_slot(orch: &Orchestrator) -> Result<Option<SecretRef>, String> {
    Ok(orch.provider_metadata()?.and_then(|metadata| {
        let account =
            metadata.best_account_for(ApiProvider::OpenCode, OPENCODE_BACKEND_KEY, None, None)?;
        match &account.auth {
            ProviderAuth::ApiKey { value } => Some(value.clone()),
            _ => None,
        }
    }))
}

pub(crate) fn opencode_api_key(
    orch: &Orchestrator,
    access: CredentialAccess,
) -> Result<Option<BrokeredSecret>, String> {
    opencode_key_slot(orch)?
        .map(|slot| {
            orch.resolve_provider_api_key_with_access(
                ApiProvider::OpenCode,
                &slot,
                "OpenCode Go request",
                access,
            )
        })
        .transpose()
        .map_err(String::from)
}

fn catalog_entry(orch: &Orchestrator, model: &str) -> Option<DiscoveredModel> {
    orch.get_model_catalog()
        .into_iter()
        .find(|catalog| catalog.backend == OPENCODE_BACKEND_KEY)
        .and_then(|catalog| {
            catalog
                .models
                .into_iter()
                .find(|entry| entry.model == model || entry.id == model)
        })
}

#[doc(hidden)]
pub fn unservable_reason(entry: &DiscoveredModel, model: &str) -> Option<String> {
    if !entry.hidden {
        return None;
    }
    Some(
        entry
            .description
            .clone()
            .unwrap_or_else(|| format!("{model} is not served over an endpoint Cairn speaks yet.")),
    )
}

#[doc(hidden)]
pub fn session_blocker(entry: &DiscoveredModel, model: &str) -> Option<String> {
    if let Some(reason) = unservable_reason(entry, model) {
        return Some(reason);
    }
    if entry
        .supported_parameters
        .iter()
        .any(|parameter| parameter == "tools")
    {
        return None;
    }
    Some(format!(
        "{model} does not support tool calling, and a Cairn agent drives its whole run through the \
         read/search/write/run tools. Assign a tool-calling model to this tier."
    ))
}

fn model_wire(orch: &Orchestrator, model: &str, verb: VerbKind) -> Result<Wire, String> {
    let Some(entry) = catalog_entry(orch, model) else {
        return Err(format!(
            "{model} is not in the OpenCode Go model catalog, so Cairn cannot tell which endpoint \
             family serves it. Refresh the catalog in Settings → Providers, or pick a listed model."
        ));
    };
    let served = entry
        .serves
        .iter()
        .flatten()
        .find(|served| served.verb.kind() == verb);
    match served {
        Some(served) => Ok(served.wire),
        None => Err(unservable_reason(&entry, model).unwrap_or_else(|| {
            format!(
                "{model} does not publish an endpoint family Cairn has a mapping for, so Cairn \
                 cannot tell how to talk to it."
            )
        })),
    }
}

use cairn_models::interface::complete::{
    Complete, CompletionCall, CompletionReply, CompletionWire,
};
use cairn_models::wire::MessageContent;

#[doc(hidden)]
pub fn complete_chat(
    llm: &dyn Complete,
    api_key: &str,
    request: CompletionRequest,
    started: std::time::Instant,
) -> Result<CompletionOutcome, CompletionError> {
    let family = adapter::chat_family(api_key);
    let body = crate::backends::openai_compat::completion_body(&request, &family)?;

    let response = llm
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

#[doc(hidden)]
pub fn complete_messages(
    llm: &dyn Complete,
    api_key: &str,
    request: CompletionRequest,
    started: std::time::Instant,
) -> Result<CompletionOutcome, CompletionError> {
    use crate::backends::anthropic_messages::wire::{ContentBlock, MessagesMessage};

    let endpoint = http::messages_endpoint(api_key);
    let mut messages = Vec::with_capacity(request.messages.len() + 1);
    if let Some(system) = &request.system {
        messages.push(MessagesMessage::system(system.clone()));
    }
    messages.extend(request.messages.iter().map(|message| match message.role {
        CompletionRole::User => {
            MessagesMessage::user_content(&MessageContent::text(message.content.clone()))
        }
        CompletionRole::Assistant => MessagesMessage::assistant(vec![ContentBlock::Text {
            text: message.content.clone(),
        }]),
    }));
    let body = crate::backends::anthropic_messages::http::build_body(
        &endpoint,
        &request.model,
        &messages,
        &crate::backends::completion_generation(&request),
        &serde_json::Map::new(),
        false,
    );

    let response = llm
        .complete(CompletionCall::whole(
            CompletionWire::Messages(&endpoint),
            body,
            request.timeout,
        ))
        .and_then(CompletionReply::into_messages)?;
    let text: String = response
        .content
        .iter()
        .filter_map(|block| match block {
            ContentBlock::Text { text } => Some(text.as_str()),
            _ => None,
        })
        .collect();
    if text.is_empty() {
        return Err(CompletionError::InvalidResponse(
            "response carried no text content".to_string(),
        ));
    }
    let cost = crate::backends::anthropic_messages::wire::parse_cost(response.cost.as_ref());
    Ok(CompletionOutcome {
        text,
        reasoning: cairn_models::interface::complete::messages_reasoning_text(&response),
        parsed: None,
        usage: response
            .usage
            .map(|usage| cairn_models::usage::metered(&usage.into_turn_usage(cost)))
            .unwrap_or_default()
            .with_cost(cost),
        model: response.model.unwrap_or(request.model),
        latency_ms: started.elapsed().as_millis() as u64,
        account_id: None,
        segment_stats: None,
    })
}

#[doc(hidden)]
pub fn complete_responses(
    llm: &dyn Complete,
    api_key: &str,
    request: CompletionRequest,
    started: std::time::Instant,
) -> Result<CompletionOutcome, CompletionError> {
    use crate::backends::openai_responses::wire::{ContentPart, ResponsesItem, ResponsesTurn};
    use cairn_models::wire::openai_responses::conversation::user_item;

    let mut turns = Vec::with_capacity(request.messages.len() + 1);
    if let Some(system) = &request.system {
        turns.push(ResponsesTurn::one(ResponsesItem::Instructions {
            text: system.clone(),
        }));
    }
    turns.extend(request.messages.iter().map(|message| {
        ResponsesTurn::one(match message.role {
            CompletionRole::User => user_item(&MessageContent::text(message.content.clone())),
            CompletionRole::Assistant => ResponsesItem::assistant_text(message.content.clone()),
        })
    }));
    let body = crate::backends::openai_responses::http::build_body(
        &request.model,
        &turns,
        &crate::backends::completion_generation(&request),
        &serde_json::Map::new(),
        false,
    );

    let response = llm
        .complete(CompletionCall::whole(
            CompletionWire::Responses(&http::responses_endpoint(api_key)),
            body,
            request.timeout,
        ))
        .and_then(CompletionReply::into_responses)?;
    let text: String = response
        .output
        .iter()
        .filter_map(|item| match item {
            ResponsesItem::Message { content, .. } => Some(
                content
                    .iter()
                    .filter_map(ContentPart::text)
                    .collect::<String>(),
            ),
            _ => None,
        })
        .collect();
    if text.is_empty() {
        return Err(CompletionError::InvalidResponse(
            "response carried no text output".to_string(),
        ));
    }
    Ok(CompletionOutcome {
        text,
        reasoning: cairn_models::interface::complete::responses_reasoning_text(&response),
        parsed: None,
        usage: response
            .usage
            .map(|usage| cairn_models::usage::metered(&usage.into_turn_usage(response.cost)))
            .unwrap_or_default()
            .with_cost(response.cost),
        model: response.model.unwrap_or(request.model),
        latency_ms: started.elapsed().as_millis() as u64,
        account_id: None,
        segment_stats: None,
    })
}

impl AgentBackend for OpenCodeBackend {
    fn name(&self) -> &str {
        OPENCODE_BACKEND_NAME
    }

    fn tool_result_delivery_bytes(&self, context_window_tokens: Option<i64>) -> usize {
        cairn_common::delivery::window_share_delivery_bytes(context_window_tokens)
    }

    fn response_completion_availability(
        &self,
        orch: &Orchestrator,
        _project_id: Option<&str>,
    ) -> Result<(), String> {
        opencode_key_slot(orch)?
            .map(|_| ())
            .ok_or_else(|| "needs an OpenCode Go API key".to_string())
    }

    fn response_model_availability(
        &self,
        orch: &Orchestrator,
        project_id: Option<&str>,
        model: &str,
    ) -> Result<(), String> {
        self.response_completion_availability(orch, project_id)?;
        match catalog_entry(orch, model).as_ref() {
            Some(entry) => match unservable_reason(entry, model) {
                Some(reason) => Err(reason),
                None => Ok(()),
            },
            None => Ok(()),
        }
    }

    fn complete(
        &self,
        request: CompletionRequest,
        orch: &Orchestrator,
        _admitted: crate::backends::Admitted,
    ) -> Result<CompletionOutcome, CompletionFailure> {
        if request.messages.is_empty() {
            return Err(CompletionError::InvalidRequest(
                "at least one message is required".to_string(),
            )
            .into());
        }
        let protocol = model_wire(orch, &request.model, VerbKind::Complete)
            .map_err(CompletionError::InvalidRequest)?;
        let api_key = opencode_api_key(orch, CredentialAccess::PromptAllowed)
            .and_then(|key| key.ok_or_else(|| "needs an OpenCode Go API key".to_string()))
            .map_err(CompletionError::Upstream)?;
        let api_key = api_key.expose();
        let started = std::time::Instant::now();
        let llm = orch.models_runtime().complete.as_ref();
        let outcome = match protocol {
            Wire::OpenAiChatCompletions => complete_chat(llm, api_key, request, started),
            Wire::AnthropicMessages => complete_messages(llm, api_key, request, started),
            Wire::OpenAiResponses => complete_responses(llm, api_key, request, started),
            _ => Err(CompletionError::InvalidRequest(format!(
                "{} is served over an endpoint family Cairn has no mapping for.",
                request.model
            ))),
        };
        Ok(outcome?)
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
        Vec::new()
    }

    fn discover_models(&self) -> Result<Vec<DiscoveredModel>, String> {
        Err("OpenCode discovery runs from the catalog".to_string())
    }

    fn option_descriptors(&self) -> Vec<ProviderOptionDescriptor> {
        vec![ProviderOptionDescriptor {
            key: ProviderOptionKey::ReasoningEffort,
            label: "Effort".to_string(),
            kind: OptionKind::Enum,
            choices: cairn_models::types::catalog::OPENCODE_EFFORT
                .levels
                .iter()
                .copied()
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
        _admitted: crate::backends::Admitted,
    ) -> Result<(), String> {
        let model = config
            .model
            .as_ref()
            .map(ToString::to_string)
            .unwrap_or_else(|| DEFAULT_MODEL.to_string());
        if let Some(entry) = catalog_entry(orch, &model) {
            if let Some(reason) = session_blocker(&entry, &model) {
                return Err(reason);
            }
        }
        match model_wire(orch, &model, VerbKind::Session)? {
            Wire::OpenAiChatCompletions => {
                crate::backends::http_loop::start_session(config, orch, adapter::OpenCodeAdapter)
            }
            Wire::AnthropicMessages => {
                crate::backends::http_loop::start_session(config, orch, adapter::messages_adapter())
            }
            Wire::OpenAiResponses => crate::backends::http_loop::start_session(
                config,
                orch,
                adapter::responses_adapter(),
            ),
            _ => Err(format!(
                "{model} is served over an endpoint family Cairn has no mapping for."
            )),
        }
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
            "opencode-http",
        ))
    }

    fn call_batch_capability(&self) -> crate::backends::CallBatchCapability {
        crate::backends::CallBatchCapability {
            shape: crate::backends::CallBatchShape::InProcess,
            max_concurrency: None,
        }
    }
}
