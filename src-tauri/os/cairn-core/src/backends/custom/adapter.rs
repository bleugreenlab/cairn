use super::CustomProviderConfig;
use crate::backends::http_loop::{Connection, WireAdapter};
use crate::backends::openai_compat::http::{ChatDialect, ChatReasoning, Endpoint};
use crate::backends::openai_compat::wire::{ChatContent, ChatMessage};
use crate::backends::openai_compat::{completion_body, conversation};
use crate::backends::session_login::{LoginRefusal, SessionLogin};
use crate::backends::SessionConfig;
use crate::backends::{CompletionError, CompletionOutcome, CompletionRequest};
use crate::credentials::CustomSampling;
use crate::orchestrator::Orchestrator;
use cairn_models::interface::complete::{
    Complete, CompletionCall, CompletionReply, CompletionWire,
};
use cairn_models::turn::ChatFamily;
use serde_json::{json, Map, Value};
use std::time::Instant;

pub(super) fn sampling_extras(sampling: &CustomSampling) -> Map<String, Value> {
    let mut extras = Map::new();
    if let Some(value) = sampling.repetition_penalty {
        extras.insert("repetition_penalty".into(), json!(value));
    }
    if let Some(value) = sampling.temperature {
        extras.insert("temperature".into(), json!(value));
    }
    if let Some(value) = sampling.top_p {
        extras.insert("top_p".into(), json!(value));
    }
    if let Some(value) = sampling.top_k {
        extras.insert("top_k".into(), json!(value));
    }
    extras
}

#[doc(hidden)]
pub struct CustomAdapter {
    config: CustomProviderConfig,
    endpoint: Endpoint,
    backend_key: String,
}

impl CustomAdapter {
    #[doc(hidden)]
    pub fn new(config: CustomProviderConfig) -> Self {
        let backend_key = config.backend_key();
        let endpoint = Endpoint {
            provider_name: config.display_name.clone(),
            backend_key: backend_key.clone(),
            chat_url: config.chat_url(),
            headers: config.headers.clone(),
            withdrawal: None,
        };
        Self {
            config,
            endpoint,
            backend_key,
        }
    }

    #[doc(hidden)]
    pub fn complete(
        &self,
        llm: &dyn Complete,
        request: CompletionRequest,
    ) -> Result<CompletionOutcome, CompletionError> {
        self.config
            .require_turns()
            .map_err(CompletionError::InvalidRequest)?;
        let requested_model = request.model.clone();
        let family = self.chat_family();
        let body = completion_body(&request, &family)?;
        let started = Instant::now();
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
            .and_then(ChatContent::as_text)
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
                .unwrap_or_default()
                .with_cost(None),
            model: response.model.unwrap_or(requested_model),
            latency_ms: started.elapsed().as_millis() as u64,
            account_id: None,
            segment_stats: None,
        })
    }

    fn chat_family(&self) -> ChatFamily {
        ChatFamily {
            endpoint: self.endpoint.clone(),
            dialect: ChatDialect {
                max_tokens: Some(self.config.max_output_tokens),
                include_usage: true,
                reasoning: ChatReasoning::Effort,
                response_format: false,
            },
            extras: sampling_extras(&self.config.sampling),
        }
    }
}

impl WireAdapter for CustomAdapter {
    type Family = ChatFamily;

    fn backend_key(&self) -> &str {
        &self.backend_key
    }

    fn account_id(&self) -> Option<String> {
        cairn_models::types::catalog::custom_account_id(&self.backend_key).map(str::to_string)
    }

    fn backend_name(&self) -> &str {
        &self.config.display_name
    }

    fn default_model(&self) -> &'static str {
        ""
    }

    fn connection(
        &self,
        _: &Orchestrator,
        _: SessionLogin<'_>,
    ) -> Result<Connection, LoginRefusal> {
        Ok(Connection { api_key: None })
    }

    fn family(&self, _: &Connection) -> Result<ChatFamily, String> {
        Ok(self.chat_family())
    }

    fn build_conversation(
        &self,
        orch: &Orchestrator,
        config: &SessionConfig,
        session_id: &str,
        system_prompt: &str,
    ) -> Result<Vec<ChatMessage>, String> {
        conversation::build_conversation_messages(orch, config, session_id, system_prompt)
    }

    fn context_window(&self, orch: &Orchestrator, model: &str) -> Option<i64> {
        orch.context_window_for_context_tokens(&self.backend_key, Some(model))
    }
}
