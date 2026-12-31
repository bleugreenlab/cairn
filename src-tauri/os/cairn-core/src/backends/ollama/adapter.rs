use super::{ollama_host_for_model_in_project, OLLAMA_BACKEND_KEY, OLLAMA_BACKEND_NAME};
use crate::backends::http_loop::{Connection, WireAdapter};
use crate::backends::openai_compat::conversation;
use crate::backends::openai_compat::http::{ChatDialect, ChatReasoning, Endpoint};
use crate::backends::openai_compat::wire::{ChatContent, ChatMessage};
use crate::backends::session_login::{LoginRefusal, SessionLogin};
use crate::backends::SessionConfig;
use crate::backends::{CompletionError, CompletionOutcome, CompletionRequest};
use crate::orchestrator::Orchestrator;
use cairn_models::interface::complete::{
    Complete, CompletionCall, CompletionReply, CompletionWire,
};
use cairn_models::turn::ChatFamily;
use serde_json::Map;
use std::time::Instant;

#[doc(hidden)]
pub struct OllamaAdapter {
    #[doc(hidden)]
    pub endpoint: Endpoint,
    #[doc(hidden)]
    pub account_id: Option<String>,
}

impl OllamaAdapter {
    pub(super) fn new(
        orch: &Orchestrator,
        model: &str,
        project_id: Option<&str>,
    ) -> Result<Self, String> {
        let (account_id, base_url) = ollama_host_for_model_in_project(orch, model, project_id)?
            .ok_or_else(|| {
                "Ollama host not configured. Add an Ollama host in Settings → Providers."
                    .to_string()
            })?;
        Ok(Self {
            account_id: Some(account_id),
            endpoint: Endpoint {
                provider_name: OLLAMA_BACKEND_NAME.to_string(),
                backend_key: OLLAMA_BACKEND_KEY.to_string(),
                chat_url: format!("{}/v1/chat/completions", base_url.trim_end_matches('/')),
                headers: vec![("content-type".into(), "application/json".into())],
                withdrawal: None,
            },
        })
    }

    #[doc(hidden)]
    pub fn complete(
        &self,
        llm: &dyn Complete,
        request: CompletionRequest,
    ) -> Result<CompletionOutcome, CompletionError> {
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

    #[doc(hidden)]
    pub fn chat_family(&self) -> ChatFamily {
        ChatFamily {
            endpoint: self.endpoint.clone(),
            dialect: ChatDialect {
                reasoning: ChatReasoning::Omit,
                response_format: false,
                ..ChatDialect::default()
            },
            extras: Map::new(),
        }
    }
}

use crate::backends::openai_compat::completion_body;
impl WireAdapter for OllamaAdapter {
    type Family = ChatFamily;
    fn backend_key(&self) -> &str {
        OLLAMA_BACKEND_KEY
    }
    fn account_id(&self) -> Option<String> {
        self.account_id.clone()
    }

    fn backend_name(&self) -> &str {
        OLLAMA_BACKEND_NAME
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
        orch.context_window_for_context_tokens(OLLAMA_BACKEND_KEY, Some(model))
    }
}
