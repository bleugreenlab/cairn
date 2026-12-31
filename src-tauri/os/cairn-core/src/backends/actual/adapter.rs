use super::{
    resolve_target, target_for_model, target_named, Target, ACTUAL_BACKEND_KEY, ACTUAL_BACKEND_NAME,
};
use crate::backends::http_loop::{Connection, WireAdapter};
use crate::backends::openai_compat::http::{ChatDialect, ChatReasoning, Endpoint};
use crate::backends::openai_compat::wire::{ChatContent, ChatMessage};
use crate::backends::openai_compat::{completion_body, conversation};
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
pub struct ActualAdapter {
    target: Target,
    endpoint: Endpoint,
}

impl ActualAdapter {
    pub(super) fn new(
        orch: &Orchestrator,
        model: &str,
        project_id: Option<&str>,
        login: SessionLogin<'_>,
    ) -> Result<Self, LoginRefusal> {
        let selected = match login.account_id {
            Some(id) => target_named(orch, id, project_id)?,
            None => target_for_model(orch, model, project_id)?,
        };
        resolve_target(orch, &selected, login.access)
            .map(Self::for_target)
            .map_err(LoginRefusal::on(&selected.account_id))
    }

    #[doc(hidden)]
    pub fn for_target(target: Target) -> Self {
        let endpoint = Endpoint {
            provider_name: ACTUAL_BACKEND_NAME.to_string(),
            backend_key: ACTUAL_BACKEND_KEY.to_string(),
            chat_url: target.url("/v1/chat/completions"),
            headers: target.headers(),
            withdrawal: None,
        };
        Self { target, endpoint }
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
            .and_then(CompletionReply::into_chat)
            .map_err(|error| match error {
                CompletionError::Http {
                    status,
                    message,
                    retry_after,
                } => CompletionError::Http {
                    status,
                    message: explain_upstream(&self.target, message),
                    retry_after,
                },
                other => other,
            })?;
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

#[doc(hidden)]
pub fn explain_upstream(target: &Target, message: String) -> String {
    let message = target.redact_credential(message);
    let label = &target.label;
    if message.contains("HTTP 503") {
        return format!(
            "{message}. Actual on {label} is reachable but has no model loaded; load one with `actual models list` and `actual models download` on that device, then retry."
        );
    }
    if message.contains("HTTP 401") || message.contains("HTTP 403") {
        return format!(
            "{message}. Actual rejected the credential for {label}; check the ac_ inference credential on this target."
        );
    }
    message
}

impl WireAdapter for ActualAdapter {
    type Family = ChatFamily;

    fn backend_key(&self) -> &str {
        ACTUAL_BACKEND_KEY
    }

    fn account_id(&self) -> Option<String> {
        Some(self.target.account_id.clone())
    }

    fn backend_name(&self) -> &str {
        ACTUAL_BACKEND_NAME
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

    fn explain_error(&self, error: CompletionError) -> String {
        explain_upstream(&self.target, error.into_stream_text())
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
        orch.context_window_for_context_tokens(ACTUAL_BACKEND_KEY, Some(model))
    }
}
