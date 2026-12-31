use super::{DEFAULT_MODEL, OPENCODE_BACKEND_KEY, OPENCODE_BACKEND_NAME};
use crate::backends::anthropic_messages::AnthropicMessagesAdapter;
use crate::backends::http_loop::{Connection, WireAdapter};
use crate::backends::openai_compat::conversation;
use crate::backends::openai_compat::http::ChatDialect;
use crate::backends::openai_compat::wire::ChatMessage;
use crate::backends::openai_responses::OpenAiResponsesAdapter;
use crate::backends::session_login::{session_api_key, LoginRefusal, SessionLogin};
use crate::backends::SessionConfig;
use crate::credentials::{ApiProvider, LoginError};
use crate::orchestrator::Orchestrator;
use cairn_models::turn::ChatFamily;
use serde_json::Map;

pub(super) fn go_connection(
    orch: &Orchestrator,
    login: SessionLogin<'_>,
) -> Result<Connection, LoginRefusal> {
    session_api_key(
        orch,
        ApiProvider::OpenCode,
        (OPENCODE_BACKEND_KEY, OPENCODE_BACKEND_NAME),
        login,
    )?
    .map(|api_key| Connection {
        api_key: Some(api_key.expose().to_string()),
    })
    .ok_or_else(|| {
        LoginError::from(
            "OpenCode Go API key not configured. Add an OpenCode key in Settings → Providers.",
        )
        .into()
    })
}

pub(super) fn go_context_window(orch: &Orchestrator, model: &str) -> Option<i64> {
    orch.context_window_for_context_tokens(OPENCODE_BACKEND_KEY, Some(model))
}

#[doc(hidden)]
pub fn messages_adapter() -> AnthropicMessagesAdapter {
    AnthropicMessagesAdapter {
        backend_key: OPENCODE_BACKEND_KEY,
        backend_name: OPENCODE_BACKEND_NAME,
        default_model: DEFAULT_MODEL,
        connect: go_connection,
        endpoint: super::http::messages_endpoint,
        context_window: go_context_window,
    }
}

pub(super) fn responses_adapter() -> OpenAiResponsesAdapter {
    OpenAiResponsesAdapter {
        backend_key: OPENCODE_BACKEND_KEY,
        backend_name: OPENCODE_BACKEND_NAME,
        default_model: DEFAULT_MODEL,
        connect: go_connection,
        endpoint: super::http::responses_endpoint,
        context_window: go_context_window,
    }
}

pub(super) fn chat_family(api_key: &str) -> ChatFamily {
    ChatFamily {
        endpoint: super::http::endpoint(api_key),
        dialect: ChatDialect::default(),
        extras: Map::new(),
    }
}

#[doc(hidden)]
pub struct OpenCodeAdapter;

impl WireAdapter for OpenCodeAdapter {
    type Family = ChatFamily;

    fn backend_key(&self) -> &str {
        OPENCODE_BACKEND_KEY
    }

    fn backend_name(&self) -> &str {
        OPENCODE_BACKEND_NAME
    }

    fn default_model(&self) -> &'static str {
        DEFAULT_MODEL
    }

    fn connection(
        &self,
        orch: &Orchestrator,
        login: SessionLogin<'_>,
    ) -> Result<Connection, LoginRefusal> {
        go_connection(orch, login)
    }

    fn family(&self, connection: &Connection) -> Result<ChatFamily, String> {
        let api_key = connection
            .api_key
            .as_deref()
            .ok_or_else(|| "OpenCode Go connection missing API key".to_string())?;
        Ok(chat_family(api_key))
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
        go_context_window(orch, model)
    }
}
