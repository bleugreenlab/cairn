use super::http::{openrouter_headers, provider_extras, Request, CHAT_URL};
use super::{OPENROUTER_BACKEND_KEY, OPENROUTER_BACKEND_NAME};
use crate::backends::http_loop::{Connection, WireAdapter};
use crate::backends::openai_compat::conversation;
use crate::backends::openai_compat::http::{ChatDialect, ChatReasoning, Endpoint};
use crate::backends::openai_compat::wire::ChatMessage;
use crate::backends::session_login::{session_api_key, LoginRefusal, SessionLogin};
use crate::backends::SessionConfig;
use crate::credentials::{ApiProvider, LoginError};
use crate::orchestrator::Orchestrator;
use cairn_models::turn::ChatFamily;
use serde_json::{Map, Value};

#[doc(hidden)]
pub struct OpenRouterAdapter {
    #[doc(hidden)]
    pub extras: Map<String, Value>,
}

impl OpenRouterAdapter {
    #[doc(hidden)]
    pub fn new(orch: &Orchestrator, admitted: &crate::backends::Admitted) -> Self {
        Self {
            extras: provider_extras(
                &orch.get_settings().openrouter_routing,
                admitted.zero_data_retention(),
                Request::Chat,
            ),
        }
    }
}

impl WireAdapter for OpenRouterAdapter {
    type Family = ChatFamily;

    fn backend_key(&self) -> &str {
        OPENROUTER_BACKEND_KEY
    }

    fn backend_name(&self) -> &str {
        OPENROUTER_BACKEND_NAME
    }

    fn default_model(&self) -> &'static str {
        "openrouter/auto"
    }

    fn connection(
        &self,
        orch: &Orchestrator,
        login: SessionLogin<'_>,
    ) -> Result<Connection, LoginRefusal> {
        session_api_key(
            orch,
            ApiProvider::OpenRouter,
            (OPENROUTER_BACKEND_KEY, OPENROUTER_BACKEND_NAME),
            login,
        )?
        .map(|api_key| Connection {
            api_key: Some(api_key.expose().to_string()),
        })
        .ok_or_else(|| {
            LoginError::from(
                "OpenRouter API key not configured. Add an OpenRouter API key in Settings → Providers.",
            )
            .into()
        })
    }

    fn family(&self, connection: &Connection) -> Result<ChatFamily, String> {
        let api_key = connection
            .api_key
            .as_deref()
            .ok_or_else(|| "OpenRouter connection missing API key".to_string())?;
        Ok(ChatFamily {
            endpoint: Endpoint {
                provider_name: OPENROUTER_BACKEND_NAME.to_string(),
                backend_key: OPENROUTER_BACKEND_KEY.to_string(),
                chat_url: CHAT_URL.to_string(),
                headers: openrouter_headers(api_key),
                withdrawal: None,
            },
            dialect: ChatDialect {
                include_usage: false,
                reasoning: ChatReasoning::Object,
                ..ChatDialect::default()
            },
            extras: self.extras.clone(),
        })
    }

    fn build_conversation(
        &self,
        orch: &Orchestrator,
        config: &SessionConfig,
        session_id: &str,
        system_prompt: &str,
    ) -> Result<Vec<ChatMessage>, String> {
        let mut messages =
            conversation::build_conversation_messages(orch, config, session_id, system_prompt)?;
        messages[0].content = Some(cairn_models::openrouter::system_content(
            config
                .model
                .as_ref()
                .map(|model| model.as_str())
                .unwrap_or(self.default_model()),
            system_prompt,
            config.system_prompt_dynamic_tail.as_deref(),
        ));
        Ok(messages)
    }

    fn context_window(&self, orch: &Orchestrator, model: &str) -> Option<i64> {
        orch.context_window_for_context_tokens(OPENROUTER_BACKEND_KEY, Some(model))
    }
}
