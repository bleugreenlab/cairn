use std::borrow::Cow;

use serde_json::{Map, Value};

use crate::interface::complete::{CompletionError, CompletionReply, CompletionWire};
use crate::wire::anthropic_messages::{self as messages, http::MessagesEndpoint};
use crate::wire::openai_compat::{self as chat, http::ChatDialect, http::Endpoint};
use crate::wire::openai_responses::{self as responses, http::ResponsesEndpoint};
use crate::wire::{Generation, GenerationConfig, MessageContent, ToolDefinition};

pub trait ProtocolFamily {
    type Message: Clone + Send;

    fn provider_name(&self) -> &str;
    fn wire(&self) -> CompletionWire<'_>;
    fn body(&self, model: &str, conversation: &[Self::Message], config: &GenerationConfig)
        -> Value;
    fn read(
        &self,
        reply: CompletionReply,
        advertised: &[ToolDefinition],
    ) -> Result<Generation<Self::Message>, String>;
    fn fit<'c>(
        &self,
        conversation: &'c [Self::Message],
        window: Option<i64>,
    ) -> Cow<'c, [Self::Message]>;
    fn push_tool_result(
        &self,
        conversation: &mut Vec<Self::Message>,
        call_id: &str,
        content: String,
    );
    fn start_conversation(&self, system: &str, user: &MessageContent) -> Vec<Self::Message>;
    fn withhold_images(message: &mut Self::Message, note: &str) -> bool;
    fn push_user(&self, conversation: &mut Vec<Self::Message>, user: &MessageContent) {
        conversation.extend(self.start_conversation("", user));
    }
}

#[derive(Debug, Clone)]
pub struct ChatFamily {
    pub endpoint: Endpoint,
    pub dialect: ChatDialect,
    pub extras: Map<String, Value>,
}

impl ChatFamily {
    pub fn request_body(
        &self,
        dialect: &ChatDialect,
        model: &str,
        conversation: &[chat::wire::ChatMessage],
        config: &GenerationConfig,
        stream: bool,
    ) -> Value {
        let mut body =
            chat::http::build_body(dialect, model, conversation, config, &self.extras, stream);
        if self.endpoint.backend_key == "openrouter" {
            crate::openrouter::apply_prompt_caching(&mut body, stream);
        }
        body
    }
}

impl ProtocolFamily for ChatFamily {
    type Message = chat::wire::ChatMessage;

    fn withhold_images(message: &mut Self::Message, note: &str) -> bool {
        message.withhold_images(note)
    }

    fn provider_name(&self) -> &str {
        &self.endpoint.provider_name
    }

    fn wire(&self) -> CompletionWire<'_> {
        CompletionWire::Chat(&self.endpoint)
    }

    fn body(
        &self,
        model: &str,
        conversation: &[Self::Message],
        config: &GenerationConfig,
    ) -> Value {
        self.request_body(&self.dialect, model, conversation, config, true)
    }

    fn read(
        &self,
        reply: CompletionReply,
        advertised: &[ToolDefinition],
    ) -> Result<Generation<Self::Message>, String> {
        let response = reply
            .into_chat()
            .map_err(CompletionError::into_stream_text)?;
        chat::generation::into_generation(response, self.provider_name(), advertised)
    }

    fn fit<'c>(
        &self,
        conversation: &'c [Self::Message],
        window: Option<i64>,
    ) -> Cow<'c, [Self::Message]> {
        chat::context::fit_conversation(conversation, window)
    }

    fn push_tool_result(
        &self,
        conversation: &mut Vec<Self::Message>,
        call_id: &str,
        content: String,
    ) {
        conversation.push(chat::wire::ChatMessage::tool(call_id.to_string(), content));
    }

    fn start_conversation(&self, system: &str, user: &MessageContent) -> Vec<Self::Message> {
        let mut conversation = Vec::with_capacity(2);
        if !system.is_empty() {
            conversation.push(chat::wire::ChatMessage::system(system.to_string()));
        }
        conversation.push(chat::wire::ChatMessage::user_content(user));
        conversation
    }
}

#[derive(Debug, Clone)]
pub struct MessagesFamily {
    pub endpoint: MessagesEndpoint,
    pub extras: Map<String, Value>,
}

impl ProtocolFamily for MessagesFamily {
    type Message = messages::wire::MessagesMessage;

    fn withhold_images(message: &mut Self::Message, note: &str) -> bool {
        message.withhold_images(note)
    }

    fn provider_name(&self) -> &str {
        &self.endpoint.provider_name
    }

    fn wire(&self) -> CompletionWire<'_> {
        CompletionWire::Messages(&self.endpoint)
    }

    fn body(
        &self,
        model: &str,
        conversation: &[Self::Message],
        config: &GenerationConfig,
    ) -> Value {
        messages::http::build_body(
            &self.endpoint,
            model,
            conversation,
            config,
            &self.extras,
            true,
        )
    }

    fn read(
        &self,
        reply: CompletionReply,
        advertised: &[ToolDefinition],
    ) -> Result<Generation<Self::Message>, String> {
        let response = reply
            .into_messages()
            .map_err(CompletionError::into_stream_text)?;
        messages::generation::into_generation(response, self.provider_name(), advertised)
    }

    fn fit<'c>(
        &self,
        conversation: &'c [Self::Message],
        window: Option<i64>,
    ) -> Cow<'c, [Self::Message]> {
        messages::conversation::fit_conversation(conversation, window)
    }

    fn push_tool_result(
        &self,
        conversation: &mut Vec<Self::Message>,
        call_id: &str,
        content: String,
    ) {
        messages::conversation::push_tool_result(conversation, call_id.to_string(), content);
    }

    fn start_conversation(&self, system: &str, user: &MessageContent) -> Vec<Self::Message> {
        let mut conversation = Vec::with_capacity(2);
        if !system.is_empty() {
            conversation.push(messages::wire::MessagesMessage::system(system.to_string()));
        }
        conversation.push(messages::wire::MessagesMessage::user_content(user));
        conversation
    }

    fn push_user(&self, conversation: &mut Vec<Self::Message>, user: &MessageContent) {
        conversation.push(messages::wire::MessagesMessage::user_content(user));
        *conversation = messages::conversation::coalesce_roles(std::mem::take(conversation));
    }
}

#[derive(Debug, Clone)]
pub struct ResponsesFamily {
    pub endpoint: ResponsesEndpoint,
    pub extras: Map<String, Value>,
}

impl ProtocolFamily for ResponsesFamily {
    type Message = responses::wire::ResponsesTurn;

    fn withhold_images(message: &mut Self::Message, note: &str) -> bool {
        message.withhold_images(note)
    }

    fn provider_name(&self) -> &str {
        &self.endpoint.provider_name
    }

    fn wire(&self) -> CompletionWire<'_> {
        CompletionWire::Responses(&self.endpoint)
    }

    fn body(
        &self,
        model: &str,
        conversation: &[Self::Message],
        config: &GenerationConfig,
    ) -> Value {
        responses::http::build_body(model, conversation, config, &self.extras, true)
    }

    fn read(
        &self,
        reply: CompletionReply,
        advertised: &[ToolDefinition],
    ) -> Result<Generation<Self::Message>, String> {
        let response = reply
            .into_responses()
            .map_err(CompletionError::into_stream_text)?;
        responses::generation::into_generation(response, self.provider_name(), advertised)
    }

    fn fit<'c>(
        &self,
        conversation: &'c [Self::Message],
        window: Option<i64>,
    ) -> Cow<'c, [Self::Message]> {
        responses::conversation::fit_conversation(conversation, window)
    }

    fn push_tool_result(
        &self,
        conversation: &mut Vec<Self::Message>,
        call_id: &str,
        content: String,
    ) {
        conversation.push(responses::wire::ResponsesTurn::one(
            responses::wire::ResponsesItem::FunctionCallOutput {
                call_id: call_id.to_string(),
                output: content,
            },
        ));
    }

    fn start_conversation(&self, system: &str, user: &MessageContent) -> Vec<Self::Message> {
        use responses::wire::{ResponsesItem, ResponsesTurn};
        let mut conversation = Vec::with_capacity(2);
        if !system.is_empty() {
            conversation.push(ResponsesTurn::one(ResponsesItem::Instructions {
                text: system.to_string(),
            }));
        }
        conversation.push(ResponsesTurn::one(responses::conversation::user_item(user)));
        conversation
    }
}
