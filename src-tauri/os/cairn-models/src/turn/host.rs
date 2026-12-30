use std::borrow::Cow;
use std::sync::atomic::AtomicBool;
use std::sync::Arc;

use serde_json::Value;

use super::{
    run_turn, GenerationMeta, HttpTurnConfig, HttpTurnHost, ProtocolFamily, SuspendKind, TurnExit,
};
use crate::interface::complete::{Complete, CompletionCall, CompletionError};
use crate::interface::session::InputAuthor;
use crate::wire::replay::SKIPPED_TOOL_RESULT;
use crate::wire::stream::{StreamSink, StreamSummary};
use crate::wire::{
    Generation, GenerationConfig, MessageContent, MessageImage, TurnToolCall, TurnUsage,
};

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ToolDispatch {
    Result {
        content: String,
        images: Vec<MessageImage>,
    },
    Suspend(SuspendKind),
}

pub trait TurnEffects {
    fn stream_sink(&mut self) -> Box<dyn StreamSink + '_>;
    fn execute_tool(
        &mut self,
        call: &TurnToolCall,
        truncated: bool,
    ) -> Result<ToolDispatch, String>;
    fn explain_error(&self, error: CompletionError) -> String {
        error.into_stream_text()
    }
    fn context_snapshot(&mut self, _usage: &TurnUsage) {}
    fn assistant_message(&mut self, _text: &str, _meta: GenerationMeta<'_>) -> Result<(), String> {
        Ok(())
    }
    fn assistant_tool_calls(
        &mut self,
        _text: &str,
        _calls: &[TurnToolCall],
        _meta: GenerationMeta<'_>,
        _reasoning: Option<&Value>,
    ) -> Result<(), String> {
        Ok(())
    }
    fn success_result(&mut self, _meta: GenerationMeta<'_>) -> Result<(), String> {
        Ok(())
    }
    fn skipped_tool_result(&mut self, _call_id: &str) -> Result<(), String> {
        Ok(())
    }
    fn terminal_tool_armed(&self) -> bool {
        false
    }
    fn capture_final_output(&mut self, _text: &str) {}
}

pub type Reroute<F> = Box<dyn FnMut(&CompletionError, usize) -> Result<(F, String), String>>;

const MAX_REROUTES: usize = 3;

const MALFORMED_TOOL_CALL_NOTE: &str = "Your last tool call was malformed, so it was ignored and nothing ran. Continue with a valid tool call, or answer if you are done.";

const DELIVERED_IMAGES_NOTE: &str =
    "These images were attached to the message delivered with the tool results above.";

const REFUSED_IMAGE_NOTE: &str = "[Image not shown: the model's provider refused a request that carried it. You have not seen this image. The text it came with names its address.]";

fn delivered_images_text(images: &[MessageImage]) -> String {
    let addresses: Vec<&str> = images
        .iter()
        .filter_map(|image| image.stored_uri.as_deref())
        .collect();
    let mut text = DELIVERED_IMAGES_NOTE.to_string();
    if !addresses.is_empty() {
        text.push_str(&format!(" In order: {}.", addresses.join(", ")));
    }
    InputAuthor::Cairn.label_text(text)
}

// WHY: published text cannot be taken back, so a reply that has begun is never asked for again
// because of an image.
struct PublishedSink<'a> {
    inner: Box<dyn StreamSink + 'a>,
    published: bool,
}

impl StreamSink for PublishedSink<'_> {
    fn append(&mut self, text: &str) -> Result<(), String> {
        self.published = true;
        self.inner.append(text)
    }

    fn append_thinking(&mut self, text: &str) -> Result<(), String> {
        self.published = true;
        self.inner.append_thinking(text)
    }

    fn finalize(&mut self, summary: StreamSummary) -> Result<(), String> {
        self.inner.finalize(summary)
    }
}

// WHY: servers disagree on how they refuse an image. OpenRouter answers 404, and llama.cpp a 500
// that says so, while a bare 500 is more likely an outage.
fn may_refuse_images(error: &CompletionError) -> bool {
    let names_images = |message: &str| {
        let message = message.to_ascii_lowercase();
        message.contains("image") || message.contains("multimodal")
    };
    match error {
        CompletionError::Http {
            status, message, ..
        } => match status {
            400 | 404 | 413 | 415 | 422 => true,
            500 | 501 => names_images(message),
            _ => false,
        },
        CompletionError::Stream(message) => names_images(message),
        _ => false,
    }
}

fn awaits_capacity(error: &CompletionError) -> bool {
    match error {
        CompletionError::Withdrawn(_) => true,
        CompletionError::Http { .. } => error.is_transient(),
        _ => false,
    }
}

pub struct FamilyTurn<'a, F: ProtocolFamily, E: TurnEffects> {
    pub family: F,
    pub model: String,
    pub config: GenerationConfig,
    pub context_window: Option<i64>,
    pub conversation: Vec<F::Message>,
    // WHY: every call of a generation must be answered before a user message may follow, so images
    // wait here until the next request.
    pub delivered_images: Vec<MessageImage>,
    pub effects: E,
    pub complete: &'a dyn Complete,
    pub cancel: Arc<AtomicBool>,
    pub reroute: Option<Reroute<F>>,
}

impl<F: ProtocolFamily, E: TurnEffects> FamilyTurn<'_, F, E> {
    fn withhold_images(&mut self) -> bool {
        let mut withheld = false;
        for message in &mut self.conversation {
            withheld |= F::withhold_images(message, REFUSED_IMAGE_NOTE);
        }
        withheld
    }

    pub fn run(&mut self) -> Result<TurnExit, String> {
        let cancel = self.cancel.clone();
        let provider_name = self.family.provider_name().to_string();
        let model = self.model.clone();
        let has_output_schema = self.config.output_schema.is_some();
        run_turn(
            self,
            HttpTurnConfig {
                backend_name: &provider_name,
                model: &model,
                has_output_schema,
            },
            &cancel,
        )
    }
}

impl<F: ProtocolFamily, E: TurnEffects> HttpTurnHost for FamilyTurn<'_, F, E> {
    fn post_generation(&mut self) -> Result<Generation<()>, String> {
        if !self.delivered_images.is_empty() {
            let content = MessageContent {
                text: delivered_images_text(&self.delivered_images),
                images: std::mem::take(&mut self.delivered_images),
            };
            self.family.push_user(&mut self.conversation, &content);
        }
        let mut rerouted = 0;
        let reply = loop {
            let outgoing = self.family.fit(&self.conversation, self.context_window);
            if matches!(outgoing, Cow::Owned(_)) {
                log::info!(
                    "[cairn-context-trim] backend={} model={}",
                    self.family.wire().backend_key(),
                    self.model
                );
            }
            let body = self.family.body(&self.model, &outgoing, &self.config);
            drop(outgoing);
            let (reply, published) = {
                let mut sink = PublishedSink {
                    inner: self.effects.stream_sink(),
                    published: false,
                };
                let reply = self.complete.complete(CompletionCall::stream(
                    self.family.wire(),
                    body,
                    &mut sink,
                    &self.cancel,
                ));
                (reply, sink.published)
            };
            // WHY: replay rebuilds these images from the transcript, so a refusal left to end the turn
            // would end every later one too.
            if let Err(error) = &reply {
                if !published && may_refuse_images(error) && self.withhold_images() {
                    log::warn!(
                        "{error}; asking {} again without the conversation's images",
                        self.model
                    );
                    continue;
                }
            }
            match (reply, self.reroute.as_mut()) {
                (Err(error), Some(reroute))
                    if rerouted < MAX_REROUTES && awaits_capacity(&error) =>
                {
                    log::info!("{error}; finding where {} is served now", self.model);
                    let (family, model) = reroute(&error, rerouted)?;
                    self.family = family;
                    self.model = model;
                    rerouted += 1;
                }
                (reply, _) => break reply.map_err(|error| self.effects.explain_error(error))?,
            }
        };
        let Generation {
            assistant_message,
            assistant_text,
            tool_calls,
            reasoning_details,
            usage,
            finish_reason,
            generation_id,
            response_model,
            streamed_text,
            malformed_tool_call,
        } = self.family.read(reply, &self.config.tools)?;
        self.conversation.push(assistant_message);
        if malformed_tool_call.is_some() && tool_calls.is_empty() {
            self.family.push_user(
                &mut self.conversation,
                &MessageContent::text(MALFORMED_TOOL_CALL_NOTE.to_string()),
            );
        }
        Ok(Generation {
            assistant_message: (),
            assistant_text,
            tool_calls,
            reasoning_details,
            usage,
            finish_reason,
            generation_id,
            response_model,
            streamed_text,
            malformed_tool_call,
        })
    }

    fn context_snapshot(&mut self, usage: &TurnUsage) {
        self.effects.context_snapshot(usage);
    }

    fn assistant_message(&mut self, text: &str, meta: GenerationMeta<'_>) -> Result<(), String> {
        self.effects.assistant_message(text, meta)
    }

    fn assistant_tool_calls(
        &mut self,
        text: &str,
        calls: &[TurnToolCall],
        meta: GenerationMeta<'_>,
        reasoning: Option<&Value>,
    ) -> Result<(), String> {
        self.effects
            .assistant_tool_calls(text, calls, meta, reasoning)
    }

    fn success_result(&mut self, meta: GenerationMeta<'_>) -> Result<(), String> {
        self.effects.success_result(meta)
    }

    fn execute_tool(
        &mut self,
        call: &TurnToolCall,
        truncated: bool,
    ) -> Result<Option<SuspendKind>, String> {
        match self.effects.execute_tool(call, truncated)? {
            ToolDispatch::Result { content, images } => {
                self.delivered_images.extend(images);
                self.family
                    .push_tool_result(&mut self.conversation, &call.id, content);
                Ok(None)
            }
            ToolDispatch::Suspend(kind) => Ok(Some(kind)),
        }
    }

    fn skipped_tool_result(&mut self, call_id: &str) -> Result<(), String> {
        self.effects.skipped_tool_result(call_id)?;
        self.family.push_tool_result(
            &mut self.conversation,
            call_id,
            SKIPPED_TOOL_RESULT.to_string(),
        );
        Ok(())
    }

    fn terminal_tool_armed(&self) -> bool {
        self.effects.terminal_tool_armed()
    }

    fn capture_final_output(&mut self, text: &str) {
        self.effects.capture_final_output(text);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::complete::HttpComplete;
    use crate::interface::complete::CompletionReply;
    use crate::turn::MAX_MALFORMED_TOOL_CALL_RECOVERIES;
    use crate::turn::{ChatFamily, MessagesFamily, ResponsesFamily};
    use crate::wire::anthropic_messages::http::MessagesEndpoint;
    use crate::wire::anthropic_messages::wire::{ContentBlock, MessagesResponse};
    use crate::wire::openai_compat::http::{ChatDialect, Endpoint};
    use crate::wire::openai_compat::wire::ChatResponse;
    use crate::wire::openai_responses::http::ResponsesEndpoint;
    use crate::wire::openai_responses::wire::{ResponseEnvelope, ResponsesItem, ResponsesResponse};
    use crate::wire::ToolDefinition;
    use serde_json::{json, Map};
    use std::collections::VecDeque;
    use std::io::{BufRead, BufReader, Read, Write};
    use std::net::TcpListener;
    use std::sync::Mutex;

    #[derive(Default)]
    struct Scripted {
        replies: Mutex<VecDeque<Result<CompletionReply, CompletionError>>>,
        bodies: Mutex<Vec<Value>>,
    }

    impl Scripted {
        fn new(replies: Vec<Result<CompletionReply, CompletionError>>) -> Self {
            Self {
                replies: Mutex::new(replies.into()),
                ..Self::default()
            }
        }
    }

    impl Complete for Scripted {
        fn complete(&self, call: CompletionCall<'_>) -> Result<CompletionReply, CompletionError> {
            self.bodies.lock().unwrap().push(call.body);
            self.replies
                .lock()
                .unwrap()
                .pop_front()
                .expect("no unscripted request")
        }
    }

    struct Quiet;

    impl StreamSink for Quiet {
        fn append(&mut self, _: &str) -> Result<(), String> {
            Ok(())
        }
        fn append_thinking(&mut self, _: &str) -> Result<(), String> {
            Ok(())
        }
        fn finalize(&mut self, _: StreamSummary) -> Result<(), String> {
            Ok(())
        }
    }

    const PASTED: &str = "cairn://p/x/1/images/3";

    #[derive(Default)]
    struct Effects {
        suspend_on: Option<&'static str>,
        image_on: Option<&'static str>,
        skipped: Vec<String>,
        ran: Vec<String>,
    }

    impl TurnEffects for Effects {
        fn stream_sink(&mut self) -> Box<dyn StreamSink + '_> {
            Box::new(Quiet)
        }
        fn execute_tool(&mut self, call: &TurnToolCall, _: bool) -> Result<ToolDispatch, String> {
            self.ran.push(call.id.clone());
            Ok(if self.suspend_on == Some(call.id.as_str()) {
                ToolDispatch::Suspend(SuspendKind::Prompt)
            } else {
                let images = (self.image_on == Some(call.id.as_str())).then(|| MessageImage {
                    mime_type: "image/png".into(),
                    bytes: b"pixels".to_vec(),
                    stored_uri: Some(PASTED.into()),
                });
                ToolDispatch::Result {
                    content: format!("ran {}", call.id),
                    images: images.into_iter().collect(),
                }
            })
        }
        fn explain_error(&self, error: CompletionError) -> String {
            format!("explained: {}", error.into_stream_text())
        }
        fn skipped_tool_result(&mut self, call_id: &str) -> Result<(), String> {
            self.skipped.push(call_id.to_string());
            Ok(())
        }
    }

    fn tools() -> Vec<ToolDefinition> {
        vec![ToolDefinition {
            name: "read".to_string(),
            description: "Read.".to_string(),
            input_schema: json!({"type": "object"}),
        }]
    }

    fn turn<'a, F: ProtocolFamily>(
        family: F,
        complete: &'a dyn Complete,
        effects: Effects,
    ) -> FamilyTurn<'a, F, Effects> {
        let conversation =
            family.start_conversation("SYSTEM", &MessageContent::text("hi".to_string()));
        FamilyTurn {
            family,
            model: "m".to_string(),
            config: GenerationConfig {
                tools: tools(),
                ..GenerationConfig::default()
            },
            context_window: None,
            conversation,
            delivered_images: Vec::new(),
            effects,
            complete,
            cancel: Arc::new(AtomicBool::new(false)),
            reroute: None,
        }
    }

    fn ids(calls: &[&str]) -> Vec<String> {
        calls.iter().map(|id| id.to_string()).collect()
    }

    fn chat() -> ChatFamily {
        ChatFamily {
            endpoint: Endpoint {
                provider_name: "Chat".into(),
                backend_key: "chat".into(),
                chat_url: "http://127.0.0.1:1".into(),
                headers: vec![],
                withdrawal: None,
            },
            dialect: ChatDialect::default(),
            extras: Map::new(),
        }
    }

    fn chat_reply(calls: &[&str]) -> CompletionReply {
        let message = if calls.is_empty() {
            json!({"role": "assistant", "content": "done"})
        } else {
            let calls: Vec<Value> = ids(calls)
                .into_iter()
                .map(|id| json!({"id": id, "type": "function", "function": {"name": "read", "arguments": "{}"}}))
                .collect();
            json!({"role": "assistant", "content": null, "tool_calls": calls})
        };
        let response: ChatResponse =
            serde_json::from_value(json!({"choices": [{"message": message}]})).unwrap();
        CompletionReply::Chat(response)
    }

    fn messages() -> MessagesFamily {
        MessagesFamily {
            endpoint: MessagesEndpoint {
                provider_name: "Messages".into(),
                backend_key: "messages".into(),
                url: "http://127.0.0.1:1".into(),
                headers: vec![],
                max_output_tokens: 1024,
            },
            extras: Map::new(),
        }
    }

    fn messages_reply(calls: &[&str]) -> CompletionReply {
        let content: Vec<Value> = if calls.is_empty() {
            vec![json!({"type": "text", "text": "done"})]
        } else {
            ids(calls)
                .into_iter()
                .map(|id| json!({"type": "tool_use", "id": id, "name": "read", "input": {}}))
                .collect()
        };
        let response: MessagesResponse =
            serde_json::from_value(json!({"content": content})).unwrap();
        CompletionReply::Messages(response)
    }

    fn responses() -> ResponsesFamily {
        ResponsesFamily {
            endpoint: ResponsesEndpoint {
                provider_name: "Responses".into(),
                backend_key: "responses".into(),
                url: "http://127.0.0.1:1".into(),
                headers: vec![],
            },
            extras: Map::new(),
        }
    }

    fn responses_reply(calls: &[&str]) -> CompletionReply {
        let output: Vec<Value> = if calls.is_empty() {
            vec![
                json!({"type": "message", "role": "assistant", "content": [{"type": "output_text", "text": "done"}]}),
            ]
        } else {
            ids(calls)
                .into_iter()
                .map(|id| json!({"type": "function_call", "call_id": id, "name": "read", "arguments": "{}"}))
                .collect()
        };
        let envelope: ResponseEnvelope =
            serde_json::from_value(json!({"status": "completed", "output": output})).unwrap();
        CompletionReply::Responses(ResponsesResponse::from_envelope(envelope))
    }

    fn second_request<F: ProtocolFamily>(
        family: F,
        reply: fn(&[&str]) -> CompletionReply,
    ) -> Value {
        let complete = Scripted::new(vec![Ok(reply(&["a", "b"])), Ok(reply(&[]))]);
        let exit = turn(family, &complete, Effects::default()).run();
        assert_eq!(exit, Ok(TurnExit::Completed));
        let bodies = complete.bodies.into_inner().unwrap();
        assert_eq!(bodies.len(), 2);
        bodies[1].clone()
    }

    #[test]
    fn chat_sends_tool_results_back_as_tool_messages() {
        let body = second_request(chat(), chat_reply);
        let messages = body["messages"].as_array().unwrap();
        assert_eq!(messages.len(), 5, "system, user, assistant, two results");
        for (message, id) in messages[3..].iter().zip(["a", "b"]) {
            assert_eq!(message["role"], "tool");
            assert_eq!(message["tool_call_id"], id);
            assert_eq!(message["content"], format!("ran {id}"));
        }
    }

    #[test]
    fn messages_sends_one_generations_results_in_one_user_message() {
        let body = second_request(messages(), messages_reply);
        let turns = body["messages"].as_array().unwrap();
        assert_eq!(
            turns.len(),
            3,
            "user, assistant, one user message of results"
        );
        assert_eq!(
            turns[2],
            json!({"role": "user", "content": [
                {"type": "tool_result", "tool_use_id": "a", "content": "ran a"},
                {"type": "tool_result", "tool_use_id": "b", "content": "ran b"},
            ]})
        );
    }

    #[test]
    fn responses_sends_tool_results_back_as_function_call_outputs() {
        let body = second_request(responses(), responses_reply);
        let input = body["input"].as_array().unwrap();
        assert_eq!(input.len(), 5, "user, two calls, two outputs");
        for (item, id) in input[3..].iter().zip(["a", "b"]) {
            assert_eq!(
                *item,
                json!({"type": "function_call_output", "call_id": id, "output": format!("ran {id}")})
            );
        }
    }

    fn request_after_an_image<F: ProtocolFamily>(
        family: F,
        reply: fn(&[&str]) -> CompletionReply,
    ) -> Value {
        let complete = Scripted::new(vec![
            Ok(reply(&["a", "b"])),
            Ok(reply(&["c"])),
            Ok(reply(&[])),
        ]);
        let effects = Effects {
            image_on: Some("a"),
            ..Effects::default()
        };
        let exit = turn(family, &complete, effects).run();
        assert_eq!(exit, Ok(TurnExit::Completed));
        let bodies = complete.bodies.into_inner().unwrap();
        let sent = bodies[2].to_string();
        assert_eq!(sent.matches("cGl4ZWxz").count(), 1, "sent once: {sent}");
        bodies[1].clone()
    }

    #[test]
    fn images_delivered_with_a_tool_result_follow_all_of_the_steps_results() {
        let body = request_after_an_image(chat(), chat_reply);
        let sent = body["messages"].as_array().unwrap();
        let roles: Vec<_> = sent[3..]
            .iter()
            .map(|message| message["role"].as_str().unwrap())
            .collect();
        assert_eq!(roles, ["tool", "tool", "user"]);
        assert_eq!(sent[5]["content"][1]["type"], "image_url");

        let body = request_after_an_image(messages(), messages_reply);
        let turns = body["messages"].as_array().unwrap();
        assert_eq!(turns.len(), 3, "one user message holds results and image");
        let kinds: Vec<_> = turns[2]["content"]
            .as_array()
            .unwrap()
            .iter()
            .map(|block| block["type"].as_str().unwrap())
            .collect();
        assert_eq!(kinds, ["tool_result", "tool_result", "text", "image"]);

        let body = request_after_an_image(responses(), responses_reply);
        let input = body["input"].as_array().unwrap();
        assert_eq!(input[4]["type"], "function_call_output");
        assert_eq!(input[5]["content"][1]["type"], "input_image");
    }

    fn refused(status: u16, message: &str) -> Result<CompletionReply, CompletionError> {
        Err(CompletionError::Http {
            status,
            message: message.into(),
            retry_after: None,
        })
    }

    #[test]
    fn a_refused_image_is_withheld_and_named_and_the_turn_goes_on() {
        fn bodies<F: ProtocolFamily>(
            family: F,
            reply: fn(&[&str]) -> CompletionReply,
            refusal: Result<CompletionReply, CompletionError>,
        ) -> (Result<TurnExit, String>, Vec<String>) {
            let complete = Scripted::new(vec![Ok(reply(&["a"])), refusal, Ok(reply(&[]))]);
            let effects = Effects {
                image_on: Some("a"),
                ..Effects::default()
            };
            let exit = turn(family, &complete, effects).run();
            let bodies = complete.bodies.into_inner().unwrap();
            (exit, bodies.iter().map(Value::to_string).collect())
        }
        for (exit, sent) in [
            bodies(chat(), chat_reply, refused(400, "bad request")),
            bodies(
                chat(),
                chat_reply,
                refused(500, "image input is not supported"),
            ),
            bodies(messages(), messages_reply, refused(400, "bad request")),
            bodies(responses(), responses_reply, refused(422, "bad request")),
        ] {
            assert_eq!(exit, Ok(TurnExit::Completed));
            assert_eq!(sent.len(), 3);
            assert!(sent[1].contains("cGl4ZWxz"), "{}", sent[1]);
            assert!(!sent[2].contains("cGl4ZWxz"), "{}", sent[2]);
            assert!(
                sent[2].contains("You have not seen this image") && sent[2].contains(PASTED),
                "{}",
                sent[2]
            );
        }
        for error in [refused(500, "overloaded"), refused(401, "image key")] {
            let (exit, sent) = bodies(chat(), chat_reply, error);
            assert!(exit.is_err());
            assert_eq!(sent.len(), 2, "the image is not blamed");
        }
    }

    type Streams = fn(&mut dyn StreamSink);

    struct FailsMidStream {
        first: Streams,
        requests: Mutex<usize>,
    }

    impl Complete for FailsMidStream {
        fn complete(&self, call: CompletionCall<'_>) -> Result<CompletionReply, CompletionError> {
            let mut requests = self.requests.lock().unwrap();
            *requests += 1;
            if *requests > 1 {
                return Ok(chat_reply(&[]));
            }
            let crate::interface::complete::Delivery::Stream { sink, .. } = call.delivery else {
                panic!("a turn streams");
            };
            (self.first)(sink);
            Err(CompletionError::Stream("image could not be read".into()))
        }
    }

    #[test]
    fn a_reply_that_has_begun_is_not_restarted_over_an_image() {
        let started: [(Streams, usize); 3] = [
            (|_| {}, 2),
            (|sink| sink.append("I can see").unwrap(), 1),
            (|sink| sink.append_thinking("Looking").unwrap(), 1),
        ];
        for (first, expected) in started {
            let complete = FailsMidStream {
                first,
                requests: Mutex::new(0),
            };
            let mut turn = turn(chat(), &complete, Effects::default());
            turn.conversation = turn.family.start_conversation(
                "SYSTEM",
                &MessageContent {
                    text: "look".into(),
                    images: vec![MessageImage {
                        mime_type: "image/png".into(),
                        bytes: b"pixels".to_vec(),
                        stored_uri: None,
                    }],
                },
            );
            assert_eq!(turn.run().is_ok(), expected == 2);
            assert_eq!(*complete.requests.lock().unwrap(), expected);
        }
    }

    #[test]
    fn a_refusal_without_images_is_not_sent_again() {
        let complete = Scripted::new(vec![refused(400, "bad request")]);
        let exit = turn(chat(), &complete, Effects::default()).run();
        assert_eq!(exit, Err("explained: bad request".to_string()));
        assert_eq!(complete.bodies.into_inner().unwrap().len(), 1);
    }

    fn suspended<'a, F: ProtocolFamily>(
        family: F,
        complete: &'a Scripted,
    ) -> FamilyTurn<'a, F, Effects> {
        let mut turn = turn(
            family,
            complete,
            Effects {
                suspend_on: Some("a"),
                ..Effects::default()
            },
        );
        assert_eq!(turn.run(), Ok(TurnExit::Suspended(SuspendKind::Prompt)));
        assert_eq!(turn.effects.skipped, ["b", "c"]);
        turn
    }

    #[test]
    fn a_suspension_records_the_unrun_calls_as_skipped_in_every_family() {
        let complete = Scripted::new(vec![Ok(chat_reply(&["a", "b", "c"]))]);
        let turn = suspended(chat(), &complete);
        let tail: Vec<_> = turn.conversation[turn.conversation.len() - 2..]
            .iter()
            .map(|message| serde_json::to_value(message).unwrap())
            .collect();
        for (message, id) in tail.iter().zip(["b", "c"]) {
            assert_eq!(message["tool_call_id"], id);
            assert_eq!(message["content"], SKIPPED_TOOL_RESULT);
        }

        let complete = Scripted::new(vec![Ok(messages_reply(&["a", "b", "c"]))]);
        let turn = suspended(messages(), &complete);
        let last = turn.conversation.last().unwrap();
        assert!(matches!(
            last.content.as_slice(),
            [
                ContentBlock::ToolResult { tool_use_id: b, content: skipped_b, .. },
                ContentBlock::ToolResult { tool_use_id: c, content: skipped_c, .. },
            ] if b == "b" && c == "c" && skipped_b == SKIPPED_TOOL_RESULT && skipped_c == SKIPPED_TOOL_RESULT
        ));

        let complete = Scripted::new(vec![Ok(responses_reply(&["a", "b", "c"]))]);
        let turn = suspended(responses(), &complete);
        let tail = &turn.conversation[turn.conversation.len() - 2..];
        for (turn, id) in tail.iter().zip(["b", "c"]) {
            assert!(matches!(
                turn.items.as_slice(),
                [ResponsesItem::FunctionCallOutput { call_id, output }]
                    if call_id == id && output == SKIPPED_TOOL_RESULT
            ));
        }
    }

    #[test]
    fn a_failed_request_reports_the_hosts_explanation() {
        fn failing<F: ProtocolFamily>(family: F) -> Result<TurnExit, String> {
            let complete = Scripted::new(vec![Err(CompletionError::Stream("HTTP 503".into()))]);
            turn(family, &complete, Effects::default()).run()
        }
        for exit in [failing(chat()), failing(messages()), failing(responses())] {
            assert_eq!(exit, Err("explained: HTTP 503".to_string()));
        }
    }

    const MALFORMED: &str = "Model output contains an unrecoverable tool call. Previously delivered tool calls must not be executed again on retry.";

    struct Streamed {
        exit: Result<TurnExit, String>,
        ran: Vec<String>,
        requests: Vec<Vec<Value>>,
    }

    fn stream_turn(replies: Vec<Vec<Value>>) -> Streamed {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let url = format!("http://{}", listener.local_addr().unwrap());
        let requests = Arc::new(Mutex::new(Vec::new()));
        let seen = requests.clone();
        std::thread::spawn(move || {
            for reply in replies {
                let (mut socket, _) = listener.accept().unwrap();
                let mut reader = BufReader::new(&mut socket);
                let mut length = 0;
                loop {
                    let mut line = String::new();
                    assert!(reader.read_line(&mut line).unwrap() > 0);
                    if line == "\r\n" {
                        break;
                    }
                    if let Some(value) = line.to_ascii_lowercase().strip_prefix("content-length:") {
                        length = value.trim().parse().unwrap();
                    }
                }
                let mut body = vec![0; length];
                reader.read_exact(&mut body).unwrap();
                let body: Value = serde_json::from_slice(&body).unwrap();
                seen.lock()
                    .unwrap()
                    .push(body["messages"].as_array().unwrap().clone());
                let stream: String = reply
                    .iter()
                    .map(|event| format!("data: {event}\n\n"))
                    .chain(["data: [DONE]\n\n".to_string()])
                    .collect();
                let _ = write!(
                    socket,
                    "HTTP/1.1 200 OK\r\ncontent-type: text/event-stream\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{stream}",
                    stream.len()
                );
            }
        });
        let mut family = chat();
        family.endpoint.chat_url = url;
        let mut turn = turn(family, &HttpComplete, Effects::default());
        let exit = turn.run();
        let requests = requests.lock().unwrap().clone();
        Streamed {
            exit,
            ran: turn.effects.ran,
            requests,
        }
    }

    fn delta(delta: Value) -> Value {
        json!({"choices": [{"delta": delta}]})
    }

    fn call(index: usize, id: &str, arguments: &str) -> Value {
        delta(json!({"tool_calls": [{
            "index": index, "id": id, "type": "function",
            "function": {"name": "read", "arguments": arguments}
        }]}))
    }

    fn malformed() -> Value {
        json!({"error": {"message": MALFORMED, "type": "server_error", "code": "incomplete_tool_call"}})
    }

    fn answer() -> Vec<Value> {
        vec![delta(json!({"content": "done"}))]
    }

    #[test]
    fn a_generation_lost_to_a_malformed_call_is_followed_by_another() {
        for (partial, content) in [
            (json!({"content": "Let me read it."}), "Let me read it."),
            (
                json!({"reasoning": "I should read it."}),
                "[malformed tool call omitted]",
            ),
        ] {
            let turn = stream_turn(vec![
                vec![delta(partial.clone()), malformed()],
                vec![call(0, "a", "{}")],
                answer(),
            ]);
            assert_eq!(turn.exit, Ok(TurnExit::Completed));
            assert_eq!(turn.ran, ["a"]);
            let sent = &turn.requests[1];
            let roles: Vec<_> = sent.iter().map(|message| &message["role"]).collect();
            assert_eq!(roles, ["system", "user", "assistant", "user"]);
            assert_eq!(sent[2]["content"], content);
            assert_eq!(sent[2].get("reasoning"), partial.get("reasoning"));
            assert!(sent[2].get("tool_calls").is_none());
            assert_eq!(sent[3]["content"], MALFORMED_TOOL_CALL_NOTE);
        }
    }

    #[test]
    fn complete_calls_before_a_malformed_one_run_once() {
        let turn = stream_turn(vec![
            vec![
                call(0, "a", r#"{"paths":[]}"#),
                call(1, "b", r#"{"paths":["#),
                malformed(),
            ],
            answer(),
        ]);
        assert_eq!(turn.exit, Ok(TurnExit::Completed));
        assert_eq!(turn.ran, ["a"]);
        let sent = &turn.requests[1];
        assert_eq!(sent.len(), 4, "system, user, assistant, one result");
        assert_eq!(sent[2]["tool_calls"].as_array().unwrap().len(), 1);
        assert_eq!(sent[2]["tool_calls"][0]["id"], "a");
        assert_eq!(sent[3]["tool_call_id"], "a");
    }

    #[test]
    fn malformed_calls_in_a_row_fail_the_turn_past_the_cap() {
        let turn = stream_turn(vec![
            vec![call(0, "a", "{}"), malformed()];
            MAX_MALFORMED_TOOL_CALL_RECOVERIES + 1
        ]);
        let error = turn.exit.unwrap_err();
        assert!(error.contains("malformed tool calls"), "{error}");
        assert!(error.contains(MALFORMED), "{error}");
        assert_eq!(turn.ran.len(), MAX_MALFORMED_TOOL_CALL_RECOVERIES);
    }

    #[test]
    fn a_clean_generation_resets_the_malformed_count() {
        let mut replies = vec![vec![malformed()]; MAX_MALFORMED_TOOL_CALL_RECOVERIES];
        replies.push(vec![call(0, "a", "{}")]);
        replies.extend(vec![vec![malformed()]; MAX_MALFORMED_TOOL_CALL_RECOVERIES]);
        replies.push(answer());
        assert_eq!(stream_turn(replies).exit, Ok(TurnExit::Completed));
    }

    #[test]
    fn any_other_stream_error_still_fails_the_turn() {
        let turn = stream_turn(vec![vec![
            call(0, "a", "{}"),
            json!({"error": {"message": "upstream failed", "code": 500}}),
        ]]);
        assert_eq!(turn.exit, Err("explained: upstream failed".to_string()));
        assert!(turn.ran.is_empty());
        assert_eq!(turn.requests.len(), 1);
    }
}
