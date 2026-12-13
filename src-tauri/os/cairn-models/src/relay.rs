//! The relay's body reader: the provider's bytes on their way to the client,
//! read for usage as they pass.
//!
//! Every byte the client receives is a byte the provider sent, never a
//! re-serialized line, with two exceptions. The usage-only chunk Cairn asked for
//! on a client's behalf is dropped whole, with the blank line that ends its
//! event. And where the route asks for a [`ModelRename`], a `model` value that
//! echoes the engine's served name is spliced to the name the client asked by,
//! in place in the line or body the tap already holds.

use std::io::{BufRead, BufReader, Read};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;

use cairn_llm_wire::openai_responses::wire::ResponsesUsage;
use cairn_llm_wire::TurnUsage;
use serde_json::Value;

use crate::interface::relay::{RelayDoor, RelayUsage};

/// The most of a whole (non-streamed) reply kept to read its usage. A reply
/// past it is still relayed whole; its usage just goes unread.
const WHOLE_BODY_USAGE_LIMIT: usize = 64 * 1024 * 1024;
/// How much of a whole reply one chunk carries.
const WHOLE_CHUNK: usize = 64 * 1024;

/// How the tap reads a body.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct TapMode {
    pub door: RelayDoor,
    /// The body is a server-sent event stream.
    pub sse: bool,
    /// Remove the usage-only chunk (chat and completions streams Cairn asked
    /// usage for).
    pub strip_usage_chunk: bool,
    /// The provider answered with success, so its body carries usage.
    pub success: bool,
}

/// A reply's `model` to replace: where the wire's own model field decodes to
/// `from`, its value becomes `to`. Any other value, and any `model` nested
/// elsewhere in the reply (a caller's metadata, a tool call's arguments),
/// passes through.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ModelRename {
    from: String,
    to_json: Vec<u8>,
}

impl ModelRename {
    pub fn new(from: &str, to: &str) -> Self {
        Self {
            from: from.to_string(),
            to_json: serde_json::to_vec(to).unwrap_or_default(),
        }
    }

    /// Replaces, in place, the model field of the JSON object that opens at
    /// the first `{` in `bytes` (a whole body, or one SSE `data:` line that
    /// has already parsed). The field is the root `model`, and for a Responses
    /// reply also `response.model`, the one its stream events carry. The value
    /// is compared decoded, so any valid spelling of `from` matches, and only
    /// its own byte span is spliced. True when one was replaced.
    fn apply(&self, bytes: &mut Vec<u8>, door: RelayDoor) -> bool {
        let Some(root) = bytes.iter().position(|byte| *byte == b'{') else {
            return false;
        };
        let mut spans = members(bytes, root, "model");
        if door == RelayDoor::Responses {
            for response in members(bytes, root, "response") {
                if bytes[response.start] == b'{' {
                    spans.extend(members(bytes, response.start, "model"));
                }
            }
        }
        spans.retain(|span| decodes_to(&bytes[span.clone()], &self.from));
        spans.sort_by_key(|span| span.start);
        for span in spans.iter().rev() {
            bytes.splice(span.clone(), self.to_json.iter().copied());
        }
        !spans.is_empty()
    }
}

/// The relayed body, read by whoever answers the client.
pub struct RelayBody {
    reader: BufReader<Box<dyn Read + Send>>,
    mode: TapMode,
    rename: Option<ModelRename>,
    cancel: Arc<AtomicBool>,
    usage: RelayUsage,
    whole: Vec<u8>,
    whole_overflowed: bool,
    drop_next_blank: bool,
    finished: bool,
    cancelled: bool,
}

impl RelayBody {
    pub fn new(
        reader: Box<dyn Read + Send>,
        mode: TapMode,
        cancel: Arc<AtomicBool>,
        upstream_request_id: Option<String>,
    ) -> Self {
        Self {
            reader: BufReader::new(reader),
            mode,
            rename: None,
            cancel,
            usage: RelayUsage {
                upstream_request_id,
                ..RelayUsage::default()
            },
            whole: Vec::new(),
            whole_overflowed: false,
            drop_next_blank: false,
            finished: false,
            cancelled: false,
        }
    }

    /// Renames the model in a successful reply. A whole reply is then held
    /// until it ends, so its `model` can be replaced wherever it sits; one past
    /// [`WHOLE_BODY_USAGE_LIMIT`] is flushed as it was sent from there on.
    pub fn renaming(mut self, rename: Option<ModelRename>) -> Self {
        self.rename = rename;
        self
    }

    /// What the tap has read so far; complete once [`Self::next_chunk`] has
    /// returned `None`.
    pub fn usage(&self) -> &RelayUsage {
        &self.usage
    }

    /// Whether the read stopped because the client went away.
    pub fn cancelled(&self) -> bool {
        self.cancelled
    }

    /// The next bytes for the client. `None` once the provider's body ended or
    /// the call was cancelled; an error is a read that failed mid-body.
    pub fn next_chunk(&mut self) -> Option<Result<Vec<u8>, String>> {
        loop {
            if self.finished {
                return None;
            }
            if self.cancel.load(Ordering::Relaxed) {
                self.finished = true;
                self.cancelled = true;
                return None;
            }
            let chunk = if self.mode.sse {
                self.next_line()
            } else {
                self.next_whole_chunk()
            };
            match chunk {
                Ok(Some(bytes)) if bytes.is_empty() => continue,
                Ok(Some(bytes)) => {
                    self.usage.bytes += bytes.len() as u64;
                    return Some(Ok(bytes));
                }
                Ok(None) => {
                    self.finished = true;
                    let held = self.finish_whole();
                    if held.is_empty() {
                        return None;
                    }
                    self.usage.bytes += held.len() as u64;
                    return Some(Ok(held));
                }
                Err(error) => {
                    self.finished = true;
                    return Some(Err(error));
                }
            }
        }
    }

    /// One SSE line, or nothing when the tap removes it.
    fn next_line(&mut self) -> Result<Option<Vec<u8>>, String> {
        let mut line = Vec::new();
        let read = self
            .reader
            .read_until(b'\n', &mut line)
            .map_err(|error| error.to_string())?;
        if read == 0 {
            return Ok(None);
        }
        let text = String::from_utf8_lossy(&line);
        let trimmed = text.trim_end_matches(['\r', '\n']);
        if trimmed.is_empty() {
            if std::mem::take(&mut self.drop_next_blank) {
                return Ok(Some(Vec::new()));
            }
            return Ok(Some(line));
        }
        self.drop_next_blank = false;
        let Some(data) = trimmed.strip_prefix("data:") else {
            return Ok(Some(line));
        };
        let data = data.trim();
        if !self.mode.success || data.is_empty() || data == "[DONE]" {
            return Ok(Some(line));
        }
        let Ok(event) = serde_json::from_str::<Value>(data) else {
            return Ok(Some(line));
        };
        if self.read_event_usage(&event) && self.mode.strip_usage_chunk && is_usage_only(&event) {
            self.drop_next_blank = true;
            return Ok(Some(Vec::new()));
        }
        drop(text);
        if let Some(rename) = &self.rename {
            rename.apply(&mut line, self.mode.door);
        }
        Ok(Some(line))
    }

    /// Records the usage an event carries; true when it carried some.
    fn read_event_usage(&mut self, event: &Value) -> bool {
        let usage = match self.mode.door {
            RelayDoor::Responses => event.get("response").and_then(|r| r.get("usage")),
            _ => event.get("usage"),
        };
        match usage.filter(|usage| usage.is_object()) {
            Some(usage) => {
                self.record(usage);
                true
            }
            None => false,
        }
    }

    fn next_whole_chunk(&mut self) -> Result<Option<Vec<u8>>, String> {
        let mut buffer = vec![0u8; WHOLE_CHUNK];
        let read = self
            .reader
            .read(&mut buffer)
            .map_err(|error| error.to_string())?;
        if read == 0 {
            return Ok(None);
        }
        buffer.truncate(read);
        if self.mode.success && !self.whole_overflowed {
            if self.whole.len() + read > WHOLE_BODY_USAGE_LIMIT {
                self.whole_overflowed = true;
                let mut held = std::mem::take(&mut self.whole);
                if self.rename.is_some() {
                    held.extend_from_slice(&buffer);
                    return Ok(Some(held));
                }
            } else if self.rename.is_some() {
                self.whole.extend_from_slice(&buffer);
                return Ok(Some(Vec::new()));
            } else {
                self.whole.extend_from_slice(&buffer);
            }
        }
        Ok(Some(buffer))
    }

    /// Reads a whole reply's usage once it ends, and returns what the tap held
    /// back for a rename (empty when it held nothing).
    fn finish_whole(&mut self) -> Vec<u8> {
        if self.mode.sse || !self.mode.success || self.whole_overflowed {
            return Vec::new();
        }
        let mut whole = std::mem::take(&mut self.whole);
        if let Ok(reply) = serde_json::from_slice::<Value>(&whole) {
            if let Some(usage) = reply.get("usage").filter(|usage| usage.is_object()) {
                self.record(usage);
            }
            if let Some(rename) = &self.rename {
                rename.apply(&mut whole, self.mode.door);
            }
        }
        if self.rename.is_some() {
            whole
        } else {
            Vec::new()
        }
    }

    fn record(&mut self, usage: &Value) {
        let turn = turn_usage(self.mode.door, usage);
        let count = |value: Option<i32>| value.and_then(|value| u64::try_from(value).ok());
        let cached = turn
            .prompt_tokens_details
            .as_ref()
            .and_then(|details| details.get("cached_tokens"))
            .and_then(Value::as_u64);
        self.usage.input_tokens = count(turn.prompt_tokens);
        self.usage.output_tokens = count(turn.completion_tokens);
        self.usage.cached_tokens = cached;
        self.usage.cost = turn.cost;
    }
}

/// The provider's usage object in the neutral shape. Responses and System One
/// name their counts `input_tokens`/`output_tokens`; chat, completions and
/// embeddings use OpenAI's `prompt_tokens`/`completion_tokens`.
fn turn_usage(door: RelayDoor, usage: &Value) -> TurnUsage {
    let cost = usage.get("cost").and_then(Value::as_f64);
    if matches!(door, RelayDoor::Responses | RelayDoor::SystemOne) {
        return serde_json::from_value::<ResponsesUsage>(usage.clone())
            .unwrap_or_default()
            .into_turn_usage(cost);
    }
    serde_json::from_value::<TurnUsage>(usage.clone()).unwrap_or(TurnUsage {
        prompt_tokens: None,
        completion_tokens: None,
        total_tokens: None,
        reasoning_tokens: None,
        prompt_tokens_details: None,
        completion_tokens_details: None,
        cost,
        cost_details: None,
    })
}

/// The byte spans of the values of every member named `key` in the JSON
/// object whose `{` is at `open`, skipping nested values whole. Stops at the
/// first malformed byte; the caller only scans text that has already parsed.
fn members(bytes: &[u8], open: usize, key: &str) -> Vec<std::ops::Range<usize>> {
    let mut spans = Vec::new();
    let mut at = skip_whitespace(bytes, open + 1);
    while bytes.get(at) == Some(&b'"') {
        let Some(key_end) = string_end(bytes, at) else {
            break;
        };
        let named = decodes_to(&bytes[at..key_end], key);
        let colon = skip_whitespace(bytes, key_end);
        if bytes.get(colon) != Some(&b':') {
            break;
        }
        let value = skip_whitespace(bytes, colon + 1);
        let Some(value_end) = value_end(bytes, value) else {
            break;
        };
        if named {
            spans.push(value..value_end);
        }
        at = skip_whitespace(bytes, value_end);
        if bytes.get(at) != Some(&b',') {
            break;
        }
        at = skip_whitespace(bytes, at + 1);
    }
    spans
}

fn skip_whitespace(bytes: &[u8], mut at: usize) -> usize {
    while bytes.get(at).is_some_and(u8::is_ascii_whitespace) {
        at += 1;
    }
    at
}

/// The index just past the JSON string literal whose opening quote is at `at`.
fn string_end(bytes: &[u8], mut at: usize) -> Option<usize> {
    at += 1;
    while let Some(byte) = bytes.get(at) {
        match byte {
            b'\\' => at += 2,
            b'"' => return Some(at + 1),
            _ => at += 1,
        }
    }
    None
}

/// The index just past the JSON value that starts at `at`.
fn value_end(bytes: &[u8], at: usize) -> Option<usize> {
    match bytes.get(at)? {
        b'"' => string_end(bytes, at),
        b'{' | b'[' => {
            let mut depth = 0usize;
            let mut index = at;
            while let Some(byte) = bytes.get(index) {
                match byte {
                    b'"' => {
                        index = string_end(bytes, index)?;
                        continue;
                    }
                    b'{' | b'[' => depth += 1,
                    b'}' | b']' => {
                        depth -= 1;
                        if depth == 0 {
                            return Some(index + 1);
                        }
                    }
                    _ => {}
                }
                index += 1;
            }
            None
        }
        _ => {
            let mut index = at;
            while bytes.get(index).is_some_and(|byte| {
                !matches!(byte, b',' | b'}' | b']') && !byte.is_ascii_whitespace()
            }) {
                index += 1;
            }
            Some(index)
        }
    }
}

/// Whether `literal`, a JSON value's bytes, is a string that decodes to
/// `expected`, however it is escaped.
fn decodes_to(literal: &[u8], expected: &str) -> bool {
    if literal.first() != Some(&b'"') {
        return false;
    }
    if !literal.contains(&b'\\') {
        return literal.len() == expected.len() + 2
            && &literal[1..literal.len() - 1] == expected.as_bytes();
    }
    serde_json::from_slice::<String>(literal).is_ok_and(|decoded| decoded == expected)
}

/// The chunk a provider sends only because usage was asked for: no choices,
/// just usage. OpenRouter's usage riding on its last content chunk is not one.
fn is_usage_only(event: &Value) -> bool {
    event
        .get("choices")
        .and_then(Value::as_array)
        .is_some_and(Vec::is_empty)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::Cursor;

    fn body(text: &str, mode: TapMode) -> RelayBody {
        RelayBody::new(
            Box::new(Cursor::new(text.as_bytes().to_vec())),
            mode,
            Arc::new(AtomicBool::new(false)),
            None,
        )
    }

    fn drain(body: &mut RelayBody) -> String {
        let mut out = Vec::new();
        while let Some(chunk) = body.next_chunk() {
            out.extend(chunk.unwrap());
        }
        String::from_utf8(out).unwrap()
    }

    fn sse(door: RelayDoor, strip: bool) -> TapMode {
        TapMode {
            door,
            sse: true,
            strip_usage_chunk: strip,
            success: true,
        }
    }

    const CHAT_STREAM: &str = "data: {\"choices\":[{\"delta\":{\"content\":\"hi\"}}]}\r\n\r\n\
: keep-alive\n\n\
data: {\"choices\":[],\"usage\":{\"prompt_tokens\":12,\"completion_tokens\":3,\"prompt_tokens_details\":{\"cached_tokens\":8}}}\n\n\
data: [DONE]\n\n";

    #[test]
    fn a_stream_passes_through_byte_for_byte_when_nothing_is_stripped() {
        let mut relayed = body(CHAT_STREAM, sse(RelayDoor::ChatCompletions, false));
        assert_eq!(drain(&mut relayed), CHAT_STREAM);
        let usage = relayed.usage();
        assert_eq!(usage.input_tokens, Some(12));
        assert_eq!(usage.output_tokens, Some(3));
        assert_eq!(usage.cached_tokens, Some(8));
        assert_eq!(usage.bytes, CHAT_STREAM.len() as u64);
    }

    #[test]
    fn the_usage_chunk_cairn_asked_for_is_counted_and_removed() {
        let mut relayed = body(CHAT_STREAM, sse(RelayDoor::ChatCompletions, true));
        let seen = drain(&mut relayed);
        assert_eq!(
            seen,
            "data: {\"choices\":[{\"delta\":{\"content\":\"hi\"}}]}\r\n\r\n: keep-alive\n\ndata: [DONE]\n\n"
        );
        assert_eq!(relayed.usage().input_tokens, Some(12));
    }

    #[test]
    fn openrouters_usage_on_the_last_content_chunk_passes_untouched() {
        let stream = "data: {\"choices\":[{\"delta\":{\"content\":\"x\"}}],\"usage\":{\"prompt_tokens\":5,\"completion_tokens\":1,\"cost\":0.0021}}\n\ndata: [DONE]\n\n";
        let mut relayed = body(stream, sse(RelayDoor::ChatCompletions, true));
        assert_eq!(drain(&mut relayed), stream);
        assert_eq!(relayed.usage().cost, Some(0.0021));
        assert_eq!(relayed.usage().output_tokens, Some(1));
    }

    #[test]
    fn a_responses_stream_takes_usage_from_response_completed() {
        let stream = "event: response.output_text.delta\ndata: {\"type\":\"response.output_text.delta\",\"delta\":\"a\"}\n\n\
event: response.completed\ndata: {\"type\":\"response.completed\",\"response\":{\"usage\":{\"input_tokens\":40,\"output_tokens\":7,\"input_tokens_details\":{\"cached_tokens\":32}}}}\n\n";
        let mut relayed = body(stream, sse(RelayDoor::Responses, false));
        assert_eq!(drain(&mut relayed), stream);
        let usage = relayed.usage();
        assert_eq!(usage.input_tokens, Some(40));
        assert_eq!(usage.output_tokens, Some(7));
        assert_eq!(usage.cached_tokens, Some(32));
    }

    #[test]
    fn a_whole_reply_and_embeddings_read_usage_from_the_buffered_json() {
        let reply = r#"{"object":"list","data":[{"embedding":[0.1]}],"usage":{"prompt_tokens":9,"total_tokens":9}}"#;
        let mut relayed = body(
            reply,
            TapMode {
                door: RelayDoor::Embeddings,
                sse: false,
                strip_usage_chunk: false,
                success: true,
            },
        );
        assert_eq!(drain(&mut relayed), reply);
        assert_eq!(relayed.usage().input_tokens, Some(9));
        assert_eq!(relayed.usage().output_tokens, None);
    }

    #[test]
    fn a_failed_reply_passes_through_unread() {
        let reply = r#"{"error":{"message":"bad"},"usage":{"prompt_tokens":1}}"#;
        let mut relayed = body(
            reply,
            TapMode {
                door: RelayDoor::ChatCompletions,
                sse: false,
                strip_usage_chunk: false,
                success: false,
            },
        );
        assert_eq!(drain(&mut relayed), reply);
        assert_eq!(relayed.usage().input_tokens, None);
    }

    const ENGINE: &str = "Inkling-2-Mini";
    const LISTED: &str = "thinkingmachines/Inkling-2-Mini";

    fn renamed(text: &str, mode: TapMode) -> RelayBody {
        body(text, mode).renaming(Some(ModelRename::new(ENGINE, LISTED)))
    }

    fn whole(door: RelayDoor, success: bool) -> TapMode {
        TapMode {
            door,
            sse: false,
            strip_usage_chunk: false,
            success,
        }
    }

    #[test]
    fn a_stream_names_the_listed_model_in_every_event_and_keeps_every_other_byte() {
        let stream = "data: {\"id\":\"c1\",\"model\":\"Inkling-2-Mini\",\"choices\":[{\"delta\":{\"content\":\"hi\"}}]}\r\n\r\n\
: keep-alive\n\n\
data: {\"id\":\"c1\", \"model\" : \"Inkling-2-Mini\",\"choices\":[{\"delta\":{},\"finish_reason\":\"stop\"}]}\n\n\
data: {\"id\":\"c1\",\"model\":\"Inkling-2-Mini\",\"choices\":[],\"usage\":{\"prompt_tokens\":12,\"completion_tokens\":3}}\n\n\
data: [DONE]\n\n";
        let mut relayed = renamed(stream, sse(RelayDoor::ChatCompletions, true));
        let seen = drain(&mut relayed);
        assert_eq!(
            seen,
            "data: {\"id\":\"c1\",\"model\":\"thinkingmachines/Inkling-2-Mini\",\"choices\":[{\"delta\":{\"content\":\"hi\"}}]}\r\n\r\n\
: keep-alive\n\n\
data: {\"id\":\"c1\", \"model\" : \"thinkingmachines/Inkling-2-Mini\",\"choices\":[{\"delta\":{},\"finish_reason\":\"stop\"}]}\n\n\
data: [DONE]\n\n"
        );
        assert_eq!(relayed.usage().input_tokens, Some(12));
        assert_eq!(relayed.usage().bytes, seen.len() as u64);
    }

    #[test]
    fn a_responses_stream_renames_response_model_and_still_reads_usage() {
        let stream = "event: response.created\ndata: {\"type\":\"response.created\",\"response\":{\"id\":\"r1\",\"model\":\"Inkling-2-Mini\"}}\n\n\
event: response.output_text.delta\ndata: {\"type\":\"response.output_text.delta\",\"delta\":\"a\"}\n\n\
event: response.completed\ndata: {\"type\":\"response.completed\",\"response\":{\"model\":\"Inkling-2-Mini\",\"usage\":{\"input_tokens\":40,\"output_tokens\":7}}}\n\n";
        let mut relayed = renamed(stream, sse(RelayDoor::Responses, false));
        assert_eq!(
            drain(&mut relayed),
            stream.replace("\"Inkling-2-Mini\"", "\"thinkingmachines/Inkling-2-Mini\"")
        );
        assert_eq!(relayed.usage().input_tokens, Some(40));
        assert_eq!(relayed.usage().output_tokens, Some(7));
    }

    #[test]
    fn a_whole_completion_and_embeddings_name_the_listed_model() {
        let reply = r#"{"id":"c1","model":"Inkling-2-Mini","choices":[{"message":{"content":"hi"}}],"usage":{"prompt_tokens":4,"completion_tokens":2}}"#;
        let mut relayed = renamed(reply, whole(RelayDoor::ChatCompletions, true));
        let seen = drain(&mut relayed);
        assert_eq!(
            seen,
            reply.replace(
                r#""Inkling-2-Mini""#,
                r#""thinkingmachines/Inkling-2-Mini""#
            )
        );
        assert_eq!(relayed.usage().output_tokens, Some(2));
        assert_eq!(relayed.usage().bytes, seen.len() as u64);

        let reply = r#"{"object":"list","data":[{"embedding":[0.1]}],"model":"Inkling-2-Mini","usage":{"prompt_tokens":9}}"#;
        let mut relayed = renamed(reply, whole(RelayDoor::Embeddings, true));
        assert_eq!(
            drain(&mut relayed),
            reply.replace(
                r#""Inkling-2-Mini""#,
                r#""thinkingmachines/Inkling-2-Mini""#
            )
        );
        assert_eq!(relayed.usage().input_tokens, Some(9));
    }

    #[test]
    fn only_an_exact_echo_of_the_engines_name_is_renamed() {
        let other = r#"{"model":"Inkling-2-Mini-20261201","choices":[]}"#;
        assert_eq!(
            drain(&mut renamed(other, whole(RelayDoor::ChatCompletions, true))),
            other
        );

        let arguments = "data: {\"model\":\"Inkling-2-Mini\",\"choices\":[{\"delta\":{\"tool_calls\":[{\"function\":{\"arguments\":\"{\\\"model\\\":\\\"Inkling-2-Mini\\\"}\"}}]}}]}\n\n";
        assert_eq!(
            drain(&mut renamed(
                arguments,
                sse(RelayDoor::ChatCompletions, false)
            )),
            arguments.replacen("Inkling-2-Mini", LISTED, 1)
        );

        let failure = r#"{"error":{"message":"bad"},"model":"Inkling-2-Mini"}"#;
        assert_eq!(
            drain(&mut renamed(
                failure,
                whole(RelayDoor::ChatCompletions, false)
            )),
            failure
        );

        let unrenamed = r#"{"model":"Inkling-2-Mini","choices":[]}"#;
        assert_eq!(
            drain(&mut body(
                unrenamed,
                whole(RelayDoor::ChatCompletions, true)
            )),
            unrenamed
        );
    }

    #[test]
    fn only_the_wire_model_field_is_renamed_and_nested_models_keep_their_bytes() {
        let reply = r#"{"id":"r1","metadata":{"model":"Inkling-2-Mini"},"model":"Inkling-2-Mini","output":[{"model":"Inkling-2-Mini"}]}"#;
        assert_eq!(
            drain(&mut renamed(reply, whole(RelayDoor::Responses, true))),
            r#"{"id":"r1","metadata":{"model":"Inkling-2-Mini"},"model":"thinkingmachines/Inkling-2-Mini","output":[{"model":"Inkling-2-Mini"}]}"#
        );

        let stream = "data: {\"type\":\"response.created\",\"response\":{\"metadata\":{\"model\":\"Inkling-2-Mini\"},\"model\":\"Inkling-2-Mini\"}}\n\n";
        assert_eq!(
            drain(&mut renamed(stream, sse(RelayDoor::Responses, false))),
            "data: {\"type\":\"response.created\",\"response\":{\"metadata\":{\"model\":\"Inkling-2-Mini\"},\"model\":\"thinkingmachines/Inkling-2-Mini\"}}\n\n"
        );

        // Only a Responses reply carries its model inside `response`.
        let chat = r#"{"response":{"model":"Inkling-2-Mini"},"choices":[]}"#;
        assert_eq!(
            drain(&mut renamed(chat, whole(RelayDoor::ChatCompletions, true))),
            chat
        );
    }

    #[test]
    fn any_valid_spelling_of_the_engines_name_is_renamed_in_its_own_span() {
        let reply = r#"{ "model" :  "Inkling-2-Mini" , "note":"a\"b,\"model\":\"x","choices":[]}"#;
        assert_eq!(
            drain(&mut renamed(reply, whole(RelayDoor::ChatCompletions, true))),
            r#"{ "model" :  "thinkingmachines/Inkling-2-Mini" , "note":"a\"b,\"model\":\"x","choices":[]}"#
        );

        // `BS` stands for a backslash: the key and name in `\uXXXX` spellings.
        let escaped = r#"{"modBSu0065l":"BSu0049nkling-2-Mini","choices":[]}"#.replace("BS", "\\");
        assert_eq!(
            drain(&mut renamed(
                &escaped,
                whole(RelayDoor::ChatCompletions, true)
            )),
            r#"{"modBSu0065l":"thinkingmachines/Inkling-2-Mini","choices":[]}"#.replace("BS", "\\")
        );

        let rename = ModelRename::new("a\"b", "c/d");
        let mut bytes = br#"{"kind":"model","x":["model","a\"b"],"model":"a\"bc"}"#.to_vec();
        assert!(!rename.apply(&mut bytes, RelayDoor::ChatCompletions));
        let mut bytes = r#"{"model":"aBSu0022b"}"#.replace("BS", "\\").into_bytes();
        assert!(rename.apply(&mut bytes, RelayDoor::ChatCompletions));
        assert_eq!(bytes, br#"{"model":"c/d"}"#);
    }

    #[test]
    fn cancel_stops_the_read() {
        let cancel = Arc::new(AtomicBool::new(false));
        let mut relayed = RelayBody::new(
            Box::new(Cursor::new(CHAT_STREAM.as_bytes().to_vec())),
            sse(RelayDoor::ChatCompletions, false),
            cancel.clone(),
            None,
        );
        assert!(relayed.next_chunk().is_some());
        cancel.store(true, Ordering::Relaxed);
        assert!(relayed.next_chunk().is_none());
        assert!(relayed.cancelled());
    }
}
