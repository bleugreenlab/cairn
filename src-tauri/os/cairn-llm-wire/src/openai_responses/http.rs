use super::wire::{
    ResponseStreamEvent, ResponsesItem, ResponsesResponse, ResponsesTurn, StreamingResponse,
};
use crate::schema_order::OrderedSchemaAt;
use crate::stream::{StreamSink, StreamSummary};
use crate::GenerationConfig;
use crate::{require_terminal_event, upstream_error_detail, ToolDefinition};
use reqwest::header::{HeaderMap, HeaderName, HeaderValue};
use serde_json::{json, Map, Value};
use std::io::{BufRead, BufReader};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::Duration;

const STREAM_REQUEST_TIMEOUT: Duration = Duration::from_secs(300);

#[derive(Debug, Clone)]
pub struct ResponsesEndpoint {
    pub provider_name: String,
    pub backend_key: String,
    pub url: String,
    pub headers: Vec<(String, String)>,
}

impl ResponsesEndpoint {
    fn header_map(&self) -> Result<HeaderMap, String> {
        let mut map = HeaderMap::new();
        for (name, value) in &self.headers {
            let name = HeaderName::from_bytes(name.as_bytes())
                .map_err(|error| format!("invalid {} header name: {error}", self.provider_name))?;
            let value = HeaderValue::from_str(value)
                .map_err(|error| format!("invalid {} header value: {error}", self.provider_name))?;
            map.insert(name, value);
        }
        Ok(map)
    }
}

pub fn tool_schemas(tools: &[ToolDefinition]) -> Vec<Value> {
    tools
        .iter()
        .map(|tool| {
            json!({
                "type": "function",
                "name": tool.name,
                "description": tool.description,
                "parameters": tool.input_schema,
                // WHY: strict mode rejects the extra keys that Cairn's write
                // payloads carry.
                "strict": false,
            })
        })
        .collect()
}

fn split_instructions(turns: &[ResponsesTurn]) -> (String, Vec<&ResponsesItem>) {
    let mut instructions = String::new();
    let mut input = Vec::new();
    for turn in turns {
        for item in &turn.items {
            match item {
                ResponsesItem::Instructions { text } => instructions.push_str(text),
                ResponsesItem::Unknown => {}
                item => input.push(item),
            }
        }
    }
    (instructions, input)
}

pub fn build_body(
    model: &str,
    turns: &[ResponsesTurn],
    config: &GenerationConfig,
    extras: &Map<String, Value>,
    stream: bool,
) -> Value {
    let (instructions, input) = split_instructions(turns);
    let mut body = json!({
        "model": model,
        "input": input,
        "stream": stream,
    });
    if !config.tools.is_empty() {
        body["tools"] = json!(tool_schemas(&config.tools));
        body["tool_choice"] = json!("auto");
    }
    if !instructions.is_empty() {
        body["instructions"] = json!(instructions);
    }
    if let Some(effort) = config.reasoning_effort.as_deref() {
        body["reasoning"] = json!({ "effort": effort });
    }
    if let Some(object) = body.as_object_mut() {
        object.extend(
            extras
                .iter()
                .map(|(key, value)| (key.clone(), value.clone())),
        );
    }
    apply_output_schema(&mut body, config.output_schema.as_ref());
    body
}

pub(crate) const OUTPUT_SCHEMA_PATH: &[&str] = &["text", "format", "schema"];

pub fn apply_output_schema(body: &mut Value, schema: Option<&Value>) {
    let Some(schema) = schema else {
        return;
    };
    body["text"] = json!({
        "format": {
            "type": "json_schema",
            "name": "cairn_output",
            "strict": true,
            "schema": schema,
        }
    });
}

pub fn post_response(
    endpoint: &ResponsesEndpoint,
    body: Value,
    timeout: Duration,
) -> Result<ResponsesResponse, crate::CompletionError> {
    use crate::CompletionError;
    let client = cairn_tls::blocking_client_builder()
        .timeout(timeout)
        .build()
        .map_err(|error| CompletionError::Upstream(error.to_string()))?;
    let response = client
        .post(&endpoint.url)
        .headers(
            endpoint
                .header_map()
                .map_err(CompletionError::InvalidRequest)?,
        )
        .json(&OrderedSchemaAt::new(&body, OUTPUT_SCHEMA_PATH))
        .send()
        .map_err(|error| {
            if error.is_timeout() {
                CompletionError::Timeout
            } else {
                CompletionError::Upstream(error.to_string())
            }
        })?;
    let status = response.status();
    if !status.is_success() {
        let text = response.text().unwrap_or_default();
        return Err(CompletionError::Upstream(format!(
            "{} responses returned HTTP {}: {}",
            endpoint.provider_name,
            status.as_u16(),
            upstream_error_detail(&text)
        )));
    }
    let envelope: super::wire::ResponseEnvelope = response
        .json()
        .map_err(|error| CompletionError::InvalidResponse(error.to_string()))?;
    if let Some(error) = &envelope.error {
        return Err(CompletionError::Upstream(format!(
            "{} responses failed ({}): {}",
            endpoint.provider_name,
            error.code.as_deref().unwrap_or("error"),
            error.message.as_deref().unwrap_or("no message")
        )));
    }
    Ok(ResponsesResponse::from_envelope(envelope))
}

pub fn post_response_streaming(
    endpoint: &ResponsesEndpoint,
    body: Value,
    cancel: &Arc<AtomicBool>,
    sink: &mut dyn StreamSink,
) -> Result<ResponsesResponse, crate::CompletionError> {
    use crate::CompletionError;
    let client = cairn_tls::blocking_client_builder()
        .timeout(STREAM_REQUEST_TIMEOUT)
        .build()
        .map_err(|error| {
            CompletionError::Stream(format!(
                "Failed to build {} streaming client: {error}",
                endpoint.provider_name
            ))
        })?;
    let response = client
        .post(&endpoint.url)
        .headers(endpoint.header_map().map_err(CompletionError::Stream)?)
        .json(&OrderedSchemaAt::new(&body, OUTPUT_SCHEMA_PATH))
        .send()
        .map_err(|error| {
            CompletionError::Stream(format!(
                "{} streaming request failed: {error}",
                endpoint.provider_name
            ))
        })?;
    let status = response.status();
    if !status.is_success() {
        let text = response
            .text()
            .unwrap_or_else(|error| format!("<failed to read error body: {error}>"));
        return Err(CompletionError::Http {
            status: status.as_u16(),
            message: format!(
                "{} responses returned HTTP {}: {}",
                endpoint.provider_name,
                status.as_u16(),
                upstream_error_detail(&text)
            ),
            retry_after: None,
        });
    }
    read_stream(endpoint, response, cancel, sink).map_err(CompletionError::Stream)
}

fn read_stream(
    endpoint: &ResponsesEndpoint,
    response: reqwest::blocking::Response,
    cancel: &Arc<AtomicBool>,
    sink: &mut dyn StreamSink,
) -> Result<ResponsesResponse, String> {
    let mut aggregate = StreamingResponse::default();
    let mut streamed_text = false;
    let reader = BufReader::new(response);
    for line in reader.lines() {
        if cancel.load(Ordering::SeqCst) {
            break;
        }
        let line = line.map_err(|error: std::io::Error| {
            if error.kind() == std::io::ErrorKind::TimedOut {
                format!(
                    "{} generation exceeded {}s (an over-limit or hung upstream request); finalizing the turn instead of waiting indefinitely.",
                    endpoint.provider_name,
                    STREAM_REQUEST_TIMEOUT.as_secs()
                )
            } else {
                format!("{} stream read failed: {error}", endpoint.provider_name)
            }
        })?;
        let Some(data) = line.strip_prefix("data:") else {
            continue;
        };
        let data = data.trim();
        if data.is_empty() {
            continue;
        }
        let event: ResponseStreamEvent = serde_json::from_str(data).map_err(|error| {
            format!(
                "Failed to parse {} stream event: {error}: {data}",
                endpoint.provider_name
            )
        })?;

        if let ResponseStreamEvent::Failed { response } = &event {
            finalize_stream(sink, streamed_text, &aggregate)?;
            let error = response.error.as_ref();
            return Err(format!(
                "{} response failed ({}): {}",
                endpoint.provider_name,
                error.and_then(|e| e.code.as_deref()).unwrap_or("error"),
                error
                    .and_then(|e| e.message.as_deref())
                    .unwrap_or("no message")
            ));
        }

        let (text_delta, reasoning_delta) = match &event {
            ResponseStreamEvent::OutputTextDelta { delta, .. } => (Some(delta.clone()), None),
            ResponseStreamEvent::ReasoningSummaryDelta { delta, .. } => (None, Some(delta.clone())),
            _ => (None, None),
        };

        aggregate.apply(&event);

        if let Some(reasoning) = reasoning_delta.filter(|delta| !delta.is_empty()) {
            sink.append_thinking(&reasoning)?;
            streamed_text = true;
        }
        if let Some(text) = text_delta.filter(|delta| !delta.is_empty()) {
            sink.append(&text)?;
            streamed_text = true;
        }

        if aggregate.saw_terminal() {
            break;
        }
    }

    finalize_stream(sink, streamed_text, &aggregate)?;
    require_terminal_event(
        &endpoint.provider_name,
        TERMINAL_EVENTS,
        aggregate.saw_terminal(),
        cancel.load(Ordering::SeqCst),
    )?;
    Ok(aggregate.into_response(streamed_text))
}

pub const TERMINAL_EVENTS: &str = "response.completed or response.incomplete";

fn finalize_stream(
    sink: &mut dyn StreamSink,
    streamed_text: bool,
    aggregate: &StreamingResponse,
) -> Result<(), String> {
    if !streamed_text {
        return Ok(());
    }
    let usage = aggregate
        .usage
        .clone()
        .map(|usage| usage.into_turn_usage(aggregate.cost));
    sink.finalize(StreamSummary {
        text: aggregate.text(),
        thinking: aggregate.reasoning_text(),
        reasoning_details: Vec::new(),
        usage,
        generation_id: aggregate.id.clone(),
        model: aggregate.model.clone(),
    })
}
