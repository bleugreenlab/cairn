use crate::TurnUsage;
use serde::{Deserialize, Serialize};
use serde_json::Value;

#[derive(Debug, Clone)]
pub struct ResponsesTurn {
    pub items: Vec<ResponsesItem>,
}

impl ResponsesTurn {
    pub fn one(item: ResponsesItem) -> Self {
        Self { items: vec![item] }
    }

    pub fn withhold_images(&mut self, note: &str) -> bool {
        let mut withheld = false;
        for item in &mut self.items {
            let ResponsesItem::Message { content, .. } = item else {
                continue;
            };
            for part in content {
                if matches!(part, ContentPart::InputImage { .. }) {
                    *part = ContentPart::InputText { text: note.into() };
                    withheld = true;
                }
            }
        }
        withheld
    }

    pub fn estimated_chars(&self) -> usize {
        self.items.iter().map(ResponsesItem::estimated_chars).sum()
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum ResponsesItem {
    Instructions {
        text: String,
    },
    Message {
        #[serde(default, skip_serializing_if = "Option::is_none")]
        id: Option<String>,
        role: String,
        // WHY: the gateway sends `"content": null` on `output_item.added`.
        #[serde(default, deserialize_with = "null_as_empty")]
        content: Vec<ContentPart>,
    },
    FunctionCall {
        #[serde(default, skip_serializing_if = "Option::is_none")]
        id: Option<String>,
        // WHY: `function_call_output` must quote `call_id`, not the item id.
        call_id: String,
        name: String,
        #[serde(default)]
        arguments: String,
    },
    FunctionCallOutput {
        call_id: String,
        output: String,
    },
    Reasoning {
        #[serde(default, skip_serializing_if = "Option::is_none")]
        id: Option<String>,
        // WHY: the provider validates `encrypted_content` on continuation, and
        // a summary cannot stand in for it.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        encrypted_content: Option<String>,
        #[serde(default, skip_serializing_if = "Vec::is_empty")]
        summary: Vec<ReasoningSummary>,
    },
    #[serde(other)]
    Unknown,
}

fn null_as_empty<'de, D>(deserializer: D) -> Result<Vec<ContentPart>, D::Error>
where
    D: serde::Deserializer<'de>,
{
    Ok(Option::<Vec<ContentPart>>::deserialize(deserializer)?.unwrap_or_default())
}

impl ResponsesItem {
    pub fn is_replayable(&self) -> bool {
        !matches!(self, ResponsesItem::Unknown)
    }

    pub fn assistant_text(text: String) -> Self {
        ResponsesItem::Message {
            id: None,
            role: "assistant".to_string(),
            content: vec![ContentPart::OutputText { text }],
        }
    }

    pub fn estimated_chars(&self) -> usize {
        match self {
            ResponsesItem::Instructions { text } => text.len(),
            ResponsesItem::Message { content, .. } => {
                content.iter().map(ContentPart::estimated_chars).sum()
            }
            ResponsesItem::FunctionCall {
                name, arguments, ..
            } => name.len() + arguments.len(),
            ResponsesItem::FunctionCallOutput { output, .. } => output.len(),
            ResponsesItem::Reasoning {
                encrypted_content,
                summary,
                ..
            } => {
                encrypted_content.as_ref().map_or(0, String::len)
                    + summary.iter().map(|part| part.text.len()).sum::<usize>()
            }
            ResponsesItem::Unknown => 0,
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum ContentPart {
    InputText {
        text: String,
    },
    InputImage {
        image_url: String,
    },
    OutputText {
        text: String,
    },
    #[serde(other)]
    Unknown,
}

impl ContentPart {
    fn estimated_chars(&self) -> usize {
        match self {
            ContentPart::InputText { text } | ContentPart::OutputText { text } => text.len(),
            ContentPart::InputImage { image_url } => image_url.len(),
            ContentPart::Unknown => 0,
        }
    }

    pub fn text(&self) -> Option<&str> {
        match self {
            ContentPart::InputText { text } | ContentPart::OutputText { text } => Some(text),
            _ => None,
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ReasoningSummary {
    #[serde(rename = "type", default = "summary_text_type")]
    pub kind: String,
    #[serde(default)]
    pub text: String,
}

fn summary_text_type() -> String {
    "summary_text".to_string()
}

#[derive(Debug, Clone, Default, Deserialize)]
pub struct ResponsesUsage {
    #[serde(default)]
    pub input_tokens: Option<i32>,
    #[serde(default)]
    pub output_tokens: Option<i32>,
    #[serde(default)]
    pub total_tokens: Option<i32>,
    #[serde(default)]
    pub input_tokens_details: Option<Value>,
    #[serde(default)]
    pub output_tokens_details: Option<Value>,
}

impl ResponsesUsage {
    pub fn into_turn_usage(self, cost: Option<f64>) -> TurnUsage {
        TurnUsage::from_responses(
            self.input_tokens,
            self.output_tokens,
            self.total_tokens,
            self.input_tokens_details,
            self.output_tokens_details,
            cost,
        )
    }
}

#[derive(Debug, Clone, Default, Deserialize)]
pub struct ResponseEnvelope {
    #[serde(default)]
    pub id: Option<String>,
    #[serde(default)]
    pub model: Option<String>,
    #[serde(default)]
    pub status: Option<String>,
    #[serde(default)]
    pub output: Vec<ResponsesItem>,
    #[serde(default)]
    pub usage: Option<ResponsesUsage>,
    #[serde(default)]
    pub error: Option<ResponseError>,
    #[serde(default)]
    pub incomplete_details: Option<IncompleteDetails>,
    #[serde(default)]
    pub cost: Option<Value>,
}

#[derive(Debug, Clone, Deserialize)]
pub struct ResponseError {
    #[serde(default)]
    pub code: Option<String>,
    #[serde(default)]
    pub message: Option<String>,
}

#[derive(Debug, Clone, Deserialize)]
pub struct IncompleteDetails {
    #[serde(default)]
    pub reason: Option<String>,
}

#[derive(Debug, Clone, Default)]
pub struct ResponsesResponse {
    pub id: Option<String>,
    pub model: Option<String>,
    pub status: Option<String>,
    pub incomplete_reason: Option<String>,
    pub output: Vec<ResponsesItem>,
    pub usage: Option<ResponsesUsage>,
    pub cost: Option<f64>,
    pub streamed_text: bool,
}

impl ResponsesResponse {
    pub fn from_envelope(envelope: ResponseEnvelope) -> Self {
        let cost = super::wire::parse_cost(envelope.cost.as_ref());
        Self {
            id: envelope.id,
            model: envelope.model,
            status: envelope.status,
            incomplete_reason: envelope
                .incomplete_details
                .and_then(|details| details.reason),
            output: envelope.output,
            usage: envelope.usage,
            cost,
            streamed_text: false,
        }
    }
}

// WHY: the gateway reports cost as a JSON string.
pub fn parse_cost(value: Option<&Value>) -> Option<f64> {
    match value? {
        Value::Number(number) => number.as_f64(),
        Value::String(text) => text.parse().ok(),
        _ => None,
    }
}

#[derive(Debug, Clone, Deserialize)]
#[serde(tag = "type")]
pub enum ResponseStreamEvent {
    #[serde(rename = "response.created")]
    Created { response: ResponseEnvelope },
    #[serde(rename = "response.output_item.added")]
    OutputItemAdded {
        output_index: usize,
        item: ResponsesItem,
    },
    #[serde(rename = "response.output_item.done")]
    OutputItemDone {
        output_index: usize,
        item: ResponsesItem,
    },
    #[serde(rename = "response.output_text.delta")]
    OutputTextDelta { output_index: usize, delta: String },
    #[serde(rename = "response.function_call_arguments.delta")]
    FunctionArgumentsDelta { output_index: usize, delta: String },
    #[serde(rename = "response.reasoning_summary_text.delta")]
    ReasoningSummaryDelta { output_index: usize, delta: String },
    #[serde(rename = "response.completed")]
    Completed { response: ResponseEnvelope },
    #[serde(rename = "response.failed")]
    Failed { response: ResponseEnvelope },
    #[serde(rename = "response.incomplete")]
    Incomplete { response: ResponseEnvelope },
    #[serde(other)]
    Unknown,
}

#[derive(Debug, Default)]
pub struct StreamingResponse {
    pub id: Option<String>,
    pub model: Option<String>,
    pub status: Option<String>,
    pub incomplete_reason: Option<String>,
    pub usage: Option<ResponsesUsage>,
    pub cost: Option<f64>,
    terminal: bool,
    terminal_output: Vec<ResponsesItem>,
    items: Vec<Option<ResponsesItem>>,
}

impl StreamingResponse {
    pub fn apply(&mut self, event: &ResponseStreamEvent) {
        match event {
            ResponseStreamEvent::Created { response } => self.absorb(response),
            ResponseStreamEvent::OutputItemAdded { output_index, item }
            | ResponseStreamEvent::OutputItemDone { output_index, item } => {
                self.set_item(*output_index, item.clone())
            }
            ResponseStreamEvent::OutputTextDelta {
                output_index,
                delta,
            } => {
                let slot = self.slot(*output_index);
                let item = slot.get_or_insert_with(|| ResponsesItem::Message {
                    id: None,
                    role: "assistant".to_string(),
                    content: Vec::new(),
                });
                if let ResponsesItem::Message { content, .. } = item {
                    match content.last_mut() {
                        Some(ContentPart::OutputText { text }) => text.push_str(delta),
                        _ => content.push(ContentPart::OutputText {
                            text: delta.clone(),
                        }),
                    }
                }
            }
            ResponseStreamEvent::FunctionArgumentsDelta {
                output_index,
                delta,
            } => {
                if let Some(ResponsesItem::FunctionCall { arguments, .. }) =
                    self.slot(*output_index).as_mut()
                {
                    arguments.push_str(delta);
                }
            }
            ResponseStreamEvent::ReasoningSummaryDelta {
                output_index,
                delta,
            } => {
                if let Some(ResponsesItem::Reasoning { summary, .. }) =
                    self.slot(*output_index).as_mut()
                {
                    match summary.last_mut() {
                        Some(part) => part.text.push_str(delta),
                        None => summary.push(ReasoningSummary {
                            kind: summary_text_type(),
                            text: delta.clone(),
                        }),
                    }
                }
            }
            ResponseStreamEvent::Completed { response }
            | ResponseStreamEvent::Failed { response }
            | ResponseStreamEvent::Incomplete { response } => {
                self.terminal = true;
                self.absorb(response);
            }
            ResponseStreamEvent::Unknown => {}
        }
    }

    pub fn saw_terminal(&self) -> bool {
        self.terminal
    }

    fn absorb(&mut self, response: &ResponseEnvelope) {
        if self.id.is_none() {
            self.id = response.id.clone();
        }
        if self.model.is_none() {
            self.model = response.model.clone();
        }
        if let Some(status) = &response.status {
            self.status = Some(status.clone());
        }
        if let Some(details) = &response.incomplete_details {
            self.incomplete_reason = details.reason.clone();
        }
        if response.usage.is_some() {
            self.usage = response.usage.clone();
        }
        if let Some(cost) = parse_cost(response.cost.as_ref()) {
            self.cost = Some(cost);
        }
        if !response.output.is_empty() {
            self.terminal_output = response.output.clone();
        }
    }

    fn slot(&mut self, index: usize) -> &mut Option<ResponsesItem> {
        while self.items.len() <= index {
            self.items.push(None);
        }
        &mut self.items[index]
    }

    // WHY: the gateway re-sends the finished item with empty content after its
    // deltas.
    fn set_item(&mut self, index: usize, incoming: ResponsesItem) {
        let slot = self.slot(index);
        let merged = match (slot.take(), incoming) {
            (
                Some(ResponsesItem::Message {
                    content: existing, ..
                }),
                ResponsesItem::Message { id, role, content },
            ) if content.is_empty() => ResponsesItem::Message {
                id,
                role,
                content: existing,
            },
            (
                Some(ResponsesItem::FunctionCall {
                    arguments: existing,
                    ..
                }),
                ResponsesItem::FunctionCall {
                    id,
                    call_id,
                    name,
                    arguments,
                },
            ) if arguments.is_empty() => ResponsesItem::FunctionCall {
                id,
                call_id,
                name,
                arguments: existing,
            },
            (_, incoming) => incoming,
        };
        *slot = Some(merged);
    }

    pub fn text(&self) -> String {
        self.output_items()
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
            .collect()
    }

    pub fn reasoning_text(&self) -> String {
        self.output_items()
            .iter()
            .filter_map(|item| match item {
                ResponsesItem::Reasoning { summary, .. } => Some(
                    summary
                        .iter()
                        .map(|part| part.text.as_str())
                        .collect::<String>(),
                ),
                _ => None,
            })
            .collect()
    }

    // WHY: the `response.completed` envelope drops streamed assistant text, so
    // streamed items take precedence.
    fn output_items(&self) -> Vec<ResponsesItem> {
        let streamed: Vec<ResponsesItem> = self.items.iter().flatten().cloned().collect();
        if streamed.is_empty() {
            return self.terminal_output.clone();
        }
        streamed
    }

    pub fn into_response(self, streamed_text: bool) -> ResponsesResponse {
        let output = self.output_items();
        ResponsesResponse {
            id: self.id,
            model: self.model,
            status: self.status,
            incomplete_reason: self.incomplete_reason,
            output,
            usage: self.usage,
            cost: self.cost,
            streamed_text,
        }
    }
}
