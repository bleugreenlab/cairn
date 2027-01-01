use serde_json::Value;

use super::event::{ClaudeEvent, StreamEventInner};
use super::evidence::classify_claude_policy_refusal_text;
use crate::refusal::{ProviderRefusal, ProviderRefusalKind};

pub(super) const BARE_REFUSAL: &str = "Claude ended the turn with stop_reason: refusal";

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
enum Detail {
    Bare,
    Model,
    Text,
    Partial,
    Explained,
}

#[derive(Debug, Clone)]
struct Signal {
    refusal: ProviderRefusal,
    detail: Detail,
}

impl Signal {
    fn stop(message: impl Into<String>, detail: Detail) -> Self {
        Self {
            refusal: ProviderRefusal::new(ProviderRefusalKind::ClaudeStopReasonRefusal, message),
            detail,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ModelRefusalFallback<'a> {
    pub original_model: &'a str,
    pub fallback_model: &'a str,
    pub category: Option<&'a str>,
}

fn text(value: Option<&Value>) -> Option<&str> {
    value
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|text| !text.is_empty())
}

fn explained(category: Option<&Value>, explanation: Option<&Value>) -> Option<Signal> {
    let (message, detail) = match (text(category), text(explanation)) {
        (Some(category), Some(explanation)) => (
            format!("Claude refused the request ({category}): {explanation}"),
            Detail::Explained,
        ),
        (Some(category), None) => (
            format!("Claude refused the request ({category})"),
            Detail::Partial,
        ),
        (None, Some(explanation)) => (
            format!("Claude refused the request: {explanation}"),
            Detail::Partial,
        ),
        (None, None) => return None,
    };
    Some(Signal::stop(message, detail))
}

fn stop_details(details: Option<&Value>) -> Option<Signal> {
    let details = details?;
    explained(details.get("category"), details.get("explanation"))
}

fn delta_stop_reason(event: &ClaudeEvent) -> Option<(&str, &Value)> {
    match event {
        ClaudeEvent::StreamEvent {
            parent_tool_use_id: None,
            inner:
                StreamEventInner::MessageDelta {
                    delta: Some(delta), ..
                },
            ..
        } => Some((delta.get("stop_reason")?.as_str()?, delta)),
        _ => None,
    }
}

impl ClaudeEvent {
    pub fn provider_refusal(&self) -> Option<ProviderRefusal> {
        self.refusal_signal().map(|signal| signal.refusal)
    }

    pub fn model_refusal_fallback(&self) -> Option<ModelRefusalFallback<'_>> {
        match self {
            ClaudeEvent::System { subtype, data, .. } if subtype == "model_refusal_fallback" => {
                Some(ModelRefusalFallback {
                    original_model: text(data.get("original_model"))?,
                    fallback_model: text(data.get("fallback_model"))?,
                    category: text(data.get("api_refusal_category")),
                })
            }
            _ => None,
        }
    }

    pub fn is_refusal_retry(&self) -> bool {
        matches!(
            self,
            ClaudeEvent::User {
                parent_tool_use_id: None,
                refusal_retry: true,
                ..
            }
        )
    }

    fn refusal_signal(&self) -> Option<Signal> {
        match self {
            ClaudeEvent::Assistant {
                message,
                parent_tool_use_id: None,
                is_api_error_message,
                api_error_status,
                ..
            } => {
                if message.stop_reason.as_deref() == Some("refusal") {
                    return stop_details(message.stop_details.as_ref()).or_else(|| {
                        let text = message.text();
                        Some(match text.trim() {
                            "" => Signal::stop(BARE_REFUSAL, Detail::Bare),
                            text => Signal::stop(text, Detail::Text),
                        })
                    });
                }
                if *is_api_error_message && *api_error_status != Some(429) {
                    return classify_claude_policy_refusal_text(&message.text()).map(|refusal| {
                        Signal {
                            refusal,
                            detail: Detail::Text,
                        }
                    });
                }
                None
            }
            ClaudeEvent::System { subtype, data, .. } if subtype == "model_refusal_no_fallback" => {
                explained(
                    data.get("api_refusal_category"),
                    data.get("api_refusal_explanation"),
                )
                .or_else(|| {
                    Some(match text(data.get("original_model")) {
                        Some(model) => {
                            Signal::stop(format!("{model} refused the request"), Detail::Model)
                        }
                        None => Signal::stop(BARE_REFUSAL, Detail::Bare),
                    })
                })
            }
            _ => match delta_stop_reason(self)? {
                ("refusal", delta) => stop_details(delta.get("stop_details"))
                    .or_else(|| Some(Signal::stop(BARE_REFUSAL, Detail::Bare))),
                _ => None,
            },
        }
    }

    fn answers_without_refusing(&self) -> bool {
        match self {
            ClaudeEvent::Assistant {
                message,
                parent_tool_use_id: None,
                is_api_error_message: false,
                ..
            } => message.stop_reason.as_deref() != Some("refusal"),
            _ => delta_stop_reason(self).is_some_and(|(reason, _)| reason != "refusal"),
        }
    }
}

#[derive(Debug, Default)]
pub struct PendingRefusal {
    signal: Option<Signal>,
    switched: bool,
}

impl PendingRefusal {
    pub fn observe(&mut self, event: &ClaudeEvent) {
        match event {
            _ if event.is_refusal_retry() => {
                self.switched = false;
                self.signal
                    .get_or_insert_with(|| Signal::stop(BARE_REFUSAL, Detail::Bare));
            }
            ClaudeEvent::User {
                parent_tool_use_id: None,
                ..
            } => *self = Self::default(),
            ClaudeEvent::StreamEvent {
                parent_tool_use_id: None,
                inner: StreamEventInner::MessageStart { .. },
                ..
            } => self.switched = false,
            _ if event.model_refusal_fallback().is_some() => {
                self.signal = None;
                self.switched = true;
            }
            _ if event.answers_without_refusing() => *self = Self::default(),
            // WHY: the CLI announces a model switch before it relays the refused message's own
            // `message_delta`, so that late refusal belongs to an attempt already replaced.
            _ if self.switched && delta_stop_reason(event).is_some() => self.switched = false,
            _ => {
                if let Some(next) = event.refusal_signal() {
                    if self
                        .signal
                        .as_ref()
                        .is_none_or(|held| next.detail >= held.detail)
                    {
                        self.signal = Some(next);
                    }
                }
            }
        }
    }

    pub fn held(&self) -> Option<&ProviderRefusal> {
        self.signal.as_ref().map(|signal| &signal.refusal)
    }

    pub fn take(&mut self) -> Option<ProviderRefusal> {
        std::mem::take(self).signal.map(|signal| signal.refusal)
    }
}
