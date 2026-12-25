use crate::backends::retention::ZdrAdmission;
use crate::models::{OpenRouterRouting, OpenRouterSort};
use serde_json::{json, Map, Value};

pub(super) const CHAT_URL: &str = "https://openrouter.ai/api/v1/chat/completions";

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[doc(hidden)]
pub enum Request {
    Chat,
    Whole,
}

#[doc(hidden)]
pub fn provider_object(
    routing: &OpenRouterRouting,
    retention: Option<&ZdrAdmission>,
    request: Request,
) -> Option<Value> {
    let mut provider = Map::new();
    if request == Request::Chat {
        provider.insert("require_parameters".into(), json!(true));
    }
    if retention.is_some() || routing.zero_data_retention {
        provider.insert("zdr".into(), json!(true));
    }
    if let Some(exclude) = retention
        .map(|admitted| &admitted.exclude)
        .filter(|exclude| !exclude.is_empty())
    {
        provider.insert("ignore".into(), json!(exclude));
    }
    if let Some(sort) = routing.sort {
        provider.insert(
            "sort".into(),
            json!(match sort {
                OpenRouterSort::Price => "price",
                OpenRouterSort::Throughput => "throughput",
                OpenRouterSort::Latency => "latency",
            }),
        );
    }
    (!provider.is_empty()).then_some(Value::Object(provider))
}

#[doc(hidden)]
pub fn provider_extras(
    routing: &OpenRouterRouting,
    retention: Option<&ZdrAdmission>,
    request: Request,
) -> Map<String, Value> {
    provider_object(routing, retention, request)
        .map(|provider| Map::from_iter([("provider".to_string(), provider)]))
        .unwrap_or_default()
}

pub(super) fn openrouter_headers(api_key: &str) -> Vec<(String, String)> {
    cairn_models::openrouter::headers(api_key, &cairn_models::openrouter::Attribution::cairn())
}
