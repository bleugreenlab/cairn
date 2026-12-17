use serde::{Deserialize, Serialize};
use serde_json::{Map, Value};

use crate::TurnUsage;

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct AcpTurnUsage {
    #[serde(default)]
    pub input_tokens: Option<u64>,
    #[serde(default)]
    pub output_tokens: Option<u64>,
    #[serde(default)]
    pub cached_read_tokens: Option<u64>,
    #[serde(default)]
    pub cached_write_tokens: Option<u64>,
    #[serde(default)]
    pub thought_tokens: Option<u64>,
    #[serde(default)]
    pub total_tokens: Option<u64>,
}

pub fn neutral_usage(usage: &AcpTurnUsage) -> TurnUsage {
    let clamp = |tokens: u64| i32::try_from(tokens).unwrap_or(i32::MAX);

    let has_prompt = usage.input_tokens.is_some()
        || usage.cached_read_tokens.is_some()
        || usage.cached_write_tokens.is_some();
    let prompt_tokens = has_prompt.then(|| {
        let sum = usage
            .input_tokens
            .unwrap_or(0)
            .saturating_add(usage.cached_read_tokens.unwrap_or(0))
            .saturating_add(usage.cached_write_tokens.unwrap_or(0));
        clamp(sum)
    });

    let completion_tokens = usage.output_tokens.map(clamp);

    let total_tokens =
        usage
            .total_tokens
            .map(clamp)
            .or_else(|| match (prompt_tokens, completion_tokens) {
                (None, None) => None,
                (prompt, completion) => {
                    Some(prompt.unwrap_or(0).saturating_add(completion.unwrap_or(0)))
                }
            });

    let mut prompt_details = Map::new();
    if let Some(cached) = usage.cached_read_tokens {
        prompt_details.insert("cached_tokens".to_string(), Value::from(clamp(cached)));
    }
    if let Some(write) = usage.cached_write_tokens.filter(|&n| n > 0) {
        prompt_details.insert("cache_write_tokens".to_string(), Value::from(clamp(write)));
    }
    let prompt_tokens_details =
        (!prompt_details.is_empty()).then_some(Value::Object(prompt_details));

    TurnUsage {
        prompt_tokens,
        completion_tokens,
        total_tokens,
        reasoning_tokens: usage.thought_tokens.map(clamp),
        prompt_tokens_details,
        completion_tokens_details: None,
        cost: None,
        cost_details: None,
    }
}
