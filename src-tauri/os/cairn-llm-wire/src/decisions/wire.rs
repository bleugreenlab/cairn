use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, PartialEq, Serialize)]
#[serde(tag = "type", rename_all = "lowercase")]
pub enum WireQuestion {
    Predicate {
        name: String,
        instructions: String,
    },
    Choice {
        name: String,
        instructions: String,
        choices: Vec<WireChoice>,
    },
    Score {
        name: String,
        instructions: String,
        levels: Vec<WireLevel>,
    },
}

#[derive(Debug, Clone, PartialEq, Serialize)]
pub struct WireChoice {
    pub value: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub description: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Serialize)]
pub struct WireLevel {
    pub label: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub description: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Deserialize)]
pub struct DecisionsResponse {
    #[serde(default)]
    pub model: Option<String>,
    pub answers: Vec<WireAnswer>,
    #[serde(default)]
    pub usage: Option<DecisionsUsage>,
}

#[derive(Debug, Clone, PartialEq, Deserialize)]
#[serde(from = "DecisionsUsageWire")]
pub struct DecisionsUsage {
    pub input_tokens: Option<i64>,
    pub cached_tokens: Option<i64>,
    pub output_tokens: Option<i64>,
    pub total_tokens: Option<i64>,
}

#[derive(Deserialize)]
struct DecisionsUsageWire {
    #[serde(default)]
    input_tokens: Option<i64>,
    #[serde(default)]
    output_tokens: Option<i64>,
    #[serde(default)]
    total_tokens: Option<i64>,
    #[serde(flatten)]
    cached: CachedInputWire,
}

impl From<DecisionsUsageWire> for DecisionsUsage {
    fn from(wire: DecisionsUsageWire) -> Self {
        Self {
            input_tokens: wire.input_tokens,
            cached_tokens: wire.cached.count(),
            output_tokens: wire.output_tokens,
            total_tokens: wire.total_tokens,
        }
    }
}

#[derive(Debug, Default, Deserialize)]
pub(crate) struct CachedInputWire {
    #[serde(default)]
    cached_tokens: Option<i64>,
    #[serde(default)]
    input_tokens_details: Option<CachedInputDetails>,
}

#[derive(Debug, Default, Deserialize)]
struct CachedInputDetails {
    #[serde(default)]
    cached_tokens: Option<i64>,
}

impl CachedInputWire {
    pub(crate) fn count(self) -> Option<i64> {
        self.cached_tokens.or(self
            .input_tokens_details
            .and_then(|details| details.cached_tokens))
    }
}

#[derive(Debug, Clone, PartialEq, Deserialize)]
#[serde(tag = "type", rename_all = "lowercase")]
pub enum WireAnswer {
    Predicate {
        #[serde(default)]
        name: Option<String>,
        probability: f64,
    },
    Choice {
        #[serde(default)]
        name: Option<String>,
        choice: WireValue,
        #[serde(default)]
        confidence: Option<f64>,
        #[serde(default)]
        probabilities: Vec<WireChoiceProbability>,
    },
    Score {
        #[serde(default)]
        name: Option<String>,
        score: f64,
        #[serde(default)]
        confidence: Option<f64>,
        #[serde(default)]
        probabilities: Vec<WireLevelProbability>,
    },
    Refusal {
        #[serde(default)]
        name: Option<String>,
    },
}

#[derive(Debug, Clone, PartialEq, Deserialize)]
#[serde(untagged)]
pub enum WireValue {
    Text(String),
    Flag(bool),
}

impl WireValue {
    pub fn as_text(&self) -> String {
        match self {
            Self::Text(text) => text.clone(),
            Self::Flag(flag) => flag.to_string(),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Deserialize)]
pub struct WireChoiceProbability {
    pub value: WireValue,
    pub probability: f64,
}

#[derive(Debug, Clone, PartialEq, Deserialize)]
pub struct WireLevelProbability {
    pub value: i64,
    #[serde(default)]
    pub label: Option<String>,
    pub probability: f64,
}
