use std::collections::BTreeMap;

use serde::{Deserialize, Deserializer};
use serde_json::Value;

use crate::decisions::wire::CachedInputWire;

#[derive(Debug, Clone, PartialEq, Deserialize)]
pub struct SystemOneResponse {
    #[serde(default)]
    pub model: Option<String>,
    pub answers: BTreeMap<String, SystemOneAnswer>,
    #[serde(default)]
    pub usage: Option<SystemOneUsage>,
}

#[derive(Debug, Clone, PartialEq, Deserialize)]
#[serde(from = "SystemOneUsageWire")]
pub struct SystemOneUsage {
    pub input_tokens: Option<i64>,
    pub cached_tokens: Option<i64>,
    pub output_tokens: Option<i64>,
    pub cost: Option<f64>,
}

// WHY: `CompletionError` derives `Eq` and JSON cannot carry NaN, so these
// `f64` fields compare totally.
impl Eq for SystemOneUsage {}

#[derive(Deserialize)]
struct SystemOneUsageWire {
    #[serde(default)]
    input_tokens: Option<i64>,
    #[serde(default)]
    output_tokens: Option<i64>,
    #[serde(default)]
    cost: Option<f64>,
    #[serde(flatten)]
    cached: CachedInputWire,
}

impl From<SystemOneUsageWire> for SystemOneUsage {
    fn from(wire: SystemOneUsageWire) -> Self {
        Self {
            input_tokens: wire.input_tokens,
            cached_tokens: wire.cached.count(),
            output_tokens: wire.output_tokens,
            cost: wire.cost,
        }
    }
}

#[derive(Debug, Clone, PartialEq)]
pub enum SystemOneAnswer {
    Noul {
        noul: f64,
        legal_mass: Option<f64>,
    },
    Choice {
        choice: String,
        legal_mass: Option<f64>,
        confidence: Option<f64>,
        probabilities: BTreeMap<String, f64>,
    },
    Score {
        score: f64,
        legal_mass: Option<f64>,
        confidence: Option<f64>,
        probabilities: BTreeMap<String, f64>,
        legend: BTreeMap<String, Value>,
    },
    Unrecognised(Value),
    Refused {
        reason: String,
    },
}

#[derive(Deserialize)]
#[serde(tag = "type", rename_all = "lowercase")]
enum Recognised {
    Noul {
        noul: f64,
        #[serde(default)]
        legal_mass: Option<f64>,
    },
    Choice {
        choice: String,
        #[serde(default)]
        legal_mass: Option<f64>,
        #[serde(default)]
        confidence: Option<f64>,
        #[serde(default)]
        probabilities: BTreeMap<String, f64>,
    },
    Score {
        score: f64,
        #[serde(default)]
        legal_mass: Option<f64>,
        #[serde(default)]
        confidence: Option<f64>,
        #[serde(default)]
        probabilities: BTreeMap<String, f64>,
        #[serde(default)]
        legend: BTreeMap<String, Value>,
    },
}

impl<'de> Deserialize<'de> for SystemOneAnswer {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        let value = Value::deserialize(deserializer)?;
        Ok(match Recognised::deserialize(&value) {
            Ok(Recognised::Noul { noul, legal_mass }) => Self::Noul { noul, legal_mass },
            Ok(Recognised::Choice {
                choice,
                legal_mass,
                confidence,
                probabilities,
            }) => Self::Choice {
                choice,
                legal_mass,
                confidence,
                probabilities,
            },
            Ok(Recognised::Score {
                score,
                legal_mass,
                confidence,
                probabilities,
                legend,
            }) => Self::Score {
                score,
                legal_mass,
                confidence,
                probabilities,
                legend,
            },
            Err(_) => Self::Unrecognised(value),
        })
    }
}
