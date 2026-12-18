use std::sync::LazyLock;

use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

use crate::models::decision::{DecisionQuestion, OptionProbability, QuestionKind, ScoreLevel};
use cairn_core_base::security::prose_scrub::{scrub_prose, ScrubRefused};

const SPEC_JSON: &str = include_str!("size.v1.json");

pub const DESCRIPTION_CHAR_CAP: usize = 24_000;

#[derive(Debug, Deserialize)]
struct Spec {
    preamble: String,
    questions: Vec<SpecQuestion>,
}

// WHY: Serialization order is part of the question identity shared with the calibration benchmark.
#[derive(Debug, Clone, Deserialize, Serialize)]
struct SpecQuestion {
    name: String,
    #[serde(rename = "type")]
    kind: String,
    instructions: String,
    levels: Vec<SpecLevel>,
}

#[derive(Debug, Clone, Deserialize, Serialize)]
struct SpecLevel {
    label: String,
    description: String,
}

#[derive(Serialize)]
struct VersionView<'a> {
    preamble: &'a str,
    questions: &'a [SpecQuestion],
}

static SPEC: LazyLock<Spec> =
    LazyLock::new(|| serde_json::from_str(SPEC_JSON).expect("size.v1.json is valid"));

static VERSION: LazyLock<String> = LazyLock::new(|| {
    let view = VersionView {
        preamble: &SPEC.preamble,
        questions: &SPEC.questions,
    };
    let text = serde_json::to_string(&view).expect("the question spec serializes");
    sha256_hex(&text)[..12].to_string()
});

pub(crate) fn sha256_hex(text: &str) -> String {
    format!("{:x}", Sha256::digest(text.as_bytes()))
}

pub fn question_version() -> &'static str {
    &VERSION
}

pub fn preamble() -> &'static str {
    &SPEC.preamble
}

pub fn decision_questions() -> Vec<DecisionQuestion> {
    SPEC.questions
        .iter()
        .map(
            |SpecQuestion {
                 name,
                 instructions,
                 levels,
                 ..
             }| DecisionQuestion {
                adapter: None,
                name: name.clone(),
                instructions: instructions.clone(),
                kind: QuestionKind::Score {
                    levels: levels
                        .iter()
                        .map(|level| ScoreLevel {
                            label: level.label.clone(),
                            description: Some(level.description.clone()),
                        })
                        .collect(),
                },
            },
        )
        .collect()
}

pub fn question_names() -> Vec<&'static str> {
    SPEC.questions.iter().map(|q| q.name.as_str()).collect()
}

pub fn render_filing_text(title: &str, description: &str) -> String {
    let description = description.trim();
    let description = if description.chars().count() > DESCRIPTION_CHAR_CAP {
        let kept: String = description.chars().take(DESCRIPTION_CHAR_CAP).collect();
        format!("{kept}\n[... truncated]")
    } else if description.is_empty() {
        "(empty)".to_string()
    } else {
        description.to_string()
    };
    format!("Title: {}\n\nDescription:\n{description}", title.trim())
}

pub fn scrubbed_filing_text(title: &str, description: &str) -> Result<String, ScrubRefused> {
    scrub_prose(&render_filing_text(title, description))
}

pub fn render_input(text: &str) -> String {
    format!("{}\n\n{text}", preamble())
}

pub fn expected_score(probabilities: &[OptionProbability]) -> Option<f64> {
    let mut mass = 0.0;
    let mut total = 0.0;
    for p in probabilities {
        let Ok(value) = p.value.trim().parse::<f64>() else {
            continue;
        };
        if !value.is_finite() || !p.probability.is_finite() {
            continue;
        }
        mass += p.probability;
        total += value * p.probability;
    }
    (mass > 0.0).then(|| total / mass)
}
