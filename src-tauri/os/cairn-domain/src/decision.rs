use std::collections::HashSet;
use std::fmt;

use cairn_models_types::usage::{BillingUnit, Charge, MeteredUsage};
use serde::{Deserialize, Serialize};

pub const MAX_CHOICE_OPTIONS: usize = 255;
pub const MIN_SCORE_LEVELS: usize = 2;
pub const MAX_SCORE_LEVELS: usize = 10;

pub const PORT_QUESTION_NAME: &str = "route";

pub const MAX_TOP_K: usize = 5;

pub use cairn_models_types::decision::MeasuredBy;

#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct DecisionOption {
    pub value: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub description: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub address: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub revision: Option<String>,
}

impl DecisionOption {
    pub fn new(value: impl Into<String>, description: Option<String>) -> Self {
        Self {
            value: value.into(),
            description,
            ..Self::default()
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum OptionSource {
    CharteredThreads,
}

impl OptionSource {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::CharteredThreads => "chartered_threads",
        }
    }
}

impl fmt::Display for OptionSource {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ScoreLevel {
    pub label: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub description: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "lowercase")]
pub enum QuestionKind {
    #[serde(rename_all = "camelCase")]
    Choice {
        #[serde(default, skip_serializing_if = "Vec::is_empty")]
        options: Vec<DecisionOption>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        source: Option<OptionSource>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        top_k: Option<u8>,
    },
    Predicate,
    Score {
        levels: Vec<ScoreLevel>,
    },
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct DecisionQuestion {
    pub name: String,
    pub instructions: String,
    #[serde(flatten)]
    pub kind: QuestionKind,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub adapter: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct SegmentSource {
    pub content: String,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub path: String,
}

impl DecisionQuestion {
    pub fn port_choice(instructions: &str, ports: &[String]) -> Self {
        Self::choice(
            PORT_QUESTION_NAME,
            instructions,
            ports
                .iter()
                .map(|port| DecisionOption::new(port.clone(), None))
                .collect(),
        )
    }

    pub fn choice(
        name: impl Into<String>,
        instructions: impl Into<String>,
        options: Vec<DecisionOption>,
    ) -> Self {
        Self {
            name: name.into(),
            instructions: instructions.into(),
            kind: QuestionKind::Choice {
                options,
                source: None,
                top_k: None,
            },
            adapter: None,
        }
    }

    pub fn top_k(&self) -> usize {
        match &self.kind {
            QuestionKind::Choice {
                top_k: Some(top_k), ..
            } => usize::from(*top_k).max(1),
            _ => 1,
        }
    }

    pub fn option_source(&self) -> Option<OptionSource> {
        match &self.kind {
            QuestionKind::Choice { source, .. } => *source,
            _ => None,
        }
    }

    pub fn answer_values(&self) -> Vec<&str> {
        match &self.kind {
            QuestionKind::Choice { options, .. } => {
                options.iter().map(|option| option.value.as_str()).collect()
            }
            QuestionKind::Predicate => vec!["yes", "no"],
            QuestionKind::Score { levels } => {
                levels.iter().map(|level| level.label.as_str()).collect()
            }
        }
    }
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Serialize, Deserialize)]
pub struct Thresholds {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub native: Option<f64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub logprobs: Option<f64>,
}

impl Thresholds {
    pub fn is_empty(&self) -> bool {
        self.native.is_none() && self.logprobs.is_none()
    }

    pub fn for_method(&self, method: MeasuredBy) -> Option<f64> {
        match method {
            MeasuredBy::Native => self.native,
            MeasuredBy::Logprobs => self.logprobs,
        }
    }

    pub fn admit<'a>(&self, answer: &'a DecisionAnswer) -> Result<&'a str, Abstention> {
        let Some(pick) = answer.pick() else {
            return Err(Abstention::Refused {
                question: answer.name().to_string(),
                reason: answer.refusal_reason().map(str::to_string),
            });
        };
        let method = answer.measured_by();
        if let Some(threshold) = self.for_method(method) {
            match answer.confidence() {
                Some(confidence) if confidence >= threshold => {}
                confidence => {
                    return Err(Abstention::BelowThreshold {
                        question: answer.name().to_string(),
                        pick: pick.to_string(),
                        confidence,
                        threshold,
                        measured_by: method,
                    })
                }
            }
        }
        Ok(pick)
    }

    pub fn admit_top<'a>(
        &self,
        answer: &'a DecisionAnswer,
        declared: &[&str],
        k: usize,
    ) -> Result<Vec<&'a str>, Abstention> {
        let first = self.admit(answer)?;
        let mut admitted = vec![first];
        let DecisionAnswer::Choice { probabilities, .. } = answer else {
            return Ok(admitted);
        };
        let rank = |value: &str| {
            declared
                .iter()
                .position(|declared| *declared == value)
                .unwrap_or(usize::MAX)
        };
        let mut ranked: Vec<&OptionProbability> = probabilities
            .iter()
            .filter(|option| option.value != first)
            .collect();
        ranked.sort_by(|a, b| {
            b.probability
                .total_cmp(&a.probability)
                .then_with(|| rank(&a.value).cmp(&rank(&b.value)))
        });
        let floor = self.for_method(answer.measured_by());
        for option in ranked {
            if admitted.len() >= k {
                break;
            }
            let confidence = choice_confidence(option.probability, declared.len());
            let clears = match floor {
                Some(floor) => confidence >= floor,
                None => confidence > 0.0,
            };
            if !clears {
                break;
            }
            admitted.push(option.value.as_str());
        }
        Ok(admitted)
    }
}

#[derive(Debug, Clone, PartialEq)]
pub enum Abstention {
    Refused {
        question: String,
        reason: Option<String>,
    },
    BelowThreshold {
        question: String,
        pick: String,
        confidence: Option<f64>,
        threshold: f64,
        measured_by: MeasuredBy,
    },
}

impl fmt::Display for Abstention {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Refused { question, reason } => {
                write!(f, "the model refused to answer '{question}'")?;
                match reason {
                    Some(reason) => write!(f, ": {reason}"),
                    None => Ok(()),
                }
            }
            Self::BelowThreshold {
                question,
                pick,
                confidence: Some(confidence),
                threshold,
                measured_by,
            } => write!(
                f,
                "'{question}' picked '{pick}' with {measured_by} confidence {confidence:.2}, below the {measured_by} threshold {threshold:.2}"
            ),
            Self::BelowThreshold {
                question,
                pick,
                confidence: None,
                threshold,
                measured_by,
            } => write!(
                f,
                "'{question}' picked '{pick}' but reported no confidence, so the {measured_by} threshold {threshold:.2} cannot be shown to hold"
            ),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct OptionProbability {
    pub value: String,
    pub probability: f64,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "lowercase")]
pub enum DecisionAnswer {
    #[serde(rename_all = "camelCase")]
    Choice {
        name: String,
        measured_by: MeasuredBy,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        legal_mass: Option<f64>,
        pick: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        confidence: Option<f64>,
        #[serde(default, skip_serializing_if = "Vec::is_empty")]
        probabilities: Vec<OptionProbability>,
    },
    #[serde(rename_all = "camelCase")]
    Predicate {
        name: String,
        measured_by: MeasuredBy,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        legal_mass: Option<f64>,
        probability_yes: f64,
    },
    #[serde(rename_all = "camelCase")]
    Score {
        name: String,
        measured_by: MeasuredBy,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        legal_mass: Option<f64>,
        score: f64,
        pick: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        confidence: Option<f64>,
        #[serde(default, skip_serializing_if = "Vec::is_empty")]
        probabilities: Vec<OptionProbability>,
    },
    #[serde(rename_all = "camelCase")]
    Refusal {
        name: String,
        measured_by: MeasuredBy,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        reason: Option<String>,
    },
}

impl DecisionAnswer {
    pub fn legal_mass(&self) -> Option<f64> {
        match self {
            Self::Choice { legal_mass, .. }
            | Self::Predicate { legal_mass, .. }
            | Self::Score { legal_mass, .. } => *legal_mass,
            Self::Refusal { .. } => None,
        }
    }

    pub fn name(&self) -> &str {
        match self {
            Self::Choice { name, .. }
            | Self::Predicate { name, .. }
            | Self::Score { name, .. }
            | Self::Refusal { name, .. } => name,
        }
    }

    pub fn measured_by(&self) -> MeasuredBy {
        match self {
            Self::Choice { measured_by, .. }
            | Self::Predicate { measured_by, .. }
            | Self::Score { measured_by, .. }
            | Self::Refusal { measured_by, .. } => *measured_by,
        }
    }

    pub fn pick(&self) -> Option<&str> {
        match self {
            Self::Choice { pick, .. } | Self::Score { pick, .. } => Some(pick),
            Self::Predicate {
                probability_yes, ..
            } => Some(if *probability_yes >= 0.5 { "yes" } else { "no" }),
            Self::Refusal { .. } => None,
        }
    }

    pub fn confidence(&self) -> Option<f64> {
        match self {
            Self::Choice { confidence, .. } | Self::Score { confidence, .. } => *confidence,
            Self::Predicate {
                probability_yes, ..
            } => Some(predicate_confidence(*probability_yes)),
            Self::Refusal { .. } => None,
        }
    }

    pub fn is_refusal(&self) -> bool {
        matches!(self, Self::Refusal { .. })
    }

    fn refusal_reason(&self) -> Option<&str> {
        match self {
            Self::Refusal { reason, .. } => reason.as_deref(),
            _ => None,
        }
    }
}

// WHY: the first declared option wins a tie, and every route must pick through this:
// a score's confidence depends on which tied peak is the pick.
pub fn most_probable(probabilities: &[f64]) -> Option<usize> {
    probabilities
        .iter()
        .enumerate()
        .fold(
            None,
            |best: Option<(usize, f64)>, (index, &probability)| match best {
                Some((_, peak)) if peak.total_cmp(&probability).is_ge() => best,
                _ => Some((index, probability)),
            },
        )
        .map(|(index, _)| index)
}

pub fn choice_confidence(pick_probability: f64, declared_options: usize) -> f64 {
    if declared_options <= 1 {
        return 1.0;
    }
    let even = 1.0 / declared_options as f64;
    ((pick_probability - even) / (1.0 - even)).clamp(0.0, 1.0)
}

pub fn score_confidence(level_probabilities: &[f64], pick: usize) -> f64 {
    let levels = level_probabilities.len();
    if levels <= 1 {
        return 1.0;
    }
    let spread: f64 = level_probabilities
        .iter()
        .enumerate()
        .map(|(level, probability)| probability * level.abs_diff(pick) as f64)
        .sum();
    (1.0 - spread / even_spread_mean_distance(levels)).clamp(0.0, 1.0)
}

fn even_spread_mean_distance(levels: usize) -> f64 {
    let middle = (levels - 1) as f64 / 2.0;
    (0..levels)
        .map(|level| (level as f64 - middle).abs())
        .sum::<f64>()
        / levels as f64
}

pub fn predicate_confidence(probability_yes: f64) -> f64 {
    choice_confidence(probability_yes.max(1.0 - probability_yes), 2)
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(into = "DecisionRecord", from = "DecisionRecord")]
pub struct Decision {
    pub provider: String,
    pub model: String,
    pub answers: Vec<DecisionAnswer>,
    // WHY: the provider's whole-prompt figure; usage's meters split it for pricing and
    // cannot give back a total that was never sent, or one below its cache reads.
    pub prompt_tokens: Option<i64>,
    pub usage: MeteredUsage,
}

impl Decision {
    pub fn answer(&self, name: &str) -> Option<&DecisionAnswer> {
        self.answers.iter().find(|answer| answer.name() == name)
    }

    pub fn input_tokens(&self) -> Option<i64> {
        self.prompt_tokens
    }

    pub fn cached_input_tokens(&self) -> Option<i64> {
        self.usage
            .quantity(Charge::CacheRead, BillingUnit::Tokens)
            .map(|tokens| i64::try_from(tokens).unwrap_or(i64::MAX))
    }

    pub fn cost_usd(&self) -> Option<f64> {
        self.usage.cost_usd
    }
}

pub fn decision_usage(
    prompt_tokens: Option<i64>,
    cached_input_tokens: Option<i64>,
    cost_usd: Option<f64>,
) -> MeteredUsage {
    let count = |tokens: Option<i64>| tokens.and_then(|tokens| u64::try_from(tokens).ok());
    MeteredUsage::from_prompt(
        count(prompt_tokens),
        count(cached_input_tokens),
        None,
        cost_usd,
    )
}

#[derive(Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
struct DecisionRecord {
    provider: String,
    model: String,
    answers: Vec<DecisionAnswer>,
    #[serde(default)]
    input_tokens: Option<i64>,
    #[serde(default)]
    cached_input_tokens: Option<i64>,
    // WHY: written only when the priced input cannot be rebuilt from the totals (a
    // decision over requests that reported unevenly); stored records depend on it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    uncached_input_tokens: Option<i64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    cost: Option<f64>,
}

fn input_meter(usage: &MeteredUsage) -> Option<u64> {
    usage.quantity(Charge::Input, BillingUnit::Tokens)
}

impl From<Decision> for DecisionRecord {
    fn from(decision: Decision) -> Self {
        let input_tokens = decision.input_tokens();
        let cached_input_tokens = decision.cached_input_tokens();
        let priced = input_meter(&decision.usage);
        let rebuilt = input_meter(&decision_usage(input_tokens, cached_input_tokens, None));
        Self {
            input_tokens,
            cached_input_tokens,
            uncached_input_tokens: (priced != rebuilt)
                .then(|| priced.map(|tokens| i64::try_from(tokens).unwrap_or(i64::MAX)))
                .flatten(),
            cost: decision.cost_usd(),
            provider: decision.provider,
            model: decision.model,
            answers: decision.answers,
        }
    }
}

impl From<DecisionRecord> for Decision {
    fn from(record: DecisionRecord) -> Self {
        Self {
            provider: record.provider,
            model: record.model,
            answers: record.answers,
            prompt_tokens: record.input_tokens,
            usage: match record.uncached_input_tokens {
                Some(uncached) => decision_usage(
                    Some(uncached.saturating_add(record.cached_input_tokens.unwrap_or(0))),
                    record.cached_input_tokens,
                    record.cost,
                ),
                None => {
                    decision_usage(record.input_tokens, record.cached_input_tokens, record.cost)
                }
            },
        }
    }
}

#[derive(Debug, Clone, PartialEq)]
pub enum DecisionFailure {
    Unanswerable(String),
    NotReady(String),
    Failed(String),
}

impl std::fmt::Display for DecisionFailure {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Unanswerable(text) | Self::NotReady(text) | Self::Failed(text) => {
                f.write_str(text)
            }
        }
    }
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct DecisionNode {
    pub questions: Vec<DecisionQuestion>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub models: Option<Vec<crate::allotment::AllotmentEntry>>,
    #[serde(default, skip_serializing_if = "Thresholds::is_empty")]
    pub thresholds: Thresholds,
}

impl DecisionNode {
    pub fn port_choice(
        question: &str,
        ports: &[String],
        models: Option<Vec<crate::allotment::AllotmentEntry>>,
    ) -> Self {
        Self {
            questions: vec![DecisionQuestion::port_choice(question, ports)],
            models,
            thresholds: Thresholds::default(),
        }
    }

    pub fn port_question(&self) -> Result<(&DecisionQuestion, &[DecisionOption]), String> {
        match self.questions.as_slice() {
            [question] => match &question.kind {
                QuestionKind::Choice {
                    source: Some(source),
                    ..
                } => Err(format!(
                    "a recipe decision node routes to the ports it lists, and '{}' draws its options from {source}",
                    question.name
                )),
                QuestionKind::Choice {
                    top_k: Some(top_k), ..
                } if *top_k > 1 => Err(format!(
                    "a recipe decision node routes to one port, and '{}' admits up to {top_k} picks",
                    question.name
                )),
                QuestionKind::Choice { options, .. } => Ok((question, options)),
                _ => Err(format!(
                    "a recipe decision node routes on one choice question, and '{}' is not a choice",
                    question.name
                )),
            },
            [] => Err("a decision node needs a question".to_string()),
            _ => Err(format!(
                "a recipe decision node routes on exactly one choice question; this one has {}",
                self.questions.len()
            )),
        }
    }

    pub fn ports(&self) -> Vec<String> {
        self.port_question()
            .map(|(_, options)| options.iter().map(|option| option.value.clone()).collect())
            .unwrap_or_default()
    }

    pub fn problems(&self) -> Vec<String> {
        let mut problems = questions_problems(&self.questions, Form::Authored);
        for (method, value) in [
            (MeasuredBy::Native, self.thresholds.native),
            (MeasuredBy::Logprobs, self.thresholds.logprobs),
        ] {
            if let Some(value) = value {
                if !(0.0..=1.0).contains(&value) {
                    problems.push(format!(
                        "the {method} threshold must be between 0 and 1, not {value}"
                    ));
                }
            }
        }
        problems
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Form {
    Authored,
    Asked,
}

pub fn question_problems(questions: &[DecisionQuestion]) -> Vec<String> {
    questions_problems(questions, Form::Asked)
}

fn questions_problems(questions: &[DecisionQuestion], form: Form) -> Vec<String> {
    {
        let mut problems = Vec::new();
        if questions.is_empty() {
            problems.push("a decision needs at least one question".to_string());
        }
        let mut names = HashSet::new();
        for question in questions {
            let name = question.name.as_str();
            if name.is_empty() {
                problems.push("every decision question needs a name".to_string());
            } else if !name
                .chars()
                .all(|c| c.is_ascii_alphanumeric() || c == '_' || c == '-')
            {
                problems.push(format!(
                    "question name '{name}' may use only letters, digits, '_' and '-', since answers are bound as answers.<name>"
                ));
            } else if !names.insert(name) {
                problems.push(format!("question name '{name}' is used twice"));
            }
            if question.instructions.trim().is_empty() {
                problems.push(format!("question '{name}' has no instructions"));
            }
            if question
                .adapter
                .as_deref()
                .is_some_and(|adapter| adapter.trim().is_empty())
            {
                problems.push(format!(
                    "question '{name}' names an empty adapter; name one the server lists, or leave it out"
                ));
            }
            match &question.kind {
                QuestionKind::Choice {
                    options,
                    source,
                    top_k,
                } => {
                    match source {
                        Some(source) if !options.is_empty() => problems.push(format!(
                            "choice question '{name}' declares both options and a source ({source}); give one or the other"
                        )),
                        Some(source) if form == Form::Asked => problems.push(format!(
                            "choice question '{name}' draws its options from {source}, which must be resolved before it is asked"
                        )),
                        Some(_) => {}
                        None => {
                            if options.is_empty() || options.len() > MAX_CHOICE_OPTIONS {
                                problems.push(format!(
                                    "choice question '{name}' needs between 1 and {MAX_CHOICE_OPTIONS} options, not {}",
                                    options.len()
                                ));
                            }
                        }
                    }
                    if let Some(top_k) = top_k {
                        let top_k = usize::from(*top_k);
                        if !(1..=MAX_TOP_K).contains(&top_k) {
                            problems.push(format!(
                                "choice question '{name}' may admit between 1 and {MAX_TOP_K} picks (topK), not {top_k}"
                            ));
                        } else if form == Form::Authored
                            && source.is_none()
                            && !options.is_empty()
                            && top_k > options.len()
                        {
                            problems.push(format!(
                                "choice question '{name}' admits up to {top_k} picks but lists only {} options",
                                options.len()
                            ));
                        }
                    }
                    let mut seen = HashSet::new();
                    for option in options {
                        if option.value.trim().is_empty() {
                            problems.push(format!("choice question '{name}' has an empty option"));
                        } else if !seen.insert(option.value.as_str()) {
                            problems.push(format!(
                                "choice question '{name}' offers '{}' twice",
                                option.value
                            ));
                        }
                    }
                }
                QuestionKind::Predicate => {}
                QuestionKind::Score { levels } => {
                    if levels.len() < MIN_SCORE_LEVELS || levels.len() > MAX_SCORE_LEVELS {
                        problems.push(format!(
                            "score question '{name}' needs between {MIN_SCORE_LEVELS} and {MAX_SCORE_LEVELS} levels, not {}",
                            levels.len()
                        ));
                    }
                    let mut seen = HashSet::new();
                    for level in levels {
                        if level.label.trim().is_empty() {
                            problems
                                .push(format!("score question '{name}' has an unlabelled level"));
                        } else if !seen.insert(level.label.as_str()) {
                            problems.push(format!(
                                "score question '{name}' has the level '{}' twice",
                                level.label
                            ));
                        }
                    }
                }
            }
        }
        problems
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn ports(names: &[&str]) -> Vec<String> {
        names.iter().map(|name| name.to_string()).collect()
    }

    #[test]
    fn a_question_serializes_with_its_kind_beside_its_name() {
        let question = DecisionQuestion::port_choice("Ship it?", &ports(&["yes", "no"]));
        assert_eq!(
            serde_json::to_value(&question).unwrap(),
            json!({
                "name": "route",
                "instructions": "Ship it?",
                "type": "choice",
                "options": [{"value": "yes"}, {"value": "no"}]
            })
        );
        let score: DecisionQuestion = serde_json::from_value(json!({
            "name": "urgency",
            "instructions": "How urgent?",
            "type": "score",
            "levels": [{"label": "low"}, {"label": "high", "description": "page someone"}]
        }))
        .unwrap();
        assert_eq!(score.answer_values(), vec!["low", "high"]);
    }

    #[test]
    fn a_refusal_round_trips_as_its_own_answer_with_no_pick() {
        let refusal = DecisionAnswer::Refusal {
            name: "route".into(),
            measured_by: MeasuredBy::Native,
            reason: None,
        };
        let value = serde_json::to_value(&refusal).unwrap();
        assert_eq!(
            value,
            json!({"type": "refusal", "name": "route", "measuredBy": "native"})
        );
        let back: DecisionAnswer = serde_json::from_value(value).unwrap();
        assert!(back.is_refusal());
        assert_eq!(back.pick(), None);
        assert_eq!(back.confidence(), None);
        assert_eq!(back.legal_mass(), None);
    }

    #[test]
    fn legal_mass_round_trips_only_when_present() {
        let legacy = [
            json!({"type": "choice", "name": "q", "measuredBy": "native", "pick": "a"}),
            json!({"type": "predicate", "name": "q", "measuredBy": "native", "probabilityYes": 0.7}),
            json!({"type": "score", "name": "q", "measuredBy": "native", "score": 0.5, "pick": "low"}),
        ];
        for payload in legacy {
            for legal_mass in [None, Some(0.0), Some(0.75)] {
                let mut payload = payload.clone();
                if let Some(legal_mass) = legal_mass {
                    payload["legalMass"] = json!(legal_mass);
                }
                let answer: DecisionAnswer = serde_json::from_value(payload.clone()).unwrap();
                assert_eq!(answer.legal_mass(), legal_mass);
                assert_eq!(serde_json::to_value(answer).unwrap(), payload);
            }
        }
    }

    #[test]
    fn a_predicate_picks_by_its_probability_of_yes() {
        let answer = DecisionAnswer::Predicate {
            legal_mass: None,
            name: "urgent".into(),
            measured_by: MeasuredBy::Logprobs,
            probability_yes: 0.2,
        };
        assert_eq!(answer.pick(), Some("no"));
        assert!((answer.confidence().unwrap() - 0.6).abs() < 1e-12);
        assert_eq!(
            serde_json::to_value(&answer).unwrap()["probabilityYes"],
            json!(0.2)
        );
    }

    fn close(actual: f64, expected: f64) -> bool {
        (actual - expected).abs() < 1e-9
    }

    #[test]
    fn choice_confidence_is_zero_at_an_even_split_and_one_at_certainty() {
        for options in [2, 3, 4, 10] {
            let even = 1.0 / options as f64;
            assert!(close(choice_confidence(even, options), 0.0), "{options}");
            assert!(close(choice_confidence(1.0, options), 1.0), "{options}");
        }
        assert_eq!(choice_confidence(1.0, 1), 1.0);
    }

    #[test]
    fn score_confidence_charges_distance_from_the_picked_level() {
        assert!(close(score_confidence(&[0.0, 0.5, 0.5], 1), 0.25));
        assert!(close(score_confidence(&[0.5, 0.0, 0.5], 0), 0.0));
        assert!(close(score_confidence(&[0.0, 0.0, 1.0], 2), 1.0));
        assert_eq!(score_confidence(&[0.2; 5], 0), 0.0);
    }

    #[test]
    fn the_most_probable_answer_is_the_first_of_a_tie() {
        let tied = [0.4, 0.4, 0.2];
        assert_eq!(most_probable(&tied), Some(0));
        assert!(close(score_confidence(&tied, 0), 0.0));
        assert!(close(score_confidence(&tied, 1), 0.1));
        assert_eq!(most_probable(&[0.1, 0.2, 0.7]), Some(2));
        assert_eq!(most_probable(&[]), None);
    }

    #[test]
    fn the_formulas_reproduce_the_providers_published_values() {
        let round = |value: f64| (value * 100.0).round() / 100.0;
        assert_eq!(round(choice_confidence(0.95, 4)), 0.93);
        assert_eq!(round(score_confidence(&[0.1, 0.7, 0.2], 1)), 0.55);
        assert!((score_confidence(&[0.0, 0.57, 0.43], 1) - 0.355).abs() < 1e-9);
    }

    fn choice(pick: &str, confidence: Option<f64>, measured_by: MeasuredBy) -> DecisionAnswer {
        DecisionAnswer::Choice {
            legal_mass: None,
            name: "route".into(),
            measured_by,
            pick: pick.into(),
            confidence,
            probabilities: vec![],
        }
    }

    #[test]
    fn thresholds_are_keyed_by_how_the_answer_was_measured() {
        let thresholds = Thresholds {
            native: Some(0.7),
            logprobs: Some(0.9),
        };
        assert_eq!(
            thresholds.admit(&choice("yes", Some(0.8), MeasuredBy::Native)),
            Ok("yes")
        );
        thresholds
            .admit(&choice("yes", Some(0.8), MeasuredBy::Logprobs))
            .unwrap_err();
        assert_eq!(
            Thresholds::default().admit(&choice("no", None, MeasuredBy::Native)),
            Ok("no")
        );
        assert!(thresholds
            .admit(&choice("no", None, MeasuredBy::Native))
            .unwrap_err()
            .to_string()
            .contains("reported no confidence"));
    }

    #[test]
    fn a_multi_question_node_is_valid_but_not_a_port_choice() {
        let node = DecisionNode {
            questions: vec![
                DecisionQuestion::port_choice("Where?", &ports(&["a", "b"])),
                DecisionQuestion {
                    adapter: None,
                    name: "urgent".into(),
                    instructions: "Urgent?".into(),
                    kind: QuestionKind::Predicate,
                },
            ],
            models: None,
            thresholds: Thresholds::default(),
        };
        assert!(node.problems().is_empty());
        assert!(node.port_question().unwrap_err().contains("exactly one"));
        assert!(node.ports().is_empty());
    }

    fn sourced(top_k: Option<u8>) -> DecisionQuestion {
        DecisionQuestion {
            adapter: None,
            name: "thread".into(),
            instructions: "Which thread owns this?".into(),
            kind: QuestionKind::Choice {
                options: vec![],
                source: Some(OptionSource::CharteredThreads),
                top_k,
            },
        }
    }

    fn spread(pick: &str, probabilities: &[(&str, f64)]) -> DecisionAnswer {
        DecisionAnswer::Choice {
            legal_mass: None,
            name: "thread".into(),
            measured_by: MeasuredBy::Native,
            pick: pick.into(),
            confidence: probabilities
                .iter()
                .find(|(value, _)| *value == pick)
                .map(|(_, p)| choice_confidence(*p, probabilities.len())),
            probabilities: probabilities
                .iter()
                .map(|(value, probability)| OptionProbability {
                    value: value.to_string(),
                    probability: *probability,
                })
                .collect(),
        }
    }

    #[test]
    fn admit_top_admits_runner_ups_while_they_clear_the_floor() {
        let declared = ["a", "b", "c", "d"];
        let answer = spread("a", &[("a", 0.5), ("b", 0.4), ("c", 0.1), ("d", 0.0)]);
        let floor = Thresholds {
            native: Some(0.15),
            logprobs: None,
        };
        assert_eq!(floor.admit_top(&answer, &declared, 3), Ok(vec!["a", "b"]));
        let strict = Thresholds {
            native: Some(0.3),
            logprobs: None,
        };
        assert_eq!(strict.admit_top(&answer, &declared, 3), Ok(vec!["a"]));
        assert_eq!(
            Thresholds::default().admit_top(&answer, &declared, 5),
            Ok(vec!["a", "b"])
        );
        assert_eq!(
            Thresholds::default().admit_top(&answer, &declared, 1),
            Ok(vec!["a"])
        );
    }

    #[test]
    fn admit_top_breaks_ties_in_declared_order_and_needs_probabilities() {
        let declared = ["a", "b", "c", "d", "e"];
        let tied = spread("a", &[("c", 0.3), ("b", 0.3), ("a", 0.4)]);
        assert_eq!(
            Thresholds::default().admit_top(&tied, &declared, 2),
            Ok(vec!["a", "b"])
        );
        let bare = choice("a", Some(0.9), MeasuredBy::Native);
        assert_eq!(
            Thresholds::default().admit_top(&bare, &declared, 3),
            Ok(vec!["a"])
        );
    }

    #[test]
    fn admit_top_never_admits_a_refusal_or_a_pick_below_threshold() {
        let refusal = DecisionAnswer::Refusal {
            name: "thread".into(),
            measured_by: MeasuredBy::Native,
            reason: None,
        };
        assert!(matches!(
            Thresholds::default().admit_top(&refusal, &["a"], 3),
            Err(Abstention::Refused { .. })
        ));
        let weak = spread("a", &[("a", 0.3), ("b", 0.3), ("c", 0.4)]);
        let floor = Thresholds {
            native: Some(0.5),
            logprobs: None,
        };
        assert!(matches!(
            floor.admit_top(&weak, &["a", "b", "c"], 3),
            Err(Abstention::BelowThreshold { .. })
        ));
    }

    #[test]
    fn a_sourced_choice_is_valid_as_authored_but_cannot_be_asked() {
        let node = DecisionNode {
            questions: vec![sourced(Some(2))],
            models: None,
            thresholds: Thresholds::default(),
        };
        assert!(node.problems().is_empty(), "{:?}", node.problems());
        assert!(node
            .port_question()
            .unwrap_err()
            .contains("chartered_threads"));
    }

    #[test]
    fn options_and_a_source_together_and_top_k_out_of_range_are_refused() {
        let mut both = sourced(None);
        if let QuestionKind::Choice { options, .. } = &mut both.kind {
            options.push(DecisionOption::new("devops", None));
        }
        let node = DecisionNode {
            questions: vec![both],
            models: None,
            thresholds: Thresholds::default(),
        };
        assert!(node.problems()[0].contains("both options and a source"));

        for (top_k, expected) in [
            (0, "between 1 and 5 picks (topK), not 0"),
            (6, "between 1 and 5 picks (topK), not 6"),
        ] {
            let node = DecisionNode {
                questions: vec![sourced(Some(top_k))],
                models: None,
                thresholds: Thresholds::default(),
            };
            assert!(
                node.problems()[0].contains(expected),
                "{:?}",
                node.problems()
            );
        }
        let mut listed = DecisionQuestion::port_choice("Where?", &ports(&["a", "b"]));
        if let QuestionKind::Choice { top_k, .. } = &mut listed.kind {
            *top_k = Some(3);
        }
        let node = DecisionNode {
            questions: vec![listed],
            models: None,
            thresholds: Thresholds::default(),
        };
        assert!(node.problems()[0].contains("lists only 2 options"));
        assert!(node.port_question().unwrap_err().contains("up to 3 picks"));
    }

    #[test]
    fn source_top_k_and_option_addresses_round_trip_and_old_json_still_reads() {
        let question = sourced(Some(2));
        let value = serde_json::to_value(&question).unwrap();
        assert_eq!(
            value,
            json!({
                "name": "thread",
                "instructions": "Which thread owns this?",
                "type": "choice",
                "source": "chartered_threads",
                "topK": 2
            })
        );
        assert_eq!(
            serde_json::from_value::<DecisionQuestion>(value).unwrap(),
            question
        );
        let old: DecisionQuestion = serde_json::from_value(json!({
            "name": "route", "instructions": "x", "type": "choice",
            "options": [{"value": "yes"}]
        }))
        .unwrap();
        assert_eq!(old.top_k(), 1);
        assert_eq!(old.option_source(), None);
        let option = DecisionOption {
            value: "devops".into(),
            description: None,
            address: Some("cairn://p/cairn/t/devops".into()),
            revision: Some("0123456789ab".into()),
        };
        let value = serde_json::to_value(&option).unwrap();
        assert_eq!(
            value,
            json!({"value": "devops", "address": "cairn://p/cairn/t/devops", "revision": "0123456789ab"})
        );
        assert_eq!(
            serde_json::from_value::<DecisionOption>(value).unwrap(),
            option
        );
    }

    #[test]
    fn a_decision_record_serializes_for_the_consumer_row() {
        let decision = Decision {
            provider: "custom:acc_1".into(),
            model: "jev".into(),
            answers: vec![choice("yes", Some(0.9), MeasuredBy::Native)],
            prompt_tokens: Some(96),
            usage: decision_usage(Some(96), None, Some(0.000004)),
        };
        assert_eq!(decision.input_tokens(), Some(96));
        assert_eq!(decision.cached_input_tokens(), None);
        assert_eq!(decision.cost_usd(), Some(0.000004));
        let value = serde_json::to_value(&decision).unwrap();
        assert_eq!(value["inputTokens"], json!(96));
        assert_eq!(value["cachedInputTokens"], json!(null));
        assert_eq!(value["cost"], json!(0.000004));
        assert!(value.get("usage").is_none(), "{value}");
        let older: Decision = serde_json::from_value(json!({
            "provider": "custom:acc_1", "model": "jev", "answers": [], "inputTokens": 40
        }))
        .unwrap();
        assert_eq!(older.input_tokens(), Some(40));
        assert_eq!(older.cached_input_tokens(), None);
        assert_eq!(older.cost_usd(), None);
        assert_eq!(value["answers"][0]["measuredBy"], json!("native"));
        let back: Decision = serde_json::from_value(value).unwrap();
        assert_eq!(
            back.answer("route").and_then(DecisionAnswer::pick),
            Some("yes")
        );
    }

    #[test]
    fn a_decision_record_reports_the_cached_part_of_its_whole_prompt() {
        let decision = |cached| Decision {
            provider: "omlx".into(),
            model: "jev".into(),
            answers: vec![],
            prompt_tokens: Some(1000),
            usage: decision_usage(Some(1000), cached, None),
        };
        let cached = decision(Some(300));
        assert_eq!(cached.input_tokens(), Some(1000));
        assert_eq!(cached.cached_input_tokens(), Some(300));
        assert_eq!(
            cached.usage.quantity(Charge::Input, BillingUnit::Tokens),
            Some(700)
        );
        let value = serde_json::to_value(&cached).unwrap();
        assert_eq!(value["inputTokens"], json!(1000));
        assert_eq!(value["cachedInputTokens"], json!(300));
        assert!(value.get("uncachedInputTokens").is_none(), "{value}");
        assert_eq!(serde_json::from_value::<Decision>(value).unwrap(), cached);

        let zero = serde_json::to_value(decision(Some(0))).unwrap();
        assert_eq!(zero["cachedInputTokens"], json!(0));
        assert_eq!(
            serde_json::from_value::<Decision>(zero)
                .unwrap()
                .cached_input_tokens(),
            Some(0)
        );

        let unreported = Decision {
            prompt_tokens: None,
            usage: MeteredUsage::default(),
            ..decision(None)
        };
        let value = serde_json::to_value(&unreported).unwrap();
        assert_eq!(value["inputTokens"], json!(null));
        assert_eq!(value["cachedInputTokens"], json!(null));
    }

    #[test]
    fn partial_usage_round_trips_as_the_provider_reported_it() {
        let decision = |prompt, cached| Decision {
            provider: "omlx".into(),
            model: "jev".into(),
            answers: vec![],
            prompt_tokens: prompt,
            usage: decision_usage(prompt, cached, None),
        };
        for (prompt, cached) in [(None, Some(300)), (Some(100), Some(120))] {
            let fresh = decision(prompt, cached);
            let value = serde_json::to_value(&fresh).unwrap();
            assert_eq!(value["inputTokens"], json!(prompt), "{value}");
            assert_eq!(value["cachedInputTokens"], json!(cached), "{value}");
            assert_eq!(serde_json::from_value::<Decision>(value).unwrap(), fresh);
        }
        assert_eq!(
            decision(None, Some(300))
                .usage
                .quantity(Charge::Input, BillingUnit::Tokens),
            None,
            "no input is invented"
        );
    }

    #[test]
    fn a_split_the_totals_cannot_rebuild_is_kept_in_the_record() {
        let uneven = Decision {
            provider: "openrouter".into(),
            model: "reflex".into(),
            answers: vec![],
            prompt_tokens: Some(100),
            usage: decision_usage(Some(100), None, None).combine(decision_usage(
                None,
                Some(60),
                None,
            )),
        };
        let value = serde_json::to_value(&uneven).unwrap();
        assert_eq!(value["inputTokens"], json!(100));
        assert_eq!(value["cachedInputTokens"], json!(60));
        assert_eq!(value["uncachedInputTokens"], json!(100));
        let back = serde_json::from_value::<Decision>(value).unwrap();
        assert_eq!(
            back.usage.quantity(Charge::Input, BillingUnit::Tokens),
            Some(100)
        );
        assert_eq!(back, uneven);
    }
}
