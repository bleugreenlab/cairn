use cairn_domain::decision::{
    choice_confidence, most_probable, score_confidence, DecisionAnswer, DecisionQuestion,
    MeasuredBy, OptionProbability, QuestionKind,
};
use cairn_models_types::catalog::Wire;
use serde_json::{json, Value};

use crate::interface::decide::DecideError;
use crate::wire::openai_compat::wire::ChatResponse;

pub(super) const TOP_LOGPROBS: usize = 20;

const SYSTEM: &str = "You answer one question about the input. Reply with exactly one of the \
offered labels and nothing else.";

pub(super) struct Ask<'a> {
    model: &'a str,
    question: &'a DecisionQuestion,
    labels: Vec<String>,
    prompt: String,
}

#[derive(Debug, PartialEq)]
pub(super) enum Unmeasured {
    MissingLogprobs,
    NotAnswering { began: String },
}

impl<'a> Ask<'a> {
    pub(super) fn new(
        model: &'a str,
        input: &str,
        question: &'a DecisionQuestion,
    ) -> Result<Self, DecideError> {
        if let Some(problem) =
            super::unmeasurable(std::slice::from_ref(question), Wire::OpenAiChatCompletions)
                .into_iter()
                .next()
        {
            return Err(DecideError::Unmeasurable(problem));
        }
        let values = question.answer_values();
        let labels: Vec<String> = match question.kind {
            QuestionKind::Predicate => vec!["Yes".into(), "No".into()],
            _ => (0..values.len())
                .map(|index| char::from(b'A' + index as u8).to_string())
                .collect(),
        };
        let mut prompt = format!("{input}\n\n---\nQuestion: {}\n", question.instructions);
        match &question.kind {
            QuestionKind::Predicate => prompt.push_str("\nReply with only Yes or No."),
            QuestionKind::Choice { options, .. } => {
                prompt.push_str("\nOptions:\n");
                for (label, option) in labels.iter().zip(options) {
                    prompt.push_str(&format!("{label}. {}", option.value));
                    if let Some(description) = &option.description {
                        prompt.push_str(&format!(": {description}"));
                    }
                    prompt.push('\n');
                }
                prompt.push_str("\nReply with only the letter of the best option.");
            }
            QuestionKind::Score { levels } => {
                prompt.push_str("\nLevels, lowest first:\n");
                for (label, level) in labels.iter().zip(levels) {
                    prompt.push_str(&format!("{label}. {}", level.label));
                    if let Some(description) = &level.description {
                        prompt.push_str(&format!(": {description}"));
                    }
                    prompt.push('\n');
                }
                prompt.push_str("\nReply with only the letter of the level that fits best.");
            }
        }
        Ok(Self {
            model,
            question,
            labels,
            prompt,
        })
    }

    pub(super) fn body(&self) -> Value {
        json!({
            "model": self.model,
            "messages": [
                {"role": "system", "content": SYSTEM},
                {"role": "user", "content": self.prompt},
            ],
            "max_tokens": 1,
            "temperature": 0,
            "logprobs": true,
            "top_logprobs": TOP_LOGPROBS,
            "stream": false,
            "reasoning_effort": "none",
            "chat_template_kwargs": {"enable_thinking": false},
        })
    }

    pub(super) fn answer(&self, reply: &ChatResponse) -> Result<DecisionAnswer, Unmeasured> {
        let choice = reply.choices.first().ok_or(Unmeasured::MissingLogprobs)?;
        let first = choice
            .logprobs
            .as_ref()
            .and_then(|logprobs| logprobs.content.as_ref())
            .and_then(|content| content.first())
            .ok_or(Unmeasured::MissingLogprobs)?;
        if first.top_logprobs.is_empty() {
            return Err(Unmeasured::MissingLogprobs);
        }
        let not_answering = || Unmeasured::NotAnswering {
            began: first.token.trim().to_string(),
        };
        let reasoned = choice
            .message
            .reasoning
            .as_ref()
            .is_some_and(|reasoning| !reasoning.text().trim().is_empty());
        if reasoned || self.label_index(&first.token).is_none() {
            return Err(not_answering());
        }
        let mut mass = vec![0.0_f64; self.labels.len()];
        for alternative in &first.top_logprobs {
            if let Some(index) = self.label_index(&alternative.token) {
                mass[index] += alternative.logprob.exp();
            }
        }
        let name = self.question.name.clone();
        let measured_by = MeasuredBy::Logprobs;
        let total: f64 = mass.iter().sum();
        if !total.is_finite() || total <= 0.0 {
            return Err(not_answering());
        }
        let legal_mass = Some(total.clamp(0.0, 1.0));
        let normalized: Vec<f64> = mass.iter().map(|mass| mass / total).collect();
        let values = self.question.answer_values();
        let probabilities: Vec<OptionProbability> = values
            .iter()
            .zip(&normalized)
            .map(|(value, probability)| OptionProbability {
                value: value.to_string(),
                probability: *probability,
            })
            .collect();
        let best = most_probable(&normalized).expect("a question has at least one answer");
        let best_probability = normalized[best];
        Ok(match &self.question.kind {
            QuestionKind::Predicate => DecisionAnswer::Predicate {
                legal_mass,
                name,
                measured_by,
                probability_yes: probabilities[0].probability,
            },
            QuestionKind::Choice { .. } => DecisionAnswer::Choice {
                legal_mass,
                name,
                measured_by,
                pick: probabilities[best].value.clone(),
                confidence: Some(choice_confidence(best_probability, values.len())),
                probabilities,
            },
            QuestionKind::Score { .. } => DecisionAnswer::Score {
                legal_mass,
                name,
                measured_by,
                score: probabilities
                    .iter()
                    .enumerate()
                    .map(|(index, entry)| index as f64 * entry.probability)
                    .sum(),
                pick: probabilities[best].value.clone(),
                confidence: Some(score_confidence(&normalized, best)),
                probabilities,
            },
        })
    }

    fn label_index(&self, token: &str) -> Option<usize> {
        let spelled = token
            .trim()
            .trim_matches(|c: char| matches!(c, '(' | ')' | '.' | ':' | '*' | '"' | '\''))
            .to_lowercase();
        if spelled.is_empty() {
            return None;
        }
        self.labels
            .iter()
            .position(|label| label.to_lowercase() == spelled)
    }
}
