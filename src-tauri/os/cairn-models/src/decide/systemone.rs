use std::collections::BTreeMap;

use cairn_domain::decision::{
    choice_confidence, most_probable, score_confidence, DecisionAnswer, DecisionOption,
    DecisionQuestion, MeasuredBy, OptionProbability, QuestionKind, ScoreLevel,
};

use crate::interface::complete::CompletionError;
use crate::interface::decide::DecideError;
use crate::wire::systemone::wire::{SystemOneAnswer, SystemOneResponse};

fn invalid(text: String) -> DecideError {
    DecideError::Completion(CompletionError::InvalidResponse(text))
}

pub(super) fn answers(
    questions: &[DecisionQuestion],
    reply: SystemOneResponse,
    measured_by: MeasuredBy,
) -> Result<Vec<DecisionAnswer>, DecideError> {
    let mut answered = reply.answers;
    let answers = questions
        .iter()
        .map(|question| answer(question, answered.remove(&question.name), measured_by))
        .collect::<Result<Vec<_>, _>>()?;
    if let Some(stray) = answered.keys().next() {
        return Err(invalid(format!(
            "System One answered '{stray}', which was not asked"
        )));
    }
    Ok(answers)
}

fn refusal(question: &DecisionQuestion, reason: String, measured_by: MeasuredBy) -> DecisionAnswer {
    DecisionAnswer::Refusal {
        name: question.name.clone(),
        measured_by,
        reason: Some(reason),
    }
}

fn valid_legal_mass(legal_mass: Option<f64>) -> Option<f64> {
    legal_mass.filter(|mass| (0.0..=1.0).contains(mass))
}

fn answer(
    question: &DecisionQuestion,
    answer: Option<SystemOneAnswer>,
    measured_by: MeasuredBy,
) -> Result<DecisionAnswer, DecideError> {
    let name = question.name.clone();
    let Some(answer) = answer else {
        return Ok(refusal(
            question,
            "no answer came back for it".to_string(),
            measured_by,
        ));
    };
    match (&question.kind, answer) {
        (_, SystemOneAnswer::Refused { reason }) => Ok(refusal(question, reason, measured_by)),
        (_, SystemOneAnswer::Unrecognised(value)) => Ok(refusal(
            question,
            format!("it was answered in no shape Cairn recognises: {value}"),
            measured_by,
        )),
        (QuestionKind::Predicate, SystemOneAnswer::Noul { noul, legal_mass }) => {
            Ok(DecisionAnswer::Predicate {
                legal_mass: valid_legal_mass(legal_mass),
                name,
                measured_by,
                probability_yes: noul,
            })
        }
        (
            QuestionKind::Choice { options, .. },
            SystemOneAnswer::Choice {
                choice,
                legal_mass,
                confidence,
                probabilities,
            },
        ) => choice_answer(
            name,
            options,
            choice,
            confidence,
            probabilities,
            measured_by,
            legal_mass,
        ),
        (
            QuestionKind::Score { levels },
            SystemOneAnswer::Score {
                score,
                legal_mass,
                confidence,
                probabilities,
                ..
            },
        ) => score_answer(
            name,
            levels,
            score,
            confidence,
            probabilities,
            measured_by,
            legal_mass,
        ),
        (kind, answer) => Err(invalid(format!(
            "'{name}' is a {} question but was answered as {answer:?}",
            match kind {
                QuestionKind::Choice { .. } => "choice",
                QuestionKind::Predicate => "predicate",
                QuestionKind::Score { .. } => "score",
            }
        ))),
    }
}

fn choice_answer(
    name: String,
    options: &[DecisionOption],
    pick: String,
    confidence: Option<f64>,
    probabilities: BTreeMap<String, f64>,
    measured_by: MeasuredBy,
    legal_mass: Option<f64>,
) -> Result<DecisionAnswer, DecideError> {
    let declared = |value: &str| options.iter().any(|option| option.value == value);
    if !declared(&pick) {
        return Err(invalid(format!(
            "'{name}' was answered '{pick}', which is not one of its options"
        )));
    }
    if let Some(stray) = probabilities.keys().find(|value| !declared(value)) {
        return Err(invalid(format!(
            "'{name}' gave a probability for '{stray}', which is not one of its options"
        )));
    }
    let probabilities: Vec<OptionProbability> = options
        .iter()
        .filter_map(|option| {
            probabilities
                .get(&option.value)
                .map(|&probability| OptionProbability {
                    value: option.value.clone(),
                    probability,
                })
        })
        .collect();
    let confidence = confidence.or_else(|| {
        probabilities
            .iter()
            .find(|entry| entry.value == pick)
            .map(|entry| choice_confidence(entry.probability, options.len()))
    });
    Ok(DecisionAnswer::Choice {
        legal_mass: valid_legal_mass(legal_mass),
        name,
        measured_by,
        pick,
        confidence,
        probabilities,
    })
}

fn score_answer(
    name: String,
    levels: &[ScoreLevel],
    score: f64,
    confidence: Option<f64>,
    probabilities: BTreeMap<String, f64>,
    measured_by: MeasuredBy,
    legal_mass: Option<f64>,
) -> Result<DecisionAnswer, DecideError> {
    let mut by_level: Vec<Option<f64>> = vec![None; levels.len()];
    for (key, probability) in probabilities {
        let slot = key
            .parse::<usize>()
            .ok()
            .and_then(|index| by_level.get_mut(index))
            .ok_or_else(|| {
                invalid(format!(
                    "'{name}' gave a probability for level '{key}', and it has levels 0 to {}",
                    levels.len() - 1
                ))
            })?;
        *slot = Some(probability);
    }
    let dense: Vec<f64> = by_level.iter().map(|p| p.unwrap_or(0.0)).collect();
    let peak = if by_level.iter().any(Option::is_some) {
        most_probable(&dense)
    } else {
        None
    };
    let confidence = confidence.or_else(|| peak.map(|index| score_confidence(&dense, index)));
    let pick = match peak {
        Some(index) => levels[index].label.clone(),
        None => {
            let nearest = score.round().clamp(0.0, (levels.len() - 1) as f64);
            levels[nearest as usize].label.clone()
        }
    };
    let probabilities: Vec<OptionProbability> = levels
        .iter()
        .zip(by_level)
        .filter_map(|(level, probability)| {
            probability.map(|probability| OptionProbability {
                value: level.label.clone(),
                probability,
            })
        })
        .collect();
    Ok(DecisionAnswer::Score {
        legal_mass: valid_legal_mass(legal_mass),
        name,
        measured_by,
        score,
        pick,
        confidence,
        probabilities,
    })
}
