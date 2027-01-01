use cairn_uri::{parse_uri, CairnResource};
use serde_json::Value;

use super::ANSWERS_PREFIX;
use crate::models::decision::{DecisionOption, DecisionQuestion, QuestionKind};

pub const OUTCOMES: &[&str] = &[
    "admitted",
    "below_threshold",
    "refused",
    "unanswerable",
    "failed",
];

pub const MEASURED_BY: &[&str] = &["native", "logprobs"];

#[derive(Debug, Clone, PartialEq)]
pub enum AnswerValues {
    Number,
    Bool,
    Closed(Vec<String>),
    Any,
}

#[derive(Debug, Clone, PartialEq)]
pub struct AnswerField {
    pub key: String,
    pub values: AnswerValues,
    pub list: bool,
    pub address: bool,
}

pub fn split_answer_key(key: &str) -> Option<(&str, &str)> {
    key.strip_prefix(ANSWERS_PREFIX)?
        .split_once('.')
        .filter(|(question, rest)| !question.is_empty() && !rest.is_empty())
}

#[doc(hidden)]
pub fn is_message_target(value: &str) -> bool {
    parse_uri(value).is_some_and(|resource| {
        matches!(
            resource,
            CairnResource::Project { .. } | CairnResource::Issue { .. }
        ) || cairn_uri::thread_root(&resource).is_some()
    })
}

pub fn choice_options(question: &DecisionQuestion) -> Option<&[DecisionOption]> {
    match &question.kind {
        QuestionKind::Choice { options, .. } => Some(options),
        _ => None,
    }
}

pub fn answer_vocabulary(question: &DecisionQuestion) -> Vec<AnswerField> {
    let key = |rest: &str| format!("{ANSWERS_PREFIX}{}.{rest}", question.name);
    let closed =
        |values: &[&str]| AnswerValues::Closed(values.iter().map(|v| v.to_string()).collect());
    let sourced = question.option_source().is_some();
    let answers = if sourced {
        AnswerValues::Any
    } else {
        closed(&question.answer_values())
    };
    let options = choice_options(question);
    let picks_are_addresses = options.is_some_and(|options| {
        !options.is_empty()
            && options
                .iter()
                .all(|option| is_message_target(&option.value))
    });
    let field = |rest: &str, values: AnswerValues, list: bool, address: bool| AnswerField {
        key: key(rest),
        values,
        list,
        address,
    };
    let mut fields = vec![
        field("outcome", closed(OUTCOMES), false, false),
        field("refused", AnswerValues::Bool, false, false),
        field("pick", answers.clone(), false, picks_are_addresses),
        field("picks", answers.clone(), true, picks_are_addresses),
        field("reason", AnswerValues::Any, false, false),
        field("citation", AnswerValues::Any, false, false),
        field("citations", AnswerValues::Any, true, false),
    ];
    if options.is_some_and(|options| sourced || options.iter().any(|o| o.address.is_some())) {
        fields.push(field("address", AnswerValues::Any, false, true));
        fields.push(field("addresses", AnswerValues::Any, true, true));
    }
    fields.push(field("confidence", AnswerValues::Number, false, false));
    fields.push(field("measuredBy", closed(MEASURED_BY), false, false));
    if sourced {
        fields.push(field("probability.*", AnswerValues::Number, false, false));
    } else {
        for value in question.answer_values() {
            fields.push(field(
                &format!("probability.{value}"),
                AnswerValues::Number,
                false,
                false,
            ));
        }
    }
    if matches!(question.kind, QuestionKind::Score { .. }) {
        fields.push(field("score", AnswerValues::Number, false, false));
    }
    fields
}

pub fn answer_field(question: &DecisionQuestion, rest: &str) -> Result<AnswerField, String> {
    let vocabulary = answer_vocabulary(question);
    let prefix = format!("{ANSWERS_PREFIX}{}.", question.name);
    if let Some(field) = vocabulary
        .iter()
        .find(|field| field.key.strip_prefix(&prefix) == Some(rest))
    {
        return Ok(field.clone());
    }
    if let Some(value) = rest.strip_prefix("probability.") {
        if question.option_source().is_some() && !value.is_empty() {
            return Ok(AnswerField {
                key: format!("{ANSWERS_PREFIX}{}.{rest}", question.name),
                values: AnswerValues::Number,
                list: false,
                address: false,
            });
        }
        return Err(format!(
            "question '{}' has no answer '{value}'; it answers {}",
            question.name,
            question.answer_values().join(", ")
        ));
    }
    let known: Vec<&str> = vocabulary
        .iter()
        .filter_map(|field| field.key.strip_prefix(&prefix))
        .collect();
    Err(format!(
        "question '{}' has no answer field '{rest}'; it has {}",
        question.name,
        known.join(", ")
    ))
}

pub fn check_clause_value(field: &AnswerField, value: &Value) -> Result<(), String> {
    let key = &field.key;
    if let Value::Object(_) = value {
        return match field.values {
            AnswerValues::Number => Ok(()),
            _ => Err(format!(
                "'{key}' is not a number, so it cannot be compared with gt, gte, lt, or lte"
            )),
        };
    }
    let items: Vec<&Value> = match value {
        Value::Array(items) => items.iter().collect(),
        value => vec![value],
    };
    for item in items {
        match &field.values {
            AnswerValues::Number if !item.is_number() => {
                return Err(format!("'{key}' is a number, not {item}"))
            }
            AnswerValues::Bool if !item.is_boolean() => {
                return Err(format!("'{key}' is true or false, not {item}"))
            }
            AnswerValues::Closed(values)
                if !item
                    .as_str()
                    .is_some_and(|item| values.iter().any(|v| v == item)) =>
            {
                return Err(format!(
                    "'{key}' is one of {}, not {item}",
                    values.join(", ")
                ))
            }
            AnswerValues::Any if !item.is_string() => {
                return Err(format!("'{key}' is a string, not {item}"))
            }
            _ => {}
        }
    }
    Ok(())
}
