use std::fmt;

use serde_json::{Map, Value};

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Adjustment {
    pub location: String,
    pub received: String,
    pub applied: String,
    pub reason: &'static str,
}

impl Adjustment {
    pub fn new(
        location: impl Into<String>,
        received: impl Into<String>,
        applied: impl Into<String>,
        reason: &'static str,
    ) -> Self {
        Self {
            location: location.into(),
            received: received.into(),
            applied: applied.into(),
            reason,
        }
    }
}

impl fmt::Display for Adjustment {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "Adjusted: `{}` {} \u{2192} {} ({}).",
            self.location, self.received, self.applied, self.reason
        )
    }
}

pub fn render(adjustments: &[Adjustment]) -> String {
    adjustments
        .iter()
        .map(ToString::to_string)
        .collect::<Vec<_>>()
        .join("\n")
}

pub fn with_summary(summary: String, adjustments: &[Adjustment]) -> String {
    if adjustments.is_empty() {
        summary
    } else {
        format!("{summary}\n{}", render(adjustments))
    }
}

pub fn with_rendered(summary: String, lines: &[String]) -> String {
    if lines.is_empty() {
        summary
    } else {
        format!("{summary}\n{}", lines.join("\n"))
    }
}

pub fn nearest<'a>(key: &str, valid: &[&'a str]) -> Option<&'a str> {
    ranked(key, valid).first().map(|(_, candidate)| *candidate)
}

pub fn unique_nearest<'a>(key: &str, valid: &[&'a str]) -> Option<&'a str> {
    let ranked = ranked(key, valid);
    match ranked.as_slice() {
        [(best, candidate), rest @ ..] if rest.first().is_none_or(|(next, _)| next > best) => {
            Some(*candidate)
        }
        _ => None,
    }
}

fn ranked<'a>(key: &str, valid: &[&'a str]) -> Vec<(usize, &'a str)> {
    let wanted = fold(key);
    let mut close: Vec<(usize, &'a str)> = valid
        .iter()
        .filter_map(|&candidate| {
            let distance = edit_distance(&wanted, &fold(candidate));
            (distance == 0 || (distance <= 2 && wanted.chars().count() >= 4))
                .then_some((distance, candidate))
        })
        .collect();
    close.sort_by_key(|(distance, _)| *distance);
    close
}

pub fn fold(key: &str) -> String {
    key.chars()
        .filter(|c| *c != '_' && *c != '-')
        .flat_map(char::to_lowercase)
        .collect()
}

const QUOTED_KEY: &str = "a key that is wholly one JSON string means the text it quotes";

pub fn unquoted_key(key: &str) -> Option<String> {
    if key.len() < 2 || !key.starts_with('"') || !key.ends_with('"') {
        return None;
    }
    serde_json::from_str::<String>(key)
        .ok()
        .filter(|meant| !meant.is_empty())
}

pub fn unquote_keys(value: &mut Value, location: &str) -> Vec<Adjustment> {
    let mut adjustments = Vec::new();
    unquote_into(value, location, &mut adjustments);
    adjustments
}

fn unquote_into(value: &mut Value, location: &str, adjustments: &mut Vec<Adjustment>) {
    match value {
        Value::Object(map) => {
            if map.keys().any(|key| unquoted_key(key).is_some()) {
                let colliding = collisions_in(map);
                for (key, child) in std::mem::take(map) {
                    let key = match unquoted_key(&key) {
                        Some(meant) if !colliding.iter().any(|(quoted, _)| *quoted == key) => {
                            adjustments.push(Adjustment::new(
                                location,
                                format!("`{key}`"),
                                format!("`{meant}`"),
                                QUOTED_KEY,
                            ));
                            meant
                        }
                        _ => key,
                    };
                    map.insert(key, child);
                }
            }
            for (key, child) in map.iter_mut() {
                unquote_into(child, &format!("{location}.{key}"), adjustments);
            }
        }
        Value::Array(items) => {
            for (index, item) in items.iter_mut().enumerate() {
                unquote_into(item, &format!("{location}[{index}]"), adjustments);
            }
        }
        _ => {}
    }
}

pub fn quoted_key_collisions(value: &Value, location: &str) -> Vec<String> {
    let mut found = Vec::new();
    collisions_into(value, location, &mut found);
    found
}

fn collisions_into(value: &Value, location: &str, found: &mut Vec<String>) {
    match value {
        Value::Object(map) => {
            for (quoted, meant) in collisions_in(map) {
                found.push(format!(
                    "`{location}` names one key two ways, `{meant}` and `{quoted}`; a key that is wholly one JSON string means the text it quotes, so keep one spelling"
                ));
            }
            for (key, child) in map {
                collisions_into(child, &format!("{location}.{key}"), found);
            }
        }
        Value::Array(items) => {
            for (index, item) in items.iter().enumerate() {
                collisions_into(item, &format!("{location}[{index}]"), found);
            }
        }
        _ => {}
    }
}

fn collisions_in(map: &Map<String, Value>) -> Vec<(String, String)> {
    map.keys()
        .filter_map(|key| {
            let meant = unquoted_key(key)?;
            let taken = map.contains_key(&meant)
                || map.keys().any(|other| {
                    other != key && unquoted_key(other).as_deref() == Some(meant.as_str())
                });
            taken.then(|| (key.clone(), meant))
        })
        .collect()
}

pub fn edit_distance(left: &str, right: &str) -> usize {
    let right: Vec<char> = right.chars().collect();
    let mut previous: Vec<usize> = (0..=right.len()).collect();
    for (i, l) in left.chars().enumerate() {
        let mut current = vec![i + 1; right.len() + 1];
        for (j, r) in right.iter().enumerate() {
            let substitution = previous[j] + usize::from(l != *r);
            current[j + 1] = substitution.min(previous[j + 1] + 1).min(current[j] + 1);
        }
        previous = current;
    }
    previous[right.len()]
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn an_adjustment_renders_as_one_line_naming_where_what_and_why() {
        let moved = Adjustment::new(
            "commands[0].executor",
            "inside an item",
            "beside `commands`",
            "one batch runs on one machine",
        );
        assert_eq!(
            moved.to_string(),
            "Adjusted: `commands[0].executor` inside an item \u{2192} beside `commands` (one batch runs on one machine)."
        );
        let second = Adjustment::new("payload", "`body`", "`note`", "r");
        assert_eq!(render(&[moved.clone(), second.clone()]).lines().count(), 2);
        assert_eq!(with_summary("Inserted x".into(), &[]), "Inserted x");
        assert_eq!(
            with_summary("Inserted x".into(), &[second]),
            "Inserted x\nAdjusted: `payload` `body` \u{2192} `note` (r)."
        );
    }

    #[test]
    fn nearest_folds_case_and_separators_and_stays_within_two_edits() {
        let keys = ["commit_msg", "stop_on_error", "waitFor"];
        assert_eq!(nearest("commitMsg", &keys), Some("commit_msg"));
        assert_eq!(nearest("stopOnError", &keys), Some("stop_on_error"));
        assert_eq!(nearest("wait_for", &keys), Some("waitFor"));
        assert_eq!(nearest("comit_msg", &keys), Some("commit_msg"));
        assert_eq!(nearest("cmd", &keys), None);
        assert_eq!(nearest("verbose", &keys), None);
    }

    #[test]
    fn unique_nearest_declines_a_tie() {
        assert_eq!(unique_nearest("note", &["notes", "nite"]), None);
        assert_eq!(unique_nearest("note", &["notes", "kind"]), Some("notes"));
        assert_eq!(unique_nearest("NOTE", &["notes", "note"]), Some("note"));
    }
}
