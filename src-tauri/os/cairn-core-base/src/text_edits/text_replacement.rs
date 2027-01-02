use cairn_common::adjustment::Adjustment;

use super::syntax::Syntax;
use super::text_match::{self, Searched};
use super::wildcard::{self, WildcardError};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FieldNoun {
    Column,
    Field,
}

impl FieldNoun {
    fn as_str(self) -> &'static str {
        match self {
            Self::Column => "column",
            Self::Field => "field",
        }
    }

    fn only_one_containing(self) -> &'static str {
        match self {
            Self::Column => "the only column containing old_string",
            Self::Field => "the only field containing old_string",
        }
    }

    fn every_one_containing(self) -> &'static str {
        match self {
            Self::Column => {
                "replace_all was set and no field named, so every column containing old_string was edited"
            }
            Self::Field => {
                "replace_all was set and no field named, so every field containing old_string was edited"
            }
        }
    }
}

pub struct FieldSearch<'a> {
    pub noun: FieldNoun,
    pub owner: &'a str,
    pub default: Option<&'a str>,
    pub texts: &'a [(&'a str, Option<&'a str>)],
}

#[derive(Debug)]
pub struct EditedField {
    pub name: String,
    pub replaced: String,
    pub matches: usize,
}

#[derive(Debug)]
pub struct FieldsEdited {
    pub fields: Vec<EditedField>,
    pub adjustment: Option<Adjustment>,
}

impl FieldsEdited {
    pub fn replaced_summary(&self) -> Option<String> {
        let [first, rest @ ..] = self.fields.as_slice() else {
            return None;
        };
        if rest.is_empty() {
            return None;
        }
        let plural = if first.matches == 1 {
            "match"
        } else {
            "matches"
        };
        let mut parts = vec![format!("{} {plural} in `{}`", first.matches, first.name)];
        parts.extend(
            rest.iter()
                .map(|field| format!("{} in `{}`", field.matches, field.name)),
        );
        let last = parts.pop().unwrap_or_default();
        Some(format!("Replaced {} and {last}.", parts.join(", ")))
    }
}

#[derive(Debug, Clone, Copy)]
pub struct TextReplacement<'a> {
    pub old: &'a str,
    pub new: &'a str,
    pub replace_all: bool,
}

impl<'a> TextReplacement<'a> {
    pub fn requested(payload: &serde_json::Value) -> bool {
        payload
            .as_object()
            .is_some_and(|obj| obj.contains_key("old_string") || obj.contains_key("new_string"))
    }

    pub fn from_payload(payload: &'a serde_json::Value) -> Result<Option<Self>, String> {
        if !Self::requested(payload) {
            return Ok(None);
        }
        let string_key = |key: &str| {
            payload.get(key).and_then(|value| value.as_str()).ok_or_else(|| {
                format!(
                    "payload.{key} must be a string; a text replacement sends {{old_string, new_string, replace_all?}}"
                )
            })
        };
        let old = string_key("old_string")?;
        let new = string_key("new_string")?;
        let replace_all = match payload.get("replace_all") {
            None | Some(serde_json::Value::Null) => false,
            Some(value) => value
                .as_bool()
                .ok_or_else(|| "payload.replace_all must be a boolean".to_string())?,
        };
        Ok(Some(Self {
            old,
            new,
            replace_all,
        }))
    }

    pub fn occurs_in(&self, current: &str) -> bool {
        match wildcard::parse_wildcard(self.old) {
            // WHY: callers pick which text to edit by this answer, so a repeated head counts as
            // present; calling it absent would move the edit to another text instead of refusing.
            Some(anchors) => matches!(
                wildcard::wildcard_span(current, &anchors, Syntax::Neutral),
                Ok(_) | Err(WildcardError::AmbiguousHead { .. })
            ),
            None => current.contains(wildcard::unescape_literal(self.old).as_str()),
        }
    }

    pub fn apply(&self, current: &str) -> Result<String, String> {
        self.apply_checked(current, Syntax::Neutral, |_| Ok(()))
    }

    pub fn apply_checked(
        &self,
        current: &str,
        syntax: Syntax,
        check_size: impl FnOnce(usize) -> Result<(), String>,
    ) -> Result<String, String> {
        if let Some(anchors) = wildcard::parse_wildcard(self.old) {
            let span = wildcard::wildcard_span(current, &anchors, syntax)
                .map_err(|e| format!("Wildcard edit failed: {e}"))?;
            let size = (current.len() - span.len()).saturating_add(self.new.len());
            check_size(size)?;
            return Ok(format!(
                "{}{}{}",
                &current[..span.start],
                self.new,
                &current[span.end..]
            ));
        }

        let literal_old = wildcard::unescape_literal(self.old);
        let matches = current.matches(literal_old.as_str()).count();
        if matches == 0 {
            return Err(text_match::not_found(
                &literal_old,
                self.new,
                &[Searched::whole(current)],
            ));
        }

        if matches > 1 && !self.replace_all {
            return Err(format!(
                "old_string matched {matches} times; use replace_all:true or make old_string more specific"
            ));
        }

        let size = (current.len() - literal_old.len() * matches)
            .saturating_add(self.new.len().saturating_mul(matches));
        check_size(size)?;
        let mut result = String::with_capacity(size);
        let mut end = 0;
        for (start, matched) in current.match_indices(literal_old.as_str()) {
            result.push_str(&current[end..start]);
            result.push_str(self.new);
            end = start + matched.len();
        }
        result.push_str(&current[end..]);
        Ok(result)
    }

    fn replaced_count(&self, current: &str) -> usize {
        match wildcard::parse_wildcard(self.old) {
            Some(_) => 1,
            None if self.replace_all => current
                .matches(wildcard::unescape_literal(self.old).as_str())
                .count(),
            None => 1,
        }
    }

    fn edit_field(&self, name: &str, current: &str) -> Result<EditedField, String> {
        Ok(EditedField {
            name: name.to_string(),
            replaced: self.apply(current)?,
            matches: self.replaced_count(current),
        })
    }

    pub fn apply_where_found(&self, search: &FieldSearch<'_>) -> Result<FieldsEdited, String> {
        if let Some(default) = search.default {
            let text = search
                .texts
                .iter()
                .find(|(name, _)| *name == default)
                .and_then(|(_, text)| *text);
            if let Some(text) = text.filter(|text| self.occurs_in(text)) {
                return Ok(FieldsEdited {
                    fields: vec![self.edit_field(default, text)?],
                    adjustment: None,
                });
            }
        }
        let found: Vec<(&str, &str)> = search
            .texts
            .iter()
            .filter(|(name, _)| Some(*name) != search.default)
            .filter_map(|(name, text)| Some((*name, (*text)?)))
            .filter(|(_, text)| self.occurs_in(text))
            .collect();
        let noun = search.noun.as_str();
        let owner = search.owner;
        let received = match search.default {
            Some(default) => format!("absent (`{default}` by default)"),
            None => "absent".to_string(),
        };
        match found.as_slice() {
            [(name, text)] => Ok(FieldsEdited {
                fields: vec![self.edit_field(name, text)?],
                adjustment: Some(Adjustment::new(
                    "payload.field",
                    received,
                    format!("`{name}`"),
                    search.noun.only_one_containing(),
                )),
            }),
            [] => Err(self.matched_nowhere(search)),
            _ if self.replace_all => {
                let fields = found
                    .iter()
                    .map(|(name, text)| self.edit_field(name, text))
                    .collect::<Result<Vec<_>, _>>()?;
                let mut names: Vec<String> =
                    found.iter().map(|(name, _)| format!("`{name}`")).collect();
                let last = names.pop().unwrap_or_default();
                Ok(FieldsEdited {
                    fields,
                    adjustment: Some(Adjustment::new(
                        "payload.field",
                        received,
                        format!("{} and {last}", names.join(", ")),
                        search.noun.every_one_containing(),
                    )),
                })
            }
            [(first, _), ..] => {
                let matched: Vec<&str> = found.iter().map(|(name, _)| *name).collect();
                Err(format!(
                    "old_string occurs in more than one {noun} of {owner}: {}. Name the one to edit with payload.field, e.g. field:\"{first}\"",
                    matched.join(", ")
                ))
            }
        }
    }

    fn matched_nowhere(&self, search: &FieldSearch<'_>) -> String {
        let noun = search.noun.as_str();
        let mut message = match wildcard::parse_wildcard(self.old) {
            None => {
                let texts: Vec<Searched<'_>> = search
                    .texts
                    .iter()
                    .filter_map(|(name, text)| {
                        Some(Searched {
                            name: Some(name),
                            text: (*text)?,
                        })
                    })
                    .collect();
                text_match::not_found(&wildcard::unescape_literal(self.old), self.new, &texts)
            }
            Some(anchors) => {
                let head = anchors[0].trim_end();
                let partial: Vec<String> = search
                    .texts
                    .iter()
                    .filter_map(|(name, text)| Some((*name, (*text)?)))
                    .filter(|(_, text)| text.contains(head))
                    .filter_map(|(name, text)| {
                        let error = wildcard::wildcard_span(text, &anchors, Syntax::Neutral).err()?;
                        Some(format!(
                            "\nIn `{name}` the head anchor was found, but the edit did not resolve: {error}"
                        ))
                    })
                    .collect();
                if partial.is_empty() {
                    format!(
                        "Wildcard edit failed: no {noun} contains the head anchor (the text before the first `~~*~~`).\nSearching for:\n{head}"
                    )
                } else {
                    format!("Wildcard edit failed.{}", partial.concat())
                }
            }
        };
        let searched: Vec<&str> = search.texts.iter().map(|(name, _)| *name).collect();
        message.push_str(&format!(
            "\nSearched every text {noun} of {}: {}; old_string matched in none of them.",
            search.owner,
            searched.join(", ")
        ));
        message
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn edit<'a>(old: &'a str, new: &'a str) -> TextReplacement<'a> {
        TextReplacement {
            old,
            new,
            replace_all: false,
        }
    }

    fn search<'a>(
        default: Option<&'a str>,
        texts: &'a [(&'a str, Option<&'a str>)],
    ) -> FieldSearch<'a> {
        FieldSearch {
            noun: FieldNoun::Field,
            owner: "this issue",
            default,
            texts,
        }
    }

    #[test]
    fn the_default_takes_an_edit_it_contains_even_when_another_field_does() {
        let texts = [
            ("description", Some("shared body")),
            ("title", Some("shared title")),
        ];
        let chosen = edit("shared", "one")
            .apply_where_found(&search(Some("description"), &texts))
            .unwrap();
        assert_eq!(chosen.fields.len(), 1);
        assert_eq!(chosen.fields[0].name, "description");
        assert_eq!(chosen.fields[0].replaced, "one body");
        assert!(chosen.adjustment.is_none());
    }

    #[test]
    fn a_default_miss_falls_back_to_the_one_field_containing_old_string() {
        let texts = [("description", Some("body")), ("title", Some("Old title"))];
        let chosen = edit("Old", "New")
            .apply_where_found(&search(Some("description"), &texts))
            .unwrap();
        assert_eq!(chosen.fields[0].name, "title");
        assert_eq!(chosen.fields[0].replaced, "New title");
        assert_eq!(
            chosen.adjustment.unwrap().to_string(),
            "Adjusted: `payload.field` absent (`description` by default) \u{2192} `title` (the only field containing old_string)."
        );
    }

    #[test]
    fn several_fallback_fields_are_refused_by_name() {
        let texts = [
            ("content", Some("x")),
            ("summary", Some("stale")),
            ("title", Some("stale")),
        ];
        let refusal = edit("stale", "fresh")
            .apply_where_found(&search(Some("content"), &texts))
            .unwrap_err();
        assert!(
            refusal.contains(
                "old_string occurs in more than one field of this issue: summary, title."
            ),
            "{refusal}"
        );
    }

    #[test]
    fn replace_all_edits_every_fallback_field_containing_old_string() {
        let texts = [
            ("content", Some("x")),
            ("summary", Some("stale, stale")),
            ("title", Some("stale")),
        ];
        let edited = TextReplacement {
            old: "stale",
            new: "fresh",
            replace_all: true,
        }
        .apply_where_found(&search(Some("content"), &texts))
        .unwrap();
        let fields: Vec<(&str, &str, usize)> = edited
            .fields
            .iter()
            .map(|field| (field.name.as_str(), field.replaced.as_str(), field.matches))
            .collect();
        assert_eq!(
            fields,
            [("summary", "fresh, fresh", 2), ("title", "fresh", 1)]
        );
        assert_eq!(
            edited.replaced_summary().as_deref(),
            Some("Replaced 2 matches in `summary` and 1 in `title`.")
        );
        assert_eq!(
            edited.adjustment.unwrap().to_string(),
            "Adjusted: `payload.field` absent (`content` by default) \u{2192} `summary` and `title` (replace_all was set and no field named, so every field containing old_string was edited)."
        );
    }

    #[test]
    fn a_literal_found_nowhere_names_every_field_searched() {
        let texts = [("description", Some("body")), ("title", Some("title"))];
        let refusal = edit("absent", "x")
            .apply_where_found(&search(Some("description"), &texts))
            .unwrap_err();
        assert!(refusal.starts_with("old_string not found"), "{refusal}");
        assert!(
            refusal.contains(
                "Searched every text field of this issue: description, title; old_string matched in none of them."
            ),
            "{refusal}"
        );
    }

    #[test]
    fn a_repeated_wildcard_head_is_refused_instead_of_editing_another_field() {
        let texts = [
            ("description", Some("head a tail, head b tail")),
            ("title", Some("head c tail")),
        ];
        for replace_all in [false, true] {
            let refusal = TextReplacement {
                old: "head~~*~~tail",
                new: "x",
                replace_all,
            }
            .apply_where_found(&search(Some("description"), &texts))
            .unwrap_err();
            assert!(
                refusal.starts_with("Wildcard edit failed: Head anchor matched 2 times"),
                "{refusal}"
            );
        }
    }

    #[test]
    fn replace_all_edits_every_field_a_unique_wildcard_head_matches() {
        let texts = [
            ("summary", Some("head a tail")),
            ("title", Some("head b tail!")),
        ];
        let edited = TextReplacement {
            old: "head~~*~~tail",
            new: "x",
            replace_all: true,
        }
        .apply_where_found(&search(None, &texts))
        .unwrap();
        let replaced: Vec<&str> = edited
            .fields
            .iter()
            .map(|field| field.replaced.as_str())
            .collect();
        assert_eq!(replaced, ["x", "x!"]);
    }

    #[test]
    fn a_wildcard_found_nowhere_names_the_field_whose_head_anchor_matched() {
        let texts = [
            ("description", Some("unrelated")),
            ("title", Some("head only")),
        ];
        let refusal = edit("head~~*~~tail", "x")
            .apply_where_found(&search(Some("description"), &texts))
            .unwrap_err();
        assert!(
            refusal.contains("In `title` the head anchor was found, but the edit did not resolve: Tail anchor not found"),
            "{refusal}"
        );
        assert!(!refusal.contains("In `description`"), "{refusal}");
        assert!(
            refusal.contains("old_string matched in none of them."),
            "{refusal}"
        );

        let refusal = edit("nowhere~~*~~tail", "x")
            .apply_where_found(&search(Some("description"), &texts))
            .unwrap_err();
        assert!(
            refusal.starts_with("Wildcard edit failed: no field contains the head anchor"),
            "{refusal}"
        );
    }
}
