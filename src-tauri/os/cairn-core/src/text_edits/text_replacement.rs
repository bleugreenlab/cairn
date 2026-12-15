//! In-place text replacement: the `{old_string, new_string, replace_all?}`
//! edit that artifact, recipe and issue patches all accept.
//!
//! Each caller decides WHICH text the edit applies to (an artifact field, a
//! recipe's YAML source, an issue's description or title); this module owns the
//! operation itself, so every target matches, refuses and explains a miss or an
//! ambiguous match the same way; a miss is explained by
//! [`crate::text_edits::text_match`], which file patches share. When the caller names no field and the target
//! has several, [`TextReplacement::apply_where_found`] is the one rule that
//! chooses among them.

use cairn_common::adjustment::Adjustment;

use super::text_match::{self, Searched};
use super::wildcard;

/// What a [`FieldSearch`]'s candidates are called in its reply.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FieldNoun {
    /// A thread-database row's text columns.
    Column,
    /// An issue's or an artifact's text fields.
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

/// The texts an edit that names no `field` may land in.
pub struct FieldSearch<'a> {
    pub noun: FieldNoun,
    /// Whose fields these are, as a refusal names them: "`briefs`", "this issue".
    pub owner: &'a str,
    /// The field the edit means whenever old_string occurs in it. `None` when
    /// the target has no default and every candidate is searched alike.
    pub default: Option<&'a str>,
    /// Every candidate's name and current text (`None` where it holds none).
    pub texts: &'a [(&'a str, Option<&'a str>)],
}

/// One field an edit landed in.
#[derive(Debug)]
pub struct EditedField {
    pub name: String,
    /// The field's whole new text.
    pub replaced: String,
    /// How many matches of old_string were replaced in it.
    pub matches: usize,
}

/// Where [`TextReplacement::apply_where_found`] put an edit: one field, or,
/// for a `replace_all` found in several, each of them in search order.
#[derive(Debug)]
pub struct FieldsEdited {
    pub fields: Vec<EditedField>,
    /// Present when the fields were found by searching rather than being the
    /// default, so the reply can say where the edit went.
    pub adjustment: Option<Adjustment>,
}

impl FieldsEdited {
    /// `Replaced 3 matches in `note` and 1 in `refs`.` when the edit landed in
    /// more than one field; `None` for one, whose count the caller asked for.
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

/// One requested replacement, borrowed from the payload that carried it.
#[derive(Debug, Clone, Copy)]
pub struct TextReplacement<'a> {
    pub old: &'a str,
    pub new: &'a str,
    pub replace_all: bool,
}

impl<'a> TextReplacement<'a> {
    /// Whether a payload asks for a text replacement at all: it carries
    /// `old_string` or `new_string`.
    pub fn requested(payload: &serde_json::Value) -> bool {
        payload
            .as_object()
            .is_some_and(|obj| obj.contains_key("old_string") || obj.contains_key("new_string"))
    }

    /// Read the replacement a payload carries. `None` when it asks for none;
    /// an error when it asks for one without a string `old_string` and
    /// `new_string`.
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

    /// Whether `old_string` occurs in `current` at all, however many times:
    /// the question a caller asks when choosing which of several texts an
    /// edit was aimed at, before [`Self::apply`] judges the match count.
    pub fn occurs_in(&self, current: &str) -> bool {
        match wildcard::parse_wildcard(self.old) {
            Some(anchors) => wildcard::apply_wildcard_edit(current, &anchors, self.new).is_ok(),
            None => current.contains(wildcard::unescape_literal(self.old).as_str()),
        }
    }

    /// Apply the replacement to `current`. A literal `old_string` must match
    /// exactly once unless `replace_all`; a `~~*~~` marker in it spans the gap
    /// between two anchors (see [`crate::text_edits::wildcard`]).
    pub fn apply(&self, current: &str) -> Result<String, String> {
        if let Some(anchors) = wildcard::parse_wildcard(self.old) {
            return wildcard::apply_wildcard_edit(current, &anchors, self.new)
                .map(|(result, _)| result)
                .map_err(|e| format!("Wildcard edit failed: {e}"));
        }

        let literal_old = wildcard::unescape_literal(self.old);
        if !current.contains(literal_old.as_str()) {
            return Err(text_match::not_found(
                &literal_old,
                self.new,
                &[Searched::whole(current)],
            ));
        }

        let matches = current.matches(literal_old.as_str()).count();
        if matches > 1 && !self.replace_all {
            return Err(format!(
                "old_string matched {matches} times; use replace_all:true or make old_string more specific"
            ));
        }

        if self.replace_all {
            Ok(current.replace(literal_old.as_str(), self.new))
        } else {
            Ok(current.replacen(literal_old.as_str(), self.new, 1))
        }
    }

    /// How many matches [`Self::apply`] replaces in `current`, which contains
    /// old_string: every literal match under `replace_all`, otherwise one. A
    /// `~~*~~` edit spans one region.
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

    /// Apply an edit that names no field to the field or fields it means.
    ///
    /// A default field that contains old_string takes the edit exactly as if it
    /// had been named, even when other fields contain it too. Otherwise the
    /// other fields are searched: the one that contains old_string takes the
    /// edit (reported as an adjustment). Several are edited alike under
    /// `replace_all`, which asked for every match changed (also reported), and
    /// refused by name without it, since one exact replacement cannot say which
    /// it meant. None is refused naming every field searched.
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

    /// The refusal for an old_string no searched field contains. It names every
    /// field searched, and for a `~~*~~` edit, each field where the head anchor
    /// was found but the rest of the edit did not resolve, with why.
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
                        let error = wildcard::apply_wildcard_edit(text, &anchors, self.new).err()?;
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

    /// replace_all asked for every match changed, so a match in several
    /// fields edits each of them, counted, and says so; without it the same
    /// search stays refused.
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

    /// The miss is reported for the edit as a whole, not as the error of
    /// whichever field happened to be first: a field holding the head anchor
    /// but not the tail is named with its own reason, and a field holding
    /// neither is not blamed.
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
