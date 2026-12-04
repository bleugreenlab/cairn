//! In-place text replacement: the `{old_string, new_string, replace_all?}`
//! edit that artifact, recipe and issue patches all accept.
//!
//! Each caller decides WHICH text the edit applies to (an artifact field, a
//! recipe's YAML source, an issue's description or title); this module owns the
//! operation itself, so every target matches, refuses and explains a miss or an
//! ambiguous match the same way. When the caller names no field and the target
//! has several, [`TextReplacement::apply_to_one_of`] is the one rule that
//! chooses among them.

use cairn_common::adjustment::Adjustment;

use crate::mcp::wildcard;

/// What a [`FieldSearch`]'s candidates are called in its reply.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum FieldNoun {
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
}

/// The texts an edit that names no `field` may land in.
pub(crate) struct FieldSearch<'a> {
    pub(crate) noun: FieldNoun,
    /// Whose fields these are, as a refusal names them: "`briefs`", "this issue".
    pub(crate) owner: &'a str,
    /// The field the edit means whenever old_string occurs in it. `None` when
    /// the target has no default and every candidate is searched alike.
    pub(crate) default: Option<&'a str>,
    /// Every candidate's name and current text (`None` where it holds none).
    pub(crate) texts: &'a [(&'a str, Option<&'a str>)],
}

/// Where [`TextReplacement::apply_to_one_of`] put an edit.
#[derive(Debug)]
pub(crate) struct ChosenField {
    pub(crate) name: String,
    /// The chosen field's whole new text.
    pub(crate) replaced: String,
    /// Present when the field was found by searching rather than being the
    /// default, so the reply can say where the edit went.
    pub(crate) adjustment: Option<Adjustment>,
}

/// One requested replacement, borrowed from the payload that carried it.
#[derive(Debug, Clone, Copy)]
pub(crate) struct TextReplacement<'a> {
    pub(crate) old: &'a str,
    pub(crate) new: &'a str,
    pub(crate) replace_all: bool,
}

impl<'a> TextReplacement<'a> {
    /// Whether a payload asks for a text replacement at all: it carries
    /// `old_string` or `new_string`.
    pub(crate) fn requested(payload: &serde_json::Value) -> bool {
        payload
            .as_object()
            .is_some_and(|obj| obj.contains_key("old_string") || obj.contains_key("new_string"))
    }

    /// Read the replacement a payload carries. `None` when it asks for none;
    /// an error when it asks for one without a string `old_string` and
    /// `new_string`.
    pub(crate) fn from_payload(payload: &'a serde_json::Value) -> Result<Option<Self>, String> {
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
    pub(crate) fn occurs_in(&self, current: &str) -> bool {
        match wildcard::parse_wildcard(self.old) {
            Some(anchors) => wildcard::apply_wildcard_edit(current, &anchors, self.new).is_ok(),
            None => current.contains(wildcard::unescape_literal(self.old).as_str()),
        }
    }

    /// Apply the replacement to `current`. A literal `old_string` must match
    /// exactly once unless `replace_all`; a `~~*~~` marker in it spans the gap
    /// between two anchors (see [`crate::mcp::wildcard`]).
    pub(crate) fn apply(&self, current: &str) -> Result<String, String> {
        if let Some(anchors) = wildcard::parse_wildcard(self.old) {
            return wildcard::apply_wildcard_edit(current, &anchors, self.new)
                .map(|(result, _)| result)
                .map_err(|e| format!("Wildcard edit failed: {e}"));
        }

        let literal_old = wildcard::unescape_literal(self.old);
        if !current.contains(literal_old.as_str()) {
            return Err(
                crate::mcp::handlers::write::file_mutations::literal_not_found_diagnostic(
                    &literal_old,
                    self.new,
                ),
            );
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

    /// Apply an edit that names no field to the one field it can mean.
    ///
    /// A default field that contains old_string takes the edit exactly as if it
    /// had been named, even when other fields contain it too. Otherwise the
    /// other fields are searched: the one that contains old_string takes the
    /// edit (reported as an adjustment), several are refused by name, and none
    /// is refused naming every field searched.
    pub(crate) fn apply_to_one_of(&self, search: &FieldSearch<'_>) -> Result<ChosenField, String> {
        if let Some(default) = search.default {
            let text = search
                .texts
                .iter()
                .find(|(name, _)| *name == default)
                .and_then(|(_, text)| *text);
            if let Some(text) = text.filter(|text| self.occurs_in(text)) {
                return Ok(ChosenField {
                    name: default.to_string(),
                    replaced: self.apply(text)?,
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
        match found.as_slice() {
            [(name, text)] => Ok(ChosenField {
                name: name.to_string(),
                replaced: self.apply(text)?,
                adjustment: Some(Adjustment::new(
                    "payload.field",
                    match search.default {
                        Some(default) => format!("absent (`{default}` by default)"),
                        None => "absent".to_string(),
                    },
                    format!("`{name}`"),
                    search.noun.only_one_containing(),
                )),
            }),
            [] => Err(self.matched_nowhere(search)),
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
            None => crate::mcp::handlers::write::file_mutations::literal_not_found_diagnostic(
                &wildcard::unescape_literal(self.old),
                self.new,
            ),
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
            .apply_to_one_of(&search(Some("description"), &texts))
            .unwrap();
        assert_eq!(chosen.name, "description");
        assert_eq!(chosen.replaced, "one body");
        assert!(chosen.adjustment.is_none());
    }

    #[test]
    fn a_default_miss_falls_back_to_the_one_field_containing_old_string() {
        let texts = [("description", Some("body")), ("title", Some("Old title"))];
        let chosen = edit("Old", "New")
            .apply_to_one_of(&search(Some("description"), &texts))
            .unwrap();
        assert_eq!(chosen.name, "title");
        assert_eq!(chosen.replaced, "New title");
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
            .apply_to_one_of(&search(Some("content"), &texts))
            .unwrap_err();
        assert!(
            refusal.contains(
                "old_string occurs in more than one field of this issue: summary, title."
            ),
            "{refusal}"
        );
    }

    #[test]
    fn a_literal_found_nowhere_names_every_field_searched() {
        let texts = [("description", Some("body")), ("title", Some("title"))];
        let refusal = edit("absent", "x")
            .apply_to_one_of(&search(Some("description"), &texts))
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
            .apply_to_one_of(&search(Some("description"), &texts))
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
            .apply_to_one_of(&search(Some("description"), &texts))
            .unwrap_err();
        assert!(
            refusal.starts_with("Wildcard edit failed: no field contains the head anchor"),
            "{refusal}"
        );
    }
}
