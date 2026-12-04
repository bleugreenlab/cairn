//! In-place text replacement: the `{old_string, new_string, replace_all?}`
//! edit that artifact, recipe and issue patches all accept.
//!
//! Each caller decides WHICH text the edit applies to (an artifact field, a
//! recipe's YAML source, an issue's description or title); this module owns the
//! operation itself, so every target matches, refuses and explains a miss or an
//! ambiguous match the same way.

use crate::mcp::wildcard;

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
}
