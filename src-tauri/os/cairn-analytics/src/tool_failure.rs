//! What a failed tool call said, kept bounded and groupable.
//!
//! A failed call's `tool_invocations` row keeps an excerpt of its failure's
//! message and that excerpt's [`error_shape`], so the refusals agents hit most
//! can be counted with one `GROUP BY error_shape`. No DB, no I/O.
//!
//! The message of a batch `write` or `run` reply is its first failing item's
//! own message, not the batch's count line, so one refusal reads the same
//! whether it was sent alone or in a batch. The two count lines parsed here
//! are produced by `cairn_common::delivery` (`N of M changes failed: [i]
//! <target> <mode>: <error>`, followed by the JSON change report) and
//! `cairn_common::read::run_failure_summary` (`N of M items failed: item K
//! exited 1.`); a change there changes what this reads.

use serde_json::Value;

/// Most characters of a failure's message a row keeps.
pub(crate) const MAX_EXCERPT_CHARS: usize = 300;

/// Most characters of a normalised shape.
pub(crate) const MAX_SHAPE_CHARS: usize = 160;

/// The prefix the write handler gives a change it skipped because another
/// item of an atomic batch was refused; that item's refusal is the message.
const NOT_APPLIED_PREFIX: &str = "Not applied: item ";

/// Where a URI ends besides whitespace: a closing quote, bracket or backtick.
const URI_END: [char; 7] = ['"', '\'', '`', ')', ']', '}', '>'];

/// The excerpt and shape a failed tool result is recorded with.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct ToolFailure {
    pub(crate) excerpt: String,
    pub(crate) shape: String,
}

impl ToolFailure {
    /// The failure recorded for a failed tool result's text.
    pub(crate) fn of(result_text: &str) -> Self {
        let excerpt: String = failure_message(result_text)
            .trim()
            .chars()
            .take(MAX_EXCERPT_CHARS)
            .collect();
        let shape = error_shape(&excerpt);
        Self { excerpt, shape }
    }
}

/// The failure's own message: the first failing item's for a batch `write` or
/// `run` reply, else the whole text.
fn failure_message(text: &str) -> String {
    let text = text.trim();
    change_item_failure(text)
        .or_else(|| run_item_failure(text))
        .unwrap_or_else(|| text.to_string())
}

/// The text after a leading `<n> of <m> <noun>`, or `None` when `text` does
/// not open with that count.
fn after_count<'a>(text: &'a str, noun: &str) -> Option<&'a str> {
    fn after_digits(s: &str) -> Option<&str> {
        let end = s.find(|c: char| !c.is_ascii_digit()).unwrap_or(s.len());
        (end > 0).then(|| &s[end..])
    }
    let rest = after_digits(text)?.strip_prefix(" of ")?;
    after_digits(rest)?.strip_prefix(' ')?.strip_prefix(noun)
}

/// A `write` reply's first failing change: read from the JSON change report
/// when it is there, else from the count line's first listing.
fn change_item_failure(text: &str) -> Option<String> {
    let listed = after_count(text, "changes failed");
    let report_at = if text.starts_with('{') {
        Some(0)
    } else if listed.is_some() {
        text.find("\n\n{").map(|at| at + 2)
    } else {
        return None;
    };
    if let Some(error) = report_at.and_then(|at| report_failure(&text[at..])) {
        return Some(error);
    }
    // `[i] <target> <mode>: <error>`; a target is one token and a mode a word.
    let item = listed?.strip_prefix(": [")?;
    let (_index, rest) = item.split_once("] ")?;
    let (_target, rest) = rest.split_once(' ')?;
    let (_mode, message) = rest.split_once(": ")?;
    let end = ["; [", "; and ", "\n\n"]
        .iter()
        .filter_map(|next| message.find(next))
        .min()
        .unwrap_or(message.len());
    Some(message[..end].to_string())
}

/// The first refused change's `error` in a JSON change report (the first
/// value of `json`; anything after it is ignored).
fn report_failure(json: &str) -> Option<String> {
    let report = serde_json::Deserializer::from_str(json)
        .into_iter::<Value>()
        .next()?
        .ok()?;
    let errors: Vec<&str> = report
        .get("failures")?
        .as_array()?
        .iter()
        .filter_map(|failure| failure.get("error")?.as_str())
        .collect();
    errors
        .iter()
        .find(|error| !error.starts_with(NOT_APPLIED_PREFIX))
        .or_else(|| errors.first())
        .map(|error| error.to_string())
}

/// A `run` reply's first failing item's ending (`exited 1`, `timed out`,
/// `did not run`).
fn run_item_failure(text: &str) -> Option<String> {
    let line = cairn_common::run_contract::without_batch_line(text)
        .lines()
        .next()?;
    let listed = after_count(line, "items failed")
        .or_else(|| after_count(line, "item failed"))?
        .strip_prefix(": ")?;
    let listed = listed.strip_suffix('.').unwrap_or(listed);
    // Failed items come first, then `; ` and the items that did not run; a
    // batch with no failed item opens with `item 1, item 2 did not run`.
    let first = listed.split("; ").next()?;
    if first.ends_with(" did not run") {
        return Some("did not run".to_string());
    }
    let item = first.split(", ").next()?.strip_prefix("item ")?;
    let (_position, ending) = item.split_once(' ')?;
    Some(ending.to_string())
}

#[cfg(test)]
mod batch_line_tests {
    /// A run result opens with its batch's handle; the failure line follows it.
    #[test]
    fn the_failing_item_is_read_past_the_batch_line() {
        let text = "Batch cairn:~/batches/6 (re-run of cairn:~/batches/5, 1 patch applied).\n1 of 2 items failed: item 2 exited 1.\nRan on **m**";
        assert_eq!(super::run_item_failure(text).as_deref(), Some("exited 1"));
    }
}

/// The shape of a failure message: the message with its particulars
/// normalised away, so the same refusal about different things groups
/// together. Applied in this order:
///
/// 1. every double-quoted span becomes `"…"`, together with an ellipsis that
///    directly follows its closing quote (the mark of a quoted value cut
///    short); an unclosed quote runs to the end;
/// 2. every URI (`scheme://` up to whitespace or a closing quote, bracket or
///    backtick) becomes `<uri>`;
/// 3. every run of 8 or more hex characters becomes `<id>`, hyphens between
///    hex characters belonging to the run so a UUID is one id;
/// 4. every remaining run of digits becomes `N`;
/// 5. whitespace collapses to single spaces;
/// 6. the result is cut to [`MAX_SHAPE_CHARS`] characters.
///
/// Backticked names that hold no URI (`` `journal.refs` ``) and single-quoted
/// words (`'append'`) are kept: they are the identity of the refusal.
pub(crate) fn error_shape(message: &str) -> String {
    let shaped = digit_runs(&hex_ids(&uris(&quoted_spans(message))));
    shaped
        .split_whitespace()
        .collect::<Vec<_>>()
        .join(" ")
        .chars()
        .take(MAX_SHAPE_CHARS)
        .collect()
}

fn quoted_spans(text: &str) -> String {
    let mut out = String::with_capacity(text.len());
    let mut chars = text.chars().peekable();
    while let Some(c) = chars.next() {
        if c != '"' {
            out.push(c);
            continue;
        }
        out.push_str("\"…\"");
        for inner in chars.by_ref() {
            if inner == '"' {
                break;
            }
        }
        while chars.peek() == Some(&'…') {
            chars.next();
        }
    }
    out
}

fn uris(text: &str) -> String {
    let is_scheme_char = |c: char| c.is_ascii_alphanumeric() || matches!(c, '+' | '.' | '-');
    let mut out = String::with_capacity(text.len());
    let mut rest = text;
    while let Some(sep) = rest.find("://") {
        let head = &rest[..sep];
        // Scheme characters are ASCII, so their count is their byte length.
        let scheme_len = head
            .chars()
            .rev()
            .take_while(|&c| is_scheme_char(c))
            .count();
        let scheme = &head[sep - scheme_len..];
        let tail = &rest[sep + 3..];
        match scheme.find(|c: char| c.is_ascii_alphabetic()) {
            Some(letter) => {
                out.push_str(&head[..sep - scheme_len + letter]);
                out.push_str("<uri>");
                let end = tail
                    .find(|c: char| c.is_whitespace() || URI_END.contains(&c))
                    .unwrap_or(tail.len());
                rest = &tail[end..];
            }
            None => {
                out.push_str(&rest[..sep + 3]);
                rest = tail;
            }
        }
    }
    out.push_str(rest);
    out
}

fn hex_ids(text: &str) -> String {
    let chars: Vec<char> = text.chars().collect();
    let mut out = String::with_capacity(text.len());
    let mut at = 0;
    while at < chars.len() {
        if !chars[at].is_ascii_hexdigit() {
            out.push(chars[at]);
            at += 1;
            continue;
        }
        let start = at;
        let mut hex = 0;
        while at < chars.len() {
            if chars[at].is_ascii_hexdigit() {
                hex += 1;
                at += 1;
            } else if chars[at] == '-' && chars.get(at + 1).is_some_and(char::is_ascii_hexdigit) {
                at += 1;
            } else {
                break;
            }
        }
        if hex >= 8 {
            out.push_str("<id>");
        } else {
            out.extend(&chars[start..at]);
        }
    }
    out
}

fn digit_runs(text: &str) -> String {
    let mut out = String::with_capacity(text.len());
    let mut in_digits = false;
    for c in text.chars() {
        if c.is_ascii_digit() {
            if !in_digits {
                out.push('N');
            }
            in_digits = true;
        } else {
            out.push(c);
            in_digits = false;
        }
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    const REFS_A: &str = r#"`journal.refs` holds a JSON array; got the plain string "cairn://p/a/1 cairn://p/a/2", which is not JSON; send `refs: ["…", "…"]`"#;
    const REFS_B: &str = r#"`journal.refs` holds a JSON array; got the plain string "cairn://p/cairn/8576, cairn://p/cairn/check-observations/291319, cairn://p/cairn"…, which is not JSON; send `refs: ["…", "…"]`"#;
    const MODE: &str = "Unsupported resource mutation: mode 'append' is not valid for this resource. Supported mutations:\n- stop a running node (mode=patch)";

    #[test]
    fn one_refusal_about_different_values_is_one_shape() {
        assert_eq!(error_shape(REFS_A), error_shape(REFS_B));
        assert_eq!(
            error_shape(REFS_A),
            r#"`journal.refs` holds a JSON array; got the plain string "…", which is not JSON; send `refs: ["…", "…"]`"#
        );
        assert_ne!(error_shape(REFS_A), error_shape(MODE));
    }

    #[test]
    fn particulars_normalise_and_names_stay() {
        assert_eq!(
            error_shape("no such column: i.done_at (`cairn:~/wakes` resolved to `cairn://p/cairn/harness/wakes`)"),
            "no such column: i.done_at (`cairn:~/wakes` resolved to `<uri>`)"
        );
        assert_eq!(
            error_shape(
                "run 870a66ad-ec9a-480a-8166-a5a019a7f58d at 9f3c2e1ab took 204992ms,\n\n  item 12"
            ),
            "run <id> at <id> took Nms, item N"
        );
        assert_eq!(
            error_shape(&"x ".repeat(200)).chars().count(),
            MAX_SHAPE_CHARS
        );
    }

    #[test]
    fn a_cut_quote_runs_to_the_end() {
        assert_eq!(error_shape("got \"abc def"), "got \"…\"");
    }

    #[test]
    fn a_batch_reply_records_its_first_refused_items_own_message() {
        let report = serde_json::json!({
            "applied": [{ "index": 0, "target": "cairn://p/rs/1/messages", "mode": "append", "kind": "resource", "summary": "Sent" }],
            "failures": [{ "index": 1, "target": "cairn://p/rs/ironman/db/journal", "mode": "append", "kind": "resource", "error": REFS_B }],
            "partial_success": true
        });
        let batch = format!(
            "1 of 2 changes failed: [1] cairn://p/rs/ironman/db/journal append: {REFS_B}\n\n{report}"
        );
        let failure = ToolFailure::of(&batch);
        assert_eq!(failure.excerpt, REFS_B);
        assert_eq!(failure.shape, ToolFailure::of(REFS_A).shape);

        // Without the report the count line's first listing is read.
        let cut = format!(
            "2 of 2 changes failed: [0] file:a.rs patch: {MODE}; [1] file:b.rs patch: other"
        );
        assert_eq!(ToolFailure::of(&cut).excerpt, MODE);
    }

    #[test]
    fn an_atomic_batch_records_the_refusal_not_the_items_it_held_back() {
        let report = serde_json::json!({
            "applied": [],
            "failures": [
                { "index": 0, "target": "cairn://p/rs/queue", "mode": "patch", "error": "Not applied: item 1 was refused, so nothing in this batch was applied." },
                { "index": 1, "target": "cairn://p/rs/queue", "mode": "patch", "error": MODE }
            ]
        });
        let text = format!("2 of 2 changes failed: [0] cairn://p/rs/queue patch: Not applied: item 1 was refused\n\n{report}");
        assert_eq!(ToolFailure::of(&text).excerpt, MODE);
    }

    #[test]
    fn a_run_reply_records_its_first_failed_items_ending() {
        let cases = [
            (
                "1 of 1 item failed: item 1 exited 1.\n\nRan on **local** (macos).",
                "exited 1",
            ),
            (
                "2 of 4 items failed: item 2 exited 101, item 3 timed out; item 4 did not run.",
                "exited 101",
            ),
            (
                "1 of 3 items failed: item 1, item 2 did not run.",
                "did not run",
            ),
        ];
        for (text, ending) in cases {
            assert_eq!(ToolFailure::of(text).excerpt, ending, "{text}");
        }
        assert_eq!(
            ToolFailure::of(cases[0].0).shape,
            ToolFailure::of(cases[1].0).shape
        );
    }

    #[test]
    fn any_other_failure_is_its_text_cut_to_the_excerpt_bound() {
        let long = format!("This `run` call was refused: {}", "é".repeat(400));
        let failure = ToolFailure::of(&format!("  {long}\n"));
        assert_eq!(failure.excerpt.chars().count(), MAX_EXCERPT_CHARS);
        assert!(failure
            .excerpt
            .starts_with("This `run` call was refused: é"));
    }
}
