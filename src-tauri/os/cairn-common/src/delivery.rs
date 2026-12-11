//! How large a tool result each session backend delivers to its model whole,
//! in bytes: the final-text limit for model-facing `read`, `write`, and `run`
//! results, including reminder and header framing.
//!
//! The limit is a fact about what sits between Cairn and the model, not a
//! context-saving number. Past a client's limit the client stops delivering
//! the result as text (agy spills it to a file; Codex cuts it to its
//! truncation policy), so Cairn composes below it and a cut result still ends
//! on Cairn's own `continue:` footer. A backend whose client delivers far more
//! than any one result should take (Cairn's own HTTP loop, with no client in
//! between, Claude, whose every Cairn tool declares
//! [`AGENT_TOOL_RESULT_CHAR_CEILING`], and Codex, configured to carry that
//! ceiling inline) bounds a result by a share of the
//! model's context window instead: [`window_share_delivery_bytes`].
//!
//! Each value carries its provenance: measured, configured by Cairn, or
//! unmeasured. Session backends report theirs through
//! `AgentBackend::tool_result_delivery_bytes` in `cairn-core`, built from these
//! constants. Text whose receiving backend cannot be resolved (a model-facing
//! request with no live run, an MCP door with no backend in sight) composes
//! under [`SMALLEST_DECLARED_DELIVERY_BYTES`], which no client overshoots.

/// The most text, in characters, Cairn has every agent CLI carry inline from
/// one tool result: the `anthropic/maxResultSizeChars` every Cairn MCP tool
/// declares for Claude, and Codex's `tool_output_token_limit`. Cairn's own
/// composer, not the client, decides what a result shows. It keeps a read,
/// a write report, and command output well under this, and a model door's
/// reply is data that must arrive whole. Without it Claude moves any result
/// past about 50,000 characters to a file the agent cannot open (see
/// [`window_share_delivery_bytes`]), and Codex cuts every tool output to
/// 10,000 tokens. 500,000 is the most Claude accepts for the annotation, so a
/// reply longer than this still leaves an agent's conversation, and nothing on
/// Cairn's side can lift that.
pub const AGENT_TOOL_RESULT_CHAR_CEILING: usize = 500_000;

/// The `tool_output_token_limit` Cairn writes into Codex's generated
/// `config.toml`: enough tokens that Codex carries
/// [`AGENT_TOOL_RESULT_CHAR_CEILING`] whole rather than cutting it to its
/// default 10,000. Configured by Cairn and read from the pinned source
/// (`rust-v0.173.0`): `core/src/context_manager/history.rs` truncates tool
/// outputs to the policy that `models-manager/src/model_info.rs` replaces
/// with this setting. `utils/string/src/truncate.rs` converts that policy to
/// bytes at [`CODEX_BYTES_PER_TOKEN`]. The smaller cap in
/// `core/src/mcp_tool_call.rs` bounds only the completion event, not what the
/// model sees. Cairn composes ordinary results under the smaller
/// [`window_share_delivery_bytes`] budget.
pub const CODEX_TOOL_OUTPUT_TOKEN_LIMIT: usize =
    AGENT_TOOL_RESULT_CHAR_CEILING / CODEX_BYTES_PER_TOKEN;

/// The bytes Codex counts a token as when it truncates: `APPROX_BYTES_PER_TOKEN`
/// in `utils/string/src/truncate.rs` at the pinned tag.
const CODEX_BYTES_PER_TOKEN: usize = 4;

/// agy (Antigravity's CLI): measured on the pinned client on 2026-12-02
/// (cairn/8048). Exactly 10,240 bytes of decoded UTF-8 tool text stays inline;
/// the next byte spills to a file the model cannot open. Reserve 240 bytes
/// for agy's own framing. This bounds the final text, reminders included.
pub const AGY_TOOL_RESULT_DELIVERY_BYTES: usize = 10_000;

/// The most [`window_share_delivery_bytes`] ever declares, for a window of
/// 400,000 tokens or more: about 25,000 tokens of code or prose, a generous
/// read without one result becoming a large share of even the largest
/// windows.
pub const WINDOW_SHARE_MAX_DELIVERY_BYTES: usize = 100_000;

/// The smallest limit any backend declares: what a model-facing result composes
/// under when the backend that will receive it cannot be resolved, and what
/// Claude and the HTTP loop use for a model whose window Cairn does not know.
/// Codex instead uses its safe configured window-share maximum until reported.
pub const SMALLEST_DECLARED_DELIVERY_BYTES: usize = min(
    AGY_TOOL_RESULT_DELIVERY_BYTES,
    WINDOW_SHARE_MAX_DELIVERY_BYTES,
);

/// The limit of a backend whose client does not spill or cut a result Cairn
/// would compose, for a model with `context_window_tokens`:
/// [`WINDOW_SHARE_MAX_DELIVERY_BYTES`], held to a quarter of the window's token
/// count in bytes so a small model's reads shrink with it. Every token of a
/// byte-level tokenizer covers at least one byte, so such a result is at most a
/// quarter of the window whatever it holds; ordinary code and prose, at about
/// four bytes a token, take a sixteenth. A model whose window Cairn does not
/// know gets [`SMALLEST_DECLARED_DELIVERY_BYTES`].
///
/// Three backend families size by it:
///
/// - Cairn's own HTTP agent loop (OpenRouter, OpenCode Go, Ollama, Actual, the
///   inference fleet, custom providers) hands a tool result to the model API
///   itself, with no client in between.
/// - Claude (Claude Code / the Agent SDK) delivers a tool result inline up to
///   the `anthropic/maxResultSizeChars` the tool declares, and every Cairn MCP
///   tool declares [`AGENT_TOOL_RESULT_CHAR_CEILING`]. That annotation is what
///   makes this hold, and it is required on every tool: an unannotated result
///   past about 50 KB is replaced by a persisted-output preview pointing at a
///   file the agent cannot open. Measured with the Agent SDK on 2026-08-22:
///   16.4 KB passed through, and 49.8, 50.8 and 51.7 KB were persisted. On the
///   pinned Claude Code 2.1.335 on 2026-12-03 (cairn/8069), a 90,000-byte
///   result from an annotated tool named `read` reached the model whole, while
///   the same result from an unannotated tool arrived as an "Output too large
///   (87.9KB)" preview.
/// - Codex carries tool results inline up to [`CODEX_TOOL_OUTPUT_TOKEN_LIMIT`]
///   times [`CODEX_BYTES_PER_TOKEN`], configured to match
///   [`AGENT_TOOL_RESULT_CHAR_CEILING`]. This native allowance stays above
///   Cairn's composition budget so Codex preserves the `continue:` footer.
///   Before a window is known, Codex uses [`WINDOW_SHARE_MAX_DELIVERY_BYTES`]
///   rather than this function's conservative unknown-backend fallback.
pub fn window_share_delivery_bytes(context_window_tokens: Option<i64>) -> usize {
    match context_window_tokens.and_then(|tokens| usize::try_from(tokens).ok()) {
        Some(tokens) if tokens > 0 => WINDOW_SHARE_MAX_DELIVERY_BYTES.min(tokens / 4),
        _ => SMALLEST_DECLARED_DELIVERY_BYTES,
    }
}

// The final text: what a model-facing tool result delivers, measured where the
// limit applies. The host composes under these numbers and the transport edges
// (the MCP server, the HTTP loop) render with these same functions, so the
// bytes reserved are the bytes appended.

/// What opens each `<system-reminder>` appended to a tool result.
pub const REMINDER_OPEN: &str = "\n\n<system-reminder>\n";
/// What closes each `<system-reminder>` appended to a tool result.
pub const REMINDER_CLOSE: &str = "\n</system-reminder>";

/// The bytes one reminder adds to the final text, its envelope included.
pub fn framed_reminder_bytes(body: &str) -> usize {
    REMINDER_OPEN.len() + body.len() + REMINDER_CLOSE.len()
}

/// The bytes `reminders` add to the final text.
pub fn reminder_framing_bytes(reminders: &[String]) -> usize {
    reminders
        .iter()
        .map(|body| framed_reminder_bytes(body))
        .sum()
}

/// `content` with each reminder appended in its envelope, in delivery order:
/// the one assembly of a tool result's model-visible text.
pub fn assemble_reminders(mut content: String, reminders: &[String]) -> String {
    for body in reminders {
        content.push_str(REMINDER_OPEN);
        content.push_str(body);
        content.push_str(REMINDER_CLOSE);
    }
    content
}

/// The text bytes a result of `text` with `images` placed in it delivers once
/// split into content blocks ([`crate::read::AnchoredText::blocks`]) and
/// joined back with one newline between text blocks, as clients that keep the
/// parts as text do. Usually `text.len()`; a split with no newline beside it
/// costs one more.
pub fn delivered_text_bytes(text: &str, images: &[crate::read::ImageBlock]) -> usize {
    let anchored = crate::read::AnchoredText::new(text, images.to_vec());
    let mut bytes = 0;
    let mut parts = 0usize;
    for block in anchored.blocks() {
        if let crate::read::OrderedBlock::Text(part) = block {
            bytes += part.len();
            parts += 1;
        }
    }
    bytes + parts.saturating_sub(1)
}

/// The final text bytes of a result: `text` with `reminders` appended and
/// `images` placed, as [`delivered_text_bytes`] counts them. This is the
/// number a declared delivery limit bounds.
pub fn final_text_bytes(
    text: &str,
    images: &[crate::read::ImageBlock],
    reminders: &[String],
) -> usize {
    if images.is_empty() {
        return text.len() + reminder_framing_bytes(reminders);
    }
    delivered_text_bytes(&assemble_reminders(text.to_string(), reminders), images)
}

/// The reminder delivered in place of one too large for any result under
/// `limit` to carry beside its content: what it is, how large, and where it is
/// recorded whole. It is never a slice of the original.
pub fn oversized_reminder_reference(bytes: usize, limit: usize, uri: &str) -> String {
    format!(
        "[cairn: a {bytes}-byte notice was delivered by reference because it alone is larger than this client's {limit}-byte tool-result limit allows beside a result. It is recorded whole — continue: {uri}]"
    )
}

/// A write's final text before reminders, and whether it is a tool error: its
/// change report, led by one line naming its failures when any item failed or
/// its commit did, and one naming the items a stopped write left unsettled
/// (never called failures, but still an error: the write did not finish).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ChangeResultText {
    pub text: String,
    pub is_error: bool,
}

/// [`ChangeResultText`] for the report a write returned. A report cut to fit
/// its client carries a `truncated` object with the full counts, so the failure
/// line still states them.
pub fn change_result_text(report: &str) -> ChangeResultText {
    match change_report_failure_line(report) {
        Some(line) => ChangeResultText {
            text: format!("{line}\n\n{report}"),
            is_error: true,
        },
        None => ChangeResultText {
            text: report.to_string(),
            is_error: false,
        },
    }
}

#[derive(serde::Deserialize)]
struct ChangeReportSummary {
    #[serde(default)]
    failures: Vec<ChangeFailureSummary>,
    #[serde(default)]
    unsettled: Vec<ChangeUnsettledSummary>,
    #[serde(default)]
    applied: Vec<serde_json::Value>,
    #[serde(default)]
    commit: Option<ChangeCommitSummary>,
    #[serde(default)]
    truncated: Option<ChangeTruncation>,
    #[serde(default)]
    deadline: Option<ChangeDeadline>,
}

/// A write the host answered when its answer bound passed, before it
/// finished: its summary says so and where its outcome will be, ahead of
/// everything else.
#[derive(serde::Deserialize)]
struct ChangeDeadline {
    summary: String,
}

#[derive(serde::Deserialize)]
struct ChangeFailureSummary {
    index: usize,
    target: String,
    mode: String,
    error: String,
}

#[derive(serde::Deserialize)]
struct ChangeUnsettledSummary {
    index: usize,
    target: String,
    mode: String,
    state: String,
    note: String,
}

/// How the leading line names an unsettled item's state, in the words the
/// late-outcome notice uses for the same states. In a deadline answer an item
/// not started never will be: the write was stopped before it.
fn unsettled_state_label(state: &str, at_deadline: bool) -> &str {
    match state {
        "not_started" if at_deadline => "will not run",
        "not_started" => "not started",
        "not_applied" => "prepared but not applied",
        "running" => "still running",
        other => other,
    }
}

#[derive(serde::Deserialize)]
struct ChangeCommitSummary {
    status: String,
}

/// The full counts of a report whose lists were cut to fit its client.
#[derive(serde::Deserialize)]
struct ChangeTruncation {
    applied: usize,
    failures: usize,
    #[serde(default)]
    unsettled: usize,
}

/// A report is its JSON object, optionally followed by a blank line and more
/// text (a blocking result, a `continue:` footer); the object alone decides.
fn change_report_failure_line(raw: &str) -> Option<String> {
    let report: ChangeReportSummary = serde_json::from_str(raw)
        .or_else(|_| {
            let first_chunk = raw.trim_start().split_once("\n\n").map(|(head, _)| head);
            first_chunk
                .ok_or_else(|| serde_json::Error::io(std::io::ErrorKind::InvalidData.into()))
                .and_then(serde_json::from_str)
        })
        .ok()?;
    let (applied, failed, unsettled) = match &report.truncated {
        Some(full) => (full.applied, full.failures, full.unsettled),
        None => (
            report.applied.len(),
            report.failures.len(),
            report.unsettled.len(),
        ),
    };
    let total = applied + failed + unsettled;
    let lines: Vec<String> = [
        report
            .deadline
            .as_ref()
            .map(|deadline| deadline.summary.clone()),
        failure_line(&report, failed, total),
        unsettled_line(&report, unsettled, total),
    ]
    .into_iter()
    .flatten()
    .collect();
    if !lines.is_empty() {
        return Some(lines.join("\n"));
    }
    let commit_status = report.commit?.status;
    commit_status
        .eq_ignore_ascii_case("failed")
        .then(|| "change commit failed".to_string())
}

fn failure_line(report: &ChangeReportSummary, failed: usize, total: usize) -> Option<String> {
    if failed > 0 && report.failures.is_empty() {
        return Some(format!(
            "{failed} of {total} changes failed (listed in the full report)"
        ));
    }
    if failed > 0 {
        let mut listed = report
            .failures
            .iter()
            .map(|failure| {
                format!(
                    "[{}] {} {}: {}",
                    failure.index, failure.target, failure.mode, failure.error
                )
            })
            .collect::<Vec<_>>()
            .join("; ");
        let unlisted = failed.saturating_sub(report.failures.len());
        if unlisted > 0 {
            listed.push_str(&format!("; and {unlisted} more in the full report"));
        }
        return Some(format!("{failed} of {total} changes failed: {listed}"));
    }
    None
}

/// `2 of 3 changes were stopped before they settled (1 not started, 1
/// unconfirmed); these are not failures: [1] ...`: what a stopped write left
/// undone or cannot vouch for, item by item.
fn unsettled_line(report: &ChangeReportSummary, unsettled: usize, total: usize) -> Option<String> {
    if unsettled == 0 {
        return None;
    }
    let at_deadline = report.deadline.is_some();
    let lead = if at_deadline {
        format!("{unsettled} of {total} changes had not settled when Cairn answered")
    } else {
        format!("{unsettled} of {total} changes were stopped before they settled")
    };
    if report.unsettled.is_empty() {
        return Some(format!(
            "{lead}; these are not failures (listed in the full report)"
        ));
    }
    let mut counts: Vec<(&str, usize)> = Vec::new();
    for item in &report.unsettled {
        let label = unsettled_state_label(&item.state, at_deadline);
        match counts.iter_mut().find(|(seen, _)| *seen == label) {
            Some((_, count)) => *count += 1,
            None => counts.push((label, 1)),
        }
    }
    let counts = counts
        .iter()
        .map(|(label, count)| format!("{count} {label}"))
        .collect::<Vec<_>>()
        .join(", ");
    let mut listed = report
        .unsettled
        .iter()
        .map(|item| {
            format!(
                "[{}] {} {} ({}): {}",
                item.index,
                item.target,
                item.mode,
                unsettled_state_label(&item.state, at_deadline),
                item.note
            )
        })
        .collect::<Vec<_>>()
        .join("; ");
    let unlisted = unsettled.saturating_sub(report.unsettled.len());
    if unlisted > 0 {
        listed.push_str(&format!("; and {unlisted} more in the full report"));
    }
    Some(format!(
        "{lead} ({counts}); these are not failures: {listed}"
    ))
}

const fn min(a: usize, b: usize) -> usize {
    if a < b {
        a
    } else {
        b
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A batch whose first item failed while later messages were sent leads
    /// with the failure, ahead of every line saying what was sent.
    #[test]
    fn a_partially_applied_batch_leads_with_its_failure() {
        let sent = |index| {
            serde_json::json!({
                "index": index,
                "target": "cairn://p/cairn/harness/messages",
                "mode": "append",
                "kind": "resource",
                "summary": "Sent direct message to cairn://p/cairn/harness"
            })
        };
        let report = serde_json::json!({
            "applied": [sent(1), sent(2)],
            "failures": [{
                "index": 0,
                "target": "cairn://p/cairn/8508/1/planner/plan",
                "mode": "replace",
                "kind": "resource",
                "error": "refused"
            }],
            "partial_success": true
        })
        .to_string();
        let shown = change_result_text(&report);
        assert!(shown.is_error);
        let first = shown.text.lines().next().unwrap();
        assert_eq!(
            first,
            "1 of 3 changes failed: [0] cairn://p/cairn/8508/1/planner/plan replace: refused"
        );
        assert!(
            shown.text.find(first).unwrap() < shown.text.find("Sent direct message").unwrap(),
            "{}",
            shown.text
        );
    }

    /// A stopped write's unsettled items lead the text as their own line,
    /// naming each one's state, and are never counted or worded as failures;
    /// the result is still an error, because the write did not finish.
    #[test]
    fn a_stopped_write_names_its_unsettled_items_without_calling_them_failures() {
        let report = serde_json::json!({
            "applied": [{"index": 0, "target": "cairn:~/todos", "mode": "patch"}],
            "unsettled": [
                {"index": 1, "target": "cairn:~/plan", "mode": "patch",
                 "state": "unconfirmed", "note": "not confirmed: read it"},
                {"index": 2, "target": "file:a.txt", "mode": "create",
                 "state": "not_applied", "note": "not applied: not committed"},
            ],
            "partial_success": true
        })
        .to_string();
        let shown = change_result_text(&report);
        assert!(shown.is_error);
        let first = shown.text.lines().next().unwrap();
        assert_eq!(
            first,
            "2 of 3 changes were stopped before they settled (1 unconfirmed, 1 prepared but not applied); these are not failures: [1] cairn:~/plan patch (unconfirmed): not confirmed: read it; [2] file:a.txt create (prepared but not applied): not applied: not committed"
        );
        assert!(!first.contains("failed"), "{first}");

        // A real failure beside them keeps its own line and count.
        let mixed = serde_json::json!({
            "applied": [],
            "failures": [{"index": 0, "target": "t", "mode": "append", "error": "refused"}],
            "unsettled": [{"index": 1, "target": "u", "mode": "append",
                            "state": "not_started", "note": "not applied"}],
        })
        .to_string();
        let shown = change_result_text(&mixed);
        let mut lines = shown.text.lines();
        assert_eq!(
            lines.next().unwrap(),
            "1 of 2 changes failed: [0] t append: refused"
        );
        assert_eq!(
            lines.next().unwrap(),
            "1 of 2 changes were stopped before they settled (1 not started); these are not failures: [1] u append (not started): not applied"
        );

        // Cut to fit, the full counts still say how many.
        let cut = serde_json::json!({
            "applied": [],
            "truncated": {"applied": 4, "failures": 0, "unsettled": 2},
        })
        .to_string();
        assert!(change_result_text(&cut).text.starts_with(
            "2 of 6 changes were stopped before they settled; these are not failures (listed in the full report)"
        ));
    }

    /// A deadline answer leads with its own summary, which names where the
    /// outcome will be; its unsettled items are worded as not yet settled
    /// (still running, will not run), never as stopped or failed.
    #[test]
    fn a_deadline_answer_leads_with_its_summary_and_says_what_will_not_run() {
        let report = serde_json::json!({
            "applied": [{"index": 0, "target": "cairn:~/todos", "mode": "append", "summary": "applied"}],
            "unsettled": [
                {"index": 1, "target": "cairn:~/plan", "mode": "patch",
                 "state": "running", "note": "still running"},
                {"index": 2, "target": "file:a.txt", "mode": "create",
                 "state": "not_started", "note": "will not run"},
            ],
            "deadline": {"bound_ms": 75000, "outcome": "cairn:~/writes/cb-1", "notice": true,
                         "summary": "This write had not finished when its 75 seconds answer bound passed. Its outcome will be recorded at `cairn:~/writes/cb-1`."},
        })
        .to_string();
        let shown = change_result_text(&report);
        assert!(shown.is_error, "the write did not finish");
        let mut lines = shown.text.lines();
        assert_eq!(
            lines.next().unwrap(),
            "This write had not finished when its 75 seconds answer bound passed. Its outcome will be recorded at `cairn:~/writes/cb-1`."
        );
        let second = lines.next().unwrap();
        assert!(
            second.starts_with("2 of 3 changes had not settled when Cairn answered (1 still running, 1 will not run); these are not failures:"),
            "{second}"
        );
        assert!(!shown.text.contains("stopped before they settled"));
    }

    #[test]
    fn window_share_budget_stays_below_the_native_codex_allowance() {
        assert_eq!(CODEX_TOOL_OUTPUT_TOKEN_LIMIT, 125_000);
        for (window, expected) in [
            (Some(1_000_000), 100_000),
            (Some(400_000), 100_000),
            (Some(272_000), 68_000),
            (None, SMALLEST_DECLARED_DELIVERY_BYTES),
            (Some(0), SMALLEST_DECLARED_DELIVERY_BYTES),
            (Some(-1), SMALLEST_DECLARED_DELIVERY_BYTES),
        ] {
            let budget = window_share_delivery_bytes(window);
            assert_eq!(budget, expected, "{window:?}");
            assert!(budget < CODEX_TOOL_OUTPUT_TOKEN_LIMIT * CODEX_BYTES_PER_TOKEN);
        }
    }
}
