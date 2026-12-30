// WHY: 500,000 is the most Claude accepts for `anthropic/maxResultSizeChars`.
pub const AGENT_TOOL_RESULT_CHAR_CEILING: usize = 500_000;

pub const CODEX_TOOL_OUTPUT_TOKEN_LIMIT: usize =
    AGENT_TOOL_RESULT_CHAR_CEILING / CODEX_BYTES_PER_TOKEN;

// WHY: Codex's `APPROX_BYTES_PER_TOKEN` (utils/string/src/truncate.rs, pinned tag).
const CODEX_BYTES_PER_TOKEN: usize = 4;

// WHY: agy 1.5.21 kept 10,240 bytes of tool text inline, its own header included, and
// spilled the next byte to a file; 240 bytes are reserved for that framing.
pub const AGY_TOOL_RESULT_DELIVERY_BYTES: usize = 10_000;

// WHY: agy 1.6.5 showed the model tool images up to 9,656 bytes and none from 10,438, on both
// gemini-4-neon and gemini-4-carbon, whatever their dimensions.
pub const AGY_TOOL_RESULT_IMAGE_BYTES: usize = 9_200;

// WHY: twelve images in one result were all seen, but eight already read a dense screen as well as
// the original did, for less context.
pub const AGY_TOOL_RESULT_IMAGES: usize = 8;

pub const WINDOW_SHARE_MAX_DELIVERY_BYTES: usize = 100_000;

pub const SMALLEST_DECLARED_DELIVERY_BYTES: usize = min(
    AGY_TOOL_RESULT_DELIVERY_BYTES,
    WINDOW_SHARE_MAX_DELIVERY_BYTES,
);

pub fn window_share_delivery_bytes(context_window_tokens: Option<i64>) -> usize {
    match context_window_tokens.and_then(|tokens| usize::try_from(tokens).ok()) {
        Some(tokens) if tokens > 0 => WINDOW_SHARE_MAX_DELIVERY_BYTES.min(tokens / 4),
        _ => SMALLEST_DECLARED_DELIVERY_BYTES,
    }
}

pub const REMINDER_OPEN: &str = "\n\n<system-reminder>\n";
pub const REMINDER_CLOSE: &str = "\n</system-reminder>";

pub fn framed_reminder_bytes(body: &str) -> usize {
    REMINDER_OPEN.len() + body.len() + REMINDER_CLOSE.len()
}

pub fn reminder_framing_bytes(reminders: &[String]) -> usize {
    reminders
        .iter()
        .map(|body| framed_reminder_bytes(body))
        .sum()
}

pub fn assemble_reminders(mut content: String, reminders: &[String]) -> String {
    for body in reminders {
        content.push_str(REMINDER_OPEN);
        content.push_str(body);
        content.push_str(REMINDER_CLOSE);
    }
    content
}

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

pub fn oversized_reminder_reference(bytes: usize, limit: usize, uri: &str) -> String {
    format!(
        "[cairn: a {bytes}-byte notice was delivered by reference because it alone is larger than this client's {limit}-byte tool-result limit allows beside a result. It is recorded whole — continue: {uri}]"
    )
}

// WHY: Codex refuses a turn whose text holds more than 1,048,576 characters, and a text never has
// more characters than bytes. The difference leaves room for labels, stamps and quotation tags.
pub const TURN_INPUT_BYTE_CEILING: usize = 900_000;

pub const TRANSCRIPT_ADDRESS: &str = "cairn:~/chat";

pub fn cut_text_notice(bytes: usize, uri: &str) -> String {
    format!(
        "[cairn: the text above was cut to fit this turn; it is {bytes} bytes whole, and most of what is kept is its end. Read all of it at {uri}]"
    )
}

pub fn cut_to_reference<'a>(text: &'a str, budget: usize, uri: &str) -> std::borrow::Cow<'a, str> {
    if text.len() <= budget {
        return text.into();
    }
    let notice = cut_text_notice(text.len(), uri);
    let body = crate::read::elide_tail_biased(text, budget.saturating_sub(notice.len() + 2));
    format!("{body}\n\n{notice}").into()
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ChangeResultText {
    pub text: String,
    pub is_error: bool,
}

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

#[derive(serde::Deserialize)]
struct ChangeTruncation {
    applied: usize,
    failures: usize,
    #[serde(default)]
    unsettled: usize,
}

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

    #[test]
    fn a_partially_applied_batch_leads_with_its_failure() {
        let sent = |index| {
            serde_json::json!({
                "index": index,
                "target": "cairn://p/cairn/t/harness/messages",
                "mode": "append",
                "kind": "resource",
                "summary": "Sent direct message to cairn://p/cairn/t/harness"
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

        let cut = serde_json::json!({
            "applied": [],
            "truncated": {"applied": 4, "failures": 0, "unsettled": 2},
        })
        .to_string();
        assert!(change_result_text(&cut).text.starts_with(
            "2 of 6 changes were stopped before they settled; these are not failures (listed in the full report)"
        ));
    }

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
