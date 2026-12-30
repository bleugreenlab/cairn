use rmcp::model::{CallToolResult, ContentBlock};

#[derive(Debug, Clone, Default)]
pub struct CallbackOutcome {
    pub result: String,
    pub reminders: Vec<String>,
    pub reminder_images: Vec<cairn_common::read::ImageBlock>,
    pub transport_ok: bool,
    pub failure: Option<CallbackFailure>,
    pub refusal: Option<cairn_common::protocol::RefusalClass>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CallbackFailureKind {
    ClientBuild,
    Connect,
    Timeout,
    Reset,
    RequestBody,
    Request,
    HttpStatus(u16),
    ResponseBody,
    ResponseParse,
}

impl CallbackFailureKind {
    pub fn word(self) -> &'static str {
        match self {
            Self::ClientBuild => "client_build",
            Self::Connect => "connect",
            Self::Timeout => "timeout",
            Self::Reset => "reset",
            Self::RequestBody => "request_body",
            Self::Request => "request",
            Self::HttpStatus(_) => "http_status",
            Self::ResponseBody => "response_body",
            Self::ResponseParse => "response_parse",
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct CallbackFailure {
    pub kind: CallbackFailureKind,
    pub elapsed: std::time::Duration,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum WaitArming {
    NotArmed,
    MaybeArmed,
}

pub fn wait_arming(failure: Option<&CallbackFailure>) -> WaitArming {
    use cairn_common::callback_contract::INLINE_DURABLE_WAIT_BUDGET;
    match failure {
        Some(CallbackFailure {
            kind: CallbackFailureKind::Connect | CallbackFailureKind::ClientBuild,
            ..
        }) => WaitArming::NotArmed,
        Some(failure) if failure.elapsed < INLINE_DURABLE_WAIT_BUDGET => WaitArming::NotArmed,
        _ => WaitArming::MaybeArmed,
    }
}

const RUN_MAY_BE_HELD: &str = "The runner may still be holding this batch durably: if it is, this turn is parked and resumes with its result, and a reissue is refused while the batch is held or parked.";

pub fn run_transport_verdict(
    failure: Option<&CallbackFailure>,
    is_wait: bool,
    commit_msg: Option<&str>,
) -> String {
    if is_wait {
        return match wait_arming(failure) {
            WaitArming::NotArmed => "The wait was NOT armed: the runner had not reached the point where a wait is recorded. Reissue it.".to_string(),
            WaitArming::MaybeArmed => "The wait may have been armed before the answer was lost. Reissue it; if the first call armed, the runner refuses the reissue and says so.".to_string(),
        };
    }
    let grace = std::time::Duration::from_millis(cairn_common::run_contract::RUN_GRACE_WINDOW_MS);
    let subject =
        commit_msg.map(|subject| truncate_chars(subject.lines().next().unwrap_or(subject), 120));
    match (failure, subject) {
        (
            Some(CallbackFailure {
                kind: CallbackFailureKind::Connect | CallbackFailureKind::ClientBuild,
                ..
            }),
            _,
        ) => "The batch never reached the runner; nothing ran. Reissue it.".to_string(),
        (Some(failure), Some(subject)) if failure.elapsed >= grace => format!(
            "{RUN_MAY_BE_HELD} If a reissue is not refused, the batch may have run and committed: read `cairn:@/vcs/log?limit=5` for `{subject}` before re-running."
        ),
        (Some(failure), None) if failure.elapsed >= grace => format!(
            "{RUN_MAY_BE_HELD} If a reissue is not refused, the batch may have run; it carried no commit_msg, so re-running it is safe if its other side effects are."
        ),
        (_, Some(subject)) => format!(
            "The batch may have run. Uncommitted edits are discarded either way. It carried commit_msg, so read `cairn:@/vcs/log?limit=5` for `{subject}` before re-running."
        ),
        (_, None) => "The batch may have run. Uncommitted edits are discarded either way, and it carried no commit_msg, so re-running it is safe if its other side effects are.".to_string(),
    }
}

const MAX_RESULT_BYTES: usize = cairn_common::delivery::SMALLEST_DECLARED_DELIVERY_BYTES;

const CAP_FOOTER_RESERVE: usize = 160;

pub fn redact_command(command: &str) -> String {
    use std::sync::LazyLock;

    static PATTERNS: LazyLock<Vec<regex::Regex>> = LazyLock::new(|| {
        vec![
            regex::Regex::new(r#"(?i)(Bearer\s+)[^\s'"]+"#).unwrap(),
            regex::Regex::new(r"\bsk[-_][a-zA-Z0-9._-]{8,}\b").unwrap(),
            regex::Regex::new(r"(?i)(export\s+[A-Z_]*(?:KEY|SECRET|TOKEN|PASSWORD)\s*=)\S+")
                .unwrap(),
            regex::Regex::new(r"(?i)(--password[= ])\S+").unwrap(),
        ]
    });

    let mut result = command.to_string();
    for pattern in PATTERNS.iter() {
        result = pattern
            .replace_all(&result, |caps: &regex::Captures| {
                if let Some(prefix) = caps.get(1) {
                    format!("{}[REDACTED]", prefix.as_str())
                } else {
                    "[REDACTED]".to_string()
                }
            })
            .to_string();
    }
    result
}

#[allow(
    clippy::string_slice,
    reason = "safe_end is walked back to a char boundary, and rfind('\\n') returns one"
)]
pub fn cap_text_result(text: &str, offset: usize) -> String {
    if text.len() <= MAX_RESULT_BYTES {
        return text.to_string();
    }

    let mut safe_end = MAX_RESULT_BYTES - CAP_FOOTER_RESERVE;
    while safe_end > 0 && !text.is_char_boundary(safe_end) {
        safe_end -= 1;
    }

    let truncation_point = text[..safe_end].rfind('\n').unwrap_or(safe_end);

    let truncated = &text[..truncation_point];
    let lines_shown = truncated.lines().count();
    let total_lines = text.lines().count();
    let next_offset = offset + lines_shown;

    format!(
        "{}\n\n--- truncated (lines {}-{} of {}, {} of {} bytes) ---\nCall again with offset={} to continue.",
        truncated,
        offset + 1,
        offset + lines_shown,
        total_lines,
        truncation_point,
        text.len(),
        next_offset
    )
}

pub fn tool_result_blocks(
    text: String,
    images: Vec<cairn_common::read::ImageBlock>,
    reminders: &[String],
    reminder_images: &[cairn_common::read::ImageBlock],
) -> Vec<ContentBlock> {
    let mut images = images;
    if !reminder_images.is_empty() {
        // WHY: the tool's own images stay before the message, so the ones after it are the message's.
        for image in &mut images {
            image.at.get_or_insert(text.len());
        }
        images.extend(
            reminder_images
                .iter()
                .cloned()
                .map(|image| cairn_common::read::ImageBlock { at: None, ..image }),
        );
    }
    let text = cairn_common::read::AnchoredText::new(assemble_reminders(text, reminders), images);
    text.blocks()
        .into_iter()
        .map(|block| match block {
            cairn_common::read::OrderedBlock::Text(text) => ContentBlock::text(text.to_string()),
            cairn_common::read::OrderedBlock::Image(image) => {
                ContentBlock::image(image.data.clone(), image.mime_type.clone())
            }
        })
        .collect()
}

pub fn js_cell_result(
    content: &str,
    reminders: &[String],
    reminder_images: &[cairn_common::read::ImageBlock],
) -> CallToolResult {
    match serde_json::from_str::<cairn_common::js_call::CellEnvelope>(content) {
        Ok(envelope) => {
            let blocks =
                tool_result_blocks(envelope.text, envelope.images, reminders, reminder_images);
            if envelope.js_failed {
                CallToolResult::error(blocks)
            } else {
                CallToolResult::success(blocks)
            }
        }
        Err(_) => CallToolResult::error(tool_result_blocks(
            content.to_owned(),
            Vec::new(),
            reminders,
            reminder_images,
        )),
    }
}

pub fn assemble_reminders(content: String, reminders: &[String]) -> String {
    cairn_common::delivery::assemble_reminders(content, reminders)
}

fn sanitize_callback_url(callback_url: &str) -> String {
    match url::Url::parse(callback_url) {
        Ok(mut parsed) => {
            let _ = parsed.set_username("");
            let _ = parsed.set_password(None);
            parsed.set_query(None);
            parsed.set_fragment(None);
            parsed.to_string()
        }
        Err(_) => callback_url.to_string(),
    }
}

fn callback_failure_class(outcome: &CallbackOutcome) -> String {
    match outcome.failure {
        Some(CallbackFailure {
            kind: CallbackFailureKind::HttpStatus(status),
            ..
        }) => format!("http_status {status}"),
        Some(failure) => failure.kind.word().to_string(),
        None => "unknown".to_string(),
    }
}

fn transport_error_message(outcome: &CallbackOutcome, callback_url: &str, tool: &str) -> String {
    format!(
        "MCP callback transport failed\nurl: {}\ntool: {}\nclass: {}\nerror: {}",
        sanitize_callback_url(callback_url),
        tool,
        callback_failure_class(outcome),
        outcome.result
    )
}

fn proven_not_sent(failure: Option<&CallbackFailure>) -> bool {
    matches!(
        failure,
        Some(CallbackFailure {
            kind: CallbackFailureKind::Connect | CallbackFailureKind::ClientBuild,
            ..
        })
    )
}

const MAX_RECOVERY_READS: usize = 8;

// WHY: a longer target is counted as omitted, never cut: a truncated address reads something else.
const MAX_RECOVERY_TARGET_BYTES: usize = 512;

const LISTED_COLLECTIONS: [&str; 3] = ["terminal", "tasks", "questions"];

fn owning_node(target: &str) -> Option<String> {
    if target == "cairn:~" || target.starts_with("cairn:~/") {
        return Some("cairn:~".to_string());
    }
    let rest = target.strip_prefix("cairn://p/")?;
    let segments: Vec<&str> = rest.split('/').collect();
    match segments.as_slice() {
        [project, issue, exec, node, ..]
            if issue.parse::<u64>().is_ok() && exec.parse::<u64>().is_ok() =>
        {
            Some(format!("cairn://p/{project}/{issue}/{exec}/{node}"))
        }
        _ => None,
    }
}

fn landing_evidence(node: &str) -> String {
    match node
        .strip_prefix("cairn://p/")
        .and_then(|rest| rest.split('/').next())
    {
        Some(project) => format!("cairn://p/{project}/vcs/ancestry?to={node}"),
        None => "cairn:@/vcs/ancestry".to_string(),
    }
}

pub fn write_recovery_reads(submitted: &serde_json::Value) -> (Vec<String>, usize) {
    let mut reads: Vec<String> = Vec::new();
    let mut oversized = 0;
    let mut push = |read: String| {
        if read.len() > MAX_RECOVERY_TARGET_BYTES {
            oversized += 1;
        } else if !reads.contains(&read) {
            reads.push(read);
        }
    };
    let submitted = cairn_common::call_shape::shaped("write", submitted);
    let changes = submitted
        .get("changes")
        .and_then(serde_json::Value::as_array)
        .map(Vec::as_slice)
        .unwrap_or_default();
    for change in changes {
        let Some(target) = change.get("target").and_then(serde_json::Value::as_str) else {
            continue;
        };
        let target = target.split(['?', '#']).next().unwrap_or(target);
        if target.starts_with("file:") {
            push("cairn:@/vcs/log?limit=5".to_string());
            push("cairn:@/vcs/diff".to_string());
            if target.starts_with("file:/") {
                push(target.to_string());
            }
            continue;
        }
        push(target.to_string());
        let mode = change.get("mode").and_then(serde_json::Value::as_str);
        let action = change
            .pointer("/payload/action")
            .and_then(serde_json::Value::as_str);
        if mode == Some("patch") && action == Some("merge") {
            if let Some(node) = owning_node(target) {
                push(landing_evidence(&node));
                push(node);
            }
            continue;
        }
        if let Some((collection, _)) = target.rsplit_once('/') {
            let parent = collection
                .rsplit(['/', '~', '@'])
                .next()
                .unwrap_or_default();
            if LISTED_COLLECTIONS.contains(&parent) {
                push(collection.to_string());
            }
        }
    }
    let omitted = reads.len().saturating_sub(MAX_RECOVERY_READS) + oversized;
    reads.truncate(MAX_RECOVERY_READS);
    (reads, omitted)
}

#[cfg(test)]
#[test]
fn the_tool_descriptions_name_a_call_only_by_its_own_address() {
    let descriptions = include_str!("server.rs");
    for retired in ["~/batches/", "~/writes/"] {
        assert!(!descriptions.contains(retired), "{retired}");
    }
}

pub fn write_transport_verdict(
    failure: Option<&CallbackFailure>,
    submitted: &serde_json::Value,
    callback_id: Option<&str>,
) -> String {
    if proven_not_sent(failure) {
        return "Not sent. The request never reached the host, so nothing this write asked for was done. Reissue it.".to_string();
    }
    let mut verdict = "Effect unknown. The host may have applied some, all, or none of this write before its answer was lost, and may still be applying it. Do not repeat this write until the recovery reads establish its outcome.".to_string();
    if let Some(id) = callback_id {
        verdict.push_str(&format!(
            "\nlookup: read({{paths:[\"cairn:~/calls?sent={id}\"]}}) shows this call and its outcome if Cairn recorded it, and if this write outlived its answer Cairn sends this job one notice when it finishes. A record may not exist: if the lookup finds none, the effect is still unknown and the recovery reads below decide."
        ));
    }
    let (reads, omitted) = write_recovery_reads(submitted);
    if !reads.is_empty() {
        verdict.push_str(&format!(
            "\nrecovery: read({{paths:{}}})",
            serde_json::to_string(&reads).unwrap_or_default()
        ));
    }
    if omitted > 0 {
        verdict.push_str(&format!(
            "\nAlso read the {omitted} other target(s) this write named, as above."
        ));
    }
    verdict.push_str("\nCompare what they show with what this write asked for, then send only the changes that are still missing. An absent item is not proof the write did not apply, because it may still be landing: read again before concluding that.");
    let subject = submitted
        .get("commit_msg")
        .and_then(serde_json::Value::as_str)
        .and_then(|message| message.lines().next())
        .filter(|subject| !subject.trim().is_empty() && subject.trim() != "^");
    let edits_files = reads.iter().any(|read| read.starts_with("cairn:@/vcs/"));
    if let (Some(subject), true) = (subject, edits_files) {
        verdict.push_str(&format!(
            " A commit whose subject matches `{}` is not proof by itself either: confirm its diff carries these edits.",
            truncate_chars(subject, 120)
        ));
    }
    verdict
}

fn write_transport_error_result(
    outcome: &CallbackOutcome,
    callback_url: &str,
    tool: &str,
    submitted: &serde_json::Value,
    callback_id: Option<&str>,
) -> CallToolResult {
    let verdict = write_transport_verdict(outcome.failure.as_ref(), submitted, callback_id);
    CallToolResult::error(vec![ContentBlock::text(failure_with_verdict(
        outcome,
        callback_url,
        tool,
        &verdict,
    ))])
}

// WHY: cut with a note, never cap_text_result's footer: its "call again" would undo a no-repeat
// verdict.
#[allow(
    clippy::string_slice,
    reason = "the cut is walked back to a char boundary before slicing"
)]
fn failure_with_verdict(
    outcome: &CallbackOutcome,
    callback_url: &str,
    tool: &str,
    verdict: &str,
) -> String {
    const CUT_NOTE_RESERVE: usize = 64;
    let mut shown = outcome.clone();
    shown.result.clear();
    let frame = transport_error_message(&shown, callback_url, tool);
    let budget = MAX_RESULT_BYTES
        .saturating_sub(frame.len() + "\nverdict: ".len() + verdict.len() + CUT_NOTE_RESERVE);
    shown.result = if outcome.result.len() <= budget {
        outcome.result.clone()
    } else {
        let mut end = budget;
        while !outcome.result.is_char_boundary(end) {
            end -= 1;
        }
        format!(
            "{} [diagnostic cut: {end} of {} bytes shown]",
            &outcome.result[..end],
            outcome.result.len()
        )
    };
    format!(
        "{}\nverdict: {verdict}",
        transport_error_message(&shown, callback_url, tool)
    )
}

pub fn read_transport_error_text(outcome: &CallbackOutcome, callback_url: &str) -> String {
    failure_with_verdict(
        outcome,
        callback_url,
        "read",
        "No result was delivered for this read. A read observes and changes nothing, so retrying it is safe.",
    )
}

pub fn run_transport_error_result(
    outcome: &CallbackOutcome,
    callback_url: &str,
    is_wait: bool,
    commit_msg: Option<&str>,
) -> CallToolResult {
    let message = format!(
        "{}\nverdict: {}",
        transport_error_message(outcome, callback_url, "run"),
        run_transport_verdict(outcome.failure.as_ref(), is_wait, commit_msg)
    );
    CallToolResult::error(vec![ContentBlock::text(cap_text_result(&message, 0))])
}

pub(crate) fn handler_panic_result(
    tool: &str,
    panic_message: &str,
    dispatched: bool,
    submitted: Option<&serde_json::Value>,
    callback_id: Option<&str>,
) -> CallToolResult {
    let detail = truncate_chars(&redact_command(panic_message), 300);
    let text = if dispatched {
        let verdict = match tool {
            "read" => "A read changes nothing, so it is safe to retry.".to_string(),
            "write" => write_transport_verdict(
                None,
                submitted.unwrap_or(&serde_json::Value::Null),
                callback_id,
            ),
            "run" => "Effect unknown. The batch may have run, may still be running, and may have committed if it carried a `commit_msg`. Before reissuing it, read `cairn:~/batches` for a batch still running and `cairn:@/vcs/log?limit=5` for a commit it made: an unrefused reissue may run it twice.".to_string(),
            _ => "Effect unknown. The runner may have done what this call asked; observe its effect before repeating it.".to_string(),
        };
        format!(
            "Cairn's tool shim hit an internal error handling this `{tool}` call after sending it to the runner, and the runner's answer was lost.\nverdict: {verdict}"
        )
    } else {
        format!(
            "Cairn's tool shim hit an internal error handling this `{tool}` call before sending it to the runner.\nverdict: Not sent. Nothing this call asked for was done, so it is safe to retry."
        )
    };
    CallToolResult::error(vec![ContentBlock::text(format!(
        "{text}\ninternal error: {detail}"
    ))])
}

pub fn truncate_chars(text: &str, max: usize) -> String {
    text.chars().take(max).collect()
}

pub fn http_status_error_message(status: u16, reason: &str, request_bytes: usize) -> String {
    let mut message = format!(
        "Cairn's MCP callback gateway returned HTTP {status} {reason}. Request body was {request_bytes} bytes."
    );
    if status == 413 {
        message.push_str(
            " The payload exceeds the callback body-size limit; split the change into smaller \
             writes (fewer files per call, or a smaller content/patch).",
        );
    }
    message
}

pub const REFUSAL_META_KEY: &str = "cairn/refusal";

pub fn refused_callback_result(
    outcome: CallbackOutcome,
    class: cairn_common::protocol::RefusalClass,
) -> CallToolResult {
    let mut result = CallToolResult::error(tool_result_blocks(
        outcome.result,
        Vec::new(),
        &outcome.reminders,
        &outcome.reminder_images,
    ));
    let mut meta = serde_json::Map::new();
    meta.insert(REFUSAL_META_KEY.into(), class.word().into());
    result.meta = Some(rmcp::model::MetaObject(meta));
    result
}

pub fn refusal_class(result: &CallToolResult) -> Option<cairn_common::protocol::RefusalClass> {
    let class = result.meta.as_ref()?.get(REFUSAL_META_KEY)?;
    serde_json::from_value(class.clone()).ok()
}

pub fn change_callback_result(
    outcome: CallbackOutcome,
    callback_url: &str,
    tool: &str,
    submitted: &serde_json::Value,
    callback_id: Option<&str>,
) -> CallToolResult {
    if !outcome.transport_ok {
        return write_transport_error_result(&outcome, callback_url, tool, submitted, callback_id);
    }
    if let Some(class) = outcome.refusal {
        return refused_callback_result(outcome, class);
    }

    // WHY: never re-cut: a footer inviting another call would invite the write to run again.
    let report = cairn_common::delivery::change_result_text(&outcome.result);
    let body = tool_result_blocks(
        report.text,
        Vec::new(),
        &outcome.reminders,
        &outcome.reminder_images,
    );
    if report.is_error {
        CallToolResult::error(body)
    } else {
        CallToolResult::success(body)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::test_support::get_text;
    use cairn_common::protocol::CallbackResponse;
    use cairn_common::read::{ReadBatchEnvelope, RunBatchEnvelope};

    #[test]
    fn http_status_error_message_explains_413() {
        let msg = http_status_error_message(413, "Payload Too Large", 5_000_000);
        assert!(msg.contains("413"));
        assert!(msg.contains("5000000 bytes"));
        assert!(msg.contains("body-size limit"));
    }

    #[test]
    fn http_status_error_message_reports_other_statuses() {
        let msg = http_status_error_message(500, "Internal Server Error", 42);
        assert!(msg.contains("500"));
        assert!(msg.contains("42 bytes"));
        assert!(!msg.contains("body-size limit"));
    }

    #[test]
    fn a_handler_panic_says_whether_the_call_reached_the_runner() {
        let text = |result: &CallToolResult| {
            assert_eq!(result.is_error, Some(true));
            result.content[0].as_text().unwrap().text.clone()
        };
        assert_eq!(
            text(&handler_panic_result("run", "boom", false, None, None)),
            "Cairn's tool shim hit an internal error handling this `run` call before sending it to the runner.\nverdict: Not sent. Nothing this call asked for was done, so it is safe to retry.\ninternal error: boom"
        );
        let read = text(&handler_panic_result("read", "boom", true, None, None));
        assert!(read.contains("safe to retry"), "{read}");
        let run = text(&handler_panic_result("run", "boom", true, None, None));
        assert!(
            run.contains("Effect unknown") && run.contains("cairn:~/batches"),
            "{run}"
        );
        let submitted = serde_json::json!({
            "changes": [{"target": "cairn:~/todos", "mode": "append"}]
        });
        let write = text(&handler_panic_result(
            "write",
            "boom",
            true,
            Some(&submitted),
            None,
        ));
        assert!(
            write.contains("Effect unknown")
                && write.contains(r#"recovery: read({paths:["cairn:~/todos"]})"#)
                && !write.contains("cairn:~/calls?sent="),
            "{write}"
        );
        let with_id = text(&handler_panic_result(
            "write",
            "boom",
            true,
            Some(&submitted),
            Some("cb-7"),
        ));
        assert!(
            with_id.contains("Effect unknown")
                && with_id.contains(r#"read({paths:["cairn:~/calls?sent=cb-7"]})"#)
                && with_id.contains(r#"recovery: read({paths:["cairn:~/todos"]})"#),
            "{with_id}"
        );
        let unsent = text(&handler_panic_result(
            "write",
            "boom",
            false,
            Some(&submitted),
            Some("cb-7"),
        ));
        assert!(
            unsent.contains("Not sent") && !unsent.contains("cairn:~/calls?sent="),
            "{unsent}"
        );
        let long = text(&handler_panic_result(
            "run",
            &format!("Bearer abcdef {}", "✗".repeat(400)),
            false,
            None,
            None,
        ));
        assert!(long.contains("Bearer [REDACTED]"), "{long}");
        assert!(!long.contains("abcdef"), "{long}");
    }

    #[test]
    fn truncate_chars_does_not_panic_on_multibyte_boundary() {
        let body = "é".repeat(400);
        let truncated = truncate_chars(&body, 500);
        assert_eq!(truncated.chars().count(), 400);

        let long = "€".repeat(1000);
        let clamped = truncate_chars(&long, 200);
        assert_eq!(clamped.chars().count(), 200);
    }

    #[test]
    fn test_cap_text_result_short_text_unchanged() {
        let text = "line 1\nline 2\nline 3";
        let result = cap_text_result(text, 0);
        assert_eq!(result, text);
    }

    #[test]
    fn test_cap_text_result_truncates_at_line_boundary() {
        let line = "x".repeat(100);
        let lines: Vec<&str> =
            std::iter::repeat_n(line.as_str(), MAX_RESULT_BYTES / 100 + 100).collect();
        let text = lines.join("\n");
        assert!(text.len() > MAX_RESULT_BYTES);

        let result = cap_text_result(&text, 0);

        assert!(result.len() < text.len());
        assert!(result.contains("--- truncated"));
        assert!(result.contains("Call again with offset="));
        let content_part = result.split("\n\n--- truncated").next().unwrap();
        assert!(content_part.lines().all(|l| l.len() == 100));
    }

    #[test]
    fn test_cap_text_result_with_nonzero_offset() {
        let line = "x".repeat(100);
        let lines: Vec<&str> =
            std::iter::repeat_n(line.as_str(), MAX_RESULT_BYTES / 100 + 100).collect();
        let text = lines.join("\n");

        let result = cap_text_result(&text, 50);
        assert!(result.contains("lines 51-"));
        assert!(result.contains("Call again with offset="));
    }

    #[test]
    fn test_cap_text_result_no_newlines() {
        let text = "x".repeat(MAX_RESULT_BYTES + 1000);
        let result = cap_text_result(&text, 0);
        assert!(result.contains("--- truncated"));
        let kept = MAX_RESULT_BYTES - CAP_FOOTER_RESERVE;
        assert!(result.starts_with(&"x".repeat(kept)));
        assert!(!result.starts_with(&"x".repeat(kept + 1)));
        assert!(result.len() <= MAX_RESULT_BYTES, "{}", result.len());
    }

    #[test]
    fn test_cap_text_result_multibyte_utf8_boundary() {
        let prefix = "a".repeat(MAX_RESULT_BYTES - CAP_FOOTER_RESERVE - 1);
        let text = format!("{}é{}", prefix, "b".repeat(2000));
        assert!(text.len() > MAX_RESULT_BYTES);

        let result = cap_text_result(&text, 0);
        assert!(result.contains("--- truncated"));
        assert!(result.starts_with(&prefix));
    }

    #[test]
    fn test_cap_text_result_multibyte_utf8_with_newlines() {
        let line = format!("{}é", "z".repeat(99));
        assert_eq!(line.len(), 101);
        let num_lines = MAX_RESULT_BYTES / 101 + 100;
        let text = std::iter::repeat_n(line.as_str(), num_lines)
            .collect::<Vec<_>>()
            .join("\n");
        assert!(text.len() > MAX_RESULT_BYTES);

        let result = cap_text_result(&text, 0);
        assert!(result.contains("--- truncated"));
        let content_part = result.split("\n\n--- truncated").next().unwrap();
        for line in content_part.lines() {
            assert!(line.ends_with('é'), "Line should be intact: {:?}", line);
        }
    }

    fn failure(kind: CallbackFailureKind, secs: u64) -> CallbackFailure {
        CallbackFailure {
            kind,
            elapsed: std::time::Duration::from_secs(secs),
        }
    }

    #[test]
    fn the_class_comes_from_the_typed_failure() {
        let cases = [
            (CallbackFailureKind::ClientBuild, "client_build"),
            (CallbackFailureKind::Connect, "connect"),
            (CallbackFailureKind::Timeout, "timeout"),
            (CallbackFailureKind::Reset, "reset"),
            (CallbackFailureKind::RequestBody, "request_body"),
            (CallbackFailureKind::Request, "request"),
            (CallbackFailureKind::HttpStatus(504), "http_status 504"),
            (CallbackFailureKind::ResponseBody, "response_body"),
            (CallbackFailureKind::ResponseParse, "response_parse"),
        ];
        for (kind, class) in cases {
            let outcome = CallbackOutcome {
                result: "Error calling Tauri: anything".to_string(),
                failure: Some(failure(kind, 1)),
                ..Default::default()
            };
            assert_eq!(callback_failure_class(&outcome), class);
        }
        assert_eq!(
            callback_failure_class(&CallbackOutcome::default()),
            "unknown"
        );
    }

    #[test]
    fn a_wait_is_not_armed_unless_it_could_have_passed_the_inline_phase() {
        use CallbackFailureKind::*;
        let cases = [
            (Some(failure(Connect, 300)), WaitArming::NotArmed),
            (Some(failure(ClientBuild, 0)), WaitArming::NotArmed),
            (Some(failure(Reset, 1)), WaitArming::NotArmed),
            (Some(failure(Timeout, 44)), WaitArming::NotArmed),
            (Some(failure(Reset, 45)), WaitArming::MaybeArmed),
            (Some(failure(Timeout, 195)), WaitArming::MaybeArmed),
            (Some(failure(HttpStatus(504), 240)), WaitArming::MaybeArmed),
            (None, WaitArming::MaybeArmed),
        ];
        for (failure, expected) in cases {
            assert_eq!(wait_arming(failure.as_ref()), expected, "{failure:?}");
        }
    }

    #[test]
    fn the_run_verdict_names_what_the_batch_may_have_done() {
        use CallbackFailureKind::*;
        let never = run_transport_verdict(Some(&failure(Connect, 0)), false, Some("x"));
        assert!(
            never.contains("never reached the runner; nothing ran"),
            "{never}"
        );
        let early =
            run_transport_verdict(Some(&failure(Reset, 30)), false, Some("fix parser\n\nbody"));
        assert!(early.contains("may have run"), "{early}");
        assert!(
            early.contains("cairn:@/vcs/log?limit=5") && early.contains("`fix parser`"),
            "{early}"
        );
        let early_no_commit = run_transport_verdict(Some(&failure(Reset, 30)), false, None);
        assert!(!early_no_commit.contains("vcs/log"), "{early_no_commit}");
        let late = run_transport_verdict(Some(&failure(Timeout, 195)), false, Some("fix parser"));
        assert!(
            late.contains("may still be holding this batch durably"),
            "{late}"
        );
        assert!(
            late.contains("refused while the batch is held or parked"),
            "{late}"
        );
        assert!(
            late.contains("If a reissue is not refused")
                && late.contains("cairn:@/vcs/log?limit=5")
                && late.contains("`fix parser`"),
            "{late}"
        );
        assert!(!late.contains("Reissuing is safe"), "{late}");
        let late_no_commit = run_transport_verdict(Some(&failure(Timeout, 195)), false, None);
        assert!(
            late_no_commit.contains("may still be holding"),
            "{late_no_commit}"
        );
        assert!(!late_no_commit.contains("vcs/log"), "{late_no_commit}");
        let not_armed = run_transport_verdict(Some(&failure(Reset, 2)), true, None);
        assert!(not_armed.contains("NOT armed"), "{not_armed}");
        let maybe = run_transport_verdict(Some(&failure(Reset, 60)), true, None);
        assert!(maybe.contains("refuses the reissue"), "{maybe}");
        let all = [
            never,
            early,
            early_no_commit,
            late,
            late_no_commit,
            not_armed,
            maybe,
        ];
        for (i, a) in all.iter().enumerate() {
            for b in &all[i + 1..] {
                assert_ne!(a, b);
            }
        }
    }

    #[test]
    fn test_change_transport_failure_becomes_tool_error() {
        let outcome = CallbackOutcome {
            result: "Error calling Tauri: timeout: operation timed out [after 195.0s; x]"
                .to_string(),
            transport_ok: false,
            failure: Some(failure(CallbackFailureKind::Timeout, 195)),
            ..Default::default()
        };
        let submitted = serde_json::json!({
            "changes": [{"target": "cairn://p/CAIRN/1/messages", "mode": "append"}]
        });

        let result = change_callback_result(
            outcome,
            "http://user:secret@127.0.0.1:3847/api/mcp?token=secret",
            "write",
            &submitted,
            None,
        );

        assert!(result.is_error.unwrap_or(false));
        let text = get_text(&result);
        assert!(text.contains("MCP callback transport failed"));
        assert!(text.contains("tool: write"));
        assert!(text.contains("class: timeout"));
        assert!(text.contains("[after 195.0s"), "{text}");
        assert!(text.contains("http://127.0.0.1:3847/api/mcp"));
        assert!(!text.contains("user:secret"));
        assert!(!text.contains("token=secret"));
        assert!(
            text.contains("verdict: Effect unknown.")
                && text.contains(
                    "Do not repeat this write until the recovery reads establish its outcome."
                ),
            "{text}"
        );
        assert!(
            text.contains(r#"recovery: read({paths:["cairn://p/CAIRN/1/messages"]})"#),
            "{text}"
        );
    }

    #[test]
    fn only_a_proven_pre_send_failure_says_the_write_was_not_sent() {
        use CallbackFailureKind::*;
        let submitted = serde_json::json!({
            "changes": [{"target": "cairn:~/tasks", "mode": "append"}]
        });
        for kind in [ClientBuild, Connect] {
            let verdict = write_transport_verdict(Some(&failure(kind, 0)), &submitted, None);
            assert!(verdict.starts_with("Not sent."), "{kind:?}: {verdict}");
            assert!(!verdict.contains("recovery:"), "{kind:?}: {verdict}");
        }
        let unknown = [
            Some(failure(Timeout, 195)),
            Some(failure(Reset, 1)),
            Some(failure(RequestBody, 0)),
            Some(failure(Request, 0)),
            Some(failure(HttpStatus(504), 240)),
            Some(failure(HttpStatus(500), 0)),
            Some(failure(ResponseBody, 30)),
            Some(failure(ResponseParse, 30)),
            None,
        ];
        for failure in unknown {
            let verdict = write_transport_verdict(failure.as_ref(), &submitted, None);
            assert!(
                verdict.starts_with("Effect unknown.")
                    && verdict.contains("Do not repeat this write")
                    && !verdict.contains("Not sent")
                    && verdict.contains(r#"read({paths:["cairn:~/tasks"]})"#),
                "{failure:?}: {verdict}"
            );
        }
    }

    #[test]
    fn recovery_reads_follow_a_call_in_either_shape() {
        let reads = |item: serde_json::Value| {
            let array = serde_json::json!({ "changes": [item] });
            let string = serde_json::json!({ "changes": array["changes"].to_string() });
            let reads = write_recovery_reads(&array).0;
            assert_eq!(write_recovery_reads(&string).0, reads);
            reads
        };
        let merge = |rest: serde_json::Value| {
            let mut item = serde_json::json!({
                "target": "cairn://p/CAIRN/12/1/builder/create-pr", "mode": "patch"
            });
            let fields = item.as_object_mut().unwrap();
            fields.extend(rest.as_object().unwrap().clone());
            item
        };
        let plain = reads(merge(serde_json::json!({"payload": {"action": "merge"}})));
        assert_eq!(plain.len(), 3);
        for rest in [
            serde_json::json!({"payload": "{\"action\": \"merge\"}"}),
            serde_json::json!({"action": "merge"}),
        ] {
            assert_eq!(reads(merge(rest)), plain);
        }
    }

    #[test]
    fn recovery_reads_follow_each_target_class() {
        let reads = |changes: serde_json::Value| {
            write_recovery_reads(&serde_json::json!({ "changes": changes })).0
        };
        assert_eq!(
            reads(serde_json::json!([
                {"target": "cairn://p/CAIRN/messages", "mode": "append"},
                {"target": "cairn:~/tasks", "mode": "append"},
                {"target": "cairn:~/questions", "mode": "append"},
                {"target": "cairn:~/create-pr?x=1", "mode": "create"},
            ])),
            [
                "cairn://p/CAIRN/messages",
                "cairn:~/tasks",
                "cairn:~/questions",
                "cairn:~/create-pr",
            ]
        );
        assert_eq!(
            reads(serde_json::json!([
                {"target": "cairn:~/terminal/dev", "mode": "create"},
                {"target": "cairn://p/CAIRN/9/1/builder/tasks/explore", "mode": "patch"},
            ])),
            [
                "cairn:~/terminal/dev",
                "cairn:~/terminal",
                "cairn://p/CAIRN/9/1/builder/tasks/explore",
                "cairn://p/CAIRN/9/1/builder/tasks",
            ]
        );
        assert_eq!(
            reads(serde_json::json!([{
                "target": "cairn://p/CAIRN/12/1/builder/create-pr",
                "mode": "patch",
                "payload": {"action": "merge"}
            }])),
            [
                "cairn://p/CAIRN/12/1/builder/create-pr",
                "cairn://p/CAIRN/vcs/ancestry?to=cairn://p/CAIRN/12/1/builder",
                "cairn://p/CAIRN/12/1/builder",
            ]
        );
        assert_eq!(
            reads(serde_json::json!([{
                "target": "cairn:~/create-pr",
                "mode": "patch",
                "payload": {"action": "merge"}
            }])),
            ["cairn:~/create-pr", "cairn:@/vcs/ancestry", "cairn:~"]
        );
        assert_eq!(
            reads(serde_json::json!([
                {"target": "file:src/a.rs", "mode": "patch"},
                {"target": "file:src/b.rs", "mode": "create"},
                {"target": "file:/tmp/notes.md", "mode": "create"},
                {"target": "cairn:~/tasks", "mode": "append"},
                {"target": "cairn:~/tasks", "mode": "append"},
            ])),
            [
                "cairn:@/vcs/log?limit=5",
                "cairn:@/vcs/diff",
                "file:/tmp/notes.md",
                "cairn:~/tasks",
            ]
        );
    }

    #[test]
    fn recovery_reads_are_bounded() {
        let changes: Vec<_> = (0..12)
            .map(|n| serde_json::json!({"target": format!("cairn:~/db/t/{n}"), "mode": "patch"}))
            .collect();
        let submitted = serde_json::json!({ "changes": changes });
        let (reads, omitted) = write_recovery_reads(&submitted);
        assert_eq!((reads.len(), omitted), (MAX_RECOVERY_READS, 4));
        assert!(!verdict_text_invites_resubmission(
            &write_transport_verdict(None, &submitted, None)
        ));
        let verdict = write_transport_verdict(
            Some(&failure(CallbackFailureKind::Timeout, 9)),
            &submitted,
            None,
        );
        assert!(
            verdict.contains("Also read the 4 other target(s)"),
            "{verdict}"
        );
        let bare = write_transport_verdict(None, &serde_json::Value::Null, None);
        assert!(
            bare.contains("Do not repeat") && !bare.contains("recovery:"),
            "{bare}"
        );
    }

    fn verdict_text_invites_resubmission(text: &str) -> bool {
        text.contains("offset=") || text.contains("Call again")
    }

    #[test]
    fn the_no_repeat_verdict_survives_an_oversized_failure() {
        let huge_diagnostic = CallbackOutcome {
            result: format!(
                "Cairn's MCP callback gateway returned HTTP 502. {}",
                "x\n".repeat(40_000)
            ),
            failure: Some(failure(CallbackFailureKind::HttpStatus(502), 60)),
            ..Default::default()
        };
        let changes: Vec<_> = (0..12)
            .map(|n| {
                let long = "y".repeat(if n % 2 == 0 { 400 } else { 5_000 });
                serde_json::json!({"target": format!("cairn:~/db/t/{n}{long}"), "mode": "patch"})
            })
            .collect();
        let long_targets = serde_json::json!({ "changes": changes });
        for (outcome, submitted) in [
            (
                huge_diagnostic.clone(),
                serde_json::json!({"changes": [{"target": "cairn:~/tasks", "mode": "append"}]}),
            ),
            (huge_diagnostic, long_targets.clone()),
            (
                CallbackOutcome {
                    failure: Some(failure(CallbackFailureKind::Timeout, 195)),
                    ..Default::default()
                },
                long_targets,
            ),
        ] {
            let result = change_callback_result(
                outcome,
                "http://127.0.0.1:3847/api/mcp",
                "write",
                &submitted,
                None,
            );
            let text = get_text(&result);
            assert!(text.len() <= MAX_RESULT_BYTES, "{} bytes", text.len());
            assert!(
                text.contains(
                    "Do not repeat this write until the recovery reads establish its outcome."
                ) && text.contains("An absent item is not proof"),
                "{text}"
            );
            assert!(!verdict_text_invites_resubmission(text), "{text}");
        }
        let read = read_transport_error_text(
            &CallbackOutcome {
                result: "z\n".repeat(40_000),
                failure: Some(failure(CallbackFailureKind::Reset, 3)),
                ..Default::default()
            },
            "http://127.0.0.1:3847/api/mcp",
        );
        assert!(read.len() <= MAX_RESULT_BYTES && read.contains("retrying it is safe"));
        assert!(
            read.contains("[diagnostic cut:") && !read.contains("offset="),
            "{read}"
        );
    }

    #[test]
    fn a_matching_commit_subject_is_not_proof() {
        let timeout = failure(CallbackFailureKind::Timeout, 195);
        let files = serde_json::json!({
            "changes": [{"target": "file:src/a.rs", "mode": "patch"}],
            "commit_msg": "tighten parser\n\nbody"
        });
        let verdict = write_transport_verdict(Some(&timeout), &files, None);
        assert!(
            verdict.contains("`tighten parser` is not proof by itself")
                && verdict.contains("An absent item is not proof"),
            "{verdict}"
        );
        let amend = serde_json::json!({
            "changes": [{"target": "file:src/a.rs", "mode": "patch"}],
            "commit_msg": "^"
        });
        assert!(!write_transport_verdict(Some(&timeout), &amend, None).contains("subject"));
        let resource = serde_json::json!({
            "changes": [{"target": "cairn:~/tasks", "mode": "append"}],
            "commit_msg": "tighten parser"
        });
        assert!(!write_transport_verdict(Some(&timeout), &resource, None).contains("subject"));
    }

    #[test]
    fn a_lost_read_is_safe_to_retry_and_claims_no_cancellation() {
        let outcome = CallbackOutcome {
            result: "Error calling Tauri: reset: closed [after 3.0s; x]".to_string(),
            failure: Some(failure(CallbackFailureKind::Reset, 3)),
            ..Default::default()
        };
        let text = read_transport_error_text(&outcome, "http://u:p@127.0.0.1:3847/api/mcp?t=s");
        assert!(
            text.contains("tool: read") && text.contains("class: reset"),
            "{text}"
        );
        assert!(text.contains("[after 3.0s"), "{text}");
        assert!(
            text.contains("No result was delivered") && text.contains("retrying it is safe"),
            "{text}"
        );
        assert!(!text.contains("cancel"), "{text}");
        assert!(!text.contains("u:p") && !text.contains("t=s"), "{text}");
    }

    #[test]
    fn a_refused_change_is_a_tool_error_naming_its_class() {
        let outcome = CallbackOutcome {
            result: "This run is no longer served.".into(),
            transport_ok: true,
            refusal: Some(cairn_common::protocol::RefusalClass::JobEnded),
            ..Default::default()
        };
        let result = change_callback_result(
            outcome,
            "http://127.0.0.1:3847/api/mcp",
            "write",
            &serde_json::Value::Null,
            None,
        );
        assert!(result.is_error.unwrap_or(false));
        assert_eq!(get_text(&result), "This run is no longer served.");
        assert_eq!(
            refusal_class(&result),
            Some(cairn_common::protocol::RefusalClass::JobEnded)
        );

        let served = change_callback_result(
            CallbackOutcome {
                result: r#"{"applied":[],"failures":[]}"#.into(),
                transport_ok: true,
                ..Default::default()
            },
            "http://127.0.0.1:3847/api/mcp",
            "write",
            &serde_json::Value::Null,
            None,
        );
        assert_eq!(refusal_class(&served), None);
    }

    #[test]
    fn test_change_report_failure_becomes_tool_error() {
        let report = serde_json::json!({
            "applied": [],
            "failures": [{
                "index": 1,
                "target": "src/lib.rs",
                "mode": "patch",
                "kind": "file",
                "error": "old_string not found"
            }],
            "partial_success": true
        })
        .to_string();
        let outcome = CallbackOutcome {
            result: report,
            transport_ok: true,
            ..Default::default()
        };

        let result = change_callback_result(
            outcome,
            "http://127.0.0.1:3847/api/mcp",
            "write",
            &serde_json::Value::Null,
            None,
        );

        assert!(result.is_error.unwrap_or(false));
        let text = get_text(&result);
        assert!(text.contains("1 of 1 changes failed: [1] src/lib.rs patch"));
        assert!(text.contains("old_string not found"));
        assert!(text.contains("partial_success"));
    }

    #[test]
    fn test_stopped_change_report_is_a_tool_error_without_failures() {
        let report = serde_json::json!({
            "applied": [{"index": 0, "target": "cairn:~/todos", "mode": "patch"}],
            "unsettled": [{
                "index": 1,
                "target": "cairn:~/plan",
                "mode": "patch",
                "state": "not_started",
                "note": "not applied: the write was stopped before this item"
            }],
            "partial_success": true
        })
        .to_string();
        let result = change_callback_result(
            CallbackOutcome {
                result: report,
                transport_ok: true,
                ..Default::default()
            },
            "http://127.0.0.1:3847/api/mcp",
            "write",
            &serde_json::Value::Null,
            None,
        );

        assert!(result.is_error.unwrap_or(false));
        let text = get_text(&result);
        assert!(
            text.starts_with("1 of 2 changes were stopped before they settled (1 not started)"),
            "{text}"
        );
        assert!(!text.contains("failed"), "{text}");
    }

    #[test]
    fn test_change_report_failure_before_blocking_result_becomes_tool_error() {
        let report = serde_json::json!({
            "applied": [],
            "failures": [{
                "index": 0,
                "target": "cairn://p/MISSING/messages",
                "mode": "append",
                "kind": "resource",
                "error": "No project found"
            }]
        })
        .to_string();
        let outcome = CallbackOutcome {
            result: format!("{report}\n\nTask append target node not found"),
            transport_ok: true,
            ..Default::default()
        };

        let result = change_callback_result(
            outcome,
            "http://127.0.0.1:3847/api/mcp",
            "write",
            &serde_json::Value::Null,
            None,
        );

        assert!(result.is_error.unwrap_or(false));
        let text = get_text(&result);
        assert!(text.contains("1 of 1 changes failed: [0] cairn://p/MISSING/messages append"));
        assert!(text.contains("Task append target node not found"));
    }

    #[test]
    fn test_change_commit_failure_becomes_tool_error() {
        let report = serde_json::json!({
            "applied": [{
                "index": 0,
                "target": "src/lib.rs",
                "mode": "patch",
                "kind": "file",
                "summary": "updated"
            }],
            "commit": {
                "status": "failed",
                "sha": null,
                "pr_number": null,
                "message": "git commit failed"
            }
        })
        .to_string();
        let outcome = CallbackOutcome {
            result: report,
            transport_ok: true,
            ..Default::default()
        };

        let result = change_callback_result(
            outcome,
            "http://127.0.0.1:3847/api/mcp",
            "write",
            &serde_json::Value::Null,
            None,
        );

        assert!(result.is_error.unwrap_or(false));
        let text = get_text(&result);
        assert!(text.contains("change commit failed"));
        assert!(text.contains("git commit failed"));
    }

    #[test]
    fn test_successful_change_report_remains_success() {
        let report = serde_json::json!({
            "applied": [],
            "commit": {
                "status": "committed",
                "sha": "abc1234",
                "pr_number": null,
                "message": null
            }
        })
        .to_string();
        let outcome = CallbackOutcome {
            result: report,
            transport_ok: true,
            ..Default::default()
        };

        let result = change_callback_result(
            outcome,
            "http://127.0.0.1:3847/api/mcp",
            "write",
            &serde_json::Value::Null,
            None,
        );

        assert!(!result.is_error.unwrap_or(false));
        assert!(get_text(&result).contains("committed"));
    }
    #[test]
    fn read_envelope_parses_clean_with_reminders_as_data() {
        let envelope = cairn_common::read::ReadBatchEnvelope {
            text: "=== file:a.rs [lines 1\u{2013}1 of 1] ===\n     1\ta".to_string(),
            images: vec![],
            segments: vec![],
            affordances: vec![],
            bodies: None,
        };
        let response = CallbackResponse {
            result: serde_json::to_string(&envelope).unwrap(),
            artifact_uri: None,
            reminder_images: Vec::new(),
            reminders: vec![
                "[Direct message from planner] hello mid-turn".to_string(),
                "The worktree has uncommitted changes. Commit them.".to_string(),
            ],
            refusal: None,
        };

        let parsed: ReadBatchEnvelope = serde_json::from_str(&response.result)
            .expect("handler content stays parseable as the bare envelope");
        assert_eq!(parsed.text, envelope.text);

        let assembled = assemble_reminders(parsed.text, &response.reminders);
        assert!(assembled.contains("[Direct message from planner] hello mid-turn"));
        assert!(assembled.contains("The worktree has uncommitted changes"));
        assert_eq!(assembled.matches("<system-reminder>").count(), 2);
    }

    #[test]
    fn run_envelope_image_becomes_a_content_block() {
        let envelope = RunBatchEnvelope {
            text: "=== look ===\nAX tree".to_string(),
            images: vec![cairn_common::read::ImageBlock::inline("image/png", "b64")],
            invalid_input: false,
            data: None,
            over_ceiling: None,
            items: Vec::new(),
            batch: None,
            handle: None,
            timeout_summary: None,
        };
        let serialized = serde_json::to_string(&envelope).unwrap();
        let parsed: RunBatchEnvelope = serde_json::from_str(&serialized).unwrap();

        let blocks = tool_result_blocks(parsed.text, parsed.images, &["r".to_string()], &[]);
        assert_eq!(blocks.len(), 2);
        let text = blocks[0].as_text().expect("first block is text");
        assert!(text.text.starts_with("=== look ===\nAX tree"));
        assert!(text.text.ends_with("</system-reminder>"));
        let image_block = blocks[1].as_image().expect("second block is an image");
        assert_eq!(image_block.mime_type, "image/png");
        assert_eq!(image_block.data, "b64");
    }

    fn shape(blocks: &[ContentBlock]) -> Vec<String> {
        blocks
            .iter()
            .map(|block| match (block.as_text(), block.as_image()) {
                (Some(text), _) => format!("T:{}", text.text),
                (_, Some(image)) => format!("I:{}", image.data),
                _ => panic!("unexpected block {block:?}"),
            })
            .collect()
    }

    fn image(data: &str) -> cairn_common::read::ImageBlock {
        cairn_common::read::ImageBlock::inline("image/png", data)
    }

    #[test]
    fn a_failed_cell_delivers_its_emissions_in_order() {
        let cell = cairn_common::js_call::CellEnvelope {
            text: "before\nafter".into(),
            images: vec![image("a").placed_at("before".len())],
            js_failed: true,
        };
        let raw = serde_json::to_string(&cell).unwrap();
        let result = js_cell_result(&raw, &[], &[]);
        assert_eq!(result.is_error, Some(true));
        assert_eq!(shape(&result.content), ["T:before", "I:a", "T:after"]);
    }

    #[test]
    fn a_messages_images_follow_its_text_and_the_tools_own_images_stay_before_it() {
        let sent = |at: Option<usize>| cairn_common::read::ImageBlock {
            at,
            ..image("tool")
        };
        for at in [None, Some(4)] {
            let blocks = tool_result_blocks(
                "body".to_string(),
                vec![sent(at)],
                &["note".to_string()],
                &[image("pasted")],
            );
            let shape = shape(&blocks);
            assert_eq!(shape[..2], ["T:body", "I:tool"]);
            assert!(shape[2].contains("note"), "{shape:?}");
            assert_eq!(shape[3..], ["I:pasted"]);
        }
    }

    #[test]
    fn a_write_and_a_refusal_carry_the_message_and_its_image() {
        let outcome = |refusal| CallbackOutcome {
            result: r#"{"applied":[],"failures":[]}"#.into(),
            reminders: vec!["note".into()],
            reminder_images: vec![image("pasted")],
            transport_ok: true,
            failure: None,
            refusal,
        };
        for refusal in [None, Some(cairn_common::protocol::RefusalClass::OutOfScope)] {
            let result = change_callback_result(
                outcome(refusal),
                "http://127.0.0.1",
                "write",
                &serde_json::json!({}),
                None,
            );
            let shape = shape(&result.content);
            assert!(shape[0].contains("note"), "{shape:?}");
            assert_eq!(shape[1..], ["I:pasted"]);
        }
    }

    #[test]
    fn an_answer_without_images_reads_and_writes_as_it_did_before_they_existed() {
        let older = r#"{"result":"ok","reminders":["note"]}"#;
        let read: CallbackResponse = serde_json::from_str(older).unwrap();
        assert!(read.reminder_images.is_empty());
        assert_eq!(serde_json::to_string(&read).unwrap(), older);
    }

    #[test]
    fn an_interleaved_run_result_keeps_its_block_order() {
        let text = "=== look ===\ncaption\n=== echo after ===\nafter".to_string();
        let blocks = tool_result_blocks(
            text,
            vec![image("a").placed_at("=== look ===\n".len())],
            &["note".to_string()],
            &[],
        );
        assert_eq!(
            shape(&blocks),
            [
                "T:=== look ===",
                "I:a",
                "T:caption\n=== echo after ===\nafter\n\n<system-reminder>\nnote\n</system-reminder>",
            ]
        );
    }

    #[test]
    fn an_interleaved_read_result_puts_the_image_between_its_segments() {
        let first = "=== cairn:~/browser?screenshot ===\n![browser](cairn://p/x/1/images/1)";
        let text = format!("{first}\n=== file:a.rs ===\n1\tfn main() {{}}");
        let blocks = tool_result_blocks(
            text,
            vec![image("shot").placed_at(first.len())],
            &["note".to_string()],
            &[],
        );
        let shape = shape(&blocks);
        assert_eq!(shape[0], format!("T:{first}"));
        assert_eq!(shape[1], "I:shot");
        assert!(shape[2].starts_with("T:=== file:a.rs ==="));
        assert!(
            shape[2].ends_with("</system-reminder>"),
            "the reminder rides the final text block"
        );
        assert_eq!(shape.len(), 3);
    }

    #[test]
    fn assemble_reminders_is_noop_without_reminders() {
        let content = "plain result".to_string();
        assert_eq!(assemble_reminders(content.clone(), &[]), content);
    }

    #[test]
    fn assemble_reminders_wraps_each_body_in_delivery_order() {
        let out = assemble_reminders(
            "body".to_string(),
            &["first".to_string(), "second".to_string()],
        );
        assert_eq!(
            out,
            "body\n\n<system-reminder>\nfirst\n</system-reminder>\n\n<system-reminder>\nsecond\n</system-reminder>"
        );
    }
}
