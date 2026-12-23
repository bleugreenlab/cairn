use cairn_common::callback_contract::{effective_answer_bound, HostAnswerBound};
use cairn_core::internal::callback::delivery::{
    short_detail, Delivery, DropAction, ItemState, WriteSnapshot,
};
use cairn_core::internal::callback::dispatch_types::DispatchOutput;
use cairn_core::internal::callback::types::is_change_tool_name;
use cairn_core::internal::callback::types::McpCallbackRequest;
use cairn_core::internal::security::{Crossing, ObservedSafe};
use std::time::Duration;

const SHOWN_READ_TARGETS: usize = 5;

const RUNNING_NOTE: &str =
    "still running when Cairn answered: it finishes, and the write stops after it";
const WILL_NOT_RUN_NOTE: &str =
    "will not run: Cairn stopped the write before this item when its answer bound passed";
const NOT_APPLIED_NOTE: &str = "prepared, but stopped before it took effect: it will not run";
const UNCONFIRMED_NOTE: &str =
    "cannot be vouched for either way: read its target before repeating it";
const FAILED_NOTE: &str =
    "failed before Cairn answered; the write's final outcome carries the full error";
const RETRANSMISSION_NOTE: &str = "an earlier delivery of this same call holds it: read the call's outcome record before repeating it";

pub fn answer_deadline(
    request: &McpCallbackRequest,
    delivery: &Delivery,
) -> Option<tokio::time::Instant> {
    let bound = raced_bound(request)?;
    Some(tokio::time::Instant::from_std(delivery.started_at()?) + bound)
}

fn raced_bound(request: &McpCallbackRequest) -> Option<Duration> {
    let raced = matches!(request.tool.as_str(), "read" | "read_batch" | "search")
        || is_change_tool_name(&request.tool);
    match (raced, effective_answer_bound(request)) {
        (true, HostAnswerBound::Bounded(bound)) => Some(bound),
        _ => None,
    }
}

pub enum Raced<T> {
    Finished(T),
    AtDeadline(DeadlineAnswer),
}

pub struct DeadlineAnswer {
    pub output: ObservedSafe<DispatchOutput>,
    pub action: DropAction,
    pub handle: Option<String>,
    pub bound: Duration,
}

pub async fn race_answer<T>(
    request: &McpCallbackRequest,
    delivery: &Delivery,
    work: &mut tokio::task::JoinHandle<T>,
) -> Raced<Result<T, tokio::task::JoinError>> {
    let Some(deadline) = answer_deadline(request, delivery) else {
        return Raced::Finished(work.await);
    };
    delivery.note_deadline(deadline.into_std());
    if let Ok(finished) = tokio::time::timeout_at(deadline, &mut *work).await {
        return Raced::Finished(finished);
    }
    let Some((action, snapshot)) = delivery.on_deadline() else {
        return Raced::Finished(work.await);
    };
    if action == DropAction::Abort {
        work.abort();
    }
    let bound = raced_bound(request).unwrap_or_default();
    let (content, handle) = if is_change_tool_name(&request.tool) {
        write_answer(request, action, &snapshot, bound)
    } else {
        (read_answer(request, bound), None)
    };
    Raced::AtDeadline(DeadlineAnswer {
        output: ObservedSafe::observe(
            DispatchOutput {
                content,
                ..Default::default()
            },
            Crossing::FinalResponse,
        ),
        action,
        handle,
        bound,
    })
}

fn write_answer(
    request: &McpCallbackRequest,
    action: DropAction,
    snapshot: &WriteSnapshot,
    bound: Duration,
) -> (String, Option<String>) {
    use cairn_core::internal::callback::target::{target_family, TargetFamily};
    let handle = request
        .run_id
        .as_ref()
        .and_then(|_| crate::handlers::write::outcome::confirmed_write_id(request, snapshot))
        .map(|id| format!("cairn:~/writes/{id}"));
    let payload = cairn_common::call_shape::shaped(&request.tool, &request.payload);
    let changes = payload
        .get("changes")
        .and_then(serde_json::Value::as_array)
        .map(Vec::as_slice)
        .unwrap_or_default();
    let (mut applied, mut failures, mut unsettled) = (Vec::new(), Vec::new(), Vec::new());
    let mut counts: Vec<(&str, usize)> = Vec::new();
    for (index, change) in changes.iter().enumerate() {
        let field = |key: &str| {
            change
                .get(key)
                .and_then(serde_json::Value::as_str)
                .unwrap_or_default()
                .to_string()
        };
        let (target, mode) = (field("target"), field("mode"));
        let file = matches!(target_family(&target), Ok(TargetFamily::File));
        let kind = if file { "file" } else { "resource" };
        let state = match snapshot.retransmission {
            true => ItemState::Unconfirmed,
            false => snapshot
                .items
                .get(index)
                .copied()
                .unwrap_or(ItemState::NotStarted),
        };
        let label = state_label(state);
        match counts.iter_mut().find(|(seen, _)| *seen == label) {
            Some((_, count)) => *count += 1,
            None => counts.push((label, 1)),
        }
        match state {
            ItemState::Applied => {
                let detail = snapshot.details.get(index).cloned().flatten();
                let summary = match (file, snapshot.commit.as_deref(), detail) {
                    (true, Some(sha), _) => format!("applied in commit {}", short_sha(sha)),
                    (_, _, Some(detail)) => format!("applied: {detail}"),
                    _ => "applied".to_string(),
                };
                applied.push(serde_json::json!({
                    "index": index, "target": target, "mode": mode, "kind": kind, "summary": summary,
                }));
            }
            ItemState::Failed => failures.push(serde_json::json!({
                "index": index, "target": target, "mode": mode, "kind": kind, "error": FAILED_NOTE,
            })),
            ItemState::Running
            | ItemState::NotStarted
            | ItemState::NotApplied
            | ItemState::Unconfirmed => {
                let note = match state {
                    _ if snapshot.retransmission => RETRANSMISSION_NOTE,
                    ItemState::Running => RUNNING_NOTE,
                    ItemState::NotApplied => NOT_APPLIED_NOTE,
                    ItemState::Unconfirmed => UNCONFIRMED_NOTE,
                    _ => WILL_NOT_RUN_NOTE,
                };
                unsettled.push(serde_json::json!({
                    "index": index, "target": target, "mode": mode, "state": state, "note": note,
                }));
            }
        }
    }
    let notice = action == DropAction::Finish && request.run_id.is_some();
    let summary = match (snapshot.retransmission, handle.as_deref()) {
        (true, Some(handle)) => format!(
            "This write had not finished when its {} answer bound passed. It is a repeat delivery of a call an earlier delivery is still applying, so this delivery applied nothing itself; the call's outcome is recorded at `{handle}`: read it before repeating any part of this write.",
            seconds(bound)
        ),
        _ => write_summary(&counts, bound, action, handle.as_deref(), notice),
    };
    let report = serde_json::json!({
        "applied": applied,
        "failures": failures,
        "unsettled": unsettled,
        "partial_success": !applied.is_empty() && !failures.is_empty(),
        "deadline": {
            "bound_ms": u64::try_from(bound.as_millis()).unwrap_or(u64::MAX),
            "outcome": handle,
            "notice": notice,
            "summary": summary,
        },
    });
    (report.to_string(), handle)
}

fn state_label(state: ItemState) -> &'static str {
    match state {
        ItemState::Applied => "applied",
        ItemState::Failed => "failed",
        ItemState::Running => "still running",
        ItemState::NotStarted => "will not run",
        ItemState::NotApplied => "prepared but not applied",
        ItemState::Unconfirmed => "unconfirmed",
    }
}

fn write_summary(
    counts: &[(&str, usize)],
    bound: Duration,
    action: DropAction,
    handle: Option<&str>,
    notice: bool,
) -> String {
    let tally = counts
        .iter()
        .map(|(label, count)| format!("{count} {label}"))
        .collect::<Vec<_>>()
        .join(", ");
    // WHY: the outcome address precedes the tally because a failed call's
    // analytics row keeps only the first 300 characters of its text.
    let what_next = match (action, handle, notice) {
        (DropAction::Abort, _, _) => {
            "Nothing of it was applied and nothing will be: repeating it is safe.".to_string()
        }
        (DropAction::Finish, Some(handle), _) => format!(
            "Its outcome will be recorded at `{handle}`, and one notice will follow when it finishes: read either before repeating any part of this write."
        ),
        (DropAction::Finish, None, true) => "Cairn holds no confirmed outcome record for it. One notice will follow when it finishes: wait for it before repeating any part of this write.".to_string(),
        (DropAction::Finish, None, false) => "This call has no run, so no notice will follow: read the targets of its applied and running items before repeating any part of it.".to_string(),
    };
    let mut text = format!(
        "This write had not finished when its {} answer bound passed. {what_next}",
        seconds(bound)
    );
    if !tally.is_empty() {
        text.push_str(&format!(" So far: {tally}."));
    }
    text
}

fn read_answer(request: &McpCallbackRequest, bound: Duration) -> String {
    let targets = cairn_core::internal::callback::reminders::read_targets(&request.payload);
    let named = match targets.len() {
        0 => String::new(),
        n => {
            let mut shown = targets
                .iter()
                .take(SHOWN_READ_TARGETS)
                .map(|target| format!("`{}`", short_detail(target)))
                .collect::<Vec<_>>()
                .join(", ");
            if n > SHOWN_READ_TARGETS {
                shown.push_str(&format!(" and {} more", n - SHOWN_READ_TARGETS));
            }
            format!(" (reading {shown})")
        }
    };
    let mut text = format!(
        "This read did not answer in {}, so Cairn stopped waiting for it and cancelled its dispatch{named}. No result was delivered and none will be.",
        seconds(bound)
    );
    let consumed: Vec<String> = targets
        .iter()
        .filter(|target| claims_new_terminal_output(target))
        .map(|target| format!("`{}`", short_detail(target)))
        .collect();
    let may_be_artifact = targets
        .iter()
        .any(|target| target.starts_with("cairn:") && !target.contains("/terminal/"));
    if !consumed.is_empty() {
        text.push_str(&format!(
            " Reading {} for new output may already have consumed its unread output: read it again without `new=true`, or with `offset=-N` for its last N lines.",
            consumed.join(", ")
        ));
    }
    if may_be_artifact {
        text.push_str(" If a target is a node artifact, this read may still have been recorded as seeing its current version, the one `confirmed:true` vouches for: read it again before confirming it.");
    }
    text.push_str(if consumed.is_empty() && !may_be_artifact {
        " Reading again is safe."
    } else {
        " Reading again is otherwise safe."
    });
    text.push_str(" Work it had already handed to a blocking thread or another machine may still run to its end, but its result is discarded.");
    if request.tool != "read_batch" {
        return text;
    }
    let envelope = cairn_common::read::ReadBatchEnvelope {
        text: text.clone(),
        images: Vec::new(),
        segments: Vec::new(),
        affordances: Vec::new(),
        bodies: None,
    };
    serde_json::to_string(&envelope).unwrap_or(text)
}

fn claims_new_terminal_output(target: &str) -> bool {
    let Some((path, query)) = target.split_once('?') else {
        return false;
    };
    path.contains("/terminal/")
        && query.split('&').any(|pair| {
            matches!(
                pair.split_once('=').unwrap_or((pair, "true")),
                ("new", "true" | "1")
            )
        })
}

fn seconds(bound: Duration) -> String {
    let millis = bound.as_millis();
    match millis {
        1000 => "1 second".to_string(),
        m if m % 1000 == 0 => format!("{} seconds", m / 1000),
        m if m < 1000 => format!("{m} ms"),
        _ => format!("{:.1} seconds", bound.as_secs_f64()),
    }
}

fn short_sha(sha: &str) -> &str {
    &sha[..sha.len().min(12)]
}

#[cfg(test)]
mod tests;
