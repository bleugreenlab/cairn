use crate::agent_process::stream::TranscriptEvent;
use crate::callback::write_replay;
use crate::orchestrator::Orchestrator;
use crate::runs::batches::settlement::{
    run_batch_lost_to_restart_text, run_batch_lost_with_process_text,
};
use crate::runs::tool_use_correlation::answered_or_actively_owned_ids;
use crate::transcripts::stream_store::{self, EventInsert};
use cairn_common::ids;
use cairn_core_base::storage::{run_db_blocking, DbResult, LocalDb, RowExt};
use cairn_db::storage::tool_calls::{self, StoredPayload, ToolCall};
use cairn_session::agent_process::stream::{ToolUseInfo, TranscriptJson};
use std::collections::{HashMap, HashSet};

#[derive(Debug, Clone, PartialEq, Eq)]
#[doc(hidden)]
pub enum InterruptCause {
    UserStop,
    HostRestart,
    RunnerOutage(crate::runs::outage::RunnerOutage),
    ProcessLost {
        exit_reason: String,
    },
    Resolution {
        exit_reason: String,
    },
    TurnEnded {
        still_open: crate::runs::batches::open_calls::StillOpen,
        detaching: std::collections::BTreeMap<String, String>,
    },
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[doc(hidden)]
pub enum CallEffect {
    None,
    Unknown,
    Partial,
    Landed,
}

impl CallEffect {
    pub(crate) fn as_str(self) -> &'static str {
        match self {
            Self::None => "none",
            Self::Unknown => "unknown",
            Self::Partial => "partial",
            Self::Landed => "landed",
        }
    }
}

#[derive(Debug, Clone)]
struct PendingToolResult {
    tool_use_id: String,
    tool_name: String,
    session_id: Option<String>,
    parent_tool_use_id: Option<String>,
    result: String,
    is_error: bool,
    reason: &'static str,
    effect: Option<CallEffect>,
    exit_reason: Option<String>,
    seal_report: Option<String>,
}

fn normalized_tool_name(name: &str) -> &str {
    name.rsplit("__").next().unwrap_or(name)
}

fn is_run_tool_call(name: &str, input: &serde_json::Value) -> bool {
    let normalized = normalized_tool_name(name).to_ascii_lowercase();
    normalized == "run"
        || normalized == "bash"
        || name == "Bash"
        || input.get("command").is_some_and(|value| value.is_string())
}

fn is_write_tool_call(name: &str) -> bool {
    normalized_tool_name(name).eq_ignore_ascii_case("write")
}

const POST_EFFECT_STOP_ANNOTATION: &str =
    "The user stopped the turn after this write took effect. The applied report below is authoritative. Do not retry this write.";

const DURING_WRITE_STOP_ANNOTATION: &str =
    "The user stopped the turn during this write. Items under applied took effect; do not resend them. Items under unsettled did not finish: one in state not_started or not_applied did not take effect, and the target of one in state unconfirmed must be read before retrying it.";

const WRITE_STOP_WAIT: std::time::Duration = std::time::Duration::from_secs(3);

const PROCESS_END_DRAIN: std::time::Duration = std::time::Duration::from_secs(5);

pub(crate) const USER_STOP_TOOL_RESULT: &str = "Run interrupted by user stop.";

fn annotate_write_report(report: &str, key: &str, annotation: &str) -> String {
    let Ok(mut value) = serde_json::from_str::<serde_json::Value>(report) else {
        return format!("{annotation}\n{report}");
    };
    let Some(object) = value.as_object_mut() else {
        return format!("{annotation}\n{report}");
    };
    object.insert(
        key.to_string(),
        serde_json::Value::String(annotation.to_string()),
    );
    serde_json::to_string(&value).unwrap_or_else(|_| report.to_string())
}

fn annotate_stopped_write_report(report: &str) -> String {
    annotate_write_report(
        report,
        "interrupted_during_write",
        DURING_WRITE_STOP_ANNOTATION,
    )
}

async fn write_ledger_row(
    db: &LocalDb,
    run_id: &str,
    tool_use_id: &str,
) -> DbResult<Option<LedgerRow>> {
    let run_id = run_id.to_string();
    let tool_use_id = tool_use_id.to_string();
    db.read(|conn| {
        let run_id = run_id.clone();
        let tool_use_id = tool_use_id.clone();
        Box::pin(async move {
            let mut rows = conn
                .query(
                    "SELECT report, finalized, callback_id,
                            (SELECT number FROM tool_calls
                              WHERE run_id = ?1 AND tool_use_id = ?2 AND +verb = 'write'
                              ORDER BY number DESC LIMIT 1)
                       FROM write_replay_ledger
                      WHERE run_id = ?1 AND tool_use_id = ?2",
                    (run_id.as_str(), tool_use_id.as_str()),
                )
                .await?;
            Ok(match rows.next().await? {
                Some(row) => Some(LedgerRow {
                    report: row.text(0)?,
                    finalized: row.i64(1)? != 0,
                    outcome_path: crate::callback::calls::write_path(
                        row.opt_text(2)?.as_deref(),
                        row.opt_i64(3)?,
                        &tool_use_id,
                    ),
                }),
                None => None,
            })
        })
    })
    .await
}

async fn stopped_write_result(
    orch: &Orchestrator,
    db: &LocalDb,
    run_id: &str,
    tool_use_id: &str,
    input: &serde_json::Value,
) -> DbResult<Option<String>> {
    let deadline = tokio::time::Instant::now() + WRITE_STOP_WAIT;
    loop {
        let Some(LedgerRow { report: row, .. }) = write_ledger_row(db, run_id, tool_use_id).await?
        else {
            return Ok(None);
        };
        if !write_replay::is_pending(&row) {
            return Ok(Some(if write_replay::report_was_stopped(&row) {
                annotate_stopped_write_report(&row)
            } else {
                annotate_write_report(
                    &row,
                    "interrupted_after_effect",
                    POST_EFFECT_STOP_ANNOTATION,
                )
            }));
        }
        if !orch.write_stops.is_applying(run_id, tool_use_id)
            || tokio::time::Instant::now() >= deadline
        {
            return Ok(Some(annotate_stopped_write_report(
                &write_replay::unsettled_write_report(&row, input),
            )));
        }
        tokio::time::sleep(std::time::Duration::from_millis(25)).await;
    }
}

#[derive(Debug, Clone)]
#[doc(hidden)]
pub struct LedgerRow {
    pub report: String,
    pub finalized: bool,
    pub outcome_path: Option<String>,
}

const RESTART_OPENING: &str =
    "Cairn restarted while this call was in flight, so its result was lost.";

const RESTART_READ: &str = "A read changes nothing. Re-run it if you still need the answer.";

const RESTART_WRITE_NEVER_STARTED: &str = "None of its items ran. Re-send it if you still need it.";

const RESTART_WRITE_FILES_UNKNOWN: &str = "Its file edits may or may not have been committed. Look for its commit message in `cairn:@/vcs/log` and read the files before re-sending it.";

const RESTART_WRITE_PARTIAL: &str = "Items under applied took effect, so do not resend them. Items under unsettled did not finish: one in state not_started or not_applied did not take effect, and the target of every one in state unconfirmed must be read before retrying it.";

const RESTART_WRITE_POST_SEAL_UNFINISHED: &str = "Its file edits were committed, but the work that follows the commit, such as publishing the branch or opening its pull request, may not have finished. Do not re-send the file edits. Check the branch and its pull request before retrying the rest.";

const RESTART_WRITE_LANDED: &str = "It took effect before its result reached you. The report below is authoritative. Do not retry this write.";

const RESTART_OUTCOME_UNKNOWN: &str =
    "Its outcome is unknown. Check what it touched before retrying it.";

const PROCESS_END_WRITE_STILL_RUNNING: &str = "It was still finishing when this answer was written, so it may yet take effect. Look for its commit message in `cairn:@/vcs/log` and read its targets before re-sending it.";

const TURN_ENDED_OPENING: &str = "Your turn ended before this call answered.";

const PROCESS_END_WRITE_OUTSIDE_UNKNOWN: &str = "Files it targets outside the worktree are written as it goes and never rolled back, so some may have been written. Read them before re-sending it.";

#[derive(Debug, Clone, Copy)]
#[doc(hidden)]
pub enum Loss<'a> {
    // WHY: A host restart cannot drain writes before using the ledger as evidence.
    HostRestart,
    RunnerOutage {
        // WHY: A runner outage cannot prove a remote batch stopped, even if it carried no commit.
        opening: &'a str,
    },
    ProcessEnd {
        opening: &'a str,
        drained: bool,
    },
}

impl Loss<'_> {
    fn opening(&self) -> &str {
        match self {
            Self::HostRestart => RESTART_OPENING,
            Self::RunnerOutage { opening } => opening,
            Self::ProcessEnd { opening, .. } => opening,
        }
    }
}

#[doc(hidden)]
pub fn process_end_opening(exit_reason: &str) -> String {
    use super::stop::{PROVIDER_SILENCE_RECOVERY_EXIT_REASON, WATCHDOG_ARM_FAILED_EXIT_REASON};
    let stopped_by_cairn = |why: &str| {
        format!("Cairn stopped the agent process serving this call ({why}) before its result reached you.")
    };
    let ended = |why: &str| {
        format!("The agent process serving this call ended ({why}) before its result reached you.")
    };
    match exit_reason {
        PROVIDER_SILENCE_RECOVERY_EXIT_REASON => stopped_by_cairn("provider-silence recovery"),
        WATCHDOG_ARM_FAILED_EXIT_REASON => stopped_by_cairn("its watchdog could not be armed"),
        "user_stop" => stopped_by_cairn("an operator stop"),
        "issue_merged" => stopped_by_cairn("its issue was merged"),
        "issue_closed" => stopped_by_cairn("its issue was closed"),
        "provider_change" => stopped_by_cairn("a provider change"),
        "provider_refusal" => stopped_by_cairn("its provider refused the request"),
        crate::runs::reap::STALE_RUN_EXIT_REASON => ended("it was no longer running"),
        depleted if depleted == crate::models::TurnEndReason::ProviderDepleted.to_string() => {
            stopped_by_cairn("its provider account is depleted")
        }
        "crash" | "" => ended("it crashed"),
        other => ended(&other.replace('_', " ")),
    }
}

#[derive(Debug, Clone)]
#[doc(hidden)]
pub struct LostCallAnswer {
    pub text: String,
    pub effect: CallEffect,
    pub seal_report: Option<String>,
}

fn answer_saying(loss: Loss<'_>, detail: &str, effect: CallEffect) -> LostCallAnswer {
    LostCallAnswer {
        text: format!("{} {detail}", loss.opening()),
        effect,
        seal_report: None,
    }
}

fn answer_with_report(
    loss: Loss<'_>,
    detail: &str,
    report: &str,
    effect: CallEffect,
    seal_report: Option<String>,
) -> LostCallAnswer {
    LostCallAnswer {
        text: format!("{} {detail}\n{report}", loss.opening()),
        effect,
        seal_report,
    }
}

fn file_targets(input: &serde_json::Value) -> impl Iterator<Item = &str> {
    use cairn_common::change_validation::{classify_target, TargetKind};
    input
        .get("changes")
        .and_then(serde_json::Value::as_array)
        .into_iter()
        .flatten()
        .filter_map(|change| change.get("target").and_then(serde_json::Value::as_str))
        .filter(|target| matches!(classify_target(target), TargetKind::File))
}

fn write_carries_file_targets(input: &serde_json::Value) -> bool {
    file_targets(input).next().is_some()
}

fn write_may_target_outside_worktree(input: &serde_json::Value) -> bool {
    file_targets(input).any(|target| {
        let path = target.strip_prefix("file:").unwrap_or(target);
        let path = path.split('?').next().unwrap_or(path);
        path.starts_with('/')
            || path.starts_with('~')
            || path.starts_with('\\')
            || path.as_bytes().get(1) == Some(&b':')
            || path.split(['/', '\\']).any(|segment| segment == "..")
    })
}

fn lost_write_answer(
    loss: Loss<'_>,
    input: &serde_json::Value,
    ledger: Option<&LedgerRow>,
    has_identical_open_twin: bool,
) -> LostCallAnswer {
    if let Loss::ProcessEnd { drained: false, .. } = loss {
        return answer_saying(loss, PROCESS_END_WRITE_STILL_RUNNING, CallEffect::Unknown);
    }
    let Some(row) = ledger else {
        return if has_identical_open_twin {
            answer_saying(loss, RESTART_OUTCOME_UNKNOWN, CallEffect::Unknown)
        } else if matches!(loss, Loss::HostRestart | Loss::RunnerOutage { .. })
            && write_carries_file_targets(input)
        {
            answer_saying(loss, RESTART_WRITE_FILES_UNKNOWN, CallEffect::Unknown)
        } else if write_may_target_outside_worktree(input) {
            answer_saying(loss, PROCESS_END_WRITE_OUTSIDE_UNKNOWN, CallEffect::Unknown)
        } else {
            answer_saying(loss, RESTART_WRITE_NEVER_STARTED, CallEffect::None)
        };
    };
    let detail = |text: &str| match &row.outcome_path {
        Some(path) => format!("{text} Its outcome record is at `cairn:~/{path}`."),
        None => text.to_string(),
    };
    if write_replay::is_pending(&row.report) {
        let report = write_replay::restart_write_report(&row.report, input);
        return answer_with_report(
            loss,
            &detail(RESTART_WRITE_PARTIAL),
            &report,
            CallEffect::Partial,
            Some(report.clone()),
        );
    }
    if !row.finalized {
        return answer_with_report(
            loss,
            &detail(RESTART_WRITE_POST_SEAL_UNFINISHED),
            &row.report,
            CallEffect::Partial,
            None,
        );
    }
    if write_replay::report_was_stopped(&row.report) {
        return answer_with_report(
            loss,
            &detail(RESTART_WRITE_PARTIAL),
            &row.report,
            CallEffect::Partial,
            None,
        );
    }
    answer_with_report(
        loss,
        &detail(RESTART_WRITE_LANDED),
        &row.report,
        CallEffect::Landed,
        None,
    )
}

#[doc(hidden)]
pub fn lost_call_answer(
    loss: Loss<'_>,
    name: &str,
    input: &serde_json::Value,
    ledger: Option<&LedgerRow>,
    has_identical_open_twin: bool,
) -> LostCallAnswer {
    let input = &*cairn_common::call_shape::shaped(name, input);
    match normalized_tool_name(name).to_ascii_lowercase().as_str() {
        "read" => answer_saying(loss, RESTART_READ, CallEffect::None),
        "write" => lost_write_answer(loss, input, ledger, has_identical_open_twin),
        "run" => {
            let commits = input
                .get("commit_msg")
                .and_then(serde_json::Value::as_str)
                .is_some();
            LostCallAnswer {
                text: match loss {
                    Loss::HostRestart => run_batch_lost_to_restart_text(commits),
                    Loss::RunnerOutage { opening } => format!("{opening} This call’s outcome is unknown; inspect its effects before rerunning it."),
                    Loss::ProcessEnd { opening, .. } => {
                        run_batch_lost_with_process_text(opening, commits)
                    }
                },
                effect: if commits || matches!(loss, Loss::RunnerOutage { .. }) {
                    CallEffect::Unknown
                } else {
                    CallEffect::None
                },
                seal_report: None,
            }
        }
        _ => answer_saying(loss, RESTART_OUTCOME_UNKNOWN, CallEffect::Unknown),
    }
}

#[doc(hidden)]
pub fn resend_hint(call: &ToolCall, effect: CallEffect) -> Option<String> {
    use cairn_db::storage::tool_calls::StoredPayload;
    let from = format!("{}({{from:\"cairn:~/calls/{}\"", call.verb, call.number);
    let is_cell = call.verb == "run"
        && matches!(&call.payload, StoredPayload::Stored(sent) if sent.get("js").is_some());
    if is_cell && effect != CallEffect::Landed {
        return Some(format!(
            "Once you have checked what it changed, `{from}, only:\"all\"}})` runs it again."
        ));
    }
    Some(match (call.verb.as_str(), effect) {
        (_, CallEffect::Landed) => return None,
        (_, CallEffect::None) => format!("Re-send it whole with `{from}}})`."),
        ("write", CallEffect::Partial) => format!(
            "Send only the items that did not take effect with `{from}, only:\"failed\"}})`."
        ),
        ("write", _) => {
            format!("Once you have checked, `{from}, only:\"all\"}})` sends all of it again.")
        }
        _ => format!("Once you have checked, `{from}}})` sends it again."),
    })
}

#[derive(Debug, Clone)]
struct RecordedCall {
    tool: ToolUseInfo,
    issued_at: i64,
    first_assistant_at: i64,
    message_index: usize,
    session_id: Option<String>,
    parent_tool_use_id: Option<String>,
}

// WHY: Unary plus keeps Turso from scanning the type-first index across unrelated turns.
#[doc(hidden)]
pub const RECORDED_CALLS_SQL: &str = "SELECT data, created_at, COALESCE(storage_mode, 'full')
     FROM events
     WHERE +run_id = ?1
       AND turn_id = ?2
       AND +event_type IN ('assistant', 'tool_result')
     ORDER BY sequence ASC, rowid ASC";

pub(crate) async fn call_order(db: &LocalDb, run_id: &str, turn_id: &str) -> DbResult<Vec<String>> {
    let (calls, _) = recorded_calls(db, run_id, turn_id).await?;
    Ok(calls.into_iter().map(|call| call.tool.id).collect())
}

#[derive(Default)]
struct RecordedCalls {
    calls: Vec<RecordedCall>,
    completed: HashMap<String, i64>,
    message_index: usize,
    first_assistant_at: Option<i64>,
}

impl RecordedCalls {
    fn record(&mut self, event: TranscriptEvent, at: i64) {
        match event.event_type.as_str() {
            "assistant" => {
                self.message_index += 1;
                let first_assistant_at = *self.first_assistant_at.get_or_insert(at);
                for tool in event.tool_uses.unwrap_or_default() {
                    self.calls.push(RecordedCall {
                        tool,
                        issued_at: at,
                        first_assistant_at,
                        message_index: self.message_index,
                        session_id: event.session_id.clone(),
                        parent_tool_use_id: event.parent_tool_use_id.clone(),
                    });
                }
            }
            "tool_result" => {
                if let Some(tool_use_id) = event.tool_use_id {
                    self.complete(tool_use_id, at);
                }
            }
            _ => {}
        }
    }

    fn complete(&mut self, tool_use_id: String, at: i64) {
        self.completed.entry(tool_use_id).or_insert(at);
    }
}

async fn recorded_calls(
    db: &LocalDb,
    run_id: &str,
    turn_id: &str,
) -> DbResult<(Vec<RecordedCall>, HashMap<String, i64>)> {
    let rows = db
        .query_all(
            RECORDED_CALLS_SQL,
            (run_id.to_string(), turn_id.to_string()),
            |row| Ok((row.text(0)?, row.i64(1)?, row.text(2)?)),
        )
        .await?;
    // WHY: an evicted turn has no rows here, and an archived row holds a stub without its calls.
    if rows.is_empty() || rows.iter().any(|(_, _, mode)| mode != "full") {
        return archived_recorded_calls(db, run_id, turn_id).await;
    }
    let mut recorded = RecordedCalls::default();
    for (data, at, _) in rows {
        if let Ok(event) = serde_json::from_str::<TranscriptEvent>(&data) {
            recorded.record(event, at);
        }
    }
    Ok((recorded.calls, recorded.completed))
}

async fn archived_recorded_calls(
    db: &LocalDb,
    run_id: &str,
    turn_id: &str,
) -> DbResult<(Vec<RecordedCall>, HashMap<String, i64>)> {
    use cairn_db::storage::events::history::{EventFilter, HistoryReader};
    let page = HistoryReader::new(db)
        .turn_events_matching(turn_id, EventFilter::types(&["assistant", "tool_result"]))
        .await?;
    let mut recorded = RecordedCalls::default();
    for row in page.rows.iter().filter(|row| row.event.run_id == run_id) {
        let at = row.event.created_at;
        let event = serde_json::from_str::<TranscriptEvent>(&row.event.data)
            .ok()
            .filter(|_| !row.reconstruction.is_unreadable());
        if let Some(event) = event {
            recorded.record(event, at);
        } else if row.event.event_type == "assistant" {
            return Err(cairn_db::storage::DbError::internal(format!(
                "archived event {} of turn {turn_id} cannot be read, so its calls are unknown",
                row.event.id
            )));
        } else if let Some(tool_use_id) = stored_tool_use_id(&row.event.data) {
            recorded.complete(tool_use_id, at);
        }
    }
    Ok((recorded.calls, recorded.completed))
}

fn stored_tool_use_id(data: &str) -> Option<String> {
    let stored = serde_json::from_str::<serde_json::Value>(data).ok()?;
    Some(stored.get("toolUseId")?.as_str()?.to_string())
}

#[doc(hidden)]
pub async fn open_call_names(db: &LocalDb, run_id: &str, turn_id: &str) -> DbResult<Vec<String>> {
    let (calls, completed) = recorded_calls(db, run_id, turn_id).await?;
    Ok(calls
        .into_iter()
        .filter(|call| !completed.contains_key(&call.tool.id))
        .map(|call| normalized_tool_name(&call.tool.name).to_string())
        .collect())
}

#[derive(Debug, serde::Serialize)]
pub(crate) struct MissingCallback {
    pub(crate) tool: &'static str,
    pub(crate) tool_use_id: String,
    pub(crate) waited_seconds: i64,
    pub(crate) eligible_since: i64,
    pub(crate) preceding_siblings: Vec<String>,
    pub(crate) undispatched_siblings: Vec<(&'static str, String)>,
}

fn tracked_callback_tool(call: &RecordedCall) -> Option<&'static str> {
    if call.parent_tool_use_id.is_some() || call.tool.id.is_empty() {
        return None;
    }
    match call.tool.name.as_str() {
        "mcp__cairn__read" => Some("read"),
        "mcp__cairn__search" => Some("search"),
        "mcp__cairn__write" => Some("write"),
        "mcp__cairn__run" => Some("run"),
        _ => None,
    }
}

pub(crate) async fn missing_callback(
    orch: &Orchestrator,
    db: &LocalDb,
    run_id: &str,
    turn_id: &str,
    now: i64,
) -> DbResult<Option<MissingCallback>> {
    use cairn_session::agent_process::{
        host_calls::{callback_eligible_since, CALLBACK_NEAR_BOUND_SECS},
        process::CallbackArrival,
    };
    if !orch
        .process_state
        .can_detect_missing_callback(run_id, turn_id)
    {
        return Ok(None);
    }
    let (calls, completed) = recorded_calls(db, run_id, turn_id).await?;
    let mut seen = HashSet::new();
    let mut open = calls
        .iter()
        .enumerate()
        .filter(|(_, call)| !completed.contains_key(&call.tool.id) && seen.insert(&call.tool.id));
    let Some((index, call)) = open.next() else {
        return Ok(None);
    };
    if !orch
        .process_state
        .callback_tracking_precedes(run_id, turn_id, call.first_assistant_at)
    {
        return Ok(None);
    }
    let Some(tool) = tracked_callback_tool(call) else {
        return Ok(None);
    };
    let mut undispatched_siblings = Vec::new();
    for (_, sibling) in open {
        let Some(sibling_tool) = tracked_callback_tool(sibling) else {
            return Ok(None);
        };
        if sibling.message_index != call.message_index
            || orch
                .process_state
                .callback_arrival(run_id, turn_id, sibling_tool, &sibling.tool.id)
                != CallbackArrival::NotObserved
        {
            return Ok(None);
        }
        undispatched_siblings.push((sibling_tool, sibling.tool.id.clone()));
    }
    if orch
        .process_state
        .callback_arrival(run_id, turn_id, tool, &call.tool.id)
        != CallbackArrival::NotObserved
    {
        return Ok(None);
    }
    let preceding: Vec<_> = calls[..index]
        .iter()
        .rev()
        .take_while(|sibling| sibling.message_index == call.message_index)
        .collect();
    let Some(eligible_since) = callback_eligible_since(
        call.issued_at,
        preceding
            .iter()
            .map(|sibling| completed.get(&sibling.tool.id).copied()),
    ) else {
        return Ok(None);
    };
    let waited_seconds = now.saturating_sub(eligible_since);
    if waited_seconds < CALLBACK_NEAR_BOUND_SECS {
        return Ok(None);
    }
    let owned = answered_or_actively_owned_ids(db, run_id).await?;
    if owned.contains(&call.tool.id)
        || undispatched_siblings
            .iter()
            .any(|(_, id)| owned.contains(id))
    {
        return Ok(None);
    }
    Ok(Some(MissingCallback {
        tool,
        tool_use_id: call.tool.id.clone(),
        waited_seconds,
        eligible_since,
        preceding_siblings: preceding
            .iter()
            .rev()
            .map(|call| call.tool.id.clone())
            .collect(),
        undispatched_siblings,
    }))
}

async fn user_stop_results(
    orch: &Orchestrator,
    db: &LocalDb,
    run_id: &str,
    turn_id: &str,
) -> Result<Vec<PendingToolResult>, String> {
    let (calls, completed) = recorded_calls(db, run_id, turn_id)
        .await
        .map_err(|e| e.to_string())?;
    let mut candidates = Vec::new();
    let mut writes = Vec::new();
    for call in calls {
        if is_run_tool_call(&call.tool.name, &call.tool.input) {
            candidates.push(PendingToolResult {
                tool_use_id: call.tool.id,
                tool_name: call.tool.name,
                session_id: call.session_id,
                parent_tool_use_id: call.parent_tool_use_id,
                result: USER_STOP_TOOL_RESULT.to_string(),
                is_error: true,
                reason: USER_STOP_REASON,
                effect: None,
                exit_reason: None,
                seal_report: None,
            });
        } else if is_write_tool_call(&call.tool.name) {
            writes.push(call);
        }
    }
    for call in writes {
        if completed.contains_key(&call.tool.id) {
            continue;
        }
        let result = stopped_write_result(
            orch,
            &orch.db.local,
            run_id,
            &call.tool.id,
            &call.tool.input,
        )
        .await
        .map_err(|e| e.to_string())?;
        if let Some(result) = result {
            candidates.push(PendingToolResult {
                tool_use_id: call.tool.id,
                tool_name: call.tool.name,
                session_id: call.session_id,
                parent_tool_use_id: call.parent_tool_use_id,
                result,
                is_error: false,
                reason: USER_STOP_AFTER_WRITE_EFFECT_REASON,
                effect: None,
                exit_reason: None,
                seal_report: None,
            });
        }
    }
    Ok(candidates
        .into_iter()
        .filter(|candidate| !completed.contains_key(&candidate.tool_use_id))
        .collect())
}

async fn drain_open_writes(orch: &Orchestrator, run_id: &str, open: &[RecordedCall]) {
    let deadline = tokio::time::Instant::now() + PROCESS_END_DRAIN;
    while open.iter().any(|call| {
        is_write_tool_call(&call.tool.name) && orch.write_stops.is_applying(run_id, &call.tool.id)
    }) && tokio::time::Instant::now() < deadline
    {
        tokio::time::sleep(std::time::Duration::from_millis(25)).await;
    }
}

async fn set_aside_waits(
    db: &LocalDb,
    run_id: &str,
) -> DbResult<HashMap<String, (String, Option<i64>)>> {
    let rows = db
        .query_all(
            "SELECT tool_use_id, condition_json, deadline_ms FROM agent_waits WHERE run_id = ?1 AND hold = 'set_aside'",
            (run_id.to_string(),),
            |row| Ok((row.text(0)?, row.text(1)?, row.opt_i64(2)?)),
        )
        .await?;
    Ok(rows
        .into_iter()
        .map(|(tool_use_id, condition, deadline)| {
            let label = serde_json::from_str::<crate::runs::durable_suspend::Condition>(&condition)
                .map(|condition| condition.label())
                .unwrap_or_else(|_| "waitFor".to_string());
            (tool_use_id, (label, deadline))
        })
        .collect())
}

async fn answered_call_ids(db: &LocalDb, run_id: &str) -> DbResult<HashSet<String>> {
    let ids = db
        .query_all(
            "SELECT json_extract(data, '$.toolUseId') FROM events WHERE run_id = ?1 AND event_type = 'tool_result'",
            (run_id.to_string(),),
            |row| row.opt_text(0),
        )
        .await?;
    Ok(ids.into_iter().flatten().collect())
}

#[doc(hidden)]
pub fn is_wait_call(input: &serde_json::Value) -> bool {
    cairn_common::call_shape::shaped("run", input)
        .get("commands")
        .and_then(serde_json::Value::as_array)
        .is_some_and(|items| items.iter().any(|item| item.get("waitFor").is_some()))
}

async fn turn_ended_answer(
    db: &LocalDb,
    run_id: &str,
    tool: &ToolUseInfo,
    kept: Option<&(String, Option<i64>)>,
    detaching: Option<&str>,
) -> DbResult<Option<(String, CallEffect, bool)>> {
    use crate::runs::batches::detached;
    use crate::runs::durable_suspend::{kept_wait_answer, SET_ASIDE_UNAVAILABLE};
    if let Some((label, deadline)) = kept {
        return Ok(Some((
            kept_wait_answer(label, *deadline),
            CallEffect::None,
            false,
        )));
    }
    if !normalized_tool_name(&tool.name).eq_ignore_ascii_case("run") {
        return Ok(None);
    }
    if is_wait_call(&tool.input) {
        return Ok(Some((
            SET_ASIDE_UNAVAILABLE.to_string(),
            CallEffect::None,
            true,
        )));
    }
    let request_id = match detaching {
        Some(request_id) => Some(request_id.to_string()),
        None => {
            db.query_opt(
                "SELECT request_id FROM run_batch_requests WHERE run_id = ?1 AND tool_use_id = ?2",
                (run_id.to_string(), tool.id.clone()),
                |row| row.text(0),
            )
            .await?
        }
    };
    let Some(request_id) = request_id else {
        return Ok(None);
    };
    let detached_state = db
        .query_opt(
            "SELECT state FROM run_batch_detached WHERE request_id = ?1",
            (request_id.clone(),),
            |row| row.text(0),
        )
        .await?;
    let number = detached::number_of_batch(db, &request_id)
        .await
        .map_err(cairn_db::storage::DbError::Row)?;
    let handle = detached::batch_handle(None, number, &request_id);
    Ok(Some(match detached_state.as_deref() {
        Some("parked" | "running") => (
            detached::turn_ended_answer_text(&handle),
            CallEffect::Unknown,
            false,
        ),
        _ => (
            format!(
                "{TURN_ENDED_OPENING} Its batch finished, or is finishing, but its result could not reach you. `{handle}` holds its output and its whole lifecycle; read it before running the batch again."
            ),
            CallEffect::Unknown,
            true,
        ),
    }))
}

async fn lost_call_results(
    orch: &Orchestrator,
    db: &LocalDb,
    run_id: &str,
    turn_id: &str,
    cause: &InterruptCause,
) -> Result<Vec<PendingToolResult>, String> {
    let (calls, _) = recorded_calls(db, run_id, turn_id)
        .await
        .map_err(|e| e.to_string())?;
    let closed = answered_or_actively_owned_ids(db, run_id)
        .await
        .map_err(|e| e.to_string())?;
    let turn_ended = matches!(cause, InterruptCause::TurnEnded { .. });
    let (deciding, detaching) = match cause {
        InterruptCause::TurnEnded {
            still_open,
            detaching,
        } => (still_open.clone(), detaching.clone()),
        _ => Default::default(),
    };
    let kept = if turn_ended {
        set_aside_waits(db, run_id)
            .await
            .map_err(|e| e.to_string())?
    } else {
        HashMap::new()
    };
    let answered = if kept.is_empty() {
        HashSet::new()
    } else {
        answered_call_ids(db, run_id)
            .await
            .map_err(|e| e.to_string())?
    };
    let mut seen = HashSet::new();
    let open: Vec<RecordedCall> = calls
        .into_iter()
        .filter(|call| {
            let id = &call.tool.id;
            let is_open = if kept.contains_key(id) {
                !answered.contains(id)
            } else {
                !closed.contains(id)
            };
            let deciding = deciding.ids.contains(id)
                || (deciding.unidentified && is_run_tool_call(&call.tool.name, &call.tool.input));
            is_open && !deciding && seen.insert(id.clone())
        })
        .collect();
    let (reason, exit_reason, opening) = match cause {
        InterruptCause::TurnEnded { .. } => {
            drain_open_writes(orch, run_id, &open).await;
            (
                TURN_ENDED_REASON,
                None,
                Some(TURN_ENDED_OPENING.to_string()),
            )
        }
        InterruptCause::ProcessLost { exit_reason }
        | InterruptCause::Resolution { exit_reason } => {
            orch.write_stops.raise(run_id);
            drain_open_writes(orch, run_id, &open).await;
            (
                if matches!(cause, InterruptCause::Resolution { .. }) {
                    if exit_reason == "issue_merged" {
                        "issue_merged"
                    } else {
                        "issue_closed"
                    }
                } else {
                    PROCESS_LOST_REASON
                },
                Some(exit_reason.clone()),
                Some(process_end_opening(exit_reason)),
            )
        }
        InterruptCause::RunnerOutage(outage) => (
            HOST_RESTART_REASON,
            Some(crate::runs::outage::RUNNER_OUTAGE_RECOVERY.to_string()),
            Some(outage.opening()),
        ),
        InterruptCause::HostRestart | InterruptCause::UserStop => (HOST_RESTART_REASON, None, None),
    };
    let mut results = Vec::with_capacity(open.len());
    for call in &open {
        let tool = &call.tool;
        if turn_ended {
            let said = turn_ended_answer(
                db,
                run_id,
                tool,
                kept.get(&tool.id),
                detaching.get(&tool.id).map(String::as_str),
            )
            .await
            .map_err(|e| e.to_string())?;
            if let Some((text, effect, is_error)) = said {
                results.push(PendingToolResult {
                    tool_use_id: tool.id.clone(),
                    tool_name: tool.name.clone(),
                    session_id: call.session_id.clone(),
                    parent_tool_use_id: call.parent_tool_use_id.clone(),
                    result: text,
                    is_error,
                    reason,
                    effect: Some(effect),
                    exit_reason: None,
                    seal_report: None,
                });
                continue;
            }
        }
        let is_write = is_write_tool_call(&tool.name);
        let loss = match opening.as_deref() {
            Some(opening) if matches!(cause, InterruptCause::RunnerOutage(_)) => {
                Loss::RunnerOutage { opening }
            }
            Some(opening) => Loss::ProcessEnd {
                opening,
                drained: !(is_write && orch.write_stops.is_applying(run_id, &tool.id)),
            },
            None => Loss::HostRestart,
        };
        let ledger = if is_write {
            write_ledger_row(db, run_id, &tool.id)
                .await
                .map_err(|e| e.to_string())?
        } else {
            None
        };
        let has_identical_open_twin = is_write
            && open
                .iter()
                .filter(|other| {
                    is_write_tool_call(&other.tool.name) && other.tool.input == tool.input
                })
                .count()
                > 1;
        let recorded = tool_calls::by_tool_use(db, run_id, &tool.id)
            .await
            .map_err(|e| e.to_string())?;
        let expanded = recorded.as_ref().and_then(|call| match &call.payload {
            StoredPayload::Stored(payload) if tool.input.get("from").is_some() => Some(payload),
            _ => None,
        });
        let mut answer = lost_call_answer(
            loss,
            &tool.name,
            expanded.unwrap_or(&tool.input),
            ledger.as_ref(),
            has_identical_open_twin,
        );
        if let InterruptCause::RunnerOutage(outage) = cause {
            if normalized_tool_name(&tool.name).eq_ignore_ascii_case("run") {
                let never_placed = db.query_opt(
                    "SELECT 1 WHERE EXISTS (
                       SELECT 1 FROM run_batch_requests WHERE run_id=?1 AND tool_use_id=?2
                     ) AND NOT EXISTS (
                       SELECT 1 FROM run_batch_requests WHERE run_id=?1 AND tool_use_id=?2
                         AND (machine IS NOT NULL OR executor_id IS NOT NULL OR attempt_id IS NOT NULL
                           OR started_ms IS NOT NULL
                           OR (\"end\" IS NOT NULL AND COALESCE(end_detail, '') <> ?3))
                     )",
                    (
                        run_id.to_string(),
                        tool.id.clone(),
                        crate::runs::batches::open_requests::RUNNER_ENDED,
                    ),
                    |_| Ok(()),
                ).await.map_err(|error| error.to_string())?.is_some();
                if never_placed {
                    answer.text = format!("{} This call was never placed, so nothing ran or was committed; rerun it if still needed.", outage.opening());
                    answer.effect = CallEffect::None;
                }
            }
        }
        if let Some(hint) = recorded
            .as_ref()
            .and_then(|call| resend_hint(call, answer.effect))
        {
            answer.text.push_str(&format!("\n\n{hint}"));
        }
        results.push(PendingToolResult {
            tool_use_id: tool.id.clone(),
            tool_name: tool.name.clone(),
            session_id: call.session_id.clone(),
            parent_tool_use_id: call.parent_tool_use_id.clone(),
            result: answer.text,
            is_error: answer.effect != CallEffect::Landed,
            reason,
            effect: Some(answer.effect),
            exit_reason: exit_reason.clone(),
            seal_report: answer.seal_report,
        });
    }
    Ok(results)
}

#[doc(hidden)]
pub const HOST_RESTART_REASON: &str = "host_restart";

#[doc(hidden)]
pub const PROCESS_LOST_REASON: &str = "process_lost";

pub(crate) const TURN_ENDED_REASON: &str = "turn_ended";
#[doc(hidden)]
pub const USER_STOP_REASON: &str = "user_stop";
pub const USER_STOP_AFTER_WRITE_EFFECT_REASON: &str = "user_stop_after_write_effect";

fn pending_tool_results(
    orch: &Orchestrator,
    run_id: &str,
    turn_id: &str,
    cause: InterruptCause,
) -> Result<Vec<PendingToolResult>, String> {
    let run_id = run_id.to_string();
    let turn_id = turn_id.to_string();
    run_db_blocking({
        let orch = orch.clone();
        move || async move {
            let db = cairn_core_base::routing::owning_db_for_run(&orch.db, &run_id)
                .await
                .map_err(|e| e.to_string())?;
            let cause = match cause {
                InterruptCause::ProcessLost { ref exit_reason }
                    if exit_reason == crate::runs::outage::RUNNER_OUTAGE_RECOVERY =>
                {
                    let recorded = db
                        .query_opt(
                            "SELECT details_json FROM codex_watchdog_lifecycle
                         WHERE run_id=?1 AND kind='recovery_claimed'
                           AND reason='runner_outage_recovery' AND details_json IS NOT NULL
                         ORDER BY created_at DESC LIMIT 1",
                            (run_id.clone(),),
                            |row| row.text(0),
                        )
                        .await
                        .map_err(|error| error.to_string())?;
                    let outage = if let Some(recorded) = recorded {
                        Some(
                            serde_json::from_str::<crate::runs::outage::RunnerOutage>(&recorded)
                                .map_err(|error| {
                                    format!("invalid recorded runner outage: {error}")
                                })?,
                        )
                    } else {
                        crate::runs::outage::inherited_outage(
                            &orch,
                            &db,
                            &run_id,
                            chrono::Utc::now().timestamp(),
                        )
                        .await
                        .map_err(|error| error.to_string())?
                    };
                    match outage {
                        Some(outage) => InterruptCause::RunnerOutage(outage),
                        None => InterruptCause::HostRestart,
                    }
                }
                cause => cause,
            };
            match cause {
                InterruptCause::UserStop => user_stop_results(&orch, &db, &run_id, &turn_id).await,
                InterruptCause::HostRestart
                | InterruptCause::RunnerOutage(_)
                | InterruptCause::ProcessLost { .. }
                | InterruptCause::Resolution { .. }
                | InterruptCause::TurnEnded { .. } => {
                    lost_call_results(&orch, &db, &run_id, &turn_id, &cause).await
                }
            }
        }
    })
}

#[cfg(any(test, feature = "test-utils"))]
#[doc(hidden)]
pub fn pending_tool_result_ids(
    orch: &Orchestrator,
    run_id: &str,
    turn_id: &str,
) -> Result<Vec<String>, String> {
    pending_tool_results(orch, run_id, turn_id, InterruptCause::UserStop)
        .map(|pending| pending.into_iter().map(|call| call.tool_use_id).collect())
}

#[doc(hidden)]
pub fn settle_unanswered_calls(
    orch: &Orchestrator,
    run_id: &str,
    turn_id: &str,
    cause: InterruptCause,
) -> Result<usize, String> {
    let changes = settle_unanswered_calls_unpublished(orch, run_id, turn_id, cause)?;
    let inserted = changes.len();
    for change in changes {
        let _ = orch.services.emitter.emit("db-change", change);
    }
    Ok(inserted)
}

pub(crate) fn settle_unanswered_calls_unpublished(
    orch: &Orchestrator,
    run_id: &str,
    turn_id: &str,
    cause: InterruptCause,
) -> Result<Vec<serde_json::Value>, String> {
    let lock = orch.call_settlement_lock(run_id, turn_id);
    let _guard = lock.lock().unwrap_or_else(|poisoned| poisoned.into_inner());
    let pending = pending_tool_results(orch, run_id, turn_id, cause)?;
    if pending.is_empty() {
        return Ok(Vec::new());
    }

    let owning = run_db_blocking({
        let dbs = orch.db.clone();
        let run_id = run_id.to_string();
        move || async move {
            cairn_core_base::routing::owning_db_for_run(&dbs, &run_id)
                .await
                .map_err(|e| e.to_string())
        }
    })?;
    let now = chrono::Utc::now().timestamp() as i32;
    let mut changes = Vec::new();
    for pending_result in pending {
        let event_id = ids::mint_child(run_id);
        let mut raw = serde_json::json!({ "synthetic": true, "reason": pending_result.reason });
        if let Some(effect) = pending_result.effect {
            raw["effect"] = serde_json::Value::String(effect.as_str().to_string());
        }
        if let Some(exit_reason) = pending_result.exit_reason.as_deref() {
            raw["exit_reason"] = serde_json::Value::String(exit_reason.to_string());
        }
        let event = TranscriptEvent {
            event_type: "tool_result".to_string(),
            session_id: pending_result.session_id.clone(),
            parent_tool_use_id: pending_result.parent_tool_use_id.clone(),
            content: None,
            thinking: None,
            tool_name: Some(pending_result.tool_name.clone()),
            tool_input: None,
            tool_uses: None,
            tool_use_id: Some(pending_result.tool_use_id.clone()),
            tool_result: Some(pending_result.result.clone()),
            is_error: pending_result.is_error,
            thinking_ms: None,
            queued_message_id: None,
            raw: Some(raw),
        };
        let data = event.observed().to_event_json();
        let event_insert = EventInsert {
            selected_model: None,
            id: event_id.clone(),
            run_id: run_id.to_string(),
            session_id: pending_result.session_id.clone(),
            timestamp: now,
            event_type: "tool_result".to_string(),
            data: data.clone(),
            parent_tool_use_id: pending_result.parent_tool_use_id.clone(),
            created_at: now,
            input_tokens: None,
            cache_read_tokens: None,
            cache_create_tokens: None,
            output_tokens: None,
            thinking_tokens: None,
            turn_id: Some(turn_id.to_string()),
            cost_usd: None,
        };
        if stream_store::insert_event(owning.clone(), event_insert)? {
            let scope = crate::notify::event_run_scope(orch.db.local.clone(), run_id);
            changes.push(crate::notify::event_db_change_scoped(
                run_id,
                pending_result.session_id.as_deref(),
                &scope,
                "insert",
            ));
        }
        run_db_blocking({
            let owning = owning.clone();
            let (run_id, tool_use_id) = (run_id.to_string(), pending_result.tool_use_id.clone());
            let text = pending_result.result.clone();
            let had_no_effect = pending_result.effect == Some(CallEffect::None);
            move || async move {
                crate::callback::calls::settle_interrupted(
                    &owning,
                    &run_id,
                    &tool_use_id,
                    &text,
                    had_no_effect,
                )
                .await;
                Ok::<_, String>(())
            }
        })?;
        if let Some(report) = pending_result.seal_report {
            let local = orch.db.local.clone();
            let (run_id, tool_use_id) = (run_id.to_string(), pending_result.tool_use_id);
            run_db_blocking(move || async move {
                write_replay::seal_if_pending(&local, &run_id, &tool_use_id, &report).await;
                Ok::<_, String>(())
            })?;
        }
    }
    Ok(changes)
}

#[doc(hidden)]
pub fn settle_calls_cut_off_by_process_end(
    orch: &Orchestrator,
    run_id: &str,
    turn_id: &str,
    exit_reason: &str,
) {
    let cause = InterruptCause::ProcessLost {
        exit_reason: exit_reason.to_string(),
    };
    if let Err(error) = settle_unanswered_calls(orch, run_id, turn_id, cause) {
        log::warn!("Could not answer the calls a process end ({exit_reason}) cut off on turn {turn_id}: {error}");
    }
}

#[cfg(not(any(test, feature = "test-utils")))]
const TURN_END_SET_ASIDE_DRAIN: std::time::Duration = std::time::Duration::from_secs(10);
#[cfg(any(test, feature = "test-utils"))]
const TURN_END_SET_ASIDE_DRAIN: std::time::Duration = std::time::Duration::from_millis(500);

pub async fn settle_late_set_aside(
    orch: &Orchestrator,
    run_id: &str,
    turn_id: &str,
    own: Option<(String, String)>,
) {
    let (orch, run_id, turn_id) = (orch.clone(), run_id.to_string(), turn_id.to_string());
    let settled = tokio::task::spawn_blocking({
        let (run_id, turn_id) = (run_id.clone(), turn_id.clone());
        move || {
            let cause = InterruptCause::TurnEnded {
                still_open: orch.steerable_calls.still_open(&run_id),
                detaching: own.into_iter().collect(),
            };
            settle_unanswered_calls(&orch, &run_id, &turn_id, cause)
        }
    })
    .await;
    let error = match settled {
        Ok(Ok(_)) => return,
        Ok(Err(error)) => error,
        Err(error) => error.to_string(),
    };
    log::warn!(
        "turn_end_set_aside_failed: could not answer a late set-aside call of turn {turn_id} of run {run_id}: {error}"
    );
}

#[doc(hidden)]
pub fn set_aside_calls_open_at_turn_end(orch: &Orchestrator, run_id: &str, turn_id: &str) {
    let registered = orch.steerable_calls.has_open(run_id);
    let mut detaching = std::collections::BTreeMap::new();
    if registered {
        let steering = crate::runs::batches::open_calls::set_aside_open_calls(
            orch,
            run_id,
            &crate::runs::batches::open_calls::SetAside::TurnEnded,
        );
        log::info!(
            "Turn {turn_id} of run {run_id} ended with calls still open: {} batch(es) detached, {} wait(s) and {} task(s) set aside, {} left",
            steering.detached.len(),
            steering.ended_waits.len(),
            steering.set_aside_tasks.len(),
            steering.kept.len()
        );
        detaching = steering.detaching;
        let drained = run_db_blocking({
            let orch = orch.clone();
            let run_id = run_id.to_string();
            move || async move {
                let deadline = tokio::time::Instant::now() + TURN_END_SET_ASIDE_DRAIN;
                while orch.steerable_calls.has_open(&run_id)
                    && tokio::time::Instant::now() < deadline
                {
                    tokio::time::sleep(std::time::Duration::from_millis(25)).await;
                }
                Ok::<_, String>(())
            }
        });
        if let Err(error) = drained {
            log::warn!("turn_end_set_aside_failed: waiting on the calls turn {turn_id} of run {run_id} set aside failed: {error}");
        }
    } else if !orch.write_stops.serves_run(run_id) {
        let open = run_db_blocking({
            let dbs = orch.db.clone();
            let (run_id, turn_id) = (run_id.to_string(), turn_id.to_string());
            move || async move {
                let db = cairn_core_base::routing::owning_db_for_run(&dbs, &run_id)
                    .await
                    .map_err(|e| e.to_string())?;
                open_call_names(&db, &run_id, &turn_id)
                    .await
                    .map_err(|e| e.to_string())
            }
        });
        match open {
            Ok(open) if open.is_empty() => return,
            Ok(_) => {}
            Err(error) => {
                log::warn!("turn_end_set_aside_failed: could not read the calls turn {turn_id} of run {run_id} left open: {error}");
                return;
            }
        }
    }
    let still_open = orch.steerable_calls.still_open(run_id);
    if !still_open.is_empty() {
        log::warn!(
            "turn_end_set_aside_failed: calls of turn {turn_id} of run {run_id} were still deciding after {TURN_END_SET_ASIDE_DRAIN:?} and are left unanswered: {still_open:?}"
        );
    }
    match settle_unanswered_calls(
        orch,
        run_id,
        turn_id,
        InterruptCause::TurnEnded {
            still_open,
            detaching,
        },
    ) {
        Ok(answered) => log::info!(
            "Answered {answered} call(s) turn {turn_id} of run {run_id} left open at its end"
        ),
        Err(error) => log::warn!(
            "turn_end_set_aside_failed: could not answer the calls turn {turn_id} of run {run_id} left open: {error}"
        ),
    }
}

const RESTART_NOTE_QUOTE_LIMIT: usize = 4_000;
const RESTART_NOTE_SUBJECT_LIMIT: usize = 120;

fn truncated_chars(text: &str, limit: usize) -> Option<String> {
    text.char_indices()
        .nth(limit)
        .map(|(end, _)| text[..end].to_string())
}

fn call_subject(input: &serde_json::Value) -> Option<String> {
    use serde_json::Value;
    let first_of = |key: &str, fields: &[&str]| -> Option<(String, usize)> {
        let items = input.get(key)?.as_array()?;
        let first = items.first()?;
        let named = first.as_str().or_else(|| {
            fields
                .iter()
                .find_map(|field| first.get(*field).and_then(Value::as_str))
        })?;
        Some((named.to_string(), items.len()))
    };
    let (subject, count) = first_of("changes", &["target"])
        .or_else(|| first_of("paths", &[]))
        .or_else(|| first_of("commands", &["command", "target", "description"]))
        .or_else(|| {
            ["command", "path", "file_path", "target", "url"]
                .iter()
                .find_map(|key| input.get(*key).and_then(Value::as_str))
                .map(|named| (named.to_string(), 1))
        })?;
    let subject = match truncated_chars(&subject, RESTART_NOTE_SUBJECT_LIMIT) {
        Some(cut) => format!("{cut}…"),
        None => subject,
    };
    Some(if count > 1 {
        format!("{subject} and {} more", count - 1)
    } else {
        subject
    })
}

// WHY: Turso needs the partial index predicate spelled identically to select the answers index.
#[doc(hidden)]
pub const CALL_ANSWERS_SQL: &str = "SELECT data
     FROM events
     WHERE turn_id = ?2
       AND event_type = 'tool_result'
       AND CASE WHEN json_valid(data) THEN json_extract(data, '$.raw.reason') END IS NOT NULL
       AND +run_id = ?1
     ORDER BY sequence ASC, rowid ASC";

// WHY: Unary plus keeps Turso from scanning the type-first index across unrelated turns.
#[doc(hidden)]
pub const TURN_ASSISTANT_EVENTS_SQL: &str = "SELECT data
     FROM events
     WHERE turn_id = ?2
       AND +run_id = ?1
       AND +event_type = 'assistant'
     ORDER BY sequence ASC, rowid ASC";

// WHY: Unary plus keeps Turso from scanning the type-first index across unrelated turns.
pub(crate) const TURN_REAL_RESULTS_SQL: &str = "SELECT data
     FROM events
     WHERE turn_id = ?2
       AND +run_id = ?1
       AND +event_type = 'tool_result'
       AND CASE WHEN json_valid(data) THEN json_extract(data, '$.toolUseId') END
           IN (SELECT value FROM json_each(?3))
       AND CASE WHEN json_valid(data) THEN json_extract(data, '$.raw.synthetic') END IS NOT 1
     ORDER BY sequence ASC, rowid ASC";

async fn turn_transcript_events(
    db: &LocalDb,
    sql: &'static str,
    run_id: &str,
    turn_id: &str,
    extra: &[&str],
) -> DbResult<Vec<TranscriptEvent>> {
    use cairn_db::turso::Value;
    let binds: Vec<Value> = [run_id, turn_id]
        .iter()
        .chain(extra)
        .map(|bind| Value::Text((*bind).to_string()))
        .collect();
    let rows = db.query_all(sql, binds, |row| row.text(0)).await?;
    Ok(rows
        .iter()
        .filter_map(|data| serde_json::from_str::<TranscriptEvent>(data).ok())
        .collect())
}

fn answers_for(event: &TranscriptEvent, reasons: &[&str]) -> bool {
    event
        .raw
        .as_ref()
        .and_then(|raw| raw.get("reason"))
        .and_then(serde_json::Value::as_str)
        .is_some_and(|reason| reasons.contains(&reason))
}

const UNREADABLE_CALLS: &str = "Some tool results of your previous turn are archived and could not be read, so a call whose result never reached you may be missing from this notice. Check what a call did before you send it again.";

#[doc(hidden)]
pub const UNREADABLE_RESULT: &str = "(this result is archived and its text could not be read)";

#[derive(Debug, Clone, PartialEq, Eq)]
#[doc(hidden)]
pub enum LostCalls {
    Listed(String),
    Unreadable,
}

impl LostCalls {
    pub fn text(&self) -> &str {
        match self {
            Self::Listed(calls) => calls,
            Self::Unreadable => UNREADABLE_CALLS,
        }
    }
}

async fn archived_lost_calls(
    reader: &mut cairn_db::storage::events::history::HistoryReader<'_>,
    run_id: &str,
    turn_id: &str,
    reasons: &[&str],
) -> DbResult<Option<LostCalls>> {
    use cairn_db::storage::events::history::{EventFilter, HistoryError};
    let rows = match reader
        .turn_events_matching(turn_id, EventFilter::types(&["assistant", "tool_result"]))
        .await
    {
        Ok(page) => page.rows,
        Err(HistoryError::Db(error)) => return Err(error),
        Err(error) => {
            log::warn!("The archived calls of turn {turn_id} cannot be read: {error}");
            return Ok(Some(LostCalls::Unreadable));
        }
    };
    let mut events = Vec::new();
    let mut unreadable = false;
    for row in rows.iter().filter(|row| row.event.run_id == run_id) {
        if row.reconstruction.is_unreadable() {
            log::warn!("Archived event {} cannot be read", row.event.id);
            unreadable |= row.event.event_type == "tool_result";
        } else if let Ok(mut event) = serde_json::from_str::<TranscriptEvent>(&row.event.data) {
            // WHY: a degraded result carries reconstruction's placeholder where its text was.
            if row.reconstruction.is_unresolved() && event.tool_result.is_some() {
                event.tool_result = Some(UNREADABLE_RESULT.to_string());
            }
            events.push(event);
        }
    }
    Ok(
        match (
            render_lost_calls(&events, &events, &events, reasons),
            unreadable,
        ) {
            (Some(calls), true) => Some(LostCalls::Listed(format!("{calls}\n{UNREADABLE_CALLS}"))),
            (Some(calls), false) => Some(LostCalls::Listed(calls)),
            (None, true) => Some(LostCalls::Unreadable),
            (None, false) => None,
        },
    )
}

#[doc(hidden)]
pub async fn lost_calls_note(
    db: &LocalDb,
    run_id: &str,
    turn_id: &str,
    reasons: &[&str],
) -> DbResult<Option<LostCalls>> {
    let mut reader = cairn_db::storage::events::history::HistoryReader::new(db);
    if reader.turn_rewritten(turn_id).await? {
        return archived_lost_calls(&mut reader, run_id, turn_id, reasons).await;
    }
    let answers = turn_transcript_events(db, CALL_ANSWERS_SQL, run_id, turn_id, &[]).await?;
    if !answers.iter().any(|event| {
        answers_for(event, reasons) && event.tool_use_id.is_some() && event.tool_result.is_some()
    }) {
        return Ok(None);
    }
    let calls = turn_transcript_events(db, TURN_ASSISTANT_EVENTS_SQL, run_id, turn_id, &[]).await?;
    let answered: Vec<&str> = answers
        .iter()
        .filter(|event| answers_for(event, reasons))
        .filter_map(|event| event.tool_use_id.as_deref())
        .collect();
    let ids = serde_json::to_string(&answered).unwrap_or_else(|_| "[]".to_string());
    let results =
        turn_transcript_events(db, TURN_REAL_RESULTS_SQL, run_id, turn_id, &[&ids]).await?;
    Ok(render_lost_calls(&answers, &calls, &results, reasons).map(LostCalls::Listed))
}

fn is_synthetic(event: &TranscriptEvent) -> bool {
    event
        .raw
        .as_ref()
        .and_then(|raw| raw.get("synthetic"))
        .and_then(serde_json::Value::as_bool)
        == Some(true)
}

#[doc(hidden)]
pub fn render_lost_calls(
    answers: &[TranscriptEvent],
    calls: &[TranscriptEvent],
    results: &[TranscriptEvent],
    reasons: &[&str],
) -> Option<String> {
    let real_result_of = |id: &str| {
        results
            .iter()
            .filter(|event| event.event_type == "tool_result" && !is_synthetic(event))
            .find(|event| event.tool_use_id.as_deref() == Some(id))
            .and_then(|event| event.tool_result.as_deref())
    };
    let mut listed = HashSet::new();
    let input_of = |id: &str| {
        calls
            .iter()
            .flat_map(|event| event.tool_uses.iter().flatten())
            .find(|tool| tool.id == id)
            .map(|tool| &tool.input)
    };
    let lines: Vec<String> = answers
        .iter()
        .filter(|event| answers_for(event, reasons))
        .filter_map(|event| {
            let id = event.tool_use_id.as_deref()?;
            let settled = event.tool_result.as_deref()?;
            if !listed.insert(id) {
                return None;
            }
            let (lead, text) = match real_result_of(id) {
                Some(real) => ("its result arrived after your turn ended: ", real),
                None => ("", settled),
            };
            let name = normalized_tool_name(event.tool_name.as_deref().unwrap_or("tool"));
            let named = match input_of(id).and_then(call_subject) {
                Some(subject) => format!("`{name}` on `{subject}`"),
                None => format!("`{name}`"),
            };
            let quoted = match truncated_chars(text, RESTART_NOTE_QUOTE_LIMIT) {
                Some(cut) => format!("{cut}… (cut short here)"),
                None => text.to_string(),
            };
            Some(format!("- {named}: {lead}{quoted}"))
        })
        .collect();
    (!lines.is_empty()).then(|| {
        format!(
            "The calls that were in flight, and what is known about each:\n{}",
            lines.join("\n")
        )
    })
}
