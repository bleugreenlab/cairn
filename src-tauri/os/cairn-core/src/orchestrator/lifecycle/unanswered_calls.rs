//! Answering the tool calls an interrupted turn left open.
//!
//! A turn can end while the model still owes itself results: an operator stopped
//! it, or the host died under it. The turn's assistant events are the durable
//! record of every call it made and its `tool_result` events of every answer, so
//! the calls still owed are read from the transcript rather than from a table of
//! in-flight work. Each is answered with a synthetic `tool_result` carrying
//! `{"synthetic":true,"reason":...}` in `raw`.
//!
//! The causes differ in what they may claim. A stop happens beside a live
//! carrier, so it answers run and write calls and waits, bounded, for a write
//! still applying items. After a restart no carrier exists, so every open call is
//! answered at once, and the answer states what is known about the call's effect
//! in `raw.effect`. When the agent process alone ends (a kill, a crash, a reap)
//! the host lives on: every write it was serving is asked to stop at its next
//! boundary and waited for, bounded, so its ledger row then says exactly
//! whether it took effect, and every open call is answered from that. A call an
//! active `agent_waits` row speaks for is left to `durable_suspend::reconcile`,
//! and a call any answer already closed is skipped, which is what keeps each
//! call answered once.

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
use cairn_session::agent_process::stream::{ToolUseInfo, TranscriptJson};
use std::collections::{HashMap, HashSet};

/// Why a turn's open calls are being answered.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum InterruptCause {
    /// An operator stopped the turn while its host stayed alive.
    UserStop,
    /// The host serving the turn died; the boot sweep settled it.
    HostRestart,
    RunnerOutage(crate::runs::outage::RunnerOutage),
    /// The agent process serving the turn ended while its host lived, for the
    /// run's `exit_reason`: a kill (watchdog recovery, a stop, a provider
    /// change), a crash, or a reap of a run with no process behind it.
    ProcessLost {
        exit_reason: String,
    },
    Resolution {
        exit_reason: String,
    },
    /// The turn ended cleanly while calls of its own were still open on
    /// Cairn: its provider closed it without taking their answers, and its
    /// process lives on. Each was first set aside where it could be
    /// ([`crate::runs::batches::open_calls::set_aside_open_calls`]), so a wait is kept
    /// and a batch runs on; the answer says so, or what was lost. A call
    /// `still_open` in the live registry is still deciding and is skipped.
    TurnEnded {
        still_open: crate::runs::batches::open_calls::StillOpen,
        /// Each `run` call asked to detach, as `(tool_use_id, request_id)`.
        detaching: std::collections::BTreeMap<String, String>,
    },
}

/// What a restart's answer knows about a call's effect, recorded as
/// `raw.effect` so tests and the UI need not read the prose.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum CallEffect {
    /// The call changed nothing.
    None,
    /// The call may or may not have taken effect.
    Unknown,
    /// Some of the call took effect, and the answer lists what is known.
    Partial,
    /// The call took effect before its result was lost.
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
    /// The run's exit reason, recorded as `raw.exit_reason` when the process
    /// ending is what lost the result.
    exit_reason: Option<String>,
    /// The report to seal a still-pending ledger row with, so a redelivery of
    /// this call replays the answer instead of stalling on the pending marker.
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

/// How long a stop waits for a resource write that is applying items to stop
/// at its next item boundary and seal its report.
const WRITE_STOP_WAIT: std::time::Duration = std::time::Duration::from_secs(3);

/// How long a process teardown waits for the writes it cut off to stop at
/// their next boundary, or finish the publication they had begun, before it
/// answers them. A write still running past this is answered `unknown`.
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
                    "SELECT report, finalized, callback_id FROM write_replay_ledger
                     WHERE run_id = ?1 AND tool_use_id = ?2",
                    (run_id.as_str(), tool_use_id.as_str()),
                )
                .await?;
            Ok(match rows.next().await? {
                Some(row) => Some(LedgerRow {
                    report: row.text(0)?,
                    finalized: row.i64(1)? != 0,
                    outcome_id: row
                        .opt_text(2)?
                        .into_iter()
                        .chain(Some(tool_use_id.clone()))
                        .find(|id| cairn_uri::is_valid_write_id(id)),
                }),
                None => None,
            })
        })
    })
    .await
}

/// The result a stop gives a `write` call that has no result yet, or `None`
/// when the write never claimed its ledger row (nothing took effect).
///
/// A resource write still applying items was asked to stop before its next
/// item; wait, bounded, for it to seal its row. A sealed row is reported as
/// it stands. A row still pending when the wait runs out (or one no carrier
/// is applying, such as a blocking group's checkpoint) is reported from its
/// last checkpoint, with every other item `not confirmed`: the carrier may
/// still be running, so nothing is ever called `not applied` from here.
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

/// A write's row in the replay ledger, as evidence of how far it got.
#[derive(Debug, Clone)]
pub(crate) struct LedgerRow {
    pub(crate) report: String,
    /// False only for a sealed commit whose delivery was interrupted before its
    /// row settled. A pending resource claim reads as finalized here: it is told
    /// apart by [`write_replay::is_pending`].
    pub(crate) finalized: bool,
    /// The id `cairn:~/writes/<id>` reads this row at, if it has a valid one.
    pub(crate) outcome_id: Option<String>,
}

/// Every clause of a restart answer but a run's follows this one. A run's own
/// wording opens with what action runs classify, so it has one source.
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

/// The opening of every answer the end-of-turn settlement writes.
const TURN_ENDED_OPENING: &str = "Your turn ended before this call answered.";

const PROCESS_END_WRITE_OUTSIDE_UNKNOWN: &str = "Files it targets outside the worktree are written as it goes and never rolled back, so some may have been written. Read them before re-sending it.";

/// How a call's result was lost, which decides what its answer may claim.
#[derive(Debug, Clone, Copy)]
pub(crate) enum Loss<'a> {
    /// The host died under the call. Nothing drained its write, so a file
    /// write may have committed without ever recording its ledger row.
    HostRestart,
    RunnerOutage {
        opening: &'a str,
    },
    /// The call's process ended while the host lived, as `opening` says. A
    /// write the teardown let reach its boundary (`drained`) has a ledger row
    /// exactly when it took effect; one still running when the answer was
    /// written may yet take effect.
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

/// The sentence a process-end answer opens with, naming why the process ended.
pub(crate) fn process_end_opening(exit_reason: &str) -> String {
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
        crate::runs::reap::STALE_RUN_EXIT_REASON => ended("it was no longer running"),
        depleted if depleted == crate::models::TurnEndReason::ProviderDepleted.to_string() => {
            stopped_by_cairn("its provider account is depleted")
        }
        "crash" | "" => ended("it crashed"),
        other => ended(&other.replace('_', " ")),
    }
}

/// What a lost call's answer says about it.
#[derive(Debug, Clone)]
pub(crate) struct LostCallAnswer {
    pub(crate) text: String,
    pub(crate) effect: CallEffect,
    pub(crate) seal_report: Option<String>,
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

/// Whether a write may target a file outside its worktree, which it writes to
/// disk while interpreting and never rolls back. Read from the target text
/// alone, so an absolute path inside the worktree counts too.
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

/// What can be said about a lost `write`, from its replay ledger row.
///
/// A resource-only batch claims its row before any dispatch, so no row means no
/// item ran. A batch with file targets records its row only after publication:
/// after a restart a commit can have landed before the row existed, so no row
/// proves nothing; after a drained process end the write either stopped before
/// its commit or finished recording it, so no row means nothing was committed.
/// The resource claim needs the delivery to have named its own call, which
/// byte-identical open twins cannot do: `has_identical_open_twin` marks that case.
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
    // The row outlives this answer: name where it can be read again, since a
    // late notice is never sent for a write the runner did not survive.
    let detail = |text: &str| match &row.outcome_id {
        Some(id) => format!("{text} Its outcome record is at `cairn:~/writes/{id}`."),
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

/// What `loss` lets an answer say about the open call `name(input)`. `ledger`
/// and `has_identical_open_twin` are consulted only for a `write`.
pub(crate) fn lost_call_answer(
    loss: Loss<'_>,
    name: &str,
    input: &serde_json::Value,
    ledger: Option<&LedgerRow>,
    has_identical_open_twin: bool,
) -> LostCallAnswer {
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

#[derive(Debug, Clone)]
struct RecordedCall {
    tool: ToolUseInfo,
    issued_at: i64,
    first_assistant_at: i64,
    message_index: usize,
    session_id: Option<String>,
    parent_tool_use_id: Option<String>,
}

/// A turn's assistant and tool-result events, in transcript order.
///
/// The unary `+` keeps the planner off `idx_events_type_run`: led by
/// `event_type`, it walks every assistant and tool_result event in the table
/// and filters run and turn afterwards (about 850 ms on a 4.4M-event database).
/// A turn's own events are a seek on `idx_events_turn_id`.
pub(crate) const RECORDED_CALLS_SQL: &str = "SELECT data, created_at
     FROM events
     WHERE +run_id = ?1
       AND turn_id = ?2
       AND +event_type IN ('assistant', 'tool_result')
     ORDER BY sequence ASC, rowid ASC";

/// A turn's call ids in the order its transcript issued them.
pub(crate) async fn call_order(db: &LocalDb, run_id: &str, turn_id: &str) -> DbResult<Vec<String>> {
    let (calls, _) = recorded_calls(db, run_id, turn_id).await?;
    Ok(calls.into_iter().map(|call| call.tool.id).collect())
}

/// A turn's calls in transcript order, and the ids its own events answered.
async fn recorded_calls(
    db: &LocalDb,
    run_id: &str,
    turn_id: &str,
) -> DbResult<(Vec<RecordedCall>, HashMap<String, i64>)> {
    let run_id = run_id.to_string();
    let turn_id = turn_id.to_string();
    db.read(|conn| {
        let run_id = run_id.clone();
        let turn_id = turn_id.clone();
        Box::pin(async move {
            let mut rows = conn
                .query(RECORDED_CALLS_SQL, (run_id.as_str(), turn_id.as_str()))
                .await?;
            let mut calls = Vec::new();
            let mut completed = HashMap::new();
            let mut message_index = 0;
            let mut first_assistant_at = None;
            while let Some(row) = rows.next().await? {
                let data = row.text(0)?;
                let at = row.i64(1)?;
                let Ok(event) = serde_json::from_str::<TranscriptEvent>(&data) else {
                    continue;
                };
                match event.event_type.as_str() {
                    "assistant" => {
                        message_index += 1;
                        let first_assistant_at = *first_assistant_at.get_or_insert(at);
                        for tool in event.tool_uses.unwrap_or_default() {
                            calls.push(RecordedCall {
                                tool,
                                issued_at: at,
                                first_assistant_at,
                                message_index,
                                session_id: event.session_id.clone(),
                                parent_tool_use_id: event.parent_tool_use_id.clone(),
                            });
                        }
                    }
                    "tool_result" => {
                        if let Some(tool_use_id) = event.tool_use_id {
                            completed.entry(tool_use_id).or_insert(at);
                        }
                    }
                    _ => {}
                }
            }
            Ok((calls, completed))
        })
    })
    .await
}

/// The tool names of the calls `turn_id` of `run_id` has issued and not yet had
/// answered, in transcript order: what the turn is doing between its tool
/// boundaries. Empty while it is generating.
pub(crate) async fn open_call_names(
    db: &LocalDb,
    run_id: &str,
    turn_id: &str,
) -> DbResult<Vec<String>> {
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
        "mcp__cairn__write" => Some("write"),
        "mcp__cairn__run" => Some("run"),
        _ => None,
    }
}

/// A serial client cannot dispatch later siblings while its first unanswered
/// call is missing. Report it without classifying those later siblings as overdue.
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
    // Outside the transcript read: a write still applying items is waited for.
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

/// Wait, bounded by [`PROCESS_END_DRAIN`], for every open write of `run_id` to
/// leave [`write_replay::WriteStops`]: each was asked to stop at its next boundary,
/// or is finishing the publication it had begun, or was aborted before it took
/// any effect.
async fn drain_open_writes(orch: &Orchestrator, run_id: &str, open: &[RecordedCall]) {
    let deadline = tokio::time::Instant::now() + PROCESS_END_DRAIN;
    while open.iter().any(|call| {
        is_write_tool_call(&call.tool.name) && orch.write_stops.is_applying(run_id, &call.tool.id)
    }) && tokio::time::Instant::now() < deadline
    {
        tokio::time::sleep(std::time::Duration::from_millis(25)).await;
    }
}

/// The waits of `run_id` set aside at their turn's end, by the call each
/// belongs to, with the label and deadline its answer names. Whatever their
/// state, the call's answer is the end-of-turn settlement's.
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

/// The calls of `run_id` a `tool_result` event has answered.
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

/// Whether a `run` call's input is a `waitFor`.
fn is_wait_call(input: &serde_json::Value) -> bool {
    input
        .get("commands")
        .and_then(serde_json::Value::as_array)
        .is_some_and(|items| items.iter().any(|item| item.get("waitFor").is_some()))
}

/// What the end-of-turn settlement can say about a call that a set-aside
/// speaks for, as `(text, effect, is_error)`: a wait kept as a set-aside
/// durable wait, a wait that could not be kept, or a `run` batch, detached or
/// answered on a socket nobody read. A batch is found by the request
/// `detaching` names (the set-aside asked it to detach), else by its call's
/// request row. `None` for any other call, which is answered as a lost call.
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
    let handle = detached::batch_handle(None, None, &request_id);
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

/// Every call of the turn nothing has answered and no active wait speaks for,
/// answered as `cause` (a restart, a process end, or the turn's own end)
/// allows. At a turn's end a wait set aside for it is answered too: its row
/// keeps the wait, not the call.
///
/// Answers are gathered per run, not per turn: a recorded tool result does not
/// always carry its turn, and a false answer laid over a real result would be
/// worse than leaving the call open. A provider can repeat a tool use across
/// assistant events, so ids are also deduplicated here.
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
            // A call still deciding is its handler's to settle; one the
            // registry cannot name might be any `run` call.
            let deciding = deciding.ids.contains(id)
                || (deciding.unidentified && is_run_tool_call(&call.tool.name, &call.tool.input));
            is_open && !deciding && seen.insert(id.clone())
        })
        .collect();
    let (reason, exit_reason, opening) = match cause {
        // The process lives on and serves its writes to their end: wait for
        // each, bounded, so its ledger row decides the answer. Nothing is
        // stopped, since a write that finishes is one that took effect.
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
            // The host outlives the process, so its writes are still being
            // served: stop each at its next boundary and wait for it there,
            // so its ledger row is what decides the answer.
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
        let mut answer = lost_call_answer(
            loss,
            &tool.name,
            &tool.input,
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
                           OR started_ms IS NOT NULL OR ended_ms IS NOT NULL OR \"end\" IS NOT NULL)
                     )",
                    (run_id.to_string(), tool.id.clone()), |_| Ok(()),
                ).await.map_err(|error| error.to_string())?.is_some();
                if never_placed {
                    answer.text = format!("{} This call was never placed, so nothing ran or was committed; rerun it if still needed.", outage.opening());
                    answer.effect = CallEffect::None;
                }
            }
        }
        results.push(PendingToolResult {
            tool_use_id: tool.id.clone(),
            tool_name: tool.name.clone(),
            session_id: call.session_id.clone(),
            parent_tool_use_id: call.parent_tool_use_id.clone(),
            result: answer.text,
            // A write that landed succeeded; only the delivery of its result failed.
            is_error: answer.effect != CallEffect::Landed,
            reason,
            effect: Some(answer.effect),
            exit_reason: exit_reason.clone(),
            seal_report: answer.seal_report,
        });
    }
    Ok(results)
}

/// `raw.reason` of a result the restart settlement wrote.
pub(crate) const HOST_RESTART_REASON: &str = "host_restart";

/// `raw.reason` of a result a process teardown's settlement wrote.
pub(crate) const PROCESS_LOST_REASON: &str = "process_lost";

/// `raw.reason` of a result the end-of-turn settlement wrote.
pub(crate) const TURN_ENDED_REASON: &str = "turn_ended";
pub(crate) const USER_STOP_REASON: &str = "user_stop";
pub(crate) const USER_STOP_AFTER_WRITE_EFFECT_REASON: &str = "user_stop_after_write_effect";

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

/// The ids of the tool calls a turn still owes results for, as a user stop
/// reads them.
#[cfg(test)]
pub(crate) fn pending_tool_result_ids(
    orch: &Orchestrator,
    run_id: &str,
    turn_id: &str,
) -> Result<Vec<String>, String> {
    pending_tool_results(orch, run_id, turn_id, InterruptCause::UserStop)
        .map(|pending| pending.into_iter().map(|call| call.tool_use_id).collect())
}

/// Answer every open call of `turn_id` as `cause` dictates, returning how many
/// results were written.
///
/// A restart or process-end answer needs no idempotency key. No process remains
/// that could answer the call, and a call answered by any means is excluded
/// when the candidates are read, so a second settlement of the same turn finds
/// nothing left to answer.
pub(crate) fn settle_unanswered_calls(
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

/// Persist all answers before any notification can launch a successor.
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

/// Answer the open calls of `turn_id`, which the end of run `run_id`'s agent
/// process cut off while this host lived on, for the run's `exit_reason`.
///
/// Called before the turn is terminalized and before any successor can be
/// launched, because a successor's prompt is composed once and must carry
/// these answers. A failure is logged and costs the turn only its answers:
/// the teardown that calls this finalizes the run whatever happens here.
pub(crate) fn settle_calls_cut_off_by_process_end(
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

/// How long the end of a turn waits for the calls it set aside to commit what
/// became of them (a wait's row, a batch's detached row) before it answers the
/// rest. A call still deciding past this is left unanswered rather than
/// answered falsely.
#[cfg(not(test))]
const TURN_END_SET_ASIDE_DRAIN: std::time::Duration = std::time::Duration::from_secs(10);
#[cfg(test)]
const TURN_END_SET_ASIDE_DRAIN: std::time::Duration = std::time::Duration::from_millis(500);

/// Answer the call a turn-end set-aside just finished deciding, once its
/// handler has left the live registry: the owner of that call's answer when
/// the decision outlasted [`TURN_END_SET_ASIDE_DRAIN`], so the end of the
/// turn skipped it. `own` is the call's `(tool_use_id, request_id)` when it is
/// a detached batch. The settlement is idempotent: a call the end of the turn
/// already answered is not answered again, and calls still deciding are left
/// to their own handlers. Returns once the answers are persisted, so the
/// caller arms the call's result only after its answer exists.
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

/// Set aside every call `turn_id` of `run_id` left open when it ended cleanly,
/// then answer each call it left open, so none is silently dropped.
///
/// A provider can close a turn without taking a call's answer (Codex has done
/// so with `waitFor` calls inside their inline budget, and with calls whose
/// handler had already answered). A reply then reaches nobody. So an open wait
/// becomes a set-aside durable wait whose result reaches the job as a notice,
/// an open `run` batch detaches and reports the same way, and the turn's
/// transcript answers each call it left open with a `turn_ended` result saying
/// which of those happened, or what is known about a call nothing kept.
///
/// Synchronous, and run before the turn is released: the turn is still the
/// job's running head, so no successor can be admitted, and its prompt (which
/// carries these answers through `lost_calls_note`) is composed only after
/// they exist. Each set-aside call stays in the live registry until its row
/// commits, which is what the drain waits for; a call still deciding when the
/// drain ends is not answered here, so no answer contradicts a row that
/// commits a moment later. The open calls come from the live registries and
/// from the turn's own transcript, which the provider writes before it reports
/// the turn complete; a turn with none of either costs one indexed read.
pub(crate) fn set_aside_calls_open_at_turn_end(orch: &Orchestrator, run_id: &str, turn_id: &str) {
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

/// A quoted answer past this many characters is cut, so one write with a huge
/// report cannot swamp the prompt that resumes its turn.
const RESTART_NOTE_QUOTE_LIMIT: usize = 4_000;
const RESTART_NOTE_SUBJECT_LIMIT: usize = 120;

fn truncated_chars(text: &str, limit: usize) -> Option<String> {
    text.char_indices()
        .nth(limit)
        .map(|(end, _)| text[..end].to_string())
}

/// What a call acted on, for naming it in a sentence: the first target, path or
/// command in its input.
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

/// A turn's tool results that carry a `raw.reason`, in transcript order. Only a
/// settlement's answers carry one, so on almost every turn this is empty.
///
/// The reason test is spelled exactly as `idx_events_turn_call_answers` spells
/// its predicate, which is what lets Turso substitute that partial index: the
/// statement reads these rows and no other row of the turn or the table. The
/// `json_valid` guard keeps `json_extract` off a body that is not JSON.
pub(crate) const CALL_ANSWERS_SQL: &str = "SELECT data
     FROM events
     WHERE turn_id = ?2
       AND event_type = 'tool_result'
       AND CASE WHEN json_valid(data) THEN json_extract(data, '$.raw.reason') END IS NOT NULL
       AND +run_id = ?1
     ORDER BY sequence ASC, rowid ASC";

/// A turn's assistant events, in transcript order: where the calls the answers
/// name recorded their input. A seek on `idx_events_turn_id`; the unary `+`s
/// keep the planner off `idx_events_type_run`, which leads with the type and
/// walks every assistant event in the table.
pub(crate) const TURN_ASSISTANT_EVENTS_SQL: &str = "SELECT data
     FROM events
     WHERE turn_id = ?2
       AND +run_id = ?1
       AND +event_type = 'assistant'
     ORDER BY sequence ASC, rowid ASC";

/// The results the provider itself reported on a turn for the calls named in
/// the JSON array `?3`, as opposed to a settlement's synthetic answers. A seek
/// on `idx_events_turn_id`, spelled like [`TURN_ASSISTANT_EVENTS_SQL`].
pub(crate) const TURN_REAL_RESULTS_SQL: &str = "SELECT data
     FROM events
     WHERE turn_id = ?2
       AND +run_id = ?1
       AND +event_type = 'tool_result'
       AND CASE WHEN json_valid(data) THEN json_extract(data, '$.toolUseId') END
           IN (SELECT value FROM json_each(?3))
       AND CASE WHEN json_valid(data) THEN json_extract(data, '$.raw.synthetic') END IS NOT 1
     ORDER BY sequence ASC, rowid ASC";

/// The events `sql` selects, bound as `?1` run, `?2` turn, then `extra`.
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

/// Whether `event` is an answer a settlement wrote for one of `reasons`.
fn answers_for(event: &TranscriptEvent, reasons: &[&str]) -> bool {
    event
        .raw
        .as_ref()
        .and_then(|raw| raw.get("reason"))
        .and_then(serde_json::Value::as_str)
        .is_some_and(|reason| reasons.contains(&reason))
}

/// The list a resume prompt carries: each call a settlement with one of
/// `reasons` (`raw.reason`) answered on this turn, named, with the settlement's
/// own text. `None` when it answered none.
///
/// This prompt is what reaches the model: a native resume reads the provider's
/// own session file, not the transcript event the settlement wrote.
///
/// It is composed on every resume, after nearly every turn, so it reads only
/// the turn's settlement answers, and the turn's calls only when one of them
/// is for `reasons`.
pub(crate) async fn lost_calls_note(
    db: &LocalDb,
    run_id: &str,
    turn_id: &str,
    reasons: &[&str],
) -> DbResult<Option<String>> {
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
    Ok(render_lost_calls(&answers, &calls, &results, reasons))
}

fn is_synthetic(event: &TranscriptEvent) -> bool {
    event
        .raw
        .as_ref()
        .and_then(|raw| raw.get("synthetic"))
        .and_then(serde_json::Value::as_bool)
        == Some(true)
}

/// The note for the `answers` among `events` that are for `reasons`, naming
/// each by the input its call recorded in `calls`. A call's own result among
/// `results`, which can only have arrived after the settlement answered it,
/// outranks that answer: it is what the call actually did.
pub(crate) fn render_lost_calls(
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
