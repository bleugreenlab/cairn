use std::{sync::Arc, time::Duration};

use super::batches::types::TerminalWaitEvent;
use super::durable_suspend::{self, Condition, Record};
use crate::execution::checks::requests::CheckRequestRow;
use crate::execution::checks_settlement::{
    node_checks_settlement_for_waiter, node_checks_settlement_reading, ChecksTarget, TurnReading,
};
use crate::execution::terminal_recovery_clock;
use crate::execution::terminal_refs::{lookup_terminal_for_wake, TerminalOwner};
use crate::orchestrator::Orchestrator;
use cairn_checks::status::settlement::{ChecksSnapshot, Settlement, VERDICTLESS_DWELL_MS};
use cairn_core_base::storage::{LocalDb, RowExt};

// WHY: Chat handoff detection in suspensionHandoff.ts matches this exact recovery note.
fn recovering_terminal_wait_note(slug: &str, settles_at_unix: i64) -> String {
    format!(
        "Terminal {slug} is recovering; {}, and this wait resolves then at the latest.",
        terminal_recovery_clock::recovery_deadline_clause(settles_at_unix)
    )
}

pub async fn terminal_wait_recovery_note(
    db: &LocalDb,
    job_id: &str,
    condition: &Condition,
) -> Option<String> {
    let settles_at =
        terminal_recovery_clock::terminal_recovery_settles_at(chrono::Utc::now().timestamp())?;
    terminal_wait_recovery_note_at(db, job_id, condition, settles_at).await
}

async fn terminal_wait_recovery_note_at(
    db: &LocalDb,
    job_id: &str,
    condition: &Condition,
    settles_at: i64,
) -> Option<String> {
    let Condition::Terminal { slug, owner, .. } = condition else {
        return None;
    };
    let owner = owner.clone().unwrap_or_else(|| TerminalOwner::Job {
        job_id: job_id.to_string(),
    });
    let row = lookup_terminal_for_wake(db, &owner, slug).await.ok()??;
    if row.status != "recovering" {
        return None;
    }
    Some(recovering_terminal_wait_note(slug, settles_at))
}

pub async fn check_requests_condition(
    orch: &Orchestrator,
    reference: &str,
    home: Option<&str>,
    suite: Option<&str>,
) -> Result<Option<Condition>, String> {
    use crate::execution::checks::requests;
    let reference = reference.trim();
    let expanded = if cairn_core_base::resource_support::home::is_home_relative_target(reference) {
        let Some(home) = home else {
            return Ok(None);
        };
        match cairn_core_base::resource_support::home::resolve_home_relative_against(
            home, reference,
        ) {
            Some(expanded) => expanded,
            None => return Ok(None),
        }
    } else {
        reference.to_string()
    };
    let canonical = expanded.trim_end_matches('/');
    let refuse_suite = || {
        suite.map(str::trim).filter(|s| !s.is_empty()).map(|_| {
            "a check request already names its suite; drop suite from this wait".to_string()
        })
    };
    if let Some(request) = requests::request_at(orch, canonical)
        .await
        .map_err(|error| format!("{error}; nothing to wait for"))?
    {
        if let Some(error) = refuse_suite() {
            return Err(error);
        }
        return Ok(Some(Condition::CheckRequests {
            uri: request.uri,
            project_id: request.project_id,
            ids: vec![request.row.id],
        }));
    }
    let resolved = cairn_uri::parse_uri(canonical)
        .and_then(|resource| cairn_uri::delegate_thread_descendant(resource).ok());
    let (project, number, exec_seq, node_id, task_name) = match resolved {
        Some(cairn_uri::CairnResource::NodeCheckRequests {
            project,
            number,
            exec_seq,
            node_id,
        }) => (project, number, exec_seq, node_id, None),
        Some(cairn_uri::CairnResource::TaskCheckRequests {
            project,
            number,
            exec_seq,
            node_id,
            task_name,
        }) => (project, number, exec_seq, node_id, Some(task_name)),
        _ => return Ok(None),
    };
    if let Some(error) = refuse_suite() {
        return Err(error);
    }
    let db = orch.db.for_project(&project).await;
    let job_id = crate::resource_support::node_owner::resolve_node_or_task_job_id(
        &db,
        &project,
        number,
        exec_seq,
        &node_id,
        task_name.as_deref(),
    )
    .await?;
    let open = requests::open_requests_of_requester(orch, &job_id).await?;
    let checks = canonical.trim_end_matches("/requests");
    let Some(first) = open.first() else {
        return Err(format!(
            "{checks} has no open check requests, so there is nothing to wait for. File one with write({{changes:[{{target:\"{checks}\",mode:\"append\",payload:{{suite:\"<suite>\"}}}}]}})"
        ));
    };
    Ok(Some(Condition::CheckRequests {
        uri: canonical.to_string(),
        project_id: first.project_id.clone(),
        ids: open.iter().map(|row| row.id.clone()).collect(),
    }))
}

pub const OWN_CHECKS_NEXT_TURN: &str = "If your session continues straight into a new turn (a Codex goal), the wave that ending this turn armed is now in flight, so wait on it there with `run({commands:[{waitFor:{kind:\"checks\",ref:\"cairn:~/checks\",on:\"settled\"}}]})`.";

pub async fn own_checks_condition(
    orch: &Orchestrator,
    target: ChecksTarget,
    suite: Option<String>,
    adjustment: Option<cairn_common::adjustment::Adjustment>,
) -> Result<
    (
        Condition,
        Option<i64>,
        Option<cairn_common::adjustment::Adjustment>,
    ),
    String,
> {
    let snapshot = node_checks_settlement_reading(
        orch,
        &target.job_id,
        suite.as_deref(),
        TurnReading::OwnWaiter,
    )
    .await?;
    let running =
        matches!(&snapshot.settlement, Settlement::Moving(moving) if !moving.running.is_empty());
    let in_flight = running
        || snapshot.has_open_requested_lanes()
        || crate::execution::checks_settlement::wave_in_flight(orch, &target.job_id).await?;
    let owed = if snapshot.retired.is_none() {
        snapshot.wave_verdictless()
    } else {
        Vec::new()
    };
    if !in_flight && !owed.is_empty() {
        return Err(own_checks_unarmed(&owed));
    }
    Ok((
        Condition::Checks {
            uri: target.uri,
            job_id: target.job_id,
            suite,
            own: true,
        },
        None,
        adjustment,
    ))
}

#[doc(hidden)]
pub fn own_checks_unarmed(owed: &[String]) -> String {
    format!(
        "Nothing is armed on your own check lanes yet: {} hold no verdict for this head, and their review wave arms when this turn ends, so a wait inside this turn would never fire. Nothing was armed. To hear the verdicts, end your turn on a wake: `write({{changes:[{{target:\"cairn:~/wakes\",mode:\"append\",payload:{{subscribe:{{kind:\"checks\"}}}}}}]}})`. {OWN_CHECKS_NEXT_TURN}",
        owed.join(", ")
    )
}

pub async fn job_project_key(db: &LocalDb, job_id: &str) -> Result<Option<String>, String> {
    db.query_opt_text(
        "SELECT p.key FROM jobs j JOIN projects p ON p.id = j.project_id WHERE j.id = ?1",
        (job_id.to_string(),),
    )
    .await
    .map_err(|error| error.to_string())
}

pub async fn batch_condition(
    orch: &Orchestrator,
    reference: &str,
    home: Option<&str>,
    caller_project: &str,
) -> Result<Condition, String> {
    let batch =
        resolve_batch_handle(orch, reference, home, caller_project, BatchHandleUse::Wait).await?;
    Ok(Condition::Batch {
        uri: batch.uri,
        request_id: batch.request_id,
        job_id: batch.job_id,
        project: batch.project,
    })
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ResolvedBatch {
    pub uri: String,
    pub request_id: String,
    pub job_id: String,
    pub project: String,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum BatchHandleUse {
    Wait,
    Rerun,
}

impl BatchHandleUse {
    fn takes(self) -> &'static str {
        match self {
            Self::Wait => "A batch wait",
            Self::Rerun => "A re-run's `from`",
        }
    }

    fn nothing_done(self) -> &'static str {
        match self {
            Self::Wait => "nothing was armed",
            Self::Rerun => "nothing ran",
        }
    }

    fn reads(self) -> &'static str {
        match self {
            Self::Wait => "A batch wait reads only batches in your own project",
            Self::Rerun => "A re-run runs only batches recorded in your own project",
        }
    }
}

pub async fn resolve_batch_handle(
    orch: &Orchestrator,
    reference: &str,
    home: Option<&str>,
    caller_project: &str,
    used_by: BatchHandleUse,
) -> Result<ResolvedBatch, String> {
    use cairn_db::storage::address_numbers::{resolve, Numbered};
    let (takes, nothing_done) = (used_by.takes(), used_by.nothing_done());
    let reference = reference.trim();
    let expanded = if cairn_core_base::resource_support::home::is_home_relative_target(reference) {
        let home = home.ok_or_else(|| {
            format!("`{reference}` is relative to a home this call has none of; name the batch by its full address")
        })?;
        cairn_core_base::resource_support::home::resolve_home_relative_against(home, reference)
            .ok_or_else(|| format!("`{reference}` does not resolve against `{home}`"))?
    } else {
        reference.to_string()
    };
    let canonical = expanded.trim_end_matches('/').to_string();
    let not_a_batch = || {
        format!(
            "`{reference}` is not a run. {takes} takes a run's call address, such as `cairn:~/calls/3`, another node's `.../calls/<n>`, or a project request address `cairn://p/<project>/requests/<id>`."
        )
    };
    let resolved = cairn_uri::parse_uri(&canonical)
        .and_then(|resource| cairn_uri::delegate_thread_descendant(resource).ok())
        .ok_or_else(not_a_batch)?;
    let mut call = None;
    let (project, owner, segment) = match resolved {
        cairn_uri::CairnResource::NodeCall {
            project,
            number,
            exec_seq,
            node_id,
            call: named,
        } => {
            call = Some(i64::from(named));
            (
                project,
                Some((number, exec_seq, node_id, None)),
                named.to_string(),
            )
        }
        cairn_uri::CairnResource::TaskCall {
            project,
            number,
            exec_seq,
            node_id,
            task_name,
            call: named,
        } => {
            call = Some(i64::from(named));
            (
                project,
                Some((number, exec_seq, node_id, Some(task_name))),
                named.to_string(),
            )
        }
        cairn_uri::CairnResource::NodeBatch {
            project,
            number,
            exec_seq,
            node_id,
            request_id,
        } => (project, Some((number, exec_seq, node_id, None)), request_id),
        cairn_uri::CairnResource::TaskBatch {
            project,
            number,
            exec_seq,
            node_id,
            task_name,
            request_id,
        } => (
            project,
            Some((number, exec_seq, node_id, Some(task_name))),
            request_id,
        ),
        cairn_uri::CairnResource::ProjectRequest { project, id } => (project, None, id),
        _ => return Err(not_a_batch()),
    };
    if !project.eq_ignore_ascii_case(caller_project) {
        return Err(format!(
            "`{reference}` names a batch in project `{project}`. {}, `{caller_project}`, so {nothing_done}.",
            used_by.reads()
        ));
    }
    let db = orch.db.for_project(&project).await;
    let (request_id, scope_job) = match owner {
        Some((number, exec_seq, node_id, task_name)) => {
            let job_id = crate::resource_support::node_owner::resolve_node_or_task_job_id_for_read(
                &db,
                &project,
                number,
                exec_seq,
                &node_id,
                task_name.as_deref(),
            )
            .await?;
            let request_id = match call {
                Some(call) => batch_of_call(&db, &job_id, call)
                    .await?
                    .map_err(|why| format!("`{reference}` {why}, so {nothing_done}."))?,
                None => resolve(&db, Numbered::RunBatch, Some(&job_id), &segment)
                    .await?
                    .map_or_else(|| segment.clone(), |resolved| resolved.id),
            };
            (request_id, Some(job_id))
        }
        None => (segment.clone(), None),
    };
    let mut owning_job = batch_owner(&db, &request_id)
        .await?
        .filter(|job| scope_job.as_ref().is_none_or(|scope| scope == job));
    // WHY: A project request address can contain a globally unique batch id owned by another project.
    if let Some(job) = owning_job.clone() {
        let owner_project = job_project_key(&db, &job).await?;
        if !owner_project.is_some_and(|key| key.eq_ignore_ascii_case(caller_project)) {
            owning_job = None;
        }
    }
    let Some(job_id) = owning_job else {
        let collection = canonical
            .rsplit_once('/')
            .map_or(canonical.as_str(), |(parent, _)| parent);
        return Err(format!(
            "No run batch {segment} was found under `{collection}`, so {nothing_done}. Read `{collection}` for the batches it holds."
        ));
    };
    let named_by_call = match canonical.rsplit_once("/batches/") {
        Some((home, _)) => cairn_db::storage::tool_calls::call_of_batch(&db, &request_id)
            .await
            .map_err(|error| error.to_string())?
            .map(|call| format!("{home}/calls/{call}")),
        None => None,
    };
    Ok(ResolvedBatch {
        uri: named_by_call.unwrap_or(canonical),
        request_id,
        job_id,
        project,
    })
}

pub async fn batch_of_call(
    db: &LocalDb,
    job_id: &str,
    call: i64,
) -> Result<Result<String, String>, String> {
    use cairn_db::storage::tool_calls;
    let unreadable = |error: cairn_db::storage::DbError| error.to_string();
    if let Some(request_id) = tool_calls::batch_of_call(db, job_id, call)
        .await
        .map_err(unreadable)?
    {
        return Ok(Ok(request_id));
    }
    let recorded = tool_calls::by_number(db, job_id, call)
        .await
        .map_err(unreadable)?;
    let highest = tool_calls::highest_number(db, job_id)
        .await
        .map_err(unreadable)?;
    Ok(Err(match recorded {
        Some(recorded) if recorded.verb == "run" => {
            "is a `run` that started no batch: it was answered on its own".to_string()
        }
        Some(recorded) => format!("is a `{}` call, not a run", recorded.verb),
        None if call <= highest => "has expired, and no run is recorded under it".to_string(),
        None => format!("names no recorded call; the newest is {highest}"),
    }))
}

async fn batch_owner(db: &LocalDb, request_id: &str) -> Result<Option<String>, String> {
    let ledger = db
        .query_opt_text(
            "SELECT job_id FROM run_batch_requests WHERE request_id=?1",
            (request_id.to_string(),),
        )
        .await
        .map_err(|error| error.to_string())?;
    if ledger.is_some() {
        return Ok(ledger);
    }
    Ok(super::batches::detached::load(db, request_id)
        .await?
        .map(|batch| batch.job_id))
}

fn with_wait_note(answer: String, note: Option<&str>) -> String {
    let Some(note) = note else {
        return answer;
    };
    match serde_json::from_str::<serde_json::Value>(&answer) {
        Ok(serde_json::Value::Object(mut fields)) => {
            fields.insert("note".into(), note.into());
            serde_json::Value::Object(fields).to_string()
        }
        _ => format!("{answer}\n\nNote: {note}"),
    }
}

const HINTED_AT_MOST: usize = 3;

async fn event_wait_hint(orch: &Orchestrator, db: &LocalDb, timer: &Record) -> Option<String> {
    use super::batches::detached::{self, DetachedState};
    let mut lines: Vec<String> =
        detached::overlapping(db, &timer.job_id, timer.created, HINTED_AT_MOST)
            .await
            .unwrap_or_default()
            .iter()
            .map(|batch| {
                let handle = batch.handle();
                let wait = format!("`{{waitFor:{{kind:\"batch\",ref:\"{handle}\"}}}}`");
                match batch.state {
                    DetachedState::Parked | DetachedState::Running => {
                        format!("`{handle}` is still running: {wait} wakes the moment it settles.")
                    }
                    DetachedState::Settled | DetachedState::Lost => format!(
                    "`{handle}` settled while this timer ran: {wait} would have woken you then."
                ),
                }
            })
            .collect();
    let room = HINTED_AT_MOST - lines.len();
    if room > 0 {
        let requests = crate::execution::checks::requests::requests_of_requester_open_since(
            orch,
            &timer.job_id,
            timer.created,
            room,
        )
        .await
        .unwrap_or_default();
        for row in requests {
            let key = db
                .query_opt_text(
                    "SELECT key FROM projects WHERE id=?1",
                    (row.project_id.clone(),),
                )
                .await
                .ok()
                .flatten()
                .unwrap_or_default();
            let uri = row.uri(&key);
            let wait = format!("`{{waitFor:{{kind:\"checks\",ref:\"{uri}\",on:\"verdict\"}}}}`");
            lines.push(if row.is_open() {
                format!(
                    "`{uri}` ({}) is still open: {wait} wakes the moment it settles.",
                    row.suite
                )
            } else {
                format!(
                    "`{uri}` ({}) settled while this timer ran: {wait} would have woken you then.",
                    row.suite
                )
            });
        }
    }
    (!lines.is_empty()).then(|| lines.join(" "))
}

pub async fn trigger(orch: Orchestrator, db: Arc<LocalDb>, r: Record) -> Result<String, String> {
    match &r.condition {
        Condition::Duration => {
            let deadline = r.deadline.unwrap();
            let left = deadline - chrono::Utc::now().timestamp_millis();
            if left > 0 {
                tokio::time::sleep(Duration::from_millis(left as u64)).await
            }
            let elapsed = serde_json::json!({"outcome":"elapsed","elapsedMs":chrono::Utc::now().timestamp_millis()-r.created,"deadlineMs":deadline}).to_string();
            Ok(with_wait_note(
                elapsed,
                event_wait_hint(&orch, &db, &r).await.as_deref(),
            ))
        }
        Condition::Terminal {
            uri,
            slug,
            owner,
            on,
            phrase,
        } => {
            let owner = owner.clone().unwrap_or_else(|| TerminalOwner::Job {
                job_id: r.job_id.clone(),
            });
            loop {
                stand_down_if_settled(&db, &r.id).await?;
                if let Some(v) =
                    terminal(&orch, &db, &owner, uri, slug, on, phrase.as_deref()).await?
                {
                    return Ok(v);
                }
                tokio::time::sleep(Duration::from_millis(100)).await
            }
        }
        Condition::Checks {
            uri,
            job_id,
            suite,
            own,
        } => checks(&orch, &db, &r, uri, job_id, suite.as_deref(), *own).await,
        Condition::CheckRequests {
            uri,
            project_id,
            ids,
        } => check_requests(&orch, &db, &r, uri, project_id, ids).await,
        Condition::Batch {
            uri,
            request_id,
            project,
            ..
        } => batch(&orch, &db, &r, uri, request_id, project).await,
        Condition::RunBatch { .. }
        | Condition::McpContinuation { .. }
        | Condition::OperatorRequest { .. }
        | Condition::ArtifactGate { .. } => {
            Err("this durable suspension has no waitFor condition to await".into())
        }
    }
}

const SETTLED_ELSEWHERE: &str = "this wait was settled by another resolver";

async fn stand_down_if_settled(db: &LocalDb, wait_id: &str) -> Result<(), String> {
    if durable_suspend::still_pending(db, wait_id).await {
        Ok(())
    } else {
        Err(SETTLED_ELSEWHERE.into())
    }
}

pub async fn acknowledge_batch_answer(db: &LocalDb, wait: &Record) {
    if let Condition::Batch {
        request_id, job_id, ..
    } = &wait.condition
    {
        if job_id == &wait.job_id {
            let notice = crate::orchestrator::wakes::run_batch_notice_id(request_id);
            if let Err(error) =
                crate::messages::side_channel::stamp_delivered_by_id_async(db, &notice).await
            {
                log::warn!("batch wait {}: {error}", wait.id);
            }
        }
    }
}

async fn batch(
    orch: &Orchestrator,
    db: &LocalDb,
    wait: &Record,
    uri: &str,
    request_id: &str,
    project: &str,
) -> Result<String, String> {
    use super::batches::detached;
    const HEARTBEAT: Duration = Duration::from_secs(30);
    let batch_db = orch.db.for_project(project).await;
    loop {
        stand_down_if_settled(db, &wait.id).await?;
        // WHY: Subscribing after the read can miss a settlement between the read and the wait.
        let mut settled = detached::subscribe_settlements();
        if let Some(answer) = batch_outcome(orch, &batch_db, uri, request_id).await? {
            return Ok(answer);
        }
        let _ = tokio::time::timeout(HEARTBEAT, settled.changed()).await;
    }
}

#[doc(hidden)]
pub const BATCH_UNHELD_GRACE_MS: i64 = 2 * 60 * 1000;

async fn batch_outcome(
    orch: &Orchestrator,
    db: &LocalDb,
    uri: &str,
    request_id: &str,
) -> Result<Option<String>, String> {
    use super::batches::detached::{self, DetachedState};
    if let Some(row) = detached::load(db, request_id).await? {
        return Ok(match row.state {
            DetachedState::Settled | DetachedState::Lost => Some(batch_wait_result(uri, &row)),
            DetachedState::Parked | DetachedState::Running => None,
        });
    }
    let ledger = db
        .query_opt(
            "SELECT \"end\", received_ms FROM run_batch_requests WHERE request_id=?1",
            (request_id.to_string(),),
            |row| Ok((row.opt_text(0)?, row.opt_i64(1)?)),
        )
        .await
        .map_err(|error| error.to_string())?;
    let Some((end, received_ms)) = ledger else {
        return Ok(None);
    };
    let unrecorded = match end.as_deref() {
        Some("detached") => "its call detached it but no detached record exists",
        Some(end) => {
            return Ok(Some(format!(
                "Batch {uri} settled: its call ended ({end}) and carried the result to the turn that made it, so there is no detached output to return. `{uri}` holds its whole lifecycle."
            )))
        }
        None => "its call recorded no ending",
    };
    let held = detached::batch_is_live(orch, request_id)
        || durable_suspend::pending_run_batch_wait(db, request_id)
            .await?
            .is_some();
    Ok(unheld_batch_lost(
        uri,
        unrecorded,
        held,
        received_ms,
        chrono::Utc::now().timestamp_millis(),
    ))
}

#[doc(hidden)]
pub fn unheld_batch_lost(
    uri: &str,
    unrecorded: &str,
    held: bool,
    received_ms: Option<i64>,
    now_ms: i64,
) -> Option<String> {
    let age = now_ms - received_ms.unwrap_or(i64::MAX);
    (!held && age >= BATCH_UNHELD_GRACE_MS).then(|| {
        format!(
            "Batch {uri} lost: nothing in this Cairn holds it and {unrecorded}, so it can no longer report and its outcome is unknown. `{uri}` holds what was recorded."
        )
    })
}

fn batch_wait_result(uri: &str, row: &super::batches::detached::DetachedBatch) -> String {
    use super::batches::detached::{self, DetachedState};
    if row.state == DetachedState::Lost {
        return format!(
            "Batch {uri} lost: {}. Its outcome is unknown.{}",
            row.lost_evidence
                .as_deref()
                .unwrap_or("no evidence was recorded"),
            if row.commits {
                " It carried a commit_msg; read `cairn:@/vcs/log?limit=5` before re-running it."
            } else {
                ""
            }
        );
    }
    let verdict = row.verdict.as_deref().unwrap_or("finished");
    let ended = if verdict.starts_with("it was cancelled") {
        "cancelled"
    } else {
        "settled"
    };
    let mut answer = format!(
        "Batch {uri} {ended}: {verdict}, {}.",
        detached::commit_phrase(row)
    );
    if let Some(output) = row
        .output
        .as_deref()
        .filter(|output| !output.trim().is_empty())
    {
        answer.push_str("\n\n");
        answer.push_str(output);
    }
    answer
}

// WHY: Without a sealed wave snapshot, each read re-resolves trees and the cumulative diff through jj.
async fn checks(
    orch: &Orchestrator,
    db: &LocalDb,
    wait: &Record,
    uri: &str,
    job_id: &str,
    suite: Option<&str>,
    own: bool,
) -> Result<String, String> {
    let (wait_id, created) = (wait.id.as_str(), wait.created);
    const IN_FLIGHT_POLL: Duration = Duration::from_secs(2);
    const QUIET_POLL: Duration = Duration::from_secs(10);
    const UNAVAILABLE_GRACE_MS: i64 = 10 * 60 * 1000;

    let mut verdictless_since: Option<i64> = None;
    let mut unavailable_since: Option<i64> = None;
    let mut unplaced_since: Option<i64> = None;
    crate::orchestrator::wakes::take_settle_wake_back(orch, &wait.job_id, uri).await;
    let mut request_settlements = crate::execution::checks::requests::subscribe_settlements();
    loop {
        stand_down_if_settled(db, wait_id).await?;
        let read = if own {
            node_checks_settlement_reading(orch, job_id, suite, TurnReading::OwnWaiter)
                .await
                .map(|snapshot| (snapshot, false))
        } else {
            node_checks_settlement_for_waiter(orch, job_id, suite, &wait.job_id).await
        };
        let (snapshot, parked_on_waiter) = match read {
            Ok(read) => {
                unavailable_since = None;
                read
            }
            Err(error) => {
                let now = chrono::Utc::now().timestamp_millis();
                let since = *unavailable_since.get_or_insert(now);
                if now - since >= UNAVAILABLE_GRACE_MS {
                    return Err(format!(
                        "{uri} has been unreadable for {} minutes, so its lanes cannot be observed \
                         and this wait would never fire: {error}",
                        UNAVAILABLE_GRACE_MS / 60_000
                    ));
                }
                log::debug!("checks wait on {uri}: snapshot unavailable ({error}); retrying");
                tokio::time::sleep(QUIET_POLL).await;
                continue;
            }
        };
        let now = chrono::Utc::now().timestamp_millis();
        match &snapshot.settlement {
            Settlement::Settled { .. } if snapshot.retired.is_some() => {
                let answer =
                    settled_node_result(orch, job_id, uri, suite, &snapshot, now - created).await;
                return noting_parked_on_waiter(parked_on_waiter, answer);
            }
            Settlement::Settled { verdictless } if verdictless.is_empty() => {
                let answer =
                    settled_node_result(orch, job_id, uri, suite, &snapshot, now - created).await;
                return noting_parked_on_waiter(parked_on_waiter, answer);
            }
            Settlement::Settled { .. } if own => {
                return Ok(own_settled_result(uri, suite, &snapshot, now - created));
            }
            Settlement::Settled { .. } => {
                let since = *verdictless_since.get_or_insert(now);
                if now - since >= VERDICTLESS_DWELL_MS {
                    let answer =
                        settled_node_result(orch, job_id, uri, suite, &snapshot, now - created)
                            .await;
                    return noting_parked_on_waiter(parked_on_waiter, answer);
                }
            }
            Settlement::Moving(moving) => {
                verdictless_since = None;
                if moving.only_awaiting_placement() {
                    let since = *unplaced_since.get_or_insert(now);
                    if now - since >= NOT_PLACED_BOUND_MS {
                        crate::orchestrator::wakes::hand_settle_wake_to(orch, &wait.job_id, uri)
                            .await?;
                        let lanes = unplaced_lanes(orch, job_id, &snapshot, now).await;
                        return Ok(not_placed_lanes_result(
                            uri,
                            suite,
                            lanes,
                            now - since,
                            now - created,
                        ));
                    }
                } else {
                    unplaced_since = None;
                }
            }
        }
        let in_flight =
            orch.turn_end_checks_in_flight(job_id) || orch.write_checks_in_flight(job_id);
        let interval = if in_flight || verdictless_since.is_some() {
            IN_FLIGHT_POLL
        } else {
            QUIET_POLL
        };
        if snapshot.has_open_requested_lanes() {
            tokio::select! {
                _ = tokio::time::sleep(interval) => {}
                _ = request_settlements.changed() => {}
            }
        } else {
            tokio::time::sleep(interval).await;
        }
    }
}

async fn check_requests(
    orch: &Orchestrator,
    db: &LocalDb,
    wait: &Record,
    uri: &str,
    project_id: &str,
    ids: &[String],
) -> Result<String, String> {
    use crate::execution::checks::requests;
    const HEARTBEAT: Duration = Duration::from_secs(60);
    let (wait_id, created) = (wait.id.as_str(), wait.created);
    let request_db = requests::request_db(orch, project_id).await?;
    let project_key = request_db
        .query_opt_text(
            "SELECT key FROM projects WHERE id=?1",
            (project_id.to_string(),),
        )
        .await
        .map_err(|error| error.to_string())?
        .unwrap_or_default();
    loop {
        stand_down_if_settled(db, wait_id).await?;
        // WHY: Subscribing after the read can miss a settlement between the read and the wait.
        let mut settled = requests::subscribe_settlements();
        let mut rows = Vec::new();
        for id in ids {
            if let Some(row) = requests::load_request(&request_db, project_id, id).await? {
                rows.push(row);
            }
        }
        if rows.is_empty() {
            return Err(missing_requests_error(uri, ids));
        }
        if rows.iter().all(|row| !row.is_open()) {
            let mut answers = Vec::new();
            let mut verdict = "passed";
            for row in &rows {
                let answer = requests::request_answer(orch, request_db.clone(), row).await?;
                let passed = matches!(
                    &answer,
                    requests::CheckRequestAnswer::Complete { result }
                        if result.passed && result.no_verdict.is_none() && result.placement_unmet.is_none()
                );
                let failed = matches!(
                    &answer,
                    requests::CheckRequestAnswer::Complete { result }
                        if !result.passed && result.no_verdict.is_none()
                );
                verdict = match (verdict, passed, failed) {
                    ("failed", ..) | (_, _, true) => "failed",
                    ("none", ..) | (_, false, false) => "none",
                    _ => verdict,
                };
                answers.push(serde_json::json!({
                    "uri": row.uri(&project_key),
                    "suite": row.suite,
                    "state": row.state,
                    "answer": requests::verdict_words(&answer),
                }));
            }
            return Ok(serde_json::json!({
                "outcome": "settled",
                "checks": uri,
                "verdict": verdict,
                "requests": answers,
                "elapsedMs": chrono::Utc::now().timestamp_millis() - created,
            })
            .to_string());
        }
        let open: Vec<&requests::CheckRequestRow> =
            rows.iter().filter(|row| row.is_open()).collect();
        let now = chrono::Utc::now().timestamp_millis();
        let mut answered = Vec::new();
        for row in &open {
            if let Some((note, at)) = requests::reuse_note(&request_db, project_id, &row.id).await {
                if at >= created {
                    answered.push(serde_json::json!({
                        "uri": row.uri(&project_key),
                        "suite": row.suite,
                        "state": row.state,
                        "recordedElsewhere": note,
                    }));
                }
            }
        }
        if !answered.is_empty() {
            let mut targets = Vec::new();
            for row in &open {
                let request = row.uri(&project_key);
                crate::orchestrator::wakes::hand_settle_wake_to(orch, &wait.job_id, &request)
                    .await?;
                targets.push(request);
            }
            return Ok(serde_json::json!({
                "outcome": "answered_elsewhere",
                "checks": uri,
                "summary": "A verdict for this suite was recorded elsewhere while you waited; it is not this request's own answer, for the reason each request names. Decide whether it answers you.",
                "requests": answered,
                "next": not_placed_next(&targets),
                "elapsedMs": now - created,
            })
            .to_string());
        }
        let mut patience = HEARTBEAT;
        if let Some(due) = unplaced_deadline(&open, created) {
            if now >= due {
                for row in &open {
                    crate::orchestrator::wakes::hand_settle_wake_to(
                        orch,
                        &wait.job_id,
                        &row.uri(&project_key),
                    )
                    .await?;
                }
                return Ok(not_placed_requests_result(
                    uri,
                    &project_key,
                    &open,
                    created,
                    now,
                ));
            }
            patience = patience.min(Duration::from_millis((due - now) as u64));
        }
        let _ = tokio::time::timeout(patience, settled.changed()).await;
    }
}

fn missing_requests_error(uri: &str, ids: &[String]) -> String {
    format!(
        "None of the check requests this wait on {uri} was armed on exist any more ({}), so no verdict can arrive and nothing passed. Read {uri} for what is open now.",
        ids.join(", ")
    )
}

use crate::execution::checks::requests::NOT_PLACED_BOUND_MS;

fn unplaced_deadline(open: &[&CheckRequestRow], created: i64) -> Option<i64> {
    if open.is_empty() {
        return None;
    }
    open.iter()
        .map(|row| {
            row.unplaced_since_ms()
                .map(|since| since.max(created) + NOT_PLACED_BOUND_MS)
        })
        .collect::<Option<Vec<_>>>()?
        .into_iter()
        .max()
}

fn not_placed_next(cancel_targets: &[String]) -> String {
    let cancel = cancel_targets
        .iter()
        .map(|uri| {
            format!("write({{changes:[{{target:\"{uri}\",mode:\"patch\",payload:{{action:\"cancel\"}}}}]}})")
        })
        .collect::<Vec<_>>();
    let mut next = "Nothing was cancelled and this is not a failure: the work is still queued, and its verdict reaches you as a wake when it settles, so you may end your turn. To keep waiting, run the same waitFor again; it answers again with fresh reasons if nothing has taken the work after another bound.".to_string();
    if !cancel.is_empty() {
        next.push_str(&format!(
            " To withdraw it instead: {}.",
            cancel.join(" or ")
        ));
    }
    next
}

fn not_placed_requests_result(
    uri: &str,
    project_key: &str,
    open: &[&CheckRequestRow],
    created: i64,
    now: i64,
) -> String {
    use cairn_core_base::duration::human_duration;
    let mut unplaced = Vec::new();
    let mut targets = Vec::new();
    for row in open {
        let entry = crate::execution::checks::requests::Unplaced::of(row, project_key, now);
        unplaced.push(entry.json());
        targets.push(entry.uri().to_string());
    }
    serde_json::json!({
        "outcome": "not_placed",
        "checks": uri,
        "summary": format!(
            "No machine has taken {} in the last {}; {} still queued.",
            if open.len() == 1 { "this check request".to_string() } else { format!("these {} check requests", open.len()) },
            human_duration(NOT_PLACED_BOUND_MS as u64),
            if open.len() == 1 { "it is" } else { "they are" },
        ),
        "unplaced": unplaced,
        "next": not_placed_next(&targets),
        "elapsedMs": now - created,
    })
    .to_string()
}

struct UnplacedLane {
    name: String,
    standing: String,
    reasons: Vec<String>,
    refusals: Option<i64>,
    request: Option<String>,
}

async fn unplaced_lanes(
    orch: &Orchestrator,
    job_id: &str,
    snapshot: &ChecksSnapshot,
    now: i64,
) -> Vec<UnplacedLane> {
    use crate::execution::checks::requests;
    use crate::execution::checks_status::{placement_reason_clauses, LaneProgress};
    use cairn_checks::status::lane::NodeCheckState;
    let db = cairn_core_base::routing::owning_db_for_job(&orch.db, job_id)
        .await
        .ok();
    let mut lanes = Vec::new();
    for status in snapshot.statuses.iter().filter(|status| {
        status.state == NodeCheckState::Pending && !status.submission_ended_without_verdict()
    }) {
        let standing = status.progress.as_ref().map_or_else(
            || "selected; not yet offered to any machine".to_string(),
            |progress| progress.summary(now.max(0) as u64),
        );
        let mut reasons: Vec<String> = match &status.progress {
            Some(LaneProgress::Dispatching {
                diagnostic: Some(diagnostic),
                ..
            }) => placement_reason_clauses(diagnostic)
                .into_iter()
                .map(str::to_string)
                .collect(),
            _ => Vec::new(),
        };
        let mut refusals = None;
        let mut request = None;
        if let (Some(db), Some(fleet_request)) = (&db, &status.request_id) {
            if let Ok(Some(row)) = requests::open_request_for_fleet_request(db, fleet_request).await
            {
                refusals = Some(row.held_count);
                if row.held_by.is_some() {
                    reasons = row.placement_reasons();
                }
                request = db
                    .query_opt_text(
                        "SELECT key FROM projects WHERE id=?1",
                        (row.project_id.clone(),),
                    )
                    .await
                    .ok()
                    .flatten()
                    .map(|key| row.uri(&key));
            }
        }
        lanes.push(UnplacedLane {
            name: status.name.clone(),
            standing,
            reasons,
            refusals,
            request,
        });
    }
    lanes
}

fn not_placed_lanes_result(
    uri: &str,
    suite: Option<&str>,
    lanes: Vec<UnplacedLane>,
    unplaced_ms: i64,
    elapsed_ms: i64,
) -> String {
    use cairn_core_base::duration::human_duration;
    let targets: Vec<String> = lanes
        .iter()
        .filter_map(|lane| lane.request.clone())
        .collect();
    let unplaced: Vec<serde_json::Value> = lanes
        .into_iter()
        .map(|lane| {
            let mut entry = serde_json::json!({
                "lane": lane.name,
                "standing": lane.standing,
                "reasons": lane.reasons,
            });
            if let Some(refusals) = lane.refusals {
                entry["refusals"] = serde_json::json!(refusals);
            }
            if let Some(request) = lane.request {
                entry["request"] = serde_json::json!(request);
            }
            entry
        })
        .collect();
    let mut value = serde_json::json!({
        "outcome": "not_placed",
        "checks": uri,
        "summary": format!(
            "No machine has taken the remaining lanes in the last {}; nothing else holds them, and they are still queued.",
            human_duration(unplaced_ms.max(0) as u64)
        ),
        "unplaced": unplaced,
        "next": not_placed_next(&targets),
        "elapsedMs": elapsed_ms,
    });
    if let Some(suite) = suite {
        value["suite"] = serde_json::json!(suite);
    }
    value.to_string()
}

pub async fn unrequested_checks(
    db: &LocalDb,
    job_id: &str,
    head: &str,
    suites: &[String],
) -> Result<Vec<String>, String> {
    let requested = db
        .query_all(
            "SELECT DISTINCT suite FROM check_requests
          WHERE commit_sha=?1 AND (subject_job_id=?2 OR requester_job_id=?2)",
            (head.to_string(), job_id.to_string()),
            |row| row.text(0),
        )
        .await
        .map_err(|error| error.to_string())?;
    Ok(suites
        .iter()
        .filter(|suite| !requested.contains(suite))
        .cloned()
        .collect())
}

const PARKED_ON_WAITER: &str = "This node is parked on the sub-agent task you belong to, so it cannot commit until that task returns; these are its lanes as they stand.";

fn noting_parked_on_waiter(
    parked_on_waiter: bool,
    answer: Result<String, String>,
) -> Result<String, String> {
    let answer = answer?;
    if !parked_on_waiter {
        return Ok(answer);
    }
    Ok(match serde_json::from_str::<serde_json::Value>(&answer) {
        Ok(serde_json::Value::Object(mut fields)) => {
            fields.insert("targetTurn".into(), PARKED_ON_WAITER.into());
            serde_json::Value::Object(fields).to_string()
        }
        _ => format!("{answer}\n\n{PARKED_ON_WAITER}"),
    })
}

async fn settled_node_result(
    orch: &Orchestrator,
    job_id: &str,
    uri: &str,
    suite: Option<&str>,
    snapshot: &ChecksSnapshot,
    elapsed_ms: i64,
) -> Result<String, String> {
    let answer = settled_result(uri, suite, snapshot, elapsed_ms);
    let Settlement::Settled { verdictless } = &snapshot.settlement else {
        return Ok(answer);
    };
    if verdictless.is_empty() || snapshot.retired.is_some() {
        return Ok(answer);
    }
    let missing = async {
        let db = cairn_core_base::routing::owning_db_for_job(&orch.db, job_id)
            .await
            .ok()?;
        let coords = crate::execution::checks_turn_end::resolve_job_coords(&db, job_id)
            .await
            .ok()??;
        let store = cairn_core_base::jj::project_store_dir(
            &orch.config_dir,
            std::path::Path::new(&coords.repository_path),
        );
        let head = cairn_vcs::resolve_coordinate(&store, &coords.branch)
            .await
            .ok()?;
        let missing = unrequested_checks(&db, job_id, &head, verdictless)
            .await
            .ok()?;
        Some((head, missing))
    }
    .await;
    let Some((head, missing)) = missing.filter(|(_, suites)| !suites.is_empty()) else {
        return Ok(answer);
    };
    let mut value: serde_json::Value =
        serde_json::from_str(&answer).map_err(|error| error.to_string())?;
    value["note"] = serde_json::json!(format!(
        "Never requested at this head ({head}): {}. {}",
        missing.join(", "),
        value["note"].as_str().unwrap_or_default()
    ));
    Ok(value.to_string())
}

#[doc(hidden)]
pub fn own_settled_result(
    uri: &str,
    suite: Option<&str>,
    snapshot: &ChecksSnapshot,
    elapsed_ms: i64,
) -> String {
    let answer = settled_result(uri, suite, snapshot, elapsed_ms);
    let verdictless = snapshot.wave_verdictless();
    if verdictless.is_empty() {
        return answer;
    }
    let Ok(serde_json::Value::Object(mut fields)) = serde_json::from_str(&answer) else {
        return answer;
    };
    fields.insert(
        "note".into(),
        format!(
            "No verdict yet for {}: these cover commits this wave did not include; their wave arms when this turn ends.",
            verdictless.join(", ")
        )
        .into(),
    );
    serde_json::Value::Object(fields).to_string()
}

pub fn settled_result(
    uri: &str,
    suite: Option<&str>,
    snapshot: &ChecksSnapshot,
    elapsed_ms: i64,
) -> String {
    let verdictless = match &snapshot.settlement {
        Settlement::Settled { verdictless } => verdictless.clone(),
        Settlement::Moving(_) => Vec::new(),
    };
    let reason = snapshot.terminal_reason.as_deref().unwrap_or(
        "legacy check state has no durable attempt reason; the restart-protection dwell elapsed",
    );
    let states_reason = snapshot.retired.is_none() && !snapshot.wave_verdictless().is_empty();
    let account = snapshot.lane_account(states_reason.then_some(reason));
    let mut value = serde_json::json!({
        "outcome": snapshot.outcome(),
        "checks": uri,
        "verdict": snapshot.verdict(),
        "summary": snapshot.tally(),
        "lanes": account.lines,
        "elapsedMs": elapsed_ms,
    });
    if let Some(suite) = suite {
        value["suite"] = serde_json::json!(suite);
    }
    if let (Some(retired), Some(note)) = (&snapshot.retired, snapshot.retirement_note()) {
        value["retired"] = serde_json::json!({"as": retired.outcome, "head": retired.head});
        value["note"] = serde_json::json!(note);
        if !verdictless.is_empty() {
            value["verdictless"] = serde_json::json!(verdictless);
        }
    } else if !verdictless.is_empty() {
        value["verdictless"] = serde_json::json!(verdictless);
        let which = if account.verdictless_grouped {
            format!("No verdict for this tree for {} lanes", verdictless.len())
        } else {
            format!("No verdict for this tree: {}", verdictless.join(", "))
        };
        let why = if states_reason {
            value["terminalReason"] = serde_json::json!(reason);
            format!("Terminal reason: {reason}.")
        } else {
            "Each lane's line says how it ended.".to_string()
        };
        value["note"] = serde_json::json!(format!(
            "{which}. {why} Read {uri} for the node's own account."
        ));
    }
    value.to_string()
}
async fn terminal(
    orch: &Orchestrator,
    db: &LocalDb,
    owner: &TerminalOwner,
    uri: &str,
    slug: &str,
    on: &TerminalWaitEvent,
    phrase: Option<&str>,
) -> Result<Option<String>, String> {
    let row = lookup_terminal_for_wake(db, owner, slug)
        .await
        .map_err(|e| e.to_string())?;
    let Some(row) = row else {
        return Err(format!(
            "Terminal not found: {uri} no longer exists in the scope this wait was armed against, so the wait can never fire"
        ));
    };
    let (code, tail, reason) = (row.exit_code, row.output_tail, row.exit_reason);
    let exited = row.status == "exited";
    let with_reason = |mut value: serde_json::Value| {
        if let Some(reason) = reason.as_deref() {
            value["exitReason"] = serde_json::json!(reason);
        }
        value.to_string()
    };
    if matches!(on, TerminalWaitEvent::Exit) && exited {
        return Ok(Some(with_reason(
            serde_json::json!({"outcome":"exited","terminal":uri,"exitCode":code,"excerpt":tail}),
        )));
    }
    if matches!(on, TerminalWaitEvent::Output) {
        let live = row
            .session_id
            .as_ref()
            .and_then(|sid| orch.pty_state.sessions.lock().ok()?.get(sid).cloned())
            .and_then(|s| s.lock().ok()?.output_buffer.clone())
            .and_then(|b| {
                let bytes: Vec<u8> = b.lock().ok()?.iter().copied().collect();
                Some(String::from_utf8_lossy(&bytes).to_string())
            })
            .or(tail.clone())
            .unwrap_or_default();
        if let Some(p) = phrase {
            if let Some(ex) =
                cairn_core_base::services::scan_for_phrase("", &live, p).matched_excerpt
            {
                return Ok(Some(serde_json::json!({"outcome":"matched","terminal":uri,"phrase":p,"exitCode":code,"excerpt":ex}).to_string()));
            }
        }
        if exited {
            return Ok(Some(with_reason(
                serde_json::json!({"outcome":"terminal_exited","terminal":uri,"phrase":phrase,"exitCode":code,"excerpt":tail}),
            )));
        }
    }
    Ok(None)
}
