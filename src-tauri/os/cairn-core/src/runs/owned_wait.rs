//! Level-triggered resolvers for owned waits. Startup re-arms the same
//! conditions that the callback path serves inline.

use std::{sync::Arc, time::Duration};

use super::batches::types::TerminalWaitEvent;
use super::durable_suspend::{self, Condition, Record};
use crate::execution::checks::requests::CheckRequestRow;
use crate::execution::checks_settlement::{
    node_checks_settlement_for_waiter, node_checks_settlement_reading, ChecksSnapshot,
    ChecksTarget, Settlement, TurnReading, VERDICTLESS_DWELL_MS,
};
use crate::execution::terminal_recovery_clock;
use crate::execution::terminal_refs::{lookup_terminal_for_wake, TerminalOwner};
use crate::orchestrator::Orchestrator;
use cairn_core_base::storage::{LocalDb, RowExt};

/// The sentence a terminal wait adds when the terminal it waits on is
/// recovering, to its suspension reply and its hold. It is true because
/// settling a recovering terminal as lost resolves every wait on it, `output`
/// as well as `exit`. The transcript's hand-off recognition
/// (`suspensionHandoff.ts`) anchors this exact shape after
/// the suspension marker, so a change here changes that pattern too.
fn recovering_terminal_wait_note(slug: &str, settles_at_unix: i64) -> String {
    format!(
        "Terminal {slug} is recovering; {}, and this wait resolves then at the latest.",
        terminal_recovery_clock::recovery_deadline_clause(settles_at_unix)
    )
}

/// [`recovering_terminal_wait_note`] for a parked condition, when it is a
/// terminal wait whose terminal is recovering now.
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

/// A checks wait whose ref names check requests rather than a node's lanes:
/// one request's URI, or `<node>/checks/requests` for every request that node
/// has open now. `None` when the ref is a node's or task's checks.
pub async fn check_requests_condition(
    orch: &Orchestrator,
    reference: &str,
    home: Option<&str>,
    suite: Option<&str>,
) -> Result<Option<Condition>, String> {
    use crate::execution::checks::requests;
    let reference = reference.trim();
    let expanded = if crate::resource_support::home::is_home_relative_target(reference) {
        let Some(home) = home else {
            return Ok(None);
        };
        match crate::resource_support::home::resolve_home_relative_against(home, reference) {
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
    // `<job>/checks/requests` as the grammar reads it, a thread's through its
    // one delegation; anything else is a lanes ref for the caller to resolve.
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
    // The filing door the refusal points at: this address's parent.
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

/// The sentence that tells an agent whose session runs straight into its next
/// turn (a Codex goal) how to wait on the wave its last turn's end armed.
pub const OWN_CHECKS_NEXT_TURN: &str = "If your session continues straight into a new turn (a Codex goal), the wave that ending this turn armed is now in flight, so wait on it there with `run({commands:[{waitFor:{kind:\"checks\",ref:\"cairn:~/checks\",on:\"settled\"}}]})`.";

/// A node's wait on its own lanes. It is armed only while a wave is in flight:
/// with none, a lane still owed a verdict is waiting for the review wave this
/// turn's END arms, which a wait inside the turn would hold off forever. A
/// node with every verdict in hand is answered at once by the first poll.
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
        || crate::execution::checks_settlement::wave_in_flight(orch, &target.job_id).await?;
    let owed = match &snapshot.settlement {
        Settlement::Settled { verdictless } if snapshot.retired.is_none() => verdictless.clone(),
        _ => Vec::new(),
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

/// The refusal of an own-lanes wait with nothing in flight to wait on.
fn own_checks_unarmed(owed: &[String]) -> String {
    format!(
        "Nothing is armed on your own check lanes yet: {} hold no verdict for this head, and their review wave arms when this turn ends, so a wait inside this turn would never fire. Nothing was armed. To hear the verdicts, end your turn on a wake: `write({{changes:[{{target:\"cairn:~/wakes\",mode:\"append\",payload:{{subscribe:{{kind:\"checks\"}}}}}}]}})`. {OWN_CHECKS_NEXT_TURN}",
        owed.join(", ")
    )
}

/// The key of the project job `job_id` belongs to.
pub async fn job_project_key(db: &LocalDb, job_id: &str) -> Result<Option<String>, String> {
    db.query_opt_text(
        "SELECT p.key FROM jobs j JOIN projects p ON p.id = j.project_id WHERE j.id = ?1",
        (job_id.to_string(),),
    )
    .await
    .map_err(|error| error.to_string())
}

/// The batch a `waitFor {kind:"batch"}` names, resolved once when it arms: a
/// node's or task's `batches/{n}` (or a legacy request-id segment), or the
/// project request address a service home's handle uses. Any batch in the
/// caller's own project (`caller_project`) may be waited on, since the wait
/// only reads it; the address's project and the batch owner's project must
/// both be the caller's, because the answer carries the batch's output. A
/// batch that cannot be found is refused now rather than parking a turn on it.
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

/// What a batch handle names once resolved.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ResolvedBatch {
    /// The handle, expanded against the caller's home.
    pub uri: String,
    pub request_id: String,
    pub job_id: String,
    pub project: String,
}

/// Who is resolving a handle, which its refusals name.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum BatchHandleUse {
    /// `waitFor {kind:"batch"}`.
    Wait,
    /// `run({from})`.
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

/// The batch a handle names: a node's or task's `batches/{n}` (or a legacy
/// request-id segment), or the project request address a service home's
/// handle uses. Any batch in the caller's own project (`caller_project`)
/// resolves, the same reach `read` gives a batch page: the address's project
/// and the batch owner's project must both be the caller's. A batch that
/// cannot be found is refused.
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
    let expanded = if crate::resource_support::home::is_home_relative_target(reference) {
        let home = home.ok_or_else(|| {
            format!("`{reference}` is relative to a home this call has none of; name the batch by its full address")
        })?;
        crate::resource_support::home::resolve_home_relative_against(home, reference)
            .ok_or_else(|| format!("`{reference}` does not resolve against `{home}`"))?
    } else {
        reference.to_string()
    };
    let canonical = expanded.trim_end_matches('/').to_string();
    let not_a_batch = || {
        format!(
            "`{reference}` is not a run batch. {takes} takes the handle a call answered with, such as `cairn:~/batches/3`, another node's `.../batches/<n>`, or a project request address `cairn://p/<project>/requests/<id>`."
        )
    };
    let resolved = cairn_uri::parse_uri(&canonical)
        .and_then(|resource| cairn_uri::delegate_thread_descendant(resource).ok())
        .ok_or_else(not_a_batch)?;
    let (project, owner, segment) = match resolved {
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
            let request_id = resolve(&db, Numbered::RunBatch, Some(&job_id), &segment)
                .await?
                .map_or_else(|| segment.clone(), |resolved| resolved.id);
            (request_id, Some(job_id))
        }
        None => (segment.clone(), None),
    };
    let mut owning_job = batch_owner(&db, &request_id)
        .await?
        .filter(|job| scope_job.as_ref().is_none_or(|scope| scope == job));
    // A request id is unique across projects, so a request address under the
    // caller's project could still name another project's batch.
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
    Ok(ResolvedBatch {
        uri: canonical,
        request_id,
        job_id,
        project,
    })
}

/// The job that owns batch `request_id`: from its ledger row, or for a batch
/// received before the ledger, its detached row.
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

/// `answer` carrying `note`: a `note` field on a JSON answer, a trailing
/// `Note:` line on any other.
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

/// The most in-flight things a timer's note names.
const HINTED_AT_MOST: usize = 3;

/// What an elapsed timer is told about work its job had in flight that an event
/// wait would have woken it for: detached batches and check requests unsettled
/// when the timer started that are still unsettled or settled while it ran,
/// each with the exact `waitFor` for it. Never a refusal or an
/// adjustment: the timer ran exactly as asked. Derived from durable rows when
/// the timer fires, so every path that resolves it (inline, suspended, kept
/// past its turn's end, re-armed after a restart) carries the same note. Each
/// lookup is one indexed read, and a failed one is passed over.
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

/// Await one waitFor condition. Level-triggered by design, so a host restart can
/// simply re-arm it -- which is exactly what startup reconciliation does.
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
            job_id,
            project,
        } => batch(&orch, &db, &r, uri, request_id, job_id, project).await,
        // A run batch has no pollable condition: its trigger is the awaited
        // executor result, which only the suspending host holds.
        Condition::RunBatch { .. }
        | Condition::McpContinuation { .. }
        | Condition::OperatorRequest { .. }
        | Condition::ArtifactGate { .. } => {
            Err("this durable suspension has no waitFor condition to await".into())
        }
    }
}

/// What a polling trigger returns once its row was settled by someone else.
/// Nothing reads it: the resolver it hands this to finds the row already
/// claimed and does nothing.
const SETTLED_ELSEWHERE: &str = "this wait was settled by another resolver";

/// End a polling trigger whose row is no longer pending (see
/// [`durable_suspend::still_pending`]), instead of polling a resolved row until
/// its condition happens to hit.
async fn stand_down_if_settled(db: &LocalDb, wait_id: &str) -> Result<(), String> {
    if durable_suspend::still_pending(db, wait_id).await {
        Ok(())
    } else {
        Err(SETTLED_ELSEWHERE.into())
    }
}

/// Wait for a run batch to settle, woken by each batch settlement rather than
/// a poll. Level-triggered on the batch's rows, so the first pass answers a
/// batch that already settled before any durable row exists, and a restart
/// re-arms it from the same request id. The heartbeat notices a settle made
/// by another process, a call that ended without settling a detached row, and
/// a wait settled by someone else.
async fn batch(
    orch: &Orchestrator,
    db: &LocalDb,
    wait: &Record,
    uri: &str,
    request_id: &str,
    job_id: &str,
    project: &str,
) -> Result<String, String> {
    use super::batches::detached;
    const HEARTBEAT: Duration = Duration::from_secs(30);
    let batch_db = orch.db.for_project(project).await;
    loop {
        stand_down_if_settled(db, &wait.id).await?;
        // Subscribed before reading, so a settlement between the read and the
        // wait still wakes it.
        let mut settled = detached::subscribe_settlements();
        if let Some(answer) = batch_outcome(orch, &batch_db, uri, request_id).await? {
            // The waiter's own batch also queued a notice for its job when it
            // settled. This answer carries the same result, so the notice is
            // marked delivered rather than arriving a second time. Another
            // job's notice (a sub-agent's) is that job's to read.
            if wait.job_id == job_id {
                let notice = crate::orchestrator::wakes::run_batch_notice_id(request_id);
                if let Err(error) =
                    crate::messages::side_channel::stamp_delivered_by_id_async(&batch_db, &notice)
                        .await
                {
                    log::warn!("batch wait {}: {error}", wait.id);
                }
            }
            return Ok(answer);
        }
        let _ = tokio::time::timeout(HEARTBEAT, settled.changed()).await;
    }
}

/// How long a ledger row may name no ending, no live task and no parked call
/// before a batch wait reads it as unable to report. Covers the moment between
/// a call recording its request and registering its task.
const BATCH_UNHELD_GRACE_MS: i64 = 2 * 60 * 1000;

/// The answer to a batch wait once its batch has settled, or `None` while it
/// is still in flight.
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
    // No detached row: the batch is still with the call that made it, or that
    // call carried its result itself.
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
    // `detached` with no detached row is the moment its row is being written,
    // and the next pass reads it; past the grace with nothing holding it, the
    // row never landed and nothing will report it.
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

/// A batch nothing holds and nothing recorded an outcome for, once
/// [`BATCH_UNHELD_GRACE_MS`] has passed since its request: lost.
fn unheld_batch_lost(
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

/// A settled or lost batch's answer: one line naming how it ended, then the
/// output its row stores, exactly as its notice's handle shows it.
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

/// Poll a node's check lanes until they stop moving.
///
/// Two poll rates rather than one, because the snapshot's cost is not uniform. A
/// wave in flight publishes an immutable sealed-tree snapshot that the status
/// read reuses; with no wave, the same read re-resolves tree hashes and the
/// cumulative diff through jj, which under repository load is orders of
/// magnitude more expensive. A node still working can be waited on for a long
/// time, and hammering its repository to learn that it is still working is the
/// wrong trade.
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
    /// How long the target may stay unreadable before the wait gives up on it.
    ///
    /// A momentarily unreadable repository says nothing about the lanes, so a
    /// snapshot error is a transient. A node that has been ARCHIVED or deleted
    /// out from under an armed wait produces the same error forever, though, and
    /// tolerating it forever is the one thing this condition must not do.
    const UNAVAILABLE_GRACE_MS: i64 = 10 * 60 * 1000;

    // When the verdictless reading first appeared. `None` whenever the node is
    // moving or settled on real verdicts, so the dwell restarts from scratch
    // every time the reading is contradicted.
    let mut verdictless_since: Option<i64> = None;
    let mut unavailable_since: Option<i64> = None;
    // When this wait first read its lanes as held open by placement alone.
    // `None` whenever a lane runs, the node works, or the lanes settle, so the
    // bound counts only an unbroken stretch with nothing running.
    let mut unplaced_since: Option<i64> = None;
    crate::orchestrator::wakes::take_settle_wake_back(orch, &wait.job_id, uri).await;
    loop {
        stand_down_if_settled(db, wait_id).await?;
        // A node's own wait reads its own turn as idle; anyone else's reads
        // it live unless it is parked on the waiter's own task chain.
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
            // Armed against a target that resolved, so a read that fails now is
            // a transient (a busy repository, a replica reopening) -- until it
            // has been failing long enough to be the target's permanent state.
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
            // A retired node's lanes are final the moment they stop: its branch
            // is gone, so no wave can arm for them, and the restart-protection
            // dwell guards a window that can no longer open.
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
            // An own wait was armed on a wave in flight, and nothing but this
            // turn's end arms the next one, so there is no restart window to
            // dwell through: the lanes still owed cover later commits.
            Settlement::Settled { verdictless } if own => {
                return Ok(own_settled_result(
                    uri,
                    suite,
                    &snapshot,
                    verdictless,
                    now - created,
                ));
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
        // A dwell in progress polls at the fast rate regardless: it is a claim
        // about a specific instant, and confirming it slowly would stretch the
        // window it exists to close.
        let interval = if in_flight || verdictless_since.is_some() {
            IN_FLIGHT_POLL
        } else {
            QUIET_POLL
        };
        tokio::time::sleep(interval).await;
    }
}

/// Wait for check requests to settle, woken by each settlement rather than a
/// poll. Level-triggered on the rows, so a restart re-arms it from the same
/// ids; the slow heartbeat only notices a wait settled by someone else.
///
/// The settle wake filing (or an earlier `not_placed` answer) left the waiter
/// stays armed while this waits: the settlement itself withdraws it when it
/// finds this wait pending, so the agent is told once, and a wait abandoned
/// first still leaves the outcome a way to arrive.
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
        // Subscribed before reading, so a settlement between the read and the
        // wait still wakes it.
        let mut settled = requests::subscribe_settlements();
        let mut rows = Vec::new();
        for id in ids {
            if let Some(row) = requests::load_request(&request_db, project_id, id).await? {
                rows.push(row);
            }
        }
        // Every row gone (a deleted project, a pruned request): nothing can
        // answer the wait, and an empty set must not read as all passed.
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

/// The answer of a check-requests wait none of whose requests exist any more.
fn missing_requests_error(uri: &str, ids: &[String]) -> String {
    format!(
        "None of the check requests this wait on {uri} was armed on exist any more ({}), so no verdict can arrive and nothing passed. Read {uri} for what is open now.",
        ids.join(", ")
    )
}

// How long a checks wait stays parked on work no machine has taken before it
// resumes its agent with why (`outcome: "not_placed"`): the requests' one
// bound, the same one that notifies a filer who ended its turn. Counted per
// wait, and only over time with no lane running, so a suite that runs for
// hours is never cut short and an agent that waits again is told again after
// the same bound. Nothing about the work changes when it fires: the check
// stays queued.
use crate::execution::checks::requests::NOT_PLACED_BOUND_MS;

/// When every open request a wait depends on will have gone
/// [`NOT_PLACED_BOUND_MS`] without a machine during this wait, or `None`
/// while any of them is placed. A request queued long before the wait armed
/// still gets the whole bound, so waiting again is never answered at once.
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

/// The `not_placed` answer of a wait on check requests: each request still
/// without a machine, how long it has queued, how often it was refused, and
/// why, in the words of its own record.
fn not_placed_requests_result(
    uri: &str,
    project_key: &str,
    open: &[&CheckRequestRow],
    created: i64,
    now: i64,
) -> String {
    use crate::execution::checks_status::human_duration;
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

/// One lane a node's checks wait is held on that no machine has taken.
struct UnplacedLane {
    name: String,
    standing: String,
    reasons: Vec<String>,
    refusals: Option<i64>,
    request: Option<String>,
}

/// The watched lanes still owed, each with where its placement stands: the
/// lane's own placement account, and its refusal count when a check request
/// carries the lane (write lanes do; turn-end review lanes have no row).
async fn unplaced_lanes(
    orch: &Orchestrator,
    job_id: &str,
    snapshot: &ChecksSnapshot,
    now: i64,
) -> Vec<UnplacedLane> {
    use crate::execution::checks::requests;
    use crate::execution::checks_status::{placement_reason_clauses, LaneProgress, NodeCheckState};
    let db = cairn_core_base::routing::owning_db_for_job(&orch.db, job_id)
        .await
        .ok();
    let mut lanes = Vec::new();
    for status in snapshot
        .statuses
        .iter()
        .filter(|status| status.state == NodeCheckState::Pending)
    {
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

/// The `not_placed` answer of a wait on a node's lanes.
fn not_placed_lanes_result(
    uri: &str,
    suite: Option<&str>,
    lanes: Vec<UnplacedLane>,
    unplaced_ms: i64,
    elapsed_ms: i64,
) -> String {
    use crate::execution::checks_status::human_duration;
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

/// Request absence is durable, head-scoped evidence, not an inference from a
/// review wave's in-memory request ids (which do not include write requests).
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

/// Why an answer about a node parked on the waiter's task chain came while
/// that node's turn is unfinished.
const PARKED_ON_WAITER: &str = "This node is parked on the sub-agent task you belong to, so it cannot commit until that task returns; these are its lanes as they stand.";

/// `answer` with [`PARKED_ON_WAITER`] as its `targetTurn` when the snapshot
/// it came from read the node's turn as parked on the waiter.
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
    // If the coordinate or history is unreadable, keep the neutral account.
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

/// An own wait's settled answer when its wave left lanes without a verdict:
/// they cover commits that wave did not include.
fn own_settled_result(
    uri: &str,
    suite: Option<&str>,
    snapshot: &ChecksSnapshot,
    verdictless: &[String],
    elapsed_ms: i64,
) -> String {
    let answer = settled_result(uri, suite, snapshot, elapsed_ms);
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

/// The settled answer, shaped so an orchestrator can branch on one field and
/// still read what happened without a follow-up call.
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
    // The note below states the terminal reason for a live node's verdictless
    // lanes, so a rolled-up lane line that carries it leaves it to the note.
    let reason = snapshot.terminal_reason.as_deref().unwrap_or(
        "legacy check state has no durable attempt reason; the restart-protection dwell elapsed",
    );
    let states_reason = snapshot.retired.is_none() && !verdictless.is_empty();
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
    } else if states_reason {
        value["verdictless"] = serde_json::json!(verdictless);
        value["terminalReason"] = serde_json::json!(reason);
        // `lanes` already names them on one line; `verdictless` lists them.
        let which = if account.verdictless_grouped {
            format!("No verdict for this tree for {} lanes", verdictless.len())
        } else {
            format!("No verdict for this tree: {}", verdictless.join(", "))
        };
        value["note"] = serde_json::json!(format!(
            "{which}. Terminal reason: {reason}. Read {uri} for the node's own account."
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
    // A terminal Cairn settled after proving its process gone says why, so the
    // waiting agent learns the command did not finish rather than reading a
    // missing exit code as one.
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

#[cfg(test)]
mod tests {
    use super::settled_result;

    /// A batch whose ledger says it detached but whose detached row never
    /// landed is lost once nothing holds it past the grace, like one whose
    /// call recorded no ending; until then the row may still be on its way.
    #[test]
    fn an_unheld_batch_with_no_record_is_lost_only_past_the_grace() {
        use super::{unheld_batch_lost, BATCH_UNHELD_GRACE_MS};
        let uri = "cairn://p/cairn/1/1/builder/batches/3";
        let why = "its call detached it but no detached record exists";
        let now = 10 * BATCH_UNHELD_GRACE_MS;
        let old = Some(now - BATCH_UNHELD_GRACE_MS);
        assert_eq!(unheld_batch_lost(uri, why, true, old, now), None);
        assert_eq!(unheld_batch_lost(uri, why, false, Some(now - 1), now), None);
        assert_eq!(unheld_batch_lost(uri, why, false, None, now), None);
        let lost = unheld_batch_lost(uri, why, false, old, now).unwrap();
        assert!(lost.starts_with(&format!("Batch {uri} lost")), "{lost}");
        assert!(lost.contains(why), "{lost}");
    }

    /// A wait on check requests that no longer exist names them and errors;
    /// an empty set must never read as every request passed.
    #[tokio::test]
    async fn a_wait_on_vanished_check_requests_errors_rather_than_passing() {
        use crate::runs::durable_suspend::{testing::durable_env, Condition, Record};
        let (orch, base, _) = durable_env().await;
        let record = Record {
            condition: Condition::CheckRequests {
                uri: "cairn://p/prj/1/1/builder/checks/requests".into(),
                project_id: "p".into(),
                ids: vec!["gone-1".into(), "gone-2".into()],
            },
            deadline: None,
            ..base
        };
        crate::runs::durable_suspend::park_for_test(&orch.db.local, &record)
            .await
            .unwrap();
        let answer = tokio::time::timeout(
            std::time::Duration::from_secs(5),
            super::trigger(orch.clone(), orch.db.local.clone(), record),
        )
        .await
        .expect("the first pass answers");
        let error = answer.expect_err("no request is not a pass");
        assert!(error.contains("gone-1, gone-2"), "{error}");
    }

    /// An own-lanes wait with nothing in flight names the wake to end the turn
    /// on and how a session that runs straight into its next turn waits there.
    #[test]
    fn an_unarmed_own_checks_wait_names_the_wake_and_the_next_turn() {
        let refusal = super::own_checks_unarmed(&["rust-tests".into(), "lint".into()]);
        assert!(
            refusal.contains("rust-tests, lint hold no verdict"),
            "{refusal}"
        );
        assert!(
            refusal.contains("payload:{subscribe:{kind:\"checks\"}}"),
            "{refusal}"
        );
        assert!(refusal.ends_with(super::OWN_CHECKS_NEXT_TURN), "{refusal}");
    }

    /// The resume is the whole agent-visible surface of a settled wait, so it
    /// has to carry the branchable answer AND enough of the lanes that reading
    /// the resource is a choice rather than a second required call.
    #[test]
    fn a_settled_resume_carries_the_verdict_the_lanes_and_the_gaps() {
        use crate::execution::checks_settlement::{classify, ChecksSnapshot};
        use crate::execution::checks_status::{NodeCheckState, NodeCheckStatus};
        use crate::messages::delivery::HeadTurn;

        let lane = |name: &str, state: NodeCheckState| NodeCheckStatus {
            observation_id: None,
            citation: None,
            job_id: "job".to_string(),
            request_id: None,
            name: name.to_string(),
            state,
            policy: "advisory".to_string(),
            when: "review".to_string(),
            cached: None,
            duration_ms: None,
            ran_at: None,
            passed: None,
            failed: None,
            skipped: None,
            deferred: None,
            parser: None,
            complete: None,
            selection: None,
            suite_failures: None,
            failure_names: Vec::new(),
            output_tail: None,
            failure_kind: None,
            suppressed_after: None,
            executor: None,
            verified_on: None,
            notice: None,
            lint_findings: None,
            declared_unverified: None,
            progress: None,
            base_attribution: None,
            evidence: None,
            plan_audit_note: None,
        };
        let statuses = vec![
            lane("rust-lint", NodeCheckState::Pending),
            lane("rust-tests", NodeCheckState::Passed),
        ];
        let snapshot = ChecksSnapshot {
            settlement: classify(&statuses, HeadTurn::Idle, false),
            statuses,
            terminal_reason: Some("issue merged before submission".to_string()),
            wave_state: None,
            retired: None,
            platform_gaps: Vec::new(),
        };
        let uri = "cairn://p/cairn/3427/1/builder/checks";
        let value: serde_json::Value =
            serde_json::from_str(&settled_result(uri, None, &snapshot, 1234)).unwrap();

        assert_eq!(value["outcome"], "settled");
        assert_eq!(value["checks"], uri);
        assert_eq!(value["verdict"], "incomplete");
        assert_eq!(value["elapsedMs"], 1234);
        assert_eq!(value["verdictless"][0], "rust-lint");
        let note = value["note"].as_str().unwrap();
        assert!(
            note.contains("No verdict for this tree: rust-lint."),
            "{note}"
        );
        assert!(!note.contains("stopped"), "{note}");
        assert_eq!(value["terminalReason"], "issue merged before submission");
        let lanes = value["lanes"].as_array().unwrap();
        assert_eq!(lanes.len(), 2);

        // A clean settle says nothing about gaps it does not have -- an empty
        // `verdictless` key would still read as a caveat worth chasing.
        let statuses = vec![lane("rust-tests", NodeCheckState::Passed)];
        let clean = ChecksSnapshot {
            settlement: classify(&statuses, HeadTurn::Idle, false),
            statuses,
            terminal_reason: None,
            wave_state: None,
            retired: None,
            platform_gaps: Vec::new(),
        };
        let value: serde_json::Value =
            serde_json::from_str(&settled_result(uri, Some("rust-tests"), &clean, 5)).unwrap();
        assert_eq!(value["verdict"], "passed");
        assert_eq!(value["suite"], "rust-tests");
        assert!(value.get("verdictless").is_none());
        assert!(value.get("note").is_none());

        // A wave that could not be prepared stops every lane on one reason:
        // `lanes` names them on one line, the note states the reason once,
        // and `verdictless` stays the machine-readable list.
        let reason = "check preparation of `agent/x` conflicts with base `main`: Cargo.toml";
        let statuses: Vec<_> = ["api", "lint", "rust-tests"]
            .into_iter()
            .map(|name| NodeCheckStatus {
                notice: Some(format!(
                    "Conflicts with base: {reason}. No current verdict."
                )),
                ..lane(name, NodeCheckState::Pending)
            })
            .collect();
        let conflicted = ChecksSnapshot {
            settlement: classify(&statuses, HeadTurn::Idle, false),
            statuses,
            terminal_reason: Some(reason.to_string()),
            wave_state: Some("conflicts_with_base".to_string()),
            retired: None,
            platform_gaps: Vec::new(),
        };
        let rendered = settled_result(uri, None, &conflicted, 5);
        assert_eq!(rendered.matches("Cargo.toml").count(), 2, "{rendered}");
        let value: serde_json::Value = serde_json::from_str(&rendered).unwrap();
        assert_eq!(
            value["lanes"],
            serde_json::json!([
                "- 3 lanes [no verdict recorded at this head]: api, lint, rust-tests"
            ])
        );
        assert_eq!(
            value["verdictless"],
            serde_json::json!(["api", "lint", "rust-tests"])
        );
        assert!(
            value["note"]
                .as_str()
                .unwrap()
                .starts_with("No verdict for this tree for 3 lanes. Terminal reason: check"),
            "{value}"
        );
    }
}
