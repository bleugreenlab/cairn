use super::batches::{adopted, call_batches, detached, PersistedSettlement};
use super::host_wait_successor::emit_successor_turn_events;
use super::{mcp_continuation, owned_wait};
use crate::authorization::handoff::{
    ensure_wait_resolved_successor, yield_turn_for_host, WaitSuccessor,
};
use crate::execution::jobs::ResumeContext;
use crate::execution::terminal_refs as terminal_ref;
#[cfg(any(test, feature = "test-utils"))]
use crate::fleet::CoreFleetExt2 as _;
#[cfg(test)]
use crate::fleet::DispatchFleetExt as _;
#[cfg(test)]
use crate::fleet::SelectionFleetInternal as _;
#[cfg(any(test, feature = "test-utils"))]
use crate::fleet::TestingFleetExt as _;
#[cfg(test)]
use crate::fleet::TestsFleetInternal as _;
use crate::models::{TurnState, TurnYieldReason};
use crate::orchestrator::Orchestrator;
use crate::runs::batches::types::TerminalWaitEvent;
use cairn_core_base::storage::{DbError, DbResult, LocalDb, RowExt};
use cairn_db::turso::params;
use std::{collections::HashSet, sync::Arc, time::Duration};

const COLLISION_POLL_INITIAL: Duration = Duration::from_millis(50);
const COLLISION_POLL_MAX: Duration = Duration::from_secs(2);

#[cfg(not(test))]
const RESOLVE_RETRY_INITIAL: Duration = Duration::from_secs(1);
#[cfg(test)]
const RESOLVE_RETRY_INITIAL: Duration = Duration::from_millis(5);
#[cfg(not(test))]
const RESOLVE_RETRY_MAX: Duration = Duration::from_secs(30);
#[cfg(test)]
const RESOLVE_RETRY_MAX: Duration = Duration::from_millis(40);
const DURABLE_RETRY_ATTEMPTS: u32 = 8;

#[derive(Clone, serde::Serialize, serde::Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
#[allow(clippy::large_enum_variant)]
pub enum Condition {
    Duration,
    Terminal {
        uri: String,
        slug: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        owner: Option<terminal_ref::TerminalOwner>,
        on: TerminalWaitEvent,
        phrase: Option<String>,
    },
    CheckRequests {
        uri: String,
        project_id: String,
        ids: Vec<String>,
    },
    Checks {
        uri: String,
        job_id: String,
        suite: Option<String>,
        #[serde(default, skip_serializing_if = "std::ops::Not::not")]
        own: bool,
    },
    Batch {
        uri: String,
        request_id: String,
        job_id: String,
        project: String,
    },
    McpContinuation {
        state: mcp_continuation::McpContinuationState,
    },
    RunBatch {
        request_id: String,
        commits: bool,
        #[serde(default)]
        label: Option<String>,
        #[serde(default)]
        host: bool,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        identity: Option<String>,
        #[serde(default, skip_serializing_if = "std::ops::Not::not")]
        verdict_only: bool,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        settlement: Option<Box<PersistedSettlement>>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        bound: Option<RunBound>,
    },
    OperatorRequest {
        request_id: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        contribution_id: Option<String>,
        #[serde(default)]
        settled_attempts: Vec<String>,
    },
    ArtifactGate {
        artifact_job_id: String,
        output_name: String,
        version: i64,
        #[serde(default)]
        artifact_uri: String,
    },
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct RunBound {
    pub(crate) at_ms: i64,
    pub(crate) declared: bool,
}

impl RunBound {
    pub fn of_payload(payload: &serde_json::Value, arrived_ms: i64) -> Self {
        use cairn_common::run_contract::{declared_need_of_payload, RUN_BATCH_CEILING_MS};
        let (span_ms, declared) = match declared_need_of_payload(payload) {
            Some(need) => (i64::try_from(need.as_millis()).unwrap_or(i64::MAX), true),
            None => (i64::from(RUN_BATCH_CEILING_MS), false),
        };
        Self {
            at_ms: arrived_ms.saturating_add(span_ms),
            declared,
        }
    }
}

#[derive(Debug, PartialEq)]
pub enum RelinquishOutcome {
    Absent,
    Transferred,
    AlreadyClaimed,
}

pub(crate) const TRANSFERRED_OUTCOME: &str = r#"{"outcome":"transferred_to_inner_wait"}"#;

async fn wait_now(
    c: &cairn_db::storage::TrackedConnection,
    id: &str,
) -> DbResult<Option<(String, String, Option<String>)>> {
    let mut rows = c
        .query(
            "SELECT job_id, state, kind FROM agent_waits WHERE id = ?1",
            params![id],
        )
        .await?;
    match rows.next().await? {
        Some(row) => Ok(row
            .opt_text(0)?
            .map(|job| Ok::<_, cairn_db::storage::DbError>((job, row.text(1)?, row.opt_text(2)?)))
            .transpose()?),
        None => Ok(None),
    }
}

async fn moved_wait(
    c: &cairn_db::storage::TrackedConnection,
    job: &str,
    before: &str,
    after: &str,
    kind: Option<&str>,
) -> DbResult<()> {
    use cairn_db::stored_status::jobs::{add_open_cairn_waits, wait_delta};
    let delta = wait_delta(Some((before, kind)), Some((after, kind)));
    let _ = add_open_cairn_waits(c, job, delta).await?;
    Ok(())
}

async fn moved_if_changed(
    c: &cairn_db::storage::TrackedConnection,
    before: &Option<(String, String, Option<String>)>,
    changed: u64,
    after: &str,
) -> DbResult<()> {
    match before {
        Some((job, state, kind)) if changed > 0 => {
            moved_wait(c, job, state, after, kind.as_deref()).await
        }
        _ => Ok(()),
    }
}

async fn moved_returned(
    c: &cairn_db::storage::TrackedConnection,
    mut rows: cairn_db::storage::TrackedRows,
    before: &str,
    after: &str,
) -> DbResult<u64> {
    let mut moved = Vec::new();
    while let Some(row) = rows.next().await? {
        moved.push((row.text(0)?, row.opt_text(1)?));
    }
    drop(rows);
    for (job, kind) in &moved {
        moved_wait(c, job, before, after, kind.as_deref()).await?;
    }
    Ok(moved.len() as u64)
}

pub async fn relinquish_to_inner_wait(
    conn: &cairn_db::storage::TrackedConnection,
    run_id: &str,
    tool_use_id: &str,
) -> DbResult<RelinquishOutcome> {
    let now = chrono::Utc::now().timestamp_millis();
    let resolution = TRANSFERRED_OUTCOME;
    let rows = conn
        .query(
            "UPDATE agent_waits SET state='resolved',resolution_json=?3,resolved_at=?4 \
             WHERE run_id=?1 AND tool_use_id=?2 AND state='pending' \
             AND successor_turn_id IS NULL AND result_stored_at IS NULL \
             RETURNING job_id, kind",
            params![run_id, tool_use_id, resolution, now],
        )
        .await?;
    let changed = moved_returned(conn, rows, "pending", "resolved").await?;
    if changed > 0 {
        return Ok(RelinquishOutcome::Transferred);
    }

    let mut rows = conn
        .query(
            "SELECT 1 FROM agent_waits WHERE run_id=?1 AND tool_use_id=?2 LIMIT 1",
            params![run_id, tool_use_id],
        )
        .await?;
    if rows.next().await?.is_some() {
        Ok(RelinquishOutcome::AlreadyClaimed)
    } else {
        Ok(RelinquishOutcome::Absent)
    }
}

pub(crate) async fn inherits_batch_permission_transfer(
    conn: &cairn_db::storage::TrackedConnection,
    run_id: &str,
    tool_use_id: &str,
    successor_id: &str,
) -> DbResult<bool> {
    let mut rows = conn
        .query(
            concat!(
                "SELECT 1 FROM agent_waits w JOIN turns t ON t.id = ?3
             JOIN jobs j ON j.id = t.job_id AND j.current_turn_id = t.id
             JOIN permission_requests pr ON pr.run_id = w.run_id AND pr.tool_use_id = w.tool_use_id
             WHERE w.run_id = ?1 AND w.tool_use_id = ?2
               AND w.state = 'resolved' AND w.resolution_json = ?4
               AND w.successor_turn_id IS NULL AND w.result_stored_at IS NULL
               AND t.state = 'pending' AND pr.status = 'allowed' AND ",
                cairn_db::batch_permission_owns_successor_sql!(),
                " LIMIT 1"
            ),
            params![run_id, tool_use_id, successor_id, TRANSFERRED_OUTCOME],
        )
        .await?;
    Ok(rows.next().await?.is_some())
}

pub async fn was_cancelled(db: &LocalDb, id: &str) -> bool {
    wait_row_state(db, id).await.as_deref() == Some("cancelled")
}

pub(crate) async fn still_pending(db: &LocalDb, id: &str) -> bool {
    wait_row_state(db, id)
        .await
        .is_none_or(|state| state == "pending")
}

async fn wait_row_state(db: &LocalDb, id: &str) -> Option<String> {
    db.query_text(
        "SELECT state FROM agent_waits WHERE id=?1",
        (id.to_string(),),
    )
    .await
    .ok()
    .flatten()
}

#[derive(Debug, Default)]
pub(crate) struct ParkedWaits {
    pub(crate) labels: Vec<String>,
    pub(crate) supersedable: bool,
    pub(crate) notes: Vec<String>,
    pub(crate) since: Option<i64>,
    pub(crate) bound: Option<crate::messages::delivery::WaitBound>,
}

async fn active_waits_of_turn(
    conn: &cairn_db::storage::TrackedConnection,
    job_id: &str,
    turn_id: &str,
) -> DbResult<Vec<(Record, String, bool)>> {
    let mut rows = conn
        .query(
            "SELECT id,job_id,run_id,session_id,predecessor_turn_id,tool_use_id,condition_json,deadline_ms,created_at,state,hold FROM agent_waits WHERE job_id=?1 AND predecessor_turn_id=?2 AND state IN ('pending','resolving') ORDER BY created_at, id",
            params![job_id, turn_id],
        )
        .await?;
    let mut found = Vec::new();
    while let Some(row) = rows.next().await? {
        found.push((
            record_from_row(&row)?,
            row.text(9)?,
            row.opt_text(10)?.is_some(),
        ));
    }
    Ok(found)
}

#[derive(Clone)]
enum ParkClaim {
    TimedWaits { result: String },
    Message(crate::messages::delivery::MessageRef),
    GateFeedback(crate::messages::delivery::MessageRef),
    Notice(crate::messages::delivery::NoticeRef),
}

impl ParkClaim {
    fn may_end(&self, condition: &Condition) -> bool {
        match self {
            Self::TimedWaits { .. } => condition.is_wait_for(),
            Self::Message(_) => condition.is_steerable(),
            Self::GateFeedback(_) => matches!(condition, Condition::ArtifactGate { .. }),
            Self::Notice(_) => matches!(condition, Condition::Duration),
        }
    }

    fn result_for(&self, record: &Record, waiting: Option<&str>) -> String {
        match (self, &record.condition) {
            (Self::TimedWaits { result }, _) => result.clone(),
            (Self::Message(message), Condition::RunBatch { request_id, .. }) => {
                detached_by_message_result(message, request_id, waiting)
            }
            (Self::Message(message), _) => superseded_by_message_result(message),
            (Self::GateFeedback(message), condition) => {
                crate::execution::gates::resume_gate::changes_requested_result(condition, message)
            }
            (Self::Notice(notice), _) => superseded_by_notice_result(notice, record),
        }
    }

    fn resume_cause(&self) -> &'static str {
        match self {
            Self::Notice(_) => "system",
            Self::TimedWaits { .. } | Self::Message(_) | Self::GateFeedback(_) => "addressed",
        }
    }

    fn may_end_all(&self, waits: &[(Record, String, bool)]) -> bool {
        only_calls_that(waits, |condition| self.may_end(condition))
    }
}

fn only_calls_that(waits: &[(Record, String, bool)], may_end: impl Fn(&Condition) -> bool) -> bool {
    waits
        .iter()
        .all(|(record, _, held)| may_end(&record.condition) && !held)
        && waits.iter().any(|(_, state, _)| state == "pending")
}

fn steerable_waits_only(waits: &[(Record, String, bool)]) -> bool {
    only_calls_that(waits, Condition::is_steerable)
}

pub(crate) async fn parked_waits_of_turn(
    db: &LocalDb,
    job_id: &str,
    turn_id: &str,
) -> Result<ParkedWaits, String> {
    let (job_id, turn_id) = (job_id.to_string(), turn_id.to_string());
    let waits = db
        .read(|c| {
            let (job_id, turn_id) = (job_id.clone(), turn_id.clone());
            Box::pin(async move { active_waits_of_turn(c, &job_id, &turn_id).await })
        })
        .await
        .map_err(|error| error.to_string())?;
    let mut notes = Vec::new();
    for (record, _, _) in &waits {
        if let Some(note) =
            owned_wait::terminal_wait_recovery_note(db, &record.job_id, &record.condition).await
        {
            notes.push(note);
        }
    }
    let seconds = |ms: i64| ms.div_euclid(1000);
    Ok(ParkedWaits {
        labels: waits
            .iter()
            .map(|(record, _, _)| record.condition.label())
            .collect(),
        supersedable: steerable_waits_only(&waits),
        notes,
        since: waits
            .iter()
            .map(|(record, _, _)| record.created)
            .min()
            .map(seconds),
        bound: waits
            .iter()
            .filter_map(|(record, _, _)| record.recorded_bound_ms())
            .min_by_key(|bound| bound.at)
            .map(|bound| crate::messages::delivery::WaitBound {
                at: seconds(bound.at),
                ..bound
            }),
    })
}

pub fn superseded_by_message_result(message: &crate::messages::delivery::MessageRef) -> String {
    serde_json::json!({
        "outcome": "superseded_by_message",
        "from": message.from,
        "messageId": message.message_id,
    })
    .to_string()
}

pub(crate) fn superseded_by_notice_result(
    notice: &crate::messages::delivery::NoticeRef,
    record: &Record,
) -> String {
    serde_json::json!({
        "outcome": "superseded_by_notice",
        "notice": notice.label,
        "elapsedMs": chrono::Utc::now().timestamp_millis() - record.created,
        "deadlineMs": record.deadline,
    })
    .to_string()
}

const DETACHED_FOR_MESSAGE_OUTCOME: &str = "detached_for_message";

pub const STEERED_WHILE_RUNNING: &str =
    "its call was answered early to deliver a message while the batch ran";

pub const TURN_ENDED_WHILE_RUNNING: &str = "its turn ended while the batch ran";

pub fn detached_by_message_result(
    message: &crate::messages::delivery::MessageRef,
    request_id: &str,
    waiting: Option<&str>,
) -> String {
    let handle = detached::batch_handle(None, None, request_id);
    let stands = match waiting {
        Some(waiting) => format!(
            "Its batch has not started yet: it is {waiting}, and it keeps its place in the queue."
        ),
        None => "Its batch is still running.".to_string(),
    };
    let from = &message.from;
    serde_json::json!({
        "outcome": DETACHED_FOR_MESSAGE_OUTCOME,
        "from": message.from,
        "messageId": message.message_id,
        "batch": handle,
        "note": format!(
            "This call answered early so a message from {from} could reach you. {stands} Its result arrives in this job as a notice when the batch settles, and `{handle}` shows where it stands now. Running it again would start the same work a second time beside this one; if the message means you no longer need it, cancel it at `{handle}`."
        ),
    })
    .to_string()
}

fn unplaced_wait(condition: &Condition) -> Option<String> {
    let Condition::RunBatch { request_id, .. } = condition else {
        return None;
    };
    detached::live_control(request_id)?.unplaced_wait()
}

fn is_detached_for_message(resolution: Option<&str>) -> bool {
    resolution
        .and_then(|json| serde_json::from_str::<serde_json::Value>(json).ok())
        .is_some_and(|value| {
            value.get("outcome").and_then(serde_json::Value::as_str)
                == Some(DETACHED_FOR_MESSAGE_OUTCOME)
        })
}

pub(crate) fn steer_parked_waits(
    orch: &Orchestrator,
    db: &Arc<LocalDb>,
    job_id: &str,
    turn_id: &str,
    message: &crate::messages::delivery::MessageRef,
) -> Result<Option<Vec<String>>, String> {
    steer_with(
        orch,
        db,
        job_id,
        turn_id,
        ParkClaim::Message(message.clone()),
    )
}

pub(crate) fn steer_gate_feedback(
    orch: &Orchestrator,
    db: &Arc<LocalDb>,
    job_id: &str,
    message: &crate::messages::delivery::MessageRef,
) -> Result<Option<(Vec<String>, Record)>, String> {
    let parked = cairn_core_base::storage::run_db_blocking({
        let (db, job_id) = (db.clone(), job_id.to_string());
        move || async move {
            db.read(|c| {
                let job_id = job_id.clone();
                Box::pin(async move { pending_gate_record_conn(c, &job_id).await })
            })
            .await
            .map_err(|error| error.to_string())
        }
    })?;
    let Some(record) = parked else {
        return Ok(None);
    };
    if orch.park_slots.armed(&record.run_id) {
        return Ok(None);
    }
    Ok(steer_with(
        orch,
        db,
        job_id,
        &record.turn_id,
        ParkClaim::GateFeedback(message.clone()),
    )?
    .map(|labels| (labels, record)))
}

pub(crate) fn end_duration_park_for_notice(
    orch: &Orchestrator,
    db: &Arc<LocalDb>,
    job_id: &str,
    turn_id: &str,
    notice: &crate::messages::delivery::NoticeRef,
) -> Result<Option<Vec<String>>, String> {
    steer_with(orch, db, job_id, turn_id, ParkClaim::Notice(notice.clone()))
}

pub(crate) async fn pending_gate_record_conn(
    c: &cairn_db::storage::TrackedConnection,
    job_id: &str,
) -> DbResult<Option<Record>> {
    let mut rows = c
        .query(
            concat!(
                "SELECT w.id,w.job_id,w.run_id,w.session_id,w.predecessor_turn_id,w.tool_use_id,
                        w.condition_json,w.deadline_ms,w.created_at
                   FROM agent_waits w WHERE w.job_id = ?1 AND ",
                cairn_db::pending_artifact_gate_sql!(),
                " LIMIT 1"
            ),
            params![job_id],
        )
        .await?;
    match rows.next().await? {
        Some(row) => Ok(Some(record_from_row(&row)?)),
        None => Ok(None),
    }
}

pub(crate) async fn claim_pending_conn(
    c: &cairn_db::storage::TrackedConnection,
    record: &Record,
    result: &str,
) -> DbResult<bool> {
    let changed = c
        .execute(
            "UPDATE agent_waits SET state='resolving',resolution_json=?2,resolving_at=?3,resume_cause='addressed' WHERE id=?1 AND state='pending'",
            params![record.id.as_str(), result, chrono::Utc::now().timestamp_millis()],
        )
        .await?;
    if changed == 0 {
        return Ok(false);
    }
    moved_wait(
        c,
        &record.job_id,
        "pending",
        "resolving",
        Some(record.condition.kind()),
    )
    .await?;
    Ok(true)
}

fn steer_with(
    orch: &Orchestrator,
    db: &Arc<LocalDb>,
    job_id: &str,
    turn_id: &str,
    claim: ParkClaim,
) -> Result<Option<Vec<String>>, String> {
    let claimed = cairn_core_base::storage::run_db_blocking({
        let (db, job_id, turn_id) = (db.clone(), job_id.to_string(), turn_id.to_string());
        move || async move { claim_parked_waits(&db, &job_id, &turn_id, &claim).await }
    })?;
    let Some(records) = claimed else {
        return Ok(None);
    };
    call_batches::announce(orch, job_id);
    let labels = records
        .iter()
        .map(|(record, _)| record.condition.label())
        .collect();
    match tokio::runtime::Handle::try_current() {
        Ok(runtime) => {
            let (orch, db) = (orch.clone(), db.clone());
            cairn_common::task::spawn_on(&runtime, async move {
                for (record, _) in &records {
                    if let Condition::RunBatch { request_id, .. } = &record.condition {
                        if let Some(control) = detached::live_control(request_id) {
                            control.adopt_converted_row(db.clone()).await;
                            call_batches::announce(&orch, &record.job_id);
                        }
                    }
                }
                for (record, result) in records {
                    drive_resolution(&orch, &db, &record, &result, true).await;
                }
            });
        }
        Err(_) => log::warn!(
            "superseded the waits of turn {turn_id} for job {job_id} with no runtime to resume it on; the stale-resolution sweep resumes it"
        ),
    }
    Ok(Some(labels))
}

async fn claim_parked_waits(
    db: &LocalDb,
    job_id: &str,
    turn_id: &str,
    claim: &ParkClaim,
) -> Result<Option<Vec<(Record, String)>>, String> {
    let (job_id, turn_id, claim) = (job_id.to_string(), turn_id.to_string(), claim.clone());
    db.write(|c| {
        let (job_id, turn_id, claim) = (job_id.clone(), turn_id.clone(), claim.clone());
        Box::pin(async move {
            let waits = active_waits_of_turn(c, &job_id, &turn_id).await?;
            if waits.is_empty() || !claim.may_end_all(&waits) {
                return Ok(None);
            }
            let now = chrono::Utc::now().timestamp_millis();
            let mut claimed = Vec::new();
            for (record, state, _) in waits {
                if state != "pending" {
                    continue;
                }
                let waiting = match claim {
                    ParkClaim::Message(_) => unplaced_wait(&record.condition),
                    ParkClaim::TimedWaits { .. }
                    | ParkClaim::GateFeedback(_)
                    | ParkClaim::Notice(_) => None,
                };
                let result = claim.result_for(&record, waiting.as_deref());
                let changed = c
                    .execute(
                        "UPDATE agent_waits SET state='resolving',resolution_json=?2,resolving_at=?3,resume_cause=?4 WHERE id=?1 AND state='pending'",
                        params![record.id.as_str(), result.as_str(), now, claim.resume_cause()],
                    )
                    .await?;
                if changed == 0 {
                    continue;
                }
                moved_wait(
                    c,
                    &record.job_id,
                    "pending",
                    "resolving",
                    Some(record.condition.kind()),
                )
                .await?;
                detached::insert_converted_as(
                    c,
                    &record.id,
                    &record.job_id,
                    &record.run_id,
                    &record.condition,
                    STEERED_WHILE_RUNNING,
                    now,
                    waiting.as_deref(),
                )
                .await?;
                claimed.push((record, result));
            }
            Ok((!claimed.is_empty()).then_some(claimed))
        })
    })
    .await
    .map_err(|error| error.to_string())
}

pub(crate) struct CyclingTerminal<'a> {
    pub(crate) uri: Option<&'a str>,
    pub(crate) job_id: &'a str,
    pub(crate) slug: &'a str,
}

impl CyclingTerminal<'_> {
    fn is_waited_on_by(&self, waiting_job: &str, condition: &Condition) -> bool {
        let Condition::Terminal {
            uri, slug, owner, ..
        } = condition
        else {
            return false;
        };
        if self.uri.is_some_and(|cycling| cycling == uri) {
            return true;
        }
        slug == self.slug
            && match owner {
                Some(terminal_ref::TerminalOwner::Job { job_id }) => job_id == self.job_id,
                Some(terminal_ref::TerminalOwner::Project { .. }) => false,
                None => waiting_job == self.job_id,
            }
    }
}

pub(crate) async fn supersede_terminal_waits(
    orch: &Orchestrator,
    db: &Arc<LocalDb>,
    job_id: &str,
    terminal: &CyclingTerminal<'_>,
    result: &str,
) -> Result<Vec<String>, String> {
    let waiting = {
        let job_id = job_id.to_string();
        db.query_all(
            "SELECT id,job_id,run_id,session_id,predecessor_turn_id,tool_use_id,condition_json,deadline_ms,created_at FROM agent_waits WHERE job_id=?1 AND state='pending' AND kind='terminal' ORDER BY created_at, id",
            params![job_id],
            record_from_row,
        )
        .await
        .map_err(|error| error.to_string())?
    };
    let mut turns: Vec<String> = Vec::new();
    for record in waiting {
        if terminal.is_waited_on_by(&record.job_id, &record.condition)
            && !turns.contains(&record.turn_id)
        {
            turns.push(record.turn_id);
        }
    }
    let mut labels = Vec::new();
    for turn_id in turns {
        let claim = ParkClaim::TimedWaits {
            result: result.to_string(),
        };
        let Some(records) = claim_parked_waits(db, job_id, &turn_id, &claim).await? else {
            continue;
        };
        call_batches::announce(orch, job_id);
        labels.extend(records.iter().map(|(record, _)| record.condition.label()));
        let (orch, db) = (orch.clone(), db.clone());
        cairn_common::task::spawn(async move {
            for (record, result) in records {
                drive_resolution(&orch, &db, &record, &result, true).await;
            }
        });
    }
    Ok(labels)
}

pub async fn reclaim_from_inner_wait(
    conn: &cairn_db::storage::TrackedConnection,
    run_id: &str,
    tool_use_id: &str,
) -> DbResult<bool> {
    let transferred = TRANSFERRED_OUTCOME;
    let rows = conn
        .query(
            "UPDATE agent_waits SET state='pending',resolution_json=NULL,resolved_at=NULL \
             WHERE run_id=?1 AND tool_use_id=?2 AND state='resolved' AND resolution_json=?3 \
             AND successor_turn_id IS NULL AND result_stored_at IS NULL \
             RETURNING job_id, kind",
            params![run_id, tool_use_id, transferred],
        )
        .await?;
    let changed = moved_returned(conn, rows, "resolved", "pending").await?;
    Ok(changed > 0)
}

pub async fn await_inner_wait_release(db: &LocalDb, record: &Record) {
    let deadline = tokio::time::Instant::now()
        + cairn_common::callback_contract::INLINE_DURABLE_WAIT_BUDGET
        + std::time::Duration::from_secs(5);
    loop {
        let (run_id, tool_use_id, id) = (
            record.run_id.clone(),
            record.tool_use_id.clone(),
            record.id.clone(),
        );
        let held = db
            .read(|conn| {
                let (run_id, tool_use_id, id) = (run_id.clone(), tool_use_id.clone(), id.clone());
                Box::pin(async move {
                    let mut rows = conn
                        .query(
                            "SELECT EXISTS(SELECT 1 FROM agent_waits WHERE id=?1 AND state='resolved' \
                               AND resolution_json='{\"outcome\":\"transferred_to_inner_wait\"}') \
                             AND EXISTS(SELECT 1 FROM permission_requests \
                               WHERE run_id=?2 AND tool_use_id=?3 AND status='pending')",
                            params![id.as_str(), run_id.as_str(), tool_use_id.as_str()],
                        )
                        .await?;
                    Ok(rows.next().await?.map(|row| row.i64(0)).transpose()?.unwrap_or(0) != 0)
                })
            })
            .await
            .unwrap_or(false);
        if !held || tokio::time::Instant::now() >= deadline {
            return;
        }
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
    }
}

pub fn run_batch_holds_branch(commits: bool, host: bool) -> bool {
    commits && !host
}

impl Condition {
    pub fn holds_branch(&self) -> bool {
        match self {
            Condition::RunBatch { commits, host, .. } => run_batch_holds_branch(*commits, *host),
            _ => false,
        }
    }

    pub(crate) fn is_tree_run_batch(&self) -> bool {
        matches!(self, Condition::RunBatch { host: false, .. })
    }

    pub(crate) fn is_steerable(&self) -> bool {
        self.is_wait_for() || matches!(self, Condition::RunBatch { .. })
    }

    pub(crate) fn is_wait_for(&self) -> bool {
        matches!(
            self,
            Condition::Duration
                | Condition::Terminal { .. }
                | Condition::Checks { .. }
                | Condition::CheckRequests { .. }
                | Condition::Batch { .. }
        )
    }

    pub(crate) fn kind(&self) -> &'static str {
        match self {
            Condition::Duration => "duration",
            Condition::Terminal { .. } => "terminal",
            Condition::Checks { .. } => "checks",
            Condition::CheckRequests { .. } => "check_requests",
            Condition::Batch { .. } => "batch",
            Condition::McpContinuation { .. } => "mcp_continuation",
            Condition::RunBatch { .. } => "run_batch",
            Condition::OperatorRequest { .. } => "operator_request",
            Condition::ArtifactGate { .. } => "artifact_gate",
        }
    }

    pub fn label(&self) -> String {
        match self {
            Condition::Duration => "waitFor: duration".to_string(),
            Condition::Terminal { slug, on, .. } => {
                let on = match on {
                    TerminalWaitEvent::Exit => "exit",
                    TerminalWaitEvent::Output => "output",
                };
                format!("waitFor: terminal {slug} {on}")
            }
            Condition::CheckRequests { uri, .. } => format!("waitFor: check requests {uri}"),
            Condition::Batch { uri, .. } => format!("waitFor: batch {uri}"),
            Condition::Checks { suite: None, .. } => "waitFor: checks settled".to_string(),
            Condition::Checks {
                suite: Some(suite), ..
            } => format!("waitFor: checks verdict {suite}"),
            Condition::McpContinuation { state } => format!("MCP: {}/{}", state.server, state.tool),
            Condition::RunBatch {
                label: Some(label), ..
            } => format!("run: {label}"),
            Condition::RunBatch { label: None, .. } => "run batch".to_string(),
            Condition::OperatorRequest { .. } => "write: operator request".to_string(),
            Condition::ArtifactGate {
                output_name,
                version,
                ..
            } => format!("write: {output_name} v{version} awaiting confirmation"),
        }
    }
}

#[derive(Clone)]
pub(crate) struct ConditionColumns {
    pub(crate) json: String,
    pub(crate) kind: &'static str,
    pub(crate) due_at_ms: Option<i64>,
    pub(crate) next_poll_at_ms: Option<i64>,
    pub(crate) pending_prompt_id: Option<String>,
}

impl ConditionColumns {
    pub(crate) fn of(condition: &Condition, deadline_ms: Option<i64>) -> Result<Self, String> {
        let json = serde_json::to_string(condition).map_err(|error| error.to_string())?;
        let schedule = match condition {
            Condition::McpContinuation { state } => mcp_continuation::schedule(state, deadline_ms),
            _ => mcp_continuation::McpSchedule::default(),
        };
        Ok(Self {
            json,
            kind: condition.kind(),
            due_at_ms: schedule.due_at_ms,
            next_poll_at_ms: schedule.next_poll_at_ms,
            pending_prompt_id: schedule.pending_prompt_id,
        })
    }
}

const INSERT_WAIT_SQL: &str = "INSERT INTO agent_waits(id,job_id,run_id,session_id,predecessor_turn_id,tool_use_id,condition_json,deadline_ms,kind,due_at_ms,next_poll_at_ms,pending_prompt_id,state,created_at,hold) VALUES(?1,?2,?3,?4,?5,?6,?7,?8,?9,?10,?11,?12,'pending',?13,?14)";

const STORE_CONDITION_SQL: &str = "UPDATE agent_waits SET condition_json=?2,deadline_ms=?3,kind=?4,due_at_ms=?5,next_poll_at_ms=?6,pending_prompt_id=?7 WHERE id=?1 AND state IN ('pending','resolving')";

pub(crate) async fn store_condition(
    db: &LocalDb,
    wait_id: &str,
    condition: &Condition,
    deadline_ms: Option<i64>,
) -> Result<bool, String> {
    let columns = ConditionColumns::of(condition, deadline_ms)?;
    let wait_id = wait_id.to_owned();
    db.write(|conn| {
        let wait_id = wait_id.clone();
        let columns = columns.clone();
        Box::pin(async move { store_columns_conn(conn, &wait_id, &columns, deadline_ms).await })
    })
    .await
    .map_err(|error| error.to_string())
}

pub(crate) async fn store_columns_conn(
    conn: &cairn_db::storage::TrackedConnection,
    wait_id: &str,
    columns: &ConditionColumns,
    deadline_ms: Option<i64>,
) -> DbResult<bool> {
    let before = wait_now(conn, wait_id).await?;
    let stored = conn
        .execute(
            STORE_CONDITION_SQL,
            params![
                wait_id,
                columns.json.as_str(),
                deadline_ms,
                columns.kind,
                columns.due_at_ms,
                columns.next_poll_at_ms,
                columns.pending_prompt_id.as_deref()
            ],
        )
        .await?
        == 1;
    if let (true, Some((job, state, old_kind))) = (stored, &before) {
        use cairn_db::stored_status::jobs::{add_open_cairn_waits, wait_delta};
        let delta = wait_delta(
            Some((state.as_str(), old_kind.as_deref())),
            Some((state.as_str(), Some(columns.kind))),
        );
        let _ = add_open_cairn_waits(conn, job, delta).await?;
    }
    Ok(stored)
}

#[derive(Clone)]
pub struct Record {
    pub id: String,
    pub job_id: String,
    pub run_id: String,
    pub session_id: String,
    pub turn_id: String,
    pub tool_use_id: String,
    pub condition: Condition,
    pub deadline: Option<i64>,
    pub created: i64,
}

impl Record {
    pub(crate) fn recorded_bound_ms(&self) -> Option<crate::messages::delivery::WaitBound> {
        use crate::messages::delivery::{WaitBound, WaitBoundKind};
        match &self.condition {
            Condition::RunBatch { bound, .. } => bound.map(|bound| WaitBound {
                kind: if bound.declared {
                    WaitBoundKind::Timeout
                } else {
                    WaitBoundKind::Ceiling
                },
                at: bound.at_ms,
            }),
            _ => self.deadline.map(|at| WaitBound {
                kind: WaitBoundKind::Until,
                at,
            }),
        }
    }
}

pub async fn suspending_turn_id(orch: &Orchestrator, db: &LocalDb, run_id: &str) -> Option<String> {
    if let Some(turn_id) = orch.process_state.get_current_turn_id(run_id) {
        return Some(turn_id);
    }
    let run_id = run_id.to_string();
    db.read(|c| {
        let run_id = run_id.clone();
        Box::pin(async move {
            let mut rows = c
                .query(
                    "SELECT predecessor_turn_id FROM agent_waits WHERE run_id=?1 AND state IN ('pending','resolving') ORDER BY created_at DESC LIMIT 1",
                    params![run_id],
                )
                .await?;
            rows.next().await?.map(|row| row.text(0)).transpose()
        })
    })
    .await
    .ok()
    .flatten()
}

pub async fn run_session(db: &LocalDb, id: &str) -> Result<Option<String>, String> {
    let id = id.to_string();
    db.read(|c| {
        let id = id.clone();
        Box::pin(async move {
            let mut r = c
                .query("SELECT session_id FROM runs WHERE id=?1", params![id])
                .await?;
            r.next()
                .await?
                .map(|x| x.opt_text(0))
                .transpose()
                .map(Option::flatten)
        })
    })
    .await
    .map_err(|e| e.to_string())
}

const ABANDONED_OUTCOME: &str = "abandoned";

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum AbandonCause {
    Superseded,
    OperatorCompact,
}

impl AbandonCause {
    const ALL: [AbandonCause; 2] = [AbandonCause::Superseded, AbandonCause::OperatorCompact];

    fn of(resolution: Option<&str>) -> Self {
        let cause = resolution
            .and_then(|json| serde_json::from_str::<serde_json::Value>(json).ok())
            .and_then(|value| {
                value
                    .get("cause")
                    .and_then(serde_json::Value::as_str)
                    .map(str::to_string)
            });
        match cause.as_deref() {
            Some("operator_compact") => Self::OperatorCompact,
            _ => Self::Superseded,
        }
    }
}

fn abandoned_result(cause: AbandonCause) -> String {
    match cause {
        AbandonCause::Superseded => serde_json::json!({
            "outcome":ABANDONED_OUTCOME,
            "error":"This call's turn was replaced before its wait finished, so the wait was abandoned. Reissue it if the work still matters."
        }),
        AbandonCause::OperatorCompact => serde_json::json!({
            "outcome":ABANDONED_OUTCOME,
            "cause":"operator_compact",
            "error":"The operator compacted this session before this wait finished, so the wait was abandoned and the session restarted from its digest. Reissue it if the work still matters."
        }),
    }
    .to_string()
}

const SUSPENSION_UNAVAILABLE: &str =
    "This call could not be suspended, so nothing is waiting on it now. Reissue it if the work still matters.";

pub struct ParkHandoff(tokio::sync::oneshot::Receiver<()>);

impl ParkHandoff {
    pub async fn parked(self) -> bool {
        self.0.await.is_ok()
    }
}

pub async fn suspend(
    orch: &Orchestrator,
    db: &LocalDb,
    record: &Record,
) -> Result<ParkHandoff, String> {
    if record.tool_use_id.trim().is_empty() {
        log::warn!(
            "refusing to suspend run {} on no bound tool call",
            record.run_id
        );
        return Err(SUSPENSION_UNAVAILABLE.to_string());
    }
    let turn_owner = orch
        .process_state
        .capture_turn_owner(&record.run_id, &record.turn_id);
    validate_run_batch_ownership(db, record).await?;
    // WHY: Codex chooses whether to continue when its provider turn ends, so claim the pause before yielding.
    let goal_pause = pause_goal_for_park(orch, record, turn_owner.as_ref())?;
    let established = async {
        supersede_abandoned(orch, db, record).await?;
        insert(db, record).await
    }
    .await;
    let yielded = settle_goal_pause(orch, record, goal_pause, established)?;
    Ok(finish_park(orch, db, record, yielded, turn_owner).await)
}

fn pause_goal_for_park(
    orch: &Orchestrator,
    record: &Record,
    turn_owner: Option<&crate::agent_process::process::ProcessTurnOwner>,
) -> Result<Option<crate::backends::codex::DurableGoalPause>, String> {
    let lock = orch.job_launch_lock(&record.job_id);
    let _guard = lock.lock().unwrap_or_else(|poisoned| poisoned.into_inner());
    if turn_owner.is_none_or(|owner| !orch.process_state.is_turn_owner_current(owner)) {
        return Ok(None);
    }
    crate::backends::stdin::pause_goal_for_durable_wait(
        &orch.process_state,
        &record.run_id,
        crate::agent_process::process::PauseIntent::Stake(
            crate::agent_process::process::GoalPause::Owned(
                crate::agent_process::process::GoalPauseOwner::DurableWait {
                    wait_id: record.id.clone(),
                },
            ),
        ),
    )
}

fn settle_goal_pause<T>(
    orch: &Orchestrator,
    record: &Record,
    goal_pause: Option<crate::backends::codex::DurableGoalPause>,
    established: Result<T, String>,
) -> Result<T, String> {
    match established {
        Ok(yielded) => Ok(yielded),
        Err(error) => {
            if let Err(rollback_error) =
                crate::backends::stdin::restore_goal_after_failed_durable_wait(
                    &orch.process_state,
                    &record.run_id,
                    goal_pause,
                )
            {
                log::error!(
                    "failed to restore native goal after durable suspension failed for run {}: {}",
                    record.run_id,
                    rollback_error
                );
                return Err(format!(
                    "{error}; native goal rollback also failed: {rollback_error}"
                ));
            }
            Err(error)
        }
    }
}

pub async fn hold(orch: &Orchestrator, db: &LocalDb, record: &Record) -> Result<(), String> {
    if record.tool_use_id.trim().is_empty() {
        log::warn!(
            "refusing to hold run {} on no bound tool call",
            record.run_id
        );
        return Err(SUSPENSION_UNAVAILABLE.to_string());
    }
    validate_run_batch_ownership(db, record).await?;
    supersede_abandoned(orch, db, record).await?;
    insert_as(db, record, Establish::Hold).await.map(|_| ())
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum HeldDelivery {
    Delivered,
    TurnYielded,
    Gone,
}

pub const DELIVERED_INLINE_OUTCOME: &str = r#"{"outcome":"delivered_inline"}"#;

pub async fn deliver_held_inline(
    orch: &Orchestrator,
    db: &LocalDb,
    record: &Record,
) -> Result<HeldDelivery, String> {
    let delivery = settle_held_inline(db, record).await?;
    if delivery != HeldDelivery::TurnYielded && record.condition.holds_branch() {
        crate::orchestrator::base_advance::on_branch_hold_released(orch, &record.job_id);
    }
    Ok(delivery)
}

async fn settle_held_inline(db: &LocalDb, record: &Record) -> Result<HeldDelivery, String> {
    let (id, turn_id) = (record.id.clone(), record.turn_id.clone());
    db.write(|c| {
        let (id, turn_id) = (id.clone(), turn_id.clone());
        Box::pin(async move {
            let before = wait_now(c, &id).await?;
            let changed = c
                .execute(
                    "UPDATE agent_waits SET state='resolved',resolution_json=?3,resolved_at=?4 \
                     WHERE id=?1 AND state='pending' AND hold='inline' \
                     AND EXISTS(SELECT 1 FROM turns WHERE id=?2 AND state='running')",
                    params![
                        id.as_str(),
                        turn_id.as_str(),
                        DELIVERED_INLINE_OUTCOME,
                        chrono::Utc::now().timestamp_millis()
                    ],
                )
                .await?;
            moved_if_changed(c, &before, changed, "resolved").await?;
            if changed > 0 {
                return Ok(HeldDelivery::Delivered);
            }
            let mut rows = c
                .query(
                    "SELECT 1 FROM agent_waits WHERE id=?1 AND state='pending' AND hold='inline'",
                    params![id.as_str()],
                )
                .await?;
            Ok(if rows.next().await?.is_some() {
                HeldDelivery::TurnYielded
            } else {
                HeldDelivery::Gone
            })
        })
    })
    .await
    .map_err(|error| error.to_string())
}

pub async fn release_hold_answered_early(
    orch: &Orchestrator,
    db: &LocalDb,
    record: &Record,
) -> Result<bool, String> {
    let id = record.id.clone();
    let released = db
        .write(|c| {
            let id = id.clone();
            Box::pin(async move {
                let before = wait_now(c, &id).await?;
                let changed = c
                    .execute(
                        "UPDATE agent_waits SET state='resolved',resolution_json=?2,resolved_at=?3 \
                         WHERE id=?1 AND state='pending' AND hold='inline'",
                        params![
                            id.as_str(),
                            DELIVERED_INLINE_OUTCOME,
                            chrono::Utc::now().timestamp_millis()
                        ],
                    )
                    .await?;
                moved_if_changed(c, &before, changed, "resolved").await?;
                Ok(changed > 0)
            })
        })
        .await
        .map_err(|error| error.to_string())?;
    if released && record.condition.holds_branch() {
        crate::orchestrator::base_advance::on_branch_hold_released(orch, &record.job_id);
    }
    Ok(released)
}

pub async fn convert_hold_to_park(
    orch: &Orchestrator,
    db: &LocalDb,
    record: &Record,
) -> Result<ParkHandoff, String> {
    let turn_owner = orch
        .process_state
        .capture_turn_owner(&record.run_id, &record.turn_id);
    let goal_pause = pause_goal_for_park(orch, record, turn_owner.as_ref())?;
    let (id, turn_id) = (record.id.clone(), record.turn_id.clone());
    let converted = db
        .write(|c| {
            let (id, turn_id) = (id.clone(), turn_id.clone());
            Box::pin(async move {
                let changed = c
                    .execute(
                        "UPDATE agent_waits SET hold=NULL WHERE id=?1 AND state='pending' AND hold='inline'",
                        params![id.as_str()],
                    )
                    .await?;
                if changed == 0 {
                    return Err(DbError::internal("the held call was already settled"));
                }
                yield_turn_for_host(c, &turn_id, TurnYieldReason::Wait)
                    .await
                    .map_err(|e| DbError::internal(e.to_string()))
            })
        })
        .await
        .map_err(|error| {
            log::warn!(
                "converting held run batch {} to a park failed: {error}",
                record.id
            );
            SUSPENSION_UNAVAILABLE.to_string()
        });
    let yielded = settle_goal_pause(orch, record, goal_pause, converted)?;
    Ok(finish_park(orch, db, record, yielded, turn_owner).await)
}

pub async fn take_over_run_batch(
    orch: &Orchestrator,
    db: &LocalDb,
    batch: &Record,
    condition: Condition,
    deadline: Option<i64>,
) -> Result<Record, String> {
    if !matches!(batch.condition, Condition::RunBatch { .. }) {
        log::warn!(
            "refusing to take over wait {} of run {}: it is not a run batch",
            batch.id,
            batch.run_id
        );
        return Err(SUSPENSION_UNAVAILABLE.to_string());
    }
    let record = Record {
        condition,
        deadline,
        created: chrono::Utc::now().timestamp_millis(),
        ..batch.clone()
    };
    let turn_owner = orch
        .process_state
        .capture_turn_owner(&record.run_id, &record.turn_id);
    let goal_pause = pause_goal_for_park(orch, &record, turn_owner.as_ref())?;
    let converted = convert_run_batch(db, &record).await;
    let (yielded, parks) = settle_goal_pause(orch, &record, goal_pause, converted)?;
    if batch.condition.holds_branch() {
        crate::orchestrator::base_advance::on_branch_hold_released(orch, &batch.job_id);
    }
    if parks {
        let _ = finish_park(orch, db, &record, yielded, turn_owner).await;
    }
    Ok(record)
}

async fn convert_run_batch(db: &LocalDb, r: &Record) -> Result<(bool, bool), String> {
    let run_id = r.run_id.clone();
    let r = r.clone();
    db.write(|c| {
        let r = r.clone();
        Box::pin(async move {
            // WHY: Drop the cursor before writing to the same table.
            let held = {
                let mut rows = c
                    .query(
                        "SELECT hold FROM agent_waits WHERE id=?1 AND run_id=?2 AND tool_use_id=?3 \
                         AND predecessor_turn_id=?4 AND kind='run_batch' AND state='pending'",
                        params![
                            r.id.as_str(),
                            r.run_id.as_str(),
                            r.tool_use_id.as_str(),
                            r.turn_id.as_str()
                        ],
                    )
                    .await?;
                let Some(row) = rows.next().await? else {
                    return Err(DbError::internal(
                        "the row is no longer this batch's pending wait",
                    ));
                };
                row.opt_text(0)?.is_some()
            };
            let columns =
                ConditionColumns::of(&r.condition, r.deadline).map_err(DbError::internal)?;
            store_columns_conn(c, r.id.as_str(), &columns, r.deadline).await?;
            c.execute(
                "UPDATE agent_waits SET hold=NULL,created_at=?2 WHERE id=?1",
                params![r.id.as_str(), r.created],
            )
            .await?;
            if !held {
                return Ok((false, false));
            }
            let yielded = yield_turn_for_host(c, &r.turn_id, TurnYieldReason::Wait)
                .await
                .map_err(|e| DbError::internal(e.to_string()))?;
            Ok((yielded, true))
        })
    })
    .await
    .map_err(|error| {
        log::warn!("converting run batch wait for run {run_id} failed: {error}");
        SUSPENSION_UNAVAILABLE.to_string()
    })
}

async fn finish_park(
    orch: &Orchestrator,
    db: &LocalDb,
    record: &Record,
    yielded: bool,
    turn_owner: Option<crate::agent_process::process::ProcessTurnOwner>,
) -> ParkHandoff {
    if yielded {
        let change = crate::notify::turn_db_change_for_id(db, &record.turn_id, "update").await;
        let _ = orch.services.emitter.emit("db-change", change);
    }
    if let Some(owner) = &turn_owner {
        orch.process_state.yield_for_host_if_owned(owner);
    }
    let (parked_tx, parked_rx) = tokio::sync::oneshot::channel();
    crate::orchestrator::lifecycle::suspend_owned_run_after_handoff_then(
        orch,
        &record.run_id,
        "durable_suspend",
        turn_owner,
        move |parked| async move {
            if parked.is_ok() {
                let _ = parked_tx.send(());
            }
        },
    );
    ParkHandoff(parked_rx)
}

async fn validate_run_batch_ownership(db: &LocalDb, r: &Record) -> Result<(), String> {
    if !matches!(r.condition, Condition::RunBatch { .. }) {
        return Ok(());
    }
    let (run_id, tool_use_id) = (r.run_id.clone(), r.tool_use_id.clone());
    let permission_owns_call = db
        .read(|c| {
            Box::pin(async move {
                let mut rows = c
                    .query(
                        "SELECT 1 FROM permission_requests WHERE run_id=?1 AND tool_use_id=?2 AND status='pending' LIMIT 1",
                        params![run_id, tool_use_id],
                    )
                    .await?;
                Ok(rows.next().await?.is_some())
            })
        })
        .await
        .map_err(|error| {
            log::warn!(
                "durable suspension ownership validation failed for run {}: {}",
                r.run_id,
                error
            );
            SUSPENSION_UNAVAILABLE.to_string()
        })?;
    if permission_owns_call {
        log::warn!(
            "refusing durable suspension for run {} because permission owns tool call {}",
            r.run_id,
            r.tool_use_id
        );
        return Err(SUSPENSION_UNAVAILABLE.to_string());
    }
    Ok(())
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Establish {
    Park,
    Hold,
    SetAside,
}

const SET_ASIDE_HOLD: &str = "set_aside";

pub async fn set_aside(orch: &Orchestrator, db: &LocalDb, record: &Record) -> Result<(), String> {
    if record.tool_use_id.trim().is_empty() {
        log::warn!(
            "refusing to set aside a wait of run {} on no bound tool call",
            record.run_id
        );
        return Err(SET_ASIDE_UNAVAILABLE.to_string());
    }
    supersede_abandoned(orch, db, record)
        .await
        .map_err(|_| SET_ASIDE_UNAVAILABLE.to_string())?;
    #[cfg(any(test, feature = "test-utils"))]
    test_holds::reach("set_aside_insert", &record.tool_use_id).await;
    insert_as(db, record, Establish::SetAside)
        .await
        .map(|_| ())
        .map_err(|_| SET_ASIDE_UNAVAILABLE.to_string())
}

#[cfg(any(test, feature = "test-utils"))]
pub mod test_holds {
    type Barrier = (
        tokio::sync::oneshot::Sender<()>,
        tokio::sync::oneshot::Receiver<()>,
    );
    static BARRIERS: std::sync::LazyLock<
        std::sync::Mutex<std::collections::HashMap<String, Barrier>>,
    > = std::sync::LazyLock::new(Default::default);

    pub fn hold(
        point: &str,
        tool_use_id: &str,
    ) -> (
        tokio::sync::oneshot::Receiver<()>,
        tokio::sync::oneshot::Sender<()>,
    ) {
        let (entered_tx, entered_rx) = tokio::sync::oneshot::channel();
        let (release_tx, release_rx) = tokio::sync::oneshot::channel();
        BARRIERS
            .lock()
            .unwrap()
            .insert(format!("{point}:{tool_use_id}"), (entered_tx, release_rx));
        (entered_rx, release_tx)
    }

    pub async fn reach(point: &str, tool_use_id: &str) {
        let barrier = BARRIERS
            .lock()
            .unwrap()
            .remove(&format!("{point}:{tool_use_id}"));
        if let Some((entered, release)) = barrier {
            let _ = entered.send(());
            let _ = release.await;
        }
    }
}

pub(crate) const SET_ASIDE_UNAVAILABLE: &str = "Your turn ended before this wait answered, and Cairn could not keep it, so nothing is waiting. Issue it again if it still matters.";

pub fn kept_at_turn_end_answer(record: &Record) -> String {
    kept_wait_answer(&record.condition.label(), record.deadline)
}

pub(crate) fn kept_wait_answer(label: &str, deadline_ms: Option<i64>) -> String {
    let when = deadline_ms
        .and_then(chrono::DateTime::from_timestamp_millis)
        .map(|at| {
            format!(
                " at {}",
                at.with_timezone(&chrono::Local).format("%H:%M %:z")
            )
        })
        .unwrap_or_else(|| " when it fires".to_string());
    format!(
        "Your turn ended before this call answered. Cairn kept the wait ({label}) and will resume you with its result{when}, as a notice. Do not issue it again."
    )
}

pub async fn insert(db: &LocalDb, r: &Record) -> Result<bool, String> {
    insert_as(db, r, Establish::Park).await
}

async fn insert_as(db: &LocalDb, r: &Record, establish: Establish) -> Result<bool, String> {
    let run_id = r.run_id.clone();
    let r = r.clone();
    db.write(|c|{let r=r.clone();Box::pin(async move{
        if matches!(r.condition, Condition::RunBatch { .. }) {
            let mut rows = c.query(
                "SELECT 1 FROM permission_requests WHERE run_id=?1 AND tool_use_id=?2 AND status='pending' LIMIT 1",
                params![r.run_id.as_str(), r.tool_use_id.as_str()],
            ).await?;
            if rows.next().await?.is_some() {
                return Err(DbError::internal("permission request already owns this tool call"));
            }
        }
        if matches!(r.condition, Condition::ArtifactGate { .. })
            && pending_gate_record_conn(c, &r.job_id).await?.is_some()
        {
            return Err(DbError::internal("another write of this job is already parked on a resume gate"));
        }
        let columns=ConditionColumns::of(&r.condition,r.deadline).map_err(DbError::internal)?;
        let hold = match establish {
            Establish::Park => None,
            Establish::Hold => Some("inline"),
            Establish::SetAside => Some(SET_ASIDE_HOLD),
        };
        c.execute(INSERT_WAIT_SQL,params![r.id.as_str(),r.job_id.as_str(),r.run_id.as_str(),r.session_id.as_str(),r.turn_id.as_str(),r.tool_use_id.as_str(),columns.json.as_str(),r.deadline,columns.kind,columns.due_at_ms,columns.next_poll_at_ms,columns.pending_prompt_id.as_deref(),r.created,hold]).await?;
        {
            use cairn_db::stored_status::jobs::{add_open_cairn_waits, wait_delta};
            let _ = add_open_cairn_waits(c, &r.job_id, wait_delta(None, Some(("pending", Some(columns.kind))))).await?;
        }
        if establish != Establish::Park {
            return Ok(false);
        }
        let yielded=yield_turn_for_host(c,&r.turn_id,TurnYieldReason::Wait).await.map_err(|e|DbError::internal(e.to_string()))?;
        Ok(yielded)
    })}).await.map_err(|error|{log::warn!("durable suspension insert failed for run {run_id}: {error}");SUSPENSION_UNAVAILABLE.to_string()})
}

struct SuspendedCall {
    id: String,
    run_id: String,
    session_id: String,
    turn_id: String,
    tool_use_id: String,
    condition: Option<Condition>,
}

impl SuspendedCall {
    fn of(r: &Record) -> Self {
        Self {
            id: r.id.clone(),
            run_id: r.run_id.clone(),
            session_id: r.session_id.clone(),
            turn_id: r.turn_id.clone(),
            tool_use_id: r.tool_use_id.clone(),
            condition: Some(r.condition.clone()),
        }
    }
}

async fn supersede_abandoned(orch: &Orchestrator, db: &LocalDb, r: &Record) -> Result<(), String> {
    let current_session = db
        .query_opt(
            "SELECT current_session_id FROM jobs WHERE id=?1",
            params![r.job_id.clone()],
            |row| row.opt_text(0),
        )
        .await
        .ok()
        .flatten()
        .flatten();
    for wait in active_waits_for_job(db, &r.job_id).await? {
        if wait.turn_id == r.turn_id {
            continue;
        }
        complete_resolution_in_fact(orch, db, &wait).await?;
        let evidence = if wait.tool_use_id == r.tool_use_id {
            "its call is the one suspending now"
        } else {
            match &wait.condition {
                Some(Condition::RunBatch { request_id, .. }) => {
                    if detached::batch_is_live(orch, request_id) {
                        continue;
                    }
                    "its batch is no longer running"
                }
                _ if current_session
                    .as_deref()
                    .is_some_and(|current| current != wait.session_id) =>
                {
                    "its session is no longer the job's current one"
                }
                _ => continue,
            }
        };
        log::warn!(
            "superseding abandoned suspension {} (turn {}) so job {} can suspend turn {}: {evidence}",
            wait.id,
            wait.turn_id,
            r.job_id,
            r.turn_id
        );
        abandon(orch, db, &wait, AbandonCause::Superseded).await?;
    }
    Ok(())
}

pub async fn abandon_job_waits_for_operator_compact(
    orch: &Orchestrator,
    db: &LocalDb,
    job_id: &str,
) -> Result<usize, String> {
    let mut abandoned = 0;
    for wait in active_waits_for_job(db, job_id).await? {
        if abandon(orch, db, &wait, AbandonCause::OperatorCompact).await? {
            abandoned += 1;
        }
    }
    Ok(abandoned)
}

#[cfg(test)]
pub(crate) async fn abandon_job_waits_for_test(
    orch: &Orchestrator,
    db: &LocalDb,
    job_id: &str,
    cause: AbandonCause,
) -> Result<usize, String> {
    let mut abandoned = 0;
    for wait in active_waits_for_job(db, job_id).await? {
        if abandon(orch, db, &wait, cause).await? {
            abandoned += 1;
        }
    }
    Ok(abandoned)
}

async fn abandon(
    orch: &Orchestrator,
    db: &LocalDb,
    call: &SuspendedCall,
    cause: AbandonCause,
) -> Result<bool, String> {
    if !mark_abandoned(db, &call.id, cause).await? {
        complete_resolution_in_fact(orch, db, call).await?;
        return Ok(false);
    }
    if matches!(call.condition, Some(Condition::RunBatch { .. })) {
        call_batches::announce_for_run(orch, db, &call.run_id).await;
    }
    let _guard = claim_resolver(orch, &call.id);
    finish_abandonment(orch, db, call, cause).await?;
    Ok(true)
}

async fn finish_abandonment(
    orch: &Orchestrator,
    db: &LocalDb,
    call: &SuspendedCall,
    cause: AbandonCause,
) -> Result<(), String> {
    if let Some(Condition::OperatorRequest {
        request_id,
        contribution_id,
        settled_attempts,
    }) = &call.condition
    {
        if !result_already_delivered(db, &call.run_id, &call.tool_use_id).await? {
            let request = crate::operator_requests::wait::hand_back(
                orch,
                &call.run_id,
                request_id,
                contribution_id.as_deref(),
                settled_attempts,
            )
            .await?;
            deliver_abandonment(orch, db, call, cause, Some(request)).await;
        }
    } else {
        deliver_abandonment(orch, db, call, cause, None).await;
    }
    let cancelled = cancel_abandoned(db, &call.id, cause).await;
    if let Ok(Some(job_id)) = &cancelled {
        crate::execution::gates::resume_gate::review_if_gate_left_alone(orch, db, job_id).await;
    }
    if matches!(
        call.condition,
        Some(Condition::RunBatch { host: false, .. })
    ) {
        crate::orchestrator::base_advance::on_branch_hold_released_for_run(orch, &call.run_id);
    }
    cancelled.map(|_| ())
}

async fn complete_resolution_in_fact(
    orch: &Orchestrator,
    db: &LocalDb,
    call: &SuspendedCall,
) -> Result<(), String> {
    let id = call.id.clone();
    let now = chrono::Utc::now().timestamp_millis();
    db.write(|c| {
        let id = id.clone();
        Box::pin(async move {
            let before = wait_now(c, &id).await?;
            let completed = c
                .execute(
                    "UPDATE agent_waits SET state='resolved',resolved_at=COALESCE(resolved_at,?2) WHERE id=?1 AND state='resolving' AND successor_turn_id IS NOT NULL AND result_stored_at IS NOT NULL",
                    params![id.clone(), now],
                )
                .await?;
            moved_if_changed(c, &before, completed, "resolved").await?;
            if completed > 0 {
                log::warn!("suspension {id} had resolved in fact but never recorded it; completed");
            }
            Ok(())
        })
    })
    .await
    .map_err(|e| e.to_string())?;
    if matches!(
        call.condition,
        Some(Condition::RunBatch { host: false, .. })
    ) {
        crate::orchestrator::base_advance::on_branch_hold_released_for_run(orch, &call.run_id);
    }
    Ok(())
}

pub(crate) const SUPERSEDED_WHILE_RUNNING: &str = "its wait was abandoned while the batch ran";

pub(crate) const COMPACTED_WHILE_RUNNING: &str =
    "its session was compacted while the batch ran and its cancellation is not yet confirmed";

async fn mark_abandoned(db: &LocalDb, id: &str, cause: AbandonCause) -> Result<bool, String> {
    let id = id.to_string();
    db.write(|c| {
        let (id, result) = (id.clone(), abandoned_result(cause));
        Box::pin(async move {
            let mut rows = c
                .query(
                    "SELECT job_id,run_id,condition_json FROM agent_waits WHERE id=?1",
                    params![id.clone()],
                )
                .await?;
            let row = match rows.next().await? {
                Some(row) => Some((row.text(0)?, row.text(1)?, row.text(2)?)),
                None => None,
            };
            drop(rows);
            let before = wait_now(c, &id).await?;
            let now = chrono::Utc::now().timestamp_millis();
            let marked = c
                .execute(
                    "UPDATE agent_waits SET state='resolving',resolution_json=?2,resolving_at=COALESCE(resolving_at,?3) WHERE id=?1 AND state IN ('pending','resolving') AND successor_turn_id IS NULL AND (
                        kind IS NOT 'operator_request' OR result_stored_at IS NULL OR EXISTS (
                            SELECT 1 FROM events WHERE events.run_id=agent_waits.run_id AND event_type='tool_result'
                              AND json_extract(data,'$.toolUseId')=agent_waits.tool_use_id
                        )
                    )",
                    params![id.clone(), result, now],
                )
                .await?;
            moved_if_changed(c, &before, marked, "resolving").await?;
            if let (true, Some((job_id, run_id, condition))) = (marked > 0, row) {
                let condition = serde_json::from_str::<Condition>(&condition).ok();
                let reason = match cause {
                    AbandonCause::Superseded => Some(SUPERSEDED_WHILE_RUNNING),
                    AbandonCause::OperatorCompact => condition
                        .as_ref()
                        .filter(|condition| condition.is_tree_run_batch())
                        .map(|_| COMPACTED_WHILE_RUNNING),
                };
                if let (Some(condition), Some(reason)) = (condition, reason) {
                    detached::insert_converted(
                        c,
                        &id,
                        &job_id,
                        &run_id,
                        &condition,
                        reason,
                        now,
                    )
                    .await?;
                }
            }
            Ok(marked > 0)
        })
    })
    .await
    .map_err(|e| e.to_string())
}

async fn deliver_abandonment(
    orch: &Orchestrator,
    db: &LocalDb,
    call: &SuspendedCall,
    cause: AbandonCause,
    request: Option<Option<String>>,
) {
    match claim_result_delivery(db, &call.id).await {
        Ok(true) => {}
        Ok(false) => return,
        Err(error) => {
            log::warn!(
                "could not claim delivery for suspension {}: {error}",
                call.id
            );
            return;
        }
    }
    let text = match (cause, &call.condition) {
        (AbandonCause::Superseded, Some(Condition::RunBatch { request_id, .. })) => serde_json::json!({
            "outcome": ABANDONED_OUTCOME,
            "error": format!(
                "This call's wait ended before its batch finished, but the batch keeps running. Cairn delivers its result to this job as a notice, and `{}` shows it now. Do not re-run it.",
                detached::handle_for(orch, request_id).await
            ),
        })
        .to_string(),
        _ if request.is_some() => serde_json::json!({
            "outcome": ABANDONED_OUTCOME,
            "error": crate::operator_requests::wait::abandoned_text(
                request.as_ref().and_then(Option::as_deref),
                match cause {
                    AbandonCause::Superseded => "This call's turn was replaced before the request settled, so its wait was abandoned.",
                    AbandonCause::OperatorCompact => "The operator compacted this session before the request settled, so its wait was abandoned.",
                },
            ),
        })
        .to_string(),
        _ => abandoned_result(cause),
    };
    if let Err(error) = crate::execution::jobs::store_tool_result_event_with_turn(
        orch,
        &call.run_id,
        &call.session_id,
        &call.tool_use_id,
        &text,
        true,
        chrono::Utc::now().timestamp() as i32,
        Some(&call.turn_id),
    ) {
        log::warn!(
            "abandoned suspension {} left no result on its own turn: {error}",
            call.id
        );
        release_result_delivery(db, &call.id).await;
    }
}

async fn overtaken(db: &LocalDb, id: &str) -> bool {
    match load_resolution(db, id).await {
        Ok(Some((state, resolution, _))) => {
            let overtaken = state == "cancelled" || is_abandonment(resolution.as_deref());
            if overtaken {
                log::warn!("suspension {id} was overtaken while resolving; standing down");
            }
            overtaken
        }
        Ok(None) => true,
        Err(error) => {
            log::warn!("could not re-read the decision for suspension {id}: {error}");
            false
        }
    }
}

fn is_abandonment(resolution: Option<&str>) -> bool {
    resolution
        .and_then(|json| serde_json::from_str::<serde_json::Value>(json).ok())
        .and_then(|value| {
            value
                .get("outcome")
                .and_then(serde_json::Value::as_str)
                .map(str::to_string)
        })
        .as_deref()
        == Some(ABANDONED_OUTCOME)
}

async fn active_waits_for_job(db: &LocalDb, job_id: &str) -> Result<Vec<SuspendedCall>, String> {
    let job_id = job_id.to_string();
    db.read(|c| {
        let job_id = job_id.clone();
        Box::pin(async move {
            let mut rows = c.query(
                "SELECT id,run_id,session_id,predecessor_turn_id,tool_use_id,condition_json FROM agent_waits WHERE job_id=?1 AND state IN ('pending','resolving')",
                params![job_id],
            ).await?;
            let mut found = Vec::new();
            while let Some(row) = rows.next().await? {
                found.push(SuspendedCall {
                    id: row.text(0)?,
                    run_id: row.text(1)?,
                    session_id: row.text(2)?,
                    turn_id: row.text(3)?,
                    tool_use_id: row.text(4)?,
                    condition: serde_json::from_str(&row.text(5)?).ok(),
                });
            }
            Ok(found)
        })
    })
    .await
    .map_err(|e| e.to_string())
}

async fn cancel_abandoned(
    db: &LocalDb,
    id: &str,
    cause: AbandonCause,
) -> Result<Option<String>, String> {
    let id = id.to_string();
    let now = chrono::Utc::now().timestamp_millis();
    db.write(|c| {
        let (id, result) = (id.clone(), abandoned_result(cause));
        Box::pin(async move {
            let before = wait_now(c, &id).await?;
            let cancelled = c.execute(
                "UPDATE agent_waits SET state='cancelled',resolution_json=COALESCE(resolution_json,?2),resolved_at=COALESCE(resolved_at,?3) WHERE id=?1 AND state IN ('pending','resolving')",
                params![id.as_str(), result, now],
            ).await?;
            moved_if_changed(c, &before, cancelled, "cancelled").await?;
            Ok(before.filter(|_| cancelled > 0).map(|(job_id, _, _)| job_id))
        })
    })
    .await
    .map_err(|e| e.to_string())
}

pub(crate) const STOPPED_WHILE_RUNNING: &str = "its run was stopped while the batch ran";

pub(crate) async fn cancel_run_waits_for_stop(
    db: &LocalDb,
    run_id: &str,
    cause: cairn_core_base::handoff::WithdrawalCause,
) -> Result<(), String> {
    let run_id = run_id.to_string();
    db.write(|c| {
        let run_id = run_id.clone();
        Box::pin(async move {
            let now = chrono::Utc::now().timestamp_millis();
            crate::authorization::handoff::stop_batch_permissions_conn(
                c,
                &run_id,
                now / 1000,
                cause,
            )
            .await?;
            cancel_run_waits_conn(c, &run_id, STOPPED_WHILE_RUNNING, now).await
        })
    })
    .await
    .map_err(|e| e.to_string())
}

pub async fn cancel_run_waits_conn(
    c: &cairn_db::storage::TrackedConnection,
    run_id: &str,
    reason: &str,
    now: i64,
) -> DbResult<()> {
    let mut rows = c
        .query(
            "SELECT id,job_id,condition_json,state,kind,result_stored_at FROM agent_waits WHERE run_id=?1 AND state IN ('pending','resolving')",
            params![run_id],
        )
        .await?;
    let mut batches = Vec::new();
    let mut requests = Vec::new();
    let mut open = Vec::new();
    while let Some(row) = rows.next().await? {
        let (id, job_id) = (row.text(0)?, row.text(1)?);
        open.push((job_id.clone(), row.text(3)?, row.opt_text(4)?));
        match serde_json::from_str::<Condition>(&row.text(2)?) {
            Ok(condition) if condition.is_tree_run_batch() => {
                batches.push((id, job_id, condition));
            }
            Ok(Condition::OperatorRequest {
                request_id,
                contribution_id,
                settled_attempts,
            }) if row.opt_i64(5)?.is_none() => {
                requests.push((job_id, request_id, contribution_id, settled_attempts));
            }
            _ => {}
        }
    }
    drop(rows);
    for (id, job_id, condition) in &batches {
        detached::insert_converted(c, id, job_id, run_id, condition, reason, now).await?;
    }
    for (job_id, request_id, contribution_id, settled_attempts) in &requests {
        let legacy_home = if contribution_id.is_none() {
            cairn_core_base::jobs::queries::home_uri_for_job_conn(c, job_id).await?
        } else {
            None
        };
        cairn_db::storage::requests::hand_back_to_wake_conn(
            c,
            request_id,
            contribution_id.as_deref(),
            legacy_home.as_deref(),
            settled_attempts,
            now / 1000,
        )
        .await?;
    }
    c.execute(
        "UPDATE agent_waits SET state='cancelled',
         resolved_at=CASE
             WHEN kind='operator_request' AND result_stored_at IS NOT NULL AND NOT EXISTS (
                 SELECT 1 FROM events WHERE events.run_id=agent_waits.run_id AND event_type='tool_result'
                   AND json_extract(data,'$.toolUseId')=agent_waits.tool_use_id
             ) THEN NULL ELSE ?2 END
         WHERE run_id=?1 AND state IN ('pending','resolving')",
        params![run_id, now],
    )
    .await?;
    for (job, state, kind) in &open {
        moved_wait(c, job, state, "cancelled", kind.as_deref()).await?;
    }
    Ok(())
}

pub async fn resolve<'a>(
    orch: &Orchestrator,
    db: &LocalDb,
    r: &Record,
    result: impl Into<Answer<'a>>,
    replay: bool,
) -> Result<(), String> {
    let outcome = resolve_inner(orch, db, r, result.into(), replay, None).await;
    if let Condition::RunBatch { host: false, .. } = &r.condition {
        crate::orchestrator::base_advance::on_branch_hold_released(orch, &r.job_id);
    }
    outcome
}

pub(crate) async fn resume_queue_wait(
    orch: &Orchestrator,
    db: &LocalDb,
    id: &str,
    hold_id: &str,
) -> Result<(), String> {
    let id = id.to_string();
    let row = db.read(move |conn| {
        let id=id.clone();
        Box::pin(async move {
            let mut rows=conn.query("SELECT id,job_id,run_id,session_id,predecessor_turn_id,tool_use_id,condition_json,deadline_ms,created_at,resolution_json FROM agent_waits WHERE id=?1 AND state='resolving'",params![id]).await?;
            rows.next().await?.map(|row| Ok((record_from_row(&row)?,row.opt_text(9)?))).transpose()
        })
    }).await.map_err(|e| e.to_string())?;
    if let Some((record, Some(result))) = row {
        resolve_inner(
            orch,
            db,
            &record,
            Answer::from(&result),
            true,
            Some(hold_id),
        )
        .await?;
    }
    Ok(())
}

async fn resolve_inner(
    orch: &Orchestrator,
    db: &LocalDb,
    r: &Record,
    answer: Answer<'_>,
    replay: bool,
    resolving_hold_id: Option<&str>,
) -> Result<(), String> {
    let result = answer.text;
    let (id, out, is_error) = (r.id.clone(), result.to_string(), answer.is_error as i64);
    let claimed = db
        .write(|c| {
            let (id, out) = (id.clone(), out.clone());
            Box::pin(async move {
                let before = wait_now(c, &id).await?;
                let changed = c
                    .execute(
                        "UPDATE agent_waits SET state='resolving',resolution_json=?2,resolving_at=?3,resolution_is_error=?4 WHERE id=?1 AND state='pending'",
                        params![id.as_str(), out, chrono::Utc::now().timestamp_millis(), is_error],
                    )
                    .await?;
                moved_if_changed(c, &before, changed, "resolving").await?;
                Ok(changed)
            })
        })
        .await
        .map_err(|e| e.to_string())?;

    let Some((state, stored_result, stored_successor)) = load_resolution(db, &r.id).await? else {
        return Err(format!("suspension disappeared: {}", r.id));
    };
    match state.as_str() {
        "cancelled" | "resolved" => return Ok(()),
        "resolving" => {}
        other => return Err(format!("suspension has invalid resolution state: {other}")),
    }
    if !replay && claimed == 0 {
        return Ok(());
    }
    let result = stored_result.as_deref().unwrap_or(result);
    if matches!(r.condition, Condition::OperatorRequest { .. }) && is_abandonment(Some(result)) {
        return Ok(());
    }
    let readable = readable_resolution(&r.condition, result);
    let result = readable.as_ref();
    if is_set_aside(db, &r.id).await? {
        return notify_job_of_result(orch, db, r, result, true).await;
    }
    let is_error = match stored_result {
        Some(_) => stored_is_error(db, &r.id).await?,
        None => answer.is_error,
    };

    let line =
        crate::callback::calls::settle_resumed(db, &r.run_id, &r.tool_use_id, result, is_error)
            .await;
    let with_call = match &r.condition {
        Condition::RunBatch { .. }
        | Condition::McpContinuation { .. }
        | Condition::OperatorRequest { .. }
        | Condition::ArtifactGate { .. } => line.map(|line| format!("{result}\n\n{line}")),
        _ => None,
    };
    let result = with_call.as_deref().unwrap_or(result);

    store_result_once(orch, db, r, Answer::new(result, is_error)).await?;

    if let Condition::RunBatch { .. } = &r.condition {
        if stored_successor.is_none() && turn_moved_past(db, r).await {
            return divert_to_job(orch, db, r, result, replay).await;
        }
    }

    if stood_down_for_active_sibling(db, r).await? {
        crate::execution::gates::resume_gate::review_if_gate_left_alone(orch, db, &r.job_id).await;
        return Ok(());
    }

    let wake_cause = match db
        .query_opt_text(
            "SELECT resume_cause FROM agent_waits WHERE id=?1",
            (r.id.clone(),),
        )
        .await
        .map_err(|e| e.to_string())?
        .as_deref()
    {
        Some("addressed") => crate::execution::jobs::WakeCause::Addressed,
        Some("system") => crate::execution::jobs::WakeCause::System,
        _ => return Err("wait has no classified wake cause".into()),
    };
    if crate::orchestrator::wakes::queue_job_refusal(orch, db, &r.job_id)
        .await?
        .is_some()
    {
        crate::orchestrator::wakes::arm_queue_hold(
            db,
            &r.job_id,
            crate::orchestrator::wakes::HoldKind::Resume,
            Some(serde_json::json!({"durable_wait": r.id}).to_string()),
            orch.services.clock.now(),
        )
        .await?;
        return Ok(());
    }

    let (prompt, carried_batches, _) = resume_delivery_for_turn(db, r, result).await;
    let mut backoff = COLLISION_POLL_INITIAL;
    loop {
        if overtaken(db, &r.id).await {
            return Ok(());
        }
        match ensure_successor(orch, db, r, stored_successor.clone()).await? {
            SuccessorOutcome::Ready { turn_id, state } => {
                if !claim_continuation(db, &r.id, &turn_id).await? {
                    return Ok(());
                }
                for request in &carried_batches {
                    let notice = crate::orchestrator::wakes::run_batch_notice_id(request);
                    if let Err(error) =
                        crate::messages::side_channel::stamp_delivered_by_id_async(db, &notice)
                            .await
                    {
                        log::warn!("batch wait {}: {error}", r.id);
                    }
                }
                if state == TurnState::Pending {
                    let goal_owner = resolved_cohort_goal_owner(orch, db, r).await;
                    #[cfg(test)]
                    tests::before_owned_continuation(&r.id).await;
                    crate::execution::jobs::continue_job_impl(
                        wake_cause,
                        orch,
                        &r.job_id,
                        Some(crate::execution::jobs::ResumeMessage::cairn(&prompt)),
                        None,
                        Some(ResumeContext {
                            suppress_user_event: true,
                            resolving_hold_id: resolving_hold_id.map(str::to_string),
                            unwind_preclaimed_start_as: resolving_hold_id
                                .map(|_| crate::models::TurnEndReason::LaunchRefused),
                            preclaimed_successor_turn_id: Some(turn_id),
                            answers_open_tool_call: true,
                            goal_reactivation: goal_owner.map(
                                crate::execution::jobs::GoalReactivation::OwnedConditionResolved,
                            ),
                            ..Default::default()
                        }),
                    )?;
                }
                break;
            }
            SuccessorOutcome::Collision {
                state: TurnState::Pending,
                ..
            } => {
                tokio::time::sleep(backoff).await;
                backoff = (backoff * 2).min(COLLISION_POLL_MAX);
            }
            SuccessorOutcome::Collision {
                turn_id,
                start_reason,
                state,
            } => {
                log::info!(
                    "suspension {} resolved after its predecessor continued in {start_reason} turn {turn_id} (state {state}); handing its result to job {}",
                    r.id,
                    r.job_id
                );
                return divert_to_job(orch, db, r, result, replay).await;
            }
        }
    }

    let id = r.id.clone();
    db.write(|c| {
        let id = id.clone();
        Box::pin(async move {
            let before = wait_now(c, &id).await?;
            let resolved = c
                .execute(
                    "UPDATE agent_waits SET state='resolved',resolved_at=?2 WHERE id=?1 AND state='resolving'",
                    params![id.as_str(), chrono::Utc::now().timestamp_millis()],
                )
                .await?;
            moved_if_changed(c, &before, resolved, "resolved").await
        })
    })
    .await
    .map_err(|e| e.to_string())?;
    Ok(())
}

fn readable_resolution<'a>(
    condition: &Condition,
    resolution: &'a str,
) -> std::borrow::Cow<'a, str> {
    match condition {
        Condition::McpContinuation { .. } => mcp_continuation::completed_text(resolution)
            .map_or(resolution.into(), std::borrow::Cow::Owned),
        _ => resolution.into(),
    }
}

async fn turn_moved_past(db: &LocalDb, r: &Record) -> bool {
    db.query_one(
        "SELECT EXISTS(SELECT 1 FROM turns t JOIN turns p ON p.id=?1 \
            WHERE t.session_id=p.session_id AND t.sequence>p.sequence) \
         OR EXISTS(SELECT 1 FROM jobs WHERE id=?2 AND current_session_id IS NOT NULL \
            AND current_session_id<>?3)",
        params![r.turn_id.clone(), r.job_id.clone(), r.session_id.clone()],
        |row| row.i64(0),
    )
    .await
    .is_ok_and(|moved| moved != 0)
}

async fn divert_to_job(
    orch: &Orchestrator,
    db: &LocalDb,
    r: &Record,
    result: &str,
    replay: bool,
) -> Result<(), String> {
    let Condition::RunBatch { request_id, .. } = r.condition.clone() else {
        return notify_job_of_result(orch, db, r, result, false).await;
    };
    let (id, job_id, run_id, condition) = (
        r.id.clone(),
        r.job_id.clone(),
        r.run_id.clone(),
        r.condition.clone(),
    );
    let diverted = db.write(|c| {
        let (id, job_id, run_id, condition) =
            (id.clone(), job_id.clone(), run_id.clone(), condition.clone());
        Box::pin(async move {
            let mut rows = c.query(
                "SELECT state,resolution_json,successor_turn_id FROM agent_waits WHERE id=?1",
                params![id.clone()],
            ).await?;
            let Some(row) = rows.next().await? else {
                return Ok(None);
            };
            let state = row.text(0)?;
            let resolution = row.opt_text(1)?;
            let successor = row.opt_text(2)?;
            drop(rows);
            if state != "resolving" || successor.is_some() || is_abandonment(resolution.as_deref()) {
                return Ok(None);
            }
            let steered = is_detached_for_message(resolution.as_deref());
            let now = chrono::Utc::now().timestamp_millis();
            detached::insert_converted(
                c,
                &id,
                &job_id,
                &run_id,
                &condition,
                "its turn had ended when the batch finished",
                now,
            )
            .await?;
            let resolved = c
                .execute(
                    "UPDATE agent_waits SET state='resolved',resolved_at=?2 WHERE id=?1 AND state='resolving'",
                    params![id, now],
                )
                .await?;
            if resolved > 0 {
                let _ = cairn_db::stored_status::jobs::add_open_cairn_waits(c, &job_id, -1).await?;
            }
            Ok(Some(steered))
        })
    })
    .await
    .map_err(|e| e.to_string())?;
    let Some(steered) = diverted else {
        return Ok(());
    };
    call_batches::announce(orch, &r.job_id);
    log::info!(
        "run batch suspension {} resolved after its turn ended; its result goes to job {} as a notice",
        r.id,
        r.job_id
    );
    if replay && !steered {
        detached::settle_and_deliver(
            orch,
            db,
            &request_id,
            &detached::verdict_from_text(result),
            result,
        )
        .await;
    }
    Ok(())
}

fn moved_past_notice(label: &str, result: &str) -> String {
    format!(
        "Your suspended call ({label}) finished after the turn that made it had already ended, \
         so its result could not be returned to that call and is delivered here instead. That \
         call will not resume; act on this result.\n\n{result}"
    )
}

fn set_aside_notice(label: &str, issued_ms: i64, result: &str) -> String {
    let issued = chrono::DateTime::from_timestamp_millis(issued_ms)
        .map(|at| {
            format!(
                " issued at {}",
                at.with_timezone(&chrono::Local).format("%H:%M %:z")
            )
        })
        .unwrap_or_default();
    format!(
        "Your wait ({label}){issued} has finished. The turn that issued it ended before it answered, so Cairn kept it and delivers its result here. Act on this result.\n\n{result}"
    )
}

async fn is_set_aside(db: &LocalDb, id: &str) -> Result<bool, String> {
    db.query_opt_i64(
        "SELECT 1 FROM agent_waits WHERE id=?1 AND hold=?2",
        (id.to_string(), SET_ASIDE_HOLD),
    )
    .await
    .map(|found| found.is_some())
    .map_err(|error| error.to_string())
}

const DETACHED_BATCH_NOTICE_OUTCOME: &str = r#"{"outcome":"delivered_by_detached_batch"}"#;

fn owes_a_result(resolution: Option<&str>) -> bool {
    !is_abandonment(resolution)
        && !matches!(
            resolution,
            Some(TRANSFERRED_OUTCOME | DELIVERED_INLINE_OUTCOME | DETACHED_BATCH_NOTICE_OUTCOME)
        )
}

async fn batch_wait_failed(orch: &Orchestrator, condition: &Condition) -> bool {
    let Condition::Batch {
        request_id,
        project,
        ..
    } = condition
    else {
        return false;
    };
    let db = orch.db.for_project(project).await;
    detached::load(&db, request_id)
        .await
        .ok()
        .flatten()
        .is_some_and(|batch| {
            matches!(batch.state, detached::DetachedState::Lost)
                || batch
                    .verdict
                    .as_deref()
                    .is_some_and(|verdict| verdict != detached::SUCCEEDED_VERDICT)
        })
}

#[derive(serde::Deserialize)]
#[serde(rename_all = "camelCase")]
struct WaitOutcome {
    outcome: Option<String>,
    verdict: Option<String>,
    exit_code: Option<i64>,
}

async fn queue_wait_notice_conn(
    c: &cairn_db::storage::TrackedConnection,
    job_id: &str,
    wait_id: &str,
    content: &str,
    now_secs: i64,
    batch_failed: bool,
) -> DbResult<()> {
    let mut rows = c
        .query(
            "SELECT condition_json, tool_use_id, resolution_is_error, resolution_json FROM agent_waits WHERE id=?1",
            params![wait_id],
        )
        .await?;
    let Some(row) = rows.next().await? else {
        return Ok(());
    };
    let condition = serde_json::from_str::<Condition>(&row.text(0)?)
        .map_err(|error| cairn_db::storage::DbError::internal(error.to_string()))?;
    let tool_use_id = row.opt_text(1)?.filter(|id| !id.is_empty());
    let answer = row.opt_text(3)?.and_then(|json| {
        serde_json::Deserializer::from_str(&json)
            .into_iter::<WaitOutcome>()
            .next()
            .and_then(Result::ok)
    });
    let is_error = row.opt_i64(2)?.unwrap_or_default() != 0
        || batch_failed
        || answer.as_ref().is_some_and(|value| {
            matches!(
                value.outcome.as_deref(),
                Some("error" | "failed" | "cancelled")
            ) || value.verdict.as_deref() == Some("failed")
                || value.exit_code.is_some_and(|code| code != 0)
        });
    drop(rows);
    let (label, uri) = match &condition {
        Condition::Batch { uri, .. } => ("batch", Some(uri)),
        Condition::Checks { uri, .. } | Condition::CheckRequests { uri, .. } => {
            ("checks", Some(uri))
        }
        Condition::Terminal { uri, .. } => ("terminal", Some(uri)),
        Condition::ArtifactGate { artifact_uri, .. } => ("artifact gate", Some(artifact_uri)),
        Condition::Duration => ("duration wait", None),
        _ => ("wait", None),
    };
    let detail_uri =
        crate::messages::side_channel::canonical_notice_uri(c, job_id, uri.map(String::as_str))
            .await?;
    let metadata = crate::orchestrator::wakes::LateToolResult {
        detail_uri,
        tool_use_id,
        summary: format!("{label} {}", if is_error { "failed" } else { "settled" }),
        is_error,
    };
    crate::messages::side_channel::queue_owed_notice_with_result(
        c,
        &crate::orchestrator::wakes::durable_wait_notice_id(wait_id),
        job_id,
        crate::orchestrator::wakes::SOURCE_KIND_DURABLE_WAIT,
        wait_id,
        content,
        now_secs,
        Some(&metadata),
    )
    .await
}

async fn notify_job_of_result(
    orch: &Orchestrator,
    db: &LocalDb,
    r: &Record,
    result: &str,
    set_aside: bool,
) -> Result<(), String> {
    let (notice, carried_batches, carries_siblings) = if set_aside {
        (
            set_aside_notice(&r.condition.label(), r.created, result),
            Vec::new(),
            false,
        )
    } else {
        let (body, carried_batches, carries_siblings) =
            resume_delivery_for_turn(db, r, result).await;
        let label = if carries_siblings {
            "several calls of one turn".to_string()
        } else {
            r.condition.label()
        };
        (
            moved_past_notice(&label, &body),
            carried_batches,
            carries_siblings,
        )
    };
    let (id, job_id) = (r.id.clone(), r.job_id.clone());
    let same_job_batch = match &r.condition {
        Condition::Batch {
            request_id,
            job_id: owner,
            ..
        } if !carries_siblings && owner == &job_id => Some(request_id.clone()),
        _ => None,
    };
    let batch_failed = batch_wait_failed(orch, &r.condition).await;
    let queued = db
        .write(|c| {
            let (id, job_id, notice) = (id.clone(), job_id.clone(), notice.clone());
            let same_job_batch = same_job_batch.clone();
            let carried_batches = carried_batches.clone();
            Box::pin(async move {
                let mut rows = c
                    .query(
                        "SELECT state,resolution_json,successor_turn_id FROM agent_waits WHERE id=?1",
                        params![id.clone()],
                    )
                    .await?;
                let Some(row) = rows.next().await? else {
                    return Ok(false);
                };
                let (state, resolution, successor) =
                    (row.text(0)?, row.opt_text(1)?, row.opt_text(2)?);
                drop(rows);
                if state != "resolving" || successor.is_some() {
                    return Ok(false);
                }
                let batch_delivered = if let Some(request_id) = same_job_batch {
                    let mut notices = c
                        .query(
                            "SELECT 1 FROM suppressed_wakes WHERE job_id=?1 AND source_kind=?2 AND source_ref=?3 LIMIT 1",
                            params![
                                job_id.clone(),
                                crate::orchestrator::wakes::SOURCE_KIND_RUN_BATCH,
                                request_id
                            ],
                        )
                        .await?;
                    notices.next().await?.is_some()
                } else {
                    false
                };
                let owed = !batch_delivered && owes_a_result(resolution.as_deref());
                if owed {
                    queue_wait_notice_conn(c, &job_id, &id, &notice, chrono::Utc::now().timestamp(), batch_failed)
                        .await?;
                    for request in carried_batches {
                        let notice = crate::orchestrator::wakes::run_batch_notice_id(&request);
                        c.execute(
                            "UPDATE suppressed_wakes SET delivered_at=?2, updated_at=?2 WHERE id=?1 AND job_id=?3 AND delivered_at IS NULL",
                            params![notice, chrono::Utc::now().timestamp(), job_id.clone()],
                        ).await?;
                    }
                }
                let before = wait_now(c, &id).await?;
                let resolved = c
                    .execute(
                        "UPDATE agent_waits SET state='resolved',resolved_at=?2,resolution_json=CASE WHEN ?3 THEN ?4 ELSE resolution_json END WHERE id=?1 AND state='resolving'",
                        params![id.as_str(), chrono::Utc::now().timestamp_millis(), batch_delivered as i64, DETACHED_BATCH_NOTICE_OUTCOME],
                    )
                    .await?;
                moved_if_changed(c, &before, resolved, "resolved").await?;
                Ok(owed && resolved > 0)
            })
        })
        .await
        .map_err(|e| e.to_string())?;
    if queued {
        detached::wake_job(orch, &r.job_id, &format!("the result of wait {}", r.id)).await;
    }
    Ok(())
}

const STRANDED_RESOLUTIONS_SQL: &str = "SELECT w.id,w.job_id,w.condition_json,w.resolution_json FROM agent_waits w JOIN jobs j ON j.id=w.job_id WHERE w.state='resolved' AND w.resolved_at IS NOT NULL AND w.successor_turn_id IS NULL AND COALESCE(w.kind,'')<>'run_batch' AND j.status NOT IN ('cancelled','failed') AND EXISTS (SELECT 1 FROM turns s WHERE s.predecessor_id=w.predecessor_turn_id AND s.start_reason<>'wait_resolved' AND s.created_at*1000<w.resolved_at) AND NOT EXISTS (SELECT 1 FROM turns t WHERE t.job_id=w.job_id AND t.created_at*1000>=w.resolved_at) AND NOT EXISTS (SELECT 1 FROM agent_waits o JOIN suppressed_wakes sw ON sw.source_kind=?1 AND sw.source_ref=o.id WHERE o.job_id=w.job_id AND o.predecessor_turn_id=w.predecessor_turn_id)";

async fn deliver_stranded_resolutions(orch: &Orchestrator, db: &LocalDb) -> usize {
    let rows = db
        .query_all(
            STRANDED_RESOLUTIONS_SQL,
            params![crate::orchestrator::wakes::SOURCE_KIND_DURABLE_WAIT],
            |row| Ok((row.text(0)?, row.text(1)?, row.text(2)?, row.opt_text(3)?)),
        )
        .await;
    let rows = match rows {
        Ok(rows) => rows,
        Err(error) => {
            log::warn!("startup could not read stranded wait resolutions: {error}");
            return 0;
        }
    };
    let mut queued = 0;
    for (wait_id, job_id, condition_json, resolution) in rows {
        if !owes_a_result(resolution.as_deref()) {
            continue;
        }
        let Ok(condition) = serde_json::from_str::<Condition>(&condition_json) else {
            continue;
        };
        let batch_failed = batch_wait_failed(orch, &condition).await;
        let label = condition.label();
        let notice = moved_past_notice(
            &label,
            &readable_resolution(&condition, resolution.as_deref().unwrap_or_default()),
        );
        let written = db
            .write(|c| {
                let (job_id, wait_id, notice) = (job_id.clone(), wait_id.clone(), notice.clone());
                Box::pin(async move {
                    queue_wait_notice_conn(
                        c,
                        &job_id,
                        &wait_id,
                        &notice,
                        chrono::Utc::now().timestamp(),
                        batch_failed,
                    )
                    .await
                })
            })
            .await;
        match written {
            Ok(()) => {
                log::warn!(
                    "wait {wait_id} resolved after job {job_id} had moved past its turn and was never delivered; handing its result to the job"
                );
                detached::wake_job(orch, &job_id, &format!("the result of wait {wait_id}")).await;
                queued += 1;
            }
            Err(error) => {
                log::warn!(
                    "could not hand stranded wait {wait_id}'s result to job {job_id}: {error}"
                )
            }
        }
    }
    queued
}

async fn resolved_cohort_goal_owner(
    orch: &Orchestrator,
    db: &LocalDb,
    r: &Record,
) -> Option<crate::agent_process::process::GoalPauseOwner> {
    use crate::agent_process::process::{GoalPause, GoalPauseOwner};
    let control = orch
        .process_state
        .processes
        .lock()
        .ok()
        .and_then(|processes| {
            processes
                .get(&r.run_id)
                .map(|process| process.goal_control())
        });
    let claim = control.and_then(|control| {
        control
            .with_control(|_, claim| Ok(claim.inspect()))
            .ok()
            .flatten()
    });
    let wait_id = match claim {
        Some(GoalPause::Owned(GoalPauseOwner::DurableWait { wait_id })) => wait_id,
        _ => r.id.clone(),
    };
    let verified = db.query_one(
        "SELECT EXISTS(SELECT 1 FROM agent_waits owner WHERE owner.id=?1 AND owner.run_id=?2 AND owner.session_id=?3 AND owner.job_id=?4 AND owner.predecessor_turn_id=?5 AND owner.state IN ('resolving','resolved') AND owner.result_stored_at IS NOT NULL AND NOT EXISTS(SELECT 1 FROM agent_waits sibling WHERE sibling.job_id=owner.job_id AND sibling.predecessor_turn_id=owner.predecessor_turn_id AND sibling.state IN ('pending','resolving') AND sibling.id<>?6))",
        params![wait_id.clone(), r.run_id.clone(), r.session_id.clone(), r.job_id.clone(), r.turn_id.clone(), r.id.clone()],
        |row| row.i64(0),
    ).await;
    match verified {
        Ok(1) => Some(GoalPauseOwner::DurableWait { wait_id }),
        Ok(_) => None,
        Err(error) => {
            log::warn!(
                "could not verify native goal cohort for wait {}: {error}",
                r.id
            );
            None
        }
    }
}

async fn stood_down_for_active_sibling(db: &LocalDb, r: &Record) -> Result<bool, String> {
    let (id, job_id, turn_id) = (r.id.clone(), r.job_id.clone(), r.turn_id.clone());
    let now = chrono::Utc::now().timestamp_millis();
    let stood_down = db
        .write(|c| {
            let (id, job_id, turn_id) = (id.clone(), job_id.clone(), turn_id.clone());
            Box::pin(async move {
                let changed = c
                    .execute(
                        "UPDATE agent_waits SET state='resolved',resolved_at=?4 WHERE id=?1 AND state='resolving' AND EXISTS (SELECT 1 FROM agent_waits sibling WHERE sibling.job_id=?2 AND sibling.predecessor_turn_id=?3 AND sibling.id<>?1 AND sibling.state IN ('pending','resolving'))",
                        params![id, job_id.as_str(), turn_id, now],
                    )
                    .await?;
                if changed > 0 {
                    let _ =
                        cairn_db::stored_status::jobs::add_open_cairn_waits(c, &job_id, -1).await?;
                }
                Ok(changed)
            })
        })
        .await
        .map_err(|e| e.to_string())?;
    if stood_down > 0 {
        log::debug!(
            "suspension {} settled while a sibling call of turn {} was still parked; standing down",
            r.id,
            r.turn_id
        );
        return Ok(true);
    }
    Ok(false)
}

pub struct ParkedCall {
    condition: Condition,
    tool_use_id: String,
    resolution: Option<String>,
}

#[cfg(test)]
async fn resume_prompt_for_turn(db: &LocalDb, r: &Record, driver_result: &str) -> String {
    resume_delivery_for_turn(db, r, driver_result).await.0
}

async fn resume_delivery_for_turn(
    db: &LocalDb,
    r: &Record,
    driver_result: &str,
) -> (String, Vec<String>, bool) {
    let calls = match parked_calls_of_turn(db, r).await {
        Ok(calls) => calls,
        Err(error) => {
            log::warn!(
                "could not read the parked calls of turn {} ({error}); resuming with only this call's result",
                r.turn_id
            );
            Vec::new()
        }
    };
    let answered = answered_calls(&calls);
    let prompt = compose_resume_prompt(&calls, driver_result);
    let carries_siblings = answered.len() >= 2;
    let conditions = if !carries_siblings {
        vec![&r.condition]
    } else {
        answered.iter().map(|call| &call.condition).collect()
    };
    let batches = conditions
        .into_iter()
        .filter_map(|condition| match condition {
            Condition::Batch {
                request_id, job_id, ..
            } if job_id == &r.job_id => Some(request_id.clone()),
            _ => None,
        })
        .collect();
    (prompt, batches, carries_siblings)
}

fn answered_calls(calls: &[ParkedCall]) -> Vec<&ParkedCall> {
    calls
        .iter()
        .filter(|call| {
            call.resolution.as_deref().is_some_and(|resolution| {
                !matches!(
                    resolution,
                    TRANSFERRED_OUTCOME | DELIVERED_INLINE_OUTCOME | DETACHED_BATCH_NOTICE_OUTCOME
                )
            })
        })
        .collect()
}

fn compose_resume_prompt(calls: &[ParkedCall], driver_result: &str) -> String {
    let answered = answered_calls(calls);
    if answered.len() < 2 {
        return driver_result.to_string();
    }
    let sections: Vec<String> = answered
        .iter()
        .map(|call| {
            format!(
                "--- {} ({}) ---\n{}",
                call.condition.label(),
                call.tool_use_id,
                readable_resolution(
                    &call.condition,
                    call.resolution.as_deref().unwrap_or_default()
                )
            )
        })
        .collect();
    format!(
        "{} calls in this turn were suspended and have now finished. Each result below is labeled with the call it answers.\n\n{}",
        answered.len(),
        sections.join("\n\n")
    )
}

async fn parked_calls_of_turn(db: &LocalDb, r: &Record) -> Result<Vec<ParkedCall>, String> {
    let (job_id, turn_id) = (r.job_id.clone(), r.turn_id.clone());
    db.read(|c| {
        let (job_id, turn_id) = (job_id.clone(), turn_id.clone());
        Box::pin(async move {
            let mut rows = c
                .query(
                    "SELECT condition_json,tool_use_id,resolution_json FROM agent_waits WHERE job_id=?1 AND predecessor_turn_id=?2 ORDER BY created_at,id",
                    params![job_id, turn_id],
                )
                .await?;
            let mut found = Vec::new();
            while let Some(row) = rows.next().await? {
                let condition_json = row.text(0)?;
                let condition = serde_json::from_str::<Condition>(&condition_json)
                    .map_err(|error| DbError::internal(error.to_string()))?;
                found.push(ParkedCall {
                    condition,
                    tool_use_id: row.text(1)?,
                    resolution: row.opt_text(2)?,
                });
            }
            Ok(found)
        })
    })
    .await
    .map_err(|e| e.to_string())
}

enum SuccessorOutcome {
    Ready {
        turn_id: String,
        state: TurnState,
    },
    Collision {
        turn_id: String,
        start_reason: String,
        state: TurnState,
    },
}

async fn ensure_successor(
    orch: &Orchestrator,
    db: &LocalDb,
    r: &Record,
    stored_successor: Option<String>,
) -> Result<SuccessorOutcome, String> {
    let outcome = ensure_wait_resolved_successor(db, &r.run_id, &r.turn_id)
        .await
        .map_err(|e| e.to_string())?
        .ok_or_else(|| format!("suspension successor context missing for run {}", r.run_id))?;
    match outcome {
        WaitSuccessor::Ready(update) => {
            emit_successor_turn_events(db, &*orch.services.emitter, &update).await;
            if let Some(stored) = stored_successor.as_deref() {
                if stored != update.turn_id {
                    log::warn!(
                        "suspension {} recorded successor {stored} but resolved {}",
                        r.id,
                        update.turn_id
                    );
                }
            }
            let state = load_turn_state(db, &update.turn_id).await?;
            Ok(SuccessorOutcome::Ready {
                turn_id: update.turn_id,
                state,
            })
        }
        WaitSuccessor::Collision {
            turn_id,
            start_reason,
            state,
        } => Ok(SuccessorOutcome::Collision {
            turn_id,
            start_reason,
            state,
        }),
    }
}

async fn load_turn_state(db: &LocalDb, turn_id: &str) -> Result<TurnState, String> {
    let turn_id = turn_id.to_string();
    db.read(|c| {
        let turn_id = turn_id.clone();
        Box::pin(async move {
            let mut rows = c
                .query(
                    "SELECT state FROM turns WHERE id=?1 LIMIT 1",
                    params![turn_id.clone()],
                )
                .await?;
            let state = rows
                .next()
                .await?
                .ok_or_else(|| DbError::Row(format!("turn not found: {turn_id}")))?
                .text(0)?;
            state.parse::<TurnState>().map_err(DbError::Row)
        })
    })
    .await
    .map_err(|e| e.to_string())
}

async fn stored_is_error(db: &LocalDb, id: &str) -> Result<bool, String> {
    db.query_one(
        "SELECT resolution_is_error FROM agent_waits WHERE id=?1",
        params![id.to_string()],
        |row| row.i64(0),
    )
    .await
    .map(|flag| flag != 0)
    .map_err(|e| e.to_string())
}

async fn load_resolution(
    db: &LocalDb,
    id: &str,
) -> Result<Option<(String, Option<String>, Option<String>)>, String> {
    let id = id.to_string();
    db.read(|c| {
        let id = id.clone();
        Box::pin(async move {
            let mut rows = c
                .query(
                    "SELECT state,resolution_json,successor_turn_id FROM agent_waits WHERE id=?1",
                    params![id],
                )
                .await?;
            rows.next()
                .await?
                .map(|row| Ok((row.text(0)?, row.opt_text(1)?, row.opt_text(2)?)))
                .transpose()
        })
    })
    .await
    .map_err(|e| e.to_string())
}

async fn claim_continuation(db: &LocalDb, id: &str, successor: &str) -> Result<bool, String> {
    let (id, successor) = (id.to_string(), successor.to_string());
    db.write(|c| {
        let (id, successor) = (id.clone(), successor.clone());
        let [superseded, compacted] = AbandonCause::ALL.map(abandoned_result);
        Box::pin(async move {
            let owned = c
                .execute(
                    "UPDATE agent_waits SET successor_turn_id=?2 WHERE id=?1 AND state='resolving' AND (successor_turn_id IS NULL OR successor_turn_id=?2) AND (resolution_json IS NULL OR resolution_json NOT IN (?3,?4))",
                    params![id, successor, superseded, compacted],
                )
                .await?;
            Ok(owned > 0)
        })
    })
    .await
    .map_err(|e| e.to_string())
}

async fn claim_result_delivery(db: &LocalDb, id: &str) -> Result<bool, String> {
    claim_result_delivery_inner(db, id, false).await
}

async fn claim_result_delivery_inner(
    db: &LocalDb,
    id: &str,
    operator_request_outcome: bool,
) -> Result<bool, String> {
    let id = id.to_string();
    let now = chrono::Utc::now().timestamp_millis();
    let [superseded, compacted] = AbandonCause::ALL.map(abandoned_result);
    db.write(|c| {
        let (id, superseded, compacted) = (id.clone(), superseded.clone(), compacted.clone());
        Box::pin(async move {
            let claimed = c
                .execute(
                    "UPDATE agent_waits SET result_stored_at=?2 WHERE id=?1 AND result_stored_at IS NULL
                     AND (?3=0 OR (state='resolving' AND resolution_json NOT IN (?4,?5)))",
                    params![id, now, i64::from(operator_request_outcome), superseded, compacted],
                )
                .await?;
            Ok(claimed > 0)
        })
    })
    .await
    .map_err(|e| e.to_string())
}

async fn result_already_delivered(
    db: &LocalDb,
    run_id: &str,
    tool_use_id: &str,
) -> Result<bool, String> {
    let (run_id, tool_use_id) = (run_id.to_string(), tool_use_id.to_string());
    db.read(|c| {
        let (run_id, tool_use_id) = (run_id.clone(), tool_use_id.clone());
        Box::pin(async move {
            let mut rows = c
                .query(
                    "SELECT 1 FROM events WHERE run_id=?1 AND event_type='tool_result' AND json_extract(data,'$.toolUseId')=?2 LIMIT 1",
                    params![run_id, tool_use_id],
                )
                .await?;
            Ok(rows.next().await?.is_some())
        })
    })
    .await
    .map_err(|e| e.to_string())
}

async fn reclaim_interrupted_delivery(
    db: &LocalDb,
    call: &SuspendedCall,
    stale_after: Option<Duration>,
) {
    let Ok(Some(claimed_at)) = load_delivery_claim(db, &call.id).await else {
        return;
    };
    if let Some(bound) = stale_after {
        let age_ms = chrono::Utc::now().timestamp_millis() - claimed_at;
        if age_ms < bound.as_millis() as i64 {
            return;
        }
    }
    if result_already_delivered(db, &call.run_id, &call.tool_use_id)
        .await
        .unwrap_or(true)
    {
        return;
    }
    log::warn!(
        "suspension {} held a delivery claim with no result behind it; reclaimed",
        call.id
    );
    release_result_delivery(db, &call.id).await;
}

async fn load_delivery_claim(db: &LocalDb, id: &str) -> Result<Option<i64>, String> {
    let id = id.to_string();
    db.read(|c| {
        let id = id.clone();
        Box::pin(async move {
            let mut rows = c
                .query(
                    "SELECT result_stored_at FROM agent_waits WHERE id=?1",
                    params![id],
                )
                .await?;
            rows.next()
                .await?
                .map(|row| row.opt_i64(0))
                .transpose()
                .map(Option::flatten)
        })
    })
    .await
    .map_err(|e| e.to_string())
}

async fn release_result_delivery(db: &LocalDb, id: &str) {
    let owned = id.to_string();
    let released = db
        .write(|c| {
            let id = owned.clone();
            Box::pin(async move {
                c.execute(
                    "UPDATE agent_waits SET result_stored_at=NULL WHERE id=?1",
                    params![id],
                )
                .await?;
                Ok(())
            })
        })
        .await;
    if let Err(error) = released {
        log::warn!("failed to release the delivery claim for suspension {id}: {error}");
    }
}

async fn append_claimed_result<'a>(
    orch: &Orchestrator,
    db: &LocalDb,
    r: &Record,
    answer: impl Into<Answer<'a>>,
) -> Result<(), String> {
    let answer = answer.into();
    #[cfg(test)]
    if let Some(error) = tests::fail_result_append(&r.id) {
        release_result_delivery(db, &r.id).await;
        return Err(error);
    }
    if let Err(error) = crate::execution::jobs::store_tool_result_event_with_turn(
        orch,
        &r.run_id,
        &r.session_id,
        &r.tool_use_id,
        answer.text,
        answer.is_error,
        chrono::Utc::now().timestamp() as i32,
        Some(&r.turn_id),
    ) {
        release_result_delivery(db, &r.id).await;
        return Err(error);
    }
    Ok(())
}

async fn store_result_once<'a>(
    orch: &Orchestrator,
    db: &LocalDb,
    r: &Record,
    answer: impl Into<Answer<'a>>,
) -> Result<(), String> {
    if !claim_result_delivery_inner(
        db,
        &r.id,
        matches!(r.condition, Condition::OperatorRequest { .. }),
    )
    .await?
    {
        return Ok(());
    }
    let appended = append_claimed_result(orch, db, r, answer).await;
    if matches!(r.condition, Condition::OperatorRequest { .. }) {
        finish_stopped_request_delivery(orch, db, r, appended.is_ok()).await?;
    }
    appended
}

async fn finish_stopped_request_delivery(
    orch: &Orchestrator,
    db: &LocalDb,
    record: &Record,
    appended: bool,
) -> Result<(), String> {
    let Condition::OperatorRequest {
        request_id,
        contribution_id,
        settled_attempts,
    } = &record.condition
    else {
        return Ok(());
    };
    let pending = db
        .query_opt(
            "SELECT 1 FROM agent_waits WHERE id=?1 AND state='cancelled' AND resolved_at IS NULL",
            params![record.id.as_str()],
            |_| Ok(()),
        )
        .await
        .map_err(|error| error.to_string())?
        .is_some();
    if !pending {
        return Ok(());
    }
    if !appended && !result_already_delivered(db, &record.run_id, &record.tool_use_id).await? {
        crate::operator_requests::wait::hand_back(
            orch,
            &record.run_id,
            request_id,
            contribution_id.as_deref(),
            settled_attempts,
        )
        .await?;
    }
    db.execute(
        "UPDATE agent_waits SET resolved_at=?2 WHERE id=?1 AND state='cancelled' AND resolved_at IS NULL",
        params![record.id.as_str(), chrono::Utc::now().timestamp_millis()],
    )
    .await
    .map_err(|error| error.to_string())?;
    Ok(())
}

#[derive(Clone, Copy, Debug)]
pub struct Answer<'a> {
    pub(crate) text: &'a str,
    pub(crate) is_error: bool,
}

impl<'a> Answer<'a> {
    pub fn new(text: &'a str, is_error: bool) -> Self {
        Self { text, is_error }
    }
}

impl<'a> From<&'a str> for Answer<'a> {
    fn from(text: &'a str) -> Self {
        Self::new(text, false)
    }
}

impl<'a> From<&'a String> for Answer<'a> {
    fn from(text: &'a String) -> Self {
        Self::new(text, false)
    }
}

pub(crate) struct ResolverGuard {
    resolvers: Arc<std::sync::Mutex<HashSet<String>>>,
    id: String,
}

impl Drop for ResolverGuard {
    fn drop(&mut self) {
        self.resolvers
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .remove(&self.id);
    }
}

pub(crate) fn claim_resolver(orch: &Orchestrator, id: &str) -> Option<ResolverGuard> {
    let claimed = orch
        .suspension_resolvers
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
        .insert(id.to_string());
    claimed.then(|| ResolverGuard {
        resolvers: orch.suspension_resolvers.clone(),
        id: id.to_string(),
    })
}

pub fn live_resolvers(orch: &Orchestrator) -> HashSet<String> {
    orch.suspension_resolvers
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
        .clone()
}

pub struct TriggerGuard {
    triggers: Arc<std::sync::Mutex<HashSet<String>>>,
    id: String,
}

impl Drop for TriggerGuard {
    fn drop(&mut self) {
        self.triggers
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .remove(&self.id);
    }
}

pub fn claim_trigger(orch: &Orchestrator, id: &str) -> Option<TriggerGuard> {
    let claimed = orch
        .wait_triggers
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
        .insert(id.to_string());
    claimed.then(|| TriggerGuard {
        triggers: orch.wait_triggers.clone(),
        id: id.to_string(),
    })
}

pub async fn drive_resolution<'a>(
    orch: &Orchestrator,
    db: &LocalDb,
    record: &Record,
    result: impl Into<Answer<'a>>,
    replay: bool,
) {
    let result = result.into();
    let Some(guard) = claim_resolver(orch, &record.id) else {
        log::info!(
            "suspension {} already has a live resolver in this host; deferring to it",
            record.id
        );
        return;
    };
    drive_claimed(orch, db, record, result, replay, &guard).await;
}

pub(crate) async fn resolve_with_hand_back(
    db: &LocalDb,
    record: &Record,
    home: &str,
    result: &str,
) -> Result<bool, String> {
    let Condition::OperatorRequest {
        request_id,
        contribution_id,
        settled_attempts,
    } = &record.condition
    else {
        return Err("only an operator-request wait hands an outcome back".into());
    };
    let (id, request_id, contribution_id, settled, home, result) = (
        record.id.clone(),
        request_id.clone(),
        contribution_id.clone(),
        settled_attempts.clone(),
        home.to_string(),
        result.to_string(),
    );
    db.exclusive(move |c| {
        let (id, request_id, contribution_id, settled, home, result) = (
            id.clone(),
            request_id.clone(),
            contribution_id.clone(),
            settled.clone(),
            home.clone(),
            result.clone(),
        );
        Box::pin(async move {
            let before = wait_now(c, &id).await?;
            if before.as_ref().map(|(_, state, _)| state.as_str()) != Some("pending") {
                return Ok(false);
            }
            let now = chrono::Utc::now().timestamp_millis();
            cairn_db::storage::requests::hand_back_to_wake_conn(
                c,
                &request_id,
                contribution_id.as_deref(),
                Some(&home),
                &settled,
                now / 1000,
            )
            .await?;
            let changed = c
                .execute(
                    "UPDATE agent_waits SET state='resolving',resolution_json=?2,resolving_at=?3,resolution_is_error=0 WHERE id=?1 AND state='pending'",
                    params![id.as_str(), result, now],
                )
                .await?;
            moved_if_changed(c, &before, changed, "resolving").await?;
            Ok(changed > 0)
        })
    })
    .await
    .map_err(|error| error.to_string())
}

pub(crate) async fn drive_resolution_held(
    orch: &Orchestrator,
    db: &LocalDb,
    record: &Record,
    result: &str,
    guard: &ResolverGuard,
) {
    drive_claimed(orch, db, record, Answer::from(result), true, guard).await;
}

async fn drive_claimed(
    orch: &Orchestrator,
    db: &LocalDb,
    record: &Record,
    result: Answer<'_>,
    mut replay: bool,
    _guard: &ResolverGuard,
) {
    let mut backoff = RESOLVE_RETRY_INITIAL;
    let mut durable_attempts = 0;
    for attempt in 1u32.. {
        let error = match resolve(orch, db, record, result, replay).await {
            Ok(()) => return,
            Err(error) => error,
        };
        log::warn!(
            "suspension {} resolution attempt {attempt} failed: {error}",
            record.id
        );
        tokio::time::sleep(backoff).await;
        backoff = (backoff * 2).min(RESOLVE_RETRY_MAX);
        let (state, stored) = match load_resolution(db, &record.id).await {
            Ok(Some((state, stored, _))) => (state, stored),
            Ok(None) => return,
            Err(read_error) => {
                log::warn!(
                    "could not re-read suspension {} before retrying: {read_error}",
                    record.id
                );
                continue;
            }
        };
        match state.as_str() {
            "resolved" | "cancelled" => return,
            "pending" | "resolving" => {}
            other => {
                log::warn!(
                    "suspension {} has invalid resolution state {other}; not retrying",
                    record.id
                );
                return;
            }
        }
        if state == "resolving" && is_abandonment(stored.as_deref()) {
            let cause = AbandonCause::of(stored.as_deref());
            if let Err(error) =
                finish_abandonment(orch, db, &SuspendedCall::of(record), cause).await
            {
                log::warn!(
                    "could not finish abandoned suspension {}: {error}",
                    record.id
                );
            }
            return;
        }
        if settle_if_unresumable(orch, db, record).await {
            return;
        }
        if state == "pending" {
            continue;
        }
        replay = true;
        durable_attempts += 1;
        if durable_attempts >= DURABLE_RETRY_ATTEMPTS {
            log::warn!(
                "suspension {} still failing after {durable_attempts} retries of its stored result; the periodic sweep owns it now",
                record.id
            );
            return;
        }
    }
}

async fn unresumable_cause(db: &LocalDb, record: &Record) -> Option<String> {
    let job = db
        .query_opt(
            "SELECT status,current_session_id FROM jobs WHERE id=?1",
            params![record.job_id.as_str()],
            |row| Ok((row.text(0)?, row.opt_text(1)?)),
        )
        .await;
    let (status, current_session) = match job {
        Ok(Some(job)) => job,
        Ok(None) => return Some("its node no longer exists".into()),
        Err(_) => return None,
    };
    if matches!(status.as_str(), "failed" | "cancelled") {
        return Some(format!("its node's job is {status}"));
    }
    if current_session
        .as_deref()
        .is_some_and(|current| current != record.session_id)
    {
        return Some("its node has moved on to a newer session".into());
    }
    if crate::execution::jobs::current_session_refuses_turns(db, &record.job_id).await {
        return Some("its node's session is closed and cannot take another turn".into());
    }
    None
}

fn unresumable_resolution(cause: &str, stored: Option<&str>) -> String {
    serde_json::json!({
        "outcome": "cancelled",
        "error": format!("This call's wait was settled without resuming because {cause}."),
        "result": stored,
    })
    .to_string()
}

async fn settle_if_unresumable(orch: &Orchestrator, db: &LocalDb, record: &Record) -> bool {
    let Some(cause) = unresumable_cause(db, record).await else {
        return false;
    };
    let (id, now) = (record.id.clone(), chrono::Utc::now().timestamp_millis());
    let settled = db
        .write(|c| {
            let (id, cause) = (id.clone(), cause.clone());
            Box::pin(async move {
                let mut rows = c
                    .query(
                        "SELECT resolution_json FROM agent_waits WHERE id=?1",
                        params![id.clone()],
                    )
                    .await?;
                let stored = match rows.next().await? {
                    Some(row) => row.opt_text(0)?,
                    None => return Ok(false),
                };
                drop(rows);
                let before = wait_now(c, &id).await?;
                let changed = c
                    .execute(
                        "UPDATE agent_waits SET state='cancelled',resolution_json=?2,resolved_at=COALESCE(resolved_at,?3) WHERE id=?1 AND state IN ('pending','resolving')",
                        params![id.as_str(), unresumable_resolution(&cause, stored.as_deref()), now],
                    )
                    .await?;
                moved_if_changed(c, &before, changed, "cancelled").await?;
                Ok(changed > 0)
            })
        })
        .await;
    match settled {
        Ok(settled) => {
            if settled {
                log::warn!("suspension {} settled without resuming: {cause}", record.id);
                crate::execution::gates::resume_gate::review_if_gate_left_alone(
                    orch,
                    db,
                    &record.job_id,
                )
                .await;
                if let Condition::RunBatch { host: false, .. } = &record.condition {
                    crate::orchestrator::base_advance::on_branch_hold_released(
                        orch,
                        &record.job_id,
                    );
                }
            }
            settled
        }
        Err(error) => {
            log::warn!(
                "could not settle unresumable suspension {}: {error}",
                record.id
            );
            false
        }
    }
}

pub async fn reconcile(orch: &Orchestrator) {
    for db in orch.db.all_dbs().await {
        deliver_stranded_resolutions(orch, &db).await;
        match db
            .query_all(
                "SELECT id,job_id,run_id,session_id,predecessor_turn_id,tool_use_id,condition_json,deadline_ms,created_at
                 FROM agent_waits WHERE state IN ('resolved', 'cancelled') AND state='cancelled'
                 AND resolved_at IS NULL AND kind='operator_request'",
                (),
                record_from_row,
            )
            .await
        {
            Ok(stopped) => {
                for record in stopped {
                    if let Err(error) =
                        finish_stopped_request_delivery(orch, &db, &record, false).await
                    {
                        log::warn!(
                            "could not finish stopped request wait {}: {error}",
                            record.id
                        );
                    }
                }
            }
            Err(error) => log::warn!("could not load stopped request waits: {error}"),
        }
        let records = db.read(|conn| Box::pin(async move {
            let mut rows = conn.query(
                "SELECT id,job_id,run_id,session_id,predecessor_turn_id,tool_use_id,condition_json,deadline_ms,created_at,state,resolution_json,hold FROM agent_waits WHERE state IN ('pending','resolving')",
                (),
            ).await?;
            let mut found = Vec::new();
            while let Some(row) = rows.next().await? {
                found.push((record_from_row(&row)?, row.text(9)?, row.opt_text(10)?, row.opt_text(11)?.is_some()));
            }
            Ok(found)
        })).await;
        let Ok(records) = records else {
            log::warn!("failed to load pending suspensions during startup");
            continue;
        };
        for (record, row_state, stored_result, held) in records {
            if held {
                if let Err(error) = release_held_turn(&db, &record).await {
                    log::warn!(
                        "startup could not release held call {}'s turn: {error}",
                        record.id
                    );
                }
            }
            if row_state == "pending" {
                if let Condition::McpContinuation { mut state } = record.condition.clone() {
                    mcp_continuation::ensure_deadline(
                        &mut state,
                        chrono::Utc::now().timestamp_millis(),
                    );
                    if let Err(error) = mcp_continuation::store(&db, &record.id, &state).await {
                        log::warn!(
                            "startup could not normalize MCP wait {}: {error}",
                            record.id
                        );
                    }
                    reclaim_interrupted_delivery(&db, &SuspendedCall::of(&record), None).await;
                    continue;
                }
            }
            if row_state == "pending"
                && matches!(record.condition, Condition::RunBatch { host: false, .. })
            {
                reclaim_interrupted_delivery(&db, &SuspendedCall::of(&record), None).await;
                continue;
            }
            let trigger = if row_state == "pending"
                && LEVEL_TRIGGERED_KINDS.contains(&record.condition.kind())
            {
                match claim_trigger(orch, &record.id) {
                    Some(trigger) => Some(trigger),
                    None => continue,
                }
            } else {
                None
            };
            let (owned_orch, owned_db) = (orch.clone(), db.clone());
            cairn_common::task::spawn(async move {
                let _trigger = trigger;
                if row_state == "resolving" {
                    redrive_resolving(&owned_orch, &owned_db, &record, stored_result, None).await;
                    return;
                }
                let early = match &record.condition {
                    Condition::OperatorRequest { .. } => {
                        Some(resolution_after_restart(&owned_orch, &owned_db, &record).await)
                    }
                    _ => None,
                };
                let Some(guard) = claim_resolver(&owned_orch, &record.id) else {
                    return;
                };
                reclaim_interrupted_delivery(&owned_db, &SuspendedCall::of(&record), None).await;
                let result = match early {
                    Some(result) => result,
                    None => resolution_after_restart(&owned_orch, &owned_db, &record).await,
                };
                drive_claimed(
                    &owned_orch,
                    &owned_db,
                    &record,
                    Answer::from(&result),
                    true,
                    &guard,
                )
                .await;
            });
        }
    }
}

const PENDING_RUN_BATCH_WAITS: &str = "SELECT id,job_id,run_id,session_id,predecessor_turn_id,tool_use_id,condition_json,deadline_ms,created_at FROM agent_waits INDEXED BY idx_agent_waits_pending_run_batch WHERE state = 'pending' AND kind = 'run_batch'";

pub(crate) async fn pending_run_batch_waits(db: &LocalDb) -> Result<Vec<Record>, String> {
    db.query_all(PENDING_RUN_BATCH_WAITS, (), record_from_row)
        .await
        .map_err(|error| error.to_string())
}

pub async fn pending_run_batch_wait(
    db: &LocalDb,
    request_id: &str,
) -> Result<Option<Record>, String> {
    db.query_opt(
        format!(
            "{PENDING_RUN_BATCH_WAITS} AND json_extract(condition_json,'$.request_id')=?1 LIMIT 1"
        ),
        params![request_id.to_string()],
        record_from_row,
    )
    .await
    .map_err(|error| error.to_string())
}

pub(crate) async fn pending_operator_request_waits(
    db: &LocalDb,
    request_id: &str,
) -> Result<Vec<Record>, String> {
    db.query_all(
        "SELECT id,job_id,run_id,session_id,predecessor_turn_id,tool_use_id,condition_json,deadline_ms,created_at FROM agent_waits WHERE state = 'pending' AND kind = 'operator_request' AND json_extract(condition_json,'$.request_id')=?1",
        params![request_id.to_string()],
        record_from_row,
    )
    .await
    .map_err(|error| error.to_string())
}

const RESOLVING_RUN_BATCH_WAITS: &str = "SELECT id,job_id,run_id,session_id,predecessor_turn_id,tool_use_id,condition_json,deadline_ms,created_at FROM agent_waits INDEXED BY idx_agent_waits_resolving WHERE state = 'resolving' AND kind = 'run_batch'";

pub(crate) async fn active_run_batch_wait_conn(
    conn: &cairn_db::storage::TrackedConnection,
    request_id: &str,
) -> DbResult<Option<Record>> {
    for active in [PENDING_RUN_BATCH_WAITS, RESOLVING_RUN_BATCH_WAITS] {
        let sql = format!("{active} AND json_extract(condition_json,'$.request_id')=?1 LIMIT 1");
        let mut rows = conn.query(sql.as_str(), params![request_id]).await?;
        if let Some(row) = rows.next().await? {
            return record_from_row(&row).map(Some);
        }
    }
    Ok(None)
}

#[cfg(any(test, feature = "test-utils"))]
pub async fn park_for_test(db: &LocalDb, record: &Record) -> Result<bool, String> {
    insert(db, record).await
}

fn record_from_row(row: &cairn_db::turso::Row) -> DbResult<Record> {
    let condition = serde_json::from_str::<Condition>(&row.text(6)?)
        .map_err(|error| DbError::internal(error.to_string()))?;
    Ok(Record {
        id: row.text(0)?,
        job_id: row.text(1)?,
        run_id: row.text(2)?,
        session_id: row.text(3)?,
        turn_id: row.text(4)?,
        tool_use_id: row.text(5)?,
        condition,
        deadline: row.opt_i64(7)?,
        created: row.i64(8)?,
    })
}

async fn redrive_resolving(
    orch: &Orchestrator,
    db: &LocalDb,
    record: &Record,
    stored_result: Option<String>,
    stale_claim_after: Option<Duration>,
) {
    let Some(guard) = claim_resolver(orch, &record.id) else {
        return;
    };
    let call = SuspendedCall::of(record);
    reclaim_interrupted_delivery(db, &call, stale_claim_after).await;
    if is_abandonment(stored_result.as_deref()) {
        let cause = AbandonCause::of(stored_result.as_deref());
        if let Err(error) = finish_abandonment(orch, db, &call, cause).await {
            log::warn!(
                "could not finish abandoned suspension {}: {error}",
                record.id
            );
        }
        return;
    }
    let result = stored_result.unwrap_or_else(|| {
        serde_json::json!({"outcome":"error","error":"wait resolution payload missing"}).to_string()
    });
    drive_claimed(orch, db, record, Answer::from(&result), true, &guard).await;
}

pub(crate) const STUCK_AFTER: Duration = Duration::from_secs(120);

const SWEEP_INTERVAL: Duration = Duration::from_secs(30);

#[derive(Debug, Clone, Copy, PartialEq)]
pub enum StuckPhase {
    Delivering,
    Resuming,
    AwaitingContinuation,
}

#[derive(Debug, Clone, PartialEq)]
pub struct StuckResolution {
    pub job_id: String,
    pub wait_id: String,
    pub label: String,
    pub since_ms: i64,
    pub phase: StuckPhase,
}

pub async fn stuck_resolutions(
    db: &LocalDb,
    job_ids: &[String],
    now_ms: i64,
    live: &HashSet<String>,
) -> Result<Vec<StuckResolution>, String> {
    let cutoff_ms = now_ms - STUCK_AFTER.as_millis() as i64;
    let mut stuck = Vec::new();
    for job_id in job_ids {
        let rows = db
            .read(|c| {
                let job_id = job_id.clone();
                let [superseded, compacted] = AbandonCause::ALL.map(abandoned_result);
                Box::pin(async move {
                    let mut rows = c
                        .query(
                            "SELECT w.id,w.condition_json,COALESCE(w.resolving_at,w.created_at),EXISTS (SELECT 1 FROM events e WHERE e.run_id=w.run_id AND e.event_type='tool_result' AND json_extract(e.data,'$.toolUseId')=w.tool_use_id) FROM agent_waits w WHERE w.job_id=?1 AND w.state='resolving' AND COALESCE(w.resolving_at,w.created_at)<=?2 AND (w.resolution_json IS NULL OR w.resolution_json NOT IN (?3,?4)) ORDER BY 3",
                            params![job_id, cutoff_ms, superseded, compacted],
                        )
                        .await?;
                    let mut found = Vec::new();
                    while let Some(row) = rows.next().await? {
                        found.push((row.text(0)?, row.text(1)?, row.i64(2)?, row.i64(3)? != 0));
                    }
                    Ok(found)
                })
            })
            .await
            .map_err(|error| error.to_string())?;
        for (wait_id, condition_json, since_ms, delivered) in rows {
            let label = serde_json::from_str::<Condition>(&condition_json)
                .map(|condition| condition.label())
                .unwrap_or_else(|_| "suspended call".to_string());
            let phase = if !delivered {
                StuckPhase::Delivering
            } else if live.contains(&wait_id) {
                StuckPhase::AwaitingContinuation
            } else {
                StuckPhase::Resuming
            };
            stuck.push(StuckResolution {
                job_id: job_id.clone(),
                wait_id,
                label,
                since_ms,
                phase,
            });
        }
    }
    Ok(stuck)
}

#[derive(Debug, Default, PartialEq)]
pub(crate) struct SweepOutcome {
    pub(crate) redriven: usize,
    pub(crate) settled: usize,
}

pub(crate) async fn sweep_stuck_resolutions(orch: &Orchestrator) -> SweepOutcome {
    let cutoff_ms = chrono::Utc::now().timestamp_millis() - STUCK_AFTER.as_millis() as i64;
    let live = live_resolvers(orch);
    let mut outcome = SweepOutcome::default();
    for db in orch.db.all_dbs().await {
        let rows = match stale_resolving(&db, cutoff_ms).await {
            Ok(rows) => rows,
            Err(error) => {
                log::warn!("stuck-resolution sweep could not read suspensions: {error}");
                continue;
            }
        };
        for (record, stored_result) in rows {
            if live.contains(&record.id) {
                continue;
            }
            if !is_abandonment(stored_result.as_deref())
                && settle_if_unresumable(orch, &db, &record).await
            {
                outcome.settled += 1;
                continue;
            }
            let (owned_orch, owned_db) = (orch.clone(), db.clone());
            cairn_common::task::spawn(async move {
                redrive_resolving(
                    &owned_orch,
                    &owned_db,
                    &record,
                    stored_result,
                    Some(STUCK_AFTER),
                )
                .await;
            });
            outcome.redriven += 1;
        }
    }
    outcome
}

const STALE_RESOLVING_SQL: &str = "SELECT id,job_id,run_id,session_id,predecessor_turn_id,tool_use_id,condition_json,deadline_ms,created_at,resolution_json FROM agent_waits WHERE state='resolving' AND COALESCE(resolving_at,created_at)<=?1";

async fn stale_resolving(
    db: &LocalDb,
    cutoff_ms: i64,
) -> Result<Vec<(Record, Option<String>)>, String> {
    db.read(move |conn| {
        Box::pin(async move {
            let mut rows = conn.query(STALE_RESOLVING_SQL, params![cutoff_ms]).await?;
            let mut found = Vec::new();
            while let Some(row) = rows.next().await? {
                found.push((record_from_row(&row)?, row.opt_text(9)?));
            }
            Ok(found)
        })
    })
    .await
    .map_err(|error| error.to_string())
}

pub(crate) const LEVEL_TRIGGERED_KINDS: [&str; 5] =
    ["duration", "terminal", "checks", "check_requests", "batch"];

const ORPHANED_PENDING_SQL: &str = "SELECT id,job_id,run_id,session_id,predecessor_turn_id,tool_use_id,condition_json,deadline_ms,created_at FROM agent_waits WHERE state = 'pending' AND kind IN ('duration', 'terminal', 'checks', 'check_requests', 'batch') AND created_at<=?1";

pub(crate) async fn sweep_orphaned_waits(orch: &Orchestrator) -> usize {
    let cutoff_ms = chrono::Utc::now().timestamp_millis() - STUCK_AFTER.as_millis() as i64;
    let resolving = live_resolvers(orch);
    let mut rearmed = 0;
    for db in orch.db.all_dbs().await {
        let rows = match db
            .query_all(ORPHANED_PENDING_SQL, params![cutoff_ms], record_from_row)
            .await
        {
            Ok(rows) => rows,
            Err(error) => {
                log::warn!("orphaned-wait sweep could not read suspensions: {error}");
                continue;
            }
        };
        for record in rows {
            if resolving.contains(&record.id) {
                continue;
            }
            let Some(trigger) = claim_trigger(orch, &record.id) else {
                continue;
            };
            log::info!(
                "re-arming {} ({}) of job {}: pending with nothing watching it",
                record.id,
                record.condition.label(),
                record.job_id
            );
            let (owned_orch, owned_db) = (orch.clone(), db.clone());
            cairn_common::task::spawn(async move {
                let _trigger = trigger;
                let result = resolution_after_restart(&owned_orch, &owned_db, &record).await;
                drive_resolution(&owned_orch, &owned_db, &record, &result, false).await;
            });
            rearmed += 1;
        }
    }
    rearmed
}

pub(crate) fn spawn_scheduler(orch: Orchestrator) {
    adopted::start(&orch);
    crate::runs::batches::ledger::start_progress_followers(&orch);
    cairn_common::task::spawn(async move {
        let mut mcp = tokio::time::interval(mcp_continuation::SCHEDULER_INTERVAL);
        let mut sweep = tokio::time::interval(SWEEP_INTERVAL);
        sweep.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        loop {
            tokio::select! {
                _ = mcp.tick() => mcp_continuation::scheduler_tick(&orch).await,
                _ = sweep.tick() => {
                    let outcome = sweep_stuck_resolutions(&orch).await;
                    if outcome != SweepOutcome::default() {
                        log::warn!(
                            "stuck-resolution sweep re-drove {} and settled {} suspension(s)",
                            outcome.redriven,
                            outcome.settled
                        );
                    }
                    let rearmed = sweep_orphaned_waits(&orch).await;
                    if rearmed > 0 {
                        log::warn!("orphaned-wait sweep re-armed {rearmed} pending wait(s) nothing was watching");
                    }
                    crate::runs::batches::unplaced::tick(&orch).await;
                    adopted::judge_unheard(&orch).await;
                    let lost = detached::sweep_unreported(&orch).await;
                    if lost > 0 {
                        log::warn!("{lost} detached run batch(es) can no longer report and were settled as lost");
                    }
                }
            }
        }
    });
}

async fn release_held_turn(db: &LocalDb, record: &Record) -> Result<(), String> {
    let (id, turn_id) = (record.id.clone(), record.turn_id.clone());
    db.write(|c| {
        let (id, turn_id) = (id.clone(), turn_id.clone());
        Box::pin(async move {
            c.execute(
                "UPDATE agent_waits SET hold=NULL WHERE id=?1 AND hold='inline'",
                params![id.as_str()],
            )
            .await?;
            yield_turn_for_host(c, &turn_id, TurnYieldReason::Wait)
                .await
                .map_err(|e| DbError::internal(e.to_string()))?;
            Ok(())
        })
    })
    .await
    .map_err(|error| error.to_string())
}

async fn resolution_after_restart(
    orch: &Orchestrator,
    db: &Arc<LocalDb>,
    record: &Record,
) -> String {
    match &record.condition {
        Condition::McpContinuation { .. } => {
            match mcp_continuation::drive(orch.clone(), db.clone(), record.clone()).await {
                mcp_continuation::DriveOutcome::Terminal(result) => result,
                mcp_continuation::DriveOutcome::Pending => {
                    serde_json::json!({"outcome":"pending"}).to_string()
                }
            }
        }
        Condition::RunBatch { request_id, .. } => {
            adopted::host_restart_text(&detached::handle_for(orch, request_id).await)
        }
        Condition::Duration
        | Condition::Terminal { .. }
        | Condition::Checks { .. }
        | Condition::CheckRequests { .. }
        | Condition::Batch { .. } => {
            match owned_wait::trigger(orch.clone(), db.clone(), record.clone()).await {
                Ok(result) => result,
                Err(error) => serde_json::json!({"outcome":"error","error":error}).to_string(),
            }
        }
        Condition::OperatorRequest { .. } => {
            crate::operator_requests::wait::parked_trigger(orch, db, record).await
        }
        Condition::ArtifactGate { .. } => crate::execution::gates::resume_gate::trigger(db, record)
            .await
            .unwrap_or_else(|settled| settled),
    }
}

#[cfg(test)]
mod activity_tests {
    use super::*;

    #[tokio::test(flavor = "current_thread")]
    async fn wait_writers_store_the_activity_they_leave() {
        use crate::execution::queue::tests::{assert_activity, seed_project, seed_turn_job};
        let db = std::sync::Arc::new(
            cairn_core_base::storage::migrated_test_db("wait-activity.db").await,
        );
        seed_project(&db).await;
        seed_turn_job(&db, 1, "running", "yielded").await;
        db.execute_script(
            "INSERT INTO agent_waits(id,job_id,run_id,session_id,predecessor_turn_id,tool_use_id,condition_json,state,created_at,kind)
               VALUES('w','j1','r-j1','s-j1','t1','call','{\"kind\":\"duration\"}','pending',1,'duration');",
        )
        .await
        .unwrap();
        crate::execution::queue::tests::seed_stored_status(&db).await;
        assert_activity(&db, "e1", "active", "seeding").await;

        let store = |condition: Condition| {
            let db = db.clone();
            async move {
                let columns = ConditionColumns::of(&condition, None).unwrap();
                db.write(move |conn| {
                    let columns = columns.clone();
                    Box::pin(async move { store_columns_conn(conn, "w", &columns, None).await })
                })
                .await
                .unwrap()
            }
        };
        let person = Condition::OperatorRequest {
            request_id: "request".into(),
            contribution_id: None,
            settled_attempts: Vec::new(),
        };
        assert!(store(person.clone()).await);
        assert_activity(&db, "e1", "dormant", "conversion to a person's wait").await;
        assert!(store(Condition::Duration).await);
        assert_activity(&db, "e1", "active", "conversion back to a timer").await;
        assert!(store(person).await);
        assert_activity(&db, "e1", "dormant", "conversion to a person's wait again").await;

        assert!(mark_abandoned(&db, "w", AbandonCause::Superseded)
            .await
            .unwrap());
        assert_activity(&db, "e1", "active", "abandonment (resolving)").await;
        cancel_abandoned(&db, "w", AbandonCause::Superseded)
            .await
            .unwrap();
        assert_activity(&db, "e1", "dormant", "cancel the abandoned wait").await;
    }
}

#[cfg(any(test, feature = "test-utils"))]
#[cfg_attr(not(test), allow(unused_imports, dead_code))]
pub mod testing {
    use super::*;

    pub fn start_adopted_batch_polling(orch: &Orchestrator) {
        crate::runs::batches::adopted::start(orch);
    }

    pub fn opened_check_wave_count(orch: &Orchestrator) -> u64 {
        orch.lane_claims.waves_opened_for_test()
    }

    pub async fn settle_adopted_result(
        orch: &Orchestrator,
        request_id: &str,
        persisted: &PersistedSettlement,
        started_ms: i64,
        outcome: CellOutcome,
        machine: &str,
    ) -> (String, String) {
        crate::runs::batches::settlement::settle_adopted_result(
            orch, request_id, persisted, started_ms, outcome, machine,
        )
        .await
    }

    use crate::runs::batches::PersistedSettlement;
    use cairn_common::executor_protocol::CellOutcome;
    use cairn_common::executor_protocol::ExecutorMessage;
    use cairn_common::executor_protocol::MutationDelta;
    use cairn_common::executor_protocol::ProcessBatchItemOutcome;
    use cairn_core_base::db::DbState;
    use tokio::sync::mpsc::UnboundedReceiver;

    use cairn_core_base::services::testing::CapturingEmitter;

    use crate::messages::delivery::MessageRef;

    use cairn_core_base::services::testing::TestServicesBuilder;
    use cairn_core_base::storage::SearchIndex;

    pub async fn durable_env() -> (Orchestrator, Record, Condition) {
        let (orch, record, _) = durable_env_capturing().await;
        (orch, record, Condition::Duration)
    }

    pub struct SharedCapturingEmitter(Arc<CapturingEmitter>);

    impl cairn_core_base::services::EventEmitter for SharedCapturingEmitter {
        fn emit(&self, event: &str, payload: serde_json::Value) -> Result<(), String> {
            self.0.emit(event, payload)
        }

        fn emit_empty(&self, event: &str) -> Result<(), String> {
            self.0.emit_empty(event)
        }
    }

    pub async fn durable_env_capturing() -> (Orchestrator, Record, Arc<CapturingEmitter>) {
        let root = tempfile::tempdir().unwrap().keep();
        let local = LocalDb::open_migrated_for_test(root.join("test.db"))
            .await
            .unwrap();
        for sql in [
            "INSERT INTO workspaces (id,name,created_at,updated_at) VALUES ('w','W',1,1)",
            "INSERT INTO projects (id,workspace_id,name,key,repo_path,created_at,updated_at) VALUES ('p','w','P','prj','/tmp/p',1,1)",
            "INSERT INTO issues (id,project_id,number,title,status,created_at,updated_at) VALUES ('i','p',1,'T','active',1,1)",
            "INSERT INTO executions (id,recipe_id,issue_id,project_id,status,started_at,seq) VALUES ('e','recipe','i','p','running',1,1)",
            "INSERT INTO jobs (id,execution_id,issue_id,project_id,node_name,status,created_at,updated_at,uri_segment) VALUES ('job-1','e','i','p','Builder','running',1,1,'builder')",
            "INSERT INTO sessions (id,job_id,status,backend_id,created_at,updated_at) VALUES ('session-1','job-1','open','handle-1',1,1)",
            "INSERT INTO runs (id,issue_id,project_id,job_id,status,session_id,created_at,updated_at) VALUES ('run-1','i','p','job-1','live','session-1',1,1)",
            "INSERT INTO turns (id,session_id,run_id,job_id,sequence,state,start_reason,created_at,updated_at) VALUES ('pred-turn','session-1','run-1','job-1',1,'running','initial',1,1)",
            "UPDATE jobs SET current_session_id='session-1', current_turn_id='pred-turn' WHERE id='job-1'",
        ] {
            local.execute(sql, ()).await.unwrap();
        }
        let search = Arc::new(SearchIndex::open_or_create(root.join("search")).unwrap());
        let emitter = Arc::new(CapturingEmitter::new());
        let orch = Orchestrator::builder(
            Arc::new(DbState::new(Arc::new(local), search)),
            Arc::new(
                TestServicesBuilder::new()
                    .with_emitter(SharedCapturingEmitter(emitter.clone()))
                    .build(),
            ),
            root,
            crate::surface_testing::surface_ports(),
        )
        .build();
        let now = chrono::Utc::now().timestamp_millis();
        let record = Record {
            id: "wait-1".into(),
            job_id: "job-1".into(),
            run_id: "run-1".into(),
            session_id: "session-1".into(),
            turn_id: "pred-turn".into(),
            tool_use_id: "tool-1".into(),
            condition: Condition::Duration,
            deadline: Some(now - 1000),
            created: now,
        };
        (orch, record, emitter)
    }

    #[cfg(test)]
    pub(crate) async fn supersede_test_batch(orch: &Orchestrator, record: &Record) {
        supersede_abandoned(orch, &orch.db.local, record)
            .await
            .unwrap();
    }

    pub fn run_batch_record(base: &Record, commits: bool) -> Record {
        Record {
            condition: run_batch_condition(commits, None),
            deadline: None,
            ..base.clone()
        }
    }

    pub fn run_batch_condition(commits: bool, label: Option<&str>) -> Condition {
        Condition::RunBatch {
            request_id: "request-1".into(),
            commits,
            label: label.map(str::to_string),
            host: false,
            identity: None,
            verdict_only: false,
            settlement: None,
            bound: None,
        }
    }

    pub fn register_warm(orch: &Orchestrator) {
        register_warm_for(orch, "run-1", "session-1");
    }

    pub fn register_warm_for(orch: &Orchestrator, run_id: &str, session_id: &str) {
        let mut processes = orch.process_state.processes.lock().unwrap();
        let child = Arc::new(std::sync::Mutex::new(None));
        let stdin = Arc::new(std::sync::Mutex::new(Some(
            cairn_models::session::claude::ClaudeControl::boxed(Box::new(Vec::<u8>::new())),
        )));
        let mut handle = crate::agent_process::process::RunHandle::new(
            child,
            stdin,
            Some(session_id.to_string()),
            Some("job-1".to_string()),
        );
        handle.transition_to_warm();
        processes.register(run_id.to_string(), handle);
    }

    pub async fn wait_state(orch: &Orchestrator) -> String {
        orch.db
            .local
            .query_one("SELECT state FROM agent_waits WHERE id='wait-1'", (), |r| {
                r.text(0)
            })
            .await
            .unwrap()
    }

    pub async fn wait_resolved_turns(orch: &Orchestrator) -> Vec<(String, String)> {
        orch.db
            .local
            .read(|c| {
                Box::pin(async move {
                    let mut rows = c
                        .query(
                            "SELECT id,state FROM turns WHERE start_reason='wait_resolved' ORDER BY sequence",
                            (),
                        )
                        .await?;
                    let mut v = Vec::new();
                    while let Some(r) = rows.next().await? {
                        v.push((r.text(0)?, r.text(1)?));
                    }
                    Ok(v)
                })
            })
            .await
            .unwrap()
    }

    pub async fn tool_result_count(orch: &Orchestrator) -> i64 {
        orch.db
            .local
            .query_one(
                "SELECT COUNT(*) FROM events WHERE event_type='tool_result'",
                (),
                |r| r.i64(0),
            )
            .await
            .unwrap()
    }

    pub async fn await_wait_state(orch: &Orchestrator, id: &str, state: &str) {
        for _ in 0..400 {
            if wait_row(orch, id).await.0 == state {
                return;
            }
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
        panic!(
            "wait {id} never reached {state}; it is {}",
            wait_row(orch, id).await.0
        );
    }

    pub async fn wait_row(orch: &Orchestrator, id: &str) -> (String, Option<String>, Option<i64>) {
        let id = id.to_string();
        orch.db
            .local
            .query_one(
                "SELECT state,resolution_json,result_stored_at FROM agent_waits WHERE id=?1",
                (id,),
                |r| Ok((r.text(0)?, r.opt_text(1)?, r.opt_i64(2)?)),
            )
            .await
            .unwrap()
    }

    pub async fn tool_results(orch: &Orchestrator) -> Vec<(Option<String>, String)> {
        orch.db
            .local
            .read(|c| {
                Box::pin(async move {
                    let mut rows = c
                        .query(
                            "SELECT turn_id,data FROM events WHERE event_type='tool_result' ORDER BY sequence",
                            (),
                        )
                        .await?;
                    let mut v = Vec::new();
                    while let Some(r) = rows.next().await? {
                        v.push((r.opt_text(0)?, r.text(1)?));
                    }
                    Ok(v)
                })
            })
            .await
            .unwrap()
    }

    pub fn parked(condition: Condition, tool_use_id: &str, resolution: Option<&str>) -> ParkedCall {
        ParkedCall {
            condition,
            tool_use_id: tool_use_id.into(),
            resolution: resolution.map(str::to_string),
        }
    }

    pub async fn seed_direct(orch: &Orchestrator, urgency: &str) -> MessageRef {
        orch.db
            .local
            .execute(
                "INSERT INTO messages (id, channel_type, sender_name, content, created_at, urgency, wake_cause)
                 VALUES ('msg-1', 'direct', 'cairn://p/prj/1/1/coordinator', 'stop waiting, the plan changed', 1, ?1, 'addressed')",
                (urgency.to_string(),),
            )
            .await
            .unwrap();
        orch.db
            .local
            .execute(
                "INSERT INTO message_recipients (message_id, position, recipient_job_id, recipient_run_id, created_at)
                 VALUES ('msg-1', 0, 'job-1', 'run-1', 1)",
                (),
            )
            .await
            .unwrap();
        crate::orchestrator::attention_push::push(
            &orch.db.local,
            "job-1",
            "cairn://p/prj/1/1/builder",
            if urgency == "interrupt" {
                crate::orchestrator::attention_push::Wake::Interrupt
            } else {
                crate::orchestrator::attention_push::Wake::Wake
            },
            crate::orchestrator::attention_push::Boundary::Event,
            "direct:msg-1",
        )
        .await
        .unwrap();
        MessageRef {
            from: "cairn://p/prj/1/1/coordinator".into(),
            message_id: "msg-1".into(),
        }
    }

    pub async fn seed_system_direct(
        orch: &Orchestrator,
        id: &str,
        wake: crate::orchestrator::attention_push::Wake,
        content: &str,
    ) {
        orch.db
            .local
            .execute(
                "INSERT INTO messages (id, channel_type, sender_name, content, created_at, urgency, wake_cause)
                 VALUES (?1, 'direct', 'system', ?2, 1, 'queue', 'system')",
                (id.to_string(), content.to_string()),
            )
            .await
            .unwrap();
        orch.db
            .local
            .execute(
                "INSERT INTO message_recipients (message_id, position, recipient_job_id, recipient_run_id, created_at)
                 VALUES (?1, 0, 'job-1', 'run-1', 1)",
                (id.to_string(),),
            )
            .await
            .unwrap();
        seed_push(orch, &format!("direct:{id}"), wake).await;
    }

    pub async fn seed_push(
        orch: &Orchestrator,
        key: &str,
        wake: crate::orchestrator::attention_push::Wake,
    ) {
        crate::orchestrator::attention_push::push(
            &orch.db.local,
            "job-1",
            "cairn://p/prj/1/1/builder",
            wake,
            crate::orchestrator::attention_push::Boundary::Event,
            key,
        )
        .await
        .unwrap();
    }

    pub async fn direct_push_delivered(orch: &Orchestrator) -> bool {
        orch.db
            .local
            .query_opt_text(
                "SELECT delivered_event_id FROM attention_pushes WHERE key = 'direct:msg-1'",
                (),
            )
            .await
            .unwrap()
            .is_some()
    }

    pub fn ten_minute_wait(base: Record) -> Record {
        Record {
            deadline: Some(chrono::Utc::now().timestamp_millis() + 600_000),
            ..base
        }
    }

    pub fn completed(orch: &Orchestrator, body: &str, delta: Option<&str>) -> CellOutcome {
        let items: Vec<ProcessBatchItemOutcome> = serde_json::from_value(serde_json::json!([{
            "header": "$ echo",
            "body": body,
            "succeeded": true,
            "suspended": false,
            "exitCode": 0,
            "startedAtUnixMs": 1,
            "finishedAtUnixMs": 2,
            "durationMs": 1
        }]))
        .unwrap();
        CellOutcome::Completed {
            request_id: "request-1".into(),
            attempt_id: "attempt-1".into(),
            exit_code: Some(0),
            output: serde_json::to_string(&items).unwrap(),
            timed_out: false,
            metadata: orch.fleet.execution_meta_for_test(),
            mutation_delta: delta.map(|commit| {
                Box::new(MutationDelta {
                    base_commit: "b".repeat(40),
                    delta_commit: commit.into(),
                    upload_receipt: None,
                })
            }),
            sandbox_denials: Vec::new(),
            tracked_modifications: None,
            node_scratch: None,
        }
    }

    pub fn result(outcome: CellOutcome) -> ExecutorMessage {
        ExecutorMessage::Result {
            request_id: "request-1".into(),
            attempt_id: "attempt-1".into(),
            outcome,
        }
    }

    pub fn with_settlement(record: &mut Record, settlement: PersistedSettlement) {
        if let Condition::RunBatch {
            settlement: slot, ..
        } = &mut record.condition
        {
            *slot = Some(Box::new(settlement));
        }
    }

    pub async fn next_frame(
        frames: &mut UnboundedReceiver<ExecutorMessage>,
        wanted: fn(&ExecutorMessage) -> bool,
    ) -> ExecutorMessage {
        loop {
            let frame = tokio::time::timeout(Duration::from_secs(10), frames.recv())
                .await
                .expect("the runner sends the frame")
                .expect("the machine's link is open");
            if wanted(&frame) {
                return frame;
            }
        }
    }

    pub fn is_ack(frame: &ExecutorMessage) -> bool {
        matches!(frame, ExecutorMessage::ResultAck { .. })
    }

    pub async fn adopted_state(orch: &Orchestrator) -> Option<String> {
        orch.db
            .local
            .query_opt(
                "SELECT state FROM run_batch_adopted_outcomes WHERE request_id='request-1'",
                (),
                |r| r.text(0),
            )
            .await
            .unwrap()
    }

    pub async fn resolution(orch: &Orchestrator) -> String {
        for _ in 0..400 {
            if wait_state(orch).await == "resolved" {
                break;
            }
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
        assert_eq!(wait_state(orch).await, "resolved");
        orch.db
            .local
            .query_one(
                "SELECT resolution_json FROM agent_waits WHERE id='wait-1'",
                (),
                |r| r.text(0),
            )
            .await
            .unwrap()
    }

    pub async fn park_record(orch: &Orchestrator, record: &Record) {
        register_warm(orch);
        insert(&orch.db.local, record).await.unwrap();
        reconcile(orch).await;
        assert_eq!(wait_state(orch).await, "pending");
    }
}

#[cfg(test)]
mod tests {
    pub use super::testing::*;
    use super::*;

    use crate::execution::jobs::continue_job_impl;
    use crate::gateway::{
        McpCallOutcome, McpGateway, McpResourceDef, McpTaskOutcome, McpToolCallResult,
        McpToolCatalog,
    };
    use cairn_core_base::services::testing::CapturingEmitter;

    use async_trait::async_trait;
    use std::collections::VecDeque;
    use std::sync::atomic::{AtomicBool, Ordering};
    use std::sync::Mutex;
    fn turn_changes(emitter: &CapturingEmitter) -> Vec<serde_json::Value> {
        emitter
            .events_named("db-change")
            .into_iter()
            .filter(|payload| payload.get("table").and_then(|t| t.as_str()) == Some("turns"))
            .collect()
    }
    #[test]
    fn only_commit_authority_holds_a_tree_batchs_branch() {
        for commits in [false, true] {
            for host in [false, true] {
                for verdict_only in [false, true] {
                    let condition: Condition = serde_json::from_value(serde_json::json!({
                        "kind": "run_batch",
                        "request_id": "capability-table",
                        "commits": commits,
                        "host": host,
                        "verdict_only": verdict_only,
                    }))
                    .unwrap();
                    assert_eq!(
                        condition.holds_branch(),
                        commits && !host,
                        "commits={commits}, host={host}, verdict_only={verdict_only}"
                    );
                }
            }
        }
        let legacy: Condition = serde_json::from_str(
            r#"{"kind":"run_batch","request_id":"legacy-commit","commits":true}"#,
        )
        .unwrap();
        assert!(legacy.holds_branch(), "legacy committing rows fail closed");
    }
    fn ownership_test_run_batch_record(mut record: Record) -> Record {
        record.condition = Condition::RunBatch {
            request_id: "request".to_string(),
            commits: false,
            label: None,
            host: false,
            identity: None,
            verdict_only: false,
            settlement: None,
            bound: None,
        };
        record
    }
    async fn seed_pending_permission(db: &LocalDb, record: &Record) {
        let record = record.clone();
        db.write(|conn| {
            let record = record.clone();
            Box::pin(async move {
                conn.execute(
                    "INSERT INTO permission_requests(id,run_id,job_id,tool_use_id,tool_name,tool_input,status,created_at,turn_id) VALUES(?1,?2,?3,?4,'run','{}','pending',?5,?6)",
                    params![
                        format!("permission-{}", record.id),
                        record.run_id,
                        record.job_id,
                        record.tool_use_id,
                        chrono::Utc::now().timestamp() as i32,
                        record.turn_id,
                    ],
                )
                .await?;
                Ok(())
            })
        })
        .await
        .unwrap();
    }
    async fn active_wait_count_for_call(db: &LocalDb, record: &Record) -> i64 {
        let (run_id, tool_use_id) = (record.run_id.clone(), record.tool_use_id.clone());
        db.read(|conn| {
            Box::pin(async move {
                let mut rows = conn
                    .query(
                        "SELECT COUNT(*) FROM agent_waits WHERE run_id=?1 AND tool_use_id=?2 AND state IN ('pending','resolving')",
                        params![run_id, tool_use_id],
                    )
                    .await?;
                rows.next().await?.unwrap().i64(0)
            })
        })
        .await
        .unwrap()
    }
    #[tokio::test]
    async fn run_batch_handoff_is_not_published_without_a_confirmed_goal_pause() {
        let (orch, record, _) = durable_env().await;
        let record = run_batch_record(&record, false);
        let (stdin, requests, _) = crate::backends::codex::scripted_owned_goal_stdin_for_test(
            "native-thread",
            "provider-predecessor",
            vec![
                owned_goal_reply("active"),
                Ok(serde_json::Value::Null),
                owned_goal_reply("active"),
                owned_goal_reply("active"),
                owned_goal_reply("active"),
            ],
        );
        let mut handle = crate::agent_process::process::RunHandle::new(
            Arc::new(std::sync::Mutex::new(None)),
            Arc::new(std::sync::Mutex::new(Some(stdin))),
            Some("session-1".to_string()),
            Some("job-1".to_string()),
        );
        handle.backend = Some("codex".to_string());
        handle.begin_turn("pred-turn");
        orch.process_state
            .processes
            .lock()
            .unwrap()
            .register("run-1".to_string(), handle);

        match suspend(&orch, &orch.db.local, &record).await {
            Ok(_) => panic!("an unconfirmed provider pause must fail closed"),
            Err(error) => error,
        };
        assert_eq!(active_wait_count_for_call(&orch.db.local, &record).await, 0);
        assert_eq!(turn_state_of(&orch, "pred-turn").await, "running");
        let sent = requests.lock().unwrap();
        assert_eq!(sent.len(), 5);
        assert_eq!(sent[0]["method"], "thread/goal/get");
        assert_eq!(sent[1]["method"], "thread/goal/set");
        assert_eq!(sent[2]["method"], "thread/goal/get");
        assert_eq!(sent[3]["method"], "thread/goal/get");
        assert_eq!(sent[4]["method"], "thread/goal/set");
        assert_eq!(sent[4]["params"]["status"], "active");
        assert!(sent
            .iter()
            .all(|request| request["method"] != "turn/interrupt"));
    }
    #[tokio::test]
    async fn durable_wait_without_a_provider_process_still_establishes_the_park() {
        let (orch, record, _) = durable_env().await;
        let record = run_batch_record(&record, false);

        let _handoff = suspend(&orch, &orch.db.local, &record)
            .await
            .expect("a missing provider process has no native continuation to fence");

        assert_eq!(wait_state(&orch).await, "pending");
        assert_eq!(turn_state_of(&orch, "pred-turn").await, "yielded");
    }
    #[tokio::test]
    async fn durable_wait_without_provider_stdin_still_establishes_the_park() {
        let (orch, record, _) = durable_env().await;
        let record = run_batch_record(&record, false);
        let mut handle = crate::agent_process::process::RunHandle::new(
            Arc::new(std::sync::Mutex::new(None)),
            Arc::new(std::sync::Mutex::new(None)),
            Some("session-1".to_string()),
            Some("job-1".to_string()),
        );
        handle.backend = Some("codex".to_string());
        handle.begin_turn("pred-turn");
        orch.process_state
            .processes
            .lock()
            .unwrap()
            .register("run-1".to_string(), handle);

        let _handoff = suspend(&orch, &orch.db.local, &record)
            .await
            .expect("a process without stdin has no native continuation to fence");

        assert_eq!(wait_state(&orch).await, "pending");
        assert_eq!(turn_state_of(&orch, "pred-turn").await, "yielded");
    }
    #[tokio::test]
    async fn permission_first_refuses_a_second_outer_run_batch_owner() {
        let (orch, record, _) = durable_env().await;
        let record = ownership_test_run_batch_record(record);
        seed_pending_permission(&orch.db.local, &record).await;

        assert!(insert(&orch.db.local, &record).await.is_err());
        assert_eq!(active_wait_count_for_call(&orch.db.local, &record).await, 0);
    }
    #[tokio::test]
    async fn permission_owner_rejects_run_batch_before_native_goal_pause() {
        let (orch, record, _) = durable_env().await;
        let record = ownership_test_run_batch_record(record);
        seed_pending_permission(&orch.db.local, &record).await;
        let (stdin, requests, _) = crate::backends::codex::scripted_durable_wait_stdin_for_test(
            "native-thread",
            "provider-predecessor",
        );
        let mut handle = crate::agent_process::process::RunHandle::new(
            Arc::new(std::sync::Mutex::new(None)),
            Arc::new(std::sync::Mutex::new(Some(stdin))),
            Some("session-1".to_string()),
            Some("job-1".to_string()),
        );
        handle.backend = Some("codex".to_string());
        handle.begin_turn("pred-turn");
        orch.process_state
            .processes
            .lock()
            .unwrap()
            .register("run-1".to_string(), handle);

        assert!(suspend(&orch, &orch.db.local, &record).await.is_err());
        assert_eq!(active_wait_count_for_call(&orch.db.local, &record).await, 0);
        assert_eq!(turn_state_of(&orch, "pred-turn").await, "running");
        assert!(
            requests.lock().unwrap().is_empty(),
            "permission ownership must be decided before the native goal is read or changed"
        );
    }
    #[tokio::test]
    async fn failed_insert_restores_the_native_goals_prior_status() {
        let (orch, record, _) = durable_env().await;
        let record = run_batch_record(&record, false);
        let condition = serde_json::to_string(&Condition::Duration).unwrap();
        orch.db
            .local
            .execute(
                "INSERT INTO agent_waits(id,job_id,run_id,session_id,predecessor_turn_id,tool_use_id,condition_json,state,created_at) VALUES(?1,?2,?3,?4,?5,'different-tool',?6,'resolved',?7)",
                params![
                    record.id.as_str(),
                    record.job_id.as_str(),
                    record.run_id.as_str(),
                    record.session_id.as_str(),
                    record.turn_id.as_str(),
                    condition,
                    record.created,
                ],
            )
            .await
            .unwrap();
        let (stdin, requests, _) =
            crate::backends::codex::scripted_durable_wait_rollback_stdin_for_test(
                "native-thread",
                "provider-predecessor",
            );
        let mut handle = crate::agent_process::process::RunHandle::new(
            Arc::new(std::sync::Mutex::new(None)),
            Arc::new(std::sync::Mutex::new(Some(stdin))),
            Some("session-1".to_string()),
            Some("job-1".to_string()),
        );
        handle.backend = Some("codex".to_string());
        handle.begin_turn("pred-turn");
        orch.process_state
            .processes
            .lock()
            .unwrap()
            .register("run-1".to_string(), handle);

        assert!(suspend(&orch, &orch.db.local, &record).await.is_err());
        assert_eq!(turn_state_of(&orch, "pred-turn").await, "running");
        let sent = requests.lock().unwrap();
        assert_eq!(sent.len(), 4);
        assert_eq!(sent[0]["method"], "thread/goal/get");
        assert_eq!(sent[1]["params"]["status"], "paused");
        assert_eq!(sent[2]["method"], "thread/goal/get");
        assert_eq!(sent[3]["params"]["status"], "active");
    }
    #[derive(Debug, PartialEq)]
    struct OwnershipSnapshot {
        state: String,
        resolution: Option<String>,
        resolved_at: Option<i64>,
        successor_turn_id: Option<String>,
        result_stored_at: Option<i64>,
    }
    async fn ownership_snapshot(db: &LocalDb, id: &str) -> OwnershipSnapshot {
        let id = id.to_string();
        db.query_one(
            "SELECT state,resolution_json,resolved_at,successor_turn_id,result_stored_at \
             FROM agent_waits WHERE id=?1",
            params![id],
            |row| {
                Ok(OwnershipSnapshot {
                    state: row.text(0)?,
                    resolution: row.opt_text(1)?,
                    resolved_at: row.opt_i64(2)?,
                    successor_turn_id: row.opt_text(3)?,
                    result_stored_at: row.opt_i64(4)?,
                })
            },
        )
        .await
        .unwrap()
    }
    async fn relinquish(db: &LocalDb, record: &Record) -> DbResult<RelinquishOutcome> {
        let (run_id, tool_use_id) = (record.run_id.clone(), record.tool_use_id.clone());
        db.write(|conn| {
            let (run_id, tool_use_id) = (run_id.clone(), tool_use_id.clone());
            Box::pin(async move { relinquish_to_inner_wait(conn, &run_id, &tool_use_id).await })
        })
        .await
    }
    async fn queue_deferred_replay(orch: &Orchestrator) {
        let db = &orch.db.local;
        let repo = orch.config_dir.join("repo");
        let store = cairn_core_base::jj::project_store_dir(&orch.config_dir, &repo);
        std::fs::create_dir_all(&store).unwrap();
        db.execute(
            "UPDATE projects SET repo_path=?1 WHERE id='p'",
            (repo.to_string_lossy().into_owned(),),
        )
        .await
        .unwrap();
        db.execute("UPDATE jobs SET branch='agent/held' WHERE id='job-1'", ())
            .await
            .unwrap();
        let request = crate::orchestrator::conflict_session::queue_replay_request(
            db,
            "p",
            &store,
            "main",
            "0000",
            "agent/held",
            None,
            false,
            None,
        )
        .await
        .unwrap();
        db.execute(
            "UPDATE jj_reconcile_items SET replay_resolution='unreadable' WHERE replay_request_id=?1",
            (request.id.clone(),),
        )
        .await
        .unwrap();
    }
    async fn deferred_replays(db: &LocalDb) -> usize {
        crate::orchestrator::conflict_session::list_pending_replay_requests(db)
            .await
            .unwrap()
            .len()
    }
    async fn await_deferred_replay_served(db: &LocalDb, exit: &str) {
        let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(10);
        while deferred_replays(db).await > 0 {
            assert!(
                tokio::time::Instant::now() < deadline,
                "{exit} never served the replay deferred behind the batch"
            );
            tokio::time::sleep(std::time::Duration::from_millis(20)).await;
        }
    }
    #[tokio::test(flavor = "multi_thread")]
    async fn a_held_batchs_answer_serves_the_replay_deferred_behind_it() {
        for transferred in [false, true] {
            let (orch, base, _) = durable_env().await;
            let db = &orch.db.local;
            queue_deferred_replay(&orch).await;
            let held = run_batch_record(&base, true);
            assert!(held.condition.holds_branch());
            insert_as(db, &held, Establish::Hold).await.unwrap();
            let expected = if transferred {
                assert_eq!(
                    relinquish(db, &held).await.unwrap(),
                    RelinquishOutcome::Transferred
                );
                HeldDelivery::Gone
            } else {
                HeldDelivery::Delivered
            };

            assert_eq!(
                deliver_held_inline(&orch, db, &held).await.unwrap(),
                expected
            );
            await_deferred_replay_served(db, &format!("the answer (transferred: {transferred})"))
                .await;
        }
    }
    #[derive(Clone, Copy, Debug)]
    enum AbandonmentExit {
        StartupRedrive,
    }
    async fn finishing_an_abandonment_serves_the_deferred_replay(exit: AbandonmentExit) {
        let (orch, base, _) = durable_env().await;
        let db = &orch.db.local;
        queue_deferred_replay(&orch).await;
        let held = run_batch_record(&base, true);
        insert(db, &held).await.unwrap();
        let first = match exit {
            AbandonmentExit::StartupRedrive => AbandonCause::OperatorCompact,
        };
        assert!(mark_abandoned(db, &held.id, first).await.unwrap());
        assert!(
            crate::orchestrator::base_advance::inflight_run_batch_on_branch(
                db,
                "job-1",
                "agent/held",
            )
            .await
            .unwrap()
            .is_some(),
            "the running batch holds while abandonment is unfinished"
        );
        db.execute(
            "UPDATE run_batch_detached SET state='settled', settled_ms=1 WHERE request_id='request-1' AND state='running'",
            (),
        )
        .await
        .unwrap();
        let holder = || async {
            crate::orchestrator::base_advance::inflight_run_batch_on_branch(
                db,
                "job-1",
                "agent/held",
            )
            .await
            .unwrap()
        };
        assert!(
            holder().await.is_none(),
            "the canonical settled batch suppresses its stale abandoned wait"
        );
        assert_eq!(deferred_replays(db).await, 1);

        match exit {
            AbandonmentExit::StartupRedrive => reconcile(&orch).await,
        }

        await_deferred_replay_served(db, &format!("{exit:?}")).await;
        assert_eq!(ownership_snapshot(db, &held.id).await.state, "cancelled");
        assert!(
            holder().await.is_none(),
            "nothing holds the branch once the abandonment is finished"
        );
    }
    #[tokio::test(flavor = "multi_thread")]
    async fn the_startup_redrive_of_an_abandonment_serves_the_deferred_replay() {
        finishing_an_abandonment_serves_the_deferred_replay(AbandonmentExit::StartupRedrive).await;
    }
    #[tokio::test]
    async fn relinquish_resolves_one_pending_owner_once_without_result_or_successor() {
        let (orch, record, _) = durable_env().await;
        let record = ownership_test_run_batch_record(record);
        insert(&orch.db.local, &record).await.unwrap();

        assert_eq!(
            relinquish(&orch.db.local, &record).await.unwrap(),
            RelinquishOutcome::Transferred
        );
        let transferred = ownership_snapshot(&orch.db.local, &record.id).await;
        assert_eq!(transferred.state, "resolved");
        assert_eq!(
            transferred.resolution.as_deref(),
            Some(r#"{"outcome":"transferred_to_inner_wait"}"#)
        );
        assert!(transferred.resolved_at.is_some());
        assert!(transferred.successor_turn_id.is_none());
        assert!(transferred.result_stored_at.is_none());

        assert_eq!(
            relinquish(&orch.db.local, &record).await.unwrap(),
            RelinquishOutcome::AlreadyClaimed
        );
        assert_eq!(
            ownership_snapshot(&orch.db.local, &record.id).await,
            transferred,
            "an idempotent retry must not rewrite the resolution timestamp"
        );
    }
    #[tokio::test]
    async fn relinquish_refuses_claimed_or_result_bearing_owners() {
        for (state, successor, result_stored_at) in [
            ("resolving", None, None),
            ("pending", Some("pred-turn"), None),
            ("pending", None, Some(123_i64)),
        ] {
            let (orch, mut record, _) = durable_env().await;
            record.id = format!(
                "wait-{state}-{}-{}",
                successor.is_some(),
                result_stored_at.is_some()
            );
            let record = ownership_test_run_batch_record(record);
            insert(&orch.db.local, &record).await.unwrap();
            orch.db
                .local
                .execute(
                    "UPDATE agent_waits SET state=?2,successor_turn_id=?3,result_stored_at=?4 \
                     WHERE id=?1",
                    params![record.id.as_str(), state, successor, result_stored_at],
                )
                .await
                .unwrap();
            let before = ownership_snapshot(&orch.db.local, &record.id).await;

            assert_eq!(
                relinquish(&orch.db.local, &record).await.unwrap(),
                RelinquishOutcome::AlreadyClaimed
            );
            assert_eq!(ownership_snapshot(&orch.db.local, &record.id).await, before);
        }
    }
    #[tokio::test]
    async fn relinquish_reports_an_absent_outer_owner() {
        let (orch, record, _) = durable_env().await;
        assert_eq!(
            relinquish(&orch.db.local, &record).await.unwrap(),
            RelinquishOutcome::Absent
        );
    }
    #[tokio::test]
    async fn relinquish_propagates_database_failure() {
        let root = tempfile::tempdir().unwrap();
        let db = LocalDb::open(root.path().join("unmigrated.db"))
            .await
            .unwrap();
        db.write(|conn| {
            Box::pin(
                async move { relinquish_to_inner_wait(conn, "missing-run", "missing-tool").await },
            )
        })
        .await
        .unwrap_err();
    }
    fn sibling_record(base: &Record) -> Record {
        Record {
            id: "wait-2".into(),
            tool_use_id: "tool-2".into(),
            ..base.clone()
        }
    }
    #[tokio::test]
    async fn a_pending_batch_wait_rearms_after_a_restart_and_resolves_on_settlement() {
        let (orch, base, _) = durable_env().await;
        register_warm(&orch);
        let batch = crate::runs::batches::detached::DetachedBatch {
            job_id: "job-1".into(),
            run_id: "run-1".into(),
            ..crate::runs::batches::detached::testing::running("req-r")
        };
        crate::runs::batches::detached::insert(&orch.db.local, &batch)
            .await
            .unwrap();
        let record = Record {
            condition: Condition::Batch {
                uri: "cairn://p/prj/1/1/builder/batches/req-r".into(),
                request_id: "req-r".into(),
                job_id: "job-1".into(),
                project: "prj".into(),
            },
            deadline: None,
            ..base
        };
        insert(&orch.db.local, &record).await.unwrap();

        reconcile(&orch).await;
        tokio::time::sleep(Duration::from_millis(200)).await;
        assert_eq!(wait_state(&orch).await, "pending");

        crate::runs::batches::detached::settle_and_deliver(
            &orch,
            &orch.db.local,
            "req-r",
            crate::runs::batches::detached::SUCCEEDED_VERDICT,
            "ok",
        )
        .await;
        for _ in 0..200 {
            if wait_state(&orch).await != "pending" {
                break;
            }
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
        let resolution: Option<String> = orch
            .db
            .local
            .query_one(
                "SELECT resolution_json FROM agent_waits WHERE id='wait-1'",
                (),
                |row| row.opt_text(0),
            )
            .await
            .unwrap();
        let resolution = resolution.expect("the re-armed wait resolved");
        assert!(resolution.contains("settled: succeeded"), "{resolution}");
    }
    #[tokio::test]
    async fn a_pending_remote_run_batch_stays_parked_through_a_restart() {
        let (orch, base, _) = durable_env().await;
        register_warm(&orch);
        let record = run_batch_record(&base, true);
        insert(&orch.db.local, &record).await.unwrap();

        reconcile(&orch).await;
        tokio::time::sleep(Duration::from_millis(100)).await;

        assert_eq!(wait_state(&orch).await, "pending");
        let detached: i64 = orch
            .db
            .local
            .query_one("SELECT COUNT(*) FROM run_batch_detached", (), |r| r.i64(0))
            .await
            .unwrap();
        assert_eq!(detached, 0, "nothing is released at boot");
        assert_eq!(tool_result_count(&orch).await, 0);
    }
    mod adoption {
        use super::*;
        use crate::runs::batches::{adopted, detached, PersistedSettlement, PlacedOn};
        use crate::runs::durable_suspend::testing::{
            adopted_state, completed, is_ack, next_frame, park_record, resolution, result,
            with_settlement,
        };
        use cairn_common::executor_protocol::ExecutorMessage;
        use cairn_common::executor_protocol::ReauthorizedTransfer;
        use tokio::sync::mpsc::UnboundedReceiver;

        fn no_ack_pending(frames: &mut UnboundedReceiver<ExecutorMessage>) -> bool {
            while let Ok(frame) = frames.try_recv() {
                if is_ack(&frame) {
                    return false;
                }
            }
            true
        }

        #[tokio::test]
        async fn a_parked_batch_that_survives_a_restart_delivers_its_real_result_once() {
            let (orch, base, _) = durable_env().await;
            let record = run_batch_record(&base, false);
            park_record(&orch, &record).await;
            orch.db
                .local
                .write(|conn| {
                    let record = record.clone();
                    Box::pin(async move {
                        detached::insert_converted(
                            conn,
                            &record.id,
                            &record.job_id,
                            &record.run_id,
                            &record.condition,
                            detached::INLINE_CAPTURE,
                            record.created,
                        )
                        .await
                    })
                })
                .await
                .unwrap();
            let mut frames = orch
                .fleet
                .attach_reported_machine_for_test("exec-a", &[("request-1", "attempt-1")]);
            adopted::start(&orch);

            let outcome = completed(&orch, "hello from exec-a", None);
            orch.fleet
                .handle_executor_message("exec-a", 1, result(outcome.clone()));
            let ExecutorMessage::ResultAck {
                request_id,
                attempt_id,
            } = next_frame(&mut frames, is_ack).await
            else {
                unreachable!()
            };
            assert_eq!(
                (request_id.as_str(), attempt_id.as_str()),
                ("request-1", "attempt-1")
            );
            assert!(
                matches!(
                    adopted_state(&orch).await.as_deref(),
                    Some("published" | "delivered")
                ),
                "acknowledged only once the settled outcome was recorded"
            );

            let resolution = resolution(&orch).await;
            assert!(resolution.contains("hello from exec-a"), "{resolution}");
            assert_eq!(tool_result_count(&orch).await, 1);
            assert_eq!(wait_resolved_turns(&orch).await.len(), 1);
            for _ in 0..200 {
                if adopted_state(&orch).await.as_deref() == Some("delivered") {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(25)).await;
            }
            assert_eq!(adopted_state(&orch).await.as_deref(), Some("delivered"));
            assert_eq!(
                detached::load(&orch.db.local, "request-1")
                    .await
                    .unwrap()
                    .unwrap()
                    .state,
                detached::DetachedState::Settled,
            );
            assert_eq!(
                orch.db
                    .local
                    .query_one(
                        "SELECT COUNT(*) FROM suppressed_wakes WHERE source_kind='run_batch'",
                        (),
                        |row| row.i64(0),
                    )
                    .await
                    .unwrap(),
                0,
                "the wait delivered the adopted result; its authority row owes no duplicate notice",
            );

            orch.fleet
                .handle_executor_message("exec-a", 1, result(outcome));
            assert!(is_ack(&next_frame(&mut frames, is_ack).await));
            tokio::time::sleep(Duration::from_millis(100)).await;
            assert_eq!(
                tool_result_count(&orch).await,
                1,
                "the duplicate delivered nothing"
            );
            assert_eq!(wait_resolved_turns(&orch).await.len(), 1);
        }

        #[tokio::test]
        async fn cancelling_a_parked_batch_nothing_holds_resumes_its_call_once() {
            use crate::runs::batches::{cancel, detached};
            let (orch, base, _) = durable_env().await;
            park_record(&orch, &run_batch_record(&base, false)).await;
            let cancelled_at = chrono::DateTime::parse_from_rfc3339("2026-12-11T15:50:59Z")
                .unwrap()
                .to_utc();
            detached::pin_cancel_clock(cancelled_at, chrono::Duration::minutes(1));

            let report = cancel::cancel_batch(
                &orch,
                &orch.db.local,
                "request-1",
                "operator",
                Duration::ZERO,
            )
            .await;
            assert_eq!(report, cancel::CancelReport::SettledUnheld);
            assert!(report.reached());
            let lost = detached::load(&orch.db.local, "request-1")
                .await
                .unwrap()
                .expect("the cancelled batch has a durable record");
            assert_eq!(lost.state, detached::DetachedState::Lost);
            assert_eq!(
                lost.lost_evidence,
                Some(detached::cancel_evidence("operator", cancelled_at))
            );
            assert_eq!(
                resolution(&orch).await,
                detached::lost_text_for_wait(
                    &detached::handle_for(&orch, "request-1").await,
                    &detached::cancel_evidence("operator", cancelled_at),
                    false
                )
            );
            assert_eq!(resolution(&orch).await, detached::lost_wait_text(&lost));
            assert_eq!(wait_resolved_turns(&orch).await.len(), 1);

            let mut frames = orch.fleet.attach_reported_machine_for_test("exec-a", &[]);
            adopted::start(&orch);
            let sealed = "d".repeat(40);
            orch.fleet.handle_executor_message(
                "exec-a",
                1,
                result(completed(&orch, "late output", Some(&sealed))),
            );
            assert!(is_ack(&next_frame(&mut frames, is_ack).await));
            let late = detached::load(&orch.db.local, "request-1")
                .await
                .unwrap()
                .unwrap()
                .late_report
                .expect("the late result is recorded");
            assert_eq!(late.commit.as_deref(), Some(sealed.as_str()));
            let late_notice: Option<String> = orch
                .db
                .local
                .query_opt_text(
                    "SELECT content FROM suppressed_wakes WHERE id='run-batch:request-1:late'",
                    (),
                )
                .await
                .unwrap();
            assert!(
                late_notice
                    .as_deref()
                    .is_some_and(|notice| notice.contains("was not published")),
                "{late_notice:?}"
            );
            assert_eq!(
                adopted_state(&orch).await,
                None,
                "the cancelled wait no longer claims its result"
            );
            assert_eq!(wait_resolved_turns(&orch).await.len(), 1);
        }

        #[tokio::test]
        async fn a_loss_whose_call_was_never_resumed_resumes_it_after_a_restart() {
            use crate::runs::batches::{cancel, detached};
            let lost_at = chrono::DateTime::parse_from_rfc3339("2026-12-11T15:50:59Z")
                .unwrap()
                .to_utc();
            for retry_by_cancel in [false, true] {
                let (orch, base, _) = durable_env().await;
                park_record(&orch, &run_batch_record(&base, false)).await;
                detached::pin_cancel_clock(
                    lost_at + chrono::Duration::minutes(1),
                    chrono::Duration::minutes(1),
                );
                detached::insert(
                    &orch.db.local,
                    &detached::DetachedBatch {
                        request_id: "request-1".into(),
                        job_id: "job-1".into(),
                        run_id: "run-1".into(),
                        label: None,
                        identity: None,
                        commits: false,
                        holds_branch: false,
                        state: detached::DetachedState::Lost,
                        verdict: None,
                        output: None,
                        commit_id: None,
                        reason: "test".into(),
                        lost_evidence: Some(detached::cancel_evidence("operator", lost_at)),
                        created_ms: 1,
                        settled_ms: Some(2),
                        notified_ms: Some(2),
                        settlement: None,
                        waiting_on: None,
                        late_report: None,
                        published_ms: None,
                        notice_undeliverable: None,
                        number: None,
                        owner_home: None,
                    },
                )
                .await
                .unwrap();
                let _frames = orch
                    .fleet
                    .attach_reported_machine_for_test("exec-a", &[("request-1", "attempt-1")]);

                if retry_by_cancel {
                    let report = cancel::cancel_batch(
                        &orch,
                        &orch.db.local,
                        "request-1",
                        "operator",
                        Duration::ZERO,
                    )
                    .await;
                    assert_eq!(report, cancel::CancelReport::SettledUnheld);
                } else {
                    adopted::judge_unheard(&orch).await;
                }
                assert_eq!(
                    resolution(&orch).await,
                    detached::lost_text_for_wait(
                        &detached::handle_for(&orch, "request-1").await,
                        &detached::cancel_evidence("operator", lost_at),
                        false
                    ),
                    "retry by cancel: {retry_by_cancel}"
                );
                assert_eq!(wait_resolved_turns(&orch).await.len(), 1);
                adopted::judge_unheard(&orch).await;
                assert_eq!(wait_resolved_turns(&orch).await.len(), 1);
            }
        }

        #[tokio::test]
        async fn a_cancel_leaves_a_parked_batch_whose_result_was_adopted() {
            use crate::runs::batches::{cancel, detached};
            let (orch, base, _) = durable_env().await;
            park_record(&orch, &run_batch_record(&base, false)).await;
            orch.db
                .local
                .execute(
                    "INSERT INTO run_batch_adopted_outcomes(request_id,attempt_id,job_id,executor_id,machine,outcome_json,state,received_ms) VALUES('request-1','attempt-1','job-1','exec-a','exec-a','{}','publishing',1)",
                    (),
                )
                .await
                .unwrap();

            let report = cancel::cancel_batch(
                &orch,
                &orch.db.local,
                "request-1",
                "operator",
                Duration::ZERO,
            )
            .await;
            assert_eq!(report, cancel::CancelReport::AlreadySettling);
            assert_eq!(wait_state(&orch).await, "pending");
            assert!(detached::load(&orch.db.local, "request-1")
                .await
                .unwrap()
                .is_none());
        }

        #[tokio::test]
        async fn a_result_after_a_lost_settle_is_reported_and_never_published() {
            use crate::runs::batches::{cancel, detached};
            let (orch, _base, _) = durable_env().await;
            let db = &orch.db.local;
            detached::insert(
                db,
                &detached::DetachedBatch {
                    request_id: "request-1".into(),
                    job_id: "job-1".into(),
                    run_id: "run-1".into(),
                    label: Some("echo".into()),
                    identity: None,
                    commits: true,
                    holds_branch: true,
                    state: detached::DetachedState::Running,
                    verdict: None,
                    output: None,
                    commit_id: None,
                    reason: "test".into(),
                    lost_evidence: None,
                    created_ms: 1,
                    settled_ms: None,
                    notified_ms: None,
                    settlement: None,
                    waiting_on: None,
                    late_report: None,
                    published_ms: None,
                    notice_undeliverable: None,
                    number: None,
                    owner_home: None,
                },
            )
            .await
            .unwrap();

            let report =
                cancel::cancel_batch(&orch, db, "request-1", "operator", Duration::ZERO).await;
            assert_eq!(report, cancel::CancelReport::SettledUnheld);
            let lost = detached::load(db, "request-1").await.unwrap().unwrap();
            assert_eq!(lost.state, detached::DetachedState::Lost);
            assert!(
                lost.lost_evidence
                    .as_deref()
                    .unwrap()
                    .starts_with("cancelled by operator"),
                "{lost:?}"
            );

            let mut frames = orch.fleet.attach_reported_machine_for_test("exec-a", &[]);
            adopted::start(&orch);
            let sealed = "c".repeat(40);
            orch.fleet.handle_executor_message(
                "exec-a",
                1,
                result(completed(&orch, "late output", Some(&sealed))),
            );
            assert!(is_ack(&next_frame(&mut frames, is_ack).await));

            let late = detached::load(db, "request-1")
                .await
                .unwrap()
                .unwrap()
                .late_report
                .expect("the late result is recorded");
            assert_eq!(late.commit.as_deref(), Some(sealed.as_str()));
            assert_eq!(late.machine, "exec-a");
            let notices: Vec<String> = db
                .query_all(
                    "SELECT id FROM suppressed_wakes WHERE source_ref='request-1' ORDER BY id",
                    (),
                    |row| row.text(0),
                )
                .await
                .unwrap();
            assert_eq!(
                notices,
                vec![
                    "run-batch:request-1".to_string(),
                    "run-batch:request-1:late".to_string()
                ]
            );
            assert_eq!(
                adopted_state(&orch).await,
                None,
                "nothing was adopted, so nothing was published"
            );
        }

        #[tokio::test]
        async fn a_result_that_arrives_before_the_runner_can_decide_is_kept_until_it_can() {
            let (orch, base, _) = durable_env().await;
            park_record(&orch, &run_batch_record(&base, false)).await;
            let mut frames = orch
                .fleet
                .attach_reported_machine_for_test("exec-a", &[("request-1", "attempt-1")]);

            orch.fleet.handle_executor_message(
                "exec-a",
                1,
                result(completed(&orch, "early result", None)),
            );
            tokio::time::sleep(Duration::from_millis(100)).await;
            assert!(
                no_ack_pending(&mut frames),
                "nothing could decide, so nothing was acknowledged"
            );
            assert_eq!(adopted_state(&orch).await, None);

            adopted::start(&orch);
            assert!(is_ack(&next_frame(&mut frames, is_ack).await));
            assert!(resolution(&orch).await.contains("early result"));
        }

        #[tokio::test]
        async fn a_machine_that_reports_without_the_batch_resolves_it_as_lost() {
            let (orch, base, _) = durable_env().await;
            let mut record = run_batch_record(&base, false);
            let placed = PlacedOn {
                executor_id: "exec-a".into(),
                name: "exec-a".into(),
            };
            with_settlement(
                &mut record,
                PersistedSettlement::for_test(None, None, Some(placed.clone())),
            );
            park_record(&orch, &record).await;
            let _frames = orch.fleet.attach_reported_machine_for_test("exec-a", &[]);

            adopted::judge_unheard(&orch).await;

            let resolution = resolution(&orch).await;
            assert_eq!(
                resolution,
                adopted::lost_text(
                    &detached::handle_for(&orch, "request-1").await,
                    Some(&placed),
                    false
                )
            );
            assert!(resolution.contains("placed on exec-a"), "{resolution}");
        }

        #[tokio::test]
        async fn a_batch_its_machine_still_holds_stays_parked() {
            let (orch, base, _) = durable_env().await;
            park_record(&orch, &run_batch_record(&base, false)).await;
            let _frames = orch
                .fleet
                .attach_reported_machine_for_test("exec-a", &[("request-1", "attempt-1")]);
            orch.adoption.backdate_for_test(adopted::RELEASE_AFTER * 2);

            adopted::judge_unheard(&orch).await;
            tokio::time::sleep(Duration::from_millis(100)).await;
            assert_eq!(wait_state(&orch).await, "pending");
        }

        #[tokio::test]
        async fn a_commit_whose_delta_is_gone_gets_the_precise_report() {
            let (orch, base, _) = durable_env().await;
            let mut record = run_batch_record(&base, true);
            with_settlement(
                &mut record,
                PersistedSettlement::for_test(
                    Some("feat: the batch"),
                    Some(orch.fleet.cell_request_for_test("request-1")),
                    None,
                ),
            );
            park_record(&orch, &record).await;
            let mut frames = orch
                .fleet
                .attach_reported_machine_for_test("exec-a", &[("request-1", "attempt-1")]);
            adopted::start(&orch);

            let delta = "d".repeat(40);
            orch.fleet.handle_executor_message(
                "exec-a",
                1,
                result(completed(&orch, "built it", Some(&delta))),
            );
            let asked = next_frame(&mut frames, |frame| {
                matches!(frame, ExecutorMessage::ReauthorizeTransfers { .. })
            })
            .await;
            let ExecutorMessage::ReauthorizeTransfers {
                request_id,
                attempt_id,
            } = asked
            else {
                unreachable!()
            };
            orch.fleet.handle_executor_message(
                "exec-a",
                1,
                ExecutorMessage::TransfersReauthorized {
                    request_id,
                    attempt_id,
                    transfers: vec![ReauthorizedTransfer::Delta(Err(
                        "pin gone: this machine no longer pins it".into(),
                    ))],
                },
            );

            let resolution = resolution(&orch).await;
            assert!(
                resolution.starts_with(crate::runs::batches::records::RUN_NOT_PUBLISHED),
                "{resolution}"
            );
            assert!(resolution.contains("pin gone"), "{resolution}");
            assert!(
                resolution.contains("built it"),
                "the full output follows: {resolution}"
            );
        }

        #[tokio::test]
        async fn a_machine_that_stays_away_releases_the_call_and_settles_the_row_on_return() {
            let (orch, base, _) = durable_env().await;
            park_record(&orch, &run_batch_record(&base, false)).await;

            adopted::judge_unheard(&orch).await;
            tokio::time::sleep(Duration::from_millis(100)).await;
            assert_eq!(
                wait_state(&orch).await,
                "pending",
                "before the bound, nothing moves"
            );

            orch.adoption.backdate_for_test(adopted::RELEASE_AFTER);
            adopted::judge_unheard(&orch).await;
            let resolution = resolution(&orch).await;
            assert_eq!(
                resolution,
                adopted::release_text(&detached::handle_for(&orch, "request-1").await, &[], false)
            );
            let (state, holds): (String, i64) = orch
                .db
                .local
                .query_one(
                    "SELECT state, holds_branch FROM run_batch_detached WHERE request_id='request-1'",
                    (),
                    |r| Ok((r.text(0)?, r.i64(1)?)),
                )
                .await
                .unwrap();
            assert_eq!(
                (state.as_str(), holds),
                ("running", 0),
                "the commitless batch survives without holding the branch"
            );

            let mut frames = orch
                .fleet
                .attach_reported_machine_for_test("exec-a", &[("request-1", "attempt-1")]);
            adopted::start(&orch);
            orch.fleet.handle_executor_message(
                "exec-a",
                1,
                result(completed(&orch, "finished while away", None)),
            );
            assert!(is_ack(&next_frame(&mut frames, is_ack).await));
            let mut settled = None;
            for _ in 0..400 {
                let row: (String, Option<String>) = orch
                    .db
                    .local
                    .query_one(
                        "SELECT state, output FROM run_batch_detached WHERE request_id='request-1'",
                        (),
                        |r| Ok((r.text(0)?, r.opt_text(1)?)),
                    )
                    .await
                    .unwrap();
                if row.0 == "settled" {
                    settled = row.1;
                    break;
                }
                tokio::time::sleep(Duration::from_millis(25)).await;
            }
            assert!(
                settled
                    .as_deref()
                    .is_some_and(|output| output.contains("finished while away")),
                "{settled:?}"
            );
            let notices: i64 = orch
                .db
                .local
                .query_one(
                    "SELECT COUNT(*) FROM suppressed_wakes WHERE source_kind='run_batch' AND source_ref='request-1'",
                    (),
                    |r| r.i64(0),
                )
                .await
                .unwrap();
            assert_eq!(notices, 1);
            assert_eq!(
                tool_result_count(&orch).await,
                1,
                "only the release answered the call"
            );
        }

        #[tokio::test]
        async fn a_local_batch_is_answered_with_the_restart_at_once() {
            let (orch, base, _) = durable_env().await;
            let mut record = run_batch_record(&base, true);
            with_settlement(
                &mut record,
                PersistedSettlement::for_test(
                    Some("feat: x"),
                    None,
                    Some(PlacedOn {
                        executor_id: crate::fleet::COLOCATED_EXECUTOR_ID.into(),
                        name: "local".into(),
                    }),
                ),
            );
            park_record(&orch, &record).await;

            adopted::judge_unheard(&orch).await;
            let resolution = resolution(&orch).await;
            assert_eq!(
                resolution,
                adopted::local_restart_text(&detached::handle_for(&orch, "request-1").await, true)
            );
            assert!(resolution.contains("request-1") && resolution.contains("`local`"));
        }
    }
    #[tokio::test]
    async fn a_pending_host_run_batch_resolves_to_a_typed_host_restart() {
        let (orch, base, _) = durable_env().await;
        register_warm(&orch);
        let mut record = run_batch_record(&base, false);
        if let Condition::RunBatch { host, .. } = &mut record.condition {
            *host = true;
        }
        insert(&orch.db.local, &record).await.unwrap();

        reconcile(&orch).await;
        for _ in 0..200 {
            if wait_state(&orch).await == "resolved" {
                break;
            }
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
        assert_eq!(wait_state(&orch).await, "resolved");

        let resolution = orch
            .db
            .local
            .query_one(
                "SELECT resolution_json FROM agent_waits WHERE id='wait-1'",
                (),
                |r| r.text(0),
            )
            .await
            .unwrap();
        assert_eq!(
            resolution,
            adopted::host_restart_text(&detached::handle_for(&orch, "request-1").await)
        );
        assert!(resolution.contains("cairn:~/batches/"));
        let detached: i64 = orch
            .db
            .local
            .query_one("SELECT COUNT(*) FROM run_batch_detached", (), |r| r.i64(0))
            .await
            .unwrap();
        assert_eq!(detached, 0);
        assert_eq!(wait_resolved_turns(&orch).await.len(), 1);
        assert_eq!(tool_result_count(&orch).await, 1);
    }
    #[tokio::test]
    async fn conversion_keeps_a_batchs_identity_and_verdict_only_scope() {
        let (orch, base, _) = durable_env().await;
        let mut record = run_batch_record(&base, false);
        if let Condition::RunBatch {
            identity,
            verdict_only,
            ..
        } = &mut record.condition
        {
            *identity = Some("same-batch".into());
            *verdict_only = true;
        }
        assert!(!record.condition.holds_branch());
        insert(&orch.db.local, &record).await.unwrap();
        assert!(
            mark_abandoned(&orch.db.local, "wait-1", AbandonCause::Superseded)
                .await
                .unwrap()
        );
        let (identity, holds): (Option<String>, i64) = orch
            .db
            .local
            .query_one(
                "SELECT identity, holds_branch FROM run_batch_detached WHERE request_id='request-1'",
                (),
                |r| Ok((r.opt_text(0)?, r.i64(1)?)),
            )
            .await
            .unwrap();
        assert_eq!(identity.as_deref(), Some("same-batch"));
        assert_eq!(holds, 0, "a verdict-only batch never holds its branch");
    }
    async fn boundary_hold(
        orch: &Orchestrator,
    ) -> Option<crate::orchestrator::base_advance::InflightRunBatch> {
        crate::orchestrator::base_advance::inflight_run_batch_on_branch(
            &orch.db.local,
            "job-1",
            "agent/held",
        )
        .await
        .unwrap()
    }
    async fn put_job_on_held_branch(orch: &Orchestrator) {
        orch.db
            .local
            .execute("UPDATE jobs SET branch='agent/held' WHERE id='job-1'", ())
            .await
            .unwrap();
    }
    #[tokio::test]
    async fn an_abandoned_waits_running_batch_holds_its_branch_until_it_settles() {
        let (orch, base, _) = durable_env().await;
        put_job_on_held_branch(&orch).await;
        let record = run_batch_record(&base, true);
        insert(&orch.db.local, &record).await.unwrap();
        let parked = boundary_hold(&orch).await.expect("the open wait holds it");
        assert_eq!(parked.request_id, "request-1");
        assert_eq!(parked.detached_because, None);

        assert!(abandon(
            &orch,
            &orch.db.local,
            &SuspendedCall::of(&record),
            AbandonCause::Superseded
        )
        .await
        .unwrap());
        assert_eq!(wait_state(&orch).await, "cancelled");

        let held = boundary_hold(&orch)
            .await
            .expect("an abandoned wait does not end its running batch's hold");
        assert_eq!(held.request_id, "request-1");
        assert_eq!(
            held.detached_because.as_deref(),
            Some(SUPERSEDED_WHILE_RUNNING)
        );

        detached::settle_answered_inline(&orch, &orch.db.local, "request-1", "passed", "done")
            .await;
        assert_eq!(
            boundary_hold(&orch).await,
            None,
            "the batch's settlement is what releases the branch"
        );
    }
    #[tokio::test]
    async fn a_stop_keeps_a_running_batchs_branch_hold_until_it_settles() {
        let (orch, base, _) = durable_env().await;
        put_job_on_held_branch(&orch).await;
        insert(&orch.db.local, &run_batch_record(&base, true))
            .await
            .unwrap();
        let mut verdict_only = Record {
            id: "wait-verdict".into(),
            tool_use_id: "tool-verdict".into(),
            ..run_batch_record(&base, false)
        };
        if let Condition::RunBatch {
            request_id,
            verdict_only: only,
            ..
        } = &mut verdict_only.condition
        {
            *request_id = "request-verdict".into();
            *only = true;
        }
        insert(&orch.db.local, &verdict_only).await.unwrap();

        cancel_run_waits_for_stop(
            &orch.db.local,
            "run-1",
            cairn_core_base::handoff::WithdrawalCause::OperatorStop,
        )
        .await
        .unwrap();
        assert_eq!(wait_state(&orch).await, "cancelled");
        assert_eq!(active_wait_count(&orch).await, 0);

        let held = boundary_hold(&orch)
            .await
            .expect("a stopped run's committing batch still holds its branch");
        assert_eq!(held.request_id, "request-1");
        assert_eq!(
            held.detached_because.as_deref(),
            Some(STOPPED_WHILE_RUNNING)
        );
        let verdict = detached::load(&orch.db.local, "request-verdict")
            .await
            .unwrap()
            .expect("the verdict-only machine batch keeps its lifecycle record");
        assert!(
            !verdict.holds_branch,
            "a verdict-only batch holds no branch"
        );
        assert_eq!(verdict.state, detached::DetachedState::Running);

        detached::settle_answered_inline(
            &orch,
            &orch.db.local,
            "request-1",
            "cancelled",
            "cancelled by the stop",
        )
        .await;
        assert_eq!(boundary_hold(&orch).await, None);
    }
    #[tokio::test]
    async fn a_run_batch_has_no_pollable_wait_condition() {
        let (orch, base, _) = durable_env().await;
        let record = run_batch_record(&base, false);
        owned_wait::trigger(orch.clone(), orch.db.local.clone(), record)
            .await
            .unwrap_err();
    }
    type RecordedToolCall = (Option<serde_json::Value>, Option<String>, Option<String>);
    type RecordedTaskUpdate = (String, serde_json::Value, Option<String>);
    #[derive(Default)]
    struct FakeMcpGateway {
        calls: Mutex<Vec<RecordedToolCall>>,
        call_outcomes: Mutex<VecDeque<McpCallOutcome>>,
        fail_call_after_dispatch: AtomicBool,
        task_outcomes: Mutex<VecDeque<Result<McpTaskOutcome, String>>>,
        task_polls: Mutex<Vec<String>>,
        updates: Mutex<Vec<RecordedTaskUpdate>>,
        fail_update_after_dispatch: AtomicBool,
    }
    #[async_trait]
    impl McpGateway for FakeMcpGateway {
        async fn list_tools(
            &self,
            _: &str,
            _: &str,
            _: &crate::security::BrokeredMcpConfig,
        ) -> Result<McpToolCatalog, String> {
            Ok(McpToolCatalog::default())
        }
        async fn list_resources(
            &self,
            _: &str,
            _: &str,
            _: &crate::security::BrokeredMcpConfig,
        ) -> Result<Vec<McpResourceDef>, String> {
            Ok(vec![])
        }
        async fn read_resource(
            &self,
            _: &str,
            _: &str,
            _: &crate::security::BrokeredMcpConfig,
            _: &str,
        ) -> Result<String, String> {
            Ok(String::new())
        }
        async fn call_tool_once(
            &self,
            _: &str,
            _: &str,
            _: &crate::security::BrokeredMcpConfig,
            _: &str,
            _: serde_json::Value,
            input: Option<serde_json::Value>,
            request_state: Option<String>,
            _: Option<u32>,
            operation_id: Option<&str>,
            _: Option<crate::gateway::McpProgressSink>,
        ) -> Result<McpCallOutcome, String> {
            self.calls.lock().unwrap().push((
                input,
                request_state,
                operation_id.map(str::to_owned),
            ));
            if self.fail_call_after_dispatch.swap(false, Ordering::SeqCst) {
                return Err("injected crash after tools/call dispatch".into());
            }
            self.call_outcomes
                .lock()
                .unwrap()
                .pop_front()
                .ok_or_else(|| "unexpected tool retry".into())
        }
        async fn get_task(
            &self,
            _: &str,
            _: &str,
            _: &crate::security::BrokeredMcpConfig,
            task_id: &str,
        ) -> Result<McpTaskOutcome, String> {
            self.task_polls.lock().unwrap().push(task_id.into());
            self.task_outcomes
                .lock()
                .unwrap()
                .pop_front()
                .unwrap_or_else(|| Err("task was lost".into()))
        }
        async fn update_task(
            &self,
            _: &str,
            _: &str,
            _: &crate::security::BrokeredMcpConfig,
            task_id: &str,
            input: serde_json::Value,
            operation_id: Option<&str>,
        ) -> Result<(), String> {
            self.updates.lock().unwrap().push((
                task_id.into(),
                input,
                operation_id.map(str::to_owned),
            ));
            if self
                .fail_update_after_dispatch
                .swap(false, Ordering::SeqCst)
            {
                return Err("injected crash after tasks/update dispatch".into());
            }
            Ok(())
        }
        async fn close_session(&self, _: &str) {}
    }
    fn mcp_state() -> mcp_continuation::McpContinuationState {
        mcp_continuation::McpContinuationState {
            server: "fake".into(),
            session_key: "job-1".into(),
            config: serde_json::from_value(serde_json::json!({})).unwrap(),
            tool: "durable".into(),
            arguments: serde_json::json!({"original": true}),
            request_state: None,
            timeout_ms: None,
            pending_operation: None,
            pending_input_requests: None,
            task_input_pending: false,
            mrtr_round: 0,
            pending_prompt_id: None,
            task: None,
            next_poll_at_ms: None,
            deadline_ms: None,
            notes: Vec::new(),
        }
    }
    async fn drive_mcp_until_terminal(
        orch: Orchestrator,
        db: Arc<LocalDb>,
        record: Record,
    ) -> String {
        loop {
            match mcp_continuation::drive(orch.clone(), db.clone(), record.clone()).await {
                mcp_continuation::DriveOutcome::Terminal(result) => return result,
                mcp_continuation::DriveOutcome::Pending => {
                    tokio::time::sleep(Duration::from_millis(1)).await;
                }
            }
        }
    }
    async fn answer_latest_prompt(orch: &Orchestrator, answer: serde_json::Value) -> String {
        let prompt_id = loop {
            if let Ok(id) = orch.db.local.query_one(
                "SELECT id FROM prompts WHERE mcp_wait_id='wait-1' ORDER BY created_at DESC LIMIT 1", (), |r| r.text(0)
            ).await { break id; }
            tokio::time::sleep(Duration::from_millis(10)).await;
        };
        let encoded = answer.to_string();
        let answers = crate::models::question::PromptAnswers::new(
            1,
            vec![crate::models::question::QuestionAnswer {
                index: 0,
                answer: encoded.clone(),
                selections: Vec::new(),
            }],
        )
        .unwrap();
        orch.db
            .local
            .execute(
                "UPDATE prompts SET response=?1, answered_at=1 WHERE id=?2",
                (answers.to_stored(), prompt_id.clone()),
            )
            .await
            .unwrap();
        let _ = orch.prompt_responses.send((
            prompt_id.clone(),
            crate::resource_support::values::AnsweredPrompt {
                resolution: crate::models::question::PromptResolution::Answered(answers),
                rendered: encoded.clone(),
                framed: encoded,
                uri: None,
            },
        ));
        prompt_id
    }
    async fn leave_prompt_pending_after_host_loss(orch: &Orchestrator, record: &Record) -> String {
        let driver = cairn_common::task::spawn(drive_mcp_until_terminal(
            orch.clone(),
            orch.db.local.clone(),
            record.clone(),
        ));
        let prompt_id = loop {
            if let Ok(id) = orch.db.local.query_one(
                "SELECT id FROM prompts WHERE mcp_wait_id='wait-1' ORDER BY created_at DESC LIMIT 1", (), |r| r.text(0)
            ).await {
                let persisted = mcp_continuation::load(&orch.db.local, "wait-1")
                    .await
                    .unwrap()
                    .and_then(|state| state.pending_prompt_id);
                if persisted.as_deref() == Some(id.as_str()) {
                    break id;
                }
            }
            tokio::task::yield_now().await;
        };
        driver.abort();
        let _ = driver.await;
        prompt_id
    }
    async fn wait_for_reconciled_resolution(orch: &Orchestrator) {
        for _ in 0..200 {
            mcp_continuation::scheduler_tick(orch).await;
            if wait_state(orch).await == "resolved" {
                return;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        panic!("restart reconciliation did not resolve the MCP wait");
    }
    #[test]
    fn every_condition_kind_is_its_serde_tag() {
        for condition in [
            Condition::Duration,
            Condition::Terminal {
                uri: "cairn:~/terminal/t".into(),
                slug: "t".into(),
                owner: None,
                on: TerminalWaitEvent::Exit,
                phrase: None,
            },
            Condition::Checks {
                uri: "cairn:~/checks".into(),
                job_id: "job-1".into(),
                suite: None,
                own: false,
            },
            Condition::CheckRequests {
                uri: "cairn:~/checks/requests".into(),
                project_id: "p".into(),
                ids: vec![],
            },
            Condition::Batch {
                uri: "cairn:~/batches/3".into(),
                request_id: "request-1".into(),
                job_id: "job-1".into(),
                project: "prj".into(),
            },
            Condition::McpContinuation { state: mcp_state() },
            run_batch_condition(false, None),
            Condition::OperatorRequest {
                request_id: "request-1".into(),
                contribution_id: None,
                settled_attempts: vec![],
            },
            Condition::ArtifactGate {
                artifact_job_id: "job-1".into(),
                output_name: "proposal".into(),
                version: 2,
                artifact_uri: "cairn://p/prj/1/1/lead/proposal".into(),
            },
        ] {
            let json = serde_json::to_value(&condition).unwrap();
            assert_eq!(json["kind"], condition.kind(), "{json}");
        }
    }
    async fn query_plan(db: &LocalDb, sql: String) -> Vec<String> {
        db.read(move |conn| {
            let sql = format!("EXPLAIN QUERY PLAN {sql}");
            Box::pin(async move {
                let mut rows = conn.query(&sql, ()).await?;
                let mut steps = Vec::new();
                while let Some(row) = rows.next().await? {
                    steps.push(row.text(3)?);
                }
                Ok(steps)
            })
        })
        .await
        .unwrap()
    }
    fn due_sql_with_literals(sql: &str) -> String {
        sql.replace("?1", "1000000")
            .replace("?2", "1000")
            .replace("?3", "64")
    }
    #[tokio::test]
    async fn scheduler_and_sweep_reads_use_their_partial_indexes() {
        use mcp_continuation::{DUE_SQL, LOAD_RECORD_SQL, REFERENCE_DUE_SQL};
        let (orch, _, _) = durable_env().await;
        let db = &orch.db.local;

        let reference = query_plan(db, due_sql_with_literals(REFERENCE_DUE_SQL)).await;
        eprintln!("reference due plan:\n{}", reference.join("\n"));
        let due = query_plan(db, due_sql_with_literals(DUE_SQL)).await;
        eprintln!("due_wait_ids plan:\n{}", due.join("\n"));
        assert!(
            due.iter()
                .any(|step| step.contains("idx_agent_waits_mcp_due")),
            "{due:#?}"
        );
        assert!(
            !due.iter()
                .any(|step| step.starts_with("SCAN agent_waits") && !step.contains("INDEX")),
            "the tick must not scan the table: {due:#?}"
        );
        assert!(
            !due.iter().any(|step| step.starts_with("SCAN prompts")),
            "the awaited prompt is probed by primary key: {due:#?}"
        );

        let sweep = query_plan(db, STALE_RESOLVING_SQL.replace("?1", "1000")).await;
        eprintln!("sweep plan:\n{}", sweep.join("\n"));
        assert!(
            sweep
                .iter()
                .any(|step| step.contains("idx_agent_waits_resolving")),
            "{sweep:#?}"
        );

        let orphaned = query_plan(db, ORPHANED_PENDING_SQL.replace("?1", "1000")).await;
        assert!(
            orphaned
                .iter()
                .any(|step| step.contains("idx_agent_waits_pending_owned")),
            "{orphaned:#?}"
        );

        let load = query_plan(db, LOAD_RECORD_SQL.replace("?1", "'wait-1'")).await;
        assert!(
            load.iter()
                .any(|step| step.contains("sqlite_autoindex_agent_waits_1")),
            "a pending lookup by id must stay on the primary key: {load:#?}"
        );
    }
    async fn answer_through_the_real_path(orch: &Orchestrator, prompt_id: &str) {
        let answers = crate::models::question::PromptAnswers::new(
            1,
            vec![crate::models::question::QuestionAnswer {
                index: 0,
                answer: r#"{"approval":true}"#.into(),
                selections: Vec::new(),
            }],
        )
        .unwrap();
        crate::authorization::prompts::answer_prompt_id(
            orch,
            prompt_id,
            answers,
            crate::turns::queries::ResolutionProvenance::new(
                cairn_common::identity::AppearanceTransport::ResourcePatch,
                Some("operator:test".into()),
            ),
        )
        .await
        .unwrap();
    }
    async fn awaiting_mcp_answer() -> (Orchestrator, String, Arc<FakeMcpGateway>) {
        let (orch, mut record, _) = durable_env().await;
        register_warm(&orch);
        let gateway = Arc::new(FakeMcpGateway::default());
        gateway
            .call_outcomes
            .lock()
            .unwrap()
            .push_back(McpCallOutcome::Complete(McpToolCallResult::from_text(
                "answered",
            )));
        assert!(orch.set_mcp_gateway(gateway.clone()).is_ok());
        let mut state = mcp_state();
        state.pending_input_requests = Some(serde_json::json!([{"id":"approval"}]));
        record.condition = Condition::McpContinuation { state };
        record.deadline = None;
        insert(&orch.db.local, &record).await.unwrap();
        let prompt_id = leave_prompt_pending_after_host_loss(&orch, &record).await;
        (orch, prompt_id, gateway)
    }
    async fn due_now(orch: &Orchestrator) -> Vec<String> {
        let after_handoff = chrono::Utc::now().timestamp_millis() + 2_000;
        mcp_continuation::due_wait_ids(&orch.db.local, after_handoff)
            .await
            .unwrap()
    }
    #[tokio::test]
    async fn a_committed_answer_to_the_awaited_prompt_makes_its_wait_due() {
        let (orch, prompt_id, gateway) = awaiting_mcp_answer().await;
        assert!(!due_now(&orch).await.contains(&"wait-1".to_string()));

        answer_through_the_real_path(&orch, &prompt_id).await;
        assert!(due_now(&orch).await.contains(&"wait-1".to_string()));

        wait_for_reconciled_resolution(&orch).await;
        assert_eq!(gateway.calls.lock().unwrap().len(), 1);
        assert_eq!(tool_result_count(&orch).await, 1);
    }
    #[tokio::test]
    async fn an_answer_committed_across_a_restart_is_found_from_the_row() {
        let (orch, prompt_id, gateway) = awaiting_mcp_answer().await;
        answer_through_the_real_path(&orch, &prompt_id).await;

        reconcile(&orch).await;
        let (pending_prompt, due_at) = orch
            .db
            .local
            .query_one(
                "SELECT pending_prompt_id,due_at_ms FROM agent_waits WHERE id='wait-1'",
                (),
                |row| Ok((row.opt_text(0)?, row.opt_i64(1)?)),
            )
            .await
            .unwrap();
        assert_eq!(pending_prompt.as_deref(), Some(prompt_id.as_str()));
        assert!(
            due_at.is_some_and(|at| at > chrono::Utc::now().timestamp_millis()),
            "its own state makes it due only at its deadline; the answer is what makes it due now"
        );

        wait_for_reconciled_resolution(&orch).await;
        assert_eq!(gateway.calls.lock().unwrap().len(), 1);
        assert_eq!(tool_result_count(&orch).await, 1);
        assert_eq!(wait_resolved_turns(&orch).await.len(), 1);
    }
    fn production_portion(source: &str) -> String {
        let bytes = source.as_bytes();
        let mut kept = String::new();
        let mut from = 0;
        while let Some(at) = source[from..].find("#[cfg(test)]") {
            let start = from + at;
            let after = source[start + "#[cfg(test)]".len()..].trim_start();
            let after = after
                .strip_prefix("pub(crate) ")
                .or_else(|| after.strip_prefix("pub(super) "))
                .or_else(|| after.strip_prefix("pub "))
                .unwrap_or(after);
            let header_end = after.find(['{', ';']).unwrap_or(after.len());
            if !after.starts_with("mod ") || !after[header_end..].starts_with('{') {
                kept.push_str(&source[from..start + 1]);
                from = start + 1;
                continue;
            }
            kept.push_str(&source[from..start]);
            let mut i = source.len() - after.len() + header_end;
            let mut depth = 0_usize;
            while i < bytes.len() {
                match bytes[i] {
                    b'{' => depth += 1,
                    b'}' => {
                        depth -= 1;
                        if depth == 0 {
                            i += 1;
                            break;
                        }
                    }
                    b'\'' if bytes.get(i + 2) == Some(&b'\'') => i += 2,
                    b'r' if bytes.get(i + 1) == Some(&b'#') && bytes.get(i + 2) == Some(&b'"') => {
                        i += source[i + 3..]
                            .find("\"#")
                            .map_or(bytes.len(), |end| end + 4);
                    }
                    b'"' => {
                        i += 1;
                        while i < bytes.len() && bytes[i] != b'"' {
                            i += if bytes[i] == b'\\' { 2 } else { 1 };
                        }
                    }
                    _ => {}
                }
                i += 1;
            }
            from = i.min(bytes.len());
        }
        kept.push_str(&source[from..]);
        kept
    }
    fn agent_wait_writes(source: &str) -> Vec<&str> {
        let bytes = source.as_bytes();
        let mut statements = Vec::new();
        for needle in ["INSERT INTO agent_waits", "UPDATE agent_waits"] {
            let mut from = 0;
            while let Some(at) = source[from..].find(needle) {
                let start = from + at;
                let mut end = start;
                while end < bytes.len() && bytes[end] != b'"' {
                    end += if bytes[end] == b'\\' { 2 } else { 1 };
                }
                statements.push(&source[start..end.min(bytes.len())]);
                from = start + needle.len();
            }
        }
        statements
    }
    #[test]
    fn only_the_condition_writer_writes_a_waits_condition() {
        let root = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("src");
        let mut writers = Vec::new();
        let mut dirs = vec![root.clone()];
        while let Some(dir) = dirs.pop() {
            for entry in std::fs::read_dir(&dir).unwrap() {
                let path = entry.unwrap().path();
                if path.is_dir() {
                    dirs.push(path);
                    continue;
                }
                let name = path.file_name().unwrap().to_string_lossy().into_owned();
                if !name.ends_with(".rs") || name.ends_with("_tests.rs") {
                    continue;
                }
                let source = std::fs::read_to_string(&path).unwrap();
                for statement in agent_wait_writes(&production_portion(&source)) {
                    if statement.contains("condition_json") || statement.contains("deadline_ms") {
                        writers.push((
                            path.strip_prefix(&root).unwrap().display().to_string(),
                            statement.to_string(),
                        ));
                    }
                }
            }
        }
        let mut found: Vec<&str> = writers.iter().map(|(_, sql)| sql.as_str()).collect();
        found.sort_unstable();
        let mut expected = vec![INSERT_WAIT_SQL, STORE_CONDITION_SQL];
        expected.sort_unstable();
        assert_eq!(found, expected, "{writers:#?}");
        for sql in expected {
            for column in ["kind", "due_at_ms", "next_poll_at_ms", "pending_prompt_id"] {
                assert!(sql.contains(column), "{sql} must write {column}");
            }
        }
    }
    type OwnedContinuationBarrier = (
        tokio::sync::oneshot::Sender<()>,
        tokio::sync::oneshot::Receiver<()>,
    );
    static OWNED_CONTINUATION_BARRIERS: std::sync::LazyLock<
        Mutex<std::collections::HashMap<String, OwnedContinuationBarrier>>,
    > = std::sync::LazyLock::new(|| Mutex::new(std::collections::HashMap::new()));
    static RESULT_APPEND_FAULTS: std::sync::LazyLock<
        Mutex<std::collections::HashMap<String, usize>>,
    > = std::sync::LazyLock::new(|| Mutex::new(std::collections::HashMap::new()));
    pub(super) fn fail_result_append(wait_id: &str) -> Option<String> {
        let mut faults = RESULT_APPEND_FAULTS.lock().unwrap();
        let remaining = faults.get_mut(wait_id)?;
        if *remaining == 0 {
            return None;
        }
        *remaining -= 1;
        Some(format!(
            "database transaction failed: injected result-append failure for {wait_id}"
        ))
    }
    fn arm_result_append_failures(wait_id: &str, count: usize) {
        RESULT_APPEND_FAULTS
            .lock()
            .unwrap()
            .insert(wait_id.to_string(), count);
    }
    fn remaining_result_append_failures(wait_id: &str) -> usize {
        RESULT_APPEND_FAULTS
            .lock()
            .unwrap()
            .get(wait_id)
            .copied()
            .unwrap_or(0)
    }
    pub(super) async fn before_owned_continuation(wait_id: &str) {
        let barrier = OWNED_CONTINUATION_BARRIERS.lock().unwrap().remove(wait_id);
        if let Some((entered, release)) = barrier {
            let _ = entered.send(());
            release
                .await
                .expect("race fixture must release its continuation");
        }
    }
    fn hold_owned_continuation(
        record: &Record,
    ) -> (
        tokio::sync::oneshot::Receiver<()>,
        tokio::sync::oneshot::Sender<()>,
    ) {
        let (entered_tx, entered_rx) = tokio::sync::oneshot::channel();
        let (release_tx, release_rx) = tokio::sync::oneshot::channel();
        assert!(OWNED_CONTINUATION_BARRIERS
            .lock()
            .unwrap()
            .insert(record.id.clone(), (entered_tx, release_rx))
            .is_none());
        (entered_rx, release_tx)
    }
    fn owned_goal_reply(status: &str) -> Result<serde_json::Value, String> {
        Ok(serde_json::json!({"result":{"goal":{
            "threadId":"native-thread", "objective":"finish assigned issue",
            "status":status, "tokenBudget":null, "tokensUsed":0,
            "timeUsedSeconds":0, "createdAt":1, "updatedAt":2
        }}}))
    }
    type OwnedGoalRequests = Arc<Mutex<Vec<serde_json::Value>>>;
    async fn owned_goal_env() -> (Orchestrator, Record, OwnedGoalRequests, Arc<Mutex<String>>) {
        let (orch, base, _) = durable_env().await;
        let record = Record {
            id: cairn_common::ids::mint_child(&base.run_id),
            ..run_batch_record(&base, false)
        };
        let requests = Arc::new(Mutex::new(Vec::new()));
        let goal_status = Arc::new(Mutex::new("active".to_string()));
        let provider_goal = goal_status.clone();
        let client = Arc::new(
            cairn_models::codex::app_server::AppServerClient::for_test_responding(
                move |request| match request["method"].as_str().unwrap() {
                    "thread/goal/get" => owned_goal_reply(&provider_goal.lock().unwrap()),
                    "thread/goal/set" => {
                        let status = request["params"]["status"].as_str().unwrap().to_string();
                        *provider_goal.lock().unwrap() = status.clone();
                        owned_goal_reply(&status)
                    }
                    "turn/interrupt" => Ok(serde_json::Value::Null),
                    "turn/start" => Ok(
                        serde_json::json!({"result":{"turn":{"id":cairn_common::ids::mint_child("provider")}}}),
                    ),
                    method => Err(format!("unexpected owned-goal fixture method: {method}")),
                },
                requests.clone(),
            ),
        );
        let stdin: Box<dyn crate::agent_process::process::SessionControl> =
            Box::new(cairn_models::session::codex::CodexControl::new(
                client,
                "native-thread".into(),
                "/tmp/project".into(),
                None,
                None,
                None,
                Arc::new(Mutex::new(Some("provider-predecessor".into()))),
            ));
        let mut handle = crate::agent_process::process::RunHandle::new(
            Arc::new(Mutex::new(None)),
            Arc::new(Mutex::new(Some(stdin))),
            Some(record.session_id.clone()),
            Some(record.job_id.clone()),
        );
        handle.backend = Some("codex".into());
        orch.process_state
            .processes
            .lock()
            .unwrap()
            .register(record.run_id.clone(), handle);
        orch.process_state
            .set_current_turn_id(&record.run_id, Some(&record.turn_id));
        (orch, record, requests, goal_status)
    }
    fn owned_prompts(requests: &OwnedGoalRequests) -> Vec<String> {
        requests
            .lock()
            .unwrap()
            .iter()
            .filter(|request| request["method"] == "turn/start")
            .map(|request| {
                request["params"]["input"][0]["text"]
                    .as_str()
                    .unwrap()
                    .to_string()
            })
            .collect()
    }
    fn owned_active_requests(requests: &OwnedGoalRequests) -> usize {
        requests
            .lock()
            .unwrap()
            .iter()
            .filter(|request| {
                request["method"] == "thread/goal/set" && request["params"]["status"] == "active"
            })
            .count()
    }
    async fn finish_owned_delivery(orch: &Orchestrator) {
        let turn = orch.process_state.get_current_turn_id("run-1").unwrap();
        orch.db
            .local
            .execute("UPDATE turns SET state='complete' WHERE id=?1", (turn,))
            .await
            .unwrap();
        orch.process_state.transition_to_warm("run-1");
    }
    async fn deliver_owned_check_push(orch: &Orchestrator) {
        use crate::orchestrator::attention_push::{push, Boundary, Wake};
        let uri = "cairn://p/prj/1/1/builder/checks";
        let check: crate::config::project_settings::CheckCommand =
            serde_yaml::from_str("command: bun run ownership-check\nwhen: review\n").unwrap();
        let name = "ownership-check".to_string();
        let plan = crate::execution::checks_turn_end::WavePlan {
            changed_paths: None,
            base_lint: None,
            capture: None,
            governing_revision: None,
            head: "head".into(),
            base: "base".into(),
            tree_hash: "tree".into(),
            checks: [(name.clone(), check)].into_iter().collect(),
            applicable_names: [name.clone()].into_iter().collect(),
            whole_suite_hashes: Default::default(),
            input_hashes: [(name, "input".to_string())].into_iter().collect(),
            expected_toolchain: String::new(),
            unsupported: Default::default(),
        };
        orch.db
            .local
            .execute(
                "UPDATE jobs SET branch='builder-branch' WHERE id='job-1'",
                (),
            )
            .await
            .unwrap();
        orch.db
            .local
            .execute(
                "INSERT INTO turn_end_check_attempts
                   (id,job_id,state,created_at,updated_at,sealed_commit,plan_json)
                 VALUES ('wave-1','job-1','completed',1,1,?1,?2)",
                (
                    plan.head.as_str(),
                    serde_json::to_string(&plan).unwrap().as_str(),
                ),
            )
            .await
            .unwrap();
        orch.db.local.execute(
            "INSERT INTO check_result_cache(project_id,tree_hash,input_hash,check_name,exit_code,passed,output_tail,duration_ms,ran_at,job_id) VALUES('p','tree','input','ownership-check',1,0,'ownership mismatch',1,1,'job-1')", ()
        ).await.unwrap();
        let (id, _) = push(
            &orch.db.local,
            "job-1",
            uri,
            Wake::Wake,
            Boundary::Turn,
            &format!("turn-checks:{uri}"),
        )
        .await
        .unwrap();
        continue_job_impl(
            crate::execution::jobs::WakeCause::System,
            orch,
            "job-1",
            None,
            None,
            Some(ResumeContext {
                suppress_user_event: true,
                ..Default::default()
            }),
        )
        .unwrap();
        let delivered = orch
            .db
            .local
            .query_one(
                "SELECT delivered_event_id IS NOT NULL FROM attention_pushes WHERE id=?1",
                (id,),
                |row| row.i64(0),
            )
            .await
            .unwrap();
        assert_eq!(
            delivered, 1,
            "the real check push must reach the resumed turn"
        );
    }
    async fn assert_owned_sibling_completion_order(b_first: bool) {
        let (orch, a, requests, goal_status) = owned_goal_env().await;
        let b = Record {
            id: cairn_common::ids::mint_child(&a.run_id),
            tool_use_id: "tool-2".into(),
            ..a.clone()
        };
        assert_ne!(a.id, b.id);
        assert_eq!(a.turn_id, b.turn_id);
        assert!(
            suspend(&orch, &orch.db.local, &a)
                .await
                .unwrap()
                .parked()
                .await
        );
        assert!(
            suspend(&orch, &orch.db.local, &b)
                .await
                .unwrap()
                .parked()
                .await
        );
        let (first, first_result, last, last_result) = if b_first {
            (&b, "B sibling result", &a, "A sibling result")
        } else {
            (&a, "A sibling result", &b, "B sibling result")
        };
        resolve(&orch, &orch.db.local, first, first_result, false)
            .await
            .unwrap();
        assert_eq!(
            owned_active_requests(&requests),
            0,
            "a pending sibling still owns the pause"
        );
        assert_eq!(*goal_status.lock().unwrap(), "paused");
        assert!(
            owned_prompts(&requests).is_empty(),
            "no continuation before every sibling resolves"
        );
        assert_eq!(tool_results(&orch).await.len(), 1);
        assert_eq!(
            load_resolution(&orch.db.local, &last.id)
                .await
                .unwrap()
                .unwrap()
                .0,
            "pending"
        );

        resolve(&orch, &orch.db.local, last, last_result, false)
            .await
            .unwrap();
        assert_eq!(
            owned_active_requests(&requests),
            1,
            "the last sibling must release the cohort's live owner"
        );
        assert_eq!(*goal_status.lock().unwrap(), "active");
        {
            let sent = requests.lock().unwrap();
            let active = sent
                .iter()
                .position(|r| r["method"] == "thread/goal/set" && r["params"]["status"] == "active")
                .unwrap();
            let delivery = sent
                .iter()
                .position(|r| r["method"] == "turn/start")
                .unwrap();
            assert!(
                delivery < active,
                "sibling cohort reactivation must follow its delivery's turn/start"
            );
        }
        let prompts = owned_prompts(&requests);
        assert_eq!(prompts.len(), 1);
        for expected in ["A sibling result", "B sibling result", "tool-1", "tool-2"] {
            assert!(
                prompts[0].contains(expected),
                "missing {expected}: {}",
                prompts[0]
            );
        }
        let results = tool_results(&orch).await;
        assert_eq!(results.len(), 2);
        assert!(results
            .iter()
            .any(|(_, result)| result.contains("tool-1") && result.contains("A sibling result")));
        assert!(results
            .iter()
            .any(|(_, result)| result.contains("tool-2") && result.contains("B sibling result")));
        assert_eq!(wait_resolved_turns(&orch).await.len(), 1);
    }
    #[tokio::test]
    async fn owned_sibling_b_then_a_resolves_after_the_last_result() {
        assert_owned_sibling_completion_order(true).await;
    }
    #[tokio::test]
    async fn owned_park_after_operator_stop_stays_off() {
        let (orch, mut record, requests, goal_status) = owned_goal_env().await;
        crate::orchestrator::lifecycle::operator_stop_run(
            &orch,
            &record.run_id,
            crate::orchestrator::lifecycle::StopOrigin::StopButton,
        )
        .unwrap();
        deliver_owned_attention(&orch, false).await;
        let next_turn = orch
            .process_state
            .get_current_turn_id(&record.run_id)
            .unwrap();
        assert_ne!(next_turn, record.turn_id);
        record.turn_id = next_turn;
        assert_eq!(*goal_status.lock().unwrap(), "paused");
        assert_eq!(owned_active_requests(&requests), 0);
        let earlier_deliveries = owned_prompts(&requests).len();
        assert!(
            suspend(&orch, &orch.db.local, &record)
                .await
                .unwrap()
                .parked()
                .await
        );
        assert_eq!(owned_active_requests(&requests), 0);
        resolve(
            &orch,
            &orch.db.local,
            &record,
            "result under pre-existing hold",
            false,
        )
        .await
        .unwrap();
        assert_eq!(
            owned_active_requests(&requests),
            0,
            "a wait resolution must not turn the operator's goal back on"
        );
        assert_eq!(*goal_status.lock().unwrap(), "paused");
        let prompts = owned_prompts(&requests);
        assert_eq!(prompts.len(), earlier_deliveries + 1);
        let delivered = prompts.last().unwrap();
        assert!(delivered.contains("result under pre-existing hold"));
        assert_eq!(tool_results(&orch).await.len(), 1);
        assert!(owned_event_data(&orch, "system:codex_goal_reactivated")
            .await
            .is_empty());
        assert_eq!(
            crate::execution::jobs::goal_intent_for_job(&orch, &record.job_id).unwrap(),
            crate::execution::jobs::GoalIntent::Off
        );
    }
    #[tokio::test]
    async fn owned_park_after_claimless_provider_pause_acquires_and_releases_ownership() {
        let (orch, record, requests, goal_status) = owned_goal_env().await;
        *goal_status.lock().unwrap() = "paused".into();
        assert!(
            suspend(&orch, &orch.db.local, &record)
                .await
                .unwrap()
                .parked()
                .await
        );
        let control = orch
            .process_state
            .processes
            .lock()
            .unwrap()
            .get(&record.run_id)
            .unwrap()
            .goal_control();
        assert_eq!(
            control
                .with_control(|_, claim| Ok(claim.inspect()))
                .unwrap(),
            Some(crate::agent_process::process::GoalPause::Owned(
                crate::agent_process::process::GoalPauseOwner::DurableWait {
                    wait_id: record.id.clone()
                }
            ))
        );
        assert_eq!(owned_active_requests(&requests), 0);
        resolve(&orch, &orch.db.local, &record, "owned result", false)
            .await
            .unwrap();
        assert_eq!(owned_active_requests(&requests), 1);
        assert_eq!(*goal_status.lock().unwrap(), "active");
        let prompts = owned_prompts(&requests);
        assert_eq!(prompts.len(), 1);
        assert!(prompts[0].contains("owned result"));
        assert!(
            prompts[0].starts_with(cairn_models::interface::session::RELAYED_LABEL),
            "a wait's result is never the operator's words: {}",
            prompts[0]
        );
        let events = owned_event_data(&orch, "system:codex_goal_reactivated").await;
        assert_eq!(events.len(), 1);
        assert!(events[0].contains("durable_wait"));
        assert_eq!(
            control
                .with_control(|_, claim| Ok(claim.inspect()))
                .unwrap(),
            None
        );
    }
    #[tokio::test]
    async fn owned_check_push_after_resolution_has_no_stale_pause() {
        let (orch, record, requests, goal_status) = owned_goal_env().await;
        assert!(
            suspend(&orch, &orch.db.local, &record)
                .await
                .unwrap()
                .parked()
                .await
        );
        resolve(&orch, &orch.db.local, &record, "batch timed out", false)
            .await
            .unwrap();
        assert_eq!(
            owned_active_requests(&requests),
            1,
            "resolution, not check attention, owns reactivation"
        );
        finish_owned_delivery(&orch).await;
        deliver_owned_check_push(&orch).await;
        let prompts = owned_prompts(&requests);
        assert_eq!(prompts.len(), 2);
        assert!(prompts[1].contains("ownership-check"), "{}", prompts[1]);
        assert_eq!(owned_active_requests(&requests), 1);
        assert_eq!(*goal_status.lock().unwrap(), "active");
    }
    #[tokio::test]
    async fn owned_check_push_midpark_preserves_the_wait_and_arrives_as_written() {
        let (orch, record, requests, goal_status) = owned_goal_env().await;
        assert!(
            suspend(&orch, &orch.db.local, &record)
                .await
                .unwrap()
                .parked()
                .await
        );
        deliver_owned_check_push(&orch).await;
        assert_eq!(
            load_resolution(&orch.db.local, &record.id)
                .await
                .unwrap()
                .unwrap()
                .0,
            "pending"
        );
        assert_eq!(owned_active_requests(&requests), 0);
        let prompts = owned_prompts(&requests);
        assert_eq!(prompts.len(), 1);
        assert!(prompts[0].contains("ownership-check"));
        assert_eq!(*goal_status.lock().unwrap(), "paused");
    }
    async fn deliver_owned_attention(orch: &Orchestrator, operator: bool) {
        continue_job_impl(
            crate::execution::jobs::WakeCause::System,
            orch,
            "job-1",
            Some(crate::execution::jobs::ResumeMessage::operator(
                if operator {
                    "operator resume"
                } else {
                    "peer direct message"
                },
            )),
            None,
            Some(ResumeContext {
                suppress_user_event: !operator,
                goal_reactivation: operator.then(|| {
                    crate::execution::jobs::GoalReactivation::operator_message("operator-message")
                }),
                ..Default::default()
            }),
        )
        .unwrap();
    }
    async fn owned_event_data(orch: &Orchestrator, event_type: &str) -> Vec<String> {
        let event_type = event_type.to_string();
        orch.db.local.read(|conn| { let event_type = event_type.clone(); Box::pin(async move {
            let mut rows = conn.query("SELECT data FROM events WHERE run_id='run-1' AND event_type=?1 ORDER BY sequence", (event_type,)).await?;
            let mut result = Vec::new();
            while let Some(row) = rows.next().await? { result.push(row.text(0)?); }
            Ok(result)
        }) }).await.unwrap()
    }
    #[tokio::test]
    async fn only_the_toggle_lifts_an_operator_stop() {
        let (orch, record, requests, goal_status) = owned_goal_env().await;
        assert!(
            suspend(&orch, &orch.db.local, &record)
                .await
                .unwrap()
                .parked()
                .await
        );
        let (entered, release) = hold_owned_continuation(&record);
        let resolving = resolve(&orch, &orch.db.local, &record, "real timeout result", false);
        let stopping = async {
            entered.await.unwrap();
            crate::orchestrator::lifecycle::operator_stop_run(
                &orch,
                &record.run_id,
                crate::orchestrator::lifecycle::StopOrigin::StopButton,
            )
            .unwrap();
            release.send(()).unwrap();
        };
        let (resolved, ()) = tokio::join!(resolving, stopping);
        resolved.unwrap();
        assert_eq!(owned_active_requests(&requests), 0);
        assert!(owned_prompts(&requests)[0].contains("real timeout result"));
        assert_eq!(tool_results(&orch).await.len(), 1);
        finish_owned_delivery(&orch).await;
        deliver_owned_attention(&orch, false).await;
        assert_eq!(owned_active_requests(&requests), 0);
        finish_owned_delivery(&orch).await;
        deliver_owned_attention(&orch, true).await;
        assert_eq!(
            owned_active_requests(&requests),
            0,
            "an operator message runs its turn without turning the goal on"
        );
        let prompts = owned_prompts(&requests);
        assert_eq!(prompts.len(), 3);
        assert_eq!(*goal_status.lock().unwrap(), "paused");
        assert_eq!(
            crate::execution::jobs::goal_intent_for_job(&orch, &record.job_id).unwrap(),
            crate::execution::jobs::GoalIntent::Off
        );

        let state = crate::execution::jobs::set_job_goal_intent(
            &orch,
            &record.job_id,
            crate::execution::jobs::GoalIntent::On,
        )
        .unwrap();
        assert_eq!(state.intent, crate::execution::jobs::GoalIntent::On);
        assert_eq!(owned_active_requests(&requests), 1);
        assert_eq!(*goal_status.lock().unwrap(), "active");
    }
    #[tokio::test]
    async fn owned_complete_remains_terminal_across_resolution_peer_and_operator() {
        let (orch, record, requests, goal_status) = owned_goal_env().await;
        assert!(
            suspend(&orch, &orch.db.local, &record)
                .await
                .unwrap()
                .parked()
                .await
        );
        *goal_status.lock().unwrap() = "complete".into();
        resolve(&orch, &orch.db.local, &record, "completed batch", false)
            .await
            .unwrap();
        finish_owned_delivery(&orch).await;
        deliver_owned_attention(&orch, false).await;
        finish_owned_delivery(&orch).await;
        deliver_owned_attention(&orch, true).await;
        assert_eq!(owned_active_requests(&requests), 0);
        let prompts = owned_prompts(&requests);
        assert_eq!(prompts.len(), 3);
        assert_eq!(tool_results(&orch).await.len(), 1);
        assert!(owned_event_data(&orch, "system:codex_goal_reactivated")
            .await
            .is_empty());
        assert_eq!(*goal_status.lock().unwrap(), "complete");
    }
    #[tokio::test]
    async fn owned_stale_inflight_wait_cannot_lift_newer_wait() {
        let (orch, a, requests, goal_status) = owned_goal_env().await;
        assert!(
            suspend(&orch, &orch.db.local, &a)
                .await
                .unwrap()
                .parked()
                .await
        );
        let b = Record {
            id: cairn_common::ids::mint_child(&a.run_id),
            turn_id: cairn_common::ids::mint_child(&a.session_id),
            tool_use_id: "tool-2".into(),
            ..a.clone()
        };
        assert_ne!(a.id, b.id);
        let (entered, release) = hold_owned_continuation(&a);
        let resolving = resolve(&orch, &orch.db.local, &a, "A result", false);
        let newer_park = async {
            entered.await.unwrap();
            orch.db.local.execute(
                "INSERT INTO turns(id,session_id,run_id,job_id,sequence,state,start_reason,created_at,updated_at) VALUES(?1,'session-1','run-1','job-1',(SELECT MAX(sequence)+1 FROM turns WHERE session_id='session-1'),'running','follow_up',1,1)",
                (b.turn_id.clone(),),
            ).await.unwrap();
            orch.process_state
                .set_current_turn_id(&b.run_id, Some(&b.turn_id));
            assert!(
                suspend(&orch, &orch.db.local, &b)
                    .await
                    .unwrap()
                    .parked()
                    .await
            );
            release.send(()).unwrap();
        };
        let (resolved, ()) = tokio::join!(resolving, newer_park);
        resolved.unwrap();
        assert_eq!(
            owned_active_requests(&requests),
            0,
            "A must not consume B's pause"
        );
        let prompts = owned_prompts(&requests);
        assert_eq!(prompts.len(), 1);
        assert!(prompts[0].contains("A result"));
        assert_eq!(tool_results(&orch).await.len(), 1);
        assert_eq!(
            load_resolution(&orch.db.local, &b.id)
                .await
                .unwrap()
                .unwrap()
                .0,
            "pending"
        );
        finish_owned_delivery(&orch).await;
        resolve(&orch, &orch.db.local, &b, "B result", false)
            .await
            .unwrap();
        assert_eq!(owned_active_requests(&requests), 1);
        assert_eq!(tool_results(&orch).await.len(), 2);
        let prompts = owned_prompts(&requests);
        assert_eq!(prompts.len(), 2);
        assert!(prompts[1].contains("B result"));
        assert_eq!(*goal_status.lock().unwrap(), "active");
    }
    #[tokio::test]
    async fn run_batch_park_owns_native_goal_before_handoff_and_resumes_original_call() {
        let (orch, record, _) = durable_env().await;
        let record = run_batch_record(&record, false);
        let (stdin, requests, _) = crate::backends::codex::scripted_durable_wait_stdin_for_test(
            "native-thread",
            "provider-predecessor",
        );
        let child = Arc::new(std::sync::Mutex::new(None));
        let stdin = Arc::new(std::sync::Mutex::new(Some(stdin)));
        let mut handle = crate::agent_process::process::RunHandle::new(
            child,
            stdin,
            Some("session-1".to_string()),
            Some("job-1".to_string()),
        );
        handle.backend = Some("codex".to_string());
        handle.begin_turn("pred-turn");
        orch.process_state
            .processes
            .lock()
            .unwrap()
            .register("run-1".to_string(), handle);

        let handoff = suspend(&orch, &orch.db.local, &record).await.unwrap();
        {
            let sent = requests.lock().unwrap();
            assert_eq!(
                sent.len(),
                2,
                "pause is acknowledged before handoff returns"
            );
            assert_eq!(sent[0]["method"], "thread/goal/get");
            assert_eq!(sent[1]["method"], "thread/goal/set");
            assert_eq!(sent[1]["params"]["status"], "paused");
        }
        assert_eq!(wait_state(&orch).await, "pending");
        assert_eq!(turn_state_of(&orch, "pred-turn").await, "yielded");
        assert!(matches!(
            crate::execution::jobs::admit_codex_goal_turn(
                &orch,
                orch.db.local.clone(),
                "run-1",
                "session-1",
                "job-1",
                "provider-raced-goal",
                Some("pred-turn"),
            )
            .unwrap(),
            crate::execution::jobs::CodexGoalTurnAdmission::Deferred { .. }
        ));
        assert_eq!(
            orch.db
                .local
                .query_one(
                    "SELECT COUNT(*) FROM turns WHERE job_id='job-1'",
                    (),
                    |row| { row.i64(0) }
                )
                .await
                .unwrap(),
            1,
            "a raced provider goal must not mint a Cairn successor"
        );

        assert!(handoff.parked().await);
        {
            let sent = requests.lock().unwrap();
            assert_eq!(sent.len(), 5);
            assert_eq!(sent[2]["method"], "thread/goal/get");
            assert_eq!(sent[3]["method"], "thread/goal/set");
            assert_eq!(sent[3]["params"]["status"], "paused");
            assert_eq!(sent[4]["method"], "turn/interrupt");
            assert!(sent.iter().all(|request| request["method"] != "turn/start"));
        }

        resolve(&orch, &orch.db.local, &record, ELAPSED, false)
            .await
            .unwrap();
        let results = tool_results(&orch).await;
        assert_eq!(results.len(), 1);
        assert_eq!(results[0].0.as_deref(), Some("pred-turn"));
        assert!(results[0].1.contains("tool-1"));
        assert!(results[0].1.contains("elapsed"));
        let successors = wait_resolved_turns(&orch).await;
        assert_eq!(successors.len(), 1);
        assert_eq!(successors[0].1, "running");
        assert_eq!(
            orch.db
                .local
                .query_one(
                    "SELECT successor_turn_id FROM agent_waits WHERE id='wait-1'",
                    (),
                    |row| row.text(0),
                )
                .await
                .unwrap(),
            successors[0].0,
            "the resolver owns the WaitResolved successor"
        );
    }
    #[tokio::test]
    async fn duplicate_answer_and_poll_wakes_emit_one_update_result_and_successor() {
        let (orch, mut record, _) = durable_env().await;
        register_warm(&orch);
        let gateway = Arc::new(FakeMcpGateway::default());
        gateway
            .task_outcomes
            .lock()
            .unwrap()
            .push_back(Ok(McpTaskOutcome::Complete(McpToolCallResult::from_text(
                "race complete",
            ))));
        assert!(orch.set_mcp_gateway(gateway.clone()).is_ok());
        let mut state = mcp_state();
        mcp_continuation::set_task(
            &mut state,
            "task-race".into(),
            1,
            chrono::Utc::now().timestamp_millis() - 1_000,
            Some(30_000),
        );
        state.pending_input_requests = Some(serde_json::json!([{"id":"choice"}]));
        state.task_input_pending = true;
        record.condition = Condition::McpContinuation { state };
        record.deadline = None;
        insert(&orch.db.local, &record).await.unwrap();
        leave_prompt_pending_after_host_loss(&orch, &record).await;
        answer_latest_prompt(&orch, serde_json::json!({"choice":"a"})).await;

        tokio::join!(reconcile(&orch), reconcile(&orch));
        wait_for_reconciled_resolution(&orch).await;

        let (update_count, updated_task) = {
            let updates = gateway.updates.lock().unwrap();
            (updates.len(), updates[0].0.clone())
        };
        assert_eq!(update_count, 1);
        assert_eq!(updated_task, "task-race");
        assert_eq!(
            gateway.task_polls.lock().unwrap().as_slice(),
            &["task-race"]
        );
        assert_eq!(tool_result_count(&orch).await, 1);
        assert_eq!(wait_resolved_turns(&orch).await.len(), 1);
    }
    const FIRST_SHOT: &[u8] = b"\x89PNG\r\n\x1a\nfirst";
    const SECOND_SHOT: &[u8] = b"\x89PNG\r\n\x1a\nsecond";
    fn encoded(bytes: &[u8]) -> String {
        use base64::Engine as _;
        base64::engine::general_purpose::STANDARD.encode(bytes)
    }
    fn screenshots_and_a_link() -> McpToolCallResult {
        use cairn_common::read::ImageBlock;
        let text = "voilà\n[linked resource] res://report\ndone";
        McpToolCallResult {
            text: text.into(),
            images: vec![
                ImageBlock::inline("image/png", encoded(FIRST_SHOT)).placed_at("voilà\n".len()),
                ImageBlock::inline("image/png", encoded(SECOND_SHOT))
                    .placed_at(text.find("done").unwrap()),
            ],
            links: vec![McpResourceDef {
                uri: "res://report".into(),
                ..McpResourceDef::default()
            }],
        }
    }
    fn completing_task(orch: &Orchestrator, result: McpToolCallResult) -> Arc<FakeMcpGateway> {
        let gateway = Arc::new(FakeMcpGateway::default());
        gateway
            .task_outcomes
            .lock()
            .unwrap()
            .push_back(Ok(McpTaskOutcome::Complete(result)));
        assert!(orch.set_mcp_gateway(gateway.clone()).is_ok());
        gateway
    }
    fn polling_condition() -> Condition {
        let mut state = mcp_state();
        mcp_continuation::set_task(
            &mut state,
            "task-1".into(),
            1,
            chrono::Utc::now().timestamp_millis() - 1_000,
            Some(30_000),
        );
        Condition::McpContinuation { state }
    }
    async fn stored_answer(orch: &Orchestrator, tool_use_id: &str) -> String {
        tool_results(orch)
            .await
            .iter()
            .map(|(_, data)| serde_json::from_str::<serde_json::Value>(data).unwrap())
            .find(|event| event["toolUseId"] == tool_use_id)
            .expect("the call was answered")["toolResult"]
            .as_str()
            .unwrap()
            .to_string()
    }
    fn assert_screenshots_and_link_in_order(answer: &str) {
        let uris: Vec<String> = cairn_uri::scan_markdown_stored_images(answer)
            .into_iter()
            .map(|found| found.uri)
            .collect();
        let [first, second] = uris.as_slice() else {
            panic!("two citations: {answer}");
        };
        assert_eq!(
            answer,
            format!(
                "voilà\n![image]({first})\n[linked resource] res://report\n![image]({second})\ndone\n\n\
                 Linked resources (references only — nothing was fetched):\n  \
                 - read: cairn://mcp/fake/res://report"
            )
        );
    }
    fn sent_images(requests: &OwnedGoalRequests) -> Vec<String> {
        let requests = requests.lock().unwrap();
        let turn = requests
            .iter()
            .find(|request| request["method"] == "turn/start")
            .expect("the call resumed");
        turn["params"]["input"]
            .as_array()
            .unwrap()
            .iter()
            .filter(|part| part["type"] == "image")
            .map(|part| {
                let url = part["url"].as_str().unwrap();
                url.split_once(',').unwrap().1.to_string()
            })
            .collect()
    }
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_continuation_delivers_its_screenshots_and_links_in_order() {
        let (orch, base, requests, _) = owned_goal_env().await;
        let gateway = completing_task(&orch, screenshots_and_a_link());
        let record = Record {
            condition: polling_condition(),
            ..base
        };
        assert!(
            suspend(&orch, &orch.db.local, &record)
                .await
                .unwrap()
                .parked()
                .await
        );
        let db = orch.db.local.clone();

        let before_restart =
            drive_mcp_until_terminal(orch.clone(), db.clone(), record.clone()).await;
        assert_screenshots_and_link_in_order(
            &mcp_continuation::completed_text(&before_restart).unwrap(),
        );
        let result = drive_mcp_until_terminal(orch.clone(), db.clone(), record.clone()).await;
        assert_eq!(
            gateway.task_polls.lock().unwrap().len(),
            1,
            "a persisted completion is not fetched again"
        );
        for shot in [FIRST_SHOT, SECOND_SHOT] {
            assert!(!result.contains(&encoded(shot)), "{result}");
        }

        resolve(&orch, &db, &record, &result, false).await.unwrap();
        let answer = stored_answer(&orch, "tool-1").await;
        assert_screenshots_and_link_in_order(&answer);
        let prompts = owned_prompts(&requests);
        assert_eq!(prompts.len(), 1);
        assert!(prompts[0].ends_with(&answer), "{}", prompts[0]);
        assert_eq!(
            sent_images(&requests),
            [encoded(FIRST_SHOT), encoded(SECOND_SHOT)]
        );
    }
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_sibling_that_answers_last_carries_the_continuations_screenshots() {
        let (orch, base, requests, _) = owned_goal_env().await;
        completing_task(&orch, screenshots_and_a_link());
        let mcp = Record {
            condition: polling_condition(),
            ..base.clone()
        };
        let timer = Record {
            id: cairn_common::ids::mint_child(&base.run_id),
            tool_use_id: "tool-2".into(),
            condition: Condition::Duration,
            ..base
        };
        let db = orch.db.local.clone();
        for record in [&mcp, &timer] {
            assert!(suspend(&orch, &db, record).await.unwrap().parked().await);
        }
        let result = drive_mcp_until_terminal(orch.clone(), db.clone(), mcp.clone()).await;
        resolve(&orch, &db, &mcp, &result, false).await.unwrap();
        assert!(owned_prompts(&requests).is_empty());
        resolve(&orch, &db, &timer, ELAPSED, false).await.unwrap();

        let prompts = owned_prompts(&requests);
        assert_eq!(prompts.len(), 1);
        let answer = stored_answer(&orch, "tool-1").await;
        assert!(prompts[0].contains(&answer), "{}", prompts[0]);
        assert!(prompts[0].contains(ELAPSED), "{}", prompts[0]);
        assert_eq!(
            sent_images(&requests),
            [encoded(FIRST_SHOT), encoded(SECOND_SHOT)]
        );
    }
    #[tokio::test]
    async fn a_continuation_names_an_image_it_could_not_store() {
        let (orch, mut record, _) = durable_env().await;
        completing_task(
            &orch,
            McpToolCallResult {
                text: "the rest".into(),
                images: vec![cairn_common::read::ImageBlock::inline("image/png", "%%%")],
                links: Vec::new(),
            },
        );
        record.condition = polling_condition();
        insert(&orch.db.local, &record).await.unwrap();
        let db = orch.db.local.clone();
        let result = drive_mcp_until_terminal(orch, db, record).await;
        let text = mcp_continuation::completed_text(&result).unwrap();
        assert!(
            text.starts_with("the rest\n[image not stored: malformed base64"),
            "{text}"
        );
    }
    #[tokio::test]
    async fn one_shot_drive_returns_while_prompt_or_future_poll_is_pending() {
        let (orch, mut record, _) = durable_env().await;
        let gateway = Arc::new(FakeMcpGateway::default());
        assert!(orch.set_mcp_gateway(gateway.clone()).is_ok());
        let mut prompt_state = mcp_state();
        prompt_state.pending_input_requests = Some(serde_json::json!([{"id":"approval"}]));
        record.condition = Condition::McpContinuation {
            state: prompt_state,
        };
        insert(&orch.db.local, &record).await.unwrap();

        assert_eq!(
            mcp_continuation::drive(orch.clone(), orch.db.local.clone(), record.clone()).await,
            mcp_continuation::DriveOutcome::Pending
        );
        assert_eq!(
            mcp_continuation::drive(orch.clone(), orch.db.local.clone(), record.clone()).await,
            mcp_continuation::DriveOutcome::Pending
        );

        let mut future = mcp_state();
        mcp_continuation::set_task(
            &mut future,
            "future-task".into(),
            60_000,
            chrono::Utc::now().timestamp_millis(),
            Some(120_000),
        );
        mcp_continuation::store(&orch.db.local, &record.id, &future)
            .await
            .unwrap();
        assert_eq!(
            mcp_continuation::drive(orch.clone(), orch.db.local.clone(), record).await,
            mcp_continuation::DriveOutcome::Pending
        );
        assert!(gateway.task_polls.lock().unwrap().is_empty());
    }
    #[tokio::test]
    async fn mcp_input_prompt_consumes_one_answer_and_completes_the_original_call_once() {
        let (orch, mut record, _) = durable_env().await;
        register_warm(&orch);
        let gateway = Arc::new(FakeMcpGateway::default());
        gateway
            .call_outcomes
            .lock()
            .unwrap()
            .push_back(McpCallOutcome::Complete(McpToolCallResult::from_text(
                "finished",
            )));
        assert!(orch.set_mcp_gateway(gateway.clone()).is_ok());
        let mut state = mcp_state();
        state.pending_input_requests = Some(serde_json::json!([{"id":"approval"}]));
        state.request_state = Some("round-1".into());
        record.condition = Condition::McpContinuation { state };
        record.deadline = None;
        insert(&orch.db.local, &record).await.unwrap();

        let driver = cairn_common::task::spawn(drive_mcp_until_terminal(
            orch.clone(),
            orch.db.local.clone(),
            record.clone(),
        ));
        let prompt_id = answer_latest_prompt(&orch, serde_json::json!({"approval":true})).await;
        let result = driver.await.unwrap();
        assert!(result.contains("finished"), "{result}");
        let prompt = orch
            .db
            .local
            .query_one(
                "SELECT mcp_wait_id,turn_id FROM prompts WHERE id=?1",
                (prompt_id,),
                |r| Ok((r.text(0)?, r.opt_text(1)?)),
            )
            .await
            .unwrap();
        assert_eq!(
            prompt,
            ("wait-1".into(), None),
            "prompt must be visibly owned by the MCP wait, not an independent turn"
        );
        assert_eq!(
            gateway.calls.lock().unwrap()[0].0,
            Some(serde_json::json!({"approval":true}))
        );

        resolve(&orch, &orch.db.local, &record, &result, false)
            .await
            .unwrap();
        assert_eq!(tool_result_count(&orch).await, 1);
        let correlation = orch.db.local.query_one("SELECT run_id,json_extract(data,'$.toolUseId') FROM events WHERE event_type='tool_result'", (), |r| Ok((r.text(0)?, r.text(1)?))).await.unwrap();
        assert_eq!(correlation, ("run-1".into(), "tool-1".into()));
    }
    #[tokio::test]
    async fn persisted_continue_tool_replays_same_operation_after_dispatch_crash() {
        use mcp_continuation::{load, PendingOperation};
        let (orch, mut record, _) = durable_env().await;
        let gateway = Arc::new(FakeMcpGateway::default());
        gateway
            .fail_call_after_dispatch
            .store(true, Ordering::SeqCst);
        gateway
            .call_outcomes
            .lock()
            .unwrap()
            .push_back(McpCallOutcome::Complete(McpToolCallResult::from_text(
                "replayed",
            )));
        assert!(orch.set_mcp_gateway(gateway.clone()).is_ok());
        let mut state = mcp_state();
        state.pending_operation = Some(PendingOperation::ContinueTool {
            operation_id: "stable-continue".into(),
            input_responses: serde_json::json!({"approval": true}),
            request_state: Some("round-1".into()),
        });
        record.condition = Condition::McpContinuation { state };
        insert(&orch.db.local, &record).await.unwrap();

        let first =
            drive_mcp_until_terminal(orch.clone(), orch.db.local.clone(), record.clone()).await;
        assert!(first.contains("injected crash"), "{first}");
        assert!(load(&orch.db.local, &record.id)
            .await
            .unwrap()
            .unwrap()
            .pending_operation
            .is_some());
        let db = orch.db.local.clone();
        let second = drive_mcp_until_terminal(orch, db, record).await;
        assert!(second.contains("replayed"), "{second}");
        let calls = gateway.calls.lock().unwrap();
        assert_eq!(calls.len(), 2);
        assert_eq!(calls[0].2.as_deref(), Some("stable-continue"));
        assert_eq!(calls[1].2, calls[0].2);
    }
    #[tokio::test]
    async fn persisted_update_task_replays_same_operation_after_dispatch_crash() {
        use mcp_continuation::{load, PendingOperation};
        let (orch, mut record, _) = durable_env().await;
        let gateway = Arc::new(FakeMcpGateway::default());
        gateway
            .fail_update_after_dispatch
            .store(true, Ordering::SeqCst);
        gateway
            .task_outcomes
            .lock()
            .unwrap()
            .push_back(Ok(McpTaskOutcome::Complete(McpToolCallResult::from_text(
                "task replayed",
            ))));
        assert!(orch.set_mcp_gateway(gateway.clone()).is_ok());
        let mut state = mcp_state();
        mcp_continuation::set_task(
            &mut state,
            "task-1".into(),
            1,
            chrono::Utc::now().timestamp_millis() - 100,
            Some(30_000),
        );
        state.task_input_pending = true;
        state.pending_operation = Some(PendingOperation::UpdateTask {
            operation_id: "stable-update".into(),
            task_id: "task-1".into(),
            input_responses: serde_json::json!({"choice": "a"}),
        });
        record.condition = Condition::McpContinuation { state };
        insert(&orch.db.local, &record).await.unwrap();

        let first =
            drive_mcp_until_terminal(orch.clone(), orch.db.local.clone(), record.clone()).await;
        assert!(first.contains("injected crash"), "{first}");
        assert!(load(&orch.db.local, &record.id)
            .await
            .unwrap()
            .unwrap()
            .pending_operation
            .is_some());
        let db = orch.db.local.clone();
        let second = drive_mcp_until_terminal(orch, db, record).await;
        assert!(second.contains("task replayed"), "{second}");
        let updates = gateway.updates.lock().unwrap();
        assert_eq!(updates.len(), 2);
        assert_eq!(updates[0].2.as_deref(), Some("stable-update"));
        assert_eq!(updates[1].2, updates[0].2);
    }
    #[tokio::test]
    #[allow(clippy::single_element_loop)]
    async fn mcp_task_failed_cancelled_lost_and_ttl_are_terminal_errors() {
        for (outcome, expected) in [(Some(Err("task was lost".into())), "task was lost")] {
            let (orch, mut record, _) = durable_env().await;
            let gateway = Arc::new(FakeMcpGateway::default());
            if let Some(outcome) = outcome {
                gateway.task_outcomes.lock().unwrap().push_back(outcome);
            }
            assert!(orch.set_mcp_gateway(gateway).is_ok());
            let mut state = mcp_state();
            mcp_continuation::set_task(
                &mut state,
                "task-1".into(),
                1,
                chrono::Utc::now().timestamp_millis() - 100,
                Some(30_000),
            );
            if expected.contains("TTL") {
                state.deadline_ms = Some(chrono::Utc::now().timestamp_millis() - 1);
            }
            record.condition = Condition::McpContinuation { state };
            record.deadline = None;
            insert(&orch.db.local, &record).await.unwrap();
            let db = orch.db.local.clone();
            let result = drive_mcp_until_terminal(orch, db, record).await;
            assert!(result.contains(expected), "expected {expected}: {result}");
        }
    }
    #[tokio::test]
    async fn late_durable_park_preserves_native_goal_successor_and_duplicate_result() {
        use crate::agent_process::completion::{
            SessionLifetime, SessionTurnCompletion, SessionTurnOutcome, TurnFailureDisposition,
        };
        use crate::orchestrator::lifecycle::{apply_codex_turn_completion, CodexTurnContext};
        let (orch, record, requests, goal_status) = owned_goal_env().await;
        let identity = orch
            .process_state
            .capture_process_identity(&record.run_id)
            .unwrap();
        let owner = orch
            .process_state
            .capture_turn_owner(&record.run_id, &record.turn_id)
            .unwrap();
        apply_codex_turn_completion(
            &orch,
            &orch.db.local,
            &orch.services.emitter,
            &record.run_id,
            Some(&record.session_id),
            SessionTurnCompletion {
                outcome: SessionTurnOutcome::Completed,
                usage: Default::default(),
                session_lifetime: SessionLifetime::Persistent,
            },
            CodexTurnContext {
                accounting_only: false,
                process_identity: identity.clone(),
                owner: Some(owner.clone()),
                failure_disposition: TurnFailureDisposition::Unhandled,
                fatal_cause: None,
            },
        );
        let admission = crate::execution::jobs::admit_codex_goal_turn(
            &orch,
            orch.db.local.clone(),
            &record.run_id,
            &record.session_id,
            &record.job_id,
            "native-successor",
            None,
        )
        .unwrap();
        let crate::execution::jobs::CodexGoalTurnAdmission::Admitted(successor) = admission else {
            panic!("native successor must be admitted before the late wait");
        };
        orch.process_state
            .begin_turn_if_identity(&identity, &successor)
            .unwrap();
        let requests_before = requests.lock().unwrap().len();

        let handoff = suspend(&orch, &orch.db.local, &record).await.unwrap();
        assert_eq!(
            orch.process_state
                .get_current_turn_id(&record.run_id)
                .as_deref(),
            Some(successor.as_str())
        );
        assert!(handoff.parked().await);
        for _ in 0..2 {
            crate::orchestrator::lifecycle::park_owned_turn(&orch, &record.run_id, Some(&owner))
                .unwrap();
            resolve(&orch, &orch.db.local, &record, ELAPSED, false)
                .await
                .unwrap();
            assert_eq!(
                orch.process_state
                    .get_current_turn_id(&record.run_id)
                    .as_deref(),
                Some(successor.as_str())
            );
        }
        assert_eq!(
            requests.lock().unwrap().len(),
            requests_before,
            "late park must send no pause, interrupt, or prompt"
        );
        assert_eq!(*goal_status.lock().unwrap(), "active");
        assert_eq!(tool_results(&orch).await.len(), 1);
        assert!(
            wait_resolved_turns(&orch).await.is_empty(),
            "the existing native successor owns the single continuation"
        );
        assert_eq!(
            load_resolution(&orch.db.local, &record.id)
                .await
                .unwrap()
                .unwrap()
                .0,
            "resolved"
        );
    }
    #[tokio::test]
    async fn native_goal_turn_waits_for_durable_suspension_successor() {
        let (orch, record, _) = durable_env().await;
        crate::execution::jobs::admit_codex_goal_turn(
            &orch,
            orch.db.local.clone(),
            "run-1",
            "session-1",
            "job-1",
            "provider-without-wait",
            None,
        )
        .expect_err("a running head without a durable wait is an invariant failure");

        insert(&orch.db.local, &record).await.unwrap();

        for provider_turn_id in ["provider-parked", "provider-parked"] {
            assert_eq!(
                crate::execution::jobs::admit_codex_goal_turn(
                    &orch,
                    orch.db.local.clone(),
                    "run-1",
                    "session-1",
                    "job-1",
                    provider_turn_id,
                    None,
                )
                .unwrap(),
                crate::execution::jobs::CodexGoalTurnAdmission::Deferred {
                    predecessor_turn_id: "pred-turn".to_string(),
                    fence: cairn_session::backends::codex::runtime::GoalTurnFence::DurableWait,
                }
            );
        }
        assert!(wait_resolved_turns(&orch).await.is_empty());

        register_warm(&orch);
        resolve(&orch, &orch.db.local, &record, ELAPSED, false)
            .await
            .unwrap();
        let successors = wait_resolved_turns(&orch).await;
        assert_eq!(successors.len(), 1);
        assert_eq!(successors[0].1, "running");

        for _ in 0..2 {
            assert_eq!(
                crate::execution::jobs::admit_codex_goal_turn(
                    &orch,
                    orch.db.local.clone(),
                    "run-1",
                    "session-1",
                    "job-1",
                    "provider-resumed",
                    Some(&successors[0].0),
                )
                .unwrap(),
                crate::execution::jobs::CodexGoalTurnAdmission::Admitted(successors[0].0.clone())
            );
        }
        assert_eq!(wait_resolved_turns(&orch).await.len(), 1);
    }
    #[tokio::test(flavor = "multi_thread")]
    async fn a_parked_wait_still_lands_after_its_idle_process_is_released() {
        for grounds in [
            crate::orchestrator::lifecycle::RetireGrounds::PipePressure,
            crate::orchestrator::lifecycle::RetireGrounds::PipeBudget,
        ] {
            parked_wait_lands_after_release(grounds).await;
        }
    }

    async fn parked_wait_lands_after_release(
        grounds: crate::orchestrator::lifecycle::RetireGrounds,
    ) {
        let (mut orch, record, _) = durable_env().await;
        orch.warm_gc = Some(Arc::new(crate::agent_process::gc::WarmProcessGC::new(6)));
        insert(&orch.db.local, &record).await.unwrap();
        orch.db
            .local
            .execute(
                "INSERT INTO job_terminals(id,job_id,session_id,command,status,created_at,slug)
                 VALUES('terminal','job-1','terminal-session','sleep 100','running',1,'dev')",
                (),
            )
            .await
            .unwrap();
        register_warm(&orch);
        let released = crate::orchestrator::lifecycle::retire_unowned_idle(&orch, "run-1", grounds);
        assert!(released.is_ok(), "{released:?}");
        assert!(!orch.process_state.is_warm("run-1"));

        let resolved = resolve(&orch, &orch.db.local, &record, ELAPSED, false).await;
        let successors = wait_resolved_turns(&orch).await;
        assert_eq!(successors.len(), 1, "the wake lands ({resolved:?})");
        let successor = successors[0].0.clone();
        let text = |sql: &'static str, id: String| {
            let db = orch.db.local.clone();
            async move { db.query_one(sql, (id,), |row| row.text(0)).await.unwrap() }
        };
        assert_eq!(
            text("SELECT job_id FROM turns WHERE id=?1", successor).await,
            "job-1"
        );
        assert_eq!(
            text(
                "SELECT status FROM sessions WHERE id=?1",
                "session-1".into()
            )
            .await,
            "open"
        );
        assert_eq!(
            text(
                "SELECT status FROM job_terminals WHERE id=?1",
                "terminal".into()
            )
            .await,
            "running"
        );
    }
    async fn turn_state_of(orch: &Orchestrator, id: &str) -> String {
        let id = id.to_string();
        orch.db
            .local
            .query_one("SELECT state FROM turns WHERE id=?1", (id,), |r| r.text(0))
            .await
            .unwrap()
    }
    const ELAPSED: &str = r#"{"outcome":"elapsed","elapsedMs":1,"deadlineMs":1}"#;
    const EXITED: &str = r#"{"outcome":"exited","terminal":"t","exitCode":0}"#;
    async fn tool_result_errors(orch: &Orchestrator) -> Vec<bool> {
        tool_results(orch)
            .await
            .into_iter()
            .map(|(_, data)| {
                let event: serde_json::Value = serde_json::from_str(&data).unwrap();
                event
                    .get("isError")
                    .or_else(|| event.get("is_error"))
                    .and_then(serde_json::Value::as_bool)
                    .unwrap_or(false)
            })
            .collect()
    }
    #[tokio::test]
    async fn a_resumed_answer_carries_its_error_flag() {
        let (orch, record, _) = durable_env().await;
        insert(&orch.db.local, &record).await.unwrap();
        register_warm(&orch);
        resolve(
            &orch,
            &orch.db.local,
            &record,
            Answer::new("1 of 1 item failed: item 1 exited 1.", true),
            false,
        )
        .await
        .unwrap();
        assert_eq!(tool_result_errors(&orch).await, vec![true]);
        assert!(stored_is_error(&orch.db.local, &record.id).await.unwrap());

        let (orch, record, _) = durable_env().await;
        insert(&orch.db.local, &record).await.unwrap();
        register_warm(&orch);
        resolve(&orch, &orch.db.local, &record, ELAPSED, false)
            .await
            .unwrap();
        assert_eq!(tool_result_errors(&orch).await, vec![false]);
    }
    #[tokio::test]
    async fn a_replayed_resolution_keeps_its_recorded_error_flag() {
        let (orch, base, _) = durable_env().await;
        let record = Record {
            id: "wait-error-replay".into(),
            ..base
        };
        insert(&orch.db.local, &record).await.unwrap();
        register_warm(&orch);
        arm_result_append_failures(&record.id, 1);

        drive_resolution(
            &orch,
            &orch.db.local,
            &record,
            Answer::new("Run cancelled before it finished.", true),
            false,
        )
        .await;

        assert_eq!(tool_result_errors(&orch).await, vec![true]);
    }
    #[tokio::test]
    async fn durable_duration_resolves_once_with_single_successor_and_resumes_warm() {
        use crate::execution::queue::tests::{admit, assert_a_claim_spares, seed_stored_status};
        let (orch, record, _) = durable_env().await;
        seed_stored_status(&orch.db.local).await;
        admit(&orch, "job-1").await;
        assert_a_claim_spares(&orch, "e", "with the turn running").await;
        insert(&orch.db.local, &record).await.unwrap();
        assert_a_claim_spares(&orch, "e", "with the turn parked on its wait").await;
        register_warm(&orch);

        resolve(&orch, &orch.db.local, &record, ELAPSED, false)
            .await
            .unwrap();
        assert_a_claim_spares(&orch, "e", "once the wait resumes its successor").await;

        let successors = wait_resolved_turns(&orch).await;
        assert_eq!(successors.len(), 1, "exactly one WaitResolved successor");
        assert_eq!(successors[0].1, "running", "successor started on resume");
        assert_eq!(tool_result_count(&orch).await, 1);
        assert_eq!(turn_state_of(&orch, "pred-turn").await, "yielded");
        assert_eq!(wait_state(&orch).await, "resolved");
        assert_eq!(
            orch.process_state.get_current_turn_id("run-1").as_deref(),
            Some(successors[0].0.as_str()),
            "warm process resumed onto the successor turn"
        );
    }
    #[tokio::test]
    async fn a_failed_result_append_is_retried_without_a_restart() {
        let (orch, base, _) = durable_env().await;
        let record = Record {
            id: "wait-append-flake".into(),
            ..base
        };
        insert(&orch.db.local, &record).await.unwrap();
        register_warm(&orch);
        arm_result_append_failures(&record.id, 1);

        drive_resolution(&orch, &orch.db.local, &record, ELAPSED, false).await;

        assert_eq!(
            tool_results(&orch).await.len(),
            1,
            "the call is answered once, without a restart"
        );
        assert_eq!(wait_row(&orch, &record.id).await.0, "resolved");
        let successors = wait_resolved_turns(&orch).await;
        assert_eq!(successors.len(), 1, "exactly one WaitResolved successor");
        assert_eq!(successors[0].1, "running", "the turn resumed");
        assert!(
            live_resolvers(&orch).is_empty(),
            "the guard is released once the resolution lands"
        );
    }
    #[tokio::test]
    async fn a_failing_resolution_for_a_finished_job_settles_instead_of_retrying() {
        let (orch, base, _) = durable_env().await;
        let record = Record {
            id: "wait-finished-job".into(),
            ..base
        };
        insert(&orch.db.local, &record).await.unwrap();
        register_warm(&orch);
        orch.db
            .local
            .execute("UPDATE jobs SET status='cancelled' WHERE id='job-1'", ())
            .await
            .unwrap();
        arm_result_append_failures(&record.id, 50);

        drive_resolution(&orch, &orch.db.local, &record, ELAPSED, false).await;

        let (state, resolution, _) = wait_row(&orch, &record.id).await;
        assert_eq!(state, "cancelled");
        let resolution = resolution.unwrap();
        assert!(
            resolution.contains("elapsedMs"),
            "the stored result is kept: {resolution}"
        );
        assert_eq!(
            remaining_result_append_failures(&record.id),
            49,
            "settled after one failure, not retried"
        );
        assert!(wait_resolved_turns(&orch).await.is_empty());
    }
    async fn set_resolving(orch: &Orchestrator, id: &str, resolution: &str, age: Duration) {
        let at = chrono::Utc::now().timestamp_millis() - age.as_millis() as i64;
        orch.db
            .local
            .execute(
                "UPDATE agent_waits SET state='resolving',resolution_json=?2,resolving_at=?3 WHERE id=?1",
                (id.to_string(), resolution.to_string(), at),
            )
            .await
            .unwrap();
    }
    const STALE: Duration = Duration::from_secs(180);
    #[tokio::test]
    async fn the_sweep_redrives_a_stale_resolving_row_with_no_live_resolver() {
        let (orch, base, _) = durable_env().await;
        let record = Record {
            id: "wait-sweep-stale".into(),
            ..base
        };
        insert(&orch.db.local, &record).await.unwrap();
        register_warm(&orch);

        set_resolving(&orch, &record.id, ELAPSED, Duration::ZERO).await;
        assert_eq!(
            sweep_stuck_resolutions(&orch).await,
            SweepOutcome::default(),
            "a row that only just entered resolving is not stuck yet"
        );

        set_resolving(&orch, &record.id, ELAPSED, STALE).await;
        assert_eq!(
            sweep_stuck_resolutions(&orch).await,
            SweepOutcome {
                redriven: 1,
                settled: 0
            }
        );
        await_wait_state(&orch, &record.id, "resolved").await;

        assert_eq!(tool_results(&orch).await.len(), 1);
        let successors = wait_resolved_turns(&orch).await;
        assert_eq!(successors.len(), 1);
        assert_eq!(successors[0].1, "running");
    }
    #[tokio::test]
    async fn the_sweep_does_not_double_drive_a_resolver_in_collision_backoff() {
        let (orch, base, _) = durable_env().await;
        let record = Record {
            id: "wait-sweep-collision".into(),
            ..base
        };
        insert(&orch.db.local, &record).await.unwrap();
        insert_foreign_successor(&orch, "pending").await;
        register_warm(&orch);

        let driver = cairn_common::task::spawn({
            let (orch, record) = (orch.clone(), record.clone());
            async move {
                drive_resolution(&orch, &orch.db.local, &record, ELAPSED, false).await;
            }
        });
        for _ in 0..400 {
            if live_resolvers(&orch).contains(&record.id) && tool_result_count(&orch).await == 1 {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        assert!(live_resolvers(&orch).contains(&record.id));
        assert_eq!(wait_row(&orch, &record.id).await.0, "resolving");

        set_resolving(&orch, &record.id, ELAPSED, STALE).await;
        assert_eq!(
            sweep_stuck_resolutions(&orch).await,
            SweepOutcome::default(),
            "the sweep must not re-drive a row its live resolver holds"
        );

        orch.db
            .local
            .execute("UPDATE turns SET state='running' WHERE id='foreign'", ())
            .await
            .unwrap();
        tokio::time::timeout(Duration::from_secs(10), driver)
            .await
            .expect("the live resolver finishes once the foreign successor starts")
            .unwrap();

        assert_eq!(tool_results(&orch).await.len(), 1);
        assert!(wait_resolved_turns(&orch).await.is_empty());
        assert_eq!(wait_row(&orch, &record.id).await.0, "resolved");
        assert!(live_resolvers(&orch).is_empty());
    }
    #[tokio::test]
    async fn the_orphan_sweep_rearms_a_pending_wait_nothing_watches() {
        let (orch, base, _) = durable_env().await;
        let record = Record {
            id: "wait-orphaned".into(),
            ..base
        };
        insert(&orch.db.local, &record).await.unwrap();
        register_warm(&orch);
        assert_eq!(
            sweep_orphaned_waits(&orch).await,
            0,
            "a wait armed just now is still its arm path's"
        );

        let aged = chrono::Utc::now().timestamp_millis() - STALE.as_millis() as i64;
        orch.db
            .local
            .execute(
                "UPDATE agent_waits SET created_at=?2 WHERE id=?1",
                (record.id.clone(), aged),
            )
            .await
            .unwrap();
        let watching = claim_trigger(&orch, &record.id).unwrap();
        assert_eq!(sweep_orphaned_waits(&orch).await, 0, "a trigger watches it");
        drop(watching);
        let resolving = claim_resolver(&orch, &record.id).unwrap();
        assert_eq!(sweep_orphaned_waits(&orch).await, 0, "a resolver holds it");
        drop(resolving);

        assert_eq!(sweep_orphaned_waits(&orch).await, 1);
        await_wait_state(&orch, &record.id, "resolved").await;
        assert_eq!(sweep_orphaned_waits(&orch).await, 0);
        assert_eq!(tool_results(&orch).await.len(), 1);
        let successors = wait_resolved_turns(&orch).await;
        assert_eq!(successors.len(), 1, "exactly one WaitResolved successor");
    }
    #[tokio::test]
    async fn the_sweep_releases_a_stale_claim_with_no_event_but_not_a_fresh_one() {
        let (orch, base, _) = durable_env().await;
        let record = Record {
            id: "wait-sweep-claim".into(),
            ..base
        };
        insert(&orch.db.local, &record).await.unwrap();
        let call = SuspendedCall::of(&record);
        assert!(claim_result_delivery(&orch.db.local, &record.id)
            .await
            .unwrap());

        reclaim_interrupted_delivery(&orch.db.local, &call, Some(STUCK_AFTER)).await;
        assert!(
            wait_row(&orch, &record.id).await.2.is_some(),
            "a fresh claim may be a live append"
        );

        let old = chrono::Utc::now().timestamp_millis() - STALE.as_millis() as i64;
        orch.db
            .local
            .execute(
                "UPDATE agent_waits SET result_stored_at=?2 WHERE id=?1",
                (record.id.clone(), old),
            )
            .await
            .unwrap();
        reclaim_interrupted_delivery(&orch.db.local, &call, Some(STUCK_AFTER)).await;
        assert_eq!(
            wait_row(&orch, &record.id).await.2,
            None,
            "an old claim with nothing behind it is released"
        );
    }
    #[tokio::test]
    async fn a_stuck_row_whose_job_finished_is_settled_by_one_sweep_and_not_redriven() {
        let (orch, base, _) = durable_env().await;
        let record = Record {
            id: "wait-sweep-finished".into(),
            ..base
        };
        insert(&orch.db.local, &record).await.unwrap();
        set_resolving(&orch, &record.id, ELAPSED, STALE).await;
        orch.db
            .local
            .execute("UPDATE jobs SET status='cancelled' WHERE id='job-1'", ())
            .await
            .unwrap();

        assert_eq!(
            sweep_stuck_resolutions(&orch).await,
            SweepOutcome {
                redriven: 0,
                settled: 1
            }
        );
        let (state, resolution, _) = wait_row(&orch, &record.id).await;
        assert_eq!(state, "cancelled");
        assert!(resolution.unwrap().contains("job is cancelled"));
        assert_eq!(
            sweep_stuck_resolutions(&orch).await,
            SweepOutcome::default(),
            "a settled row is not picked up again"
        );
        assert!(tool_results(&orch).await.is_empty());
        assert!(wait_resolved_turns(&orch).await.is_empty());
    }
    #[tokio::test]
    async fn stuck_resolutions_tell_a_failure_from_a_guarded_collision_wait() {
        let (orch, base, _) = durable_env().await;
        let record = Record {
            id: "wait-stuck-phases".into(),
            ..base
        };
        insert(&orch.db.local, &record).await.unwrap();
        let jobs = ["job-1".to_string()];
        let now = || chrono::Utc::now().timestamp_millis();
        let none = HashSet::new();

        set_resolving(&orch, &record.id, ELAPSED, Duration::ZERO).await;
        assert!(stuck_resolutions(&orch.db.local, &jobs, now(), &none)
            .await
            .unwrap()
            .is_empty());

        set_resolving(&orch, &record.id, ELAPSED, STALE).await;
        let stuck = stuck_resolutions(&orch.db.local, &jobs, now(), &none)
            .await
            .unwrap();
        assert_eq!(stuck.len(), 1);
        assert_eq!(stuck[0].wait_id, record.id);
        assert_eq!(stuck[0].phase, StuckPhase::Delivering);

        store_result_once(&orch, &orch.db.local, &record, ELAPSED)
            .await
            .unwrap();
        let stuck = stuck_resolutions(&orch.db.local, &jobs, now(), &none)
            .await
            .unwrap();
        assert_eq!(stuck[0].phase, StuckPhase::Resuming);

        let _guard = claim_resolver(&orch, &record.id).unwrap();
        let stuck = stuck_resolutions(&orch.db.local, &jobs, now(), &live_resolvers(&orch))
            .await
            .unwrap();
        assert_eq!(stuck[0].phase, StuckPhase::AwaitingContinuation);
    }
    #[tokio::test]
    async fn startup_reconcile_redrives_a_resolving_mcp_continuation_row() {
        let (orch, base, _) = durable_env().await;
        let record = Record {
            id: "wait-mcp-resolving".into(),
            condition: Condition::McpContinuation { state: mcp_state() },
            deadline: None,
            ..base
        };
        insert(&orch.db.local, &record).await.unwrap();
        register_warm(&orch);
        set_resolving(&orch, &record.id, "mcp tool finished", Duration::ZERO).await;

        reconcile(&orch).await;
        await_wait_state(&orch, &record.id, "resolved").await;

        let results = tool_results(&orch).await;
        assert_eq!(results.len(), 1);
        assert!(results[0].1.contains("mcp tool finished"), "{results:?}");
        assert_eq!(wait_resolved_turns(&orch).await.len(), 1);
    }
    #[tokio::test]
    async fn duplicate_resolution_creates_no_second_successor_or_result() {
        let (orch, record, _) = durable_env().await;
        insert(&orch.db.local, &record).await.unwrap();
        register_warm(&orch);

        resolve(&orch, &orch.db.local, &record, ELAPSED, false)
            .await
            .unwrap();
        resolve(&orch, &orch.db.local, &record, ELAPSED, false)
            .await
            .unwrap();

        assert_eq!(wait_resolved_turns(&orch).await.len(), 1);
        assert_eq!(tool_result_count(&orch).await, 1);
        assert_eq!(wait_state(&orch).await, "resolved");
    }
    #[tokio::test]
    async fn resolving_replay_reuses_persisted_successor_without_second_continuation() {
        let (orch, record, _) = durable_env().await;
        insert(&orch.db.local, &record).await.unwrap();
        register_warm(&orch);

        resolve(&orch, &orch.db.local, &record, ELAPSED, false)
            .await
            .unwrap();
        let successor_id = wait_resolved_turns(&orch).await[0].0.clone();

        orch.db
            .local
            .execute(
                "UPDATE agent_waits SET state='resolving' WHERE id='wait-1'",
                (),
            )
            .await
            .unwrap();
        crate::execution::queue::tests::seed_stored_status(&orch.db.local).await;

        resolve(&orch, &orch.db.local, &record, ELAPSED, true)
            .await
            .unwrap();

        let successors = wait_resolved_turns(&orch).await;
        assert_eq!(successors.len(), 1);
        assert_eq!(successors[0].0, successor_id);
        assert_eq!(tool_result_count(&orch).await, 1);
        assert_eq!(wait_state(&orch).await, "resolved");
    }
    #[tokio::test]
    async fn a_restarted_operator_request_wait_answers_its_withdrawal_once() {
        let (orch, mut record, _) = durable_env().await;
        record.condition = Condition::OperatorRequest {
            request_id: "request-wait".into(),
            contribution_id: Some("withdrawn".into()),
            settled_attempts: vec![],
        };
        record.deadline = None;
        orch.db
            .local
            .execute_script(
                "INSERT INTO request_cohorts(id,workspace_id,kind,state,created_at,updated_at)
                 VALUES('cohort-wait','default','rebuild','open',1,1);
                 INSERT INTO requests(id,workspace_id,kind,target_identity,cohort_id,state,created_at,updated_at)
                 VALUES('request-wait','default','rebuild','install','cohort-wait','open',1,1);
                 INSERT INTO request_cohort_members(cohort_id,request_id)
                 VALUES('cohort-wait','request-wait');",
            )
            .await
            .unwrap();
        insert(&orch.db.local, &record).await.unwrap();
        register_warm(&orch);
        assert_eq!(wait_state(&orch).await, "pending");
        orch.db
            .local
            .execute_script(
                "INSERT INTO request_requesters(id,request_id,origin_uri,run_id,principal_json,wake_destination,rationale,requirements_json,normalized_target_json,filing_key,active,created_at,answered_by_call,withdrawal_json)
                 VALUES
                     ('withdrawn','request-wait','issue-a','run-1','{\"kind\":\"agent\",\"node\":\"cairn://p/cairn/1/1/builder\"}','home-a','a','{}','{}','a',0,1,1,'{\"withdrawer_uri\":\"cairn://p/cairn/t-parent\",\"reason\":\"obsolete\",\"at\":2}'),
                     ('active','request-wait','issue-b','run-b','{\"kind\":\"agent\",\"node\":\"cairn://p/cairn/2/1/builder\"}','home-b','b','{}','{}','b',1,1,1,NULL);
                 INSERT INTO request_outbox(id,request_id,kind,payload_json,created_at)
                 VALUES('changed-wait','request-wait','changed','{}',1);",
            )
            .await
            .unwrap();
        let legacy = Record {
            condition: serde_json::from_value(serde_json::json!({
                "kind": "operator_request",
                "request_id": "request-wait",
            }))
            .unwrap(),
            ..record.clone()
        };
        let answer = tokio::time::timeout(
            Duration::from_secs(1),
            crate::operator_requests::wait::parked_trigger(&orch, &orch.db.local, &legacy),
        )
        .await
        .expect("legacy park recovers the only held contribution from this run");
        assert!(answer.contains("obsolete"), "{answer}");

        reconcile(&orch).await;
        for _ in 0..200 {
            if wait_state(&orch).await == "resolved" {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        assert_eq!(wait_state(&orch).await, "resolved");

        orch.db
            .local
            .execute(
                "UPDATE request_outbox SET delivered_at=NULL WHERE id='changed-wait'",
                (),
            )
            .await
            .unwrap();
        crate::operator_requests::delivery::drain_once(&orch)
            .await
            .unwrap();
        crate::operator_requests::wait::resolve_parked(
            orch.clone(),
            orch.db.local.clone(),
            record.clone(),
        )
        .await;

        assert_eq!(tool_result_count(&orch).await, 1, "one answer for the call");
        assert_eq!(
            wait_resolved_turns(&orch).await.len(),
            1,
            "one continuation"
        );
        let answer: String = orch
            .db
            .local
            .query_one(
                "SELECT data FROM events WHERE event_type='tool_result'",
                (),
                |r| r.text(0),
            )
            .await
            .unwrap();
        assert!(answer.contains("cairn://p/cairn/t-parent"), "{answer}");
        assert!(answer.contains("obsolete"), "{answer}");
    }

    #[tokio::test]
    async fn a_restart_after_a_not_started_hand_back_delivers_the_notice_once() {
        let (orch, mut record, _) = durable_env().await;
        record.condition = Condition::OperatorRequest {
            request_id: "request-wait".into(),
            contribution_id: None,
            settled_attempts: vec![],
        };
        record.deadline = None;
        orch.db
            .local
            .execute_script(
                "INSERT INTO request_cohorts(id,workspace_id,kind,state,created_at,updated_at)
                 VALUES('cohort-wait','default','rebuild','open',1,1);
                 INSERT INTO requests(id,workspace_id,kind,target_identity,cohort_id,state,created_at,updated_at)
                 VALUES('request-wait','default','rebuild','install','cohort-wait','open',1,1);",
            )
            .await
            .unwrap();
        insert(&orch.db.local, &record).await.unwrap();
        register_warm(&orch);
        let notice =
            "[Run request not started] cairn://requests/9 on local: no machine has taken it";
        assert!(resolve_with_hand_back(
            &orch.db.local,
            &record,
            "cairn://p/prj/1/1/builder",
            notice
        )
        .await
        .unwrap());
        orch.db
            .local
            .execute(
                "UPDATE requests SET state='declined',report_json='{\"decision\":\"declined\",\"reason\":\"not on a Friday\"}' WHERE id='request-wait'",
                (),
            )
            .await
            .unwrap();

        reconcile(&orch).await;
        await_wait_state(&orch, "wait-1", "resolved").await;
        let delivered = tool_results(&orch).await;
        assert_eq!(delivered.len(), 1, "{delivered:?}");
        assert!(
            delivered[0].1.contains("[Run request not started]"),
            "the original call gets the notice: {}",
            delivered[0].1
        );
        assert!(!delivered[0].1.contains("not on a Friday"));

        crate::operator_requests::wait::resolve_parked(
            orch.clone(),
            orch.db.local.clone(),
            record.clone(),
        )
        .await;
        assert_eq!(tool_result_count(&orch).await, 1, "one answer for the call");
    }

    async fn insert_foreign_successor(orch: &Orchestrator, state: &str) {
        let state = state.to_string();
        orch.db
            .local
            .execute(
                "INSERT INTO turns (id,session_id,run_id,job_id,sequence,predecessor_id,state,start_reason,created_at,updated_at) VALUES ('foreign','session-1','run-1','job-1',2,'pred-turn',?1,'follow_up',2,2)",
                (state,),
            )
            .await
            .unwrap();
        orch.db
            .local
            .execute(
                "UPDATE jobs SET current_turn_id='foreign' WHERE id='job-1'",
                (),
            )
            .await
            .unwrap();
    }
    async fn durable_wait_notices(orch: &Orchestrator) -> Vec<(String, Option<i64>)> {
        orch.db
            .local
            .query_all(
                "SELECT content, delivered_at FROM suppressed_wakes WHERE job_id='job-1' AND source_kind=?1 ORDER BY created_at",
                params![crate::orchestrator::wakes::SOURCE_KIND_DURABLE_WAIT],
                |r| Ok((r.text(0)?, r.opt_i64(1)?)),
            )
            .await
            .unwrap()
    }
    #[tokio::test]
    async fn collision_with_running_continuation_records_result_and_resolves() {
        let (orch, record, _) = durable_env().await;
        insert(&orch.db.local, &record).await.unwrap();
        insert_foreign_successor(&orch, "running").await;
        register_warm(&orch);

        for _ in 0..2 {
            resolve(&orch, &orch.db.local, &record, ELAPSED, false)
                .await
                .unwrap();
        }

        let notices = durable_wait_notices(&orch).await;
        assert_eq!(notices.len(), 1, "{notices:?}");
        assert!(notices[0].0.contains(ELAPSED), "{notices:?}");
        assert_eq!(notices[0].1, None, "the running turn has not taken it yet");
        assert!(
            wait_resolved_turns(&orch).await.is_empty(),
            "no WaitResolved turn created on collision"
        );
        assert_eq!(
            turn_state_of(&orch, "foreign").await,
            "running",
            "foreign successor is left untouched"
        );
        assert_eq!(tool_result_count(&orch).await, 1);
        assert_eq!(wait_state(&orch).await, "resolved");
        let successor: Option<String> = orch
            .db
            .local
            .query_one(
                "SELECT successor_turn_id FROM agent_waits WHERE id='wait-1'",
                (),
                |r| r.opt_text(0),
            )
            .await
            .unwrap();
        assert_eq!(
            successor, None,
            "foreign turn is not recorded as the successor"
        );
    }
    #[tokio::test]
    async fn a_checks_wait_resolving_after_its_turn_moved_on_reaches_the_agent_once() {
        let (orch, base, _) = durable_env().await;
        let record = Record {
            condition: Condition::CheckRequests {
                uri: "cairn://p/prj/check-requests/7".into(),
                project_id: "p".into(),
                ids: vec!["7".into()],
            },
            ..base
        };
        insert(&orch.db.local, &record).await.unwrap();
        orch.db
            .local
            .execute("UPDATE turns SET state='complete' WHERE id='pred-turn'", ())
            .await
            .unwrap();
        insert_foreign_successor(&orch, "complete").await;
        register_warm(&orch);

        let verdict = r#"{"outcome":"settled","verdict":"failed"}"#;
        for _ in 0..2 {
            resolve(&orch, &orch.db.local, &record, verdict, false)
                .await
                .unwrap();
        }

        assert_eq!(wait_state(&orch).await, "resolved");
        assert_eq!(tool_result_count(&orch).await, 1);
        assert!(
            wait_resolved_turns(&orch).await.is_empty(),
            "the predecessor's successor is not hijacked or doubled"
        );
        let notices = durable_wait_notices(&orch).await;
        assert_eq!(notices.len(), 1, "{notices:?}");
        assert!(notices[0].0.contains(verdict), "{notices:?}");
        let started: i64 = orch
            .db
            .local
            .query_one(
                "SELECT COUNT(*) FROM turns WHERE job_id='job-1' AND sequence>2",
                (),
                |r| r.i64(0),
            )
            .await
            .unwrap();
        assert_eq!(started, 1, "exactly one turn starts to carry the result");
        assert!(
            notices[0].1.is_some(),
            "the started turn's prompt claimed the notice"
        );
    }
    #[tokio::test]
    async fn diverted_batch_waits_deliver_once_with_a_structured_transcript() {
        for (request, settle_first, owner, inline) in [
            ("early", true, "job-1", false),
            ("late", false, "job-1", false),
            ("cross", false, "other", false),
            ("inline", false, "job-1", true),
            ("moved", false, "job-1", false),
        ] {
            let (orch, base, _) = durable_env().await;
            let db = &orch.db.local;
            if owner == "other" {
                db.execute(
                    "INSERT INTO jobs (id,execution_id,issue_id,project_id,node_name,status,created_at,updated_at,uri_segment) VALUES ('other','e','i','p','Other','running',1,1,'other')",
                    (),
                ).await.unwrap();
            }
            let mut batch = detached::testing::running(request);
            batch.job_id = owner.into();
            batch.run_id = base.run_id.clone();
            db.execute(
                "INSERT INTO run_batch_requests (request_id,tool_use_id,job_id,run_id,project_id,received_ms) VALUES (?1,?2,?3,'run-1','p',1)",
                params![request, format!("batch-tool-{request}"), owner],
            ).await.unwrap();
            detached::insert(db, &batch).await.unwrap();
            let node = if owner == "other" { "other" } else { "builder" };
            let number = db
                .query_one(
                    "SELECT number FROM run_batch_requests WHERE request_id=?1",
                    (request,),
                    |row| row.i64(0),
                )
                .await
                .unwrap();
            let uri = format!("cairn://p/prj/1/1/{node}/batches/{number}");
            let record = Record {
                id: format!("wait-{request}"),
                tool_use_id: format!("wait-tool-{request}"),
                condition: Condition::Batch {
                    uri: uri.clone(),
                    request_id: request.into(),
                    job_id: owner.into(),
                    project: "prj".into(),
                },
                deadline: None,
                ..base.clone()
            };
            let settle = || async {
                assert!(
                    detached::settle_and_deliver(
                        &orch,
                        db,
                        request,
                        "failed",
                        "stderr:\nlarge output"
                    )
                    .await
                );
            };
            if settle_first {
                settle().await;
            }
            if request == "moved" {
                insert(db, &record).await.unwrap();
            } else {
                set_aside(&orch, db, &record).await.unwrap();
            }
            if inline {
                detached::settle_answered_inline(&orch, db, request, "failed", "failed").await;
            } else if !settle_first {
                settle().await;
            }
            if request == "moved" {
                insert_foreign_successor(&orch, "complete").await;
                db.execute("UPDATE turns SET state='complete' WHERE id='pred-turn'", ())
                    .await
                    .unwrap();
            }
            let answer = owned_wait::trigger(orch.clone(), db.clone(), record.clone())
                .await
                .unwrap();
            for _ in 0..2 {
                resolve(&orch, db, &record, answer.as_str(), false)
                    .await
                    .unwrap();
            }
            if request == "moved" {
                assert_eq!(deliver_stranded_resolutions(&orch, db).await, 0);
            }
            let notices = crate::messages::side_channel::claim_pending_side_channel_for_job_async(
                db, "job-1",
            )
            .await
            .unwrap();
            assert_eq!(notices.len(), 1, "{request}");
            let notice = &notices[0];
            let result = notice.late_tool_result.as_ref().unwrap();
            assert_eq!(result.detail_uri.as_deref(), Some(uri.as_str()));
            assert!(result.is_error);
            assert_eq!(result.summary.lines().count(), 1);
            if inline || owner == "other" {
                assert_eq!(
                    result.tool_use_id.as_deref(),
                    Some(record.tool_use_id.as_str())
                );
                assert!(matches!(
                    notice.origin,
                    crate::messages::side_channel::SideChannelOrigin::DurableWait { .. }
                ));
            } else {
                assert_eq!(result.tool_use_id, Some(format!("batch-tool-{request}")));
            }
            if settle_first {
                crate::messages::transcript::insert_side_channel_events_sync(
                    &orch,
                    "run-1",
                    Some("session-1"),
                    None,
                    &notices,
                )
                .unwrap();
            } else {
                assert!(crate::messages::transcript::insert_side_channel_event(
                    &orch,
                    "run-1",
                    Some("session-1"),
                    notice,
                    false,
                )
                .await
                .is_some());
            }
            let (count, stored_uri) = db
                .query_one(
                    "SELECT COUNT(*), MAX(latest_detail_uri) FROM suppressed_wakes WHERE job_id='job-1' AND (source_ref=?1 OR source_ref=?2)",
                    params![request, record.id.clone()],
                    |row| Ok((row.i64(0)?, row.opt_text(1)?)),
                )
                .await
                .unwrap();
            assert_eq!(count, 1, "{request}");
            assert_eq!(stored_uri.as_deref(), Some(uri.as_str()));
            let raw = db.query_one(
                "SELECT json_extract(data,'$.raw') FROM events WHERE event_type='system:message' AND json_extract(data,'$.raw.side_channel_notice_id')=?1",
                params![notice.id.clone()],
                |row| row.text(0),
            ).await.unwrap();
            let raw: serde_json::Value = serde_json::from_str(&raw).unwrap();
            assert_eq!(raw["late_tool_result"], true);
            assert_eq!(raw["detail_uri"], uri);
            assert_eq!(raw["is_error"], true);
            assert_eq!(raw["tool_use_id"], serde_json::json!(result.tool_use_id));
            assert_eq!(raw["summary"], result.summary);
        }
    }
    #[tokio::test]
    async fn diverted_owned_waits_classify_the_structured_answer_before_adjustments() {
        let (orch, base, _) = durable_env().await;
        let db = &orch.db.local;
        for (id, condition, answer, expected) in [
            (
                "red",
                Condition::Checks {
                    uri: "cairn://p/prj/1/1/builder/checks".into(),
                    job_id: base.job_id.clone(),
                    suite: None,
                    own: false,
                },
                r#"{"outcome":"settled","verdict":"failed"}"#,
                "checks failed",
            ),
            (
                "exit",
                Condition::Terminal {
                    uri: "cairn://p/prj/1/1/builder/terminal/dev".into(),
                    slug: "dev".into(),
                    owner: None,
                    on: TerminalWaitEvent::Exit,
                    phrase: None,
                },
                r#"{"outcome":"exited","exitCode":2}"#,
                "terminal failed",
            ),
        ] {
            let record = Record {
                id: id.into(),
                tool_use_id: format!("tool-{id}"),
                condition,
                ..base.clone()
            };
            set_aside(&orch, db, &record).await.unwrap();
            let answer = format!("{answer}\nAdjusted: wait input.");
            resolve(&orch, db, &record, answer.as_str(), false)
                .await
                .unwrap();
            let notices = crate::messages::side_channel::claim_pending_side_channel_for_job_async(
                db, "job-1",
            )
            .await
            .unwrap();
            assert_eq!(notices.len(), 1);
            let result = notices[0].late_tool_result.as_ref().unwrap();
            assert!(result.is_error);
            assert_eq!(result.summary, expected);
        }
    }

    #[tokio::test]
    async fn a_set_aside_wait_wakes_its_complete_job_once_with_a_notice() {
        let (orch, record, _) = durable_env().await;
        set_aside(&orch, &orch.db.local, &record).await.unwrap();
        assert_eq!(
            turn_state_of(&orch, "pred-turn").await,
            "running",
            "a set-aside wait yields nothing"
        );
        assert_eq!(
            orch.db
                .local
                .query_opt_text("SELECT hold FROM agent_waits WHERE id='wait-1'", ())
                .await
                .unwrap()
                .as_deref(),
            Some(SET_ASIDE_HOLD)
        );
        for sql in [
            "UPDATE turns SET state='complete' WHERE id='pred-turn'",
            "UPDATE jobs SET status='complete' WHERE id='job-1'",
        ] {
            orch.db.local.execute(sql, ()).await.unwrap();
        }
        register_warm(&orch);

        for _ in 0..2 {
            resolve(&orch, &orch.db.local, &record, ELAPSED, false)
                .await
                .unwrap();
        }

        assert_eq!(wait_state(&orch).await, "resolved");
        assert_eq!(
            tool_result_count(&orch).await,
            0,
            "the call's answer is the end-of-turn settlement's"
        );
        assert!(wait_resolved_turns(&orch).await.is_empty());
        let notices = durable_wait_notices(&orch).await;
        assert_eq!(notices.len(), 1, "{notices:?}");
        assert!(notices[0].0.contains(ELAPSED), "{notices:?}");
        assert!(
            notices[0].0.contains("ended before it answered"),
            "{notices:?}"
        );
        let started: i64 = orch
            .db
            .local
            .query_one(
                "SELECT COUNT(*) FROM turns WHERE job_id='job-1' AND sequence>1",
                (),
                |r| r.i64(0),
            )
            .await
            .unwrap();
        assert_eq!(started, 1, "exactly one turn starts to carry the result");
        assert!(
            notices[0].1.is_some(),
            "the started turn's prompt claimed the notice"
        );
    }
    #[tokio::test]
    async fn startup_hands_a_stranded_resolution_to_its_job_once() {
        let (orch, record, _) = durable_env().await;
        insert(&orch.db.local, &record).await.unwrap();
        insert_foreign_successor(&orch, "complete").await;
        for sql in [
            "UPDATE turns SET state='complete' WHERE id='pred-turn'",
            "UPDATE agent_waits SET state='resolved', resolution_json='{\"outcome\":\"elapsed\"}', resolved_at=3000 WHERE id='wait-1'",
        ] {
            orch.db.local.execute(sql, ()).await.unwrap();
        }
        register_warm(&orch);

        for _ in 0..2 {
            deliver_stranded_resolutions(&orch, &orch.db.local).await;
        }
        let notices = durable_wait_notices(&orch).await;
        assert_eq!(notices.len(), 1, "{notices:?}");
        assert!(notices[0].0.contains("elapsed"), "{notices:?}");

        orch.db
            .local
            .execute("DELETE FROM suppressed_wakes", ())
            .await
            .unwrap();
        orch.db
            .local
            .execute(
                "INSERT INTO turns (id,session_id,run_id,job_id,sequence,predecessor_id,state,start_reason,created_at,updated_at) VALUES ('later','session-1','run-1','job-1',99,'foreign','complete','follow_up',4,4)",
                (),
            )
            .await
            .unwrap();
        assert_eq!(deliver_stranded_resolutions(&orch, &orch.db.local).await, 0);
    }
    #[tokio::test]
    async fn collision_polls_while_unstarted_then_reconciliation_resolves_after_restart() {
        let (orch, record, _) = durable_env().await;
        insert(&orch.db.local, &record).await.unwrap();
        insert_foreign_successor(&orch, "pending").await;
        register_warm(&orch);

        let polling = tokio::time::timeout(
            Duration::from_millis(250),
            resolve(&orch, &orch.db.local, &record, ELAPSED, false),
        )
        .await;
        assert!(
            polling.is_err(),
            "resolver keeps waiting on an unstarted foreign successor instead of resolving or giving up"
        );
        assert_eq!(
            wait_state(&orch).await,
            "resolving",
            "wait stays resolving (durable ownership) while the run has not resumed"
        );
        assert!(wait_resolved_turns(&orch).await.is_empty());
        assert_eq!(tool_result_count(&orch).await, 1);

        orch.db
            .local
            .execute("UPDATE turns SET state='running' WHERE id='foreign'", ())
            .await
            .unwrap();
        resolve(&orch, &orch.db.local, &record, ELAPSED, true)
            .await
            .unwrap();

        assert!(wait_resolved_turns(&orch).await.is_empty());
        assert_eq!(turn_state_of(&orch, "foreign").await, "running");
        assert_eq!(tool_result_count(&orch).await, 1);
        assert_eq!(wait_state(&orch).await, "resolved");
    }
    async fn reconstruct_session(orch: &Orchestrator) {
        for sql in [
            "INSERT INTO sessions (id,job_id,status,backend_id,created_at,updated_at) VALUES ('session-2','job-1','open','handle-2',2,2)",
            "UPDATE sessions SET status='closed', replaced_by_id='session-2' WHERE id='session-1'",
            "INSERT INTO runs (id,issue_id,project_id,job_id,status,session_id,created_at,updated_at) VALUES ('run-2','i','p','job-1','live','session-2',2,2)",
            "INSERT INTO turns (id,session_id,run_id,job_id,sequence,state,start_reason,created_at,updated_at) VALUES ('new-turn','session-2','run-2','job-1',1,'running','initial',2,2)",
            "UPDATE jobs SET current_session_id='session-2', current_turn_id='new-turn' WHERE id='job-1'",
        ] {
            orch.db.local.execute(sql, ()).await.unwrap();
        }
    }
    fn successor_record(base: &Record) -> Record {
        Record {
            id: "wait-2".into(),
            session_id: "session-2".into(),
            run_id: "run-2".into(),
            turn_id: "new-turn".into(),
            tool_use_id: "tool-2".into(),
            ..base.clone()
        }
    }
    async fn active_wait_count(orch: &Orchestrator) -> i64 {
        orch.db
            .local
            .query_one(
                "SELECT COUNT(*) FROM agent_waits WHERE state IN ('pending','resolving')",
                (),
                |r| r.i64(0),
            )
            .await
            .unwrap()
    }
    #[tokio::test]
    async fn a_completed_wait_whose_row_stayed_active_does_not_block_the_next_one() {
        let (orch, record, _) = durable_env().await;
        insert(&orch.db.local, &record).await.unwrap();
        register_warm(&orch);
        resolve(&orch, &orch.db.local, &record, ELAPSED, false)
            .await
            .unwrap();
        let successor = wait_resolved_turns(&orch).await[0].0.clone();
        orch.db
            .local
            .execute(
                "UPDATE agent_waits SET state='resolving' WHERE id='wait-1'",
                (),
            )
            .await
            .unwrap();
        crate::execution::queue::tests::seed_stored_status(&orch.db.local).await;

        let next = Record {
            id: "wait-2".into(),
            turn_id: successor,
            tool_use_id: "tool-2".into(),
            ..record.clone()
        };
        suspend(&orch, &orch.db.local, &next).await.unwrap();

        assert_eq!(wait_row(&orch, "wait-2").await.0, "pending");
        assert_eq!(active_wait_count(&orch).await, 1);
        let results = tool_results(&orch).await;
        assert_eq!(results.len(), 1);
        assert!(results[0].1.contains("elapsed"));
    }
    #[tokio::test]
    async fn suspension_after_session_reconstruction_supersedes_the_abandoned_row() {
        let (orch, record, _) = durable_env().await;
        insert(&orch.db.local, &record).await.unwrap();
        reconstruct_session(&orch).await;
        register_warm_for(&orch, "run-2", "session-2");

        suspend(&orch, &orch.db.local, &successor_record(&record))
            .await
            .unwrap();

        assert_eq!(wait_row(&orch, "wait-2").await.0, "pending");
        assert_eq!(active_wait_count(&orch).await, 1);

        let (state, resolution, delivered) = wait_row(&orch, "wait-1").await;
        assert_eq!(state, "cancelled");
        assert!(
            resolution
                .as_deref()
                .unwrap_or_default()
                .contains("abandoned"),
            "unexpected abandonment resolution: {resolution:?}"
        );
        assert!(delivered.is_some(), "the abandoned call was answered");

        let results = tool_results(&orch).await;
        assert_eq!(results.len(), 1, "exactly one delivered result");
        assert_eq!(results[0].0.as_deref(), Some("pred-turn"));
        assert!(results[0].1.contains("tool-1") && results[0].1.contains("abandoned"));

        assert!(wait_resolved_turns(&orch).await.is_empty());
    }
    #[tokio::test]
    async fn a_live_held_run_batch_survives_a_later_suspension_and_reaches_the_job() {
        let (orch, base, _) = durable_env().await;
        let held = run_batch_record(&base, false);
        insert_as(&orch.db.local, &held, Establish::Hold)
            .await
            .unwrap();
        let live = detached::LiveBatch::claim_for_test("request-1");
        for sql in [
            "INSERT INTO turns (id,session_id,run_id,job_id,sequence,state,start_reason,created_at,updated_at) VALUES ('later-turn','session-1','run-1','job-1',2,'running','initial',2,2)",
            "UPDATE jobs SET current_turn_id='later-turn' WHERE id='job-1'",
        ] {
            orch.db.local.execute(sql, ()).await.unwrap();
        }
        register_warm(&orch);
        let later = Record {
            id: "wait-2".into(),
            turn_id: "later-turn".into(),
            tool_use_id: "tool-2".into(),
            ..ten_minute_wait(base.clone())
        };
        suspend(&orch, &orch.db.local, &later).await.unwrap();
        assert_eq!(
            wait_row(&orch, "wait-1").await.0,
            "pending",
            "not abandoned"
        );
        assert_eq!(wait_row(&orch, "wait-2").await.0, "pending");

        drop(live);
        resolve(&orch, &orch.db.local, &held, "the batch's output", true)
            .await
            .unwrap();
        assert_eq!(wait_row(&orch, "wait-1").await.0, "resolved");
        let (state, output): (String, String) = orch
            .db
            .local
            .query_one(
                "SELECT state, output FROM run_batch_detached WHERE request_id='request-1'",
                (),
                |r| Ok((r.text(0)?, r.text(1)?)),
            )
            .await
            .unwrap();
        assert_eq!(state, "settled");
        assert_eq!(output, "the batch's output");
        let notices = crate::messages::side_channel::peek_pending_side_channel_for_job_async(
            &orch.db.local,
            "job-1",
        )
        .await
        .unwrap();
        assert_eq!(notices.len(), 1);
        assert!(
            wait_resolved_turns(&orch).await.is_empty(),
            "the turn the job moved past is not resumed"
        );
    }
    #[tokio::test]
    async fn abandoned_run_batch_row_does_not_block_the_reconstructed_session() {
        let (orch, base, _) = durable_env().await;
        insert(&orch.db.local, &run_batch_record(&base, true))
            .await
            .unwrap();
        reconstruct_session(&orch).await;
        register_warm_for(&orch, "run-2", "session-2");

        suspend(&orch, &orch.db.local, &successor_record(&base))
            .await
            .unwrap();

        assert_eq!(wait_row(&orch, "wait-1").await.0, "cancelled");
        assert_eq!(wait_row(&orch, "wait-2").await.0, "pending");
        assert_eq!(active_wait_count(&orch).await, 1);
    }
    #[tokio::test]
    async fn parking_a_turn_announces_the_yield() {
        let (orch, record, emitter) = durable_env_capturing().await;
        register_warm(&orch);

        suspend(&orch, &orch.db.local, &run_batch_record(&record, false))
            .await
            .unwrap();

        assert_eq!(turn_state_of(&orch, "pred-turn").await, "yielded");
        let announced = turn_changes(&emitter);
        assert_eq!(
            announced.len(),
            1,
            "one park, one announcement: {announced:?}"
        );
        assert_eq!(announced[0]["action"], "update");
        assert_eq!(announced[0]["jobId"], "job-1");
    }
    #[tokio::test]
    async fn a_sibling_park_announces_nothing_new() {
        let (orch, record, emitter) = durable_env_capturing().await;
        register_warm(&orch);
        suspend(&orch, &orch.db.local, &record).await.unwrap();

        suspend(&orch, &orch.db.local, &sibling_record(&record))
            .await
            .unwrap();

        let announced = turn_changes(&emitter);
        assert_eq!(
            announced.len(),
            1,
            "one yield, one announcement: {announced:?}"
        );
    }
    #[tokio::test]
    async fn one_call_still_cannot_park_itself_twice() {
        let (orch, record, _) = durable_env().await;
        register_warm(&orch);
        suspend(&orch, &orch.db.local, &record).await.unwrap();

        let duplicate = Record {
            id: "wait-2".into(),
            ..record.clone()
        };
        let error = match suspend(&orch, &orch.db.local, &duplicate).await {
            Ok(_) => panic!("one tool call must not be parked by two suspensions"),
            Err(error) => error,
        };

        assert_eq!(error, SUSPENSION_UNAVAILABLE);
        assert_eq!(wait_state(&orch).await, "pending");
        assert_eq!(active_wait_count(&orch).await, 1);
    }
    #[tokio::test]
    async fn a_suspension_with_no_bound_call_is_refused() {
        let (orch, record, _) = durable_env().await;
        register_warm(&orch);
        let unbound = Record {
            tool_use_id: String::new(),
            ..record.clone()
        };

        let error = match suspend(&orch, &orch.db.local, &unbound).await {
            Ok(_) => panic!("a suspension with no call to answer must not be established"),
            Err(error) => error,
        };

        assert_eq!(error, SUSPENSION_UNAVAILABLE);
        assert_eq!(active_wait_count(&orch).await, 0);
    }
    #[tokio::test]
    async fn a_parked_turn_is_still_findable_by_its_sibling_call() {
        let (orch, record, _) = durable_env().await;
        register_warm(&orch);

        assert_eq!(
            suspending_turn_id(&orch, &orch.db.local, "run-1").await,
            None
        );

        orch.process_state.begin_turn("run-1", "pred-turn");
        assert_eq!(
            suspending_turn_id(&orch, &orch.db.local, "run-1")
                .await
                .as_deref(),
            Some("pred-turn")
        );

        insert(&orch.db.local, &record).await.unwrap();
        orch.process_state.transition_to_warm("run-1");
        assert_eq!(orch.process_state.get_current_turn_id("run-1"), None);
        assert_eq!(
            suspending_turn_id(&orch, &orch.db.local, "run-1")
                .await
                .as_deref(),
            Some("pred-turn")
        );
    }
    #[tokio::test]
    async fn two_parked_calls_in_one_turn_resume_it_once() {
        let (orch, first, _) = durable_env().await;
        let second = sibling_record(&first);
        register_warm(&orch);
        insert(&orch.db.local, &first).await.unwrap();
        insert(&orch.db.local, &second).await.unwrap();

        resolve(&orch, &orch.db.local, &first, ELAPSED, false)
            .await
            .unwrap();
        resolve(&orch, &orch.db.local, &second, EXITED, false)
            .await
            .unwrap();

        assert_eq!(
            wait_resolved_turns(&orch).await.len(),
            1,
            "a turn resumes once however many of its calls parked"
        );
        let results = tool_results(&orch).await;
        assert_eq!(
            results.len(),
            2,
            "each parked call is answered on its own id"
        );
        assert!(results.iter().any(|(_, data)| data.contains("tool-1")));
        assert!(results.iter().any(|(_, data)| data.contains("tool-2")));
        assert_eq!(wait_row(&orch, "wait-1").await.0, "resolved");
        assert_eq!(wait_row(&orch, "wait-2").await.0, "resolved");
        assert_eq!(active_wait_count(&orch).await, 0);
    }
    #[tokio::test]
    async fn a_sibling_carries_the_batch_without_a_second_notice() {
        for (moved_past, batch_first) in
            [(false, true), (false, false), (true, true), (true, false)]
        {
            let (orch, base, _) = durable_env().await;
            let db = &orch.db.local;
            let first = Record {
                condition: Condition::Batch {
                    uri: "cairn://p/prj/1/1/builder/batches/cohort".into(),
                    request_id: "cohort".into(),
                    job_id: base.job_id.clone(),
                    project: "prj".into(),
                },
                ..base.clone()
            };
            let second = sibling_record(&base);
            if !moved_past {
                register_warm(&orch);
            }
            insert(db, &first).await.unwrap();
            insert(db, &second).await.unwrap();
            let batch = detached::DetachedBatch {
                job_id: base.job_id.clone(),
                run_id: base.run_id.clone(),
                ..detached::testing::running("cohort")
            };
            detached::insert(db, &batch).await.unwrap();
            let resolve_batch = || async {
                assert!(
                    detached::settle_and_deliver(
                        &orch,
                        db,
                        "cohort",
                        "succeeded",
                        "cohort batch output"
                    )
                    .await
                );
                let answer = owned_wait::trigger(orch.clone(), db.clone(), first.clone())
                    .await
                    .unwrap();
                resolve(&orch, db, &first, answer.as_str(), false)
                    .await
                    .unwrap();
            };
            let resolve_sibling = || resolve(&orch, db, &second, ELAPSED, false);
            if batch_first {
                resolve_batch().await;
            } else {
                resolve_sibling().await.unwrap();
            }
            if moved_past {
                insert_foreign_successor(&orch, "complete").await;
            }
            if batch_first {
                resolve_sibling().await.unwrap();
            } else {
                resolve_batch().await;
            }
            let pending = db
                .query_one(
                    "SELECT COUNT(*) FROM suppressed_wakes WHERE source_ref='cohort' AND delivered_at IS NULL",
                    (),
                    |row| row.i64(0),
                )
                .await
                .unwrap();
            assert_eq!(pending, 0, "moved_past={moved_past}");
            if moved_past {
                let notices = durable_wait_notices(&orch).await;
                assert_eq!(notices.len(), 1);
                assert!(notices[0].0.contains("cohort batch output"));
                assert!(notices[0].0.contains(ELAPSED));
            } else {
                assert_eq!(wait_resolved_turns(&orch).await.len(), 1);
            }
        }
    }
    #[tokio::test]
    async fn the_first_call_to_settle_stands_down_without_a_successor() {
        let (orch, first, _) = durable_env().await;
        let second = sibling_record(&first);
        register_warm(&orch);
        insert(&orch.db.local, &first).await.unwrap();
        insert(&orch.db.local, &second).await.unwrap();

        resolve(&orch, &orch.db.local, &first, ELAPSED, false)
            .await
            .unwrap();

        assert_eq!(wait_row(&orch, "wait-1").await.0, "resolved");
        assert_eq!(tool_result_count(&orch).await, 1);
        let successor: Option<String> = orch
            .db
            .local
            .query_one(
                "SELECT successor_turn_id FROM agent_waits WHERE id='wait-1'",
                (),
                |r| r.opt_text(0),
            )
            .await
            .unwrap();
        assert_eq!(successor, None);
        assert!(wait_resolved_turns(&orch).await.is_empty());
        assert_eq!(orch.process_state.get_current_turn_id("run-1"), None);
        assert_eq!(wait_row(&orch, "wait-2").await.0, "pending");
    }
    #[tokio::test]
    async fn a_crash_after_a_sibling_stood_down_resumes_from_the_driver_row() {
        let (orch, first, _) = durable_env().await;
        let second = sibling_record(&first);
        register_warm(&orch);
        insert(&orch.db.local, &first).await.unwrap();
        insert(&orch.db.local, &second).await.unwrap();
        resolve(&orch, &orch.db.local, &first, ELAPSED, false)
            .await
            .unwrap();
        orch.db
            .local
            .execute(
                "UPDATE agent_waits SET state='resolving',resolution_json=?1 WHERE id='wait-2'",
                (EXITED,),
            )
            .await
            .unwrap();

        reconcile(&orch).await;
        for _ in 0..200 {
            if wait_row(&orch, "wait-2").await.0 == "resolved" {
                break;
            }
            tokio::time::sleep(Duration::from_millis(25)).await;
        }

        assert_eq!(wait_row(&orch, "wait-2").await.0, "resolved");
        assert_eq!(wait_resolved_turns(&orch).await.len(), 1);
        assert_eq!(
            tool_result_count(&orch).await,
            2,
            "each call keeps exactly one answer across the restart"
        );
    }
    #[tokio::test]
    async fn superseding_a_turn_abandons_every_one_of_its_parked_calls() {
        let (orch, first, _) = durable_env().await;
        insert(&orch.db.local, &first).await.unwrap();
        insert(&orch.db.local, &sibling_record(&first))
            .await
            .unwrap();
        reconstruct_session(&orch).await;
        register_warm_for(&orch, "run-2", "session-2");

        let successor = Record {
            id: "wait-3".into(),
            tool_use_id: "tool-3".into(),
            ..successor_record(&first)
        };
        suspend(&orch, &orch.db.local, &successor).await.unwrap();

        for id in ["wait-1", "wait-2"] {
            let (state, resolution, delivered) = wait_row(&orch, id).await;
            assert_eq!(state, "cancelled", "{id} was left active");
            assert!(resolution
                .as_deref()
                .unwrap_or_default()
                .contains(ABANDONED_OUTCOME));
            assert!(delivered.is_some(), "{id}'s call was never answered");
        }
        assert_eq!(tool_results(&orch).await.len(), 2);
        assert_eq!(active_wait_count(&orch).await, 1);
        assert!(wait_resolved_turns(&orch).await.is_empty());
    }
    #[test]
    fn a_single_parked_call_resumes_with_its_result_verbatim() {
        let calls = vec![parked(Condition::Duration, "tool-1", Some(ELAPSED))];
        assert_eq!(compose_resume_prompt(&calls, ELAPSED), ELAPSED);
        assert_eq!(compose_resume_prompt(&[], ELAPSED), ELAPSED);
    }
    #[test]
    fn a_call_handed_over_to_an_inner_wait_is_left_out_of_the_prompt() {
        let calls = vec![
            parked(
                run_batch_condition(false, None),
                "tool-1",
                Some(TRANSFERRED_OUTCOME),
            ),
            parked(Condition::Duration, "tool-2", Some(ELAPSED)),
        ];
        assert_eq!(compose_resume_prompt(&calls, ELAPSED), ELAPSED);
    }
    #[test]
    fn a_call_that_answered_inline_is_left_out_of_the_prompt() {
        let calls = vec![
            parked(
                run_batch_condition(false, Some("cargo test")),
                "tool-1",
                Some(DELIVERED_INLINE_OUTCOME),
            ),
            parked(Condition::Duration, "tool-3", Some(ELAPSED)),
        ];
        assert_eq!(compose_resume_prompt(&calls, ELAPSED), ELAPSED);
    }
    async fn wait_shape(orch: &Orchestrator) -> Vec<(String, String, String, Option<String>, i64)> {
        orch.db
            .local
            .query_all(
                "SELECT id, state, kind, hold, created_at FROM agent_waits WHERE run_id='run-1' AND tool_use_id='tool-1'",
                (),
                |row| Ok((row.text(0)?, row.text(1)?, row.text(2)?, row.opt_text(3)?, row.i64(4)?)),
            )
            .await
            .unwrap()
    }
    #[tokio::test]
    async fn a_takeover_turns_the_batch_row_into_the_continuation_and_parks_it_once() {
        for held in [false, true] {
            let (orch, base, emitter) = durable_env_capturing().await;
            let batch = Record {
                created: base.created - 60_000,
                ..run_batch_record(&base, false)
            };
            if held {
                insert_as(&orch.db.local, &batch, Establish::Hold)
                    .await
                    .unwrap();
            } else {
                insert(&orch.db.local, &batch).await.unwrap();
            }
            assert_eq!(
                turn_state_of(&orch, "pred-turn").await,
                if held { "running" } else { "yielded" }
            );
            let announced = turn_changes(&emitter).len();

            let record = take_over_run_batch(
                &orch,
                &orch.db.local,
                &batch,
                Condition::McpContinuation { state: mcp_state() },
                None,
            )
            .await
            .unwrap();

            assert_eq!(record.id, batch.id);
            let rows = wait_shape(&orch).await;
            assert_eq!(rows.len(), 1, "the call still has one row: {rows:?}");
            let (id, state, kind, hold, created) = rows.into_iter().next().unwrap();
            assert_eq!(
                (id.as_str(), state.as_str(), kind.as_str(), hold),
                (batch.id.as_str(), "pending", "mcp_continuation", None)
            );
            assert_eq!(
                created, record.created,
                "its age restarts with the condition"
            );
            assert!(created > batch.created);
            assert!(mcp_continuation::load(&orch.db.local, &batch.id)
                .await
                .unwrap()
                .is_some());
            assert_eq!(turn_state_of(&orch, "pred-turn").await, "yielded");
            assert_eq!(
                turn_changes(&emitter).len(),
                announced + usize::from(held),
                "only a held call's turn yields in the takeover (held: {held})"
            );
        }
    }
    #[tokio::test]
    async fn a_takeover_of_a_cancelled_batch_row_writes_nothing() {
        let (orch, base, _) = durable_env().await;
        let batch = run_batch_record(&base, false);
        insert(&orch.db.local, &batch).await.unwrap();
        orch.db
            .local
            .execute(
                "UPDATE agent_waits SET state='cancelled' WHERE id='wait-1'",
                (),
            )
            .await
            .unwrap();

        let Err(error) = take_over_run_batch(
            &orch,
            &orch.db.local,
            &batch,
            Condition::McpContinuation { state: mcp_state() },
            None,
        )
        .await
        else {
            panic!("a cancelled batch row handed its call over");
        };

        assert_eq!(error, SUSPENSION_UNAVAILABLE);
        let rows = wait_shape(&orch).await;
        assert_eq!(rows.len(), 1);
        assert_eq!(
            (rows[0].1.as_str(), rows[0].2.as_str()),
            ("cancelled", "run_batch"),
            "the cancelled row is untouched"
        );
    }
    #[test]
    fn a_call_with_no_recorded_result_is_left_out_of_the_prompt() {
        let calls = vec![
            parked(Condition::Duration, "tool-1", Some(ELAPSED)),
            parked(Condition::Duration, "tool-2", None),
        ];
        assert_eq!(compose_resume_prompt(&calls, ELAPSED), ELAPSED);
    }
    #[tokio::test]
    async fn the_driver_carries_a_stood_down_siblings_result_too() {
        let (orch, first, _) = durable_env().await;
        let second = sibling_record(&first);
        register_warm(&orch);
        insert(&orch.db.local, &first).await.unwrap();
        insert(&orch.db.local, &second).await.unwrap();
        resolve(&orch, &orch.db.local, &first, ELAPSED, false)
            .await
            .unwrap();
        orch.db
            .local
            .execute(
                "UPDATE agent_waits SET state='resolving',resolution_json=?1 WHERE id='wait-2'",
                (EXITED,),
            )
            .await
            .unwrap();

        let prompt = resume_prompt_for_turn(&orch.db.local, &second, EXITED).await;

        for expected in [ELAPSED, EXITED, "tool-1", "tool-2"] {
            assert!(
                prompt.contains(expected),
                "missing {expected} in:\n{prompt}"
            );
        }
    }
    #[tokio::test]
    async fn an_already_answered_abandoned_row_is_cleared_without_a_second_result() {
        let (orch, record, _) = durable_env().await;
        insert(&orch.db.local, &record).await.unwrap();
        orch.db
            .local
            .execute(
                "UPDATE agent_waits SET state='resolving' WHERE id='wait-1'",
                (),
            )
            .await
            .unwrap();
        store_result_once(&orch, &orch.db.local, &record, ELAPSED)
            .await
            .unwrap();
        reconstruct_session(&orch).await;
        register_warm_for(&orch, "run-2", "session-2");

        suspend(&orch, &orch.db.local, &successor_record(&record))
            .await
            .unwrap();

        assert_eq!(wait_row(&orch, "wait-1").await.0, "cancelled");
        assert_eq!(active_wait_count(&orch).await, 1);
        let results = tool_results(&orch).await;
        assert_eq!(
            results.len(),
            1,
            "an already-answered call must not be answered twice"
        );
        assert!(results[0].1.contains("elapsed"));
    }
    #[tokio::test]
    async fn supersession_cannot_answer_a_call_a_resolver_has_already_claimed() {
        let (orch, record, _) = durable_env().await;
        insert(&orch.db.local, &record).await.unwrap();
        assert!(
            claim_result_delivery(&orch.db.local, "wait-1")
                .await
                .unwrap(),
            "the resolver wins the claim first"
        );
        reconstruct_session(&orch).await;
        register_warm_for(&orch, "run-2", "session-2");

        suspend(&orch, &orch.db.local, &successor_record(&record))
            .await
            .unwrap();

        assert!(
            tool_results(&orch).await.is_empty(),
            "supersession must not answer a call another writer claimed"
        );
        assert_eq!(wait_row(&orch, "wait-1").await.0, "cancelled");
        assert_eq!(active_wait_count(&orch).await, 1);

        append_claimed_result(&orch, &orch.db.local, &record, ELAPSED)
            .await
            .unwrap();
        let results = tool_results(&orch).await;
        assert_eq!(results.len(), 1);
        assert!(results[0].1.contains("elapsed"));
    }
    #[tokio::test]
    async fn a_resolver_cannot_answer_a_call_supersession_already_answered() {
        let (orch, record, _) = durable_env().await;
        insert(&orch.db.local, &record).await.unwrap();
        reconstruct_session(&orch).await;
        register_warm_for(&orch, "run-2", "session-2");
        suspend(&orch, &orch.db.local, &successor_record(&record))
            .await
            .unwrap();
        assert_eq!(tool_results(&orch).await.len(), 1);

        store_result_once(&orch, &orch.db.local, &record, ELAPSED)
            .await
            .unwrap();

        let results = tool_results(&orch).await;
        assert_eq!(results.len(), 1, "one tool use is answered exactly once");
        assert!(results[0].1.contains("abandoned"));
    }
    #[tokio::test]
    async fn a_claim_interrupted_by_a_restart_still_answers_its_call() {
        let (orch, base, _) = durable_env().await;
        register_warm(&orch);
        let mut record = run_batch_record(&base, true);
        if let Condition::RunBatch { host, .. } = &mut record.condition {
            *host = true;
        }
        insert(&orch.db.local, &record).await.unwrap();
        assert!(claim_result_delivery(&orch.db.local, "wait-1")
            .await
            .unwrap());

        reconcile(&orch).await;

        for _ in 0..200 {
            if wait_state(&orch).await == "resolved" {
                break;
            }
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
        assert_eq!(wait_state(&orch).await, "resolved");
        let results = tool_results(&orch).await;
        assert_eq!(
            results.len(),
            1,
            "the interrupted claim must not swallow the answer"
        );
    }
    #[tokio::test]
    async fn a_parked_remote_batch_answered_after_a_restart_is_not_swallowed_by_a_dead_claim() {
        let (orch, base, _) = durable_env().await;
        register_warm(&orch);
        let record = run_batch_record(&base, true);
        insert(&orch.db.local, &record).await.unwrap();
        assert!(claim_result_delivery(&orch.db.local, "wait-1")
            .await
            .unwrap());

        reconcile(&orch).await;
        assert_eq!(wait_state(&orch).await, "pending");
        adopted::deliver_batch_result(
            &orch,
            &orch.db.local,
            "request-1",
            "succeeded",
            "the batch's real result",
        )
        .await;

        assert_eq!(wait_state(&orch).await, "resolved");
        let results = tool_results(&orch).await;
        assert_eq!(
            results.len(),
            1,
            "the dead claim must not swallow the answer"
        );
        assert!(results[0].1.contains("the batch's real result"));
    }
    #[tokio::test]
    async fn a_held_claim_blocks_delivery_until_it_is_reclaimed() {
        let (orch, record, _) = durable_env().await;
        insert(&orch.db.local, &record).await.unwrap();
        assert!(claim_result_delivery(&orch.db.local, "wait-1")
            .await
            .unwrap());

        store_result_once(&orch, &orch.db.local, &record, ELAPSED)
            .await
            .unwrap();
        assert!(
            tool_results(&orch).await.is_empty(),
            "a held claim blocks delivery, which is why a dead writer's claim must be reclaimed"
        );

        reclaim_interrupted_delivery(&orch.db.local, &SuspendedCall::of(&record), None).await;
        store_result_once(&orch, &orch.db.local, &record, ELAPSED)
            .await
            .unwrap();
        assert_eq!(tool_results(&orch).await.len(), 1);
    }
    async fn resolver_in_flight(orch: &Orchestrator) {
        for (id, sequence) in [("successor-turn", 2), ("other-turn", 3)] {
            orch.db
                .local
                .execute(
                    "INSERT INTO turns (id,session_id,run_id,job_id,sequence,predecessor_id,state,start_reason,created_at,updated_at) VALUES (?1,'session-1','run-1','job-1',?2,'pred-turn','pending','wait_resolved',2,2)",
                    (id, sequence),
                )
                .await
                .unwrap();
        }
        orch.db
            .local
            .execute(
                "UPDATE agent_waits SET state='resolving',resolution_json=?1 WHERE id='wait-1'",
                (ELAPSED,),
            )
            .await
            .unwrap();
    }
    #[tokio::test]
    async fn run_batch_abandonment_keeps_the_batch_until_it_settles() {
        for cause in AbandonCause::ALL {
            let (orch, base, _) = durable_env().await;
            let record = run_batch_record(&base, true);
            insert(&orch.db.local, &record).await.unwrap();
            let call = SuspendedCall::of(&record);

            assert!(mark_abandoned(&orch.db.local, &record.id, cause)
                .await
                .unwrap());
            divert_to_job(&orch, &orch.db.local, &record, "late batch result", true)
                .await
                .unwrap();
            assert_eq!(wait_state(&orch).await, "resolving");
            finish_abandonment(&orch, &orch.db.local, &call, cause)
                .await
                .unwrap();
            finish_abandonment(&orch, &orch.db.local, &call, cause)
                .await
                .unwrap();
            resolve(&orch, &orch.db.local, &record, "late batch result", true)
                .await
                .unwrap();

            assert_eq!(wait_state(&orch).await, "cancelled");
            assert!(wait_resolved_turns(&orch).await.is_empty());
            let results = tool_results(&orch).await;
            assert_eq!(results.len(), 1, "{cause:?}: {results:?}");
            assert!(!results[0].1.contains("late batch result"));
            let detached = detached::load(&orch.db.local, "request-1").await.unwrap();
            match cause {
                AbandonCause::Superseded => {
                    assert_eq!(detached.unwrap().state, detached::DetachedState::Running);
                }
                AbandonCause::OperatorCompact => {
                    let detached = detached
                        .expect("Compact's cancel is not the batch's death: it keeps the hold");
                    assert_eq!(detached.state, detached::DetachedState::Running);
                    assert!(detached.holds_branch);
                    assert_eq!(detached.reason, COMPACTED_WHILE_RUNNING);
                    assert!(results[0].1.contains("operator_compact"));
                }
            }
        }
    }
    #[test]
    fn abandonment_causes_round_trip_through_their_payloads() {
        assert_eq!(
            abandoned_result(AbandonCause::Superseded),
            serde_json::json!({
                "outcome": "abandoned",
                "error": "This call's turn was replaced before its wait finished, so the wait was abandoned. Reissue it if the work still matters."
            })
            .to_string()
        );
        for cause in AbandonCause::ALL {
            let payload = abandoned_result(cause);
            assert!(is_abandonment(Some(&payload)));
            assert_eq!(AbandonCause::of(Some(&payload)), cause);
        }
    }
    #[tokio::test]
    async fn the_resolver_wins_when_it_owns_the_continuation_first() {
        let (orch, record, _) = durable_env().await;
        insert(&orch.db.local, &record).await.unwrap();
        resolver_in_flight(&orch).await;

        assert!(
            claim_continuation(&orch.db.local, "wait-1", "successor-turn")
                .await
                .unwrap(),
            "the resolver wins an unabandoned row"
        );
        assert!(
            !mark_abandoned(&orch.db.local, "wait-1", AbandonCause::Superseded)
                .await
                .unwrap(),
            "abandonment must lose once the resume is owned"
        );
        let (_, resolution, _) = wait_row(&orch, "wait-1").await;
        assert_eq!(resolution.as_deref(), Some(ELAPSED));
    }
    #[tokio::test]
    async fn owning_a_continuation_is_re_entrant_for_its_own_successor() {
        let (orch, record, _) = durable_env().await;
        insert(&orch.db.local, &record).await.unwrap();
        resolver_in_flight(&orch).await;

        assert!(
            claim_continuation(&orch.db.local, "wait-1", "successor-turn")
                .await
                .unwrap()
        );
        assert!(
            claim_continuation(&orch.db.local, "wait-1", "successor-turn")
                .await
                .unwrap(),
            "a replay re-drives the successor it already owns"
        );
        assert!(
            !claim_continuation(&orch.db.local, "wait-1", "other-turn")
                .await
                .unwrap(),
            "but never a foreign successor"
        );
    }
    #[tokio::test]
    async fn a_resolver_overtaken_by_abandonment_stands_down_without_resuming() {
        let (orch, record, _) = durable_env().await;
        insert(&orch.db.local, &record).await.unwrap();
        register_warm(&orch);
        orch.db
            .local
            .execute(
                "UPDATE agent_waits SET state='resolving',resolution_json=?1 WHERE id='wait-1'",
                (ELAPSED,),
            )
            .await
            .unwrap();
        assert!(
            mark_abandoned(&orch.db.local, "wait-1", AbandonCause::Superseded)
                .await
                .unwrap()
        );

        resolve(&orch, &orch.db.local, &record, ELAPSED, true)
            .await
            .unwrap();

        assert!(
            wait_resolved_turns(&orch).await.is_empty(),
            "an overtaken resolver must not create a successor"
        );
        assert_eq!(
            orch.process_state.get_current_turn_id("run-1"),
            None,
            "an overtaken resolver must not resume the run"
        );
        assert_eq!(
            turn_state_of(&orch, "pred-turn").await,
            "yielded",
            "the abandoned turn is left where it was"
        );
    }
    #[tokio::test]
    async fn abandonment_delivery_boundary_replay_is_exclusive_and_idempotent() {
        for batch in [false, true] {
            for cause in AbandonCause::ALL {
                for boundary in 0..4 {
                    let (orch, base, _) = durable_env().await;
                    let record = if batch {
                        run_batch_record(&base, false)
                    } else {
                        base
                    };
                    insert(&orch.db.local, &record).await.unwrap();
                    register_warm(&orch);
                    resolver_in_flight(&orch).await;
                    let seeded_turns = wait_resolved_turns(&orch).await;
                    let call = SuspendedCall::of(&record);
                    assert!(mark_abandoned(&orch.db.local, &record.id, cause)
                        .await
                        .unwrap());
                    let stored = wait_row(&orch, &record.id).await.1;
                    assert!(
                        !claim_continuation(&orch.db.local, &record.id, "successor-turn")
                            .await
                            .unwrap()
                    );
                    match boundary {
                        1 => assert!(claim_result_delivery(&orch.db.local, &record.id)
                            .await
                            .unwrap()),
                        2 | 3 => {
                            deliver_abandonment(&orch, &orch.db.local, &call, cause, None).await;
                            if boundary == 3 {
                                cancel_abandoned(&orch.db.local, &record.id, cause)
                                    .await
                                    .unwrap();
                            }
                        }
                        _ => {}
                    }
                    let before = tool_results(&orch).await;
                    redrive_resolving(&orch, &orch.db.local, &record, stored.clone(), None).await;
                    let after = tool_results(&orch).await;
                    assert_eq!(
                        after.len(),
                        1,
                        "batch={batch}, cause={cause:?}, cut={boundary}"
                    );
                    if !before.is_empty() {
                        assert_eq!(after, before, "recovery must not replace a delivered event");
                    }
                    assert_eq!(wait_row(&orch, &record.id).await.0, "cancelled");
                    assert_eq!(wait_row(&orch, &record.id).await.1, stored);
                    assert_eq!(wait_resolved_turns(&orch).await, seeded_turns);
                    assert!(
                        !claim_continuation(&orch.db.local, &record.id, "successor-turn")
                            .await
                            .unwrap()
                    );
                    redrive_resolving(&orch, &orch.db.local, &record, stored, None).await;
                    assert_eq!(
                        tool_results(&orch).await,
                        after,
                        "duplicate replay is inert"
                    );
                }
            }
        }
    }
    #[tokio::test]
    async fn a_delivered_result_is_never_reclaimed_or_answered_twice() {
        let (orch, record, _) = durable_env().await;
        insert(&orch.db.local, &record).await.unwrap();
        store_result_once(&orch, &orch.db.local, &record, ELAPSED)
            .await
            .unwrap();
        let claimed_at = wait_row(&orch, "wait-1").await.2;
        assert!(claimed_at.is_some());

        reclaim_interrupted_delivery(&orch.db.local, &SuspendedCall::of(&record), None).await;

        assert_eq!(
            wait_row(&orch, "wait-1").await.2,
            claimed_at,
            "a completed delivery keeps its claim"
        );
        store_result_once(&orch, &orch.db.local, &record, ELAPSED)
            .await
            .unwrap();
        assert_eq!(tool_results(&orch).await.len(), 1);
    }
    #[tokio::test]
    async fn a_failed_append_gives_back_its_claim() {
        let (orch, record, _) = durable_env().await;
        insert(&orch.db.local, &record).await.unwrap();
        let unstorable = Record {
            run_id: "missing-run".into(),
            ..record.clone()
        };
        assert!(claim_result_delivery(&orch.db.local, "wait-1")
            .await
            .unwrap());
        assert!(
            append_claimed_result(&orch, &orch.db.local, &unstorable, ELAPSED)
                .await
                .is_err()
        );

        assert_eq!(
            wait_row(&orch, "wait-1").await.2,
            None,
            "a claim is held only by a delivery that landed"
        );
        store_result_once(&orch, &orch.db.local, &record, ELAPSED)
            .await
            .unwrap();
        assert_eq!(tool_results(&orch).await.len(), 1);
    }
    #[tokio::test]
    async fn a_job_stranded_by_a_pre_fix_row_recovers_on_its_next_suspension() {
        let (orch, record, _) = durable_env().await;
        orch.db
            .local
            .execute(
                "INSERT INTO agent_waits(id,job_id,run_id,session_id,predecessor_turn_id,tool_use_id,condition_json,state,created_at) VALUES('stranded','job-1','run-1','session-1','pred-turn','tool-0','{\"kind\":\"duration\"}','pending',1)",
                (),
            )
            .await
            .unwrap();
        orch.db
            .local
            .execute(
                "UPDATE turns SET state='completed' WHERE id='pred-turn'",
                (),
            )
            .await
            .unwrap();
        reconstruct_session(&orch).await;
        register_warm_for(&orch, "run-2", "session-2");

        suspend(&orch, &orch.db.local, &successor_record(&record))
            .await
            .unwrap();

        assert_eq!(wait_row(&orch, "stranded").await.0, "cancelled");
        assert_eq!(wait_row(&orch, "wait-2").await.0, "pending");
        assert_eq!(active_wait_count(&orch).await, 1);
    }
    #[tokio::test]
    async fn self_suspend_preserves_pending_wait_while_user_stop_cancels() {
        let (orch, record, _) = durable_env().await;
        insert(&orch.db.local, &record).await.unwrap();
        register_warm(&orch);

        crate::orchestrator::lifecycle::suspend_run_for_durable_wait(
            &orch,
            "run-1",
            "owned_wait_suspended",
            crate::agent_process::process::GoalPauseOwner::DurableWait {
                wait_id: record.id.clone(),
            },
        )
        .unwrap();
        assert_eq!(
            wait_state(&orch).await,
            "pending",
            "self-suspend must preserve the pending wait"
        );
        assert!(
            orch.process_state
                .processes
                .lock()
                .unwrap()
                .get("run-1")
                .is_some(),
            "self-suspend keeps the process warm for resume"
        );

        assert!(matches!(
            crate::execution::jobs::admit_codex_goal_turn(
                &orch,
                orch.db.local.clone(),
                "run-1",
                "session-1",
                "job-1",
                "provider-before-stop",
                None,
            )
            .unwrap(),
            crate::execution::jobs::CodexGoalTurnAdmission::Deferred { .. }
        ));

        crate::orchestrator::lifecycle::stop_active_turn_for_run(
            &orch,
            "run-1",
            crate::orchestrator::lifecycle::ExternalStop::Operator,
        );
        assert_eq!(
            wait_state(&orch).await,
            "cancelled",
            "external stop cancels the wait"
        );
        assert!(wait_resolved_turns(&orch).await.is_empty());
        assert_eq!(turn_state_of(&orch, "pred-turn").await, "cancelled");
        assert_eq!(
            orch.db
                .local
                .query_opt_text(
                    "SELECT end_reason FROM turns WHERE id = ?1",
                    ("pred-turn".to_string(),),
                )
                .await
                .unwrap()
                .as_deref(),
            Some("user_stop")
        );
    }
    use crate::messages::delivery::{nudge_job_for_urgency, Hold, NudgeOutcome};
    use crate::messages::queued::DeliveryUrgency;
    #[tokio::test]
    async fn an_escalated_direct_ends_terminal_and_checks_parks_and_their_triggers_stand_down() {
        let parks = [
            (
                Condition::Terminal {
                    uri: "cairn://p/prj/1/1/builder/terminal/tests".into(),
                    slug: "tests".into(),
                    owner: None,
                    on: TerminalWaitEvent::Exit,
                    phrase: None,
                },
                "waitFor: terminal tests exit",
            ),
            (
                Condition::Checks {
                    uri: "cairn://p/prj/1/1/reviewer/checks".into(),
                    job_id: "job-other".into(),
                    suite: Some("rust-tests".into()),
                    own: false,
                },
                "waitFor: checks verdict rust-tests",
            ),
        ];
        for (condition, label) in parks {
            let (orch, base, _) = durable_env().await;
            let record = Record {
                condition,
                deadline: None,
                ..base
            };
            insert(&orch.db.local, &record).await.unwrap();
            register_warm(&orch);
            seed_direct(&orch, "interrupt").await;

            assert_eq!(
                nudge_job_for_urgency(&orch, "job-1", DeliveryUrgency::Interrupt).unwrap(),
                NudgeOutcome::SupersededWait {
                    labels: vec![label.into()]
                }
            );
            await_wait_state(&orch, "wait-1", "resolved").await;

            let stood_down = tokio::time::timeout(
                Duration::from_secs(5),
                owned_wait::trigger(orch.clone(), orch.db.local.clone(), record.clone()),
            )
            .await
            .unwrap_or_else(|_| panic!("{label}: the trigger kept polling a resolved row"));
            assert_eq!(
                stood_down.unwrap_err(),
                "this wait was settled by another resolver",
                "{label}"
            );

            drive_resolution(&orch, &orch.db.local, &record, EXITED, false).await;
            assert_eq!(wait_resolved_turns(&orch).await.len(), 1, "{label}");
            assert_eq!(tool_result_count(&orch).await, 1, "{label}");
            assert_eq!(wait_state(&orch).await, "resolved", "{label}");
        }
    }
    #[tokio::test]
    async fn a_queued_direct_to_a_waitfor_park_is_held_and_names_the_steer() {
        let (orch, base, _) = durable_env().await;
        let wait = ten_minute_wait(base);
        insert(&orch.db.local, &wait).await.unwrap();
        register_warm(&orch);
        seed_direct(&orch, "queue").await;

        let outcome = nudge_job_for_urgency(&orch, "job-1", DeliveryUrgency::Queue).unwrap();
        let NudgeOutcome::Held(hold) = outcome else {
            panic!("a queued message must not end a wait: {outcome:?}");
        };
        assert!(
            hold.render().contains("a steered message reaches it now"),
            "{}",
            hold.render()
        );
        assert_eq!(
            hold,
            Hold::Wait {
                labels: vec!["waitFor: duration".into()],
                supersedable: true,
                notes: Vec::new(),
                since: Some(wait.created.div_euclid(1000)),
                bound: Some(crate::messages::delivery::WaitBound {
                    kind: crate::messages::delivery::WaitBoundKind::Until,
                    at: wait.deadline.unwrap().div_euclid(1000),
                }),
            }
        );
        assert_eq!(wait_state(&orch).await, "pending");
        assert!(wait_resolved_turns(&orch).await.is_empty());
        assert!(!direct_push_delivered(&orch).await);
    }
    const CHECK_SETTLED: &str = "[Check request settled] `rust-lint` on `abc123` — passed.";

    async fn resolution(orch: &Orchestrator) -> serde_json::Value {
        let stored = wait_row(orch, "wait-1")
            .await
            .1
            .expect("the wait was answered");
        serde_json::from_str(&stored).unwrap()
    }

    async fn resume_cause(orch: &Orchestrator) -> String {
        orch.db
            .local
            .query_one(
                "SELECT resume_cause FROM agent_waits WHERE id='wait-1'",
                (),
                |r| r.text(0),
            )
            .await
            .unwrap()
    }

    async fn eventually_delivered(orch: &Orchestrator, sql: &str) {
        for _ in 0..200 {
            if orch
                .db
                .local
                .query_opt_text(sql, ())
                .await
                .unwrap()
                .is_some()
            {
                return;
            }
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
        panic!("never delivered: {sql}");
    }

    #[tokio::test]
    async fn a_system_direct_ends_a_parked_duration_and_reaches_its_successor() {
        let (orch, base, _) = durable_env().await;
        let wait = ten_minute_wait(base);
        insert(&orch.db.local, &wait).await.unwrap();
        register_warm(&orch);
        seed_system_direct(
            &orch,
            "chk-1",
            crate::orchestrator::attention_push::Wake::Wake,
            CHECK_SETTLED,
        )
        .await;

        assert_eq!(
            nudge_job_for_urgency(&orch, "job-1", DeliveryUrgency::Queue).unwrap(),
            NudgeOutcome::SupersededWait {
                labels: vec!["waitFor: duration".into()]
            }
        );
        eventually_resolved_turns(&orch, 1).await;
        let answer = resolution(&orch).await;
        assert_eq!(answer["outcome"], "superseded_by_notice");
        assert_eq!(answer["notice"], CHECK_SETTLED);
        assert!(answer["elapsedMs"].is_i64() && answer["deadlineMs"].is_i64());
        assert_eq!(resume_cause(&orch).await, "system");
        assert_eq!(tool_result_count(&orch).await, 1);
        eventually_delivered(
            &orch,
            "SELECT 'delivered' FROM attention_pushes WHERE key='direct:chk-1' AND delivered_event_id IS NOT NULL",
        )
        .await;

        drive_resolution(&orch, &orch.db.local, &wait, ELAPSED, false).await;
        assert_eq!(wait_resolved_turns(&orch).await.len(), 1);
        assert_eq!(tool_result_count(&orch).await, 1);
    }

    #[tokio::test]
    async fn an_owed_batch_result_ends_a_parked_duration() {
        let (orch, base, _) = durable_env().await;
        insert(&orch.db.local, &ten_minute_wait(base))
            .await
            .unwrap();
        register_warm(&orch);
        let now = chrono::Utc::now().timestamp();
        orch.db
            .local
            .write(|c| {
                Box::pin(async move {
                    crate::messages::side_channel::queue_owed_notice(
                        c,
                        "notice-1",
                        "job-1",
                        crate::orchestrator::wakes::SOURCE_KIND_RUN_BATCH,
                        "request-9",
                        "Batch `cargo test` finished: passed. Its output is at cairn:~/batches/request-9.",
                        now,
                    )
                    .await
                })
            })
            .await
            .unwrap();

        assert_eq!(
            nudge_job_for_urgency(&orch, "job-1", DeliveryUrgency::Queue).unwrap(),
            NudgeOutcome::SupersededWait {
                labels: vec!["waitFor: duration".into()]
            }
        );
        eventually_resolved_turns(&orch, 1).await;
        assert_eq!(
            resolution(&orch).await["notice"],
            "Batch `cargo test` finished: passed."
        );
        eventually_delivered(
            &orch,
            "SELECT 'delivered' FROM suppressed_wakes WHERE id='notice-1' AND delivered_at IS NOT NULL",
        )
        .await;
    }

    #[tokio::test]
    async fn a_keyed_push_without_a_message_ends_a_parked_duration() {
        for key in ["tasks:anchor-1:wait", "turn-checks:job-1"] {
            let (orch, base, _) = durable_env().await;
            insert(&orch.db.local, &ten_minute_wait(base))
                .await
                .unwrap();
            register_warm(&orch);
            seed_push(&orch, key, crate::orchestrator::attention_push::Wake::Wake).await;
            assert_eq!(
                nudge_job_for_urgency(&orch, "job-1", DeliveryUrgency::Steer).unwrap(),
                NudgeOutcome::SupersededWait {
                    labels: vec!["waitFor: duration".into()]
                },
                "{key}"
            );
            eventually_resolved_turns(&orch, 1).await;
            assert_eq!(resolution(&orch).await["notice"], key);
        }
    }

    #[tokio::test]
    async fn a_passive_notice_leaves_a_parked_duration_held() {
        let (orch, base, _) = durable_env().await;
        insert(&orch.db.local, &ten_minute_wait(base))
            .await
            .unwrap();
        register_warm(&orch);
        let passive = crate::orchestrator::attention_push::Wake::Passive;
        for key in [
            "queue-placement:job-1",
            "catchup:job-1",
            "tasks:anchor-1:wait",
        ] {
            seed_push(&orch, key, passive).await;
        }
        seed_system_direct(&orch, "chk-1", passive, CHECK_SETTLED).await;

        let outcome = nudge_job_for_urgency(&orch, "job-1", DeliveryUrgency::Queue).unwrap();
        assert!(matches!(outcome, NudgeOutcome::Held(_)), "{outcome:?}");
        assert_eq!(wait_state(&orch).await, "pending");
        assert!(wait_resolved_turns(&orch).await.is_empty());
    }

    #[tokio::test]
    async fn a_steered_message_outranks_a_notice_at_a_parked_duration() {
        let (orch, base, _) = durable_env().await;
        insert(&orch.db.local, &ten_minute_wait(base))
            .await
            .unwrap();
        register_warm(&orch);
        seed_system_direct(
            &orch,
            "chk-1",
            crate::orchestrator::attention_push::Wake::Wake,
            CHECK_SETTLED,
        )
        .await;
        seed_direct(&orch, "steer").await;
        assert_eq!(
            nudge_job_for_urgency(&orch, "job-1", DeliveryUrgency::Steer).unwrap(),
            NudgeOutcome::SupersededWait {
                labels: vec!["waitFor: duration".into()]
            }
        );
        eventually_resolved_turns(&orch, 1).await;
        assert_eq!(resolution(&orch).await["outcome"], "superseded_by_message");
        assert_eq!(resume_cause(&orch).await, "addressed");
    }

    #[tokio::test]
    async fn a_notice_holds_for_a_park_on_anything_but_durations() {
        let terminal = Condition::Terminal {
            uri: "cairn://p/prj/1/1/builder/terminal/tests".into(),
            slug: "tests".into(),
            owner: None,
            on: TerminalWaitEvent::Exit,
            phrase: None,
        };
        let checks = Condition::Checks {
            uri: "cairn://p/prj/1/1/reviewer/checks".into(),
            job_id: "job-other".into(),
            suite: Some("rust-tests".into()),
            own: false,
        };
        let batch = run_batch_condition(false, Some("cargo test"));
        let parks: [(Option<Condition>, Condition); 4] = [
            (Some(Condition::Duration), terminal),
            (None, checks),
            (None, batch.clone()),
            (Some(Condition::Duration), batch),
        ];
        for (duration, other) in parks {
            let (orch, base, _) = durable_env().await;
            let mut parked = 1;
            if duration.is_some() {
                insert(&orch.db.local, &ten_minute_wait(base.clone()))
                    .await
                    .unwrap();
                parked += 1;
            }
            let other = Record {
                condition: other,
                deadline: None,
                ..sibling_record(&base)
            };
            insert(&orch.db.local, &other).await.unwrap();
            register_warm(&orch);
            seed_system_direct(
                &orch,
                "chk-1",
                crate::orchestrator::attention_push::Wake::Wake,
                CHECK_SETTLED,
            )
            .await;
            let outcome = nudge_job_for_urgency(&orch, "job-1", DeliveryUrgency::Queue).unwrap();
            assert!(
                matches!(outcome, NudgeOutcome::Held(_)),
                "{}: {outcome:?}",
                other.condition.label()
            );
            assert_eq!(active_wait_count(&orch).await, parked, "nothing was ended");
        }
    }

    #[tokio::test]
    async fn a_notice_holds_a_parked_duration_beside_a_call_still_in_flight() {
        let (orch, base, _) = durable_env().await;
        insert(&orch.db.local, &ten_minute_wait(base))
            .await
            .unwrap();
        register_warm(&orch);
        orch.db
            .local
            .execute(
                "INSERT INTO events(id,run_id,session_id,turn_id,sequence,timestamp,event_type,data,created_at) VALUES('ev-calls','run-1','session-1','pred-turn',1,1,'assistant',?1,1)",
                (serde_json::json!({"eventType": "assistant", "isError": false, "toolUses": [
                    {"id": "tool-1", "name": "mcp__cairn__run", "input": {}},
                    {"id": "tool-2", "name": "mcp__cairn__run", "input": {}}
                ]})
                .to_string(),),
            )
            .await
            .unwrap();
        seed_system_direct(
            &orch,
            "chk-1",
            crate::orchestrator::attention_push::Wake::Wake,
            CHECK_SETTLED,
        )
        .await;
        let outcome = nudge_job_for_urgency(&orch, "job-1", DeliveryUrgency::Queue).unwrap();
        assert!(matches!(outcome, NudgeOutcome::Held(_)), "{outcome:?}");
        assert_eq!(wait_state(&orch).await, "pending");
        assert!(wait_resolved_turns(&orch).await.is_empty());
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_timer_and_a_notice_racing_leave_one_answer_and_one_successor() {
        let (orch, base, _) = durable_env().await;
        let wait = ten_minute_wait(base);
        insert(&orch.db.local, &wait).await.unwrap();
        register_warm(&orch);
        seed_system_direct(
            &orch,
            "chk-1",
            crate::orchestrator::attention_push::Wake::Wake,
            CHECK_SETTLED,
        )
        .await;
        let timer = cairn_common::task::spawn({
            let (orch, wait) = (orch.clone(), wait.clone());
            async move {
                drive_resolution(&orch, &orch.db.local, &wait, ELAPSED, false).await;
            }
        });
        let notice = tokio::task::spawn_blocking({
            let orch = orch.clone();
            move || nudge_job_for_urgency(&orch, "job-1", DeliveryUrgency::Queue)
        });
        timer.await.unwrap();
        notice.await.unwrap().unwrap();

        eventually_resolved_turns(&orch, 1).await;
        assert_eq!(tool_result_count(&orch).await, 1, "one answer");
        let outcome = resolution(&orch).await["outcome"].clone();
        assert!(
            outcome == "elapsed" || outcome == "superseded_by_notice",
            "{outcome}"
        );
        eventually_delivered(
            &orch,
            "SELECT 'delivered' FROM attention_pushes WHERE key='direct:chk-1' AND delivered_event_id IS NOT NULL",
        )
        .await;
    }

    #[tokio::test]
    async fn a_notice_resumes_a_codex_duration_park_with_its_goal_reactivated() {
        let (orch, batch, requests, goal_status) = owned_goal_env().await;
        let record = Record {
            condition: Condition::Duration,
            deadline: Some(chrono::Utc::now().timestamp_millis() + 600_000),
            ..batch
        };
        assert!(
            suspend(&orch, &orch.db.local, &record)
                .await
                .unwrap()
                .parked()
                .await
        );
        orch.process_state.set_current_turn_id("run-1", None);
        let parked_row = orch
            .db
            .local
            .query_one(
                "SELECT state || '/' || COALESCE(hold,'-') || '/' || predecessor_turn_id FROM agent_waits",
                (),
                |r| r.text(0),
            )
            .await
            .unwrap();
        assert_eq!(parked_row, "pending/-/pred-turn", "the duration is parked");
        assert!(!orch.park_slots.armed("run-1"), "the park has landed");
        seed_system_direct(
            &orch,
            "chk-1",
            crate::orchestrator::attention_push::Wake::Wake,
            CHECK_SETTLED,
        )
        .await;
        let outcome = nudge_job_for_urgency(&orch, "job-1", DeliveryUrgency::Queue).unwrap();
        let rows = orch
            .db
            .local
            .query_all(
                "SELECT state || '/' || COALESCE(hold,'-') || '/' || COALESCE(resolution_json,'-') FROM agent_waits",
                (),
                |r| r.text(0),
            )
            .await
            .unwrap();
        assert_eq!(
            outcome,
            NudgeOutcome::SupersededWait {
                labels: vec!["waitFor: duration".into()]
            },
            "waits after the nudge: {rows:?}; current turn {:?}",
            orch.process_state.get_current_turn_id("run-1")
        );
        let mut prompts = Vec::new();
        for _ in 0..400 {
            prompts = owned_prompts(&requests);
            if !prompts.is_empty() {
                break;
            }
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
        assert_eq!(prompts.len(), 1, "one successor");
        assert!(
            prompts[0].contains("superseded_by_notice"),
            "{}",
            prompts[0]
        );
        assert!(
            prompts[0].contains("[Check request settled]"),
            "{}",
            prompts[0]
        );
        assert_eq!(owned_active_requests(&requests), 1);
        assert_eq!(*goal_status.lock().unwrap(), "active");
        let events = owned_event_data(&orch, "system:codex_goal_reactivated").await;
        assert_eq!(events.len(), 1, "{events:?}");
        assert!(events[0].contains("durable_wait"), "{events:?}");
    }

    #[tokio::test]
    async fn a_notice_older_than_the_parked_turn_does_not_end_it() {
        let (orch, base, _) = durable_env().await;
        insert(&orch.db.local, &ten_minute_wait(base))
            .await
            .unwrap();
        register_warm(&orch);
        seed_system_direct(
            &orch,
            "chk-1",
            crate::orchestrator::attention_push::Wake::Wake,
            CHECK_SETTLED,
        )
        .await;
        orch.db
            .local
            .execute(
                "UPDATE turns SET created_at = ?1 WHERE id = 'pred-turn'",
                (chrono::Utc::now().timestamp() + 60,),
            )
            .await
            .unwrap();
        let outcome = nudge_job_for_urgency(&orch, "job-1", DeliveryUrgency::Queue).unwrap();
        assert!(matches!(outcome, NudgeOutcome::Held(_)), "{outcome:?}");
        assert_eq!(wait_state(&orch).await, "pending");
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_notice_during_the_handoff_ends_the_park_once_it_lands() {
        let (orch, base, _) = durable_env().await;
        insert(&orch.db.local, &ten_minute_wait(base))
            .await
            .unwrap();
        register_warm(&orch);
        orch.process_state
            .set_current_turn_id("run-1", Some("pred-turn"));
        seed_system_direct(
            &orch,
            "chk-1",
            crate::orchestrator::attention_push::Wake::Wake,
            CHECK_SETTLED,
        )
        .await;
        let held = {
            let orch = orch.clone();
            tokio::task::spawn_blocking(move || {
                nudge_job_for_urgency(&orch, "job-1", DeliveryUrgency::Queue)
            })
            .await
            .unwrap()
            .unwrap()
        };
        assert!(
            !matches!(held, NudgeOutcome::SupersededWait { .. }),
            "{held:?}"
        );
        assert_eq!(wait_state(&orch).await, "pending");

        orch.process_state.set_current_turn_id("run-1", None);
        {
            let orch = orch.clone();
            tokio::task::spawn_blocking(move || {
                crate::messages::delivery::steer_park_for_waiting_wake(&orch, "run-1")
            })
            .await
            .unwrap();
        }
        eventually_resolved_turns(&orch, 1).await;
        assert_eq!(resolution(&orch).await["outcome"], "superseded_by_notice");
    }

    #[tokio::test]
    async fn a_steered_direct_sets_aside_waits_and_run_batches_and_holds_for_an_mcp_continuation() {
        let batch_of = |base: &Record| Record {
            condition: run_batch_condition(false, Some("cargo test")),
            deadline: None,
            ..base.clone()
        };
        let (orch, base, _) = durable_env().await;
        insert(&orch.db.local, &ten_minute_wait(base.clone()))
            .await
            .unwrap();
        insert(&orch.db.local, &batch_of(&sibling_record(&base)))
            .await
            .unwrap();
        register_warm(&orch);
        seed_direct(&orch, "steer").await;
        assert_eq!(
            nudge_job_for_urgency(&orch, "job-1", DeliveryUrgency::Steer).unwrap(),
            NudgeOutcome::SupersededWait {
                labels: vec!["waitFor: duration".into(), "run: cargo test".into()]
            }
        );
        eventually_resolved_turns(&orch, 1).await;
        assert_eq!(tool_result_count(&orch).await, 2, "each call answered once");
        assert_eq!(active_wait_count(&orch).await, 0);

        let (orch, base, _) = durable_env().await;
        let host = Record {
            condition: Condition::RunBatch {
                request_id: "request-1".into(),
                commits: false,
                label: Some("slow".into()),
                host: true,
                identity: None,
                verdict_only: false,
                settlement: None,
                bound: None,
            },
            deadline: None,
            ..base
        };
        insert(&orch.db.local, &host).await.unwrap();
        register_warm(&orch);
        seed_direct(&orch, "interrupt").await;
        assert_eq!(
            nudge_job_for_urgency(&orch, "job-1", DeliveryUrgency::Interrupt).unwrap(),
            NudgeOutcome::SupersededWait {
                labels: vec!["run: slow".into()]
            }
        );
        eventually_resolved_turns(&orch, 1).await;
        let detached = detached::load(&orch.db.local, "request-1")
            .await
            .unwrap()
            .expect("the host batch runs on under a detached row");
        assert_eq!(detached.state, detached::DetachedState::Running);
        assert!(!detached.holds_branch, "a host batch holds no branch");

        let (orch, base, _) = durable_env().await;
        insert(&orch.db.local, &ten_minute_wait(base.clone()))
            .await
            .unwrap();
        let continuation = Record {
            condition: Condition::McpContinuation { state: mcp_state() },
            deadline: None,
            ..sibling_record(&base)
        };
        insert(&orch.db.local, &continuation).await.unwrap();
        register_warm(&orch);
        seed_direct(&orch, "steer").await;
        let outcome = nudge_job_for_urgency(&orch, "job-1", DeliveryUrgency::Steer).unwrap();
        assert!(
            matches!(
                &outcome,
                NudgeOutcome::Held(Hold::Wait {
                    supersedable: false,
                    ..
                })
            ),
            "{outcome:?}"
        );
        assert_eq!(active_wait_count(&orch).await, 2, "nothing was ended");
    }
    async fn eventually_resolved_turns(orch: &Orchestrator, expected: usize) {
        for _ in 0..200 {
            if wait_resolved_turns(orch).await.len() == expected
                && active_wait_count(orch).await == 0
            {
                return;
            }
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
        panic!(
            "expected {expected} resumed turn(s), found {:?}",
            wait_resolved_turns(orch).await
        );
    }
    #[tokio::test]
    async fn mcp_task_working_input_and_terminal_outcomes_are_driven_without_an_executor() {
        let (orch, mut record, _) = durable_env().await;
        let gateway = Arc::new(FakeMcpGateway::default());
        gateway.task_outcomes.lock().unwrap().extend([
            Ok(McpTaskOutcome::Working {
                poll_interval_ms: Some(1),
            }),
            Ok(McpTaskOutcome::InputRequired {
                input_requests: serde_json::json!([{"id":"choice"}]),
            }),
            Ok(McpTaskOutcome::Complete(McpToolCallResult::from_text(
                "task done",
            ))),
        ]);
        assert!(orch.set_mcp_gateway(gateway.clone()).is_ok());
        let mut state = mcp_state();
        mcp_continuation::set_task(
            &mut state,
            "task-1".into(),
            1,
            chrono::Utc::now().timestamp_millis() - 100,
            Some(30_000),
        );
        record.condition = Condition::McpContinuation { state };
        record.deadline = None;
        insert(&orch.db.local, &record).await.unwrap();

        let driver = cairn_common::task::spawn(drive_mcp_until_terminal(
            orch.clone(),
            orch.db.local.clone(),
            record,
        ));
        answer_latest_prompt(&orch, serde_json::json!({"choice":"a"})).await;
        let result = driver.await.unwrap();
        assert!(result.contains("task done"), "{result}");
        assert_eq!(gateway.updates.lock().unwrap()[0].0, "task-1");
    }
}
