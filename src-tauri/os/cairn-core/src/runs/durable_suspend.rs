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
use crate::fleet::TestsFleetInternal as _;
use crate::models::{TurnState, TurnYieldReason};
use crate::orchestrator::Orchestrator;
use crate::runs::batches::types::TerminalWaitEvent;
use cairn_core_base::storage::{DbError, DbResult, LocalDb, RowExt};
use cairn_db::turso::params;
use std::{collections::HashSet, sync::Arc, time::Duration};

const COLLISION_POLL_INITIAL: Duration = Duration::from_millis(50);
const COLLISION_POLL_MAX: Duration = Duration::from_secs(2);

#[cfg(not(any(test, feature = "test-utils")))]
const RESOLVE_RETRY_INITIAL: Duration = Duration::from_secs(1);
#[cfg(any(test, feature = "test-utils"))]
const RESOLVE_RETRY_INITIAL: Duration = Duration::from_millis(5);
#[cfg(not(any(test, feature = "test-utils")))]
const RESOLVE_RETRY_MAX: Duration = Duration::from_secs(30);
#[cfg(any(test, feature = "test-utils"))]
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

#[doc(hidden)]
pub const TRANSFERRED_OUTCOME: &str = r#"{"outcome":"transferred_to_inner_wait"}"#;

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

    #[doc(hidden)]
    pub fn kind(&self) -> &'static str {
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

#[doc(hidden)]
pub const INSERT_WAIT_SQL: &str = "INSERT INTO agent_waits(id,job_id,run_id,session_id,predecessor_turn_id,tool_use_id,condition_json,deadline_ms,kind,due_at_ms,next_poll_at_ms,pending_prompt_id,state,created_at,hold) VALUES(?1,?2,?3,?4,?5,?6,?7,?8,?9,?10,?11,?12,'pending',?13,?14)";

#[doc(hidden)]
pub const STORE_CONDITION_SQL: &str = "UPDATE agent_waits SET condition_json=?2,deadline_ms=?3,kind=?4,due_at_ms=?5,next_poll_at_ms=?6,pending_prompt_id=?7 WHERE id=?1 AND state IN ('pending','resolving')";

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

#[doc(hidden)]
pub const ABANDONED_OUTCOME: &str = "abandoned";

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[doc(hidden)]
pub enum AbandonCause {
    Superseded,
    OperatorCompact,
}

impl AbandonCause {
    #[doc(hidden)]
    pub const ALL: [AbandonCause; 2] = [AbandonCause::Superseded, AbandonCause::OperatorCompact];

    #[doc(hidden)]
    pub fn of(resolution: Option<&str>) -> Self {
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

#[doc(hidden)]
pub fn abandoned_result(cause: AbandonCause) -> String {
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

#[doc(hidden)]
pub const SUSPENSION_UNAVAILABLE: &str =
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
#[doc(hidden)]
pub enum Establish {
    Park,
    Hold,
    SetAside,
}

#[doc(hidden)]
pub const SET_ASIDE_HOLD: &str = "set_aside";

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

#[doc(hidden)]
pub async fn insert_as(db: &LocalDb, r: &Record, establish: Establish) -> Result<bool, String> {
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

#[doc(hidden)]
pub struct SuspendedCall {
    id: String,
    run_id: String,
    session_id: String,
    turn_id: String,
    tool_use_id: String,
    condition: Option<Condition>,
}

impl SuspendedCall {
    #[doc(hidden)]
    pub fn of(r: &Record) -> Self {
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

#[doc(hidden)]
pub async fn abandon(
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

#[doc(hidden)]
pub async fn finish_abandonment(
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

#[doc(hidden)]
pub const SUPERSEDED_WHILE_RUNNING: &str = "its wait was abandoned while the batch ran";

#[doc(hidden)]
pub const COMPACTED_WHILE_RUNNING: &str =
    "its session was compacted while the batch ran and its cancellation is not yet confirmed";

#[doc(hidden)]
pub async fn mark_abandoned(db: &LocalDb, id: &str, cause: AbandonCause) -> Result<bool, String> {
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

#[doc(hidden)]
pub async fn deliver_abandonment(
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

#[doc(hidden)]
pub async fn overtaken(db: &LocalDb, id: &str) -> bool {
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

#[doc(hidden)]
pub fn is_abandonment(resolution: Option<&str>) -> bool {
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

#[doc(hidden)]
pub async fn cancel_abandoned(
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

#[doc(hidden)]
pub const STOPPED_WHILE_RUNNING: &str = "its run was stopped while the batch ran";

#[doc(hidden)]
pub async fn cancel_run_waits_for_stop(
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
                    #[cfg(any(test, feature = "test-utils"))]
                    testing::before_owned_continuation(&r.id).await;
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

#[doc(hidden)]
pub async fn divert_to_job(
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

#[doc(hidden)]
pub async fn deliver_stranded_resolutions(orch: &Orchestrator, db: &LocalDb) -> usize {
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

#[cfg(any(test, feature = "test-utils"))]
#[doc(hidden)]
pub async fn resume_prompt_for_turn(db: &LocalDb, r: &Record, driver_result: &str) -> String {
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

#[doc(hidden)]
pub fn compose_resume_prompt(calls: &[ParkedCall], driver_result: &str) -> String {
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

#[doc(hidden)]
pub async fn stored_is_error(db: &LocalDb, id: &str) -> Result<bool, String> {
    db.query_one(
        "SELECT resolution_is_error FROM agent_waits WHERE id=?1",
        params![id.to_string()],
        |row| row.i64(0),
    )
    .await
    .map(|flag| flag != 0)
    .map_err(|e| e.to_string())
}

#[doc(hidden)]
pub async fn load_resolution(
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

#[doc(hidden)]
pub async fn claim_continuation(db: &LocalDb, id: &str, successor: &str) -> Result<bool, String> {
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

#[doc(hidden)]
pub async fn claim_result_delivery(db: &LocalDb, id: &str) -> Result<bool, String> {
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

#[doc(hidden)]
pub async fn reclaim_interrupted_delivery(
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

#[doc(hidden)]
pub async fn append_claimed_result<'a>(
    orch: &Orchestrator,
    db: &LocalDb,
    r: &Record,
    answer: impl Into<Answer<'a>>,
) -> Result<(), String> {
    let answer = answer.into();
    #[cfg(any(test, feature = "test-utils"))]
    if let Some(error) = testing::fail_result_append(&r.id) {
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

#[doc(hidden)]
pub async fn store_result_once<'a>(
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

#[doc(hidden)]
pub struct ResolverGuard {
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

#[doc(hidden)]
pub fn claim_resolver(orch: &Orchestrator, id: &str) -> Option<ResolverGuard> {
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

#[doc(hidden)]
pub async fn resolve_with_hand_back(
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

#[doc(hidden)]
pub async fn redrive_resolving(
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

#[doc(hidden)]
pub const STUCK_AFTER: Duration = Duration::from_secs(120);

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
#[doc(hidden)]
pub struct SweepOutcome {
    #[doc(hidden)]
    pub redriven: usize,
    #[doc(hidden)]
    pub settled: usize,
}

#[doc(hidden)]
pub async fn sweep_stuck_resolutions(orch: &Orchestrator) -> SweepOutcome {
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

#[doc(hidden)]
pub const STALE_RESOLVING_SQL: &str = "SELECT id,job_id,run_id,session_id,predecessor_turn_id,tool_use_id,condition_json,deadline_ms,created_at,resolution_json FROM agent_waits WHERE state='resolving' AND COALESCE(resolving_at,created_at)<=?1";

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

#[doc(hidden)]
pub const ORPHANED_PENDING_SQL: &str = "SELECT id,job_id,run_id,session_id,predecessor_turn_id,tool_use_id,condition_json,deadline_ms,created_at FROM agent_waits WHERE state = 'pending' AND kind IN ('duration', 'terminal', 'checks', 'check_requests', 'batch') AND created_at<=?1";

#[doc(hidden)]
pub async fn sweep_orphaned_waits(orch: &Orchestrator) -> usize {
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

    type OwnedContinuationBarrier = (
        tokio::sync::oneshot::Sender<()>,
        tokio::sync::oneshot::Receiver<()>,
    );
    static OWNED_CONTINUATION_BARRIERS: std::sync::LazyLock<
        std::sync::Mutex<std::collections::HashMap<String, OwnedContinuationBarrier>>,
    > = std::sync::LazyLock::new(|| std::sync::Mutex::new(std::collections::HashMap::new()));
    static RESULT_APPEND_FAULTS: std::sync::LazyLock<
        std::sync::Mutex<std::collections::HashMap<String, usize>>,
    > = std::sync::LazyLock::new(|| std::sync::Mutex::new(std::collections::HashMap::new()));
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
    #[doc(hidden)]
    pub fn arm_result_append_failures(wait_id: &str, count: usize) {
        RESULT_APPEND_FAULTS
            .lock()
            .unwrap()
            .insert(wait_id.to_string(), count);
    }
    #[doc(hidden)]
    pub fn remaining_result_append_failures(wait_id: &str) -> usize {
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
    #[doc(hidden)]
    pub fn hold_owned_continuation(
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
    #[doc(hidden)]
    pub async fn turn_state_of(orch: &Orchestrator, id: &str) -> String {
        let id = id.to_string();
        orch.db
            .local
            .query_one("SELECT state FROM turns WHERE id=?1", (id,), |r| r.text(0))
            .await
            .unwrap()
    }
    #[doc(hidden)]
    pub async fn active_wait_count(orch: &Orchestrator) -> i64 {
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
    use super::{testing::*, *};

    mod adoption {
        use super::*;
        use crate::fleet::{DispatchFleetExt as _, TestingFleetExt as _};
        use crate::runs::batches::{adopted, PersistedSettlement};
        use cairn_common::executor_protocol::{ExecutorMessage, ReauthorizedTransfer};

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
    }

    const ELAPSED: &str = r#"{"outcome":"elapsed","elapsedMs":1,"deadlineMs":1}"#;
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
}
