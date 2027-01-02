use serde::{Deserialize, Serialize};
use std::collections::{HashMap, VecDeque};
use std::sync::{Arc, LazyLock, Mutex, Weak};

use crate::execution::check_placement::CheckPlacementOverride;
use crate::orchestrator::Orchestrator;
use cairn_common::executor_protocol::{CheckSelectorSource, ExecutorSelector};
use cairn_core_base::storage::{LocalDb, RowExt};
use cairn_platform::stack::off_frame;

use super::{ManualCheckError, ManualCheckProgressUpdate, ManualCheckRevision};
use cairn_fleet::check_declaration::RequestedSelection;

#[doc(hidden)]
pub mod answered;
pub(crate) mod compile_hold;
#[doc(hidden)]
pub mod delivery;
#[doc(hidden)]
pub mod planned;
#[doc(hidden)]
pub mod reseat;
pub mod seat;
mod supersession;
mod withdrawal;
pub use answered::reuse_note;
pub(crate) use answered::{note_at_resolution, observation_recorded, NOT_PLACED_BOUND_MS};
pub(crate) use delivery::Unplaced;
pub(crate) use delivery::REQUESTED_CADENCE;
pub use delivery::{request_at, watch_request, AddressedRequest, RequestWatch};
pub(crate) use planned::{
    file_planned_check_request, finalize_planned_check_request, load_planned_fold, planned_filing,
    record_planned_fold, retire_settled_requests, supersede_planned_check_request, WriteLanePhase,
};

#[cfg(any(test, feature = "test-utils"))]
pub(crate) use withdrawal::pause_branch_race;
pub(crate) use withdrawal::{
    mark_superseded_at_dispatch, withdraw_superseded_own_head_requests, withdrawn_since_capture,
};
pub use withdrawal::{withdraw_requests_of_ended_tasks, withdraw_unplaced_own_requests};
#[cfg(any(test, feature = "test-utils"))]
#[doc(hidden)]
pub use withdrawal::{BranchRacePause, BRANCH_RACE_PAUSES};

pub enum CheckRequestInput {
    Requested(Box<CheckRequestSpec>),
    Planned {
        key: String,
        request: Box<cairn_checks::run::batch::PlannedCheckRequest>,
        phase: WriteLanePhase,
    },
}
impl From<CheckRequestSpec> for CheckRequestInput {
    fn from(spec: CheckRequestSpec) -> Self {
        Self::Requested(Box::new(spec))
    }
}

pub(crate) const OPEN_STATES: &str = "('accepted','queued','granted','running')";
const WITHDRAWAL_ELIGIBLE: &str = "cadence='requested' AND state IN ('accepted','queued','running')
    AND executor IS NULL
    AND cancel_requested_by IS NULL AND open_key IS NOT NULL
    AND queued_replacement_reason IS NULL AND observation_id IS NULL";

const ROW_COLUMNS: &str = "id,project_id,suite,revision_spec,subject_job_id,selector_json,retry,consumer,
    requester_ref,requester_job_id,state,commit_sha,request_id,executor,diagnostic,held_by,held_at_ms,
    held_count,pinned_executor,waiting_to_learn,observation_id,
    (SELECT p.payload_json FROM check_request_payloads p
      WHERE p.request_id=check_requests.id AND p.slot='outcome'),
    evidence,cancel_requested_by,
    accepted_at_ms,queued_at_ms,state_since_ms,updated_ms,publication_id,cadence,number,selection,filing_sha,queued_replacement_reason,seat,seat_reason,kept_for_heads,compile_hold_json";

const SEAT_REASON_COLUMN: usize = 35;
const KEPT_FOR_HEADS_COLUMN: usize = SEAT_REASON_COLUMN + 1;
const COMPILE_HOLD_COLUMN: usize = KEPT_FOR_HEADS_COLUMN + 1;
const ROW_COLUMN_COUNT: usize = COMPILE_HOLD_COLUMN + 1;

pub(crate) fn this_runner() -> String {
    std::env::var("CAIRN_RUNNER_ID").unwrap_or_else(|_| "local-runner".into())
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CheckRequestRow {
    pub id: String,
    pub project_id: String,
    pub suite: String,
    pub revision_spec: Option<String>,
    pub subject_job_id: Option<String>,
    pub selector_json: Option<String>,
    pub retry: bool,
    pub consumer: String,
    pub requester_ref: String,
    pub requester_job_id: Option<String>,
    pub state: String,
    pub commit_sha: Option<String>,
    pub filing_sha: Option<String>,
    pub queued_replacement_reason: Option<String>,
    pub request_id: Option<String>,
    pub executor: Option<String>,
    pub diagnostic: Option<String>,
    pub held_by: Option<String>,
    pub held_at_ms: Option<i64>,
    pub held_count: i64,
    pub pinned_executor: Option<String>,
    pub waiting_to_learn: Option<String>,
    pub observation_id: Option<String>,
    pub outcome_json: Option<String>,
    pub evidence: Option<String>,
    pub cancel_requested_by: Option<String>,
    pub accepted_at_ms: i64,
    pub queued_at_ms: Option<i64>,
    pub state_since_ms: i64,
    pub updated_ms: i64,
    pub publication_id: Option<String>,
    pub cadence: Option<String>,
    pub number: u64,
    pub selection: RequestedSelection,
    pub seat: Option<String>,
    pub seat_reason: Option<String>,
    pub kept_for_heads: Vec<String>,
    pub compile_hold: Option<Box<cairn_checks::compile_hold::evaluator::CompileHoldReason>>,
}

impl CheckRequestRow {
    fn from_row(row: &cairn_db::turso::Row) -> cairn_core_base::storage::DbResult<Self> {
        Ok(Self {
            id: row.text(0)?,
            project_id: row.text(1)?,
            suite: row.text(2)?,
            revision_spec: row.opt_text(3)?,
            subject_job_id: row.opt_text(4)?,
            selector_json: row.opt_text(5)?,
            retry: row.i64(6)? != 0,
            consumer: row.text(7)?,
            requester_ref: row.text(8)?,
            requester_job_id: row.opt_text(9)?,
            state: row.text(10)?,
            commit_sha: row.opt_text(11)?,
            request_id: row.opt_text(12)?,
            executor: row.opt_text(13)?,
            diagnostic: row.opt_text(14)?,
            held_by: row.opt_text(15)?,
            held_at_ms: row.opt_i64(16)?,
            held_count: row.i64(17)?,
            pinned_executor: row.opt_text(18)?,
            waiting_to_learn: row.opt_text(19)?,
            observation_id: row.opt_text(20)?,
            outcome_json: row.opt_text(21)?,
            evidence: row.opt_text(22)?,
            cancel_requested_by: row.opt_text(23)?,
            accepted_at_ms: row.i64(24)?,
            queued_at_ms: row.opt_i64(25)?,
            state_since_ms: row.i64(26)?,
            updated_ms: row.i64(27)?,
            publication_id: row.opt_text(28)?,
            cadence: row.opt_text(29)?,
            number: u64::try_from(row.i64(30)?).unwrap_or_default(),
            selection: RequestedSelection::from_stored(row.opt_text(31)?.as_deref()),
            filing_sha: row.opt_text(32)?,
            queued_replacement_reason: row.opt_text(33)?,
            seat: row.opt_text(34)?,
            seat_reason: row.opt_text(SEAT_REASON_COLUMN)?,
            kept_for_heads: stored_heads(row.opt_text(KEPT_FOR_HEADS_COLUMN)?),
            compile_hold: row
                .opt_text(COMPILE_HOLD_COLUMN)?
                .and_then(|json| serde_json::from_str(&json).ok()),
        })
    }

    pub fn uri(&self, project_key: &str) -> String {
        request_uri(project_key, self.number)
    }

    pub fn is_open(&self) -> bool {
        is_open_state(&self.state)
    }

    pub(crate) fn unplaced_since_ms(&self) -> Option<i64> {
        matches!(self.state.as_str(), "accepted" | "queued").then_some(self.state_since_ms)
    }

    pub(crate) fn placement_reasons(&self) -> Vec<String> {
        if let Some(hold) = &self.compile_hold {
            return vec![hold.line()];
        }
        let account = self
            .held_by
            .as_deref()
            .or(self.diagnostic.as_deref())
            .unwrap_or_default();
        crate::execution::checks_status::placement_reason_clauses(account)
            .into_iter()
            .map(str::to_string)
            .chain(self.seat_clause())
            .collect()
    }

    pub fn seat_clause(&self) -> Option<String> {
        let reason = self.seat_reason.as_deref()?;
        match self.seat.as_deref()? {
            "ordinary" => Some(format!(
                "waits with branch review: fills a missing {} verdict on the handed-off head",
                self.suite
            )),
            "deferred" => Some(format!("deferred: {}", seat::SeatReason::explain(reason)?)),
            _ => None,
        }
    }

    #[doc(hidden)]
    pub fn placement(&self) -> Option<CheckPlacementOverride> {
        let stored: StoredPlacement = serde_json::from_str(self.selector_json.as_deref()?).ok()?;
        CheckPlacementOverride::new(stored.selector, stored.source).ok()
    }
}

#[derive(Serialize, Deserialize)]
struct StoredPlacement {
    selector: ExecutorSelector,
    source: CheckSelectorSource,
}

fn stored_placement(placement: &CheckPlacementOverride) -> String {
    serde_json::to_string(&StoredPlacement {
        selector: placement.selector().clone(),
        source: placement.source(),
    })
    .expect("a placement selector serializes")
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(
    rename_all = "camelCase",
    rename_all_fields = "camelCase",
    tag = "state"
)]
pub enum CheckRequestAnswer {
    Queued {
        diagnostic: String,
    },
    Running {
        diagnostic: String,
        #[serde(skip_serializing_if = "Option::is_none", default)]
        executor: Option<String>,
        #[serde(skip_serializing_if = "Option::is_none", default)]
        since_unix_ms: Option<u64>,
        #[serde(skip_serializing_if = "Option::is_none", default)]
        waiting_to_learn: Option<String>,
    },
    Parked {
        diagnostic: String,
        #[serde(skip_serializing_if = "Option::is_none", default)]
        executor: Option<String>,
        #[serde(skip_serializing_if = "Option::is_none", default)]
        since_unix_ms: Option<u64>,
        #[serde(skip_serializing_if = "Option::is_none", default)]
        held_by: Option<String>,
        #[serde(skip_serializing_if = "Option::is_none", default)]
        held_since_unix_ms: Option<u64>,
        #[serde(skip_serializing_if = "Option::is_none", default)]
        refusals: Option<u64>,
    },
    Complete {
        result: Box<cairn_checks::run::result::ManualConfiguredCheckResult>,
    },
    ConflictsWithBase {
        branch: String,
        head: String,
        base_branch: String,
        base_commit: String,
        paths: Vec<String>,
    },
    RegenerationPending {
        branch: String,
        head: String,
        base_branch: String,
        base_commit: String,
        paths: Vec<String>,
    },
    Failed {
        error: String,
    },
    Cancelled {
        reason: String,
    },
    Lost {
        evidence: String,
    },
}

impl CheckRequestAnswer {
    pub fn of_settled(row: &CheckRequestRow) -> Option<Self> {
        serde_json::from_str(row.outcome_json.as_deref()?).ok()
    }

    fn settled_state(&self) -> &'static str {
        match self {
            Self::Complete { .. } => "recorded",
            Self::Cancelled { .. } => "cancelled",
            Self::Lost { .. } => "lost",
            Self::Queued { .. } | Self::Running { .. } | Self::Parked { .. } => {
                unreachable!("a pending answer is never a settlement")
            }
            Self::ConflictsWithBase { .. }
            | Self::RegenerationPending { .. }
            | Self::Failed { .. } => "failed",
        }
    }

    fn evidence(&self) -> Option<String> {
        match self {
            Self::Failed { error } => Some(error.clone()),
            Self::Cancelled { reason } => Some(reason.clone()),
            Self::Lost { evidence } => Some(evidence.clone()),
            Self::ConflictsWithBase { branch, .. } => {
                Some(format!("{branch} conflicts with its base; no verdict"))
            }
            Self::RegenerationPending { branch, .. } => Some(format!(
                "{branch} conflicts with its base only in regenerable paths; no verdict owed"
            )),
            _ => None,
        }
    }
}

fn answer_from_error(error: ManualCheckError) -> CheckRequestAnswer {
    use crate::orchestrator::base_advance::preparation::PreparationRefusal;
    use crate::runs::branch::RevisionCaptureError;
    if let ManualCheckError::Capture(RevisionCaptureError::Preparation { refusal, .. }) = &error {
        if let PreparationRefusal::Conflict(conflict) = &**refusal {
            return CheckRequestAnswer::ConflictsWithBase {
                branch: conflict.branch.clone(),
                head: conflict.head.clone(),
                base_branch: conflict.base_branch.clone(),
                base_commit: conflict.base_commit.clone(),
                paths: conflict.paths.clone(),
            };
        }
        if let PreparationRefusal::RegenerationPending(conflict) = &**refusal {
            return CheckRequestAnswer::RegenerationPending {
                branch: conflict.branch.clone(),
                head: conflict.head.clone(),
                base_branch: conflict.base_branch.clone(),
                base_commit: conflict.base_commit.clone(),
                paths: conflict.paths.clone(),
            };
        }
    }
    CheckRequestAnswer::Failed {
        error: error.to_string(),
    }
}

#[derive(Debug, Clone)]
pub struct CheckRequestSpec {
    pub consumer: cairn_checks::run::batch::CheckConsumer,
    pub priority: cairn_common::wire_vocabulary::CellPriority,
    pub project_id: String,
    pub project_key: String,
    pub suite: String,
    pub revision: Option<String>,
    pub subject_job_id: String,
    pub placement: Option<CheckPlacementOverride>,
    pub retry: bool,
    pub requester_ref: String,
    pub requester_job_id: Option<String>,
    pub cadence: Option<&'static str>,
    pub selection: RequestedSelection,
    pub paced_origin: bool,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FiledRequest {
    pub id: String,
    pub uri: String,
    pub suite: String,
    pub joined: bool,
    pub carry: Option<String>,
    pub replacements: Vec<ReplacedRequest>,
}

#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize)]
#[serde(rename_all = "camelCase")]
pub struct ReplacedRequest {
    pub number: u64,
    pub uri: String,
    pub filing_sha: String,
}

pub fn request_uri(project_key: &str, number: u64) -> String {
    cairn_uri::build_project_check_request_uri(project_key, number)
}

pub fn wait_line(uri: &str) -> String {
    format!("run({{commands:[{{waitFor:{{kind:\"checks\",ref:\"{uri}\",on:\"verdict\"}}}}]}})")
}

#[doc(hidden)]
pub fn now_ms() -> i64 {
    chrono::Utc::now().timestamp_millis()
}

pub async fn request_db(orch: &Orchestrator, project_id: &str) -> Result<Arc<LocalDb>, String> {
    cairn_core_base::routing::owning_db_for_project(&orch.db, project_id)
        .await
        .map_err(|error| error.to_string())
}

fn is_open_state(state: &str) -> bool {
    matches!(state, "accepted" | "queued" | "granted" | "running")
}

pub async fn rows_by_ids(
    conn: &cairn_core_base::storage::TrackedConnection,
    ids: Vec<String>,
) -> cairn_core_base::storage::DbResult<Vec<CheckRequestRow>> {
    if ids.is_empty() {
        return Ok(Vec::new());
    }
    let binds = vec!["?"; ids.len()].join(", ");
    let sql = format!("SELECT {ROW_COLUMNS} FROM check_requests WHERE id IN ({binds})");
    let mut rows = conn.query(&sql, ids).await?;
    let mut result = Vec::new();
    while let Some(row) = rows.next().await? {
        result.push(CheckRequestRow::from_row(&row)?);
    }
    Ok(result)
}

pub async fn load_request(
    db: &LocalDb,
    project_id: &str,
    id: &str,
) -> Result<Option<CheckRequestRow>, String> {
    db.query_opt(
        format!("SELECT {ROW_COLUMNS} FROM check_requests WHERE project_id=?1 AND id=?2"),
        (project_id.to_string(), id.to_string()),
        CheckRequestRow::from_row,
    )
    .await
    .map_err(|error| format!("read check request {id}: {error}"))
}

pub async fn load_request_by_segment(
    db: &LocalDb,
    project_id: &str,
    segment: &str,
) -> Result<Option<(CheckRequestRow, bool)>, String> {
    use cairn_db::storage::address_numbers::{resolve, Numbered};
    let Some(resolved) = resolve(db, Numbered::CheckRequest, Some(project_id), segment).await?
    else {
        return Ok(None);
    };
    Ok(load_request(db, project_id, &resolved.id)
        .await?
        .map(|row| (row, resolved.legacy)))
}

pub(crate) async fn open_request_for_fleet_request(
    db: &LocalDb,
    fleet_request: &str,
) -> Result<Option<CheckRequestRow>, String> {
    db.query_opt(
        format!(
            "SELECT {ROW_COLUMNS} FROM check_requests WHERE request_id=?1 AND state IN {OPEN_STATES} LIMIT 1"
        ),
        (fleet_request.to_string(),),
        CheckRequestRow::from_row,
    )
    .await
    .map_err(|error| error.to_string())
}

#[doc(hidden)]
pub async fn load_request_by_id(db: &LocalDb, id: &str) -> Result<Option<CheckRequestRow>, String> {
    db.query_opt(
        format!("SELECT {ROW_COLUMNS} FROM check_requests WHERE id=?1"),
        (id.to_string(),),
        CheckRequestRow::from_row,
    )
    .await
    .map_err(|error| format!("read check request {id}: {error}"))
}

pub async fn requests_of_requester(
    orch: &Orchestrator,
    requester_job_id: &str,
    settled_limit: usize,
) -> Result<Vec<CheckRequestRow>, String> {
    let mut rows = Vec::new();
    for db in orch.db.all_dbs().await {
        rows.extend(requests_of_requester_in(&db, requester_job_id, settled_limit).await?);
    }
    Ok(rows)
}

pub async fn open_requests_of_requester(
    orch: &Orchestrator,
    requester_job_id: &str,
) -> Result<Vec<CheckRequestRow>, String> {
    let mut rows = Vec::new();
    for db in orch.db.all_dbs().await {
        rows.extend(open_requests_of_requester_in(&db, requester_job_id).await?);
    }
    Ok(rows)
}

pub async fn requests_of_requester_open_since(
    orch: &Orchestrator,
    requester_job_id: &str,
    since_ms: i64,
    limit: usize,
) -> Result<Vec<CheckRequestRow>, String> {
    let mut rows = Vec::new();
    for db in orch.db.all_dbs().await {
        rows.extend(
            db.query_all(
                format!(
                    "SELECT {ROW_COLUMNS} FROM check_requests
                      WHERE requester_job_id=?1 AND accepted_at_ms<=?2
                        AND (state IN {OPEN_STATES} OR state_since_ms>=?2)
                      ORDER BY accepted_at_ms LIMIT ?3"
                ),
                (requester_job_id.to_string(), since_ms, limit as i64),
                CheckRequestRow::from_row,
            )
            .await
            .map_err(|error| error.to_string())?,
        );
    }
    rows.truncate(limit);
    Ok(rows)
}

async fn open_requests_of_requester_in(
    db: &LocalDb,
    requester_job_id: &str,
) -> Result<Vec<CheckRequestRow>, String> {
    db.query_all(
        format!(
            "SELECT {ROW_COLUMNS} FROM check_requests
              WHERE requester_job_id=?1 AND state IN {OPEN_STATES}
              ORDER BY accepted_at_ms"
        ),
        (requester_job_id.to_string(),),
        CheckRequestRow::from_row,
    )
    .await
    .map_err(|error| error.to_string())
}

async fn requests_of_requester_in(
    db: &LocalDb,
    requester_job_id: &str,
    settled_limit: usize,
) -> Result<Vec<CheckRequestRow>, String> {
    let mut rows = open_requests_of_requester_in(db, requester_job_id).await?;
    rows.extend(
        db.query_all(
            format!(
                "SELECT {ROW_COLUMNS} FROM check_requests
                  WHERE requester_job_id=?1 AND state NOT IN {OPEN_STATES}
                  ORDER BY updated_ms DESC LIMIT ?2"
            ),
            (requester_job_id.to_string(), settled_limit as i64),
            CheckRequestRow::from_row,
        )
        .await
        .map_err(|error| error.to_string())?,
    );
    Ok(rows)
}

#[doc(hidden)]
pub async fn requests_of_cadence(
    db: &LocalDb,
    requester_job_id: &str,
    cadence: &str,
    limit: usize,
) -> Result<Vec<CheckRequestRow>, String> {
    db.query_all(
        format!(
            "SELECT {ROW_COLUMNS} FROM check_requests
              WHERE requester_job_id=?1 AND cadence=?2
              ORDER BY accepted_at_ms DESC, updated_ms DESC LIMIT ?3"
        ),
        (
            requester_job_id.to_string(),
            cadence.to_string(),
            limit as i64,
        ),
        CheckRequestRow::from_row,
    )
    .await
    .map_err(|error| format!("read the {cadence} requests of job {requester_job_id}: {error}"))
}

fn stored_heads(json: Option<String>) -> Vec<String> {
    json.and_then(|json| serde_json::from_str(&json).ok())
        .unwrap_or_default()
}

#[doc(hidden)]
pub async fn keep_for_head(db: &LocalDb, id: &str, head: &str) -> Result<bool, String> {
    let (request, kept_for) = (id.to_string(), head.to_string());
    db.write(move |conn| {
        let (request, kept_for) = (request.clone(), kept_for.clone());
        Box::pin(async move {
            let stored = {
                let mut rows = conn
                    .query(
                        format!(
                            "SELECT kept_for_heads FROM check_requests
                              WHERE id=?1 AND state IN {OPEN_STATES}
                                AND cancel_requested_by IS NULL"
                        ),
                        (request.as_str(),),
                    )
                    .await?;
                match rows.next().await? {
                    Some(row) => row.opt_text(0)?,
                    None => return Ok(false),
                }
            };
            let mut heads = stored_heads(stored);
            if !heads.contains(&kept_for) {
                heads.push(kept_for);
                let heads = serde_json::to_string(&heads).expect("a list of heads serializes");
                cairn_db::storage::check_request_writes::check_request_change_conn(
                    conn,
                    "UPDATE check_requests SET kept_for_heads=?2 WHERE id=?1",
                    cairn_db::turso::params![request.as_str(), heads],
                )
                .await?;
            }
            Ok(true)
        })
    })
    .await
    .map_err(|error| format!("keep check request {id} for {head}: {error}"))
}

pub(crate) async fn job_has_open_handoff_lanes(db: &LocalDb, job_id: &str) -> Result<bool, String> {
    db.query_opt_i64(
        format!(
            "SELECT 1 FROM check_requests
              WHERE requester_job_id=?1 AND cadence IN ('handoff','batch','carried')
                AND state IN {OPEN_STATES} AND cancel_requested_by IS NULL LIMIT 1"
        ),
        (job_id.to_string(),),
    )
    .await
    .map(|open| open.is_some())
    .map_err(|error| format!("read the open handoff lanes of job {job_id}: {error}"))
}

pub(crate) async fn newest_request_at(
    db: &LocalDb,
    project_id: &str,
    suite: &str,
    head: &str,
) -> Result<Option<CheckRequestRow>, String> {
    db.query_opt(
        format!(
            "SELECT {ROW_COLUMNS} FROM check_requests INDEXED BY idx_check_requests_commit_suite
              WHERE commit_sha=?1 AND suite=?2 AND project_id=?3
                AND cadence IS NOT '{PIN_BUMP_CADENCE}'
              ORDER BY accepted_at_ms DESC LIMIT 1"
        ),
        (head.to_string(), suite.to_string(), project_id.to_string()),
        CheckRequestRow::from_row,
    )
    .await
    .map_err(|error| format!("read the newest {suite} request at {head}: {error}"))
}

pub(crate) async fn open_requests_answering(
    db: &LocalDb,
    project_id: &str,
    job_id: &str,
    head: &str,
) -> Result<Vec<CheckRequestRow>, String> {
    // WHY: A handoff at a newer head cancels the job's older lanes whose inputs changed, so one
    // still open and uncancelled was kept to answer that head too.
    db.query_all(
        format!(
            "SELECT {ROW_COLUMNS} FROM check_requests
              WHERE project_id=?1 AND state IN {OPEN_STATES}
                AND (commit_sha=?2 OR (requester_job_id=?3 AND cadence IN ('{}','{}')
                                       AND cancel_requested_by IS NULL))",
            super::handoff::HANDOFF,
            super::handoff::BATCH
        ),
        (project_id.to_string(), head.to_string(), job_id.to_string()),
        CheckRequestRow::from_row,
    )
    .await
    .map_err(|error| format!("read the open check requests at {head}: {error}"))
}

#[doc(hidden)]
pub async fn open_cadence_requests_of_issue(
    db: &LocalDb,
    issue_id: &str,
) -> Result<Vec<CheckRequestRow>, String> {
    db.query_all(
        format!(
            "SELECT {ROW_COLUMNS} FROM check_requests
              WHERE state IN {OPEN_STATES} AND cadence IN ('handoff','batch','carried')
                AND requester_job_id IN (SELECT id FROM jobs WHERE issue_id=?1)"
        ),
        (issue_id.to_string(),),
        CheckRequestRow::from_row,
    )
    .await
    .map_err(|error| format!("read the open requests of issue {issue_id}: {error}"))
}

pub async fn requests_pinned_to(
    orch: &Orchestrator,
    executor_name: &str,
) -> Result<Vec<(Arc<LocalDb>, CheckRequestRow)>, String> {
    let mut pinned = Vec::new();
    for db in orch.db.all_dbs().await {
        let rows = db
            .query_all(
                format!(
                    "SELECT {ROW_COLUMNS} FROM check_requests
                      WHERE pinned_executor=?1 AND state IN ('accepted','queued')
                        AND COALESCE(driven_by,?2)=?2
                      ORDER BY accepted_at_ms"
                ),
                (executor_name.to_string(), this_runner()),
                CheckRequestRow::from_row,
            )
            .await
            .map_err(|error| error.to_string())?;
        pinned.extend(rows.into_iter().map(|row| (db.clone(), row)));
    }
    pinned.sort_by_key(|(_, row)| row.accepted_at_ms);
    Ok(pinned)
}

#[doc(hidden)]
pub const PIN_BUMP_CADENCE: &str = "pin-bump";

pub async fn pin_bump_requests_at(
    db: &LocalDb,
    job_id: &str,
    head: &str,
) -> Result<Vec<CheckRequestRow>, String> {
    db.query_all(
        format!(
            "SELECT {ROW_COLUMNS} FROM check_requests
                 WHERE requester_job_id=?1 AND cadence=?2 AND commit_sha=?3
                 ORDER BY number DESC"
        ),
        (
            job_id.to_string(),
            PIN_BUMP_CADENCE.to_string(),
            head.to_string(),
        ),
        CheckRequestRow::from_row,
    )
    .await
    .map_err(|error| format!("read pinBump requests: {error}"))
}

pub(crate) async fn cancel_pin_bump_requests(
    orch: &Orchestrator,
    db: &LocalDb,
    job_id: &str,
    head: &str,
    stale: bool,
    reason: &str,
) {
    let relation = if stale { "<>" } else { "=" };
    let rows = db
        .query_all(
            format!(
                "SELECT {ROW_COLUMNS} FROM check_requests
                 WHERE requester_job_id=?1 AND cadence=?2 AND commit_sha {relation} ?3
                   AND state IN {OPEN_STATES}"
            ),
            (
                job_id.to_string(),
                PIN_BUMP_CADENCE.to_string(),
                head.to_string(),
            ),
            CheckRequestRow::from_row,
        )
        .await;
    match rows {
        Ok(rows) => {
            let cause = if stale {
                CancelCause::Superseded
            } else {
                CancelCause::Unrecorded
            };
            for row in rows {
                if let Err(error) =
                    cancel_check_request(orch, db, &row, reason, cause.clone()).await
                {
                    log::warn!("could not cancel pinBump request {}: {error}", row.id);
                }
            }
        }
        Err(error) => log::warn!("could not read open pinBump requests of {job_id}: {error}"),
    }
}

pub(crate) async fn file_pin_bump_request(
    orch: &Orchestrator,
    db: &Arc<LocalDb>,
    spec: CheckRequestSpec,
    capture: crate::runs::branch::CapturedRevision,
) -> Result<(), String> {
    let coordinate = Coordinate::Commit(capture.commit_id.clone());
    let accepted = accept(db, &spec, &spec.suite, &coordinate).await?;
    orch.node_check_status_cache
        .invalidate(&spec.subject_job_id, "pinBump request accepted");
    if !accepted.joined {
        spawn_driver(
            orch,
            db.clone(),
            accepted.id,
            Some(ManualCheckRevision::Captured(Box::new(capture))),
            false,
        );
    }
    Ok(())
}

pub async fn file_check_request(
    orch: &Orchestrator,
    input: impl Into<CheckRequestInput>,
) -> Result<FiledRequest, String> {
    let spec = match input.into() {
        CheckRequestInput::Requested(spec) => *spec,
        CheckRequestInput::Planned {
            key,
            request,
            phase,
        } => {
            return off_frame(|| planned::file(orch, key, *request, phase)).await;
        }
    };
    off_frame(|| file_requested_with_caller(orch, spec, None)).await
}

pub async fn file_authenticated_check_request(
    orch: &Orchestrator,
    spec: CheckRequestSpec,
    request: &crate::callback::types::McpCallbackRequest,
) -> Result<FiledRequest, String> {
    let caller = crate::runs::branch::RequestedCacheCaller::authenticate(orch, request).await?;
    off_frame(|| file_requested_with_caller(orch, spec, Some(Box::new(caller)))).await
}

#[derive(serde::Serialize, serde::Deserialize)]
pub(super) struct RequestCacheProvenance {
    pub(super) caller: crate::runs::branch::RequestedCacheCaller,
    pub(super) filing_capture: Option<cairn_checks::contract::CheckCapture>,
}

async fn file_requested_with_caller(
    orch: &Orchestrator,
    spec: CheckRequestSpec,
    caller: Option<Box<crate::runs::branch::RequestedCacheCaller>>,
) -> Result<FiledRequest, String> {
    let suite = spec.suite.trim().to_string();
    if suite.is_empty() {
        return Err("configured suite name must not be empty".into());
    }
    if supersession::eligible(&spec) {
        // WHY: Finish acceptance and fleet arbitration even if the filing transport drops its caller.
        let orch = orch.clone();
        return cairn_common::task::to_completion(off_frame(move || async move {
            let _guard = supersession::filing_guard(&spec).await;
            off_frame(|| file_requested(&orch, spec, suite, caller)).await
        }))
        .await;
    }
    off_frame(|| file_requested(orch, spec, suite, caller)).await
}

async fn file_requested(
    orch: &Orchestrator,
    spec: CheckRequestSpec,
    suite: String,
    caller: Option<Box<crate::runs::branch::RequestedCacheCaller>>,
) -> Result<FiledRequest, String> {
    let (revision, coordinate) =
        off_frame(|| accepted_revision(orch, &spec.subject_job_id, spec.revision.as_deref()))
            .await?;
    let db = request_db(orch, &spec.project_id).await?;
    off_frame(|| validate_filing_placement(orch, &db, &spec, &suite, &revision)).await?;
    let carry = off_frame(|| pending_carry(orch, &spec.subject_job_id, &revision)).await;
    if supersession::eligible(&spec) && matches!(&coordinate, Coordinate::FiledAt(_)) {
        let (_, current) =
            off_frame(|| accepted_revision(orch, &spec.subject_job_id, None)).await?;
        if current != coordinate {
            return Err(
                "Nothing was filed: the branch head moved during validation; file the check again."
                    .into(),
            );
        }
    }
    let filed_at_own_head = match (&spec.revision, &coordinate) {
        (Some(_), Coordinate::Commit(commit))
            if spec.requester_job_id.as_deref() == Some(spec.subject_job_id.as_str()) =>
        {
            crate::execution::cache::resolve_job_logical_head(orch, &spec.subject_job_id)
                .await
                .is_ok_and(|head| head == *commit)
        }
        _ => false,
    };
    let accepted = off_frame(|| async {
        let provenance = caller.map(|caller| RequestCacheProvenance {
            caller: *caller,
            filing_capture: match &revision {
                ManualCheckRevision::Captured(captured) => {
                    Some(crate::execution::checks::manual::capture_of(captured))
                }
                _ => None,
            },
        });
        accept_row(
            &db,
            &spec,
            &suite,
            &coordinate,
            None,
            None,
            filed_at_own_head,
            provenance.as_ref(),
        )
        .await
    })
    .await?;
    let uri = request_uri(&spec.project_key, accepted.number);
    let replacements = if supersession::eligible(&spec)
        && matches!(&coordinate, Coordinate::FiledAt(_))
    {
        off_frame(|| supersession::reconcile(orch, &db, &spec.project_key, &accepted, &uri)).await
    } else {
        Vec::new()
    };
    delivery::arm_requester_wake(orch, spec.cadence, spec.requester_job_id.as_deref(), &uri).await;
    if filed_at_own_head {
        off_frame(|| withdrawn_since_capture(orch, &db, &spec.subject_job_id, &accepted.id))
            .await?;
    }
    if !accepted.joined {
        spawn_driver(
            orch,
            db,
            accepted.id.clone(),
            Some(revision),
            spec.cadence == Some("write"),
        );
    }
    Ok(FiledRequest {
        uri,
        id: accepted.id,
        suite,
        joined: accepted.joined,
        carry,
        replacements,
    })
}

async fn validate_filing_placement(
    orch: &Orchestrator,
    db: &LocalDb,
    spec: &CheckRequestSpec,
    suite: &str,
    revision: &ManualCheckRevision,
) -> Result<(), String> {
    use cairn_checks::contract::RevisionAuthority;
    if let Some(refusal) = spec.placement.as_ref().and_then(|pin| {
        crate::execution::check_placement::unknown_request_pin(pin, |name| {
            orch.fleet.unknown_executor_name_diagnostic(name)
        })
    }) {
        return Err(format!("Nothing was filed: {refusal}"));
    }
    if let Some(name) =
        suite.strip_prefix(cairn_config::project_settings::CONTRIBUTION_CHECK_PREFIX)
    {
        if !matches!(revision, ManualCheckRevision::Captured(_)) {
            return Err("contribution checks require an exact commit SHA".into());
        }
        let (command, _) = orch
            .upstream()
            .requested_check(orch, db, &spec.project_id, name, None)
            .await?;
        if let Some(pin) = spec.placement.as_ref() {
            let check = serde_json::from_value::<super::CheckCommand>(serde_json::json!({
                "command": command,
            }))
            .map_err(|error| error.to_string())?;
            crate::execution::check_placement::validate_requested_placement(
                &HashMap::from([(suite.to_string(), check)]),
                suite,
                pin,
                |name| orch.fleet.executor_platform_named(name),
            )?;
        }
        return Ok(());
    }
    let Some(pin) = spec
        .placement
        .as_ref()
        .filter(|pin| pin.source() == CheckSelectorSource::Explicit)
    else {
        return Ok(());
    };
    let (repository, commit) = match revision {
        ManualCheckRevision::Captured(captured) => (
            captured.revision.project_path.clone(),
            captured.commit_id.clone(),
        ),
        ManualCheckRevision::Managed(typed) => {
            let RevisionAuthority::Managed { branch, .. } = &typed.authority else {
                return Err("expected a managed branch for check placement".into());
            };
            let store = crate::runs::branch::run_revision_store(orch, &typed.project_path);
            let commit = cairn_vcs::resolve_coordinate(&store, branch)
                .await
                .map_err(|error| error.to_string())?;
            (typed.project_path.clone(), commit)
        }
        ManualCheckRevision::OwnHead | ManualCheckRevision::OwnHeadLiteral => {
            let row = super::manual::load_manual_job_row(db, &spec.subject_job_id).await?;
            let commit =
                crate::execution::cache::resolve_job_logical_head(orch, &spec.subject_job_id)
                    .await
                    .map_err(|error| error.to_string())?;
            (std::path::PathBuf::from(row.repository_path), commit)
        }
    };
    let load = |commit: String| {
        let repository = &repository;
        async move {
            let contract = super::load_checks_contract_at_commit_detailed(
                db,
                &orch.config_dir,
                &spec.project_id,
                repository,
                &commit,
            )
            .await;
            match contract {
                Ok(contract) => Ok(Some(contract.contract.checks)),
                Err(
                    cairn_checks::contract::CommitChecksContractError::Missing
                    | cairn_checks::contract::CommitChecksContractError::NoChecks,
                ) => Ok(None),
                Err(error) => Err(error.manual_diagnostic(&commit)),
            }
        }
    };
    let checks = load(commit.clone()).await?.unwrap_or_default();
    let validate = |checks: &HashMap<String, super::CheckCommand>| {
        crate::execution::check_placement::validate_requested_placement(
            checks,
            suite,
            pin,
            |name| orch.fleet.executor_platform_named(name),
        )
    };
    let Some(owner) = managed_owner(orch, &spec.subject_job_id, revision).await else {
        return validate(&checks);
    };
    let row = super::manual::load_manual_job_row(db, &owner).await?;
    let store = crate::runs::branch::run_revision_store(orch, &repository);
    let fork = cairn_vcs::merge_base(&store, &commit, &row.integration_target)
        .await
        .map_err(|error| error.to_string())?;
    if fork.right == fork.base {
        return validate(&checks);
    }

    let target = load(fork.right).await?.unwrap_or_default();
    if checks == target {
        return validate(&checks);
    }
    let ancestor = if fork.base == commit {
        checks.clone()
    } else {
        load(fork.base).await?.unwrap_or_default()
    };
    if checks.get(suite) == ancestor.get(suite) {
        let mut carried = target;
        for (name, check) in checks {
            if name != suite && ancestor.get(&name) != Some(&check) {
                carried.insert(name, check);
            }
        }
        return validate(&carried);
    }
    validate(&checks)?;
    if target.get(suite) != ancestor.get(suite) {
        validate(&target)?;
    }
    Ok(())
}

const CARRY_COUNT_CAP: usize = 1000;
const CARRY_READ_LIMIT: std::time::Duration = std::time::Duration::from_secs(2);

#[doc(hidden)]
pub async fn pending_carry(
    orch: &Orchestrator,
    subject_job_id: &str,
    revision: &ManualCheckRevision,
) -> Option<String> {
    let owner = managed_owner(orch, subject_job_id, revision).await?;
    let db = cairn_core_base::routing::owning_db_for_job(&orch.db, &owner)
        .await
        .ok()?;
    carry_clause(orch, &db, &owner).await
}

async fn managed_owner(
    orch: &Orchestrator,
    subject_job_id: &str,
    revision: &ManualCheckRevision,
) -> Option<String> {
    use cairn_checks::contract::RevisionAuthority;
    Some(match revision {
        ManualCheckRevision::OwnHead => subject_job_id.to_string(),
        ManualCheckRevision::Managed(typed) => match &typed.authority {
            RevisionAuthority::Managed {
                owner_job_id: Some(owner),
                ..
            } => owner.clone(),
            RevisionAuthority::Managed {
                branch,
                owner_job_id: None,
            } => {
                let db = cairn_core_base::routing::routing_db_for_id(&orch.db, &typed.project_id)
                    .await
                    .ok()?;
                crate::orchestrator::base_advance::preparation::live_branch_owner(
                    &db,
                    &typed.project_id,
                    branch,
                )
                .await
                .ok()??
            }
            RevisionAuthority::Exact { .. } => return None,
        },
        ManualCheckRevision::Captured(_) | ManualCheckRevision::OwnHeadLiteral => return None,
    })
}

async fn carry_clause(orch: &Orchestrator, db: &LocalDb, owner: &str) -> Option<String> {
    let row = super::manual::load_manual_job_row(db, owner).await.ok()?;
    let branch = row.branch?;
    let base = row.integration_target;
    let store = cairn_core_base::jj::project_store_dir(
        &orch.config_dir,
        std::path::Path::new(&row.repository_path),
    );
    let head = cairn_vcs::resolve_coordinate(&store, &branch).await.ok()?;
    let base_head = cairn_vcs::resolve_coordinate(&store, &base).await.ok()?;
    let behind =
        cairn_vcs::history::ancestry(&store, &base_head, &head, CARRY_COUNT_CAP, CARRY_READ_LIMIT)
            .await
            .ok()?
            .behind;
    if behind.count == 0 {
        return None;
    }
    let commits = if behind.count == 1 && !behind.capped {
        "commit"
    } else {
        "commits"
    };
    let wave = match crate::execution::checks_turn_end::wave_active_at(db, owner, &head).await {
        Ok(true) => {
            "a review wave is active on this head. On an unchanged replay its unfinished lanes keep running against the original head; on a changed replay the wave is superseded and cancellation is requested. Those lanes do not directly answer for the new head"
        }
        Ok(false) => "no review wave is active on this head",
        Err(_) => "could not tell whether a review wave is active on this head",
    };
    Some(format!(
        "its branch `{branch}` is {behind} {commits} behind `{base}`, so the check judges it \
         carried onto `{base}` and the branch head will move; {wave}"
    ))
}

#[doc(hidden)]
pub async fn accepted_revision(
    orch: &Orchestrator,
    subject_job_id: &str,
    revision: Option<&str>,
) -> Result<(ManualCheckRevision, Coordinate), String> {
    use crate::execution::cache::JobLogicalHeadError;
    let revision = match revision {
        Some(branch) => super::classify_manual_check_revision(orch, subject_job_id, branch).await?,
        None => match crate::execution::cache::resolve_job_logical_head(orch, subject_job_id).await
        {
            Ok(head) if owns_managed_branch(orch, subject_job_id).await? => {
                return Ok((ManualCheckRevision::OwnHead, Coordinate::FiledAt(head)));
            }
            Ok(head) => super::classify_manual_check_revision(orch, subject_job_id, &head).await?,
            Err(JobLogicalHeadError::Branchless {
                thread_owned: true, ..
            }) => return Err(THREAD_REQUEST_NEEDS_A_REVISION.to_string()),
            Err(_) => ManualCheckRevision::OwnHead,
        },
    };
    let coordinate = match &revision {
        ManualCheckRevision::Captured(captured) => Coordinate::Commit(captured.commit_id.clone()),
        _ => Coordinate::Unresolved,
    };
    Ok((revision, coordinate))
}

async fn owns_managed_branch(orch: &Orchestrator, job_id: &str) -> Result<bool, String> {
    let db = cairn_core_base::routing::owning_db_for_job(&orch.db, job_id)
        .await
        .map_err(|error| error.to_string())?;
    Ok(super::manual::load_manual_job_row(&db, job_id)
        .await?
        .branch
        .is_some())
}

pub const THREAD_REQUEST_NEEDS_A_REVISION: &str = "Nothing was filed: a thread has no \
     branch of its own, so a check request filed from one has no head to judge and must name \
     the revision it is about. Add revision to the payload, a branch name (`main`), a commit id, \
     or a node URI (`cairn://p/PROJECT/ISSUE/EXEC/NODE`): \
     {suite:\"<suite>\", revision:\"main\"}. From a shell: \
     `cairn check run <suite> --branch <revision>`.";

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Coordinate {
    Commit(String),
    FiledAt(String),
    Unresolved,
}

pub struct Accepted {
    pub id: String,
    pub number: u64,
    pub joined: bool,
}

async fn accepted(db: &LocalDb, id: String, joined: bool) -> Result<Accepted, String> {
    use cairn_db::storage::address_numbers::{number_of, Numbered};
    let number = number_of(db, Numbered::CheckRequest, None, &id)
        .await?
        .ok_or_else(|| format!("check request {id} has no number"))?;
    Ok(Accepted { id, number, joined })
}

#[doc(hidden)]
pub fn open_key(spec: &CheckRequestSpec, suite: &str, coordinate: &Coordinate) -> String {
    let coordinate = match coordinate {
        Coordinate::Commit(commit) | Coordinate::FiledAt(commit) => Some(commit.as_str()),
        Coordinate::Unresolved => None,
    };
    serde_json::json!([
        spec.project_id,
        spec.consumer,
        spec.cadence,
        spec.priority,
        spec.requester_ref,
        suite,
        spec.subject_job_id,
        spec.revision,
        spec.placement.as_ref().map(stored_placement),
        spec.retry,
        coordinate,
        spec.selection.stored(),
    ])
    .to_string()
}

pub async fn accept(
    db: &LocalDb,
    spec: &CheckRequestSpec,
    suite: &str,
    coordinate: &Coordinate,
) -> Result<Accepted, String> {
    accept_row(db, spec, suite, coordinate, None, None, false, None).await
}

#[doc(hidden)]
pub async fn accept_with_context(
    db: &LocalDb,
    spec: &CheckRequestSpec,
    suite: &str,
    coordinate: &Coordinate,
    stable_id: Option<&str>,
    context: Option<(&str, &cairn_db::storage::check_transports::TransportPayload)>,
) -> Result<Accepted, String> {
    accept_row(db, spec, suite, coordinate, stable_id, context, false, None).await
}

#[allow(clippy::too_many_arguments)]
async fn accept_row(
    db: &LocalDb,
    spec: &CheckRequestSpec,
    suite: &str,
    coordinate: &Coordinate,
    stable_id: Option<&str>,
    context: Option<(&str, &cairn_db::storage::check_transports::TransportPayload)>,
    filed_at_own_head: bool,
    provenance: Option<&RequestCacheProvenance>,
) -> Result<Accepted, String> {
    let (context, transport) = match context {
        Some((context, transport)) => (Some(context), Some(transport.clone())),
        None => (None, None),
    };
    if let Some(id) = stable_id {
        if load_request_by_id(db, id).await?.is_some() {
            return accepted(db, id.to_string(), true).await;
        }
    }
    let provenance_json = provenance
        .map(serde_json::to_string)
        .transpose()
        .map_err(|error| error.to_string())?;
    let key = stable_id
        .map(|id| format!("planned:{id}"))
        .unwrap_or_else(|| {
            let key = open_key(spec, suite, coordinate);
            match provenance {
                Some(provenance) => serde_json::json!([key, provenance.caller]).to_string(),
                None => key,
            }
        });
    let selector_json = spec.placement.as_ref().map(stored_placement);
    let pinned = spec
        .placement
        .as_ref()
        .and_then(|placement| placement.selector().name.clone());
    let commit = match coordinate {
        Coordinate::Commit(commit) => Some(commit.clone()),
        Coordinate::FiledAt(_) | Coordinate::Unresolved => None,
    };
    let filing_sha = match coordinate {
        Coordinate::FiledAt(head) => Some(head.clone()),
        _ => None,
    };
    for _ in 0..3 {
        let id = stable_id
            .map(str::to_string)
            .unwrap_or_else(|| uuid::Uuid::new_v4().to_string());
        let now = now_ms();
        let values: Vec<cairn_db::turso::Value> = cairn_db::turso::params![
            id.as_str(),
            spec.project_id.as_str(),
            suite,
            spec.revision.clone(),
            spec.subject_job_id.as_str(),
            selector_json.clone(),
            i64::from(spec.retry),
            spec.requester_ref.as_str(),
            spec.requester_job_id.clone(),
            commit.clone(),
            pinned.clone(),
            key.as_str(),
            this_runner(),
            now,
            spec.consumer.as_str(),
            match spec.priority {
                cairn_common::wire_vocabulary::CellPriority::ReviewCheck => "review_check",
                cairn_common::wire_vocabulary::CellPriority::WriteCheck => "write_check",
                cairn_common::wire_vocabulary::CellPriority::AgentInteractive =>
                    "agent_interactive",
            },
            spec.cadence,
            spec.selection.stored(),
            filing_sha.clone(),
            i64::from(filed_at_own_head),
            i64::from(spec.paced_origin),
            provenance_json.clone(),
        ]
        .into_iter()
        .collect::<Result<_, _>>()
        .map_err(|error| format!("persist check request: {error}"))?;
        let tracks_replacements =
            stable_id.is_none() && filing_sha.is_some() && supersession::eligible(spec);
        let open_key = key.clone();
        let accepted_filing_sha = filing_sha.clone();
        let requester = spec.requester_job_id.clone();
        let owner = (spec.project_id.clone(), id.clone(), transport.clone());
        let paced_origin = spec.paced_origin;
        let context = context.map(str::to_owned);
        let inserted = db
            .write(move |conn| {
                let (values, requester) = (values.clone(), requester.clone());
                let (project_id, id, transport) = owner.clone();
                let context = context.clone();
                let open_key = open_key.clone();
                let filing_sha = accepted_filing_sha.clone();
                Box::pin(async move {
                    let inserted = cairn_db::storage::check_request_writes::check_request_change_conn(
                            conn,
                            "INSERT INTO check_requests(id,project_id,suite,revision_spec,subject_job_id,selector_json,retry,
                                consumer,requester_ref,requester_job_id,priority,state,commit_sha,pinned_executor,
                                open_key,driven_by,accepted_at_ms,state_since_ms,updated_ms,cadence,selection,filing_sha,
                                filed_at_own_head,paced_origin,cache_provenance_json)
                             VALUES(?1,?2,?3,?4,?5,?6,?7,?15,?8,?9,?16,'accepted',?10,?11,?12,?13,?14,?14,?14,?17,?18,?19,?20,?21,
                                ?22)
                             ON CONFLICT DO NOTHING",
                            values,
                        )
                        .await?;
                    if let (true, Some(context)) = (inserted > 0, context.as_deref()) {
                        cairn_db::storage::check_request_payloads::put_context(conn, &id, context).await?;
                    }
                    if let (true, Some(job)) = (inserted > 0, requester.as_deref()) {
                        let _ = cairn_db::stored_status::jobs::add_open_check_requests(conn, job, 1)
                            .await?;
                    }
                    if let (true, Some(transport)) = (inserted > 0, transport.as_ref()) {
                        attach_transport(conn, &project_id, &id, transport).await?;
                    }
                    if inserted == 0 && !paced_origin {
                        cairn_db::storage::check_request_writes::check_request_change_conn(
                            conn,
                            "UPDATE check_requests SET paced_origin = 0
                              WHERE open_key = ?1 AND paced_origin <> 0",
                            (open_key.as_str(),),
                        )
                        .await?;
                    }
                    if tracks_replacements {
                        supersession::record_candidates(conn, &open_key, filing_sha.as_deref()).await?;
                    }
                    Ok(inserted)
                })
            })
            .await
            .map_err(|error| format!("persist check request: {error}"))?;
        if inserted > 0 {
            if let Some(job_id) = spec.requester_job_id.as_deref() {
                crate::execution::resolution_cleanups::note_acquisition_logged(db, job_id).await;
            }
            return accepted(db, id, false).await;
        }
        if stable_id.is_some() && load_request_by_id(db, &id).await?.is_some() {
            return accepted(db, id, true).await;
        }
        let open = db
            .query_opt_text(
                "SELECT id FROM check_requests WHERE open_key=?1",
                (key.clone(),),
            )
            .await
            .map_err(|error| format!("look for the open check request: {error}"))?;
        if let Some(id) = open {
            return accepted(db, id, true).await;
        }
    }
    Err(format!(
        "check request for {suite} was neither accepted nor joined: an identical request kept settling as this one was filed; file it again"
    ))
}

async fn attach_transport(
    conn: &cairn_db::storage::TrackedConnection,
    project_id: &str,
    id: &str,
    transport: &cairn_db::storage::check_transports::TransportPayload,
) -> cairn_db::storage::DbResult<()> {
    use cairn_db::storage::check_transports::{attach, release, Attached, OwnerKind};
    release(conn, project_id, OwnerKind::Request, id).await?;
    match attach(
        conn,
        project_id,
        OwnerKind::Request,
        id,
        0,
        transport,
        now_ms(),
    )
    .await?
    {
        Attached::New | Attached::Held => Ok(()),
        Attached::Conflict { held } => Err(cairn_db::storage::DbError::Internal(format!(
            "check request {id} already holds launch transport {held}"
        ))),
    }
}

use cairn_fleet::execution_lifetime::{CancelCause, PlacementStop};

const PREPARATION_SLOTS: usize = 4;
struct PreparationWork {
    #[cfg(any(test, feature = "test-utils"))]
    id: String,
    start: Box<dyn FnOnce(PreparationPermit) + Send>,
}

#[derive(Default)]
struct PreparationQueue {
    active: usize,
    ordinary: VecDeque<PreparationWork>,
    write: VecDeque<PreparationWork>,
    #[cfg(any(test, feature = "test-utils"))]
    probe: Option<PreparationProbeState>,
}

impl PreparationQueue {
    fn permit(&self, gate: Arc<PreparationGate>, _work: &PreparationWork) -> PreparationPermit {
        PreparationPermit {
            gate,
            #[cfg(any(test, feature = "test-utils"))]
            pause: self.probe.as_ref().map(|probe| {
                let _ = probe.admitted.send((_work.id.clone(), self.active));
                probe.pause.clone()
            }),
        }
    }
}

#[cfg(any(test, feature = "test-utils"))]
struct PreparationProbeState {
    admitted: tokio::sync::mpsc::UnboundedSender<(String, usize)>,
    pause: Arc<tokio::sync::Semaphore>,
}

#[cfg(any(test, feature = "test-utils"))]
#[doc(hidden)]
pub struct PreparationProbe {
    pub admitted: tokio::sync::mpsc::UnboundedReceiver<(String, usize)>,
    pub pause: Arc<tokio::sync::Semaphore>,
    gate: Arc<PreparationGate>,
}

#[cfg(any(test, feature = "test-utils"))]
impl Drop for PreparationProbe {
    fn drop(&mut self) {
        self.gate.lock().unwrap().probe = None;
        self.pause.close();
    }
}

#[cfg(any(test, feature = "test-utils"))]
#[doc(hidden)]
pub fn probe_preparation_for_test(orch: &Orchestrator) -> PreparationProbe {
    let gate = preparation_gate(orch);
    let (send, admitted) = tokio::sync::mpsc::unbounded_channel();
    let pause = Arc::new(tokio::sync::Semaphore::new(0));
    gate.lock().unwrap().probe = Some(PreparationProbeState {
        admitted: send,
        pause: pause.clone(),
    });
    PreparationProbe {
        admitted,
        pause,
        gate,
    }
}

type PreparationGate = Mutex<PreparationQueue>;
static PREPARATION: LazyLock<Mutex<HashMap<usize, Weak<PreparationGate>>>> =
    LazyLock::new(|| Mutex::new(HashMap::new()));

fn preparation_gate(orch: &Orchestrator) -> Arc<PreparationGate> {
    let key = Arc::as_ptr(&orch.db.local) as usize;
    let mut gates = PREPARATION.lock().unwrap();
    if let Some(gate) = gates.get(&key).and_then(Weak::upgrade) {
        return gate;
    }
    gates.retain(|_, gate| gate.strong_count() != 0);
    let gate = Arc::new(PreparationGate::default());
    gates.insert(key, Arc::downgrade(&gate));
    gate
}

pub(super) struct PreparationPermit {
    gate: Arc<PreparationGate>,
    #[cfg(any(test, feature = "test-utils"))]
    pause: Option<Arc<tokio::sync::Semaphore>>,
}

impl PreparationPermit {
    #[cfg(any(test, feature = "test-utils"))]
    pub(super) async fn pause_for_test(&self) {
        if let Some(pause) = &self.pause {
            if let Ok(open) = pause.acquire().await {
                open.forget();
            }
        }
    }
}

impl Drop for PreparationPermit {
    fn drop(&mut self) {
        let gate = self.gate.clone();
        {
            let mut queue = gate.lock().unwrap();
            if queue.ordinary.is_empty() && queue.write.is_empty() {
                queue.active -= 1;
                return;
            }
        }
        // WHY: Invalidated drivers can return the slot immediately. Dispatch across a task
        // boundary so returning consecutive cancelled slots cannot recurse through the backlog.
        cairn_common::task::spawn(async move {
            let (next, permit) = {
                let mut queue = gate.lock().unwrap();
                let Some(next) = queue
                    .ordinary
                    .pop_front()
                    .or_else(|| queue.write.pop_front())
                else {
                    queue.active -= 1;
                    return;
                };
                let permit = queue.permit(gate.clone(), &next);
                (next, permit)
            };
            (next.start)(permit);
        });
    }
}

pub(super) fn queue_preparation(
    orch: &Orchestrator,
    _id: &str,
    write: bool,
    start: impl FnOnce(PreparationPermit) + Send + 'static,
) {
    let gate = preparation_gate(orch);
    let work = PreparationWork {
        #[cfg(any(test, feature = "test-utils"))]
        id: _id.to_string(),
        start: Box::new(start),
    };
    let permit = {
        let mut queue = gate.lock().unwrap();
        if queue.active == PREPARATION_SLOTS {
            if write {
                &mut queue.write
            } else {
                &mut queue.ordinary
            }
            .push_back(work);
            return;
        }
        queue.active += 1;
        queue.permit(gate.clone(), &work)
    };
    (work.start)(permit);
}

pub(super) async fn prepare(orch: &Orchestrator, id: &str) -> PreparationPermit {
    let (send, receive) = tokio::sync::oneshot::channel();
    queue_preparation(orch, id, true, move |permit| {
        let _ = send.send(permit);
    });
    receive.await.expect("preparation queue retains the sender")
}

static PENDING_DRIVERS: LazyLock<Mutex<HashMap<String, Arc<PlacementStop>>>> =
    LazyLock::new(|| Mutex::new(HashMap::new()));

#[doc(hidden)]
pub struct RequestDriver {
    #[cfg(any(test, feature = "test-utils"))]
    pub abort: tokio::task::AbortHandle,
    pub stop: Arc<PlacementStop>,
}

#[doc(hidden)]
pub fn request_placement_stop(id: &str) -> Option<Arc<PlacementStop>> {
    let pending = PENDING_DRIVERS.lock().unwrap();
    pending.get(id).cloned().or_else(|| {
        DRIVERS
            .lock()
            .unwrap()
            .get(id)
            .map(|driver| driver.stop.clone())
    })
}

#[doc(hidden)]
pub static DRIVERS: LazyLock<Mutex<HashMap<String, RequestDriver>>> =
    LazyLock::new(|| Mutex::new(HashMap::new()));

static SETTLED: LazyLock<tokio::sync::watch::Sender<u64>> =
    LazyLock::new(|| tokio::sync::watch::channel(0).0);

pub fn subscribe_settlements() -> tokio::sync::watch::Receiver<u64> {
    SETTLED.subscribe()
}

#[doc(hidden)]
pub fn driving(id: &str) -> bool {
    let pending = PENDING_DRIVERS.lock().unwrap();
    pending.contains_key(id) || DRIVERS.lock().unwrap().contains_key(id)
}

#[cfg(any(test, feature = "test-utils"))]
#[doc(hidden)]
pub fn forget_driver_for_test(id: &str) {
    let mut pending = PENDING_DRIVERS.lock().unwrap();
    pending.remove(id);
    if let Some(driver) = DRIVERS.lock().unwrap().remove(id) {
        driver.abort.abort();
    }
}

#[cfg(any(test, feature = "test-utils"))]
#[doc(hidden)]
pub fn driving_for_test(id: &str) -> bool {
    driving(id)
}

enum Drive {
    Planned(Option<Box<cairn_checks::run::batch::PlannedCheckRequest>>),
    Fresh(Option<ManualCheckRevision>),
    Adopt(
        Box<cairn_core_base::storage::check_lane_adoptions::Claim>,
        usize,
    ),
}

fn spawn_driver(
    orch: &Orchestrator,
    db: Arc<LocalDb>,
    id: String,
    revision: Option<ManualCheckRevision>,
    write: bool,
) {
    spawn(orch, db, id, Drive::Fresh(revision), write);
}

fn spawn(orch: &Orchestrator, db: Arc<LocalDb>, id: String, drive: Drive, write: bool) {
    let stop = Arc::new(PlacementStop::default());
    {
        let mut pending = PENDING_DRIVERS.lock().unwrap();
        if pending.contains_key(&id) || DRIVERS.lock().unwrap().contains_key(&id) {
            return;
        }
        pending.insert(id.clone(), stop.clone());
    }
    if matches!(drive, Drive::Adopt(..)) {
        launch_driver(orch, db, id, drive, stop, None);
        return;
    }
    let task_orch = orch.clone();
    queue_preparation(orch, &id.clone(), write, move |permit| {
        launch_driver(&task_orch, db, id, drive, stop, Some(permit));
    });
}

fn launch_driver(
    orch: &Orchestrator,
    db: Arc<LocalDb>,
    id: String,
    drive: Drive,
    stop: Arc<PlacementStop>,
    preparation: Option<PreparationPermit>,
) {
    let mut pending = PENDING_DRIVERS.lock().unwrap();
    if !pending
        .get(&id)
        .is_some_and(|queued| Arc::ptr_eq(queued, &stop))
    {
        return;
    }
    pending.remove(&id);
    let mut drivers = DRIVERS.lock().unwrap();
    let (start, started) = tokio::sync::oneshot::channel::<()>();
    let driver_stop = stop.clone();
    let task_orch = orch.clone();
    let task_id = id.clone();
    let _task = cairn_common::task::spawn(async move {
        let _ = started.await;
        #[cfg(any(test, feature = "test-utils"))]
        if let Some(permit) = &preparation {
            permit.pause_for_test().await;
        }
        match drive {
            Drive::Planned(live) => {
                off_frame(|| planned::drive_admitted(&task_orch, db, &task_id, live, preparation))
                    .await
            }
            Drive::Fresh(revision) => {
                off_frame(|| {
                    drive_fresh_admitted(
                        &task_orch,
                        db,
                        &task_id,
                        revision,
                        &driver_stop,
                        preparation,
                    )
                })
                .await
            }
            Drive::Adopt(claim, item_index) => {
                off_frame(|| drive_adopted(&task_orch, db, &task_id, *claim, item_index)).await
            }
        }
        DRIVERS.lock().unwrap().remove(&task_id);
    });
    drivers.insert(
        id,
        RequestDriver {
            #[cfg(any(test, feature = "test-utils"))]
            abort: _task.abort_handle(),
            stop,
        },
    );
    drop(drivers);
    drop(pending);
    let _ = start.send(());
}

async fn load_for_drive(db: &LocalDb, id: &str) -> Option<CheckRequestRow> {
    match load_request_by_id(db, id).await {
        Ok(Some(row)) => Some(row),
        Ok(None) => {
            log::warn!("check request {id} has no row; nothing to drive");
            None
        }
        Err(error) => {
            log::error!("{error}; check request {id} is left for the next re-arm");
            None
        }
    }
}

#[doc(hidden)]
pub async fn revision_for_redrive(
    orch: &Orchestrator,
    row: &CheckRequestRow,
    job_id: &str,
) -> Result<ManualCheckRevision, String> {
    match (row.commit_sha.as_deref(), row.revision_spec.as_deref()) {
        (Some(commit), _) => super::classify_manual_check_revision(orch, job_id, commit).await,
        (None, Some(spec)) => super::classify_manual_check_revision(orch, job_id, spec).await,
        (None, None) => Ok(ManualCheckRevision::OwnHead),
    }
}

#[doc(hidden)]
pub async fn conclude(
    orch: &Orchestrator,
    db: &Arc<LocalDb>,
    id: &str,
    row: CheckRequestRow,
    answer: CheckRequestAnswer,
) {
    let row = load_request_by_id(db, id)
        .await
        .ok()
        .flatten()
        .unwrap_or(row);
    let answer = match (&row.observation_id, answer) {
        (Some(_), CheckRequestAnswer::Complete { result }) if result.observation_id.is_some() => {
            CheckRequestAnswer::Complete { result }
        }
        (Some(_), answer) => match request_answer(orch, db.clone(), &row).await {
            Ok(recorded @ CheckRequestAnswer::Complete { .. }) => recorded,
            _ => answer,
        },
        (None, answer) => answer,
    };
    if let CheckRequestAnswer::Complete { result } = &answer {
        if let Some(left) = &result.left_running {
            leave_running(db, &row, left).await;
            return;
        }
        if result
            .stop_ending
            .ended_by_stop(orch.fleet.runner_stopping_since().is_some())
        {
            leave_for_next_boot(orch, db, &row.id).await;
            return;
        }
    }
    settle(orch, db, &row, answer).await;
}

pub(super) async fn leave_for_next_boot(orch: &Orchestrator, db: &LocalDb, id: &str) {
    let written = cairn_db::storage::check_request_writes::write_check_request_change(
            db,
            format!(
                "UPDATE check_requests SET state=CASE WHEN state='accepted' THEN 'accepted' ELSE 'queued' END,
                    waiting_to_learn=?2,updated_ms=?3
                  WHERE id=?1 AND state IN {OPEN_STATES} AND cancel_requested_by IS NULL"
            ),
            cairn_db::turso::params![
                id,
                "Cairn's runner stopped before this request's lane produced a verdict; the next runner runs it again under this id",
                now_ms()
            ],
        )
        .await;
    match written {
        Ok(0) => {
            if let Some(current) = load_for_drive(db, id).await {
                if let (true, Some(by)) = (current.is_open(), current.cancel_requested_by.clone()) {
                    settle(orch, db, &current, cancelled_answer(&current, &by)).await;
                }
            }
        }
        Ok(_) => {}
        Err(error) => log::error!(
            "check request {id} was cut by the runner's stop but could not say so: {error}"
        ),
    }
}

async fn leave_running(
    db: &LocalDb,
    row: &CheckRequestRow,
    left: &cairn_fleet::execution_lifetime::LeftRunningAttempt,
) {
    let waiting = format!(
        "left running on {} when its runner stopped at {}; the next runner adopts the lane and settles with what it produces",
        left.machine,
        clock(left.stopped_at_ms as i64),
    );
    let written = cairn_db::storage::check_request_writes::write_check_request_change(
            db,
            format!(
                "UPDATE check_requests SET state='running',executor=COALESCE(executor,?2),
                    request_id=COALESCE(request_id,?3),attempt_id=?4,waiting_to_learn=?5,updated_ms=?6
                  WHERE id=?1 AND state IN {OPEN_STATES}"
            ),
            cairn_db::turso::params![
                row.id.as_str(),
                left.machine.as_str(),
                left.request_id.as_str(),
                left.attempt_id.as_str(),
                waiting,
                now_ms()
            ],
        )
        .await;
    if let Err(error) = written {
        log::error!(
            "check request {} was left running on {} but could not say so: {error}",
            row.id,
            left.machine
        );
    }
}

#[cfg(any(test, feature = "test-utils"))]
#[doc(hidden)]
pub fn drive_fresh<'a>(
    orch: &'a Orchestrator,
    db: Arc<LocalDb>,
    id: &'a str,
    revision: Option<ManualCheckRevision>,
    stop: &'a PlacementStop,
) -> impl std::future::Future<Output = ()> + 'a {
    drive_fresh_admitted(orch, db, id, revision, stop, None)
}

async fn drive_fresh_admitted(
    orch: &Orchestrator,
    db: Arc<LocalDb>,
    id: &str,
    revision: Option<ManualCheckRevision>,
    stop: &PlacementStop,
    preparation: Option<PreparationPermit>,
) {
    let Some(row) = load_for_drive(&db, id).await else {
        return;
    };
    if !row.is_open() {
        return;
    }
    if let Some(reason) = &row.queued_replacement_reason {
        off_frame(|| {
            settle(
                orch,
                &db,
                &row,
                CheckRequestAnswer::Cancelled {
                    reason: reason.clone(),
                },
            )
        })
        .await;
        return;
    }
    if let Some(by) = &row.cancel_requested_by {
        off_frame(|| settle(orch, &db, &row, cancelled_answer(&row, by))).await;
        return;
    }
    let Some(job_id) = row.subject_job_id.clone() else {
        off_frame(|| {
            settle(
                orch,
                &db,
                &row,
                CheckRequestAnswer::Failed {
                    error: "this request names no job to resolve its revision against".into(),
                },
            )
        })
        .await;
        return;
    };
    if stop.is_stopped() {
        return;
    }
    let redrive = revision.is_none();
    let revision = match revision {
        Some(revision) => revision,
        None => match revision_for_redrive(orch, &row, &job_id).await {
            Ok(revision) => revision,
            Err(error) => {
                off_frame(|| settle(orch, &db, &row, CheckRequestAnswer::Failed { error })).await;
                return;
            }
        },
    };
    let judge = if row.cadence.as_deref() == Some(REQUESTED_CADENCE) {
        Some(off_frame(|| seat::judge_for(orch, &row, &revision, redrive)).await)
    } else {
        None
    };
    let seat = match &judge {
        Some(judge) => super::ManualSeat::Requested(judge),
        None => super::ManualSeat::Chosen(cairn_fleet::seat::CheckSeat::Ordinary),
    };
    let (progress, writer) = progress_writer(
        orch,
        db.clone(),
        id.to_string(),
        (row.cadence.as_deref() == Some(PIN_BUMP_CADENCE)
            || super::handoff::is_submission_cadence(row.cadence.as_deref()))
        .then(|| job_id.clone()),
    );
    let result = off_frame(|| {
        super::manual::drive_manual_configured_check(
            orch,
            &job_id,
            super::ManualCheckRequest {
                check_name: &row.suite,
                revision,
                placement: row.placement(),
                retry: row.retry,
                selection: row.selection,
                check_request: Some(super::ManualCheckRequestRow {
                    id,
                    number: row.number,
                    batch: row.cadence.as_deref() == Some(super::handoff::BATCH),
                }),
                seat,
            },
            progress,
            preparation.map(|permit| (permit, stop)),
        )
    })
    .await;
    if matches!(&result, Err(ManualCheckError::RequestClosed)) {
        writer.abort();
        return;
    }
    let _ = writer.await;
    let answer = match result {
        Ok(result) => CheckRequestAnswer::Complete {
            result: Box::new(result),
        },
        Err(error) => answer_from_error(error),
    };
    off_frame(|| conclude(orch, &db, id, row, answer)).await;
}

async fn drive_adopted(
    orch: &Orchestrator,
    db: Arc<LocalDb>,
    id: &str,
    claim: cairn_core_base::storage::check_lane_adoptions::Claim,
    item_index: usize,
) {
    let Some(row) = load_for_drive(&db, id).await else {
        return;
    };
    if !row.is_open() {
        return;
    }
    let lane_db = request_db(orch, &claim.project_id)
        .await
        .unwrap_or_else(|_| db.clone());
    let result =
        cairn_checks::run::execute::execute_adopted_check_item(orch, lane_db, &claim, item_index)
            .await;
    let mut delivered = false;
    let answer = match result {
        Ok(result) => {
            if let Some(observation) = &result.observation_id {
                deliver_adopted(orch, &claim, &row, observation).await;
                delivered = true;
            }
            CheckRequestAnswer::Complete {
                result: Box::new(result),
            }
        }
        Err(error) => {
            let settled = cairn_core_base::storage::check_lane_adoptions::lookup(
                &orch.db.local,
                &claim.request_id,
                &claim.attempt_id,
            )
            .await
            .ok()
            .flatten();
            match settled.as_ref().map(|claim| claim.state.as_str()) {
                Some("cancelled") => CheckRequestAnswer::Cancelled { reason: error },
                Some("lost") => CheckRequestAnswer::Lost {
                    evidence: lost_evidence(&claim, &error),
                },
                _ => CheckRequestAnswer::Failed { error },
            }
        }
    };
    let (suite, consumer) = (row.suite.clone(), row.consumer.clone());
    conclude(orch, &db, id, row, answer).await;
    if delivered {
        return;
    }
    match load_request_by_id(&db, id).await {
        Ok(Some(settled)) if settled.is_open() => {}
        Ok(settled) => {
            let state = settled.map_or_else(|| "deleted".to_string(), |row| row.state);
            withdraw_adopted(
                orch,
                &(claim.request_id.clone(), claim.attempt_id.clone()),
                &suite,
                &consumer,
                id,
                &format!("check request {id} settled {state} without delivering an observation"),
            )
            .await;
        }
        Err(error) => log::warn!(
            "{error}; check request {id}'s adopted waiter is left for boot reconciliation"
        ),
    }
}

async fn withdraw_adopted(
    orch: &Orchestrator,
    identity: &(String, String),
    check_name: &str,
    consumer: &str,
    consumer_ref: &str,
    evidence: &str,
) {
    for attempt in 0..5u32 {
        match orch
            .fleet
            .withdraw_check_consumer(identity, check_name, consumer, consumer_ref, evidence)
            .await
        {
            Ok(()) => return,
            Err(error) => {
                log::warn!(
                    "check request {consumer_ref} could not withdraw from its adopted lane {} (attempt {}): {error}",
                    identity.0,
                    attempt + 1
                );
                tokio::time::sleep(cairn_fleet::check_adoptions::RETAINED_RESULT_RETRY).await;
            }
        }
    }
}

async fn deliver_adopted(
    orch: &Orchestrator,
    claim: &cairn_core_base::storage::check_lane_adoptions::Claim,
    row: &CheckRequestRow,
    observation: &str,
) {
    let identity = (claim.request_id.clone(), claim.attempt_id.clone());
    for attempt in 0..5u32 {
        match orch
            .fleet
            .deliver_check_consumer(&identity, &row.suite, &row.consumer, &row.id, observation)
            .await
        {
            Ok(()) => return,
            Err(error) => {
                log::warn!(
                    "check request {} could not deliver its adopted observation (attempt {}): {error}",
                    row.id,
                    attempt + 1
                );
                tokio::time::sleep(cairn_fleet::check_adoptions::RETAINED_RESULT_RETRY).await;
            }
        }
    }
}

fn lost_evidence(
    claim: &cairn_core_base::storage::check_lane_adoptions::Claim,
    evidence: &str,
) -> String {
    let last = if claim.updated_ms > 0 {
        claim.updated_ms
    } else {
        claim.granted_at_ms
    };
    format!(
        "lost on {} (request {} attempt {}); last sign of life {}: {evidence}",
        claim.machine,
        claim.request_id,
        claim.attempt_id,
        stamp(last),
    )
}

fn stamp(ms: i64) -> String {
    chrono::DateTime::from_timestamp_millis(ms)
        .map(|at| at.format("%Y-%m-%d %H:%M:%SZ").to_string())
        .unwrap_or_else(|| ms.to_string())
}

fn clock(ms: i64) -> String {
    chrono::DateTime::from_timestamp_millis(ms)
        .map(|at| at.format("%H:%M:%SZ").to_string())
        .unwrap_or_else(|| ms.to_string())
}

pub(crate) const PROGRESS_DIAGNOSTIC_INTERVAL: std::time::Duration =
    std::time::Duration::from_secs(20);

#[derive(Clone, PartialEq, Eq)]
struct ProgressKey {
    state: Option<&'static str>,
    executor: Option<String>,
    held_by: Option<String>,
    request_id: Option<String>,
}

impl ProgressKey {
    fn of(update: &ManualCheckProgressUpdate, previous: Option<&ProgressKey>) -> Self {
        ProgressKey {
            state: progress_state(update).or(previous.and_then(|key| key.state)),
            executor: update.executor.clone(),
            held_by: update.held_by.clone(),
            request_id: update.request_id.clone(),
        }
    }
}

#[doc(hidden)]
pub fn progress_writer(
    orch: &Orchestrator,
    db: Arc<LocalDb>,
    id: String,
    projected_on: Option<String>,
) -> (
    cairn_checks::run::result::ManualCheckProgress,
    tokio::task::JoinHandle<()>,
) {
    let orch = orch.clone();
    coalescing_progress_writer(PROGRESS_DIAGNOSTIC_INTERVAL, move |update| {
        let (orch, db, id) = (orch.clone(), db.clone(), id.clone());
        let projected_on = projected_on.clone();
        async move {
            if let Err(error) = record_progress(&db, &id, &update).await {
                log::warn!("check request {id}: progress not recorded: {error}");
            }
            if let Some(job_id) = projected_on {
                orch.node_check_status_cache
                    .invalidate(&job_id, "requested lane progress");
            }
            if update.held_by.is_some() {
                answered::on_refusal(&orch, &db, &id, now_ms()).await;
            }
        }
    })
}

fn coalescing_progress_writer<W, F>(
    interval: std::time::Duration,
    write: W,
) -> (
    cairn_checks::run::result::ManualCheckProgress,
    tokio::task::JoinHandle<()>,
)
where
    W: Fn(ManualCheckProgressUpdate) -> F + Send + 'static,
    F: std::future::Future<Output = ()> + Send,
{
    let (tx, mut rx) = tokio::sync::watch::channel::<Option<ManualCheckProgressUpdate>>(None);
    let writer = cairn_common::task::spawn(async move {
        let mut written: Option<(ProgressKey, tokio::time::Instant)> = None;
        let mut pending: Option<ManualCheckProgressUpdate> = None;
        loop {
            let due = match (&pending, &written) {
                (Some(_), Some((_, at))) => Some(*at + interval),
                _ => None,
            };
            tokio::select! {
                changed = rx.changed() => {
                    if changed.is_err() {
                        return;
                    }
                    if let Some(update) = rx.borrow_and_update().clone() {
                        pending = Some(update);
                    }
                }
                _ = async {
                    match due {
                        Some(at) => tokio::time::sleep_until(at).await,
                        None => std::future::pending().await,
                    }
                } => {}
            }
            let Some(update) = pending.take() else {
                continue;
            };
            let key = ProgressKey::of(&update, written.as_ref().map(|(key, _)| key));
            let due_now = match &written {
                Some((last, at)) => *last != key || at.elapsed() >= interval,
                None => true,
            };
            if due_now {
                write(update).await;
                written = Some((key, tokio::time::Instant::now()));
            } else {
                pending = Some(update);
            }
        }
    });
    (
        Arc::new(move |update| {
            tx.send_replace(Some(update));
        }),
        writer,
    )
}

fn progress_state(update: &ManualCheckProgressUpdate) -> Option<&'static str> {
    match update.state.as_str() {
        "parked" => Some("queued"),
        "running" => Some("running"),
        _ => None,
    }
}

#[doc(hidden)]
pub async fn record_progress(
    db: &LocalDb,
    id: &str,
    update: &ManualCheckProgressUpdate,
) -> Result<(), String> {
    let now = now_ms();
    let state = progress_state(update);
    let since = update.since_unix_ms.map(|ms| ms as i64).unwrap_or(now);
    cairn_db::storage::check_request_writes::write_check_request_change(
        db,
        format!(
            "UPDATE check_requests SET
                state_since_ms=CASE WHEN ?2 IS NOT NULL AND state<>?2 THEN ?3 ELSE state_since_ms END,
                state=COALESCE(?2,state),
                queued_at_ms=CASE WHEN ?2='queued' THEN COALESCE(queued_at_ms,?3) ELSE queued_at_ms END,
                executor=CASE WHEN ?2='running' THEN COALESCE(?4,executor) WHEN ?2='queued' THEN NULL ELSE executor END,
                diagnostic=?5,
                request_id=COALESCE(?6,request_id),
                held_count=held_count+CASE WHEN ?7 IS NOT NULL AND ?7 IS NOT held_by THEN 1 ELSE 0 END,
                held_at_ms=CASE WHEN ?7 IS NOT NULL AND ?7 IS NOT held_by THEN ?8 ELSE held_at_ms END,
                held_by=CASE WHEN ?2='running' THEN NULL ELSE COALESCE(?7,held_by) END,
                waiting_to_learn=CASE WHEN ?2='running' THEN NULL ELSE waiting_to_learn END,
                updated_ms=?8
              WHERE id=?1 AND state IN {OPEN_STATES} AND compile_hold_json IS NULL"
        ),
        cairn_db::turso::params![
            id,
            state,
            since,
            update.executor.clone(),
            update.diagnostic.as_str(),
            update.request_id.clone(),
            update.held_by.clone(),
            now,
        ],
    )
    .await
    .map_err(|error| error.to_string())?;
    Ok(())
}

pub async fn settle(
    orch: &Orchestrator,
    db: &LocalDb,
    row: &CheckRequestRow,
    answer: CheckRequestAnswer,
) {
    let rejected = match &answer {
        CheckRequestAnswer::Complete { result } => result.observation_id.as_ref().map(|id| {
            format!(
                "Observation {id} (input hash {}) did not match the request’s sealed input",
                result.input_hash
            )
        }),
        _ => None,
    };
    if !settle_row(orch, db, row, answer).await {
        if let Some(evidence) = rejected {
            settle_row(orch, db, row, CheckRequestAnswer::Lost { evidence }).await;
        }
    }
}

#[doc(hidden)]
pub async fn settle_row(
    orch: &Orchestrator,
    db: &LocalDb,
    row: &CheckRequestRow,
    answer: CheckRequestAnswer,
) -> bool {
    let answer = if let Some(reason) = &row.queued_replacement_reason {
        CheckRequestAnswer::Cancelled {
            reason: reason.clone(),
        }
    } else {
        match (&row.cancel_requested_by, &answer) {
            (Some(by), _) => cancelled_answer(row, by),
            _ => match fleet_cancelled(&answer) {
                Some(cause) => cancelled_answer(row, &format!("Cairn ({cause})")),
                None => answer,
            },
        }
    };
    let observation_id = match &answer {
        CheckRequestAnswer::Complete { result } => result.observation_id.clone(),
        _ => None,
    };
    let state = answer.settled_state();
    let evidence = answer.evidence();
    let outcome = serde_json::to_string(&answer).expect("a check request answer serializes");
    // WHY: Sample waiters on both sides of the terminal write: they can arm during it or disappear on wake.
    let mut requester_parked = delivery::requester_parked(orch, row).await;
    for attempt in 0..5u32 {
        let (id, project_id) = (row.id.clone(), row.project_id.clone());
        let requester = row.requester_job_id.clone();
        let (outcome, evidence, observation_id) =
            (outcome.clone(), evidence.clone(), observation_id.clone());
        let written = db
            .write(move |conn| {
                let (id, project_id, requester) = (id.clone(), project_id.clone(), requester.clone());
                let (outcome, evidence, observation_id) =
                    (outcome.clone(), evidence.clone(), observation_id.clone());
                Box::pin(async move {
                    use cairn_db::storage::check_request_payloads as payloads;
                    let counted = if requester.is_some() {
                        let mut rows = conn
                            .query(
                                "SELECT 1 FROM check_requests WHERE id=?1 AND open_key IS NOT NULL",
                                (id.as_str(),),
                            )
                            .await?;
                        rows.next().await?.is_some()
                    } else {
                        false
                    };
                    let settled = cairn_db::storage::check_request_writes::check_request_change_conn(
                        conn,
                        format!(
                            "UPDATE check_requests SET state=?2,evidence=?3,open_key=NULL,target_resolution=NULL,
                                observation_id=CASE WHEN ?2='cancelled' THEN NULL ELSE (
                                    SELECT o.id FROM check_result_observations o
                                     WHERE o.project_id=?5 AND o.id=COALESCE(?4,check_requests.observation_id)
                                       AND o.check_name=check_requests.suite AND o.input_hash=check_requests.input_hash) END,
                                waiting_to_learn=NULL,state_since_ms=?6,updated_ms=?6
                              WHERE id=?1 AND state IN {OPEN_STATES}
                                AND (?2='cancelled' OR cancel_requested_by IS NULL)
                                AND (?4 IS NULL OR EXISTS (
                                    SELECT 1 FROM check_result_observations o
                                     WHERE o.project_id=?5 AND o.id=?4 AND o.check_name=check_requests.suite AND o.input_hash=check_requests.input_hash))"
                        ),
                        cairn_db::turso::params![
                            id.as_str(),
                            state,
                            evidence,
                            observation_id,
                            project_id.as_str(),
                            now_ms(),
                        ],
                    )
                    .await?;
                    if settled > 0 {
                        payloads::put(conn, &id, payloads::OUTCOME, &outcome).await?;
                        planned::strip_request_transport(conn, &id).await?;
                    }
                    if let (true, Some(job)) = (settled > 0 && counted, requester.as_deref()) {
                        let _ = cairn_db::stored_status::jobs::add_open_check_requests(conn, job, -1)
                            .await?;
                    }
                    if settled > 0 {
                        cairn_db::storage::check_transports::release(
                            conn,
                            &project_id,
                            cairn_db::storage::check_transports::OwnerKind::Request,
                            &id,
                        )
                        .await?;
                    }
                    Ok(settled > 0)
                })
            })
            .await;
        match written {
            Ok(true) => break,
            Ok(false) => return false,
            Err(error) => {
                log::error!(
                    "check request {} could not record its {state} answer (attempt {}): {error}",
                    row.id,
                    attempt + 1
                );
                tokio::time::sleep(std::time::Duration::from_millis(200 << attempt)).await;
            }
        }
    }
    requester_parked = requester_parked || delivery::requester_parked(orch, row).await;
    if row.cadence.as_deref() == Some(PIN_BUMP_CADENCE) {
        if let Some(job_id) = row.requester_job_id.as_deref() {
            orch.node_check_status_cache
                .invalidate(job_id, "pinBump request settled");
        }
    }
    SETTLED.send_modify(|generation| *generation += 1);
    if row.cadence.as_deref() == Some(PIN_BUMP_CADENCE) {
        if let Some(job_id) = row.requester_job_id.as_deref() {
            orch.pr().merge_inputs_changed(orch, job_id);
            let _ = crate::orchestrator::wakes::route_checks_settled_edge(orch, job_id).await;
        }
    }
    super::handoff::on_settled(orch, row, &answer).await;
    reseat::after_settled(orch, row);
    signal_armed_merges(orch, db, row).await;
    delivery::announce(orch, db, row, &answer, requester_parked).await;
    true
}

async fn signal_armed_merges(orch: &Orchestrator, db: &LocalDb, row: &CheckRequestRow) {
    let mut jobs = cairn_core_base::merge_intents::outstanding_at_request_head(db, &row.id)
        .await
        .unwrap_or_else(|error| {
            log::warn!(
                "check request {}: its armed merges are unreadable: {error}",
                row.id
            );
            Vec::new()
        });
    // WHY: A handoff lane kept across a head change answers the new head from the older commit.
    if super::handoff::is_submission_cadence(row.cadence.as_deref()) {
        jobs.extend(row.requester_job_id.clone());
    }
    jobs.sort();
    jobs.dedup();
    for job_id in jobs {
        orch.pr().merge_inputs_changed(orch, &job_id);
    }
}

fn fleet_cancelled(answer: &CheckRequestAnswer) -> Option<String> {
    let CheckRequestAnswer::Complete { result } = answer else {
        return None;
    };
    let no_verdict = result.no_verdict.as_ref()?;
    if result.observation_id.is_some()
        || no_verdict.kind != cairn_checks::failure::CheckFailureKind::Cancelled.as_str()
    {
        return None;
    }
    Some(
        result
            .not_recorded
            .as_deref()
            .and_then(|reason| reason.strip_prefix("cancelled: "))
            .unwrap_or("cause not recorded")
            .to_string(),
    )
}

fn cancelled_answer(row: &CheckRequestRow, by: &str) -> CheckRequestAnswer {
    CheckRequestAnswer::Cancelled {
        reason: cancelled_reason(row, by),
    }
}

fn cancelled_reason(row: &CheckRequestRow, by: &str) -> String {
    if let Some(target) = by.strip_prefix(TARGET_RESOLUTION_CANCEL) {
        return format!("withdrawn: {target} before this was placed");
    }
    if let Some(reason) = withdrawal::reason(by) {
        return reason;
    }
    match (row.state.as_str(), row.executor.as_deref()) {
        ("running" | "granted", Some(machine)) => format!(
            "cancelled by {by} while running on {machine}; incomplete, not a verdict and not reusable"
        ),
        ("running" | "granted", None) => {
            format!("cancelled by {by} while running; incomplete, not a verdict and not reusable")
        }
        _ => format!("cancelled by {by} before placement; no verdict"),
    }
}

pub async fn cancel_check_request(
    orch: &Orchestrator,
    db: &LocalDb,
    row: &CheckRequestRow,
    by: &str,
    cause: CancelCause,
) -> Result<String, String> {
    if !row.is_open() {
        return Err(format!(
            "Nothing was cancelled: check request `{}` already settled ({}).",
            row.id,
            row.evidence.as_deref().unwrap_or(&row.state)
        ));
    }
    let marked = cairn_db::storage::check_request_writes::write_check_request_change(
        db,
        format!(
            "UPDATE check_requests SET cancel_requested_by=COALESCE(cancel_requested_by,?2),updated_ms=?3
              WHERE id=?1 AND state IN {OPEN_STATES} AND queued_replacement_reason IS NULL"
        ),
        cairn_db::turso::params![row.id.as_str(), by, now_ms()],
    )
    .await
    .map_err(|error| format!("record the cancel of check request {}: {error}", row.id))?;
    let current = load_request_by_id(db, &row.id)
        .await?
        .unwrap_or_else(|| row.clone());
    if let Some(reason) = &current.queued_replacement_reason {
        return Ok(format!(
            "Check request {} was already withdrawn: {reason}.",
            current.number
        ));
    }
    if marked == 0 {
        return Err(format!(
            "Nothing was cancelled: check request `{}` already settled ({}).",
            current.id,
            current.evidence.as_deref().unwrap_or(&current.state)
        ));
    }
    if let Some(stop) = request_placement_stop(&current.id) {
        stop.stop_because(cause.clone());
    }
    let current = load_request_by_id(db, &row.id)
        .await
        .ok()
        .flatten()
        .unwrap_or(current);
    if let Some(request_id) = &current.request_id {
        withdraw_lane(orch, request_id, cause);
    }
    settle(orch, db, &current, cancelled_answer(&current, by)).await;
    if current.consumer == "write" {
        planned::withdraw_cancelled_write(orch, &current).await?;
    }
    if current.request_id.is_none() {
        return Ok(format!(
            "Cancelled check request `{}` ({}) before placement.",
            current.id, current.suite
        ));
    }
    Ok(format!(
        "Cancelling check request `{}` ({}): its lane was withdrawn or told to stop, and it settles as cancelled, never as a verdict.",
        current.id, current.suite
    ))
}

pub async fn requester_parent_thread(
    db: &LocalDb,
    row: &CheckRequestRow,
) -> Result<Option<(String, String)>, String> {
    let Some(job_id) = row.requester_job_id.clone() else {
        return Ok(None);
    };
    db.read(move |conn| {
        let job_id = job_id.clone();
        Box::pin(async move {
            let mut rows = conn
                .query(
                    "SELECT i.parent_thread_id FROM jobs j
                       LEFT JOIN jobs parent ON parent.id = j.parent_job_id
                       LEFT JOIN executions e ON e.id = COALESCE(j.execution_id, parent.execution_id)
                       JOIN issues i ON i.id = COALESCE(j.issue_id, parent.issue_id, e.issue_id)
                      WHERE j.id = ?1",
                    cairn_db::turso::params![job_id.as_str()],
                )
                .await?;
            let thread_id = match rows.next().await? {
                Some(row) => row.opt_text(0)?,
                None => None,
            };
            drop(rows);
            let Some(thread_id) = thread_id else {
                return Ok(None);
            };
            let uri = cairn_db::lineage::home_for_thread_conn(conn, &thread_id)
                .await?
                .map(|(project, home)| cairn_uri::build_thread_uri(&project, &home));
            Ok(uri.map(|uri| (thread_id, uri)))
        })
    })
    .await
    .map_err(|error| {
        format!(
            "read the thread check request {}'s requester answers to: {error}",
            row.id
        )
    })
}

pub async fn cancel_check_request_for_parent_thread(
    orch: &Orchestrator,
    db: &LocalDb,
    row: &CheckRequestRow,
    thread: &str,
) -> Result<String, String> {
    let parked = delivery::requester_parked(orch, row).await;
    delivery::retire_requester_wake(orch, db, row).await;
    let summary =
        match cancel_check_request(orch, db, row, thread, CancelCause::OperatorRetracted).await {
            Ok(summary) => summary,
            Err(error) => {
                delivery::restore_requester_wake(orch, db, row).await;
                return Err(error);
            }
        };
    if let (false, Some(job_id)) = (parked, row.requester_job_id.as_deref()) {
        let on = row
            .commit_sha
            .as_deref()
            .map(|commit| &commit[..commit.len().min(12)])
            .or(row.revision_spec.as_deref())
            .unwrap_or("its node's head");
        let line = format!(
            "Check request {} ({} on {on}) was {}.",
            row.number,
            row.suite,
            cancelled_reason(row, thread)
        );
        if let Err(error) = crate::messages::delivery::queue_system_direct_once_to_job(
            orch,
            job_id,
            &line,
            crate::models::DeliveryUrgency::Passive,
            &format!("check-request-cancelled:{}", row.id),
        ) {
            log::warn!(
                "check request {} cancelled by {thread}: its requester was not told ({error})",
                row.id
            );
        }
    }
    Ok(summary)
}

fn withdraw_lane(orch: &Orchestrator, request_id: &str, cause: CancelCause) {
    if request_id.is_empty() {
        return;
    }
    if matches!(
        orch.fleet.cancel_request_with_cause(request_id, cause),
        cairn_fleet::coalescing::CancelOutcome::Unknown
    ) {
        orch.fleet.cancel_reported_attempts(request_id);
    }
}

#[doc(hidden)]
pub async fn settle_requests_for_resolution(
    orch: &Orchestrator,
    db: &LocalDb,
    job_ids: &[String],
    resolution: crate::transitions::Resolution,
) -> Result<Vec<crate::issues::status::SettlementResource>, String> {
    use crate::issues::status::{SettlementOutcome, SettlementResource};

    let mut resources = Vec::new();
    let mut seen = std::collections::HashSet::new();
    let job_ids: Vec<String> = job_ids
        .iter()
        .filter(|job_id| seen.insert(job_id.as_str()))
        .cloned()
        .collect();
    for chunk in job_ids.chunks(cairn_db::sql::IN_LIST_CHUNK) {
        let binds: Vec<cairn_db::turso::Value> = chunk
            .iter()
            .cloned()
            .map(cairn_db::turso::Value::Text)
            .collect();
        let rows = db
            .query_all(
                format!(
                    "SELECT {ROW_COLUMNS} FROM check_requests
                     WHERE requester_job_id IN ({}) AND state IN {OPEN_STATES}
                     ORDER BY accepted_at_ms,id",
                    cairn_db::sql::placeholders(chunk.len())
                ),
                binds,
                CheckRequestRow::from_row,
            )
            .await
            .map_err(|error| format!("enumerate the resolved jobs' check requests: {error}"))?;
        for row in rows {
            let key = db
                .query_opt_text(
                    "SELECT key FROM projects WHERE id=?1",
                    (row.project_id.clone(),),
                )
                .await
                .map_err(|error| format!("address check request {}: {error}", row.id))?
                .ok_or_else(|| format!("project missing for check request {}", row.id))?;
            let by = match resolution {
                crate::transitions::Resolution::Merged => "the merge of its requester's issue",
                crate::transitions::Resolution::Closed => "the closure of its requester's issue",
                crate::transitions::Resolution::Done => {
                    "the done resolution of its requester's issue"
                }
            };
            let cancellation = cancel_check_request(
                orch,
                db,
                &row,
                by,
                crate::fleet::resolution_cancel_cause(resolution),
            )
            .await;
            delivery::retire_requester_wake(orch, db, &row).await;
            let (outcome, diagnostic) = match load_request_by_id(db, &row.id).await {
                Ok(Some(current)) if current.state == "cancelled" => {
                    (SettlementOutcome::Cancelled, current.evidence)
                }
                Ok(Some(current)) if !current.is_open() => {
                    (SettlementOutcome::AlreadySettled, current.evidence)
                }
                Ok(Some(_)) => (
                    SettlementOutcome::CleanupPending,
                    Some(cancellation.unwrap_or_else(|error| error)),
                ),
                Ok(None) => (
                    SettlementOutcome::CleanupPending,
                    Some("Check request disappeared before settlement could be observed".into()),
                ),
                Err(error) => (
                    SettlementOutcome::CleanupPending,
                    Some(format!("Observe check request cancellation: {error}")),
                ),
            };
            resources.push(SettlementResource {
                uri: row.uri(&key),
                outcome,
                diagnostic,
            });
        }
    }
    Ok(resources)
}

pub(super) const TARGET_RESOLUTION_CANCEL: &str = "target resolution: ";

fn target_resolution_cancel(
    key: &str,
    number: i64,
    resolution: crate::transitions::Resolution,
) -> String {
    format!(
        "{TARGET_RESOLUTION_CANCEL}{key}/{number} {}",
        resolution.status()
    )
}

pub(crate) async fn mark_resolved_targets(
    conn: &cairn_db::storage::TrackedConnection,
    issue_id: &str,
    resolution: crate::transitions::Resolution,
) -> cairn_core_base::storage::DbResult<()> {
    let mut issue = conn
        .query(
            "SELECT i.project_id,p.key,i.number,p.default_branch
           FROM issues i JOIN projects p ON p.id=i.project_id WHERE i.id=?1",
            cairn_db::turso::params![issue_id],
        )
        .await?;
    let Some(row) = issue.next().await? else {
        return Ok(());
    };
    let (project, key, number, default_branch) =
        (row.text(0)?, row.text(1)?, row.i64(2)?, row.opt_text(3)?);
    drop(issue);

    let mut rows = conn
        .query(
            format!(
                "SELECT id,revision_spec,requester_job_id FROM check_requests
                  WHERE project_id=?1 AND ({WITHDRAWAL_ELIGIBLE})
                    AND (revision_spec IS NOT NULL OR subject_job_id IN (
                        SELECT j.id FROM jobs j LEFT JOIN executions e ON e.id=j.execution_id
                         WHERE j.project_id=?1 AND COALESCE(j.issue_id,e.issue_id)=?2))"
            ),
            cairn_db::turso::params![project.as_str(), issue_id],
        )
        .await?;
    let mut candidates = Vec::new();
    while let Some(row) = rows.next().await? {
        candidates.push((row.text(0)?, row.opt_text(1)?, row.opt_text(2)?));
    }
    drop(rows);
    if candidates.is_empty() {
        return Ok(());
    }

    let mut rows = conn
        .query(
            "SELECT DISTINCT j.branch FROM jobs j LEFT JOIN executions e ON e.id=j.execution_id
          WHERE j.project_id=?1 AND COALESCE(j.issue_id,e.issue_id)=?2 AND j.branch IS NOT NULL",
            cairn_db::turso::params![project.as_str(), issue_id],
        )
        .await?;
    let mut branches = std::collections::HashSet::new();
    while let Some(row) = rows.next().await? {
        branches.insert(row.text(0)?);
    }
    drop(rows);

    let by = target_resolution_cancel(&key, number, resolution);
    for (id, revision, requester) in candidates {
        let targets_issue = revision.as_deref().is_none_or(|revision| {
            let revision = revision.trim();
            match cairn_uri::parse_uri(revision) {
                Some(cairn_uri::CairnResource::Node {
                    project,
                    number: target,
                    ..
                })
                | Some(cairn_uri::CairnResource::Task {
                    project,
                    number: target,
                    ..
                }) => cairn_uri::canonical_project(&project) == key && i64::from(target) == number,
                Some(_) => false,
                None => {
                    revision != "main"
                        && default_branch.as_deref() != Some(revision)
                        && !((7..=64).contains(&revision.len())
                            && revision.bytes().all(|byte| byte.is_ascii_hexdigit()))
                        && branches.contains(revision)
                }
            }
        });
        if targets_issue {
            let marked = cairn_db::storage::check_request_writes::check_request_change_conn(
                conn,
                format!(
                    "UPDATE check_requests SET cancel_requested_by=?2,open_key=NULL,updated_ms=?3
                          WHERE id=?1 AND ({WITHDRAWAL_ELIGIBLE})
                            AND commit_sha IS NULL AND request_id IS NULL"
                ),
                cairn_db::turso::params![id.as_str(), by.as_str(), now_ms()],
            )
            .await?;
            if marked == 0 {
                mark_submitted_target_candidate(conn, &id, &by).await?;
            }
            if let (true, Some(job)) = (marked > 0, requester.as_deref()) {
                let _ =
                    cairn_db::stored_status::jobs::add_open_check_requests(conn, job, -1).await?;
            }
        }
    }
    Ok(())
}

async fn mark_submitted_target_candidate(
    conn: &cairn_db::storage::TrackedConnection,
    id: &str,
    resolution: &str,
) -> cairn_core_base::storage::DbResult<()> {
    cairn_db::storage::check_request_writes::check_request_change_conn(
        conn,
        "UPDATE check_requests SET target_resolution=?2,open_key='target-resolution:' || id
           WHERE id=?1 AND open_key IS NOT NULL",
        (id, resolution),
    )
    .await?;
    Ok(())
}

pub(crate) async fn settle_requests_targeting_resolution(
    orch: &Orchestrator,
    db: &LocalDb,
    issue_id: &str,
    resolution: crate::transitions::Resolution,
) -> Result<Vec<crate::issues::status::SettlementResource>, String> {
    use crate::issues::status::{SettlementOutcome, SettlementResource};

    let issue = db
        .query_opt(
            "SELECT i.project_id,p.key,i.number
           FROM issues i JOIN projects p ON p.id=i.project_id WHERE i.id=?1",
            (issue_id.to_string(),),
            |row| Ok((row.text(0)?, row.text(1)?, row.i64(2)?)),
        )
        .await
        .map_err(|error| format!("read resolved check target: {error}"))?;
    let Some((project, key, number)) = issue else {
        return Ok(Vec::new());
    };
    let by = target_resolution_cancel(&key, number, resolution);
    let rows = db
        .query_all(
            format!(
                "SELECT {ROW_COLUMNS} FROM check_requests
                  WHERE project_id=?1 AND state IN {OPEN_STATES}
                    AND (cancel_requested_by=?2 OR (target_resolution=?2 AND ({WITHDRAWAL_ELIGIBLE})))
                  ORDER BY accepted_at_ms,id"
            ),
            (project.clone(), by.clone()),
            CheckRequestRow::from_row,
        )
        .await
        .map_err(|error| format!("read check target withdrawals: {error}"))?;

    let mut resources = Vec::new();
    for row in rows {
        let uri = row.uri(&key);
        if row.cancel_requested_by.is_none() {
            let won = withdrawal::mark_unplaced(
                orch,
                &row,
                &by,
                crate::fleet::resolution_cancel_cause(resolution),
                "target_resolution=?2",
            )
            .await?;
            if !won {
                if request_has_durable_grant(&orch.db.local, &row.id).await? {
                    continue;
                }
                if load_request_by_id(db, &row.id).await?.is_some_and(|row| {
                    row.executor.is_none()
                        && matches!(row.state.as_str(), "accepted" | "queued" | "running")
                }) {
                    resources.push(SettlementResource {
                        uri,
                        outcome: SettlementOutcome::CleanupPending,
                        diagnostic: Some("Waiting for the check placement decision".into()),
                    });
                }
                continue;
            }
        }
        let answer = cancelled_answer(&row, &by);
        if let Some(stop) = request_placement_stop(&row.id) {
            stop.stop_because(crate::fleet::resolution_cancel_cause(resolution));
        }
        let (outcome, diagnostic) = if settle_row(orch, db, &row, answer.clone()).await {
            (SettlementOutcome::Cancelled, answer.evidence())
        } else if load_request_by_id(db, &row.id)
            .await?
            .is_some_and(|row| !row.is_open())
        {
            (SettlementOutcome::AlreadySettled, None)
        } else {
            (
                SettlementOutcome::CleanupPending,
                Some("Check request withdrawal was not recorded".into()),
            )
        };
        resources.push(SettlementResource {
            uri,
            outcome,
            diagnostic,
        });
    }
    Ok(resources)
}

async fn request_has_durable_grant(db: &LocalDb, id: &str) -> Result<bool, String> {
    db.query_opt(
        "SELECT 1 FROM check_lane_adoption_waiters
          WHERE consumer='requested' AND consumer_ref=?1 LIMIT 1",
        (id.to_owned(),),
        |_| Ok(()),
    )
    .await
    .map(|row| row.is_some())
    .map_err(|error| error.to_string())
}

#[doc(hidden)]
pub async fn cancel_requests_of_stopped_job(orch: &Orchestrator, job_id: &str) {
    for db in orch.db.all_dbs().await {
        let rows = db
            .query_all(
                format!(
                    "SELECT {ROW_COLUMNS} FROM check_requests WHERE requester_job_id=?1 AND state IN {OPEN_STATES}"
                ),
                (job_id.to_string(),),
                CheckRequestRow::from_row,
            )
            .await
            .unwrap_or_default();
        for row in rows {
            let by = format!("the stop of its requester {}", row.requester_ref);
            if let Err(error) =
                cancel_check_request(orch, &db, &row, &by, CancelCause::JobStopped).await
            {
                log::warn!("stop of {job_id}: {error}");
            }
            delivery::retire_requester_wake(orch, &db, &row).await;
        }
    }
}

#[doc(hidden)]
pub async fn rearm_at_boot(orch: &Orchestrator) {
    orch.fleet.await_restart_adoptions_loaded().await;
    let withdrawn = off_frame(|| withdraw_requests_of_ended_tasks(orch)).await;
    if withdrawn > 0 {
        log::info!("withdrew {withdrawn} unplaced check request(s) of ended tasks at boot");
    }
    let dbs = orch.db.all_dbs().await;
    let mut pending = Vec::new();
    for db in &dbs {
        let rows = match db
            .query_all(
                format!(
                    "SELECT {ROW_COLUMNS} FROM check_requests
                      WHERE state IN {OPEN_STATES} AND COALESCE(driven_by,?1)=?1"
                ),
                (this_runner(),),
                CheckRequestRow::from_row,
            )
            .await
        {
            Ok(rows) => rows,
            Err(error) => {
                log::error!("check requests cannot be re-armed at boot: {error}");
                continue;
            }
        };
        pending.extend(rows.into_iter().map(|row| (db, row)));
    }
    pending.sort_unstable_by(|(_, a), (_, b)| {
        (write_preparation(a), a.accepted_at_ms, &a.id).cmp(&(
            write_preparation(b),
            b.accepted_at_ms,
            &b.id,
        ))
    });
    for (db, row) in pending {
        rearm(orch, db, row).await;
    }
    for db in dbs {
        planned::rearm_deliveries(orch, &db).await;
    }
    withdraw_settled_request_adopters(orch).await;
    delivery::announce_cut_off_settlements(orch).await;
    super::write_wave::rearm_at_boot(orch).await;
    cairn_common::task::spawn(planned::compact_settled_backlog(orch.clone()));
}

async fn withdraw_settled_request_adopters(orch: &Orchestrator) {
    let adopters = orch.fleet.reloaded_request_adopters();
    if adopters.is_empty() {
        return;
    }
    let dbs = orch.db.all_dbs().await;
    for waiter in adopters {
        let mut settled = None;
        let mut keep = false;
        for db in &dbs {
            match load_request_by_id(db, &waiter.consumer_ref).await {
                Ok(Some(row)) if row.is_open() => keep = true,
                Ok(Some(row)) => settled = Some(row.state),
                Ok(None) => {}
                Err(error) => {
                    log::warn!(
                        "{error}; its adopted waiter on {} is kept",
                        waiter.request_id
                    );
                    keep = true;
                }
            }
        }
        if keep {
            continue;
        }
        let evidence = match settled {
            Some(state) => format!(
                "check request {} had already settled {state} when this runner booted",
                waiter.consumer_ref
            ),
            None => format!(
                "check request {} no longer exists when this runner booted",
                waiter.consumer_ref
            ),
        };
        log::info!(
            "withdrawing {} waiter of request {} attempt {}: {evidence}",
            waiter.consumer,
            waiter.request_id,
            waiter.attempt_id
        );
        withdraw_adopted(
            orch,
            &(waiter.request_id.clone(), waiter.attempt_id.clone()),
            &waiter.check_name,
            &waiter.consumer,
            &waiter.consumer_ref,
            &evidence,
        )
        .await;
    }
}

fn write_preparation(row: &CheckRequestRow) -> bool {
    row.cadence.as_deref() == Some("write") || row.consumer == "write"
}

#[doc(hidden)]
pub async fn rearm(orch: &Orchestrator, db: &Arc<LocalDb>, row: CheckRequestRow) {
    if driving(&row.id) {
        return;
    }
    if planned::rearm(orch, db, &row).await {
        return;
    }
    if let Some(reason) = &row.queued_replacement_reason {
        settle(
            orch,
            db,
            &row,
            CheckRequestAnswer::Cancelled {
                reason: reason.clone(),
            },
        )
        .await;
        return;
    }
    if let Some(by) = row.cancel_requested_by.clone() {
        if let Some(request_id) = &row.request_id {
            withdraw_lane(orch, request_id, CancelCause::Unrecorded);
        }
        settle(orch, db, &row, cancelled_answer(&row, &by)).await;
        return;
    }
    if row.observation_id.is_some() {
        match cairn_checks::run::result::recover_manual_check_result(
            orch,
            db.clone(),
            &row.project_id,
            &row.id,
        )
        .await
        {
            Ok(result) => {
                settle(
                    orch,
                    db,
                    &row,
                    CheckRequestAnswer::Complete {
                        result: Box::new(result),
                    },
                )
                .await;
                return;
            }
            Err(error) => log::warn!(
                "check request {} has a recorded observation it cannot read back ({error}); re-driving it",
                row.id
            ),
        }
    }
    if row.executor.is_none() && matches!(row.state.as_str(), "accepted" | "queued" | "running") {
        let owed = db
            .query_opt_text(
                "SELECT target_resolution FROM check_requests WHERE id=?1 AND target_resolution IS NOT NULL",
                (row.id.clone(),),
            )
            .await;
        if matches!(owed, Ok(Some(_)))
            && !matches!(
                request_has_durable_grant(&orch.db.local, &row.id).await,
                Ok(true)
            )
        {
            return;
        }
    }
    let claim = match &row.request_id {
        Some(request_id) => cairn_core_base::storage::check_lane_adoptions::latest_for_request(
            &orch.db.local,
            request_id,
        )
        .await
        .ok()
        .flatten(),
        None => None,
    };
    let claim = if let Some(claim) = claim {
        let expected = db
            .query_opt_text(
                "SELECT input_hash FROM check_requests WHERE id=?1",
                (row.id.clone(),),
            )
            .await;
        let item_index = claim
            .check_names
            .iter()
            .position(|suite| suite == &row.suite);
        let lane_hash = item_index.and_then(|index| claim.input_hashes.get(index));
        match expected {
            Ok(expected) => match item_index {
                Some(index)
                    if claim.project_id == row.project_id
                        && expected.is_some()
                        && expected.as_ref() == lane_hash =>
                {
                    Some((claim, index))
                }
                _ => {
                    let evidence = format!(
                        "Cannot adopt check lane {}: request input hash {}, lane input hash {}",
                        claim.request_id,
                        expected.as_deref().unwrap_or("unresolved"),
                        lane_hash.map(String::as_str).unwrap_or("unavailable"),
                    );
                    log::warn!("check request {}: {evidence}", row.id);
                    settle(
                        orch,
                        db,
                        &row,
                        CheckRequestAnswer::Lost {
                            evidence: evidence.clone(),
                        },
                    )
                    .await;
                    if item_index.is_some() {
                        withdraw_adopted(
                            orch,
                            &(claim.request_id.clone(), claim.attempt_id.clone()),
                            &row.suite,
                            &row.consumer,
                            &row.id,
                            &evidence,
                        )
                        .await;
                    }
                    return;
                }
            },
            Err(error) => {
                log::warn!(
                    "check request {}: could not verify adoption input: {error}",
                    row.id
                );
                return;
            }
        }
    } else {
        None
    };
    match claim {
        Some((claim, item_index))
            if matches!(
                claim.state.as_str(),
                "running" | "awaiting_adoption" | "joined"
            ) =>
        {
            let last = if claim.updated_ms > 0 {
                claim.updated_ms
            } else {
                claim.granted_at_ms
            };
            let waiting = format!(
                "running on {} since {}; no word from the executor since {}, waiting for it to report the item or for its link to be superseded",
                claim.machine,
                clock(claim.granted_at_ms),
                clock(last.max(row.updated_ms)),
            );
            let _ = cairn_db::storage::check_request_writes::write_check_request_change(
                db,
                format!(
                    "UPDATE check_requests SET state='running',executor=COALESCE(executor,?2),
                            waiting_to_learn=?3,attempt_id=?4,updated_ms=?5
                          WHERE id=?1 AND state IN {OPEN_STATES}"
                ),
                cairn_db::turso::params![
                    row.id.as_str(),
                    claim.machine.as_str(),
                    waiting,
                    claim.attempt_id.as_str(),
                    now_ms()
                ],
            )
            .await;
            spawn(
                orch,
                db.clone(),
                row.id.clone(),
                Drive::Adopt(Box::new(claim), item_index),
                false,
            );
        }
        Some((claim, _)) if claim.state == "lost" => {
            let evidence = claim
                .evidence
                .clone()
                .unwrap_or_else(|| "its lane was lost".into());
            let evidence = lost_evidence(&claim, &evidence);
            settle(orch, db, &row, CheckRequestAnswer::Lost { evidence }).await;
        }
        Some((claim, _)) if claim.state == "cancelled" => {
            let reason = claim
                .evidence
                .clone()
                .unwrap_or_else(|| format!("its lane on {} was cancelled", claim.machine));
            settle(orch, db, &row, CheckRequestAnswer::Cancelled { reason }).await;
        }
        _ if ![
            cairn_checks::run::batch::CheckConsumer::Requested,
            cairn_checks::run::batch::CheckConsumer::Write,
            cairn_checks::run::batch::CheckConsumer::TurnEnd,
            cairn_checks::run::batch::CheckConsumer::MainCadence,
        ]
        .iter()
        .any(|consumer| consumer.as_str() == row.consumer) =>
        {
            log::warn!(
                "check request {} has unsupported consumer {}; not redispatching it",
                row.id,
                row.consumer
            );
        }
        _ => spawn_driver(
            orch,
            db.clone(),
            row.id.clone(),
            None,
            write_preparation(&row),
        ),
    }
}

pub async fn request_answer(
    orch: &Orchestrator,
    db: Arc<LocalDb>,
    row: &CheckRequestRow,
) -> Result<CheckRequestAnswer, String> {
    let answer = request_answer_as_recorded(orch, db.clone(), row).await?;
    Ok(judged_answer(&db, &row.project_id, answer).await)
}

pub(crate) async fn judged_answer(
    db: &LocalDb,
    project_id: &str,
    answer: CheckRequestAnswer,
) -> CheckRequestAnswer {
    use cairn_checks::verdict::VerdictState;
    let CheckRequestAnswer::Complete { mut result } = answer else {
        return answer;
    };
    let judged = match result.observation_id.as_deref() {
        Some(id)
            if result.no_verdict.is_none()
                && result.placement_unmet.is_none()
                && crate::execution::lint_baseline::subtracts_base_findings(&result.check_name) =>
        {
            cairn_checks::verdict::observation_verdict_by_id(db, project_id, id)
                .await
                .inspect_err(|error| {
                    log::debug!("check request answer judged as recorded: {error}")
                })
                .ok()
                .flatten()
        }
        _ => None,
    };
    if let Some(verdict) = judged {
        (result.passed, result.verified, result.unverified_reason) = match verdict.state {
            VerdictState::Passed => (true, true, None),
            VerdictState::Failed => (false, false, None),
            VerdictState::Unverified => (true, false, verdict.reason),
        };
    }
    CheckRequestAnswer::Complete { result }
}

async fn request_answer_as_recorded(
    orch: &Orchestrator,
    db: Arc<LocalDb>,
    row: &CheckRequestRow,
) -> Result<CheckRequestAnswer, String> {
    if let Some(outcome) = &row.outcome_json {
        return serde_json::from_str(outcome)
            .map_err(|error| format!("decode check request {} answer: {error}", row.id));
    }
    if !row.is_open() {
        return Ok(CheckRequestAnswer::Failed {
            error: row
                .evidence
                .clone()
                .unwrap_or_else(|| format!("settled {} with no recorded answer", row.state)),
        });
    }
    if row.observation_id.is_some() || row.publication_id.is_some() {
        if let Ok(result) = cairn_checks::run::result::recover_manual_check_result(
            orch,
            db,
            &row.project_id,
            &row.id,
        )
        .await
        {
            return Ok(CheckRequestAnswer::Complete {
                result: Box::new(result),
            });
        }
    }
    let mut diagnostic = row.diagnostic.clone();
    if row.state == "running" {
        if let Some(request_id) = &row.request_id {
            let item_id = format!("{request_id}:check-0");
            let now = std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .map_or(0, |duration| {
                    duration.as_millis().min(u128::from(u64::MAX)) as u64
                });
            let snapshot = orch.fleet.snapshot();
            let evidence: Vec<_> = snapshot
                .executing_requests
                .iter()
                .filter(|attempt| {
                    attempt.request_id == *request_id || attempt.request_id == item_id
                })
                .filter_map(|attempt| {
                    attempt
                        .live_usage
                        .as_ref()
                        .and_then(|sample| sample.windows_quiet_description(now))
                        .map(|detail| format!("attempt {}: {detail}", attempt.attempt_id))
                })
                .collect();
            let windows = row.executor.as_ref().is_some_and(|machine| {
                orch.fleet.executor_health(now).iter().any(|executor| {
                    (executor.public_name == *machine || executor.identity.executor_id == *machine)
                        && executor.advertisement.capabilities.os == "windows"
                })
            });
            let detail = if evidence.is_empty() && windows {
                "quiet-tree evidence not reported (unknown, never zero); stall stop disabled on Windows: disk I/O unmeasured".to_string()
            } else {
                evidence.join("; ")
            };
            if !detail.is_empty() {
                diagnostic = Some(match diagnostic {
                    Some(progress) => format!("{progress}; {detail}"),
                    None => detail,
                });
            }
        }
    }
    let since = Some(row.state_since_ms.max(0) as u64);
    Ok(match row.state.as_str() {
        "accepted" => CheckRequestAnswer::Queued {
            diagnostic: diagnostic.unwrap_or_else(|| format!("resolving {}", row.suite)),
        },
        "queued" => CheckRequestAnswer::Parked {
            diagnostic: diagnostic
                .unwrap_or_else(|| "queued, waiting for a machine to accept it".into()),
            executor: row.pinned_executor.clone(),
            since_unix_ms: row.queued_at_ms.map(|ms| ms.max(0) as u64).or(since),
            held_by: row.held_by.clone(),
            held_since_unix_ms: row.held_at_ms.map(|ms| ms.max(0) as u64),
            refusals: (row.held_count > 0).then_some(row.held_count as u64),
        },
        _ => CheckRequestAnswer::Running {
            diagnostic: diagnostic.unwrap_or_else(|| match &row.executor {
                Some(machine) => format!("running on {machine}"),
                None => "running".into(),
            }),
            executor: row.executor.clone(),
            since_unix_ms: since,
            waiting_to_learn: row.waiting_to_learn.clone(),
        },
    })
}

const RUN_AFRESH: &str =
    "To run it afresh, file the request again with retry:true (`cairn check run --retry`).";

pub fn verdict_words(answer: &CheckRequestAnswer) -> String {
    use CheckRequestAnswer as A;
    match answer {
        A::Complete { result } => {
            let reference = result.observation_ref.as_deref().unwrap_or("not recorded");
            if let Some(unmet) = &result.placement_unmet {
                format!("no verdict for the requested placement: {unmet}")
            } else if let Some(no_verdict) = &result.no_verdict {
                if no_verdict.kind
                    == cairn_checks::failure::CheckFailureKind::UnknownExecutorName.as_str()
                {
                    no_verdict.cause.clone()
                } else {
                    format!("no verdict ({}): {}", no_verdict.kind, no_verdict.cause)
                }
            } else {
                let how = match &result.selection {
                    Some(selection) => format!("{}; {selection}", result.disposition),
                    None => result.disposition.clone(),
                };
                let afresh = if result.disposition == "cached" {
                    format!(". {RUN_AFRESH}")
                } else {
                    String::new()
                };
                if result.passed && !result.verified {
                    let reason = result
                        .unverified_reason
                        .as_deref()
                        .unwrap_or("no verdict witness");
                    format!("unverified \u{2014} {reason} ({how}), {reference}{afresh}")
                } else {
                    let verdict = if result.passed { "passed" } else { "failed" };
                    format!("recorded {verdict} ({how}), {reference}{afresh}")
                }
            }
        }
        A::Failed { error } => format!("failed without a verdict: {error}"),
        A::Cancelled { reason } => reason.clone(),
        A::Lost { evidence } => format!("lost, no verdict: {evidence}"),
        A::ConflictsWithBase { branch, paths, .. } if paths.is_empty() => {
            format!("no verdict: {branch} conflicts with its base")
        }
        A::ConflictsWithBase { branch, paths, .. } => format!(
            "no verdict: {branch} conflicts with its base in {}",
            paths.join(", ")
        ),
        A::RegenerationPending { branch, .. } => {
            format!("no verdict owed: {branch} awaits regeneration of conflicting paths")
        }
        A::Queued { diagnostic } | A::Running { diagnostic, .. } | A::Parked { diagnostic, .. } => {
            diagnostic.clone()
        }
    }
}

pub fn standing(row: &CheckRequestRow) -> String {
    render_standing(row, true)
}

pub fn detail_standing(row: &CheckRequestRow) -> String {
    render_standing(row, false)
}

fn render_standing(row: &CheckRequestRow, include_refusal: bool) -> String {
    match row.state.as_str() {
        "accepted" => format!("resolving its revision since {}", clock(row.accepted_at_ms)),
        "queued" => {
            if let Some(hold) = &row.compile_hold {
                return hold.line();
            }
            let mut words = format!(
                "queued since {}",
                clock(row.queued_at_ms.unwrap_or(row.state_since_ms))
            );
            if let Some(machine) = &row.pinned_executor {
                words.push_str(&format!(
                    ", pinned to [{machine}](cairn://executors/{machine})"
                ));
            }
            match &row.held_by {
                Some(held) if include_refusal => {
                    let refusals = match row.held_count {
                        n if n > 1 => format!("{n} refusals, "),
                        _ => String::new(),
                    };
                    words.push_str(&format!(
                        "; {refusals}latest at {}: {held}",
                        clock(row.held_at_ms.unwrap_or(row.updated_ms))
                    ));
                }
                Some(_) => {}
                None => {
                    if let Some(diagnostic) = &row.diagnostic {
                        words.push_str(&format!("; {diagnostic}"));
                    }
                }
            }
            words
        }
        "granted" | "running" => match (&row.waiting_to_learn, &row.executor) {
            (Some(waiting), _) => waiting.clone(),
            (None, Some(machine)) => {
                match row.diagnostic.as_deref().filter(|text| {
                        text.starts_with("running on ") || text.starts_with("joined ")
                    }) {
                        Some(diagnostic) => diagnostic.to_string(),
                        None => format!(
                            "running on [{machine}](cairn://executors/{machine}), slot pending since {}",
                            clock(row.state_since_ms)
                        ),
                    }
            }
            (None, None) => format!("running since {}", clock(row.state_since_ms)),
        },
        "recorded" => "recorded".into(),
        state => match &row.evidence {
            Some(evidence) => format!("{state}: {evidence}"),
            None => state.to_string(),
        },
    }
}

pub async fn request_value(
    orch: &Orchestrator,
    db: Arc<LocalDb>,
    project_key: &str,
    row: &CheckRequestRow,
) -> Result<serde_json::Value, String> {
    let capture = super::manual::recorded_request_capture(&db, &row.project_id, &row.id).await;
    let reuse_note = reuse_note(&db, &row.project_id, &row.id)
        .await
        .map(|(note, _)| note);
    let answer = request_answer(orch, db, row).await?;
    let uri = row.uri(project_key);
    Ok(serde_json::json!({
        "ok": true,
        "id": row.number,
        "uri": uri,
        "suite": row.suite,
        "state": row.state,
        "standing": standing(row),
        "requester": row.requester_ref,
        "revision": row.revision_spec,
        "commit": row.commit_sha,
        "capture": capture,
        "recordedElsewhere": reuse_note,
        "pinnedTo": row.pinned_executor,
        "waitFor": wait_line(&uri),
        "observation": answer,
    }))
}

#[cfg(any(test, feature = "test-utils"))]
#[doc(hidden)]
pub fn projected_seat_reason_for_test(
    lane: cairn_checks::status::lane::NodeCheckStatus,
) -> &'static str {
    seat::lane_reason(lane, None).code()
}

#[cfg(any(test, feature = "test-utils"))]
pub mod testing {
    use super::*;

    pub const NODE_URI: &str = "cairn://p/proj/7/1/builder";

    pub const SUBJECT_JOB: &str = "j";

    pub fn spec(suite: &str, revision: Option<&str>) -> CheckRequestSpec {
        CheckRequestSpec {
            consumer: cairn_checks::run::batch::CheckConsumer::Requested,
            cadence: Some("requested"),
            priority: cairn_common::wire_vocabulary::CellPriority::ReviewCheck,
            project_id: "p".into(),
            project_key: "proj".into(),
            suite: suite.into(),
            revision: revision.map(str::to_string),
            subject_job_id: SUBJECT_JOB.into(),
            placement: None,
            retry: false,
            requester_ref: NODE_URI.into(),
            requester_job_id: Some(SUBJECT_JOB.into()),
            selection: RequestedSelection::Related,
            paced_origin: false,
        }
    }

    pub fn file_requested_without_caller(
        orch: &Orchestrator,
        spec: CheckRequestSpec,
        suite: String,
    ) -> impl std::future::Future<Output = Result<FiledRequest, String>> + '_ {
        file_requested(orch, spec, suite, None)
    }

    pub async fn accept_filed_by_operator(
        db: &LocalDb,
        spec: &CheckRequestSpec,
        suite: &str,
        coordinate: &Coordinate,
        device_id: &str,
        filing_capture: Option<cairn_checks::contract::CheckCapture>,
    ) -> Result<Accepted, String> {
        let provenance = RequestCacheProvenance {
            caller: crate::runs::branch::RequestedCacheCaller::Operator {
                device_id: device_id.into(),
            },
            filing_capture,
        };
        accept_row(
            db,
            spec,
            suite,
            coordinate,
            None,
            None,
            false,
            Some(&provenance),
        )
        .await
    }

    pub async fn row(orch: &Orchestrator, id: &str) -> CheckRequestRow {
        load_request(&orch.db.local, "p", id)
            .await
            .unwrap()
            .unwrap()
    }

    pub async fn answer(orch: &Orchestrator, id: &str) -> serde_json::Value {
        let row = row(orch, id).await;
        serde_json::to_value(
            request_answer(orch, orch.db.local.clone(), &row)
                .await
                .unwrap(),
        )
        .unwrap()
    }

    pub async fn row_fixture() -> (tempfile::TempDir, Orchestrator) {
        let db = cairn_core_base::storage::migrated_test_db("check-request-rows.db").await;
        db.execute_script(
            "INSERT INTO workspaces(id,name,created_at,updated_at) VALUES('w','W',1,1);
             INSERT INTO projects(id,workspace_id,name,key,repo_path,created_at,updated_at)
               VALUES('p','w','P','proj','/unused',1,1),('q','w','Q','other','/unused',1,1);
             INSERT INTO jobs(id,project_id,status,created_at,updated_at) VALUES('j','p','running',1,1),('x','p','running',1,1);
             INSERT INTO check_result_observations(id,project_id,commit_sha,tree_hash,check_name,input_hash,environment_fingerprint,exit_code,verdict,complete,reusable,parser_version,result_schema_version,ran_at,duration_ms,cadence,output_tail,public_handle,verdict_result_json)
               VALUES('source','p','source-commit','source-tree','rust-tests','input','env',0,'passed',1,1,1,1,1,1,'manual','source output','source-public',
                 '{\"parser\":\"nextest\",\"complete\":true,\"selection\":\"fast\",\"passed\":9,\"failed\":0,\"skipped\":0,\"deferred\":3,\"failures\":[]}');",
        )
        .await
        .unwrap();
        let root = tempfile::tempdir().unwrap();
        let search = std::sync::Arc::new(
            cairn_core_base::storage::SearchIndex::open_or_create(root.path().join("search"))
                .unwrap(),
        );
        let orch = Orchestrator::builder(
            std::sync::Arc::new(cairn_core_base::db::DbState::new(
                std::sync::Arc::new(db),
                search,
            )),
            std::sync::Arc::new(
                cairn_core_base::services::testing::TestServicesBuilder::new().build(),
            ),
            root.path().to_path_buf(),
            crate::surface_testing::surface_ports(),
        )
        .build();
        (root, orch)
    }

    pub async fn put_payload(
        db: &cairn_core_base::storage::LocalDb,
        id: &str,
        slot: &'static str,
        value: &str,
    ) {
        use cairn_db::storage::check_request_payloads as payloads;
        let (id, value) = (id.to_string(), value.to_string());
        db.write(move |conn| {
            let (id, value) = (id.clone(), value.clone());
            Box::pin(async move {
                if slot == payloads::CONTEXT {
                    payloads::put_context(conn, &id, &value).await
                } else {
                    payloads::put(conn, &id, slot, &value).await
                }
            })
        })
        .await
        .unwrap();
    }

    pub async fn insert_request(orch: &Orchestrator, state: &str, set: &str) -> String {
        let id = uuid::Uuid::new_v4().to_string();
        orch.db
            .local
            .execute(
                "INSERT INTO check_requests(id,project_id,suite,subject_job_id,consumer,requester_ref,requester_job_id,
                    priority,state,accepted_at_ms,state_since_ms,updated_ms)
                 VALUES(?1,'p','rust-tests','j','requested','cairn://p/proj/7/1/builder','j','review_check',?2,1,1,1)",
                cairn_db::turso::params![id.as_str(), state],
            )
            .await
            .unwrap();
        if !set.is_empty() {
            orch.db
                .local
                .execute(
                    format!("UPDATE check_requests SET {set} WHERE id=?1"),
                    (id.clone(),),
                )
                .await
                .unwrap();
        }
        cairn_db::stored_status::jobs::seed_from_sources_for_test(&orch.db.local)
            .await
            .unwrap();
        id
    }

    pub fn commit(repo: &std::path::Path, files: &[(&str, &str)], message: &str) -> String {
        for (path, content) in files {
            let path = repo.join(path);
            std::fs::create_dir_all(path.parent().unwrap()).unwrap();
            std::fs::write(path, content).unwrap();
        }
        use cairn_core_base::jj::tests::{git, git_stdout};
        git(repo, &["add", "-A"]);
        git(repo, &["commit", "-q", "-m", message]);
        git_stdout(repo, &["rev-parse", "HEAD"])
    }

    pub fn passed_batch(
        request: &cairn_common::executor_protocol::CellRequest,
        header: &str,
        generation: u64,
    ) -> cairn_common::executor_protocol::CellOutcome {
        let item = cairn_common::executor_protocol::ProcessBatchItemOutcome {
            teardown: None,
            header: header.into(),
            body: String::new(),
            succeeded: true,
            suspended: false,
            images: Vec::new(),
            exit_code: Some(0),
            timed_out: false,
            started_at_unix_ms: 1,
            finished_at_unix_ms: 2,
            duration_ms: 1,
            peak_rss_bytes: None,
            cgroup_memory_peak_bytes: None,
            peak_process: None,
            cpu: None,
            granted_units: None,
            disk_delta_bytes: None,
            sandbox_denials: Vec::new(),
            tracked_modifications: None,
            environment_fingerprint: String::new(),
            verdict_platform: None,
            verdict_arch: None,
            toolchain_fingerprint: None,
            verdict_environment_hash: None,
            stop: None,
            build_jobs: None,
            unrecorded_cache_checkpoint: None,
            profile_refusal: None,
            withheld_login_provider: None,
            build_job_processes: None,
            operator_environment: None,
        };
        cairn_common::executor_protocol::CellOutcome::Completed {
            request_id: request.request_id.clone(),
            attempt_id: request.attempt_id.clone(),
            exit_code: Some(0),
            output: serde_json::to_string(&[item]).unwrap(),
            timed_out: false,
            metadata: cairn_common::executor_protocol::CellExecutionMeta {
                executor_protocol_version: None,
                commands_exited_at_unix_ms: None,
                warmth: None,
                load_context: None,
                executor_id: cairn_config::fleet::COLOCATED_EXECUTOR_ID.into(),
                executor_device_id: "local-device".into(),
                executor_connection_generation: generation,
                cell_id: "cell".into(),
                cell_epoch: 1,
                started_at_unix_ms: 1,
                finished_at_unix_ms: 2,
                duration_ms: Some(1),
                peak_rss_bytes: None,
                cgroup_memory_peak_bytes: None,
                peak_physical_footprint_bytes: None,
                peak_process: None,
                cpu: None,
                allocation: None,
                disk_delta_bytes: None,
                measurement_quality: None,
                environment_fingerprint: String::new(),
                verdict_platform: None,
                verdict_arch: None,
                verdict_environment_hash: None,
                sandbox: None,
                toolchain_fingerprint: None,
                containment: None,
                stop: None,
                cell_origin: None,
                checkout_commit: None,
                test_phase: None,
                build_job_processes: None,
                checkout_settlement: None,
            },
            mutation_delta: None,
            sandbox_denials: Vec::new(),
            tracked_modifications: None,
            node_scratch: None,
        }
    }
}
