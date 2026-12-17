//! Check requests: one durable row for every requested suite verdict.
//!
//! A check request is the same thing whoever asks: one suite on one revision,
//! optionally pinned to a machine or platform, with a requester. Its row in
//! `check_requests` is written when the request is accepted, before anything
//! is resolved, prepared or placed, and it is the only record of the request's
//! state: what it waits behind while queued, the machine running it, and the
//! answer it settled with. Nothing about a request lives only in memory.
//!
//! One driver moves a row through its life: `accepted` (resolving and
//! preparing its revision), `queued` (submitted to the fleet), `running` (a
//! machine claimed it), then a terminal state written exactly once under the
//! `state IN (open)` guard. A runner restart re-drives every row that was never
//! granted under the same id, and hands every granted one to the lane adoption
//! path; a granted row settles `lost` only on death evidence the runner holds
//! (its machine reported the item gone, or the machine was removed), never on a
//! restart or a timer alone.
//!
//! An agent files a request with `write cairn:~/checks` (or `cairn check run`,
//! which is that write), then either waits for it with `run waitFor
//! kind:"checks"` on the request's URI or ends its turn and is woken with the
//! outcome ([`delivery`]). Nothing is placed, charged or held on the
//! requester's behalf except the check itself.

use serde::{Deserialize, Serialize};
use std::collections::HashMap;
use std::sync::{Arc, LazyLock, Mutex};

use crate::execution::check_placement::CheckPlacementOverride;
use crate::orchestrator::Orchestrator;
use cairn_common::executor_protocol::{CheckSelectorSource, ExecutorSelector};
use cairn_core_base::storage::{LocalDb, RowExt};
use cairn_platform::stack::off_frame;

use super::{ManualCheckError, ManualCheckProgressUpdate, ManualCheckRevision};
pub use crate::execution::selection::RequestedSelection;

mod answered;
mod delivery;
mod merge_queue;
mod planned;
pub(super) mod seat;
mod supersession;
pub use answered::reuse_note;
pub(crate) use answered::{note_at_resolution, observation_recorded, NOT_PLACED_BOUND_MS};
pub(crate) use delivery::Unplaced;
pub(crate) use delivery::REQUESTED_CADENCE;
pub use delivery::{request_at, watch_request, AddressedRequest, RequestWatch};
pub use merge_queue::{
    abort_merge_queue_batch, cell_key as merge_queue_cell_key, file_merge_queue_exact_base,
    lane_request_id, merge_queue_pool_ready, reconcile_merge_queue_batch, submit_merge_queue_batch,
    ExactBaseFiling, MergeQueueBatchSubmission, MergeQueueIsolation, MergeQueueLaneStatus,
    MergeQueueRowLane, SealedLane, EXACT_BASE_ATTEMPTS,
};
#[cfg(test)]
pub(crate) use planned::install_granted_write_for_test;
pub(crate) use planned::{
    file_planned_check_request, finalize_planned_check_request, load_planned_fold, planned_filing,
    record_planned_fold, retire_settled_requests, supersede_planned_check_request, WriteLanePhase,
};

pub enum CheckRequestInput {
    Requested(Box<CheckRequestSpec>),
    Planned {
        key: String,
        request: Box<super::PlannedCheckRequest>,
        phase: WriteLanePhase,
    },
}
impl From<CheckRequestSpec> for CheckRequestInput {
    fn from(spec: CheckRequestSpec) -> Self {
        Self::Requested(Box::new(spec))
    }
}

/// The states a request can still leave.
pub(crate) const OPEN_STATES: &str = "('accepted','queued','granted','running')";

const ROW_COLUMNS: &str = "id,project_id,suite,revision_spec,subject_job_id,selector_json,retry,consumer,
    requester_ref,requester_job_id,state,commit_sha,request_id,executor,diagnostic,held_by,held_at_ms,
    held_count,pinned_executor,waiting_to_learn,observation_id,outcome_json,evidence,cancel_requested_by,
    accepted_at_ms,queued_at_ms,state_since_ms,updated_ms,publication_id,cadence,number,selection,filing_sha,queued_replacement_reason,seat,seat_reason,
    merge_queue_batch_id,merge_queue_lane,merge_queue_recovery,merge_queue_isolation";

// SELECTs that append extra fields start after the row decoder's last column.
const SEAT_REASON_COLUMN: usize = 35;
const MERGE_QUEUE_ISOLATION_COLUMN: usize = 39;
const ROW_COLUMN_COUNT: usize = MERGE_QUEUE_ISOLATION_COLUMN + 1;

/// This runner's identity on the rows it drives, the one the team admission
/// authority leases ordinary work to.
pub(crate) fn this_runner() -> String {
    std::env::var("CAIRN_RUNNER_ID").unwrap_or_else(|_| "local-runner".into())
}

/// One `check_requests` row.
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
    pub(super) queued_replacement_reason: Option<String>,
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
    /// The explicit cadence that filed this request.
    pub cadence: Option<String>,
    /// The number it took within its project when it was filed: its address.
    pub number: u64,
    /// How much of the suite it asked for.
    pub selection: RequestedSelection,
    pub seat: Option<String>,
    pub seat_reason: Option<String>,
    /// The merge-queue batch and lane this request is, when it is one.
    pub merge_queue: Option<MergeQueueRowLane>,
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
            merge_queue: MergeQueueRowLane::from_columns(
                row.opt_text(36)?,
                row.opt_text(37)?,
                row.opt_i64(38)?,
                row.opt_text(MERGE_QUEUE_ISOLATION_COLUMN)?,
            ),
        })
    }

    /// The request's canonical address.
    pub fn uri(&self, project_key: &str) -> String {
        request_uri(project_key, self.number)
    }

    pub fn is_open(&self) -> bool {
        is_open_state(&self.state)
    }

    /// Since when no machine has held this request, or `None` while one
    /// does (or it has settled). `state_since_ms` moves on every state change,
    /// so a lane that ran and returned the request to the queue restarts this
    /// clock: only time with no lane running counts. Time spent resolving the
    /// revision before the request first queued is not counted once it queues.
    pub(crate) fn unplaced_since_ms(&self) -> Option<i64> {
        matches!(self.state.as_str(), "accepted" | "queued").then_some(self.state_since_ms)
    }

    /// Why the request is waiting, one clause per machine or reason, in the
    /// words of its own record: the latest refusal account its placement
    /// wrote, or its progress diagnostic before any machine refused it.
    pub(crate) fn placement_reasons(&self) -> Vec<String> {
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

    /// The placement decision recorded for an explicitly requested check.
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

    /// The placement the request asked for, if any.
    pub(crate) fn placement(&self) -> Option<CheckPlacementOverride> {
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

/// A check request's answer as its readers are shown it: where a pending
/// request stands, or the answer it settled with. The serialized form is the
/// `observation` every client of `cairn check` has read since the manual
/// producer existed, with `cancelled` and `lost` added.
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
        /// What a lane adopted across a restart is waiting to learn before it
        /// can settle, when nothing has been heard from its machine since.
        #[serde(skip_serializing_if = "Option::is_none", default)]
        waiting_to_learn: Option<String>,
    },
    Parked {
        diagnostic: String,
        #[serde(skip_serializing_if = "Option::is_none", default)]
        executor: Option<String>,
        #[serde(skip_serializing_if = "Option::is_none", default)]
        since_unix_ms: Option<u64>,
        /// The machine's latest refusal, verbatim, and how many it has made.
        #[serde(skip_serializing_if = "Option::is_none", default)]
        held_by: Option<String>,
        #[serde(skip_serializing_if = "Option::is_none", default)]
        held_since_unix_ms: Option<u64>,
        #[serde(skip_serializing_if = "Option::is_none", default)]
        refusals: Option<u64>,
    },
    Complete {
        result: Box<crate::execution::checks::ManualConfiguredCheckResult>,
    },
    ConflictsWithBase {
        branch: String,
        head: String,
        base_branch: String,
        base_commit: String,
        paths: Vec<String>,
    },
    /// The branch conflicts with its base only in declared regenerable
    /// paths: its owner's replay takes the branch's bytes and regenerates
    /// them, so no verdict is owed at this head.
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
    /// Withdrawn or stopped by someone with the authority to: never a verdict.
    Cancelled {
        reason: String,
    },
    /// The lane it was running on is gone, on the evidence named.
    Lost {
        evidence: String,
    },
}

impl CheckRequestAnswer {
    /// The answer a settled row recorded, when it recorded one.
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

/// What a requester asks for.
#[derive(Debug, Clone)]
pub struct CheckRequestSpec {
    pub consumer: super::CheckConsumer,
    pub priority: cairn_common::wire_vocabulary::CellPriority,
    pub project_id: String,
    pub project_key: String,
    pub suite: String,
    /// What `--branch` named, or `None` for the subject job's own head.
    pub revision: Option<String>,
    /// The job whose head (or project) the request resolves against.
    pub subject_job_id: String,
    pub placement: Option<CheckPlacementOverride>,
    pub retry: bool,
    /// The authenticated principal that asked: a node URI or `operator`.
    pub requester_ref: String,
    pub requester_job_id: Option<String>,
    /// Explicit filing cadence: write, main_cadence, handoff, carried, or requested.
    /// Requester labels are attribution only, never cadence authority.
    pub cadence: Option<&'static str>,
    /// How much of the suite to run: the change's related selection by
    /// default, the whole suite only when named (tenet 1498).
    pub selection: RequestedSelection,
    /// The filer's run serves a paced turn (`execution::pacing`): stored on
    /// the row as `paced_origin`, so the request never seats above deferred,
    /// on first drive or any re-drive.
    pub paced_origin: bool,
}

/// A filed request, as its requester is answered.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FiledRequest {
    pub id: String,
    pub uri: String,
    pub suite: String,
    /// An identical open request already existed and this is it.
    pub joined: bool,
    /// What filing already knows the request will do to a managed branch:
    /// one clause saying it is behind its base and its head will move
    /// ([`pending_carry`]). `None` when nothing will be carried.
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

/// The canonical address of a check request, by its number.
pub fn request_uri(project_key: &str, number: u64) -> String {
    cairn_uri::build_project_check_request_uri(project_key, number)
}

/// The exact `run` item that waits for a request to settle with its verdict.
pub fn wait_line(uri: &str) -> String {
    format!("run({{commands:[{{waitFor:{{kind:\"checks\",ref:\"{uri}\",on:\"verdict\"}}}}]}})")
}

fn now_ms() -> i64 {
    chrono::Utc::now().timestamp_millis()
}

/// The database a project's requests live in.
pub async fn request_db(orch: &Orchestrator, project_id: &str) -> Result<Arc<LocalDb>, String> {
    cairn_core_base::routing::owning_db_for_project(&orch.db, project_id)
        .await
        .map_err(|error| error.to_string())
}

/// Whether a request in `state` can still be granted or answered: the
/// [`OPEN_STATES`] set.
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

/// The request an address segment names: its number within the project, or a
/// legacy storage id, which `legacy` reports so the reply can name the
/// mapping.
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

/// The open request whose lane the fleet knows by `fleet_request`, if one is.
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

async fn load_request_by_id(db: &LocalDb, id: &str) -> Result<Option<CheckRequestRow>, String> {
    db.query_opt(
        format!("SELECT {ROW_COLUMNS} FROM check_requests WHERE id=?1"),
        (id.to_string(),),
        CheckRequestRow::from_row,
    )
    .await
    .map_err(|error| format!("read check request {id}: {error}"))
}

/// The requests a node filed, open first, then the most recently settled,
/// from whichever database (private or a team replica) holds them.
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

/// The requests a job filed that are still open, oldest first. This is the
/// one answer to "what does `<job>/checks/requests` hold": its read renders
/// it and a `checks` wait `on:"settled"` at that address arms on it, so the
/// two cannot disagree about what is open.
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

/// Up to `limit` of the requests `requester_job_id` filed that were open at
/// `since_ms`, oldest first: accepted by then, and still open or settled since
/// (`state_since_ms` is when a settled request reached its final state).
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

/// The requests one cadence filed for a job, newest first: what that cadence
/// reads back to know which head each suite last ran on.
pub(crate) async fn requests_of_cadence(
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

/// The open handoff and carried-head requests for one issue's jobs.
/// Other cadences retain their own cancellation and wave-completion owners.
pub(crate) async fn open_cadence_requests_of_issue(
    db: &LocalDb,
    issue_id: &str,
) -> Result<Vec<CheckRequestRow>, String> {
    db.query_all(
        format!(
            "SELECT {ROW_COLUMNS} FROM check_requests
              WHERE state IN {OPEN_STATES} AND cadence IN ('handoff','carried')
                AND requester_job_id IN (SELECT id FROM jobs WHERE issue_id=?1)"
        ),
        (issue_id.to_string(),),
        CheckRequestRow::from_row,
    )
    .await
    .map_err(|error| format!("read the open requests of issue {issue_id}: {error}"))
}

/// Open requests this runner drives that are pinned to a machine, oldest
/// first, each with the database it lives in: what waits on the runner for
/// that machine, which the machine's own queue never shows.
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

// --- filing ----------------------------------------------------------------

/// File one check request: the single seam every requester calls.
///
/// The revision is fixed first ([`accepted_revision`]), so a name that
/// resolves to nothing is refused before any row exists, and the commit an
/// exact request judges is on the row from the start. A managed revision (a
/// named managed branch, or the job's own managed branch) is prepared once, by
/// the driver, which then writes the commit that preparation produced. An open request from the
/// same requester for the same suite, revision, placement and commit is
/// returned instead of a second one.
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
    let suite = spec.suite.trim().to_string();
    if suite.is_empty() {
        return Err("configured suite name must not be empty".into());
    }
    if supersession::eligible(&spec) {
        // Keep acceptance, fleet arbitration and driver startup together even
        // if the filing transport drops its caller.
        let orch = orch.clone();
        return cairn_common::task::to_completion(off_frame(move || async move {
            let _guard = supersession::filing_guard(&spec).await;
            off_frame(|| file_requested(&orch, spec, suite)).await
        }))
        .await;
    }
    off_frame(|| file_requested(orch, spec, suite)).await
}

async fn file_requested(
    orch: &Orchestrator,
    spec: CheckRequestSpec,
    suite: String,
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
    // An explicit revision that is the filer's own head as it files is a
    // request about its head, which a later head's verdict can answer
    // (`answered`). Recorded beside the capture; it changes neither the
    // capture nor supersession, which stay keyed by the named revision.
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
    let accepted = off_frame(|| {
        accept_row(
            &db,
            &spec,
            &suite,
            &coordinate,
            None,
            None,
            filed_at_own_head,
            None,
        )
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
    if !accepted.joined {
        spawn_driver(orch, db, accepted.id.clone(), Some(revision));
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

/// Check explicit pins against the definition visible at filing, without
/// preparing (and possibly moving) a managed branch. The driver still checks
/// placement against the definition at the commit it actually captures.
async fn validate_filing_placement(
    orch: &Orchestrator,
    db: &LocalDb,
    spec: &CheckRequestSpec,
    suite: &str,
    revision: &ManualCheckRevision,
) -> Result<(), String> {
    use crate::runs::branch::RevisionAuthority;
    // A name the fleet has never enrolled is refused whatever the pin's source:
    // filed, it would only reach the lane as a configuration warning the
    // suite's own configuration never earned.
    if let Some(refusal) = spec.placement.as_ref().and_then(|pin| {
        crate::execution::check_placement::unknown_request_pin(pin, |name| {
            orch.fleet.unknown_executor_name_diagnostic(name)
        })
    }) {
        return Err(format!("Nothing was filed: {refusal}"));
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
                    super::CommitChecksContractError::Missing
                    | super::CommitChecksContractError::NoChecks,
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
            |name| orch.fleet.executor_os_named(name),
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
        // The target's definition is inherited when the branch has not
        // changed this suite. Keep branch-only alternatives visible as well.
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
        // Neither side alone describes the carried definition. Don't
        // publish a request already ruled out by either changed definition.
        validate(&target)?;
    }
    Ok(())
}

/// How many commits [`pending_carry`] counts, and how long it may read.
const CARRY_COUNT_CAP: usize = 1000;
const CARRY_READ_LIMIT: std::time::Duration = std::time::Duration::from_secs(2);

/// What a request on a managed branch will do to that branch, as far as filing
/// can tell: a branch behind its declared base is carried onto it by the
/// driver's capture, so its head moves. Only the capture knows the head it
/// moves to; filing knows the branch is behind. `None` when the revision names
/// no managed branch, the branch already contains its base, or the read fails:
/// a filing reply never waits on this.
pub(crate) async fn pending_carry(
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
    use crate::runs::branch::RevisionAuthority;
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
        Ok(true) => "a review wave is active on this head. On an unchanged replay its unfinished lanes keep running against the original head; on a changed replay the wave is superseded and cancellation is requested. Those lanes do not directly answer for the new head",
        Ok(false) => "no review wave is active on this head",
        Err(_) => "could not tell whether a review wave is active on this head",
    };
    Some(format!(
        "its branch `{branch}` is {behind} {commits} behind `{base}`, so the check judges it \
         carried onto `{base}` and the branch head will move; {wave}"
    ))
}

/// The revision a request judges, as acceptance fixes it, and the coordinate
/// its row is keyed by: what `--branch` names, or the subject job's own head.
///
/// A job that owns a managed branch has its own head judged as that managed
/// revision: the driver's one capture carries the branch onto its declared
/// base, and the commit that capture produced is written to the row, so a
/// re-drive after a restart judges exactly that commit (see
/// [`revision_for_redrive`]). The head the request was filed at only keys it:
/// a filing at a later head is a request of its own. A job with no branch of
/// its own works directly on its base, which it does not manage, so its head
/// is captured exactly as it stands now.
///
/// A thread's jobs own no branch, so a request on one of them that names no
/// revision names nothing to judge. That is refused here, before any row
/// exists, rather than accepted and failed by the driver.
pub(crate) async fn accepted_revision(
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
            // Any other unreadable head is the driver's to report, which it
            // does against the head it then finds.
            Err(_) => ManualCheckRevision::OwnHead,
        },
    };
    let coordinate = match &revision {
        ManualCheckRevision::Captured(captured) => Coordinate::Commit(captured.commit_id.clone()),
        _ => Coordinate::Unresolved,
    };
    Ok((revision, coordinate))
}

/// Whether a job's own head is a branch it manages, by the same reading the
/// driver's capture of [`ManualCheckRevision::OwnHead`] decides it with.
async fn owns_managed_branch(orch: &Orchestrator, job_id: &str) -> Result<bool, String> {
    let db = cairn_core_base::routing::owning_db_for_job(&orch.db, job_id)
        .await
        .map_err(|error| error.to_string())?;
    Ok(super::manual::load_manual_job_row(&db, job_id)
        .await?
        .branch
        .is_some())
}

/// Why a check request from a thread that names no revision is refused: only
/// when no base branch could be read to stand in for it (the agent path files
/// one on the base, see `dispatch::checks`).
pub const THREAD_REQUEST_NEEDS_A_REVISION: &str = "Nothing was filed: a thread has no \
     branch of its own, so a check request filed from one has no head to judge and must name \
     the revision it is about. Add revision to the payload, a branch name (`main`), a commit id, \
     or a node URI (`cairn://p/PROJECT/ISSUE/EXEC/NODE`): \
     {suite:\"<suite>\", revision:\"main\"}. From a shell: \
     `cairn check run <suite> --branch <revision>`.";

/// What an accepted request is about, as far as acceptance can tell.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Coordinate {
    /// The commit it judges, captured at acceptance.
    Commit(String),
    /// The job's own managed head it was filed at. It keys the request; the
    /// commit it judges is the one the driver's preparation produces.
    FiledAt(String),
    /// A named managed branch, resolved when the driver prepares it.
    Unresolved,
}

pub struct Accepted {
    pub id: String,
    /// The number the row took when it was inserted: its address.
    pub number: u64,
    pub joined: bool,
}

/// The accepted (or joined) row, with the number its insert stamped on it.
async fn accepted(db: &LocalDb, id: String, joined: bool) -> Result<Accepted, String> {
    use cairn_db::storage::address_numbers::{number_of, Numbered};
    let number = number_of(db, Numbered::CheckRequest, None, &id)
        .await?
        .ok_or_else(|| format!("check request {id} has no number"))?;
    Ok(Accepted { id, number, joined })
}

/// The identity an open request is joined by. Two filings that differ in any
/// part of it, including the commit they are about, are two requests.
pub(crate) fn open_key(spec: &CheckRequestSpec, suite: &str, coordinate: &Coordinate) -> String {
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

/// Insert the request, or join the open one with the same identity. One
/// statement decides which: the unique `open_key` makes two racing filings
/// one row, and a settled row has released its key.
pub async fn accept(
    db: &LocalDb,
    spec: &CheckRequestSpec,
    suite: &str,
    coordinate: &Coordinate,
) -> Result<Accepted, String> {
    accept_row(db, spec, suite, coordinate, None, None, false, None).await
}

/// [`accept`], for a planned lane: the row also takes its immutable
/// `context`, and the transport payload its context refers to is attached to
/// the row in the transaction that inserts it. A filing that joins an existing
/// row attaches nothing; that row keeps the transport it was filed with.
async fn accept_with_context(
    db: &LocalDb,
    spec: &CheckRequestSpec,
    suite: &str,
    coordinate: &Coordinate,
    stable_id: Option<&str>,
    context: Option<(&str, &cairn_db::storage::check_transports::TransportPayload)>,
) -> Result<Accepted, String> {
    accept_row(db, spec, suite, coordinate, stable_id, context, false, None).await
}

/// The one insert-or-join behind [`accept`] and [`accept_with_context`].
/// `filed_at_own_head` and a merge-queue lane's facts are written by the
/// insert itself, so the row is never visible without them, and a filing that
/// joins an open row leaves the original filing's values as they were.
#[allow(clippy::too_many_arguments)]
async fn accept_row(
    db: &LocalDb,
    spec: &CheckRequestSpec,
    suite: &str,
    coordinate: &Coordinate,
    stable_id: Option<&str>,
    context: Option<(&str, &cairn_db::storage::check_transports::TransportPayload)>,
    filed_at_own_head: bool,
    merge_queue: Option<&MergeQueueRowLane>,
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
    let key = stable_id
        .map(|id| format!("planned:{id}"))
        .unwrap_or_else(|| open_key(spec, suite, coordinate));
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
    // The open row can settle between a refused insert and the read of its
    // id, which frees the key; the next insert then takes it.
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
            context.map(str::to_string),
            spec.cadence,
            spec.selection.stored(),
            filing_sha.clone(),
            i64::from(filed_at_own_head),
            i64::from(spec.paced_origin),
            merge_queue.map(|lane| lane.batch_id.clone()),
            merge_queue.map(|lane| lane.lane.clone()),
            merge_queue.map(|lane| i64::from(lane.recovery)),
            merge_queue.map(|lane| lane.isolation.as_str()),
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
        let inserted = db
            .write(move |conn| {
                let (values, requester) = (values.clone(), requester.clone());
                let (project_id, id, transport) = owner.clone();
                let open_key = open_key.clone();
                let filing_sha = accepted_filing_sha.clone();
                Box::pin(async move {
                    let inserted = conn
                        .execute(
                            "INSERT INTO check_requests(id,project_id,suite,revision_spec,subject_job_id,selector_json,retry,
                                consumer,requester_ref,requester_job_id,priority,state,commit_sha,pinned_executor,
                                open_key,driven_by,accepted_at_ms,state_since_ms,updated_ms,context_json,cadence,selection,filing_sha,
                                filed_at_own_head,paced_origin,merge_queue_batch_id,merge_queue_lane,merge_queue_recovery,
                                merge_queue_isolation)
                             VALUES(?1,?2,?3,?4,?5,?6,?7,?15,?8,?9,?16,'accepted',?10,?11,?12,?13,?14,?14,?14,?17,?18,?19,?20,?21,?22,
                                ?23,?24,?25,?26)
                             ON CONFLICT DO NOTHING",
                            values,
                        )
                        .await?;
                    // A requester in another database is not counted, as before.
                    if let (true, Some(job)) = (inserted > 0, requester.as_deref()) {
                        let _ = cairn_db::stored_status::jobs::add_open_check_requests(conn, job, 1)
                            .await?;
                    }
                    if let (true, Some(transport)) = (inserted > 0, transport.as_ref()) {
                        attach_transport(conn, &project_id, &id, transport).await?;
                    }
                    // Ordinary or operator demand joining an open request a
                    // paced run filed makes it ordinary; paced demand joining
                    // an ordinary request never demotes it.
                    if inserted == 0 && !paced_origin {
                        conn.execute(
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

/// Hold a newly inserted request's launch transport, inside the transaction
/// that inserted it. An edge already under this id belongs to a row that is
/// gone (only a cascade deletes one without releasing it) and goes first.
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

// --- the driver --------------------------------------------------------------

/// The live driver of each open request, so a restart re-arm or a cancel
/// never starts a second one beside it. Only a guard: the row is the state.
static DRIVERS: LazyLock<Mutex<HashMap<String, tokio::task::AbortHandle>>> =
    LazyLock::new(|| Mutex::new(HashMap::new()));

/// Settlements, so a wait on a request learns of one without polling.
static SETTLED: LazyLock<tokio::sync::watch::Sender<u64>> =
    LazyLock::new(|| tokio::sync::watch::channel(0).0);

/// A receiver that changes whenever any request settles.
pub fn subscribe_settlements() -> tokio::sync::watch::Receiver<u64> {
    SETTLED.subscribe()
}

fn driving(id: &str) -> bool {
    DRIVERS.lock().unwrap().contains_key(id)
}

/// A runner restart, as far as one request's driver knows: the task that was
/// driving it is gone with the process that ran it.
#[cfg(test)]
pub(crate) fn forget_driver_for_test(id: &str) {
    if let Some(driver) = DRIVERS.lock().unwrap().remove(id) {
        driver.abort();
    }
}

#[cfg(test)]
pub(crate) fn driving_for_test(id: &str) -> bool {
    driving(id)
}

enum Drive {
    Planned(Option<Box<super::PlannedCheckRequest>>),
    /// Resolve the revision, submit, and record.
    Fresh(Option<ManualCheckRevision>),
    /// Re-bind to a lane an earlier runner granted.
    Adopt(Box<cairn_core_base::storage::check_lane_adoptions::Claim>),
    /// Run a merge-queue lane at its candidate ([`merge_queue::drive`]).
    MergeQueue,
}

fn spawn_driver(
    orch: &Orchestrator,
    db: Arc<LocalDb>,
    id: String,
    revision: Option<ManualCheckRevision>,
) {
    spawn(orch, db, id, Drive::Fresh(revision));
}

/// Start the one driver of a request, against the database its row lives in
/// (the private one, or its project's team replica).
fn spawn(orch: &Orchestrator, db: Arc<LocalDb>, id: String, drive: Drive) {
    let mut drivers = DRIVERS.lock().unwrap();
    if drivers.contains_key(&id) {
        return;
    }
    let (start, started) = tokio::sync::oneshot::channel::<()>();
    let task_orch = orch.clone();
    let task_id = id.clone();
    let task = cairn_common::task::spawn(async move {
        let _ = started.await;
        match drive {
            Drive::Planned(live) => {
                off_frame(|| planned::drive(&task_orch, db, &task_id, live)).await
            }
            Drive::Fresh(revision) => {
                off_frame(|| drive_fresh(&task_orch, db, &task_id, revision)).await
            }
            Drive::Adopt(claim) => {
                off_frame(|| drive_adopted(&task_orch, db, &task_id, *claim)).await
            }
            Drive::MergeQueue => off_frame(|| merge_queue::drive(&task_orch, db, &task_id)).await,
        }
        DRIVERS.lock().unwrap().remove(&task_id);
    });
    drivers.insert(id, task.abort_handle());
    drop(drivers);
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

/// The revision a re-driven request judges: the commit it was accepted at or
/// already resolved to (for a managed revision, the commit its preparation
/// produced), so a head that moved on while the runner was down is never judged
/// in its place. Only a request whose driver never reached its capture
/// captures again.
async fn revision_for_redrive(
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

/// Settle a driver's request with what its lane produced, unless this runner's
/// stop cut the lane short. A lane left running on its machine keeps the
/// request open and `running`, and the next runner adopts the lane and settles
/// it with what that lane produces. A lane the stop ended before it judged
/// anything keeps the request open too, for the next boot to re-drive under
/// the same id. A cancel someone asked for still settles.
async fn conclude(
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
    // A verdict with this request's own key landed while it queued, and its
    // offer was withdrawn for it (`answered`): that verdict is the answer, not
    // whatever the withdrawn lane reported.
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

/// Keep a request whose lane this runner's stop ended before it produced a
/// verdict open, with its id, commit and acceptance time, for the next boot's
/// re-arm to drive again. A row that had been granted goes back to `queued`:
/// the lane it was granted is gone, and no claim survives it.
///
/// A cancel someone asked for still settles, read from the stored row at this
/// moment rather than from the row the driver began with: the cancel handler
/// leaves a request with a live driver for that driver to settle.
pub(super) async fn leave_for_next_boot(orch: &Orchestrator, db: &LocalDb, id: &str) {
    let written = db
        .execute(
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
    left: &crate::fleet::LeftRunningAttempt,
) {
    let waiting = format!(
        "left running on {} when its runner stopped at {}; the next runner adopts the lane and settles with what it produces",
        left.machine,
        clock(left.stopped_at_ms as i64),
    );
    let written = db
        .execute(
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

async fn drive_fresh(
    orch: &Orchestrator,
    db: Arc<LocalDb>,
    id: &str,
    revision: Option<ManualCheckRevision>,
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
    // The seat is judged on the commit the capture fixes and recorded with it
    // (tenet 1530); only what the revision itself settles is read here.
    let judge = if row.cadence.as_deref() == Some(REQUESTED_CADENCE) {
        Some(off_frame(|| seat::judge_for(orch, &row, &revision, redrive)).await)
    } else {
        None
    };
    let seat = match &judge {
        Some(judge) => super::ManualSeat::Requested(judge),
        None => super::ManualSeat::Chosen(crate::fleet::seat::CheckSeat::Ordinary),
    };
    let (progress, writer) = progress_writer(orch, db.clone(), id.to_string());
    let result = off_frame(|| {
        super::run_manual_configured_check_with_progress(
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
                    // Only a check someone explicitly asked for: a handoff lane
                    // compares its own lane key's failures, so it always runs.
                    answer_from_record: !row.retry && row.cadence.as_deref() == Some("requested"),
                }),
                seat,
            },
            progress,
        )
    })
    .await;
    // Every progress write lands before the settlement, so a late `running`
    // never overwrites a terminal state (the guard refuses it anyway).
    let _ = writer.await;
    let answer = match result {
        Ok(result) => CheckRequestAnswer::Complete {
            result: Box::new(result),
        },
        // Whoever closed the request settled it.
        Err(ManualCheckError::RequestClosed) => return,
        Err(error) => answer_from_error(error),
    };
    off_frame(|| conclude(orch, &db, id, row, answer)).await;
}

/// Re-bind a request to the lane an earlier runner granted it, and settle with
/// what that lane produces. The fleet decides loss: a machine whose first
/// report omits the item, or that is removed, settles the claim `lost`, and
/// the request carries that evidence. Until then the row stays `running`.
async fn drive_adopted(
    orch: &Orchestrator,
    db: Arc<LocalDb>,
    id: &str,
    claim: cairn_core_base::storage::check_lane_adoptions::Claim,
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
    let result = super::execute_adopted_check_item(orch, lane_db, &claim, 0).await;
    let mut delivered = false;
    let answer = match result {
        Ok(result) => {
            // A reloaded lane's recorder leaves delivery to its adopter: this
            // request's waiter is delivered here, which is what lets the
            // machine release the result it retained.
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
    // A request that settled without delivering is no longer its lane's
    // adopter; until its waiter says so, the lane stays owned and its machine
    // keeps the result unacknowledged. A row still open (left running for the
    // next runner) keeps its waiter.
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

/// Withdraw one request's waiter on an adopted lane, retrying a transient
/// store failure as delivery does.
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
                tokio::time::sleep(crate::fleet::RETAINED_RESULT_RETRY).await;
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
                tokio::time::sleep(crate::fleet::RETAINED_RESULT_RETRY).await;
            }
        }
    }
}

/// A lost lane's evidence, naming its machine and its last sign of life.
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

/// The longest a waiting request's stored diagnostic may go without a rewrite
/// when nothing a reader acts on has changed. Every placement pass that
/// re-rejects a waiting request reports a diagnostic whose text embeds the pass
/// time, so left alone each request rewrites its row at the pass rate. While a
/// request waits, its row's diagnostic can therefore be this stale.
pub(crate) const PROGRESS_DIAGNOSTIC_INTERVAL: std::time::Duration =
    std::time::Duration::from_secs(20);

/// What a reader of the row acts on: a change in any of these is written at
/// once; a change in only the diagnostic text waits for the interval.
#[derive(Clone, PartialEq, Eq)]
struct ProgressKey {
    state: Option<&'static str>,
    executor: Option<String>,
    held_by: Option<String>,
    request_id: Option<String>,
}

impl ProgressKey {
    /// A bare board state (`progress_state` of `None`) keeps the state the
    /// request last reported, so it does not read as a state change.
    fn of(update: &ManualCheckProgressUpdate, previous: Option<&ProgressKey>) -> Self {
        ProgressKey {
            state: progress_state(update).or(previous.and_then(|key| key.state)),
            executor: update.executor.clone(),
            held_by: update.held_by.clone(),
            request_id: update.request_id.clone(),
        }
    }
}

/// One writer per request, in order, so progress writes never race each other
/// or the settlement that follows them: the caller awaits the returned handle
/// (it ends once every sender is dropped) before it settles.
fn progress_writer(
    orch: &Orchestrator,
    db: Arc<LocalDb>,
    id: String,
) -> (
    super::manual::ManualCheckProgress,
    tokio::task::JoinHandle<()>,
) {
    let orch = orch.clone();
    coalescing_progress_writer(PROGRESS_DIAGNOSTIC_INTERVAL, move |update| {
        let (orch, db, id) = (orch.clone(), db.clone(), id.clone());
        async move {
            if let Err(error) = record_progress(&db, &id, &update).await {
                log::warn!("check request {id}: progress not recorded: {error}");
            }
            if update.held_by.is_some() {
                answered::on_refusal(&orch, &db, &id, now_ms()).await;
            }
        }
    })
}

/// The writer behind `progress_writer`, with the row write injected.
///
/// Updates go through a latest-only `watch` slot, so a slow store never builds
/// a backlog of stale diagnostics: at most one update is pending per request.
/// The pending update is written immediately when its `ProgressKey` differs
/// from the last one written, and otherwise once `interval` has passed since
/// the last write. A diagnostic still pending when the senders drop is
/// discarded: `settle` writes the terminal answer and evidence itself.
fn coalescing_progress_writer<W, F>(
    interval: std::time::Duration,
    write: W,
) -> (
    super::manual::ManualCheckProgress,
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

/// The row state a board update means: preparing is still `accepted`, waiting
/// in the fleet's queue is `queued`, a claimed lane is `running`. A bare board
/// state (`pending`, a verdict word) changes nothing.
fn progress_state(update: &ManualCheckProgressUpdate) -> Option<&'static str> {
    match update.state.as_str() {
        "parked" => Some("queued"),
        "running" => Some("running"),
        _ => None,
    }
}

pub(crate) async fn record_progress(
    db: &LocalDb,
    id: &str,
    update: &ManualCheckProgressUpdate,
) -> Result<(), String> {
    let now = now_ms();
    let state = progress_state(update);
    let since = update.since_unix_ms.map(|ms| ms as i64).unwrap_or(now);
    db.execute(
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
              WHERE id=?1 AND state IN {OPEN_STATES}"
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

/// Write a request's terminal answer once, then wake everything waiting on it.
pub async fn settle(
    orch: &Orchestrator,
    db: &LocalDb,
    row: &CheckRequestRow,
    answer: CheckRequestAnswer,
) {
    settle_row(orch, db, row, answer).await;
    if row.merge_queue.is_some() {
        // A settled lane frees its lane for the next batch. Told only once
        // the row has left the open states, so a probe woken by it sees that.
        orch.fleet.note_merge_queue_room_changed();
    }
}

async fn settle_row(
    orch: &Orchestrator,
    db: &LocalDb,
    row: &CheckRequestRow,
    answer: CheckRequestAnswer,
) {
    // A cancel stands unless the lane recorded a verdict anyway: what the
    // check said is the truth about the commit, whoever stopped waiting.
    let answer = if let Some(reason) = &row.queued_replacement_reason {
        CheckRequestAnswer::Cancelled {
            reason: reason.clone(),
        }
    } else {
        match (&row.cancel_requested_by, &answer) {
            (Some(_), CheckRequestAnswer::Complete { result })
                if result.observation_id.is_some() && result.no_verdict.is_none() =>
            {
                answer
            }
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
    // Asked on both sides of the write: a wait that wakes on the settlement can
    // resolve before the routing below looks, and one can arm during the write.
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
                    let settled = conn.execute(
                        format!(
                            "UPDATE check_requests SET state=?2,outcome_json=?3,evidence=?4,open_key=NULL,
                                context_json={},
                                observation_id=COALESCE(observation_id,
                                    (SELECT id FROM check_result_observations WHERE project_id=?6 AND id=?5)),
                                waiting_to_learn=NULL,state_since_ms=?7,updated_ms=?7
                              WHERE id=?1 AND state IN {OPEN_STATES}",
                            planned::SETTLED_CONTEXT,
                        ),
                        cairn_db::turso::params![
                            id.as_str(),
                            state,
                            outcome.as_str(),
                            evidence,
                            observation_id,
                            project_id.as_str(),
                            now_ms(),
                        ],
                    )
                    .await?;
                    // Only the write that moved it out of the open set counts:
                    // a second settle finds it settled and changes nothing.
                    if let (true, Some(job)) = (settled > 0, requester.as_deref()) {
                        let _ = cairn_db::stored_status::jobs::add_open_check_requests(conn, job, -1)
                            .await?;
                    }
                    // A settled request never launches again: its launch
                    // transport goes with the reference `SETTLED_CONTEXT` drops.
                    if settled > 0 {
                        cairn_db::storage::check_transports::release(
                            conn,
                            &project_id,
                            cairn_db::storage::check_transports::OwnerKind::Request,
                            &id,
                        )
                        .await?;
                    }
                    Ok(())
                })
            })
            .await;
        match written {
            Ok(_) => break,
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
    SETTLED.send_modify(|generation| *generation += 1);
    super::handoff::on_settled(orch, row, &answer).await;
    delivery::announce(orch, db, row, &answer, requester_parked).await;
}

/// The cause of a cancellation the fleet delivered as a lane result: no
/// observation, and the no-verdict a cancelled check carries. Such a request
/// was cancelled, so it settles `cancelled` and not as a recorded answer.
fn fleet_cancelled(answer: &CheckRequestAnswer) -> Option<String> {
    let CheckRequestAnswer::Complete { result } = answer else {
        return None;
    };
    let no_verdict = result.no_verdict.as_ref()?;
    if result.observation_id.is_some()
        || no_verdict.kind != super::CheckFailureKind::Cancelled.as_str()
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

// --- cancel ----------------------------------------------------------------

/// The refusal every cancel path but the coordinator's abort meets on a
/// merge-queue lane.
pub const MERGE_QUEUE_CANCEL_REFUSAL: &str =
    "merge-queue lanes are aborted only by the merge-queue coordinator";

/// Withdraw an open request on `by`'s behalf.
///
/// The cancel is written to the row first, so a restart before it takes effect
/// still honours it. A request not yet submitted settles at once; a queued or
/// running one has its physical lane withdrawn or stopped, and settles as
/// cancelled when its driver hears so, never as passed.
///
/// Every cancel of a request passes here, so this is where a merge-queue lane
/// is refused: an operator, a resolution, a requester's stop or a parent
/// thread never interrupts one (tenet 1547). Only
/// [`abort_merge_queue_batch`] cancels it.
pub async fn cancel_check_request(
    orch: &Orchestrator,
    db: &LocalDb,
    row: &CheckRequestRow,
    by: &str,
) -> Result<String, String> {
    if row.consumer == super::CheckConsumer::MergeQueue.as_str() {
        return Err(MERGE_QUEUE_CANCEL_REFUSAL.into());
    }
    cancel_row(orch, db, row, by).await
}

/// [`cancel_check_request`] without the merge-queue refusal: the body the
/// coordinator's abort shares.
async fn cancel_row(
    orch: &Orchestrator,
    db: &LocalDb,
    row: &CheckRequestRow,
    by: &str,
) -> Result<String, String> {
    if !row.is_open() {
        return Err(format!(
            "Nothing was cancelled: check request `{}` already settled ({}).",
            row.id,
            row.evidence.as_deref().unwrap_or(&row.state)
        ));
    }
    db.execute(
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
    if current.request_id.is_none() {
        // Not yet submitted: nothing on the fleet to withdraw.
        if let Some(driver) = DRIVERS.lock().unwrap().remove(&current.id) {
            driver.abort();
        }
        let current = load_request_by_id(db, &row.id).await?.unwrap_or(current);
        if current.request_id.is_none() {
            settle(orch, db, &current, cancelled_answer(&current, by)).await;
            return Ok(format!(
                "Cancelled check request `{}` ({}) before placement.",
                current.id, current.suite
            ));
        }
        withdraw_lane(orch, current.request_id.as_deref().unwrap_or_default());
        settle(orch, db, &current, cancelled_answer(&current, by)).await;
        return Ok(format!(
            "Cancelled check request `{}` ({}); its lane was told to stop.",
            current.id, current.suite
        ));
    }
    withdraw_lane(orch, current.request_id.as_deref().unwrap_or_default());
    if !driving(&current.id) {
        settle(orch, db, &current, cancelled_answer(&current, by)).await;
    }
    Ok(format!(
        "Cancelling check request `{}` ({}): its lane was withdrawn or told to stop, and it settles as cancelled, never as a verdict.",
        current.id, current.suite
    ))
}

/// The thread the requester's issue is parented to, as `(thread id, canonical
/// URI)`. Besides the requester, a node on its branch and the operator, it is
/// the one caller who may cancel the request: it could close the whole issue,
/// which cancels every request its nodes filed. `None` for a request no node
/// filed, or one whose node's issue hangs from no thread.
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
            // A delegated task's job carries its issue through its parent node.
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

/// [`cancel_check_request`] on behalf of the thread the requester's issue is
/// parented to, `thread` being its canonical URI. That requester has usually
/// handed off, so the settle wake its filing armed is taken back and it is
/// told once, passively, who cancelled the request and how far it got, rather
/// than being resumed to hear it. A requester parked in a wait on the request
/// is answered by that wait instead.
pub async fn cancel_check_request_for_parent_thread(
    orch: &Orchestrator,
    db: &LocalDb,
    row: &CheckRequestRow,
    thread: &str,
) -> Result<String, String> {
    let parked = delivery::requester_parked(orch, row).await;
    delivery::retire_requester_wake(orch, db, row).await;
    let summary = match cancel_check_request(orch, db, row, thread).await {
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

fn withdraw_lane(orch: &Orchestrator, request_id: &str) {
    if request_id.is_empty() {
        return;
    }
    // The fleet finds the request's own consumer under its check subscriber
    // identity, and stops the lane only when no other request shares it.
    if matches!(
        orch.fleet.cancel_request(request_id),
        crate::fleet::CancelOutcome::Unknown
    ) {
        orch.fleet.cancel_reported_attempts(request_id);
    }
}

/// Settle requests owned by the resolved issue's nodes, including completed
/// producers. Cancellation remains the request driver's authority; the report
/// reflects the durable row after asking it to cancel, not the request to stop.
pub(crate) async fn settle_requests_for_resolution(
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
            let cancellation = cancel_check_request(orch, db, &row, by).await;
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

/// A stopped node's own requests end with it: each is cancelled in the name of
/// the stop, so a restart does not re-drive work its requester abandoned.
pub(crate) async fn cancel_requests_of_stopped_job(orch: &Orchestrator, job_id: &str) {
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
            if let Err(error) = cancel_check_request(orch, &db, &row, &by).await {
                log::warn!("stop of {job_id}: {error}");
            }
            delivery::retire_requester_wake(orch, &db, &row).await;
        }
    }
}

// --- restart -------------------------------------------------------------------

/// Re-arm every open request after a restart, the one place requests recover.
///
/// A request never granted is re-driven under the same id from the commit it
/// already resolved to. A granted one is handed to its lane's adoption: the
/// fleet's reload kept the claim (a check request owns adoption like the main
/// cadence does), and the driver re-binds to it and settles with what the lane
/// produces, or with the fleet's death evidence. A row whose lane already
/// recorded takes that observation and runs nothing. A cancel issued before the
/// restart is honoured.
///
/// Every open database is scanned, the private one and each team replica, and
/// only the rows this runner drives are re-armed: a team replica also holds
/// requests other runners drive, and their lanes are theirs.
pub(crate) async fn rearm_at_boot(orch: &Orchestrator) {
    orch.fleet.await_restart_adoptions_loaded().await;
    for db in orch.db.all_dbs().await {
        let rows = match db
            .query_all(
                format!(
                    "SELECT {ROW_COLUMNS} FROM check_requests
                      WHERE state IN {OPEN_STATES} AND COALESCE(driven_by,?1)=?1
                      ORDER BY accepted_at_ms"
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
        for row in rows {
            rearm(orch, &db, row).await;
        }
        planned::rearm_deliveries(orch, &db).await;
    }
    withdraw_settled_request_adopters(orch).await;
    delivery::announce_cut_off_settlements(orch).await;
    super::write_wave::rearm_at_boot(orch).await;
    cairn_common::task::spawn(planned::compact_settled_backlog(orch.clone()));
}

/// A reloaded lane's request waiter whose request already settled, or was
/// deleted by retention, has no driver left to adopt it: re-arming reads only
/// open rows. Left `running`, it keeps the lane owned forever, and the machine
/// holding its result is never acknowledged. Each such waiter is withdrawn,
/// which hands any held result to unowned recording. A row this pass cannot
/// read is left alone; an unread request is not a settled one.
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

async fn rearm(orch: &Orchestrator, db: &Arc<LocalDb>, row: CheckRequestRow) {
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
            withdraw_lane(orch, request_id);
        }
        settle(orch, db, &row, cancelled_answer(&row, &by)).await;
        return;
    }
    if row.observation_id.is_some() {
        // Its lane recorded before the restart; the answer is in the ledger.
        match crate::execution::checks::recover_manual_check_result(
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
    match claim {
        Some(claim)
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
            let _ = db
                .execute(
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
                Drive::Adopt(Box::new(claim)),
            );
        }
        Some(claim) if claim.state == "lost" => {
            let evidence = claim
                .evidence
                .clone()
                .unwrap_or_else(|| "its lane was lost".into());
            let evidence = lost_evidence(&claim, &evidence);
            settle(orch, db, &row, CheckRequestAnswer::Lost { evidence }).await;
        }
        Some(claim) if claim.state == "cancelled" => {
            let reason = claim
                .evidence
                .clone()
                .unwrap_or_else(|| format!("its lane on {} was cancelled", claim.machine));
            settle(orch, db, &row, CheckRequestAnswer::Cancelled { reason }).await;
        }
        // Never granted, or granted and recorded without this row learning
        // which observation: driving it again reuses that verdict from the
        // ledger rather than running the check a second time.
        _ if row.merge_queue.is_some() => {
            spawn(orch, db.clone(), row.id.clone(), Drive::MergeQueue)
        }
        _ => spawn_driver(orch, db.clone(), row.id.clone(), None),
    }
}

// --- reading -------------------------------------------------------------------

/// A request's answer: its settled one, or where it stands while open.
pub async fn request_answer(
    orch: &Orchestrator,
    db: Arc<LocalDb>,
    row: &CheckRequestRow,
) -> Result<CheckRequestAnswer, String> {
    let answer = request_answer_as_recorded(orch, db.clone(), row).await?;
    Ok(judged_answer(&db, &row.project_id, answer).await)
}

/// A complete answer of a base-subtracting check, its verdict judged as every
/// surface judges its recorded observation: the run's measurement against the
/// base it subtracted, whose set may have landed since the run declared it had
/// none. Any other answer, or one whose observation cannot be read, is
/// returned as recorded.
pub(crate) async fn judged_answer(
    db: &LocalDb,
    project_id: &str,
    answer: CheckRequestAnswer,
) -> CheckRequestAnswer {
    use crate::execution::checks_status::VerdictState;
    let CheckRequestAnswer::Complete { mut result } = answer else {
        return answer;
    };
    let judged = match result.observation_id.as_deref() {
        Some(id)
            if result.no_verdict.is_none()
                && result.placement_unmet.is_none()
                && crate::execution::lint_baseline::subtracts_base_findings(&result.check_name) =>
        {
            crate::execution::checks_status::observation_verdict_by_id(db, project_id, id)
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
    // Attached by its recorder (or its coalesced publisher) before the driver
    // wrote the answer: the ledger already holds it.
    if row.observation_id.is_some() || row.publication_id.is_some() {
        if let Ok(result) = crate::execution::checks::recover_manual_check_result(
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

/// How a requester runs a suite whose answer came from the ledger.
const RUN_AFRESH: &str =
    "To run it afresh, file the request again with retry:true (`cairn check run --retry`).";

/// The settled answer in a few words, never `passed` for a non-verdict.
pub fn verdict_words(answer: &CheckRequestAnswer) -> String {
    use CheckRequestAnswer as A;
    match answer {
        A::Complete { result } => {
            let reference = result.observation_ref.as_deref().unwrap_or("not recorded");
            if let Some(unmet) = &result.placement_unmet {
                format!("no verdict for the requested placement: {unmet}")
            } else if let Some(no_verdict) = &result.no_verdict {
                if no_verdict.kind == super::CheckFailureKind::UnknownExecutorName.as_str() {
                    no_verdict.cause.clone()
                } else {
                    format!("no verdict ({}): {}", no_verdict.kind, no_verdict.cause)
                }
            } else if result.disposition == super::RECORDED_DISPOSITION && result.passed {
                // Only a whole-suite green answers a request from the record,
                // and it is never presented as a run of the request's own
                // selection.
                format!(
                    "answered from the record: {} passed the whole suite at this tree in {reference}, not a run of this request's selection, so nothing was placed. {RUN_AFRESH}",
                    result.check_name,
                )
            } else if result.disposition == super::RECORDED_DISPOSITION {
                let selection = result
                    .selection
                    .as_deref()
                    .map(|selection| format!(" ({selection})"))
                    .unwrap_or_default();
                format!(
                    "answered from the record: {} already failed at {}{selection} in {reference}, so nothing was placed. {RUN_AFRESH}",
                    result.check_name,
                    result.commit_sha.get(..12).unwrap_or(&result.commit_sha),
                )
            } else {
                // A related run names its selection in the verdict itself, so
                // its green never reads as the whole suite's.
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
                    // A green its own run disowned is no verdict (tenet 1529),
                    // named in the words every surface uses.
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

/// A request's state as one short clause: `queued since 09:01Z, pinned to
/// bgsrv-ub; bgsrv-ub declined it 3 times, latest: …`.
pub fn standing(row: &CheckRequestRow) -> String {
    render_standing(row, true)
}

/// Detail pages show the refusal separately, with its count and timestamp.
pub fn detail_standing(row: &CheckRequestRow) -> String {
    render_standing(row, false)
}

fn render_standing(row: &CheckRequestRow, include_refusal: bool) -> String {
    match row.state.as_str() {
        "accepted" => format!("resolving its revision since {}", clock(row.accepted_at_ms)),
        "queued" => {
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
                // A running progress update persists the narrator's linked
                // machine and cached slot together. Do not discard its slot.
                match row.diagnostic.as_deref().filter(|text| {
                    text.starts_with("running on ") || text.starts_with("joined ")
                }) {
                    Some(diagnostic) => diagnostic.to_string(),
                    None => format!("running on [{machine}](cairn://executors/{machine}), slot pending since {}", clock(row.state_since_ms)),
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

/// The JSON a request reads as with `?format=json`: its row's facts and the
/// `observation` shape `cairn check watch` renders.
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

#[cfg(test)]
#[path = "requests_tests.rs"]
mod tests;

#[cfg(test)]
pub(in crate::execution) fn projected_seat_reason_for_test(
    lane: crate::execution::checks_status::NodeCheckStatus,
) -> &'static str {
    seat::lane_reason(lane, None).code()
}

/// Fixtures these tests share with the resource-surface tests in cairn-resources.
#[cfg(any(test, feature = "test-utils"))]
pub mod testing {
    use super::*;

    pub const NODE_URI: &str = "cairn://p/proj/7/1/builder";

    pub const SUBJECT_JOB: &str = "j";

    pub fn spec(suite: &str, revision: Option<&str>) -> CheckRequestSpec {
        CheckRequestSpec {
            consumer: super::super::CheckConsumer::Requested,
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

    /// An open request row in `state`, then `set` applied to it.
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
        // A raw insert is not a writer: give its requester the count it carries.
        cairn_db::stored_status::jobs::seed_from_sources_for_test(&orch.db.local)
            .await
            .unwrap();
        id
    }

    /// The colocated machine's answer to the one-item batch it was granted:
    /// the item ran and exited zero.
    pub fn passed_batch(
        request: &crate::fleet::CellRequest,
        header: &str,
        generation: u64,
    ) -> crate::fleet::CellOutcome {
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
        crate::fleet::CellOutcome::Completed {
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
                executor_id: crate::fleet::COLOCATED_EXECUTOR_ID.into(),
                executor_device_id: "local-device".into(),
                executor_connection_generation: generation,
                cell_id: "cell".into(),
                cell_epoch: 1,
                started_at_unix_ms: 1,
                finished_at_unix_ms: 2,
                duration_ms: Some(1),
                peak_rss_bytes: None,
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
                test_phase: None,
                build_job_processes: None,
            },
            mutation_delta: None,
            sandbox_denials: Vec::new(),
            tracked_modifications: None,
            node_scratch: None,
        }
    }
}
