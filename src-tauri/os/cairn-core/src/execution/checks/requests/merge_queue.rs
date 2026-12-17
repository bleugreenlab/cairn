//! Merge-queue batch lanes (tenet 1547): the submission seam the merge-queue
//! coordinator files a batch's lanes through, and the driver each lane runs
//! under.
//!
//! A lane is a `check_requests` row with the `merge_queue` consumer and the
//! stable id `mq:{batch}:{lane}`, so filing a batch again after a restart
//! returns the rows it already filed, open or settled. Each lane is driven
//! on its own, judged as its own base (the candidate is the `main` it would
//! become, so a lint lane gives the whole-tree verdict), ranked ahead of every
//! other kind of waiting work, and kept on an execution of its own. Only the
//! coordinator's [`abort_merge_queue_batch`] cancels one.

use super::*;
use crate::execution::checks::CheckConsumer;
use std::collections::BTreeMap;

/// How a batch's lanes share their machines.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum MergeQueueIsolation {
    /// Placed as any check lane is.
    Shared,
    /// Each lane holds its machine alone except for the batch's other lanes:
    /// no compile outside the batch shares its memory blast radius.
    Batch,
}

impl MergeQueueIsolation {
    pub(crate) fn as_str(self) -> &'static str {
        match self {
            Self::Shared => "shared",
            Self::Batch => "batch",
        }
    }

    fn parse(value: Option<&str>) -> Self {
        match value {
            Some("batch") => Self::Batch,
            _ => Self::Shared,
        }
    }
}

/// One lane the coordinator sealed for a batch.
#[derive(Debug, Clone)]
pub struct SealedLane {
    /// The lane's name within the queue: a suite, or `suite@platform`.
    pub lane_key: String,
    pub suite: String,
    pub selection: RequestedSelection,
    pub executor: Option<cairn_common::executor_protocol::ExecutorSelector>,
}

/// A batch the coordinator asks to be judged.
#[derive(Debug, Clone)]
pub struct MergeQueueBatchSubmission {
    pub batch_id: String,
    pub project_id: String,
    /// The candidate commit: `main` with the batch applied.
    pub candidate_sha: String,
    /// The candidate's Git tree id, which the commit must carry.
    pub tree_oid: String,
    /// The batch restores a red `main`, and stands ahead of a regular one.
    pub recovery: bool,
    pub isolation: MergeQueueIsolation,
    pub sealed_lanes: Vec<SealedLane>,
}

/// The merge-queue facts a request row carries, so a restart re-drives the
/// lane with the seat and admission it was filed with.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MergeQueueRowLane {
    pub batch_id: String,
    pub lane: String,
    pub recovery: bool,
    pub isolation: MergeQueueIsolation,
}

impl MergeQueueRowLane {
    pub(super) fn from_columns(
        batch_id: Option<String>,
        lane: Option<String>,
        recovery: Option<i64>,
        isolation: Option<String>,
    ) -> Option<Self> {
        Some(Self {
            batch_id: batch_id?,
            lane: lane?,
            recovery: recovery.unwrap_or(0) != 0,
            isolation: MergeQueueIsolation::parse(isolation.as_deref()),
        })
    }

    /// The seat the lane waits in: ahead of every other kind of work, its
    /// cell pinned under the lane's key, and for a batch-isolated lane, its
    /// batch as its only company.
    pub(crate) fn seat(&self, project_id: &str) -> crate::fleet::seat::CheckSeat {
        crate::fleet::seat::CheckSeat::MergeQueue {
            recovery: self.recovery,
            cell: crate::fleet::seat::MergeQueueCell {
                affinity_key: cell_key(project_id, &self.lane),
                companion_group: (self.isolation == MergeQueueIsolation::Batch)
                    .then(|| companion_group(project_id, &self.batch_id)),
                warm_executor: None,
            },
        }
    }
}

/// Where one lane of a batch stands.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MergeQueueLaneStatus {
    pub request_id: String,
    pub state: String,
    pub observation_id: Option<String>,
}

/// The stable request id of one lane of one batch.
pub fn lane_request_id(batch_id: &str, lane_key: &str) -> String {
    format!("mq:{batch_id}:{lane_key}")
}

/// The cell key a lane's executor returns it to, batch after batch.
pub fn cell_key(project_id: &str, lane_key: &str) -> String {
    format!("merge-queue:{project_id}:{lane_key}")
}

/// The identity a merge-queue observation records as its job, which names no
/// job row (as `main:{project}` does for the main cadence).
pub(crate) fn merge_queue_owner(project_id: &str) -> String {
    format!("merge-queue:{project_id}")
}

/// The principal a merge-queue row names as its requester.
const REQUESTER: &str = "merge-queue";

/// The prefix of the batch id an exact-base lane is filed under.
/// Such a lane is the base's own run, so its observation is recorded as a
/// requested (`manual`) run, which main's exact-base evidence reads, never
/// as a `merge_queue` row, which it excludes.
pub const EXACT_BASE_BATCH_PREFIX: &str = "base:";

/// The batch's companion group: `merge-queue:{project}:{batch}`, hashed to
/// the identity the executor compares.
pub(crate) fn companion_group(project_id: &str, batch_id: &str) -> u64 {
    use sha2::{Digest, Sha256};
    let hash = Sha256::digest(format!("merge-queue:{project_id}:{batch_id}").as_bytes());
    u64::from_be_bytes(hash[..8].try_into().expect("a sha256 digest has 8 bytes"))
}

#[derive(Clone)]
struct ProjectFacts {
    key: String,
    repo_path: String,
}

async fn project_facts(db: &LocalDb, project_id: &str) -> Result<ProjectFacts, String> {
    db.query_opt(
        "SELECT key, repo_path FROM projects WHERE id=?1",
        (project_id.to_string(),),
        |row| {
            Ok(ProjectFacts {
                key: row.text(0)?,
                repo_path: row.text(1)?,
            })
        },
    )
    .await
    .map_err(|error| format!("read project {project_id}: {error}"))?
    .ok_or_else(|| format!("project {project_id} does not exist"))
}

/// A batch's lanes are named, each by a key no other lane of it uses.
fn validate_lanes(batch_id: &str, lanes: &[SealedLane]) -> Result<(), String> {
    if batch_id.is_empty() {
        return Err("a merge-queue batch needs an id".into());
    }
    if lanes.is_empty() {
        return Err(format!("merge-queue batch {batch_id} names no lanes"));
    }
    let mut keys = std::collections::BTreeSet::new();
    for lane in lanes {
        if lane.lane_key.is_empty() || lane.suite.is_empty() {
            return Err(format!(
                "merge-queue batch {batch_id} has a lane with no key or no suite"
            ));
        }
        if !keys.insert(lane.lane_key.as_str()) {
            return Err(format!(
                "merge-queue batch {batch_id} names lane {} twice",
                lane.lane_key
            ));
        }
    }
    Ok(())
}

/// The placement a lane's explicit selector asks for, as its row stores it
/// and its driver resolves it.
fn lane_placement(
    lane: &SealedLane,
) -> Result<Option<crate::execution::check_placement::CheckPlacementOverride>, String> {
    lane.executor
        .clone()
        .filter(|selector| !selector.is_empty())
        .map(|selector| {
            crate::execution::check_placement::CheckPlacementOverride::new(
                selector,
                cairn_common::executor_protocol::CheckSelectorSource::Explicit,
            )
        })
        .transpose()
        .map_err(|error| format!("lane {}: {error}", lane.lane_key))
}

/// A lane's suite resolved at its candidate. The candidate is the `main` it
/// would become, so it is judged as its own base: no change to subtract, the
/// whole tree, full-strict.
#[allow(clippy::too_many_arguments)]
async fn lane_contract(
    orch: &Orchestrator,
    db: Arc<LocalDb>,
    project_id: &str,
    project: ProjectFacts,
    candidate: &str,
    suite: &str,
    placement: Option<&crate::execution::check_placement::CheckPlacementOverride>,
    selection: RequestedSelection,
) -> Result<crate::execution::checks::manual::CheckContractSnapshot, String> {
    crate::execution::checks::resolve_check_contract_at_revision(
        orch,
        db,
        crate::execution::checks::CheckRunTarget {
            job_id: merge_queue_owner(project_id),
            project_id: project_id.to_string(),
            project_key: project.key,
            repository_path: project.repo_path,
            attribution_target: candidate.to_string(),
            attribution_commit: Some(candidate.to_string()),
        },
        candidate.to_string(),
        None,
        suite,
        placement,
        selection,
    )
    .await
}

/// Who lane `id` runs as: its seat, preferring the machine that holds its
/// warm cell.
async fn lane_producer(
    orch: &Orchestrator,
    db: &LocalDb,
    project_id: &str,
    id: &str,
    lane: &MergeQueueRowLane,
) -> crate::execution::checks::CheckRunProducer {
    let mut seat = lane.seat(project_id);
    if let crate::fleet::seat::CheckSeat::MergeQueue { cell, .. } = &mut seat {
        cell.warm_executor = warm_executor(orch, db, project_id, &lane.lane, id).await;
    }
    let consumer = if lane.batch_id.starts_with(EXACT_BASE_BATCH_PREFIX) {
        CheckConsumer::Requested
    } else {
        CheckConsumer::MergeQueue
    };
    crate::execution::checks::CheckRunProducer {
        identity: crate::execution::checks::CheckProducer {
            consumer,
            consumer_ref: id.to_string(),
            request_id: Some(id.to_string()),
        },
        adopt: None,
        tool_use_id: format!("merge-queue:{}:{}", lane.batch_id, lane.lane),
        node_kind: format!("merge-queue {}", lane.lane),
        owner_job_id: None,
        seat,
    }
}

/// File every lane of a batch, or return the rows an earlier filing of the
/// same batch already made, by lane key. Nothing is filed unless the whole
/// batch validates: the candidate resolves in the project's store with the
/// stated tree, lane keys are unique and non-empty, and each suite is
/// configured at the candidate. A lane id held by a row filed for a different
/// candidate, batch or lane is refused, never joined.
pub async fn submit_merge_queue_batch(
    orch: &Orchestrator,
    submission: MergeQueueBatchSubmission,
) -> Result<BTreeMap<String, String>, String> {
    let MergeQueueBatchSubmission {
        batch_id,
        project_id,
        candidate_sha,
        tree_oid,
        recovery,
        isolation,
        sealed_lanes,
    } = submission;
    validate_lanes(&batch_id, &sealed_lanes)?;
    let db = request_db(orch, &project_id).await?;
    let project = project_facts(&db, &project_id).await?;
    let repository = std::path::PathBuf::from(&project.repo_path);
    let tree = {
        let jj = cairn_core_base::jj::environment(&orch.jj_binary_path, &orch.config_dir);
        let config_dir = orch.config_dir.clone();
        let repository = repository.clone();
        let candidate = candidate_sha.clone();
        tokio::task::spawn_blocking(move || {
            let coordinated =
                cairn_core_base::jj::coordinate_repository(&jj, &config_dir, &repository)?;
            cairn_core_base::jj::logical_tree_hash(&jj, &coordinated, &candidate)
        })
        .await
        .map_err(|error| format!("resolve the candidate's tree: {error}"))?
        .map_err(|error| {
            format!("merge-queue candidate {candidate_sha} does not resolve: {error}")
        })?
    };
    if tree != tree_oid {
        return Err(format!(
            "merge-queue candidate {candidate_sha} carries tree {tree}, not the stated {tree_oid}"
        ));
    }
    let contract = crate::execution::checks::load_checks_contract_at_commit_detailed(
        &db,
        &orch.config_dir,
        &project_id,
        &repository,
        &candidate_sha,
    )
    .await
    .map_err(|error| error.manual_diagnostic(&candidate_sha))?;
    for lane in &sealed_lanes {
        if !contract.contract.checks.contains_key(&lane.suite) {
            return Err(format!(
                "suite {} is not configured at merge-queue candidate {candidate_sha}",
                lane.suite
            ));
        }
    }
    // Every lane is validated before any is filed or driven, so a refused
    // batch leaves nothing running.
    let filed_as = |existing: &CheckRequestRow, facts: &MergeQueueRowLane| {
        existing.consumer == CheckConsumer::MergeQueue.as_str()
            && existing.merge_queue.as_ref() == Some(facts)
            && existing.commit_sha.as_deref() == Some(candidate_sha.as_str())
    };
    let mut filed = BTreeMap::new();
    let mut to_file = Vec::new();
    for lane in sealed_lanes {
        let id = lane_request_id(&batch_id, &lane.lane_key);
        let facts = MergeQueueRowLane {
            batch_id: batch_id.clone(),
            lane: lane.lane_key.clone(),
            recovery,
            isolation,
        };
        if let Some(existing) = load_request_by_id(&db, &id).await? {
            if !filed_as(&existing, &facts) {
                return Err(format!(
                    "merge-queue lane {id} was already filed for a different candidate, batch or lane"
                ));
            }
            filed.insert(lane.lane_key, id);
            continue;
        }
        let placement = lane_placement(&lane)?;
        let spec = CheckRequestSpec {
            consumer: CheckConsumer::MergeQueue,
            priority: cairn_common::wire_vocabulary::CellPriority::WriteCheck,
            project_id: project_id.clone(),
            project_key: project.key.clone(),
            suite: lane.suite.clone(),
            revision: Some(candidate_sha.clone()),
            subject_job_id: merge_queue_owner(&project_id),
            placement,
            retry: false,
            requester_ref: REQUESTER.into(),
            requester_job_id: None,
            cadence: Some(CheckConsumer::MergeQueue.cadence()),
            selection: lane.selection,
            paced_origin: false,
        };
        to_file.push((lane.lane_key, lane.suite, id, facts, spec));
    }
    let mut drive = Vec::new();
    for (lane_key, suite, id, facts, spec) in to_file {
        let accepted = accept_row(
            &db,
            &spec,
            &suite,
            &Coordinate::Commit(candidate_sha.clone()),
            Some(&id),
            None,
            false,
            Some(&facts),
        )
        .await?;
        if accepted.id != id {
            return Err(format!("merge-queue lane {id} joined a different request"));
        }
        // A racing filing of the same id inserted first: join it only when it
        // was filed for this candidate, batch and lane.
        if accepted.joined {
            let existing = load_request_by_id(&db, &id)
                .await?
                .ok_or_else(|| format!("merge-queue lane {id} vanished as it was joined"))?;
            if !filed_as(&existing, &facts) {
                return Err(format!(
                    "merge-queue lane {id} was filed concurrently for a different candidate, batch or lane"
                ));
            }
        } else {
            drive.push(id.clone());
        }
        filed.insert(lane_key, id);
    }
    for id in drive {
        spawn(orch, db.clone(), id, Drive::MergeQueue);
    }
    Ok(filed)
}

/// How many times the queue files one exact base's run of one lane before
/// it stops: a run that ends without an observation is filed again, up to
/// this bound.
pub const EXACT_BASE_ATTEMPTS: u32 = 3;

/// What filing the exact base's own run came to.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ExactBaseFiling {
    /// This request is filed or running, or settled with an observation the
    /// exact-base evidence answers from.
    Filed(String),
    /// Every attempt ended without an observation; nothing more is filed for
    /// this base and lane. Its rows are the record.
    Exhausted { attempts: u32, reason: String },
}

/// The batch an attempt of `project_id`'s exact-base run at `base_sha` is
/// filed under, so two projects sharing a database never share one.
fn exact_base_batch(project_id: &str, base_sha: &str, attempt: u32) -> String {
    format!("{EXACT_BASE_BATCH_PREFIX}{project_id}:{base_sha}:{attempt}")
}

/// File the exact base's own whole-suite run of `lane` at `base_sha` for the
/// queue, which has no job to file a requested check under. Each attempt is a
/// merge-queue row under `base:<project>:<sha>:<attempt>` (so it is driven,
/// re-armed and placed as a queue lane is, judged as its own base) whose
/// observation is recorded as a requested run. Filing again returns the
/// current attempt, re-arming it when a restart left it undriven; an attempt
/// that ended without an observation is followed by the next, until
/// [`EXACT_BASE_ATTEMPTS`] are spent.
pub async fn file_merge_queue_exact_base(
    orch: &Orchestrator,
    project_id: &str,
    base_sha: &str,
    lane: SealedLane,
) -> Result<ExactBaseFiling, String> {
    let db = request_db(orch, project_id).await?;
    let project = project_facts(&db, project_id).await?;
    let mut lost = Vec::new();
    for attempt in 1..=EXACT_BASE_ATTEMPTS {
        let batch_id = exact_base_batch(project_id, base_sha, attempt);
        validate_lanes(&batch_id, std::slice::from_ref(&lane))?;
        let id = lane_request_id(&batch_id, &lane.lane_key);
        let facts = MergeQueueRowLane {
            batch_id: batch_id.clone(),
            lane: lane.lane_key.clone(),
            recovery: true,
            isolation: MergeQueueIsolation::Shared,
        };
        if let Some(existing) = load_request_by_id(&db, &id).await? {
            if existing.project_id != project_id
                || existing.merge_queue.as_ref() != Some(&facts)
                || existing.commit_sha.as_deref() != Some(base_sha)
            {
                return Err(format!("exact-base lane {id} was filed for something else"));
            }
            if !existing.is_open() && existing.observation_id.is_none() {
                lost.push(format!("{id} ended {}", existing.state));
                continue;
            }
            reconcile_merge_queue_batch(orch, &batch_id).await?;
            return Ok(ExactBaseFiling::Filed(id));
        }
        let spec = CheckRequestSpec {
            consumer: CheckConsumer::MergeQueue,
            priority: cairn_common::wire_vocabulary::CellPriority::WriteCheck,
            project_id: project_id.to_string(),
            project_key: project.key.clone(),
            suite: lane.suite.clone(),
            revision: Some(base_sha.to_string()),
            subject_job_id: merge_queue_owner(project_id),
            placement: lane_placement(&lane)?,
            retry: false,
            requester_ref: REQUESTER.into(),
            requester_job_id: None,
            cadence: Some(CheckConsumer::MergeQueue.cadence()),
            selection: lane.selection,
            paced_origin: false,
        };
        let accepted = accept_row(
            &db,
            &spec,
            &lane.suite,
            &Coordinate::Commit(base_sha.to_string()),
            Some(&id),
            None,
            false,
            Some(&facts),
        )
        .await?;
        if accepted.id != id {
            return Err(format!("exact-base lane {id} joined a different request"));
        }
        if !accepted.joined {
            spawn(orch, db.clone(), id.clone(), Drive::MergeQueue);
        }
        return Ok(ExactBaseFiling::Filed(id));
    }
    Ok(ExactBaseFiling::Exhausted {
        attempts: EXACT_BASE_ATTEMPTS,
        reason: format!(
            "the base's own {} run ended without an observation {} times ({})",
            lane.lane_key,
            EXACT_BASE_ATTEMPTS,
            lost.join("; ")
        ),
    })
}

/// The batch id readiness builds its lanes under. No row is ever filed with
/// it, so a lane's warm machine is the one that last ran any batch of it.
const READINESS_BATCH: &str = "readiness";

/// Whether a batch of `lanes` in `project_id` could start now: no lane key
/// they name has a batch open, and placement could run every one of them at
/// once. The coordinator asks with the lanes it would seal, before it
/// assembles a candidate, so each suite is resolved by the configuration at
/// `revision`, the tip that candidate would build on.
///
/// Each lane is built as its driver builds it: its suite under the lane's
/// explicit selector, its seat and warm machine, and the request and batch
/// its run would submit. The fleet then prepares, plans and figures each one
/// as its execution would, so the project's own rejections and setup
/// requirements, the merge-queue class and peer gate, learned pricing, and a
/// batch-isolated lane's exclusive admission within its batch all decide the
/// answer. Wait on [`crate::fleet::Fleet::merge_queue_room_changes`] to ask
/// again.
pub async fn merge_queue_pool_ready(
    orch: &Orchestrator,
    project_id: &str,
    revision: &str,
    isolation: MergeQueueIsolation,
    lanes: &[SealedLane],
) -> Result<bool, String> {
    let Some(wires) = merge_queue_lane_wires(orch, project_id, revision, isolation, lanes).await?
    else {
        return Ok(false);
    };
    orch.fleet
        .merge_queue_ready_for(orch, wires, isolation == MergeQueueIsolation::Batch)
        .await
}

/// The wire each of `lanes` would submit, in lane order, or `None` when a
/// lane key they name already has a batch open.
pub(super) async fn merge_queue_lane_wires(
    orch: &Orchestrator,
    project_id: &str,
    revision: &str,
    isolation: MergeQueueIsolation,
    lanes: &[SealedLane],
) -> Result<Option<Vec<crate::execution::wire::CheckBatchWire>>, String> {
    validate_lanes(READINESS_BATCH, lanes)?;
    let db = request_db(orch, project_id).await?;
    for lane in lanes {
        let open = db
            .query_opt_text(
                format!(
                    "SELECT id FROM check_requests
                      WHERE project_id=?1 AND merge_queue_lane=?2 AND state IN {OPEN_STATES} LIMIT 1"
                ),
                (project_id.to_string(), lane.lane_key.clone()),
            )
            .await
            .map_err(|error| format!("read merge-queue lane {}: {error}", lane.lane_key))?;
        if open.is_some() {
            return Ok(None);
        }
    }
    let project = project_facts(&db, project_id).await?;
    let mut wires = Vec::with_capacity(lanes.len());
    for lane in lanes {
        let contract = lane_contract(
            orch,
            db.clone(),
            project_id,
            project.clone(),
            revision,
            &lane.suite,
            lane_placement(lane)?.as_ref(),
            lane.selection,
        )
        .await?;
        let facts = MergeQueueRowLane {
            batch_id: READINESS_BATCH.into(),
            lane: lane.lane_key.clone(),
            recovery: false,
            isolation,
        };
        let id = lane_request_id(READINESS_BATCH, &lane.lane_key);
        let producer = lane_producer(orch, &db, project_id, &id, &facts).await;
        wires.push(
            crate::execution::checks::manual::contract_verdict_wire(orch, &contract, &producer)
                .await?,
        );
    }
    Ok(Some(wires))
}

/// The executor id of the machine that most recently ran `lane`, which holds
/// its pinned warm cell, when it is still enrolled.
async fn warm_executor(
    orch: &Orchestrator,
    db: &LocalDb,
    project_id: &str,
    lane: &str,
    except: &str,
) -> Option<String> {
    let machine = db
        .query_opt_text(
            "SELECT executor FROM check_requests
              WHERE project_id=?1 AND merge_queue_lane=?2 AND id<>?3 AND executor IS NOT NULL
              ORDER BY state_since_ms DESC LIMIT 1",
            (project_id.to_string(), lane.to_string(), except.to_string()),
        )
        .await
        .ok()
        .flatten()?;
    orch.fleet.executor_ids_named(&machine).into_iter().next()
}

/// Every row of `batch_id`, with the database it lives in.
async fn batch_rows(
    orch: &Orchestrator,
    batch_id: &str,
) -> Result<Vec<(Arc<LocalDb>, CheckRequestRow)>, String> {
    let mut found = Vec::new();
    for db in orch.db.all_dbs().await {
        let rows = db
            .query_all(
                format!("SELECT {ROW_COLUMNS} FROM check_requests WHERE merge_queue_batch_id=?1"),
                (batch_id.to_string(),),
                CheckRequestRow::from_row,
            )
            .await
            .map_err(|error| format!("read merge-queue batch {batch_id}: {error}"))?;
        found.extend(rows.into_iter().map(|row| (db.clone(), row)));
    }
    Ok(found)
}

/// Where each lane of a batch stands, by lane key. A lane this runner drives
/// that is open with no live driver (its driver died with a restart the boot
/// re-arm has not reached) is re-armed first.
pub async fn reconcile_merge_queue_batch(
    orch: &Orchestrator,
    batch_id: &str,
) -> Result<BTreeMap<String, MergeQueueLaneStatus>, String> {
    let mut lanes = BTreeMap::new();
    for (db, row) in batch_rows(orch, batch_id).await? {
        if row.is_open() && !driving(&row.id) {
            let driver = db
                .query_opt_text(
                    "SELECT driven_by FROM check_requests WHERE id=?1",
                    (row.id.clone(),),
                )
                .await
                .map_err(|error| format!("read check request {}: {error}", row.id))?;
            if driver.is_none_or(|driver| driver == this_runner()) {
                rearm(orch, &db, row.clone()).await;
            }
        }
        let current = load_request_by_id(&db, &row.id).await?.unwrap_or(row);
        let Some(lane) = current.merge_queue.as_ref().map(|lane| lane.lane.clone()) else {
            continue;
        };
        lanes.insert(
            lane,
            MergeQueueLaneStatus {
                request_id: current.id,
                state: current.state,
                observation_id: current.observation_id,
            },
        );
    }
    Ok(lanes)
}

/// Cancel every open lane of a batch: the one way a merge-queue lane is
/// interrupted. Idempotent; a settled lane is left as it settled. Returns the
/// lanes it asked to cancel.
pub async fn abort_merge_queue_batch(
    orch: &Orchestrator,
    batch_id: &str,
    reason: &str,
) -> Result<Vec<String>, String> {
    let by = format!("merge-queue:{reason}");
    let mut cancelled = Vec::new();
    for (db, row) in batch_rows(orch, batch_id).await? {
        if !row.is_open() {
            continue;
        }
        cancel_row(orch, &db, &row, &by).await?;
        cancelled.push(row.id);
    }
    Ok(cancelled)
}

/// Drive one lane: resolve its suite at the candidate as its own base, run it
/// in its seat, and settle the row with what it produced.
pub(super) async fn drive(orch: &Orchestrator, db: Arc<LocalDb>, id: &str) {
    let Some(row) = load_for_drive(&db, id).await else {
        return;
    };
    if !row.is_open() {
        return;
    }
    if let Some(by) = &row.cancel_requested_by {
        settle(orch, &db, &row, cancelled_answer(&row, by)).await;
        return;
    }
    let failed = |error: String| CheckRequestAnswer::Failed { error };
    let (Some(lane), Some(commit)) = (row.merge_queue.clone(), row.commit_sha.clone()) else {
        settle(
            orch,
            &db,
            &row,
            failed("a merge-queue lane names no batch or candidate".into()),
        )
        .await;
        return;
    };
    let project = match project_facts(&db, &row.project_id).await {
        Ok(project) => project,
        Err(error) => {
            settle(orch, &db, &row, failed(error)).await;
            return;
        }
    };
    let contract = lane_contract(
        orch,
        db.clone(),
        &row.project_id,
        project,
        &commit,
        &row.suite,
        row.placement().as_ref(),
        row.selection,
    )
    .await;
    let contract = match contract {
        Ok(contract) => contract,
        Err(error) => {
            settle(orch, &db, &row, failed(error)).await;
            return;
        }
    };
    if let Err(error) =
        crate::execution::checks::manual::record_request_resolution(&db, id, &contract, None).await
    {
        settle(orch, &db, &row, failed(error.to_string())).await;
        return;
    }
    note_at_resolution(orch, &db, id).await;
    let producer = lane_producer(orch, &db, &row.project_id, id, &lane).await;
    let (progress, writer) = progress_writer(orch, db.clone(), id.to_string());
    let result = crate::execution::checks::execute_check_contract(
        orch,
        db.clone(),
        contract,
        producer,
        false,
        progress,
    )
    .await;
    let _ = writer.await;
    let answer = match result {
        Ok(result) => CheckRequestAnswer::Complete {
            result: Box::new(result),
        },
        Err(error) => failed(error),
    };
    conclude(orch, &db, id, row, answer).await;
}
