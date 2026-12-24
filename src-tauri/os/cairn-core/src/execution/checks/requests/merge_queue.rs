use super::*;
use crate::execution::checks::CheckConsumer;
use crate::fleet::MergeQueueReadinessFleetInternal as _;
use cairn_db::storage::check_request_payloads::context_base;
use std::collections::BTreeMap;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum MergeQueueIsolation {
    Shared,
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

#[derive(Debug, Clone)]
pub struct SealedLane {
    pub lane_key: String,
    pub suite: String,
    pub selection: RequestedSelection,
    pub executor: Option<cairn_common::executor_protocol::ExecutorSelector>,
}

#[derive(Debug, Clone)]
pub struct MergeQueueBatchSubmission {
    pub batch_id: String,
    pub project_id: String,
    pub candidate_sha: String,
    pub tree_oid: String,
    pub recovery: bool,
    pub isolation: MergeQueueIsolation,
    pub sealed_lanes: Vec<SealedLane>,
}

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

    pub(crate) fn seat(&self, project_id: &str) -> cairn_fleet::seat::CheckSeat {
        cairn_fleet::seat::CheckSeat::MergeQueue {
            recovery: self.recovery,
            cell: cairn_fleet::seat::MergeQueueCell {
                affinity_key: cell_key(project_id, &self.lane),
                companion_group: (self.isolation == MergeQueueIsolation::Batch)
                    .then(|| companion_group(project_id, &self.batch_id)),
                warm_executor: None,
            },
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MergeQueueLaneStatus {
    pub request_id: String,
    pub state: String,
    pub observation_id: Option<String>,
}

pub fn lane_request_id(batch_id: &str, lane_key: &str) -> String {
    format!("mq:{batch_id}:{lane_key}")
}

pub fn cell_key(project_id: &str, lane_key: &str) -> String {
    format!("merge-queue:{project_id}:{lane_key}")
}

pub(crate) fn merge_queue_owner(project_id: &str) -> String {
    format!("merge-queue:{project_id}")
}

const REQUESTER: &str = "merge-queue";

pub const EXACT_BASE_BATCH_PREFIX: &str = "base:";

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
    unpinned_own_base: bool,
) -> Result<crate::execution::checks::manual::CheckContractSnapshot, String> {
    crate::execution::checks::manual::resolve_revision_contract(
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
        unpinned_own_base,
    )
    .await
}

pub(crate) async fn open_lanes_compatible(
    orch: &Orchestrator,
    project_id: &str,
    batch_id: &str,
    original_sha: &str,
    replayed_sha: &str,
    lanes: &[(SealedLane, SealedLane)],
) -> Result<bool, String> {
    if lanes.is_empty() {
        return Ok(false);
    }
    let db = request_db(orch, project_id).await?;
    let project = project_facts(&db, project_id).await?;
    for (original, replayed) in lanes {
        if original.lane_key != replayed.lane_key {
            return Ok(false);
        }
        let id = lane_request_id(batch_id, &original.lane_key);
        // WHY: A new resolution of the old SHA can read a newer Workspace configuration.
        // The request's environment key is only recorded for plans eligible for reuse.
        let context = context_base("check_requests");
        let filed = db
            .query_opt(
                format!(
                    "SELECT suite, input_hash, {context} FROM check_requests
                     WHERE project_id=?1 AND id=?2 AND merge_queue_batch_id=?3
                       AND merge_queue_lane=?4 AND commit_sha=?5 AND consumer='merge_queue'
                       AND state IN {OPEN_STATES} AND cancel_requested_by IS NULL
                       AND reuse_environment_hash IS NOT NULL
                       AND input_hash IS NOT NULL AND {context} IS NOT NULL"
                ),
                (
                    project_id.to_string(),
                    id,
                    batch_id.to_string(),
                    original.lane_key.clone(),
                    original_sha.to_string(),
                ),
                |row| Ok((row.text(0)?, row.text(1)?, row.text(2)?)),
            )
            .await
            .map_err(|error| error.to_string())?;
        let Some((suite, input_hash, context)) = filed else {
            return Ok(false);
        };
        let filed: crate::execution::checks::manual::ManualCheckRecoveryContext =
            serde_json::from_str(&context).map_err(|error| error.to_string())?;
        if suite != original.suite || input_hash.is_empty() || filed.governing_revision.is_none() {
            return Ok(false);
        }
        let contract = lane_contract(
            orch,
            db.clone(),
            project_id,
            project.clone(),
            replayed_sha,
            &replayed.suite,
            lane_placement(replayed)?.as_ref(),
            replayed.selection,
            true,
        )
        .await?;
        if !contract.context.cacheable
            || contract.plan.reuse_refusal.is_some()
            || contract.context.input_hash != input_hash
            || contract.plan.name != suite
            || Some(contract.plan.command.as_str()) != filed.command.as_deref()
            || contract.related.is_some() != filed.related.is_some()
            || contract.placement.selector != filed.placement.selector
        {
            return Ok(false);
        }
    }
    Ok(true)
}

async fn lane_producer(
    orch: &Orchestrator,
    db: &LocalDb,
    project_id: &str,
    id: &str,
    lane: &MergeQueueRowLane,
) -> crate::execution::checks::CheckRunProducer {
    let mut seat = lane.seat(project_id);
    if let cairn_fleet::seat::CheckSeat::MergeQueue { cell, .. } = &mut seat {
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
            None,
        )
        .await?;
        if accepted.id != id {
            return Err(format!("merge-queue lane {id} joined a different request"));
        }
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

pub const EXACT_BASE_ATTEMPTS: u32 = 3;

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ExactBaseFiling {
    Filed(String),
    Exhausted { attempts: u32, reason: String },
}

fn exact_base_batch(project_id: &str, base_sha: &str, attempt: u32) -> String {
    format!("{EXACT_BASE_BATCH_PREFIX}{project_id}:{base_sha}:{attempt}")
}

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
        let capture =
            super::super::manual::capture_integration_baseline(orch, &db, project_id, base_sha)
                .await?;
        let provenance = capture.map(|capture| RequestCacheProvenance {
            caller: crate::runs::branch::RequestedCacheCaller::IntegrationBaseline,
            filing_capture: Some(capture),
        });
        let accepted = accept_row(
            &db,
            &spec,
            &lane.suite,
            &Coordinate::Commit(base_sha.to_string()),
            Some(&id),
            None,
            false,
            Some(&facts),
            provenance.as_ref(),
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

const READINESS_BATCH: &str = "readiness";

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum MergeQueueReadiness {
    Ready,
    LaneBusy,
    PlatformUnavailable,
}

pub async fn merge_queue_pool_ready(
    orch: &Orchestrator,
    project_id: &str,
    revision: &str,
    isolation: MergeQueueIsolation,
    lanes: &[SealedLane],
) -> Result<MergeQueueReadiness, String> {
    let Some(wires) = merge_queue_lane_wires(orch, project_id, revision, isolation, lanes).await?
    else {
        return Ok(MergeQueueReadiness::LaneBusy);
    };
    Ok(if orch.fleet.merge_queue_ready_for(orch, wires).await? {
        MergeQueueReadiness::Ready
    } else {
        MergeQueueReadiness::PlatformUnavailable
    })
}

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
                    "SELECT id FROM check_requests INDEXED BY idx_check_requests_merge_queue_lane
                      WHERE project_id=?1 AND merge_queue_lane=?2 AND merge_queue_lane IS NOT NULL
                        AND state IN {OPEN_STATES} LIMIT 1"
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
            false,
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

async fn warm_executor(
    orch: &Orchestrator,
    db: &LocalDb,
    project_id: &str,
    lane: &str,
    except: &str,
) -> Option<String> {
    let machine = db
        .query_opt_text(
            "SELECT executor FROM check_requests INDEXED BY idx_check_requests_merge_queue_lane
              WHERE project_id=?1 AND merge_queue_lane=?2 AND merge_queue_lane IS NOT NULL
                AND id<>?3 AND executor IS NOT NULL
              ORDER BY state_since_ms DESC LIMIT 1",
            (project_id.to_string(), lane.to_string(), except.to_string()),
        )
        .await
        .ok()
        .flatten()?;
    orch.fleet.executor_ids_named(&machine).into_iter().next()
}

async fn batch_rows(
    orch: &Orchestrator,
    batch_id: &str,
) -> Result<Vec<(Arc<LocalDb>, CheckRequestRow)>, String> {
    let mut found = Vec::new();
    for db in orch.db.all_dbs().await {
        let rows = db
            .query_all(
                format!(
                    "SELECT {ROW_COLUMNS} FROM check_requests INDEXED BY idx_check_requests_merge_queue_batch
                      WHERE merge_queue_batch_id=?1 AND merge_queue_batch_id IS NOT NULL"
                ),
                (batch_id.to_string(),),
                CheckRequestRow::from_row,
            )
            .await
            .map_err(|error| format!("read merge-queue batch {batch_id}: {error}"))?;
        found.extend(rows.into_iter().map(|row| (db.clone(), row)));
    }
    Ok(found)
}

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

pub(crate) async fn merge_queue_batch_lanes_drained(
    orch: &Orchestrator,
    batch_id: &str,
    reason: &str,
) -> Result<bool, String> {
    orch.fleet.await_restart_adoptions_loaded().await;
    abort_merge_queue_batch(orch, batch_id, reason).await?;
    let rows = batch_rows(orch, batch_id).await?;
    let mut drained = true;
    for (_, row) in rows {
        let driver_drained = !driving(&row.id);
        let fleet_drained = orch.fleet.cancel_and_check_merge_queue_lane(&row.id)?;
        drained &= !row.is_open() && driver_drained && fleet_drained;
    }
    Ok(drained)
}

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
        false,
    )
    .await;
    let mut contract = match contract {
        Ok(contract) => contract,
        Err(error) => {
            settle(orch, &db, &row, failed(error)).await;
            return;
        }
    };
    if lane.batch_id.starts_with(EXACT_BASE_BATCH_PREFIX) {
        let dispatch = async {
            let provenance = db.query_opt_text(
                "SELECT cache_provenance_json FROM check_requests WHERE id=?1 AND cache_provenance_json IS NOT NULL",
                (id.to_string(),),
            ).await.map_err(|error| error.to_string())?;
            let capture = provenance
                .map(|json| serde_json::from_str::<RequestCacheProvenance>(&json))
                .transpose().map_err(|error| error.to_string())?
                .and_then(|provenance| match provenance.caller {
                    crate::runs::branch::RequestedCacheCaller::IntegrationBaseline => provenance.filing_capture,
                    _ => None,
                });
            super::super::manual::attach_integration_cache_capture(
                orch, &db, &mut contract, id, capture,
            ).await
        }.await;
        if let Err(error) = dispatch {
            settle(orch, &db, &row, failed(error)).await;
            return;
        }
    }
    if let Err(error) =
        crate::execution::checks::manual::record_request_resolution(&db, id, &contract, None).await
    {
        settle(orch, &db, &row, failed(error.to_string())).await;
        return;
    }
    note_at_resolution(orch, &db, id).await;
    if !load_for_drive(&db, id)
        .await
        .is_some_and(|row| row.is_open() && row.cancel_requested_by.is_none())
    {
        return;
    }
    let producer = lane_producer(orch, &db, &row.project_id, id, &lane).await;
    let (progress, writer) = progress_writer(orch, db.clone(), id.to_string(), None);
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

#[cfg(test)]
mod tests {
    use super::*;
    use crate::execution::selection::CheckScope;
    use crate::orchestrator::landing::transaction::{
        merge_queue_pin_ref, pin_merge_queue_candidate, retire_merge_queue_pin,
    };
    use crate::orchestrator::merge_queue::{
        scope::{classify, GitTree, ScopeConfig},
        screen::{screen, CandidateIdentity, ScreenMember},
        seal::{seal, CandidateRegenerator, RegeneratedPaths},
    };
    use cairn_core_base::{
        db::DbState, jj, services::testing::TestServicesBuilder, storage::SearchIndex,
    };
    use std::path::Path;

    const CONFIG: &str = r#"checks:
  rust-lint:
    mergeQueue: { lane: heavy, selection: full }
    command: bun run check:rust
    fullCommand: CAIRN_CHECK_RAW=1 bun run check:rust
    impact: ["src/**"]
  rust-tests:
    mergeQueue: { lane: heavy }
    command: bun run test:rust {changedFiles}
    fullCommand: bun run test:rust:full
    executor: { requiredToolchains: [bun, rust] }
    impact: ["src/**"]
  source-audits:
    mergeQueue: { lane: fast }
    command: bun run check:source-audits
    impact: ["src/**"]
"#;

    struct NoRegeneration;

    impl CandidateRegenerator for NoRegeneration {
        fn regenerate(
            &self,
            _: &crate::config::project_settings::LandingRegenerateRule,
            _: &str,
        ) -> Result<RegeneratedPaths, String> {
            panic!("fixture has no regeneration rules")
        }
    }

    fn git(repo: &Path, args: &[&str]) -> String {
        let output = crate::env::git()
            .current_dir(repo)
            .args([
                "-c",
                "user.name=Test",
                "-c",
                "user.email=test@cairn.invalid",
                "-c",
                "commit.gpgsign=false",
            ])
            .args(args)
            .output()
            .unwrap();
        assert!(
            output.status.success(),
            "git {args:?}: {}",
            String::from_utf8_lossy(&output.stderr)
        );
        String::from_utf8(output.stdout).unwrap().trim().to_owned()
    }

    #[tokio::test]
    async fn matching_git_pin_retry_restores_sealed_lane_planning() {
        let temp = tempfile::tempdir().unwrap();
        let repo = temp.path().join("repo");
        let config_dir = temp.path().join("config");
        std::fs::create_dir_all(repo.join(".cairn")).unwrap();
        std::fs::create_dir_all(repo.join("src")).unwrap();
        std::fs::create_dir(&config_dir).unwrap();
        git(&repo, &["init", "-q", "-b", "main"]);
        std::fs::write(repo.join(".cairn/config.yaml"), CONFIG).unwrap();
        std::fs::write(repo.join("src/lib.rs"), "pub const VALUE: u32 = 1;\n").unwrap();
        git(&repo, &["add", "."]);
        git(&repo, &["commit", "-qm", "base"]);
        let base = git(&repo, &["rev-parse", "HEAD"]);
        git(&repo, &["checkout", "-qb", "member"]);
        std::fs::write(repo.join("src/lib.rs"), "pub const VALUE: u32 = 2;\n").unwrap();
        git(&repo, &["commit", "-qam", "member"]);
        let member = git(&repo, &["rev-parse", "HEAD"]);
        git(&repo, &["checkout", "-q", "main"]);

        let db = Arc::new(
            LocalDb::open_migrated_for_test(config_dir.join("checks.db"))
                .await
                .unwrap(),
        );
        db.execute_script(
            "INSERT INTO workspaces(id,name,created_at,updated_at) VALUES('w','W',1,1);".to_owned(),
        )
        .await
        .unwrap();
        db.execute(
            "INSERT INTO projects(id,workspace_id,name,key,repo_path,default_branch,created_at,updated_at)
             VALUES('p','w','P','proj',?1,'main',1,1)",
            (repo.to_str().unwrap(),),
        ).await.unwrap();
        crate::projects::library_trust::trust_for_test(&db, "p").await;
        let search = Arc::new(SearchIndex::open_or_create(config_dir.join("search")).unwrap());
        let orch = Orchestrator::builder(
            Arc::new(DbState::new(db.clone(), search)),
            Arc::new(TestServicesBuilder::new().build()),
            config_dir.clone(),
            crate::surface_testing::surface_ports(),
        )
        .build();
        let jj = jj::environment(&orch.jj_binary_path, &config_dir);
        let store = jj::coordinate_repository(&jj, &config_dir, &repo).unwrap();
        let git_dir = repo.join(".git");
        let identity = CandidateIdentity {
            name: "Cairn merge queue".into(),
            email: "queue@cairn.invalid".into(),
            timestamp: 1_765_000_000,
        };
        let screened = screen(
            &git_dir,
            &base,
            &[ScreenMember {
                entry_id: "member".into(),
                head_sha: member.clone(),
            }],
            &identity,
        )
        .unwrap();
        assert_eq!(screened.included().count(), 1);
        let config = ScopeConfig::in_tree(&GitTree::read(&git_dir, &base).unwrap()).unwrap();
        let admitted =
            classify(&git_dir, &base, &screened.tip, Some(&config), Some(&config)).unwrap();
        let sealed = seal(&git_dir, &screened, &identity, &admitted, &NoRegeneration).unwrap();
        let sha = sealed.candidate_sha.as_str();
        assert_ne!(sha, member);
        assert_ne!(sha, base);
        let refs_before = git(
            &repo,
            &[
                "for-each-ref",
                "--format=%(refname) %(objectname)",
                "refs/heads",
                "refs/tags",
            ],
        );
        let batch = "sealed-batch";
        let pin = merge_queue_pin_ref(batch);
        git(&repo, &["update-ref", &pin, sha, ""]);
        assert_eq!(git(&repo, &["rev-parse", &pin]), sha);
        assert!(cairn_vcs::merge_base(&store, sha, &base).await.is_err());
        let project = project_facts(&db, "p").await.unwrap();
        let lanes = crate::orchestrator::merge_queue::ports::sealed_lanes(&sealed.scope);
        assert_eq!(lanes.len(), 3);
        let contract = |suite| {
            let lane = lanes.iter().find(|lane| lane.suite == suite).unwrap();
            assert!(lane.executor.is_none());
            lane_contract(
                &orch,
                db.clone(),
                "p",
                project.clone(),
                sha,
                &lane.suite,
                None,
                lane.selection,
                false,
            )
        };
        assert!(lanes.iter().any(|lane| {
            lane.suite == "rust-lint" && lane.selection == RequestedSelection::Full
        }));
        let error = contract("rust-lint").await.unwrap_err();
        assert!(
            error.contains("the fork point of") && error.contains(sha),
            "{error}"
        );

        pin_merge_queue_candidate(&orch, &project.repo_path, batch, sha)
            .await
            .unwrap();
        assert_eq!(
            cairn_vcs::merge_base(&store, sha, &base)
                .await
                .unwrap()
                .base,
            base
        );
        for (suite, command) in [
            ("rust-lint", "CAIRN_CHECK_RAW=1 bun run check:rust"),
            ("rust-tests", "bun run test:rust:full"),
            ("source-audits", "bun run check:source-audits"),
        ] {
            let snapshot = contract(suite)
                .await
                .unwrap_or_else(|error| panic!("{suite}: {error}"));
            assert_eq!(snapshot.context.commit_sha, sha);
            assert!(!snapshot.context.input_hash.is_empty(), "{suite}");
            assert_eq!(snapshot.plan.name, suite);
            assert_eq!(snapshot.plan.scope, CheckScope::Full);
            assert_eq!(snapshot.plan.command, command);
            assert_eq!(snapshot.change.repository, store);
            assert_eq!(snapshot.change.head, sha);
            assert_eq!(snapshot.change.target, sha);
            assert_eq!(snapshot.change.base, sha);
            assert!(snapshot.change.changed.is_empty());
        }

        let lane = lanes
            .iter()
            .find(|lane| lane.suite == "rust-tests")
            .unwrap();
        let spec = CheckRequestSpec {
            consumer: CheckConsumer::MergeQueue,
            priority: cairn_common::wire_vocabulary::CellPriority::WriteCheck,
            project_id: "p".into(),
            project_key: project.key.clone(),
            suite: lane.suite.clone(),
            revision: Some(sha.into()),
            subject_job_id: merge_queue_owner("p"),
            placement: None,
            retry: false,
            requester_ref: REQUESTER.into(),
            requester_job_id: None,
            cadence: Some(CheckConsumer::MergeQueue.cadence()),
            selection: lane.selection,
            paced_origin: false,
        };
        let request = lane_request_id(batch, &lane.lane_key);
        accept_row(
            &db,
            &spec,
            &lane.suite,
            &Coordinate::Commit(sha.into()),
            Some(&request),
            None,
            false,
            Some(&MergeQueueRowLane {
                batch_id: batch.into(),
                lane: lane.lane_key.clone(),
                recovery: false,
                isolation: MergeQueueIsolation::Batch,
            }),
            None,
        )
        .await
        .unwrap();
        git(&repo, &["read-tree", sha]);
        let changed_candidate = |path: &str, contents: &str| {
            std::fs::write(repo.join(path), contents).unwrap();
            git(&repo, &["add", path]);
            let tree = git(&repo, &["write-tree"]);
            git(&repo, &["commit-tree", &tree, "-p", &base, "-m", path])
        };
        let disjoint = changed_candidate("README.md", "different content\n");
        let intersecting = changed_candidate("src/lib.rs", "pub const VALUE: u32 = 3;\n");
        git(&repo, &["read-tree", &disjoint]);
        let refuses_reuse = changed_candidate(
            ".cairn/config.yaml",
            &CONFIG.replace("    executor: { requiredToolchains: [bun, rust] }\n", ""),
        );
        let pairs = [(lane.clone(), lane.clone())];
        let compare = |replay| open_lanes_compatible(&orch, "p", batch, sha, replay, &pairs);
        let refs_at_probe = git(&repo, &["for-each-ref"]);
        assert!(!compare(&disjoint).await.unwrap());
        crate::execution::checks::manual::record_request_resolution(
            &db,
            &request,
            &contract(&lane.suite).await.unwrap(),
            None,
        )
        .await
        .unwrap();
        assert!(compare(&disjoint).await.unwrap());
        assert!(!compare(&intersecting).await.unwrap());
        assert!(!compare(&refuses_reuse).await.unwrap());
        assert_eq!(git(&repo, &["for-each-ref"]), refs_at_probe);
        assert!(cairn_vcs::merge_base(&store, &disjoint, &base)
            .await
            .is_err());

        let replacement_batch = "replacement-batch";
        pin_merge_queue_candidate(&orch, &project.repo_path, replacement_batch, &disjoint)
            .await
            .unwrap();
        let original = contract(&lane.suite).await.unwrap();
        let replacement = lane_contract(
            &orch,
            db.clone(),
            "p",
            project.clone(),
            &disjoint,
            &lane.suite,
            None,
            lane.selection,
            false,
        )
        .await
        .unwrap();
        assert_ne!(original.context.tree_hash, replacement.context.tree_hash);
        let environment = crate::execution::checks::planning::effective_verdict_environment_hash(
            &original.plan,
            &[],
        );
        let semantics = cairn_checkenv::check_semantics_identity();
        let schema = crate::execution::check_identity::CHECK_RESULT_SCHEMA_VERSION as i64;
        let platform = &original.plan.verdict_platforms[0];
        for (id, reusable, environment, semantics, expected) in [
            ("nonreusable", 0_i64, environment.as_str(), semantics, None),
            ("other-environment", 1, "other", semantics, None),
            ("other-semantics", 1, environment.as_str(), "other", None),
            (
                "reusable",
                1,
                environment.as_str(),
                semantics,
                Some("reusable"),
            ),
        ] {
            db.execute(
                "INSERT INTO check_result_observations(
                     id,project_id,commit_sha,tree_hash,check_name,input_hash,environment_fingerprint,
                     exit_code,verdict,complete,reusable,parser_version,result_schema_version,
                     ran_at,duration_ms,cadence,output_tail,public_handle,verdict_platform,job_id,
                     runner_build_id,check_semantics_id,verdict_environment_hash,config_source,defined_by_commit_sha)
                 VALUES(?1,'p',?2,?3,?4,?5,?1,0,'passed',1,?6,1,?7,10,1,'merge_queue','ok',?1,?8,
                     'merge-queue:p','source-v1:test',?9,?10,'in_tree',?2)",
                cairn_db::turso::params![
                    id, sha, original.context.tree_hash.as_str(), lane.suite.as_str(),
                    original.context.input_hash.as_str(), reusable, schema, platform.as_str(),
                    semantics, environment,
                ],
            )
            .await
            .unwrap();
            db.execute(
                "INSERT INTO check_result_cache(
                     project_id,tree_hash,input_hash,check_name,environment_fingerprint,
                     result_schema_version,source_observation_id,exit_code,passed,output_tail,
                     duration_ms,ran_at,verdict_platform,verdict_environment_hash,config_source,defined_by_commit_sha)
                 VALUES('p',?2,?3,?4,?1,?5,?1,0,1,'ok',1,10,?6,?7,'in_tree',?8)",
                cairn_db::turso::params![
                    id, original.context.tree_hash.as_str(), original.context.input_hash.as_str(),
                    lane.suite.as_str(), schema, platform.as_str(), environment, sha,
                ],
            )
            .await
            .unwrap();
            let reused = crate::execution::checks::reusable_verdict_for_plan(
                db.clone(),
                "p",
                &replacement.governing_revision,
                &replacement.plan,
                &replacement.context.input_hash,
                &[],
            );
            assert_eq!(
                reused
                    .as_ref()
                    .map(|verdict| verdict.source_observation_id.as_str()),
                expected,
                "{id}",
            );
        }
        retire_merge_queue_pin(
            &orch,
            &project.repo_path,
            replacement_batch,
            Some(&disjoint),
        )
        .await
        .unwrap();

        let duplicate = "duplicate-batch";
        pin_merge_queue_candidate(&orch, &project.repo_path, duplicate, sha)
            .await
            .unwrap();
        assert!(
            retire_merge_queue_pin(&orch, &project.repo_path, batch, Some(&base))
                .await
                .is_err()
        );
        retire_merge_queue_pin(&orch, &project.repo_path, batch, Some(sha))
            .await
            .unwrap();
        assert!(git(&repo, &["for-each-ref", &pin]).is_empty());
        assert_eq!(
            git(&repo, &["rev-parse", &merge_queue_pin_ref(duplicate)]),
            sha
        );
        assert!(cairn_vcs::merge_base(&store, sha, &base).await.is_ok());

        git(
            &repo,
            &["update-ref", "-d", &merge_queue_pin_ref(duplicate), sha],
        );
        for _ in 0..2 {
            retire_merge_queue_pin(&orch, &project.repo_path, duplicate, Some(sha))
                .await
                .unwrap();
            let visible = jj
                .run(
                    &store,
                    &[
                        "--ignore-working-copy",
                        "log",
                        "--no-graph",
                        "-r",
                        "all()",
                        "-T",
                        r#"commit_id ++ "\n""#,
                    ],
                    "list visible commits after pin retirement",
                )
                .unwrap();
            assert!(!visible.lines().any(|id| id == sha));
        }
        assert!(git(&repo, &["for-each-ref", "refs/cairn/merge-queue"]).is_empty());
        assert_eq!(
            git(
                &repo,
                &[
                    "for-each-ref",
                    "--format=%(refname) %(objectname)",
                    "refs/heads",
                    "refs/tags"
                ]
            ),
            refs_before,
        );
    }
}
