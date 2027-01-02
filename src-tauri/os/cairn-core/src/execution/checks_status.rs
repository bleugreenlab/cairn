use crate::config::project_settings::{CheckCommand, CheckWhen};
use crate::execution::cache::{HeadVerdictKeys, OwnedHeadVerdictKeys};
use crate::execution::check_parsers::ParsedCheckResult;
use crate::execution::checks::load_checks_contract_at_revision;
use crate::execution::checks_base::{attribute_lanes, failing_tests, BaseAttribution};
use crate::execution::checks_turn_end::{
    read_turn_end_log_tail, resolve_job_coords, JobCoords, WavePlan,
};
use crate::execution::inputs::{
    any_check_declares_inputs, ResolvedInputs, TreeBlobs, TreeSnapshot,
};
use crate::execution::lane_classification::{classify_lane, incidents_for_reds};
use crate::execution::main_incidents_store::OpenTestIncidents;
use crate::orchestrator::generation_cache::GenerationCache;
use crate::orchestrator::Orchestrator;
use cairn_checks::cache::head_verdicts_conn;
use cairn_checks::check_identity::{check_input_hashes_under_semantics, ChangeBasis};
use cairn_checks::contract::{CommitChecksContract, CommitChecksContractError};
use cairn_checks::failure::CheckFailureKind;
use cairn_checks::status::{lane::*, range::*, wake::*, wording::*};
pub use cairn_checks::verdict::*;
use cairn_config::project_source::ConfigRevision;
use cairn_core_base::jj::{logical_changed_files, logical_tree_hash};
use cairn_core_base::storage::{LocalDb, RowExt};
use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use std::future::Future;
use std::path::Path;
use std::sync::atomic::{AtomicU64, Ordering as AtomicOrdering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

#[doc(hidden)]
pub struct NodeCheckStatusCache {
    cache: GenerationCache<Vec<NodeCheckStatus>>,
    projects: Mutex<HashMap<String, String>>,
    pub contracts: Mutex<HashMap<(ConfigRevision, String), Arc<CommitChecksContract>>>,
    ranges: Arc<RangeMemo>,
    settled_projection_reads: AtomicU64,
    live_window_reads: AtomicU64,
    platform_gaps: Arc<Mutex<PlatformGapMemo>>,
    projected_ranges: Mutex<HashMap<String, ProjectedRanges>>,
}

#[derive(Default)]
struct ProjectedRanges {
    by_head: HashMap<String, String>,
    live: Option<(String, String)>,
}

const PROJECTED_HEADS: usize = 16;

type PlatformGapMemo =
    HashMap<(String, String, String), Arc<Vec<crate::execution::platform_gaps::PlatformGap>>>;

pub(crate) fn wave_cadence(orch: &Orchestrator, job_id: &str) -> WaveCadence {
    WaveCadence::new(
        orch.turn_end_checks_in_flight(job_id),
        orch.write_checks_in_flight(job_id),
    )
}

impl NodeCheckStatusCache {
    fn with_job_ranges<T>(&self, job_id: &str, f: impl FnOnce(&mut ProjectedRanges) -> T) -> T {
        let mut ranges = self
            .projected_ranges
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        if ranges.len() >= CONTRACT_MEMO_LIMIT && !ranges.contains_key(job_id) {
            ranges.clear();
        }
        f(ranges.entry(job_id.to_string()).or_default())
    }

    #[doc(hidden)]
    pub fn remember_projected_range(&self, job_id: &str, head: &str, base: &str) {
        self.with_job_ranges(job_id, |ranges| {
            if ranges.by_head.len() >= PROJECTED_HEADS && !ranges.by_head.contains_key(head) {
                ranges.by_head.clear();
            }
            ranges.by_head.insert(head.to_string(), base.to_string());
        });
    }

    #[doc(hidden)]
    pub fn remember_live_range(&self, job_id: &str, head: &str, base: &str) {
        self.with_job_ranges(job_id, |ranges| {
            ranges.live = Some((head.to_string(), base.to_string()));
        });
    }

    #[doc(hidden)]
    pub fn projected_range(&self, job_id: &str, head: Option<&str>) -> Option<(String, String)> {
        let ranges = self
            .projected_ranges
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        let ranges = ranges.get(job_id)?;
        match head {
            Some(head) => ranges
                .by_head
                .get(head)
                .map(|base| (head.to_string(), base.clone())),
            None => ranges.live.clone(),
        }
    }
}

const LIVE_CHECK_POLL_WINDOW: Duration = Duration::from_secs(1);

const SLOW_STATUS_LOG_THRESHOLD: Duration = Duration::from_secs(1);

fn red_is_mains(lane: &NodeCheckStatus, incidents: &OpenTestIncidents) -> bool {
    classify_lane(lane, false, incidents)
        .1
        .is_some_and(|own| own.is_red())
}

pub fn submitted_gate_refusals(
    lanes: &[NodeCheckStatus],
    head: &str,
    incidents: &OpenTestIncidents,
) -> Vec<String> {
    let head = &head[..head.len().min(12)];
    lanes
        .iter()
        .filter(|lane| is_gate_policy(&lane.policy))
        .filter_map(|lane| {
            let name = &lane.name;
            match gate_lane(lane) {
                GateLane::Clear => None,
                GateLane::Failed if red_is_mains(lane, incidents) => None,
                GateLane::Failed => Some(format!("gate check '{name}' failed at {head}")),
                GateLane::NoVerdict(why) => Some(format!(
                    "gate check '{name}' has no verdict at {head} ({why})"
                )),
            }
        })
        .collect()
}

#[derive(Debug, Default, PartialEq, Eq)]
pub struct ArmedMergeChecks {
    pub failed: Vec<String>,
    pub unverified: Vec<String>,
    pub unrequested: Vec<String>,
    pub recovering: Vec<String>,
}

const KINDS_A_REVIEW_WAVE_RETRIES: [CheckFailureKind; 5] = [
    CheckFailureKind::Capacity,
    CheckFailureKind::Infrastructure,
    CheckFailureKind::NotPlaceable,
    CheckFailureKind::ConfigUnreadable,
    CheckFailureKind::UnknownExecutorName,
];

fn recovers_without_a_request(lane: &NodeCheckStatus, producer_busy: bool) -> bool {
    if lane.is_compile_held() {
        return true;
    }
    let runs_in_a_wave =
        [CheckWhen::Write.as_str(), CheckWhen::Review.as_str()].contains(&lane.when.as_str());
    runs_in_a_wave
        && (producer_busy
            || lane
                .failure_kind
                .as_deref()
                .and_then(CheckFailureKind::from_stored)
                .is_some_and(|kind| KINDS_A_REVIEW_WAVE_RETRIES.contains(&kind)))
}

pub fn armed_merge_checks(
    lanes: &[NodeCheckStatus],
    incidents: &OpenTestIncidents,
) -> ArmedMergeChecks {
    let mut result = ArmedMergeChecks::default();
    for lane in lanes {
        if lane.when == CheckWhen::Main.as_str() {
            continue;
        }
        match gate_lane(lane) {
            GateLane::Clear => {}
            GateLane::Failed if red_is_mains(lane, incidents) => {}
            GateLane::Failed => result.failed.push(lane.name.clone()),
            GateLane::NoVerdict(_) => result.unverified.push(lane.name.clone()),
        }
    }
    result
}

pub async fn armed_merge_checks_at_head(
    orch: &Orchestrator,
    job_id: &str,
    head: &str,
) -> Result<ArmedMergeChecks, String> {
    use crate::execution::checks::{handoff, requests};

    let db = cairn_core_base::routing::owning_db_for_job(&orch.db, job_id)
        .await
        .map_err(|error| error.to_string())?;
    let coords = resolve_job_coords(&db, job_id)
        .await?
        .ok_or_else(|| format!("job {job_id} has no node coordinates"))?;
    let (declared, applicable) = declared_and_applicable_at(orch, &db, job_id, &coords, head)
        .await
        .ok_or_else(|| format!("the checks contract at {head} is unreadable"))?;
    let context =
        crate::execution::checks::batch_context::batch_cadence_context(orch, job_id).await;
    let suites = handoff::handoff_suites(&declared, context, applicable.as_ref());
    let batch = handoff::batch_suites(&declared, context, applicable.as_ref());
    let unchanged: HashSet<String> = if batch.is_empty() {
        HashSet::new()
    } else {
        crate::execution::review_verdicts::proven_unchanged_predecessors(
            &db,
            &coords.project_id,
            &coords.branch,
            head,
        )
        .await?
        .into_iter()
        .map(|step| step.head)
        .collect()
    };
    // WHY: Open requests are read before the ledger: a request closes only after its verdict is
    // recorded, so the reverse order could pair a closed retry with the failure it replaced. The
    // producer's turn and waves are read before it too, for the same reason.
    let open = requests::open_requests_answering(&db, &coords.project_id, job_id, head).await?;
    let producer_busy = crate::messages::delivery::head_turn_for_job_async(orch, job_id).await
        != cairn_checks::status::settlement::HeadTurn::Idle
        || crate::execution::checks_settlement::wave_in_flight(orch, job_id).await?;
    let lanes = node_check_statuses_at_head(orch, job_id, head)
        .await
        .ok_or_else(|| format!("the check ledger at {head} is unavailable"))?;
    let incidents = incidents_for_reds(&db, &coords.project_id, &lanes).await?;
    let (handoff_lanes, lanes): (Vec<_>, Vec<_>) = lanes.into_iter().partition(|lane| {
        [CheckWhen::Handoff.as_str(), CheckWhen::Batch.as_str()].contains(&lane.when.as_str())
    });
    let mut checks = armed_merge_checks(&lanes, &incidents);
    for suite in suites {
        let mut requests = open.iter().filter(|row| row.suite == suite);
        let lane = handoff_lanes.iter().find(|lane| lane.name == suite);
        let gate = lane.map_or_else(
            || GateLane::NoVerdict(LaneExistence::Absent.describe()),
            handoff_gate_lane,
        );
        let red = matches!(gate, GateLane::Failed)
            && !lane.is_some_and(|lane| red_is_mains(lane, &incidents));
        let waits = match gate {
            GateLane::NoVerdict(_) => true,
            _ if red => requests.next().is_some(),
            _ => requests.any(|row| {
                row.cadence.as_deref() == Some(handoff::HANDOFF)
                    && row.requester_job_id.as_deref() == Some(job_id)
            }),
        };
        if waits {
            checks.unverified.push(suite);
        } else if red {
            checks.failed.push(suite);
        }
    }
    for suite in batch {
        let mut requests = open.iter().filter(|row| {
            row.suite == suite
                && row
                    .commit_sha
                    .as_deref()
                    .is_some_and(|commit| commit == head || unchanged.contains(commit))
        });
        let at_head = handoff_lanes
            .iter()
            .find(|lane| lane.name == suite)
            .cloned();
        let lane = match at_head {
            Some(lane) if !matches!(handoff_gate_lane(&lane), GateLane::NoVerdict(_)) => Some(lane),
            _ => carried_batch_lane(orch, &db, job_id, &suite, &unchanged).await?,
        };
        let Some(lane) = lane else {
            checks.unverified.push(suite);
            continue;
        };
        let red = match handoff_gate_lane(&lane) {
            GateLane::NoVerdict(_) => {
                checks.unverified.push(suite);
                continue;
            }
            GateLane::Failed => true,
            GateLane::Clear => false,
        };
        if requests.next().is_some() {
            checks.unverified.push(suite);
        } else if red {
            checks.failed.push(suite);
        }
    }
    checks.unrequested = checks
        .unverified
        .iter()
        .filter(|suite| open.iter().all(|row| row.suite != **suite))
        .cloned()
        .collect();
    checks.recovering = lanes
        .iter()
        .chain(&handoff_lanes)
        .filter(|lane| {
            checks.unrequested.contains(&lane.name)
                && recovers_without_a_request(lane, producer_busy)
        })
        .map(|lane| lane.name.clone())
        .collect();
    Ok(checks)
}

async fn carried_batch_lane(
    orch: &Orchestrator,
    db: &LocalDb,
    job_id: &str,
    suite: &str,
    unchanged: &HashSet<String>,
) -> Result<Option<NodeCheckStatus>, String> {
    use crate::execution::checks::{handoff, requests};

    if unchanged.is_empty() {
        return Ok(None);
    }
    let tested = requests::requests_of_cadence(db, job_id, handoff::BATCH, 200)
        .await?
        .into_iter()
        .filter(|row| row.suite == suite && row.state == "recorded")
        .filter_map(|row| row.commit_sha)
        .find(|commit| unchanged.contains(commit));
    let Some(tested) = tested else {
        return Ok(None);
    };
    Ok(node_check_statuses_at_head(orch, job_id, &tested)
        .await
        .ok_or_else(|| format!("the check ledger at {tested} is unavailable"))?
        .into_iter()
        .find(|lane| lane.name == suite))
}

impl Default for NodeCheckStatusCache {
    fn default() -> Self {
        Self {
            cache: GenerationCache::new("node check projection"),
            projects: Mutex::new(HashMap::new()),
            contracts: Mutex::new(HashMap::new()),
            ranges: Arc::new(RangeMemo::default()),
            settled_projection_reads: AtomicU64::new(0),
            live_window_reads: AtomicU64::new(0),
            platform_gaps: Arc::new(Mutex::new(HashMap::new())),
            projected_ranges: Mutex::new(HashMap::new()),
        }
    }
}

impl NodeCheckStatusCache {
    fn record_read_branch(&self, live: bool) {
        let counter = if live {
            &self.live_window_reads
        } else {
            &self.settled_projection_reads
        };
        let count = counter.fetch_add(1, AtomicOrdering::Relaxed) + 1;
        log::debug!(
            "node check projection branch={} count={count}",
            if live {
                "live-window"
            } else {
                "settled-projection"
            }
        );
    }

    #[doc(hidden)]
    pub async fn contract_at_commit(
        &self,
        db: &LocalDb,
        home: &Path,
        project_id: &str,
        object_repository: &Path,
        commit: &str,
    ) -> Option<Arc<CommitChecksContract>> {
        let context = cairn_core_base::project_source_context::ProjectSourceContext::load_in(
            db, home, project_id,
        )
        .await
        .map_err(|error| log::debug!("check status: config source unreadable: {error}"))
        .ok()?;
        let revision = match &context.workspace {
            Some(snapshot) => ConfigRevision::WorkspaceCommit {
                project_id: project_id.to_string(),
                sha: snapshot.sha().to_string(),
            },
            None => ConfigRevision::InTreeCommit(commit.to_string()),
        };
        let key = (revision, commit.to_string());
        if let Some(contract) = self
            .contracts
            .lock()
            .ok()
            .and_then(|memo| memo.get(&key).cloned())
        {
            return Some(contract);
        }
        let loaded = match load_checks_contract_at_revision(
            db,
            home,
            project_id,
            object_repository,
            commit,
            &key.0,
        )
        .await
        {
            Ok(contract) => contract,
            Err(CommitChecksContractError::Missing | CommitChecksContractError::NoChecks) => {
                CommitChecksContract {
                    contract: crate::config::project_settings::ChecksContract::default(),
                    governing_revision: key.0.clone(),
                    workspace_policy: None,
                }
            }
            Err(error) => {
                log::debug!("checks: {}", error.manual_diagnostic(commit));
                return None;
            }
        };
        let contract = Arc::new(loaded);
        if let Ok(mut memo) = self.contracts.lock() {
            if memo.len() >= CONTRACT_MEMO_LIMIT {
                log::info!("node check contract memo cleared entries={}", memo.len());
                memo.clear();
            }
            memo.insert(key, contract.clone());
        }
        Some(contract)
    }

    #[cfg(any(test, feature = "test-utils"))]
    #[doc(hidden)]
    pub fn remembered_ranges(&self) -> Vec<Arc<RangeKeys>> {
        self.ranges.0.lock().unwrap().values().cloned().collect()
    }

    #[doc(hidden)]
    pub fn bind_project(&self, job_id: &str, project_id: &str) {
        if let Ok(mut projects) = self.projects.lock() {
            projects.insert(job_id.to_string(), project_id.to_string());
        }
    }

    #[doc(hidden)]
    pub fn invalidate_project_results(&self, project_id: &str) {
        let jobs = self
            .projects
            .lock()
            .map(|projects| {
                projects
                    .iter()
                    .filter(|(_, cached_project)| cached_project.as_str() == project_id)
                    .map(|(job_id, _)| job_id.clone())
                    .collect::<Vec<_>>()
            })
            .unwrap_or_default();
        for job_id in jobs {
            self.invalidate(&job_id, "project-check-result");
        }
    }

    #[doc(hidden)]
    pub fn invalidate(&self, job_id: &str, reason: &'static str) {
        self.cache.invalidate(job_id, reason);
    }

    #[doc(hidden)]
    pub async fn get_or_compute<F, Fut>(
        &self,
        job_id: &str,
        compute: F,
    ) -> Option<Vec<NodeCheckStatus>>
    where
        F: Fn() -> Fut,
        Fut: Future<Output = Option<Vec<NodeCheckStatus>>>,
    {
        self.cache.get_or_compute(job_id, compute).await
    }

    #[doc(hidden)]
    pub async fn get_or_compute_live<F, Fut>(
        &self,
        job_id: &str,
        compute: F,
    ) -> Option<Vec<NodeCheckStatus>>
    where
        F: Fn() -> Fut,
        Fut: Future<Output = Option<Vec<NodeCheckStatus>>>,
    {
        self.cache
            .get_or_compute_within(job_id, LIVE_CHECK_POLL_WINDOW, compute)
            .await
    }
}

struct PhaseClock {
    started: Instant,
    lap_started: Instant,
    phases: Vec<(&'static str, Duration)>,
    tags: Vec<(&'static str, String)>,
}

impl PhaseClock {
    fn start() -> Self {
        let now = Instant::now();
        Self {
            started: now,
            lap_started: now,
            phases: Vec::new(),
            tags: Vec::new(),
        }
    }

    fn tag(&mut self, key: &'static str, value: impl Into<String>) {
        self.tags.push((key, value.into()));
    }

    fn lap(&mut self, phase: &'static str) {
        let now = Instant::now();
        self.phases.push((phase, now - self.lap_started));
        self.lap_started = now;
    }

    fn record(&mut self, phase: &'static str, elapsed: Duration) {
        self.phases.push((phase, elapsed));
    }

    fn breakdown(&self) -> String {
        self.tags
            .iter()
            .map(|(key, value)| format!("{key}={value}"))
            .chain(
                self.phases
                    .iter()
                    .map(|(phase, elapsed)| format!("{phase}_ms={}", elapsed.as_millis())),
            )
            .collect::<Vec<_>>()
            .join(" ")
    }

    fn report(&self, job_id: &str, branch: &'static str) {
        let total = self.started.elapsed();
        if total < SLOW_STATUS_LOG_THRESHOLD {
            return;
        }
        log::info!(
            "node check status slow job={job_id} branch={branch} total_ms={} {}",
            total.as_millis(),
            self.breakdown()
        );
    }
}

pub(crate) use cairn_checks::board::{
    grouped_lane_progress, placement_reason_clauses, LaneProgress,
};

pub async fn node_check_statuses(
    orch: &Orchestrator,
    job_id: &str,
) -> Option<Vec<NodeCheckStatus>> {
    match recorded_node_check_statuses(orch, job_id).await? {
        RecordedStatuses::Retired(statuses) => Some(statuses),
        RecordedStatuses::Live(statuses) => Some(without_conflicting_verdicts(
            statuses,
            current_base_conflict(orch, job_id).await.as_deref(),
        )),
    }
}

#[derive(Debug, Clone)]
pub struct LandingCheckRead {
    pub statuses: Option<Vec<NodeCheckStatus>>,
    pub base_conflict: Option<String>,
    pub head: Option<(String, String)>,
}

pub async fn landing_check_read(orch: &Orchestrator, job_id: &str) -> LandingCheckRead {
    let conflict = base_conflict_read(orch, job_id).await;
    let base_conflict = conflict.as_ref().and_then(|read| read.diagnostic.clone());
    let statuses = match recorded_node_check_statuses(orch, job_id).await {
        None => None,
        Some(RecordedStatuses::Retired(statuses)) => Some(statuses),
        Some(RecordedStatuses::Live(statuses)) => Some(without_conflicting_verdicts(
            statuses,
            base_conflict.as_deref(),
        )),
    };
    LandingCheckRead {
        statuses,
        base_conflict,
        head: conflict.map(|read| (read.branch, read.head)),
    }
}

enum RecordedStatuses {
    Retired(Vec<NodeCheckStatus>),
    Live(Vec<NodeCheckStatus>),
}

fn without_conflicting_verdicts(
    mut statuses: Vec<NodeCheckStatus>,
    diagnostic: Option<&str>,
) -> Vec<NodeCheckStatus> {
    if let Some(diagnostic) = diagnostic {
        for status in &mut statuses {
            if status.state != NodeCheckState::Unsupported {
                clear_conflicting_verdict(status, diagnostic);
            }
        }
    }
    statuses
}

async fn recorded_node_check_statuses(
    orch: &Orchestrator,
    job_id: &str,
) -> Option<RecordedStatuses> {
    if let Some(retired) = node_retirement(orch, job_id).await {
        let db = cairn_core_base::routing::owning_db_for_job(&orch.db, job_id)
            .await
            .ok()?;
        let coords = resolve_job_coords(&db, job_id).await.ok().flatten()?;
        let mut statuses = retired_statuses(orch, job_id, &db, &coords, &retired).await?;
        cite_observations(&db, &coords, &mut statuses).await;
        return Some(RecordedStatuses::Retired(statuses));
    }
    let live = crate::execution::checks_status::wave_cadence(orch, job_id).any();
    orch.node_check_status_cache.record_read_branch(live);
    let compute = || compute_node_check_statuses(orch, job_id);
    let statuses = if live {
        orch.node_check_status_cache
            .get_or_compute_live(job_id, compute)
            .await
    } else {
        orch.node_check_status_cache
            .get_or_compute(job_id, compute)
            .await
    }?;
    Some(RecordedStatuses::Live(statuses))
}

pub async fn current_base_conflict(orch: &Orchestrator, job_id: &str) -> Option<String> {
    base_conflict_read(orch, job_id).await?.diagnostic
}

struct BaseConflictRead {
    branch: String,
    head: String,
    diagnostic: Option<String>,
}

async fn base_conflict_read(orch: &Orchestrator, job_id: &str) -> Option<BaseConflictRead> {
    let db = cairn_core_base::routing::owning_db_for_job(&orch.db, job_id)
        .await
        .ok()?;
    let coords = resolve_job_coords(&db, job_id).await.ok().flatten()?;
    let base_branch = match coords
        .base_branch
        .clone()
        .filter(|base| !base.trim().is_empty())
    {
        Some(base) => Some(base),
        None => crate::orchestrator::base_advance::load_project_default_branch(
            &db,
            &orch.config_dir,
            &coords.project_id,
        )
        .await
        .ok()
        .flatten(),
    };
    let store = cairn_core_base::jj::project_store_dir(
        &orch.config_dir,
        Path::new(&coords.repository_path),
    );
    let head = cairn_vcs::resolve_coordinate(&store, &coords.branch)
        .await
        .ok()?;
    let unconflicted = |head: String| BaseConflictRead {
        branch: coords.branch.clone(),
        head,
        diagnostic: None,
    };
    let Some(base_branch) = base_branch else {
        return Some(unconflicted(head));
    };
    let Ok(base) = cairn_vcs::resolve_coordinate(&store, &base_branch).await else {
        return Some(unconflicted(head));
    };
    let store = store.to_string_lossy().into_owned();
    let diagnostic = db
        .read(|conn| {
            let (project, store, branch, head, base_branch, base) = (
                coords.project_id.clone(),
                store.clone(),
                coords.branch.clone(),
                head.clone(),
                base_branch.clone(),
                base.clone(),
            );
            Box::pin(async move {
                let mut rows = conn
                    .query(
                        "SELECT item.last_diagnostic FROM jj_reconcile_items item
                 JOIN jj_reconcile_intents intent ON intent.id=item.intent_id
                 WHERE intent.project_id=?1 AND intent.store_path=?2
                   AND item.bookmark=?3 AND item.observed_tip=?4
                   AND intent.target_branch=?5 AND intent.destination_commit=?6
                   AND item.outcome_kind='check_conflict'
                 ORDER BY item.updated_at DESC LIMIT 1",
                        cairn_db::turso::params![project, store, branch, head, base_branch, base],
                    )
                    .await?;
                rows.next().await?.map(|row| row.text(0)).transpose()
            })
        })
        .await
        .ok()
        .flatten();
    Some(BaseConflictRead {
        diagnostic,
        ..unconflicted(head)
    })
}

async fn compute_node_check_statuses(
    orch: &Orchestrator,
    job_id: &str,
) -> Option<Vec<NodeCheckStatus>> {
    let mut clock = PhaseClock::start();
    let db = cairn_core_base::routing::owning_db_for_job(&orch.db, job_id)
        .await
        .ok()?;
    clock.lap("owning_db");
    let coords = resolve_job_coords(&db, job_id).await.ok().flatten()?;
    clock.lap("coords");
    orch.node_check_status_cache
        .bind_project(job_id, &coords.project_id);
    let cadence = crate::execution::checks_status::wave_cadence(orch, job_id);
    let retired = retired_node_in(&db, job_id)
        .await
        .map_err(|error| log::debug!("node {job_id} retirement unreadable: {error}"))
        .ok()
        .flatten();
    clock.lap("retirement");
    let (branch, statuses) = if let Some(retired) = retired {
        (
            "retired",
            retired_statuses(orch, job_id, &db, &coords, &retired).await,
        )
    } else if cadence.any() {
        (
            "live",
            live_statuses(orch, job_id, &db, &coords, cadence, &mut clock).await,
        )
    } else {
        (
            "settled",
            settled_statuses(orch, job_id, &db, &coords, cadence, &mut clock).await,
        )
    };
    let mut statuses = statuses?;
    let durability =
        crate::execution::checks_turn_end::turn_end_durability_errors(&db, job_id).await;
    append_durability_notices(&mut statuses, durability);
    append_durability_notices(&mut statuses, Ok(orch.review_durability_errors(job_id)));
    clock.lap("durability");
    cite_observations(&db, &coords, &mut statuses).await;
    clock.lap("citations");
    clock.report(job_id, branch);
    Some(statuses)
}

pub(crate) async fn has_recorded_wave(orch: &Orchestrator, job_id: &str) -> bool {
    let Ok(db) = cairn_core_base::routing::owning_db_for_job(&orch.db, job_id).await else {
        return false;
    };
    !matches!(latest_recorded_wave_plan(&db, job_id).await, Ok(None))
}

async fn live_statuses(
    orch: &Orchestrator,
    job_id: &str,
    db: &Arc<LocalDb>,
    coords: &JobCoords,
    cadence: WaveCadence,
    clock: &mut PhaseClock,
) -> Option<Vec<NodeCheckStatus>> {
    let Some(status) = orch.turn_end_check_runtime_status(job_id) else {
        return settled_statuses(orch, job_id, db, coords, cadence, clock).await;
    };
    let plan = &status.plan;
    let live_range = cairn_core_base::diff::live_job_branch_range(
        db,
        job_id,
        &orch.jj_binary_path,
        &orch.config_dir,
    )
    .await
    .ok()
    .flatten();
    clock.lap("live_range");
    if !live_range
        .as_ref()
        .is_some_and(|range| range.tip == plan.head && range.base == plan.base)
    {
        return settled_statuses(orch, job_id, db, coords, cadence, clock).await;
    }
    if plan.checks.is_empty() {
        return Some(unsupported_lanes(job_id, &plan.unsupported).collect());
    }

    let rows = plan_verdict_rows(db, &coords.project_id, job_id, plan).await;
    clock.lap("head_verdicts");
    let attributions = attribute_lanes(
        orch,
        db,
        coords,
        job_id,
        &plan.base,
        rows.iter().map(|lane| &lane.row),
    )
    .await;
    clock.lap("base_attribution");
    let context =
        crate::execution::checks::batch_context::batch_cadence_context(orch, job_id).await;
    let handoff =
        crate::execution::checks::handoff::handoff_lanes(db, coords, job_id, &plan.head, context)
            .await;
    let statuses = assemble_statuses(
        orch,
        job_id,
        &plan.checks,
        LaneVerdicts {
            rows: rows_by_name(rows),
            attributions,
            handoff: Some(handoff),
            changed_paths: plan.changed_paths.clone().map(Arc::new),
        },
        Some(&plan.applicable_names),
        &status.request_ids,
        cadence,
        status.board.as_ref(),
    );
    let mut statuses = statuses;
    project_compile_holds(db, job_id, &plan.head, &mut statuses).await;
    project_pin_bump_lanes(orch, db, job_id, &plan.head, &mut statuses).await?;
    Some(with_unsupported_lanes(statuses, job_id, &plan.unsupported))
}

#[doc(hidden)]
pub async fn plan_verdict_rows(
    db: &Arc<LocalDb>,
    project_id: &str,
    job_id: &str,
    plan: &Arc<WavePlan>,
) -> Vec<LaneRow> {
    let project_id = project_id.to_string();
    let read_plan = plan.clone();
    let head = OwnedHeadVerdictKeys {
        tree_hash: plan.tree_hash.clone(),
        input_hashes: plan.input_hashes.clone(),
        job_id: job_id.to_string(),
        commit_sha: plan.head.clone(),
        base_commit: Some(plan.base.clone()),
        base_lint: plan.base_lint.clone(),
        earlier_builds: Vec::new(),
        expected_toolchain: plan.expected_toolchain.clone(),
        governing_revision: plan
            .governing_revision
            .clone()
            .unwrap_or_else(|| ConfigRevision::InTreeCommit(plan.head.clone())),
    };
    db.read(move |conn| {
        Box::pin(async move {
            head_verdicts_conn(
                conn,
                &project_id,
                &read_plan.checks,
                head.keys(),
                &read_plan.whole_suite_hashes,
            )
            .await
        })
    })
    .await
    .map_err(|error| log::debug!("node {job_id} check verdicts unreadable: {error}"))
    .map(|rows| attribute_reuse(rows, &plan.tree_hash))
    .unwrap_or_default()
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct RetiredNode {
    pub(crate) outcome: String,
    pub(crate) plan: Option<Arc<WavePlan>>,
}

impl RetiredNode {
    pub(crate) fn head(&self) -> Option<&str> {
        self.plan.as_deref().map(|plan| plan.head.as_str())
    }
}

pub(crate) async fn retired_node_in(
    db: &LocalDb,
    job_id: &str,
) -> Result<Option<RetiredNode>, String> {
    let row = db
        .query_opt(
            concat!(
                "SELECT i.status,
                    (SELECT a.plan_json FROM turn_end_check_attempts a
                      WHERE a.job_id = j.id AND json_extract(a.plan_json, '$.head') IS NOT NULL
                      ORDER BY a.created_at DESC, a.id DESC LIMIT 1)
               FROM jobs j JOIN issues i ON i.id = j.issue_id
              WHERE j.id = ?1 AND i.status IN (",
                cairn_db::resolved_issue_statuses_sql!(),
                ")
                AND j.branch IS NOT NULL AND j.branch <> ''"
            ),
            (job_id.to_string(),),
            |row| Ok((row.text(0)?, row.opt_text(1)?)),
        )
        .await
        .map_err(|error| error.to_string())?;
    let Some((outcome, plan_json)) = row else {
        return Ok(None);
    };
    let plan = plan_json.and_then(|json| {
        serde_json::from_str::<WavePlan>(&json)
            .map_err(|error| {
                log::warn!("node {job_id}: recorded wave plan is unreadable ({error})")
            })
            .ok()
            .map(Arc::new)
    });
    Ok(Some(RetiredNode { outcome, plan }))
}

pub(crate) async fn node_retirement(orch: &Orchestrator, job_id: &str) -> Option<RetiredNode> {
    let db = cairn_core_base::routing::owning_db_for_job(&orch.db, job_id)
        .await
        .ok()?;
    retired_node_in(&db, job_id)
        .await
        .map_err(|error| log::debug!("node {job_id} retirement unreadable: {error}"))
        .ok()
        .flatten()
}

async fn retired_statuses(
    orch: &Orchestrator,
    job_id: &str,
    db: &Arc<LocalDb>,
    coords: &JobCoords,
    retired: &RetiredNode,
) -> Option<Vec<NodeCheckStatus>> {
    let plan = retired.plan.as_ref()?;
    let mut rows = rows_by_name(plan_verdict_rows(db, &coords.project_id, job_id, plan).await);
    let lanes = recorded_lanes(plan, &rows);
    rows.retain(|name, _| lanes.contains_key(name));
    let attributions = attribute_lanes(
        orch,
        db,
        coords,
        job_id,
        &plan.base,
        rows.values().map(|lane| &lane.row),
    )
    .await;
    let statuses = assemble_statuses(
        orch,
        job_id,
        &lanes,
        LaneVerdicts {
            rows,
            attributions,
            handoff: None,
            changed_paths: plan.changed_paths.clone().map(Arc::new),
        },
        None,
        &orch.recent_turn_end_check_request_ids(job_id),
        WaveCadence::default(),
        None,
    );
    Some(with_unsupported_lanes(statuses, job_id, &plan.unsupported))
}

fn recorded_lanes(
    plan: &WavePlan,
    rows: &HashMap<String, LaneRow>,
) -> HashMap<String, CheckCommand> {
    plan.checks
        .iter()
        .filter(|(name, check)| match check.when {
            CheckWhen::Review => plan.applicable_names.contains(*name),
            CheckWhen::Write => plan.applicable_names.contains(*name) || rows.contains_key(*name),
            CheckWhen::Main | CheckWhen::Handoff | CheckWhen::Batch => rows.contains_key(*name),
        })
        .map(|(name, check)| (name.clone(), check.clone()))
        .collect()
}

pub(crate) async fn declared_and_applicable_at(
    orch: &Orchestrator,
    db: &LocalDb,
    job_id: &str,
    coords: &JobCoords,
    head: &str,
) -> Option<(HashMap<String, CheckCommand>, Option<HashSet<String>>)> {
    let contract = orch
        .node_check_status_cache
        .contract_at_commit(
            db,
            &orch.config_dir,
            &coords.project_id,
            Path::new(&coords.repository_path),
            head,
        )
        .await?;
    let applicable = match fork_base(orch, db, job_id, head).await {
        Some(base) => applicable_names_at(orch, coords, head, &base).await,
        None => None,
    };
    Some((contract.contract.checks.clone(), applicable))
}

pub(crate) async fn applicable_names_at(
    orch: &Orchestrator,
    coords: &JobCoords,
    head: &str,
    base: &str,
) -> Option<HashSet<String>> {
    let db = cairn_core_base::routing::owning_db_for_project(&orch.db, &coords.project_id)
        .await
        .ok()?;
    let project_root = std::path::PathBuf::from(&coords.repository_path);
    let contract = orch
        .node_check_status_cache
        .contract_at_commit(
            &db,
            &orch.config_dir,
            &coords.project_id,
            &project_root,
            head,
        )
        .await?;
    let repository = cairn_core_base::jj::project_store_dir(&orch.config_dir, &project_root);
    let jj = cairn_core_base::jj::environment(&orch.jj_binary_path, &orch.config_dir);
    let (head, base) = (head.to_string(), base.to_string());
    tokio::task::spawn_blocking(move || {
        let jj = jj
            .pin_immutable_read(&repository, &[head.as_str(), base.as_str()])
            .inspect_err(|error| log::debug!("check applicability read unavailable: {error}"))
            .ok()?;
        let checks = &contract.contract.checks;
        let entries = if any_check_declares_inputs(checks.values()) {
            cairn_core_base::jj::tree_entries(&jj, &repository, &head).ok()
        } else {
            None
        };
        let blobs = TreeBlobs {
            jj: &jj,
            repository: &repository,
        };
        let snapshot = TreeSnapshot::new(entries.as_deref(), &blobs);
        let inputs = ResolvedInputs::resolve(checks, &contract.contract.extra_inputs, &snapshot);
        let changed = logical_changed_files(&jj, &repository, &base, &head)
            .inspect_err(|error| {
                log::debug!(
                    "check applicability: changed files of {base}..{head} unreadable: {error}"
                )
            })
            .ok()?;
        Some(applicable_check_names(
            checks,
            &inputs,
            &changed,
            &project_root,
            contract.workspace_policy.is_some(),
            false,
        ))
    })
    .await
    .ok()?
}

pub(crate) async fn platform_gaps_at(
    orch: &Orchestrator,
    coords: &JobCoords,
    head: &str,
    base: &str,
) -> Vec<crate::execution::platform_gaps::PlatformGap> {
    let key = (
        coords.repository_path.clone(),
        head.to_string(),
        base.to_string(),
    );
    let memo = orch.node_check_status_cache.platform_gaps.clone();
    if let Some(gaps) = memo
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
        .get(&key)
    {
        return gaps.as_ref().clone();
    }
    let Ok(db) =
        cairn_core_base::routing::owning_db_for_project(&orch.db, &coords.project_id).await
    else {
        return Vec::new();
    };
    let project_root = std::path::PathBuf::from(&coords.repository_path);
    let Some(contract) = orch
        .node_check_status_cache
        .contract_at_commit(
            &db,
            &orch.config_dir,
            &coords.project_id,
            &project_root,
            head,
        )
        .await
    else {
        return Vec::new();
    };
    let repository = cairn_core_base::jj::project_store_dir(&orch.config_dir, &project_root);
    let jj = cairn_core_base::jj::environment(&orch.jj_binary_path, &orch.config_dir);
    let (head, base) = (head.to_string(), base.to_string());
    let gaps = tokio::task::spawn_blocking(move || {
        let started = Instant::now();
        let jj = jj
            .pin_immutable_read(&repository, &[head.as_str(), base.as_str()])
            .inspect_err(|error| log::debug!("platform gaps: store read unavailable: {error}"))
            .ok()?;
        let patch = cairn_core_base::jj::logical_range_patch(&jj, &repository, &base, &head)
            .inspect_err(|error| log::debug!("platform gaps: {base}..{head} unreadable: {error}"))
            .ok()?;
        let checks = &contract.contract.checks;
        let entries = if any_check_declares_inputs(checks.values()) {
            cairn_core_base::jj::tree_entries(&jj, &repository, &head).ok()
        } else {
            None
        };
        let blobs = TreeBlobs {
            jj: &jj,
            repository: &repository,
        };
        let snapshot = TreeSnapshot::new(entries.as_deref(), &blobs);
        let inputs = ResolvedInputs::resolve(checks, &contract.contract.extra_inputs, &snapshot);
        let reader = cairn_core_base::jj::ObjectReader::open(&repository)
            .inspect_err(|error| log::debug!("platform gaps: object store unavailable: {error}"))
            .ok()?;
        let sources = CommitSources {
            reader: &reader,
            head: &head,
            read: Default::default(),
        };
        let listing = std::cell::OnceCell::new();
        let list = |dir: &str| -> Vec<String> {
            let entries = listing.get_or_init(|| {
                entries
                    .clone()
                    .or_else(|| cairn_core_base::jj::tree_entries(&jj, &repository, &head).ok())
                    .unwrap_or_default()
            });
            let prefix = format!("{dir}/");
            entries
                .iter()
                .map(|(path, _)| path)
                .filter(|path| path.starts_with(&prefix))
                .cloned()
                .collect()
        };
        let tree = crate::execution::platform_gaps::HeadTree {
            read: &sources,
            list: &list,
        };
        let workspace = contract.workspace_policy.is_some();
        let gaps =
            crate::execution::platform_gaps::platform_gaps(&patch, &tree, checks, &|files| {
                let changed: Vec<cairn_core_base::jj::GraphFileChange> = files
                    .iter()
                    .map(|path| cairn_core_base::jj::GraphFileChange {
                        path: path.clone(),
                        previous_path: None,
                        status: "modified".to_string(),
                        additions: 1,
                        deletions: 0,
                    })
                    .collect();
                applicable_check_names(checks, &inputs, &changed, &project_root, workspace, true)
            });
        log::debug!(
            "platform gaps of {base}..{head}: {} gap(s), {} file(s) read, in {:?}",
            gaps.len(),
            sources.read.borrow().len(),
            started.elapsed()
        );
        let mut memo = memo.lock().unwrap_or_else(|poisoned| poisoned.into_inner());
        if memo.len() >= CONTRACT_MEMO_LIMIT {
            memo.clear();
        }
        memo.insert(key, Arc::new(gaps.clone()));
        Some(gaps)
    })
    .await
    .ok()
    .flatten();
    gaps.unwrap_or_default()
}

pub async fn platform_gaps_for_job(
    orch: &Orchestrator,
    job_id: &str,
    head: Option<&str>,
) -> Vec<crate::execution::platform_gaps::PlatformGap> {
    let Ok(db) = cairn_core_base::routing::owning_db_for_job(&orch.db, job_id).await else {
        return Vec::new();
    };
    let Ok(Some(coords)) = resolve_job_coords(&db, job_id).await else {
        return Vec::new();
    };
    let plan = match head {
        Some(head) => recorded_wave_plan_at(&db, job_id, head)
            .await
            .map(|plan| (plan.head, plan.base)),
        None => match retired_node_in(&db, job_id).await {
            Ok(Some(retired)) => retired
                .plan
                .as_ref()
                .map(|plan| (plan.head.clone(), plan.base.clone())),
            _ => None,
        },
    };
    let projected = orch.node_check_status_cache.projected_range(job_id, head);
    match crate::execution::platform_gaps::job_range(head, plan, projected) {
        Some((head, base)) => platform_gaps_at(orch, &coords, &head, &base).await,
        None => Vec::new(),
    }
}

async fn settled_statuses(
    orch: &Orchestrator,
    job_id: &str,
    db: &Arc<LocalDb>,
    coords: &JobCoords,
    cadence: WaveCadence,
    clock: &mut PhaseClock,
) -> Option<Vec<NodeCheckStatus>> {
    let logical_repository = cairn_core_base::jj::project_store_dir(
        &orch.config_dir,
        Path::new(&coords.repository_path),
    );
    let logical_head = cairn_vcs::resolve_coordinate(&logical_repository, &coords.branch)
        .await
        .ok()?;
    clock.lap("logical_head");
    let live_range = cairn_core_base::diff::live_job_branch_range(
        db,
        job_id,
        &orch.jj_binary_path,
        &orch.config_dir,
    )
    .await
    .map_err(|error| {
        log::debug!("node {job_id} check status: no live base coordinate ({error})");
    })
    .ok()
    .flatten();
    clock.lap("live_range");
    let base = live_range.map(|range| range.base);
    if base.as_deref() == Some(logical_head.as_str()) {
        if let Some(judged) = judged_base_at(db, job_id, coords, &logical_head).await {
            orch.node_check_status_cache
                .remember_live_range(job_id, &logical_head, &judged);
            return statuses_at_range(
                orch,
                job_id,
                db,
                coords,
                logical_head,
                Some(judged),
                cadence,
                None,
                clock,
            )
            .await;
        }
        if let Ok(Some(plan)) = latest_recorded_wave_plan(db, job_id).await {
            if plan.head != logical_head {
                orch.node_check_status_cache
                    .remember_live_range(job_id, &plan.head, &plan.base);
                return statuses_at_range(
                    orch,
                    job_id,
                    db,
                    coords,
                    plan.head.clone(),
                    Some(plan.base.clone()),
                    cadence,
                    None,
                    clock,
                )
                .await;
            }
        }
    }
    if let Some(base) = &base {
        orch.node_check_status_cache
            .remember_live_range(job_id, &logical_head, base);
    }
    statuses_at_range(
        orch,
        job_id,
        db,
        coords,
        logical_head,
        base,
        cadence,
        None,
        clock,
    )
    .await
}

pub async fn node_check_statuses_at_head(
    orch: &Orchestrator,
    job_id: &str,
    head: &str,
) -> Option<Vec<NodeCheckStatus>> {
    let mut clock = PhaseClock::start();
    let db = cairn_core_base::routing::owning_db_for_job(&orch.db, job_id)
        .await
        .ok()?;
    let coords = resolve_job_coords(&db, job_id).await.ok().flatten()?;
    let cadence = crate::execution::checks_status::wave_cadence(orch, job_id);
    let wave = wave_at_head(orch, job_id, head);
    let base = judging_base(orch, &db, job_id, &coords, head, wave.as_ref()).await;
    clock.lap("judged_range");
    let mut statuses = statuses_at_range(
        orch,
        job_id,
        &db,
        &coords,
        head.to_string(),
        base,
        cadence,
        wave.as_ref(),
        &mut clock,
    )
    .await?;
    cite_observations(&db, &coords, &mut statuses).await;
    clock.report(job_id, "at-head");
    Some(statuses)
}

fn wave_at_head(
    orch: &Orchestrator,
    job_id: &str,
    head: &str,
) -> Option<crate::orchestrator::TurnEndCheckRuntimeStatus> {
    orch.turn_end_check_runtime_status(job_id)
        .filter(|wave| wave.plan.head == head)
}

pub(crate) async fn base_judging_own_commit(
    orch: &Orchestrator,
    job_id: &str,
    commit: &str,
) -> Option<String> {
    let db = cairn_core_base::routing::owning_db_for_job(&orch.db, job_id)
        .await
        .ok()?;
    let coords = resolve_job_coords(&db, job_id).await.ok().flatten()?;
    let wave = wave_at_head(orch, job_id, commit);
    if let Some(base) = recorded_base(&db, job_id, &coords, commit, wave.as_ref()).await {
        return Some(base);
    }
    let store = cairn_core_base::jj::project_store_dir(
        &orch.config_dir,
        Path::new(&coords.repository_path),
    );
    let on_branch = cairn_vcs::merge_base(&store, commit, &coords.branch)
        .await
        .is_ok_and(|fork| fork.base == commit);
    if !on_branch {
        return None;
    }
    fork_base(orch, &db, job_id, commit).await
}

async fn judging_base(
    orch: &Orchestrator,
    db: &LocalDb,
    job_id: &str,
    coords: &JobCoords,
    head: &str,
    wave: Option<&crate::orchestrator::TurnEndCheckRuntimeStatus>,
) -> Option<String> {
    match recorded_base(db, job_id, coords, head, wave).await {
        Some(base) => Some(base),
        None => fork_base(orch, db, job_id, head).await,
    }
}

async fn recorded_base(
    db: &LocalDb,
    job_id: &str,
    coords: &JobCoords,
    head: &str,
    wave: Option<&crate::orchestrator::TurnEndCheckRuntimeStatus>,
) -> Option<String> {
    match wave {
        Some(wave) => Some(wave.plan.base.clone()),
        None => judged_base_at(db, job_id, coords, head).await,
    }
}

async fn fork_base(orch: &Orchestrator, db: &LocalDb, job_id: &str, head: &str) -> Option<String> {
    cairn_core_base::diff::job_range_at_head(
        db,
        job_id,
        &orch.jj_binary_path,
        &orch.config_dir,
        head,
    )
    .await
    .map_err(|error| log::debug!("node {job_id}: no fork point for {head}: {error}"))
    .ok()
    .flatten()
    .map(|range| range.base)
    .filter(|base| base != head)
}

pub(crate) async fn judged_base_at(
    db: &LocalDb,
    job_id: &str,
    coords: &JobCoords,
    head: &str,
) -> Option<String> {
    if let Some(plan) = recorded_wave_plan_at(db, job_id, head).await {
        return Some(plan.base);
    }
    db.query_opt(
        "SELECT base_commit FROM branch_advance_acceptances
          WHERE head_after = ?1 AND project_id = ?2 AND branch = ?3
            AND status = 'accepted' AND base_commit != head_after
          ORDER BY created_at DESC, id DESC LIMIT 1",
        (
            head.to_string(),
            coords.project_id.clone(),
            coords.branch.clone(),
        ),
        |row| row.text(0),
    )
    .await
    .map_err(|error| log::debug!("node {job_id}: preparation of {head} unreadable: {error}"))
    .ok()
    .flatten()
}

async fn recorded_wave_plan_at(db: &LocalDb, job_id: &str, head: &str) -> Option<WavePlan> {
    let plan_json = db
        .query_opt(
            "SELECT plan_json FROM turn_end_check_attempts
              WHERE job_id = ?1 AND sealed_commit = ?2 AND plan_json IS NOT NULL
              ORDER BY created_at DESC, id DESC LIMIT 1",
            (job_id.to_string(), head.to_string()),
            |row| row.text(0),
        )
        .await
        .ok()
        .flatten()?;
    serde_json::from_str(&plan_json)
        .map_err(|error| log::warn!("node {job_id}: recorded wave plan is unreadable ({error})"))
        .ok()
}

#[allow(clippy::too_many_arguments)]
async fn statuses_at_range(
    orch: &Orchestrator,
    job_id: &str,
    db: &Arc<LocalDb>,
    coords: &JobCoords,
    logical_head: String,
    base: Option<String>,
    cadence: WaveCadence,
    wave: Option<&crate::orchestrator::TurnEndCheckRuntimeStatus>,
    clock: &mut PhaseClock,
) -> Option<Vec<NodeCheckStatus>> {
    let project_root = std::path::PathBuf::from(&coords.repository_path);
    let logical_repository =
        cairn_core_base::jj::project_store_dir(&orch.config_dir, &project_root);
    if let Some(base) = &base {
        orch.node_check_status_cache
            .remember_projected_range(job_id, &logical_head, base);
    }
    let live_base = base.clone();
    let handoff_head = logical_head.clone();
    let contract = orch
        .node_check_status_cache
        .contract_at_commit(
            db,
            &orch.config_dir,
            &coords.project_id,
            &project_root,
            &logical_head,
        )
        .await?;
    clock.lap("contract");
    if contract.contract.checks.is_empty() {
        return Some(unsupported_lanes(job_id, &contract.contract.unsupported).collect());
    }

    let status_db = db.clone();
    let status_job_id = job_id.to_string();
    let status_project_id = coords.project_id.clone();
    let status_contract = contract.clone();
    let status_jj = cairn_core_base::jj::environment(&orch.jj_binary_path, &orch.config_dir);
    let ranges = orch.node_check_status_cache.ranges.clone();
    clock.tag("head", short_commit(&logical_head));
    clock.tag("base", base.as_deref().map_or("none", short_commit));
    let (rows_by_name, applicable_names, runner_refusal, changed_paths, phases, range) =
        tokio::task::spawn_blocking(move || {
            let mut phases = Vec::new();
            let expected_toolchain = timed(&mut phases, "blocking.toolchain", || {
                cairn_checkenv::expected_toolchain_identity_in(&project_root)
            });
            let key = RangeKey {
                logical_repository: logical_repository.clone(),
                head: logical_head.clone(),
                base: base.clone(),
                governing_revision: status_contract.governing_revision.clone(),
                expected_toolchain,
            };
            let (keys, range) = match ranges.get(&key) {
                Some(keys) => (keys, "hit"),
                None => {
                    let started = Instant::now();
                    let mut commits = vec![logical_head.as_str()];
                    if let Some(base) = &base {
                        commits.push(base.as_str());
                    }
                    let status_jj = timed(&mut phases, "blocking.pin", || {
                        status_jj.pin_immutable_read(&logical_repository, &commits)
                    })
                    .inspect_err(|error| {
                        log::debug!("check status immutable read unavailable: {error}")
                    })
                    .ok()?;
                    let derived = derive_range_keys(
                        RangeSource {
                            jj: &status_jj,
                            repository: &logical_repository,
                            project_root: &project_root,
                            head: &logical_head,
                            base: base.as_deref(),
                            contract: &status_contract,
                            db: &status_db,
                            project_id: &status_project_id,
                            in_tree_contract: crate::execution::lint_baseline::in_tree_contract,
                        },
                        &mut phases,
                    );
                    let keys = Arc::new(derived.keys);
                    log::info!(
                        "node check range keys derived job={status_job_id} head={} base={} duration_ms={} remembered={}",
                        short_commit(&logical_head),
                        base.as_deref().map_or("none", short_commit),
                        started.elapsed().as_millis(),
                        derived.complete,
                    );
                    if derived.complete {
                        ranges.remember(key.clone(), keys.clone());
                    }
                    (keys, "miss")
                }
            };
            let rows = match (&keys.tree_hash, &keys.runner_refusal) {
                (Some(tree_hash), None) => timed(&mut phases, "blocking.head_verdicts", || {
                    current_verdict_rows(
                        status_db.clone(),
                        &status_project_id,
                        &status_contract.contract.checks,
                        Some(HeadVerdictKeys {
                            tree_hash,
                            input_hashes: &keys.input_hashes,
                            job_id: &status_job_id,
                            commit_sha: &logical_head,
                            base_commit: base.as_deref(),
                            base_lint: keys.base_lint.as_ref(),
                            earlier_builds: &keys.earlier_builds,
                            expected_toolchain: &key.expected_toolchain,
                            governing_revision: &status_contract.governing_revision,
                        }),
                        &keys.whole_suite_hashes,
                    )
                }),
                _ => Vec::new(),
            };
            Some((
                rows_by_name(rows),
                keys.applicable_names.clone(),
                keys.runner_refusal.clone(),
                keys.changed_paths.clone(),
                phases,
                range,
            ))
        })
        .await
        .ok()??;
    clock.lap("blocking");
    clock.tag("range", range);
    for (phase, elapsed) in phases {
        clock.record(phase, elapsed);
    }
    let attributions = match live_base.as_deref() {
        Some(base) => {
            attribute_lanes(
                orch,
                db,
                coords,
                job_id,
                base,
                rows_by_name.values().map(|lane| &lane.row),
            )
            .await
        }
        None => HashMap::new(),
    };
    clock.lap("base_attribution");
    let context =
        crate::execution::checks::batch_context::batch_cadence_context(orch, job_id).await;
    let handoff = crate::execution::checks::handoff::handoff_lanes(
        db,
        coords,
        job_id,
        &handoff_head,
        context,
    )
    .await;

    let recent_request_ids;
    let request_ids = match wave {
        Some(wave) => &wave.request_ids,
        None => {
            recent_request_ids = orch.recent_turn_end_check_request_ids(job_id);
            &recent_request_ids
        }
    };
    let mut statuses = assemble_statuses(
        orch,
        job_id,
        &contract.contract.checks,
        LaneVerdicts {
            rows: rows_by_name,
            attributions,
            handoff: Some(handoff),
            changed_paths,
        },
        applicable_names.as_ref(),
        request_ids,
        cadence,
        wave.and_then(|wave| wave.board.as_ref()),
    );
    project_compile_holds(db, job_id, &handoff_head, &mut statuses).await;
    project_pin_bump_lanes(orch, db, job_id, &handoff_head, &mut statuses).await?;
    if let Some(refusal) = &runner_refusal {
        for status in &mut statuses {
            append_notice(status, refusal);
        }
    }
    Some(with_unsupported_lanes(
        statuses,
        job_id,
        &contract.contract.unsupported,
    ))
}

async fn project_pin_bump_lanes(
    orch: &Orchestrator,
    db: &Arc<LocalDb>,
    job_id: &str,
    head: &str,
    statuses: &mut Vec<NodeCheckStatus>,
) -> Option<()> {
    use crate::execution::checks::requests::{self, CheckRequestAnswer};
    let rows = match requests::pin_bump_requests_at(db, job_id, head).await {
        Ok(rows) => rows,
        Err(error) => {
            log::warn!("{error}");
            return None;
        }
    };
    let mut seen = HashSet::new();
    let mut projected = Vec::new();
    for row in rows {
        let Some(platform) = row.placement().and_then(|pin| pin.selector().os.clone()) else {
            continue;
        };
        if !seen.insert((row.suite.clone(), platform.clone())) {
            continue;
        }
        let source = statuses.iter().find(|lane| lane.name == row.suite);
        let mut lane = empty_status(
            &format!("{} ({platform})", row.suite),
            source.map_or("advisory", |lane| lane.policy.as_str()),
            source.map_or("main", |lane| lane.when.as_str()),
            NodeCheckState::Pending,
        );
        lane.job_id = job_id.to_string();
        lane.executor = row.executor.clone();
        if row.is_open() {
            lane.request_id = row.request_id.clone();
            if row.state == "running" {
                lane.state = NodeCheckState::Running;
                lane.progress = Some(LaneProgress::Running {
                    since_unix_ms: row.state_since_ms.try_into().ok(),
                });
            } else {
                lane.progress = Some(LaneProgress::Queued {
                    behind: row.held_by.clone(),
                });
            }
        } else {
            match requests::request_answer(orch, db.clone(), &row).await {
                Ok(CheckRequestAnswer::Complete { result })
                    if result.no_verdict.is_none() && result.placement_unmet.is_none() =>
                {
                    lane.state = if !result.passed {
                        NodeCheckState::Failed
                    } else if !result.verified {
                        NodeCheckState::Unverified
                    } else {
                        NodeCheckState::Passed
                    };
                    lane.observation_id = row.observation_id;
                    lane.selection = result.selection;
                    lane.unverified_reason = result.unverified_reason;
                }
                Ok(answer) => lane.notice = Some(requests::verdict_words(&answer)),
                Err(error) => lane.notice = Some(error),
            }
        }
        lane.pin_bump_suite = Some(row.suite);
        projected.push(lane);
    }
    let plan = db
        .query_opt_text(
            "SELECT json_extract(pin_bump_plan_json,'$.lanes') FROM turn_end_check_attempts
          WHERE job_id=?1 AND json_extract(pin_bump_plan_json,'$.head')=?2
          ORDER BY created_at DESC LIMIT 1",
            (job_id.to_string(), head.to_string()),
        )
        .await
        .inspect_err(|error| log::warn!("pinBump plan unreadable: {error}"))
        .ok()?;
    if let Some(plan) = plan {
        let lanes: Vec<crate::execution::checks_turn_end::PinBumpLane> =
            serde_json::from_str(&plan)
                .inspect_err(|error| log::warn!("pinBump plan invalid: {error}"))
                .ok()?;
        for lane in lanes {
            if !seen.insert((lane.check.clone(), lane.platform.clone())) {
                continue;
            }
            let mut status = empty_status(
                &format!("{} ({})", lane.check, lane.platform),
                "advisory",
                "main",
                NodeCheckState::Pending,
            );
            status.job_id = job_id.to_string();
            status.pin_bump_suite = Some(lane.check);
            status.notice =
                Some("the wave did not record a check request for this platform".into());
            projected.push(status);
        }
    }
    statuses.retain(|status| {
        status.when != "main" || !seen.iter().any(|(suite, _)| *suite == status.name)
    });
    projected.sort_by(|left, right| left.name.cmp(&right.name));
    statuses.extend(projected);
    Some(())
}

#[derive(Default)]
#[doc(hidden)]
pub struct LaneVerdicts {
    pub rows: HashMap<String, LaneRow>,
    pub attributions: HashMap<String, BaseAttribution>,
    pub handoff: Option<crate::execution::checks::handoff::HandoffLanes>,
    pub changed_paths: Option<Arc<BTreeSet<String>>>,
}

#[allow(clippy::too_many_arguments)]
#[doc(hidden)]
pub fn assemble_statuses(
    orch: &Orchestrator,
    job_id: &str,
    checks: &HashMap<String, CheckCommand>,
    verdicts: LaneVerdicts,
    applicable_names: Option<&HashSet<String>>,
    request_ids: &HashMap<String, String>,
    cadence: WaveCadence,
    wave_board: Option<&cairn_checks::board::CheckStatusBoard>,
) -> Vec<NodeCheckStatus> {
    let LaneVerdicts {
        rows: rows_by_name,
        attributions,
        handoff,
        changed_paths,
    } = verdicts;
    let mut names = checks.keys().cloned().collect::<Vec<_>>();
    names.sort();
    names
        .into_iter()
        .map(|name| {
            let check = checks.get(&name).expect("name came from checks map");

            let main_only = check.when == CheckWhen::Main;
            let impact_excluded = applicable_names.is_some_and(|names| !names.contains(&name));
            let at_submission = matches!(check.when, CheckWhen::Handoff | CheckWhen::Batch);
            let handoff_notice = (at_submission && !impact_excluded)
                .then(|| {
                    handoff
                        .as_ref()
                        .map(|lanes| lanes.notice(&name, check.when))
                })
                .flatten();
            let submission_lane = handoff
                .as_ref()
                .and_then(|lanes| lanes.owed_at_head(&name, check.when, impact_excluded));
            let not_applicable =
                main_only || impact_excluded || (at_submission && submission_lane.is_none());

            if let Some(lane) = rows_by_name.get(&name) {
                let row = &lane.row;
                let mut status = status_from_row(
                    job_id,
                    request_ids.get(&name).cloned(),
                    Some(&check.command),
                    check.policy,
                    check.when,
                    row,
                    row.executor_id
                        .as_deref()
                        .map(|id| orch.fleet.executor_name_for_text(id)),
                    changed_paths.as_deref(),
                );
                status.base_attribution = attributions.get(&name).cloned();
                let notes: Vec<String> = [newer_attempt_note(lane), earlier_build_note(lane)]
                    .into_iter()
                    .flatten()
                    .collect();
                status.notice = (!notes.is_empty()).then(|| notes.join("; "));
                if let Some(held) = &lane.held {
                    status.suppressed_after = Some(held.streak());
                    status.notice = Some(format!(
                        "Not run: {}.",
                        cairn_checks::lane_breaker::lane_breaker_sentence(held)
                    ));
                }
                return status;
            }

            let write_board = (cadence.write && check.when == CheckWhen::Write && !not_applicable)
                .then(|| orch.write_wave_boards.lane(job_id, &name))
                .flatten();
            let lane_board = match check.when {
                CheckWhen::Review if cadence.review && !not_applicable => wave_board,
                CheckWhen::Write => write_board.as_ref(),
                _ => None,
            };
            let progress = match submission_lane {
                Some(lane) => lane.state.progress(),
                None => lane_board
                    .and_then(|board| grouped_lane_progress(board, &name, request_ids.get(&name))),
            };
            let started = progress.as_ref().is_some_and(LaneProgress::is_started);

            let state = match lane_evidence(false, not_applicable, started) {
                LaneEvidence::NotApplicable => NodeCheckState::NotApplicable,
                LaneEvidence::Running => NodeCheckState::Running,
                LaneEvidence::Recorded | LaneEvidence::Pending => NodeCheckState::Pending,
            };

            let output_tail = unrecorded_output_tail(check.when, started, || {
                read_turn_end_log_tail(orch, job_id, &name)
            });

            let executor = write_board
                .as_ref()
                .or(wave_board)
                .and_then(|board| board.lane_phase(&name).executor);
            let notice = main_only
                .then(|| MAIN_ONLY_NOTICE.to_string())
                .or(handoff_notice);
            let request_id = match submission_lane {
                Some(lane) => lane.request_id.clone().filter(|_| progress.is_some()),
                None => request_ids.get(&name).cloned(),
            };
            NodeCheckStatus {
                observation_id: None,
                citation: None,
                job_id: job_id.to_string(),
                request_id,
                pin_bump_suite: None,
                name,
                state,
                policy: check.policy.as_str().to_string(),
                when: check.when.as_str().to_string(),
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
                output_tail,
                failure_kind: None,
                suppressed_after: None,
                executor,
                notice,
                lint_findings: None,
                declared_unverified: None,
                unverified_reason: None,
                progress,
                base_attribution: None,
                failures_account_for_red: false,
                evidence: None,
                plan_audit_note: None,
            }
        })
        .collect()
}

#[doc(hidden)]
pub async fn check_wake_body(orch: &Orchestrator, job_id: &str) -> Option<String> {
    let db = cairn_core_base::routing::owning_db_for_job(&orch.db, job_id)
        .await
        .ok()?;
    let plan = latest_recorded_wave_plan(&db, job_id)
        .await
        .map_err(|error| {
            log::debug!("check wake body for job {job_id}: recorded plan unreadable: {error}")
        })
        .ok()
        .flatten()?;
    let coords = resolve_job_coords(&db, job_id)
        .await
        .map_err(|error| log::debug!("check wake body for job {job_id}: {error}"))
        .ok()
        .flatten()?;
    let cancelled = latest_wave_cancellations(&db, job_id)
        .await
        .unwrap_or_else(|error| {
            log::warn!(
                "check wake body for job {job_id}: the newest wave's cancelled lanes are \
                 unreadable ({error}); their earlier rows may stand in for them"
            );
            None
        });
    let rows = plan_verdict_rows(&db, &coords.project_id, job_id, &plan).await;
    let handoff = if node_retirement(orch, job_id).await.is_some() {
        None
    } else {
        let context =
            crate::execution::checks::batch_context::batch_cadence_context(orch, job_id).await;
        Some(
            crate::execution::checks::handoff::handoff_lanes(
                &db, &coords, job_id, &plan.head, context,
            )
            .await,
        )
    };
    let (mut lanes, mut unanswered) = head_wake_lanes(&plan, rows, handoff.as_ref());
    let held = wake_compile_holds(&db, job_id, &plan, &mut lanes, &mut unanswered).await;
    let attributions = wake_attributions(orch, &db, &coords, job_id, &plan.base, &lanes).await;
    format_check_wake_body(
        &lanes,
        &unanswered,
        &held,
        &plan.unsupported,
        &attributions,
        cancelled.as_ref(),
    )
}

async fn wake_compile_holds(
    db: &LocalDb,
    job_id: &str,
    plan: &WavePlan,
    lanes: &mut Vec<LaneRow>,
    unanswered: &mut Vec<(String, String)>,
) -> Vec<(String, String)> {
    use crate::execution::checks_base_compile::store;
    use cairn_checks::compile_hold::hold_line;
    let records = match store::held_for_head(db, job_id, &plan.head).await {
        Ok(records) => records,
        Err(error) => {
            log::debug!("check wake body for job {job_id}: compile holds unreadable: {error}");
            return Vec::new();
        }
    };
    let mut held: Vec<(String, String)> = Vec::new();
    for record in records {
        let name = &record.key.check_name;
        let review = plan
            .checks
            .get(name)
            .is_some_and(|check| check.when == CheckWhen::Review);
        let answered = lanes.iter().any(|lane| {
            &lane.row.check_name == name
                && (row_kind_is(&lane.row, CheckFailureKind::UnknownExecutorName)
                    || record
                        .held_at_ms
                        .is_some_and(|held_at| lane.row.ran_at >= held_at))
        });
        if !review || answered || held.iter().any(|(lane, _)| lane == name) {
            continue;
        }
        let Some(line) = hold_line(&record) else {
            continue;
        };
        lanes.retain(|lane| &lane.row.check_name != name);
        unanswered.retain(|(lane, _)| lane != name);
        held.push((name.clone(), line));
    }
    held
}

fn head_wake_lanes(
    plan: &WavePlan,
    rows: Vec<LaneRow>,
    handoff: Option<&crate::execution::checks::handoff::HandoffLanes>,
) -> (Vec<LaneRow>, Vec<(String, String)>) {
    let lanes: Vec<LaneRow> = rows
        .into_iter()
        .filter(|lane| plan.checks.contains_key(&lane.row.check_name))
        .collect();
    let mut unanswered: Vec<(String, String)> = plan
        .checks
        .iter()
        .filter(|(name, _)| !lanes.iter().any(|lane| &lane.row.check_name == *name))
        .filter_map(|(name, check)| {
            let applies = plan.applicable_names.contains(name);
            let detail = match check.when {
                CheckWhen::Review | CheckWhen::Write => {
                    applies.then(|| "no verdict recorded at this head".to_string())
                }
                CheckWhen::Handoff | CheckWhen::Batch => handoff.and_then(|lanes| {
                    lanes
                        .owed_at_head(name, check.when, !applies)
                        .map(|_| lanes.notice(name, check.when))
                }),
                CheckWhen::Main => None,
            };
            detail.map(|detail| (name.clone(), detail))
        })
        .collect();
    unanswered.sort();
    (lanes, unanswered)
}

async fn wake_attributions(
    orch: &Orchestrator,
    db: &LocalDb,
    coords: &JobCoords,
    job_id: &str,
    base: &str,
    lanes: &[LaneRow],
) -> HashMap<String, BaseAttribution> {
    if base.is_empty() || !lanes.iter().any(|lane| failing_tests(&lane.row).is_some()) {
        return HashMap::new();
    }
    attribute_lanes(
        orch,
        db,
        coords,
        job_id,
        base,
        lanes.iter().map(|lane| &lane.row),
    )
    .await
}

async fn latest_wave_cancellations(
    db: &LocalDb,
    job_id: &str,
) -> Result<Option<WaveCancellations>, String> {
    let newest = db
        .query_opt(
            "SELECT cancelled_lanes_json, updated_at, state, reason FROM turn_end_check_attempts
              WHERE job_id = ?1 AND (state = 'completed' OR cancelled_lanes_json IS NOT NULL)
              ORDER BY created_at DESC, id DESC LIMIT 1",
            (job_id.to_string(),),
            |row| {
                Ok((
                    row.opt_text(0)?,
                    row.i64(1)?,
                    row.text(2)?,
                    row.opt_text(3)?,
                ))
            },
        )
        .await
        .map_err(|error| error.to_string())?;
    let Some((Some(json), settled_at, state, reason)) = newest else {
        return Ok(None);
    };
    let lanes = serde_json::from_str(&json).map_err(|error| error.to_string())?;
    Ok(Some(WaveCancellations {
        lanes,
        settled_at,
        by_restart: crate::execution::checks_turn_end::attempt_interrupted_by_restart(
            &state,
            reason.as_deref(),
        ),
    }))
}

async fn latest_recorded_wave_plan(
    db: &LocalDb,
    job_id: &str,
) -> Result<Option<Arc<WavePlan>>, String> {
    let plan_json = db
        .query_opt(
            "SELECT plan_json FROM turn_end_check_attempts
              WHERE job_id = ?1 AND json_extract(plan_json, '$.head') IS NOT NULL
              ORDER BY created_at DESC, id DESC LIMIT 1",
            (job_id.to_string(),),
            |row| row.text(0),
        )
        .await
        .map_err(|error| error.to_string())?;
    let Some(plan_json) = plan_json else {
        return Ok(None);
    };
    serde_json::from_str::<WavePlan>(&plan_json)
        .map(|plan| Some(Arc::new(plan)))
        .map_err(|error| error.to_string())
}

#[cfg(kani)]
mod kani_proofs {
    use super::{verdict_evidence_from_facts, VerdictEvidence};
    use crate::execution::check_parsers::VerdictFacts;
    use std::borrow::Cow;

    fn arbitrary_test_facts() -> VerdictFacts<'static> {
        let parser: u8 = kani::any();
        let selection: u8 = kani::any();
        kani::assume(parser < 3);
        kani::assume(selection < 4);
        VerdictFacts {
            parser: Cow::Borrowed(["nextest", "vitest", "bun-test"][usize::from(parser)]),
            selection: Cow::Borrowed(
                ["full", "filtered", "empty", "unknown"][usize::from(selection)],
            ),
            complete: kani::any(),
            passed: usize::from(kani::any::<u16>()),
            failed: usize::from(kani::any::<u16>()),
            skipped: usize::from(kani::any::<u16>()),
            unverified: None,
        }
    }

    #[kani::proof]
    #[kani::unwind(64)]
    fn incomplete_test_evidence_is_not_verified() {
        let facts = arbitrary_test_facts();
        let evidence = verdict_evidence_from_facts(true, Some(&facts));
        if !facts.complete || facts.selection == "empty" || facts.tests_run() == 0 {
            assert!(!matches!(evidence, VerdictEvidence::Verified));
        }
        kani::cover!(
            facts.complete
                && facts.passed > 0
                && facts.failed == 0
                && facts.selection == "full"
                && matches!(evidence, VerdictEvidence::Verified),
            "complete nonempty test evidence can be verified"
        );
        kani::cover!(
            !facts.complete
                && facts.tests_run() > 0
                && facts.selection == "full"
                && matches!(evidence, VerdictEvidence::Unverified(_)),
            "incomplete nonempty evidence is reachable"
        );
        kani::cover!(
            facts.complete
                && facts.tests_run() > 0
                && facts.selection == "empty"
                && matches!(evidence, VerdictEvidence::Unverified(_)),
            "empty selection is rejected even beside nonzero counts"
        );
        kani::cover!(
            facts.complete
                && facts.tests_run() == 0
                && facts.selection == "full"
                && matches!(evidence, VerdictEvidence::Unverified(_)),
            "complete zero-test evidence is reachable and unverified"
        );
    }

    #[kani::proof]
    #[kani::unwind(64)]
    fn exit_zero_alone_is_verified_negative_control() {
        let facts = arbitrary_test_facts();
        assert!(matches!(
            verdict_evidence_from_facts(true, Some(&facts)),
            VerdictEvidence::Verified
        ));
    }
}

#[cfg(any(test, feature = "test-utils"))]
pub mod projection_testing;

#[cfg(test)]
mod capture_provenance_tests {
    use super::*;
    use cairn_checks::contract::CheckCapture;

    fn plan() -> WavePlan {
        WavePlan {
            changed_paths: None,
            base_lint: None,
            head: "judged-original-head".into(),
            governing_revision: None,
            tree_hash: "original-logical-hash".into(),
            base: "original-fork".into(),
            checks: HashMap::new(),
            applicable_names: HashSet::new(),
            whole_suite_hashes: Default::default(),
            input_hashes: HashMap::new(),
            expected_toolchain: String::new(),
            unsupported: BTreeMap::new(),
            capture: Some(CheckCapture {
                authority: "managed".into(),
                authenticated_authority: None,
                revision: "managed-branch".into(),
                head_before: Some("before-preparation".into()),
                head_after: "judged-original-head".into(),
                git_tree: Some("actual-git-tree-object".into()),
                base_branch: Some("integration-target".into()),
                base_commit: Some("exact-target-commit".into()),
                advanced: true,
                attempts: Some(2),
                warnings: vec!["export recovery is pending".into()],
                declined_onto: None,
                provenance: "accepted capture provenance".into(),
            }),
        }
    }

    #[test]
    fn recorded_capture_round_trips() {
        let plan = plan();
        let decoded: WavePlan =
            serde_json::from_str(&serde_json::to_string(&plan).unwrap()).unwrap();
        assert_eq!(decoded, plan);
    }
}

#[cfg(test)]
mod armed_merge_check_tests {
    use super::*;
    use cairn_checks::cache::CheckResultCacheEntry;
    use cairn_config::project_settings::CheckPolicy;

    #[tokio::test]
    async fn open_requests_answer_at_the_exact_head_or_as_the_jobs_own_kept_handoff() {
        use crate::execution::checks::requests::{self, testing};

        let (_root, orch) = testing::row_fixture().await;
        let mut expected = Vec::new();
        for (state, set, counts) in [
            ("running", "cadence='handoff', commit_sha='head'", true),
            (
                "queued",
                "cadence='requested', commit_sha='head', requester_job_id='x'",
                true,
            ),
            ("queued", "commit_sha='other'", false),
            ("running", "cadence='handoff', commit_sha='other'", true),
            (
                "running",
                "cadence='handoff', commit_sha='other', cancel_requested_by='newer'",
                false,
            ),
            (
                "running",
                "cadence='handoff', commit_sha='other', requester_job_id='x'",
                false,
            ),
            ("recorded", "commit_sha='head'", false),
            ("queued", "commit_sha='head', project_id='q'", false),
        ] {
            let id = testing::insert_request(&orch, state, set).await;
            if counts {
                expected.push(id);
            }
        }
        let mut open = requests::open_requests_answering(&orch.db.local, "p", "j", "head")
            .await
            .unwrap()
            .into_iter()
            .map(|row| row.id)
            .collect::<Vec<_>>();
        open.sort();
        expected.sort();
        assert_eq!(open, expected);
    }

    #[test]
    fn a_handoff_lane_clears_only_on_a_verified_pass_that_cites_an_observation() {
        let lane = |state, observation: Option<&str>| {
            let mut lane = empty_status(
                "heavy",
                CheckPolicy::Advisory.as_str(),
                CheckWhen::Handoff.as_str(),
                state,
            );
            lane.observation_id = observation.map(str::to_string);
            handoff_gate_lane(&lane)
        };
        assert!(matches!(
            lane(NodeCheckState::Passed, Some("observation")),
            GateLane::Clear
        ));
        assert!(matches!(
            lane(NodeCheckState::Failed, Some("observation")),
            GateLane::Failed
        ));
        for (state, observation) in [
            (NodeCheckState::Passed, None),
            (NodeCheckState::NotApplicable, None),
            (NodeCheckState::Unverified, Some("observation")),
        ] {
            assert!(
                matches!(lane(state, observation), GateLane::NoVerdict(_)),
                "{state:?}"
            );
        }
    }

    #[test]
    fn armed_merges_wait_for_advisories_and_distinguish_red_from_absent() {
        let lane = |name, when: CheckWhen, state| {
            empty_status(name, CheckPolicy::Advisory.as_str(), when.as_str(), state)
        };
        let lanes = [
            lane("main", CheckWhen::Main, NodeCheckState::Failed),
            lane("green", CheckWhen::Write, NodeCheckState::Passed),
            lane("ignored", CheckWhen::Review, NodeCheckState::NotApplicable),
            lane("running", CheckWhen::Review, NodeCheckState::Running),
            lane("red", CheckWhen::Review, NodeCheckState::Failed),
        ];
        assert_eq!(
            armed_merge_checks(&lanes, &OpenTestIncidents::new()),
            ArmedMergeChecks {
                failed: vec!["red".to_string()],
                unverified: vec!["running".to_string()],
                ..ArmedMergeChecks::default()
            }
        );
    }

    fn red_row(change: impl FnOnce(&mut ParsedCheckResult)) -> NodeCheckStatus {
        let mut parsed: ParsedCheckResult = serde_json::from_value(serde_json::json!({
            "parser": "nextest", "complete": true, "selection": "full",
            "passed": 5, "failed": 1, "skipped": 0,
            "failures": [{"name": "a::test", "message": null}],
        }))
        .unwrap();
        change(&mut parsed);
        let row = CheckResultCacheEntry {
            source_observation_id: None,
            source_observation_evicted: false,
            project_id: "p".into(),
            tree_hash: "tree".into(),
            input_hash: "input".into(),
            check_name: "rust-tests".into(),
            exit_code: 100,
            passed: false,
            output_tail: String::new(),
            duration_ms: 1,
            ran_at: 1,
            target_results_json: Some(serde_json::to_string(&parsed).unwrap()),
            job_id: None,
            cached: Some(false),
            failure_kind: None,
            infra_failure_streak: 0,
            executor_id: None,
            executor_device_id: None,
            executor_connection_generation: None,
            executor_cell_id: None,
            executor_lease_epoch: None,
            executor_started_at_unix_ms: None,
            executor_finished_at_unix_ms: None,
            toolchain_fingerprint: None,
            defined_by_commit_sha: None,
            governing_revision: None,
        };
        status_from_row(
            "job",
            None,
            None,
            CheckPolicy::Gate,
            CheckWhen::Review,
            &row,
            None,
            None,
        )
    }

    #[test]
    fn only_a_red_wholly_accounted_for_by_main_leaves_a_merge_armed() {
        use crate::execution::checks_base::{
            partition,
            tests::{failures, main_row},
        };
        use cairn_checks::cadence_rows::BaseMatch;

        let none = OpenTestIncidents::new();
        let open = OpenTestIncidents::from([(
            "a::test".to_string(),
            vec!["cairn://p/cairn/11130".to_string()],
        )]);
        let clears = |lane: &NodeCheckStatus, incidents: &OpenTestIncidents| {
            let armed = armed_merge_checks(std::slice::from_ref(lane), incidents);
            let refusals = submitted_gate_refusals(std::slice::from_ref(lane), "head", incidents);
            assert_eq!(armed.failed.is_empty(), refusals.is_empty(), "{lane:?}");
            assert!(armed.unverified.is_empty(), "{lane:?}");
            assert_eq!(lane.state, NodeCheckState::Failed);
            refusals.is_empty()
        };
        let at_base = |lane: &mut NodeCheckStatus| {
            let row = main_row("base", &[("a::test", "failed")]);
            let names = lane
                .failure_names
                .iter()
                .map(String::as_str)
                .collect::<Vec<_>>();
            lane.base_attribution = Some(partition(
                "base",
                "linux",
                "rust-tests",
                &failures(&names),
                Ok(Some((&row, BaseMatch::Commit))),
            ));
        };

        let covered = red_row(|_| {});
        assert!(clears(&covered, &open));
        assert!(!clears(&covered, &none), "no open incident");
        let mut base_red = covered.clone();
        at_base(&mut base_red);
        assert!(clears(&base_red, &none));

        let green = main_row("base", &[("a::test", "passed")]);
        let mut intermittent = covered.clone();
        intermittent.base_attribution = Some(
            partition(
                "base",
                "linux",
                "rust-tests",
                &failures(&["a::test"]),
                Ok(Some((&green, BaseMatch::Commit))),
            )
            .with_main_rates(Ok(HashMap::from([(
                "a::test".to_string(),
                cairn_checks::cadence_rows::TestRate { red: 3, ran: 10 },
            )]))),
        );
        assert!(
            !clears(&intermittent, &none),
            "green at base, red on main before"
        );
        assert!(clears(&intermittent, &open));
        assert_eq!(
            classify_lane(&intermittent, false, &open).1,
            Some(cairn_checks::lane_snapshot::MainOwn::OpenIncidents {
                incidents: vec!["cairn://p/cairn/11130".to_string()],
                base_observation: None,
            }),
            "a passing base observation is never cited"
        );

        type Change = fn(&mut ParsedCheckResult);
        let hidden: [(&str, Change); 6] = [
            ("one more failing test", |parsed| {
                parsed.failed = 2;
                parsed
                    .failures
                    .push(crate::execution::check_parsers::CheckFailure {
                        name: "b::test".into(),
                        message: None,
                    });
            }),
            ("no named failure", |parsed| parsed.failures.clear()),
            ("incomplete enumeration", |parsed| parsed.complete = false),
            ("an unnamed failure", |parsed| parsed.failed = 2),
            ("an undeclared skip", |parsed| parsed.undeclared_skips = 1),
            ("not a test runner", |parsed| parsed.parser = "tsc".into()),
        ];
        for (why, change) in hidden {
            let mut lane = red_row(change);
            at_base(&mut lane);
            assert!(!clears(&lane, &open), "{why}");
        }
    }

    #[test]
    fn a_compile_held_lane_keeps_an_armed_merge_waiting() {
        let mut held = red_row(|_| {});
        held.state = NodeCheckState::Unverified;
        held.failure_kind = Some(CheckFailureKind::BaseCompileHeld.as_str().into());
        assert_eq!(
            armed_merge_checks(&[held], &OpenTestIncidents::new()),
            ArmedMergeChecks {
                failed: Vec::new(),
                unverified: vec!["rust-tests".to_string()],
                ..ArmedMergeChecks::default()
            }
        );
    }
}
