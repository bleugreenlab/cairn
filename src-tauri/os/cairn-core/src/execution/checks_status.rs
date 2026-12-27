use crate::config::project_settings::{CheckCommand, CheckPolicy, CheckWhen, UnsupportedCheck};
use crate::execution::cache::{
    BuildInputHashes, CheckResultCacheEntry, HeadVerdictKeys, OwnedHeadVerdictKeys,
};
use crate::execution::check_evidence::{
    reconcile_evidence, EvidenceInputs, EvidenceReconciliation,
};
use crate::execution::check_parsers::{
    anchored_tail, extract_running_tests, format_failure_excerpt, format_failure_names,
    is_lint_parser, is_test_runner_parser, join_failure_names, report_excerpt, ParsedCheckResult,
    VerdictFacts, MAX_FAILURE_NAMES, PLAN_AUDIT_FAILURE_PREFIX,
};
use crate::execution::checks::{
    check_input_hashes_under_semantics, head_verdicts, head_verdicts_conn,
    load_checks_contract_at_revision, whole_suite_input_hashes, ChangeBasis, CheckFailureKind,
    CommitChecksContract, CommitChecksContractError,
};
use crate::execution::checks_base::{attribute_lanes, failing_tests, BaseAttribution};
use crate::execution::checks_turn_end::{
    read_turn_end_log_tail, resolve_job_coords, JobCoords, WavePlan,
};
use crate::execution::inputs::{
    any_check_declares_inputs, ResolvedInputs, TreeBlobs, TreeSnapshot,
};
use crate::execution::main_incidents_store::OpenTestIncidents;
use crate::execution::selection::plan_checks;
use crate::merge_requests::lane_snapshot::{classify_lane, incidents_for_reds};
use crate::orchestrator::generation_cache::GenerationCache;
use crate::orchestrator::Orchestrator;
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

const CONTRACT_MEMO_LIMIT: usize = 256;

#[derive(Clone, Debug, PartialEq, Eq, Hash)]
struct RangeKey {
    logical_repository: std::path::PathBuf,
    head: String,
    base: Option<String>,
    governing_revision: ConfigRevision,
    expected_toolchain: String,
}

#[derive(Debug)]
#[doc(hidden)]
pub struct RangeKeys {
    #[doc(hidden)]
    pub tree_hash: Option<String>,
    #[doc(hidden)]
    pub input_hashes: HashMap<String, String>,
    whole_suite_hashes: HashMap<String, String>,
    earlier_builds: Vec<BuildInputHashes>,
    applicable_names: Option<HashSet<String>>,
    runner_refusal: Option<String>,
    base_lint: Option<crate::execution::lint_baseline::ReaderBaseKeys>,
    changed_paths: Option<Arc<BTreeSet<String>>>,
}

#[derive(Default)]
struct RangeMemo(Mutex<HashMap<RangeKey, Arc<RangeKeys>>>);

impl RangeMemo {
    fn get(&self, key: &RangeKey) -> Option<Arc<RangeKeys>> {
        self.0.lock().ok()?.get(key).cloned()
    }

    fn remember(&self, key: RangeKey, keys: Arc<RangeKeys>) {
        if let Ok(mut memo) = self.0.lock() {
            if memo.len() >= CONTRACT_MEMO_LIMIT {
                log::info!("node check range memo cleared entries={}", memo.len());
                memo.clear();
            }
            memo.insert(key, keys);
        }
    }
}

const SLOW_STATUS_LOG_THRESHOLD: Duration = Duration::from_secs(1);

pub fn check_state_from_facts(passed: bool, parsed: Option<&VerdictFacts<'_>>) -> NodeCheckState {
    match verdict_evidence_from_facts(passed, parsed) {
        VerdictEvidence::Failed => NodeCheckState::Failed,
        VerdictEvidence::Verified => NodeCheckState::Passed,
        VerdictEvidence::Unverified(_) => NodeCheckState::Unverified,
    }
}

pub(crate) fn earlier_build_note(lane: &LaneRow) -> Option<String> {
    let build = lane.earlier_build.as_deref()?;
    Some(format!(
        "{EARLIER_BUILD_LEAD} ({build}); {EARLIER_BUILD_TAIL}"
    ))
}

const EARLIER_BUILD_LEAD: &str = "recorded at this head by an earlier Cairn build";
const EARLIER_BUILD_TAIL: &str =
    "a verdict is reused only by the build that recorded it, so a new wave on this head runs \
     the lane again";

pub(crate) fn without_earlier_build_note(notice: &str) -> Option<String> {
    let Some(start) = notice.find(EARLIER_BUILD_LEAD) else {
        return Some(notice.to_string());
    };
    let end = notice[start..]
        .find(EARLIER_BUILD_TAIL)
        .map_or(notice.len(), |at| start + at + EARLIER_BUILD_TAIL.len());
    let before = notice[..start].trim_end().trim_end_matches(';');
    let after = notice[end..]
        .trim_start()
        .trim_start_matches(';')
        .trim_start();
    let kept = match (before.is_empty(), after.is_empty()) {
        (true, true) => return None,
        (false, true) => before.to_string(),
        (true, false) => after.to_string(),
        (false, false) => format!("{before}; {after}"),
    };
    Some(kept)
}

pub enum GateLane {
    Clear,
    Failed,
    PassedEarlier,
    NoVerdict(String),
}

pub fn is_gate_policy(policy: &str) -> bool {
    policy == CheckPolicy::Gate.as_str()
}

pub fn gate_lane(lane: &NodeCheckStatus) -> GateLane {
    match lane_existence(lane, WaveCadence::default()) {
        None => GateLane::Clear,
        Some(LaneExistence::Complete) if lane.state == NodeCheckState::Failed => GateLane::Failed,
        Some(LaneExistence::Complete) if lane.verified_on.is_some() => GateLane::PassedEarlier,
        Some(LaneExistence::Complete) => GateLane::Clear,
        Some(existence) => GateLane::NoVerdict(existence.describe()),
    }
}

fn red_is_mains(lane: &NodeCheckStatus, incidents: &OpenTestIncidents) -> bool {
    lane.verified_on.is_none()
        && classify_lane(lane, false, incidents)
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
                GateLane::PassedEarlier => Some(format!(
                    "gate check '{name}' passed only at an earlier head, not at {head}"
                )),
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
            GateLane::Failed if lane.verified_on.is_none() => {
                result.failed.push(lane.name.clone());
            }
            GateLane::Failed | GateLane::PassedEarlier | GateLane::NoVerdict(_) => {
                result.unverified.push(lane.name.clone());
            }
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
    let mut lanes = node_check_statuses_at_head(orch, job_id, head)
        .await
        .ok_or_else(|| format!("the check ledger at {head} is unavailable"))?;
    lanes.retain(|lane| lane.when != CheckWhen::Handoff.as_str());
    let incidents = incidents_for_reds(&db, &coords.project_id, &lanes).await?;
    let mut checks = armed_merge_checks(&lanes, &incidents);

    let suites = handoff::handoff_suites(&declared, applicable.as_ref());
    if suites.is_empty() {
        return Ok(checks);
    }
    let receipts = requests::requests_of_cadence_at(&db, job_id, handoff::HANDOFF, head).await?;
    let mut latest = HashMap::new();
    for row in &receipts {
        latest.entry(row.suite.as_str()).or_insert(row);
    }
    for suite in suites {
        let mut verdict = VerdictState::Unverified;
        if let Some(row) = latest.get(suite.as_str()) {
            if let Some(mut answer) = settled_handoff_answer(row) {
                if let requests::CheckRequestAnswer::Complete { result } = &mut answer {
                    result.observation_id = row.observation_id.clone();
                }
                let answer = requests::judged_answer(&db, &row.project_id, answer).await;
                verdict = handoff_receipt(&suite, head, &answer);
            }
        }
        match verdict {
            VerdictState::Passed => {}
            VerdictState::Failed => checks.failed.push(suite),
            VerdictState::Unverified => checks.unverified.push(suite),
        }
    }
    Ok(checks)
}

fn settled_handoff_answer(
    row: &crate::execution::checks::requests::CheckRequestRow,
) -> Option<crate::execution::checks::requests::CheckRequestAnswer> {
    use crate::execution::checks::requests::CheckRequestAnswer;

    if row.state != "recorded" || row.cancel_requested_by.is_some() {
        return None;
    }
    CheckRequestAnswer::of_settled(row)
}

fn handoff_receipt(
    suite: &str,
    head: &str,
    answer: &crate::execution::checks::requests::CheckRequestAnswer,
) -> VerdictState {
    use crate::execution::checks::requests::CheckRequestAnswer;

    let CheckRequestAnswer::Complete { result } = answer else {
        return VerdictState::Unverified;
    };
    if result.commit_sha != head
        || result.check_name != suite
        || result.no_verdict.is_some()
        || result.placement_unmet.is_some()
    {
        return VerdictState::Unverified;
    }
    if !result.passed {
        VerdictState::Failed
    } else if result.verified && result.not_recorded.is_none() && result.observation_ref.is_some() {
        VerdictState::Passed
    } else {
        VerdictState::Unverified
    }
}

pub fn lane_existence(status: &NodeCheckStatus, cadence: WaveCadence) -> Option<LaneExistence> {
    if status.is_compile_held() {
        return Some(LaneExistence::Unverified(UnverifiedReason::Declared(
            "held by a main compile break".to_string(),
        )));
    }
    match status.state {
        NodeCheckState::NotApplicable | NodeCheckState::Unsupported => None,
        NodeCheckState::Running => Some(LaneExistence::Pending { running: true }),
        NodeCheckState::Pending => Some(
            if cadence.covers(&status.when)
                || (status.pin_bump_suite.is_some() && status.progress.is_some())
            {
                LaneExistence::Pending { running: false }
            } else {
                LaneExistence::Absent
            },
        ),
        NodeCheckState::Passed | NodeCheckState::Failed | NodeCheckState::Unverified => {
            let facts = status.parser.as_deref().map(|parser| VerdictFacts {
                parser: std::borrow::Cow::Borrowed(parser),
                selection: std::borrow::Cow::Borrowed(
                    status.selection.as_deref().unwrap_or("unknown"),
                ),
                complete: status.complete.unwrap_or(false),
                passed: status.passed.unwrap_or(0),
                failed: status.failed.unwrap_or(0),
                skipped: status.skipped.unwrap_or(0),
                unverified: status
                    .declared_unverified
                    .as_deref()
                    .map(std::borrow::Cow::Borrowed),
            });
            Some(row_existence(
                status.state != NodeCheckState::Failed,
                status.failure_kind.as_deref(),
                status.suppressed_after,
                facts.as_ref(),
            ))
        }
    }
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
        let context = crate::config::project_source_context::ProjectSourceContext::load_in(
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

#[derive(Clone, Copy, Debug, Default)]
pub struct WaveCadence {
    review: bool,
    write: bool,
}

impl WaveCadence {
    pub(crate) fn of(orch: &Orchestrator, job_id: &str) -> Self {
        Self {
            review: orch.turn_end_checks_in_flight(job_id),
            write: orch.write_checks_in_flight(job_id),
        }
    }

    fn any(self) -> bool {
        self.review || self.write
    }

    pub(crate) fn covers(self, when: &str) -> bool {
        (self.review && when == CheckWhen::Review.as_str())
            || (self.write && when == CheckWhen::Write.as_str())
    }
}

#[cfg(any(test, feature = "test-utils"))]
impl WaveCadence {
    #[doc(hidden)]
    pub fn reviewing_for_test() -> Self {
        Self {
            review: true,
            write: false,
        }
    }

    #[doc(hidden)]
    pub fn writing_for_test() -> Self {
        Self {
            review: false,
            write: true,
        }
    }
}

fn empty_status(name: &str, policy: &str, when: &str, state: NodeCheckState) -> NodeCheckStatus {
    NodeCheckStatus {
        observation_id: None,
        citation: None,
        job_id: "job".to_string(),
        request_id: None,
        pin_bump_suite: None,
        name: name.to_string(),
        state,
        policy: policy.to_string(),
        when: when.to_string(),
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
        failures_account_for_red: false,
        evidence: None,
        plan_audit_note: None,
    }
}

#[cfg(any(test, feature = "test-utils"))]
pub fn test_status(name: &str, policy: &str, when: &str, state: NodeCheckState) -> NodeCheckStatus {
    empty_status(name, policy, when, state)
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

#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize)]
#[serde(rename_all = "camelCase")]
pub struct NodeCheckStatus {
    #[doc(hidden)]
    pub job_id: String,
    #[doc(hidden)]
    pub request_id: Option<String>,
    #[serde(skip)]
    #[doc(hidden)]
    pub pin_bump_suite: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub observation_id: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    #[doc(hidden)]
    pub citation: Option<String>,
    pub name: String,
    pub state: NodeCheckState,
    pub policy: String,
    #[doc(hidden)]
    pub when: String,
    #[doc(hidden)]
    pub cached: Option<bool>,
    #[doc(hidden)]
    pub duration_ms: Option<i64>,
    pub ran_at: Option<i64>,
    pub passed: Option<usize>,
    pub failed: Option<usize>,
    pub skipped: Option<usize>,
    #[doc(hidden)]
    pub deferred: Option<usize>,
    pub parser: Option<String>,
    pub complete: Option<bool>,
    pub selection: Option<String>,
    #[doc(hidden)]
    pub suite_failures: Option<usize>,
    pub failure_names: Vec<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    #[doc(hidden)]
    pub plan_audit_note: Option<String>,
    pub output_tail: Option<String>,
    pub failure_kind: Option<String>,
    #[doc(hidden)]
    pub suppressed_after: Option<i64>,
    #[doc(hidden)]
    pub executor: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub verified_on: Option<VerifiedHead>,
    #[serde(skip_serializing_if = "Option::is_none")]
    #[doc(hidden)]
    pub notice: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub declared_unverified: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    #[doc(hidden)]
    pub progress: Option<LaneProgress>,
    #[serde(skip_serializing_if = "Option::is_none")]
    #[doc(hidden)]
    pub base_attribution: Option<BaseAttribution>,
    #[serde(skip)]
    #[doc(hidden)]
    pub failures_account_for_red: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    #[doc(hidden)]
    pub evidence: Option<EvidenceReconciliation>,
    #[serde(skip_serializing_if = "Option::is_none")]
    #[doc(hidden)]
    pub lint_findings: Option<crate::execution::lint_baseline::UnattributedLintFindings>,
}

#[doc(hidden)]
pub fn row_evidence(
    row: &CheckResultCacheEntry,
    parsed: Option<&ParsedCheckResult>,
    expects_enumeration: Option<bool>,
) -> EvidenceReconciliation {
    reconcile_evidence(EvidenceInputs {
        parsed,
        failure_kind: row.failure_kind.as_deref(),
        expects_enumeration,
        persisted: None,
        reused_from: (row.cached == Some(true)).then(|| {
            format!(
                "the execution recorded for identical inputs at tree {}",
                row.tree_hash.get(..12).unwrap_or(&row.tree_hash)
            )
        }),
        retained_tally_mismatch: None,
    })
}

pub(crate) use cairn_checks::board::{
    grouped_lane_progress, placement_reason_clauses, LaneProgress,
};

#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize)]
#[serde(rename_all = "camelCase")]
pub struct VerifiedHead {
    pub head: String,
    pub base: String,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Serialize)]
#[serde(rename_all = "camelCase")]
pub enum NodeCheckState {
    Passed,
    Unverified,
    Failed,
    Running,
    Pending,
    NotApplicable,
    Unsupported,
}

impl NodeCheckStatus {
    #[doc(hidden)]
    pub fn is_compile_held(&self) -> bool {
        self.failure_kind.as_deref() == Some(CheckFailureKind::BaseCompileHeld.as_str())
    }
}

impl NodeCheckState {
    pub(crate) fn settled_label(self) -> &'static str {
        match self {
            Self::Passed => "passed",
            Self::Unverified => "unverified",
            Self::Failed => "failed",
            Self::Running => "running",
            Self::Pending => "no verdict recorded at this head",
            Self::NotApplicable => "not applicable",
            Self::Unsupported => "unsupported",
        }
    }
}

fn unsupported_lanes<'a>(
    job_id: &str,
    unsupported: &'a BTreeMap<String, UnsupportedCheck>,
) -> impl Iterator<Item = NodeCheckStatus> + 'a {
    let job_id = job_id.to_string();
    unsupported.iter().map(move |(name, check)| {
        let declared = |field: &str, default: &str| {
            check
                .declared
                .get(field)
                .and_then(serde_yaml::Value::as_str)
                .unwrap_or(default)
                .to_string()
        };
        NodeCheckStatus {
            observation_id: None,
            citation: None,
            job_id: job_id.clone(),
            request_id: None,
            pin_bump_suite: None,
            name: name.clone(),
            state: NodeCheckState::Unsupported,
            policy: declared("policy", CheckPolicy::Advisory.as_str()),
            when: declared("when", CheckWhen::Write.as_str()),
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
            notice: Some(check.notice.clone()),
            lint_findings: None,
            declared_unverified: None,
            progress: None,
            base_attribution: None,
            failures_account_for_red: false,
            evidence: Some(crate::execution::check_evidence::unsupported_evidence()),
            plan_audit_note: None,
        }
    })
}

#[doc(hidden)]
pub fn with_unsupported_lanes(
    mut statuses: Vec<NodeCheckStatus>,
    job_id: &str,
    unsupported: &BTreeMap<String, UnsupportedCheck>,
) -> Vec<NodeCheckStatus> {
    if unsupported.is_empty() {
        return statuses;
    }
    statuses.extend(unsupported_lanes(job_id, unsupported));
    statuses.sort_by(|a, b| a.name.cmp(&b.name));
    statuses
}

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
    let live = WaveCadence::of(orch, job_id).any();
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

fn clear_conflicting_verdict(status: &mut NodeCheckStatus, diagnostic: &str) {
    status.state = NodeCheckState::Pending;
    status.request_id = None;
    status.observation_id = None;
    status.citation = None;
    status.cached = None;
    status.duration_ms = None;
    status.ran_at = None;
    status.passed = None;
    status.failed = None;
    status.skipped = None;
    status.deferred = None;
    status.parser = None;
    status.complete = None;
    status.selection = None;
    status.suite_failures = None;
    status.failure_names.clear();
    status.plan_audit_note = None;
    status.output_tail = None;
    status.failure_kind = None;
    status.suppressed_after = None;
    status.executor = None;
    status.verified_on = None;
    status.notice = Some(format!("Conflicts with base: {diagnostic}. No current verdict; earlier observations remain in history."));
    status.declared_unverified = None;
    status.progress = None;
    status.base_attribution = None;
    status.evidence = None;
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
    let cadence = WaveCadence::of(orch, job_id);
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

fn append_durability_notices(
    statuses: &mut [NodeCheckStatus],
    durability: Result<Vec<crate::execution::checks_turn_end::ReviewDurabilityError>, String>,
) {
    for status in statuses
        .iter_mut()
        .filter(|status| status.when == CheckWhen::Review.as_str())
    {
        let notices = match &durability {
            Ok(errors) => errors
                .iter()
                .filter(|error| error.member == status.name)
                .map(|error| {
                    format!(
                        "{} persistence failed for {}: {}",
                        error.step, error.member, error.error
                    )
                })
                .collect::<Vec<_>>(),
            Err(error) => vec![format!("Review durability status unreadable: {error}")],
        };
        for message in notices {
            append_notice(status, &message);
        }
    }
}

fn append_notice(status: &mut NodeCheckStatus, message: &str) {
    let notice = status.notice.get_or_insert_with(String::new);
    if notice.contains(message) {
        return;
    }
    if !notice.is_empty() {
        notice.push(' ');
    }
    notice.push_str(message);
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
    let handoff =
        crate::execution::checks::handoff::handoff_lanes(db, coords, job_id, &plan.head).await;
    let statuses = assemble_statuses(
        orch,
        job_id,
        &plan.checks,
        LaneVerdicts {
            rows: rows_by_name(rows),
            verified_on: HashMap::new(),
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
            verified_on: HashMap::new(),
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
            CheckWhen::Main | CheckWhen::Handoff => rows.contains_key(*name),
        })
        .map(|(name, check)| (name.clone(), check.clone()))
        .collect()
}

fn applicable_check_names(
    checks: &HashMap<String, CheckCommand>,
    inputs: &ResolvedInputs,
    changed: &[cairn_core_base::jj::GraphFileChange],
    project_root: &Path,
    workspace: bool,
    main: bool,
) -> HashSet<String> {
    let expected_toolchain =
        crate::execution::check_identity::expected_planning_toolchain(checks, project_root);
    let mut plans = plan_checks(checks, inputs, changed, &expected_toolchain);
    if workspace {
        crate::execution::selection::consider_workspace_inputs(&mut plans);
    }
    plans
        .into_iter()
        .filter(|plan| {
            plan.applies
                || main
                    && crate::execution::selection::keyed_by_change(
                        inputs.for_check(&plan.name),
                        changed,
                    )
        })
        .map(|plan| plan.name)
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

struct CommitSources<'a> {
    reader: &'a cairn_core_base::jj::ObjectReader,
    head: &'a str,
    read: std::cell::RefCell<HashMap<String, Option<String>>>,
}

impl cairn_cfg_gates::ReadSource for CommitSources<'_> {
    fn read(&self, path: &str) -> Option<String> {
        if let Some(source) = self.read.borrow().get(path) {
            return source.clone();
        }
        let source = self
            .reader
            .read_commit_file(self.head, path)
            .ok()
            .flatten()
            .and_then(|bytes| String::from_utf8(bytes).ok());
        self.read
            .borrow_mut()
            .insert(path.to_string(), source.clone());
        source
    }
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

pub(crate) async fn platform_gaps_for_job(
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
    let cadence = WaveCadence::of(orch, job_id);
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
    let handoff =
        crate::execution::checks::handoff::handoff_lanes(db, coords, job_id, &handoff_head).await;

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
            verified_on: HashMap::new(),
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
                    lane.notice = result.unverified_reason;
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

fn timed<T>(
    phases: &mut Vec<(&'static str, Duration)>,
    phase: &'static str,
    step: impl FnOnce() -> T,
) -> T {
    let started = Instant::now();
    let value = step();
    phases.push((phase, started.elapsed()));
    value
}

#[derive(Clone, Copy)]
struct RangeSource<'a> {
    jj: &'a cairn_core_base::jj::JjEnv,
    repository: &'a Path,
    project_root: &'a Path,
    head: &'a str,
    base: Option<&'a str>,
    contract: &'a CommitChecksContract,
    db: &'a Arc<LocalDb>,
    project_id: &'a str,
}

struct DerivedRange {
    keys: RangeKeys,
    complete: bool,
}

fn derive_range_keys(
    source: RangeSource<'_>,
    phases: &mut Vec<(&'static str, Duration)>,
) -> DerivedRange {
    let RangeSource {
        jj,
        repository,
        project_root,
        head,
        base,
        contract,
        db,
        project_id,
    } = source;
    let checks = &contract.contract.checks;
    let extra_inputs = &contract.contract.extra_inputs;
    let workspace = contract.workspace_policy.is_some();
    let needs_entries = workspace || any_check_declares_inputs(checks.values());
    let entries = timed(phases, "blocking.tree_entries", || {
        needs_entries
            .then(|| cairn_core_base::jj::tree_entries(jj, repository, head).ok())
            .flatten()
    });
    let tree_blobs = TreeBlobs { jj, repository };
    let blobs = crate::execution::inputs::WitnessedBlobs::new(&tree_blobs);
    let snapshot = TreeSnapshot::new(entries.as_deref(), &blobs);
    let runner_refusal = timed(phases, "blocking.runner_support", || {
        workspace
            .then(|| {
                checks.keys().next().and_then(|name| {
                    crate::execution::inputs::workspace_runner_support(&snapshot)
                        .err()
                        .map(|error| format!("Workspace check {name:?} cannot run here: {error}"))
                })
            })
            .flatten()
    });
    let inputs = timed(phases, "blocking.resolve_inputs", || {
        ResolvedInputs::resolve(checks, extra_inputs, &snapshot)
    });
    let head_tree = timed(phases, "blocking.head_tree", || {
        logical_tree_hash(jj, repository, head).ok()
    });
    let changed = timed(phases, "blocking.changed_files", || {
        base.and_then(|base| {
            logical_changed_files(jj, repository, base, head)
                .inspect_err(|error| {
                    log::debug!(
                        "check status: changed files of {base}..{head} unreadable: {error}"
                    );
                })
                .ok()
        })
    });
    let needs_base_entries = checks
        .keys()
        .any(|name| crate::execution::checks::needs_executor_base_content(name));
    let base_entries = timed(phases, "blocking.base_entries", || {
        base.and_then(|base| {
            crate::execution::checks::key_base_entries(
                checks,
                jj,
                repository,
                base,
                head,
                changed.as_deref().unwrap_or(&[]),
            )
        })
    });
    let lint = timed(phases, "blocking.lint_baseline", || {
        use crate::execution::lint_baseline::{
            lint_baseline_keys, BaselineGoverning, LintBaselineSource,
        };
        let governing = BaselineGoverning::sealed(
            &contract.governing_revision,
            checks,
            extra_inputs,
            contract.workspace_policy.as_ref(),
        );
        lint_baseline_keys(
            &LintBaselineSource {
                governing: &governing,
                jj,
                object_repository: project_root,
                repository,
                base: base?,
                head,
                base_label: None,
            },
            db,
            project_id,
            checks.keys().map(String::as_str),
        )
    });
    let lint_complete = lint.as_ref().is_none_or(|keys| keys.complete);
    let basis = match changed.as_deref() {
        Some(changed) => ChangeBasis::Against {
            changed,
            base_entries: base_entries.as_deref(),
            base_findings: lint.as_ref().map(|keys| keys.unread()),
        },
        None => ChangeBasis::Unknown,
    };
    let mut executed_checks = std::borrow::Cow::Borrowed(checks);
    let mut template_checks = HashMap::new();
    if let Some(changed) = changed.as_deref() {
        let toolchain =
            crate::execution::check_identity::expected_planning_toolchain(checks, project_root);
        for plan in plan_checks(checks, &inputs, changed, &toolchain) {
            let check = &checks[&plan.name];
            let command =
                crate::execution::selection::related_check_command(check, Some(&plan)).to_string();
            if command != check.command {
                executed_checks
                    .to_mut()
                    .get_mut(&plan.name)
                    .expect("plan retains its check")
                    .command = command;
                template_checks.insert(plan.name, check.clone());
            }
        }
    }
    let hashes_of = |checks_as_keyed: &HashMap<String, CheckCommand>, semantics: &str| {
        let (Some(tree_hash), None) = (&head_tree, &runner_refusal) else {
            return HashMap::new();
        };
        let mut input_hashes = check_input_hashes_under_semantics(
            checks_as_keyed,
            &inputs,
            entries.as_deref(),
            tree_hash,
            basis,
            semantics,
        );
        if let Some(policy) = &contract.workspace_policy {
            for (name, hash) in &mut input_hashes {
                *hash = crate::execution::check_identity::workspace_input_hash(
                    hash,
                    &checks[name],
                    policy,
                    extra_inputs,
                );
            }
        }
        input_hashes
    };
    let hashes_under = |semantics: &str| hashes_of(&executed_checks, semantics);
    let template_keys = |build: &str| {
        (!template_checks.is_empty()).then(|| BuildInputHashes {
            build: build.to_string(),
            input_hashes: hashes_of(&template_checks, build),
        })
    };
    let input_hashes = timed(phases, "blocking.input_hashes", || {
        hashes_under(cairn_checkenv::check_semantics_identity())
    });
    let whole_suite_hashes = timed(phases, "blocking.whole_suite_hashes", || {
        let (Some(tree_hash), None) = (&head_tree, &runner_refusal) else {
            return HashMap::new();
        };
        let mut hashes =
            whole_suite_input_hashes(checks, &inputs, entries.as_deref(), tree_hash, basis);
        if let Some(policy) = &contract.workspace_policy {
            for (name, hash) in &mut hashes {
                *hash = crate::execution::check_identity::workspace_input_hash(
                    hash,
                    &checks[name],
                    policy,
                    extra_inputs,
                );
            }
        }
        hashes
    });
    let earlier_builds = timed(phases, "blocking.earlier_builds", || {
        match (&head_tree, &runner_refusal) {
            (Some(tree_hash), None) => {
                earlier_semantics_keys(db, project_id, tree_hash, head, hashes_under)
                    .map(|earlier| {
                        template_keys(cairn_checkenv::check_semantics_identity())
                            .into_iter()
                            .chain(earlier.into_iter().flat_map(|keys| {
                                let template = template_keys(&keys.build);
                                std::iter::once(keys).chain(template)
                            }))
                            .collect()
                    })
                    .inspect_err(|error| log::debug!("check status: {error}"))
                    .ok()
            }
            _ => Some(Vec::new()),
        }
    });
    let earlier_builds_read = earlier_builds.is_some();
    let applicable_names = timed(phases, "blocking.applicable", || {
        changed.as_ref().map(|changed| {
            applicable_check_names(checks, &inputs, changed, project_root, workspace, false)
        })
    });
    let complete = head_tree.is_some()
        && (base.is_none() || changed.is_some())
        && (!needs_entries || entries.is_some())
        && !(needs_base_entries && base.is_some() && base_entries.is_none())
        && lint_complete
        && earlier_builds_read
        && !blobs.any_failed();
    DerivedRange {
        keys: RangeKeys {
            tree_hash: head_tree,
            input_hashes,
            whole_suite_hashes,
            earlier_builds: earlier_builds.unwrap_or_default(),
            applicable_names,
            runner_refusal,
            base_lint: lint
                .as_ref()
                .map(|keys| crate::execution::lint_baseline::reader_base_keys(keys.unread())),
            changed_paths: changed.as_ref().map(|changed| {
                Arc::new(changed.iter().map(|change| change.path.clone()).collect())
            }),
        },
        complete,
    }
}

#[doc(hidden)]
pub fn earlier_semantics_keys(
    db: &Arc<LocalDb>,
    project_id: &str,
    tree_hash: &str,
    commit_sha: &str,
    hashes_under: impl Fn(&str) -> HashMap<String, String>,
) -> Result<Vec<BuildInputHashes>, String> {
    Ok(crate::execution::cache::earlier_semantics_at_tree(
        db.clone(),
        project_id,
        tree_hash,
        commit_sha,
    )?
    .into_iter()
    .map(|build| BuildInputHashes {
        input_hashes: hashes_under(&build),
        build,
    })
    .collect())
}

#[doc(hidden)]
pub fn current_verdict_rows(
    db: Arc<LocalDb>,
    project_id: &str,
    checks: &HashMap<String, CheckCommand>,
    head: Option<HeadVerdictKeys<'_>>,
    whole_suite: &HashMap<String, String>,
) -> Vec<LaneRow> {
    let Some(head) = head else {
        return Vec::new();
    };
    head_verdicts(db, project_id, checks, head, whole_suite)
        .map(|rows| attribute_reuse(rows, head.tree_hash))
        .unwrap_or_default()
}

#[doc(hidden)]
pub fn rows_by_name(rows: Vec<LaneRow>) -> HashMap<String, LaneRow> {
    rows.into_iter()
        .map(|lane| (lane.row.check_name.clone(), lane))
        .collect()
}

#[derive(Default)]
#[doc(hidden)]
pub struct LaneVerdicts {
    pub rows: HashMap<String, LaneRow>,
    pub verified_on: HashMap<String, VerifiedHead>,
    pub attributions: HashMap<String, BaseAttribution>,
    pub handoff: Option<crate::execution::checks::handoff::HandoffLanes>,
    pub changed_paths: Option<Arc<BTreeSet<String>>>,
}

#[allow(clippy::too_many_arguments)]
#[doc(hidden)]
pub async fn project_compile_holds(
    db: &LocalDb,
    job: &str,
    head: &str,
    statuses: &mut [NodeCheckStatus],
) {
    use crate::execution::checks_base_compile::{hold_line, store};
    let Ok(held) = store::held_for_head(db, job, head).await else {
        return;
    };
    for record in held {
        let Some(status) = statuses
            .iter_mut()
            .find(|status| status.when == "review" && status.name == record.key.check_name)
        else {
            continue;
        };
        if status.state == NodeCheckState::Running
            || status.failure_kind.as_deref()
                == Some(CheckFailureKind::UnknownExecutorName.as_str())
            || (matches!(
                status.state,
                NodeCheckState::Passed | NodeCheckState::Failed
            ) && status.cached != Some(true)
                && status
                    .ran_at
                    .zip(record.held_at_ms)
                    .is_some_and(|(ran, held)| ran >= held))
        {
            continue;
        }
        let Some(line) = hold_line(&record) else {
            continue;
        };
        status.state = NodeCheckState::Unverified;
        status.failure_kind = Some(CheckFailureKind::BaseCompileHeld.as_str().into());
        status.notice = Some(line);
        status.observation_id = None;
        status.citation = None;
        status.cached = None;
        status.verified_on = None;
        status.request_id = None;
        status.progress = None;
        status.duration_ms = None;
        status.ran_at = None;
        status.passed = None;
        status.failed = None;
        status.skipped = None;
        status.deferred = None;
        status.parser = None;
        status.complete = None;
        status.selection = None;
        status.suite_failures = None;
        status.failure_names.clear();
        status.plan_audit_note = None;
        status.output_tail = None;
        status.suppressed_after = None;
        status.executor = None;
        status.declared_unverified = None;
        status.base_attribution = None;
        status.evidence = None;
    }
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
    wave_board: Option<&crate::execution::checks::CheckStatusBoard>,
) -> Vec<NodeCheckStatus> {
    let LaneVerdicts {
        rows: rows_by_name,
        verified_on,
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
            let handoff_notice = (check.when == CheckWhen::Handoff && !impact_excluded)
                .then(|| {
                    handoff.as_ref().map(|lanes| {
                        crate::execution::checks::handoff::lane_notice(
                            &name,
                            lanes.latest.get(&name),
                            &lanes.head,
                        )
                    })
                })
                .flatten();
            let not_applicable = main_only || check.when == CheckWhen::Handoff || impact_excluded;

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
                status.verified_on = verified_on.get(&name).cloned();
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
                        crate::execution::checks::lane_breaker_sentence(held)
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
            let progress = lane_board
                .and_then(|board| grouped_lane_progress(board, &name, request_ids.get(&name)));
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
                .then(|| main_only_notice(&name))
                .or(handoff_notice);
            NodeCheckStatus {
                observation_id: None,
                citation: None,
                job_id: job_id.to_string(),
                request_id: request_ids.get(&name).cloned(),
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
                verified_on: None,
                notice,
                lint_findings: None,
                declared_unverified: None,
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
pub fn main_only_notice(name: &str) -> String {
    format!(
        "main cadence only: runs on the default branch after merges; \
         a check request answers it on demand: append {{suite:\"{name}\",revision:\"<ref>\"}} \
         to cairn:~/checks, then run waitFor on the request URI"
    )
}

pub(crate) fn main_only_rollup(names: &[&str]) -> String {
    format!(
        "main cadence only ({}): {} \u{2014} these run on the default branch after merges; \
         a check request answers one on demand: append {{suite:\"<name>\",revision:\"<ref>\"}} \
         to cairn:~/checks, then run waitFor on the request URI",
        names.len(),
        names.join(", ")
    )
}

#[doc(hidden)]
pub fn unrecorded_output_tail(
    when: CheckWhen,
    started: bool,
    read_tail: impl FnOnce() -> Option<String>,
) -> Option<String> {
    if when == CheckWhen::Write && started {
        read_tail()
    } else {
        None
    }
}

#[doc(hidden)]
pub fn attribute_reuse(mut rows: Vec<LaneRow>, head_tree_hash: &str) -> Vec<LaneRow> {
    for lane in &mut rows {
        if lane.row.tree_hash != head_tree_hash {
            lane.row.cached = Some(true);
        }
    }
    rows
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum LaneEvidence {
    Recorded,
    NotApplicable,
    Running,
    Pending,
}

pub(crate) fn lane_evidence(has_row: bool, not_applicable: bool, started: bool) -> LaneEvidence {
    if has_row {
        LaneEvidence::Recorded
    } else if not_applicable {
        LaneEvidence::NotApplicable
    } else if started {
        LaneEvidence::Running
    } else {
        LaneEvidence::Pending
    }
}

#[allow(clippy::too_many_arguments)]
#[doc(hidden)]
pub fn status_from_row(
    job_id: &str,
    request_id: Option<String>,
    command: Option<&str>,
    policy: CheckPolicy,
    when: CheckWhen,
    row: &CheckResultCacheEntry,
    executor: Option<String>,
    changed: Option<&BTreeSet<String>>,
) -> NodeCheckStatus {
    let parsed = row
        .target_results_json
        .as_deref()
        .and_then(|s| serde_json::from_str::<ParsedCheckResult>(s).ok());
    let failure_kind = row
        .failure_kind
        .as_deref()
        .and_then(CheckFailureKind::from_stored);
    let mut failure_names: Vec<String> = parsed
        .as_ref()
        .map(|p| p.failures.iter().map(|f| f.name.clone()).collect())
        .unwrap_or_default();
    if failure_kind == Some(CheckFailureKind::TimedOut) && failure_names.is_empty() {
        failure_names = extract_running_tests(&row.output_tail);
    }
    let output_tail = if row.passed {
        None
    } else {
        Some(format_failure_excerpt(
            parsed.as_ref(),
            row.output_tail.trim_end(),
        ))
        .filter(|s| !s.trim().is_empty())
    };
    let attempted_nothing = failure_kind.is_some_and(CheckFailureKind::attempted_nothing);
    let expects_enumeration = command.map(crate::execution::check_parsers::is_test_runner_command);
    let evidence = row_evidence(row, parsed.as_ref(), expects_enumeration);
    let state = if attempted_nothing {
        NodeCheckState::Unverified
    } else {
        match verdict_evidence_with_expectation(
            row.passed,
            parsed
                .as_ref()
                .map(ParsedCheckResult::verdict_facts)
                .as_ref(),
            expects_enumeration,
        ) {
            VerdictEvidence::Failed => NodeCheckState::Failed,
            VerdictEvidence::Verified => NodeCheckState::Passed,
            VerdictEvidence::Unverified(_) => NodeCheckState::Unverified,
        }
    };
    let lint_findings = (state == NodeCheckState::Unverified)
        .then(|| {
            parsed.as_ref().and_then(|parsed| {
                crate::execution::lint_baseline::unattributed_findings(
                    &row.check_name,
                    parsed,
                    changed,
                )
            })
        })
        .flatten();
    let failures_account_for_red = state == NodeCheckState::Failed
        && row.failure_kind.is_none()
        && !evidence.class.revokes_authority()
        && parsed
            .as_ref()
            .is_some_and(ParsedCheckResult::failures_account_for_red);
    NodeCheckStatus {
        observation_id: row.source_observation_id.clone(),
        citation: None,
        job_id: job_id.to_string(),
        request_id,
        pin_bump_suite: None,
        name: row.check_name.clone(),
        state,
        policy: policy.as_str().to_string(),
        when: when.as_str().to_string(),
        cached: row.cached,
        duration_ms: (!attempted_nothing).then_some(row.duration_ms),
        ran_at: Some(row.ran_at),
        passed: parsed.as_ref().map(|p| p.passed),
        failed: parsed.as_ref().map(|p| p.failed),
        skipped: parsed.as_ref().map(|p| p.skipped),
        deferred: parsed.as_ref().map(|p| p.deferred),
        parser: parsed.as_ref().map(|p| p.parser.clone()),
        complete: parsed.as_ref().map(|p| p.complete),
        selection: parsed.as_ref().map(|p| p.selection.clone()),
        suite_failures: parsed.as_ref().map(|p| p.suite_failures),
        failure_names,
        output_tail,
        failure_kind: row.failure_kind.clone(),
        suppressed_after: (row.infra_failure_streak
            >= crate::execution::cache::OBSERVED_INFRA_FAILURE_BOUND)
            .then_some(row.infra_failure_streak),
        executor,
        verified_on: None,
        notice: {
            let mut notices = Vec::new();
            if row.source_observation_evicted {
                notices.push("source observation evicted by retention".to_string());
            }
            if let Some(notice) = parsed.as_ref().and_then(ParsedCheckResult::transfer_notice) {
                notices.push(notice.to_string());
            }
            (!notices.is_empty()).then(|| notices.join(", "))
        },
        plan_audit_note: parsed
            .as_ref()
            .and_then(ParsedCheckResult::plan_audit_not_evaluated),
        lint_findings,
        declared_unverified: parsed.and_then(|p| p.unverified),
        progress: None,
        base_attribution: None,
        failures_account_for_red,
        evidence: Some(evidence),
    }
}

fn status_fast_tier_label(status: &NodeCheckStatus) -> Option<String> {
    (status.selection.as_deref() == Some(crate::execution::check_parsers::FAST_TIER_SELECTION))
        .then(|| {
            crate::execution::check_parsers::fast_tier_label(
                status.passed.unwrap_or(0) + status.failed.unwrap_or(0),
                status.deferred.unwrap_or(0),
                status.skipped.unwrap_or(0),
            )
        })
}

fn annotation_with_notice(mut annotation: String, status: &NodeCheckStatus) -> String {
    if let Some(notice) = status.notice.as_deref().filter(|notice| !notice.is_empty()) {
        if !annotation.contains(notice) {
            if !annotation.is_empty() {
                annotation.push_str(", ");
            }
            annotation.push_str(notice);
        }
    }
    annotation
}

#[doc(hidden)]
pub fn format_status_annotation(status: &NodeCheckStatus) -> Option<String> {
    if status.is_compile_held() {
        return status.notice.clone();
    }
    if status.failure_kind.as_deref() == Some(CheckFailureKind::UnknownExecutorName.as_str()) {
        return Some(annotation_with_notice(
            configuration_warning(status.output_tail.as_deref()).to_string(),
            status,
        ));
    }
    if status.failure_kind.as_deref() == Some(CheckFailureKind::NotPlaceable.as_str()) {
        return Some(annotation_with_notice(
            not_placeable_annotation(status.output_tail.as_deref()),
            status,
        ));
    }
    if status.failure_kind.as_deref() == Some(CheckFailureKind::ConfigUnreadable.as_str()) {
        return Some(annotation_with_notice(
            UNREADABLE_CONFIG_ANNOTATION.to_string(),
            status,
        ));
    }
    if status.suppressed_after.is_some() {
        return Some(annotation_with_notice("suppressed".to_string(), status));
    }
    if status.state == NodeCheckState::Unsupported {
        return status.notice.clone();
    }
    if matches!(
        status.state,
        NodeCheckState::Running | NodeCheckState::Pending
    ) {
        if let Some(progress @ LaneProgress::Dispatching { .. }) = &status.progress {
            return Some(annotation_with_notice(progress.describe(0), status));
        }
    }
    let mut parts = Vec::new();
    match status.state {
        NodeCheckState::Unverified => {
            let reason = match (
                status.selection.as_deref(),
                status.complete,
                status.skipped.unwrap_or(0),
            ) {
                _ if status.declared_unverified.is_some() => {
                    status.declared_unverified.clone().unwrap_or_default()
                }
                _ if status.parser.as_deref().is_some_and(is_lint_parser) => {
                    "the lint did not run to completion".to_string()
                }
                (Some("empty"), _, _) => "no tests matched the change".to_string(),
                (_, _, skipped) if skipped > 0 => format!("no tests ran, {skipped} skipped"),
                (Some("full" | "filtered"), Some(false), _) => {
                    "test enumeration incomplete".to_string()
                }
                (Some("full" | "filtered"), _, _) => "no tests ran".to_string(),
                _ => "no structured coverage result".to_string(),
            };
            parts.push(format!("unverified — {reason}"));
        }
        NodeCheckState::Passed => {
            let test_counts = match (status.parser.as_deref(), status.passed, status.failed) {
                (Some(parser), Some(passed), Some(failed)) if is_test_runner_parser(parser) => {
                    Some((passed, failed))
                }
                _ => None,
            };
            if let Some(label) = status_fast_tier_label(status) {
                parts.push(label);
            } else if let Some((passed, failed)) = test_counts {
                let total = passed + failed;
                let skipped = status.skipped.unwrap_or(0);
                match (total, skipped) {
                    (0, 0) => parts.push("no tests matched the change".to_string()),
                    (0, skipped) => parts.push(format!("no tests ran, {skipped} skipped")),
                    (total, 0) => parts.push(format!("{total} tests")),
                    (total, skipped) => parts.push(format!("{total} tests, {skipped} skipped")),
                }
                if status.selection.as_deref() == Some("filtered") {
                    parts.push("filtered selection".to_string());
                }
            } else if let Some(ms) = status.duration_ms {
                parts.push(format_check_duration(ms));
            }
        }
        NodeCheckState::Failed => {
            if let Some(annotation) = failed_annotation(
                status
                    .failure_kind
                    .as_deref()
                    .and_then(CheckFailureKind::from_stored),
                status.duration_ms,
                status.passed,
                status.failed,
                status.suite_failures,
                &status.failure_names,
            ) {
                parts.push(annotation);
            }
            if let Some(label) = status_fast_tier_label(status) {
                parts.push(label);
            }
        }
        _ => {}
    }
    if let Some(note) = &status.plan_audit_note {
        parts.push(format!("plan audit: not evaluated ({note})"));
    }
    if let Some(machine) = &status.executor {
        parts.push(format!("on {machine}"));
    }
    if status.cached == Some(true) {
        parts.push("cached".to_string());
    }
    if let Some(verified) = &status.verified_on {
        parts.push(format!(
            "verified on earlier head {} over base {}; base since advanced, diff unchanged",
            short_commit(&verified.head),
            short_commit(&verified.base)
        ));
    }
    if let Some(notice) = &status.notice {
        parts.push(notice.clone());
    }
    if parts.is_empty() {
        None
    } else {
        Some(parts.join(", "))
    }
}

pub(crate) fn unverified_words(annotation: Option<&str>) -> String {
    match annotation {
        Some(annotation) if annotation.starts_with("unverified") => annotation.to_string(),
        Some(annotation) => format!("unverified \u{2014} {annotation}"),
        None => "unverified".to_string(),
    }
}

fn short_commit(commit: &str) -> &str {
    &commit[..commit.len().min(12)]
}

impl NodeCheckStatus {
    pub(crate) fn citation_suffix(&self) -> String {
        self.citation
            .as_deref()
            .map(|citation| format!(" {citation}"))
            .unwrap_or_default()
    }
}

#[doc(hidden)]
pub fn observation_citation(
    project_key: &str,
    check_name: &str,
    commit_sha: &str,
    number: u64,
) -> String {
    format!(
        "[{check_name}@{}]({})",
        short_commit(commit_sha),
        cairn_uri::build_project_check_observation_uri(project_key, number)
    )
}

// WHY: through `json_each` or a bare `project_id` filter, Turso walks the
// project's whole ledger by `(project_id, number)` (tens of seconds at 221k
// observations); one placeholder per id and `+project_id` keep each id a seek on
// the unique `id` index.
#[doc(hidden)]
pub fn observation_citations_sql(n: usize) -> String {
    format!(
        "SELECT id, check_name, commit_sha, number FROM check_result_observations
          WHERE +project_id = ? AND number IS NOT NULL AND id IN ({})",
        cairn_db::sql::placeholders(n)
    )
}

#[doc(hidden)]
pub async fn observation_citations(
    db: &LocalDb,
    project_id: &str,
    project_key: &str,
    ids: Vec<String>,
) -> HashMap<String, String> {
    if ids.is_empty() {
        return HashMap::new();
    }
    use cairn_db::turso::Value as SqlValue;
    let (project_id, project_key) = (project_id.to_string(), project_key.to_string());
    db.read(|conn| {
        let (project_id, project_key, ids) = (project_id.clone(), project_key.clone(), ids.clone());
        Box::pin(async move {
            let mut citations = HashMap::new();
            for chunk in ids.chunks(cairn_db::sql::IN_LIST_CHUNK) {
                let params = std::iter::once(SqlValue::Text(project_id.clone()))
                    .chain(chunk.iter().cloned().map(SqlValue::Text))
                    .collect::<Vec<_>>();
                let mut rows = conn
                    .query(&observation_citations_sql(chunk.len()), params)
                    .await?;
                while let Some(row) = rows.next().await? {
                    let number = u64::try_from(row.i64(3)?).unwrap_or_default();
                    citations.insert(
                        row.text(0)?,
                        observation_citation(&project_key, &row.text(1)?, &row.text(2)?, number),
                    );
                }
            }
            Ok(citations)
        })
    })
    .await
    .map_err(|error| log::debug!("check observation citations unreadable: {error}"))
    .unwrap_or_default()
}

async fn cite_observations(db: &LocalDb, coords: &JobCoords, statuses: &mut [NodeCheckStatus]) {
    let ids = statuses
        .iter()
        .filter_map(|status| status.observation_id.clone())
        .collect::<Vec<_>>();
    let citations = observation_citations(db, &coords.project_id, &coords.project_key, ids).await;
    for status in statuses {
        status.citation = status
            .observation_id
            .as_ref()
            .and_then(|id| citations.get(id).cloned());
    }
}

fn not_placeable_annotation(output_tail: Option<&str>) -> String {
    let why = output_tail
        .and_then(|tail| tail.split(". ").next())
        .map(|sentence| sentence.trim().trim_end_matches('.'))
        .filter(|sentence| !sentence.is_empty())
        .unwrap_or("no machine in the fleet can run it");
    format!("not placeable — {why}; runs when a machine that satisfies it attaches")
}

const UNREADABLE_CONFIG_ANNOTATION: &str =
    "not run — this build cannot read the project's .cairn/config.yaml; runs once it loads";

fn configuration_warning(output_tail: Option<&str>) -> &str {
    output_tail
        .map(str::trim)
        .filter(|line| !line.is_empty())
        .unwrap_or("Configuration error: unknown executor.name")
}

fn row_attempted_nothing(row: &CheckResultCacheEntry) -> bool {
    row.failure_kind
        .as_deref()
        .and_then(CheckFailureKind::from_stored)
        .is_some_and(CheckFailureKind::attempted_nothing)
}

const WAKE_DETAILED_FAILURES: usize = 4;
const WAKE_EXCERPT_CHARS: usize = 600;
const WAKE_ROLLUP_NAMES: usize = 12;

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
    let (mut lanes, mut unanswered) = head_wake_lanes(&plan, rows);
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
    unanswered: &mut Vec<String>,
) -> Vec<(String, String)> {
    use crate::execution::checks_base_compile::{hold_line, store};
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
        unanswered.retain(|lane| lane != name);
        held.push((name.clone(), line));
    }
    held
}

fn head_wake_lanes(plan: &WavePlan, rows: Vec<LaneRow>) -> (Vec<LaneRow>, Vec<String>) {
    let lanes: Vec<LaneRow> = rows
        .into_iter()
        .filter(|lane| plan.checks.contains_key(&lane.row.check_name))
        .collect();
    let mut unanswered: Vec<String> = plan
        .checks
        .iter()
        .filter(|(name, check)| {
            matches!(check.when, CheckWhen::Review | CheckWhen::Write)
                && plan.applicable_names.contains(*name)
                && !lanes.iter().any(|lane| &lane.row.check_name == *name)
        })
        .map(|(name, _)| name.clone())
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

#[derive(Debug, Clone, PartialEq, Eq)]
#[doc(hidden)]
pub struct WaveCancellations {
    pub(crate) lanes: Vec<crate::execution::checks_turn_end::CancelledLane>,
    pub(crate) settled_at: i64,
    pub(crate) by_restart: bool,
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

#[doc(hidden)]
pub fn format_check_wake_body(
    lanes: &[LaneRow],
    unanswered: &[String],
    held: &[(String, String)],
    unsupported: &BTreeMap<String, UnsupportedCheck>,
    attributions: &HashMap<String, BaseAttribution>,
    cancellations: Option<&WaveCancellations>,
) -> Option<String> {
    let mut cancelled: Vec<&crate::execution::checks_turn_end::CancelledLane> = cancellations
        .map(|wave| {
            wave.lanes
                .iter()
                .filter(|cancelled| !unsupported.contains_key(&cancelled.name))
                .filter(|cancelled| {
                    !lanes.iter().any(|lane| {
                        lane.row.check_name == cancelled.name
                            && (lane.row.input_hash == cancelled.input_hash
                                || lane.row.ran_at > wave.settled_at)
                    })
                })
                .collect()
        })
        .unwrap_or_default();
    cancelled.sort_by(|left, right| left.name.cmp(&right.name));
    cancelled.dedup_by(|left, right| left.name == right.name);
    let mut lanes: Vec<&LaneRow> = lanes
        .iter()
        .filter(|lane| !unsupported.contains_key(&lane.row.check_name))
        .filter(|lane| {
            !cancelled
                .iter()
                .any(|cancelled| cancelled.name == lane.row.check_name)
        })
        .collect();
    let unanswered: Vec<&String> = unanswered
        .iter()
        .filter(|name| !unsupported.contains_key(*name))
        .filter(|name| !cancelled.iter().any(|cancelled| &cancelled.name == *name))
        .collect();
    if lanes.is_empty()
        && unanswered.is_empty()
        && held.is_empty()
        && unsupported.is_empty()
        && cancelled.is_empty()
    {
        return None;
    }
    lanes.sort_by(|left, right| left.row.check_name.cmp(&right.row.check_name));
    let mut failing: Vec<&CheckResultCacheEntry> = Vec::new();
    let mut uncharged: Vec<&CheckResultCacheEntry> = Vec::new();
    let mut no_verdict: Vec<(&CheckResultCacheEntry, LaneExistence)> = Vec::new();
    let mut passing: Vec<String> = Vec::new();
    let mut not_applicable: Vec<String> = Vec::new();
    let mut unplaceable: Vec<String> = Vec::new();
    let mut unreadable: Vec<String> = Vec::new();
    let mut configuration_warnings = Vec::new();
    for lane in &lanes {
        let row = &lane.row;
        if row_attempted_nothing(row) {
            if row_kind_is(row, CheckFailureKind::UnknownExecutorName) {
                configuration_warnings.push(row);
            } else if row_kind_is(row, CheckFailureKind::ConfigUnreadable) {
                unreadable.push(row.check_name.clone());
            } else {
                unplaceable.push(row.check_name.clone());
            }
            continue;
        }
        match entry_existence(row) {
            LaneExistence::Complete if row.passed => passing.push(row.check_name.clone()),
            LaneExistence::Complete => match attributions.get(&row.check_name) {
                Some(attribution) if attribution.accounted_by_base() => uncharged.push(row),
                _ => failing.push(row),
            },
            LaneExistence::NoSelectableWork => not_applicable.push(row.check_name.clone()),
            existence => no_verdict.push((row, existence)),
        }
    }
    let mut without_verdict: Vec<(String, String)> = no_verdict
        .iter()
        .map(|(row, existence)| {
            (
                row.check_name.clone(),
                wake_no_verdict_detail(row, existence),
            )
        })
        .chain(unanswered.iter().map(|name| {
            (
                (*name).clone(),
                "no verdict recorded at this head".to_string(),
            )
        }))
        .chain(held.iter().cloned())
        .collect();
    without_verdict.sort_by(|left, right| left.0.cmp(&right.0));
    let silent = without_verdict.len() + cancelled.len();
    let judged = passing.len() + failing.len() + uncharged.len() + silent;
    let clean = failing.is_empty() && uncharged.is_empty() && silent == 0;
    let mut out = match (failing.len(), silent) {
        (failed, silent) if !uncharged.is_empty() => {
            let failed = match failed {
                0 => "none failing".to_string(),
                failed => format!("{failed} of {judged} failing"),
            };
            let silent = match silent {
                0 => String::new(),
                silent => format!(", {silent} without a verdict"),
            };
            let lanes = match uncharged.len() {
                1 => "1 lane".to_string(),
                red => format!("{red} lanes"),
            };
            format!(
                "Project checks on this node: {failed}{silent}; {lanes} red only with failures \
                 the exact base also fails or main fails now and then.\n"
            )
        }
        (0, 0) if passing.is_empty() => "Project checks on this node: no lane holds a verdict.".to_string(),
        (0, 0) => format!(
            "Project checks on this node: all {} passing ({}).",
            passing.len(),
            join_capped(&passing, WAKE_ROLLUP_NAMES)
        ),
        (0, silent) => format!(
            "Project checks on this node: none failing; {silent} of {judged} without a verdict.\n"
        ),
        (failed, 0) => format!("Project checks on this node: {failed} of {judged} failing.\n"),
        (failed, silent) => format!(
            "Project checks on this node: {failed} of {judged} failing, {silent} without a verdict.\n"
        ),
    };
    let reds: Vec<&CheckResultCacheEntry> = failing.iter().chain(&uncharged).copied().collect();
    for row in reds.iter().take(WAKE_DETAILED_FAILURES) {
        out.push_str(&format!(
            "\n- \u{2717} {} \u{2014} {}",
            row.check_name,
            wake_failure_detail(row, attributions.get(&row.check_name))
        ));
    }
    if reds.len() > WAKE_DETAILED_FAILURES {
        let rest: Vec<String> = reds
            .iter()
            .skip(WAKE_DETAILED_FAILURES)
            .map(|row| row.check_name.clone())
            .collect();
        out.push_str(&format!(
            "\n- \u{2717} also failing: {}",
            join_capped(&rest, WAKE_ROLLUP_NAMES)
        ));
    }
    for (name, detail) in without_verdict.iter().take(WAKE_DETAILED_FAILURES) {
        out.push_str(&format!("\n- \u{2298} {name} \u{2014} {detail}"));
    }
    if without_verdict.len() > WAKE_DETAILED_FAILURES {
        let rest: Vec<String> = without_verdict
            .iter()
            .skip(WAKE_DETAILED_FAILURES)
            .map(|(name, _)| name.clone())
            .collect();
        out.push_str(&format!(
            "\n- \u{2298} also without a verdict: {}",
            join_capped(&rest, WAKE_ROLLUP_NAMES)
        ));
    }
    let rerun = if cancellations.is_some_and(|wave| wave.by_restart) {
        "the runner's next boot re-runs its wave"
    } else {
        "it runs again the next time checks run for this tree"
    };
    for lane in cancelled.iter().take(WAKE_DETAILED_FAILURES) {
        out.push_str(&format!(
            "\n- \u{2298} {} \u{2014} cancelled before it produced a verdict on this head: {}; \
             no verdict was recorded, and {rerun}",
            lane.name, lane.cause
        ));
    }
    if cancelled.len() > WAKE_DETAILED_FAILURES {
        let rest: Vec<String> = cancelled
            .iter()
            .skip(WAKE_DETAILED_FAILURES)
            .map(|lane| lane.name.clone())
            .collect();
        out.push_str(&format!(
            "\n- \u{2298} also cancelled without a verdict: {}",
            join_capped(&rest, WAKE_ROLLUP_NAMES)
        ));
    }
    if !clean && !passing.is_empty() {
        out.push_str(&format!(
            "\n- \u{2713} passing: {}",
            join_capped(&passing, WAKE_ROLLUP_NAMES)
        ));
    }
    if !not_applicable.is_empty() {
        out.push_str(&format!(
            "\n- not applicable (nothing in their domain changed): {}",
            join_capped(&not_applicable, WAKE_ROLLUP_NAMES)
        ));
    }
    for row in configuration_warnings {
        out.push_str(&format!(
            "\n- ⚠ {}: {}",
            row.check_name,
            configuration_warning(Some(&row.output_tail)),
        ));
    }
    for (names, why) in [
        (
            &unplaceable,
            "not placeable (no machine in the fleet can run them yet)",
        ),
        (
            &unreadable,
            "not run (this build cannot read the project's .cairn/config.yaml)",
        ),
    ] {
        if !names.is_empty() {
            out.push_str(&format!(
                "\n- ⚠ {why}: {}",
                join_capped(names, WAKE_ROLLUP_NAMES)
            ));
        }
    }
    for (name, check) in unsupported {
        out.push_str(&format!("\n- {name}: {}", check.notice));
    }
    for lane in &lanes {
        if let Some(note) = newer_attempt_note(lane) {
            out.push_str(&format!("\n- {}: {note}", lane.row.check_name));
        }
        if let Some(note) = plan_audit_not_evaluated(lane.row.target_results_json.as_deref()) {
            out.push_str(&format!(
                "\n- {}: plan audit: not evaluated ({note})",
                lane.row.check_name
            ));
        }
    }
    Some(out)
}

fn plan_audit_not_evaluated(target_results_json: Option<&str>) -> Option<String> {
    let json = target_results_json.filter(|json| json.contains("\"not-evaluated\""))?;
    serde_json::from_str::<ParsedCheckResult>(json)
        .ok()?
        .plan_audit_not_evaluated()
}

fn wake_no_verdict_detail(row: &CheckResultCacheEntry, existence: &LaneExistence) -> String {
    match existence {
        LaneExistence::Breaker { after } => {
            format!("not run \u{2014} suppressed after {after} infrastructure failures")
        }
        LaneExistence::Died { .. } => {
            format!(
                "died without a verdict \u{2014} {}",
                wake_failure_detail(row, None)
            )
        }
        LaneExistence::Empty => {
            let parsed = row
                .target_results_json
                .as_deref()
                .and_then(|json| serde_json::from_str::<ParsedCheckResult>(json).ok());
            let reason = match verdict_evidence(row.passed, parsed.as_ref()) {
                VerdictEvidence::Unverified(reason) => reason.to_string(),
                _ => CheckFailureKind::Selection.describe(row.duration_ms),
            };
            format!("no verdict \u{2014} {reason}")
        }
        LaneExistence::Unverified(_) => entry_evidence(row).words(),
        other => format!("no verdict \u{2014} {}", other.describe()),
    }
}

fn wake_failure_detail(
    row: &CheckResultCacheEntry,
    attribution: Option<&BaseAttribution>,
) -> String {
    let parsed = row
        .target_results_json
        .as_deref()
        .and_then(|json| serde_json::from_str::<ParsedCheckResult>(json).ok());
    let kind = row
        .failure_kind
        .as_deref()
        .and_then(CheckFailureKind::from_stored);
    let mut names: Vec<String> = parsed
        .as_ref()
        .map(|p| p.failures.iter().map(|f| f.name.clone()).collect())
        .unwrap_or_default();
    if kind == Some(CheckFailureKind::TimedOut) && names.is_empty() {
        names = extract_running_tests(&row.output_tail);
    }
    let annotation = failed_annotation(
        kind,
        Some(row.duration_ms),
        parsed.as_ref().map(|p| p.passed),
        parsed.as_ref().map(|p| p.failed),
        parsed.as_ref().map(|p| p.suite_failures),
        &names,
    )
    .unwrap_or_else(|| format!("exit {}", row.exit_code));

    let named = kind != Some(CheckFailureKind::TimedOut) && !names.is_empty();
    let header = match attribution.filter(|_| named) {
        Some(attribution) => {
            let mut header = format!("{annotation}; {}", attribution.headline());
            for line in attribution.line_texts() {
                header.push_str(&format!("\n    {line}"));
            }
            header
        }
        None if named => format!("{annotation}: {}", join_failure_names(&names)),
        None => annotation,
    };
    let report = parsed
        .as_ref()
        .and_then(|p| p.report.as_deref())
        .filter(|report| !report.trim().is_empty());
    let excerpt = match report {
        Some(report) => report_excerpt(report, row.output_tail.trim_end(), WAKE_EXCERPT_CHARS),
        None if named => return header,
        None => {
            let excerpt = format_failure_excerpt(parsed.as_ref(), row.output_tail.trim_end());
            anchored_tail(excerpt.trim_end(), WAKE_EXCERPT_CHARS)
        }
    };
    if excerpt.trim().is_empty() {
        return header;
    }
    let indented = excerpt
        .lines()
        .map(|line| format!("    {line}"))
        .collect::<Vec<_>>()
        .join("\n");
    format!("{header}\n{indented}")
}

pub(crate) fn failed_annotation(
    failure_kind: Option<CheckFailureKind>,
    duration_ms: Option<i64>,
    passed: Option<usize>,
    failed: Option<usize>,
    suite_failures: Option<usize>,
    names: &[String],
) -> Option<String> {
    if let Some(kind) = failure_kind {
        let mut s = if kind == CheckFailureKind::RunnerError {
            match passed.unwrap_or(0) {
                0 => "test runner failed before reporting tests".to_string(),
                passed => format!(
                    "test runner failed after {passed} tests passed with no assertion failures"
                ),
            }
        } else {
            kind.describe(duration_ms.unwrap_or(0))
        };
        if kind == CheckFailureKind::TimedOut && !names.is_empty() {
            s.push_str(&format!(
                "; still running: {}",
                join_capped(names, MAX_FAILURE_NAMES)
            ));
        }
        return Some(s);
    }
    let (Some(failed), Some(passed)) = (failed, passed) else {
        return None;
    };
    let suites = suite_failures.unwrap_or(0);
    let mut segments = Vec::new();
    let audit = names
        .iter()
        .filter(|name| name.starts_with(PLAN_AUDIT_FAILURE_PREFIX))
        .count();
    if failed == 0 && passed == 0 && suites == 0 && audit == 0 {
        return Some("check failed before reporting test failures — unverified".to_string());
    }
    if audit > 0 {
        segments.push(format!("plan audit: {audit} gating"));
        if failed == 0 && suites == 0 {
            segments.push(format!("all {passed} passed"));
        }
    }
    if failed > 0 {
        segments.push(format!("{failed} of {} failed", failed + passed));
    }
    if suites > 0 {
        let noun = if suites == 1 { "suite" } else { "suites" };
        segments.push(format!("{suites} {noun} failed to load"));
    }
    Some(segments.join(", "))
}

pub(crate) fn join_capped(names: &[String], max: usize) -> String {
    let shown: Vec<&str> = names.iter().take(max).map(String::as_str).collect();
    let more = names.len().saturating_sub(shown.len());
    if more > 0 {
        format!("{}, +{more} more", shown.join(", "))
    } else {
        shown.join(", ")
    }
}

fn format_check_duration(ms: i64) -> String {
    if ms >= 1000 {
        format!("{:.1}s", ms as f64 / 1000.0)
    } else {
        format!("{ms}ms")
    }
}

pub(crate) fn formatted_failure_names(status: &NodeCheckStatus) -> Option<String> {
    let parsed = ParsedCheckResult {
        schema_version: 1,
        complete: false,
        selection: "unknown".to_string(),
        tests: vec![],
        undeclared_skips: 0,
        parser: "node-status".to_string(),
        passed: status.passed.unwrap_or(0),
        failed: status.failed.unwrap_or(status.failure_names.len()),
        skipped: status.skipped.unwrap_or(0),
        suite_failures: status.suite_failures.unwrap_or(0),
        phases: None,
        deferred: 0,
        report: None,
        failures: status
            .failure_names
            .iter()
            .map(|name| crate::execution::check_parsers::CheckFailure {
                name: name.clone(),
                message: None,
            })
            .collect(),
        unverified: None,
        lint_findings: None,
        target_triple: None,
        compile_diagnostics: Vec::new(),
        plan_audit: None,
        accounting: None,
        ingestion: None,
    };
    format_failure_names(&parsed)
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
    use crate::execution::checks::CheckCapture;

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

    #[tokio::test]
    async fn armed_merge_handoff_receipts_are_scoped_to_job_head_and_cadence() {
        use crate::execution::checks::requests::{self, testing};

        let (_root, orch) = testing::row_fixture().await;
        let exact = testing::insert_request(
            &orch,
            "running",
            "cadence='handoff', commit_sha='head', number=1",
        )
        .await;
        testing::insert_request(
            &orch,
            "recorded",
            "cadence='handoff', commit_sha='other', number=2",
        )
        .await;
        testing::insert_request(
            &orch,
            "recorded",
            "cadence='carried', commit_sha='head', number=3",
        )
        .await;
        testing::insert_request(
            &orch,
            "recorded",
            "cadence='handoff', commit_sha='head', requester_job_id='x', number=4",
        )
        .await;
        let rows = requests::requests_of_cadence_at(&orch.db.local, "j", "handoff", "head")
            .await
            .unwrap();
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].id, exact);
        assert!(settled_handoff_answer(&rows[0]).is_none());
        assert!(
            requests::requests_of_cadence_at(&orch.db.local, "j", "handoff", "missing")
                .await
                .unwrap()
                .is_empty()
        );
    }

    #[test]
    fn armed_merge_handoff_green_requires_verified_recorded_evidence_at_the_exact_head() {
        use crate::execution::checks::requests::CheckRequestAnswer;

        let answer_for = |passed, verified, observation: Option<&str>| {
            serde_json::from_value::<CheckRequestAnswer>(serde_json::json!({
                "state": "complete",
                "result": {
                    "checkName": "handoff-check",
                    "commitSha": "head",
                    "treeHash": "tree",
                    "inputHash": "input",
                    "environmentFingerprint": "environment",
                    "observationRef": observation,
                    "reusable": true,
                    "disposition": "fresh",
                    "passed": passed,
                    "verified": verified,
                    "outputTail": ""
                }
            }))
            .unwrap()
        };
        let green = answer_for(true, true, Some("cairn://p/project/check-observations/1"));
        assert_eq!(
            handoff_receipt("handoff-check", "head", &green),
            VerdictState::Passed
        );
        assert_eq!(
            handoff_receipt("handoff-check", "other", &green),
            VerdictState::Unverified
        );
        assert_eq!(
            handoff_receipt("other-suite", "head", &green),
            VerdictState::Unverified
        );
        assert_eq!(
            handoff_receipt("handoff-check", "head", &answer_for(true, true, None)),
            VerdictState::Unverified
        );
        assert_eq!(
            handoff_receipt(
                "handoff-check",
                "head",
                &answer_for(false, false, Some("cairn://p/project/check-observations/1"))
            ),
            VerdictState::Failed
        );
    }

    #[test]
    fn armed_merges_wait_for_advisories_and_distinguish_red_from_absent() {
        let lane = |name, when: CheckWhen, state| {
            empty_status(name, CheckPolicy::Advisory.as_str(), when.as_str(), state)
        };
        let mut earlier = lane("earlier", CheckWhen::Review, NodeCheckState::Passed);
        earlier.verified_on = Some(VerifiedHead {
            head: "previous".to_string(),
            base: "base".to_string(),
        });
        let lanes = [
            lane("main", CheckWhen::Main, NodeCheckState::Failed),
            lane("green", CheckWhen::Write, NodeCheckState::Passed),
            lane("ignored", CheckWhen::Review, NodeCheckState::NotApplicable),
            lane("running", CheckWhen::Review, NodeCheckState::Running),
            lane("red", CheckWhen::Review, NodeCheckState::Failed),
            earlier,
        ];
        assert_eq!(
            armed_merge_checks(&lanes, &OpenTestIncidents::new()),
            ArmedMergeChecks {
                failed: vec!["red".to_string()],
                unverified: vec!["running".to_string(), "earlier".to_string()],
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
        use crate::execution::checks_main::BaseMatch;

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
                crate::execution::checks_main::TestRate { red: 3, ran: 10 },
            )]))),
        );
        assert!(
            !clears(&intermittent, &none),
            "green at base, red on main before"
        );
        assert!(clears(&intermittent, &open));
        assert_eq!(
            classify_lane(&intermittent, false, &open).1,
            Some(
                crate::merge_requests::lane_snapshot::MainOwn::OpenIncidents {
                    incidents: vec!["cairn://p/cairn/11130".to_string()],
                    base_observation: None,
                }
            ),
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
            }
        );
    }
}
