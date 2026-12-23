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
use crate::execution::selection::plan_checks;
use crate::orchestrator::generation_cache::GenerationCache;
use crate::orchestrator::Orchestrator;
use crate::runs::batches::types::CheckStatusEntry;
use cairn_config::project_source::ConfigRevision;
use cairn_core_base::jj::{logical_changed_files, logical_tree_hash};
use cairn_core_base::storage::{LocalDb, RowExt};
use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use std::future::Future;
use std::path::Path;
use std::sync::atomic::{AtomicU64, Ordering as AtomicOrdering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

pub(crate) struct NodeCheckStatusCache {
    cache: GenerationCache<Vec<NodeCheckStatus>>,
    projects: Mutex<HashMap<String, String>>,
    contracts: Mutex<HashMap<(ConfigRevision, String), Arc<CommitChecksContract>>>,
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

    fn remember_projected_range(&self, job_id: &str, head: &str, base: &str) {
        self.with_job_ranges(job_id, |ranges| {
            if ranges.by_head.len() >= PROJECTED_HEADS && !ranges.by_head.contains_key(head) {
                ranges.by_head.clear();
            }
            ranges.by_head.insert(head.to_string(), base.to_string());
        });
    }

    fn remember_live_range(&self, job_id: &str, head: &str, base: &str) {
        self.with_job_ranges(job_id, |ranges| {
            ranges.live = Some((head.to_string(), base.to_string()));
        });
    }

    pub(crate) fn projected_range(
        &self,
        job_id: &str,
        head: Option<&str>,
    ) -> Option<(String, String)> {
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
struct RangeKeys {
    tree_hash: Option<String>,
    input_hashes: HashMap<String, String>,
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

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum VerdictEvidence {
    Failed,
    Verified,
    Unverified(UnverifiedReason),
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum UnverifiedReason {
    IncompleteLint,
    EmptySelection,
    AllSkipped(usize),
    IncompleteEnumeration,
    NoTestsRan,
    NoStructuredResult,
    Declared(String),
}

impl std::fmt::Display for UnverifiedReason {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::IncompleteLint => f.write_str("the lint did not run to completion"),
            Self::EmptySelection => f.write_str("no tests matched the selection"),
            Self::AllSkipped(skipped) => write!(f, "no tests ran; {skipped} skipped"),
            Self::IncompleteEnumeration => f.write_str("test enumeration was incomplete"),
            Self::NoTestsRan => f.write_str("no tests ran"),
            Self::NoStructuredResult => {
                f.write_str("the command produced no structured coverage result")
            }
            Self::Declared(reason) => f.write_str(reason),
        }
    }
}

pub fn verdict_evidence(passed: bool, parsed: Option<&ParsedCheckResult>) -> VerdictEvidence {
    verdict_evidence_from_facts(
        passed,
        parsed.map(ParsedCheckResult::verdict_facts).as_ref(),
    )
}

pub fn verdict_evidence_from_facts(
    passed: bool,
    parsed: Option<&VerdictFacts<'_>>,
) -> VerdictEvidence {
    verdict_evidence_with_expectation(passed, parsed, None)
}

pub(crate) fn verdict_evidence_with_expectation(
    passed: bool,
    parsed: Option<&VerdictFacts<'_>>,
    expects_enumeration: Option<bool>,
) -> VerdictEvidence {
    if !passed {
        return VerdictEvidence::Failed;
    }
    let Some(parsed) = parsed else {
        return if expects_enumeration == Some(false) {
            VerdictEvidence::Verified
        } else {
            VerdictEvidence::Unverified(UnverifiedReason::NoStructuredResult)
        };
    };
    if let Some(reason) = &parsed.unverified {
        return VerdictEvidence::Unverified(UnverifiedReason::Declared(reason.to_string()));
    }
    let reason = if parsed.is_incomplete_lint() {
        UnverifiedReason::IncompleteLint
    } else if !parsed.is_test_runner() {
        return VerdictEvidence::Verified;
    } else if parsed.selection == "empty" {
        UnverifiedReason::EmptySelection
    } else if parsed.tests_run() == 0 && parsed.skipped > 0 {
        UnverifiedReason::AllSkipped(parsed.skipped)
    } else if !parsed.complete {
        UnverifiedReason::IncompleteEnumeration
    } else if parsed.tests_run() == 0 {
        UnverifiedReason::NoTestsRan
    } else {
        return VerdictEvidence::Verified;
    };
    VerdictEvidence::Unverified(reason)
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Serialize)]
#[serde(rename_all = "lowercase")]
pub enum VerdictState {
    Passed,
    Failed,
    Unverified,
}

impl VerdictState {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Passed => "passed",
            Self::Failed => "failed",
            Self::Unverified => "unverified",
        }
    }
}

impl VerdictEvidence {
    pub(crate) fn state(&self) -> VerdictState {
        match self {
            Self::Failed => VerdictState::Failed,
            Self::Verified => VerdictState::Passed,
            Self::Unverified(_) => VerdictState::Unverified,
        }
    }

    pub(crate) fn reason(&self) -> Option<String> {
        match self {
            Self::Unverified(reason) => Some(reason.to_string()),
            _ => None,
        }
    }

    pub(crate) fn words(&self) -> String {
        match self {
            Self::Unverified(reason) => format!("unverified \u{2014} {reason}"),
            other => other.state().as_str().to_string(),
        }
    }
}

pub(crate) fn entry_evidence(row: &CheckResultCacheEntry) -> VerdictEvidence {
    let parsed = row
        .target_results_json
        .as_deref()
        .and_then(|json| serde_json::from_str::<ParsedCheckResult>(json).ok());
    match verdict_evidence(row.passed, parsed.as_ref()) {
        VerdictEvidence::Unverified(UnverifiedReason::NoStructuredResult) => {
            VerdictEvidence::Verified
        }
        evidence => evidence,
    }
}

pub(crate) async fn judged_row_verdict_conn(
    conn: &cairn_core_base::storage::TrackedConnection,
    project_id: &str,
    check_name: &str,
    verdict_platforms: &[String],
    row: CheckResultCacheEntry,
    reader: Option<crate::execution::lint_baseline::ReaderBase<'_>>,
    workspace: bool,
) -> cairn_core_base::storage::DbResult<Option<(CheckResultCacheEntry, VerdictEvidence)>> {
    let judged = crate::execution::lint_baseline::judge_recorded_row_conn(
        conn,
        project_id,
        check_name,
        verdict_platforms,
        row,
        reader,
        workspace,
    )
    .await?;
    Ok(judged.map(|row| {
        let evidence = entry_evidence(&row);
        (row, evidence)
    }))
}

#[derive(Debug, Clone, Copy)]
pub struct RecordedObservation<'a> {
    pub observation_id: &'a str,
    pub check_name: &'a str,
    pub tree_hash: &'a str,
    pub input_hash: &'a str,
    pub exit_code: i32,
    pub failure_kind: Option<&'a str>,
    pub verdict_result: Option<&'a ParsedCheckResult>,
    pub verdict_platform: Option<&'a str>,
    pub workspace: bool,
}

impl<'a> From<&'a crate::execution::cache::CheckResultObservationProjection>
    for RecordedObservation<'a>
{
    fn from(observation: &'a crate::execution::cache::CheckResultObservationProjection) -> Self {
        Self {
            observation_id: &observation.observation_id,
            check_name: &observation.check_name,
            tree_hash: &observation.source_tree_hash,
            input_hash: &observation.source_input_hash,
            exit_code: observation.exit_code,
            failure_kind: observation.failure_kind.as_deref(),
            verdict_result: observation.verdict_result.as_ref(),
            verdict_platform: observation.verdict_platform.as_deref(),
            workspace: matches!(
                observation.governing_revision,
                Some(ConfigRevision::WorkspaceCommit { .. })
            ),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ObservationVerdict {
    pub state: VerdictState,
    pub words: String,
    pub reason: Option<String>,
    pub recorded: Option<String>,
    pub report: Vec<String>,
}

const OBSERVATION_REPORT_LINES: usize = 40;

pub async fn observation_verdict_conn(
    conn: &cairn_core_base::storage::TrackedConnection,
    project_id: &str,
    observation: RecordedObservation<'_>,
) -> cairn_core_base::storage::DbResult<ObservationVerdict> {
    let row = match crate::execution::cache::check_result_for_observation_conn(
        conn,
        project_id,
        observation.check_name,
        observation.input_hash,
        observation.observation_id,
    )
    .await?
    {
        Some(row) => row,
        None => crate::execution::cache::CheckResultCacheEntry::standing_for_observation(
            project_id,
            observation,
        ),
    };
    let recorded = entry_evidence(&row);
    let platforms = vec![observation
        .verdict_platform
        .unwrap_or_else(|| crate::execution::check_identity::gating_platform())
        .to_string()];
    let judged = judged_row_verdict_conn(
        conn,
        project_id,
        observation.check_name,
        &platforms,
        row,
        None,
        observation.workspace,
    )
    .await?;
    let Some((row, evidence)) = judged else {
        return Ok(ObservationVerdict {
            state: recorded.state(),
            words: recorded.words(),
            reason: recorded.reason(),
            recorded: None,
            report: Vec::new(),
        });
    };
    let parsed = row
        .target_results_json
        .as_deref()
        .and_then(|json| serde_json::from_str::<ParsedCheckResult>(json).ok());
    let report = parsed
        .as_ref()
        .filter(|_| {
            crate::execution::lint_baseline::subtracts_base_findings(observation.check_name)
        })
        .and_then(|parsed| parsed.report.as_deref())
        .map(|report| {
            report
                .lines()
                .filter(|line| !line.trim().is_empty())
                .take(OBSERVATION_REPORT_LINES)
                .map(str::to_string)
                .collect()
        })
        .unwrap_or_default();
    let recorded = (recorded != evidence).then(|| {
        let against = parsed
            .as_ref()
            .and_then(|parsed| parsed.lint_findings.as_ref()?.baseline.as_ref())
            .map(|baseline| {
                format!(
                    " (judged now against base {})",
                    &baseline.commit[..baseline.commit.len().min(12)]
                )
            })
            .unwrap_or_default();
        format!("{}{against}", recorded.words())
    });
    Ok(ObservationVerdict {
        state: evidence.state(),
        words: evidence.words(),
        reason: evidence.reason(),
        recorded,
        report,
    })
}

pub async fn job_observation_verdicts(
    db: &LocalDb,
    observations: Vec<(String, String, i64)>,
) -> Result<Vec<Option<ObservationVerdict>>, String> {
    db.read(move |conn| {
        Box::pin(async move {
            let mut verdicts = Vec::with_capacity(observations.len());
            for (job_id, check_name, ran_at) in &observations {
                verdicts.push(
                    stored_observation_verdict_conn(
                        conn,
                        "job_id = ?1 AND ran_at = ?2 AND check_name = ?3",
                        (job_id.clone(), *ran_at, check_name.clone()),
                    )
                    .await?,
                );
            }
            Ok(verdicts)
        })
    })
    .await
    .map_err(|error| format!("Failed to judge the observations' verdicts: {error}"))
}

pub async fn observation_verdict_by_id(
    db: &LocalDb,
    project_id: &str,
    observation_id: &str,
) -> Result<Option<ObservationVerdict>, String> {
    let key = (project_id.to_string(), observation_id.to_string());
    db.read(move |conn| {
        Box::pin(async move {
            stored_observation_verdict_conn(conn, "project_id = ?1 AND id = ?2", key).await
        })
    })
    .await
    .map_err(|error| format!("Failed to judge the observation's verdict: {error}"))
}

async fn stored_observation_verdict_conn(
    conn: &cairn_core_base::storage::TrackedConnection,
    filter: &str,
    params: impl cairn_db::turso::IntoParams,
) -> cairn_core_base::storage::DbResult<Option<ObservationVerdict>> {
    let mut rows = conn
        .query(
            &format!(
                "SELECT id, project_id, tree_hash, input_hash, exit_code, failure_kind,
                        verdict_result_json, verdict_platform, config_source, check_name
                   FROM check_result_observations
                  WHERE {filter}
                  LIMIT 1"
            ),
            params,
        )
        .await?;
    let Some(row) = rows.next().await? else {
        return Ok(None);
    };
    let (id, project_id, tree_hash, input_hash) =
        (row.text(0)?, row.text(1)?, row.text(2)?, row.text(3)?);
    let failure_kind = row.opt_text(5)?;
    let verdict_result = row
        .opt_text(6)?
        .and_then(|json| serde_json::from_str::<ParsedCheckResult>(&json).ok());
    let verdict_platform = row.opt_text(7)?;
    let workspace = row.opt_text(8)?.as_deref() == Some("workspace");
    let check_name = row.text(9)?;
    let exit_code = row.i64(4)? as i32;
    drop(rows);
    let observation = RecordedObservation {
        observation_id: &id,
        check_name: &check_name,
        tree_hash: &tree_hash,
        input_hash: &input_hash,
        exit_code,
        failure_kind: failure_kind.as_deref(),
        verdict_result: verdict_result.as_ref(),
        verdict_platform: verdict_platform.as_deref(),
        workspace,
    };
    Ok(Some(
        observation_verdict_conn(conn, &project_id, observation).await?,
    ))
}

#[derive(Debug, Clone, serde::Serialize)]
#[serde(rename_all = "camelCase")]
pub struct LatestCheckVerdict {
    #[serde(flatten)]
    pub entry: CheckResultCacheEntry,
    pub state: VerdictState,
    pub reason: Option<String>,
}

pub fn list_latest_check_verdicts_for_project(
    db: Arc<LocalDb>,
    project_id: &str,
) -> Result<Vec<LatestCheckVerdict>, String> {
    let rows =
        crate::execution::cache::list_latest_check_results_for_project(db.clone(), project_id)?;
    let project_id = project_id.to_string();
    crate::execution::cache::run_checkpoint_cache_db(async move {
        db.read(move |conn| {
            Box::pin(async move {
                let platforms =
                    vec![crate::execution::check_identity::gating_platform().to_string()];
                let mut out = Vec::with_capacity(rows.len());
                for row in rows {
                    let check_name = row.check_name.clone();
                    let workspace = matches!(
                        row.governing_revision,
                        Some(ConfigRevision::WorkspaceCommit { .. })
                    );
                    let (entry, evidence) = match judged_row_verdict_conn(
                        conn,
                        &project_id,
                        &check_name,
                        &platforms,
                        row.clone(),
                        None,
                        workspace,
                    )
                    .await?
                    {
                        Some(judged) => judged,
                        None => {
                            let evidence = entry_evidence(&row);
                            (row, evidence)
                        }
                    };
                    let reason = match &evidence {
                        VerdictEvidence::Unverified(reason) => Some(reason.to_string()),
                        _ => None,
                    };
                    out.push(LatestCheckVerdict {
                        entry,
                        state: evidence.state(),
                        reason,
                    });
                }
                Ok::<_, cairn_core_base::storage::DbError>(out)
            })
        })
        .await
        .map_err(|error| format!("Failed to judge the latest check results: {error}"))
    })
}

pub fn declared_observation_verdict(
    project_id: &str,
    observation: RecordedObservation<'_>,
) -> ObservationVerdict {
    let evidence = entry_evidence(
        &crate::execution::cache::CheckResultCacheEntry::standing_for_observation(
            project_id,
            observation,
        ),
    );
    ObservationVerdict {
        state: evidence.state(),
        words: evidence.words(),
        reason: evidence.reason(),
        recorded: None,
        report: Vec::new(),
    }
}

pub fn observation_verdict(
    db: Arc<LocalDb>,
    project_id: &str,
    observation: RecordedObservation<'_>,
) -> Result<ObservationVerdict, String> {
    let project_id = project_id.to_string();
    let observation = OwnedRecordedObservation::from(observation);
    crate::execution::cache::run_checkpoint_cache_db(async move {
        db.read(move |conn| {
            Box::pin(async move {
                observation_verdict_conn(conn, &project_id, observation.borrowed()).await
            })
        })
        .await
        .map_err(|error| format!("Failed to judge the observation's verdict: {error}"))
    })
}

struct OwnedRecordedObservation {
    observation_id: String,
    check_name: String,
    tree_hash: String,
    input_hash: String,
    exit_code: i32,
    failure_kind: Option<String>,
    verdict_result: Option<ParsedCheckResult>,
    verdict_platform: Option<String>,
    workspace: bool,
}

impl From<RecordedObservation<'_>> for OwnedRecordedObservation {
    fn from(observation: RecordedObservation<'_>) -> Self {
        Self {
            observation_id: observation.observation_id.to_string(),
            check_name: observation.check_name.to_string(),
            tree_hash: observation.tree_hash.to_string(),
            input_hash: observation.input_hash.to_string(),
            exit_code: observation.exit_code,
            failure_kind: observation.failure_kind.map(str::to_string),
            verdict_result: observation.verdict_result.cloned(),
            verdict_platform: observation.verdict_platform.map(str::to_string),
            workspace: observation.workspace,
        }
    }
}

impl OwnedRecordedObservation {
    fn borrowed(&self) -> RecordedObservation<'_> {
        RecordedObservation {
            observation_id: &self.observation_id,
            check_name: &self.check_name,
            tree_hash: &self.tree_hash,
            input_hash: &self.input_hash,
            exit_code: self.exit_code,
            failure_kind: self.failure_kind.as_deref(),
            verdict_result: self.verdict_result.as_ref(),
            verdict_platform: self.verdict_platform.as_deref(),
            workspace: self.workspace,
        }
    }
}

pub fn check_state_from_facts(passed: bool, parsed: Option<&VerdictFacts<'_>>) -> NodeCheckState {
    match verdict_evidence_from_facts(passed, parsed) {
        VerdictEvidence::Failed => NodeCheckState::Failed,
        VerdictEvidence::Verified => NodeCheckState::Passed,
        VerdictEvidence::Unverified(_) => NodeCheckState::Unverified,
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum LaneExistence {
    Complete,
    Absent,
    Pending { running: bool },
    Died { kind: String },
    Breaker { after: i64 },
    Empty,
    Incomplete(UnverifiedReason),
    Unverified(UnverifiedReason),
    NoSelectableWork,
}

impl LaneExistence {
    pub(crate) fn label(&self) -> &'static str {
        match self {
            Self::Complete => "complete",
            Self::Absent => "absent",
            Self::Pending { running: false } => "pending",
            Self::Pending { running: true } => "running",
            Self::Died { .. } => "died",
            Self::Breaker { .. } => "breaker",
            Self::Empty => "empty",
            Self::Incomplete(_) => "incomplete",
            Self::Unverified(_) => "unverified",
            Self::NoSelectableWork => "not applicable",
        }
    }

    pub fn answers_the_lane(&self) -> bool {
        matches!(self, Self::Complete | Self::NoSelectableWork)
    }

    pub fn describe(&self) -> String {
        match self {
            Self::Died { kind } => format!("died: {}", kind.replace('_', " ")),
            Self::Breaker { after } => {
                format!("suppressed after {after} infrastructure failures")
            }
            Self::Empty => "the selection matched no tests".to_string(),
            Self::Incomplete(reason) => reason.to_string(),
            Self::Unverified(reason) => format!("unverified \u{2014} {reason}"),
            other => other.label().to_string(),
        }
    }
}

pub fn row_existence(
    passed: bool,
    failure_kind: Option<&str>,
    breaker_after: Option<i64>,
    facts: Option<&VerdictFacts<'_>>,
) -> LaneExistence {
    if let Some(after) = breaker_after {
        return LaneExistence::Breaker { after };
    }
    if let Some(kind) = failure_kind {
        return if CheckFailureKind::from_stored(kind) == Some(CheckFailureKind::Selection) {
            LaneExistence::Empty
        } else {
            LaneExistence::Died {
                kind: kind.to_string(),
            }
        };
    }
    if passed && facts.is_some_and(|facts| !facts.is_test_runner() && facts.selection == "empty") {
        return LaneExistence::NoSelectableWork;
    }
    match verdict_evidence_from_facts(passed, facts) {
        VerdictEvidence::Failed
        | VerdictEvidence::Verified
        | VerdictEvidence::Unverified(UnverifiedReason::NoStructuredResult) => {
            LaneExistence::Complete
        }
        VerdictEvidence::Unverified(
            UnverifiedReason::EmptySelection
            | UnverifiedReason::NoTestsRan
            | UnverifiedReason::AllSkipped(_),
        ) => LaneExistence::Empty,
        VerdictEvidence::Unverified(
            reason @ (UnverifiedReason::IncompleteEnumeration | UnverifiedReason::IncompleteLint),
        ) => LaneExistence::Incomplete(reason),
        VerdictEvidence::Unverified(reason @ UnverifiedReason::Declared(_)) => {
            LaneExistence::Unverified(reason)
        }
    }
}

pub(crate) fn entry_existence(row: &CheckResultCacheEntry) -> LaneExistence {
    let parsed = row
        .target_results_json
        .as_deref()
        .and_then(|json| serde_json::from_str::<ParsedCheckResult>(json).ok());
    row_existence(
        row.passed,
        row.failure_kind.as_deref(),
        (row.infra_failure_streak >= crate::execution::cache::OBSERVED_INFRA_FAILURE_BOUND)
            .then_some(row.infra_failure_streak),
        parsed
            .as_ref()
            .map(ParsedCheckResult::verdict_facts)
            .as_ref(),
    )
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct LaneRow {
    pub(crate) row: CheckResultCacheEntry,
    pub(crate) newer_attempt: Option<CheckResultCacheEntry>,
    pub(crate) held: Option<crate::execution::cache::SuppressedCheck>,
    pub(crate) earlier_build: Option<String>,
}

impl From<CheckResultCacheEntry> for LaneRow {
    fn from(row: CheckResultCacheEntry) -> Self {
        Self {
            row,
            newer_attempt: None,
            held: None,
            earlier_build: None,
        }
    }
}

pub(crate) fn select_lane_row(
    rows: impl IntoIterator<Item = CheckResultCacheEntry>,
) -> Option<LaneRow> {
    let mut best: Option<(bool, CheckResultCacheEntry)> = None;
    let mut newest_attempt: Option<CheckResultCacheEntry> = None;
    let mut configuration_warning: Option<CheckResultCacheEntry> = None;
    for row in rows {
        if row_kind_is(&row, CheckFailureKind::UnknownExecutorName) {
            if configuration_warning
                .as_ref()
                .is_none_or(|warning| warning.ran_at < row.ran_at)
            {
                configuration_warning = Some(row);
            }
            continue;
        }
        let answers = entry_existence(&row).answers_the_lane();
        if !answers
            && newest_attempt
                .as_ref()
                .is_none_or(|attempt| attempt.ran_at < row.ran_at)
        {
            newest_attempt = Some(row.clone());
        }
        let outranks = best.as_ref().is_none_or(|(best_answers, best_row)| {
            (answers, row.ran_at) > (*best_answers, best_row.ran_at)
        });
        if outranks {
            best = Some((answers, row));
        }
    }
    if let Some(warning) = configuration_warning.filter(|warning| {
        best.as_ref()
            .is_none_or(|(_, row)| warning.ran_at >= row.ran_at)
    }) {
        return Some(warning.into());
    }
    let (answers, row) = best?;
    let newer_attempt = newest_attempt.filter(|attempt| answers && attempt.ran_at > row.ran_at);
    Some(LaneRow {
        row,
        newer_attempt,
        held: None,
        earlier_build: None,
    })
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

pub(crate) fn newer_attempt_note(lane: &LaneRow) -> Option<String> {
    let attempt = lane.newer_attempt.as_ref()?;
    let answer = match entry_existence(&lane.row) {
        LaneExistence::NoSelectableWork => "not applicable".to_string(),
        _ => entry_evidence(&lane.row).words(),
    };
    let at = crate::clock::stamp_millis(lane.row.ran_at)
        .map(|stamp| format!(" at {stamp}"))
        .unwrap_or_default();
    Some(format!(
        "latest attempt: no verdict ({}); last verdict: {answer}{at}",
        entry_existence(attempt).describe()
    ))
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

pub fn submitted_gate_refusals(lanes: &[NodeCheckStatus], head: &str) -> Vec<String> {
    let head = &head[..head.len().min(12)];
    lanes
        .iter()
        .filter(|lane| is_gate_policy(&lane.policy))
        .filter_map(|lane| {
            let name = &lane.name;
            match gate_lane(lane) {
                GateLane::Clear => None,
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

    async fn contract_at_commit(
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

    #[cfg(test)]
    fn remembered_ranges(&self) -> Vec<Arc<RangeKeys>> {
        self.ranges.0.lock().unwrap().values().cloned().collect()
    }

    fn bind_project(&self, job_id: &str, project_id: &str) {
        if let Ok(mut projects) = self.projects.lock() {
            projects.insert(job_id.to_string(), project_id.to_string());
        }
    }

    pub(crate) fn invalidate_project_results(&self, project_id: &str) {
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

    pub(crate) fn invalidate(&self, job_id: &str, reason: &'static str) {
        self.cache.invalidate(job_id, reason);
    }

    async fn get_or_compute<F, Fut>(&self, job_id: &str, compute: F) -> Option<Vec<NodeCheckStatus>>
    where
        F: Fn() -> Fut,
        Fut: Future<Output = Option<Vec<NodeCheckStatus>>>,
    {
        self.cache.get_or_compute(job_id, compute).await
    }

    async fn get_or_compute_live<F, Fut>(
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

#[cfg(test)]
impl WaveCadence {
    pub(crate) fn reviewing_for_test() -> Self {
        Self {
            review: true,
            write: false,
        }
    }

    pub(crate) fn writing_for_test() -> Self {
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
    pub(crate) job_id: String,
    pub(crate) request_id: Option<String>,
    #[serde(skip)]
    pub(crate) pin_bump_suite: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub observation_id: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(crate) citation: Option<String>,
    pub name: String,
    pub state: NodeCheckState,
    pub policy: String,
    pub(crate) when: String,
    pub(crate) cached: Option<bool>,
    pub(crate) duration_ms: Option<i64>,
    pub ran_at: Option<i64>,
    pub passed: Option<usize>,
    pub failed: Option<usize>,
    pub skipped: Option<usize>,
    pub(crate) deferred: Option<usize>,
    pub parser: Option<String>,
    pub complete: Option<bool>,
    pub selection: Option<String>,
    pub(crate) suite_failures: Option<usize>,
    pub failure_names: Vec<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(crate) plan_audit_note: Option<String>,
    pub output_tail: Option<String>,
    pub failure_kind: Option<String>,
    pub(crate) suppressed_after: Option<i64>,
    pub(crate) executor: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub verified_on: Option<VerifiedHead>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(crate) notice: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub declared_unverified: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(crate) progress: Option<LaneProgress>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(crate) base_attribution: Option<BaseAttribution>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(crate) evidence: Option<EvidenceReconciliation>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(crate) lint_findings: Option<crate::execution::lint_baseline::UnattributedLintFindings>,
}

pub(crate) fn row_evidence(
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

#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize)]
#[serde(rename_all = "camelCase", tag = "phase")]
pub(crate) enum LaneProgress {
    #[serde(rename_all = "camelCase")]
    Running { since_unix_ms: Option<u64> },
    #[serde(rename_all = "camelCase")]
    Finished {
        since_unix_ms: Option<u64>,
        annotation: Option<String>,
    },
    #[serde(rename_all = "camelCase")]
    Queued { behind: Option<String> },
    #[serde(rename_all = "camelCase")]
    Shared { request_id: Option<String> },
    #[serde(rename_all = "camelCase")]
    Dispatching {
        dispatch_phase: String,
        label: Option<String>,
        diagnostic: Option<String>,
        since_unix_ms: Option<u64>,
    },
}

impl LaneProgress {
    fn is_started(&self) -> bool {
        match self {
            Self::Queued { .. } => false,
            Self::Dispatching { dispatch_phase, .. } => dispatch_phase == "running",
            _ => true,
        }
    }

    pub(crate) fn describe(&self, now_unix_ms: u64) -> String {
        match self {
            Self::Running {
                since_unix_ms: Some(since),
            } => format!(
                "running for {}",
                human_duration(now_unix_ms.saturating_sub(*since))
            ),
            Self::Running {
                since_unix_ms: None,
            } => "running".to_string(),
            Self::Finished {
                annotation: Some(annotation),
                ..
            } => annotation.clone(),
            Self::Finished { .. } => "finished; awaiting recording".to_string(),
            Self::Queued { behind: Some(name) } => format!("queued behind {name}"),
            Self::Queued { behind: None } => "queued".to_string(),
            Self::Shared {
                request_id: Some(id),
            } => format!("answered by a shared execution (request {id})"),
            Self::Shared { request_id: None } => "answered by a shared execution".to_string(),
            Self::Dispatching {
                dispatch_phase,
                label,
                diagnostic,
                ..
            } => {
                let label = label.as_deref().unwrap_or(dispatch_phase);
                match diagnostic {
                    Some(diagnostic) => format!("{label}: {diagnostic}"),
                    None => label.to_string(),
                }
            }
        }
    }

    pub(crate) fn summary(&self, now_unix_ms: u64) -> String {
        let Self::Dispatching {
            dispatch_phase,
            label,
            diagnostic,
            since_unix_ms,
        } = self
        else {
            return self.describe(now_unix_ms);
        };
        let label = label.as_deref().unwrap_or(dispatch_phase);
        let head = match since_unix_ms {
            Some(since) => format!(
                "{label} for {}",
                human_duration(now_unix_ms.saturating_sub(*since))
            ),
            None => label.to_string(),
        };
        let reasons = placement_reason_clauses(diagnostic.as_deref().unwrap_or_default());
        if reasons.is_empty() {
            return clip_summary(&head, LANE_SUMMARY_CHARS);
        }
        let budget = LANE_SUMMARY_CHARS.saturating_sub(head.chars().count() + 2);
        let mut reason = String::new();
        for clause in &reasons {
            let joined = if reason.is_empty() {
                clause.to_string()
            } else {
                format!("{reason}; {clause}")
            };
            if joined.chars().count() > budget.saturating_sub(3) {
                reason = if reason.is_empty() {
                    clip_summary(clause, budget)
                } else {
                    format!("{reason}; \u{2026}")
                };
                break;
            }
            reason = joined;
        }
        clip_summary(&format!("{head}: {reason}"), LANE_SUMMARY_CHARS)
    }
}

pub(crate) fn placement_reason_clauses(account: &str) -> Vec<&str> {
    account
        .split("; ")
        .map(|clause| match clause.split_once("): ") {
            Some((account, rest)) if account.starts_with("placement of request ") => rest,
            _ => clause,
        })
        .map(str::trim)
        .filter(|clause| {
            !clause.is_empty()
                && !clause.starts_with("placement of request ")
                && !clause.starts_with("parked since ")
                && !clause.starts_with("superseded refusals: ")
                && !clause.starts_with("earlier declined by ")
        })
        .collect()
}

pub(crate) const LANE_SUMMARY_CHARS: usize = 300;

fn clip_summary(text: &str, limit: usize) -> String {
    if text.chars().count() <= limit {
        return text.to_string();
    }
    let kept: String = text.chars().take(limit.saturating_sub(1)).collect();
    format!("{}\u{2026}", kept.trim_end())
}

pub(crate) fn wave_lane_progress(
    board: &[CheckStatusEntry],
    name: &str,
    request_id: Option<&String>,
) -> Option<LaneProgress> {
    let entry = board.iter().find(|entry| entry.name == name)?;
    Some(match entry.state.as_str() {
        "running" => LaneProgress::Running {
            since_unix_ms: entry.since_unix_ms,
        },
        "finished" | "passed" | "failed" | "unverified" => LaneProgress::Finished {
            since_unix_ms: entry.since_unix_ms,
            annotation: (entry.state == "finished")
                .then(|| entry.annotation.clone())
                .flatten(),
        },
        "shared" => LaneProgress::Shared {
            request_id: request_id.cloned(),
        },
        _ => LaneProgress::Queued {
            behind: board
                .iter()
                .find(|other| other.state == "running")
                .map(|other| other.name.clone()),
        },
    })
}

pub(crate) fn grouped_lane_progress(
    board: &crate::execution::checks::CheckStatusBoard,
    name: &str,
    request_id: Option<&String>,
) -> Option<LaneProgress> {
    let progress = wave_lane_progress(&board.lane_snapshot(name), name, request_id)?;
    if matches!(
        progress,
        LaneProgress::Queued { behind: None } | LaneProgress::Running { .. }
    ) {
        let phase = board.lane_phase(name);
        if let Some(dispatch_phase) = phase.phase.filter(|dispatch_phase| {
            !matches!(progress, LaneProgress::Running { .. })
                || (dispatch_phase == "running" && phase.diagnostic.is_some())
        }) {
            return Some(LaneProgress::Dispatching {
                dispatch_phase,
                label: phase.label,
                diagnostic: phase.diagnostic,
                since_unix_ms: phase.since_unix_ms,
            });
        }
    }
    Some(progress)
}

use cairn_core_base::duration::human_duration;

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
    pub(crate) fn is_compile_held(&self) -> bool {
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
            evidence: Some(crate::execution::check_evidence::unsupported_evidence()),
            plan_audit_note: None,
        }
    })
}

fn with_unsupported_lanes(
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

async fn plan_verdict_rows(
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
    let base = cairn_core_base::diff::live_job_branch_range(
        db,
        job_id,
        &orch.jj_binary_path,
        &orch.config_dir,
    )
    .await
    .inspect_err(|error| log::debug!("node {job_id}: no live fork point ({error})"))
    .ok()
    .flatten()
    .map(|range| range.base)
    .filter(|base| base != head);
    let applicable = match base {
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
                .filter(|path| {
                    path.strip_prefix(&prefix)
                        .is_some_and(|name| name.ends_with(".rs") && !name.contains('/'))
                })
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
    let hashes_under = |semantics: &str| {
        let (Some(tree_hash), None) = (&head_tree, &runner_refusal) else {
            return HashMap::new();
        };
        let mut input_hashes = check_input_hashes_under_semantics(
            checks,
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

pub(crate) fn earlier_semantics_keys(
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

fn current_verdict_rows(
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

fn rows_by_name(rows: Vec<LaneRow>) -> HashMap<String, LaneRow> {
    rows.into_iter()
        .map(|lane| (lane.row.check_name.clone(), lane))
        .collect()
}

#[derive(Default)]
struct LaneVerdicts {
    rows: HashMap<String, LaneRow>,
    verified_on: HashMap<String, VerifiedHead>,
    attributions: HashMap<String, BaseAttribution>,
    handoff: Option<crate::execution::checks::handoff::HandoffLanes>,
    changed_paths: Option<Arc<BTreeSet<String>>>,
}

#[allow(clippy::too_many_arguments)]
async fn project_compile_holds(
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
fn assemble_statuses(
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
                evidence: None,
                plan_audit_note: None,
            }
        })
        .collect()
}

pub(crate) fn main_only_notice(name: &str) -> String {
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

fn unrecorded_output_tail(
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

fn attribute_reuse(mut rows: Vec<LaneRow>, head_tree_hash: &str) -> Vec<LaneRow> {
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
fn status_from_row(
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

pub(crate) fn format_status_annotation(status: &NodeCheckStatus) -> Option<String> {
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

pub(crate) fn observation_citation(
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
fn observation_citations_sql(n: usize) -> String {
    format!(
        "SELECT id, check_name, commit_sha, number FROM check_result_observations
          WHERE +project_id = ? AND number IS NOT NULL AND id IN ({})",
        cairn_db::sql::placeholders(n)
    )
}

pub(crate) async fn observation_citations(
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

fn row_kind_is(row: &CheckResultCacheEntry, kind: CheckFailureKind) -> bool {
    row.failure_kind.as_deref() == Some(kind.as_str())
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

pub(crate) async fn check_wake_body(orch: &Orchestrator, job_id: &str) -> Option<String> {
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
pub(crate) struct WaveCancellations {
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

pub(crate) fn format_check_wake_body(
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

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::sync::Arc;

    #[tokio::test]
    async fn citations_name_each_numbered_observation_of_the_project_only() {
        let db = cairn_core_base::storage::migrated_test_db("citations.db").await;
        const COLUMNS: &str =
            "INSERT INTO check_result_observations(id,project_id,commit_sha,tree_hash,
            check_name,input_hash,environment_fingerprint,exit_code,verdict,complete,reusable,
            parser_version,result_schema_version,ran_at,duration_ms,cadence,output_tail) VALUES";
        db.execute_script(format!(
            "INSERT INTO workspaces(id,name,created_at,updated_at) VALUES('w','W',1,1);
             INSERT INTO projects(id,workspace_id,name,key,repo_path,created_at,updated_at)
               VALUES('p','w','P','cairn','/unused',1,1),('q','w','Q','other','/unused',1,1);
             {COLUMNS} ('red','p','060f1aee6d1690b4a17493abe12558ad51027309','t','rust-tests','i','e',1,'failed',1,1,1,1,1,1,'review',''),
                     ('foreign','q','060f1aee6d1690b4a17493abe12558ad51027309','t','rust-tests','i','e',0,'passed',1,1,1,1,1,1,'review','');"
        ))
        .await
        .unwrap();
        for chunk in 0..4 {
            let rows = (0..500)
                .map(|i| {
                    format!(
                        "('o{}','p','sha','t','rust-tests','i','e',0,'passed',1,1,1,1,1,1,'review','')",
                        chunk * 500 + i
                    )
                })
                .collect::<Vec<_>>()
                .join(",");
            db.execute_script(format!("{COLUMNS} {rows};"))
                .await
                .unwrap();
        }
        db.execute_script(format!(
            "DROP TRIGGER check_result_observations_number;
             {COLUMNS} ('unnumbered','p','060f1aee6d1690b4a17493abe12558ad51027309','t','rust-tests','i','e',0,'passed',1,1,1,1,1,1,'review','');"
        ))
        .await
        .unwrap();
        let number: i64 = db
            .query_one(
                "SELECT number FROM check_result_observations WHERE id='red'",
                (),
                |row| row.i64(0),
            )
            .await
            .unwrap();
        let citations = observation_citations(
            &db,
            "p",
            "cairn",
            vec![
                "red".into(),
                "foreign".into(),
                "unnumbered".into(),
                "absent".into(),
            ],
        )
        .await;
        assert_eq!(
            citations,
            HashMap::from([(
                "red".to_string(),
                format!("[rust-tests@060f1aee6d16](cairn://p/cairn/check-observations/{number})")
            )])
        );
        let plan = db
            .query_all(
                format!("EXPLAIN QUERY PLAN {}", observation_citations_sql(3)),
                cairn_db::turso::params!["p", "red", "foreign", "unnumbered"],
                |row| row.text(3),
            )
            .await
            .unwrap()
            .join("\n");
        assert!(
            plan.contains("USING INDEX sqlite_autoindex_check_result_observations_1 (id=?)"),
            "{plan}"
        );
        assert!(
            !plan.contains("idx_check_result_observations_number"),
            "{plan}"
        );
    }

    #[test]
    fn a_new_review_wave_never_reads_a_retained_previous_wave_log() {
        let previous_wave_log = "previous head: test failed";
        for started in [false, true] {
            assert_eq!(
                unrecorded_output_tail(CheckWhen::Review, started, || {
                    panic!("must not read retained log: {previous_wave_log}")
                }),
                None
            );
        }
        assert_eq!(
            unrecorded_output_tail(CheckWhen::Write, false, || panic!("not started")),
            None
        );
        assert_eq!(
            unrecorded_output_tail(CheckWhen::Write, true, || Some(
                "current write output".into()
            )),
            Some("current write output".into())
        );
        let mut current = verdict_row("rust", false);
        current.output_tail = "current head: test failed".into();
        current.passed = false;
        let status = status_from_row(
            "job",
            None,
            None,
            CheckPolicy::Advisory,
            CheckWhen::Review,
            &current,
            None,
            None,
        );
        assert!(status
            .output_tail
            .unwrap()
            .contains("current head: test failed"));
    }

    #[test]
    fn a_check_this_build_cannot_run_is_an_unsupported_lane_with_its_notice() {
        let mut older = crate::models::CheckVocabulary::this_build();
        older.when.retain(|word| word != "landing");
        let declared: serde_yaml::Value =
            serde_yaml::from_str("command: cargo check\nwhen: landing\npolicy: gate\n").unwrap();
        let crate::models::DeclaredCheck::Unsupported(unsupported) =
            crate::models::read_declared_check(declared, &older).unwrap()
        else {
            panic!("`when: landing` is unsupported without the variant");
        };
        let set = BTreeMap::from([("landing-compile".to_string(), unsupported)]);

        let lanes = with_unsupported_lanes(Vec::new(), "job", &set);
        assert_eq!(lanes.len(), 1);
        let lane = &lanes[0];
        assert_eq!(lane.state, NodeCheckState::Unsupported);
        assert_eq!(lane.when, "landing");
        assert_eq!(lane.policy, "gate");
        let notice = format_status_annotation(lane).unwrap();
        let json = serde_json::to_value(lane).unwrap();
        assert_eq!(json["state"], "unsupported");
        assert_eq!(json["notice"], serde_json::Value::String(notice));
    }

    #[test]
    fn a_recorded_wave_plan_keeps_the_checks_this_build_cannot_run() {
        let mut older = crate::models::CheckVocabulary::this_build();
        older.when.retain(|word| word != "landing");
        let declared: serde_yaml::Value =
            serde_yaml::from_str("command: cargo check\nwhen: landing\npolicy: gate\n").unwrap();
        let crate::models::DeclaredCheck::Unsupported(unsupported) =
            crate::models::read_declared_check(declared, &older).unwrap()
        else {
            panic!("`when: landing` is unsupported without the variant");
        };
        let plan = WavePlan {
            changed_paths: None,
            base_lint: None,
            capture: None,
            governing_revision: None,
            head: "head".to_string(),
            base: "base".to_string(),
            tree_hash: "tree".to_string(),
            checks: Default::default(),
            applicable_names: Default::default(),
            whole_suite_hashes: Default::default(),
            input_hashes: Default::default(),
            expected_toolchain: "rustc=r;bun=1.4.4".to_string(),
            unsupported: BTreeMap::from([("landing-compile".to_string(), unsupported)]),
        };

        let recorded: WavePlan =
            serde_json::from_str(&serde_json::to_string(&plan).unwrap()).unwrap();
        assert_eq!(recorded, plan);

        let before_the_field: WavePlan = serde_json::from_str(
            r#"{"head":"h","base":"b","treeHash":"t","checks":{},"applicableNames":[],"inputHashes":{}}"#,
        )
        .unwrap();
        assert!(before_the_field.unsupported.is_empty());
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn concurrent_live_polls_for_one_job_compute_once() {
        let cache = Arc::new(NodeCheckStatusCache::default());
        let calls = Arc::new(AtomicUsize::new(0));
        let barrier = Arc::new(tokio::sync::Barrier::new(11));
        let mut readers = Vec::new();
        for _ in 0..11 {
            let cache = cache.clone();
            let calls = calls.clone();
            let barrier = barrier.clone();
            readers.push(cairn_common::task::spawn(async move {
                barrier.wait().await;
                cache
                    .get_or_compute_live("job", || {
                        let calls = calls.clone();
                        async move {
                            calls.fetch_add(1, Ordering::SeqCst);
                            tokio::time::sleep(Duration::from_millis(20)).await;
                            Some(Vec::new())
                        }
                    })
                    .await
            }));
        }
        for reader in readers {
            assert_eq!(reader.await.unwrap(), Some(Vec::new()));
        }
        assert_eq!(calls.load(Ordering::SeqCst), 1);

        cache.invalidate("job", "check-settlement");
        cache
            .get_or_compute("job", || {
                let calls = calls.clone();
                async move {
                    calls.fetch_add(1, Ordering::SeqCst);
                    Some(Vec::new())
                }
            })
            .await;
        assert_eq!(calls.load(Ordering::SeqCst), 2);
    }

    #[tokio::test]
    async fn settled_projection_coalesces_concurrent_misses_and_reuses_warm_value() {
        let cache = Arc::new(NodeCheckStatusCache::default());
        let calls = Arc::new(AtomicUsize::new(0));
        let mut readers = Vec::new();
        for _ in 0..16 {
            let cache = cache.clone();
            let calls = calls.clone();
            readers.push(cairn_common::task::spawn(async move {
                cache
                    .get_or_compute("job", || {
                        let calls = calls.clone();
                        async move {
                            calls.fetch_add(1, Ordering::SeqCst);
                            tokio::task::yield_now().await;
                            Some(Vec::new())
                        }
                    })
                    .await
            }));
        }
        for reader in readers {
            assert_eq!(reader.await.unwrap(), Some(Vec::new()));
        }
        assert_eq!(calls.load(Ordering::SeqCst), 1);

        assert_eq!(
            cache
                .get_or_compute("job", || async {
                    panic!("warm projection recomputed");
                })
                .await,
            Some(Vec::new())
        );
    }

    #[tokio::test]
    async fn invalidation_during_compute_retries_new_generation() {
        let cache = Arc::new(NodeCheckStatusCache::default());
        let calls = Arc::new(AtomicUsize::new(0));
        let entered = Arc::new(tokio::sync::Notify::new());
        let release = Arc::new(tokio::sync::Notify::new());
        let reader = {
            let cache = cache.clone();
            let calls = calls.clone();
            let entered = entered.clone();
            let release = release.clone();
            cairn_common::task::spawn(async move {
                cache
                    .get_or_compute("job", || {
                        let calls = calls.clone();
                        let entered = entered.clone();
                        let release = release.clone();
                        async move {
                            let call = calls.fetch_add(1, Ordering::SeqCst);
                            if call == 0 {
                                entered.notify_one();
                                release.notified().await;
                            }
                            Some(Vec::new())
                        }
                    })
                    .await
            })
        };
        entered.notified().await;
        cache.invalidate("job", "test-boundary");
        release.notify_one();
        assert_eq!(reader.await.unwrap(), Some(Vec::new()));
        assert_eq!(calls.load(Ordering::SeqCst), 2);
    }

    #[tokio::test]
    async fn project_result_invalidates_every_bound_job_but_not_other_projects() {
        let cache = NodeCheckStatusCache::default();
        let calls = AtomicUsize::new(0);
        for (job, project) in [("a", "project"), ("b", "project"), ("c", "other")] {
            cache.bind_project(job, project);
            cache
                .get_or_compute(job, || async {
                    calls.fetch_add(1, Ordering::SeqCst);
                    Some(Vec::new())
                })
                .await;
        }
        cache.invalidate_project_results("project");
        for job in ["a", "b", "c"] {
            cache
                .get_or_compute(job, || async {
                    calls.fetch_add(1, Ordering::SeqCst);
                    Some(Vec::new())
                })
                .await;
        }
        assert_eq!(calls.load(Ordering::SeqCst), 5);
    }

    #[test]
    fn a_lane_names_the_observation_its_verdict_row_projects() {
        let mut row = verdict_row("rust-tests", false);
        row.source_observation_id = Some("obs-1".to_string());
        let status = status_from_row(
            "job",
            None,
            None,
            CheckPolicy::Advisory,
            CheckWhen::Review,
            &row,
            None,
            None,
        );
        assert_eq!(status.observation_id.as_deref(), Some("obs-1"));
        assert_eq!(
            serde_json::to_value(&status).unwrap()["observationId"],
            "obs-1"
        );

        let infra = verdict_row("rust-tests", false);
        let status = status_from_row(
            "job",
            None,
            None,
            CheckPolicy::Advisory,
            CheckWhen::Review,
            &infra,
            None,
            None,
        );
        assert_eq!(status.observation_id, None);
        assert!(!format_status_annotation(&status)
            .unwrap_or_default()
            .contains("evicted"));

        for passed in [false, true] {
            let mut retained = rust_lint_row(passed, true, &[]);
            retained.source_observation_evicted = true;
            let status = status_from_row(
                "job",
                None,
                None,
                CheckPolicy::Advisory,
                CheckWhen::Review,
                &retained,
                None,
                None,
            );
            assert_eq!(status.observation_id, None);
            assert_eq!(
                status.state,
                if passed {
                    NodeCheckState::Passed
                } else {
                    NodeCheckState::Failed
                }
            );
            assert!(format_status_annotation(&status)
                .unwrap()
                .contains("source observation evicted by retention"));
        }
    }

    fn verdict_row(name: &str, passed: bool) -> CheckResultCacheEntry {
        CheckResultCacheEntry {
            source_observation_id: None,
            source_observation_evicted: false,
            project_id: "project-a".to_string(),
            tree_hash: "tree".to_string(),
            input_hash: format!("ih-{name}"),
            check_name: name.to_string(),
            exit_code: if passed { 0 } else { 1 },
            passed,
            output_tail: String::new(),
            duration_ms: 1_000,
            ran_at: 1,
            target_results_json: None,
            job_id: Some("job".to_string()),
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
            defined_by_commit_sha: Some("commit-a".to_string()),
            governing_revision: Some(ConfigRevision::InTreeCommit("commit-a".to_string())),
        }
    }

    fn parsed_json(passed: usize, failures: &[&str]) -> String {
        serde_json::to_string(&ParsedCheckResult {
            schema_version: 1,
            complete: true,
            selection: "full".to_string(),
            tests: vec![],
            undeclared_skips: 0,
            parser: "nextest".to_string(),
            passed,
            failed: failures.len(),
            skipped: 0,
            suite_failures: 0,
            phases: None,
            deferred: 0,
            report: None,
            failures: failures
                .iter()
                .map(|name| crate::execution::check_parsers::CheckFailure {
                    name: name.to_string(),
                    message: None,
                })
                .collect(),
            unverified: None,
            lint_findings: None,
            compile_diagnostics: Vec::new(),
            plan_audit: None,
            accounting: None,
            ingestion: None,
        })
        .unwrap()
    }

    fn wake(rows: impl IntoIterator<Item = CheckResultCacheEntry>) -> Option<String> {
        let lanes: Vec<LaneRow> = rows.into_iter().map(LaneRow::from).collect();
        format_check_wake_body(&lanes, &[], &[], &BTreeMap::new(), &HashMap::new(), None)
    }

    fn died_row(name: &str, kind: CheckFailureKind, ran_at: i64) -> CheckResultCacheEntry {
        CheckResultCacheEntry {
            source_observation_id: None,
            source_observation_evicted: false,
            exit_code: 143,
            failure_kind: Some(kind.as_str().to_string()),
            output_tail: "Cairn: check process was terminated by SIGTERM (exit 143)".to_string(),
            ran_at,
            ..verdict_row(name, false)
        }
    }

    #[test]
    fn a_verdict_outranks_a_newer_attempt_without_one_in_either_order() {
        let pass = CheckResultCacheEntry {
            source_observation_id: None,
            source_observation_evicted: false,
            ran_at: 100,
            ..verdict_row("frontend-tests", true)
        };
        let attempt = died_row("frontend-tests", CheckFailureKind::Infrastructure, 200);

        let lane = select_lane_row([attempt.clone(), pass.clone()]).unwrap();
        assert_eq!(lane.row, pass);
        assert_eq!(lane.newer_attempt, Some(attempt.clone()));

        let earlier_attempt = CheckResultCacheEntry {
            source_observation_id: None,
            source_observation_evicted: false,
            ran_at: 50,
            ..attempt.clone()
        };
        let lane = select_lane_row([pass.clone(), earlier_attempt]).unwrap();
        assert_eq!(lane.row, pass);
        assert_eq!(lane.newer_attempt, None, "an older attempt is not news");

        let red = CheckResultCacheEntry {
            source_observation_id: None,
            source_observation_evicted: false,
            ran_at: 100,
            ..verdict_row("frontend-tests", false)
        };
        let lane = select_lane_row([attempt.clone(), red.clone()]).unwrap();
        assert_eq!(lane.row, red, "a red is an answer too");

        let lane = select_lane_row([attempt.clone()]).unwrap();
        assert_eq!(
            lane.row, attempt,
            "with no answer, the attempt stands as itself"
        );
        assert_eq!(lane.newer_attempt, None);

        let newer_pass = CheckResultCacheEntry {
            source_observation_id: None,
            source_observation_evicted: false,
            ran_at: 300,
            ..verdict_row("frontend-tests", true)
        };
        let lane = select_lane_row([newer_pass.clone(), red]).unwrap();
        assert_eq!(lane.row, newer_pass, "between answers, the newer wins");
    }

    #[test]
    fn ties_go_to_the_first_arrival_and_only_a_strictly_newer_attempt_is_kept() {
        let at = |row: CheckResultCacheEntry, ran_at: i64| CheckResultCacheEntry {
            source_observation_id: None,
            source_observation_evicted: false,
            ran_at,
            ..row
        };
        let red = at(verdict_row("lane", false), 100);
        let pass = at(verdict_row("lane", true), 100);
        assert_eq!(
            select_lane_row([red.clone(), pass.clone()]).unwrap().row,
            red
        );
        assert_eq!(
            select_lane_row([pass.clone(), red.clone()]).unwrap().row,
            pass
        );

        let killed = died_row("lane", CheckFailureKind::Killed, 300);
        let older = died_row("lane", CheckFailureKind::Infrastructure, 250);
        let lane = select_lane_row([killed.clone(), older, pass.clone()]).unwrap();
        assert_eq!(lane.row, pass);
        assert_eq!(
            lane.newer_attempt,
            Some(killed.clone()),
            "the latest attempt is the one reported"
        );

        let tied = died_row("lane", CheckFailureKind::Infrastructure, 300);
        let lane = select_lane_row([killed.clone(), tied.clone(), pass.clone()]).unwrap();
        assert_eq!(
            lane.newer_attempt,
            Some(killed.clone()),
            "the first to arrive among equally new attempts"
        );
        assert_eq!(select_lane_row([killed.clone(), tied]).unwrap().row, killed);

        let simultaneous = died_row("lane", CheckFailureKind::Killed, 100);
        let lane = select_lane_row([simultaneous, pass.clone()]).unwrap();
        assert_eq!(lane.row, pass);
        assert_eq!(
            lane.newer_attempt, None,
            "an attempt at the answer's own instant did not come after it"
        );
    }

    #[test]
    fn a_lane_that_named_no_failure_carries_its_output_tail() {
        let mut failing = verdict_row("typecheck", false);
        failing.output_tail =
            "src/a.ts(3,1): error TS2322: Type 'string' is not assignable.".to_string();

        let body = wake([failing]).unwrap();

        assert!(
            body.contains("    src/a.ts(3,1): error TS2322"),
            "the tail is indented under its lane: {body}"
        );
    }

    #[test]
    fn a_clean_run_says_so_in_one_line() {
        wake([verdict_row("lint", true), verdict_row("api", true)]).unwrap();

        assert!(
            wake([]).is_none(),
            "no recorded verdict leaves the caller its reference-only line"
        );
    }

    #[test]
    fn verdict_evidence_classifies_each_shape_of_exit() {
        let nextest = |passed: usize, skipped: usize, complete: bool, selection: &str| {
            let mut parsed: ParsedCheckResult =
                serde_json::from_str(&parsed_json(passed, &[])).unwrap();
            parsed.parser = "nextest".into();
            parsed.skipped = skipped;
            parsed.complete = complete;
            parsed.selection = selection.into();
            parsed
        };
        assert_eq!(
            verdict_evidence(true, Some(&nextest(3, 0, true, "full"))),
            VerdictEvidence::Verified
        );
        assert_eq!(
            verdict_evidence(true, Some(&nextest(0, 0, true, "full"))),
            VerdictEvidence::Unverified(UnverifiedReason::NoTestsRan)
        );
    }

    #[test]
    fn successful_test_runs_without_executed_tests_are_unverified() {
        for (selection, skipped, expected) in
            [("empty", 0, "no tests matched"), ("full", 8, "8 skipped")]
        {
            let mut row = verdict_row("rust-tests", true);
            let mut parsed: ParsedCheckResult = serde_json::from_str(&parsed_json(0, &[])).unwrap();
            parsed.selection = selection.to_string();
            parsed.skipped = skipped;
            row.target_results_json = Some(serde_json::to_string(&parsed).unwrap());

            let status = status_from_row(
                "job",
                None,
                None,
                CheckPolicy::Advisory,
                CheckWhen::Review,
                &row,
                None,
                None,
            );
            assert_eq!(status.state, NodeCheckState::Unverified);
            assert!(
                format_status_annotation(&status)
                    .unwrap()
                    .contains(expected),
                "{status:?}"
            );
        }
    }

    #[test]
    fn a_declared_unverified_green_is_its_own_non_verdict_and_a_red_stays_red() {
        let declared = "runtime bun 1.3.13 ≠ pinned 1.4.4";
        let reason = || UnverifiedReason::Declared(declared.to_string());
        let parsed: ParsedCheckResult = serde_json::from_str(&format!(
            r#"{{"parser":"bun-test","passed":0,"failed":0,"skipped":0,"failures":[],"unverified":"{declared}"}}"#
        ))
        .unwrap();

        let mut row = verdict_row("api", true);
        row.target_results_json = Some(serde_json::to_string(&parsed).unwrap());
        let status = status_from_row(
            "job",
            None,
            None,
            CheckPolicy::Advisory,
            CheckWhen::Write,
            &row,
            None,
            None,
        );
        assert_eq!(status.state, NodeCheckState::Unverified);
        assert_eq!(status.declared_unverified.as_deref(), Some(declared));
        assert_eq!(
            lane_existence(&status, WaveCadence::default()),
            Some(LaneExistence::Unverified(reason())),
            "the lane projection keeps the declaration"
        );
    }

    #[test]
    fn a_lane_row_carries_the_shared_evidence_classification() {
        let mut row = verdict_row("rust-tests", true);
        let parsed: ParsedCheckResult = serde_json::from_str(&parsed_json(0, &[])).unwrap();
        row.target_results_json = Some(serde_json::to_string(&parsed).unwrap());
        let evidence = row_evidence(&row, Some(&parsed), Some(true));
        assert!(evidence.fresh);
        row.cached = Some(true);
        let reused = row_evidence(&row, Some(&parsed), Some(true));
        assert!(!reused.fresh);
        assert_eq!(reused.class, evidence.class);
        let value = serde_json::to_value(&reused).unwrap();
        assert_eq!(value["fresh"], serde_json::json!(false));
        assert!(value["class"].is_string());
    }

    #[test]
    fn exit_code_only_status_distinguishes_non_test_commands_from_test_runners() {
        use crate::execution::check_evidence::EvidenceClass;

        for (command, passed, state, class, annotation) in [
            (
                "bun run fmt && cargo clippy --workspace --all-targets",
                true,
                NodeCheckState::Passed,
                EvidenceClass::NoEnumerationExpected,
                Some("1.0s"),
            ),
            (
                "cargo test -p cairn-core --lib",
                true,
                NodeCheckState::Unverified,
                EvidenceClass::NoResultAuthority,
                Some("unverified — no structured coverage result"),
            ),
            (
                "bun run fmt && cargo clippy --workspace --all-targets",
                false,
                NodeCheckState::Failed,
                EvidenceClass::NoEnumerationExpected,
                None,
            ),
        ] {
            let row = verdict_row("lane", passed);
            let status = status_from_row(
                "job",
                None,
                Some(command),
                CheckPolicy::Advisory,
                CheckWhen::Review,
                &row,
                None,
                None,
            );
            assert_eq!(status.state, state, "{command}");
            assert_eq!(status.evidence.as_ref().unwrap().class, class, "{command}");
            assert_eq!(status.duration_ms, Some(1_000));
            assert_eq!(format_status_annotation(&status).as_deref(), annotation);
            assert_eq!(
                status.passed, None,
                "exit status must not invent test counts"
            );
        }
    }

    #[test]
    fn non_test_command_expectation_preserves_structured_warnings_and_unattempted_status() {
        let mut declared = verdict_row("lint", true);
        declared.target_results_json = Some(
            r#"{"parser":"tsc","passed":0,"failed":0,"skipped":0,"failures":[],"unverified":"unfit environment"}"#
                .to_string(),
        );
        let mut incomplete_test = verdict_row("tests", true);
        let mut parsed: ParsedCheckResult = serde_json::from_str(&parsed_json(3, &[])).unwrap();
        parsed.complete = false;
        incomplete_test.target_results_json = Some(serde_json::to_string(&parsed).unwrap());
        let mut unattempted = verdict_row("lint", false);
        unattempted.failure_kind = Some(CheckFailureKind::NotPlaceable.as_str().to_string());
        for row in [
            rust_lint_row(true, false, &[]),
            declared,
            incomplete_test,
            unattempted,
        ] {
            let status = status_from_row(
                "job",
                None,
                Some("cargo clippy"),
                CheckPolicy::Advisory,
                CheckWhen::Review,
                &row,
                None,
                None,
            );
            assert_eq!(status.state, NodeCheckState::Unverified, "{status:?}");
            if row.failure_kind.is_some() {
                assert_eq!(status.duration_ms, None);
            }
        }
    }

    #[test]
    fn a_success_without_a_canonical_result_is_unverified_but_tsc_is_verified() {
        let row = verdict_row("lint", true);
        let status = status_from_row(
            "job",
            None,
            None,
            CheckPolicy::Advisory,
            CheckWhen::Review,
            &row,
            None,
            None,
        );
        assert_eq!(status.state, NodeCheckState::Unverified);

        let mut tsc = verdict_row("typecheck", true);
        let parsed = ParsedCheckResult {
            schema_version: 1,
            complete: true,
            selection: "full".into(),
            tests: vec![],
            undeclared_skips: 0,
            parser: "tsc".into(),
            passed: 0,
            failed: 0,
            suite_failures: 0,
            phases: None,
            deferred: 0,
            report: None,
            skipped: 0,
            failures: vec![],
            unverified: None,
            lint_findings: None,
            compile_diagnostics: Vec::new(),
            plan_audit: None,
            accounting: None,
            ingestion: None,
        };
        tsc.target_results_json = Some(serde_json::to_string(&parsed).unwrap());
        let status = status_from_row(
            "job",
            None,
            None,
            CheckPolicy::Advisory,
            CheckWhen::Review,
            &tsc,
            None,
            None,
        );
        assert_eq!(status.state, NodeCheckState::Passed);
    }

    fn rust_lint_row(passed: bool, complete: bool, failures: &[&str]) -> CheckResultCacheEntry {
        let mut row = verdict_row("rust-lint", passed);
        row.target_results_json = Some(
            serde_json::to_string(&ParsedCheckResult {
                schema_version: 1,
                complete,
                selection: "unknown".to_string(),
                tests: vec![],
                undeclared_skips: 0,
                parser: crate::execution::check_parsers::RUST_LINT_PARSER.to_string(),
                passed: 0,
                failed: failures.len(),
                skipped: 0,
                suite_failures: 0,
                phases: None,
                deferred: 0,
                report: Some("✓ clippy: no findings in files your diff changed".to_string()),
                failures: failures
                    .iter()
                    .map(|name| crate::execution::check_parsers::CheckFailure {
                        name: name.to_string(),
                        message: None,
                    })
                    .collect(),
                unverified: None,
                lint_findings: None,
                compile_diagnostics: Vec::new(),
                plan_audit: None,
                accounting: None,
                ingestion: None,
            })
            .unwrap(),
        );
        row
    }

    fn annotate(row: &CheckResultCacheEntry) -> (NodeCheckState, String) {
        let status = status_from_row(
            "job",
            None,
            None,
            CheckPolicy::Advisory,
            CheckWhen::Review,
            row,
            None,
            None,
        );
        let annotation = format_status_annotation(&status).unwrap_or_default();
        (status.state, annotation)
    }

    #[test]
    fn unknown_executor_name_is_a_warning_and_does_not_borrow_an_older_green() {
        let mut green = verdict_row("lint", true);
        green.ran_at = 1;
        let cause =
            "Configuration error: Unknown executor.name 'old-name'. Enrolled names: new-name.";
        let mut warning = died_row("lint", CheckFailureKind::UnknownExecutorName, 2);
        warning.output_tail = cause.into();
        let lane = select_lane_row([green.clone(), warning.clone()]).unwrap();
        assert_eq!(lane.row, warning);
        assert_eq!(
            annotate(&warning),
            (NodeCheckState::Unverified, cause.to_string())
        );
        let rollup = wake([warning.clone()]).unwrap();
        assert!(rollup.contains(cause), "{rollup}");
        assert!(rollup.contains("no lane holds a verdict"), "{rollup}");
        assert!(!rollup.contains("not placeable"), "{rollup}");
        green.ran_at = 3;
        assert_eq!(
            select_lane_row([green.clone(), warning]).unwrap().row,
            green
        );
    }

    #[test]
    fn a_complete_rust_lint_pass_reads_as_a_pass() {
        let (state, annotation) = annotate(&rust_lint_row(true, true, &[]));
        assert_eq!(state, NodeCheckState::Passed);
        assert_eq!(annotation, "1.0s");
    }

    #[test]
    fn a_passing_typecheck_stays_verified_and_reads_as_its_duration() {
        let mut row = verdict_row("typecheck", true);
        row.target_results_json = Some(
            r#"{"parser":"tsc","complete":false,"passed":0,"failed":0,"skipped":0,"failures":[]}"#
                .to_string(),
        );
        let (state, annotation) = annotate(&row);
        assert_eq!(state, NodeCheckState::Passed);
        assert_eq!(annotation, "1.0s");
    }

    const LINT_REPORT: &str = "❌ clippy: 1 finding(s) in files your diff changed (lint every file you touch)\n  b.rs:2  clippy::needless_clone  redundant clone\n  ℹ 15 finding(s) in files your diff did not change (not gating)\n❌ rustfmt: formatting drift in 1 file(s) — run `bun run fmt` to fix.\n  a.rs:1";

    fn rust_lint_red_with_report(lead: &str) -> CheckResultCacheEntry {
        let mut row = rust_lint_row(
            false,
            true,
            &["b.rs:2 clippy::needless_clone", "a.rs:1 rustfmt"],
        );
        let mut parsed: ParsedCheckResult =
            serde_json::from_str(row.target_results_json.as_deref().unwrap()).unwrap();
        parsed.report = Some(LINT_REPORT.to_string());
        row.target_results_json = Some(serde_json::to_string(&parsed).unwrap());
        row.output_tail = format!(
            "{lead}{LINT_REPORT}\n\nFinal output:\n    Checking crate-7 v0.1.0\nerror: script \"check:rust\" exited with code 1"
        );
        row
    }

    #[test]
    fn a_rust_lint_red_renders_its_report_on_checks_and_the_wake() {
        let row = rust_lint_red_with_report("");
        let status = status_from_row(
            "job",
            None,
            None,
            CheckPolicy::Advisory,
            CheckWhen::Review,
            &row,
            None,
            None,
        );
        assert_eq!(status.output_tail.as_deref(), Some(LINT_REPORT));
    }

    #[test]
    fn a_classified_rust_lint_red_keeps_its_evidence_ahead_of_the_report() {
        let lead = "sccache corruption\nEvidence:\nmemory map must have a non-zero length\n\n";
        let row = rust_lint_red_with_report(lead);
        let status = status_from_row(
            "job",
            None,
            None,
            CheckPolicy::Advisory,
            CheckWhen::Review,
            &row,
            None,
            None,
        );
        let excerpt = status.output_tail.unwrap();
        assert!(
            excerpt.starts_with("sccache corruption\nEvidence:"),
            "{excerpt}"
        );
        assert!(excerpt.ends_with("  a.rs:1"), "{excerpt}");
        assert!(!excerpt.contains("Final output:"), "{excerpt}");
    }

    #[test]
    fn a_verdict_from_another_tree_renders_cached_and_one_from_this_tree_does_not() {
        let mut foreign_green = verdict_row("rust-lint", true);
        foreign_green.tree_hash = "tree-source".to_string();
        let mut foreign_red = verdict_row("lint", false);
        foreign_red.tree_hash = "tree-source".to_string();
        let mut own = verdict_row("rust-tests", true);
        own.tree_hash = "tree-head".to_string();

        let rows: Vec<CheckResultCacheEntry> = attribute_reuse(
            vec![foreign_green.into(), foreign_red.into(), own.into()],
            "tree-head",
        )
        .into_iter()
        .map(|lane| lane.row)
        .collect();
        assert_eq!(rows[1].cached, Some(true));
        assert_eq!(
            rows[2].cached,
            Some(false),
            "this head's own run stays fresh"
        );
    }

    #[test]
    fn a_row_becomes_suppressed_only_at_the_bound() {
        let mut row = CheckResultCacheEntry {
            source_observation_id: None,
            source_observation_evicted: false,
            project_id: "project-a".to_string(),
            tree_hash: "tree".to_string(),
            input_hash: "ih".to_string(),
            check_name: "rust".to_string(),
            exit_code: 1,
            passed: false,
            output_tail: "sccache died".to_string(),
            duration_ms: 1,
            ran_at: 1,
            target_results_json: None,
            job_id: None,
            cached: None,
            failure_kind: Some("infrastructure".to_string()),
            infra_failure_streak: crate::execution::cache::OBSERVED_INFRA_FAILURE_BOUND - 1,
            executor_id: None,
            executor_device_id: None,
            executor_connection_generation: None,
            executor_cell_id: None,
            executor_lease_epoch: None,
            executor_started_at_unix_ms: None,
            executor_finished_at_unix_ms: None,
            toolchain_fingerprint: None,
            defined_by_commit_sha: Some("commit-a".to_string()),
            governing_revision: Some(ConfigRevision::InTreeCommit("commit-a".to_string())),
        };
        assert_eq!(
            status_from_row(
                "job",
                None,
                None,
                CheckPolicy::Advisory,
                CheckWhen::Review,
                &row,
                None,
                None
            )
            .suppressed_after,
            None
        );

        row.infra_failure_streak = crate::execution::cache::OBSERVED_INFRA_FAILURE_BOUND;
        assert_eq!(
            status_from_row(
                "job",
                None,
                None,
                CheckPolicy::Advisory,
                CheckWhen::Review,
                &row,
                None,
                None
            )
            .suppressed_after,
            Some(crate::execution::cache::OBSERVED_INFRA_FAILURE_BOUND)
        );
    }

    fn lane(name: &str, state: NodeCheckState) -> NodeCheckStatus {
        test_status(name, "advisory", "review", state)
    }

    fn with_tests(mut lane: NodeCheckStatus, selection: &str, passed: usize) -> NodeCheckStatus {
        lane.parser = Some("nextest".into());
        lane.selection = Some(selection.into());
        lane.complete = Some(true);
        lane.passed = Some(passed);
        lane.failed = Some(0);
        lane.skipped = Some(0);
        lane
    }

    fn rust_lint(selection: &str, complete: bool) -> NodeCheckStatus {
        let mut lane = lane("rust-lint", NodeCheckState::Unverified);
        lane.parser = Some("rust-lint".into());
        lane.selection = Some(selection.into());
        lane.complete = Some(complete);
        lane.passed = Some(0);
        lane.failed = Some(0);
        lane.skipped = Some(0);
        lane
    }

    #[test]
    fn every_lane_state_maps_to_its_existence() {
        let idle = WaveCadence::default();
        let reviewing = WaveCadence::reviewing_for_test();
        let died = |kind: &str, after: Option<i64>| {
            let mut lane = lane("rust-tests", NodeCheckState::Failed);
            lane.failure_kind = Some(kind.into());
            lane.suppressed_after = after;
            lane
        };
        let incomplete = {
            let mut lane = with_tests(lane("rust-tests", NodeCheckState::Unverified), "full", 4);
            lane.complete = Some(false);
            lane
        };
        let cases: Vec<(NodeCheckStatus, WaveCadence, Option<LaneExistence>)> = vec![
            (
                with_tests(lane("rust-tests", NodeCheckState::Passed), "full", 3),
                idle,
                Some(LaneExistence::Complete),
            ),
            (
                lane("rust-tests", NodeCheckState::Failed),
                idle,
                Some(LaneExistence::Complete),
            ),
            (
                lane("migrations", NodeCheckState::Unverified),
                idle,
                Some(LaneExistence::Complete),
            ),
            (
                lane("rust-tests", NodeCheckState::Pending),
                idle,
                Some(LaneExistence::Absent),
            ),
            (
                lane("rust-tests", NodeCheckState::Pending),
                reviewing,
                Some(LaneExistence::Pending { running: false }),
            ),
            (
                lane("rust-tests", NodeCheckState::Running),
                reviewing,
                Some(LaneExistence::Pending { running: true }),
            ),
            (
                died("infrastructure", None),
                idle,
                Some(LaneExistence::Died {
                    kind: "infrastructure".into(),
                }),
            ),
            (
                died("infrastructure", Some(3)),
                idle,
                Some(LaneExistence::Breaker { after: 3 }),
            ),
            (
                with_tests(lane("rust-tests", NodeCheckState::Unverified), "empty", 0),
                idle,
                Some(LaneExistence::Empty),
            ),
            (
                incomplete,
                idle,
                Some(LaneExistence::Incomplete(
                    UnverifiedReason::IncompleteEnumeration,
                )),
            ),
            (
                rust_lint("empty", false),
                idle,
                Some(LaneExistence::NoSelectableWork),
            ),
            (
                rust_lint("unknown", false),
                idle,
                Some(LaneExistence::Incomplete(UnverifiedReason::IncompleteLint)),
            ),
            (
                lane("rust-tests", NodeCheckState::NotApplicable),
                idle,
                None,
            ),
            (lane("next-check", NodeCheckState::Unsupported), idle, None),
        ];
        for (status, cadence, expected) in cases {
            let shown = format!("{status:?}");
            assert_eq!(lane_existence(&status, cadence), expected, "{shown}");
        }
    }

    #[test]
    fn only_a_wave_of_the_lanes_own_cadence_makes_it_pending() {
        assert_eq!(
            lane_existence(
                &lane("rust-tests", NodeCheckState::Pending),
                WaveCadence::writing_for_test()
            ),
            Some(LaneExistence::Absent)
        );
    }
}

#[cfg(any(test, feature = "test-utils"))]
pub mod projection_testing;

#[cfg(test)]
pub(crate) mod complete_input_projection_tests {
    use super::projection_testing::{Fixture, TOOLS};
    use super::*;
    use crate::execution::checks_settlement::{classify, owes_a_review_wave, ChecksSnapshot};
    use crate::execution::gates::vocabulary::{
        check_verdict_evidence, CheckVerdictCoordinate, CheckVerdictScope, GateOutcome,
    };
    use crate::execution::inputs::fixtures::TreeFixture;
    use crate::messages::delivery::HeadTurn;

    const ADDED: &str = "src-tauri/turso_migrations/0292_branch.sql";

    impl Fixture {
        fn keys(
            &self,
            tree: &TreeFixture,
            head: &str,
            basis: ChangeBasis<'_>,
        ) -> OwnedHeadVerdictKeys {
            OwnedHeadVerdictKeys {
                base_lint: None,
                tree_hash: format!("tree-{head}"),
                input_hashes: self.hashes_under(
                    tree,
                    head,
                    basis,
                    cairn_checkenv::check_semantics_identity(),
                ),
                job_id: "job-a".into(),
                commit_sha: head.into(),
                base_commit: None,
                earlier_builds: Vec::new(),
                governing_revision: ConfigRevision::InTreeCommit(head.into()),
                expected_toolchain: self.tools.clone(),
            }
        }

        fn hashes_under(
            &self,
            tree: &TreeFixture,
            head: &str,
            basis: ChangeBasis<'_>,
            build: &str,
        ) -> HashMap<String, String> {
            let entries = tree.entries();
            let snapshot = TreeSnapshot::new(Some(&entries), tree);
            let inputs = ResolvedInputs::resolve(&self.checks, &HashMap::new(), &snapshot);
            check_input_hashes_under_semantics(
                &self.checks,
                &inputs,
                Some(&entries),
                &format!("tree-{head}"),
                basis,
                build,
            )
        }

        fn key_under(
            &self,
            tree: &TreeFixture,
            head: &str,
            basis: ChangeBasis<'_>,
            build: &str,
            platform: &str,
            toolchain: &str,
        ) -> String {
            let entries = tree.entries();
            let snapshot = TreeSnapshot::new(Some(&entries), tree);
            let inputs = ResolvedInputs::resolve(&self.checks, &HashMap::new(), &snapshot);
            crate::execution::checks::check_command_identity(
                &self.checks[&self.name],
                inputs.for_check(&self.name),
                Some(&entries),
                &format!("tree-{head}"),
                platform,
                toolchain,
                crate::execution::checks::CheckChange {
                    name: &self.name,
                    basis,
                },
                build,
            )
        }

        pub(crate) fn snapshot(
            &self,
            head: Option<&OwnedHeadVerdictKeys>,
            running: bool,
        ) -> ChecksSnapshot {
            let rows = current_verdict_rows(
                self.db.clone(),
                "project-a",
                &self.checks,
                head.map(OwnedHeadVerdictKeys::keys),
                &HashMap::new(),
            );
            let statuses = assemble_statuses(
                &self.orch,
                "job-a",
                &self.checks,
                LaneVerdicts {
                    rows: rows_by_name(rows),
                    ..LaneVerdicts::default()
                },
                Some(&HashSet::from([self.name.clone()])),
                &HashMap::new(),
                if running {
                    WaveCadence::reviewing_for_test()
                } else {
                    WaveCadence::default()
                },
                None,
            );
            ChecksSnapshot {
                settlement: classify(&statuses, HeadTurn::Idle, running),
                statuses,
                terminal_reason: None,
                wave_state: None,
                retired: None,
                platform_gaps: Vec::new(),
            }
        }

        pub(crate) fn gate(&self, head: &OwnedHeadVerdictKeys) -> GateOutcome {
            check_verdict_evidence(
                self.db.clone(),
                &CheckVerdictCoordinate {
                    project_id: "project-a".into(),
                    check_name: self.name.clone(),
                    input_hash: head.input_hashes[&self.name].clone(),
                    governing_revision: head.governing_revision.clone(),
                    verdict_platforms: crate::execution::check_identity::verdict_platforms(
                        &self.checks[&self.name],
                    ),
                    verdict_environment_hash: self.environment(),
                    scope: CheckVerdictScope::ByKey,
                },
                Some(&serde_json::json!("passed")),
            )
            .unwrap()
        }

        fn assert_absent(&self, head: &OwnedHeadVerdictKeys) {
            assert_eq!(
                self.gate(head),
                GateOutcome::NoEvidence,
                "a gate must not infer either colour"
            );
            let running = self.snapshot(Some(head), true);
            assert_eq!(
                running.verdict(),
                "moving",
                "an old completed lane must not release a suite wait"
            );
            let stopped = self.snapshot(Some(head), false);
            assert_eq!(stopped.verdict(), "incomplete");
            assert!(
                owes_a_review_wave(&stopped),
                "the waiter must still demand current evidence"
            );
        }
    }

    #[tokio::test]
    async fn an_explicit_result_retires_the_hold_without_hiding_running_work() {
        use crate::execution::checks_base_compile::store::{
            self, HoldEvidence, HoldKey, HoldOrigin,
        };

        let f = Fixture::new("rust-tests").await;
        f.db.execute_script(
            "INSERT INTO issues(id,project_id,number,title,status,progress,attention,created_at,updated_at)
               VALUES('i','project-a',1,'I','active','active','none',1,1);
             INSERT INTO executions(id,recipe_id,issue_id,project_id,status,started_at,seq)
               VALUES('e','r','i','project-a','running',1,1);
             INSERT INTO jobs(id,project_id,issue_id,execution_id,status,node_name,uri_segment,created_at,updated_at)
               VALUES('job-a','project-a','i','e','running','builder','builder',1,1);
             INSERT INTO turn_end_check_attempts(id,job_id,state,created_at,updated_at)
               VALUES('a','job-a','running',1,1);",
        )
        .await
        .unwrap();
        let tree = TreeFixture::new().file(ADDED, "fixture");
        let head = f.keys(&tree, "head", against(&[changed(ADDED)]));
        let hold = HoldKey {
            job_id: "job-a".into(),
            sealed_commit: head.commit_sha.clone(),
            attempt_id: "a".into(),
            check_name: f.name.clone(),
        };
        let evidence = HoldEvidence {
            project_id: "project-a".into(),
            input_hash: head.input_hashes[&f.name].clone(),
            merge_base: "base".into(),
            observed_commit: "base".into(),
            observation_id: "observation".into(),
            observation_uri: "cairn://p/P/check-observations/1".into(),
            incident_uri: Some("cairn://p/P/2".into()),
            fingerprint_json: r#"{"crates":["cairn-core"],"diagnostics":[]}"#.into(),
            origin: HoldOrigin::Admission,
        };
        assert!(store::settle(&f.db, hold, evidence, 50).await.unwrap());

        let mut statuses = [
            test_status("rust-tests", "gate", "review", NodeCheckState::Pending),
            test_status("frontend-tests", "gate", "review", NodeCheckState::Running),
        ];
        project_compile_holds(&f.db, "job-a", "head", &mut statuses).await;
        assert!(statuses[0].is_compile_held());
        assert_eq!(statuses[1].state, NodeCheckState::Running);
        let mut running = [test_status(
            "rust-tests",
            "gate",
            "review",
            NodeCheckState::Running,
        )];
        project_compile_holds(&f.db, "job-a", "head", &mut running).await;
        assert_eq!(running[0].state, NodeCheckState::Running);

        f.observe_at_cadence(&head, false, "manual-red", "manual");
        assert!(store::held_for_head(&f.db, "job-a", "head")
            .await
            .unwrap()
            .is_empty());
        let mut snapshot = f.snapshot(Some(&head), false);
        project_compile_holds(&f.db, "job-a", "head", &mut snapshot.statuses).await;
        assert_eq!(snapshot.statuses[0].state, NodeCheckState::Failed);
        assert!(!snapshot.statuses[0].is_compile_held());
    }

    #[tokio::test]
    async fn a_rowless_handoff_lane_renders_as_runs_at_handoff_or_not_checked_since() {
        use crate::execution::checks::handoff::{HandoffLanes, HandoffStanding};
        let mut f = Fixture::new("rust-tests").await;
        f.checks = HashMap::from([(
            "rust-tests".to_string(),
            serde_yaml::from_str("command: cargo test\nwhen: handoff\n").unwrap(),
        )]);
        let applicable = HashSet::from(["rust-tests".to_string()]);
        let render = |handoff: HandoffLanes| {
            let statuses = assemble_statuses(
                &f.orch,
                "job-a",
                &f.checks,
                LaneVerdicts {
                    handoff: Some(handoff),
                    ..LaneVerdicts::default()
                },
                Some(&applicable),
                &HashMap::new(),
                WaveCadence::reviewing_for_test(),
                None,
            );
            let lane = &statuses[0];
            assert_eq!(lane.state, NodeCheckState::NotApplicable);
            assert_eq!(lane.when, "handoff");
            assert_eq!(
                lane_existence(lane, WaveCadence::reviewing_for_test()),
                None,
                "never a lane a wait could hold open for"
            );
            crate::execution::checks_turn_end::format_checks_section(
                &statuses,
                WaveCadence::reviewing_for_test(),
            )
            .unwrap()
        };
        let head = "cccccccccccccccccccc".to_string();

        render(HandoffLanes {
            head: head.clone(),
            latest: HashMap::new(),
        });

        render(HandoffLanes {
            head,
            latest: HashMap::from([(
                "rust-tests".to_string(),
                HandoffStanding {
                    commit: Some("aaaaaaaaaaaaaaaaaaaa".into()),
                    open: false,
                    uri: "cairn://p/proj/check-requests/r1".into(),
                    words: "recorded passed (fresh), cairn://p/proj/check-results/o1".into(),
                },
            )]),
        });
    }

    #[tokio::test]
    async fn a_write_lane_reads_its_own_request_not_the_cadence() {
        use crate::execution::checks::{CheckPhaseStatus, CheckStatusBoard};
        let mut f = Fixture::new("fmt").await;
        f.checks = HashMap::from([
            (
                "fmt".to_string(),
                serde_yaml::from_str("command: cargo fmt\nwhen: write\n").unwrap(),
            ),
            (
                "lint".to_string(),
                serde_yaml::from_str("command: cargo clippy\nwhen: write\n").unwrap(),
            ),
        ]);
        let applicable = HashSet::from(["fmt".to_string(), "lint".to_string()]);
        let assemble = |f: &Fixture| {
            assemble_statuses(
                &f.orch,
                "job-a",
                &f.checks,
                LaneVerdicts::default(),
                Some(&applicable),
                &HashMap::new(),
                WaveCadence::writing_for_test(),
                None,
            )
        };
        for lane in assemble(&f) {
            assert_eq!(
                lane.state,
                NodeCheckState::Pending,
                "{} has no request yet, so it is not running",
                lane.name
            );
        }

        let plans: Vec<(crate::execution::selection::CheckPlan, String)> = ["fmt", "lint"]
            .into_iter()
            .map(|name| {
                let configured = &f.checks[name];
                (
                    crate::execution::selection::CheckPlan {
                        workspace_inputs_reusable: true,
                        name: name.to_string(),
                        applies: true,
                        command: configured.command.clone(),
                        scope: crate::execution::selection::CheckScope::Full,
                        resource_class: crate::config::project_settings::CheckResourceClass::Shared,
                        verdict_environment_names: Vec::new(),
                        verdict_executor_ids: None,
                        config_error: None,
                        verdict_platforms: Vec::new(),
                        reuse_refusal: None,
                        verdict_runtime: crate::execution::check_identity::expected_verdict_runtime(
                            &crate::execution::check_identity::verdict_runtime(configured),
                            TOOLS,
                        ),
                        memory_class: Default::default(),
                        fixes: false,
                    },
                    "input".to_string(),
                )
            })
            .collect();
        let board = CheckStatusBoard::for_review_wave(&plans, |_| {});
        let published = f.orch.write_wave_boards.publish("job-a", &board);
        let fmt = board.for_lane(0);
        let lint = board.for_lane(1);
        let mut queued = CheckPhaseStatus::default();
        queued.phase = Some("queued".into());
        queued.diagnostic = Some("local declined: cpu 97%".into());
        queued.since_unix_ms = Some(7);
        fmt.show_phase(queued);
        let mut running = CheckPhaseStatus::default();
        running.phase = Some("running".into());
        running.executor = Some("fedora".into());
        running.diagnostic = Some(
            "running on [fedora](cairn://executors/fedora), slot cell-2 since 09:48:09Z".into(),
        );
        running.since_unix_ms = Some(9);
        lint.show_phase(running);
        lint.transition(1, "running", None);

        let lanes = assemble(&f);
        let lane = |name: &str| lanes.iter().find(|lane| lane.name == name).unwrap();
        assert_eq!(
            lane("fmt").state,
            NodeCheckState::Pending,
            "queued for capacity is not running"
        );
        match &lane("fmt").progress {
            Some(LaneProgress::Dispatching {
                dispatch_phase,
                diagnostic,
                ..
            }) => {
                assert_eq!(dispatch_phase, "queued");
                assert_eq!(diagnostic.as_deref(), Some("local declined: cpu 97%"));
            }
            other => panic!("fmt reads its own hold: {other:?}"),
        }
        assert_eq!(lane("fmt").executor, None);
        assert_eq!(lane("lint").state, NodeCheckState::Running);
        assert_eq!(lane("lint").executor.as_deref(), Some("fedora"));
        let progress = lane("lint").progress.as_ref().unwrap();
        assert!(progress.is_started());

        drop(published);
        assert!(
            assemble(&f)
                .iter()
                .all(|lane| lane.state == NodeCheckState::Pending),
            "a finished wave's board is withdrawn"
        );
    }

    #[tokio::test]
    async fn a_main_only_lane_without_a_row_reads_as_main_only() {
        let mut f = Fixture::new("compile").await;
        f.checks.insert(
            "compile".into(),
            serde_yaml::from_str(
                "command: cargo check\nwhen: main\nmainCadence: {platforms: [linux], notify: testing}\n",
            )
            .unwrap(),
        );
        for running in [true, false] {
            let snapshot = f.snapshot(None, running);
            let lane = &snapshot.statuses[0];
            assert_eq!(lane.state, NodeCheckState::NotApplicable);
            assert_eq!(lane.when, "main");
            assert_eq!(snapshot.verdict(), "not_applicable");
            assert!(!owes_a_review_wave(&snapshot));
        }
    }

    fn changed(path: &str) -> cairn_core_base::jj::GraphFileChange {
        cairn_core_base::jj::GraphFileChange {
            path: path.into(),
            previous_path: None,
            status: "added".into(),
            additions: 1,
            deletions: 0,
        }
    }

    fn against(changed: &[cairn_core_base::jj::GraphFileChange]) -> ChangeBasis<'_> {
        ChangeBasis::Against {
            changed,
            base_entries: None,
            base_findings: None,
        }
    }

    #[tokio::test]
    async fn base_directory_moves_invalidate_both_old_red_and_old_green_for_gates_and_waits() {
        for passed in [false, true] {
            let f = Fixture::new("migrations").await;
            let authored = [changed(ADDED)];
            let old_tree = TreeFixture::new()
                .file("src-tauri/turso_migrations/0290_base.sql", "base")
                .file(ADDED, "branch");
            let old_tree = if passed {
                old_tree.file("src-tauri/turso_migrations/0291_base.sql", "base")
            } else {
                old_tree
            };
            let new_tree = if passed {
                TreeFixture::new()
                    .file("src-tauri/turso_migrations/0290_base.sql", "base")
                    .file("src-tauri/turso_migrations/0291_base.sql", "base")
                    .file("src-tauri/turso_migrations/0292_base.sql", "collision")
                    .file(ADDED, "branch")
            } else {
                TreeFixture::new()
                    .file("src-tauri/turso_migrations/0290_base.sql", "base")
                    .file("src-tauri/turso_migrations/0291_base.sql", "gap repaired")
                    .file(ADDED, "branch")
            };
            let original = f.keys(&old_tree, "original", against(&authored));
            let current = f.keys(&new_tree, "replayed", against(&authored));
            assert_ne!(original.input_hashes, current.input_hashes);
            f.observe(&original, passed, "old-verdict");
            f.assert_absent(&current);
            let history = f.snapshot(Some(&original), false);
            assert_eq!(history.verdict(), if passed { "passed" } else { "failed" });
            assert_eq!(
                history.statuses[0].output_tail.as_deref(),
                (!passed).then_some("original evidence on original")
            );
        }
    }

    #[tokio::test]
    async fn unreadable_replay_keeps_work_while_reuse_still_requires_complete_input_identity() {
        use crate::execution::checks::{cancel_stale_review_on_branch_advance, BranchAdvance};
        use crate::execution::checks_turn_end::request_turn_end_attempt;
        use crate::orchestrator::base_advance::ReplayComparison;
        for passed in [false, true] {
            let f = Fixture::new("migrations").await;
            let authored = [changed(ADDED)];
            let old_tree = TreeFixture::new().file(ADDED, "branch");
            let original = f.keys(&old_tree, "original", against(&authored));
            f.observe(&original, passed, "old-verdict");
            f.db.execute_script(
                "INSERT INTO jobs(id,project_id,status,created_at,updated_at)
                 VALUES('job-a','project-a','running',1,1);",
            )
            .await
            .unwrap();
            let attempt = request_turn_end_attempt(&f.orch, "job-a").unwrap();
            let wave = f.orch.try_begin_turn_end_checks("job-a", &attempt).unwrap();
            cancel_stale_review_on_branch_advance(
                &f.orch,
                "job-a",
                BranchAdvance::BaseReplay {
                    comparison: ReplayComparison::Unreadable {
                        reason: "store budget exhausted".into(),
                    },
                },
            )
            .await;
            assert!(!wave.is_cancelled(), "unreadable keeps existing work");
        }
    }

    #[tokio::test]
    async fn a_verdict_an_earlier_build_recorded_at_the_head_answers_it_after_a_rebuild() {
        use crate::execution::checks::{check_platform_identity, check_toolchain_identity};
        let record = |f: &Fixture,
                      at: &OwnedHeadVerdictKeys,
                      passed: bool,
                      id: &str,
                      earlier: &str,
                      legacy: bool| {
            if legacy {
                f.observe_recorded_as(at, passed, id, "review", earlier, None);
            } else {
                f.observe_recorded(at, passed, id, "review", earlier);
            }
        };
        for (passed, legacy) in [(true, false), (false, false), (true, true), (false, true)] {
            let earlier = if legacy {
                "source-v1:earlier-build"
            } else {
                "semantics-v1:earlier"
            };
            let f = Fixture::new("migrations").await;
            let authored = [changed(ADDED)];
            let tree = TreeFixture::new().file(ADDED, "branch");
            let mut head = f.keys(&tree, "head", against(&authored));
            let template = head.clone();
            let recorded_at = |at: &str, input_hash: String| OwnedHeadVerdictKeys {
                base_lint: None,
                tree_hash: format!("tree-{at}"),
                commit_sha: at.into(),
                governing_revision: ConfigRevision::InTreeCommit(at.into()),
                input_hashes: HashMap::from([(f.name.clone(), input_hash)]),
                ..template.clone()
            };
            let foreign = |platform: &str, toolchain: &str| {
                f.key_under(
                    &tree,
                    "head",
                    against(&authored),
                    earlier,
                    platform,
                    toolchain,
                )
            };
            let earlier_key =
                f.hashes_under(&tree, "head", against(&authored), earlier)[&f.name].clone();
            assert_ne!(earlier_key, head.input_hashes[&f.name]);
            assert_eq!(
                earlier_key,
                foreign(&check_platform_identity(), check_toolchain_identity())
            );

            for (at, key, id) in [
                ("other", earlier_key.clone(), "other-tree"),
                (
                    "head",
                    foreign("plan9-mips", check_toolchain_identity()),
                    "other-platform",
                ),
                (
                    "head",
                    foreign(&check_platform_identity(), "rustc=other;bun=other"),
                    "other-toolchain",
                ),
            ] {
                record(&f, &recorded_at(at, key), passed, id, earlier, legacy);
            }
            let derive = || {
                earlier_semantics_keys(&f.db, "project-a", "tree-head", "head", |build| {
                    f.hashes_under(&tree, "head", against(&authored), build)
                })
                .unwrap()
            };
            head.earlier_builds = derive();
            assert_eq!(head.earlier_builds.len(), 1);
            assert_eq!(f.snapshot(Some(&head), false).verdict(), "incomplete");

            record(
                &f,
                &recorded_at("head", earlier_key),
                passed,
                "earlier-verdict",
                earlier,
                legacy,
            );
            head.earlier_builds = derive();
            let snapshot = f.snapshot(Some(&head), false);
            assert_eq!(snapshot.verdict(), if passed { "passed" } else { "failed" });
            let lane = &snapshot.statuses[0];
            assert_eq!(lane.observation_id.as_deref(), Some("earlier-verdict"));
            assert!(
                lane.notice
                    .as_deref()
                    .is_some_and(|notice| notice.contains(earlier)),
                "{:?}",
                lane.notice
            );

            let elsewhere = f.keys(
                &TreeFixture::new()
                    .file(ADDED, "branch")
                    .file("README.md", "an unrelated base change"),
                "elsewhere",
                against(&authored),
            );
            f.observe(&elsewhere, passed, "this-build");
            let lane = &f.snapshot(Some(&head), false).statuses[0];
            assert_eq!(lane.observation_id.as_deref(), Some("this-build"));
            assert_eq!(lane.notice, None);
        }
    }

    #[tokio::test]
    async fn identical_complete_inputs_reuse_across_source_commits_for_gates_and_waits() {
        for passed in [false, true] {
            let f = Fixture::new("migrations").await;
            let authored = [changed(ADDED)];
            let tree = TreeFixture::new().file(ADDED, "branch");
            let original = f.keys(&tree, "original", against(&authored));
            let replayed = TreeFixture::new()
                .file(ADDED, "branch")
                .file("README.md", "an unrelated base change");
            let current = f.keys(&replayed, "replayed", against(&authored));
            assert_eq!(original.input_hashes, current.input_hashes);
            f.observe(&original, passed, "same-inputs");
            assert_eq!(
                f.gate(&current),
                if passed {
                    GateOutcome::Satisfied
                } else {
                    GateOutcome::Refuted
                }
            );
            let snapshot = f.snapshot(Some(&current), true);
            assert_eq!(snapshot.verdict(), if passed { "passed" } else { "failed" });
            assert_eq!(snapshot.statuses[0].cached, Some(true));
            assert_eq!(
                snapshot.statuses[0].verified_on, None,
                "compatible reuse answers current inputs without relabelling its source"
            );
            assert_eq!(
                snapshot.statuses[0].output_tail.as_deref(),
                (!passed).then_some("original evidence on original")
            );
            let (output_tail, tree_hash, defined_by) =
                f.db.query_one(
                    "SELECT output_tail, tree_hash, defined_by_commit_sha
                       FROM check_result_cache WHERE job_id = 'job-a'",
                    (),
                    |row| Ok((row.text(0)?, row.text(1)?, row.opt_text(2)?)),
                )
                .await
                .unwrap();
            assert_eq!(output_tail, "original evidence on original");
            assert_eq!(tree_hash, original.tree_hash);
            assert_eq!(defined_by.as_deref(), Some("original"));
        }
    }

    #[tokio::test]
    async fn matching_legacy_history_without_source_provenance_cannot_answer_current_lanes() {
        for passed in [false, true] {
            let f = Fixture::new("migrations").await;
            let authored = [changed(ADDED)];
            let original_tree = TreeFixture::new().file(ADDED, "branch");
            let current_tree = TreeFixture::new()
                .file(ADDED, "branch")
                .file("README.md", "unrelated base change");
            let original = f.keys(&original_tree, "original", against(&authored));
            let current = f.keys(&current_tree, "current", against(&authored));
            assert_eq!(original.input_hashes, current.input_hashes);
            f.db.execute(
                "INSERT INTO check_result_cache
                   (project_id,tree_hash,input_hash,check_name,exit_code,passed,
                    output_tail,duration_ms,ran_at,job_id,cached)
                 VALUES('project-a','tree-original',?1,'migrations',?2,?3,
                    'legacy historical result',1,100,'job-a',0)",
                (
                    original.input_hashes["migrations"].clone(),
                    if passed { 0_i64 } else { 1_i64 },
                    if passed { 1_i64 } else { 0_i64 },
                ),
            )
            .await
            .unwrap();
            f.assert_absent(&current);
            let history =
                f.db.query_all(
                    "SELECT passed, tree_hash, defined_by_commit_sha, output_tail
                       FROM check_result_cache WHERE job_id = 'job-a'",
                    (),
                    |row| {
                        Ok((
                            row.i64(0)? == 1,
                            row.text(1)?,
                            row.opt_text(2)?,
                            row.text(3)?,
                        ))
                    },
                )
                .await
                .unwrap();
            assert_eq!(
                history,
                [(
                    passed,
                    "tree-original".to_string(),
                    None,
                    "legacy historical result".to_string()
                )],
                "the legacy row is kept as history"
            );
        }
    }

    #[tokio::test]
    async fn missing_coordinate_and_unknown_change_do_not_fall_back_to_job_history() {
        for passed in [false, true] {
            let f = Fixture::new("migrations").await;
            let tree = TreeFixture::new().file(ADDED, "branch");
            let original = f.keys(&tree, "original", against(&[changed(ADDED)]));
            f.observe(&original, passed, "known-inputs");
            let unknown = f.keys(&tree, "current", ChangeBasis::Unknown);
            f.assert_absent(&unknown);
            assert_eq!(f.snapshot(None, false).verdict(), "incomplete");
            assert_eq!(f.snapshot(None, true).verdict(), "moving");
        }
    }

    #[tokio::test]
    async fn changed_or_missing_base_blobs_do_not_answer_gates_or_waits_even_at_the_same_tree() {
        let f = Fixture::new("executor-protocol").await;
        let path = "src-tauri/os/cairn-common/src/executor_protocol.rs";
        let authored = [changed(path)];
        let tree = TreeFixture::new().file(path, "branch protocol");
        let old_base = vec![(path.into(), Some("base-v1".into()))];
        let new_base = vec![(path.into(), Some("base-v2".into()))];
        let original = f.keys(
            &tree,
            "same-head",
            ChangeBasis::Against {
                changed: &authored,
                base_entries: Some(&old_base),
                base_findings: None,
            },
        );
        f.observe(&original, true, "protocol-v1");
        for base_entries in [Some(new_base.as_slice()), None] {
            let current = f.keys(
                &tree,
                "same-head",
                ChangeBasis::Against {
                    changed: &authored,
                    base_entries,
                    base_findings: None,
                },
            );
            f.assert_absent(&current);
        }
    }

    async fn wake_head_fixture(
        passing: &[&str],
    ) -> (Fixture, OwnedHeadVerdictKeys, OwnedHeadVerdictKeys) {
        let config = "checks:\n\
            \x20 rust-fmt:\n    command: bun run fmt:check\n    executor: {requiredToolchains: [bun]}\n    when: write\n    policy: advisory\n\
            \x20 typecheck:\n    command: bunx tsc --noEmit\n    executor: {requiredToolchains: [bun]}\n    when: review\n    policy: advisory\n\
            \x20 lint:\n    command: bun run check:lint\n    executor: {requiredToolchains: [bun]}\n    when: review\n    policy: advisory\n";
        let mut f = Fixture::new("rust-fmt").await;
        f.checks = crate::config::project_settings::parse_project_settings(config)
            .unwrap()
            .0
            .checks
            .unwrap();
        let keys = |tree: &str, commit: &str| OwnedHeadVerdictKeys {
            base_lint: None,
            tree_hash: tree.into(),
            input_hashes: f
                .checks
                .keys()
                .map(|name| (name.clone(), format!("{name}@{tree}")))
                .collect(),
            job_id: "job-a".into(),
            commit_sha: commit.into(),
            base_commit: None,
            earlier_builds: Vec::new(),
            governing_revision: ConfigRevision::InTreeCommit(commit.into()),
            expected_toolchain: f.tools.clone(),
        };
        let older = keys("tree-a", "commit-a");
        let head = keys("tree-b", "commit-b");
        f.db.execute_script(
            "INSERT INTO issues(id,project_id,number,title,status,created_at,updated_at)
               VALUES('issue-a','project-a',1,'I','merged',1,1);
             INSERT INTO executions(id,recipe_id,issue_id,project_id,status,snapshot,started_at,seq)
               VALUES('exec-a','r','issue-a','project-a','completed','{}',1,1);
             INSERT INTO jobs(id,project_id,issue_id,execution_id,recipe_node_id,status,node_name,uri_segment,branch,base_branch,created_at,updated_at)
               VALUES('job-a','project-a','issue-a','exec-a','builder','complete','builder','builder','review-branch','main',1,1);",
        )
        .await
        .unwrap();
        let plan = WavePlan {
            changed_paths: None,
            base_lint: None,
            capture: None,
            governing_revision: None,
            head: head.commit_sha.clone(),
            base: "commit-base".into(),
            tree_hash: head.tree_hash.clone(),
            checks: f.checks.clone(),
            applicable_names: f.checks.keys().cloned().collect(),
            whole_suite_hashes: Default::default(),
            input_hashes: head.input_hashes.clone(),
            expected_toolchain: head.expected_toolchain.clone(),
            unsupported: BTreeMap::new(),
        };
        f.db.execute(
            "INSERT INTO turn_end_check_attempts(id,job_id,state,sealed_commit,plan_json,created_at,updated_at)
               VALUES('wave-1','job-a','completed',?1,?2,1,1)",
            (head.commit_sha.clone(), serde_json::to_string(&plan).unwrap()),
        )
        .await
        .unwrap();
        for &name in passing {
            f.name = name.into();
            f.observe(&head, true, &format!("{name}-head"));
        }
        (f, older, head)
    }

    async fn record_as(
        f: &mut Fixture,
        name: &str,
        keys: &OwnedHeadVerdictKeys,
        passed: bool,
        job_id: &str,
        ran_at: i64,
    ) {
        f.name = name.into();
        f.observe(keys, passed, &format!("{name}-{}", keys.tree_hash));
        f.db.execute(
            "UPDATE check_result_cache SET job_id = ?1, ran_at = ?2
              WHERE check_name = ?3 AND tree_hash = ?4",
            (
                job_id.to_string(),
                ran_at,
                name.to_string(),
                keys.tree_hash.clone(),
            ),
        )
        .await
        .unwrap();
    }

    async fn wake_agreeing_with_checks(f: &Fixture) -> String {
        let wake = check_wake_body(&f.orch, "job-a")
            .await
            .expect("a planned head has lanes to report");
        let statuses = node_check_statuses(&f.orch, "job-a")
            .await
            .expect("a node with a recorded plan has lanes");
        let count = |state| statuses.iter().filter(|s| s.state == state).count();
        let (passed, failed) = (count(NodeCheckState::Passed), count(NodeCheckState::Failed));
        let silent = statuses.len() - passed - failed;
        let total = statuses.len();
        let headline = match (failed, silent) {
            (0, 0) => format!("all {passed} passing"),
            (0, silent) => format!("none failing; {silent} of {total} without a verdict"),
            (failed, 0) => format!("{failed} of {total} failing"),
            (failed, silent) => {
                format!("{failed} of {total} failing, {silent} without a verdict")
            }
        };
        assert!(
            wake.starts_with(&format!("Project checks on this node: {headline}")),
            "the wake must say what /checks shows ({headline}):\n{wake}"
        );
        wake
    }

    #[tokio::test]
    async fn a_wake_names_a_held_lane_by_its_hold_line() {
        use crate::execution::checks_base_compile::store::{
            self, HoldEvidence, HoldKey, HoldOrigin,
        };
        let (f, _older, head) = wake_head_fixture(&["typecheck"]).await;
        let key = HoldKey {
            job_id: "job-a".into(),
            sealed_commit: head.commit_sha.clone(),
            attempt_id: "wave-1".into(),
            check_name: "lint".into(),
        };
        let evidence = HoldEvidence {
            project_id: "project-a".into(),
            input_hash: head.input_hashes["lint"].clone(),
            origin: HoldOrigin::Admission,
            merge_base: "commit-base".into(),
            observed_commit: "commit-base".into(),
            fingerprint_json: r#"{"crates":["cairn-core"],"diagnostics":[]}"#.into(),
            observation_id: "observation".into(),
            observation_uri: "cairn://p/P/check-observations/1".into(),
            incident_uri: None,
        };
        assert!(store::settle(&f.db, key, evidence, 10).await.unwrap());
        let line = store::held_for_head(&f.db, "job-a", &head.commit_sha)
            .await
            .unwrap()
            .first()
            .and_then(crate::execution::checks_base_compile::hold_line)
            .expect("the hold renders a line");

        let wake = wake_agreeing_with_checks(&f).await;

        assert!(
            wake.starts_with("Project checks on this node: none failing; 2 of 3 without a verdict"),
            "{wake}"
        );
        assert!(
            wake.contains(&format!("\u{2298} lint \u{2014} {line}")),
            "{wake}"
        );
        assert!(
            !wake.contains("lint \u{2014} no verdict recorded"),
            "{wake}"
        );
    }

    #[tokio::test]
    async fn a_wake_reports_a_sibling_jobs_red_at_the_head_over_this_jobs_newer_green_elsewhere() {
        let (mut f, older, head) = wake_head_fixture(&["typecheck", "lint"]).await;
        record_as(&mut f, "rust-fmt", &head, false, "job-sibling", 50).await;
        record_as(&mut f, "rust-fmt", &older, true, "job-a", 300).await;

        let wake = wake_agreeing_with_checks(&f).await;

        assert!(
            wake.starts_with("Project checks on this node: 1 of 3 failing."),
            "{wake}"
        );
        assert!(wake.contains("\u{2717} rust-fmt"), "{wake}");
    }

    #[tokio::test]
    async fn a_lane_with_no_row_at_the_head_is_without_a_verdict_not_its_other_trees_green() {
        let (mut f, older, _head) = wake_head_fixture(&["typecheck", "lint"]).await;
        record_as(&mut f, "rust-fmt", &older, true, "job-a", 300).await;

        let wake = wake_agreeing_with_checks(&f).await;

        assert!(
            wake.starts_with(
                "Project checks on this node: none failing; 1 of 3 without a verdict."
            ),
            "{wake}"
        );
        assert!(
            wake.contains("\u{2298} rust-fmt \u{2014} no verdict recorded at this head"),
            "{wake}"
        );
        assert!(wake.contains("\u{2713} passing: lint, typecheck"), "{wake}");
    }

    #[tokio::test]
    async fn a_newer_waves_durability_errors_without_a_plan_leave_the_wake_on_the_recorded_plan() {
        let (mut f, _older, head) = wake_head_fixture(&["typecheck", "lint"]).await;
        record_as(&mut f, "rust-fmt", &head, false, "job-a", 50).await;
        f.db.execute(
            "INSERT INTO turn_end_check_attempts(id,job_id,state,created_at,updated_at)
               VALUES('wave-2','job-a','completed',2,2)",
            (),
        )
        .await
        .unwrap();
        crate::execution::checks_turn_end::record_review_durability_error(
            &f.db,
            "job-a",
            "wave-2",
            crate::execution::checks_turn_end::ReviewDurabilityError {
                member: "rust-fmt".into(),
                step: "observation".into(),
                error: "disk full".into(),
            },
        )
        .await
        .unwrap();

        let wake = wake_agreeing_with_checks(&f).await;

        assert!(
            wake.starts_with("Project checks on this node: 1 of 3 failing."),
            "{wake}"
        );
        assert!(wake.contains("\u{2717} rust-fmt"), "{wake}");
    }
}

#[cfg(test)]
mod moved_wave_projection_tests {
    use super::projection_testing::{captured_keys, captured_whole_suite_keys, Fixture};
    use super::*;

    use cairn_core_base::jj::tests::{git, git_stdout, init_project, jj_bin};

    #[tokio::test]
    async fn exact_base_conflict_hides_a_cached_green_but_coordinate_mismatches_do_not() {
        use crate::orchestrator::base_advance::preparation::{
            prepare_branch, PreparationPurpose, PreparationRefusal, PreparationRequest,
        };
        let Some(bin) = jj_bin() else { return };
        let mut f = Fixture::new("migrations").await;
        f.orch.jj_binary_path = bin.clone();
        let repo = f.root.path().join("repo");
        std::fs::create_dir_all(repo.join(".cairn")).unwrap();
        std::fs::create_dir_all(repo.join("src-tauri/turso_migrations")).unwrap();
        init_project(&repo);
        std::fs::write(repo.join(".cairn/config.yaml"),
            "checks:\n  migrations:\n    command: bun run check:migrations\n    executor: {requiredToolchains: [bun]}\n    when: review\n    policy: gate\n    baseRelative: true\n    impact: [src-tauri/**]\n").unwrap();
        let path = repo.join("src-tauri/turso_migrations/0291_shared.sql");
        std::fs::write(&path, "original\n").unwrap();
        git(&repo, &["add", "-A"]);
        git(&repo, &["commit", "-qm", "contract and shared input"]);
        let original_base = git_stdout(&repo, &["rev-parse", "HEAD"]);
        git(&repo, &["checkout", "-qb", "review-branch"]);
        std::fs::write(&path, "branch\n").unwrap();
        git(&repo, &["commit", "-qam", "branch work"]);
        let head = git_stdout(&repo, &["rev-parse", "HEAD"]);
        git(&repo, &["checkout", "main"]);
        std::fs::write(&path, "base\n").unwrap();
        git(&repo, &["commit", "-qam", "new conflicting base"]);
        let base = git_stdout(&repo, &["rev-parse", "HEAD"]);
        f.db.execute(
            "UPDATE projects SET repo_path=?1,default_branch='main' WHERE id='project-a'",
            (repo.to_string_lossy().into_owned(),),
        )
        .await
        .unwrap();
        crate::projects::library_trust::trust_for_test(&f.db, "project-a").await;
        f.db.execute_script(
            "INSERT INTO issues(id,project_id,number,title,status,created_at,updated_at)
               VALUES('issue-a','project-a',1,'I','active',1,1);
             INSERT INTO executions(id,recipe_id,issue_id,project_id,status,started_at,seq)
               VALUES('exec-a','r','issue-a','project-a','running',1,1);
             INSERT INTO jobs(id,project_id,issue_id,execution_id,status,node_name,uri_segment,branch,base_branch,created_at,updated_at)
               VALUES('job-a','project-a','issue-a','exec-a','running','builder','builder','review-branch','main',1,1);"
        ).await.unwrap();
        f.tools = cairn_checkenv::expected_toolchain_identity_in(&repo);
        let jj = cairn_core_base::jj::environment(&bin, &f.orch.config_dir);
        let store =
            cairn_core_base::jj::coordinate_repository(&jj, &f.orch.config_dir, &repo).unwrap();
        let keys = captured_keys(&f, &jj, &store, &head, &original_base);
        f.observe(&keys, true, "green-before-conflict");
        let green = node_check_statuses(&f.orch, "job-a").await.unwrap();
        assert_eq!(green[0].state, NodeCheckState::Passed);
        let read = landing_check_read(&f.orch, "job-a").await;
        assert_eq!(read.statuses.unwrap()[0].state, NodeCheckState::Passed);
        assert_eq!(read.base_conflict, None);
        assert_eq!(read.head, Some(("review-branch".to_string(), head.clone())));
        for purpose in [PreparationPurpose::Check, PreparationPurpose::Run] {
            let refusal = prepare_branch(
                &f.orch,
                PreparationRequest::new(
                    "project-a",
                    "review-branch",
                    Some("job-a".into()),
                    purpose,
                ),
            )
            .await
            .unwrap_err();
            assert!(
                matches!(refusal, PreparationRefusal::Conflict(_)),
                "{refusal}"
            );
            assert_eq!(
                cairn_vcs::resolve_coordinate(&store, "review-branch")
                    .await
                    .unwrap(),
                head
            );
            let blocked = node_check_statuses(&f.orch, "job-a").await.unwrap();
            let status = &blocked[0];
            assert_eq!(status.state, NodeCheckState::Pending);
            let annotation = format_status_annotation(status).unwrap();
            for expected in [base.as_str(), "0291_shared.sql"] {
                assert!(
                    annotation.to_lowercase().contains(&expected.to_lowercase()),
                    "{annotation}"
                );
            }
            assert!(status.observation_id.is_none());
            assert!(status.ran_at.is_none());
            assert!(status.cached.is_none());
            assert!(status.parser.is_none());
            assert!(status.passed.is_none());
            assert!(status.failed.is_none());
            assert!(status.evidence.is_none());
            assert!(status.failure_kind.is_none());
            let read = landing_check_read(&f.orch, "job-a").await;
            let diagnostic = current_base_conflict(&f.orch, "job-a").await;
            assert!(diagnostic.is_some());
            assert_eq!(read.base_conflict, diagnostic);
            let read_status = &read.statuses.as_ref().unwrap()[0];
            assert_eq!(read_status.state, NodeCheckState::Pending);
            assert_eq!(
                format_status_annotation(read_status),
                format_status_annotation(status)
            );
            assert_eq!(read.head, Some(("review-branch".to_string(), head.clone())));
        }
        for (column, wrong) in [
            ("observed_tip", original_base.as_str()),
            ("destination_commit", original_base.as_str()),
            ("target_branch", "different-base"),
            ("store_path", "/different/store"),
            ("outcome_kind", "conflict"),
        ] {
            let table = if matches!(column, "observed_tip" | "outcome_kind") {
                "jj_reconcile_items"
            } else {
                "jj_reconcile_intents"
            };
            let original = if column == "observed_tip" {
                head.as_str()
            } else if column == "destination_commit" {
                base.as_str()
            } else if column == "target_branch" {
                "main"
            } else if column == "outcome_kind" {
                "check_conflict"
            } else {
                store.to_str().unwrap()
            };
            f.db.execute(format!("UPDATE {table} SET {column}=?1"), (wrong,))
                .await
                .unwrap();
            assert_eq!(
                node_check_statuses(&f.orch, "job-a").await.unwrap(),
                green,
                "a different {column} must leave the green alone"
            );
            f.db.execute(format!("UPDATE {table} SET {column}=?1"), (original,))
                .await
                .unwrap();
        }
        let rows = current_verdict_rows(
            f.db.clone(),
            "project-a",
            &f.checks,
            Some(keys.keys()),
            &HashMap::new(),
        );
        assert_eq!(rows.len(), 1, "the original green remains in history");
        assert!(rows[0].row.passed);
    }

    #[tokio::test]
    async fn an_own_checks_wait_follows_its_wave_through_its_own_open_turn() {
        use crate::execution::checks_settlement::{ChecksTarget, Settlement};
        use crate::runs::durable_suspend::{Condition, Record};
        use crate::runs::owned_wait::{own_checks_condition, trigger};
        let Some(bin) = jj_bin() else { return };
        let mut f = Fixture::new("validate").await;
        f.orch.jj_binary_path = bin.clone();
        let yaml = "command: echo ok\nwhen: review\ntree: impact\nbaseRelative: true\nimpact: [input.txt]\nexecutor: {requiredToolchains: [bun]}\n";
        f.checks = HashMap::from([("validate".into(), serde_yaml::from_str(yaml).unwrap())]);
        let repo = f.root.path().join("repo");
        std::fs::create_dir_all(repo.join(".cairn")).unwrap();
        init_project(&repo);
        let config = yaml
            .lines()
            .map(|line| format!("    {line}\n"))
            .collect::<String>();
        std::fs::write(
            repo.join(".cairn/config.yaml"),
            format!("checks:\n  validate:\n{config}"),
        )
        .unwrap();
        std::fs::write(repo.join("input.txt"), "base").unwrap();
        git(&repo, &["add", "-A"]);
        git(&repo, &["commit", "-qm", "contract"]);
        let base = git_stdout(&repo, &["rev-parse", "HEAD"]);
        git(&repo, &["checkout", "-qb", "review-branch"]);
        std::fs::write(repo.join("input.txt"), "head").unwrap();
        git(&repo, &["commit", "-qam", "the judged change"]);
        let head = git_stdout(&repo, &["rev-parse", "HEAD"]);
        f.db.execute(
            "UPDATE projects SET repo_path=?1,default_branch='main' WHERE id='project-a'",
            (repo.to_string_lossy().into_owned(),),
        )
        .await
        .unwrap();
        crate::projects::library_trust::trust_for_test(&f.db, "project-a").await;
        f.db.execute_script(
            "INSERT INTO issues(id,project_id,number,title,status,created_at,updated_at)
               VALUES('issue-a','project-a',1,'I','active',1,1);
             INSERT INTO executions(id,recipe_id,issue_id,project_id,status,started_at,seq)
               VALUES('exec-a','r','issue-a','project-a','running',1,1);
             INSERT INTO jobs(id,project_id,issue_id,execution_id,status,node_name,uri_segment,branch,base_branch,created_at,updated_at)
               VALUES('job-a','project-a','issue-a','exec-a','running','builder','builder','review-branch','main',1,1);
             INSERT INTO sessions (id,job_id,status,backend_id,created_at,updated_at)
               VALUES ('session-a','job-a','open','handle-a',1,1);
             INSERT INTO runs (id,issue_id,project_id,job_id,status,session_id,created_at,updated_at)
               VALUES ('run-a','issue-a','project-a','job-a','live','session-a',1,1);
             INSERT INTO turns (id,session_id,run_id,job_id,sequence,state,start_reason,created_at,updated_at)
               VALUES ('turn-a','session-a','run-a','job-a',1,'running','initial',1,1);
             UPDATE jobs SET current_session_id='session-a', current_turn_id='turn-a' WHERE id='job-a';",
        ).await.unwrap();
        f.tools = cairn_checkenv::expected_toolchain_identity_in(&repo);
        let jj = cairn_core_base::jj::environment(&bin, &f.orch.config_dir);
        let store =
            cairn_core_base::jj::coordinate_repository(&jj, &f.orch.config_dir, &repo).unwrap();
        let keys = captured_keys(&f, &jj, &store, &head, &base);
        let target = ChecksTarget {
            uri: "cairn://p/P/1/1/builder/checks".into(),
            job_id: "job-a".into(),
            label: "builder".into(),
        };
        let record = |condition: Condition| Record {
            id: "wait-own".into(),
            job_id: "job-a".into(),
            run_id: "run-a".into(),
            session_id: "session-a".into(),
            turn_id: "turn-a".into(),
            tool_use_id: "tool-a".into(),
            condition,
            deadline: None,
            created: chrono::Utc::now().timestamp_millis(),
        };

        let Err(refusal) = own_checks_condition(&f.orch, target.clone(), None, None).await else {
            panic!("a lane owed a verdict with no wave in flight must be refused");
        };
        assert!(
            refusal.starts_with("Nothing is armed on your own check lanes yet: validate"),
            "{refusal}"
        );

        f.orch.begin_write_checks("job-a");
        let Ok((condition, ..)) = own_checks_condition(&f.orch, target.clone(), None, None).await
        else {
            panic!("a wave in flight arms the own wait");
        };
        assert!(matches!(condition, Condition::Checks { own: true, .. }));
        let waiting =
            cairn_common::task::spawn(trigger(f.orch.clone(), f.db.clone(), record(condition)));
        tokio::time::sleep(std::time::Duration::from_millis(500)).await;
        assert!(!waiting.is_finished(), "the wave is still in flight");

        f.observe(&keys, true, "review-pass");
        f.orch.end_write_checks("job-a");
        f.orch
            .invalidate_node_check_status("job-a", "test-own-wait");
        let live =
            crate::execution::checks_settlement::node_checks_settlement(&f.orch, "job-a", None)
                .await
                .unwrap();
        assert!(matches!(live.settlement, Settlement::Moving(_)));
        let answer = tokio::time::timeout(std::time::Duration::from_secs(30), waiting)
            .await
            .expect("the own wait resolves once its wave lands")
            .unwrap()
            .unwrap();
        let answer: serde_json::Value = serde_json::from_str(&answer).unwrap();
        assert_eq!(answer["verdict"], "passed", "{answer}");

        let Ok((condition, ..)) = own_checks_condition(&f.orch, target.clone(), None, None).await
        else {
            panic!("every verdict in hand arms the own wait");
        };
        let answer = tokio::time::timeout(
            std::time::Duration::from_secs(5),
            trigger(f.orch.clone(), f.db.clone(), record(condition)),
        )
        .await
        .expect("with every verdict in hand the first poll answers")
        .unwrap();
        let answer: serde_json::Value = serde_json::from_str(&answer).unwrap();
        assert_eq!(answer["verdict"], "passed", "{answer}");

        use crate::execution::checks_settlement::node_checks_settlement_for_waiter;
        f.db.execute_script(
            "INSERT INTO jobs(id,project_id,issue_id,execution_id,status,node_name,uri_segment,parent_job_id,created_at,updated_at)
               VALUES('job-task','project-a','issue-a','exec-a','running','task','task','job-a',1,1);
             INSERT INTO jobs(id,project_id,issue_id,execution_id,status,node_name,uri_segment,parent_job_id,created_at,updated_at)
               VALUES('job-grand','project-a','issue-a','exec-a','running','grand','grand','job-task',1,1);",
        )
        .await
        .unwrap();
        let spawn = |id: &str, parent: &str, turn: &str, child: &str, background: bool| {
            let packet: crate::models::DelegatedWorkPacket =
                serde_json::from_value(serde_json::json!({
                    "id": id,
                    "parentJobId": parent,
                    "parentTurnId": turn,
                    "origin": "task_tool",
                    "title": "Explore",
                    "problemStatement": "x",
                    "agentConfigId": "Explore",
                    "ownership": { "cwd": "/tmp" },
                    "outputContract": { "schemaType": "return" },
                    "status": "running",
                    "resultArtifactJobId": child,
                    "background": background,
                    "createdAt": 0
                }))
                .unwrap();
            let db = f.db.clone();
            async move {
                cairn_workflow::delegated_packets::insert_db(&db, "exec-a", &packet)
                    .await
                    .unwrap();
            }
        };
        spawn("pkt-task", "job-a", "turn-a", "job-task", false).await;
        f.db.execute_script(
            "INSERT INTO sessions (id,job_id,status,backend_id,created_at,updated_at)
               VALUES ('session-task','job-task','open','handle-task',1,1);
             INSERT INTO turns (id,session_id,job_id,sequence,state,start_reason,created_at,updated_at)
               VALUES ('turn-task','session-task','job-task',1,'running','initial',1,1);
             UPDATE jobs SET current_session_id='session-task', current_turn_id='turn-task' WHERE id='job-task';",
        )
        .await
        .unwrap();
        let read = |waiter: &'static str| {
            let orch = f.orch.clone();
            async move {
                orch.invalidate_node_check_status("job-a", "test-descendant-wait");
                let (snapshot, parked) =
                    node_checks_settlement_for_waiter(&orch, "job-a", None, waiter)
                        .await
                        .unwrap();
                (snapshot.settlement.is_settled(), parked)
            }
        };
        assert_eq!(
            read("job-grand").await,
            (false, false),
            "the node is running"
        );

        f.db.execute(
            "UPDATE turns SET state='yielded', yield_reason='permission' WHERE id='turn-a'",
            (),
        )
        .await
        .unwrap();
        assert_eq!(
            read("job-grand").await,
            (false, false),
            "parked on an approval, the node resumes without its task"
        );

        f.db.execute(
            "UPDATE turns SET yield_reason='dependency_wait' WHERE id='turn-a'",
            (),
        )
        .await
        .unwrap();
        assert_eq!(read("job-task").await, (true, true), "parked on the task");
        assert_eq!(
            read("job-grand").await,
            (false, false),
            "the task is running, so it can return without its own task"
        );
        f.db.execute(
            "UPDATE turns SET state='yielded', yield_reason='dependency_wait' WHERE id='turn-task'",
            (),
        )
        .await
        .unwrap();
        spawn("pkt-grand-bg", "job-task", "turn-task", "job-grand", true).await;
        assert_eq!(
            read("job-grand").await,
            (false, false),
            "a background hop: the task returns without its grandchild"
        );
        spawn("pkt-grand", "job-task", "turn-task", "job-grand", false).await;
        assert_eq!(
            read("job-grand").await,
            (true, true),
            "every hop is a live blocking dependency"
        );
        assert_eq!(
            read("job-a").await,
            (false, false),
            "the node is not parked on itself"
        );
        let stranger =
            crate::execution::checks_settlement::node_checks_settlement(&f.orch, "job-a", None)
                .await
                .unwrap();
        assert!(
            matches!(stranger.settlement, Settlement::Moving(_)),
            "a waiter the node does not wait on still waits for its turn"
        );
        let descendant = Record {
            id: "wait-descendant".into(),
            job_id: "job-grand".into(),
            ..record(Condition::Checks {
                uri: target.uri.clone(),
                job_id: "job-a".into(),
                suite: Some("validate".into()),
                own: false,
            })
        };
        let answer = tokio::time::timeout(
            std::time::Duration::from_secs(5),
            trigger(f.orch.clone(), f.db.clone(), descendant),
        )
        .await
        .expect("the descendant's first poll answers")
        .unwrap();
        let answer: serde_json::Value = serde_json::from_str(&answer).unwrap();
        assert_eq!(answer["verdict"], "passed", "{answer}");
        assert!(
            answer["targetTurn"]
                .as_str()
                .is_some_and(|why| why.contains("parked on the sub-agent task")),
            "{answer}"
        );
    }

    #[tokio::test]
    async fn a_same_key_manual_run_cannot_displace_the_write_verdict_at_its_head() {
        let Some(bin) = jj_bin() else { return };
        let mut f = Fixture::new("validate").await;
        f.orch.jj_binary_path = bin.clone();
        let yaml = "command: echo ok\nwhen: write\ntree: impact\nbaseRelative: true\nimpact: [input.txt]\nexecutor: {requiredToolchains: [bun]}\n";
        f.checks = HashMap::from([("validate".into(), serde_yaml::from_str(yaml).unwrap())]);
        let repo = f.root.path().join("repo");
        std::fs::create_dir_all(repo.join(".cairn")).unwrap();
        init_project(&repo);
        let config = yaml
            .lines()
            .map(|line| format!("    {line}\n"))
            .collect::<String>();
        std::fs::write(
            repo.join(".cairn/config.yaml"),
            format!("checks:\n  validate:\n{config}"),
        )
        .unwrap();
        std::fs::write(repo.join("input.txt"), "base").unwrap();
        git(&repo, &["add", "-A"]);
        git(&repo, &["commit", "-qm", "contract"]);
        let base = git_stdout(&repo, &["rev-parse", "HEAD"]);
        git(&repo, &["checkout", "-qb", "review-branch"]);
        std::fs::write(repo.join("input.txt"), "head").unwrap();
        git(&repo, &["commit", "-qam", "the judged change"]);
        let head = git_stdout(&repo, &["rev-parse", "HEAD"]);

        git(&repo, &["checkout", "-qb", "landing", &base]);
        std::fs::write(repo.join("unrelated.txt"), "other change").unwrap();
        git(&repo, &["add", "-A"]);
        git(&repo, &["commit", "-qm", "the target advanced"]);
        let target = git_stdout(&repo, &["rev-parse", "HEAD"]);
        git(&repo, &["cherry-pick", &head]);
        let landed = git_stdout(&repo, &["rev-parse", "HEAD"]);
        f.db.execute(
            "UPDATE projects SET repo_path=?1,default_branch='main' WHERE id='project-a'",
            (repo.to_string_lossy().into_owned(),),
        )
        .await
        .unwrap();
        crate::projects::library_trust::trust_for_test(&f.db, "project-a").await;
        f.db.execute_script(
            "INSERT INTO issues(id,project_id,number,title,status,created_at,updated_at)
               VALUES('issue-a','project-a',1,'I','active',1,1);
             INSERT INTO executions(id,recipe_id,issue_id,project_id,status,started_at,seq)
               VALUES('exec-a','r','issue-a','project-a','running',1,1);
             INSERT INTO jobs(id,project_id,issue_id,execution_id,status,node_name,uri_segment,branch,base_branch,created_at,updated_at)
               VALUES('job-a','project-a','issue-a','exec-a','running','builder','builder','review-branch','main',1,1);",
        ).await.unwrap();

        f.tools = cairn_checkenv::expected_toolchain_identity_in(&repo);
        let jj = cairn_core_base::jj::environment(&bin, &f.orch.config_dir);
        let store =
            cairn_core_base::jj::coordinate_repository(&jj, &f.orch.config_dir, &repo).unwrap();
        let judged = captured_keys(&f, &jj, &store, &head, &base);
        let carried = captured_keys(&f, &jj, &store, &landed, &target);
        assert_eq!(judged.input_hashes, carried.input_hashes);
        assert_ne!(judged.tree_hash, carried.tree_hash);
        f.observe_at_cadence(&judged, true, "write-pass", "write");
        for (passed, id) in [(true, "manual-pass"), (false, "manual-fail")] {
            let expected = std::mem::replace(&mut f.tools, "rustc=foreign;bun=foreign".into());
            f.observe_at_cadence(&carried, passed, id, "manual");
            f.tools = expected;
            let cached = f.db.query_one(
                "SELECT source_observation_id FROM check_result_cache WHERE check_name='validate'",
                (),
                |row| row.text(0),
            ).await.unwrap();
            assert_eq!(cached, id);
            f.orch
                .invalidate_node_check_status("job-a", "test-same-key-overwrite");
            let statuses = node_check_statuses_at_head(&f.orch, "job-a", &head)
                .await
                .unwrap();
            let settlement =
                crate::execution::checks_settlement::node_checks_settlement(&f.orch, "job-a", None)
                    .await
                    .unwrap();
            let snapshot = crate::merge_requests::lane_snapshot::lane_snapshot_for_test(
                &f.orch, &f.db, "job-a", &head, &landed,
            )
            .await;
            for projected in [&statuses, &settlement.statuses] {
                assert_eq!(projected.len(), 1);
                assert_eq!(projected[0].state, NodeCheckState::Passed);
                assert_eq!(projected[0].observation_id.as_deref(), Some("write-pass"));
            }
            assert_eq!(snapshot["unverified"], serde_json::json!([]));
            assert_eq!(snapshot["systematicChecks"][0]["state"], "passed");
            assert_eq!(
                snapshot["systematicChecks"][0]["observation"]["id"],
                "write-pass"
            );
        }

        let mut different_inputs = judged.clone();
        different_inputs
            .input_hashes
            .insert("validate".into(), "another-key".into());
        f.observe_at_cadence(&different_inputs, true, "different-key-pass", "write");
        f.orch
            .invalidate_node_check_status("job-a", "test-alias-key-mismatch");
        let status = node_check_statuses_at_head(&f.orch, "job-a", &head)
            .await
            .unwrap();
        assert_eq!(status[0].state, NodeCheckState::Pending);
        assert!(status[0].observation_id.is_none());
        let snapshot = crate::merge_requests::lane_snapshot::lane_snapshot_for_test(
            &f.orch, &f.db, "job-a", &head, &landed,
        )
        .await;
        assert_eq!(
            snapshot["systematicChecks"][0]["noVerdict"]["reason"],
            "neverRan"
        );
        assert_eq!(snapshot["unverified"], serde_json::json!(["validate"]));

        f.observation_platform = "plan9".into();
        f.observe_at_cadence(&judged, true, "foreign-platform-pass", "write");
        for cache_present in [true, false] {
            if !cache_present {
                f.db.execute(
                    "DELETE FROM check_result_cache WHERE source_observation_id='foreign-platform-pass'",
                    (),
                ).await.unwrap();
            }
            let status = node_check_statuses_at_head(&f.orch, "job-a", &head)
                .await
                .unwrap();
            assert_eq!(status[0].state, NodeCheckState::Pending);
            assert!(status[0].observation_id.is_none());
        }
    }

    #[tokio::test]
    async fn a_waiter_reads_the_planned_head_after_a_squash_landing_moved_the_branch() {
        let Some(bin) = jj_bin() else { return };
        let mut f = Fixture::new("lint-a").await;
        f.orch.jj_binary_path = bin.clone();
        let repo = f.root.path().join("repo");
        for dir in [".cairn", "src", "docs"] {
            std::fs::create_dir_all(repo.join(dir)).unwrap();
        }
        init_project(&repo);
        let mut config = "checks:\n".to_string();
        f.checks.clear();
        for (name, impact) in [
            ("lint-a", "src/**"),
            ("tests-b", "src/**"),
            ("docs-c", "docs/**"),
        ] {
            let yaml = format!(
                "command: bun run {name}\nwhen: review\npolicy: advisory\nimpact: ['{impact}']\nexecutor: {{requiredToolchains: [bun]}}\n"
            );
            f.checks
                .insert(name.into(), serde_yaml::from_str(&yaml).unwrap());
            config.push_str(&format!("  {name}:\n"));
            for line in yaml.lines() {
                config.push_str(&format!("    {line}\n"));
            }
        }
        std::fs::write(repo.join(".cairn/config.yaml"), config).unwrap();
        std::fs::write(repo.join("src/lib.txt"), "one").unwrap();
        std::fs::write(repo.join("docs/guide.txt"), "guide").unwrap();
        git(&repo, &["add", "-A"]);
        git(&repo, &["commit", "-qm", "contract"]);
        let base = git_stdout(&repo, &["rev-parse", "HEAD"]);
        git(&repo, &["checkout", "-qb", "review-branch"]);
        std::fs::write(repo.join("src/lib.txt"), "two").unwrap();
        git(&repo, &["add", "-A"]);
        git(&repo, &["commit", "-qm", "the judged change"]);
        let head = git_stdout(&repo, &["rev-parse", "HEAD"]);

        let recipe = serde_json::json!({
            "recipe": {
                "id": "r", "name": "Recipe", "description": null, "trigger": "manual",
                "nodes": [{"id": "builder", "nodeType": "agent", "name": "Builder", "position": {"x": 0.0, "y": 0.0}}],
                "edges": []
            },
            "agents": {}, "skills": {},
            "triggerContext": {"issueId": "issue-a", "projectId": "project-a", "triggerType": "manual"},
            "createdAt": 1
        })
        .to_string();
        f.db.execute(
            "UPDATE projects SET repo_path=?1 WHERE id='project-a'",
            (repo.to_string_lossy().into_owned(),),
        )
        .await
        .unwrap();
        crate::projects::library_trust::trust_for_test(&f.db, "project-a").await;
        f.db.execute(
            "INSERT INTO issues(id,project_id,number,title,status,created_at,updated_at)
               VALUES('issue-a','project-a',1,'I','active',1,1)",
            (),
        )
        .await
        .unwrap();
        f.db.execute(
            "INSERT INTO executions(id,recipe_id,issue_id,project_id,status,snapshot,started_at,seq)
               VALUES('exec-a','r','issue-a','project-a','running',?1,1,1)",
            (recipe,),
        )
        .await
        .unwrap();
        f.db.execute_script(
            "INSERT INTO jobs(id,project_id,issue_id,execution_id,recipe_node_id,status,node_name,uri_segment,branch,base_branch,created_at,updated_at)
               VALUES('job-a','project-a','issue-a','exec-a','builder','complete','builder','builder','review-branch','main',1,1);",
        )
        .await
        .unwrap();

        f.tools = cairn_checkenv::expected_toolchain_identity_in(&repo);
        let jj = cairn_core_base::jj::environment(&bin, &f.orch.config_dir);
        let store =
            cairn_core_base::jj::coordinate_repository(&jj, &f.orch.config_dir, &repo).unwrap();
        let judged = captured_keys(&f, &jj, &store, &head, &base);
        let plan = WavePlan {
            changed_paths: None,
            base_lint: None,
            capture: None,
            governing_revision: None,
            head: head.clone(),
            base: base.clone(),
            tree_hash: judged.tree_hash.clone(),
            checks: f.checks.clone(),
            applicable_names: HashSet::from(["lint-a".into(), "tests-b".into()]),
            whole_suite_hashes: Default::default(),
            input_hashes: judged.input_hashes.clone(),
            expected_toolchain: judged.expected_toolchain.clone(),
            unsupported: BTreeMap::new(),
        };
        f.db.execute(
            "INSERT INTO turn_end_check_attempts(id,job_id,state,reason,sealed_commit,plan_json,created_at,updated_at)
               VALUES('wave-1','job-a','completed','check wave completed',?1,?2,1,1)",
            (head.clone(), serde_json::to_string(&plan).unwrap()),
        )
        .await
        .unwrap();
        f.name = "lint-a".into();
        f.observe(&judged, true, "lint-a-pass");

        git(&repo, &["checkout", "-q", "main"]);
        git(&repo, &["merge", "-q", "--squash", "review-branch"]);
        git(&repo, &["commit", "-qm", "squash of the judged change"]);
        let landed = git_stdout(&repo, &["rev-parse", "HEAD"]);
        git(&repo, &["update-ref", "refs/heads/review-branch", &landed]);
        cairn_core_base::jj::import_git(&jj, &store).unwrap();
        assert_ne!(landed, head);
        assert_eq!(
            cairn_vcs::resolve_coordinate(&store, "review-branch")
                .await
                .unwrap(),
            landed,
            "the landing moved the node's branch"
        );
        f.orch.invalidate_node_check_status("job-a", "test-landing");

        let snapshot =
            crate::execution::checks_settlement::node_checks_settlement(&f.orch, "job-a", None)
                .await
                .unwrap();
        let state = |name: &str| {
            snapshot
                .statuses
                .iter()
                .find(|status| status.name == name)
                .unwrap_or_else(|| panic!("{name} is a lane: {:?}", snapshot.statuses))
                .state
        };
        assert_eq!(
            state("lint-a"),
            NodeCheckState::Passed,
            "{:?}",
            snapshot.lane_account(None).lines
        );
        assert_eq!(
            state("tests-b"),
            NodeCheckState::Pending,
            "{:?}",
            snapshot.lane_account(None).lines
        );
        assert_eq!(
            state("docs-c"),
            NodeCheckState::NotApplicable,
            "{:?}",
            snapshot.lane_account(None).lines
        );
        assert_eq!(
            snapshot.verdict(),
            "incomplete",
            "{:?}",
            snapshot.lane_account(None).lines
        );
    }

    #[tokio::test]
    async fn a_request_carried_heads_verdicts_survive_a_fast_forward_landing() {
        let Some(bin) = jj_bin() else { return };
        let mut f = Fixture::new("tests-a").await;
        f.orch.jj_binary_path = bin.clone();
        let repo = f.root.path().join("repo");
        for dir in [".cairn", "src", "docs"] {
            std::fs::create_dir_all(repo.join(dir)).unwrap();
        }
        init_project(&repo);
        let mut config = "checks:\n".to_string();
        f.checks.clear();
        for (name, impact) in [
            ("tests-a", "src/**"),
            ("fmt-b", "src/**"),
            ("docs-c", "docs/**"),
        ] {
            let yaml = format!(
                "command: bun run {name}\nwhen: review\npolicy: advisory\nbaseRelative: true\nimpact: ['{impact}']\nexecutor: {{requiredToolchains: [bun]}}\n"
            );
            f.checks
                .insert(name.into(), serde_yaml::from_str(&yaml).unwrap());
            config.push_str(&format!("  {name}:\n"));
            for line in yaml.lines() {
                config.push_str(&format!("    {line}\n"));
            }
        }
        std::fs::write(repo.join(".cairn/config.yaml"), config).unwrap();
        std::fs::write(repo.join("src/lib.txt"), "one").unwrap();
        std::fs::write(repo.join("docs/guide.txt"), "guide").unwrap();
        git(&repo, &["add", "-A"]);
        git(&repo, &["commit", "-qm", "contract"]);
        let base = git_stdout(&repo, &["rev-parse", "HEAD"]);
        git(&repo, &["checkout", "-qb", "review-branch"]);
        std::fs::write(repo.join("src/lib.txt"), "two").unwrap();
        git(&repo, &["commit", "-qam", "the carried change"]);
        let head = git_stdout(&repo, &["rev-parse", "HEAD"]);
        f.db.execute(
            "UPDATE projects SET repo_path=?1,default_branch='main' WHERE id='project-a'",
            (repo.to_string_lossy().into_owned(),),
        )
        .await
        .unwrap();
        crate::projects::library_trust::trust_for_test(&f.db, "project-a").await;
        f.db.execute_script(
            "INSERT INTO issues(id,project_id,number,title,status,created_at,updated_at)
               VALUES('issue-a','project-a',1,'I','active',1,1);
             INSERT INTO executions(id,recipe_id,issue_id,project_id,status,started_at,seq)
               VALUES('exec-a','r','issue-a','project-a','running',1,1);
             INSERT INTO jobs(id,project_id,issue_id,execution_id,status,node_name,uri_segment,branch,base_branch,created_at,updated_at)
               VALUES('job-a','project-a','issue-a','exec-a','complete','builder','builder','review-branch','main',1,1);",
        ).await.unwrap();

        f.tools = cairn_checkenv::expected_toolchain_identity_in(&repo);
        let jj = cairn_core_base::jj::environment(&bin, &f.orch.config_dir);
        let store =
            cairn_core_base::jj::coordinate_repository(&jj, &f.orch.config_dir, &repo).unwrap();
        let requested = captured_keys(&f, &jj, &store, &head, &base);
        for (name, passed, id) in [
            ("tests-a", false, "request-red"),
            ("fmt-b", true, "request-green"),
        ] {
            f.name = name.into();
            f.observe_at_cadence(&requested, passed, id, "manual");
        }

        git(&repo, &["update-ref", "refs/heads/main", &head]);
        cairn_core_base::jj::import_git(&jj, &store).unwrap();

        async fn read(
            f: &Fixture,
            head: &str,
            reason: &'static str,
        ) -> (
            Vec<NodeCheckStatus>,
            Vec<NodeCheckStatus>,
            serde_json::Value,
        ) {
            f.orch.invalidate_node_check_status("job-a", reason);
            let at_head = node_check_statuses_at_head(&f.orch, "job-a", head)
                .await
                .unwrap();
            let settled =
                crate::execution::checks_settlement::node_checks_settlement(&f.orch, "job-a", None)
                    .await
                    .unwrap()
                    .statuses;
            let snapshot = crate::merge_requests::lane_snapshot::lane_snapshot_for_test(
                &f.orch, &f.db, "job-a", head, head,
            )
            .await;
            (at_head, settled, snapshot)
        }
        let lane = |statuses: &[NodeCheckStatus], name: &str| {
            let status = statuses.iter().find(|status| status.name == name).unwrap();
            (status.state, status.observation_id.clone())
        };

        let (at_head, _, snapshot) = read(&f, &head, "test-unprepared").await;
        assert_eq!(lane(&at_head, "tests-a"), (NodeCheckState::Pending, None));
        assert_ne!(lane(&at_head, "docs-c").0, NodeCheckState::NotApplicable);
        assert_eq!(
            snapshot["unverified"],
            serde_json::json!(["docs-c", "fmt-b", "tests-a"]),
            "with no recorded base the landed head is measured from itself"
        );

        f.db.execute(
            "INSERT INTO branch_advance_acceptances(id,project_id,store_path,branch,head_before,head_after,base_branch,base_commit,captured_operation,dropped_commits_json,inherited_drops_json,status,created_at)
               VALUES('carry-1','project-a','store','review-branch','earlier',?1,'main',?2,'op','[]','[]','accepted',1)",
            (head.clone(), base.clone()),
        )
        .await
        .unwrap();
        let (at_head, settled, snapshot) = read(&f, &head, "test-prepared").await;
        for statuses in [&at_head, &settled] {
            assert_eq!(
                lane(statuses, "tests-a"),
                (NodeCheckState::Failed, Some("request-red".into()))
            );
            assert_eq!(
                lane(statuses, "fmt-b"),
                (NodeCheckState::Passed, Some("request-green".into()))
            );
            assert_eq!(lane(statuses, "docs-c").0, NodeCheckState::NotApplicable);
        }
        assert_eq!(snapshot["unverified"], serde_json::json!([]));
        let lanes = snapshot["systematicChecks"].as_array().unwrap();
        let at = |name: &str| lanes.iter().find(|lane| lane["name"] == name).unwrap();
        assert_eq!(at("tests-a")["state"], "failed");
        assert_eq!(at("tests-a")["observation"]["id"], "request-red");
        assert_eq!(at("fmt-b")["state"], "passed");
        assert_eq!(at("fmt-b")["observation"]["id"], "request-green");
        assert_eq!(at("docs-c")["state"], "notApplicable");
    }

    #[tokio::test]
    async fn a_recorded_plan_reads_a_whole_suite_green_for_its_scoped_lane() {
        let mut f = Fixture::new("tests-a").await;
        f.results_json = r#"{"parser":"vitest","complete":true,"selection":"full","passed":2,"failed":0,"skipped":0,"failures":[]}"#.into();
        let keys = |input: &str| OwnedHeadVerdictKeys {
            base_lint: None,
            tree_hash: "tree-h".into(),
            input_hashes: HashMap::from([("tests-a".to_string(), input.to_string())]),
            job_id: "job-a".into(),
            commit_sha: "head-h".into(),
            base_commit: Some("base".into()),
            earlier_builds: Vec::new(),
            governing_revision: ConfigRevision::InTreeCommit("head-h".into()),
            expected_toolchain: f.tools.clone(),
        };
        f.observe_at_cadence(&keys("ih-full"), true, "request-full", "manual");
        let recorded = |whole_suite_hashes: HashMap<String, String>| {
            let plan = WavePlan {
                head: "head-h".into(),
                governing_revision: Some(ConfigRevision::InTreeCommit("head-h".into())),
                base: "base".into(),
                tree_hash: "tree-h".into(),
                checks: f.checks.clone(),
                applicable_names: HashSet::from(["tests-a".to_string()]),
                input_hashes: HashMap::from([("tests-a".to_string(), "ih-scoped".to_string())]),
                whole_suite_hashes,
                expected_toolchain: f.tools.clone(),
                unsupported: BTreeMap::new(),
                capture: None,
                base_lint: None,
                changed_paths: None,
            };
            Arc::new(
                serde_json::from_str::<WavePlan>(&serde_json::to_string(&plan).unwrap()).unwrap(),
            )
        };
        let db = &f.db;
        let read = |plan: Arc<WavePlan>| async move {
            plan_verdict_rows(db, "project-a", "job-a", &plan)
                .await
                .into_iter()
                .map(|lane| (lane.row.input_hash, lane.row.passed))
                .collect::<Vec<_>>()
        };
        assert_eq!(
            read(recorded(HashMap::from([(
                "tests-a".to_string(),
                "ih-full".to_string()
            )])))
            .await,
            vec![("ih-full".to_string(), true)]
        );
        assert!(
            read(recorded(HashMap::new())).await.is_empty(),
            "a plan recorded without whole-suite keys reads only its lane keys"
        );
    }

    #[tokio::test]
    async fn a_carried_heads_whole_suite_green_answers_its_scoped_lane() {
        let Some(bin) = jj_bin() else { return };
        let mut f = Fixture::new("tests-a").await;
        f.orch.jj_binary_path = bin.clone();
        let repo = f.root.path().join("repo");
        for dir in [".cairn", "src"] {
            std::fs::create_dir_all(repo.join(dir)).unwrap();
        }
        init_project(&repo);
        let yaml = "command: bun run tests-a:scoped\nfullCommand: bun run tests-a\nwhen: review\npolicy: advisory\nbaseRelative: true\nimpact: ['src/**']\nexecutor: {requiredToolchains: [bun]}\n";
        f.checks = HashMap::from([("tests-a".into(), serde_yaml::from_str(yaml).unwrap())]);
        let mut config = "checks:\n  tests-a:\n".to_string();
        for line in yaml.lines() {
            config.push_str(&format!("    {line}\n"));
        }
        std::fs::write(repo.join(".cairn/config.yaml"), config).unwrap();
        std::fs::write(repo.join("src/lib.txt"), "one").unwrap();
        git(&repo, &["add", "-A"]);
        git(&repo, &["commit", "-qm", "contract"]);
        let base = git_stdout(&repo, &["rev-parse", "HEAD"]);
        git(&repo, &["checkout", "-qb", "review-branch"]);
        std::fs::write(repo.join("src/lib.txt"), "two").unwrap();
        git(&repo, &["commit", "-qam", "the carried change"]);
        let head = git_stdout(&repo, &["rev-parse", "HEAD"]);
        f.db.execute(
            "UPDATE projects SET repo_path=?1,default_branch='main' WHERE id='project-a'",
            (repo.to_string_lossy().into_owned(),),
        )
        .await
        .unwrap();
        crate::projects::library_trust::trust_for_test(&f.db, "project-a").await;
        f.db.execute_script(
            "INSERT INTO issues(id,project_id,number,title,status,created_at,updated_at)
               VALUES('issue-a','project-a',1,'I','active',1,1);
             INSERT INTO executions(id,recipe_id,issue_id,project_id,status,started_at,seq)
               VALUES('exec-a','r','issue-a','project-a','running',1,1);
             INSERT INTO jobs(id,project_id,issue_id,execution_id,status,node_name,uri_segment,branch,base_branch,created_at,updated_at)
               VALUES('job-a','project-a','issue-a','exec-a','complete','builder','builder','review-branch','main',1,1);",
        ).await.unwrap();
        f.db.execute(
            "INSERT INTO branch_advance_acceptances(id,project_id,store_path,branch,head_before,head_after,base_branch,base_commit,captured_operation,dropped_commits_json,inherited_drops_json,status,created_at)
               VALUES('carry-1','project-a','store','review-branch','earlier',?1,'main',?2,'op','[]','[]','accepted',1)",
            (head.clone(), base.clone()),
        )
        .await
        .unwrap();

        f.tools = cairn_checkenv::expected_toolchain_identity_in(&repo);
        let jj = cairn_core_base::jj::environment(&bin, &f.orch.config_dir);
        let store =
            cairn_core_base::jj::coordinate_repository(&jj, &f.orch.config_dir, &repo).unwrap();
        let lane = captured_keys(&f, &jj, &store, &head, &base);
        let whole_suite = captured_whole_suite_keys(&f, &jj, &store, &head, &base);
        assert_ne!(
            lane.input_hashes["tests-a"], whole_suite.input_hashes["tests-a"],
            "the whole suite and the scoped lane are different evaluations"
        );

        async fn read(
            f: &Fixture,
            head: &str,
            reason: &'static str,
        ) -> (
            Option<(NodeCheckState, Option<String>)>,
            Option<(NodeCheckState, Option<String>)>,
            serde_json::Value,
        ) {
            f.orch.invalidate_node_check_status("job-a", reason);
            let lane = |statuses: Vec<NodeCheckStatus>| {
                statuses
                    .into_iter()
                    .find(|status| status.name == "tests-a")
                    .map(|status| (status.state, status.observation_id))
            };
            let at_head = node_check_statuses_at_head(&f.orch, "job-a", head)
                .await
                .unwrap();
            let settled =
                crate::execution::checks_settlement::node_checks_settlement(&f.orch, "job-a", None)
                    .await
                    .unwrap()
                    .statuses;
            let snapshot = crate::merge_requests::lane_snapshot::lane_snapshot_for_test(
                &f.orch, &f.db, "job-a", head, head,
            )
            .await;
            (lane(at_head), lane(settled), snapshot)
        }

        f.results_json = r#"{"parser":"vitest","complete":true,"selection":"full","passed":0,"failed":3,"skipped":0,"failures":[]}"#.into();
        f.observe_at_cadence(&whole_suite, false, "request-full-red", "manual");
        let (at_head, settled, snapshot) = read(&f, &head, "test-full-red").await;
        for state in [at_head, settled] {
            let (state, observation) = state.unwrap();
            assert_ne!(state, NodeCheckState::Failed);
            assert_ne!(state, NodeCheckState::Passed);
            assert_eq!(observation, None);
        }
        assert_eq!(snapshot["unverified"], serde_json::json!(["tests-a"]));

        f.results_json = r#"{"parser":"vitest","complete":true,"selection":"full","passed":3,"failed":0,"skipped":0,"failures":[]}"#.into();
        f.observe_at_cadence(&whole_suite, true, "request-full", "manual");
        let (at_head, settled, snapshot) = read(&f, &head, "test-full-green").await;
        for state in [at_head, settled] {
            assert_eq!(
                state,
                Some((NodeCheckState::Passed, Some("request-full".into())))
            );
        }
        assert_eq!(snapshot["unverified"], serde_json::json!([]));
        let lanes = snapshot["systematicChecks"].as_array().unwrap();
        let tests_a = lanes.iter().find(|lane| lane["name"] == "tests-a").unwrap();
        assert_eq!(tests_a["state"], "passed");
        assert_eq!(tests_a["observation"]["id"], "request-full");
        assert!(tests_a
            .get("noVerdict")
            .is_none_or(serde_json::Value::is_null));

        f.results_json = r#"{"parser":"vitest","complete":true,"selection":"filtered","passed":2,"failed":1,"skipped":0,"failures":[]}"#.into();
        f.observe_at_cadence(&lane, false, "lane-red", "review");
        let (at_head, _, _) = read(&f, &head, "test-own-red").await;
        assert_eq!(
            at_head,
            Some((NodeCheckState::Failed, Some("lane-red".into()))),
            "the lane's own answer is never displaced by the whole suite's"
        );
    }

    #[tokio::test]
    async fn a_retired_reading_lists_only_the_lanes_its_last_wave_planned() {
        let Some(bin) = jj_bin() else { return };
        let config = "checks:\n\
            \x20 rust-lint:\n    command: bun run check:rust\n    executor: {requiredToolchains: [bun]}\n    when: review\n    policy: advisory\n    impact: ['src-tauri/**/*.rs']\n\
            \x20 rust-fmt:\n    command: bun run fmt:check\n    executor: {requiredToolchains: [bun]}\n    when: write\n    policy: advisory\n    impact: ['src-tauri/**/*.rs']\n\
            \x20 docs-lint:\n    command: bun run docs:lint\n    executor: {requiredToolchains: [bun]}\n    when: write\n    policy: advisory\n    impact: ['docs/**']\n\
            \x20 docs-fmt:\n    command: bun run docs:fmt\n    executor: {requiredToolchains: [bun]}\n    when: write\n    policy: advisory\n    impact: ['docs/**']\n";
        let mut f = Fixture::new("rust-lint").await;
        f.orch.jj_binary_path = bin.clone();
        f.checks = crate::config::project_settings::parse_project_settings(config)
            .unwrap()
            .0
            .checks
            .unwrap();

        let repo = f.root.path().join("repo");
        for dir in [".cairn", "src-tauri/core", "docs"] {
            std::fs::create_dir_all(repo.join(dir)).unwrap();
        }
        init_project(&repo);
        std::fs::write(repo.join(".cairn/config.yaml"), config).unwrap();
        std::fs::write(repo.join("src-tauri/core/lib.rs"), "fn one() {}\n").unwrap();
        std::fs::write(repo.join("docs/guide.md"), "guide\n").unwrap();
        git(&repo, &["add", "-A"]);
        git(&repo, &["commit", "-qm", "contract"]);
        let base = git_stdout(&repo, &["rev-parse", "HEAD"]);
        git(&repo, &["checkout", "-qb", "review-branch"]);
        std::fs::write(repo.join("src-tauri/core/lib.rs"), "fn two() {}\n").unwrap();
        git(&repo, &["add", "-A"]);
        git(&repo, &["commit", "-qm", "the judged change"]);
        let head = git_stdout(&repo, &["rev-parse", "HEAD"]);

        f.db.execute(
            "UPDATE projects SET repo_path=?1 WHERE id='project-a'",
            (repo.to_string_lossy().into_owned(),),
        )
        .await
        .unwrap();
        crate::projects::library_trust::trust_for_test(&f.db, "project-a").await;
        f.db.execute_script(
            "INSERT INTO issues(id,project_id,number,title,status,created_at,updated_at)
               VALUES('issue-a','project-a',1,'I','merged',1,1);
             INSERT INTO executions(id,recipe_id,issue_id,project_id,status,snapshot,started_at,seq)
               VALUES('exec-a','r','issue-a','project-a','completed','{}',1,1);
             INSERT INTO jobs(id,project_id,issue_id,execution_id,recipe_node_id,status,node_name,uri_segment,branch,base_branch,created_at,updated_at)
               VALUES('job-a','project-a','issue-a','exec-a','builder','complete','builder','builder','review-branch','main',1,1);",
        )
        .await
        .unwrap();

        f.tools = cairn_checkenv::expected_toolchain_identity_in(&repo);
        let jj = cairn_core_base::jj::environment(&bin, &f.orch.config_dir);
        let store =
            cairn_core_base::jj::coordinate_repository(&jj, &f.orch.config_dir, &repo).unwrap();
        let judged = captured_keys(&f, &jj, &store, &head, &base);
        let plan = WavePlan {
            changed_paths: None,
            base_lint: None,
            capture: None,
            governing_revision: None,
            head: head.clone(),
            base: base.clone(),
            tree_hash: judged.tree_hash.clone(),
            checks: f.checks.clone(),
            applicable_names: HashSet::from(["rust-lint".into(), "rust-fmt".into()]),
            whole_suite_hashes: Default::default(),
            input_hashes: judged.input_hashes.clone(),
            expected_toolchain: judged.expected_toolchain.clone(),
            unsupported: BTreeMap::new(),
        };
        f.db.execute(
            "INSERT INTO turn_end_check_attempts(id,job_id,state,reason,sealed_commit,plan_json,created_at,updated_at)
               VALUES('wave-1','job-a','failed','the issue resolved',?1,?2,1,1)",
            (head.clone(), serde_json::to_string(&plan).unwrap()),
        )
        .await
        .unwrap();
        f.observe(&judged, true, "rust-lint-pass");
        f.name = "docs-fmt".into();
        f.observe(&judged, false, "docs-fmt-fail");

        git(&repo, &["checkout", "-q", "main"]);
        std::fs::write(
            repo.join(".cairn/config.yaml"),
            "checks:\n  new-lane:\n    command: true\n    when: write\n",
        )
        .unwrap();
        git(&repo, &["commit", "-qam", "later config"]);

        let mut stale = test_status(
            "rust-fmt",
            "advisory",
            "write",
            NodeCheckState::NotApplicable,
        );
        stale.job_id = "job-a".to_string();
        f.orch
            .node_check_status_cache
            .get_or_compute("job-a", || async { Some(vec![stale.clone()]) })
            .await
            .unwrap();

        let statuses = node_check_statuses(&f.orch, "job-a")
            .await
            .expect("a retired node with a recorded plan has lanes");
        let lanes: Vec<(&str, NodeCheckState)> = statuses
            .iter()
            .map(|status| (status.name.as_str(), status.state))
            .collect();
        assert_eq!(
            lanes,
            [
                ("docs-fmt", NodeCheckState::Failed),
                ("rust-fmt", NodeCheckState::Pending),
                ("rust-lint", NodeCheckState::Passed),
            ],
            "the planned lanes and every recorded verdict, nothing else"
        );

        let page = crate::execution::checks_turn_end::render_turn_end_checks_section(
            &f.orch,
            "job-a",
            crate::execution::checks_turn_end::PlacementDetail::Full,
        )
        .await
        .unwrap();
        assert!(
            page.contains("rust-fmt: no verdict recorded at this head"),
            "{page}"
        );
        assert!(page.contains("docs-fmt"), "{page}");

        let snapshot =
            crate::execution::checks_settlement::node_checks_settlement(&f.orch, "job-a", None)
                .await
                .unwrap();
        let wake = crate::orchestrator::wakes::format_checks_settled_message(
            "builder",
            "cairn://p/p/1/1/builder/checks",
            &snapshot,
        );
        assert!(
            wake.starts_with(
                "[Checks merged before settlement] `builder` \u{2014} failed \
                 (1 passed, 1 failed, 1 no verdict)."
            ),
            "{wake}"
        );
        assert!(
            wake.contains("- rust-fmt [no verdict recorded at this head]"),
            "{wake}"
        );
        assert!(wake.contains("- docs-fmt [failed]"), "{wake}");
        assert!(
            wake.contains("These lanes had no verdict: rust-fmt."),
            "{wake}"
        );
        for text in [&page, &wake] {
            for absent in ["docs-lint", "new-lane", "not applicable"] {
                assert!(!text.contains(absent), "{absent} in:\n{text}");
            }
        }
    }

    const RANGE_CONFIG: &str = "checks:\n  migrations:\n    command: bun run check:migrations\n    executor: {requiredToolchains: [bun]}\n    when: review\n    policy: gate\n    baseRelative: true\n    impact: [src-tauri/**]\n  lint:\n    command: bun run check:lint\n    executor: {requiredToolchains: [bun]}\n    when: review\n    policy: advisory\n    impact: [src/**]\n  rust-lint:\n    command: bun run check:rust\n    executor: {requiredToolchains: [bun]}\n    when: review\n    policy: advisory\n    impact: [src-tauri/**]\n";

    struct RangeFixture {
        f: Fixture,
        repo: std::path::PathBuf,
        store: std::path::PathBuf,
        jj: cairn_core_base::jj::JjEnv,
        head: String,
        base: String,
    }

    async fn range_fixture(config_on_base: bool) -> Option<RangeFixture> {
        let bin = jj_bin()?;
        let mut f = Fixture::new("migrations").await;
        f.orch.jj_binary_path = bin.clone();
        f.checks = crate::config::project_settings::parse_project_settings(RANGE_CONFIG)
            .unwrap()
            .0
            .checks
            .unwrap();
        let repo = f.root.path().join("repo");
        for dir in [".cairn", "src-tauri/turso_migrations", "src"] {
            std::fs::create_dir_all(repo.join(dir)).unwrap();
        }
        init_project(&repo);
        let sql = repo.join("src-tauri/turso_migrations/0291_shared.sql");
        std::fs::write(&sql, "original\n").unwrap();
        std::fs::write(repo.join("src/app.ts"), "export {};\n").unwrap();
        if config_on_base {
            std::fs::write(repo.join(".cairn/config.yaml"), RANGE_CONFIG).unwrap();
        }
        git(&repo, &["add", "-A"]);
        git(&repo, &["commit", "-qm", "base"]);
        let base = git_stdout(&repo, &["rev-parse", "HEAD"]);
        git(&repo, &["checkout", "-qb", "review-branch"]);
        std::fs::write(repo.join(".cairn/config.yaml"), RANGE_CONFIG).unwrap();
        std::fs::write(&sql, "branch\n").unwrap();
        git(&repo, &["add", "-A"]);
        git(&repo, &["commit", "-qm", "branch work"]);
        let head = git_stdout(&repo, &["rev-parse", "HEAD"]);
        f.db.execute(
            "UPDATE projects SET repo_path=?1,default_branch='main' WHERE id='project-a'",
            (repo.to_string_lossy().into_owned(),),
        )
        .await
        .unwrap();
        crate::projects::library_trust::trust_for_test(&f.db, "project-a").await;
        f.db.execute_script(
            "INSERT INTO issues(id,project_id,number,title,status,created_at,updated_at)
               VALUES('issue-a','project-a',1,'I','active',1,1);
             INSERT INTO executions(id,recipe_id,issue_id,project_id,status,started_at,seq)
               VALUES('exec-a','r','issue-a','project-a','running',1,1);
             INSERT INTO jobs(id,project_id,issue_id,execution_id,status,node_name,uri_segment,branch,base_branch,created_at,updated_at)
               VALUES('job-a','project-a','issue-a','exec-a','running','builder','builder','review-branch','main',1,1);",
        )
        .await
        .unwrap();
        f.tools = cairn_checkenv::expected_toolchain_identity_in(&repo);
        let jj = cairn_core_base::jj::environment(&bin, &f.orch.config_dir);
        cairn_core_base::jj::coordinate_repository(&jj, &f.orch.config_dir, &repo).unwrap();
        let store = cairn_core_base::jj::project_store_dir(&f.orch.config_dir, &repo);
        Some(RangeFixture {
            f,
            repo,
            store,
            jj,
            head,
            base,
        })
    }

    #[tokio::test]
    async fn an_unchanged_range_derives_its_keys_once_across_invalidations() {
        let Some(RangeFixture { f, store, .. }) = range_fixture(true).await else {
            return;
        };
        let first = node_check_statuses(&f.orch, "job-a").await.unwrap();
        let reads = cairn_core_base::jj::repository_reads(&store);
        assert!(reads > 0, "the first read derives the range from the store");
        for round in 0..5 {
            f.orch.invalidate_project_check_results("project-a");
            let again = node_check_statuses(&f.orch, "job-a").await.unwrap();
            assert_eq!(again, first, "round {round}");
            assert_eq!(
                cairn_core_base::jj::repository_reads(&store),
                reads,
                "round {round} re-derived an unchanged range from the store"
            );
        }
    }

    #[tokio::test]
    async fn a_new_verdict_at_an_unchanged_range_shows_without_rederiving() {
        let Some(RangeFixture {
            f,
            store,
            jj,
            head,
            base,
            ..
        }) = range_fixture(true).await
        else {
            return;
        };
        let keys = captured_keys(&f, &jj, &store, &head, &base);
        let lane = |statuses: &[NodeCheckStatus]| {
            statuses
                .iter()
                .find(|status| status.name == "migrations")
                .unwrap()
                .state
        };
        let warm = node_check_statuses(&f.orch, "job-a").await.unwrap();
        assert_eq!(lane(&warm), NodeCheckState::Pending);
        let reads = cairn_core_base::jj::repository_reads(&store);

        f.observe(&keys, true, "migrations-pass");
        f.orch.invalidate_project_check_results("project-a");
        let answered = node_check_statuses(&f.orch, "job-a").await.unwrap();
        assert_eq!(lane(&answered), NodeCheckState::Passed);
        assert_eq!(cairn_core_base::jj::repository_reads(&store), reads);
    }

    #[tokio::test]
    async fn a_recorded_verdict_shows_while_a_wave_holds_the_node_without_a_plan() {
        for turn_end in [false, true] {
            let Some(RangeFixture {
                f,
                store,
                jj,
                head,
                base,
                ..
            }) = range_fixture(true).await
            else {
                return;
            };
            let keys = captured_keys(&f, &jj, &store, &head, &base);
            let lane = |statuses: &[NodeCheckStatus]| {
                statuses
                    .iter()
                    .find(|status| status.name == "migrations")
                    .unwrap()
                    .clone()
            };
            let slot = if turn_end {
                Some(f.orch.try_begin_turn_end_checks("job-a", "wave-1").unwrap())
            } else {
                f.orch.begin_write_checks("job-a");
                None
            };
            assert!(f.orch.turn_end_check_runtime_status("job-a").is_none());

            let waiting = node_check_statuses(&f.orch, "job-a").await.unwrap();
            assert_eq!(lane(&waiting).state, NodeCheckState::Pending, "{turn_end}");

            f.observe(&keys, true, "migrations-pass");
            f.orch.invalidate_project_check_results("project-a");
            let answered = lane(&node_check_statuses(&f.orch, "job-a").await.unwrap());
            assert_eq!(answered.state, NodeCheckState::Passed, "{turn_end}");
            assert_eq!(
                answered.observation_id.as_deref(),
                Some("migrations-pass"),
                "{turn_end}"
            );

            match slot {
                Some(slot) => drop(slot),
                None => f.orch.end_write_checks("job-a"),
            }
        }
    }

    #[tokio::test]
    async fn a_landed_base_set_rejudges_lint_lanes_and_only_a_moved_head_rederives() {
        let Some(RangeFixture {
            f,
            repo,
            store,
            jj,
            base,
            ..
        }) = range_fixture(true).await
        else {
            return;
        };
        let cache = &f.orch.node_check_status_cache;
        let read = || async {
            f.orch.invalidate_project_check_results("project-a");
            let statuses = node_check_statuses(&f.orch, "job-a").await.unwrap();
            (statuses, cairn_core_base::jj::repository_reads(&store))
        };
        let state = |statuses: &[NodeCheckStatus], name: &str| {
            statuses
                .iter()
                .find(|status| status.name == name)
                .unwrap()
                .state
        };
        let (_, warm) = read().await;
        let [first] = cache.remembered_ranges().try_into().unwrap();
        let tree = first.tree_hash.clone().unwrap();

        let lanes = [
            (
                "lint",
                "eslint",
                "eslint|rule|src/app.ts|message",
                "eslint|rule|src-tauri/turso_migrations/0291_shared.sql|message",
            ),
            (
                "rust-lint",
                "rust-lint",
                "clippy|rule|src-tauri/a.rs|message",
                "clippy|rule|src-tauri/turso_migrations/0291_shared.sql|message",
            ),
        ];
        let lane = |statuses: &[NodeCheckStatus], name: &str| {
            statuses
                .iter()
                .find(|status| status.name == name)
                .unwrap()
                .clone()
        };
        let insert = |check: &str,
                      input_hash: &str,
                      tree_hash: &str,
                      document: serde_json::Value| {
            let db = f.db.clone();
            let (check, input_hash, tree_hash) = (
                check.to_string(),
                input_hash.to_string(),
                tree_hash.to_string(),
            );
            async move {
                db.execute(
                    "INSERT INTO check_result_cache(project_id, tree_hash, input_hash, check_name,
                             exit_code, passed, output_tail, duration_ms, ran_at, target_results_json,
                             verdict_platform)
                         VALUES ('project-a', ?1, ?2, ?3, 0, 1, '', 1, 1, ?4, ?5)",
                    (
                        tree_hash,
                        input_hash,
                        check,
                        document.to_string(),
                        crate::execution::check_identity::gating_platform().to_string(),
                    ),
                )
                .await
                .unwrap();
            }
        };
        for (name, parser, finding, in_diff) in lanes {
            insert(
                name,
                &first.input_hashes[name],
                &tree,
                serde_json::json!({
                    "schemaVersion": 1, "parser": parser, "complete": true, "selection": "unknown",
                    "passed": 0, "failed": 0, "skipped": 0, "failures": [],
                    "unverified": "no baseline for main",
                    "lintFindings": { "tree": [finding, in_diff], "baseline": {
                        "base": "main", "commit": base, "tree": "base-tree",
                        "inputHash": format!("base-{name}"), "missing": "no recorded finding set"
                    } }
                }),
            )
            .await;
        }
        let (unjudged, reads) = read().await;
        assert_eq!(reads, warm);
        for (name, ..) in lanes {
            assert_eq!(state(&unjudged, name), NodeCheckState::Unverified, "{name}");
            let findings = lane(&unjudged, name).lint_findings.expect(name);
            assert_eq!(
                (findings.total, findings.in_branch_diff),
                (2, Some(1)),
                "{name}"
            );
            assert!(findings.shown[0].in_branch_diff, "{name}");
            assert_eq!(
                findings.shown[0].file,
                "src-tauri/turso_migrations/0291_shared.sql"
            );
            assert!(!findings.shown[1].in_branch_diff, "{name}");
        }

        for (name, parser, finding, in_diff) in lanes {
            let set: &[&str] = if name == "lint" {
                &[finding, in_diff]
            } else {
                &[in_diff]
            };
            insert(
                name,
                &format!("base-{name}"),
                "base-tree",
                serde_json::json!({
                    "schemaVersion": 1, "parser": parser, "complete": true, "selection": "unknown",
                    "passed": 0, "failed": 0, "skipped": 0, "failures": [],
                    "lintFindings": { "tree": set }
                }),
            )
            .await;
        }
        let (judged, landed) = read().await;
        assert_eq!(state(&judged, "lint"), NodeCheckState::Passed);
        assert_eq!(state(&judged, "rust-lint"), NodeCheckState::Failed);
        let rust_lint = judged
            .iter()
            .find(|status| status.name == "rust-lint")
            .unwrap();
        assert_eq!(rust_lint.failure_names, ["src-tauri/a.rs rule"]);
        for (name, ..) in lanes {
            assert_eq!(
                lane(&judged, name).lint_findings,
                None,
                "{name}: a judged lane lists nothing beneath its verdict"
            );
        }
        assert_eq!(
            crate::execution::checks::requests::projected_seat_reason_for_test(rust_lint.clone()),
            "verdict-on-head",
            "a newly judged lint result does not need a promoted repair"
        );
        for (name, ..) in lanes {
            let stored: (i64, String) =
                f.db.query_one(
                    "SELECT passed, target_results_json FROM check_result_cache
                      WHERE check_name = ?1 AND input_hash = ?2",
                    (name.to_string(), first.input_hashes[name].clone()),
                    |row| Ok((row.i64(0)?, row.text(1)?)),
                )
                .await
                .unwrap();
            assert_eq!(stored.0, 1, "{name}: stored verdict unchanged");
            assert!(
                stored.1.contains("no baseline for main"),
                "{name}: stored result unchanged: {}",
                stored.1
            );
        }
        assert_eq!(landed, warm, "a landed set re-derives nothing");
        let [kept] = cache.remembered_ranges().try_into().unwrap();
        assert_eq!(kept.input_hashes, first.input_hashes, "and moves no key");

        std::fs::write(
            repo.join("src-tauri/turso_migrations/0291_shared.sql"),
            "moved\n",
        )
        .unwrap();
        git(&repo, &["commit", "-qam", "more branch work"]);
        cairn_core_base::jj::import_git(&jj, &store).unwrap();
        let (_, moved) = read().await;
        assert!(moved > landed, "a moved head re-derives its keys");
        let trees: HashSet<_> = cache
            .remembered_ranges()
            .iter()
            .map(|keys| keys.tree_hash.clone().unwrap())
            .collect();
        assert_eq!(trees.len(), 2, "the moved head is keyed by its own tree");
        assert_eq!(read().await.1, moved, "and only once");
    }

    #[tokio::test]
    async fn a_running_waves_finished_lint_lane_tags_its_branch_diff_findings() {
        let Some(RangeFixture {
            f,
            store,
            head,
            base,
            ..
        }) = range_fixture(true).await
        else {
            return;
        };
        node_check_statuses(&f.orch, "job-a").await.unwrap();
        let [keys] = f
            .orch
            .node_check_status_cache
            .remembered_ranges()
            .try_into()
            .unwrap();
        let in_diff = "src-tauri/z.rs";
        let plan = Arc::new(WavePlan {
            head: head.clone(),
            governing_revision: None,
            base: base.clone(),
            tree_hash: keys.tree_hash.clone().unwrap(),
            checks: f.checks.clone(),
            applicable_names: f.checks.keys().cloned().collect(),
            whole_suite_hashes: Default::default(),
            input_hashes: keys.input_hashes.clone(),
            expected_toolchain: f.tools.clone(),
            unsupported: BTreeMap::new(),
            capture: None,
            changed_paths: Some(BTreeSet::from([in_diff.to_string()])),
            base_lint: None,
        });
        let slot = f.orch.try_begin_turn_end_checks("job-a", "wave-1").unwrap();
        slot.cancel().set_runtime_status("wave-1", plan.clone());
        f.db.execute(
            "INSERT INTO check_result_cache(project_id, tree_hash, input_hash, check_name,
                     exit_code, passed, output_tail, duration_ms, ran_at, target_results_json,
                     verdict_platform)
                 VALUES ('project-a', ?1, ?2, 'rust-lint', 0, 1, '', 1, 1, ?3, ?4)",
            (
                plan.tree_hash.clone(),
                plan.input_hashes["rust-lint"].clone(),
                serde_json::json!({
                    "schemaVersion": 1, "parser": "rust-lint", "complete": true,
                    "selection": "unknown", "passed": 0, "failed": 0, "skipped": 0,
                    "failures": [], "unverified": "no baseline for main",
                    "lintFindings": { "tree": [
                        "clippy|a_rule|src-tauri/a.rs|message",
                        format!("clippy|z_rule|{in_diff}|message"),
                    ] }
                })
                .to_string(),
                crate::execution::check_identity::gating_platform().to_string(),
            ),
        )
        .await
        .unwrap();
        let reads = cairn_core_base::jj::repository_reads(&store);
        f.orch.invalidate_project_check_results("project-a");
        let statuses = node_check_statuses(&f.orch, "job-a").await.unwrap();
        let rust_lint = statuses
            .iter()
            .find(|status| status.name == "rust-lint")
            .unwrap();
        assert_eq!(rust_lint.state, NodeCheckState::Unverified);
        let findings = rust_lint.lint_findings.as_ref().unwrap();
        assert_eq!(findings.in_branch_diff, Some(1));
        assert_eq!(findings.shown[0].file, in_diff);
        assert!(findings.shown[0].in_branch_diff);
        assert!(
            statuses.iter().any(|status| matches!(
                status.state,
                NodeCheckState::Pending | NodeCheckState::Running
            )),
            "the wave's other lanes are still to come: {statuses:#?}"
        );
        assert_eq!(cairn_core_base::jj::repository_reads(&store), reads);
        drop(slot);
    }

    #[tokio::test]
    async fn an_incomplete_derivation_is_not_remembered() {
        let Some(RangeFixture { f, store, .. }) = range_fixture(false).await else {
            return;
        };
        node_check_statuses(&f.orch, "job-a").await.unwrap();
        let first = cairn_core_base::jj::repository_reads(&store);
        f.orch.invalidate_project_check_results("project-a");
        node_check_statuses(&f.orch, "job-a").await.unwrap();
        assert!(cairn_core_base::jj::repository_reads(&store) > first);
        assert!(f
            .orch
            .node_check_status_cache
            .remembered_ranges()
            .is_empty());
    }
}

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
mod projected_range_tests {
    use super::NodeCheckStatusCache;

    #[test]
    fn an_older_waves_read_keeps_the_merged_heads_range_and_the_live_one() {
        let cache = NodeCheckStatusCache::default();
        cache.remember_live_range("job", "live", "base");
        cache.remember_projected_range("job", "merged", "base");
        cache.remember_projected_range("job", "older-wave", "older-base");
        assert_eq!(
            cache.projected_range("job", Some("merged")),
            Some(("merged".to_string(), "base".to_string()))
        );
        assert_eq!(
            cache.projected_range("job", Some("older-wave")),
            Some(("older-wave".to_string(), "older-base".to_string()))
        );
        assert_eq!(
            cache.projected_range("job", None),
            Some(("live".to_string(), "base".to_string()))
        );
        assert_eq!(cache.projected_range("job", Some("landed")), None);
        assert_eq!(cache.projected_range("other", None), None);
    }
}

#[cfg(test)]
mod absent_contract_tests {
    use super::projection_testing::{
        configured, submitted_node, Fixture, HeadConfig, NOT_UTF8_CONFIG, SETUP_ONLY_CONFIG,
        UNPARSEABLE_CONFIG,
    };
    use super::*;
    use crate::orchestrator::merge_queue::ingress::{branch_gates_clear, Authority, Authorized};
    use cairn_core_base::jj::tests::git_stdout;

    const UNPROVEN: &str =
        "the check ledger could not be read, so the submitted head's gate checks are unproven";

    const MATRIX: [(HeadConfig, bool); 8] = [
        (HeadConfig::InTree(None), true),
        (HeadConfig::InTree(Some(SETUP_ONLY_CONFIG)), true),
        (HeadConfig::Workspace(None), true),
        (HeadConfig::Workspace(Some(SETUP_ONLY_CONFIG)), true),
        (HeadConfig::InTree(Some(UNPARSEABLE_CONFIG)), false),
        (HeadConfig::InTree(Some(NOT_UTF8_CONFIG)), false),
        (HeadConfig::UntrustedInTree, false),
        (HeadConfig::StorelessWorkspace, false),
    ];

    fn remembered(f: &Fixture) -> usize {
        f.orch
            .node_check_status_cache
            .contracts
            .lock()
            .unwrap()
            .len()
    }

    async fn read(f: &Fixture, repo: &Path, commit: &str) -> Option<Arc<CommitChecksContract>> {
        f.orch
            .node_check_status_cache
            .contract_at_commit(&f.db, &f.orch.config_dir, "project-a", repo, commit)
            .await
    }

    #[tokio::test]
    async fn only_a_revision_declaring_no_checks_is_remembered_as_an_empty_contract() {
        for (config, empty) in MATRIX {
            let (f, repo) = configured(config).await;
            let head = git_stdout(&repo, &["rev-parse", "HEAD"]);
            let contract = read(&f, &repo, &head).await;
            if !empty {
                assert!(contract.is_none());
                assert_eq!(remembered(&f), 0);
                continue;
            }
            let contract = contract.expect("an empty contract");
            assert!(contract.contract.checks.is_empty());
            assert!(contract.contract.unsupported.is_empty());
            if let HeadConfig::InTree(_) = config {
                assert_eq!(
                    contract.governing_revision,
                    ConfigRevision::InTreeCommit(head.clone())
                );
            } else {
                assert!(matches!(
                    contract.governing_revision,
                    ConfigRevision::WorkspaceCommit { .. }
                ));
            }
            assert_eq!(remembered(&f), 1);
            assert!(Arc::ptr_eq(
                &contract,
                &read(&f, &repo, &head).await.unwrap()
            ));
        }
    }

    #[tokio::test]
    async fn gates_clear_a_head_declaring_no_checks_and_refuse_an_unreadable_contract() {
        for (config, clears) in MATRIX {
            let Some(node) = submitted_node(config).await else {
                return;
            };
            let expected: Option<Vec<NodeCheckStatus>> = clears.then(Vec::new);
            assert_eq!(node_check_statuses(&node.orch, "job-a").await, expected);
            assert_eq!(
                node_check_statuses_at_head(&node.orch, "job-a", &node.head).await,
                expected
            );
            let submission = cairn_db::storage::pr_submissions::current_for_job(&node.db, "job-a")
                .await
                .unwrap()
                .unwrap();
            let authorized = Authorized {
                submission,
                authority: Authority::Reviewless {
                    execution_id: "exec-a".into(),
                },
            };
            assert_eq!(
                branch_gates_clear(&node.orch, &authorized, &BTreeSet::new()).await,
                if clears {
                    Ok(())
                } else {
                    Err(UNPROVEN.to_string())
                }
            );
            if let HeadConfig::InTree(None) = config {
                assert_eq!(
                    crate::execution::checks_turn_end::render_turn_end_checks_section(
                        &node.orch,
                        "job-a",
                        crate::execution::checks_turn_end::PlacementDetail::Full,
                    )
                    .await,
                    None
                );
            }
        }
    }
}

#[cfg(test)]
mod pin_bump_platform_tests {
    use super::projection_testing::{submitted_node, HeadConfig};
    use super::*;
    use crate::execution::checks::requests::{self, Coordinate, PIN_BUMP_CADENCE};
    use crate::execution::checks_settlement::{node_checks_settlement_reading, TurnReading};
    use crate::execution::checks_turn_end::{render_turn_end_checks_section, PlacementDetail};

    use crate::runs::durable_suspend::{park_for_test, testing::durable_env, Condition, Record};
    use std::time::Duration;

    const CONFIG: &[u8] = b"checks:\n  managed-pins:\n    command: echo pins\n    when: main\n    mainCadence: {platforms: [linux, macos], notify: testing}\n";

    #[tokio::test]
    async fn pin_bump_platforms_project_and_hold_settlement_without_a_review_plan() {
        let node = submitted_node(HeadConfig::InTree(Some(CONFIG)))
            .await
            .expect("pinBump settlement test requires jj");
        let snapshot =
            || node_checks_settlement_reading(&node.orch, "job-a", None, TurnReading::OwnWaiter);
        let render = || render_turn_end_checks_section(&node.orch, "job-a", PlacementDetail::Full);
        let original = snapshot().await.unwrap();
        assert!(original.settlement.is_settled());
        assert_eq!(original.statuses[0].state, NodeCheckState::NotApplicable);
        assert!(render()
            .await
            .unwrap()
            .contains("main cadence only, not run on this branch"));

        for state in ["skipped", "cache_covered"] {
            node.db
                .execute(
                    "INSERT INTO turn_end_check_attempts(id,job_id,state,created_at,updated_at)
                 VALUES(?1,'job-a',?1,1,1)",
                    (state,),
                )
                .await
                .unwrap();
            node.db
                .execute(
                    "UPDATE jobs SET turn_end_check_attempt_id=?1 WHERE id='job-a'",
                    (state,),
                )
                .await
                .unwrap();
            let mut ids = Vec::new();
            for platform in ["linux", "macos"] {
                let mut spec = requests::testing::spec("managed-pins", Some(&node.head));
                spec.project_id = "project-a".into();
                spec.subject_job_id = "job-a".into();
                spec.requester_job_id = Some("job-a".into());
                spec.cadence = Some(PIN_BUMP_CADENCE);
                spec.placement = Some(
                    crate::execution::check_placement::CheckPlacementOverride::new(
                        cairn_common::executor_protocol::ExecutorSelector {
                            os: Some(platform.into()),
                            ..Default::default()
                        },
                        cairn_common::executor_protocol::CheckSelectorSource::Explicit,
                    )
                    .unwrap(),
                );
                let accepted = requests::accept(
                    &node.db,
                    &spec,
                    &spec.suite,
                    &Coordinate::Commit(node.head.clone()),
                )
                .await
                .unwrap();
                ids.push(accepted.id);
            }
            node.db
                .execute(
                    "UPDATE check_requests SET state='running' WHERE id=?1",
                    (ids[0].clone(),),
                )
                .await
                .unwrap();
            node.orch
                .node_check_status_cache
                .invalidate("job-a", "fixture accepted");
            let current = snapshot().await.unwrap();
            assert_eq!(current.wave_state.as_deref(), Some(state));
            assert!(!current.settlement.is_settled());
            assert_eq!(current.statuses.len(), 2);
            assert_eq!(current.statuses[0].state, NodeCheckState::Running);
            assert_eq!(current.statuses[1].state, NodeCheckState::Pending);
            let checks = render().await.unwrap();
            assert!(checks.contains("managed-pins (linux):"), "{checks}");
            assert!(checks.contains("managed-pins (macos):"), "{checks}");
            assert!(!checks.contains("main cadence only"), "{checks}");
            assert!(!checks.contains("no lane has run it"), "{checks}");

            let (waiter, base, _) = durable_env().await;
            let record = Record {
                condition: Condition::Checks {
                    uri: "cairn://p/proj/1/1/builder/checks".into(),
                    job_id: "job-a".into(),
                    suite: None,
                    own: true,
                },
                deadline: None,
                ..base
            };
            park_for_test(&waiter.db.local, &record).await.unwrap();
            let wait = crate::runs::owned_wait::trigger(
                node.orch.clone(),
                waiter.db.local.clone(),
                record,
            );
            tokio::pin!(wait);
            assert!(tokio::time::timeout(Duration::from_millis(100), &mut wait)
                .await
                .is_err());

            for (id, passed) in ids.iter().zip([true, false]) {
                let row = requests::load_request(&node.db, "project-a", id)
                    .await
                    .unwrap()
                    .unwrap();
                let result = serde_json::from_value(serde_json::json!({
                    "checkName": "managed-pins", "commitSha": node.head,
                    "treeHash": "tree", "inputHash": "input", "environmentFingerprint": "env",
                    "reusable": true, "disposition": "fresh", "passed": passed, "verified": passed,
                    "outputTail": ""
                }))
                .unwrap();
                requests::settle(
                    &node.orch,
                    &node.db,
                    &row,
                    requests::CheckRequestAnswer::Complete { result },
                )
                .await;
                let after = snapshot().await.unwrap();
                if passed {
                    assert!(!after.settlement.is_settled(), "macos is still queued");
                    let target = crate::execution::checks_settlement::ChecksTarget {
                        uri: "cairn://p/proj/1/1/builder/checks".into(),
                        job_id: "job-a".into(),
                        label: "builder".into(),
                    };
                    crate::runs::owned_wait::own_checks_condition(&node.orch, target, None, None)
                        .await
                        .expect("a queued platform is already armed");
                    assert_eq!(after.statuses[0].state, NodeCheckState::Passed);
                    assert!(tokio::time::timeout(Duration::from_millis(100), &mut wait)
                        .await
                        .is_err());
                } else {
                    assert!(after.settlement.is_settled());
                    assert_eq!(after.verdict(), "failed");
                    assert_eq!(after.statuses[1].state, NodeCheckState::Failed);
                    let answer = tokio::time::timeout(Duration::from_secs(15), &mut wait)
                        .await
                        .expect("settled wait did not finish")
                        .unwrap();
                    let answer: serde_json::Value = serde_json::from_str(&answer).unwrap();
                    assert_eq!(answer["outcome"], "settled");
                    assert_eq!(answer["verdict"], "failed");
                }
            }
        }
    }
}
