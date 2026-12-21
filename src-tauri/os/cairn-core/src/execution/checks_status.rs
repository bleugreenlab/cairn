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

/// In-process materialization of the exact settled check planner projection.
///
/// The generation is the cache's correctness key: every mutation of a job's
/// logical head/tree, live base, contract, results, runtime attempt, or lifecycle
/// advances it. The shared [`GenerationCache`] closes the
/// invalidation-during-compute race: a reader whose miss finishes after an
/// invalidation retries against the new generation instead of returning stale
/// work.
///
/// Three things are layered on top of the primitive here: a job-to-project map,
/// so a check result recorded for a project can invalidate every job of that
/// project without the caller having to enumerate them; a memo of the checks
/// contract each governing revision declares for a code commit; and a memo of
/// the keys each range's verdict lookup is formed with ([`RangeKeys`]).
///
/// The two memos are the immutable layer under the projection, not a second
/// projection cache: they hold pure functions of commits, governing revisions
/// and toolchain pins, so they need no invalidation, and they never hold a
/// verdict. An invalidation of the projection re-reads verdicts against the
/// remembered keys instead of re-deriving the keys from the repository.
///
/// While a wave is in flight the same cache serves the live projection through
/// [`LIVE_CHECK_POLL_WINDOW`], so every observer of one job shares one
/// computation per window. Submission and settlement of a wave advance the
/// job's generation, which is what keeps one cache correct across the switch.
pub(crate) struct NodeCheckStatusCache {
    cache: GenerationCache<Vec<NodeCheckStatus>>,
    projects: Mutex<HashMap<String, String>>,
    contracts: Mutex<HashMap<(ConfigRevision, String), Arc<CommitChecksContract>>>,
    ranges: Arc<RangeMemo>,
    settled_projection_reads: AtomicU64,
    live_window_reads: AtomicU64,
    /// [`platform_gaps_at`] per (repository, head, base): a pure function of
    /// two immutable commits and the contract the head declares.
    platform_gaps: Arc<Mutex<PlatformGapMemo>>,
    /// The ranges each job's lanes were projected over, so its platform gaps
    /// describe the range its lanes do.
    projected_ranges: Mutex<HashMap<String, ProjectedRanges>>,
}

/// A job's projected ranges: the base each head was measured from, and the
/// range its live projection last read. Keyed by head, because a resolution
/// reads the merged head and then, for lanes without a verdict there, an older
/// wave's head; one slot per job would let the second overwrite the first.
#[derive(Default)]
struct ProjectedRanges {
    by_head: HashMap<String, String>,
    live: Option<(String, String)>,
}

/// How many heads a job's [`ProjectedRanges`] keeps.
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

    /// `head` was projected measured from `base`.
    fn remember_projected_range(&self, job_id: &str, head: &str, base: &str) {
        self.with_job_ranges(job_id, |ranges| {
            if ranges.by_head.len() >= PROJECTED_HEADS && !ranges.by_head.contains_key(head) {
                ranges.by_head.clear();
            }
            ranges.by_head.insert(head.to_string(), base.to_string());
        });
    }

    /// The node's live projection read `head` from `base`.
    fn remember_live_range(&self, job_id: &str, head: &str, base: &str) {
        self.with_job_ranges(job_id, |ranges| {
            ranges.live = Some((head.to_string(), base.to_string()));
        });
    }

    /// The range projected at `head`, or the live projection's range.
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

/// How long one live projection serves every observer of a job while a check
/// wave runs.
///
/// A running lane's verdicts and output tail move continuously and nothing
/// announces each move, so the live projection cannot be fenced by invalidation
/// alone. One second matches the 1 Hz tail poll the surfaces run, so each
/// observer still sees a new tail every tick, now from one computation per job
/// however many panes, windows, or query keys are watching it.
const LIVE_CHECK_POLL_WINDOW: Duration = Duration::from_secs(1);

/// How many commits' contracts the memo holds before it starts over. A job's
/// head moves a commit at a time, so this is many jobs' worth of heads. The
/// range memo shares the bound: it holds one entry per open job per head and
/// base it has been read at, and a clear costs each open job one derivation.
const CONTRACT_MEMO_LIMIT: usize = 256;

/// Which range a projection's keys were derived for. The contract, and with it
/// the Workspace policy, is determined by the governing revision and the head;
/// the platform and keyed toolchain identities are process constants; the
/// expected toolchain is read from the checkout's pins, so it is part of the
/// key rather than assumed.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
struct RangeKey {
    logical_repository: std::path::PathBuf,
    head: String,
    base: Option<String>,
    governing_revision: ConfigRevision,
    expected_toolchain: String,
}

/// The coordinates a range's current verdicts are looked up by: its head tree,
/// each check's input hash, which checks apply, and whether the Workspace
/// runner refuses the tree.
///
/// Every one is a pure function of immutable inputs. A lint lane's key folds
/// whether it is judged against a distinct base, never the base's recorded
/// finding set, which a later lint result can supply: that set is read when
/// the lane's rows are judged, on every computation. Rows are never remembered
/// here. Current evidence still comes only from the canonical current-input
/// lookup, which runs against these coordinates on every computation.
#[derive(Debug)]
struct RangeKeys {
    tree_hash: Option<String>,
    input_hashes: HashMap<String, String>,
    whole_suite_hashes: HashMap<String, String>,
    earlier_builds: Vec<BuildInputHashes>,
    applicable_names: Option<HashSet<String>>,
    runner_refusal: Option<String>,
    /// The range's base keyed for each subtracting check
    /// ([`HeadVerdictKeys::base_lint`]).
    base_lint: Option<crate::execution::lint_baseline::ReaderBaseKeys>,
    /// The paths the range changes, repo-relative, which tell an unverified
    /// lint lane's findings in the branch's diff from the rest. `None` when
    /// the range has no base or its changes were unreadable.
    changed_paths: Option<Arc<BTreeSet<String>>>,
}

/// Range keys by range, under the contract memo's discipline: no
/// invalidation, and a derivation that a failed read degraded is never
/// remembered.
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

/// A status computation slower than this logs where its time went.
const SLOW_STATUS_LOG_THRESHOLD: Duration = Duration::from_secs(1);

/// What one recorded check exit establishes about the tree it ran on.
///
/// The single answer to "is this green verified?": the `/checks` board, the
/// manual check reply, the channel state card, and the `pinBump` merge
/// precondition all classify through [`verdict_evidence`], so a lane can never
/// count as passed on one surface and unverified on another.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum VerdictEvidence {
    Failed,
    Verified,
    Unverified(UnverifiedReason),
}

/// Why a successful exit vouches for nothing.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum UnverifiedReason {
    /// The lint never ran to completion (nothing selected, cargo missing,
    /// clippy died without a verdict).
    IncompleteLint,
    EmptySelection,
    AllSkipped(usize),
    IncompleteEnumeration,
    NoTestsRan,
    NoStructuredResult,
    /// The run disowned its own green in its structured result: it ran in an
    /// environment it judged unfit to answer for the change (a Bun other than
    /// the pinned one). Carries the run's own wording.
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

/// Classify a recorded exit. Exit zero establishes only that nothing
/// contradicted the command: a test runner that ran nothing, an incomplete
/// enumeration, or no canonical artifact at all establishes no verified green,
/// and neither does a run whose own result declares it unverified. A non-test
/// parse (tsc, a complete lint) vouches for itself.
pub fn verdict_evidence(passed: bool, parsed: Option<&ParsedCheckResult>) -> VerdictEvidence {
    verdict_evidence_from_facts(
        passed,
        parsed.map(ParsedCheckResult::verdict_facts).as_ref(),
    )
}

/// [`verdict_evidence`] over only the fields it reads, for a reader that
/// projected them from storage instead of parsing the whole result.
pub fn verdict_evidence_from_facts(
    passed: bool,
    parsed: Option<&VerdictFacts<'_>>,
) -> VerdictEvidence {
    verdict_evidence_with_expectation(passed, parsed, None)
}

/// [`verdict_evidence`] for a reader that knows whether the lane's command owes
/// a test enumeration (`Some(is_test_runner_command(command))`), or `None` when
/// it does not know the command. Only a known non-enumerating command can rely
/// on its exit status alone, so a script check's parse-less green is its
/// verdict while a test runner's or an unknown command's is not. Structured
/// results retain authority, including incomplete or disowned greens.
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

/// The word a row's verdict leads with.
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

    /// Why an unverified verdict is none, in the run's words when declared.
    pub(crate) fn reason(&self) -> Option<String> {
        match self {
            Self::Unverified(reason) => Some(reason.to_string()),
            _ => None,
        }
    }

    /// The only text for a row's verdict, on every surface that shows one:
    /// `passed`, `failed`, or `unverified — <reason>`, a run's declared
    /// reason in its own words.
    pub(crate) fn words(&self) -> String {
        match self {
            Self::Unverified(reason) => format!("unverified \u{2014} {reason}"),
            other => other.state().as_str().to_string(),
        }
    }
}

/// [`verdict_evidence`] of one stored row, as a lane reads it: a green with
/// no structured result is the command's exit code, which counts as a verdict
/// exactly as [`row_existence`] counts it `Complete`.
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

/// One recorded row of `check_name` as the verdict it gives a reader whose
/// head's merge base is `reader`: a lint row judged against a base's finding
/// set as recorded now ([`crate::execution::lint_baseline::judge_recorded_row_conn`]),
/// then classified. The one row verdict every surface holding a row reads, so
/// no two of them can name one row differently. `None` when the row no longer
/// answers its lane. Computed on read and never written back.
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

/// What a reader with no head knows of one recorded observation: enough to
/// find the row that projects it, or to stand in for that row once retention
/// replaced it.
#[derive(Debug, Clone, Copy)]
pub struct RecordedObservation<'a> {
    pub observation_id: &'a str,
    pub check_name: &'a str,
    pub tree_hash: &'a str,
    pub input_hash: &'a str,
    pub exit_code: i32,
    pub failure_kind: Option<&'a str>,
    /// The stored compact result (`verdict_result_json`), which carries the
    /// run's own declaration but no finding set.
    pub verdict_result: Option<&'a ParsedCheckResult>,
    /// The platform the run executed on, standing for the check's verdict
    /// platforms when its base's set is looked up: a reader of one
    /// observation resolves no configuration.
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

/// One observation's verdict as every surface names it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ObservationVerdict {
    pub state: VerdictState,
    /// [`VerdictEvidence::words`].
    pub words: String,
    /// Why an `unverified` verdict is none, without the leading word.
    pub reason: Option<String>,
    /// What the run itself recorded, when the verdict judged now differs from
    /// it (a lint row whose base's set landed after it ran).
    pub recorded: Option<String>,
    /// A lint row's judged report: its header and the findings it names.
    pub report: Vec<String>,
}

/// The most report lines an observation's verdict carries.
const OBSERVATION_REPORT_LINES: usize = 40;

/// One observation's verdict, judged against its own base: the row that
/// projects it when the cache still holds one (only it carries a lint
/// result's finding sets), otherwise the observation's own stored result. The
/// run's declaration is read from its structured result, never from the
/// observation's `verdict` column, which records the exit.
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

/// The verdict of each observation named by where it sits in its job's ledger
/// (job, check, `ran_at`), judged as [`observation_verdict_conn`] judges one,
/// in one read. `None` for one the ledger does not hold.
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

/// The verdict of observation `observation_id` in `project_id`, judged as
/// [`observation_verdict_conn`] judges it; `None` when the ledger does not
/// hold it.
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

/// The verdict of the first observation `filter` selects.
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

/// One check's newest row in a project and its verdict, judged against the
/// row's own base: what the desktop project checks list shows.
#[derive(Debug, Clone, serde::Serialize)]
#[serde(rename_all = "camelCase")]
pub struct LatestCheckVerdict {
    #[serde(flatten)]
    pub entry: CheckResultCacheEntry,
    pub state: VerdictState,
    /// Why the row is no verdict, in the run's own words when it declared it.
    pub reason: Option<String>,
}

/// [`crate::execution::cache::list_latest_check_results_for_project`], each
/// row with its judged verdict.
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

/// An observation's verdict as its run declared it, judged against nothing:
/// the answer when the store cannot be read to judge it.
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

/// [`observation_verdict_conn`] on its own read.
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

/// Whether an applicable lane holds a verdict, and what it holds instead when
/// it does not.
///
/// A different question from [`VerdictEvidence`], which asks whether a GREEN is
/// verified. Here a red is as complete as a green: the question is whether the
/// head was judged at all, not how it came out. A result with no structured
/// output is the command's exit code, which counts as a verdict (a script
/// check, or a runner whose output Cairn does not parse); for a test runner
/// that is an interim until its output is parsed or it writes a result file.
/// A green whose own structured result says nothing
/// was selected, or that the run was cut short, is not a verdict. Any recorded
/// failure kind is a run that ended without a verdict, except a selection that
/// matched nothing, which is an empty one.
///
/// Emptiness splits in two. A static check whose result says its selection was
/// empty (a lint whose cone holds no crate the change touched) had no
/// selectable work: not a verdict and never a green (cairn/5325), but not a
/// missing answer either, because there was nothing in its domain to judge. A test
/// runner's empty selection over a change its impact matched is the cairn/5325
/// defect (impact names files the selection maps to no test), and stays
/// `Empty`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum LaneExistence {
    /// A red, or a green its own output does not contradict.
    Complete,
    /// No row at this head, and no wave in flight that would produce one.
    Absent,
    /// No row yet, but a wave has queued (`running: false`) or started it.
    Pending { running: bool },
    /// The last run at this head ended without a verdict: the substrate
    /// failed, the run was killed, or the failure could not be classified.
    /// `kind` is the stored failure kind.
    Died { kind: String },
    /// Cairn stopped running the check after this many consecutive
    /// infrastructure failures.
    Breaker { after: i64 },
    /// A test runner selected nothing to judge for a change its impact matched.
    Empty,
    /// The run started judging and did not finish.
    Incomplete(UnverifiedReason),
    /// The run finished green and disowned it: its own result declared that
    /// it ran where it could not vouch for the change (always
    /// [`UnverifiedReason::Declared`]).
    Unverified(UnverifiedReason),
    /// A static check found nothing in its domain in this change: not
    /// applicable by content.
    NoSelectableWork,
}

impl LaneExistence {
    /// The one word every surface names this state by.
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

    /// Whether this state answers the lane from the change's own content: a
    /// verdict, or a static check with nothing in its domain. Every other state
    /// is an attempt that ended without an answer, and such an attempt never
    /// displaces an answer recorded for the same inputs ([`select_lane_row`]).
    pub fn answers_the_lane(&self) -> bool {
        matches!(self, Self::Complete | Self::NoSelectableWork)
    }

    /// The state in a few words, carrying its cause where it has one.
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

/// [`LaneExistence`] of one recorded row: whether it exited zero, its stored
/// failure kind, the infrastructure streak when the breaker tripped on it, and
/// its structured result's facts.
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

/// [`LaneExistence`] of one stored row: the classification every reader that
/// chooses a lane's row, or renders one, consults.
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

/// The row a lane is shown by, and the newer attempt it outranked.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct LaneRow {
    pub(crate) row: CheckResultCacheEntry,
    /// A newer attempt at the same inputs that ended without a verdict, kept
    /// so a surface can say it happened without letting it stand for the lane.
    /// It is the latest such attempt (the first to arrive among equally new
    /// ones), and only one recorded strictly after the answer it sits beside.
    pub(crate) newer_attempt: Option<CheckResultCacheEntry>,
    /// The lane breaker holding this review lane, when its newest
    /// infrastructure failure belongs to a tripped group
    /// ([`crate::execution::lane_breaker::held_lane_conn`]). A held lane is
    /// rendered as held, never as its last colour.
    pub(crate) held: Option<crate::execution::cache::SuppressedCheck>,
    /// The runner build that recorded `row`, when it is an earlier build's
    /// answer at this head standing for a lane this build has not answered
    /// ([`crate::execution::cache::list_check_results_for_inputs_conn`]).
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

/// The row that represents one lane, chosen from every row recorded for it at
/// one set of inputs (one input hash), which arrive newest first.
///
/// Answer quality outranks recency. A row that answers the lane
/// ([`LaneExistence::answers_the_lane`]) is shown over any row that does not,
/// however much newer: a run that could not fetch the commit, was killed, or
/// selected nothing says nothing about inputs another run already judged, so it
/// must not turn a recorded pass red, or a red into silence. Within one class
/// the newest row wins, and arrival order breaks ties. Only when no row answers
/// does the newest attempt stand alone, rendered as itself. An unknown
/// executor pin is an exception: until a newer answer is recorded, a past
/// verdict must not stand in for the currently invalid placement contract.
/// Only a configured `executor.name` records that row; a request's own unknown
/// name is refused at filing and answered without one
/// (`check_placement::unknown_request_pin`), so a one-off typo cannot hide the
/// lane's verdict.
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

/// The sentence a lane answered by an earlier runner build's row carries: the
/// verdict is this head's, and this build will not reuse it.
pub(crate) fn earlier_build_note(lane: &LaneRow) -> Option<String> {
    let build = lane.earlier_build.as_deref()?;
    Some(format!(
        "recorded at this head by an earlier Cairn build ({build}); a verdict is reused only by \
         the build that recorded it, so a new wave on this head runs the lane again"
    ))
}

/// The sentence a lane carries beside its answer when a newer attempt at the
/// same inputs ended without one.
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

/// [`LaneExistence`] of one lane of the node projection, or `None` when the
/// lane has nothing to say about the head: the impact gate excluded it, it runs
/// only against a merge result at landing, or this build cannot run it.
///
/// A lane with no row is `Pending` only while a wave of its own cadence is in
/// flight; with nothing in flight, nothing is coming, and it is `Absent`.
/// Where one `gate` lane stands for a submitted head.
pub enum GateLane {
    /// Passed at this head, or does not apply to it.
    Clear,
    /// A real failure: a red verdict, not a run that ended without one.
    Failed,
    /// Passed only at an earlier head of this branch.
    PassedEarlier,
    /// No verdict at this head, and why.
    NoVerdict(String),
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

/// Why each gate lane does not clear a submitted head: a red verdict, a pass
/// only at an earlier head, or no verdict yet. An agent lands, or checks into
/// the merge queue, a submission-gated change only once every gate lane passed
/// at the head it submitted, so all three refuse there, where readiness only
/// notes the last two.
pub fn submitted_gate_refusals(lanes: &[NodeCheckStatus], head: &str) -> Vec<String> {
    let head = &head[..head.len().min(12)];
    lanes
        .iter()
        .filter(|lane| lane.policy == "gate")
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
        NodeCheckState::Pending => Some(if cadence.covers(&status.when) {
            LaneExistence::Pending { running: false }
        } else {
            LaneExistence::Absent
        }),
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

    /// The checks contract that governs `commit` under the project's selected
    /// source, with the typed revision and sealed Workspace policy it was read at.
    ///
    /// One source acquisition decides the governing revision: the commit itself
    /// for InTree, the store HEAD captured now for Workspace. The contract is
    /// then read at exactly that revision, never re-resolved against a later
    /// HEAD. The memo is keyed by revision and code commit together, because a
    /// Workspace publication changes the contract at unchanged code. Both halves
    /// are immutable, so the memo needs no invalidation. A read that fails is
    /// not remembered.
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

    /// Every range whose keys are remembered.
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

/// Which cadences have a wave in flight for a job.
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

    /// Whether a wave that would run a lane of cadence `when` is in flight.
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

/// A lane with nothing but its identity and state, for tests that build the
/// projection's output directly.
#[cfg(any(test, feature = "test-utils"))]
pub fn test_status(name: &str, policy: &str, when: &str, state: NodeCheckState) -> NodeCheckStatus {
    NodeCheckStatus {
        observation_id: None,
        citation: None,
        job_id: "job".to_string(),
        request_id: None,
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

/// Wall-clock time per phase of one status computation, logged when the whole
/// computation is slow, so a slow poll in the profiler can be attributed to
/// the step that cost it.
struct PhaseClock {
    started: Instant,
    lap_started: Instant,
    phases: Vec<(&'static str, Duration)>,
    /// What the computation was about (head, base, memo outcome), printed
    /// before the phases.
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

    /// Close the phase that began at the previous lap.
    fn lap(&mut self, phase: &'static str) {
        let now = Instant::now();
        self.phases.push((phase, now - self.lap_started));
        self.lap_started = now;
    }

    /// Record a phase measured inside another, such as a step of a blocking
    /// task, without moving the lap boundary.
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
    /// Stable owner used to join this lane to the canonical build-fabric row.
    pub(crate) job_id: String,
    /// The live fabric request for this lane, while one has been submitted.
    pub(crate) request_id: Option<String>,
    /// The immutable observation the lane's verdict row projects, when it has
    /// one: the evidence a citation of this lane names.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub observation_id: Option<String>,
    /// That observation's citation in the form its own page prints,
    /// `[rust-tests@060f1aee6d16](cairn://p/cairn/check-observations/269246)`.
    /// Every lane line that reports the verdict ends with it
    /// ([`NodeCheckStatus::citation_suffix`]); filled by [`cite_observations`]
    /// once the projection is read.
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
    /// Tests a fast-tier lane terminated at its per-test budget. Never part of
    /// `passed`; rendered beside it so a fast green is never a bare one.
    pub(crate) deferred: Option<usize>,
    /// Structured runner coverage metadata. Absence means the command supplied no
    /// canonical evidence that its successful exit verified anything.
    pub parser: Option<String>,
    pub complete: Option<bool>,
    pub selection: Option<String>,
    /// Files that failed as a whole without any test in them failing — a vitest
    /// file that could not be COLLECTED. Such a file runs no test, so folding it
    /// into `failed` renders "0 of 881 failed": a red check pointing at nothing.
    /// `None` for legacy rows and runners with no separate collection phase.
    pub(crate) suite_failures: Option<usize>,
    pub failure_names: Vec<String>,
    /// Why the lane's plan audit did not judge the run, when it did not. The
    /// lane's own verdict stands; this says the audit half has none.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(crate) plan_audit_note: Option<String>,
    pub output_tail: Option<String>,
    /// Terminal classification of a FAILING check, so a surface renders the real
    /// death or evidence domain rather than an opaque red. `None` for a pass, an
    /// ordinary non-zero exit, and legacy rows.
    pub failure_kind: Option<String>,
    /// When set, Cairn has STOPPED executing this check for these inputs after
    /// this many consecutive infrastructure failures. The row it is rendered from
    /// is the last real attempt, so without this a suppressed check would read as
    /// an ordinary infrastructure red that is still being retried.
    pub(crate) suppressed_after: Option<i64>,
    /// The public name of the machine whose run is this lane's verdict (the
    /// source machine, for a reused one), so a mis-placed lane is visible
    /// without reading its log.
    pub(crate) executor: Option<String>,
    /// Set when the lane's verdict was recorded against an earlier head of this
    /// branch than the node's current one: a head the branch was replayed off
    /// by a base advance that kept its own patch. The verdict is about the same
    /// change, on the base that head was on.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub verified_on: Option<VerifiedHead>,
    /// A sentence every surface shows beside the lane: why an
    /// [`NodeCheckState::Unsupported`] lane does not run, or that a newer
    /// attempt at this lane's inputs ended without a verdict and the answer
    /// shown is the one recorded before it ([`newer_attempt_note`]).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(crate) notice: Option<String>,
    /// The run's own reason for disowning its green
    /// ([`ParsedCheckResult::unverified`]), worded as every surface shows it.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub declared_unverified: Option<String>,
    /// What this lane of an in-flight review wave is doing, read from the
    /// wave's own status board. `None` outside a running wave, and once the
    /// lane holds a verdict.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(crate) progress: Option<LaneProgress>,
    /// A failing test lane's failures read against main at the branch's base:
    /// which are red on main there, which are the branch's, and which no main
    /// row observed ([`crate::execution::checks_base`]). `None` for any other
    /// lane, and for one the ledger could not answer.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(crate) base_attribution: Option<BaseAttribution>,
    /// The lane result's evidence accounting
    /// ([`crate::execution::check_evidence::reconcile_evidence`]): what it
    /// started, finished, handed off and ingested, and the one class naming
    /// its gap. `None` for a lane with no result yet. This projection reads no
    /// stored rows, so `persisted` is absent here; the observation read
    /// reconciles against the store.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(crate) evidence: Option<EvidenceReconciliation>,
    /// An unverified lint lane's recorded tree findings, the branch's diff
    /// first ([`crate::execution::lint_baseline::unattributed_findings`]).
    /// `None` for every other lane, including a lint lane judged against a
    /// base set.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(crate) lint_findings: Option<crate::execution::lint_baseline::UnattributedLintFindings>,
}

/// [`reconcile_evidence`] of one lane row, where the lane's command says
/// whether it owes a test enumeration (`None` when the command is unknown).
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
        // Reuse attribution marks a row recorded at another tree; the row
        // carries no source observation of its own to cite beyond that tree.
        reused_from: (row.cached == Some(true)).then(|| {
            format!(
                "the execution recorded for identical inputs at tree {}",
                row.tree_hash.get(..12).unwrap_or(&row.tree_hash)
            )
        }),
        retained_tally_mismatch: None,
    })
}

/// Where one member of a running review wave stands. Members run in order
/// within each placement group; independent groups can run concurrently.
/// Completed members await recording, and queued members wait only for their
/// own group's runner. A member whose
/// question another request was already answering is `shared`: that
/// execution's reports go to its own leader, not this wave.
///
/// Times rather than ages, so a cached projection stays true; surfaces render
/// the age when they show it ([`LaneProgress::describe`]).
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
    /// Whether the lane has left the queue.
    fn is_started(&self) -> bool {
        match self {
            Self::Queued { .. } => false,
            Self::Dispatching { dispatch_phase, .. } => dispatch_phase == "running",
            _ => true,
        }
    }

    /// The lane's line, at `now_unix_ms`.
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

    /// [`Self::describe`] cut to what a reader acts on: the state, how long the
    /// lane has been in it, and the reason the placement account leads with,
    /// in at most [`LANE_SUMMARY_CHARS`] characters. Only a dispatching lane
    /// carries a placement account; every other progress reads as described. Request and attempt ids,
    /// the parked-since clock and refusals the fleet has since superseded are
    /// left to the full account, which a surface rendering this must say where
    /// to read.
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
            // A clause that would overrun is left out whole; only a first
            // clause too long to fit alone is cut mid-sentence.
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
        // A head too long to leave the reason any room still keeps the bound.
        clip_summary(&format!("{head}: {reason}"), LANE_SUMMARY_CHARS)
    }
}

/// The current reasons in a placement account (the sentence the check
/// board's `describe_queued_hold` writes for a queued request), one clause
/// each, in the account's order: who declined and why, who was not offered it
/// and why, who is away. The request and attempt ids, the parked-since clock,
/// and refusals the fleet has since superseded are left out, since none of
/// them is a reason the request is waiting now.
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

/// The most characters [`LaneProgress::summary`] spends on one lane.
pub(crate) const LANE_SUMMARY_CHARS: usize = 300;

fn clip_summary(text: &str, limit: usize) -> String {
    if text.chars().count() <= limit {
        return text.to_string();
    }
    let kept: String = text.chars().take(limit.saturating_sub(1)).collect();
    format!("{}\u{2026}", kept.trim_end())
}

/// A review lane's progress from its wave's board, or `None` when the board
/// has no entry for it.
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
        // A terminal board state means the engine has recorded the lane and
        // its row is about to be read; until then it reads as finished.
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

/// Resolve membership before interpreting a board: raw entry order is not a
/// placement boundary.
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

/// The head, and the fork point it was on, that a lane's verdict was recorded
/// against when that head is not the node's current one.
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
    /// The command did not fail, but supplied no evidence that anything ran.
    Unverified,
    Failed,
    Running,
    Pending,
    NotApplicable,
    /// Declared by the contract, but in terms this build does not understand,
    /// so it never runs here. Not a verdict, and not "does not apply": it
    /// would apply on a newer build.
    Unsupported,
}

impl NodeCheckStatus {
    pub(crate) fn is_compile_held(&self) -> bool {
        self.failure_kind.as_deref() == Some(CheckFailureKind::BaseCompileHeld.as_str())
    }
}

impl NodeCheckState {
    /// The final account of a lane, shared by retired pages and settled waits.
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

/// The lanes for the checks a contract declares that this build cannot run.
fn unsupported_lanes<'a>(
    job_id: &str,
    unsupported: &'a BTreeMap<String, UnsupportedCheck>,
) -> impl Iterator<Item = NodeCheckStatus> + 'a {
    let job_id = job_id.to_string();
    unsupported.iter().map(move |(name, check)| {
        // As declared, which may itself be the word this build lacks.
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

/// `statuses` with the contract's unsupported lanes among them, in name order.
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

/// What [`landing_check_read`] answers: the node's lanes, the base-conflict
/// diagnostic at its head, and the head itself, from one resolution of the
/// source and base coordinates.
#[derive(Debug, Clone)]
pub struct LandingCheckRead {
    pub statuses: Option<Vec<NodeCheckStatus>>,
    pub base_conflict: Option<String>,
    /// The source branch and its head, when the head could be resolved.
    pub head: Option<(String, String)>,
}

/// [`node_check_statuses`] and [`current_base_conflict`] together, resolving
/// the source and base coordinates once for both. Landing readiness needs all
/// three answers per call, and each separate read opens the store again.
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

/// A node's lanes before the current base conflict is applied.
enum RecordedStatuses {
    /// Read at the retired node's last recorded head; a live conflict does not
    /// apply to it.
    Retired(Vec<NodeCheckStatus>),
    Live(Vec<NodeCheckStatus>),
}

/// A refused check/run capture records evidence without moving the head or
/// advancing the status cache's generation, so the conflict is applied outside
/// the cached projection.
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
    // Retirement changes the coordinate being answered: the live branch may
    // already be gone, and its cached applicability is not evidence about the
    // last recorded head. Both the page and wait must read that head directly.
    if let Some(retired) = node_retirement(orch, job_id).await {
        let db = cairn_core_base::routing::owning_db_for_job(&orch.db, job_id)
            .await
            .ok()?;
        let coords = resolve_job_coords(&db, job_id).await.ok().flatten()?;
        let mut statuses = retired_statuses(orch, job_id, &db, &coords, &retired).await?;
        cite_observations(&db, &coords, &mut statuses).await;
        return Some(RecordedStatuses::Retired(statuses));
    }
    // Both branches go through one cache. While a wave runs, its lanes move
    // with nothing to announce each move, so the live branch is bounded by age
    // rather than fenced by invalidation; either way every concurrent observer
    // of the job joins one computation.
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

/// The source head and the base-conflict diagnostic recorded at it against
/// the current base.
struct BaseConflictRead {
    branch: String,
    head: String,
    diagnostic: Option<String>,
}

/// `None` when the job's coordinates or its source head cannot be read; a
/// base that cannot be named or resolved is no recorded conflict.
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
    // All DB reads above have released their connections before store work.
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
    // Pending is the lane's existing no-verdict state. The preparation outcome
    // names why; neither an old verdict nor an infrastructure failure represents it.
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
    // Route to the database that owns this job (team replica or private DB); the
    // job coordinates and cached check results for a team node live in its
    // replica. A closed replica yields no statuses rather than a wrong read
    // against the private DB.
    let db = cairn_core_base::routing::owning_db_for_job(&orch.db, job_id)
        .await
        .ok()?;
    clock.lap("owning_db");
    let coords = resolve_job_coords(&db, job_id).await.ok().flatten()?;
    clock.lap("coords");
    orch.node_check_status_cache
        .bind_project(job_id, &coords.project_id);
    let cadence = WaveCadence::of(orch, job_id);
    // A resolved node's branch is retired, or about to be, so neither of the
    // branches below can resolve its head. Its lanes are answered from the last
    // plan a wave recorded instead. An unreadable answer falls through to them,
    // which fail the same transient way they always have.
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

/// Whether a wave for `job_id` ever recorded a plan. An unreadable record
/// counts as one: it is still a wave the node had.
pub(crate) async fn has_recorded_wave(orch: &Orchestrator, job_id: &str) -> bool {
    let Ok(db) = cairn_core_base::routing::owning_db_for_job(&orch.db, job_id).await else {
        return false;
    };
    !matches!(latest_recorded_wave_plan(&db, job_id).await, Ok(None))
}

/// The projection while a wave is in flight.
///
/// While a published plan's head and live fork still match the wave, read its
/// captured inputs. With no plan published, or with the head or fork moved or
/// unknown, the lanes come from the settled projection, which reads only
/// verdicts recorded at the current head's keys; keeping a wave alive never
/// promotes its original verdict to a new coordinate.
async fn live_statuses(
    orch: &Orchestrator,
    job_id: &str,
    db: &Arc<LocalDb>,
    coords: &JobCoords,
    cadence: WaveCadence,
    clock: &mut PhaseClock,
) -> Option<Vec<NodeCheckStatus>> {
    let Some(status) = orch.turn_end_check_runtime_status(job_id) else {
        // No plan is published: planning is still running, only the write
        // cadence is in flight, or the wave is releasing its slot. The
        // canonical current-input lookup answers each lane with the verdict
        // recorded at this head's keys, and a lane without one stays pending
        // under `cadence`.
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
        // Keeping a wave alive preserves its captured evidence, not permission
        // to answer the current lanes with that evidence. The fork can change
        // without the head moving when the integration target acquires part of
        // this branch. Only the canonical current-input lookup can prove reuse.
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
    Some(with_unsupported_lanes(statuses, job_id, &plan.unsupported))
}

/// The verdict rows that answer a plan's lanes: each check's row at the plan's
/// tree, or the reusable verdict for its input hash. A pure database read, which
/// is what lets both the live and the retired projection serve it without
/// touching the repository.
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
        // A plan records its own build's keys and no tree to derive another
        // build's from; the rows it reads are the ones that build wrote.
        earlier_builds: Vec::new(),
        expected_toolchain: plan.expected_toolchain.clone(),
        // A plan recorded without provenance predates Workspace execution, so
        // its own head declared the contract it planned.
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

/// A node whose issue has resolved. Its branch is retired, or is about to be,
/// and nothing will move its lanes again.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct RetiredNode {
    /// The issue's terminal status: `merged` or `closed`.
    pub(crate) outcome: String,
    /// The last plan a review wave recorded for this node. Its head is the last
    /// one the node's lanes were planned against, which for a merged node is the
    /// head the merge was judged on. `None` when no wave ever recorded one.
    pub(crate) plan: Option<Arc<WavePlan>>,
}

impl RetiredNode {
    pub(crate) fn head(&self) -> Option<&str> {
        self.plan.as_deref().map(|plan| plan.head.as_str())
    }
}

/// Whether `job_id` belongs to a resolved issue, and if so the last plan its
/// lanes were recorded against.
///
/// Retirement is read from the issue rather than inferred from an unresolvable
/// branch: a branch that fails to resolve is just as often a busy repository,
/// and answering that from a recorded plan would show a live node stale lanes.
/// A job with no branch of its own never had lanes, and is never retired.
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

/// [`retired_node_in`] against the database that owns the job.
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

/// The projection for a retired node: the lanes its last recorded plan owed
/// ([`recorded_lanes`]), each with the verdict recorded for it, keyed exactly
/// as the live projection keys them, so a wave that was still running at the
/// merge and recorded afterwards is shown too.
///
/// It reports only what was recorded. Nothing is measured again: the branch
/// is gone, and a measurement taken now runs today's selection over the old
/// head, which owes lanes no wave of the node's ever planned. So no lane reads
/// as not applicable, and one with no verdict reads as exactly that. `None`
/// when no wave ever recorded a plan, which callers tell apart from an
/// unreadable node through [`node_retirement`].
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

/// The lanes recorded for a retired node: each `write` or `review` check its
/// last plan selected for the head's change, and any `write`, `main` or
/// `handoff` check with a verdict recorded at the head (`rows`, read by the
/// plan's input hashes), whether the plan selected it or not.
///
/// A write lane runs after each commit, outside the review wave's plan, so its
/// verdict at the head is a recorded fact the plan may not mention: a plan
/// recorded before plans listed every cadence names only the review lanes it
/// ran. An unselected lane with nothing recorded is not listed at all. The
/// plan's whole declared contract is not the lane list: it names every check
/// the head configured, most of which the change never selected.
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

/// The checks that apply to a change: the impact and scope selection, over
/// every configured check whatever its cadence. Under Workspace configuration
/// every check is reconsidered, as the cadences reconsider it, because a
/// published configuration change is an input no code diff shows.
///
/// A branch lane applies to its trigger; with `main`, a check also applies
/// where the change moves its key (`mainImpact`), as main's cadence runs it.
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

/// The checks a job's `head` declares, and which of them apply to its change
/// from the job's live fork point (`None` when that fork point or the change
/// is unreadable). `None` overall when the contract at `head` is unreadable.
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

/// Which of the checks `head` declares apply to its change from `base`, as
/// [`statuses_at_range`] decides it, read from the store by commit so it still
/// answers once the node's branch has retired. `None` when the contract, either
/// commit, or the change between them is unreadable.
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

/// A head's files read through the store, each read once.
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

/// The platform gaps of `head`'s change from `base`
/// ([`crate::execution::platform_gaps`]), each with the main lanes that apply
/// to its files as [`applicable_names_at`] decides applicability. Read from
/// the store by commit and remembered per range, since both commits are
/// immutable. Empty, and not remembered, when anything is unreadable: a gap
/// is a courtesy, never a reason to delay the notice it rides in.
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
        // An integration test's directory is listed only when a change lies
        // under one, from one listing of the head's tree.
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
                // A gap names the main lanes that answer a file.
                applicable_check_names(checks, &inputs, &changed, &project_root, workspace, true)
            });
        log::debug!(
            "platform gaps of {base}..{head}: {} gap(s), {} file(s) read, in {:?}",
            gaps.len(),
            sources.read.borrow().len(),
            started.elapsed()
        );
        // Remembered here, not by the awaiting caller: a caller that stops
        // waiting at its bound still leaves the answer for the next read.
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

/// [`platform_gaps_at`] for a job, over the range
/// [`crate::execution::platform_gaps::job_range`] chooses: the range its
/// lanes were planned or projected for, never one resolved again from the
/// live branch.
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

/// The exact settled projection: what applies to this head and which verdict
/// answers each check, resolved against the same sealed tree the runners key by.
/// It is computed once per generation, so its VCS work is paid once per
/// change rather than once per poll.
async fn settled_statuses(
    orch: &Orchestrator,
    job_id: &str,
    db: &Arc<LocalDb>,
    coords: &JobCoords,
    cadence: WaveCadence,
    clock: &mut PhaseClock,
) -> Option<Vec<NodeCheckStatus>> {
    // Inspection never initializes or imports a store. Symbolic resolution
    // refuses a split operation log instead of settling it through the CLI.
    let logical_repository = cairn_core_base::jj::project_store_dir(
        &orch.config_dir,
        Path::new(&coords.repository_path),
    );
    let logical_head = cairn_vcs::resolve_coordinate(&logical_repository, &coords.branch)
        .await
        .ok()?;
    clock.lap("logical_head");
    // The same live fork point the review cadence gates on. Reading the
    // recorded `jobs.base_commit` here would show a node checks that its own
    // suite never planned, because that row does not follow a base advance.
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
    // A head the target already contains has no change left to measure. A
    // fast-forward landing leaves the branch on the head it judged, which is
    // measured from the base it was judged against. A squash landing re-points
    // the branch onto the commit it landed before the issue resolves; measured
    // there, every impact-gated lane would read as not applicable and the
    // reused verdicts as a pass. The lanes are then the ones the node's last
    // wave planned, at the head it planned them for, which is what the retired
    // projection answers once the resolution is recorded.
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

/// The lanes as they stood at `head`, a head the node's branch may already
/// have left.
///
/// A pull request's resolution is recorded after its merge has landed, and a
/// landing can move the node's branch onto the commit it landed, which the
/// target already contains. Projecting that branch measures an empty change
/// against a tree nobody judged: every impact-gated lane reads as not
/// applicable, and every verdict keyed to the judged tree is missed. This
/// projects the judged head itself, measured from [`judged_base_at`] or, with
/// neither a wave nor a preparation recorded at that head, from its fork point
/// on the target. A head the target already contains with no recorded base has
/// no change left to measure, and then no lane is declared not applicable.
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
    let wave = orch
        .turn_end_check_runtime_status(job_id)
        .filter(|wave| wave.plan.head == head);
    let planned_base = match &wave {
        Some(wave) => Some(wave.plan.base.clone()),
        None => judged_base_at(&db, job_id, &coords, head).await,
    };
    let base = match planned_base {
        Some(base) => Some(base),
        None => cairn_core_base::diff::job_range_at_head(
            &db,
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
        .filter(|base| base != head),
    };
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

/// The base `head` was judged against: the one its review wave planned from,
/// or else the one the accepted preparation that produced it installed. A
/// head a check request carried has no wave, and its requests sealed their
/// keys and applicability against that preparation's base. The live fork
/// point cannot stand in once a landing puts the head inside its target,
/// where it is the head itself.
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

/// The newest plan a review wave recorded for `head`.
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

/// The settled projection of one explicit range: `head`, measured from
/// `base`. A `None` base decides no lane's applicability. `wave` is the review
/// wave in flight at `head`, whose requests and board say which lanes it has
/// started.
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
    // The status a node renders must be the suite its own cadences plan, so the
    // contract comes from the node's logical head — the same commit the cadences
    // read it from. Reading the project checkout here would show a node checks
    // that its own suite never selected (CAIRN-3333).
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

    // Status resolution waits on jj, cargo metadata, and the synchronous cache
    // bridge. Routing and config loading above stay async; the complete status
    // snapshot below belongs on the blocking pool so rendering `/checks` cannot
    // park a runtime worker.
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
            // What a wave planned at this checkout would expect, so the
            // projection borrows exactly the verdicts the wave would.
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
            // An unreadable coordinate or lookup is not permission to use the
            // job's history: those rows may judge different inputs in either
            // direction. Historical observations remain available in the ledger.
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

/// Run one step of a blocking computation, recording how long it took.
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

/// What one range's keys are derived from, the store pinned to an operation
/// that indexes both of its commits.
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

/// A range's keys, and whether every read they came from succeeded, so they
/// are facts about the range rather than about this attempt.
struct DerivedRange {
    keys: RangeKeys,
    complete: bool,
}

/// Derive a range's verdict-lookup keys from the repository, timing each step.
///
/// The projection must answer both "does this check apply" and "which verdict
/// answers it" exactly as the runners do, so it resolves each check's inputs
/// against the same sealed tree they key by, once.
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
    // Workspace always lists the tree: runner support is verified against the
    // evaluated code, as the cadences verify it.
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
    // A tree whose runner cannot consume the sealed declarations is refused
    // by every Workspace cadence, so no verdict may be shown as answering its
    // lanes, borrowed or otherwise.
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
    // A base-relative check is keyed by the change it was measured against,
    // so the projection asks with the same change the runners planned with;
    // without one it can name no such verdict.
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
    // A base-subtracting check is keyed by whether it is judged against a
    // distinct base, as the runners key it; the base's set is read when its
    // rows are judged, not here.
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
        // Workspace lanes are keyed by the sealed effective policy and runner
        // declarations the review wave keys them by; the store revision itself
        // is deliberately not part of the key.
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
    // A rebuild that changes check semantics re-keys every check, so the
    // head's own evaluations an earlier build recorded are found under the
    // keys that build made.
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

/// The keys each earlier check-semantics identity that recorded a verdict at
/// `tree_hash` made for a head's checks, newest first. `hashes_under` is the
/// derivation the current build's keys come from, asked under another
/// identity, so an earlier key differs from the current one in that alone.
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

/// Current evidence has one authority. Missing coordinates or a failed lookup
/// yield no rows, never the job's historical last result or an equal-patch row.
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

/// What answered each lane: its verdict row by check name, and, for a verdict
/// carried from an earlier head, the head it was recorded on.
#[derive(Default)]
struct LaneVerdicts {
    rows: HashMap<String, LaneRow>,
    verified_on: HashMap<String, VerifiedHead>,
    attributions: HashMap<String, BaseAttribution>,
    /// The handoff lanes the job filed, for a projection of its live head;
    /// `None` for a retired node, whose rowless handoff lane is simply not
    /// applicable.
    handoff: Option<crate::execution::checks::handoff::HandoffLanes>,
    /// The paths the projected range changes ([`RangeKeys::changed_paths`]);
    /// `None` for a projection that did not derive its range.
    changed_paths: Option<Arc<BTreeSet<String>>>,
}

/// One status row per configured check, in name order, from what the branch
/// resolved: the verdicts that answered its lanes, which checks apply (`None`
/// when that could not be decided), the fabric request each lane was
/// submitted as, and the running review wave's board, once it has published
/// one.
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
        // A hold replaces the inherited cache answer, not work actually
        // running or a newer independent verdict on this tree.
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

            // A review check does not apply when the impact gate excluded it
            // from this tree's plan; it will never run, so it is neither
            // running nor pending. No branch wave runs a main-only check, so
            // without a row it is not applicable here either, and says why.
            // Nor does any wave run a handoff check: without a row it says
            // when it runs, or which head it last ran on, and like a main-only
            // lane it neither holds a wait open nor counts as missing.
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

            // `LaneEvidence::Recorded` outranks everything below, and this
            // returns before the `started` probe so a lane that already holds
            // a verdict never pays for a filesystem check it cannot use.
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
                    // Held, not red: the breaker's count is the lane's
                    // suppression, and its sentence says what releases it.
                    status.suppressed_after = Some(held.streak());
                    status.notice = Some(format!(
                        "Not run: {}.",
                        crate::execution::checks::lane_breaker_sentence(held)
                    ));
                }
                return status;
            }

            // Every lane is its own request. The board supplies that request's
            // state, so a sibling's runner or dispatch report cannot become its
            // blocker or machine. A review lane reads the turn's board; a write
            // lane reads the newest write wave in flight that plans it. Before
            // its board is published every lane is pending, never `running`:
            // a wave in flight says nothing about whether a machine has a lane.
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
                // `Recorded` is unreachable here: the row arm returned above.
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

/// What a main-only lane with no verdict on this head says in place of one.
pub(crate) fn main_only_notice(name: &str) -> String {
    format!(
        "main cadence only: runs on the default branch after merges; \
         a check request answers it on demand: append {{suite:\"{name}\",revision:\"<ref>\"}} \
         to cairn:~/checks, then run waitFor on the request URI"
    )
}

/// The one line a settled resume gives every main-only lane that has no
/// verdict on this head: their names, then the remedy [`main_only_notice`]
/// gives each lane on its own, said once for all of them.
pub(crate) fn main_only_rollup(names: &[&str]) -> String {
    format!(
        "main cadence only ({}): {} \u{2014} these run on the default branch after merges; \
         a check request answers one on demand: append {{suite:\"<name>\",revision:\"<ref>\"}} \
         to cairn:~/checks, then run waitFor on the request URI",
        names.len(),
        names.join(", ")
    )
}

// Review logs are retained across waves and replaced only when a placement
// group completes. Until a current observation exists, the job/member path can
// still belong to an earlier wave; only write checks stream into it live.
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

/// Mark every row reached from another tree as `cached`.
///
/// A row from another tree reaches a head only as the verdict reuse would serve
/// for the check's input hash ([`head_verdicts`]). That verdict is true of this
/// head — the check's inputs are byte-identical — but it was not produced here,
/// and the surface
/// must say so: a reused verdict that rendered as fresh would tell a reader the
/// head was exercised when it was not. The stored flag cannot say this on its
/// own, because the source row of a reuse is a fresh write (`cached = 0`) and the
/// reuse itself records only a commit alias.
fn attribute_reuse(mut rows: Vec<LaneRow>, head_tree_hash: &str) -> Vec<LaneRow> {
    for lane in &mut rows {
        if lane.row.tree_hash != head_tree_hash {
            lane.row.cached = Some(true);
        }
    }
    rows
}

/// What a lane knows about one check, in the order the answers outrank each
/// other.
///
/// The one ordering decision worth stating is `Recorded` over `NotApplicable`.
/// It matters in exactly one situation: a check the impact gate would NOT have
/// selected for this node's diff, whose verdict some other evaluation of the
/// IDENTICAL tree already recorded. A whole-tree default-branch attestation is
/// the case that actually happens — it plans over the entire tree, so it records
/// verdicts for checks no particular diff would select.
///
/// The verdict wins. `NotApplicable` asserts that a check will never run and has
/// nothing to say about this head, and that is simply false once evidence keyed
/// to this head exists. Lanes are read by the check's input hash at this head,
/// so such a verdict is true of this head by construction: same inputs, same
/// result. The impact gate decides what to RUN; it does not decide what is true.
///
/// The consequence is deliberate and should not surprise a reader of `/checks`:
/// a lane can carry a real verdict — including a red — for a check this node's
/// own change would not have selected, and a settle-wait will report it. That is
/// a fact about the tree the node is sitting on, which is the question a lane
/// answers.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum LaneEvidence {
    /// A verdict recorded against this node's sealed tree.
    Recorded,
    /// The impact gate excluded this check from the tree's plan.
    NotApplicable,
    /// A wave has started this check and it has not returned.
    Running,
    /// Selected, with nothing back yet.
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
    // A timeout has no failing tests to name; surface the tests still running
    // when it was killed (nextest SLOW lines) so the wake detail answers "what
    // was it doing when it died?".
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
    // A lane never offered to placement holds no verdict either way, so it reads
    // as unverified rather than as a red, and it has no run to time.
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

/// The fast-tier label for a lane whose stored parse declared `selection: fast`.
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
    // Checked ahead of suppression: a head row that was bounded earlier and is
    // now not attempted at all says the newer, more useful thing.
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
    // A suppressed check produced no verdict at this tree — Cairn declined to run
    // it. Every arm below describes a verdict, so saying any of them here would
    // dress the absence of a result up as one.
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
            // Only a test runner's tallies are test counts. A lint or typecheck
            // parse carries zeros there, which would read as "no tests matched".
            let test_counts = match (status.parser.as_deref(), status.passed, status.failed) {
                (Some(parser), Some(passed), Some(failed)) if is_test_runner_parser(parser) => {
                    Some((passed, failed))
                }
                _ => None,
            };
            if let Some(label) = status_fast_tier_label(status) {
                // A fast-tier green covers the change's own tests and every
                // test that fit the budget, never the whole suite; its label
                // says so in place of the bare test count.
                parts.push(label);
            } else if let Some((passed, failed)) = test_counts {
                let total = passed + failed;
                // Mirrors `execution::checks::summary_annotation`: a skipped test
                // never disappears into a green, and a suite that skipped itself
                // entirely reads differently from one whose selector matched
                // nothing (CAIRN-3164).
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
            // A red fast-tier lane still names what it did not judge.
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

/// An unverified lane's words after its name, as every lane line prints them.
/// [`format_status_annotation`] already leads an unverified lane's annotation
/// with `unverified — `, so that is said once; an annotation that does not
/// (a compile-held or suppressed lane's notice) gains the prefix.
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
    /// ` <citation>` for a lane line to end with, or nothing for a lane whose
    /// verdict has no observation (not applicable, main cadence only, still
    /// running, or an infrastructure row).
    pub(crate) fn citation_suffix(&self) -> String {
        self.citation
            .as_deref()
            .map(|citation| format!(" {citation}"))
            .unwrap_or_default()
    }
}

/// An observation's citation, in the form its own page prints:
/// `[rust-tests@060f1aee6d16](cairn://p/cairn/check-observations/269246)`.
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

/// The citation columns of `n` listed observations of a project (`?1`), the
/// ids bound one per placeholder so each is one seek on the unique `id` index.
/// Read through `json_each`, Turso walks the project's whole ledger through
/// `(project_id, number)` instead, which on 221k observations held the runtime
/// for tens of seconds per call.
/// `+project_id` keeps the planner off `idx_check_result_observations_number`,
/// which it otherwise prefers to the `id` key and walks the project's ledger.
fn observation_citations_sql(n: usize) -> String {
    format!(
        "SELECT id, check_name, commit_sha, number FROM check_result_observations
          WHERE +project_id = ? AND number IS NOT NULL AND id IN ({})",
        cairn_db::sql::placeholders(n)
    )
}

/// Each named observation's citation, by observation id. An id the project's
/// ledger does not hold (or holds without a number) is absent, and an
/// unreadable ledger answers with none: a lane line without its citation is
/// still a true line.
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

/// Fill each lane's [`NodeCheckStatus::citation`] from the observation its
/// verdict projects, in one read.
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

/// The line a not-placeable lane renders as: the fleet's first sentence of why,
/// and when it will run. The machine inventory after it stays in the stored row.
fn not_placeable_annotation(output_tail: Option<&str>) -> String {
    let why = output_tail
        .and_then(|tail| tail.split(". ").next())
        .map(|sentence| sentence.trim().trim_end_matches('.'))
        .filter(|sentence| !sentence.is_empty())
        .unwrap_or("no machine in the fleet can run it");
    format!("not placeable — {why}; runs when a machine that satisfies it attaches")
}

/// The line a lane renders as while the project's config does not load in
/// this build. Why it does not load is in the stored row, and in the refusal
/// every batch in the project gets.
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

/// Failing lanes, and lanes without a verdict, that get their own detail line in
/// a wake body before the rest are rolled up by name. A wake is read at the top
/// of a resume prompt: it names the reds and stops, and `/checks` holds the
/// complete listing.
const WAKE_DETAILED_FAILURES: usize = 4;
/// Trailing chars of a failing lane's output kept when the lane named no failing
/// test. Without it such a lane — a compiler, a linter, a build — would say only
/// that it failed, which is the thing this body exists to stop doing.
const WAKE_EXCERPT_CHARS: usize = 600;
/// Check names listed in a wake's green roll-up before it collapses to a count.
const WAKE_ROLLUP_NAMES: usize = 12;

/// The body a delivered `turn-checks:` attention push carries: the verdicts
/// themselves, so a woken agent reads WHAT failed instead of a pointer to where
/// the answer lives. `None` when no wave has recorded a plan for this job
/// ([`latest_recorded_wave_plan`]), the job has no branch, or the plan's head
/// holds nothing to report, which leaves the caller its reference-only line.
///
/// It speaks about the head the newest recorded wave plan judged, with that
/// head's verdicts read by [`plan_verdict_rows`], the same read the live and
/// retired `/checks` projections answer their lanes with. A row any job on the
/// branch recorded at the head's tree counts (a sub-agent's write-cadence lane,
/// a check request), and so does the verdict reuse would serve for a check's
/// input hash; a row this job recorded on another tree never does. A check the
/// plan selected with no verdict at the head is reported as without one
/// ([`head_wake_lanes`]). Every `turn-checks:` push is written by a wave after
/// it recorded its plan, so that plan is the one the push is about.
///
/// Deliberately NOT [`node_check_statuses`]. That resolves the live tree hash,
/// the base fork point and the whole impact plan (jj, plus `cargo metadata` for
/// target expansion) — seconds of work on a busy repository, taken while resume
/// assembly holds the launch lock. The recorded plan already carries the head,
/// its tree, every check's input hash and what applies, so the wake pays a few
/// indexed queries and no VCS work. When the branch has moved since the wave
/// planned, the wake still speaks about the head that wave judged; the URI in
/// the wake header is the live surface.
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

/// The review lanes of `plan`'s head that main's compile break holds, each
/// with its hold line, taken out of `lanes` and `unanswered` so a wake names
/// the hold instead of an inherited row or a bare missing verdict. A row
/// recorded at or after the hold answers its lane, as on `/checks`
/// ([`project_compile_holds`]).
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

/// The lanes a wake reports for `plan`'s head, decided as the live projection
/// ([`assemble_statuses`]) decides them from the same rows: every check the
/// plan declares that holds a row at the head, whether or not the change
/// selected it (a recorded verdict outranks the impact gate, [`LaneEvidence`]),
/// and, by name, every review or write check the plan selected that holds
/// none. A selected check with no row has no verdict at this head, whatever
/// another tree recorded for it.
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

/// The base attribution of every failing test lane a wake reports, against
/// the base its wave planned on. Empty when no lane is a test runner's red,
/// which costs one pass over the rows already read.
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

/// The lanes the newest settled wave for a job planned and Cairn cancelled
/// before they produced a verdict, as that wave recorded them.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct WaveCancellations {
    pub(crate) lanes: Vec<crate::execution::checks_turn_end::CancelledLane>,
    /// When the wave settled, in unix ms. A row recorded after it answers its
    /// lane, at whatever inputs.
    pub(crate) settled_at: i64,
    /// Whether the runner's stop cut the wave short, so the next boot re-runs
    /// it rather than the next wave for the tree.
    pub(crate) by_restart: bool,
}

/// The cancellations of the newest wave that answered for its head or says
/// why it could not: one that `completed` (and so cancelled nothing) or one
/// that recorded cancelled lanes. A wave still running, or one withdrawn
/// before its lanes ran, says nothing about lanes an earlier wave left without
/// a verdict, so it is passed over; a newer completed wave clears them.
/// `None` when the newest such wave cancelled nothing.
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

/// The newest plan a wave for `job_id` recorded. A row whose `plan_json` has
/// no head is not a plan: a wave whose best-effort plan record failed and
/// that then recorded a durability error holds only `durabilityErrors`
/// there, and it must not hide the plan an earlier wave did record.
/// [`retired_node_in`] selects its plan by the same rule.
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

/// Pure renderer for [`check_wake_body`], so the shape a wake speaks in is
/// unit-tested without a database.
///
/// Every lane lands in exactly one bucket by [`entry_existence`], the same
/// classification the turn-end checks section and the merge gate use: a
/// verdict is passing or failing, and a lane that ended without one (killed,
/// suppressed, an empty selection, a substrate failure) is listed as itself
/// and counted in neither. The headline's failing count is therefore only ever
/// reds about the change, and the passing list only ever greens that judged it.
///
/// `unanswered` names the selected lanes with no row at the head. Each is
/// listed as having no verdict recorded there and counted without a verdict,
/// so "all N passing" means every lane the head owes holds a passing verdict.
///
/// A red test lane in `attributions` whose every failure the exact base
/// accounts for (red there too, or intermittent on main) is red, and listed,
/// but not counted as failing. One with any failure that passed at base, that
/// a stale row or no row answered, is counted as failing.
///
/// A check in `unsupported` is listed by its notice, exactly as `/checks` lists
/// it, and whatever row it last recorded is set aside: that row is about a tree
/// before the head, and the head has no verdict for it, red or green.
///
/// A lane the newest settled wave records as `cancelled` is the same case: a
/// cancellation writes no row, so the lane's newest row is an earlier tree's.
/// Unless a row has answered it since (one at the inputs the wave planned, or
/// one recorded after the wave settled), the lane is listed as cancelled and
/// counted without a verdict, and its earlier row is set aside.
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
        // Never offered to placement: listed by why, apart from every bucket
        // that counts a run.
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
    // Charged reds first: the lanes the headline counts.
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

/// Why a stored result's plan audit did not judge its run, when it did not. A
/// wake reads every lane's row, and a Rust lane's result is large, so one that
/// cannot say so is not parsed.
fn plan_audit_not_evaluated(target_results_json: Option<&str>) -> Option<String> {
    let json = target_results_json.filter(|json| json.contains("\"not-evaluated\""))?;
    serde_json::from_str::<ParsedCheckResult>(json)
        .ok()?
        .plan_audit_not_evaluated()
}

/// What a lane that ended without a verdict says for itself in a wake body:
/// what kept it from judging the change. Never a verdict sentence, which would
/// send the reader after a failure the change did not cause.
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

/// What one failing lane, or one that died, says for itself in a wake body: the
/// sentence for how it ended, then the concrete failures — named tests when the
/// runner named them, and the tail of the output when it did not. Named tests
/// with an `attribution` are listed by bucket under a tally of how many are the
/// branch's.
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

    // Named failures ARE the answer to "what broke", and a timeout has already
    // spent its names on the still-running list. A check's own report follows
    // the names, since it carries the verdict headers and pre-existing count the
    // names alone do not. The output tail is the fallback for a lane that named
    // nothing at all.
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

/// The sentence a FAILING lane renders as, written from recorded facts alone.
///
/// Shared by the `/checks` lane annotation and the attention wake body so a red
/// is described the same way wherever it is read: the wake that rouses the author
/// and the listing they open next must not disagree about what happened.
/// `None` when the row carries neither a classified death nor a test tally — the
/// caller then says what it can (an exit code) rather than inventing a verdict.
///
/// `names` are the failing test names, or — for a timeout, which has none — the
/// tests still running when the check was killed.
pub(crate) fn failed_annotation(
    failure_kind: Option<CheckFailureKind>,
    duration_ms: Option<i64>,
    passed: Option<usize>,
    failed: Option<usize>,
    suite_failures: Option<usize>,
    names: &[String],
) -> Option<String> {
    if let Some(kind) = failure_kind {
        // A classified death renders AS itself ("timed out after 30m",
        // "failed to spawn"), never a bare "N of M failed" the agent
        // would chase into tests that never failed.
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
    // Mirrors `execution::checks::summary_annotation`: a file that failed to
    // collect ran no test, so it is counted as itself rather than folded into an
    // assertion tally that would read "0 of 881 failed".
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

/// Comma-join check or test names, capped so a wide fan-out doesn't flood a line.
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
            // Widen before production sums the counts; overflow is outside this domain.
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

    // Run explicitly by harness name, never as the positive verification command.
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

    /// A lane's citation is read from its project's own ledger: an observation
    /// another project numbered, or one never numbered, is cited nowhere. The
    /// read seeks each listed id rather than walking the project's ledger.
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
        // Only an insert that bypasses the numbering trigger leaves a NULL number.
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

    /// A wave records its plan as JSON, and both the live and the retired
    /// projection list the plan's unsupported checks. The recorded form must
    /// keep each declared entry, which the lane reads `when` and `policy` from,
    /// and a plan recorded before the field existed must still read.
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

    /// Every observer polling a running wave at once shares one computation:
    /// the fleet overlay, the PR view, and each window's own query key all
    /// resolve to the same job, which is where the fan-out is cut.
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

        // Settlement advances the generation, so the next read, live or not,
        // never serves the live value.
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

    /// A lane shown by a verdict row names the observation that row projects,
    /// so a record of the lane can cite its evidence; an infrastructure row
    /// names none.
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

    /// A wake body over rows that each answer their own lane.
    fn wake(rows: impl IntoIterator<Item = CheckResultCacheEntry>) -> Option<String> {
        let lanes: Vec<LaneRow> = rows.into_iter().map(LaneRow::from).collect();
        format_check_wake_body(&lanes, &[], &[], &BTreeMap::new(), &HashMap::new(), None)
    }

    /// A row that ended without a verdict, recorded `ran_at` after the epoch.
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

    /// The ruling on cairn/4650: for one lane at one set of inputs, an answer
    /// outranks any attempt that produced none, in either order of arrival, and
    /// the attempt is kept beside it only when it came after.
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

    /// Ties and repeated attempts under the same ruling: arrival order breaks a
    /// tie in either class, the attempt reported beside an answer is the latest
    /// one, and an attempt recorded at the answer's own instant did not come
    /// after it.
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

    /// A compiler or linter names no test, so without its output tail the lane
    /// would say only that it failed — the pointer-shaped wake this replaced.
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

    /// Green rides along passively, so it costs no turn — but it still says what
    /// it covered rather than sending the reader to a resource.
    #[test]
    fn a_clean_run_says_so_in_one_line() {
        wake([verdict_row("lint", true), verdict_row("api", true)]).unwrap();

        assert!(
            wake([]).is_none(),
            "no recorded verdict leaves the caller its reference-only line"
        );
    }

    /// The one classification every surface shares, case by case.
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

    /// The node projection classifies through the same function as the
    /// observation read, reads no stored rows, and says when it is reused.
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

    /// The cairn/4820 shape: a passing rust-lint row once rendered
    /// `[unverified] unverified — no structured coverage result` because it had
    /// no parse. With a complete result it is a plain pass, and its zero test
    /// tallies never read as "no tests matched".
    #[test]
    fn a_complete_rust_lint_pass_reads_as_a_pass() {
        let (state, annotation) = annotate(&rust_lint_row(true, true, &[]));
        assert_eq!(state, NodeCheckState::Passed);
        assert_eq!(annotation, "1.0s");
    }

    /// tsc's `complete: false` means "not a test enumeration", so a passing
    /// typecheck stays verified, and its pass reads as a duration.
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

    /// A rust-lint red whose stored excerpt is `lead` (a classification, or
    /// nothing), the report, then compile chatter, as the lane composes it.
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

    /// Every renderer shows the lint's own verdict headers and pre-existing
    /// count, not just the failure names, and none of the chatter after it.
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

    /// A classified rust-lint death keeps its classification and evidence ahead
    /// of the report, as the stored excerpt orders them.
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

    /// A verdict reached from another tree is reused, never fresh, on the head
    /// that renders it, green or red. The death-vs-lie seam depends on this:
    /// a reused verdict that read as fresh would claim the head was exercised.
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

    /// The counter is what makes a row suppressed, and only at or past the bound.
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
            // A script check's green carries no structured result: its exit
            // code is the verdict.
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
            // A static check whose cone held nothing the change touched had no
            // selectable work; one that stopped before measuring decided nothing.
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

    /// A write-cadence wave in flight does not make a review lane pending.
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

        /// The keys check-semantics identity `build` makes for `head` at `tree`.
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

        /// The key `build` makes for this fixture's check at `head` on
        /// `platform` under `toolchain`.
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

    /// A handoff suite with no verdict at the head says when it runs before
    /// the node hands off, and after a base-advance replay moves the head on,
    /// which head it last ran on and what it said there. Neither reads as
    /// pending, absent, running or passed, so neither holds a checks wait
    /// open or counts as a missing verdict, even while a review wave runs.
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

    /// cairn/4971's write half. A write wave in flight no longer makes every
    /// applicable write lane `running`: each lane reads its own request,
    /// queued with its hold cause while a machine has not taken it, running
    /// with its machine once one has, and pending before its wave publishes.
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
                    },
                    "input".to_string(),
                )
            })
            .collect();
        let board = CheckStatusBoard::for_review_wave(&plans, || {});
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

    /// No branch wave runs a main-only check, so with no row on the head its
    /// lane must neither hold a wait open nor read as a missing verdict.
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

    // Both trees contain the identical branch-authored 0292 file. Only the
    // base's migration directory changes: filling a gap repairs a red; adding
    // another 0292 invalidates a green.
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

    /// Cairn rebuilt itself after a head's lane recorded a verdict (cairn/9097).
    /// Every key names the build that made it, so this build's key no longer
    /// finds it. Asked again under the key the earlier build made, the head's
    /// own verdict answers the lane, red or green, and names that build. That
    /// build's rows from another tree, platform or toolchain do not match, and
    /// a verdict this build would reuse outranks the earlier one.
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
        // A row from an earlier check-semantics identity, and a legacy row
        // that carries only the runner build id its key was made with.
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
            // This is old hot-index history, not an immutable observation: no
            // definition, environment, or source-observation provenance exists.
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

    /// A node whose newest review wave planned head `commit-b` (tree
    /// `tree-b`) for three selected lanes, with `typecheck` and `lint` passing
    /// there from this job, and the keys of an earlier head on `tree-a`.
    ///
    /// The issue has resolved, so `/checks` answers from the recorded plan
    /// without a checkout; the live projection answers a planned head through
    /// the same verdict read.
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

    /// Records `name`'s verdict at `keys`, then files the row under `job_id`
    /// at `ran_at`.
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

    /// The wake body, after asserting that its headline counts what `/checks`
    /// shows for the same node: passing lanes, failing lanes, and every other
    /// lane as without a verdict.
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

    /// A review lane main's compile break holds at the head is listed with its
    /// hold line, the line `/checks` shows, and counted without a verdict as
    /// `/checks` counts it, never as passing or as a bare missing verdict.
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

    /// Sink #923. This job's newest `rust-fmt` row is a pass on an earlier
    /// tree; at the head, only a sibling job on the branch (a sub-agent's
    /// write cadence) ran it, and it failed. The wake reports the head's red,
    /// as `/checks` does, not the job's stale green.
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

    /// A selected lane whose only row is on another tree has no verdict at
    /// the head. The wake says so rather than borrowing that tree's green.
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

    /// A newer wave whose best-effort plan record failed, and which then
    /// recorded a durability error, leaves an attempt row whose `plan_json`
    /// holds only `durabilityErrors`. That row is no plan, so the wake still
    /// inlines the newest plan that has a head instead of falling back to the
    /// pointer, and agrees with `/checks` about it.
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

    // Use real store bookmarks and the live/settled selector. A completed
    // captured result answers current consumers only through complete-input
    // identity, never merely through an equal patch or its source head.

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
        // Landing readiness's one-pass read answers what the two reads do.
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
            // No generation invalidation: the green projection is already cached.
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

    /// cairn/9551. A node waits on its own lanes from inside the turn it parks.
    /// With nothing in flight and a lane owed a verdict, the wait is refused,
    /// since only that turn's end arms the lane's wave. While a wave is in
    /// flight it arms, and it resolves when the wave lands, though the node's
    /// own turn still reads as running (which holds any other waiter open).
    /// With every verdict in hand and nothing in flight, it answers at once.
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
        // The node is mid-turn: its head turn is running.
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
        // Any other waiter is still held open by the node's running turn.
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

        // A task of a task the node spawned, waiting on the node's lanes
        // (journal 1498). While the node runs, or is self-suspended on
        // anything but that task, its turn holds them open as for anyone; once
        // it is parked on the task, the lanes on record are the answer.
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
            // Like the original carry, it overwrites the content-keyed row
            // but answers no reuse lookup under the head's runtime.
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

        // The runner that planned the key is not necessarily the machine that
        // executed it. A same-key run on an excluded platform cannot answer.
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

    /// cairn/8266, the squash-merge case of cairn/8067. A wave planned and ran
    /// lanes at head A; the landing squashed A onto the target as B and
    /// re-pointed the node's branch onto B; the issue has not resolved yet. A
    /// waiter reading the node in that window must see A's lanes: the one with
    /// no verdict is owed one, not excluded, and the node has not passed.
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

        // The squash lands as a new commit on the target, and the node's
        // branch is re-pointed onto it.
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

    /// A head a check request carried has no wave; its requests recorded a red
    /// and a green under the base the carry prepared it onto. A fast-forward
    /// landing then puts the head inside its target, where its fork point is
    /// the head itself. The page, the settlement and the merge snapshot read
    /// both verdicts and the lane the change does not touch the same way, from
    /// the base the preparation recorded.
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

    /// cairn/8465. A merged node's reading lists the lanes its last wave
    /// planned, each with what was recorded for it, and nothing else: not a
    /// lane its head declared that the change never selected, and not one the
    /// project configured after the merge. The project config here later gains
    /// a lane and loses the one that passed; neither moves the reading, on the
    /// page or in the settled wake.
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
        // The head declares four lanes; the change selected two of them.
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
        // A write wave after the last commit recorded a red for a lane the
        // review plan never selected.
        f.name = "docs-fmt".into();
        f.observe(&judged, false, "docs-fmt-fail");

        // After the merge the project drops the lane that passed and adds one.
        git(&repo, &["checkout", "-q", "main"]);
        std::fs::write(
            repo.join(".cairn/config.yaml"),
            "checks:\n  new-lane:\n    command: true\n    when: write\n",
        )
        .unwrap();
        git(&repo, &["commit", "-qam", "later config"]);

        // A cached live projection must not answer a retired head's lanes.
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

    /// A base-relative check, so the projection lists the tree and diffs the
    /// range, and two base-subtracting ones, so it keys a lint baseline per
    /// lane.
    const RANGE_CONFIG: &str = "checks:\n  migrations:\n    command: bun run check:migrations\n    executor: {requiredToolchains: [bun]}\n    when: review\n    policy: gate\n    baseRelative: true\n    impact: [src-tauri/**]\n  lint:\n    command: bun run check:lint\n    executor: {requiredToolchains: [bun]}\n    when: review\n    policy: advisory\n    impact: [src/**]\n  rust-lint:\n    command: bun run check:rust\n    executor: {requiredToolchains: [bun]}\n    when: review\n    policy: advisory\n    impact: [src-tauri/**]\n";

    struct RangeFixture {
        f: Fixture,
        repo: std::path::PathBuf,
        store: std::path::PathBuf,
        jj: cairn_core_base::jj::JjEnv,
        head: String,
        base: String,
    }

    /// A running node on `review-branch`, one commit past its fork from
    /// `main`. Without `config_on_base` only the branch declares the checks,
    /// so the base's lint key names an absence.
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

    /// The project-wide fan-out invalidates every job's projection whenever
    /// any check result lands. An unchanged range must answer those
    /// recomputations from its remembered keys, with no repository read.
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

    /// The keys are remembered, the verdicts are not: a result recorded at an
    /// unchanged range shows on the next computation without a derivation.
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

    /// A wave holds the node before its plan is published, or while it
    /// releases its slot after its lanes settled. A verdict already recorded
    /// at the head's keys answers its lane throughout; the merge gate reads
    /// this projection, so a pending lane here would refuse a ready landing.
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

    /// A moved head re-derives its keys, once. A base lint finding set
    /// recorded after a lane ran does not: a lint lane's key folds whether it
    /// is judged against a base, never the set (cairn/9077). The lane is
    /// judged against the set on the next read instead, so it changes state
    /// without a rerun and without a repository read.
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

        // Each lint lane ran before its base's set was recorded: it recorded
        // its tree's two findings, one in a file the branch changes, and no
        // verdict.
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
        // Unjudged, each lane lists its tree, the finding in the branch's
        // changed file first: jj's changed paths and the fingerprints' paths
        // are the same repo-relative strings.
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

        // The bases land: lint's holds both of the lane's findings, rust-lint's
        // only the one in the changed file.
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
        // Judging derives the lane's verdict at read time; the recorded rows
        // stay the runs' own evidence, so the next base set judges the
        // measurement again rather than a judgment.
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

        // The branch moves.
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

    /// While a wave is in flight `/checks` reads lanes from the wave's plan,
    /// not the derived range: a lint lane that finished unverified before its
    /// siblings still lists the branch's own finding first, from the changed
    /// paths the plan recorded, with no repository read of its own.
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
        // A path the fixture branch does not change, so only the plan's
        // record can tag it: a fallback to the derived range would not.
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

    /// A derivation that names an absence which could be a failed read is
    /// answered but never remembered: here the base declares no checks
    /// contract, so its lint key cannot be formed.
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

    /// The capture survives its record exactly, so a forensic read of
    /// `plan_json` sees what the wave captured.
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

    /// A resolution reads the merged head, then an older wave's head for the
    /// lanes without a verdict there; the second read must not cost the first
    /// its range, and neither replaces the live projection's.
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
        // A head no projection read, such as one a landing created, has none.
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
