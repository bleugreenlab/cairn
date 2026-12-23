use crate::cache::CheckResultCacheEntry;
use crate::check_parsers::{ParsedCheckResult, VerdictFacts};
use crate::failure::CheckFailureKind;
use cairn_config::project_source::ConfigRevision;
use cairn_core_base::storage::{LocalDb, RowExt};
use std::sync::Arc;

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

pub fn verdict_evidence_with_expectation(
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
    pub fn state(&self) -> VerdictState {
        match self {
            Self::Failed => VerdictState::Failed,
            Self::Verified => VerdictState::Passed,
            Self::Unverified(_) => VerdictState::Unverified,
        }
    }

    pub fn reason(&self) -> Option<String> {
        match self {
            Self::Unverified(reason) => Some(reason.to_string()),
            _ => None,
        }
    }

    pub fn words(&self) -> String {
        match self {
            Self::Unverified(reason) => format!("unverified \u{2014} {reason}"),
            other => other.state().as_str().to_string(),
        }
    }
}

pub fn entry_evidence(row: &CheckResultCacheEntry) -> VerdictEvidence {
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

impl<'a> From<&'a crate::cache::CheckResultObservationProjection> for RecordedObservation<'a> {
    fn from(observation: &'a crate::cache::CheckResultObservationProjection) -> Self {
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
    pub fn label(&self) -> &'static str {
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

pub fn entry_existence(row: &CheckResultCacheEntry) -> LaneExistence {
    let parsed = row
        .target_results_json
        .as_deref()
        .and_then(|json| serde_json::from_str::<ParsedCheckResult>(json).ok());
    row_existence(
        row.passed,
        row.failure_kind.as_deref(),
        (row.infra_failure_streak >= crate::cache::OBSERVED_INFRA_FAILURE_BOUND)
            .then_some(row.infra_failure_streak),
        parsed
            .as_ref()
            .map(ParsedCheckResult::verdict_facts)
            .as_ref(),
    )
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LaneRow {
    pub row: CheckResultCacheEntry,
    pub newer_attempt: Option<CheckResultCacheEntry>,
    pub held: Option<crate::cache::SuppressedCheck>,
    pub earlier_build: Option<String>,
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

pub fn select_lane_row(rows: impl IntoIterator<Item = CheckResultCacheEntry>) -> Option<LaneRow> {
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

pub fn newer_attempt_note(lane: &LaneRow) -> Option<String> {
    let attempt = lane.newer_attempt.as_ref()?;
    let answer = match entry_existence(&lane.row) {
        LaneExistence::NoSelectableWork => "not applicable".to_string(),
        _ => entry_evidence(&lane.row).words(),
    };
    let at = cairn_platform::clock::stamp_millis(lane.row.ran_at)
        .map(|stamp| format!(" at {stamp}"))
        .unwrap_or_default();
    Some(format!(
        "latest attempt: no verdict ({}); last verdict: {answer}{at}",
        entry_existence(attempt).describe()
    ))
}

pub fn row_kind_is(row: &CheckResultCacheEntry, kind: CheckFailureKind) -> bool {
    row.failure_kind.as_deref() == Some(kind.as_str())
}

pub async fn judged_row_verdict_conn(
    conn: &cairn_core_base::storage::TrackedConnection,
    project_id: &str,
    check_name: &str,
    verdict_platforms: &[String],
    row: CheckResultCacheEntry,
    reader: Option<crate::lint_baseline::ReaderBase<'_>>,
    workspace: bool,
) -> cairn_core_base::storage::DbResult<Option<(CheckResultCacheEntry, VerdictEvidence)>> {
    let judged = crate::lint_baseline::judge_recorded_row_conn(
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

#[cfg(any(test, feature = "test-utils"))]
pub mod testing {
    use super::*;

    pub fn verdict_row(name: &str, passed: bool) -> CheckResultCacheEntry {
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

    pub fn parsed_json(passed: usize, failures: &[&str]) -> String {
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
                .map(|name| crate::check_parsers::CheckFailure {
                    name: name.to_string(),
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
        })
        .unwrap()
    }

    pub fn died_row(name: &str, kind: CheckFailureKind, ran_at: i64) -> CheckResultCacheEntry {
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
}

#[cfg(test)]
mod tests {
    use super::{testing::*, *};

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
    let row = match crate::cache::check_result_for_observation_conn(
        conn,
        project_id,
        observation.check_name,
        observation.input_hash,
        observation.observation_id,
    )
    .await?
    {
        Some(row) => row,
        None => {
            crate::cache::CheckResultCacheEntry::standing_for_observation(project_id, observation)
        }
    };
    let recorded = entry_evidence(&row);
    let platforms = vec![observation
        .verdict_platform
        .unwrap_or_else(|| crate::check_identity::gating_platform())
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
        .filter(|_| crate::lint_baseline::subtracts_base_findings(observation.check_name))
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
    let rows = crate::cache::list_latest_check_results_for_project(db.clone(), project_id)?;
    let project_id = project_id.to_string();
    crate::cache::run_checkpoint_cache_db(async move {
        db.read(move |conn| {
            Box::pin(async move {
                let platforms = vec![crate::check_identity::gating_platform().to_string()];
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
        &crate::cache::CheckResultCacheEntry::standing_for_observation(project_id, observation),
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
    crate::cache::run_checkpoint_cache_db(async move {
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
