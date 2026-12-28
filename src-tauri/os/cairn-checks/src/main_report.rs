use crate::check_parsers::{is_test_runner_command, plan_audit_status_gates, PLAN_AUDIT_EXIT_CODE};
use crate::corroboration::{plural, stamp};
use crate::failure::{host_ended_compile, CheckFailureKind, HostEnding};
use crate::main_bouts::{
    self as bouts, render_bracket, short_commit, truncate, Bracket, MAX_IDS_PER_GROUP,
};
use cairn_config::project_source::ConfigRevision;
use cairn_domain::CheckCommand;
use std::collections::{BTreeMap, HashMap, HashSet};

#[doc(hidden)]
pub const SILENCE_BOUND_MS: i64 = 60 * 60 * 1000;

const MAX_GROUPS: usize = 15;
const MAX_GREEN: usize = 40;
pub const MAX_CAUSE_CHARS: usize = 1_500;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[doc(hidden)]
pub enum LaneVerdict {
    PerTest,
    Exit,
}

impl LaneVerdict {
    pub fn of(check: &CheckCommand) -> Self {
        let command = check.full_command.as_deref().unwrap_or(&check.command);
        if is_test_runner_command(command) {
            LaneVerdict::PerTest
        } else {
            LaneVerdict::Exit
        }
    }

    #[doc(hidden)]
    pub fn classify(self, row: CadenceRow) -> CadenceVerdict {
        match self {
            LaneVerdict::PerTest => classify_row(row),
            LaneVerdict::Exit => classify_exit_row(row),
        }
    }
}

#[doc(hidden)]
pub fn row_moved(kind: LaneVerdict, row: &CadenceRow, comparison: &Comparison) -> bool {
    row_movement(kind, row, comparison).moved()
}

#[doc(hidden)]
pub fn row_movement(
    kind: LaneVerdict,
    row: &CadenceRow,
    comparison: &Comparison,
) -> bouts::Movement {
    use bouts::Fact;
    let mut movement = bouts::Movement::default();
    let Some(previous) = comparison.previous() else {
        movement.moves.push(match comparison {
            Comparison::Unavailable { .. } => "its history could not be read".to_string(),
            _ => "the lane's baseline".to_string(),
        });
        return movement;
    };
    if previous.governing_revision != row.governing_revision {
        movement.moves.push(format!(
            "governing configuration changed from {} to {}",
            revision_label(previous.governing_revision.as_ref()),
            revision_label(row.governing_revision.as_ref())
        ));
    }
    match kind {
        LaneVerdict::Exit => match (previous.verdict_passed, row.verdict_passed) {
            (true, true) => {}
            (true, false) => movement
                .moves
                .push(format!("newly red (exit {})", row.exit_code)),
            (false, true) => movement.moves.push("newly green".to_string()),
            (false, false) => movement.moves.push(format!(
                "red again (exit {}); an exit row cannot tell one failure from another",
                row.exit_code
            )),
        },
        LaneVerdict::PerTest => {
            if !matches!(comparison, Comparison::SameExecutor { .. }) {
                movement.moves.push(format!(
                    "the first row on `{}`, compared with the {}",
                    host(row),
                    armed(previous)
                ));
                return movement;
            }
            let diff = row_diff(row, comparison);
            movement.moves.extend(
                diff.host_conditions
                    .iter()
                    .filter(|group| !group.tests.is_empty())
                    .map(HostConditionGroup::headline),
            );
            if diff.red_now_skipped > 0 {
                movement.moves.push(format!(
                    "{} red test{} now skipped",
                    diff.red_now_skipped,
                    plural(diff.red_now_skipped)
                ));
            }
            if audit_state(row) != audit_state(previous) {
                movement.moves.push(
                    match audit_state(row) {
                        Some(true) => "plan audit judging again",
                        Some(false) => "plan audit not evaluated",
                        None => "no plan audit recorded",
                    }
                    .to_string(),
                );
            }
            let grouped = |groups: &FailureGroups<'_>| -> Vec<String> {
                groups
                    .iter()
                    .flat_map(|(_, tests)| tests.iter().map(|test| test.to_string()))
                    .collect()
            };
            let listed = |tests: &[&str]| -> Vec<String> {
                tests.iter().map(|test| test.to_string()).collect()
            };
            for (fact, tests) in [
                (Fact::NewlyRed, grouped(&diff.newly_red)),
                (Fact::FirstRed, grouped(&diff.first_red)),
                (Fact::AuditNewlyRed, listed(&diff.audit_newly_red)),
                (Fact::NewlySkipped, listed(&diff.newly_skipped)),
                (Fact::Removed, listed(&diff.removed)),
                (Fact::NewlyGreen, listed(&diff.newly_green)),
                (Fact::AuditNewlyGreen, listed(&diff.audit_newly_green)),
                (Fact::FirstGreen, listed(&diff.first_green)),
            ] {
                movement
                    .tests
                    .extend(tests.into_iter().map(|test| (fact, test)));
            }
        }
    }
    movement
}

#[derive(Clone, Debug, PartialEq, Eq)]
#[doc(hidden)]
pub enum TestOutcome {
    Passed,
    Skipped,
    Failed(Failure),
}

#[derive(Clone, Debug, PartialEq, Eq)]
#[doc(hidden)]
pub struct Failure {
    pub signature: String,
    pub host_condition: Option<&'static HostCondition>,
    pub ending: Option<BoundEnding>,
    pub span: Option<Span>,
}

impl Failure {
    #[doc(hidden)]
    pub fn from_excerpt(excerpt: &str) -> Self {
        Self {
            signature: failure_signature(excerpt),
            host_condition: host_condition(excerpt),
            ending: bound_ending(excerpt),
            span: None,
        }
    }

    pub fn ran(self, span: Option<Span>) -> Self {
        Self { span, ..self }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[doc(hidden)]
pub struct Span {
    start_ms: i64,
    end_ms: i64,
}

impl Span {
    pub fn recorded(started_offset_ms: Option<i64>, duration_ms: Option<i64>) -> Option<Self> {
        let start_ms = started_offset_ms.filter(|start| *start >= 0)?;
        let duration_ms = duration_ms.filter(|duration| *duration >= 0)?;
        Some(Self {
            start_ms,
            end_ms: start_ms.saturating_add(duration_ms),
        })
    }

    fn overlaps(&self, from_ms: i64, to_ms: i64) -> bool {
        self.start_ms <= to_ms && from_ms <= self.end_ms
    }
}

#[derive(Clone, Debug)]
#[doc(hidden)]
pub struct CadenceRow {
    #[doc(hidden)]
    pub id: String,
    #[doc(hidden)]
    pub reference: String,
    #[doc(hidden)]
    pub commit: String,
    #[doc(hidden)]
    pub governing_revision: Option<ConfigRevision>,
    #[doc(hidden)]
    pub input_hash: String,
    #[doc(hidden)]
    pub cadence: String,
    #[doc(hidden)]
    pub platform: String,
    #[doc(hidden)]
    pub executor_id: Option<String>,
    #[doc(hidden)]
    pub executor: Option<String>,
    #[doc(hidden)]
    pub ran_at_ms: i64,
    #[doc(hidden)]
    pub verdict_passed: bool,
    #[doc(hidden)]
    pub exit_code: i64,
    #[doc(hidden)]
    pub complete: bool,
    #[doc(hidden)]
    pub selection: Option<String>,
    #[doc(hidden)]
    pub tests: BTreeMap<String, TestOutcome>,
    #[doc(hidden)]
    pub output_tail: String,
    #[doc(hidden)]
    pub failure_kind: Option<CheckFailureKind>,
    #[doc(hidden)]
    pub lane_started_at_ms: Option<i64>,
    #[doc(hidden)]
    pub plan_audit: Option<RowAudit>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
#[doc(hidden)]
pub struct RowAudit {
    #[doc(hidden)]
    pub evaluated: bool,
    #[doc(hidden)]
    pub note: Option<String>,
    #[doc(hidden)]
    pub findings: BTreeMap<String, AuditFinding>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
#[doc(hidden)]
pub struct AuditFinding {
    #[doc(hidden)]
    pub status: String,
    #[doc(hidden)]
    pub issue: Option<String>,
    #[doc(hidden)]
    pub excerpt: Option<String>,
}

impl RowAudit {
    pub fn gates(&self, finding: &str) -> bool {
        self.findings
            .get(finding)
            .is_some_and(|finding| plan_audit_status_gates(&finding.status))
    }

    fn gating(&self) -> impl Iterator<Item = (&String, &AuditFinding)> {
        self.findings
            .iter()
            .filter(|(_, finding)| plan_audit_status_gates(&finding.status))
    }
}

impl CadenceRow {
    #[doc(hidden)]
    pub fn audit_gating(&self) -> usize {
        self.plan_audit
            .as_ref()
            .map_or(0, |audit| audit.gating().count())
    }

    fn exit_is_plan_audits(&self) -> bool {
        self.exit_code == i64::from(PLAN_AUDIT_EXIT_CODE) && self.audit_gating() > 0
    }

    fn count(&self, wanted: fn(&TestOutcome) -> bool) -> usize {
        self.tests
            .values()
            .filter(|outcome| wanted(outcome))
            .count()
    }
    #[doc(hidden)]
    pub fn passed(&self) -> usize {
        self.count(|outcome| *outcome == TestOutcome::Passed)
    }
    pub fn skipped(&self) -> usize {
        self.count(|outcome| *outcome == TestOutcome::Skipped)
    }
    pub fn failed(&self) -> usize {
        self.count(|outcome| matches!(outcome, TestOutcome::Failed(_)))
    }
    #[doc(hidden)]
    pub fn ran(&self) -> usize {
        self.passed() + self.failed()
    }
}

#[derive(Clone, Debug)]
#[doc(hidden)]
pub enum CadenceVerdict {
    Complete(CadenceRow),
    NoVerdict {
        row: Option<CadenceRow>,
        cause: String,
    },
    Death {
        row: Option<CadenceRow>,
        cause: String,
    },
    ConfigurationWarning {
        cause: String,
    },
    AwaitingAdoption {
        machine: String,
        request_id: String,
        stopped_at_unix_ms: i64,
    },
    Cancelled {
        cause: String,
        stopped_at_unix_ms: i64,
    },
    Withdrawn {
        cause: String,
    },
}

impl CadenceVerdict {
    #[doc(hidden)]
    pub fn row(&self) -> Option<&CadenceRow> {
        match self {
            CadenceVerdict::Complete(row) => Some(row),
            CadenceVerdict::NoVerdict { row, .. } | CadenceVerdict::Death { row, .. } => {
                row.as_ref()
            }
            CadenceVerdict::Cancelled { .. }
            | CadenceVerdict::Withdrawn { .. }
            | CadenceVerdict::AwaitingAdoption { .. }
            | CadenceVerdict::ConfigurationWarning { .. } => None,
        }
    }
    #[doc(hidden)]
    pub fn is_complete(&self) -> bool {
        matches!(self, CadenceVerdict::Complete(_))
    }
}

#[doc(hidden)]
pub fn classify_row(row: CadenceRow) -> CadenceVerdict {
    if let Some(cause) = death_cause(&row) {
        return CadenceVerdict::Death {
            row: Some(row),
            cause,
        };
    }
    let cause = if row.ran() == 0 {
        Some(format!(
            "no test produced a result (exit {}): a test target that did not compile, or a runner that stopped before running any test",
            row.exit_code
        ))
    } else if !row.complete {
        Some(
            "the per-test enumeration is incomplete, so tests that did not report are unobserved"
                .to_string(),
        )
    } else if !row.verdict_passed && row.failed() == 0 && !row.exit_is_plan_audits() {
        Some(format!(
            "the suite exited {} with no failing test: the runner failed outside any test (a test target that did not compile, a crash, or a hang), so the {} tests that did report are not the whole suite",
            row.exit_code,
            row.ran()
        ))
    } else {
        None
    };
    match cause {
        Some(cause) => CadenceVerdict::NoVerdict {
            row: Some(row),
            cause,
        },
        None => CadenceVerdict::Complete(row),
    }
}

fn classify_exit_row(row: CadenceRow) -> CadenceVerdict {
    if let Some(cause) = death_cause(&row) {
        return CadenceVerdict::Death {
            row: Some(row),
            cause,
        };
    }
    let cause = if !row.complete {
        Some(format!(
            "the run exited {} but its own result says it did not run to completion, so it measured nothing a verdict can rest on",
            row.exit_code
        ))
    } else if row.selection.as_deref() == Some("empty") {
        Some(format!(
            "the run exited {} having selected nothing to check, so it measured nothing",
            row.exit_code
        ))
    } else if matches!(row.selection.as_deref(), Some("partial" | "filtered")) {
        Some(
            "the run measured a selected slice, not the whole command this cadence lane observes"
                .to_string(),
        )
    } else {
        None
    };
    match cause {
        Some(cause) => CadenceVerdict::NoVerdict {
            row: Some(row),
            cause,
        },
        None => CadenceVerdict::Complete(row),
    }
}

fn death_cause(row: &CadenceRow) -> Option<String> {
    host_ended_compile_cause(row)
        .or_else(|| credential_fetch_cause(row))
        .or_else(|| stored_infrastructure_cause(row))
}

fn stored_infrastructure_cause(row: &CadenceRow) -> Option<String> {
    const EVIDENCE_CHARS: usize = 240;
    if row.failure_kind != Some(CheckFailureKind::Infrastructure)
        || row.verdict_passed
        || row.failed() > 0
        || row.exit_is_plan_audits()
    {
        return None;
    }
    let evidence: String = row
        .output_tail
        .lines()
        .map(str::trim)
        .rfind(|line| !line.is_empty())
        .unwrap_or("no diagnostic recorded")
        .chars()
        .take(EVIDENCE_CHARS)
        .collect();
    Some(format!(
        "infrastructure: the store recorded this run as an infrastructure failure ({evidence}), so the run exited {} without a verdict on the tree. The failure is Cairn's own, not the code's, so the tree is not implicated and there is no error to match against a break on main",
        row.exit_code
    ))
}

fn host_ended_compile_cause(row: &CadenceRow) -> Option<String> {
    if row.verdict_passed || row.failed() > 0 || row.exit_is_plan_audits() {
        return None;
    }
    let ended = host_ended_compile(&row.output_tail)?;
    let krate = ended
        .krate
        .map(|krate| format!(" while compiling `{krate}`"))
        .unwrap_or_default();
    let exit = row.exit_code;
    Some(match ended.by {
        HostEnding::Signal(signal) => format!(
            "infrastructure: a compiler process in the lane was killed ({signal}){krate}, so the run exited {exit} without a verdict on the tree. No compiler error about the code was printed, so the tree is not implicated: the signal came from outside the compile (a stall stop, a pressure reclaim, a cell operation), and there is no compile error to match against a break on main"
        ),
        HostEnding::Storage(error) => format!(
            "infrastructure: the host's storage failed ({error}){krate}, so the run exited {exit} without a verdict on the tree. The error is the operating system's, not a compiler error about the code, so the tree is not implicated and there is no compile error to match against a break on main"
        ),
        HostEnding::WriteDenied(error) => format!(
            "infrastructure: the operating system refused the compiler's write of its build output ({error}){krate}, so the run exited {exit} without a verdict on the tree. The refusal is the machine's write access to its build directory and recurs until that access changes; it is not a compiler error about the code, so the tree is not implicated and there is no compile error to match against a break on main"
        ),
    })
}

fn credential_fetch_cause(row: &CadenceRow) -> Option<String> {
    if row.verdict_passed || row.failed() > 0 || row.exit_is_plan_audits() {
        return None;
    }
    let failure = cairn_common::git_credential::credential_failure(&row.output_tail)?;
    let what = failure
        .repository
        .as_ref()
        .map(|repository| format!("git dependency `{repository}`"))
        .unwrap_or_else(|| "a git dependency".to_string());
    let host = failure.host.as_deref().unwrap_or("its host");
    Some(format!(
        "infrastructure: fetching {what} failed for want of a credential for {host}, so the run exited {} without a verdict on the tree. The machine has no usable credential; the tree is not implicated and there is no error to match against a break on main",
        row.exit_code
    ))
}

pub fn revision_label(revision: Option<&ConfigRevision>) -> String {
    match revision {
        Some(ConfigRevision::InTreeCommit(sha)) => format!("InTree commit `{sha}`"),
        Some(ConfigRevision::WorkspaceCommit { project_id, sha }) => {
            format!("Workspace project `{project_id}` store `{sha}`")
        }
        _ => "unknown (legacy provenance unavailable)".into(),
    }
}

#[derive(Clone, Debug, Default)]
#[doc(hidden)]
pub enum Comparison {
    #[default]
    Baseline,
    SameExecutor {
        previous: CadenceRow,
        neighbour: Option<Box<CadenceRow>>,
        peer: Option<Box<CadenceRow>>,
        unread: Unread,
    },
    OtherExecutor {
        previous: CadenceRow,
    },
    AnyExecutor {
        previous: CadenceRow,
    },
    Unavailable {
        cause: String,
        known: Option<Box<CadenceRow>>,
    },
}

#[derive(Clone, Debug, Default)]
#[doc(hidden)]
pub struct Unread {
    #[doc(hidden)]
    pub neighbour: Option<String>,
    #[doc(hidden)]
    pub peer: Option<String>,
}

impl Unread {
    #[doc(hidden)]
    pub fn any(&self) -> bool {
        self.neighbour.is_some() || self.peer.is_some()
    }
}

impl Comparison {
    pub fn previous(&self) -> Option<&CadenceRow> {
        match self {
            Comparison::Baseline | Comparison::Unavailable { .. } => None,
            Comparison::SameExecutor { previous, .. }
            | Comparison::OtherExecutor { previous }
            | Comparison::AnyExecutor { previous } => Some(previous),
        }
    }

    #[doc(hidden)]
    pub fn coverage(&self) -> Option<&CadenceRow> {
        match self {
            Comparison::Baseline | Comparison::Unavailable { .. } => None,
            Comparison::SameExecutor {
                unread: Unread {
                    neighbour: Some(_), ..
                },
                ..
            } => None,
            Comparison::SameExecutor {
                previous,
                neighbour,
                ..
            } => Some(neighbour.as_deref().unwrap_or(previous)),
            Comparison::OtherExecutor { previous } | Comparison::AnyExecutor { previous } => {
                Some(previous)
            }
        }
    }
}

#[doc(hidden)]
pub fn failure_signature(excerpt: &str) -> String {
    crate::incident_signatures::failure_summary(excerpt)
}

#[derive(Debug, PartialEq, Eq)]
#[doc(hidden)]
pub struct HostCondition {
    face: &'static str,
    spellings: &'static [&'static str],
    spread: Spread,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Spread {
    Tests,
    Files,
}

// WHY: the vitest timeout spelling must change together with
// `VITEST_TIMEOUT_EXCERPT` in scripts/lib/structured-test-result.ts, which
// rewrites every vitest timeout row to open with it.
const HOST_CONDITIONS: &[HostCondition] = &[
    HostCondition {
        face: "No space left on device",
        spellings: &["no space left on device", "storagefull", "(os error 28)"],
        spread: Spread::Tests,
    },
    HostCondition {
        face: "Text file busy",
        spellings: &["text file busy", "executablefilebusy", "(os error 26)"],
        spread: Spread::Tests,
    },
    HostCondition {
        face: "database is locked",
        spellings: &["database is locked"],
        spread: Spread::Tests,
    },
    HostCondition {
        face: "Test timed out",
        spellings: &["test timed out in ", "timeout: vitest terminated this test"],
        spread: Spread::Files,
    },
];

const HOST_CONDITION_MIN: usize = 2;

fn host_condition(excerpt: &str) -> Option<&'static HostCondition> {
    let excerpt = excerpt.to_ascii_lowercase();
    HOST_CONDITIONS.iter().find(|condition| {
        condition
            .spellings
            .iter()
            .any(|spelling| excerpt.contains(spelling))
    })
}

impl HostCondition {
    fn breadth(&self, tests: &[&str]) -> usize {
        match self.spread {
            Spread::Tests => tests.len(),
            Spread::Files => files(tests),
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[doc(hidden)]
pub enum BoundEnding {
    Timeout,
    Refused,
}

const REFUSED_NO_COLOCATED_EXECUTOR: &str =
    "no colocated executor is configured, enrolled, or being supervised";

// WHY: the nextest spelling must change together with `NEXTEST_TIMEOUT_EXCERPT`
// in scripts/lib/structured-test-result.ts. Stored rows keep the excerpt they
// were recorded with, so a reworded fleet refusal joins this list beside the
// old spelling rather than replacing it.
const BOUND_ENDINGS: &[(&str, BoundEnding)] = &[
    (
        "nextest terminated this test at its slow-timeout bound",
        BoundEnding::Timeout,
    ),
    ("test timed out in ", BoundEnding::Timeout),
    ("timeout: vitest terminated this test", BoundEnding::Timeout),
    ("elapsed(())", BoundEnding::Timeout),
    ("deadline has elapsed", BoundEnding::Timeout),
    ("no progress within ", BoundEnding::Timeout),
    (REFUSED_NO_COLOCATED_EXECUTOR, BoundEnding::Refused),
];

#[doc(hidden)]
pub fn bound_ending(excerpt: &str) -> Option<BoundEnding> {
    let excerpt = excerpt.to_ascii_lowercase();
    BOUND_ENDINGS
        .iter()
        .find(|(spelling, _)| excerpt.contains(spelling))
        .map(|(_, ending)| *ending)
}

#[doc(hidden)]
pub fn test_file(test: &str) -> &str {
    if let Some((file, _)) = test.split_once(" > ") {
        return file;
    }
    match test.split_once('$') {
        Some((binary, path)) => match path.rfind("::") {
            Some(at) => &test[..binary.len() + 1 + at],
            None => binary,
        },
        None => test,
    }
}

fn files(tests: &[&str]) -> usize {
    tests
        .iter()
        .map(|test| test_file(test))
        .collect::<HashSet<_>>()
        .len()
}

#[doc(hidden)]
pub struct CadenceReport<'a> {
    #[doc(hidden)]
    pub check: &'a str,
    #[doc(hidden)]
    pub platform: &'a str,
    #[doc(hidden)]
    pub counts: &'a [String],
    #[doc(hidden)]
    pub kind: LaneVerdict,
    #[doc(hidden)]
    pub commit: Option<&'a str>,
    #[doc(hidden)]
    pub verdict: &'a CadenceVerdict,
    #[doc(hidden)]
    pub comparison: &'a Comparison,
    #[doc(hidden)]
    pub bracket: &'a Bracket,
    #[doc(hidden)]
    pub now_ms: i64,
    #[doc(hidden)]
    pub rearmed: Option<&'a str>,
}

fn thousands(value: usize) -> String {
    let digits = value.to_string();
    let mut out = String::new();
    for (index, digit) in digits.chars().enumerate() {
        if index > 0 && (digits.len() - index).is_multiple_of(3) {
            out.push(',');
        }
        out.push(digit);
    }
    out
}

pub fn host(row: &CadenceRow) -> &str {
    row.executor.as_deref().unwrap_or("unknown")
}

fn armed(row: &CadenceRow) -> String {
    let cadence = if row.cadence == "main" {
        "cadence"
    } else {
        row.cadence.as_str()
    };
    format!("{cadence} row on `{}`", host(row))
}

pub fn age(now_ms: i64, then_ms: i64) -> String {
    cairn_platform::clock::format_elapsed((now_ms - then_ms).max(0) / 1000)
}

fn totals(row: &CadenceRow, kind: LaneVerdict) -> String {
    match kind {
        LaneVerdict::PerTest => format!(
            "{} ran · {} passed · {} failed · {} skipped",
            thousands(row.ran()),
            thousands(row.passed()),
            thousands(row.failed()),
            thousands(row.skipped())
        ),
        LaneVerdict::Exit => format!(
            "{} (exit {})",
            if row.verdict_passed {
                "passed"
            } else {
                "failed"
            },
            row.exit_code
        ),
    }
}

fn verdict_clause(row: &CadenceRow, kind: LaneVerdict) -> String {
    match kind {
        LaneVerdict::PerTest if row.failed() == 0 => format!("all {} passed", thousands(row.ran())),
        LaneVerdict::PerTest => format!("{} failed", thousands(row.failed())),
        LaneVerdict::Exit if row.verdict_passed => "passed".to_string(),
        LaneVerdict::Exit => format!("failed (exit {})", row.exit_code),
    }
}

pub fn headline_clause(row: &CadenceRow, kind: LaneVerdict) -> String {
    let verdict = verdict_clause(row, kind);
    match &row.plan_audit {
        Some(audit) if !audit.evaluated => format!(
            "{verdict}; plan audit: not evaluated ({})",
            audit.note.as_deref().unwrap_or("no reason recorded")
        ),
        Some(_) if row.audit_gating() > 0 => {
            format!("plan audit: {} gating; {verdict}", row.audit_gating())
        }
        _ => verdict,
    }
}

pub fn outcome_summary(kind: LaneVerdict, verdict: &CadenceVerdict) -> String {
    match verdict {
        CadenceVerdict::Complete(row) => headline_clause(row, kind),
        CadenceVerdict::NoVerdict { .. } => "did not complete (no-verdict)".to_string(),
        CadenceVerdict::Death { .. } => "did not complete (death)".to_string(),
        CadenceVerdict::ConfigurationWarning { cause } => cause.clone(),
        CadenceVerdict::Cancelled { .. } => "cancelled by restart".to_string(),
        CadenceVerdict::Withdrawn { cause } => format!("cancelled: {cause}"),
        CadenceVerdict::AwaitingAdoption {
            machine,
            request_id,
            stopped_at_unix_ms,
        } => format!(
            "the runner stopped at {} while this lane ran on {machine} (request {request_id}); awaiting adoption",
            stamp(*stopped_at_unix_ms)
        ),
    }
}

fn row_identity(out: &mut String, row: &CadenceRow, kind: LaneVerdict) {
    let label = match kind {
        LaneVerdict::PerTest => "Totals",
        LaneVerdict::Exit => "Verdict",
    };
    out.push_str(&format!(
        "- Tree: commit `{}` · platform `{}` · executor `{}`\n- Observation: {}\n- {label}: {}\n",
        row.commit,
        row.platform,
        row.executor.as_deref().unwrap_or("unknown"),
        row.reference,
        totals(row, kind)
    ));
    out.push_str(&format!(
        "- Governing configuration: {}\n",
        revision_label(row.governing_revision.as_ref())
    ));
}

fn render_output_tail(out: &mut String, row: &CadenceRow) {
    let tail = row.output_tail.trim();
    if !tail.is_empty() {
        out.push_str(&format!(
            "\nOutput tail:\n```\n{}\n```\n",
            crate::check_parsers::anchored_tail(tail, MAX_CAUSE_CHARS).replace("```", "'''")
        ));
    }
}

type FailureGroups<'a> = Vec<(&'a str, Vec<&'a str>)>;

fn sorted_groups<'a>(groups: BTreeMap<&'a str, Vec<&'a str>>) -> FailureGroups<'a> {
    let mut groups: Vec<_> = groups.into_iter().collect();
    groups.sort_by(|a, b| b.1.len().cmp(&a.1.len()).then(a.0.cmp(b.0)));
    groups
}

fn group_size(groups: &[(&str, Vec<&str>)]) -> usize {
    groups.iter().map(|(_, tests)| tests.len()).sum()
}

#[derive(Debug)]
struct HostConditionGroup<'a> {
    cause: HostCause,
    tests: Vec<&'a str>,
}

#[derive(Debug)]
enum HostCause {
    Error(&'static HostCondition),
    Stall(StallWindow),
}

#[derive(Debug)]
struct StallWindow {
    from_ms: i64,
    to_ms: i64,
    together: Option<(i64, i64)>,
    bounded: usize,
    refused: usize,
}

impl HostConditionGroup<'_> {
    fn headline(&self) -> String {
        let count = self.tests.len();
        match &self.cause {
            HostCause::Error(condition) => {
                format!(
                    "{count} tests failed on one host condition: {}",
                    condition.face
                )
            }
            HostCause::Stall(window) => format!(
                "{count} tests failed inside one stall window, {}",
                lane_span(window.from_ms, window.to_ms, None)
            ),
        }
    }

    fn title(&self, row: &CadenceRow) -> String {
        let count = self.tests.len();
        match &self.cause {
            HostCause::Error(condition) => {
                format!("{count} tests failed on `{}`", condition.face)
            }
            HostCause::Stall(window) => format!(
                "{count} tests failed inside one stall window, {}",
                lane_span(window.from_ms, window.to_ms, row.lane_started_at_ms)
            ),
        }
    }

    fn reading(&self) -> String {
        let count = self.tests.len();
        match &self.cause {
            HostCause::Error(condition) => match condition.spread {
                Spread::Tests => format!(
                    "one OS error across {count} tests is a condition of this machine, not of the tree"
                ),
                Spread::Files => format!(
                    "one time budget expiring across {count} tests in {} unrelated files is this machine's load, not the tree",
                    files(&self.tests)
                ),
            },
            HostCause::Stall(window) => {
                let (ended, machine) = match window.refused {
                    0 => ("ran into a time bound".to_string(), "stalling"),
                    refused if refused == window.bounded => (
                        format!("were refused with `{REFUSED_NO_COLOCATED_EXECUTOR}`"),
                        "losing its executor",
                    ),
                    refused => (
                        format!(
                            "ran into a time bound or were refused with `{REFUSED_NO_COLOCATED_EXECUTOR}` ({refused} refused)"
                        ),
                        "stalling",
                    ),
                };
                let mut reading = format!(
                    "{} tests in {} unrelated files {ended} while their runs overlapped, which is this machine {machine}, not the tree",
                    window.bounded,
                    files(&self.tests[..window.bounded])
                );
                let others = count - window.bounded;
                if others > 0 {
                    reading.push_str(&format!(
                        "; {others} more failed while running through the same window"
                    ));
                }
                reading
            }
        }
    }

    fn order(&self) -> (std::cmp::Reverse<usize>, bool, &'static str, i64) {
        let size = std::cmp::Reverse(self.tests.len());
        match &self.cause {
            HostCause::Error(condition) => (size, false, condition.face, 0),
            HostCause::Stall(window) => (size, true, "", window.from_ms),
        }
    }
}

fn stall_windows<'a>(row: &'a CadenceRow, taken: &HashSet<&str>) -> Vec<HostConditionGroup<'a>> {
    let timed: Vec<(&str, &Failure, Span)> = row
        .tests
        .iter()
        .filter_map(|(test, outcome)| match outcome {
            TestOutcome::Failed(failure) if !taken.contains(test.as_str()) => {
                failure.span.map(|span| (test.as_str(), failure, span))
            }
            _ => None,
        })
        .collect();
    let mut bounded: Vec<(&str, Span, BoundEnding)> = timed
        .iter()
        .filter_map(|(test, failure, span)| failure.ending.map(|ending| (*test, *span, ending)))
        .collect();
    bounded.sort_by_key(|(test, span, _)| (span.start_ms, *test));
    let mut clusters: Vec<Vec<(&str, Span, BoundEnding)>> = Vec::new();
    let mut reach = i64::MIN;
    for (test, span, ending) in bounded {
        match clusters.last_mut() {
            Some(cluster) if span.start_ms <= reach => cluster.push((test, span, ending)),
            _ => clusters.push(vec![(test, span, ending)]),
        }
        reach = reach.max(span.end_ms);
    }
    let mut joined: HashSet<&str> = HashSet::new();
    let mut windows = Vec::new();
    for cluster in clusters {
        let mut tests: Vec<&str> = cluster.iter().map(|(test, _, _)| *test).collect();
        if files(&tests) < HOST_CONDITION_MIN {
            continue;
        }
        let refused = cluster
            .iter()
            .filter(|(_, _, ending)| *ending == BoundEnding::Refused)
            .count();
        let starts = cluster.iter().map(|(_, span, _)| span.start_ms);
        let ends = cluster.iter().map(|(_, span, _)| span.end_ms);
        let (from_ms, latest_start) = (starts.clone().min(), starts.max());
        let (earliest_end, to_ms) = (ends.clone().min(), ends.max());
        let (Some(from_ms), Some(latest_start), Some(earliest_end), Some(to_ms)) =
            (from_ms, latest_start, earliest_end, to_ms)
        else {
            continue;
        };
        let bounded = tests.len();
        for &(test, failure, span) in &timed {
            if failure.ending.is_none() && span.overlaps(from_ms, to_ms) && joined.insert(test) {
                tests.push(test);
            }
        }
        windows.push(HostConditionGroup {
            cause: HostCause::Stall(StallWindow {
                from_ms,
                to_ms,
                together: (latest_start <= earliest_end).then_some((latest_start, earliest_end)),
                bounded,
                refused,
            }),
            tests,
        });
    }
    windows
}

fn lane_offset(ms: i64) -> String {
    let seconds = (ms.max(0) + 500) / 1_000;
    let (hours, minutes, seconds) = (seconds / 3_600, seconds / 60 % 60, seconds % 60);
    if hours > 0 {
        format!("{hours}h {minutes:02}m {seconds:02}s")
    } else if minutes > 0 {
        format!("{minutes}m {seconds:02}s")
    } else {
        format!("{seconds}s")
    }
}

fn lane_span(from_ms: i64, to_ms: i64, origin_ms: Option<i64>) -> String {
    let mut text = format!(
        "{} to {} into the lane",
        lane_offset(from_ms),
        lane_offset(to_ms)
    );
    if let Some(origin) = origin_ms {
        text.push_str(&format!(
            " ({} to {})",
            stamp(origin.saturating_add(from_ms)),
            stamp(origin.saturating_add(to_ms))
        ));
    }
    text
}

fn ran_at(row: &CadenceRow, test: &str) -> String {
    match row.tests.get(test) {
        Some(TestOutcome::Failed(Failure {
            span: Some(span), ..
        })) => format!(
            " · started {}, ran {}",
            lane_offset(span.start_ms),
            lane_offset(span.end_ms - span.start_ms)
        ),
        _ => String::new(),
    }
}

#[derive(Debug, Default)]
#[doc(hidden)]
pub struct RowDiff<'a> {
    host_conditions: Vec<HostConditionGroup<'a>>,
    newly_red: FailureGroups<'a>,
    newly_green: Vec<&'a str>,
    first_red: FailureGroups<'a>,
    first_green: Vec<&'a str>,
    removed: Vec<&'a str>,
    red_now_skipped: usize,
    newly_skipped: Vec<&'a str>,
    still_red: usize,
    shared_still_red: Vec<SharedRed<'a>>,
    #[doc(hidden)]
    pub audit_newly_red: Vec<&'a str>,
    #[doc(hidden)]
    pub audit_newly_green: Vec<&'a str>,
    #[doc(hidden)]
    pub audit_still_red: usize,
}

impl<'a> RowDiff<'a> {
    pub fn into_host_condition_tests(self) -> impl Iterator<Item = &'a str> {
        self.host_conditions
            .into_iter()
            .flat_map(|group| group.tests)
    }
}

fn audit_state(row: &CadenceRow) -> Option<bool> {
    row.plan_audit.as_ref().map(|audit| audit.evaluated)
}

fn diff_audit<'a>(
    diff: &mut RowDiff<'a>,
    current: &'a CadenceRow,
    previous: Option<&'a CadenceRow>,
) {
    let Some(audit) = current.plan_audit.as_ref().filter(|audit| audit.evaluated) else {
        return;
    };
    let before = match previous {
        None => None,
        Some(previous) => match previous.plan_audit.as_ref().filter(|audit| audit.evaluated) {
            Some(before) => Some(before),
            None => return,
        },
    };
    for (finding, _) in audit.gating() {
        if before.is_some_and(|before| before.gates(finding)) {
            diff.audit_still_red += 1;
        } else {
            diff.audit_newly_red.push(finding);
        }
    }
    if let Some(before) = before {
        diff.audit_newly_green = before
            .gating()
            .map(|(finding, _)| finding.as_str())
            .filter(|finding| !audit.gates(finding))
            .collect();
    }
}

#[derive(Debug)]
struct SharedRed<'a> {
    condition: &'static HostCondition,
    tests: Vec<&'a str>,
    elsewhere: Option<&'a CadenceRow>,
}

fn failed_on(row: &CadenceRow, test: &str, condition: &HostCondition) -> bool {
    matches!(
        row.tests.get(test),
        Some(TestOutcome::Failed(Failure {
            host_condition: Some(other),
            ..
        })) if other.face == condition.face
    )
}

#[doc(hidden)]
pub fn same_configuration_for_host_inference(current: &CadenceRow, other: &CadenceRow) -> bool {
    !matches!(
        current.governing_revision,
        Some(ConfigRevision::WorkspaceCommit { .. })
    ) || current.governing_revision == other.governing_revision
}

#[doc(hidden)]
pub fn row_diff<'a>(current: &'a CadenceRow, comparison: &'a Comparison) -> RowDiff<'a> {
    let previous = comparison.previous();
    let (same_host, neighbour, peer, others_read) = match comparison {
        Comparison::SameExecutor {
            previous,
            neighbour,
            peer,
            unread,
        } => (
            Some(previous),
            neighbour.as_deref(),
            peer.as_deref(),
            !unread.any(),
        ),
        _ => (None, None, None, false),
    };
    let compatible = |row: &&CadenceRow| same_configuration_for_host_inference(current, row);
    let others_read = others_read
        && same_host.is_none_or(|row| same_configuration_for_host_inference(current, row))
        && neighbour.is_none_or(|row| same_configuration_for_host_inference(current, row))
        && peer.is_none_or(|row| same_configuration_for_host_inference(current, row));
    let same_host = same_host.filter(compatible);
    let neighbour = neighbour.filter(compatible);
    let peer = peer.filter(compatible);
    let red_before = |test: &str| {
        previous.is_some_and(|previous| {
            same_configuration_for_host_inference(current, previous)
                && passed_in(previous, test) == Some(false)
        })
    };
    let mut diff = RowDiff::default();
    let mut faces: BTreeMap<&'static str, (&'static HostCondition, Vec<&str>)> = BTreeMap::new();
    for (test, outcome) in &current.tests {
        if let TestOutcome::Failed(Failure {
            host_condition: Some(condition),
            ..
        }) = outcome
        {
            faces
                .entry(condition.face)
                .or_insert_with(|| (condition, Vec::new()))
                .1
                .push(test.as_str());
        }
    }
    faces.retain(|_, (condition, tests)| condition.breadth(tests) >= HOST_CONDITION_MIN);
    let mut shared: HashMap<&str, &'static str> = HashMap::new();
    for (condition, tests) in faces.into_values() {
        let passed_here_before: Vec<&str> = tests
            .iter()
            .copied()
            .filter(|test| same_host.is_some_and(|row| passed_in(row, test) == Some(true)))
            .collect();
        let elsewhere = [peer, neighbour]
            .into_iter()
            .flatten()
            .find(|row| tests.iter().any(|test| failed_on(row, test, condition)));
        if others_read
            && elsewhere.is_none()
            && condition.breadth(&passed_here_before) >= HOST_CONDITION_MIN
        {
            diff.host_conditions.push(HostConditionGroup {
                cause: HostCause::Error(condition),
                tests: tests.into_iter().filter(|test| !red_before(test)).collect(),
            });
            continue;
        }
        shared.extend(tests.iter().map(|test| (*test, condition.face)));
        let still: Vec<&str> = tests.into_iter().filter(|test| red_before(test)).collect();
        if !still.is_empty() {
            diff.shared_still_red.push(SharedRed {
                condition,
                tests: still,
                elsewhere,
            });
        }
    }
    if same_host.is_some() {
        let mut taken: HashSet<&str> = diff
            .host_conditions
            .iter()
            .flat_map(|group| group.tests.iter().copied())
            .chain(shared.keys().copied())
            .collect();
        taken.extend(
            current
                .tests
                .keys()
                .map(String::as_str)
                .filter(|test| red_before(test)),
        );
        diff.host_conditions.extend(stall_windows(current, &taken));
    }
    let on_host: HashSet<&str> = diff
        .host_conditions
        .iter()
        .flat_map(|group| group.tests.iter().copied())
        .collect();
    diff.host_conditions
        .sort_by(|a, b| a.order().cmp(&b.order()));
    let mut newly_red: BTreeMap<&str, Vec<&str>> = BTreeMap::new();
    let mut first_red: BTreeMap<&str, Vec<&str>> = BTreeMap::new();
    for (test, outcome) in &current.tests {
        let test = test.as_str();
        let before = previous.map(|previous| previous.tests.get(test));
        let was_red = matches!(before, Some(Some(TestOutcome::Failed(_))));
        match outcome {
            TestOutcome::Failed(_) if on_host.contains(test) => {}
            TestOutcome::Failed(failure) => {
                let signature = shared
                    .get(test)
                    .copied()
                    .unwrap_or(failure.signature.as_str());
                match before {
                    Some(None) => first_red.entry(signature).or_default().push(test),
                    _ if was_red => diff.still_red += 1,
                    _ => newly_red.entry(signature).or_default().push(test),
                }
            }
            TestOutcome::Passed => match before {
                Some(None) => diff.first_green.push(test),
                _ if was_red => diff.newly_green.push(test),
                _ => {}
            },
            TestOutcome::Skipped => {
                if was_red {
                    diff.red_now_skipped += 1;
                } else if matches!(before, Some(Some(TestOutcome::Passed))) {
                    diff.newly_skipped.push(test);
                }
            }
        }
    }
    if let Some(previous) = previous {
        diff.removed = previous
            .tests
            .keys()
            .filter(|test| !current.tests.contains_key(*test))
            .map(String::as_str)
            .collect();
    }
    diff.newly_red = sorted_groups(newly_red);
    diff.first_red = sorted_groups(first_red);
    diff_audit(&mut diff, current, previous);
    diff
}

fn passed_in(row: &CadenceRow, test: &str) -> Option<bool> {
    match row.tests.get(test)? {
        TestOutcome::Passed => Some(true),
        TestOutcome::Failed(_) => Some(false),
        TestOutcome::Skipped => None,
    }
}

#[derive(Debug, Default)]
struct HostCensus<'a> {
    red_here: Vec<&'a str>,
    green_here: Vec<&'a str>,
}

fn host_census<'a>(
    current: &'a CadenceRow,
    previous: &CadenceRow,
    peer: &CadenceRow,
) -> HostCensus<'a> {
    let mut census = HostCensus::default();
    if !same_configuration_for_host_inference(current, previous)
        || !same_configuration_for_host_inference(current, peer)
    {
        return census;
    }
    for test in current.tests.keys() {
        let Some(here) = passed_in(current, test) else {
            continue;
        };
        if passed_in(peer, test).is_none_or(|there| there == here)
            || passed_in(previous, test) != Some(here)
        {
            continue;
        }
        if here {
            census.green_here.push(test);
        } else {
            census.red_here.push(test);
        }
    }
    census
}

fn one_host(tests: &[&str], peer: Option<&CadenceRow>) -> String {
    let Some(peer) = peer else {
        return String::new();
    };
    let passed = tests
        .iter()
        .filter(|test| passed_in(peer, test) == Some(true))
        .count();
    if passed == 0 {
        String::new()
    } else if passed == tests.len() {
        format!(" · **one host**: passed on `{}`", host(peer))
    } else {
        format!(
            " · **one host** for {passed} of {}: passed on `{}`",
            tests.len(),
            host(peer)
        )
    }
}

fn render_tests(out: &mut String, indent: &str, tests: &[&str]) {
    for test in tests.iter().take(MAX_GREEN) {
        out.push_str(&format!("{indent}- `{test}`\n"));
    }
    if tests.len() > MAX_GREEN {
        out.push_str(&format!(
            "{indent}- … and {} more\n",
            tests.len() - MAX_GREEN
        ));
    }
}

fn render_groups(out: &mut String, groups: &[(&str, Vec<&str>)], peer: Option<&CadenceRow>) {
    for (signature, tests) in groups.iter().take(MAX_GROUPS) {
        out.push_str(&format!(
            "- **{} test{}**{} — `{}`\n",
            tests.len(),
            plural(tests.len()),
            one_host(tests, peer),
            signature.replace('`', "'")
        ));
        for test in tests.iter().take(MAX_IDS_PER_GROUP) {
            out.push_str(&format!("  - `{test}`\n"));
        }
        if tests.len() > MAX_IDS_PER_GROUP {
            out.push_str(&format!(
                "  - … and {} more\n",
                tests.len() - MAX_IDS_PER_GROUP
            ));
        }
    }
    if groups.len() > MAX_GROUPS {
        let rest: usize = groups[MAX_GROUPS..]
            .iter()
            .map(|(_, tests)| tests.len())
            .sum();
        out.push_str(&format!(
            "- … and {} more group{} ({rest} tests)\n",
            groups.len() - MAX_GROUPS,
            plural(groups.len() - MAX_GROUPS)
        ));
    }
}

fn render_host_conditions(
    out: &mut String,
    row: &CadenceRow,
    groups: &[HostConditionGroup<'_>],
    previous: Option<&CadenceRow>,
    neighbour: Option<&CadenceRow>,
) {
    for group in groups {
        let count = group.tests.len();
        let passed = |other: &CadenceRow| {
            group
                .tests
                .iter()
                .filter(|test| passed_in(other, test) == Some(true))
                .count()
        };
        out.push_str(&format!(
            "\n**HOST CONDITION on `{}`: {}** — {}, so none of them is counted as newly red or still red.\n",
            host(row),
            group.title(row),
            group.reading()
        ));
        if let HostCause::Stall(StallWindow {
            together: Some((from, to)),
            bounded,
            ..
        }) = &group.cause
        {
            out.push_str(&format!(
                "- All {bounded} that ended at a bound were in flight together from {}.\n",
                lane_span(*from, *to, row.lane_started_at_ms)
            ));
        }
        let mut discriminator = match previous {
            Some(previous) => format!(
                "- Discriminator: {} of {count} passed on `{}` at the compared row ({}, commit `{}`)",
                passed(previous),
                host(previous),
                previous.reference,
                short_commit(&previous.commit)
            ),
            None => "- Discriminator: there is no earlier complete row to compare with".to_string(),
        };
        if let Some(neighbour) = neighbour {
            discriminator.push_str(&format!(
                "; {} of {count} passed on `{}` in the same window ({})",
                passed(neighbour),
                host(neighbour),
                neighbour.reference
            ));
        }
        discriminator.push_str(". The same test passing on the same host one tip earlier separates the host from the tree; a rerun here after the condition clears confirms it.\n");
        out.push_str(&discriminator);
        for test in group.tests.iter().take(MAX_IDS_PER_GROUP) {
            out.push_str(&format!("  - `{test}`{}\n", ran_at(row, test)));
        }
        if count > MAX_IDS_PER_GROUP {
            out.push_str(&format!("  - … and {} more\n", count - MAX_IDS_PER_GROUP));
        }
    }
}

fn render_shared_reds(
    out: &mut String,
    row: &CadenceRow,
    groups: &[SharedRed<'_>],
    previous: &CadenceRow,
) {
    for group in groups {
        let count = group.tests.len();
        let mut evidence = format!("red on `{}` at the compared row too", host(previous));
        if let Some(elsewhere) = group.elsewhere {
            evidence.push_str(&format!(
                " and on `{}` in the same window ({})",
                host(elsewhere),
                elsewhere.reference
            ));
        }
        out.push_str(&format!(
            "- **{count} test{}** — `{}` · {evidence}, so it is an intermittent in the tree, not a host condition on `{}`\n",
            plural(count),
            group.condition.face,
            host(row)
        ));
        for test in group.tests.iter().take(MAX_IDS_PER_GROUP) {
            out.push_str(&format!("  - `{test}`\n"));
        }
        if count > MAX_IDS_PER_GROUP {
            out.push_str(&format!("  - … and {} more\n", count - MAX_IDS_PER_GROUP));
        }
    }
}

#[doc(hidden)]
pub fn render_basis(out: &mut String, report: &CadenceReport<'_>, row: &CadenceRow) {
    let (baseline, cross_host) = match report.kind {
        LaneVerdict::PerTest => (
            "so this row is the baseline and every failure is listed as newly red",
            "what differs below may be the two hosts (provisioning, load, toolchain) rather than the tree, and none of it is reported as newly red or green",
        ),
        LaneVerdict::Exit => (
            "so this row is the baseline",
            "a verdict that differs may be the two hosts (provisioning, load, toolchain) rather than the tree",
        ),
    };
    let line = match report.comparison {
        Comparison::Baseline => format!(
            "nothing. No earlier complete whole-suite row on main exists for {} on {}, {baseline}.",
            report.check, report.platform
        ),
        Comparison::SameExecutor { previous, .. } => format!(
            "{}, the previous {} (commit `{}`, ran {} earlier)",
            previous.reference,
            armed(previous),
            short_commit(&previous.commit),
            age(row.ran_at_ms, previous.ran_at_ms)
        ),
        Comparison::OtherExecutor { previous } => format!(
            "{}, the {} (commit `{}`, ran {} earlier). No earlier complete row exists on `{}`, so this is a **cross-host comparison**: {cross_host}.",
            previous.reference,
            armed(previous),
            short_commit(&previous.commit),
            age(row.ran_at_ms, previous.ran_at_ms),
            host(row)
        ),
        Comparison::AnyExecutor { previous } => format!(
            "{}, the {} (commit `{}`, ran {} earlier). This row names no executor, so the comparison may cross hosts.",
            previous.reference,
            armed(previous),
            short_commit(&previous.commit),
            age(row.ran_at_ms, previous.ran_at_ms)
        ),
        Comparison::Unavailable { cause, known } => {
            let mut line = format!(
                "unknown. {cause}, so this row is not a baseline: nothing below is reported as moved, and no merges are listed since a compared row."
            );
            if let Some(known) = known {
                line.push_str(&format!(
                    " History exists: the newest complete row on {} is {}, the {} (commit `{}`, ran {} earlier), not compared with because this host's own previous row could not be read.",
                    report.platform,
                    known.reference,
                    armed(known),
                    short_commit(&known.commit),
                    age(row.ran_at_ms, known.ran_at_ms)
                ));
            }
            line
        }
    };
    out.push_str(&format!("- Compared with: {line}\n"));
    if let Some(previous) = report.comparison.previous() {
        out.push_str(&format!("- Governing configuration: {} → {}. {}\n", revision_label(previous.governing_revision.as_ref()), revision_label(row.governing_revision.as_ref()), if previous.governing_revision.is_none() || row.governing_revision.is_none() { "Definition continuity is unknown." } else if previous.governing_revision != row.governing_revision { if !matches!(row.governing_revision, Some(ConfigRevision::WorkspaceCommit { .. })) { "The governing definition changed; verdict movement is not necessarily a code regression." } else if previous.input_hash == row.input_hash { "The store revision changed; this lane’s effective inputs are unchanged." } else if previous.commit == row.commit { "The measured input hash changed at unchanged code; a changed lane definition requires exact-snapshot evidence." } else { "Code and governing revision changed; effective-input movement does not establish a unique configuration cause." } } else { "The governing revision is unchanged." }));
    }
}

fn render_peer(out: &mut String, report: &CadenceReport<'_>, row: &CadenceRow, reds: usize) {
    let Comparison::SameExecutor {
        previous,
        neighbour,
        peer,
        unread,
    } = report.comparison
    else {
        return;
    };
    if let Some(cause) = &unread.peer {
        out.push_str(&format!(
            "- Same tree on another host: unknown. {cause}, so no red below is attributed to a host.\n"
        ));
    }
    if let Some(cause) = &unread.neighbour {
        out.push_str(&format!(
            "- Other hosts in the window: unknown. {cause}, so no red below is attributed to a host.\n"
        ));
    }
    if unread.any() {
        return;
    }
    if let Some(peer) = peer {
        if !same_configuration_for_host_inference(row, peer) {
            out.push_str(&format!("- Same code on another host: {}, governed by {} rather than {}. Host-only attribution is unavailable across configurations.\n", peer.reference, revision_label(peer.governing_revision.as_ref()), revision_label(row.governing_revision.as_ref())));
            return;
        }
        out.push_str(&format!(
            "- Same tree on another host: {}, the {} (ran {} earlier). Host differences below are measured against it.\n",
            peer.reference,
            armed(peer),
            age(row.ran_at_ms, peer.ran_at_ms)
        ));
        return;
    }
    if reds == 0 {
        return;
    }
    let mut line = format!(
        "- Same tree on another host: none. No other host has run commit `{}` on {}, so no red below is attributed to a host.",
        short_commit(&row.commit),
        report.platform
    );
    if let Some(neighbour) = neighbour {
        let gap = if neighbour.commit == previous.commit {
            Some(report.bracket.merges.len())
        } else {
            report
                .bracket
                .merges
                .iter()
                .position(|merge| merge.commit == neighbour.commit)
                .map(|at| report.bracket.merges.len() - 1 - at)
        };
        let gap = match gap {
            Some(count) => format!(
                "{count} merge{} earlier (listed under **Merges since the compared row**)",
                plural(count)
            ),
            None => "a different tree".to_string(),
        };
        line.push_str(&format!(
            " The nearest other host's row, {} on `{}`, ran commit `{}`, {gap}; a test it passed may have been broken by a merge in between, not by this host.",
            neighbour.reference,
            host(neighbour),
            short_commit(&neighbour.commit)
        ));
    }
    out.push_str(&line);
    out.push('\n');
}

fn render_host_census(
    out: &mut String,
    row: &CadenceRow,
    previous: &CadenceRow,
    peer: &CadenceRow,
) {
    let census = host_census(row, previous, peer);
    let total = census.red_here.len() + census.green_here.len();
    if total == 0 {
        return;
    }
    let (here, there) = (host(row), host(peer));
    out.push_str(&format!(
        "\n**HOST CENSUS against `{there}`: {total}** — these differ from {} (`{there}`, the same commit `{}`, ran {} earlier) but match this host's previous row, so they are a difference between the hosts, not movement in the tree.\n",
        peer.reference,
        short_commit(&peer.commit),
        age(row.ran_at_ms, peer.ran_at_ms)
    ));
    if !census.red_here.is_empty() {
        out.push_str(&format!(
            "- Red on `{here}`, passed on `{there}`: {}\n",
            census.red_here.len()
        ));
        render_tests(out, "  ", &census.red_here);
    }
    if !census.green_here.is_empty() {
        out.push_str(&format!(
            "- Passed on `{here}`, red on `{there}`: {}\n",
            census.green_here.len()
        ));
        render_tests(out, "  ", &census.green_here);
    }
}

fn render_exit_complete(out: &mut String, report: &CadenceReport<'_>, row: &CadenceRow) {
    let previous = report.comparison.previous();
    let movement = match previous {
        None if matches!(report.comparison, Comparison::Unavailable { .. }) => {
            "movement unknown: the compared row could not be read".to_string()
        }
        None => "baseline".to_string(),
        Some(previous) => {
            let moved = match (previous.verdict_passed, row.verdict_passed) {
                (true, false) => "newly red",
                (false, false) => "still red",
                (false, true) => "newly green",
                (true, true) => "still green",
            };
            match report.comparison {
                Comparison::OtherExecutor { previous } => {
                    format!("{moved}, cross-host against `{}`", host(previous))
                }
                _ => moved.to_string(),
            }
        }
    };
    out.push_str(&format!(
        "**Main cadence · {} · {} on `{}` · `{}`: {} — {movement}**\n\n",
        report.check,
        report.platform,
        host(row),
        short_commit(&row.commit),
        verdict_clause(row, LaneVerdict::Exit)
    ));
    row_identity(out, row, LaneVerdict::Exit);
    render_basis(out, report, row);
    if !row.verdict_passed {
        render_output_tail(out, row);
    }
    if previous.is_some() {
        render_bracket(out, "Merges since the compared row", report.bracket);
    }
}

fn render_complete(out: &mut String, report: &CadenceReport<'_>, row: &CadenceRow) {
    if report.kind == LaneVerdict::Exit {
        return render_exit_complete(out, report, row);
    }
    if let Comparison::Unavailable { .. } = report.comparison {
        return render_uncompared(out, report, row);
    }
    let previous = report.comparison.previous();
    let (neighbour, peer, cross_host) = match report.comparison {
        Comparison::SameExecutor {
            neighbour, peer, ..
        } => (neighbour.as_deref(), peer.as_deref(), None),
        Comparison::OtherExecutor { previous } => (None, None, Some(host(previous))),
        Comparison::Baseline | Comparison::AnyExecutor { .. } | Comparison::Unavailable { .. } => {
            (None, None, None)
        }
    };
    let peer = peer.filter(|peer| same_configuration_for_host_inference(row, peer));
    let neighbour = neighbour.filter(|other| same_configuration_for_host_inference(row, other));
    let diff = row_diff(row, report.comparison);
    let newly_red = group_size(&diff.newly_red);
    let first_red = group_size(&diff.first_red);
    let mut headline = headline_clause(row, LaneVerdict::PerTest);
    if !diff.host_conditions.is_empty() {
        let conditions: Vec<String> = diff
            .host_conditions
            .iter()
            .map(HostConditionGroup::headline)
            .collect();
        headline.push_str(&format!(" — {}", conditions.join("; ")));
    }
    let mut movement = match cross_host {
        Some(other) => format!(
            "cross-host against `{other}`: {newly_red} red here only, {} green here only",
            diff.newly_green.len()
        ),
        None => format!(
            "{newly_red} newly red, {} newly green",
            diff.newly_green.len()
        ),
    };
    if first_red + diff.first_green.len() > 0 {
        movement.push_str(&format!(
            " · first observed here: {first_red} red, {} green",
            diff.first_green.len()
        ));
    }
    if !diff.removed.is_empty() {
        movement.push_str(&format!(" · {} removed", diff.removed.len()));
    }
    if !diff.newly_skipped.is_empty() {
        movement.push_str(&format!(" · {} newly skipped", diff.newly_skipped.len()));
    }
    if diff.audit_newly_red.len() + diff.audit_newly_green.len() > 0 {
        movement.push_str(&format!(
            " · plan audit: {} newly red, {} newly green",
            diff.audit_newly_red.len(),
            diff.audit_newly_green.len()
        ));
    }
    out.push_str(&format!(
        "**Main cadence · {} · {} on `{}` · `{}`: {headline} — {movement}**\n\n",
        report.check,
        report.platform,
        host(row),
        short_commit(&row.commit)
    ));
    row_identity(out, row, LaneVerdict::PerTest);
    render_basis(out, report, row);
    render_peer(out, report, row, newly_red + first_red);
    render_host_conditions(out, row, &diff.host_conditions, previous, neighbour);
    render_plan_audit(out, row, Some(&diff));
    if newly_red > 0 {
        let title = match cross_host {
            Some(other) => format!("RED HERE, NOT RED ON `{other}`"),
            None => "NEWLY RED".to_string(),
        };
        out.push_str(&format!(
            "\n**{title}: {newly_red} test{} in {} failure group{}**\n",
            plural(newly_red),
            diff.newly_red.len(),
            plural(diff.newly_red.len())
        ));
        render_groups(out, &diff.newly_red, peer);
    }
    if first_red > 0 {
        out.push_str(&format!(
            "\n**FIRST OBSERVATION ON THIS HOST: RED · {first_red} test{} in {} failure group{}** — no row in the compared observation, so there is no earlier state to have moved from. A merge listed under **Merges since the compared row** added or renamed {}.\n",
            plural(first_red),
            diff.first_red.len(),
            plural(diff.first_red.len()),
            if first_red == 1 { "it" } else { "them" }
        ));
        render_groups(out, &diff.first_red, peer);
    }
    if !diff.newly_green.is_empty() {
        let title = match cross_host {
            Some(other) => format!("GREEN HERE, RED ON `{other}`"),
            None => "NEWLY GREEN".to_string(),
        };
        out.push_str(&format!("\n**{title}: {}**\n", diff.newly_green.len()));
        render_tests(out, "", &diff.newly_green);
    }
    if !diff.first_green.is_empty() {
        out.push_str(&format!(
            "\n**FIRST OBSERVATION ON THIS HOST: GREEN · {}** — no row in the compared observation.\n",
            diff.first_green.len()
        ));
        render_tests(out, "", &diff.first_green);
    }
    if !diff.removed.is_empty() {
        out.push_str(&format!(
            "\n**REMOVED SINCE THE COMPARED ROW: {}** — a row in the compared observation and none in this one (removed or renamed).\n",
            diff.removed.len()
        ));
        render_tests(out, "", &diff.removed);
    }
    if !diff.newly_skipped.is_empty() {
        out.push_str(&format!(
            "\n**NEWLY SKIPPED: {}** — passed in the compared row and skipped in this one, so {} no longer {} anything.\n",
            diff.newly_skipped.len(),
            if diff.newly_skipped.len() == 1 { "it" } else { "they" },
            if diff.newly_skipped.len() == 1 { "covers" } else { "cover" }
        ));
        render_tests(out, "", &diff.newly_skipped);
    }
    if diff.red_now_skipped > 0 {
        let one = diff.red_now_skipped == 1;
        out.push_str(&format!(
            "\n{} previously red test{} skipped in this row, so {} not counted as green.\n",
            diff.red_now_skipped,
            if one { " was" } else { "s were" },
            if one { "it is" } else { "they are" }
        ));
    }
    if let Some(previous) = previous {
        let label = if cross_host.is_some() {
            "Red on both hosts"
        } else {
            "Still red"
        };
        let listed: usize = diff
            .shared_still_red
            .iter()
            .map(|group| group.tests.len())
            .sum();
        let listing = match listed {
            0 => "not listed".to_string(),
            all if all == diff.still_red => "listed below".to_string(),
            some => format!("{some} listed below"),
        };
        out.push_str(&format!("\n**{label}:** {} ({listing})\n", diff.still_red));
        render_shared_reds(out, row, &diff.shared_still_red, previous);
    }
    if let Comparison::SameExecutor {
        previous,
        peer: Some(peer),
        ..
    } = report.comparison
    {
        render_host_census(out, row, previous, peer);
    }
    if previous.is_some() {
        render_bracket(out, "Merges since the compared row", report.bracket);
    }
}

fn render_uncompared(out: &mut String, report: &CadenceReport<'_>, row: &CadenceRow) {
    let nothing = Comparison::Baseline;
    let reds = row_diff(row, &nothing).newly_red;
    out.push_str(&format!(
        "**Main cadence · {} · {} on `{}` · `{}`: {} — movement unknown: the compared row could not be read**\n\n",
        report.check,
        report.platform,
        host(row),
        short_commit(&row.commit),
        headline_clause(row, LaneVerdict::PerTest)
    ));
    row_identity(out, row, LaneVerdict::PerTest);
    render_basis(out, report, row);
    render_plan_audit(out, row, None);
    let count = group_size(&reds);
    if count > 0 {
        out.push_str(&format!(
            "\n**RED IN THIS ROW: {count} test{} in {} failure group{}** — whether each is new or was already red is unknown without the compared row.\n",
            plural(count),
            reds.len(),
            plural(reds.len())
        ));
        render_groups(out, &reds, None);
    }
}

fn render_plan_audit(out: &mut String, row: &CadenceRow, diff: Option<&RowDiff<'_>>) {
    let Some(audit) = &row.plan_audit else {
        return;
    };
    if !audit.evaluated {
        out.push_str(&format!(
            "\n**Plan audit: not evaluated** ({}). The tests' verdict stands without it. This row is not a clean audit, and it moved no finding either way.\n",
            audit.note.as_deref().unwrap_or("no reason recorded")
        ));
        return;
    }
    let gating = row.audit_gating();
    if gating > 0 {
        let movement = diff.map_or_else(
            || "movement unknown".to_string(),
            |diff| {
                format!(
                    "{} newly red, {} still red",
                    diff.audit_newly_red.len(),
                    diff.audit_still_red
                )
            },
        );
        out.push_str(&format!(
            "\n**PLAN AUDIT: {gating} gating finding{}** ({movement}). A finding is a statement that walks a wide row; its identity is file, rule, table and statement hash.\n",
            plural(gating)
        ));
        for (finding, detail) in audit.gating() {
            out.push_str(&format!("- `{finding}` ({})", detail.status));
            if let Some(issue) = &detail.issue {
                out.push_str(&format!(", {issue}"));
            }
            out.push('\n');
            if let Some(excerpt) = &detail.excerpt {
                out.push_str(&format!("```\n{excerpt}\n```\n"));
            }
        }
    }
    if let Some(diff) = diff.filter(|diff| !diff.audit_newly_green.is_empty()) {
        out.push_str(&format!(
            "\n**PLAN AUDIT NEWLY GREEN: {}**\n",
            diff.audit_newly_green.len()
        ));
        render_tests(out, "", &diff.audit_newly_green);
    }
}

#[derive(Clone, Copy)]
enum Unobserved {
    Death,
    NoVerdict,
    Restart { stopped_at_unix_ms: i64 },
    Withdrawn,
}

fn render_incomplete(
    out: &mut String,
    report: &CadenceReport<'_>,
    row: Option<&CadenceRow>,
    cause: &str,
    class: Unobserved,
) {
    let tip = report
        .commit
        .or(row.map(|row| row.commit.as_str()))
        .map(|commit| format!(" · `{}`", short_commit(commit)))
        .unwrap_or_default();
    match class {
        Unobserved::Restart { stopped_at_unix_ms } => {
            out.push_str(&format!(
                "⏸️ **MAIN CADENCE PASS CANCELLED BY RESTART · {} · {}{tip}** — the runner began stopping at {} while this lane ran. Main stays unobserved for {} on {} until the pass the runner arms at boot completes.\n\n",
                report.check,
                report.platform,
                stamp(stopped_at_unix_ms),
                report.check,
                report.platform
            ));
            out.push_str("- Cause class: **cancelled by restart** — Cairn's own runner stopped mid-pass. Nothing died and nothing failed: neither the tree nor a machine was judged, and no row was recorded.\n");
            out.push_str("- Re-arm: at boot the runner arms this lane again for whatever main is then, and that pass's report cites this one.\n");
        }
        Unobserved::Withdrawn => {
            out.push_str(&format!(
                "⏸️ **MAIN CADENCE PASS CANCELLED · {} · {}{tip}** — Cairn cancelled this lane on purpose before it produced a verdict. Main stays unobserved for {} on {} until the next pass completes.\n\n",
                report.check, report.platform, report.check, report.platform
            ));
            out.push_str("- Cause class: **cancelled** — neither the tree nor a machine was judged, and no row was recorded.\n");
        }
        Unobserved::Death | Unobserved::NoVerdict => {
            out.push_str(&format!(
                "🚨 **MAIN CADENCE DID NOT COMPLETE · {} · {}{tip}** — main is unobserved for {} on {} until a cadence row completes.\n\n",
                report.check, report.platform, report.check, report.platform
            ));
            if matches!(class, Unobserved::Death) {
                out.push_str("- Cause class: **death** — the lane died before it produced a verdict (the execution side of the seam: no machine, capacity, infrastructure, a stalled or killed run or compile).\n");
            } else if report.kind == LaneVerdict::Exit {
                out.push_str("- Cause class: **no-verdict** — the lane ran to an exit, but its result does not vouch for having measured anything (the testing side of the seam: it selected nothing, or stopped before it finished). It is not green.\n");
            } else {
                out.push_str("- Cause class: **no-verdict** — the lane ran to an exit, but its result is not a per-test verdict (the testing side of the seam: a test target that did not compile, zero tests, an incomplete enumeration). It is not green.\n");
            }
        }
    }
    out.push_str(&format!("- Cause: {cause}\n"));
    if let Some(row) = row {
        row_identity(out, row, report.kind);
        render_output_tail(out, row);
    }
    let since = |previous: &CadenceRow| {
        format!(
            "commit `{}`, ran {} ago",
            short_commit(&previous.commit),
            age(report.now_ms, previous.ran_at_ms)
        )
    };
    match report.comparison {
        Comparison::Baseline => out.push_str(&format!(
            "- Last complete row: none. No complete whole-suite row on main has ever been recorded for {} on {}.\n",
            report.check, report.platform
        )),
        Comparison::SameExecutor { previous, .. } => out.push_str(&format!(
            "- Last complete row: {}, the previous {}, at {}.\n",
            previous.reference,
            armed(previous),
            since(previous)
        )),
        Comparison::OtherExecutor { previous } => out.push_str(&format!(
            "- Last complete row: none on `{}`. The newest complete row on {} is {}, the {}, at {}.\n",
            row.map_or("this executor", host),
            report.platform,
            previous.reference,
            armed(previous),
            since(previous)
        )),
        Comparison::AnyExecutor { previous } => out.push_str(&format!(
            "- Last complete row: {}, the {} (the newest on {}, any executor), at {}.\n",
            previous.reference,
            armed(previous),
            report.platform,
            since(previous)
        )),
        Comparison::Unavailable { cause, known } => {
            out.push_str(&format!(
                "- Last complete row: unknown. {cause}, which does not mean none exists, so no merge list is given.\n"
            ));
            if let Some(known) = known {
                out.push_str(&format!(
                    "- Newest complete row on {}: {}, the {}, at {}. It shows history exists; it is not the compared row.\n",
                    report.platform,
                    known.reference,
                    armed(known),
                    since(known)
                ));
            }
        }
    }
    if let Comparison::SameExecutor {
        unread: Unread {
            neighbour: Some(cause),
            ..
        },
        ..
    } = report.comparison
    {
        out.push_str(&format!(
            "- Covered through: unknown. {cause}, so how far another host's row covers main is not known, and no merge list is given.\n"
        ));
    }
    if let (Some(previous), Some(covering)) =
        (report.comparison.previous(), report.comparison.coverage())
    {
        if covering.id != previous.id {
            out.push_str(&format!(
                "- Covered through: {}, the {}, at {}, the newest complete row on {} on any executor. A merge is covered when any host's complete whole-suite row includes it, whoever armed the run, so the list below starts there.\n",
                covering.reference,
                armed(covering),
                since(covering),
                report.platform
            ));
        }
    }
    if report.comparison.coverage().is_some() && report.commit.is_some() {
        render_bracket(
            out,
            "Merges not covered by a complete row on any executor",
            report.bracket,
        );
    }
}

#[doc(hidden)]
pub fn render_report(report: &CadenceReport<'_>) -> String {
    let mut out = String::new();
    match report.verdict {
        CadenceVerdict::Complete(row) => render_complete(&mut out, report, row),
        CadenceVerdict::ConfigurationWarning { cause } => {
            out.push_str(&format!(
                "**MAIN CADENCE · {} · {}** — no verdict; not run.\n\n{cause}\n",
                report.check, report.platform,
            ));
        }
        CadenceVerdict::AwaitingAdoption { .. } => {
            out.push_str(&format!(
                "**MAIN CADENCE · {} · {}** — {}.\n",
                report.check,
                report.platform,
                outcome_summary(report.kind, report.verdict)
            ));
        }
        CadenceVerdict::NoVerdict { row, cause } => render_incomplete(
            &mut out,
            report,
            row.as_ref(),
            &truncate(cause, MAX_CAUSE_CHARS),
            Unobserved::NoVerdict,
        ),
        CadenceVerdict::Death { row, cause } => render_incomplete(
            &mut out,
            report,
            row.as_ref(),
            &truncate(cause, MAX_CAUSE_CHARS),
            Unobserved::Death,
        ),
        CadenceVerdict::Cancelled {
            cause,
            stopped_at_unix_ms,
        } => render_incomplete(
            &mut out,
            report,
            None,
            &truncate(cause, MAX_CAUSE_CHARS),
            Unobserved::Restart {
                stopped_at_unix_ms: *stopped_at_unix_ms,
            },
        ),
        CadenceVerdict::Withdrawn { cause } => render_incomplete(
            &mut out,
            report,
            None,
            &truncate(cause, MAX_CAUSE_CHARS),
            Unobserved::Withdrawn,
        ),
    }
    if let Some(interruption) = report.rearmed {
        out.push_str(&format!(
            "\n- Re-armed at boot: this pass succeeds {interruption}.\n"
        ));
    }
    out
}

pub fn render_still_held(report: &CadenceReport<'_>, since_ms: i64) -> String {
    let (class, cause) = match report.verdict {
        CadenceVerdict::NoVerdict { cause, .. } => ("no-verdict", cause),
        CadenceVerdict::Death { cause, .. } => ("death", cause),
        CadenceVerdict::Complete(_)
        | CadenceVerdict::Cancelled { .. }
        | CadenceVerdict::Withdrawn { .. }
        | CadenceVerdict::AwaitingAdoption { .. }
        | CadenceVerdict::ConfigurationWarning { .. } => return render_report(report),
    };
    let tip = report
        .commit
        .map(|commit| format!(" · `{}`", short_commit(commit)))
        .unwrap_or_default();
    format!(
        "🚨 **MAIN CADENCE STILL HELD · {check} · {platform}{tip}** — still held for {held}: the {class} first announced at {since} has not changed, and main is unobserved for {check} on {platform} until a cadence row completes.\n\n- Cause: {cause}\n- Repeats: every attempt since {since} is on the project overview and was not posted. The next notice is a changed cause, the first complete row, or this line again in {bound}.\n",
        check = report.check,
        platform = report.platform,
        held = age(report.now_ms, since_ms),
        since = stamp(since_ms),
        cause = truncate(cause, MAX_CAUSE_CHARS),
        bound = age(SILENCE_BOUND_MS, 0),
    )
}
