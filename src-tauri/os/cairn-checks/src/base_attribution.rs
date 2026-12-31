use std::collections::{BTreeMap, HashMap, HashSet};
use std::future::Future;
use std::path::Path;
use std::sync::{Arc, LazyLock, Mutex};
use std::time::{Duration, Instant};

use cairn_common::wire_vocabulary::PlatformSpec;
use cairn_core_base::storage::check_lane_adoptions::RETIRED_CANDIDATE_CADENCE;
use cairn_core_base::storage::LocalDb;
use cairn_db::storage::RowExt;
use cairn_domain::CheckCommand;

use crate::cache::{CheckResultCacheEntry, OBSERVED_INFRA_FAILURE_BOUND};
use crate::cadence_rows::{rates_on_chain, row_at_base, BaseMatch, BaseRowRead, TestRate};
use crate::check_identity::verdict_platforms;
use crate::check_parsers::{shown_failure_names, ParsedCheckResult, PLAN_AUDIT_FAILURE_PREFIX};
use crate::corroboration::{ExecutorNames, PER_TEST_WHOLE_SUITE};
use crate::main_ancestry::{first_parent_ancestry, MainChain};
use crate::main_report::{failure_signature, CadenceRow, TestOutcome};
use crate::outcome::CheckOutcome;
use crate::verdict::{row_existence, LaneExistence};

#[doc(hidden)]
pub struct JobCoords {
    #[doc(hidden)]
    pub project_id: String,
    #[doc(hidden)]
    pub repository_path: String,
    #[doc(hidden)]
    pub branch: String,
    #[doc(hidden)]
    pub base_branch: Option<String>,
    #[doc(hidden)]
    pub project_key: String,
    #[doc(hidden)]
    pub number: i32,
    #[doc(hidden)]
    pub exec_seq: i32,
    #[doc(hidden)]
    pub node_segment: String,
    #[doc(hidden)]
    pub parent_segment: Option<String>,
    #[doc(hidden)]
    pub is_workflow: bool,
}

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
#[doc(hidden)]
pub struct BranchFailure {
    pub name: String,
    pub signature: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BaseAttribution {
    pub base: String,
    pub platform: String,
    pub check: String,
    pub trusted: Vec<String>,
    pub base_row: BaseRow,
    pub base_tree_unread: bool,
    pub red_at_base: Vec<String>,
    pub failing_differently: Vec<FailingDifferently>,
    pub green_at_base: Vec<String>,
    pub intermittent_on_main: Vec<RateOnMain>,
    pub main_rate_unread: Option<String>,
    pub unknown_at_base: Vec<String>,
    pub red_at_base_elsewhere: Vec<ElsewhereAtBase>,
    pub elsewhere_unread: Option<String>,
    pub other_jobs: Vec<OtherJobFailure>,
    pub other_jobs_unread: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize)]
#[serde(tag = "state", rename_all = "camelCase")]
#[doc(hidden)]
pub enum BaseRow {
    Found(MainRow),
    Absent,
    Inconclusive { platforms: Vec<String> },
    NotAtBase,
    Untrusted,
    Unread { error: String },
}

impl BaseRow {
    #[doc(hidden)]
    pub fn found(&self) -> Option<&MainRow> {
        match self {
            BaseRow::Found(row) => Some(row),
            _ => None,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize)]
#[serde(rename_all = "camelCase")]
#[doc(hidden)]
pub struct RateOnMain {
    pub name: String,
    pub red: usize,
    pub ran: usize,
}

#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize)]
#[serde(rename_all = "camelCase")]
#[doc(hidden)]
pub struct MainRow {
    pub commit: String,
    pub observation: String,
    pub platform: String,
    pub matched: BaseMatch,
}

#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize)]
#[serde(rename_all = "camelCase")]
#[doc(hidden)]
pub struct FailingDifferently {
    pub name: String,
    pub here: String,
    pub at_base: String,
}

#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize)]
#[serde(rename_all = "camelCase")]
#[doc(hidden)]
pub struct ElsewhereAtBase {
    pub platform: String,
    pub observation: String,
    pub red: Vec<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize)]
#[serde(rename_all = "camelCase")]
#[doc(hidden)]
pub struct OtherJobFailure {
    pub name: String,
    pub observation: String,
    pub commit: String,
    pub platform: String,
    pub cadence: String,
    pub signature: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub same_failure: Option<bool>,
    #[serde(skip)]
    pub job: String,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Serialize)]
#[serde(rename_all = "camelCase")]
pub enum LineKind {
    GreenAtBase,
    FailingDifferently,
    UnknownAtBase,
    RedAtBase,
    Intermittent,
    Elsewhere,
    Unread,
}

#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize)]
#[serde(rename_all = "camelCase")]
#[doc(hidden)]
pub struct AttributionLine {
    pub kind: LineKind,
    pub text: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub observation: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub remedy: Option<String>,
}

impl serde::Serialize for BaseAttribution {
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        #[derive(serde::Serialize)]
        #[serde(rename_all = "camelCase")]
        struct View<'a> {
            base: &'a str,
            platform: &'a str,
            check: &'a str,
            trusted_platforms: &'a [String],
            base_row: &'a BaseRow,
            #[serde(skip_serializing_if = "std::ops::Not::not")]
            base_tree_unread: bool,
            red_at_base: &'a [String],
            failing_differently: &'a [FailingDifferently],
            green_at_base: &'a [String],
            intermittent_on_main: &'a [RateOnMain],
            #[serde(skip_serializing_if = "Option::is_none")]
            main_rate_unread: Option<&'a str>,
            unknown_at_base: &'a [String],
            red_at_base_elsewhere: &'a [ElsewhereAtBase],
            #[serde(skip_serializing_if = "Option::is_none")]
            elsewhere_unread: Option<&'a str>,
            other_jobs: &'a [OtherJobFailure],
            #[serde(skip_serializing_if = "Option::is_none")]
            other_jobs_unread: Option<&'a str>,
            accounted_by_base: bool,
            compared: String,
            headline: String,
            lines: Vec<AttributionLine>,
        }
        View {
            base: &self.base,
            platform: &self.platform,
            check: &self.check,
            trusted_platforms: &self.trusted,
            base_row: &self.base_row,
            base_tree_unread: self.base_tree_unread,
            red_at_base: &self.red_at_base,
            failing_differently: &self.failing_differently,
            green_at_base: &self.green_at_base,
            intermittent_on_main: &self.intermittent_on_main,
            main_rate_unread: self.main_rate_unread.as_deref(),
            unknown_at_base: &self.unknown_at_base,
            red_at_base_elsewhere: &self.red_at_base_elsewhere,
            elsewhere_unread: self.elsewhere_unread.as_deref(),
            other_jobs: &self.other_jobs,
            other_jobs_unread: self.other_jobs_unread.as_deref(),
            accounted_by_base: self.accounted_by_base(),
            compared: self.compared(),
            headline: self.headline(),
            lines: self.lines(),
        }
        .serialize(serializer)
    }
}

enum Observed {
    Red(Option<String>),
    Green,
}

#[doc(hidden)]
pub fn partition(
    base: &str,
    platform: &str,
    check: &str,
    failures: &[BranchFailure],
    read: Result<Option<(&CadenceRow, BaseMatch)>, String>,
) -> BaseAttribution {
    let (base_row, row) = match read {
        Ok(Some((row, matched))) => (
            BaseRow::Found(MainRow {
                commit: row.commit.clone(),
                observation: row.reference.clone(),
                platform: row.platform.clone(),
                matched,
            }),
            Some(row),
        ),
        Ok(None) => (BaseRow::Absent, None),
        Err(error) => (BaseRow::Unread { error }, None),
    };
    let mut attribution = BaseAttribution {
        base: base.to_string(),
        platform: platform.to_string(),
        check: check.to_string(),
        trusted: vec![platform.to_string()],
        base_row,
        base_tree_unread: false,
        red_at_base: Vec::new(),
        failing_differently: Vec::new(),
        green_at_base: Vec::new(),
        intermittent_on_main: Vec::new(),
        main_rate_unread: None,
        unknown_at_base: Vec::new(),
        red_at_base_elsewhere: Vec::new(),
        elsewhere_unread: None,
        other_jobs: Vec::new(),
        other_jobs_unread: None,
    };
    for failure in failures {
        let name = failure.name.clone();
        match row.and_then(|row| observed(row, &name)) {
            None => attribution.unknown_at_base.push(name),
            Some(Observed::Green) => attribution.green_at_base.push(name),
            Some(Observed::Red(at_base_signature)) => {
                match differing(failure.signature.as_deref(), at_base_signature.as_deref()) {
                    Some((here, there)) => {
                        attribution.failing_differently.push(FailingDifferently {
                            name,
                            here: here.to_string(),
                            at_base: there.to_string(),
                        })
                    }
                    None => attribution.red_at_base.push(name),
                }
            }
        }
    }
    attribution
}

fn observed(row: &CadenceRow, name: &str) -> Option<Observed> {
    match name.strip_prefix(PLAN_AUDIT_FAILURE_PREFIX) {
        Some(finding) => audit_standing(row, finding),
        None => match row.tests.get(name)? {
            TestOutcome::Failed(failure) => {
                Some(Observed::Red(known_signature(&failure.signature)))
            }
            TestOutcome::Passed => Some(Observed::Green),
            TestOutcome::Skipped => None,
        },
    }
}

fn audit_standing(row: &CadenceRow, finding: &str) -> Option<Observed> {
    let audit = row.plan_audit.as_ref().filter(|audit| audit.evaluated)?;
    Some(if audit.gates(finding) {
        Observed::Red(None)
    } else {
        Observed::Green
    })
}

const NO_EXCERPT: &str = "(no failure excerpt)";

#[doc(hidden)]
pub fn known_signature(signature: &str) -> Option<String> {
    (!signature.is_empty() && signature != NO_EXCERPT).then(|| signature.to_string())
}

fn differing<'a>(here: Option<&'a str>, there: Option<&'a str>) -> Option<(&'a str, &'a str)> {
    match (here, there) {
        (Some(here), Some(there)) if here != there => Some((here, there)),
        _ => None,
    }
}

fn short(commit: &str) -> &str {
    commit.get(..12).unwrap_or(commit)
}

fn plural(count: usize, one: &'static str, many: &'static str) -> &'static str {
    if count == 1 {
        one
    } else {
        many
    }
}

impl BaseAttribution {
    #[doc(hidden)]
    pub fn with_main_rates(mut self, rates: Result<HashMap<String, TestRate>, String>) -> Self {
        let rates = match rates {
            Ok(rates) => rates,
            Err(error) => {
                if !self.green_at_base.is_empty() {
                    self.main_rate_unread = Some(error);
                }
                return self;
            }
        };
        let (intermittent, green): (Vec<String>, Vec<String>) =
            std::mem::take(&mut self.green_at_base)
                .into_iter()
                .partition(|name| rates.get(name).is_some_and(|rate| rate.red > 0));
        self.green_at_base = green;
        self.intermittent_on_main = intermittent
            .into_iter()
            .map(|name| {
                let rate = rates[&name];
                RateOnMain {
                    name,
                    red: rate.red,
                    ran: rate.ran,
                }
            })
            .collect();
        self
    }

    #[doc(hidden)]
    pub fn with_elsewhere(mut self, elsewhere: Result<Vec<ElsewhereAtBase>, String>) -> Self {
        match elsewhere {
            Ok(rows) => self.red_at_base_elsewhere = rows,
            Err(error) => self.elsewhere_unread = Some(error),
        }
        self
    }

    #[doc(hidden)]
    pub fn with_other_jobs(mut self, other: Result<Vec<OtherJobFailure>, String>) -> Self {
        match other {
            Ok(rows) => self.other_jobs = rows,
            Err(error) => self.other_jobs_unread = Some(error),
        }
        self
    }

    pub fn unanswered_at_base(&self) -> Vec<String> {
        self.unknown_at_base.clone()
    }

    #[doc(hidden)]
    pub fn accounted_by_base(&self) -> bool {
        self.green_at_base.is_empty() && self.unknown_at_base.is_empty()
    }

    pub fn failed_at_base(&self, name: &str) -> bool {
        self.base_row.found().is_some()
            && (self.red_at_base.iter().any(|red| red == name)
                || self.failing_differently.iter().any(|red| red.name == name))
    }

    #[doc(hidden)]
    pub fn headline(&self) -> String {
        let unknown = format!("unknown at base ({})", self.unknown_reason());
        let clauses = [
            (
                self.green_at_base.len(),
                match self.main_rate_unread {
                    Some(_) => "failed here, passed at base (main's recent rate unread)",
                    None => "failed here, passed at base",
                },
            ),
            (
                self.failing_differently.len(),
                "red at base but failing differently",
            ),
            (self.unknown_at_base.len(), unknown.as_str()),
            (self.red_at_base.len(), "red at base"),
            (self.intermittent_on_main.len(), "intermittent on main"),
        ];
        let headline = clauses
            .iter()
            .filter(|(count, _)| *count > 0)
            .map(|(count, text)| format!("{count} {text}"))
            .collect::<Vec<_>>()
            .join("; ");
        match &self.base_row {
            BaseRow::Found(row) if headline.contains("at base") => {
                headline.replacen("at base", &format!("at base on {}", row.platform), 1)
            }
            BaseRow::Found(row) if !headline.is_empty() => {
                format!("{headline} on {}", row.platform)
            }
            _ => headline,
        }
    }

    fn trusted_said(&self) -> String {
        match self.trusted.as_slice() {
            [] => self.platform.clone(),
            trusted => trusted.join(" or "),
        }
    }

    fn unknown_reason(&self) -> String {
        let on = self.trusted_said();
        match &self.base_row {
            BaseRow::Found(_) => "not run at base".to_string(),
            BaseRow::Absent if self.base_tree_unread => {
                format!("no complete run at base on {on}; base tree unread")
            }
            BaseRow::Absent => format!("no complete run at base on {on}"),
            BaseRow::Inconclusive { platforms } => format!(
                "inconclusive: no complete run within the bounded reads at base on {}",
                platforms.join(" or ")
            ),
            BaseRow::NotAtBase => format!("{} is not a check at base", self.check),
            BaseRow::Untrusted => format!("{} trusts no platform's verdict", self.check),
            BaseRow::Unread { .. } => format!("main's runs at base on {on} could not be read"),
        }
    }

    fn base_request(&self) -> Option<String> {
        matches!(
            self.base_row,
            BaseRow::Absent | BaseRow::Inconclusive { .. }
        )
        .then(|| {
            format!(
                "For an answer, request the suite at the base: write cairn:~/checks \
                 {{suite:\"{}\", revision:\"{}\"}}",
                self.check, self.base
            )
        })
    }

    #[doc(hidden)]
    pub fn compared(&self) -> String {
        match &self.base_row {
            BaseRow::Found(row) => {
                let at = format!(
                    "main `{}` on {} ({})",
                    short(&row.commit),
                    row.platform,
                    row.observation
                );
                match row.matched {
                    BaseMatch::Commit => at,
                    BaseMatch::Tree => {
                        format!("{at}, same tree as base `{}`", short(&self.base))
                    }
                }
            }
            BaseRow::Absent | BaseRow::Unread { .. } => format!(
                "base `{}` on {}, no qualifying row",
                short(&self.base),
                self.trusted_said()
            ),
            BaseRow::Inconclusive { .. } => format!(
                "base `{}` on {}, no qualifying row found within the read's bound",
                short(&self.base),
                self.trusted_said()
            ),
            BaseRow::NotAtBase => format!(
                "base `{}`, which does not define {}",
                short(&self.base),
                self.check
            ),
            BaseRow::Untrusted => format!(
                "base `{}`, no trusted platform for {}",
                short(&self.base),
                self.check
            ),
        }
    }

    #[doc(hidden)]
    pub fn lines(&self) -> Vec<AttributionLine> {
        let mut lines = Vec::new();
        let compared = self.base_row.found().map(|row| row.observation.clone());
        let mut push = |kind, text, observation, remedy| {
            lines.push(AttributionLine {
                kind,
                text,
                observation,
                remedy,
            })
        };
        let names = |tests: &[String]| tests.join(", ");
        if !self.green_at_base.is_empty() {
            let named: Vec<String> = self
                .green_at_base
                .iter()
                .map(|name| self.with_other_jobs_named(name))
                .collect();
            push(
                LineKind::GreenAtBase,
                format!(
                    "{} failed here, passed at base, an observed difference and not proof of \
                     cause: {}",
                    self.green_at_base.len(),
                    named.join(", ")
                ),
                compared.clone(),
                None,
            );
        }
        if !self.failing_differently.is_empty() {
            let named: Vec<String> = self
                .failing_differently
                .iter()
                .map(|test| {
                    format!(
                        "{} (here: `{}`; at base: `{}`)",
                        test.name, test.here, test.at_base
                    )
                })
                .collect();
            push(
                LineKind::FailingDifferently,
                format!(
                    "{} red at base but failing differently here: {}",
                    self.failing_differently.len(),
                    named.join(", ")
                ),
                compared.clone(),
                None,
            );
        }
        if !self.red_at_base.is_empty() {
            let (shown, capped) = shown_failure_names(&self.red_at_base);
            let more = match capped {
                0 => String::new(),
                more => format!(", +{more} more, every one red in the run at base"),
            };
            push(
                LineKind::RedAtBase,
                format!(
                    "{} red at base: {}{more}",
                    self.red_at_base.len(),
                    shown.join(", ")
                ),
                compared.clone(),
                None,
            );
        }
        if !self.intermittent_on_main.is_empty() {
            let rated: Vec<String> = self
                .intermittent_on_main
                .iter()
                .map(|rate| {
                    format!(
                        "{} (red on {} of the last {} main runs that ran it)",
                        rate.name, rate.red, rate.ran
                    )
                })
                .collect();
            push(
                LineKind::Intermittent,
                format!(
                    "{} passed at base but red on recent main runs (intermittent on main): {}",
                    self.intermittent_on_main.len(),
                    rated.join(", ")
                ),
                compared.clone(),
                None,
            );
        }
        if !self.unknown_at_base.is_empty() {
            let count = self.unknown_at_base.len();
            let tests = names(&self.unknown_at_base);
            match &self.base_row {
                BaseRow::Found(row) => push(
                    LineKind::UnknownAtBase,
                    format!(
                        "{count} unknown at base: the run at base did not run {} (new on this \
                         branch, or skipped there): {tests}",
                        plural(count, "it", "them")
                    ),
                    Some(row.observation.clone()),
                    None,
                ),
                BaseRow::Absent => {
                    let tree = if self.base_tree_unread {
                        " (the base's tree could not be read, so only a run at the base commit \
                         was looked for)"
                    } else {
                        ""
                    };
                    push(
                        LineKind::UnknownAtBase,
                        format!(
                            "{count} unknown at base: no complete {} run at base on {}{tree}: \
                             {tests}",
                            self.check,
                            self.trusted_said()
                        ),
                        None,
                        self.base_request(),
                    );
                }
                BaseRow::Inconclusive { platforms } => push(
                    LineKind::UnknownAtBase,
                    format!(
                        "{count} unknown at base: no complete {} run was found at base on {}, \
                         but the bounded reads at the base commit or of its tree on {} came back \
                         full, so older runs were not read: {tests}",
                        self.check,
                        self.trusted_said(),
                        platforms.join(" or ")
                    ),
                    None,
                    self.base_request(),
                ),
                BaseRow::NotAtBase => push(
                    LineKind::UnknownAtBase,
                    format!(
                        "{count} unknown at base: the checks contract at base does not define {}, \
                         so no run at the base answers for it: {tests}",
                        self.check
                    ),
                    None,
                    None,
                ),
                BaseRow::Untrusted => push(
                    LineKind::UnknownAtBase,
                    format!(
                        "{count} unknown at base: {} declares an empty verdictPlatforms, so no \
                         platform's run is its verdict: {tests}",
                        self.check
                    ),
                    None,
                    None,
                ),
                BaseRow::Unread { error } => push(
                    LineKind::UnknownAtBase,
                    format!(
                        "{count} unknown at base: main's runs at base on {} could not be read \
                         ({error}): {tests}",
                        self.trusted_said()
                    ),
                    None,
                    None,
                ),
            }
        }
        for elsewhere in &self.red_at_base_elsewhere {
            push(
                LineKind::Elsewhere,
                format!(
                    "{} red at base on {}, another platform's run and not a {} verdict: {}",
                    elsewhere.red.len(),
                    elsewhere.platform,
                    self.platform,
                    names(&elsewhere.red)
                ),
                Some(elsewhere.observation.clone()),
                None,
            );
        }
        if let Some(error) = &self.main_rate_unread {
            push(
                LineKind::Unread,
                format!(
                    "main's recent runs could not be read for the {} that passed at base, so \
                     whether main fails them now and then is unknown: {error}",
                    self.green_at_base.len()
                ),
                None,
                None,
            );
        }
        if let Some(error) = &self.elsewhere_unread {
            push(
                LineKind::Unread,
                format!("runs at base on other platforms could not be read: {error}"),
                None,
                None,
            );
        }
        if let Some(error) = &self.other_jobs_unread {
            push(
                LineKind::Unread,
                format!(
                    "other jobs' recent runs could not be read, so whether the tests that passed \
                     at base fail elsewhere is unknown: {error}"
                ),
                None,
                None,
            );
        }
        lines
    }

    fn with_other_jobs_named(&self, name: &str) -> String {
        let rows: Vec<&OtherJobFailure> = self
            .other_jobs
            .iter()
            .filter(|row| row.name == name)
            .collect();
        if rows.is_empty() {
            return name.to_string();
        }
        let jobs = rows
            .iter()
            .map(|row| row.job.as_str())
            .collect::<HashSet<_>>()
            .len();
        let cited: Vec<String> = rows
            .iter()
            .take(OTHER_JOBS_SHOWN)
            .map(|row| {
                let failure = match row.same_failure {
                    Some(true) => "the same failure".to_string(),
                    _ => format!("`{}`", row.signature),
                };
                format!(
                    "{} at `{}` on {}, a {} row, {failure}",
                    row.observation,
                    short(&row.commit),
                    row.platform,
                    row.cadence
                )
            })
            .collect();
        let more = match rows.len().saturating_sub(OTHER_JOBS_SHOWN) {
            0 => String::new(),
            more => format!("; +{more} more"),
        };
        format!(
            "{name} (also red on {} {} of {jobs} other {}: {}{more})",
            rows.len(),
            plural(rows.len(), "row", "rows"),
            plural(jobs, "job", "jobs"),
            cited.join("; ")
        )
    }

    #[doc(hidden)]
    pub fn line_texts(&self) -> Vec<String> {
        let lines = self.lines();
        if lines.is_empty() {
            return Vec::new();
        }
        let compared = self.base_row.found().map(|row| row.observation.as_str());
        std::iter::once(format!("compared against {}", self.compared()))
            .chain(lines.into_iter().map(|line| {
                let mut text = line.text;
                if let Some(observation) = line
                    .observation
                    .as_deref()
                    .filter(|observation| Some(*observation) != compared)
                {
                    text.push_str(&format!(" ({observation})"));
                }
                if let Some(remedy) = line.remedy {
                    text.push_str(&format!(". {remedy}"));
                }
                text
            }))
            .collect()
    }
}

#[doc(hidden)]
pub fn failing_tests(row: &CheckResultCacheEntry) -> Option<Vec<BranchFailure>> {
    let parsed: Option<ParsedCheckResult> = row
        .target_results_json
        .as_deref()
        .and_then(|json| serde_json::from_str(json).ok());
    complete_red_failures(
        row.passed,
        row.failure_kind.is_some(),
        (row.infra_failure_streak >= OBSERVED_INFRA_FAILURE_BOUND)
            .then_some(row.infra_failure_streak),
        parsed.as_ref(),
    )
}

pub fn failing_outcome_tests(outcome: &CheckOutcome) -> Option<Vec<BranchFailure>> {
    complete_red_failures(
        outcome.passed,
        outcome.failure_kind.is_some(),
        outcome.suppressed_after,
        outcome.parsed.as_ref(),
    )
}

#[doc(hidden)]
pub fn complete_red_failures(
    passed: bool,
    died: bool,
    breaker_after: Option<i64>,
    parsed: Option<&ParsedCheckResult>,
) -> Option<Vec<BranchFailure>> {
    if passed || died {
        return None;
    }
    let parsed = parsed?;
    let existence = row_existence(false, None, breaker_after, Some(&parsed.verdict_facts()));
    if !matches!(existence, LaneExistence::Complete)
        || !parsed.is_test_runner()
        || parsed.failures.is_empty()
    {
        return None;
    }
    let messages: HashMap<&str, &str> = parsed
        .tests
        .iter()
        .filter(|test| test.status == "failed")
        .filter_map(|test| Some((test.id.as_str(), test.failure_message.as_deref()?)))
        .collect();
    Some(
        parsed
            .failures
            .iter()
            .map(|failure| BranchFailure {
                name: failure.name.clone(),
                signature: messages
                    .get(failure.name.as_str())
                    .copied()
                    .or(failure.message.as_deref())
                    .and_then(|message| known_signature(&failure_signature(message))),
            })
            .collect(),
    )
}

const ATTRIBUTION_TTL: Duration = Duration::from_secs(60);
const MEMO_LIMIT: usize = 128;

type AttributionKey = (String, String, String, String, String, Vec<BranchFailure>);
type AttributionMemo = Mutex<HashMap<AttributionKey, (Instant, Option<BaseAttribution>)>>;

static ATTRIBUTIONS: LazyLock<AttributionMemo> = LazyLock::new(Default::default);

type ChainKey = (String, String);
type ChainMemo = Mutex<HashMap<ChainKey, Arc<MainChain>>>;

static CHAINS: LazyLock<ChainMemo> = LazyLock::new(Default::default);

fn remember<K: std::hash::Hash + Eq, V>(memo: &Mutex<HashMap<K, V>>, key: K, value: V) {
    let mut memo = memo.lock().unwrap();
    if memo.len() >= MEMO_LIMIT {
        memo.clear();
    }
    memo.insert(key, value);
}

#[doc(hidden)]
#[derive(Clone, Copy)]
pub struct AttributionHost<'a> {
    pub jj_binary_path: &'a str,
    pub config_dir: &'a Path,
    pub names: ExecutorNames<'a>,
}

pub async fn attribute_lanes<'a>(
    host: AttributionHost<'_>,
    base_checks: impl Future<Output = Option<HashMap<String, CheckCommand>>>,
    db: &LocalDb,
    coords: &JobCoords,
    job_id: &str,
    base: &str,
    rows: impl IntoIterator<Item = &'a CheckResultCacheEntry>,
) -> HashMap<String, BaseAttribution> {
    let failing = rows
        .into_iter()
        .filter_map(|row| {
            failing_tests(row).map(|failures| FailingLane {
                check: &row.check_name,
                failures,
                verdict: VerdictSource::Row(row),
            })
        })
        .collect();
    Box::pin(attribute_failing(
        host,
        base_checks,
        db,
        coords,
        job_id,
        base,
        failing,
    ))
    .await
}

pub async fn attribute_outcomes(
    host: AttributionHost<'_>,
    base_checks: impl Future<Output = Option<HashMap<String, CheckCommand>>>,
    db: &LocalDb,
    coords: &JobCoords,
    job_id: &str,
    base: &str,
    outcomes: &[CheckOutcome],
) -> HashMap<String, BaseAttribution> {
    let failing = outcomes
        .iter()
        .filter_map(|outcome| {
            let recorded = outcome.recorded.as_ref()?;
            failing_outcome_tests(outcome).map(|failures| FailingLane {
                check: &outcome.name,
                failures,
                verdict: VerdictSource::Observation(&recorded.id),
            })
        })
        .collect();
    Box::pin(attribute_failing(
        host,
        base_checks,
        db,
        coords,
        job_id,
        base,
        failing,
    ))
    .await
}

struct FailingLane<'a> {
    check: &'a str,
    failures: Vec<BranchFailure>,
    verdict: VerdictSource<'a>,
}

enum VerdictSource<'a> {
    Row(&'a CheckResultCacheEntry),
    Observation(&'a str),
}

// WHY: callers box this, because the `/checks` page read path's future already
// sits at rustc's query depth limit and this chain inline overflows it.
async fn attribute_failing(
    host: AttributionHost<'_>,
    base_checks: impl Future<Output = Option<HashMap<String, CheckCommand>>>,
    db: &LocalDb,
    coords: &JobCoords,
    job_id: &str,
    base: &str,
    failing: Vec<FailingLane<'_>>,
) -> HashMap<String, BaseAttribution> {
    let mut attributions = HashMap::new();
    if failing.is_empty() || base.is_empty() {
        return attributions;
    }
    match cut_from_default_branch(db, coords).await {
        Ok(true) => {}
        Ok(false) => return attributions,
        Err(error) => {
            log::debug!("base attribution: default branch unreadable: {error}");
            return attributions;
        }
    }
    let started = Instant::now();
    let (chain, chain_cached) = match base_chain(host, &coords.repository_path, base).await {
        Ok((chain, cached)) if !chain.is_empty() => (chain, cached),
        Ok(_) => return attributions,
        Err(error) => {
            log::debug!("base attribution: main's chain at {base} unreadable: {error}");
            return attributions;
        }
    };
    let base_tree = match base_tree(host, &coords.repository_path, base).await {
        Ok(tree) => Some(tree),
        Err(error) => {
            log::debug!("base attribution: the tree of {base} is unreadable: {error}");
            None
        }
    };
    let base_checks = base_checks.await;
    let chain_elapsed = started.elapsed();
    let lanes = failing.len();
    let at = BaseAt {
        commit: base,
        tree: base_tree.as_deref(),
        chain: &chain,
    };
    for lane in failing {
        let check = lane.check.to_string();
        let trust = match &base_checks {
            None => BaseTrust::Unread,
            Some(checks) => match checks.get(&check) {
                Some(suite) => BaseTrust::Trusted(verdict_platforms(suite)),
                None => BaseTrust::NotAtBase,
            },
        };
        match attribute_lane(db, coords, job_id, at, lane, trust, host.names).await {
            Ok(Some(attribution)) => {
                attributions.insert(check, attribution);
            }
            Ok(None) => {}
            Err(error) => log::debug!("base attribution for {check} at {base}: {error}"),
        }
    }
    let total = started.elapsed();
    if total >= SLOW_ATTRIBUTION_LOG_THRESHOLD {
        log::info!(
            "base attribution slow job={job_id} base={} chain_ms={} chain_cached={chain_cached} lanes={lanes} ledger_ms={}",
            &base[..base.len().min(12)],
            chain_elapsed.as_millis(),
            (total - chain_elapsed).as_millis(),
        );
    }
    attributions
}

const SLOW_ATTRIBUTION_LOG_THRESHOLD: Duration = Duration::from_secs(1);

#[derive(Clone, Copy)]
#[doc(hidden)]
pub struct BaseAt<'a> {
    pub commit: &'a str,
    pub tree: Option<&'a str>,
    pub chain: &'a MainChain,
}

enum BaseTrust {
    Trusted(Vec<String>),
    NotAtBase,
    Unread,
}

async fn attribute_lane(
    db: &LocalDb,
    coords: &JobCoords,
    job_id: &str,
    base: BaseAt<'_>,
    lane: FailingLane<'_>,
    trust: BaseTrust,
    names: ExecutorNames<'_>,
) -> Result<Option<BaseAttribution>, String> {
    let Some(platform) =
        verdict_platform(db, &coords.project_id, lane.check, &lane.verdict).await?
    else {
        return Ok(None);
    };
    let trusted = match trust {
        BaseTrust::Trusted(trusted) => Some(trusted),
        BaseTrust::NotAtBase => None,
        BaseTrust::Unread => Some(vec![platform.clone()]),
    }
    .map(|mut trusted| {
        trusted.sort_by_key(|trusted| PlatformSpec::of(trusted).os != platform);
        trusted
    });
    let key = (
        coords.project_id.clone(),
        lane.check.to_string(),
        platform.clone(),
        base.commit.to_string(),
        job_id.to_string(),
        lane.failures,
    );
    if let Some((at, attribution)) = ATTRIBUTIONS.lock().unwrap().get(&key) {
        if at.elapsed() < ATTRIBUTION_TTL {
            return Ok(attribution.clone());
        }
    }
    let attribution = attribute_on_chain(
        db,
        Ledger {
            project_id: &coords.project_id,
            project_key: &coords.project_key,
            job_id,
            check: &key.1,
            platform: &platform,
        },
        base,
        trusted.as_deref(),
        &key.5,
        names,
    )
    .await;
    let attribution = Some(attribution);
    remember(&ATTRIBUTIONS, key, (Instant::now(), attribution.clone()));
    Ok(attribution)
}

#[derive(Clone, Copy)]
#[doc(hidden)]
pub struct Ledger<'a> {
    pub project_id: &'a str,
    pub project_key: &'a str,
    pub job_id: &'a str,
    pub check: &'a str,
    pub platform: &'a str,
}

#[doc(hidden)]
pub async fn attribute_on_chain(
    db: &LocalDb,
    ledger: Ledger<'_>,
    base: BaseAt<'_>,
    trusted: Option<&[String]>,
    failures: &[BranchFailure],
    names: ExecutorNames<'_>,
) -> BaseAttribution {
    let partitioned = |read| partition(base.commit, ledger.platform, ledger.check, failures, read);
    let without_row = |base_row| {
        let mut attribution = partitioned(Ok(None));
        attribution.base_row = base_row;
        attribution
    };
    let mut attribution = match trusted {
        None => without_row(BaseRow::NotAtBase),
        Some([]) => without_row(BaseRow::Untrusted),
        Some(trusted) => match row_at_base(
            db,
            ledger.project_id,
            ledger.project_key,
            ledger.check,
            trusted,
            base.commit,
            base.tree,
            ledger.job_id,
            names,
        )
        .await
        {
            Ok(BaseRowRead::Found(row, matched)) => partitioned(Ok(Some((&*row, matched)))),
            Ok(BaseRowRead::Absent) => partitioned(Ok(None)),
            Ok(BaseRowRead::Inconclusive { platforms }) => {
                without_row(BaseRow::Inconclusive { platforms })
            }
            Err(error) => partitioned(Err(error)),
        },
    };
    attribution.base_tree_unread = base.tree.is_none();
    attribution.trusted = trusted.unwrap_or_default().to_vec();
    if let Some(row) = attribution
        .base_row
        .found()
        .cloned()
        .filter(|_| !attribution.green_at_base.is_empty())
    {
        let rates = rates_on_chain(
            db,
            ledger.project_id,
            ledger.check,
            &row.platform,
            trusted.unwrap_or_default(),
            base.chain,
            &attribution.green_at_base,
        )
        .await;
        attribution = attribution.with_main_rates(rates);
    }
    let unanswered = attribution.unanswered_at_base();
    if !unanswered.is_empty() && attribution.base_row != BaseRow::NotAtBase {
        let elsewhere = red_at_base_elsewhere(db, ledger, base.commit, &unanswered).await;
        attribution = attribution.with_elsewhere(elsewhere);
    }
    if !attribution.green_at_base.is_empty() {
        let signatures: HashMap<&str, &str> = failures
            .iter()
            .filter_map(|failure| Some((failure.name.as_str(), failure.signature.as_deref()?)))
            .collect();
        let other = failures_on_other_jobs(
            db,
            ledger,
            base.chain,
            &attribution.green_at_base,
            &signatures,
        )
        .await;
        attribution = attribution.with_other_jobs(other);
    }
    attribution
}

const ELSEWHERE_SCAN: i64 = 16;

const OTHER_JOBS_SCAN: i64 = 32;

const OTHER_JOBS_SHOWN: usize = 3;

fn observation_uri(project_key: &str, handle: &str) -> String {
    format!("cairn://p/{project_key}/check-observations/{handle}")
}

async fn red_at_base_elsewhere(
    db: &LocalDb,
    ledger: Ledger<'_>,
    base: &str,
    tests: &[String],
) -> Result<Vec<ElsewhereAtBase>, String> {
    let params = (
        ledger.project_id.to_string(),
        base.to_string(),
        ledger.check.to_string(),
        ledger.platform.to_string(),
    );
    let read =
        |row: &cairn_db::turso::Row| Ok((row.text(0)?, row.text(1)?, row.text(2)?, row.i64(3)?));
    let mut rows = db
        .query_all(
            format!(
                "SELECT id, CAST(number AS TEXT), LOWER(TRIM(verdict_platform)), ran_at
                   FROM check_result_observations
                  WHERE project_id = ?1 AND commit_sha = ?2 AND check_name = ?3
                    AND complete = 1 AND failure_kind IS NULL AND {PER_TEST_WHOLE_SUITE}
                    AND cadence != '{RETIRED_CANDIDATE_CADENCE}'
                    AND COALESCE(verdict_platform, '') != ''
                    AND LOWER(TRIM(verdict_platform)) != ?4
                  ORDER BY ran_at DESC LIMIT {ELSEWHERE_SCAN}"
            ),
            params.clone(),
            read,
        )
        .await
        .map_err(|error| error.to_string())?;
    rows.extend(
        db.query_all(
            format!(
                "SELECT o.id, CAST(o.number AS TEXT), LOWER(TRIM(o.verdict_platform)), o.ran_at
                   FROM check_main_promotions pm INDEXED BY idx_check_main_promotions_landed
                   JOIN check_result_observations o ON o.id = pm.source_observation_id
                  WHERE pm.project_id = ?1 AND pm.landed_commit_sha = ?2 AND pm.check_name = ?3
                    AND o.complete = 1 AND o.failure_kind IS NULL AND {PER_TEST_WHOLE_SUITE}
                    AND COALESCE(o.verdict_platform, '') != ''
                    AND LOWER(TRIM(o.verdict_platform)) != ?4
                  ORDER BY o.ran_at DESC LIMIT {ELSEWHERE_SCAN}"
            ),
            params,
            read,
        )
        .await
        .map_err(|error| error.to_string())?,
    );
    rows.sort_by_key(|(.., ran_at)| std::cmp::Reverse(*ran_at));
    let mut platforms = HashSet::new();
    let mut elsewhere = Vec::new();
    for (id, handle, platform, _) in rows {
        if !platforms.insert(platform.clone()) {
            continue;
        }
        let red: Vec<String> = failed_among(db, std::slice::from_ref(&id), tests)
            .await?
            .into_iter()
            .map(|failed| failed.test)
            .collect();
        if !red.is_empty() {
            elsewhere.push(ElsewhereAtBase {
                platform,
                observation: observation_uri(ledger.project_key, &handle),
                red,
            });
        }
    }
    Ok(elsewhere)
}

async fn failures_on_other_jobs(
    db: &LocalDb,
    ledger: Ledger<'_>,
    chain: &MainChain,
    tests: &[String],
    signatures: &HashMap<&str, &str>,
) -> Result<Vec<OtherJobFailure>, String> {
    struct Candidate {
        handle: String,
        commit: String,
        platform: String,
        cadence: String,
        job: String,
    }
    let rows = db
        .query_all(
            format!(
                "SELECT id, CAST(number AS TEXT), commit_sha,
                        LOWER(TRIM(COALESCE(verdict_platform, ''))), cadence, COALESCE(job_id, '')
                   FROM check_result_observations
                  WHERE project_id = ?1 AND check_name = ?2 AND verdict = 'failed'
                    AND complete = 1 AND failure_kind IS NULL AND COALESCE(job_id, '') != ?3
                  ORDER BY ran_at DESC LIMIT {OTHER_JOBS_SCAN}"
            ),
            (
                ledger.project_id.to_string(),
                ledger.check.to_string(),
                ledger.job_id.to_string(),
            ),
            |row| {
                Ok((
                    row.text(0)?,
                    Candidate {
                        handle: row.text(1)?,
                        commit: row.text(2)?,
                        platform: row.text(3)?,
                        cadence: row.text(4)?,
                        job: row.text(5)?,
                    },
                ))
            },
        )
        .await
        .map_err(|error| error.to_string())?;
    let candidates: Vec<(String, Candidate)> = rows
        .into_iter()
        .filter(|(_, candidate)| chain.depth(&candidate.commit).is_none())
        .collect();
    if candidates.is_empty() {
        return Ok(Vec::new());
    }
    let ids: Vec<String> = candidates.iter().map(|(id, _)| id.clone()).collect();
    let mut failed: HashMap<String, Vec<Failed>> = HashMap::new();
    for row in failed_among(db, &ids, tests).await? {
        failed.entry(row.observation.clone()).or_default().push(row);
    }
    let mut found = Vec::new();
    for (id, candidate) in &candidates {
        let Some(rows) = failed.remove(id) else {
            continue;
        };
        let by_test: BTreeMap<usize, Failed> = rows
            .into_iter()
            .filter_map(|row| Some((tests.iter().position(|test| *test == row.test)?, row)))
            .collect();
        for row in by_test.into_values() {
            let signature = row
                .excerpt
                .as_deref()
                .map(failure_signature)
                .unwrap_or_else(|| NO_EXCERPT.to_string());
            let same_failure = known_signature(&signature).and_then(|signature| {
                signatures
                    .get(row.test.as_str())
                    .map(|here| *here == signature)
            });
            found.push(OtherJobFailure {
                name: row.test,
                observation: observation_uri(ledger.project_key, &candidate.handle),
                commit: candidate.commit.clone(),
                platform: candidate.platform.clone(),
                cadence: candidate.cadence.clone(),
                signature,
                same_failure,
                job: candidate.job.clone(),
            });
        }
    }
    Ok(found)
}

struct Failed {
    observation: String,
    test: String,
    excerpt: Option<String>,
}

async fn failed_among(
    db: &LocalDb,
    observations: &[String],
    tests: &[String],
) -> Result<Vec<Failed>, String> {
    use cairn_db::sql::{placeholders, IN_LIST_CHUNK};
    use cairn_db::turso::Value as SqlValue;

    let mut failed = Vec::new();
    if observations.is_empty() || tests.is_empty() {
        return Ok(failed);
    }
    for chunk in tests.chunks(IN_LIST_CHUNK - observations.len()) {
        let params: Vec<SqlValue> = observations
            .iter()
            .chain(chunk)
            .cloned()
            .map(SqlValue::Text)
            .collect();
        let rows = db
            .query_all(
                format!(
                    "SELECT observation_id, test_id, failure_excerpt FROM check_test_results
                      WHERE observation_id IN ({}) AND test_id IN ({}) AND status = 'failed'",
                    placeholders(observations.len()),
                    placeholders(chunk.len())
                ),
                params,
                |row| {
                    Ok(Failed {
                        observation: row.text(0)?,
                        test: row.text(1)?,
                        excerpt: row.opt_text(2)?,
                    })
                },
            )
            .await
            .map_err(|error| error.to_string())?;
        failed.extend(rows);
    }
    Ok(failed)
}

async fn verdict_platform(
    db: &LocalDb,
    project_id: &str,
    check: &str,
    source: &VerdictSource<'_>,
) -> Result<Option<String>, String> {
    let platform = match source {
        VerdictSource::Row(row) => {
            db.query_opt_text(
                "SELECT verdict_platform FROM check_result_observations
                  WHERE project_id = ?1 AND check_name = ?2 AND input_hash = ?3
                    AND tree_hash = ?4 AND COALESCE(verdict_platform, '') != ''
                  ORDER BY ran_at DESC LIMIT 1",
                (
                    project_id.to_string(),
                    check.to_string(),
                    row.input_hash.clone(),
                    row.tree_hash.clone(),
                ),
            )
            .await
        }
        VerdictSource::Observation(id) => {
            db.query_opt_text(
                "SELECT verdict_platform FROM check_result_observations
                  WHERE id = ?1 AND COALESCE(verdict_platform, '') != ''",
                (id.to_string(),),
            )
            .await
        }
    };
    platform
        .map(|platform| platform.map(|platform| platform.trim().to_ascii_lowercase()))
        .map_err(|error| error.to_string())
}

async fn cut_from_default_branch(db: &LocalDb, coords: &JobCoords) -> Result<bool, String> {
    let default_branch = db
        .query_opt_text(
            "SELECT COALESCE(default_branch, '') FROM projects WHERE id = ?1",
            (coords.project_id.clone(),),
        )
        .await
        .map_err(|error| error.to_string())?
        .filter(|branch| !branch.is_empty());
    Ok(match (default_branch, coords.base_branch.as_deref()) {
        (None, _) => false,
        (Some(_), None) => true,
        (Some(default_branch), Some(base_branch)) => default_branch == base_branch,
    })
}

async fn base_chain(
    host: AttributionHost<'_>,
    repository_path: &str,
    base: &str,
) -> Result<(Arc<MainChain>, bool), String> {
    let key = (repository_path.to_string(), base.to_string());
    if let Some(chain) = CHAINS.lock().unwrap().get(&key) {
        return Ok((chain.clone(), true));
    }
    let jj_binary_path = host.jj_binary_path.to_string();
    let config_dir = host.config_dir.to_path_buf();
    let (project_repo, commit) = key.clone();
    let chain = tokio::task::spawn_blocking(move || {
        let jj = cairn_core_base::jj::environment(&jj_binary_path, &config_dir);
        let repository =
            cairn_core_base::jj::coordinate_repository(&jj, &config_dir, Path::new(&project_repo))?;
        first_parent_ancestry(&jj, &repository, &commit)
    })
    .await
    .map_err(|error| format!("first-parent walk task failed: {error}"))??;
    let chain = Arc::new(chain);
    remember(&CHAINS, key, chain.clone());
    Ok((chain, false))
}

type TreeMemo = Mutex<HashMap<ChainKey, String>>;

static TREES: LazyLock<TreeMemo> = LazyLock::new(Default::default);

async fn base_tree(
    host: AttributionHost<'_>,
    repository_path: &str,
    base: &str,
) -> Result<String, String> {
    let key = (repository_path.to_string(), base.to_string());
    if let Some(tree) = TREES.lock().unwrap().get(&key) {
        return Ok(tree.clone());
    }
    let jj_binary_path = host.jj_binary_path.to_string();
    let config_dir = host.config_dir.to_path_buf();
    let (project_repo, commit) = key.clone();
    let tree = tokio::task::spawn_blocking(move || {
        let jj = cairn_core_base::jj::environment(&jj_binary_path, &config_dir);
        let store =
            cairn_core_base::jj::coordinate_repository(&jj, &config_dir, Path::new(&project_repo))?;
        let git_dir = cairn_core_base::jj::store_git_dir(&store)
            .ok_or_else(|| format!("no backing Git directory for {}", store.display()))?;
        let output = cairn_platform::env::git()
            .arg("--git-dir")
            .arg(&git_dir)
            .args(["rev-parse", "--verify", &format!("{commit}^{{tree}}")])
            .output()
            .map_err(|error| error.to_string())?;
        if !output.status.success() {
            return Err(format!(
                "read the tree of {commit}: {}",
                String::from_utf8_lossy(&output.stderr).trim()
            ));
        }
        Ok::<_, String>(String::from_utf8_lossy(&output.stdout).trim().to_string())
    })
    .await
    .map_err(|error| format!("tree read task failed: {error}"))??;
    remember(&TREES, key, tree.clone());
    Ok(tree)
}

#[cfg(any(test, feature = "test-utils"))]
#[doc(hidden)]
pub mod tests {
    use super::*;
    use crate::main_report::Failure;

    pub fn main_row(commit: &str, tests: &[(&str, &str)]) -> CadenceRow {
        CadenceRow {
            id: "obs-main".to_string(),
            reference: "cairn://p/cairn/check-observations/e884003b".to_string(),
            commit: commit.to_string(),
            governing_revision: None,
            input_hash: "input".into(),
            cadence: "main".to_string(),
            platform: "linux".to_string(),
            executor_id: None,
            executor: None,
            ran_at_ms: 1,
            verdict_passed: false,
            exit_code: 100,
            complete: true,
            failure_kind: None,
            selection: Some("full".to_string()),
            tests: tests
                .iter()
                .map(|(test, status)| {
                    let outcome = match *status {
                        "passed" => TestOutcome::Passed,
                        "skipped" => TestOutcome::Skipped,
                        _ => TestOutcome::Failed(Failure {
                            signature: "boom".to_string(),
                            host_condition: None,
                            ending: None,
                            span: None,
                        }),
                    };
                    (test.to_string(), outcome)
                })
                .collect::<BTreeMap<_, _>>(),
            output_tail: String::new(),
            lane_started_at_ms: None,
            plan_audit: None,
        }
    }

    pub fn failures(tests: &[&str]) -> Vec<BranchFailure> {
        tests
            .iter()
            .map(|test| BranchFailure {
                name: test.to_string(),
                signature: None,
            })
            .collect()
    }
}

#[cfg(test)]
mod promotion_tests {
    use super::*;

    #[tokio::test]
    async fn a_newer_promoted_green_replaces_mains_older_red_on_that_platform() {
        let db = crate::corroboration::tests::promoted_green("attribute-promoted").await;
        let ledger = Ledger {
            project_id: "project",
            project_key: "cairn",
            job_id: "job",
            check: "tests",
            platform: "linux",
        };
        let tests = ["a::case".to_string()];
        let red = |found: Vec<ElsewhereAtBase>| found.len();
        assert_eq!(
            red(red_at_base_elsewhere(&db, ledger, "landed", &tests)
                .await
                .unwrap()),
            0
        );
        db.execute("DELETE FROM check_main_promotions", ())
            .await
            .unwrap();
        assert_eq!(
            red(red_at_base_elsewhere(&db, ledger, "landed", &tests)
                .await
                .unwrap()),
            1
        );
    }
}
