//! Where a branch lane's failing tests stand on main at the branch's base.
//!
//! A branch's test lane runs on a tree that carries main's history up to the
//! branch's base, so a test main already fails at that base fails on the branch
//! too, whatever the branch changed. The per-test ledger already answers "does
//! this test fail on main": every whole-suite row on main's first-parent chain
//! has its tests in `check_test_results`, and the main cadence diffs its rows by
//! that ledger (see [`crate::execution::checks_main`]). This module asks the
//! same ledger on the branch's behalf, and reports what it observed, never what
//! caused it.
//!
//! Each failure a branch's test lane names is read against the one row that
//! answers for the base ([`row_at_base`]): a complete whole-suite row on the
//! lane's own verdict platform whose commit is the base or, failing that, a row
//! of another commit that observed the base's Git tree (never one of the
//! branch's own job). Nothing else answers for the base. An older row observed
//! a tree the base has since changed, another platform's row ran on another
//! host, and a cached alias at the base names an observation of whatever tree
//! its source ran (cairn/5883). Each failure lands in exactly one bucket:
//!
//! - **red at base**: the base's row failed it too.
//! - **failing differently**: the base's row failed it, with a different
//!   failure signature than the branch's.
//! - **intermittent on main**: the base's row passed it, but another of main's
//!   recent rows at or before the base failed it.
//! - **passed at base**: the base's row and every recent main row that ran it
//!   passed it. This is an observed difference between the base and the
//!   branch, not proof the branch caused it: the test may be flaky off main, or
//!   depend on the host.
//! - **unknown at base**: no row answers for the base ([`BaseRow::Absent`]),
//!   the bounded tree read was full without a verdict
//!   ([`BaseRow::Inconclusive`]), no run at the base could answer
//!   ([`BaseRow::NotAtBase`], [`BaseRow::Untrusted`]), the read for one failed
//!   ([`BaseRow::Unread`]), or the base's row did not run the test (it is new,
//!   or skipped there). The reason is always said.
//!
//! Two reads qualify the buckets without moving a failure between them. An
//! exact-base row on another platform that failed a test unknown at base is
//! cited as corroboration from that platform, never as this platform's verdict,
//! and its green is never reused. A test that passed at base and failed on other
//! jobs' recent rows of the same suite is named with those rows, so a reader can
//! tell a test that fails elsewhere from one that fails only here. A read that
//! fails leaves its answer unknown, and says so; it never reads as absence.
//!
//! A lane is attributed wherever its red is reported: from its stored row on
//! the wake, `/checks` and the settle resume, and from the outcome a write
//! wave just recorded on the inline summary of the committing tool result.
//! Every surface renders [`BaseAttribution::headline`]. The operator's checks
//! panel renders [`BaseAttribution::lines`], each linking the observation it
//! compared; agent surfaces render [`BaseAttribution::line_texts`], the same
//! lines with the compared row ([`BaseAttribution::compared`]) named once and
//! each line's remedy appended.
//!
//! Only a branch cut from the project's default branch is attributed, and only
//! a test runner's lane (`nextest`, `vitest`, `bun-test`): a lint already
//! subtracts its own base, and a branch stacked on another branch has no main
//! row at its base.

use std::collections::{BTreeMap, HashMap, HashSet};
use std::path::Path;
use std::sync::{Arc, LazyLock, Mutex};
use std::time::{Duration, Instant};

use crate::execution::cache::{CheckResultCacheEntry, OBSERVED_INFRA_FAILURE_BOUND};
use crate::execution::check_parsers::{
    shown_failure_names, ParsedCheckResult, PLAN_AUDIT_FAILURE_PREFIX,
};
use crate::execution::checks::CheckOutcome;
use crate::execution::checks_main::promotion::MERGE_QUEUE_CADENCE;
use crate::execution::checks_main::{
    failure_signature, first_parent_ancestry, rates_on_chain, row_at_base, BaseMatch, BaseRowRead,
    CadenceRow, CadenceVerdict, ExecutorNames, MainChain, TestOutcome, TestRate,
    PER_TEST_WHOLE_SUITE,
};
use crate::execution::checks_status::{row_existence, LaneExistence};
use crate::execution::checks_turn_end::JobCoords;
use crate::orchestrator::merge_queue::evidence::{
    read_observation, ExactBaseEvidence, ObservationRead,
};
use crate::orchestrator::Orchestrator;
use cairn_core_base::storage::LocalDb;
use cairn_db::storage::RowExt;

/// One failure a branch lane named, with the signature of what its runner said.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub(crate) struct BranchFailure {
    pub(crate) name: String,
    /// [`failure_signature`] of the runner's message, when it gave one.
    pub(crate) signature: Option<String>,
}

/// One branch lane's failing tests, partitioned against main at its base.
///
/// Every name the lane failed is in exactly one of `red_at_base`,
/// `failing_differently`, `green_at_base`, `intermittent_on_main` and
/// `unknown_at_base`. The rest qualifies those buckets.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BaseAttribution {
    /// The branch's fork point on main.
    pub(crate) base: String,
    /// The lane's verdict platform, the only platform whose row answers for
    /// the base.
    pub(crate) platform: String,
    /// The lane's suite.
    pub(crate) check: String,
    /// The suite's verdict trust set: the platforms whose row may answer for
    /// the base, the lane's own first.
    pub(crate) trusted: Vec<String>,
    /// The row that answers for the base on `platform`, or why there is none.
    pub(crate) base_row: BaseRow,
    /// The base's Git tree could not be read, so only a row at the base commit
    /// itself was looked for.
    pub(crate) base_tree_unread: bool,
    /// Failed on the base's row too.
    pub(crate) red_at_base: Vec<String>,
    /// Failed on the base's row, with another signature than here.
    pub(crate) failing_differently: Vec<FailingDifferently>,
    /// Passed on the base's row and on every recent main row that ran it:
    /// red here, green there, which shows where the red appeared and not
    /// what caused it.
    pub(crate) green_at_base: Vec<String>,
    /// Passed on the base's row but failed on another of main's recent rows
    /// at or before the base.
    pub(crate) intermittent_on_main: Vec<RateOnMain>,
    /// Why main's recent rows could not be read for `green_at_base`: their
    /// intermittence is unknown.
    pub(crate) main_rate_unread: Option<String>,
    /// Not answered for the base: no row answers for it, the read for one
    /// failed, or its row did not run the test. `base_row` says which.
    pub(crate) unknown_at_base: Vec<String>,
    /// Exact-base rows on other platforms that failed one of
    /// `unknown_at_base`.
    pub(crate) red_at_base_elsewhere: Vec<ElsewhereAtBase>,
    /// Why those rows could not be read.
    pub(crate) elsewhere_unread: Option<String>,
    /// Other jobs' recent rows of this suite that failed a `green_at_base`
    /// test, newest first.
    pub(crate) other_jobs: Vec<OtherJobFailure>,
    /// Why those rows could not be read.
    pub(crate) other_jobs_unread: Option<String>,
}

/// The row a [`BaseAttribution`] was read against, or why there is none.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize)]
#[serde(tag = "state", rename_all = "camelCase")]
pub(crate) enum BaseRow {
    /// A complete whole-suite row on the lane's platform answers for the base.
    Found(MainRow),
    /// No complete whole-suite row on a trusted platform is at the base's
    /// commit or tree.
    Absent,
    /// No row answered, but the bounded read of the base's tree on these
    /// platforms was full of rows that are not complete verdicts, so an older
    /// run of that tree went unread.
    Inconclusive { platforms: Vec<String> },
    /// The checks contract at the base does not define the suite, so no run
    /// at the base can answer for it. Nothing was looked for.
    NotAtBase,
    /// The suite's `verdictPlatforms` is empty: no platform's run is its
    /// verdict, at the base or anywhere. Nothing was looked for.
    Untrusted,
    /// The read for one failed.
    Unread { error: String },
}

impl BaseRow {
    pub(crate) fn found(&self) -> Option<&MainRow> {
        match self {
            BaseRow::Found(row) => Some(row),
            _ => None,
        }
    }
}

/// One test's rate of failure on main's recent rows at or before the base.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct RateOnMain {
    pub(crate) name: String,
    /// Main rows in the window that failed it.
    pub(crate) red: usize,
    /// Main rows in the window that ran it.
    pub(crate) ran: usize,
}

/// The row that answers for a base.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct MainRow {
    /// The commit the row's observation itself recorded: the base, or under a
    /// tree match another commit with the base's tree.
    pub(crate) commit: String,
    /// The row's canonical `check-observations` URI.
    pub(crate) observation: String,
    pub(crate) platform: String,
    pub(crate) matched: BaseMatch,
}

/// A test red at the base that fails another way here.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct FailingDifferently {
    pub(crate) name: String,
    pub(crate) here: String,
    pub(crate) at_base: String,
}

/// The exact base's row on another platform, and which tests unknown at base
/// it failed.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct ElsewhereAtBase {
    pub(crate) platform: String,
    pub(crate) observation: String,
    pub(crate) red: Vec<String>,
}

/// Another job's row of the same suite that failed a test that passed at base.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct OtherJobFailure {
    pub(crate) name: String,
    pub(crate) observation: String,
    pub(crate) commit: String,
    pub(crate) platform: String,
    /// How the row was armed (`review`, `write`, `manual`, `main`).
    pub(crate) cadence: String,
    pub(crate) signature: String,
    /// Whether `signature` is the branch's own, when the branch named one.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(crate) same_failure: Option<bool>,
    /// The row's job, which only tells rows of one job from another's.
    #[serde(skip)]
    pub(crate) job: String,
}

/// What a line of [`BaseAttribution::lines`] is about, so a surface can weigh
/// it without parsing its text.
#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Serialize)]
#[serde(rename_all = "camelCase")]
pub(crate) enum LineKind {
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
pub(crate) struct AttributionLine {
    pub(crate) kind: LineKind,
    /// What the line found, naming no commit or observation: the operator's
    /// panel links `observation` instead, and agent surfaces name the
    /// compared row once ([`BaseAttribution::line_texts`]).
    pub(crate) text: String,
    /// The observation the line read.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(crate) observation: Option<String>,
    /// What an agent can do to get an answer. Agent surfaces append it; the
    /// operator's panel does not, since an operator files no check requests.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(crate) remedy: Option<String>,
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

/// What the base's row recorded for one failure a branch names.
enum Observed {
    Red(Option<String>),
    Green,
}

/// Sort `failures` by what the base's row recorded for each. `read` is the
/// row [`row_at_base`] found with how it matched, `Ok(None)` when no row
/// answers for the base, or why the read failed; without a row every failure
/// is unknown at base.
pub(crate) fn partition(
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

/// `None`: the row did not observe `name`. A test main skipped was not
/// observed there, any more than a test main does not have.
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

/// A plan-audit finding's standing on main's row. A row that evaluated its audit
/// observed every statement its run explained, so a finding it does not hold in
/// red is green there, whether absent or allowlisted. A row that did not
/// evaluate one observed nothing.
fn audit_standing(row: &CadenceRow, finding: &str) -> Option<Observed> {
    let audit = row.plan_audit.as_ref().filter(|audit| audit.evaluated)?;
    Some(if audit.gates(finding) {
        Observed::Red(None)
    } else {
        Observed::Green
    })
}

const NO_EXCERPT: &str = "(no failure excerpt)";

fn known_signature(signature: &str) -> Option<String> {
    (!signature.is_empty() && signature != NO_EXCERPT).then(|| signature.to_string())
}

/// The two signatures, when both are known and they differ.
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
    /// Move each test that passed at base but that main's recent rows failed
    /// (by `rates`, read over the base's chain) into `intermittent_on_main`.
    /// A rate that could not be read leaves every one where it is and the
    /// intermittence unknown, which the headline and lines say.
    pub(crate) fn with_main_rates(
        mut self,
        rates: Result<HashMap<String, TestRate>, String>,
    ) -> Self {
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

    /// Cite exact-base reds on other platforms, or why they were not read.
    pub(crate) fn with_elsewhere(
        mut self,
        elsewhere: Result<Vec<ElsewhereAtBase>, String>,
    ) -> Self {
        match elsewhere {
            Ok(rows) => self.red_at_base_elsewhere = rows,
            Err(error) => self.elsewhere_unread = Some(error),
        }
        self
    }

    /// Cite other jobs' failures of the tests that passed at base, or why
    /// they were not read.
    pub(crate) fn with_other_jobs(mut self, other: Result<Vec<OtherJobFailure>, String>) -> Self {
        match other {
            Ok(rows) => self.other_jobs = rows,
            Err(error) => self.other_jobs_unread = Some(error),
        }
        self
    }

    /// The failures this platform's row could not answer for the base.
    pub(crate) fn unanswered_at_base(&self) -> Vec<String> {
        self.unknown_at_base.clone()
    }

    /// Whether the base's row accounts for every failure: each was red there
    /// too, or is intermittent on main. A lane accounted for by its base is
    /// still red; a surface just does not count it as failing the branch.
    pub(crate) fn accounted_by_base(&self) -> bool {
        self.green_at_base.is_empty() && self.unknown_at_base.is_empty()
    }

    /// What the comparison found, as a clause that follows the lane's own
    /// tally (`3 of 900 failed; 1 failed here, passed at base on linux; 2 red
    /// at base`). Every bucket that holds a failure is counted, so a count
    /// that was not checked is never folded into one that was. The platform
    /// is said once, and no commit or observation: [`Self::compared`] names
    /// those.
    pub(crate) fn headline(&self) -> String {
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
        // A missing or unread row's reason already names the platform.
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

    /// The platforms a row at the base was looked for on, as a reader says
    /// them: `linux or macos`.
    fn trusted_said(&self) -> String {
        match self.trusted.as_slice() {
            [] => self.platform.clone(),
            trusted => trusted.join(" or "),
        }
    }

    /// Why the failures in `unknown_at_base` are unknown, in a few words.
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

    /// The check request that would record a run at the base, for a base no
    /// row answered on a trusted platform. A suite the base does not define,
    /// or one that trusts no platform, gets none: no run could answer.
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

    /// The row the failures were read against, for an agent: its own commit,
    /// platform and observation, and the base it stands for when it matched by
    /// tree. Without one, the base and platform that had none.
    pub(crate) fn compared(&self) -> String {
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

    /// One line per non-empty bucket and per qualifying read, each naming its
    /// tests, then each read that failed.
    ///
    /// Every name the reader may have to act on is listed. Only the base's
    /// reds are capped, and their remainder points at the base's row, which
    /// holds every one of them by name. A capped list is never an unmarked
    /// prefix.
    pub(crate) fn lines(&self) -> Vec<AttributionLine> {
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

    /// `name`, followed by the other jobs' rows that failed it, at most
    /// [`OTHER_JOBS_SHOWN`] of them and the rest counted.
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

    /// [`Self::lines`] as an agent reads them: the compared row named once,
    /// then each line with any other observation it cites and its remedy.
    pub(crate) fn line_texts(&self) -> Vec<String> {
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

/// The failing tests a lane's row names, when its row is a test runner's
/// complete red: the only rows a per-test ledger can answer.
pub(crate) fn failing_tests(row: &CheckResultCacheEntry) -> Option<Vec<BranchFailure>> {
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

/// [`failing_tests`] for the outcome a write wave just evaluated.
pub(crate) fn failing_outcome_tests(outcome: &CheckOutcome) -> Option<Vec<BranchFailure>> {
    complete_red_failures(
        outcome.passed,
        outcome.failure_kind.is_some(),
        outcome.suppressed_after,
        outcome.parsed.as_ref(),
    )
}

fn complete_red_failures(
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
    // The per-test message is what the ledger stores as a row's excerpt, so
    // it is what a main row's signature is read from too.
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

/// How long an attribution is reused. A main row recorded since can change the
/// answer, and a minute is well inside how often main records one; inside it,
/// a live `/checks` poll reads no ledger.
const ATTRIBUTION_TTL: Duration = Duration::from_secs(60);
const MEMO_LIMIT: usize = 128;

/// Project, check, platform, base, job, and the failing tests.
type AttributionKey = (String, String, String, String, String, Vec<BranchFailure>);
type AttributionMemo = Mutex<HashMap<AttributionKey, (Instant, Option<BaseAttribution>)>>;

static ATTRIBUTIONS: LazyLock<AttributionMemo> = LazyLock::new(Default::default);

/// Repository path and base commit.
type ChainKey = (String, String);
type ChainMemo = Mutex<HashMap<ChainKey, Arc<MainChain>>>;

/// A commit's first-parent ancestry never changes, so a base's chain is read
/// once.
static CHAINS: LazyLock<ChainMemo> = LazyLock::new(Default::default);

fn remember<K: std::hash::Hash + Eq, V>(memo: &Mutex<HashMap<K, V>>, key: K, value: V) {
    let mut memo = memo.lock().unwrap();
    if memo.len() >= MEMO_LIMIT {
        memo.clear();
    }
    memo.insert(key, value);
}

/// Every failing test lane in `rows`, attributed against main at `base`, by
/// check name. A lane missing from the answer is shown as it always was: one
/// that is not a test runner's red, a branch not cut from the default branch,
/// a base outside main's recent history, or a ledger that could not be read.
pub(crate) async fn attribute_lanes<'a>(
    orch: &Orchestrator,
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
    Box::pin(attribute_failing(orch, db, coords, job_id, base, failing)).await
}

/// [`attribute_lanes`] for the outcomes a write wave just evaluated. An
/// outcome that recorded no observation has no verdict platform to read, and
/// is left unattributed.
pub(crate) async fn attribute_outcomes(
    orch: &Orchestrator,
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
    Box::pin(attribute_failing(orch, db, coords, job_id, base, failing)).await
}

/// One red test lane to attribute.
struct FailingLane<'a> {
    check: &'a str,
    failures: Vec<BranchFailure>,
    verdict: VerdictSource<'a>,
}

/// What names the observation a lane's verdict platform is read from.
enum VerdictSource<'a> {
    /// A stored lane row, by the inputs it was recorded for.
    Row(&'a CheckResultCacheEntry),
    /// The observation a fresh evaluation recorded.
    Observation(&'a str),
}

/// Called boxed, so a caller's future does not embed this chain's layout: the
/// `/checks` read reaches here from the page read path, whose future already
/// sits at rustc's query depth limit, and this chain inline overflows it.
async fn attribute_failing(
    orch: &Orchestrator,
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
    let (chain, chain_cached) = match base_chain(orch, &coords.repository_path, base).await {
        Ok((chain, cached)) if !chain.is_empty() => (chain, cached),
        Ok(_) => return attributions,
        Err(error) => {
            log::debug!("base attribution: main's chain at {base} unreadable: {error}");
            return attributions;
        }
    };
    let base_tree = match base_tree(orch, &coords.repository_path, base).await {
        Ok(tree) => Some(tree),
        Err(error) => {
            log::debug!("base attribution: the tree of {base} is unreadable: {error}");
            None
        }
    };
    // Each check's verdict trust set, from the checks contract at the base.
    let contract = crate::execution::checks::load_checks_contract_at_commit_detailed(
        db,
        &orch.config_dir,
        &coords.project_id,
        Path::new(&coords.repository_path),
        base,
    )
    .await
    .map_err(|error| log::debug!("base attribution: checks contract at {base}: {error:?}"))
    .ok();
    let chain_elapsed = started.elapsed();
    let lanes = failing.len();
    let names = |executor: &str| orch.fleet.executor_name_for_text(executor);
    let at = BaseAt {
        commit: base,
        tree: base_tree.as_deref(),
        chain: &chain,
    };
    for lane in failing {
        let check = lane.check.to_string();
        let trust = match &contract {
            None => BaseTrust::Unread,
            Some(contract) => match contract.contract.checks.get(&check) {
                Some(suite) => {
                    BaseTrust::Trusted(crate::execution::check_identity::verdict_platforms(suite))
                }
                None => BaseTrust::NotAtBase,
            },
        };
        match attribute_lane(db, coords, job_id, at, lane, trust, &names).await {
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

/// An attribution slower than this logs where its time went, matching the
/// status projection's own slow line, which it is a phase of.
const SLOW_ATTRIBUTION_LOG_THRESHOLD: Duration = Duration::from_secs(1);

/// The branch's base: its commit, its Git tree when that could be read, and
/// main's first-parent chain at it.
#[derive(Clone, Copy)]
struct BaseAt<'a> {
    commit: &'a str,
    tree: Option<&'a str>,
    chain: &'a MainChain,
}

/// What the checks contract at the base says about one suite.
enum BaseTrust {
    /// The suite's verdict trust set, possibly empty.
    Trusted(Vec<String>),
    /// The contract was read and does not define the suite.
    NotAtBase,
    /// The contract could not be read. The lane's own platform stands in,
    /// which any trust set recording the lane's verdict includes.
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
    // The lane's own platform is tried first: any trusted platform's row is
    // the same verdict, but the reader expects its own.
    let trusted = match trust {
        BaseTrust::Trusted(trusted) => Some(trusted),
        BaseTrust::NotAtBase => None,
        BaseTrust::Unread => Some(vec![platform.clone()]),
    }
    .map(|mut trusted| {
        trusted.sort_by_key(|trusted| *trusted != platform);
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

/// Whose ledger one lane is read from.
#[derive(Clone, Copy)]
struct Ledger<'a> {
    project_id: &'a str,
    project_key: &'a str,
    /// The branch's own job, whose rows are never another job's corroboration.
    job_id: &'a str,
    check: &'a str,
    platform: &'a str,
}

/// Every read one lane's attribution makes, each bounded: the row at the base
/// (one commit seek, then a capped read of the base's tree), the rate window,
/// the newest exact-base row per other platform, and other jobs' newest failed
/// rows, each probed by `(observation_id, test_id)` for the named tests only.
/// The base row's read failing leaves every failure unknown at base and says
/// why; any later read failing leaves its own answer unknown. `trusted` is the
/// check's verdict trust set, the platforms whose row may answer for the base,
/// or `None` when the base does not define the check. Neither that nor an
/// empty set is looked up: no run could answer.
async fn attribute_on_chain(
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
    // Main's rate is read on the platform whose row answered for the base.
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
            base.chain,
            &attribution.green_at_base,
        )
        .await;
        attribution = attribution.with_main_rates(rates);
    }
    // Exact-base rows of a suite the base does not define are not its rows.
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

/// How many exact-base rows on other platforms are read, newest first; the
/// newest of each platform answers for it.
const ELSEWHERE_SCAN: i64 = 16;

/// How many of other jobs' failed rows of a suite are read, newest first.
const OTHER_JOBS_SCAN: i64 = 32;

/// How many of those rows a test's line cites before counting the rest.
const OTHER_JOBS_SHOWN: usize = 3;

fn observation_uri(project_key: &str, handle: &str) -> String {
    format!("cairn://p/{project_key}/check-observations/{handle}")
}

/// The newest complete whole-suite row at exactly `base` on each platform
/// other than the lane's, and which of `tests` each failed. A row promoted
/// onto `base` from the merge queue is a row at `base`. Seeks the
/// `(project_id, commit_sha, check_name)` index and the promotions' landed
/// index; a platform whose row failed none of them is not cited, and its
/// greens are never read.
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
                    AND cadence != 'merge_queue'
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

/// Other jobs' newest failed rows of the lane's suite, on any platform and
/// tree, that failed one of `tests`, newest first. A row on the base's chain
/// is main's, already read by the rate window; the branch's own rows are never
/// another job's.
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
        // In `tests` order, so one row's failures read as the lane named them.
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

/// One failed per-test row.
struct Failed {
    observation: String,
    test: String,
    excerpt: Option<String>,
}

/// Which of `tests` each of `observations` failed, probed by the
/// `(observation_id, test_id)` key.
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

/// The platform a lane's verdict is about, read from the observation that
/// produced it. `None` for an observation that recorded none.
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

/// How many rows at the base [`exact_base_evidence`] reads, newest first.
const EXACT_BASE_SCAN: i64 = 64;

/// The lane contract a row must have run under to answer for the base: the
/// input key and verdict environment main seals for the lane at the base
/// (`checks_main::promotion::main_lane_seal_at`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct ExpectedLaneSeal {
    pub(crate) input_hash: String,
    pub(crate) verdict_environment_hash: String,
}

/// What the merge queue may reuse as `suite`'s verdict on `platform` at
/// exactly `base_sha`, for a P0 unblock. Only a row whose own commit is the
/// base answers: a row of this project's main ledger (any cadence but the
/// queue's own), or a queue row promoted onto the base whose source ran on the
/// base itself. It is [`ExactBaseEvidence::Strict`] when it is complete,
/// selected the whole suite (`full`, nothing deferred), carries no failure
/// kind, is reusable under the current result schema, ran under `expected`
/// (the base's lane contract and verdict environment), and main's lane
/// classifier reads it as a verdict; its failures are the identities the
/// per-test ledger and the compile record name. Rows at the base that are none
/// of that, or evidence at the base that names another commit's run (a commit
/// alias, a promotion of another commit's observation), are
/// [`ExactBaseEvidence::Unusable`], never green. Only nothing at all at the
/// base is [`ExactBaseEvidence::Absent`]: an ancestor's row is never read.
pub(crate) async fn exact_base_evidence(
    db: &LocalDb,
    project_id: &str,
    base_sha: &str,
    suite: &str,
    platform: &str,
    expected: &ExpectedLaneSeal,
) -> Result<ExactBaseEvidence, String> {
    let platform = platform.trim().to_ascii_lowercase();
    let direct = db
        .query_all(
            format!(
                "SELECT id FROM check_result_observations
                  WHERE project_id = ?1 AND commit_sha = ?2 AND check_name = ?3
                    AND LOWER(TRIM(COALESCE(verdict_platform, ''))) = ?4
                    AND cadence != '{MERGE_QUEUE_CADENCE}'
                  ORDER BY ran_at DESC LIMIT {EXACT_BASE_SCAN}"
            ),
            (
                project_id.to_string(),
                base_sha.to_string(),
                suite.to_string(),
                platform.clone(),
            ),
            |row| row.text(0),
        )
        .await
        .map_err(|error| error.to_string())?;
    let mut saturated = direct.len() as i64 >= EXACT_BASE_SCAN;
    let (promoted, full) = cairn_db::storage::check_promotions::promotions_on_commits(
        db,
        project_id,
        suite,
        &platform,
        vec![base_sha.to_string()],
        EXACT_BASE_SCAN,
    )
    .await
    .map_err(|error| error.to_string())?;
    saturated |= full;
    let mut ids: Vec<String> = direct;
    for entry in promoted {
        if !ids.contains(&entry.source_observation_id) {
            ids.push(entry.source_observation_id);
        }
    }
    let mut reads = Vec::with_capacity(ids.len());
    for id in &ids {
        let read = read_observation(db, id)
            .await
            .map_err(|error| format!("observation {id} at the base could not be read: {error}"))?
            .ok_or_else(|| format!("observation {id} at the base does not exist"))?;
        reads.push(read);
    }
    reads.sort_by_key(|read| std::cmp::Reverse(read.row.ran_at_ms));
    let mut newest_unfit: Option<String> = None;
    for read in &reads {
        match strict_at_base(read, base_sha, expected) {
            Ok(()) => {
                return Ok(ExactBaseEvidence::Strict {
                    observation_id: read.row.id.clone(),
                    failures: read.failures(),
                })
            }
            Err(reason) => {
                newest_unfit.get_or_insert_with(|| format!("{}: {reason}", read.row.reference));
            }
        }
    }
    if let Some(reason) = newest_unfit {
        let older = match saturated {
            true => format!("; older rows past the newest {EXACT_BASE_SCAN} were not read"),
            false => String::new(),
        };
        return Ok(ExactBaseEvidence::Unusable {
            reason: format!(
                "no {suite} row on {platform} at {} is a strict whole-suite verdict; the newest is {reason}{older}",
                short(base_sha)
            ),
        });
    }
    let alias = db
        .query_opt(
            "SELECT a.source_observation_id, o.commit_sha FROM check_result_commit_aliases a
               JOIN check_result_observations o ON o.id = a.source_observation_id
              WHERE a.project_id = ?1 AND a.commit_sha = ?2 AND a.check_name = ?3
                AND LOWER(TRIM(COALESCE(o.verdict_platform, ''))) = ?4
              LIMIT 1",
            (
                project_id.to_string(),
                base_sha.to_string(),
                suite.to_string(),
                platform.clone(),
            ),
            |row| Ok((row.text(0)?, row.text(1)?)),
        )
        .await
        .map_err(|error| error.to_string())?;
    Ok(match alias {
        Some((source, commit)) => ExactBaseEvidence::Unusable {
            reason: format!(
                "the only {suite} evidence on {platform} at {} is an alias of observation {source}, which ran on {}",
                short(base_sha),
                short(&commit)
            ),
        },
        None => ExactBaseEvidence::Absent,
    })
}

/// Why `read` is not a strict whole-suite verdict at exactly `base`, if it is
/// not one.
fn strict_at_base(
    read: &ObservationRead,
    base: &str,
    expected: &ExpectedLaneSeal,
) -> Result<(), String> {
    let row = &read.row;
    let schema = crate::execution::check_identity::CHECK_RESULT_SCHEMA_VERSION as i64;
    if row.commit != base {
        return Err(format!(
            "a promotion of a run on {}, not the base",
            short(&row.commit)
        ));
    }
    if !row.complete {
        return Err("incomplete: its own result says it did not run to completion".into());
    }
    if let Some(kind) = &row.failure_kind {
        return Err(format!("it ended with a {} failure", kind.as_str()));
    }
    match row.selection.as_deref() {
        Some("full") => {}
        other => {
            return Err(format!(
                "its selection is {}, not the whole suite",
                other.unwrap_or("unrecorded")
            ))
        }
    }
    if read.deferred > 0 {
        return Err(format!("{} tests were deferred", read.deferred));
    }
    if !read.reusable {
        return Err("it is marked not reusable".into());
    }
    if read.schema_version != schema {
        return Err(format!(
            "result schema version {} is not the current {schema}",
            read.schema_version
        ));
    }
    if row.input_hash != expected.input_hash {
        return Err(format!(
            "it ran under input key {}, not the base's lane contract {}",
            row.input_hash, expected.input_hash
        ));
    }
    if read.verdict_environment_hash.as_deref() != Some(expected.verdict_environment_hash.as_str())
    {
        return Err(format!(
            "it ran in verdict environment {}, not the base's {}",
            read.verdict_environment_hash
                .as_deref()
                .unwrap_or("unrecorded"),
            expected.verdict_environment_hash
        ));
    }
    match read.classified() {
        CadenceVerdict::Complete(_) => Ok(()),
        CadenceVerdict::NoVerdict { cause, .. } | CadenceVerdict::Death { cause, .. } => Err(cause),
        other => Err(format!("not a verdict: {other:?}")),
    }
}

/// Whether the job's base branch is the project's default branch, the only
/// branch the main ledger observes.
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

/// Main's first-parent chain at `base`, and whether the memo answered it.
async fn base_chain(
    orch: &Orchestrator,
    repository_path: &str,
    base: &str,
) -> Result<(Arc<MainChain>, bool), String> {
    let key = (repository_path.to_string(), base.to_string());
    if let Some(chain) = CHAINS.lock().unwrap().get(&key) {
        return Ok((chain.clone(), true));
    }
    let jj_binary_path = orch.jj_binary_path.clone();
    let config_dir = orch.config_dir.clone();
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

/// Repository path and base commit, to the base's Git tree.
type TreeMemo = Mutex<HashMap<ChainKey, String>>;

/// A commit's tree never changes, so a base's is read once.
static TREES: LazyLock<TreeMemo> = LazyLock::new(Default::default);

/// The Git tree of `base`, read from the project store's backing Git
/// directory: the id a row's `tree_hash` records for the commit it observed.
async fn base_tree(
    orch: &Orchestrator,
    repository_path: &str,
    base: &str,
) -> Result<String, String> {
    let key = (repository_path.to_string(), base.to_string());
    if let Some(tree) = TREES.lock().unwrap().get(&key) {
        return Ok(tree.clone());
    }
    let jj_binary_path = orch.jj_binary_path.clone();
    let config_dir = orch.config_dir.clone();
    let (project_repo, commit) = key.clone();
    let tree = tokio::task::spawn_blocking(move || {
        let jj = cairn_core_base::jj::environment(&jj_binary_path, &config_dir);
        let store =
            cairn_core_base::jj::coordinate_repository(&jj, &config_dir, Path::new(&project_repo))?;
        let git_dir = cairn_core_base::jj::store_git_dir(&store)
            .ok_or_else(|| format!("no backing Git directory for {}", store.display()))?;
        let output = crate::env::git()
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

#[cfg(test)]
pub(crate) mod tests {
    use super::*;
    use crate::execution::checks_main::Failure;

    pub(crate) fn main_row(commit: &str, tests: &[(&str, &str)]) -> CadenceRow {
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

    /// Failures with no runner message, as nextest names them.
    pub(crate) fn failures(tests: &[&str]) -> Vec<BranchFailure> {
        tests
            .iter()
            .map(|test| BranchFailure {
                name: test.to_string(),
                signature: None,
            })
            .collect()
    }

    fn names(tests: &[&str]) -> Vec<String> {
        tests.iter().map(|test| test.to_string()).collect()
    }

    fn texts(attribution: &BaseAttribution) -> Vec<String> {
        attribution.line_texts()
    }

    const BASE: &str = "4a52d52e0000";

    fn found(row: &CadenceRow) -> Result<Option<(&CadenceRow, BaseMatch)>, String> {
        Ok(Some((row, BaseMatch::Commit)))
    }

    /// At the base each failure lands by what the base's row recorded: red
    /// there is red at base, green there passed at base, and a test the row
    /// skipped or never had is unknown at base. Nothing is "the branch's".
    #[test]
    fn at_the_base_each_failure_lands_by_what_the_row_recorded() {
        let row = main_row(
            BASE,
            &[
                ("core red", "failed"),
                ("core b", "passed"),
                ("core skipped", "skipped"),
            ],
        );
        let attribution = partition(
            BASE,
            "linux",
            "rust-tests",
            &failures(&["core red", "core b", "core skipped", "core new"]),
            found(&row),
        );
        assert_eq!(attribution.red_at_base, names(&["core red"]));
        assert_eq!(attribution.green_at_base, names(&["core b"]));
        assert_eq!(
            attribution.unknown_at_base,
            names(&["core skipped", "core new"])
        );
        assert!(!attribution.accounted_by_base());

        let only_reds = partition(
            BASE,
            "linux",
            "rust-tests",
            &failures(&["core red"]),
            found(&row),
        );
        assert!(only_reds.accounted_by_base());
    }

    /// With no row at the base, or a read for one that failed, every failure
    /// is unknown at base and none is charged to anyone.
    #[test]
    fn without_a_row_at_the_base_every_failure_is_unknown() {
        for read in [Ok(None), Err("database is locked".to_string())] {
            let attribution = partition(
                BASE,
                "macos",
                "rust-tests",
                &failures(&["core a", "core b"]),
                read,
            );
            assert!(attribution.red_at_base.is_empty() && attribution.green_at_base.is_empty());
            assert_eq!(attribution.unknown_at_base, names(&["core a", "core b"]));
            assert!(!attribution.accounted_by_base());
        }
    }

    /// Each state of the base's row says what was compared and why a failure
    /// is unknown, and none reads as "the branch's" or names an older row.
    /// The remedy rides beside the operator's text, appended only for agents.
    #[test]
    fn every_base_row_state_says_what_it_compared() {
        let row = main_row(BASE, &[("core red", "failed"), ("core green", "passed")]);
        let lane = failures(&["core red", "core green", "core new"]);
        let commit = partition(BASE, "linux", "rust-tests", &lane, found(&row));
        assert_eq!(
            commit.headline(),
            "1 failed here, passed at base on linux; 1 unknown at base (not run at base); \
             1 red at base"
        );
        assert_eq!(
            commit.compared(),
            "main `4a52d52e0000` on linux (cairn://p/cairn/check-observations/e884003b)"
        );
        assert_eq!(
            commit.line_texts()[0],
            "compared against main `4a52d52e0000` on linux \
             (cairn://p/cairn/check-observations/e884003b)"
        );
        assert!(commit
            .lines()
            .iter()
            .all(|line| line.observation.as_deref() == Some(row.reference.as_str())));

        let other = main_row("6bfe8619aaaabbbb", &[("core red", "failed")]);
        let tree = partition(
            BASE,
            "linux",
            "rust-tests",
            &lane,
            Ok(Some((&other, BaseMatch::Tree))),
        );
        assert_eq!(
            tree.compared(),
            "main `6bfe8619aaaa` on linux (cairn://p/cairn/check-observations/e884003b), \
             same tree as base `4a52d52e0000`"
        );

        let absent = partition(BASE, "macos", "frontend-tests", &lane, Ok(None));
        assert_eq!(
            absent.headline(),
            "3 unknown at base (no complete run at base on macos)"
        );
        assert_eq!(
            absent.compared(),
            "base `4a52d52e0000` on macos, no qualifying row"
        );
        let remedy = "For an answer, request the suite at the base: write cairn:~/checks \
                      {suite:\"frontend-tests\", revision:\"4a52d52e0000\"}";
        let line = &absent.lines()[0];
        assert_eq!(line.remedy.as_deref(), Some(remedy));
        assert!(line.observation.is_none());
        assert!(!line.text.contains("cairn:~/checks"), "{}", line.text);
        assert!(absent.line_texts()[1].ends_with(remedy));

        let mut tree_unread = partition(BASE, "macos", "frontend-tests", &lane, Ok(None));
        tree_unread.base_tree_unread = true;
        assert_eq!(
            tree_unread.headline(),
            "3 unknown at base (no complete run at base on macos; base tree unread)"
        );

        let unread = partition(
            BASE,
            "macos",
            "rust-tests",
            &lane,
            Err("no such table: check_test_results".to_string()),
        );
        assert_eq!(
            unread.headline(),
            "3 unknown at base (main's runs at base on macos could not be read)"
        );
        assert!(unread.line_texts()[1].contains("no such table"));

        for attribution in [&commit, &tree, &absent, &tree_unread, &unread] {
            let rendered = format!(
                "{}\n{}\n{}",
                attribution.headline(),
                attribution.line_texts().join("\n"),
                serde_json::to_string(attribution).unwrap()
            );
            for stale in ["not observed", "unattributed", "base unobserved", "nearest"] {
                assert!(!rendered.contains(stale), "{stale}: {rendered}");
            }
        }
    }

    /// A test main fails now and then can pass on the base's row by chance:
    /// red on 3 of main's last 10 rows, it is intermittent on main. A test no
    /// recent row failed, or none in the window ran, stays passed at base.
    #[test]
    fn a_main_intermittent_green_at_the_base_is_named_with_its_rate() {
        let row = main_row(
            BASE,
            &[
                ("core flaky", "passed"),
                ("core mine", "passed"),
                ("core unrated", "passed"),
            ],
        );
        let rates = HashMap::from([
            ("core flaky".to_string(), TestRate { red: 3, ran: 10 }),
            ("core mine".to_string(), TestRate { red: 0, ran: 10 }),
        ]);
        let attribution = partition(
            BASE,
            "linux",
            "rust-tests",
            &failures(&["core flaky", "core mine", "core unrated"]),
            found(&row),
        )
        .with_main_rates(Ok(rates.clone()));

        assert_eq!(
            attribution.green_at_base,
            names(&["core mine", "core unrated"])
        );
        assert_eq!(
            attribution.intermittent_on_main,
            vec![RateOnMain {
                name: "core flaky".to_string(),
                red: 3,
                ran: 10
            }]
        );
        assert!(attribution.main_rate_unread.is_none());

        let all_intermittent = partition(
            BASE,
            "linux",
            "rust-tests",
            &failures(&["core flaky"]),
            found(&row),
        )
        .with_main_rates(Ok(rates));
        assert!(all_intermittent.accounted_by_base());
    }

    /// A rate that could not be read is unknown, never "main never fails it".
    #[test]
    fn an_unread_rate_leaves_intermittence_unknown() {
        let row = main_row(BASE, &[("core a", "passed")]);
        let attribution = partition(
            BASE,
            "linux",
            "rust-tests",
            &failures(&["core a"]),
            found(&row),
        )
        .with_main_rates(Err("database is locked".to_string()));
        assert_eq!(attribution.green_at_base, names(&["core a"]));
        assert_eq!(
            attribution.main_rate_unread.as_deref(),
            Some("database is locked")
        );

        // With nothing passed at base there is no rate to be unknown.
        let red = main_row(BASE, &[("core a", "failed")]);
        let attribution = partition(
            BASE,
            "linux",
            "rust-tests",
            &failures(&["core a"]),
            found(&red),
        )
        .with_main_rates(Err("database is locked".to_string()));
        assert!(attribution.main_rate_unread.is_none());
    }

    /// A test red at the exact base that fails another way here is kept
    /// apart, both signatures named. One whose branch signature is unknown, or
    /// matches once per-run tokens such as an OS thread id are masked, is red
    /// at base; differing assertion values still differ.
    #[test]
    fn a_different_failure_signature_at_the_base_is_kept_apart() {
        let mut row = main_row(
            BASE,
            &[
                ("core a", "failed"),
                ("core b", "failed"),
                ("core c", "failed"),
            ],
        );
        let overflow = |tid: u32| {
            format!(
                "thread 'served resource read within a 1048576-byte stack' ({tid}) has overflowed its stack\n\
                 fatal runtime error: stack overflow, aborting"
            )
        };
        let rows = |got: u32| {
            format!("thread 'core e' (17) panicked at src/e.rs:3:5:\nexpected 3 rows, got {got}")
        };
        let equality = |tid: u32, right: u32| {
            format!("thread 'eq' ({tid}) panicked at src/e.rs:3:5:\nassertion `left == right` failed\n  left: 1\n right: {right}")
        };
        for (test, excerpt) in [
            ("core d", overflow(3480612)),
            ("core e", rows(2)),
            ("core f", equality(17, 2)),
            ("core g", equality(17, 2)),
        ] {
            row.tests.insert(
                test.to_string(),
                TestOutcome::Failed(Failure {
                    signature: failure_signature(&excerpt),
                    host_condition: None,
                    ending: None,
                    span: None,
                }),
            );
        }
        let from_excerpt = |name: &str, excerpt: String| BranchFailure {
            name: name.to_string(),
            signature: known_signature(&failure_signature(&excerpt)),
        };
        let lane = vec![
            from_excerpt("core d", overflow(851609)),
            from_excerpt("core e", rows(4)),
            from_excerpt("core f", equality(39, 3)),
            from_excerpt("core g", equality(39, 2)),
            BranchFailure {
                name: "core a".to_string(),
                signature: Some("left: 2 right: 1".to_string()),
            },
            BranchFailure {
                name: "core b".to_string(),
                signature: Some("boom".to_string()),
            },
            BranchFailure {
                name: "core c".to_string(),
                signature: None,
            },
        ];
        let attribution = partition(BASE, "linux", "rust-tests", &lane, found(&row));
        assert_eq!(
            attribution.failing_differently,
            vec![
                FailingDifferently {
                    name: "core e".to_string(),
                    here: "expected 3 rows, got 4".to_string(),
                    at_base: "expected 3 rows, got 2".to_string(),
                },
                FailingDifferently {
                    name: "core f".to_string(),
                    here: "assertion `left == right` failed | left: 1 | right: 3".to_string(),
                    at_base: "assertion `left == right` failed | left: 1 | right: 2".to_string(),
                },
                FailingDifferently {
                    name: "core a".to_string(),
                    here: "left: 2 right: 1".to_string(),
                    at_base: "boom".to_string(),
                },
            ]
        );
        assert_eq!(
            attribution.red_at_base,
            names(&["core d", "core g", "core b", "core c"])
        );
    }

    /// A finding `failed` on the base's row is red at base, one absent from it
    /// or merely allowlisted there passed at base, and a row that did not judge
    /// its audit observed none of them.
    #[test]
    fn a_plan_audit_failure_is_read_against_the_bases_audit() {
        use crate::execution::checks_main::{AuditFinding, RowAudit};
        let audited = |evaluated: bool| {
            let mut row = main_row(BASE, &[("t", "passed")]);
            row.plan_audit = Some(RowAudit {
                evaluated,
                note: None,
                findings: [
                    ("red", "failed"),
                    ("expired", "stale"),
                    ("known", "allowlisted"),
                ]
                .into_iter()
                .map(|(id, status)| {
                    (
                        id.to_string(),
                        AuditFinding {
                            status: status.to_string(),
                            issue: None,
                            excerpt: None,
                        },
                    )
                })
                .collect(),
            });
            row
        };
        let lane = failures(&[
            "plan-audit red",
            "plan-audit expired",
            "plan-audit known",
            "plan-audit new",
            "t",
        ]);

        let audited_row = audited(true);
        let attribution = partition(BASE, "linux", "rust-tests", &lane, found(&audited_row));
        assert_eq!(
            attribution.red_at_base,
            names(&["plan-audit red", "plan-audit expired"])
        );
        assert_eq!(
            attribution.green_at_base,
            names(&["plan-audit known", "plan-audit new", "t"])
        );
        assert!(attribution.unknown_at_base.is_empty());

        for row in [audited(false), main_row(BASE, &[("t", "passed")])] {
            let attribution = partition(BASE, "linux", "rust-tests", &lane, found(&row));
            assert!(attribution.red_at_base.is_empty());
            assert_eq!(attribution.green_at_base, names(&["t"]));
            assert_eq!(attribution.unknown_at_base.len(), 4);
        }
    }

    /// A gating audit on a tree whose tests all passed is a complete red with
    /// something to attribute, and a failure carries its runner's signature.
    #[test]
    fn a_complete_red_names_its_failures_with_their_signatures() {
        let parsed: ParsedCheckResult = serde_json::from_value(serde_json::json!({
            "schemaVersion": 1, "complete": true, "selection": "full",
            "parser": "nextest", "passed": 5, "failed": 1, "skipped": 0,
            "tests": [{"id": "core a", "status": "failed",
                       "failureMessage": "thread 'a' (7) panicked at a.rs:1:\nleft: 2 right: 1"}],
            "failures": [{"name": "core a"}, {"name": "plan-audit a.rs|wide-scan|events|aa"}],
        }))
        .unwrap();
        assert_eq!(
            complete_red_failures(false, false, None, Some(&parsed)),
            Some(vec![
                BranchFailure {
                    name: "core a".to_string(),
                    signature: Some("left: 2 right: 1".to_string()),
                },
                BranchFailure {
                    name: "plan-audit a.rs|wide-scan|events|aa".to_string(),
                    signature: None,
                },
            ])
        );
    }

    /// The structured result carries the buckets, the row's provenance, the
    /// qualifying reads, and the same headline and lines every text surface
    /// renders; a job id stays internal.
    #[test]
    fn the_structured_result_carries_the_rendered_headline_and_lines() {
        let row = main_row(BASE, &[("core a", "passed")]);
        let attribution = partition(
            BASE,
            "linux",
            "rust-tests",
            &failures(&["core a"]),
            found(&row),
        )
        .with_other_jobs(Ok(vec![OtherJobFailure {
            name: "core a".to_string(),
            observation: "cairn://p/cairn/check-observations/other".to_string(),
            commit: "6bfe8619aaaabbbb".to_string(),
            platform: "linux".to_string(),
            cadence: "review".to_string(),
            signature: "left: 2 right: 1".to_string(),
            same_failure: None,
            job: "job-secret".to_string(),
        }]))
        .with_elsewhere(Err("no such table".to_string()));
        let json = serde_json::to_value(&attribution).unwrap();
        assert_eq!(json["greenAtBase"], serde_json::json!(["core a"]));
        assert_eq!(json["check"], "rust-tests");
        assert_eq!(json["baseRow"]["state"], "found");
        assert_eq!(json["baseRow"]["matched"], "commit");
        assert_eq!(json["baseRow"]["observation"], row.reference.as_str());
        assert_eq!(json["compared"], attribution.compared());
        assert_eq!(json["accountedByBase"], false);
        assert_eq!(json["elsewhereUnread"], "no such table");
        assert_eq!(json["lines"][0]["kind"], "greenAtBase");
        assert_eq!(json["lines"][0]["observation"], row.reference.as_str());
        assert_eq!(json["lines"][1]["kind"], "unread");
        // The compared row is named once, on the line before.
        assert_eq!(
            json["lines"][0]["text"],
            serde_json::Value::String(texts(&attribution)[1].clone())
        );
        assert!(texts(&attribution)[1].ends_with(
            "core a (also red on 1 row of 1 other job: cairn://p/cairn/check-observations/other \
             at `6bfe8619aaaa` on linux, a review row, `left: 2 right: 1`)"
        ));
        assert!(!json.to_string().contains("job-secret"));
    }

    #[test]
    fn only_a_test_runners_complete_red_is_attributed() {
        let row = |parser: &str, passed: bool, kind: Option<&str>| CheckResultCacheEntry {
            source_observation_id: None,
            source_observation_evicted: false,
            project_id: "p".to_string(),
            tree_hash: "t".to_string(),
            input_hash: "i".to_string(),
            check_name: "rust-tests".to_string(),
            exit_code: if passed { 0 } else { 100 },
            passed,
            output_tail: String::new(),
            duration_ms: 1,
            ran_at: 1,
            target_results_json: Some(
                serde_json::json!({
                    "schemaVersion": 1, "complete": true, "selection": "full",
                    "parser": parser, "passed": 5, "failed": 1, "skipped": 0,
                    "failures": [{"name": "core a"}],
                })
                .to_string(),
            ),
            job_id: Some("job".to_string()),
            cached: Some(false),
            failure_kind: kind.map(str::to_string),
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
        assert_eq!(
            failing_tests(&row("nextest", false, None)),
            Some(failures(&["core a"]))
        );
        assert_eq!(failing_tests(&row("nextest", true, None)), None);
        assert_eq!(
            failing_tests(&row("rust-lint", false, None)),
            None,
            "a lint subtracts its own base"
        );
        assert_eq!(
            failing_tests(&row("nextest", false, Some("timed_out"))),
            None,
            "a death names no failure main could hold"
        );
    }

    // --- The ledger reads, against a migrated database. ---

    struct Observation<'a> {
        id: &'a str,
        commit: &'a str,
        platform: &'a str,
        job: &'a str,
        cadence: &'a str,
        ran_at: i64,
        /// (test, status, excerpt)
        tests: &'a [(&'a str, &'a str, &'a str)],
    }

    async fn ledger_db(temp: &tempfile::TempDir) -> LocalDb {
        let db = LocalDb::open_migrated_for_test(temp.path().join("attribution.db"))
            .await
            .unwrap();
        db.execute_script(
            "INSERT INTO workspaces(id, name, created_at, updated_at) VALUES('w','W',1,1);
             INSERT INTO projects(id, workspace_id, name, key, repo_path, created_at, updated_at)
               VALUES('p','w','Project','cairn','/tmp/repo',1,1);",
        )
        .await
        .unwrap();
        db
    }

    async fn observe(db: &LocalDb, row: Observation<'_>) {
        observe_tree(db, row, None).await
    }

    /// [`observe`], with the row's `tree_hash` set (else `t-{id}`).
    async fn observe_tree(db: &LocalDb, row: Observation<'_>, tree: Option<&str>) {
        let Observation {
            id,
            commit,
            platform,
            job,
            cadence,
            ran_at,
            tests,
        } = row;
        let (exit_code, verdict) = if tests.iter().any(|(_, status, _)| *status == "failed") {
            (100, "failed")
        } else {
            (0, "passed")
        };
        let tree = tree.map_or_else(|| format!("t-{id}"), str::to_string);
        let mut script = format!(
            "INSERT INTO check_result_observations
               (id, project_id, commit_sha, tree_hash, check_name, input_hash,
                environment_fingerprint, exit_code, verdict, complete, reusable,
                parser_version, result_schema_version, ran_at, duration_ms, job_id,
                cadence, output_tail, executor_id, verdict_platform, public_handle, selection)
             VALUES('{id}','p','{commit}','{tree}','rust-tests','i-{id}','env',{exit_code},
                    '{verdict}',1,1,1,1,{ran_at},5,'{job}','{cadence}','','host','{platform}',
                    'h-{id}','full');"
        );
        for (test, status, excerpt) in tests {
            script.push_str(&format!(
                "INSERT INTO check_test_results (observation_id, test_id, status, failure_excerpt)
                 VALUES('{id}','{test}','{status}','{excerpt}');"
            ));
        }
        db.execute_script(script).await.unwrap();
    }

    fn ledger<'a>(platform: &'a str) -> Ledger<'a> {
        Ledger {
            project_id: "p",
            project_key: "cairn",
            job_id: "job-branch",
            check: "rust-tests",
            platform,
        }
    }

    /// `base`, then `depth` first-parent ancestors `c1`..`c{depth}`.
    fn chain(depth: usize) -> MainChain {
        let commits: Vec<String> = std::iter::once("base".to_string())
            .chain((1..=depth).map(|depth| format!("c{depth}")))
            .collect();
        MainChain::from_log(&commits.join("\n"))
    }

    /// The base's Git tree in these fixtures. A row `observe` records has its
    /// own tree, `t-{id}`, unless `observe_tree` sets this one.
    const BASE_TREE: &str = "tree-of-base";

    async fn attribute_at(
        db: &LocalDb,
        platform: &str,
        chain: &MainChain,
        tree: Option<&str>,
        lane: &[BranchFailure],
    ) -> BaseAttribution {
        attribute_trusting(db, platform, &[platform], chain, tree, lane).await
    }

    async fn attribute_trusting(
        db: &LocalDb,
        platform: &str,
        trusted: &[&str],
        chain: &MainChain,
        tree: Option<&str>,
        lane: &[BranchFailure],
    ) -> BaseAttribution {
        let names = |executor: &str| executor.to_string();
        let base = BaseAt {
            commit: "base",
            tree,
            chain,
        };
        let trusted: Vec<String> = trusted
            .iter()
            .map(|platform| platform.to_string())
            .collect();
        attribute_on_chain(db, ledger(platform), base, Some(&trusted), lane, &names).await
    }

    async fn attribute(
        db: &LocalDb,
        platform: &str,
        chain: &MainChain,
        lane: &[BranchFailure],
    ) -> BaseAttribution {
        attribute_at(db, platform, chain, Some(BASE_TREE), lane).await
    }

    const NOTIFICATION_TESTS: [&str; 4] = [
        "notification_center::tests::badge_counts_unread",
        "notification_center::tests::dismiss_clears_badge",
        "notification_center::tests::groups_by_thread",
        "notification_center::tests::mutes_hide_rows",
    ];

    fn red_rows(tests: &[&'static str]) -> Vec<(&'static str, &'static str, &'static str)> {
        tests.iter().map(|test| (*test, "failed", "boom")).collect()
    }

    /// The 887889f3 specimen. Linux observed the exact base and failed the
    /// four tests; macOS's newest row is an older commit's. On Linux the four
    /// are red at base, compared against that row. On macOS they are unknown
    /// at base, the base named with the platform that had no row, Linux's red
    /// cited only as another platform's, and the older row never mentioned.
    #[tokio::test]
    async fn the_887889f3_pair_reads_red_at_base_on_linux_and_unknown_on_macos() {
        let temp = tempfile::tempdir().unwrap();
        let db = ledger_db(&temp).await;
        observe(
            &db,
            Observation {
                id: "linux-base",
                commit: "base",
                platform: "linux",
                job: "main:p",
                cadence: "main",
                ran_at: 2,
                tests: &red_rows(&NOTIFICATION_TESTS),
            },
        )
        .await;
        observe(
            &db,
            Observation {
                id: "mac-old",
                commit: "c1",
                platform: "macos",
                job: "main:p",
                cadence: "main",
                ran_at: 1,
                tests: &[("other", "passed", "")],
            },
        )
        .await;
        let lane = failures(&NOTIFICATION_TESTS);

        let linux = attribute(&db, "linux", &chain(1), &lane).await;
        assert_eq!(linux.red_at_base, names(&NOTIFICATION_TESTS));
        assert_eq!(linux.headline(), "4 red at base on linux");
        assert!(linux.accounted_by_base());
        assert_eq!(
            linux.compared(),
            "main `base` on linux (cairn://p/cairn/check-observations/1)"
        );

        let macos = attribute(&db, "macos", &chain(1), &lane).await;
        assert_eq!(macos.base_row, BaseRow::Absent);
        assert_eq!(macos.unknown_at_base, names(&NOTIFICATION_TESTS));
        assert!(!macos.accounted_by_base());
        assert_eq!(
            macos.headline(),
            "4 unknown at base (no complete run at base on macos)"
        );
        let tests = NOTIFICATION_TESTS.join(", ");
        assert_eq!(
            texts(&macos),
            vec![
                "compared against base `base` on macos, no qualifying row".to_string(),
                format!(
                    "4 unknown at base: no complete rust-tests run at base on macos: {tests}. \
                     For an answer, request the suite at the base: write cairn:~/checks \
                     {{suite:\"rust-tests\", revision:\"base\"}}"
                ),
                format!(
                    "4 red at base on linux, another platform's run and not a macos verdict: \
                     {tests} (cairn://p/cairn/check-observations/1)"
                ),
            ]
        );
        let rendered = format!(
            "{}\n{}\n{}",
            macos.headline(),
            texts(&macos).join("\n"),
            serde_json::to_string(&macos).unwrap()
        );
        for stale in ["c1", "check-observations/2", "not observed", "unattributed"] {
            assert!(!rendered.contains(stale), "{stale}: {rendered}");
        }
    }

    /// A check whose verdict trust set names both platforms treats a run on
    /// either as one verdict, so a macOS lane's base is answered by Linux's
    /// row at the exact base, and the comparison names Linux. A check trusted
    /// on macOS alone stays unknown at base, the reason naming what it
    /// looked on.
    #[tokio::test]
    async fn a_trusted_platforms_row_at_the_base_answers_for_another_platforms_lane() {
        let temp = tempfile::tempdir().unwrap();
        let db = ledger_db(&temp).await;
        observe(
            &db,
            Observation {
                id: "linux-base",
                commit: "base",
                platform: "linux",
                job: "main:p",
                cadence: "main",
                ran_at: 1,
                tests: &red_rows(&NOTIFICATION_TESTS),
            },
        )
        .await;
        let lane = failures(&NOTIFICATION_TESTS);
        let either = attribute_trusting(
            &db,
            "macos",
            &["macos", "linux"],
            &chain(1),
            Some(BASE_TREE),
            &lane,
        )
        .await;
        assert_eq!(either.red_at_base, names(&NOTIFICATION_TESTS));
        assert_eq!(either.headline(), "4 red at base on linux");
        assert_eq!(
            either.compared(),
            "main `base` on linux (cairn://p/cairn/check-observations/1)"
        );
        assert!(either.red_at_base_elsewhere.is_empty());

        let scoped = attribute(&db, "macos", &chain(1), &lane).await;
        assert_eq!(scoped.base_row, BaseRow::Absent);
        assert_eq!(
            scoped.headline(),
            "4 unknown at base (no complete run at base on macos)"
        );

        // Trusting both, with neither at the base, the reason names both.
        let empty = tempfile::tempdir().unwrap();
        let empty = ledger_db(&empty).await;
        let neither = attribute_trusting(
            &empty,
            "macos",
            &["macos", "linux"],
            &chain(1),
            Some(BASE_TREE),
            &lane,
        )
        .await;
        assert_eq!(
            neither.headline(),
            "4 unknown at base (no complete run at base on macos or linux)"
        );
        assert_eq!(
            neither.compared(),
            "base `base` on macos or linux, no qualifying row"
        );
    }

    /// An older row that failed the very tests the branch fails still never
    /// answers for the base: they stay unknown at base, and the older red is
    /// not cited.
    #[tokio::test]
    async fn an_older_row_that_failed_the_same_tests_is_never_the_base() {
        let temp = tempfile::tempdir().unwrap();
        let db = ledger_db(&temp).await;
        observe(
            &db,
            Observation {
                id: "mac-old",
                commit: "c1",
                platform: "macos",
                job: "main:p",
                cadence: "main",
                ran_at: 3,
                tests: &red_rows(&NOTIFICATION_TESTS),
            },
        )
        .await;
        let attribution = attribute(&db, "macos", &chain(1), &failures(&NOTIFICATION_TESTS)).await;
        assert_eq!(attribution.base_row, BaseRow::Absent);
        assert_eq!(attribution.unknown_at_base, names(&NOTIFICATION_TESTS));
        assert!(attribution.red_at_base.is_empty());
        assert!(attribution.red_at_base_elsewhere.is_empty());
        assert!(!texts(&attribution)
            .join("\n")
            .contains("check-observations/1"));
    }

    /// A row of another commit that observed the base's Git tree answers for
    /// the base, and says it matched by tree. The branch's own row on that
    /// tree never does, however new.
    #[tokio::test]
    async fn a_tree_matched_row_answers_for_the_base() {
        let temp = tempfile::tempdir().unwrap();
        let db = ledger_db(&temp).await;
        for (id, commit, job, cadence, ran_at, status) in [
            ("other", "other", "main:p", "main", 1, "failed"),
            ("mine", "head", "job-branch", "review", 2, "passed"),
        ] {
            observe_tree(
                &db,
                Observation {
                    id,
                    commit,
                    platform: "linux",
                    job,
                    cadence,
                    ran_at,
                    tests: &[("a", status, "boom")],
                },
                Some(BASE_TREE),
            )
            .await;
        }
        let lane = failures(&["a"]);
        let attribution = attribute(&db, "linux", &chain(1), &lane).await;
        assert_eq!(attribution.red_at_base, names(&["a"]));
        let row = attribution.base_row.found().expect("a tree-matched row");
        assert_eq!(
            (row.commit.as_str(), row.matched),
            ("other", BaseMatch::Tree)
        );
        assert_eq!(
            texts(&attribution)[0],
            "compared against main `other` on linux (cairn://p/cairn/check-observations/1), \
             same tree as base `base`"
        );

        // Without the base's tree only its commit is looked for, and the
        // reason says so.
        let unread = attribute_at(&db, "linux", &chain(1), None, &lane).await;
        assert_eq!(unread.base_row, BaseRow::Absent);
        assert_eq!(
            unread.headline(),
            "1 unknown at base (no complete run at base on linux; base tree unread)"
        );
    }

    /// A test the base's row skipped, or never had, was not run there: it is
    /// unknown at base, never passed at base.
    #[tokio::test]
    async fn a_test_the_base_row_did_not_run_is_unknown_not_passed() {
        let temp = tempfile::tempdir().unwrap();
        let db = ledger_db(&temp).await;
        observe(
            &db,
            Observation {
                id: "linux-base",
                commit: "base",
                platform: "linux",
                job: "main:p",
                cadence: "main",
                ran_at: 1,
                tests: &[("a", "skipped", ""), ("z", "passed", "")],
            },
        )
        .await;
        let attribution = attribute(&db, "linux", &chain(1), &failures(&["a", "new"])).await;
        assert!(attribution.green_at_base.is_empty());
        assert_eq!(attribution.unknown_at_base, names(&["a", "new"]));
        assert_eq!(
            attribution.headline(),
            "2 unknown at base on linux (not run at base)"
        );
        assert_eq!(
            texts(&attribution)[1],
            "2 unknown at base: the run at base did not run them (new on this branch, or \
             skipped there): a, new"
        );
    }

    /// A read of the base's row that fails leaves every failure unknown at
    /// base and says why, rather than leaving the lane unattributed.
    #[tokio::test]
    async fn an_unread_base_row_is_unknown_and_says_why() {
        let temp = tempfile::tempdir().unwrap();
        let db = ledger_db(&temp).await;
        observe(
            &db,
            Observation {
                id: "linux-base",
                commit: "base",
                platform: "linux",
                job: "main:p",
                cadence: "main",
                ran_at: 1,
                tests: &[("a", "failed", "boom")],
            },
        )
        .await;
        db.execute_script("DROP TABLE check_test_results;")
            .await
            .unwrap();
        let attribution = attribute(&db, "linux", &chain(1), &failures(&["a"])).await;
        assert!(
            matches!(attribution.base_row, BaseRow::Unread { .. }),
            "{attribution:?}"
        );
        assert_eq!(attribution.unknown_at_base, names(&["a"]));
        assert_eq!(
            attribution.headline(),
            "1 unknown at base (main's runs at base on linux could not be read)"
        );
        assert!(
            texts(&attribution)[1].contains("check_test_results"),
            "{:?}",
            texts(&attribution)
        );
    }

    /// The exact base observed on the lane's own platform answers by itself,
    /// green and red, and an exact base's row on another platform is not read
    /// for a test the platform's own row answered.
    #[tokio::test]
    async fn the_exact_base_on_this_platform_answers_green_and_red() {
        let temp = tempfile::tempdir().unwrap();
        let db = ledger_db(&temp).await;
        observe(
            &db,
            Observation {
                id: "linux-base",
                commit: "base",
                platform: "linux",
                job: "main:p",
                cadence: "main",
                ran_at: 2,
                tests: &[("red", "failed", "boom"), ("green", "passed", "")],
            },
        )
        .await;
        observe(
            &db,
            Observation {
                id: "mac-base",
                commit: "base",
                platform: "macos",
                job: "main:p",
                cadence: "main",
                ran_at: 3,
                tests: &[("green", "failed", "boom")],
            },
        )
        .await;
        let attribution = attribute(&db, "linux", &chain(2), &failures(&["red", "green"])).await;
        assert_eq!(attribution.red_at_base, names(&["red"]));
        assert_eq!(attribution.green_at_base, names(&["green"]));
        assert_eq!(
            attribution.base_row.found().map(|row| row.matched),
            Some(BaseMatch::Commit)
        );
        assert!(attribution.red_at_base_elsewhere.is_empty());
        assert!(attribution.main_rate_unread.is_none());
    }

    /// A cached alias at the base names an observation of an older commit
    /// under a key that does not fold every input (cairn/5883). That source
    /// observed another tree, so no row answers for the base.
    #[tokio::test]
    async fn an_alias_at_the_base_does_not_make_an_older_row_the_base() {
        let temp = tempfile::tempdir().unwrap();
        let db = ledger_db(&temp).await;
        observe(
            &db,
            Observation {
                id: "source",
                commit: "c1",
                platform: "linux",
                job: "main:p",
                cadence: "manual",
                ran_at: 1,
                tests: &[("a", "passed", "")],
            },
        )
        .await;
        db.execute_script(
            "INSERT INTO check_result_commit_aliases (
                project_id, commit_sha, check_name, environment_fingerprint,
                result_schema_version, source_observation_id, tree_hash, input_hash,
                disposition, evaluated_at)
             VALUES ('p', 'base', 'rust-tests', 'env', 1, 'source', 't-base', 'i-source',
                     'cached', 2);",
        )
        .await
        .unwrap();
        let attribution = attribute(&db, "linux", &chain(1), &failures(&["a"])).await;
        assert_eq!(attribution.base_row, BaseRow::Absent);
        assert!(attribution.green_at_base.is_empty());
        assert_eq!(attribution.unknown_at_base, names(&["a"]));
    }

    /// A suite the base's contract does not define, or one that trusts no
    /// platform, is never looked up: a complete row at the base does not
    /// answer, every failure is unknown at base with that reason, and no check
    /// request is offered, since no run could answer.
    #[tokio::test]
    async fn a_suite_no_run_at_base_can_answer_is_unknown_without_a_remedy() {
        let temp = tempfile::tempdir().unwrap();
        let db = ledger_db(&temp).await;
        observe(
            &db,
            Observation {
                id: "linux-base",
                commit: "base",
                platform: "linux",
                job: "main:p",
                cadence: "main",
                ran_at: 1,
                tests: &[("a", "failed", "boom")],
            },
        )
        .await;
        let names_of = |executor: &str| executor.to_string();
        let base = BaseAt {
            commit: "base",
            tree: Some(BASE_TREE),
            chain: &chain(1),
        };
        let lane = failures(&["a"]);
        let not_at_base =
            attribute_on_chain(&db, ledger("linux"), base, None, &lane, &names_of).await;
        let untrusted =
            attribute_on_chain(&db, ledger("linux"), base, Some(&[]), &lane, &names_of).await;
        for (attribution, state, headline, line) in [
            (
                &not_at_base,
                BaseRow::NotAtBase,
                "1 unknown at base (rust-tests is not a check at base)",
                "1 unknown at base: the checks contract at base does not define rust-tests, so \
                 no run at the base answers for it: a",
            ),
            (
                &untrusted,
                BaseRow::Untrusted,
                "1 unknown at base (rust-tests trusts no platform's verdict)",
                "1 unknown at base: rust-tests declares an empty verdictPlatforms, so no \
                 platform's run is its verdict: a",
            ),
        ] {
            assert_eq!(attribution.base_row, state);
            assert_eq!(attribution.unknown_at_base, names(&["a"]));
            assert!(attribution.red_at_base.is_empty());
            assert_eq!(attribution.headline(), headline);
            let lines = attribution.lines();
            assert_eq!(lines[0].text, line);
            assert!(lines.iter().all(|line| line.remedy.is_none()), "{lines:?}");
            assert!(!texts(attribution).join("\n").contains("cairn:~/checks"));
        }
    }

    /// A tree read that fills its bound with rows that are not verdicts (here
    /// rows where no test ran) can hide a complete row past it. That is
    /// inconclusive, never absence: the reason says the read was bounded. One
    /// row fewer, and the complete row past them answers.
    #[tokio::test]
    async fn a_full_tree_read_without_a_verdict_is_inconclusive_not_absent() {
        use crate::execution::checks_main::TREE_CANDIDATE_SCAN;
        let temp = tempfile::tempdir().unwrap();
        let db = ledger_db(&temp).await;
        let empty_ids: Vec<String> = (0..TREE_CANDIDATE_SCAN)
            .map(|n| format!("empty-{n}"))
            .collect();
        for (n, id) in empty_ids.iter().enumerate() {
            observe_tree(
                &db,
                Observation {
                    id,
                    commit: id,
                    platform: "linux",
                    job: "main:p",
                    cadence: "manual",
                    ran_at: 10 + n as i64,
                    tests: &[],
                },
                Some(BASE_TREE),
            )
            .await;
        }
        observe_tree(
            &db,
            Observation {
                id: "past",
                commit: "past",
                platform: "linux",
                job: "main:p",
                cadence: "main",
                ran_at: 1,
                tests: &[("a", "failed", "boom")],
            },
            Some(BASE_TREE),
        )
        .await;
        let lane = failures(&["a"]);
        let bounded = attribute(&db, "linux", &chain(1), &lane).await;
        assert_eq!(
            bounded.base_row,
            BaseRow::Inconclusive {
                platforms: vec!["linux".to_string()]
            }
        );
        assert_eq!(bounded.unknown_at_base, names(&["a"]));
        assert_eq!(
            bounded.headline(),
            "1 unknown at base (inconclusive: no complete run within the bounded reads at base \
             on linux)"
        );
        assert!(bounded.lines()[0].text.contains("older runs were not read"));
        assert!(bounded.lines()[0].remedy.is_some());

        db.execute_script("DELETE FROM check_result_observations WHERE id = 'empty-0';")
            .await
            .unwrap();
        let answered = attribute(&db, "linux", &chain(1), &lane).await;
        assert_eq!(answered.red_at_base, names(&["a"]));
        assert_eq!(
            answered.base_row.found().map(|row| row.commit.as_str()),
            Some("past")
        );
    }

    /// A base-commit seek on the lane's own platform that fills its bound with
    /// rows that are not verdicts does not end the lookup: the next trusted
    /// platform's complete row at the base answers. With no such row the
    /// answer is inconclusive, never absent.
    #[tokio::test]
    async fn a_full_commit_seek_moves_on_to_the_next_trusted_platform() {
        use crate::execution::checks_main::BASE_CANDIDATE_SCAN;
        let temp = tempfile::tempdir().unwrap();
        let db = ledger_db(&temp).await;
        let mut script = String::new();
        for n in 0..BASE_CANDIDATE_SCAN {
            script.push_str(&format!(
                "INSERT INTO check_result_observations
                   (id, project_id, commit_sha, tree_hash, check_name, input_hash,
                    environment_fingerprint, exit_code, verdict, complete, reusable,
                    parser_version, result_schema_version, ran_at, duration_ms, job_id,
                    cadence, output_tail, executor_id, verdict_platform, public_handle,
                    selection)
                 VALUES('mac-{n}','p','base','t-mac-{n}','rust-tests','i-mac-{n}','env',0,
                        'passed',1,1,1,1,{},5,'main:p','manual','','host','macos',
                        'h-mac-{n}','full');",
                10 + n
            ));
        }
        db.execute_script(&script).await.unwrap();
        let lane = failures(&["a"]);
        let trusting = ["macos", "linux"];
        let inconclusive =
            attribute_trusting(&db, "macos", &trusting, &chain(1), Some(BASE_TREE), &lane).await;
        assert_eq!(
            inconclusive.base_row,
            BaseRow::Inconclusive {
                platforms: vec!["macos".to_string()]
            }
        );
        assert_eq!(inconclusive.unknown_at_base, names(&["a"]));

        observe(
            &db,
            Observation {
                id: "linux-base",
                commit: "base",
                platform: "linux",
                job: "main:p",
                cadence: "main",
                ran_at: 1,
                tests: &[("a", "failed", "boom")],
            },
        )
        .await;
        let answered =
            attribute_trusting(&db, "macos", &trusting, &chain(1), Some(BASE_TREE), &lane).await;
        assert_eq!(answered.red_at_base, names(&["a"]));
        let row = answered.base_row.found().expect("linux's row at the base");
        assert_eq!(
            (row.platform.as_str(), row.matched),
            ("linux", BaseMatch::Commit)
        );
    }

    /// Main green at the exact base beside recent failures on other jobs: the
    /// test stays passed at base (another job's red is no exemption), and each
    /// other job's row is cited with its tree, platform, cadence and whether
    /// it failed the same way. The branch's own rows are never cited.
    #[tokio::test]
    async fn other_jobs_failures_corroborate_without_exempting() {
        let temp = tempfile::tempdir().unwrap();
        let db = ledger_db(&temp).await;
        let rows: [(&str, &str, &str, &str, &str, i64, &str); 4] = [
            ("base", "base", "linux", "main:p", "main", 1, "passed"),
            ("same", "x1", "linux", "job-other", "review", 5, "failed"),
            ("differ", "x2", "macos", "job-third", "write", 4, "failed"),
            ("mine", "x3", "linux", "job-branch", "review", 6, "failed"),
        ];
        for (id, commit, platform, job, cadence, ran_at, status) in rows {
            let excerpt = if id == "differ" {
                "other failure"
            } else {
                "left: 2 right: 1"
            };
            observe(
                &db,
                Observation {
                    id,
                    commit,
                    platform,
                    job,
                    cadence,
                    ran_at,
                    tests: &[("a", status, excerpt), ("z", "passed", "")],
                },
            )
            .await;
        }
        let lane = vec![BranchFailure {
            name: "a".to_string(),
            signature: Some("left: 2 right: 1".to_string()),
        }];
        let attribution = attribute(&db, "linux", &chain(1), &lane).await;

        assert_eq!(attribution.green_at_base, names(&["a"]));
        assert!(
            attribution.intermittent_on_main.is_empty(),
            "{attribution:?}"
        );
        let cited: Vec<(&str, Option<bool>)> = attribution
            .other_jobs
            .iter()
            .map(|row| (row.observation.as_str(), row.same_failure))
            .collect();
        assert_eq!(
            cited,
            vec![
                ("cairn://p/cairn/check-observations/2", Some(true)),
                ("cairn://p/cairn/check-observations/3", Some(false)),
            ]
        );
        let line = &texts(&attribution)[1];
        assert!(
            line.contains("a (also red on 2 rows of 2 other jobs: "),
            "{line}"
        );
        assert!(
            line.contains("at `x1` on linux, a review row, the same failure"),
            "{line}"
        );
        assert!(
            line.contains("at `x2` on macos, a write row, `other failure`"),
            "{line}"
        );
        assert_eq!(
            attribution.headline(),
            "1 failed here, passed at base on linux"
        );
    }

    mod exact_base {
        use super::*;
        use crate::orchestrator::merge_queue::evidence::tests::{
            ledger, record, test_failure, Obs,
        };

        async fn evidence(db: &LocalDb) -> ExactBaseEvidence {
            let expected = ExpectedLaneSeal {
                input_hash: "input".into(),
                verdict_environment_hash: "venv".into(),
            };
            exact_base_evidence(db, "p", "base", "rust-tests", "linux", &expected)
                .await
                .unwrap()
        }

        /// A whole-suite row at the base under another lane contract, or in
        /// another verdict environment, is not the base's verdict.
        #[tokio::test]
        async fn a_row_at_the_base_under_another_contract_or_environment_is_unusable() {
            let temp = tempfile::tempdir().unwrap();
            let db = ledger(&temp).await;
            record(
                &db,
                Obs {
                    input: "other-command",
                    ..Obs::red("other-contract", "base")
                },
            )
            .await;
            let reason = unusable(evidence(&db).await);
            assert!(reason.contains("input key other-command"), "{reason}");

            let temp = tempfile::tempdir().unwrap();
            let db = ledger(&temp).await;
            record(
                &db,
                Obs {
                    environment: "other-runner",
                    ..Obs::red("other-environment", "base")
                },
            )
            .await;
            let reason = unusable(evidence(&db).await);
            assert!(
                reason.contains("verdict environment other-runner"),
                "{reason}"
            );
        }

        fn unusable(evidence: ExactBaseEvidence) -> String {
            match evidence {
                ExactBaseEvidence::Unusable { reason } => reason,
                other => panic!("expected Unusable, got {other:?}"),
            }
        }

        /// The strict row at the base answers with its failures, past a newer
        /// filtered row at the base; an ancestor's row never does.
        #[tokio::test]
        async fn a_strict_row_at_the_base_answers_with_its_failures() {
            let temp = tempfile::tempdir().unwrap();
            let db = ledger(&temp).await;
            record(&db, Obs::red("at-base", "base")).await;
            record(
                &db,
                Obs {
                    ran_at: 5,
                    selection: Some("filtered"),
                    ..Obs::green("filtered", "base")
                },
            )
            .await;
            record(
                &db,
                Obs {
                    ran_at: 9,
                    ..Obs::green("ancestor", "c1")
                },
            )
            .await;
            assert_eq!(
                evidence(&db).await,
                ExactBaseEvidence::Strict {
                    observation_id: "at-base".into(),
                    failures: [test_failure("a")].into(),
                }
            );
        }

        #[tokio::test]
        async fn nothing_at_the_base_is_absent_whatever_an_ancestor_ran() {
            let temp = tempfile::tempdir().unwrap();
            let db = ledger(&temp).await;
            record(&db, Obs::green("ancestor", "c1")).await;
            assert_eq!(evidence(&db).await, ExactBaseEvidence::Absent);
        }

        #[tokio::test]
        async fn a_filtered_row_at_the_base_is_unusable() {
            let temp = tempfile::tempdir().unwrap();
            let db = ledger(&temp).await;
            record(
                &db,
                Obs {
                    selection: Some("filtered"),
                    ..Obs::green("filtered", "base")
                },
            )
            .await;
            let reason = unusable(evidence(&db).await);
            assert!(reason.contains("filtered"), "{reason}");
        }

        #[tokio::test]
        async fn an_incomplete_row_at_the_base_is_unusable() {
            let temp = tempfile::tempdir().unwrap();
            let db = ledger(&temp).await;
            record(
                &db,
                Obs {
                    complete: false,
                    ..Obs::green("incomplete", "base")
                },
            )
            .await;
            let reason = unusable(evidence(&db).await);
            assert!(reason.contains("incomplete"), "{reason}");
        }

        /// An alias at the base names an ancestor's run: evidence at the base,
        /// but not of the base.
        #[tokio::test]
        async fn an_alias_of_an_ancestors_row_at_the_base_is_unusable() {
            let temp = tempfile::tempdir().unwrap();
            let db = ledger(&temp).await;
            record(&db, Obs::green("ancestor", "c1")).await;
            db.execute_script(
                "INSERT INTO check_result_commit_aliases (
                    project_id, commit_sha, check_name, environment_fingerprint,
                    result_schema_version, source_observation_id, tree_hash, input_hash,
                    disposition, evaluated_at)
                 VALUES ('p', 'base', 'rust-tests', 'env', 1, 'ancestor', 't-c1',
                         'i-ancestor', 'cached', 2);",
            )
            .await
            .unwrap();
            let reason = unusable(evidence(&db).await);
            assert!(reason.contains("alias of observation ancestor"), "{reason}");
        }
    }
}
