//! Structured per-test parsing of project-check output.
//!
//! A project check's verdict is its EXIT CODE — a check passes iff its command
//! exits `0`, and that decision is made by the runners in
//! [`crate::execution::checks`] / [`crate::execution::checks_turn_end`]. This
//! module is pure ENRICHMENT layered on top of that verdict: given a check's
//! command and its captured combined output, it extracts the failing test
//! identifiers, the pass/fail/skip counts, and (where the runner exposes one) a
//! short per-failure message. The agent-facing surfaces use that to say WHAT
//! failed instead of only `exit 101`, so the agent does not have to re-run the
//! whole suite to learn which tests broke.
//!
//! ## Fail-closed
//!
//! Parsing NEVER changes a verdict. The exit code stays the sole authority for
//! pass/fail; a parse only adds detail. A command with no recognized runner, a
//! missing reporter, or output a parser cannot make sense of yields `None` (or a
//! zero-failure result), and the surfaces degrade to the raw output tail —
//! today's behavior — rather than breaking or flipping a failing exit to a pass.
//!
//! ## Parser selection
//!
//! A structured result file (`CAIRN_CHECK_RESULT_JSON=`, folded into the output
//! by the executor) names its own parser, so it wins for ANY command: a
//! per-test result from any test runner in [`TEST_RUNNER_PARSERS`]
//! (scripts/test-rust-nextest.ts writes `nextest`, scripts/test-frontend.ts
//! writes `vitest`) or a `rust-lint` verdict (scripts/check-rust.ts). Without
//! one, the runner family is detected from the COMMAND STRING, not a config
//! field, so the `checks` schema stays unextended and no new field can drift
//! across its four consumers (`config/project_settings.rs`, the TS
//! `CheckCommand`, the editor, and docs). The repo's Rust entry points
//! (`test:rust`, `nextest`, and `cargo test`) route to the rust parser,
//! `vitest` and the repo's frontend entry point (`test:frontend`, which shards
//! vitest) to the vitest parser, `bun test` to the bun parser, and `tsc` to the
//! tsc parser. A command that names none of them (`bun run test:api`) is still
//! read when its output carries a runner's own closing summary: bun's
//! `Ran N tests across M files.` or vitest's `Tests  … (N)`.
//!
//! ## The persisted shape (`target_results_json`)
//!
//! [`ParsedCheckResult`] is what serializes into the `check_result_cache`
//! `target_results_json` column. It is deliberately the SUBSTRATE future
//! baseline/delta work consumes: `failures[].name` is a stable per-test
//! identifier that can be compared across two sealed trees to attribute a break
//! to a diff. The column keeps the counts and every `tests[]` entry except the
//! plain passes ([`CheckTestResult::is_plain_pass`], dropped by
//! [`without_plain_passes`]): one record per passing test was nearly all of
//! its bytes, and no reader of the column needs a passing test's name. The full
//! shape is documented in `docs/checks.md`.

use std::borrow::Cow;
use std::sync::LazyLock;

use regex::Regex;

use crate::execution::check_evidence::{EvidenceAccounting, Ingestion, NAMED_IDS, RERUN_PASS};
use crate::execution::checks::{RustcDiagnostic, RustcSpan};

/// Chars of failure detail inlined per failing check into either surface (the
/// write-cadence inline summary and the turn-end `### Systematic checks`
/// section). One constant for both surfaces, sized at the turn-end section's
/// historical 1500-char cap.
const FAILURE_EXCERPT_CHARS: usize = 1_500;

/// Failing test names listed inline before collapsing the rest into `+N more`.
pub(crate) const MAX_FAILURE_NAMES: usize = 5;

/// Cap on a single per-failure message excerpt, keeping the stored JSON and the
/// rendered lines bounded regardless of a runner's stack-trace verbosity.
const MESSAGE_CHARS: usize = 240;

/// Cap on a structured result's `report`. Mirrors `LINT_REPORT_CHARS` in
/// scripts/lib/lint-report.ts; re-applied here because the file is input.
const REPORT_CHARS: usize = 1_500;

/// The `parser` a `scripts/check-rust.ts` result file names: a static lint
/// verdict, not a test enumeration.
pub(crate) const RUST_LINT_PARSER: &str = "rust-lint";

/// The `parser` a `scripts/check-lint.ts` result file names: eslint's verdict,
/// which on a branch is the findings it adds over its base.
pub(crate) const ESLINT_PARSER: &str = "eslint";

/// Every `parser` whose result is a static lint verdict: `failed` counts gating
/// sites, and `complete` says whether the lint measured anything at all.
const LINT_PARSERS: [&str; 2] = [RUST_LINT_PARSER, ESLINT_PARSER];

/// Whether `parser` names a lint (see [`LINT_PARSERS`]).
pub(crate) fn is_lint_parser(parser: &str) -> bool {
    LINT_PARSERS.contains(&parser)
}

/// The most fingerprints a lint result may record as its tree's finding set.
/// Mirrors `MAX_RECORDED_FINDINGS` in scripts/lib/lint-baseline.ts; a set
/// past it is dropped rather than truncated, because a truncated baseline
/// subtracts too little and charges a branch with its base's remainder.
pub(crate) const MAX_LINT_TREE_FINDINGS: usize = 1_000;

/// Cap on one recorded fingerprint. Deterministic, so a base and a branch cap
/// the same finding to the same string.
const FINGERPRINT_CHARS: usize = 1_000;

/// The `parser` a `bun test` run is recorded under.
pub(crate) const BUN_TEST_PARSER: &str = "bun-test";

/// The `parser` plain `cargo test` (libtest) output is recorded under. It is
/// not nextest's: it prints no `Summary` witness, and its tally is the sum of
/// each binary's `test result:` line.
pub(crate) const CARGO_TEST_PARSER: &str = "cargo-test";

/// Every `parser` whose counts are real tests, as opposed to `tsc`'s type-error
/// tally or `rust-lint`'s gating sites. The one list every verdict, reuse, and
/// rendering decision consults, and the set of result-file parsers accepted as
/// per-test results.
const TEST_RUNNER_PARSERS: [&str; 4] = ["nextest", "vitest", BUN_TEST_PARSER, CARGO_TEST_PARSER];

/// Whether `parser` names a test runner (see [`TEST_RUNNER_PARSERS`]).
pub(crate) fn is_test_runner_parser(parser: &str) -> bool {
    TEST_RUNNER_PARSERS.contains(&parser)
}

/// Structured result of parsing one check's output. Serializes (camelCase) into
/// the `check_result_cache.target_results_json` column. Enrichment only — the
/// authoritative pass/fail verdict is the exit code, stored separately.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ParsedCheckResult {
    /// Version of the canonical per-test JSON contract.
    #[serde(default = "current_result_schema_version")]
    pub(crate) schema_version: u32,
    /// Whether the producer enumerated the complete selected test manifest.
    #[serde(default)]
    pub(crate) complete: bool,
    /// `full`, `filtered`, `empty`, or `unknown`.
    #[serde(default = "unknown_selection")]
    pub(crate) selection: String,
    /// Final result for every selected test when `complete` is true. A result
    /// read back from `check_result_cache` holds only the entries that are not
    /// plain passes ([`without_plain_passes`]); the counts below cover the rest.
    #[serde(default)]
    pub(crate) tests: Vec<CheckTestResult>,
    /// Self-skips lacking manifest or environment authority.
    #[serde(default)]
    pub(crate) undeclared_skips: usize,
    /// Which runner produced this: a [`TEST_RUNNER_PARSERS`] entry, `"tsc"`,
    /// or [`RUST_LINT_PARSER`].
    pub parser: String,
    /// Passing test count. `0` for tsc, which has no test concept.
    pub(crate) passed: usize,
    /// Failing test / error count (the runner's own tally when available).
    pub(crate) failed: usize,
    /// Suites that failed as a whole without any test failing: a vitest file
    /// that could not be COLLECTED (unresolved import, `vi.mock` hoisting error,
    /// throwing top-level). Such a file runs no test, so it contributes nothing
    /// to `failed` even though it fails the run — leaving a red check with
    /// nothing named. Zero for runners that have no separate collection phase.
    #[serde(default)]
    pub(crate) suite_failures: usize,
    /// Skipped / ignored / todo test count.
    pub(crate) skipped: usize,
    /// Tests the rust-tests fast tier terminated at its per-test budget:
    /// started, never finished. Neither passed nor failed, so they are outside
    /// `tests_run()` and can never be counted as a pass. Nonzero only under
    /// `selection: "fast"`.
    #[serde(default)]
    pub(crate) deferred: usize,
    /// The failing tests, in report order. This is the substrate future
    /// baseline/delta work compares across trees, so `name` is a stable
    /// identifier.
    pub(crate) failures: Vec<CheckFailure>,
    /// A compact, summary-first rendering of the verdict written by the check
    /// itself, including nextest's independent Summary witness. The stored output excerpt leads with it, so a
    /// red's cause survives however much chatter the run printed after it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) report: Option<String>,
    /// Where the lane's wall clock went, when its runner measured it (the
    /// rust-tests runner does; see `scripts/lib/lane-phases.ts`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) phases: Option<CheckPhases>,
    /// The run's own statement that its exit vouches for nothing, and why: the
    /// producer judged the environment it ran in unfit to answer for the change
    /// (`runtime bun 1.3.13 ≠ pinned 1.4.4`). Taken from the structured result
    /// whichever parser produced the rest, and a green carrying it is
    /// unverified however complete the rest of the result is.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) unverified: Option<String>,
    /// The finding sets a lint verdict (`eslint`, `rust-lint`) was read from:
    /// the linted tree's own set (what makes this row a baseline for a branch
    /// cut from its tree) and, on a branch, the base it subtracted.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) lint_findings: Option<LintFindings>,
    /// The plan audit's one judgment of the lane (`scripts/lib/plan-audit.ts`).
    /// `None` for a lane that carries no audit. Its rows that gate also appear
    /// in `failures`, named [`PLAN_AUDIT_FAILURE_PREFIX`] and their identity, so
    /// a branch's attribution reads them like tests; no test count includes them.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) plan_audit: Option<ParsedPlanAudit>,
    /// What the producer's result accounts for, from its runner's starts and
    /// tally to the rows it handed off ([`EvidenceAccounting`]). `None` for a
    /// producer that writes none and for an unreadable block.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub accounting: Option<EvidenceAccounting>,
    /// What this core received from a per-test result and kept. Set for every
    /// parsed test artifact, whatever its producer wrote.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) ingestion: Option<Ingestion>,
    /// rustc's errors with every site they name, from a Rust lane whose
    /// compile failed (`compileDiagnostics`), as
    /// [`compile_diagnostics_from_artifact`] admitted them.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub(crate) compile_diagnostics: Vec<RustcDiagnostic>,
}

/// What a plan-audit failure's name opens with. The rest is its row's `id`.
pub(crate) const PLAN_AUDIT_FAILURE_PREFIX: &str = "plan-audit ";

/// The exit a runner leaves with when the audit gates on an otherwise clean
/// run (`auditExitCode`). Any other nonzero exit is the run's own, so a gating
/// audit never explains it.
pub(crate) const PLAN_AUDIT_EXIT_CODE: i32 = 1;

/// See [`ParsedCheckResult::plan_audit`].
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct ParsedPlanAudit {
    /// `evaluated` or `not-evaluated`.
    pub(crate) state: String,
    /// Why it was not evaluated.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) note: Option<String>,
    /// No test ran, so there was nothing to judge.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub(crate) ran_no_test: bool,
    /// `full`, `filtered` or `empty`.
    #[serde(default = "unknown_selection")]
    pub(crate) selection: String,
    #[serde(default)]
    pub(crate) explained: usize,
    #[serde(default)]
    pub(crate) rows: Vec<PlanAuditRow>,
    /// The measurements nothing here reads, carried so a reused row renders what
    /// the row it reuses said.
    #[serde(flatten)]
    pub(crate) measurements: serde_json::Map<String, serde_json::Value>,
}

impl ParsedPlanAudit {
    pub(crate) fn evaluated(&self) -> bool {
        self.state == "evaluated"
    }

    /// Whether a reader is told this run went unjudged. Only a narrow selection that
    /// ran no test goes unsaid. Silence from tests that did run cannot tell a run that
    /// reached no statement from a hook that stopped capturing, so a selection whose
    /// tests touch no database (cairn-tls's own tests alone) says so on
    /// every head.
    pub(crate) fn tells_it_went_unjudged(&self) -> bool {
        !self.evaluated() && (!self.ran_no_test || self.selection == "full")
    }

    pub(crate) fn gating(&self) -> impl Iterator<Item = &PlanAuditRow> {
        self.rows.iter().filter(|row| row.gates())
    }
}

/// One `(file, rule, table, statement)` identity's standing in a run.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct PlanAuditRow {
    pub(crate) id: String,
    /// `failed`, `allowlisted`, `reported` or `stale`.
    pub(crate) status: String,
    pub(crate) file: String,
    pub(crate) rule: String,
    pub(crate) table: String,
    pub(crate) statement: String,
    #[serde(default)]
    pub(crate) lines: Vec<i64>,
    #[serde(default)]
    pub(crate) columns: Vec<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) sql_head: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) issue: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) kind: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) known_shape: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) excerpt: Option<String>,
}

impl PlanAuditRow {
    pub(crate) fn gates(&self) -> bool {
        plan_audit_status_gates(&self.status)
    }

    fn failure(&self) -> CheckFailure {
        let lines = self
            .lines
            .iter()
            .map(i64::to_string)
            .collect::<Vec<_>>()
            .join(",");
        let site = format!("{}:{lines}", self.file);
        let message = if self.status == "stale" {
            format!(
                "allowlist entry is stale: {} on {} was explained at {site} and came back clean; remove it{}",
                self.rule,
                self.table,
                self.issue
                    .as_deref()
                    .map(|issue| format!(" ({issue})"))
                    .unwrap_or_default()
            )
        } else {
            format!(
                "{} on {} at {site}: {}",
                self.rule,
                self.table,
                self.sql_head.as_deref().unwrap_or("")
            )
        };
        CheckFailure {
            name: format!("{PLAN_AUDIT_FAILURE_PREFIX}{}", self.id),
            message: Some(cap_chars(&message, MESSAGE_CHARS)),
        }
    }
}

/// Whether a stored finding's status turns a lane red.
pub(crate) fn plan_audit_status_gates(status: &str) -> bool {
    matches!(status, "failed" | "stale")
}

/// See [`ParsedCheckResult::lint_findings`] and `scripts/lib/lint-baseline.ts`.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct LintFindings {
    /// The `tool|rule|file|message` fingerprint of every finding in the linted
    /// tree, whatever the verdict subtracted. `None` when the tree held more
    /// than [`MAX_LINT_TREE_FINDINGS`], so the row can never be a baseline.
    #[serde(default)]
    pub(crate) tree: Option<Vec<String>>,
    /// The base a branch verdict subtracted; absent for a whole-tree verdict.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) baseline: Option<LintBaselineRecord>,
}

/// Which base a branch's lint verdict was computed against, so the verdict can
/// be re-read with its baseline named.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct LintBaselineRecord {
    pub(crate) base: String,
    pub(crate) commit: String,
    pub(crate) tree: String,
    pub(crate) input_hash: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) inherited: Option<usize>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) resolved: Option<usize>,
    /// Why the base had no finding set to subtract.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) missing: Option<String>,
}

impl ParsedCheckResult {
    /// The linted tree's whole finding set, when this result recorded one.
    pub(crate) fn lint_tree_findings(&self) -> Option<&[String]> {
        self.lint_findings.as_ref()?.tree.as_deref()
    }

    /// How many of the plan audit's rows gate.
    pub(crate) fn plan_audit_gating(&self) -> usize {
        self.plan_audit
            .as_ref()
            .map_or(0, |audit| audit.gating().count())
    }

    /// Whether `exit` is the plan audit's own red: a clean run the audit turned
    /// nonzero, as opposed to a run that failed some other way beside it.
    pub(crate) fn exit_is_plan_audits(&self, exit: Option<i32>) -> bool {
        exit == Some(PLAN_AUDIT_EXIT_CODE) && self.plan_audit_gating() > 0
    }

    /// Why the plan audit did not judge this run, when it did not.
    pub(crate) fn plan_audit_not_evaluated(&self) -> Option<String> {
        self.plan_audit
            .as_ref()
            .filter(|audit| audit.tells_it_went_unjudged())
            .map(|audit| {
                audit
                    .note
                    .clone()
                    .unwrap_or_else(|| "no reason recorded".to_string())
            })
    }
}

/// A lane's duration divided into phases on one timeline, so they sum to the
/// command's wall clock: `setup` (the command's prelude, probes, planning, and
/// the fast tier's fixture run), `compile` (each cargo pass up to its `Finished`
/// line), `test` (each pass after it), `doctest`, and `publish` (result
/// assembly between and after passes).
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct CheckPhases {
    /// `executor` when the timeline starts at the executor's spawn stamp,
    /// `process` when it starts at the runner script, missing the prelude.
    pub origin: String,
    pub setup_ms: u64,
    pub compile_ms: u64,
    pub test_ms: u64,
    #[serde(default)]
    pub doctest_ms: u64,
    pub publish_ms: u64,
    /// Crates cargo compiled across every pass. Zero means nothing was stale.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub compiled_units: Option<u64>,
    #[serde(default)]
    pub passes: Vec<CheckPhasePass>,
}

/// One cargo invocation of a lane: `full`, `related`, `targeted`, the fast
/// tier's `local`, `warmup`, and `global`, or `doctest`.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct CheckPhasePass {
    pub name: String,
    pub(crate) wall_ms: u64,
    pub compile_ms: u64,
    pub test_ms: u64,
    #[serde(default)]
    pub(crate) compiled_units: u64,
    /// How many of `compiled_units` were workspace (local-path) crates' lines;
    /// the rest is dependency work. `None` on results from runners that did
    /// not count it, where the split is unknown.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) local_units: Option<u64>,
    /// The workspace (local-path) crates among `compiled_units`, by name; the
    /// registry crates a cold build also compiles are counted, not named.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub(crate) compiled_crates: Vec<String>,
    /// nextest's own `Summary [ Xs ]` for the pass, when it printed one.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub summary_ms: Option<u64>,
}

/// More passes than any lane runs; a result claiming more is not a lane's.
const MAX_PHASE_PASSES: usize = 16;

/// Far more crates than the workspace holds, so a pass naming more is not one.
const MAX_PASS_COMPILED_CRATES: usize = 256;

/// A cargo package name: what `Compiling <name>` can carry, and nothing longer.
fn plausible_crate_name(name: &str) -> bool {
    !name.is_empty()
        && name.len() <= 64
        && name
            .chars()
            .all(|c| c.is_ascii_alphanumeric() || c == '-' || c == '_')
}

impl CheckPhases {
    /// The `phases` a result file carries, when it is one this core can store.
    /// The file is the runner's input, so a malformed or implausible object is
    /// dropped rather than trusted; the rest of the result still parses.
    fn from_artifact(value: &serde_json::Value) -> Option<Self> {
        let phases: Self = serde_json::from_value(value.get("phases")?.clone()).ok()?;
        let representable = [
            phases.setup_ms,
            phases.compile_ms,
            phases.test_ms,
            phases.doctest_ms,
            phases.publish_ms,
        ]
        .into_iter()
        .chain(phases.compiled_units)
        .chain(phases.passes.iter().flat_map(|pass| {
            [
                pass.wall_ms,
                pass.compile_ms,
                pass.test_ms,
                pass.compiled_units,
            ]
            .into_iter()
            .chain(pass.local_units)
        }))
        .all(|value| i64::try_from(value).is_ok());
        let crates_plausible = phases.passes.iter().all(|pass| {
            pass.compiled_crates.len() <= MAX_PASS_COMPILED_CRATES
                && pass
                    .compiled_crates
                    .iter()
                    .all(|name| plausible_crate_name(name))
        });
        (matches!(phases.origin.as_str(), "executor" | "process")
            && phases.passes.len() <= MAX_PHASE_PASSES
            && representable
            && crates_plausible)
            .then_some(phases)
    }
}

fn current_result_schema_version() -> u32 {
    1
}

fn unknown_selection() -> String {
    "unknown".to_string()
}

#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct CheckTestResult {
    pub(crate) id: String,
    pub(crate) status: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) duration_ms: Option<u64>,
    #[serde(default = "one_attempt")]
    pub(crate) attempts: u32,
    #[serde(default)]
    pub(crate) retried: bool,
    #[serde(default)]
    pub(crate) flaky: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) failure_message: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) skip_reason: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) skip_declaration: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) skip_declaration_source: Option<String>,
    /// When the runner saw the test start, in milliseconds from the lane's
    /// timeline origin (`phases.origin`). Only the rust-tests runner stamps it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) started_offset_ms: Option<u64>,
}

fn one_attempt() -> u32 {
    1
}

impl CheckTestResult {
    /// A test that passed on its first attempt and carries nothing beyond its
    /// identity and timing: no retry, no flake mark, no message, no skip
    /// provenance. Its whole contribution is one to `passed`, so a store keeps
    /// it as that count rather than as an entry. Anything else (a failure, a
    /// skip, a pass that needed a retry or was marked flaky) is kept whole.
    pub(crate) fn is_plain_pass(&self) -> bool {
        self.status == "passed"
            && self.attempts <= 1
            && !self.retried
            && !self.flaky
            && self.failure_message.is_none()
            && self.skip_reason.is_none()
            && self.skip_declaration.is_none()
            && self.skip_declaration_source.is_none()
    }
}

/// A serialized [`ParsedCheckResult`] without its plain passes
/// ([`CheckTestResult::is_plain_pass`]), the shape `check_result_cache` keeps.
/// `None` when there is nothing to drop: not JSON, no `tests` array, or no plain
/// pass in it, so the caller keeps the bytes it has.
///
/// Only `tests` changes. Every other field, a newer build's included, is
/// carried as read, and an entry this build cannot read is kept. The shape
/// stays `schemaVersion` 1: it deserializes into the same struct and every
/// reader answers from the counts and the kept entries.
pub(crate) fn without_plain_passes(json: &str) -> Option<String> {
    use serde::Deserialize;
    let mut value: serde_json::Value = serde_json::from_str(json).ok()?;
    let tests = value.get_mut("tests")?.as_array_mut()?;
    let read = tests.len();
    tests.retain(|test| !CheckTestResult::deserialize(test).is_ok_and(|test| test.is_plain_pass()));
    (tests.len() < read).then(|| value.to_string())
}

/// `json` as `check_result_cache.target_results_json` stores it
/// ([`without_plain_passes`]), or as given when there is nothing to drop.
pub(crate) fn stored_result_json(json: Option<String>) -> Option<String> {
    json.map(|json| without_plain_passes(&json).unwrap_or(json))
}

impl ParsedCheckResult {
    /// Transfer loss is diagnostic, not lost enumeration or a changed verdict.
    pub fn transfer_notice(&self) -> Option<&str> {
        self.report
            .as_deref()?
            .lines()
            .find(|line| line.starts_with("Check result transfer: "))
    }

    /// Whether this parse came from a TEST RUNNER (`nextest`/`vitest`), whose
    /// pass/fail counts denote real tests, rather than `tsc`, whose `failed` is a
    /// type-error tally with no "test count" meaning. Verdict surfaces gate the
    /// `N tests` / `no tests matched` rendering on this so a passing typecheck is
    /// never labelled with a bogus test count.
    pub(crate) fn is_test_runner(&self) -> bool {
        self.verdict_facts().is_test_runner()
    }

    /// See [`VerdictFacts::is_incomplete_lint`].
    pub(crate) fn is_incomplete_lint(&self) -> bool {
        self.verdict_facts().is_incomplete_lint()
    }

    /// See [`VerdictFacts::tests_run`].
    pub(crate) fn tests_run(&self) -> usize {
        self.verdict_facts().tests_run()
    }

    /// The fields of this result that decide whether its green is verified.
    pub fn verdict_facts(&self) -> VerdictFacts<'_> {
        VerdictFacts {
            parser: Cow::Borrowed(&self.parser),
            selection: Cow::Borrowed(&self.selection),
            complete: self.complete,
            passed: self.passed,
            failed: self.failed,
            skipped: self.skipped,
            unverified: self.unverified.as_deref().map(Cow::Borrowed),
        }
    }

    /// Whether this is a fast-tier lane result: the change's related selection
    /// run in full, then the rest of the workspace under a per-test budget. Its
    /// verdict never speaks for the whole suite.
    pub(crate) fn is_fast_tier(&self) -> bool {
        self.selection == FAST_TIER_SELECTION
    }

    /// The one rendering of a fast-tier population, shared by every verdict
    /// surface so a fast green can never read as a bare one: `fast tier: 8501
    /// ran, 3596 deferred` (plus `, N skipped` when any were). `None` for any
    /// other selection.
    pub(crate) fn fast_tier_label(&self) -> Option<String> {
        self.is_fast_tier()
            .then(|| fast_tier_label(self.tests_run(), self.deferred, self.skipped))
    }
}

/// Everything of a [`ParsedCheckResult`] that
/// [`crate::execution::checks_status::verdict_evidence`] reads, and nothing else.
///
/// The per-test array is the bulk of a stored result (megabytes for a full
/// rust-tests run) and has no bearing on the verdict, so a reader that needs
/// only the verdict projects these fields out in SQL with
/// [`VERDICT_FACTS_SQL`] instead of copying and parsing the whole document.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct VerdictFacts<'a> {
    pub(crate) parser: Cow<'a, str>,
    pub(crate) selection: Cow<'a, str>,
    pub(crate) complete: bool,
    pub(crate) passed: usize,
    pub(crate) failed: usize,
    pub(crate) skipped: usize,
    /// See [`ParsedCheckResult::unverified`].
    pub(crate) unverified: Option<Cow<'a, str>>,
}

/// Projects `target_results_json` onto the [`VerdictFacts`] fields as one small
/// JSON array, parsed once inside the database. Malformed JSON projects to
/// NULL, which reads as no structured result exactly as a failed full parse
/// does, instead of failing the whole query.
pub const VERDICT_FACTS_SQL: &str = "CASE WHEN json_valid(target_results_json) \
     THEN json_extract(target_results_json,'$.parser','$.selection','$.complete',\
     '$.passed','$.failed','$.skipped','$.unverified') END";

impl VerdictFacts<'_> {
    /// Whether these facts came from a TEST RUNNER ([`TEST_RUNNER_PARSERS`]),
    /// whose pass/fail counts denote real tests, rather than `tsc`, whose
    /// `failed` is a type-error tally with no "test count" meaning.
    pub(crate) fn is_test_runner(&self) -> bool {
        is_test_runner_parser(&self.parser)
    }

    /// A lint result ([`LINT_PARSERS`]) whose lint did not run to completion:
    /// cargo was not runnable, no crate was selected, clippy died without a
    /// verdict, or eslint produced no report. Such a result measured nothing, so
    /// an exit 0 beside it is not a verified pass.
    ///
    /// Deliberately not every non-test parse with `complete == false`: tsc sets
    /// `complete: false` to mean "not a test enumeration", not "never measured".
    pub(crate) fn is_incomplete_lint(&self) -> bool {
        is_lint_parser(&self.parser) && !self.complete
    }

    /// Tests the runner actually executed: passed + failed. Skipped/ignored tests
    /// did not run, and deferred tests never reached a verdict, so both are
    /// excluded from the "was anything validated?" tally that distinguishes a
    /// real green from a zero-selection green.
    pub(crate) fn tests_run(&self) -> usize {
        self.passed + self.failed
    }
}

impl VerdictFacts<'static> {
    /// Decodes a [`VERDICT_FACTS_SQL`] projection under the same rules
    /// [`ParsedCheckResult`] deserializes with: `parser` and the three counts
    /// are required (a document missing one has no structured result),
    /// `selection` defaults to `unknown`, and `complete` to false.
    pub fn from_projection(projection: &str) -> Option<Self> {
        type Projection = (
            Option<String>,
            Option<String>,
            Option<bool>,
            Option<usize>,
            Option<usize>,
            Option<usize>,
            Option<String>,
        );
        let (parser, selection, complete, passed, failed, skipped, unverified): Projection =
            serde_json::from_str(projection).ok()?;
        Some(Self {
            parser: Cow::Owned(parser?),
            selection: Cow::Owned(selection.unwrap_or_else(unknown_selection)),
            complete: complete.unwrap_or(false),
            passed: passed?,
            failed: failed?,
            skipped: skipped?,
            unverified: unverified.map(Cow::Owned),
        })
    }
}

/// The `selection` a fast-tier lane result declares.
pub const FAST_TIER_SELECTION: &str = "fast";

/// `fast tier: N ran, D deferred[, S skipped]` — the label every surface uses.
pub(crate) fn fast_tier_label(ran: usize, deferred: usize, skipped: usize) -> String {
    let mut label = format!("fast tier: {ran} ran, {deferred} deferred");
    if skipped > 0 {
        label.push_str(&format!(", {skipped} skipped"));
    }
    label
}

/// One failing test / error site.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct CheckFailure {
    /// Stable identifier for the failing test / error site: a nextest
    /// `<crate> <test::path>`, a vitest full test title, or a tsc
    /// `file(line,col)`.
    pub(crate) name: String,
    /// A short, single-line excerpt of the failure message when the runner
    /// exposes one cleanly (vitest assertion text, tsc error text). `None` for
    /// nextest, whose per-test panic text is not reliably attributable from its
    /// human output; callers fall back to the raw output tail there.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) message: Option<String>,
}

/// Runner family a check's output should be parsed as.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ParserKind {
    /// `cargo nextest` (primary) or `cargo test` (fallback) output.
    Rust,
    Vitest,
    BunTest,
    Tsc,
}

/// Whether `command` runs Vitest: names it, or is the repo's frontend runner.
pub(crate) fn is_vitest_command(command: &str) -> bool {
    detect_parser(command) == Some(ParserKind::Vitest)
}

/// Whether `command` names a test runner, so a run of it that produced no
/// structured result measured nothing a verdict can rest on.
pub(crate) fn is_test_runner_command(command: &str) -> bool {
    matches!(
        detect_parser(command),
        Some(ParserKind::Rust | ParserKind::Vitest | ParserKind::BunTest)
    )
}

/// Detect the runner family from the command string. Returns `None` for a
/// command with no recognized runner; [`parse_check_output`] then looks for a
/// runner's closing summary in the output before degrading to exit code + raw
/// tail.
fn detect_parser(command: &str) -> Option<ParserKind> {
    if command.contains("nextest")
        || command.contains("cargo test")
        || command.contains("test:rust")
    {
        return Some(ParserKind::Rust);
    }
    if command.contains("vitest") || command.contains("test:frontend") {
        return Some(ParserKind::Vitest);
    }
    if command.contains("bun test") {
        return Some(ParserKind::BunTest);
    }
    if command.contains("tsc") {
        return Some(ParserKind::Tsc);
    }
    None
}

/// Parse one check's combined output into a [`ParsedCheckResult`]. A structured
/// result file wins regardless of the command; otherwise the parser is selected
/// from `command`, and for a command that names no runner (a package script such
/// as `bun run test:api`), from the runner summary its output closes with.
/// Returns `None` when none of these yields anything — the caller then degrades
/// to the raw output tail. A recognized runner that simply found no failures
/// still returns `Some` (a zero-failure result), which is a valid "green at this
/// tree" record for future baseline work.
///
/// A structured result's `unverified` declaration rides on whichever parse wins,
/// and stands alone (a result with no counts) for a runner Cairn has no parser
/// for, so a lane can disown its green without first growing a parser.
pub(crate) fn parse_check_output(command: &str, output: &str) -> Option<ParsedCheckResult> {
    let clean = strip_ansi(output);
    let parsed = parse_structured_artifact(&clean).or_else(|| match detect_parser(command) {
        Some(ParserKind::Rust) => parse_rust(&clean),
        Some(ParserKind::Vitest) => parse_vitest(&clean),
        Some(ParserKind::BunTest) => parse_bun_test(&clean),
        Some(ParserKind::Tsc) => parse_tsc(&clean),
        None => parse_bun_test(&clean).or_else(|| parse_vitest_summary(&clean)),
    });
    let parsed = parsed.map(|parsed| reconcile_nextest_summary(parsed, &clean));
    let Some((declaring_parser, reason)) = declared_unverified(&clean) else {
        return parsed;
    };
    Some(match parsed {
        Some(parsed) => ParsedCheckResult {
            unverified: Some(reason),
            ..parsed
        },
        None => ParsedCheckResult {
            schema_version: 1,
            complete: false,
            selection: unknown_selection(),
            tests: vec![],
            undeclared_skips: 0,
            parser: declaring_parser,
            passed: 0,
            failed: 0,
            suite_failures: 0,
            skipped: 0,
            deferred: 0,
            failures: vec![],
            report: None,
            phases: None,
            unverified: Some(reason),
            lint_findings: None,
            compile_diagnostics: Vec::new(),
            plan_audit: None,
            accounting: None,
            ingestion: None,
        },
    })
}

/// The independent reporter must agree with a whole-run artifact even when an
/// older producer incorrectly claimed its enumeration was complete.
fn reconcile_nextest_summary(mut parsed: ParsedCheckResult, output: &str) -> ParsedCheckResult {
    if parsed.parser != "nextest" || parsed.selection != "full" {
        return parsed;
    }
    let report = parsed.report.as_deref().unwrap_or("");
    let rerun_summary = parsed
        .accounting
        .as_ref()
        .and_then(|accounting| accounting.rerun_summary.clone());
    let Some((summary, rerun)) = witnessed_pass_summary(report, output, rerun_summary.as_deref())
    else {
        if format!("{output}\n{report}")
            .lines()
            .any(|line| strip_ansi(line).trim_start().starts_with("Summary ["))
        {
            parsed.complete = false;
            parsed.report = Some(head_chars(
                &format!("nextest Summary witness is ambiguous or unsupported\n{report}"),
                REPORT_CHARS,
            ));
        }
        return parsed;
    };
    let self_skipped = parsed
        .tests
        .iter()
        .filter(|test| test.status == "skipped" && test.skip_reason.is_some())
        .count();
    // nextest tallies a test its filter left out as skipped but reports no row
    // for it; the producer names those as its passes' `filteredSkips`. A
    // rerun's own filtered skips belong to the rerun's Summary, not this one.
    let filtered_skips: usize = parsed.accounting.as_ref().map_or(0, |accounting| {
        accounting
            .passes
            .iter()
            .filter(|pass| pass.pass != RERUN_PASS)
            .map(|pass| pass.filtered_skips)
            .sum()
    });
    // A folded rerun moved each failure whose rerun passed (less the reruns
    // that passed only by self-skipping) from failed to passed.
    let folded = parsed
        .accounting
        .as_ref()
        .filter(|accounting| accounting.folded_rerun());
    let promoted = match (folded, rerun) {
        (None, _) => Some(0),
        (Some(accounting), Some(rerun)) => rerun
            .passed
            .checked_sub(accounting.transfers.rerun_declined),
        (Some(_), None) => None,
    };
    let matched = promoted.is_some_and(|promoted| {
        parsed.passed.checked_add(self_skipped) == summary.passed.checked_add(promoted)
            && parsed.failed.checked_add(promoted) == Some(summary.failed + summary.timed_out)
    }) && parsed
        .skipped
        .checked_sub(self_skipped)
        .and_then(|skipped| skipped.checked_add(filtered_skips))
        == Some(summary.skipped)
        && parsed.deferred == 0;
    if !matched {
        parsed.complete = false;
        let diagnostic = format!(
            "nextest Summary/enumeration mismatch: runner {} passed, {} failed, {} skipped, {} timed out; persisted enumeration {} passed, {} failed, {} skipped, {} deferred; {} self-skip pass-to-skip transfers; {} filtered skips",
            summary.passed, summary.failed, summary.skipped, summary.timed_out,
            parsed.passed, parsed.failed, parsed.skipped, parsed.deferred, self_skipped, filtered_skips
        );
        parsed.report = Some(head_chars(
            &format!("{diagnostic}\n{}", parsed.report.as_deref().unwrap_or("")),
            REPORT_CHARS,
        ));
    }
    parsed
}

/// The runner a structured result names and its `unverified` declaration, when
/// it makes one: a non-blank string, capped like any other excerpt because the
/// file is the command's input.
fn declared_unverified(clean: &str) -> Option<(String, String)> {
    let value = structured_artifact(clean)?;
    let reason = value.get("unverified")?.as_str()?.trim();
    if reason.is_empty() {
        return None;
    }
    let parser = value
        .get("parser")
        .and_then(|parser| parser.as_str())
        .unwrap_or("unknown");
    Some((parser.to_string(), cap_chars(reason, MESSAGE_CHARS)))
}

/// The line prefix the executor writes a check's result file under.
pub(crate) const RESULT_ARTIFACT_JSON_MARKER: &str = "CAIRN_CHECK_RESULT_JSON=";

/// The structured result a runner script handed back through the executor, as
/// the last `CAIRN_CHECK_RESULT_JSON=` line of the output, when it decodes to a
/// schema this coordinator understands. The executor appends that line itself,
/// after the child exits, so the last one is the executor's and an earlier one
/// is something the command printed.
fn structured_artifact(output: &str) -> Option<serde_json::Value> {
    let json = output
        .lines()
        .rev()
        .find_map(|line| line.trim().strip_prefix(RESULT_ARTIFACT_JSON_MARKER))?;
    let value: serde_json::Value = serde_json::from_str(json).ok()?;
    (value.get("schemaVersion")?.as_u64()? == 1).then_some(value)
}

/// Whether the runner declared that this run selected nothing to check.
///
/// True only for a structured result whose `selection` is `"empty"`, whichever
/// runner wrote it. A missing or malformed result is not a declaration, so it
/// answers false: absence of evidence about the selection is not evidence that
/// nothing ran.
pub(crate) fn declared_empty_selection(output: &str) -> bool {
    structured_artifact(output)
        .and_then(|value| {
            value
                .get("selection")
                .and_then(|selection| selection.as_str())
                .map(|selection| selection == "empty")
        })
        .unwrap_or(false)
}

/// The memory class the runner declared it compiled (`memoryClass` in its
/// result file), which decides the profile a configured check's run teaches.
/// `None` when the result is missing, malformed, or makes no declaration.
pub(crate) fn declared_memory_class(
    output: &str,
) -> Option<crate::execution::selection::MemoryClass> {
    use crate::execution::selection::MemoryClass;
    match structured_artifact(output)?.get("memoryClass")?.as_str()? {
        "narrow" => Some(MemoryClass::Narrow),
        "heavy" => Some(MemoryClass::Heavy),
        _ => None,
    }
}

/// Parse the result file. Only parsers this core understands are accepted: a
/// per-test result from any [`TEST_RUNNER_PARSERS`] runner, or a
/// [`LINT_PARSERS`] verdict. Anything else (an unknown parser, malformed JSON)
/// returns `None` so command detection still gets its turn.
fn parse_structured_artifact(clean: &str) -> Option<ParsedCheckResult> {
    let value = structured_artifact(clean)?;
    match value.get("parser")?.as_str()? {
        parser if is_lint_parser(parser) => parse_lint_artifact(&value, parser),
        parser if is_test_runner_parser(parser) => parse_test_artifact(&value, parser),
        _ => None,
    }
}

/// The bounds a runner's `compileDiagnostics` is held to, the same as
/// `COMPILE_DIAGNOSTIC_LIMITS` in `scripts/lib/adapters/clippy.ts`.
const MAX_COMPILE_DIAGNOSTICS: usize = 200;
const MAX_SECONDARY_SPANS: usize = 16;
const MAX_SPAN_PATH_CHARS: usize = 4096;

/// A span whose path names a site in any checkout: worktree-relative or
/// `<external>/…`, never absolute, a drive, a backslash or a `..` step.
fn portable_span(span: RustcSpan) -> Option<RustcSpan> {
    let file = span.file;
    let portable = !file.is_empty()
        && file.chars().count() <= MAX_SPAN_PATH_CHARS
        && !file.starts_with('/')
        && file.as_bytes().get(1) != Some(&b':')
        && !file.contains('\\')
        && !file.split('/').any(|part| part == "..");
    (portable && span.line > 0).then(|| RustcSpan {
        file,
        line: span.line,
        label: span.label.map(|label| cap_chars(&label, MESSAGE_CHARS)),
    })
}

/// The result's `compileDiagnostics`, validated where it crosses into the
/// core: an entry whose primary site is not portable is dropped, as is any
/// such secondary site, and every count and string is bounded. A block this
/// core cannot read is no diagnostics, never a red.
fn compile_diagnostics_from_artifact(value: &serde_json::Value) -> Vec<RustcDiagnostic> {
    let Some(entries) = value
        .get("compileDiagnostics")
        .and_then(|entries| entries.as_array())
    else {
        return Vec::new();
    };
    entries
        .iter()
        .filter_map(|entry| serde_json::from_value::<RustcDiagnostic>(entry.clone()).ok())
        .filter_map(|diagnostic| {
            Some(RustcDiagnostic {
                primary: portable_span(diagnostic.primary)?,
                secondary: diagnostic
                    .secondary
                    .into_iter()
                    .filter_map(portable_span)
                    .take(MAX_SECONDARY_SPANS)
                    .collect(),
                code: diagnostic.code.map(|code| cap_chars(&code, MESSAGE_CHARS)),
                message: cap_chars(&diagnostic.message, MESSAGE_CHARS),
                package: diagnostic.package.filter(|name| {
                    name.len() <= MESSAGE_CHARS
                        && !name.is_empty()
                        && name
                            .bytes()
                            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_'))
                }),
            })
        })
        .take(MAX_COMPILE_DIAGNOSTICS)
        .collect()
}

/// A canonical per-test result. Every count is derived from the rows, so a
/// writer cannot claim a tally its rows do not carry.
fn parse_test_artifact(value: &serde_json::Value, parser: &str) -> Option<ParsedCheckResult> {
    let rows: Vec<CheckTestResult> = serde_json::from_value(value.get("tests")?.clone()).ok()?;
    let mut ingestion = Ingestion {
        received: rows.len(),
        ..Ingestion::default()
    };
    let mut tests: Vec<CheckTestResult> = Vec::with_capacity(rows.len());
    let mut indices = std::collections::HashMap::<String, usize>::new();
    let mut invalid = Vec::new();
    for row in rows {
        if row.id.trim().is_empty()
            || !matches!(
                row.status.as_str(),
                "passed" | "failed" | "skipped" | "deferred"
            )
        {
            invalid.push(format!("invalid terminal row: {} ({})", row.id, row.status));
            ingestion.invalid_rows += 1;
            continue;
        }
        if let Some(index) = indices.get(&row.id).copied() {
            invalid.push(format!("duplicate test identity: {}", row.id));
            ingestion.duplicate_rows += 1;
            if ingestion.duplicate_ids.len() < NAMED_IDS {
                ingestion
                    .duplicate_ids
                    .push(row.id.chars().take(MESSAGE_CHARS).collect());
            }
            // Preserve a named failure for diagnosis rather than letting a
            // first pass hide it behind the database's unique key.
            if row.status == "failed" {
                tests[index] = row;
            }
        } else {
            indices.insert(row.id.clone(), tests.len());
            tests.push(row);
        }
    }
    let complete = value
        .get("complete")
        .and_then(|v| v.as_bool())
        .unwrap_or(false)
        && invalid.is_empty();
    let report = value.get("report").and_then(|v| v.as_str()).unwrap_or("");
    let report = [invalid.join("\n"), report.to_string()]
        .into_iter()
        .filter(|part| !part.trim().is_empty())
        .collect::<Vec<_>>()
        .join("\n");
    let report = (!report.is_empty()).then(|| head_chars(&report, REPORT_CHARS));
    let passed = tests.iter().filter(|test| test.status == "passed").count();
    let failed = tests.iter().filter(|test| test.status == "failed").count();
    let skipped = tests.iter().filter(|test| test.status == "skipped").count();
    // A deferred row is counted only as deferred. It is never folded into
    // `passed` (it did not pass) nor `failed` (no assertion failed).
    let deferred = tests
        .iter()
        .filter(|test| test.status == "deferred")
        .count();
    // A block this core cannot read is the lane carrying no audit, never a red.
    let plan_audit: Option<ParsedPlanAudit> = value
        .get("planAudit")
        .and_then(|audit| serde_json::from_value(audit.clone()).ok());
    let failures = tests
        .iter()
        .filter(|test| test.status == "failed")
        .map(|test| CheckFailure {
            name: test.id.clone(),
            message: test
                .failure_message
                .clone()
                .map(|message| cap_chars(first_line(&message), MESSAGE_CHARS)),
        })
        .chain(
            plan_audit
                .iter()
                .flat_map(ParsedPlanAudit::gating)
                .map(PlanAuditRow::failure),
        )
        .collect();
    ingestion.kept = tests.len();
    Some(ParsedCheckResult {
        plan_audit,
        accounting: EvidenceAccounting::from_artifact(value),
        ingestion: Some(ingestion),
        schema_version: 1,
        complete,
        selection: value
            .get("selection")
            .and_then(|v| v.as_str())
            .unwrap_or("unknown")
            .to_string(),
        tests,
        undeclared_skips: value
            .get("undeclaredSkips")
            .and_then(|v| v.as_u64())
            .unwrap_or(0) as usize,
        parser: parser.to_string(),
        passed,
        failed,
        skipped,
        suite_failures: 0,
        deferred,
        report,
        phases: CheckPhases::from_artifact(value),
        failures,
        unverified: None,
        lint_findings: None,
        compile_diagnostics: compile_diagnostics_from_artifact(value),
    })
}

/// A lint verdict (`scripts/check-rust.ts`, `scripts/check-lint.ts`).
/// `complete` is taken from the file and read as `false` when missing, so a
/// result that cannot vouch for a full lint never becomes a clean measurement.
/// No test counts are invented: `failed` is the gating-site tally, as it is for
/// tsc. A result's finding sets are kept only when well formed and within
/// [`MAX_LINT_TREE_FINDINGS`]; a set that is not is recorded as absent, never
/// truncated.
fn parse_lint_artifact(value: &serde_json::Value, parser: &str) -> Option<ParsedCheckResult> {
    #[derive(serde::Deserialize)]
    struct LintFailure {
        name: String,
        #[serde(default)]
        message: Option<String>,
    }
    let failures: Vec<LintFailure> = serde_json::from_value(value.get("failures")?.clone()).ok()?;
    let failures: Vec<CheckFailure> = failures
        .into_iter()
        .map(|failure| CheckFailure {
            name: failure.name,
            message: failure
                .message
                .map(|message| cap_chars(first_line(&message), MESSAGE_CHARS))
                .filter(|message| !message.is_empty()),
        })
        .collect();
    let report = value
        .get("report")
        .and_then(|v| v.as_str())
        .map(|report| head_chars(report.trim_end(), REPORT_CHARS))
        .filter(|report| !report.trim().is_empty());
    let lint_findings = value
        .get("lintFindings")
        .and_then(|findings| serde_json::from_value::<LintFindings>(findings.clone()).ok())
        .map(|mut findings| {
            findings.tree = findings
                .tree
                .filter(|tree| tree.len() <= MAX_LINT_TREE_FINDINGS)
                .map(|tree| {
                    tree.iter()
                        .map(|print| cap_chars(print, FINGERPRINT_CHARS))
                        .collect()
                });
            findings
        });
    Some(ParsedCheckResult {
        schema_version: 1,
        complete: value
            .get("complete")
            .and_then(|v| v.as_bool())
            .unwrap_or(false),
        selection: value
            .get("selection")
            .and_then(|v| v.as_str())
            .unwrap_or("unknown")
            .to_string(),
        tests: vec![],
        undeclared_skips: 0,
        parser: parser.to_string(),
        passed: 0,
        failed: failures.len(),
        skipped: 0,
        suite_failures: 0,
        phases: CheckPhases::from_artifact(value),
        deferred: 0,
        failures,
        report,
        unverified: None,
        lint_findings,
        plan_audit: None,
        accounting: None,
        ingestion: None,
        compile_diagnostics: compile_diagnostics_from_artifact(value),
    })
}

// ---------------------------------------------------------------------------
// tsc
// ---------------------------------------------------------------------------

static TSC_ERROR: LazyLock<Regex> = LazyLock::new(|| {
    // `path(line,col): error TS2322: message` — tsc's line-structured output,
    // stable across pretty/plain modes once ANSI is stripped (plain when piped,
    // which is how the check runner captures it).
    Regex::new(r"(?m)^\s*(\S.*?)\((\d+),(\d+)\): error (TS\d+): (.+)$").unwrap()
});

fn parse_tsc(clean: &str) -> Option<ParsedCheckResult> {
    let failures: Vec<CheckFailure> = TSC_ERROR
        .captures_iter(clean)
        .map(|cap| CheckFailure {
            name: format!("{}({},{})", &cap[1], &cap[2], &cap[3]),
            message: Some(cap_chars(
                &format!("{}: {}", &cap[4], cap[5].trim()),
                MESSAGE_CHARS,
            )),
        })
        .collect();
    // Always `Some`: an empty match set is a coherent zero-error verdict (a
    // passing typecheck), and a failing exit with no matched errors still
    // records structured emptiness so callers fall back to the raw tail.
    Some(ParsedCheckResult {
        schema_version: 1,
        complete: false,
        selection: "unknown".to_string(),
        tests: vec![],
        undeclared_skips: 0,
        parser: "tsc".to_string(),
        passed: 0,
        failed: failures.len(),
        skipped: 0,
        suite_failures: 0,
        phases: None,
        deferred: 0,
        report: None,
        failures,
        unverified: None,
        lint_findings: None,
        compile_diagnostics: Vec::new(),
        plan_audit: None,
        accounting: None,
        ingestion: None,
    })
}

// ---------------------------------------------------------------------------
// vitest (JSON reporter)
// ---------------------------------------------------------------------------

fn parse_vitest(clean: &str) -> Option<ParsedCheckResult> {
    parse_vitest_json(clean).or_else(|| parse_vitest_summary(clean))
}

fn parse_vitest_json(clean: &str) -> Option<ParsedCheckResult> {
    // The JSON reporter emits one JSON object identified by its leading key. With
    // the dual `--reporter=default --reporter=json` the object trails the human
    // output, and combined capture may append stderr after it — so locate the
    // object by its key and parse the FIRST JSON value from there, letting serde
    // stop at the value's end and ignore any trailing text.
    let idx = clean.find("{\"numTotalTestSuites\"")?;
    let value: serde_json::Value = serde_json::Deserializer::from_str(&clean[idx..])
        .into_iter::<serde_json::Value>()
        .next()?
        .ok()?;

    let count = |key: &str| value.get(key).and_then(|v| v.as_u64()).unwrap_or(0);
    let passed = count("numPassedTests") as usize;
    let failed = count("numFailedTests") as usize;

    let empty = Vec::new();
    let files = value
        .get("testResults")
        .and_then(|v| v.as_array())
        .unwrap_or(&empty);

    // Vitest reports each file by absolute path, which on a check run is rooted
    // in an ephemeral build slot. Strip the deepest directory every reported file
    // shares so a suite name is legible and identical across trees.
    let root = common_dir_prefix(files.iter().filter_map(|f| f.get("name")?.as_str()));

    let mut failures = Vec::new();
    let mut tests = Vec::new();
    let mut identities = PrintedIdentities::default();
    let mut suite_failures = 0usize;
    let mut unfinished = false;
    for file in files {
        let mut assertion_failed = false;
        for a in file
            .get("assertionResults")
            .and_then(|v| v.as_array())
            .unwrap_or(&empty)
        {
            let status = a
                .get("status")
                .and_then(|v| v.as_str())
                .unwrap_or("unknown");
            let name = a
                .get("fullName")
                .and_then(|v| v.as_str())
                .filter(|s| !s.is_empty())
                .or_else(|| a.get("title").and_then(|v| v.as_str()))
                .unwrap_or("<unknown test>")
                .to_string();
            let message = a
                .get("failureMessages")
                .and_then(|v| v.as_array())
                .and_then(|arr| arr.first())
                .and_then(|m| m.as_str())
                .map(|m| cap_chars(first_line(m), MESSAGE_CHARS));
            let canonical_status = match status {
                "passed" => "passed",
                "failed" => "failed",
                "todo" | "skipped" => "skipped",
                // Vitest's `pending` is a test still `run` or `queued`, or one
                // that never got a result: it never finished, because its worker
                // died or the run stopped around it. A declared skip is
                // `skipped`. Same rule as `VITEST_STATUS` in
                // scripts/lib/structured-test-result.ts.
                "pending" => {
                    unfinished = true;
                    continue;
                }
                _ => continue,
            };
            let name = identities.claim(name);
            tests.push(CheckTestResult {
                id: name.clone(),
                status: canonical_status.to_string(),
                duration_ms: a.get("duration").and_then(|v| v.as_u64()),
                attempts: 1,
                retried: false,
                flaky: false,
                failure_message: message.clone(),
                skip_reason: None,
                skip_declaration: None,
                skip_declaration_source: None,
                started_offset_ms: None,
            });
            if status == "failed" {
                assertion_failed = true;
                failures.push(CheckFailure { name, message });
            }
        }

        // A file that failed while no assertion in it did never got as far as
        // running a test: collection threw. Vitest tallies that only in
        // `numFailedTestSuites` and puts the reason in the file's own `message`,
        // so reading `numFailedTests` alone yields a red check with zero named
        // failures. Record the file as the failure site it is.
        if !assertion_failed && file.get("status").and_then(|v| v.as_str()) == Some("failed") {
            suite_failures += 1;
            let name = file
                .get("name")
                .and_then(|v| v.as_str())
                .map(|n| strip_root(n, &root))
                .unwrap_or_else(|| "<unknown suite>".to_string());
            let message = file
                .get("message")
                .and_then(|v| v.as_str())
                .map(|m| strip_root(m, &root))
                .filter(|m| !m.trim().is_empty())
                .map(|m| cap_chars(first_line(&m), MESSAGE_CHARS));
            failures.push(CheckFailure { name, message });
        }
    }

    // Counted from the rows: vitest's `numPendingTests` folds tests that never
    // finished in with declared skips.
    let skipped = tests.iter().filter(|test| test.status == "skipped").count();
    let ingestion = printed_ingestion(tests.len(), tests.len(), passed + failed + skipped);
    Some(ParsedCheckResult {
        schema_version: 1,
        complete: !unfinished && tests.len() == passed + failed + skipped,
        selection: "unknown".to_string(),
        tests,
        undeclared_skips: 0,
        parser: "vitest".to_string(),
        passed,
        failed,
        skipped,
        suite_failures,
        deferred: 0,
        report: None,
        phases: None,
        failures,
        unverified: None,
        lint_findings: None,
        compile_diagnostics: Vec::new(),
        plan_audit: None,
        accounting: None,
        ingestion: Some(ingestion),
    })
}

// ---------------------------------------------------------------------------
// vitest (printed report, when no JSON reporter ran)
// ---------------------------------------------------------------------------

static VITEST_ROW: LazyLock<Regex> = LazyLock::new(|| {
    // ` ✓ src/a.test.ts > suite > name 3ms`. Only a TEST row carries ` > `: the
    // default reporter's per-file line (` ✓ src/a.test.ts (11 tests) 5ms`) does
    // not, so it is never counted as a test.
    Regex::new(r"^\s*([✓×↓])\s+(.+? > .+?)(?:\s+(\d+(?:\.\d+)?)ms)?$").unwrap()
});

static VITEST_TESTS_SUMMARY: LazyLock<Regex> =
    LazyLock::new(|| Regex::new(r"^\s*Tests\s+(.+?)\s*\((\d+)\)$").unwrap());

static VITEST_TALLY: LazyLock<Regex> =
    LazyLock::new(|| Regex::new(r"^\s*(\d+)\s+(passed|failed|skipped|todo)\s*$").unwrap());

/// Vitest's printed report: the `Tests  1 failed | 10 passed (11)` summary each
/// vitest process closes with (summed, so a sharded run reads as one), and the
/// verbose reporter's per-test `✓`/`×`/`↓` rows. Complete only when those rows
/// account for every test the summaries count; the default reporter prints no
/// passing rows, so it yields counts and an incomplete enumeration.
fn parse_vitest_summary(clean: &str) -> Option<ParsedCheckResult> {
    let (mut total, mut passed, mut failed, mut skipped) = (0usize, 0usize, 0usize, 0usize);
    let mut summaries = 0usize;
    let mut tests: Vec<CheckTestResult> = Vec::new();
    let mut identities = PrintedIdentities::default();
    let mut failures: Vec<CheckFailure> = Vec::new();
    let mut awaiting_message = false;
    for line in clean.lines() {
        let line = line.trim_end();
        if let Some(cap) = VITEST_TESTS_SUMMARY.captures(line) {
            summaries += 1;
            total += cap[2].parse::<usize>().unwrap_or(0);
            for part in cap[1].split('|') {
                let Some(tally) = VITEST_TALLY.captures(part) else {
                    continue;
                };
                let n = tally[1].parse::<usize>().unwrap_or(0);
                match &tally[2] {
                    "passed" => passed += n,
                    "failed" => failed += n,
                    _ => skipped += n,
                }
            }
            awaiting_message = false;
            continue;
        }
        if let Some(cap) = VITEST_ROW.captures(line) {
            let status = match &cap[1] {
                "✓" => "passed",
                "×" => "failed",
                _ => "skipped",
            };
            let id = identities.claim(cap[2].to_string());
            if status == "failed" {
                failures.push(CheckFailure {
                    name: id.clone(),
                    message: None,
                });
            }
            awaiting_message = status == "failed";
            tests.push(test_row(id, status, millis(cap.get(3), false)));
            continue;
        }
        // The verbose reporter prints a failed row's assertion on the next line
        // as `   → expected 1 to be 2`.
        if awaiting_message {
            awaiting_message = false;
            if let Some(message) = line.trim_start().strip_prefix("→ ") {
                let message = cap_chars(message.trim(), MESSAGE_CHARS);
                if let Some(test) = tests.last_mut() {
                    test.failure_message = Some(message.clone());
                }
                if let Some(failure) = failures.last_mut() {
                    failure.message = Some(message);
                }
            }
        }
    }
    if summaries == 0 {
        return None;
    }
    let complete = rows_account_for(&tests, total, passed, failed, skipped);
    let (tests, ingestion) = printed_enumeration(tests, complete, total);
    Some(ParsedCheckResult {
        schema_version: 1,
        complete,
        selection: if total == 0 { "empty" } else { "unknown" }.to_string(),
        tests,
        undeclared_skips: 0,
        parser: "vitest".to_string(),
        passed,
        failed,
        skipped,
        suite_failures: 0,
        deferred: 0,
        report: None,
        phases: None,
        failures,
        unverified: None,
        lint_findings: None,
        compile_diagnostics: Vec::new(),
        plan_audit: None,
        accounting: None,
        ingestion: Some(ingestion),
    })
}

// ---------------------------------------------------------------------------
// bun test
// ---------------------------------------------------------------------------

static BUN_RAN: LazyLock<Regex> =
    LazyLock::new(|| Regex::new(r"^Ran (\d+) tests? across (\d+) files?\.").unwrap());

static BUN_TALLY: LazyLock<Regex> =
    LazyLock::new(|| Regex::new(r"^\s*(\d+) (pass|fail|skip|todo|errors?)$").unwrap());

static BUN_ROW: LazyLock<Regex> = LazyLock::new(|| {
    // `(pass) suite > name [0.48ms]` when piped; the glyph form when bun was
    // told to color its output.
    Regex::new(
        r"^\s*(?:\((pass|fail|skip|todo)\)|([✓✗»✎]))\s+(.+?)(?:\s+\[(\d+(?:\.\d+)?)(ms|s)\])?$",
    )
    .unwrap()
});

static BUN_FILE: LazyLock<Regex> =
    LazyLock::new(|| Regex::new(r"^(\S.*\.[cm]?[jt]sx?):$").unwrap());

static BUN_RECAP: LazyLock<Regex> =
    LazyLock::new(|| Regex::new(r"^\d+ tests? (?:skipped|failed|todo):$").unwrap());

/// `bun test`'s report. Bun prints a `path/to/file.test.ts:` header before each
/// file's rows, one `(pass)`/`(fail)`/`(skip)`/`(todo)` row per test, then a
/// recap that repeats the skipped and failed rows without their file, then the
/// tallies (` 799 pass`, ` 24 skip`, ` 0 fail`, ` 10 errors`) and
/// `Ran 823 tests across 58 files.`, the line that identifies bun output.
///
/// Row ids are `<file> > <test>`, so the recap is skipped rather than deduped:
/// its rows have no file. The run is complete when its rows account for every
/// test the tallies count. `errors` are failures bun could not attribute to a
/// test (an error thrown between tests), so they count as suite failures.
fn parse_bun_test(clean: &str) -> Option<ParsedCheckResult> {
    #[derive(Default)]
    struct Tally {
        pass: usize,
        fail: usize,
        skip: usize,
        errors: usize,
    }
    let mut totals = Tally::default();
    let mut pending = Tally::default();
    let mut ran = 0usize;
    let mut summaries = 0usize;
    let mut file: Option<String> = None;
    let mut in_recap = false;
    let mut last_error: Option<String> = None;
    let mut tests: Vec<CheckTestResult> = Vec::new();
    let mut identities = PrintedIdentities::default();
    let mut failures: Vec<CheckFailure> = Vec::new();
    for line in clean.lines() {
        let line = line.trim_end();
        if let Some(cap) = BUN_RAN.captures(line) {
            ran += cap[1].parse::<usize>().unwrap_or(0);
            summaries += 1;
            totals.pass += pending.pass;
            totals.fail += pending.fail;
            totals.skip += pending.skip;
            totals.errors += pending.errors;
            pending = Tally::default();
            in_recap = false;
            file = None;
            continue;
        }
        if let Some(cap) = BUN_TALLY.captures(line) {
            let n = cap[1].parse::<usize>().unwrap_or(0);
            match &cap[2] {
                "pass" => pending.pass += n,
                "fail" => pending.fail += n,
                "skip" | "todo" => pending.skip += n,
                _ => pending.errors += n,
            }
            continue;
        }
        if line.trim().is_empty() || line.ends_with("expect() calls") || line.ends_with("snapshots")
        {
            continue;
        }
        // Tallies are only the lines directly above `Ran …`.
        pending = Tally::default();
        if BUN_RECAP.is_match(line) {
            in_recap = true;
            continue;
        }
        if in_recap {
            continue;
        }
        if let Some(cap) = BUN_ROW.captures(line) {
            let status = match cap.get(1).or(cap.get(2)).map(|m| m.as_str()) {
                Some("pass" | "✓") => "passed",
                Some("fail" | "✗") => "failed",
                _ => "skipped",
            };
            let id = identities.claim(match &file {
                Some(file) => format!("{file} > {}", &cap[3]),
                None => cap[3].to_string(),
            });
            let duration = millis(
                cap.get(4),
                cap.get(5).is_some_and(|unit| unit.as_str() == "s"),
            );
            let mut row = test_row(id.clone(), status, duration);
            if status == "failed" {
                // Bun prints a failing test's error ABOVE its row.
                let message = last_error.take();
                row.failure_message = message.clone();
                failures.push(CheckFailure { name: id, message });
            }
            last_error = None;
            tests.push(row);
            continue;
        }
        if let Some(cap) = BUN_FILE.captures(line) {
            file = Some(cap[1].to_string());
            last_error = None;
            continue;
        }
        if last_error.is_none() {
            if let Some(error) = line.trim_start().strip_prefix("error:") {
                last_error = Some(cap_chars(error.trim(), MESSAGE_CHARS));
            }
        }
    }
    if summaries == 0 {
        return None;
    }
    let complete = rows_account_for(&tests, ran, totals.pass, totals.fail, totals.skip);
    let (tests, ingestion) = printed_enumeration(tests, complete, ran);
    Some(ParsedCheckResult {
        schema_version: 1,
        complete,
        selection: if ran == 0 { "empty" } else { "unknown" }.to_string(),
        tests,
        undeclared_skips: 0,
        parser: BUN_TEST_PARSER.to_string(),
        passed: totals.pass,
        failed: totals.fail,
        skipped: totals.skip,
        suite_failures: totals.errors,
        deferred: 0,
        report: None,
        phases: None,
        failures,
        unverified: None,
        lint_findings: None,
        compile_diagnostics: Vec::new(),
        plan_audit: None,
        accounting: None,
        ingestion: Some(ingestion),
    })
}

/// Distinct identities for the rows of a printed report. A printed report
/// names a test by its title, and titles repeat: a `test.each` whose title has
/// no placeholder, or one test path in two libtest binaries. Each repeat is a
/// test that ran, so the n-th row under a title already taken is kept as
/// `<title> (#n)` instead of being folded onto the first by the store's
/// one-row-per-identity key. A lone title keeps its id when a namesake is
/// added after it.
#[derive(Default)]
struct PrintedIdentities {
    taken: std::collections::HashSet<String>,
    repeats: std::collections::HashMap<String, usize>,
}

impl PrintedIdentities {
    fn claim(&mut self, title: String) -> String {
        if self.taken.insert(title.clone()) {
            return title;
        }
        let occurrence = self.repeats.entry(title.clone()).or_insert(1);
        loop {
            *occurrence += 1;
            let id = format!("{title} (#{occurrence})");
            if self.taken.insert(id.clone()) {
                return id;
            }
        }
    }
}

/// What this core keeps from a printed report's rows: all of them when they
/// account for the runner's tally (`enumerates`), none otherwise, since a
/// partial set is whatever survived the capture rather than an enumeration.
/// The [`Ingestion`] says so, so the tallied tests without a row are never
/// read as rows the store lost.
fn printed_enumeration(
    rows: Vec<CheckTestResult>,
    enumerates: bool,
    tallied: usize,
) -> (Vec<CheckTestResult>, Ingestion) {
    let read = rows.len();
    let kept = if enumerates { rows } else { Vec::new() };
    let ingestion = printed_ingestion(read, kept.len(), tallied);
    (kept, ingestion)
}

fn printed_ingestion(read: usize, kept: usize, tallied: usize) -> Ingestion {
    Ingestion {
        received: read,
        kept,
        unenumerated: tallied.saturating_sub(kept),
        ..Ingestion::default()
    }
}

/// Whether per-test rows read from printed output account for exactly the tests
/// the runner's own summary counts, status by status. Only then are the rows an
/// enumeration of the selection rather than whatever survived the capture.
fn rows_account_for(
    tests: &[CheckTestResult],
    total: usize,
    passed: usize,
    failed: usize,
    skipped: usize,
) -> bool {
    let count = |status: &str| tests.iter().filter(|test| test.status == status).count();
    total == passed + failed + skipped
        && tests.len() == total
        && count("passed") == passed
        && count("failed") == failed
        && count("skipped") == skipped
}

/// A printed duration in milliseconds (`seconds` when the unit was `s`).
fn millis(value: Option<regex::Match<'_>>, seconds: bool) -> Option<u64> {
    let value: f64 = value?.as_str().parse().ok()?;
    Some((if seconds { value * 1000.0 } else { value }).round() as u64)
}

fn test_row(id: String, status: &str, duration_ms: Option<u64>) -> CheckTestResult {
    CheckTestResult {
        id,
        status: status.to_string(),
        duration_ms,
        attempts: 1,
        retried: false,
        flaky: false,
        failure_message: None,
        skip_reason: None,
        skip_declaration: None,
        skip_declaration_source: None,
        started_offset_ms: None,
    }
}

/// The deepest directory shared by every path in `paths`, without a trailing
/// slash, or `""` when they share none. Each path's own file name is excluded, so
/// a single path yields its parent directory and reduces to a bare basename.
fn common_dir_prefix<'a>(paths: impl Iterator<Item = &'a str>) -> String {
    let mut common: Option<Vec<&str>> = None;
    for path in paths {
        let mut segments: Vec<&str> = path.split('/').collect();
        segments.pop();
        common = Some(match common {
            None => segments,
            Some(previous) => previous
                .into_iter()
                .zip(segments)
                .take_while(|(a, b)| a == b)
                .map(|(a, _)| a)
                .collect(),
        });
    }
    common
        .map(|segments| segments.join("/"))
        .unwrap_or_default()
}

/// Rewrite every occurrence of `root/` in `s` away, so both a suite's path and
/// the paths quoted inside its error message read relative to the run root.
fn strip_root(s: &str, root: &str) -> String {
    if root.is_empty() {
        return s.to_string();
    }
    s.replace(&format!("{root}/"), "")
}

// ---------------------------------------------------------------------------
// rust: cargo-nextest (primary) with a cargo test fallback
// ---------------------------------------------------------------------------

fn parse_rust(clean: &str) -> Option<ParsedCheckResult> {
    // nextest is the configured runner; cargo test is the wrapper's degraded
    // fallback when nextest is not installed. Recognize whichever produced the
    // output so both machines get structured results.
    parse_nextest(clean).or_else(|| parse_cargo_test(clean))
}

static NEXTEST_FAIL: LazyLock<Regex> = LazyLock::new(|| {
    // `FAIL [   0.088s] ( 3/4) <crate> <test::path>` — the optional `(i/N)`
    // progress counter appears during the run, its index padded to the width
    // of N. Signal/timeout statuses are failures too; SLOW/PASS lines are
    // deliberately excluded.
    Regex::new(
        r"(?m)^\s*(?:FAIL|TIMEOUT|ABORT|SIGSEGV)\s+\[[^\]]*\]\s+(?:\(\s*\d+/\d+\)\s+)?(\S+)\s+(\S+)\s*$",
    )
    .unwrap()
});

static NEXTEST_SLOW: LazyLock<Regex> = LazyLock::new(|| {
    // `SLOW [>  60.000s] <crate> <test::path>` — nextest's marker for a test
    // still running past its slow-timeout threshold. When a suite is KILLED at
    // its budget these name the tests that were mid-flight at the kill.
    Regex::new(r"(?m)^\s*SLOW\s+\[[^\]]*\]\s+(?:\(\s*\d+/\d+\)\s+)?(\S+)\s+(\S+)\s*$").unwrap()
});

/// Extract the nextest tests still running when a suite was killed — its
/// `SLOW […]` lines — from a check's captured output. Deduped, first-seen order.
/// Empty for any other runner or output with no SLOW lines. Enrichment only:
/// surfaced beside a `timed_out` verdict so the first agent question ("what was
/// it doing when it died?") is answerable without re-running the suite.
pub(crate) fn extract_running_tests(output: &str) -> Vec<String> {
    let mut out = Vec::new();
    let mut seen = std::collections::HashSet::new();
    for cap in NEXTEST_SLOW.captures_iter(output) {
        let name = format!("{} {}", &cap[1], &cap[2]);
        if seen.insert(name.clone()) {
            out.push(name);
        }
    }
    out
}

static COUNT_PASSED: LazyLock<Regex> = LazyLock::new(|| Regex::new(r"(\d+)\s+passed").unwrap());
static COUNT_FAILED: LazyLock<Regex> = LazyLock::new(|| Regex::new(r"(\d+)\s+failed").unwrap());
static COUNT_SKIPPED: LazyLock<Regex> = LazyLock::new(|| Regex::new(r"(\d+)\s+skipped").unwrap());

/// Independent human-reporter counts, before declared self-skips reclassify passes.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct NextestSummaryCounts {
    pub run: usize,
    pub passed: usize,
    pub failed: usize,
    pub skipped: usize,
    pub timed_out: usize,
}

static NEXTEST_SUMMARY_ROW: LazyLock<Regex> =
    LazyLock::new(|| Regex::new(r"^Summary\s+\[[^\]]*\]\s+(\d+)\s+tests?\s+run:\s*(.*)$").unwrap());
static NEXTEST_SUMMARY_QUALIFIER: LazyLock<Regex> =
    LazyLock::new(|| Regex::new(r"\([^)]*\)").unwrap());

/// The runner's own tally for the pass an artifact describes.
///
/// The producer leads its report with its pass's Summary line, so that line is
/// the claim; the lane's output must witness it verbatim as the last Summary it
/// printed. A lane that widens runs its related pass first, so an earlier,
/// different Summary is a superseded pass and not a rival witness, while a
/// report naming an earlier pass, a line the runner never printed, or two lines
/// at once is not witnessed. A report that names no Summary (an older producer)
/// needs the output's one unambiguous Summary.
///
/// The one later Summary allowed is the runner's in-place rerun's, which the
/// producer names as `rerun_summary`: the output must then end with the pass's
/// Summary followed by that one, and its counts come back beside the pass's.
fn witnessed_pass_summary(
    report: &str,
    output: &str,
    rerun_summary: Option<&str>,
) -> Option<(NextestSummaryCounts, Option<NextestSummaryCounts>)> {
    let summary_rows = |text: &str| -> Vec<String> {
        strip_ansi(text)
            .lines()
            .map(str::trim)
            .filter(|line| NEXTEST_SUMMARY_ROW.is_match(line))
            .map(str::to_string)
            .collect()
    };
    let rerun = rerun_summary.map(|line| strip_ansi(line).trim().to_string());
    let mut claimed = summary_rows(report);
    // The rerun's line is the report's last occurrence of it. Only that one is
    // set aside: a rerun that failed the same test in the same time prints a
    // Summary byte-identical to the pass's, which still claims the pass.
    if let Some(at) = rerun
        .as_ref()
        .and_then(|rerun| claimed.iter().rposition(|line| line == rerun))
    {
        claimed.remove(at);
    }
    claimed.sort_unstable();
    claimed.dedup();
    let claim = match claimed.as_slice() {
        [] if rerun.is_none() => {
            return nextest_summary_counts(output).map(|counts| (counts, None))
        }
        [line] => line.clone(),
        _ => return None,
    };
    let tail: Vec<&String> = std::iter::once(&claim).chain(rerun.as_ref()).collect();
    let printed = summary_rows(output);
    let witnessed = printed.len() >= tail.len()
        && printed[printed.len() - tail.len()..]
            .iter()
            .zip(&tail)
            .all(|(printed, claimed)| printed == *claimed);
    if !witnessed {
        return None;
    }
    let rerun = match &rerun {
        Some(line) => Some(nextest_summary_counts(line)?),
        None => None,
    };
    Some((nextest_summary_counts(&claim)?, rerun))
}

/// One unambiguous Summary witness. The retained report may repeat the same
/// line in the tail; different summaries belong to different passes and cannot
/// silently stand in for the whole lane.
pub fn nextest_summary_counts(output: &str) -> Option<NextestSummaryCounts> {
    let clean = strip_ansi(output);
    let summaries: std::collections::HashSet<_> = clean
        .lines()
        .map(str::trim)
        .filter(|line| NEXTEST_SUMMARY_ROW.is_match(line))
        .collect();
    if summaries.len() != 1 {
        return None;
    }
    let captures = NEXTEST_SUMMARY_ROW.captures(summaries.into_iter().next()?)?;
    let mut counts = NextestSummaryCounts {
        run: captures[1].parse().ok()?,
        passed: 0,
        failed: 0,
        skipped: 0,
        timed_out: 0,
    };
    let tallies = NEXTEST_SUMMARY_QUALIFIER.replace_all(&captures[2], "");
    let mut labels = std::collections::HashSet::new();
    for part in tallies.split(',') {
        let (count, label) = part.trim().split_once(' ')?;
        let count: usize = count.parse().ok()?;
        let label = label.trim();
        if !labels.insert(label) {
            return None;
        }
        match label {
            "passed" => counts.passed = count,
            "failed" | "exec failed" | "aborted" => {
                counts.failed = counts.failed.checked_add(count)?;
            }
            "timed out" => counts.timed_out = count,
            "skipped" => counts.skipped = count,
            _ => return None,
        }
    }
    (counts.run
        == counts
            .passed
            .checked_add(counts.failed)?
            .checked_add(counts.timed_out)?)
    .then_some(counts)
}

fn parse_nextest(clean: &str) -> Option<ParsedCheckResult> {
    // `Summary [   0.093s] 4 tests run: 2 passed, 2 failed, 1 skipped` is the
    // authoritative tally and the marker that this IS nextest output. No Summary
    // line ⇒ not nextest; let the cargo-test fallback try.
    let summary = clean.lines().find(|l| {
        let t = l.trim_start();
        t.starts_with("Summary [") && t.contains("tests run:")
    })?;
    let grab = |re: &Regex| -> usize {
        re.captures(summary)
            .and_then(|c| c.get(1))
            .and_then(|m| m.as_str().parse().ok())
            .unwrap_or(0)
    };

    // FAIL lines repeat (once during the run, once in the final summary list), so
    // dedupe by identifier while preserving first-seen order.
    let mut failures = Vec::new();
    let mut seen = std::collections::HashSet::new();
    for cap in NEXTEST_FAIL.captures_iter(clean) {
        let name = format!("{} {}", &cap[1], &cap[2]);
        if seen.insert(name.clone()) {
            failures.push(CheckFailure {
                name,
                message: None,
            });
        }
    }

    let (passed, failed, skipped) = (
        grab(&COUNT_PASSED),
        grab(&COUNT_FAILED),
        grab(&COUNT_SKIPPED),
    );
    let rows = nextest_status_rows(clean);
    // The rows enumerate the run only when nextest's own Summary witnesses the
    // same tally. Its default status level prints no SKIP line, so a run that
    // skipped anything has no row for those tests and enumerates nothing.
    let witnessed = nextest_summary_counts(clean).is_some_and(|summary| {
        summary.timed_out == 0
            && (summary.passed, summary.failed, summary.skipped) == (passed, failed, skipped)
    });
    let complete =
        witnessed && rows_account_for(&rows, passed + failed + skipped, passed, failed, skipped);
    let (tests, ingestion) = printed_enumeration(rows, complete, passed + failed + skipped);
    Some(ParsedCheckResult {
        schema_version: 1,
        complete,
        selection: "unknown".to_string(),
        tests,
        undeclared_skips: 0,
        parser: "nextest".to_string(),
        passed,
        failed,
        skipped,
        suite_failures: 0,
        phases: None,
        deferred: 0,
        report: None,
        failures,
        unverified: None,
        lint_findings: None,
        compile_diagnostics: Vec::new(),
        plan_audit: None,
        accounting: None,
        ingestion: Some(ingestion),
    })
}

/// One attempt's terminal status line in nextest's human report:
/// `PASS [   0.004s] ( 1/4) crate test::path`, `TRY 2 FAIL [ ... ] ...`.
/// START, SLOW and RETRY lines are not terminal and do not match.
static NEXTEST_TERMINAL: LazyLock<Regex> = LazyLock::new(|| {
    Regex::new(
        r"^\s*(?:TRY (\d+) )?(PASS|LEAK-FAIL|LEAK|FAIL|TIMEOUT|ABORT|SIG[A-Z]+|SKIP)\s+\[[^\]]*\]\s+(?:\(\s*\d+/\s*\d+\)\s+)?(\S+)\s+(\S+)\s*$",
    )
    .unwrap()
});

/// The per-test rows of nextest's human report, read from the run itself:
/// the lines before its first `Summary`, after which nextest repeats the
/// failures it already reported. A test named on more than one line was
/// retried; its last attempt is its outcome, and an earlier failure makes a
/// final pass flaky.
fn nextest_status_rows(clean: &str) -> Vec<CheckTestResult> {
    let mut rows: Vec<CheckTestResult> = Vec::new();
    let mut index = std::collections::HashMap::<String, usize>::new();
    for line in clean.lines() {
        if line.trim_start().starts_with("Summary [") {
            break;
        }
        let Some(cap) = NEXTEST_TERMINAL.captures(line) else {
            continue;
        };
        let status = match &cap[2] {
            "PASS" | "LEAK" => "passed",
            "SKIP" => "skipped",
            _ => "failed",
        };
        let id = format!("{} {}", &cap[3], &cap[4]);
        let attempt = cap.get(1).and_then(|n| n.as_str().parse::<u32>().ok());
        match index.get(&id).copied() {
            Some(at) => {
                let row = &mut rows[at];
                let failed_before = row.flaky || row.status == "failed";
                row.attempts = attempt.unwrap_or(row.attempts + 1).max(row.attempts + 1);
                row.retried = true;
                row.flaky = status == "passed" && failed_before;
                row.status = status.to_string();
            }
            None => {
                index.insert(id.clone(), rows.len());
                let mut row = test_row(id, status, None);
                row.attempts = attempt.unwrap_or(1);
                rows.push(row);
            }
        }
    }
    rows
}

static CARGO_RESULT: LazyLock<Regex> = LazyLock::new(|| {
    Regex::new(r"(?m)^\s*test result:\s*\w+\.\s*(\d+) passed;\s*(\d+) failed;\s*(\d+) ignored")
        .unwrap()
});
static CARGO_FAILED_LINE: LazyLock<Regex> =
    LazyLock::new(|| Regex::new(r"(?m)^test (\S+) \.\.\. FAILED\s*$").unwrap());

/// One libtest status row: `test path ... ok`, `test path ... FAILED`, or
/// `test path ... ignored[, reason]`. A doctest's path carries spaces
/// (`src/lib.rs - item (line 42)`).
static CARGO_TEST_ROW: LazyLock<Regex> =
    LazyLock::new(|| Regex::new(r"^test (.+?) \.\.\. (ok|FAILED|ignored)(?:,.*)?$").unwrap());

fn parse_cargo_test(clean: &str) -> Option<ParsedCheckResult> {
    // Sum the per-binary `test result:` lines; their absence means this is not
    // libtest output at all, so there is nothing to enrich.
    let mut passed = 0;
    let mut failed = 0;
    let mut ignored = 0;
    let mut any = false;
    for cap in CARGO_RESULT.captures_iter(clean) {
        any = true;
        passed += cap[1].parse::<usize>().unwrap_or(0);
        failed += cap[2].parse::<usize>().unwrap_or(0);
        ignored += cap[3].parse::<usize>().unwrap_or(0);
    }
    if !any {
        return None;
    }

    let mut failures = Vec::new();
    let mut seen = std::collections::HashSet::new();
    for cap in CARGO_FAILED_LINE.captures_iter(clean) {
        let name = cap[1].to_string();
        if seen.insert(name.clone()) {
            failures.push(CheckFailure {
                name,
                message: None,
            });
        }
    }

    // Libtest repeats the authoritative failing names in a `failures:` summary
    // immediately before each binary's `test result:` line. Collect those too:
    // inline `... FAILED` status lines can be absent or interleaved in captured
    // output, while `--no-fail-fast` emits one stable summary per binary.
    // Candidates are committed only when the block reaches `test result:` so the
    // earlier `failures:` detail section and its indented panic output are ignored.
    let mut in_failure_summary = false;
    let mut summary_names: Vec<String> = Vec::new();
    for line in clean.lines() {
        if line.trim() == "failures:" {
            in_failure_summary = true;
            summary_names.clear();
            continue;
        }
        if !in_failure_summary {
            continue;
        }
        if line.trim_start().starts_with("test result:") {
            for name in summary_names.drain(..) {
                if seen.insert(name.clone()) {
                    failures.push(CheckFailure {
                        name,
                        message: None,
                    });
                }
            }
            in_failure_summary = false;
            continue;
        }
        if line.trim().is_empty() {
            continue;
        }
        if let Some(name) = line.strip_prefix("    ").map(str::trim) {
            if !name.is_empty() {
                summary_names.push(name.to_string());
                continue;
            }
        }
        in_failure_summary = false;
        summary_names.clear();
    }

    // Libtest prints a binary's test paths without the binary, so one path in
    // two binaries is two rows under one title. Binaries run one after another
    // in a fixed order, so the occurrence a repeat is numbered by is stable.
    let mut identities = PrintedIdentities::default();
    let rows: Vec<CheckTestResult> = clean
        .lines()
        .filter_map(|line| CARGO_TEST_ROW.captures(line.trim_end()))
        .map(|cap| {
            let status = match &cap[2] {
                "ok" => "passed",
                "FAILED" => "failed",
                _ => "skipped",
            };
            test_row(identities.claim(cap[1].to_string()), status, None)
        })
        .collect();
    let tallied = passed + failed + ignored;
    let complete = rows_account_for(&rows, tallied, passed, failed, ignored);
    let (tests, ingestion) = printed_enumeration(rows, complete, tallied);
    Some(ParsedCheckResult {
        schema_version: 1,
        complete,
        selection: "unknown".to_string(),
        tests,
        undeclared_skips: 0,
        parser: CARGO_TEST_PARSER.to_string(),
        passed,
        failed,
        skipped: ignored,
        suite_failures: 0,
        phases: None,
        deferred: 0,
        report: None,
        failures,
        unverified: None,
        lint_findings: None,
        compile_diagnostics: Vec::new(),
        plan_audit: None,
        accounting: None,
        ingestion: Some(ingestion),
    })
}

// ---------------------------------------------------------------------------
// Shared rendering helpers (pure) used by both surfaces.
// ---------------------------------------------------------------------------

/// The failure names a line shows, and how many it leaves out: every plan-audit
/// identity, then tests up to [`MAX_FAILURE_NAMES`]. Audit rows follow the tests in
/// `failures`, and a line is the only place a branch's finding is named, so a lane
/// with five red tests must not lose it to the cap.
pub(crate) fn shown_failure_names<S: AsRef<str>>(names: &[S]) -> (Vec<&str>, usize) {
    let (audit, tests): (Vec<&str>, Vec<&str>) = names
        .iter()
        .map(AsRef::as_ref)
        .partition(|name| name.starts_with(PLAN_AUDIT_FAILURE_PREFIX));
    let shown = audit
        .iter()
        .chain(tests.iter().take(MAX_FAILURE_NAMES))
        .copied()
        .collect();
    (shown, tests.len().saturating_sub(MAX_FAILURE_NAMES))
}

/// [`shown_failure_names`] on one line, with what it left out counted.
pub(crate) fn join_failure_names<S: AsRef<str>>(names: &[S]) -> String {
    match shown_failure_names(names) {
        (shown, 0) => shown.join(", "),
        (shown, more) => format!("{}, +{more} more", shown.join(", ")),
    }
}

/// Render the one-line "what failed" fragment for a failing check:
/// `3 failed: a, b, c +N more`. `None` when the parse carries no failing names
/// (a degraded parse), so callers fall back to the exit code alone.
pub(crate) fn format_failure_names(parsed: &ParsedCheckResult) -> Option<String> {
    if parsed.failures.is_empty() {
        return None;
    }
    let names: Vec<&str> = parsed.failures.iter().map(|f| f.name.as_str()).collect();
    let names = join_failure_names(&names);
    let audit = parsed
        .failures
        .iter()
        .filter(|failure| failure.name.starts_with(PLAN_AUDIT_FAILURE_PREFIX))
        .count();
    let tests = parsed.failed.max(parsed.failures.len() - audit);
    let count = match (tests, audit) {
        (tests, 0) => format!("{tests} failed"),
        (0, audit) => format!("plan audit: {audit} gating"),
        (tests, audit) => format!("{tests} failed, plan audit: {audit} gating"),
    };
    Some(format!("{count}: {names}"))
}

/// Build the bounded failure-detail excerpt for a failing check. When the parse
/// carries per-failure messages (vitest / tsc), compose `name: message` lines
/// from them; otherwise fall back to the raw output tail (nextest, or a degraded
/// parse). Always bounded to [`FAILURE_EXCERPT_CHARS`].
pub(crate) fn format_failure_excerpt(parsed: Option<&ParsedCheckResult>, raw_tail: &str) -> String {
    if let Some(p) = parsed {
        // A check's own report already orders its verdicts ahead of their sites;
        // re-deriving one from failure messages would lose its headers and its
        // pre-existing count, and would list sites in whatever order they came.
        if let Some(report) = p.report.as_deref().filter(|r| !r.trim().is_empty()) {
            return report_excerpt(report, raw_tail, FAILURE_EXCERPT_CHARS);
        }
        let composed: Vec<String> = p
            .failures
            .iter()
            .filter_map(|f| f.message.as_ref().map(|m| format!("{}: {m}", f.name)))
            .collect();
        if !composed.is_empty() {
            return head_chars(&composed.join("\n"), FAILURE_EXCERPT_CHARS);
        }
    }
    anchored_tail(raw_tail, FAILURE_EXCERPT_CHARS)
}

/// A check's `report` as a renderer shows it: led by whatever the stored
/// excerpt carries ahead of it (a failure classification and its evidence) and
/// cut before the `Final output:` chatter that follows it. The report leads
/// with its verdicts, so its head is what survives `max`. Falls back to the
/// report alone when the stored excerpt does not carry it (a row written by
/// another path).
pub(crate) fn report_excerpt(report: &str, stored_tail: &str, max: usize) -> String {
    let report = report.trim_end();
    let lead = stored_tail
        .find(report)
        .map_or(report, |at| &stored_tail[..at + report.len()]);
    head_chars(lead.trim_end(), max)
}

// ---------------------------------------------------------------------------
// Test report rows, one line at a time
// ---------------------------------------------------------------------------

/// What a test runner said about the test it named on one line of its report.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum ReportedTest {
    Failed,
    /// Passed, skipped, retried, or still running.
    NotFailed,
}

static NAMED_GLYPH_ROW: LazyLock<Regex> = LazyLock::new(|| {
    // Vitest's verbose row and bun's colored row: a status glyph before an id
    // that carries ` > `. The glyph alone identifies nothing, since Cairn's own
    // check scripts open their verdict lines with `✓` and `✗`.
    Regex::new(r"^\s*([✓×✗↓»✎])\s+\S.*? > \S").unwrap()
});

/// Vitest's failure-block header (` FAIL  scripts  a.test.ts > suite > name`),
/// which `scripts/test-frontend.ts` repeats at the end of a sharded run.
static VITEST_FAIL_HEADER: LazyLock<Regex> =
    LazyLock::new(|| Regex::new(r"^\s*FAIL\s+\S.*? > \S").unwrap());

static BUN_PAREN_ROW: LazyLock<Regex> =
    LazyLock::new(|| Regex::new(r"^\s*\((pass|fail|skip|todo)\)\s+\S").unwrap());

/// Every nextest status line that names a test; [`NEXTEST_FAIL`] picks out the
/// failing ones.
static NEXTEST_ROW: LazyLock<Regex> = LazyLock::new(|| {
    Regex::new(
        r"^\s*(?:(?:TRY \d+ )?(?:PASS|FAIL|FLAKY|SLOW|LEAK|LEAK-FAIL|TIMEOUT|ABORT|SIGSEGV|SIGABRT|SIGBUS|SIGKILL|START|SKIP|CANCEL|SETUP)|RETRY \d+/\d+)\s+\[[^\]]*\]\s+(?:\(\s*\d+/\d+\)\s+)?\S+\s+\S",
    )
    .unwrap()
});

static LIBTEST_ROW: LazyLock<Regex> =
    LazyLock::new(|| Regex::new(r"^test \S+ .*?\.\.\. (ok|FAILED|ignored)\b").unwrap());

/// Whether `line` is a test runner reporting one test by name, and if so
/// whether that test failed. `None` for every other line.
///
/// A test's name is free text, so a report row is never evidence about the
/// process that printed it: a suite that pins an output classifier names its
/// cases after the very phrases the classifier matches. Only shapes that carry
/// a test's identity count (`file > suite > name`, bun's `(fail)`, nextest's
/// `FAIL [time] crate path`, libtest's `test path ... FAILED`).
pub(crate) fn reported_test(line: &str) -> Option<ReportedTest> {
    let clean = if line.contains('\x1b') {
        Cow::Owned(strip_ansi(line))
    } else {
        Cow::Borrowed(line)
    };
    let line = clean.trim_end();
    let report = |failed: bool| {
        Some(if failed {
            ReportedTest::Failed
        } else {
            ReportedTest::NotFailed
        })
    };
    if let Some(cap) = NAMED_GLYPH_ROW.captures(line) {
        return report(matches!(&cap[1], "×" | "✗"));
    }
    if VITEST_FAIL_HEADER.is_match(line) {
        return report(true);
    }
    if let Some(cap) = BUN_PAREN_ROW.captures(line) {
        return report(&cap[1] == "fail");
    }
    if NEXTEST_FAIL.is_match(line) {
        return report(true);
    }
    if NEXTEST_ROW.is_match(line) {
        return report(false);
    }
    if let Some(cap) = LIBTEST_ROW.captures(line) {
        return report(&cap[1] == "FAILED");
    }
    None
}

// ---------------------------------------------------------------------------
// Small string utilities.
// ---------------------------------------------------------------------------

static ANSI: LazyLock<Regex> = LazyLock::new(|| Regex::new(r"\x1b\[[0-9;]*[A-Za-z]").unwrap());

/// Strip ANSI SGR/cursor escape sequences so parsers see plain text regardless of
/// a runner's color output.
fn strip_ansi(s: &str) -> String {
    ANSI.replace_all(s, "").into_owned()
}

/// First non-empty line of `s`, trimmed.
fn first_line(s: &str) -> &str {
    s.lines()
        .map(str::trim)
        .find(|l| !l.is_empty())
        .unwrap_or("")
}

/// Keep the leading `max` chars (char-boundary safe).
fn head_chars(s: &str, max: usize) -> String {
    if s.chars().count() <= max {
        return s.to_string();
    }
    s.chars().take(max).collect()
}

/// Keep the trailing `max` chars (char-boundary safe).
pub(crate) fn tail_chars(s: &str, max: usize) -> String {
    let n = s.chars().count();
    if n <= max {
        return s.to_string();
    }
    s.chars().skip(n - max).collect()
}

/// Bound single-line command echoes before they compete with diagnostics for
/// the window. Preserve the suffix, which often carries the process exit code.
fn abbreviated_lines(s: &str) -> std::borrow::Cow<'_, str> {
    const LINE_CHARS: usize = 200;
    if !s.lines().any(|line| line.chars().count() > LINE_CHARS) {
        return std::borrow::Cow::Borrowed(s);
    }
    let mut result = String::new();
    for line in s.split_inclusive('\n') {
        let content = line.strip_suffix('\n').unwrap_or(line);
        if content.chars().count() > LINE_CHARS {
            result.push_str(&head_chars(content, LINE_CHARS / 2));
            result.push('…');
            result.push_str(&tail_chars(content, LINE_CHARS - LINE_CHARS / 2 - 1));
        } else {
            result.push_str(content);
        }
        if line.ends_with('\n') {
            result.push('\n');
        }
    }
    std::borrow::Cow::Owned(result)
}

/// What stands between an anchored error and the tail it leads.
const ANCHOR_ELISION: &str = "\n…\n";

/// The trailing `max` chars of `s`, led by the lines a reader needs most when
/// the cut would drop them: the first build error and nextest's `Summary`
/// lines.
///
/// A build prints its error once and then however many warnings and footers
/// follow, so an end-anchored window alone can keep `could not compile … due
/// to 1 previous error` while losing the one error it counts, and a reader
/// takes the last warning for the cause. A fast-tier pass prints its Summary
/// and then one `TIMEOUT` line per deferred test, thousands of them, so the
/// window keeps the deferrals and loses the one line saying how many tests ran
/// and for how long.
///
/// Each anchor the window misses (the first `error[`/`error:` line with its
/// diagnostic block, and every `Summary [` line) leads in output order,
/// within half of `max`, then an elision mark, then the end-anchored remainder.
pub(crate) fn anchored_tail(s: &str, max: usize) -> String {
    let abbreviated = abbreviated_lines(s);
    let s = abbreviated.as_ref();
    let total = s.chars().count();
    if total <= max {
        return s.to_string();
    }
    let window = s
        .char_indices()
        .nth(total - max)
        .map_or(s.len(), |(at, _)| at);
    let mut anchors: Vec<(usize, usize)> = first_error_span(s)
        .into_iter()
        .chain(summary_spans(s))
        .filter(|(start, _)| *start < window)
        .collect();
    if anchors.is_empty() {
        return tail_chars(s, max);
    }
    anchors.sort_unstable();
    let lead_budget = max / 2;
    let mut lead = String::new();
    let mut lead_end = 0;
    for (start, end) in anchors {
        if start < lead_end {
            continue;
        }
        let piece = s[start..end].trim_end();
        if lead.is_empty() {
            lead = head_chars(piece, lead_budget);
        } else {
            let joint = if start == lead_end {
                "\n"
            } else {
                ANCHOR_ELISION
            };
            if lead.chars().count() + joint.chars().count() + piece.chars().count() > lead_budget {
                break;
            }
            lead.push_str(joint);
            lead.push_str(piece);
        }
        lead_end = end;
    }
    let budget = max.saturating_sub(lead.chars().count() + ANCHOR_ELISION.chars().count());
    format!(
        "{lead}{ANCHOR_ELISION}{}",
        tail_chars(&s[lead_end..], budget)
    )
}

/// How an executor item body opens its stderr section. The body is the
/// command's stdout, then this header and its stderr, then `Exit code: N`
/// (cairn-exec's `format_process_body`, pinned by its
/// `nonzero_exit_and_stderr_are_rendered_in_stable_item_body`), and every
/// check lane, local or remote, hands the core that one body.
const STDERR_SECTION: &str = "\n\nstderr:\n";

/// [`anchored_tail`] over an executor item body, with each of its two streams
/// bounded separately so neither can push the other out of the window.
///
/// The body is not in arrival order: all of stdout comes before all of
/// stderr. A plain tail therefore keeps whichever stream is printed last and
/// is long, whatever the other one said. cargo writes its progress to stderr
/// and libtest writes its `failures:` block to stdout, so a test red keeps
/// `error: test failed` and loses every failing test's name. A tool that
/// does the opposite loses its stderr diagnostic under stdout chatter in the
/// same way, if stdout is the one long enough to fill the window. A wider
/// window does not help, because chatter grows with the build.
///
/// A nonzero exit says the command failed but not which stream explains it,
/// so neither stream is favoured. The window is split in half, and a stream
/// shorter than its half is kept whole and gives what it does not use to the
/// other. A short failure block survives any amount of chatter in the other
/// stream. When both streams are long, each keeps its own anchored tail.
/// The `stderr:` header is always kept, so a reader can see where one stream
/// ends and the other begins.
///
/// The split is at the header's first occurrence. A stdout that prints the
/// header text itself splits early, and both parts are still kept within the
/// window.
pub(crate) fn stream_tail(s: &str, max: usize) -> String {
    let abbreviated = abbreviated_lines(s);
    let s = abbreviated.as_ref();
    let total = s.chars().count();
    if total <= max {
        return s.to_string();
    }
    let Some(at) = s.find(STDERR_SECTION) else {
        return anchored_tail(s, max);
    };
    let stdout = &s[..at];
    let stderr = &s[at + STDERR_SECTION.len()..];
    let available = max.saturating_sub(STDERR_SECTION.chars().count());
    let (stdout_len, stderr_len) = (stdout.chars().count(), stderr.chars().count());
    let half = available / 2;
    let (stdout_budget, stderr_budget) = if stdout_len <= half {
        (stdout_len, available - stdout_len)
    } else if stderr_len <= half {
        (available - stderr_len, stderr_len)
    } else {
        (half, available - half)
    };
    format!(
        "{}{STDERR_SECTION}{}",
        elided_stream(stdout, stdout_budget),
        elided_stream(stderr, stderr_budget)
    )
}

/// One stream within `max` chars. A stream that had to be cut opens with an
/// elision mark, because a stream now sits mid-window and a reader could
/// otherwise take its first kept line for its first line.
fn elided_stream(stream: &str, max: usize) -> String {
    const ELIDED_HEAD: &str = "…\n";
    if stream.chars().count() <= max {
        return stream.to_string();
    }
    let budget = max.saturating_sub(ELIDED_HEAD.chars().count());
    format!("{ELIDED_HEAD}{}", anchored_tail(stream, budget))
}

static NEXTEST_SUMMARY_LINE: LazyLock<Regex> =
    LazyLock::new(|| Regex::new(r"^\s*Summary\s+\[\s*[\d.]+s\]").unwrap());

/// The byte spans of every nextest `Summary [ Xs ]` line in `s`.
fn summary_spans(s: &str) -> Vec<(usize, usize)> {
    let mut offset = 0;
    s.split_inclusive('\n')
        .filter_map(|line| {
            let at = offset;
            offset += line.len();
            NEXTEST_SUMMARY_LINE
                .is_match(&strip_ansi(line))
                .then_some((at, at + line.len()))
        })
        .collect()
}

/// The first error's diagnostic block, including source, note and help spans.
/// A blank line or another top-level diagnostic ends the block.
fn first_error_span(s: &str) -> Option<(usize, usize)> {
    let mut offset = 0;
    let mut lines = s.split_inclusive('\n').map(|line| {
        let at = offset;
        offset += line.len();
        (at, line)
    });
    let (start, first) = lines.find(|(_, line)| {
        let line = strip_ansi(line);
        let line = line.trim_start();
        line.starts_with("error[") || line.starts_with("error:")
    })?;
    let mut end = start + first.len();
    for (at, line) in lines {
        let plain = strip_ansi(line);
        if plain.trim().is_empty()
            || plain.starts_with("error[")
            || plain.starts_with("error:")
            || plain.starts_with("warning[")
            || plain.starts_with("warning:")
        {
            break;
        }
        end = at + line.len();
    }
    Some((start, end))
}

/// `head_chars` with a distinct name for message-length capping intent.
fn cap_chars(s: &str, max: usize) -> String {
    head_chars(s, max)
}

/// Serialize a fixture through the same result contract as a real check.
#[cfg(any(test, feature = "test-utils"))]
pub fn parsed_passing_result_for_test(
    parser: &str,
    selection: &str,
    complete: bool,
    passed: usize,
    skipped: usize,
) -> Option<String> {
    let parsed = ParsedCheckResult {
        schema_version: 1,
        complete,
        selection: selection.into(),
        tests: (0..passed)
            .map(|i| CheckTestResult {
                id: format!("cairn-core::module::tests::test_number_{i}"),
                status: "passed".into(),
                duration_ms: Some(12),
                attempts: 1,
                retried: false,
                flaky: false,
                failure_message: None,
                skip_reason: None,
                skip_declaration: None,
                skip_declaration_source: None,
                started_offset_ms: None,
            })
            .collect(),
        undeclared_skips: 0,
        parser: parser.into(),
        passed,
        failed: 0,
        suite_failures: 0,
        phases: None,
        deferred: 0,
        report: None,
        skipped,
        failures: vec![],
        unverified: None,
        lint_findings: None,
        compile_diagnostics: Vec::new(),
        plan_audit: None,
        accounting: None,
        ingestion: None,
    };
    Some(serde_json::to_string(&parsed).unwrap())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn extract_running_tests_names_nextest_slow_lines() {
        // A killed-at-budget nextest run leaves `SLOW [...]` lines for the tests
        // still in flight; those are exactly what to surface beside a timeout.
        let output = "\
   Compiling cairn-core v0.1.0
        SLOW [>  60.000s] cairn-core jj::tests::big_clone
        SLOW [> 120.000s] (2/9) cairn-core sync::tests::slow_roundtrip
        SLOW [>  60.000s] cairn-core jj::tests::big_clone
running 1900 tests";
        let running = extract_running_tests(output);
        assert_eq!(
            running,
            vec![
                "cairn-core jj::tests::big_clone".to_string(),
                "cairn-core sync::tests::slow_roundtrip".to_string(),
            ],
            "SLOW lines dedupe by identifier, keeping first-seen order"
        );
    }

    // Fixtures harvested from real deliberately-failing runs (see CAIRN-2282).

    const TSC_FIXTURE: &str = "\
bad.ts(1,7): error TS2322: Type 'string' is not assignable to type 'number'.
bad.ts(2,40): error TS2322: Type 'number' is not assignable to type 'string'.
bad.ts(3,24): error TS2322: Type 'number' is not assignable to type 'string'.";

    // A faithful subset of the vitest JSON reporter object, prefixed with human
    // output (dual reporter) and suffixed with stderr noise, to exercise the
    // locate-and-parse-first-value extraction.
    const VITEST_FIXTURE: &str = concat!(
        " FAIL  sample.test.ts > math suite > fails subtraction\n",
        "{\"numTotalTestSuites\":2,\"numPassedTests\":2,\"numFailedTests\":2,",
        "\"numPendingTests\":0,\"numTodoTests\":0,\"testResults\":[{\"assertionResults\":[",
        "{\"fullName\":\"math suite adds\",\"status\":\"passed\",\"failureMessages\":[]},",
        "{\"fullName\":\"math suite fails subtraction\",\"status\":\"failed\",",
        "\"failureMessages\":[\"AssertionError: expected 3 to be 4 // Object.is equality\\n    at foo\"]},",
        "{\"fullName\":\"top level fail\",\"status\":\"failed\",",
        "\"failureMessages\":[\"AssertionError: expected true to be false\"]},",
        "{\"fullName\":\"passes alone\",\"status\":\"passed\",\"failureMessages\":[]}",
        "]}]}\n",
        "some trailing stderr line\n"
    );

    const NEXTEST_FIXTURE: &str = "\
    FAIL [   0.088s] (3/4) fixcrate tests::fails_panic
        FAIL [   0.088s] (4/4) fixcrate tests::fails_math
     Summary [   0.093s] 4 tests run: 2 passed, 2 failed, 1 skipped
        FAIL [   0.088s] (3/4) fixcrate tests::fails_panic
        FAIL [   0.088s] (4/4) fixcrate tests::fails_math
error: test run failed";

    const CARGO_TEST_FIXTURE: &str = "\
running 5 tests
test tests::ignored_one ... ignored
test tests::passes_one ... ok
test tests::fails_panic ... FAILED
test tests::fails_math ... FAILED
test tests::passes_two ... ok

failures:
    tests::fails_math
    tests::fails_panic

test result: FAILED. 2 passed; 2 failed; 1 ignored; 0 measured; 0 filtered out; finished in 0.00s";

    #[test]
    fn detects_each_runner_from_the_command() {
        for command in ["bun run test:frontend", "bun run test:frontend:scoped"] {
            assert_eq!(
                detect_parser(command),
                Some(ParserKind::Vitest),
                "{command}"
            );
        }
    }

    #[test]
    fn parses_tsc_errors() {
        let r = parse_check_output("bunx tsc --noEmit", TSC_FIXTURE).unwrap();
        assert_eq!(r.parser, "tsc");
        assert_eq!(r.failed, 3);
        assert_eq!(r.passed, 0);
        assert_eq!(r.failures[0].name, "bad.ts(1,7)");
        assert_eq!(
            r.failures[0].message.as_deref(),
            Some("TS2322: Type 'string' is not assignable to type 'number'.")
        );
    }

    #[test]
    fn tsc_clean_run_is_zero_failures() {
        let r = parse_check_output("bunx tsc --noEmit", "").unwrap();
        assert_eq!(r.parser, "tsc");
        assert_eq!(r.failed, 0);
        assert!(r.failures.is_empty());
    }

    #[test]
    fn parses_vitest_json_from_mixed_output() {
        let r = parse_check_output("bunx vitest run --reporter=json", VITEST_FIXTURE).unwrap();
        assert_eq!(r.parser, "vitest");
        assert_eq!(r.passed, 2);
        assert_eq!(r.failed, 2);
        assert_eq!(r.skipped, 0);
        assert_eq!(r.failures.len(), 2);
        assert_eq!(r.failures[0].name, "math suite fails subtraction");
        assert_eq!(
            r.failures[0].message.as_deref(),
            Some("AssertionError: expected 3 to be 4 // Object.is equality")
        );
        assert_eq!(r.failures[1].name, "top level fail");
    }

    /// A faithful reduction of the JSON Vitest emits when one file fails to
    /// COLLECT: `numFailedTestSuites` counts it, `numFailedTests` does not, and
    /// the reason lives on the file entry rather than on any assertion. Paths are
    /// absolute and rooted in the ephemeral build slot the check ran in.
    const VITEST_SUITE_FAILURE_FIXTURE: &str = concat!(
        "{\"numTotalTestSuites\":2,\"numFailedTestSuites\":1,\"numPassedTests\":881,",
        "\"numFailedTests\":0,\"numPendingTests\":0,\"numTodoTests\":0,\"success\":false,",
        "\"testResults\":[",
        "{\"name\":\"/slots/slot-178/src/components/FileTabView.test.tsx\",",
        "\"status\":\"failed\",\"assertionResults\":[],",
        "\"message\":\"Error: Cannot find module '../../packages/ui/src/lib/readableMarkdown' ",
        "imported from '/slots/slot-178/src/components/FileTabView.test.tsx'\\n  at load\"},",
        "{\"name\":\"/slots/slot-178/packages/ui/src/types.test.ts\",",
        "\"status\":\"passed\",\"assertionResults\":[",
        "{\"status\":\"passed\",\"fullName\":\"STATUS_COLORS maps complete\"}]}]}"
    );

    #[test]
    fn vitest_counts_a_suite_that_failed_to_collect() {
        let r = parse_check_output(
            "bunx vitest run --reporter=json",
            VITEST_SUITE_FAILURE_FIXTURE,
        )
        .unwrap();
        // The run failed, but not one assertion did: without the suite tally this
        // parse is indistinguishable from a clean pass.
        assert_eq!(r.failed, 0);
        assert_eq!(r.suite_failures, 1);
        assert_eq!(r.failures.len(), 1);
        // The build-slot root is stripped, so the name is the repo-relative path
        // rather than a path into a directory that no longer exists.
        assert_eq!(r.failures[0].name, "src/components/FileTabView.test.tsx");
        let message = r.failures[0].message.as_deref().unwrap();
        assert!(
            message.contains("Cannot find module '../../packages/ui/src/lib/readableMarkdown'"),
            "the collection error is the whole explanation: {message}"
        );
        assert!(
            message.contains("imported from 'src/components/FileTabView.test.tsx'"),
            "paths quoted inside the message are stripped too: {message}"
        );
    }

    #[test]
    fn a_vitest_test_that_never_finished_is_not_a_skip() {
        // Vitest 4.0.17's report for a file whose forks worker was killed under
        // its only test, beside a declared skip: the file reads passed, the
        // killed test `pending`, and `numPendingTests` counts both.
        let output = concat!(
            "{\"numTotalTestSuites\":1,\"numPassedTests\":0,\"numFailedTests\":0,",
            "\"numPendingTests\":2,\"numTodoTests\":0,\"success\":true,\"testResults\":[",
            "{\"name\":\"/slot/scripts/c.test.ts\",\"status\":\"passed\",\"assertionResults\":[",
            "{\"fullName\":\"kills its worker\",\"status\":\"pending\",\"failureMessages\":[]},",
            "{\"fullName\":\"declared skip\",\"status\":\"skipped\",\"failureMessages\":[]}",
            "]}]}"
        );
        let r = parse_check_output("bunx vitest run --reporter=json", output).unwrap();
        assert_eq!(r.skipped, 1);
        assert_eq!(
            r.tests.iter().map(|t| t.id.as_str()).collect::<Vec<_>>(),
            ["declared skip"]
        );
        assert!(!r.complete);
    }

    #[test]
    fn vitest_leaves_suite_failures_at_zero_when_every_file_collected() {
        let r = parse_check_output("bunx vitest run --reporter=json", VITEST_FIXTURE).unwrap();
        assert_eq!(r.suite_failures, 0);
    }

    #[test]
    fn vitest_without_json_blob_degrades_to_none() {
        // A vitest command whose output carries no JSON object (reporter absent)
        // parses to nothing — the caller degrades to the raw tail, never a pass.
        assert!(parse_check_output("bunx vitest run", " FAIL  a.test.ts\n").is_none());
    }

    /// The bytes `scripts/test-api.ts` writes for an off-pin green, pinned by
    /// `scripts/lib/bun-runtime-pin.test.ts` on the other side.
    const OFF_PIN_DECLARATION: &str = r#"{"schemaVersion":1,"parser":"bun-test","unverified":"runtime bun 1.3.13 ≠ pinned 1.4.4"}"#;

    #[test]
    fn a_declared_unverified_result_stands_alone_for_an_unparsed_runner() {
        let json =
            r#"{"schemaVersion":1,"parser":"custom-runner","unverified":"ran on the wrong host"}"#;
        let output = format!("custom runner finished\n{RESULT_ARTIFACT_JSON_MARKER}{json}\n");
        let parsed = parse_check_output("bun run check:custom", &output).unwrap();
        assert_eq!(parsed.parser, "custom-runner");
        assert_eq!(parsed.unverified.as_deref(), Some("ran on the wrong host"));
        assert!(!parsed.is_test_runner(), "no test counts are invented");
        assert_eq!((parsed.passed, parsed.failed, parsed.skipped), (0, 0, 0));
        let stored = serde_json::to_string(&parsed).unwrap();
        let restored: ParsedCheckResult = serde_json::from_str(&stored).unwrap();
        assert_eq!(restored, parsed, "the declaration survives storage");
    }

    #[test]
    fn a_declared_unverified_result_keeps_the_api_lanes_bun_counts() {
        // The tail of an off-pin `bun run test:api` green: bun's own summary,
        // then the declaration the wrapper wrote, which has no per-test rows.
        let output = format!(
            " 801 pass\n 24 skip\n 0 fail\n 2408 expect() calls\nRan 825 tests across 58 files. [5.99s]\n{RESULT_ARTIFACT_JSON_MARKER}{OFF_PIN_DECLARATION}\n"
        );
        let parsed = parse_check_output("bun run test:api", &output).unwrap();
        assert_eq!(
            parsed.parser, BUN_TEST_PARSER,
            "bun's summary is still read"
        );
        assert_eq!((parsed.passed, parsed.skipped), (801, 24));
        assert_eq!(
            parsed.unverified.as_deref(),
            Some("runtime bun 1.3.13 ≠ pinned 1.4.4")
        );
    }

    #[test]
    fn a_blank_or_absent_declaration_is_no_declaration() {
        for json in [
            r#"{"schemaVersion":1,"parser":"bun-test","unverified":"  "}"#,
            r#"{"schemaVersion":1,"parser":"bun-test"}"#,
        ] {
            let output = format!("{RESULT_ARTIFACT_JSON_MARKER}{json}\n");
            assert_eq!(parse_check_output("bun run test:api", &output), None);
        }
    }

    #[test]
    fn nextest_summary_witness_is_unambiguous_and_normalizes_outcomes() {
        let line = "Summary [ 0.1s] 4 tests run: 1 passed (1 slow), 1 failed, 1 exec failed, 1 timed out, 2 skipped";
        assert_eq!(
            nextest_summary_counts(&format!("{line}\n{line}")),
            Some(NextestSummaryCounts {
                run: 4,
                passed: 1,
                failed: 2,
                timed_out: 1,
                skipped: 2,
            })
        );
        assert!(
            nextest_summary_counts(&format!("{line}\nSummary [ 1s] 1 test run: 1 passed"))
                .is_none()
        );
        assert!(nextest_summary_counts("Summary [ 1s] 1 test run: 1 unknown").is_none());
        assert!(nextest_summary_counts("Summary [ 1s] 2 tests run: 1 passed").is_none());
    }

    #[test]
    fn structured_duplicate_identity_cannot_hide_a_failure_or_claim_completeness() {
        let value = serde_json::json!({
            "schemaVersion": 1, "parser": "nextest", "complete": true, "selection": "full",
            "tests": [
                {"id": "crate::binary$same", "status": "passed"},
                {"id": "crate::binary$same", "status": "failed", "failureMessage": "second binary failed"}
            ]
        });
        let parsed = parse_check_output(
            "bun run test:rust",
            &format!("{RESULT_ARTIFACT_JSON_MARKER}{value}"),
        )
        .unwrap();
        assert!(!parsed.complete);
        assert_eq!(parsed.tests.len(), 1);
        assert_eq!(parsed.failed, 1);
        assert_eq!(parsed.failures[0].name, "crate::binary$same");
    }

    #[test]
    fn nextest_artifact_report_survives_and_self_skip_transfers_reconcile() {
        let summary = "Summary [ 1s] 2 tests run: 2 passed, 1 skipped";
        let value = serde_json::json!({
            "schemaVersion": 1, "parser": "nextest", "complete": true, "selection": "full",
            "report": summary,
            "tests": [
                {"id": "c::c$pass", "status": "passed"},
                {"id": "c::c$self_skip", "status": "skipped", "skipReason": "environment"},
                {"id": "c::c$ignored", "status": "skipped"}
            ]
        });
        let parsed = parse_check_output(
            "bun run test:rust",
            &format!("{summary}\n{RESULT_ARTIFACT_JSON_MARKER}{value}"),
        )
        .unwrap();
        assert!(parsed.complete);
        assert_eq!(parsed.report.as_deref(), Some(summary));
        assert_eq!((parsed.passed, parsed.skipped), (1, 2));

        let mut shorter = value.clone();
        shorter["tests"].as_array_mut().unwrap().pop();
        let parsed = parse_check_output(
            "bun run test:rust",
            &format!("{summary}\n{RESULT_ARTIFACT_JSON_MARKER}{shorter}"),
        )
        .unwrap();
        assert!(!parsed.complete);

        // A test the filter left out is in the Summary's skipped tally with no
        // row; the producer's named `filteredSkips` transfer accounts for it.
        let filtered_summary = "Summary [ 1s] 2 tests run: 2 passed, 2 skipped";
        let mut filtered = value.clone();
        filtered["report"] = filtered_summary.into();
        let output = |artifact: &serde_json::Value| {
            format!("{filtered_summary}\n{RESULT_ARTIFACT_JSON_MARKER}{artifact}")
        };
        assert!(
            !parse_check_output("bun run test:rust", &output(&filtered))
                .unwrap()
                .complete
        );
        filtered["accounting"] = serde_json::json!({
            "version": 1,
            "inventory": {"state": "unavailable", "reason": "x"},
            "passes": [{"pass": "full", "filteredSkips": 1}],
        });
        assert!(
            parse_check_output("bun run test:rust", &output(&filtered))
                .unwrap()
                .complete
        );
    }

    /// A full-pass nextest artifact as the rust-tests producer publishes it: its
    /// report leads with `summary`, the pass's own Summary line.
    fn nextest_full_artifact(summary: &str, passed: usize, skipped: usize) -> serde_json::Value {
        let tests: Vec<_> = (0..passed)
            .map(|i| serde_json::json!({"id": format!("c::c$pass_{i}"), "status": "passed"}))
            .chain((0..skipped).map(
                |i| serde_json::json!({"id": format!("c::c$ignored_{i}"), "status": "skipped"}),
            ))
            .collect();
        serde_json::json!({
            "schemaVersion": 1, "parser": "nextest", "complete": true, "selection": "full",
            "report": format!(
                "{summary}\nnextest enumeration: {passed} passed, 0 failed, {skipped} skipped, 0 deferred; 0 filtered skips"
            ),
            "tests": tests,
            "accounting": {
                "version": 1,
                "inventory": {"state": "unavailable", "reason": "x"},
                "passes": [{"pass": "full", "filteredSkips": 0}],
            },
        })
    }

    const AMBIGUOUS_SUMMARY: &str = "nextest Summary witness is ambiguous or unsupported";

    #[test]
    fn a_lane_that_widens_from_related_to_full_reconciles_against_the_full_pass() {
        // The shape of a real widened lane: the related pass's Summary, the
        // runner's widening notice, then the full pass and its own Summary.
        let full = "Summary [ 351.199s] 17023 tests run: 17023 passed, 23 skipped";
        let artifact = nextest_full_artifact(full, 17023, 23);
        let output = format!(
            "ℹ️  related run (compiles the workspace's test targets once, runs the selection): cargo nextest run\n\
             ℹ️  \"src/x.rs\" declares tests, but none of its resolved module `x` ran.\n\
             ℹ️  the selection did not reach the change's own tests — running the full suite.\n\n\
             stderr:\n\
             \x1b[1;32m     Summary\x1b[0m [   2.971s] 176 tests run: 176 passed, 505 skipped\n\
             …\n\
             \x20       PASS [   0.562s] (17023/17023) cairn-workflow::dependencies workflow_runtime\n\
             ────────────\n\
             \x20    Summary [ 351.199s] 17023 tests run: 17023 passed, 23 skipped\n\
             {RESULT_ARTIFACT_JSON_MARKER}{artifact}\n"
        );
        let parsed = parse_check_output("bun run test:rust", &output).unwrap();
        assert!(parsed.complete, "{:?}", parsed.report);
        assert_eq!(
            (parsed.passed, parsed.failed, parsed.skipped),
            (17023, 0, 23)
        );
        assert!(!parsed.report.unwrap().contains(AMBIGUOUS_SUMMARY));
    }

    #[test]
    fn a_report_summary_the_lane_never_printed_last_is_not_witnessed() {
        let related = "Summary [ 1s] 1 test run: 1 passed, 4 skipped";
        let printed = "Summary [ 2s] 3 tests run: 2 passed, 1 failed, 0 skipped";
        let fabricated = "Summary [ 2s] 3 tests run: 3 passed, 0 skipped";
        let cases = [
            // A Summary the runner never printed, beside the ones it did.
            (fabricated, 3, 0, format!("{related}\n{printed}")),
            // A single pass whose Summary is missing from the output.
            (fabricated, 3, 0, "human output".to_string()),
            // The superseded related pass passed off as the full one.
            (related, 1, 4, format!("{related}\n{printed}")),
        ];
        for (claimed, passed, skipped, lane) in cases {
            let artifact = nextest_full_artifact(claimed, passed, skipped);
            let output = format!("{lane}\n{RESULT_ARTIFACT_JSON_MARKER}{artifact}\n");
            let parsed = parse_check_output("bun run test:rust", &output).unwrap();
            assert!(!parsed.complete, "{claimed} over {lane:?}");
            assert!(parsed.report.unwrap().starts_with(AMBIGUOUS_SUMMARY));
        }
    }

    #[test]
    fn contradictory_summaries_for_one_pass_are_not_witnessed() {
        let first = "Summary [ 2s] 3 tests run: 3 passed, 0 skipped";
        let second = "Summary [ 2s] 3 tests run: 2 passed, 1 failed, 0 skipped";
        // The report names two Summaries for its pass.
        let mut both = nextest_full_artifact(first, 3, 0);
        both["report"] = format!("{first}\n{second}").into();
        // The report names one, and the runner printed a different one after it.
        let later = nextest_full_artifact(first, 3, 0);
        for artifact in [both, later] {
            let output = format!("{first}\n{second}\n{RESULT_ARTIFACT_JSON_MARKER}{artifact}\n");
            let parsed = parse_check_output("bun run test:rust", &output).unwrap();
            assert!(!parsed.complete);
            assert!(parsed.report.unwrap().starts_with(AMBIGUOUS_SUMMARY));
        }
        // The same line repeated (the stored tail echoes it) is one witness.
        let repeated = nextest_full_artifact(first, 3, 0);
        let output = format!("{first}\n{first}\n{RESULT_ARTIFACT_JSON_MARKER}{repeated}\n");
        assert!(
            parse_check_output("bun run test:rust", &output)
                .unwrap()
                .complete
        );
    }

    /// A rerun prints a second Summary after the pass's own. It is witnessed
    /// only when the producer names it, and only in that order; then the
    /// pass's Summary reconciles with rows a rerun moved from failed to passed.
    #[test]
    fn the_pass_summary_reconciles_whatever_the_rerun_skipped_beside_its_targets() {
        use crate::execution::check_evidence::rerun_fixture;
        let artifact = rerun_fixture::artifact_beside_ignored(2, 2, 2);
        let parsed =
            parse_check_output("bun run test:rust", &rerun_fixture::lane_output(&artifact))
                .unwrap();
        assert!(parsed.complete, "{:?}", parsed.report);
        assert_eq!((parsed.passed, parsed.failed, parsed.skipped), (2, 1, 2));

        // The rerun's own skipped tally (a whole binary's filtered and ignored
        // tests) is never compared with the rows: only its passes promote.
        let wide_line = "Summary [   0.100s] 2 tests run: 1 passed, 1 failed, 8479 skipped";
        let mut wide = artifact.clone();
        wide["report"] = artifact["report"]
            .as_str()
            .unwrap()
            .replace(&rerun_fixture::rerun_summary(2), wide_line)
            .into();
        wide["accounting"]["rerunSummary"] = wide_line.into();
        let parsed =
            parse_check_output("bun run test:rust", &rerun_fixture::lane_output(&wide)).unwrap();
        assert!(parsed.complete, "{:?}", parsed.report);
    }

    #[test]
    fn a_named_rerun_summary_is_witnessed_after_the_pass_and_its_promotions_reconcile() {
        use crate::execution::check_evidence::rerun_fixture;
        let artifact = rerun_fixture::artifact(2);
        let parsed =
            parse_check_output("bun run test:rust", &rerun_fixture::lane_output(&artifact))
                .unwrap();
        assert!(parsed.complete, "{:?}", parsed.report);
        assert_eq!((parsed.passed, parsed.failed, parsed.skipped), (2, 1, 0));

        // The producer did not name the rerun's Summary: two claims, no witness.
        let mut unnamed = artifact.clone();
        unnamed["accounting"]
            .as_object_mut()
            .unwrap()
            .remove("rerunSummary");
        let parsed =
            parse_check_output("bun run test:rust", &rerun_fixture::lane_output(&unnamed)).unwrap();
        assert!(!parsed.complete);
        assert!(parsed.report.unwrap().starts_with(AMBIGUOUS_SUMMARY));

        // The rerun's Summary printed before the pass's: not the lane's order.
        let output = rerun_fixture::lane_output(&artifact);
        let lines: Vec<&str> = output.lines().collect();
        let reordered = [lines[0], lines[4], lines[2], lines[3], lines[1], lines[5]].join("\n");
        let parsed = parse_check_output("bun run test:rust", &reordered).unwrap();
        assert!(!parsed.complete);

        // A rerun that promoted nothing cannot explain a pass the Summary lacks.
        let mut unpromoted = artifact.clone();
        unpromoted["accounting"]["rerunSummary"] =
            "Summary [   0.100s] 2 tests run: 0 passed, 2 failed, 1 skipped".into();
        let output = rerun_fixture::lane_output(&unpromoted).replace(
            "Summary [   0.100s] 2 tests run: 1 passed, 1 failed, 1 skipped",
            "Summary [   0.100s] 2 tests run: 0 passed, 2 failed, 1 skipped",
        );
        let parsed = parse_check_output("bun run test:rust", &output).unwrap();
        assert!(!parsed.complete);
        assert!(parsed
            .report
            .unwrap()
            .starts_with("nextest Summary/enumeration mismatch"));
    }

    /// A fixed suite whose one failure failed again on its rerun, in the same
    /// rounded time: both passes print the same Summary, and both are witnessed.
    #[test]
    fn a_rerun_summary_identical_to_the_pass_still_witnesses_both() {
        use serde_json::json;
        let summary = "Summary [   0.010s] 1 test run: 0 passed, 1 failed, 0 skipped";
        let pass = |name: &str| {
            json!({
                "pass": name, "processes": 1, "started": 1,
                "enumerated": {"passed": 0, "failed": 1, "skipped": 0, "deferred": 0},
                "unresolved": 0, "unresolvedIds": [],
                "runner": {"source": "nextest-summary", "total": 1, "passed": 0, "failed": 1, "skipped": 0, "timedOut": 0},
                "runnerReconciled": true, "filteredSkips": 0,
            })
        };
        let artifact = json!({
            "schemaVersion": 1, "parser": "nextest", "complete": true, "selection": "full", "undeclaredSkips": 0,
            "report": format!("{summary}\nnextest enumeration: 0 passed, 1 failed\n{summary}\nnextest rerun (same build): 0 of 1 failing test(s) passed on attempt 2"),
            "tests": [{"id": "c::c$t", "status": "failed", "attempts": 2, "retried": true, "flaky": false, "failureMessage": "boom"}],
            "accounting": {
                "version": 1,
                "inventory": {"state": "unavailable", "reason": "x"},
                "passes": [pass("targeted"), pass("rerun")],
                "transfers": {"rerunSuperseded": 1},
                "final": {"passed": 0, "failed": 1, "skipped": 0, "deferred": 0, "rows": 1, "duplicateIds": 0},
                "rerunSummary": summary,
            },
        });
        let output =
            format!("     {summary}\n     {summary}\n{RESULT_ARTIFACT_JSON_MARKER}{artifact}\n");
        let parsed = parse_check_output("bun run test:rust suite -p c --lib", &output).unwrap();
        assert!(parsed.complete, "{:?}", parsed.report);
        assert_eq!((parsed.passed, parsed.failed), (0, 1));
        // The same lane that printed the Summary only once has lost a pass.
        let once = format!("     {summary}\n{RESULT_ARTIFACT_JSON_MARKER}{artifact}\n");
        assert!(
            !parse_check_output("bun run test:rust suite -p c --lib", &once)
                .unwrap()
                .complete
        );
    }

    #[test]
    fn parses_versioned_nextest_artifact_as_canonical_per_test_result() {
        let json = r#"{"schemaVersion":1,"parser":"nextest","complete":true,"selection":"full","undeclaredSkips":1,"tests":[{"id":"crate test::passes","status":"passed","durationMs":12,"attempts":1,"retried":false,"flaky":false},{"id":"crate test::flaky","status":"passed","attempts":2,"retried":true,"flaky":true},{"id":"crate test::fails","status":"failed","attempts":1,"retried":false,"flaky":false,"failureMessage":"panic: expected true"},{"id":"crate test::skip","status":"skipped","attempts":1,"retried":false,"flaky":false,"skipReason":"worktree-fence","skipDeclaration":"undeclared"}]}"#;
        let output = format!("human output\n{RESULT_ARTIFACT_JSON_MARKER}{json}\n");
        let parsed = parse_check_output("bun run test:rust", &output).unwrap();
        assert_eq!(parsed.schema_version, 1);
        assert!(parsed.complete);
        assert_eq!(parsed.selection, "full");
        assert_eq!((parsed.passed, parsed.failed, parsed.skipped), (2, 1, 1));
        assert_eq!(parsed.undeclared_skips, 1);
        assert_eq!(parsed.tests.len(), 4);
        assert!(parsed.tests[1].flaky);
        assert_eq!(parsed.failures[0].name, "crate test::fails");
        assert_eq!(
            parsed.failures[0].message.as_deref(),
            Some("panic: expected true")
        );
    }

    const AUDITED_ARTIFACT: &str = r#"{"schemaVersion":1,"parser":"nextest","complete":true,"selection":"full","undeclaredSkips":0,"tests":[{"id":"c::passes","status":"passed","attempts":1,"retried":false,"flaky":false}],"planAudit":{"state":"evaluated","selection":"full","explained":9,"rows":[{"id":"a.rs|wide-scan|events|aa","status":"failed","file":"a.rs","rule":"wide-scan","table":"events","statement":"aa","lines":[3,7],"columns":["data"],"sqlHead":"SELECT * FROM events"},{"id":"b.rs|wide-scan|events|bb","status":"stale","file":"b.rs","rule":"wide-scan","table":"events","statement":"bb","lines":[4],"columns":[],"issue":"cairn://p/cairn/1"},{"id":"c.rs|wide-scan|events|cc","status":"allowlisted","file":"c.rs","rule":"wide-scan","table":"events","statement":"cc","lines":[5],"columns":[],"issue":"cairn://p/cairn/2","kind":"debt"},{"id":"d.rs|range-past-blob|events|dd","status":"reported","file":"d.rs","rule":"range-past-blob","table":"events","statement":"dd","lines":[6],"columns":[]}],"unseen":["e.rs|wide-scan|events|ee"],"rawSites":{"total":1,"top":[]}}}"#;

    /// Gating rows read like failures to a branch's attribution, and no test
    /// count moves: the run still passed its one test.
    #[test]
    fn a_plan_audit_block_names_what_gates_and_leaves_the_test_counts_alone() {
        let output = format!("{RESULT_ARTIFACT_JSON_MARKER}{AUDITED_ARTIFACT}\n");
        let parsed = parse_check_output("bun run test:rust:full", &output).unwrap();
        assert_eq!(
            (parsed.passed, parsed.failed, parsed.tests_run()),
            (1, 0, 1)
        );
        assert_eq!(parsed.plan_audit_gating(), 2);
        let names: Vec<_> = parsed.failures.iter().map(|f| f.name.as_str()).collect();
        assert_eq!(
            names,
            [
                "plan-audit a.rs|wide-scan|events|aa",
                "plan-audit b.rs|wide-scan|events|bb"
            ]
        );
    }

    /// A reused row renders what the row it reuses said, measurements included.
    #[test]
    fn a_plan_audit_block_survives_the_stored_round_trip_whole() {
        let output = format!("{RESULT_ARTIFACT_JSON_MARKER}{AUDITED_ARTIFACT}\n");
        let parsed = parse_check_output("bun run test:rust:full", &output).unwrap();
        let stored = serde_json::to_string(&parsed).unwrap();
        let reread: ParsedCheckResult = serde_json::from_str(&stored).unwrap();
        assert_eq!(reread.plan_audit, parsed.plan_audit);
        let audit = reread.plan_audit.unwrap();
        assert_eq!(audit.measurements["unseen"][0], "e.rs|wide-scan|events|ee");
        assert_eq!(audit.rows[2].kind.as_deref(), Some("debt"));
    }

    fn unjudged(selection: &str, ran_no_test: bool) -> ParsedCheckResult {
        let artifact = serde_json::json!({
            "schemaVersion": 1, "parser": "nextest", "complete": true, "selection": selection,
            "undeclaredSkips": 0,
            "tests": [{"id": "c::t", "status": "passed", "attempts": 1, "retried": false, "flaky": false}],
            "planAudit": {
                "state": "not-evaluated", "note": "why", "selection": selection,
                "ranNoTest": ran_no_test, "rows": [],
            },
        });
        let output = format!("{RESULT_ARTIFACT_JSON_MARKER}{artifact}\n");
        parse_check_output("bun run test:rust", &output).unwrap()
    }

    /// A narrow selection that ran no test stays stored and is not news. Anything
    /// else that kept the audit from judging is said, at any selection.
    #[test]
    fn only_a_narrow_selection_that_ran_no_test_goes_unsaid() {
        let said = |selection, ran_no_test| {
            unjudged(selection, ran_no_test)
                .plan_audit_not_evaluated()
                .is_some()
        };
        assert!(!said("filtered", true));
        assert!(said("filtered", false));
        assert!(said("full", true));

        let stored = unjudged("filtered", true);
        assert_eq!(
            stored.plan_audit.as_ref().unwrap().state,
            "not-evaluated",
            "the row keeps its state for a consumer that reads it with the selection"
        );
        let reread: ParsedCheckResult =
            serde_json::from_str(&serde_json::to_string(&stored).unwrap()).unwrap();
        assert!(reread.plan_audit.unwrap().ran_no_test);
    }

    /// A block a core cannot read is the lane carrying no audit, never a red.
    #[test]
    fn an_unreadable_plan_audit_block_is_no_audit() {
        let artifact = AUDITED_ARTIFACT.replace("\"state\":\"evaluated\",", "");
        let output = format!("{RESULT_ARTIFACT_JSON_MARKER}{artifact}\n");
        let parsed = parse_check_output("bun run test:rust:full", &output).unwrap();
        assert_eq!(parsed.plan_audit, None);
        assert!(parsed.failures.is_empty());
        assert_eq!(parsed.passed, 1);
    }

    /// A fast-tier artifact, shaped as `scripts/test-rust-nextest.ts tiered`
    /// writes it: one related test run in full, one budget-sized pass, one
    /// genuine failure that happened before the budget, and two deferrals.
    const FAST_TIER_ARTIFACT: &str = r#"{"schemaVersion":1,"parser":"nextest","complete":true,"selection":"fast","undeclaredSkips":0,"tests":[{"id":"c::c$changed::slow","status":"passed","durationMs":5200,"attempts":1,"retried":false,"flaky":false},{"id":"c::c$other::quick","status":"passed","durationMs":3,"attempts":1,"retried":false,"flaky":false},{"id":"c::c$other::breaks","status":"failed","durationMs":4,"attempts":1,"retried":false,"flaky":false,"failureMessage":"boom"},{"id":"c::c$other::slow_a","status":"deferred","durationMs":1001,"attempts":1,"retried":false,"flaky":false},{"id":"c::c$other::slow_b","status":"deferred","durationMs":1002,"attempts":1,"retried":false,"flaky":false}]}"#;

    #[test]
    fn a_deferred_test_is_never_counted_as_passed() {
        let output = format!("{RESULT_ARTIFACT_JSON_MARKER}{FAST_TIER_ARTIFACT}\n");
        let parsed = parse_check_output("bun run test:rust:tiered", &output).unwrap();
        assert!(parsed.is_fast_tier());
        assert!(
            parsed.complete,
            "a deferral is a terminal row; the stream was whole"
        );
        assert_eq!(
            (
                parsed.passed,
                parsed.failed,
                parsed.skipped,
                parsed.deferred
            ),
            (2, 1, 0, 2)
        );
        assert_eq!(
            parsed.tests_run(),
            3,
            "deferred tests never reached a verdict"
        );
        // A genuine failure before the budget is still the failure it was, and
        // a deferral is never named as one.
        let failing: Vec<_> = parsed.failures.iter().map(|f| f.name.as_str()).collect();
        assert_eq!(failing, vec!["c::c$other::breaks"]);
    }

    #[test]
    fn an_empty_selection_is_declared_by_any_runner_that_writes_the_marker() {
        for parser in ["nextest", "vitest"] {
            let json = format!(
                r#"{{"schemaVersion":1,"parser":"{parser}","complete":true,"selection":"empty","tests":[],"undeclaredSkips":0}}"#
            );
            let output = format!(
                "ℹ️  nothing to run.\n{RESULT_ARTIFACT_JSON_MARKER}{json}\n\nstderr:\nnoise"
            );
            assert!(declared_empty_selection(&output), "{parser}");
        }
    }

    #[test]
    fn only_an_empty_selection_declares_one() {
        for selection in ["full", "filtered"] {
            let json = format!(
                r#"{{"schemaVersion":1,"parser":"nextest","complete":true,"selection":"{selection}","tests":[],"undeclaredSkips":0}}"#
            );
            let output = format!("{RESULT_ARTIFACT_JSON_MARKER}{json}\n");
            assert!(!declared_empty_selection(&output), "{selection}");
        }
        // No marker, a different schema, or an unparseable body: none of them is
        // a statement that nothing ran.
        assert!(!declared_empty_selection("ℹ️  nothing to run.\n"));
        assert!(!declared_empty_selection(&format!(
            r#"{RESULT_ARTIFACT_JSON_MARKER}{{"schemaVersion":2,"selection":"empty"}}"#
        )));
        assert!(!declared_empty_selection(&format!(
            "{RESULT_ARTIFACT_JSON_MARKER}{{\"selection\":\"empty\""
        )));
    }

    #[test]
    fn the_trailing_result_declares_the_memory_class() {
        use crate::execution::selection::MemoryClass;
        let result = |class: &str| {
            format!(r#"{RESULT_ARTIFACT_JSON_MARKER}{{"schemaVersion":1,"memoryClass":"{class}"}}"#)
        };
        assert_eq!(
            declared_memory_class(&result("narrow")),
            Some(MemoryClass::Narrow)
        );
        // The executor's trailing marker speaks for the run.
        assert_eq!(
            declared_memory_class(&format!("{}\n{}", result("narrow"), result("heavy"))),
            Some(MemoryClass::Heavy)
        );
        assert_eq!(declared_memory_class(&result("medium")), None);
        assert_eq!(
            declared_memory_class(&format!(
                r#"{RESULT_ARTIFACT_JSON_MARKER}{{"schemaVersion":1,"selection":"full"}}"#
            )),
            None
        );
        assert_eq!(
            declared_memory_class(&format!(
                r#"{RESULT_ARTIFACT_JSON_MARKER}{{"schemaVersion":2,"memoryClass":"narrow"}}"#
            )),
            None
        );
        assert_eq!(declared_memory_class("no result\n"), None);
    }

    /// The executor appends its marker after the child exits, so a command that
    /// prints an empty-selection line of its own earlier in its output does not
    /// speak for the run.
    #[test]
    fn the_executors_trailing_marker_is_the_one_that_counts() {
        let output = format!(
            r#"{RESULT_ARTIFACT_JSON_MARKER}{{"schemaVersion":1,"selection":"empty"}}
real work
{RESULT_ARTIFACT_JSON_MARKER}{{"schemaVersion":1,"selection":"full"}}"#
        );
        assert!(!declared_empty_selection(&output));
    }

    /// The builder in scripts/lib/rust-lint-result.ts must produce exactly this
    /// file for its specimen inputs (its test asserts so), and this side parses
    /// it, so neither half of the contract can drift alone.
    const RUST_LINT_FIXTURE: &str = include_str!("fixtures/rust_lint_result.json");

    fn result_line(json: &str) -> String {
        let value: serde_json::Value = serde_json::from_str(json).unwrap();
        format!("{RESULT_ARTIFACT_JSON_MARKER}{value}")
    }

    /// The builder in scripts/lib/eslint-lint-result.ts must produce exactly
    /// this file for its specimen inputs (its test asserts so).
    const ESLINT_FIXTURE: &str = include_str!("fixtures/eslint_lint_result.json");

    #[test]
    fn compile_diagnostics_are_read_from_either_result_and_only_portable_sites_cross() {
        let fixture: serde_json::Value =
            serde_json::from_str(include_str!("fixtures/rustc_cascade.diagnostics.json")).unwrap();
        let mut expected: Vec<RustcDiagnostic> = serde_json::from_value(fixture.clone()).unwrap();
        let mut sent = fixture.as_array().unwrap().clone();
        let entry = |file: &str, line: u32, secondary: serde_json::Value| {
            serde_json::json!({
                "code": "E0425", "message": "m", "package": "cairn-core",
                "primary": {"file": file, "line": line, "label": null},
                "secondary": secondary,
            })
        };
        for file in ["/work/a.rs", "C:/work/a.rs", "os/../a.rs", "os\\a.rs"] {
            sent.push(entry(file, 1, serde_json::json!([])));
        }
        sent.push(entry("src-tauri/a.rs", 0, serde_json::json!([])));
        sent.push(serde_json::json!({"code": "E0425"}));
        // A machine path among the secondary sites drops that site alone.
        sent.push(entry(
            "src-tauri/a.rs",
            3,
            serde_json::json!([{"file": "/home/b/a.rs", "line": 2, "label": "x"}]),
        ));
        expected.push(RustcDiagnostic {
            code: Some("E0425".into()),
            message: "m".into(),
            package: Some("cairn-core".into()),
            primary: RustcSpan {
                file: "src-tauri/a.rs".into(),
                line: 3,
                label: None,
            },
            secondary: Vec::new(),
        });
        let test = |diagnostics: serde_json::Value| {
            serde_json::json!({"schemaVersion": 1, "parser": "nextest", "complete": false,
                "selection": "filtered", "tests": [], "undeclaredSkips": 0,
                "compileDiagnostics": diagnostics})
        };
        let lint = |diagnostics: serde_json::Value| {
            serde_json::json!({"schemaVersion": 1, "parser": "rust-lint", "complete": true,
                "selection": "unknown", "tests": [], "undeclaredSkips": 0,
                "failures": [{"name": "src-tauri/a.rs:3 E0425", "message": "m"}],
                "compileDiagnostics": diagnostics})
        };
        for (command, artifact) in [
            (
                "bun run test:rust",
                test as fn(serde_json::Value) -> serde_json::Value,
            ),
            ("bun run check:rust", lint),
        ] {
            let parse = |diagnostics: serde_json::Value| {
                parse_check_output(
                    command,
                    &format!("{}\n", result_line(&artifact(diagnostics).to_string())),
                )
                .unwrap()
            };
            let read = parse(serde_json::Value::Array(sent.clone()));
            assert_eq!(read.compile_diagnostics, expected, "{command}");
            let malformed = parse(serde_json::json!("not a list"));
            assert!(malformed.compile_diagnostics.is_empty());
            assert_eq!(
                (malformed.failed, malformed.complete),
                (read.failed, read.complete)
            );
        }
    }

    #[test]
    fn an_eslint_result_keeps_its_added_sites_its_tree_set_and_its_baseline() {
        let output = format!("$ bun run check:lint\n{}\n", result_line(ESLINT_FIXTURE));
        let parsed = parse_check_output("bun run check:lint", &output).unwrap();
        assert_eq!(parsed.parser, ESLINT_PARSER);
        assert!(parsed.complete && !parsed.is_test_runner() && !parsed.is_incomplete_lint());
        assert_eq!(parsed.failed, 1, "only the site the branch added gates");
        assert_eq!(
            parsed.failures[0].name,
            "src/components/settings/sections/ExecutionQueueSection.tsx:149 react-hooks/purity"
        );
        assert_eq!(parsed.lint_tree_findings().map(<[String]>::len), Some(2));
        let baseline = parsed
            .lint_findings
            .as_ref()
            .and_then(|findings| findings.baseline.as_ref())
            .expect("a branch verdict names the base it subtracted");
        assert_eq!(baseline.base, "main");
        assert_eq!(baseline.tree, "0f1e2d3c4b5a69788796a5b4c3d2e1f00f1e2d3c");
        assert_eq!((baseline.inherited, baseline.resolved), (Some(1), Some(0)));
        assert!(parsed
            .report
            .as_deref()
            .unwrap()
            .contains("inherited from main: 1"));

        // The stored document round-trips, so a later branch reads the set back.
        let stored = serde_json::to_string(&parsed).unwrap();
        assert!(stored.contains("\"lintFindings\""));
        let reread: ParsedCheckResult = serde_json::from_str(&stored).unwrap();
        assert_eq!(reread, parsed);
    }

    #[test]
    fn an_eslint_tree_set_past_the_cap_is_dropped_never_truncated() {
        let tree: Vec<String> = (0..=MAX_LINT_TREE_FINDINGS)
            .map(|index| format!("eslint|r|src/f{index}.ts|m"))
            .collect();
        let json = serde_json::json!({
            "schemaVersion": 1, "parser": "eslint", "complete": true, "failures": [],
            "lintFindings": { "tree": tree }
        })
        .to_string();
        let parsed = parse_check_output("bun run check:lint", &result_line(&json)).unwrap();
        assert!(parsed.lint_findings.is_some());
        assert_eq!(parsed.lint_tree_findings(), None);
    }

    #[test]
    fn an_eslint_run_without_a_baseline_is_unverified() {
        let json = r#"{"schemaVersion":1,"parser":"eslint","complete":true,"failures":[],"unverified":"no baseline for main tree 0f1e2d3c4b5a","lintFindings":{"tree":["eslint|r|f|m"]}}"#;
        let parsed = parse_check_output("bun run check:lint", &result_line(json)).unwrap();
        assert_eq!(
            parsed.lint_tree_findings(),
            Some(&["eslint|r|f|m".to_string()][..]),
            "an unverified branch run still records its tree's set"
        );
    }

    #[test]
    fn a_rust_lint_result_parses_whatever_the_command_is_spelled_like() {
        let output = format!(
            "    Checking cairn-core\nExit code: 1\n{}\n",
            result_line(RUST_LINT_FIXTURE)
        );
        let parsed = parse_check_output("bun run check:rust", &output).unwrap();
        assert_eq!(parsed.parser, RUST_LINT_PARSER);
        assert!(parsed.complete);
        assert!(!parsed.is_test_runner());
        assert!(!parsed.is_incomplete_lint());
        assert_eq!(
            (parsed.passed, parsed.failed, parsed.skipped),
            (0, 1, 0),
            "only the site the branch added gates"
        );
        let names: Vec<&str> = parsed.failures.iter().map(|f| f.name.as_str()).collect();
        assert_eq!(
            names,
            vec!["src-tauri/os/cairn-core/src/execution/checks_turn_end.rs:2811 clippy::cloned_ref_to_slice_refs"]
        );
        assert_eq!(
            parsed.failures[0].message.as_deref(),
            Some("this call to `clone` can be replaced with `std::slice::from_ref`")
        );
        let report = parsed.report.as_deref().unwrap();
        assert!(report.starts_with("❌ clippy: adds 1 clippy finding(s) over main @ 6de7c4d4aa11"));
        // A rust-lint row is a baseline as an eslint row is: it keeps its
        // tree's set and the base it subtracted.
        assert_eq!(parsed.lint_tree_findings().map(<[String]>::len), Some(2));
        let baseline = parsed
            .lint_findings
            .as_ref()
            .and_then(|findings| findings.baseline.as_ref())
            .expect("a branch verdict names the base it subtracted");
        assert_eq!((baseline.inherited, baseline.resolved), (Some(1), Some(1)));
    }

    #[test]
    fn a_report_excerpt_keeps_its_lead_and_drops_the_chatter_after_it() {
        let report = "❌ clippy: 1 finding(s) in files your diff changed (lint every file you touch)\n  b.rs:2  clippy::x";
        let stored = format!("infra reason\nEvidence:\nline\n\n{report}\n\nFinal output:\nchatter");
        assert_eq!(
            report_excerpt(report, &stored, 1_500),
            format!("infra reason\nEvidence:\nline\n\n{report}")
        );
        assert_eq!(report_excerpt(report, "unrelated tail", 1_500), report);
        assert_eq!(report_excerpt(report, &stored, 12), "infra reason");

        let mut parsed =
            parse_check_output("bun run check:rust", &result_line(RUST_LINT_FIXTURE)).unwrap();
        let excerpt = format_failure_excerpt(Some(&parsed), "chatter only");
        assert!(
            excerpt.starts_with("❌ clippy: adds 1 clippy finding(s) over main @ 6de7c4d4aa11"),
            "{excerpt}"
        );
        parsed.report = None;
        assert!(
            format_failure_excerpt(Some(&parsed), "chatter only").starts_with(
                "src-tauri/os/cairn-core/src/execution/checks_turn_end.rs:2811 clippy::"
            ),
            "without a report, the failure messages are the excerpt"
        );
    }

    #[test]
    fn a_rust_lint_result_that_cannot_vouch_for_completeness_is_incomplete() {
        for json in [
            r#"{"schemaVersion":1,"parser":"rust-lint","failures":[]}"#,
            r#"{"schemaVersion":1,"parser":"rust-lint","complete":false,"failures":[]}"#,
        ] {
            let parsed = parse_check_output("bun run check:rust", &result_line(json)).unwrap();
            assert!(!parsed.complete, "{json}");
            assert!(parsed.is_incomplete_lint(), "{json}");
            assert!(parsed.report.is_none());
        }
    }

    /// A strict whole-tree rust-lint run says `full`, and the stored row keeps
    /// it, which is what lets a landed batch's verdict be promoted as the suite.
    #[test]
    fn a_strict_rust_lint_result_stores_a_full_selection() {
        let json = r#"{"schemaVersion":1,"parser":"rust-lint","complete":true,"selection":"full","undeclaredSkips":0,"tests":[],"failures":[],"report":"ok"}"#;
        let parsed = parse_check_output("bun run check:rust", &result_line(json)).unwrap();
        assert_eq!(parsed.parser, RUST_LINT_PARSER);
        assert_eq!(parsed.selection, "full");
        let stored = serde_json::to_string(&parsed).unwrap();
        let reread: ParsedCheckResult = serde_json::from_str(&stored).unwrap();
        assert_eq!(reread.selection, "full");
    }

    #[test]
    fn rust_lint_messages_and_report_are_capped() {
        let json = serde_json::json!({
            "schemaVersion": 1,
            "parser": "rust-lint",
            "complete": true,
            "failures": [{ "name": "a.rs:1 clippy::x", "message": format!("{}\nsecond line", "m".repeat(500)) }],
            "report": "r".repeat(3_000),
        })
        .to_string();
        let parsed = parse_check_output("bun run check:rust", &result_line(&json)).unwrap();
        let message = parsed.failures[0].message.as_deref().unwrap();
        assert_eq!(message.chars().count(), MESSAGE_CHARS);
        assert!(!message.contains("second line"));
        assert_eq!(
            parsed.report.as_deref().unwrap().chars().count(),
            REPORT_CHARS
        );
    }

    #[test]
    fn an_unrecognized_result_file_falls_through_to_command_detection() {
        let jest = r#"{"schemaVersion":1,"parser":"jest","complete":true,"tests":[]}"#;
        let output = format!("{TSC_FIXTURE}\n{}", result_line(jest));
        let parsed = parse_check_output("bunx tsc --noEmit", &output).unwrap();
        assert_eq!(
            parsed.parser, "tsc",
            "a result from a parser this core does not know is not consulted"
        );
        assert_eq!(parsed.failed, 3);

        let unknown = r#"{"schemaVersion":1,"parser":"stylelint","failures":[]}"#;
        assert!(parse_check_output("bun run check:rust", &result_line(unknown)).is_none());
        let future = r#"{"schemaVersion":2,"parser":"rust-lint","failures":[]}"#;
        assert!(parse_check_output("bun run check:rust", &result_line(future)).is_none());
        let malformed = format!("{RESULT_ARTIFACT_JSON_MARKER}{{not-json");
        assert!(parse_check_output("bun run check:rust", &malformed).is_none());
    }

    #[test]
    fn a_row_stored_before_reports_existed_still_deserializes() {
        let stored = r#"{"parser":"tsc","passed":0,"failed":0,"skipped":0,"failures":[]}"#;
        let parsed: ParsedCheckResult = serde_json::from_str(stored).unwrap();
        assert_eq!(parsed.report, None);
        assert!(
            !serde_json::to_string(&parsed).unwrap().contains("report"),
            "an absent report is not written back as null"
        );
    }

    #[test]
    fn parses_nextest_summary_and_dedupes_fail_lines() {
        let r = parse_check_output("bun run test:rust:nextest", NEXTEST_FIXTURE).unwrap();
        assert_eq!(r.parser, "nextest");
        assert_eq!(r.passed, 2);
        assert_eq!(r.failed, 2);
        assert_eq!(r.skipped, 1);
        // The two FAIL lines appear twice each in the output but dedupe by name.
        assert_eq!(r.failures.len(), 2);
        assert_eq!(r.failures[0].name, "fixcrate tests::fails_panic");
        assert_eq!(r.failures[1].name, "fixcrate tests::fails_math");
        assert!(r.failures[0].message.is_none());
    }

    #[test]
    fn rust_parser_falls_back_to_cargo_test() {
        // No nextest Summary line ⇒ the cargo-test fallback parses libtest output,
        // and says so: it is not nextest's report.
        let r = parse_check_output("bun run test:rust:nextest", CARGO_TEST_FIXTURE).unwrap();
        assert_eq!(r.parser, CARGO_TEST_PARSER);
        assert!(r.is_test_runner());
        assert_eq!(r.passed, 2);
        assert_eq!(r.failed, 2);
        assert_eq!(r.skipped, 1);
        let names: Vec<&str> = r.failures.iter().map(|f| f.name.as_str()).collect();
        assert_eq!(names, vec!["tests::fails_panic", "tests::fails_math"]);
        // Every tallied test has its row, so the report is an enumeration.
        assert!(r.complete);
        let rows: Vec<(&str, &str)> = r
            .tests
            .iter()
            .map(|t| (t.id.as_str(), t.status.as_str()))
            .collect();
        assert_eq!(
            rows,
            [
                ("tests::ignored_one", "skipped"),
                ("tests::passes_one", "passed"),
                ("tests::fails_panic", "failed"),
                ("tests::fails_math", "failed"),
                ("tests::passes_two", "passed"),
            ]
        );
    }

    /// One test path in two binaries is two tests that ran. Each keeps a row,
    /// the repeat numbered by its occurrence, so the store's one-row-per-id key
    /// cannot fold them together. An `ignored, reason` row is a skip.
    #[test]
    fn one_test_path_in_two_libtest_binaries_keeps_both_rows() {
        let output = "\
running 1 test
test tests::it_works ... ok

test result: ok. 1 passed; 0 failed; 0 ignored; 0 measured; 0 filtered out

running 3 tests
test tests::it_works ... ok
test tests::needs_network ... ignored, needs a network
test src/lib.rs - item (line 3) ... ok

test result: ok. 2 passed; 0 failed; 1 ignored; 0 measured; 0 filtered out";
        let parsed = parse_check_output("cargo test --workspace", output).unwrap();
        assert!(parsed.complete);
        let ids: Vec<&str> = parsed.tests.iter().map(|t| t.id.as_str()).collect();
        assert_eq!(
            ids,
            [
                "tests::it_works",
                "tests::it_works (#2)",
                "tests::needs_network",
                "src/lib.rs - item (line 3)",
            ]
        );
        assert_eq!(parsed.tests[2].status, "skipped");
    }

    /// A libtest report whose rows were lost from the capture keeps its tally
    /// and keeps no partial enumeration, and its ingestion says how many
    /// tallied tests have no row.
    #[test]
    fn a_cargo_tally_without_its_rows_says_what_it_did_not_enumerate() {
        let output = "test result: ok. 228 passed; 1 failed; 0 ignored; 0 measured; 0 filtered out";
        let parsed = parse_check_output("cargo test", output).unwrap();
        assert!(!parsed.complete);
        assert!(parsed.tests.is_empty());
        let ingestion = parsed.ingestion.unwrap();
        assert_eq!((ingestion.kept, ingestion.unenumerated), (0, 229));
    }

    /// nextest's human report at its default status level: a PASS or FAIL line
    /// per test, retries as `TRY n` lines, then the Summary, after which the
    /// failures are repeated and must not become second attempts.
    const NEXTEST_HUMAN_FIXTURE: &str = "\
    Starting 4 tests across 2 binaries
        PASS [   0.004s] ( 1/4) fixcrate tests::passes
  TRY 1 FAIL [   0.010s] ( 2/4) fixcrate tests::flaky
  RETRY 2/2 [         ] ( 2/4) fixcrate tests::flaky
  TRY 2 PASS [   0.009s] ( 2/4) fixcrate tests::flaky
        FAIL [   0.088s] ( 3/4) fixcrate tests::fails
        PASS [   0.002s] ( 4/4) fixcrate::bin/tool cli::works
     Summary [   0.093s] 4 tests run: 3 passed (1 flaky), 1 failed, 0 skipped
        FAIL [   0.088s] ( 3/4) fixcrate tests::fails
error: test run failed";

    #[test]
    fn a_nextest_human_report_enumerates_its_rows_when_the_summary_witnesses_them() {
        let parsed = parse_check_output("cargo nextest run", NEXTEST_HUMAN_FIXTURE).unwrap();
        assert_eq!(parsed.parser, "nextest");
        assert!(parsed.complete);
        assert_eq!((parsed.passed, parsed.failed, parsed.skipped), (3, 1, 0));
        let rows: Vec<(&str, &str, u32, bool)> = parsed
            .tests
            .iter()
            .map(|t| (t.id.as_str(), t.status.as_str(), t.attempts, t.flaky))
            .collect();
        assert_eq!(
            rows,
            [
                ("fixcrate tests::passes", "passed", 1, false),
                ("fixcrate tests::flaky", "passed", 2, true),
                ("fixcrate tests::fails", "failed", 1, false),
                ("fixcrate::bin/tool cli::works", "passed", 1, false),
            ]
        );
        // The padded progress counter (`( 3/4)`) still names the failure.
        let failing: Vec<&str> = parsed.failures.iter().map(|f| f.name.as_str()).collect();
        assert_eq!(failing, ["fixcrate tests::fails"]);
        assert_eq!(
            extract_running_tests("        SLOW [>  60.000s] ( 2/40) fixcrate tests::slow"),
            ["fixcrate tests::slow"]
        );

        // A skip has no line at the default status level: nothing enumerates.
        let skipped = NEXTEST_HUMAN_FIXTURE.replace("0 skipped", "1 skipped");
        let parsed = parse_check_output("cargo nextest run", &skipped).unwrap();
        assert!(!parsed.complete);
        assert!(parsed.tests.is_empty());
        assert_eq!(parsed.ingestion.unwrap().unenumerated, 5);
    }

    /// Specimens a282f65d / dbec1123: `test.each` cases whose title has no
    /// placeholder print one title per case. Each is a test that ran.
    #[test]
    fn bun_cases_sharing_one_title_keep_a_row_each() {
        let output = "\
scripts/auth-seed-dev-lib.test.ts:
(pass) development auth seed guards > rejects unsafe configuration [0.10ms]
(pass) development auth seed guards > rejects unsafe configuration [0.05ms]
(pass) development auth seed guards > rejects unsafe configuration [0.04ms]

 3 pass
 0 fail
Ran 3 tests across 1 file. [5.00ms]";
        let parsed = parse_check_output("bun run test:api", output).unwrap();
        assert!(parsed.complete);
        let ids: Vec<&str> = parsed.tests.iter().map(|t| t.id.as_str()).collect();
        let title = "scripts/auth-seed-dev-lib.test.ts > development auth seed guards > rejects unsafe configuration";
        assert_eq!(
            ids,
            [
                title.to_string(),
                format!("{title} (#2)"),
                format!("{title} (#3)")
            ]
        );
    }

    #[test]
    fn a_claimed_identity_never_collides_with_a_literal_title() {
        let mut identities = PrintedIdentities::default();
        let claimed: Vec<String> = ["t", "t (#2)", "t", "t"]
            .into_iter()
            .map(|title| identities.claim(title.to_string()))
            .collect();
        assert_eq!(claimed, ["t", "t (#2)", "t (#3)", "t (#4)"]);
    }

    #[test]
    fn cargo_test_collects_failure_summaries_across_binaries_and_dedupes() {
        let output = "\
running 1 test

failures:

---- alpha::breaks stdout ----
    panic output that is not a test name

failures:
    alpha::breaks

test result: FAILED. 0 passed; 1 failed; 0 ignored; 0 measured; 0 filtered out

running 2 tests
test alpha::breaks ... FAILED
test beta::also_breaks ... FAILED

failures:
    alpha::breaks
    beta::also_breaks

test result: FAILED. 0 passed; 2 failed; 0 ignored; 0 measured; 0 filtered out

running 1 test

failures:
    src/lib.rs - module::item (line 42)

test result: FAILED. 0 passed; 1 failed; 0 ignored; 0 measured; 0 filtered out";
        let parsed = parse_check_output("cargo test --workspace", output).unwrap();
        let names: Vec<&str> = parsed.failures.iter().map(|f| f.name.as_str()).collect();
        assert_eq!(
            names,
            vec![
                "alpha::breaks",
                "beta::also_breaks",
                "src/lib.rs - module::item (line 42)",
            ]
        );
        assert_eq!(parsed.failed, 4);
    }

    #[test]
    fn unrecognized_rust_output_degrades_to_none() {
        assert!(
            parse_check_output("bun run test:rust:nextest", "error: could not compile").is_none()
        );
    }

    /// Specimen 59dbccd5: cairn-core emitted one `error[E0425]` and 32
    /// warnings; the end-anchored tail kept the warnings and the `could not
    /// compile … due to 1 previous error` footer but not the error, and a
    /// builder read the last warning as the cause.
    #[test]
    fn a_truncated_tail_keeps_the_first_error_and_its_location() {
        let mut output = String::from(
            "   Compiling cairn-core v0.1.0\nerror[E0425]: cannot find value `turn_id` in this scope\n   --> os/cairn-core/src/execution/checks_main.rs:612:9\n    |\n612 |         turn_id,\n    |         ^^^^^^^ not found in this scope\n\n",
        );
        for n in 0..32 {
            output.push_str(&format!(
                "warning: unused variable: `scratch_{n}`\n   --> os/cairn-core/src/lib.rs:{n}:9\n    |\n    = note: `#[warn(unused_variables)]` on by default\n\n"
            ));
        }
        output.push_str(
            "error: could not compile `cairn-core` (lib) due to 1 previous error; 32 warnings emitted\n",
        );
        assert!(
            !tail_chars(&output, 1_500).contains("error[E0425]"),
            "the plain tail loses the error, which is the defect"
        );
        let excerpt = anchored_tail(&output, 1_500);
        assert!(excerpt.chars().count() <= 1_500, "{excerpt}");
        assert!(
            excerpt.starts_with(
                "error[E0425]: cannot find value `turn_id` in this scope\n   --> os/cairn-core/src/execution/checks_main.rs:612:9\n    |\n612 |         turn_id,\n    |         ^^^^^^^ not found in this scope\n…\n"
            ),
            "{excerpt}"
        );
        assert!(
            excerpt.ends_with("due to 1 previous error; 32 warnings emitted\n"),
            "{excerpt}"
        );

        // An untruncated output, a window that already holds the error, and an
        // output with no error are plain tails.
        assert_eq!(anchored_tail(&output, 100_000), output);
        let late = format!("{}error[E0308]: mismatched types\n", "noise\n".repeat(400));
        assert_eq!(anchored_tail(&late, 300), tail_chars(&late, 300));
        let quiet = "warning: unused\n".repeat(400);
        assert_eq!(anchored_tail(&quiet, 300), tail_chars(&quiet, 300));
    }

    /// One TIMEOUT line per deferral, as nextest reprints them after a fast-tier
    /// pass's Summary (specimen c505b3fe deferred 1,029).
    fn timeout_lines(count: usize) -> String {
        (0..count)
            .map(|n| {
                format!(
                    "     TIMEOUT [   1.002s] ({n:>5}/13327) cairn-vcs jj::tests::deferred_{n}\n"
                )
            })
            .collect()
    }

    /// Every rust-tests fast-tier row on the ledger lost nextest's Summary:
    /// the global pass's deferral list fills the window behind it.
    #[test]
    fn a_deferral_heavy_tail_keeps_every_nextest_summary() {
        let output = format!(
            "ℹ️  fast tier, local pass (no budget): cargo nextest run -p cairn-core\n\nstderr:\n\
             \x1b[1;32m     Summary\x1b[0m [  63.900s] 412 tests run: 412 passed, 0 skipped\n\
             {}     Summary [   5.400s] 3 tests run: 3 passed, 0 skipped\n\
             {}     Summary [ 312.004s] 9811 tests run: 8782 passed, 1029 timed out, 41 skipped\n\
             {}error: test run failed\nerror: script \"test:rust:tiered\" exited with code 100\n\n\nExit code: 100",
            "        PASS [   0.004s] crate::passes\n".repeat(200),
            "        PASS [   0.004s] crate::passes\n".repeat(200),
            timeout_lines(1_029),
        );
        assert!(
            !tail_chars(&output, 4_000).contains("Summary"),
            "the plain tail loses every Summary, which is the defect"
        );
        let excerpt = anchored_tail(&output, 4_000);
        assert!(excerpt.chars().count() <= 4_000, "{excerpt}");
        assert!(
            excerpt.starts_with(
                "\x1b[1;32m     Summary\x1b[0m [  63.900s] 412 tests run: 412 passed, 0 skipped\n…\n     Summary [   5.400s] 3 tests run"
            ),
            "{excerpt}"
        );
        assert!(
            excerpt.contains("     Summary [ 312.004s] 9811 tests run: 8782 passed, 1029 timed out, 41 skipped\n…\n"),
            "{excerpt}"
        );
        assert!(excerpt.ends_with("Exit code: 100"), "{excerpt}");

        // A build error and a Summary both above the window lead in output order.
        let both = format!(
            "error[E0425]: cannot find value `x`\n   --> os/cairn-core/src/lib.rs:1:1\n\n{}     Summary [   1.000s] 1 test run: 1 passed\n{}",
            "noise\n".repeat(400),
            timeout_lines(100),
        );
        let excerpt = anchored_tail(&both, 2_000);
        assert!(
            excerpt.starts_with(
                "error[E0425]: cannot find value `x`\n   --> os/cairn-core/src/lib.rs:1:1\n…\n     Summary [   1.000s] 1 test run: 1 passed\n…\n"
            ),
            "{excerpt}"
        );
        assert!(excerpt.chars().count() <= 2_000);
    }

    /// libtest's failure block on stdout, then more than the window of cargo's
    /// progress on stderr: a plain tail keeps only `error: test failed`.
    #[test]
    fn a_short_stream_survives_any_amount_of_chatter_on_the_other() {
        let failures = "failures:\n\n---- claude_session_resumes stdout ----\n\
            thread 'claude_session_resumes' panicked at tests/sessions.rs:120:5:\n\
            assertion failed: resumed\n\nfailures:\n    claude_session_resumes\n\n\
            test result: FAILED. 7 passed; 1 failed; 0 ignored";
        let chatter: String = (0..400)
            .map(|n| format!("   Compiling crate-{n} v0.1.0\n"))
            .collect();
        let body = format!(
            "{failures}{STDERR_SECTION}{chatter}error: test failed, to rerun pass `--test sessions`\n\nExit code: 1"
        );
        assert!(!tail_chars(&body, 4_000).contains("panicked"));
        let kept = stream_tail(&body, 4_000);
        assert!(kept.chars().count() <= 4_000, "{kept}");
        assert!(kept.starts_with(failures), "{kept}");
        assert!(kept.contains("\n\nstderr:\n…\n"), "{kept}");
        assert!(
            kept.ends_with("`--test sessions`\n\nExit code: 1"),
            "{kept}"
        );

        // Both streams long: each keeps its own tail, stdout's under the mark.
        let long_stdout = format!("{}{failures}", "running 1 test\n".repeat(400));
        let body =
            format!("{long_stdout}{STDERR_SECTION}{chatter}error: test failed\n\nExit code: 1");
        let kept = stream_tail(&body, 4_000);
        assert!(kept.chars().count() <= 4_000, "{kept}");
        assert!(kept.starts_with("…\n"), "{kept}");
        assert!(
            kept.contains(&format!("{failures}{STDERR_SECTION}…\n")),
            "{kept}"
        );
        assert!(
            kept.ends_with("error: test failed\n\nExit code: 1"),
            "{kept}"
        );

        // A body that fits, or has no stderr section, is what it was.
        let short = format!("ok{STDERR_SECTION}warn");
        assert_eq!(stream_tail(&short, 4_000), short);
        assert_eq!(stream_tail(&chatter, 300), anchored_tail(&chatter, 300));
    }

    #[test]
    fn compile_blocked_tail_keeps_diagnostic_and_abbreviates_commands() {
        let diagnostic = concat!(
            "error: future cannot be sent between threads safely\n",
            "   --> os/cairn-core/src/pr_data/actions/merge.rs:949:13\n",
            "    |\n",
            "949 |     spawn(async move { merge().await });\n",
            "    |             ^^^^^^^^^^^^^^^^^^^^^^^^^ future is not Send\n",
            "note: value is held across an await\n",
            "   --> os/cairn-core/src/pr_data/actions/merge.rs:960:9\n",
            "    |\n",
            "958 |     let guard = state.lock();\n",
            "    |         ----- has type MutexGuard which is not Send\n",
            "960 |     merge().await;\n",
            "    |             ^^^^^ await occurs here with guard still live\n",
            "    = note: required by a bound in spawn\n",
            "help: drop the guard before awaiting\n",
            "    = help: move the lock into a separate scope\n",
        );
        let body = format!(
            "nextest filter: {}\n{STDERR_SECTION}{}{diagnostic}\n{}cargo test --no-run --message-format json-render-diagnostics {} exited with code 101\nerror: script \"test:rust\" exited with code 101\n\nExit code: 101",
            "binary_id(cairn-core) & test(merge) | ".repeat(100),
            "   Compiling dependency v0.1.0\n".repeat(200),
            "warning: unrelated warning\n\n".repeat(100),
            "--package cairn-core --features test-utils ".repeat(60),
        );
        let kept = stream_tail(&body, 4_000);
        assert!(kept.chars().count() <= 4_000, "{kept}");
        assert!(kept.contains(diagnostic.trim_end()), "{kept}");
        assert!(kept.contains("cargo test --no-run"), "{kept}");
        assert!(kept.contains("exited with code 101"), "{kept}");
        assert!(kept.ends_with("Exit code: 101"), "{kept}");
        for boundary in [
            "\n",
            "warning: next diagnostic\n",
            "error[E0308]: next error\n",
        ] {
            let text = format!("{diagnostic}{boundary}unrelated\n");
            assert_eq!(first_error_span(&text), Some((0, diagnostic.len())));
        }
        let oversized = format!(
            "{diagnostic}{}\n\n{}Exit code: 101",
            "    = note: more detail\n".repeat(200),
            "warning: unrelated\n".repeat(100),
        );
        let truncated = anchored_tail(&oversized, 1_000);
        assert!(truncated.starts_with(&head_chars(diagnostic, 500)));
        assert!(truncated.ends_with("Exit code: 101"));
        assert!(truncated.chars().count() <= 1_000);
        let unicode = format!("{} exited with code 101\n", "界".repeat(1_000));
        let shortened = abbreviated_lines(&unicode);
        assert_eq!(shortened.trim_end().chars().count(), 200);
        assert!(shortened.starts_with("界"));
        assert!(shortened.ends_with(" exited with code 101\n"));
        assert!(
            kept.lines().all(|line| line.chars().count() <= 200),
            "{kept}"
        );
    }

    #[test]
    fn lane_phases_parse_from_the_result_file_and_implausible_ones_are_dropped() {
        let with = |phases: &str| {
            format!(
                r#"{RESULT_ARTIFACT_JSON_MARKER}{{"schemaVersion":1,"parser":"nextest","complete":true,"selection":"full","undeclaredSkips":0,"tests":[],"phases":{phases}}}"#
            )
        };
        let phases = r#"{"origin":"executor","setupMs":12000,"compileMs":408000,"testMs":149735,"doctestMs":0,"publishMs":1479,"compiledUnits":1,"passes":[{"name":"full","wallMs":557735,"compileMs":408000,"testMs":149735,"compiledUnits":1,"compiledCrates":["cairn-core"],"summaryMs":144635}]}"#;
        let parsed = parse_check_output("bun run test:rust:full", &with(phases)).unwrap();
        let measured = parsed
            .phases
            .as_ref()
            .expect("the runner's phases are kept");
        assert_eq!(
            (
                measured.setup_ms,
                measured.compile_ms,
                measured.test_ms,
                measured.publish_ms
            ),
            (12_000, 408_000, 149_735, 1_479)
        );
        assert_eq!(measured.passes[0].summary_ms, Some(144_635));
        assert_eq!(measured.passes[0].compiled_crates, vec!["cairn-core"]);
        // They ride into the stored result and back.
        let stored = serde_json::to_string(&parsed).unwrap();
        let back: ParsedCheckResult = serde_json::from_str(&stored).unwrap();
        assert_eq!(back.phases, parsed.phases);

        for bad in [
            r#"{"origin":"guess","setupMs":1,"compileMs":1,"testMs":1,"publishMs":1}"#,
            r#"{"origin":"process","setupMs":-1,"compileMs":1,"testMs":1,"publishMs":1}"#,
            r#"{"origin":"process","setupMs":18446744073709551615,"compileMs":1,"testMs":1,"publishMs":1}"#,
            r#""twelve minutes""#,
            r#"{"origin":"process","setupMs":1,"compileMs":1,"testMs":1,"publishMs":1,"passes":[{"name":"local","wallMs":1,"compileMs":1,"testMs":0,"compiledCrates":["cairn-core (/cell)"]}]}"#,
        ] {
            let parsed = parse_check_output("bun run test:rust", &with(bad)).unwrap();
            assert_eq!(parsed.phases, None, "{bad}");
            assert!(parsed.complete, "the rest of the result still parses");
        }
    }

    /// rust-lint's clippy pass reports its compile like rust-tests does, so a
    /// lint row carries `phase_compile_ms` and `compiled_units` too.
    #[test]
    fn a_lint_result_keeps_its_clippy_phases() {
        let phases = r#"{"origin":"executor","setupMs":9000,"compileMs":75900,"testMs":40,"doctestMs":0,"publishMs":300,"compiledUnits":6,"passes":[{"name":"clippy","wallMs":75940,"compileMs":75900,"testMs":40,"compiledUnits":6,"localUnits":6,"compiledCrates":["cairn-core","cairn-exec"]}]}"#;
        let output = format!(
            r#"{RESULT_ARTIFACT_JSON_MARKER}{{"schemaVersion":1,"parser":"rust-lint","complete":true,"selection":"unknown","undeclaredSkips":0,"tests":[],"failures":[],"report":"ok","phases":{phases}}}"#
        );
        let parsed = parse_check_output("bun run check:rust", &output).unwrap();
        assert_eq!(parsed.parser, "rust-lint");
        let measured = parsed.phases.expect("the lint's phases are kept");
        assert_eq!(
            (measured.compile_ms, measured.compiled_units),
            (75_900, Some(6))
        );
        assert_eq!(measured.passes[0].name, "clippy");
        assert_eq!(measured.passes[0].local_units, Some(6));
    }

    #[test]
    fn excerpt_prefers_messages_then_raw_tail() {
        // vitest/tsc: composed name: message lines.
        let with_msgs = ParsedCheckResult {
            schema_version: 1,
            complete: false,
            selection: "unknown".to_string(),
            tests: vec![],
            undeclared_skips: 0,
            parser: "vitest".to_string(),
            passed: 0,
            failed: 1,
            skipped: 0,
            suite_failures: 0,
            phases: None,
            deferred: 0,
            report: None,
            failures: vec![CheckFailure {
                name: "suite test".to_string(),
                message: Some("AssertionError: boom".to_string()),
            }],
            unverified: None,
            lint_findings: None,
            compile_diagnostics: Vec::new(),
            plan_audit: None,
            accounting: None,
            ingestion: None,
        };
        let e = format_failure_excerpt(Some(&with_msgs), "RAW TAIL");
        assert_eq!(e, "suite test: AssertionError: boom");

        // nextest (no messages): raw tail.
        let no_msgs = ParsedCheckResult {
            schema_version: 1,
            complete: false,
            selection: "unknown".to_string(),
            tests: vec![],
            undeclared_skips: 0,
            parser: "nextest".to_string(),
            passed: 0,
            failed: 1,
            skipped: 0,
            suite_failures: 0,
            phases: None,
            deferred: 0,
            report: None,
            failures: vec![CheckFailure {
                name: "crate test::x".to_string(),
                message: None,
            }],
            unverified: None,
            lint_findings: None,
            compile_diagnostics: Vec::new(),
            plan_audit: None,
            accounting: None,
            ingestion: None,
        };
        assert_eq!(
            format_failure_excerpt(Some(&no_msgs), "panic at src/lib.rs"),
            "panic at src/lib.rs"
        );

        // degraded parse (None): raw tail.
        assert_eq!(
            format_failure_excerpt(None, "exit 101 tail"),
            "exit 101 tail"
        );
    }

    // `bun run test:api` as the executor composes it: bun writes its whole
    // report to stderr. Rows, a recap that repeats the skip without its file,
    // then the tallies and the `Ran` line.
    const BUN_PASS_FIXTURE: &str = "\
stderr:
$ cd api && bun test --isolate
bun test v1.3.13 (bf2e2cec)

src/routes/sync.test.ts:
{\"msg\":\"sync-enable seed failed\",\"teamId\":\"org1\",\"error\":\"Error: db down\"}
(pass) POST /sync-enable > seed failure (DB error) → 500 [1.00ms]
(pass) POST /object-grants > non-member is denied before minting [1.00ms]
(skip) teams sync broker ↔ real tursodb (/v2/pipeline) > serves a read-only SELECT

src/routes/relay-query.test.ts:
(pass) relay payload byte measurement compiles for PostgreSQL [84.00ms]

1 tests skipped:
(skip) teams sync broker ↔ real tursodb (/v2/pipeline) > serves a read-only SELECT

 3 pass
 1 skip
 0 fail
 9 expect() calls
Ran 4 tests across 2 files. [6.53s]
";

    // A red: the failing test's error precedes its row, an error thrown between
    // tests is tallied as `errors`, and the failed recap repeats the row.
    const BUN_RED_FIXTURE: &str = "\
stderr:
src/auth.test.ts:
(pass) bearer > accepts its own token [0.20ms]
1 | test(\"refuses another token\", () => {
2 |   expect(verify(other)).toBe(false);
                            ^
error: expect(received).toBe(expected)

Expected: false
Received: true

      at <anonymous> (/slot/api/src/auth.test.ts:2:25)
(fail) bearer > refuses another token [0.48ms]

# Unhandled error between tests
-------------------------------
error: socket closed
-------------------------------


1 tests failed:
(fail) bearer > refuses another token [0.48ms]

 1 pass
 1 fail
 1 error
 3 expect() calls
Ran 2 tests across 1 file. [1.20s]
error: script \"test:api\" exited with code 1

Exit code: 1";

    #[test]
    fn a_bun_test_run_is_a_complete_per_test_enumeration() {
        let parsed = parse_check_output("bun run test:api", BUN_PASS_FIXTURE).unwrap();
        assert_eq!(parsed.parser, BUN_TEST_PARSER);
        assert!(parsed.is_test_runner());
        assert!(parsed.complete, "every tallied test has its row");
        assert_eq!((parsed.passed, parsed.failed, parsed.skipped), (3, 0, 1));
        assert_eq!(parsed.suite_failures, 0);
        let ids: Vec<&str> = parsed.tests.iter().map(|test| test.id.as_str()).collect();
        assert_eq!(
            ids,
            [
                "src/routes/sync.test.ts > POST /sync-enable > seed failure (DB error) → 500",
                "src/routes/sync.test.ts > POST /object-grants > non-member is denied before minting",
                "src/routes/sync.test.ts > teams sync broker ↔ real tursodb (/v2/pipeline) > serves a read-only SELECT",
                "src/routes/relay-query.test.ts > relay payload byte measurement compiles for PostgreSQL",
            ],
            "the recap's file-less repeat is not a second row"
        );
        assert_eq!(parsed.tests[3].duration_ms, Some(84));
        assert_eq!(
            crate::execution::checks_status::verdict_evidence(true, Some(&parsed)),
            crate::execution::checks_status::VerdictEvidence::Verified
        );
        // The command names `bun test` itself: the same parse.
        assert_eq!(
            parse_check_output("cd api && bun test --isolate", BUN_PASS_FIXTURE),
            Some(parsed)
        );
    }

    #[test]
    fn a_red_bun_run_names_its_failure_with_the_error_above_it() {
        let parsed = parse_check_output("bun run test:api", BUN_RED_FIXTURE).unwrap();
        assert!(parsed.complete);
        assert_eq!((parsed.passed, parsed.failed, parsed.skipped), (1, 1, 0));
        assert_eq!(parsed.suite_failures, 1, "an error between tests");
        assert_eq!(
            parsed.failures,
            vec![CheckFailure {
                name: "src/auth.test.ts > bearer > refuses another token".to_string(),
                message: Some("expect(received).toBe(expected)".to_string()),
            }]
        );
        assert_eq!(
            parsed.tests[1].failure_message.as_deref(),
            Some("expect(received).toBe(expected)")
        );
    }

    /// The stored tail of ledger observation 948e2911 (an `api` red): the
    /// tallies survived the capture but most rows did not, so the counts are
    /// read and the enumeration is not claimed.
    #[test]
    fn a_bun_tail_that_lost_its_rows_keeps_the_counts_but_not_completeness() {
        let tail = "rejects when membership is revoked [0.28ms]
(pass) POST /refresh > rejects missing Authorization header [0.07ms]
(pass) DELETE /device/:deviceId > deletes device and returns deactivated id [0.14ms]

17 tests skipped:
(skip) teams sync broker ↔ real tursodb (/v2/pipeline) > serves an arbitrary read-only SELECT through the broker
(skip) approval state machine on migrated PostgreSQL > concurrent claims consume one approval exactly once


8 tests failed:
(fail) bearer > refuses another token [0.48ms]

 575 pass
 17 skip
 8 fail
 10 errors
 1326 expect() calls
Ran 600 tests across 58 files. [5.72s]
error: script \"test:api\" exited with code 1


Exit code: 1";
        let parsed = parse_check_output("bun run test:api", tail).unwrap();
        assert_eq!(parsed.parser, BUN_TEST_PARSER);
        assert_eq!((parsed.passed, parsed.failed, parsed.skipped), (575, 8, 17));
        assert_eq!(parsed.suite_failures, 10);
        assert!(!parsed.complete);
        assert!(parsed.tests.is_empty(), "no partial enumeration is stored");
    }

    #[test]
    fn output_without_a_runner_summary_is_still_unparsed() {
        assert!(parse_check_output("bun run check:dead", "no dead code\n").is_none());
        assert!(parse_check_output("bun run test:api", " 3 pass\n 0 fail\n").is_none());
    }

    #[test]
    fn a_vitest_result_file_is_a_per_test_result_for_any_command() {
        let json = r#"{"schemaVersion":1,"parser":"vitest","complete":true,"selection":"filtered","undeclaredSkips":0,"tests":[{"id":"src/a.test.ts > a > works","status":"passed","durationMs":3,"attempts":1,"retried":false,"flaky":false},{"id":"src/a.test.ts > a > breaks","status":"failed","attempts":1,"retried":false,"flaky":false,"failureMessage":"AssertionError: expected 1 to be 2\n    at a.test.ts:4"}]}"#;
        let output = format!("ok\n\nstderr:\nnoise\n{}", result_line(json));
        let parsed = parse_check_output("bun run test:frontend:scoped", &output).unwrap();
        assert_eq!(parsed.parser, "vitest");
        assert!(parsed.complete);
        assert_eq!(parsed.selection, "filtered");
        assert_eq!((parsed.passed, parsed.failed), (1, 1));
        assert_eq!(
            parsed.failures,
            vec![CheckFailure {
                name: "src/a.test.ts > a > breaks".to_string(),
                message: Some("AssertionError: expected 1 to be 2".to_string()),
            }]
        );
    }

    // Two vitest processes' verbose reports, as a sharded run prints them.
    const VITEST_VERBOSE_FIXTURE: &str = "\
 RUN  v4.0.17 /slot

 ✓ scripts/lib/a.test.ts > scan > reads an uncolored FAIL line 0ms
 × scripts/lib/a.test.ts > scan > breaks 2ms
   → expected 1 to be 2
 ↓ scripts/lib/a.test.ts > scan > later

 Test Files  1 failed (1)
      Tests  1 failed | 1 passed | 1 skipped (3)
   Start at  14:20:34
   Duration  569ms (transform 35ms, setup 167ms)

 ✓ src/b.test.ts > b > works 1ms

 Test Files  1 passed (1)
      Tests  1 passed (1)
";

    #[test]
    fn a_verbose_vitest_report_without_json_is_a_complete_enumeration() {
        let parsed = parse_check_output("bunx vitest run", VITEST_VERBOSE_FIXTURE).unwrap();
        assert_eq!(parsed.parser, "vitest");
        assert!(parsed.complete);
        assert_eq!((parsed.passed, parsed.failed, parsed.skipped), (2, 1, 1));
        assert_eq!(parsed.tests.len(), 4);
        assert_eq!(
            parsed.failures,
            vec![CheckFailure {
                name: "scripts/lib/a.test.ts > scan > breaks".to_string(),
                message: Some("expected 1 to be 2".to_string()),
            }]
        );
        // A package script that runs vitest is read from the same summary.
        assert_eq!(
            parse_check_output("npm test", VITEST_VERBOSE_FIXTURE),
            Some(parsed)
        );
    }

    #[test]
    fn the_default_vitest_reporter_yields_counts_but_no_enumeration() {
        let output = " ✓ src/b.test.ts (11 tests) 5ms\n\n Test Files  1 passed (1)\n      Tests  11 passed (11)\n";
        let parsed = parse_check_output("bunx vitest run", output).unwrap();
        assert_eq!(parsed.passed, 11);
        assert!(!parsed.complete, "a per-file line is not a test row");
        assert!(parsed.tests.is_empty());
        // Specimen triome 14accab2: the tally with no row is said, so no reader
        // takes the eleven for rows the store lost.
        let ingestion = parsed.ingestion.unwrap();
        assert_eq!(
            (ingestion.received, ingestion.kept, ingestion.unenumerated),
            (0, 0, 11)
        );
    }

    #[test]
    fn a_report_row_is_recognized_by_the_test_identity_it_carries() {
        use ReportedTest::{Failed, NotFailed};
        for (line, expected) in [
            // Vitest verbose, colored and with a project label, as a check captures it.
            (
                " \x1b[32m✓\x1b[39m \x1b[30m\x1b[46m scripts \x1b[49m\x1b[39m scripts/lib/a.test.ts\x1b[2m > \x1b[22mscan\x1b[2m > \x1b[22mfailed to fill whole buffer\x1b[32m 0\x1b[2mms\x1b[22m\x1b[39m",
                Some(NotFailed),
            ),
            (" × src/a.test.ts > scan > breaks 2ms", Some(Failed)),
            (" ↓ src/a.test.ts > scan > later", Some(NotFailed)),
            (
                " FAIL   scripts  scripts/field-guide.test.ts > field guide > keeps generated outputs current",
                Some(Failed),
            ),
            ("   FAIL  src/a.test.tsx > suite > name", Some(Failed)),
            // bun
            ("(pass) api > accepts a token [0.48ms]", Some(NotFailed)),
            ("(fail) api > rejects a stale token [0.20ms]", Some(Failed)),
            ("✗ api > rejects a stale token [0.20ms]", Some(Failed)),
            // nextest
            ("        PASS [   0.010s] cairn-core execution::tests::ok", Some(NotFailed)),
            ("  TRY 1 FAIL [   0.010s] cairn-core execution::tests::flaky", Some(NotFailed)),
            ("        FAIL [   0.088s] (3/4) cairn-core execution::tests::breaks", Some(Failed)),
            ("     TIMEOUT [ 120.000s] cairn-core execution::tests::hangs", Some(Failed)),
            // libtest
            ("test execution::tests::ok ... ok", Some(NotFailed)),
            ("test execution::tests::breaks ... FAILED", Some(Failed)),
            // Not rows: a script's verdict glyph, diagnostics, summaries.
            ("✗ 3 call(s) take the host's default branch:", None),
            ("✓ typecheck: 9 workspace(s) clean", None),
            ("Failed to send data to or receive data from server", None),
            ("        Summary [   2.104s] 17 tests run: 17 passed, 0 skipped", None),
            ("test result: FAILED. 1 passed; 1 failed; 0 ignored", None),
            (" ✓ src/b.test.ts (11 tests) 5ms", None),
        ] {
            assert_eq!(reported_test(line), expected, "{line}");
        }
    }

    #[test]
    fn every_test_runner_parser_is_one_list() {
        assert!(is_test_runner_command("cd api && bun test"));
        assert!(is_test_runner_command("bun run test:rust"));
        assert!(is_test_runner_command("bun run test:frontend"));
        assert!(!is_test_runner_command("bunx tsc --noEmit"));
        assert!(!is_test_runner_command(
            "cargo check --manifest-path src-tauri/Cargo.toml --workspace --all-targets"
        ));
    }
}
