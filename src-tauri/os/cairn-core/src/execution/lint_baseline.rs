//! The base finding sets a branch's lint lanes subtract (cairn/5851, tenet 1515).
//!
//! A whole-tree lint is the right verdict for main and the wrong one for a
//! branch: while main carries a finding, every branch cut from it is red before
//! its builder writes a line, so a finding the branch adds never changes the
//! glyph. So on a branch each lint lane's script (`scripts/check-lint.ts` for
//! eslint, `scripts/check-rust.ts` for clippy) judges only what the branch adds
//! over its merge base, and this module hands it the merge base's findings.
//!
//! They come from the store, not from a second lint in the cell. Every lint
//! result records its tree's whole finding set (`lintFindings.tree` in
//! `target_results_json`), so the main cadence's row over a main tip, or any
//! other lane's row of the same check over a tree with the same lint inputs, is
//! that tree's baseline. Each check reads only rows recorded under its own name
//! and written by its own parser ([`BASE_SUBTRACTING_CHECKS`]), so a rust-lint
//! branch never subtracts eslint's set. The base is keyed by its lint input key under the definition that
//! governs the base, exactly as the base's row was recorded, so a docs-only
//! merge that the cadence never re-ran still finds the row its inputs share,
//! and a branch that edits the lint configuration still subtracts what the base
//! recorded. For InTree that is the base commit's own contract. For Workspace
//! it is the definition the caller's lane was sealed with ([`BaselineGoverning`]),
//! with the Workspace effective-input projection folded in as every Workspace
//! lane's key is; the store is never consulted here, so a publication landing
//! after the seal cannot change the key.
//!
//! The transport is a file, `CAIRN_CHECK_LINT_BASELINE`, written from the
//! `*_CONTENT` variable like the other check transports. The fleet writes one
//! such file per batch, and a review wave's batch can carry both lint lanes, so
//! the file is one versioned document ([`LintBaselines`]). Every run of a
//! subtracting check ships it, so the whole-tree verdict can rest on an
//! explicit signal rather than on silence: a run of the base against itself
//! (the cadence, a `--branch main` baseline) ships the
//! [`LintBaselines::OwnBase`] document. The script still reads absence as the
//! whole tree until every orchestrator ships that document, because older
//! ones send nothing to main's own runs. Any other run ships an entry per subtracting check,
//! keyed by the parser its script writes: each script knows its parser, not
//! the name the configuration gives its check. A base whose finding set is not
//! recorded still ships, naming what is missing, so the script reports no
//! verdict instead of the whole tree's red. The document carries
//! [`LINT_BASELINE_TRANSPORT_VERSION`], and a script that does not know the
//! version names the skew as its non-verdict.
//!
//! A lint lane's expensive output is a measurement, not a verdict: the tree's
//! finding set, a function of the tree, the definition, the toolchain, and
//! whether the run judged the whole tree or a branch (rust-lint's whole-tree
//! verdict includes rustfmt). Its verdict is a cheap function of that
//! measurement and the base's set: what the tree adds over it. So a lane's
//! result key folds the mode, never the set (`judged_against_a_base` in
//! `execution::checks`), and every reader of a lane's rows judges a branch row
//! against its base's set as the store records it now
//! ([`judge_recorded_row_conn`]). A base whose set lands after a lane ran
//! re-judges that lane without a rerun, and two bases with different sets
//! still never share a verdict: the reuse predicate serves only a clean tree,
//! which passes over every base, and a row that subtracted another base is
//! judged again against the reading head's base ([`ReaderBase`]). Every caller resolves the
//! document once, with [`lint_baseline_for`], and both keys and ships that one
//! value. The own-base document gives no check an entry, so a run of the base
//! keys exactly as it did before the set existed, which is what lets the
//! lookup below name a base's own whole-tree row.

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::path::Path;
use std::sync::Arc;

use cairn_config::project_source::ConfigRevision;

use crate::config::project_settings::{CheckCommand, ExecutionProjectPolicy};
use crate::execution::cache::CheckResultCacheEntry;
use crate::execution::check_parsers::{
    CheckFailure, LintBaselineRecord, ParsedCheckResult, ESLINT_PARSER, RUST_LINT_PARSER,
};
use crate::execution::checks::{check_input_hash, checks_contract_at_commit};
use crate::execution::inputs::{ResolvedInputs, TreeBlobs, TreeSnapshot, WitnessedBlobs};
use cairn_core_base::jj::{logical_tree_hash, tree_entries, JjEnv};
use cairn_core_base::storage::LocalDb;

/// The transport variable the runner sets; the executor writes it to the file
/// named by [`LINT_BASELINE_ENV`].
pub(crate) const LINT_BASELINE_CONTENT_ENV: &str = "CAIRN_CHECK_LINT_BASELINE_CONTENT";
/// Mirrors `LINT_BASELINE_ENV` in scripts/lib/lint-baseline.ts.
pub(crate) const LINT_BASELINE_ENV: &str = "CAIRN_CHECK_LINT_BASELINE";
/// The shape of the document [`LintBaselines`] serializes to. A script that
/// reads another version gives a non-verdict naming it. Mirrors
/// `LINT_BASELINE_TRANSPORT_VERSION` in scripts/lib/lint-baseline.ts.
pub(crate) const LINT_BASELINE_TRANSPORT_VERSION: u32 = 1;

/// The checks whose branch verdict is the findings they add over their base,
/// each with the result parser its script writes. The parser is part of the
/// declaration, not a detail: a base's set is read only from rows that parser
/// wrote, and the shipped document names each check's entry by it.
const BASE_SUBTRACTING_CHECKS: &[(&str, &str)] =
    &[("lint", ESLINT_PARSER), ("rust-lint", RUST_LINT_PARSER)];

/// The parser whose recorded finding sets `check_name`'s lane subtracts, or
/// `None` for a check judged on its tree alone.
pub(crate) fn finding_set_parser(check_name: &str) -> Option<&'static str> {
    BASE_SUBTRACTING_CHECKS
        .iter()
        .find(|(name, _)| *name == check_name)
        .map(|(_, parser)| *parser)
}

/// The subtracting check whose script writes `parser`.
fn check_for_parser(parser: &str) -> Option<&'static str> {
    BASE_SUBTRACTING_CHECKS
        .iter()
        .find(|(_, check_parser)| *check_parser == parser)
        .map(|(name, _)| *name)
}

/// Whether `check_name`'s lane is judged against its base's recorded findings.
pub(crate) fn subtracts_base_findings(check_name: &str) -> bool {
    finding_set_parser(check_name).is_some()
}

/// The checks whose related selection is a filter over their whole suite by
/// construction: one runner derives both from the same tree
/// (`scripts/test-rust-nextest.ts related` against its default whole run,
/// `scripts/test-frontend.ts scoped` against the whole run). A whole-suite
/// green at a tree therefore answers a related request at that tree under the
/// same build, environment and contract; nothing else on this list's
/// complement is known to have that shape. A check joins only when its related
/// mode is a filter over its full mode. A base-subtracting check never does:
/// its verdict depends on the base it is measured against.
const WHOLE_SUITE_ANSWERS_RELATED: &[&str] = &["rust-tests", "frontend-tests"];

/// Whether a whole-suite green of `check_name` answers a related request at
/// the same tree ([`WHOLE_SUITE_ANSWERS_RELATED`]).
pub(crate) fn whole_suite_green_answers_related(check_name: &str) -> bool {
    WHOLE_SUITE_ANSWERS_RELATED.contains(&check_name) && !subtracts_base_findings(check_name)
}

/// What one run of the subtracting checks is told about its base
/// (`readLintBaseline` in scripts/lib/lint-baseline.ts).
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum LintBaselines {
    /// The run is of its own base, so its verdict is the whole tree,
    /// full-strict. Serialized `{"version":1,"self":true}`.
    OwnBase,
    /// The run is measured against a distinct merge base: an entry per
    /// subtracting check, keyed by its parser. Serialized
    /// `{"version":1,"bases":{"eslint":{…},"rust-lint":{…}}}`.
    Against(BTreeMap<&'static str, LintBaselineTransport>),
}

/// The wire form of [`LintBaselines`].
#[derive(serde::Serialize)]
struct LintBaselinesDocument<'a> {
    version: u32,
    #[serde(rename = "self", skip_serializing_if = "std::ops::Not::not")]
    own_base: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    bases: Option<&'a BTreeMap<&'static str, LintBaselineTransport>>,
}

impl serde::Serialize for LintBaselines {
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        LintBaselinesDocument {
            version: LINT_BASELINE_TRANSPORT_VERSION,
            own_base: matches!(self, Self::OwnBase),
            bases: match self {
                Self::OwnBase => None,
                Self::Against(entries) => Some(entries),
            },
        }
        .serialize(serializer)
    }
}

impl LintBaselines {
    /// `check_name`'s own entry, the one its key folds and its script reads.
    /// A run of its own base has none, so its key is the base's own.
    pub(crate) fn for_check(&self, check_name: &str) -> Option<&LintBaselineTransport> {
        match self {
            Self::OwnBase => None,
            Self::Against(entries) => entries.get(finding_set_parser(check_name)?),
        }
    }

    /// A document of the given checks' entries, as a run of them would ship.
    #[cfg(test)]
    pub(crate) fn of<'a>(
        entries: impl IntoIterator<Item = (&'a str, LintBaselineTransport)>,
    ) -> Self {
        Self::Against(
            entries
                .into_iter()
                .map(|(name, transport)| {
                    let parser = finding_set_parser(name)
                        .unwrap_or_else(|| panic!("{name} subtracts no base"));
                    (parser, transport)
                })
                .collect(),
        )
    }
}

/// One check's entry: the merge base and its recorded finding set.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct LintBaselineTransport {
    pub(crate) base: String,
    pub(crate) commit: String,
    pub(crate) tree: String,
    pub(crate) input_hash: String,
    pub(crate) fingerprints: Option<Vec<String>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(crate) missing: Option<String>,
}

/// Which definition keys the base's row, taken from the caller's one retained
/// contract load and never re-read from the configuration store.
#[derive(Debug, Clone)]
pub(crate) enum BaselineGoverning {
    /// Each commit declares its own checks, so the base's are read from the base.
    InTree,
    /// The lane's sealed store revision governs every commit, the base included.
    Workspace(Box<SealedWorkspaceBaseline>),
}

/// The definitions a Workspace lane was sealed with.
#[derive(Debug, Clone)]
pub(crate) struct SealedWorkspaceBaseline {
    revision: ConfigRevision,
    checks: HashMap<String, CheckCommand>,
    extra_inputs: HashMap<String, Vec<String>>,
    policy: ExecutionProjectPolicy,
}

impl BaselineGoverning {
    /// Whether the base's row was recorded under Workspace provenance.
    pub(crate) fn is_workspace(&self) -> bool {
        matches!(self, Self::Workspace(_))
    }

    /// From one loaded contract's parts: its governing revision selects the
    /// source, and a Workspace revision always arrives with its sealed policy.
    pub(crate) fn sealed(
        revision: &ConfigRevision,
        checks: &HashMap<String, CheckCommand>,
        extra_inputs: &HashMap<String, Vec<String>>,
        policy: Option<&ExecutionProjectPolicy>,
    ) -> Self {
        match revision {
            ConfigRevision::WorkspaceCommit { .. } => {
                Self::Workspace(Box::new(SealedWorkspaceBaseline {
                    revision: revision.clone(),
                    checks: checks.clone(),
                    extra_inputs: extra_inputs.clone(),
                    policy: policy
                        .expect("a Workspace contract seals its preparation")
                        .clone(),
                }))
            }
            ConfigRevision::InTreeCommit(_) | ConfigRevision::InTreeCheckout => Self::InTree,
        }
    }
}

/// Where the base lives and how a reader names it.
pub(crate) struct LintBaselineSource<'a> {
    /// The definition the caller's lane is governed by.
    pub(crate) governing: &'a BaselineGoverning,
    pub(crate) jj: &'a JjEnv,
    /// The object database the base's contract is read from.
    pub(crate) object_repository: &'a Path,
    /// The logical repository its tree is read from.
    pub(crate) repository: &'a Path,
    pub(crate) base: &'a str,
    pub(crate) head: &'a str,
    /// The integration branch, when the caller knows it; otherwise the base is
    /// named by its short commit.
    pub(crate) base_label: Option<&'a str>,
}

/// What a run of `checks` is told about its base: the own-base document when
/// the base is the head, otherwise one finding set per subtracting check among
/// them. `None` exactly when none of them subtracts its base, so a run of a
/// subtracting check always ships a transport. The one value both the run's
/// transport ([`lint_baseline_env`]) and its result keys read.
///
/// Each entry is the base's recorded set for that check, or the reason there
/// is none. Every failure is folded into `missing`: a baseline that cannot be
/// read is a named absence for the script to report, not a reason to fail the
/// lane.
///
/// Synchronous: it reads the object database, the tree, and the store, so
/// async callers run it on the blocking pool.
pub(crate) fn lint_baseline_for<'n>(
    source: &LintBaselineSource<'_>,
    db: Arc<LocalDb>,
    project_id: &str,
    checks: impl IntoIterator<Item = &'n str>,
) -> Option<LintBaselines> {
    let keys = lint_baseline_keys(source, &db, project_id, checks)?;
    Some(with_recorded_findings(&keys, db, project_id).unwrap_or_else(|unread| unread))
}

/// Where each subtracting check's base finding set is recorded: the base's
/// tree and each check's lint input key, with no fingerprints yet.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct LintBaselineKeys {
    entries: LintBaselines,
    /// Each entry's verdict platforms under the definition that governs the
    /// base, keyed like `entries`: only a row executed on one of them is the
    /// base's set (tenet 1525). An entry already naming an absence has none.
    platforms: BTreeMap<&'static str, Vec<String>>,
    workspace: bool,
    /// Every read the keys took succeeded, so they are a fact about the base
    /// commit and its governing definition rather than about this attempt,
    /// and may be remembered for them.
    pub(crate) complete: bool,
}

impl LintBaselineKeys {
    /// The document before any finding set is read: all a result key needs,
    /// since a key reads only whether a check is judged against a distinct
    /// base, never the set.
    pub(crate) fn unread(&self) -> &LintBaselines {
        &self.entries
    }
}

/// The immutable half of [`lint_baseline_for`]: every entry through its
/// base's lint input key, or the reason it has none. A function of the base
/// commit and the governing definition alone.
pub(crate) fn lint_baseline_keys<'n>(
    source: &LintBaselineSource<'_>,
    db: &Arc<LocalDb>,
    project_id: &str,
    checks: impl IntoIterator<Item = &'n str>,
) -> Option<LintBaselineKeys> {
    let subtracting: BTreeSet<&str> = checks
        .into_iter()
        .filter(|name| subtracts_base_findings(name))
        .collect();
    if subtracting.is_empty() {
        return None;
    }
    let workspace = source.governing.is_workspace();
    if source.base == source.head {
        // Nothing was read, so nothing can have failed.
        return Some(LintBaselineKeys {
            entries: LintBaselines::OwnBase,
            platforms: BTreeMap::new(),
            workspace,
            complete: true,
        });
    }
    let template = base_template(source);
    let every = |template: &LintBaselineTransport| LintBaselineKeys {
        entries: LintBaselines::Against(
            subtracting
                .iter()
                .filter_map(|name| Some((finding_set_parser(name)?, template.clone())))
                .collect(),
        ),
        platforms: BTreeMap::new(),
        workspace,
        complete: false,
    };
    if template.missing.is_some() {
        return Some(every(&template));
    }
    let base_contract;
    let (checks, extra_inputs, workspace_policy) = match source.governing {
        BaselineGoverning::InTree => {
            // The project's selected source, as every InTree reader takes it; an
            // InTree context opens no store, so nothing here reads a HEAD.
            let context =
                match crate::config::project_source_context::ProjectSourceContext::load_blocking(
                    db, project_id,
                ) {
                    Ok(context) => context,
                    Err(error) => return Some(every(&missing(template, error))),
                };
            if context.is_workspace() {
                return Some(every(&missing(
                    template,
                    "the lane was sealed under InTree but the project now selects Workspace"
                        .to_string(),
                )));
            }
            let Some(contract) =
                checks_contract_at_commit(&context.source(), source.object_repository, source.base)
            else {
                return Some(every(&missing(
                    template,
                    "the base declares no readable checks contract".to_string(),
                )));
            };
            base_contract = contract.contract;
            (&base_contract.checks, &base_contract.extra_inputs, None)
        }
        BaselineGoverning::Workspace(sealed) => {
            if let Err(error) = sealed.revision.validate_for_project(project_id) {
                return Some(every(&missing(template, error)));
            }
            (&sealed.checks, &sealed.extra_inputs, Some(&sealed.policy))
        }
    };
    let entries = tree_entries(source.jj, source.repository, source.base).ok();
    let tree_blobs = TreeBlobs {
        jj: source.jj,
        repository: source.repository,
    };
    let blobs = WitnessedBlobs::new(&tree_blobs);
    let snapshot = TreeSnapshot::new(entries.as_deref(), &blobs);
    let base = BaseLintInputs {
        checks,
        extra_inputs,
        workspace_policy,
        inputs: ResolvedInputs::resolve(checks, extra_inputs, &snapshot),
        entries: entries.as_deref(),
    };
    let keyed = LintBaselines::Against(
        subtracting
            .iter()
            .filter_map(|name| {
                let parser = finding_set_parser(name)?;
                Some((parser, base_key(template.clone(), &base, name)))
            })
            .collect(),
    );
    let platforms = subtracting
        .iter()
        .filter_map(|name| {
            let parser = finding_set_parser(name)?;
            let check = base.checks.get(*name)?;
            Some((
                parser,
                crate::execution::check_identity::verdict_platforms(check),
            ))
        })
        .collect();
    Some(LintBaselineKeys {
        entries: keyed,
        platforms,
        workspace,
        complete: entries.is_some() && !blobs.any_failed(),
    })
}

/// The mutable half of [`lint_baseline_for`]: each entry's base finding set
/// as the store records it now, which a lint result landing later can supply.
/// An entry that already names an absence is shipped as it is, and a run of
/// its own base reads nothing.
///
/// `Err` carries the same document, each unreadable entry's absence named in
/// `missing`, when the store could not be read, so a caller remembering what
/// it derived from the answer knows the answer was not a fact about the store.
pub(crate) fn with_recorded_findings(
    keys: &LintBaselineKeys,
    db: Arc<LocalDb>,
    project_id: &str,
) -> Result<LintBaselines, LintBaselines> {
    let entries = match &keys.entries {
        LintBaselines::OwnBase => return Ok(LintBaselines::OwnBase),
        LintBaselines::Against(entries) => entries,
    };
    let mut unread = false;
    let mut recorded = BTreeMap::new();
    for (parser, transport) in entries {
        let mut transport = transport.clone();
        if let Some(check_name) = check_for_parser(parser) {
            unread |= !record_set(
                &mut transport,
                db.clone(),
                project_id,
                check_name,
                parser,
                keys.platforms.get(parser).map_or(&[][..], Vec::as_slice),
                keys.workspace,
            );
        }
        recorded.insert(*parser, transport);
    }
    let baselines = LintBaselines::Against(recorded);
    if unread {
        Err(baselines)
    } else {
        Ok(baselines)
    }
}

/// The `(variable, content)` pair a check batch carries for `baselines`.
pub(crate) fn lint_baseline_env(baselines: &LintBaselines) -> (String, String) {
    let content = serde_json::to_string(baselines).expect("the baseline transport serializes");
    (LINT_BASELINE_CONTENT_ENV.to_string(), content)
}

fn short(commit: &str) -> &str {
    &commit[..commit.len().min(12)]
}

fn missing(mut transport: LintBaselineTransport, why: String) -> LintBaselineTransport {
    transport.missing = Some(why);
    transport
}

/// The base's contract and tree, read once for every subtracting check a run
/// ships a set to.
struct BaseLintInputs<'a> {
    checks: &'a HashMap<String, CheckCommand>,
    extra_inputs: &'a HashMap<String, Vec<String>>,
    workspace_policy: Option<&'a ExecutionProjectPolicy>,
    inputs: ResolvedInputs,
    entries: Option<&'a [(String, String)]>,
}

/// Every entry's base, named and with its tree resolved, or naming in
/// `missing` why the tree is unreadable.
fn base_template(source: &LintBaselineSource<'_>) -> LintBaselineTransport {
    let mut transport = LintBaselineTransport {
        base: source
            .base_label
            .map(str::to_string)
            .unwrap_or_else(|| short(source.base).to_string()),
        commit: source.base.to_string(),
        tree: "unresolved".to_string(),
        input_hash: "unresolved".to_string(),
        fingerprints: None,
        missing: None,
    };
    match logical_tree_hash(source.jj, source.repository, source.base) {
        Ok(tree) => {
            transport.tree = tree;
            transport
        }
        Err(error) => missing(transport, format!("the base tree is unreadable: {error}")),
    }
}

/// `check_name`'s entry keyed by its base's lint input key, or naming why the
/// base has none.
fn base_key(
    mut transport: LintBaselineTransport,
    base: &BaseLintInputs<'_>,
    check_name: &str,
) -> LintBaselineTransport {
    let Some(check) = base.checks.get(check_name) else {
        return missing(
            transport,
            format!("the base declares no `{check_name}` check"),
        );
    };
    if let Some(reason) = crate::execution::check_identity::verdict_runtime(check).reuse_refusal() {
        return missing(
            transport,
            format!("the base's `{check_name}` check {reason}"),
        );
    }
    // The base's row was recorded by a run of the base itself, against a change
    // this lookup does not know. A base-subtracting check is not base-relative,
    // so its key never reads the change, and that run shipped no finding set,
    // so its key folds none: the lookup names it with an unknown change, which
    // folds neither.
    let input_hash = check_input_hash(
        check,
        base.inputs.for_check(check_name),
        base.entries,
        &transport.tree,
        crate::execution::checks::CheckChange::unknown(check_name),
    );
    transport.input_hash = match base.workspace_policy {
        Some(policy) => crate::execution::check_identity::workspace_input_hash(
            &input_hash,
            check,
            policy,
            base.extra_inputs,
        ),
        None => input_hash,
    };
    transport
}

/// Fill a keyed entry with the base's recorded finding set, read from rows
/// `parser` wrote under `check_name` on one of `verdict_platforms`, or name in
/// `missing` why there is none. Returns `false` when the store could not be
/// read.
fn record_set(
    transport: &mut LintBaselineTransport,
    db: Arc<LocalDb>,
    project_id: &str,
    check_name: &str,
    parser: &str,
    verdict_platforms: &[String],
    workspace: bool,
) -> bool {
    if transport.missing.is_some() {
        return true;
    }
    match crate::execution::cache::latest_lint_tree_findings(
        db,
        project_id,
        check_name,
        parser,
        &transport.input_hash,
        verdict_platforms,
        workspace,
    ) {
        Ok(Some(fingerprints)) => {
            transport.fingerprints = Some(fingerprints);
            true
        }
        Ok(None) => {
            transport.missing = Some(format!(
                "no recorded `{parser}` result from a verdict platform ({}) carries a finding set for its inputs",
                verdict_platforms.join(", ")
            ));
            true
        }
        Err(error) => {
            transport.missing = Some(format!("the store could not be read: {error}"));
            false
        }
    }
}

/// A branch lint verdict recomputed from a tree's recorded finding set and its
/// base's: the counted subtraction `subtract` in scripts/lib/findings.ts
/// performs over the same line-insensitive fingerprints.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum TreeJudgment {
    /// The tree adds nothing over the base. A clean tree is always this,
    /// whatever the base, recorded or not.
    Clean { inherited: usize, resolved: usize },
    /// The fingerprints the tree holds more of than the base, each once per
    /// extra copy, in fingerprint order.
    Adds {
        added: Vec<String>,
        inherited: usize,
        resolved: usize,
    },
    /// The tree has findings and the base recorded no set, so they cannot be
    /// told apart from the base's own: no verdict.
    NoBaseSet,
}

/// Judge `tree` against `base`, the base's recorded set or `None` when it has
/// none.
pub(crate) fn judge_tree(tree: &[String], base: Option<&[String]>) -> TreeJudgment {
    let Some(base) = base else {
        return if tree.is_empty() {
            TreeJudgment::Clean {
                inherited: 0,
                resolved: 0,
            }
        } else {
            TreeJudgment::NoBaseSet
        };
    };
    fn counts(prints: &[String]) -> BTreeMap<&str, usize> {
        let mut counts: BTreeMap<&str, usize> = BTreeMap::new();
        for print in prints {
            *counts.entry(print.as_str()).or_default() += 1;
        }
        counts
    }
    let base_counts = counts(base);
    let mut added = Vec::new();
    let mut inherited = 0;
    for (print, count) in counts(tree) {
        let on_base = base_counts.get(print).copied().unwrap_or(0);
        inherited += on_base.min(count);
        added.extend(std::iter::repeat_n(
            print.to_string(),
            count.saturating_sub(on_base),
        ));
    }
    let resolved = base.len() - inherited;
    if added.is_empty() {
        TreeJudgment::Clean {
            inherited,
            resolved,
        }
    } else {
        TreeJudgment::Adds {
            added,
            inherited,
            resolved,
        }
    }
}

/// A head's merge base keyed for each subtracting check, by check name: the
/// base's name, commit, tree and lint input key, with no set read. An entry
/// whose `missing` names an absence has no key. Recorded on a wave's plan, so
/// a reader of the plan judges by it without the checkout.
pub(crate) type ReaderBaseKeys = BTreeMap<String, LintBaselineRecord>;

/// [`ReaderBaseKeys`] of a resolved document. A run of its own base keys no
/// check against a distinct base, so it has none.
pub(crate) fn reader_base_keys(baselines: &LintBaselines) -> ReaderBaseKeys {
    let LintBaselines::Against(entries) = baselines else {
        return ReaderBaseKeys::new();
    };
    entries
        .iter()
        .filter_map(|(parser, entry)| {
            Some((
                check_for_parser(parser)?.to_string(),
                LintBaselineRecord {
                    base: entry.base.clone(),
                    commit: entry.commit.clone(),
                    tree: entry.tree.clone(),
                    input_hash: entry.input_hash.clone(),
                    inherited: None,
                    resolved: None,
                    missing: entry.missing.clone(),
                },
            ))
        })
        .collect()
}

/// The merge base a reader judges a head's lint rows against.
#[derive(Debug, Clone, Copy)]
pub(crate) struct ReaderBase<'a> {
    pub(crate) commit: &'a str,
    /// That base keyed for each subtracting check, or `None` when the keys
    /// could not be resolved.
    pub(crate) keys: Option<&'a ReaderBaseKeys>,
}

/// One recorded row of `check_name`, as the verdict it gives a head whose
/// merge base is `reader` (`None` when the reader does not know it, in which
/// case the row is judged against its own base): a branch row's tree set
/// judged against a base's set as the store records it now, so a base set that
/// landed after the lane ran decides the lane without a rerun. `None` when the
/// row no longer answers the lane. `verdict_platforms` are the check's, the
/// only platforms whose rows are a base's set (tenet 1525).
///
/// Only a complete branch measurement is judged again. A row of any other
/// check, an attempt that ended without a measurement, a compile failure (red
/// over every base, and recording no set), and a run of its own base (whose
/// verdict is the whole tree, not a subtraction) are returned as recorded.
///
/// A row's tree set does not depend on the base it subtracted, so a row that
/// subtracted a base other than the reader's is judged against the reader's
/// base: passed or failed against that base's recorded set, unverified when
/// that base has none (a clean tree still passes), and unverified, naming
/// both bases, when the row recorded no tree set to judge. When the reader's
/// base has no key to look its set up by, the row is judged against its own
/// base and its report says so. A row that exists is never dropped for its
/// base.
///
/// A branch row past the finding cap recorded no tree set, so it cannot be
/// judged again against its own base either: it stands as recorded while that
/// base's set is in the state it was judged against, and once a set lands for
/// a base it found without one it is no verdict saying so. Every row it is
/// given comes back; the `Option` is for callers that read it as an answer.
pub(crate) async fn judge_recorded_row_conn(
    conn: &cairn_core_base::storage::TrackedConnection,
    project_id: &str,
    check_name: &str,
    verdict_platforms: &[String],
    row: CheckResultCacheEntry,
    reader: Option<ReaderBase<'_>>,
    workspace: bool,
) -> cairn_core_base::storage::DbResult<Option<CheckResultCacheEntry>> {
    let Some(parser) = finding_set_parser(check_name) else {
        return Ok(Some(row));
    };
    if row.failure_kind.is_some() {
        return Ok(Some(row));
    }
    let Some(parsed) = row
        .target_results_json
        .as_deref()
        .and_then(|json| serde_json::from_str::<ParsedCheckResult>(json).ok())
    else {
        return Ok(Some(row));
    };
    if parsed.parser != parser || !parsed.complete {
        return Ok(Some(row));
    }
    let Some(baseline) = parsed
        .lint_findings
        .as_ref()
        .and_then(|findings| findings.baseline.clone())
    else {
        return Ok(Some(row));
    };
    let tree = parsed.lint_tree_findings().map(<[String]>::to_vec);
    let mut unkeyed_reader = None;
    if let Some(reader) = reader.filter(|reader| reader.commit != baseline.commit) {
        let entry = reader
            .keys
            .and_then(|keys| keys.get(check_name))
            .filter(|entry| entry.missing.is_none() && entry.commit == reader.commit);
        match (entry, &tree) {
            (Some(entry), Some(tree)) => {
                let head_base_set = crate::execution::cache::latest_lint_tree_findings_conn(
                    conn,
                    project_id,
                    check_name,
                    parser,
                    &entry.input_hash,
                    verdict_platforms,
                    workspace,
                )
                .await?;
                let judgment = judge_tree(tree, head_base_set.as_deref());
                return Ok(Some(with_judgment(
                    row,
                    parsed,
                    tree,
                    entry.clone(),
                    judgment,
                    Some(&baseline),
                )));
            }
            (Some(_), None) => {
                let reason = format!(
                    "judged against {} @ {}, not this head's base {}",
                    baseline.base,
                    short(&baseline.commit),
                    short(reader.commit)
                );
                return Ok(Some(no_verdict_without_tree_set(row, parsed, reason)));
            }
            (None, _) => unkeyed_reader = Some(reader.commit),
        }
    }
    let base_set = crate::execution::cache::latest_lint_tree_findings_conn(
        conn,
        project_id,
        check_name,
        parser,
        &baseline.input_hash,
        verdict_platforms,
        workspace,
    )
    .await?;
    let judged = match tree {
        None if baseline.missing.is_none() || base_set.is_none() => Some(row),
        // Judged against a base found without a set that has one now: the
        // recorded verdict no longer holds, and no tree set judges it again.
        None => {
            let reason = format!(
                "judged against {} @ {} before its finding set was recorded, and the run recorded no tree set to judge again",
                baseline.base,
                short(&baseline.commit)
            );
            Some(no_verdict_without_tree_set(row, parsed, reason))
        }
        Some(tree) => {
            let judgment = judge_tree(&tree, base_set.as_deref());
            Some(with_judgment(
                row,
                parsed,
                &tree,
                baseline.clone(),
                judgment,
                None,
            ))
        }
    };
    Ok(judged.map(|mut row| {
        if let Some(reader) = unkeyed_reader {
            row.output_tail.push_str(&format!(
                "\nℹ️  judged against the base this run subtracted, {} @ {}: this head's base {} has no lint key to read its finding set by",
                baseline.base,
                short(&baseline.commit),
                short(reader)
            ));
        }
        row
    }))
}

/// A row past the finding cap, which recorded no tree set, whose recorded
/// verdict no longer answers the reader: kept, as no verdict naming `reason`,
/// rather than dropped.
fn no_verdict_without_tree_set(
    mut row: CheckResultCacheEntry,
    mut parsed: ParsedCheckResult,
    reason: String,
) -> CheckResultCacheEntry {
    let label = if parsed.parser == RUST_LINT_PARSER {
        "clippy"
    } else {
        "lint"
    };
    let report = format!(
        "⚠ {label}: no verdict — {reason}\n{}",
        parsed.report.as_deref().unwrap_or(&row.output_tail)
    );
    parsed.unverified = Some(reason);
    parsed.report = Some(report.clone());
    row.passed = true;
    row.exit_code = 0;
    row.output_tail = report;
    row.target_results_json = serde_json::to_string(&parsed).ok();
    row
}

/// `row` carrying `judgment` against `baseline` in place of the verdict its
/// run computed, or unchanged when the two agree, so a row whose base did not
/// move reads exactly as its run wrote it. `subtracted` is the base the run
/// itself subtracted when `baseline` is another one, the reader's: the row is
/// then always rewritten, so it names the base it was judged against.
fn with_judgment(
    mut row: CheckResultCacheEntry,
    mut parsed: ParsedCheckResult,
    tree: &[String],
    mut baseline: LintBaselineRecord,
    judgment: TreeJudgment,
    subtracted: Option<&LintBaselineRecord>,
) -> CheckResultCacheEntry {
    let (label, noun) = if parsed.parser == RUST_LINT_PARSER {
        ("clippy", "clippy finding")
    } else {
        ("lint", "eslint error")
    };
    let against = format!("{} @ {}", baseline.base, short(&baseline.commit));
    let (passed, failures, unverified, header) = match &judgment {
        TreeJudgment::Clean { .. } if tree.is_empty() => (
            true,
            Vec::new(),
            None,
            format!("✓ {label}: no {noun}s in the tree"),
        ),
        TreeJudgment::Clean { .. } => (
            true,
            Vec::new(),
            None,
            format!("✓ {label}: adds no {noun} over {against}"),
        ),
        TreeJudgment::Adds { added, .. } => (
            false,
            added.iter().map(|print| finding_failure(print)).collect(),
            None,
            format!("❌ {label}: adds {} {noun}(s) over {against}", added.len()),
        ),
        TreeJudgment::NoBaseSet => {
            let reason = format!(
                "no baseline for {} tree {} (no recorded result carries a finding set for its inputs)",
                baseline.base,
                short(&baseline.tree)
            );
            let header = format!("⚠ {label}: no verdict — {reason}");
            (true, Vec::new(), Some(reason), header)
        }
    };
    if subtracted.is_none()
        && passed == row.passed
        && unverified.is_some() == parsed.unverified.is_some()
        && failures.len() == parsed.failures.len()
    {
        return row;
    }
    let judged_note = match subtracted {
        Some(subtracted) => format!(
            "ℹ️  judged when read against this head's base {against}: the run subtracted {} @ {}, and its recorded tree set ({} finding(s)) does not depend on the base",
            subtracted.base,
            short(&subtracted.commit),
            tree.len()
        ),
        None => format!(
            "ℹ️  judged when read: this run's recorded tree set ({} finding(s)) against {against}'s set as recorded now, which differs from what the run was shipped",
            tree.len()
        ),
    };
    let details: Vec<String> = failures
        .iter()
        .map(|failure: &CheckFailure| match &failure.message {
            Some(message) => format!("  {}  {message}", failure.name),
            None => format!("  {}", failure.name),
        })
        .collect();
    let report = [header]
        .into_iter()
        .chain(details)
        .chain([judged_note])
        .collect::<Vec<_>>()
        .join("\n");
    match judgment {
        TreeJudgment::Clean {
            inherited,
            resolved,
        }
        | TreeJudgment::Adds {
            inherited,
            resolved,
            ..
        } => {
            baseline.missing = None;
            baseline.inherited = Some(inherited);
            baseline.resolved = Some(resolved);
        }
        TreeJudgment::NoBaseSet => {
            baseline.missing = Some("no recorded finding set".to_string());
            baseline.inherited = None;
            baseline.resolved = None;
        }
    }
    if let Some(findings) = parsed.lint_findings.as_mut() {
        findings.baseline = Some(baseline);
    }
    parsed.failed = failures.len();
    parsed.failures = failures;
    parsed.unverified = unverified;
    parsed.report = Some(report.clone());
    row.passed = passed;
    row.exit_code = i32::from(!passed);
    row.output_tail = report;
    row.target_results_json = serde_json::to_string(&parsed).ok();
    row
}

/// A recorded fingerprint, `tool|rule|file|message`, as its rule, file and
/// message (`None` when empty), or `None` for a print not in that shape.
fn split_fingerprint(print: &str) -> Option<(&str, &str, Option<&str>)> {
    let mut parts = print.splitn(4, '|');
    let (_tool, rule, file, message) = (parts.next(), parts.next(), parts.next(), parts.next());
    Some((rule?, file?, message.filter(|message| !message.is_empty())))
}

/// A recorded fingerprint as the failure site it names. The fingerprint is
/// line-insensitive, so the site is its file.
fn finding_failure(print: &str) -> CheckFailure {
    match split_fingerprint(print) {
        Some((rule, file, message)) => CheckFailure {
            name: format!("{file} {rule}"),
            message: message.map(str::to_string),
        },
        None => CheckFailure {
            name: print.to_string(),
            message: None,
        },
    }
}

/// The most distinct findings a surface lists beneath an unverified lint lane;
/// the rest are counted and left to the lane's observation.
pub(crate) const LINT_FINDINGS_SHOWN: usize = 5;

/// The most characters of a finding's text one listed line shows. A rustc
/// message can run to several lines of notes; the observation keeps it whole.
const LINT_FINDING_TEXT_CHARS: usize = 160;

/// `text` on one line, its whitespace runs collapsed, clipped to
/// [`LINT_FINDING_TEXT_CHARS`]. Display only: fingerprints stay as recorded.
fn one_line(text: &str) -> String {
    let line = text.split_whitespace().collect::<Vec<_>>().join(" ");
    match line.char_indices().nth(LINT_FINDING_TEXT_CHARS) {
        Some((end, _)) => format!("{}\u{2026}", line[..end].trim_end()),
        None => line,
    }
}

/// The tree findings of a lint lane that is no verdict because its base
/// recorded no finding set: what the run measured, none of it attributed to
/// the branch or to its base. `in_branch_diff` counts those in files the
/// branch changed, `None` when the changed files are unknown.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize)]
#[serde(rename_all = "camelCase")]
pub struct UnattributedLintFindings {
    pub(crate) tool: String,
    pub(crate) total: usize,
    pub(crate) in_branch_diff: Option<usize>,
    /// At most [`LINT_FINDINGS_SHOWN`] distinct findings, branch-diff first.
    pub(crate) shown: Vec<ShownLintFinding>,
    /// Findings beyond `shown`, counted with multiplicity.
    pub(crate) more: usize,
}

/// One distinct finding, `count` times in the tree. A fingerprint not in the
/// `tool|rule|file|message` shape is kept whole as `file` with no rule.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize)]
#[serde(rename_all = "camelCase")]
pub struct ShownLintFinding {
    pub(crate) file: String,
    pub(crate) rule: Option<String>,
    pub(crate) message: Option<String>,
    pub(crate) count: usize,
    pub(crate) in_branch_diff: bool,
}

/// The recorded tree findings of `check_name`'s result when the run declared
/// it no verdict for want of a base set, with the ones in `changed` (the
/// branch's changed paths, repo-relative) first. `None` for any result that
/// is a verdict, carries failures, is incomplete, or records no findings.
pub(crate) fn unattributed_findings(
    check_name: &str,
    parsed: &ParsedCheckResult,
    changed: Option<&BTreeSet<String>>,
) -> Option<UnattributedLintFindings> {
    if finding_set_parser(check_name) != Some(parsed.parser.as_str())
        || !parsed.complete
        || parsed.unverified.is_none()
        || !parsed.failures.is_empty()
    {
        return None;
    }
    let tree = parsed
        .lint_tree_findings()
        .filter(|tree| !tree.is_empty())?;
    let mut counts: BTreeMap<&str, usize> = BTreeMap::new();
    for print in tree {
        *counts.entry(print.as_str()).or_default() += 1;
    }
    let mut findings: Vec<ShownLintFinding> = counts
        .into_iter()
        .map(|(print, count)| match split_fingerprint(print) {
            Some((rule, file, message)) => ShownLintFinding {
                file: file.to_string(),
                rule: Some(rule.to_string()),
                message: message.map(str::to_string),
                count,
                in_branch_diff: changed.is_some_and(|changed| changed.contains(file)),
            },
            None => ShownLintFinding {
                file: print.to_string(),
                rule: None,
                message: None,
                count,
                in_branch_diff: false,
            },
        })
        .collect();
    findings.sort_by(|a, b| {
        (!a.in_branch_diff, &a.file, &a.rule, &a.message).cmp(&(
            !b.in_branch_diff,
            &b.file,
            &b.rule,
            &b.message,
        ))
    });
    let in_branch_diff = changed.map(|_| {
        findings
            .iter()
            .filter(|finding| finding.in_branch_diff)
            .map(|finding| finding.count)
            .sum()
    });
    let hidden = findings.split_off(findings.len().min(LINT_FINDINGS_SHOWN));
    Some(UnattributedLintFindings {
        tool: if parsed.parser == RUST_LINT_PARSER {
            "clippy"
        } else {
            "eslint"
        }
        .to_string(),
        total: tree.len(),
        in_branch_diff,
        shown: findings,
        more: hidden.iter().map(|finding| finding.count).sum(),
    })
}

impl UnattributedLintFindings {
    /// The lines every surface prints beneath the lane: a count, the shown
    /// findings, and what was left out, which `citation` (the lane's
    /// observation) carries in full.
    pub(crate) fn lines(&self, citation: Option<&str>) -> Vec<String> {
        let mut summary = format!("{} {} finding(s) in the tree", self.total, self.tool);
        if let Some(in_diff) = self.in_branch_diff {
            summary.push_str(&format!(", {in_diff} in branch diff"));
        }
        let shown = self.shown.iter().map(|finding| {
            let mut line = String::new();
            if finding.in_branch_diff {
                line.push_str("[in branch diff] ");
            }
            line.push_str(&one_line(&finding.file));
            if let Some(rule) = &finding.rule {
                line.push_str(&format!(" {}", one_line(rule)));
            }
            if let Some(message) = &finding.message {
                line.push_str(&format!(" \u{2014} {}", one_line(message)));
            }
            if finding.count > 1 {
                line.push_str(&format!(" (\u{d7}{})", finding.count));
            }
            line
        });
        let more = (self.more > 0).then(|| match citation {
            Some(citation) => format!("\u{2026} and {} more: {citation}", self.more),
            None => format!("\u{2026} and {} more on the lane's observation", self.more),
        });
        std::iter::once(summary).chain(shown).chain(more).collect()
    }
}

/// One recorded rust-lint observation that is no verdict, shared by the tests
/// that hold every surface to the same words.
#[cfg(test)]
pub(crate) mod fixture {
    use super::*;

    pub(crate) const REASON: &str = "no baseline for main tree base-tree (no recorded result carries a finding set for its inputs)";
    pub(crate) const FINDING: &str = "clippy|type_complexity|port.rs|very complex type used";

    /// Observation `obs-lint` of `rust-lint` in `project-a` (job `job-1`,
    /// `ran_at` 100) at tree `head-tree`: one finding in its tree, measured
    /// against base `base` (input `base-input`) before that base's set was
    /// recorded, so the run declared [`REASON`].
    pub(crate) fn record_unverified_lint_observation(db: &Arc<LocalDb>) {
        let mut observation =
            crate::execution::cache::testing::observation("obs-lint", "head", "env-1");
        observation.check_name = "rust-lint".to_string();
        observation.tree_hash = "head-tree".to_string();
        observation.input_hash = "head-input".to_string();
        observation.verdict_platform =
            Some(crate::execution::check_identity::gating_platform().to_string());
        observation.tests = Vec::new();
        observation.reusable = false;
        observation.non_reusable_reason =
            Some("the run declared its own result unverified".to_string());
        observation.target_results_json = Some(
            serde_json::json!({
                "schemaVersion": 1, "parser": RUST_LINT_PARSER, "complete": true,
                "selection": "unknown", "passed": 0, "failed": 0, "skipped": 0,
                "failures": [], "unverified": REASON,
                "lintFindings": { "tree": [FINDING], "baseline": {
                    "base": "main", "commit": "base", "tree": "base-tree",
                    "inputHash": "base-input", "missing": "no recorded finding set"
                } }
            })
            .to_string(),
        );
        observation.sealed_coordinate = crate::execution::cache::SealedCheckCoordinate::new(
            observation.commit_sha.clone(),
            observation.governing_revision.clone(),
            observation.tree_hash.clone(),
            observation.input_hash.clone(),
        );
        crate::execution::cache::record_fresh_check_observation(db.clone(), observation).unwrap();
    }

    /// The base's own whole-tree rust-lint row lands, with no findings.
    pub(crate) async fn land_clean_base(db: &LocalDb) {
        let document = serde_json::json!({
            "schemaVersion": 1, "parser": RUST_LINT_PARSER, "complete": true,
            "selection": "unknown", "passed": 0, "failed": 0, "skipped": 0,
            "failures": [], "lintFindings": { "tree": [] }
        });
        db.execute(
            "INSERT INTO check_result_cache(project_id, tree_hash, input_hash, check_name,
                     environment_fingerprint, exit_code, passed, output_tail, duration_ms, ran_at,
                     target_results_json, verdict_platform)
                 VALUES ('project-a', 'base-tree', 'base-input', 'rust-lint', 'env-base', 0, 1,
                         '', 1, 200, ?1, ?2)",
            (
                document.to_string(),
                crate::execution::check_identity::gating_platform().to_string(),
            ),
        )
        .await
        .unwrap();
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use cairn_config::project_source::ConfigRevision;

    fn entry(input_hash: &str) -> LintBaselineTransport {
        LintBaselineTransport {
            base: "main".to_string(),
            commit: "c".to_string(),
            tree: "t".to_string(),
            input_hash: input_hash.to_string(),
            fingerprints: None,
            missing: Some("why".to_string()),
        }
    }

    /// One versioned document, an entry per lint lane keyed by the parser its
    /// script writes (`readLintBaseline` in scripts/lib/lint-baseline.ts).
    #[test]
    fn the_transport_is_the_shape_the_scripts_read() {
        let baselines = LintBaselines::of([("lint", entry("e")), ("rust-lint", entry("r"))]);
        let shape = |input_hash: &str| {
            serde_json::json!({
                "base": "main", "commit": "c", "tree": "t", "inputHash": input_hash,
                "fingerprints": null, "missing": "why"
            })
        };
        assert_eq!(
            serde_json::to_value(&baselines).unwrap(),
            serde_json::json!({
                "version": LINT_BASELINE_TRANSPORT_VERSION,
                "bases": { "eslint": shape("e"), "rust-lint": shape("r") }
            })
        );
        assert_eq!(baselines.for_check("rust-lint"), Some(&entry("r")));
        assert_eq!(baselines.for_check("lint"), Some(&entry("e")));
        assert_eq!(baselines.for_check("rust-tests"), None);
    }

    /// The whole-tree verdict is earned by an explicit signal, never by the
    /// transport's absence, and it gives no check an entry for its key to fold.
    #[test]
    fn the_own_base_document_says_so_and_keys_nothing() {
        assert_eq!(
            serde_json::to_value(LintBaselines::OwnBase).unwrap(),
            serde_json::json!({ "version": LINT_BASELINE_TRANSPORT_VERSION, "self": true })
        );
        assert_eq!(LintBaselines::OwnBase.for_check("lint"), None);
        assert_eq!(LintBaselines::OwnBase.for_check("rust-lint"), None);
    }

    /// A run of its own base ships the own-base document for every
    /// subtracting check, and only a run of none of them ships nothing.
    #[tokio::test]
    async fn a_run_of_its_own_base_ships_the_own_base_document() {
        let dir = tempfile::tempdir().unwrap();
        let db =
            Arc::new(cairn_core_base::storage::migrated_test_db("lint-baseline-own-base.db").await);
        let jj = cairn_core_base::jj::environment("jj", dir.path());
        let governing = BaselineGoverning::InTree;
        let source = LintBaselineSource {
            governing: &governing,
            jj: &jj,
            object_repository: dir.path(),
            repository: dir.path(),
            base: "tip",
            head: "tip",
            base_label: Some("main"),
        };
        for checks in [
            &["lint"][..],
            &["rust-lint"],
            &["lint", "rust-lint", "rust-tests"],
        ] {
            assert_eq!(
                lint_baseline_for(&source, db.clone(), "p", checks.iter().copied()),
                Some(LintBaselines::OwnBase),
                "{checks:?}"
            );
        }
        assert_eq!(lint_baseline_for(&source, db, "p", ["rust-tests"]), None);
    }

    /// A recorded lint row for `check_name` at `input_hash`, executed on
    /// `platform` (NULL when `None`) at `ran_at`.
    async fn record_row(
        db: &LocalDb,
        (check_name, parser): (&str, &str),
        input_hash: &str,
        platform: Option<&str>,
        ran_at: i64,
        findings: &[&str],
    ) {
        let document = serde_json::json!({
            "schemaVersion": 1, "parser": parser, "complete": true, "selection": "unknown",
            "passed": 0, "failed": findings.len(), "skipped": 0, "failures": [],
            "lintFindings": { "tree": findings }
        });
        db.execute(
            "INSERT INTO check_result_cache(project_id, tree_hash, input_hash, check_name,
                     environment_fingerprint, exit_code, passed, output_tail, duration_ms, ran_at,
                     target_results_json, verdict_platform)
                 VALUES ('project-a', 't', ?1, ?2, ?3, 1, 0, '', 1, ?4, ?5, ?6)",
            (
                input_hash.to_string(),
                check_name.to_string(),
                format!("env-{}", platform.unwrap_or("none")),
                ran_at,
                document.to_string(),
                platform.map(str::to_string),
            ),
        )
        .await
        .unwrap();
    }

    fn keyed(input_hash: &str) -> LintBaselineTransport {
        LintBaselineTransport {
            missing: None,
            ..entry(input_hash)
        }
    }

    fn platforms(names: &[&str]) -> Vec<String> {
        names.iter().map(|name| name.to_string()).collect()
    }

    /// Tenet 1525: a base's set is read only from rows executed on the check's
    /// verdict platforms. The input hash names the orchestrator's platform, so
    /// main's macOS rust-lint row shares the Linux row's key; it is never the
    /// Linux base even when newer, and without a Linux row the base is a named
    /// absence, not the macOS set. eslint, trusting both platforms, still
    /// takes the newest of them.
    #[tokio::test]
    async fn the_base_set_comes_only_from_the_checks_verdict_platforms() {
        let db = crate::execution::cache::testing::cache_db().await;
        let rust = ("rust-lint", RUST_LINT_PARSER);
        let eslint = ("lint", ESLINT_PARSER);
        record_row(&db, rust, "r", Some("linux"), 1, &["clippy|linux-only"]).await;
        record_row(&db, rust, "r", Some("macos"), 2, &["clippy|macos-only"]).await;
        record_row(&db, rust, "r", None, 3, &["clippy|unknown"]).await;
        record_row(
            &db,
            rust,
            "mac-only",
            Some("macos"),
            1,
            &["clippy|macos-only"],
        )
        .await;
        record_row(&db, eslint, "e", Some("linux"), 1, &["eslint|linux"]).await;
        record_row(&db, eslint, "e", Some("macos"), 2, &["eslint|macos"]).await;

        let read = |rust_input: &str| {
            let keys = LintBaselineKeys {
                entries: LintBaselines::of([
                    ("rust-lint", keyed(rust_input)),
                    ("lint", keyed("e")),
                ]),
                platforms: BTreeMap::from([
                    (RUST_LINT_PARSER, platforms(&["linux"])),
                    (ESLINT_PARSER, platforms(&["linux", "macos"])),
                ]),
                workspace: false,
                complete: true,
            };
            with_recorded_findings(&keys, db.clone(), "project-a").unwrap()
        };

        let found = read("r");
        assert_eq!(
            found.for_check("rust-lint").unwrap().fingerprints,
            Some(vec!["clippy|linux-only".to_string()]),
            "the Linux row, not the newer macOS or platformless one"
        );
        assert_eq!(
            found.for_check("lint").unwrap().fingerprints,
            Some(vec!["eslint|macos".to_string()]),
            "eslint trusts both platforms, so its newest row stands"
        );

        let absent = read("mac-only");
        let rust_entry = absent.for_check("rust-lint").unwrap();
        assert_eq!(rust_entry.fingerprints, None);
        assert_eq!(
            rust_entry.missing.as_deref(),
            Some(
                "no recorded `rust-lint` result from a verdict platform (linux) carries a finding set for its inputs"
            )
        );
    }

    const LINT: (&str, &str) = ("lint", ESLINT_PARSER);
    const RUST_LINT: (&str, &str) = ("rust-lint", RUST_LINT_PARSER);
    const HEAD_TREE: &str = "head-tree";
    const HEAD_INPUT: &str = "head-input";
    const BASE_INPUT: &str = "base-input";

    fn prints(set: &[&str]) -> Vec<String> {
        set.iter().map(|print| print.to_string()).collect()
    }

    /// A clean tree adds nothing over any base, recorded or not (tenet 1515),
    /// and a tree with findings is judged by a counted subtraction.
    #[test]
    fn a_tree_is_judged_by_what_it_adds_over_its_base() {
        let clean = |inherited, resolved| TreeJudgment::Clean {
            inherited,
            resolved,
        };
        assert_eq!(judge_tree(&[], None), clean(0, 0));
        assert_eq!(judge_tree(&[], Some(&[])), clean(0, 0));
        assert_eq!(judge_tree(&[], Some(&prints(&["a"]))), clean(0, 1));
        assert_eq!(judge_tree(&prints(&["a"]), None), TreeJudgment::NoBaseSet);
        assert_eq!(
            judge_tree(&prints(&["a", "b"]), Some(&prints(&["b", "c"]))),
            TreeJudgment::Adds {
                added: prints(&["a"]),
                inherited: 1,
                resolved: 1
            }
        );
        assert_eq!(
            judge_tree(&prints(&["a", "a"]), Some(&prints(&["a"]))),
            TreeJudgment::Adds {
                added: prints(&["a"]),
                inherited: 1,
                resolved: 0
            },
            "identical findings are counted"
        );
    }

    /// A branch row of `check` at the head's tree and key, as a run shipped
    /// `base_commit`'s entry without a finding set wrote it: a clean tree
    /// green, any other tree a named non-verdict. `tree` is `None` for a run
    /// past the finding cap.
    async fn record_branch_row(
        db: &LocalDb,
        (check_name, parser): (&str, &str),
        tree: Option<&[&str]>,
        base_commit: &str,
        missing: bool,
    ) {
        let unverified =
            (missing && tree.is_none_or(|tree| !tree.is_empty())).then_some("no baseline for main");
        let mut baseline = serde_json::json!({
            "base": "main", "commit": base_commit, "tree": "base-tree", "inputHash": BASE_INPUT
        });
        if missing {
            baseline["missing"] = "no recorded finding set".into();
        }
        let document = serde_json::json!({
            "schemaVersion": 1, "parser": parser, "complete": true, "selection": "unknown",
            "passed": 0, "failed": 0, "skipped": 0, "failures": [], "unverified": unverified,
            "lintFindings": { "tree": tree, "baseline": baseline }
        });
        db.execute(
            "INSERT INTO check_result_cache(project_id, tree_hash, input_hash, check_name,
                     exit_code, passed, output_tail, duration_ms, ran_at, target_results_json)
                 VALUES ('project-a', ?1, ?2, ?3, 0, 1, 'as run', 1, 10, ?4)",
            (
                HEAD_TREE,
                HEAD_INPUT,
                check_name.to_string(),
                document.to_string(),
            ),
        )
        .await
        .unwrap();
    }

    /// The base's own whole-tree row lands with `findings`.
    async fn land_base(db: &LocalDb, check: (&str, &str), findings: &[&str]) {
        record_row(
            db,
            check,
            BASE_INPUT,
            Some(crate::execution::check_identity::gating_platform()),
            20,
            findings,
        )
        .await;
    }

    /// The row the shared head-verdict computation shows for `check_name` at
    /// a head whose merge base is `base`.
    fn head_lane(db: &Arc<LocalDb>, check_name: &str, base: &str) -> Option<CheckResultCacheEntry> {
        head_lane_with(db, check_name, base, &[], None).map(|lane| lane.row)
    }

    /// [`head_lane`] with the keys earlier runner builds made for the head,
    /// and the head's base keyed for each subtracting check.
    fn head_lane_with(
        db: &Arc<LocalDb>,
        check_name: &str,
        base: &str,
        earlier_builds: &[crate::execution::cache::BuildInputHashes],
        base_lint: Option<&ReaderBaseKeys>,
    ) -> Option<crate::execution::checks_status::LaneRow> {
        let command = match check_name {
            "lint" => "command: bun run check:lint\n",
            _ => "command: bun run check:rust\n",
        };
        let checks = HashMap::from([(
            check_name.to_string(),
            serde_yaml::from_str::<CheckCommand>(command).unwrap(),
        )]);
        let input_hashes = HashMap::from([(check_name.to_string(), HEAD_INPUT.to_string())]);
        let revision = ConfigRevision::InTreeCommit("head".into());
        let mut lanes = crate::execution::checks::head_verdicts(
            db.clone(),
            "project-a",
            &checks,
            crate::execution::cache::HeadVerdictKeys {
                base_lint,
                tree_hash: HEAD_TREE,
                input_hashes: &input_hashes,
                job_id: "job",
                commit_sha: "head",
                base_commit: Some(base),
                earlier_builds,
                governing_revision: &revision,
                expected_toolchain: "",
            },
        )
        .unwrap();
        assert!(lanes.len() <= 1);
        lanes.pop()
    }

    fn evidence(row: &CheckResultCacheEntry) -> crate::execution::checks_status::VerdictEvidence {
        let parsed = row
            .target_results_json
            .as_deref()
            .and_then(|json| serde_json::from_str::<ParsedCheckResult>(json).ok());
        crate::execution::checks_status::verdict_evidence(row.passed, parsed.as_ref())
    }

    fn is_unverified(row: &CheckResultCacheEntry) -> bool {
        matches!(
            evidence(row),
            crate::execution::checks_status::VerdictEvidence::Unverified(_)
        )
    }

    /// cairn/9077: a lane ran before its base's set was recorded, so it
    /// recorded its tree's set and no verdict. When the base's row lands, the
    /// head's lane reads as the tree judged against that set, passed exactly
    /// when the tree adds nothing, for each subtracting check, with nothing
    /// run again.
    #[tokio::test]
    async fn a_lane_recorded_before_its_base_set_is_judged_when_the_set_lands() {
        use crate::execution::checks_status::VerdictEvidence;
        for check in [LINT, RUST_LINT] {
            for (base_set, expected) in [
                (&["f|r|a.rs|old"][..], VerdictEvidence::Verified),
                (&[][..], VerdictEvidence::Failed),
            ] {
                let db = Arc::new(crate::execution::cache::testing::cache_db().await);
                record_branch_row(&db, check, Some(&["f|r|a.rs|old"]), "base", true).await;
                let before = head_lane(&db, check.0, "base").unwrap();
                assert!(is_unverified(&before), "{check:?}: no set, no verdict");

                land_base(&db, check, base_set).await;
                let after = head_lane(&db, check.0, "base").unwrap();
                assert_eq!(evidence(&after), expected, "{check:?} over {base_set:?}");
                let parsed: ParsedCheckResult =
                    serde_json::from_str(after.target_results_json.as_deref().unwrap()).unwrap();
                let names: Vec<&str> = parsed.failures.iter().map(|f| f.name.as_str()).collect();
                if expected == VerdictEvidence::Failed {
                    assert_eq!(names, ["a.rs r"], "{check:?}");
                    assert_eq!(after.exit_code, 1);
                } else {
                    assert!(names.is_empty(), "{check:?}");
                }
            }
        }
    }

    /// cairn/9077 with cairn/9097: a lint lane an earlier Cairn build recorded
    /// at the head's tree, before its base's set existed, is credited under
    /// the key that build made, then judged against the base's set as it lands,
    /// still naming the build that recorded it.
    #[tokio::test]
    async fn an_earlier_builds_lint_row_is_credited_then_judged_against_the_base_set_now() {
        use crate::execution::checks_status::VerdictEvidence;
        let build = "source-v1:earlier-build";
        for check in [LINT, RUST_LINT] {
            let db = Arc::new(crate::execution::cache::testing::cache_db().await);
            record_branch_row(&db, check, Some(&["f|r|a.rs|old"]), "base", true).await;
            db.execute(
                "UPDATE check_result_cache SET input_hash = 'earlier-input' WHERE input_hash = ?1",
                (HEAD_INPUT,),
            )
            .await
            .unwrap();
            let earlier = [crate::execution::cache::BuildInputHashes {
                build: build.to_string(),
                input_hashes: HashMap::from([(check.0.to_string(), "earlier-input".to_string())]),
            }];
            assert_eq!(
                head_lane(&db, check.0, "base"),
                None,
                "{check:?}: this build's key alone finds nothing"
            );
            let before = head_lane_with(&db, check.0, "base", &earlier, None).unwrap();
            assert!(is_unverified(&before.row), "{check:?}: no set, no verdict");
            assert_eq!(before.earlier_build.as_deref(), Some(build));

            land_base(&db, check, &["f|r|a.rs|old"]).await;
            let after = head_lane_with(&db, check.0, "base", &earlier, None).unwrap();
            assert_eq!(evidence(&after.row), VerdictEvidence::Verified, "{check:?}");
            assert_eq!(after.earlier_build.as_deref(), Some(build), "{check:?}");
        }
    }

    /// A clean tree passes against no base set, an empty one and a non-empty
    /// one, and against a base other than the reader's.
    #[tokio::test]
    async fn a_clean_tree_passes_over_every_base() {
        use crate::execution::checks_status::VerdictEvidence;
        for check in [LINT, RUST_LINT] {
            for base_set in [None, Some(&[][..]), Some(&["f|r|a.rs|m"][..])] {
                let db = Arc::new(crate::execution::cache::testing::cache_db().await);
                record_branch_row(&db, check, Some(&[]), "base", true).await;
                if let Some(set) = base_set {
                    land_base(&db, check, set).await;
                }
                for reader in ["base", "another-base"] {
                    let lane = head_lane(&db, check.0, reader).unwrap();
                    assert_eq!(
                        evidence(&lane),
                        VerdictEvidence::Verified,
                        "{check:?} over {base_set:?} read from {reader}"
                    );
                }
            }
        }
    }

    /// A row past the finding cap recorded no tree set, so it cannot be
    /// judged again: it stands while its base is as it was judged against,
    /// and stops answering when a set lands for a base it found without one.
    #[tokio::test]
    async fn a_row_without_a_tree_set_is_not_judged_again() {
        for check in [LINT, RUST_LINT] {
            let db = Arc::new(crate::execution::cache::testing::cache_db().await);
            record_branch_row(&db, check, None, "base", true).await;
            let before = head_lane(&db, check.0, "base").unwrap();
            assert!(is_unverified(&before));
            assert_eq!(before.output_tail, "as run", "returned as recorded");
            land_base(&db, check, &[]).await;
            assert_eq!(
                words(&head_lane(&db, check.0, "base").unwrap()),
                "unverified \u{2014} judged against main @ base before its finding set was recorded, and the run recorded no tree set to judge again",
                "{check:?}: kept as no verdict, never dropped"
            );

            let db = Arc::new(crate::execution::cache::testing::cache_db().await);
            record_branch_row(&db, check, None, "base", false).await;
            land_base(&db, check, &["f|r|a.rs|m"]).await;
            let judged_with_a_set = head_lane(&db, check.0, "base").unwrap();
            assert_eq!(judged_with_a_set.output_tail, "as run", "{check:?}");
        }
    }

    const READER_INPUT: &str = "reader-input";
    const PORT_FINDING: &str = "clippy|type_complexity|port.rs|very complex type used";

    /// The reading head's base, `base`, keyed for `check_name`.
    fn reader_keys(check_name: &str) -> ReaderBaseKeys {
        ReaderBaseKeys::from([(
            check_name.to_string(),
            LintBaselineRecord {
                base: "main".to_string(),
                commit: "base".to_string(),
                tree: "reader-tree".to_string(),
                input_hash: READER_INPUT.to_string(),
                inherited: None,
                resolved: None,
                missing: None,
            },
        )])
    }

    /// The reading head's base's own whole-tree row lands with `findings`.
    async fn land_reader_base(db: &LocalDb, check: (&str, &str), findings: &[&str]) {
        record_row(
            db,
            check,
            READER_INPUT,
            Some(crate::execution::check_identity::gating_platform()),
            20,
            findings,
        )
        .await;
    }

    /// The lane a head whose base is `base`, keyed by `keys`, reads.
    fn reading_lane(
        db: &Arc<LocalDb>,
        check_name: &str,
        keys: Option<&ReaderBaseKeys>,
    ) -> Option<CheckResultCacheEntry> {
        head_lane_with(db, check_name, "base", &[], keys).map(|lane| lane.row)
    }

    fn words(row: &CheckResultCacheEntry) -> String {
        evidence(row).words()
    }

    /// The testing thread's ruling (cairn/9072's shape): a row's tree set does
    /// not depend on the base it subtracted, so a row that subtracted another
    /// base is judged against the head's base: red naming the finding the
    /// head's base lacks, green with it inherited when the base holds it.
    #[tokio::test]
    async fn a_row_that_subtracted_another_base_is_judged_against_the_heads_base() {
        use crate::execution::checks_status::VerdictEvidence;
        for check in [LINT, RUST_LINT] {
            let keys = reader_keys(check.0);
            let db = Arc::new(crate::execution::cache::testing::cache_db().await);
            record_branch_row(&db, check, Some(&[PORT_FINDING]), "other", true).await;
            land_reader_base(&db, check, &[]).await;
            let lane = reading_lane(&db, check.0, Some(&keys)).unwrap();
            assert_eq!(evidence(&lane), VerdictEvidence::Failed, "{check:?}");
            let parsed: ParsedCheckResult =
                serde_json::from_str(lane.target_results_json.as_deref().unwrap()).unwrap();
            let names: Vec<&str> = parsed.failures.iter().map(|f| f.name.as_str()).collect();
            assert_eq!(names, ["port.rs type_complexity"], "{check:?}");

            let db = Arc::new(crate::execution::cache::testing::cache_db().await);
            record_branch_row(&db, check, Some(&[PORT_FINDING]), "other", true).await;
            land_reader_base(&db, check, &[PORT_FINDING]).await;
            let lane = reading_lane(&db, check.0, Some(&keys)).unwrap();
            assert_eq!(evidence(&lane), VerdictEvidence::Verified, "{check:?}");
            let parsed: ParsedCheckResult =
                serde_json::from_str(lane.target_results_json.as_deref().unwrap()).unwrap();
            let baseline = parsed.lint_findings.unwrap().baseline.unwrap();
            assert_eq!(
                (baseline.commit.as_str(), baseline.inherited),
                ("base", Some(1)),
                "{check:?}: named against the head's base"
            );
        }
    }

    /// A row that subtracted another base is never read as absent: with no
    /// set for the head's base it is no verdict naming that base (a clean tree
    /// still passes), past the finding cap it names both bases, and with no
    /// key for the head's base it is judged against its own and says so. Only
    /// a head with no row reads as having none.
    #[tokio::test]
    async fn a_row_that_subtracted_another_base_always_answers_the_head() {
        use crate::execution::checks_status::VerdictEvidence;
        for check in [LINT, RUST_LINT] {
            let keys = reader_keys(check.0);
            let db = Arc::new(crate::execution::cache::testing::cache_db().await);
            assert_eq!(reading_lane(&db, check.0, Some(&keys)), None, "no row");
            record_branch_row(&db, check, Some(&[PORT_FINDING]), "other", true).await;
            assert_eq!(
                words(&reading_lane(&db, check.0, Some(&keys)).unwrap()),
                "unverified \u{2014} no baseline for main tree reader-tree (no recorded result carries a finding set for its inputs)",
                "{check:?}"
            );
            let unkeyed = reading_lane(&db, check.0, None).unwrap();
            assert!(is_unverified(&unkeyed), "{check:?}");
            assert!(
                unkeyed
                    .output_tail
                    .contains("this head's base base has no lint key"),
                "{check:?}: {}",
                unkeyed.output_tail
            );

            let db = Arc::new(crate::execution::cache::testing::cache_db().await);
            record_branch_row(&db, check, Some(&[]), "other", true).await;
            let clean = reading_lane(&db, check.0, Some(&keys)).unwrap();
            assert_eq!(evidence(&clean), VerdictEvidence::Verified, "{check:?}");

            let db = Arc::new(crate::execution::cache::testing::cache_db().await);
            record_branch_row(&db, check, None, "other", true).await;
            land_reader_base(&db, check, &[]).await;
            assert_eq!(
                words(&reading_lane(&db, check.0, Some(&keys)).unwrap()),
                "unverified \u{2014} judged against main @ other, not this head's base base",
                "{check:?}"
            );
        }
    }

    /// The issue's criterion: one lint row that is no verdict reads in the
    /// same words on `/checks`, in the settlement wake, on its observation
    /// page and in the thread census, and when its base's set lands every one
    /// of them reads the verdict it judges, the observation naming what the
    /// run recorded. (The settle notice and the merge reply are held to the
    /// same words in their own modules.)
    #[tokio::test]
    async fn one_unverified_lint_row_reads_the_same_on_every_surface() {
        use super::fixture::REASON;
        use crate::execution::checks_status::{
            format_check_wake_body, job_observation_verdicts, observation_verdict, LaneRow,
            VerdictState,
        };
        let expected = format!("unverified \u{2014} {REASON}");
        let db = crate::execution::cache::testing::cache_db().await;
        super::fixture::record_unverified_lint_observation(&db);
        let projection = || {
            crate::execution::cache::get_check_result_observation_by_id(
                db.clone(),
                "project-a",
                "obs-lint",
            )
            .unwrap()
            .unwrap()
        };

        let lane = head_lane(&db, "rust-lint", "base").unwrap();
        assert_eq!(words(&lane), expected, "/checks");
        let wake = format_check_wake_body(
            &[LaneRow::from(lane)],
            &[],
            &[],
            &BTreeMap::new(),
            &HashMap::new(),
            None,
        )
        .unwrap();
        assert!(
            wake.contains(&format!("\u{2298} rust-lint \u{2014} {expected}")),
            "{wake}"
        );
        let page = observation_verdict(db.clone(), "project-a", (&projection()).into()).unwrap();
        assert_eq!(page.words, expected, "observation page");
        assert_eq!(page.recorded, None);
        let census = job_observation_verdicts(
            &db,
            vec![("job-1".to_string(), "rust-lint".to_string(), 100)],
        )
        .await
        .unwrap();
        let census = census[0].as_ref().unwrap();
        assert_eq!(
            (census.state, census.words.as_str()),
            (VerdictState::Unverified, expected.as_str())
        );

        land_base(&db, RUST_LINT, &[]).await;
        assert_eq!(
            words(&head_lane(&db, "rust-lint", "base").unwrap()),
            "failed"
        );
        let page = observation_verdict(db.clone(), "project-a", (&projection()).into()).unwrap();
        assert_eq!(page.words, "failed");
        assert_eq!(
            page.recorded,
            Some(format!("{expected} (judged now against base base)"))
        );
        assert!(
            page.report
                .iter()
                .any(|line| line.contains("port.rs type_complexity")),
            "{:?}",
            page.report
        );

        // A later run replaces the cache slot that projected the observation:
        // its stored result still carries what judges it, so it keeps its
        // verdict rather than falling back to what the run declared.
        db.execute(
            "DELETE FROM check_result_cache WHERE source_observation_id = 'obs-lint'",
            (),
        )
        .await
        .unwrap();
        let page = observation_verdict(db.clone(), "project-a", (&projection()).into()).unwrap();
        assert_eq!(page.words, "failed", "observation page past its cache slot");
        assert_eq!(
            page.recorded,
            Some(format!("{expected} (judged now against base base)"))
        );
        let census = job_observation_verdicts(
            &db,
            vec![("job-1".to_string(), "rust-lint".to_string(), 100)],
        )
        .await
        .unwrap();
        assert_eq!(
            census[0].as_ref().map(|verdict| verdict.state),
            Some(VerdictState::Failed),
            "census past its cache slot"
        );
    }

    /// Each entry is found by its parser, so no two subtracting checks may
    /// share one.
    #[test]
    fn every_subtracting_check_names_its_own_parser() {
        let parsers: BTreeSet<&str> = BASE_SUBTRACTING_CHECKS
            .iter()
            .map(|(_, parser)| *parser)
            .collect();
        assert_eq!(parsers.len(), BASE_SUBTRACTING_CHECKS.len());
        assert!(parsers
            .iter()
            .all(|parser| crate::execution::check_parsers::is_lint_parser(parser)));
    }

    /// A lint result in the stored shape: `tree` recorded, declared
    /// `unverified` when given, with `failures` named.
    fn lint_result(
        parser: &str,
        tree: &[&str],
        unverified: Option<&str>,
        failures: &[&str],
    ) -> ParsedCheckResult {
        let failures: Vec<_> = failures
            .iter()
            .map(|name| serde_json::json!({ "name": name }))
            .collect();
        serde_json::from_value(serde_json::json!({
            "schemaVersion": 1, "parser": parser, "complete": true, "selection": "unknown",
            "passed": 0, "failed": failures.len(), "skipped": 0, "failures": failures,
            "unverified": unverified,
            "lintFindings": { "tree": tree }
        }))
        .unwrap()
    }

    fn changed(paths: &[&str]) -> BTreeSet<String> {
        paths.iter().map(|path| path.to_string()).collect()
    }

    const CITATION: &str = "[rust-lint@1542233c033a](cairn://p/cairn/check-observations/424649)";

    #[test]
    fn an_unverified_lane_lists_its_branch_diff_findings_first() {
        let parsed = lint_result(
            RUST_LINT_PARSER,
            &[
                "clippy|dead_code|src/a.rs|function `bar` is never used",
                "clippy|needless_borrow|src/z.rs|the borrowed expression",
                "clippy|dead_code|src/a.rs|function `bar` is never used",
            ],
            Some("no baseline for main"),
            &[],
        );
        let findings =
            unattributed_findings("rust-lint", &parsed, Some(&changed(&["src/z.rs"]))).unwrap();
        assert_eq!(findings.total, 3);
        assert_eq!(findings.in_branch_diff, Some(1));
        assert_eq!(
            findings.lines(Some(CITATION)),
            [
                "3 clippy finding(s) in the tree, 1 in branch diff",
                "[in branch diff] src/z.rs needless_borrow \u{2014} the borrowed expression",
                "src/a.rs dead_code \u{2014} function `bar` is never used (\u{d7}2)",
            ]
        );

        let eslint = lint_result(
            ESLINT_PARSER,
            &["eslint|no-unused-vars|src/app.ts|x is unused"],
            Some("no baseline for main"),
            &[],
        );
        let findings =
            unattributed_findings("lint", &eslint, Some(&changed(&["src/app.ts"]))).unwrap();
        assert_eq!(
            findings.lines(None),
            [
                "1 eslint finding(s) in the tree, 1 in branch diff",
                "[in branch diff] src/app.ts no-unused-vars \u{2014} x is unused",
            ]
        );
    }

    /// A multiline rustc message stays inside its one list item, clipped;
    /// the fingerprint it came from is untouched.
    #[test]
    fn a_multiline_message_lists_on_one_clipped_line() {
        let message = format!(
            "use of deprecated function\n  = note: {}\n  = help: see the docs",
            "x".repeat(400)
        );
        let print = format!("clippy|deprecated|src/a.rs|{message}");
        let parsed = lint_result(RUST_LINT_PARSER, &[&print], Some("no baseline"), &[]);
        let findings = unattributed_findings("rust-lint", &parsed, None).unwrap();
        assert_eq!(findings.shown[0].message.as_deref(), Some(message.as_str()));
        let line = &findings.lines(None)[1];
        assert!(!line.contains('\n'), "{line}");
        assert!(
            line.starts_with("src/a.rs deprecated \u{2014} use of deprecated function = note: xxx"),
            "{line}"
        );
        assert!(line.ends_with("x\u{2026}"), "{line}");
        let message_shown = line.split(" \u{2014} ").nth(1).unwrap();
        assert_eq!(
            message_shown.chars().count(),
            LINT_FINDING_TEXT_CHARS + 1,
            "{line}"
        );
    }

    #[test]
    fn unknown_changed_files_tag_nothing() {
        let parsed = lint_result(
            RUST_LINT_PARSER,
            &["clippy|dead_code|src/a.rs|", "not a fingerprint"],
            Some("no baseline for main"),
            &[],
        );
        let findings = unattributed_findings("rust-lint", &parsed, None).unwrap();
        assert_eq!(findings.in_branch_diff, None);
        assert_eq!(
            findings.lines(None),
            [
                "2 clippy finding(s) in the tree",
                "not a fingerprint",
                "src/a.rs dead_code",
            ]
        );
    }

    #[test]
    fn findings_beyond_the_bound_are_counted_with_multiplicity() {
        let prints: Vec<String> = (0..LINT_FINDINGS_SHOWN + 2)
            .map(|index| format!("clippy|rule|src/f{index}.rs|m"))
            .chain([format!("clippy|rule|src/f{}.rs|m", LINT_FINDINGS_SHOWN + 1)])
            .collect();
        let prints: Vec<&str> = prints.iter().map(String::as_str).collect();
        let parsed = lint_result(RUST_LINT_PARSER, &prints, Some("no baseline"), &[]);
        let findings = unattributed_findings("rust-lint", &parsed, Some(&changed(&[]))).unwrap();
        assert_eq!(findings.shown.len(), LINT_FINDINGS_SHOWN);
        assert_eq!(findings.more, 3, "two distinct left out, one of them twice");
        let lines = findings.lines(Some(CITATION));
        assert_eq!(lines.len(), LINT_FINDINGS_SHOWN + 2);
        assert_eq!(
            lines[0],
            format!(
                "{} clippy finding(s) in the tree, 0 in branch diff",
                prints.len()
            )
        );
        assert_eq!(
            lines.last().unwrap(),
            &format!("\u{2026} and 3 more: {CITATION}")
        );
        assert_eq!(
            findings.lines(None).last().unwrap(),
            "\u{2026} and 3 more on the lane's observation"
        );
    }

    /// Only a lint result that is no verdict for want of a base set lists its
    /// tree: a verdict, judged or whole-tree, says what it says already.
    #[test]
    fn only_an_unverified_lint_result_has_unattributed_findings() {
        let finding = "clippy|rule|src/a.rs|m";
        let unverified = Some("no baseline for main");
        let changed = changed(&["src/a.rs"]);
        let none = |name: &str, parsed: ParsedCheckResult| {
            unattributed_findings(name, &parsed, Some(&changed)).is_none()
        };
        assert!(none(
            "rust-lint",
            lint_result(RUST_LINT_PARSER, &[], unverified, &[])
        ));
        assert!(
            none(
                "rust-lint",
                lint_result(RUST_LINT_PARSER, &[finding], None, &[])
            ),
            "a whole-tree or judged-clean result"
        );
        assert!(
            none(
                "rust-lint",
                lint_result(RUST_LINT_PARSER, &[finding], unverified, &["src/a.rs rule"])
            ),
            "a judged failure"
        );
        assert!(
            none(
                "lint",
                lint_result(RUST_LINT_PARSER, &[finding], unverified, &[])
            ),
            "another check's parser"
        );
        assert!(none(
            "rust-tests",
            lint_result(RUST_LINT_PARSER, &[finding], unverified, &[])
        ));
        let mut incomplete = lint_result(RUST_LINT_PARSER, &[finding], unverified, &[]);
        incomplete.complete = false;
        assert!(none("rust-lint", incomplete));
    }
}
