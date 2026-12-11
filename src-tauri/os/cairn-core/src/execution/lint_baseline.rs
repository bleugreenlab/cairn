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
//! A lane's verdict is a function of its own entry, so its result key folds
//! that entry and no other (`ChangeBasis::Against::base_findings` in
//! `execution::checks`): every caller resolves the document once, with
//! [`lint_baseline_for`], and both keys and ships that one value. Two bases
//! whose recorded sets differ, or a base whose set arrives after a run recorded
//! its absence, never share a verdict. The own-base document gives no check an
//! entry, so a run of the base keys exactly as it did before the set existed,
//! which is what lets the lookup below name a base's own whole-tree row.

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::path::Path;
use std::sync::Arc;

use cairn_config::project_source::ConfigRevision;

use crate::config::project_settings::{CheckCommand, ExecutionProjectPolicy};
use crate::execution::check_parsers::{ESLINT_PARSER, RUST_LINT_PARSER};
use crate::execution::checks::{check_input_hash, checks_contract_at_commit};
use crate::execution::inputs::{ResolvedInputs, TreeBlobs, TreeSnapshot, WitnessedBlobs};
use crate::jj::{logical_tree_hash, tree_entries, JjEnv};
use crate::storage::LocalDb;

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

#[cfg(test)]
mod tests {
    use super::*;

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
        let db = Arc::new(crate::storage::migrated_test_db("lint-baseline-own-base.db").await);
        let jj = crate::jj::environment("jj", dir.path());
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
}
