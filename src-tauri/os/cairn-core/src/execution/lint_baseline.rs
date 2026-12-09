//! The base finding set a branch's `lint` lane subtracts (cairn/5851).
//!
//! A whole-tree lint is the right verdict for main and the wrong one for a
//! branch: while main carries an error, every branch cut from it is red before
//! its builder writes a line, so an error the branch adds never changes the
//! glyph. So on a branch the lane's script (`scripts/check-lint.ts`) judges
//! only what the branch adds over its merge base, and this module hands it the
//! merge base's findings.
//!
//! They come from the store, not from a second lint in the cell. Every eslint
//! result records its tree's whole finding set (`lintFindings.tree` in
//! `target_results_json`), so the main cadence's lint row over a main tip, or
//! any other lane's row over a tree with the same lint inputs, is that tree's
//! baseline. The base is keyed by its lint input key under the definition that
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
//! `*_CONTENT` variable like the other check transports. It is shipped only
//! when the base is not the head: a run of main against main (the cadence, a
//! `--branch main` baseline) carries none and gets the whole-tree verdict. A
//! base whose finding set is not recorded still ships, naming what is missing,
//! so the script reports no verdict instead of the whole tree's red.
//!
//! The lane's verdict is a function of that set, so its result key folds it
//! (`ChangeBasis::Against::base_findings` in `execution::checks`): every
//! caller resolves the set once, with [`lint_baseline_for`], and both keys and
//! ships that one value. Two bases whose recorded sets differ, or a base whose
//! set arrives after a run recorded its absence, never share a verdict. A run
//! that ships no set keys exactly as it did before the set existed, which is
//! what lets the lookup below name a base's own whole-tree row.

use std::collections::HashMap;
use std::path::Path;
use std::sync::Arc;

use cairn_config::project_source::ConfigRevision;

use crate::config::project_settings::{CheckCommand, ExecutionProjectPolicy};
use crate::execution::checks::{check_input_hash, checks_contract_at_commit};
use crate::execution::inputs::{ResolvedInputs, TreeBlobs, TreeSnapshot};
use crate::jj::{logical_tree_hash, tree_entries, JjEnv};
use crate::storage::LocalDb;

/// The transport variable the runner sets; the executor writes it to the file
/// named by [`LINT_BASELINE_ENV`].
pub(crate) const LINT_BASELINE_CONTENT_ENV: &str = "CAIRN_CHECK_LINT_BASELINE_CONTENT";
/// Mirrors `LINT_BASELINE_ENV` in scripts/lib/eslint-lint-result.ts.
pub(crate) const LINT_BASELINE_ENV: &str = "CAIRN_CHECK_LINT_BASELINE";

/// The checks whose branch verdict is the findings they add over their base.
const BASE_SUBTRACTING_CHECKS: &[&str] = &["lint"];

/// Whether `check_name`'s lane is judged against its base's recorded findings.
pub(crate) fn subtracts_base_findings(check_name: &str) -> bool {
    BASE_SUBTRACTING_CHECKS.contains(&check_name)
}

/// The JSON the script reads (`LintBaselineInput` in eslint-lint-result.ts).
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

/// The base finding set a run of `checks` ships, or `None` when none of them
/// subtracts its base or the base is the head. The one value both the run's
/// transport ([`lint_baseline_env`]) and its result key read.
///
/// Synchronous: it reads the object database, the tree, and the store, so
/// async callers run it on the blocking pool.
pub(crate) fn lint_baseline_for<'n>(
    source: &LintBaselineSource<'_>,
    db: Arc<LocalDb>,
    project_id: &str,
    checks: impl IntoIterator<Item = &'n str>,
) -> Option<LintBaselineTransport> {
    let check_name = checks
        .into_iter()
        .find(|name| subtracts_base_findings(name))?;
    if source.base == source.head {
        return None;
    }
    Some(lint_baseline(source, db, project_id, check_name))
}

/// The `(variable, content)` pair a check batch carries for `transport`.
pub(crate) fn lint_baseline_env(transport: &LintBaselineTransport) -> (String, String) {
    let content = serde_json::to_string(transport).expect("the baseline transport serializes");
    (LINT_BASELINE_CONTENT_ENV.to_string(), content)
}

fn short(commit: &str) -> &str {
    &commit[..commit.len().min(12)]
}

/// The base's recorded finding set for `check_name`, or the reason there is
/// none. Every failure is folded into `missing`: a baseline that cannot be read
/// is a named absence for the script to report, not a reason to fail the lane.
pub(crate) fn lint_baseline(
    source: &LintBaselineSource<'_>,
    db: Arc<LocalDb>,
    project_id: &str,
    check_name: &str,
) -> LintBaselineTransport {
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
    let missing = |mut transport: LintBaselineTransport, why: String| {
        transport.missing = Some(why);
        transport
    };
    match logical_tree_hash(source.jj, source.repository, source.base) {
        Ok(tree) => transport.tree = tree,
        Err(error) => return missing(transport, format!("the base tree is unreadable: {error}")),
    }
    let base_contract;
    let (checks, extra_inputs, workspace_policy) = match source.governing {
        BaselineGoverning::InTree => {
            // The project's selected source, as every InTree reader takes it; an
            // InTree context opens no store, so nothing here reads a HEAD.
            let context =
                match crate::config::project_source_context::ProjectSourceContext::load_blocking(
                    &db, project_id,
                ) {
                    Ok(context) => context,
                    Err(error) => return missing(transport, error),
                };
            if context.is_workspace() {
                return missing(
                    transport,
                    "the lane was sealed under InTree but the project now selects Workspace"
                        .to_string(),
                );
            }
            let Some(contract) =
                checks_contract_at_commit(&context.source(), source.object_repository, source.base)
            else {
                return missing(
                    transport,
                    "the base declares no readable checks contract".to_string(),
                );
            };
            base_contract = contract.contract;
            (&base_contract.checks, &base_contract.extra_inputs, None)
        }
        BaselineGoverning::Workspace(sealed) => {
            if let Err(error) = sealed.revision.validate_for_project(project_id) {
                return missing(transport, error);
            }
            (&sealed.checks, &sealed.extra_inputs, Some(&sealed.policy))
        }
    };
    let Some(check) = checks.get(check_name) else {
        return missing(
            transport,
            format!("the base declares no `{check_name}` check"),
        );
    };
    let entries = tree_entries(source.jj, source.repository, source.base).ok();
    let blobs = TreeBlobs {
        jj: source.jj,
        repository: source.repository,
    };
    let snapshot = TreeSnapshot::new(entries.as_deref(), &blobs);
    let inputs = ResolvedInputs::resolve(checks, extra_inputs, &snapshot);
    // The base's row was recorded by a run of the base itself, against a change
    // this lookup does not know. A base-subtracting check is not base-relative,
    // so its key never reads the change, and that run shipped no finding set,
    // so its key folds none: the lookup names it with an unknown change, which
    // folds neither.
    let input_hash = check_input_hash(
        check,
        inputs.for_check(check_name),
        entries.as_deref(),
        &transport.tree,
        crate::execution::checks::CheckChange::unknown(check_name),
    );
    transport.input_hash = match workspace_policy {
        Some(policy) => crate::execution::check_identity::workspace_input_hash(
            &input_hash,
            check,
            policy,
            extra_inputs,
        ),
        None => input_hash,
    };
    match crate::execution::cache::latest_lint_tree_findings(
        db,
        project_id,
        check_name,
        &transport.input_hash,
        workspace_policy.is_some(),
    ) {
        Ok(Some(fingerprints)) => {
            transport.fingerprints = Some(fingerprints);
            transport
        }
        Ok(None) => missing(
            transport,
            "no recorded lint result carries a finding set for its inputs".to_string(),
        ),
        Err(error) => missing(transport, format!("the store could not be read: {error}")),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_transport_is_the_shape_the_script_reads() {
        let transport = LintBaselineTransport {
            base: "main".to_string(),
            commit: "c".to_string(),
            tree: "t".to_string(),
            input_hash: "i".to_string(),
            fingerprints: None,
            missing: Some("why".to_string()),
        };
        assert_eq!(
            serde_json::to_value(&transport).unwrap(),
            serde_json::json!({
                "base": "main", "commit": "c", "tree": "t", "inputHash": "i",
                "fingerprints": null, "missing": "why"
            })
        );
    }
}
