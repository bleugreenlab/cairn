//! Promotion of a landed merge-queue batch observation into main's ledger
//! (docs/checks.md, "Promotion to main's ledger").
//!
//! The merge queue runs a batch's checks on the candidate commit and then lands
//! it. When the landed commit holds the tree the batch observed, the batch's
//! green whole-scope row is main's verdict for that tree, and running the same
//! lane again after the merge would only repeat it. [`promote_landed_batch_observation`]
//! records that, after proving it from nothing but ids: the observation, the
//! landed commit's tree and ancestry, and the lane contract main would seal at
//! the landed commit. It never copies the observation. Main's readers resolve
//! a promotion to the source row with its commit and governing revision
//! projected to the landed ones ([`super::load_promoted_row`]), so witness ids,
//! test results, audit findings and compile diagnostics are the source's own.
//!
//! A green *filtered* batch row is recorded as a receipt instead. A receipt
//! never counts as main's result anywhere; it only lets the cadence skip the
//! immediate per-merge run of that lane ([`merge_deferred_by_receipt`]),
//! leaving whole-suite coverage to a later trigger.

// The merge-queue coordinator (cairn/9427) is this API's caller; until it
// lands, only the readers and the tests reach it.
#![allow(dead_code)]

use super::*;
use cairn_db::storage::check_promotions::{
    self, LedgerEntry, LedgerKind, LedgerWrite, StoredRevision,
};

/// The cadence a merge-queue batch observation records.
pub(crate) const MERGE_QUEUE_CADENCE: &str =
    crate::execution::checks::CheckConsumer::MergeQueue.cadence();

/// Where the batch landed, as the coordinator observed it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TargetReceipt {
    /// The default branch's commit the batch was built on.
    pub base_oid: String,
    /// The commit the default branch now holds.
    pub landed_oid: String,
    /// The landed commit's tree.
    pub tree_oid: String,
    pub publication_id: String,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum PromotionDisposition {
    /// Main's verdict for the lane at the landed commit is now the source
    /// observation itself: `authoritative_observation_id` is its id.
    PromotedFull {
        authoritative_observation_id: String,
        already_present: bool,
    },
    /// A green filtered batch row, recorded only as a scheduling receipt.
    RecordedFilteredBatch {
        observation_id: String,
        already_present: bool,
    },
}

/// Which part of the lane's sealed contract differed.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SealField {
    InputHash,
    ConfigRevision,
    Platform,
    Environment,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum PromotionError {
    /// No `merge_queue` observation with this id in this project.
    ObservationNotFound,
    /// Not a strict green: a failed verdict or exit, a failing test, a gating
    /// audit finding, or a pass that needed a retry.
    NotGreen {
        reason: String,
    },
    /// Not the whole selection: incomplete, deferred tests, a partial, empty
    /// or unknown selection where a full one is required, or no tests.
    Incomplete {
        reason: String,
    },
    /// Not reusable evidence: marked so, or written under an older result
    /// schema.
    NotReusable {
        reason: String,
    },
    TreeMismatch {
        expected: String,
        found: String,
    },
    /// The landed commit is not one main holds on its first-parent chain, or
    /// the base is not its ancestor.
    TargetNotLanded {
        reason: String,
    },
    ContractSealMismatch {
        field: SealField,
        expected: String,
        found: String,
    },
    /// A read of the database or the store failed. Retry; this is not a
    /// judgement of the observation.
    Unavailable(String),
}

impl PromotionError {
    /// Whether the observation was judged and refused, so retrying the same
    /// call cannot succeed.
    pub fn is_rejection(&self) -> bool {
        !matches!(self, Self::Unavailable(_))
    }
}

impl std::fmt::Display for PromotionError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::ObservationNotFound => {
                f.write_str("no merge-queue observation with this id in this project")
            }
            Self::NotGreen { reason } => write!(f, "not a strict green: {reason}"),
            Self::Incomplete { reason } => write!(f, "not the whole selection: {reason}"),
            Self::NotReusable { reason } => write!(f, "not reusable evidence: {reason}"),
            Self::TreeMismatch { expected, found } => {
                write!(f, "tree mismatch: expected {expected}, found {found}")
            }
            Self::TargetNotLanded { reason } => write!(f, "not a landing main holds: {reason}"),
            Self::ContractSealMismatch {
                field,
                expected,
                found,
            } => {
                write!(f, "{field:?} differs from the landed lane's seal: expected {expected}, found {found}")
            }
            Self::Unavailable(error) => write!(f, "unavailable: {error}"),
        }
    }
}

fn unavailable(error: impl std::fmt::Display) -> PromotionError {
    PromotionError::Unavailable(error.to_string())
}

/// The source observation as [`judge`] reads it.
#[derive(Debug, Clone)]
pub(super) struct Source {
    pub(super) row: CadenceRow,
    pub(super) check: String,
    pub(super) tree_hash: String,
    pub(super) environment_fingerprint: String,
    pub(super) verdict_environment_hash: Option<String>,
    pub(super) result_schema_version: i64,
    pub(super) reusable: bool,
    pub(super) deferred_count: i64,
    /// Tests that passed only on a retry, or were marked flaky.
    pub(super) retried_tests: i64,
}

/// What main would seal for the lane at the landed commit, with the trees.
#[derive(Debug, Clone)]
pub(super) struct Seal {
    pub(super) verdict: LaneVerdict,
    pub(super) platforms: Vec<String>,
    pub(super) input_hash: String,
    pub(super) verdict_environment_hash: String,
    pub(super) governing_revision: ConfigRevision,
    pub(super) landed_tree: String,
    pub(super) receipt_tree: String,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum Kind {
    Full,
    Filtered,
}

/// Whether `source` is main's verdict under `seal` ([`Kind::Full`]), a
/// scheduling receipt ([`Kind::Filtered`]), or neither, and why.
pub(super) fn judge(source: &Source, seal: &Seal) -> Result<Kind, PromotionError> {
    let row = &source.row;
    if seal.receipt_tree != seal.landed_tree {
        return Err(PromotionError::TreeMismatch {
            expected: seal.landed_tree.clone(),
            found: seal.receipt_tree.clone(),
        });
    }
    if source.tree_hash != seal.landed_tree {
        return Err(PromotionError::TreeMismatch {
            expected: seal.landed_tree.clone(),
            found: source.tree_hash.clone(),
        });
    }
    if !source.reusable {
        return Err(PromotionError::NotReusable {
            reason: "the observation is marked not reusable".into(),
        });
    }
    let schema = crate::execution::check_identity::CHECK_RESULT_SCHEMA_VERSION as i64;
    if source.result_schema_version != schema {
        return Err(PromotionError::NotReusable {
            reason: format!(
                "result schema version {} is not the current {schema}",
                source.result_schema_version
            ),
        });
    }
    let incomplete = |reason: String| Err(PromotionError::Incomplete { reason });
    if !row.complete {
        return incomplete("the run's own result says it did not run to completion".into());
    }
    if let Some(kind) = &row.failure_kind {
        return incomplete(format!("the run ended with a {kind:?} failure"));
    }
    if source.deferred_count > 0 {
        return incomplete(format!("{} tests were deferred", source.deferred_count));
    }
    // The producer's own statement of scope decides, for every lane kind: an
    // input key names the command that was planned, not the scope the run
    // attests it covered, so `unknown` or no selection never promotes.
    let selection = row.selection.as_deref().unwrap_or("");
    let kind = match selection {
        "filtered" => Kind::Filtered,
        "full" => Kind::Full,
        other => {
            return incomplete(format!(
                "promotion needs selection full, found {}",
                if other.is_empty() { "none" } else { other }
            ));
        }
    };
    let not_green = |reason: String| Err(PromotionError::NotGreen { reason });
    if !row.verdict_passed || row.exit_code != 0 {
        return not_green(format!("the run exited {}", row.exit_code));
    }
    if source.retried_tests > 0 {
        return not_green(format!(
            "{} tests passed only on a retry or are marked flaky",
            source.retried_tests
        ));
    }
    // A promotion must be the lane's whole-command verdict. A receipt is a
    // selected slice by definition, which the lane's classifier refuses as a
    // verdict, so it is held only to being a green that ran something.
    if kind == Kind::Full {
        match seal.verdict.classify(row.clone()) {
            CadenceVerdict::Complete(_) => {}
            CadenceVerdict::NoVerdict { cause, .. } => return incomplete(cause),
            CadenceVerdict::Death { cause, .. } => return incomplete(cause),
            other => return incomplete(format!("not a verdict: {other:?}")),
        }
    } else if seal.verdict == LaneVerdict::PerTest && row.ran() == 0 {
        return incomplete("no test produced a result".into());
    }
    if row.failed() > 0 {
        return not_green(format!("{} tests failed", row.failed()));
    }
    if row.audit_gating() > 0 {
        return not_green(format!("{} plan-audit findings gate", row.audit_gating()));
    }
    if !seal.platforms.contains(&row.platform) {
        return Err(PromotionError::ContractSealMismatch {
            field: SealField::Platform,
            expected: seal.platforms.join(", "),
            found: row.platform.clone(),
        });
    }
    let config_matches = match (&seal.governing_revision, &row.governing_revision) {
        (ConfigRevision::WorkspaceCommit { .. }, Some(source)) => {
            source == &seal.governing_revision
        }
        // The source's defining commit is the batch commit, whose tree is the
        // landed tree shown above, so its configuration bytes are the landed
        // commit's.
        (ConfigRevision::InTreeCommit(_), Some(ConfigRevision::InTreeCommit(defined))) => {
            defined == &row.commit
        }
        _ => false,
    };
    if !config_matches {
        return Err(PromotionError::ContractSealMismatch {
            field: SealField::ConfigRevision,
            expected: revision_label(Some(&seal.governing_revision)),
            found: revision_label(row.governing_revision.as_ref()),
        });
    }
    if source.verdict_environment_hash.as_deref() != Some(seal.verdict_environment_hash.as_str()) {
        return Err(PromotionError::ContractSealMismatch {
            field: SealField::Environment,
            expected: seal.verdict_environment_hash.clone(),
            found: source.verdict_environment_hash.clone().unwrap_or_default(),
        });
    }
    if kind == Kind::Full && row.input_hash != seal.input_hash {
        return Err(PromotionError::ContractSealMismatch {
            field: SealField::InputHash,
            expected: seal.input_hash.clone(),
            found: row.input_hash.clone(),
        });
    }
    Ok(kind)
}

/// The storage coordinates of a governing revision. Only an immutable
/// revision of the project governs a promotion.
fn stored_revision(revision: &ConfigRevision) -> Result<StoredRevision, String> {
    match revision {
        ConfigRevision::InTreeCommit(sha) if !sha.is_empty() => Ok(StoredRevision {
            source: "in_tree".into(),
            defined_by_commit_sha: Some(sha.clone()),
            config_project_id: None,
            config_store_sha: None,
        }),
        ConfigRevision::WorkspaceCommit { project_id, sha } => Ok(StoredRevision {
            source: "workspace".into(),
            defined_by_commit_sha: None,
            config_project_id: Some(project_id.clone()),
            config_store_sha: Some(sha.clone()),
        }),
        _ => Err("a promotion is governed only by an immutable revision".into()),
    }
}

/// The governing revision stored on a promotion or receipt.
pub(super) fn landed_revision(stored: &StoredRevision) -> Result<ConfigRevision, String> {
    ConfigRevision::from_storage(
        Some(&stored.source),
        stored.defined_by_commit_sha.as_deref(),
        stored.config_project_id.as_deref(),
        stored.config_store_sha.as_deref(),
    )?
    .ok_or_else(|| "a stored promotion has no governing revision".into())
}

/// Whether a main-cadence attempt of a lane skips its run because the merge
/// queue's filtered batch run already checked the landing it attests. Only an
/// observed merge defers, and only on a receipt recorded under the governing
/// revision the attempt runs under. Every other trigger (the heartbeat, a
/// launch, a configuration change, the backstop) runs as if there were no
/// receipt, as does a merge that absorbed the backstop, and a merge without
/// one (a direct or external push) runs at once.
pub(super) fn merge_deferred_by_receipt(
    reason: Reason,
    receipt: Option<&LedgerEntry>,
    governing: &ConfigRevision,
) -> bool {
    reason.trigger == Trigger::Merge
        && !reason.independent
        && receipt.is_some_and(|receipt| {
            landed_revision(&receipt.landed_revision).ok().as_ref() == Some(governing)
        })
}

fn disposition(
    kind: LedgerKind,
    observation_id: &str,
    already_present: bool,
) -> PromotionDisposition {
    match kind {
        LedgerKind::Promotion => PromotionDisposition::PromotedFull {
            authoritative_observation_id: observation_id.to_string(),
            already_present,
        },
        LedgerKind::FilteredReceipt => PromotionDisposition::RecordedFilteredBatch {
            observation_id: observation_id.to_string(),
            already_present,
        },
    }
}

/// Records that the merge queue's batch observation `observation_id` answers
/// for its lane at `receipt.landed_oid`: as main's verdict when it is a strict
/// green of the whole lane, or as a scheduling receipt when it is a green
/// filtered run. Nothing the caller supplies is trusted beyond the ids: the
/// observation, the landed commit's tree and ancestry, and the lane contract
/// are all reloaded here. Calling it again for the same pair returns the same
/// disposition with `already_present` set and writes nothing.
///
/// The row is committed before this returns. Call it before the base advance
/// arms the main cadence's merge pass for `landed_oid` (`follow_base_advance`),
/// so that pass finds the lane covered or deferred instead of starting a
/// duplicate run.
///
/// [`PromotionError::Unavailable`] is a failed read, to be retried; every
/// other error is a refusal ([`PromotionError::is_rejection`]).
pub(crate) async fn promote_landed_batch_observation(
    orch: &Orchestrator,
    project_id: &str,
    observation_id: &str,
    receipt: TargetReceipt,
) -> Result<PromotionDisposition, PromotionError> {
    let db = crate::execution::routing::owning_db_for_project(&orch.db, project_id)
        .await
        .map_err(unavailable)?;
    if let Some(kind) =
        check_promotions::recorded(&db, project_id, observation_id, &receipt.landed_oid)
            .await
            .map_err(unavailable)?
    {
        return Ok(disposition(kind, observation_id, true));
    }
    let (project_key, repo_path, default_branch) = db
        .query_opt(
            "SELECT key, repo_path, COALESCE(default_branch, '') FROM projects WHERE id = ?1",
            (project_id.to_string(),),
            |row| Ok((row.text(0)?, row.text(1)?, row.text(2)?)),
        )
        .await
        .map_err(unavailable)?
        .ok_or(PromotionError::ObservationNotFound)?;
    let names = |executor: &str| orch.fleet.executor_name_for_text(executor);
    let source = load_source(&db, project_id, &project_key, observation_id, &names).await?;
    let repository = crate::jj::project_store_dir(&orch.config_dir, &PathBuf::from(&repo_path));
    let jj = crate::jj::environment(&orch.jj_binary_path, &orch.config_dir);
    let landed_tree = landed_tree(&jj, &repository, &default_branch, &receipt).await?;
    let lane_seal = main_lane_seal_at(
        orch,
        &db,
        project_id,
        &receipt.landed_oid,
        &source.check,
        &source.row.platform,
    )
    .await?;
    let governing_revision = lane_seal.governing_revision.clone();
    let seal = Seal {
        verdict: lane_seal.verdict,
        platforms: lane_seal.platforms,
        input_hash: lane_seal.input_hash,
        verdict_environment_hash: lane_seal.verdict_environment_hash,
        governing_revision: governing_revision.clone(),
        landed_tree,
        receipt_tree: receipt.tree_oid.clone(),
    };
    let kind = judge(&source, &seal)?;
    let ledger = match kind {
        Kind::Full => LedgerKind::Promotion,
        Kind::Filtered => LedgerKind::FilteredReceipt,
    };
    let write = LedgerWrite {
        project_id: project_id.to_string(),
        landed_commit_sha: receipt.landed_oid.clone(),
        check_name: source.check.clone(),
        verdict_platform: source.row.platform.clone(),
        source_observation_id: observation_id.to_string(),
        tree_hash: source.tree_hash.clone(),
        input_hash: source.row.input_hash.clone(),
        environment_fingerprint: source.environment_fingerprint.clone(),
        verdict_environment_hash: seal.verdict_environment_hash.clone(),
        result_schema_version: source.result_schema_version,
        landed_revision: stored_revision(&governing_revision).map_err(|reason| {
            PromotionError::ContractSealMismatch {
                field: SealField::ConfigRevision,
                expected: "an immutable revision".into(),
                found: reason,
            }
        })?,
        base_commit_sha: receipt.base_oid.clone(),
        publication_id: receipt.publication_id.clone(),
        promoted_at: now_ms(),
    };
    let already_present = check_promotions::record(&db, ledger, write)
        .await
        .map_err(unavailable)?;
    Ok(disposition(ledger, observation_id, already_present))
}

/// The contract main seals for lane `check` on `platform` at `commit`: what a
/// row of the lane must carry to stand as main's verdict there.
#[derive(Debug, Clone)]
pub(crate) struct MainLaneSeal {
    pub(crate) verdict: LaneVerdict,
    /// The verdict platforms the lane's environment seal covers.
    pub(crate) platforms: Vec<String>,
    /// The lane contract's input key: the command and inputs it plans.
    pub(crate) input_hash: String,
    /// The environment a verdict of the lane is reused under.
    pub(crate) verdict_environment_hash: String,
    pub(crate) governing_revision: ConfigRevision,
}

/// Resolve [`MainLaneSeal`] for `check` on `platform` at `commit`, as main's
/// own pass would at that commit: the governing configuration revision, the
/// check declared there, and the lane contract's input key and verdict
/// environment. A check or platform the commit does not declare is a
/// [`PromotionError::ContractSealMismatch`]; a read that failed is
/// [`PromotionError::Unavailable`].
pub(crate) async fn main_lane_seal_at(
    orch: &Orchestrator,
    db: &std::sync::Arc<LocalDb>,
    project_id: &str,
    commit: &str,
    check_name: &str,
    platform: &str,
) -> Result<MainLaneSeal, PromotionError> {
    let (project_key, repo_path, default_branch) = db
        .query_opt(
            "SELECT key, repo_path, COALESCE(default_branch, '') FROM projects WHERE id = ?1",
            (project_id.to_string(),),
            |row| Ok((row.text(0)?, row.text(1)?, row.text(2)?)),
        )
        .await
        .map_err(unavailable)?
        .ok_or_else(|| unavailable(format!("project {project_id} does not exist")))?;
    let repo_root = PathBuf::from(&repo_path);
    let repository = crate::jj::project_store_dir(&orch.config_dir, &repo_root);
    let source_context = crate::config::project_source_context::ProjectSourceContext::load_in(
        db,
        &orch.config_dir,
        project_id,
    )
    .await
    .map_err(unavailable)?;
    let governing_revision = match source_context.workspace.as_ref() {
        Some(snapshot) => ConfigRevision::WorkspaceCommit {
            project_id: project_id.to_string(),
            sha: snapshot.sha().to_string(),
        },
        None => ConfigRevision::InTreeCommit(commit.to_string()),
    };
    let declared = crate::execution::checks::load_checks_contract_at_revision(
        db,
        &orch.config_dir,
        project_id,
        &repo_root,
        commit,
        &governing_revision,
    )
    .await;
    let check = match declared {
        Ok(contract) => contract.contract.checks.get(check_name).cloned(),
        Err(
            CommitChecksContractError::Missing
            | CommitChecksContractError::NoChecks
            | CommitChecksContractError::Untrusted(_),
        ) => None,
        Err(error) => return Err(unavailable(error.manual_diagnostic(commit))),
    };
    let Some(check) = check else {
        return Err(PromotionError::ContractSealMismatch {
            field: SealField::ConfigRevision,
            expected: format!("check {check_name} declared at {commit}"),
            found: "not declared".into(),
        });
    };
    let declared_platforms = crate::execution::check_identity::verdict_platforms(&check);
    if !declared_platforms
        .iter()
        .any(|declared| declared == platform)
    {
        return Err(PromotionError::ContractSealMismatch {
            field: SealField::Platform,
            expected: declared_platforms.join(", "),
            found: platform.to_string(),
        });
    }
    let lane = CadenceLane {
        check: check_name.to_string(),
        platform: platform.to_string(),
        notify: String::new(),
        verdict: LaneVerdict::of(&check),
    };
    let context = PassContext {
        project_id,
        project_key: &project_key,
        repo_path: &repo_path,
        default_branch: &default_branch,
        repository: &repository,
        commit,
        governing_revision: &governing_revision,
        trigger: Trigger::Merge,
        independent: false,
    };
    let contract = resolve_lane_contract(orch, db.clone(), &context, &lane)
        .await
        .map_err(unavailable)?;
    let (verdict_environment_hash, platforms) = contract.reuse_seal();
    Ok(MainLaneSeal {
        verdict: lane.verdict,
        platforms,
        input_hash: contract.context.input_hash.clone(),
        verdict_environment_hash,
        governing_revision,
    })
}

async fn load_source(
    db: &LocalDb,
    project_id: &str,
    project_key: &str,
    observation_id: &str,
    names: ExecutorNames<'_>,
) -> Result<Source, PromotionError> {
    let head = db
        .query_opt(
            "SELECT project_id, cadence, check_name, tree_hash, environment_fingerprint,
                    verdict_environment_hash, result_schema_version, reusable,
                    COALESCE(deferred_count, 0),
                    (SELECT COUNT(*) FROM check_test_results t
                      WHERE t.observation_id = check_result_observations.id
                        AND (t.flaky = 1 OR COALESCE(t.attempt_count, 1) > 1))
               FROM check_result_observations WHERE id = ?1",
            (observation_id.to_string(),),
            |row| {
                Ok((
                    row.text(0)?,
                    row.text(1)?,
                    row.text(2)?,
                    row.text(3)?,
                    row.text(4)?,
                    row.opt_text(5)?,
                    row.i64(6)?,
                    row.i64(7)? != 0,
                    row.i64(8)?,
                    row.i64(9)?,
                ))
            },
        )
        .await
        .map_err(unavailable)?;
    let Some((
        project,
        cadence,
        check,
        tree_hash,
        environment_fingerprint,
        verdict_environment_hash,
        result_schema_version,
        reusable,
        deferred_count,
        retried_tests,
    )) = head
    else {
        return Err(PromotionError::ObservationNotFound);
    };
    if project != project_id || cadence != MERGE_QUEUE_CADENCE {
        return Err(PromotionError::ObservationNotFound);
    }
    let row = load_row(db, project_key, observation_id, names)
        .await
        .map_err(unavailable)?;
    Ok(Source {
        row,
        check,
        tree_hash,
        environment_fingerprint,
        verdict_environment_hash,
        result_schema_version,
        reusable,
        deferred_count,
        retried_tests,
    })
}

/// The landed commit's tree, once it is shown to be a landing main holds:
/// on the default branch's first-parent chain, with `base_oid` among its
/// ancestors. A default branch that has not yet reached the landed commit is
/// a state to wait out, not a refusal.
async fn landed_tree(
    jj: &crate::jj::JjEnv,
    repository: &Path,
    default_branch: &str,
    receipt: &TargetReceipt,
) -> Result<String, PromotionError> {
    let TargetReceipt {
        base_oid,
        landed_oid,
        ..
    } = receipt;
    let pinned = jj
        .pin_immutable_read(repository, &[base_oid, landed_oid])
        .map_err(unavailable)?;
    let is_ancestor = |ancestor: &str, descendant: &str| {
        pinned
            .run(
                repository,
                &[
                    "log",
                    "--ignore-working-copy",
                    "--no-graph",
                    "-r",
                    &format!("{ancestor} & ::{descendant}"),
                    "-T",
                    r#"commit_id ++ "\n""#,
                ],
                "jj log (merge-queue promotion ancestry)",
            )
            .map(|output| !output.trim().is_empty())
            .map_err(unavailable)
    };
    if !is_ancestor(base_oid, landed_oid)? {
        return Err(PromotionError::TargetNotLanded {
            reason: format!("base {base_oid} is not an ancestor of {landed_oid}"),
        });
    }
    let tip = cairn_vcs::resolve_coordinate(repository, default_branch)
        .await
        .map_err(unavailable)?;
    let chain = first_parent_ancestry(jj, repository, &tip).map_err(unavailable)?;
    if chain.depth(landed_oid).is_none() {
        let tip_pinned = jj
            .pin_immutable_read(repository, &[&tip, landed_oid])
            .map_err(unavailable)?;
        let behind = tip_pinned
            .run(
                repository,
                &[
                    "log",
                    "--ignore-working-copy",
                    "--no-graph",
                    "-r",
                    &format!("{tip} & ::{landed_oid}"),
                    "-T",
                    r#"commit_id ++ "\n""#,
                ],
                "jj log (merge-queue promotion default tip)",
            )
            .map_err(unavailable)?;
        if !behind.trim().is_empty() {
            return Err(unavailable(format!(
                "{default_branch} at {tip} has not reached {landed_oid} yet"
            )));
        }
        return Err(PromotionError::TargetNotLanded {
            reason: format!("{landed_oid} is not on {default_branch}'s first-parent chain"),
        });
    }
    crate::jj::logical_tree_hash(jj, repository, landed_oid).map_err(unavailable)
}

#[cfg(test)]
mod tests;
