use super::*;
use cairn_db::storage::check_promotions::{
    self, LedgerEntry, LedgerKind, LedgerWrite, StoredRevision,
};

pub(crate) const MERGE_QUEUE_CADENCE: &str =
    crate::execution::checks::CheckConsumer::MergeQueue.cadence();

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TargetReceipt {
    pub base_oid: String,
    pub landed_oid: String,
    pub tree_oid: String,
    pub publication_id: String,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum PromotionDisposition {
    PromotedFull {
        authoritative_observation_id: String,
        already_present: bool,
    },
    RecordedFilteredBatch {
        observation_id: String,
        already_present: bool,
    },
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SealField {
    InputHash,
    ConfigRevision,
    Platform,
    Environment,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum PromotionError {
    ObservationNotFound,
    NotGreen {
        reason: String,
    },
    Incomplete {
        reason: String,
    },
    NotReusable {
        reason: String,
    },
    TreeMismatch {
        expected: String,
        found: String,
    },
    TargetNotLanded {
        reason: String,
    },
    ContractSealMismatch {
        field: SealField,
        expected: String,
        found: String,
    },
    Unavailable(String),
}

impl PromotionError {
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
    pub(super) retried_tests: i64,
}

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
    // WHY: The input key identifies the planned command, not the scope its execution attested.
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

pub(super) fn landed_revision(stored: &StoredRevision) -> Result<ConfigRevision, String> {
    ConfigRevision::from_storage(
        Some(&stored.source),
        stored.defined_by_commit_sha.as_deref(),
        stored.config_project_id.as_deref(),
        stored.config_store_sha.as_deref(),
    )?
    .ok_or_else(|| "a stored promotion has no governing revision".into())
}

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

pub(crate) async fn promote_landed_batch_observation(
    orch: &Orchestrator,
    project_id: &str,
    observation_id: &str,
    receipt: TargetReceipt,
) -> Result<PromotionDisposition, PromotionError> {
    let db = cairn_core_base::routing::owning_db_for_project(&orch.db, project_id)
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
    let repository =
        cairn_core_base::jj::project_store_dir(&orch.config_dir, &PathBuf::from(&repo_path));
    let jj = cairn_core_base::jj::environment(&orch.jj_binary_path, &orch.config_dir);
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

#[derive(Debug, Clone)]
pub(crate) struct MainLaneSeal {
    pub(crate) verdict: LaneVerdict,
    pub(crate) platforms: Vec<String>,
    pub(crate) input_hash: String,
    pub(crate) verdict_environment_hash: String,
    pub(crate) governing_revision: ConfigRevision,
}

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
    let repository = cairn_core_base::jj::project_store_dir(&orch.config_dir, &repo_root);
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
        cache_capture: None,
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

async fn landed_tree(
    jj: &cairn_core_base::jj::JjEnv,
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
    cairn_core_base::jj::logical_tree_hash(jj, repository, landed_oid).map_err(unavailable)
}

#[cfg(test)]
mod tests;
