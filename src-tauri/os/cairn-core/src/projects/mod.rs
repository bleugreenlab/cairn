pub mod acquire;
pub mod base_merge_authority;
pub mod codemap;
pub mod crud;
pub mod default_branch;
pub mod human_base_merge_policy;
pub mod impact;
pub mod inspection;
pub mod institutions;
pub mod library_trust;
pub mod remote;
#[doc(hidden)]
pub mod segment_warmer;
pub mod subprocess;

use std::collections::{BTreeMap, HashMap};
use std::path::Path;

use cairn_config::project_source::ConfigRevision;

use crate::config::project_settings::{CheckCommand, UnsupportedCheck};
use crate::orchestrator::Orchestrator;

const WORKSPACE_HAS_NO_CHECKOUT_DECLARATIONS: &str =
    "this project's checks are stored in its Workspace configuration, not in a checkout file";

#[derive(serde::Serialize)]
#[serde(rename_all = "camelCase")]
pub struct DeclaredProjectChecks {
    pub branch: String,
    pub commit: String,
    pub governing_revision: Option<ConfigRevision>,
    pub checks: HashMap<String, CheckCommand>,
    pub unsupported_checks: BTreeMap<String, UnsupportedCheck>,
    pub unsupported_declarations: BTreeMap<String, serde_json::Value>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub local_unsupported_declarations: Option<BTreeMap<String, serde_json::Value>>,
    pub local_error: Option<String>,
}

pub async fn declared_checks_at_branch(
    orch: &Orchestrator,
    project_id: &str,
    repo: &Path,
    branch: &str,
) -> Result<DeclaredProjectChecks, String> {
    let store = cairn_core_base::jj::project_store_dir(&orch.config_dir, repo);
    let commit = cairn_vcs::resolve_coordinate(&store, branch)
        .await
        .map_err(|error| format!("Unavailable: `{branch}` did not resolve: {error}"))?;
    declared_checks_at_commit(orch, project_id, repo, branch, commit).await
}

async fn declared_checks_at_commit(
    orch: &Orchestrator,
    project_id: &str,
    repo: &Path,
    branch: &str,
    commit: String,
) -> Result<DeclaredProjectChecks, String> {
    use cairn_checks::contract::CommitChecksContractError;

    let db = cairn_core_base::routing::owning_db_for_project(&orch.db, project_id)
        .await
        .map_err(|e| e.to_string())?;
    let (contract, governing_revision) =
        match crate::execution::checks::load_checks_contract_at_commit_detailed(
            &db,
            &orch.config_dir,
            project_id,
            repo,
            &commit,
        )
        .await
        {
            Ok(loaded) => (loaded.contract, Some(loaded.governing_revision)),
            Err(CommitChecksContractError::Missing | CommitChecksContractError::NoChecks) => {
                (Default::default(), None)
            }
            Err(error) => return Err(error.manual_diagnostic(&commit)),
        };
    let unsupported_declarations = contract
        .unsupported
        .iter()
        .map(|(name, check)| {
            serde_json::to_value(&check.declared)
                .map(|declared| (name.clone(), declared))
                .map_err(|error| {
                    format!("Cannot represent declaration {name} at {commit}: {error}")
                })
        })
        .collect::<Result<_, _>>()?;
    Ok(DeclaredProjectChecks {
        branch: branch.to_string(),
        commit,
        governing_revision,
        checks: contract.checks,
        unsupported_checks: contract.unsupported,
        unsupported_declarations,
        local_unsupported_declarations: None,
        local_error: None,
    })
}

pub async fn declared_checks(
    orch: &Orchestrator,
    project_id: &str,
) -> Result<DeclaredProjectChecks, String> {
    let project = cairn_core_base::projects::crud::resolve_project_repository(
        &orch.db,
        project_id,
        &orch.config_dir,
    )
    .await
    .map_err(|error| error.to_string())?;
    let db = cairn_core_base::routing::owning_db_for_project(&orch.db, project_id)
        .await
        .map_err(|e| e.to_string())?;
    let context = cairn_core_base::project_source_context::ProjectSourceContext::load_in(
        &db,
        &orch.config_dir,
        project_id,
    )
    .await?;
    if context.has_origin(&orch.config_dir)? {
        let (branch, commit) = {
            let live = context.live_config(&orch.config_dir)?;
            live.origin_branch()
                .zip(live.resolved().governing.in_tree_commit())
                .map(|(branch, commit)| (branch.to_owned(), commit.to_owned()))
                .ok_or("the project's configuration source changed while its checks were read")?
        };
        let mut declared =
            declared_checks_at_commit(orch, project_id, &project.local_repo_path, &branch, commit)
                .await?;
        declared.local_unsupported_declarations = Some(declared.unsupported_declarations.clone());
        return Ok(declared);
    }
    let branch = context.effective_live_default_branch(&orch.config_dir)?;
    if context.is_workspace() {
        let mut declared =
            declared_checks_at_branch(orch, project_id, &project.local_repo_path, &branch).await?;
        declared.local_error = Some(WORKSPACE_HAS_NO_CHECKOUT_DECLARATIONS.into());
        return Ok(declared);
    }
    let config =
        match crate::config::project_settings::load_project_settings_strict(&context.source()) {
            Ok((config, _)) => config,
            Err(crate::config::project_settings::ProjectConfigError::Missing { .. }) => {
                Default::default()
            }
            Err(error) => {
                let mut declared =
                    declared_checks_at_branch(orch, project_id, &project.local_repo_path, &branch)
                        .await?;
                declared.local_error = Some(error.to_string());
                declared.local_unsupported_declarations = Some(Default::default());
                return Ok(declared);
            }
        };
    let mut declared =
        declared_checks_at_branch(orch, project_id, &project.local_repo_path, &branch).await?;
    declared.local_unsupported_declarations = Some(
        config
            .unsupported_checks
            .iter()
            .map(|(name, check)| {
                serde_json::to_value(&check.declared)
                    .map(|value| (name.clone(), value))
                    .map_err(|error| format!("Cannot represent local declaration {name}: {error}"))
            })
            .collect::<Result<_, _>>()?,
    );
    Ok(declared)
}
