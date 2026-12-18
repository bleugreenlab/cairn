use crate::merge_requests::helpers::reconcile_main_checkout_after_merge;
use crate::orchestrator::Orchestrator;

fn should_reconcile_main_checkout_after_merge(
    target_branch: &str,
    resolved_default_branch: &str,
) -> bool {
    target_branch == resolved_default_branch
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum CheckoutReconciliation {
    PullRemoteLanding,
    RepairLocalFold,
}

impl CheckoutReconciliation {
    fn pulls_remote(self) -> bool {
        matches!(self, Self::PullRemoteLanding)
    }
}

pub async fn reconcile_project_checkout(
    orch: &Orchestrator,
    project_id: &str,
    repo_path: &str,
    stored_default: &str,
    target_branch: &str,
    checkout_reconciliation: CheckoutReconciliation,
    report_left_behind: bool,
) {
    let resolved_default_branch =
        match resolve_project_default_branch(orch, project_id, stored_default).await {
            Ok(branch) => branch,
            Err(error) => {
                log::warn!("Skipping main checkout reconcile after merge: {error}");
                return;
            }
        };
    if should_reconcile_main_checkout_after_merge(target_branch, &resolved_default_branch) {
        let git = &*orch.services.git;
        let pull = checkout_reconciliation.pulls_remote();
        match reconcile_main_checkout_after_merge(git, repo_path, &resolved_default_branch, pull) {
            Ok(_) if !report_left_behind => {}
            Ok(left) => {
                crate::orchestrator::stranded_checkout::observe(
                    orch,
                    project_id,
                    &resolved_default_branch,
                    left.as_ref(),
                )
                .await
            }
            Err(e) => log::warn!("Failed to reconcile main checkout after merge: {}", e),
        }
    } else {
        log::debug!(
            "Skipping main checkout reconcile after merge into non-default target '{}' (resolved default '{}')",
            target_branch,
            resolved_default_branch
        );
    }
}

pub async fn resolve_project_default_branch(
    orch: &Orchestrator,
    project_id: &str,
    stored_default: &str,
) -> Result<String, String> {
    let db = cairn_core_base::routing::owning_db_for_project(&orch.db, project_id)
        .await
        .map_err(|error| error.to_string())?;
    let config = crate::config::project_source_context::ProjectSourceContext::load_in(
        &db,
        &orch.config_dir,
        project_id,
    )
    .await
    .map_err(|error| {
        format!("the project's config source, which may name its default branch, could not be selected: {error}")
    })?;
    Ok(crate::config::project_settings::effective_default_branch(
        Some(&config.source()),
        Some(stored_default),
    ))
}
