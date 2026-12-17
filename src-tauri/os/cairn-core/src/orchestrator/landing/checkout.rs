//! Default-branch resolution and checkout reconciliation after a landing.

use crate::merge_requests::helpers::reconcile_main_checkout_after_merge;
use crate::orchestrator::Orchestrator;

/// no local fold advanced the checkout, while a local fold repairs the checkout
/// from the ref it already advanced without an optional network operation.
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

/// Bring the user's project checkout to a landing on `target_branch`. With the
/// export wrapper repairing HEAD synchronously at each export this is
/// belt-and-braces, but it also bounds any export path the wrapper's pre/post
/// attribution cannot cover. Only a real default-branch advance detaches or
/// moves the main checkout; a child→integration merge never does, and
/// resetting there only races unrelated work. Shared by every landing on the
/// default branch, a pull request's or an operator request's.
///
/// `report_left_behind` raises the stranded-checkout hold when the checkout
/// is left behind (`crate::orchestrator::stranded_checkout`). A landing whose
/// caller moves the checkout itself afterwards passes `false`.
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

/// Resolve a project's effective (config-aware) default branch from its stored
/// value. Mirrors how worktree creation resolves the default, so the merge
/// routing and the post-merge checkout reconcile can never disagree with where
/// worktrees were based — stopping short of trusting the raw DB column the merge
/// used to read directly. The config is the project's selected source; one
/// that cannot be selected is an error, never the checkout's tree in its place.
pub async fn resolve_project_default_branch(
    orch: &Orchestrator,
    project_id: &str,
    stored_default: &str,
) -> Result<String, String> {
    let db = crate::execution::routing::owning_db_for_project(&orch.db, project_id)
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
