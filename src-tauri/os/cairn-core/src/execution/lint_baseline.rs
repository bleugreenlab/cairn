pub(crate) use cairn_checks::lint_baseline::*;
use cairn_config::project_settings::ChecksContract;
use cairn_core_base::storage::LocalDb;
use std::sync::Arc;

fn in_tree_contract(
    source: &LintBaselineSource<'_>,
    db: &LocalDb,
    project_id: &str,
) -> Result<ChecksContract, String> {
    let context = cairn_core_base::project_source_context::ProjectSourceContext::load_blocking(
        db, project_id,
    )?;
    if context.is_workspace() {
        return Err(
            "the lane was sealed under InTree but the project now selects Workspace".to_string(),
        );
    }
    crate::execution::checks::checks_contract_at_commit(
        &context.source(),
        source.object_repository,
        source.base,
    )
    .map(|sealed| sealed.contract)
    .ok_or_else(|| "the base declares no readable checks contract".to_string())
}

pub(crate) fn lint_baseline_keys<'n>(
    source: &LintBaselineSource<'_>,
    db: &Arc<LocalDb>,
    project_id: &str,
    checks: impl IntoIterator<Item = &'n str>,
) -> Option<LintBaselineKeys> {
    cairn_checks::lint_baseline::lint_baseline_keys(source, project_id, checks, || {
        in_tree_contract(source, db, project_id)
    })
}

pub(crate) fn lint_baseline_for<'n>(
    source: &LintBaselineSource<'_>,
    db: Arc<LocalDb>,
    project_id: &str,
    checks: impl IntoIterator<Item = &'n str>,
) -> Option<LintBaselines> {
    cairn_checks::lint_baseline::lint_baseline_for(source, db.clone(), project_id, checks, || {
        in_tree_contract(source, &db, project_id)
    })
}
