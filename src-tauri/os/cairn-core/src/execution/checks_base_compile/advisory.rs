use std::future::Future;

use cairn_checks::compile_hold::advisory::{self, AdvisoryHost, CompileAdvisory};
use cairn_core_base::storage::LocalDb;

use crate::orchestrator::base_advance::load_project_default_branch;
use crate::orchestrator::Orchestrator;

fn host<'a>(
    orch: &'a Orchestrator,
    db: &'a LocalDb,
    project: &'a str,
) -> AdvisoryHost<'a, impl Future<Output = Option<String>> + 'a> {
    AdvisoryHost {
        jj_binary_path: &orch.jj_binary_path,
        config_dir: &orch.config_dir,
        default_branch: async move {
            load_project_default_branch(db, &orch.config_dir, project)
                .await
                .ok()
                .flatten()
        },
    }
}

#[doc(hidden)]
pub async fn launch_advisory(
    orch: &Orchestrator,
    db: &LocalDb,
    project: &str,
    base_ref: &str,
    base: &str,
    head: &str,
) -> Option<CompileAdvisory> {
    advisory::launch_advisory(host(orch, db, project), db, project, base_ref, base, head).await
}

#[allow(clippy::too_many_arguments)]
pub(crate) async fn run_advisory(
    orch: &Orchestrator,
    db: &LocalDb,
    project: &str,
    base_ref: &str,
    base: &str,
    head: &str,
    platform: &str,
    output: &str,
) -> Option<CompileAdvisory> {
    advisory::run_advisory(
        host(orch, db, project),
        db,
        project,
        base_ref,
        base,
        head,
        platform,
        output,
    )
    .await
}
