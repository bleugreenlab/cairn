use crate::error::CairnError;
use cairn_core_base::projects::remote::{find_project_by_remote_full_name, is_default_branch_push};
use cairn_core_base::services::GitClient;
use cairn_core_base::storage::LocalDb;
use std::path::Path;

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum PushRemoteSyncOutcome {
    IgnoredNonDefaultRef,
    NoMatchingProject,
    Matched {
        project_id: String,
        default_branch: String,
    },
}

pub async fn match_project_for_default_branch_push(
    db: &LocalDb,
    home: &Path,
    git: &dyn GitClient,
    repo_full_name: &str,
    git_ref: &str,
    event_default_branch: &str,
) -> Result<PushRemoteSyncOutcome, CairnError> {
    if !is_default_branch_push(git_ref, event_default_branch) {
        return Ok(PushRemoteSyncOutcome::IgnoredNonDefaultRef);
    }

    let Some(project) = find_project_by_remote_full_name(db, git, repo_full_name).await? else {
        return Ok(PushRemoteSyncOutcome::NoMatchingProject);
    };

    let stored_default = project
        .default_branch
        .as_deref()
        .unwrap_or(event_default_branch);
    let config =
        crate::config::project_source_context::ProjectSourceContext::load_in(db, home, &project.id)
            .await
            .map_err(|error| {
                CairnError::Internal(format!(
                    "the config source of project {}, which may name its default branch, could not be selected: {error}",
                    project.id
                ))
            })?;
    let default_branch = crate::config::project_settings::effective_default_branch(
        Some(&config.source()),
        Some(stored_default),
    );

    Ok(PushRemoteSyncOutcome::Matched {
        project_id: project.id,
        default_branch,
    })
}
