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

#[cfg(test)]
mod tests {
    use super::*;
    use crate::models::CreateProject;
    use cairn_core_base::projects::{crud, remote::attach_remote};
    use cairn_core_base::services::testing::MockGitClient;
    use cairn_core_base::services::Clock;
    use cairn_core_base::storage::LocalDb;
    use mockall::predicate::{eq, function};
    use std::path::PathBuf;
    use tempfile::tempdir;

    struct FixedClock;
    impl Clock for FixedClock {
        fn now(&self) -> i64 {
            1234
        }
        fn now_u64(&self) -> u64 {
            1234
        }
    }

    async fn migrated_db() -> LocalDb {
        let temp = tempdir().unwrap();
        let db = LocalDb::open_migrated_for_test(temp.keep().join("cairn.db"))
            .await
            .unwrap();
        db
    }

    async fn insert_project(db: &LocalDb, id: &str, repo_path: &str) {
        crud::create_db(
            db,
            &FixedClock,
            &CreateProject {
                upstream: None,
                config_source: crate::models::CreateProjectConfigSource::InTree,
                id: Some(id.to_string()),
                name: id.to_string(),
                key: cairn_uri::canonical_project(id.chars().take(8).collect::<String>()),
                repo_path: repo_path.to_string(),
            },
        )
        .await
        .unwrap();
    }

    #[test]
    fn attach_remote_sets_origin_then_pushes_default_branch() {
        let repo = PathBuf::from("/repo");
        let mut git = MockGitClient::new();
        git.expect_is_repo()
            .with(eq(repo.clone()))
            .returning(|_| Ok(true));
        git.expect_set_remote()
            .with(
                eq(repo.clone()),
                eq("origin"),
                eq("https://github.com/acme/ws.git"),
            )
            .returning(|_, _, _| Ok(()));
        git.expect_push_branch()
            .with(eq(repo.clone()), eq("main"))
            .returning(|_, _| Ok(()));

        attach_remote(&git, &repo, "main", "https://github.com/acme/ws.git").unwrap();
    }

    #[test]
    fn attach_remote_propagates_push_failure() {
        let repo = PathBuf::from("/repo");
        let mut git = MockGitClient::new();
        git.expect_is_repo().returning(|_| Ok(true));
        git.expect_set_remote().returning(|_, _, _| Ok(()));
        git.expect_push_branch()
            .returning(|_, _| Err("non-fast-forward".to_string()));

        let err = attach_remote(&git, &repo, "main", "https://github.com/acme/ws.git")
            .unwrap_err()
            .to_string();
        assert!(err.contains("non-fast-forward"));
    }

    #[tokio::test]
    async fn find_project_by_remote_full_name_matches_origin_and_skips_non_matching() {
        let db = migrated_db().await;
        insert_project(&db, "local", "/repos/local").await;
        insert_project(&db, "other", "/repos/other").await;

        let mut git = MockGitClient::new();
        git.expect_remote_get_url()
            .with(function(|path: &Path| path == Path::new("/repos/local")))
            .returning(|_| Ok("git@github.com:Acme/workspace.git".to_string()));
        git.expect_remote_get_url()
            .with(function(|path: &Path| path == Path::new("/repos/other")))
            .returning(|_| Ok("git@github.com:other/repo.git".to_string()));

        let project = find_project_by_remote_full_name(&db, &git, "acme/workspace")
            .await
            .unwrap()
            .unwrap();
        assert_eq!(project.id, "local");
    }

    #[tokio::test]
    async fn push_sync_ignores_non_default_ref_without_git_lookup() {
        let db = migrated_db().await;
        let git = MockGitClient::new();

        let outcome = match_project_for_default_branch_push(
            &db,
            Path::new("/nonexistent-cairn-home"),
            &git,
            "acme/workspace",
            "refs/heads/feature",
            "main",
        )
        .await
        .unwrap();

        assert_eq!(outcome, PushRemoteSyncOutcome::IgnoredNonDefaultRef);
    }

    #[tokio::test]
    async fn push_sync_matches_without_touching_the_checkout() {
        let db = migrated_db().await;
        insert_project(&db, "local", "/repos/local").await;

        let mut git = MockGitClient::new();
        git.expect_remote_get_url()
            .with(function(|path: &Path| path == Path::new("/repos/local")))
            .returning(|_| Ok("https://github.com/acme/workspace.git".to_string()));
        let outcome = match_project_for_default_branch_push(
            &db,
            Path::new("/nonexistent-cairn-home"),
            &git,
            "acme/workspace",
            "refs/heads/main",
            "main",
        )
        .await
        .unwrap();

        assert_eq!(
            outcome,
            PushRemoteSyncOutcome::Matched {
                project_id: "local".to_string(),
                default_branch: "main".to_string(),
            }
        );
    }

    #[tokio::test]
    async fn push_sync_uses_the_resolved_project_default_branch() {
        let db = migrated_db().await;
        insert_project(&db, "local", "/repos/local").await;
        crud::seed_default_branch_db(&db, "local", "develop")
            .await
            .unwrap();

        let mut git = MockGitClient::new();
        git.expect_remote_get_url()
            .with(function(|path: &Path| path == Path::new("/repos/local")))
            .returning(|_| Ok("https://github.com/acme/workspace.git".to_string()));
        let outcome = match_project_for_default_branch_push(
            &db,
            Path::new("/nonexistent-cairn-home"),
            &git,
            "acme/workspace",
            "refs/heads/main",
            "main",
        )
        .await
        .unwrap();

        assert_eq!(
            outcome,
            PushRemoteSyncOutcome::Matched {
                project_id: "local".to_string(),
                default_branch: "develop".to_string(),
            }
        );
    }

    #[tokio::test]
    async fn push_sync_ignores_unmatched_repo() {
        let db = migrated_db().await;
        insert_project(&db, "local", "/repos/local").await;

        let mut git = MockGitClient::new();
        git.expect_remote_get_url()
            .returning(|_| Ok("https://github.com/acme/other.git".to_string()));

        let outcome = match_project_for_default_branch_push(
            &db,
            Path::new("/nonexistent-cairn-home"),
            &git,
            "acme/workspace",
            "refs/heads/main",
            "main",
        )
        .await
        .unwrap();

        assert_eq!(outcome, PushRemoteSyncOutcome::NoMatchingProject);
    }
}
