use crate::error::CairnError;
use crate::merge_requests::helpers::{
    assert_main_checkout_clean_for_default_merge, reconcile_main_checkout_after_merge,
};
use cairn_core_base::projects::remote::{find_project_by_remote_full_name, is_default_branch_push};
use cairn_core_base::services::GitClient;
use cairn_core_base::storage::LocalDb;
use std::path::Path;

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum PushRemoteSyncOutcome {
    IgnoredNonDefaultRef,
    NoMatchingProject,
    /// A matching default-branch push was processed: the project resolved and its
    /// default branch is known. The main-checkout pull is attempted as a
    /// best-effort side effect (a failure is logged, not surfaced here), so this
    /// variant signals "reconcile in-flight siblings for `default_branch`"
    /// regardless of whether the user's checkout could be fast-forwarded.
    Pulled {
        project_id: String,
        default_branch: String,
        /// What the reconcile found of the operator's checkout, for the caller
        /// that holds the orchestrator to report
        /// (`crate::orchestrator::stranded_checkout::observe`).
        checkout: CheckoutAfterPush,
    },
}

/// What a default-branch push's reconcile found of the operator's checkout.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum CheckoutAfterPush {
    /// Not examined: tracked edits kept the reconcile from running, or it
    /// failed. Says nothing about whether the checkout is on the branch, so
    /// nothing is reported or released on it.
    NotExamined,
    /// The reconcile ran: `None` means the checkout is on the branch, `Some`
    /// why it was left behind.
    Examined(Option<crate::merge_requests::helpers::LeftBehind>),
}

pub async fn pull_project_on_default_branch_push(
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

    // The main-checkout update is best-effort: webhook processing cannot refuse an
    // external push that already happened. Still run the same dirty-checkout gate
    // used by in-app merges before any checkout mutation. Non-allowlisted tracked
    // dirt skips only the user's main-checkout update; the caller still receives
    // `Pulled` so it can fetch origin into the shared jj store and reconcile
    // in-flight agent workspaces independently of the user's checkout state.
    let mut checkout = CheckoutAfterPush::NotExamined;
    match assert_main_checkout_clean_for_default_merge(git, &project.repo_path, &default_branch) {
        Ok(()) => {
            match reconcile_main_checkout_after_merge(git, &project.repo_path, &default_branch, true)
            {
                Ok(left) => checkout = CheckoutAfterPush::Examined(left),
                Err(error) => log::warn!(
                    "Default-branch push for project {}: main checkout reconcile failed (continuing to sibling reconcile): {}",
                    project.id, error
                ),
            }
        }
        Err(error) => {
            log::warn!(
                "Default-branch push for project {}: skipping main checkout reconcile (continuing to sibling reconcile): {}",
                project.id, error
            );
        }
    }

    Ok(PushRemoteSyncOutcome::Pulled {
        project_id: project.id,
        default_branch,
        checkout,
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

        let outcome = pull_project_on_default_branch_push(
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

    /// The checkout repair probes HEAD with `git symbolic-ref --quiet HEAD`.
    fn expect_head_attached(git: &mut MockGitClient, branch: &'static str) {
        git.expect_run()
            .withf(|repo, args| {
                repo == Path::new("/repos/local") && *args == ["symbolic-ref", "--quiet", "HEAD"]
            })
            .returning(move |_, _| {
                Ok(cairn_core_base::services::GitOutput {
                    success: true,
                    stdout: format!("refs/heads/{branch}"),
                    stderr: String::new(),
                })
            });
    }

    #[tokio::test]
    async fn push_sync_pulls_matching_default_branch_project() {
        let db = migrated_db().await;
        insert_project(&db, "local", "/repos/local").await;

        let mut git = MockGitClient::new();
        git.expect_remote_get_url()
            .with(function(|path: &Path| path == Path::new("/repos/local")))
            .returning(|_| Ok("https://github.com/acme/workspace.git".to_string()));
        expect_head_attached(&mut git, "main");
        git.expect_status()
            .with(function(|path: &Path| path == Path::new("/repos/local")))
            .returning(|_| Ok(String::new()));
        git.expect_pull()
            .with(
                function(|path: &Path| path == Path::new("/repos/local")),
                eq("origin"),
                eq("main"),
            )
            .returning(|_, _, _| Ok(()));

        let outcome = pull_project_on_default_branch_push(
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
            PushRemoteSyncOutcome::Pulled {
                project_id: "local".to_string(),
                default_branch: "main".to_string(),
                checkout: CheckoutAfterPush::Examined(None),
            }
        );
    }

    /// A pushed commit that adds a file where the operator holds one git does
    /// not: the checkout is left behind, and the outcome says why for the
    /// caller to report.
    #[tokio::test]
    async fn push_sync_carries_why_the_checkout_was_left_behind() {
        let db = migrated_db().await;
        insert_project(&db, "local", "/repos/local").await;

        let mut git = MockGitClient::new();
        git.expect_remote_get_url()
            .returning(|_| Ok("https://github.com/acme/workspace.git".to_string()));
        git.expect_status().returning(|_| Ok(String::new()));
        git.expect_run().returning(|_, args| {
            let (success, stdout) = match args.first().map(String::as_str) {
                // HEAD detached by the export.
                Some("symbolic-ref") => (false, ""),
                Some("diff") => (true, "added.rs"),
                Some("ls-files") => (true, "added.rs\0"),
                other => panic!("unexpected git {other:?}"),
            };
            Ok(cairn_core_base::services::GitOutput {
                success,
                stdout: stdout.to_string(),
                stderr: String::new(),
            })
        });
        git.expect_pull().never();

        let outcome = pull_project_on_default_branch_push(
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
            PushRemoteSyncOutcome::Pulled {
                project_id: "local".to_string(),
                default_branch: "main".to_string(),
                checkout: CheckoutAfterPush::Examined(Some(
                    crate::merge_requests::helpers::LeftBehind::Untracked(vec![
                        "added.rs".to_string()
                    ])
                )),
            }
        );
    }

    #[tokio::test]
    async fn push_sync_returns_pulled_even_when_checkout_pull_fails() {
        // A clean-but-diverged main checkout can fail the best-effort pull, but
        // the externally-advanced tip is still on origin and the sibling
        // reconcile fetches it into the shared store itself. The outcome must
        // still be `Pulled` so the caller reconciles in-flight workspaces.
        let db = migrated_db().await;
        insert_project(&db, "local", "/repos/local").await;

        let mut git = MockGitClient::new();
        git.expect_remote_get_url()
            .with(function(|path: &Path| path == Path::new("/repos/local")))
            .returning(|_| Ok("https://github.com/acme/workspace.git".to_string()));
        expect_head_attached(&mut git, "main");
        git.expect_status()
            .with(function(|path: &Path| path == Path::new("/repos/local")))
            .returning(|_| Ok(String::new()));
        git.expect_pull()
            .with(
                function(|path: &Path| path == Path::new("/repos/local")),
                eq("origin"),
                eq("main"),
            )
            .returning(|_, _, _| Err("local changes would be overwritten by merge".to_string()));

        let outcome = pull_project_on_default_branch_push(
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
            PushRemoteSyncOutcome::Pulled {
                project_id: "local".to_string(),
                default_branch: "main".to_string(),
                checkout: CheckoutAfterPush::NotExamined,
            },
            "a failed main-checkout pull must not suppress the sibling reconcile signal, \
             and a reconcile that failed examined nothing"
        );
    }

    #[tokio::test]
    async fn push_sync_skips_main_checkout_reconcile_when_dirty_but_still_signals_pulled() {
        let db = migrated_db().await;
        insert_project(&db, "local", "/repos/local").await;

        let mut git = MockGitClient::new();
        git.expect_remote_get_url()
            .with(function(|path: &Path| path == Path::new("/repos/local")))
            .returning(|_| Ok("https://github.com/acme/workspace.git".to_string()));
        git.expect_status()
            .with(function(|path: &Path| path == Path::new("/repos/local")))
            .returning(|_| Ok(" M src/lib.rs".to_string()));
        git.expect_pull().never();
        git.expect_run().never();

        let outcome = pull_project_on_default_branch_push(
            &db,
            Path::new("/nonexistent-cairn-home"),
            &git,
            "acme/workspace",
            "refs/heads/main",
            "main",
        )
        .await
        .unwrap();

        // Tracked edits skip the reconcile: the checkout was not examined, so
        // an open stranded-checkout hold is not released on it.
        assert_eq!(
            outcome,
            PushRemoteSyncOutcome::Pulled {
                project_id: "local".to_string(),
                default_branch: "main".to_string(),
                checkout: CheckoutAfterPush::NotExamined,
            }
        );
    }

    #[tokio::test]
    async fn push_sync_uses_resolved_default_branch_for_checkout_reconcile() {
        let db = migrated_db().await;
        insert_project(&db, "local", "/repos/local").await;
        crud::seed_default_branch_db(&db, "local", "develop")
            .await
            .unwrap();

        let mut git = MockGitClient::new();
        git.expect_remote_get_url()
            .with(function(|path: &Path| path == Path::new("/repos/local")))
            .returning(|_| Ok("https://github.com/acme/workspace.git".to_string()));
        git.expect_status()
            .with(function(|path: &Path| path == Path::new("/repos/local")))
            .returning(|_| Ok(String::new()));
        expect_head_attached(&mut git, "develop");
        git.expect_pull()
            .with(
                function(|path: &Path| path == Path::new("/repos/local")),
                eq("origin"),
                eq("develop"),
            )
            .returning(|_, _, _| Ok(()));

        let outcome = pull_project_on_default_branch_push(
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
            PushRemoteSyncOutcome::Pulled {
                project_id: "local".to_string(),
                default_branch: "develop".to_string(),
                checkout: CheckoutAfterPush::Examined(None),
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

        let outcome = pull_project_on_default_branch_push(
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
