//! Shared `#[cfg(test)]` fixtures for the `actions` submodule tests: a migrated
//! in-memory DB, a test `Orchestrator`, and merge-request seed helpers.

use cairn_core::internal::db::DbState;
use cairn_core::internal::orchestrator::Orchestrator;
use cairn_core::internal::services::testing::{
    CapturingEmitter, MockGitClient, TestServicesBuilder,
};
use cairn_core::internal::storage::{LocalDb, SearchIndex};
use cairn_db::turso::params;
use std::sync::Arc;

pub(super) async fn migrated_db() -> LocalDb {
    cairn_core::internal::storage::migrated_test_db("reconcile-test.db").await
}

/// The service builder takes an emitter by value; the test also needs to read
/// what was emitted, so it keeps a handle and hands the builder this shim.
struct SharedEmitter(Arc<CapturingEmitter>);

impl cairn_core::internal::services::EventEmitter for SharedEmitter {
    fn emit(&self, event: &str, payload: serde_json::Value) -> Result<(), String> {
        self.0.emit(event, payload)
    }

    fn emit_empty(&self, event: &str) -> Result<(), String> {
        self.0.emit_empty(event)
    }
}

pub(super) fn test_orchestrator(db: LocalDb, git: MockGitClient) -> Orchestrator {
    test_orchestrator_with_emitter(db, git).0
}

/// A test orchestrator beside the emitter its notifications land in, for the
/// assertions that care about how many `db-change` events a path produces.
pub(super) fn test_orchestrator_with_emitter(
    db: LocalDb,
    git: MockGitClient,
) -> (Orchestrator, Arc<CapturingEmitter>) {
    let temp = tempfile::tempdir().unwrap();
    let config_dir = temp.keep();
    let index_path = config_dir.join("search-index.db");
    let db_state = Arc::new(DbState::new(
        Arc::new(db),
        Arc::new(SearchIndex::open_or_create(index_path).unwrap()),
    ));
    let emitter = Arc::new(CapturingEmitter::new());
    let services = Arc::new(
        TestServicesBuilder::new()
            .with_git(git)
            .with_emitter(SharedEmitter(emitter.clone()))
            .build(),
    );
    (
        Orchestrator::builder(
            db_state,
            services,
            config_dir,
            cairn_core::surface_testing::surface_ports(),
        )
        .build(),
        emitter,
    )
}

/// Seed a project + issue + a `merge_requests` row owned by `owner_id` whose
/// PR merges into `target_branch`. No jobs are seeded, so worktree teardown
/// during reconcile is a no-op (the issue has nothing to tear down).
pub(super) async fn seed_merge_request(
    db: &LocalDb,
    owner_id: &str,
    repo_path: &str,
    target_branch: &str,
) {
    let owner_id = owner_id.to_string();
    let repo_path = repo_path.to_string();
    let target_branch = target_branch.to_string();
    db.write(|conn| {
            let owner_id = owner_id.clone();
            let repo_path = repo_path.clone();
            let target_branch = target_branch.clone();
            Box::pin(async move {
                conn.execute(
                    "INSERT INTO projects (id, workspace_id, name, key, repo_path, default_branch, created_at, updated_at)
                     VALUES ('proj-1', 'default', 'Project', 'proj', ?1, 'main', 1, 1)",
                    params![repo_path.as_str()],
                )
                .await?;
                conn.execute(
                    "INSERT INTO issues (id, project_id, number, title, status, created_at, updated_at)
                     VALUES ('issue-1', 'proj-1', 1, 'Issue', 'active', 1, 1)",
                    (),
                )
                .await?;
                conn.execute(
                    "INSERT INTO merge_requests (id, job_id, project_id, issue_id, title, source_branch, target_branch, status, opened_at, updated_at, github_pr_number, github_pr_url)
                     VALUES ('mr-1', ?1, 'proj-1', 'issue-1', 'PR', 'agent/proj-2-child', ?2, 'merged', 1, 1, 7, 'https://example.com/pr/7')",
                    params![owner_id.as_str(), target_branch.as_str()],
                )
                .await?;
                Ok(())
            })
        })
        .await
        .unwrap();
}

pub(super) async fn seed_local_open_merge_request(db: &LocalDb, owner_id: &str) {
    let owner_id = owner_id.to_string();
    db.write(|conn| {
            let owner_id = owner_id.clone();
            Box::pin(async move {
                conn.execute(
                    "INSERT INTO projects (id, workspace_id, name, key, repo_path, default_branch, created_at, updated_at)
                     VALUES ('proj-local', 'default', 'Project', 'proj', '/repo', 'main', 1, 1)",
                    (),
                )
                .await?;
                conn.execute(
                    "INSERT INTO issues (id, project_id, number, title, status, created_at, updated_at)
                     VALUES ('issue-local', 'proj-local', 2, 'Issue', 'active', 1, 1)",
                    (),
                )
                .await?;
                conn.execute(
                    "INSERT INTO merge_requests (id, job_id, project_id, issue_id, title, body, source_branch, target_branch, status, opened_at, updated_at)
                     VALUES ('mr-local', ?1, 'proj-local', 'issue-local', 'Old title', 'Old body', 'agent/proj-2-builder', 'main', 'open', 1, 1)",
                    params![owner_id.as_str()],
                )
                .await?;
                Ok(())
            })
        })
        .await
        .unwrap();
}

/// A merge request bound to a live GitHub pull request, so the create-pr
/// artifact sync has an external head to advance.
pub(super) async fn seed_remote_open_merge_request(db: &LocalDb, owner_id: &str, repo_path: &str) {
    let owner_id = owner_id.to_string();
    let repo_path = repo_path.to_string();
    db.write(|conn| {
            let owner_id = owner_id.clone();
            let repo_path = repo_path.clone();
            Box::pin(async move {
                conn.execute(
                    "INSERT INTO projects (id, workspace_id, name, key, repo_path, default_branch, created_at, updated_at)
                     VALUES ('proj-remote', 'default', 'Project', 'proj', ?1, 'main', 1, 1)",
                    params![repo_path.as_str()],
                )
                .await?;
                conn.execute(
                    "INSERT INTO issues (id, project_id, number, title, status, created_at, updated_at)
                     VALUES ('issue-remote', 'proj-remote', 4, 'Issue', 'active', 1, 1)",
                    (),
                )
                .await?;
                conn.execute(
                    "INSERT INTO merge_requests (id, job_id, project_id, issue_id, title, body, source_branch, target_branch, status, is_local, opened_at, updated_at, github_pr_number, github_pr_url)
                     VALUES ('mr-remote', ?1, 'proj-remote', 'issue-remote', 'Old title', 'Old body', 'agent/proj-4-builder-0', 'main', 'open', 0, 1, 1, 2833, 'https://example.com/pr/2833')",
                    params![owner_id.as_str()],
                )
                .await?;
                Ok(())
            })
        })
        .await
        .unwrap();
}
