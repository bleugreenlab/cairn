//! Fixture for an execution whose PR node is wired to a producer's Create-PR artifact.

use cairn_core_base::storage::LocalDb;
use cairn_db::turso::params;

pub async fn seed_pr_node_merge_request_for_artifact_job(db: &LocalDb) {
    let snapshot = serde_json::json!({
            "recipe": {
                "id": "recipe-1",
                "name": "Recipe",
                "description": null,
                "trigger": "manual",
                "nodes": [
                    {"id": "builder", "nodeType": "agent", "name": "Builder", "position": {"x": 0.0, "y": 0.0}},
                    {"id": "pr", "nodeType": "pr", "name": "PR", "position": {"x": 1.0, "y": 0.0}}
                ],
                "edges": [
                    {"id": "edge-1", "edgeType": "context", "sourceNodeId": "builder", "sourceHandle": "create-pr", "targetNodeId": "pr", "targetHandle": "create-pr"}
                ]
            },
            "agents": {},
            "skills": {},
            "triggerContext": {"issueId": "issue-pr-node", "projectId": "proj-pr-node", "triggerType": "manual"},
            "createdAt": 1
        })
        .to_string();
    db.write(|conn| {
            let snapshot = snapshot.clone();
            Box::pin(async move {
                conn.execute(
                    "INSERT INTO projects (id, workspace_id, name, key, repo_path, default_branch, created_at, updated_at)
                     VALUES ('proj-pr-node', 'default', 'Project', 'proj', '/repo', 'main', 1, 1)",
                    (),
                )
                .await?;
                conn.execute(
                    "INSERT INTO issues (id, project_id, number, title, status, created_at, updated_at)
                     VALUES ('issue-pr-node', 'proj-pr-node', 3, 'Issue', 'active', 1, 1)",
                    (),
                )
                .await?;
                conn.execute(
                    "INSERT INTO executions (id, recipe_id, issue_id, project_id, status, snapshot, started_at, seq)
                     VALUES ('exec-pr-node', 'recipe-1', 'issue-pr-node', 'proj-pr-node', 'running', ?1, 1, 1)",
                    params![snapshot.as_str()],
                )
                .await?;
                conn.execute(
                    "INSERT INTO jobs (id, execution_id, recipe_node_id, status, issue_id, project_id, created_at, updated_at)
                     VALUES ('builder-job', 'exec-pr-node', 'builder', 'complete', 'issue-pr-node', 'proj-pr-node', 1, 1)",
                    (),
                )
                .await?;
                conn.execute(
                    "INSERT INTO action_runs(id, execution_id, recipe_node_id, action_config_id, issue_id, project_id, status, created_at, parent_job_id)
                     VALUES ('pr-action-run', 'exec-pr-node', 'pr', 'builtin:pr', 'issue-pr-node', 'proj-pr-node', 'blocked', 2, 'builder-job')",
                    (),
                )
                .await?;
                conn.execute(
                    "INSERT INTO merge_requests (id, job_id, project_id, issue_id, title, body, source_branch, target_branch, status, opened_at, updated_at)
                     VALUES ('mr-pr-node', 'builder-job', 'proj-pr-node', 'issue-pr-node', 'Old title', 'Old body', 'agent/proj-3-builder', 'main', 'open', 1, 1)",
                    (),
                )
                .await?;
                Ok(())
            })
        })
        .await
        .unwrap();
}

pub async fn merge_journal_test_db() -> LocalDb {
    let dir = tempfile::tempdir().unwrap();
    let db = LocalDb::open_migrated_for_test(dir.keep().join("merge-journal.db"))
        .await
        .unwrap();
    db.execute(
        "INSERT INTO workspaces (id, name, created_at, updated_at)
         VALUES ('workspace', 'Workspace', 1, 1)",
        (),
    )
    .await
    .unwrap();
    db.execute(
        "INSERT INTO projects (
            id, workspace_id, name, key, repo_path, human_base_merge_policy,
            created_at, updated_at
         ) VALUES (
            'project', 'workspace', 'Project', 'project', '/tmp/repo',
            '{\"version\":1,\"state\":\"disabled\"}', 1, 1
         )",
        (),
    )
    .await
    .unwrap();
    db.execute(
        "INSERT INTO merge_requests (
            id, job_id, project_id, title, source_branch, target_branch,
            opened_at, updated_at
         ) VALUES ('mr', 'job', 'project', 'PR', 'feature', 'main', 1, 1)",
        (),
    )
    .await
    .unwrap();
    db
}

/// A real checkout in the state the 12-10 repair failures left: a jj export
/// moved `main` from `before` to `tip` (as the reflog records), and HEAD is
/// attached at `tip` while the index and files are still `before`'s.
pub struct StaleCheckout {
    temp: tempfile::TempDir,
    pub tip: String,
}

impl StaleCheckout {
    #[allow(clippy::new_without_default)]
    pub fn new() -> Self {
        let temp = tempfile::tempdir().unwrap();
        let checkout = Self {
            temp,
            tip: String::new(),
        };
        checkout.git(&["init", "-q", "-b", "main"]);
        checkout.git(&["config", "core.logAllRefUpdates", "true"]);
        checkout.write("kept.txt", "kept\n");
        checkout.write("landed.txt", "before\n");
        checkout.git(&["add", "-A"]);
        checkout.git(&["commit", "-q", "-m", "before"]);
        let before = checkout.git(&["rev-parse", "HEAD"]);
        checkout.git(&["checkout", "-q", "--detach"]);
        checkout.write("landed.txt", "after\n");
        checkout.git(&["commit", "-q", "-am", "landing"]);
        let tip = checkout.git(&["rev-parse", "HEAD"]);
        checkout.git(&["checkout", "-q", &before]);
        checkout.git(&[
            "update-ref",
            "-m",
            cairn_vcs::checkout::JJ_EXPORT_REFLOG_MESSAGE,
            "refs/heads/main",
            &tip,
            &before,
        ]);
        checkout.git(&["symbolic-ref", "HEAD", "refs/heads/main"]);
        Self { tip, ..checkout }
    }

    pub fn path(&self) -> &str {
        self.temp.path().to_str().unwrap()
    }

    pub fn git(&self, args: &[&str]) -> String {
        let out = std::process::Command::new("git")
            .args(["-c", "user.email=a@b", "-c", "user.name=a"])
            .args(args)
            .current_dir(self.temp.path())
            .output()
            .unwrap();
        assert!(
            out.status.success(),
            "git {args:?}: {}",
            String::from_utf8_lossy(&out.stderr)
        );
        String::from_utf8(out.stdout).unwrap().trim().to_string()
    }

    pub fn write(&self, path: &str, content: &str) {
        std::fs::write(self.temp.path().join(path), content).unwrap();
    }
}
