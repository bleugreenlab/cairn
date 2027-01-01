use super::testing::in_tree_defaults;
use super::*;
use crate::storage::LocalDb;

async fn migrated_db() -> LocalDb {
    crate::storage::migrated_test_db("job-creation-test.db").await
}

#[tokio::test]
async fn stale_creation_callbacks_cannot_materialize_fenced_work() {
    let db = migrated_db().await;
    db.write(|conn| {
        Box::pin(async move {
            for lifecycle in ["superseded", "withdrawn"] {
                conn.execute(
                    "INSERT INTO executions(id, recipe_id, status, started_at, lifecycle)
                     VALUES (?1, 'r', ?1, 1, ?1)",
                    (lifecycle,),
                )
                .await?;
                assert!(
                    create_jobs_for_execution_conn(conn, &*in_tree_defaults(), lifecycle)
                        .await?
                        .is_empty()
                );
            }
            let mut rows = conn.query("SELECT COUNT(*) FROM jobs", ()).await?;
            assert_eq!(rows.next().await?.unwrap().i64(0)?, 0);
            Ok(())
        })
    })
    .await
    .unwrap();
}

#[tokio::test(flavor = "current_thread")]
async fn a_pull_request_only_execution_gets_one_job_that_carries_its_branch() {
    let db = migrated_db().await;
    db.write(|conn| {
        Box::pin(async move {
            conn.execute(
                "INSERT INTO projects (id, workspace_id, name, key, repo_path, default_branch, created_at, updated_at)
                 VALUES ('proj-1', 'default', 'Project', 'proj', '/repo', 'main', 1, 1)",
                (),
            )
            .await?;
            conn.execute(
                "INSERT INTO issues (id, project_id, number, title, created_at, updated_at)
                 VALUES ('i', 'proj-1', 1, 'Batch merge #1', 1, 1)",
                (),
            )
            .await?;
            let snapshot = serde_json::json!({
                "recipe": {
                    "id": "r", "name": "R", "description": null, "trigger": "manual",
                    "nodes": [{
                        "id": "pr", "nodeType": "pr", "name": "PR",
                        "position": {"x": 0.0, "y": 0.0}
                    }],
                    "edges": []
                },
                "agents": {}, "skills": {},
                "triggerContext": {"projectId": "proj-1", "issueId": "i", "triggerType": "manual"},
                "adoptedBranch": "batch/proj-1",
                "createdAt": 1
            });
            conn.execute(
                "INSERT INTO executions (id, recipe_id, issue_id, status, started_at, seq, snapshot)
                 VALUES ('e', 'r', 'i', 'running', 1, 1, ?1)",
                (snapshot.to_string(),),
            )
            .await?;
            let defaults = in_tree_defaults();
            let jobs = create_jobs_for_execution_conn(conn, &*defaults, "e").await?;
            assert_eq!(jobs.len(), 1);
            assert_eq!(jobs[0].branch.as_deref(), Some("batch/proj-1"));
            assert!(crate::db_records::is_branch_carrier_conn(conn, &jobs[0].id).await?);
            assert!(create_jobs_for_execution_conn(conn, &*defaults, "e").await?.is_empty());

            crate::advancement::recompute_execution_jobs_conn(conn, "e", &HashSet::new()).await?;
            assert_eq!(
                crate::db_records::branch_carrier_of_execution_conn(conn, "e").await?,
                Some(jobs[0].id.clone()),
                "the job sweep leaves the carrier finished"
            );
            Ok(())
        })
    })
    .await
    .unwrap();
}

#[tokio::test(flavor = "current_thread")]
async fn inherit_job_links_to_parent_on_the_longer_control_path() {
    let db = migrated_db().await;
    db.write(|conn| {
        Box::pin(async move {
            conn.execute(
                "INSERT INTO projects (id, workspace_id, name, key, repo_path, default_branch, created_at, updated_at)
                 VALUES ('proj-1', 'default', 'Project', 'proj', '/repo', 'main', 1, 1)",
                (),
            )
            .await?;
            let nodes = [
                ("trigger", "trigger"),
                ("short", "action"),
                ("long", "action"),
                ("transit", "action"),
                ("parent", "agent"),
                ("join", "agent"),
            ]
            .map(|(id, node_type)| {
                let mut node = serde_json::json!({
                    "id": id, "nodeType": node_type, "name": id,
                    "position": {"x": 0.0, "y": 0.0},
                });
                if id == "join" {
                    node["agentConfig"] = serde_json::json!({
                        "agentConfigId": "Explore", "gitConfig": {"branchMode": "inherit"},
                    });
                }
                node
            });
            let edges = [
                ("trigger", "short"),
                ("trigger", "long"),
                ("short", "join"),
                ("long", "transit"),
                ("transit", "parent"),
                ("parent", "join"),
            ]
            .map(|(source, target)| {
                serde_json::json!({
                    "id": format!("{source}-{target}"),
                    "sourceNodeId": source, "targetNodeId": target,
                    "sourceHandle": "", "targetHandle": "", "edgeType": "control",
                })
            });
            let snapshot = serde_json::json!({
                "recipe": {
                    "id": "r", "name": "R", "description": null, "trigger": "manual",
                    "nodes": nodes, "edges": edges,
                },
                "agents": {}, "skills": {},
                "triggerContext": {"projectId": "proj-1", "triggerType": "manual"},
                "createdAt": 1,
            });
            conn.execute(
                "INSERT INTO executions (id, recipe_id, project_id, status, started_at, snapshot)
                 VALUES ('e', 'r', 'proj-1', 'running', 1, ?1)",
                (snapshot.to_string(),),
            )
            .await?;
            create_jobs_for_execution_conn(conn, &*in_tree_defaults(), "e").await?;

            let mut rows = conn
                .query(
                    "SELECT child.parent_job_id, parent.id
                     FROM jobs child JOIN jobs parent ON parent.execution_id = child.execution_id
                     WHERE child.execution_id = 'e' AND child.recipe_node_id = 'join'
                       AND parent.recipe_node_id = 'parent'",
                    (),
                )
                .await?;
            let row = rows.next().await?.expect("both jobs were created");
            assert_eq!(row.opt_text(0)?, Some(row.text(1)?));
            Ok(())
        })
    })
    .await
    .unwrap();
}

#[tokio::test(flavor = "current_thread")]
async fn an_unpinned_fork_task_forks_its_parents_session_on_any_provider() {
    use crate::models::{
        DelegatedOutputContract, DelegatedOwnershipScope, DelegatedSessionStrategy,
        DelegatedStatus, DelegatedWorkPacket, DelegationOrigin, OutputSchema,
    };
    let db = migrated_db().await;
    db.write(|conn| {
        Box::pin(async move {
            conn.execute(
                "INSERT INTO projects (id, workspace_id, name, key, repo_path, default_branch, created_at, updated_at)
                 VALUES ('proj-1', 'default', 'Project', 'proj', '/repo', 'main', 1, 1)",
                (),
            )
            .await?;
            let snapshot = serde_json::json!({
                "recipe": {
                    "id": "r", "name": "R", "description": null, "trigger": "manual",
                    "nodes": [{
                        "id": "task-1", "nodeType": "agent", "name": "map",
                        "position": {"x": 0.0, "y": 0.0},
                        "agentConfig": {"agentConfigId": "Explore"}
                    }],
                    "edges": []
                },
                "agents": {}, "skills": {},
                "triggerContext": {"projectId": "proj-1", "triggerType": "manual"},
                "createdAt": 1
            });
            conn.execute(
                "INSERT INTO executions (id, recipe_id, project_id, status, started_at, snapshot)
                 VALUES ('e', 'r', 'proj-1', 'running', 1, ?1)",
                (snapshot.to_string(),),
            )
            .await?;
            conn.execute(
                "INSERT INTO jobs (id, project_id, status, current_session_id, model, created_at, updated_at)
                 VALUES ('j-parent', 'proj-1', 'running', 'ps', 'gpt-5.6-sol', 1, 1)",
                (),
            )
            .await?;
            conn.execute(
                "INSERT INTO sessions (id, job_id, backend, status, sequence, created_at, updated_at, backend_id)
                 VALUES ('ps', 'j-parent', 'codex', 'open', 3, 1, 1, 'thread-1')",
                (),
            )
            .await?;
            let packet = DelegatedWorkPacket {
                read_only: None,
                id: "pk".to_string(),
                parent_job_id: "j-parent".to_string(),
                parent_turn_id: None,
                parent_tool_use_id: None,
                origin: DelegationOrigin::TaskTool,
                title: "map".to_string(),
                problem_statement: Some("map it".to_string()),
                prompt_digest: None,
                agent_config_id: "Explore".to_string(),
                ownership: DelegatedOwnershipScope {
                    cwd: "/tmp".to_string(),
                    fence: None,
                    sandbox: None,
                    on_escape: None,
                },
                session: DelegatedSessionStrategy {
                    mode: DelegatedSessionMode::Fork,
                },
                acceptance: Vec::new(),
                output_contract: DelegatedOutputContract {
                    schema_type: OutputSchema::Preset("return".to_string()),
                    tool_name: None,
                    description: None,
                },
                status: DelegatedStatus::Materialized,
                materialized_node_ids: vec!["task-1".to_string()],
                result_artifact_job_id: None,
                task_index: Some(0),
                models: None,
                background: false,
                owed_by_notice: false,
        task_skills: Default::default(),
                created_at: 1,
            };
            crate::delegated_packets::insert(conn, "e", &packet).await?;

            let snapshot = load_execution_snapshot_conn(conn, "e").await?;
            let nodes = snapshot_nodes_to_db(&snapshot);
            let job = insert_job_for_node_conn(
                conn,
                &*in_tree_defaults(),
                "e",
                "",
                "proj-1",
                &nodes[0],
                Some("Explore"),
                None,
                2,
                &snapshot,
            )
            .await?;
            let mut rows = conn
                .query(
                    "SELECT s.parent_session_id, s.backend FROM jobs j
                     JOIN sessions s ON s.id = j.current_session_id WHERE j.id = ?1",
                    (job.id.as_str(),),
                )
                .await?;
            let row = rows.next().await?.expect("the task has a session");
            assert_eq!(row.opt_text(0)?.as_deref(), Some("ps"));
            assert_eq!(row.text(1)?, "codex");
            Ok(())
        })
    })
    .await
    .unwrap();
}

#[tokio::test(flavor = "current_thread")]
async fn base_branch_falls_back_to_default_for_top_level_issue() {
    let db = migrated_db().await;
    db.write(|conn| {
        Box::pin(async move {
            conn.execute(
                "INSERT INTO projects (id, workspace_id, name, key, repo_path, default_branch, created_at, updated_at)
                 VALUES ('proj-1', 'default', 'Project', 'proj', '/repo', 'trunk', 1, 1)",
                (),
            )
            .await?;
            conn.execute(
                "INSERT INTO issues (id, project_id, number, title, created_at, updated_at)
                 VALUES ('issue-1', 'proj-1', 1, 'Issue', 1, 1)",
                (),
            )
            .await?;
            let branch = base_branch_for_issue_job(conn, &*in_tree_defaults(), "proj-1", "issue-1").await?;
            assert_eq!(branch.as_deref(), Some("trunk"));
            Ok(())
        })
    })
    .await
    .unwrap();
}

#[tokio::test(flavor = "current_thread")]
async fn base_branch_uses_parent_active_branch_for_child_issue() {
    let db = migrated_db().await;
    db.write(|conn| {
        Box::pin(async move {
            conn.execute(
                "INSERT INTO projects (id, workspace_id, name, key, repo_path, default_branch, created_at, updated_at)
                 VALUES ('proj-1', 'default', 'Project', 'proj', '/repo', 'main', 1, 1)",
                (),
            )
            .await?;
            conn.execute(
                "INSERT INTO issues (id, project_id, number, title, created_at, updated_at)
                 VALUES ('parent', 'proj-1', 1, 'Parent', 1, 1)",
                (),
            )
            .await?;
            conn.execute(
                "INSERT INTO issues (id, project_id, number, title, parent_issue_id, created_at, updated_at)
                 VALUES ('child', 'proj-1', 2, 'Child', 'parent', 1, 1)",
                (),
            )
            .await?;
            conn.execute(
                "INSERT INTO executions (id, recipe_id, issue_id, project_id, status, started_at, seq)
                 VALUES ('exec-1', 'recipe-default', 'parent', 'proj-1', 'running', 1, 1)",
                (),
            )
            .await?;
            conn.execute(
                "INSERT INTO jobs (id, execution_id, recipe_node_id, issue_id, project_id, status, branch, created_at, updated_at)
                 VALUES ('job-parent', 'exec-1', 'node', 'parent', 'proj-1', 'running', 'integration', 1, 1)",
                (),
            )
            .await?;
            let branch = base_branch_for_issue_job(conn, &*in_tree_defaults(), "proj-1", "child").await?;
            assert_eq!(branch.as_deref(), Some("integration"));
            Ok(())
        })
    })
    .await
    .unwrap();
}

#[tokio::test(flavor = "current_thread")]
async fn base_branch_inherits_parent_job_branch_via_parent_job_id() {
    let db = migrated_db().await;
    db.write(|conn| {
        Box::pin(async move {
            conn.execute(
                "INSERT INTO projects (id, workspace_id, name, key, repo_path, default_branch, created_at, updated_at)
                 VALUES ('proj-1', 'default', 'Project', 'proj', '/repo', 'main', 1, 1)",
                (),
            )
            .await?;
            conn.execute(
                "INSERT INTO issues (id, project_id, number, title, created_at, updated_at)
                 VALUES ('parent', 'proj-1', 1, 'Parent', 1, 1)",
                (),
            )
            .await?;
            conn.execute(
                "INSERT INTO executions (id, recipe_id, issue_id, project_id, status, started_at, seq)
                 VALUES ('exec-1', 'recipe-default', 'parent', 'proj-1', 'running', 1, 1)",
                (),
            )
            .await?;
            conn.execute(
                "INSERT INTO jobs (id, execution_id, recipe_node_id, issue_id, project_id, status, branch, created_at, updated_at)
                 VALUES ('job-parent', 'exec-1', 'node', 'parent', 'proj-1', 'complete', 'agent/coord-integration', 1, 1)",
                (),
            )
            .await?;
            conn.execute(
                "INSERT INTO issues (id, project_id, number, title, parent_issue_id, parent_job_id, created_at, updated_at)
                 VALUES ('child', 'proj-1', 2, 'Child', 'parent', 'job-parent', 1, 1)",
                (),
            )
            .await?;
            let branch = base_branch_for_issue_job(conn, &*in_tree_defaults(), "proj-1", "child").await?;
            assert_eq!(branch.as_deref(), Some("agent/coord-integration"));
            Ok(())
        })
    })
    .await
    .unwrap();
}

#[tokio::test(flavor = "current_thread")]
async fn base_branch_falls_back_to_default_when_parent_job_is_ambient() {
    let db = migrated_db().await;
    db.write(|conn| {
        Box::pin(async move {
            conn.execute(
                "INSERT INTO projects (id, workspace_id, name, key, repo_path, default_branch, created_at, updated_at)
                 VALUES ('proj-1', 'default', 'Project', 'proj', '/repo', 'main', 1, 1)",
                (),
            )
            .await?;
            conn.execute(
                "INSERT INTO issues (id, project_id, number, title, created_at, updated_at)
                 VALUES ('parent', 'proj-1', 1, 'Parent', 1, 1)",
                (),
            )
            .await?;
            conn.execute(
                "INSERT INTO executions (id, recipe_id, issue_id, project_id, status, started_at, seq)
                 VALUES ('exec-1', 'recipe-default', 'parent', 'proj-1', 'running', 1, 1)",
                (),
            )
            .await?;
            conn.execute(
                "INSERT INTO jobs (id, execution_id, recipe_node_id, issue_id, project_id, status, branch, created_at, updated_at)
                 VALUES ('job-parent', 'exec-1', 'node', 'parent', 'proj-1', 'running', NULL, 1, 1)",
                (),
            )
            .await?;
            conn.execute(
                "INSERT INTO issues (id, project_id, number, title, parent_issue_id, parent_job_id, created_at, updated_at)
                 VALUES ('child', 'proj-1', 2, 'Child', 'parent', 'job-parent', 1, 1)",
                (),
            )
            .await?;
            let branch = base_branch_for_issue_job(conn, &*in_tree_defaults(), "proj-1", "child").await?;
            assert_eq!(branch.as_deref(), Some("main"));
            Ok(())
        })
    })
    .await
    .unwrap();
}

#[tokio::test(flavor = "current_thread")]
async fn base_branch_honors_project_config_override() {
    let repo = tempfile::tempdir().unwrap();
    std::fs::create_dir_all(repo.path().join(".cairn")).unwrap();
    std::fs::write(
        repo.path().join(".cairn/config.yaml"),
        "defaultBranch: staging\n",
    )
    .unwrap();
    let repo_path = repo.path().to_string_lossy().to_string();

    let db = migrated_db().await;
    db.write(|conn| {
        let repo_path = repo_path.clone();
        Box::pin(async move {
            conn.execute(
                "INSERT INTO projects (id, workspace_id, name, key, repo_path, default_branch, created_at, updated_at)
                 VALUES ('proj-1', 'default', 'Project', 'proj', ?1, 'main', 1, 1)",
                (repo_path.as_str(),),
            )
            .await?;
            conn.execute(
                "INSERT INTO issues (id, project_id, number, title, created_at, updated_at)
                 VALUES ('issue-1', 'proj-1', 1, 'Issue', 1, 1)",
                (),
            )
            .await?;
            let branch = base_branch_for_issue_job(conn, &*in_tree_defaults(), "proj-1", "issue-1").await?;
            assert_eq!(branch.as_deref(), Some("staging"));
            Ok(())
        })
    })
    .await
    .unwrap();
}
