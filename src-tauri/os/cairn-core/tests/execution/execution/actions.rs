use cairn_core::execution::actions::*;
use cairn_core::execution::actions::{
    handle_close_issue_for_test as handle_close_issue,
    shell_action_request_for_test as shell_action_request,
};
use cairn_core::models::{ActionNodeConfig, ActionRun, RecipeNode};
use cairn_core_base::storage::{DbError, LocalDb};
use cairn_db::turso::params;

mod tests {
    use super::testing::{lock_orchestrator, test_db};
    use super::*;
    #[tokio::test]
    async fn recipe_close_releases_endorsements() {
        let orch = lock_orchestrator().await;
        let db = &orch.db.local;
        db.execute_script(
            "INSERT INTO projects(id,workspace_id,name,key,repo_path,created_at,updated_at)
             VALUES('release-project','default','Release','release','/tmp/release',1,1);
             INSERT INTO issues(id,project_id,number,title,status,created_at,updated_at)
             VALUES('release-issue','release-project',1,'Release','backlog',1,1);
             INSERT INTO executions(id,recipe_id,issue_id,project_id,status,started_at,seq)
             VALUES('release-exec','recipe','release-issue','release-project','complete',1,1);",
        )
        .await
        .unwrap();
        cairn_core::issues::crud::endorsement_lifecycle_tests::seed(db, "release-issue").await;
        let action = ActionRun {
            id: "release-action".into(),
            execution_id: "release-exec".into(),
            recipe_node_id: "close".into(),
            action_config_id: "builtin:close_issue".into(),
            issue_id: Some("release-issue".into()),
            project_id: "release-project".into(),
            status: "running".parse().unwrap(),
            inputs: None,
            output: None,
            error_message: None,
            started_at: Some(1),
            completed_at: None,
            created_at: 1,
            parent_job_id: None,
            uri_segment: Some("close".into()),
        };
        handle_close_issue(&orch, &action).await.unwrap();
        cairn_core::issues::crud::endorsement_lifecycle_tests::assert_released(
            db,
            "release-issue",
            "closed",
        )
        .await;
    }

    #[test]
    fn the_recipe_merge_routes_once_through_the_canonical_boundary() {
        let source = include_str!("../../../src/execution/actions.rs");
        let start = source
            .find("async fn handle_merge_pr(")
            .expect("handle_merge_pr exists");
        let end = start
            + source[start..]
                .find("\n}\n")
                .expect("handle_merge_pr has a closing brace");
        let body = &source[start..end];
        assert_eq!(body.matches("merge_pr_for_job(").count(), 1, "{body}");
        for probe in [
            "source_conflict_report",
            "conflict_recovery_hint",
            "Refusing to merge",
            "ensure_resolution_not_blocked",
        ] {
            assert!(
                !body.contains(probe),
                "handle_merge_pr must not decide `{probe}` itself"
            );
        }
    }

    #[tokio::test]
    async fn pr_input_resolves_to_create_pr_not_higher_versioned_ctx_self() {
        let db = test_db().await;
        db.write(|conn| {
            Box::pin(async move {
                conn.execute("INSERT INTO workspaces (id, name, created_at, updated_at) VALUES ('w-1','W',1,1)", ()).await?;
                conn.execute("INSERT INTO projects (id, workspace_id, name, key, repo_path, created_at, updated_at) VALUES ('p-1','w-1','P','p','/tmp/p',1,1)", ()).await?;
                conn.execute("INSERT INTO issues (id, project_id, number, title, status, attention, created_at, updated_at) VALUES ('i-1','p-1',1,'T','active','none',1,1)", ()).await?;
                conn.execute("INSERT INTO executions (id, recipe_id, issue_id, project_id, status, started_at, seq, snapshot) VALUES ('e-1','recipe-1','i-1','p-1','running',1,1,'{}')", ()).await?;
                conn.execute("INSERT INTO jobs (id, execution_id, recipe_node_id, issue_id, project_id, status, uri_segment, node_name, created_at, updated_at) VALUES ('j-coord','e-1','coord','i-1','p-1','complete','coord','coord',1,1)", ()).await?;
                conn.execute("INSERT INTO artifacts (id, job_id, artifact_type, confirmed, data, version, output_name, created_at, updated_at) VALUES ('a-pr','j-coord','create-pr',1,'{\"title\":\"Real PR\",\"body\":\"ship it\"}',1,'create-pr',1,1)", ()).await?;
                conn.execute("INSERT INTO artifacts (id, job_id, artifact_type, confirmed, data, version, output_name, created_at, updated_at) VALUES ('a-plan','j-coord','plan',1,'{\"title\":\"Plan doc\",\"content\":\"living doc\"}',2,'plan',1,1)", ()).await?;
                Ok::<_, DbError>(())
            })
        })
        .await
        .unwrap();

        let exclude = vec!["plan".to_string()];

        let by_name = latest_artifact_for_job(&db, "j-coord", "create-pr", &exclude)
            .await
            .unwrap()
            .expect("create-pr artifact");
        assert_eq!(by_name.output_name.as_deref(), Some("create-pr"));

        let by_handle = latest_artifact_for_job(&db, "j-coord", "context-out", &exclude)
            .await
            .unwrap()
            .expect("fallback resolves to create-pr");
        assert_eq!(by_handle.output_name.as_deref(), Some("create-pr"));

        let plan = latest_artifact_for_job(&db, "j-coord", "plan", &[])
            .await
            .unwrap()
            .expect("plan artifact still present");
        assert_eq!(plan.output_name.as_deref(), Some("plan"));
    }

    #[tokio::test]
    async fn completing_a_pr_node_never_executes_a_declared_merge() {
        use cairn_core::internal::orchestrator::OrchestratorBuilder;
        use cairn_core::models::{
            ExecutionSnapshot, RecipeSnapshot, RecipeTrigger, TriggerContext, TriggerType,
        };
        use cairn_core_base::db::DbState;
        use cairn_core_base::services::testing::TestServicesBuilder;
        use cairn_core_base::storage::SearchIndex;
        use std::collections::HashMap;
        use std::sync::Arc;

        for (case, action_params) in [
            ("default", serde_json::json!({})),
            (
                "former-auto-merge",
                serde_json::json!({ "action": "merge" }),
            ),
        ] {
            let node = RecipeNode {
                id: "pr".to_string(),
                node_type: cairn_core::models::RecipeNodeType::Pr,
                name: "PR".to_string(),
                position: cairn_core::models::NodePosition { x: 0.0, y: 0.0 },
                parent_id: None,
                trigger_config: None,
                agent_config: None,
                action_config: Some(ActionNodeConfig {
                    action_config_id: None,
                    action: String::new(),
                    action_params,
                    input_schema: None,
                    output_schema: None,
                }),
                checkpoint_config: None,
                artifact_config: None,
                condition_config: None,
                decision_config: None,
                context_config: None,
            };
            let snapshot = ExecutionSnapshot::new(
                RecipeSnapshot {
                    id: "recipe".to_string(),
                    name: "Recipe".to_string(),
                    description: None,
                    trigger: RecipeTrigger::Manual,
                    nodes: vec![node.clone()],
                    edges: vec![],
                },
                HashMap::new(),
                HashMap::new(),
                TriggerContext {
                    issue_id: Some("i-pr".to_string()),
                    project_id: "p-pr".to_string(),
                    trigger_type: TriggerType::Manual,
                    event_payload: None,
                    initiated_via: None,
                },
            )
            .to_json()
            .unwrap();
            let temp = tempfile::tempdir().unwrap();
            let local = Arc::new(
                LocalDb::open_migrated_for_test(temp.path().join("pr.db"))
                    .await
                    .unwrap(),
            );
            local.write(|conn| {
                let snapshot = snapshot.clone();
                Box::pin(async move {
                    conn.execute("INSERT INTO projects (id, workspace_id, name, key, repo_path, created_at, updated_at) VALUES ('p-pr','default','P','p','/tmp/p',1,1)", ()).await?;
                    conn.execute("INSERT INTO issues (id, project_id, number, title, status, attention, created_at, updated_at) VALUES ('i-pr','p-pr',1,'PR','active','none',1,1)", ()).await?;
                    conn.execute("INSERT INTO executions (id, recipe_id, issue_id, project_id, status, started_at, seq, snapshot) VALUES ('e-pr','recipe','i-pr','p-pr','running',1,1,?1)", params![snapshot.as_str()]).await?;
                    conn.execute("INSERT INTO jobs (id, execution_id, recipe_node_id, issue_id, project_id, status, node_name, uri_segment, branch, created_at, updated_at) VALUES ('j-pr','e-pr','builder','i-pr','p-pr','complete','Builder','builder','agent/p-1-builder',1,1)", ()).await?;
                    conn.execute("INSERT INTO action_runs (id, execution_id, recipe_node_id, action_config_id, issue_id, project_id, status, parent_job_id, created_at) VALUES ('ar-pr','e-pr','pr','builtin:pr','i-pr','p-pr','running','j-pr',1)", ()).await?;
                    Ok::<_, DbError>(())
                })
            }).await.unwrap();
            let search = Arc::new(SearchIndex::open_or_create(temp.path().join("search")).unwrap());
            let db = Arc::new(DbState::new(local.clone(), search));
            let orch = OrchestratorBuilder::new(
                db,
                Arc::new(TestServicesBuilder::new().build()),
                temp.path().join("config"),
                cairn_core::surface_testing::surface_ports(),
            )
            .boot_at(0)
            .build();
            crate::execution::arm(&orch);

            complete_action_run(&orch, "ar-pr", &node, None)
                .await
                .unwrap_or_else(|error| panic!("{case}: {error}"));
            assert_eq!(
                local
                    .query_text("SELECT status FROM action_runs WHERE id='ar-pr'", ())
                    .await
                    .unwrap()
                    .as_deref(),
                Some("blocked"),
                "{case} must await an explicit merge"
            );
        }
    }

    fn run_envelope(
        text: &str,
        over_ceiling: Option<cairn_common::read::OverCeiling>,
    ) -> cairn_common::read::RunBatchEnvelope {
        cairn_common::read::RunBatchEnvelope {
            text: text.to_string(),
            images: vec![],
            invalid_input: false,
            data: None,
            over_ceiling,
            items: Vec::new(),
            batch: None,
            handle: None,
            timeout_summary: None,
        }
    }

    #[test]
    fn a_shell_action_fails_from_its_items_exit_status_not_its_text() {
        use cairn_common::read::{RunItemEnd, RunItemStatus};
        let envelope = cairn_common::read::RunBatchEnvelope {
            items: vec![RunItemStatus {
                exit_code: Some(3),
                ended: RunItemEnd::Exited,
                succeeded: false,
            }],
            ..run_envelope("partial output, no exit line", None)
        };
        let error = shell_action_result(envelope).unwrap_err();
        assert!(error.contains("exit code 3"), "{error}");

        let timed_out = cairn_common::read::RunBatchEnvelope {
            items: vec![RunItemStatus::failed(RunItemEnd::TimedOut)],
            ..run_envelope("Command timed out after 10ms", None)
        };
        assert!(shell_action_result(timed_out).is_err());
    }

    #[test]
    fn a_shell_action_records_its_whole_output() {
        let request =
            shell_action_request("/tmp".into(), "run".into(), "make report", "report", "ar");
        assert!(!request.is_model_facing());

        let stdout = format!("{}the verdict line", "build log line\n".repeat(10_000));
        let result = shell_action_result(run_envelope(&stdout, None)).unwrap();
        assert_eq!(result["stdout"], stdout.as_str());
        assert_eq!(result["exit_code"], 0);
    }

    #[test]
    fn a_shell_action_whose_output_was_refused_fails_instead_of_recording_the_refusal() {
        let over = cairn_common::read::OverCeiling {
            ceiling_bytes: 8 << 20,
            batch_ceiling_bytes: 12 << 20,
            items: vec![cairn_common::read::OverCeilingItem {
                index: 0,
                header: "make report".into(),
                bytes: 9 << 20,
            }],
        };
        shell_action_result(run_envelope("refused: output too large", Some(over))).unwrap_err();
    }
}
