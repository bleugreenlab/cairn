use cairn_core::execution::delegation::runtime::common::refresh_packet_state;
use cairn_core::execution::delegation::runtime::resume::{
    background_completion_testing, claim_dependency_unblock, claim_parks_answered_by_resume,
    delegated_sibling_ids, is_call_child, mark_owed_by_notice, owed_batch_wake,
    prepare_parent_for_delegated_wait, prepare_parent_for_delegated_wait_db, release_task_wait_db,
    release_task_wait_for_message, resume_suspended_parent_after_task_completion,
    set_aside_tasks_text, task_tool_result_deliveries,
};
use cairn_core::internal::orchestrator::attention_push::Wake;
use cairn_core::models::DelegatedStatus;
use cairn_core_base::storage::{LocalDb, RowExt as _};

mod tests {
    use super::*;

    fn packet(
        id: &str,
        parent_job: &str,
        anchor: Option<&str>,
    ) -> cairn_core::models::DelegatedWorkPacket {
        packet_with_tool(id, parent_job, anchor, None)
    }

    fn packet_origin(
        id: &str,
        parent_job: &str,
        anchor: Option<&str>,
        origin: &str,
    ) -> cairn_core::models::DelegatedWorkPacket {
        let value = serde_json::json!({
            "id": id,
            "parentJobId": parent_job,
            "parentTurnId": anchor,
            "origin": origin,
            "title": "X",
            "problemStatement": "x",
            "agentConfigId": "A",
            "ownership": { "cwd": "/tmp" },
            "outputContract": { "schemaType": "return" },
            "status": "completed",
            "createdAt": 0
        });
        serde_json::from_value(value).unwrap()
    }

    #[test]
    fn sibling_ids_partition_by_origin() {
        let task = packet_origin("t", "job", Some("T1"), "task_tool");
        let call = packet_origin("c", "job", Some("T1"), "call_tool");
        let packets = vec![task.clone(), call.clone()];
        assert_eq!(
            delegated_sibling_ids(&packets, &task),
            vec!["t".to_string()]
        );
        assert_eq!(
            delegated_sibling_ids(&packets, &call),
            vec!["c".to_string()]
        );
    }

    fn packet_with_tool(
        id: &str,
        parent_job: &str,
        anchor: Option<&str>,
        parent_tool_use_id: Option<&str>,
    ) -> cairn_core::models::DelegatedWorkPacket {
        let mut value = serde_json::json!({
            "id": id,
            "parentJobId": parent_job,
            "parentTurnId": anchor,
            "origin": "task_tool",
            "title": "Explore",
            "problemStatement": "x",
            "agentConfigId": "Explore",
            "ownership": { "cwd": "/tmp" },
            "outputContract": { "schemaType": "return" },
            "status": "completed",
            "createdAt": 0
        });
        if let Some(parent_tool_use_id) = parent_tool_use_id {
            value["parentToolUseId"] = serde_json::json!(parent_tool_use_id);
        }
        serde_json::from_value(value).unwrap()
    }

    #[test]
    fn task_tool_result_deliveries_group_by_originating_change() {
        let rendered = vec![
            (
                packet_with_tool("a", "builder", Some("T1"), Some("tool_a")),
                "one".to_string(),
            ),
            (
                packet_with_tool("b", "builder", Some("T1"), Some("tool_b")),
                "two".to_string(),
            ),
            (
                packet_with_tool("c", "builder", Some("T1"), Some("tool_a")),
                "three".to_string(),
            ),
        ];

        let deliveries = task_tool_result_deliveries("run", "sess", &rendered, &[]).unwrap();

        assert_eq!(deliveries.len(), 2);
        assert_eq!(deliveries[0].tool_use_id, "tool_a");
        assert!(deliveries[0].content.contains("## Task 1: Explore\n\none"));
        assert!(deliveries[0]
            .content
            .contains("## Task 2: Explore\n\nthree"));
        assert_eq!(deliveries[1].tool_use_id, "tool_b");
        assert_eq!(deliveries[1].content, "two");
    }

    #[test]
    fn task_tool_result_deliveries_falls_back_when_any_id_missing() {
        let rendered = vec![(packet("a", "builder", Some("T1")), "one".to_string())];
        assert!(task_tool_result_deliveries("run", "sess", &rendered, &[]).is_none());
    }

    #[test]
    fn siblings_share_parent_and_anchor_turn() {
        let trigger = packet("a", "builder", Some("T1"));
        let packets = vec![
            packet("a", "builder", Some("T1")),
            packet("b", "builder", Some("T1")),
            packet("c", "builder", Some("T2")),
            packet("d", "other", Some("T1")),
        ];
        let mut ids = delegated_sibling_ids(&packets, &trigger);
        ids.sort();
        assert_eq!(ids, vec!["a".to_string(), "b".to_string()]);
    }

    #[test]
    fn unanchored_trigger_resumes_alone() {
        let trigger = packet("solo", "builder", None);
        let packets = vec![
            packet("solo", "builder", None),
            packet("other", "builder", None),
        ];
        assert_eq!(
            delegated_sibling_ids(&packets, &trigger),
            vec!["solo".to_string()]
        );
    }

    async fn migrated_db_with_dependency_anchor() -> LocalDb {
        let temp = tempfile::tempdir().unwrap();
        let db = LocalDb::open_migrated_for_test(temp.keep().join("agents-claim-test.db"))
            .await
            .unwrap();
        db.write(|conn| {
            Box::pin(async move {
                conn.execute(
                    "INSERT INTO projects(id, workspace_id, name, key, repo_path, created_at, updated_at) \
                     VALUES ('proj', 'default', 'P', 'proj', '/tmp/p', 0, 0)",
                    (),
                )
                .await?;
                conn.execute(
                    "INSERT INTO turns(id, session_id, sequence, state, yield_reason, created_at, updated_at) \
                     VALUES ('anchor', 'sess', 1, 'yielded', 'dependency_wait', 0, 0)",
                    (),
                )
                .await?;
                conn.execute(
                    "INSERT INTO jobs(id, status, project_id, created_at, updated_at, current_turn_id) \
                     VALUES ('job', 'pending', 'proj', 0, 0, 'anchor')",
                    (),
                )
                .await?;
                Ok(())
            })
        })
        .await
        .unwrap();
        db
    }

    async fn turn_state(db: &LocalDb, id: &str) -> String {
        let id = id.to_string();
        db.read(move |conn| {
            let id = id.clone();
            Box::pin(async move {
                let mut rows = conn
                    .query("SELECT state FROM turns WHERE id = ?1", (id.as_str(),))
                    .await?;
                rows.next().await?.unwrap().text(0)
            })
        })
        .await
        .unwrap()
    }

    #[tokio::test]
    async fn dependency_unblock_claim_is_won_once() {
        let db = migrated_db_with_dependency_anchor().await;
        assert!(claim_dependency_unblock(&db, "job", "anchor")
            .await
            .unwrap()
            .is_some());
        let successor_id = db
            .query_opt_text(
                "SELECT id FROM turns WHERE predecessor_id = ?1",
                ("anchor".to_string(),),
            )
            .await
            .unwrap()
            .unwrap();
        assert_eq!(turn_state(&db, &successor_id).await, "complete");
        assert!(claim_dependency_unblock(&db, "job", "anchor")
            .await
            .unwrap()
            .is_none());
    }

    async fn seed_anchor_packets(db: &LocalDb) {
        db.execute_script(
            "INSERT INTO issues(id,project_id,number,title,status,progress,attention,created_at,updated_at)
               VALUES('i','proj',7,'I','active','active','none',1,1);
             INSERT INTO executions(id,recipe_id,issue_id,project_id,status,started_at,seq,snapshot)
               VALUES('e','r','i','proj','running',1,1,'{}');
             UPDATE jobs SET execution_id = 'e' WHERE id = 'job';",
        )
        .await
        .unwrap();
        let spec = |background: bool| {
            serde_json::json!({
                "origin": "task_tool",
                "title": "Explore",
                "agentConfigId": "Explore",
                "ownership": { "cwd": "/tmp" },
                "outputContract": { "schemaType": "return" },
                "background": background,
            })
            .to_string()
        };
        for (seq, id, turn, status, background) in [
            (1, "p-run", "anchor", "running", false),
            (2, "p-done", "anchor", "completed", false),
            (3, "p-background", "anchor", "running", true),
            (4, "p-earlier", "earlier", "running", false),
        ] {
            db.execute(
                "INSERT INTO delegated_packets (execution_id, id, seq, parent_job_id, parent_turn_id, status, spec, created_at)
                 VALUES ('e', ?1, ?2, 'job', ?3, ?4, ?5, 1)",
                cairn_db::turso::params![id, seq, turn, status, spec(background)],
            )
            .await
            .unwrap();
        }
    }

    async fn owed_packets(db: &LocalDb) -> Vec<String> {
        db.query_all(
            "SELECT id FROM delegated_packets
              WHERE json_extract(spec, '$.owedByNotice') = 1 ORDER BY id",
            (),
            |row| row.text(0),
        )
        .await
        .unwrap()
    }

    #[tokio::test]
    async fn a_task_wait_release_and_the_unblock_claim_win_once_between_them() {
        let db = migrated_db_with_dependency_anchor().await;
        seed_anchor_packets(&db).await;

        let mut released: Vec<String> = release_task_wait_db(&db, "job", "anchor")
            .await
            .unwrap()
            .expect("the parked anchor is released")
            .into_iter()
            .map(|packet| packet.id)
            .collect();
        released.sort();
        assert_eq!(released, vec!["p-done", "p-run"]);
        assert_eq!(owed_packets(&db).await, vec!["p-done", "p-run"]);
        assert_eq!(turn_state(&db, "anchor").await, "complete");
        assert_eq!(
            db.query_opt_text("SELECT end_reason FROM turns WHERE id = 'anchor'", ())
                .await
                .unwrap()
                .as_deref(),
            Some("set_aside_for_message")
        );
        assert!(
            claim_dependency_unblock(&db, "job", "anchor")
                .await
                .unwrap()
                .is_none(),
            "a child settling after the release resumes nothing"
        );
        assert!(matches!(
            owed_batch_wake(&db, "anchor", false).await.unwrap(),
            Some(Wake::Wake)
        ));
        assert!(release_task_wait_db(&db, "job", "anchor")
            .await
            .unwrap()
            .is_none());

        let db = migrated_db_with_dependency_anchor().await;
        seed_anchor_packets(&db).await;
        assert!(claim_dependency_unblock(&db, "job", "anchor")
            .await
            .unwrap()
            .is_some());
        assert!(
            release_task_wait_db(&db, "job", "anchor")
                .await
                .unwrap()
                .is_none(),
            "a message after the child won rides along on its resume"
        );
        assert!(owed_packets(&db).await.is_empty());
    }

    #[test]
    fn the_set_aside_text_says_the_tasks_run_on_and_not_to_spawn_them_again() {
        let text = set_aside_tasks_text(
            &["cairn://p/prj/1/1/builder/task/probe".into()],
            Some("the operator"),
        );
        for expected in [
            "`cairn://p/prj/1/1/builder/task/probe`",
            "a message from the operator",
            "The task is still running",
            "as a notice",
            "Spawning it again would start the same work a second time",
        ] {
            assert!(text.contains(expected), "{expected}: {text}");
        }
    }

    #[tokio::test]
    async fn operator_stop_prevents_dependency_unblock_claim() {
        let db = migrated_db_with_dependency_anchor().await;
        db.write(|conn| {
            Box::pin(async move {
                conn.execute(
                    "UPDATE turns SET state = 'cancelled', end_reason = 'user_stop' WHERE id = 'anchor'",
                    (),
                )
                .await?;
                Ok(())
            })
        })
        .await
        .unwrap();
        assert!(claim_dependency_unblock(&db, "job", "anchor")
            .await
            .unwrap()
            .is_none());
        assert!(db
            .query_opt_text(
                "SELECT id FROM turns WHERE predecessor_id = ?1",
                ("anchor".to_string(),),
            )
            .await
            .unwrap()
            .is_none());
    }
}

mod background_completion_tests {
    pub use super::background_completion_testing::*;
    use super::{
        prepare_parent_for_delegated_wait, prepare_parent_for_delegated_wait_db,
        resume_suspended_parent_after_task_completion,
    };
    use cairn_core::internal::agent_process::process::{GoalPauseOwner, RunHandle};

    use cairn_core::internal::orchestrator::attention_push::{
        list_pending, stamp_delivered, Push, Wake,
    };
    use cairn_core::internal::orchestrator::Orchestrator;

    use cairn_core_base::storage::LocalDb;
    use std::sync::{Arc, Mutex};
    const TASKS_KEY: &str = "tasks:T1";
    async fn set_job_status(db: &LocalDb, job_id: &str, status: &str) {
        let job_id = job_id.to_string();
        let status = status.to_string();
        db.write(move |conn| {
            let job_id = job_id.clone();
            let status = status.clone();
            Box::pin(async move {
                conn.execute(
                    "UPDATE jobs SET status = ?1 WHERE id = ?2",
                    (status.as_str(), job_id.as_str()),
                )
                .await?;
                Ok(())
            })
        })
        .await
        .unwrap();
    }
    async fn parent_pushes(orch: &Orchestrator) -> Vec<Push> {
        list_pending(&orch.db.local, "j-parent").await.unwrap()
    }
    async fn state_of_turn(db: &LocalDb, turn_id: &str) -> String {
        db.query_opt_text(
            "SELECT state FROM turns WHERE id = ?1",
            (turn_id.to_string(),),
        )
        .await
        .unwrap()
        .expect("turn exists")
    }
    #[tokio::test(flavor = "multi_thread")]
    async fn blocking_task_wait_parks_then_unblocks_through_real_completion_launcher() {
        exercise_blocking_task_completion(None, false).await;
    }
    #[tokio::test(flavor = "multi_thread")]
    async fn resumed_task_report_shaped_artifact_stays_opaque_and_preserves_write_metadata() {
        exercise_blocking_task_completion(Some(
            r#"{"applied":[],"blocking":{"text":"Delegated task 'inner' suspended; the parent run will resume from the real child result(s)."}}"#,
        ), false).await;
    }
    #[tokio::test(flavor = "multi_thread")]
    async fn a_failed_goal_event_write_keeps_the_delivered_turn() {
        exercise_blocking_task_completion(None, true).await;
    }
    async fn exercise_blocking_task_completion(
        child_artifact: Option<&str>,
        fail_goal_event: bool,
    ) {
        let db = cairn_core_base::storage::migrated_test_db("delegated-wait-launcher.db").await;
        let mut children = vec![("pkt-1", "j-c1", false, "running")];
        if child_artifact.is_none() {
            children.push(("pkt-2", "j-c2", false, "running"));
        }
        seed(&db, &children).await;
        db.execute_script(
            "INSERT INTO sessions(id,job_id,backend,backend_id,status,sequence,created_at,updated_at)
               VALUES('session-parent','j-parent','codex','native-thread','open',1,1,1);
             INSERT INTO runs(id,job_id,issue_id,project_id,session_id,status,start_mode,created_at,updated_at)
               VALUES('run-parent','j-parent','i','p','session-parent','live','resume',1,1);
             INSERT INTO turns(id,session_id,run_id,job_id,sequence,state,start_reason,created_at,started_at,updated_at)
               VALUES('T1','session-parent','run-parent','j-parent',1,'running','initial',1,1,1);
             UPDATE jobs
                SET current_session_id='session-parent', current_turn_id='T1',
                    agent_config_id='Builder', model='gpt-5.6-sol'
              WHERE id='j-parent';",
        )
        .await
        .unwrap();
        if let Some(child_artifact) = child_artifact {
            db.execute(
                "UPDATE executions SET snapshot=json_set(snapshot, '$.delegatedPackets[0].parentToolUseId', 'tool-write') WHERE id='e'",
                (),
            ).await.unwrap();
            db.execute(
                "INSERT INTO artifacts(id,job_id,artifact_type,data,version,created_at,updated_at) VALUES('child-result','j-c1','return',?1,1,1,1)",
                (serde_json::json!({"content": child_artifact}).to_string(),),
            ).await.unwrap();
            let report = serde_json::json!({
                "applied": [{"index": 0, "summary": "saved"}],
                "failures": [{"index": 1, "error": "refused"}],
                "partial_success": true, "commit": {"sha": "abc"},
                "blocking": {"text": "Delegated task 'Explore' suspended; the parent run will resume from the real child result(s)."}
            });
            db.execute(
                "INSERT INTO write_replay_ledger(run_id,tool_use_id,report,created_at) VALUES('run-parent','tool-write',?1,1)",
                (report.to_string(),),
            ).await.unwrap();
        }
        let orch = test_orchestrator(db);
        orch.seed_model_catalog_for_test(cairn_models::types::catalog::ProviderModelCatalog {
            backend: "codex".into(),
            models: Vec::new(),
            options: Vec::new(),
            refreshed_at: Some(1),
            error: None,
        });
        let (stdin, requests, provider_turn) =
            cairn_core::internal::backends::codex::scripted_delegated_wait_stdin_for_test(
                "native-thread",
                "provider-parent",
            );
        let mut handle = RunHandle::new(
            Arc::new(Mutex::new(None)),
            Arc::new(Mutex::new(Some(stdin))),
            Some("session-parent".into()),
            Some("j-parent".into()),
        );
        handle.backend = Some("codex".into());
        handle.model = Some("gpt-5.6-sol".into());
        handle.begin_turn(ANCHOR);
        orch.process_state
            .processes
            .lock()
            .unwrap()
            .register("run-parent".into(), handle);
        orch.process_state
            .set_current_turn_id("run-parent", Some(ANCHOR));

        let parent = cairn_core::execution::delegation::runtime::common::ParentRunContext {
            run_id: "run-parent".into(),
            job_id: "j-parent".into(),
            execution_id: Some("e".into()),
            project_id: "p".into(),
            project_key: "prj".into(),
        };
        let waiting_packet = serde_json::from_value(serde_json::json!({
            "id": "pkt-1",
            "parentJobId": "j-parent",
            "parentTurnId": ANCHOR,
            "origin": "task_tool",
            "title": "Explore",
            "problemStatement": "x",
            "agentConfigId": "Explore",
            "ownership": { "cwd": "/tmp" },
            "outputContract": { "schemaType": "return" },
            "status": "running",
            "resultArtifactJobId": "j-c1",
            "createdAt": 0
        }))
        .unwrap();
        prepare_parent_for_delegated_wait(&orch, &parent, &waiting_packet)
            .unwrap_or_else(|error| panic!("{error}; requests={:?}", requests.lock().unwrap()));

        assert_eq!(state_of_turn(&orch.db.local, ANCHOR).await, "yielded");
        assert_eq!(
            orch.db
                .local
                .query_opt_text(
                    "SELECT yield_reason FROM turns WHERE id = ?1",
                    (ANCHOR.to_string(),),
                )
                .await
                .unwrap()
                .as_deref(),
            Some("dependency_wait")
        );
        assert!(
            orch.db
                .local
                .query_opt_text(
                    "SELECT id FROM turns WHERE predecessor_id = ?1",
                    (ANCHOR.to_string(),),
                )
                .await
                .unwrap()
                .is_none(),
            "parking a running child must not publish an unblock successor"
        );

        cairn_core::internal::orchestrator::lifecycle::suspend_run_for_durable_wait(
            &orch,
            "run-parent",
            "delegated_wait_suspended",
            GoalPauseOwner::DependencyWait {
                parked_turn_id: ANCHOR.to_string(),
            },
        )
        .unwrap();
        *provider_turn.lock().unwrap() = None;
        resume_suspended_parent_after_task_completion(&orch, "j-c1")
            .expect("a running child is an idempotent resume no-op");
        assert!(requests
            .lock()
            .unwrap()
            .iter()
            .all(|request| request["method"] != "turn/start"));
        assert!(orch
            .db
            .local
            .query_opt_text(
                "SELECT id FROM turns WHERE predecessor_id = ?1",
                (ANCHOR.to_string(),),
            )
            .await
            .unwrap()
            .is_none());
        assert_eq!(state_of_turn(&orch.db.local, ANCHOR).await, "yielded");
        assert_eq!(
            orch.db
                .local
                .query_opt_text(
                    "SELECT end_reason FROM turns WHERE id = ?1",
                    (ANCHOR.to_string(),),
                )
                .await
                .unwrap(),
            None,
            "dependency suspension must not masquerade as user_stop"
        );

        if fail_goal_event {
            orch.db
                .local
                .execute_script(
                    "CREATE TRIGGER fail_goal_event BEFORE INSERT ON events
                       WHEN NEW.event_type = 'system:codex_goal_reactivated'
                     BEGIN SELECT RAISE(ABORT, 'scripted transcript failure'); END;",
                )
                .await
                .unwrap();
        }
        set_job_status(&orch.db.local, "j-c1", "complete").await;
        if child_artifact.is_none() {
            for _ in 0..2 {
                resume_suspended_parent_after_task_completion(&orch, "j-c1").unwrap();
            }
            assert!(
                orch.db
                    .local
                    .query_opt_text(
                        "SELECT id FROM turns WHERE predecessor_id = ?1",
                        (ANCHOR.to_string(),),
                    )
                    .await
                    .unwrap()
                    .is_none(),
                "a nonfinal child cannot publish an unblock"
            );
            assert!(requests
                .lock()
                .unwrap()
                .iter()
                .all(|r| r["method"] != "turn/start"));
            set_job_status(&orch.db.local, "j-c2", "cancelled").await;
            for _ in 0..2 {
                resume_suspended_parent_after_task_completion(&orch, "j-c2").unwrap();
            }
        }
        resume_suspended_parent_after_task_completion(&orch, "j-c1")
            .expect("the terminal child should launch its waiting parent");
        resume_suspended_parent_after_task_completion(&orch, "j-c1")
            .expect("duplicate completion notification is a no-op");

        if let Some(child_artifact) = child_artifact {
            let data = orch.db.local.query_opt_text(
                "SELECT data FROM events WHERE run_id='run-parent' AND event_type='tool_result' AND json_extract(data,'$.toolUseId')='tool-write'",
                (),
            ).await.unwrap().expect("actual completion producer stores a tool result");
            let event: serde_json::Value = serde_json::from_str(&data).unwrap();
            let report: serde_json::Value = serde_json::from_str(
                event["toolResult"]
                    .as_str()
                    .expect("synthetic tool result text"),
            )
            .unwrap();
            assert_eq!(report["blocking"]["text"], child_artifact);
            assert_eq!(report["applied"][0]["summary"], "saved");
            assert_eq!(report["failures"][0]["error"], "refused");
            assert_eq!(report["commit"]["sha"], "abc");
            assert_eq!(report["partial_success"], true);
        }

        let successor_id = orch.db.local.query_opt_text(
            "SELECT id FROM turns WHERE predecessor_id = ?1 AND start_reason = 'dependency_unblock'",
            (ANCHOR.to_string(),),
        ).await.unwrap().expect("final child completion creates the claimed marker");
        let successor_count = orch.db.local.query_opt_i64(
            "SELECT COUNT(*) FROM turns WHERE predecessor_id = ?1 AND start_reason = 'dependency_unblock'",
            (ANCHOR.to_string(),),
        ).await.unwrap();
        assert_eq!(
            successor_count,
            Some(1),
            "duplicate completion must not mint twice"
        );

        {
            let sent = requests.lock().unwrap();
            assert_eq!(sent.len(), 8, "{sent:?}");
            assert_eq!(sent[0]["method"], "thread/goal/get");
            assert_eq!(sent[1]["method"], "thread/goal/set");
            assert_eq!(sent[1]["params"]["status"], "paused");
            assert_eq!(sent[2]["method"], "thread/goal/get");
            assert_eq!(sent[3]["method"], "thread/goal/set");
            assert_eq!(sent[3]["params"]["status"], "paused");
            assert_eq!(sent[4]["method"], "turn/interrupt");
            assert_eq!(sent[5]["method"], "thread/goal/get");
            assert_eq!(sent[5]["params"]["threadId"], "native-thread");
            assert_eq!(sent[6]["method"], "turn/start");
            assert_eq!(sent[6]["params"]["threadId"], "native-thread");
            assert_eq!(sent[7]["method"], "thread/goal/set");
            assert_eq!(sent[7]["params"]["status"], "active");
            let prompt = sent[6]["params"]["input"][0]["text"].as_str().unwrap();
            if child_artifact.is_none() {
                assert!(prompt.contains("## Task 1: Explore"), "{prompt}");
                assert!(prompt.contains("## Task 2: Explore"), "{prompt}");
            } else {
                assert!(
                    prompt.contains("Delegated task 'Explore' result:"),
                    "{prompt}"
                );
            }
            assert_eq!(
                sent.iter()
                    .filter(|request| request["method"] == "turn/start")
                    .count(),
                1,
                "duplicate completion must not start a second provider turn"
            );
        }
        assert_eq!(
            provider_turn.lock().unwrap().as_deref(),
            Some("provider-unblocked")
        );
        assert_eq!(
            state_of_turn(&orch.db.local, &successor_id).await,
            "complete"
        );
        assert_eq!(
            orch.db
                .local
                .query_opt_i64(
                    "SELECT COUNT(*) FROM turns WHERE job_id = 'j-parent' AND end_reason = 'launch_refused'",
                    (),
                )
                .await
                .unwrap(),
            Some(0),
            "the turn Codex accepted stays adopted"
        );
        assert_eq!(
            orch.db
                .local
                .query_opt_i64(
                    "SELECT COUNT(*) FROM events WHERE run_id = 'run-parent' AND event_type = 'system:codex_goal_reactivated'",
                    (),
                )
                .await
                .unwrap(),
            Some(if fail_goal_event { 0 } else { 1 })
        );
        assert_eq!(
            orch.db
                .local
                .query_opt_text(
                    "SELECT backend_id FROM sessions WHERE id = ?1",
                    ("session-parent".to_string(),),
                )
                .await
                .unwrap()
                .as_deref(),
            Some("native-thread")
        );
    }
    #[tokio::test(flavor = "multi_thread")]
    async fn a_set_aside_release_owns_the_sole_successor_while_a_child_settles() {
        use cairn_core::internal::orchestrator::attention_push::{push, Boundary};
        let db = cairn_core_base::storage::migrated_test_db("set-aside-release-launch.db").await;
        seed(&db, &[("pkt-1", "j-c1", false, "running")]).await;
        db.execute_script(
            "INSERT INTO sessions(id,job_id,backend,backend_id,status,sequence,created_at,updated_at)
               VALUES('session-parent','j-parent','codex','native-thread','open',1,1,1);
             INSERT INTO runs(id,job_id,issue_id,project_id,session_id,status,start_mode,created_at,updated_at)
               VALUES('run-parent','j-parent','i','p','session-parent','live','resume',1,1);
             INSERT INTO turns(id,session_id,run_id,job_id,sequence,state,start_reason,created_at,started_at,updated_at)
               VALUES('T1','session-parent','run-parent','j-parent',1,'running','initial',1,1,1);
             UPDATE jobs
                SET current_session_id='session-parent', current_turn_id='T1',
                    agent_config_id='Builder', model='gpt-5.6-sol'
              WHERE id='j-parent';
             UPDATE executions SET snapshot=json_set(snapshot, '$.delegatedPackets[0].parentToolUseId', 'tool-write') WHERE id='e';
             INSERT INTO messages (id, channel_type, sender_name, content, created_at, urgency)
               VALUES ('msg-1', 'direct', 'cairn://p/prj/7/1/coordinator', 'the plan changed', 1, 'steer');",
        )
        .await
        .unwrap();
        push(
            &db,
            "j-parent",
            "cairn://p/prj/7/1/builder",
            Wake::Wake,
            Boundary::Event,
            "direct:msg-1",
        )
        .await
        .unwrap();
        let orch = test_orchestrator(db);
        let (stdin, requests, provider_turn) =
            cairn_core::internal::backends::codex::scripted_delegated_wait_stdin_for_test(
                "native-thread",
                "provider-parent",
            );
        let mut handle = RunHandle::new(
            Arc::new(Mutex::new(None)),
            Arc::new(Mutex::new(Some(stdin))),
            Some("session-parent".into()),
            Some("j-parent".into()),
        );
        handle.backend = Some("codex".into());
        handle.model = Some("gpt-5.6-sol".into());
        handle.begin_turn(ANCHOR);
        orch.process_state
            .processes
            .lock()
            .unwrap()
            .register("run-parent".into(), handle);
        orch.process_state
            .set_current_turn_id("run-parent", Some(ANCHOR));
        let parent = cairn_core::execution::delegation::runtime::common::ParentRunContext {
            run_id: "run-parent".into(),
            job_id: "j-parent".into(),
            execution_id: Some("e".into()),
            project_id: "p".into(),
            project_key: "prj".into(),
        };
        let waiting_packet = serde_json::from_value(serde_json::json!({
            "id": "pkt-1",
            "parentJobId": "j-parent",
            "parentTurnId": ANCHOR,
            "origin": "task_tool",
            "title": "Explore",
            "problemStatement": "x",
            "agentConfigId": "Explore",
            "ownership": { "cwd": "/tmp" },
            "outputContract": { "schemaType": "return" },
            "status": "running",
            "resultArtifactJobId": "j-c1",
            "createdAt": 0
        }))
        .unwrap();
        prepare_parent_for_delegated_wait(&orch, &parent, &waiting_packet).unwrap();
        cairn_core::internal::orchestrator::lifecycle::suspend_run_for_durable_wait(
            &orch,
            "run-parent",
            "delegated_wait_suspended",
            GoalPauseOwner::DependencyWait {
                parked_turn_id: ANCHOR.to_string(),
            },
        )
        .unwrap();
        *provider_turn.lock().unwrap() = None;
        set_job_status(&orch.db.local, "j-c1", "complete").await;
        let turn_starts = || {
            requests
                .lock()
                .unwrap()
                .iter()
                .filter(|request| request["method"] == "turn/start")
                .count()
        };

        let (held, resume) = orch
            .parent_resumes_in_flight
            .pause_next_before_set_aside_launch();
        let release = tokio::task::spawn_blocking({
            let orch = orch.clone();
            move || {
                let db = orch.db.local.clone();
                super::release_task_wait_for_message(
                    &orch,
                    &db,
                    "j-parent",
                    ANCHOR,
                    &cairn_core::messages::delivery::MessageRef {
                        from: "cairn://p/prj/7/1/coordinator".into(),
                        message_id: "msg-1".into(),
                    },
                )
            }
        });
        held.await.expect("the release wrote and holds the launch");
        let completion = tokio::task::spawn_blocking({
            let orch = orch.clone();
            move || resume_suspended_parent_after_task_completion(&orch, "j-c1")
        });
        tokio::time::sleep(std::time::Duration::from_millis(500)).await;
        assert_eq!(
            turn_starts(),
            0,
            "the settling child launched nothing while the release held the launch"
        );
        resume.send(()).unwrap();
        let addresses = release.await.unwrap().unwrap();
        assert!(addresses.is_some(), "the release won the parked anchor");
        completion.await.unwrap().unwrap();

        let sent = requests.lock().unwrap().clone();
        let starts: Vec<usize> = sent
            .iter()
            .enumerate()
            .filter(|(_, request)| request["method"] == "turn/start")
            .map(|(index, _)| index)
            .collect();
        assert_eq!(starts.len(), 1, "exactly one successor: {sent:?}");
        let prompt = sent[starts[0]]["params"]["input"][0]["text"]
            .as_str()
            .unwrap();
        assert!(
            prompt.contains("was set aside so a message from cairn://p/prj/7/1/coordinator"),
            "{prompt}"
        );
        let lifts_pause = |request: &serde_json::Value| {
            request["method"] == "thread/goal/set" && request["params"]["status"] == "active"
        };
        assert!(
            !sent[..starts[0]].iter().any(lifts_pause)
                && sent.get(starts[0] + 1).is_some_and(lifts_pause),
            "the dependency wait's goal pause is lifted only after the successor's turn/start: {sent:?}"
        );
        let answer = orch
            .db
            .local
            .query_opt_text(
                "SELECT data FROM events WHERE run_id='run-parent' AND event_type='tool_result' AND json_extract(data,'$.toolUseId')='tool-write'",
                (),
            )
            .await
            .unwrap()
            .expect("the spawning call is answered");
        assert!(answer.contains("was set aside"), "{answer}");
        assert!(
            orch.db
                .local
                .query_opt_text(
                    "SELECT id FROM turns WHERE predecessor_id = ?1 AND start_reason = 'dependency_unblock'",
                    (ANCHOR.to_string(),),
                )
                .await
                .unwrap()
                .is_none(),
            "the child did not resume the parent around the release"
        );
        assert!(
            orch.db
                .local
                .query_opt_text(
                    "SELECT delivered_event_id FROM attention_pushes WHERE key = 'direct:msg-1'",
                    (),
                )
                .await
                .unwrap()
                .is_some(),
            "the steered message is delivered by the successor"
        );
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn operator_stop_with_running_child_never_publishes_dependency_unblock() {
        let db =
            cairn_core_base::storage::migrated_test_db("delegated-wait-operator-stop.db").await;
        seed(&db, &[("pkt-1", "j-c1", false, "running")]).await;
        db.execute_script(
            "INSERT INTO sessions(id,job_id,backend,backend_id,status,sequence,created_at,updated_at)
               VALUES('session-parent','j-parent','codex','native-thread','open',1,1,1);
             INSERT INTO runs(id,job_id,issue_id,project_id,session_id,status,start_mode,created_at,updated_at)
               VALUES('run-parent','j-parent','i','p','session-parent','live','resume',1,1);
             INSERT INTO turns(id,session_id,run_id,job_id,sequence,state,start_reason,created_at,started_at,updated_at)
               VALUES('T1','session-parent','run-parent','j-parent',1,'running','initial',1,1,1);
             UPDATE jobs SET current_session_id='session-parent', current_turn_id='T1'
              WHERE id='j-parent';",
        )
        .await
        .unwrap();
        let orch = test_orchestrator(db);
        prepare_parent_for_delegated_wait_db(
            orch.db.local.clone(),
            ANCHOR.to_string(),
            "j-parent".to_string(),
        )
        .await
        .unwrap();
        super::mark_owed_by_notice(&orch, vec![("j-c1".into(), "pkt-1".into())]);

        cairn_core::internal::orchestrator::lifecycle::stop_active_turn_for_run(
            &orch,
            "run-parent",
            cairn_core::internal::orchestrator::lifecycle::ExternalStop::Operator,
        );
        assert_eq!(state_of_turn(&orch.db.local, ANCHOR).await, "cancelled");
        assert_eq!(
            orch.db
                .local
                .query_opt_text(
                    "SELECT end_reason FROM turns WHERE id = ?1",
                    (ANCHOR.to_string(),),
                )
                .await
                .unwrap()
                .as_deref(),
            Some("user_stop")
        );

        set_job_status(&orch.db.local, "j-c1", "complete").await;
        resume_suspended_parent_after_task_completion(&orch, "j-c1").unwrap();
        assert!(
            orch.db
                .local
                .query_opt_text(
                    "SELECT id FROM turns WHERE predecessor_id = ?1",
                    (ANCHOR.to_string(),),
                )
                .await
                .unwrap()
                .is_none(),
            "operator stop must remain intentional after child completion"
        );
        let pushes = parent_pushes(&orch).await;
        assert_eq!(pushes.len(), 1);
        assert_eq!(pushes[0].key, "tasks:T1:wait");
        assert_eq!(pushes[0].wake, Wake::Passive);
    }
    #[tokio::test]
    async fn single_background_task_wakes_spawner() {
        let db = cairn_core_base::storage::migrated_test_db("bg-single.db").await;
        seed(&db, &[("pkt-1", "j-c1", true, "complete")]).await;
        let orch = test_orchestrator(db);

        resume_suspended_parent_after_task_completion(&orch, "j-c1").unwrap();

        let pushes = parent_pushes(&orch).await;
        assert_eq!(pushes.len(), 1);
        assert_eq!(pushes[0].key, TASKS_KEY);
        assert_eq!(pushes[0].wake, Wake::Wake);
        assert!(
            pushes[0].content_ref.contains("/task/"),
            "content_ref = {}",
            pushes[0].content_ref
        );
    }
    #[tokio::test]
    async fn batch_is_passive_until_last_sibling_settles() {
        let db = cairn_core_base::storage::migrated_test_db("bg-batch.db").await;
        seed(
            &db,
            &[
                ("pkt-1", "j-c1", true, "running"),
                ("pkt-2", "j-c2", true, "running"),
                ("pkt-3", "j-c3", true, "running"),
            ],
        )
        .await;
        let orch = test_orchestrator(db);

        set_job_status(&orch.db.local, "j-c1", "complete").await;
        resume_suspended_parent_after_task_completion(&orch, "j-c1").unwrap();
        let pushes = parent_pushes(&orch).await;
        assert_eq!(pushes.len(), 1);
        assert_eq!(pushes[0].key, TASKS_KEY);
        assert_eq!(pushes[0].wake, Wake::Passive);
        assert!(
            pushes[0].content_ref.ends_with("/tasks"),
            "content_ref = {}",
            pushes[0].content_ref
        );

        set_job_status(&orch.db.local, "j-c2", "complete").await;
        resume_suspended_parent_after_task_completion(&orch, "j-c2").unwrap();
        let pushes = parent_pushes(&orch).await;
        assert_eq!(pushes.len(), 1);
        assert_eq!(pushes[0].wake, Wake::Passive);

        set_job_status(&orch.db.local, "j-c3", "complete").await;
        resume_suspended_parent_after_task_completion(&orch, "j-c3").unwrap();
        let pushes = parent_pushes(&orch).await;
        assert_eq!(pushes.len(), 1);
        assert_eq!(pushes[0].key, TASKS_KEY);
        assert_eq!(pushes[0].wake, Wake::Wake);
    }
    #[tokio::test]
    async fn redelivery_after_settled_does_not_double_wake() {
        let db = cairn_core_base::storage::migrated_test_db("bg-dedup.db").await;
        seed(&db, &[("pkt-1", "j-c1", true, "complete")]).await;
        let orch = test_orchestrator(db);

        resume_suspended_parent_after_task_completion(&orch, "j-c1").unwrap();
        let pushes = parent_pushes(&orch).await;
        assert_eq!(pushes.len(), 1);
        stamp_delivered(&orch.db.local, &[pushes[0].id.clone()], "ev-1")
            .await
            .unwrap();

        resume_suspended_parent_after_task_completion(&orch, "j-c1").unwrap();
        assert!(parent_pushes(&orch).await.is_empty());
    }
    #[tokio::test]
    async fn failed_child_still_fires_completion_wake() {
        let db = cairn_core_base::storage::migrated_test_db("bg-failed.db").await;
        seed(&db, &[("pkt-1", "j-c1", true, "failed")]).await;
        let orch = test_orchestrator(db);

        resume_suspended_parent_after_task_completion(&orch, "j-c1").unwrap();
        let pushes = parent_pushes(&orch).await;
        assert_eq!(pushes.len(), 1);
        assert_eq!(pushes[0].wake, Wake::Wake);
    }
    async fn parked_reported_at(db: &LocalDb) -> Option<String> {
        db.query_opt_text(
            "SELECT CAST(reported_at AS TEXT) FROM task_parks WHERE id = 'park-1'",
            (),
        )
        .await
        .unwrap()
    }

    #[tokio::test]
    async fn a_park_is_told_once_when_the_durable_resume_and_a_notice_race() {
        let db = cairn_core_base::storage::migrated_test_db("park-race.db").await;
        seed(&db, &[("pkt-1", "j-c1", false, "running")]).await;
        db.execute_script(
            "INSERT INTO sessions(id,job_id,backend,backend_id,status,sequence,created_at,updated_at)
               VALUES('session-parent','j-parent','codex','t-parent','open',1,1,1),
                     ('session-c1','j-c1','codex','t-c1','open',1,1,1);
             INSERT INTO turns(id,session_id,job_id,sequence,state,yield_reason,start_reason,created_at,updated_at)
               VALUES('T1','session-parent','j-parent',1,'yielded','dependency_wait','initial',1,1);
             INSERT INTO turns(id,session_id,job_id,sequence,state,end_reason,start_reason,created_at,updated_at)
               VALUES('turn-c1','session-c1','j-c1',1,'interrupted','user_stop','initial',2,2);
             UPDATE jobs SET current_session_id='session-parent', current_turn_id='T1' WHERE id='j-parent';
             UPDATE jobs SET current_session_id='session-c1', current_turn_id='turn-c1', started_at=2
              WHERE id='j-c1';
             INSERT INTO task_parks(id,job_id,turn_id,parked_at) VALUES('park-1','j-c1','turn-c1',5);",
        )
        .await
        .unwrap();
        cairn_workflow::delegated_packets::update_db(
            &db,
            "e",
            "pkt-1",
            &cairn_workflow::delegated_packets::PacketChange {
                owed_by_notice: true,
                ..Default::default()
            },
        )
        .await
        .unwrap();
        let orch = test_orchestrator(db);
        let db = orch.db.local.clone();

        assert!(super::claim_dependency_unblock(&db, "j-parent", "T1")
            .await
            .unwrap()
            .is_some());
        resume_suspended_parent_after_task_completion(&orch, "j-c1").unwrap();
        assert!(
            parent_pushes(&orch).await.is_empty(),
            "the notice stood back"
        );
        assert_eq!(
            parked_reported_at(&db).await,
            None,
            "and left the park untold"
        );

        let packet = super::refresh_packet_state(&db, "e", "pkt-1")
            .await
            .unwrap()
            .unwrap();
        super::claim_parks_answered_by_resume(&db, "e", &[packet]).await;
        assert!(parked_reported_at(&db).await.is_some());
        resume_suspended_parent_after_task_completion(&orch, "j-c1").unwrap();
        assert!(
            parent_pushes(&orch).await.is_empty(),
            "the park was already told"
        );
    }

    #[tokio::test]
    async fn cancelled_child_still_fires_completion_wake() {
        let db = cairn_core_base::storage::migrated_test_db("bg-cancelled.db").await;
        seed(&db, &[("pkt-1", "j-c1", true, "cancelled")]).await;
        let orch = test_orchestrator(db);

        resume_suspended_parent_after_task_completion(&orch, "j-c1").unwrap();
        let pushes = parent_pushes(&orch).await;
        assert_eq!(pushes.len(), 1);
        assert_eq!(pushes[0].wake, Wake::Wake);
    }
    #[tokio::test]
    async fn a_workflow_spawner_gets_no_completion_push() {
        let db = cairn_core_base::storage::migrated_test_db("bg-workflow.db").await;
        seed(&db, &[("pkt-1", "j-c1", true, "complete")]).await;
        db.execute_script(
            "UPDATE jobs SET agent_config_id='workflow' WHERE id='j-parent';
             INSERT INTO runs(id,job_id,issue_id,project_id,status,start_mode,created_at,updated_at)
               VALUES('run-workflow','j-parent','i','p','live','resume',1,1);",
        )
        .await
        .unwrap();
        let orch = test_orchestrator(db);

        resume_suspended_parent_after_task_completion(&orch, "j-c1").unwrap();

        assert!(parent_pushes(&orch).await.is_empty());
        let packet =
            cairn_workflow::delegated_packets::find_by_result_job_db(&orch.db.local, "e", "j-c1")
                .await
                .unwrap()
                .expect("the packet is still there");
        assert_eq!(packet.status, super::DelegatedStatus::Completed);
        assert_eq!(
            orch.db
                .local
                .query_opt_i64("SELECT COUNT(*) FROM runs WHERE job_id = 'j-parent'", ())
                .await
                .unwrap(),
            Some(1),
            "nothing resumed the workflow job"
        );
    }
    #[tokio::test(flavor = "multi_thread")]
    async fn a_child_that_loses_its_claim_to_a_release_still_delivers_one_notice() {
        let db = cairn_core_base::storage::migrated_test_db("release-stale-snapshot.db").await;
        seed(&db, &[("pkt-1", "j-c1", false, "complete")]).await;
        db.execute_script(
            "INSERT INTO turns(id, session_id, job_id, sequence, state, yield_reason, start_reason, created_at, updated_at)
               VALUES ('T1', 's-parent', 'j-parent', 1, 'yielded', 'dependency_wait', 'initial', 1, 1);
             UPDATE jobs SET current_turn_id = 'T1' WHERE id = 'j-parent';",
        )
        .await
        .unwrap();
        let orch = test_orchestrator(db);
        let db = orch.db.local.clone();
        let (held, resume) = orch.parent_resumes_in_flight.pause_next_before_claim();

        let completion = tokio::task::spawn_blocking({
            let orch = orch.clone();
            move || resume_suspended_parent_after_task_completion(&orch, "j-c1")
        });
        held.await.expect("the completion took its snapshot");
        let released = super::release_task_wait_db(&db, "j-parent", "T1")
            .await
            .unwrap()
            .expect("the release wins the parked anchor");
        assert_eq!(released.len(), 1);
        resume.send(()).unwrap();
        completion.await.unwrap().unwrap();

        let pushes = parent_pushes(&orch).await;
        assert_eq!(
            pushes
                .iter()
                .map(|push| push.key.as_str())
                .collect::<Vec<_>>(),
            vec!["tasks:T1:wait"],
            "the batch is delivered once"
        );
        assert!(pushes[0].wake == Wake::Wake, "the notice wakes the parent");
        assert_eq!(
            db.query_opt_text("SELECT id FROM turns WHERE predecessor_id = 'T1'", ())
                .await
                .unwrap(),
            None,
            "nothing resumed the parent for the batch"
        );
    }

    #[tokio::test]
    async fn blocking_batch_creates_no_tasks_push() {
        let db = cairn_core_base::storage::migrated_test_db("bg-blocking.db").await;
        seed(&db, &[("pkt-1", "j-c1", false, "complete")]).await;
        let orch = test_orchestrator(db);

        resume_suspended_parent_after_task_completion(&orch, "j-c1").unwrap();
        assert!(parent_pushes(&orch).await.is_empty());
    }
    #[tokio::test]
    async fn mixed_same_turn_group_isolates_background_from_blocking() {
        let db = cairn_core_base::storage::migrated_test_db("bg-mixed.db").await;
        seed(
            &db,
            &[
                ("pkt-bg", "j-bg", true, "complete"),
                ("pkt-fg", "j-fg", false, "running"),
            ],
        )
        .await;
        let orch = test_orchestrator(db);

        resume_suspended_parent_after_task_completion(&orch, "j-bg").unwrap();

        let pushes = parent_pushes(&orch).await;
        assert_eq!(pushes.len(), 1);
        assert_eq!(pushes[0].key, TASKS_KEY);
        assert_eq!(pushes[0].wake, Wake::Wake);
    }
    fn mixed_origin_snapshot() -> String {
        let packet = |pid: &str, cjob: &str, origin: &str| {
            serde_json::json!({
                "id": pid,
                "parentJobId": "j-parent",
                "parentTurnId": ANCHOR,
                "origin": origin,
                "title": "Explore",
                "problemStatement": "x",
                "agentConfigId": "Explore",
                "ownership": { "cwd": "/tmp" },
                "outputContract": { "schemaType": "return" },
                "status": "materialized",
                "resultArtifactJobId": cjob,
                "background": false,
                "createdAt": 0
            })
        };
        serde_json::json!({
            "recipe": {"id":"r","name":"R","description":null,"trigger":"manual","nodes":[],"edges":[]},
            "agents": {},
            "skills": {},
            "triggerContext": {"issueId":"i","projectId":"p","triggerType":"manual"},
            "delegatedPackets": [
                packet("pkt-call", "j-call", "call_tool"),
                packet("pkt-task", "j-task", "task_tool"),
            ],
            "createdAt": 0
        })
        .to_string()
    }
    #[tokio::test]
    async fn is_call_child_distinguishes_call_from_task() {
        let db = cairn_core_base::storage::migrated_test_db("is-call-child.db").await;
        db.execute_script(
            "INSERT INTO workspaces(id,name,created_at,updated_at) VALUES('w','W',1,1);
             INSERT INTO projects(id,workspace_id,name,key,repo_path,created_at,updated_at)
               VALUES('p','w','P','prj','/tmp/repo',1,1);
             INSERT INTO issues(id,project_id,number,title,status,progress,attention,created_at,updated_at)
               VALUES('i','p',7,'I','active','active','none',1,1);",
        )
        .await
        .unwrap();
        let snap = mixed_origin_snapshot();
        db.write(move |conn| {
            let snap = snap.clone();
            Box::pin(async move {
                conn.execute(
                    "INSERT INTO executions(id,recipe_id,issue_id,project_id,status,started_at,seq,snapshot)
                     VALUES('e','r','i','p','running',1,1,?1)",
                    (snap.as_str(),),
                )
                .await?;
                conn.execute(
                    "INSERT INTO jobs(id,execution_id,project_id,issue_id,status,uri_segment,node_name,created_at,updated_at)
                     VALUES('j-parent','e','p','i','running','builder','builder',1,1)",
                    (),
                )
                .await?;
                conn.execute(
                    "INSERT INTO jobs(id,execution_id,project_id,issue_id,status,uri_segment,node_name,parent_job_id,created_at,updated_at)
                     VALUES('j-call','e','p','i','complete','j-call','Explore','j-parent',1,1)",
                    (),
                )
                .await?;
                conn.execute(
                    "INSERT INTO jobs(id,execution_id,project_id,issue_id,status,uri_segment,node_name,parent_job_id,created_at,updated_at)
                     VALUES('j-task','e','p','i','complete','j-task','Explore','j-parent',1,1)",
                    (),
                )
                .await?;
                Ok(())
            })
        })
        .await
        .unwrap();
        let orch = test_orchestrator(db);

        assert!(super::is_call_child(&orch, "j-call"));
        assert!(!super::is_call_child(&orch, "j-task"));
        assert!(!super::is_call_child(&orch, "j-missing"));
    }
}
