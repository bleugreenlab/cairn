use crate::common;
use crate::common::orchestrator;
use crate::mcp_node_question_answer_fixtures::*;
use cairn_core::internal::callback::types::McpCallbackRequest;
use cairn_core_base::storage::{LocalDb, RowExt};
use cairn_db::turso::params;
use cairn_mcp::handlers::write::handle_write;
use serde_json::json;
use std::sync::Arc;

const THREAD_QUESTIONS: &str = r#"[{"question":"Proceed?","header":"Confirm","options":[{"label":"Yes","description":"Proceed"}],"multiSelect":false}]"#;

// WHY: mirrors cairn-core's pub(crate) test_support::seed_thread_session, which an integration test
// cannot reach; keep the columns in step.
async fn insert_thread_question_fixture(db: &LocalDb) {
    let project_id = common::create_project(db, "tqt").await;
    db.write(|conn| {
        let project_id = project_id.clone();
        Box::pin(async move {
            conn.execute(
                "INSERT INTO threads(id, project_id, name, status, attention, created_at, updated_at)
                 VALUES ('thread-1', ?1, 'design', 'active', 'needs_input', 1, 1)",
                params![project_id.as_str()],
            )
            .await?;
            conn.execute(
                "INSERT INTO executions(id, recipe_id, project_id, status, started_at)
                 VALUES ('host-exec-1', 'host-thread-job-1', ?1, 'running', 1)",
                params![project_id.as_str()],
            )
            .await?;
            conn.execute(
                "INSERT INTO jobs(id, execution_id, thread_id, project_id, node_name, status, current_session_id, uri_segment, created_at, updated_at)
                 VALUES ('thread-job-1', 'host-exec-1', 'thread-1', ?1, 'Thread', 'running', 'thread-session-1', 'thread', 1, 1)",
                params![project_id.as_str()],
            )
            .await?;
            conn.execute(
                "INSERT INTO sessions(id, job_id, status, created_at, updated_at)
                 VALUES ('thread-session-1', 'thread-job-1', 'active', 1, 1)",
                (),
            )
            .await?;
            conn.execute(
                "INSERT INTO runs(id, project_id, job_id, status, session_id, created_at, updated_at, start_mode)
                 VALUES ('run-t1', ?1, 'thread-job-1', 'live', 'thread-session-1', 1, 1, 'resume')",
                params![project_id.as_str()],
            )
            .await?;
            conn.execute(
                "INSERT INTO prompts(id, run_id, job_id, questions, response, created_at, answered_at, uri_segment, tool_use_id)
                 VALUES ('prompt-t1', 'run-t1', 'thread-job-1', ?1, NULL, 1, NULL, 'q-1', 'toolu-thread')",
                params![THREAD_QUESTIONS],
            )
            .await?;
            Ok(())
        })
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn stored_text_search_hits_open_their_resources() {
    use cairn_common::protocol::DispatchOrigin;
    use cairn_mcp::handlers::issue_resources::handle_read_issue_resource;

    let read_resource = |orch, uri: String| async move {
        handle_read_issue_resource(
            orch,
            &McpCallbackRequest {
                answer_bound_ms: None,
                thread_id: None,
                cwd: String::new(),
                run_id: None,
                tool: "read_issue_resource".into(),
                payload: json!({ "uri": uri }),
                tool_use_id: None,
                origin: Some(DispatchOrigin::DesktopOperator),
                callback_id: None,
            },
        )
        .await
    };

    let (temp, db) = common::migrated_db().await;
    let db = Arc::new(db);
    insert_thread_question_fixture(&db).await;
    let orch = orchestrator(&temp, db.clone());
    db.execute_script(
        r#"UPDATE prompts SET response = '[{"index":0,"answer":"Resolventword"}]',
                              answered_at = 2 WHERE id = 'prompt-t1';
           UPDATE threads SET jurisdiction = 'Jurisdictionword' WHERE id = 'thread-1';
           INSERT INTO request_cohorts(id, workspace_id, kind, state, created_at, updated_at)
             VALUES ('search-cohort', 'default', 'rebuild', 'open', 2, 2);
           INSERT INTO requests(id, workspace_id, kind, target_identity, cohort_id, state, created_at, updated_at, number)
             VALUES ('search-request', 'default', 'rebuild', 'fixture', 'search-cohort', 'open', 2, 2, 701);
           INSERT INTO request_cohort_members(cohort_id, request_id) VALUES ('search-cohort', 'search-request');
           INSERT INTO request_requesters(id, request_id, origin_uri, run_id, principal_json, wake_destination,
                                          rationale, requirements_json, normalized_target_json, filing_key, active,
                                          created_at, owner_uri)
             VALUES ('search-requester', 'search-request', 'cairn://p/tqt/t/design', 'run-t1',
                     '{"kind":"agent","node":"cairn://p/tqt/t/design","run_id":"run-t1"}',
                     'cairn://p/tqt/t/design', 'Rationaleword', '{"commits":[]}', 'null',
                     'fixture', 1, 2, 'cairn://p/tqt/t/design');
           INSERT INTO resource_notices(id, project_id, resource_uri, author, text, created_at)
             SELECT 'search-notice', id, 'cairn://p/tqt/t/design', 'operator', 'Noticeword', 2
               FROM projects WHERE key = 'tqt';
           INSERT INTO resource_notices(id, project_id, resource_uri, author, text, created_at)
             SELECT 'search-pattern', id, 'cairn://p/tqt/*/*/*/rebase', 'operator', 'Patternword', 2
               FROM projects WHERE key = 'tqt';
           INSERT INTO resource_notices(id, project_id, resource_uri, author, text, created_at)
             SELECT 'search-machine', id, 'cairn://executors/local', 'operator', 'Machineword', 2
               FROM projects WHERE key = 'tqt';"#,
    )
    .await
    .unwrap();
    orch.db.search_index().apply_pending(&db).await.unwrap();

    for (word, kind, uri, readable_text) in [
        (
            "Resolventword",
            "question",
            "cairn://p/tqt/t/design/questions/q-1",
            "Resolventword",
        ),
        (
            "Jurisdictionword",
            "thread",
            "cairn://p/tqt/t/design",
            "Jurisdictionword",
        ),
        (
            "Rationaleword",
            "request",
            "cairn://requests/701",
            "Rationaleword",
        ),
        (
            "Noticeword",
            "notice",
            "cairn://p/tqt/notices",
            "Noticeword",
        ),
        (
            "Patternword",
            "notice",
            "cairn://p/tqt/notices",
            "Patternword",
        ),
        (
            "Machineword",
            "notice",
            "cairn://executors/local",
            "Machineword",
        ),
    ] {
        let result = read_resource(&orch, format!("cairn://search?q={word}&kind={kind}")).await;
        assert!(result.contains(uri), "{kind} must link to {uri}: {result}");
        let read = read_resource(&orch, uri.to_string()).await;
        assert!(
            read.contains(readable_text),
            "{uri} must render {readable_text}: {read}"
        );
    }

    for (word, titled) in [("Rationaleword", true), ("rebuild", false)] {
        let result = read_resource(
            &orch,
            format!("cairn://search?q={word}&kind=request&in=title"),
        )
        .await;
        assert_eq!(
            result.contains("cairn://requests/701"),
            titled,
            "a request is titled by its rationale, not its kind: {result}"
        );
    }
}

#[tokio::test]
async fn a_thread_answering_its_question_records_the_canonical_thread_actor() {
    let (temp, db) = common::migrated_db().await;
    let db = Arc::new(db);
    insert_thread_question_fixture(&db).await;
    let orch = orchestrator(&temp, db.clone());

    handle_write(
        &orch,
        &McpCallbackRequest {
            run_id: Some("run-t1".to_string()),
            ..change_request(json!({
                "changes": [{
                    "target": "cairn://p/tqt/t/design/questions/q-1",
                    "mode": "patch",
                    "payload": {"answer": "Yes"}
                }]
            }))
        },
    )
    .await;

    let actor = db
        .read(|conn| {
            Box::pin(async move {
                let mut rows = conn
                    .query(
                        "SELECT winner_actor FROM channel_ask_resolution WHERE action_ref = 'prompt-t1'",
                        (),
                    )
                    .await?;
                rows.next().await?.map(|row| row.text(0)).transpose()
            })
        })
        .await
        .unwrap();
    assert_eq!(
        actor.as_deref(),
        Some("cairn://p/tqt/t/design"),
        "the receipt must name the thread's canonical home, not a 0/0 sentinel"
    );
}

#[tokio::test]
async fn answering_a_threads_question_clears_its_attention() {
    let (temp, db) = common::migrated_db().await;
    let db = Arc::new(db);
    insert_thread_question_fixture(&db).await;
    let orch = orchestrator(&temp, db.clone());

    handle_write(
        &orch,
        &McpCallbackRequest {
            run_id: Some("run-t1".to_string()),
            ..change_request(json!({
                "changes": [{
                    "target": "cairn://p/tqt/t/design/questions/q-1",
                    "mode": "patch",
                    "payload": {"answer": "Yes"}
                }]
            }))
        },
    )
    .await;

    let attention = db
        .read(|conn| {
            Box::pin(async move {
                let mut rows = conn
                    .query("SELECT attention FROM threads WHERE id = 'thread-1'", ())
                    .await?;
                rows.next().await?.map(|row| row.text(0)).transpose()
            })
        })
        .await
        .unwrap();
    assert_eq!(attention.as_deref(), Some("none"));
}

async fn prompt_response(db: &LocalDb) -> Option<String> {
    db.read(|conn| {
        Box::pin(async move {
            let mut rows = conn
                .query("SELECT response FROM prompts WHERE id = 'prompt-1'", ())
                .await?;
            rows.next().await?.map(|row| row.opt_text(0)).transpose()
        })
    })
    .await
    .unwrap()
    .flatten()
}

#[tokio::test]
async fn node_question_patch_answers_prompt_once() {
    let (temp, db) = common::migrated_db().await;
    let db = Arc::new(db);
    insert_question_fixture(&db).await;
    let orch = orchestrator(&temp, db.clone());

    let target = "cairn://p/tqa/1/1/builder/questions/q-1";
    handle_write(
        &orch,
        &McpCallbackRequest {
            run_id: Some("run-1".to_string()),
            ..change_request(json!({
                "changes": [{"target": target, "mode": "patch", "payload": {"answer": "Yes"}}]
            }))
        },
    )
    .await;
    let yes = r#"[{"index":0,"answer":"Yes"}]"#;
    assert_eq!(prompt_response(&db).await.as_deref(), Some(yes));

    handle_write(
        &orch,
        &McpCallbackRequest {
            run_id: Some("run-1".to_string()),
            ..change_request(json!({
                "changes": [{"target": target, "mode": "patch", "payload": {"answer": "Yes"}}]
            }))
        },
    )
    .await;
    assert_eq!(prompt_response(&db).await.as_deref(), Some(yes));
}

mod callback_surface {
    use crate::common;
    use crate::common::orchestrator;
    use cairn_core::internal::callback::types::McpCallbackRequest;
    use cairn_mcp::handlers::read::handle_read_file;
    use serde_json::json;
    use std::sync::Arc;

    #[tokio::test]
    async fn file_read_returns_structured_text_without_implicit_2000_line_cap() {
        let (temp, db) = common::migrated_db().await;
        let db = Arc::new(db);
        let orch = orchestrator(&temp, db);
        let content = (1..=2105)
            .map(|line| format!("line {line}"))
            .collect::<Vec<_>>()
            .join("\n");
        std::fs::write(temp.path().join("large.txt"), content).unwrap();
        let mut handle = cairn_core::internal::agent_process::process::RunHandle::new(
            Arc::new(std::sync::Mutex::new(None)),
            Arc::new(std::sync::Mutex::new(None)),
            Some("sess-large".to_string()),
            None,
        );
        handle.facts = Some(cairn_models::interface::session::SessionFacts {
            provider: "claude".to_string(),
            backend_session_id: None,
            account_id: None,
            host: cairn_models::interface::LOCAL_HOST.to_string(),
            model: Some("opus".to_string()),
        });
        orch.process_state
            .processes
            .lock()
            .unwrap()
            .register("run-large".to_string(), handle);

        let output = handle_read_file(
            &orch,
            &McpCallbackRequest {
                answer_bound_ms: None,
                thread_id: None,
                cwd: temp.path().display().to_string(),
                run_id: Some("run-large".to_string()),
                tool: "read".to_string(),
                payload: json!({"path": "file:large.txt"}),
                tool_use_id: None,
                origin: None,
                callback_id: None,
            },
        )
        .await;
        assert!(output.contains("line 2105"), "{output}");
    }

    #[tokio::test]
    async fn file_read_preview_is_bounded_but_reports_true_total() {
        let (temp, db) = common::migrated_db().await;
        let db = Arc::new(db);
        let orch = orchestrator(&temp, db);
        let content = (1..=5000)
            .map(|line| format!("line {line} {}", "x".repeat(100)))
            .collect::<Vec<_>>()
            .join("\n");
        std::fs::write(temp.path().join("huge.log"), content).unwrap();

        let output = handle_read_file(
            &orch,
            &McpCallbackRequest {
                answer_bound_ms: None,
                thread_id: None,
                cwd: temp.path().display().to_string(),
                run_id: None,
                tool: "read".to_string(),
                payload: json!({"path": "file:huge.log"}),
                tool_use_id: None,
                origin: None,
                callback_id: None,
            },
        )
        .await;
        assert!(
            output.len() < 110_000,
            "preview was too large: {}",
            output.len()
        );
        assert!(!output.contains("line 5000"), "{output}");
    }

    #[tokio::test]
    async fn file_read_negative_offset_resolves_to_tail_window() {
        let (temp, db) = common::migrated_db().await;
        let db = Arc::new(db);
        let orch = orchestrator(&temp, db);
        std::fs::write(temp.path().join("tail.txt"), "a\nb\nc\nd\ne").unwrap();

        let output = handle_read_file(
            &orch,
            &McpCallbackRequest {
                answer_bound_ms: None,
                thread_id: None,
                cwd: temp.path().display().to_string(),
                run_id: None,
                tool: "read".to_string(),
                payload: json!({"path": "file:tail.txt", "offset": -2}),
                tool_use_id: None,
                origin: None,
                callback_id: None,
            },
        )
        .await;
        assert!(
            output.trim_end().ends_with("     4\td\n     5\te"),
            "{output}"
        );
    }
}
