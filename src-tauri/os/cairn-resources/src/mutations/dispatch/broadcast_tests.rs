//! `cairn:@/all` as an agent's `write` reaches it: an authenticated thread run
//! sends a passive notice to every other open top-level thread of its project.

use super::*;
use cairn_core::internal::orchestrator::OrchestratorBuilder;
use cairn_core::models::CreateThread;
use cairn_core_base::db::DbState;
use cairn_core_base::services::testing::TestServicesBuilder;
use cairn_core_base::storage::{LocalDb, RowExt, SearchIndex};
use std::sync::Arc;

async fn orch_with_project() -> Orchestrator {
    let local = LocalDb::open_migrated_for_test(tempfile::tempdir().unwrap().keep().join("t.db"))
        .await
        .unwrap();
    local
        .execute_script(
            "INSERT INTO workspaces (id,name,created_at,updated_at) VALUES ('w','W',1,1);
             INSERT INTO projects (id,workspace_id,name,key,repo_path,created_at,updated_at)
             VALUES ('p','w','P','prj','/tmp/p',1,1),('q','w','Q','other','/tmp/q',1,1);",
        )
        .await
        .unwrap();
    let search =
        Arc::new(SearchIndex::open_or_create(tempfile::tempdir().unwrap().keep()).unwrap());
    let db = Arc::new(DbState::new(Arc::new(local), search));
    OrchestratorBuilder::new(
        db,
        Arc::new(TestServicesBuilder::new().build()),
        tempfile::tempdir().unwrap().keep(),
        crate::test_support::test_surface_ports(),
    )
    .build()
}

/// A thread with its session and a live run on it, as an agent holds one.
async fn thread_run(orch: &Orchestrator, name: &str, parent: Option<&str>) -> (String, String) {
    let thread_id = cairn_core::threads::crud::create(
        &orch.db.local,
        CreateThread {
            parent_thread_id: parent.map(str::to_string),
            project_id: "p".into(),
            name: Some(name.into()),
            jurisdiction: None,
            definition: None,
            model: None,
        },
    )
    .await
    .unwrap()
    .id;
    let session = cairn_core::threads::ensure_thread_session(&orch.db.local, &thread_id)
        .await
        .unwrap();
    let run_id = format!("run-{name}");
    orch.db
        .local
        .execute(
            "INSERT INTO runs(id, project_id, job_id, status, created_at, updated_at)
             VALUES (?1, 'p', ?2, 'live', 1, 1)",
            (run_id.clone(), session),
        )
        .await
        .unwrap();
    (thread_id, run_id)
}

async fn send(orch: &Orchestrator, run_id: &str, target: &str) -> Result<String, String> {
    send_as(orch, Some(run_id), None, target).await
}

async fn send_as(
    orch: &Orchestrator,
    run_id: Option<&str>,
    origin: Option<cairn_common::protocol::DispatchOrigin>,
    target: &str,
) -> Result<String, String> {
    let request = McpCallbackRequest {
        answer_bound_ms: None,
        thread_id: None,
        cwd: "/tmp".to_string(),
        run_id: run_id.map(str::to_string),
        tool: "change".to_string(),
        payload: serde_json::json!({}),
        tool_use_id: None,
        origin,
        callback_id: None,
    };
    let item = ChangeItem {
        target: target.into(),
        mode: ChangeMode::Append,
        payload: Some(serde_json::json!({ "content": "Main is red until 18:00." })),
    };
    dispatch_resource_change(orch, &request, 0, &item, false)
        .await
        .map(|change| change.summary)
        .map_err(|failure| failure.error)
}

/// A notice from `alpha` reaches `beta` and `gamma` passively, never its
/// sender or a child thread; the reply counts who it is queued for, and the
/// notice writes no post.
#[tokio::test]
async fn a_notice_reaches_the_other_top_level_threads_passively() {
    let orch = orch_with_project().await;
    let (alpha, alpha_run) = thread_run(&orch, "alpha", None).await;
    let (beta, _) = thread_run(&orch, "beta", None).await;
    let (gamma, _) = thread_run(&orch, "gamma", None).await;
    let (kid, _) = thread_run(&orch, "kid", Some(&alpha)).await;

    let summary = send(&orch, &alpha_run, "cairn://p/prj/all").await.unwrap();
    assert!(
        summary.contains("queued for 2 threads, passive"),
        "{summary}"
    );
    cairn_core::routes::drain_fact_log(&orch).await;

    let receipts = orch
        .db
        .local
        .query_all(
            "SELECT recipient_id, level FROM delivery_receipts
             WHERE recipient_kind = 'thread' ORDER BY recipient_id",
            (),
            |row| Ok((row.text(0)?, row.text(1)?)),
        )
        .await
        .unwrap();
    let mut expected = vec![
        (beta.clone(), "passive".to_string()),
        (gamma.clone(), "passive".to_string()),
    ];
    expected.sort();
    assert_eq!(
        receipts, expected,
        "not {alpha} (the sender) nor {kid} (a child)"
    );
    assert_eq!(
        orch.db
            .local
            .query_opt_i64("SELECT COUNT(*) FROM posts", ())
            .await
            .unwrap(),
        Some(0),
        "a notice is not a post"
    );
    let line = orch
        .db
        .local
        .query_opt_text(
            "SELECT content FROM messages WHERE sender_name = 'cairn://p/prj/alpha' LIMIT 1",
            (),
        )
        .await
        .unwrap()
        .expect("the notice is delivered from its writer");
    assert!(
        line.starts_with("[prj \u{b7} all, from prj/alpha] Main is red until 18:00."),
        "{line}"
    );
}

/// The verified desktop operator sends a notice with no run: it reaches every
/// open top-level thread, names `operator` as its author and records no actor
/// job.
#[cfg(test)]
#[tokio::test]
async fn the_operator_sends_a_notice_to_every_top_level_thread() {
    let orch = orch_with_project().await;
    thread_run(&orch, "alpha", None).await;
    thread_run(&orch, "beta", None).await;
    let summary = send_as(
        &orch,
        None,
        Some(cairn_common::protocol::DispatchOrigin::DesktopOperator),
        "cairn://p/prj/all",
    )
    .await
    .unwrap();
    assert!(
        summary.contains("queued for 2 threads, passive"),
        "{summary}"
    );
    let (author, actor) = orch
        .db
        .local
        .query_opt(
            "SELECT json_extract(fields_json, '$.author'), actor_job_id FROM fact_log
             WHERE source = 'project_notice'",
            (),
            |row| Ok((row.text(0)?, row.opt_text(1)?)),
        )
        .await
        .unwrap()
        .expect("one notice");
    assert_eq!(author, "operator");
    assert_eq!(actor, None);
}

/// A thread sends a project-wide notice to its own project only.
#[tokio::test]
async fn a_notice_to_another_project_is_refused() {
    let orch = orch_with_project().await;
    let (_, run) = thread_run(&orch, "alpha", None).await;
    let error = send(&orch, &run, "cairn://p/other/all").await.unwrap_err();
    assert!(error.contains("your own project only"), "{error}");
    assert_eq!(
        orch.db
            .local
            .query_opt_i64(
                "SELECT COUNT(*) FROM fact_log WHERE source = 'project_notice'",
                ()
            )
            .await
            .unwrap(),
        Some(0)
    );
}
