//! Who may cancel a check request beyond its own node and branch: the thread
//! the filing node's issue is parented to, through the real `write`
//! dispatcher. A thread that is not that parent is still refused, and a
//! request that has already settled answers anyone the same way.

use super::issue_mutation_tests::{
    apply_as_run, change_item, exec_sql, seed_running_node, seed_thread_session_run, seeded_orch,
};
use super::*;
use cairn_core::internal::storage::RowExt;

const PARENT: &str = "cairn://p/cairn/harness";

async fn texts(orch: &Orchestrator, sql: &str, param: &str) -> Vec<Vec<Option<String>>> {
    orch.db
        .local
        .query_all(sql, (param.to_string(),), |row| {
            Ok(vec![row.opt_text(0)?, row.opt_text(1)?])
        })
        .await
        .unwrap()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_childs_parent_thread_cancels_its_request_and_the_filer_is_told_passively() {
    let orch = seeded_orch().await;
    let (number, filer_job, _) = seed_running_node(&orch).await;
    let project_id = orch
        .db
        .local
        .query_opt_text(
            "SELECT project_id FROM jobs WHERE id = ?1",
            (filer_job.clone(),),
        )
        .await
        .unwrap()
        .unwrap();
    let (harness, _, harness_run) = seed_thread_session_run(&orch, &project_id, "harness").await;
    let (_, _, devops_run) = seed_thread_session_run(&orch, &project_id, "devops").await;
    exec_sql(
        &orch,
        format!("UPDATE issues SET parent_thread_id = '{harness}' WHERE number = {number}"),
    )
    .await;
    let request_number = 131481;
    exec_sql(
        &orch,
        format!(
            "INSERT INTO check_requests(id, project_id, number, suite, subject_job_id, consumer,
                 requester_ref, requester_job_id, priority, state, commit_sha, accepted_at_ms,
                 queued_at_ms, state_since_ms, updated_ms)
               VALUES ('cr-stale', '{project_id}', {request_number}, 'rust-tests', '{filer_job}',
                 'requested', 'cairn://p/cairn/{number}/1/builder', '{filer_job}', 'review_check',
                 'queued', '7bd63601fbd1aaaa', 1, 1, 1, 1)"
        ),
    )
    .await;
    // A raw insert is not a writer: give the filer the open count it carries.
    cairn_db::stored_status::jobs::seed_from_sources_for_test(&orch.db.local)
        .await
        .unwrap();
    let uri = format!("cairn://p/cairn/check-requests/{request_number}");
    let cancel = change_item(
        &uri,
        ChangeMode::Patch,
        Some(serde_json::json!({"action": "cancel"})),
    );
    let state = || {
        texts(
            &orch,
            "SELECT state, evidence FROM check_requests WHERE id = ?1",
            "cr-stale",
        )
    };

    let refused = apply_as_run(&orch, &cancel, &devops_run)
        .await
        .unwrap_err()
        .error;
    assert!(
        refused.contains(&format!(
            "Only that node, a node sharing its branch, the thread its issue is parented to ({PARENT}), or the operator may cancel it. Nothing was cancelled."
        )),
        "a sibling thread is refused, naming the parent: {refused}"
    );
    assert_eq!(state().await[0][0].as_deref(), Some("queued"));

    apply_as_run(&orch, &cancel, &harness_run).await.unwrap();
    let settled = state().await;
    assert_eq!(settled[0][0].as_deref(), Some("cancelled"));
    assert!(
        settled[0][1].as_deref().is_some_and(
            |evidence| evidence.contains(&format!("cancelled by {PARENT} before placement"))
        ),
        "the request names the thread that cancelled it: {settled:?}"
    );
    let told = texts(
        &orch,
        "SELECT content, urgency FROM messages WHERE content LIKE ?1",
        "Check request %",
    )
    .await;
    assert_eq!(
        told,
        vec![vec![
            Some(format!(
                "Check request {request_number} (rust-tests on 7bd63601fbd1) was cancelled by {PARENT} before placement; no verdict."
            )),
            Some("passive".to_string()),
        ]],
        "the filer is told once, passively"
    );

    let again = apply_as_run(&orch, &cancel, &devops_run).await.unwrap();
    assert!(
        again.starts_with(&format!(
            "Nothing to cancel: check request {request_number}"
        )),
        "a settled request answers anyone as before: {again}"
    );
}
