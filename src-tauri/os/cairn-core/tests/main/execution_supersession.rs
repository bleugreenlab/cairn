use crate::common;
use crate::execution_supersession_fixtures::*;
use cairn_core::internal::execution::canonical::{self, Fence};
#[tokio::test]
async fn starting_a_successor_freezes_the_whole_prior_execution_in_one_transaction() {
    let (_temp, db, _orch) = fixture().await;

    db.execute_script(
        "UPDATE turns SET sequence = 2, state = 'yielded', yield_reason = 'permission'
           WHERE id = 'turn-b1';
         INSERT INTO turns(id, session_id, job_id, sequence, state, start_reason, yield_reason,
                           created_at, ended_at, updated_at)
           VALUES ('prior-yield', 'session-b1', 'builder-1', 1, 'yielded', 'initial', 'user_input', 1, 2, 2);
         UPDATE turns SET predecessor_id = 'prior-yield' WHERE id = 'turn-b1';",
    )
    .await
    .unwrap();

    let superseded = start_successor(&db).await;

    assert_eq!(
        superseded.len(),
        1,
        "exactly one prior execution was fenced"
    );
    let mut targets = superseded[0].stop_targets.clone();
    targets.sort();
    assert_eq!(
        targets,
        vec![
            "builder-1".to_string(),
            "review-1".to_string(),
            "task-1".to_string()
        ],
        "the frozen set must reach the delegated sub-task too: it carries its parent's \
         execution_id, which is what makes the cascade reach descendants"
    );

    assert_eq!(
        count(
            &db,
            "SELECT COUNT(*) FROM jobs WHERE execution_id = 'exec-1' AND status <> 'cancelled'"
        )
        .await,
        0,
        "every job of the superseded execution is cancelled"
    );
    assert_eq!(
        count(
            &db,
            "SELECT COUNT(*) FROM sessions WHERE job_id IN ('builder-1','review-1','task-1') \
             AND status <> 'closed'"
        )
        .await,
        0,
        "their sessions are closed"
    );
    assert_eq!(
        count(
            &db,
            "SELECT COUNT(*) FROM sessions WHERE job_id IN ('builder-1','review-1','task-1') \
             AND (terminal_reason IS NOT 'superseded' OR closed_at IS NOT 1000)"
        )
        .await,
        0,
        "they record why and when the supersession closed them"
    );
    assert_eq!(
        count(
            &db,
            "SELECT COUNT(*) FROM turns WHERE id = 'turn-b1' AND state = 'cancelled'"
        )
        .await,
        1,
        "the open yielded head is cancelled"
    );
    assert_eq!(
        count(
            &db,
            "SELECT COUNT(*) FROM turns WHERE id = 'prior-yield' AND state = 'yielded'
               AND end_reason IS NULL AND ended_at = 2 AND updated_at = 2"
        )
        .await,
        1,
        "supersession preserves the historical yield and its timestamps"
    );
    assert_eq!(
        common::scalar_text_by_id(&db, "SELECT end_reason FROM turns WHERE id = ?1", "turn-b1")
            .await
            .as_deref(),
        Some("superseded"),
        "the turn says WHY it ended"
    );
    assert_eq!(
        count(
            &db,
            "SELECT COUNT(*) FROM execution_supersessions WHERE reason = 'successor_created'"
        )
        .await,
        1,
        "one audit row records who stopped owning the attempt, when, and on whose authority"
    );
}
#[tokio::test]
async fn a_second_canonical_execution_for_one_issue_is_rejected_by_the_store() {
    let (_temp, db, _orch) = fixture().await;

    let refused = db
        .execute(
            "INSERT INTO executions (id, recipe_id, issue_id, project_id, status, started_at, seq)
             VALUES ('exec-rogue', 'build', 'issue-1', 'proj-1', 'running', 2, 2)",
            (),
        )
        .await;

    assert!(
        refused.is_err(),
        "a second canonical execution for one issue must be impossible, not merely unlikely"
    );
}
#[tokio::test]
async fn a_superseded_builder_cannot_resume_and_inserts_no_run() {
    let (_temp, db, orch) = fixture().await;
    start_successor(&db).await;
    let runs_before = count(&db, "SELECT COUNT(*) FROM runs").await;

    cairn_core::internal::execution::jobs::continue_job_impl(
        cairn_core::models::WakeCause::Addressed,
        &orch,
        "builder-1",
        None,
        None,
        None,
    )
    .expect_err("a superseded builder must not take a turn");

    assert_eq!(
        count(&db, "SELECT COUNT(*) FROM runs").await,
        runs_before,
        "the refusal must cost no run row -- the absence of the effect is the whole point"
    );
}

#[tokio::test]
async fn a_run_with_no_execution_is_never_fenced() {
    let (_temp, db, _orch) = fixture().await;
    db.execute_script(
        "INSERT INTO runs (id, status, created_at, updated_at) VALUES ('run-chat', 'live', 1, 1);
         INSERT INTO jobs (id, project_id, status, node_name, uri_segment, created_at, updated_at)
           VALUES ('thread-job', 'proj-1', 'running', 'thread', 'thread', 1, 1);
         INSERT INTO runs (id, project_id, job_id, status, created_at, updated_at)
           VALUES ('run-thread', 'proj-1', 'thread-job', 'live', 1, 1);",
    )
    .await
    .unwrap();

    for run_id in ["run-chat", "run-thread"] {
        assert_eq!(
            canonical::fence_for_run(&db, run_id).await.unwrap(),
            Fence::Clear,
            "{run_id} belongs to no issue attempt and must never be fenced"
        );
    }
    assert_eq!(
        canonical::fence_for_job(&db, "thread-job").await.unwrap(),
        Fence::Clear,
    );
}
#[tokio::test]
async fn a_declared_parallel_execution_is_never_fenced_by_a_successor() {
    let (_temp, db, _orch) = fixture().await;
    db.execute_script(
        "INSERT INTO executions (id, recipe_id, issue_id, project_id, status, started_at, seq,
                                 lifecycle)
           VALUES ('exec-alt', 'build', 'issue-1', 'proj-1', 'running', 5, 9, 'parallel');
         INSERT INTO jobs (id, execution_id, issue_id, project_id, node_name, uri_segment,
                           status, current_session_id, created_at, updated_at)
           VALUES ('builder-alt', 'exec-alt', 'issue-1', 'proj-1', 'Builder', 'builder',
                   'running', 'session-alt', 5, 5);",
    )
    .await
    .unwrap();

    start_successor(&db).await;

    assert_eq!(
        canonical::fence_for_job(&db, "builder-alt").await.unwrap(),
        Fence::Clear,
        "a declared alternative is not competing for the issue's attempt, so a new attempt \
         does not fence it"
    );
    assert_eq!(
        common::scalar_text_by_id(&db, "SELECT status FROM jobs WHERE id = ?1", "builder-alt")
            .await
            .as_deref(),
        Some("running"),
        "and its work is not cancelled"
    );
    assert_eq!(
        count(
            &db,
            "SELECT COUNT(*) FROM execution_supersessions WHERE superseded_execution_id = 'exec-alt'"
        )
        .await,
        0
    );
}
#[tokio::test]
async fn a_new_attempt_fences_the_queue_fix_repairs_of_the_attempt_it_replaces() {
    let (_temp, db, _orch) = fixture().await;
    db.execute_script(
        "INSERT INTO executions (id, recipe_id, issue_id, project_id, status, started_at, seq,
                                 lifecycle)
           VALUES ('exec-fix-old', 'queue-fix', 'issue-1', 'proj-1', 'running', 3, 3, 'parallel'),
                  ('exec-fix', 'queue-fix', 'issue-1', 'proj-1', 'running', 4, 4, 'parallel');
         INSERT INTO jobs (id, execution_id, issue_id, project_id, node_name, uri_segment,
                           status, current_session_id, branch, created_at, updated_at)
           VALUES ('fixer-old', 'exec-fix-old', 'issue-1', 'proj-1', 'Queue fix', 'queue-fix',
                   'running', 'session-fix-old', 'agent/lineage-4658-builder-0', 3, 3),
                  ('fixer', 'exec-fix', 'issue-1', 'proj-1', 'Queue fix', 'queue-fix',
                   'running', 'session-fix', 'agent/lineage-4658-builder-0', 4, 4);
         INSERT INTO sessions (id, job_id, backend, status, sequence, created_at, updated_at)
           VALUES ('session-fix-old', 'fixer-old', 'codex', 'open', 1, 3, 3),
                  ('session-fix', 'fixer', 'codex', 'open', 1, 4, 4);
         INSERT INTO merge_queue_fixes (entry_id, project_id, issue_id, ejection, landed_sha,
                                        original_head, diagnostics, fix_round, execution_id,
                                        opened_at_ms, deadline_ms, state, reason,
                                        settled_at_ms, notified_at_ms)
           VALUES ('entry-old', 'proj-1', 'issue-1', 'code_failure', 'landed', 'head', '', 0,
                   'exec-fix-old', 3000, 9000, 'escalated', 'budget_exceeded', 9000, 9000),
                  ('entry', 'proj-1', 'issue-1', 'code_failure', 'landed', 'head', '', 1,
                   'exec-fix', 4000, 9000000, 'open', NULL, NULL, NULL);",
    )
    .await
    .unwrap();

    let superseded = start_successor(&db).await;

    let mut fenced: Vec<_> = superseded
        .iter()
        .map(|s| s.superseded_execution_id.as_str())
        .collect();
    fenced.sort();
    assert_eq!(
        fenced,
        vec!["exec-1", "exec-fix", "exec-fix-old"],
        "every repair of the replaced attempt is fenced with it, including one whose fix \
         already settled while its execution kept running"
    );
    let stops: Vec<_> = superseded
        .iter()
        .flat_map(|s| s.stop_targets.iter().map(String::as_str))
        .collect();
    assert!(stops.contains(&"fixer") && stops.contains(&"fixer-old"));
    for job in ["fixer", "fixer-old"] {
        assert_eq!(
            common::scalar_text_by_id(&db, "SELECT status FROM jobs WHERE id = ?1", job)
                .await
                .as_deref(),
            Some("cancelled")
        );
        assert!(canonical::fence_for_job(&db, job)
            .await
            .unwrap()
            .is_superseded());
    }
    assert_eq!(
        count(
            &db,
            "SELECT COUNT(*) FROM execution_supersessions
              WHERE superseded_execution_id IN ('exec-fix', 'exec-fix-old')
                AND successor_execution_id = 'exec-2' AND reason = 'successor_created'"
        )
        .await,
        2
    );
    assert_eq!(
        count(
            &db,
            "SELECT COUNT(*) FROM merge_queue_fixes
              WHERE entry_id = 'entry' AND state = 'withdrawn' AND reason = 'superseded'"
        )
        .await,
        1,
        "the open fix is withdrawn, so the repair sweep neither relaunches nor escalates it"
    );
    assert_eq!(
        count(
            &db,
            "SELECT COUNT(*) FROM merge_queue_fixes
              WHERE entry_id = 'entry-old' AND state = 'escalated'"
        )
        .await,
        1,
        "a settled fix keeps its settlement"
    );
}
#[tokio::test]
async fn an_automatic_trigger_cannot_displace_live_canonical_work() {
    let (_temp, db, _orch) = fixture().await;

    let holds = db
        .read(|conn| {
            Box::pin(async move { canonical::issue_has_canonical_execution(conn, "issue-1").await })
        })
        .await
        .unwrap();

    assert!(
        holds,
        "precondition: execution 1 owns this issue's attempt and its builder is live"
    );
}
#[tokio::test]
async fn an_automatic_trigger_takes_the_attempt_when_nothing_holds_it() {
    let (_temp, db, _orch) = fixture().await;
    db.execute(
        "UPDATE executions SET lifecycle = 'superseded' WHERE id = 'exec-1'",
        (),
    )
    .await
    .unwrap();

    let holds = db
        .read(|conn| {
            Box::pin(async move { canonical::issue_has_canonical_execution(conn, "issue-1").await })
        })
        .await
        .unwrap();

    assert!(
        !holds,
        "with no canonical execution, an automatic trigger's launch becomes the attempt"
    );
}
