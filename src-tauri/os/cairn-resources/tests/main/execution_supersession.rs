//! The execution_supersession tests that reach the resource surface; the rest stay in
//! cairn-core's `tests/main/execution_supersession.rs`.

use crate::execution_supersession_fixtures::*;

/// The guard that gives every refusal test above its teeth: the canonical
/// successor's own run is served and its effect lands. Without this, a fence
/// that refused everything would look correct.
#[tokio::test]
async fn the_canonical_successors_run_is_served_and_its_change_lands() {
    let (_temp, db, orch) = fixture().await;
    start_successor(&db).await;
    db.execute(
        "INSERT INTO runs (id, project_id, issue_id, job_id, session_id, status, started_at,
                           created_at, updated_at)
         VALUES ('run-b2', 'proj-1', 'issue-1', 'builder-2', 'session-b2', 'live', 2000, 2000,
                 2000)",
        (),
    )
    .await
    .unwrap();

    let result = dispatch(&orch, &commenting_write("run-b2")).await;

    assert_eq!(
        count(&db, "SELECT COUNT(*) FROM comments").await,
        1,
        "the canonical execution must keep working: {result}"
    );
}

/// Tests that ran in cairn-core's integration binary until the callback
/// handlers they reach moved to cairn-mcp.
mod callback_surface {
    use crate::execution_supersession_fixtures::*;

    /// Acceptance 4. Every file write, artifact publication and check trigger is a
    /// tool call, so refusing at `dispatch_tool` refuses all of them.
    #[tokio::test]
    async fn a_superseded_runs_tool_call_is_refused_and_changes_nothing() {
        let (_temp, db, orch) = fixture().await;
        start_successor(&db).await;

        dispatch(&orch, &commenting_write("run-b1")).await;

        assert_eq!(
            count(&db, "SELECT COUNT(*) FROM comments").await,
            0,
            "a fenced write must not reach the handler"
        );
    }
}
