use cairn_core::models::TodoItem;
use cairn_core::todos::{goal_objective_for_job, render_goal_objective};

fn todo(id: &str, content: &str, status: &str) -> TodoItem {
    TodoItem {
        id: id.to_string(),
        content: content.to_string(),
        status: status.to_string(),
        priority: None,
        active_form: None,
    }
}

#[test]
fn goal_objective_groups_unfinished_todos_and_omits_completed() {
    let rendered = render_goal_objective(
        "Assigned work",
        &[
            todo("p1", "first pending", "pending"),
            todo("done", "finished", "completed"),
            todo("a1", "first active", "in_progress"),
            todo("p2", "second pending", "pending"),
            todo("a2", "second active", "in_progress"),
        ],
    );

    assert_eq!(
        rendered,
        "Assigned work\n\n## Current work\n\
             - [a1] [in_progress] first active\n\
             - [a2] [in_progress] second active\n\
             - [p1] [pending] first pending\n\
             - [p2] [pending] second pending"
    );
}

#[test]
fn goal_objective_is_only_base_when_work_is_complete() {
    assert_eq!(
        render_goal_objective("Assigned work", &[todo("1", "done", "completed")]),
        "Assigned work"
    );
}

#[tokio::test]
async fn standing_thread_has_no_todo_refresh_objective() {
    let db = cairn_core_base::storage::migrated_test_db("standing-thread-goal-objective.db").await;
    let fixture = cairn_core_base::threads::testing::seed_thread_session(&db).await;
    db.execute(
        "UPDATE jobs SET task_description = 'Tend the thread forever' WHERE id = ?1",
        (fixture.session_job_id,),
    )
    .await
    .unwrap();

    assert_eq!(
        goal_objective_for_job(&db, fixture.session_job_id)
            .await
            .unwrap(),
        None
    );
}
