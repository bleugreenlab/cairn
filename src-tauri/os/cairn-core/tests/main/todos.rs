//! Integration tests for cairn_core::todos.

use crate::common;

use cairn_core::todos::{
    append_todos, get_todos_for_job, replace_todos, update_todos, TodoUpdateItem, TodoWriteItem,
};

fn make_item(content: &str, status: &str) -> TodoWriteItem {
    TodoWriteItem {
        id: None,
        content: content.to_string(),
        status: status.to_string(),
        priority: None,
        active_form: None,
    }
}

fn make_item_full(
    id: Option<&str>,
    content: &str,
    status: &str,
    priority: Option<&str>,
    active_form: Option<&str>,
) -> TodoWriteItem {
    TodoWriteItem {
        id: id.map(str::to_string),
        content: content.to_string(),
        status: status.to_string(),
        priority: priority.map(str::to_string),
        active_form: active_form.map(str::to_string),
    }
}

#[tokio::test]
async fn replace_todos_generates_default_id_when_none() {
    let (_temp, db) = common::migrated_db().await;
    let job_id = common::create_job(&db, None, None).await;

    let result = replace_todos(
        &db,
        &job_id,
        &[
            make_item("First", "pending"),
            make_item("Second", "pending"),
        ],
    )
    .await
    .unwrap();

    assert_eq!(result[0].id, "1");
    assert_eq!(result[1].id, "2");
}

#[tokio::test]
async fn replace_todos_uses_provided_id() {
    let (_temp, db) = common::migrated_db().await;
    let job_id = common::create_job(&db, None, None).await;

    let result = replace_todos(
        &db,
        &job_id,
        &[make_item_full(
            Some("setup-db"),
            "Set up database",
            "pending",
            None,
            None,
        )],
    )
    .await
    .unwrap();

    assert_eq!(result[0].id, "setup-db");
}

#[tokio::test]
async fn replace_todos_deletes_previous_items() {
    let (_temp, db) = common::migrated_db().await;
    let job_id = common::create_job(&db, None, None).await;

    replace_todos(
        &db,
        &job_id,
        &[
            make_item("A", "pending"),
            make_item("B", "pending"),
            make_item("C", "pending"),
        ],
    )
    .await
    .unwrap();
    replace_todos(&db, &job_id, &[make_item("Only", "in_progress")])
        .await
        .unwrap();

    let loaded = get_todos_for_job(&db, &job_id).await.unwrap();
    assert_eq!(loaded.len(), 1);
    assert_eq!(loaded[0].content, "Only");
}

#[tokio::test]
async fn replace_todos_with_empty_list_clears_all() {
    let (_temp, db) = common::migrated_db().await;
    let job_id = common::create_job(&db, None, None).await;

    replace_todos(&db, &job_id, &[make_item("X", "pending")])
        .await
        .unwrap();
    replace_todos(&db, &job_id, &[]).await.unwrap();

    let loaded = get_todos_for_job(&db, &job_id).await.unwrap();
    assert!(loaded.is_empty());
}

#[tokio::test]
async fn replace_todos_preserves_priority_and_active_form() {
    let (_temp, db) = common::migrated_db().await;
    let job_id = common::create_job(&db, None, None).await;

    let result = replace_todos(
        &db,
        &job_id,
        &[make_item_full(
            Some("deploy"),
            "Deploy to prod",
            "in_progress",
            Some("high"),
            Some("Deploying to prod"),
        )],
    )
    .await
    .unwrap();

    assert_eq!(result[0].priority.as_deref(), Some("high"));
    assert_eq!(result[0].active_form.as_deref(), Some("Deploying to prod"));

    let loaded = get_todos_for_job(&db, &job_id).await.unwrap();
    assert_eq!(loaded[0].priority.as_deref(), Some("high"));
    assert_eq!(loaded[0].active_form.as_deref(), Some("Deploying to prod"));
}

#[tokio::test]
async fn replace_todos_isolates_between_jobs() {
    let (_temp, db) = common::migrated_db().await;
    let job1 = common::create_job(&db, None, None).await;
    let job2 = common::create_job(&db, None, None).await;

    replace_todos(&db, &job1, &[make_item("Job1 task", "pending")])
        .await
        .unwrap();
    replace_todos(&db, &job2, &[make_item("Job2 task", "completed")])
        .await
        .unwrap();

    let todos1 = get_todos_for_job(&db, &job1).await.unwrap();
    let todos2 = get_todos_for_job(&db, &job2).await.unwrap();

    assert_eq!(todos1.len(), 1);
    assert_eq!(todos1[0].content, "Job1 task");
    assert_eq!(todos2.len(), 1);
    assert_eq!(todos2[0].content, "Job2 task");

    replace_todos(&db, &job1, &[]).await.unwrap();
    let todos2_after = get_todos_for_job(&db, &job2).await.unwrap();
    assert_eq!(todos2_after.len(), 1);
}

#[tokio::test]
async fn append_todos_continues_position_after_existing() {
    let (_temp, db) = common::migrated_db().await;
    let job_id = common::create_job(&db, None, None).await;

    replace_todos(
        &db,
        &job_id,
        &[
            make_item("First", "completed"),
            make_item("Second", "pending"),
        ],
    )
    .await
    .unwrap();

    let result = append_todos(
        &db,
        &job_id,
        &[
            make_item("Third", "pending"),
            make_item("Fourth", "pending"),
        ],
    )
    .await
    .unwrap();

    // Returns the full list in position order.
    assert_eq!(result.len(), 4);
    assert_eq!(result[0].content, "First");
    assert_eq!(result[1].content, "Second");
    assert_eq!(result[2].content, "Third");
    assert_eq!(result[3].content, "Fourth");
    // Default ids continue the 1-based position sequence rather than restarting.
    assert_eq!(result[2].id, "3");
    assert_eq!(result[3].id, "4");
}

#[tokio::test]
async fn append_todos_into_empty_starts_at_one() {
    let (_temp, db) = common::migrated_db().await;
    let job_id = common::create_job(&db, None, None).await;

    let result = append_todos(&db, &job_id, &[make_item("Only", "pending")])
        .await
        .unwrap();
    assert_eq!(result.len(), 1);
    assert_eq!(result[0].id, "1");
}

#[tokio::test]
async fn update_todos_patches_only_provided_fields_by_id() {
    let (_temp, db) = common::migrated_db().await;
    let job_id = common::create_job(&db, None, None).await;

    replace_todos(
        &db,
        &job_id,
        &[
            make_item_full(Some("a"), "Task A", "pending", Some("low"), None),
            make_item_full(Some("b"), "Task B", "pending", None, None),
        ],
    )
    .await
    .unwrap();

    let updated = update_todos(
        &db,
        &job_id,
        &[TodoUpdateItem {
            id: "a".to_string(),
            content: None,
            status: Some("completed".to_string()),
            priority: None,
            active_form: None,
        }],
    )
    .await
    .unwrap();

    // Only the status of "a" changed; content, priority, and "b" are untouched.
    assert_eq!(updated[0].id, "a");
    assert_eq!(updated[0].status, "completed");
    assert_eq!(updated[0].content, "Task A");
    assert_eq!(updated[0].priority.as_deref(), Some("low"));
    assert_eq!(updated[1].id, "b");
    assert_eq!(updated[1].status, "pending");
}

#[tokio::test]
async fn update_todos_errors_on_unknown_id() {
    let (_temp, db) = common::migrated_db().await;
    let job_id = common::create_job(&db, None, None).await;

    replace_todos(
        &db,
        &job_id,
        &[make_item_full(Some("a"), "Task A", "pending", None, None)],
    )
    .await
    .unwrap();

    update_todos(
        &db,
        &job_id,
        &[TodoUpdateItem {
            id: "missing".to_string(),
            content: None,
            status: Some("completed".to_string()),
            priority: None,
            active_form: None,
        }],
    )
    .await
    .unwrap_err();
}

#[tokio::test]
async fn todo_item_from_db_uses_todo_id_not_internal_id() {
    let (_temp, db) = common::migrated_db().await;
    let job_id = common::create_job(&db, None, None).await;

    replace_todos(
        &db,
        &job_id,
        &[make_item_full(
            Some("my-custom-id"),
            "Custom task",
            "pending",
            Some("high"),
            Some("Working on custom task"),
        )],
    )
    .await
    .unwrap();

    let loaded = get_todos_for_job(&db, &job_id).await.unwrap();
    assert_eq!(loaded[0].id, "my-custom-id");
    assert_eq!(loaded[0].content, "Custom task");
    assert_eq!(loaded[0].status, "pending");
    assert_eq!(loaded[0].priority.as_deref(), Some("high"));
    assert_eq!(
        loaded[0].active_form.as_deref(),
        Some("Working on custom task")
    );
}
