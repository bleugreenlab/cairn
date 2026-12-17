use crate::common;
use cairn_core_base::storage::LocalDb;
use cairn_db::turso::params;
use serde_json::json;

const PROJECT: &str = "cairn";
const THREAD: &str = "thread-ux";
const TASK: &str = "probe";

async fn seed_thread_with_task(db: &LocalDb) {
    db.execute(
        "INSERT INTO threads (id, project_id, name, status, attention, created_at, updated_at)
         VALUES ('th', 'project-cairn', ?1, 'active', 'none', 1, 1)",
        params![THREAD],
    )
    .await
    .unwrap();
    db.execute(
        "INSERT INTO jobs (id, thread_id, project_id, status, uri_segment, node_name,
                           created_at, updated_at)
         VALUES ('j-session', 'th', 'project-cairn', 'running', 'thread', 'Thread', 1, 1)",
        (),
    )
    .await
    .unwrap();
    db.execute(
        "INSERT INTO jobs (id, parent_job_id, project_id, status, uri_segment, node_name,
                           created_at, updated_at)
         VALUES ('j-task', 'j-session', 'project-cairn', 'running', ?1, 'Explore', 2, 2)",
        params![TASK],
    )
    .await
    .unwrap();
    db.execute(
        "INSERT INTO runs (id, job_id, project_id, status, created_at, updated_at)
         VALUES ('r-task', 'j-task', 'project-cairn', 'live', 2, 2)",
        (),
    )
    .await
    .unwrap();
}

async fn artifact_owner(db: &LocalDb, output_name: &str) -> Option<String> {
    let output_name = output_name.to_string();
    db.read(move |conn| {
        let output_name = output_name.clone();
        Box::pin(async move {
            let mut rows = conn
                .query(
                    "SELECT job_id FROM artifacts WHERE output_name = ?1 LIMIT 1",
                    params![output_name.as_str()],
                )
                .await?;
            rows.next()
                .await?
                .map(|row| cairn_core_base::storage::RowExt::opt_text(&row, 0))
                .transpose()
        })
    })
    .await
    .unwrap()
    .flatten()
}

#[tokio::test]
async fn a_thread_task_writes_the_artifact_it_was_spawned_to_produce() {
    let (_temp, db, orch, _repo) = common::project_resource_fixture(PROJECT).await;
    seed_thread_with_task(&db).await;

    let home = cairn_core_base::jobs::queries::home_uri_for_job(&db, "j-task")
        .await
        .unwrap();
    assert_eq!(
        home.as_deref(),
        Some(format!("cairn://p/{PROJECT}/{THREAD}/task/{TASK}").as_str())
    );

    let result = crate::callback_fixtures::change_resource(
        &orch,
        json!([{
            "target": format!("{}/return", home.unwrap()),
            "mode": "create",
            "payload": { "content": "the answer" }
        }]),
    )
    .await;

    assert_eq!(
        artifact_owner(&db, "return").await.as_deref(),
        Some("j-task"),
        "the artifact belongs to the task that wrote it, not to the thread's session: {result}"
    );
}

#[tokio::test]
async fn a_thread_task_owns_its_todos_and_its_session_keeps_its_own() {
    let (_temp, db, orch, _repo) = common::project_resource_fixture(PROJECT).await;
    seed_thread_with_task(&db).await;

    let result = crate::callback_fixtures::change_resource(
        &orch,
        json!([{
            "target": format!("cairn://p/{PROJECT}/{THREAD}/task/{TASK}/todos"),
            "mode": "append",
            "payload": { "todos": [{ "content": "read the parser", "status": "pending" }] }
        }]),
    )
    .await;

    let owner = common::scalar_text_by_id(
        &db,
        "SELECT job_id FROM todos WHERE content = ?1 LIMIT 1",
        "read the parser",
    )
    .await;
    assert_eq!(
        owner.as_deref(),
        Some("j-task"),
        "a task's todos belong to the task, not to the session that spawned it: {result}"
    );
}

#[tokio::test]
async fn an_unknown_thread_task_is_refused_by_its_own_address() {
    let (_temp, db, orch, _repo) = common::project_resource_fixture(PROJECT).await;
    seed_thread_with_task(&db).await;

    let result = crate::callback_fixtures::change_resource(
        &orch,
        json!([{
            "target": format!("cairn://p/{PROJECT}/{THREAD}/task/ghost/return"),
            "mode": "create",
            "payload": { "content": "x" }
        }]),
    )
    .await;

    assert!(
        result.contains("ghost") && result.contains(THREAD),
        "a missing task should be named under its thread: {result}"
    );
}
