use cairn_core::execution::delegation::runtime::return_followup::{
    reprompt_idempotency_key, system_direct_seen_by, WorkTurn,
};
use cairn_db::turso::params;

#[tokio::test]
async fn a_reprompt_whose_delivery_event_was_archived_was_seen() {
    let db = cairn_core_base::storage::migrated_test_db("return-reprompt-archived.db").await;
    db.execute_script(
        "INSERT INTO projects(id, workspace_id, name, key, repo_path, created_at, updated_at)
           VALUES ('p', 'default', 'P', 'PRJ', '/tmp/p', 1, 1);
         INSERT INTO jobs(id, project_id, status, created_at, updated_at)
           VALUES ('task', 'p', 'blocked', 1, 1);",
    )
    .await
    .unwrap();
    let conn = db.connect().await.unwrap();
    let latest = WorkTurn {
        id: "turn-now".into(),
        state: "complete".into(),
        user_stopped: false,
        created_at: 100,
        sequence: 9,
        truncated: false,
        retry_terminal: false,
    };
    let key = reprompt_idempotency_key("task");
    let seen = || system_direct_seen_by(&conn, "task", &key, &latest);
    assert!(!seen().await.unwrap());

    let message_id = cairn_core::messages::delivery::system_direct_once_message_id(
        &reprompt_idempotency_key("task"),
    );
    let key =
        cairn_core::internal::orchestrator::attention_push::direct_push_key(&message_id, None);
    conn.execute(
        "INSERT INTO attention_pushes(id, recipient, content_ref, wake, boundary, key, created_at)
         VALUES ('reprompt', 'task', 'r', 'wake', 'event', ?1, 1)",
        params![key.as_str()],
    )
    .await
    .unwrap();
    assert!(!seen().await.unwrap(), "queued, never delivered");

    conn.execute(
        "UPDATE attention_pushes SET delivered_event_id = 'archived-delivery'",
        (),
    )
    .await
    .unwrap();
    assert!(seen().await.unwrap(), "delivered by an event no longer hot");
}
