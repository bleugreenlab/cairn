use std::sync::Arc;

use super::testsupport::*;
use super::*;
use cairn_db::storage::{get_latest_context_estimate, get_latest_context_token_event};

async fn session_db(name: &str, backend: &str, events: &str) -> Arc<LocalDb> {
    let db = Arc::new(migrated_test_db(name).await);
    seed_chain(&db, "/nonexistent", false).await;
    db.execute_script(format!(
        "INSERT INTO sessions(id, job_id, backend, status, sequence, created_at, updated_at)
           VALUES('s', 'job', '{backend}', 'open', 1, 1, 1);
         UPDATE runs SET session_id = 's' WHERE id = 'run';
         INSERT INTO events(id, run_id, session_id, sequence, timestamp, event_type, data,
             created_at, input_tokens)
           VALUES {events};"
    ))
    .await
    .unwrap();
    db
}

#[tokio::test]
async fn an_archived_session_keeps_its_context_estimate() {
    let db = session_db(
        "context-estimate-archived.db",
        "agy",
        r#"('t1', 'run', 's', 1, 10, 'result:success', '{"raw":{"lastModelCallTokens":11358}}', 10, NULL),
           ('t2', 'run', 's', 2, 20, 'result:success', '{"raw":{"lastModelCallTokens":11606}}', 20, NULL),
           ('t3', 'run', 's', 3, 30, 'result:error', '{"raw":{"lastModelCallTokens":null}}', 30, NULL)"#,
    )
    .await;
    let read = || async {
        get_latest_context_estimate(db.clone(), "s")
            .await
            .unwrap()
            .map(|state| (state.used_tokens, state.captured_at, state.backend))
    };
    let before = read().await;
    assert_eq!(before, Some((11606, 20, "agy".to_string())));
    assert_eq!(archive(&db, None).await.unwrap().zstd, 3);
    assert_eq!(read().await, before);

    db.execute("UPDATE events SET data_blob = x'00' WHERE id = 't2'", ())
        .await
        .unwrap();
    assert_eq!(
        read().await,
        None,
        "an older figure is not offered as the latest"
    );
}

#[tokio::test]
async fn an_archived_session_keeps_its_reported_model_and_window() {
    let db = session_db(
        "context-tokens-archived.db",
        "claude",
        r#"('init', 'run', 's', 1, 10, 'system:init', '{"raw":{"model":"init-model"}}', 10, NULL),
           ('a', 'run', 's', 2, 11, 'assistant', '{"raw":{"message":{"model":"message-model"}}}', 11, 7),
           ('result', 'run', 's', 3, 12, 'result:success',
            '{"raw":{"modelUsage":{"init-model":{"contextWindow":1000000}}}}', 12, NULL)"#,
    )
    .await;
    let read = || async {
        let event = get_latest_context_token_event(db.clone(), "s")
            .await
            .unwrap()
            .unwrap();
        (event.resolved_model, event.model_usage, event.input_tokens)
    };
    let before = read().await;
    assert_eq!(before.0.as_deref(), Some("init-model"));
    assert!(before.1.is_some());
    assert_eq!(archive(&db, None).await.unwrap().rows(), 3);
    assert_eq!(read().await, before);

    db.execute("DELETE FROM events WHERE id = 'init'", ())
        .await
        .unwrap();
    assert_eq!(read().await.0.as_deref(), Some("message-model"));
}
