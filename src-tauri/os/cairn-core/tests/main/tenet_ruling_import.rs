use crate::common;
use crate::tenet_ruling_import_fixtures::*;
use cairn_core_base::db::DbState;
use cairn_core_base::storage::{RowExt, SearchIndex};
use serde_json::json;
use std::sync::Arc;
/// A failed boot import leaves no trace, and the boot goes on: the intent
/// import moves the arc's intent and open questions into the thread's record,
/// writing an arc-import marker. That marker must not hide the arc-only
/// rulings from the next boot's retry.
#[tokio::test]
async fn the_intent_import_after_a_failed_ruling_import_does_not_hide_arc_rulings_from_the_retry() {
    let (temp, db) = common::migrated_db().await;
    let db = Arc::new(db);
    db.execute_script(
        "INSERT INTO workspaces (id, name, created_at, updated_at) VALUES ('w-1','W',1,1);
         INSERT INTO projects (id, workspace_id, name, key, repo_path, created_at, updated_at)
           VALUES ('p-retry','w-1','Retry','retry','/tmp/retry',1,1);
         INSERT INTO threads (id, project_id, name, status, created_at, updated_at)
           VALUES ('retry-f','p-retry','thread-f','active',1,1);
         INSERT INTO jobs (id, thread_id, project_id, status, agent_config_id, node_name, uri_segment, created_at, updated_at)
           VALUES ('j-retry-f','retry-f','p-retry','idle','thread','Thread','thread',1,1);",
    )
    .await
    .unwrap();
    db.execute(
        "INSERT INTO artifacts (id, job_id, artifact_type, data, version, output_name, created_at, updated_at, confirmed)
         VALUES ('a-retry-f', 'j-retry-f', 'arc', ?1, 1, 'arc', 20, 20, 1)",
        (json!({
            "current_intent": "Carry on.",
            "rulings": [{"slug": "arc-only", "text": "Only in the arc", "status": "accepted"}],
            "open_questions": [{"question": "Still open?"}]
        })
        .to_string(),),
    )
    .await
    .unwrap();
    let path = temp.path().join("threads").join("retry-f.db");
    cairn_core_base::threads::store::use_test_path("retry-f", path.clone());
    let staged = cairn_core_base::threads::store::stage_store_for_test(&path, "0001").await;
    ruling_row(&staged, "table-only", "Only in the table", "accepted", 10).await;
    drop(staged);

    // No ruling import has committed. The intent import runs anyway.
    let mut intents = cairn_core::threads::intent_import::IntentImportReport::default();
    cairn_core::threads::intent_import::import_database(&db, &mut intents).await;
    assert!(intents.errors.is_empty(), "{:?}", intents.errors);
    assert_eq!((intents.intents, intents.questions), (1, 1));
    let store = cairn_core_base::threads::store::open("retry-f")
        .await
        .unwrap();
    assert_eq!(
        count(
            &store,
            "SELECT COUNT(*) FROM intent WHERE current_intent = 'Carry on.'"
        )
        .await,
        1
    );
    assert_eq!(
        count(&store, "SELECT COUNT(*) FROM _cairn_rulings").await,
        1
    );
    assert_eq!(
        count(&store, "SELECT rulings_copied FROM _cairn_arc_imports").await,
        0,
        "a post-cutover marker never claims to have copied rulings"
    );

    // The retry imports the table ruling AND the arc-only one.
    let search = Arc::new(SearchIndex::open_or_create(temp.path().join("retry-search")).unwrap());
    let state = DbState::new(db.clone(), search);
    let report = cairn_core::tenets::import_thread_rulings(&state, &Recorder::default(), NOW).await;
    assert!(report.errors.is_empty(), "{:?}", report.errors);
    let slugs = db
        .query_all(
            "SELECT slug FROM tenets WHERE project_id = 'p-retry' ORDER BY number",
            (),
            |row| row.text(0),
        )
        .await
        .unwrap();
    assert_eq!(slugs, ["table-only", "arc-only"]);
}
/// A store whose rulings were never imported keeps them: the guard holds
/// thread migration 0002 rather than letting the open destroy rows nothing
/// has copied.
#[tokio::test]
async fn an_unimported_store_keeps_its_rulings_and_stays_at_0001() {
    let temp = tempfile::tempdir().unwrap();
    let id = "imp-unimported";
    let path = temp.path().join("unimported.db");
    cairn_core_base::threads::store::use_test_path(id, path.clone());
    let staged = cairn_core_base::threads::store::stage_store_for_test(&path, "0001").await;
    ruling_row(&staged, "kept", "Kept ruling", "accepted", 5).await;
    drop(staged);

    let store = cairn_core_base::threads::store::open(id).await.unwrap();
    assert_eq!(
        count(
            &store,
            "SELECT COUNT(*) FROM cairn_schema_migrations WHERE version = '0002'"
        )
        .await,
        0
    );
    assert_eq!(
        count(&store, "SELECT COUNT(*) FROM _cairn_rulings").await,
        1
    );
}
