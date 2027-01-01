use cairn_core_base::storage::{LocalDb, RowExt};
use cairn_core_base::threads::intent_import::*;
use cairn_db::turso::params;
use serde_json::{json, Value};

#[test]
fn an_arc_in_another_shape_becomes_its_intent_whole() {
    assert_eq!(
        arc_intent(&json!({"current_intent": " Ship ", "working": "Bench"})),
        Some(("Ship".into(), "Bench".into()))
    );
    assert_eq!(
        arc_intent(&json!({"content": "free-form arc"})),
        Some(("free-form arc".into(), String::new()))
    );
    assert_eq!(
        arc_intent(&json!({"goal": "x", "rulings": []})),
        Some((r#"{"goal":"x"}"#.into(), String::new()))
    );
    assert_eq!(
        arc_intent(&json!({"rulings": [], "open_questions": []})),
        None
    );
}

#[test]
fn provenance_becomes_a_refs_array() {
    assert_eq!(
        refs_json(Some(&json!("cairn://p/a/2"))),
        r#"["cairn://p/a/2"]"#
    );
    assert_eq!(refs_json(None), "[]");
}

async fn fixture(name: &str) -> (LocalDb, String) {
    let db = cairn_core_base::storage::migrated_test_db(name).await;
    let thread_id = format!("thread-{name}").replace('.', "-");
    db.execute_script(format!(
        "INSERT INTO projects(id,workspace_id,name,key,repo_path,created_at,updated_at)
             VALUES ('p','default','P','p','/tmp/p',1,1);
             INSERT INTO threads(id,project_id,name,status,attention,created_at,updated_at)
             VALUES ('{thread_id}','p','topic','active','none',1,1);
             INSERT INTO jobs(id,thread_id,project_id,status,created_at,updated_at)
             VALUES ('old-job','{thread_id}','p','complete',1,1);
             INSERT INTO jobs(id,thread_id,project_id,status,created_at,updated_at)
             VALUES ('new-job','{thread_id}','p','running',2,2);"
    ))
    .await
    .unwrap();
    let dir = tempfile::tempdir().unwrap().keep();
    cairn_core_base::threads::store::use_test_path(&thread_id, dir.join("thread.db"));
    cairn_core_base::threads::store::open(&thread_id)
        .await
        .unwrap();
    (db, thread_id)
}

async fn arc(db: &LocalDb, id: &str, job: &str, version: i64, at: i64, data: Value) {
    db.execute(
            "INSERT INTO artifacts(id, job_id, artifact_type, schema_version, data, version, output_name, created_at, updated_at, confirmed)
             VALUES (?1, ?2, 'arc', 1, ?3, ?4, 'arc', ?5, ?5, 1)",
            params![id, job, data.to_string(), version, at],
        )
        .await
        .unwrap();
}

#[tokio::test]
async fn the_newest_arc_across_jobs_fills_an_unwritten_intent_once() {
    let (db, thread_id) = fixture("intent-import-newest.db").await;
    arc(&db, "a1", "old-job", 7, 1_762_300_000, json!({
            "current_intent": "Older",
            "open_questions": [{"question": "Who owns aliases?", "provenance": ["cairn://p/p/4"]}, {"question": ""}]
        })).await;
    arc(
        &db,
        "a2",
        "new-job",
        1,
        1_762_387_200,
        json!({
            "current_intent": "Newest", "working": "In motion"
        }),
    )
    .await;

    let mut report = IntentImportReport::default();
    import_database(&db, &mut report).await;
    assert!(report.errors.is_empty(), "{:?}", report.errors);
    assert_eq!((report.intents, report.questions), (1, 1));
    let store = cairn_core_base::threads::store::open(&thread_id)
        .await
        .unwrap();
    let intent = store
        .query_one(
            "SELECT current_intent, working, updated_at FROM intent WHERE id = 1",
            (),
            |row| Ok((row.text(0)?, row.text(1)?, row.text(2)?)),
        )
        .await
        .unwrap();
    assert_eq!(
        intent,
        (
            "Newest".to_string(),
            "In motion".to_string(),
            "2025-11-06T00:00:00Z".to_string()
        )
    );
    let question = store
        .query_one(
            "SELECT note, refs FROM journal WHERE kind = 'question'",
            (),
            |row| Ok((row.text(0)?, row.text(1)?)),
        )
        .await
        .unwrap();
    assert_eq!(
        question,
        (
            "Who owns aliases?".to_string(),
            r#"["cairn://p/p/4"]"#.to_string()
        )
    );

    store
        .execute("UPDATE intent SET working = 'Mine now' WHERE id = 1", ())
        .await
        .unwrap();
    store
        .execute("DELETE FROM _cairn_arc_imports", ())
        .await
        .unwrap();
    db.execute(
        "INSERT INTO thread_store_imports(thread_id, file_hash, tables_json, rows, imported_at)
             VALUES (?1, 'hash', '{}', 0, 1)",
        (thread_id.as_str(),),
    )
    .await
    .unwrap();
    let mut again = IntentImportReport::default();
    import_database(&db, &mut again).await;
    assert_eq!((again.intents, again.questions), (0, 0));
    assert_eq!(
        store
            .query_opt_text("SELECT working FROM intent WHERE id = 1", ())
            .await
            .unwrap()
            .as_deref(),
        Some("Mine now")
    );
    assert_eq!(
        store
            .query_opt_i64("SELECT COUNT(*) FROM journal", ())
            .await
            .unwrap(),
        Some(1)
    );
}
