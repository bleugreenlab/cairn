//! The tenet_ruling_import tests that reach the resource surface; the rest stay in
//! cairn-core's `tests/main/tenet_ruling_import.rs`.

use crate::common;
use crate::common::orchestrator;
use crate::tenet_ruling_import_fixtures::*;
use cairn_common::identity::PrincipalRef;
use cairn_core::tenets::{AnswerSource, TenetOrigin, TenetStatus};
use cairn_core_base::db::DbState;
use cairn_core_base::storage::{LocalDb, SearchIndex};
use serde_json::json;
use std::sync::Arc;

struct Fixture {
    temp: tempfile::TempDir,
    db: Arc<LocalDb>,
    state: DbState,
}

fn store_path(temp: &tempfile::TempDir, letter: &str) -> std::path::PathBuf {
    temp.path()
        .join("threads")
        .join(format!("{}.db", thread(letter)))
}

async fn fixture() -> Fixture {
    let (temp, db) = common::migrated_db().await;
    let db = Arc::new(db);
    db.execute_script(
        "INSERT INTO workspaces (id, name, created_at, updated_at) VALUES ('w-1','W',1,1);
         INSERT INTO projects (id, workspace_id, name, key, repo_path, created_at, updated_at)
           VALUES ('p-imp','w-1','Imp','imp','/tmp/imp',1,1);",
    )
    .await
    .unwrap();
    for letter in ["a", "b", "c", "d", "e"] {
        let id = thread(letter);
        db.execute_script(format!(
            "INSERT INTO threads (id, project_id, name, status, created_at, updated_at)
             VALUES ('{id}','p-imp','thread-{letter}','active',1,1)"
        ))
        .await
        .unwrap();
        cairn_core_base::threads::store::use_test_path(&id, store_path(&temp, letter));
    }

    let a = cairn_core_base::threads::store::stage_store_for_test(&store_path(&temp, "a"), "0001")
        .await;
    ruling_row(&a, "shared-slug", "Leases decide placement", "accepted", 10).await;
    ruling_row(&a, "no-reassign", "Reassign on expiry", "rejected", 20).await;
    ruling_row(&a, "old-timeouts", "Fixed timeouts", "superseded", 30).await;
    a.execute_script("INSERT INTO _cairn_open_questions(question) VALUES ('Still open?')")
        .await
        .unwrap();
    drop(a);

    let b = cairn_core_base::threads::store::stage_store_for_test(&store_path(&temp, "b"), "0001")
        .await;
    ruling_row(&b, "shared-slug", "Packs resolve by name", "accepted", 15).await;
    drop(b);

    arc(
        &db,
        "c",
        25,
        json!([
            {"slug": "c-first", "text": "C first", "status": "accepted",
             "rationale": "why c", "provenance": "cairn://p/imp/9"},
            {"text": "C second has no slug"}
        ]),
    )
    .await;

    let d = cairn_core_base::threads::store::stage_store_for_test(&store_path(&temp, "d"), "0001")
        .await;
    d.execute_script("INSERT INTO _cairn_arc_imports(id) VALUES (1)")
        .await
        .unwrap();
    drop(d);
    arc(
        &db,
        "d",
        26,
        json!([{"slug": "d-arc", "text": "Already copied", "status": "accepted"}]),
    )
    .await;

    let e = cairn_core_base::threads::store::stage_store_for_test(&store_path(&temp, "e"), "0002")
        .await;
    e.execute_script("INSERT INTO _cairn_arc_imports(id) VALUES (1)")
        .await
        .unwrap();
    drop(e);
    arc(
        &db,
        "e",
        40,
        json!([{"slug": "e-arc", "text": "Only in the arc", "status": "accepted"}]),
    )
    .await;

    let search = Arc::new(SearchIndex::open_or_create(temp.path().join("import-search")).unwrap());
    let state = DbState::new(db.clone(), search);
    Fixture { temp, db, state }
}

#[tokio::test]
async fn rulings_from_both_sources_become_numbered_migrated_tenets_exactly_once() {
    let fx = fixture().await;
    let emitter = Recorder::default();

    let report = cairn_core::tenets::import_thread_rulings(&fx.state, &emitter, NOW).await;
    assert!(report.errors.is_empty(), "{:?}", report.errors);
    assert_eq!(report.inserted(), 7);
    assert_eq!(report.projects.len(), 1);
    assert_eq!(report.projects[0].threads, 5);
    assert_eq!(report.projects[0].slug_collisions, 1);
    // One frame for the project that gained rows, scoped so only its thread
    // rollup rebuilds.
    assert_eq!(
        *emitter.0.lock().unwrap(),
        [json!({"table": "tenets", "projectId": "p-imp", "action": "insert"})]
    );

    let rows = imported(&fx.db).await;
    // Contiguous numbers in the order the rulings were made; arc rows take
    // their artifact's time and sort by array index within it.
    let order: Vec<(i64, &str, &str)> = rows
        .iter()
        .map(|row| (row.number, row.thread.as_str(), row.slug.as_str()))
        .collect();
    assert_eq!(
        order,
        [
            (1, "imp-a", "shared-slug"),
            (2, "imp-b", "shared-slug-2"),
            (3, "imp-a", "no-reassign"),
            (4, "imp-c", "c-first"),
            (5, "imp-c", "c-second-has-no-slug"),
            (6, "imp-a", "old-timeouts"),
            (7, "imp-e", "e-arc"),
        ]
    );

    let accepted = &rows[0];
    assert_eq!(accepted.statement, "Leases decide placement");
    assert_eq!(accepted.status, "approved");
    assert_eq!(accepted.verdict.as_deref(), Some("yes"));
    assert_eq!(accepted.answer_source.as_deref(), Some("migrated"));
    assert_eq!(accepted.answered_by, None);
    assert_eq!(accepted.answered_at, Some(11));
    assert_eq!(accepted.origin, TenetOrigin::MigratedRuling.as_str());
    assert_eq!((accepted.created_at, accepted.updated_at), (10, 11));
    assert_eq!(accepted.rationale.as_deref(), Some("Because shared-slug"));
    assert_eq!(
        accepted.legacy,
        json!({
            "provenance": ["cairn://p/imp/10"],
            "legacy_key": "imp-a:shared-slug",
            "original_slug": "shared-slug",
        })
    );
    assert_eq!(
        accepted.proposer,
        PrincipalRef::Agent {
            node: "cairn://p/imp/thread-a".into(),
            run_id: None
        }
    );

    let rejected = &rows[2];
    assert_eq!(rejected.status, TenetStatus::Declined.as_str());
    assert_eq!(rejected.verdict.as_deref(), Some("no"));

    let superseded = &rows[5];
    assert_eq!(superseded.status, TenetStatus::Superseded.as_str());
    assert_eq!(superseded.verdict.as_deref(), Some("yes"));
    assert_eq!(
        superseded.answer_source.as_deref(),
        Some(AnswerSource::Migrated.as_str())
    );

    // The renamed slug keeps its thread-local key; arc defaults fill in.
    assert_eq!(rows[1].legacy["legacy_key"], "imp-b:shared-slug");
    assert_eq!(rows[1].legacy["original_slug"], "shared-slug");
    assert_eq!(rows[3].legacy["provenance"], json!(["cairn://p/imp/9"]));
    assert_eq!(rows[3].rationale.as_deref(), Some("why c"));
    assert_eq!(
        rows[4].rationale, None,
        "an arc ruling with no rationale has none, not a placeholder"
    );
    assert_eq!((rows[4].created_at, rows[4].updated_at), (25, 25));

    // The import clock moves the project forward; it never moves it back.
    assert_eq!(
        count(&fx.db, "SELECT updated_at FROM projects WHERE id = 'p-imp'").await,
        NOW
    );
    assert_eq!(
        count(
            &fx.db,
            "SELECT next_tenet_number FROM projects WHERE id = 'p-imp'"
        )
        .await,
        8
    );
    assert_eq!(
        count(
            &fx.db,
            "SELECT COUNT(*) FROM tenet_ruling_imports WHERE project_id = 'p-imp'"
        )
        .await,
        5
    );

    // A second boot finds every ruling already present.
    let again = cairn_core::tenets::import_thread_rulings(&fx.state, &emitter, NOW + 1).await;
    assert!(again.errors.is_empty(), "{:?}", again.errors);
    assert_eq!(again.inserted(), 0);
    assert_eq!(imported(&fx.db).await.len(), 7);
    assert_eq!(emitter.0.lock().unwrap().len(), 1);

    // A's store is now imported, so its first open applies 0002 and drops the
    // rulings table while keeping its open questions.
    let a = cairn_core_base::threads::store::open(&thread("a"))
        .await
        .unwrap();
    assert_eq!(
        count(
            &a,
            "SELECT COUNT(*) FROM sqlite_schema WHERE name = '_cairn_rulings'"
        )
        .await,
        0
    );
    assert_eq!(
        count(
            &a,
            "SELECT COUNT(*) FROM cairn_schema_migrations WHERE version = '0002'"
        )
        .await,
        1
    );
    assert_eq!(
        count(&a, "SELECT COUNT(*) FROM journal WHERE kind = 'question'").await,
        1,
        "the store's open question is a journal row once the starter record lands"
    );

    // A third boot, with A's table gone and its ledger row present, takes the
    // fast path and still inserts nothing.
    let third = cairn_core::tenets::import_thread_rulings(&fx.state, &emitter, NOW + 2).await;
    assert_eq!(third.inserted(), 0);

    // The old slug still addresses the renamed tenet.
    let orch = orchestrator(&fx.temp, fx.db.clone());
    let entity =
        crate::callback_fixtures::read_resource(&orch, "cairn://p/imp/tenets/shared-slug-2").await;
    assert!(entity.contains("Packs resolve by name"), "{entity}");
}
