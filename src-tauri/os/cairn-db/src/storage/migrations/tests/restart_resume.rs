use super::*;

async fn seed_restart_rollout(db: &LocalDb, cases: &[(&str, &str, Option<i64>, i64)]) {
    db.execute(
        "INSERT INTO projects(id, workspace_id, name, key, repo_path, created_at, updated_at)
               VALUES ('p', 'default', 'P', 'prj', '/tmp/p', 1, 1)",
        (),
    )
    .await
    .unwrap();
    for &(id, reason, ended, updated) in cases {
        db.execute(
            "INSERT INTO jobs(id, project_id, status, created_at, updated_at)
                   VALUES (?1, 'p', 'pending', 1, 1)",
            (id,),
        )
        .await
        .unwrap();
        db.execute(
            "INSERT INTO sessions(id, job_id, created_at, updated_at)
                   VALUES (?1, ?2, 1, 1)",
            (format!("s-{id}"), id),
        )
        .await
        .unwrap();
        db.execute(
            "INSERT INTO runs(id, project_id, job_id, session_id, status, created_at, updated_at)
                   VALUES (?1, 'p', ?2, ?3, 'exited', 1, 1)",
            (format!("r-{id}"), id, format!("s-{id}")),
        )
        .await
        .unwrap();
        db.execute(
            "INSERT INTO turns(id, job_id, session_id, run_id, sequence, state, end_reason,
                                   created_at, ended_at, updated_at)
                   VALUES (?1, ?1, ?2, ?3, 1, 'interrupted', ?4, 1, ?5, ?6)",
            (
                id,
                format!("s-{id}"),
                format!("r-{id}"),
                reason,
                ended,
                updated,
            ),
        )
        .await
        .unwrap();
    }
}

async fn rollout_events(db: &LocalDb) -> Vec<crate::models::Event> {
    use crate::storage::events::columns::{event_from_row, EVENT_COLUMNS};

    db.query_all(
        format!("SELECT {EVENT_COLUMNS} FROM events ORDER BY id"),
        (),
        event_from_row,
    )
    .await
    .unwrap()
}

const ROLLOUT_CORRECTED: &str = "system:restart_resume_rollout_corrected";

const RESUME_GIVEN_UP: &str = "system:restart_resume_given_up";

#[tokio::test]
async fn restart_resume_rollout_corrects_cuts_when_upgrading_directly() {
    let temp = tempdir().unwrap();
    let db = LocalDb::open_unsynced_for_test(temp.path().join("direct.db"))
        .await
        .unwrap();
    let rollout = migration_position("restart_resume_obligation");
    MigrationRunner::new(TURSO_MIGRATIONS[..rollout].to_vec())
        .run(&db)
        .await
        .unwrap();
    let now = query_i64(&db, "SELECT unixepoch()").await.unwrap();
    seed_restart_rollout(
        &db,
        &[
            ("fresh", "host_restart", Some(now - 5), now - 5),
            ("old", "orphaned_pending", Some(now - 90 * 86400), now),
        ],
    )
    .await;

    MigrationRunner::new(TURSO_MIGRATIONS.to_vec())
        .run(&db)
        .await
        .unwrap();
    let events = rollout_events(&db).await;
    assert_eq!(events.len(), 2, "no synthetic attempt or other ledger row");
    assert_eq!(events[0].event_type, ROLLOUT_CORRECTED);
    assert_eq!(events[0].turn_id.as_deref(), Some("fresh"));
    assert_eq!(events[1].event_type, RESUME_GIVEN_UP);
    assert_eq!(events[1].turn_id.as_deref(), Some("old"));
    let old: serde_json::Value = serde_json::from_str(&events[1].data).unwrap();
    assert_eq!(old["raw"]["permanent"], true);
    use crate::storage::cut_resume_ledger::{ordered_transitions, Transition};
    assert!(ordered_transitions(&db, "fresh").await.unwrap().is_empty());
    assert!(matches!(
        &ordered_transitions(&db, "old").await.unwrap()[..],
        [(
            _,
            Transition::GiveUp {
                permanent: true,
                reported_attempts: Some(0),
                ..
            }
        )]
    ));
}

#[tokio::test]
async fn restart_resume_rollout_repairs_an_already_applied_migration() {
    use crate::storage::events::{compress, reconstruct_events_reporting, Reconstruction};
    use serde_json::{json, Value};

    let temp = tempdir().unwrap();
    let db = LocalDb::open_unsynced_for_test(temp.path().join("already-applied.db"))
        .await
        .unwrap();
    let rollout = migration_position("restart_resume_obligation");
    let correction = migration_position("correct_restart_resume_rollout");
    MigrationRunner::new(TURSO_MIGRATIONS[..rollout].to_vec())
        .run(&db)
        .await
        .unwrap();
    let applied_at = 1_700_000_000;
    seed_restart_rollout(
        &db,
        &[
            ("boundary", "orphaned_pending", None, applied_at - 3600),
            (
                "successor",
                "host_restart",
                Some(applied_at - 5),
                applied_at,
            ),
            (
                "too-old",
                "host_restart",
                Some(applied_at - 3601),
                applied_at,
            ),
            ("crash", "crash", Some(applied_at), applied_at),
        ],
    )
    .await;
    MigrationRunner::new(TURSO_MIGRATIONS[rollout..=rollout].to_vec())
        .run(&db)
        .await
        .unwrap();
    db.execute(
        "UPDATE cairn_schema_migrations SET applied_at = ?1
               WHERE name = 'restart_resume_obligation'",
        (applied_at,),
    )
    .await
    .unwrap();
    let boundary_id = "restart-resume-legacy-boundary";
    let original = db
        .query_opt_text("SELECT data FROM events WHERE id = ?1", (boundary_id,))
        .await
        .unwrap()
        .unwrap();
    let blob = compress(original.as_bytes()).unwrap();
    let stub = json!({"eventType": RESUME_GIVEN_UP, "archived": "zstd"});
    db.execute(
        "UPDATE events SET data = ?1, data_blob = ?2, storage_mode = 'zstd',
                               codec = 'zstd_v1', created_at = ?3, timestamp = ?3
               WHERE id = ?4",
        (stub.to_string(), blob.clone(), applied_at - 1, boundary_id),
    )
    .await
    .unwrap();
    db.execute_script(
        r#"UPDATE jobs SET status = 'complete', parent_job_id = 'too-old',
                               recipe_node_id = 'delegated-boundary-agent' WHERE id = 'boundary';
               INSERT INTO turns(id, job_id, session_id, run_id, sequence, state, predecessor_id,
                                 created_at, ended_at, updated_at)
                 VALUES ('manual', 'successor', 's-successor', 'r-successor', 2, 'complete',
                         'successor', 1700000001, 1700000001, 1700000001);
               UPDATE jobs SET current_turn_id = 'manual' WHERE id = 'successor';
               INSERT INTO events(id, run_id, session_id, turn_id, sequence, timestamp,
                                  event_type, data, created_at)
                 VALUES ('runtime', 'r-successor', 's-successor', 'successor', 2, 1700000001,
                         'system:restart_resume_given_up',
                         '{"eventType":"system:restart_resume_given_up","raw":{"reason":"runtime","permanent":true}}',
                         1700000001);"#,
    )
    .await
    .unwrap();

    MigrationRunner::new(TURSO_MIGRATIONS[rollout + 1..correction].to_vec())
        .run(&db)
        .await
        .unwrap();
    let before = rollout_events(&db).await;
    assert_eq!(before.len(), 5, "three original markers, 0683, and runtime");
    let plan = explain_plan(&db, TURSO_MIGRATIONS[correction].sql()).await;
    assert!(
        plan.iter().any(|line| line.starts_with("SEARCH events ")),
        "the repair must seek events by ID, not scan the event table: {plan:?}"
    );
    let runner = MigrationRunner::new(TURSO_MIGRATIONS.to_vec());
    runner.run(&db).await.unwrap();
    let after = rollout_events(&db).await;
    assert_eq!(after.len(), before.len());
    for (old, new) in before.iter().zip(&after) {
        assert_eq!(
            (
                &new.id,
                &new.run_id,
                &new.session_id,
                &new.turn_id,
                new.sequence,
                new.timestamp,
                new.created_at
            ),
            (
                &old.id,
                &old.run_id,
                &old.session_id,
                &old.turn_id,
                old.sequence,
                old.timestamp,
                old.created_at
            ),
        );
        assert_eq!(
            (
                &new.storage_mode,
                &new.codec,
                &new.data_blob,
                &new.content_commit,
                &new.content_render_sha,
                &new.content_change_id
            ),
            (
                &old.storage_mode,
                &old.codec,
                &old.data_blob,
                &old.content_commit,
                &old.content_render_sha,
                &old.content_change_id
            ),
        );
        match new.id.as_str() {
            "restart-resume-legacy-boundary" | "restart-resume-legacy-successor" => {
                assert_eq!(new.event_type, ROLLOUT_CORRECTED);
                let mut expected: Value = serde_json::from_str(&old.data).unwrap();
                expected["eventType"] = json!(ROLLOUT_CORRECTED);
                assert_eq!(serde_json::from_str::<Value>(&new.data).unwrap(), expected);
            }
            _ => {
                assert_eq!(new.event_type, RESUME_GIVEN_UP);
                assert_eq!(new.data, old.data);
            }
        }
    }
    let archived = after
        .into_iter()
        .find(|event| event.id == boundary_id)
        .unwrap();
    assert_eq!(archived.data_blob.as_deref(), Some(blob.as_slice()));
    let mut expected: Value = serde_json::from_str(&original).unwrap();
    assert_eq!(
        expected["raw"]["reason"],
        "cut before the restart-resume ledger existed"
    );
    expected["eventType"] = json!(ROLLOUT_CORRECTED);
    let restored = reconstruct_events_reporting(&db, vec![archived]).await;
    assert_eq!(restored[0].1, Reconstruction::Restored);
    assert_eq!(
        serde_json::from_str::<Value>(&restored[0].0.data).unwrap(),
        expected
    );
    assert_eq!(
        query_text(
            &db,
            "SELECT current_turn_id FROM jobs WHERE id = 'successor'"
        )
        .await
        .unwrap(),
        "manual"
    );
    assert_eq!(
        query_text(&db, "SELECT status FROM jobs WHERE id = 'boundary'")
            .await
            .unwrap(),
        "complete"
    );

    assert!(runner.run(&db).await.unwrap().is_empty());
    assert_eq!(
        query_i64(&db,
            "SELECT COUNT(*) FROM cut_resume_ledger
                  WHERE source_event_id IN ('restart-resume-legacy-too-old', 'cut-resume-legacy-crash')
                    AND kind = 'give_up' AND permanent = 1 AND reported_attempts = 0",
        ).await.unwrap(), 2,
    );
    assert_eq!(
        query_i64(
            &db,
            "SELECT COUNT(*) FROM events WHERE event_type = 'system:restart_resume_rollout_corrected'"
        )
        .await
        .unwrap(),
        2
    );
}

#[tokio::test]
async fn cut_resume_ledger_upgrade_decodes_archives_and_preserves_audit() {
    use crate::storage::cut_resume_ledger::{
        ordered_transitions, Transition, ATTEMPT_EVENT, GIVE_UP_EVENT, INVALIDATED_RECEIPT_EVENT,
        OUTAGE_HELD, RECEIPT_EVENT,
    };
    use crate::storage::events::{compress, reconstruct_events_reporting, CODEC_ZSTD_V1};
    use serde_json::json;
    use turso::params;

    let temp = tempdir().unwrap();
    let db = LocalDb::open_unsynced_for_test(temp.path().join("ledger-upgrade.db"))
        .await
        .unwrap();
    let migration = migration_position("cut_resume_ledger");
    MigrationRunner::new(TURSO_MIGRATIONS[..migration].to_vec())
        .run(&db)
        .await
        .unwrap();
    seed_restart_rollout(
        &db,
        &[
            ("full", "host_restart", Some(3), 3),
            ("compressed", "host_restart", Some(3), 3),
            ("broken", "crash", Some(3), 3),
            ("rollout", "orphaned_pending", Some(3), 3),
        ],
    )
    .await;
    let put = |turn: &'static str,
               seq: i64,
               kind: &'static str,
               body: String,
               blob: Option<Vec<u8>>| {
        let db = &db;
        async move {
            let (mode, data, codec) = if blob.is_some() {
                (
                    "zstd",
                    json!({"eventType": kind, "archived": "zstd"}).to_string(),
                    Some(CODEC_ZSTD_V1),
                )
            } else {
                ("full", body, None)
            };
            db.execute(
                "INSERT INTO events (id, run_id, session_id, turn_id, sequence, timestamp,
                                         created_at, event_type, data, storage_mode, codec, data_blob)
                     VALUES (?1 || '-' || ?2, 'r-' || ?1, 's-' || ?1, ?1, ?2,
                             70 + ?2, 50, ?3, ?4, ?5, ?6, ?7)",
                params![turn, seq, kind, data, mode, codec, blob],
            ).await.unwrap();
        }
    };
    for (seq, kind, raw) in [
        (5, RECEIPT_EVENT, json!({})),
        (
            4,
            GIVE_UP_EVENT,
            json!({"reason":"closed", "attempts":1, "permanent":true, "firstAttemptAt":50}),
        ),
        (
            3,
            ATTEMPT_EVENT,
            json!({"outcome": OUTAGE_HELD, "reason":"network off"}),
        ),
        (
            2,
            ATTEMPT_EVENT,
            json!({"attempt":1, "outcome":"held", "reason":"no seat"}),
        ),
        (1, ATTEMPT_EVENT, serde_json::Value::Null),
    ] {
        let body =
            json!({"eventType": kind, "raw": raw, "isError": false, "sessionId": "s-fixture"})
                .to_string();
        let blob = compress(body.as_bytes()).unwrap();
        put("full", seq, kind, body.clone(), None).await;
        put("compressed", seq, kind, body, Some(blob)).await;
    }
    let bad_json = compress(b"not JSON").unwrap();
    put("broken", 1, ATTEMPT_EVENT, String::new(), Some(bad_json)).await;
    put(
        "broken",
        2,
        ATTEMPT_EVENT,
        String::new(),
        Some(vec![0, 1, 2]),
    )
    .await;
    put(
        "broken",
        3,
        ATTEMPT_EVENT,
        json!({"eventType":ATTEMPT_EVENT,"archived":"zstd"}).to_string(),
        None,
    )
    .await;
    put("rollout", 1, GIVE_UP_EVENT, json!({
        "eventType":GIVE_UP_EVENT, "raw":{"permanent":true,"attempts":0,"reason":"legacy closure"}
    }).to_string(), None).await;
    let invalid_blob = compress(
        json!({"eventType":RECEIPT_EVENT,"raw":{}})
            .to_string()
            .as_bytes(),
    )
    .unwrap();
    put(
        "rollout",
        2,
        RECEIPT_EVENT,
        String::new(),
        Some(invalid_blob.clone()),
    )
    .await;
    put(
        "rollout",
        3,
        RECEIPT_EVENT,
        json!({"eventType":RECEIPT_EVENT,"raw":{}}).to_string(),
        None,
    )
    .await;
    let corrected = "system:restart_resume_rollout_corrected";
    put(
        "rollout",
        4,
        corrected,
        json!({"eventType":corrected,"raw":{"permanent":true}}).to_string(),
        None,
    )
    .await;

    let runner = MigrationRunner::new(TURSO_MIGRATIONS.to_vec());
    db.execute_batch(
        "CREATE TRIGGER reject_receipt_relabel BEFORE UPDATE OF event_type ON events
              WHEN OLD.id = 'rollout-2'
              BEGIN SELECT RAISE(ABORT, 'reject test relabel'); END;",
    )
    .await
    .unwrap();
    assert!(runner
        .run(&db)
        .await
        .unwrap_err()
        .to_string()
        .contains("reject test relabel"));
    assert_eq!(
        query_i64(
            &db,
            "SELECT COUNT(*) FROM sqlite_master WHERE name = 'cut_resume_ledger'"
        )
        .await
        .unwrap(),
        0
    );
    assert_eq!(
        query_i64(
            &db,
            "SELECT COUNT(*) FROM cairn_schema_migrations WHERE name = 'cut_resume_ledger'"
        )
        .await
        .unwrap(),
        0
    );
    db.execute_batch("DROP TRIGGER reject_receipt_relabel;")
        .await
        .unwrap();

    runner.run(&db).await.unwrap();
    let plan = db
        .query_all(
            format!(
                "EXPLAIN QUERY PLAN {}",
                crate::storage::cut_resume_ledger::HOT_BACKFILL_SQL
            ),
            (ATTEMPT_EVENT,),
            |row| row.text(3),
        )
        .await
        .unwrap();
    assert!(
        plan.iter()
            .any(|line| line.contains("SEARCH e") && line.contains("idx_events_type_run")),
        "{plan:?}"
    );
    let full = ordered_transitions(&db, "full").await.unwrap();
    assert_eq!(full, ordered_transitions(&db, "compressed").await.unwrap());
    assert!(matches!(&full[..], [
        (50, Transition::Attempt { ordinal: None, outcome: None, .. }),
        (50, Transition::Attempt { ordinal: Some(1), .. }),
        (50, Transition::Attempt { ordinal: None, outcome: Some(outcome), .. }),
        (50, Transition::GiveUp { permanent: true, reported_attempts: Some(1), first_attempt_at: Some(50), .. }),
        (50, Transition::Receipt),
    ] if outcome == OUTAGE_HELD));
    let broken = ordered_transitions(&db, "broken").await.unwrap();
    assert_eq!(broken.len(), 3);
    assert!(broken
        .iter()
        .all(|(_, row)| matches!(row, Transition::Unreadable(_))));
    assert!(matches!(
        &ordered_transitions(&db, "rollout").await.unwrap()[..],
        [(
            50,
            Transition::GiveUp {
                permanent: true,
                reported_attempts: Some(0),
                ..
            }
        )]
    ));
    let events: Vec<_> = rollout_events(&db)
        .await
        .into_iter()
        .filter(|event| event.id == "rollout-2" || event.id == "rollout-3")
        .collect();
    assert_eq!(events.len(), 2);
    assert!(events
        .iter()
        .all(|event| event.event_type == INVALIDATED_RECEIPT_EVENT));
    assert_eq!(
        events[0].data_blob.as_deref(),
        Some(invalid_blob.as_slice())
    );
    for (event, _) in reconstruct_events_reporting(&db, events).await {
        let envelope: serde_json::Value = serde_json::from_str(&event.data).unwrap();
        assert_eq!(envelope["eventType"], INVALIDATED_RECEIPT_EVENT);
        assert_eq!(envelope["raw"], json!({}));
    }
    db.execute("DELETE FROM events WHERE id = 'full-1'", ())
        .await
        .unwrap();
    assert_eq!(ordered_transitions(&db, "full").await.unwrap(), full);
    assert!(runner.run(&db).await.unwrap().is_empty());
}

#[tokio::test]
async fn cut_resume_pack_upgrade_hydrates_only_the_eligible_episode() {
    use crate::storage::cut_resume_ledger::{
        hydrate_packed_history, ordered_transitions, Transition,
    };
    use crate::storage::history_pack::testing::{publish_for_test, seed_fixture_execution};

    let temp = tempdir().unwrap();
    let db = LocalDb::open_unsynced_for_test(temp.path().join("ledger-pack-upgrade.db"))
        .await
        .unwrap();
    let migration = migration_position("cut_resume_ledger");
    MigrationRunner::new(TURSO_MIGRATIONS[..migration].to_vec())
        .run(&db)
        .await
        .unwrap();
    seed_fixture_execution(&db, "ledger-pack").await;
    db.execute_script(
        "UPDATE turns SET state = 'interrupted', end_reason = 'crash' WHERE id IN ('turn-1', 'turn-2');
             UPDATE jobs SET current_turn_id = 'turn-2' WHERE id = 'job-1';
             INSERT INTO jobs(id, execution_id, project_id, status, recipe_node_id, created_at, updated_at)
                VALUES ('job-terminal', 'exec-1', 'p', 'complete', 'terminal', 1, 1);
             INSERT INTO sessions(id, job_id, status, created_at, updated_at)
                VALUES ('sess-terminal', 'job-terminal', 'active', 1, 1);
             INSERT INTO runs(id, project_id, job_id, session_id, status, created_at, updated_at)
                VALUES ('run-terminal', 'p', 'job-terminal', 'sess-terminal', 'exited', 1, 1);
             INSERT INTO turns(id, session_id, run_id, job_id, sequence, state, end_reason, created_at, updated_at)
                VALUES ('turn-terminal', 'sess-terminal', 'run-terminal', 'job-terminal', 1, 'interrupted', 'crash', 1, 1);
             UPDATE jobs SET current_turn_id = 'turn-terminal' WHERE id = 'job-terminal';
             INSERT INTO events (id, run_id, session_id, turn_id, sequence, timestamp, created_at, event_type, data)
             SELECT 'ledger-' || id, run_id, session_id, id, 101, 25, 25, 'system:restart_resume_attempt',
                    json_object('eventType', 'system:restart_resume_attempt',
                                'raw', json_object('attempt', 1, 'outcome', 'held', 'reason', 'no seat'))
               FROM turns WHERE id IN ('turn-1', 'turn-2', 'turn-terminal');"
    ).await.unwrap();
    publish_for_test(&db, "exec-1").await;
    db.mark_history_evicted();
    db.execute_script(
        "UPDATE history_tier SET evicted_at = 30;
             DELETE FROM events WHERE run_id IN ('run-1', 'run-2', 'run-terminal');
             UPDATE jobs SET status = 'idle' WHERE id = 'job-1';",
    )
    .await
    .unwrap();

    MigrationRunner::new(TURSO_MIGRATIONS.to_vec())
        .run(&db)
        .await
        .unwrap();
    assert!(
        ordered_transitions(&db, "turn-2").await.is_err(),
        "an evicted eligible cut is not empty"
    );
    assert!(
        ordered_transitions(&db, "turn-1").await.unwrap().is_empty(),
        "a cut outside the head episode is not rebuilt"
    );
    assert!(
        ordered_transitions(&db, "turn-terminal")
            .await
            .unwrap()
            .is_empty(),
        "a terminal job's cut cannot re-enter recovery"
    );
    let hash = query_text(&db, "SELECT content_hash FROM history_tier")
        .await
        .unwrap();
    db.execute("UPDATE history_tier SET content_hash = 'missing-pack'", ())
        .await
        .unwrap();
    hydrate_packed_history(&db).await.unwrap();
    assert!(matches!(
        ordered_transitions(&db, "turn-2").await,
        Err(DbError::CutResumePackPending(turn)) if turn == "turn-2"
    ));
    db.execute("UPDATE history_tier SET content_hash = ?1", (hash,))
        .await
        .unwrap();
    hydrate_packed_history(&db).await.unwrap();
    assert!(
        matches!(&ordered_transitions(&db, "turn-2").await.unwrap()[..],
        [(25, Transition::Attempt { ordinal: Some(1), reason: Some(reason), .. })] if reason == "no seat")
    );
    assert!(ordered_transitions(&db, "turn-1").await.unwrap().is_empty());
    hydrate_packed_history(&db).await.unwrap();
    assert_eq!(ordered_transitions(&db, "turn-2").await.unwrap().len(), 1);
}

#[tokio::test]
#[ignore = "requires CAIRN_MEASURE_DB pointing to a disposable preview seed clone"]
async fn rehearse_cut_resume_ledger_upgrade() {
    let path = std::env::var_os("CAIRN_MEASURE_DB").expect("preview seed clone path");
    let db = LocalDb::open(path).await.unwrap();
    let migration = migration_position("cut_resume_ledger");
    MigrationRunner::new(TURSO_MIGRATIONS[..migration].to_vec())
        .run(&db)
        .await
        .unwrap();
    let applied = db.query_all(
        "SELECT event_type, storage_mode, COUNT(*) FROM events
              WHERE event_type IN ('system:restart_resume_attempt', 'system:restart_resume_given_up',
                                   'system:restart_resume_told')
              GROUP BY event_type, storage_mode",
        (), |row| Ok((row.text(0)?, row.text(1)?, row.i64(2)?)),
    ).await.unwrap();
    let started = std::time::Instant::now();
    let runner = MigrationRunner::new(TURSO_MIGRATIONS.to_vec());
    let upgraded = runner.run(&db).await.unwrap();
    let elapsed = started.elapsed();
    assert!(upgraded
        .iter()
        .any(|name| name.ends_with("_cut_resume_ledger")));
    let unreadable = query_i64(
        &db,
        "SELECT COUNT(*) FROM cut_resume_ledger WHERE kind = 'unreadable'",
    )
    .await
    .unwrap();
    let pending = query_i64(&db, "SELECT COUNT(*) FROM cut_resume_pack_backfill")
        .await
        .unwrap();
    let migrated = db
        .query_all(
            "SELECT e.event_type, e.storage_mode, COUNT(*) FROM events e
               JOIN cut_resume_ledger l ON l.source_event_id = e.id
              GROUP BY e.event_type, e.storage_mode",
            (),
            |row| Ok((row.text(0)?, row.text(1)?, row.i64(2)?)),
        )
        .await
        .unwrap();
    let corrected = query_i64(
        &db,
        "SELECT COUNT(*) FROM events WHERE event_type = 'system:restart_resume_rollout_corrected'",
    )
    .await
    .unwrap();
    let invalidated = query_i64(&db,
        "SELECT COUNT(*) FROM events WHERE event_type = 'system:restart_resume_receipt_invalidated'").await.unwrap();
    eprintln!("events read by kind and shape: {applied:?}; migrated by audit type and shape: {migrated:?}; unreadable={unreadable}; invalidated_receipts={invalidated}; corrected_rollout={corrected}; pending pack mappings={pending}; cut ledger migration elapsed={elapsed:?}; applied={upgraded:?}");
    assert!(runner.run(&db).await.unwrap().is_empty());
}
