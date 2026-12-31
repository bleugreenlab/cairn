use super::*;
use crate::storage::{
    migrated_test_db, run_integrity_sweep, IntegritySweepOutcome, LocalDb, MigrationRunner, RowExt,
};

const REDEFINED_BY_0455: [&str; 3] = [
    "publications_identity_immutable",
    "publication_legs_shadow_never_uploads_insert",
    "publication_legs_shadow_never_uploads_update",
];

const TRIGGERS_AS_0438_WROTE_THEM: &str = "
        DROP TRIGGER publications_identity_immutable;
        DROP TRIGGER publication_legs_shadow_never_uploads_insert;
        DROP TRIGGER publication_legs_shadow_never_uploads_update;
        CREATE TRIGGER publications_identity_immutable
        BEFORE UPDATE OF id, project_id, kind, trigger, requested_by, force_targets_json, tool, mode, created_at
        ON publications
        BEGIN
            SELECT RAISE(ABORT, 'a publication''s identity is immutable');
        END;
        CREATE TRIGGER publication_legs_shadow_never_uploads_insert
        BEFORE INSERT ON publication_legs
        WHEN NEW.artifact_location IS NOT NULL
            AND (SELECT mode FROM publications WHERE id = NEW.publication_id) = 'shadow'
        BEGIN
            SELECT RAISE(ABORT, 'a shadow publication never uploads');
        END;
        CREATE TRIGGER publication_legs_shadow_never_uploads_update
        BEFORE UPDATE OF artifact_location ON publication_legs
        WHEN NEW.artifact_location IS NOT NULL
            AND (SELECT mode FROM publications WHERE id = NEW.publication_id) = 'shadow'
        BEGIN
            SELECT RAISE(ABORT, 'a shadow publication never uploads');
        END;";

async fn trigger_sql(db: &LocalDb, name: &'static str) -> Vec<String> {
    db.query_all(
        "SELECT sql FROM sqlite_master WHERE type = 'trigger' AND name = ?1 ORDER BY rowid",
        (name,),
        |row| row.text(0),
    )
    .await
    .unwrap()
}

#[tokio::test]
async fn the_0455_publication_triggers_replace_the_0438_text() {
    let temp = tempfile::tempdir().unwrap();
    let db = LocalDb::open_unsynced_for_test(temp.keep().join("publication-triggers.db"))
        .await
        .unwrap();
    let at = TURSO_MIGRATIONS
        .iter()
        .position(|migration| migration.name() == "publication_triggers_reasserted")
        .expect("the reassertion is registered");
    MigrationRunner::new(TURSO_MIGRATIONS[..at].to_vec())
        .run(&db)
        .await
        .unwrap();
    db.execute_script(TRIGGERS_AS_0438_WROTE_THEM)
        .await
        .unwrap();
    db.execute_script(
        "INSERT INTO publications(id, project_id, kind, trigger, mode, state, created_at)
             VALUES ('p', 'prj', 'executor', 'merge', 'live', 'running', 1)",
    )
    .await
    .unwrap();

    MigrationRunner::new(TURSO_MIGRATIONS[at..].to_vec())
        .run(&db)
        .await
        .unwrap();

    let fresh = migrated_test_db("publication-triggers-fresh").await;
    for name in REDEFINED_BY_0455 {
        let created = trigger_sql(&fresh, name).await;
        assert_eq!(created.len(), 1, "a fresh chain records {name} once");
        assert_eq!(
            trigger_sql(&db, name).await,
            created,
            "{name} is recorded once, with the text a fresh chain gives it"
        );
    }
    let refused = db
        .execute(
            "UPDATE publications SET live_targets_json = '[\"x\"]' WHERE id = 'p'",
            (),
        )
        .await
        .expect_err("live_targets_json is part of a publication's identity");
    assert!(
        refused.to_string().contains("identity is immutable"),
        "{refused}"
    );
    let refused = db
        .execute(
            "INSERT INTO publication_legs(publication_id, target, leg, seq, builder_kind, state, mode, artifact_location)
                 VALUES ('p', 't', 'publish', 1, 'fleet', 'running', 'shadow', 's3://bucket/key')",
            (),
        )
        .await
        .expect_err("a shadow leg of a live publication uploads nothing");
    assert!(
        refused.to_string().contains("a shadow leg never uploads"),
        "{refused}"
    );
}

// WHY: on Turso before a999ec53e this boot left all three triggers listed twice in the
// main file (turso#9284). Only a reopen shows it: until then the engine lists its
// in-memory rows.
#[tokio::test]
async fn a_fold_after_a_table_rebuild_deletes_the_triggers_a_later_migration_dropped() {
    let temp = tempfile::tempdir().unwrap();
    let path = temp.path().join("rebuild-then-drop.db");
    let at = |name: &str| {
        TURSO_MIGRATIONS
            .iter()
            .position(|migration| migration.name() == name)
            .unwrap()
    };
    let boots = [at("channel_reply"), at("publication_live_legs") + 1];
    for end in boots {
        let db = LocalDb::open_unsynced_for_test(&path).await.unwrap();
        MigrationRunner::new(TURSO_MIGRATIONS[..end].to_vec())
            .run(&db)
            .await
            .unwrap();
        let report = db
            .checkpoint(
                3,
                std::time::Duration::from_millis(20),
                crate::storage::DrainBudget::fixed(std::time::Duration::from_millis(200)),
            )
            .await
            .unwrap();
        assert_eq!(report.error, None);
    }
    let db = LocalDb::open_unsynced_for_test(&path).await.unwrap();
    let duplicated = db
        .query_all(
            "SELECT name FROM sqlite_schema GROUP BY type, name HAVING count(*) > 1",
            (),
            |row| row.text(0),
        )
        .await
        .unwrap();
    assert!(duplicated.is_empty(), "{duplicated:?}");
}

#[tokio::test]
async fn the_integrity_sweep_reports_a_trigger_the_chain_would_not_create() {
    let db = migrated_test_db("stale-trigger-sweep").await;
    db.execute_script(TRIGGERS_AS_0438_WROTE_THEM)
        .await
        .unwrap();
    db.execute(
        "UPDATE integrity_sweep_state SET last_swept_at = NULL WHERE id = 1",
        (),
    )
    .await
    .unwrap();

    let IntegritySweepOutcome::SchemaDrift(findings) = run_integrity_sweep(&db).await.unwrap()
    else {
        panic!("a stale trigger is schema drift");
    };
    assert_eq!(findings.len(), REDEFINED_BY_0455.len(), "{findings:#?}");
    for name in REDEFINED_BY_0455 {
        assert!(
            findings
                .iter()
                .any(|finding| finding.starts_with(&format!("trigger {name} is stale: "))),
            "{name} is reported: {findings:#?}"
        );
    }
}

#[tokio::test]
async fn reseed_boundary_edit_repair_narrows_only_its_row() {
    let temp = tempfile::tempdir().unwrap();
    let db = LocalDb::open_unsynced_for_test(temp.path().join("reseed-boundary.turso.db"))
        .await
        .unwrap();
    let name = "repair_reseed_boundary_edit";
    let before: Vec<_> = TURSO_MIGRATIONS
        .iter()
        .take_while(|migration| migration.name() != name)
        .copied()
        .collect();
    let migration = *TURSO_MIGRATIONS
        .iter()
        .find(|migration| migration.name() == name)
        .unwrap();
    MigrationRunner::new(before).run(&db).await.unwrap();
    const MESSAGE: &str = "f60b06d8-1a92-4935-bd30-d7a1990f2811";
    const BOUNDARY: &str = "5682dcf0-b018-493f-8adc-54bfd090ea8a";
    let bad_suffix = format!("[\"{MESSAGE}\",\"{BOUNDARY}\"]");
    db.execute_script(
        "INSERT INTO projects(id, workspace_id, name, key, repo_path, created_at, updated_at)
               VALUES('p','default','P','p','/tmp/p',1,1);
             INSERT INTO jobs(id, project_id, status, created_at, updated_at)
               VALUES('j','p','running',1,1);",
    )
    .await
    .unwrap();
    for (id, key, revision, suffix) in [
        (
            "aadb8909-f0bb-4319-86a1-3125f58f0e64",
            "k1",
            1,
            bad_suffix.as_str(),
        ),
        ("other", "k2", 2, bad_suffix.as_str()),
    ] {
        db.execute(
            "INSERT INTO message_replacements
                 (id,job_id,idempotency_key,request_payload,expected_history_revision,send_generation,
                  target_delivery_id,target_revision,captured_turn_id,old_session_id,replacement_payload,
                  cut_event_id,cut_item_ordinal,abandoned_event_ids,continuation,stage,new_session_id,
                  new_turn_id,new_run_id,replacement_event_id,installed_revision,created_at)
                 VALUES (?1,'j',?2,'{}',0,0,'delivery',0,'turn','s','{}',?3,0,?4,'{}','installed',
                         ?2,?2,?2,?2,?5,1)",
            crate::turso::params![id, key, MESSAGE, suffix, revision],
        )
        .await
        .unwrap();
    }
    MigrationRunner::new(vec![migration])
        .run(&db)
        .await
        .unwrap();

    let suffixes = db
        .query_all(
            "SELECT id, abandoned_event_ids FROM message_replacements ORDER BY installed_revision",
            (),
            |row| Ok((row.text(0)?, row.text(1)?)),
        )
        .await
        .unwrap();
    assert_eq!(
        suffixes,
        vec![
            (
                "aadb8909-f0bb-4319-86a1-3125f58f0e64".to_string(),
                format!("[\"{MESSAGE}\"]")
            ),
            ("other".to_string(), bad_suffix.clone()),
        ]
    );
    let refused = db
        .execute(
            "UPDATE message_replacements SET abandoned_event_ids = '[]'
                 WHERE id = 'aadb8909-f0bb-4319-86a1-3125f58f0e64'",
            (),
        )
        .await
        .unwrap_err();
    assert!(
        refused
            .to_string()
            .contains("replacement terminal metadata is immutable"),
        "{refused}"
    );
}

#[tokio::test]
async fn backup_destinations_keep_old_rows_and_the_journal_immutable() {
    let temp = tempfile::tempdir().unwrap();
    let db = LocalDb::open_unsynced_for_test(temp.keep().join("destinations.db"))
        .await
        .unwrap();
    let at = TURSO_MIGRATIONS
        .iter()
        .position(|migration| migration.name() == "backup_destinations")
        .expect("the backup destinations migration is registered");
    MigrationRunner::new(TURSO_MIGRATIONS[..at].to_vec())
        .run(&db)
        .await
        .unwrap();
    let journal = "INSERT INTO storage_settings_events (id, section, act_type, raised, \
         from_descriptor, to_descriptor, verification_level, verification_method, \
         actor_principal_json, appearance_snapshot_json, installation_id, outcome, created_at)";
    db.execute_script(format!(
        "INSERT INTO backup_runs (stream, subject, trigger, started_at, outcome)
               VALUES ('db', 'cairn.db', 'schedule', 1, 'ok');
             {journal} VALUES
               (7, 'backend', NULL, 0, 'local', 'local', 'operator_credential', NULL, '{{}}', '{{}}', 'd', 'applied', 1),
               (8, 'backup', 'storage.backup.reduce', 1, 'a', 'b', 'local_user_verification',
                'device_owner_authentication', '{{}}', '{{}}', 'd', 'applied', 2);"
    ))
    .await
    .unwrap();

    MigrationRunner::new(TURSO_MIGRATIONS[at..].to_vec())
        .run(&db)
        .await
        .unwrap();

    assert_eq!(
        db.query_opt_text("SELECT destination FROM backup_runs", ())
            .await
            .unwrap()
            .as_deref(),
        Some("default")
    );
    assert_eq!(
        db.query_opt_i64(
            "SELECT COUNT(*) FROM storage_settings_events \
             WHERE id IN (7, 8) AND destination_id IS NULL",
            ()
        )
        .await
        .unwrap(),
        Some(2)
    );
    for id in [7, 8] {
        for sql in [
            "UPDATE storage_settings_events SET to_descriptor = 'x' WHERE id = ?1",
            "UPDATE storage_settings_events SET destination_id = 'x' WHERE id = ?1",
            "DELETE FROM storage_settings_events WHERE id = ?1",
        ] {
            assert!(db.execute(sql, (id,)).await.is_err(), "{id}: {sql}");
        }
    }
    assert!(
        db.execute(
            "INSERT INTO storage_settings_events (section, raised, from_descriptor, \
             to_descriptor, verification_level, actor_principal_json, \
             appearance_snapshot_json, installation_id, created_at) \
             VALUES ('destination', 0, 'a', 'b', 'operator_credential', '{}', '{}', 'd', 3)",
            (),
        )
        .await
        .is_err(),
        "a destination row names its destination"
    );
    db.execute(
        "INSERT INTO storage_settings_events (id, section, destination_id, raised, \
         from_descriptor, to_descriptor, verification_level, actor_principal_json, \
         appearance_snapshot_json, installation_id, created_at) \
         VALUES (9, 'destination', 'nas', 0, 'a', 'b', 'operator_credential', '{}', '{}', 'd', 3)",
        (),
    )
    .await
    .unwrap();
    assert!(db
        .execute(
            "UPDATE storage_settings_events SET destination_id = 'x', outcome = 'applied' \
             WHERE id = 9",
            (),
        )
        .await
        .is_err());
    db.execute(
        "UPDATE storage_settings_events SET outcome = 'applied' WHERE id = 9",
        (),
    )
    .await
    .unwrap();
    for sql in [
        "UPDATE storage_settings_events SET outcome = 'aborted' WHERE id = 9",
        "UPDATE storage_settings_events SET destination_id = 'x' WHERE id = 9",
        "DELETE FROM storage_settings_events WHERE id = 9",
    ] {
        assert!(db.execute(sql, ()).await.is_err(), "{sql}");
    }
}
