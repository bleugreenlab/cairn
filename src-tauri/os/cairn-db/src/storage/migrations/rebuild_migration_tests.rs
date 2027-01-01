use super::*;
use crate::storage::{LocalDb, MigrationRunner, RowExt};

async fn text(db: &LocalDb, sql: &str) -> Option<String> {
    db.query_opt_text(sql, ()).await.unwrap()
}

async fn count(db: &LocalDb, sql: &str) -> i64 {
    db.query_opt_i64(sql, ()).await.unwrap().unwrap_or_default()
}

#[tokio::test]
async fn dropping_branch_previews_keeps_published_screenshots() {
    let temp = tempfile::tempdir().unwrap();
    let db = LocalDb::open_unsynced_for_test(temp.path().join("drop-previews.db"))
        .await
        .unwrap();
    let at = TURSO_MIGRATIONS
        .iter()
        .position(|migration| migration.name() == "drop_branch_previews")
        .expect("the drop branch previews migration is registered");
    MigrationRunner::new(TURSO_MIGRATIONS[..at].to_vec())
        .run(&db)
        .await
        .unwrap();
    db.execute_script(
        "INSERT INTO projects(id, workspace_id, name, key, repo_path, created_at, updated_at)
               VALUES ('p', 'default', 'P', 'prj', '/tmp/p', 1, 1);
             INSERT INTO preview_events(id, project_id, branch, kind, source, at)
               VALUES ('e', 'p', 'b', 'started', 'agent', 1);
             INSERT INTO preview_captures(id, project_id, branch, label, image_uri, captured_at, sort_order)
               VALUES ('c', 'p', 'b', 'Card', 'cairn://p/prj/1/images/1', 1, 0);",
    )
    .await
    .unwrap();
    assert_eq!(count(&db, "SELECT COUNT(*) FROM previews").await, 0);

    MigrationRunner::new(TURSO_MIGRATIONS[at..].to_vec())
        .run(&db)
        .await
        .unwrap();

    for gone in ["previews", "preview_events"] {
        assert!(
            db.query_opt_i64(format!("SELECT COUNT(*) FROM {gone}"), ())
                .await
                .is_err(),
            "{gone} is dropped"
        );
    }
    assert_eq!(
        count(
            &db,
            "SELECT COUNT(*) FROM preview_captures WHERE id = 'c' AND label = 'Card'"
        )
        .await,
        1
    );
}

#[tokio::test]
async fn dropping_camps_keeps_posts_and_job_subscriptions() {
    let temp = tempfile::tempdir().unwrap();
    let db = LocalDb::open_unsynced_for_test(temp.keep().join("drop-camps.db"))
        .await
        .unwrap();
    let at = TURSO_MIGRATIONS
        .iter()
        .position(|migration| migration.name() == "drop_camps")
        .expect("the drop camps migration is registered");
    MigrationRunner::new(TURSO_MIGRATIONS[..at].to_vec())
        .run(&db)
        .await
        .unwrap();
    db.execute_script(
        "INSERT INTO projects(id, workspace_id, name, key, repo_path, created_at, updated_at)
               VALUES ('p', 'default', 'P', 'prj', '/tmp/p', 1, 1);
             INSERT INTO threads(id, project_id, name, status, created_at, updated_at)
               VALUES ('ta', 'p', 'alpha', 'active', 1, 1);
             INSERT INTO jobs(id, project_id, status, created_at, updated_at)
               VALUES ('j1', 'p', 'running', 1, 1);
             INSERT INTO camps(id, project_id, slug, title, kind, status, created_at, updated_at)
               VALUES ('cb', 'p', 'base', 'Base camp', 'base', 'active', 1, 1),
                      ('cx', 'p', 'x', 'X', 'camp', 'active', 2, 2);
             INSERT INTO wake_subscriptions(id, source_kind, camp_id, subject_key, subject_json, created_at, updated_at)
               VALUES ('member', 'camp', 'cx', 'ta', '{}', 3, 3);
             INSERT INTO wake_subscriptions(id, job_id, source_kind, source_ref, state, created_by, created_at, updated_at)
               VALUES ('watch', 'j1', 'issue', 'cairn://p/prj/1', 'muted', 'agent', 4, 4);
             INSERT INTO suppressed_wakes(id, subscription_id, job_id, source_kind, created_at, updated_at)
               VALUES ('kept', 'watch', 'j1', 'issue', 5, 5),
                      ('orphan', 'member', 'j1', 'camp', 5, 5);
             INSERT INTO posts(id, project_id, content, author_principal_json, appearance_snapshot_json, created_at, camp_id)
               VALUES (1, 'p', 'to camp x', '{}', '{}', 6, 'cx'),
                      (2, 'p', 'to the project', '{}', '{}', 7, NULL);
             INSERT INTO post_comments(post_id, content, author_principal_json, appearance_snapshot_json)
               VALUES (1, 'on the camp post', '{}', '{}'), (2, 'on the plain post', '{}', '{}');
             INSERT INTO camp_read_cursors(reader, camp_id, seen_through_post_id, seen_at)
               VALUES ('operator', 'cx', 1, 8);
             INSERT INTO delivery_receipts(id, fact_key, recipient_kind, recipient_id, project_id, fact_row_id, level, reasons_json, state, created_at, updated_at)
               VALUES ('queued', 'fact_log:camp_notice:1', 'thread', 'ta', 'p', 1, 'passive',
                       '[{\"kind\":\"camp\",\"camp\":\"cb\",\"level\":\"passive\"}]', 'queued', 1, 1),
                      ('history', 'fact_log:camp_notice:2', 'thread', 'ta', 'p', 2, 'passive',
                       '[{\"kind\":\"camp\",\"camp\":\"cb\",\"level\":\"passive\"}]', 'delivered', 1, 1);",
    )
    .await
    .unwrap();

    MigrationRunner::new(TURSO_MIGRATIONS[at..].to_vec())
        .run(&db)
        .await
        .unwrap();

    for gone in ["camps", "camp_read_cursors"] {
        assert!(
            db.query_opt_i64(format!("SELECT COUNT(*) FROM {gone}"), ())
                .await
                .is_err(),
            "{gone} is dropped"
        );
    }
    assert!(db
        .query_opt_text("SELECT camp_id FROM posts", ())
        .await
        .is_err());
    let posts = db
        .query_all(
            "SELECT id, project_id, content FROM posts ORDER BY id",
            (),
            |row| Ok((row.i64(0)?, row.text(1)?, row.text(2)?)),
        )
        .await
        .unwrap();
    assert_eq!(
        posts,
        [
            (1, "p".to_string(), "to camp x".to_string()),
            (2, "p".to_string(), "to the project".to_string())
        ],
        "a camp post stays an ordinary project post"
    );
    assert_eq!(count(&db, "SELECT COUNT(*) FROM post_comments").await, 2);
    assert_eq!(
        count(&db, "SELECT COUNT(*) FROM wake_subscriptions").await,
        1,
        "only the job's subscription is left"
    );
    assert_eq!(
        text(
            &db,
            "SELECT subscription_id FROM suppressed_wakes WHERE id = 'kept'"
        )
        .await
        .as_deref(),
        Some("watch")
    );
    assert_eq!(
        text(
            &db,
            "SELECT subscription_id FROM suppressed_wakes WHERE id = 'orphan'"
        )
        .await,
        None
    );
    assert!(
        db.execute(
            "INSERT INTO wake_subscriptions(id, source_kind, created_at, updated_at)
                 VALUES ('ownerless', 'fact', 1, 1)",
            (),
        )
        .await
        .is_err(),
        "every subscription belongs to a job"
    );
    assert_eq!(
        text(
            &db,
            "SELECT reasons_json FROM delivery_receipts WHERE id = 'queued'"
        )
        .await
        .as_deref(),
        Some(r#"[{"kind":"project","camp":"cb","level":"passive"}]"#)
    );
    assert!(text(
        &db,
        "SELECT reasons_json FROM delivery_receipts WHERE id = 'history'"
    )
    .await
    .unwrap()
    .contains("\"kind\":\"camp\""));
    let violations = db
        .query_all("PRAGMA foreign_key_check", (), |row| row.text(0))
        .await
        .unwrap();
    assert!(violations.is_empty(), "{violations:?}");
}

#[tokio::test]
async fn thread_address_aliases_folds_migrated_numbers_and_keeps_threads() {
    let temp = tempfile::tempdir().unwrap();
    let db = LocalDb::open_unsynced_for_test(temp.path().join("aliases.turso.db"))
        .await
        .unwrap();
    let name = "thread_address_aliases";
    let before: Vec<_> = TURSO_MIGRATIONS
        .iter()
        .take_while(|migration| migration.name() != name)
        .copied()
        .collect();
    let target = *TURSO_MIGRATIONS
        .iter()
        .find(|migration| migration.name() == name)
        .expect("thread_address_aliases is in the private lineage");
    MigrationRunner::new(before).run(&db).await.unwrap();
    db.execute_script(
        "INSERT INTO projects(id, workspace_id, name, key, repo_path, created_at, updated_at)
               VALUES('p','default','P','p','/tmp/p',1,1);
             INSERT INTO threads(id, project_id, name, migrated_from_number, hierarchy_revision, created_at, updated_at)
               VALUES('t-general','p','general',3404,0,5,5), ('t-harness','p','harness',NULL,3,1,1);
             INSERT INTO threads(id, project_id, name, parent_thread_id, created_at, updated_at)
               VALUES('c-probe','p','probe','t-harness',2,2);
             INSERT INTO issues(id, project_id, number, title, parent_thread_id, created_at, updated_at)
               VALUES('i1','p',1,'Owned','t-general',1,1);",
    )
    .await
    .unwrap();

    MigrationRunner::new(vec![target]).run(&db).await.unwrap();

    for (sql, expected) in [
        (
            "SELECT COUNT(*) FROM thread_address_aliases
                  WHERE project_id = 'p' AND parent_thread_id IS NULL AND name = '3404'
                    AND thread_id = 't-general' AND kind = 'migrated_number' AND created_at = 5",
            1,
        ),
        ("SELECT COUNT(*) FROM thread_address_aliases", 1),
        (
            "SELECT COUNT(*) FROM threads WHERE id = 'c-probe' AND parent_thread_id = 't-harness'",
            1,
        ),
        (
            "SELECT hierarchy_revision FROM threads WHERE id = 't-harness'",
            3,
        ),
        (
            "SELECT COUNT(*) FROM issues i JOIN threads t ON t.id = i.parent_thread_id",
            1,
        ),
    ] {
        assert_eq!(count(&db, sql).await, expected, "{sql}");
    }
    assert!(db
        .query_opt_i64("SELECT migrated_from_number FROM threads LIMIT 1", ())
        .await
        .is_err());
    assert!(db
        .execute_script(
            "INSERT INTO threads(id, project_id, name, created_at, updated_at)
                   VALUES('t-dup','p','general',9,9);"
        )
        .await
        .is_err());
    assert!(db
        .execute_script(
            "INSERT INTO thread_address_aliases(project_id, name, thread_id, kind, created_at)
                   VALUES('p','3404','t-harness','renamed',9);"
        )
        .await
        .is_err());
}

#[tokio::test]
async fn drop_thread_db_grants_discards_legacy_rows_without_changing_authority() {
    let temp = tempfile::tempdir().unwrap();
    let db = LocalDb::open_unsynced_for_test(temp.path().join("thread-db-grants.turso.db"))
        .await
        .unwrap();
    let mut migrations = TURSO_MIGRATIONS.iter().copied();
    let mut before = Vec::new();
    let target = loop {
        let migration = migrations
            .next()
            .expect("drop_thread_db_grants is in the lineage");
        if migration.name() == "drop_thread_db_grants" {
            break migration;
        }
        before.push(migration);
    };
    MigrationRunner::new(before).run(&db).await.unwrap();
    db.execute_script(
        r#"INSERT INTO projects(id, workspace_id, name, key, repo_path, created_at, updated_at)
                 VALUES('p','default','P','p','/tmp/p',1,1);
               INSERT INTO threads(id, project_id, name, created_at, updated_at)
                 VALUES('t','p','owner',1,1);
               INSERT INTO issues(id, project_id, number, title, parent_thread_id, created_at, updated_at)
                 VALUES('i','p',1,'Child','t',1,1);
               INSERT INTO thread_db_grants(id, project_id, thread_id, issue_id, tables_json, granted_by, granted_at, revoked_at)
                 VALUES('legacy-live','p','t','i','["journal"]','t',1,NULL),
                       ('legacy-revoked','p','t','i','["journal"]','t',1,2);
               INSERT INTO authority_grants(id, scope_key, place_kind, action, scope_json,
                   constraints_json, principal_json, audience_json, workspace_id, lifetime_kind,
                   provenance_json, created_at, label)
                 VALUES('existing','k','settings','write','{}','{}','{}','{}','default','standing','{}',1,'Existing grant');"#,
    )
    .await
    .unwrap();
    assert_eq!(count(&db, "SELECT COUNT(*) FROM thread_db_grants").await, 2);
    let authority = "SELECT COUNT(*) FROM authority_grants
                          WHERE id = 'existing' AND scope_key = 'k' AND place_kind = 'settings'
                            AND action = 'write' AND scope_json = '{}' AND constraints_json = '{}'
                            AND principal_json = '{}' AND audience_json = '{}'
                            AND workspace_id = 'default' AND lifetime_kind = 'standing'
                            AND lifetime_anchor IS NULL AND provenance_json = '{}' AND created_at = 1
                            AND expires_at IS NULL AND consumed_at IS NULL AND revoked_at IS NULL
                            AND revoked_by IS NULL AND label = 'Existing grant'
                            AND actor_principal_json IS NULL AND appearance_snapshot_json IS NULL
                            AND holder_key IS NULL AND widening_json IS NULL AND issuer_thread_id IS NULL
                            AND lapsed_at IS NULL AND ended_reason IS NULL
                            AND ended_by_principal_json IS NULL AND ended_by_appearance_json IS NULL";
    assert_eq!(count(&db, authority).await, 1);

    MigrationRunner::new(vec![target]).run(&db).await.unwrap();

    assert_eq!(
        count(
            &db,
            "SELECT COUNT(*) FROM sqlite_schema WHERE tbl_name = 'thread_db_grants'"
        )
        .await,
        0
    );
    assert_eq!(count(&db, "SELECT COUNT(*) FROM authority_grants").await, 1);
    assert_eq!(count(&db, authority).await, 1);
}

#[tokio::test]
async fn child_threads_rebuild_keeps_threads_and_their_referencing_rows() {
    let temp = tempfile::tempdir().unwrap();
    let db = LocalDb::open_unsynced_for_test(temp.path().join("child-threads.turso.db"))
        .await
        .unwrap();
    let name = "child_threads";
    let before: Vec<_> = TURSO_MIGRATIONS
        .iter()
        .take_while(|migration| migration.name() != name)
        .copied()
        .collect();
    let target = *TURSO_MIGRATIONS
        .iter()
        .find(|migration| migration.name() == name)
        .expect("child_threads is in the private lineage");
    MigrationRunner::new(before).run(&db).await.unwrap();
    db.execute_script(
        "INSERT INTO projects(id, workspace_id, name, key, repo_path, created_at, updated_at)
               VALUES('p','default','P','p','/tmp/p',1,1);
             INSERT INTO threads(id, project_id, name, created_at, updated_at)
               VALUES('t-exec','p','execution',1,1), ('t-harness','p','harness',1,1);
             INSERT INTO issues(id, project_id, number, title, parent_thread_id, created_at, updated_at)
               VALUES('i1','p',1,'Owned','t-exec',1,1), ('i2','p',2,'Owned too','t-harness',1,1);
             INSERT INTO thread_db_grants(id, project_id, thread_id, issue_id, tables_json, granted_by, granted_at)
               VALUES('g1','p','t-exec','i2','[\"journal\"]','t-exec',1);
             INSERT INTO metrics(id, project_id, name, owner_thread_id, owner_name, source_kind,
                                 created_by, created_at_ms, updated_at_ms)
               VALUES(1,'p','latency.p95','t-harness','harness','push','t-harness',1,1);",
    )
    .await
    .unwrap();

    MigrationRunner::new(vec![target]).run(&db).await.unwrap();

    assert_eq!(
        count(
            &db,
            "SELECT COUNT(*) FROM threads WHERE id IN ('t-exec','t-harness')
                   AND parent_thread_id IS NULL AND hierarchy_revision = 0"
        )
        .await,
        2
    );
    for (sql, expected) in [
        (
            "SELECT COUNT(*) FROM issues i JOIN threads t ON t.id = i.parent_thread_id",
            2,
        ),
        (
            "SELECT COUNT(*) FROM thread_db_grants g JOIN threads t ON t.id = g.thread_id
                  WHERE g.id = 'g1' AND t.name = 'execution'",
            1,
        ),
        (
            "SELECT COUNT(*) FROM metrics m JOIN threads t ON t.id = m.owner_thread_id
                  WHERE m.id = 1 AND t.name = 'harness'",
            1,
        ),
    ] {
        assert_eq!(count(&db, sql).await, expected, "{sql}");
    }

    assert!(db
        .execute_script(
            "INSERT INTO threads(id, project_id, name, created_at, updated_at)
                   VALUES('t-dup','p','execution',2,2);"
        )
        .await
        .is_err());
    db.execute_script(
        "INSERT INTO threads(id, project_id, name, parent_thread_id, created_at, updated_at)
               VALUES('c-exec','p','execution','t-exec',2,2), ('c-harness','p','execution','t-harness',2,2);",
    )
    .await
    .unwrap();
    assert!(db
        .execute_script(
            "INSERT INTO threads(id, project_id, name, parent_thread_id, created_at, updated_at)
                   VALUES('c-dup','p','execution','t-exec',3,3);"
        )
        .await
        .is_err());
}

#[tokio::test]
async fn operator_act_migration_preserves_ceremony_receipts() {
    let temp = tempfile::tempdir().unwrap();
    let db = LocalDb::open_unsynced_for_test(temp.path().join("ceremonies.turso.db"))
        .await
        .unwrap();
    let name = "operator_act_ceremonies";
    let before = TURSO_MIGRATIONS
        .iter()
        .take_while(|migration| migration.name() != name)
        .copied()
        .collect::<Vec<_>>();
    let target = TURSO_MIGRATIONS
        .iter()
        .find(|migration| migration.name() == name)
        .copied()
        .expect("operator act migration");
    MigrationRunner::new(before).run(&db).await.unwrap();

    let request = format!("skc_{}", "1".repeat(32));
    let secret = format!("skc_{}", "2".repeat(32));
    db.execute_script(format!(
        "INSERT INTO security_key_ceremonies
                (id,installation_id,credential_scope,purpose,client_data_hash,context_json,
                 state,created_at_ms,expires_at_ms,settled_at_ms)
             VALUES
                ('{request}','install','desktop','operator_request',zeroblob(32),'{{}}','consumed',1,100,2),
                ('{secret}','install','desktop','secret_store',zeroblob(32),'{{}}','consumed',1,100,2);
             INSERT INTO security_key_proofs
                (ceremony_id,attempt_id,authorization_event_id,key_id,algorithm,protocol,
                 user_verified,sign_count,coverage_json,client_data_hash,authenticator_data,
                 signature,verified_at_ms)
             VALUES ('{request}','attempt','event','key','ed25519','ctap2',
                     0,42,'{{}}',zeroblob(32),zeroblob(37),x'00',2);
             INSERT INTO security_key_effect_claims
                (ceremony_id,act,key_id,algorithm,protocol,user_verified,sign_count,
                 coverage_json,client_data_hash,authenticator_data,signature,claimed_at_ms,outcome)
             VALUES ('{secret}','reset','key','ed25519','ctap2',0,43,
                     '{{}}',zeroblob(32),zeroblob(37),x'00',2,'claimed');"
    )).await.unwrap();

    MigrationRunner::new(vec![target]).run(&db).await.unwrap();

    assert_eq!(
        db.query_opt_i64(
            "SELECT p.sign_count FROM security_key_proofs p
                 JOIN security_key_ceremonies c ON c.id=p.ceremony_id WHERE c.state='consumed'",
            (),
        )
        .await
        .unwrap(),
        Some(42)
    );
    assert_eq!(
        db.query_opt_i64(
            "SELECT p.sign_count FROM security_key_effect_claims p
                 JOIN security_key_ceremonies c ON c.id=p.ceremony_id WHERE c.state='consumed'",
            (),
        )
        .await
        .unwrap(),
        Some(43)
    );

    let act = format!("skc_{}", "3".repeat(32));
    db.execute_script(format!(
        "INSERT INTO security_key_ceremonies
                (id,installation_id,credential_scope,purpose,client_data_hash,context_json,
                 state,created_at_ms,expires_at_ms)
             VALUES ('{act}','install','desktop','operator_act',zeroblob(32),'{{}}','open',20,100);"
    ))
    .await
    .unwrap();
    assert_eq!(
        count(&db, "SELECT COUNT(*) FROM security_key_ceremonies").await,
        3
    );
}

async fn search_read_values(db: &LocalDb) -> Vec<(String, Option<String>)> {
    let columns = db
        .query_all("PRAGMA table_info(search_reads)", (), |row| row.text(1))
        .await
        .unwrap();
    let mut values = Vec::new();
    for column in columns {
        let value = text(
            db,
            &format!(
                "SELECT CAST({column} AS TEXT) FROM search_reads
                 WHERE id = 1 AND {column} IS NOT NULL"
            ),
        )
        .await;
        values.push((column, value));
    }
    values
}

#[tokio::test]
async fn search_refusal_reasons_rebuild_keeps_searches_and_their_outbound_calls() {
    let temp = tempfile::tempdir().unwrap();
    let db = LocalDb::open_unsynced_for_test(temp.path().join("search-reads.turso.db"))
        .await
        .unwrap();
    let name = "search_refusal_reasons";
    let before: Vec<_> = TURSO_MIGRATIONS
        .iter()
        .take_while(|migration| migration.name() != name)
        .copied()
        .collect();
    let target = *TURSO_MIGRATIONS
        .iter()
        .find(|migration| migration.name() == name)
        .expect("search_refusal_reasons is in the private lineage");
    MigrationRunner::new(before).run(&db).await.unwrap();
    db.execute_script(
        "INSERT INTO search_reads(id, created_at, scope_kind, mode, lexical_ms, embed_wait_ms,
               embed_ms, vector_load_ms, scan_ms, resolve_ms, fuse_ms, total_ms, cold,
               background_in_flight, decline, hits, caller, run_id, job_id, project_id, scope_uri,
               query, query_key, filters, stored, rereads, last_reread_at, query_vector,
               vector_model, vector_dims, web, web_refusal, web_hits, web_ms, redirected_from,
               carrier, batch_size, revision, matched_files, scope_ms, section_ms)
             VALUES (1, 102, 'project', 'lexical', 105, 106, 107, 108, 109, 110, 111, 112, 1, 0,
               'decline', 116, 'caller', 'run', 'job', 'project-id', 'scope-uri', 'query', 'key',
               'filters', 125, 126, 127, x'766563', 'model', 130, 'refused', 'length', 133, 134,
               'redirect', 'search', 137, 'revision', 139, 140, 141);
             INSERT INTO outbound_calls(id, created_at, principal, initiation, slot, provider,
               credential_ref, outcome, duration_ms, search_read_id)
             VALUES (7, 1, 'p', 'explicit', 'web-search', 'fixture', 'api-key', 'ok', 1, 1);",
    )
    .await
    .unwrap();
    let insert = |id: i64, reason: &str| {
        format!(
            "INSERT INTO search_reads(id, created_at, scope_kind, mode, total_ms, cold,
               background_in_flight, hits, web, web_refusal)
             VALUES ({id}, 1, 'project', 'lexical', 1, 0, 0, 0, 'refused', '{reason}');"
        )
    };
    let original = search_read_values(&db).await;
    for (column, value) in &original {
        assert!(value.is_some(), "the fixture sets {column}");
    }
    assert!(db
        .execute_script(insert(2, "project_config_unavailable"))
        .await
        .is_err());

    MigrationRunner::new(vec![target]).run(&db).await.unwrap();

    assert_eq!(search_read_values(&db).await, original);
    assert_eq!(
        count(
            &db,
            "SELECT search_read_id FROM outbound_calls WHERE id = 7"
        )
        .await,
        1
    );
    db.execute_script(insert(2, "project_config_unavailable"))
        .await
        .unwrap();
    assert!(db.execute_script(insert(3, "bogus")).await.is_err());
    for index in [
        "idx_search_reads_created",
        "idx_search_reads_job",
        "idx_search_reads_project",
    ] {
        assert_eq!(
            count(
                &db,
                &format!(
                    "SELECT COUNT(*) FROM sqlite_master WHERE type = 'index' AND name = '{index}'"
                )
            )
            .await,
            1,
            "{index} exists"
        );
    }
}

#[tokio::test]
async fn operator_messages_rebuild_keeps_every_outbound_row() {
    let temp = tempfile::tempdir().unwrap();
    let db = LocalDb::open_unsynced_for_test(temp.path().join("operator-messages.turso.db"))
        .await
        .unwrap();
    let name = "operator_messages";
    let before = TURSO_MIGRATIONS
        .iter()
        .take_while(|migration| migration.name() != name)
        .copied()
        .collect::<Vec<_>>();
    let target = TURSO_MIGRATIONS
        .iter()
        .find(|migration| migration.name() == name)
        .copied()
        .expect("operator_messages is in the private lineage");
    MigrationRunner::new(before).run(&db).await.unwrap();

    let kinds = ["question", "permission", "review", "route", "message"];
    let statuses = [
        "pending",
        "sent",
        "cleanup_pending",
        "resolved",
        "failed",
        "expired",
    ];
    let mut script = String::new();
    let mut expected = Vec::new();
    for (k, kind) in kinds.iter().enumerate() {
        for (s, status) in statuses.iter().enumerate() {
            let n = k * statuses.len() + s;
            let row = format!(
                "o{n}|imessage|{kind}|ref-{n}|imessage:+1555|job-{k}|text {n}|text|{{\"n\":{n}}}|{status}|g{n}|c{n}|{n}|{sent}|{resolved}|err {n}|{s}|{next}|{last}",
                sent = 100 + n,
                resolved = 200 + n,
                next = 300 + n,
                last = 400 + n,
            );
            script.push_str(&format!(
                "INSERT INTO channel_outbound(id, channel, kind, binding_ref, conversation, job_id,
                       rendered_text, rendering, options_json, status, provider_guid, caption_guid,
                       created_at, sent_at, resolved_at, last_error, attempts, next_attempt_at, last_attempt_at)
                     VALUES ('o{n}', 'imessage', '{kind}', 'ref-{n}', 'imessage:+1555', 'job-{k}',
                       'text {n}', 'text', '{{\"n\":{n}}}', '{status}', 'g{n}', 'c{n}',
                       {n}, {sent}, {resolved}, 'err {n}', {s}, {next}, {last});\n",
                sent = 100 + n,
                resolved = 200 + n,
                next = 300 + n,
                last = 400 + n,
            ));
            expected.push(row);
        }
    }
    db.execute_script(&script).await.unwrap();

    MigrationRunner::new(vec![target]).run(&db).await.unwrap();

    let survived = db
        .query_all(
            "SELECT id || '|' || channel || '|' || kind || '|' || binding_ref || '|' ||
                        conversation || '|' || job_id || '|' || rendered_text || '|' || rendering
                        || '|' || options_json || '|' || status || '|' || provider_guid || '|' ||
                        caption_guid || '|' || created_at || '|' || sent_at || '|' || resolved_at
                        || '|' || last_error || '|' || attempts || '|' || next_attempt_at || '|' ||
                        last_attempt_at
                   FROM channel_outbound ORDER BY created_at",
            (),
            |row| row.text(0),
        )
        .await
        .unwrap();
    assert_eq!(survived, expected);
    assert_eq!(
        count(
            &db,
            "SELECT COUNT(*) FROM channel_outbound WHERE read_at IS NOT NULL"
        )
        .await,
        0
    );

    db.execute_script(
        "INSERT INTO channel_outbound(id, channel, kind, binding_ref, conversation, rendered_text,
               rendering, status, created_at)
             VALUES ('op', 'imessage', 'operator', 'operator:m1', 'imessage:+1555', 'hi', 'text',
               'pending', 999);",
    )
    .await
    .unwrap();
    assert!(db
        .execute_script(
            "INSERT INTO channel_outbound(id, channel, kind, binding_ref, conversation,
                   rendered_text, rendering, status, created_at)
                 VALUES ('bogus', 'imessage', 'bogus', 'b', 'imessage:+1555', 'x', 'text',
                   'pending', 1);",
        )
        .await
        .is_err());

    for index in [
        "idx_channel_outbound_status_created",
        "idx_channel_outbound_provider_guid",
        "idx_channel_outbound_caption_guid",
        "idx_channel_outbound_conversation",
        "operator_messages_project",
        "operator_messages_sender",
        "operator_messages_headline",
        "operator_messages_waiting",
    ] {
        assert_eq!(
            count(
                &db,
                &format!(
                    "SELECT COUNT(*) FROM sqlite_master WHERE type = 'index' AND name = '{index}'"
                )
            )
            .await,
            1,
            "{index} exists"
        );
    }
}

#[tokio::test]
async fn decision_feedback_preserves_seeded_ambient_labels_and_cursor() {
    let temp = tempfile::tempdir().unwrap();
    let db = LocalDb::open_unsynced_for_test(temp.path().join("decision-feedback.turso.db"))
        .await
        .unwrap();
    let name = "route_decision_feedback";
    let before = TURSO_MIGRATIONS
        .iter()
        .take_while(|migration| migration.name() != name)
        .copied()
        .collect::<Vec<_>>();
    let target = TURSO_MIGRATIONS
        .iter()
        .find(|migration| migration.name() == name)
        .copied()
        .expect("feedback migration");
    MigrationRunner::new(before).run(&db).await.unwrap();
    db.execute_script(
        "INSERT INTO ambient_routing_feedback
             (id,project_key,event_id,recipient_thread,outcome,pick,probability,measured_by,revision,picks_json,addresses_from,verdict,reroute_to,note,labelled_by,first_labelled_at,labelled_at,engaged,engaged_by,engagement_checked_at,event_at,swept_at)
             VALUES (41,'cairn',7,'cairn://p/cairn/devops','admitted','devops',0.9,'native','rev','[]','firings','reroute','cairn://p/cairn/docs','note','operator',10,20,1,'cairn://p/cairn/docs',30,1,2),
                    (42,'cairn',8,NULL,'below_threshold',NULL,NULL,NULL,NULL,NULL,'none',NULL,NULL,NULL,NULL,NULL,NULL,0,NULL,31,3,4);
             INSERT INTO ambient_routing_feedback_cursor VALUES (1,99);"
    ).await.unwrap();
    MigrationRunner::new(vec![target]).run(&db).await.unwrap();
    let row = super::super::route_feedback::get(&db, 41)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        (
            row.route_id.as_str(),
            row.decision_node.as_str(),
            row.question.as_str(),
            row.source.as_str()
        ),
        ("ambient-channel", "pick", "thread", "channel_message")
    );
    assert_eq!(
        (
            row.event_id,
            row.probability,
            row.first_labelled_at,
            row.labelled_at,
            row.engaged,
            row.engagement_checked_at
        ),
        (7, Some(0.9), Some(10), Some(20), Some(true), Some(30))
    );
    assert_eq!(
        (
            row.verdict.as_deref(),
            row.note.as_deref(),
            row.revision.as_deref(),
            row.reroute_to.as_deref(),
            row.labelled_by.as_deref()
        ),
        (
            Some("reroute"),
            Some("note"),
            Some("rev"),
            Some("cairn://p/cairn/docs"),
            Some("operator")
        )
    );
    let refused = super::super::route_feedback::get(&db, 42)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(refused.question_text, None);
    assert_eq!(refused.recipient_thread, None);
    assert_eq!(refused.outcome, "below_threshold");
    assert_eq!(
        super::super::route_feedback::sweep_cursor(&db)
            .await
            .unwrap(),
        99
    );
    assert_eq!(count(&db,"SELECT COUNT(*) FROM sqlite_master WHERE name IN ('ambient_routing_feedback','ambient_routing_feedback_cursor')").await,0);
}

#[tokio::test]
async fn retiring_channel_following_drops_follows_and_keeps_every_inbound_row() {
    let temp = tempfile::tempdir().unwrap();
    let db = LocalDb::open_unsynced_for_test(temp.path().join("retire-following.turso.db"))
        .await
        .unwrap();
    let name = "retire_channel_following";
    let before = TURSO_MIGRATIONS
        .iter()
        .take_while(|migration| migration.name() != name)
        .copied()
        .collect::<Vec<_>>();
    let target = TURSO_MIGRATIONS
        .iter()
        .find(|migration| migration.name() == name)
        .copied()
        .expect("retire_channel_following is in the private lineage");
    MigrationRunner::new(before).run(&db).await.unwrap();

    db.execute_script(
        "INSERT INTO channel_conversation_binding(provider, conversation, target_uri,
               binding_kind, message_classes, followed_at, cursor_rowid, suppressed_updates,
               selected_at)
             VALUES ('imessage', 'imessage:legacy', 'cairn://p/cairn/1', 'follow', 7, 100, 42, 3, 150),
                    ('imessage', 'imessage:legacy', 'cairn://p/cairn/2', 'follow', 7, 110, 0, 0, NULL),
                    ('discord', 'discord:g/c1', 'cairn://p/cairn/general', 'structural', 15, 200, 0, 0, NULL),
                    ('discord', 'discord:g/c2', 'cairn://p/cairn', 'ambient', 8, 300, 0, 0, NULL);
             INSERT INTO channel_inbound(id, channel, provider_guid, sender, text, received_at,
               acknowledged_at, rejection_reason, conversation, target_uri, binding_kind,
               addressed_by, message_guid)
             VALUES ('i1', 'imessage', 'g1', '+1555', 'via follow', 10, 11, NULL,
                       'imessage:+1555', 'cairn://p/cairn/1', 'follow', NULL, 'm1'),
                    ('i2', 'discord', 'g2', 'u1', 'structural', 20, NULL, NULL,
                       'discord:g/c1', 'cairn://p/cairn/general', 'structural', NULL, NULL),
                    ('i3', 'discord', 'g3', 'u1', 'ambient', 30, 31, NULL,
                       'discord:g/c2', 'cairn://p/cairn/general', 'ambient', '@general', 'm3'),
                    ('i4', 'discord', 'g4', 'u2', 'unbound', 40, NULL, 'unbound_conversation',
                       'discord:g/c3', NULL, 'none', NULL, NULL),
                    ('i5', 'imessage', NULL, '+1555', 'legacy', 50, NULL, NULL,
                       NULL, NULL, NULL, NULL, NULL);",
    )
    .await
    .unwrap();

    MigrationRunner::new(vec![target]).run(&db).await.unwrap();

    let bindings = db
        .query_all(
            "SELECT provider || '|' || conversation || '|' || target_uri || '|' ||
                        binding_kind || '|' || message_classes || '|' || bound_at
                   FROM channel_conversation_binding ORDER BY bound_at",
            (),
            |row| row.text(0),
        )
        .await
        .unwrap();
    assert_eq!(
        bindings,
        [
            "discord|discord:g/c1|cairn://p/cairn/general|structural|15|200",
            "discord|discord:g/c2|cairn://p/cairn|ambient|8|300",
        ]
    );

    let inbound = db
        .query_all(
            "SELECT id || '|' || channel || '|' || COALESCE(provider_guid, '-') || '|' ||
                        sender || '|' || text || '|' || received_at || '|' ||
                        COALESCE(acknowledged_at, '-') || '|' || COALESCE(rejection_reason, '-')
                        || '|' || COALESCE(conversation, '-') || '|' || COALESCE(target_uri, '-')
                        || '|' || COALESCE(binding_kind, '-') || '|' || COALESCE(addressed_by, '-')
                        || '|' || COALESCE(message_guid, '-')
                   FROM channel_inbound ORDER BY received_at",
            (),
            |row| row.text(0),
        )
        .await
        .unwrap();
    assert_eq!(
        inbound,
        [
            "i1|imessage|g1|+1555|via follow|10|11|-|imessage:+1555|cairn://p/cairn/1|none|-|m1",
            "i2|discord|g2|u1|structural|20|-|-|discord:g/c1|cairn://p/cairn/general|structural|-|-",
            "i3|discord|g3|u1|ambient|30|31|-|discord:g/c2|cairn://p/cairn/general|ambient|@general|m3",
            "i4|discord|g4|u2|unbound|40|-|unbound_conversation|discord:g/c3|-|none|-|-",
            "i5|imessage|-|+1555|legacy|50|-|-|-|-|-|-|-",
        ]
    );

    db.execute_script(
        "INSERT INTO channel_inbound(id, channel, sender, text, received_at, rejection_reason,
               conversation, binding_kind)
             VALUES ('i6', 'imessage', '+1555', 'nowhere', 60, 'no_default_thread',
               'imessage:+1555', 'none');",
    )
    .await
    .unwrap();
    for refused in [
        "INSERT INTO channel_inbound(id, channel, sender, text, received_at, binding_kind)
             VALUES ('i7', 'imessage', '+1555', 'x', 70, 'follow');",
        "INSERT INTO channel_conversation_binding(provider, conversation, target_uri,
               binding_kind, message_classes, bound_at)
             VALUES ('imessage', 'imessage:legacy', 'cairn://p/cairn/3', 'follow', 7, 400);",
        "INSERT INTO channel_conversation_binding(provider, conversation, target_uri,
               binding_kind, message_classes, bound_at)
             VALUES ('discord', 'discord:g/c4', 'cairn://p/cairn', 'ambient', 7, 400);",
    ] {
        assert!(db.execute_script(refused).await.is_err(), "{refused}");
    }

    let index_count = |index: &str| {
        format!("SELECT COUNT(*) FROM sqlite_master WHERE type = 'index' AND name = '{index}'")
    };
    assert_eq!(
        count(&db, &index_count("channel_conversation_binding_focus")).await,
        0
    );
    for index in [
        "channel_conversation_binding_structural",
        "channel_conversation_binding_ambient",
        "idx_channel_binding_target",
        "idx_channel_inbound_received",
        "idx_channel_inbound_target",
        "idx_channel_inbound_conversation",
    ] {
        assert_eq!(count(&db, &index_count(index)).await, 1, "{index} exists");
    }
}

#[tokio::test]
async fn queue_placement_retirement_conserves_pushes_and_retires_pending_legacy_bundles() {
    let temp = tempfile::tempdir().unwrap();
    let db = LocalDb::open_unsynced_for_test(temp.path().join("placement-retire.turso.db"))
        .await
        .unwrap();
    let name = "queue_placement_retirement";
    let before = TURSO_MIGRATIONS
        .iter()
        .take_while(|migration| migration.name() != name)
        .copied()
        .collect::<Vec<_>>();
    let target = TURSO_MIGRATIONS
        .iter()
        .find(|migration| migration.name() == name)
        .copied()
        .expect("queue_placement_retirement is in the private lineage");
    MigrationRunner::new(before).run(&db).await.unwrap();

    const S_PEND: &str =
        r#"{"text":"A: queued 1","placements":[{"issue":"cairn://p/prj/1","position":1}]}"#;
    const S_DELIV: &str =
        r#"{"text":"B: queued 2","placements":[{"issue":"cairn://p/prj/2","position":2}]}"#;
    const L_PEND: &str = r#"{"text":"C: queued 3"}"#;
    const L_DELIV: &str = r#"{"text":"D: queued 4"}"#;
    db.execute_script(format!(
        "INSERT INTO projects(id, workspace_id, name, key, repo_path, created_at, updated_at)
               VALUES ('p', 'default', 'P', 'prj', '/tmp/p', 1, 1);
             INSERT INTO jobs(id, project_id, status, created_at, updated_at)
               VALUES ('j1', 'p', 'running', 1, 1), ('j2', 'p', 'running', 1, 1);
             INSERT INTO branch_conflict_episodes(id, project_id, branch, source_head, base_head,
               paths_json, delivery, message_key, reason, created_at)
               VALUES ('e1', 'p', 'b', 'h1', 'h0', '[]', 'queued', 'conflict-episode:e1', 'waiting', 1);
             INSERT INTO attention_pushes(id, recipient, content_ref, wake, boundary, \"key\",
               created_at, delivered_event_id, fingerprint, retired_at, retirement_reason, generation)
             VALUES ('s-pend', 'j1', '{S_PEND}', 'passive', 'turn', 'queue-placement:thread:t1', 10, NULL, 'fp-s', NULL, NULL, 3),
                    ('s-deliv', 'j1', '{S_DELIV}', 'passive', 'turn', 'queue-placement:thread:t2', 11, 'ev-s', 'fp-sd', NULL, NULL, 2),
                    ('l-pend', 'j2', '{L_PEND}', 'passive', 'turn', 'queue-placement:thread:t1', 12, NULL, 'fp-l', NULL, NULL, 5),
                    ('l-deliv', 'j2', '{L_DELIV}', 'passive', 'turn', 'queue-placement:thread:t2', 13, 'ev-l', 'fp-ld', NULL, NULL, 4),
                    ('r-old', 'j1', 'cairn://p/prj/3', 'wake', 'event', 'review:cairn://p/prj/3', 14, NULL, NULL, 77, 'review_resolved', 1),
                    ('c-conf', 'j1', 'cairn://p/prj/b', 'wake', 'event', 'direct:reconcile:conflict-episode:e1', 15, NULL, NULL, NULL, NULL, 1),
                    ('u-pend', 'j2', 'not json', 'passive', 'turn', 'queue-placement:thread:t3', 16, NULL, 'fp-u', NULL, NULL, 1);"
    ))
    .await
    .unwrap();
    assert!(
        db.execute_script(
            "UPDATE attention_pushes SET retired_at = 1, retirement_reason = 'queue_placement_settled'
                 WHERE id = 's-pend';"
        )
        .await
        .is_err(),
        "the reason is new with this migration"
    );
    let indexes = "SELECT name FROM sqlite_master WHERE type = 'index'
                         AND name LIKE 'idx_attention_pushes_%' ORDER BY name";
    let indexes_before = db.query_all(indexes, (), |row| row.text(0)).await.unwrap();
    let migrated_from = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_secs() as i64;

    MigrationRunner::new(vec![target]).run(&db).await.unwrap();

    let survived = db
        .query_all(
            "SELECT id || '|' || recipient || '|' || content_ref || '|' || wake || '|' ||
                        boundary || '|' || \"key\" || '|' || created_at || '|' ||
                        COALESCE(delivered_event_id, '-') || '|' || COALESCE(fingerprint, '-')
                        || '|' || COALESCE(retirement_reason, '-') || '|' || generation
                   FROM attention_pushes ORDER BY created_at",
            (),
            |row| row.text(0),
        )
        .await
        .unwrap();
    assert_eq!(
        survived,
        [
            format!("s-pend|j1|{S_PEND}|passive|turn|queue-placement:thread:t1|10|-|fp-s|-|3"),
            format!("s-deliv|j1|{S_DELIV}|passive|turn|queue-placement:thread:t2|11|ev-s|fp-sd|-|2"),
            format!("l-pend|j2|{L_PEND}|passive|turn|queue-placement:thread:t1|12|-|-|queue_placement_settled|5"),
            format!("l-deliv|j2|{L_DELIV}|passive|turn|queue-placement:thread:t2|13|ev-l|fp-ld|-|4"),
            "r-old|j1|cairn://p/prj/3|wake|event|review:cairn://p/prj/3|14|-|-|review_resolved|1".to_string(),
            "c-conf|j1|cairn://p/prj/b|wake|event|direct:reconcile:conflict-episode:e1|15|-|-|-|1".to_string(),
            "u-pend|j2|not json|passive|turn|queue-placement:thread:t3|16|-|fp-u|-|1".to_string(),
        ]
    );
    let retired = db
        .query_all(
            format!(
                "SELECT id || '|' || CASE WHEN retired_at >= {migrated_from} THEN 'now' ELSE retired_at END
                       FROM attention_pushes WHERE retired_at IS NOT NULL ORDER BY id"
            ),
            (),
            |row| row.text(0),
        )
        .await
        .unwrap();
    assert_eq!(retired, ["l-pend|now", "r-old|77"]);

    assert_eq!(
        db.query_all(indexes, (), |row| row.text(0)).await.unwrap(),
        indexes_before
    );
    assert_eq!(
        indexes_before,
        [
            "idx_attention_pushes_delivered_event",
            "idx_attention_pushes_key",
            "idx_attention_pushes_recipient",
            "idx_attention_pushes_supersede",
        ]
    );
    for (index, column, value, ids) in [
        ("delivered_event", "delivered_event_id", "ev-l", "l-deliv"),
        (
            "key",
            "\"key\"",
            "queue-placement:thread:t1",
            "l-pend,s-pend",
        ),
        ("recipient", "recipient", "j2", "l-deliv,l-pend,u-pend"),
    ] {
        let found = db
            .query_all(
                format!(
                    "SELECT id FROM attention_pushes INDEXED BY idx_attention_pushes_{index}
                          WHERE {column} = '{value}' ORDER BY id"
                ),
                (),
                |row| row.text(0),
            )
            .await
            .unwrap();
        assert_eq!(found.join(","), ids, "idx_attention_pushes_{index}");
    }
    let push = |id: &str, recipient: &str, key: &str| {
        format!(
            "INSERT INTO attention_pushes(id, recipient, content_ref, wake, boundary, \"key\", created_at)
                 VALUES ('{id}', '{recipient}', 'x', 'passive', 'turn', '{key}', 20);"
        )
    };
    assert!(
        db.execute_script(push("dup", "j1", "queue-placement:thread:t1"))
            .await
            .is_err(),
        "the pending structured push still holds its supersession slot"
    );
    db.execute_script(push("republish", "j2", "queue-placement:thread:t1"))
        .await
        .unwrap();

    db.execute_script(
        "UPDATE attention_pushes SET retired_at = 30, retirement_reason = 'queue_placement_settled'
             WHERE id = 's-pend';",
    )
    .await
    .unwrap();
    for refused in [
        "UPDATE attention_pushes SET retired_at = 30, retirement_reason = 'bogus' WHERE id = 'u-pend';",
        "UPDATE attention_pushes SET retirement_reason = 'queue_placement_settled' WHERE id = 'u-pend';",
    ] {
        assert!(db.execute_script(refused).await.is_err(), "{refused}");
    }

    assert_eq!(
        count(
            &db,
            "SELECT COUNT(*) FROM sqlite_master WHERE type = 'trigger'
                   AND name = 'branch_conflict_episode_consumed' AND tbl_name = 'attention_pushes'"
        )
        .await,
        1
    );
    db.execute_script(
        "UPDATE attention_pushes SET delivered_event_id = 'ev-c' WHERE id = 'c-conf';",
    )
    .await
    .unwrap();
    assert_eq!(
        text(
            &db,
            "SELECT delivery || '|' || COALESCE(reason, '-') FROM branch_conflict_episodes WHERE id = 'e1'"
        )
        .await
        .as_deref(),
        Some("delivered|-")
    );
}

#[tokio::test]
async fn queue_placements_plain_rowid_conserves_placements_and_leaves_sqlite_sequence() {
    let temp = tempfile::tempdir().unwrap();
    let db = LocalDb::open_unsynced_for_test(temp.path().join("placement-rowid.turso.db"))
        .await
        .unwrap();
    let name = "queue_placements_plain_rowid";
    let before = TURSO_MIGRATIONS
        .iter()
        .take_while(|migration| migration.name() != name)
        .copied()
        .collect::<Vec<_>>();
    let target = TURSO_MIGRATIONS
        .iter()
        .find(|migration| migration.name() == name)
        .copied()
        .expect("queue_placements_plain_rowid is in the private lineage");
    MigrationRunner::new(before).run(&db).await.unwrap();

    db.execute_script(
        "INSERT INTO queue_placements(sequence, id, project_id, owner_key, execution_id,
               membership_id, job_id, generation, status, context_version, scorer, scorer_version,
               reason, application_key, applied_at, created_at, payload, terminal_at, archive_hash)
             VALUES (3, 'p-applied', 'prj', 'thread:t', 'e1', 'm1', 'j1', 2, 'applied', 'v2',
                     'pairwise', 1, 'Ranked by pairwise v1', 'j1:e1', 40, 30, '{\"rank\":2}', NULL, NULL),
                    (7, 'p-archived', 'prj', 'thread:t', 'e1', 'm0', 'j0', 1, 'applied', 'v1',
                     'demand', 1, 'demand', 'demand:e1', 20, 10, '{}', 50, 'hash-1'),
                    (12, 'p-provisional', 'prj', 'thread:t', 'e2', 'm2', 'j2', 0, 'provisional', '',
                     'pairwise', 1, '', NULL, NULL, 60, '{\"forecast\":{}}', NULL, NULL);
             INSERT INTO queue_placements(id) VALUES ('p-defaults');",
    )
    .await
    .unwrap();
    let sequenced = "SELECT COUNT(*) FROM sqlite_sequence WHERE name = 'queue_placements'";
    assert_eq!(count(&db, sequenced).await, 1, "AUTOINCREMENT before");

    let rows = "SELECT json_array(sequence, id, project_id, owner_key, execution_id,
                      membership_id, job_id, generation, status, context_version, scorer,
                      scorer_version, reason, application_key, applied_at, created_at, payload,
                      terminal_at, archive_hash)
                      FROM queue_placements ORDER BY sequence";
    let columns = "SELECT json_array(cid, name, type, \"notnull\", dflt_value, pk)
                         FROM pragma_table_info('queue_placements') ORDER BY cid";
    let indexes = "SELECT name || '|' || COALESCE(sql, '-') FROM sqlite_master
                         WHERE type = 'index' AND tbl_name = 'queue_placements' ORDER BY name";
    let triggers = "SELECT COUNT(*) FROM sqlite_master
                          WHERE type = 'trigger' AND tbl_name = 'queue_placements'";
    let all = |sql: &'static str| {
        let db = &db;
        async move { db.query_all(sql, (), |row| row.text(0)).await.unwrap() }
    };
    let (rows_before, columns_before, indexes_before) =
        (all(rows).await, all(columns).await, all(indexes).await);
    assert_eq!(rows_before.len(), 4);
    assert_eq!(count(&db, triggers).await, 0);

    MigrationRunner::new(vec![target]).run(&db).await.unwrap();

    assert_eq!(
        all(rows).await,
        rows_before,
        "every row and sequence survives"
    );
    assert_eq!(all(columns).await, columns_before, "same columns");
    assert_eq!(all(indexes).await, indexes_before, "same indexes");
    assert_eq!(count(&db, triggers).await, 0);
    assert_eq!(
        indexes_before
            .iter()
            .filter(|index| index.starts_with("idx_"))
            .count(),
        7,
        "{indexes_before:?}"
    );
    let table_sql = text(
        &db,
        "SELECT sql FROM sqlite_master WHERE type = 'table' AND name = 'queue_placements'",
    )
    .await
    .unwrap();
    assert!(
        !table_sql.to_uppercase().contains("AUTOINCREMENT"),
        "{table_sql}"
    );
    assert_eq!(
        count(&db, sequenced).await,
        0,
        "the rebuild leaves no counter"
    );

    for duplicate in [
        "INSERT INTO queue_placements(id) VALUES ('p-applied')",
        "INSERT INTO queue_placements(id, application_key) VALUES ('p-dup-key', 'j1:e1')",
    ] {
        assert!(db.execute_script(duplicate).await.is_err(), "{duplicate}");
    }
    db.execute_script(
        "INSERT INTO queue_placements(id) VALUES ('p-new');
             INSERT OR IGNORE INTO queue_placements(id) VALUES ('p-new');",
    )
    .await
    .unwrap();
    assert_eq!(
        count(
            &db,
            "SELECT (SELECT sequence FROM queue_placements WHERE id = 'p-new')
                      > (SELECT MAX(sequence) FROM queue_placements WHERE id <> 'p-new')"
        )
        .await,
        1,
        "a new placement sorts after every surviving one"
    );
    assert_eq!(count(&db, sequenced).await, 0, "inserts take no counter");
    for (index, sql, ids) in [
        (
            "job",
            "WHERE job_id = 'j1' AND status = 'applied'",
            "p-applied",
        ),
        (
            "membership",
            "WHERE execution_id = 'e1'",
            "p-applied,p-archived",
        ),
        (
            "archive",
            "WHERE terminal_at IS NULL AND archive_hash IS NULL AND id LIKE 'p-%'",
            "p-applied,p-defaults,p-new,p-provisional",
        ),
    ] {
        let found = db
            .query_all(
                format!(
                    "SELECT id FROM queue_placements INDEXED BY idx_queue_placements_{index}
                           {sql} ORDER BY id"
                ),
                (),
                |row| row.text(0),
            )
            .await
            .unwrap();
        assert_eq!(found.join(","), ids, "idx_queue_placements_{index}");
    }
}
