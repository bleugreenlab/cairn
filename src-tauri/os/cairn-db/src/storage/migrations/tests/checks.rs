use super::*;

#[tokio::test]
async fn inline_check_request_payloads_move_to_their_slots_before_the_columns_drop() {
    const NAME: &str = "drop_inline_check_request_payloads";
    let temp = tempdir().unwrap();
    let path = temp.path().join("inline-payloads.db");
    let position = TURSO_MIGRATIONS
        .iter()
        .position(|migration| migration.name() == NAME)
        .unwrap();
    let db = LocalDb::open(&path).await.unwrap();
    MigrationRunner::new(TURSO_MIGRATIONS[..position].to_vec())
        .run(&db)
        .await
        .unwrap();
    db.execute_script(
        r#"INSERT INTO workspaces(id,name,created_at,updated_at) VALUES('w','W',1,1);
             INSERT INTO projects(id,workspace_id,name,key,repo_path,created_at,updated_at)
                VALUES('p','w','P','proj','/unused',1,1);
             INSERT INTO check_requests(rowid,id,project_id,suite,consumer,requester_ref,priority,state,
                    accepted_at_ms,state_since_ms,updated_ms,context_json,outcome_json) VALUES
                (3,'manual','p','s','requested','r','review_check','recorded',1,1,1,
                    '{"capture":"c","terminal":"kept"}','{"state":"complete"}'),
                (7,'settled','p','s','write','r','write_check','recorded',1,1,1,
                    '{"write_lane":{"phase":"fixer","transport":[["K","V"]]},"returned":{"results":[1]},"recorded":true,"delivery_refused":"a \"q\"","terminal":null}',NULL),
                (11,'open','p','s','write','r','write_check','running',1,1,1,
                    '{"write_lane":{"phase":"verifier","transport":[["K","V"]]},"recorded":false}',NULL),
                (13,'text','p','s','requested','r','review_check','failed',1,1,1,'not json',NULL),
                (17,'moved','p','s','requested','r','review_check','recorded',1,1,1,'{"stale":1}','{"stale":1}');
             INSERT INTO check_request_payloads(request_id,slot,payload_json) VALUES
                ('moved','context','{"current":1}'),('moved','outcome','{"current":1}');"#,
    )
    .await
    .unwrap();

    MigrationRunner::new(TURSO_MIGRATIONS.to_vec())
        .run(&db)
        .await
        .unwrap();
    drop(db);
    let db = LocalDb::open(&path).await.unwrap();

    assert_eq!(
        db.query_all(
            "SELECT r.rowid || ' ' || r.id || ' ' || p.slot || ' ' || p.payload_json
                   FROM check_requests r JOIN check_request_payloads p ON p.request_id = r.id
                  ORDER BY r.rowid, p.slot",
            (),
            |row| row.text(0),
        )
        .await
        .unwrap(),
        [
            r#"3 manual context {"capture":"c","terminal":"kept"}"#,
            r#"3 manual outcome {"state":"complete"}"#,
            r#"7 settled context {"write_lane":{"phase":"fixer"}}"#,
            r#"7 settled delivery_refused "a \"q\"""#,
            "7 settled recorded true",
            r#"7 settled returned {"results":[1]}"#,
            r#"11 open context {"write_lane":{"phase":"verifier","transport":[["K","V"]]}}"#,
            "11 open recorded false",
            "13 text context not json",
            r#"17 moved context {"current":1}"#,
            r#"17 moved outcome {"current":1}"#,
        ]
    );
    assert_eq!(
        db.query_all(
            "SELECT name FROM pragma_table_info('check_requests')
                  WHERE name IN ('context_json','outcome_json')
                 UNION ALL
                 SELECT name FROM sqlite_schema GROUP BY type, name HAVING count(*) > 1",
            (),
            |row| row.text(0),
        )
        .await
        .unwrap(),
        Vec::<String>::new()
    );
}

#[tokio::test]
async fn misfired_legacy_write_requests_are_deleted_and_their_consumers_cancelled() {
    let temp = tempdir().unwrap();
    let db = LocalDb::open_unsynced_for_test(temp.path().join("legacy-write-misfire.db"))
        .await
        .unwrap();
    db.execute_script(
        r#"CREATE TABLE check_requests(id TEXT PRIMARY KEY, consumer TEXT, requester_ref TEXT, context_json TEXT);
             CREATE TABLE check_lane_adoption_waiters(request_id TEXT, attempt_id TEXT, consumer TEXT, consumer_ref TEXT, state TEXT, evidence TEXT, updated_ms INTEGER);
             INSERT INTO check_requests VALUES
                ('misfired', 'write', 'retired-handle', '{"write_lane":{"phase":"legacy_fixer"}}'),
                ('verifier', 'write', 'live-job', '{"write_lane":{"phase":"verifier"}}'),
                ('requested', 'requested', 'live-job', NULL);
             INSERT INTO check_lane_adoption_waiters VALUES
                ('r', 'a', 'write', 'misfired', 'running', NULL, 5),
                ('r', 'a', 'write', 'retired-handle', 'cancelled', 'branch_retired', 4),
                ('s', 'b', 'write', 'verifier', 'running', NULL, 5);"#,
    )
    .await
    .unwrap();
    for script in [
        include_str!(
            "../../../../../../turso_migrations/0534_retire_misfired_legacy_write_waiters.sql"
        ),
        include_str!(
            "../../../../../../turso_migrations/0535_retire_misfired_legacy_write_requests.sql"
        ),
    ] {
        db.execute_script(script).await.unwrap();
    }
    assert_eq!(
        db.query_all("SELECT id FROM check_requests ORDER BY id", (), |row| row
            .text(0))
            .await
            .unwrap(),
        ["requested", "verifier"]
    );
    assert_eq!(
        db.query_all(
            "SELECT consumer_ref || ':' || state || ':' || COALESCE(evidence, '')
                   FROM check_lane_adoption_waiters ORDER BY consumer_ref",
            (),
            |row| row.text(0),
        )
        .await
        .unwrap(),
        [
            "misfired:cancelled:legacy import misfire: original write consumer retired-handle was already settled; re-filed request retired",
            "retired-handle:cancelled:branch_retired",
            "verifier:running:",
        ]
    );
}

#[tokio::test]
async fn merge_queue_retirement_preserves_incidents_and_retires_requests() {
    let temp = tempdir().unwrap();
    let db = LocalDb::open_unsynced_for_test(temp.path().join("retire-merge-queue.db"))
        .await
        .unwrap();
    let name = "retire_merge_queue";
    let before = TURSO_MIGRATIONS
        .iter()
        .take_while(|m| m.name() != name)
        .copied()
        .collect::<Vec<_>>();
    let target = TURSO_MIGRATIONS
        .iter()
        .find(|m| m.name() == name)
        .copied()
        .expect("retirement migration");
    MigrationRunner::new(before).run(&db).await.unwrap();
    db.execute_script(
        "INSERT INTO projects (id, workspace_id, name, key, repo_path, created_at, updated_at)
             VALUES ('p', 'default', 'P', 'p', '/p', 1, 1);
             INSERT INTO check_requests (id, project_id, suite, consumer, requester_ref, priority, state, accepted_at_ms, state_since_ms, updated_ms, merge_queue_batch_id, merge_queue_lane)
             VALUES ('queue', 'p', 'suite', 'merge_queue', 'queue', 'normal', 'queued', 1, 1, 1, 'batch', 'lane'),
                    ('ordinary', 'p', 'suite', 'requested', 'user', 'normal', 'queued', 1, 1, 1, NULL, NULL);
             INSERT INTO check_requests (id, project_id, suite, consumer, requester_ref, priority, state, accepted_at_ms, state_since_ms, updated_ms, request_id, attempt_id, executor)
             VALUES ('live-queue', 'p', 'suite', 'merge_queue', 'queue', 'normal', 'running', 1, 1, 1, 'request', 'attempt', 'executor'),
                    ('live-ordinary', 'p', 'suite', 'requested', 'user', 'normal', 'running', 1, 1, 1, 'other-request', 'other-attempt', 'other-executor');
             INSERT INTO merge_queue_entries (id, project_id, issue_id, branch, head_sha, authorization_ref, priority, risk_tier, checked_in_at_ms, first_checked_in_at_ms, state, state_since_ms, updated_ms)
             VALUES ('entry', 'p', 'issue', 'branch', 'head', 'authorization', 'normal', 'low', 1, 1, 'queued', 1, 1);
             INSERT INTO merge_queue_batches (id, project_id, pool, purpose, base_sha, state, created_at_ms, state_since_ms, updated_ms)
             VALUES ('batch', 'p', 'h', 'ordinary', 'base', 'queued', 1, 1, 1);
             INSERT INTO merge_queue_batch_members (batch_id, entry_id, project_id, position)
             VALUES ('batch', 'entry', 'p', 0);
             INSERT INTO merge_queue_batch_lanes (batch_id, lane_key, project_id, check_request_id, created_at_ms)
             VALUES ('batch', 'lane', 'p', 'queue', 1);
             INSERT INTO main_incidents (project_id, fingerprint, generation, identity, signature, class, issue_id, created_at)
             VALUES ('p', 'fingerprint', 1, 'identity', 'signature', 'class', 'incident', 1);
             INSERT INTO main_incident_fixes (id, project_id, incident_issue_id, fix_issue_id, stamped_by_json, stamped_at)
             VALUES ('fix', 'p', 'incident', 'fix-issue', '{}', 1);"
    ).await.unwrap();
    MigrationRunner::new(vec![target]).run(&db).await.unwrap();
    assert_eq!(
        query_i64(
            &db,
            "SELECT COUNT(*) FROM sqlite_master WHERE type='table' AND name LIKE 'merge_queue_%'"
        )
        .await
        .unwrap(),
        0
    );
    assert_eq!(query_i64(&db, "SELECT COUNT(*) FROM pragma_table_info('check_requests') WHERE name IN ('merge_queue_batch_id','merge_queue_lane','merge_queue_recovery','merge_queue_isolation')").await.unwrap(), 0);
    assert_eq!(query_i64(&db, "SELECT COUNT(*) FROM check_requests WHERE id='queue' AND state NOT IN ('accepted','queued','granted','running')").await.unwrap(), 1);
    assert_eq!(
        query_i64(
            &db,
            "SELECT COUNT(*) FROM check_requests WHERE id='ordinary' AND state='queued'"
        )
        .await
        .unwrap(),
        1
    );
    assert_eq!(query_i64(&db, "SELECT COUNT(*) FROM check_requests WHERE id='live-queue' AND state='running' AND cancel_requested_by IS NOT NULL AND request_id='request' AND attempt_id='attempt' AND executor='executor'").await.unwrap(), 1);
    assert_eq!(query_i64(&db, "SELECT COUNT(*) FROM check_requests WHERE id='live-ordinary' AND state='running' AND cancel_requested_by IS NULL AND request_id='other-request' AND attempt_id='other-attempt' AND executor='other-executor'").await.unwrap(), 1);
    assert_eq!(query_i64(&db, "SELECT COUNT(*) FROM main_incidents WHERE project_id='p' AND fingerprint='fingerprint' AND generation=1 AND issue_id='incident'").await.unwrap(), 1);
    assert_eq!(query_i64(&db, "SELECT COUNT(*) FROM main_incident_fixes WHERE id='fix' AND incident_issue_id='incident' AND fix_issue_id='fix-issue'").await.unwrap(), 1);
}

#[tokio::test]
async fn memory_kill_migration_retires_only_unsupported_host_inference() {
    let temp = tempdir().unwrap();
    let db = LocalDb::open_unsynced_for_test(temp.path().join("kill-cause.db"))
        .await
        .unwrap();
    let name = "memory_kill_cause";
    let previous = TURSO_MIGRATIONS
        .iter()
        .take_while(|migration| migration.name() != name)
        .copied()
        .collect::<Vec<_>>();
    let target = TURSO_MIGRATIONS
        .iter()
        .find(|migration| migration.name() == name)
        .copied()
        .expect("memory_kill_cause is in the private lineage");
    MigrationRunner::new(previous).run(&db).await.unwrap();
    db.execute_script(
        "INSERT INTO command_resource_profiles
             (identity_version,command_identity,executor_class,os,arch,toolchain_fingerprint,
              sample_count,updated_at_unix_ms,confidence_millis,oom_victim_rss_bytes,
              oom_killed_at_unix_ms,oom_alone_machine_bytes)
             VALUES (1,'identity','device:bbs','linux','x86_64','rust',0,10,0,
                     17495982080,10,66482995200);
             INSERT INTO suite_memory_evidence
             (suite_key,executor_class,os,arch,oom_kill_count,oom_machine_total_bytes,
              updated_at_unix_ms,oom_kill_memory_brake)
             VALUES ('rust-tests','device:bbs','linux','x86_64',1,66482995200,10,1);",
    )
    .await
    .unwrap();
    let applied = MigrationRunner::new(vec![target]).run(&db).await.unwrap();
    assert_eq!(applied.len(), 1, "{applied:?}");
    assert_eq!(
        query_i64(&db, "SELECT COUNT(*) FROM command_resource_profiles WHERE oom_alone_machine_bytes IS NOT NULL").await.unwrap(),
        0
    );
    assert_eq!(
        query_i64(
            &db,
            "SELECT oom_victim_rss_bytes FROM command_resource_profiles"
        )
        .await
        .unwrap(),
        17_495_982_080
    );
    assert_eq!(
        query_i64(
            &db,
            "SELECT oom_killed_at_unix_ms FROM command_resource_profiles"
        )
        .await
        .unwrap(),
        10
    );
    assert_eq!(
        query_i64(&db, "SELECT oom_kill_count FROM suite_memory_evidence")
            .await
            .unwrap(),
        1
    );
    assert_eq!(
        query_i64(
            &db,
            "SELECT COUNT(*) FROM command_resource_profiles WHERE oom_event_json IS NOT NULL"
        )
        .await
        .unwrap(),
        0,
        "lossy legacy aggregates cannot manufacture causal events"
    );
    assert_eq!(
        query_i64(&db, "SELECT COUNT(*) FROM memory_kill_events")
            .await
            .unwrap(),
        0
    );
    let runner = MigrationRunner::new(TURSO_MIGRATIONS.to_vec());
    runner.run(&db).await.unwrap();
    assert!(runner.run(&db).await.unwrap().is_empty());
}
