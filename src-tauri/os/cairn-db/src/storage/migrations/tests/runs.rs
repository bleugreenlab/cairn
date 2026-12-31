use super::*;

#[tokio::test]
async fn preview_failure_log_backfills_legacy_output() {
    let temp = tempdir().unwrap();
    let db = LocalDb::open_unsynced_for_test(temp.path().join("preview-log.db"))
        .await
        .unwrap();
    db.execute_batch("CREATE TABLE previews (id TEXT PRIMARY KEY, failure TEXT)")
        .await
        .unwrap();
    let cases = [
        (
            "envelope",
            "Build failed\n[{\"header\":\"cargo build\",\"body\":\"one\\ntwo\"}]".to_owned(),
        ),
        (
            "plain",
            format!("Vite exited\r\n{}last line", "a".repeat(20_000)),
        ),
        ("invalid", "Build failed\n[{\"header\":".to_owned()),
        ("summary", "Already short".to_owned()),
    ];
    for (id, failure) in cases {
        db.execute("INSERT INTO previews VALUES (?1, ?2)", (id, failure))
            .await
            .unwrap();
    }
    let migration = &TURSO_MIGRATIONS[migration_position("preview_failure_log")];
    db.execute_batch(migration.sql()).await.unwrap();
    let rows = db
        .query_all(
            "SELECT failure, failure_log FROM previews ORDER BY id",
            (),
            |row| Ok((row.text(0)?, row.opt_text(1)?)),
        )
        .await
        .unwrap();
    let section = |index: usize| -> serde_json::Value {
        serde_json::from_str(rows[index].1.as_deref().unwrap()).unwrap()
    };
    assert_eq!(rows[0].0, "Build failed");
    assert_eq!(
        section(0),
        serde_json::json!([{"header": "cargo build", "body": "one\ntwo"}])
    );
    assert_eq!(
        section(1),
        serde_json::json!([{"header": "output", "body": "[{\"header\":"}])
    );
    assert_eq!(rows[2].0, "Vite exited");
    assert_eq!(
        section(2),
        serde_json::json!([{"header": "output", "body": format!("{}last line", "a".repeat(16_375))}])
    );
    assert_eq!(rows[3], ("Already short".to_owned(), None));
}

#[tokio::test]
async fn pending_withdrawal_migration_deduplicates_deterministically() {
    let temp = tempdir().unwrap();
    let db = LocalDb::open_unsynced_for_test(temp.path().join("pending-migration.db"))
        .await
        .unwrap();
    db.execute_script(
        "CREATE TABLE executions(id TEXT PRIMARY KEY, issue_id TEXT, lifecycle TEXT, status TEXT, seq INTEGER);
             CREATE TABLE projects(id TEXT PRIMARY KEY, key TEXT);
             CREATE TABLE threads(id TEXT PRIMARY KEY, project_id TEXT, name TEXT, created_at INTEGER);
             CREATE TABLE recipe_resolutions(execution_id TEXT UNIQUE, project_id TEXT, created_by_kind TEXT, created_by TEXT, created_at INTEGER);
             CREATE TABLE execution_supersessions(id TEXT PRIMARY KEY, issue_id TEXT, superseded_execution_id TEXT, successor_execution_id TEXT, reason TEXT, actor_kind TEXT, actor_ref TEXT, created_at INTEGER);
             CREATE TABLE execution_gates(id TEXT PRIMARY KEY, execution_id TEXT);
             INSERT INTO projects VALUES('p', 'p');
             INSERT INTO threads VALUES('t', 'p', 'owner', 1), ('recreated', 'p', 'missing', 10);
             INSERT INTO executions VALUES
                ('canonical', 'i', 'canonical', 'running', 1),
                ('parallel', 'i', 'parallel', 'held', 99),
                ('a', 'i', 'pending', 'held', 2),
                ('b', 'i', 'pending', 'held', 3),
                ('c', 'i', 'pending', 'held', 3),
                ('d', 'j', 'pending', 'held', NULL),
                ('e', 'j', 'pending', 'held', 0),
                ('solo', 'k', 'pending', 'held', 1),
                ('project-a', NULL, 'pending', 'held', 1),
                ('project-b', NULL, 'pending', 'held', 2);
             INSERT INTO execution_gates VALUES('ga', 'a'), ('gb', 'b'), ('gc', 'c');
             INSERT INTO recipe_resolutions VALUES
                ('a', 'p', 'thread', 'cairn://p/p/owner', 2),
                ('b', 'p', 'agent', 'cairn://p/p/1/1/builder', 2),
                ('c', 'p', 'cli', NULL, 2),
                ('d', 'p', 'thread', 'cairn://p/p/missing', 2);"
    ).await.unwrap();
    db.execute_script(include_str!(
        "../../../../../../turso_migrations/0493_execution_pending_withdrawal.sql"
    ))
    .await
    .unwrap();
    let states = db
        .query_all(
            "SELECT id || ':' || lifecycle FROM executions ORDER BY rowid",
            (),
            |row| row.text(0),
        )
        .await
        .unwrap();
    assert_eq!(
        states,
        [
            "canonical:canonical",
            "parallel:parallel",
            "a:superseded",
            "b:superseded",
            "c:pending",
            "d:superseded",
            "e:pending",
            "solo:pending",
            "project-a:pending",
            "project-b:pending"
        ]
    );
    let audits = db.query_all(
        "SELECT superseded_execution_id || ':' || successor_execution_id || ':' || reason || ':' || actor_kind || ':' || actor_ref FROM execution_supersessions ORDER BY superseded_execution_id",
        (), |row| row.text(0)).await.unwrap();
    assert_eq!(
        audits,
        [
            "a:c:successor_created:system:migration:execution_pending_withdrawal",
            "b:c:successor_created:system:migration:execution_pending_withdrawal",
            "d:e:successor_created:system:migration:execution_pending_withdrawal"
        ]
    );
    assert_eq!(
        db.query_one("SELECT COUNT(*) FROM execution_gates", (), |row| row.i64(0))
            .await
            .unwrap(),
        3
    );
    assert_eq!(db.query_one("SELECT filing_principal_kind || ':' || filing_principal_id FROM executions WHERE id='a'", (), |row| row.text(0)).await.unwrap(), "thread:t");
    assert_eq!(db.query_one("SELECT COUNT(*) FROM executions WHERE id IN ('b','c','d') AND filing_principal_kind IS NULL AND filing_principal_id IS NULL", (), |row| row.i64(0)).await.unwrap(), 3);
    assert!(db.execute_script("INSERT INTO executions(id,issue_id,lifecycle,status,seq) VALUES('duplicate','i','pending','held',4);").await.is_err());
}

#[tokio::test]
async fn resolution_verdict_backfill_reads_the_record_and_not_its_output() {
    let temp = tempdir().unwrap();
    let db = LocalDb::open_unsynced_for_test(temp.path().join("verdict.turso.db"))
        .await
        .unwrap();
    let name = "agent_waits_resolution_verdict";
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
    db.execute_script(
        "INSERT INTO projects(id,workspace_id,name,key,repo_path,created_at,updated_at)
               VALUES('p','default','P','p','/tmp/p',1,1);
             INSERT INTO jobs(id,project_id,status,created_at,updated_at)
               VALUES('j','p','running',1,1);
             INSERT INTO sessions(id,job_id,status,created_at,updated_at)
               VALUES('s','j','open',1,1);
             INSERT INTO runs(id,project_id,job_id,status,session_id,created_at,updated_at)
               VALUES('r','p','j','live','s',1,1);
             INSERT INTO turns(id,session_id,run_id,job_id,sequence,state,start_reason,created_at,updated_at)
               VALUES('t','s','r','j',1,'running','initial',1,1);",
    )
    .await
    .unwrap();
    let released = "Cairn restarted while this batch was running, and exec-a has not reported in the 5 minutes since. Nothing was cancelled: when it does, the batch's result settles `h`, and reaches this job as a notice. Do not re-run it. That handle reads its whole lifecycle.";
    let detached = r#"{"batch":"h","outcome":"detached_for_message"}"#;
    let abandoned = r#"{"error":"e","outcome":"abandoned"}"#;
    let printed = format!(
        "1 of 1 item failed: item 1 exited 1.\n\n{detached}\n{abandoned}\n{released}\nExit code: 1"
    );
    let printed_after_opening = format!("{released}\nExit code: 0");
    let nested = r#"{"rows":[{"outcome":"detached_for_message"}]}"#;
    let cases = [
        (
            "plain",
            "run_batch",
            "resolving",
            "built it",
            Some("finished"),
        ),
        (
            "printed",
            "run_batch",
            "resolving",
            printed.as_str(),
            Some("finished"),
        ),
        (
            "printed-first",
            "run_batch",
            "resolving",
            printed_after_opening.as_str(),
            Some("finished"),
        ),
        ("nested", "run_batch", "resolving", nested, Some("finished")),
        (
            "cancelled",
            "run_batch",
            "resolving",
            "Run cancelled before it finished.",
            Some("it was cancelled"),
        ),
        ("detached", "run_batch", "resolving", detached, None),
        ("abandoned", "run_batch", "resolving", abandoned, None),
        ("released", "run_batch", "resolving", released, None),
        ("resolved", "run_batch", "resolved", "built it", None),
        ("duration", "duration", "resolving", "elapsed", None),
    ];
    for (id, kind, state, text, _) in cases {
        db.execute(
            "INSERT INTO agent_waits(id,job_id,run_id,session_id,predecessor_turn_id,tool_use_id,condition_json,kind,state,resolution_json,created_at)
                 VALUES(?1,'j','r','s','t',?1,'{}',?2,?3,?4,1)",
            (id, kind, state, text),
        )
        .await
        .unwrap();
    }
    MigrationRunner::new(vec![migration])
        .run(&db)
        .await
        .unwrap();
    for (id, _, _, _, expected) in cases {
        let verdict = db
            .query_one(
                "SELECT resolution_verdict FROM agent_waits WHERE id=?1",
                (id.to_string(),),
                |row| row.opt_text(0),
            )
            .await
            .unwrap();
        assert_eq!(verdict.as_deref(), expected, "{id}");
    }
}

#[tokio::test]
async fn write_replay_input_digest_keeps_existing_rows_without_a_digest() {
    let temp = tempdir().unwrap();
    let db = LocalDb::open_unsynced_for_test(temp.path().join("replay-digest.turso.db"))
        .await
        .unwrap();
    let name = "write_replay_input_digest";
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
    db.execute_script(
        "INSERT INTO runs(id, status, created_at, updated_at) VALUES('r','running',1,1);
             INSERT INTO write_replay_ledger(run_id, tool_use_id, report, created_at)
               VALUES('r','settled','{\"applied\":[]}',1),
                     ('r','pending','__cairn_write_resource_pending__',2);
             INSERT INTO write_replay_ledger(run_id, tool_use_id, report, created_at,
                                             owner_token, finalized, claimed_at)
               VALUES('r','owned','{\"applied\":[]}',3,'owner',0,3);",
    )
    .await
    .unwrap();
    MigrationRunner::new(vec![migration])
        .run(&db)
        .await
        .unwrap();
    let rows = db
        .query_all(
            "SELECT tool_use_id, report, finalized, owner_token, input_digest
                 FROM write_replay_ledger ORDER BY created_at",
            (),
            |row| {
                Ok((
                    row.text(0)?,
                    row.text(1)?,
                    row.i64(2)?,
                    row.opt_text(3)?,
                    row.opt_text(4)?,
                ))
            },
        )
        .await
        .unwrap();
    assert_eq!(
        rows,
        vec![
            ("settled".into(), "{\"applied\":[]}".into(), 1, None, None),
            (
                "pending".into(),
                "__cairn_write_resource_pending__".into(),
                1,
                None,
                None
            ),
            (
                "owned".into(),
                "{\"applied\":[]}".into(),
                0,
                Some("owner".into()),
                None
            ),
        ]
    );
}
