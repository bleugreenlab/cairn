use super::*;

#[tokio::test]
async fn queued_answer_authorship_backfills_only_prompt_rows() {
    let temp = tempdir().unwrap();
    let db = LocalDb::open_unsynced_for_test(temp.path().join("queued-answer-authorship.turso.db"))
        .await
        .unwrap();
    let name = "queued_answer_authorship";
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
        "INSERT INTO projects(id, workspace_id, name, key, repo_path, created_at, updated_at)
               VALUES('p','default','P','p','/tmp/p',1,1);
             INSERT INTO jobs(id, project_id, status, created_at, updated_at)
               VALUES('j','p','running',1,1);
             INSERT INTO runs(id, job_id, project_id, status, created_at, updated_at)
               VALUES('r','j','p','live',1,1);
             INSERT INTO prompts(id,run_id,job_id,questions,response,created_at,answered_at,
                                 resolution_id,resolution_surface,resolution_actor)
               VALUES('answer','r','j','[]','stored answer',1,2,
                      'resolution','resource_patch','cairn://p/p/execution'),
                     ('unknown','r','j','[]','legacy answer',1,2,NULL,NULL,NULL);
             INSERT INTO queued_messages(id,job_id,content,delivery,created_at,delivered_at)
               VALUES('operator','j','typed words','queue',1,NULL),
                     ('answer','j','answer text','steer',2,NULL),
                     ('unknown','j','old answer text','steer',2,3);",
    )
    .await
    .unwrap();
    MigrationRunner::new(vec![migration])
        .run(&db)
        .await
        .unwrap();
    let rows = db
        .query_all(
            "SELECT id, kind, resolution, delivered_at FROM queued_messages ORDER BY id",
            (),
            |row| {
                Ok((
                    row.text(0)?,
                    row.text(1)?,
                    row.opt_text(2)?,
                    row.opt_i64(3)?,
                ))
            },
        )
        .await
        .unwrap();
    assert_eq!(rows[1].0, "operator");
    assert_eq!(rows[1].1, "operator");
    assert!(rows[1].2.is_none());
    assert_eq!(rows[0].1, "question_answer");
    let receipt: crate::models::ResolutionReceipt =
        serde_json::from_str(rows[0].2.as_ref().unwrap()).unwrap();
    assert_eq!(receipt.id.as_deref(), Some("resolution"));
    assert_eq!(receipt.surface, "resource_patch");
    assert_eq!(receipt.actor.as_deref(), Some("cairn://p/p/execution"));
    assert_eq!(receipt.resolved_at, 2000);
    assert_eq!(rows[2].1, "question_answer");
    let legacy: crate::models::ResolutionReceipt =
        serde_json::from_str(rows[2].2.as_ref().unwrap()).unwrap();
    assert_eq!(legacy.surface, "legacy_unknown");
    assert!(
        legacy.actor.is_none(),
        "unknown authorship must stay unknown"
    );
    assert_eq!(rows[2].3, Some(3), "delivery stamps survive the migration");
}

#[tokio::test]
async fn message_recipients_backfill_moves_each_direct_s_recipient_off_messages() {
    let temp = tempdir().unwrap();
    let db = LocalDb::open_unsynced_for_test(temp.path().join("message-recipients.turso.db"))
        .await
        .unwrap();
    let name = "message_recipients";
    let before = TURSO_MIGRATIONS
        .iter()
        .take_while(|migration| migration.name() != name)
        .copied()
        .collect::<Vec<_>>();
    let migration = TURSO_MIGRATIONS
        .iter()
        .find(|migration| migration.name() == name)
        .copied()
        .expect("the migration is in the private lineage");
    MigrationRunner::new(before).run(&db).await.unwrap();
    db.execute_script(
        "
            INSERT INTO projects(id, workspace_id, name, key, repo_path, created_at, updated_at)
              VALUES('p','default','P','p','/tmp/p',1,1);
            INSERT INTO jobs(id, project_id, status, created_at, updated_at)
              VALUES('j','p','running',1,1);
            INSERT INTO runs(id, job_id, project_id, status, created_at, updated_at)
              VALUES('r','j','p','live',1,1);
            INSERT INTO messages(id, channel_type, sender_name, recipient_run_id, content, created_at)
              VALUES('live','direct','a','r','to a live run',10),
                    ('orphan','direct','a','gone','to a deleted run',11),
                    ('unaddressed','direct','a',NULL,'to nobody',12),
                    ('channel','issue','a',NULL,'not a direct',13);
            ",
    )
    .await
    .unwrap();

    MigrationRunner::new(vec![migration])
        .run(&db)
        .await
        .unwrap();

    assert_eq!(
        query_text(
            &db,
            "SELECT group_concat(message_id || ':' || position || ':' || COALESCE(recipient_job_id, '-')
                        || ':' || COALESCE(recipient_run_id, '-') || ':' || created_at
                        || ':' || COALESCE(wake, '-'), ' ')
                   FROM (SELECT * FROM message_recipients ORDER BY message_id)"
        )
        .await
        .unwrap(),
        "live:0:j:r:10:- orphan:0:-:gone:11:-",
        "a live run maps to its job, a gone run keeps its id, and no other row is written"
    );
    db.execute(
        "INSERT OR IGNORE INTO message_recipients
               (message_id, position, recipient_job_id, recipient_run_id, created_at)
             VALUES('live', 0, 'j', 'r', 10)",
        (),
    )
    .await
    .unwrap();
    assert_eq!(
        query_i64(&db, "SELECT COUNT(*) FROM message_recipients")
            .await
            .unwrap(),
        2
    );
    assert_eq!(
        query_i64(
            &db,
            "SELECT COUNT(*) FROM sqlite_master
                  WHERE type = 'table' AND name = 'messages' AND sql LIKE '%recipient_run_id%'"
        )
        .await
        .unwrap(),
        0,
        "the column is gone"
    );
    assert_eq!(
        query_i64(
            &db,
            "SELECT COUNT(*) FROM sqlite_master WHERE type = 'trigger' AND tbl_name = 'messages'"
        )
        .await
        .unwrap(),
        3,
        "the search triggers survive"
    );
    assert_eq!(
        query_i64(
            &db,
            "SELECT COUNT(*) FROM sqlite_master WHERE type = 'index' AND name IN
                   ('idx_messages_channel', 'idx_messages_created_at', 'idx_messages_channel_created',
                    'idx_messages_channel_seq', 'idx_messages_sender', 'idx_message_recipients_job')"
        )
        .await
        .unwrap(),
        6
    );
    assert_eq!(
        query_i64(
            &db,
            "SELECT COUNT(*) FROM sqlite_master WHERE name = 'idx_messages_recipient'"
        )
        .await
        .unwrap(),
        0
    );
    assert_eq!(
        query_i64(&db, "SELECT COUNT(*) FROM messages")
            .await
            .unwrap(),
        4,
        "every message survives"
    );
}

#[tokio::test]
async fn address_numbers_backfill_in_creation_order_and_are_never_reused() {
    let temp = tempdir().unwrap();
    let db = LocalDb::open_unsynced_for_test(temp.path().join("address-numbers.turso.db"))
        .await
        .unwrap();
    let named = |name: &str| {
        TURSO_MIGRATIONS
            .iter()
            .find(|migration| migration.name() == name)
            .copied()
            .expect("the migration is in the private lineage")
    };
    let (shared, private) = (named("address_numbers"), named("operator_address_numbers"));
    let before = TURSO_MIGRATIONS
        .iter()
        .take_while(|migration| migration.name() != "address_numbers")
        .copied()
        .collect::<Vec<_>>();
    MigrationRunner::new(before).run(&db).await.unwrap();
    db.execute_script(
        "
            INSERT INTO projects(id, workspace_id, name, key, repo_path, created_at, updated_at)
              VALUES('p','default','P','p','/tmp/p',1,1), ('q','default','Q','q','/tmp/q',1,1);
            INSERT INTO check_requests(id, project_id, suite, consumer, requester_ref, priority, state,
                                       accepted_at_ms, state_since_ms, updated_ms)
              VALUES('c','p','s','requested','operator','review_check','recorded',30,30,30),
                    ('a','p','s','requested','operator','review_check','recorded',10,10,10),
                    ('z','q','s','requested','operator','review_check','recorded',5,5,5),
                    ('b','p','s','requested','operator','review_check','recorded',20,20,20);
            INSERT INTO check_result_observations(id,project_id,commit_sha,tree_hash,check_name,input_hash,
                   environment_fingerprint,exit_code,verdict,complete,reusable,parser_version,
                   result_schema_version,ran_at,duration_ms,cadence,output_tail)
              VALUES('o2','p','c','t','rust','i2','env',0,'passed',1,1,1,1,2,1,'manual','ok'),
                    ('o1','p','c','t','rust','i1','env',0,'passed',1,1,1,1,1,1,'manual','ok');
            INSERT INTO messages(id, channel_type, sender_name, content, created_at)
              VALUES('m2','project','a','second',2), ('m1','project','a','first',1);
            INSERT INTO run_batch_requests(request_id, job_id, run_id, project_id, received_ms)
              VALUES('r2','j','run','p',2), ('r3','k','run','p',0), ('r1','j','run','p',1);
            INSERT INTO operator_messages(id, project_id, sender_home, sender_job_id, via, content, created_at)
              VALUES('om2','p','h','j','app','second',2), ('om1','p','h','j','app','first',1);
            INSERT INTO request_cohorts(id, workspace_id, kind, state, created_at, updated_at)
              VALUES('cohort','default','rebuild','open',1,1);
            INSERT INTO requests(id, workspace_id, kind, target_identity, cohort_id, state, created_at, updated_at)
              VALUES('q2','default','rebuild','t','cohort','declined',2,2),
                    ('q1','default','rebuild','t','cohort','open',1,1);
            ",
    )
    .await
    .unwrap();

    MigrationRunner::new(vec![shared, private])
        .run(&db)
        .await
        .unwrap();

    for (sql, expected) in [
        (
            "SELECT group_concat(id || ':' || number, ' ') FROM (SELECT * FROM check_requests ORDER BY id)",
            "a:1 b:2 c:3 z:1",
        ),
        (
            "SELECT group_concat(id || ':' || number, ' ') FROM (SELECT * FROM check_result_observations ORDER BY id)",
            "o1:1 o2:2",
        ),
        (
            "SELECT group_concat(id || ':' || number, ' ') FROM (SELECT * FROM messages ORDER BY id)",
            "m1:1 m2:2",
        ),
        (
            "SELECT group_concat(request_id || ':' || number, ' ') FROM (SELECT * FROM run_batch_requests ORDER BY request_id)",
            "r1:1 r2:2 r3:1",
        ),
        (
            "SELECT group_concat(id || ':' || number, ' ') FROM (SELECT * FROM operator_messages ORDER BY id)",
            "om1:1 om2:2",
        ),
        (
            "SELECT group_concat(id || ':' || number, ' ') FROM (SELECT * FROM requests ORDER BY id)",
            "q1:1 q2:2",
        ),
    ] {
        assert_eq!(query_text(&db, sql).await.unwrap(), expected, "{sql}");
    }

    db.execute_script(
        "
            INSERT INTO check_requests(id, project_id, suite, consumer, requester_ref, priority, state,
                                       accepted_at_ms, state_since_ms, updated_ms)
              VALUES('d','p','s','requested','operator','review_check','recorded',40,40,40);
            DELETE FROM check_requests WHERE id = 'd';
            INSERT INTO check_requests(id, project_id, suite, consumer, requester_ref, priority, state,
                                       accepted_at_ms, state_since_ms, updated_ms)
              VALUES('e','p','s','requested','operator','review_check','recorded',50,50,50);
            INSERT INTO check_result_observations(id,project_id,commit_sha,tree_hash,check_name,input_hash,
                   environment_fingerprint,exit_code,verdict,complete,reusable,parser_version,
                   result_schema_version,ran_at,duration_ms,cadence,output_tail)
              VALUES('oq','q','c','t','rust','iq','env',0,'passed',1,1,1,1,3,1,'manual','ok');
            INSERT INTO messages(id, channel_type, sender_name, content, created_at)
              VALUES('m3','project','a','third',3);
            INSERT INTO run_batch_requests(request_id, job_id, run_id, project_id, received_ms)
              VALUES('rn','n','run','p',3);
            INSERT INTO operator_messages(id, project_id, sender_home, sender_job_id, via, content, created_at)
              VALUES('om3','p','h','j','app','third',3);
            INSERT INTO requests(id, workspace_id, kind, target_identity, cohort_id, state, created_at, updated_at)
              VALUES('q3','default','rebuild','t','cohort','open',3,3);
            ",
    )
    .await
    .unwrap();
    for (sql, expected) in [
        ("SELECT number FROM check_requests WHERE id = 'e'", 5),
        (
            "SELECT number FROM check_result_observations WHERE id = 'oq'",
            1,
        ),
        ("SELECT number FROM messages WHERE id = 'm3'", 3),
        (
            "SELECT number FROM run_batch_requests WHERE request_id = 'rn'",
            1,
        ),
        ("SELECT number FROM operator_messages WHERE id = 'om3'", 3),
        ("SELECT number FROM requests WHERE id = 'q3'", 3),
    ] {
        assert_eq!(query_i64(&db, sql).await.unwrap(), expected, "{sql}");
    }

    assert!(db
        .execute(
            "UPDATE check_result_observations SET output_tail = 'x' WHERE id = 'o1'",
            ()
        )
        .await
        .is_err());
    assert!(db
        .execute("UPDATE requests SET updated_at = 9 WHERE id = 'q2'", ())
        .await
        .is_err());

    db.execute_script(
        "
            INSERT INTO run_batch_requests(request_id, job_id, run_id, project_id, received_ms, number)
              VALUES('r5','j','run','p',5,2);
            INSERT INTO run_batch_requests(request_id, job_id, run_id, project_id, received_ms, number)
              VALUES('r4','j','run','p',4,2);
            INSERT INTO messages(id, channel_type, sender_name, content, created_at, number)
              VALUES('m4','project','a','fourth',4,3);
            ",
    )
    .await
    .unwrap();
    let repair = TURSO_MIGRATIONS
        .iter()
        .filter(|migration| migration.name().ends_with("address_numbers_policy_safe"))
        .copied()
        .collect::<Vec<_>>();
    assert_eq!(repair.len(), 2);
    MigrationRunner::new(repair).run(&db).await.unwrap();
    db.execute_script(
        "
            INSERT OR IGNORE INTO run_batch_requests(request_id, job_id, run_id, project_id, received_ms)
              VALUES('r6','j','run','p',6);
            INSERT OR IGNORE INTO messages(id, channel_type, sender_name, content, created_at)
              VALUES('m5','project','a','fifth',5);
            INSERT OR IGNORE INTO operator_messages(id, project_id, sender_home, sender_job_id, via, content, created_at)
              VALUES('om4','p','h','j','app','fourth',4);
            ",
    )
    .await
    .unwrap();
    for (sql, expected) in [
        (
            "SELECT group_concat(request_id || ':' || number, ' ') FROM (SELECT * FROM run_batch_requests WHERE job_id = 'j' ORDER BY request_id)",
            "r1:1 r2:2 r4:3 r5:4 r6:5",
        ),
        (
            "SELECT group_concat(id || ':' || number, ' ') FROM (SELECT * FROM messages WHERE id IN ('m3','m4','m5') ORDER BY id)",
            "m3:3 m4:4 m5:5",
        ),
        (
            "SELECT group_concat(id || ':' || number, ' ') FROM (SELECT * FROM operator_messages WHERE id IN ('om3','om4') ORDER BY id)",
            "om3:3 om4:4",
        ),
        (
            "SELECT group_concat(kind || ':' || last, ' ') FROM (SELECT * FROM address_counters WHERE scope IN ('j', '') AND kind IN ('run_batch','message') ORDER BY kind)",
            "message:5 run_batch:5",
        ),
    ] {
        assert_eq!(query_text(&db, sql).await.unwrap(), expected, "{sql}");
    }

    db.execute_script(
        "
            INSERT INTO check_requests(id, project_id, suite, consumer, requester_ref, priority, state,
                                       accepted_at_ms, state_since_ms, updated_ms, number)
              VALUES('f','p','s','requested','operator','review_check','recorded',60,60,60,5);
            INSERT INTO check_result_observations(id,project_id,commit_sha,tree_hash,check_name,input_hash,
                   environment_fingerprint,exit_code,verdict,complete,reusable,parser_version,
                   result_schema_version,ran_at,duration_ms,cadence,output_tail,number)
              VALUES('o3','p','c','t','rust','i3','env',0,'passed',1,1,1,1,9,1,'manual','ok',2);
            INSERT INTO run_batch_requests(request_id, job_id, run_id, project_id, received_ms, number)
              VALUES('r7','j','run','p',7,5);
            INSERT INTO messages(id, channel_type, sender_name, content, created_at, number)
              VALUES('m6','project','a','sixth',6,5);
            ",
    )
    .await
    .unwrap();
    let unique = TURSO_MIGRATIONS
        .iter()
        .filter(|migration| migration.name() == "address_numbers_unique")
        .copied()
        .collect::<Vec<_>>();
    assert_eq!(unique.len(), 1);
    MigrationRunner::new(unique).run(&db).await.unwrap();
    for (sql, expected) in [
        (
            "SELECT group_concat(id || ':' || number, ' ') FROM (SELECT * FROM check_requests WHERE id IN ('e','f') ORDER BY id)",
            "e:5 f:6",
        ),
        (
            "SELECT group_concat(id || ':' || number, ' ') FROM (SELECT * FROM check_result_observations WHERE project_id = 'p' ORDER BY id)",
            "o1:1 o2:2 o3:3",
        ),
        (
            "SELECT group_concat(request_id || ':' || number, ' ') FROM (SELECT * FROM run_batch_requests WHERE request_id IN ('r6','r7') ORDER BY request_id)",
            "r6:5 r7:6",
        ),
        (
            "SELECT group_concat(id || ':' || number, ' ') FROM (SELECT * FROM messages WHERE id IN ('m5','m6') ORDER BY id)",
            "m5:5 m6:6",
        ),
    ] {
        assert_eq!(query_text(&db, sql).await.unwrap(), expected, "{sql}");
    }
    db.execute(
        "INSERT INTO check_result_observations(id,project_id,commit_sha,tree_hash,check_name,input_hash,
                   environment_fingerprint,exit_code,verdict,complete,reusable,parser_version,
                   result_schema_version,ran_at,duration_ms,cadence,output_tail)
              VALUES('o4','p','c','t','rust','i4','env',0,'passed',1,1,1,1,10,1,'manual','ok')",
        (),
    )
    .await
    .unwrap();
    assert_eq!(
        query_i64(
            &db,
            "SELECT number FROM check_result_observations WHERE id = 'o4'"
        )
        .await
        .unwrap(),
        4
    );
    assert!(db
        .execute(
            "INSERT INTO messages(id, channel_type, sender_name, content, created_at, number)
                 VALUES('m7','project','a','seventh',7,6)",
            ()
        )
        .await
        .is_err());
}

#[tokio::test]
async fn pin_backfill_separates_pin_outcomes_from_delivery_failures() {
    let temp = tempdir().unwrap();
    let db = LocalDb::open_unsynced_for_test(temp.path().join("state-card-pin-attempts.turso.db"))
        .await
        .unwrap();
    let before = TURSO_MIGRATIONS
        .iter()
        .take_while(|migration| migration.name() != "state_card_pin_attempts")
        .copied()
        .collect::<Vec<_>>();
    MigrationRunner::new(before).run(&db).await.unwrap();
    db.execute_script(
        "
            INSERT INTO channel_state_card(provider, conversation, subject_uri, target_uri,
                project_key, job_id, pinned, status, attempts, next_attempt_at, last_error,
                created_at, updated_at)
            VALUES
              ('discord','c','cairn://p/cairn/1/1/a','cairn://p/cairn/1','cairn','j1',
               1,'settled',0,0,NULL,100,1000000),
              ('discord','c','cairn://p/cairn/2/1/a','cairn://p/cairn/2','cairn','j2',
               0,'failed',8,123,'could not pin Discord message: Missing Permissions',500,999000),
              ('discord','c','cairn://p/cairn/3/1/a','cairn://p/cairn/3','cairn','j3',
               0,'failed',8,123,'could not pin Discord message: Missing Permissions',200,800000),
              ('discord','c','cairn://p/cairn/4/1/a','cairn://p/cairn/4','cairn','j4',
               0,'failed',8,123,'Discord edit failed: 500',300,950000);
            ",
    )
    .await
    .unwrap();

    MigrationRunner::new(vec![
        TURSO_MIGRATIONS[migration_position("state_card_pin_attempts")],
    ])
    .run(&db)
    .await
    .unwrap();

    macro_rules! outcome {
        ($subject:literal) => {
            concat!(
                "SELECT status || ' ' || COALESCE(pin_attempted_at, -1) || ' '",
                " || COALESCE(pin_error, '-') || ' ' || attempts || ' '",
                " || COALESCE(last_error, '-') FROM channel_state_card",
                " WHERE subject_uri = 'cairn://p/cairn/",
                $subject,
                "/1/a'"
            )
        };
    }

    assert_eq!(
        query_text(&db, outcome!("1")).await.unwrap(),
        "settled 100 - 0 -",
        "a card that is already pinned has spent its one attempt, so the first \
         sweep after upgrade must not pin it again — and it is dated by its \
         creation, not by its last edit at 1000000, which would forge a pin \
         success newer than card 2's failure and hide a live permission gap"
    );
    assert_eq!(
        query_text(&db, outcome!("2")).await.unwrap(),
        "live 500 could not pin Discord message: Missing Permissions 0 -",
        "a card the pin killed within the last day is revived to keep editing, \
         carrying the pin error in its own slot"
    );
    assert_eq!(
        query_text(&db, outcome!("3")).await.unwrap(),
        "failed 200 could not pin Discord message: Missing Permissions 8 \
         could not pin Discord message: Missing Permissions",
        "an older pin-killed card records the attempt but stays failed: its agent \
         is long finished and reviving it would re-edit a historical thread"
    );
    assert_eq!(
        query_text(&db, outcome!("4")).await.unwrap(),
        "failed -1 - 8 Discord edit failed: 500",
        "a genuine delivery failure never attempted a pin, so it keeps its \
         retry state and gains no pin record"
    );
}

#[tokio::test]
async fn unsalted_act_digests_are_scrubbed_from_cards_and_grants() {
    let temp = tempdir().unwrap();
    let db = LocalDb::open_unsynced_for_test(temp.path().join("scrub-act-digests.turso.db"))
        .await
        .unwrap();
    let name = "scrub_unsalted_act_digests";
    let before = TURSO_MIGRATIONS
        .iter()
        .take_while(|migration| migration.name() != name)
        .copied()
        .collect::<Vec<_>>();
    let scrub = TURSO_MIGRATIONS
        .iter()
        .find(|migration| migration.name() == name)
        .copied()
        .expect("the scrub is in the private lineage");
    MigrationRunner::new(before).run(&db).await.unwrap();
    let unsalted = r#"{"algorithm":"sha256","encoding_version":1,"digest":"UNSALTED"}"#;
    let salted = r#"{"algorithm":"sha256","encoding_version":2,"salt":"SALT","digest":"KEEP"}"#;
    let card = format!(
        r#"{{"kind":"authority_request","verb":"write","authority":{{"summary":"s","facts":{{"act":{unsalted}}}}}}}"#
    );
    let crossing =
        r#"{"kind":"external_host_write","authority":{"facts":{"act":"UNSALTED-but-not-a-card"}}}"#;
    let modes = r#"{"constraint":"mutation_modes","modes":["update"]}"#;
    let mcp = r#"{"constraint":"mcp_config","fingerprint":{"algorithm":"sha256","encoding_version":1,"digest":"cfg"}}"#;
    let set = |constraints: &[&str]| {
        format!(
            r#"{{"version":3,"constraints":[{}]}}"#,
            constraints.join(",")
        )
    };
    let act = |binding: &str| format!(r#"{{"constraint":"exact_act","digest":{binding}}}"#);
    let grants = [
        ("settings", set(&[modes, &act(unsalted)])),
        ("mcp", set(&[modes, mcp, &act(unsalted)])),
        ("salted", set(&[modes, &act(salted)])),
    ];
    db.execute_script(
        "INSERT INTO projects(id, workspace_id, name, key, repo_path, created_at, updated_at)
               VALUES ('project', 'default', 'Project', 'project', '/tmp/project', 1, 1);
             INSERT INTO jobs(id, project_id, status, created_at, updated_at)
               VALUES ('job', 'project', 'running', 1, 1);
             INSERT INTO runs(id, job_id, created_at, updated_at) VALUES ('run', 'job', 1, 1);",
    )
    .await
    .unwrap();
    let mut script = String::new();
    for (id, tool_use, input) in [("card", "t1", card.as_str()), ("crossing", "t2", crossing)] {
        script.push_str(&format!(
            "INSERT INTO permission_requests(id, run_id, tool_use_id, tool_name, tool_input, created_at)
                   VALUES ('{id}', 'run', '{tool_use}', 'write', '{input}', 1);\n"
        ));
    }
    for (id, constraints) in &grants {
        script.push_str(&format!(
            "INSERT INTO authority_grants(id, scope_key, place_kind, action, scope_json,
                   constraints_json, principal_json, audience_json, workspace_id, lifetime_kind,
                   lifetime_anchor, provenance_json, created_at)
                   VALUES ('{id}', 'k', 'settings', 'write', '{{}}', '{constraints}', '{{}}', '{{}}',
                     'default', 'once', 'perm', '{{}}', 1);\n"
        ));
    }
    db.execute_script(&script).await.unwrap();

    MigrationRunner::new(vec![scrub]).run(&db).await.unwrap();

    let card = query_text(
        &db,
        "SELECT tool_input FROM permission_requests WHERE id = 'card'",
    )
    .await
    .unwrap();
    assert!(!card.contains("UNSALTED"), "{card}");
    assert!(
        card.contains("authority_request") && card.contains("\"summary\""),
        "{card}"
    );
    let crossing = query_text(
        &db,
        "SELECT tool_input FROM permission_requests WHERE id = 'crossing'",
    )
    .await
    .unwrap();
    assert!(crossing.contains("UNSALTED-but-not-a-card"), "{crossing}");
    for (id, sql) in [
        (
            "settings",
            "SELECT constraints_json FROM authority_grants WHERE id = 'settings'",
        ),
        (
            "mcp",
            "SELECT constraints_json FROM authority_grants WHERE id = 'mcp'",
        ),
    ] {
        let stored = query_text(&db, sql).await.unwrap();
        assert!(!stored.contains("UNSALTED"), "{id}: {stored}");
        assert!(stored.contains("exact_act"), "{id}: {stored}");
    }
    let kept = query_text(
        &db,
        "SELECT constraints_json FROM authority_grants WHERE id = 'salted'",
    )
    .await
    .unwrap();
    assert!(kept.contains("KEEP") && kept.contains("SALT"), "{kept}");
}
