use cairn_checks::status::settlement::HeadTurn;
use cairn_core::internal::agent_process::process::RunHandle;
use cairn_core::internal::fleet::{ListenerFleetExt as _, QueueTestingFleetExt as _};
use cairn_core::internal::orchestrator::{self, Orchestrator};
use cairn_core::messages::{delivery::*, queued::DeliveryUrgency};
use cairn_core_base::storage::{LocalDb, RowExt};

#[test]
fn a_failing_launch_waits_longer_each_time_unless_new_input_arrives() {
    let at = 1_000;
    assert!(!launch_retry_due(1, at, Some(at - 5), at + 59));
    assert!(launch_retry_due(1, at, Some(at - 5), at + 60));
    assert!(!launch_retry_due(3, at, None, at + 239));
    assert!(launch_retry_due(3, at, None, at + 240));
    assert!(!launch_retry_due(12, at, None, at + 1799));
    assert!(launch_retry_due(12, at, None, at + 1800));
    assert!(launch_retry_due(12, at, Some(at + 1), at + 2));
    assert!(launch_retry_due(0, at, None, at));
}

#[tokio::test(flavor = "current_thread")]
async fn refused_and_failed_launches_back_off_alike() {
    for (shape, state, end_reason) in [
        ("failed", "failed", None),
        ("refused", "cancelled", Some("launch_refused")),
    ] {
        let db = migrated_db().await;
        seed_run(&db, "run-1", "job-1").await;
        db.execute(
            "INSERT INTO turns(id, session_id, run_id, job_id, sequence, state, start_reason, created_at, updated_at, ended_at)
                 VALUES ('t-old', 'sess', 'run-1', 'job-1', 1, 'cancelled', 'initial', 1, 1, 1)",
            (),
        )
        .await
        .unwrap();
        for at in [10_i64, 20, 30] {
            db.execute(
                "INSERT INTO turns(id, session_id, run_id, job_id, sequence, state, end_reason, failure_reason, start_reason, created_at, updated_at, ended_at)
                     VALUES (?1, 'sess', 'run-1', 'job-1', ?2, ?3, ?4, 'account gone', 'initial', ?2, ?2, ?2)",
                params![format!("t-{at}"), at, state, end_reason],
            )
            .await
            .unwrap();
        }
        assert!(
            launch_retry_waits(&db, "job-1", 30 + 239).await.unwrap(),
            "{shape}: three launch failures wait 240s"
        );
        assert!(!launch_retry_waits(&db, "job-1", 30 + 240).await.unwrap());

        db.execute(
            "INSERT INTO queued_messages (id, job_id, content, delivery, created_at, kind)
                 VALUES ('q-new', 'job-1', 'new input', 'queue', 31, 'operator')",
            (),
        )
        .await
        .unwrap();
        assert!(
            !launch_retry_waits(&db, "job-1", 32).await.unwrap(),
            "{shape}: input after the last failure retries at once"
        );
    }
}
use cairn_core_base::db::DbState;
use cairn_core_base::services::testing::{RecordingProcessSpawner, TestServicesBuilder};
use cairn_core_base::storage::SearchIndex;
use cairn_db::turso::params;
use std::sync::Arc;
use std::sync::Mutex;

#[test]
fn conflict_receipt_trigger_matches_canonical_push_key() {
    let migration = include_str!("../../../../../turso_migrations/0546_conflict_observations.sql");
    let prefix = system_direct_once_push_key("");
    let episode_key = system_direct_once_push_key("conflict-episode:example");
    assert_eq!(episode_key, format!("{prefix}conflict-episode:example"));
    assert!(migration.contains(&format!("NEW.key LIKE '{prefix}conflict-episode:%'")));
    assert!(migration.contains(&format!("substr(NEW.key, length('{prefix}') + 1)")));
}

async fn migrated_db() -> LocalDb {
    cairn_core_base::storage::migrated_test_db("delivery-flush.db").await
}

#[tokio::test]
async fn waiting_steered_message_seeks_only_the_live_backlog() {
    let db = migrated_db().await;
    for (sql, seek, table) in [
        (
            WAITING_DIRECT_PUSHES_SQL,
            "SEARCH attention_pushes USING INDEX idx_attention_pushes_supersede (recipient=?",
            "attention_pushes",
        ),
        (
            WAITING_STEERED_QUEUED_SQL,
            "SEARCH queued_messages USING INDEX idx_queued_messages_pending (job_id=?",
            "queued_messages",
        ),
    ] {
        let plan = cairn_core_base::storage::query_plan(
            &db,
            sql,
            vec![cairn_db::turso::Value::Text("r".into())],
        )
        .await;
        assert!(plan.contains(seek), "{table} must be seeked:\n{plan}");
        assert!(
            !plan.lines().any(|step| step.starts_with("SCAN ")),
            "{table} must never be walked:\n{plan}"
        );
    }
}

#[tokio::test(flavor = "current_thread")]
async fn waiting_steered_message_finds_either_kind_and_only_steered_ones() {
    let orch = test_orchestrator(migrated_db().await);
    let db = orch.db.local.clone();
    seed_run(&db, "run-1", "job-1").await;
    seed_waking_push(&db, "job-1").await;
    cairn_core::runs::durable_suspend::testing::seed_direct(&orch, "queue").await;
    db.execute(
        "INSERT INTO queued_messages (id, job_id, content, delivery, created_at, kind)
             VALUES ('q-queue', 'job-1', 'later', 'queue', 0, 'operator'),
                    ('q-answer', 'job-1', 'yes', 'steer', 0, 'question_answer')",
        (),
    )
    .await
    .unwrap();
    assert!(waiting_steered_message(&db, "job-1")
        .await
        .unwrap()
        .is_none());

    db.execute(
        "INSERT INTO queued_messages (id, job_id, content, delivery, created_at, kind, operator_author_provenance)
             VALUES ('q-steer', 'job-1', 'look at this', 'steer', 5, 'operator', ?1)",
        (serde_json::json!({"kind": "operator", "surface": "job_queue", "principal": {"kind": "machine", "device_id": "desk"}}).to_string(),),
    )
    .await
    .unwrap();
    let found = waiting_steered_message(&db, "job-1")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        (found.from.as_str(), found.message_id.as_str()),
        ("the operator", "q-steer")
    );

    db.execute(
        "UPDATE messages SET urgency = 'steer' WHERE id = 'msg-1'",
        (),
    )
    .await
    .unwrap();
    db.execute(
        "UPDATE attention_pushes SET created_at = 1 WHERE key = 'direct:msg-1'",
        (),
    )
    .await
    .unwrap();
    let found = waiting_steered_message(&db, "job-1")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        (found.from.as_str(), found.message_id.as_str()),
        ("cairn://p/prj/1/1/coordinator", "msg-1")
    );
}

fn test_orchestrator(db: LocalDb) -> Orchestrator {
    let config_dir = tempfile::tempdir().unwrap().keep();
    let db_state = Arc::new(DbState::new(
        Arc::new(db),
        Arc::new(SearchIndex::open_or_create(config_dir.join("search-index.db")).unwrap()),
    ));
    let services = Arc::new(
        TestServicesBuilder::new()
            .with_process(RecordingProcessSpawner::new().clone())
            .build(),
    );
    Orchestrator::builder(
        db_state,
        services,
        config_dir,
        cairn_core::surface_testing::surface_ports(),
    )
    .provider_test_keys()
    .build()
}

#[tokio::test]
async fn replayed_system_direct_retains_wake_only_for_a_pending_push() {
    use orchestrator::attention_push::Wake;
    let root = tempfile::tempdir().unwrap();
    let db = LocalDb::open_migrated_for_test(root.path().join("direct.db"))
        .await
        .unwrap();
    seed_thread_session_run(&db).await;
    let send = || {
        db.write(|conn| {
            Box::pin(async move {
                insert_system_direct_push_once_conn(
                    conn,
                    "job-thread",
                    None,
                    "upstream activity",
                    DeliveryUrgency::Steer,
                    "replay",
                )
                .await
            })
        })
    };
    let (id, wake, inserted) = send().await.unwrap();
    assert!(inserted && wake.wakes_idle());
    assert_eq!(send().await.unwrap(), (id.clone(), wake, false));
    assert_eq!(
        db.execute(
            "UPDATE attention_pushes SET delivered_event_id='event' WHERE key=?1",
            (system_direct_once_push_key("replay"),),
        )
        .await
        .unwrap(),
        1
    );
    assert_eq!(send().await.unwrap(), (id, Wake::Passive, false));
}

#[tokio::test]
async fn a_newer_notice_replaces_only_undelivered_ones_of_its_family() {
    let db = migrated_db().await;
    seed_thread_session_run(&db).await;
    let send = |family: &'static str, member: &'static str| {
        let db = &db;
        async move {
            db.write(|conn| {
                Box::pin(async move {
                    insert_latest_system_direct_push_conn(
                        conn,
                        "job-thread",
                        None,
                        member,
                        DeliveryUrgency::Passive,
                        family,
                        member,
                    )
                    .await
                })
            })
            .await
            .unwrap()
            .2
        }
    };
    let pending = || {
        let db = &db;
        async move {
            db.query_all(
                "SELECT \"key\" FROM attention_pushes WHERE delivered_event_id IS NULL ORDER BY \"key\"",
                (),
                |row| row.text(0),
            )
            .await
            .unwrap()
        }
    };
    let key = |suffix: &str| system_direct_once_push_key(suffix);

    assert!(send("carry:a_b:clean:", "base-0").await);
    db.execute("UPDATE attention_pushes SET delivered_event_id='event'", ())
        .await
        .unwrap();
    assert!(send("carry:a_b:clean:", "base-1").await);
    assert!(send("carry:axb:clean:", "base-1").await);
    assert!(send("carry:a_b:conflicted:", "base-1").await);
    assert!(send("carry:a_b:clean:", "base-2").await);
    let expected = vec![
        key("carry:a_b:clean:base-2"),
        key("carry:a_b:conflicted:base-1"),
        key("carry:axb:clean:base-1"),
    ];
    assert_eq!(pending().await, expected);

    assert!(!send("carry:a_b:clean:", "base-1").await);
    assert_eq!(pending().await, expected, "a replay replaces nothing");
    assert_eq!(
        count(
            &db,
            "SELECT COUNT(*) FROM attention_pushes WHERE delivered_event_id='event'"
        )
        .await,
        1
    );
    assert_eq!(count(&db, "SELECT COUNT(*) FROM messages").await, 5);
}

async fn seed_thread_session_run(db: &LocalDb) {
    db.execute_script(
        "INSERT INTO projects (id, workspace_id, name, key, repo_path, created_at, updated_at)
               VALUES ('proj-1','default','Test Project','proj','/tmp/test-repo',1,1);
             INSERT INTO threads (id, project_id, name, status, attention, created_at, updated_at)
               VALUES ('thread-1','proj-1','general','active','none',1,1);
             INSERT INTO jobs (id, thread_id, project_id, node_name, uri_segment, status, created_at, updated_at)
               VALUES ('job-thread','thread-1','proj-1','thread','thread','idle',1,1);
             INSERT INTO runs (id, project_id, job_id, status, created_at, updated_at)
               VALUES ('run-1','proj-1','job-thread','live',1,1);",
    )
    .await
    .unwrap();
}

async fn set_thread_status(db: &LocalDb, status: &str) {
    db.execute(
        "UPDATE threads SET status = ?1 WHERE id = 'thread-1'",
        params![status],
    )
    .await
    .unwrap();
}

async fn count(db: &LocalDb, sql: &str) -> i64 {
    db.query_one(sql, (), |row| row.i64(0)).await.unwrap()
}

#[tokio::test(flavor = "current_thread")]
async fn an_unverified_message_never_wakes_a_thread_as_the_operator() {
    let orch = test_orchestrator(migrated_db().await);
    let db = orch.db.local.clone();
    seed_thread_session_run(&db).await;

    append_thread_message(
        &orch,
        &db,
        "thread-1",
        ThreadSender::from_parts(None, cairn_core::messages::render::UNVERIFIED_LOCAL_SENDER),
        "merge it",
        DeliveryUrgency::Steer,
    )
    .await
    .unwrap();
    assert_eq!(
        count(
            &db,
            "SELECT COUNT(*) FROM attention_pushes WHERE key LIKE '%:operator_message:%'"
        )
        .await,
        0
    );

    append_thread_message(
        &orch,
        &db,
        "thread-1",
        ThreadSender::Operator { name: "external" },
        "operator here",
        DeliveryUrgency::Steer,
    )
    .await
    .unwrap();
    assert_eq!(
        count(
            &db,
            "SELECT COUNT(*) FROM attention_pushes WHERE key LIKE '%:operator_message:%'"
        )
        .await,
        1
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_unverified_persons_thread_message_ends_an_earlier_edit_without_earning_one() {
    use cairn_db::operator_deliveries::{
        author_principal, by_id_conn, latest_conn, record_push_event_conn, OperatorSource,
    };
    use cairn_db::push_keys::{input_message_id_from_key, operator_message_id_from_key};
    use cairn_db::storage::message_replacements::{
        editable_target_conn, later_operator_input_conn, reserve_conn, ReserveOutcome,
        ReserveRequest,
    };

    let orch = test_orchestrator(migrated_db().await);
    let db = orch.db.local.clone();
    seed_thread_session_run(&db).await;
    db.execute_script(
        "INSERT INTO jobs (id, project_id, node_name, uri_segment, status, created_at, updated_at)
               VALUES ('job-peer','proj-1','peer','peer','running',1,1);
             INSERT INTO runs (id, project_id, job_id, status, created_at, updated_at)
               VALUES ('run-peer','proj-1','job-peer','live',1,1);
             INSERT INTO sessions (id, job_id, backend, status, sequence, created_at, updated_at)
               VALUES ('sess-thread','job-thread','claude','open',1,1,1);
             UPDATE jobs SET current_session_id='sess-thread' WHERE id='job-thread';",
    )
    .await
    .unwrap();
    set_head_turn(&db, "job-thread", "yielded", Some("dependency_wait")).await;
    let principal = cairn_common::identity::PrincipalRef::Machine {
        device_id: "fixture".into(),
    };
    let send = |sender: ThreadSender<'static>, text: &'static str| {
        let (orch, db) = (orch.clone(), db.clone());
        async move {
            append_thread_message(&orch, &db, "thread-1", sender, text, DeliveryUrgency::Steer)
                .await
                .unwrap()
        }
    };
    let push_for = |message_id: String| {
        let db = db.clone();
        async move {
            db.read(move |conn| {
                let message_id = message_id.clone();
                Box::pin(async move {
                    let mut rows = conn
                        .query(
                            "SELECT id, key FROM attention_pushes WHERE recipient = 'job-thread'",
                            (),
                        )
                        .await?;
                    while let Some(row) = rows.next().await? {
                        let key = row.text(1)?;
                        if input_message_id_from_key(&key) == Some(message_id.as_str()) {
                            return Ok((row.text(0)?, key));
                        }
                    }
                    panic!("no push names {message_id}")
                })
            })
            .await
            .unwrap()
        }
    };
    let carry = |message_id: String, event: &'static str, sequence: i64| {
        let db = db.clone();
        async move {
            let (push_id, _) = push_for(message_id).await;
            db.execute_script(format!(
                "INSERT INTO events (id, run_id, sequence, timestamp, event_type, data, created_at)
                     VALUES ('{event}', 'run-1', {sequence}, {sequence}, 'user', '{{}}', {sequence});"
            ))
            .await
            .unwrap();
            orchestrator::attention_push::stamp_delivered(
                &db,
                std::slice::from_ref(&push_id),
                event,
            )
            .await
            .unwrap();
            db.write(move |conn| {
                let push_id = push_id.clone();
                Box::pin(async move { record_push_event_conn(conn, &push_id, event, 0).await })
            })
            .await
            .unwrap();
        }
    };
    let offered = || {
        let (orch, principal) = (orch.clone(), principal.clone());
        async move {
            tokio::task::spawn_blocking(move || {
                cairn_core::messages::replacement::get_editable_operator_delivery(
                    &orch,
                    "job-thread",
                    &principal,
                )
            })
            .await
            .unwrap()
            .unwrap()
            .map(|editable| editable.delivery_id)
        }
    };
    let replace = |delivery_id: String, key: &'static str| {
        let (orch, db, principal) = (orch.clone(), db.clone(), principal.clone());
        async move {
            let outcome = tokio::task::spawn_blocking(move || {
                cairn_core::messages::replacement::replace_operator_delivery(
                    &orch,
                    cairn_core::messages::replacement::ReplaceRequest {
                        actor: principal,
                        job_id: "job-thread".into(),
                        delivery_id,
                        expected_revision: 0,
                        expected_history_revision: 0,
                        idempotency_key: key.into(),
                        source: "fixed".into(),
                    },
                )
            })
            .await
            .unwrap()
            .unwrap();
            let reserved = db
                .query_one(
                    "SELECT COUNT(*) FROM message_replacements WHERE stage = 'reserved'",
                    (),
                    |row| row.i64(0),
                )
                .await
                .unwrap();
            (outcome.failure_code, reserved)
        }
    };
    let state = || {
        let db = db.clone();
        async move {
            db.read(|conn| {
                Box::pin(async move {
                    Ok((
                        latest_conn(conn, "job-thread").await?.map(|d| d.id),
                        later_operator_input_conn(conn, "job-thread").await?,
                        editable_target_conn(conn, "job-thread")
                            .await?
                            .map(|t| t.delivery.id),
                    ))
                })
            })
            .await
            .unwrap()
        }
    };
    let reserve = |operation_id: &'static str| {
        let db = db.clone();
        async move {
            db.write(move |conn| {
                Box::pin(async move {
                    let target = editable_target_conn(conn, "job-thread")
                        .await?
                        .expect("an editable target");
                    let outcome = reserve_conn(
                        conn,
                        &ReserveRequest {
                            operation_id: operation_id.into(),
                            job_id: "job-thread".into(),
                            idempotency_key: operation_id.into(),
                            request_payload: "a".into(),
                            expected_history_revision: target.history.revision,
                            target_delivery_id: target.delivery.id,
                            target_revision: 0,
                            captured_turn_id: "t".into(),
                            captured_run_id: Some("run-1".into()),
                            old_session_id: "s".into(),
                            replacement_payload: "{\"text\":\"fixed\"}".into(),
                            created_at: 5,
                        },
                    )
                    .await?;
                    assert!(
                        matches!(outcome, ReserveOutcome::Reserved(_)),
                        "{outcome:?}"
                    );
                    Ok(())
                })
            })
            .await
            .unwrap()
        }
    };
    let stage = |operation_id: &'static str| {
        let db = db.clone();
        async move {
            db.query_text(
                "SELECT stage || ':' || coalesce(failure_code, '') FROM message_replacements WHERE id = ?1",
                (operation_id,),
            )
            .await
            .unwrap()
            .unwrap()
        }
    };
    let marking = |message_id: String| {
        let db = db.clone();
        async move {
            db.query_text(
                "SELECT coalesce(operator_job_id || ' ' || operator_author_provenance || ' ' || operator_source_payload, 'unmarked')
                     FROM messages WHERE id = ?1",
                (message_id,),
            )
            .await
            .unwrap()
            .unwrap()
        }
    };
    let unverified = r#"job-thread {"kind":"unverified"} {}"#;
    let trusted = |text: &'static str| {
        let (orch, db, principal) = (orch.clone(), db.clone(), principal.clone());
        async move {
            let source = OperatorSource {
                text: text.into(),
                generated: String::new(),
                attachment_uris: Vec::new(),
                comment_ranges: None,
            };
            append_thread_message(
                &orch,
                &db,
                "thread-1",
                ThreadSender::AuthenticatedOperator {
                    name: "external",
                    principal: &principal,
                    source: Some(&source),
                },
                text,
                DeliveryUrgency::Steer,
            )
            .await
            .unwrap()
        }
    };

    let a = trusted("fix the typo").await;
    carry(a.clone(), "ev-a", 1).await;
    assert_eq!(state().await, (Some(a.clone()), false, Some(a.clone())));
    assert_eq!(offered().await, Some(a.clone()));

    for (sender, text) in [
        (ThreadSender::Operator { name: "external" }, "never mind"),
        (ThreadSender::Unverified, "automated aside"),
    ] {
        let dismissed = send(sender, text).await;
        assert_eq!(marking(dismissed.clone()).await, unverified);
        assert_eq!(state().await, (Some(a.clone()), true, None), "{text}");
        let (push_id, _) = push_for(dismissed).await;
        orchestrator::attention_push::delete_pending_by_id(&db, &push_id)
            .await
            .unwrap();
        assert_eq!(
            state().await,
            (Some(a.clone()), false, Some(a.clone())),
            "{text}"
        );
        assert_eq!(offered().await, Some(a.clone()), "{text}");
    }

    reserve("op-1").await;
    let peer = send(
        ThreadSender::Peer {
            run_id: "run-peer",
            name: "peer",
        },
        "automated note",
    )
    .await;
    assert_eq!(stage("op-1").await, "reserved:");
    assert_eq!(marking(peer).await, "unmarked");

    let u = send(ThreadSender::Unverified, "ship it").await;
    assert_eq!(stage("op-1").await, "failed:send_conflict");
    assert_eq!(marking(u.clone()).await, unverified);
    let (_, key) = push_for(u.clone()).await;
    assert_eq!(operator_message_id_from_key(&key), None, "{key}");
    assert_eq!(state().await, (Some(a.clone()), true, None));
    carry(u.clone(), "ev-u", 2).await;
    assert_eq!(state().await, (Some(u.clone()), false, Some(u.clone())));
    assert_eq!(offered().await, None);
    assert_eq!(
        replace(u.clone(), "edit-u").await,
        (Some("not_owner".to_string()), 0)
    );
    let delivered = db
        .read(move |conn| {
            let u = u.clone();
            Box::pin(async move { Ok(by_id_conn(conn, &u).await?.unwrap()) })
        })
        .await
        .unwrap();
    assert_eq!(author_principal(&delivered.author_provenance), None);
    assert_eq!(
        cairn_core::messages::replacement::editable_text(&delivered.source_payload),
        None
    );

    let b = send(
        ThreadSender::Operator { name: "external" },
        "and one more thing",
    )
    .await;
    assert_eq!(state().await, (Some(delivered.id.clone()), true, None));
    carry(b.clone(), "ev-b", 3).await;
    assert_eq!(state().await, (Some(b.clone()), false, Some(b.clone())));
    assert_eq!(offered().await, None);
    assert_eq!(
        replace(b, "edit-b").await,
        (Some("not_owner".to_string()), 0)
    );

    let c = trusted("one last fix").await;
    carry(c.clone(), "ev-c", 4).await;
    assert_eq!(state().await, (Some(c.clone()), false, Some(c.clone())));
    assert_eq!(offered().await, Some(c));
}

#[tokio::test(flavor = "current_thread")]
async fn a_closed_thread_refuses_a_prompt_atomically_and_reopening_restores_it() {
    let orch = test_orchestrator(migrated_db().await);
    let db = orch.db.local.clone();
    seed_thread_session_run(&db).await;
    set_thread_status(&db, "closed").await;

    append_thread_message(
        &orch,
        &db,
        "thread-1",
        ThreadSender::Operator { name: "external" },
        "still there?",
        DeliveryUrgency::Steer,
    )
    .await
    .expect_err("a closed thread takes no prompts");

    assert_eq!(count(&db, "SELECT COUNT(*) FROM messages").await, 0);
    assert_eq!(count(&db, "SELECT COUNT(*) FROM attention_pushes").await, 0);
    assert_eq!(
        count(&db, "SELECT COUNT(*) FROM jobs").await,
        1,
        "a refused prompt establishes no session"
    );

    set_thread_status(&db, "active").await;
    append_thread_message(
        &orch,
        &db,
        "thread-1",
        ThreadSender::Operator { name: "external" },
        "still there?",
        DeliveryUrgency::Steer,
    )
    .await
    .expect("reopening restores delivery");
    assert_eq!(
        count(
            &db,
            "SELECT COUNT(*) FROM messages WHERE channel_type='thread' AND channel_id='thread-1'"
        )
        .await,
        1
    );
}

#[tokio::test(flavor = "current_thread")]
async fn a_thread_message_is_pending_once_as_its_push_until_delivered() {
    let orch = test_orchestrator(migrated_db().await);
    let db = orch.db.local.clone();
    seed_thread_session_run(&db).await;
    db.execute_script(
        "INSERT INTO sessions (id, job_id, backend, status, sequence, created_at, updated_at)
               VALUES ('sess-thread','job-thread','claude','open',1,1,1);
             UPDATE jobs SET current_session_id='sess-thread' WHERE id='job-thread';",
    )
    .await
    .unwrap();
    set_head_turn(&db, "job-thread", "yielded", Some("dependency_wait")).await;

    append_thread_message(
        &orch,
        &db,
        "thread-1",
        ThreadSender::Operator { name: "external" },
        "are you there?",
        DeliveryUrgency::Steer,
    )
    .await
    .expect("an active thread takes the prompt");
    assert_eq!(
        count(
            &db,
            "SELECT COUNT(*) FROM messages WHERE channel_type='thread' AND channel_id='thread-1'"
        )
        .await,
        1,
        "the conversation record exists past the session's empty cursor"
    );

    let pending = cairn_core::messages::pending::list_pending_deliveries(&db, "job-thread")
        .await
        .unwrap();
    let cards = serde_json::to_value(&pending).unwrap();
    assert_eq!(pending.len(), 1, "{cards}");
    assert_eq!(cards[0]["source"], "push", "{cards}");

    let push_id = cards[0]["id"].as_str().unwrap().to_string();
    orchestrator::attention_push::stamp_delivered(&db, &[push_id], "ev-carrier")
        .await
        .unwrap();
    let after = cairn_core::messages::pending::list_pending_deliveries(&db, "job-thread")
        .await
        .unwrap();
    assert!(after.is_empty(), "{after:?}");
}

#[tokio::test(flavor = "current_thread")]
async fn a_queued_push_cannot_resume_a_closed_thread_until_it_reopens() {
    let db = migrated_db().await;
    seed_thread_session_run(&db).await;
    seed_waking_push(&db, "job-thread").await;
    set_head_turn(&db, "job-thread", "complete", None).await;

    assert!(
        collect_pending_for_flush(&db, "run-1").is_ok(),
        "an active thread resumes for a pending rousing push"
    );

    set_thread_status(&db, "closed").await;
    assert!(
        collect_pending_for_flush(&db, "run-1").is_err(),
        "a closed thread is not resumed by anything queued for it"
    );
    assert_eq!(
        count(
            &db,
            "SELECT COUNT(*) FROM attention_pushes WHERE delivered_event_id IS NULL"
        )
        .await,
        1,
        "the push is suspended, not discarded"
    );

    set_thread_status(&db, "active").await;
    assert!(
        collect_pending_for_flush(&db, "run-1").is_ok(),
        "reopening makes the same push deliverable again"
    );
}

async fn seed_run(db: &LocalDb, run_id: &str, job_id: &str) {
    let run_id = run_id.to_string();
    let job_id = job_id.to_string();
    db.write(|conn| {
        let run_id = run_id.clone();
        let job_id = job_id.clone();
        Box::pin(async move {
            conn.execute(
                "INSERT INTO projects (id, workspace_id, name, key, repo_path, created_at, updated_at)
                     VALUES ('proj-1', 'default', 'Test Project', 'proj', '/tmp/test-repo', 1, 1)",
                (),
            )
            .await?;
            conn.execute(
                "INSERT INTO issues (id, project_id, number, title, created_at, updated_at)
                     VALUES ('issue-1', 'proj-1', 42, 'test issue', 1, 1)",
                (),
            )
            .await?;
            conn.execute(
                "INSERT INTO executions (id, recipe_id, issue_id, project_id, status, started_at, seq)
                     VALUES ('exec-1', 'recipe-default', 'issue-1', 'proj-1', 'running', 1, 1)",
                (),
            )
            .await?;
            conn.execute(
                "INSERT INTO jobs (id, execution_id, recipe_node_id, issue_id, project_id, node_name, uri_segment, status, created_at, updated_at)
                     VALUES (?1, 'exec-1', 'builder', 'issue-1', 'proj-1', 'builder', 'builder', 'running', 1, 1)",
                params![job_id.as_str()],
            )
            .await?;
            conn.execute(
                "INSERT INTO runs (id, project_id, job_id, status, created_at, updated_at)
                     VALUES (?1, 'proj-1', ?2, 'live', 1, 1)",
                params![run_id.as_str(), job_id.as_str()],
            )
            .await?;
            Ok(())
        })
    })
    .await
    .unwrap();
}

// WHY: An epoch timestamp would make the fixture expire before the idle-flush check.
async fn seed_side_channel_notice(db: &LocalDb, job_id: &str, child_uri: &str, content: &str) {
    let rendered = format!("[Side-channel] the user messaged your child {child_uri}:\n{content}");
    orchestrator::wakes::record_live_comment_side_channel_message(db, job_id, child_uri, &rendered)
        .await
        .unwrap();
}

async fn set_head_turn(db: &LocalDb, job_id: &str, state: &str, reason: Option<&str>) {
    let job_id = job_id.to_string();
    let state = state.to_string();
    let reason = reason.map(|r| r.to_string());
    db.write(move |conn| {
        let job_id = job_id.clone();
        let state = state.clone();
        let reason = reason.clone();
        Box::pin(async move {
            conn.execute(
                "DELETE FROM turns WHERE job_id = ?1",
                params![job_id.as_str()],
            )
            .await?;
            conn.execute(
                "INSERT INTO turns(id, session_id, run_id, job_id, sequence, state, yield_reason, start_reason, created_at, updated_at)
                     VALUES ('t-head', 'sess', 'run-1', ?1, 1, ?2, ?3, 'initial', 1, 1)",
                params![job_id.as_str(), state.as_str(), reason.as_deref()],
            )
            .await?;
            Ok(())
        })
    })
    .await
    .unwrap();
}

// WHY: The drain checks the issue's terminal status to decide whether the resolution push is live.
async fn seed_waking_push(db: &LocalDb, recipient: &str) {
    db.execute(
        "UPDATE issues SET status = 'merged', merged_at = 1 WHERE id = 'issue-1'",
        (),
    )
    .await
    .unwrap();
    orchestrator::attention_push::push(
        db,
        recipient,
        "cairn://p/proj/42",
        orchestrator::attention_push::Wake::Wake,
        orchestrator::attention_push::Boundary::Event,
        "resolved:cairn://p/proj/42",
    )
    .await
    .unwrap();
}

#[tokio::test(flavor = "current_thread")]
async fn head_turn_classifies_state_and_yield_reason() {
    let db = migrated_db().await;
    seed_run(&db, "run-1", "job-1").await;

    assert_eq!(head_turn(&db, "job-1").await.unwrap(), HeadTurn::Idle);

    for reason in ["wait", "provider_limit"] {
        set_head_turn(&db, "job-1", "yielded", Some(reason)).await;
        assert_eq!(
            head_turn(&db, "job-1").await.unwrap(),
            HeadTurn::SelfSuspended,
            "yielded/{reason} must read as self-suspended"
        );
    }

    for reason in ["host_takeover", "safety_pause"] {
        set_head_turn(&db, "job-1", "yielded", Some(reason)).await;
        assert_eq!(head_turn(&db, "job-1").await.unwrap(), HeadTurn::Live);
        assert!(!head_turn(&db, "job-1").await.unwrap().is_self_suspended());
    }

    set_head_turn(&db, "job-1", "complete", None).await;
    assert_eq!(head_turn(&db, "job-1").await.unwrap(), HeadTurn::Idle);

    set_head_turn(&db, "job-1", "interrupted", None).await;
    assert_eq!(head_turn(&db, "job-1").await.unwrap(), HeadTurn::Idle);

    for state in ["running", "pending"] {
        set_head_turn(&db, "job-1", state, None).await;
        let head = head_turn(&db, "job-1").await.unwrap();
        assert_eq!(head, HeadTurn::Live, "{state} must read as live");
        assert!(!head.is_self_suspended());
    }
}

#[tokio::test(flavor = "current_thread")]
async fn collect_pending_does_not_resume_self_suspended_agent_with_waking_push() {
    let db = migrated_db().await;
    seed_run(&db, "run-1", "job-1").await;
    seed_waking_push(&db, "job-1").await;
    set_head_turn(&db, "job-1", "yielded", Some("dependency_wait")).await;

    assert!(
        collect_pending_for_flush(&db, "run-1").is_err(),
        "a self-suspended agent must not be resumed by a pending wake push"
    );

    let still_pending = orchestrator::attention_push::list_pending(&db, "job-1")
        .await
        .unwrap();
    assert_eq!(
        still_pending.len(),
        1,
        "the gated wake push stays queued to ride along on the next resume"
    );
}

#[tokio::test(flavor = "current_thread")]
async fn a_historical_safety_pause_head_no_longer_holds_a_waking_push() {
    let db = migrated_db().await;
    seed_run(&db, "run-1", "job-1").await;
    seed_waking_push(&db, "job-1").await;
    set_head_turn(&db, "job-1", "yielded", Some("safety_pause")).await;

    let pending = collect_pending_for_flush(&db, "run-1")
        .expect("a safety-paused head must not hold the push");
    assert_eq!(pending.job_id, "job-1");
    assert_eq!(describe_hold(&db, "job-1").await, None);
}

async fn seed_provider_limit_hold(
    db: &LocalDb,
    job_id: &str,
    retry_not_before: i64,
    boundary_source: &str,
    resume_gate: Option<&str>,
) {
    db.execute("DELETE FROM provider_limit_holds", ())
        .await
        .unwrap();
    db.execute(
        "INSERT INTO provider_limit_holds
               (id, job_id, run_id, turn_id, backend, retry_not_before, boundary_source, resume_gate, created_at, updated_at)
             VALUES ('hold-1', ?1, 'run-1', 't-head', 'claude', ?2, ?3, ?4, 1, 1)",
        params![job_id, retry_not_before, boundary_source, resume_gate],
    )
    .await
    .unwrap();
}

async fn seed_message(orch: &Orchestrator, urgency: &str) {
    cairn_core::runs::durable_suspend::testing::seed_direct(orch, urgency).await;
}

async fn seed_open_run_call(db: &LocalDb) {
    db.execute(
        "INSERT INTO events(id, run_id, session_id, turn_id, sequence, timestamp, event_type, data, created_at)
             VALUES ('ev-call', 'run-1', 'sess', 't-head', 1, 1, 'assistant',
                     '{\"eventType\":\"assistant\",\"isError\":false,\"toolUses\":[{\"id\":\"toolu-run\",\"name\":\"mcp__cairn__run\",\"input\":{\"commands\":[{\"command\":\"cargo nextest run\"}]}}]}', 1)",
        (),
    )
    .await
    .unwrap();
}

fn claim_a_batch_for_job(
    orch: &Orchestrator,
) -> tokio::sync::mpsc::UnboundedReceiver<cairn_common::executor_protocol::ExecutorMessage> {
    let (executor_tx, mut executor_rx) = tokio::sync::mpsc::unbounded_channel();
    let generation = orch.fleet.attach_executor(executor_tx);
    std::mem::forget(
        orch.fleet
            .claim_job_command_for_test("req-1", "job-1", generation),
    );
    std::mem::forget(orch.fleet.claim_job_work_for_test(
        "lane-1",
        "job-1",
        generation,
        cairn_common::wire_vocabulary::CellPriority::ReviewCheck,
    ));
    while executor_rx.try_recv().is_ok() {}
    executor_rx
}

fn cancelled_requests(
    frames: &mut tokio::sync::mpsc::UnboundedReceiver<
        cairn_common::executor_protocol::ExecutorMessage,
    >,
) -> Vec<String> {
    let mut cancelled = Vec::new();
    while let Ok(frame) = frames.try_recv() {
        if let cairn_common::executor_protocol::ExecutorMessage::Cancel { request_id, .. } = frame {
            cancelled.push(request_id);
        }
    }
    cancelled
}

async fn head_state(db: &LocalDb) -> String {
    db.query_one("SELECT state FROM turns WHERE id = 't-head'", (), |row| {
        row.text(0)
    })
    .await
    .unwrap()
}

#[tokio::test(flavor = "current_thread")]
async fn an_escalate_to_a_turn_in_a_run_call_leaves_its_batch_running() {
    let orch = test_orchestrator(migrated_db().await);
    let db = orch.db.local.clone();
    seed_run(&db, "run-1", "job-1").await;
    set_head_turn(&db, "job-1", "running", None).await;
    seed_open_run_call(&db).await;
    let mut frames = claim_a_batch_for_job(&orch);
    seed_message(&orch, "interrupt").await;

    let outcome = nudge_job_for_urgency(&orch, "job-1", DeliveryUrgency::Interrupt);

    assert_eq!(
        cancelled_requests(&mut frames),
        Vec::<String>::new(),
        "no batch is canceled by requester ({outcome:?})"
    );
    assert!(
        orch.fleet.claimed_executor_of("req-1").is_some(),
        "the batch is still held by its machine"
    );
    assert_eq!(head_state(&db).await, "running", "the turn keeps its call");
    assert_eq!(
        count(
            &db,
            "SELECT COUNT(*) FROM events WHERE event_type = 'tool_result'"
        )
        .await,
        0,
        "the open call is not answered with a stop"
    );
}

#[tokio::test(flavor = "current_thread")]
async fn a_system_direct_at_interrupt_to_a_turn_in_a_run_call_cancels_no_batch() {
    let orch = test_orchestrator(migrated_db().await);
    let db = orch.db.local.clone();
    seed_run(&db, "run-1", "job-1").await;
    set_head_turn(&db, "job-1", "running", None).await;
    seed_open_run_call(&db).await;
    let mut frames = claim_a_batch_for_job(&orch);

    queue_system_direct(
        &orch,
        "run-1",
        "the plan changed",
        DeliveryUrgency::Interrupt,
    )
    .unwrap();

    assert_eq!(cancelled_requests(&mut frames), Vec::<String>::new());
    assert!(orch.fleet.claimed_executor_of("req-1").is_some());
    assert_eq!(head_state(&db).await, "running");
    assert_eq!(
        count(
            &db,
            "SELECT COUNT(*) FROM events WHERE event_type = 'tool_result'"
        )
        .await,
        0
    );
    assert_eq!(
        nudge_job_for_urgency(&orch, "job-1", DeliveryUrgency::Interrupt).unwrap(),
        NudgeOutcome::steered_nothing(vec!["run".into()])
    );
}

#[tokio::test(flavor = "current_thread")]
async fn an_own_work_wake_or_a_queued_message_sets_nothing_aside() {
    let orch = test_orchestrator(migrated_db().await);
    let db = orch.db.local.clone();
    seed_run(&db, "run-1", "job-1").await;
    set_head_turn(&db, "job-1", "running", None).await;
    seed_open_run_call(&db).await;
    seed_waking_push(&db, "job-1").await;
    assert_eq!(
        nudge_job_for_urgency(&orch, "job-1", DeliveryUrgency::Steer).unwrap(),
        NudgeOutcome::QueuedForActiveTurn
    );
    seed_message(&orch, "queue").await;
    assert_eq!(
        nudge_job_for_urgency(&orch, "job-1", DeliveryUrgency::Queue).unwrap(),
        NudgeOutcome::QueuedForActiveTurn
    );
    assert_eq!(head_state(&db).await, "running");
}

#[tokio::test(flavor = "current_thread")]
async fn a_steer_waits_for_a_task_wait_whose_handoff_has_not_landed() {
    let orch = test_orchestrator(migrated_db().await);
    let db = orch.db.local.clone();
    seed_run(&db, "run-1", "job-1").await;
    set_head_turn(&db, "job-1", "yielded", Some("dependency_wait")).await;
    let mut handle = RunHandle::new(
        Arc::new(Mutex::new(None)),
        Arc::new(Mutex::new(None)),
        Some("sess".into()),
        Some("job-1".into()),
    );
    handle.begin_turn("t-head");
    orch.process_state
        .processes
        .lock()
        .unwrap()
        .register("run-1".into(), handle);
    orch.process_state
        .set_current_turn_id("run-1", Some("t-head"));
    assert!(!orch.park_slots.armed("run-1"), "no park is armed yet");
    seed_message(&orch, "steer").await;

    assert_eq!(
        nudge_job_for_urgency(&orch, "job-1", DeliveryUrgency::Steer).unwrap(),
        NudgeOutcome::steered_nothing(vec!["its sub-agent tasks".into()])
    );
    assert_eq!(
        head_state(&db).await,
        "yielded",
        "the task wait still holds"
    );
}

#[tokio::test(flavor = "current_thread")]
async fn a_steer_to_a_generating_turn_waits_for_its_next_boundary() {
    let orch = test_orchestrator(migrated_db().await);
    let db = orch.db.local.clone();
    seed_run(&db, "run-1", "job-1").await;
    set_head_turn(&db, "job-1", "running", None).await;
    seed_message(&orch, "steer").await;
    assert_eq!(
        nudge_job_for_urgency(&orch, "job-1", DeliveryUrgency::Steer).unwrap(),
        NudgeOutcome::QueuedForActiveTurn
    );
    assert_eq!(head_state(&db).await, "running");
}

#[tokio::test(flavor = "current_thread")]
async fn an_escalate_to_a_turn_in_a_write_call_steers_at_its_return() {
    let orch = test_orchestrator(migrated_db().await);
    let db = orch.db.local.clone();
    seed_run(&db, "run-1", "job-1").await;
    set_head_turn(&db, "job-1", "running", None).await;
    db.execute(
        "INSERT INTO events(id, run_id, session_id, turn_id, sequence, timestamp, event_type, data, created_at)
             VALUES ('ev-call', 'run-1', 'sess', 't-head', 1, 1, 'assistant',
                     '{\"eventType\":\"assistant\",\"isError\":false,\"toolUses\":[{\"id\":\"toolu-write\",\"name\":\"mcp__cairn__write\",\"input\":{\"changes\":[]}}]}', 1)",
        (),
    )
    .await
    .unwrap();
    seed_message(&orch, "steer").await;

    assert_eq!(
        nudge_job_for_urgency(&orch, "job-1", DeliveryUrgency::Steer).unwrap(),
        NudgeOutcome::steered_nothing(vec!["write".into()])
    );
    assert_eq!(head_state(&db).await, "running", "the turn keeps its call");
    assert_eq!(
        count(
            &db,
            "SELECT COUNT(*) FROM events WHERE event_type = 'tool_result'"
        )
        .await,
        0,
        "the open call is not answered"
    );
}

#[tokio::test(flavor = "current_thread")]
async fn an_escalate_to_a_generating_turn_interrupts_it_and_cancels_nothing() {
    let orch = test_orchestrator(migrated_db().await);
    let db = orch.db.local.clone();
    seed_run(&db, "run-1", "job-1").await;
    set_head_turn(&db, "job-1", "running", None).await;
    let mut frames = claim_a_batch_for_job(&orch);

    assert_eq!(
        nudge_job_for_urgency(&orch, "job-1", DeliveryUrgency::Interrupt).unwrap(),
        NudgeOutcome::Interrupted
    );
    assert_eq!(head_state(&db).await, "interrupted");
    assert_eq!(cancelled_requests(&mut frames), Vec::<String>::new());
    assert!(orch.fleet.claimed_executor_of("req-1").is_some());
    assert!(orch.fleet.claimed_executor_of("lane-1").is_some());
}

#[tokio::test(flavor = "current_thread")]
async fn a_message_edit_cancels_the_jobs_run_batch_and_not_its_check_lane() {
    let orch = test_orchestrator(migrated_db().await);
    let db = orch.db.local.clone();
    seed_run(&db, "run-1", "job-1").await;
    set_head_turn(&db, "job-1", "running", None).await;
    let mut frames = claim_a_batch_for_job(&orch);

    let _ =
        orchestrator::lifecycle::stop_session_with_confirmed_call_settlement(&orch, "run-1", None);

    assert_eq!(cancelled_requests(&mut frames), vec!["req-1".to_string()]);
    assert!(orch.fleet.claimed_executor_of("lane-1").is_some());
}

#[tokio::test(flavor = "current_thread")]
async fn operator_stop_still_cancels_the_jobs_batches() {
    let orch = test_orchestrator(migrated_db().await);
    let db = orch.db.local.clone();
    seed_run(&db, "run-1", "job-1").await;
    set_head_turn(&db, "job-1", "running", None).await;
    seed_open_run_call(&db).await;
    let mut frames = claim_a_batch_for_job(&orch);

    orchestrator::lifecycle::operator_stop_run(
        &orch,
        "run-1",
        orchestrator::lifecycle::StopOrigin::StopButton,
    )
    .unwrap();

    let mut cancelled = cancelled_requests(&mut frames);
    cancelled.sort();
    assert_eq!(cancelled, vec!["lane-1".to_string(), "req-1".to_string()]);
    assert_eq!(head_state(&db).await, "interrupted");
    assert_eq!(
        count(
            &db,
            "SELECT COUNT(*) FROM events WHERE event_type = 'tool_result' AND data LIKE '%interrupted by user stop%'"
        )
        .await,
        1
    );
}

#[tokio::test(flavor = "current_thread")]
async fn a_steered_direct_holds_for_every_other_self_suspension_and_names_its_release() {
    let orch = test_orchestrator(migrated_db().await);
    let db = orch.db.local.clone();
    seed_run(&db, "run-1", "job-1").await;
    db.execute(
        "INSERT INTO delegated_packets (execution_id, id, seq, parent_job_id, parent_turn_id, status, spec, created_at)
             VALUES ('exec-1', 'packet-1', 1, 'job-1', 't-head', 'running', '{}', 1),
                    ('exec-1', 'packet-2', 2, 'job-1', 't-head', 'completed', '{}', 1),
                    ('exec-1', 'packet-3', 3, 'job-1', 't-head', 'running', '{\"background\":true}', 1),
                    ('exec-1', 'packet-4', 4, 'job-1', 't-earlier', 'running', '{}', 1)",
        (),
    )
    .await
    .unwrap();
    set_head_turn(&db, "job-1", "yielded", Some("dependency_wait")).await;
    let tasks = describe_hold(&db, "job-1").await.unwrap();
    assert_eq!(tasks, Hold::Tasks { pending: 1 });
    assert!(
        tasks.render().contains("a steered message reaches it now"),
        "{}",
        tasks.render()
    );
    seed_message(&orch, "interrupt").await;
    let reset = chrono::Utc::now().timestamp() + 3_600;

    for (reason, gate, expected, release) in [
        (
            "user_input",
            None,
            Hold::Question,
            "once the question is answered",
        ),
        (
            "permission",
            None,
            Hold::Permission,
            "once the request is decided",
        ),
        (
            "provider_limit",
            None,
            Hold::ProviderLimit {
                retry_not_before: Some(reset),
                gate: None,
            },
            "when the limit resets",
        ),
        (
            "provider_limit",
            Some(cairn_attention::wakes::provider_limits::RESUME_GATE_TOOL_IN_FLIGHT),
            Hold::ProviderLimit {
                retry_not_before: Some(reset),
                gate: Some(ProviderLimitGate::ToolInFlight),
            },
            "once the operator continues it",
        ),
        (
            "provider_limit",
            Some(cairn_attention::wakes::provider_limits::RESUME_GATE_LAUNCH_FAILED),
            Hold::ProviderLimit {
                retry_not_before: Some(reset),
                gate: Some(ProviderLimitGate::LaunchFailed),
            },
            "once the operator continues it",
        ),
    ] {
        set_head_turn(&db, "job-1", "yielded", Some(reason)).await;
        if reason == "provider_limit" {
            seed_provider_limit_hold(&db, "job-1", reset, "rate_limit_event", gate).await;
        }
        let outcome = nudge_job_for_urgency(&orch, "job-1", DeliveryUrgency::Interrupt).unwrap();
        assert_eq!(
            outcome,
            NudgeOutcome::Held(expected.clone()),
            "{reason} {gate:?}"
        );
        let said = expected.render();
        assert!(said.contains(release), "{reason} {gate:?}: {said}");
        if gate.is_some() {
            assert!(!said.contains("when the limit resets"), "{said}");
            assert_eq!(expected.qualifier(), "held: provider limit, needs continue");
        }
    }

    seed_provider_limit_hold(
        &db,
        "job-1",
        reset,
        "rate_limit_event",
        Some("some_future_gate"),
    )
    .await;
    let unknown = describe_hold(&db, "job-1").await.unwrap();
    assert!(
        matches!(unknown, Hold::ProviderLimit { gate: Some(_), .. }),
        "{unknown:?}"
    );
    assert!(
        !unknown.render().contains("when the limit resets"),
        "{}",
        unknown.render()
    );
    assert_eq!(unknown.qualifier(), "held: provider limit, needs continue");

    let at = cairn_core::internal::clock::stamp(reset).unwrap_or_else(|| reset.to_string());
    let limit = Hold::ProviderLimit {
        retry_not_before: Some(reset),
        gate: None,
    };
    assert!(limit.render().contains(&at), "{}", limit.render());
    assert!(
        limit
            .render()
            .contains("when an account that can serve it is added or signed in"),
        "{}",
        limit.render()
    );
    let untimed = Hold::ProviderLimit {
        retry_not_before: None,
        gate: None,
    };
    assert!(
        untimed
            .render()
            .contains("sooner when an account is added or signed in"),
        "{}",
        untimed.render()
    );
    assert_eq!(
        limit.qualifier(),
        format!("held: provider limit until {at}")
    );
    assert_eq!(Hold::Tasks { pending: 1 }.qualifier(), "waiting: 1 task");
}

#[tokio::test(flavor = "current_thread")]
async fn an_escalate_to_a_turn_with_no_stoppable_run_reports_the_failure() {
    let orch = test_orchestrator(migrated_db().await);
    let db = orch.db.local.clone();
    seed_run(&db, "run-1", "job-1").await;
    set_head_turn(&db, "job-1", "running", None).await;
    db.execute("UPDATE runs SET status = 'complete' WHERE id = 'run-1'", ())
        .await
        .unwrap();
    seed_message(&orch, "interrupt").await;

    nudge_job_for_urgency(&orch, "job-1", DeliveryUrgency::Interrupt)
        .expect_err("a running turn with no stoppable run cannot be interrupted");
}

#[tokio::test(flavor = "current_thread")]
async fn a_direct_queued_against_an_ending_turn_is_left_for_the_turn_end_flush() {
    let orch = test_orchestrator(migrated_db().await);
    let db = orch.db.local.clone();
    seed_run(&db, "run-1", "job-1").await;
    set_head_turn(&db, "job-1", "running", None).await;
    seed_waking_push(&db, "job-1").await;

    assert_eq!(
        nudge_job_for_urgency(&orch, "job-1", DeliveryUrgency::Steer).unwrap(),
        NudgeOutcome::QueuedForActiveTurn
    );
    db.execute(
        "UPDATE turns SET state = 'interrupted', end_reason = 'provider_failure', ended_at = 2
              WHERE id = 't-head'",
        (),
    )
    .await
    .unwrap();
    let pending = collect_pending_for_flush(&db, "run-1")
        .expect("the turn-end flush must see the push the nudge left queued");
    assert_eq!(pending.job_id, "job-1");
    assert_eq!(
        orchestrator::attention_push::list_pending(&db, "job-1")
            .await
            .unwrap()
            .len(),
        1,
        "nothing sealed it into the ended turn"
    );
}

#[tokio::test(flavor = "current_thread")]
async fn a_direct_arriving_after_the_turn_end_flush_takes_the_idle_path() {
    let orch = test_orchestrator(migrated_db().await);
    let db = orch.db.local.clone();
    seed_run(&db, "run-1", "job-1").await;
    set_head_turn(&db, "job-1", "interrupted", None).await;
    assert_eq!(
        collect_pending_for_flush(&db, "run-1")
            .err()
            .unwrap()
            .decline,
        FlushDecline::NothingPending
    );
    seed_waking_push(&db, "job-1").await;

    let outcome = nudge_job_for_urgency(&orch, "job-1", DeliveryUrgency::Steer);
    assert!(
        !matches!(outcome, Ok(NudgeOutcome::QueuedForActiveTurn)),
        "{outcome:?}"
    );
}

async fn seed_thread_head(db: &LocalDb) {
    seed_thread_session_run(db).await;
    db.execute_script(
        "INSERT INTO sessions(id, job_id, backend, status, sequence, created_at, updated_at)
               VALUES('sess-1','job-thread','claude','open',1,1,1);
             UPDATE jobs SET current_session_id='sess-1' WHERE id='job-thread';
             UPDATE runs SET session_id='sess-1' WHERE id='run-1';
             INSERT INTO turns(id, session_id, run_id, job_id, sequence, state, start_reason, created_at, started_at, updated_at)
               VALUES('turn-1','sess-1','run-1','job-thread',1,'complete','initial',1,1,1);
             UPDATE jobs SET current_turn_id='turn-1' WHERE id='job-thread';",
    )
    .await
    .unwrap();
}

async fn seed_agent_direct(db: &LocalDb, id: &str, key: &str) {
    db.execute(
        "INSERT INTO messages (id, channel_type, sender_name, content, created_at, urgency, wake_cause)
             VALUES (?1, 'direct', 'cairn://p/proj/1/1/coordinator', 'rebase now', 1, 'queue', 'addressed')",
        params![id],
    )
    .await
    .unwrap();
    db.execute(
        "INSERT INTO message_recipients (message_id, position, recipient_job_id, recipient_run_id, created_at)
             VALUES (?1, 0, 'job-thread', 'run-1', 1)",
        params![id],
    )
    .await
    .unwrap();
    orchestrator::attention_push::push(
        db,
        "job-thread",
        "cairn://p/proj/t/thread",
        orchestrator::attention_push::Wake::Wake,
        orchestrator::attention_push::Boundary::Event,
        key,
    )
    .await
    .unwrap();
}

async fn end_head_turn(db: &LocalDb, state: &str, end_reason: Option<String>) {
    db.execute(
        "UPDATE turns SET state = ?1, end_reason = ?2 WHERE id = 'turn-1'",
        params![state, end_reason],
    )
    .await
    .unwrap();
}

const AWAITS_CONTINUE: [cairn_core::models::TurnEndReason; 5] = [
    cairn_core::models::TurnEndReason::ProviderRetryTerminal,
    cairn_core::models::TurnEndReason::ProviderDepletedToolInFlight,
    cairn_core::models::TurnEndReason::CodexServerLostToolOutstanding,
    cairn_core::models::TurnEndReason::CodexPooledInterruptUnconfirmed,
    cairn_core::models::TurnEndReason::CodexPooledResumeFailed,
];

#[tokio::test(flavor = "current_thread")]
async fn only_operator_input_releases_a_turn_that_awaits_continue() {
    use cairn_core::execution::jobs::WakeCause;
    let db = migrated_db().await;
    seed_thread_head(&db).await;
    seed_agent_direct(&db, "m-agent", "direct:m-agent").await;

    for reason in AWAITS_CONTINUE {
        assert!(reason.awaits_explicit_continue(), "{reason}");
        for run_status in ["live", "exited"] {
            db.execute(
                "UPDATE runs SET status = ?1 WHERE id = 'run-1'",
                params![run_status],
            )
            .await
            .unwrap();
            end_head_turn(&db, "interrupted", Some(reason.to_string())).await;
            let declined = collect_pending_for_flush(&db, "run-1")
                .err()
                .expect("an agent's direct must not resume a turn awaiting Continue");
            assert_eq!(
                declined.decline,
                FlushDecline::AwaitsContinue,
                "{reason} {run_status}"
            );
            assert_eq!(describe_hold(&db, "job-thread").await, Some(Hold::Continue));
        }
    }
    assert_eq!(
        orchestrator::attention_push::list_pending(&db, "job-thread")
            .await
            .unwrap()
            .len(),
        1,
        "the held direct stays queued"
    );
    assert_eq!(Hold::Continue.qualifier(), "held: needs continue");

    end_head_turn(&db, "complete", None).await;
    let ordinary = collect_pending_for_flush(&db, "run-1")
        .expect("an agent's direct still wakes an ordinary idle turn");
    assert_eq!(ordinary.cause, WakeCause::Addressed);
    assert_eq!(describe_hold(&db, "job-thread").await, None);

    end_head_turn(
        &db,
        "failed",
        Some(cairn_core::models::TurnEndReason::ProviderRetryTerminal.to_string()),
    )
    .await;
    let relayed = orchestrator::attention_push::direct_push_key(
        "m-relay",
        Some(cairn_attention::push::DirectTrigger::Operator("m-op")),
    );
    seed_agent_direct(&db, "m-relay", &relayed).await;
    let operator = collect_pending_for_flush(&db, "run-1")
        .expect("the operator's relayed thread input releases the gate");
    assert_eq!(operator.cause, WakeCause::Operator);

    db.execute(
        "DELETE FROM attention_pushes WHERE key = ?1",
        params![relayed.as_str()],
    )
    .await
    .unwrap();
    assert!(collect_pending_for_flush(&db, "run-1").is_err());
    cairn_core::execution::jobs::lifecycle::enqueue_continuation_message(
        &db,
        "job-thread",
        "the permission was answered but not performed",
        Some("perm-1"),
    )
    .unwrap();
    let notice = collect_pending_for_flush(&db, "run-1")
        .err()
        .expect("a generated queued notice must not release the gate");
    assert_eq!(notice.decline, FlushDecline::AwaitsContinue);

    cairn_core::messages::queued::enqueue_idempotent_attributed(
        &db,
        "job-thread",
        "carry on",
        DeliveryUrgency::Queue,
        "req-op",
        &cairn_common::identity::PrincipalRef::Machine {
            device_id: "desktop".into(),
        },
        None,
    )
    .unwrap();
    let queued = collect_pending_for_flush(&db, "run-1")
        .expect("a queued operator message releases the gate");
    assert_eq!(queued.cause, WakeCause::Operator);
}

#[tokio::test(flavor = "current_thread")]
async fn an_agent_direct_waits_for_the_operator_and_rides_the_continued_turn() {
    use cairn_core::execution::jobs::WakeCause;
    let orch = test_orchestrator(migrated_db().await);
    let db = orch.db.local.clone();
    seed_thread_head(&db).await;
    db.execute("UPDATE runs SET status = 'exited' WHERE id = 'run-1'", ())
        .await
        .unwrap();
    end_head_turn(
        &db,
        "failed",
        Some(cairn_core::models::TurnEndReason::CodexServerLostToolOutstanding.to_string()),
    )
    .await;
    seed_agent_direct(&db, "m-agent", "direct:m-agent").await;
    let turns = "SELECT COUNT(*) FROM turns WHERE job_id = 'job-thread'";

    assert_eq!(
        nudge_job_for_urgency(&orch, "job-thread", DeliveryUrgency::Queue).unwrap(),
        NudgeOutcome::Held(Hold::Continue)
    );
    let refused = cairn_core::execution::jobs::continue_job_impl(
        WakeCause::Addressed,
        &orch,
        "job-thread",
        None,
        None,
        None,
    )
    .unwrap_err();
    assert!(refused.contains("explicit continuation"), "{refused}");
    assert_eq!(count(&db, turns).await, 1);

    cairn_core::execution::jobs::lifecycle::enqueue_continuation_message(
        &db,
        "job-thread",
        "the permission was answered but not performed",
        Some("perm-1"),
    )
    .unwrap();
    assert_eq!(
        nudge_job_for_urgency(&orch, "job-thread", DeliveryUrgency::Queue).unwrap(),
        NudgeOutcome::Held(Hold::Continue)
    );
    assert_eq!(count(&db, turns).await, 1);

    cairn_core::messages::queued::enqueue_idempotent_attributed(
        &db,
        "job-thread",
        "carry on",
        DeliveryUrgency::Queue,
        "req-op",
        &cairn_common::identity::PrincipalRef::Machine {
            device_id: "desktop".into(),
        },
        None,
    )
    .unwrap();
    assert_eq!(
        nudge_job_for_urgency(&orch, "job-thread", DeliveryUrgency::Queue).unwrap(),
        NudgeOutcome::Resumed
    );
    assert_eq!(count(&db, turns).await, 2);
    assert!(
        orchestrator::attention_push::list_pending(&db, "job-thread")
            .await
            .unwrap()
            .is_empty(),
        "the operator's turn carries the agent's direct"
    );
}

#[tokio::test(flavor = "current_thread")]
async fn only_the_operator_launches_past_a_gated_provider_limit_hold() {
    use cairn_core::execution::jobs::WakeCause;
    for gate in [
        cairn_attention::wakes::provider_limits::RESUME_GATE_TOOL_IN_FLIGHT,
        cairn_attention::wakes::provider_limits::RESUME_GATE_LAUNCH_FAILED,
    ] {
        let orch = test_orchestrator(migrated_db().await);
        let db = orch.db.local.clone();
        seed_thread_head(&db).await;
        db.execute_script(
            "UPDATE turns SET state = 'yielded', yield_reason = 'provider_limit' WHERE id = 'turn-1';",
        )
        .await
        .unwrap();
        db.execute(
            "INSERT INTO provider_limit_holds
                   (id, job_id, run_id, turn_id, backend, retry_not_before, boundary_source, resume_gate, created_at, updated_at)
                 VALUES ('hold-1', 'job-thread', 'run-1', 'turn-1', 'claude', 1, 'rate_limit_event', ?1, 1, 1)",
            params![gate],
        )
        .await
        .unwrap();
        let turns = "SELECT COUNT(*) FROM turns WHERE job_id = 'job-thread'";
        seed_agent_direct(&db, "m-agent", "direct:m-agent").await;
        let held = collect_pending_for_flush(&db, "run-1")
            .err()
            .expect("an agent's direct must not wake a gated hold");
        assert_eq!(held.decline, FlushDecline::SelfSuspended, "{gate}");

        let refused = cairn_core::execution::jobs::continue_job_impl(
            WakeCause::Addressed,
            &orch,
            "job-thread",
            None,
            None,
            None,
        )
        .unwrap_err();
        assert!(
            refused.contains("explicit continuation"),
            "{gate}: {refused}"
        );
        assert_eq!(count(&db, turns).await, 1, "{gate}");

        let relayed = orchestrator::attention_push::direct_push_key(
            "m-relay",
            Some(cairn_attention::push::DirectTrigger::Operator("m-op")),
        );
        seed_agent_direct(&db, "m-relay", &relayed).await;
        assert_eq!(
            nudge_job_for_urgency(&orch, "job-thread", DeliveryUrgency::Queue).unwrap(),
            NudgeOutcome::Resumed,
            "{gate}: the operator's relayed thread input releases the hold"
        );
        assert_eq!(count(&db, turns).await, 2, "{gate}");
        assert!(
            orchestrator::attention_push::list_pending(&db, "job-thread")
                .await
                .unwrap()
                .is_empty(),
            "{gate}: the operator's turn carries the agent's direct"
        );
    }
}

#[tokio::test(flavor = "current_thread")]
async fn an_active_supply_hold_owns_relaunch_until_it_resolves() {
    for kind in ["resume", "launch"] {
        let orch = test_orchestrator(migrated_db().await);
        let db = orch.db.local.clone();
        seed_thread_head(&db).await;
        if kind == "launch" {
            db.execute(
                "UPDATE jobs SET status = 'pending' WHERE id = 'job-thread'",
                (),
            )
            .await
            .unwrap();
        }
        seed_supply_hold(&db, "job-thread", kind, Some("run-1"), Some("turn-1"), None).await;
        cairn_core::messages::queued::enqueue_async(
            &db,
            "job-thread",
            "steer while held",
            DeliveryUrgency::Steer,
        )
        .await
        .unwrap();
        let turns = "SELECT COUNT(*) FROM turns WHERE job_id = 'job-thread'";

        let declined = collect_pending_for_flush(&db, "run-1")
            .err()
            .expect("a supply-held job is not flushed");
        assert_eq!(declined.decline, FlushDecline::SupplyHeld, "{kind}");
        let held = nudge_job_for_urgency(&orch, "job-thread", DeliveryUrgency::Steer).unwrap();
        assert!(
            matches!(held, NudgeOutcome::Held(Hold::NoSupply { .. })),
            "{kind}: {held:?}"
        );
        assert_eq!(count(&db, turns).await, 1, "{kind}: nothing relaunched");
        if kind == "launch" {
            orchestrator::lifecycle::stop_job(&orch, "job-thread").unwrap();
            assert_eq!(count(&db, turns).await, 1, "stop must not start a turn");
            assert_eq!(
                db.query_opt_text(
                    "SELECT content FROM queued_messages
                         WHERE job_id='job-thread' AND delivered_at IS NULL",
                    (),
                )
                .await
                .unwrap()
                .as_deref(),
                Some("steer while held"),
            );
            continue;
        }

        db.execute(
            "UPDATE provider_limit_holds SET state = 'resolved', resolved_at = 2",
            (),
        )
        .await
        .unwrap();
        assert!(collect_pending_for_flush(&db, "run-1").is_ok(), "{kind}");
        assert_eq!(
            nudge_job_for_urgency(&orch, "job-thread", DeliveryUrgency::Queue).unwrap(),
            NudgeOutcome::Resumed,
            "a resolved hold resumes normally"
        );
        assert_eq!(count(&db, turns).await, 2);
    }
}

#[tokio::test(flavor = "current_thread")]
async fn senders_see_the_cli_update_reason() {
    let orch = test_orchestrator(migrated_db().await);
    let db = orch.db.local.clone();
    seed_thread_head(&db).await;
    seed_supply_hold(
        &db,
        "job-thread",
        "resume",
        Some("run-1"),
        Some("turn-1"),
        None,
    )
    .await;
    let reason = "Codex CLI is updating";
    db.execute(
        "UPDATE provider_limit_holds SET subject = ?1, observed_text = ?2 WHERE id = 'hold-1'",
        params![
            cairn_attention::wakes::provider_limits::integration_update_subject("codex/model"),
            reason
        ],
    )
    .await
    .unwrap();

    let NudgeOutcome::Held(hold) =
        nudge_job_for_urgency(&orch, "job-thread", DeliveryUrgency::Steer).unwrap()
    else {
        panic!("the update should hold the message");
    };
    let rendered = hold.render();
    assert!(rendered.contains(reason), "{rendered}");
    assert!(!rendered.contains("integration_update:"), "{rendered}");
}

async fn seed_supply_hold(
    db: &LocalDb,
    job_id: &str,
    kind: &str,
    run_id: Option<&str>,
    turn_id: Option<&str>,
    gate: Option<&str>,
) {
    db.execute(
        "INSERT INTO provider_limit_holds
               (id, job_id, run_id, turn_id, backend, boundary_source, kind, resume_gate, subject, created_at, updated_at)
             VALUES ('hold-1', ?1, ?2, ?3, 'codex', 'unknown', ?4, ?5, 'its codex model', 1, 1)",
        params![job_id, run_id, turn_id, kind, gate],
    )
    .await
    .unwrap();
}

#[tokio::test(flavor = "current_thread")]
async fn a_gated_supply_hold_holds_agent_input_and_yields_to_the_operator() {
    let orch = test_orchestrator(migrated_db().await);
    let db = orch.db.local.clone();
    seed_thread_head(&db).await;
    seed_supply_hold(
        &db,
        "job-thread",
        "resume",
        Some("run-1"),
        Some("turn-1"),
        Some(cairn_attention::wakes::provider_limits::RESUME_GATE_LAUNCH_FAILED),
    )
    .await;
    let turns = "SELECT COUNT(*) FROM turns WHERE job_id = 'job-thread'";
    seed_agent_direct(&db, "m-agent", "direct:m-agent").await;

    let held = collect_pending_for_flush(&db, "run-1")
        .err()
        .expect("an agent's direct does not release a gated hold");
    assert_eq!(held.decline, FlushDecline::AwaitsContinue);
    let nudged = nudge_job_for_urgency(&orch, "job-thread", DeliveryUrgency::Steer).unwrap();
    assert!(
        matches!(
            nudged,
            NudgeOutcome::Held(Hold::ProviderLimit {
                gate: Some(ProviderLimitGate::LaunchFailed),
                ..
            })
        ),
        "{nudged:?}"
    );
    assert_eq!(count(&db, turns).await, 1);

    let relayed = orchestrator::attention_push::direct_push_key(
        "m-relay",
        Some(cairn_attention::push::DirectTrigger::Operator("m-op")),
    );
    seed_agent_direct(&db, "m-relay", &relayed).await;
    assert_eq!(
        nudge_job_for_urgency(&orch, "job-thread", DeliveryUrgency::Queue).unwrap(),
        NudgeOutcome::Resumed,
        "the operator's relayed input releases the gated hold"
    );
    assert_eq!(count(&db, turns).await, 2);
}

#[tokio::test(flavor = "current_thread")]
async fn a_launch_held_job_without_a_run_is_not_launched_by_a_nudge() {
    let orch = test_orchestrator(migrated_db().await);
    let db = orch.db.local.clone();
    db.execute_script(
        "INSERT INTO projects (id, workspace_id, name, key, repo_path, created_at, updated_at)
               VALUES ('proj-1','default','P','proj','/tmp/p',1,1);
             INSERT INTO jobs (id, project_id, node_name, uri_segment, status, created_at, updated_at)
               VALUES ('job-new','proj-1','fresh','fresh','pending',1,1);
             INSERT INTO sessions(id, job_id, backend, status, sequence, created_at, updated_at)
               VALUES('sess-new','job-new','codex','open',1,1,1);
             UPDATE jobs SET current_session_id='sess-new' WHERE id='job-new';",
    )
    .await
    .unwrap();
    seed_supply_hold(&db, "job-new", "launch", None, None, None).await;
    cairn_core::messages::queued::enqueue_async(&db, "job-new", "go", DeliveryUrgency::Steer)
        .await
        .unwrap();

    let held = nudge_job_for_urgency(&orch, "job-new", DeliveryUrgency::Steer).unwrap();
    assert!(
        matches!(held, NudgeOutcome::Held(Hold::NoSupply { .. })),
        "{held:?}"
    );
    assert_eq!(
        count(&db, "SELECT COUNT(*) FROM runs WHERE job_id='job-new'").await,
        0
    );
    assert_eq!(
        count(&db, "SELECT COUNT(*) FROM turns WHERE job_id='job-new'").await,
        0
    );

    db.execute(
        "UPDATE jobs SET status = 'cancelled' WHERE id = 'job-new'",
        (),
    )
    .await
    .unwrap();
    let refused = nudge_job_for_urgency(&orch, "job-new", DeliveryUrgency::Steer).unwrap();
    assert!(
        matches!(refused, NudgeOutcome::Refused(_)),
        "a refusal outranks a stale hold: {refused:?}"
    );
}

#[tokio::test(flavor = "current_thread")]
async fn a_nudge_to_an_idle_recipient_reports_the_turn_it_started() {
    let orch = test_orchestrator(migrated_db().await);
    let db = orch.db.local.clone();
    seed_thread_head(&db).await;
    cairn_core::messages::queued::enqueue_async(
        &db,
        "job-thread",
        "are you there?",
        DeliveryUrgency::Queue,
    )
    .await
    .unwrap();

    assert_eq!(
        nudge_job_for_urgency(&orch, "job-thread", DeliveryUrgency::Queue).unwrap(),
        NudgeOutcome::Resumed
    );
}

#[tokio::test(flavor = "current_thread")]
async fn collect_pending_resumes_idle_agent_with_review_backed_by_confirmed_create_pr() {
    let db = migrated_db().await;
    seed_run(&db, "run-1", "job-1").await;
    set_head_turn(&db, "job-1", "complete", None).await;
    db.execute_script(
        "INSERT INTO artifacts
               (id, job_id, artifact_type, schema_version, data, version, output_name, confirmed, created_at, updated_at)
             VALUES('a-pr','job-1','create-pr',1,'{}',1,'create-pr',1,1,1);",
    )
    .await
    .unwrap();
    orchestrator::attention_push::push(
        &db,
        "job-1",
        "cairn://p/proj/42",
        orchestrator::attention_push::Wake::Wake,
        orchestrator::attention_push::Boundary::Event,
        "review:cairn://p/proj/42",
    )
    .await
    .unwrap();

    let pending = collect_pending_for_flush(&db, "run-1")
        .expect("an idle coordinator whose review is backed by a confirmed create-pr must resume");
    assert_eq!(pending.job_id, "job-1");
}

#[tokio::test(flavor = "current_thread")]
async fn flush_declines_a_cancelled_job_with_an_open_session() {
    let db = migrated_db().await;
    seed_run(&db, "run-1", "job-1").await;
    seed_waking_push(&db, "job-1").await;
    set_head_turn(&db, "job-1", "complete", None).await;
    db.execute_script(
        "INSERT INTO sessions(id, job_id, backend, status, sequence, created_at, updated_at)
               VALUES('sess-1','job-1','claude','open',1,1,1);
             UPDATE jobs SET current_session_id='sess-1' WHERE id='job-1';",
    )
    .await
    .unwrap();
    assert!(
        collect_pending_for_flush(&db, "run-1").is_ok(),
        "the fixture resumes before the cancel"
    );

    db.execute("UPDATE jobs SET status='cancelled' WHERE id='job-1'", ())
        .await
        .unwrap();

    assert!(collect_pending_for_flush(&db, "run-1").is_err());
}

#[tokio::test(flavor = "current_thread")]
async fn collect_pending_does_not_resume_for_passive_notice_only() {
    let db = migrated_db().await;
    seed_run(&db, "run-1", "job-1").await;
    seed_side_channel_notice(
        &db,
        "job-1",
        "cairn://p/p/9/1/child",
        "user pinged the child",
    )
    .await;

    assert_eq!(
        orchestrator::wakes::peek_pending_live_side_channel_for_job(&db, "job-1")
            .await
            .unwrap()
            .len(),
        1,
        "the fixture must be deliverable before testing that the flush leaves it alone"
    );
    assert!(
        collect_pending_for_flush(&db, "run-1").is_err(),
        "passive side-channel notices must not trigger flush-on-idle resumes"
    );

    let still_pending =
        cairn_core::messages::side_channel::claim_pending_side_channel_for_job_async(&db, "job-1")
            .await
            .unwrap();
    assert_eq!(still_pending.len(), 1);
}

#[tokio::test(flavor = "current_thread")]
async fn collect_pending_resumes_for_stranded_queued_message_but_keeps_prompt_empty() {
    let db = migrated_db().await;
    seed_run(&db, "run-1", "job-1").await;
    cairn_core::messages::queued::enqueue_async(
        &db,
        "job-1",
        "please also add a test",
        cairn_core::messages::queued::Delivery::Queue,
    )
    .await
    .unwrap();

    let pending = collect_pending_for_flush(&db, "run-1")
        .expect("a queued user message should trigger a resume");
    assert_eq!(pending.job_id, "job-1");
    assert_eq!(pending.queued_count, 1);

    let still_pending = cairn_core::messages::queued::claim_all_for_job_async(&db, "job-1")
        .await
        .unwrap();
    assert_eq!(still_pending.len(), 1);
}

#[tokio::test(flavor = "current_thread")]
async fn stop_target_prefers_process_holding_run_over_newest_row() {
    let orch = test_orchestrator(migrated_db().await);
    let db = orch.db.local.clone();
    seed_run(&db, "run-process", "job-1").await;
    db.execute(
        "INSERT INTO runs(id, project_id, job_id, status, created_at, updated_at) VALUES('run-newest','proj-1','job-1','live',2,2)",
        (),
    )
    .await
    .unwrap();
    let handle = RunHandle::new(
        Arc::new(Mutex::new(None)),
        Arc::new(Mutex::new(Some(
            cairn_models::session::claude::ClaudeControl::boxed(Box::new(Vec::<u8>::new())),
        ))),
        Some("sess-process".to_string()),
        Some("job-1".to_string()),
    );
    orch.process_state
        .processes
        .lock()
        .unwrap()
        .register("run-process".to_string(), handle);

    assert_eq!(
        orchestrator::lifecycle::live_run_id_for_job(&orch, "job-1").as_deref(),
        Some("run-process")
    );
}

#[tokio::test(flavor = "current_thread")]
async fn interrupt_owns_flush_without_backend_ack_and_delivers_once_in_same_session() {
    let orch = test_orchestrator(migrated_db().await);
    let db = orch.db.local.clone();
    seed_thread_session_run(&db).await;
    db.execute_script(
        "INSERT INTO sessions(id, job_id, backend, status, sequence, created_at, updated_at)
               VALUES('sess-1','job-thread','claude','open',1,1,1);
             UPDATE jobs SET current_session_id='sess-1' WHERE id='job-thread';
             UPDATE runs SET session_id='sess-1' WHERE id='run-1';
             INSERT INTO turns(id, session_id, run_id, job_id, sequence, state, start_reason, created_at, started_at, updated_at)
               VALUES('turn-1','sess-1','run-1','job-thread',1,'running','initial',1,1,1);
             UPDATE jobs SET current_turn_id='turn-1' WHERE id='job-thread';",
    )
    .await
    .unwrap();
    let mut handle = RunHandle::new(
        Arc::new(Mutex::new(None)),
        Arc::new(Mutex::new(Some(
            cairn_models::session::claude::ClaudeControl::boxed(Box::new(Vec::<u8>::new())),
        ))),
        Some("sess-1".to_string()),
        Some("job-thread".to_string()),
    );
    handle.begin_turn("turn-1");
    orch.process_state
        .processes
        .lock()
        .unwrap()
        .register("run-1".to_string(), handle);

    cairn_core::messages::queued::enqueue_async(
        &db,
        "job-thread",
        "interrupt now",
        DeliveryUrgency::Interrupt,
    )
    .await
    .unwrap();

    nudge_job_for_urgency(&orch, "job-thread", DeliveryUrgency::Interrupt)
        .expect("synchronous interrupt flush should resume without an abort acknowledgement");
    let delivered = count(
        &db,
        "SELECT COUNT(*) FROM queued_messages WHERE job_id='job-thread' AND delivered_at IS NOT NULL",
    )
    .await;
    assert_eq!(delivered, 1);
    assert_eq!(
        db.query_one(
            "SELECT current_session_id FROM jobs WHERE id='job-thread'",
            (),
            |row| row.text(0)
        )
        .await
        .unwrap(),
        "sess-1"
    );
    let event_count = count(
        &db,
        "SELECT COUNT(*) FROM events WHERE json_extract(data, '$.queued_message_id') IS NOT NULL",
    )
    .await;
    nudge_job_for_urgency(&orch, "job-thread", DeliveryUrgency::Interrupt).unwrap();
    assert_eq!(
        count(
            &db,
            "SELECT COUNT(*) FROM events WHERE json_extract(data, '$.queued_message_id') IS NOT NULL"
        )
        .await,
        event_count
    );
}

async fn seed_workflow_job_with_pending(db: &LocalDb, with_run: bool) {
    db.execute_script(
        "INSERT INTO projects (id, workspace_id, name, key, repo_path, created_at, updated_at)
               VALUES ('proj-1','default','Test Project','proj','/tmp/test-repo',1,1);
             INSERT INTO jobs (id, project_id, node_name, uri_segment, status, agent_config_id, created_at, updated_at)
               VALUES ('job-wf','proj-1','Flow','flow','running','workflow',1,1);
             INSERT INTO sessions(id, job_id, backend, status, sequence, created_at, updated_at)
               VALUES('sess-wf','job-wf','claude','open',1,1,1);
             UPDATE jobs SET current_session_id='sess-wf' WHERE id='job-wf';",
    )
    .await
    .unwrap();
    if with_run {
        db.execute_script(
            "INSERT INTO runs (id, project_id, job_id, session_id, status, created_at, updated_at)
                   VALUES ('run-wf','proj-1','job-wf','sess-wf','live',1,1);",
        )
        .await
        .unwrap();
    }
    cairn_core::messages::queued::enqueue_async(
        db,
        "job-wf",
        "a background agent() child settled",
        DeliveryUrgency::Steer,
    )
    .await
    .unwrap();
}

async fn workflow_job_untouched(db: &LocalDb, runs: i64) {
    assert_eq!(
        count(db, "SELECT COUNT(*) FROM runs WHERE job_id='job-wf'").await,
        runs,
        "no successor run is minted for a workflow job"
    );
    assert_eq!(
        count(
            db,
            "SELECT COUNT(*) FROM queued_messages WHERE job_id='job-wf' AND delivered_at IS NULL"
        )
        .await,
        1,
        "nothing queued for it is claimed"
    );
}

#[tokio::test(flavor = "current_thread")]
async fn a_workflow_job_is_refused_by_the_flush_and_every_nudge() {
    let orch = test_orchestrator(migrated_db().await);
    let db = orch.db.local.clone();
    seed_workflow_job_with_pending(&db, true).await;

    assert!(matches!(
        flush_on_idle(&orch, "run-wf", None),
        Ok(FlushOutcome::Declined(FlushDecline::Refused(
            DeliveryRefusal::WorkflowRuntime
        )))
    ));
    assert_eq!(
        nudge_job_for_urgency(&orch, "job-wf", DeliveryUrgency::Steer).unwrap(),
        NudgeOutcome::Refused(DeliveryRefusal::WorkflowRuntime)
    );
    workflow_job_untouched(&db, 1).await;

    db.execute_script(
        "INSERT INTO turns(id, session_id, run_id, job_id, sequence, state, start_reason, created_at, started_at, updated_at)
               VALUES('turn-wf','sess-wf','run-wf','job-wf',1,'running','initial',1,1,1);
             UPDATE jobs SET current_turn_id='turn-wf' WHERE id='job-wf';",
    )
    .await
    .unwrap();
    assert_eq!(
        nudge_job_for_urgency(&orch, "job-wf", DeliveryUrgency::Interrupt).unwrap(),
        NudgeOutcome::Refused(DeliveryRefusal::WorkflowRuntime)
    );
    assert_eq!(
        db.query_one("SELECT state FROM turns WHERE id='turn-wf'", (), |row| row
            .text(0))
            .await
            .unwrap(),
        "running"
    );
    workflow_job_untouched(&db, 1).await;
}

#[tokio::test(flavor = "current_thread")]
async fn a_workflow_job_without_a_run_is_not_resumed_by_a_nudge() {
    let orch = test_orchestrator(migrated_db().await);
    let db = orch.db.local.clone();
    seed_workflow_job_with_pending(&db, false).await;

    assert_eq!(
        nudge_job_for_urgency(&orch, "job-wf", DeliveryUrgency::Steer).unwrap(),
        NudgeOutcome::Refused(DeliveryRefusal::WorkflowRuntime)
    );
    workflow_job_untouched(&db, 0).await;
}

#[tokio::test(flavor = "current_thread")]
async fn the_launch_funnel_refuses_a_workflow_job_by_name() {
    let orch = test_orchestrator(migrated_db().await);
    let db = orch.db.local.clone();
    seed_workflow_job_with_pending(&db, true).await;

    cairn_core::execution::jobs::continue_job_impl(
        cairn_core::execution::jobs::WakeCause::Addressed,
        &orch,
        "job-wf",
        None,
        None,
        None,
    )
    .expect_err("a workflow job is not resumed");
    workflow_job_untouched(&db, 1).await;
}

#[tokio::test]
async fn a_closed_session_outranks_the_bare_cancelled_refusal() {
    let db = cairn_core_base::storage::migrated_test_db("delivery-refusal-order.db").await;
    db.execute_script(
        "INSERT INTO projects (id, workspace_id, name, key, repo_path, created_at, updated_at)
               VALUES ('proj-1','default','P','proj','/tmp/p',1,1);
             INSERT INTO jobs(id, project_id, status, current_session_id, created_at, updated_at)
               VALUES ('closed-cancelled','proj-1','cancelled','s-closed',1,1),
                      ('open-cancelled','proj-1','cancelled','s-open',1,1),
                      ('open-complete','proj-1','complete','s-live',1,1);
             INSERT INTO sessions(id, job_id, backend, status, terminal_reason, sequence, created_at, updated_at)
               VALUES ('s-closed','closed-cancelled','claude','closed','issue_merged',1,1,1),
                      ('s-open','open-cancelled','claude','open',NULL,1,1,1),
                      ('s-live','open-complete','claude','open',NULL,1,1,1);",
    )
    .await
    .unwrap();

    for (job, expected) in [
        (
            "closed-cancelled",
            Some(DeliveryRefusal::SessionRefusesTurns),
        ),
        ("open-complete", None),
    ] {
        assert_eq!(delivery_refusal(&db, job).await.unwrap(), expected, "{job}");
    }
}

#[tokio::test(flavor = "current_thread")]
async fn a_message_to_a_builder_that_never_started_opens_no_turn() {
    let orch = test_orchestrator(migrated_db().await);
    let db = orch.db.local.clone();
    db.execute_script(
        "INSERT INTO projects (id, workspace_id, name, key, repo_path, default_branch, created_at, updated_at)
               VALUES ('proj-1','default','Test Project','proj','/tmp/test-repo','main',1,1);
             INSERT INTO issues (id, project_id, number, title, status, attention, created_at, updated_at)
               VALUES ('issue-1','proj-1',7318,'Held','active','none',1,1);
             INSERT INTO executions (id, recipe_id, issue_id, project_id, status, started_at, seq, snapshot)
               VALUES ('exec-1','build','issue-1','proj-1','running',1,1,'{\"branchTarget\":\"new\"}');
             INSERT INTO jobs (id, execution_id, recipe_node_id, issue_id, project_id, node_name, uri_segment,
                               status, agent_config_id, branch, base_branch, created_at, updated_at)
               VALUES ('job-held','exec-1','builder','issue-1','proj-1','Builder','builder',
                       'pending','build',NULL,'main',1,1);
             INSERT INTO sessions(id, job_id, backend, status, sequence, created_at, updated_at)
               VALUES('sess-held','job-held','claude','open',1,1,1);
             UPDATE jobs SET current_session_id='sess-held' WHERE id='job-held';",
    )
    .await
    .unwrap();
    cairn_core::messages::queued::enqueue_async(&db, "job-held", "^", DeliveryUrgency::Queue)
        .await
        .unwrap();

    let untouched = || async {
        assert_eq!(
            count(&db, "SELECT COUNT(*) FROM runs WHERE job_id='job-held'").await,
            0,
            "no run is minted for a node that never started"
        );
        assert_eq!(
            count(&db, "SELECT COUNT(*) FROM turns WHERE job_id='job-held'").await,
            0,
            "no turn is opened on its base branch"
        );
        assert_eq!(
            count(
                &db,
                "SELECT COUNT(*) FROM queued_messages WHERE job_id='job-held' AND delivered_at IS NULL"
            )
            .await,
            1,
            "the message stays queued for its first turn"
        );
        assert_eq!(
            db.query_one("SELECT status FROM jobs WHERE id='job-held'", (), |row| row
                .text(0))
                .await
                .unwrap(),
            "pending"
        );
    };

    match nudge_job_for_urgency(&orch, "job-held", DeliveryUrgency::Queue).unwrap() {
        NudgeOutcome::Declined(reason) => assert!(
            reason.contains("not started") && reason.contains("stays queued"),
            "{reason}"
        ),
        other => panic!("a never-started node must not be resumed: {other:?}"),
    }
    untouched().await;

    cairn_core::execution::jobs::continue_job_impl(
        cairn_core::execution::jobs::WakeCause::Addressed,
        &orch,
        "job-held",
        None,
        None,
        None,
    )
    .expect_err("the funnel every resume shares refuses it too");
    untouched().await;
}
