use cairn_core::internal::agent_process::process::RunHandle;
use cairn_core::internal::execution::jobs::lifecycle::drain_resume_pushes;
use cairn_core::internal::execution::jobs::lifecycle::testing::*;
use cairn_core::internal::execution::jobs::lifecycle::ReseedDecision;
use cairn_core::internal::execution::jobs::lifecycle::SessionBoundary;
use cairn_core::internal::execution::jobs::lifecycle::THREAD_SEED_HEADER;
use cairn_core::internal::orchestrator::Orchestrator;
use cairn_core_base::storage::migrated_test_db;
use cairn_db::turso::params;
use cairn_models::continuation::{
    decide_continue_action, prefix_cache_state, window_pressure_reached, ContinueAction,
    PrefixCacheState, ResumeBackend,
};
use std::sync::{Arc, Mutex};

#[tokio::test(flavor = "current_thread")]
async fn a_passive_push_to_a_crashed_thread_run_rides_the_next_resume_inline() {
    let orch = test_orchestrator(migrated_test_db("passive-push-crashed-run").await);
    let db = orch.db.local.clone();
    db.execute_script(
        "INSERT INTO workspaces(id,name,created_at,updated_at) VALUES('w','W',1,1);
         INSERT INTO projects(id,workspace_id,name,key,repo_path,created_at,updated_at) VALUES('p','w','P','p','/tmp/p',1,1);
         INSERT INTO threads(id,project_id,name,created_at,updated_at) VALUES('t','p','ux',1,1);
         INSERT INTO jobs(id,project_id,thread_id,status,uri_segment,created_at,updated_at) VALUES('j','p','t','running','thread',1,1);
         INSERT INTO runs(id,job_id,project_id,status,created_at,updated_at) VALUES('r1','j','p','live',1,1);",
    )
    .await
    .unwrap();
    db.write(|conn| {
        Box::pin(async move {
            cairn_attention::direct::insert_system_direct_push_with_message_id_conn(
                conn,
                "j",
                "r1",
                "tenet #7 approved: keep main green",
                cairn_core::messages::queued::DeliveryUrgency::Passive,
                Some("tenet-verdict:tenet-7"),
                "verdict-message",
            )
            .await?;
            Ok(())
        })
    })
    .await
    .unwrap();
    db.execute_script(
        "UPDATE runs SET status='crashed', exit_reason='crash' WHERE id='r1';
         INSERT INTO runs(id,job_id,project_id,status,created_at,updated_at) VALUES('r2','j','p','live',2,2);",
    )
    .await
    .unwrap();

    let (pushes, prompt, _) = drain_resume_pushes(&orch, &db, "j").await.unwrap();

    assert_eq!(pushes.len(), 1, "{pushes:?}");
    let prompt = prompt.expect("the passive push renders into the resume prompt");
    assert!(
        prompt.starts_with("Attention update (passive): cairn://p/p/t/ux"),
        "{prompt}"
    );
    assert!(
        prompt.contains("[Direct message from system] tenet #7 approved: keep main green"),
        "{prompt}"
    );
}

async fn cold_opening_line(orch: &Orchestrator) -> serde_json::Value {
    let stdin = Arc::new(Mutex::new(Vec::new()));
    let _backend = {
        let stdin = stdin.clone();
        cairn_core::internal::orchestrator::session::install_orchestrator_test_session_backend(
            orch,
            move || Box::new(RegisteringBackend(stdin.clone())),
        )
    };
    let launcher = orch.clone();
    tokio::task::spawn_blocking(move || {
        cairn_core::internal::execution::jobs::lifecycle::continue_job_impl(
            cairn_core::internal::execution::jobs::WakeCause::Addressed,
            &launcher,
            "j",
            None,
            None,
            None,
        )
    })
    .await
    .unwrap()
    .expect("the continuation is admitted");
    assert_eq!(settled_admission(orch).await, ("active".to_string(), None));
    let sent = String::from_utf8(stdin.lock().unwrap().clone()).unwrap();
    let lines: Vec<&str> = sent.lines().collect();
    assert_eq!(
        lines.len(),
        1,
        "a cold start sends one opening line: {sent}"
    );
    serde_json::from_str(lines[0]).unwrap()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_job_that_never_ran_changes_provider_without_a_transcript() {
    let orch = idle_cold_job("never-run-provider-change").await;
    let db = orch.db.local.clone();
    db.execute_script(
        "DELETE FROM events; DELETE FROM turns; DELETE FROM runs;
         UPDATE jobs SET current_turn_id=NULL, model='gpt-5.6-sol' WHERE id='j';",
    )
    .await
    .unwrap();
    cairn_core::messages::queued::enqueue_idempotent_attributed(
        &db,
        "j",
        "ship it",
        cairn_core::messages::queued::Delivery::Queue,
        "operator-send",
        &cairn_common::identity::PrincipalRef::Machine {
            device_id: "fixture".into(),
        },
        None,
    )
    .unwrap();

    let line = cold_opening_line(&orch).await;
    assert!(line.to_string().contains("ship it"), "{line}");
    assert_eq!(
        db.query_opt_text(
            "SELECT s.backend FROM jobs j JOIN sessions s ON s.id=j.current_session_id
              WHERE j.id='j'",
            (),
        )
        .await
        .unwrap()
        .as_deref(),
        Some("codex")
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_cold_start_is_sent_synthetic_unless_it_serves_the_operator() {
    const BATCH_NOTICE: &str = "Your run batch finished.";
    for (case, carried, synthetic) in [
        ("operator", &["ship it"][..], false),
        ("peer", &["please look"][..], true),
        ("notice", &[BATCH_NOTICE][..], true),
        ("mixed", &["ship it", "please look"][..], true),
    ] {
        let orch = idle_cold_job(&format!("cold-opening-author-{case}")).await;
        if matches!(case, "operator" | "mixed") {
            cairn_core::messages::queued::enqueue_idempotent_attributed(
                &orch.db.local,
                "j",
                "ship it",
                cairn_core::messages::queued::Delivery::Queue,
                "operator-send",
                &cairn_common::identity::PrincipalRef::Machine {
                    device_id: "fixture".into(),
                },
                None,
            )
            .unwrap();
        }
        if matches!(case, "peer" | "mixed") {
            direct_message(&orch, "m-peer", Some("peer-run")).await;
        }
        if case == "notice" {
            orch.db
                .local
                .write(|conn| {
                    Box::pin(async move {
                        cairn_core::internal::runs::batches::detached::queue_notice(
                            conn,
                            "j",
                            "req-1",
                            BATCH_NOTICE,
                            chrono::Utc::now().timestamp(),
                        )
                        .await
                    })
                })
                .await
                .unwrap();
        }
        let opening = cold_opening_line(&orch).await;
        let text = opening["message"]["content"].to_string();
        for content in carried {
            assert!(
                text.contains(content),
                "{case}: {content:?} not in {opening}"
            );
        }
        assert_eq!(
            opening.get("isSynthetic").cloned(),
            synthetic.then_some(serde_json::Value::Bool(true)),
            "{case}: {opening}"
        );
        assert_eq!(
            text.contains("<operator-message"),
            case == "mixed",
            "{case}: {opening}"
        );
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_warm_process_overtaking_a_queued_cold_wake_receives_the_prepared_prompt() {
    use cairn_core_base::storage::RowExt as _;
    for with_push in [false, true] {
        let mut orch = idle_cold_job(&format!("warm-overtakes-cold-wake-{with_push}")).await;
        orch.startup_readiness = cairn_core::internal::orchestrator::StartupReadiness::pending();
        if with_push {
            direct_message(&orch, "m-peer", Some("peer-run")).await;
        }
        continue_cold(
            &orch,
            None,
            Some(
                cairn_core::internal::execution::jobs::lifecycle::ResumeContext {
                    suppress_user_event: true,
                    suppress_self_suspend_note: true,
                    ..Default::default()
                },
            ),
        )
        .await;
        let (cold_run, prompt, holders, briefings) = orch
            .db
            .local
            .query_opt(
                "SELECT p.run_id, p.prompt,
                        (SELECT COUNT(*) FROM events e WHERE e.turn_id=p.turn_id AND json_extract(e.data,'$.content')=p.prompt),
                        (SELECT COUNT(*) FROM events e WHERE e.turn_id=p.turn_id AND e.event_type='attention:briefing')
                   FROM prepared_ordinary_launches p WHERE p.job_id='j'",
                (),
                |row| Ok((row.text(0)?, row.text(1)?, row.i64(2)?, row.i64(3)?)),
            )
            .await
            .unwrap()
            .expect("the wake is prepared");
        assert_eq!(holders, 0, "no event on the turn holds the prepared prompt");
        assert_eq!(briefings, i64::from(with_push));

        orch.db
            .local
            .execute(
                "INSERT INTO runs(id,job_id,session_id,status,started_at,start_mode,created_at,updated_at) VALUES('warm','j','sess-a','live',5,'resume',5,5)",
                (),
            )
            .await
            .unwrap();
        let stdin = Arc::new(Mutex::new(Vec::new()));
        orch.process_state
            .register_process(
                "warm".into(),
                RunHandle::new(
                    Arc::new(Mutex::new(None)),
                    Arc::new(Mutex::new(Some(
                        cairn_models::session::claude::ClaudeControl::boxed(Box::new(
                            CapturedStdin(stdin.clone()),
                        )),
                    ))),
                    Some("sess-a".into()),
                    Some("j".into()),
                ),
            )
            .unwrap();
        orch.process_state.transition_to_warm("warm");
        orch.mark_startup_recovery_ready();

        let (state, detail) = settled_admission(&orch).await;
        assert_eq!(
            (state.as_str(), detail.as_deref()),
            (
                "cancelled",
                Some("warm process won queued cold launch race")
            ),
            "with_push={with_push}: the warm process takes the wake"
        );
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(20);
        let cold_outcome = loop {
            let outcome = orch
                .db
                .local
                .query_opt(
                    "SELECT status || ':' || COALESCE(exit_reason, '') FROM runs WHERE id=?1",
                    (cold_run.clone(),),
                    |row| row.text(0),
                )
                .await
                .unwrap()
                .expect("the cold run");
            if outcome != "starting:" || std::time::Instant::now() >= deadline {
                break outcome;
            }
            tokio::time::sleep(std::time::Duration::from_millis(20)).await;
        };
        assert_eq!(cold_outcome, "exited:warm_race_reused");
        let sent = String::from_utf8(stdin.lock().unwrap().clone()).unwrap();
        let escaped = serde_json::to_string(&prompt).unwrap();
        assert!(
            sent.contains(&escaped[1..escaped.len() - 1]),
            "with_push={with_push}: the warm process must be sent the prepared prompt {prompt:?}, got {sent:?}"
        );
    }
}

#[cfg(unix)]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_warm_pooled_codex_process_overtaking_a_queued_cold_wake_receives_the_prepared_prompt() {
    use cairn_core::credentials::{ApiProvider, ProviderAuth};
    use cairn_core_base::storage::RowExt as _;
    use cairn_models::{codex::app_server::AppServerClient, session::codex::CodexControl};
    use cairn_session::backends::codex::pool::{
        split_concrete_key, AttachRefused, AttachmentKind, TestPoolHost,
    };

    let mut orch = idle_cold_job("pooled-codex-overtakes-cold-wake").await;
    orch.startup_readiness = cairn_core::internal::orchestrator::StartupReadiness::pending();
    orch.db
        .local
        .execute_script(
            "UPDATE jobs SET model='gpt-5.4' WHERE id='j';
             UPDATE sessions SET backend='codex', backend_id='native-thread' WHERE id='sess-a';",
        )
        .await
        .unwrap();
    std::fs::create_dir_all(&orch.config_dir).unwrap();
    orch.add_account(
        ApiProvider::OpenAI,
        "Codex test account".into(),
        ProviderAuth::ApiKey {
            value: "sk-test-warm-pool".into(),
        },
        None,
    )
    .unwrap();
    orch.run_bearers.mark_callback_socket_live();
    direct_message(&orch, "m-peer", Some("peer-run")).await;
    continue_cold(
        &orch,
        None,
        Some(
            cairn_core::internal::execution::jobs::lifecycle::ResumeContext {
                suppress_user_event: true,
                suppress_self_suspend_note: true,
                ..Default::default()
            },
        ),
    )
    .await;
    let (cold_run, prompt, holders, briefings) = orch
            .db
            .local
            .query_opt(
                "SELECT p.run_id, p.prompt,
                        (SELECT COUNT(*) FROM events e WHERE e.turn_id=p.turn_id AND json_extract(e.data,'$.content')=p.prompt),
                        (SELECT COUNT(*) FROM events e WHERE e.turn_id=p.turn_id AND e.event_type='attention:briefing')
                   FROM prepared_ordinary_launches p WHERE p.job_id='j'",
                (),
                |row| Ok((row.text(0)?, row.text(1)?, row.i64(2)?, row.i64(3)?)),
            )
            .await
            .unwrap()
            .expect("the wake is prepared");
    assert_eq!(holders, 0, "no event on the turn holds the prepared prompt");
    assert_eq!(briefings, 1);

    orch.db
            .local
            .execute(
                "INSERT INTO runs(id,job_id,session_id,status,started_at,start_mode,created_at,updated_at) VALUES('warm','j','sess-a','live',5,'resume',5,5)",
                (),
            )
            .await
            .unwrap();
    let key = orch
        .db
        .local
        .query_opt(
            "SELECT COALESCE(json_extract(r.claim_json,'$.serverInstanceKey'),
                         json_extract(r.claim_json,'$.server_instance_key'))
           FROM runtime_admission_requests r
           JOIN prepared_ordinary_launches p USING(request_id)
          WHERE p.run_id=?1 AND r.state='queued' AND p.route='pooled'
                AND json_extract(p.session_start_json,'$.kind')='resume'
                AND json_extract(p.session_start_json,'$.backend_id')='native-thread'",
            (cold_run.clone(),),
            |row| row.text(0),
        )
        .await
        .unwrap()
        .expect("the wake is queued for pooled admission");
    assert!(split_concrete_key(&key).1.is_none());

    let requests = Arc::new(Mutex::new(Vec::new()));
    let (client, _server_notifications) = AppServerClient::for_test_with_notifications(
        |request| match request["method"].as_str() {
            Some("turn/start") => Ok(serde_json::json!({"result":{"turn":{"id":"provider-turn"}}})),
            Some("thread/goal/get") => Ok(serde_json::json!({"result":{"goal":null}})),
            Some("thread/unsubscribe") => {
                Ok(serde_json::json!({"result":{"status":"unsubscribed"}}))
            }
            method => Err(format!("unexpected app-server method {method:?}")),
        },
        requests.clone(),
    );
    let client = Arc::new(client);
    let pool = orch.codex_pool();
    let mut ticket = pool.reserve_slot(&key);
    let server = pool
        .start_shard(&mut ticket, |_| {
            Ok((client.clone(), Arc::new(TestPoolHost::default())))
        })
        .unwrap();
    drop(ticket);
    let provider_turn = Arc::new(Mutex::new(None));
    let (attachment, _notifications) = server
        .attach_for_test(
            "native-thread",
            AttachmentKind::Session,
            Some("warm"),
            Some("sess-a"),
            provider_turn.clone(),
        )
        .unwrap();
    assert!(attachment.is_current());
    assert!(matches!(
        pool.reserve_resume_slot(&key, "native-thread"),
        Err(AttachRefused::Held(_))
    ));

    let mut handle = RunHandle::new(
        Arc::new(Mutex::new(None)),
        Arc::new(Mutex::new(Some(Box::new(CodexControl::new(
            client,
            "native-thread".into(),
            "/tmp/p".into(),
            None,
            None,
            None,
            provider_turn,
        ))))),
        Some("sess-a".into()),
        Some("j".into()),
    );
    handle.backend = Some("codex".into());
    handle.model = Some("gpt-5.4".into());
    handle.pooled_thread = Some(Arc::new(attachment));
    orch.process_state
        .register_process("warm".into(), handle)
        .unwrap();
    orch.process_state.transition_to_warm("warm");
    orch.mark_startup_recovery_ready();

    let (state, detail) = settled_admission(&orch).await;
    assert_eq!(
        (state.as_str(), detail.as_deref()),
        (
            "cancelled",
            Some("warm process won queued cold launch race")
        ),
        "the pooled warm process takes the wake"
    );
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(20);
    let cold_outcome = loop {
        let outcome = orch
            .db
            .local
            .query_opt(
                "SELECT status || ':' || COALESCE(exit_reason, '') FROM runs WHERE id=?1",
                (cold_run.clone(),),
                |row| row.text(0),
            )
            .await
            .unwrap()
            .expect("the cold run");
        if outcome != "starting:" || std::time::Instant::now() >= deadline {
            break outcome;
        }
        tokio::time::sleep(std::time::Duration::from_millis(20)).await;
    };
    assert_eq!(cold_outcome, "exited:warm_race_reused");
    let requests = requests.lock().unwrap();
    let start = requests
        .iter()
        .find(|request| request["method"] == "turn/start")
        .expect("the warm app-server receives a turn");
    assert_eq!(start["params"]["threadId"], "native-thread");
    assert!(
        start["params"]["input"]
            .as_array()
            .unwrap()
            .iter()
            .any(|item| item["text"]
                .as_str()
                .is_some_and(|text| text.contains(&prompt))),
        "the warm turn must carry the prepared prompt {prompt:?}, got {start}"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn manual_compaction_carries_channel_cursor_through_rotation() {
    let orch = test_orchestrator(migrated_test_db("manual-compaction-channel-cursor").await);
    let db = orch.db.local.clone();
    db.execute_script(
        "INSERT INTO workspaces(id, name, created_at, updated_at) VALUES('w','W',1,1);
         INSERT INTO projects(id, workspace_id, name, key, repo_path, created_at, updated_at)
           VALUES('p','w','P','proj','/tmp/p',1,1);
         INSERT INTO jobs(id, project_id, status, current_session_id, created_at, updated_at)
           VALUES('j','p','running','s1',1,1);
         INSERT INTO sessions(id, job_id, backend, status, sequence, channel_cursor_rowid, created_at, updated_at)
           VALUES('s1','j','claude','open',1,42,1,1);
         INSERT INTO runs(id, job_id, project_id, session_id, status, created_at, updated_at)
           VALUES('r1','j','p','s1','exited',1,1);
         INSERT INTO events(id, run_id, session_id, sequence, timestamp, event_type, data, created_at)
           VALUES('e1','r1','s1',1,1,'assistant','{\"type\":\"assistant\",\"content\":\"prior work\"}',1);",
    )
    .await
    .unwrap();

    let source = cairn_core::sessions::queries::get(&db, "s1").await.unwrap();
    let job = db
        .read(|conn| {
            Box::pin(async move {
                cairn_core::internal::execution::jobs::load_job_conn(conn, "j")
                    .await?
                    .ok_or_else(|| {
                        cairn_core_base::storage::DbError::Row("job not found".to_string())
                    })
            })
        })
        .await
        .unwrap();

    let outcome = cairn_core::internal::execution::jobs::lifecycle::force_session_reseed(
        &orch,
        &db,
        &job,
        &source,
        Some("claude"),
        cairn_core::sessions::queries::RotationReason::Reseed,
        None,
    )
    .expect("the manual digest action composes history and rotates the session");
    let cursor = db
        .query_opt_i64(
            "SELECT channel_cursor_rowid FROM sessions WHERE id = ?1",
            params![outcome.new_session_id.as_str()],
        )
        .await
        .unwrap();
    assert_eq!(cursor, Some(42));
}

async fn thread_with_foldable_history(
    name: &str,
) -> (Orchestrator, Arc<cairn_core_base::storage::LocalDb>) {
    let (orch, db) = node_with_a_provider_request(name).await;
    db.execute_script(
        "INSERT INTO threads(id, project_id, name, status, attention, created_at, updated_at)
           VALUES('t','p','general','active','none',1,1);
         UPDATE jobs SET thread_id = 't' WHERE id = 'j';",
    )
    .await
    .unwrap();

    let child_uri = "cairn://p/p/41";
    let body = "tool output a resumed conversation would re-send verbatim\n".repeat(480);
    for turn in 0..8i64 {
        let turn_id = format!("turn-{turn}");
        db.execute(
            "INSERT INTO turns(id, session_id, sequence, state, created_at, updated_at)
             VALUES(?1, 's1', ?2, 'complete', ?2, ?2)",
            params![turn_id.clone(), turn + 1],
        )
        .await
        .unwrap();
        db.execute(
            "INSERT INTO events(id, run_id, session_id, turn_id, sequence, timestamp,
                                event_type, data, parent_tool_use_id, created_at)
             VALUES(?1, 'r1', 's1', ?2, ?3, 0, 'user', ?4, NULL, 0)",
            params![
                format!("e-user-{turn}"),
                turn_id.clone(),
                turn * 10 + 100,
                serde_json::json!({ "content": format!("check on {child_uri}") }).to_string(),
            ],
        )
        .await
        .unwrap();
        db.execute(
            "INSERT INTO events(id, run_id, session_id, turn_id, sequence, timestamp,
                                event_type, data, parent_tool_use_id, created_at)
             VALUES(?1, 'r1', 's1', ?2, ?3, 0, 'tool_result', ?4, NULL, 0)",
            params![
                format!("e-tool-{turn}"),
                turn_id,
                turn * 10 + 101,
                serde_json::json!({ "toolResult": body, "toolName": "run" }).to_string(),
            ],
        )
        .await
        .unwrap();
    }

    cairn_core_base::threads::compaction::mark_child_terminal(
        &db,
        "j",
        &cairn_core_base::threads::compaction::ChildMark {
            child_issue_id: "child-41".to_string(),
            child_issue_uri: child_uri.to_string(),
            child_title: "Settled child".to_string(),
            final_status: "merged".to_string(),
            marked_at: 1,
        },
    )
    .await
    .unwrap();

    (orch, db)
}

async fn compaction_trigger(db: &Arc<cairn_core_base::storage::LocalDb>) -> Option<String> {
    db.query_opt(
        "SELECT trigger FROM thread_compactions WHERE job_id = 'j'
          ORDER BY generation DESC LIMIT 1",
        (),
        |row| cairn_core_base::storage::RowExt::text(row, 0),
    )
    .await
    .unwrap()
}

#[tokio::test(flavor = "current_thread")]
async fn a_cold_thread_with_foldable_chapters_compacts() {
    use cairn_core::sessions::queries::get as get_session;

    let (orch, db) = thread_with_foldable_history("cold-thread-compacts").await;
    let job = cairn_core::internal::execution::jobs::persistence::load_job(
        db.clone(),
        "j".to_string(),
        "cold thread compacts",
    )
    .await
    .unwrap();
    let session = get_session(&db, "s1").await.unwrap();

    let occupancy =
        cairn_core::internal::execution::jobs::lifecycle::session_occupancy(&orch, "s1");
    assert!(
        !window_pressure_reached(occupancy, orch.get_settings().thread_compact_threshold),
        "the fixture reached window pressure, so this would prove nothing: {occupancy:?}"
    );

    let now = 2 * 60 * 60;
    let prefix_cache = cache_state_at(&db, now).await;
    assert_eq!(prefix_cache, PrefixCacheState::Cold);

    let ReseedDecision::Rebuilt(outcome, Some(decision)) =
        cairn_core::internal::execution::jobs::lifecycle::attempt_session_reseed(
            &orch,
            &db,
            &job,
            &session,
            now,
            Some("claude"),
            prefix_cache.into(),
        )
    else {
        panic!("a cold thread with settled history to fold must compact, and say why");
    };

    assert!(outcome.seed_content.contains(THREAD_SEED_HEADER));
    assert_eq!(decision.decision, "digest_reseed");
    assert_eq!(decision.cache_state, "cold");
    assert!(decision.reseed_skipped.is_none());

    assert_eq!(compaction_trigger(&db).await.as_deref(), Some("expiry"));

    assert_ne!(outcome.new_session_id, "s1");
    let replaced = get_session(&db, "s1").await.unwrap();
    assert_eq!(
        replaced.terminal_reason.as_deref(),
        Some("rotated_cache_expiry")
    );
    assert_eq!(
        db.query_opt(
            "SELECT current_session_id FROM jobs WHERE id = 'j'",
            (),
            |row| cairn_core_base::storage::RowExt::text(row, 0)
        )
        .await
        .unwrap()
        .as_deref(),
        Some(outcome.new_session_id.as_str())
    );

    let raw = SessionBoundary::digest_reseed("claude".into(), outcome.seed_content.len())
        .with_cache(Some(decision))
        .raw();
    assert_eq!(raw["kind"], "digest_reseed");
    assert!(raw["seedBytes"].as_u64().unwrap() > 0);
    assert_eq!(raw["cacheState"], "cold");
    assert!(raw["reseedSkipped"].is_null());
}

async fn session_events(
    db: &Arc<cairn_core_base::storage::LocalDb>,
    session: &str,
) -> Vec<(String, String, String)> {
    use cairn_core_base::storage::RowExt as _;
    db.query_all(
        "SELECT id, event_type, data FROM events WHERE session_id = ?1 ORDER BY rowid",
        params![session.to_string()],
        |row| Ok((row.text(0)?, row.text(1)?, row.text(2)?)),
    )
    .await
    .unwrap()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_status_in_a_thread_seed_is_never_rewritten_when_its_target_changes() {
    const HEADING: &str = "## Pointers in this record";
    const BATCH: &str = "cairn://p/p/t/tracker/batches/159";
    const RAN_COMMIT: &str = "b313e89820c1bcd0b3cfa35cca3e4522feefda43";

    async fn read_status(orch: &Orchestrator, address: &str) -> String {
        cairn_mcp::handlers::read::batch::testing::read_batch_envelope(
            orch,
            serde_json::json!([format!("{address}?status")]),
        )
        .await
        .text
    }

    let (orch, db) = thread_with_foldable_history("seed-status-prefix").await;
    let thread = format!("seed-status-{}", uuid::Uuid::new_v4());
    db.execute_script(format!(
        "INSERT INTO threads(id, project_id, name, status, attention, created_at, updated_at)
           VALUES('{thread}','p','tracker','active','none',1,1);
         UPDATE jobs SET thread_id = '{thread}' WHERE id = 'j';
         UPDATE threads SET session_job_id = 'j' WHERE id = '{thread}';"
    ))
    .await
    .unwrap();
    cairn_core_base::threads::testing::seed_record(&db, &thread)
        .await
        .execute(
            "UPDATE intent SET working = 'Tracking cairn://p/p/77; measured in cairn://p/p/t/tracker/batches/159.' WHERE id = 1",
            (),
        )
        .await
        .unwrap();
    db.execute_script(
        "INSERT INTO issues(id, project_id, number, title, status, attention, created_at, updated_at, closed_at)
           VALUES('tracked','p',77,'Tracked work','closed','none',1,1,1704067200);
         UPDATE issues SET parent_thread_id = (SELECT thread_id FROM jobs WHERE id = 'j')
           WHERE id = 'tracked';
         INSERT INTO issues(id, project_id, number, title, status, created_at, updated_at, parent_issue_id)
           VALUES ('slice-merged','p',78,'Shipped slice','merged',1,1,'tracked'),
                  ('slice-active','p',79,'Current slice','active',1,1,'tracked'),
                  ('slice-backlog','p',80,'Planned slice','backlog',1,1,'tracked'),
                  ('nested','p',81,'Nested work','closed',1,1,'slice-active');
         INSERT INTO issues(id, project_id, number, title, status, created_at, updated_at, closed_at, parent_thread_id)
           VALUES('leaf','p',82,'Standalone leaf','closed',1,1,1704067200,(SELECT thread_id FROM jobs WHERE id = 'j'));
         UPDATE runs SET status = 'exited' WHERE id = 'r1';
         UPDATE events SET created_at = -7200 WHERE id = 'e-request';
         UPDATE sessions SET last_model_request_at = -7200 WHERE id = 's1';",
    )
    .await
    .unwrap();

    db.execute_script(
        "INSERT INTO run_batch_requests
             (request_id, job_id, run_id, project_id, received_ms, label, machine, started_ms, ended_ms, \"end\", number)
           VALUES ('measurement', 'j', 'r1', 'p', 1798262003000, 'logical-log census', 'local',
                   1798262012000, 1798262004000, 'detached', 159);",
    )
    .await
    .unwrap();
    let settlement = serde_json::json!({
        "request": cairn_core::internal::callback::types::McpCallbackRequest::default(),
        "cwd": "/tmp/p",
        "tool_use_id": "toolu_measurement",
        "snapshot_attribution": {"ran_commit": RAN_COMMIT, "branch": "main", "current_commit": null},
        "placed_on": {"executor_id": "local", "name": "local"}
    });
    db.execute(
        "INSERT INTO run_batch_detached
             (request_id, job_id, run_id, label, state, reason, created_ms, settled_ms, verdict, settlement_json, output)
           VALUES ('measurement', 'j', 'r1', 'logical-log census', 'settled', 'call answered early',
                   1798262003000, 1798262900732, 'succeeded', ?1, 'private measurement body')",
        params![settlement.to_string()],
    )
    .await
    .unwrap();

    let assert_summary = |text: &str, resolved: &str, statuses: &[&str]| {
        let line = text
            .lines()
            .find(|line| line.contains(resolved))
            .unwrap_or_else(|| panic!("missing {resolved} in {text}"));
        let summary = line.split_once(resolved).unwrap().1;
        for status in statuses {
            assert!(summary.split(" · ").any(|part| part == *status), "{line}");
        }
    };
    let assert_census = |seed: &str, resolved, statuses: &[&str]| {
        let census = seed
            .split_once("## Children\n")
            .unwrap_or_else(|| panic!("{seed}"))
            .1
            .split("\n## ")
            .next()
            .unwrap();
        let parent = census
            .lines()
            .find(|line| line.contains("`cairn://p/p/77`") && line.contains("Tracked work"))
            .unwrap_or_else(|| panic!("{census}"));
        assert_summary(parent, resolved, statuses);
        let leaf = census
            .lines()
            .find(|line| line.contains("`cairn://p/p/82`") && line.contains("Standalone leaf"))
            .unwrap_or_else(|| panic!("{census}"));
        assert!(
            leaf.contains("closed") && !leaf.contains("resolved"),
            "{leaf}"
        );
        for number in 78..=81 {
            assert!(
                !census.contains(&format!("`cairn://p/p/{number}`")),
                "{census}"
            );
        }
    };
    let read = |uri: &'static str| {
        let orch = &orch;
        async move {
            cairn_mcp::handlers::read::batch::testing::read_batch_envelope(
                orch,
                serde_json::json!([uri]),
            )
            .await
            .text
        }
    };
    let issue = read("cairn://p/p/77").await;
    let family = issue
        .split_once("## family\n")
        .unwrap_or_else(|| panic!("{issue}"))
        .1
        .split("\n## ")
        .next()
        .unwrap();
    let header = family
        .lines()
        .find(|line| line.starts_with("Children: "))
        .unwrap_or_else(|| panic!("{family}"));
    let initial = ["1 merged", "1 active", "1 backlog"];
    assert_summary(header, "1/3 resolved", &initial);
    for child in [
        "- [p-78](cairn://p/p/78) Shipped slice — merged",
        "- [p-79](cairn://p/p/79) Current slice — active",
        "- [p-80](cairn://p/p/80) Planned slice — backlog",
    ] {
        assert!(family.lines().any(|line| line == child), "{family}");
    }
    assert!(
        !family.contains("Nested work") && !family.contains("Standalone leaf"),
        "{family}"
    );
    let status = read("cairn://p/p/77?status").await;
    assert_summary(&status, "1/3 resolved", &initial);
    let leaf = read("cairn://p/p/82").await;
    assert!(
        leaf.contains("Standalone leaf") && !leaf.contains("Children:"),
        "{leaf}"
    );
    let leaf_status = read("cairn://p/p/82?status").await;
    assert!(
        leaf_status.contains("Standalone leaf")
            && leaf_status.contains("closed")
            && !leaf_status.contains("resolved"),
        "{leaf_status}"
    );

    let sent = Arc::new(Mutex::new(Vec::new()));
    let _backend = {
        let sent = sent.clone();
        cairn_core::internal::orchestrator::session::install_orchestrator_test_session_backend(
            &orch,
            move || Box::new(RegisteringBackend(sent.clone())),
        )
    };
    let resume = |message: &'static str| {
        let orch = orch.clone();
        async move {
            let launcher = orch.clone();
            tokio::task::spawn_blocking(move || {
                cairn_core::internal::execution::jobs::lifecycle::continue_job_impl(
                    cairn_core::internal::execution::jobs::WakeCause::Addressed,
                    &launcher,
                    "j",
                    Some(cairn_core::internal::execution::jobs::ResumeMessage::operator(message)),
                    None,
                    None,
                )
            })
            .await
            .unwrap()
            .expect("the continuation is admitted");
            assert_eq!(settled_admission(&orch).await, ("active".to_string(), None));
        }
    };

    resume("first input").await;
    let session = current_session(&db).await;
    assert_ne!(session, "s1", "the cold thread was rebuilt");
    let prefix = sent.lock().unwrap().clone();
    let input: serde_json::Value = serde_json::from_slice(&prefix).unwrap();
    let opening = input["message"]["content"].as_str().unwrap();
    assert!(
        opening.contains(HEADING) && opening.contains("`cairn://p/p/77` · Tracked work · closed"),
        "{opening}"
    );
    let provenance = opening
        .lines()
        .find(|line| line.starts_with(&format!("- `{BATCH}`")))
        .unwrap_or_else(|| {
            panic!("the provider receives no separate batch provenance line:\n{opening}")
        });
    for fact in ["local", "succeeded", RAN_COMMIT, "2026-12-26 05:28"] {
        assert!(provenance.contains(fact), "{provenance}");
    }
    assert!(!opening.contains("private measurement body"), "{opening}");
    let status = read_status(&orch, BATCH).await;
    for fact in [
        "tracker",
        "local",
        "succeeded",
        RAN_COMMIT,
        "2026-12-26 05:28",
    ] {
        assert!(status.contains(fact), "{status}");
    }
    assert!(!status.contains("private measurement body"), "{status}");
    let pointer = opening
        .lines()
        .find(|line| line.contains("`cairn://p/p/77` · Tracked work · closed"))
        .unwrap_or_else(|| panic!("{opening}"));
    assert_summary(pointer, "1/3 resolved", &initial);
    assert_census(opening, "1/3 resolved", &initial);
    let recorded = session_events(&db, &session).await;
    assert!(recorded
        .iter()
        .any(|(_, kind, data)| kind == "user:seed" && data.contains(HEADING)));

    let run = orch
        .process_state
        .find_process_by_session(&session)
        .expect("the rebuilt session is running");
    orch.process_state.processes.lock().unwrap().remove(&run);
    let now = orch.services.clock.now();
    db.execute_script(format!(
        "UPDATE issues SET status = 'merged', merged_at = 1735689600 WHERE id = 'tracked';
         UPDATE issues SET status = 'done', done_at = 1735689600 WHERE id = 'slice-active';
         UPDATE sessions SET backend_id = 'native-2' WHERE id = '{session}';
         UPDATE turns SET state = 'complete' WHERE session_id = '{session}';
         INSERT INTO events(id, run_id, session_id, sequence, timestamp, event_type, data, created_at, input_tokens, output_tokens)
           SELECT 'e-reply', id, '{session}', 1000, {now}, 'assistant', '{{\"content\":\"on it\"}}', {now}, 1200, 300
             FROM runs WHERE session_id = '{session}' LIMIT 1;
         UPDATE runs SET status = 'exited' WHERE session_id = '{session}';"
    ))
    .await
    .unwrap();

    resume("second input").await;
    assert_eq!(
        current_session(&db).await,
        session,
        "the same session continues"
    );
    let stream = sent.lock().unwrap().clone();
    assert_eq!(
        &stream[..prefix.len()],
        &prefix[..],
        "what the provider already holds is unchanged"
    );
    let added = String::from_utf8(stream[prefix.len()..].to_vec()).unwrap();
    assert!(added.contains("second input"), "{added}");
    assert!(
        !added.contains(HEADING) && !added.contains("Tracked work"),
        "{added}"
    );
    let after = session_events(&db, &session).await;
    assert_eq!(
        &after[..recorded.len()],
        &recorded[..],
        "every stored event a replay reads is unchanged"
    );

    let updated = ["1 merged", "1 done", "1 backlog"];
    let status = read("cairn://p/p/77?status").await;
    assert!(
        status.contains("merged") && !status.contains("1/3 resolved"),
        "{status}"
    );
    assert_summary(&status, "2/3 resolved", &updated);
    let issue = read("cairn://p/p/77").await;
    let header = issue
        .lines()
        .find(|line| line.starts_with("Children: "))
        .unwrap_or_else(|| panic!("{issue}"));
    assert_summary(header, "2/3 resolved", &updated);
    assert!(
        issue.contains("Current slice — done") && !issue.contains("Current slice — active"),
        "{issue}"
    );
    let job = cairn_core::internal::execution::jobs::persistence::load_job(
        db.clone(),
        "j".into(),
        "fresh seed",
    )
    .await
    .unwrap();
    let observer = cairn_core::internal::execution::jobs::liveness::WorkObserver::nothing();
    let rebuilt = orch
        .resources()
        .compose_thread_seed_with_policy(&orch, &db, &job.id, now, Default::default(), &observer)
        .await
        .unwrap();
    assert!(
        rebuilt
            .content
            .contains("`cairn://p/p/77` · Tracked work · merged"),
        "{}",
        rebuilt.content
    );
    assert_census(&rebuilt.content, "2/3 resolved", &updated);
}

#[tokio::test(flavor = "current_thread")]
async fn armed_merge_status_reaches_artifact_issue_and_thread_seed() {
    use crate::callback_fixtures::read_resource;
    use cairn_core_base::merge_intents::{self, MergeIntentState, NewMergeIntent};

    const HEAD: &str = "ddeedd112233445566778899aabbccddeeff0011";
    const ARTIFACT: &str = "cairn://p/p/77/1/builder/create-pr";
    const JSON_URI: &str = "cairn://p/p/77/1/builder/create-pr?format=json";
    const STORED: &str = r#"{ "title": "Child PR", "body": "Ready for review" }"#;

    let (orch, db) = thread_with_foldable_history("armed-merge-surfaces").await;
    db.execute_script(format!(
        "INSERT INTO issues(id, project_id, number, title, status, attention, created_at, updated_at, parent_thread_id)
           VALUES('child','p',77,'Child','active','none',1,1,'t');
         INSERT INTO executions(id, recipe_id, issue_id, project_id, status, started_at, seq)
           VALUES('child-exec','ship','child','p','running',1,1);
         INSERT INTO jobs(id, execution_id, issue_id, project_id, status, uri_segment, node_name, created_at, updated_at)
           VALUES('child-job','child-exec','child','p','complete','builder','builder',1,1);
         INSERT INTO merge_requests(id, job_id, project_id, issue_id, title, source_branch, target_branch, status, opened_at, updated_at, is_local, head_sha)
           VALUES('child-pr','child-job','p','child','Child PR','child','main','open',1,1,1,'{HEAD}');
         INSERT INTO artifacts(id, job_id, artifact_type, output_name, data, confirmed, created_at, updated_at)
           VALUES('child-artifact','child-job','create-pr','create-pr','{STORED}',1,1,1);"
    ))
    .await
    .unwrap();

    assert_eq!(read_resource(&orch, JSON_URI).await, STORED);
    let intent = NewMergeIntent {
        id: "intent".into(),
        merge_request_id: "child-pr".into(),
        head_sha: HEAD.into(),
        actor_kind: "operator".into(),
        actor_identity: None,
        surface: "artifact".into(),
        notification_destination: String::new(),
        method: "squash".into(),
        precondition: None,
    };
    let write = |action, preview| cairn_core::internal::callback::types::McpCallbackRequest {
        callback_id: None,
        answer_bound_ms: None,
        thread_id: None,
        cwd: std::env::temp_dir().to_string_lossy().into_owned(),
        run_id: None,
        tool: "write".into(),
        payload: serde_json::json!({
            "preview": preview,
            "changes": [{
                "target": ARTIFACT,
                "mode": "patch",
                "payload": {"action": action}
            }]
        }),
        tool_use_id: None,
        origin: Some(cairn_common::protocol::DispatchOrigin::DesktopOperator),
    };
    let preview =
        cairn_mcp::handlers::write::handle_write(&orch, &write("merge_when_ready", true)).await;
    assert!(
        preview.contains("Would arm a head-pinned merge"),
        "{preview}"
    );
    assert!(merge_intents::get(&db, "child-pr").await.unwrap().is_none());

    let cancelled = NewMergeIntent {
        id: "cancelled-intent".into(),
        ..intent.clone()
    };
    assert!(merge_intents::arm(&db, &cancelled).await.unwrap());
    let reply =
        cairn_mcp::handlers::write::handle_write(&orch, &write("cancel_merge", false)).await;
    assert!(reply.contains("cancelled"), "{reply}");
    let settled = merge_intents::get(&db, "child-pr").await.unwrap().unwrap();
    assert_eq!(settled.state, MergeIntentState::Settled);
    assert!(settled.notified);

    assert!(merge_intents::arm(&db, &intent).await.unwrap());
    assert!(merge_intents::claim(&db, "child-pr", "intent")
        .await
        .unwrap());

    let json: serde_json::Value =
        serde_json::from_str(&read_resource(&orch, JSON_URI).await).unwrap();
    assert_eq!(json["title"], "Child PR");
    assert_eq!(json["body"], "Ready for review");
    assert_eq!(json["armed_merge"]["head_sha"], HEAD);
    assert_eq!(json["armed_merge"]["state"], "landing");
    assert_eq!(
        json["armed_merge"]["waiting_on"],
        serde_json::json!(["the landing result"])
    );

    let artifact = read_resource(&orch, ARTIFACT).await;
    assert!(artifact.contains("[merge_when_ready]"), "{artifact}");
    assert!(artifact.contains("[cancel_merge]"), "{artifact}");

    let expected = format!("Merge armed for `{HEAD}`; waiting on the landing result");
    for uri in [ARTIFACT, "cairn://p/p/77"] {
        let body = read_resource(&orch, uri).await;
        assert!(body.contains(&expected), "{uri}: {body}");
    }

    let observer = cairn_core::internal::execution::jobs::liveness::WorkObserver::nothing();
    let seed = orch
        .resources()
        .compose_thread_seed_with_policy(
            &orch,
            &db,
            "j",
            orch.services.clock.now(),
            Default::default(),
            &observer,
        )
        .await
        .unwrap();
    let children = seed.content.split("## Children").nth(1).unwrap();
    assert!(children.contains(&expected), "{children}");

    assert!(merge_intents::settle(
        &db,
        "child-pr",
        "intent",
        MergeIntentState::Landing,
        "cancelled",
    )
    .await
    .unwrap());
    assert_eq!(read_resource(&orch, JSON_URI).await, STORED);
    assert!(!read_resource(&orch, "cairn://p/p/77")
        .await
        .contains("Merge armed"));

    db.execute_script(format!(
        "INSERT INTO batch_merge_members(id,project_id,merge_request_id,execution_id,job_id,head_sha,
                merge_method,actor_kind,surface,notification_destination,enrolled_at,updated_at,
                status,batch_issue_id)
           VALUES('member','p','child-pr','child-exec','child-job','{HEAD}','squash','operator-ui',
                  'operator-ui','',1,1,'sealed','child');"
    ))
    .await
    .unwrap();
    let json: serde_json::Value =
        serde_json::from_str(&read_resource(&orch, JSON_URI).await).unwrap();
    assert_eq!(json["armed_merge"]["state"], "sealed");
    assert_eq!(json["armed_merge"]["batch_issue"], "cairn://p/p/77");
    let issue = read_resource(&orch, "cairn://p/p/77").await;
    assert!(
        issue.contains(&format!("Sealed at `{HEAD}` into cairn://p/p/77")),
        "{issue}"
    );
}

#[tokio::test(flavor = "current_thread")]
async fn a_standing_session_takes_thirty_continuations_without_rotating() {
    use cairn_core::sessions::queries::get as get_session;
    use cairn_core_base::storage::RowExt;

    let orch = test_orchestrator(migrated_test_db("standing-thread-canary").await);
    let db = orch.db.local.clone();
    db.execute_script(
        "INSERT INTO workspaces(id, name, created_at, updated_at) VALUES('w','W',1,1);
         INSERT INTO projects(id, workspace_id, name, key, repo_path, created_at, updated_at)
           VALUES('p','w','P','p','/tmp/p',1,1);
         INSERT INTO jobs(id, project_id, status, node_name, uri_segment,
                          current_session_id, model, created_at, updated_at)
           VALUES('j','p','blocked','builder','builder','s1','opus',1,1);
         INSERT INTO sessions(id, job_id, backend, backend_id, status, sequence, created_at, updated_at)
           VALUES('s1','j','claude','native-thread-1','open',1,1,1);
         INSERT INTO runs(id, job_id, session_id, status, created_at, updated_at)
           VALUES('r1','j','s1','live',1,1);",
    )
    .await
    .unwrap();

    // WHY: a cold spawn would need a provider account the test environment lacks.
    {
        let mut processes = orch.process_state.processes.lock().unwrap();
        let mut handle = RunHandle::new(
            Arc::new(Mutex::new(None)),
            Arc::new(Mutex::new(Some(
                cairn_models::session::claude::ClaudeControl::boxed(Box::new(Vec::<u8>::new())),
            ))),
            Some("s1".to_string()),
            Some("j".to_string()),
        );
        handle.transition_to_warm();
        handle.model = Some("opus".to_string());
        handle.backend = Some("claude".to_string());
        processes.register("r1".to_string(), handle);
    }

    let original = {
        let session = get_session(&db, "s1").await.unwrap();
        (session.id.clone(), session.backend_id.clone())
    };

    let occupancy = |used: i64| cairn_core::models::ContextTokenState {
        run_id: "r1".to_string(),
        session_id: Some("s1".to_string()),
        backend: "claude".to_string(),
        model: Some("opus".to_string()),
        used_tokens: used,
        context_window: Some(200_000),
        auto_compact_limit: None,
        reasoning_tokens: None,
        last_output_tokens: None,
        captured_at: 1,
        estimate: false,
    };
    orch.store_context_token_snapshot(occupancy(20_000));

    let job = cairn_core::internal::execution::jobs::persistence::load_job(
        db.clone(),
        "j".to_string(),
        "standing-thread canary",
    )
    .await
    .unwrap();

    let identity = |db: Arc<cairn_core_base::storage::LocalDb>| async move {
        let session = get_session(&db, "s1").await.unwrap();
        (session.id.clone(), session.backend_id.clone())
    };

    let mut now = 1_000_000_i64;
    for cycle in 0..30 {
        db.execute(
            "INSERT INTO events(id, run_id, session_id, sequence, timestamp, event_type, data, created_at, input_tokens, output_tokens)
             VALUES(?1, 'r1', 's1', ?2, ?3, 'assistant', '{}', ?3, 1200, 300)",
            params![format!("e{cycle}"), cycle as i64, now],
        )
        .await
        .unwrap();

        let session = get_session(&db, "s1").await.unwrap();
        let prefix_cache = prefix_cache_state(
            ResumeBackend::from_key(&session.backend),
            cairn_core::internal::execution::jobs::persistence::load_last_provider_request_for_session(db.clone(), "s1".to_string())
                .await
                .unwrap()
                .map(|last| last.at),
            now,
        );
        assert_eq!(
            prefix_cache,
            PrefixCacheState::Warm,
            "cycle {cycle} let a thread that just talked to the provider read as cold"
        );
        assert_eq!(
            decide_continue_action(
                &session.backend,
                session.backend_id.as_deref(),
                Some("claude"),
                prefix_cache,
                false
            ),
            ContinueAction::MaybeReseed,
            "cycle {cycle} changed how this session continues"
        );
        assert!(
            matches!(
                cairn_core::internal::execution::jobs::lifecycle::attempt_session_reseed(
                    &orch,
                    &db,
                    &job,
                    &session,
                    now,
                    Some("claude"),
                    prefix_cache.into()
                ),
                ReseedDecision::NativeResume(None)
            ),
            "cycle {cycle} rebuilt a session whose window was never measured as full"
        );

        assert_eq!(
            identity(db.clone()).await,
            original,
            "cycle {cycle} moved the session or its native thread"
        );

        now += 30 * 60;
    }

    let sessions = db
        .query_opt(
            "SELECT COUNT(*) FROM sessions WHERE job_id = 'j'",
            (),
            |row| row.i64(0),
        )
        .await
        .unwrap();
    assert_eq!(
        sessions,
        Some(1),
        "thirty continuations over seventy simulated hours minted a replacement conversation"
    );
    assert_eq!(
        db.query_opt(
            "SELECT current_session_id FROM jobs WHERE id = 'j'",
            (),
            |row| row.text(0)
        )
        .await
        .unwrap()
        .as_deref(),
        Some("s1")
    );

    orch.store_context_token_snapshot(occupancy(190_000));
    let session = get_session(&db, "s1").await.unwrap();
    let ReseedDecision::Rebuilt(rebuilt, decision) =
        cairn_core::internal::execution::jobs::lifecycle::attempt_session_reseed(
            &orch,
            &db,
            &job,
            &session,
            now,
            Some("claude"),
            PrefixCacheState::Warm.into(),
        )
    else {
        panic!("a session at 95% of its window must give something up");
    };
    assert_ne!(rebuilt.new_session_id, "s1");
    assert!(
        decision.is_none(),
        "a window-pressure rebuild recorded a cache decision: {decision:?}"
    );
    let raw = SessionBoundary::digest_reseed("claude".into(), rebuilt.seed_content.len())
        .with_cache(decision)
        .raw();
    assert_eq!(raw["kind"], "digest_reseed");
    for economics in [
        "decision",
        "cacheState",
        "reseedSkipped",
        "prefixBytes",
        "candidateSeedBytes",
        "savingsThreshold",
    ] {
        assert!(
            raw.get(economics).is_none(),
            "capacity boundary grew a `{economics}` field"
        );
    }
    assert_eq!(
        db.query_opt(
            "SELECT current_session_id FROM jobs WHERE id = 'j'",
            (),
            |row| row.text(0)
        )
        .await
        .unwrap()
        .as_deref(),
        Some(rebuilt.new_session_id.as_str()),
        "the measured rebuild did not become the job's session"
    );
}

#[tokio::test(flavor = "current_thread")]
async fn a_cold_prefix_is_priced_before_it_replaces_a_conversation() {
    use cairn_core::sessions::queries::get as get_session;
    use cairn_core_base::storage::RowExt;

    let (orch, db) = node_with_a_provider_request("cold-prefix-priced").await;
    let job = cairn_core::internal::execution::jobs::persistence::load_job(
        db.clone(),
        "j".to_string(),
        "cold prefix",
    )
    .await
    .unwrap();
    let session = get_session(&db, "s1").await.unwrap();

    let now = 2 * 60 * 60;
    let prefix_cache = cache_state_at(&db, now).await;
    assert_eq!(prefix_cache, PrefixCacheState::Cold);
    assert_eq!(
        decide_continue_action(
            &session.backend,
            session.backend_id.as_deref(),
            Some("claude"),
            prefix_cache,
            false
        ),
        ContinueAction::MaybeReseed
    );

    let ReseedDecision::NativeResume(Some(decision)) =
        cairn_core::internal::execution::jobs::lifecycle::attempt_session_reseed(
            &orch,
            &db,
            &job,
            &session,
            now,
            Some("claude"),
            prefix_cache.into(),
        )
    else {
        panic!("a rebuild that saves nothing must keep the conversation and say why");
    };

    assert_eq!(decision.decision, "native_resume");
    assert_eq!(decision.cache_state, "cold");
    assert_eq!(decision.reseed_skipped, Some("insufficient_savings"));
    assert!(
        decision.candidate_seed_bytes > decision.prefix_bytes,
        "the refusal must carry the measurement it refused on: {decision:?}"
    );

    let after = get_session(&db, "s1").await.unwrap();
    assert_eq!(after.backend_id.as_deref(), Some("native-thread-1"));
    assert_eq!(
        db.query_opt(
            "SELECT COUNT(*) FROM sessions WHERE job_id = 'j'",
            (),
            |row| row.i64(0)
        )
        .await
        .unwrap(),
        Some(1)
    );
    assert_eq!(
        db.query_opt(
            "SELECT current_session_id FROM jobs WHERE id = 'j'",
            (),
            |row| row.text(0)
        )
        .await
        .unwrap()
        .as_deref(),
        Some("s1")
    );

    let raw = SessionBoundary::native_resume(Some("opus"), Some("claude"))
        .with_cache(Some(decision))
        .raw();
    assert_eq!(raw["kind"], "native_resume_new_process");
    assert!(raw["seedBytes"].is_null());
    assert_eq!(raw["decision"], "native_resume");
    assert_eq!(raw["cacheState"], "cold");
    assert_eq!(raw["reseedSkipped"], "insufficient_savings");
    assert_eq!(raw["savingsThreshold"], 0.5);
}

async fn long_running_node(
    name: &str,
    turns: i64,
) -> (Orchestrator, Arc<cairn_core_base::storage::LocalDb>) {
    let orch = test_orchestrator(migrated_test_db(name).await);
    let db = orch.db.local.clone();
    db.execute_script(
        "INSERT INTO workspaces(id, name, created_at, updated_at) VALUES('w','W',1,1);
         INSERT INTO projects(id, workspace_id, name, key, repo_path, created_at, updated_at)
           VALUES('p','w','P','p','/tmp/p',1,1);
         INSERT INTO issues(id, project_id, number, title, status, attention, created_at, updated_at)
           VALUES('i','p',7,'Port the parser','active','none',1,1);
         INSERT INTO executions(id, recipe_id, issue_id, project_id, status, started_at, seq)
           VALUES('e','recipe','i','p','running',1,1);
         INSERT INTO jobs(id, execution_id, issue_id, project_id, status, node_name, uri_segment,
                          current_session_id, model, created_at, updated_at)
           VALUES('j','e','i','p','blocked','coordinator','coordinator','s1','opus',1,1);
         INSERT INTO sessions(id, job_id, backend, backend_id, status, sequence, created_at, updated_at)
           VALUES('s1','j','claude','native-thread-1','open',1,1,1);
         INSERT INTO runs(id, job_id, issue_id, session_id, status, created_at, updated_at)
           VALUES('r1','j','i','s1','exited',1,1);",
    )
    .await
    .unwrap();
    let body = "analysis of the parser module and its callers ".repeat(60);
    for sequence in 1..=turns {
        let turn_id = format!("t{sequence}");
        db.execute(
            "INSERT INTO turns(id, session_id, run_id, job_id, sequence, state, start_reason, created_at, updated_at)
             VALUES (?1,'s1','r1','j',?2,'complete','follow_up',?2,?2)",
            params![turn_id.as_str(), sequence],
        )
        .await
        .unwrap();
        let reply = if sequence == turns {
            format!("NEWEST_TURN_MARKER {body}")
        } else {
            format!("Reply {sequence}. {body}")
        };
        for (offset, kind, content) in [
            (0, "user", format!("Step {sequence}: carry on. {body}")),
            (1, "assistant", reply),
        ] {
            db.execute(
                "INSERT INTO events(id, run_id, session_id, sequence, timestamp, event_type, data, created_at, turn_id)
                 VALUES (?1,'r1','s1',?2,?2,?3,?4,?2,?5)",
                params![
                    format!("e{sequence}-{kind}"),
                    sequence * 10 + offset,
                    kind,
                    serde_json::json!({ "content": content }).to_string(),
                    turn_id.as_str()
                ],
            )
            .await
            .unwrap();
        }
    }
    (orch, db)
}

fn occupancy_of(session_id: &str, used: i64, window: i64) -> cairn_core::models::ContextTokenState {
    cairn_core::models::ContextTokenState {
        run_id: "r1".to_string(),
        session_id: Some(session_id.to_string()),
        backend: "claude".to_string(),
        model: Some("opus".to_string()),
        used_tokens: used,
        context_window: Some(window),
        auto_compact_limit: None,
        reasoning_tokens: None,
        last_output_tokens: None,
        captured_at: 1,
        estimate: false,
    }
}

async fn session_count(db: &Arc<cairn_core_base::storage::LocalDb>) -> i64 {
    use cairn_core_base::storage::RowExt;
    db.query_one(
        "SELECT COUNT(*) FROM sessions WHERE job_id = 'j'",
        (),
        |row| row.i64(0),
    )
    .await
    .unwrap()
}

#[tokio::test(flavor = "current_thread")]
async fn a_window_rotation_that_would_not_relieve_pressure_is_refused() {
    use cairn_core::sessions::queries::get as get_session;

    let (orch, db) = long_running_node("node-window-refused", 40).await;
    let window = 5_000;
    orch.store_context_token_snapshot(occupancy_of("s1", 4_500, window));
    let job = cairn_core::internal::execution::jobs::persistence::load_job(
        db.clone(),
        "j".to_string(),
        "refused rotation",
    )
    .await
    .unwrap();
    let session = get_session(&db, "s1").await.unwrap();

    assert!(matches!(
        cairn_core::internal::execution::jobs::lifecycle::attempt_session_reseed(
            &orch,
            &db,
            &job,
            &session,
            0,
            Some("claude"),
            PrefixCacheState::Warm.into(),
        ),
        ReseedDecision::NativeResume(None)
    ));

    assert_eq!(session_count(&db).await, 1);
    let after = get_session(&db, "s1").await.unwrap();
    assert_eq!(after.backend_id.as_deref(), Some("native-thread-1"));
    assert_eq!(
        db.query_opt_text("SELECT current_session_id FROM jobs WHERE id = 'j'", ())
            .await
            .unwrap()
            .as_deref(),
        Some("s1")
    );
    let record = db
        .query_opt_text(
            "SELECT data FROM events WHERE session_id = 's1' AND event_type = 'system:message'",
            (),
        )
        .await
        .unwrap()
        .expect("the refusal is recorded on the session");
    assert!(record.contains("window_rotation_refused"), "{record}");
    assert!(record.contains("\"windowTokens\":5000"), "{record}");
    assert!(record.contains("\"seedTokens\":"), "{record}");
}

#[tokio::test(flavor = "current_thread")]
async fn a_thread_compacting_for_capacity_records_no_cache_decision() {
    use cairn_core::sessions::queries::get as get_session;

    let (orch, db) = thread_with_foldable_history("thread-capacity-no-cache-decision").await;
    orch.store_context_token_snapshot(cairn_core::models::ContextTokenState {
        run_id: "r1".to_string(),
        session_id: Some("s1".to_string()),
        backend: "claude".to_string(),
        model: Some("opus".to_string()),
        used_tokens: 190_000,
        context_window: Some(200_000),
        auto_compact_limit: None,
        reasoning_tokens: None,
        last_output_tokens: None,
        captured_at: 1,
        estimate: false,
    });

    let job = cairn_core::internal::execution::jobs::persistence::load_job(
        db.clone(),
        "j".to_string(),
        "thread capacity",
    )
    .await
    .unwrap();
    let session = get_session(&db, "s1").await.unwrap();

    let ReseedDecision::Rebuilt(outcome, decision) =
        cairn_core::internal::execution::jobs::lifecycle::attempt_session_reseed(
            &orch,
            &db,
            &job,
            &session,
            0,
            Some("claude"),
            PrefixCacheState::Warm.into(),
        )
    else {
        panic!("a thread at 95% of its window must give something up");
    };
    assert_ne!(outcome.new_session_id, "s1");
    assert!(
        decision.is_none(),
        "a capacity compaction recorded a cache decision: {decision:?}"
    );

    assert_eq!(
        compaction_trigger(&db).await.as_deref(),
        Some("capacity"),
        "the generation named the wrong trigger"
    );
    assert_eq!(
        get_session(&db, "s1")
            .await
            .unwrap()
            .terminal_reason
            .as_deref(),
        Some("rotated_compaction")
    );
}

#[tokio::test(flavor = "current_thread")]
async fn a_cold_thread_with_nothing_foldable_keeps_its_conversation() {
    use cairn_core::sessions::queries::get as get_session;

    let (orch, db) = node_with_a_provider_request("cold-thread-nothing-foldable").await;
    db.execute_script(
        "INSERT INTO threads(id, project_id, name, status, attention, created_at, updated_at)
           VALUES('t','p','general','active','none',1,1);
         UPDATE jobs SET thread_id = 't' WHERE id = 'j';",
    )
    .await
    .unwrap();
    assert!(
        cairn_core::internal::execution::jobs::lifecycle::thread_compaction_capability(&db, "j")
            .is_enabled(),
        "the fixture no longer models a thread, so this asserts nothing"
    );

    let job = cairn_core::internal::execution::jobs::persistence::load_job(
        db.clone(),
        "j".to_string(),
        "cold thread",
    )
    .await
    .unwrap();
    let session = get_session(&db, "s1").await.unwrap();
    let now = 2 * 60 * 60;
    let prefix_cache = cache_state_at(&db, now).await;
    assert_eq!(prefix_cache, PrefixCacheState::Cold);

    let ReseedDecision::NativeResume(Some(decision)) =
        cairn_core::internal::execution::jobs::lifecycle::attempt_session_reseed(
            &orch,
            &db,
            &job,
            &session,
            now,
            Some("claude"),
            prefix_cache.into(),
        )
    else {
        panic!("a thread with nothing settled to fold must keep its conversation and say why");
    };

    assert_eq!(decision.decision, "native_resume");
    assert_eq!(decision.cache_state, "cold");
    assert_eq!(decision.reseed_skipped, Some("nothing_to_fold"));
    assert!(
        decision.prefix_bytes.is_none() && decision.candidate_seed_bytes.is_none(),
        "a continuity refusal carried a price it was not decided on: {decision:?}"
    );

    assert!(compaction_trigger(&db).await.is_none());
    assert_eq!(
        get_session(&db, "s1").await.unwrap().status,
        cairn_core::models::SessionStatus::Open
    );
    assert_eq!(
        db.query_opt(
            "SELECT current_session_id FROM jobs WHERE id = 'j'",
            (),
            |row| cairn_core_base::storage::RowExt::text(row, 0)
        )
        .await
        .unwrap()
        .as_deref(),
        Some("s1")
    );
}

struct PromptFixture {
    orch: Orchestrator,
    db: Arc<cairn_core_base::storage::LocalDb>,
    backend: &'static str,
}

impl PromptFixture {
    async fn small_thread(name: &str, backend: &'static str) -> Self {
        let (orch, db) = node_with_a_provider_request(name).await;
        db.execute_script(
            "INSERT INTO threads(id, project_id, name, status, attention, created_at, updated_at)
               VALUES('t','p','general','active','none',1,1);
             UPDATE jobs SET thread_id = 't' WHERE id = 'j';",
        )
        .await
        .unwrap();
        Self::on(orch, db, backend).await
    }

    async fn on(
        orch: Orchestrator,
        db: Arc<cairn_core_base::storage::LocalDb>,
        backend: &'static str,
    ) -> Self {
        db.execute("UPDATE sessions SET backend = ?1", (backend,))
            .await
            .unwrap();
        db.execute("UPDATE runs SET project_id = 'p'", ())
            .await
            .unwrap();
        Self { orch, db, backend }
    }

    async fn job_and_session(&self) -> (cairn_db::db_records::DbJob, cairn_core::models::Session) {
        let job = cairn_core::internal::execution::jobs::persistence::load_job(
            self.db.clone(),
            "j".to_string(),
            "prompt fixture",
        )
        .await
        .unwrap();
        let session = cairn_core::sessions::queries::get(&self.db, "s1")
            .await
            .unwrap();
        (job, session)
    }

    async fn record_prompt(&self, tail: &str) {
        let (job, session) = self.job_and_session().await;
        record_prompt(&self.orch, &self.db, &job, &session, tail);
    }

    async fn change_the_instructions(&self) {
        let (job, session) = self.job_and_session().await;
        let changed = || stable_prompt_changed(&self.orch, &self.db, &job, &session).unwrap();
        assert!(
            !changed(),
            "the recorded prompt is the one a launch would send"
        );
        self.db
            .execute(
                "INSERT INTO threads(id, project_id, name, status, attention, created_at, updated_at)
                   VALUES('t2','p','added-later','active','none',2,2)",
                (),
            )
            .await
            .unwrap();
        assert!(changed(), "a new thread joins the prompt's thread list");
    }

    async fn resume_after(&self, idle_secs: i64) -> (PrefixCacheState, ReseedDecision) {
        let (job, session) = self.job_and_session().await;
        let state = prefix_cache_state(ResumeBackend::from_key(self.backend), Some(0), idle_secs);
        let decision = cairn_core::internal::execution::jobs::lifecycle::attempt_session_reseed(
            &self.orch,
            &self.db,
            &job,
            &session,
            idle_secs,
            Some(self.backend),
            state.into(),
        );
        (state, decision)
    }
}

#[tokio::test(flavor = "current_thread")]
async fn a_cold_agy_thread_rebuilds_when_its_instructions_changed() {
    let fixture = PromptFixture::small_thread("agy-prompt-changed", "agy").await;
    fixture.record_prompt("\n\nopening tail").await;
    fixture.change_the_instructions().await;
    fixture.record_prompt("\n\nlater tail").await;

    let (state, decision) = fixture.resume_after(3 * 60 * 60).await;
    assert_eq!(state, PrefixCacheState::Cold);
    let ReseedDecision::PromptRefreshed(outcome) = decision else {
        panic!("a cold agy thread on instructions older than its launch would send must rebuild");
    };
    assert!(outcome.seed_content.starts_with(THREAD_SEED_HEADER));
    assert!(
        outcome
            .seed_content
            .contains("Why this rebuild: your instructions changed"),
        "{}",
        outcome.seed_content
    );
    assert_ne!(outcome.new_session_id, "s1");
    let replaced = cairn_core::sessions::queries::get(&fixture.db, "s1")
        .await
        .unwrap();
    assert_eq!(replaced.terminal_reason.as_deref(), Some("rotated_reseed"));
    let successor = cairn_core::sessions::queries::get(&fixture.db, &outcome.new_session_id)
        .await
        .unwrap();
    assert_eq!(successor.backend, "agy");
    assert_eq!(successor.backend_id, None);
}

#[tokio::test(flavor = "current_thread")]
async fn a_warm_agy_thread_resumes_natively_though_its_instructions_changed() {
    let fixture = PromptFixture::small_thread("agy-prompt-warm", "agy").await;
    fixture.record_prompt("\n\ntail").await;
    fixture.change_the_instructions().await;

    let (state, decision) = fixture.resume_after(60 * 60).await;
    assert_eq!(state, PrefixCacheState::Warm);
    assert!(matches!(decision, ReseedDecision::NativeResume(None)));
    assert_eq!(session_count(&fixture.db).await, 1);
}

#[tokio::test(flavor = "current_thread")]
async fn a_cold_agy_thread_on_current_instructions_is_priced_like_any_other() {
    let small = PromptFixture::small_thread("agy-prompt-same-small", "agy").await;
    small.record_prompt("\n\na tail no launch renders").await;
    let (_, decision) = small.resume_after(3 * 60 * 60).await;
    let ReseedDecision::NativeResume(Some(kept)) = decision else {
        panic!("a changed tail alone must not rebuild a small thread");
    };
    assert_eq!(kept.reseed_skipped, Some("nothing_to_fold"));

    let (orch, db) = thread_with_foldable_history("agy-prompt-same-large").await;
    let large = PromptFixture::on(orch, db, "agy").await;
    large.record_prompt("\n\ntail").await;
    let (_, decision) = large.resume_after(3 * 60 * 60).await;
    let ReseedDecision::Rebuilt(outcome, Some(priced)) = decision else {
        panic!("a large cold agy thread is still rebuilt when it halves the request");
    };
    assert_eq!(priced.decision, "digest_reseed");
    assert!(outcome
        .seed_content
        .contains("past the provider's 2h prompt-cache horizon"));
}

#[tokio::test(flavor = "current_thread")]
async fn an_agy_thread_with_no_opening_prompt_on_record_is_not_refreshed() {
    let fixture = PromptFixture::small_thread("agy-prompt-unrecorded", "agy").await;
    let (_, decision) = fixture.resume_after(3 * 60 * 60).await;
    assert!(matches!(decision, ReseedDecision::NativeResume(Some(_))));
}

#[tokio::test(flavor = "current_thread")]
async fn changed_instructions_refresh_only_agy_threads() {
    for backend in ["claude", "codex"] {
        let fixture =
            PromptFixture::small_thread(&format!("prompt-changed-{backend}"), backend).await;
        fixture.record_prompt("\n\ntail").await;
        fixture.change_the_instructions().await;
        let (state, decision) = fixture.resume_after(3 * 60 * 60).await;
        assert_eq!(state, PrefixCacheState::Cold);
        let ReseedDecision::NativeResume(Some(kept)) = decision else {
            panic!("{backend} re-reads its instructions on resume, so nothing needs a rebuild");
        };
        assert_eq!(kept.reseed_skipped, Some("nothing_to_fold"), "{backend}");
    }

    let (orch, db) = node_with_a_provider_request("agy-prompt-node").await;
    db.execute_script(
        "INSERT INTO issues(id,project_id,number,title,status,created_at,updated_at)
           VALUES('i','p',1,'I','active',1,1);
         UPDATE jobs SET issue_id = 'i' WHERE id = 'j';",
    )
    .await
    .unwrap();
    let node = PromptFixture::on(orch, db, "agy").await;
    node.record_prompt("\n\ntail").await;
    node.change_the_instructions().await;
    let (_, decision) = node.resume_after(3 * 60 * 60).await;
    assert!(matches!(decision, ReseedDecision::NativeResume(Some(_))));

    let task = PromptFixture::small_thread("agy-prompt-thread-task", "agy").await;
    task.record_prompt("\n\ntail").await;
    task.db
        .execute_script(
            "INSERT INTO jobs(id, project_id, thread_id, status, node_name, uri_segment,
                              created_at, updated_at)
               VALUES('host','p','t','idle','Thread','thread',1,1);
             UPDATE jobs SET parent_job_id = 'host', uri_segment = 'survey' WHERE id = 'j';",
        )
        .await
        .unwrap();
    let (job, session) = task.job_and_session().await;
    assert!(
        stable_prompt_changed(&task.orch, &task.db, &job, &session).unwrap(),
        "a delegated task's prompt lists no threads"
    );
    let (_, decision) = task.resume_after(3 * 60 * 60).await;
    assert!(matches!(decision, ReseedDecision::NativeResume(Some(_))));
}

#[tokio::test(flavor = "current_thread")]
async fn next_delivery_after_the_lifetime_sweep_takes_the_cold_reseed_path() {
    let (orch, db) = node_with_a_rebuildable_prefix("cold-after-lifetime-sweep").await;
    db.execute_script(
        "UPDATE events SET created_at = -7200 WHERE id = 'e-request';
         UPDATE sessions SET last_model_request_at = -7200 WHERE id = 's1';",
    )
    .await
    .unwrap();
    orch.process_state
        .register_process("r1".into(), RunHandle::test_handle(Some("s1"), Some("j")))
        .unwrap();
    orch.process_state.transition_to_warm("r1");
    assert!(orch.process_state.is_warm("r1"));
    cairn_core::internal::orchestrator::lifecycle::sweep_process_lifetimes(&orch);
    assert!(!orch.process_state.has_process("r1").unwrap_or(false));
    assert_eq!(
        db.query_opt_text(
            "SELECT status || ':' || exit_reason FROM runs WHERE id='r1'",
            ()
        )
        .await
        .unwrap()
        .as_deref(),
        Some("exited:cache_horizon_idle")
    );

    let session = cairn_core::sessions::queries::get(&db, "s1").await.unwrap();
    let job = cairn_core::internal::execution::jobs::persistence::load_job(
        db.clone(),
        "j".into(),
        "after lifetime sweep",
    )
    .await
    .unwrap();
    assert!(orch.process_state.find_warm_by_session("s1").is_none());
    let now = orch.services.clock.now();
    let prefix = cache_state_at(&db, now).await;
    assert_eq!(prefix, PrefixCacheState::Cold);
    assert_eq!(
        decide_continue_action(
            "claude",
            Some("native-thread-1"),
            Some("claude"),
            prefix,
            false
        ),
        ContinueAction::MaybeReseed
    );
    let launch_lock = orch.job_launch_lock("j");
    let reseed = {
        let _guard = launch_lock.lock().unwrap();
        cairn_core::internal::execution::jobs::lifecycle::attempt_session_reseed(
            &orch,
            &db,
            &job,
            &session,
            now,
            Some("claude"),
            prefix.into(),
        )
    };
    let ReseedDecision::Rebuilt(outcome, Some(decision)) = reseed else {
        panic!("the next delivery must rebuild a cold prefix when the seed pays");
    };
    assert_ne!(outcome.new_session_id, "s1");
    assert_eq!(decision.cache_state, "cold");
    assert_eq!(
        cairn_core::sessions::queries::get(&db, "s1")
            .await
            .unwrap()
            .terminal_reason
            .as_deref(),
        Some("rotated_cache_expiry")
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_failover_resume_reseeds_from_the_digest_when_it_pays() {
    let (orch, db) = failed_over_node("failover-reseeds", true).await;
    cairn_core::internal::execution::jobs::lifecycle::continue_job_impl(
        cairn_core::internal::execution::jobs::WakeCause::Addressed,
        &orch,
        "j",
        None,
        None,
        Some(hold_resolution(false)),
    )
    .expect("the hold's resolution launches");

    let successor_session = current_session(&db).await;
    assert_ne!(successor_session, "s1", "the failover resumed natively");
    let boundaries = session_boundaries(&db).await;
    assert_eq!(boundaries.len(), 1, "{boundaries:?}");
    assert_eq!(boundaries[0]["kind"], "digest_reseed");
    assert_eq!(boundaries[0]["cacheState"], "cold");
    assert_eq!(boundaries[0]["coldCause"], "account_changed");
    assert_eq!(
        db.query_opt_text("SELECT session_id FROM turns WHERE id = 'successor'", ())
            .await
            .unwrap()
            .as_deref(),
        Some(successor_session.as_str())
    );
    let seed = db
        .query_opt_text(
            "SELECT data FROM events WHERE session_id = ?1 AND event_type = 'user:seed'",
            params![successor_session.clone()],
        )
        .await
        .unwrap()
        .expect("the rebuilt session is seeded");
    assert!(seed.contains("check:held-turn-marker"), "{seed}");
}

const HANDOFF: &str = "HANDOFF_MARKER the lexer is the real cause";

async fn hand_off(
    db: &cairn_core_base::storage::LocalDb,
    id: &str,
    status: &str,
    trigger: &str,
    summary: Option<&str>,
) {
    let written = db
        .execute(
            "INSERT INTO session_rollovers (id, job_id, source_session_id, status, trigger,
                 from_run_seq, from_sequence, from_event_id, through_run_seq, through_sequence,
                 through_event_id, through_turn_id, history_revision, summary, backend, created_at)
             SELECT ?1, 'j', 's1', ?2, ?3, 1, 0, e.id, 1, e.sequence, e.id, e.turn_id, 0, ?4, 'claude', 1
             FROM events e WHERE e.session_id = 's1' ORDER BY e.sequence DESC LIMIT 1",
            params![id, status, trigger, summary],
        )
        .await
        .unwrap();
    assert_eq!(written, 1, "the session has an event to hand off through");
}

async fn handoff_state(db: &cairn_core_base::storage::LocalDb, id: &str) -> String {
    db.query_opt_text(
        "SELECT status || ':' || COALESCE(successor_session_id, '') FROM session_rollovers WHERE id = ?1",
        params![id],
    )
    .await
    .unwrap()
    .unwrap()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_cold_rebuild_inherits_a_ready_handoff_and_marks_it_live_with_its_seed() {
    let (orch, db) = failed_over_node("failover-inherits-handoff", true).await;
    hand_off(&db, "x", "ready", "idle", Some(HANDOFF)).await;
    cairn_core::internal::execution::jobs::lifecycle::continue_job_impl(
        cairn_core::internal::execution::jobs::WakeCause::Addressed,
        &orch,
        "j",
        None,
        None,
        Some(hold_resolution(false)),
    )
    .expect("the hold's resolution launches");

    let successor = current_session(&db).await;
    assert_ne!(successor, "s1");
    let seed = db
        .query_opt_text(
            "SELECT data FROM events WHERE session_id = ?1 AND event_type = 'user:seed'",
            params![successor.clone()],
        )
        .await
        .unwrap()
        .expect("the rebuilt session is seeded");
    assert!(seed.contains(HANDOFF), "{seed}");
    assert_eq!(
        handoff_state(&db, "x").await,
        format!("applied:{successor}")
    );
}

#[tokio::test(flavor = "current_thread")]
async fn only_a_ready_window_handoff_cuts_a_warm_session_over_below_the_threshold() {
    use cairn_core_base::storage::RowExt as _;

    let (orch, db) = node_with_a_rebuildable_prefix("handoff-early-cutover").await;
    db.execute_script(
        "INSERT INTO turns(id,session_id,run_id,job_id,sequence,state,start_reason,created_at,updated_at)
           VALUES('t1','s1','r1','j',1,'complete','initial',1,1);
         UPDATE events SET turn_id = 't1' WHERE session_id = 's1';",
    )
    .await
    .unwrap();
    orch.store_context_token_snapshot(cairn_core::models::ContextTokenState {
        run_id: "r1".to_string(),
        session_id: Some("s1".to_string()),
        backend: "claude".to_string(),
        model: Some("opus".to_string()),
        used_tokens: 144_000,
        context_window: Some(200_000),
        auto_compact_limit: None,
        reasoning_tokens: None,
        last_output_tokens: None,
        captured_at: 1,
        estimate: false,
    });
    let session = cairn_core::sessions::queries::get(&db, "s1").await.unwrap();
    let job = cairn_core::internal::execution::jobs::persistence::load_job(
        db.clone(),
        "j".into(),
        "early cutover",
    )
    .await
    .unwrap();
    let continues = || {
        cairn_core::internal::execution::jobs::lifecycle::attempt_session_reseed(
            &orch,
            &db,
            &job,
            &session,
            10,
            Some("claude"),
            PrefixCacheState::Warm.into(),
        )
    };
    assert!(matches!(continues(), ReseedDecision::NativeResume(None)));
    hand_off(&db, "pending", "pending", "window", None).await;
    assert!(matches!(continues(), ReseedDecision::NativeResume(None)));
    hand_off(&db, "idle", "ready", "idle", Some("written while idle")).await;
    assert!(matches!(continues(), ReseedDecision::NativeResume(None)));

    db.execute(
        "UPDATE session_rollovers SET status = 'ready', summary = ?1 WHERE id = 'pending'",
        params![HANDOFF],
    )
    .await
    .unwrap();
    db.execute("DELETE FROM session_rollovers WHERE id = 'idle'", ())
        .await
        .unwrap();
    let ReseedDecision::Rebuilt(outcome, None) = continues() else {
        panic!("a ready window handoff cuts over at the next turn boundary");
    };
    assert_ne!(outcome.new_session_id, "s1");
    assert!(
        outcome.seed_content.contains(HANDOFF),
        "{}",
        outcome.seed_content
    );
    assert!(
        outcome
            .seed_content
            .contains("filled 72% of the 200k-token context window and a handoff was ready"),
        "{}",
        outcome.seed_content
    );
    assert_eq!(
        handoff_state(&db, "pending").await,
        "ready:",
        "a handoff is live only once its seed is stored"
    );

    let successor = outcome.new_session_id.clone();
    db.execute_script(format!(
        "UPDATE session_rollovers SET status = 'retired';
         INSERT INTO runs(id, job_id, session_id, project_id, status, run_seq, created_at, updated_at)
           SELECT 'r2', job_id, '{successor}', project_id, 'live', 99, 2, 2 FROM runs WHERE id = 'r1';
         INSERT INTO turns(id,session_id,run_id,job_id,sequence,state,start_reason,created_at,updated_at)
           VALUES('t2','{successor}','r2','j',1,'running','follow_up',2,2);"
    ))
    .await
    .unwrap();
    let stored = cairn_core::internal::execution::jobs::lifecycle::store_seed(
        &orch,
        &db,
        &job,
        cairn_core::internal::execution::jobs::lifecycle::OpeningTurn {
            run_id: "r2",
            session_id: &successor,
            turn_id: "t2",
            now: 2,
        },
        outcome,
    )
    .unwrap()
    .expect("the session is still seeded");
    assert_eq!(stored.handoff, None);
    assert!(
        !stored.seed_content.contains(HANDOFF),
        "{}",
        stored.seed_content
    );
    let seeds = db
        .query_all(
            "SELECT data FROM events WHERE event_type = 'user:seed'",
            (),
            |row| row.text(0),
        )
        .await
        .unwrap();
    assert_eq!(seeds.len(), 1, "the withdrawn seed was not stored");
    assert!(!seeds[0].contains(HANDOFF));
    assert_eq!(handoff_state(&db, "pending").await, "retired:");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_failover_resume_keeps_native_when_the_seed_would_not_pay() {
    let (orch, db) = failed_over_node("failover-keeps-native", false).await;
    cairn_core::internal::execution::jobs::lifecycle::continue_job_impl(
        cairn_core::internal::execution::jobs::WakeCause::Addressed,
        &orch,
        "j",
        None,
        None,
        Some(hold_resolution(false)),
    )
    .expect("the hold's resolution launches");

    assert_eq!(current_session(&db).await, "s1");
    let boundaries = session_boundaries(&db).await;
    assert_eq!(boundaries.len(), 1, "{boundaries:?}");
    assert_eq!(boundaries[0]["decision"], "native_resume");
    assert_eq!(boundaries[0]["reseedSkipped"], "insufficient_savings");
    assert_eq!(boundaries[0]["coldCause"], "account_changed");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_idle_process_on_the_old_account_does_not_read_warm() {
    let (orch, db) = failed_over_node("idle-old-account", false).await;
    {
        let mut processes = orch.process_state.processes.lock().unwrap();
        let mut handle = RunHandle::new(
            Arc::new(Mutex::new(None)),
            Arc::new(Mutex::new(Some(
                cairn_models::session::claude::ClaudeControl::boxed(Box::new(Vec::<u8>::new())),
            ))),
            Some("s1".to_string()),
            Some("j".to_string()),
        );
        handle.transition_to_warm();
        handle.model = Some("opus".to_string());
        handle.backend = Some("claude".to_string());
        handle.account_id = Some("acct-a".to_string());
        processes.register("r1".to_string(), handle);
    }
    cairn_core::internal::execution::jobs::lifecycle::continue_job_impl(
        cairn_core::internal::execution::jobs::WakeCause::Addressed,
        &orch,
        "j",
        None,
        None,
        Some(hold_resolution(false)),
    )
    .expect("the hold's resolution launches");

    let boundaries = session_boundaries(&db).await;
    assert_eq!(boundaries.len(), 1, "{boundaries:?}");
    assert_eq!(boundaries[0]["cacheState"], "cold", "{boundaries:?}");
    assert_eq!(boundaries[0]["coldCause"], "account_changed");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_unconfirmed_spawned_session_rotates_on_its_next_continuation() {
    let orch = test_orchestrator(migrated_test_db("unconfirmed-start-rotation").await);
    let db = orch.db.local.clone();
    db.execute_script(
        "INSERT INTO workspaces(id,name,created_at,updated_at) VALUES('w','W',1,1);
         INSERT INTO projects(id,workspace_id,name,key,repo_path,created_at,updated_at) VALUES('p','w','P','p','/tmp/p',1,1);
         INSERT INTO issues(id,project_id,number,title,status,created_at,updated_at) VALUES('i','p',1,'I','active',1,1);
         INSERT INTO jobs(id,project_id,issue_id,status,node_name,uri_segment,current_session_id,model,created_at,updated_at)
           VALUES('j','p','i','running','builder','builder','sess-a','opus',1,1);
         INSERT INTO sessions(id,job_id,backend,backend_id,status,sequence,created_at,updated_at)
           VALUES('sess-a','j','claude',NULL,'open',24,1,1);
         INSERT INTO runs(id,job_id,session_id,status,started_at,exit_reason,error_message,start_mode,created_at,updated_at)
           VALUES('run-1','j','sess-a','crashed',2,'session_start_rejected','missing Cairn tools','fresh',1,3);
         INSERT INTO turns(id,session_id,run_id,job_id,sequence,state,start_reason,created_at,ended_at,updated_at)
           VALUES('turn-1','sess-a','run-1','j',1,'interrupted','initial',1,3,3);
         INSERT INTO events(id,run_id,session_id,turn_id,sequence,timestamp,event_type,data,parent_tool_use_id,created_at)
           VALUES('e-1','run-1','sess-a','turn-1',1,2,'user','{\"content\":\"start the work\"}',NULL,2),
                 ('e-2','run-1','sess-a','turn-1',2,3,'error','{\"message\":\"missing Cairn tools\"}',NULL,3);",
    )
    .await
    .unwrap();

    let continued = cairn_core::internal::execution::jobs::lifecycle::continue_job_impl(
        cairn_core::internal::execution::jobs::WakeCause::Addressed,
        &orch,
        "j",
        Some(cairn_core::internal::execution::jobs::ResumeMessage::operator("carry this forward")),
        None,
        None,
    );

    let successor = db
        .query_opt_text("SELECT current_session_id FROM jobs WHERE id = 'j'", ())
        .await
        .unwrap()
        .expect("the job points at a session");
    assert_ne!(
        successor, "sess-a",
        "the continuation relaunched the id the CLI refuses: {continued:?}"
    );
    assert_eq!(
        db.query_opt_text(
            "SELECT status || ':' || terminal_reason || ':' || replaced_by_id FROM sessions WHERE id = 'sess-a'",
            (),
        )
        .await
        .unwrap()
        .as_deref(),
        Some(format!("closed:rotated_unconfirmed_start:{successor}").as_str())
    );
    assert_eq!(
        db.query_opt_i64(
            "SELECT sequence FROM sessions WHERE id = ?1",
            params![successor.clone()],
        )
        .await
        .unwrap(),
        Some(25),
        "the successor is the next lineage generation"
    );

    let run = continued.expect("the continuation launched on the successor");
    assert_eq!(run.session_id.as_deref(), Some(successor.as_str()));
    let start: serde_json::Value = serde_json::from_str(
        &db.query_opt_text(
            "SELECT session_start_json FROM prepared_ordinary_launches WHERE run_id = ?1",
            params![run.id.clone()],
        )
        .await
        .unwrap()
        .expect("the launch was prepared"),
    )
    .unwrap();
    assert_eq!(
        serde_json::from_value::<cairn_core_base::storage::PreparedSessionStart>(start).unwrap(),
        cairn_core_base::storage::PreparedSessionStart::New {
            session_id: successor.clone()
        },
        "the successor launches fresh under its own id"
    );

    let boundary: serde_json::Value = serde_json::from_str(
        &db.query_opt_text(
            "SELECT data FROM events WHERE session_id = ?1 AND event_type = 'system:session_boundary'",
            params![successor.clone()],
        )
        .await
        .unwrap()
        .expect("the rotation left a boundary"),
    )
    .unwrap();
    assert_eq!(boundary["raw"]["kind"], "digest_reseed");
    assert_eq!(boundary["raw"]["reason"], "unconfirmed_first_launch");
    assert!(
        boundary["raw"]["seedBytes"].as_u64().unwrap_or(0) > 0,
        "the successor is seeded from the job's own transcript"
    );

    let carried = db
        .query_opt_i64(
            "SELECT COUNT(*) FROM events WHERE session_id = ?1 AND data LIKE '%carry this forward%'",
            params![successor.clone()],
        )
        .await
        .unwrap();
    assert_eq!(carried, Some(1), "the pending input reached the successor");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_unconfirmed_session_with_no_events_rotates_unseeded() {
    let orch = test_orchestrator(migrated_test_db("unconfirmed-start-unseeded").await);
    let db = orch.db.local.clone();
    db.execute_script(
        "INSERT INTO workspaces(id,name,created_at,updated_at) VALUES('w','W',1,1);
         INSERT INTO projects(id,workspace_id,name,key,repo_path,created_at,updated_at) VALUES('p','w','P','p','/tmp/p',1,1);
         INSERT INTO issues(id,project_id,number,title,status,created_at,updated_at) VALUES('i','p',1,'I','active',1,1);
         INSERT INTO jobs(id,project_id,issue_id,status,node_name,uri_segment,current_session_id,model,created_at,updated_at)
           VALUES('j','p','i','running','builder','builder','sess-a','opus',1,1);
         INSERT INTO sessions(id,job_id,backend,backend_id,status,sequence,created_at,updated_at)
           VALUES('sess-a','j','claude',NULL,'open',3,1,1);
         INSERT INTO runs(id,job_id,session_id,status,started_at,exit_reason,start_mode,created_at,updated_at)
           VALUES('run-1','j','sess-a','crashed',2,'crash','fresh',1,3);
         INSERT INTO turns(id,session_id,run_id,job_id,sequence,state,start_reason,created_at,ended_at,updated_at)
           VALUES('turn-1','sess-a','run-1','j',1,'interrupted','initial',1,3,3);",
    )
    .await
    .unwrap();

    let run = cairn_core::internal::execution::jobs::lifecycle::continue_job_impl(
        cairn_core::internal::execution::jobs::WakeCause::Addressed,
        &orch,
        "j",
        Some(cairn_core::internal::execution::jobs::ResumeMessage::operator("carry this forward")),
        None,
        None,
    )
    .expect("the continuation launches on a successor");
    let successor = run.session_id.clone().expect("the run names its session");
    assert_ne!(successor, "sess-a");
    assert_eq!(
        db.query_opt_text(
            "SELECT terminal_reason FROM sessions WHERE id = 'sess-a'",
            ()
        )
        .await
        .unwrap()
        .as_deref(),
        Some("rotated_unconfirmed_start")
    );
    let boundary: serde_json::Value = serde_json::from_str(
        &db.query_opt_text(
            "SELECT data FROM events WHERE session_id = ?1 AND event_type = 'system:session_boundary'",
            params![successor.clone()],
        )
        .await
        .unwrap()
        .expect("the rotation left a boundary"),
    )
    .unwrap();
    assert_eq!(boundary["raw"]["reason"], "unconfirmed_first_launch");
    assert_eq!(boundary["raw"]["seedBytes"], 0);
    assert_eq!(
        db.query_opt_i64(
            "SELECT COUNT(*) FROM events WHERE session_id = ?1 AND event_type = 'user:seed'",
            params![successor.clone()],
        )
        .await
        .unwrap(),
        Some(0),
        "nothing was composed, so nothing is seeded"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_operator_thread_message_enqueues_urgent() {
    let orch = idle_cold_job("origin-operator-thread").await;
    direct_message(&orch, "m-operator", None).await;
    assert_eq!(
        continue_cold(&orch, None, None).await,
        (1, "operator".to_string())
    );
}

#[tokio::test(flavor = "current_thread")]
async fn rotation_refuses_a_durable_queued_launch_and_promotion_uses_the_open_session() {
    let (orch, db) = node_with_a_rebuildable_prefix("rotation-queued-launch").await;
    db.execute_script(
        "INSERT INTO issues(id,project_id,number,title,status,created_at,updated_at) VALUES('i','p',1,'I','active',1,1);
         INSERT INTO executions(id,recipe_id,issue_id,project_id,status,started_at,seq) VALUES('e','recipe','i','p','running',1,1);
         UPDATE jobs SET execution_id='e',issue_id='i',recipe_node_id='builder' WHERE id='j';
         UPDATE runs SET status='exited',exited_at=2 WHERE id='r1';
         INSERT INTO runs(id,job_id,project_id,issue_id,session_id,status,start_mode,created_at,updated_at)
           VALUES('queued','j','p','i','s1','starting','resume',3,3);
         INSERT INTO turns(id,session_id,run_id,job_id,sequence,state,start_reason,created_at,updated_at)
           VALUES('pending-turn','s1','queued','j',1,'pending','resume',3,3);
         INSERT INTO runtime_admission_requests(request_id,workspace_key,resource_lane,launch_key,claim_json,priority,enqueue_seq,state,lease_generation,created_at,updated_at)
           VALUES('req-queued','private-runtime','lane','ordinary:queued','{\"residentProcessUnits\":1,\"logicalStreamUnits\":1}',0,1,'queued',0,3,3);",
    )
    .await
    .unwrap();
    cairn_db::storage::persist_prepared_ordinary_launch(
        &db,
        cairn_db::storage::PreparedOrdinaryLaunch {
            launch_branch: None,
            resume_json: None,
            initial_input_is_operator: false,
 credential_prompt_allowed: true,
 login_account_id: None,
            request_id: "req-queued".into(),
            job_id: "j".into(),
            run_id: "queued".into(),
            session_id: "s1".into(),
            turn_id: "pending-turn".into(),
            execution_id: "e".into(),
            prompt: "queued delivery".into(),
            reason: cairn_core::models::TurnStartReason::FollowUp,
            session_start: cairn_db::storage::PreparedSessionStart::Resume {
                session_id: "s1".into(),
                backend_id: "native-thread-1".into(),
            },
            model: String::new(),
            agent_config: serde_json::Value::Null,
            output_schema: None,
            runtime_capability: serde_json::from_value(serde_json::json!({
                "class":"dedicated_process","lane":"lane",
                "host_requirement":{"requirement":"resident_on","host_kind":"runner"},
                "claim":{"resident_process_units":1,"server_instance_key":null,"logical_stream_units":1,"estimated_memory_bytes":null},
                "supports_warm_reuse":true
            }))
            .unwrap(),
            provider_account_id: None,
            identity_override: None,
            origin: cairn_db::storage::LaunchOrigin::Background,
            created_at: 3,
        },
    )
    .await
    .unwrap();
    assert!(
        orch.claimed_launch_run("j").is_none(),
        "admission alone must cover the launch"
    );
    let job = cairn_core::internal::execution::jobs::persistence::load_job(
        db.clone(),
        "j".into(),
        "queued rotation test",
    )
    .await
    .unwrap();
    let session = cairn_core::sessions::queries::get(&db, "s1").await.unwrap();
    let now = 7200;
    let prefix = cache_state_at(&db, now).await;
    assert_eq!(prefix, PrefixCacheState::Cold);
    assert!(!orch.process_state.is_warm("r1"));
    assert_eq!(
        decide_continue_action(
            "claude",
            Some("native-thread-1"),
            Some("claude"),
            prefix,
            false
        ),
        ContinueAction::MaybeReseed
    );
    {
        let launch_lock = orch.job_launch_lock("j");
        let _guard = launch_lock.lock().unwrap();
        assert!(matches!(
            cairn_core::internal::execution::jobs::lifecycle::attempt_session_reseed(
                &orch,
                &db,
                &job,
                &session,
                now,
                Some("claude"),
                prefix.into(),
            ),
            ReseedDecision::NativeResume(None)
        ));
    }
    assert_eq!(
        cairn_core::sessions::queries::get(&db, "s1")
            .await
            .unwrap()
            .status,
        cairn_core::models::SessionStatus::Open
    );
    assert_eq!(
        db.query_opt_i64("SELECT COUNT(*) FROM sessions WHERE job_id='j'", ())
            .await
            .unwrap(),
        Some(1)
    );
    assert_eq!(
        db.query_opt_text("SELECT current_session_id FROM jobs WHERE id='j'", ())
            .await
            .unwrap()
            .as_deref(),
        Some("s1")
    );

    let _backend =
        cairn_core::internal::orchestrator::session::install_orchestrator_test_session_backend(
            &orch,
            || Box::new(RegisteringBackend::default()),
        );
    cairn_core::execution::jobs::promote_private_lanes_for_test(&orch);
    let admission = cairn_db::storage::get_admission_request(&db, "req-queued")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        (
            admission.state.as_str(),
            admission.failure_detail.as_deref()
        ),
        ("active", None),
        "the queued launch must reach the backend, not fail during session preparation"
    );
    assert_eq!(
        orch.process_state.find_process_by_session("s1").as_deref(),
        Some("queued")
    );
    assert_eq!(
        db.query_opt_text("SELECT state FROM turns WHERE id='pending-turn'", ())
            .await
            .unwrap()
            .as_deref(),
        Some("running")
    );
    assert_eq!(
        cairn_core::sessions::queries::get(&db, "s1")
            .await
            .unwrap()
            .status,
        cairn_core::models::SessionStatus::Open
    );
}

#[tokio::test(flavor = "current_thread")]
async fn an_unreadable_transcript_refuses_a_cold_rebuild_and_keeps_the_session() {
    use cairn_core::sessions::queries::get as get_session;

    let (orch, db) = node_with_a_rebuildable_prefix("cold-prefix-unreadable").await;
    let job = cairn_core::internal::execution::jobs::persistence::load_job(
        db.clone(),
        "j".to_string(),
        "unreadable cold prefix",
    )
    .await
    .unwrap();
    let session = get_session(&db, "s1").await.unwrap();
    let now = 2 * 60 * 60;
    let prefix_cache = cache_state_at(&db, now).await;
    assert_eq!(prefix_cache, PrefixCacheState::Cold);

    db.exclusive(|conn| {
        Box::pin(async move {
            conn.execute("ALTER TABLE events RENAME TO events_gone", ())
                .await?;
            Ok(())
        })
    })
    .await
    .unwrap();
    let decision = cairn_core::internal::execution::jobs::lifecycle::attempt_session_reseed(
        &orch,
        &db,
        &job,
        &session,
        now,
        Some("claude"),
        prefix_cache.into(),
    );
    assert!(
        matches!(decision, ReseedDecision::NativeResume(None)),
        "an unreadable transcript must resume natively with no cache decision"
    );

    let kept = get_session(&db, "s1").await.unwrap();
    assert_eq!(kept.status, cairn_core::models::SessionStatus::Open);
    assert!(kept.terminal_reason.is_none());
    assert_eq!(
        db.query_opt_text(
            "SELECT CAST(COUNT(*) AS TEXT) FROM sessions WHERE job_id='j'",
            ()
        )
        .await
        .unwrap()
        .as_deref(),
        Some("1"),
        "no successor session may exist"
    );
}

const PARENT_MARKER: &str = "MARKER-9394-parent-conversation";
const FORK_SOURCE: &str = "bbbbbbbb-bbbb-4bbb-8bbb-bbbbbbbbbbbb";

async fn reopened_claude_successor(db: &cairn_core_base::storage::LocalDb) {
    db.execute_script(format!(
        "INSERT INTO sessions(id,job_id,backend,backend_id,status,terminal_reason,sequence,created_at,updated_at,closed_at)
           VALUES('s-parent','j','claude','{FORK_SOURCE}','closed','issue_merged',1,1,2,2);
         INSERT INTO sessions(id,job_id,backend,status,parent_session_id,sequence,created_at,updated_at)
           VALUES('s-new','j','claude','open','s-parent',2,2,2);
         UPDATE sessions SET replaced_by_id='s-new' WHERE id='s-parent';
         UPDATE jobs SET current_session_id='s-new' WHERE id='j';
         INSERT INTO runs(id,job_id,session_id,status,start_mode,created_at,updated_at)
           VALUES('r-parent','j','s-parent','exited','fresh',1,2);
         INSERT INTO turns(id,session_id,run_id,job_id,sequence,state,start_reason,created_at,ended_at,updated_at)
           VALUES('t-parent','s-parent','r-parent','j',1,'complete','initial',1,2,2);
         INSERT INTO events(id,run_id,session_id,turn_id,sequence,timestamp,event_type,data,parent_tool_use_id,created_at)
           VALUES('e-parent-1','r-parent','s-parent','t-parent',1,1,'user','{{\"content\":\"{PARENT_MARKER}: start the work\"}}',NULL,1),
                 ('e-parent-2','r-parent','s-parent','t-parent',2,2,'assistant','{{\"content\":\"working on {PARENT_MARKER}\"}}',NULL,2);"
    ))
    .await
    .unwrap();
}

fn place_fork_source(orch: &Orchestrator) {
    let root = orch.credential_store_handle().config_dir().to_path_buf();
    let project = cairn_common::claude_stores::claude_transcript_stores(&root)[0].join("-work");
    std::fs::create_dir_all(&project).unwrap();
    std::fs::write(project.join(format!("{FORK_SOURCE}.jsonl")), "{}\n").unwrap();
}

async fn seeds_carrying_the_parent(db: &cairn_core_base::storage::LocalDb) -> i64 {
    db.query_opt_i64(
        "SELECT COUNT(*) FROM events WHERE event_type = 'user:seed' AND data LIKE ?1",
        params![format!("%{PARENT_MARKER}%")],
    )
    .await
    .unwrap()
    .unwrap_or(0)
}

async fn transcript_missing_boundaries(
    db: &cairn_core_base::storage::LocalDb,
) -> Vec<serde_json::Value> {
    session_boundaries(db)
        .await
        .into_iter()
        .filter(|boundary| boundary["reason"] == "transcript_missing")
        .collect()
}

async fn job_about_to_prepare(name: &str) -> Option<(tempfile::TempDir, Orchestrator)> {
    use cairn_vcs::jj::testing::{init_project, jj_bin};
    jj_bin()?;
    let project = tempfile::TempDir::new().unwrap();
    init_project(project.path());
    let repo = project.path().to_string_lossy().replace('\'', "''");
    let snapshot = serde_json::json!({
        "recipe": {
            "id": "review", "name": "Review", "trigger": "manual",
            "nodes": [{"id":"a","name":"Review","nodeType":"agent","position":{"x":0,"y":0}}],
            "edges": []
        },
        "agents":{}, "skills":{}, "tools":{},
        "triggerContext":{"projectId":"p","issueId":"i","triggerType":"manual"},
        "createdAt":0
    })
    .to_string()
    .replace('\'', "''");
    let db = migrated_test_db(name).await;
    db.execute_script(format!(
        "INSERT INTO projects(id,workspace_id,name,key,repo_path,created_at,updated_at) VALUES('p','default','P','p','{repo}',1,1);
         INSERT INTO issues(id,project_id,number,title,status,created_at,updated_at) VALUES('i','p',1,'I','active',1,1);
         INSERT INTO executions(id,recipe_id,issue_id,project_id,status,started_at,seq,snapshot) VALUES('e','review','i','p','running',1,1,'{snapshot}');
         INSERT INTO jobs(id,execution_id,recipe_node_id,project_id,issue_id,status,uri_segment,node_name,created_at,updated_at) VALUES('j','e','a','p','i','running','a','Review',1,1);"
    ))
    .await
    .unwrap();
    let config_dir = tempfile::tempdir().unwrap().keep();
    let state = Arc::new(cairn_core_base::db::DbState::new(
        Arc::new(db),
        Arc::new(
            cairn_core_base::storage::SearchIndex::open_or_create(config_dir.join("search.db"))
                .unwrap(),
        ),
    ));
    let mut services = cairn_core_base::services::testing::TestServicesBuilder::new().build();
    services.git = Arc::new(cairn_core_base::services::RealGitClient);
    Some((
        project,
        Orchestrator::builder(
            state,
            Arc::new(services),
            config_dir,
            cairn_resources::testing::test_surface_ports(),
        )
        .build(),
    ))
}

#[tokio::test(flavor = "multi_thread")]
#[serial_test::serial(jj)]
async fn a_first_launch_forks_a_present_claude_transcript_and_reseeds_a_missing_one() {
    use cairn_core::internal::backends::SessionStart;
    for present in [true, false] {
        let name = if present {
            "first-launch-fork-present"
        } else {
            "first-launch-fork-missing"
        };
        let Some((_project, orch)) = job_about_to_prepare(name).await else {
            return;
        };
        let db = orch.db.local.clone();
        reopened_claude_successor(&db).await;
        if present {
            place_fork_source(&orch);
        }

        let launch = prepared(
            cairn_core::internal::execution::jobs::lifecycle::prepare_job(
                &orch,
                "j",
                &Default::default(),
            )
            .unwrap(),
        );
        let mode = db
            .query_opt_text(
                "SELECT start_mode FROM runs WHERE id = ?1",
                params![launch.run_id.as_str()],
            )
            .await
            .unwrap();
        if present {
            assert!(
                matches!(
                    &launch.session_start,
                    SessionStart::Fork { session_id, source_backend_id }
                        if session_id == "s-new" && source_backend_id == FORK_SOURCE
                ),
                "{:?}",
                launch.session_start
            );
            assert_eq!(mode.as_deref(), Some("fork"));
            assert!(transcript_missing_boundaries(&db).await.is_empty());
            assert_eq!(seeds_carrying_the_parent(&db).await, 0);
        } else {
            assert!(
                matches!(
                    &launch.session_start,
                    SessionStart::New { session_id } if session_id == "s-new"
                ),
                "{:?}",
                launch.session_start
            );
            assert_eq!(mode.as_deref(), Some("fresh"));
            assert!(
                launch.prompt.contains(PARENT_MARKER),
                "the launch delivers the parent's conversation"
            );
            assert_eq!(seeds_carrying_the_parent(&db).await, 1);
            let missing = transcript_missing_boundaries(&db).await;
            assert_eq!(missing.len(), 1, "{missing:?}");
            assert_eq!(missing[0]["kind"], "digest_reseed");
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_reopen_forks_a_present_claude_transcript_and_reseeds_a_missing_one() {
    for present in [true, false] {
        let name = if present {
            "reopen-fork-present"
        } else {
            "reopen-fork-missing"
        };
        let orch = test_orchestrator(migrated_test_db(name).await);
        let db = orch.db.local.clone();
        db.execute_script(
            "INSERT INTO workspaces(id,name,created_at,updated_at) VALUES('w','W',1,1);
             INSERT INTO projects(id,workspace_id,name,key,repo_path,created_at,updated_at) VALUES('p','w','P','p','/tmp/p',1,1);
             INSERT INTO issues(id,project_id,number,title,status,created_at,updated_at) VALUES('i','p',1,'I','active',1,1);
             INSERT INTO jobs(id,project_id,issue_id,status,node_name,uri_segment,model,created_at,updated_at)
               VALUES('j','p','i','running','builder','builder','opus',1,1);",
        )
        .await
        .unwrap();
        reopened_claude_successor(&db).await;
        if present {
            place_fork_source(&orch);
        }

        cairn_core::internal::execution::jobs::lifecycle::continue_job_impl(
            cairn_core::internal::execution::jobs::WakeCause::Addressed,
            &orch,
            "j",
            Some(cairn_core::internal::execution::jobs::ResumeMessage::operator("carry on")),
            None,
            None,
        )
        .expect("the reopened node launches");

        assert_eq!(current_session(&db).await, "s-new");
        let mode = db
            .query_opt_text(
                "SELECT start_mode FROM runs WHERE session_id = 's-new' ORDER BY created_at DESC, rowid DESC LIMIT 1",
                (),
            )
            .await
            .unwrap();
        if present {
            assert_eq!(mode.as_deref(), Some("fork"));
            assert!(transcript_missing_boundaries(&db).await.is_empty());
            assert_eq!(seeds_carrying_the_parent(&db).await, 0);
        } else {
            assert_eq!(mode.as_deref(), Some("fresh"));
            assert_eq!(seeds_carrying_the_parent(&db).await, 1);
            let missing = transcript_missing_boundaries(&db).await;
            assert_eq!(missing.len(), 1, "{missing:?}");
            assert_eq!(missing[0]["kind"], "digest_reseed");
        }
    }
}
