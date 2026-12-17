//! Moved from cairn-core `execution/jobs/lifecycle.rs` (`tests`).

use cairn_core::internal::agent_process::process::RunHandle;
use cairn_core::internal::execution::jobs::lifecycle::drain_resume_pushes;
use cairn_core::internal::execution::jobs::lifecycle::testing::*;
use cairn_core::internal::execution::jobs::lifecycle::ReseedDecision;
use cairn_core::internal::execution::jobs::lifecycle::SessionBoundary;
use cairn_core::internal::execution::jobs::lifecycle::THREAD_SEED_HEADER;
use cairn_core::internal::orchestrator::Orchestrator;
use cairn_core::internal::storage::migrated_test_db;
use cairn_db::turso::params;
use cairn_models::continuation::{
    decide_continue_action, prefix_cache_state, window_pressure_reached, ContinueAction,
    PrefixCacheState, ResumeBackend,
};
use std::sync::{Arc, Mutex};

/// A thread's session outlives its runs. A passive system direct, raised
/// against a run that then crashed and under a coalescing key of its own,
/// must ride along with the next resume, on the replacement run, as its own
/// words rather than as a pointer to the thread's home.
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
        prompt.starts_with("Attention update (passive): cairn://p/p/ux"),
        "{prompt}"
    );
    assert!(
        prompt.contains("[Direct message from system] tenet #7 approved: keep main green"),
        "{prompt}"
    );
}

/// Resume `j` cold, woken by whatever the test queued for it, and return
/// the one line its new process was sent.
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

/// A cold start's opening line is marked as not the operator's exactly
/// when a warm resume carrying the same content would be: woken only by a
/// peer or by a Cairn notice it is, and once operator text rides in the
/// same line it is not, because one line is one CLI turn.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_cold_start_is_sent_synthetic_unless_it_serves_the_operator() {
    const BATCH_NOTICE: &str = "Your run batch finished.";
    for (case, carried, synthetic) in [
        ("operator", &["ship it"][..], false),
        ("peer", &["please look"][..], true),
        ("notice", &[BATCH_NOTICE][..], true),
        ("mixed", &["ship it", "please look"][..], false),
    ] {
        let orch = idle_cold_job(&format!("cold-opening-author-{case}")).await;
        if matches!(case, "operator" | "mixed") {
            cairn_core::internal::execution::jobs::lifecycle::enqueue_continuation_message(
                &orch.db.local,
                "j",
                "ship it",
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
                            // Notices older than the delivery horizon are
                            // never claimed.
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
    }
}

/// cairn/5050: a warm process for the same session that overtakes a queued
/// cold wake takes the wake, and what it is sent is the prompt admission
/// prepared. That prompt is assembled from several durable events on the
/// turn plus the resume stamp, so no one event holds it: a bare passive
/// wake's newest event is its session boundary, which carries no prompt, and
/// a passive wake carrying a push has the briefing's wake card as its newest.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_warm_process_overtaking_a_queued_cold_wake_receives_the_prepared_prompt() {
    use cairn_core::internal::storage::RowExt as _;
    for with_push in [false, true] {
        let mut orch = idle_cold_job(&format!("warm-overtakes-cold-wake-{with_push}")).await;
        // Held before readiness, the launch waits durably in the queue.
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
        // The race closes the lease before it delivers; settling the unused
        // cold run is its last step.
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
                        cairn_core::internal::storage::DbError::Row("job not found".to_string())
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

/// A thread with history worth folding: eight turns, the earlier ones
/// carrying heavy tool output and naming a child that has since settled.
///
/// `RECENCY_FLOOR_TURNS` keeps the last three verbatim, so turns 0..4 are
/// foldable — which is what gives the composition a real `source_bytes` to
/// price a compaction against.
async fn thread_with_foldable_history(
    name: &str,
) -> (Orchestrator, Arc<cairn_core::internal::storage::LocalDb>) {
    let (orch, db) = node_with_a_provider_request(name).await;
    db.execute_script(
        "INSERT INTO threads(id, project_id, name, status, attention, created_at, updated_at)
           VALUES('t','p','general','active','none',1,1);
         UPDATE jobs SET thread_id = 't' WHERE id = 'j';",
    )
    .await
    .unwrap();

    let child_uri = "cairn://p/p/41";
    // Heavy enough that the whole prefix clears `COLD_RESEED_MIN_PREFIX_BYTES`.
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
        // The user turn names the child, so the fold reads as that child's
        // chapter rather than undifferentiated interstitial conversation.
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

    // The child settled, which is what made those turns compactable.
    cairn_core::threads::compaction::mark_child_terminal(
        &db,
        "j",
        &cairn_core::threads::compaction::ChildMark {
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

/// The trigger the most recent compaction generation recorded.
async fn compaction_trigger(db: &Arc<cairn_core::internal::storage::LocalDb>) -> Option<String> {
    db.query_opt(
        "SELECT trigger FROM thread_compactions WHERE job_id = 'j'
          ORDER BY generation DESC LIMIT 1",
        (),
        |row| cairn_core::internal::storage::RowExt::text(row, 0),
    )
    .await
    .unwrap()
}

/// Acceptance 2 on the thread path, end to end.
///
/// This is the branch nothing else reaches: `attempt_thread_compaction`
/// computes its own `prefix_bytes` from the seed's construction, selects
/// `CompactionTrigger::Expiry`, persists a generation, and rotates with
/// `RotationReason::CacheExpiry`. The digest path shares the guard but none
/// of those effects.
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

    // The window is measured and nowhere near full, so capacity cannot be
    // what fires this — only the cold prefix can.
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

    // The seed replaced the folded turns rather than carrying them.
    assert!(outcome.seed_content.contains(THREAD_SEED_HEADER));
    assert_eq!(decision.decision, "digest_reseed");
    assert_eq!(decision.cache_state, "cold");
    assert!(decision.reseed_skipped.is_none());

    // A generation was persisted, and it names expiry — the trigger whose
    // production writer CAIRN-4618 removed and this restores.
    assert_eq!(compaction_trigger(&db).await.as_deref(), Some("expiry"));

    // The thread moved to a successor session, and the predecessor names the
    // cause separably from a capacity compaction.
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
            |row| cairn_core::internal::storage::RowExt::text(row, 0)
        )
        .await
        .unwrap()
        .as_deref(),
        Some(outcome.new_session_id.as_str())
    );

    // Acceptance 6: the boundary says a rebuild happened, with a real size.
    let raw = SessionBoundary::digest_reseed("claude".into(), outcome.seed_content.len())
        .with_cache(Some(decision))
        .raw();
    assert_eq!(raw["kind"], "digest_reseed");
    assert!(raw["seedBytes"].as_u64().unwrap() > 0);
    assert_eq!(raw["cacheState"], "cold");
    assert!(raw["reseedSkipped"].is_null());
}

/// The standing-thread canary (CAIRN-4618).
///
/// A long-lived node takes turn after turn over days, going quiet between
/// them. This drives the one function on the continuation path that is
/// allowed to replace a session, thirty times, across a clock that advances
/// two hours per cycle and a transcript that grows every cycle — and asserts
/// that after all of it there is still exactly one session row, still open,
/// still the job's current one, still carrying the same native `backend_id`.
///
/// Each cycle records the wake's own provider request and then goes quiet for
/// half an hour, which is what an ordinary standing thread does: it keeps
/// talking to the provider, so its prefix never leaves the cache-readable
/// window and there is nothing to price. Under the old staleness rule every
/// one of those cycles was a rotation anyway — that is how the reference
/// install's outlier reached 78 sessions on one job. The number to watch here
/// is not that the assertions pass but that `sessions` stays at 1.
///
/// Its sibling, `a_cold_prefix_is_priced_before_it_replaces_a_conversation`,
/// covers the other half: what happens once the thread does go quiet past the
/// horizon.
///
/// The rotation that IS supposed to happen is the last step, written out
/// explicitly: once the provider reports the window nearly full, the session
/// is rebuilt. Expected rotations are test steps; there is no tolerated
/// background churn for an idle session to hide in.
#[tokio::test(flavor = "current_thread")]
async fn a_standing_session_takes_thirty_continuations_without_rotating() {
    use cairn_core::internal::storage::RowExt;
    use cairn_core::sessions::queries::get as get_session;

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

    // A warm process bound to this session, so each continuation reuses it
    // instead of spawning a provider the test environment has no account for.
    // Reuse is the ordinary warm path, and it is the path a standing thread
    // actually takes between wakes.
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

    // A reading the provider actually took, comfortably below the threshold.
    // Without one, "no rebuild" would be the absence of evidence rather than a
    // decision, and the canary would pass on a session nobody could measure.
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

    let identity = |db: Arc<cairn_core::internal::storage::LocalDb>| async move {
        let session = get_session(&db, "s1").await.unwrap();
        (session.id.clone(), session.backend_id.clone())
    };

    let mut now = 1_000_000_i64;
    for cycle in 0..30 {
        // The wake's own provider request, carrying the usage the provider
        // reported for it. Token columns are what mark it as provider
        // traffic, and provider traffic is the only thing that refreshes a
        // prompt cache.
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
        // How this session continues.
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
        // And the only step on that path that can replace it.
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

        // The node goes quiet for half an hour between turns — well inside
        // the hour Claude keeps the prefix cache-readable.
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

    // The expected rotation, as an explicit step. Nothing about the session
    // changed except the one thing that is allowed to move it: the provider
    // now reports the window nearly full.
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
    // Window pressure chose this, so no cache reading is recorded on it. The
    // boundary a capacity rebuild emits is byte-identical to what it has
    // always been — a `cacheState` here would attribute the rebuild to an
    // economic decision that never happened.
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

/// A cold prefix on a session with almost nothing behind it. The rebuild
/// would send MORE than the conversation it replaces — the framing header
/// alone outweighs the transcript — so the conversation is kept, and the
/// refusal is recorded with the numbers that produced it.
///
/// This is the case CAIRN-4618 was right about, reached now by measurement
/// rather than by refusing to look.
#[tokio::test(flavor = "current_thread")]
async fn a_cold_prefix_is_priced_before_it_replaces_a_conversation() {
    use cairn_core::internal::storage::RowExt;
    use cairn_core::sessions::queries::get as get_session;

    let (orch, db) = node_with_a_provider_request("cold-prefix-priced").await;
    let job = cairn_core::internal::execution::jobs::persistence::load_job(
        db.clone(),
        "j".to_string(),
        "cold prefix",
    )
    .await
    .unwrap();
    let session = get_session(&db, "s1").await.unwrap();

    // Two hours on, with no provider request since the first.
    let now = 2 * 60 * 60;
    let prefix_cache = cache_state_at(&db, now).await;
    assert_eq!(prefix_cache, PrefixCacheState::Cold);
    // A cold Claude session is sent to be priced rather than resumed blind.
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

    // Nothing moved. Same session, same native handle, one row.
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

    // Acceptance 6: the boundary the caller builds from this decision says
    // native resume, and carries the refusal as detail rather than as a kind.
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

/// A coordinator on issue 7 whose `turns` turns each weigh about 1,300
/// tokens, on a Claude session `s1` with run `r1`. The newest reply carries
/// `NEWEST_TURN_MARKER`.
async fn long_running_node(
    name: &str,
    turns: i64,
) -> (Orchestrator, Arc<cairn_core::internal::storage::LocalDb>) {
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

async fn session_count(db: &Arc<cairn_core::internal::storage::LocalDb>) -> i64 {
    use cairn_core::internal::storage::RowExt;
    db.query_one(
        "SELECT COUNT(*) FROM sessions WHERE job_id = 'j'",
        (),
        |row| row.i64(0),
    )
    .await
    .unwrap()
}

/// A window rotation whose seed would open the successor at or above the
/// trigger only buys the next rotation, so it is refused: no rotation, the
/// session untouched, and a visible record naming both sizes.
#[tokio::test(flavor = "current_thread")]
async fn a_window_rotation_that_would_not_relieve_pressure_is_refused() {
    use cairn_core::sessions::queries::get as get_session;

    let (orch, db) = long_running_node("node-window-refused", 40).await;
    // A window far smaller than the seed budget: the misconfiguration the
    // guard exists for.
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

/// A thread whose window is running out compacts for capacity, and records
/// no cache reading for it — the same rule the ordinary node follows, on the
/// path that has its own trigger and rotation reason.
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

    // Warm prefix, full window: capacity is the only thing choosing this.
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

    // And it is still a capacity compaction end to end, not an expiry one.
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

/// A thread pays for a rebuild in its own reasoning, and a thread with
/// nothing settled to fold has nothing to show for it.
///
/// This is refused on continuity rather than on price, and the distinction
/// matters: on a tool-heavy transcript the seed's digest projection can be
/// under half the verbatim prefix even when the composition folds *nothing*,
/// so the ratio test alone would have rotated a thread that reclaimed no
/// history at all. Hence a separate reason, and a separate assertion.
#[tokio::test(flavor = "current_thread")]
async fn a_cold_thread_with_nothing_foldable_keeps_its_conversation() {
    use cairn_core::sessions::queries::get as get_session;

    let (orch, db) = node_with_a_provider_request("cold-thread-nothing-foldable").await;
    // Make this session a thread's, which is what routes it to compaction
    // rather than the whole-transcript digest.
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

    // The thread stayed where it was, and no compaction generation was
    // written for an attempt that never rotated.
    assert!(compaction_trigger(&db).await.is_none());
    assert_eq!(
        get_session(&db, "s1").await.unwrap().status,
        cairn_core::models::SessionStatus::Open
    );
    assert_eq!(
        db.query_opt(
            "SELECT current_session_id FROM jobs WHERE id = 'j'",
            (),
            |row| cairn_core::internal::storage::RowExt::text(row, 0)
        )
        .await
        .unwrap()
        .as_deref(),
        Some("s1")
    );
}

#[tokio::test(flavor = "current_thread")]
async fn next_delivery_after_the_lifetime_sweep_takes_the_cold_reseed_path() {
    let (orch, db) = node_with_a_rebuildable_prefix("cold-after-lifetime-sweep").await;
    // The injected fixture clock is zero; the provider last saw this prefix
    // two hours earlier, independent of wall-clock execution time.
    db.execute(
        "UPDATE events SET created_at=-7200 WHERE id='e-request'",
        (),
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

/// Acceptance 1. The account moved seconds after the last request, so the
/// prefix reads cold on the new organization, the resolution of the hold
/// takes the digest, and exactly one boundary names why. With the account
/// comparison removed, or with the blanket owned-wait guard restored, this
/// resumes natively instead.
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
    // The preclaimed successor moved onto the rebuilt session with the job.
    assert_eq!(
        db.query_opt_text("SELECT session_id FROM turns WHERE id = 'successor'", ())
            .await
            .unwrap()
            .as_deref(),
        Some(successor_session.as_str())
    );
    // The seed carries the held turn's tool call paired with its result, so
    // the yielded work is not lost to the rebuild. Result bodies are elided
    // as in every digest; the pairing shows as the result's figure, where an
    // unpaired call would read `[pending]`.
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

/// An idle process still holding the refused account's credential is no
/// warm cache for a launch on another account: it is restarted, and the
/// restart is priced as the cold launch it is.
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

/// cairn/4978: a Claude session whose first launch was rejected at init
/// after the CLI had already created its conversation. Retrying under the
/// same id is refused by the CLI forever ("Session ID ... is already in
/// use"), so the next continuation must rotate to a fresh id and carry the
/// pending input there.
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
        Some(cairn_core::internal::execution::jobs::ResumeMessage::authored("carry this forward")),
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
        serde_json::from_value::<cairn_core::internal::storage::PreparedSessionStart>(start)
            .unwrap(),
        cairn_core::internal::storage::PreparedSessionStart::New {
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

/// A launch that spawned and crashed before writing a single event leaves
/// nothing to carry: the successor launches unseeded under a fresh id, which
/// is exactly what a same-id retry would have sent.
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
        Some(cairn_core::internal::execution::jobs::ResumeMessage::authored("carry this forward")),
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

/// An operator's thread message arrives as a direct push keyed with the
/// operator-message marker; that typed fact, not its urgency, makes it urgent.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_operator_thread_message_enqueues_urgent() {
    let orch = idle_cold_job("origin-operator-thread").await;
    direct_message(&orch, "m-operator", None).await;
    assert_eq!(
        continue_cold(&orch, None, None).await,
        (1, "operator".to_string())
    );
}

/// A rebuild priced worth its bytes still never rotates under a launch that
/// durable admission holds queued; promotion then starts that launch on the
/// open session.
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

/// A cold prefix whose transcript cannot be read is not rebuilt: there is no
/// baseline to price against, so the session stays open and nothing rotates.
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

    // Every later read of the transcript fails rather than returning rows.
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

/// Job `j` after a reopen: its merged Claude session `s-parent` (whose
/// conversation carries [`PARENT_MARKER`]) replaced by an open successor
/// `s-new` that has not launched, the shape both fork sites see.
async fn reopened_claude_successor(db: &cairn_core::internal::storage::LocalDb) {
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

/// Put [`FORK_SOURCE`]'s record in the managed transcript store.
fn place_fork_source(orch: &Orchestrator) {
    let root = orch.credential_store_handle().config_dir().to_path_buf();
    let project = cairn_common::claude_stores::claude_transcript_stores(&root)[0].join("-work");
    std::fs::create_dir_all(&project).unwrap();
    std::fs::write(project.join(format!("{FORK_SOURCE}.jsonl")), "{}\n").unwrap();
}

/// Stored seeds that carry the parent's conversation.
async fn seeds_carrying_the_parent(db: &cairn_core::internal::storage::LocalDb) -> i64 {
    db.query_opt_i64(
        "SELECT COUNT(*) FROM events WHERE event_type = 'user:seed' AND data LIKE ?1",
        params![format!("%{PARENT_MARKER}%")],
    )
    .await
    .unwrap()
    .unwrap_or(0)
}

async fn transcript_missing_boundaries(
    db: &cairn_core::internal::storage::LocalDb,
) -> Vec<serde_json::Value> {
    session_boundaries(db)
        .await
        .into_iter()
        .filter(|boundary| boundary["reason"] == "transcript_missing")
        .collect()
}

/// A job about to make its first launch in a real project store, as core's
/// own `prepare_job` tests set one up. `None` without a jj binary.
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
    let state = Arc::new(cairn_core::internal::db::DbState::new(
        Arc::new(db),
        Arc::new(
            cairn_core::internal::storage::SearchIndex::open_or_create(
                config_dir.join("search.db"),
            )
            .unwrap(),
        ),
    ));
    let mut services = cairn_core::internal::services::testing::TestServicesBuilder::new().build();
    services.git = Arc::new(cairn_core::internal::services::RealGitClient);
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

/// A first launch forks a Claude source whose record is on disk, and starts
/// a missing one fresh on a seed of the parent's conversation, marked
/// `transcript_missing`.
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
            cairn_core::internal::execution::jobs::lifecycle::prepare_job(&orch, "j").unwrap(),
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

/// The reopen's own retry of a handle-less successor forks a present Claude
/// source and reseeds a missing one from the parent's conversation.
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
            Some(cairn_core::internal::execution::jobs::ResumeMessage::authored("carry on")),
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
