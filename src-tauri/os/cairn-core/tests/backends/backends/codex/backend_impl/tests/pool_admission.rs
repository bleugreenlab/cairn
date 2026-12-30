use super::*;
use cairn_core::internal::backends::{backend_for_name, launch};

async fn config_as(orch: &Orchestrator, start: SessionStart) -> SessionConfig {
    let mut config = cairn_core::internal::orchestrator::models::testing::config(
        "run-pool",
        "session-pool",
        "gpt-coverage",
        false,
    );
    config.account_id = pinned_account(orch).await;
    config.session_start = start;
    config
}

async fn launch_start(orch: &Orchestrator, config: SessionConfig) -> Result<(), String> {
    launch_attached(orch, move |orch| {
        launch::start_session(
            orch,
            "codex",
            backend_for_name(Some("codex")).as_ref(),
            config,
        )
    })
    .await
}

fn admit_slot(orch: &Orchestrator, config: &SessionConfig) -> (String, impl Sized) {
    let key = CodexBackend
        .ordinary_placement(orch, config.identity.as_ref())
        .and_then(|placement| placement.server_instance_key)
        .expect("the fixture's identity pools");
    let slot = orch.codex_pool.reserve_slot(&key);
    let concrete = slot.concrete_key();
    (concrete, orch.codex_pool.admit("run-pool", slot))
}

async fn stop_run_pool(orch: &Orchestrator) {
    let server = orch
        .process_state
        .pooled_attachment("run-pool")
        .unwrap()
        .server()
        .clone();
    let stopped = orch.clone();
    tokio::task::spawn_blocking(move || {
        cairn_core::internal::orchestrator::lifecycle::kill_session_with_reason(
            &stopped,
            "run-pool",
            "user_stop",
            cairn_core::internal::orchestrator::lifecycle::TerminalPolicy::Finalize,
        )
    })
    .await
    .unwrap()
    .unwrap();
    assert!(server.settle_releases(std::time::Duration::from_secs(10)));
}

#[tokio::test(flavor = "multi_thread")]
async fn a_pooled_native_replacement_resumes_once_then_starts_seeded() {
    use cairn_core::execution::jobs::replacement::ReplacementContinuation;
    use cairn_models::wire::MessageContent;

    const CORRECTED: &str = "CORRECTED-C";
    const SEED: &str = "SAFE PREFIX KEEP-A";

    let (orch, _requests, scripted) = pooled_fixture().await;
    orch.run_bearers.mark_callback_socket_live();
    orch.db
        .local
        .execute_script(
            "INSERT INTO jobs(id, project_id, node_name, uri_segment, status, created_at, updated_at)
                 VALUES ('job', 'project-pool', 'editor', 'editor', 'running', 1, 1);
             INSERT INTO turns(id, session_id, run_id, job_id, sequence, state, start_reason,
                     created_at, started_at, updated_at)
                 VALUES ('turn-op-pool', 'session-pool', 'run-pool', 'job-pool', 2, 'pending',
                         'correction', 1, 1, 1);",
        )
        .await
        .unwrap();
    let boot = orch.boot_at;
    install_replacement(
        &orch.db.local,
        "op-pool",
        "run-pool",
        &ReplacementContinuation::Native {
            conversation_id: "thread-s".to_string(),
            fallback_seed: SEED.to_string(),
            prepared_boot: boot,
        },
    )
    .await;
    let corrected = |orch: &Orchestrator| {
        let orch = orch.clone();
        async move {
            let mut config = config_as(
                &orch,
                SessionStart::Resume {
                    session_id: "session-pool".to_string(),
                    backend_id: "thread-s".to_string(),
                },
            )
            .await;
            config.prompt = CORRECTED.to_string();
            config.message_content = MessageContent::text(CORRECTED);
            config
        }
    };
    let native_token = |orch: &Orchestrator| {
        let db = orch.db.local.clone();
        async move {
            db.query_opt(
                "SELECT native_start_token FROM message_replacements WHERE id = 'op-pool'",
                (),
                |row| cairn_db::storage::RowExt::opt_text(row, 0),
            )
            .await
            .unwrap()
            .flatten()
        }
    };
    let turn_inputs = |sent: &[serde_json::Value]| {
        sent.iter()
            .filter(|request| request["method"] == "turn/start")
            .map(|request| request["params"]["input"].to_string())
            .collect::<Vec<_>>()
    };

    let first = corrected(&orch).await;
    let (claimed, admitted) = admit_slot(&orch, &first);
    launch_start(&orch, first).await.unwrap();
    drop(admitted);
    let server = orch
        .process_state
        .pooled_attachment("run-pool")
        .unwrap()
        .identity()
        .server_id
        .clone();
    assert!(
        claimed.ends_with(&format!("#{server}")),
        "{claimed} names {server}"
    );
    assert_eq!(scripted.servers_started(), 1);
    assert_eq!(
        thread_lifecycle(&scripted.sent_to(0)),
        [
            pair("thread/resume", "thread-s"),
            pair("turn/start", "thread-s")
        ]
    );
    assert_eq!(native_token(&orch).await, Some(format!("{boot}:run-pool")));
    stop_run_pool(&orch).await;
    orch.db
        .local
        .execute(
            "UPDATE runs SET status='starting', started_at=NULL, exited_at=NULL, exit_reason=NULL WHERE id='run-pool'",
            (),
        )
        .await
        .unwrap();

    let before = scripted.sent_to(0).len();
    let retried = corrected(&orch).await;
    let (claimed, admitted) = admit_slot(&orch, &retried);
    assert!(
        claimed.ends_with(&format!("#{server}")),
        "{claimed} names {server}"
    );
    launch_start(&orch, retried).await.unwrap();
    drop(admitted);
    assert_eq!(scripted.servers_started(), 1, "no other server");
    let second = scripted.sent_to(0)[before..].to_vec();
    assert_eq!(
        thread_lifecycle(&second),
        [pair("thread/start", ""), pair("turn/start", "thread-fresh")]
    );
    let inputs = turn_inputs(&second);
    assert_eq!(inputs.len(), 1);
    assert!(inputs[0].contains(SEED), "{inputs:?}");
    assert_eq!(inputs[0].matches(CORRECTED).count(), 1, "{inputs:?}");
    assert_eq!(
        orch.process_state
            .pooled_attachment("run-pool")
            .unwrap()
            .identity()
            .server_id,
        server
    );
    assert_eq!(native_token(&orch).await, Some(format!("{boot}:run-pool")));
}

use cairn_core_base::storage::PreparedSessionStart;

fn prepared_resume() -> PreparedSessionStart {
    PreparedSessionStart::Resume {
        session_id: "session-pool".into(),
        backend_id: "thread-s".into(),
    }
}

fn prepared_fork() -> PreparedSessionStart {
    PreparedSessionStart::Fork {
        session_id: "session-pool".into(),
        source_backend_id: "thread-parent".into(),
    }
}

async fn set_prepared_start(orch: &Orchestrator, start: PreparedSessionStart) {
    orch.db.local.execute(
        "UPDATE prepared_ordinary_launches SET session_start_json = ?1, provider_account_id = ?2
         WHERE request_id = 'req-pool'",
        (serde_json::to_string(&start).unwrap(), pinned_account(orch).await),
    ).await.unwrap();
}

async fn current_pool_key(orch: &Orchestrator) -> String {
    let identity = orch
        .resolve_available_routed_account(
            cairn_core::credentials::RoutedProvider::Codex,
            Some("project-pool"),
            &pinned_account(orch).await.unwrap(),
            Some("gpt-5.4"),
        )
        .unwrap();
    CodexBackend
        .ordinary_placement(orch, Some(&identity))
        .unwrap()
        .server_instance_key
        .unwrap()
}

async fn drain_start(orch: &Orchestrator, start: PreparedSessionStart) -> String {
    orch.run_bearers.mark_callback_socket_live();
    let key = current_pool_key(orch).await;
    leased_launch(orch, Some(&key)).await;
    set_prepared_start(orch, start).await;
    orch.db
        .local
        .execute_script(
            "UPDATE runtime_admission_requests SET state = 'queued', lease_generation = 0
          WHERE request_id = 'req-pool';
         INSERT INTO events(id, run_id, turn_id, sequence, event_type, data, timestamp, created_at)
         VALUES ('event-pool', 'run-pool', 'turn-pool', 1, 'user',
                 '{\"eventType\":\"user\",\"content\":\"hi\",\"isError\":false}', 1, 1);",
        )
        .await
        .unwrap();
    orch.mark_startup_recovery_ready();
    cairn_core::execution::jobs::promote_private_lane(orch, "codex-session-process");
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(10);
    loop {
        let (state, _, claim) = admission_row(orch).await;
        if let Some(attachment) = orch.process_state.pooled_attachment("run-pool") {
            if state == "active" {
                let server = attachment.identity().server_id.clone();
                assert_eq!(claim, Some(format!("{key}#{server}")));
                return server;
            }
        }
        assert!(
            std::time::Instant::now() < deadline,
            "no active attachment: {state}, {claim:?}"
        );
        tokio::time::sleep(std::time::Duration::from_millis(20)).await;
    }
}

fn opens(scripted: &ScriptedAppServer, ordinal: usize) -> Vec<(String, String)> {
    thread_lifecycle(&scripted.sent_to(ordinal))
        .into_iter()
        .filter(|(method, _)| {
            matches!(
                method.as_str(),
                "thread/start" | "thread/resume" | "thread/fork"
            )
        })
        .collect()
}

fn assert_only_open(scripted: &ScriptedAppServer, method: &str, thread: &str) {
    assert_eq!(scripted.servers_started(), 1);
    assert_eq!(opens(scripted, 0), [pair(method, thread)]);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_resumed_session_opens_on_the_server_admission_pinned() {
    let (orch, _, scripted) = pooled_fixture().await;
    drain_start(&orch, prepared_resume()).await;
    assert_only_open(&scripted, "thread/resume", "thread-s");
}

async fn pool_text(orch: &Orchestrator, sql: &str) -> Option<String> {
    orch.db.local.query_opt_text(sql, ()).await.unwrap()
}

async fn becomes(orch: &Orchestrator, sql: &str, wanted: &str) {
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(5);
    loop {
        let found = pool_text(orch, sql).await;
        if found.as_deref() == Some(wanted) {
            return;
        }
        assert!(
            std::time::Instant::now() < deadline,
            "{sql}: {found:?}, not {wanted}"
        );
        tokio::time::sleep(std::time::Duration::from_millis(20)).await;
    }
}

fn deliver(orch: &Orchestrator, method: &str, mut params: serde_json::Value) {
    let attachment = orch.process_state.pooled_attachment("run-pool").unwrap();
    params["threadId"] = attachment.thread_id().into();
    attachment
        .server()
        .router()
        .deliver(serde_json::json!({"method": method, "params": params}));
}

fn prepared_new() -> PreparedSessionStart {
    PreparedSessionStart::New {
        session_id: "session-pool".into(),
    }
}

const START_MARKER: &str =
    "SELECT turn_id FROM events WHERE event_type='system:codex_goal_turn_started'";

const ACTIVE_LEASE: &str =
    "SELECT provider_turn_id FROM codex_watchdog_leases WHERE state='active'";

#[tokio::test(flavor = "multi_thread")]
async fn a_launch_turn_attaches_whether_its_start_is_early_or_lost() {
    for (start, goal_turn) in [
        (prepared_new(), Some("goal-turn")),
        (prepared_resume(), Some("goal-turn")),
        (prepared_new(), None),
    ] {
        let provider_turn = goal_turn.unwrap_or("turn-1");
        let (orch, _, scripted) = pooled_fixture().await;
        *scripted.goal_turn.lock().unwrap() = goal_turn.map(|id| GoalTurnAtOpen {
            id,
            then: Vec::new(),
            steered: true,
        });
        orch.db
            .local
            .execute(
                "UPDATE jobs SET task_description = 'Do the work' WHERE id = 'job-pool'",
                (),
            )
            .await
            .unwrap();
        drain_start(&orch, start).await;
        assert!(scripted
            .sent_to(0)
            .iter()
            .any(|sent| sent["method"] == "thread/goal/set"));
        becomes(&orch, START_MARKER, "turn-pool").await;
        becomes(&orch, ACTIVE_LEASE, provider_turn).await;
        orch.db
            .local
            .execute(
                r#"INSERT INTO queued_messages(id, job_id, content, delivery, created_at, operator_author_provenance)
                   VALUES('queued-mid-turn','job-pool','READ-THIS-NEXT','queue',1,
                          '{"kind":"operator","principal":{"kind":"machine","device_id":"fixture"}}')"#,
                (),
            )
            .await
            .unwrap();
        let item = serde_json::json!({
            "id": "call-1", "type": "commandExecution", "command": "true", "cwd": "/tmp",
            "aggregatedOutput": "done", "exitCode": 0, "status": "completed"
        });
        for method in ["item/started", "item/completed"] {
            deliver(
                &orch,
                method,
                serde_json::json!({"turnId": provider_turn, "item": item}),
            );
        }
        becomes(
            &orch,
            "SELECT turn_id FROM events WHERE event_type='tool_result'",
            "turn-pool",
        )
        .await;
        deliver(
            &orch,
            "turn/completed",
            serde_json::json!({"turn": {"id": provider_turn, "status": "completed"}}),
        );
        becomes(
            &orch,
            "SELECT state FROM turns WHERE id='turn-pool'",
            "complete",
        )
        .await;
        let delivered = eventually(|| {
            scripted.sent_to(0).iter().any(|sent| {
                sent["method"] == "turn/start"
                    && sent["params"]["input"]
                        .to_string()
                        .contains("READ-THIS-NEXT")
            })
        });
        let sent: Vec<_> = scripted
            .sent_to(0)
            .into_iter()
            .filter(|sent| sent["method"] == "turn/start")
            .map(|sent| sent["params"]["input"].to_string())
            .collect();
        assert!(
            delivered,
            "the queued message opens the next turn: {sent:?}"
        );
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_goal_turn_that_ended_before_the_prompt_leaves_only_its_usage() {
    let (orch, _, scripted) = pooled_fixture().await;
    orch.db
        .local
        .execute(
            "UPDATE jobs SET task_description = 'Do the work' WHERE id = 'job-pool'",
            (),
        )
        .await
        .unwrap();
    let on_thread = |method: &str, mut params: serde_json::Value| {
        params["threadId"] = "thread-fresh".into();
        serde_json::json!({"method": method, "params": params})
    };
    let item = serde_json::json!({
        "id": "goal-call", "type": "commandExecution", "command": "true", "cwd": "/tmp",
        "aggregatedOutput": "goal", "exitCode": 0, "status": "completed"
    });
    let usage = serde_json::json!({"inputTokens": 41, "outputTokens": 7, "totalTokens": 48});
    *scripted.goal_turn.lock().unwrap() = Some(GoalTurnAtOpen {
        id: "goal-turn",
        then: vec![
            on_thread(
                "item/started",
                serde_json::json!({"turnId": "goal-turn", "item": item}),
            ),
            on_thread(
                "item/completed",
                serde_json::json!({"turnId": "goal-turn", "item": item}),
            ),
            on_thread(
                "thread/tokenUsage/updated",
                serde_json::json!({"turnId": "goal-turn", "tokenUsage": {"last": usage, "total": usage}}),
            ),
            on_thread(
                "turn/completed",
                serde_json::json!({"turn": {"id": "goal-turn", "status": "completed"}}),
            ),
        ],
        steered: false,
    });
    drain_start(&orch, prepared_new()).await;
    becomes(&orch, ACTIVE_LEASE, "turn-1").await;
    becomes(
        &orch,
        "SELECT CAST(output_tokens AS TEXT) FROM events WHERE event_type='result:success'",
        "7",
    )
    .await;
    for (sql, expected) in [
        ("SELECT state FROM turns WHERE id='turn-pool'", "running"),
        (
            "SELECT CAST(COUNT(*) AS TEXT) FROM events WHERE event_type IN ('assistant','tool_result')",
            "0",
        ),
        (ACTIVE_LEASE, "turn-1"),
    ] {
        assert_eq!(pool_text(&orch, sql).await.as_deref(), Some(expected), "{sql}");
    }
    deliver(
        &orch,
        "turn/completed",
        serde_json::json!({"turn": {"id": "turn-1", "status": "completed"}}),
    );
    becomes(
        &orch,
        "SELECT state FROM turns WHERE id='turn-pool'",
        "complete",
    )
    .await;
}

fn reports_turns(
    scripted: &ScriptedAppServer,
    read: impl FnMut() -> Vec<serde_json::Value> + Send + 'static,
) {
    *scripted.on_thread_read.lock().unwrap() = Some(Box::new(read));
}

async fn assert_run_untouched(orch: &Orchestrator, why: &str) {
    let run = "SELECT status || ':' || COALESCE(exit_reason, '') FROM runs WHERE id='run-pool'";
    assert_eq!(
        pool_text(orch, run).await.as_deref(),
        Some("live:"),
        "{why}"
    );
    assert!(
        orch.process_state.pooled_attachment("run-pool").is_some(),
        "{why}"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn a_lease_or_successor_that_appears_during_the_probe_stops_the_sweep() {
    const GENERATION: &str = "SELECT generation || ':' || state FROM codex_watchdog_leases";
    for (successor, reader_gone) in [(false, false), (false, true), (true, false), (true, true)] {
        let case = format!("successor={successor} reader_gone={reader_gone}");
        let (orch, _, scripted) = pooled_fixture().await;
        drain_start(&orch, prepared_new()).await;
        becomes(&orch, ACTIVE_LEASE, "turn-1").await;
        orch.db
            .local
            .execute_script(
                "UPDATE codex_watchdog_leases SET state='disarmed', armed_at=0, generation='sampled'",
            )
            .await
            .unwrap();
        let gone = reader_gone.then(|| orch.process_state.attach_requests.listen("run-pool").0);
        let probed = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let (during, seen) = (orch.clone(), probed.clone());
        reports_turns(&scripted, move || {
            seen.store(true, std::sync::atomic::Ordering::SeqCst);
            if successor {
                let identity = during
                    .process_state
                    .capture_process_identity("run-pool")
                    .unwrap();
                during
                    .process_state
                    .begin_turn_if_identity(&identity, "turn-next")
                    .unwrap();
            } else {
                let db = during.db.local.clone();
                cairn_core_base::storage::run_db_blocking(move || async move {
                    db.execute_script(
                        "UPDATE codex_watchdog_leases SET state='active', generation='newer'",
                    )
                    .await
                    .map_err(|error| error.to_string())
                })
                .unwrap();
            }
            Vec::new()
        });
        sweep_unattached(&orch).await;
        assert!(probed.load(std::sync::atomic::Ordering::SeqCst), "{case}");
        assert_run_untouched(&orch, &case).await;
        let lease = if successor {
            "sampled:disarmed"
        } else {
            "newer:active"
        };
        assert_eq!(
            pool_text(&orch, GENERATION).await.as_deref(),
            Some(lease),
            "{case}"
        );
        drop(gone);
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_live_turn_nobody_can_attach_ends_once_codex_itself_goes_silent() {
    use std::time::Duration;
    for reader_gone in [true, false] {
        let (orch, _, scripted) = pooled_fixture().await;
        drain_start(&orch, prepared_new()).await;
        becomes(&orch, ACTIVE_LEASE, "turn-1").await;
        orch.db
            .local
            .execute_script("DELETE FROM codex_watchdog_leases")
            .await
            .unwrap();
        let (_token, requests) = orch.process_state.attach_requests.listen("run-pool");
        let _unanswered = (!reader_gone).then_some(requests);
        let live = || vec![serde_json::json!({"id": "turn-1", "status": "inProgress"})];
        let tool = serde_json::json!({
            "turnId": "turn-1",
            "item": {"id": "native", "type": "commandExecution", "command": "true", "cwd": "/tmp",
                     "aggregatedOutput": "", "exitCode": 0, "status": "completed"}
        });

        reports_turns(&scripted, live);
        deliver(&orch, "item/started", tool.clone());
        assert_eq!(sweep_stalled_after(&orch, Duration::ZERO).await, 1);
        assert_run_untouched(&orch, "a running tool may be silent").await;
        deliver(&orch, "item/completed", tool);

        if reader_gone {
            let limit = Duration::from_secs(1);
            tokio::time::sleep(limit + Duration::from_millis(100)).await;
            let during = orch.clone();
            reports_turns(&scripted, move || {
                deliver(
                    &during,
                    "item/agentMessage/delta",
                    serde_json::json!({"turnId": "turn-1", "delta": "working"}),
                );
                live()
            });
            assert_eq!(sweep_stalled_after(&orch, limit).await, 1);
            assert_run_untouched(&orch, "Codex worked during the probe").await;
            reports_turns(&scripted, live);
        }

        assert_eq!(sweep_stalled_after(&orch, Duration::ZERO).await, 1);
        becomes(
            &orch,
            "SELECT exit_reason FROM runs WHERE id='run-pool'",
            "watchdog_arm_failed",
        )
        .await;
        becomes(
            &orch,
            "SELECT CAST(COUNT(*) AS TEXT) FROM turns WHERE state='running'",
            "0",
        )
        .await;
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn the_sweep_takes_an_unconfirmed_delivery_only_once_codex_announces_its_turn() {
    use std::time::Duration;
    for recordable in [true, false] {
        let (orch, _scripted) = lose_cold_opening_with(recordable).await;
        let unconfirmed = if recordable { "failed" } else { "running" };
        let (_token, gone) = orch.process_state.attach_requests.listen("run-pool");
        drop(gone);
        assert_eq!(turn_state(&orch, "turn-pool").await, unconfirmed);
        assert_eq!(sweep_stalled_after(&orch, Duration::ZERO).await, 0);
        assert_eq!(turn_state(&orch, "turn-pool").await, unconfirmed);
        assert_run_untouched(&orch, "its own recovery still holds the delivery").await;

        deliver(
            &orch,
            "turn/started",
            serde_json::json!({"turn": {"id": "turn-late", "status": "inProgress"}}),
        );
        becomes(&orch, ACTIVE_LEASE, "turn-late").await;
        let adopted = orch.process_state.get_current_turn_id("run-pool").unwrap();
        assert_eq!(adopted == "turn-pool", !recordable);
        assert_eq!(sweep_stalled_after(&orch, Duration::ZERO).await, 0);
        assert_run_untouched(&orch, "an adopted turn is watched like any other").await;

        orch.db
            .local
            .execute_script("DELETE FROM codex_watchdog_leases")
            .await
            .unwrap();
        assert_eq!(sweep_stalled_after(&orch, Duration::ZERO).await, 1);
        assert_eq!(turn_state(&orch, &adopted).await, "interrupted");
        if !recordable {
            turn_writes(&orch, "DROP TRIGGER unrecordable_failure").await;
            tokio::time::sleep(Duration::from_millis(500)).await;
            assert_eq!(
                turn_state(&orch, &adopted).await,
                "interrupted",
                "the late record of the lost delivery does not end the turn again"
            );
        }
    }
}

async fn sweep_unattached(orch: &Orchestrator) -> usize {
    use cairn_core::internal::orchestrator::lifecycle::STALLED_AFTER;
    sweep_stalled_after(orch, STALLED_AFTER).await
}

async fn sweep_stalled_after(orch: &Orchestrator, stalled_after: std::time::Duration) -> usize {
    use cairn_core::internal::orchestrator::lifecycle::{
        sweep_unattached_codex_turns_at, UNATTACHED_GRACE_SECS,
    };
    let orch = orch.clone();
    let later = chrono::Utc::now().timestamp() + UNATTACHED_GRACE_SECS + 1;
    tokio::task::spawn_blocking(move || {
        sweep_unattached_codex_turns_at(&orch, later, stalled_after)
    })
    .await
    .unwrap()
}

#[tokio::test(flavor = "multi_thread")]
async fn a_running_turn_without_a_lease_is_attached_and_ended_only_when_nothing_can_attach_it() {
    let (orch, _, scripted) = pooled_fixture().await;
    drain_start(&orch, prepared_new()).await;
    becomes(&orch, ACTIVE_LEASE, "turn-1").await;
    let run = |sql: &'static str| {
        let db = orch.db.local.clone();
        async move { db.execute_script(sql).await.unwrap() }
    };
    assert_eq!(sweep_unattached(&orch).await, 0, "a watched turn is left");

    run("UPDATE codex_watchdog_leases SET state='disarmed'").await;
    assert_eq!(
        sweep_unattached(&orch).await,
        0,
        "a lease released on purpose is left"
    );

    run("DELETE FROM codex_watchdog_leases").await;
    let claim = orch.claim_job_launch("job-pool", "run-pool");
    assert_eq!(sweep_unattached(&orch).await, 0, "a launch in flight");
    drop(claim);
    run("INSERT INTO agent_waits(id,job_id,run_id,session_id,predecessor_turn_id,tool_use_id,condition_json,created_at)
         VALUES('w','job-pool','run-pool','session-pool','turn-pool','call','{}',1)")
    .await;
    assert_eq!(sweep_unattached(&orch).await, 0, "a parked wait");
    run("DELETE FROM agent_waits;
         INSERT INTO tool_calls(id,job_id,run_id,number,verb,payload_bytes,received_ms,expires_ms)
         VALUES('c','job-pool','run-pool',1,'run',0,1,1)")
    .await;
    assert_eq!(sweep_unattached(&orch).await, 0, "a call being answered");
    run("DELETE FROM tool_calls").await;

    assert_eq!(sweep_unattached(&orch).await, 1);
    becomes(&orch, ACTIVE_LEASE, "turn-1").await;
    assert_eq!(
        pool_text(&orch, "SELECT state FROM turns WHERE id='turn-pool'")
            .await
            .as_deref(),
        Some("running"),
        "an attached turn keeps working"
    );

    run("DELETE FROM codex_watchdog_leases").await;
    let live = || vec![serde_json::json!({"id": "turn-1", "status": "inProgress"})];
    reports_turns(&scripted, live);
    let (_silent, unread) = orch.process_state.attach_requests.listen("run-pool");
    for _ in 0..3 {
        assert_eq!(sweep_unattached(&orch).await, 1);
    }
    assert_run_untouched(&orch, "a slow reader proves nothing about a live turn").await;
    reports_turns(&scripted, Vec::new);
    assert_eq!(sweep_unattached(&orch).await, 1);
    assert_run_untouched(&orch, "a slow reader may still hold the turn's end").await;
    drop(unread);
    reports_turns(&scripted, live);
    for _ in 0..3 {
        assert_eq!(sweep_unattached(&orch).await, 1);
    }
    assert_run_untouched(&orch, "Codex still runs the turn").await;

    reports_turns(&scripted, Vec::new);
    assert_eq!(sweep_unattached(&orch).await, 1);
    becomes(
        &orch,
        "SELECT exit_reason FROM runs WHERE id='run-pool'",
        "watchdog_arm_failed",
    )
    .await;
    becomes(
        &orch,
        "SELECT CAST(COUNT(*) AS TEXT) FROM turns WHERE state='running'",
        "0",
    )
    .await;
    becomes(
        &orch,
        "SELECT wake FROM attention_pushes WHERE key='codex-unwatched:run-pool'",
        "passive",
    )
    .await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_resume_whose_thread_is_gone_starts_fresh_on_the_same_slot() {
    let (orch, _, scripted) = pooled_fixture().await;
    orch.run_bearers.mark_callback_socket_live();
    scripted
        .missing_threads
        .lock()
        .unwrap()
        .insert("thread-s".into());
    let config = config_as(
        &orch,
        SessionStart::Resume {
            session_id: "session-pool".into(),
            backend_id: "thread-s".into(),
        },
    )
    .await;
    let auth = config
        .identity
        .as_ref()
        .unwrap()
        .codex_auth
        .clone()
        .unwrap();
    let (server, ticket, _) = {
        let orch = orch.clone();
        tokio::task::spawn_blocking(move || acquire_shard(&orch, &auth, None))
            .await
            .unwrap()
            .unwrap()
    };
    let claimed = ticket.concrete_key();
    let admitted = orch.codex_pool.admit("run-pool", ticket);
    let before = orch.codex_pool.snapshot().servers.pop().unwrap();
    assert_eq!((before.live_threads, before.tickets), (0, 1));
    admit_run_pool(&orch, Some(&claimed)).await;
    launch_start(&orch, config).await.unwrap();
    drop(admitted);
    let attachment = orch.process_state.pooled_attachment("run-pool").unwrap();
    let server_id = &attachment.identity().server_id;
    assert_eq!(claimed.rsplit_once('#').unwrap().1, server_id);
    assert!(Arc::ptr_eq(&server, attachment.server()));
    let snapshot = orch.codex_pool.snapshot();
    assert_eq!(snapshot.servers.len(), 1);
    let server = &snapshot.servers[0];
    assert_eq!(&server.server_id, server_id);
    assert_eq!((server.live_threads, server.tickets), (1, 0));
    assert_eq!(
        server.live_threads + server.tickets,
        before.live_threads + before.tickets
    );
    assert_eq!(scripted.servers_started(), 1);
    assert_eq!(
        opens(&scripted, 0),
        [pair("thread/resume", "thread-s"), pair("thread/start", "")]
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn a_fork_opens_on_the_server_admission_pinned() {
    let (orch, _, scripted) = pooled_fixture().await;
    drain_start(&orch, prepared_fork()).await;
    assert_only_open(&scripted, "thread/fork", "thread-parent");
}

#[tokio::test(flavor = "multi_thread")]
async fn a_delegated_task_opens_on_the_server_admission_pinned() {
    let (orch, _, scripted) = pooled_fixture().await;
    let start = PreparedSessionStart::New {
        session_id: "session-pool".into(),
    };
    drain_start(&orch, start).await;
    assert_only_open(&scripted, "thread/start", "");
}

#[tokio::test(flavor = "multi_thread")]
async fn a_watchdog_recovery_resume_opens_where_admitted() {
    let (orch, _, scripted) = pooled_fixture().await;
    let config = config_as(
        &orch,
        SessionStart::Resume {
            session_id: "session-pool".into(),
            backend_id: "thread-watchdog".into(),
        },
    )
    .await;
    orch.run_bearers.mark_callback_socket_live();
    let (claimed, admitted) = admit_slot(&orch, &config);
    admit_run_pool(&orch, Some(&claimed)).await;
    launch_start(&orch, config).await.unwrap();
    drop(admitted);
    let attachment = orch.process_state.pooled_attachment("run-pool").unwrap();
    assert_eq!(
        claimed.rsplit_once('#').unwrap().1,
        attachment.identity().server_id
    );
    assert_only_open(&scripted, "thread/resume", "thread-watchdog");
}

#[tokio::test(flavor = "multi_thread")]
async fn loss_recovery_takes_a_ticket_on_a_live_server() {
    let (orch, _, scripted) = pooled_fixture().await;
    let lost = drain_start(&orch, prepared_resume()).await;
    let registration = orch
        .process_state
        .capture_process_identity("run-pool")
        .unwrap();
    make_idle(&orch).await;
    let before = scripted.servers_started();
    scripted.streams.lock().unwrap().clear();
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(10);
    let successor = loop {
        if let Some(attachment) = orch.process_state.pooled_attachment("run-pool") {
            let id = &attachment.identity().server_id;
            let (state, _, claim) = admission_row(&orch).await;
            if *id != lost
                && state == "active"
                && claim
                    .as_deref()
                    .and_then(|key| key.rsplit_once('#'))
                    .is_some_and(|(_, server)| server == id)
            {
                break id.clone();
            }
        }
        assert!(
            std::time::Instant::now() < deadline,
            "no active successor claim"
        );
        tokio::time::sleep(std::time::Duration::from_millis(20)).await;
    };
    let snapshot = orch.codex_pool.snapshot();
    let server = snapshot
        .servers
        .iter()
        .find(|entry| entry.server_id == successor)
        .unwrap();
    assert!(!server.closed && !server.retiring);
    assert_eq!((server.live_threads, server.tickets), (1, 0));
    assert_eq!(scripted.servers_started(), before + 1);
    assert_eq!(opens(&scripted, 0), [pair("thread/resume", "thread-s")]);
    assert_eq!(opens(&scripted, 1), [pair("thread/resume", "thread-s")]);

    let late = orch.clone();
    let ended = tokio::task::spawn_blocking(move || {
        cairn_core::internal::orchestrator::lifecycle::end_unwatched_codex_run(
            &late,
            &late.db.local,
            &registration,
            "the lost reader could not arm its watchdog",
        )
    })
    .await
    .unwrap();
    assert_eq!(ended, Ok(false));
    assert_run_untouched(&orch, "a lost reader cannot end its successor").await;
}

#[tokio::test(flavor = "multi_thread")]
async fn each_start_kind_is_readmitted_when_its_placement_changed() {
    use cairn_models::managed::{codex::CODEX, testing};

    for start in [prepared_resume(), prepared_fork()] {
        let (mut orch, _, scripted) = pooled_fixture().await;
        let dir = tempfile::tempdir().unwrap();
        let tool = configure_incompatible_codex(&mut orch, dir.path());
        orch.run_bearers.mark_callback_socket_live();
        let old_key = current_pool_key(&orch).await;
        let (lease, mut snapshot) = leased_launch(&orch, Some(&old_key)).await;
        testing::installed_release(&CODEX, dir.path(), "exit 1");
        assert!(tool.installed().is_some());
        assert_ne!(current_pool_key(&orch).await, old_key);
        set_prepared_start(&orch, start.clone()).await;
        snapshot.session_start = start;
        snapshot.provider_account_id = pinned_account(&orch).await;
        let (_, sequence, _) = admission_row(&orch).await;
        let launch_orch = orch.clone();
        let started = tokio::task::spawn_blocking(move || {
            cairn_core::execution::jobs::start_leased_for_test(&launch_orch, lease, snapshot, None)
        })
        .await
        .unwrap()
        .unwrap();
        assert!(!started);
        assert_eq!(
            admission_row(&orch).await,
            (
                "queued".into(),
                sequence,
                Some(current_pool_key(&orch).await)
            )
        );
        assert_eq!(scripted.servers_started(), 0);
    }
}

struct ManagedCodexHost(Arc<cairn_models::managed::ManagedTool>);

impl SessionHost for ManagedCodexHost {
    fn name(&self) -> &str {
        "managed-codex-test"
    }

    fn resolve_cli(&self, cli: Cli) -> Result<String, SessionError> {
        assert!(matches!(cli, Cli::Codex));
        self.0
            .installed()
            .map(|release| release.path.to_string_lossy().into_owned())
            .ok_or_else(|| SessionError::CliInstallFailed("Codex is not installed.".into()))
    }

    fn spawn(
        &self,
        config: cairn_platform::services::process::SpawnConfig,
    ) -> Result<Box<dyn cairn_platform::services::process::ChildProcess>, String> {
        ScriptedHost.spawn(config)
    }

    fn place_file(&self, dir: &str, name: &str, contents: &[u8]) -> Result<String, String> {
        ScriptedHost.place_file(dir, name, contents)
    }

    fn prepare_codex_home(&self, models: CodexModels<'_>) -> Result<String, SessionError> {
        ScriptedHost.prepare_codex_home(models)
    }
}

fn configure_incompatible_codex(
    orch: &mut Orchestrator,
    dir: &std::path::Path,
) -> Arc<cairn_models::managed::ManagedTool> {
    use cairn_models::managed::{codex::CODEX, testing};

    let tool = Arc::new(testing::installed_release(&CODEX, dir, "exit 1"));
    let marker = dir.join("tools").join(CODEX.name).join("current.json");
    let mut previous: serde_json::Value =
        serde_json::from_slice(&std::fs::read(&marker).unwrap()).unwrap();
    previous["integration"] = serde_json::json!(CODEX.integration - 1);
    std::fs::write(&marker, serde_json::to_vec(&previous).unwrap()).unwrap();
    assert!(tool.has_release_on_disk());
    assert!(tool.installed().is_none());
    let mut runtime = orch.models_runtime().clone();
    runtime.managed.codex = tool.clone();
    runtime.host = Arc::new(ManagedCodexHost(tool.clone()));
    orch.set_models_runtime_for_test(runtime);
    tool
}

#[tokio::test(flavor = "multi_thread")]
async fn a_pooled_restart_resume_waits_for_the_managed_integration_update() {
    use cairn_models::managed::{codex::CODEX, testing};

    let (mut orch, _, scripted) = pooled_fixture().await;
    let dir = tempfile::tempdir().unwrap();
    let tool = configure_incompatible_codex(&mut orch, dir.path());
    orch.run_bearers.mark_callback_socket_live();
    let old_key = current_pool_key(&orch).await;
    leased_launch(&orch, Some(&old_key)).await;
    set_prepared_start(&orch, prepared_resume()).await;
    orch.db.local.execute_script(
        "UPDATE runtime_admission_requests SET state='queued', lease_generation=0 WHERE request_id='req-pool';
         UPDATE prepared_ordinary_launches SET reason='follow_up' WHERE request_id='req-pool';
         UPDATE jobs SET model='gpt-5.4' WHERE id='job-pool';
         UPDATE sessions SET backend_id='thread-s' WHERE id='session-pool';
         UPDATE runs SET job_id='job-pool' WHERE id='run-pool';
         INSERT INTO events(id, run_id, turn_id, sequence, event_type, data, timestamp, created_at)
           VALUES ('event-pool', 'run-pool', 'turn-pool', 1, 'user',
                   json_object('eventType', 'user', 'content', 'hi', 'isError', json('false')), 1, 1);
         INSERT INTO runs(id, project_id, job_id, status, session_id, exit_reason, created_at, updated_at)
           VALUES ('run-cut', 'project-pool', 'job-pool', 'crashed', 'session-pool', 'runner_shutdown', 1, 1);
         INSERT INTO turns(id, session_id, run_id, job_id, sequence, state, start_reason, end_reason, created_at, started_at, ended_at, updated_at)
           VALUES ('turn-cut', 'session-pool', 'run-cut', 'job-pool', 0, 'interrupted', 'initial', 'host_restart', 1, 1, 1, 1);
         UPDATE turns SET predecessor_id='turn-cut', start_reason='follow_up', started_at=NULL WHERE id='turn-pool';
         INSERT INTO queued_messages(id, job_id, content, delivery, created_at, delivered_at, operator_author_provenance)
           VALUES('queued-pool','job-pool','save my changes','queue',1,2,
                  json_object('kind','operator','principal',json_object('kind','machine','device_id','fixture')));
         INSERT INTO events(id, run_id, turn_id, sequence, event_type, data, timestamp, created_at)
           VALUES('queued-pool-event','run-pool','turn-pool',2,'user',
                  json_object('eventType','user','content','save my changes','queuedMessageId','queued-pool',
                              'raw',json_object('continuation_queue_claim',json('true'))),2,2);
         INSERT INTO suppressed_wakes(id, job_id, source_kind, source_ref, fact_kind, content, created_at, updated_at, delivered_at)
           VALUES('notice-pool','job-pool','issue','cairn://p/pool/1','message','child finished its checks',
                  unixepoch()-90000,unixepoch(),unixepoch());
         INSERT INTO events(id, run_id, turn_id, sequence, event_type, data, timestamp, created_at)
           VALUES('notice-pool-event','run-pool','turn-pool',3,'system:message',
                  json_object('eventType','system:message','content','child finished its checks',
                              'raw',json_object('continuation_queue_claim',json('true'),
                                                'side_channel_notice_id','notice-pool')),2,2);",
    ).await.unwrap();
    orch.mark_startup_recovery_ready();
    cairn_core::execution::jobs::promote_private_lane(&orch, "codex-session-process");

    let turn_state = || async {
        orch.db
            .local
            .query_opt("SELECT state FROM turns WHERE id='turn-pool'", (), |row| {
                cairn_db::storage::RowExt::text(row, 0)
            })
            .await
            .unwrap()
            .unwrap()
    };
    let held = tokio::time::timeout(std::time::Duration::from_secs(10), async {
        loop {
            let state = turn_state().await;
            assert_ne!(
                state, "failed",
                "an integration update must not fail the turn"
            );
            assert_ne!(state, "running", "an incompatible release must not start");
            if state == "cancelled" {
                let hold = cairn_core::internal::orchestrator::wakes::active_supply_hold(
                    &orch.db.local,
                    "job-pool",
                )
                .await
                .unwrap()
                .expect("a refused attempt must have an active supply hold");
                break hold;
            }
            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("the resume must be durably held before installation");
    assert_eq!(
        held.kind,
        cairn_core::internal::orchestrator::wakes::HoldKind::Resume
    );
    assert!(held
        .observed_text
        .as_deref()
        .is_some_and(|reason| reason.contains("Codex")));
    assert_eq!(scripted.servers_started(), 0);
    assert!(orch
        .db
        .local
        .query_opt_text(
            "SELECT id FROM queued_messages WHERE id='queued-pool' AND delivered_at IS NULL
             AND EXISTS (SELECT 1 FROM suppressed_wakes WHERE id='notice-pool' AND delivered_at IS NULL)
             AND NOT EXISTS (SELECT 1 FROM events WHERE id IN ('queued-pool-event','notice-pool-event'))",
            (),
        )
        .await
        .unwrap()
        .is_some());

    testing::installed_release(&CODEX, dir.path(), "exit 1");
    assert!(tool.installed().is_some());
    let new_key = current_pool_key(&orch).await;
    assert_ne!(old_key, new_key);
    cairn_core::internal::orchestrator::wakes::release_holds_on_supply_change(
        &orch,
        chrono::Utc::now().timestamp(),
    )
    .await;

    tokio::time::timeout(std::time::Duration::from_secs(10), async {
        loop {
            let claim = orch
                .db
                .local
                .query_opt(
                    "SELECT COALESCE(json_extract(a.claim_json, '$.serverInstanceKey'),
                                     json_extract(a.claim_json, '$.server_instance_key'))
                     FROM runtime_admission_requests a
                     JOIN runs r ON a.launch_key='ordinary:' || r.id
                     JOIN turns t ON t.run_id=r.id
                     WHERE r.session_id='session-pool' AND r.status='live'
                       AND t.state='running' AND a.state='active'",
                    (),
                    |row| cairn_db::storage::RowExt::opt_text(row, 0),
                )
                .await
                .unwrap();
            if claim
                .flatten()
                .and_then(|claim| claim.rsplit_once('#').map(|(key, _)| key.to_owned()))
                .as_deref()
                == Some(new_key.as_str())
                && opens(&scripted, 0).contains(&pair("thread/resume", "thread-s"))
                && scripted
                    .sent_to(0)
                    .iter()
                    .any(|request| request["method"] == "turn/start")
            {
                break;
            }
            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("the held resume must start on a newly admitted Codex slot");
    assert_only_open(&scripted, "thread/resume", "thread-s");
    let input = scripted
        .sent_to(0)
        .into_iter()
        .filter(|request| request["method"] == "turn/start")
        .map(|request| request["params"]["input"].to_string())
        .collect::<Vec<_>>()
        .join("\n");
    assert_eq!(input.matches("save my changes").count(), 1);
    assert_eq!(input.matches("child finished its checks").count(), 1);
    let reached_turn = orch
        .db
        .local
        .query_text(
            "SELECT turn_id FROM events WHERE json_extract(data, '$.queuedMessageId')='queued-pool'",
            (),
        )
        .await
        .unwrap()
        .expect("the replayed input has a carrying turn");
    use cairn_core::internal::orchestrator::attention_push::{
        revert_turn_deliveries, TurnDelivery,
    };
    assert_eq!(
        revert_turn_deliveries(&orch.db.local, &reached_turn, TurnDelivery::Unknown)
            .await
            .unwrap(),
        0,
    );
    assert!(orch
        .db
        .local
        .query_opt_text(
            "SELECT id FROM queued_messages WHERE id='queued-pool' AND delivered_at IS NULL
             UNION ALL
             SELECT id FROM suppressed_wakes WHERE id='notice-pool' AND delivered_at IS NULL",
            (),
        )
        .await
        .unwrap()
        .is_none());
    let deliveries = orch
        .db
        .local
        .query_all(
            "SELECT e.event_type, t.state FROM events e JOIN turns t ON t.id=e.turn_id
             WHERE json_extract(e.data, '$.queuedMessageId')='queued-pool'",
            (),
            |row| {
                use cairn_db::storage::RowExt as _;
                Ok((row.text(0)?, row.text(1)?))
            },
        )
        .await
        .unwrap();
    assert_eq!(deliveries, [("user".to_string(), "running".to_string())]);
}

async fn lose_cold_opening_with(recordable: bool) -> (Orchestrator, Arc<ScriptedAppServer>) {
    let (orch, _, scripted) = pooled_fixture().await;
    let db = &orch.db.local;
    orch.run_bearers.mark_callback_socket_live();
    let key = current_pool_key(&orch).await;
    leased_launch(&orch, Some(&key)).await;
    set_prepared_start(&orch, prepared_resume()).await;
    db.execute_script(
        r#"
        UPDATE runtime_admission_requests SET state='queued', lease_generation=0 WHERE request_id='req-pool';
        UPDATE prepared_ordinary_launches SET reason='follow_up', prompt='queued payload before disconnect'
          WHERE request_id='req-pool';
        UPDATE jobs SET model='gpt-5.4' WHERE id='job-pool';
        UPDATE sessions SET backend_id='thread-s' WHERE id='session-pool';
        UPDATE turns SET start_reason='follow_up', started_at=NULL WHERE id='turn-pool';
        INSERT INTO queued_messages(id, job_id, content, delivery, created_at, delivered_at, operator_author_provenance)
          VALUES('disconnect-input','job-pool','queued payload before disconnect','queue',1,2,
                 '{"kind":"operator","principal":{"kind":"machine","device_id":"fixture"}}');
        INSERT INTO events(id, run_id, turn_id, sequence, event_type, data, timestamp, created_at)
          VALUES('disconnect-event','run-pool','turn-pool',1,'user',
                 '{"queuedMessageId":"disconnect-input","raw":{"continuation_queue_claim":true}}',1,1);
        "#,
    )
    .await
    .unwrap();
    if !recordable {
        turn_writes(
            &orch,
            "CREATE TRIGGER unrecordable_failure BEFORE UPDATE ON turns
             WHEN NEW.state='failed' BEGIN SELECT RAISE(ABORT, 'unrecordable'); END;",
        )
        .await;
    }
    scripted
        .lose_turn_reply
        .store(true, std::sync::atomic::Ordering::Release);
    orch.mark_startup_recovery_ready();
    cairn_core::execution::jobs::promote_private_lane(&orch, "codex-session-process");

    tokio::time::timeout(std::time::Duration::from_secs(10), async {
        while admission_row(&orch).await.0 != "active" {
            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("the session outlives its lost reply");
    (orch, scripted)
}

async fn turn_state(orch: &Orchestrator, turn: &str) -> String {
    orch.db
        .local
        .query_text("SELECT state FROM turns WHERE id=?1", (turn.to_string(),))
        .await
        .unwrap()
        .unwrap()
}

async fn turn_writes(orch: &Orchestrator, sql: &'static str) {
    orch.db
        .local
        .exclusive(move |conn| {
            Box::pin(async move {
                conn.execute(sql, ()).await?;
                Ok(())
            })
        })
        .await
        .unwrap();
}

#[tokio::test(flavor = "multi_thread")]
async fn a_cold_opening_codex_accepted_keeps_its_turn_when_the_reply_is_lost() {
    for recordable in [true, false] {
        let (orch, scripted) = lose_cold_opening_with(recordable).await;
        assert_eq!(
            turn_state(&orch, "turn-pool").await,
            if recordable { "failed" } else { "running" }
        );
        let server = orch
            .process_state
            .pooled_attachment("run-pool")
            .unwrap()
            .server()
            .clone();
        let notify = |method: &str, status: &str| {
            server.router().deliver(serde_json::json!({
                "method": method,
                "params": {"threadId": "thread-s", "turn": {"id": "turn-late", "status": status}}
            }));
        };
        notify("turn/started", "inProgress");
        assert!(
            eventually(|| orch.process_state.get_current_turn_id("run-pool").is_some()),
            "recordable={recordable}"
        );
        let current = orch.process_state.get_current_turn_id("run-pool").unwrap();
        assert_eq!(current == "turn-pool", !recordable);
        assert_eq!(turn_state(&orch, &current).await, "running");

        notify("turn/completed", "completed");
        assert!(
            eventually(|| orch.process_state.get_current_turn_id("run-pool").is_none()),
            "the reader still hears the turn end (recordable={recordable})"
        );
        assert_eq!(turn_state(&orch, &current).await, "complete");
        let sent = scripted.sent_to(0);
        let count = |method: &str| sent.iter().filter(|sent| sent["method"] == method).count();
        assert_eq!(count("turn/start"), 1);
        assert_eq!(count("turn/interrupt"), 0);
        if !recordable {
            turn_writes(&orch, "DROP TRIGGER unrecordable_failure").await;
            tokio::time::sleep(std::time::Duration::from_millis(200)).await;
            assert_eq!(turn_state(&orch, &current).await, "complete");
        }
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_cold_codex_turn_with_a_lost_reply_does_not_replay_queued_input() {
    let (orch, scripted) = lose_cold_opening_with(true).await;
    let db = &orch.db.local;
    assert_eq!(turn_state(&orch, "turn-pool").await, "failed");
    assert!(db
        .query_opt_text(
            "SELECT q.id FROM queued_messages q JOIN runs r ON r.job_id=q.job_id
             WHERE q.id='disconnect-input' AND q.delivered_at IS NOT NULL
               AND r.id='run-pool' AND r.started_at IS NOT NULL",
            (),
        )
        .await
        .unwrap()
        .is_some());

    let launcher = orch.clone();
    tokio::task::spawn_blocking(move || {
        cairn_core::execution::jobs::continue_job_impl(
            cairn_core::execution::jobs::WakeCause::Operator,
            &launcher,
            "job-pool",
            Some(cairn_core::execution::jobs::ResumeMessage::operator(
                "continue after disconnect",
            )),
            None,
            None,
        )
    })
    .await
    .unwrap()
    .unwrap();
    let inputs = || {
        (0..scripted.servers_started())
            .flat_map(|ordinal| scripted.sent_to(ordinal))
            .filter(|request| request["method"] == "turn/start")
            .map(|request| request["params"]["input"].to_string())
            .collect::<Vec<_>>()
    };
    tokio::time::timeout(std::time::Duration::from_secs(10), async {
        while !inputs()
            .iter()
            .any(|input| input.contains("continue after disconnect"))
        {
            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("the successor starts a provider turn");
    assert_eq!(
        inputs()
            .iter()
            .map(|input| input.matches("queued payload before disconnect").count())
            .sum::<usize>(),
        1,
    );
}

struct DriftingPoolHost {
    dir: std::path::PathBuf,
    tool: Arc<cairn_models::managed::ManagedTool>,
    keep_drifting: bool,
    calls: std::sync::atomic::AtomicUsize,
}

impl SessionHost for DriftingPoolHost {
    fn name(&self) -> &str {
        "drifting-pool-test"
    }

    fn resolve_cli(&self, cli: Cli) -> Result<String, SessionError> {
        use cairn_models::managed::{codex::CODEX, testing};
        assert!(matches!(cli, Cli::Codex));
        let call = self
            .calls
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        if call == 0 || self.keep_drifting && call.is_multiple_of(2) {
            testing::installed_release(&CODEX, &self.dir, "exit 1");
        }
        let path = ManagedCodexHost(self.tool.clone()).resolve_cli(cli)?;
        if self.keep_drifting && call % 2 == 1 {
            std::fs::remove_file(self.dir.join("tools").join(CODEX.name).join("current.json"))
                .unwrap();
        }
        Ok(path)
    }

    fn spawn(
        &self,
        config: cairn_platform::services::process::SpawnConfig,
    ) -> Result<Box<dyn cairn_platform::services::process::ChildProcess>, String> {
        ScriptedHost.spawn(config)
    }

    fn place_file(&self, dir: &str, name: &str, contents: &[u8]) -> Result<String, String> {
        ScriptedHost.place_file(dir, name, contents)
    }

    fn prepare_codex_home(&self, models: CodexModels<'_>) -> Result<String, SessionError> {
        ScriptedHost.prepare_codex_home(models)
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn late_pool_drift_replaces_the_slot_and_holds_under_churn() {
    use cairn_models::managed::{codex::CODEX, testing};
    use std::sync::atomic::Ordering;

    for keep_drifting in [false, true] {
        let (mut orch, _, scripted) = pooled_fixture().await;
        let dir = tempfile::tempdir().unwrap();
        let tool = Arc::new(testing::installed_release(&CODEX, dir.path(), "exit 1"));
        std::fs::remove_file(
            dir.path()
                .join("tools")
                .join(CODEX.name)
                .join("current.json"),
        )
        .unwrap();
        let mut runtime = orch.models_runtime().clone();
        runtime.managed.codex = tool.clone();
        orch.set_models_runtime_for_test(runtime);
        orch.run_bearers.mark_callback_socket_live();
        let old_key = current_pool_key(&orch).await;
        let old_server = {
            let orch = orch.clone();
            tokio::task::spawn_blocking(move || {
                let auth = CodexAuth::OAuthToken(live_subscription());
                let (server, ticket, _) = acquire_shard(&orch, &auth, None).unwrap();
                drop(ticket);
                server.id().to_string()
            })
            .await
            .unwrap()
        };
        let host = Arc::new(DriftingPoolHost {
            dir: dir.path().to_path_buf(),
            tool,
            keep_drifting,
            calls: Default::default(),
        });
        let mut runtime = orch.models_runtime().clone();
        runtime.host = host.clone();
        orch.set_models_runtime_for_test(runtime);

        leased_launch(&orch, Some(&old_key)).await;
        set_prepared_start(&orch, prepared_resume()).await;
        orch.db.local.execute_script(
            "UPDATE runtime_admission_requests SET state='queued', lease_generation=0 WHERE request_id='req-pool';
             UPDATE prepared_ordinary_launches SET reason='follow_up' WHERE request_id='req-pool';
             UPDATE runs SET job_id='job-pool' WHERE id='run-pool';
             UPDATE turns SET start_reason='follow_up', started_at=NULL WHERE id='turn-pool';
             INSERT INTO events(id, run_id, turn_id, sequence, event_type, data, timestamp, created_at)
             VALUES ('event-pool', 'run-pool', 'turn-pool', 1, 'user',
                 json_object('eventType','user','content','hi','isError',json('false')), 1, 1);",
        ).await.unwrap();
        let (_, sequence, _) = admission_row(&orch).await;
        orch.mark_startup_recovery_ready();
        cairn_core::execution::jobs::promote_private_lane(&orch, "codex-session-process");

        tokio::time::timeout(std::time::Duration::from_secs(10), async {
            loop {
                let (state, seq, claim) = admission_row(&orch).await;
                assert_eq!(seq, sequence);
                let turn = orch
                    .db
                    .local
                    .query_opt("SELECT state FROM turns WHERE id='turn-pool'", (), |row| {
                        cairn_db::storage::RowExt::text(row, 0)
                    })
                    .await
                    .unwrap()
                    .unwrap();
                assert_ne!(turn, "failed", "drift must not fail the turn");
                if keep_drifting && turn == "cancelled" {
                    let hold = cairn_core::internal::orchestrator::wakes::active_supply_hold(
                        &orch.db.local,
                        "job-pool",
                    )
                    .await
                    .unwrap()
                    .expect("churn must leave a visible hold");
                    assert_eq!(
                        hold.observed_text.as_deref(),
                        Some("Codex pool placement kept changing before launch")
                    );
                    assert!(hold.next_due_at().is_none());
                    assert!(!hold.releasable());
                    assert_eq!(
                        cairn_core::internal::orchestrator::wakes::release_holds_on_supply_change(
                            &orch,
                            chrono::Utc::now().timestamp() + 3600,
                        )
                        .await,
                        0,
                    );
                    assert_eq!(host.calls.load(Ordering::Relaxed), 4);
                    assert_eq!(scripted.servers_started(), 1);
                    break;
                }
                if !keep_drifting && state == "active" {
                    let new_key = current_pool_key(&orch).await;
                    assert_ne!(old_key, new_key);
                    assert!(claim.unwrap().starts_with(&format!("{new_key}#")));
                    assert_eq!(turn, "running");
                    assert_eq!(scripted.servers_started(), 2);
                    assert_eq!(opens(&scripted, 1), [pair("thread/resume", "thread-s")]);
                    break;
                }
                tokio::time::sleep(std::time::Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("drift must settle as active or held");
        assert!(opens(&scripted, 0).is_empty());
        for shard in orch.codex_pool.snapshot().servers {
            if shard.server_id == old_server {
                assert_eq!(shard.tickets, 0);
                assert_eq!(shard.live_threads, 0);
            }
        }
    }
}
