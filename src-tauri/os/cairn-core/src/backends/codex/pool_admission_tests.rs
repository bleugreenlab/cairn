use super::*;
use crate::backends::{backend_for_name, launch};

async fn config_as(orch: &Orchestrator, start: SessionStart) -> SessionConfig {
    let mut config = crate::orchestrator::launch_coverage_tests::config(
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
    let orch = orch.clone();
    tokio::task::spawn_blocking(move || {
        launch::start_session(
            &orch,
            "codex",
            backend_for_name(Some("codex")).as_ref(),
            config,
        )
    })
    .await
    .unwrap()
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
        crate::orchestrator::lifecycle::kill_session_with_reason(
            &stopped,
            "run-pool",
            "user_stop",
            crate::orchestrator::lifecycle::TerminalPolicy::Finalize,
        )
    })
    .await
    .unwrap()
    .unwrap();
    assert!(server.settle_releases(std::time::Duration::from_secs(10)));
}

#[tokio::test(flavor = "multi_thread")]
async fn a_pooled_native_replacement_resumes_once_then_starts_seeded() {
    use crate::execution::jobs::replacement::ReplacementContinuation;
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
            crate::credentials::RoutedProvider::Codex,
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
    crate::execution::jobs::promote_private_lane(orch, "codex-session-process");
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
    orch.process_state.set_current_turn_id("run-pool", None);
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
}

#[tokio::test(flavor = "multi_thread")]
async fn each_start_kind_is_readmitted_when_its_placement_changed() {
    for start in [prepared_resume(), prepared_fork()] {
        let (orch, _, scripted) = pooled_fixture().await;
        orch.run_bearers.mark_callback_socket_live();
        let (lease, mut snapshot) = leased_launch(&orch, Some("codex:stale@codex-0.0.1")).await;
        set_prepared_start(&orch, start.clone()).await;
        snapshot.session_start = start;
        snapshot.provider_account_id = pinned_account(&orch).await;
        let (_, sequence, _) = admission_row(&orch).await;
        let launch_orch = orch.clone();
        let started = tokio::task::spawn_blocking(move || {
            crate::execution::jobs::start_leased_for_test(&launch_orch, lease, snapshot, None)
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
