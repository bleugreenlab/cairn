use super::*;
use cairn_core::credentials::{ProviderAuth, RoutedProvider};

fn placement_key(orch: &Orchestrator, account: &str) -> String {
    let identity = orch
        .resolve_available_routed_account(
            RoutedProvider::Codex,
            Some("project-pool"),
            account,
            Some("gpt-5.4"),
        )
        .expect("the pinned account is available");
    CodexBackend
        .ordinary_placement(orch, Some(&identity), PromptAllowed)
        .unwrap()
        .and_then(|placement| placement.server_instance_key)
        .expect("the pinned account pools")
}

async fn enqueue_pinned(orch: &Orchestrator, account: &str, key: &str, follow_up: bool) {
    leased_launch(orch, Some(key)).await;
    orch.db
        .local
        .execute(
            "UPDATE prepared_ordinary_launches SET provider_account_id = ?1, reason = ?2
         WHERE request_id = 'req-pool'",
            (account, if follow_up { "follow_up" } else { "initial" }),
        )
        .await
        .unwrap();
    orch.db
        .local
        .execute_script(
            "UPDATE runtime_admission_requests SET state = 'queued', lease_generation = 0
         WHERE request_id = 'req-pool';",
        )
        .await
        .unwrap();
}

fn promote(orch: &Orchestrator) {
    orch.mark_startup_recovery_ready();
    cairn_core::execution::jobs::promote_private_lane(orch, "codex-session-process");
}

async fn wait_for_admission(orch: &Orchestrator, wanted: &str) -> (String, i64, Option<String>) {
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(15);
    loop {
        let row = admission_row(orch).await;
        if row.0 == wanted {
            return row;
        }
        assert!(
            std::time::Instant::now() < deadline,
            "wanted {wanted}, got {row:?}"
        );
        tokio::time::sleep(std::time::Duration::from_millis(20)).await;
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_launch_queued_under_a_stale_key_starts_on_its_accounts_current_key() {
    use sha2::{Digest, Sha256};

    let (orch, _requests, scripted) = pooled_fixture().await;
    orch.run_bearers.mark_callback_socket_live();
    let account = pinned_account(&orch).await.unwrap();
    let other = orch
        .add_account(
            cairn_core::credentials::ApiProvider::OpenAI,
            "Other subscription".into(),
            ProviderAuth::OAuthToken {
                value: live_subscription().replace("chatgpt-pool", "chatgpt-other"),
            },
            None,
        )
        .unwrap();
    let stale_key = placement_key(&orch, &other.id);
    let new_key = placement_key(&orch, &account);
    assert_ne!(stale_key, new_key);
    enqueue_pinned(&orch, &account, &stale_key, false).await;

    promote(&orch);
    let (_, seq, claim) = wait_for_admission(&orch, "active").await;
    assert_eq!(seq, 1);
    let servers = orch.codex_pool.snapshot().servers;
    assert_eq!(scripted.servers_started(), 1);
    assert_eq!(servers.len(), 1);
    assert_eq!(
        servers[0].key_digest,
        hex::encode(&Sha256::digest(new_key.as_bytes())[..6])
    );
    assert_eq!(
        claim.unwrap(),
        format!("{new_key}#{}", servers[0].server_id)
    );
    assert_eq!(launch_route(&orch).await, (Some("pooled".into()), None));
}

#[tokio::test(flavor = "multi_thread")]
async fn a_launch_whose_account_left_the_queue_starts_nowhere() {
    let (orch, _requests, scripted) = pooled_fixture().await;
    orch.run_bearers.mark_callback_socket_live();
    let account = pinned_account(&orch).await.unwrap();
    let key = placement_key(&orch, &account);
    enqueue_pinned(&orch, &account, &key, true).await;
    orch.remove_account(&account).unwrap();

    promote(&orch);
    let (_, _, claim) = wait_for_admission(&orch, "failed").await;
    let claim = claim.expect("the drain pinned a slot before checking supply");
    let (admitted_key, failed_shard) =
        cairn_core::internal::backends::codex::pool::split_concrete_key(&claim);
    assert_eq!(admitted_key, key);
    let failed_shard = failed_shard.expect("the claim names its reserved shard");
    assert_eq!(scripted.servers_started(), 0);
    assert!(orch.codex_pool.snapshot().servers.is_empty());
    let probe = orch.codex_pool.reserve_slot(&key);
    assert_ne!(
        probe.server_id(),
        failed_shard,
        "the failed start returned its ticket"
    );
    let held =
        cairn_attention::wakes::provider_limits::active_supply_hold(&orch.db.local, "job-pool")
            .await
            .unwrap()
            .expect("a provider with no account left holds the launch");
    assert_eq!(
        held.kind,
        cairn_attention::wakes::provider_limits::HoldKind::Resume
    );
    assert_ne!(held.boundary_source, "queue");
    let observed = held.observed_text.unwrap_or_default();
    assert!(
        observed.contains(&account) && observed.contains("No Codex account remains"),
        "{observed}"
    );
}

#[cfg(any(target_os = "linux", target_os = "macos"))]
struct DedicatedChild(std::process::Child);

#[cfg(any(target_os = "linux", target_os = "macos"))]
impl cairn_core_base::services::ChildProcess for DedicatedChild {
    fn id(&self) -> u32 {
        self.0.id()
    }
    fn take_stdout(&mut self) -> Option<Box<dyn std::io::BufRead + Send>> {
        None
    }
    fn take_stderr(&mut self) -> Option<Box<dyn std::io::BufRead + Send>> {
        None
    }
    fn take_stdin(&mut self) -> Option<Box<dyn std::io::Write + Send>> {
        None
    }
    fn try_wait(&mut self) -> std::io::Result<Option<std::process::ExitStatus>> {
        self.0.try_wait()
    }
    fn kill(&mut self) -> std::io::Result<()> {
        self.0.kill()
    }
}

#[cfg(any(target_os = "linux", target_os = "macos"))]
impl Drop for DedicatedChild {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

#[cfg(any(target_os = "linux", target_os = "macos"))]
fn register_dedicated(
    orch: &Orchestrator,
) -> (cairn_common::process_identity::ProcessAnchor, impl Drop) {
    use cairn_common::process_identity::{process_start_token, ProcessAnchor};
    use cairn_core::internal::agent_process::process::RunHandle;

    let child = DedicatedChild(
        std::process::Command::new("sleep")
            .arg("600")
            .spawn()
            .unwrap(),
    );
    let pid = child.0.id();
    let anchor = ProcessAnchor {
        pid,
        start_token: process_start_token(pid).unwrap(),
    };
    let mut handle =
        RunHandle::test_handle(None, Some("job-dedicated")).with_leader(anchor.clone());
    handle.backend = Some("codex".into());
    *handle.child.lock().unwrap() = Some(Box::new(child));

    struct ChildGuard(
        Arc<std::sync::Mutex<Option<Box<dyn cairn_core_base::services::ChildProcess>>>>,
    );
    impl Drop for ChildGuard {
        fn drop(&mut self) {
            self.0
                .lock()
                .unwrap_or_else(|error| error.into_inner())
                .take();
        }
    }
    let guard = ChildGuard(handle.child.clone());
    orch.process_state
        .processes
        .lock()
        .unwrap()
        .register("run-dedicated".into(), handle);
    (anchor, guard)
}

#[cfg(any(target_os = "linux", target_os = "macos"))]
async fn enqueue_rollout_peers(orch: &Orchestrator, account: &str, key: &str) {
    let base = cairn_core_base::storage::get_prepared_ordinary_launch(&orch.db.local, "req-pool")
        .await
        .unwrap()
        .unwrap();
    for n in 2..=3 {
        orch.db.local.execute_script(format!(
            "INSERT INTO jobs(id, project_id, issue_id, node_name, uri_segment, status, current_session_id, created_at, updated_at)
                 VALUES('job-{n}', 'project-pool', 'issue-pool', 'peer{n}', 'peer{n}', 'running', 'session-{n}', 1, 1);
             INSERT INTO sessions(id, job_id, backend, status, sequence, created_at, updated_at)
                 VALUES('session-{n}', 'job-{n}', 'codex', 'open', 1, 1, 1);
             INSERT INTO runs(id, project_id, job_id, status, session_id, created_at, updated_at)
                 VALUES('run-{n}', 'project-pool', 'job-{n}', 'starting', 'session-{n}', 1, 1);
             INSERT INTO turns(id, session_id, run_id, job_id, sequence, state, start_reason, created_at, updated_at)
                 VALUES('turn-{n}', 'session-{n}', 'run-{n}', 'job-{n}', 1, 'pending', 'resume', 1, 1);
             INSERT INTO events(id, run_id, turn_id, sequence, event_type, data, timestamp, created_at)
                 VALUES('event-{n}', 'run-{n}', 'turn-{n}', 1, 'user', '{{\"eventType\":\"user\",\"content\":\"go\",\"isError\":false}}', 1, 1);
             INSERT INTO runtime_admission_requests(request_id, workspace_key, resource_lane, launch_key, claim_json, priority, enqueue_seq, state, lease_generation, created_at, updated_at)
                 VALUES('req-{n}', 'private-runtime', 'codex-session-process', 'ordinary:run-{n}', '{{\"residentProcessUnits\":1,\"serverInstanceKey\":\"{key}\",\"logicalStreamUnits\":1}}', 0, {n}, 'queued', 0, 1, 1);"
        )).await.unwrap();
        orch.db
            .local
            .execute(
                "UPDATE sessions SET account_id = ?1 WHERE id = ?2",
                (account, format!("session-{n}")),
            )
            .await
            .unwrap();
        let mut launch = base.clone();
        launch.request_id = format!("req-{n}");
        launch.job_id = format!("job-{n}");
        launch.run_id = format!("run-{n}");
        launch.session_id = format!("session-{n}");
        launch.turn_id = format!("turn-{n}");
        launch.reason = cairn_core::models::TurnStartReason::FollowUp;
        launch.session_start = cairn_core_base::storage::PreparedSessionStart::New {
            session_id: launch.session_id.clone(),
        };
        cairn_core_base::storage::persist_prepared_ordinary_launch(&orch.db.local, launch)
            .await
            .unwrap();
    }
}

#[cfg(any(target_os = "linux", target_os = "macos"))]
#[tokio::test(flavor = "multi_thread")]
async fn a_dedicated_process_from_before_the_pool_is_untouched() {
    let (orch, _requests, scripted) = pooled_fixture().await;
    let (anchor, _child) = register_dedicated(&orch);
    scripted
        .unique_threads
        .store(true, std::sync::atomic::Ordering::SeqCst);
    orch.run_bearers.mark_callback_socket_live();
    let account = pinned_account(&orch).await.unwrap();
    let key = placement_key(&orch, &account);
    enqueue_pinned(&orch, &account, &key, false).await;
    enqueue_rollout_peers(&orch, &account, &key).await;
    promote(&orch);
    wait_for_admission(&orch, "active").await;

    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(15);
    loop {
        let servers = orch.codex_pool.snapshot().servers;
        if servers.len() == 1 && servers[0].sessions == 3 {
            break;
        }
        assert!(
            std::time::Instant::now() < deadline,
            "pooled peers never attached: {servers:?}"
        );
        tokio::time::sleep(std::time::Duration::from_millis(20)).await;
    }

    let sweeping = orch.clone();
    tokio::task::spawn_blocking(move || {
        sweeping.codex_pool.retire_versions_except("999.0.0");
        sweeping.codex_pool.sweep();
    })
    .await
    .unwrap();
    assert!(orch
        .codex_pool
        .snapshot()
        .servers
        .iter()
        .all(|server| server.retiring));
    let dedicated = orch
        .process_state
        .registered_processes()
        .into_iter()
        .find(|process| process.run_id == "run-dedicated")
        .expect("dedicated handle remains");
    assert_eq!(dedicated.leader.as_ref(), Some(&anchor));
    assert!(orch
        .process_state
        .pooled_attachment("run-dedicated")
        .is_none());
    nix::sys::signal::kill(nix::unistd::Pid::from_raw(anchor.pid as i32), None).unwrap();
}

#[cfg(any(target_os = "linux", target_os = "macos"))]
#[tokio::test(flavor = "multi_thread")]
async fn the_census_counts_a_pooled_session_as_pooled_and_a_dedicated_one_never() {
    use cairn_core::internal::orchestrator::pipe_floor::{attribute_now, census::SessionState};

    let (orch, _requests, _scripted) = pooled_fixture().await;
    let (_anchor, _child) = register_dedicated(&orch);
    orch.run_bearers.mark_callback_socket_live();
    let account = pinned_account(&orch).await.unwrap();
    let key = placement_key(&orch, &account);
    enqueue_pinned(&orch, &account, &key, false).await;
    promote(&orch);
    wait_for_admission(&orch, "active").await;

    let census = tokio::task::spawn_blocking(move || {
        attribute_now(&orch, &orch.process_state.registered_processes())
    })
    .await
    .unwrap();
    let row = |run| {
        census
            .sessions
            .iter()
            .find(|session| session.run_id == run)
            .unwrap()
    };
    assert_eq!(row("run-pool").state, SessionState::Pooled);
    assert_eq!(row("run-pool").processes, 0);
    assert!(matches!(
        row("run-dedicated").state,
        SessionState::Active | SessionState::Idle
    ));
}
