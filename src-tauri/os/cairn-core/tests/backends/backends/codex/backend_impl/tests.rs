use cairn_core::credentials::CredentialAccess::PromptAllowed;
use cairn_core::credentials::{CodexAuth, RoutedProvider, SecretRef};
use cairn_core::internal::backends::codex::backend_impl::*;
use cairn_core::internal::backends::codex::CodexBackend;
use cairn_core::internal::backends::AgentBackend;
use cairn_core::internal::backends::SessionConfig;
use cairn_core::internal::orchestrator::Orchestrator;
use cairn_models::codex::app_server::AppServerClient;
use cairn_models::interface::session::Cli;
use cairn_models::interface::session::CodexModels;
use cairn_models::interface::session::CodexToolScope;
use cairn_models::interface::session::ServerLaunch;
use cairn_models::interface::session::SessionControl;
use cairn_models::interface::session::SessionError;
use cairn_models::interface::session::SessionHost;
use cairn_models::interface::session::SessionSpec;
use cairn_models::interface::session::SessionStart;
use cairn_models::session::codex::CodexControl;
use cairn_models::subscription::testing::RenewingCodex;
use cairn_platform::services::process::RecordingProcessSpawner;
use std::collections::BTreeMap;
use std::sync::Arc;
use std::sync::Mutex;

use cairn_core::internal::orchestrator::OrchestratorBuilder;
use cairn_core_base::db::DbState;
use cairn_core_base::services::testing::TestServicesBuilder;
use cairn_core_base::storage::SearchIndex;

async fn launching_orchestrator(
    name: &str,
    subscriptions: RenewingCodex,
) -> (Orchestrator, RecordingProcessSpawner) {
    cairn_core::security::secret_store::open_for_test();
    let db = Arc::new(cairn_core_base::storage::migrated_test_db(name).await);
    let root = tempfile::tempdir().unwrap().keep();
    let state = Arc::new(DbState::new(
        db,
        Arc::new(SearchIndex::open_or_create(root.join("search.db")).unwrap()),
    ));
    let spawner = RecordingProcessSpawner::new();
    let orch = OrchestratorBuilder::new(
        state,
        Arc::new(
            TestServicesBuilder::new()
                .with_process(spawner.clone())
                .build(),
        ),
        root,
        cairn_core::surface_testing::surface_ports(),
    )
    .subscriptions(Arc::new(subscriptions))
    .build();
    orch.turn_end_tails.set_inline(true);
    (orch, spawner)
}

fn expired_subscription(orch: &Orchestrator) -> CodexAuth<SecretRef> {
    use base64::engine::general_purpose::URL_SAFE_NO_PAD;
    use base64::Engine;
    let exp = chrono::Utc::now().timestamp() - 60;
    let access_token = format!(
        "e30.{}.at-1",
        URL_SAFE_NO_PAD.encode(serde_json::json!({ "exp": exp }).to_string())
    );
    let login = serde_json::json!({"tokens": {
        "id_token": "id-1",
        "access_token": access_token,
        "refresh_token": "rt-1",
        "account_id": "chatgpt-1",
    }});
    let account = orch
        .add_account(
            cairn_core::credentials::ApiProvider::OpenAI,
            "Expired subscription".into(),
            cairn_core::credentials::ProviderAuth::OAuthToken {
                value: login.to_string(),
            },
            None,
        )
        .unwrap();
    CodexAuth::ManagedLogin {
        account_id: account.id,
    }
}

fn live_subscription() -> String {
    use base64::engine::general_purpose::URL_SAFE_NO_PAD;
    use base64::Engine;
    let exp = chrono::Utc::now().timestamp() + 3600;
    let access_token = format!(
        "e30.{}.at-live",
        URL_SAFE_NO_PAD.encode(serde_json::json!({ "exp": exp }).to_string())
    );
    serde_json::json!({"tokens": {
        "id_token": "id-live",
        "access_token": access_token,
        "refresh_token": "rt-live",
        "account_id": "chatgpt-pool",
    }})
    .to_string()
}

#[tokio::test(flavor = "multi_thread")]
async fn a_launch_on_an_expired_access_token_signs_in_on_the_renewed_one() {
    let authority = RenewingCodex::default();
    let (orch, _) = launching_orchestrator("codex-launch-renews", authority.clone()).await;
    let auth = expired_subscription(&orch);

    let (state, account) =
        codex_oauth_state(&orch, &auth, PromptAllowed).expect("the launch goes ahead");
    let login = codex_login(&orch, &auth, state.as_ref(), PromptAllowed)
        .unwrap()
        .expect("a subscription is signed in");

    assert_eq!(authority.asked().len(), 1, "renewed once, before login");
    assert_eq!(
        Some(&authority.asked()[0].cairn_account_id),
        account.as_ref()
    );
    let login = login.expose();
    assert_eq!(login["accessToken"], "at-2");
    assert!(
        !login.to_string().contains("rt-1"),
        "a login never carries the refresh token: {login}"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn an_unrecoverable_renewal_refuses_the_launch_before_codex_starts() {
    let (orch, spawner) =
        launching_orchestrator("codex-launch-refused", RenewingCodex::refusing()).await;
    let auth = expired_subscription(&orch);

    let Err(_) = acquire_shard(&orch, &auth, None, PromptAllowed) else {
        panic!("a launch on dead tokens must be refused");
    };

    assert_eq!(spawner.spawn_count(), 0, "Codex was never spawned");
    assert!(
        codex_oauth_state(&orch, &auth, PromptAllowed).is_err(),
        "the dedicated host refuses through the same seam"
    );
    assert_eq!(spawner.spawn_count(), 0);
}

#[test]
fn codex_removes_native_tools_exactly_for_a_gate_held_session() {
    assert!(CodexBackend.native_tools_removed().is_ok());
    for ephemeral in [false, true] {
        let mut config = cairn_core::internal::orchestrator::models::testing::config(
            "run-1",
            "session-1",
            "gpt-test",
            ephemeral,
        );
        assert_eq!(tool_scope(&config), CodexToolScope::Ordinary);
        config.held_at_gate = true;
        assert_eq!(tool_scope(&config), CodexToolScope::CairnOnly);
    }
}

#[test]
fn codex_send_set_model_is_unsupported() {
    let mut control = CodexControl::new(
        Arc::new(AppServerClient::for_test_scripted(
            Vec::new(),
            Arc::new(Mutex::new(Vec::new())),
        )),
        "thread-1".to_string(),
        "/tmp/project".to_string(),
        None,
        None,
        None,
        Arc::new(Mutex::new(None)),
    );
    control.set_model("gpt-5.4").unwrap_err();
}

type Requests = Arc<Mutex<Vec<serde_json::Value>>>;

type Sent = Arc<Mutex<Vec<(usize, serde_json::Value)>>>;

struct ScriptedAppServer {
    requests: Requests,
    sent: Sent,
    servers: std::sync::atomic::AtomicUsize,
    turns: Arc<std::sync::atomic::AtomicUsize>,
    streams: Mutex<Vec<Box<dyn std::any::Any + Send>>>,
    unique_threads: Arc<std::sync::atomic::AtomicBool>,
    threads: Arc<std::sync::atomic::AtomicUsize>,
    missing_threads: Arc<Mutex<std::collections::HashSet<String>>>,
    writer_held: Arc<std::sync::atomic::AtomicBool>,
    writer_refused: Arc<Mutex<Option<tokio::sync::oneshot::Sender<()>>>>,
    first_client: Mutex<Option<Arc<AppServerClient>>>,
    lose_turn_reply: Arc<std::sync::atomic::AtomicBool>,
    unreported_turn: Arc<Mutex<Option<&'static str>>>,
    first_client_has_child: std::sync::atomic::AtomicBool,
    goal_turn: Arc<Mutex<Option<GoalTurnAtOpen>>>,
    on_thread_read: Arc<Mutex<Option<OnThreadRead>>>,
}

type OnThreadRead = Box<dyn FnMut() -> Vec<serde_json::Value> + Send>;

#[derive(Clone)]
struct GoalTurnAtOpen {
    id: &'static str,
    then: Vec<serde_json::Value>,
    steered: bool,
}

fn emit_goal_turn(
    stream: &Mutex<Option<crossbeam_channel::Sender<serde_json::Value>>>,
    thread: &serde_json::Value,
    goal_turn: &GoalTurnAtOpen,
) {
    let stream = stream.lock().unwrap();
    let stream = stream.as_ref().unwrap();
    let started = serde_json::json!({"method": "turn/started", "params": {
        "threadId": thread, "turn": {"id": goal_turn.id}
    }});
    for message in std::iter::once(started).chain(goal_turn.then.iter().cloned()) {
        stream.send(message).unwrap();
    }
    assert!(eventually(|| stream.is_empty()));
}

impl ScriptedAppServer {
    fn new(requests: Requests) -> Self {
        Self {
            requests,
            sent: Arc::default(),
            servers: Default::default(),
            turns: Arc::default(),
            streams: Mutex::default(),
            unique_threads: Arc::default(),
            threads: Arc::default(),
            missing_threads: Arc::default(),
            writer_held: Arc::default(),
            writer_refused: Arc::default(),
            first_client: Mutex::default(),
            lose_turn_reply: Arc::default(),
            unreported_turn: Arc::default(),
            first_client_has_child: Default::default(),
            goal_turn: Arc::default(),
            on_thread_read: Arc::default(),
        }
    }

    fn servers_started(&self) -> usize {
        self.servers.load(std::sync::atomic::Ordering::SeqCst)
    }

    fn sent_to(&self, ordinal: usize) -> Vec<serde_json::Value> {
        self.sent
            .lock()
            .unwrap()
            .iter()
            .filter(|(server, _)| *server == ordinal)
            .map(|(_, request)| request.clone())
            .collect()
    }
}

fn thread_lifecycle(sent: &[serde_json::Value]) -> Vec<(String, String)> {
    const LIFECYCLE: [&str; 6] = [
        "initialize",
        "thread/start",
        "thread/resume",
        "thread/fork",
        "turn/start",
        "thread/unsubscribe",
    ];
    sent.iter()
        .filter_map(|request| {
            let method = request["method"].as_str()?;
            LIFECYCLE.contains(&method).then(|| {
                (
                    method.to_string(),
                    request["params"]["threadId"]
                        .as_str()
                        .unwrap_or_default()
                        .to_string(),
                )
            })
        })
        .collect()
}

fn pair(method: &str, thread: &str) -> (String, String) {
    (method.to_string(), thread.to_string())
}

fn app_server_reply(
    request: &serde_json::Value,
    turns: &std::sync::atomic::AtomicUsize,
) -> serde_json::Value {
    use serde_json::json;
    let thread = |id: &str| json!({"result": {"thread": {"id": id, "historyMode": "paginated"}}});
    match request["method"].as_str().unwrap_or_default() {
        "thread/resume" => thread(request["params"]["threadId"].as_str().unwrap_or("thread-s")),
        "thread/start" => thread("thread-fresh"),
        "thread/fork" => thread("thread-forked"),
        "thread/revert" => json!({"result": {
            "thread": {"id": "thread-s", "forkedFromId": null, "historyMode": "paginated"},
            "turnsBackwardsCursor": null, "itemsBackwardsCursor": null
        }}),
        "mcpServerStatus/list" => json!({"result": {"data": [
            {"name": "cairn", "tools": {"read": {}, "run": {}, "search": {}, "write": {}}}
        ]}}),
        "turn/start" => {
            let n = turns.fetch_add(1, std::sync::atomic::Ordering::SeqCst) + 1;
            json!({"result": {"turn": {"id": format!("turn-{n}")}}})
        }
        "turn/interrupt" => {
            json!({"error": {"code": -32600, "message": "no active turn to interrupt"}})
        }
        "thread/unsubscribe" => json!({"result": {"status": "unsubscribed"}}),
        "thread/read" if request["params"]["includeTurns"] == false => {
            let thread = request["params"]["threadId"].as_str().unwrap();
            let rollout = cairn_models::session::codex::retention::record_thread_for_test(
                &tempfile::tempdir().unwrap().keep(),
                thread,
                &cairn_common::agent_start::folder().to_string_lossy(),
            );
            json!({"result": {"thread": {"id": thread, "path": rollout}}})
        }
        "thread/read" => json!({"result": {"thread": {
            "id": request["params"]["threadId"], "turns": []
        }}}),
        "thread/goal/set" => json!({"result": {"goal": {
            "threadId": request["params"]["threadId"],
            "objective": request["params"]["objective"],
            "status": request["params"]["status"].as_str().unwrap_or("active"),
            "tokenBudget": null,
            "tokensUsed": 0,
            "timeUsedSeconds": 0,
            "createdAt": 1,
            "updatedAt": 1
        }}}),
        _ => json!({"result": {}}),
    }
}

impl cairn_models::interface::session::SessionProvider for ScriptedAppServer {
    fn open(
        &self,
        host: &dyn SessionHost,
        spec: SessionSpec,
    ) -> Result<cairn_models::interface::session::LaunchedSession, SessionError> {
        cairn_models::interface::session::SessionProvider::open(
            &cairn_models::session::codex::CodexAppServer,
            host,
            spec,
        )
    }
}

impl cairn_models::interface::session::CodexSessionProvider for ScriptedAppServer {
    fn start_server(
        &self,
        _host: &dyn SessionHost,
        launch: ServerLaunch<'_>,
    ) -> Result<Arc<AppServerClient>, SessionError> {
        assert_start_folder(launch.cwd);
        let turns = self.turns.clone();
        let ordinal = self
            .servers
            .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        let sent = self.sent.clone();
        let (unique, threads) = (self.unique_threads.clone(), self.threads.clone());
        let missing_threads = self.missing_threads.clone();
        let writer_held = self.writer_held.clone();
        let writer_refused = self.writer_refused.clone();
        let lose_turn_reply = self.lose_turn_reply.clone();
        let goal_turn = self.goal_turn.clone();
        let on_thread_read = self.on_thread_read.clone();
        let goal_stream = Arc::new(Mutex::new(None));
        let emitting = Arc::downgrade(&goal_stream);
        let unreported_turn = self.unreported_turn.clone();
        let (client, stream) = AppServerClient::for_test_with_notifications(
            move |request| {
                sent.lock().unwrap().push((ordinal, request.clone()));
                match request["method"].as_str().unwrap_or_default() {
                    "thread/start" | "thread/resume" | "thread/fork" | "turn/start" => {
                        assert_start_folder(request["params"]["cwd"].as_str().unwrap());
                    }
                    _ => {}
                }
                if let Some(goal_turn) = goal_turn.lock().unwrap().clone() {
                    let thread = &request["params"]["threadId"];
                    match request["method"].as_str().unwrap_or_default() {
                        "thread/goal/set" | "thread/resume" => {
                            emit_goal_turn(&emitting.upgrade().unwrap(), thread, &goal_turn);
                        }
                        "turn/start" if goal_turn.steered => {
                            return Ok(
                                serde_json::json!({"result": {"turn": {"id": goal_turn.id}}}),
                            );
                        }
                        _ => {}
                    }
                }
                if request["method"] == "thread/read" {
                    if let Some(read) = on_thread_read.lock().unwrap().as_mut() {
                        return Ok(serde_json::json!({"result": {"thread": {"turns": read()}}}));
                    }
                }
                if request["method"] == "turn/start"
                    && lose_turn_reply.swap(false, std::sync::atomic::Ordering::AcqRel)
                {
                    return Err("the transport closed after turn/start was written".into());
                }
                if let Some(turn) = *unreported_turn.lock().unwrap() {
                    match request["method"].as_str() {
                        Some("thread/goal/get") => {
                            return Ok(serde_json::json!({"result": {"goal": null}}));
                        }
                        Some("thread/read") => {
                            return Ok(serde_json::json!({"result": {"thread": {
                                "id": request["params"]["threadId"],
                                "turns": [{"id": turn, "status": "inProgress"}],
                            }}}));
                        }
                        Some("turn/interrupt") if request["params"]["turnId"] == turn => {
                            return Ok(serde_json::json!({"result": {}}));
                        }
                        _ => {}
                    }
                }
                if request["method"] == "thread/resume" {
                    if let Some(id) = request["params"]["threadId"].as_str() {
                        if writer_held.load(std::sync::atomic::Ordering::Acquire) {
                            if let Some(refused) = writer_refused.lock().unwrap().take() {
                                let _ = refused.send(());
                            }
                            return Ok(serde_json::json!({"error": {
                                "code": -32600,
                                "message": format!("thread {id} already has an active writer"),
                            }}));
                        }
                        if missing_threads.lock().unwrap().contains(id) {
                            return Err(format!("no rollout found for thread id {id}"));
                        }
                    }
                }
                if request["method"] == "thread/start"
                    && unique.load(std::sync::atomic::Ordering::SeqCst)
                {
                    let n = threads.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                    return Ok(serde_json::json!({"result": {"thread": {
                        "id": format!("thread-{n}"), "historyMode": "paginated"
                    }}}));
                }
                Ok(app_server_reply(request, &turns))
            },
            self.requests.clone(),
        );
        *goal_stream.lock().unwrap() = Some(stream);
        self.streams.lock().unwrap().push(Box::new(goal_stream));
        let client = Arc::new(client);
        if ordinal == 0
            && self
                .first_client_has_child
                .load(std::sync::atomic::Ordering::Acquire)
        {
            use cairn_platform::services::process::MockChildProcess;
            *client.child_handle().lock().unwrap() = Some(Box::new(MockChildProcess::with_stdout(
                i32::MAX as u32,
                Vec::new(),
            )));
            *self.first_client.lock().unwrap() = Some(client.clone());
        }
        Ok(client)
    }
}

fn assert_start_folder(cwd: &str) {
    assert!(
        cairn_common::agent_start::is_folder(std::path::Path::new(cwd)),
        "Codex was given {cwd}"
    );
}

struct ScriptedHost;

impl SessionHost for ScriptedHost {
    fn name(&self) -> &str {
        "scripted-host"
    }
    fn resolve_cli(&self, _cli: Cli) -> Result<String, SessionError> {
        Ok("/scripted/codex".to_string())
    }
    fn spawn(
        &self,
        _config: cairn_platform::services::process::SpawnConfig,
    ) -> Result<Box<dyn cairn_platform::services::process::ChildProcess>, String> {
        Err("the scripted app-server spawns nothing".to_string())
    }
    fn place_file(&self, dir: &str, name: &str, _contents: &[u8]) -> Result<String, String> {
        Ok(format!("{dir}/{name}"))
    }
    fn prepare_codex_home(&self, _models: CodexModels<'_>) -> Result<String, SessionError> {
        Ok("/scripted/codex-home".to_string())
    }
}

fn codex_rewind(turn: &str) -> cairn_models::interface::rewind::NativeRewind {
    use cairn_models::interface::rewind::{
        select_rewind, BoundCheckpoint, BoundaryEvidence, CodexHistoryMode, DeliveryPosition,
        ExchangeOutcome, LiveConversation, ProviderCheckpoint, ProviderPin, RewindProvider,
        RewindSelection,
    };
    let pin = ProviderPin::built(RewindProvider::Codex).expect("Codex has a pin");
    let selection = select_rewind(
        Some(&BoundCheckpoint {
            delivery_id: "delivery-b".to_string(),
            checkpoint: ProviderCheckpoint::Codex {
                pin: pin.clone(),
                thread_id: "thread-s".to_string(),
                delivered_turn_id: turn.to_string(),
                history_mode: CodexHistoryMode::Paginated,
            },
        }),
        &BoundaryEvidence {
            delivery_id: "delivery-b".to_string(),
            position: DeliveryPosition::TurnOpening,
            preceding_exchange: ExchangeOutcome::Completed,
            excluded_exchange: ExchangeOutcome::Completed,
            tool_free: true,
            source_complete: true,
        },
        &LiveConversation {
            provider: RewindProvider::Codex,
            conversation_id: Some("thread-s".to_string()),
            pin: Some(pin),
        },
    );
    let RewindSelection::Native(rewind) = selection else {
        panic!("a verified Codex boundary selects native rewind");
    };
    rewind
}

async fn pooled_fixture() -> (Orchestrator, Requests, Arc<ScriptedAppServer>) {
    cairn_core::security::secret_store::open_for_test();
    let requests: Requests = Arc::default();
    let scripted = Arc::new(ScriptedAppServer::new(requests.clone()));
    let mut orch = cairn_core::internal::orchestrator::models::testing::seeded_orchestrator_with(
        Arc::new(RenewingCodex::default()),
    )
    .await;
    orch.turn_end_tails.set_inline(true);
    let runtime = cairn_core::internal::orchestrator::models::ModelRuntime {
        codex: scripted.clone(),
        host: Arc::new(ScriptedHost),
        ..orch.models_runtime().clone()
    };
    orch.set_models_runtime_for_test(runtime);
    orch.db
            .local
            .execute_script(
                "INSERT INTO projects(id, workspace_id, name, key, repo_path, created_at, updated_at)
                     VALUES ('project-pool', 'default', 'Pool', 'POOL', '/tmp', 1, 1);
                 INSERT INTO issues(id, project_id, number, title, status, created_at, updated_at)
                     VALUES ('issue-pool', 'project-pool', 1, 'Pool', 'active', 1, 1);
                 INSERT INTO jobs(id, project_id, issue_id, node_name, uri_segment, status, created_at, updated_at)
                     VALUES ('job-pool', 'project-pool', 'issue-pool', 'builder', 'builder', 'running', 1, 1);
                 INSERT INTO sessions (id, job_id, backend, status, sequence, created_at, updated_at)
                     VALUES ('session-pool', 'job-pool', 'codex', 'open', 1, 1, 1);
                 UPDATE jobs SET current_session_id = 'session-pool' WHERE id = 'job-pool';
                 INSERT INTO runs(id, project_id, job_id, status, session_id, created_at, updated_at)
                     VALUES ('run-pool', 'project-pool', 'job-pool', 'starting', 'session-pool', 1, 1);
                 INSERT INTO turns(id, session_id, run_id, job_id, sequence, state, start_reason,
                         created_at, started_at, updated_at)
                     VALUES ('turn-pool', 'session-pool', 'run-pool', 'job-pool', 1, 'running',
                             'initial', 1, 1, 1);
                 UPDATE jobs SET current_turn_id = 'turn-pool' WHERE id = 'job-pool';",
            )
            .await
            .unwrap();
    for seeded in orch.list_accounts(None).unwrap() {
        if seeded.api_provider == cairn_core::credentials::ApiProvider::OpenAI {
            orch.remove_account(&seeded.id).unwrap();
        }
    }
    let account = orch
        .add_account(
            cairn_core::credentials::ApiProvider::OpenAI,
            "Pool subscription".into(),
            cairn_core::credentials::ProviderAuth::OAuthToken {
                value: live_subscription(),
            },
            None,
        )
        .unwrap()
        .id;
    orch.db
        .local
        .execute(
            "UPDATE sessions SET account_id = ?1 WHERE id = 'session-pool'",
            (account,),
        )
        .await
        .unwrap();
    (orch, requests, scripted)
}

async fn pinned_account(orch: &Orchestrator) -> Option<String> {
    orch.db
        .local
        .query_opt(
            "SELECT account_id FROM sessions WHERE id = 'session-pool'",
            (),
            |row| cairn_db::storage::RowExt::opt_text(row, 0),
        )
        .await
        .unwrap()
        .flatten()
}

async fn pinned_auth(orch: &Orchestrator) -> CodexAuth<SecretRef> {
    CodexAuth::ManagedLogin {
        account_id: pinned_account(orch).await.unwrap(),
    }
}

async fn start_pooled(
    orch: &Orchestrator,
    kind: cairn_core::internal::backends::codex::pool::AttachmentKind,
) {
    let mut config = cairn_core::internal::orchestrator::models::testing::config(
        "run-pool",
        "session-pool",
        "gpt-coverage",
        false,
    );
    config.account_id = pinned_account(orch).await;
    launch_attached(orch, move |orch| {
        start_pooled_thread(config, orch, kind, None)
    })
    .await
    .unwrap();
    if kind == cairn_core::internal::backends::codex::pool::AttachmentKind::Session {
        launch_turn_attached(orch).await;
    }
}

// WHY: the reader attaches the launch turn on its own thread, which writes the job's head. The lease
// is its last write, so a test that moves or settles that turn any sooner races it.
async fn launch_turn_attached(orch: &Orchestrator) {
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(10);
    while orch
        .db
        .local
        .query_opt_text(
            "SELECT provider_turn_id FROM codex_watchdog_leases
              WHERE run_id = 'run-pool' AND state = 'active'",
            (),
        )
        .await
        .unwrap()
        .is_none()
    {
        assert!(
            std::time::Instant::now() < deadline,
            "the launch turn never attached"
        );
        tokio::time::sleep(std::time::Duration::from_millis(20)).await;
    }
}

async fn make_idle(orch: &Orchestrator) {
    launch_turn_attached(orch).await;
    orch.process_state.set_current_turn_id("run-pool", None);
}

async fn launch_attached(
    orch: &Orchestrator,
    launch: impl FnOnce(&Orchestrator) -> Result<(), String> + Send + 'static,
) -> Result<(), String> {
    let orch = orch.clone();
    tokio::task::spawn_blocking(move || {
        let lock = orch.job_launch_lock("job-pool");
        let _launching = lock.lock().unwrap();
        launch(&orch)?;
        let identity = orch
            .process_state
            .capture_process_identity("run-pool")
            .unwrap();
        orch.process_state
            .begin_turn_if_identity(&identity, "turn-pool")
            .unwrap();
        Ok(())
    })
    .await
    .unwrap()
}

fn sent_methods(requests: &Requests, from: usize) -> Vec<String> {
    requests.lock().unwrap()[from..]
        .iter()
        .filter_map(|request| request["method"].as_str().map(str::to_string))
        .collect()
}

fn eventually(done: impl Fn() -> bool) -> bool {
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(5);
    while std::time::Instant::now() < deadline {
        if done() {
            return true;
        }
        std::thread::sleep(std::time::Duration::from_millis(20));
    }
    done()
}

#[tokio::test(flavor = "multi_thread")]
async fn a_pooled_session_starts_on_the_shared_server_and_stop_releases_its_thread_once() {
    let (orch, requests, _scripted) = pooled_fixture().await;
    start_pooled(
        &orch,
        cairn_core::internal::backends::codex::pool::AttachmentKind::Session,
    )
    .await;

    let methods = sent_methods(&requests, 0);
    let opened = methods.iter().position(|m| m == "thread/start").unwrap();
    let first_turn = methods.iter().position(|m| m == "turn/start").unwrap();
    assert!(opened < first_turn, "{methods:?}");
    assert!(!methods.contains(&"mcpServerStatus/list".to_string()));
    assert_eq!(
        orch.codex_pool
            .binding_for_thread("thread-fresh")
            .map(|binding| binding.run_id),
        Some("run-pool".to_string())
    );
    let attachment = orch.process_state.pooled_attachment("run-pool").unwrap();
    assert_eq!(
        attachment.kind(),
        cairn_core::internal::backends::codex::pool::AttachmentKind::Session
    );
    let server = attachment.server().clone();
    drop(attachment);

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

    let unsubscribes = requests
        .lock()
        .unwrap()
        .iter()
        .filter(|request| request["method"] == "thread/unsubscribe")
        .count();
    assert_eq!(unsubscribes, 1, "released once");
    assert!(orch.codex_pool.binding_for_thread("thread-fresh").is_none());
    assert!(!server.is_closed(), "the shared server is never stopped");
}

#[tokio::test(flavor = "multi_thread")]
async fn a_pooled_opening_whose_reply_is_lost_has_its_unreported_turn_stopped() {
    let (orch, requests, scripted) = pooled_fixture().await;
    scripted
        .lose_turn_reply
        .store(true, std::sync::atomic::Ordering::Release);
    *scripted.unreported_turn.lock().unwrap() = Some("turn-unreported");
    let mut config = cairn_core::internal::orchestrator::models::testing::config(
        "run-pool",
        "session-pool",
        "gpt-coverage",
        false,
    );
    config.account_id = pinned_account(&orch).await;
    let starter = orch.clone();
    let started = tokio::task::spawn_blocking(move || {
        start_pooled_thread(
            config,
            &starter,
            cairn_core::internal::backends::codex::pool::AttachmentKind::Session,
            None,
        )
        .map(|_| ())
    })
    .await
    .unwrap();
    assert!(started.is_err(), "the start is reported failed");
    assert!(eventually(
        || sent_methods(&requests, 0).contains(&"thread/unsubscribe".to_string())
    ));
    let sent = requests.lock().unwrap();
    let position = |method: &str| sent.iter().position(|request| request["method"] == method);
    let interrupted = position("turn/interrupt").expect("the opening's turn is interrupted");
    assert_eq!(
        sent[interrupted]["params"]["turnId"], "turn-unreported",
        "nothing but the thread itself names the turn"
    );
    assert!(position("turn/start").unwrap() < interrupted);
    assert!(interrupted < position("thread/unsubscribe").unwrap());
}

#[tokio::test(flavor = "multi_thread")]
async fn usage_announced_on_a_pooled_server_is_recorded_for_the_account_it_is_signed_in_as() {
    let (orch, _requests, _scripted) = pooled_fixture().await;
    let account = pinned_account(&orch).await.unwrap();
    let other = orch
        .add_account(
            cairn_core::credentials::ApiProvider::OpenAI,
            "Other subscription".into(),
            cairn_core::credentials::ProviderAuth::OAuthToken {
                value: live_subscription().replace("chatgpt-pool", "chatgpt-other"),
            },
            None,
        )
        .unwrap()
        .id;
    let auth = orch
        .resolve_provider_account("codex", &account)
        .and_then(|identity| identity.codex_auth)
        .expect("the pinned account signs in");
    let host = orch.clone();
    let (server, _ticket, signed_in) =
        tokio::task::spawn_blocking(move || acquire_shard(&host, &auth, None, PromptAllowed))
            .await
            .unwrap()
            .unwrap();
    assert_eq!(signed_in.as_deref(), Some(account.as_str()));
    let health = |id: &str| {
        let store = orch.provider_metadata().unwrap().unwrap();
        let account = store.accounts.iter().find(|account| account.id == id);
        account.unwrap().health.clone()
    };
    let resets_at = chrono::Utc::now().timestamp() + 3600;

    for (used, remaining, blocked_until) in [(65, 35.0, None), (100, 0.0, Some(resets_at))] {
        server.router().deliver(serde_json::json!({
            "method": "account/rateLimits/updated",
            "params": {"rateLimits": {"primary": {
                "usedPercent": used, "windowDurationMins": 10080, "resetsAt": resets_at
            }}}
        }));

        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(5);
        loop {
            let readings = cairn_db::storage::usage_readings::list_usage_readings(
                &orch.db.local,
                &account,
                None,
                None,
            )
            .await
            .unwrap();
            if readings
                .iter()
                .any(|reading| reading.remaining_percent == remaining)
            {
                break;
            }
            assert!(
                std::time::Instant::now() < deadline,
                "no reading of {remaining}"
            );
            tokio::time::sleep(std::time::Duration::from_millis(20)).await;
        }

        let recorded = health(&account).expect("the server's account has health");
        assert_eq!(recorded.windows[0].remaining_percent, remaining);
        assert_eq!(recorded.blocked_until, blocked_until);
        let snapshot = orch
            .provider_usage_snapshots
            .get("codex", Some(&account))
            .expect("the server's account has a snapshot");
        assert_eq!(snapshot.windows[0].remaining_percent, remaining);
    }
    assert!(health(&other).is_none());
    assert!(orch
        .provider_usage_snapshots
        .get("codex", Some(&other))
        .is_none());
}

#[tokio::test(flavor = "multi_thread")]
async fn an_older_observation_recorded_last_leaves_the_accounts_newer_usage() {
    use cairn_models::types::usage::{
        ProviderUsageScope, ProviderUsageSnapshot, ProviderUsageWindow,
    };
    let (orch, _requests, _scripted) = pooled_fixture().await;
    let account = pinned_account(&orch).await.unwrap();
    let auth = orch
        .resolve_provider_account("codex", &account)
        .and_then(|identity| identity.codex_auth)
        .expect("the pinned account signs in");
    let (state, _) = codex_oauth_state(&orch, &auth, PromptAllowed).unwrap();
    let shard = || cairn_core::internal::backends::codex::pool::pool_host(&orch, state.clone());
    let (behind, ahead) = (shard(), shard());
    let now = chrono::Utc::now().timestamp();
    let resets_at = now + 3600;
    let observed = |captured_at: i64, remaining_percent: f64| ProviderUsageSnapshot {
        backend: "codex".to_string(),
        source: "codex_rate_limits".to_string(),
        captured_at,
        windows: vec![ProviderUsageWindow {
            id: "primary".to_string(),
            label: "Week".to_string(),
            scope: ProviderUsageScope::Weekly,
            scope_target: None,
            used_percent: 100.0 - remaining_percent,
            remaining_percent,
            resets_at: Some(resets_at),
            reset_at_text: None,
            window_duration_mins: Some(10080),
        }],
        ..Default::default()
    };
    let recorded = || {
        let store = orch.provider_metadata().unwrap().unwrap();
        let health = store
            .accounts
            .iter()
            .find(|candidate| candidate.id == account)
            .and_then(|candidate| candidate.health.clone())
            .unwrap();
        let snapshot = orch
            .provider_usage_snapshots
            .get("codex", Some(&account))
            .unwrap();
        assert_eq!(health.windows, snapshot.windows);
        (health.windows[0].remaining_percent, health.blocked_until)
    };

    ahead.account_usage(observed(now - 10, 0.0));
    behind.account_usage(observed(now - 20, 4.0));
    assert_eq!(recorded(), (0.0, Some(resets_at)), "another server's queue");
    orch.apply_captured_account_usage(&account, observed(now - 20, 4.0))
        .unwrap();
    assert_eq!(recorded(), (0.0, Some(resets_at)), "a slow probe");
    behind.account_usage(observed(now - 10, 1.0));
    assert_eq!(recorded(), (0.0, Some(resets_at)), "the same second");

    behind.account_usage(observed(now, 90.0));
    assert_eq!(recorded(), (90.0, None), "a newer observation still lands");
}

#[tokio::test(flavor = "multi_thread")]
async fn a_pooled_call_releases_its_thread_at_its_first_terminal_turn() {
    let (orch, requests, scripted) = pooled_fixture().await;
    start_pooled(
        &orch,
        cairn_core::internal::backends::codex::pool::AttachmentKind::OneShot,
    )
    .await;
    let server = orch
        .process_state
        .pooled_attachment("run-pool")
        .unwrap()
        .server()
        .clone();

    server.router().deliver(serde_json::json!({
        "method": "turn/completed",
        "params": {
            "threadId": "thread-fresh",
            "turn": {"id": "turn-1", "status": "completed"}
        }
    }));
    assert!(eventually(|| requests
        .lock()
        .unwrap()
        .iter()
        .any(|request| request["method"] == "thread/unsubscribe")));
    assert!(orch.codex_pool.binding_for_thread("thread-fresh").is_none());
    drop(scripted);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_suspended_codex_session_restarts_on_account_and_model_changes() {
    use cairn_core::runs::durable_suspend::{self, Condition, Record};
    use std::time::Duration;

    for change_account in [true, false] {
        let (orch, requests, scripted) = pooled_fixture().await;
        let db = &orch.db.local;
        scripted
            .first_client_has_child
            .store(!change_account, std::sync::atomic::Ordering::Release);
        db.execute_script(
                "INSERT INTO executions (id, recipe_id, issue_id, project_id, status, started_at, seq)
                    VALUES ('exec-pool', 'recipe', 'issue-pool', 'project-pool', 'running', 1, 1);
                 UPDATE jobs SET execution_id = 'exec-pool', model = 'gpt-5.4' WHERE id = 'job-pool';",
            )
            .await
            .unwrap();
        let mut config = cairn_core::internal::orchestrator::models::testing::config(
            "run-pool",
            "session-pool",
            "gpt-5.4",
            false,
        );
        config.account_id = pinned_account(&orch).await;
        launch_attached(&orch, move |host| {
            if change_account {
                start_pooled_thread(
                    config,
                    host,
                    cairn_core::internal::backends::codex::pool::AttachmentKind::Session,
                    None,
                )
            } else {
                cairn_core::internal::backends::launch::start_session(
                    host,
                    "codex",
                    cairn_core::internal::backends::backend_for_name(Some("codex")).as_ref(),
                    config,
                )
            }
        })
        .await
        .unwrap();
        launch_turn_attached(&orch).await;
        assert_eq!(
            orch.process_state.pooled_attachment("run-pool").is_some(),
            change_account
        );

        let old_server = orch
            .process_state
            .pooled_attachment("run-pool")
            .map(|attachment| attachment.server().clone());

        let now = chrono::Utc::now().timestamp_millis();
        let wait = Record {
            id: "writer-wait".into(),
            job_id: "job-pool".into(),
            run_id: "run-pool".into(),
            session_id: "session-pool".into(),
            turn_id: "turn-pool".into(),
            tool_use_id: "wait-tool".into(),
            condition: Condition::Duration,
            deadline: Some(now),
            created: now,
        };
        assert!(durable_suspend::park_for_test(db, &wait).await.unwrap());
        assert!(orch.process_state.transition_to_warm("run-pool"));
        let successor_key = if change_account {
            let account = orch
                .add_account(
                    cairn_core::credentials::ApiProvider::OpenAI,
                    "Successor account".into(),
                    cairn_core::credentials::ProviderAuth::OAuthToken {
                        value: live_subscription().replace("chatgpt-pool", "chatgpt-successor"),
                    },
                    None,
                )
                .unwrap();
            db.execute(
                "UPDATE sessions SET account_id = ?1 WHERE id = 'session-pool'",
                (account.id.clone(),),
            )
            .await
            .unwrap();
            orch.run_bearers.mark_callback_socket_live();
            let identity = orch
                .resolve_available_routed_account(
                    RoutedProvider::Codex,
                    Some("project-pool"),
                    &account.id,
                    Some("gpt-5.4"),
                )
                .unwrap();
            Some(
                cairn_core::internal::backends::AgentBackend::ordinary_placement(
                    &CodexBackend,
                    &orch,
                    Some(&identity),
                    PromptAllowed,
                )
                .unwrap()
                .unwrap()
                .server_instance_key
                .unwrap(),
            )
        } else {
            db.execute(
                "UPDATE jobs SET model = 'gpt-5.6-sol' WHERE id = 'job-pool'",
                (),
            )
            .await
            .unwrap();
            None
        };

        let pending_input = "pending-writer-input";
        if change_account {
            orch.resolution_responses
                .lock()
                .unwrap()
                .insert("run-pool".into(), None);
            let error = durable_suspend::resolve(&orch, db, &wait, pending_input, false)
                .await
                .unwrap_err();
            assert!(error.starts_with("Resume deferred:"), "{error}");
            assert_eq!(orch.process_state.has_process("run-pool"), Some(true));
            assert_eq!(scripted.servers_started(), 1);
            assert_eq!(
                db.query_opt_text(
                    "SELECT t.state FROM agent_waits w JOIN turns t ON t.id = w.successor_turn_id
                         WHERE w.id = 'writer-wait' AND w.state = 'resolving'",
                    (),
                )
                .await
                .unwrap()
                .as_deref(),
                Some("pending")
            );
            orch.resolution_responses.lock().unwrap().remove("run-pool");
        }
        if let Some(key) = successor_key.as_deref() {
            use cairn_attention::wakes::provider_limits::active_provider_hold;
            use cairn_core::internal::orchestrator::wakes::release_holds_on_supply_change;
            let owner = old_server.unwrap();
            assert_ne!(owner.key(), key);
            durable_suspend::resolve(&orch, db, &wait, pending_input, true)
                .await
                .expect("account change should settle the wait into an ownership hold");
            let hold = tokio::time::timeout(Duration::from_secs(10), async {
                    loop {
                        if let Some(hold) = active_provider_hold(db, "job-pool").await.unwrap() {
                            let settled = db
                                .query_opt_i64(
                                    "SELECT 1 FROM agent_waits w JOIN turns t ON t.id = w.successor_turn_id
                                     WHERE w.id = 'writer-wait' AND w.state = 'resolved'
                                       AND w.result_stored_at IS NOT NULL AND t.state = 'cancelled'
                                       AND t.end_reason = 'launch_refused'",
                                    (),
                                )
                                .await
                                .unwrap();
                            if settled == Some(1) {
                                break hold;
                            }
                        }
                        tokio::time::sleep(Duration::from_millis(10)).await;
                    }
                })
                .await
                .expect("admission should record a Codex ownership hold");
            assert_eq!(
                hold.subject.as_deref(),
                Some(
                    format!(
                        "{}thread-fresh/{key}",
                        cairn_attention::wakes::provider_limits::THREAD_OWNERSHIP_HOLD_PREFIX
                    )
                    .as_str()
                )
            );
            assert_ne!(
                db.query_opt_text("SELECT status FROM jobs WHERE id = 'job-pool'", ())
                    .await
                    .unwrap()
                    .as_deref(),
                Some("failed")
            );
            assert!(owner.settle_releases(Duration::from_secs(5)));
            assert!(!owner.is_closed());
            assert!(!orch.codex_pool.can_place_resume(key, "thread-fresh"));
            assert_eq!(scripted.servers_started(), 1);
            let old_requests = scripted.sent_to(0);
            assert!(old_requests.iter().all(|r| r["method"] != "thread/resume"));
            assert_eq!(
                old_requests
                    .iter()
                    .filter(|r| r["method"] == "turn/start")
                    .count(),
                1
            );

            owner.lose_channel_for_test();
            assert!(orch.codex_pool.can_place_resume(key, "thread-fresh"));
            assert_eq!(
                release_holds_on_supply_change(&orch, orch.services.clock.now()).await,
                1
            );
        } else {
            let (refused, observed) = tokio::sync::oneshot::channel();
            *scripted.writer_refused.lock().unwrap() = Some(refused);
            scripted
                .writer_held
                .store(true, std::sync::atomic::Ordering::Release);
            let host = orch.clone();
            let resolved = cairn_common::task::spawn(async move {
                durable_suspend::resolve(&host, &host.db.local, &wait, pending_input, false).await
            });
            match tokio::time::timeout(Duration::from_secs(10), observed).await {
                Ok(observed) => observed.unwrap(),
                Err(_) if resolved.is_finished() => {
                    panic!(
                        "model change settled before the writer refusal: {:?}",
                        resolved.await
                    );
                }
                Err(_) => panic!("replacement should attempt to resume"),
            }
            if let Some(client) = scripted.first_client.lock().unwrap().as_ref() {
                assert!(client
                    .child_handle()
                    .lock()
                    .unwrap()
                    .as_mut()
                    .unwrap()
                    .try_wait()
                    .unwrap()
                    .is_some());
            }
            scripted
                .writer_held
                .store(false, std::sync::atomic::Ordering::Release);
            resolved.await.unwrap().unwrap();
        }
        let deadline = std::time::Instant::now() + Duration::from_secs(10);
        loop {
            let running = db
                .query_opt_i64(
                    "SELECT 1 FROM jobs j JOIN turns t ON t.id = j.current_turn_id
                         WHERE j.id = 'job-pool' AND t.state = 'running'
                           AND t.session_id = 'session-pool' AND t.run_id != 'run-pool'",
                    (),
                )
                .await
                .unwrap();
            if running == Some(1) {
                break;
            }
            assert!(
                std::time::Instant::now() < deadline,
                "replacement should start one turn"
            );
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        assert_eq!(orch.process_state.has_process("run-pool"), Some(false));
        let sent = requests.lock().unwrap().clone();
        let resumes = sent
            .iter()
            .filter(|r| r["method"] == "thread/resume")
            .count();
        if let Some(key) = successor_key {
            assert_eq!(resumes, 1);
            assert_eq!(scripted.servers_started(), 2);
            let binding = orch.codex_pool.binding_for_thread("thread-fresh").unwrap();
            let attachment = orch
                .process_state
                .pooled_attachment(&binding.run_id)
                .unwrap();
            assert_eq!(attachment.server().key(), key);
            let successor = scripted.sent_to(1);
            assert_eq!(
                successor
                    .iter()
                    .filter(|r| r["method"] == "turn/start")
                    .count(),
                1
            );
        } else {
            assert!(resumes >= 2);
        }
        assert!(sent
            .iter()
            .filter(|r| r["method"] == "thread/resume")
            .all(|r| r["params"]["threadId"] == "thread-fresh"));
        assert_eq!(
            sent.iter()
                .filter(|r| r["method"] == "thread/start")
                .count(),
            1
        );
        let mut turns = sent.iter().filter(|r| r["method"] == "turn/start");
        turns.next().unwrap();
        let turn = turns.next().unwrap();
        assert!(turns.next().is_none());
        assert_eq!(turn["params"]["threadId"], "thread-fresh");
        assert_eq!(
            turn["params"]["input"]
                .to_string()
                .matches(pending_input)
                .count(),
            1
        );
        assert_eq!(
            db.query_opt_text("SELECT status FROM jobs WHERE id = 'job-pool'", ())
                .await
                .unwrap()
                .as_deref(),
            Some("running")
        );
        assert_eq!(db.query_opt_i64("SELECT count(*) FROM operator_notifications WHERE job_id = 'job-pool' AND kind = 'agent_failed'", ()).await.unwrap(), Some(0));
        assert_eq!(
            db.query_opt_i64(
                "SELECT count(*) FROM parent_wakes WHERE job_id = 'job-pool'",
                ()
            )
            .await
            .unwrap(),
            Some(0)
        );
        assert_eq!(
            sent.iter().any(|r| r["method"] == "thread/unsubscribe"),
            change_account
        );
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn an_idle_pooled_session_resumes_on_a_successor_without_a_turn() {
    let (orch, requests, scripted) = pooled_fixture().await;
    start_pooled(
        &orch,
        cairn_core::internal::backends::codex::pool::AttachmentKind::Session,
    )
    .await;
    make_idle(&orch).await;
    let lost = orch
        .process_state
        .pooled_attachment("run-pool")
        .unwrap()
        .identity()
        .clone();
    let before = requests.lock().unwrap().len();

    scripted.streams.lock().unwrap().clear();
    assert!(eventually(|| orch
        .process_state
        .pooled_attachment("run-pool")
        .is_some_and(
            |current| current.identity().server_id != lost.server_id
        )));

    assert_eq!(
        sent_methods(&requests, before),
        ["thread/goal/get", "thread/resume"],
        "the goal is read before the resume, and no turn follows"
    );
    let resumed = orch.process_state.pooled_attachment("run-pool").unwrap();
    assert_eq!(resumed.thread_id(), "thread-fresh");
    assert_eq!(
        orch.codex_pool
            .binding_for_server_thread(&resumed.identity().server_id, "thread-fresh")
            .map(|binding| binding.run_id),
        Some("run-pool".to_string())
    );
}

async fn successor_turns(orch: &Orchestrator) -> Vec<(String, Option<String>)> {
    orch.db
        .local
        .query_all(
            "SELECT id, run_id FROM turns WHERE job_id = 'job-pool' AND id != 'turn-pool'",
            (),
            |row| {
                Ok((
                    cairn_db::storage::RowExt::text(row, 0)?,
                    cairn_db::storage::RowExt::opt_text(row, 1)?,
                ))
            },
        )
        .await
        .unwrap()
}

async fn lose_a_turn_in_flight(
    orch: &Orchestrator,
    scripted: &ScriptedAppServer,
) -> (usize, String) {
    start_pooled(
        orch,
        cairn_core::internal::backends::codex::pool::AttachmentKind::Session,
    )
    .await;
    orch.process_state
        .set_current_turn_id("run-pool", Some("turn-pool"));
    let lost = orch
        .process_state
        .pooled_attachment("run-pool")
        .unwrap()
        .identity()
        .clone();
    let on_lost_server = scripted.sent_to(0).len();

    scripted.streams.lock().unwrap().clear();
    let sent_to_successors = || {
        (1..scripted.servers_started())
            .map(|server| thread_lifecycle(&scripted.sent_to(server)))
            .collect::<Vec<_>>()
    };
    let successor_turn_started = || {
        sent_to_successors()
            .iter()
            .flatten()
            .any(|(method, _)| method == "turn/start")
    };
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(10);
    while !successor_turn_started() && std::time::Instant::now() < deadline {
        tokio::time::sleep(std::time::Duration::from_millis(20)).await;
    }
    assert!(
        successor_turn_started(),
        "no successor server was sent a turn: {:?}",
        sent_to_successors()
    );
    tokio::time::sleep(std::time::Duration::from_secs(1)).await;
    (on_lost_server, lost.server_id)
}

async fn turn_end_reason(orch: &Orchestrator, turn: &str) -> Option<String> {
    orch.db
        .local
        .query_opt(
            "SELECT end_reason FROM turns WHERE id = ?1",
            (turn.to_string(),),
            |row| cairn_db::storage::RowExt::opt_text(row, 0),
        )
        .await
        .unwrap()
        .flatten()
}

#[tokio::test(flavor = "multi_thread")]
async fn a_turn_in_flight_on_a_lost_server_continues_warm_on_the_successor() {
    let (orch, _requests, scripted) = pooled_fixture().await;
    let (on_lost_server, lost_server) = lose_a_turn_in_flight(&orch, &scripted).await;

    let successors = successor_turns(&orch).await;
    let successor = scripted.sent_to(1);
    assert_eq!(
        successors.len(),
        1,
        "exactly one successor turn: {successors:?}; successor server got {:?}",
        thread_lifecycle(&successor)
    );
    assert_eq!(
        successors[0].1.as_deref(),
        Some("run-pool"),
        "the successor turn runs on the same run"
    );
    assert_eq!(
        scripted.sent_to(0).len(),
        on_lost_server,
        "nothing more reaches the lost server"
    );
    assert_eq!(
        scripted.servers_started(),
        2,
        "the successor is the only server started after the loss"
    );
    assert_eq!(successor[0]["method"], "thread/goal/get");
    assert_eq!(
        thread_lifecycle(&successor),
        [
            pair("thread/resume", "thread-fresh"),
            pair("turn/start", "thread-fresh"),
        ],
        "one resume of the original thread, then its one successor turn"
    );
    assert_eq!(
        turn_end_reason(&orch, "turn-pool").await.as_deref(),
        Some("codex_server_lost")
    );

    let server = orch
        .process_state
        .pooled_attachment("run-pool")
        .unwrap()
        .server()
        .clone();
    assert_ne!(
        server.id(),
        lost_server,
        "the run is attached to the successor server"
    );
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
    assert_eq!(
        thread_lifecycle(&scripted.sent_to(1))[2..],
        [pair("thread/unsubscribe", "thread-fresh")],
        "let go once, at teardown"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn a_turn_in_flight_on_a_lost_server_continues_cold_when_its_model_changed() {
    let (orch, _requests, scripted) = pooled_fixture().await;
    orch.db
        .local
        .execute(
            "UPDATE jobs SET model = 'gpt-5-other' WHERE id = 'job-pool'",
            (),
        )
        .await
        .unwrap();
    lose_a_turn_in_flight(&orch, &scripted).await;

    let successors = successor_turns(&orch).await;
    let runs = orch
            .db
            .local
            .query_all(
                "SELECT id || ':' || status || ':' || COALESCE(exit_reason, '') FROM runs WHERE job_id = 'job-pool'",
                (),
                |row| cairn_db::storage::RowExt::text(row, 0),
            )
            .await
            .unwrap();
    let errors = orch
        .db
        .local
        .query_all(
            "SELECT event_type || ':' || substr(data, 1, 300) FROM events
                  WHERE run_id IS NOT NULL AND run_id != 'run-pool' AND event_type LIKE '%error%'",
            (),
            |row| cairn_db::storage::RowExt::text(row, 0),
        )
        .await
        .unwrap();
    let evidence = format!(
        "successors {successors:?}; runs {runs:?}; errors {errors:?}; servers {:?}",
        (0..scripted.servers_started())
            .map(|server| thread_lifecycle(&scripted.sent_to(server)))
            .collect::<Vec<_>>()
    );
    assert_eq!(successors.len(), 1, "exactly one successor: {evidence}");
    assert_ne!(
        successors[0].1.as_deref(),
        Some("run-pool"),
        "a cold successor is a new run: {evidence}"
    );
    assert_eq!(scripted.servers_started(), 3, "{evidence}");
    assert_eq!(
        thread_lifecycle(&scripted.sent_to(1)),
        [
            pair("thread/resume", "thread-fresh"),
            pair("thread/unsubscribe", "thread-fresh"),
        ],
        "the pooled successor resumed the thread and let it go once: {evidence}"
    );
    assert_eq!(
        thread_lifecycle(&scripted.sent_to(2)),
        [
            pair("thread/resume", "thread-fresh"),
            pair("turn/start", "thread-fresh"),
        ],
        "the dedicated successor resumed the original thread: {evidence}"
    );
    assert_eq!(
        turn_end_reason(&orch, "turn-pool").await.as_deref(),
        Some("codex_server_lost")
    );
}

async fn admit_run_pool(orch: &Orchestrator, server_instance_key: Option<&str>) {
    let capability = serde_json::json!({
        "class": if server_instance_key.is_some() { "multiplexed_server" } else { "dedicated_process" },
        "lane": "codex-session-process",
        "host_requirement": {"requirement": "resident_on", "host_kind": "runner"},
        "claim": {
            "resident_process_units": 1,
            "server_instance_key": server_instance_key,
            "logical_stream_units": 1,
            "estimated_memory_bytes": null
        },
        "supports_warm_reuse": true
    });
    orch.db
        .local
        .execute(
            "INSERT INTO runtime_admission_requests(request_id, workspace_key, resource_lane,
                         launch_key, claim_json, priority, enqueue_seq, state, lease_generation,
                         created_at, updated_at)
                 VALUES ('req-pool', 'private-runtime', 'codex-session-process',
                         'ordinary:run-pool', ?1, 0, 1, 'leased', 1, 1, 1)",
            (capability["claim"].to_string(),),
        )
        .await
        .unwrap();
    orch.db
        .local
        .execute(
            "INSERT INTO prepared_ordinary_launches(request_id, job_id, run_id, session_id,
                         turn_id, execution_id, prompt, reason, session_start_json, model,
                         agent_config_json, runtime_capability_json, created_at)
                 VALUES ('req-pool', 'job-pool', 'run-pool', 'session-pool', 'turn-pool', '',
                         'hi', 'initial', '{\"kind\":\"new\",\"session_id\":\"session-pool\"}',
                         'gpt-coverage', 'null', ?1, 1)",
            (capability.to_string(),),
        )
        .await
        .unwrap();
}

async fn launch_route(orch: &Orchestrator) -> (Option<String>, Option<String>) {
    orch.db
        .local
        .query_opt(
            "SELECT route, pool_ineligible_reason FROM prepared_ordinary_launches
                  WHERE run_id = 'run-pool'",
            (),
            |row| {
                Ok((
                    cairn_db::storage::RowExt::opt_text(row, 0)?,
                    cairn_db::storage::RowExt::opt_text(row, 1)?,
                ))
            },
        )
        .await
        .unwrap()
        .unwrap()
}

#[tokio::test(flavor = "multi_thread")]
async fn an_ordinary_session_starts_where_it_was_admitted() {
    use cairn_core::internal::backends::{backend_for_name, launch};
    let config = |orch: &Orchestrator| {
        let orch = orch.clone();
        async move {
            let mut config = cairn_core::internal::orchestrator::models::testing::config(
                "run-pool",
                "session-pool",
                "gpt-coverage",
                false,
            );
            config.account_id = pinned_account(&orch).await;
            config
        }
    };
    let try_start = |orch: &Orchestrator, config: SessionConfig| {
        let orch = orch.clone();
        async move {
            launch_attached(&orch, move |orch| {
                launch::start_session(
                    orch,
                    "codex",
                    backend_for_name(Some("codex")).as_ref(),
                    config,
                )
            })
            .await
        }
    };
    let start = |orch: &Orchestrator, config: SessionConfig| {
        let started = try_start(orch, config);
        async move { started.await.unwrap() }
    };

    let (orch, _requests, scripted) = pooled_fixture().await;
    orch.run_bearers.mark_callback_socket_live();
    let pooled = config(&orch).await;
    let auth = pinned_auth(&orch).await;
    let placement = CodexBackend
        .ordinary_placement(&orch, pooled.identity.as_ref(), PromptAllowed)
        .unwrap()
        .unwrap();
    assert_eq!(
        placement.server_instance_key,
        cairn_core::internal::backends::codex::placement::pool_key(&orch, &auth, PromptAllowed)
            .ok(),
        "admission keys the launch as the live pool keys its server"
    );
    assert_eq!(placement.pool_ineligible_reason, None);
    let key = placement.server_instance_key.clone().unwrap();
    let slot = orch.codex_pool.reserve_slot(&key);
    admit_run_pool(&orch, Some(&slot.concrete_key())).await;
    let admitted = orch.codex_pool.admit("run-pool", slot);
    start(&orch, pooled).await;
    drop(admitted);
    let attachment = orch.process_state.pooled_attachment("run-pool").unwrap();
    assert_eq!(
        attachment.kind(),
        cairn_core::internal::backends::codex::pool::AttachmentKind::Session
    );
    assert_eq!(scripted.servers_started(), 1);
    assert_eq!(
        thread_lifecycle(&scripted.sent_to(0))[..2],
        [pair("thread/start", ""), pair("turn/start", "thread-fresh")]
    );

    let (orch, _requests, scripted) = pooled_fixture().await;
    orch.run_bearers.mark_callback_socket_live();
    admit_run_pool(&orch, None).await;
    let dedicated = config(&orch).await;
    start(&orch, dedicated).await;
    assert!(orch.process_state.pooled_attachment("run-pool").is_none());
    assert_eq!(scripted.servers_started(), 1);
    assert!(
        scripted
            .sent_to(0)
            .iter()
            .any(|request| request["method"] == "mcpServerStatus/list"),
        "a dedicated server checks its own MCP attachment"
    );

    let (orch, _requests, scripted) = pooled_fixture().await;
    admit_run_pool(&orch, Some("codex:stale@codex-1")).await;
    let stranded = config(&orch).await;
    let refused = try_start(&orch, stranded).await.unwrap_err();
    assert!(refused.contains("holds no slot"), "{refused}");
    assert!(orch.process_state.pooled_attachment("run-pool").is_none());
    assert_eq!(scripted.servers_started(), 0, "nothing started");
}

async fn leased_launch(
    orch: &Orchestrator,
    admitted: Option<&str>,
) -> (
    cairn_core_base::storage::AdmissionRequest,
    cairn_core_base::storage::PreparedOrdinaryLaunch,
) {
    admit_run_pool(orch, admitted).await;
    orch.db
            .local
            .execute_script(
                "UPDATE turns SET state = 'pending' WHERE id = 'turn-pool';
                 UPDATE prepared_ordinary_launches SET model = 'gpt-5.4' WHERE request_id = 'req-pool';",
            )
            .await
            .unwrap();
    (
        cairn_core_base::storage::get_admission_request(&orch.db.local, "req-pool")
            .await
            .unwrap()
            .unwrap(),
        cairn_core_base::storage::get_prepared_ordinary_launch(&orch.db.local, "req-pool")
            .await
            .unwrap()
            .unwrap(),
    )
}

async fn admission_row(orch: &Orchestrator) -> (String, i64, Option<String>) {
    orch.db
        .local
        .query_opt(
            "SELECT state, enqueue_seq,
                        COALESCE(json_extract(claim_json, '$.serverInstanceKey'),
                                 json_extract(claim_json, '$.server_instance_key'))
                   FROM runtime_admission_requests WHERE request_id = 'req-pool'",
            (),
            |row| {
                Ok((
                    cairn_db::storage::RowExt::text(row, 0)?,
                    cairn_db::storage::RowExt::i64(row, 1)?,
                    cairn_db::storage::RowExt::opt_text(row, 2)?,
                ))
            },
        )
        .await
        .unwrap()
        .unwrap()
}

#[tokio::test(flavor = "multi_thread")]
async fn a_launch_whose_placement_changed_is_readmitted_before_it_starts() {
    let start = |orch: &Orchestrator,
                 lease: cairn_core_base::storage::AdmissionRequest,
                 snapshot: cairn_core_base::storage::PreparedOrdinaryLaunch| {
        let orch = orch.clone();
        async move {
            tokio::task::spawn_blocking(move || {
                cairn_core::execution::jobs::start_leased_for_test(&orch, lease, snapshot, None)
            })
            .await
            .unwrap()
            .unwrap()
        }
    };

    let (orch, _requests, scripted) = pooled_fixture().await;
    orch.run_bearers.mark_callback_socket_live();
    let (lease, snapshot) = leased_launch(&orch, Some("codex:stale@codex-0.0.1")).await;
    assert!(!start(&orch, lease, snapshot).await, "nothing started");
    let now = CodexBackend
        .ordinary_placement(&orch, None, PromptAllowed)
        .unwrap()
        .unwrap();
    assert_eq!(
        admission_row(&orch).await,
        ("queued".to_string(), 1, now.server_instance_key.clone()),
        "back in its place, admitted as it now stands"
    );
    assert_eq!(
        launch_route(&orch).await.0.as_deref(),
        Some(if now.server_instance_key.is_some() {
            "pooled"
        } else {
            "dedicated"
        })
    );
    assert_eq!(scripted.servers_started(), 0);

    let (orch, _requests, scripted) = pooled_fixture().await;
    let (lease, snapshot) = leased_launch(&orch, Some("codex:k@codex-1#codex-pool-1-0")).await;
    assert!(!start(&orch, lease, snapshot).await, "nothing started");
    assert_eq!(admission_row(&orch).await, ("queued".to_string(), 1, None));
    assert_eq!(
        launch_route(&orch).await,
        (
            Some("dedicated".to_string()),
            Some("no_lineage_socket".to_string())
        )
    );
    assert_eq!(scripted.servers_started(), 0);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_recovered_session_s_claim_names_its_successor() {
    let (orch, _requests, scripted) = pooled_fixture().await;
    admit_run_pool(&orch, Some("codex:k@codex-1#lost")).await;
    orch.db
        .local
        .execute(
            "UPDATE runtime_admission_requests SET state = 'active' WHERE request_id = 'req-pool'",
            (),
        )
        .await
        .unwrap();
    start_pooled(
        &orch,
        cairn_core::internal::backends::codex::pool::AttachmentKind::Session,
    )
    .await;
    make_idle(&orch).await;
    let lost = orch
        .process_state
        .pooled_attachment("run-pool")
        .unwrap()
        .identity()
        .clone();
    scripted.streams.lock().unwrap().clear();
    assert!(eventually(|| orch
        .process_state
        .pooled_attachment("run-pool")
        .is_some_and(
            |current| current.identity().server_id != lost.server_id
        )));
    let successor = orch
        .process_state
        .pooled_attachment("run-pool")
        .unwrap()
        .identity()
        .server_id
        .clone();
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(5);
    loop {
        let claimed = admission_row(&orch).await.2;
        if claimed
            .as_deref()
            .is_some_and(|key| key.ends_with(&format!("#{successor}")))
            || std::time::Instant::now() > deadline
        {
            assert!(
                claimed.unwrap().ends_with(&format!("#{successor}")),
                "the claim names the successor"
            );
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(20)).await;
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_shard_it_cannot_record_is_never_published() {
    let (orch, _requests, scripted) = pooled_fixture().await;
    orch.db
        .local
        .exclusive(|conn| {
            Box::pin(async move {
                conn.execute("DROP TABLE codex_pool_servers", ()).await?;
                Ok(())
            })
        })
        .await
        .unwrap();
    let auth = pinned_auth(&orch).await;
    let refused = {
        let orch = orch.clone();
        tokio::task::spawn_blocking(move || acquire_shard(&orch, &auth, None, PromptAllowed).err())
            .await
            .unwrap()
    }
    .expect("the open is refused");
    assert!(
        matches!(&refused, cairn_core::credentials::LoginError::Other(reason) if reason.contains("could not record")),
        "{refused:?}"
    );
    assert_eq!(scripted.servers_started(), 1, "it was started, then let go");
    assert!(
        orch.codex_pool.snapshot().servers.is_empty(),
        "nothing published"
    );
}

async fn enqueue_numbered_pooled_launch(orch: &Orchestrator, key: &str, n: u32) {
    orch.db.local.execute_script(format!("\
            INSERT INTO jobs(id, project_id, issue_id, node_name, uri_segment, status, current_session_id, created_at, updated_at)\
                VALUES('job-{n}', 'project-pool', 'issue-pool', 'builder{n}', 'builder{n}', 'running', 'session-{n}', 1, 1);\
            INSERT INTO sessions(id, job_id, backend, status, sequence, created_at, updated_at)\
                VALUES('session-{n}', 'job-{n}', 'codex', 'open', 1, 1, 1);\
            INSERT INTO runs(id, project_id, job_id, status, session_id, created_at, updated_at)\
                VALUES('run-{n}', 'project-pool', 'job-{n}', 'starting', 'session-{n}', 1, 1);\
            INSERT INTO turns(id, session_id, run_id, job_id, sequence, state, start_reason, created_at, updated_at)\
                VALUES('turn-{n}', 'session-{n}', 'run-{n}', 'job-{n}', 1, 'pending', 'resume', 1, 1);\
            INSERT INTO events(id, run_id, turn_id, sequence, event_type, data, timestamp, created_at)\
                VALUES('event-{n}', 'run-{n}', 'turn-{n}', 1, 'user', '{{\"eventType\":\"user\",\"content\":\"go {n}\",\"isError\":false}}', 1, 1);\
            INSERT INTO runtime_admission_requests(request_id, workspace_key, resource_lane, launch_key, claim_json, priority, enqueue_seq, state, lease_owner, lease_generation, lease_expires_at, created_at, updated_at)\
                VALUES('req-{n}', 'private-runtime', 'codex-session-process', 'ordinary:run-{n}', '{{\"residentProcessUnits\":1,\"serverInstanceKey\":\"{key}\",\"logicalStreamUnits\":1}}', 0, {n}, 'queued', NULL, 0, NULL, 1, 1);"
        )).await.unwrap();
    cairn_core_base::storage::persist_prepared_ordinary_launch(
        &orch.db.local,
        cairn_core_base::storage::PreparedOrdinaryLaunch {
            launch_branch: None,
            resume_json: None,
            initial_input_is_operator: false,
            credential_prompt_allowed: true,
            login_account_id: None,
            request_id: format!("req-{n}"),
            job_id: format!("job-{n}"),
            run_id: format!("run-{n}"),
            session_id: format!("session-{n}"),
            turn_id: format!("turn-{n}"),
            execution_id: String::new(),
            prompt: format!("go {n}"),
            reason: cairn_core::models::TurnStartReason::FollowUp,
            session_start: cairn_core_base::storage::PreparedSessionStart::New {
                session_id: format!("session-{n}"),
            },
            model: "gpt-5.4".into(),
            agent_config: serde_json::Value::Null,
            output_schema: None,
            runtime_capability: serde_json::from_value(serde_json::json!({
                "class": "multiplexed_server",
                "lane": "codex-session-process",
                "host_requirement": {"requirement": "resident_on", "host_kind": "runner"},
                "claim": {
                    "resident_process_units": 1,
                    "server_instance_key": key,
                    "logical_stream_units": 1,
                    "estimated_memory_bytes": null
                },
                "supports_warm_reuse": true,
                "provider": "codex"
            }))
            .unwrap(),
            provider_account_id: None,
            identity_override: None,
            origin: cairn_core_base::storage::LaunchOrigin::Background,
            created_at: 1,
        },
    )
    .await
    .unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn two_ordinary_codex_sessions_publish_one_server_then_release_one() {
    use cairn_core::internal::backends::codex::pool::concrete_key;
    use cairn_core::runtime_admission::{published_provider_admission, PROVIDER_ADMISSION_KEY};
    use cairn_core_base::storage::RuntimeAdmissionState::Active;
    use std::time::Duration;

    let (orch, requests, scripted) = pooled_fixture().await;
    scripted
        .unique_threads
        .store(true, std::sync::atomic::Ordering::SeqCst);
    orch.run_bearers.mark_callback_socket_live();
    let key = CodexBackend
        .ordinary_placement(&orch, None, PromptAllowed)
        .unwrap()
        .and_then(|placement| placement.server_instance_key)
        .expect("the fixture's identity pools");
    published_provider_admission(&orch).await.unwrap();
    for n in 1..=2 {
        enqueue_numbered_pooled_launch(&orch, &key, n).await;
    }
    orch.mark_startup_recovery_ready();
    cairn_core::execution::jobs::promote_private_lane(&orch, "codex-session-process");

    let both = tokio::time::timeout(Duration::from_secs(30), async {
        loop {
            let published = published_provider_admission(&orch).await.unwrap();
            if ["req-1", "req-2"].into_iter().all(|id| {
                published
                    .snapshot
                    .records
                    .iter()
                    .any(|record| record.request_id == id && record.state == Some(Active))
            }) {
                break published;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("both ordinary launches must reach the published cache as active");

    assert_eq!(scripted.servers_started(), 1);
    let first = orch.process_state.pooled_attachment("run-1").unwrap();
    let second = orch.process_state.pooled_attachment("run-2").unwrap();
    assert!(first.is_current() && second.is_current());
    assert_ne!(first.identity().thread_id, second.identity().thread_id);
    let server = first.server();
    assert_eq!(second.identity().server_id, server.id());
    let concrete = concrete_key(&key, server.id());
    let claims = orch
        .db
        .local
        .query_all(
            "SELECT json_extract(claim_json, '$.serverInstanceKey')
               FROM runtime_admission_requests
              WHERE request_id IN ('req-1', 'req-2') AND state = 'active'",
            (),
            |row| cairn_db::storage::RowExt::text(row, 0),
        )
        .await
        .unwrap();
    assert_eq!(claims, [concrete.as_str(), concrete.as_str()]);

    let [shared] = both.snapshot.codex_servers.as_slice() else {
        panic!("two ordinary sessions must publish exactly one server");
    };
    assert_eq!(shared.server_id, server.id());
    assert_eq!((shared.sessions, shared.live_threads), (2, 2));
    for (request_id, session_id) in [("req-1", "session-1"), ("req-2", "session-2")] {
        let record = both
            .snapshot
            .records
            .iter()
            .find(|record| record.request_id == request_id)
            .unwrap();
        assert_eq!(record.session_id.as_deref(), Some(session_id));
        assert_eq!(
            record
                .effective_claim
                .as_ref()
                .unwrap()
                .server_instance_key
                .as_deref(),
            Some(concrete.as_str())
        );
    }

    orch.provider_admission_cache
        .settle(PROVIDER_ADMISSION_KEY)
        .await;
    let db_changes = orch.db.local.subscribe_provider_admission_changes();
    first.release();
    assert!(server.settle_releases(Duration::from_secs(5)));
    assert!(!first.is_current());
    assert!(second.is_current());
    assert!(requests.lock().unwrap().iter().any(|request| {
        request["method"] == "thread/unsubscribe"
            && request["params"]["threadId"] == first.identity().thread_id
    }));

    let remaining = tokio::time::timeout(Duration::from_secs(3), async {
        loop {
            let published = published_provider_admission(&orch).await.unwrap();
            if published.snapshot.codex_servers.iter().any(|row| {
                row.sessions == 1 && row.live_threads == 1 && row.release_uncertain_count == 0
            }) {
                break published;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("release must refresh the published cache without waiting for the authority poll");
    assert!(
        !db_changes.has_changed().unwrap(),
        "release did not depend on a database admission signal"
    );
    assert_ne!(remaining.snapshot.revision, both.snapshot.revision);
    let [remaining] = remaining.snapshot.codex_servers.as_slice() else {
        panic!("releasing one thread must leave exactly one server");
    };
    assert_eq!(remaining.server_id, shared.server_id);
    assert_eq!(remaining.started_at_unix_ms, shared.started_at_unix_ms);
    assert_eq!(remaining.idle_since_unix_ms, None);
    assert!(!remaining.closed && !remaining.retiring);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_hundred_admitted_launches_fill_two_shards_charged_two_units() {
    let (orch, _requests, scripted) = pooled_fixture().await;
    scripted
        .unique_threads
        .store(true, std::sync::atomic::Ordering::SeqCst);
    orch.run_bearers.mark_callback_socket_live();
    orch.update_settings(cairn_core::models::UpdateSettings {
        private_dedicated_process_capacity: Some(2),
        ..Default::default()
    })
    .unwrap();
    let key = CodexBackend
        .ordinary_placement(&orch, None, PromptAllowed)
        .unwrap()
        .and_then(|placement| placement.server_instance_key)
        .expect("the fixture's identity pools");
    const LAUNCHES: u32 = 100;
    for n in 1..=LAUNCHES {
        enqueue_numbered_pooled_launch(&orch, &key, n).await;
    }
    orch.mark_startup_recovery_ready();
    let began = std::time::Instant::now();
    cairn_core::execution::jobs::promote_private_lane(&orch, "codex-session-process");
    let attached = |orch: &Orchestrator| {
        (1..=LAUNCHES)
            .filter_map(|n| orch.process_state.pooled_attachment(&format!("run-{n}")))
            .map(|attachment| attachment.identity().server_id.clone())
            .collect::<Vec<_>>()
    };
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(120);
    let active = |orch: &Orchestrator| {
        let db = orch.db.local.clone();
        async move {
            db.query_opt_i64(
                "SELECT COUNT(*) FROM runtime_admission_requests
                      WHERE request_id LIKE 'req-%' AND state = 'active'",
                (),
            )
            .await
            .unwrap()
            .unwrap_or(0)
        }
    };
    while (attached(&orch).len() < LAUNCHES as usize || active(&orch).await < i64::from(LAUNCHES))
        && std::time::Instant::now() < deadline
    {
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
    }
    let elapsed = began.elapsed();
    let states = orch
        .db
        .local
        .query_all(
            "SELECT state || ':' || COALESCE(failure_detail, '') FROM runtime_admission_requests
                  WHERE request_id LIKE 'req-%' GROUP BY state, failure_detail",
            (),
            |row| cairn_db::storage::RowExt::text(row, 0),
        )
        .await
        .unwrap();
    let servers = attached(&orch);
    assert_eq!(
        servers.len(),
        LAUNCHES as usize,
        "every launch attached; admission rows {states:?}"
    );
    let split = |keys: Vec<String>| {
        let mut per: BTreeMap<String, usize> = BTreeMap::new();
        for key in keys {
            *per.entry(key).or_default() += 1;
        }
        let mut counts: Vec<usize> = per.values().copied().collect();
        counts.sort_unstable();
        (per, counts)
    };
    let (by_server, counts) = split(servers);
    assert_eq!(counts, [36, 64], "attachments per server");
    assert_eq!(scripted.servers_started(), 2);
    let claims = orch
            .db
            .local
            .query_all(
                "SELECT COALESCE(json_extract(claim_json, '$.serverInstanceKey'), '')
                   FROM runtime_admission_requests WHERE request_id LIKE 'req-%' AND state = 'active'",
                (),
                |row| cairn_db::storage::RowExt::text(row, 0),
            )
            .await
            .unwrap();
    let (by_claim, claim_counts) = split(claims);
    assert_eq!(claim_counts, [36, 64], "concrete active claims per server");
    for (server, count) in &by_server {
        assert_eq!(
            by_claim.get(&cairn_core::internal::backends::codex::pool::concrete_key(
                &key, server
            )),
            Some(count),
            "each claim names the server its thread is on"
        );
    }
    cairn_core_base::storage::enqueue_admission_request(
        &orch.db.local,
        cairn_core_base::storage::NewAdmissionRequest {
            request_id: "dedicated".into(),
            workspace_key: "private-runtime".into(),
            resource_lane: "codex-session-process".into(),
            launch_key: "dedicated".into(),
            resource_claim: cairn_core_base::storage::RuntimeResourceClaim {
                resident_process_units: 1,
                server_instance_key: None,
                logical_stream_units: 1,
                estimated_memory_bytes: None,
                requires_network: false,
            },
            urgent: false,
            now: 1,
        },
    )
    .await
    .unwrap();
    let decision = cairn_core_base::storage::lease_next_admission_within(
        &orch.db.local,
        "private-runtime",
        "codex-session-process",
        "runner",
        10,
        300,
        cairn_core_base::storage::RuntimeResourceCapacity {
            resident_process_units: 2,
            logical_stream_units: u32::MAX,
        },
        None,
        None,
        cairn_core_base::storage::MemoryPriority::Interactive,
        None,
        None,
        None,
    )
    .await
    .unwrap();
    assert!(
        matches!(
            decision,
            cairn_core_base::storage::LeaseDecision::Blocked {
                shortfall: cairn_core_base::storage::LaneShortfall::Units { active: 2, .. },
                ..
            }
        ),
        "two servers, two units: {decision:?}"
    );
    println!(
            "codex pool admission stress: {LAUNCHES} launches promoted, leased, pinned and attached in {elapsed:?}; per server {counts:?}"
        );
}

#[tokio::test(flavor = "multi_thread")]
async fn a_hundred_sessions_on_one_key_fill_two_shards_charged_two_units() {
    let (orch, _requests, scripted) = pooled_fixture().await;
    orch.run_bearers.mark_callback_socket_live();
    let auth = pinned_auth(&orch).await;
    let held = {
        let orch = orch.clone();
        tokio::task::spawn_blocking(move || {
            (0..100)
                .map(|_| {
                    let began = std::time::Instant::now();
                    let (server, ticket, _) =
                        acquire_shard(&orch, &auth, None, PromptAllowed).unwrap();
                    (server.id().to_string(), ticket, began.elapsed())
                })
                .collect::<Vec<_>>()
        })
        .await
        .unwrap()
    };
    let mut per_server: BTreeMap<String, usize> = BTreeMap::new();
    for (server, _, _) in &held {
        *per_server.entry(server.clone()).or_default() += 1;
    }
    let mut counts: Vec<usize> = per_server.values().copied().collect();
    counts.sort_unstable();
    assert_eq!(counts, [36, 64]);
    assert_eq!(scripted.servers_started(), 2);
    let open = orch
            .db
            .local
            .query_opt_i64(
                "SELECT COUNT(*) FROM codex_pool_servers WHERE exited_at IS NULL AND resource_lane = 'codex-session-process'",
                (),
            )
            .await
            .unwrap()
            .unwrap_or(0);
    assert_eq!(open, 2);

    cairn_core_base::storage::enqueue_admission_request(
        &orch.db.local,
        cairn_core_base::storage::NewAdmissionRequest {
            request_id: "dedicated".into(),
            workspace_key: "w".into(),
            resource_lane: "codex-session-process".into(),
            launch_key: "dedicated".into(),
            resource_claim: cairn_core_base::storage::RuntimeResourceClaim {
                resident_process_units: 1,
                server_instance_key: None,
                logical_stream_units: 1,
                estimated_memory_bytes: None,
                requires_network: false,
            },
            urgent: false,
            now: 1,
        },
    )
    .await
    .unwrap();
    let lease = |units: u32| {
        let db = orch.db.local.clone();
        async move {
            cairn_core_base::storage::lease_next_admission_within(
                &db,
                "w",
                "codex-session-process",
                "runner",
                10,
                300,
                cairn_core_base::storage::RuntimeResourceCapacity {
                    resident_process_units: units,
                    logical_stream_units: u32::MAX,
                },
                None,
                None,
                cairn_core_base::storage::MemoryPriority::Interactive,
                None,
                None,
                None,
            )
            .await
            .unwrap()
        }
    };
    assert!(matches!(
        lease(2).await,
        cairn_core_base::storage::LeaseDecision::Blocked {
            shortfall: cairn_core_base::storage::LaneShortfall::Units { active: 2, .. },
            ..
        }
    ));
    assert!(matches!(
        lease(3).await,
        cairn_core_base::storage::LeaseDecision::Leased(_)
    ));

    let mut timings: Vec<u128> = held.iter().map(|(_, _, took)| took.as_micros()).collect();
    timings.sort_unstable();
    println!(
            "codex pool stress: 100 slots on one key; per-slot micros min {} p50 {} p90 {} max {}; shards {counts:?}",
            timings[0], timings[50], timings[90], timings[99]
        );
}

mod pool_admission;

mod pool_rollout;

mod sign_in_wait;

async fn install_replacement(
    db: &cairn_core_base::storage::LocalDb,
    id: &str,
    run: &str,
    continuation: &cairn_core::execution::jobs::replacement::ReplacementContinuation,
) {
    db.execute(
        "INSERT INTO message_replacements (id, job_id, idempotency_key, request_payload,
                 expected_history_revision, send_generation, target_delivery_id, target_revision,
                 captured_turn_id, old_session_id, replacement_payload, cut_event_id,
                 cut_item_ordinal, continuation, stage, new_session_id, new_turn_id, new_run_id,
                 replacement_event_id, installed_revision, created_at)
             VALUES (?1, 'job', ?1, '{}', 0, 0, 'delivery-b', 0, 'old-turn', 'session-prior',
                 '{\"text\":\"fixed\"}', 'cut', 0, ?2, 'installed', ?1, 'turn-' || ?1, ?3,
                 'event-' || ?1, (SELECT COUNT(*) + 1 FROM message_replacements), 1)",
        (
            id.to_string(),
            serde_json::to_string(continuation).unwrap(),
            run.to_string(),
        ),
    )
    .await
    .unwrap();
}

#[tokio::test(flavor = "multi_thread")]
async fn a_prepared_native_start_resumes_once_and_every_other_start_is_seeded_fresh() {
    use cairn_core::execution::jobs::replacement::ReplacementContinuation;
    use cairn_core::internal::backends::{backend_for_name, launch};
    use cairn_db::storage::RowExt;
    use cairn_models::wire::MessageContent;
    use serde_json::{json, Value};

    const REPLACED: &str = "REPLACED-B";
    const CORRECTED: &str = "CORRECTED-C";
    const SEED: &str = "SAFE PREFIX KEEP-A";

    let requests: Requests = Arc::default();
    let mut orch = cairn_core::internal::orchestrator::models::testing::seeded_orchestrator().await;
    orch.turn_end_tails.set_inline(true);
    let runtime = cairn_core::internal::orchestrator::models::ModelRuntime {
        codex: Arc::new(ScriptedAppServer::new(requests.clone())),
        host: Arc::new(ScriptedHost),
        ..orch.models_runtime().clone()
    };
    orch.set_models_runtime_for_test(runtime);
    let db = orch.db.local.clone();
    db.execute_script(
            "INSERT INTO projects(id, workspace_id, name, key, repo_path, created_at, updated_at)
                 VALUES ('project-coverage', 'default', 'Coverage', 'COVERAGE', '/tmp', 1, 1);
             INSERT INTO jobs(id, project_id, node_name, uri_segment, status, created_at, updated_at)
                 VALUES ('job', 'project-coverage', 'builder', 'builder', 'running', 1, 1);
             INSERT INTO runs(id, project_id, job_id, status, session_id, created_at, updated_at)
                 VALUES ('run-prior', 'project-coverage', 'job', 'starting', 'session-prior', 1, 1),
                        ('run-next', 'project-coverage', 'job', 'starting', 'session-next', 1, 1),
                        ('run-restarted', 'project-coverage', 'job', 'starting', 'session-restarted', 1, 1);
             INSERT INTO turns(id, session_id, run_id, job_id, sequence, state, start_reason,
                     created_at, started_at, updated_at)
                 VALUES ('turn-op-native', 'session-next', 'run-next', 'job', 2, 'pending',
                         'correction', 1, 1, 1),
                        ('turn-op-restarted', 'session-restarted', 'run-restarted', 'job', 2,
                         'pending', 'correction', 1, 1, 1);",
        )
        .await
        .unwrap();

    // WHY: these launches never attach a turn, so their readers must stay behind the launch lock.
    let launch_lock = orch.job_launch_lock("job");
    let (_launching, launched) = crossbeam_channel::bounded::<()>(0);
    let (locked, is_locked) = crossbeam_channel::bounded(1);
    std::thread::spawn(move || {
        let _guard = launch_lock.lock().unwrap();
        locked.send(()).unwrap();
        let _ = launched.recv();
    });
    is_locked.recv().unwrap();

    cairn_core::internal::orchestrator::models::testing::seed_launch_credentials(&orch);
    let start = |run: &str, session: &str, text: &str| {
        let mut config = cairn_core::internal::orchestrator::models::testing::credentialed_config(
            &orch,
            run,
            session,
            "gpt-coverage",
            false,
        );
        config.session_start = SessionStart::Resume {
            session_id: session.to_string(),
            backend_id: "thread-s".to_string(),
        };
        config.prompt = text.to_string();
        config.message_content = MessageContent::text(text);
        let orch = orch.clone();
        async move {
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
    };
    let sent_from = |from: usize| requests.lock().unwrap()[from..].to_vec();
    let methods = |sent: &[Value]| {
        sent.iter()
            .map(|request| request["method"].as_str().unwrap().to_string())
            .collect::<Vec<_>>()
    };
    let input = |text: &str| {
        cairn_models::wire::codex_app_server::build_codex_input(&MessageContent::text(text))
            .unwrap()
    };
    let assert_seeded = |sent: &Value| {
        let text = sent[0]["text"].as_str().unwrap();
        assert!(
            text.starts_with(cairn_models::interface::session::RELAYED_LABEL),
            "{text}"
        );
        let seed = text.find(SEED).unwrap();
        assert!(
            text[seed..].contains(&format!("\">\n{CORRECTED}\n</operator-message")),
            "his correction is quoted behind the seed: {text}"
        );
    };
    let token = |id: &str| {
        let (db, id) = (db.clone(), id.to_string());
        async move {
            db.query_opt(
                "SELECT native_start_token FROM message_replacements WHERE id = ?1",
                (id,),
                |row| row.opt_text(0),
            )
            .await
            .unwrap()
            .flatten()
        }
    };
    let rows = |turn: &str, event_type: &str| {
        let (db, turn, event_type) = (db.clone(), turn.to_string(), event_type.to_string());
        async move {
            db.query_opt_i64(
                "SELECT COUNT(*) FROM events WHERE turn_id = ?1 AND event_type = ?2",
                (turn, event_type),
            )
            .await
            .unwrap()
            .unwrap_or(0)
        }
    };

    start("run-prior", "session-prior", REPLACED).await.unwrap();
    let delivered = requests.lock().unwrap().len();
    assert_eq!(
        methods(&sent_from(0)),
        ["thread/resume", "mcpServerStatus/list", "turn/start"]
    );

    let thread = cairn_core::internal::backends::stdin::prepare_rewind(
        &orch.process_state,
        "run-prior",
        &codex_rewind("turn-1"),
    )
    .unwrap();
    assert_eq!(thread, "thread-s");
    let prepared = sent_from(delivered);
    assert_eq!(
        methods(&prepared),
        ["turn/interrupt", "thread/read", "thread/revert"]
    );
    assert_eq!(
        prepared[2]["params"],
        json!({"threadId": "thread-s", "beforeTurnId": "turn-1"})
    );

    let boot = orch.boot_at;
    let native = |prepared_boot: i64| ReplacementContinuation::Native {
        conversation_id: thread.clone(),
        fallback_seed: SEED.to_string(),
        prepared_boot,
    };
    install_replacement(&db, "op-native", "run-next", &native(boot)).await;
    install_replacement(&db, "op-restarted", "run-restarted", &native(boot - 1)).await;

    db.execute("UPDATE runs SET started_at = 1 WHERE id = 'run-next'", ())
        .await
        .unwrap();
    let before = requests.lock().unwrap().len();
    let launch_began_at = chrono::Utc::now().timestamp();
    start("run-next", "session-next", CORRECTED).await.unwrap();
    let started_at = db
        .query_opt_i64("SELECT started_at FROM runs WHERE id = 'run-next'", ())
        .await
        .unwrap()
        .unwrap();
    assert!((launch_began_at..=chrono::Utc::now().timestamp()).contains(&started_at));
    let first = sent_from(before);
    assert_eq!(
        methods(&first),
        ["thread/resume", "mcpServerStatus/list", "turn/start"]
    );
    assert_eq!(first[0]["params"]["threadId"], "thread-s");
    assert_eq!(first[2]["params"]["input"], input(CORRECTED));
    assert_eq!(token("op-native").await, Some(format!("{boot}:run-next")));
    assert_eq!(rows("turn-op-native", "system:session_boundary").await, 1);
    assert_eq!(rows("turn-op-native", "user:seed").await, 0);

    db.execute("UPDATE runs SET started_at = 1 WHERE id = 'run-next'", ())
        .await
        .unwrap();
    let before = requests.lock().unwrap().len();
    start("run-next", "session-next", CORRECTED).await.unwrap();
    assert_eq!(
        db.query_opt_i64("SELECT started_at FROM runs WHERE id = 'run-next'", ())
            .await
            .unwrap(),
        Some(1)
    );
    let retried = sent_from(before);
    assert_eq!(
        methods(&retried),
        ["thread/start", "mcpServerStatus/list", "turn/start"]
    );
    assert_seeded(&retried[2]["params"]["input"]);
    assert_eq!(token("op-native").await, Some(format!("{boot}:run-next")));
    assert_eq!(rows("turn-op-native", "system:session_boundary").await, 2);
    assert_eq!(rows("turn-op-native", "user:seed").await, 1);

    let before = requests.lock().unwrap().len();
    start("run-restarted", "session-restarted", CORRECTED)
        .await
        .unwrap();
    let restarted = sent_from(before);
    assert_eq!(
        methods(&restarted),
        ["thread/start", "mcpServerStatus/list", "turn/start"]
    );
    assert_seeded(&restarted[2]["params"]["input"]);
    assert_eq!(token("op-restarted").await, None);
    assert_eq!(
        rows("turn-op-restarted", "system:session_boundary").await,
        1
    );
    assert_eq!(rows("turn-op-restarted", "user:seed").await, 1);

    let after_edit = sent_from(delivered);
    assert!(!methods(&after_edit).iter().any(|m| m == "thread/fork"));
    let turns: Vec<String> = after_edit
        .iter()
        .filter(|request| request["method"] == "turn/start")
        .map(|request| request["params"].to_string())
        .collect();
    assert_eq!(turns.len(), 3);
    for turn in &turns {
        assert_eq!(turn.matches(CORRECTED).count(), 1, "{turn}");
        assert_eq!(turn.matches(REPLACED).count(), 0, "{turn}");
    }
    assert_eq!(turns.iter().filter(|turn| turn.contains(SEED)).count(), 2);
}
