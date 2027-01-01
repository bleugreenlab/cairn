use cairn_core::internal::backends::codex::runtime::testing::*;
use cairn_core::internal::backends::codex::runtime::*;
use cairn_core::internal::backends::codex::{CodexBackend, FakeRefusal};
use cairn_core::internal::orchestrator::{lifecycle::CodexTurnContext, Orchestrator};
use cairn_core_base::storage::{LocalDb, RowExt};
use cairn_models::codex::{app_server::AppServerClient, tokens::CodexAuthState};
use cairn_models::wire::codex_app_server::{
    Notification, AUTH_TOKENS_REFRESH_METHOD, SUPPORTED_SERVER_REQUESTS,
};
use cairn_session::agent_process::completion::{
    SessionTurnCompletion, SessionTurnOutcome, TurnFailureDisposition,
};
use cairn_session::backends::codex::runtime::{
    CodexHost, GoalTurnAdmission, GoalTurnFence, IgnoredStart, ProviderTurnStart, RefusedHandoff,
};
use serde_json::Value;
use std::sync::{Arc, Mutex};
// WHY: The real router and reader must be exercised together to cover notification ownership.
#[tokio::test(flavor = "multi_thread")]
async fn same_thread_retired_output_cannot_become_corrected_output() {
    use cairn_models::codex::thread_router::{Scoped, ThreadRouter};

    let (db, orch) = persistent_codex_turn("codex-same-thread-output", "").await;
    orch.turn_end_tails.set_inline(true);
    let client = Arc::new(AppServerClient::for_test_scripted(
        vec![],
        Arc::new(Mutex::new(Vec::new())),
    ));
    let router = ThreadRouter::new(client.clone(), |_, _| Scoped::Passed);
    let (old_reader, old_owner) = router.route("native-thread").unwrap();
    assert!(
        router.route("native-thread").is_err(),
        "a live route is never replaced"
    );
    assert!(router.deregister("native-thread", old_owner));
    let (corrected_reader, _) = router.route("native-thread").unwrap();
    assert!(old_reader.recv().is_err(), "the old reader's route is gone");
    let item = |turn: &str, text: &str| {
        json!({
            "method": "item/completed",
            "params": {"threadId": "native-thread", "turnId": turn,
                "item": {"id": text, "type": "agentMessage", "text": text}}
        })
    };
    router.deliver(json!({"method":"turn/started", "params":{
        "threadId":"native-thread", "turn":{"id":"p1"}
    }}));
    router.deliver(json!({"method":"turn/started", "params":{
        "threadId":"native-thread", "turn":{"id":"abandoned-provider-turn"}
    }}));
    router.deliver(item("abandoned-provider-turn", "ABANDONED_OUTPUT"));
    let mut anonymous = item("p1", "ABANDONED_ANONYMOUS");
    anonymous["params"]
        .as_object_mut()
        .unwrap()
        .remove("turnId");
    router.deliver(anonymous);
    router.deliver(item("p1", "CORRECTED_OUTPUT"));
    router.close();
    CodexBackend::reader_thread_app_server(
        &orch,
        &orch.services.emitter,
        "r",
        Some("s".into()),
        corrected_reader,
        client,
        Arc::new(Mutex::new(Some("p1".into()))),
        None,
        "codex".into(),
        db.clone(),
        None,
    );
    assert_eq!(
        db.query_opt_i64(
            "SELECT COUNT(*) FROM events WHERE run_id='r' AND turn_id='t'
             AND event_type='assistant' AND data LIKE '%CORRECTED_OUTPUT%'",
            ()
        )
        .await
        .unwrap(),
        Some(1),
        "matching corrected output must survive"
    );
    assert_eq!(
        db.query_opt_i64(
            "SELECT COUNT(*) FROM events WHERE event_type='assistant'
             AND data LIKE '%ABANDONED_%'",
            ()
        )
        .await
        .unwrap(),
        Some(0),
        "old same-thread item must not prove corrected input consumption"
    );
}

#[test]
fn every_supported_server_request_routes_to_a_real_handler() {
    for method in SUPPORTED_SERVER_REQUESTS {
        if *method == AUTH_TOKENS_REFRESH_METHOD {
            let msg = json!({"id": 7, "method": method, "params": {}});
            assert!(
                matches!(
                    Notification::parse(&msg),
                    Notification::AuthTokensRefreshRequest { .. }
                ),
                "{method} must reach the session runtime's token handler"
            );
            continue;
        }
        assert!(
            !matches!(
                route_server_request(method),
                ServerRequestRoute::Unsupported(_)
            ),
            "{method} is listed as supported but is declined with -32601"
        );
    }
}
#[test]
fn unlisted_server_requests_are_refused_as_unsupported() {
    for method in [
        "item/tool/call",
        "tool/requestUserInput",
        "brand/new/request",
    ] {
        assert!(!SUPPORTED_SERVER_REQUESTS.contains(&method));
        assert!(matches!(
            route_server_request(method),
            ServerRequestRoute::Unsupported(_)
        ));
    }
}
use cairn_core::internal::agent_process::process::RunHandle;
use cairn_core::internal::orchestrator::OrchestratorBuilder;
use cairn_core_base::db::DbState;
use cairn_core_base::services::testing::TestServicesBuilder;
use cairn_core_base::storage::SearchIndex;
use serde_json::json;
#[tokio::test(flavor = "multi_thread")]
async fn terminal_notifications_flush_buffered_text_before_the_result_and_turn_transition() {
    for (terminal, settled) in [
        (
            json!({"method":"turn/completed","params":{"turn":{"id":"p1","status":"completed"}}}),
            "complete",
        ),
        (
            json!({"method":"turn/aborted","params":{"turnId":"p1","reason":"interrupted"}}),
            "interrupted",
        ),
    ] {
        let db =
            Arc::new(cairn_core_base::storage::migrated_test_db("completion-stream-order").await);
        db.execute_script(
                "INSERT INTO workspaces(id,name,created_at,updated_at) VALUES('w','W',1,1);
                 INSERT INTO projects(id,workspace_id,name,key,repo_path,created_at,updated_at) VALUES('p','w','P','p','/tmp/p',1,1);
                 INSERT INTO jobs(id,project_id,status,node_name,created_at,updated_at) VALUES('j','p','running','builder',1,1);
                 INSERT INTO sessions(id,job_id,backend,backend_id,status,sequence,created_at,updated_at) VALUES('s','j','codex','native-thread','open',1,1,1);
                 INSERT INTO runs(id,project_id,job_id,status,session_id,created_at,updated_at) VALUES('r','p','j','live','s',1,1);
                 INSERT INTO turns(id,session_id,run_id,job_id,sequence,state,start_reason,created_at,updated_at) VALUES('t','s','r','j',1,'running','initial',1,1);
                 UPDATE jobs SET current_turn_id='t',current_session_id='s' WHERE id='j';",
            ).await.unwrap();
        let orch = scripted_test_orchestrator(db.clone());
        orch.turn_end_tails.set_inline(true);
        let mut handle = RunHandle::new(
            Arc::new(Mutex::new(None)),
            Arc::new(Mutex::new(Some(
                cairn_models::session::claude::ClaudeControl::boxed(Box::new(Vec::<u8>::new())),
            ))),
            Some("s".into()),
            Some("j".into()),
        );
        handle.begin_turn("t");
        orch.process_state
            .processes
            .lock()
            .unwrap()
            .register("r".into(), handle);
        orch.process_state.set_current_turn_id("r", Some("t"));
        let client = Arc::new(AppServerClient::for_test_scripted(
            vec![],
            Arc::new(Mutex::new(Vec::new())),
        ));
        let (tx, rx) = crossbeam_channel::unbounded();
        tx.send(json!({"method":"item/agentMessage/delta","params":{"turnId":"p1","delta":"buffered tail"}})).unwrap();
        tx.send(terminal).unwrap();
        drop(tx);
        CodexBackend::reader_thread_app_server(
            &orch,
            &orch.services.emitter,
            "r",
            Some("s".into()),
            rx,
            client,
            Arc::new(Mutex::new(Some("p1".into()))),
            None,
            "codex".into(),
            db.clone(),
            None,
        );
        let content = db
            .query_opt_text("SELECT data FROM events WHERE event_type='assistant'", ())
            .await
            .unwrap()
            .unwrap();
        assert!(content.contains("buffered tail"));
        assert_eq!(
            db.query_opt_text(
                "SELECT turn_id FROM events WHERE event_type='assistant'",
                ()
            )
            .await
            .unwrap()
            .as_deref(),
            Some("t")
        );
        assert_eq!(
            db.query_opt_text("SELECT state FROM turns WHERE id='t'", ())
                .await
                .unwrap()
                .as_deref(),
            Some(settled)
        );
        assert_eq!(db.query_opt(
                "SELECT COUNT(*) FROM events assistant JOIN events result ON assistant.run_id=result.run_id WHERE assistant.event_type='assistant' AND result.event_type='result:success' AND assistant.sequence > result.sequence",
                (), |row| row.i64(0),
            ).await.unwrap(), Some(0));
    }
}
fn refusing_orchestrator(db: Arc<LocalDb>) -> (Orchestrator, Arc<Mutex<CodexAuthState>>) {
    let root = tempfile::tempdir().unwrap().keep();
    let state = Arc::new(DbState::new(
        db,
        Arc::new(SearchIndex::open_or_create(root.join("search.db")).unwrap()),
    ));
    let orch = OrchestratorBuilder::new(
        state,
        Arc::new(TestServicesBuilder::new().build()),
        root,
        cairn_core::surface_testing::surface_ports(),
    )
    .subscriptions(Arc::new(
        cairn_models::subscription::testing::RenewingCodex::refusing(),
    ))
    .build();
    orch.turn_end_tails.set_inline(true);
    let auth = CodexAuthState::new(
        &orch,
        "acct-cairn".to_string(),
        cairn_models::codex::tokens::CodexSessionLogin {
            slot: cairn_models::subscription::testing::codex_slot(1, 1),
            id_token: "id-1".to_string(),
            access_token: "at-1".to_string(),
            chatgpt_account_id: "chatgpt-1".to_string(),
        },
    );
    (orch, Arc::new(Mutex::new(auth)))
}
#[tokio::test(flavor = "multi_thread")]
async fn a_turn_failing_after_a_refused_token_request_reports_the_refusal() {
    let db =
        Arc::new(cairn_core_base::storage::migrated_test_db("codex-refused-token-request").await);
    db.execute_script(
            "INSERT INTO workspaces(id,name,created_at,updated_at) VALUES('w','W',1,1);
             INSERT INTO projects(id,workspace_id,name,key,repo_path,created_at,updated_at) VALUES('p','w','P','p','/tmp/p',1,1);
             INSERT INTO jobs(id,project_id,status,node_name,created_at,updated_at) VALUES('jp','p','running','builder',1,1);
             INSERT INTO jobs(id,project_id,status,node_name,parent_job_id,created_at,updated_at) VALUES('j','p','running','review','jp',1,1);
             INSERT INTO sessions(id,job_id,backend,backend_id,status,sequence,created_at,updated_at) VALUES('s','j','codex','native-thread','open',1,1,1);
             INSERT INTO runs(id,project_id,job_id,status,session_id,created_at,updated_at) VALUES('r','p','j','live','s',1,1);
             INSERT INTO turns(id,session_id,run_id,job_id,sequence,state,start_reason,created_at,updated_at) VALUES('t','s','r','j',1,'running','initial',1,1);
             UPDATE jobs SET current_turn_id='t',current_session_id='s' WHERE id='j';",
        )
        .await
        .unwrap();
    let (orch, auth) = refusing_orchestrator(db.clone());
    let mut handle = RunHandle::new(
        Arc::new(Mutex::new(None)),
        Arc::new(Mutex::new(Some(
            cairn_models::session::claude::ClaudeControl::boxed(Box::new(Vec::<u8>::new())),
        ))),
        Some("s".into()),
        Some("j".into()),
    );
    handle.begin_turn("t");
    orch.process_state
        .processes
        .lock()
        .unwrap()
        .register("r".into(), handle);
    orch.process_state.set_current_turn_id("r", Some("t"));
    let sent = Arc::new(Mutex::new(Vec::new()));
    let client = Arc::new(AppServerClient::for_test_scripted(vec![], sent.clone()));
    let (tx, rx) = crossbeam_channel::unbounded();
    tx.send(json!({"id": 41, "method": "account/chatgptAuthTokens/refresh", "params": {"reason": "unauthorized"}})).unwrap();
    tx.send(json!({"method": "error", "params": {
        "turnId": "p1",
        "error": {"message": "workspace routing discovery unauthorized (401)"},
        "willRetry": false,
    }}))
    .unwrap();
    drop(tx);

    CodexBackend::reader_thread_app_server(
        &orch,
        &orch.services.emitter,
        "r",
        Some("s".into()),
        rx,
        client,
        Arc::new(Mutex::new(Some("p1".into()))),
        Some(auth),
        "codex".into(),
        db.clone(),
        None,
    );

    let reply = sent.lock().unwrap()[0].clone();
    assert_eq!(reply["id"], 41);
    assert_eq!(
        reply["error"]["code"],
        cairn_models::codex::token_requests::TOKEN_REQUEST_REFUSED
    );
    let refusal = reply["error"]["message"].as_str().unwrap().to_string();
    assert!(refusal.contains("acct-cairn"), "{refusal}");

    let errors = db
            .read(|conn| {
                Box::pin(async move {
                    let mut rows = conn
                        .query(
                            "SELECT json_extract(data,'$.content') FROM events WHERE event_type='system:error' ORDER BY sequence",
                            (),
                        )
                        .await?;
                    let mut errors = Vec::new();
                    while let Some(row) = rows.next().await? {
                        errors.push(row.text(0)?);
                    }
                    Ok(errors)
                })
            })
            .await
            .unwrap();
    assert!(
        errors
            .iter()
            .any(|error| error.contains("workspace routing discovery unauthorized")),
        "Codex's own error is kept: {errors:?}"
    );
    assert!(
        errors.iter().all(|error| !error.contains("at-1")),
        "{errors:?}"
    );

    let cause = db
        .query_opt_text("SELECT error_message FROM runs WHERE id='r'", ())
        .await
        .unwrap()
        .expect("the failed task run keeps its cause");
    assert!(!cause.contains("workspace routing discovery"), "{cause}");
    assert!(!cause.contains("at-1"), "{cause}");
    assert_eq!(
        db.query_opt_text("SELECT state FROM turns WHERE id='t'", ())
            .await
            .unwrap()
            .as_deref(),
        Some("failed")
    );
    assert_eq!(
        db.query_opt_text("SELECT exit_reason FROM runs WHERE id='r'", ())
            .await
            .unwrap()
            .as_deref(),
        Some("turn_failed")
    );
}
#[tokio::test(flavor = "multi_thread")]
async fn a_pool_remembers_the_token_request_it_refused() {
    let db = Arc::new(cairn_core_base::storage::migrated_test_db("codex-pool-refused-token").await);
    let (orch, auth) = refusing_orchestrator(db);
    let host = cairn_core::internal::backends::codex::pool::pool_host(&orch, Some(auth));
    let sent = Arc::new(Mutex::new(Vec::new()));
    let client = AppServerClient::for_test_scripted(vec![], sent.clone());
    assert_eq!(host.standing_token_refusal(), None);

    host.refresh_tokens(&client, &json!(7));

    sent.lock().unwrap()[0]["error"]["message"]
        .as_str()
        .unwrap()
        .to_string();
    host.standing_token_refusal().expect("the refusal stands");
}
#[tokio::test(flavor = "multi_thread")]
async fn a_provider_turn_against_an_unstarted_launch_turn_is_refused_and_says_why() {
    for (bound_run, expected, blameless) in [
            (
                "NULL",
                "Codex provider turn conflicts with active Cairn turn t: run disagrees (turn: none, launch: r)",
                ["session disagrees", "job disagrees", "neither running"],
            ),
            (
                "'r'",
                "Codex provider turn conflicts with active Cairn turn t: turn is pending, neither running nor terminal",
                ["session disagrees", "job disagrees", "run disagrees"],
            ),
        ] {
            let db = Arc::new(cairn_core_base::storage::migrated_test_db("codex-unstarted-launch-turn").await);
            db.execute_script(format!(
                "INSERT INTO workspaces(id,name,created_at,updated_at) VALUES('w','W',1,1);
                 INSERT INTO projects(id,workspace_id,name,key,repo_path,created_at,updated_at) VALUES('p','w','P','p','/tmp/p',1,1);
                 INSERT INTO jobs(id,project_id,status,node_name,created_at,updated_at) VALUES('j','p','running','Review',1,1);
                 INSERT INTO sessions(id,job_id,backend,status,sequence,created_at,updated_at) VALUES('s','j','codex','open',1,1,1);
                 INSERT INTO runs(id,project_id,job_id,status,session_id,start_mode,created_at,updated_at) VALUES('r','p','j','live','s','fresh',1,1);
                 INSERT INTO turns(id,session_id,run_id,job_id,sequence,state,start_reason,created_at,updated_at) VALUES('t','s',{bound_run},'j',1,'pending','initial',1,1);
                 UPDATE jobs SET current_turn_id='t',current_session_id='s' WHERE id='j';"
            ))
            .await
            .unwrap();
            let orch = scripted_test_orchestrator(db.clone());
            orch.turn_end_tails.set_inline(true);
            orch.process_state
                .register_process("r".into(), RunHandle::test_handle(Some("s"), Some("j")))
                .unwrap();
            orch.process_state.set_current_turn_id("r", Some("t"));
            let (tx, rx) = crossbeam_channel::unbounded();
            tx.send(json!({"method":"turn/started","params":{"turn":{"id":"p1"}}}))
                .unwrap();
            drop(tx);

            CodexBackend::reader_thread_app_server(
                &orch,
                &orch.services.emitter,
                "r",
                Some("s".into()),
                rx,
                Arc::new(AppServerClient::for_test_scripted(
                    vec![],
                    Arc::new(Mutex::new(Vec::new())),
                )),
                Arc::new(Mutex::new(None)),
                None,
                "codex".into(),
                db.clone(),
                None,
            );

            let error = db
                .query_opt_text(
                    "SELECT json_extract(data,'$.content') FROM events WHERE event_type='system:error'",
                    (),
                )
                .await
                .unwrap()
                .expect("the rejection is stored as the run's error");
            assert!(error.contains(expected), "{error}");
            for field in blameless {
                assert!(!error.contains(field), "{error}");
            }
            assert_eq!(
                db.query_opt_text("SELECT exit_reason FROM runs WHERE id='r'", ())
                    .await
                    .unwrap()
                    .as_deref(),
                Some(cairn_core::internal::orchestrator::lifecycle::WATCHDOG_ARM_FAILED_EXIT_REASON)
            );
            db.query_opt_text("SELECT error_message FROM runs WHERE id='r'", ())
                .await
                .unwrap()
                .expect("the refused run keeps its cause");
            assert_eq!(
                db.query_opt_i64(
                    "SELECT COUNT(*) FROM events WHERE event_type='system:codex_goal_turn_started'",
                    (),
                )
                .await
                .unwrap(),
                Some(0),
                "a refused turn binds nothing"
            );
        }
}
#[cfg(unix)]
#[tokio::test(flavor = "multi_thread")]
async fn notification_before_attachment_does_not_block_the_launch_response() {
    use cairn_platform::services::process::{ChildProcess, SpawnConfig};
    use std::io::{BufRead, BufReader, Write};
    use std::os::unix::net::UnixStream;

    struct PipeChild(Option<UnixStream>, Option<UnixStream>);
    impl ChildProcess for PipeChild {
        fn id(&self) -> u32 {
            0
        }
        fn take_stdout(&mut self) -> Option<Box<dyn BufRead + Send>> {
            self.0
                .take()
                .map(|pipe| Box::new(BufReader::new(pipe)) as _)
        }
        fn take_stderr(&mut self) -> Option<Box<dyn BufRead + Send>> {
            None
        }
        fn take_stdin(&mut self) -> Option<Box<dyn Write + Send>> {
            self.1.take().map(|pipe| Box::new(pipe) as _)
        }
        fn try_wait(&mut self) -> std::io::Result<Option<std::process::ExitStatus>> {
            Ok(None)
        }
        fn kill(&mut self) -> std::io::Result<()> {
            Ok(())
        }
    }

    let (db, orch) = persistent_codex_turn("codex-launch-response-order", "").await;
    orch.turn_end_tails.set_inline(true);
    db.execute_script(
        "UPDATE turns SET state='pending',started_at=NULL WHERE id='t';
             INSERT INTO events(id,run_id,turn_id,sequence,event_type,data,timestamp,created_at)
               VALUES('brief-t','r','t',1,'attention:briefing','{}',1,1);",
    )
    .await
    .unwrap();
    orch.process_state.transition_to_warm("r");
    let launch_lock = orch.job_launch_lock("j");
    let launch_guard = launch_lock.lock().unwrap();
    let (client_pipe, mut server_pipe) = UnixStream::pair().unwrap();
    let client_write = client_pipe.try_clone().unwrap();
    let client = Arc::new(
        AppServerClient::launch(
            |_| Ok(Box::new(PipeChild(Some(client_pipe), Some(client_write)))),
            SpawnConfig::new("test-codex"),
        )
        .unwrap(),
    );
    let notifications = client.notifications();
    let (contended_tx, contended_rx) = crossbeam_channel::bounded(1);
    let (admitted_tx, admitted_rx) = crossbeam_channel::bounded(1);
    let reader_orch = orch.clone();
    let reader_db = db.clone();
    let reader_client = client.clone();
    let provider_turn = Arc::new(Mutex::new(None));
    let reader_provider_turn = provider_turn.clone();
    let reader = std::thread::spawn(move || {
        let notification = notifications
            .recv_timeout(std::time::Duration::from_secs(5))
            .unwrap();
        assert_eq!(notification["method"], "turn/started");
        assert!(reader_orch.job_launch_lock("j").try_lock().is_err());
        contended_tx.send(()).unwrap();
        let (tx, rx) = crossbeam_channel::unbounded();
        tx.send(notification).unwrap();
        drop(tx);
        CodexBackend::reader_thread_app_server(
            &reader_orch,
            &reader_orch.services.emitter,
            "r",
            Some("s".into()),
            rx,
            reader_client,
            reader_provider_turn,
            None,
            "codex".into(),
            reader_db,
            None,
        );
        admitted_tx.send(()).unwrap();
    });
    let server = std::thread::spawn(move || {
        let mut request = String::new();
        BufReader::new(server_pipe.try_clone().unwrap())
            .read_line(&mut request)
            .unwrap();
        let request: Value = serde_json::from_str(&request).unwrap();
        assert_eq!(request["method"], "turn/start");
        writeln!(
            server_pipe,
            "{}",
            json!({
                "method":"turn/started", "params":{"turn":{"id":"provider-launch"}}
            })
        )
        .unwrap();
        contended_rx
            .recv_timeout(std::time::Duration::from_secs(5))
            .unwrap();
        writeln!(
            server_pipe,
            "{}",
            json!({
                "id":request["id"], "result":{"turn":{"id":"provider-launch"}}
            })
        )
        .unwrap();
    });
    let response = client
        .send_request_within(
            "turn/start",
            json!({"threadId":"native-thread"}),
            std::time::Instant::now() + std::time::Duration::from_secs(5),
        )
        .unwrap();
    assert_eq!(response["turn"]["id"], "provider-launch");
    assert!(admitted_rx.try_recv().is_err());
    cairn_core::execution::jobs::start_turn(&orch, "t", "r").unwrap();
    let identity = orch.process_state.capture_process_identity("r").unwrap();
    orch.process_state
        .begin_turn_if_identity(&identity, "t")
        .unwrap();
    drop(launch_guard);
    admitted_rx
        .recv_timeout(std::time::Duration::from_secs(5))
        .unwrap();
    assert_eq!(
        provider_turn.lock().unwrap().as_deref(),
        Some("provider-launch")
    );
    reader.join().unwrap();
    server.join().unwrap();
    assert_eq!(
        orch.process_state.get_current_turn_id("r").as_deref(),
        Some("t")
    );
    assert_eq!(
        db.query_opt_i64("SELECT COUNT(*) FROM turns WHERE job_id='j'", ())
            .await
            .unwrap(),
        Some(1)
    );
    assert_eq!(
        db.query_opt_i64(
            "SELECT COUNT(*) FROM events WHERE event_type='attention:briefing'",
            ()
        )
        .await
        .unwrap(),
        Some(1)
    );
    assert_eq!(
        db.query_opt_i64(
            "SELECT COUNT(*) FROM events WHERE event_type='system:codex_goal_turn_started'",
            ()
        )
        .await
        .unwrap(),
        Some(1)
    );
}
#[tokio::test(flavor = "multi_thread")]
async fn exhausted_capacity_distinguishes_unarmed_fallback_from_armed_hold() {
    for arm_hold in [false, true] {
        let (db, orch) = persistent_codex_turn(
            if arm_hold {
                "codex-capacity-armed"
            } else {
                "codex-capacity-unarmed"
            },
            "",
        )
        .await;
        orch.turn_end_tails.set_inline(true);
        db.execute_script(
                "INSERT INTO turns(id,session_id,job_id,sequence,state,start_reason,created_at,updated_at) VALUES('t0','s','j',-2,'interrupted','initial',0,0);
                 INSERT INTO turns(id,session_id,job_id,sequence,predecessor_id,state,start_reason,created_at,updated_at) VALUES('ta','s','j',-1,'t0','interrupted','retry',0,0);
                 INSERT INTO turns(id,session_id,job_id,sequence,predecessor_id,state,start_reason,created_at,updated_at) VALUES('tb','s','j',0,'ta','interrupted','retry',0,0);
                 UPDATE turns SET start_reason='retry', predecessor_id='tb' WHERE id='t';",
            )
            .await
            .unwrap();
        if !arm_hold {
            db.execute_script(
                "CREATE TRIGGER refuse_capacity_hold BEFORE INSERT ON provider_limit_holds
                     BEGIN SELECT RAISE(ABORT, 'capacity hold unavailable'); END;",
            )
            .await
            .unwrap();
        }
        let identity = orch.process_state.capture_process_identity("r").unwrap();
        let owner = orch
            .process_state
            .capture_turn_owner_for_identity(&identity)
            .unwrap();
        assert!(handle_selected_model_capacity_failure(
            &orch,
            &db,
            "r",
            Some("s"),
            &owner
        ));
        assert_eq!(
            turn_row(&db).await.as_deref(),
            Some(if arm_hold {
                "yielded/"
            } else {
                "interrupted/provider_failure"
            })
        );
        assert_eq!(
            db.query_opt_i64(
                "SELECT COUNT(*) FROM provider_limit_holds WHERE state='active'",
                ()
            )
            .await
            .unwrap(),
            Some(i64::from(arm_hold))
        );
        assert_eq!(
            text(&db, "SELECT status FROM runs WHERE id='r'")
                .await
                .as_deref(),
            Some("live")
        );
        assert_eq!(
            db.query_opt_i64("SELECT COUNT(*) FROM turns WHERE predecessor_id='t'", ())
                .await
                .unwrap(),
            Some(0),
            "neither outcome starts a fourth retry"
        );
        assert!(orch.process_state.begin_turn("r", "successor"));
        assert!(!handle_selected_model_capacity_failure(
            &orch,
            &db,
            "r",
            Some("s"),
            &owner
        ));
        assert_eq!(
            orch.process_state.get_current_turn_id("r").as_deref(),
            Some("successor")
        );
    }
}
#[tokio::test(flavor = "multi_thread")]
async fn stale_capacity_owner_cannot_settle_or_hold_a_successor() {
    let (db, orch) = persistent_codex_turn("codex-stale-capacity-owner", "").await;
    orch.turn_end_tails.set_inline(true);
    let identity = orch.process_state.capture_process_identity("r").unwrap();
    let owner = orch
        .process_state
        .capture_turn_owner_for_identity(&identity)
        .unwrap();
    let target = capacity_retry_target(&db, &owner).unwrap().unwrap();
    assert!(orch.process_state.begin_turn("r", "successor"));
    assert!(!handle_selected_model_capacity_failure(
        &orch,
        &db,
        "r",
        Some("s"),
        &owner
    ));
    assert!(!settle_capacity_failed_turn(
        &orch,
        &db,
        "r",
        "capacity_retry",
        &owner
    ));
    assert!(!settle_capacity_failed_turn(
        &orch,
        &db,
        "r",
        "turn_failed",
        &owner
    ));
    assert_eq!(
        hold_at_capacity(&orch, &db, "r", &target, &owner),
        CapacityHoldOutcome::StaleOwner
    );
    assert_eq!(
        orch.process_state.get_current_turn_id("r").as_deref(),
        Some("successor")
    );
    assert_eq!(
        text(&db, "SELECT state FROM turns WHERE id='t'")
            .await
            .as_deref(),
        Some("running")
    );
    assert_eq!(
        text(&db, "SELECT status FROM runs WHERE id='r'")
            .await
            .as_deref(),
        Some("live")
    );
    assert_eq!(
        text(
            &db,
            "SELECT CAST(COUNT(*) AS TEXT) FROM provider_limit_holds"
        )
        .await
        .as_deref(),
        Some("0")
    );
}
#[tokio::test(flavor = "multi_thread")]
async fn replayed_terminal_provider_marker_cannot_reattach_over_successor() {
    let (db, orch) = persistent_codex_turn("codex-terminal-marker-replay", "").await;
    orch.turn_end_tails.set_inline(true);
    let identity = orch.process_state.capture_process_identity("r").unwrap();
    assert!(matches!(
        admit_native_goal_turn(&orch, &db, "r", Some("s"), "p1", &identity).unwrap(),
        Some(GoalTurnAdmission::Admitted { .. })
    ));
    db.execute_script("UPDATE turns SET state='complete' WHERE id='t';")
        .await
        .unwrap();
    assert!(orch.process_state.begin_turn("r", "successor"));
    assert!(matches!(
        admit_native_goal_turn(&orch, &db, "r", Some("s"), "p1", &identity).unwrap(),
        Some(GoalTurnAdmission::Ignored {
            reason: IgnoredStart::CairnTurnSettled
        })
    ));
    assert_eq!(
        orch.process_state.get_current_turn_id("r").as_deref(),
        Some("successor")
    );
}
fn read_through(
    orch: &Orchestrator,
    db: &Arc<LocalDb>,
    client: Arc<AppServerClient>,
    notifications: Vec<Value>,
) {
    let (tx, rx) = crossbeam_channel::unbounded();
    for notification in notifications {
        tx.send(notification).unwrap();
    }
    drop(tx);
    CodexBackend::reader_thread_app_server(
        orch,
        &orch.services.emitter,
        "r",
        Some("s".into()),
        rx,
        client,
        Arc::new(Mutex::new(Some("p1".into()))),
        None,
        "codex".into(),
        db.clone(),
        None,
    );
}
fn client_that_interrupted(
    cause: cairn_models::interface::session::InterruptCause,
) -> (Arc<AppServerClient>, Arc<Mutex<Vec<Value>>>) {
    let requests = Arc::new(Mutex::new(Vec::new()));
    let client = Arc::new(AppServerClient::for_test_scripted(
        vec![Ok(Value::Null)],
        requests.clone(),
    ));
    client
        .interrupt_turn("native-thread", "p1", cause, None)
        .unwrap();
    requests.lock().unwrap().clear();
    (client, requests)
}
fn aborted(reason: &str) -> Value {
    json!({"method": "turn/aborted", "params": {"turnId": "p1", "reason": reason}})
}
#[tokio::test(flavor = "multi_thread")]
async fn codex_terminal_overload_fails_a_delegated_turn_once() {
    let (db, orch) = persistent_codex_turn(
        "codex-terminal-typed-overload",
        "UPDATE jobs SET parent_job_id='pj' WHERE id='j';",
    )
    .await;
    orch.turn_end_tails.set_inline(true);
    let terminal = json!({
        "method": "turn/completed",
        "params": {"turn": {
            "id": "p1",
            "status": "failed",
            "error": {"message": "opaque", "codexErrorInfo": "serverOverloaded"}
        }}
    });
    read_notifications(&orch, &db, vec![terminal.clone(), terminal]);
    assert_eq!(
        turn_row(&db).await.as_deref(),
        Some("failed/provider_retry_terminal")
    );
    assert_eq!(
        text(
            &db,
            "SELECT status || '/' || exit_reason FROM runs WHERE id='r'"
        )
        .await
        .as_deref(),
        Some("crashed/codex_server_overloaded"),
    );
    assert_eq!(
        db.query_opt_i64(
            "SELECT COUNT(*) FROM events WHERE turn_id='t' AND event_type='system:error'",
            ()
        )
        .await
        .unwrap(),
        Some(1),
    );
    assert!(text(&db, "SELECT error_message FROM runs WHERE id='r'")
        .await
        .is_some_and(|message| message.contains("OpenAI remained overloaded")));
}

#[tokio::test(flavor = "multi_thread")]
async fn a_codex_completion_under_a_terminal_claim_keeps_its_accounting() {
    let (db, orch) = persistent_codex_turn("codex-claimed-accounting", "").await;
    orch.turn_end_tails.set_inline(true);
    let _claim = orch.claim_terminal_completion("r", "t").unwrap();
    read_notifications(
        &orch,
        &db,
        vec![json!({
            "method": "turn/completed",
            "params": {"turn": {"id": "p1", "status": "completed"}}
        })],
    );
    assert_eq!(turn_row(&db).await.as_deref(), Some("running/"));
    assert_eq!(
        db.query_opt_i64(
            "SELECT COUNT(*) FROM events WHERE turn_id='t' AND event_type='result:success'",
            (),
        )
        .await
        .unwrap(),
        Some(1),
    );
}

async fn turn_row(db: &LocalDb) -> Option<String> {
    text(
        db,
        "SELECT state || '/' || COALESCE(end_reason,'') FROM turns WHERE id='t'",
    )
    .await
}
async fn interrupted_record(db: &LocalDb) -> Option<String> {
    text(
            db,
            "SELECT COALESCE(json_extract(data,'$.raw.interruptCause'),'none') || '/' || json_extract(data,'$.raw.providerReason') || '/' || json_extract(data,'$.raw.providerTurnId')
               FROM events WHERE event_type='result:interrupted'",
        )
        .await
}
#[tokio::test(flavor = "multi_thread")]
async fn a_completed_read_followed_by_reasoning_continues_to_completion() {
    let (db, orch) = persistent_codex_turn("codex-read-then-reason", "").await;
    orch.turn_end_tails.set_inline(true);
    let requests = Arc::new(Mutex::new(Vec::new()));
    let client = Arc::new(AppServerClient::for_test_scripted(vec![], requests.clone()));
    read_through(
        &orch,
        &db,
        client,
        vec![
            json!({"method":"item/started","params":{"item":{"type":"mcpToolCall","id":"read-1","server":"cairn","tool":"read","arguments":{}}}}),
            json!({"method":"item/completed","params":{"turnId":"p1","item":{"type":"mcpToolCall","id":"read-1","server":"cairn","tool":"read","status":"completed","result":{"content":[{"type":"text","text":"diff"}]}}}}),
            json!({"method":"item/started","params":{"item":{"type":"reasoning","id":"r-1"}}}),
            json!({"method":"item/completed","params":{"turnId":"p1","item":{"type":"reasoning","id":"r-1"}}}),
            json!({"method":"item/completed","params":{"turnId":"p1","item":{"type":"agentMessage","id":"m-1","text":"Next I will edit."}}}),
            json!({"method":"turn/completed","params":{"turn":{"id":"p1","status":"completed"}}}),
        ],
    );
    assert!(
        !requests
            .lock()
            .unwrap()
            .iter()
            .any(|request| request["method"] == "turn/interrupt"),
        "a completed read never interrupts the turn"
    );
    assert_eq!(turn_row(&db).await.as_deref(), Some("complete/"));
    assert_eq!(interrupted_record(&db).await, None);
}
#[tokio::test(flavor = "multi_thread")]
async fn resolution_response_completion_accounts_cancelled_turn_once() {
    let (db, orch) = persistent_codex_turn("codex-resolution-accounting", "").await;
    orch.turn_end_tails.set_inline(true);
    orch.resolution_responses.lock().unwrap().insert(
        "r".into(),
        Some(cairn_core::transitions::Resolution::Merged),
    );
    cairn_core::internal::orchestrator::lifecycle::stop_job_for_resolution(
        &orch,
        "j",
        cairn_core::transitions::Resolution::Merged,
    )
    .unwrap();
    assert_eq!(
        turn_row(&db).await.as_deref(),
        Some("cancelled/issue_merged")
    );
    let terminal =
        json!({"method":"turn/completed","params":{"turn":{"id":"p1","status":"completed"}}});
    read_through(
        &orch,
        &db,
        Arc::new(AppServerClient::for_test_scripted(vec![], Arc::default())),
        vec![
            json!({"method":"thread/tokenUsage/updated","params":{"turnId":"p1","tokenUsage":{
                "last":{"inputTokens":37,"outputTokens":3,"totalTokens":40},
                "total":{"inputTokens":37,"outputTokens":3}
            }}}),
            terminal.clone(),
            terminal,
        ],
    );
    assert!(!orch.resolution_responses.lock().unwrap().contains_key("r"));
    assert_eq!(
        turn_row(&db).await.as_deref(),
        Some("cancelled/issue_merged")
    );
    assert_eq!(
        db.query_opt_i64(
            "SELECT COUNT(*) FROM events WHERE turn_id='t' AND event_type LIKE 'result:%'",
            (),
        )
        .await
        .unwrap(),
        Some(1)
    );
    assert_eq!(db.query_opt_i64(
            "SELECT COUNT(*) FROM events WHERE turn_id='t' AND event_type='result:success' AND input_tokens=37 AND output_tokens=3",
            (),
        ).await.unwrap(), Some(1));
    assert_eq!(
        text(
            &db,
            "SELECT status || '/' || exit_reason FROM runs WHERE id='r'"
        )
        .await
        .as_deref(),
        Some("exited/issue_merged"),
    );
    assert_ne!(orch.process_state.has_process("r"), Some(true));
}
#[tokio::test(flavor = "multi_thread")]
async fn resolution_response_stale_callback_cannot_consume_successor_guard() {
    let (db, orch) = persistent_codex_turn("codex-resolution-stale", "").await;
    orch.turn_end_tails.set_inline(true);
    let identity = orch.process_state.capture_process_identity("r").unwrap();
    let owner = orch.process_state.capture_turn_owner("r", "t").unwrap();
    assert!(orch.process_state.transition_to_warm_if_owned(&owner));
    orch.process_state.begin_turn("r", "successor");
    let successor = orch
        .process_state
        .capture_turn_owner("r", "successor")
        .unwrap();
    orch.resolution_responses.lock().unwrap().insert(
        "r".into(),
        Some(cairn_core::transitions::Resolution::Merged),
    );
    let host = CodexReaderHost {
        session: cairn_core::internal::backends::transcript_host::SessionTranscriptHost {
            orch: orch.clone(),
            emitter: orch.services.emitter.clone(),
            run_id: "r".into(),
            session_id: Some("s".into()),
            run_db: db.clone(),
        },
        client: None,
        oauth_state: None,
        cleanup: Mutex::new(None),
    };
    host.complete(
        SessionTurnCompletion {
            outcome: SessionTurnOutcome::Completed,
            usage: Default::default(),
            session_lifetime:
                cairn_core::internal::agent_process::completion::SessionLifetime::Persistent,
        },
        CodexTurnContext {
            accounting_only: false,
            owner: Some(owner.clone()),
            process_identity: identity.clone(),
            failure_disposition: TurnFailureDisposition::Unhandled,
            fatal_cause: None,
        },
    );
    assert!(orch.resolution_responses.lock().unwrap().contains_key("r"));
    assert!(orch.process_state.is_turn_owner_current(&successor));
    assert_eq!(
        orch.process_state.get_current_turn_id("r").as_deref(),
        Some("successor")
    );
    assert!(!host.artifact_handoff(&identity, Some(&owner)));
    assert!(orch.resolution_responses.lock().unwrap().contains_key("r"));
    assert!(orch.process_state.is_turn_owner_current(&successor));
    assert_eq!(
        text(&db, "SELECT status FROM runs WHERE id='r'")
            .await
            .as_deref(),
        Some("live")
    );
}
#[tokio::test(flavor = "multi_thread")]
async fn an_abort_with_no_recorded_cause_is_a_provider_interrupt() {
    let (db, orch) = persistent_codex_turn("codex-unattributed-abort", "").await;
    orch.turn_end_tails.set_inline(true);
    read_notifications(&orch, &db, vec![aborted("interrupted")]);
    assert_eq!(
        turn_row(&db).await.as_deref(),
        Some("interrupted/provider_interrupt")
    );
    assert_eq!(
        interrupted_record(&db).await.as_deref(),
        Some("none/interrupted/p1")
    );
    assert_eq!(
        text(&db, "SELECT status FROM runs WHERE id='r'")
            .await
            .as_deref(),
        Some("live"),
        "the session stays open for whatever continues the job"
    );
}
#[tokio::test(flavor = "multi_thread")]
async fn a_watchdog_post_tool_interrupt_reads_as_the_watchdogs() {
    let (db, orch) = persistent_codex_turn("codex-post-tool-abort", "").await;
    orch.turn_end_tails.set_inline(true);
    let (client, _) =
        client_that_interrupted(cairn_models::interface::session::InterruptCause::WatchdogPostTool);
    read_through(&orch, &db, client.clone(), vec![aborted("interrupted")]);
    assert_eq!(
        turn_row(&db).await.as_deref(),
        Some("interrupted/watchdog_recovery")
    );
    assert_eq!(
        interrupted_record(&db).await.as_deref(),
        Some("watchdog_post_tool/interrupted/p1")
    );
    assert_eq!(
        client.take_interrupt_cause("p1"),
        None,
        "consumed by the abort"
    );
}
type RetirementReaderHook = Box<dyn FnMut(&str) + Send>;
type RetirementDbChangeHook = Box<dyn FnOnce() + Send>;
#[derive(Clone, Default)]
struct RetirementReaderEmitter {
    events: Arc<Mutex<Vec<String>>>,
    on_marker: Arc<Mutex<Option<RetirementReaderHook>>>,
    on_db_change: Arc<Mutex<Option<RetirementDbChangeHook>>>,
}
impl cairn_core_base::services::EventEmitter for RetirementReaderEmitter {
    fn emit(&self, event: &str, payload: Value) -> Result<(), String> {
        self.events.lock().unwrap().push(event.to_string());
        if event == "db-change"
            && payload["table"] == "events"
            && payload["action"] == "insert"
            && payload["runId"] == "r"
        {
            let callback = self.on_db_change.lock().unwrap().take();
            if let Some(callback) = callback {
                callback();
            }
        }
        if event == "provider-usage-updated" {
            let Some(phase) = payload
                .pointer("/snapshot/raw/retirementMarker")
                .and_then(Value::as_str)
            else {
                return Ok(());
            };
            self.events
                .lock()
                .unwrap()
                .push(format!("retirement-marker:{phase}"));
            let callback = self.on_marker.lock().unwrap().take();
            if let Some(mut callback) = callback {
                callback(phase);
                *self.on_marker.lock().unwrap() = Some(callback);
            }
        }
        Ok(())
    }

    fn emit_empty(&self, event: &str) -> Result<(), String> {
        self.emit(event, Value::Null)
    }
}
#[tokio::test(flavor = "multi_thread")]
async fn park_and_stop_terminals_account_once_without_successor_effects() {
    for (
        stop,
        successor,
        interrupt_fails,
        completed,
        settlement_fails,
        stale_stop,
        idle_registration,
    ) in [
        (false, true, false, false, false, false, 0),
        (false, false, true, true, false, false, 0),
        (true, false, false, false, false, false, 0),
        (true, false, false, true, false, false, 0),
        (true, false, false, false, true, false, 0),
        (true, true, false, false, false, true, 0),
        (true, false, false, false, false, false, 1),
        (true, false, false, false, false, false, 2),
    ] {
        let (db, _) = persistent_codex_turn("codex-retired-accounting", "").await;
        let emitter = RetirementReaderEmitter::default();
        let root = tempfile::tempdir().unwrap().keep();
        let state = Arc::new(DbState::new(
            db.clone(),
            Arc::new(SearchIndex::open_or_create(root.join("search.db")).unwrap()),
        ));
        let orch = OrchestratorBuilder::new(
            state,
            Arc::new(
                TestServicesBuilder::new()
                    .with_emitter(emitter.clone())
                    .build(),
            ),
            root,
            cairn_core::surface_testing::surface_ports(),
        )
        .build();
        orch.turn_end_tails.set_inline(true);
        let goal = |status: &str| {
            json!({"result":{"goal":{
                "threadId":"native-thread","objective":"finish work","status":status,
                "tokenBudget":null,"tokensUsed":0,"timeUsedSeconds":0,"createdAt":1,"updatedAt":2
            }}})
        };
        let requests = Arc::new(Mutex::new(Vec::new()));
        let responses = if interrupt_fails {
            vec![Err("pause transport failed".to_string())]
        } else {
            vec![Ok(goal("active")), Ok(goal("paused")), Ok(Value::Null)]
        };
        let client = Arc::new(AppServerClient::for_test_scripted(
            responses,
            requests.clone(),
        ));
        let provider = Arc::new(Mutex::new(Some("p1".to_string())));
        let control = cairn_models::session::codex::CodexControl::new(
            client.clone(),
            "native-thread".into(),
            "/tmp/p".into(),
            None,
            None,
            None,
            provider.clone(),
        );
        let mut handle = RunHandle::new(
            Arc::new(Mutex::new(None)),
            Arc::new(Mutex::new(Some(Box::new(control)))),
            Some("s".into()),
            Some("j".into()),
        );
        handle.backend = Some("codex".into());
        if idle_registration == 0 {
            handle.begin_turn("t");
        }
        orch.process_state
            .processes
            .lock()
            .unwrap()
            .register("r".into(), handle);
        if idle_registration != 0 {
            let status = if idle_registration == 1 {
                "starting"
            } else {
                "live"
            };
            if idle_registration == 2 {
                assert!(orch.process_state.transition_to_warm("r"));
            }
            db.execute("UPDATE runs SET status=?1 WHERE id='r'", (status,))
                .await
                .unwrap();
            db.execute("UPDATE turns SET state='pending' WHERE id='t'", ())
                .await
                .unwrap();
            *provider.lock().unwrap() = None;
            let identity = orch.process_state.capture_process_identity("r").unwrap();
            cairn_core::internal::orchestrator::lifecycle::operator_stop_run(
                &orch,
                "r",
                cairn_core::internal::orchestrator::lifecycle::StopOrigin::StopButton,
            )
            .unwrap();
            assert_eq!(
                text(&db, "SELECT status FROM runs WHERE id='r'")
                    .await
                    .as_deref(),
                Some(status)
            );
            assert!(orch.process_state.is_process_identity_current(&identity));
            assert!(!emitter
                .events
                .lock()
                .unwrap()
                .iter()
                .any(|event| event == "run-completed"));
            continue;
        }
        let owner = orch.process_state.capture_turn_owner("r", "t").unwrap();
        let mut broadcasts = orch.run_completions.subscribe();
        let action = orch.clone();
        let action_db = db.clone();
        let action_emitter = emitter.clone();
        *emitter.on_marker.lock().unwrap() = Some(Box::new(move |phase| {
            if phase == "retire" {
                if stop {
                    if settlement_fails {
                        cairn_core_base::storage::run_db_blocking({
                                let db = action_db.clone();
                                move || async move {
                                    db.execute_script("CREATE TRIGGER reject_stop BEFORE UPDATE OF state ON turns WHEN NEW.id='t' AND NEW.state='interrupted' BEGIN SELECT RAISE(ABORT,'injected stop settlement failure'); END;")
                                        .await.map_err(|error| error.to_string())
                                }
                            }).unwrap();
                    }
                    if stale_stop {
                        assert!(cairn_core::transcripts::stream_store::insert_event(
                                action_db.clone(),
                                cairn_core::transcripts::stream_store::EventInsert {
                                    id: "pending-call".into(),
                                    run_id: "r".into(),
                                    session_id: Some("s".into()),
                                    timestamp: 1,
                                    selected_model: None,
                                    event_type: "assistant".into(),
                                    data: json!({"eventType":"assistant","isError":false,"sessionId":"s","toolUses":[{"id":"pending-run","name":"run","input":{"commands":[]}}]}).to_string(),
                                    parent_tool_use_id: None,
                                    created_at: 1,
                                    input_tokens: None,
                                    cache_read_tokens: None,
                                    cache_create_tokens: None,
                                    output_tokens: None,
                                    thinking_tokens: None,
                                    turn_id: Some("t".into()),
                                    cost_usd: None,
                                },
                            ).unwrap());
                        let raced = action.clone();
                        let raced_db = action_db.clone();
                        let predecessor = owner.clone();
                        *action_emitter.on_db_change.lock().unwrap() = Some(Box::new(move || {
                            assert!(raced.job_launch_lock("j").try_lock().is_ok());
                            assert!(raced.process_state.is_turn_owner_current(&predecessor));
                            let answered = cairn_core_base::storage::run_db_blocking({
                                        let db = raced_db.clone();
                                        move || async move {
                                            db.query_opt_i64(
                                                "SELECT COUNT(*) FROM events WHERE run_id='r' AND turn_id='t' AND event_type='tool_result'
                                                 AND json_extract(data,'$.toolUseId')='pending-run'
                                                 AND json_extract(data,'$.raw.synthetic')=1
                                                 AND json_extract(data,'$.raw.reason')='user_stop'",
                                                (),
                                            ).await.map_err(|error| error.to_string())
                                        }
                                    }).unwrap();
                            assert_eq!(
                                answered,
                                Some(1),
                                "inject only after Stop answers P's pending tool"
                            );
                            cairn_core_base::storage::run_db_blocking(move || async move {
                                    raced_db.execute_script(
                                        "UPDATE turns SET state='complete' WHERE id='t';
                                         INSERT INTO turns(id,session_id,run_id,job_id,sequence,state,start_reason,created_at,started_at,updated_at)
                                         VALUES('successor','s','r','j',2,'running','attention',2,2,2);
                                         UPDATE jobs SET current_turn_id='successor' WHERE id='j';"
                                    ).await.map_err(|error| error.to_string())
                                }).unwrap();
                            assert!(raced
                                .process_state
                                .retire_turn_accounting_if_owned(&predecessor));
                            assert!(raced
                                .process_state
                                .transition_to_warm_if_owned(&predecessor));
                            raced.process_state.begin_turn("r", "successor");
                        }));
                    }
                    let stopped = cairn_core::internal::orchestrator::lifecycle::operator_stop_run(
                        &action,
                        "r",
                        cairn_core::internal::orchestrator::lifecycle::StopOrigin::StopButton,
                    );
                    if stale_stop {
                        assert!(
                            action_emitter.on_db_change.lock().unwrap().is_none(),
                            "the synthetic-result boundary must have fired"
                        );
                        assert_eq!(
                            action.process_state.get_current_turn_id("r").as_deref(),
                            Some("successor")
                        );
                    }
                    if settlement_fails || stale_stop {
                        stopped.unwrap_err();
                    } else {
                        stopped.unwrap();
                    }
                    if settlement_fails {
                        assert!(!owner.accounting_only());
                        assert_eq!(
                            action.process_state.get_current_turn_id("r").as_deref(),
                            Some("t")
                        );
                        cairn_core_base::storage::run_db_blocking({
                            let db = action_db.clone();
                            move || async move {
                                db.execute_script("DROP TRIGGER reject_stop;")
                                    .await
                                    .map_err(|error| error.to_string())
                            }
                        })
                        .unwrap();
                    }
                } else {
                    cairn_core_base::storage::run_db_blocking({
                            let db = action_db.clone();
                            move || async move {
                                db.execute_script(
                                    "UPDATE turns SET state='yielded' WHERE id='t';
                                     INSERT INTO agent_waits(id,job_id,run_id,session_id,predecessor_turn_id,tool_use_id,condition_json,state,created_at)
                                     VALUES('wait','j','r','s','t','tool','{\"kind\":\"duration\"}','pending',1);"
                                ).await.map_err(|error| error.to_string())
                            }
                        }).unwrap();
                    action.process_state.yield_for_host("r", "t");
                    for _ in 0..2 {
                        cairn_core::internal::orchestrator::lifecycle::park_owned_turn(
                            &action,
                            "r",
                            Some(&owner),
                        )
                        .unwrap();
                    }
                }
                assert_eq!(owner.accounting_only(), !settlement_fails);
                assert_eq!(
                    action.process_state.get_current_turn_id("r").as_deref(),
                    if stale_stop {
                        Some("successor")
                    } else if settlement_fails {
                        Some("t")
                    } else {
                        None
                    }
                );
            } else if phase == "attach" {
                cairn_core_base::storage::run_db_blocking({
                        let db = action_db.clone();
                        move || async move {
                            db.execute_script(
                                "UPDATE agent_waits SET state='resolved' WHERE id='wait';
                                 UPDATE turns SET state='complete' WHERE id='t';
                                 INSERT INTO turns(id,session_id,run_id,job_id,sequence,state,start_reason,created_at,started_at,updated_at)
                                 VALUES('successor','s','r','j',2,'running','wait_resolved',2,2,2);
                                 UPDATE jobs SET current_turn_id='successor' WHERE id='j';"
                            ).await.map_err(|error| error.to_string())
                        }
                    }).unwrap();
                action.process_state.begin_turn("r", "successor");
            } else if phase == "verify" {
                assert_eq!(
                    action.process_state.get_current_turn_id("r").as_deref(),
                    if successor { Some("successor") } else { None }
                );
                assert!(action.job_launch_lock("j").try_lock().is_ok());
                let lease = cairn_core_base::storage::run_db_blocking({
                    let db = action_db.clone();
                    move || async move {
                        db.query_opt_text(
                            "SELECT state FROM codex_watchdog_leases WHERE provider_turn_id='p1'",
                            (),
                        )
                        .await
                        .map_err(|error| error.to_string())
                    }
                })
                .unwrap();
                assert_eq!(lease.as_deref(), Some("disarmed"));
                if successor {
                    let successor_lease = cairn_core_base::storage::run_db_blocking({
                            let db = action_db.clone();
                            move || async move {
                                db.query_opt_text("SELECT state FROM codex_watchdog_leases WHERE provider_turn_id='p2'", ())
                                    .await.map_err(|error| error.to_string())
                            }
                        }).unwrap();
                    assert_eq!(successor_lease.as_deref(), Some("active"));
                }
                if successor {
                    let buffered = cairn_core_base::storage::run_db_blocking({
                            let db = action_db.clone();
                            move || async move {
                                db.query_opt_i64(
                                    "SELECT COUNT(*) FROM events WHERE event_type='assistant' AND json_extract(data,'$.content')='successor buffer'",
                                    (),
                                )
                                .await
                                .map_err(|error| error.to_string())
                            }
                        })
                        .unwrap();
                    assert_eq!(buffered, Some(0), "P terminal must not flush S");
                }
            }
        }));
        let usage = |id: &str, last: u32, total: u32| {
            json!({
                "method":"thread/tokenUsage/updated","params":{"turnId":id,"tokenUsage":{
                    "last":{"inputTokens":last,"outputTokens":1,"totalTokens":last+1},
                    "total":{"inputTokens":total,"outputTokens":total/10}
                }}
            })
        };
        let marker = |phase: &str| {
            json!({"method":"account/rateLimits/updated",
                "params":{"rateLimits":{"primary":{"usedPercent":0,"windowDurationMins":300},
                    "retirementMarker":phase}}})
        };
        let mut notifications = vec![
            json!({"method":"turn/started","params":{"turn":{"id":"p1"}}}),
            usage("p1", 100, 100),
            marker("retire"),
        ];
        if successor {
            notifications.extend([
                    marker(if stale_stop { "already-attached" } else { "attach" }),
                    json!({"method":"turn/started","params":{"turn":{"id":"p2"}}}),
                    usage("p2", 10, 130),
                    json!({"method":"item/agentMessage/delta","params":{"turnId":"p2","delta":"successor buffer"}}),
                ]);
        }
        let terminal = if completed {
            json!({"method":"turn/completed","params":{"turn":{"id":"p1","status":"completed"}}})
        } else {
            aborted("interrupted")
        };
        notifications.extend([
                usage("p1", 20, 120), terminal.clone(), terminal,
                aborted("interrupted"),
                json!({"method":"error","params":{"turnId":"p1","message":"capacity exceeded","willRetry":false}}),
                usage("p1", 999, 999), marker("verify"),
            ]);
        let (tx, rx) = crossbeam_channel::unbounded();
        for notification in notifications {
            tx.send(notification).unwrap();
        }
        drop(tx);
        let reader_emitter: Arc<dyn cairn_core_base::services::EventEmitter> =
            Arc::new(emitter.clone());
        CodexBackend::reader_thread_app_server(
            &orch,
            &reader_emitter,
            "r",
            Some("s".into()),
            rx,
            client,
            provider,
            None,
            "codex".into(),
            db.clone(),
            None,
        );
        let mut expected_markers = vec!["retirement-marker:retire"];
        if successor {
            expected_markers.push(if stale_stop {
                "retirement-marker:already-attached"
            } else {
                "retirement-marker:attach"
            });
        }
        expected_markers.push("retirement-marker:verify");
        let actual_markers: Vec<_> = emitter
            .events
            .lock()
            .unwrap()
            .iter()
            .filter(|event| event.starts_with("retirement-marker:"))
            .cloned()
            .collect();
        assert_eq!(
            actual_markers, expected_markers,
            "all retirement barriers must execute"
        );
        assert_eq!(db.query_opt_i64(
                "SELECT COUNT(*) FROM events WHERE turn_id='t' AND event_type LIKE 'result:%' AND input_tokens=120", ()
            ).await.unwrap(), Some(1));
        assert_eq!(
            db.query_opt_i64(
                "SELECT COUNT(*) FROM events WHERE event_type LIKE 'result:%'",
                ()
            )
            .await
            .unwrap(),
            Some(1),
            "replay cannot account again or charge S"
        );
        assert_eq!(
            turn_row(&db).await.as_deref(),
            Some(if stale_stop {
                "complete/"
            } else if stop {
                "interrupted/user_stop"
            } else if successor {
                "complete/"
            } else {
                "yielded/"
            })
        );
        assert_eq!(
            text(&db, "SELECT status FROM runs WHERE id='r'")
                .await
                .as_deref(),
            Some("live")
        );
        assert_eq!(
            orch.get_context_token_state("s").await.unwrap().used_tokens,
            if successor {
                11
            } else if settlement_fails {
                21
            } else {
                101
            }
        );
        assert_eq!(
            db.query_opt_i64("SELECT COUNT(*) FROM provider_limit_holds", ())
                .await
                .unwrap(),
            Some(0)
        );
        assert_eq!(
            emitter
                .events
                .lock()
                .unwrap()
                .iter()
                .filter(|event| *event == "run-turn-completed")
                .count(),
            if stale_stop { 0 } else { 1 },
            "actual park/Stop publishes its idle edge once"
        );
        assert!(
            broadcasts.try_recv().is_err(),
            "retired work must not broadcast success or wake its parent"
        );
        if stop {
            assert_eq!(
                text(&db, "SELECT goal_intent FROM jobs WHERE id='j'")
                    .await
                    .as_deref(),
                Some("off")
            );
            if !stale_stop {
                assert_eq!(
                    text(&db, "SELECT status FROM jobs WHERE id='j'")
                        .await
                        .as_deref(),
                    Some("idle")
                );
                if !completed && !settlement_fails {
                    db.execute_script(
                            "INSERT INTO turns(id,session_id,run_id,job_id,sequence,state,start_reason,end_reason,created_at,updated_at)
                             VALUES('refused','s',NULL,'j',2,'cancelled','attention','launch_refused',2,2);"
                        ).await.unwrap();
                    cairn_core::execution::advancement::recompute_job(&orch, "j").unwrap();
                    assert_eq!(
                        text(&db, "SELECT status FROM jobs WHERE id='j'")
                            .await
                            .as_deref(),
                        Some("idle"),
                        "an unserved follow-up cannot revive the stopped retained run"
                    );
                    db.execute_script(
                            "INSERT INTO runs(id,project_id,job_id,status,session_id,created_at,updated_at)
                             VALUES('resume','p','j','starting','s',3,3);"
                        ).await.unwrap();
                    cairn_core::execution::advancement::recompute_job(&orch, "j").unwrap();
                    assert_eq!(
                        text(&db, "SELECT status FROM jobs WHERE id='j'")
                            .await
                            .as_deref(),
                        Some("running"),
                        "a newly admitted run still witnesses the resume gap"
                    );
                    db.execute("UPDATE runs SET status='exited' WHERE id='resume'", ())
                        .await
                        .unwrap();
                    cairn_core::execution::advancement::recompute_job(&orch, "j").unwrap();
                    assert_eq!(
                        text(&db, "SELECT status FROM jobs WHERE id='j'")
                            .await
                            .as_deref(),
                        Some("idle")
                    );
                }
            } else {
                cairn_core::execution::advancement::recompute_job(&orch, "j").unwrap();
                assert_eq!(
                    text(&db, "SELECT status FROM jobs WHERE id='j'")
                        .await
                        .as_deref(),
                    Some("running"),
                    "the live successor overrides its stopped predecessor"
                );
            }
        }
        assert!(requests
            .lock()
            .unwrap()
            .iter()
            .all(|request| request["method"] != "turn/start"
                && request["params"]["status"] != "active"));
    }
}
#[tokio::test(flavor = "multi_thread")]
async fn a_teardown_abort_leaves_the_turn_to_the_teardown() {
    let (db, orch) = persistent_codex_turn("codex-teardown-abort", "").await;
    orch.turn_end_tails.set_inline(true);
    let (client, _) =
        client_that_interrupted(cairn_models::interface::session::InterruptCause::Teardown {
            exit_reason: "provider_silence_recovery".into(),
        });
    read_through(&orch, &db, client, vec![aborted("interrupted")]);
    assert_eq!(turn_row(&db).await.as_deref(), Some("running/"));
    assert_eq!(
        interrupted_record(&db).await.as_deref(),
        Some("teardown/interrupted/p1")
    );
}
#[tokio::test(flavor = "multi_thread")]
async fn handoff_terminal_accounts_predecessor_once() {
    let (db, orch) = persistent_codex_turn("codex-late-handoff-accounting", "").await;
    orch.turn_end_tails.set_inline(true);
    assert!(orch.process_state.arm_terminal_tool("r"));
    read_notifications(
        &orch,
        &db,
        vec![
            token_usage("p1", 100, 100),
            terminal_write_completed(),
            token_usage("p1", 20, 120),
            aborted("interrupted"),
            aborted("interrupted"),
            json!({"method":"turn/completed","params":{"turn":{"id":"p1","status":"completed"}}}),
            json!({"method":"error","params":{"turnId":"p1","message":"capacity exceeded","willRetry":false}}),
            token_usage("p1", 999, 999),
        ],
    );
    assert_eq!(
        turn_row(&db).await.as_deref(),
        Some("complete/artifact_handoff")
    );
    assert_eq!(db.query_opt_i64(
            "SELECT COUNT(*) FROM events WHERE turn_id='t' AND event_type LIKE 'result:%' AND input_tokens=120",
            (),
        ).await.unwrap(), Some(1));
    assert_eq!(
        db.query_opt_i64(
            "SELECT COUNT(*) FROM events WHERE event_type LIKE 'result:%'",
            (),
        )
        .await
        .unwrap(),
        Some(1),
        "replay must not insert another result"
    );
    assert_eq!(
        text(&db, "SELECT status FROM runs WHERE id='r'")
            .await
            .as_deref(),
        Some("live")
    );
    assert_eq!(
        db.query_opt_i64("SELECT COUNT(*) FROM provider_limit_holds", ())
            .await
            .unwrap(),
        Some(0)
    );
    assert_eq!(
        orch.get_context_token_state("s").await.unwrap().used_tokens,
        101
    );
    assert_eq!(orch.process_state.get_current_turn_id("r"), None);
}
fn token_usage(turn: &str, last: u32, total: u32) -> Value {
    json!({
        "method": "thread/tokenUsage/updated",
        "params": {"turnId": turn, "tokenUsage": {
            "last": {"inputTokens":last, "outputTokens":1, "totalTokens":last+1},
            "total": {"inputTokens":total, "outputTokens":total/10}
        }}
    })
}
fn terminal_write_completed() -> Value {
    json!({"method":"item/completed","params":{"turnId":"p1","item":{
        "type":"mcpToolCall","id":"return-1","server":"cairn","tool":"write",
        "status":"completed","result":{"content":[]}
    }}})
}
fn register_goal_provider(orch: &Orchestrator) -> Arc<Mutex<Vec<Value>>> {
    register_refusing_goal_provider(orch, FakeRefusal::Nothing)
}
fn register_refusing_goal_provider(
    orch: &Orchestrator,
    refusal: FakeRefusal,
) -> Arc<Mutex<Vec<Value>>> {
    let (control, requests, _) = cairn_core::internal::backends::codex::fake_goal_control_for_test(
        Some("active"),
        refusal,
        "p3",
        "p1",
    );
    let mut handle = cairn_core::internal::agent_process::process::RunHandle::new(
        Arc::new(Mutex::new(None)),
        Arc::new(Mutex::new(Some(control))),
        Some("s".into()),
        Some("j".into()),
    );
    handle.backend = Some("codex".into());
    handle.begin_turn("t");
    orch.process_state
        .processes
        .lock()
        .unwrap()
        .register("r".into(), handle);
    orch.process_state.set_current_turn_id("r", Some("t"));
    requests
}
fn sent_methods(requests: &Mutex<Vec<Value>>) -> Vec<String> {
    requests
        .lock()
        .unwrap()
        .iter()
        .map(|request| {
            let method = request["method"].as_str().unwrap_or_default();
            match request["params"]["status"].as_str() {
                Some(status) => format!("{method} {status}"),
                None => method.to_string(),
            }
        })
        .collect()
}
#[tokio::test(flavor = "multi_thread")]
async fn a_goal_continuation_racing_the_terminal_handoff_never_becomes_work() {
    for successor_end in [
        json!({"method":"turn/aborted","params":{"turnId":"p2","reason":"interrupted"}}),
        json!({"method":"turn/completed","params":{"turn":{"id":"p2","status":"completed"}}}),
    ] {
        let (db, orch) = persistent_codex_turn("codex-handoff-goal-race", "").await;
        orch.turn_end_tails.set_inline(true);
        let requests = register_goal_provider(&orch);
        assert!(cairn_core::internal::backends::stdin::arm_terminal_handoff(
            &orch.process_state,
            "r"
        ));
        assert_eq!(
            sent_methods(&requests),
            ["thread/goal/get", "thread/goal/set paused"],
            "arming the handoff pauses the goal before the write's result is returned"
        );
        read_notifications(
            &orch,
            &db,
            vec![
                token_usage("p1", 100, 100),
                terminal_write_completed(),
                json!({"method":"turn/completed","params":{"turn":{"id":"p1","status":"completed"}}}),
                json!({"method":"turn/started","params":{"turn":{"id":"p2"}}}),
                token_usage("p2", 10, 110),
                json!({"method":"item/agentMessage/delta","params":{"turnId":"p2","delta":"continuing the goal"}}),
                successor_end.clone(),
            ],
        );
        assert_eq!(
            turn_row(&db).await.as_deref(),
            Some("complete/artifact_handoff")
        );
        assert_eq!(
            db.query_opt_i64("SELECT COUNT(*) FROM turns", ())
                .await
                .unwrap(),
            Some(1),
            "the continuation mints no Cairn turn ({successor_end})"
        );
        assert_eq!(
            db.query_opt_i64(
                "SELECT COUNT(*) FROM events WHERE id='codex-goal-turn:p2'",
                (),
            )
            .await
            .unwrap(),
            Some(0)
        );
        assert_eq!(
            db.query_opt_i64(
                "SELECT COUNT(*) FROM events WHERE event_type LIKE 'result:%'",
                (),
            )
            .await
            .unwrap(),
            Some(1),
            "the fenced continuation's end records no result"
        );
        assert_eq!(
                db.query_opt_i64(
                    "SELECT COUNT(*) FROM events WHERE json_extract(data,'$.content') LIKE '%continuing the goal%'",
                    (),
                )
                .await
                .unwrap(),
                Some(0),
                "the fenced continuation's output is not transcribed"
            );
        assert_eq!(orch.process_state.get_current_turn_id("r"), None);
        assert_eq!(
            db.query_opt_i64(
                "SELECT COUNT(*) FROM codex_watchdog_leases WHERE provider_turn_id='p2'",
                (),
            )
            .await
            .unwrap(),
            Some(0),
            "no watchdog lease is armed for the fenced continuation"
        );
        assert_ne!(
            text(&db, "SELECT status FROM jobs WHERE id='j'")
                .await
                .as_deref(),
            Some("running"),
            "the fenced continuation does not revive the handed-off job"
        );
        let sent = requests.lock().unwrap().clone();
        assert!(
            sent.iter()
                .any(|request| request["method"] == "turn/interrupt"
                    && request.to_string().contains("\"p2\"")),
            "the continuation gets an exact interrupt: {sent:?}"
        );
        assert!(
            sent.iter().all(|request| request["method"] != "turn/start"
                && request["params"]["status"] != "active"),
            "nothing reactivates the goal or starts a turn: {sent:?}"
        );
    }
}
async fn delivered_task(
    name: &str,
    refusal: FakeRefusal,
) -> (Arc<LocalDb>, Orchestrator, Arc<Mutex<Vec<Value>>>) {
    let (db, orch) = persistent_codex_turn(
        name,
        "INSERT INTO issues(id,project_id,number,title,status,progress,attention,created_at,updated_at) VALUES('i','p',1,'I','active','active','none',1,1);
         INSERT INTO executions(id,recipe_id,issue_id,project_id,status,started_at,seq) VALUES('e','recipe','i','p','running',1,1);
         UPDATE jobs SET parent_job_id='pj', execution_id='e', issue_id='i' WHERE id='j';
         UPDATE jobs SET execution_id='e', issue_id='i' WHERE id='pj';
         INSERT INTO artifacts(id,job_id,artifact_type,data,version,output_name,created_at,updated_at) VALUES('a','j','return','{\"content\":\"done\"}',1,'return',1,1);",
    )
    .await;
    db.execute_script(
        "INSERT INTO sessions(id,job_id,backend,status,sequence,created_at,updated_at) VALUES('ps','pj','codex','open',1,1,1);
         INSERT INTO turns(id,session_id,job_id,sequence,state,yield_reason,start_reason,created_at,updated_at) VALUES('pt','ps','pj',1,'yielded','dependency_wait','initial',1,1);
         UPDATE jobs SET current_turn_id='pt',current_session_id='ps' WHERE id='pj';",
    )
    .await
    .unwrap();
    let snapshot = json!({
        "recipe": {"id": "recipe", "name": "R", "description": null, "trigger": "manual", "nodes": [], "edges": []},
        "agents": {},
        "skills": {},
        "triggerContext": {"issueId": "i", "projectId": "p", "triggerType": "manual"},
        "delegatedPackets": [{
            "id": "packet",
            "parentJobId": "pj",
            "parentTurnId": "pt",
            "parentToolUseId": "tool-1",
            "origin": "task_tool",
            "title": "Explore",
            "problemStatement": "x",
            "agentConfigId": "Explore",
            "ownership": {"cwd": "/tmp"},
            "outputContract": {"schemaType": "return"},
            "resultArtifactJobId": "j",
            "status": "running",
            "taskIndex": 0,
            "createdAt": 0
        }],
        "createdAt": 0
    })
    .to_string();
    db.execute(
        "UPDATE executions SET snapshot=?1 WHERE id='e'",
        (snapshot,),
    )
    .await
    .unwrap();
    orch.turn_end_tails.set_inline(true);
    let requests = register_refusing_goal_provider(&orch, refusal);
    assert!(orch.process_state.arm_terminal_tool("r"));
    (db, orch, requests)
}
async fn make_recipe_node(db: &LocalDb) {
    db.execute_script(
        r#"UPDATE jobs SET recipe_node_id='n', parent_job_id=NULL WHERE id='j';
           UPDATE executions SET snapshot=json_set(snapshot, '$.delegatedPackets', json('[]'),
             '$.recipe.nodes', json('[{"id":"n","nodeType":"agent","name":"N","position":{"x":0.0,"y":0.0}}]'))
           WHERE id='e';"#,
    )
    .await
    .unwrap();
}
async fn run_job_and_parent(db: &LocalDb) -> Vec<String> {
    let mut states = Vec::new();
    for sql in [
        "SELECT status || '/' || COALESCE(exit_reason,'') FROM runs WHERE id='r'",
        "SELECT status FROM jobs WHERE id='j'",
        "SELECT CASE WHEN EXISTS (SELECT 1 FROM turns WHERE predecessor_id='pt' AND start_reason='dependency_unblock') THEN 'resumed' ELSE 'waiting' END",
    ] {
        states.push(text(db, sql).await.unwrap_or_default());
    }
    states
}
#[tokio::test(flavor = "multi_thread")]
async fn a_goal_that_stops_itself_during_the_handoff_pause_does_not_strand_the_task() {
    for answer in ["complete", "blocked", "usageLimited", "budgetLimited"] {
        let (db, orch, requests) = delivered_task(
            &format!("codex-handoff-goal-{answer}"),
            FakeRefusal::PauseAnswered(answer),
        )
        .await;
        read_notifications(
            &orch,
            &db,
            vec![terminal_write_completed(), aborted("interrupted")],
        );
        assert_eq!(
            turn_row(&db).await.as_deref(),
            Some("complete/artifact_handoff"),
            "{answer}"
        );
        assert_eq!(
            run_job_and_parent(&db).await,
            ["live/", "complete", "resumed"],
            "{answer}"
        );
        let sent = sent_methods(&requests);
        assert!(
            sent.contains(&"turn/interrupt".to_string()),
            "{answer}: {sent:?}"
        );
        assert!(
            !sent.contains(&"thread/goal/set active".to_string()),
            "{answer}: {sent:?}"
        );
    }
}
#[tokio::test(flavor = "multi_thread")]
async fn a_handoff_that_cannot_pause_or_interrupt_ends_the_session_and_settles_the_task() {
    for refusal in [
        FakeRefusal::Pause,
        FakeRefusal::PauseAnswered("active"),
        FakeRefusal::Interrupt,
    ] {
        let (db, orch, requests) =
            delivered_task(&format!("codex-handoff-refused-{refusal:?}"), refusal).await;
        read_notifications(&orch, &db, vec![terminal_write_completed()]);
        assert_eq!(
            turn_row(&db).await.as_deref(),
            Some("complete/artifact_handoff"),
            "{refusal:?}"
        );
        assert_eq!(
            run_job_and_parent(&db).await,
            ["exited/codex_handoff_unconfirmed", "complete", "resumed"],
            "{refusal:?}"
        );
        assert!(
            orch.process_state.capture_process_identity("r").is_none(),
            "{refusal:?}: a session whose goal may continue is not kept warm"
        );
        assert_eq!(
            count(
                &db,
                "SELECT COUNT(*) FROM events WHERE event_type='system:error' AND json_extract(data,'$.content') LIKE 'Codex terminal handoff refused%'"
            )
            .await,
            1,
            "{refusal:?}"
        );
        let sent = sent_methods(&requests);
        assert!(
            !sent.contains(&"thread/goal/set active".to_string()),
            "{refusal:?}: {sent:?}"
        );
    }
}
#[tokio::test(flavor = "multi_thread")]
async fn a_refused_handoff_leaves_a_newer_turn_alone() {
    let (db, orch, _requests) =
        delivered_task("codex-handoff-refused-superseded", FakeRefusal::Nothing).await;
    let identity = orch.process_state.capture_process_identity("r").unwrap();
    let stale = orch
        .process_state
        .capture_turn_owner_for_identity(&identity)
        .unwrap();
    let runtime = CodexBackend::session_runtime(
        &orch,
        "r",
        Some("s".into()),
        db.clone(),
        Arc::new(AppServerClient::for_test_scripted(
            vec![],
            Arc::new(Mutex::new(Vec::new())),
        )),
        None,
        None,
    );
    assert!(runtime.host.artifact_handoff(&identity, Some(&stale)));
    assert!(orch.process_state.begin_turn("r", "t2"));
    orch.process_state.set_current_turn_id("r", Some("t2"));

    assert_eq!(
        runtime
            .host
            .handoff_refused(&identity, Some(&stale), "late refusal"),
        RefusedHandoff::ProcessRemains
    );
    assert_eq!(
        text(&db, "SELECT status FROM runs WHERE id='r'")
            .await
            .as_deref(),
        Some("live")
    );
    assert_eq!(
        orch.process_state.get_current_turn_id("r").as_deref(),
        Some("t2")
    );
    assert_eq!(
        count(
            &db,
            "SELECT COUNT(*) FROM events WHERE event_type='system:error'"
        )
        .await,
        0
    );
}
const REFUSED_HANDOFF_ERRORS: &str =
    "SELECT COUNT(*) FROM events WHERE event_type='system:error' AND json_extract(data,'$.content') LIKE '%refused%'";
#[tokio::test(flavor = "multi_thread")]
async fn a_follow_up_that_begins_while_a_refused_handoff_is_ending_keeps_the_run() {
    let (db, orch, _requests) =
        delivered_task("codex-handoff-refused-race", FakeRefusal::Nothing).await;
    let identity = orch.process_state.capture_process_identity("r").unwrap();
    let stale = orch
        .process_state
        .capture_turn_owner_for_identity(&identity)
        .unwrap();
    let runtime = CodexBackend::session_runtime(
        &orch,
        "r",
        Some("s".into()),
        db.clone(),
        Arc::new(AppServerClient::for_test_scripted(
            vec![],
            Arc::new(Mutex::new(Vec::new())),
        )),
        None,
        None,
    );
    let lock = orch.job_launch_lock("j");
    let launch = lock.lock().unwrap();
    let ending = {
        let (identity, stale) = (identity.clone(), stale.clone());
        std::thread::spawn(move || {
            runtime
                .host
                .handoff_refused(&identity, Some(&stale), "handoff refused")
        })
    };
    let passed_first_check = std::time::Instant::now() + std::time::Duration::from_secs(10);
    while cairn_platform::runtime_regions::hand_off_and_block(|| {
        tokio::runtime::Handle::current().block_on(count(&db, REFUSED_HANDOFF_ERRORS))
    }) == 0
    {
        assert!(std::time::Instant::now() < passed_first_check);
        std::thread::sleep(std::time::Duration::from_millis(5));
    }
    assert!(orch.process_state.transition_to_warm_if_owned(&stale));
    assert!(orch.process_state.begin_turn("r", "t2"));
    orch.process_state.set_current_turn_id("r", Some("t2"));
    drop(launch);

    assert_eq!(ending.join().unwrap(), RefusedHandoff::ProcessRemains);
    assert_eq!(
        text(
            &db,
            "SELECT status || '/' || COALESCE(exit_reason,'') FROM runs WHERE id='r'"
        )
        .await
        .as_deref(),
        Some("live/")
    );
    assert_eq!(
        orch.process_state.get_current_turn_id("r").as_deref(),
        Some("t2")
    );
}
#[tokio::test(flavor = "multi_thread")]
async fn a_refused_handoff_waits_for_its_pooled_thread_without_holding_anything_else() {
    use cairn_core::internal::backends::codex::pool::testing::{attach_call, recording_server};
    for (restarted, recipe_node) in [(true, false), (false, true), (false, false)] {
        let (db, orch, _requests) = delivered_task(
            &format!("codex-handoff-pool-wait-{restarted}-{recipe_node}"),
            FakeRefusal::Pause,
        )
        .await;
        if recipe_node {
            make_recipe_node(&db).await;
        }
        let (server, _stream, pool_requests) = recording_server(&orch.codex_pool);
        let (thread, _thread_rx) = attach_call(&server, "native-thread", "r", Some("p1"));
        let (_neighbour, neighbour_rx) =
            attach_call(&server, "thread-neighbour", "run-neighbour", None);
        orch.process_state
            .set_pooled_attachment_for_test("r", thread);

        let (held_tx, held) = std::sync::mpsc::channel();
        let (answer_pool, gate) = std::sync::mpsc::channel::<()>();
        let unresponsive = std::thread::spawn(move || {
            let _unanswered = pool_requests.lock().unwrap();
            held_tx.send(()).unwrap();
            let _ = gate.recv();
        });
        held.recv().unwrap();
        let ending = {
            let (orch, db) = (orch.clone(), db.clone());
            std::thread::spawn(move || {
                read_notifications(&orch, &db, vec![terminal_write_completed()]);
            })
        };
        tokio::time::timeout(std::time::Duration::from_secs(10), async {
            while count(
                &db,
                "SELECT COUNT(*) FROM runs WHERE id='r' AND exit_reason='codex_handoff_unconfirmed'",
            )
            .await
                == 0
            {
                tokio::time::sleep(std::time::Duration::from_millis(5)).await;
            }
        })
        .await
        .expect("the reason is recorded before the pool answers");
        tokio::time::timeout(std::time::Duration::from_secs(5), async {
            while orch.job_launch_lock("j").try_lock().is_err() {
                tokio::time::sleep(std::time::Duration::from_millis(5)).await;
            }
        })
        .await
        .expect("the wait holds no launch lock");
        let others = orch.clone();
        let reaped = tokio::task::spawn_blocking(move || {
            cairn_core::execution::advancement::recompute_execution_jobs(&others, "e").unwrap();
            cairn_core::runs::reap::reap_stale_runs(&others)
        })
        .await
        .unwrap();
        assert_eq!(reaped, 0, "the reaper leaves a run that is ending alone");
        assert_eq!(turn_row(&db).await.as_deref(), Some("running/"));
        assert_eq!(
            run_job_and_parent(&db).await,
            ["live/codex_handoff_unconfirmed", "running", "waiting"],
            "a sibling's recompute finds the job still waiting for the provider to stop"
        );
        server.router().deliver(
            json!({"method":"turn/started","params":{"threadId":"thread-neighbour","turn":{"id":"n1"}}}),
        );
        assert!(
            neighbour_rx.try_recv().is_ok(),
            "another session on the server keeps receiving"
        );

        if restarted {
            let rebooted = scripted_test_orchestrator(db.clone());
            let reconciling = rebooted.clone();
            tokio::task::spawn_blocking(move || {
                cairn_core::runs::queries::reconcile_stale_runs(
                    &reconciling,
                    reconciling.services.emitter.as_ref(),
                    chrono::Utc::now().timestamp() + 1,
                    &cairn_core::internal::agent_process::orphan::RecordingProcessTable::default(),
                );
            })
            .await
            .unwrap();
            rebooted.heal_stuck_delegated_children().await;
            assert_eq!(
                run_job_and_parent(&db).await[1..],
                ["complete", "resumed"],
                "a restart during the wait completes the job from its artifact"
            );
        }
        if restarted || recipe_node {
            answer_pool.send(()).unwrap();
        }
        tokio::task::spawn_blocking(move || ending.join().unwrap())
            .await
            .unwrap();
        assert_eq!(
            turn_row(&db).await.as_deref(),
            Some("complete/artifact_handoff")
        );
        let ended = run_job_and_parent(&db).await;
        assert_eq!(ended[0], "exited/codex_handoff_unconfirmed");
        if recipe_node {
            assert_eq!(ended[1], "complete");
        } else {
            assert_eq!(
                ended[1..],
                ["complete", "resumed"],
                "restarted: {restarted}"
            );
        }
        assert_eq!(
            count(
                &db,
                "SELECT COUNT(*) FROM events WHERE event_type='system:error' AND json_extract(data,'$.content') LIKE 'Codex did not confirm%'"
            )
            .await,
            i64::from(!restarted && !recipe_node),
            "a missing confirmation is recorded, a late one is not"
        );
        drop(answer_pool);
        unresponsive.join().unwrap();
    }
}
#[tokio::test(flavor = "multi_thread")]
async fn a_refused_handoff_whose_job_cannot_be_read_ends_nothing() {
    let (db, orch, requests) =
        delivered_task("codex-handoff-refused-jobless", FakeRefusal::Nothing).await;
    let identity = orch.process_state.capture_process_identity("r").unwrap();
    let owner = orch
        .process_state
        .capture_turn_owner_for_identity(&identity)
        .unwrap();
    let runtime = CodexBackend::session_runtime(
        &orch,
        "r",
        Some("s".into()),
        db.clone(),
        Arc::new(AppServerClient::for_test_scripted(
            vec![],
            Arc::new(Mutex::new(Vec::new())),
        )),
        None,
        None,
    );
    db.execute_script("ALTER TABLE runs RENAME TO unavailable_runs;")
        .await
        .unwrap();
    assert_eq!(
        runtime
            .host
            .handoff_refused(&identity, Some(&owner), "handoff refused"),
        RefusedHandoff::ProcessRemains
    );
    assert!(orch.process_state.is_turn_owner_current(&owner));
    assert!(
        requests.lock().unwrap().is_empty(),
        "nothing is interrupted without launch authority"
    );
}
#[tokio::test(flavor = "multi_thread")]
async fn a_session_that_cannot_be_ended_keeps_its_reader_until_the_turn_settles() {
    let (db, orch, _requests) =
        delivered_task("codex-handoff-refused-kept", FakeRefusal::Pause).await;
    orch.process_state.prepare_admission_claim(
        "r".into(),
        cairn_core::internal::agent_process::process::ProcessAdmissionClaim {
            request_id: "request".into(),
            workspace_key: "workspace".into(),
            launch_key: "launch".into(),
            owner: "owner".into(),
            generation: 1,
        },
    );
    db.execute_script(
        "ALTER TABLE runtime_admission_requests RENAME TO unavailable_admission_requests;",
    )
    .await
    .unwrap();
    read_notifications(
        &orch,
        &db,
        vec![
            terminal_write_completed(),
            json!({"method":"turn/completed","params":{"turn":{"id":"p1","status":"completed"}}}),
        ],
    );
    assert_eq!(turn_row(&db).await.as_deref(), Some("complete/"));
    assert_eq!(
        run_job_and_parent(&db).await,
        ["live/", "complete", "resumed"]
    );
    assert_eq!(
        count(&db, REFUSED_HANDOFF_ERRORS).await,
        2,
        "both the refusal and the failure to end the session are recorded"
    );
}
#[tokio::test(flavor = "multi_thread")]
async fn a_refused_handoff_completes_its_job_only_once_its_rows_can_be_written() {
    for (table, recipe_node, deleted) in [
        ("runs", false, false),
        ("runs", true, false),
        ("turns", false, false),
        ("turns", false, true),
    ] {
        let (db, orch, _requests) = delivered_task(
            &format!("codex-handoff-refused-unsettled-{table}-{recipe_node}-{deleted}"),
            FakeRefusal::Pause,
        )
        .await;
        if recipe_node {
            make_recipe_node(&db).await;
        }
        db.execute_script(format!(
            "CREATE TRIGGER reject_end BEFORE UPDATE OF {} ON {table}
             BEGIN SELECT RAISE(ABORT, 'injected settlement failure'); END;",
            if table == "runs" { "status" } else { "state" }
        ))
        .await
        .unwrap();
        let mut completions = orch.run_completions.subscribe();
        let ending = {
            let (orch, db) = (orch.clone(), db.clone());
            std::thread::spawn(move || {
                read_notifications(&orch, &db, vec![terminal_write_completed()]);
            })
        };
        tokio::time::timeout(std::time::Duration::from_secs(10), async {
            while count(&db, REFUSED_HANDOFF_ERRORS).await < 2 {
                tokio::time::sleep(std::time::Duration::from_millis(5)).await;
            }
        })
        .await
        .expect("both the refusal and the failed settlement are recorded");
        let sibling = orch.clone();
        tokio::task::spawn_blocking(move || {
            cairn_core::execution::advancement::recompute_execution_jobs(&sibling, "e").unwrap();
        })
        .await
        .unwrap();
        assert_eq!(turn_row(&db).await.as_deref(), Some("running/"), "{table}");
        assert_eq!(run_job_and_parent(&db).await[1..], ["running", "waiting"]);
        assert!(
            completions.try_recv().is_err(),
            "{table}: nothing announces completion while the run still reads live"
        );

        db.execute_script("DROP TRIGGER reject_end;").await.unwrap();
        if deleted {
            db.execute_script(
                "UPDATE jobs SET current_turn_id=NULL WHERE id='j';
                 DELETE FROM events WHERE turn_id='t';
                 DELETE FROM turns WHERE id='t';",
            )
            .await
            .unwrap();
        } else {
            let reaping = orch.clone();
            let reaped = tokio::task::spawn_blocking(move || {
                cairn_core::runs::reap::reap_stale_runs(&reaping)
            })
            .await
            .unwrap();
            assert_eq!(reaped, 0, "{table}");
        }
        tokio::time::timeout(
            std::time::Duration::from_secs(20),
            tokio::task::spawn_blocking(move || ending.join().unwrap()),
        )
        .await
        .expect("the reader stops once its rows are written or gone")
        .unwrap();
        let announced: Vec<String> = std::iter::from_fn(|| completions.try_recv().ok()).collect();
        assert_eq!(
            announced.iter().filter(|run| *run == "r").count(),
            usize::from(!deleted),
            "{table}: {announced:?}"
        );
        assert!(!orch.has_terminal_completion_claim("r"));
        if !deleted {
            assert_eq!(
                turn_row(&db).await.as_deref(),
                Some("complete/artifact_handoff"),
                "{table}"
            );
            assert_eq!(
                run_job_and_parent(&db).await,
                [
                    "exited/codex_handoff_unconfirmed",
                    "complete",
                    if recipe_node { "waiting" } else { "resumed" }
                ],
                "{table}"
            );
        }
    }
}
fn mcp_call_started(turn: &str, id: &str) -> Value {
    json!({"method":"item/started","params":{"turnId":turn,"item":{
        "type":"mcpToolCall","id":id,"server":"cairn","tool":"run",
        "arguments":{"commands":[{"command":"bun run test"}]}
    }}})
}
fn mcp_call_completed(turn: &str, id: &str, result: &str) -> Value {
    json!({"method":"item/completed","params":{"turnId":turn,"item":{
        "type":"mcpToolCall","id":id,"server":"cairn","tool":"run","status":"completed",
        "result":{"content":[{"type":"text","text":result}]}
    }}})
}
fn agent_message(turn: &str, text: &str) -> Value {
    json!({"method":"item/completed","params":{"turnId":turn,
            "item":{"id":format!("msg-{text}"),"type":"agentMessage","text":text}}})
}
async fn count(db: &LocalDb, sql: &str) -> i64 {
    db.query_opt_i64(sql, ()).await.unwrap().unwrap_or(0)
}
async fn real_results(db: &LocalDb, id: &str, turn: &str) -> i64 {
    count(
        db,
        &format!(
            "SELECT COUNT(*) FROM events WHERE event_type='tool_result' AND turn_id='{turn}'
                   AND json_extract(data,'$.toolUseId')='{id}'
                   AND COALESCE(json_extract(data,'$.raw.synthetic'),0)=0"
        ),
    )
    .await
}
async fn goal_rollover_over_an_open_call(
    db: &Arc<LocalDb>,
    orch: &Orchestrator,
    late: Vec<Value>,
) -> String {
    let _requests = register_goal_provider(orch);
    let mut frames = vec![
        mcp_call_started("p1", "exec-late"),
        agent_message("p1", "OLD_FINAL"),
        json!({"method":"turn/completed","params":{"turn":{"id":"p1","status":"completed"}}}),
        json!({"method":"turn/started","params":{"turn":{"id":"p2"}}}),
        agent_message("p2", "NEW_TURN_TEXT"),
    ];
    frames.extend(late);
    read_notifications(orch, db, frames);
    text(db, "SELECT id FROM turns WHERE id<>'t'")
        .await
        .expect("the goal continuation is admitted as a second Cairn turn")
}
#[tokio::test(flavor = "multi_thread")]
async fn a_late_tool_completion_lands_on_its_original_turn_after_a_goal_continuation_starts() {
    let (db, orch) = persistent_codex_turn("codex-late-tool-completion", "").await;
    orch.turn_end_tails.set_inline(true);
    let t2 = goal_rollover_over_an_open_call(
        &db,
        &orch,
        vec![mcp_call_completed("p1", "exec-late", "LATE_RESULT")],
    )
    .await;
    assert_eq!(
        real_results(&db, "exec-late", "t").await,
        1,
        "the late completion is the call's one real answer, on its own turn"
    );
    assert_eq!(
        count(
            &db,
            "SELECT COUNT(*) FROM events WHERE turn_id='t' AND event_type='tool_result'
                   AND json_extract(data,'$.toolUseId')='exec-late'
                   AND json_extract(data,'$.toolResult') LIKE '%LATE_RESULT%'"
        )
        .await,
        1
    );
    assert_eq!(
        count(
            &db,
            &format!(
                "SELECT COUNT(*) FROM events WHERE turn_id='{t2}' AND event_type='tool_result'"
            )
        )
        .await,
        0,
        "the continuation gets no result for a call it never made"
    );
    assert_eq!(
        count(
            &db,
            "SELECT COUNT(*) FROM events WHERE turn_id='t' AND data LIKE '%NEW_TURN_TEXT%'"
        )
        .await,
        0
    );
    assert_eq!(
        count(
            &db,
            &format!(
                "SELECT COUNT(*) FROM events WHERE turn_id='{t2}' AND data LIKE '%NEW_TURN_TEXT%'"
            )
        )
        .await,
        1
    );
    assert_eq!(
        count(
            &db,
            "SELECT COUNT(*) FROM events WHERE turn_id='t' AND event_type='tool_result'
                   AND json_extract(data,'$.toolUseId')='exec-late'
                   AND json_extract(data,'$.raw.reason')='turn_ended'"
        )
        .await,
        1,
        "the turn's end answered the call it left open"
    );
    let note = cairn_core::internal::orchestrator::lifecycle::unanswered_calls::lost_calls_note(
        &db,
        "r",
        "t",
        &["turn_ended"],
    )
    .await
    .unwrap()
    .expect("the resume note lists the call");
    assert!(
        note.text()
            .contains("its result arrived after your turn ended: LATE_RESULT"),
        "{note:?}"
    );
    cairn_core::internal::orchestrator::lifecycle::unanswered_calls::set_aside_calls_open_at_turn_end(&orch, "r", "t");
    assert_eq!(
        count(
            &db,
            "SELECT COUNT(*) FROM events WHERE turn_id='t' AND event_type='tool_result'
                   AND json_extract(data,'$.toolUseId')='exec-late'"
        )
        .await,
        2,
        "a second settlement of `t` writes nothing"
    );
}
#[tokio::test(flavor = "multi_thread")]
async fn late_frames_the_gate_must_still_drop() {
    let (db, orch) = persistent_codex_turn("codex-late-frames-dropped", "").await;
    orch.turn_end_tails.set_inline(true);
    let t2 = goal_rollover_over_an_open_call(
            &db,
            &orch,
            vec![
                mcp_call_started("p1", "exec-p1-again"),
                agent_message("p1", "STALE_P1_TEXT"),
                json!({"method":"item/reasoning/delta","params":{"turnId":"p1","delta":"STALE_REASONING"}}),
                mcp_call_completed("p1", "exec-ghost", "GHOST_RESULT"),
                mcp_call_completed("p0", "exec-late", "WRONG_TURN_RESULT"),
                mcp_call_completed("p2", "exec-late", "LIVE_TURN_RESULT"),
                mcp_call_completed("p1", "exec-late", "LATE_RESULT"),
                mcp_call_completed("p1", "exec-late", "DUPLICATE_RESULT"),
            ],
        )
        .await;
    for dropped in [
        "exec-p1-again",
        "STALE_P1_TEXT",
        "STALE_REASONING",
        "GHOST_RESULT",
        "WRONG_TURN_RESULT",
        "LIVE_TURN_RESULT",
        "DUPLICATE_RESULT",
    ] {
        assert_eq!(
            count(
                &db,
                &format!("SELECT COUNT(*) FROM events WHERE data LIKE '%{dropped}%'")
            )
            .await,
            0,
            "{dropped} is not transcribed"
        );
    }
    assert_eq!(real_results(&db, "exec-late", "t").await, 1);
    assert_eq!(real_results(&db, "exec-late", &t2).await, 0);
}
fn spawn_reader(
    orch: &Orchestrator,
    db: &Arc<LocalDb>,
) -> (
    crossbeam_channel::Sender<Value>,
    std::thread::JoinHandle<()>,
) {
    let (tx, rx) = crossbeam_channel::unbounded();
    let (orch, db) = (orch.clone(), db.clone());
    let reader = std::thread::spawn(move || {
        CodexBackend::reader_thread_app_server(
            &orch,
            &orch.services.emitter,
            "r",
            Some("s".into()),
            rx,
            Arc::new(AppServerClient::for_test_scripted(
                vec![],
                Arc::new(Mutex::new(Vec::new())),
            )),
            Arc::new(Mutex::new(Some("p1".into()))),
            None,
            "codex".into(),
            db,
            None,
        );
    });
    (tx, reader)
}
async fn eventually<T>(mut probe: impl AsyncFnMut() -> Option<T>) -> T {
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(10);
    loop {
        if let Some(found) = probe().await {
            return found;
        }
        assert!(std::time::Instant::now() < deadline, "timed out");
        tokio::time::sleep(std::time::Duration::from_millis(20)).await;
    }
}
#[tokio::test(flavor = "multi_thread")]
async fn a_call_left_open_by_an_earlier_turn_does_not_hold_the_terminal_boundary() {
    let (db, orch) = persistent_codex_turn("codex-late-call-terminal-boundary", "").await;
    orch.turn_end_tails.set_inline(true);
    let _requests = register_goal_provider(&orch);
    let (tx, reader) = spawn_reader(&orch, &db);
    for frame in [
        mcp_call_started("p1", "exec-late"),
        json!({"method":"turn/completed","params":{"turn":{"id":"p1","status":"completed"}}}),
        json!({"method":"turn/started","params":{"turn":{"id":"p2"}}}),
    ] {
        tx.send(frame).unwrap();
    }
    let t2 = eventually(async || {
        orch.process_state
            .get_current_turn_id("r")
            .filter(|turn| turn != "t")
    })
    .await;
    orch.process_state
        .processes
        .lock()
        .unwrap()
        .get("r")
        .unwrap()
        .terminal_tool_called
        .store(true, std::sync::atomic::Ordering::Release);
    tx.send(mcp_call_started("p2", "exec-final")).unwrap();
    tx.send(mcp_call_completed("p2", "exec-final", "returned"))
        .unwrap();
    drop(tx);
    tokio::task::spawn_blocking(move || reader.join().unwrap())
        .await
        .unwrap();
    assert_eq!(
        text(
            &db,
            &format!("SELECT state || '/' || COALESCE(end_reason,'') FROM turns WHERE id='{t2}'")
        )
        .await
        .as_deref(),
        Some("complete/artifact_handoff"),
        "P2's own tool boundary hands off although exec-late is still open"
    );
}
#[tokio::test(flavor = "multi_thread")]
async fn a_retired_reader_records_no_late_completion() {
    let (db, orch) = persistent_codex_turn("codex-late-call-retired-reader", "").await;
    orch.turn_end_tails.set_inline(true);
    let (tx, reader) = spawn_reader(&orch, &db);
    tx.send(mcp_call_started("p1", "exec-old")).unwrap();
    eventually(async || {
        (count(
            &db,
            "SELECT COUNT(*) FROM events WHERE event_type='assistant' AND data LIKE '%exec-old%'",
        )
        .await
            == 1)
            .then_some(())
    })
    .await;
    orch.process_state
        .processes
        .lock()
        .unwrap()
        .register("r".into(), RunHandle::test_handle(Some("s"), Some("j")));
    tx.send(mcp_call_completed("p1", "exec-old", "OLD_RESULT"))
        .unwrap();
    drop(tx);
    tokio::task::spawn_blocking(move || reader.join().unwrap())
        .await
        .unwrap();
    assert_eq!(
        count(
            &db,
            "SELECT COUNT(*) FROM events WHERE data LIKE '%OLD_RESULT%'"
        )
        .await,
        0
    );
}
#[tokio::test(flavor = "multi_thread")]
async fn a_native_successor_after_the_terminal_handoff_is_fenced() {
    let (db, orch) = persistent_codex_turn("codex-terminal-boundary-owner", "").await;
    orch.turn_end_tails.set_inline(true);
    let requests = register_goal_provider(&orch);
    let identity = orch.process_state.capture_process_identity("r").unwrap();
    let owner = orch
        .process_state
        .capture_turn_owner_for_identity(&identity)
        .unwrap();
    let runtime = CodexBackend::session_runtime(
        &orch,
        "r",
        Some("s".into()),
        db.clone(),
        Arc::new(AppServerClient::for_test_scripted(
            vec![],
            Arc::new(Mutex::new(Vec::new())),
        )),
        None,
        None,
    );
    assert!(runtime.host.artifact_handoff(&identity, Some(&owner)));
    assert_eq!(
        turn_row(&db).await.as_deref(),
        Some("complete/artifact_handoff")
    );
    for _replay in 0..2 {
        let Some(GoalTurnAdmission::Deferred {
            predecessor_turn_id,
            fence,
        }) = admit_native_goal_turn(&orch, &db, "r", Some("s"), "p2", &identity).unwrap()
        else {
            panic!("a native successor after the handoff must be fenced");
        };
        assert_eq!(predecessor_turn_id, "t");
        assert_eq!(fence, GoalTurnFence::ArtifactHandoff);
    }
    assert!(!runtime.host.artifact_handoff(&identity, Some(&owner)));
    assert_eq!(
        db.query_opt_i64("SELECT COUNT(*) FROM turns", ())
            .await
            .unwrap(),
        Some(1)
    );
    assert_eq!(
        sent_methods(&requests)
            .iter()
            .filter(|method| *method == "turn/interrupt")
            .count(),
        2,
        "each fenced start reasserts the pause and interrupts exactly that turn"
    );
}
#[tokio::test(flavor = "multi_thread")]
async fn goal_admission_waits_on_the_turn_end_tail_only_after_an_ordinary_end() {
    use cairn_core::internal::orchestrator::lifecycle::test_hooks::{self, Seam};
    use std::time::Duration;
    for case in ["handoff", "ended", "running"] {
        let (db, orch) = persistent_codex_turn(&format!("codex-tail-wait-{case}"), "").await;
        orch.turn_end_tails.set_inline(true);
        let _requests = register_goal_provider(&orch);
        orch.turn_end_tails.set_inline(false);
        let identity = orch.process_state.capture_process_identity("r").unwrap();
        let owner = orch
            .process_state
            .capture_turn_owner_for_identity(&identity)
            .unwrap();
        let derived = match case {
            "ended" => "complete",
            _ => "running",
        };
        let (held_tx, held) = std::sync::mpsc::channel::<()>();
        let (release, release_rx) = std::sync::mpsc::channel::<()>();
        let (held_tx, release_rx) = (Mutex::new(held_tx), Mutex::new(release_rx));
        let hook_db = db.clone();
        let _hook = test_hooks::set(
            &orch.db.local,
            Seam::TurnEndTailStep("reduce_nodeless_child"),
            Arc::new(move || {
                let db = hook_db.clone();
                cairn_core_base::storage::run_db_blocking(move || async move {
                    db.execute("UPDATE jobs SET status = ?1 WHERE id = 'j'", (derived,))
                        .await
                        .map_err(|error| error.to_string())
                })
                .unwrap();
                let _ = held_tx.lock().unwrap().send(());
                let _ = release_rx
                    .lock()
                    .unwrap()
                    .recv_timeout(Duration::from_secs(10));
            }),
        );
        let reason =
            (case == "handoff").then_some(cairn_core::models::TurnEndReason::ArtifactHandoff);

        assert!(
            cairn_core::internal::orchestrator::lifecycle::transition_owned_completion_to_warm(
                &orch,
                &identity,
                Some(&owner),
                Some((cairn_core::models::TurnState::Complete, reason)),
            ),
            "{case}"
        );
        held.recv_timeout(Duration::from_secs(10))
            .expect("the tail is held after its recompute");
        let admission = {
            let (orch, db, identity) = (orch.clone(), db.clone(), identity.clone());
            std::thread::spawn(move || {
                admit_native_goal_turn(&orch, &db, "r", Some("s"), "p2", &identity)
            })
        };
        std::thread::sleep(Duration::from_millis(300));
        if case == "handoff" {
            assert!(
                admission.is_finished(),
                "a handoff's fence needs no tail: the reader does not wait"
            );
        } else {
            assert!(
                !admission.is_finished(),
                "{case}: the reader waits for the tail that writes the status"
            );
        }
        release.send(()).unwrap();
        let admitted = admission.join().unwrap().unwrap();
        match case {
            "handoff" => assert!(matches!(
                admitted,
                Some(GoalTurnAdmission::Deferred {
                    fence: GoalTurnFence::ArtifactHandoff,
                    ..
                })
            )),
            "ended" => assert!(matches!(
                admitted,
                Some(GoalTurnAdmission::Deferred {
                    fence: GoalTurnFence::JobEnded,
                    ..
                })
            )),
            _ => assert!(matches!(admitted, Some(GoalTurnAdmission::Admitted { .. }))),
        }
        let tails = orch.turn_end_tails.clone();
        tokio::task::spawn_blocking(move || tails.wait_idle())
            .await
            .unwrap();
    }
}
#[tokio::test(flavor = "multi_thread")]
async fn the_reader_drains_its_stream_while_the_turn_end_tail_is_held() {
    use cairn_core::internal::orchestrator::lifecycle::test_hooks::{self, Seam};
    use std::time::{Duration, Instant};
    let (db, orch) = persistent_codex_turn("codex-reader-tail-held", "").await;
    orch.turn_end_tails.set_inline(true);
    orch.turn_end_tails.set_inline(false);
    let (arrived_tx, arrived) = std::sync::mpsc::channel::<Instant>();
    let (release, release_rx) = std::sync::mpsc::channel::<()>();
    let (arrived_tx, release_rx) = (Mutex::new(arrived_tx), Mutex::new(release_rx));
    let _hook = test_hooks::set(
        &orch.db.local,
        Seam::TurnEndTailStep("recompute"),
        Arc::new(move || {
            let _ = arrived_tx.lock().unwrap().send(Instant::now());
            let _ = release_rx
                .lock()
                .unwrap()
                .recv_timeout(Duration::from_secs(20));
        }),
    );
    let mut notifications =
        vec![json!({"method":"turn/completed","params":{"turn":{"id":"p1","status":"completed"}}})];
    for n in 0..20 {
        notifications.push(json!({"method":"item/completed","params":{
            "turnId":"p1","item":{"type":"reasoning","id":format!("late-{n}")}
        }}));
    }

    let reader = {
        let (orch, db) = (orch.clone(), db.clone());
        std::thread::spawn(move || {
            read_notifications(&orch, &db, notifications);
            Instant::now()
        })
    };
    let tail_started = arrived
        .recv_timeout(Duration::from_secs(10))
        .expect("the tail reaches its held recompute");
    let deadline = Instant::now() + Duration::from_secs(5);
    while !reader.is_finished() {
        assert!(
            Instant::now() < deadline,
            "the reader is blocked behind its turn-end tail"
        );
        std::thread::sleep(Duration::from_millis(10));
    }
    let returned = reader.join().unwrap();
    assert!(
        returned.saturating_duration_since(tail_started) < Duration::from_secs(1),
        "the reader drained its stream {:?} after the tail started",
        returned.saturating_duration_since(tail_started)
    );
    assert_eq!(
        text(&db, "SELECT state FROM turns WHERE id='t'")
            .await
            .as_deref(),
        Some("complete"),
        "the reader settled the turn before handing off its tail"
    );
    let releases = orch.turn_end_tails.reader_releases();
    assert_eq!(releases.len(), 1, "one warm transition");
    assert!(
        releases[0] < Duration::from_millis(100),
        "the reader returned {:?} after its settle, with the tail held",
        releases[0]
    );

    release.send(()).unwrap();
    let tails = orch.turn_end_tails.clone();
    tokio::task::spawn_blocking(move || tails.wait_idle())
        .await
        .unwrap();
}
#[tokio::test(flavor = "multi_thread")]
async fn goal_admission_waits_out_its_tails_retries_and_refuses_an_unfinished_one() {
    use cairn_core::internal::orchestrator::lifecycle::test_hooks::{self, Seam};
    use std::time::Duration;
    for case in ["recovers", "never_finishes"] {
        let (db, orch) = persistent_codex_turn(&format!("codex-tail-retry-{case}"), "").await;
        orch.turn_end_tails.set_inline(true);
        let _requests = register_goal_provider(&orch);
        orch.turn_end_tails.set_inline(false);
        let failing = match case {
            "recovers" => {
                orch.turn_end_tails.inject_failure("missing_return", 1);
                "missing_return"
            }
            _ => {
                orch.turn_end_tails.inject_failure("recompute", usize::MAX);
                "recompute"
            }
        };
        let (failing_tx, failing_at) = std::sync::mpsc::channel::<()>();
        let failing_tx = Mutex::new(failing_tx);
        let _hook = test_hooks::set(
            &orch.db.local,
            Seam::TurnEndTailStep(failing),
            Arc::new(move || {
                let _ = failing_tx.lock().unwrap().send(());
            }),
        );
        let identity = orch.process_state.capture_process_identity("r").unwrap();
        let owner = orch
            .process_state
            .capture_turn_owner_for_identity(&identity)
            .unwrap();

        assert!(
            cairn_core::internal::orchestrator::lifecycle::transition_owned_completion_to_warm(
                &orch,
                &identity,
                Some(&owner),
                Some((cairn_core::models::TurnState::Complete, None)),
            )
        );
        failing_at
            .recv_timeout(Duration::from_secs(10))
            .expect("the tail reaches its failing step");
        let admission = {
            let (orch, db, identity) = (orch.clone(), db.clone(), identity.clone());
            std::thread::spawn(move || {
                admit_native_goal_turn(&orch, &db, "r", Some("s"), "p2", &identity)
            })
        };
        std::thread::sleep(Duration::from_millis(60));
        assert!(
            !admission.is_finished(),
            "{case}: the reader waits through the tail's backoff"
        );

        let decided = admission.join().unwrap();
        assert!(
            !orch.turn_end_tails.live_jobs().contains("j"),
            "{case}: the admission decided only once the lane ended"
        );
        if case == "recovers" {
            assert!(
                decided.is_ok(),
                "the retried tail finished, so the admission decides: {:?}",
                decided.as_ref().err()
            );
        } else {
            assert!(
                decided
                    .as_ref()
                    .is_err_and(|error| error.contains("stopped short")),
                "{:?}",
                decided.as_ref().err()
            );
            assert_eq!(
                db.query_opt_i64("SELECT COUNT(*) FROM turns", ())
                    .await
                    .unwrap(),
                Some(1),
                "no goal turn was admitted"
            );
        }
    }
}
const TURNS: &str = "SELECT COUNT(*) FROM turns";
const MARKERS: &str =
    "SELECT COUNT(*) FROM events WHERE event_type='system:codex_goal_turn_started'";
const SETTLE_BY_SHUTDOWN: &str =
    "UPDATE turns SET state='interrupted', end_reason='host_restart', ended_at=2 WHERE id='t';";

fn delivered_turn_is_over(admission: &Option<GoalTurnAdmission>) -> bool {
    matches!(
        admission,
        Some(GoalTurnAdmission::Ignored {
            reason: IgnoredStart::DeliveredTurnOver
        })
    )
}

fn usage_then_end() -> Vec<Value> {
    vec![
        json!({"method":"thread/tokenUsage/updated","params":{"turnId":"p1","tokenUsage":{
            "last":{"inputTokens":37,"outputTokens":3,"totalTokens":40},
            "total":{"inputTokens":37,"outputTokens":3}
        }}}),
        json!({"method":"turn/completed","params":{"turn":{"id":"p1","status":"completed"}}}),
    ]
}

const COUNTED_USAGE: &str = "SELECT COUNT(*) FROM events WHERE turn_id='t'
     AND event_type LIKE 'result:%' AND input_tokens=37 AND output_tokens=3";

#[tokio::test(flavor = "multi_thread")]
async fn a_goal_turn_announced_while_shutdown_ends_its_run_mints_nothing() {
    use cairn_core::internal::orchestrator::lifecycle::{
        stop_agents_for_host_shutdown,
        test_hooks::{self, Seam},
    };
    let (db, orch) = persistent_codex_turn("codex-goal-in-shutdown", "").await;
    orch.turn_end_tails.set_inline(true);
    let identity = orch.process_state.capture_process_identity("r").unwrap();
    let seen = Arc::new(Mutex::new(None));
    let _hook = test_hooks::set(&orch.db.local, Seam::ExitReasonRecorded, {
        let (orch, db, seen) = (orch.clone(), db.clone(), seen.clone());
        Arc::new(move || {
            assert!(orch.process_state.is_process_identity_current(&identity));
            let admission = admit_native_goal_turn(&orch, &db, "r", Some("s"), "p2", &identity);
            *seen.lock().unwrap() = Some(admission);
        })
    });
    let stops = stop_agents_for_host_shutdown(&orch, std::time::Duration::from_secs(30)).await;
    assert_eq!(stops.stopped, 1);
    let admission = seen
        .lock()
        .unwrap()
        .take()
        .expect("shutdown reaches the gap");
    assert!(matches!(
        admission,
        Ok(Some(GoalTurnAdmission::Ignored {
            reason: IgnoredStart::RunEnding
        }))
    ));
    assert_eq!(count(&db, TURNS).await, 1);
    assert_eq!(count(&db, MARKERS).await, 0);
    assert_eq!(
        turn_row(&db).await.as_deref(),
        Some("interrupted/host_restart")
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn a_delivered_turn_that_is_over_is_ignored_with_or_without_its_process() {
    for process_gone in [false, true] {
        let (db, orch) = persistent_codex_turn("codex-delivered-over", "").await;
        let identity = orch.process_state.capture_process_identity("r").unwrap();
        let owner = orch.process_state.capture_turn_owner("r", "t").unwrap();
        db.execute_script(SETTLE_BY_SHUTDOWN).await.unwrap();
        if process_gone {
            orch.process_state.processes.lock().unwrap().remove("r");
        }
        let admission = admit_native_goal_turn_for(
            &orch,
            &db,
            "r",
            Some("s"),
            "p1",
            &identity,
            ProviderTurnStart::Delivered(&owner),
        )
        .unwrap();
        assert!(delivered_turn_is_over(&admission), "gone: {process_gone}");
        assert_eq!(count(&db, TURNS).await, 1);
        assert_eq!(count(&db, MARKERS).await, 0);
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_delivered_turn_settled_while_admission_waits_for_the_launch_lock_is_ignored() {
    let (db, orch) = persistent_codex_turn("codex-delivered-lock-race", "").await;
    let identity = orch.process_state.capture_process_identity("r").unwrap();
    let owner = orch.process_state.capture_turn_owner("r", "t").unwrap();
    let (held_tx, held) = std::sync::mpsc::channel::<()>();
    let (release, release_rx) = std::sync::mpsc::channel::<()>();
    let holder = {
        let lock = orch.job_launch_lock("j");
        std::thread::spawn(move || {
            let _guard = lock.lock().unwrap();
            held_tx.send(()).unwrap();
            release_rx.recv().unwrap();
        })
    };
    held.recv().unwrap();
    let admission = {
        let (orch, db) = (orch.clone(), db.clone());
        std::thread::spawn(move || {
            admit_native_goal_turn_for(
                &orch,
                &db,
                "r",
                Some("s"),
                "p1",
                &identity,
                ProviderTurnStart::Delivered(&owner),
            )
        })
    };
    std::thread::sleep(std::time::Duration::from_millis(300));
    assert!(!admission.is_finished(), "admission waits for the lock");
    db.execute_script(SETTLE_BY_SHUTDOWN).await.unwrap();
    orch.process_state.processes.lock().unwrap().remove("r");
    release.send(()).unwrap();
    holder.join().unwrap();
    assert!(delivered_turn_is_over(&admission.join().unwrap().unwrap()));
    assert_eq!(count(&db, TURNS).await, 1);
    assert_eq!(count(&db, MARKERS).await, 0);
}

const YIELD_FOR_PERMISSION: &str =
    "UPDATE turns SET state='yielded', yield_reason='permission', ended_at=2 WHERE id='t';";

fn yield_as_admission_begins(
    orch: &Orchestrator,
    db: &Arc<LocalDb>,
) -> cairn_core::internal::orchestrator::lifecycle::test_hooks::HookGuard {
    use cairn_core::internal::orchestrator::lifecycle::test_hooks::{self, Seam};
    let (process, db) = (orch.process_state.clone(), db.clone());
    test_hooks::set(
        &orch.db.local,
        Seam::BeforeCodexTurnAdmits,
        Arc::new(move || {
            let db = db.clone();
            cairn_core_base::storage::run_db_blocking(move || async move {
                db.execute_script(YIELD_FOR_PERMISSION)
                    .await
                    .map_err(|error| error.to_string())
            })
            .unwrap();
            assert!(process.yield_for_host("r", "t"));
        }),
    )
}

async fn kept_its_one_turn(db: &LocalDb) {
    assert_eq!(count(db, TURNS).await, 1);
    assert_eq!(count(db, MARKERS).await, 0);
    assert_eq!(
        text(db, "SELECT current_turn_id FROM jobs WHERE id='j'")
            .await
            .as_deref(),
        Some("t")
    );
    assert_eq!(count(db, COUNTED_USAGE).await, 1);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_delivered_turn_that_yields_as_admission_begins_gets_no_second_turn() {
    let (db, orch) = persistent_codex_turn("codex-delivered-yields", "").await;
    orch.turn_end_tails.set_inline(true);
    let _hook = yield_as_admission_begins(&orch, &db);
    read_notifications(&orch, &db, usage_then_end());
    kept_its_one_turn(&db).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn an_opening_turn_that_yields_before_its_reader_attaches_gets_no_second_turn() {
    for as_admission_begins in [false, true] {
        opening_turn_yields(as_admission_begins).await;
    }
}

async fn opening_turn_yields(as_admission_begins: bool) {
    let (db, orch) = persistent_codex_turn("codex-opening-yields", "").await;
    orch.turn_end_tails.set_inline(true);
    let _hook = as_admission_begins.then(|| yield_as_admission_begins(&orch, &db));
    assert!(orch.process_state.end_turn("r"));
    let (held_tx, held) = std::sync::mpsc::channel::<()>();
    let (release, release_rx) = std::sync::mpsc::channel::<()>();
    let launch = {
        let lock = orch.job_launch_lock("j");
        std::thread::spawn(move || {
            let _guard = lock.lock().unwrap();
            held_tx.send(()).unwrap();
            release_rx.recv().unwrap();
        })
    };
    held.recv().unwrap();
    let reader = {
        let (orch, db) = (orch.clone(), db.clone());
        std::thread::spawn(move || read_notifications(&orch, &db, usage_then_end()))
    };
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(10);
    while count(
        &db,
        "SELECT COUNT(*) FROM events WHERE event_type='system:init'",
    )
    .await
        == 0
    {
        assert!(
            std::time::Instant::now() < deadline,
            "the reader never started"
        );
        tokio::time::sleep(std::time::Duration::from_millis(10)).await;
    }
    assert!(orch.process_state.begin_turn("r", "t"));
    if !as_admission_begins {
        db.execute_script(YIELD_FOR_PERMISSION).await.unwrap();
        assert!(orch.process_state.yield_for_host("r", "t"));
    }
    release.send(()).unwrap();
    tokio::task::spawn_blocking(move || {
        launch.join().unwrap();
        reader.join().unwrap();
    })
    .await
    .unwrap();
    kept_its_one_turn(&db).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_delivered_turn_never_attaches_to_another_turn_its_process_holds() {
    let (db, orch) = persistent_codex_turn("codex-delivered-elsewhere", "").await;
    let identity = orch.process_state.capture_process_identity("r").unwrap();
    let owner = orch.process_state.capture_turn_owner("r", "t").unwrap();
    assert!(orch.process_state.begin_turn("r", "successor"));
    let admission = admit_native_goal_turn_for(
        &orch,
        &db,
        "r",
        Some("s"),
        "p1",
        &identity,
        ProviderTurnStart::Delivered(&owner),
    )
    .unwrap();
    assert!(delivered_turn_is_over(&admission));
    assert_eq!(
        orch.process_state.get_current_turn_id("r").as_deref(),
        Some("successor")
    );
    assert_eq!(count(&db, TURNS).await, 1);
    assert_eq!(count(&db, MARKERS).await, 0);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_settled_delivered_turn_on_a_jobless_run_still_counts_its_usage() {
    let (db, orch) = persistent_codex_turn("codex-delivered-jobless", "").await;
    orch.turn_end_tails.set_inline(true);
    db.execute_script(format!(
        "UPDATE runs SET job_id=NULL WHERE id='r'; {SETTLE_BY_SHUTDOWN}"
    ))
    .await
    .unwrap();
    read_notifications(&orch, &db, usage_then_end());
    assert_eq!(count(&db, COUNTED_USAGE).await, 1);
    assert_eq!(count(&db, TURNS).await, 1);
    assert_eq!(count(&db, MARKERS).await, 0);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_settled_delivered_turn_does_not_wait_on_an_unsettled_tail() {
    use cairn_core::internal::orchestrator::lifecycle::test_hooks::{self, Seam};
    use std::time::Duration;
    let (db, orch) = persistent_codex_turn("codex-delivered-tail", "").await;
    let identity = orch.process_state.capture_process_identity("r").unwrap();
    let owner = orch.process_state.capture_turn_owner("r", "t").unwrap();
    let (held_tx, held) = std::sync::mpsc::channel::<()>();
    let (release, release_rx) = std::sync::mpsc::channel::<()>();
    let (held_tx, release_rx) = (Mutex::new(held_tx), Mutex::new(release_rx));
    orch.turn_end_tails.inject_failure("recompute", usize::MAX);
    let _hook = test_hooks::set(
        &orch.db.local,
        Seam::TurnEndTailStep("recompute"),
        Arc::new(move || {
            let _ = held_tx.lock().unwrap().send(());
            let _ = release_rx
                .lock()
                .unwrap()
                .recv_timeout(Duration::from_secs(20));
        }),
    );
    assert!(
        cairn_core::internal::orchestrator::lifecycle::transition_owned_completion_to_warm(
            &orch,
            &identity,
            Some(&owner),
            Some((cairn_core::models::TurnState::Complete, None)),
        )
    );
    held.recv_timeout(Duration::from_secs(10))
        .expect("the tail is held");
    assert!(orch.process_state.begin_turn("r", "t"));
    let reader = {
        let (orch, db) = (orch.clone(), db.clone());
        std::thread::spawn(move || read_notifications(&orch, &db, usage_then_end()))
    };
    let deadline = std::time::Instant::now() + Duration::from_secs(10);
    while count(&db, COUNTED_USAGE).await == 0 {
        assert!(
            std::time::Instant::now() < deadline,
            "the reader is blocked behind the tail"
        );
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    assert_eq!(
        text(&db, "SELECT status FROM runs WHERE id='r'")
            .await
            .as_deref(),
        Some("live")
    );
    assert_eq!(count(&db, TURNS).await, 1);
    drop(release);
    tokio::task::spawn_blocking(move || reader.join().unwrap())
        .await
        .unwrap();
    let tails = orch.turn_end_tails.clone();
    tokio::task::spawn_blocking(move || tails.wait_idle())
        .await
        .unwrap();
}

#[tokio::test(flavor = "multi_thread")]
async fn a_queued_goal_start_cannot_take_a_follow_up_delivered_after_the_handoff() {
    let (db, orch) = persistent_codex_turn("codex-handoff-follow-up-race", "").await;
    orch.turn_end_tails.set_inline(true);
    let requests = register_goal_provider(&orch);
    let identity = orch.process_state.capture_process_identity("r").unwrap();
    let owner = orch
        .process_state
        .capture_turn_owner_for_identity(&identity)
        .unwrap();
    let runtime = CodexBackend::session_runtime(
        &orch,
        "r",
        Some("s".into()),
        db.clone(),
        Arc::new(AppServerClient::for_test_scripted(
            vec![],
            Arc::new(Mutex::new(Vec::new())),
        )),
        None,
        None,
    );
    assert!(runtime.host.artifact_handoff(&identity, Some(&owner)));

    db.execute_script(
            "INSERT INTO turns(id,session_id,run_id,job_id,sequence,state,start_reason,created_at,started_at,updated_at)
               VALUES('t2','s','r','j',2,'running','message',2,2,2);
             UPDATE jobs SET current_turn_id='t2', status='running' WHERE id='j';",
        )
        .await
        .unwrap();
    assert!(orch.process_state.begin_turn("r", "t2"));
    orch.process_state.set_current_turn_id("r", Some("t2"));
    cairn_core::internal::backends::stdin::send_user_message(
        &orch.process_state,
        "r",
        &cairn_core::internal::agent_process::stdin::MessageContent::text("one more thing"),
        "s",
        None,
        cairn_models::interface::session::InputAuthor::Operator,
    )
    .unwrap();
    let sent_before = requests.lock().unwrap().len();

    let identity = orch.process_state.capture_process_identity("r").unwrap();
    for _replay in 0..2 {
        let Some(GoalTurnAdmission::Deferred {
            predecessor_turn_id,
            fence,
        }) = admit_native_goal_turn(&orch, &db, "r", Some("s"), "p2", &identity).unwrap()
        else {
            panic!("the stale goal start must not take the follow-up's turn");
        };
        assert_eq!(predecessor_turn_id, "t2");
        assert_eq!(fence, GoalTurnFence::Superseded);
    }
    assert_eq!(
        requests.lock().unwrap().len(),
        sent_before,
        "the stale start pauses nothing and interrupts nothing: {:?}",
        &requests.lock().unwrap()[sent_before..]
    );
    assert_eq!(
        db.query_opt_i64(
            "SELECT COUNT(*) FROM events WHERE id='codex-goal-turn:p2'",
            (),
        )
        .await
        .unwrap(),
        Some(0)
    );

    let Some(GoalTurnAdmission::Admitted { owner }) =
        admit_native_goal_turn(&orch, &db, "r", Some("s"), "p3", &identity).unwrap()
    else {
        panic!("the delivered turn's own start binds the follow-up");
    };
    assert_eq!(owner.turn_id(), "t2");
    assert_eq!(
        db.query_opt_i64("SELECT COUNT(*) FROM turns", ())
            .await
            .unwrap(),
        Some(2)
    );
}
#[tokio::test(flavor = "multi_thread")]
async fn a_terminal_tool_turn_still_completes_as_a_handoff() {
    let (db, orch) = persistent_codex_turn("codex-handoff-abort", "").await;
    orch.turn_end_tails.set_inline(true);
    orch.process_state
        .processes
        .lock()
        .unwrap()
        .get("r")
        .unwrap()
        .terminal_tool_called
        .store(true, std::sync::atomic::Ordering::Release);
    read_notifications(&orch, &db, vec![aborted("interrupted")]);
    assert_eq!(
        turn_row(&db).await.as_deref(),
        Some("complete/artifact_handoff")
    );
}
#[tokio::test(flavor = "multi_thread")]
async fn a_turn_that_completes_while_its_interrupt_is_in_flight_stays_complete() {
    let (db, orch) = persistent_codex_turn("codex-interrupt-completion-race", "").await;
    orch.turn_end_tails.set_inline(true);
    let (client, _) =
        client_that_interrupted(cairn_models::interface::session::InterruptCause::WatchdogPostTool);
    read_through(
        &orch,
        &db,
        client.clone(),
        vec![json!({"method":"turn/completed","params":{"turn":{"id":"p1","status":"completed"}}})],
    );
    assert_eq!(turn_row(&db).await.as_deref(), Some("complete/"));
    assert_eq!(client.take_interrupt_cause("p1"), None);
    assert_eq!(interrupted_record(&db).await, None);
}
// WHY: Interrupt attribution spans the reader, persisted lease and transcript.
#[tokio::test(flavor = "multi_thread")]
async fn codex_retry_notice_reaches_exact_lease_and_transcript() {
    use cairn_core::runs::watchdog_ledger::{claim_watchdog_recovery, get_watchdog_lease};

    let (db, orch) = persistent_codex_turn("codex-retry-lease-transcript", "").await;
    orch.turn_end_tails.set_inline(true);
    let (tx, rx) = crossbeam_channel::unbounded();
    let reader_orch = orch.clone();
    let reader_db = db.clone();
    let reader = std::thread::spawn(move || {
        CodexBackend::reader_thread_app_server(
            &reader_orch,
            &reader_orch.services.emitter,
            "r",
            Some("s".into()),
            rx,
            Arc::new(AppServerClient::for_test_scripted(
                vec![],
                Arc::new(Mutex::new(Vec::new())),
            )),
            Arc::new(Mutex::new(Some("p1".into()))),
            None,
            "codex".into(),
            reader_db,
            None,
        );
    });
    tx.send(json!({"method":"turn/started","params":{"turn":{"id":"p1"}}}))
        .unwrap();
    for (thread, turn) in [
        ("native-thread", None),
        ("native-thread", Some("retired")),
        ("other-thread", Some("p1")),
        ("native-thread", Some("p1")),
    ] {
        tx.send(json!({
            "method": "error",
            "params": {"threadId": thread, "turnId": turn, "willRetry": true,
                "error":{"codexErrorInfo":"serverOverloaded", "message":"retry after 350 seconds"}}
        }))
        .unwrap();
    }
    let lines_sql = "SELECT COUNT(*) FROM events
            WHERE event_type='system:message' AND json_extract(data,'$.raw.kind')='codex_provider_retry'";
    tokio::time::timeout(std::time::Duration::from_secs(5), async {
        while db.query_opt_i64(lines_sql, ()).await.unwrap() == Some(0) {
            tokio::time::sleep(std::time::Duration::from_millis(5)).await;
        }
    })
    .await
    .unwrap();
    let lease = get_watchdog_lease(&db, "r", "s", "p1")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(lease.retry_category(), Some("server_overloaded"));
    assert_eq!(
        lease.phase_deadline_at - lease.last_provider_progress_at,
        600
    );
    assert!(
        !claim_watchdog_recovery(&db, &lease.identity, lease.last_provider_progress_at + 351)
            .await
            .unwrap(),
        "the old silence cut cannot claim the renewed lease"
    );
    assert_eq!(db.query_opt_i64(lines_sql, ()).await.unwrap(), Some(1));
    assert_eq!(
        text(
            &db,
            "SELECT turn_id || '/' || json_extract(data,'$.content')
                FROM events WHERE json_extract(data,'$.raw.kind')='codex_provider_retry'"
        )
        .await
        .as_deref(),
        Some("t/OpenAI is overloaded; Codex is retrying")
    );

    tx.send(json!({"method":"item/agentMessage/delta","params":{
        "threadId":"native-thread", "turnId":"p1", "itemId":"msg", "delta":"The response arrived."
    }}))
    .unwrap();
    tx.send(json!({"method":"turn/completed","params":{"turn":{"id":"p1","status":"completed"}}}))
        .unwrap();
    drop(tx);
    reader.join().unwrap();
    assert_eq!(turn_row(&db).await.as_deref(), Some("complete/"));
    let lease = get_watchdog_lease(&db, "r", "s", "p1")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(lease.retry_category(), None);
}

const CAPACITY: &str = "Selected model is at capacity. Please try a different model.";
#[tokio::test(flavor = "multi_thread")]
async fn a_late_terminal_callback_for_a_superseded_turn_leaves_the_run_and_its_cause_alone() {
    let stale = |turn: &str| {
        vec![
            json!({"method": "error", "params": {
                "turnId": turn,
                "error": {"message": "refresh_token_reused"},
                "willRetry": false,
            }}),
            json!({"method": "turn/completed", "params": {"turn": {"id": turn, "status": "failed"}}}),
            json!({"method": "turn/aborted", "params": {"turnId": turn, "reason": "interrupted"}}),
        ]
    };
    let (db, orch) = persistent_codex_turn(
        "codex-superseded-terminal",
        "UPDATE jobs SET parent_job_id='pj' WHERE id='j';",
    )
    .await;
    orch.turn_end_tails.set_inline(true);
    read_notifications(&orch, &db, stale("p0"));
    assert_eq!(
        text(
            &db,
            "SELECT status || '/' || COALESCE(error_message,'none') FROM runs WHERE id='r'"
        )
        .await
        .as_deref(),
        Some("live/none"),
        "a superseded turn's callbacks neither end the run nor give it a cause"
    );
    assert_eq!(turn_row(&db).await.as_deref(), Some("running/"));

    let (db, orch) = persistent_codex_turn(
        "codex-current-terminal",
        "UPDATE jobs SET parent_job_id='pj' WHERE id='j';",
    )
    .await;
    orch.turn_end_tails.set_inline(true);
    read_notifications(&orch, &db, stale("p1"));
    assert_eq!(
        text(
            &db,
            "SELECT status || '/' || COALESCE(error_message,'none') FROM runs WHERE id='r'"
        )
        .await
        .as_deref(),
        Some("crashed/Codex error: refresh_token_reused"),
        "the current turn's fatal error fails the task with its cause"
    );
}
#[tokio::test(flavor = "multi_thread")]
async fn a_recipe_planner_refused_for_capacity_keeps_its_process_and_retries_on_it() {
    let (db, orch) = persistent_codex_turn(
        "codex-capacity-recipe-planner",
        "UPDATE jobs SET recipe_node_id='planner' WHERE id='j';",
    )
    .await;
    orch.turn_end_tails.set_inline(true);
    read_notifications(
        &orch,
        &db,
        vec![
            json!({"method":"item/agentMessage/delta","params":{"turnId":"p1","delta":"Read the plan."}}),
            provider_error(CAPACITY),
        ],
    );

    assert_eq!(
        text(
            &db,
            "SELECT state || '/' || COALESCE(end_reason,'') FROM turns WHERE id='t'"
        )
        .await
        .as_deref(),
        Some("interrupted/provider_failure"),
        "a provider refusal is not a crash"
    );
    assert_eq!(
        text(&db, "SELECT status FROM runs WHERE id='r'")
            .await
            .as_deref(),
        Some("live"),
        "the run keeps its live process"
    );
    assert!(
        orch.process_state.is_warm("r"),
        "the process is parked warm"
    );
    assert_eq!(
            text(&db, "SELECT start_reason || '/' || state || '/' || session_id FROM turns WHERE predecessor_id='t'").await.as_deref(),
            Some("retry/pending/s"),
            "one retry is reserved on the same session"
        );
    assert_eq!(
        text(&db, "SELECT backend_id FROM sessions WHERE id='s'")
            .await
            .as_deref(),
        Some("native-thread")
    );
    assert_eq!(
        db.query_opt_i64(
            "SELECT COUNT(*) FROM events WHERE data LIKE '%selected_model_capacity_retry%'",
            (),
        )
        .await
        .unwrap(),
        Some(1),
        "the retry is announced once"
    );
}
#[tokio::test(flavor = "multi_thread")]
async fn a_delegated_agent_refused_for_capacity_retries_instead_of_failing() {
    let (db, orch) = persistent_codex_turn(
        "codex-capacity-delegated",
        "UPDATE jobs SET parent_job_id='pj' WHERE id='j';",
    )
    .await;
    orch.turn_end_tails.set_inline(true);
    read_notifications(&orch, &db, vec![provider_error(CAPACITY)]);

    assert_eq!(
        text(
            &db,
            "SELECT state || '/' || COALESCE(end_reason,'') FROM turns WHERE id='t'"
        )
        .await
        .as_deref(),
        Some("interrupted/provider_failure")
    );
    assert_ne!(
        text(&db, "SELECT status FROM jobs WHERE id='j'")
            .await
            .as_deref(),
        Some("failed"),
        "a retry is still owed, so the child has not failed"
    );
    assert_eq!(
        text(
            &db,
            "SELECT start_reason FROM turns WHERE predecessor_id='t'"
        )
        .await
        .as_deref(),
        Some("retry")
    );
}
#[tokio::test(flavor = "multi_thread")]
async fn a_delegated_agent_whose_capacity_retries_are_spent_holds_and_its_parent_waits() {
    use cairn_attention::wakes::provider_limits::{
        load_active_provider_limit_holds, SUPPLY_RECHECK_SECS,
    };
    use cairn_core::internal::orchestrator::wakes::resolve_provider_limit_hold;
    use cairn_core::messages::delivery::{describe_hold, Hold};

    let (db, orch) = persistent_codex_turn(
        "codex-capacity-delegated-spent",
        "UPDATE jobs SET parent_job_id='pj' WHERE id='j';",
    )
    .await;
    orch.turn_end_tails.set_inline(true);
    db.execute_script(
            "INSERT INTO turns(id,session_id,job_id,sequence,state,start_reason,created_at,updated_at) VALUES('t0','s','j',-2,'interrupted','initial',0,0);
             INSERT INTO turns(id,session_id,job_id,sequence,predecessor_id,state,start_reason,created_at,updated_at) VALUES('ta','s','j',-1,'t0','interrupted','retry',0,0);
             INSERT INTO turns(id,session_id,job_id,sequence,predecessor_id,state,start_reason,created_at,updated_at) VALUES('tb','s','j',0,'ta','interrupted','retry',0,0);
             UPDATE turns SET start_reason='retry', predecessor_id='tb' WHERE id='t';
             INSERT INTO issues(id,project_id,number,title,status,progress,attention,created_at,updated_at) VALUES('i','p',1,'I','active','active','none',1,1);
             INSERT INTO executions(id,recipe_id,issue_id,project_id,status,started_at,seq) VALUES('e','recipe','i','p','running',1,1);
             INSERT INTO sessions(id,job_id,backend,status,sequence,created_at,updated_at) VALUES('ps','pj','codex','open',1,1,1);
             INSERT INTO turns(id,session_id,job_id,sequence,state,yield_reason,start_reason,created_at,updated_at) VALUES('pt','ps','pj',1,'yielded','dependency_wait','initial',1,1);
             UPDATE jobs SET current_turn_id='pt',current_session_id='ps' WHERE id='pj';
             INSERT INTO delegated_packets(execution_id,id,seq,parent_job_id,parent_turn_id,result_artifact_job_id,status,spec,created_at) VALUES('e','packet','1','pj','pt','j','running','{}',1);",
        )
        .await
        .unwrap();
    read_notifications(&orch, &db, vec![provider_error(CAPACITY)]);

    assert_eq!(
        text(
            &db,
            "SELECT state || '/' || COALESCE(yield_reason,'') FROM turns WHERE id='t'"
        )
        .await
        .as_deref(),
        Some("yielded/provider_limit"),
        "spent retries hold the turn, not fail it"
    );
    assert_eq!(
        db.query_opt_i64("SELECT COUNT(*) FROM turns WHERE predecessor_id='t'", ())
            .await
            .unwrap(),
        Some(0),
        "no fourth retry"
    );
    assert_ne!(
        text(&db, "SELECT status FROM jobs WHERE id='j'")
            .await
            .as_deref(),
        Some("failed")
    );
    assert_eq!(
        text(
            &db,
            "SELECT status FROM delegated_packets WHERE id='packet'"
        )
        .await
        .as_deref(),
        Some("running"),
        "the packet is not resolved, so the parent is not told the child is gone"
    );
    assert!(orch.process_state.is_warm("r"), "the process stays warm");

    let holds = load_active_provider_limit_holds(&db).await.unwrap();
    let [hold] = holds.as_slice() else {
        panic!("one active hold owns the yielded head: {holds:?}");
    };
    assert_eq!(
        (hold.job_id.as_str(), hold.turn_id.as_deref()),
        ("j", Some("t"))
    );
    assert_eq!(hold.retry_not_before, None, "no reset is inferred");
    let due = hold.updated_at + SUPPLY_RECHECK_SECS;
    assert_eq!(hold.next_due_at(), Some(due), "a bounded re-check");
    let line = orch
        .job_provider_hold("j")
        .await
        .expect("the child's chat shows its hold");
    assert_eq!(
        (line.resumes_at, line.rechecks_at),
        (None, Some(due)),
        "the hold says when it asks again, as state rather than a transcript row"
    );
    assert_eq!(
        db.query_opt_i64("SELECT COUNT(*) FROM events WHERE data LIKE '%holdId%'", ())
            .await
            .unwrap(),
        Some(0),
        "arming writes no transcript row"
    );

    assert_eq!(
        describe_hold(&db, "j").await,
        Some(Hold::ProviderLimit {
            retry_not_before: None,
            gate: None,
        }),
        "the child reads as held"
    );
    assert_eq!(
        describe_hold(&db, "pj").await,
        Some(Hold::Tasks { pending: 1 }),
        "the parent reads as waiting on it"
    );

    assert!(
        !resolve_provider_limit_hold(&orch, hold, due - 1)
            .await
            .unwrap(),
        "nothing releases it before the re-check"
    );
    assert!(
        resolve_provider_limit_hold(&orch, hold, due).await.unwrap(),
        "the re-check releases it"
    );
    assert_eq!(
            text(
                &db,
                "SELECT t.start_reason || '/' || t.session_id FROM jobs j JOIN turns t ON t.id=j.current_turn_id WHERE j.id='j'"
            )
            .await
            .as_deref(),
            Some("wait_resolved/s"),
            "it resumes on the same session"
        );
}
#[tokio::test(flavor = "multi_thread")]
async fn a_fatal_provider_error_ends_the_turn_not_the_process() {
    let (db, orch) = persistent_codex_turn("codex-fatal-top-level", "").await;
    orch.turn_end_tails.set_inline(true);
    read_notifications(
        &orch,
        &db,
        vec![provider_error("stream disconnected before completion")],
    );

    assert_eq!(
        text(
            &db,
            "SELECT state || '/' || COALESCE(end_reason,'') FROM turns WHERE id='t'"
        )
        .await
        .as_deref(),
        Some("interrupted/provider_failure")
    );
    assert_eq!(
        text(&db, "SELECT status FROM runs WHERE id='r'")
            .await
            .as_deref(),
        Some("live")
    );
    assert!(orch.process_state.is_warm("r"));
    let errors = text(
            &db,
            "SELECT group_concat(json_extract(data,'$.content'), ' | ') FROM events WHERE event_type='system:error'",
        )
        .await
        .unwrap_or_default();
    assert!(errors.contains("stream disconnected"), "{errors}");
    assert_eq!(
        text(
            &db,
            "SELECT COALESCE(exit_reason, '') FROM runs WHERE id='r'"
        )
        .await
        .as_deref(),
        Some(""),
        "no exit is recorded for a process that did not exit"
    );
}
#[tokio::test(flavor = "multi_thread")]
async fn a_turn_completed_right_after_a_tool_result_is_not_a_crash() {
    let (db, orch) = persistent_codex_turn(
        "codex-post-tool-complete",
        "UPDATE jobs SET recipe_node_id='planner' WHERE id='j';",
    )
    .await;
    orch.turn_end_tails.set_inline(true);
    read_notifications(
        &orch,
        &db,
        vec![json!({"method":"turn/completed","params":{"turn":{"id":"p1","status":"completed"}}})],
    );

    assert_eq!(
        text(
            &db,
            "SELECT state || '/' || COALESCE(end_reason,'') FROM turns WHERE id='t'"
        )
        .await
        .as_deref(),
        Some("complete/")
    );
    assert_eq!(
        text(&db, "SELECT status FROM runs WHERE id='r'")
            .await
            .as_deref(),
        Some("live")
    );
    assert!(orch.process_state.is_warm("r"));
}
#[tokio::test]
async fn nodeless_run_does_not_enter_goal_turn_admission() {
    let db = Arc::new(cairn_core_base::storage::migrated_test_db("nodeless-goal-admission").await);
    db.execute(
        "INSERT INTO runs (id, status, created_at, updated_at)
               VALUES ('project-chat', 'live', 1, 1)",
        (),
    )
    .await
    .unwrap();

    assert_eq!(goal_job_id_for_run(&db, "project-chat").unwrap(), None);
    assert!(
        goal_job_id_for_run(&db, "missing-run").is_err(),
        "a missing run remains fail-closed"
    );
}
