//! Moved from cairn-core `orchestrator/lifecycle/warm_completion_tests.rs`.

use cairn_core::internal::agent_process::process::RunHandle;
use cairn_core::internal::orchestrator::lifecycle::warm_completion_tests::*;
use std::sync::{Arc, Mutex};

/// Drive the publication boundary, not a fabricated unowned database head.
/// The emitter runs after the predecessor settles but before its occupancy is
/// released. A launch admitted there must not be erased by that release.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn completion_publication_cannot_erase_an_attention_successors_occupancy() {
    let db = test_db().await;
    db.execute_script(
        "INSERT INTO workspaces(id,name,created_at,updated_at) VALUES('w','W',1,1);
         INSERT INTO projects(id,workspace_id,name,key,repo_path,created_at,updated_at) VALUES('p','w','P','p','/tmp/p',1,1);
         INSERT INTO issues(id,project_id,number,title,status,created_at,updated_at) VALUES('i','p',1,'I','active',1,1);
         INSERT INTO jobs(id,project_id,issue_id,status,node_name,uri_segment,current_session_id,model,created_at,updated_at)
           VALUES('j','p','i','running','builder','builder','s','opus',1,1);
         INSERT INTO sessions(id,job_id,backend,backend_id,status,sequence,created_at,updated_at)
           VALUES('s','j','claude','native-thread','open',1,1,1);
         INSERT INTO runs(id,job_id,project_id,session_id,status,started_at,start_mode,created_at,updated_at)
           VALUES('r','j','p','s','live',2,'fresh',1,3);
         INSERT INTO turns(id,session_id,run_id,job_id,sequence,state,start_reason,created_at,started_at,updated_at)
           VALUES('t','s','r','j',1,'running','initial',1,2,3);
         UPDATE jobs SET current_turn_id='t' WHERE id='j';
         INSERT INTO messages(id,channel_type,sender_run_id,sender_name,content,created_at)
           VALUES('m','direct','peer','peer','please inspect the successor',2);
         INSERT INTO message_recipients(message_id,position,recipient_job_id,recipient_run_id,created_at)
           VALUES('m',0,'j','r',2);",
    ).await.unwrap();
    let (orch, emitter) = test_orchestrator_with_emitter(db, None);
    let queued = orch.clone();
    tokio::task::spawn_blocking(move || {
        cairn_core::messages::delivery::enqueue_direct_push_with_operator_trigger(
            &queued,
            "j",
            "m",
            cairn_core::messages::queued::Delivery::Queue,
            None,
        )
    })
    .await
    .unwrap()
    .unwrap();
    struct Capture(Arc<Mutex<Vec<u8>>>);
    impl std::io::Write for Capture {
        fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
            self.0.lock().unwrap().extend_from_slice(bytes);
            Ok(bytes.len())
        }
        fn flush(&mut self) -> std::io::Result<()> {
            Ok(())
        }
    }
    let sent = Arc::new(Mutex::new(Vec::new()));
    let mut handle = RunHandle::new(
        Arc::new(Mutex::new(None)),
        Arc::new(Mutex::new(Some(
            cairn_models::session::claude::ClaudeControl::boxed(Box::new(Capture(sent.clone()))),
        ))),
        Some("s".into()),
        Some("j".into()),
    );
    handle.model = Some("opus".into());
    handle.begin_turn("t");
    orch.process_state
        .processes
        .lock()
        .unwrap()
        .register("r".into(), handle);
    orch.process_state.set_current_turn_id("r", Some("t"));

    let launched = Arc::new(Mutex::new(None));
    let callback_launch = launched.clone();
    let callback_orch = orch.clone();
    *emitter.on_db_change.lock().unwrap() = Some(Box::new(move || {
        if cairn_core::internal::orchestrator::lifecycle::common::turn_state(&callback_orch, "t")
            .as_deref()
            != Some("complete")
        {
            return false;
        }
        let lock = callback_orch.job_launch_lock("j");
        assert!(
            lock.try_lock().is_ok(),
            "publication callbacks must run after releasing launch authority"
        );
        // Synchronously force the previously legal ordering:
        // settlement -> successor attach -> predecessor clear. No timing or
        // scheduler luck is involved, and a lock regression fails, not hangs.
        *callback_launch.lock().unwrap() =
            Some(cairn_core::internal::execution::jobs::continue_job_impl(
                cairn_core::internal::execution::jobs::WakeCause::Addressed,
                &callback_orch,
                "j",
                None,
                None,
                None,
            ));
        true
    }));
    let finishing = orch.clone();
    tokio::task::spawn_blocking(move || {
        let (tx, rx) = crossbeam_channel::unbounded();
        tx.send(serde_json::json!({
            "method": "turn/completed",
            "params": {"turn": {"id": "provider-predecessor", "status": "completed"}}
        }))
        .unwrap();
        tx.send(serde_json::json!({
            "method": "turn/started",
            "params": {"turn": {"id": "provider-successor"}}
        }))
        .unwrap();
        drop(tx);
        cairn_core::internal::backends::codex::CodexBackend::reader_thread_app_server(
            &finishing,
            &finishing.services.emitter,
            "r",
            Some("s".into()),
            rx,
            Arc::new(
                cairn_models::codex::app_server::AppServerClient::for_test_scripted(
                    vec![],
                    Arc::new(Mutex::new(Vec::new())),
                ),
            ),
            Arc::new(Mutex::new(Some("provider-predecessor".into()))),
            None,
            "codex".into(),
            finishing.db.local.clone(),
            None,
        );
    })
    .await
    .unwrap();
    let run = launched
        .lock()
        .unwrap()
        .take()
        .expect("settlement published")
        .expect("attention continuation launches");
    assert_eq!(run.id, "r", "reuse the retained process");
    let head = orch
        .db
        .local
        .query_opt_text("SELECT current_turn_id FROM jobs WHERE id='j'", ())
        .await
        .unwrap()
        .unwrap();
    assert_ne!(head, "t");
    let error = orch
        .db
        .local
        .query_opt_text(
            "SELECT data FROM events WHERE event_type='system:error' ORDER BY sequence LIMIT 1",
            (),
        )
        .await
        .unwrap();
    assert!(
        error.is_none(),
        "the scripted reader must admit the attention successor without watchdog failure: {error:?}"
    );
    assert_eq!(turn_state(&orch, "t").await, "complete");
    assert_eq!(turn_state(&orch, &head).await, "running");
    let current = orch.process_state.get_current_turn_id("r");
    assert_eq!(
        current.as_deref(),
        Some(head.as_str()),
        "the reader must retain the real attention successor's owner"
    );
    let sent = String::from_utf8(sent.lock().unwrap().clone()).unwrap();
    assert_eq!(
        sent.matches("please inspect the successor").count(),
        1,
        "the attention prompt is delivered exactly once: {sent}"
    );
    assert_eq!(
        orch.db
            .local
            .query_opt_i64("SELECT COUNT(*) FROM runs WHERE job_id='j'", (),)
            .await
            .unwrap(),
        Some(1),
        "no replacement run"
    );
    assert_eq!(
        orch.db
            .local
            .query_opt_i64("SELECT COUNT(*) FROM sessions WHERE job_id='j'", (),)
            .await
            .unwrap(),
        Some(1),
        "no replacement session"
    );
    assert_eq!(
        orch.db
            .local
            .query_opt_text(
                "SELECT turn_id FROM events WHERE id='codex-goal-turn:provider-successor'",
                (),
            )
            .await
            .unwrap()
            .as_deref(),
        Some(head.as_str())
    );
    assert_eq!(
        orch.db
            .local
            .query_opt_i64("SELECT COUNT(*) FROM turns WHERE job_id='j'", (),)
            .await
            .unwrap(),
        Some(2)
    );
    assert_eq!(
        orch.db
            .local
            .query_opt_i64(
                "SELECT COUNT(*) FROM events WHERE turn_id=?1 AND event_type='attention:briefing'",
                (head,),
            )
            .await
            .unwrap(),
        Some(1)
    );
}

/// cairn/9404, through the real Codex app-server reader: the model issues
/// `run {waitFor}` (an `mcpToolCall` item that never completes), the callback
/// reaches the real handler, and Codex sends `turn/completed` while the wait
/// is still inside its inline budget. The wait must survive the turn: a
/// durable wait row exists for the call, the call is answered in the
/// transcript, and when the duration elapses its result reaches the job as
/// a notice and a turn starts to carry it. Before the fix none of that
/// happened: no row, no answer, no wake.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn codex_completing_a_turn_over_an_inline_wait_keeps_the_wait_and_wakes_the_job() {
    use cairn_core::internal::callback::types::McpCallbackRequest;
    use cairn_core::internal::runs::batches::types::{WaitDuration, WaitFor};
    use std::time::Duration;

    let db = test_db().await;
    seed_top_level_run(&db, "r", "j", "t", "none").await;
    db.execute_script(
        "INSERT INTO sessions(id,job_id,backend,backend_id,status,sequence,created_at,updated_at)
           VALUES('s','j','codex','native-thread','open',1,1,1);
         UPDATE jobs SET current_session_id='s',model='gpt-5.5' WHERE id='j';
         UPDATE runs SET session_id='s',project_id='p-attn',issue_id='i-attn' WHERE id='r';
         UPDATE turns SET session_id='s' WHERE id='t';",
    )
    .await
    .unwrap();
    let (orch, emitter) = test_orchestrator_with_emitter(db, None);
    let client = Arc::new(
        cairn_models::codex::app_server::AppServerClient::for_test_scripted(
            vec![Ok(serde_json::json!({"result":{"goal":null}})); 32],
            Arc::new(Mutex::new(Vec::new())),
        ),
    );
    let provider_turn = Arc::new(Mutex::new(None));
    let stdin = cairn_models::session::codex::CodexControl::new(
        client.clone(),
        "native-thread".into(),
        "/tmp/prj".into(),
        None,
        None,
        None,
        provider_turn.clone(),
    );
    let mut handle = RunHandle::new(
        Arc::new(Mutex::new(None)),
        Arc::new(Mutex::new(Some(Box::new(stdin)))),
        Some("s".into()),
        Some("j".into()),
    );
    handle.backend = Some("codex".into());
    handle.model = Some("gpt-5.5".into());
    handle.begin_turn("t");
    orch.process_state
        .processes
        .lock()
        .unwrap()
        .register("r".into(), handle);

    let (tx, rx) = crossbeam_channel::unbounded();
    let reader_orch = orch.clone();
    let reader_turn = provider_turn.clone();
    let _reader = tokio::task::spawn_blocking(move || {
        cairn_core::internal::backends::codex::CodexBackend::reader_thread_app_server(
            &reader_orch,
            &reader_orch.services.emitter,
            "r",
            Some("s".into()),
            rx,
            client,
            reader_turn,
            None,
            "gpt-5.5".into(),
            reader_orch.db.local.clone(),
            None,
        );
    });
    tx.send(serde_json::json!({"method":"turn/started","params":{"turn":{"id":"P"}}}))
        .unwrap();
    tokio::time::timeout(Duration::from_secs(5), async {
        while provider_turn.lock().unwrap().as_deref() != Some("P") {
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("the reader starts P under t");

    // The model's call, as Codex reports it: started, never completed.
    let arguments = serde_json::json!({"commands": [{"waitFor": {"duration": "2s"}}]});
    tx.send(
        serde_json::json!({"method":"item/started","params":{"turnId":"P","item":{
            "id":"exec-wait","type":"mcpToolCall","server":"cairn","tool":"run",
            "arguments": arguments.clone()
        }}}),
    )
    .unwrap();
    let call_count = |sql: &'static str| {
        let orch = orch.clone();
        async move {
            orch.db
                .local
                .query_opt_i64(sql, ())
                .await
                .unwrap()
                .unwrap_or(0)
        }
    };
    tokio::time::timeout(Duration::from_secs(5), async {
        while call_count(
            "SELECT COUNT(*) FROM events WHERE event_type='assistant' AND data LIKE '%exec-wait%'",
        )
        .await
            == 0
        {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("the call is in the transcript");

    // Its callback reaches the real handler and waits inline.
    let request: McpCallbackRequest = serde_json::from_value(serde_json::json!({
        "cwd":"/tmp/prj","run_id":"r","tool":"run","payload": arguments,
        "tool_use_id":"exec-wait"
    }))
    .unwrap();
    let call = cairn_common::task::spawn({
        let orch = orch.clone();
        async move {
            let wait = WaitFor::Duration {
                duration: WaitDuration::Human("2s".into()),
            };
            cairn_mcp::handlers::owned_wait::handle_owned_wait(&orch, &request, &wait, &[]).await
        }
    });
    tokio::time::sleep(Duration::from_millis(300)).await;
    assert!(!call.is_finished(), "the wait is inside its inline budget");

    // Codex completes the turn without completing the call.
    tx.send(serde_json::json!({"method":"turn/completed","params":{"turn":{"id":"P","status":"completed"}}}))
        .unwrap();
    tokio::time::timeout(Duration::from_secs(15), async {
        while emitter.events_named("run-turn-completed").is_empty() {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("the turn completes");
    assert_eq!(turn_state(&orch, "t").await, "complete");

    assert_eq!(
        call_count("SELECT COUNT(*) FROM agent_waits WHERE tool_use_id='exec-wait'").await,
        1,
        "the accepted wait is kept past its turn"
    );
    assert_eq!(
        call_count(
            "SELECT COUNT(*) FROM events WHERE event_type='tool_result' AND json_extract(data,'$.toolUseId')='exec-wait'",
        )
        .await,
        1,
        "the ended call is answered once"
    );
    tokio::time::timeout(Duration::from_secs(5), call)
        .await
        .expect("the handler returns once the wait is kept")
        .unwrap();

    // The duration elapses: the result reaches the job as one notice, and a
    // turn starts to carry it.
    tokio::time::timeout(Duration::from_secs(15), async {
        while call_count(
            "SELECT COUNT(*) FROM suppressed_wakes WHERE job_id='j' AND source_kind='durable_wait' AND content LIKE '%elapsed%'",
        )
        .await
            == 0
        {
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
    })
    .await
    .expect("the wait's result reaches the job");
    tokio::time::timeout(Duration::from_secs(15), async {
        while call_count("SELECT COUNT(*) FROM turns WHERE job_id='j' AND sequence>1").await == 0 {
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
    })
    .await
    .expect("a turn starts to carry the wait's result");
    assert_eq!(
        call_count(
            "SELECT COUNT(*) FROM suppressed_wakes WHERE job_id='j' AND source_kind='durable_wait'"
        )
        .await,
        1,
        "exactly one notice"
    );
    assert_eq!(
        call_count("SELECT COUNT(*) FROM turns WHERE job_id='j' AND sequence>1").await,
        1,
        "exactly one turn carries it"
    );
}
