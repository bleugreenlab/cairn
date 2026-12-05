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
