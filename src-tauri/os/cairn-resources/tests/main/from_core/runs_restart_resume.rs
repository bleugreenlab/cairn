//! Moved from cairn-core `runs/restart_resume_tests.rs`.

use cairn_core::internal::agent_process::orphan::RecordingProcessTable;
use cairn_core::internal::agent_process::process::RunHandle;
use cairn_core::runs::queries::restart_resume_tests::*;
use std::sync::{Arc, Mutex};

/// Codex's app-server reports a different terminal frame. Neither an aborted
/// turn nor a success racing teardown can overwrite the host's restart cause.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn shutdown_codex_terminal_frames_preserve_restart_and_resume_once() {
    for terminal in [
        serde_json::json!({"method":"turn/aborted","params":{"turnId":"p1","reason":"interrupted"}}),
        serde_json::json!({"method":"turn/completed","params":{"turn":{"id":"p1","status":"completed"}}}),
    ] {
        let (orch, db, prompts, _backend) = host("shutdown-codex-frames").await;
        seed_node_job(&db, "j", 1, "active").await;
        seed_turn(
            &db,
            "turn-j",
            "j",
            Some("r-j"),
            1,
            "running",
            "initial",
            None,
        )
        .await;
        db.execute_script(
            "UPDATE sessions SET backend='codex', backend_id='native-thread' WHERE id='s-j'",
        )
        .await
        .unwrap();
        let mut handle = RunHandle::test_handle(Some("s-j"), Some("j"));
        handle.begin_turn("turn-j");
        orch.process_state
            .register_process("r-j".into(), handle)
            .unwrap();
        // As in production, the reader binds the turn while its process is
        // registered; shutdown then removes the handle before frames drain.
        let (tx, rx) = crossbeam_channel::unbounded();
        let reader_orch = orch.clone();
        let reader_db = db.clone();
        let reader = tokio::task::spawn_blocking(move || {
            cairn_core::internal::backends::codex::CodexBackend::reader_thread_app_server(
                &reader_orch,
                &reader_orch.services.emitter,
                "r-j",
                Some("s-j".into()),
                rx,
                Arc::new(
                    cairn_models::codex::app_server::AppServerClient::for_test_scripted(
                        vec![],
                        Arc::new(Mutex::new(Vec::new())),
                    ),
                ),
                Arc::new(Mutex::new(Some("p1".into()))),
                None,
                "codex".into(),
                reader_db,
                None,
            );
        });
        let reader_started = std::time::Instant::now();
        while db
            .query_opt_i64(
                "SELECT COUNT(*) FROM events WHERE run_id='r-j' AND event_type='system:init'",
                (),
            )
            .await
            .unwrap()
            != Some(1)
        {
            assert!(
                reader_started.elapsed() < std::time::Duration::from_secs(30),
                "reader never bound its turn"
            );
            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        }
        let stopped = cairn_core::internal::orchestrator::lifecycle::stop_agents_for_host_shutdown(
            &orch,
            std::time::Duration::from_secs(30),
        )
        .await;
        assert_eq!(stopped.stopped, 1);
        // Aborts with no usage intentionally omit their result event. Supply
        // usage so both terminal shapes exercise late result attribution.
        let counts = serde_json::json!({"totalTokens":12,"inputTokens":10,"cachedInputTokens":0,"outputTokens":2,"reasoningOutputTokens":0});
        tx.send(serde_json::json!({"method":"thread/tokenUsage/updated","params":{"threadId":"native-thread","tokenUsage":{"total":counts,"last":counts}}})).unwrap();
        tx.send(terminal).unwrap();
        drop(tx);
        reader.await.unwrap();
        assert_eq!(settlement(&db, "turn-j").await, "interrupted/host_restart");
        assert_eq!(db.query_opt_i64(
            "SELECT COUNT(*) FROM events WHERE run_id='r-j' AND event_type LIKE 'result:%' AND turn_id='turn-j'", (),
        ).await.unwrap(), Some(1));
        let boot = chrono::Utc::now().timestamp() + 10;
        let (orch, _restarted_backend) = reboot(&orch, prompts);
        let restarted = orch.clone();
        let summary = tokio::task::spawn_blocking(move || {
            cairn_core::runs::queries::reconcile_stale_runs(
                &restarted,
                restarted.services.emitter.as_ref(),
                boot,
                &RecordingProcessTable::default(),
            );
            cairn_core::runs::queries::resume_jobs_interrupted_by_restart(&restarted, boot)
        })
        .await
        .unwrap();
        assert_eq!((summary.selected, summary.admitted), (1, 1), "{summary:?}");
        assert_eq!(launched_turns(&db, "j").await.len(), 1);
        assert_eq!(resume(&orch).await.selected, 0);
    }
}
