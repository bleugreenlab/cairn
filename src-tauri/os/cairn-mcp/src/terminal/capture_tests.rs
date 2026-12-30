use cairn_common::executor_protocol::{
    ExecutorMessage, ResidencyFence, ResidentProcessEvent, ResidentProcessEventKind,
    ResidentProcessStatus,
};
use cairn_core::internal::fleet::DispatchFleetExt as _;
use cairn_core::internal::orchestrator::Orchestrator;
use cairn_core_base::execution_outputs::{announce_in_terminal, emit_terminal_data};
use cairn_core_base::services::OutputRing;
use cairn_core_base::storage::RowExt;
use cairn_uri::CairnResource;
use std::sync::{Arc, Mutex};

use super::fake_executor_tests::{
    pre_start_cell, recovery_state, restart_the_runner, spawn_node_terminal, StatefulExecutor,
};
use super::finalize::{finalize_session_capture, finalize_terminal_session, live_capture};
use super::fixtures_tests::{seed, test_orchestrator_with_emitter, test_terminal_target};
use super::recovery::RestartPolicy;

#[tokio::test]
async fn retained_capture_preserves_resolution_cause_from_terminal_row() {
    for reason in ["issue resolved: merged", "issue resolved: closed"] {
        let db = Arc::new(
            cairn_core_base::storage::migrated_test_db("capture-resolution-cause.db").await,
        );
        seed(&db).await;
        db.execute(
            "UPDATE job_terminals SET exit_reason=?1 WHERE id='t'",
            (reason.to_string(),),
        )
        .await
        .unwrap();
        db.execute_script(
            "INSERT INTO execution_outputs(id,terminal_id,job_id,project_id,slug,owner_uri,expiry_basis,created_at,updated_at)
                 VALUES('output','t','j','p','run-1','cairn://p/p/7/2/builder/terminal/run-1/output','resolution',1,1);"
        ).await.unwrap();
        let record = finalize_session_capture(
            db,
            cairn_core_base::execution_outputs::CaptureRoots::home_only(),
            "s1".into(),
            None,
            Some(143),
            None,
        )
        .await
        .unwrap()
        .unwrap();
        assert_eq!(record.exit_reason.as_deref(), Some(reason));
        assert_eq!(record.exit_code, Some(143));
        assert_eq!(
            record.capture, "incomplete",
            "no live capture is not complete output"
        );
    }
}

#[test]
fn emit_terminal_data_tees_into_the_log() {
    use cairn_core_base::services::testing::CapturingEmitter;

    let output_id = cairn_core_base::execution_outputs::mint_output_id();
    let emitter = CapturingEmitter::new();
    let buffer = Arc::new(Mutex::new(OutputRing::default()));
    let log = Arc::new(Mutex::new(Some(
        cairn_core_base::execution_outputs::TerminalLog::open(&output_id),
    )));

    let denial = "\r\nDenied by agent fence policy (fence: deny): touch /etc/x\r\n";
    emit_terminal_data(&emitter, "sess", denial, &buffer, &log);
    if let Ok(mut guard) = log.lock() {
        if let Some(l) = guard.as_mut() {
            l.flush();
        }
    }

    let buffered: Vec<u8> = buffer.lock().unwrap().iter().copied().collect();
    assert!(String::from_utf8_lossy(&buffered).contains("Denied by agent fence policy"));
    let logged = cairn_core_base::execution_outputs::read_capture(&output_id).unwrap();
    assert!(
        String::from_utf8_lossy(&logged).contains("Denied by agent fence policy"),
        "synthetic fence message must persist to the capture"
    );
    cairn_core_base::execution_outputs::remove_capture_file(&output_id);
}

#[tokio::test(flavor = "multi_thread")]
async fn an_exit_after_teardown_released_the_row_still_finalizes_its_capture() {
    let db = cairn_core_base::storage::migrated_test_db("term_late_exit_capture.db").await;
    let (orch, _emitter) = test_orchestrator_with_emitter(db);
    seed(&orch.db.local).await;
    let (target, fence) = test_terminal_target("headless-green");
    let executor = StatefulExecutor::attach(&orch, pre_start_cell(&fence));
    let session = spawn_node_terminal(&orch, target, "cargo test").await;
    executor.post();
    let uri = cairn_uri::build_node_terminal_uri("p", 7, 2, "builder", "headless-green");
    assert!(announce_in_terminal(
        &orch.pty_state,
        &*orch.services.emitter,
        &session,
        "Compiling cairn-core\r\n"
    ));
    assert!(announce_in_terminal(
        &orch.pty_state,
        &*orch.services.emitter,
        &session,
        "test result: FAILED. 3 failed\r\n"
    ));

    orch.db
        .local
        .execute("DELETE FROM job_terminals WHERE job_id = 'j'", ())
        .await
        .unwrap();
    let (late_orch, late_session, late_uri) = (orch.clone(), session.clone(), uri.clone());
    let finalized = tokio::task::spawn_blocking(move || {
        finalize_terminal_session(
            &late_orch,
            &late_session,
            Some(100),
            &Arc::new(Mutex::new(OutputRing::default())),
            "cargo test",
            Some("j".into()),
            "headless-green",
            &late_uri,
            None,
        )
    })
    .await
    .unwrap();
    assert!(
        finalized,
        "the capture transitioned although its row is gone"
    );

    let record =
        cairn_core_base::execution_outputs::load_newest_for_terminal_uri(&orch.db.local, &uri)
            .await
            .unwrap()
            .expect("the record outlives the row");
    assert_eq!(record.capture, "complete");
    assert_eq!(record.exit_code, Some(100));
    let path = cairn_core_base::execution_outputs::CaptureRoots::configured(&orch.config_dir)
        .record_path(&record)
        .unwrap();
    let captured = std::fs::read_to_string(path).unwrap();
    assert!(captured.contains("test result: FAILED"), "{captured:?}");
    executor.task.abort();
}

fn deliver(
    orch: &Orchestrator,
    link: u64,
    fence: &ResidencyFence,
    session: &str,
    process_generation: u64,
    event: ResidentProcessEventKind,
) {
    orch.fleet.handle_executor_message(
        "colocated",
        link,
        ExecutorMessage::ResidentProcessEvent {
            event: ResidentProcessEvent {
                holder: fence.holder.clone(),
                incarnation_id: fence.incarnation_id.clone(),
                cell_epoch: fence.cell_epoch,
                process_key: session.to_string(),
                process_generation,
                event,
            },
        },
    );
}

fn pty_chunk(sequence: u64, text: &str) -> ResidentProcessEventKind {
    ResidentProcessEventKind::Output {
        sequence,
        stream: cairn_common::executor_protocol::ResidentProcessStream::Pty,
        data: text.as_bytes().to_vec(),
    }
}

fn pty_end(sequence: u64) -> ResidentProcessEventKind {
    ResidentProcessEventKind::OutputEnded {
        sequence,
        still_open: false,
    }
}

fn pty_exit(exit_code: i32) -> ResidentProcessEventKind {
    ResidentProcessEventKind::State {
        status: ResidentProcessStatus::Exited {
            exit_signal: None,
            finished_at_unix_ms: 2,
            exit_code: Some(exit_code),
            restartable: true,
            executor_lost: false,
            evidence: None,
        },
    }
}

fn process_generation(executor: &StatefulExecutor, session: &str) -> u64 {
    executor.cell.lock().unwrap().occupancy.processes[session].generation
}

async fn settled_capture(
    orch: &Orchestrator,
    uri: &str,
) -> cairn_core_base::execution_outputs::OutputRecord {
    for _ in 0..100 {
        if let Some(record) =
            cairn_core_base::execution_outputs::load_newest_for_terminal_uri(&orch.db.local, uri)
                .await
                .unwrap()
        {
            if !record.is_capturing() {
                return record;
            }
        }
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
    }
    panic!("the capture under {uri} never settled");
}

fn captured_text(record: &cairn_core_base::execution_outputs::OutputRecord) -> String {
    String::from_utf8_lossy(&cairn_core_base::execution_outputs::read_capture(&record.id).unwrap())
        .into_owned()
}

async fn captured_text_at(orch: &Orchestrator, uri: &str) -> String {
    let Some(CairnResource::ExecutionOutput { owner }) = cairn_uri::parse_uri(uri) else {
        panic!("expected an execution output address: {uri}");
    };
    let capture =
        cairn_core_base::execution_outputs::read_owner(orch.output_access(), &owner, None)
            .await
            .unwrap()
            .unwrap();
    String::from_utf8(capture.bytes).unwrap()
}

#[tokio::test(flavor = "multi_thread")]
async fn an_exit_that_overtakes_the_end_of_output_is_never_recorded_complete() {
    let db = cairn_core_base::storage::migrated_test_db("term_overtaken_exit.db").await;
    let (orch, _emitter) = test_orchestrator_with_emitter(db);
    seed(&orch.db.local).await;
    let (target, fence) = test_terminal_target("overtaken");
    let executor = StatefulExecutor::attach(&orch, pre_start_cell(&fence));
    let session = spawn_node_terminal(&orch, target, "cargo test").await;
    executor.post();
    let generation = process_generation(&executor, &session);
    let link = executor.generation;
    let uri = cairn_uri::build_node_terminal_uri("p", 7, 2, "builder", "overtaken");

    deliver(
        &orch,
        link,
        &fence,
        &session,
        generation,
        pty_chunk(1, "Compiling\r\n"),
    );
    deliver(&orch, link, &fence, &session, generation, pty_exit(0));
    deliver(
        &orch,
        link,
        &fence,
        &session,
        generation,
        pty_chunk(2, "STRAGGLER\r\n"),
    );

    let record = settled_capture(&orch, &uri).await;
    assert_eq!(record.capture, "incomplete");
    let captured = captured_text(&record);
    assert!(captured.contains("Compiling"), "{captured:?}");
    assert!(!captured.contains("STRAGGLER"), "{captured:?}");
}

#[tokio::test(flavor = "multi_thread")]
async fn an_executor_predating_the_output_end_leaves_completeness_unreported() {
    let db = cairn_core_base::storage::migrated_test_db("term_unreported_end.db").await;
    let (orch, _emitter) = test_orchestrator_with_emitter(db);
    seed(&orch.db.local).await;
    let (target, fence) = test_terminal_target("older");
    let executor = StatefulExecutor::attach_predating_output_end(&orch, pre_start_cell(&fence));
    let session = spawn_node_terminal(&orch, target, "cargo test").await;
    executor.post();
    let generation = process_generation(&executor, &session);
    let link = executor.generation;
    let uri = cairn_uri::build_node_terminal_uri("p", 7, 2, "builder", "older");

    deliver(
        &orch,
        link,
        &fence,
        &session,
        generation,
        pty_chunk(1, "OLDER_SENTINEL\r\n"),
    );
    deliver(&orch, link, &fence, &session, generation, pty_exit(0));

    let record = settled_capture(&orch, &uri).await;
    assert_eq!(record.capture, "unreported", "{:?}", record.capture_note);
    assert_eq!(record.capture_note, None);
    assert!(captured_text(&record).contains("OLDER_SENTINEL"));
}

#[tokio::test(flavor = "multi_thread")]
async fn an_exit_at_the_drain_bound_names_the_output_still_open() {
    let db = cairn_core_base::storage::migrated_test_db("term_drain_bound.db").await;
    let (orch, _emitter) = test_orchestrator_with_emitter(db);
    seed(&orch.db.local).await;
    let (target, fence) = test_terminal_target("held-open");
    let executor = StatefulExecutor::attach(&orch, pre_start_cell(&fence));
    let session = spawn_node_terminal(&orch, target, "cargo test &").await;
    executor.post();
    let generation = process_generation(&executor, &session);
    let link = executor.generation;
    let uri = cairn_uri::build_node_terminal_uri("p", 7, 2, "builder", "held-open");

    deliver(
        &orch,
        link,
        &fence,
        &session,
        generation,
        pty_chunk(1, "BACKGROUNDED\r\n"),
    );
    deliver(
        &orch,
        link,
        &fence,
        &session,
        generation,
        ResidentProcessEventKind::OutputEnded {
            sequence: 1,
            still_open: true,
        },
    );
    deliver(&orch, link, &fence, &session, generation, pty_exit(0));

    let record = settled_capture(&orch, &uri).await;
    assert_eq!(record.capture, "incomplete");
}

#[tokio::test(flavor = "multi_thread")]
async fn a_merge_teardown_of_a_live_terminal_keeps_its_final_output_at_the_notified_uri() {
    let db = cairn_core_base::storage::migrated_test_db("term_merge_teardown_live.db").await;
    let (orch, _emitter) = test_orchestrator_with_emitter(db);
    seed(&orch.db.local).await;
    // WHY: a resolved issue's own nodes are not woken by design, so the
    // subscriber sits on another, still-active issue.
    orch.db
        .local
        .execute_script(
            "
                INSERT INTO issues(id, project_id, number, title, status, progress, attention, created_at, updated_at) VALUES('i2','p',8,'Waiting','active','active','none',1,1);
                INSERT INTO executions(id, recipe_id, issue_id, project_id, status, started_at, seq) VALUES('e2','rec','i2','p','running',1,1);
                INSERT INTO jobs(id, execution_id, recipe_node_id, issue_id, project_id, node_name, uri_segment, branch, status, current_session_id, created_at, updated_at) VALUES('j2','e2','builder','i2','p','builder','builder','agent/waiting','running','s2',1,1);
                INSERT INTO sessions(id, job_id, backend, status, sequence, created_at, updated_at) VALUES('s2','j2','claude','open',1,1,1);
                INSERT INTO runs(id, project_id, issue_id, job_id, session_id, status, created_at, updated_at) VALUES('r2','p','i2','j2','s2','live',1,1);
                INSERT INTO turns(id, session_id, run_id, job_id, sequence, state, start_reason, created_at, started_at, updated_at) VALUES('t2','s2','r2','j2',1,'running','initial',1,1,1);
                UPDATE jobs SET current_turn_id = 't2' WHERE id = 'j2';
                ",
        )
        .await
        .unwrap();
    let (target, fence) = test_terminal_target("headless-green");
    let executor = StatefulExecutor::attach(&orch, pre_start_cell(&fence));
    let session = spawn_node_terminal(&orch, target, "cargo test").await;
    executor.post();
    let generation = process_generation(&executor, &session);
    let link = executor.generation;
    let uri = cairn_uri::build_node_terminal_uri("p", 7, 2, "builder", "headless-green");
    cairn_core::internal::orchestrator::wakes::subscribe_one_shot(
        &orch.db.local,
        "j2",
        "process",
        Some(&uri),
        Some(&[cairn_core::internal::orchestrator::wakes::FACT_KIND_TERMINAL_EXIT.to_string()]),
        "agent",
    )
    .await
    .unwrap();
    deliver(
        &orch,
        link,
        &fence,
        &session,
        generation,
        pty_chunk(1, "EARLY_SENTINEL Compiling cairn-core\r\n"),
    );

    orch.db
        .local
        .execute(
            "UPDATE issues SET status = 'merged', completed_at = 1000 WHERE id = 'i'",
            (),
        )
        .await
        .unwrap();
    cairn_core::execution::teardown::settle_issue_resources_for_test(
        &orch,
        "i",
        0,
        cairn_core::transitions::Resolution::Merged,
    )
    .await;
    cairn_core::execution::teardown::cleanup_issue_jobs(
        &orch,
        cairn_core::execution::teardown::TeardownScope::Issue {
            issue_id: "i".into(),
            generation: 0,
        },
        cairn_core::execution::teardown::TeardownReason::Merged,
    )
    .await
    .unwrap();
    let rows: i64 = orch
        .db
        .local
        .query_opt(
            "SELECT COUNT(*) FROM job_terminals WHERE job_id = 'j' AND session_id = ?1 AND status != 'exited'",
            (session.clone(),),
            |row| row.i64(0),
        )
        .await
        .unwrap()
        .unwrap();
    assert!(
        rows > 0,
        "teardown retains the terminal until exit is proven"
    );
    let capturing =
        cairn_core_base::execution_outputs::load_newest_for_terminal_uri(&orch.db.local, &uri)
            .await
            .unwrap()
            .expect("the pending output is retained");
    assert_eq!(capturing.capture, "capturing");

    deliver(
        &orch,
        link,
        &fence,
        &session,
        generation,
        pty_chunk(2, "test result: FAILED. 3 failed\r\nFINAL_SENTINEL\r\n"),
    );
    deliver(&orch, link, &fence, &session, generation, pty_end(2));
    deliver(&orch, link, &fence, &session, generation, pty_exit(100));

    let record = settled_capture(&orch, &uri).await;
    assert_eq!(record.capture, "complete", "{:?}", record.capture_note);
    assert_eq!(record.exit_code, Some(100));
    assert_eq!(record.resolved_at, Some(1000));
    let exited_at = record.exited_at.unwrap();
    assert_eq!(
        record.expires_at,
        Some(exited_at.max(1000) + cairn_core_base::execution_outputs::RETENTION_SECS)
    );

    let notices: Vec<String> = orch
        .db
        .local
        .query_all(
            "SELECT content FROM messages WHERE channel_type='direct' AND id IN (SELECT message_id FROM message_recipients WHERE recipient_run_id = 'r2')",
            (),
            |row| row.text(0),
        )
        .await
        .unwrap();
    let notice = notices
        .iter()
        .find(|content| content.contains("headless-green"))
        .unwrap_or_else(|| panic!("the exit was notified: {notices:?}"));
    let retained = record.retained_uri();
    assert!(notice.contains(&retained), "{notice}");

    let output = captured_text_at(&orch, &retained).await;
    assert!(output.contains("EARLY_SENTINEL"), "{output}");
    assert!(output.contains("FINAL_SENTINEL"), "{output}");
}

#[tokio::test(flavor = "multi_thread")]
async fn chunks_lost_while_the_link_was_down_make_the_capture_incomplete() {
    let db = cairn_core_base::storage::migrated_test_db("term_link_gap.db").await;
    let (orch, _emitter) = test_orchestrator_with_emitter(db);
    seed(&orch.db.local).await;
    let (target, fence) = test_terminal_target("flaky");
    let executor = StatefulExecutor::attach(&orch, pre_start_cell(&fence));
    let session = spawn_node_terminal(&orch, target, "cargo test").await;
    executor.post();
    let generation = process_generation(&executor, &session);
    let old_link = executor.generation;
    let uri = cairn_uri::build_node_terminal_uri("p", 7, 2, "builder", "flaky");
    deliver(
        &orch,
        old_link,
        &fence,
        &session,
        generation,
        pty_chunk(1, "FIRST\r\n"),
    );

    let cell = executor.cell.lock().unwrap().clone();
    drop(executor);
    let executor = StatefulExecutor::attach(&orch, cell);
    let link = executor.generation;
    assert_ne!(link, old_link, "the link reconnected");
    deliver(
        &orch,
        old_link,
        &fence,
        &session,
        generation,
        pty_chunk(2, "STALE\r\n"),
    );
    deliver(
        &orch,
        link,
        &fence,
        &session,
        generation,
        pty_chunk(4, "LAST_SENTINEL\r\n"),
    );
    deliver(&orch, link, &fence, &session, generation, pty_end(4));
    deliver(&orch, link, &fence, &session, generation, pty_exit(0));

    let record = settled_capture(&orch, &uri).await;
    assert_eq!(record.capture, "incomplete");
    let captured = captured_text(&record);
    assert!(
        captured.contains("FIRST") && captured.contains("LAST_SENTINEL"),
        "{captured:?}"
    );
    assert!(!captured.contains("STALE"), "{captured:?}");
}

#[tokio::test(flavor = "multi_thread")]
async fn events_delivered_twice_are_captured_once() {
    let db = cairn_core_base::storage::migrated_test_db("term_duplicate_events.db").await;
    let (orch, _emitter) = test_orchestrator_with_emitter(db);
    seed(&orch.db.local).await;
    let (target, fence) = test_terminal_target("echoed");
    let executor = StatefulExecutor::attach(&orch, pre_start_cell(&fence));
    let session = spawn_node_terminal(&orch, target, "cargo test").await;
    executor.post();
    let generation = process_generation(&executor, &session);
    let link = executor.generation;
    let uri = cairn_uri::build_node_terminal_uri("p", 7, 2, "builder", "echoed");

    for _ in 0..2 {
        deliver(
            &orch,
            link,
            &fence,
            &session,
            generation,
            pty_chunk(1, "ONCE_SENTINEL\r\n"),
        );
    }
    for _ in 0..2 {
        deliver(&orch, link, &fence, &session, generation, pty_end(1));
    }
    deliver(&orch, link, &fence, &session, generation, pty_exit(0));
    let record = settled_capture(&orch, &uri).await;
    deliver(&orch, link, &fence, &session, generation, pty_exit(1));

    assert_eq!(record.capture, "complete", "{:?}", record.capture_note);
    assert_eq!(captured_text(&record).matches("ONCE_SENTINEL").count(), 1);
    let after = cairn_core_base::execution_outputs::load(&orch.db.local, &record.id)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        after.exit_code,
        Some(0),
        "the repeated exit settled nothing"
    );
    assert_eq!(after.exited_at, record.exited_at);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_capture_the_disk_refused_is_never_recorded_complete() {
    let db = cairn_core_base::storage::migrated_test_db("term_refused_capture.db").await;
    let (orch, _emitter) = test_orchestrator_with_emitter(db);
    seed(&orch.db.local).await;
    let (target, fence) = test_terminal_target("diskfull");
    let executor = StatefulExecutor::attach(&orch, pre_start_cell(&fence));
    let session = spawn_node_terminal(&orch, target, "cargo test").await;
    executor.post();
    let generation = process_generation(&executor, &session);
    let link = executor.generation;
    let uri = cairn_uri::build_node_terminal_uri("p", 7, 2, "builder", "diskfull");

    let output_id = live_capture(&orch, &session).unwrap().id;
    let record = cairn_core_base::execution_outputs::load(&orch.db.local, &output_id)
        .await
        .unwrap()
        .unwrap();
    let path = cairn_core_base::execution_outputs::CaptureRoots::configured(&orch.config_dir)
        .record_path(&record)
        .unwrap();
    std::fs::remove_file(&path).unwrap();
    std::fs::create_dir_all(&path).unwrap();
    let log = orch.pty_state.sessions.lock().unwrap()[&session]
        .lock()
        .unwrap()
        .output_log
        .clone()
        .unwrap();
    *log.lock().unwrap() = Some(cairn_core_base::execution_outputs::TerminalLog::open(
        &output_id,
    ));

    deliver(
        &orch,
        link,
        &fence,
        &session,
        generation,
        pty_chunk(1, "UNWRITTEN\r\n"),
    );
    deliver(&orch, link, &fence, &session, generation, pty_end(1));
    deliver(&orch, link, &fence, &session, generation, pty_exit(0));

    let record = settled_capture(&orch, &uri).await;
    std::fs::remove_dir_all(&path).unwrap();
    assert_eq!(record.capture, "incomplete");
}

#[tokio::test(flavor = "multi_thread")]
async fn a_terminal_re_adopted_after_a_runner_restart_keeps_one_record_through_its_exit() {
    let db = cairn_core_base::storage::migrated_test_db("term_readopt_retained.db").await;
    let (orch, _emitter) = test_orchestrator_with_emitter(db);
    seed(&orch.db.local).await;
    let (mut target, fence) = test_terminal_target("survivor");
    target.restart_policy = RestartPolicy::Never;
    let executor = StatefulExecutor::attach(&orch, pre_start_cell(&fence));
    let session = spawn_node_terminal(&orch, target, "cargo test").await;
    executor.post();
    let generation = process_generation(&executor, &session);
    let link = executor.generation;
    let uri = cairn_uri::build_node_terminal_uri("p", 7, 2, "builder", "survivor");
    deliver(
        &orch,
        link,
        &fence,
        &session,
        generation,
        pty_chunk(1, "BEFORE_RESTART\r\n"),
    );
    let before =
        cairn_core_base::execution_outputs::load_newest_for_terminal_uri(&orch.db.local, &uri)
            .await
            .unwrap()
            .unwrap();

    restart_the_runner(&orch).await;
    assert_eq!(
        crate::terminal_host::reconcile_terminal_lifecycle_with(&orch, false)
            .await
            .unwrap(),
        1
    );
    let adopted = recovery_state(&orch.db.local, "survivor").await;
    assert_eq!(adopted.status, "running");
    assert_eq!(adopted.session_id, session, "the same process, re-adopted");

    deliver(
        &orch,
        link,
        &fence,
        &session,
        generation,
        pty_chunk(7, "AFTER_RESTART FINAL_SENTINEL\r\n"),
    );
    deliver(&orch, link, &fence, &session, generation, pty_end(7));
    deliver(&orch, link, &fence, &session, generation, pty_exit(3));

    let record = settled_capture(&orch, &uri).await;
    assert_eq!(record.id, before.id, "one record across the restart");
    assert_eq!(record.exit_code, Some(3));
    assert_eq!(record.capture, "incomplete");
    let output = captured_text_at(&orch, &before.retained_uri()).await;
    assert!(output.contains("BEFORE_RESTART"), "{output}");
    assert!(output.contains("FINAL_SENTINEL"), "{output}");
}
