use cairn_core::internal::orchestrator::lifecycle::unanswered_calls::{
    is_wait_call, lost_calls_note, open_call_names, render_lost_calls, resend_hint, CallEffect,
    LostCalls, CALL_ANSWERS_SQL, HOST_RESTART_REASON, PROCESS_LOST_REASON,
    TURN_ASSISTANT_EVENTS_SQL, UNREADABLE_RESULT, USER_STOP_REASON,
};
use cairn_core_base::storage::{LocalDb, RowExt};
use cairn_db::turso::Value;
use cairn_session::agent_process::stream::TranscriptEvent;

const WHOLE_TURN_SQL: &str = "SELECT data FROM events
     WHERE +run_id = ?1 AND turn_id = ?2 AND +event_type IN ('assistant', 'tool_result')
     ORDER BY sequence ASC, rowid ASC";

fn binds(run: &str, turn: &str) -> Vec<Value> {
    vec![Value::Text(run.into()), Value::Text(turn.into())]
}

async fn transcript(db: &LocalDb, sql: &str, run: &str, turn: &str) -> Vec<TranscriptEvent> {
    db.query_all(sql, binds(run, turn), |row| row.text(0))
        .await
        .unwrap()
        .iter()
        .filter_map(|data| serde_json::from_str(data).ok())
        .collect()
}

async fn seed_long_turn(db: &LocalDb, run: &str, turn: &str, calls: usize) {
    db.execute_script(format!(
        "INSERT INTO runs (id, status, created_at, updated_at) VALUES ('{run}', 'exited', 1, 1);
         INSERT INTO turns (id, session_id, run_id, sequence, state, start_reason, created_at, updated_at)
          VALUES ('{turn}', 'sess-{turn}', '{run}', 1, 'interrupted', 'initial', 1, 1);
         WITH RECURSIVE n(i) AS (SELECT 0 UNION ALL SELECT i + 1 FROM n WHERE i + 1 < {calls})
         INSERT INTO events (id, run_id, turn_id, sequence, timestamp, event_type, data, created_at)
         SELECT '{turn}-a-' || i, '{run}', '{turn}', 2 * i, 1, 'assistant',
                '{{\"eventType\":\"assistant\",\"isError\":false,\"toolUses\":[{{\"id\":\"{turn}-call-' || i ||
                '\",\"name\":\"mcp__cairn__run\",\"input\":{{\"commands\":[{{\"command\":\"echo ' || i || '\"}}]}}}}]}}', 1
         FROM n;
         WITH RECURSIVE n(i) AS (SELECT 0 UNION ALL SELECT i + 1 FROM n WHERE i + 1 < {calls} - 2)
         INSERT INTO events (id, run_id, turn_id, sequence, timestamp, event_type, data, created_at)
         SELECT '{turn}-r-' || i, '{run}', '{turn}', 2 * i + 1, 1, 'tool_result',
                '{{\"eventType\":\"tool_result\",\"isError\":false,\"toolUseId\":\"{turn}-call-' || i ||
                '\",\"toolName\":\"mcp__cairn__run\",\"toolResult\":\"' || hex(randomblob(2048)) || '\"}}', 1
         FROM n;
         INSERT INTO events (id, run_id, turn_id, sequence, timestamp, event_type, data, created_at) VALUES
          ('{turn}-lost', '{run}', '{turn}', 2 * {calls} + 1, 1, 'tool_result',
           '{{\"eventType\":\"tool_result\",\"isError\":true,\"toolUseId\":\"{turn}-call-' || ({calls} - 2) ||
           '\",\"toolName\":\"mcp__cairn__run\",\"toolResult\":\"lost-marker\",\"raw\":{{\"synthetic\":true,\"reason\":\"{PROCESS_LOST_REASON}\"}}}}', 1),
          ('{turn}-stop', '{run}', '{turn}', 2 * {calls} + 2, 1, 'tool_result',
           '{{\"eventType\":\"tool_result\",\"isError\":true,\"toolUseId\":\"{turn}-call-' || ({calls} - 1) ||
           '\",\"toolName\":\"mcp__cairn__run\",\"toolResult\":\"stop-marker\",\"raw\":{{\"synthetic\":true,\"reason\":\"{USER_STOP_REASON}\"}}}}', 1);"
    ))
    .await
    .unwrap();
}

#[tokio::test]
async fn an_interrupted_calls_notice_names_the_replay_that_is_safe() {
    use cairn_db::storage::tool_calls::{self, NewCall, Verb};
    let db = cairn_core_base::storage::migrated_test_db("resend-hint.db").await;
    let call = |verb| {
        let db = &db;
        async move {
            let id = format!("{verb:?}");
            let new = NewCall {
                id: id.clone(),
                job_id: id.clone(),
                run_id: "r".into(),
                tool_use_id: None,
                verb,
                payload: Some(serde_json::json!({})),
                source_uri: None,
                caller: tool_calls::Caller::Model,
                parent_number: None,
                received_ms: 1,
            };
            tool_calls::open(db, &new).await.unwrap();
            tool_calls::by_number(db, &id, 1).await.unwrap().unwrap()
        }
    };
    let (write, run) = (call(Verb::Write).await, call(Verb::Run).await);
    for (call, effect, said) in [
        (
            &write,
            CallEffect::None,
            "write({from:\"cairn:~/calls/1\"})",
        ),
        (&write, CallEffect::Partial, "only:\"failed\""),
        (&write, CallEffect::Unknown, "Once you have checked"),
        (
            &run,
            CallEffect::Unknown,
            "Once you have checked, `run({from:\"cairn:~/calls/1\"})`",
        ),
    ] {
        let hint = resend_hint(call, effect).unwrap();
        assert!(hint.contains(said), "{hint}");
    }
    assert_eq!(resend_hint(&write, CallEffect::Landed), None);
    let mut cell = run;
    cell.payload = tool_calls::StoredPayload::Stored(serde_json::json!({"js": "return 1;"}));
    for effect in [CallEffect::None, CallEffect::Unknown] {
        assert!(resend_hint(&cell, effect).unwrap().contains("only:\"all\""));
    }
}

#[tokio::test]
async fn lost_calls_note_reads_the_turns_answers_not_its_history() {
    let temp = tempfile::tempdir().unwrap();
    let db = LocalDb::open_migrated_for_test(temp.path().join("lost-calls.db"))
        .await
        .unwrap();
    seed_long_turn(&db, "run-other", "turn-other", 1000).await;
    for (turn, calls) in [("turn-long", 400), ("turn-longer", 800)] {
        let run = format!("run-{turn}");
        seed_long_turn(&db, &run, turn, calls).await;
        let whole = transcript(&db, WHOLE_TURN_SQL, &run, turn).await;
        assert_eq!(whole.len(), 2 * calls);
        for reasons in [
            &[PROCESS_LOST_REASON][..],
            &[PROCESS_LOST_REASON, USER_STOP_REASON],
            &[HOST_RESTART_REASON],
        ] {
            let note = lost_calls_note(&db, &run, turn, reasons).await.unwrap();
            assert_eq!(
                note,
                render_lost_calls(&whole, &whole, &whole, reasons).map(LostCalls::Listed),
                "{turn} {reasons:?}: the answers alone decide what the whole turn did"
            );
            assert_eq!(note.is_some(), reasons != [HOST_RESTART_REASON]);
        }
        let note = lost_calls_note(&db, &run, turn, &[PROCESS_LOST_REASON])
            .await
            .unwrap()
            .unwrap();
        assert!(note
            .text()
            .contains(&format!("`run` on `echo {}`: lost-marker", calls - 2)));

        assert_eq!(
            transcript(&db, CALL_ANSWERS_SQL, &run, turn).await.len(),
            2,
            "{turn}"
        );
        let before = db.read_statement_count();
        assert!(lost_calls_note(&db, &run, turn, &[HOST_RESTART_REASON])
            .await
            .unwrap()
            .is_none());
        assert_eq!(
            db.read_statement_count() - before,
            2,
            "{turn}: the turn's first row, then its answers"
        );
    }

    let answers = cairn_db::storage::query_plan(&db, CALL_ANSWERS_SQL, binds("r", "t")).await;
    assert!(
        answers.contains("idx_events_turn_call_answers")
            && !answers.contains("idx_events_type_run")
            && !answers.contains("SCAN")
            && !cairn_core_base::storage::plan_has_sort(&answers),
        "the answers are a seek on the partial index: {answers}"
    );
    let calls =
        cairn_db::storage::query_plan(&db, TURN_ASSISTANT_EVENTS_SQL, binds("r", "t")).await;
    assert!(
        calls.contains("idx_events_turn_id")
            && !calls.contains("idx_events_type_run")
            && !calls.contains("SCAN"),
        "the calls are a seek on the turn: {calls}"
    );
}

async fn archive_run(db: &LocalDb, run: &str) {
    db.execute_script(format!(
        "INSERT INTO workspaces(id, name, created_at, updated_at) VALUES ('w', 'W', 1, 1);
         INSERT INTO projects(id, workspace_id, name, key, repo_path, created_at, updated_at)
           VALUES ('p', 'w', 'P', 'P', '/nonexistent', 1, 1);
         INSERT INTO executions(id, recipe_id, status, started_at) VALUES ('x', 'r', 'complete', 1);
         INSERT INTO jobs(id, execution_id, project_id, status, created_at, updated_at)
           VALUES ('j', 'x', 'p', 'complete', 1, 1);
         UPDATE runs SET job_id = 'j', project_id = 'p' WHERE id = '{run}';"
    ))
    .await
    .unwrap();
    let archived = cairn_core_base::archival::archive_execution(
        db,
        cairn_core_base::archival::ArchiveTarget {
            execution_id: "x".into(),
            ranges: vec![],
        },
    )
    .await
    .unwrap();
    assert!(archived.zstd > 0);
}

#[tokio::test]
async fn an_archived_turn_keeps_its_lost_calls_note() {
    let db = cairn_core_base::storage::migrated_test_db("lost-calls-archived.db").await;
    seed_long_turn(&db, "run", "turn", 4).await;
    db.execute(
        "INSERT INTO events (id, run_id, turn_id, sequence, timestamp, event_type, data, created_at)
         VALUES ('late', 'run', 'turn', 100, 1, 'tool_result',
                 '{\"eventType\":\"tool_result\",\"isError\":false,\"toolUseId\":\"turn-call-3\",\"toolName\":\"mcp__cairn__run\",\"toolResult\":\"late-marker\"}', 1)",
        (),
    )
    .await
    .unwrap();
    let cases = [
        &[PROCESS_LOST_REASON][..],
        &[PROCESS_LOST_REASON, USER_STOP_REASON],
        &[HOST_RESTART_REASON],
    ];
    let mut before = Vec::new();
    for reasons in cases {
        before.push(format!(
            "{:?}",
            lost_calls_note(&db, "run", "turn", reasons).await.unwrap()
        ));
    }
    assert!(before[1].contains("late-marker") && before[1].contains("echo 3"));
    archive_run(&db, "run").await;
    for (reasons, before) in cases.into_iter().zip(&before) {
        let after = lost_calls_note(&db, "run", "turn", reasons).await.unwrap();
        assert_eq!(&format!("{after:?}"), before, "{reasons:?}");
    }

    db.execute(
        "UPDATE events SET codec = 'none' WHERE id = 'turn-lost'",
        (),
    )
    .await
    .unwrap();
    assert_eq!(
        lost_calls_note(&db, "run", "turn", &[PROCESS_LOST_REASON])
            .await
            .unwrap(),
        Some(LostCalls::Unreadable)
    );
    db.execute(
        "UPDATE events SET codec = 'zstd_v1' WHERE id = 'turn-lost'",
        (),
    )
    .await
    .unwrap();

    cairn_db::storage::history_pack::testing::publish_for_test(&db, "x").await;
    db.execute(
        "UPDATE events SET storage_mode = 'gitcoord', codec = 'none', data_blob = NULL,
                content_commit = '0123456789012345678901234567890123456789', content_render_sha = 'gone',
                data = '{\"eventType\":\"tool_result\",\"isError\":false,\"toolUseId\":\"turn-call-3\",\"toolName\":\"mcp__cairn__read\",\"toolInput\":{\"paths\":[\"file:gone.rs\"]},\"toolResult\":null}'
          WHERE id = 'late'",
        (),
    )
    .await
    .unwrap();
    let degraded = lost_calls_note(&db, "run", "turn", &[USER_STOP_REASON])
        .await
        .unwrap()
        .unwrap();
    assert!(
        degraded.text().contains(UNREADABLE_RESULT)
            && !degraded
                .text()
                .contains(cairn_db::storage::events::reconstruct::STUB_PREFIX),
        "{degraded:?}"
    );
    cairn_db::storage::history_pack::testing::evict_all(&db).await;
    for (reasons, before) in cases.into_iter().zip(&before) {
        let after = lost_calls_note(&db, "run", "turn", reasons).await.unwrap();
        assert_eq!(&format!("{after:?}"), before, "evicted {reasons:?}");
    }
}

#[tokio::test]
async fn an_archived_turn_still_names_its_open_calls() {
    let db = cairn_core_base::storage::migrated_test_db("open-calls-archived.db").await;
    seed_long_turn(&db, "run", "turn", 4).await;
    db.execute("DELETE FROM events WHERE id = 'turn-lost'", ())
        .await
        .unwrap();
    let before = db.read_statement_count();
    assert_eq!(open_call_names(&db, "run", "turn").await.unwrap(), ["run"]);
    assert_eq!(
        db.read_statement_count() - before,
        1,
        "a turn nothing archived is one read"
    );

    archive_run(&db, "run").await;
    assert_eq!(
        open_call_names(&db, "run", "turn").await.unwrap(),
        ["run"],
        "archived"
    );

    let codec = |id: &'static str, codec: &'static str| {
        let db = &db;
        async move {
            db.execute("UPDATE events SET codec = ?1 WHERE id = ?2", (codec, id))
                .await
                .unwrap();
        }
    };
    codec("turn-r-0", "none").await;
    assert_eq!(
        open_call_names(&db, "run", "turn").await.unwrap(),
        ["run"],
        "an unreadable result still answers its call"
    );
    codec("turn-r-0", "zstd_v1").await;
    codec("turn-a-2", "none").await;
    let error = open_call_names(&db, "run", "turn").await.unwrap_err();
    assert!(error.to_string().contains("turn-a-2"), "{error}");
    codec("turn-a-2", "zstd_v1").await;

    cairn_db::storage::history_pack::testing::publish_for_test(&db, "x").await;
    cairn_db::storage::history_pack::testing::evict_all(&db).await;
    assert_eq!(
        open_call_names(&db, "run", "turn").await.unwrap(),
        ["run"],
        "evicted"
    );
}

#[test]
fn a_wait_is_known_in_either_shape_of_its_call() {
    let wait = serde_json::json!([{"waitFor": {"duration": "3m"}}]);
    let batch = serde_json::json!([{"command": "true"}]);
    for (commands, waits) in [(wait, true), (batch, false)] {
        for sent in [commands.clone(), commands.to_string().into()] {
            let input = serde_json::json!({ "commands": sent });
            assert_eq!(is_wait_call(&input), waits, "{input}");
        }
    }
}

#[test]
fn a_late_real_result_outranks_the_turn_ended_answer_in_either_order() {
    let event =
        |json: serde_json::Value| -> TranscriptEvent { serde_json::from_value(json).unwrap() };
    let call = event(
        serde_json::json!({"eventType":"assistant","isError":false,"toolUses":[
        {"id":"w1","name":"mcp__cairn__write","input":{"changes":[{"target":"file:a.rs"}]}}]}),
    );
    let synthetic = event(serde_json::json!({"eventType":"tool_result","isError":true,
        "toolUseId":"w1","toolName":"mcp__cairn__write","toolResult":"It was still finishing; it may yet take effect.",
        "raw":{"synthetic":true,"reason":"turn_ended"}}));
    let real = event(
        serde_json::json!({"eventType":"tool_result","isError":false,
        "toolUseId":"w1","toolResult":"Committed abc123"}),
    );
    for events in [
        vec![call.clone(), synthetic.clone(), real.clone()],
        vec![call.clone(), real.clone(), synthetic.clone()],
    ] {
        let note = render_lost_calls(&events, &events, &events, &["turn_ended"]).unwrap();
        assert_eq!(
            note.lines().filter(|line| line.starts_with("- ")).count(),
            1,
            "{note}"
        );
        assert!(
            note.contains("`write` on `file:a.rs`: its result arrived after your turn ended: Committed abc123"),
            "{note}"
        );
        assert!(!note.contains("may yet take effect"), "{note}");
    }
    let unanswered = [call, synthetic];
    let note = render_lost_calls(&unanswered, &unanswered, &unanswered, &["turn_ended"]).unwrap();
    assert!(note.contains("may yet take effect"), "{note}");
}
