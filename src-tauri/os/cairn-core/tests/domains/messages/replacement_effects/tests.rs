use cairn_core::messages::replacement_effects::*;
use cairn_core::models::Event;
use cairn_core_base::storage::LocalDb;
use serde_json::Value;

#[tokio::test]
async fn a_retained_call_with_post_cut_result_still_contributes_its_effects() {
    let temp = tempfile::tempdir().unwrap();
    let db = LocalDb::open_unsynced_for_test(temp.path().join("effects.db"))
        .await
        .unwrap();
    db.execute_batch(
            "CREATE TABLE write_replay_ledger(run_id TEXT,tool_use_id TEXT,report TEXT,finalized INTEGER);
             CREATE TABLE job_terminals(id TEXT,created_by_run_id TEXT,status TEXT);
             CREATE TABLE jobs(id TEXT,parent_job_id TEXT,status TEXT);
             INSERT INTO jobs VALUES (\'12345678-1234-1234-1234-123456789def\',\'job\',\'running\');
             CREATE TABLE run_batch_requests(request_id TEXT,job_id TEXT,run_id TEXT,tool_use_id TEXT,started_ms INTEGER,\"end\" TEXT);
             CREATE TABLE run_batch_detached(request_id TEXT,state TEXT,commit_id TEXT);
             CREATE TABLE run_batch_adopted_outcomes(request_id TEXT,state TEXT,published_commit TEXT,settled_ms INTEGER,attempt_id TEXT);",
        ).await.unwrap();
    let report = serde_json::json!({
            "applied":[{"kind":"file","target":"file:SECRET_CANARY"},
                {"kind":"resource","target":"cairn://p/p/1/1/node/tasks","data":{"jobId":"12345678-1234-1234-1234-123456789def","description":"SECRET_CANARY"}}],
            "commit":{"sha":"b".repeat(40),"message":"SECRET_CANARY"}
        })
        .to_string();
    db.execute(
        "INSERT INTO write_replay_ledger VALUES ('run','write-1',?1,1)",
        (report,),
    )
    .await
    .unwrap();
    let event = |id: &str, event_type: &str, data: Value| -> Event {
        serde_json::from_value(serde_json::json!({
            "id":id,"runId":"run","sessionId":"session","sequence":1,
            "timestamp":1,"eventType":event_type,"data":data.to_string(),
            "createdAt":1,"turnId":"turn"
        }))
        .unwrap()
    };
    let mut source = vec![
        event(
            "call",
            "assistant",
            serde_json::json!({"toolUses":[{
                "id":"write-1","name":"mcp__cairn__write","input":{"SECRET_CANARY":true}
            }]}),
        ),
        event(
            "cut",
            "user",
            serde_json::json!({"content":"SECRET_CANARY"}),
        ),
        event(
            "result",
            "tool_result",
            serde_json::json!({
                "toolUseId":"write-1","toolResult":"SECRET_CANARY","isError":false
            }),
        ),
        event(
            "read-only",
            "assistant",
            serde_json::json!({"toolUses":[{
                "id":"read-1","name":"mcp__cairn__read","input":{"paths":["SECRET_CANARY"]}
            }]}),
        ),
    ];
    source.swap(1, 2);
    let notice = collect_effects_notice(&db, "job", &source, &["cut".into(), "result".into()])
        .await
        .unwrap();
    let text = notice.context().unwrap();
    assert!(text.contains("File changes: 1 applied."));
    assert!(text.contains("Commits: 1 applied."));
    assert!(text.contains("Continuing child job ID: 12345678-1234-1234-1234-123456789def."));
    assert!(!text.contains("SECRET_CANARY"));
    assert!(collect_effects_notice(&db, "job", &source, &[])
        .await
        .unwrap()
        .context()
        .is_none());

    db.execute("DELETE FROM write_replay_ledger", ())
        .await
        .unwrap();
    for (raw, is_error, expected) in [
        (
            serde_json::json!({"effect":"none"}),
            true,
            EffectOutcome::Cancelled,
        ),
        (serde_json::json!({}), true, EffectOutcome::Failed),
        (serde_json::json!({}), false, EffectOutcome::Unknown),
    ] {
        let late = vec![
            source[0].clone(),
            source[2].clone(),
            event(
                "late",
                "tool_result",
                serde_json::json!({
                    "toolUseId":"write-1", "toolResult":"SECRET_CANARY",
                    "raw":raw, "isError":is_error
                }),
            ),
        ];
        let notice = collect_effects_notice(&db, "job", &late, &[late[2].id.clone()])
            .await
            .unwrap();
        assert_eq!(notice.counts[&EffectCategory::Resources][&expected], 1);
        let text = notice.context().unwrap();
        assert!(!text.contains("applied"));
        assert!(!text.contains("SECRET_CANARY"));
        assert!(!notice.blocks_admission);
    }
    let thought = vec![event(
        "thinking",
        "assistant",
        serde_json::json!({
            "content":"SECRET_CANARY", "thinking":"SECRET_CANARY"
        }),
    )];
    let notice = collect_effects_notice(&db, "job", &thought, &[thought[0].id.clone()])
        .await
        .unwrap();
    assert!(notice.context().is_none());
    assert!(!notice.blocks_admission);

    let batch_id = "12345678-1234-1234-1234-123456789abc";
    db.execute(
        "INSERT INTO run_batch_requests VALUES (?1,\'job\',\'run\',\'run-1\',NULL,NULL)",
        (batch_id,),
    )
    .await
    .unwrap();
    let process_source = vec![event(
        "process",
        "assistant",
        serde_json::json!({
            "toolUses":[{"id":"run-1","name":"mcp__cairn__run"}]
        }),
    )];
    let owned =
        collect_effects_notice(&db, "job", &process_source, &[process_source[0].id.clone()])
            .await
            .unwrap();
    assert!(owned.blocks_admission);
    db.execute(
        "INSERT INTO run_batch_detached VALUES (?1,\'parked\',NULL)",
        (batch_id,),
    )
    .await
    .unwrap();
    let detached =
        collect_effects_notice(&db, "job", &process_source, &[process_source[0].id.clone()])
            .await
            .unwrap();
    assert!(!detached.blocks_admission);
    assert!(detached.continuing_batch_ids.contains(batch_id));
}

#[test]
fn settled_reports_count_effects_without_quoting_payloads_or_paths() {
    let mut notice = EffectsNotice::default();
    notice.write_report(&serde_json::json!({
            "applied":[
                {"kind":"file","target":"file:SECRET_CANARY","summary":"SECRET_CANARY"},
                {"kind":"resource","target":"cairn://p/cairn/9/messages","data":{"content":"SECRET_CANARY"}},
                {"kind":"resource","target":"cairn://p/cairn/issues"}
            ],
            "failures":[{"kind":"file","error":"SECRET_CANARY"}],
            "commit":{"sha":"a".repeat(40),"message":"SECRET_CANARY"}
        }).to_string(), true);
    let text = notice.context().unwrap();
    assert!(!text.contains("SECRET_CANARY"));
    assert!(text.contains("\n\n- File changes: 1 applied, 1 failed."));
    assert!(text.contains("Messages: 1 applied."));
    assert!(text.contains("Issue changes: 1 applied."));
    assert!(!notice.blocks_admission);
}

#[test]
fn unconfirmed_write_blocks_admission_and_preview_is_not_an_effect() {
    let mut preview = EffectsNotice::default();
    preview.write_report(r#"{"preview":true,"applied":[{"kind":"file"}]}"#, true);
    assert!(preview.context().is_none());
    let mut pending = EffectsNotice::default();
    pending.write_report("__cairn_write_resource_pending__\n{}", true);
    assert!(pending.blocks_admission);
    assert!(pending.context().unwrap().contains("outcome unknown"));
    let mut stopped = EffectsNotice::default();
    stopped.write_report(
            r#"{"unsettled":[{"state":"unconfirmed","target":"cairn://p/p/1/messages","note":"SECRET_CANARY"},{"state":"unconfirmed","target":"file:SECRET_CANARY","note":"SECRET_CANARY"},{"state":"not_started","target":"cairn://p/p/2/messages","note":"SECRET_CANARY"}]}"#,
            true,
        );
    let text = stopped.context().unwrap();
    assert!(
        text.contains("Messages: 1 cancelled, 1 outcome unknown."),
        "{text}"
    );
    assert!(text.contains("File changes: 1 outcome unknown."));
    assert!(!text.contains("failed"));
    assert!(!text.contains("SECRET_CANARY"));
    assert!(!stopped.blocks_admission);
    assert!(EffectsNotice::default().context().is_none());
}
