use cairn_core::internal::backends::rewind_checkpoint::*;
use cairn_core_base::storage::LocalDb;
use cairn_core_base::storage::RowExt;
use cairn_models::interface::rewind::CodexHistoryMode;
use cairn_models::interface::rewind::DeliveryReceipt;
use cairn_models::interface::rewind::ProviderCheckpoint;
use cairn_models::interface::rewind::ProviderPin;

const JOB: &str =
        "INSERT INTO workspaces(id,name,created_at,updated_at) VALUES('w','W',1,1);
         INSERT INTO projects(id,workspace_id,name,key,repo_path,created_at,updated_at) VALUES('p','w','P','p','/tmp/p',1,1);
         INSERT INTO issues(id,project_id,number,title,status,created_at,updated_at) VALUES('i','p',1,'I','active',1,1);
         INSERT INTO jobs(id,project_id,issue_id,status,node_name,uri_segment,current_session_id,model,created_at,updated_at)
           VALUES('j','p','i','running','builder','builder','sess-2','opus',1,1);";

async fn claude_conversation(name: &str) -> LocalDb {
    let db = cairn_core_base::storage::migrated_test_db(name).await;
    db.execute_script(format!(
            "{JOB}
             INSERT INTO sessions(id,job_id,backend,backend_id,status,sequence,created_at,updated_at)
               VALUES('sess-1','j','claude','S','closed',1,1,1),('sess-2','j','claude','S','open',2,2,2);
             INSERT INTO runs(id,job_id,session_id,status,started_at,start_mode,created_at,updated_at)
               VALUES('run-1','j','sess-1','exited',1,'fresh',1,1),('run-2','j','sess-2','running',2,'resume',2,2);
             INSERT INTO turns(id,session_id,run_id,job_id,sequence,state,start_reason,created_at,ended_at,updated_at) VALUES
               ('turn-1','sess-1','run-1','j',1,'complete','initial',1,2,2),
               ('turn-2','sess-2','run-2','j',1,'running','follow_up',3,NULL,3);
             INSERT INTO events(id,run_id,session_id,turn_id,sequence,timestamp,event_type,data,parent_tool_use_id,created_at) VALUES
               ('init-1','run-1','sess-1','turn-1',1,10,'system:init','{{\"raw\":{{\"claude_code_version\":\"2.1.337\"}}}}',NULL,10),
               ('a1','run-1','sess-1','turn-1',2,50,'assistant','{{\"eventType\":\"assistant\",\"isError\":false,\"raw\":{{\"uuid\":\"anchor-a\"}}}}',NULL,50),
               ('sub','run-1','sess-1','turn-1',3,51,'assistant','{{\"eventType\":\"assistant\",\"isError\":false,\"parentToolUseId\":\"toolu\",\"raw\":{{\"uuid\":\"subagent\"}}}}','toolu',51),
               ('init-2','run-2','sess-2','turn-2',1,20,'system:init','{{\"raw\":{{\"claude_code_version\":\"2.1.999\"}}}}',NULL,20),
               ('e-d','run-2','sess-2','turn-2',2,20,'user','{{\"eventType\":\"user\",\"isError\":false}}',NULL,20),
               ('after','run-2','sess-2','turn-2',3,20,'assistant','{{\"eventType\":\"assistant\",\"isError\":false,\"raw\":{{\"uuid\":\"after-delivery\"}}}}',NULL,20);
             INSERT INTO operator_deliveries(id,job_id,source_payload,author_provenance,event_id,item_ordinal,run_id,session_id,turn_id,delivery_order,created_at) VALUES
               ('d-0','j','{{}}','{{}}','e-d',0,'run-2','sess-2','turn-2',1,20),
               ('d-1','j','{{}}','{{}}','e-d',1,'run-2','sess-2','turn-2',2,20);"
        ))
        .await
        .unwrap();
    db
}

async fn bind(
    db: &LocalDb,
    run_id: &str,
    turn_id: Option<&str>,
    receipt: Option<DeliveryReceipt>,
) -> usize {
    bind_delivery(db, run_id, turn_id, receipt).await.unwrap()
}

async fn resolved(db: &LocalDb, run_id: &str, turn_id: &str) -> Option<Binding> {
    let (run, turn) = (run_id.to_string(), turn_id.to_string());
    db.read(move |conn| Box::pin(async move { resolve(conn, &run, Some(&turn), None).await }))
        .await
        .unwrap()
}

async fn recorded(db: &LocalDb, binding: &Binding) -> usize {
    db.write(|conn| {
        let binding = binding.clone();
        Box::pin(async move { record(conn, &binding).await })
    })
    .await
    .unwrap()
}

fn item<'s>(source: &'s str, signature: &str) -> &'s str {
    let start = source.find(signature).expect(signature);
    let len = source[start..].find("\n}\n").expect("item end");
    &source[start..start + len]
}

#[tokio::test]
async fn the_history_search_runs_on_a_read_and_the_write_only_records() {
    let source = include_str!(concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/src/backends/rewind_checkpoint.rs"
    ));
    let bind = item(source, "async fn bind_delivery(");
    let (read_at, write_at) = (
        bind.find(".read(").expect("bind_delivery reads"),
        bind.find("db.write(").expect("bind_delivery writes"),
    );
    let resolve_at = bind.find("resolve(conn").expect("resolve is called");
    assert!(
        read_at < resolve_at && resolve_at < write_at,
        "the search must run inside the read, before the write"
    );
    let write = &bind[write_at..];
    assert!(write.contains("record(conn") && !write.contains("resolve("));
    let record_body = item(source, "async fn record(");
    assert!(!record_body.contains("query(") && !record_body.contains("events"));

    let db = claude_conversation("claude_anchor_read_then_write").await;
    let (reads, writes) = (db.read_statement_count(), db.write_transaction_count());
    let binding = resolved(&db, "run-2", "turn-2").await.expect("resolved");
    assert!(db.read_statement_count() > reads, "the search queried");
    assert_eq!(db.write_transaction_count(), writes, "in no write");
    let reads = db.read_statement_count();
    assert_eq!(recorded(&db, &binding).await, 1);
    assert_eq!(db.read_statement_count(), reads, "the write queried");
}

#[tokio::test]
async fn a_binding_resolved_before_a_concurrent_change_records_nothing() {
    let db = claude_conversation("claude_anchor_race").await;
    let stale = resolved(&db, "run-2", "turn-2").await.expect("resolved");
    let first = resolved(&db, "run-2", "turn-2").await.expect("resolved");
    assert_eq!(recorded(&db, &first).await, 1);
    assert_eq!(checkpoint(&db, "d-0").await, Some(stale.checkpoint.clone()));
    let other = ProviderCheckpoint::Claude {
        pin: ProviderPin::new("2.1.999", cairn_models::managed::claude::CLAUDE_INTEGRATION),
        conversation_id: "S".to_string(),
        retained_assistant_uuid: "other".to_string(),
    };
    db.execute(
        "UPDATE operator_deliveries SET provider_checkpoint = ?1 WHERE id = 'd-0'",
        (serde_json::to_string(&other).unwrap(),),
    )
    .await
    .unwrap();
    assert_eq!(recorded(&db, &stale).await, 0);
    assert_eq!(checkpoint(&db, "d-0").await, Some(other));
    db.execute(
        "UPDATE operator_deliveries
             SET provider_checkpoint = NULL, current_revision = current_revision + 1
             WHERE id = 'd-0'",
        (),
    )
    .await
    .unwrap();
    assert_eq!(recorded(&db, &stale).await, 0);
    assert_eq!(checkpoint(&db, "d-0").await, None);
    assert_eq!(bind(&db, "run-2", Some("turn-2"), None).await, 1);
    assert!(resolved(&db, "run-2", "turn-2").await.is_none());
}

async fn checkpoint(db: &LocalDb, delivery: &str) -> Option<ProviderCheckpoint> {
    db.query_opt(
        "SELECT provider_checkpoint FROM operator_deliveries WHERE id = ?1",
        (delivery.to_string(),),
        |row| row.opt_text(0),
    )
    .await
    .unwrap()
    .flatten()
    .map(|json| serde_json::from_str(&json).unwrap())
}

#[tokio::test]
async fn the_claude_anchor_is_the_last_top_level_reply_before_delivery_in_canonical_order() {
    let db = claude_conversation("claude_anchor_canonical").await;
    assert_eq!(bind(&db, "run-2", Some("turn-2"), None).await, 1);
    assert_eq!(
        checkpoint(&db, "d-0").await,
        Some(ProviderCheckpoint::Claude {
            pin: ProviderPin::new("2.1.337", cairn_models::managed::claude::CLAUDE_INTEGRATION),
            conversation_id: "S".to_string(),
            retained_assistant_uuid: "anchor-a".to_string(),
        })
    );
    assert_eq!(checkpoint(&db, "d-1").await, None);
    db.execute(
        "UPDATE operator_deliveries SET provider_checkpoint = NULL WHERE id = 'd-0'",
        (),
    )
    .await
    .unwrap();
    assert_eq!(bind(&db, "run-2", None, None).await, 1);
}

#[tokio::test]
async fn a_last_reply_without_its_uuid_leaves_the_delivery_cold() {
    let db = claude_conversation("claude_anchor_legacy").await;
    db.execute_script(
            "INSERT INTO events(id,run_id,session_id,turn_id,sequence,timestamp,event_type,data,parent_tool_use_id,created_at)
               VALUES('legacy','run-1','sess-1','turn-1',4,52,'assistant','{\"eventType\":\"assistant\",\"isError\":false}',NULL,52);",
        )
        .await
        .unwrap();
    assert_eq!(bind(&db, "run-2", Some("turn-2"), None).await, 0);
    assert_eq!(checkpoint(&db, "d-0").await, None);
}

#[tokio::test]
async fn a_turn_whose_first_operator_item_is_not_its_opening_binds_nothing() {
    let db = claude_conversation("claude_anchor_bundle").await;
    db.execute("DELETE FROM operator_deliveries WHERE id = 'd-0'", ())
        .await
        .unwrap();
    assert_eq!(bind(&db, "run-2", Some("turn-2"), None).await, 0);
    assert_eq!(checkpoint(&db, "d-1").await, None);
}

#[tokio::test]
#[ignore = "measurement: builds a large store"]
async fn binding_cost_on_a_long_conversation() {
    const CONV_RUNS: usize = 300;
    const CONV_EVENTS: usize = 100;
    const OTHER_RUNS: usize = 300;
    const OTHER_EVENTS: usize = 1000;
    let db = cairn_core_base::storage::migrated_test_db("rewind_binding_cost").await;
    db.execute_script(format!(
            "{JOB}
             INSERT INTO jobs(id,project_id,issue_id,status,node_name,uri_segment,current_session_id,model,created_at,updated_at)
               VALUES('j2','p','i','running','other','other','o-s','opus',1,1);
             INSERT INTO sessions(id,job_id,backend,backend_id,status,sequence,created_at,updated_at)
               VALUES('sess-1','j','claude','S','open',1,1,1),('o-s','j2','claude','O','open',1,1,1);"
        ))
        .await
        .unwrap();
    let reply = r#"{"eventType":"assistant","isError":false,"raw":{"uuid":"u"}}"#;
    for (job, session, prefix, runs, events) in [
        ("j2", "o-s", "o", OTHER_RUNS, OTHER_EVENTS),
        ("j", "sess-1", "c", CONV_RUNS, CONV_EVENTS),
    ] {
        for r in 0..runs {
            let run = format!("{prefix}-{r}");
            let mut script = format!(
                    "INSERT INTO runs(id,job_id,session_id,status,started_at,start_mode,created_at,updated_at)
                       VALUES('{run}','{job}','{session}','exited',{r},'resume',{r},{r});
                     INSERT INTO turns(id,session_id,run_id,job_id,sequence,state,start_reason,created_at,ended_at,updated_at)
                       VALUES('t-{run}','{session}','{run}','{job}',{seq},'complete','follow_up',{r},{r},{r});
                     INSERT INTO events(id,run_id,session_id,turn_id,sequence,timestamp,event_type,data,parent_tool_use_id,created_at) VALUES
                       ('i-{run}','{run}','{session}','t-{run}',0,0,'system:init','{{\"raw\":{{\"claude_code_version\":\"2.1.337\"}}}}',NULL,{at})",
                    at = r * 10_000,
                    seq = r + 1,
                );
            for e in 1..=events {
                let (kind, data) = if e % 2 == 0 {
                    ("assistant", reply)
                } else {
                    ("user", "{}")
                };
                script.push_str(&format!(
                        ",('e-{run}-{e}','{run}','{session}','t-{run}',{e},{e},'{kind}','{data}',NULL,{at})",
                        at = r * 10_000 + e,
                    ));
            }
            script.push(';');
            db.execute_script(script).await.unwrap();
        }
    }
    let last = format!("c-{}", CONV_RUNS - 1);
    let delivered = CONV_EVENTS - 1;
    db.execute_script(format!(
            "INSERT INTO operator_deliveries(id,job_id,source_payload,author_provenance,event_id,item_ordinal,run_id,session_id,turn_id,delivery_order,created_at)
               VALUES('d-0','j','{{}}','{{}}','e-{last}-{delivered}',0,'{last}','sess-1','t-{last}',1,1);"
        ))
        .await
        .unwrap();
    let event_count = db
        .query_opt_i64("SELECT count(*) FROM events", ())
        .await
        .unwrap()
        .unwrap();
    eprintln!(
            "store: {event_count} events; conversation {CONV_RUNS} runs x {CONV_EVENTS}; other job {OTHER_RUNS} runs x {OTHER_EVENTS}"
        );
    for case in ["hit in the delivered run", "hit only in the oldest run"] {
        if case == "hit only in the oldest run" {
            db.execute(
                    "DELETE FROM events WHERE session_id = 'sess-1' AND event_type = 'assistant' AND run_id != 'c-0'",
                    (),
                )
                .await
                .unwrap();
        }
        db.execute(
            "UPDATE operator_deliveries SET provider_checkpoint = NULL",
            (),
        )
        .await
        .unwrap();
        let started = std::time::Instant::now();
        let binding = resolved(&db, &last, &format!("t-{last}"))
            .await
            .expect("resolved");
        let read = started.elapsed();
        let started = std::time::Instant::now();
        assert_eq!(recorded(&db, &binding).await, 1);
        let write = started.elapsed();
        eprintln!("{case}: read {read:?}, write held {write:?}");
    }
}

async fn codex_delivery(name: &str) -> LocalDb {
    let db = cairn_core_base::storage::migrated_test_db(name).await;
    db.execute_script(format!(
            "{JOB}
             INSERT INTO sessions(id,job_id,backend,backend_id,status,sequence,created_at,updated_at)
               VALUES('sess-2','j','codex','thread-s','open',1,1,1);
             INSERT INTO runs(id,job_id,session_id,status,started_at,start_mode,created_at,updated_at)
               VALUES('run-2','j','sess-2','running',2,'resume',2,2);
             INSERT INTO turns(id,session_id,run_id,job_id,sequence,state,start_reason,created_at,ended_at,updated_at)
               VALUES('turn-2','sess-2','run-2','j',1,'running','follow_up',3,NULL,3);
             INSERT INTO events(id,run_id,session_id,turn_id,sequence,timestamp,event_type,data,parent_tool_use_id,created_at)
               VALUES('e-d','run-2','sess-2','turn-2',1,20,'user','{{}}',NULL,20);
             INSERT INTO operator_deliveries(id,job_id,source_payload,author_provenance,event_id,item_ordinal,run_id,session_id,turn_id,delivery_order,created_at)
               VALUES('d-0','j','{{}}','{{}}','e-d',0,'run-2','sess-2','turn-2',1,20);"
        ))
        .await
        .unwrap();
    db
}

fn receipt(thread_id: &str, pin: Option<ProviderPin>) -> DeliveryReceipt {
    DeliveryReceipt::Codex {
        thread_id: thread_id.to_string(),
        turn_id: "provider-turn-b".to_string(),
        history_mode: CodexHistoryMode::Paginated,
        pin,
    }
}

#[tokio::test]
async fn a_codex_delivery_binds_the_receipt_of_its_own_thread() {
    let pin = ProviderPin::new("0.174.0", 1);
    let db = codex_delivery("codex_receipt").await;
    assert_eq!(bind(&db, "run-2", Some("turn-2"), None).await, 0);
    assert_eq!(
        bind(
            &db,
            "run-2",
            Some("turn-2"),
            Some(receipt("thread-s", None))
        )
        .await,
        0,
        "a server that named no release records nothing"
    );
    assert_eq!(
        bind(
            &db,
            "run-2",
            Some("turn-2"),
            Some(receipt("thread-other", Some(pin.clone())))
        )
        .await,
        0,
        "a receipt for another thread is not this session's"
    );
    assert_eq!(checkpoint(&db, "d-0").await, None);
    assert_eq!(
        bind(
            &db,
            "run-2",
            Some("turn-2"),
            Some(receipt("thread-s", Some(pin.clone())))
        )
        .await,
        1
    );
    assert_eq!(
        checkpoint(&db, "d-0").await,
        Some(ProviderCheckpoint::Codex {
            pin,
            thread_id: "thread-s".to_string(),
            delivered_turn_id: "provider-turn-b".to_string(),
            history_mode: CodexHistoryMode::Paginated,
        })
    );
}
