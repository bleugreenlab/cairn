use crate::common;

use cairn_core::internal::callback::types::McpCallbackRequest;
use cairn_core::internal::orchestrator::Orchestrator;
use cairn_core_base::storage::LocalDb;
use cairn_mcp::dispatch::dispatch_tool;
use cairn_mcp::handlers::issue_resources::handle_read_issue_resource;
use cairn_mcp::handlers::write::handle_write;

const ALPHA: &str = "cairn://p/proj/42/1/alpha";
const BETA: &str = "cairn://p/proj/42/1/beta";
const GAMMA: &str = "cairn://p/proj/42/1/gamma";
const SENDER: &str = "cairn://p/proj/42/1/sender";

fn request(tool: &str, run_id: Option<&str>, payload: serde_json::Value) -> McpCallbackRequest {
    McpCallbackRequest {
        callback_id: None,
        answer_bound_ms: None,
        thread_id: None,
        cwd: "/tmp".to_string(),
        run_id: run_id.map(str::to_string),
        tool: tool.to_string(),
        payload,
        tool_use_id: None,
        origin: None,
    }
}

fn boundary(run: &str) -> McpCallbackRequest {
    let mut request = request("bogus_tool", Some(run), serde_json::json!({}));
    cairn_common::protocol::stamp_callback_origin(
        &mut request.payload,
        cairn_common::protocol::MODEL_FACING_ORIGIN,
    );
    request
}

async fn seed(db: &LocalDb) {
    let mut script = String::from(
        "INSERT INTO projects (id, workspace_id, name, key, repo_path, created_at, updated_at)
           VALUES ('proj-1', 'default', 'Test Project', 'proj', '/tmp/test-repo', 1, 1);
         INSERT INTO issues (id, project_id, number, title, status, created_at, updated_at)
           VALUES ('issue-1', 'proj-1', 42, 'live', 'active', 1, 1),
                  ('issue-2', 'proj-1', 43, 'closed', 'closed', 1, 1);
         INSERT INTO executions (id, recipe_id, issue_id, project_id, status, started_at, seq)
           VALUES ('exec-1', 'recipe-default', 'issue-1', 'proj-1', 'running', 1, 1),
                  ('exec-2', 'recipe-default', 'issue-2', 'proj-1', 'complete', 1, 1);
         INSERT INTO jobs (id, execution_id, recipe_node_id, issue_id, project_id, node_name, uri_segment, status, created_at, updated_at)
           VALUES ('job-waiting', 'exec-1', 'waiting', 'issue-1', 'proj-1', 'waiting', 'waiting', 'pending', 1, 1);",
    );
    for (node, issue, exec) in [
        ("alpha", "issue-1", "exec-1"),
        ("beta", "issue-1", "exec-1"),
        ("gamma", "issue-1", "exec-1"),
        ("sender", "issue-1", "exec-1"),
        ("done", "issue-2", "exec-2"),
    ] {
        script.push_str(&format!(
            "INSERT INTO jobs (id, execution_id, recipe_node_id, issue_id, project_id, node_name, uri_segment, status, current_session_id, created_at, updated_at)
               VALUES ('job-{node}', '{exec}', '{node}', '{issue}', 'proj-1', '{node}', '{node}', 'running', 'session-{node}', 1, 1);
             INSERT INTO sessions (id, job_id, status, created_at, updated_at)
               VALUES ('session-{node}', 'job-{node}', 'active', 1, 1);
             INSERT INTO runs (id, project_id, job_id, issue_id, status, session_id, created_at, updated_at, start_mode)
               VALUES ('run-{node}', 'proj-1', 'job-{node}', '{issue}', 'live', 'session-{node}', 1, 1, 'resume');
             INSERT INTO turns (id, session_id, run_id, job_id, sequence, state, created_at, updated_at)
               VALUES ('turn-{node}', 'session-{node}', 'run-{node}', 'job-{node}', 1, 'running', 1, 1);
             UPDATE jobs SET current_turn_id = 'turn-{node}' WHERE id = 'job-{node}';"
        ));
    }
    db.execute_script(&script).await.unwrap();
}

async fn setup() -> (tempfile::TempDir, Orchestrator) {
    let (temp, orch) = common::test_orchestrator().await;
    seed(&orch.db.local).await;
    (temp, orch)
}

async fn send(
    orch: &Orchestrator,
    sender_run: Option<&str>,
    target: &str,
    payload: serde_json::Value,
) -> String {
    let raw = handle_write(
        orch,
        &request(
            "write",
            sender_run,
            serde_json::json!({"changes": [{"target": target, "mode": "append", "payload": payload}]}),
        ),
    )
    .await;
    let report: serde_json::Value = serde_json::from_str(&raw).unwrap_or_default();
    let told = |key: &str, field: &str| {
        report[key]
            .as_array()
            .into_iter()
            .flatten()
            .filter_map(|item| item[field].as_str())
            .collect::<Vec<_>>()
            .join("\n")
    };
    [told("applied", "summary"), told("failures", "error"), raw].join("\n")
}

async fn count(db: &LocalDb, sql: &str) -> i64 {
    db.query_one(sql.to_string(), (), |row| {
        cairn_core_base::storage::RowExt::i64(row, 0)
    })
    .await
    .unwrap()
}

async fn counts(db: &LocalDb) -> (i64, i64, i64) {
    (
        count(db, "SELECT COUNT(*) FROM messages").await,
        count(db, "SELECT COUNT(*) FROM message_recipients").await,
        count(db, "SELECT COUNT(*) FROM attention_pushes").await,
    )
}

async fn only_message_uri(db: &LocalDb) -> String {
    let number = db
        .query_one(
            "SELECT number FROM messages WHERE channel_type = 'direct'".to_string(),
            (),
            |row| cairn_core_base::storage::RowExt::i64(row, 0),
        )
        .await
        .unwrap();
    format!("cairn://p/proj/messages/{number}")
}

async fn direct_pushes(db: &LocalDb) -> Vec<(String, String)> {
    db.query_all(
        "SELECT recipient, wake FROM attention_pushes WHERE key LIKE 'direct:%' ORDER BY recipient"
            .to_string(),
        (),
        |row| {
            Ok((
                cairn_core_base::storage::RowExt::text(row, 0)?,
                cairn_core_base::storage::RowExt::text(row, 1)?,
            ))
        },
    )
    .await
    .unwrap()
}

async fn mute_sender_for(orch: &Orchestrator, job: &str) {
    let db = &orch.db.local;
    cairn_core::internal::orchestrator::wakes::seed_default_job_subscriptions(db, job)
        .await
        .unwrap();
    cairn_core::internal::orchestrator::wakes::subscribe(
        db,
        job,
        "peer",
        Some(SENDER),
        None,
        "system",
    )
    .await
    .unwrap();
    cairn_core::internal::orchestrator::wakes::mute(
        db,
        job,
        "peer",
        Some(SENDER),
        None,
        None,
        None,
        "system",
    )
    .await
    .unwrap();
}

async fn drained(orch: &Orchestrator, run: &str) -> String {
    dispatch_tool(orch, &boundary(run))
        .await
        .reminders
        .join("\n")
}

#[tokio::test(flavor = "current_thread")]
async fn one_append_to_three_addresses_stores_one_message_and_wakes_each_once() {
    let (_temp, orch) = setup().await;
    let db = orch.db.local.clone();

    send(
        &orch,
        Some("run-sender"),
        &format!("{ALPHA}/messages"),
        serde_json::json!({"content": "slot 3 is free", "cc": [BETA, format!("{GAMMA}/messages")]}),
    )
    .await;

    assert_eq!(counts(&db).await.0, 1, "one stored message");
    let rows = db
        .query_all(
            "SELECT position, recipient_job_id, recipient_run_id, wake FROM message_recipients ORDER BY position"
                .to_string(),
            (),
            |row| {
                use cairn_core_base::storage::RowExt;
                Ok((row.i64(0)?, row.text(1)?, row.text(2)?, row.text(3)?))
            },
        )
        .await
        .unwrap();
    assert_eq!(
        rows,
        [
            (0, "job-alpha".into(), "run-alpha".into(), "wake".into()),
            (1, "job-beta".into(), "run-beta".into(), "wake".into()),
            (2, "job-gamma".into(), "run-gamma".into(), "wake".into()),
        ]
    );
    assert_eq!(
        direct_pushes(&db).await,
        [
            ("job-alpha".into(), "wake".into()),
            ("job-beta".into(), "wake".into()),
            ("job-gamma".into(), "wake".into()),
        ]
    );

    for (run, me, others) in [
        ("run-alpha", ALPHA, [BETA, GAMMA]),
        ("run-beta", BETA, [ALPHA, GAMMA]),
        ("run-gamma", GAMMA, [ALPHA, BETA]),
    ] {
        let envelope = drained(&orch, run).await;
        assert!(
            envelope.contains(&format!(
                "[Direct message from {SENDER}, also sent to {}, {}] slot 3 is free",
                others[0], others[1]
            )),
            "{run}: {envelope}"
        );
        assert!(
            !envelope.contains(&format!("also sent to {me}")),
            "{run} is not told it was sent to itself: {envelope}"
        );
    }
}

#[tokio::test(flavor = "current_thread")]
async fn each_recipient_s_own_mute_decides_its_wake() {
    let (_temp, orch) = setup().await;
    let db = orch.db.local.clone();
    mute_sender_for(&orch, "job-beta").await;

    send(
        &orch,
        Some("run-sender"),
        &format!("{ALPHA}/messages"),
        serde_json::json!({"content": "check in", "cc": [BETA, GAMMA]}),
    )
    .await;
    assert_eq!(
        direct_pushes(&db).await,
        [
            ("job-alpha".into(), "wake".into()),
            ("job-beta".into(), "passive".into()),
            ("job-gamma".into(), "wake".into()),
        ]
    );
    assert_eq!(
        count(
            &db,
            "SELECT COUNT(*) FROM message_recipients WHERE recipient_job_id = 'job-beta' AND wake = 'passive'"
        )
        .await,
        1
    );

    db.execute_script(
        "DELETE FROM attention_pushes; DELETE FROM message_recipients; DELETE FROM messages;",
    )
    .await
    .unwrap();
    send(
        &orch,
        Some("run-sender"),
        &format!("{ALPHA}/messages"),
        serde_json::json!({"content": "stop now", "cc": [BETA, GAMMA], "escalate": true}),
    )
    .await;
    assert_eq!(
        direct_pushes(&db).await,
        [
            ("job-alpha".into(), "interrupt".into()),
            ("job-beta".into(), "interrupt".into()),
            ("job-gamma".into(), "interrupt".into()),
        ],
        "escalation wakes through the mute, as `escalate` has always meant"
    );
}

#[tokio::test(flavor = "current_thread")]
#[expect(
    clippy::await_holding_lock,
    reason = "hold the launch lock across the send to stall the spawn_blocking wake, not the async runtime"
)]
async fn a_slow_wake_does_not_hold_the_reply_and_still_delivers() {
    let (_temp, orch) = setup().await;
    let db = orch.db.local.clone();
    db.execute_script("UPDATE turns SET state = 'complete' WHERE id = 'turn-gamma';")
        .await
        .unwrap();
    let gamma_turns = "SELECT COUNT(*) FROM turns WHERE job_id = 'job-gamma'";
    let turns_before = count(&db, gamma_turns).await;
    let launch_lock = orch.job_launch_lock("job-gamma");
    let launching = launch_lock.lock().unwrap();

    let started = std::time::Instant::now();
    let reply = send(
        &orch,
        Some("run-sender"),
        &format!("{ALPHA}/messages"),
        serde_json::json!({"content": "slot 3 is free", "cc": [GAMMA], "escalate": true}),
    )
    .await;
    let took = started.elapsed();

    assert!(
        took < std::time::Duration::from_secs(8),
        "the reply waited {took:?} on a blocked wake: {reply}"
    );
    assert_eq!(counts(&db).await.0, 1, "the message is stored: {reply}");
    assert!(
        direct_pushes(&db)
            .await
            .contains(&("job-gamma".into(), "interrupt".into())),
        "gamma's push is queued"
    );
    let gamma = reply
        .lines()
        .find(|line| line.starts_with(&format!("- {GAMMA}: ")))
        .unwrap_or_else(|| panic!("gamma is named: {reply}"));
    assert!(gamma.contains("It is being woken"), "{gamma}");

    drop(launching);
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(30);
    while count(&db, gamma_turns).await == turns_before {
        assert!(
            std::time::Instant::now() < deadline,
            "the detached wake never resumed gamma"
        );
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
    }
}

#[tokio::test(flavor = "current_thread")]
async fn a_passive_send_is_reported_as_passive_not_as_a_mute() {
    let (_temp, orch) = setup().await;
    let db = orch.db.local.clone();

    send(
        &orch,
        Some("run-sender"),
        &format!("{ALPHA}/messages"),
        serde_json::json!({"content": "fyi", "urgency": "passive"}),
    )
    .await;

    send(
        &orch,
        Some("run-sender"),
        &format!("{ALPHA}/messages"),
        serde_json::json!({"content": "fyi all", "urgency": "passive", "cc": [BETA, GAMMA]}),
    )
    .await;
    assert_eq!(
        count(
            &db,
            "SELECT COUNT(*) FROM attention_pushes WHERE key LIKE 'direct:%' AND wake <> 'passive'"
        )
        .await,
        0
    );
}

#[tokio::test(flavor = "current_thread")]
async fn a_reply_wakes_only_the_sender() {
    let (_temp, orch) = setup().await;
    let db = orch.db.local.clone();
    send(
        &orch,
        Some("run-sender"),
        &format!("{ALPHA}/messages"),
        serde_json::json!({"content": "who has the slot?", "cc": [BETA, GAMMA]}),
    )
    .await;
    db.execute_script("DELETE FROM attention_pushes;")
        .await
        .unwrap();

    send(
        &orch,
        Some("run-beta"),
        &format!("{SENDER}/messages"),
        serde_json::json!({"content": "I do"}),
    )
    .await;

    let woken: Vec<String> = direct_pushes(&db)
        .await
        .into_iter()
        .map(|(job, _)| job)
        .collect();
    assert_eq!(woken, ["job-sender"]);
}

#[tokio::test(flavor = "current_thread")]
async fn an_unresolvable_cc_refuses_the_append_with_nothing_stored() {
    let (_temp, orch) = setup().await;
    let db = orch.db.local.clone();
    let before = counts(&db).await;

    let reply = send(
        &orch,
        Some("run-sender"),
        &format!("{ALPHA}/messages"),
        serde_json::json!({
            "content": "hello",
            "cc": [
                BETA,
                "cairn://p/proj/42/1/nobody",
                "cairn://p/proj/42/1/waiting",
                "cairn://p/proj/43/1/done",
                format!("{ALPHA}/messages"),
                SENDER,
                "cairn://p/proj/issues",
            ],
        }),
    )
    .await;

    assert!(
        reply.contains("4 of the 8 addresses cannot receive this message"),
        "{reply}"
    );
    assert!(!reply.contains("- cairn://p/proj/43/1/done:"), "{reply}");
    for (entry, reason) in [
        ("cairn://p/proj/42/1/nobody", "not found"),
        (
            "cairn://p/proj/42/1/waiting",
            "cairn://p/proj/42/1/waiting:",
        ),
        (
            &format!("{ALPHA}/messages") as &str,
            "names the same recipient as",
        ),
        (
            "cairn://p/proj/issues",
            "is not an address a direct message can reach",
        ),
    ] {
        let line = reply
            .lines()
            .find(|line| line.starts_with(&format!("- {entry}: ")))
            .unwrap_or_else(|| panic!("{entry} is named: {reply}"));
        assert!(line.contains(reason), "{line}");
    }
    assert!(!reply.contains(&format!("- {BETA}:")), "{reply}");
    assert_eq!(counts(&db).await, before, "nothing was stored");
}

#[tokio::test(flavor = "current_thread")]
async fn a_cc_on_a_resolved_issue_is_recorded_on_its_log_and_the_rest_are_delivered() {
    let (_temp, orch) = setup().await;
    let db = orch.db.local.clone();

    let reply = send(
        &orch,
        Some("run-sender"),
        &format!("{ALPHA}/messages"),
        serde_json::json!({"content": "hello", "cc": [BETA, "cairn://p/proj/43/1/done"]}),
    )
    .await;

    assert!(
        reply.contains("Sent direct message")
            && reply.contains(&format!("- {ALPHA}:"))
            && reply.contains(&format!("- {BETA}:"))
            && reply.contains(
                "Adjusted: `cc[1]` cairn://p/proj/43/1/done \u{2192} its issue's message log"
            ),
        "{reply}"
    );
    assert_eq!(
        count(
            &db,
            "SELECT COUNT(*) FROM message_recipients WHERE recipient_job_id IN ('job-alpha', 'job-beta')"
        )
        .await,
        2
    );
    assert_eq!(
        count(
            &db,
            "SELECT COUNT(*) FROM message_recipients WHERE recipient_job_id = 'job-done'"
        )
        .await,
        0,
        "nobody on the resolved issue is woken"
    );
    assert_eq!(
        count(
            &db,
            "SELECT COUNT(*) FROM messages WHERE channel_type = 'issue' AND content = 'hello'"
        )
        .await,
        1,
        "recorded once on the resolved issue's log"
    );
}

#[tokio::test(flavor = "current_thread")]
async fn every_recipient_s_history_and_the_message_uri_show_the_recipient_list() {
    let (_temp, orch) = setup().await;
    send(
        &orch,
        Some("run-sender"),
        &format!("{ALPHA}/messages"),
        serde_json::json!({"content": "release slot 3", "cc": [BETA, GAMMA]}),
    )
    .await;
    let uri = only_message_uri(&orch.db.local).await;

    let read = |uri: String| {
        let orch = &orch;
        async move {
            handle_read_issue_resource(
                orch,
                &request("read", None, serde_json::json!({ "uri": uri })),
            )
            .await
        }
    };
    for home in [ALPHA, BETA, GAMMA, SENDER] {
        let history = read(format!("{home}/messages")).await;
        assert_eq!(
            history.matches("release slot 3").count(),
            1,
            "{home}: {history}"
        );
    }

    let message = read(uri).await;
    assert!(message.contains("release slot 3"), "{message}");
}

async fn push_rows(db: &LocalDb) -> Vec<(String, Option<String>, Option<i64>)> {
    db.query_all(
        "SELECT recipient, delivered_event_id, retired_at FROM attention_pushes ORDER BY id"
            .to_string(),
        (),
        |row| {
            use cairn_core_base::storage::RowExt;
            Ok((row.text(0)?, row.opt_text(1)?, row.opt_i64(2)?))
        },
    )
    .await
    .unwrap()
}

async fn receipts(orch: &Orchestrator, uri: &str) -> (Vec<String>, String) {
    let before = push_rows(&orch.db.local).await;
    let message = handle_read_issue_resource(
        orch,
        &request("read", None, serde_json::json!({ "uri": uri })),
    )
    .await;
    let status = cairn_mcp::handlers::read::batch::handle_read_batch(
        orch,
        &request(
            "read_batch",
            None,
            serde_json::json!({"include_bodies": true, "paths": [format!("{uri}?status")]}),
        ),
    )
    .await;
    let status: cairn_common::read::ReadBatchEnvelope = serde_json::from_str(&status).unwrap();
    assert_eq!(
        push_rows(&orch.db.local).await,
        before,
        "reading a receipt changes no delivery"
    );
    let lines = [ALPHA, BETA, GAMMA]
        .iter()
        .map(|address| {
            message
                .lines()
                .find(|line| line.contains(&format!(". {address} (")))
                .unwrap_or_else(|| panic!("{address} is listed: {message}"))
                .to_string()
        })
        .collect();
    (lines, status.bodies.unwrap().remove(0))
}

#[tokio::test(flavor = "current_thread")]
async fn each_recipient_s_receipt_follows_its_own_delivery() {
    let (_temp, orch) = setup().await;
    let db = orch.db.local.clone();
    mute_sender_for(&orch, "job-beta").await;
    send(
        &orch,
        Some("run-sender"),
        &format!("{ALPHA}/messages"),
        serde_json::json!({"content": "slot 3 is free", "cc": [BETA, GAMMA]}),
    )
    .await;
    let uri = only_message_uri(&db).await;
    db.execute_script(
        "UPDATE attention_pushes SET created_at = unixepoch() - 259200 WHERE recipient = 'job-gamma';",
    )
    .await
    .unwrap();

    let (lines, status) = receipts(&orch, &uri).await;
    assert!(lines[0].contains("(wake) \u{b7} queued "), "{lines:?}");
    assert!(lines[1].contains("(passive) \u{b7} queued "), "{lines:?}");
    assert!(lines[1].ends_with(" \u{b7} passive"), "{lines:?}");
    assert!(lines[2].contains(" \u{b7} queued 3d"), "{lines:?}");
    assert!(status.contains(" \u{b7} 3/3 queued"), "{status}");

    let mut process = cairn_core::internal::agent_process::process::RunHandle::test_handle(
        Some("session-alpha"),
        Some("job-alpha"),
    );
    process.begin_turn("turn-alpha");
    orch.process_state
        .register_process("run-alpha".into(), process)
        .unwrap();
    drained(&orch, "run-alpha").await;
    db.execute_script("UPDATE jobs SET status = 'cancelled' WHERE id = 'job-beta';")
        .await
        .unwrap();
    let (lines, status) = receipts(&orch, &uri).await;
    assert!(lines[0].contains(" \u{b7} delivered 2"), "{lines:?}");
    assert!(
        lines[0].ends_with(&format!(" \u{b7} {ALPHA}/chat/turn/1")),
        "{lines:?}"
    );
    assert!(
        lines[1].ends_with(" \u{b7} refused \u{b7} it is cancelled"),
        "{lines:?}"
    );
    assert!(
        status.contains(" \u{b7} 1 delivered \u{b7} 1 queued \u{b7} 1 refused"),
        "{status}"
    );

    db.execute_script("UPDATE jobs SET status = 'running' WHERE id = 'job-beta';")
        .await
        .unwrap();
    let (lines, _) = receipts(&orch, &uri).await;
    assert!(lines[1].contains(" \u{b7} queued "), "{lines:?}");

    let late = drained(&orch, "run-gamma").await;
    assert!(late.contains("slot 3 is free"), "{late}");
    drained(&orch, "run-beta").await;
    let (_, status) = receipts(&orch, &uri).await;
    assert!(status.contains(" \u{b7} 3/3 delivered"), "{status}");
}
