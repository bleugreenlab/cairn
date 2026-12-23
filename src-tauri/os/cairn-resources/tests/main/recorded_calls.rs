use crate::mcp_run_execution_fixtures::{request, setup_without_executor};
use cairn_common::protocol::{stamp_callback_origin, MODEL_FACING_ORIGIN};
use cairn_core::internal::orchestrator::Orchestrator;
use cairn_mcp::dispatch::dispatch_tool;
use serde_json::{json, Value};

struct Agent {
    orch: Orchestrator,
    cwd: String,
    run: &'static str,
}

impl Agent {
    async fn call(&self, tool: &str, payload: Value) -> String {
        self.call_as(tool, payload, None).await
    }

    async fn call_as(&self, tool: &str, mut payload: Value, callback: Option<&str>) -> String {
        stamp_callback_origin(&mut payload, MODEL_FACING_ORIGIN);
        let mut request = request(&self.cwd, Some(self.run), payload);
        request.tool = tool.into();
        request.callback_id = callback.map(str::to_string);
        let content = dispatch_tool(&self.orch, &request)
            .await
            .into_inner()
            .content;
        serde_json::from_str::<Value>(&content)
            .ok()
            .and_then(|envelope| Some(envelope.get("text")?.as_str()?.to_string()))
            .unwrap_or(content)
    }

    async fn read(&self, address: &str) -> String {
        self.call("read_batch", json!({"paths": [address]})).await
    }
}

async fn agent(run: &'static str) -> (tempfile::TempDir, Agent) {
    let (temp, _db, orch, cwd) = setup_without_executor(run).await;
    let cwd = cwd.to_string();
    (temp, Agent { orch, cwd, run })
}

fn todo(text: &str) -> Value {
    json!({"target": "cairn:~/todos", "mode": "append",
           "payload": {"todos": [{"content": text, "status": "pending"}]}})
}

#[tokio::test]
async fn a_partly_applied_write_is_fixed_and_finished_by_its_address() {
    let (_temp, agent) = agent("run-call-write").await;
    let mut misdirected = todo("fixed later");
    misdirected["target"] = json!("cairn:~/calls");
    let first = agent
        .call(
            "write",
            json!({"changes": [todo("kept once"), misdirected]}),
        )
        .await;
    assert!(first.ends_with("\n\nCall cairn:~/calls/1."), "{first}");

    let page = agent.read("cairn:~/calls/1").await;
    for shown in [
        "write · partial",
        "- 0 applied: append cairn:~/todos",
        "- 1 failed: append cairn:~/calls",
        "fixed later",
        "only:\"failed\"",
    ] {
        assert!(page.contains(shown), "{shown}: {page}");
    }

    let bare = agent
        .call("write", json!({"from": "cairn:~/calls/1"}))
        .await;
    assert!(bare.contains("already applied item 0"), "{bare}");
    let crossed = agent.call("run", json!({"from": "cairn:~/calls/1"})).await;
    assert!(crossed.contains("is a `write` call"), "{crossed}");

    let fixed = agent
        .call(
            "write",
            json!({"from": "cairn:~/calls/1", "only": "failed",
                   "patch": [{"old_string": "cairn:~/calls", "new_string": "cairn:~/todos"}]}),
        )
        .await;
    assert!(!fixed.contains("\"failures\""), "{fixed}");
    let todos = agent.read("cairn:~/todos").await;
    assert_eq!(todos.matches("kept once").count(), 1, "{todos}");
    assert_eq!(todos.matches("fixed later").count(), 1, "{todos}");

    let list = agent.read("cairn:~/calls").await;
    assert!(list.contains("/calls/1` write · partial"), "{list}");
    assert!(list.contains("write · succeeded"), "{list}");
}

#[tokio::test]
async fn reads_and_cells_replay_with_one_edit_and_a_call_is_numbered_once() {
    let (_temp, agent) = agent("run-call-read").await;
    let failed = agent
        .call("read_batch", json!({"js": "return missing_name;"}))
        .await;
    assert!(failed.ends_with("Call cairn:~/calls/1."), "{failed}");
    let fixed = agent
        .call(
            "read_batch",
            json!({"from": "cairn:~/calls/01",
                   "patch": [{"old_string": "missing_name", "new_string": "40 + 2"}]}),
        )
        .await;
    assert!(fixed.starts_with("42"), "{fixed}");
    assert!(fixed.ends_with("Call cairn:~/calls/2."), "{fixed}");
    let page = agent.read("cairn:~/calls/2").await;
    let source = page
        .split_once("Sent again from `")
        .and_then(|(_, rest)| rest.split_once('`'))
        .map(|(source, _)| source)
        .unwrap_or_default();
    assert!(
        source.starts_with("cairn://p/") && source.ends_with("/calls/1"),
        "{page}"
    );
    assert!(page.contains("return 40 + 2;"), "{page}");

    let write = json!({"changes": [todo("sent twice")]});
    for _ in 0..2 {
        let answer = agent
            .call_as("write", write.clone(), Some("cb-retry"))
            .await;
        assert!(answer.ends_with("Call cairn:~/calls/4."), "{answer}");
    }

    let unknown = agent
        .call("read_batch", json!({"from": "cairn:~/calls/99"}))
        .await;
    assert!(unknown.contains("No call 99"), "{unknown}");
    agent
        .orch
        .db
        .local
        .execute("DELETE FROM tool_calls WHERE number = 1", ())
        .await
        .unwrap();
    let expired = agent
        .call("read_batch", json!({"from": "cairn:~/calls/1"}))
        .await;
    assert!(expired.contains("has expired"), "{expired}");
    let foreign = agent
        .call(
            "read_batch",
            json!({"from": "cairn://p/elsewhere/1/1/builder/calls/1"}),
        )
        .await;
    assert!(
        foreign.contains("belongs to project `elsewhere`"),
        "{foreign}"
    );
}

#[tokio::test]
async fn a_cell_that_wrote_before_it_threw_is_not_repeated_unasked() {
    let (_temp, agent) = agent("run-call-cell").await;
    let source = r#"await cairn.write([{target: "cairn:~/todos", mode: "append",
        payload: {todos: [{content: "from the cell", status: "pending"}]}}]);
        throw new Error("after the write");"#;
    let failed = agent.call("run", json!({"js": source})).await;
    assert!(failed.contains("after the write"), "{failed}");
    let bare = agent.call("run", json!({"from": "cairn:~/calls/1"})).await;
    assert!(bare.contains("made changes before it ended"), "{bare}");
    let todos = agent.read("cairn:~/todos").await;
    assert_eq!(todos.matches("from the cell").count(), 1, "{todos}");
}

#[tokio::test]
async fn a_credential_is_never_stored_even_when_scope_would_refuse_the_call() {
    use cairn_common::security::{registry, SecretCategory, SecretId, SecretMaterial};
    const SECRET: &str = "sk-live-Qa9Zm2Xp7Lr4";
    let (_temp, agent) = agent("run-call-secret").await;
    let _secret = registry()
        .register(
            SecretId::new("recorded-call-test"),
            SecretCategory::CallbackCredential,
            "test",
            SecretMaterial::from_string(SECRET.to_string()),
        )
        .unwrap();
    let db = &agent.orch.db.local;
    db.execute(
        "INSERT INTO inference_generation_runs (run_id, generation_id, marked_at)
         VALUES ('run-call-secret', 'gone', 1)",
        (),
    )
    .await
    .unwrap();
    agent
        .call("write", json!({"changes": [todo(SECRET)]}))
        .await;
    agent
        .call("write", json!({"changes": [todo("plain")]}))
        .await;
    let kept = |filter: &str| {
        let sql = format!("SELECT COUNT(*) FROM tool_calls WHERE status = 'refused' AND {filter}");
        async move { db.query_opt_i64(sql, ()).await.unwrap() }
    };
    assert_eq!(kept("withheld = 1 AND payload_json IS NULL").await, Some(1));
    assert_eq!(kept("payload_json LIKE '%plain%'").await, Some(1));
}

#[tokio::test]
async fn an_append_to_calls_names_the_spawn_collection() {
    let (_temp, agent) = agent("run-call-append").await;
    let refused = agent
        .call(
            "write",
            json!({"changes": [{"target": "cairn:~/calls", "mode": "append",
                                "payload": {"prompt": "Summarize", "background": true, "ordinal": 0}}]}),
        )
        .await;
    assert!(refused.contains("cairn:~/agent-calls"), "{refused}");
}
