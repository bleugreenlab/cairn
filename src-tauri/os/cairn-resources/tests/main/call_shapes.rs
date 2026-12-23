use crate::mcp_run_execution_fixtures::{request, setup, setup_without_executor};
use cairn_common::protocol::{stamp_callback_origin, DispatchOrigin, MODEL_FACING_ORIGIN};
use cairn_core::internal::callback::types::McpCallbackRequest;
use cairn_core::internal::orchestrator::Orchestrator;
use cairn_fleet::project_services::protocol::CallerKind;
use cairn_fleet::project_services::runs::{DelegatedScope, ServiceRun, ServiceRunRole};
use cairn_fleet::project_services::ServiceOwner;
use cairn_mcp::dispatch::dispatch_tool;
use serde_json::{json, Value};

const ARRAY_NOTE: &str = "a JSON string \u{2192} the array it holds";

struct Agent {
    orch: Orchestrator,
    base: McpCallbackRequest,
}

impl Agent {
    async fn call(&self, tool: &str, mut payload: Value) -> String {
        stamp_callback_origin(&mut payload, MODEL_FACING_ORIGIN);
        let request = McpCallbackRequest {
            tool: tool.into(),
            payload,
            ..self.base.clone()
        };
        let content = dispatch_tool(&self.orch, &request)
            .await
            .into_inner()
            .content;
        serde_json::from_str::<Value>(&content)
            .ok()
            .and_then(|envelope| Some(envelope.get("text")?.as_str()?.to_string()))
            .unwrap_or(content)
    }

    async fn plan(&self) -> String {
        self.call("read_batch", json!({"paths": ["cairn:~/plan"]}))
            .await
    }
}

async fn agent(run: &'static str) -> (tempfile::TempDir, Agent) {
    let (temp, _db, orch, cwd) = setup_without_executor(run).await;
    let base = request(&cwd, Some(run), json!({}));
    (temp, Agent { orch, base })
}

#[tokio::test]
async fn a_plan_sent_in_each_mistaken_shape_is_written_and_says_so() {
    let (_temp, agent) = agent("run-shape-write").await;
    let item = |content: &str| {
        json!({"target": "cairn:~/plan", "mode": "create",
               "payload": {"title": "T", "content": content}})
    };
    for (call, content, note) in [
        (
            json!({"changes": json!([item("from a string")]).to_string()}),
            "from a string",
            ARRAY_NOTE,
        ),
        (
            json!({"changes": [{"target": "cairn:~/plan", "mode": "create",
                                "title": "T", "content": "from beside"}]}),
            "from beside",
            "beside `payload` \u{2192} `changes[0].payload`",
        ),
        (
            json!({"changes": [{"target": "cairn:~/plan", "mode": "create",
                                "payload": item("from inside")["payload"].to_string()}]}),
            "from inside",
            "`changes[0].payload` a JSON string \u{2192} the object it holds",
        ),
    ] {
        let reply = agent.call("write", call).await;
        assert!(!reply.contains("\"failures\""), "{reply}");
        assert_eq!(reply.matches("Adjusted:").count(), 1, "{reply}");
        assert!(reply.contains(note), "{note}: {reply}");
        let plan = agent.plan().await;
        assert!(plan.contains(content), "{plan}");
    }

    let mut twice = item("kept out");
    twice["title"] = json!("Other");
    for (call, said) in [
        (json!({"changes": "foo"}), "got string"),
        (
            json!({"changes": "[{\"target\": \"cairn:~/plan\", \"mode\": \"create\""}),
            "got string",
        ),
        (json!({ "changes": [twice] }), "`title` is given twice"),
        (
            json!({"changes": [{"target": "cairn:~/plan", "mode": "Create",
                                "payload": "kept out", "title": "T"}]}),
            "`payload` is a string",
        ),
    ] {
        let reply = agent.call("write", call).await;
        assert!(
            reply.contains("\"applied\":[]") && reply.contains(said),
            "{reply}"
        );
    }
    assert!(!agent.plan().await.contains("kept out"));
}

#[tokio::test]
async fn a_replay_that_completes_a_string_is_put_in_shape_before_it_is_judged() {
    let (_temp, agent) = agent("run-shape-replay").await;
    let cut = r#"[{"target":"cairn:~/plan","mode":"create","payload":{"title":"T","content":"repaired"}}"#;
    let refused = agent.call("write", json!({ "changes": cut })).await;
    assert!(refused.contains("got string"), "{refused}");
    assert!(refused.ends_with("Call cairn:~/calls/1."), "{refused}");
    let fixed = agent
        .call(
            "write",
            json!({"from": "cairn:~/calls/1",
                   "patch": [{"old_string": "\"repaired\"}}", "new_string": "\"repaired\"}}]"}]}),
        )
        .await;
    assert!(!fixed.contains("\"failures\""), "{fixed}");
    assert_eq!(fixed.matches(ARRAY_NOTE).count(), 1, "{fixed}");
    assert!(agent.plan().await.contains("repaired"));
}

#[tokio::test]
async fn stringified_reads_and_searches_are_answered_and_say_so() {
    let (_temp, agent) = agent("run-shape-read").await;
    for (tool, key, items) in [
        (
            "read_batch",
            "paths",
            json!(["cairn:~/todos", "cairn://help?kind=plan"]),
        ),
        ("search", "items", json!([{"glob": "README.md"}])),
    ] {
        let plain = agent.call(tool, json!({ key: items })).await;
        assert!(
            plain.contains("===") && !plain.contains("Adjusted:"),
            "{plain}"
        );
        let reply = agent.call(tool, json!({ key: items.to_string() })).await;
        assert!(reply.contains("==="), "{tool}: {reply}");
        assert_eq!(reply.matches(ARRAY_NOTE).count(), 1, "{tool}: {reply}");
        let refused = agent.call(tool, json!({ key: "foo" })).await;
        assert!(!refused.contains("==="), "{tool}: {refused}");
    }
}

#[tokio::test]
async fn a_stringified_batch_runs_and_says_so() {
    let run = "run-shape-run";
    let (_temp, _db, orch, cwd) = setup(run).await;
    let base = request(&cwd, Some(run), json!({}));
    let agent = Agent { orch, base };
    let commands = json!([{"command": "echo shape-$((40 + 2))", "timeout": 60000}]);
    let reply = agent
        .call("run", json!({"commands": commands.to_string()}))
        .await;
    assert!(reply.contains("shape-42"), "{reply}");
    assert_eq!(reply.matches(ARRAY_NOTE).count(), 1, "{reply}");
    let refused = agent.call("run", json!({"commands": "echo no"})).await;
    assert!(!refused.contains("Adjusted:"), "{refused}");
    assert!(!refused.contains("Batch cairn:"), "{refused}");
}

#[tokio::test]
async fn a_cells_writes_are_put_in_shape_before_they_are_judged() {
    let (_temp, agent) = agent("run-shape-cell").await;
    let source = r#"const report = await cairn.write([{target: "cairn:~/plan", mode: "create",
        title: "T", content: "from a cell"}]);
        return JSON.stringify(report);"#;
    let reply = agent.call("run", json!({ "js": source })).await;
    assert!(reply.contains("Adjusted:"), "{reply}");
    assert!(agent.plan().await.contains("from a cell"));
}

#[tokio::test]
async fn a_service_scope_judges_the_call_that_would_run() {
    let run = "run-shape-service";
    let (_temp, mut agent) = agent(run).await;
    let service = |owner, lease_service_id, role| ServiceRun {
        project_id: "p".into(),
        project_key: "rhg".into(),
        owner,
        service: "judge".into(),
        generation: 1,
        default_branch: "main".into(),
        lease_service_id,
        role,
    };
    let runs = &agent.orch.project_services.runs;
    runs.insert(
        run,
        service(
            ServiceOwner::Project,
            None,
            ServiceRunRole::Delegated {
                caller_kind: CallerKind::Agent,
                acting_for: "cairn://p/rhg/1/1/builder".into(),
                scope: DelegatedScope::ProjectAgent { thread: None },
            },
        ),
    );
    let commands = json!([{"target": "cairn://mcp/probe/look"}]);
    for commands in [commands.clone(), json!(commands.to_string())] {
        let reply = agent.call("run", json!({ "commands": commands })).await;
        assert!(
            reply.contains("may not run `cairn://mcp/probe/look`"),
            "{reply}"
        );
    }

    agent.orch.project_services.runs.insert(
        run,
        service(
            ServiceOwner::Thread {
                id: "t".into(),
                home: cairn_uri::ThreadHome::top("prep"),
            },
            Some("service-row".into()),
            ServiceRunRole::Standing,
        ),
    );
    agent.base.origin = Some(DispatchOrigin::StandingService {
        run_id: run.into(),
        generation: 1,
    });
    let lease = |payload: Value, beside: Value| {
        let mut item = json!({"target": "cairn://executors/studio/lease", "mode": "create",
                              "payload": payload});
        let fields = item.as_object_mut().unwrap();
        fields.extend(beside.as_object().unwrap().clone());
        json!({ "changes": [item] })
    };
    let scoped = "acting on its own account cannot do this";
    let admitted = agent
        .call("write", lease(json!({"cores": 1}), json!({})))
        .await;
    assert!(!admitted.contains(scoped), "{admitted}");
    for call in [
        lease(json!({"cores": 1, "scope": "host"}), json!({})),
        lease(json!({"cores": 1}), json!({"scope": "host"})),
    ] {
        let reply = agent.call("write", call).await;
        assert!(reply.contains(scoped), "{reply}");
    }
}
