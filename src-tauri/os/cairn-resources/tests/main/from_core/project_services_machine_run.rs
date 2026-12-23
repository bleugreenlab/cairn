use cairn_core::internal::callback::types::McpCallbackRequest;
#[cfg(any(test, feature = "test-utils"))]
use cairn_core::internal::fleet::TestingFleetExt as _;
use cairn_core::internal::project_services::supervisor::testing::*;
use serde_json::{json, Value};
use std::sync::{Arc, Mutex as StdMutex};

async fn machine_harness(transport: &str, machines: &[&str]) -> MachineHarness {
    let (temp, _db, orch) = crate::common::resource_orchestrator_fixture().await;
    crate::common::attach_test_executor(&orch);
    machine_harness_on(harness_on(orch, temp).await, transport, machines)
}

#[derive(Default)]
struct PlacedCalls {
    calls: StdMutex<Vec<(String, String, Option<u32>)>>,
    delay: StdMutex<std::time::Duration>,
    slot: tokio::sync::Mutex<()>,
    abandoned: std::sync::atomic::AtomicBool,
}

impl PlacedCalls {
    fn calls(&self) -> Vec<(String, String, Option<u32>)> {
        self.calls.lock().unwrap().clone()
    }
}

struct Unanswered<'a>(&'a std::sync::atomic::AtomicBool, bool);

impl Drop for Unanswered<'_> {
    fn drop(&mut self) {
        if !self.1 {
            self.0.store(true, std::sync::atomic::Ordering::SeqCst);
        }
    }
}

#[async_trait::async_trait]
impl cairn_core::internal::gateway::McpGateway for PlacedCalls {
    async fn call_placed_tool_once(
        &self,
        facade: Arc<dyn cairn_fleet::project_services::machine::PlacedFacade>,
        tool: &str,
        _: Value,
        timeout_ms: Option<u32>,
        _: Option<cairn_core::internal::gateway::McpProgressSink>,
    ) -> Result<cairn_core::internal::gateway::McpCallOutcome, String> {
        let key = facade.key().to_string();
        self.calls
            .lock()
            .unwrap()
            .push((key.clone(), tool.to_string(), timeout_ms));
        let mut pending = Unanswered(&self.abandoned, false);
        let _held = self.slot.lock().await;
        let delay = *self.delay.lock().unwrap();
        tokio::time::sleep(delay).await;
        pending.1 = true;
        Ok(cairn_core::internal::gateway::McpCallOutcome::Complete(
            cairn_core::internal::gateway::McpToolCallResult::from_text(format!(
                "{tool} answered on {key}"
            )),
        ))
    }
    async fn list_tools(
        &self,
        _: &str,
        _: &str,
        _: &cairn_core::internal::security::BrokeredMcpConfig,
    ) -> Result<cairn_core::internal::gateway::McpToolCatalog, String> {
        Ok(Default::default())
    }
    async fn list_resources(
        &self,
        _: &str,
        _: &str,
        _: &cairn_core::internal::security::BrokeredMcpConfig,
    ) -> Result<Vec<cairn_core::internal::gateway::McpResourceDef>, String> {
        Ok(Vec::new())
    }
    async fn read_resource(
        &self,
        _: &str,
        _: &str,
        _: &cairn_core::internal::security::BrokeredMcpConfig,
        _: &str,
    ) -> Result<String, String> {
        Ok(String::new())
    }
    async fn call_tool_once(
        &self,
        _: &str,
        _: &str,
        _: &cairn_core::internal::security::BrokeredMcpConfig,
        _: &str,
        _: Value,
        _: Option<Value>,
        _: Option<String>,
        _: Option<u32>,
        _: Option<&str>,
        _: Option<cairn_core::internal::gateway::McpProgressSink>,
    ) -> Result<cairn_core::internal::gateway::McpCallOutcome, String> {
        Err("a machine-service call never reaches a configured server".to_string())
    }
    async fn close_session(&self, _: &str) {}
}

async fn served_harness(
    machines: &[&str],
    serving: &[&str],
) -> (MachineHarness, tempfile::TempDir, Arc<PlacedCalls>) {
    let m = machine_harness("mcp-stdio", machines).await;
    let resources = tempfile::tempdir().unwrap();
    let root = resources.path().join("packs/kit");
    std::fs::create_dir_all(root.join("services/probe")).unwrap();
    std::fs::write(
        root.join("cairn-pack.yaml"),
        "id: kit\nname: Kit\nversion: 1.0.0\n",
    )
    .unwrap();
    std::fs::write(
        root.join("mcp.yaml"),
        "mcpServers:\n  probe-mcp:\n    type: machine-service\n    service: probe\n",
    )
    .unwrap();
    std::fs::write(
        root.join("services/probe/service.yaml"),
        native_manifest("mcp-stdio"),
    )
    .unwrap();
    cairn_packs::sync_one_pack(
        &cairn_core_base::services::RealGitClient,
        &cairn_core_base::services::RealFileSystem,
        resources.path(),
        &m.h.orch.config_dir,
        "kit",
    )
    .unwrap();
    let gateway = Arc::new(PlacedCalls::default());
    assert!(m.h.orch.set_mcp_gateway(gateway.clone()).is_ok());
    for machine in serving {
        select(&m.h, machine);
    }
    apply_machine_services_for_test(&m.h.orch, "test").await;
    for machine in serving {
        assert_eq!(
            instance_state(&m.h, machine),
            cairn_fleet::project_services::machine::InstanceState::Ready
        );
    }
    (m, resources, gateway)
}

async fn run_batch(h: &Harness, payload: Value) -> String {
    let envelope = cairn_mcp::handlers::run::handle_run(
        &h.orch,
        &McpCallbackRequest {
            tool: "run".into(),
            payload,
            ..Default::default()
        },
    )
    .await;
    serde_json::from_str::<Value>(&envelope)
        .ok()
        .and_then(|value| value["text"].as_str().map(str::to_string))
        .unwrap_or(envelope)
}

#[tokio::test]
async fn one_serving_machine_takes_a_call_with_no_selector() {
    let (m, _resources, gateway) = served_harness(&["alpha", "beta"], &["alpha"]).await;
    let out = run_batch(
        &m.h,
        json!({"commands": [{"target": "cairn://mcp/probe-mcp/look", "timeout": 600000}]}),
    )
    .await;
    assert!(out.contains("look answered on kit/probe@alpha"), "{out}");
    assert_eq!(
        gateway.calls(),
        [(
            "kit/probe@alpha".to_string(),
            "look".to_string(),
            Some(600_000)
        )]
    );
}

#[tokio::test]
async fn several_serving_machines_and_no_selector_run_nothing() {
    let (m, _resources, gateway) = served_harness(&["alpha", "beta"], &["alpha", "beta"]).await;
    run_batch(
        &m.h,
        json!({"commands": [
            {"target": "cairn://mcp/probe-mcp/look"},
            {"target": "cairn://mcp/probe-mcp/click"},
        ]}),
    )
    .await;
    assert!(gateway.calls().is_empty(), "{:?}", gateway.calls());

    run_batch(
        &m.h,
        json!({
            "executor": {"name": "beta"},
            "commands": [
                {"target": "cairn://mcp/probe-mcp/look"},
                {"target": "cairn://mcp/probe-mcp/click"},
            ],
        }),
    )
    .await;
    let machines: Vec<String> = gateway.calls().into_iter().map(|call| call.0).collect();
    assert_eq!(machines, ["kit/probe@beta", "kit/probe@beta"]);
}

#[tokio::test]
async fn a_named_string_routes_machine_service_calls_as_its_object_does() {
    let (m, _resources, gateway) = served_harness(&["alpha", "beta"], &["alpha", "beta"]).await;
    let _beta = m.h.orch.fleet.attach_reported_machine_for_test("beta", &[]);
    let commands = json!([
        {"target": "cairn://mcp/probe-mcp/look"},
        {"target": "cairn://mcp/probe-mcp/click"},
    ]);
    let string = run_batch(&m.h, json!({"executor": "beta", "commands": commands})).await;
    let by_string: Vec<String> = gateway.calls().into_iter().map(|call| call.0).collect();
    assert_eq!(by_string, ["kit/probe@beta", "kit/probe@beta"], "{string}");
    assert_eq!(
        string
            .matches("\"beta\" \u{2192} {\"name\":\"beta\"}")
            .count(),
        1,
        "{string}"
    );

    let object = run_batch(
        &m.h,
        json!({"executor": {"name": "beta"}, "commands": commands}),
    )
    .await;
    let all: Vec<String> = gateway.calls().into_iter().map(|call| call.0).collect();
    assert_eq!(all[2..], ["kit/probe@beta", "kit/probe@beta"], "{object}");
    assert!(!object.contains("Adjusted:"), "{object}");

    let unknown = run_batch(&m.h, json!({"executor": "gamma", "commands": commands})).await;
    assert_eq!(gateway.calls().len(), 4, "{unknown}");
    assert!(unknown.contains("`executor` \"gamma\""), "{unknown}");
}

#[tokio::test]
async fn a_selector_naming_a_machine_that_does_not_serve_is_refused_naming_those_that_do() {
    let (m, _resources, gateway) = served_harness(&["alpha", "beta"], &["alpha"]).await;
    run_batch(
        &m.h,
        json!({
            "executor": {"name": "beta"},
            "commands": [{"target": "cairn://mcp/probe-mcp/look"}],
        }),
    )
    .await;
    assert!(gateway.calls().is_empty());

    run_batch(
        &m.h,
        json!({
            "executor": {"name": "alpha"},
            "commands": [
                {"target": "cairn://mcp/probe-mcp/look"},
                {"target": "cairn://models/decide"},
            ],
        }),
    )
    .await;
    assert!(gateway.calls().is_empty());
}

#[tokio::test]
async fn a_machine_service_with_no_serving_machine_reads_and_refuses_by_machine() {
    let (m, _resources, gateway) = served_harness(&["alpha"], &[]).await;
    select(&m.h, "gamma");
    run_batch(
        &m.h,
        json!({"commands": [{"target": "cairn://mcp/probe-mcp/look"}]}),
    )
    .await;
    assert!(gateway.calls().is_empty());
}

#[tokio::test(flavor = "multi_thread")]
async fn a_long_machine_service_call_parks_and_resumes_with_its_result() {
    use cairn_mcp::handlers::run::host_batch_testing as batches;
    let (m, _resources, gateway) = served_harness(&["alpha"], &["alpha"]).await;
    *gateway.delay.lock().unwrap() = std::time::Duration::from_millis(800);
    cairn_core::internal::runs::batches::testing::seed_parkable_run(&m.h.orch).await;

    let text = batches::run_parkable_item(
        &m.h.orch,
        "cairn://mcp/probe-mcp/run on alpha",
        batches::machine_service_spec("probe-mcp", "run", Some(5_000), probe_key(), "alpha"),
        std::time::Duration::from_millis(100),
    )
    .await;
    assert!(
        text.contains(cairn_core::internal::runs::batches::settlement::RUN_BATCH_SUSPENDED_MARKER),
        "{text}"
    );
    let (state, condition) = batches::wait_row(&m.h.orch).await;
    assert_eq!(state, "pending");
    assert!(condition.contains("\"host\":true"), "{condition}");

    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(10);
    let result = loop {
        if let Some(result) =
            batches::tool_result_containing(&m.h.orch, "run answered on kit/probe@alpha").await
        {
            break result;
        }
        assert!(
            std::time::Instant::now() < deadline,
            "the parked call resumes with the resident's result"
        );
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
    };
    let resumed: Value = serde_json::from_str(&result).unwrap();
    assert_eq!(resumed["toolUseId"], "tool-1");
    assert_eq!(resumed["toolResult"], "run answered on kit/probe@alpha");
    assert_eq!(resumed["isError"], false);
    assert!(
        !gateway.abandoned.load(std::sync::atomic::Ordering::SeqCst),
        "parking did not cancel the call"
    );
    assert_eq!(
        gateway.calls(),
        [(
            "kit/probe@alpha".to_string(),
            "run".to_string(),
            Some(5_000)
        )]
    );
}

#[tokio::test]
async fn a_machine_waiting_for_its_operator_takes_a_call_that_names_it() {
    let (m, _resources, gateway) = served_harness(&["alpha"], &[]).await;
    *m.h.host.probe_answer.lock().unwrap() = Some(Ok(
        r#"{"ready":false,"reason":"permission-denied"}"#.to_string(),
    ));
    select(&m.h, "alpha");
    apply_machine_services_for_test(&m.h.orch, "test").await;
    assert!(
        matches!(
            instance_state(&m.h, "alpha"),
            cairn_fleet::project_services::machine::InstanceState::WaitingForOperator { .. }
        ),
        "{:?}",
        instance_state(&m.h, "alpha")
    );

    run_batch(
        &m.h,
        json!({"commands": [{"target": "cairn://mcp/probe-mcp/look"}]}),
    )
    .await;
    assert!(gateway.calls().is_empty());

    let named = run_batch(
        &m.h,
        json!({
            "executor": {"name": "alpha"},
            "commands": [{"target": "cairn://mcp/probe-mcp/permit"}],
        }),
    )
    .await;
    assert!(
        named.contains("permit answered on kit/probe@alpha"),
        "{named}"
    );
}
