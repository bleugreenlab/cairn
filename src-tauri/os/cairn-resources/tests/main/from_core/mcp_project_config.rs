use crate::callback_fixtures::{change_resource_as_run, read_resource_as_run};
use crate::common;
use crate::mcp_run_execution_fixtures::{git, request, setup_without_executor};
use cairn_config::mcp_tools::McpToolCatalog;
use cairn_core::internal::gateway::{
    McpCallOutcome, McpGateway, McpProgressSink, McpResourceDef, McpToolCallResult,
};
use cairn_core::internal::orchestrator::Orchestrator;
use cairn_core::internal::security::BrokeredMcpConfig;
use serde_json::{json, Value};
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};

const RUN: &str = "mcp-config-run";
const MALFORMED: &str = "mcpServers:\n  shared: {command: project-command}\nchecks: [\n";

#[derive(Default)]
struct Recorder(Mutex<Vec<(&'static str, String)>>);

impl Recorder {
    fn note(&self, operation: &'static str, credential_key: &str) {
        self.0
            .lock()
            .unwrap()
            .push((operation, credential_key.to_string()));
    }

    fn take(&self) -> Vec<(&'static str, String)> {
        std::mem::take(&mut *self.0.lock().unwrap())
    }
}

#[async_trait::async_trait]
impl McpGateway for Recorder {
    async fn list_tools(
        &self,
        _: &str,
        server: &str,
        _: &BrokeredMcpConfig,
    ) -> Result<McpToolCatalog, String> {
        self.note("tools", server);
        Ok(Default::default())
    }
    async fn list_tools_fresh(
        &self,
        server: &str,
        _: &BrokeredMcpConfig,
    ) -> Result<McpToolCatalog, String> {
        self.note("tools", server);
        Ok(Default::default())
    }
    async fn list_resources(
        &self,
        _: &str,
        server: &str,
        _: &BrokeredMcpConfig,
    ) -> Result<Vec<McpResourceDef>, String> {
        self.note("resources", server);
        Ok(Vec::new())
    }
    async fn read_resource(
        &self,
        _: &str,
        server: &str,
        _: &BrokeredMcpConfig,
        _: &str,
    ) -> Result<String, String> {
        self.note("read", server);
        Ok("resource body".into())
    }
    async fn call_tool_once(
        &self,
        _: &str,
        server: &str,
        _: &BrokeredMcpConfig,
        _: &str,
        _: Value,
        _: Option<Value>,
        _: Option<String>,
        _: Option<u32>,
        _: Option<&str>,
        _: Option<McpProgressSink>,
    ) -> Result<McpCallOutcome, String> {
        self.note("call", server);
        Ok(McpCallOutcome::Complete(McpToolCallResult::from_text(
            "tool answered".to_string(),
        )))
    }
    async fn restart_connection(&self, _: &str, server: &str) -> Result<bool, String> {
        self.note("restart", server);
        Ok(true)
    }
    async fn close_session(&self, _: &str) {}
}

struct Fixture {
    _temp: tempfile::TempDir,
    orch: Orchestrator,
    repo: PathBuf,
    cwd: String,
    gateway: Arc<Recorder>,
}

impl Fixture {
    async fn new() -> Self {
        cairn_core::security::secret_store::open_for_test();
        let (temp, _db, orch, cwd) = setup_without_executor(RUN).await;
        let repo = temp.path().join("project");
        for name in ["shared", "wsonly"] {
            cairn_core::config::mcp_servers::upsert_workspace_mcp_server(
                &orch.config_dir,
                name,
                &serde_json::from_value(json!({"command": "workspace-command"})).unwrap(),
            )
            .unwrap();
        }
        let gateway = Arc::new(Recorder::default());
        assert!(orch.set_mcp_gateway(gateway.clone()).is_ok());
        Self {
            _temp: temp,
            orch,
            repo,
            cwd,
            gateway,
        }
    }

    fn configure(&self, yaml: &str) {
        let path = self.repo.join(".cairn/config.yaml");
        std::fs::create_dir_all(path.parent().unwrap()).unwrap();
        std::fs::write(path, yaml).unwrap();
    }

    async fn read(&self, uri: &str) -> String {
        read_resource_as_run(&self.orch, uri, Some(RUN)).await
    }

    async fn call(&self, server: &str) -> String {
        cairn_mcp::handlers::run::handle_run(
            &self.orch,
            &request(
                &self.cwd,
                Some(RUN),
                json!({"commands": [
                    {"target": format!("cairn://mcp/{server}/look"), "timeout": 30_000}
                ]}),
            ),
        )
        .await
    }

    async fn restart(&self, server: &str) -> String {
        change_resource_as_run(
            &self.orch,
            json!([{
                "target": format!("cairn://mcp/{server}"),
                "mode": "patch",
                "payload": {"action": "restart"},
            }]),
            Some(RUN),
        )
        .await
    }

    async fn assert_refused(&self, evidence: &str) {
        for (surface, answer) in [
            ("list", self.read("cairn://mcp").await),
            ("server", self.read("cairn://mcp/shared").await),
            ("resource", self.read("cairn://mcp/shared/res://doc").await),
            ("workspace-only", self.read("cairn://mcp/wsonly").await),
            ("call", self.call("shared").await),
            ("workspace-only call", self.call("wsonly").await),
            ("restart", self.restart("shared").await),
        ] {
            assert!(
                answer.contains("External MCP servers are unavailable")
                    && answer.contains(evidence),
                "{surface}: {answer}"
            );
        }
        assert_eq!(self.gateway.take(), []);
    }

    async fn assert_reaches(&self, server: &str, project: Option<&Path>) {
        let key = cairn_config::mcp_servers::credential_key(server, project);
        let list = self.read("cairn://mcp").await;
        assert!(list.contains(&format!("## {server} (stdio)")), "{list}");
        self.gateway.take();
        let answers = [
            self.read(&format!("cairn://mcp/{server}")).await,
            self.read(&format!("cairn://mcp/{server}/res://doc")).await,
            self.call(server).await,
            self.restart(server).await,
        ];
        let reached = self.gateway.take();
        assert_eq!(
            reached,
            ["resources", "read", "call", "restart"].map(|operation| (operation, key.clone())),
            "{answers:?}"
        );
    }
}

#[tokio::test]
async fn an_unreadable_config_refuses_every_external_mcp_name_only_once_trusted() {
    let fixture = Fixture::new().await;
    fixture.configure(MALFORMED);
    fixture.assert_reaches("shared", None).await;
    git(
        &fixture.repo,
        &["remote", "add", "origin", "/nonexistent/origin"],
    );
    fixture.assert_reaches("shared", None).await;

    common::trust_project_library(&fixture.orch, "project-rhg").await;
    fixture.assert_refused("main@origin").await;
    git(&fixture.repo, &["remote", "remove", "origin"]);
    fixture.assert_refused("config.yaml").await;

    fixture.configure("mcpServers:\n  shared: {command: project-command}\n");
    fixture.assert_reaches("shared", Some(&fixture.repo)).await;
    fixture.assert_reaches("wsonly", None).await;
}
