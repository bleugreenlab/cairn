use crate::callback_fixtures::{change_resource_as_run, read_resource_as_run};
use crate::common;
use crate::mcp_run_execution_fixtures::{agent_snapshot, git, request, setup_with_agent};
use cairn_config::mcp_tools::McpToolCatalog;
use cairn_core::internal::gateway::{
    McpCallOutcome, McpGateway, McpProgressSink, McpResourceDef, McpResourceTemplateDef,
    McpToolCallResult,
};
use cairn_core::internal::orchestrator::Orchestrator;
use cairn_core::internal::security::BrokeredMcpConfig;
use serde_json::{json, Value};
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};

const RUN: &str = "mcp-config-run";
const MALFORMED: &str = "mcpServers:\n  shared: {command: project-command}\nchecks: [\n";

#[derive(Default)]
struct Recorder(Mutex<Vec<(&'static str, String)>>, Mutex<Vec<String>>);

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

    fn take_uris(&self) -> Vec<String> {
        std::mem::take(&mut *self.1.lock().unwrap())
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
        Ok([
            "shared://doc/a:b",
            "https://x.example/doc",
            "docs/readme",
            "shared://issues?%6cimit=10#s?limit=2",
        ]
        .map(|uri| McpResourceDef {
            uri: uri.into(),
            ..Default::default()
        })
        .into())
    }
    async fn list_resource_templates(
        &self,
        _: &str,
        _: &str,
        _: &BrokeredMcpConfig,
    ) -> Result<Vec<McpResourceTemplateDef>, String> {
        Ok([
            "shared://issues{?team,limit}",
            "shared://{id}",
            "file:///{path}",
        ]
        .map(|uri| McpResourceTemplateDef {
            uri_template: uri.into(),
            name: Some("Template".into()),
            ..Default::default()
        })
        .into())
    }
    async fn read_resource(
        &self,
        _: &str,
        server: &str,
        _: &BrokeredMcpConfig,
        uri: &str,
    ) -> Result<String, String> {
        self.note("read", server);
        self.1.lock().unwrap().push(uri.to_string());
        Ok("alpha line\nbravo line\ncharlie line".into())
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
        Self::for_agent(agent_snapshot()).await
    }

    async fn for_agent(agent: cairn_core::models::AgentSnapshot) -> Self {
        cairn_core::security::secret_store::open_for_test();
        let (temp, _db, orch, cwd) = setup_with_agent(RUN, false, agent).await;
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

    async fn read_batch(&self, paths: &[&str]) -> String {
        cairn_mcp::handlers::read::handle_read_batch(
            &self.orch,
            &request(&self.cwd, Some(RUN), json!({ "paths": paths })),
        )
        .await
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

    async fn assert_withheld(&self, server: &str, reason: &str) {
        self.gateway.take();
        for answer in [
            self.read(&format!("cairn://mcp/{server}")).await,
            self.read(&format!("cairn://mcp/{server}/res://doc")).await,
            self.call(server).await,
            self.restart(server).await,
        ] {
            assert!(answer.contains(reason), "{server}: {answer}");
        }
        assert_eq!(self.gateway.take(), []);
        let list = self.read("cairn://mcp").await;
        assert!(!list.contains(&format!("## {server} ")), "{list}");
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

#[tokio::test]
async fn a_listed_machine_service_is_found_and_called_only_with_ambient_network() {
    use cairn_core::models::AgentNetwork;
    for (network, refused) in [
        (AgentNetwork::RelayOnly, true),
        (AgentNetwork::Ambient, false),
    ] {
        let mut agent = agent_snapshot();
        agent.network = Some(network);
        agent.allowed_mcp_servers = Some(vec!["probe-mcp".to_string()]);
        let fixture = Fixture::for_agent(agent).await;
        let config = &fixture.orch.config_dir;
        let resources = tempfile::tempdir().unwrap();
        let kit = resources.path().join("packs/kit");
        let service = kit.join("services/probe");
        std::fs::create_dir_all(&service).unwrap();
        std::fs::write(
            kit.join("cairn-pack.yaml"),
            "id: kit\nname: Kit\nversion: 1.0.0\n",
        )
        .unwrap();
        std::fs::write(
            service.join("service.yaml"),
            "name: Probe\nruntime: native\nplacement: per-machine\ntransport: mcp-stdio\nargs: [serve]\nartifacts:\n  version: 1.0.0\n  prove: [--version]\n  targets:\n    x86_64-unknown-linux-gnu:\n      url: https://example.invalid/probe\n      sha256: eb5765e715747caccda94ba30266d6d8616861bc9893ca152700546db938df54\n      size: 10\n      executable: probe\nprobe:\n  args: [status]\n  every: 5m\n  ready: /ready\n",
        )
        .unwrap();
        std::fs::write(
            kit.join("mcp.yaml"),
            "mcpServers:\n  probe-mcp: {type: machine-service, service: probe}\n",
        )
        .unwrap();
        cairn_packs::sync_one_pack(
            &cairn_core_base::services::RealGitClient,
            &cairn_core_base::services::RealFileSystem,
            resources.path(),
            config,
            "kit",
        )
        .unwrap();

        let page = fixture.read("cairn://mcp/probe-mcp").await;
        let call = fixture.call("probe-mcp").await;
        for answer in [&page, &call] {
            assert_eq!(
                answer.contains("is not available to a relay-only agent"),
                refused,
                "{network:?}: {answer}"
            );
            assert_eq!(
                answer.contains("not installed on any machine"),
                !refused,
                "{network:?}: {answer}"
            );
        }
        assert_eq!(fixture.gateway.take(), []);
    }
}

#[tokio::test]
async fn an_allowed_name_means_only_the_workspaces_own_server() {
    use cairn_core::models::AgentNetwork;
    let agent = |network, allowed: Option<&[&str]>| {
        let mut agent = agent_snapshot();
        agent.network = Some(network);
        agent.allowed_mcp_servers =
            allowed.map(|names| names.iter().map(ToString::to_string).collect());
        agent
    };
    for network in [AgentNetwork::Ambient, AgentNetwork::RelayOnly] {
        let fixture = Fixture::for_agent(agent(network, Some(&["shared", "projonly"]))).await;
        fixture.configure(
            "mcpServers:\n  shared: {command: project-command}\n  projonly: {command: project-command}\n",
        );
        common::trust_project_library(&fixture.orch, "project-rhg").await;
        fixture.assert_reaches("shared", None).await;
        fixture
            .assert_withheld("wsonly", "`allowedMcpServers`")
            .await;
        fixture
            .assert_withheld("projonly", "the workspace has no ready server")
            .await;
    }
    let with_pack = |fixture: &Fixture| {
        cairn_config::library::test_support::install_pack_lock(
            &fixture.orch.config_dir,
            "kit",
            &[],
        );
        std::fs::write(
            fixture.orch.config_dir.join("packs/kit/mcp.yaml"),
            "mcpServers:\n  packonly: {command: pack-command}\n",
        )
        .unwrap();
    };
    let open = Fixture::new().await;
    with_pack(&open);
    open.assert_reaches("packonly", None).await;
    let listed = Fixture::for_agent(agent(AgentNetwork::Ambient, Some(&["packonly"]))).await;
    with_pack(&listed);
    listed
        .assert_withheld("packonly", "the workspace has no ready server")
        .await;

    let fixture = Fixture::for_agent(agent(AgentNetwork::RelayOnly, None)).await;
    for server in ["shared", "wsonly"] {
        fixture
            .assert_withheld(server, "which reaches no MCP server")
            .await;
    }
}

#[tokio::test]
async fn a_resource_query_reaches_the_server_and_read_modifiers_scope_its_body() {
    let fixture = Fixture::new().await;
    const SENT: &str = "shared://issues?team=ENG&state=open&q=a%2Fb+c&status";
    for tail in [
        "issues?team=ENG&state=open&q=a%2Fb+c&status",
        "shared://issues?team=ENG&state=open&q=a%2Fb+c&status",
    ] {
        for (modifier, shown) in [
            ("", [true, true, true]),
            ("&grep=bravo", [false, true, false]),
            ("&offset=1", [false, true, true]),
            ("&offset=1&limit=1", [false, true, false]),
        ] {
            let target = format!("cairn://mcp/shared/{tail}{modifier}");
            let answer = fixture
                .read_batch(&[&target, "cairn://mcp/shared/other?%6Cimit=3"])
                .await;
            assert_eq!(
                fixture.gateway.take_uris(),
                [SENT, "shared://other?limit=3"],
                "{target}"
            );
            let first = answer.split("cairn://mcp/shared/other").next().unwrap();
            assert_eq!(
                ["alpha line", "bravo line", "charlie line"].map(|line| first.contains(line)),
                shown,
                "{target}: {answer}"
            );
        }

        let page = fixture
            .read_batch(&[&format!("cairn://mcp/shared/{tail}&limit=1")])
            .await;
        let next = page
            .split("continue: ")
            .nth(1)
            .and_then(|rest| rest.split(']').next())
            .unwrap_or_else(|| panic!("no continuation: {page}"));
        assert_eq!(next, format!("cairn://mcp/shared/{tail}&offset=1&limit=1"));
        let second = fixture.read_batch(&[next]).await;
        assert!(second.contains("bravo line"), "{second}");
        assert!(!second.contains("alpha line"), "{second}");
        assert_eq!(fixture.gateway.take_uris(), [SENT, SENT]);
    }

    let page = fixture
        .read_batch(&["cairn://mcp/shared/issues?team=ENG&limit=1#part?limit=10"])
        .await;
    let next = "cairn://mcp/shared/issues?team=ENG&offset=1&limit=1#part?limit=10";
    assert!(page.contains(&format!("continue: {next}]")), "{page}");
    let second = fixture.read_batch(&[next]).await;
    assert!(second.contains("bravo line"), "{second}");
    assert!(!second.contains("alpha line"), "{second}");
    assert_eq!(
        fixture.gateway.take_uris(),
        ["shared://issues?team=ENG#part?limit=10"; 2]
    );

    let listed = fixture.read("cairn://mcp/shared").await;
    let encoded = "cairn://mcp/shared/issues?%256cimit=10#s?limit=2";
    assert!(listed.contains(&format!("read: {encoded}\n")), "{listed}");
    fixture.read_batch(&[encoded]).await;
    assert_eq!(
        fixture.gateway.take_uris(),
        ["shared://issues?%6cimit=10#s?limit=2"]
    );

    let refused = fixture
        .read_batch(&["cairn://mcp/shared/issues?limit=many"])
        .await;
    assert!(refused.contains("takes a whole number"), "{refused}");
    assert_eq!(fixture.gateway.take_uris(), [""; 0]);
}

#[tokio::test]
async fn a_server_read_lists_resources_and_templates_by_their_shortest_exact_address() {
    let fixture = Fixture::new().await;
    let answer = fixture.read("cairn://mcp/shared").await;
    for line in [
        "  - shared://doc/a:b\n    read: cairn://mcp/shared/doc/a:b\n",
        "  - https://x.example/doc\n    read: cairn://mcp/shared/https://x.example/doc\n",
        "  - docs/readme\n    (no read address",
        "  - shared://issues{?team,limit} Template\n    read: cairn://mcp/shared/issues{?team,limit}\n",
        "  - shared://{id} Template\n    read: cairn://mcp/shared/shared://{id}\n",
        "  - file:///{path} Template\n    read: cairn://mcp/shared/file:///{path}\n",
        "`%6Cimit=10`",
    ] {
        assert!(answer.contains(line), "{line}\n---\n{answer}");
    }

    let filtered = fixture
        .read_batch(&["cairn://mcp/shared?grep=shared://doc"])
        .await;
    assert!(filtered.contains("shared://doc/a:b"), "{filtered}");
    assert!(!filtered.contains("x.example"), "{filtered}");
}
