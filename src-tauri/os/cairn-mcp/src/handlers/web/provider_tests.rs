//! The web provider slots answered through the callback handlers that send
//! them: `read_web`, and the fetch handler, each over a
//! fixture pack and a recording gateway. They sit with the handlers because
//! cairn-core's tests cannot reach the callback surface.

use cairn_core::config::secrets::mock_keychain;
use cairn_core::internal::services::RealFileSystem;
use cairn_core::internal::services::RealGitClient;
use cairn_core::web_providers::testing::*;
use cairn_core::web_providers::*;
use cairn_packs::provider::{CredentialKind, Slot};
use std::path::PathBuf;
use tempfile::TempDir;

/// The last tool call a [`MockGateway`] saw: server, tool, arguments, timeout.
type RecordedCall = (String, String, serde_json::Value, Option<u32>);

/// The text every [`MockGateway`] tool call returns.
const MOCK_TEXT: &str = "# bmd markdown";

#[derive(Default)]
struct MockGateway {
    last: std::sync::Mutex<Option<RecordedCall>>,
    /// The server name and URL the last call was handed: which definition of
    /// a server won shows here.
    endpoint: std::sync::Mutex<Option<(String, Option<String>)>>,
}

#[async_trait::async_trait]
impl cairn_core::internal::gateway::McpGateway for MockGateway {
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
        Ok(vec![])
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
    async fn call_tool(
        &self,
        session: &str,
        server: &str,
        config: &cairn_core::internal::security::BrokeredMcpConfig,
        tool: &str,
        args: serde_json::Value,
        timeout: Option<u32>,
    ) -> Result<cairn_core::internal::gateway::McpToolCallResult, String> {
        *self.last.lock().unwrap() = Some((session.into(), tool.into(), args, timeout));
        *self.endpoint.lock().unwrap() =
            Some((server.into(), config.resolved_for_connect().url.clone()));
        Ok(cairn_core::internal::gateway::McpToolCallResult::from_text(
            MOCK_TEXT,
        ))
    }
    async fn close_session(&self, _: &str) {}
}

/// At use, a blank fetched choice is the credential's gap while the credential
/// holds nothing, and once it does the listing really goes out through `send`:
/// this fixture's host cannot resolve, so it fails, and the read fails naming
/// the option rather than sending a request with no account in it.
#[tokio::test]
async fn a_fetch_fills_its_blank_choice_from_the_credential_or_says_why_not() {
    mock_keychain::install();
    let temp = TempDir::new().unwrap();
    let (resources, config) = (temp.path().join("res"), temp.path().join("home"));
    std::fs::create_dir_all(&config).unwrap();
    choices_pack(&resources, "wp-fill", "WP_FILL_KEY");
    install(&resources, &config, "wp-fill");
    settings(&config, "activeWebFetch: wp-fill\n");

    let mut active = provider_of(resolve(&config, Slot::WebFetch));
    assert!(matches!(
        choices::fill_required(&config, &mut active).await,
        choices::Gap::Credential(CredentialKind::Secret { .. })
    ));

    store_credential(&config, "wp-fill", "api-key", "wf-Hx20Qa").unwrap();
    let gap = choices::fill_required(&config, &mut active).await;
    let choices::Gap::Failed { option, error } = &gap else {
        panic!("an unreachable listing is a failure, got {gap:?}");
    };
    assert_eq!(option, "Account");
    assert!(
        error.contains("Fixture could not list its Account choices"),
        "{error}"
    );
    assert!(!error.contains("wf-Hx20Qa"), "{error}");

    let orch = orchestrator(&config).await;
    crate::handlers::fetch_web::read_fetch_markdown(
        &orch,
        "https://example.com/",
        cairn_web::Mode::Main,
    )
    .await
    .unwrap_err();
}

/// Read `target` the way `read` does for an `http(s)://` target.
async fn read_web(
    orch: &cairn_core::internal::orchestrator::Orchestrator,
    target: &str,
) -> Result<String, String> {
    let request = cairn_core::internal::callback::types::McpCallbackRequest {
        tool: "read_web".to_string(),
        payload: serde_json::json!({ "target": target }),
        ..read_request()
    };
    crate::handlers::web::read_web_markdown(orch, &request).await
}

/// A workspace whose `activePdf: bmd` the migration has carried onto the
/// bundled bmd pack, with a recording gateway installed on its orchestrator.
async fn bmd_pdf_workspace(
    temp: &TempDir,
) -> (
    PathBuf,
    cairn_core::internal::orchestrator::Orchestrator,
    std::sync::Arc<MockGateway>,
) {
    let config = temp.path().join("home");
    settings(&config, "activePdf: bmd\n");
    let report = migrate_workspace(&RealGitClient, &RealFileSystem, &config, &app_resources());
    assert!(report.installed.contains(&"bmd".to_string()), "{report:?}");
    let orch = orchestrator(&config).await;
    let gateway = std::sync::Arc::new(MockGateway::default());
    assert!(orch.set_mcp_gateway(gateway.clone()).is_ok());
    (config, orch, gateway)
}

/// A remote PDF read with `activePdf: bmd` goes through the bmd pack's binding
/// on the orchestrator's (sanitizing) gateway, and the reader gets exactly what
/// the compiled bmd provider returned for the same call. A `bmd` server the
/// user authored in settings is the one connected, not the pack's.
#[tokio::test]
async fn a_remote_pdf_read_goes_through_the_bmd_pack_and_returns_its_text_verbatim() {
    mock_keychain::install();
    let temp = TempDir::new().unwrap();
    let (config, orch, gateway) = bmd_pdf_workspace(&temp).await;
    settings(
        &config,
        "activePdf: bmd\nmcpServers:\n  bmd:\n    type: http\n    url: https://bmd.workspace.test/mcp\n",
    );
    let url = "https://example.com/paper.pdf?rev=2";

    let text = read_web(&orch, url).await.unwrap();

    let (session, tool, args, timeout) = gateway.last.lock().unwrap().clone().unwrap();
    assert_eq!(session, "cairn-pdf");
    assert_eq!(tool, "fetch");
    assert_eq!(args, serde_json::json!({ "source": url }));
    assert_eq!(timeout, Some(120_000));
    assert_eq!(
        gateway.endpoint.lock().unwrap().clone(),
        Some((
            "bmd".to_string(),
            Some("https://bmd.workspace.test/mcp".to_string())
        )),
        "the settings server shadows the pack's https://api.become.md/mcp"
    );
    assert_eq!(text, MOCK_TEXT);
}

/// The pack's own bmd server needs OAuth, so until it is connected a PDF read
/// is guidance naming the server, and nothing reaches the gateway.
#[tokio::test]
async fn a_remote_pdf_read_with_bmd_unconnected_is_guidance() {
    mock_keychain::install();
    let temp = TempDir::new().unwrap();
    let (_config, orch, gateway) = bmd_pdf_workspace(&temp).await;

    read_web(&orch, "https://example.com/paper.pdf")
        .await
        .unwrap();
    assert!(gateway.last.lock().unwrap().is_none());
}

/// A selected pack that is not installed is guidance, not a quiet fall back to
/// the local extractor: a lost installation stays visible. The `.test` host
/// cannot resolve, so a local download would have been an `Err`.
#[tokio::test]
async fn a_remote_pdf_read_with_its_pack_missing_is_guidance_not_local() {
    mock_keychain::install();
    let temp = TempDir::new().unwrap();
    let config = temp.path().join("home");
    settings(&config, "activePdf: wp-pdf-gone\n");
    let orch = orchestrator(&config).await;
    let gateway = std::sync::Arc::new(MockGateway::default());
    assert!(orch.set_mcp_gateway(gateway.clone()).is_ok());

    read_web(&orch, "https://pdf.wp-pdf-gone.test/paper.pdf")
        .await
        .unwrap();
}
