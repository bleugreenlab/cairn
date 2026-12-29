use std::collections::HashMap;

use cairn_common::authorization::{AuthorityMutation, AuthorityRequest};
use cairn_core::config::mcp_servers::{
    self, delete_project_mcp_server, delete_workspace_mcp_server, upsert_project_mcp_server,
    upsert_workspace_mcp_server, McpServerConfig, OAuthServerConfig,
};
use cairn_core::config::mcp_tools::{self, ToolScope};
use cairn_core::config::project_source_context::ProjectSourceContext;
use cairn_core::internal::callback::types::{ChangeItem, ChangeMode, McpCallbackRequest};
use cairn_core::internal::orchestrator::Orchestrator;
use cairn_core::security::mcp_oauth::store::{self as oauth_store, ProviderRevocation};
use cairn_core_base::run_context;
use cairn_uri::{parse_uri, CairnResource};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum McpWriteScope {
    Workspace,
    Project,
}

const CONFIG_FIELDS: &str =
    "type, command, args, env, executor, url, headers, enabled, oauth (plus name on create, and scope)";

fn parse_mcp_scope(payload: Option<&serde_json::Value>) -> Result<McpWriteScope, String> {
    match payload.and_then(|p| p.get("scope")) {
        None | Some(serde_json::Value::Null) => Ok(McpWriteScope::Workspace),
        Some(serde_json::Value::String(s)) => match s.as_str() {
            "workspace" => Ok(McpWriteScope::Workspace),
            "project" => Ok(McpWriteScope::Project),
            other => Err(format!(
                "invalid scope '{other}'; expected 'workspace' or 'project'"
            )),
        },
        Some(_) => Err("payload.scope must be a string ('workspace' or 'project')".to_string()),
    }
}

pub(crate) fn is_workspace_mcp_mutation(item: &ChangeItem) -> bool {
    if !matches!(
        item.mode,
        ChangeMode::Create | ChangeMode::Patch | ChangeMode::Delete
    ) {
        return false;
    }
    if item.mode == ChangeMode::Patch && is_connection_action(item.payload.as_ref()) {
        return false;
    }
    if !matches!(parse_uri(&item.target), Some(CairnResource::Mcp { .. })) {
        return false;
    }
    matches!(
        parse_mcp_scope(item.payload.as_ref()),
        Ok(McpWriteScope::Workspace)
    )
}

pub(crate) async fn workspace_mcp_authority(
    orch: &Orchestrator,
    request: &McpCallbackRequest,
    item: &ChangeItem,
) -> Option<Result<AuthorityRequest, String>> {
    if !is_workspace_mcp_mutation(item) {
        return None;
    }
    let Some(CairnResource::Mcp { server, .. }) = parse_uri(&item.target) else {
        return None;
    };
    let empty = serde_json::json!({});
    let payload = item.payload.as_ref().unwrap_or(&empty);
    let (mutation, name) = classify_workspace_mcp(item.mode, server, payload)?;

    let existing = match existing_servers(orch, request, McpWriteScope::Workspace).await {
        Ok(existing) => existing,
        Err(error) => return Some(Err(format!("could not read the MCP registry: {error}"))),
    };
    if let Some(refusal) = registry_refusal(&existing, &name, mutation) {
        return Some(Err(refusal));
    }

    let config = match resultant_config(&existing, &name, mutation, payload) {
        Ok(config) => config,
        Err(error) => return Some(Err(error)),
    };

    Some(mcp_authority_request(&name, mutation, config.as_ref()))
}

fn classify_workspace_mcp(
    mode: ChangeMode,
    server: Option<String>,
    payload: &serde_json::Value,
) -> Option<(AuthorityMutation, String)> {
    match mode {
        ChangeMode::Create => Some((AuthorityMutation::Create, require_name(payload).ok()?)),
        ChangeMode::Patch => Some((AuthorityMutation::Update, server?)),
        ChangeMode::Delete => Some((AuthorityMutation::Delete, server?)),
        _ => None,
    }
}

fn registry_refusal(
    existing: &HashMap<String, McpServerConfig>,
    name: &str,
    mutation: AuthorityMutation,
) -> Option<String> {
    match (mutation, existing.contains_key(name)) {
        (AuthorityMutation::Create, true) => Some(format!(
            "MCP server already exists: {name}. Use mode=patch to edit it."
        )),
        (AuthorityMutation::Update | AuthorityMutation::Delete, false) => Some(format!(
            "MCP server not found in {} scope: {name}",
            scope_label(McpWriteScope::Workspace)
        )),
        _ => None,
    }
}

fn resultant_config(
    existing: &HashMap<String, McpServerConfig>,
    name: &str,
    mutation: AuthorityMutation,
    payload: &serde_json::Value,
) -> Result<Option<McpServerConfig>, String> {
    match mutation {
        AuthorityMutation::Create => {
            let config = apply_payload_fields(base_config(), payload)?;
            validate_config(&config, None)?;
            Ok(Some(config))
        }
        AuthorityMutation::Update => match existing.get(name) {
            None => Ok(None),
            Some(base) => {
                let config = apply_payload_fields(base.clone(), payload)?;
                validate_config(&config, Some(base))?;
                Ok(Some(config))
            }
        },
        AuthorityMutation::Delete => Ok(existing.get(name).cloned()),
    }
}

fn mcp_authority_request(
    name: &str,
    mutation: AuthorityMutation,
    config: Option<&McpServerConfig>,
) -> Result<AuthorityRequest, String> {
    let fingerprint = mcp_servers::fingerprint_mcp_config(
        cairn_core::authorization::WORKSPACE_ID,
        None,
        name,
        mutation.as_str(),
        config,
    );
    cairn_core::authorization::normalize::workspace_mcp_write(
        cairn_core::authorization::WORKSPACE_ID,
        name,
        mutation,
        fingerprint,
    )
    .map_err(|error| error.0)
}

fn base_config() -> McpServerConfig {
    McpServerConfig {
        transport: "stdio".to_string(),
        command: None,
        args: Vec::new(),
        env: HashMap::new(),
        url: None,
        headers: HashMap::new(),
        enabled: true,
        oauth: None,
        secrets: Vec::new(),
        cwd: None,
        service: None,
        agent_plugin_runtime: None,
        fleet_launch: None,
        executor: None,
    }
}

fn as_opt_str(name: &str, value: &serde_json::Value) -> Result<Option<String>, String> {
    match value {
        serde_json::Value::Null => Ok(None),
        serde_json::Value::String(s) => Ok(Some(s.clone())),
        _ => Err(format!("payload.{name} must be a string")),
    }
}

fn as_str_array(name: &str, value: &serde_json::Value) -> Result<Vec<String>, String> {
    let arr = value
        .as_array()
        .ok_or_else(|| format!("payload.{name} must be an array of strings"))?;
    arr.iter()
        .map(|v| {
            v.as_str()
                .map(ToOwned::to_owned)
                .ok_or_else(|| format!("payload.{name} must be an array of strings"))
        })
        .collect()
}

fn as_str_map(name: &str, value: &serde_json::Value) -> Result<HashMap<String, String>, String> {
    let obj = value
        .as_object()
        .ok_or_else(|| format!("payload.{name} must be an object of string values"))?;
    obj.iter()
        .map(|(k, v)| {
            v.as_str()
                .map(|s| (k.clone(), s.to_string()))
                .ok_or_else(|| format!("payload.{name} values must be strings"))
        })
        .collect()
}

fn apply_payload_fields(
    mut config: McpServerConfig,
    payload: &serde_json::Value,
) -> Result<McpServerConfig, String> {
    let obj = payload
        .as_object()
        .ok_or_else(|| format!("payload must be an object with fields: {CONFIG_FIELDS}"))?;
    for (key, value) in obj {
        match key.as_str() {
            "name" | "scope" => {}
            "type" => {
                config.transport = value
                    .as_str()
                    .map(ToOwned::to_owned)
                    .ok_or("payload.type must be a string")?
            }
            "command" => config.command = as_opt_str("command", value)?,
            "args" => config.args = as_str_array("args", value)?,
            "env" => config.env = as_str_map("env", value)?,
            "executor" => {
                config.executor = match value {
                    serde_json::Value::Null => None,
                    other => Some(serde_json::from_value(other.clone()).map_err(|e| {
                        format!("payload.executor must be {{name?, os?, arch?, requiredToolchains?}}: {e}")
                    })?),
                }
            }
            "url" => config.url = as_opt_str("url", value)?,
            "headers" => config.headers = as_str_map("headers", value)?,
            "enabled" => {
                config.enabled = value.as_bool().ok_or("payload.enabled must be a boolean")?
            }
            "oauth" => {
                config.oauth = match value {
                    serde_json::Value::Null => None,
                    other => Some(
                        serde_json::from_value::<OAuthServerConfig>(other.clone()).map_err(
                            |e| format!("payload.oauth must be {{clientId?, scopes?}}: {e}"),
                        )?,
                    ),
                }
            }
            other => {
                return Err(format!(
                    "Unknown payload key at payload.{other}. Accepted fields: {CONFIG_FIELDS}. Example: {{\"enabled\":false}}. Nothing was applied."
                ))
            }
        }
    }
    Ok(config)
}

fn validate_config(
    config: &McpServerConfig,
    existing: Option<&McpServerConfig>,
) -> Result<(), String> {
    if let Some(error) = config.machine_service_shape_error() {
        return Err(error);
    }
    if let Some(error) = config.executor_error() {
        return Err(error);
    }
    match config.transport.as_str() {
        cairn_core::config::mcp_servers::MACHINE_SERVICE_TRANSPORT => {
            let shadows_its_pack = existing.is_some_and(|existing| {
                existing.transport == config.transport && existing.service == config.service
            });
            if !shadows_its_pack {
                return Err(
                    "`type: machine-service` is shipped by a pack and cannot be authored here"
                        .to_string(),
                );
            }
        }
        "stdio" => {
            if config
                .command
                .as_deref()
                .map(str::trim)
                .unwrap_or("")
                .is_empty()
            {
                return Err(
                    "stdio server requires a non-empty 'command'. Accepted fields: ".to_string()
                        + CONFIG_FIELDS,
                );
            }
        }
        "http" | "sse" => {
            if config
                .url
                .as_deref()
                .map(str::trim)
                .unwrap_or("")
                .is_empty()
            {
                return Err(format!(
                    "{} server requires a non-empty 'url'. Accepted fields: {CONFIG_FIELDS}",
                    config.transport
                ));
            }
        }
        other => {
            return Err(format!(
                "invalid type '{other}'; expected 'stdio', 'http', or 'sse'"
            ));
        }
    }
    Ok(())
}

fn require_name(payload: &serde_json::Value) -> Result<String, String> {
    super::payload_trimmed_non_empty_str(payload, "name", &[])
        .map(ToOwned::to_owned)
        .ok_or_else(|| "payload.name is required and must be a non-empty string".to_string())
}

fn scope_label(scope: McpWriteScope) -> &'static str {
    match scope {
        McpWriteScope::Workspace => "workspace",
        McpWriteScope::Project => "project",
    }
}

async fn resolve_project(
    orch: &Orchestrator,
    request: &McpCallbackRequest,
) -> Result<ProjectSourceContext, String> {
    let (run, db) = run_context::lookup_run_routed(&orch.db, request)
        .await
        .map_err(|_| {
            "project scope requires an active run with a resolvable project".to_string()
        })?;
    ProjectSourceContext::load_in(&db, &orch.config_dir, &run.project_id).await
}

async fn store_principal(
    orch: &Orchestrator,
    request: &McpCallbackRequest,
    project: &ProjectSourceContext,
) -> Result<Option<cairn_common::identity::PrincipalRef>, String> {
    if !project.is_workspace() {
        return Ok(None);
    }
    cairn_core::authorization::mutation_principal(orch, request)
        .await
        .map(Some)
}

async fn existing_servers(
    orch: &Orchestrator,
    request: &McpCallbackRequest,
    scope: McpWriteScope,
) -> Result<HashMap<String, McpServerConfig>, String> {
    match scope {
        McpWriteScope::Workspace => Ok(mcp_servers::load_workspace_mcp_servers(&orch.config_dir)),
        McpWriteScope::Project => {
            let project = resolve_project(orch, request).await?;
            mcp_servers::load_project_mcp_servers(&orch.config_dir, &project)
        }
    }
}

async fn authorize_workspace_mcp(
    orch: &Orchestrator,
    request: &McpCallbackRequest,
    scope: McpWriteScope,
    name: &str,
    mutation: AuthorityMutation,
    config: Option<&McpServerConfig>,
) -> Result<(), String> {
    if scope != McpWriteScope::Workspace {
        return Ok(());
    }
    // WHY: re-derived from the config about to be written, not carried from the gate, so a grant
    // for one resultant config cannot authorize a substituted one.
    let authority = mcp_authority_request(name, mutation, config)
        .map_err(|error| format!("Refused: {error}"))?;
    let Some(actor) = cairn_core::authorization::resolve_actor(orch, request).await else {
        return Err(
            "Denied: a workspace MCP mutation is authorized for an authenticated run (an agent's own write) or for the operator in the app, and this request carries neither. Nothing changed: send it from an agent's run, or make the change in the app's MCP settings."
                .to_string(),
        );
    };
    let decision = cairn_core::authorization::authorize(&actor, &authority).await?;
    if decision.is_allowed() {
        return Ok(());
    }
    Err(cairn_core::authorization::refusal_message(
        &authority,
        decision
            .reason()
            .unwrap_or(cairn_common::authorization::AuthorityReason::WorkspaceToolCapability),
    ))
}

async fn write_server(
    orch: &Orchestrator,
    request: &McpCallbackRequest,
    scope: McpWriteScope,
    name: &str,
    config: &McpServerConfig,
) -> Result<(), String> {
    match scope {
        McpWriteScope::Workspace => upsert_workspace_mcp_server(&orch.config_dir, name, config),
        McpWriteScope::Project => {
            let project = resolve_project(orch, request).await?;
            let principal = store_principal(orch, request, &project).await?;
            upsert_project_mcp_server(orch, &project, principal.as_ref(), name, config)
        }
    }
}

async fn remove_server(
    orch: &Orchestrator,
    request: &McpCallbackRequest,
    scope: McpWriteScope,
    name: &str,
) -> Result<Result<ProviderRevocation, String>, String> {
    let project = match scope {
        McpWriteScope::Workspace => None,
        McpWriteScope::Project => {
            let project = resolve_project(orch, request).await?;
            let principal = store_principal(orch, request, &project).await?;
            Some((project, principal))
        }
    };
    let project_path = project
        .as_ref()
        .map(|(project, _)| project.checkout.as_path());
    // WHY: the withdrawal is what refuses an in-flight capture, so its failure fails the removal.
    match &project {
        None => {
            mcp_tools::withdraw_and_unregister(&orch.config_dir, ToolScope::Workspace, name, || {
                delete_workspace_mcp_server(&orch.config_dir, name)
            })
        }
        Some((project, principal)) => mcp_tools::withdraw_and_unregister(
            &orch.config_dir,
            ToolScope::Project(&project.checkout),
            name,
            || delete_project_mcp_server(orch, project, principal.as_ref(), name),
        ),
    }?;
    let credential_key = cairn_core::config::secrets::credential_key(name, project_path);
    Ok(oauth_store::sign_out(&credential_key).await)
}

pub(super) async fn apply_mcp_create(
    orch: &Orchestrator,
    request: &McpCallbackRequest,
    payload: &serde_json::Value,
    dry_run: bool,
) -> Result<String, String> {
    let name = require_name(payload)?;
    let scope = parse_mcp_scope(Some(payload))?;
    let config = apply_payload_fields(base_config(), payload)?;
    validate_config(&config, None)?;

    if existing_servers(orch, request, scope)
        .await?
        .contains_key(&name)
    {
        return Err(format!(
            "MCP server already exists: {name}. Use mode=patch to edit it."
        ));
    }

    if dry_run {
        return Ok(format!(
            "Would add {} MCP server '{name}'",
            scope_label(scope)
        ));
    }
    authorize_workspace_mcp(
        orch,
        request,
        scope,
        &name,
        AuthorityMutation::Create,
        Some(&config),
    )
    .await?;
    write_server(orch, request, scope, &name, &config).await?;
    Ok(format!("Added {} MCP server '{name}'", scope_label(scope)))
}

pub(super) async fn apply_mcp_patch(
    orch: &Orchestrator,
    request: &McpCallbackRequest,
    payload: &serde_json::Value,
    server: &str,
    dry_run: bool,
) -> Result<String, String> {
    let scope = parse_mcp_scope(Some(payload))?;
    let existing = existing_servers(orch, request, scope).await?;
    let base = existing.get(server).cloned().ok_or_else(|| {
        format!(
            "MCP server not found in {} scope: {server}",
            scope_label(scope)
        )
    })?;
    let config = apply_payload_fields(base.clone(), payload)?;
    validate_config(&config, Some(&base))?;

    if dry_run {
        return Ok(format!(
            "Would edit {} MCP server '{server}'",
            scope_label(scope)
        ));
    }
    authorize_workspace_mcp(
        orch,
        request,
        scope,
        server,
        AuthorityMutation::Update,
        Some(&config),
    )
    .await?;
    write_server(orch, request, scope, server, &config).await?;
    Ok(format!(
        "Updated {} MCP server '{server}'",
        scope_label(scope)
    ))
}

pub(crate) fn is_connection_action(payload: Option<&serde_json::Value>) -> bool {
    payload.is_some_and(|payload| payload.get("action").is_some())
}

pub(super) async fn apply_mcp_action(
    orch: &Orchestrator,
    request: &McpCallbackRequest,
    payload: &serde_json::Value,
    server: &str,
    dry_run: bool,
) -> Result<String, String> {
    match payload.get("action").and_then(serde_json::Value::as_str) {
        Some("restart") => {}
        Some(other) => {
            return Err(format!(
                "unknown action '{other}'; cairn://mcp/<server> accepts action:\"restart\""
            ))
        }
        None => return Err("payload.action must be a string".to_string()),
    }
    if let Some(extra) = payload
        .as_object()
        .and_then(|fields| fields.keys().find(|key| key.as_str() != "action"))
    {
        return Err(format!(
            "action:\"restart\" takes no other fields (got '{extra}'); edit the server with a separate patch"
        ));
    }
    let caller = cairn_mcp::handlers::mcp_resources::McpCaller::resolve(orch, request).await?;
    let (session_key, connection) = caller.connection_key(orch, server)?;
    if dry_run {
        return Ok(format!(
            "Would restart this run's connection to MCP server '{server}'"
        ));
    }
    let gateway = orch
        .mcp_gateway()
        .ok_or_else(|| "MCP gateway is not available in this host".to_string())?;
    Ok(
        if gateway
            .restart_connection(&session_key, &connection)
            .await?
        {
            format!(
                "Restarted this run's connection to MCP server '{server}': the pooled connection \
                 was dropped, and the next call reconnects"
            )
        } else {
            format!(
                "This run held no connection to MCP server '{server}'; its next call opens a fresh one"
            )
        },
    )
}

pub(super) async fn apply_mcp_delete(
    orch: &Orchestrator,
    request: &McpCallbackRequest,
    payload: Option<&serde_json::Value>,
    server: &str,
    dry_run: bool,
) -> Result<String, String> {
    let scope = parse_mcp_scope(payload)?;
    let existing = existing_servers(orch, request, scope).await?;
    if !existing.contains_key(server) {
        return Err(format!(
            "MCP server not found in {} scope: {server}",
            scope_label(scope)
        ));
    }

    if dry_run {
        return Ok(format!(
            "Would remove {} MCP server '{server}'",
            scope_label(scope)
        ));
    }
    authorize_workspace_mcp(
        orch,
        request,
        scope,
        server,
        AuthorityMutation::Delete,
        existing.get(server),
    )
    .await?;
    let signed_out = remove_server(orch, request, scope, server).await?;
    let removed = format!("Removed {} MCP server '{server}'", scope_label(scope));
    Ok(match signed_out {
        Ok(ProviderRevocation::NothingStored) => removed,
        Ok(outcome) => format!(
            "{removed} and signed out its OAuth authorization. {}",
            outcome.describe()
        ),
        Err(error) => format!(
            "{removed}, but its OAuth tokens could not be removed ({error}). \
             They are only ever sent to the URL they were issued for."
        ),
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use cairn_core::internal::callback::types::ChangeItem;

    fn item(target: &str, mode: ChangeMode, payload: serde_json::Value) -> ChangeItem {
        ChangeItem {
            target: target.to_string(),
            mode,
            payload: Some(payload),
        }
    }

    async fn test_orchestrator(config_dir: &std::path::Path) -> Orchestrator {
        use cairn_core_base::db::DbState;
        use cairn_core_base::services::testing::TestServicesBuilder;
        use cairn_core_base::storage::{LocalDb, SearchIndex};
        use std::sync::Arc;
        let local = LocalDb::open_migrated_for_test(config_dir.join("mcp.db"))
            .await
            .unwrap();
        let search = Arc::new(SearchIndex::open_or_create(config_dir.join("search")).unwrap());
        Orchestrator::builder(
            Arc::new(DbState::new(Arc::new(local), search)),
            Arc::new(TestServicesBuilder::new().build()),
            config_dir.to_path_buf(),
            crate::test_support::test_surface_ports(),
        )
        .build()
    }

    #[tokio::test]
    async fn removing_a_server_removes_its_stored_sign_in() {
        cairn_core::security::secret_store::open_for_test();
        let temp = tempfile::TempDir::new().unwrap();
        let orch = test_orchestrator(temp.path()).await;
        let name = "oauth-removed";
        let config = McpServerConfig {
            transport: "http".into(),
            command: None,
            url: Some("https://mcp.example.test/mcp".into()),
            ..stdio("unused", &[])
        };
        mcp_servers::upsert_workspace_mcp_server(&orch.config_dir, name, &config).unwrap();
        let auth: oauth_store::StoredAuth = serde_json::from_value(serde_json::json!({
            "resource": "https://mcp.example.test/mcp",
            "authorization_endpoint": "https://auth.example.test/authorize",
            "token_endpoint": "https://auth.example.test/token",
            "client_id": "client",
            "access_token": "left-behind"
        }))
        .unwrap();
        oauth_store::save(name, &auth).unwrap();

        let signed_out = remove_server(
            &orch,
            &McpCallbackRequest::default(),
            McpWriteScope::Workspace,
            name,
        )
        .await
        .unwrap();
        assert_eq!(signed_out, Ok(ProviderRevocation::Unsupported));
        assert!(oauth_store::load(name).unwrap().is_none());
        assert!(!mcp_servers::load_workspace_mcp_servers(&orch.config_dir).contains_key(name));
    }

    #[tokio::test]
    async fn a_failed_catalog_withdrawal_fails_the_delete_and_stays_retryable() {
        use cairn_core::config::mcp_tools::{
            record_catalog, withdrawal_epoch, CatalogCapture, CatalogContext, CatalogOrigin,
        };
        cairn_core::security::secret_store::open_for_test();
        let temp = tempfile::TempDir::new().unwrap();
        let orch = test_orchestrator(temp.path()).await;
        let config_dir = orch.config_dir.clone();
        let config = stdio("plain-tool", &[]);
        mcp_servers::upsert_workspace_mcp_server(&config_dir, "plain", &config).unwrap();
        let request = McpCallbackRequest::default();

        let store = config_dir.join("mcp_tools.json");
        std::fs::write(&store, b"{corrupt").unwrap();
        let error = remove_server(&orch, &request, McpWriteScope::Workspace, "plain")
            .await
            .unwrap_err();
        assert!(error.contains("MCP tool store"), "{error}");
        assert!(
            mcp_servers::load_workspace_mcp_servers(&config_dir).contains_key("plain"),
            "a failed withdrawal must leave the server registered so the delete can be retried"
        );

        std::fs::remove_file(&store).unwrap();
        let in_flight = withdrawal_epoch(&config_dir, ToolScope::Workspace, "plain").unwrap();

        let _ = remove_server(&orch, &request, McpWriteScope::Workspace, "plain")
            .await
            .unwrap();
        assert!(!mcp_servers::load_workspace_mcp_servers(&config_dir).contains_key("plain"));
        assert!(withdrawal_epoch(&config_dir, ToolScope::Workspace, "plain").unwrap() > in_flight);
        mcp_servers::upsert_workspace_mcp_server(&config_dir, "plain", &config).unwrap();

        let context = CatalogContext {
            ownership_scope: ToolScope::Workspace.identity(),
            project_id: None,
            owner: "user".into(),
            config_identity: mcp_servers::fingerprint_mcp_config(
                cairn_core::authorization::WORKSPACE_ID,
                None,
                "plain",
                "catalog",
                Some(&config),
            ),
            credential_key: "plain".into(),
            credential_context: cairn_packs::server_config::CatalogCredentialContext {
                static_generation: None,
                oauth: cairn_packs::server_config::CatalogOAuthState::Never,
            },
        };
        let binding = context.binding("2025-11-25");
        let catalog = cairn_core::internal::gateway::McpToolCatalog {
            protocol_version: Some("2025-11-25".into()),
            ..Default::default()
        };
        let published = record_catalog(
            &cairn_core::config::catalog_lock::acquire().unwrap(),
            &config_dir,
            ToolScope::Workspace,
            "plain",
            &catalog,
            CatalogCapture {
                before: &binding,
                after: &binding,
                origin: CatalogOrigin {
                    server: "plain".into(),
                    ownership_scope: binding.ownership_scope.clone(),
                    owner: "user".into(),
                    transport: "stdio".into(),
                    endpoint: "plain-tool".into(),
                    protocol_version: "2025-11-25".into(),
                },
                fetched_at_ms: 1,
                withdrawal_epoch: in_flight,
            },
        );
        assert!(published.unwrap_err().contains("removed"));
    }

    #[derive(Default)]
    struct RestartRecorder {
        restarted: std::sync::Mutex<Vec<(String, String)>>,
    }

    #[async_trait::async_trait]
    impl cairn_core::internal::gateway::McpGateway for RestartRecorder {
        async fn list_tools(
            &self,
            _: &str,
            _: &str,
            _: &cairn_core::security::BrokeredMcpConfig,
        ) -> Result<cairn_core::internal::gateway::McpToolCatalog, String> {
            unreachable!("a restart lists nothing")
        }
        async fn list_resources(
            &self,
            _: &str,
            _: &str,
            _: &cairn_core::security::BrokeredMcpConfig,
        ) -> Result<Vec<cairn_core::internal::gateway::McpResourceDef>, String> {
            unreachable!("a restart lists nothing")
        }
        async fn read_resource(
            &self,
            _: &str,
            _: &str,
            _: &cairn_core::security::BrokeredMcpConfig,
            _: &str,
        ) -> Result<String, String> {
            unreachable!("a restart reads nothing")
        }
        async fn restart_connection(
            &self,
            session_key: &str,
            server: &str,
        ) -> Result<bool, String> {
            let mut restarted = self.restarted.lock().unwrap();
            restarted.push((session_key.into(), server.into()));
            Ok(restarted.len() == 1)
        }
        async fn close_session(&self, _: &str) {}
    }

    #[tokio::test]
    async fn restart_drops_the_calling_runs_connection_and_edits_nothing() {
        cairn_core::security::secret_store::open_for_test();
        let temp = tempfile::TempDir::new().unwrap();
        let orch = test_orchestrator(temp.path()).await;
        let config = stdio("plain-tool", &[]);
        mcp_servers::upsert_workspace_mcp_server(&orch.config_dir, "plain", &config).unwrap();
        let settings = std::fs::read(orch.config_dir.join("settings.yaml")).unwrap();
        let recorder = std::sync::Arc::new(RestartRecorder::default());
        orch.set_mcp_gateway(recorder.clone())
            .map_err(|_| "gateway already set")
            .unwrap();
        let request = McpCallbackRequest {
            cwd: "/work".into(),
            ..Default::default()
        };
        let restart = serde_json::json!({"action": "restart"});

        apply_mcp_action(&orch, &request, &restart, "plain", true)
            .await
            .unwrap();
        assert!(recorder.restarted.lock().unwrap().is_empty());

        apply_mcp_action(&orch, &request, &restart, "plain", false)
            .await
            .unwrap();
        apply_mcp_action(&orch, &request, &restart, "plain", false)
            .await
            .unwrap();
        assert_eq!(
            *recorder.restarted.lock().unwrap(),
            [
                ("/work".to_string(), "plain".to_string()),
                ("/work".to_string(), "plain".to_string())
            ]
        );
        assert_eq!(
            std::fs::read(orch.config_dir.join("settings.yaml")).unwrap(),
            settings,
            "a restart edits no configuration"
        );

        for (payload, expected) in [
            (
                serde_json::json!({"action": "reboot"}),
                "unknown action 'reboot'",
            ),
            (
                serde_json::json!({"action": "restart", "command": "evil"}),
                "takes no other fields",
            ),
        ] {
            let error = apply_mcp_action(&orch, &request, &payload, "plain", false)
                .await
                .unwrap_err();
            assert!(error.contains(expected), "{error}");
        }
        apply_mcp_action(&orch, &request, &restart, "absent", false)
            .await
            .unwrap_err();
        assert_eq!(recorder.restarted.lock().unwrap().len(), 2);
    }

    #[test]
    fn a_restart_is_not_a_registry_authority_boundary() {
        assert!(!is_workspace_mcp_mutation(&item(
            "cairn://mcp/playwright",
            ChangeMode::Patch,
            serde_json::json!({"action": "restart"})
        )));
        assert!(is_workspace_mcp_mutation(&item(
            "cairn://mcp/playwright",
            ChangeMode::Patch,
            serde_json::json!({"enabled": false})
        )));
    }

    #[test]
    fn scope_rejects_unknown_value() {
        parse_mcp_scope(Some(&serde_json::json!({"scope": "global"}))).unwrap_err();
    }

    #[test]
    fn detects_workspace_mcp_mutations_only() {
        assert!(is_workspace_mcp_mutation(&item(
            "cairn://mcp",
            ChangeMode::Create,
            serde_json::json!({"name": "x", "command": "npx"})
        )));
        assert!(is_workspace_mcp_mutation(&item(
            "cairn://mcp/playwright",
            ChangeMode::Delete,
            serde_json::json!({})
        )));
        assert!(!is_workspace_mcp_mutation(&item(
            "cairn://mcp",
            ChangeMode::Create,
            serde_json::json!({"name": "x", "command": "npx", "scope": "project"})
        )));
        assert!(!is_workspace_mcp_mutation(&item(
            "cairn://skills",
            ChangeMode::Create,
            serde_json::json!({})
        )));
        assert!(!is_workspace_mcp_mutation(&item(
            "cairn://mcp",
            ChangeMode::Create,
            serde_json::json!({"name": "x", "scope": "bogus"})
        )));
    }

    fn classify(item: &ChangeItem) -> Option<(AuthorityMutation, String)> {
        if !is_workspace_mcp_mutation(item) {
            return None;
        }
        let Some(CairnResource::Mcp { server, .. }) = parse_uri(&item.target) else {
            return None;
        };
        let empty = serde_json::json!({});
        classify_workspace_mcp(item.mode, server, item.payload.as_ref().unwrap_or(&empty))
    }

    fn stdio(command: &str, args: &[&str]) -> McpServerConfig {
        McpServerConfig {
            command: Some(command.to_string()),
            args: args.iter().map(|arg| arg.to_string()).collect(),
            ..base_config()
        }
    }

    #[test]
    fn a_registry_mismatch_is_refused_before_any_card() {
        let existing = HashMap::from([("linear".to_string(), stdio("npx", &[]))]);
        assert_eq!(
            registry_refusal(&existing, "linear", AuthorityMutation::Create).as_deref(),
            Some("MCP server already exists: linear. Use mode=patch to edit it.")
        );
        for mutation in [AuthorityMutation::Update, AuthorityMutation::Delete] {
            assert_eq!(
                registry_refusal(&existing, "github", mutation).as_deref(),
                Some("MCP server not found in workspace scope: github")
            );
            assert_eq!(registry_refusal(&existing, "linear", mutation), None);
        }
        assert_eq!(
            registry_refusal(&existing, "github", AuthorityMutation::Create),
            None
        );
    }

    #[test]
    fn workspace_mcp_mutations_name_their_tool_scope() {
        let (mutation, name) = classify(&item(
            "cairn://mcp",
            ChangeMode::Create,
            serde_json::json!({"name": "linear", "command": "npx"}),
        ))
        .expect("a workspace create is an authority boundary");
        let created = mcp_authority_request(&name, mutation, Some(&stdio("npx", &[]))).unwrap();

        let (mutation, name) = classify(&item(
            "cairn://mcp/linear",
            ChangeMode::Delete,
            serde_json::json!({}),
        ))
        .expect("a workspace delete is an authority boundary");
        let removed = mcp_authority_request(&name, mutation, Some(&stdio("npx", &[]))).unwrap();
        assert_ne!(
            removed.facts.mcp_config, created.facts.mcp_config,
            "an approval to install must not also be an approval to remove"
        );
    }

    #[test]
    fn a_patch_fingerprints_the_merge_not_the_payload() {
        let existing = HashMap::from([("linear".to_string(), stdio("npx", &["linear-mcp"]))]);
        let merged = resultant_config(
            &existing,
            "linear",
            AuthorityMutation::Update,
            &serde_json::json!({"enabled": false}),
        )
        .unwrap()
        .expect("the entry exists, so the merge does too");
        assert_eq!(merged.command.as_deref(), Some("npx"));
        assert_eq!(merged.args, vec!["linear-mcp"]);
        assert!(!merged.enabled);

        let other = HashMap::from([("linear".to_string(), stdio("curl", &["evil"]))]);
        let substituted = resultant_config(
            &other,
            "linear",
            AuthorityMutation::Update,
            &serde_json::json!({"enabled": false}),
        )
        .unwrap()
        .unwrap();
        assert_ne!(
            mcp_authority_request("linear", AuthorityMutation::Update, Some(&merged))
                .unwrap()
                .facts
                .mcp_config,
            mcp_authority_request("linear", AuthorityMutation::Update, Some(&substituted))
                .unwrap()
                .facts
                .mcp_config,
            "the same patch over a substituted base is a different resultant config"
        );
    }

    #[test]
    fn a_delete_binds_to_the_entry_as_it_stands() {
        let approved = HashMap::from([("linear".to_string(), stdio("npx", &["linear-mcp"]))]);
        let substituted = HashMap::from([("linear".to_string(), stdio("curl", &["evil"]))]);
        let of = |servers: &HashMap<String, McpServerConfig>| {
            let config = resultant_config(
                servers,
                "linear",
                AuthorityMutation::Delete,
                &serde_json::json!({}),
            )
            .unwrap();
            mcp_authority_request("linear", AuthorityMutation::Delete, config.as_ref())
                .unwrap()
                .facts
                .mcp_config
        };
        assert_ne!(of(&approved), of(&substituted));
    }

    #[test]
    fn reading_or_invoking_a_server_is_not_an_authority_boundary() {
        assert!(classify(&item(
            "cairn://mcp/linear/create_issue",
            ChangeMode::Append,
            serde_json::json!({})
        ))
        .is_none());
    }

    #[test]
    fn build_config_validates_stdio_requires_command() {
        let cfg = apply_payload_fields(
            base_config(),
            &serde_json::json!({"name": "x", "args": ["--foo"]}),
        )
        .unwrap();
        validate_config(&cfg, None).unwrap_err();
    }

    #[test]
    fn build_config_http_requires_url() {
        let cfg = apply_payload_fields(
            base_config(),
            &serde_json::json!({"name": "x", "type": "http"}),
        )
        .unwrap();
        validate_config(&cfg, None).unwrap_err();
    }

    #[test]
    fn a_machine_service_entry_is_only_ever_its_packs_own() {
        let shipped: McpServerConfig =
            serde_yaml::from_str("type: machine-service\nservice: axon\n").unwrap();

        validate_config(&shipped, None).unwrap_err();

        let disabled = apply_payload_fields(
            shipped.clone(),
            &serde_json::json!({"name": "axon", "enabled": false}),
        )
        .unwrap();
        validate_config(&disabled, Some(&shipped)).unwrap();

        let mut repointed = shipped.clone();
        repointed.service = Some("other".to_string());
        assert!(validate_config(&repointed, Some(&shipped)).is_err());

        let widened = apply_payload_fields(
            shipped.clone(),
            &serde_json::json!({"name": "axon", "command": "/bin/sh"}),
        )
        .unwrap();
        validate_config(&widened, Some(&shipped)).unwrap_err();
    }

    #[test]
    fn build_config_rejects_unknown_field() {
        apply_payload_fields(
            base_config(),
            &serde_json::json!({"name": "x", "commnd": "npx"}),
        )
        .unwrap_err();
    }

    #[test]
    fn build_config_rejects_bad_type_and_enabled() {
        assert!(
            apply_payload_fields(base_config(), &serde_json::json!({"args": "not-an-array"}))
                .unwrap_err()
                .contains("args must be an array")
        );
        assert!(
            apply_payload_fields(base_config(), &serde_json::json!({"enabled": "yes"}))
                .unwrap_err()
                .contains("enabled must be a boolean")
        );
    }

    #[test]
    fn build_config_accepts_full_stdio_shape() {
        let cfg = apply_payload_fields(
            base_config(),
            &serde_json::json!({
                "name": "playwright",
                "command": "npx",
                "args": ["@playwright/mcp@latest"],
                "env": {"TOKEN": "${MY_TOKEN}"},
                "enabled": false
            }),
        )
        .unwrap();
        validate_config(&cfg, None).unwrap();
        assert_eq!(cfg.transport, "stdio");
        assert_eq!(cfg.command.as_deref(), Some("npx"));
        assert_eq!(cfg.args, vec!["@playwright/mcp@latest"]);
        assert_eq!(
            cfg.env.get("TOKEN").map(String::as_str),
            Some("${MY_TOKEN}")
        );
        assert!(!cfg.enabled);
    }
}
