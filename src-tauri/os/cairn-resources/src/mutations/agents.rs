use cairn_config::library::{located, LibraryKind, LibraryRoots, Origin, ResolveError, Resolved};
use std::path::PathBuf;

use cairn_uri::{build_agent_uri, build_project_agent_uri};

use cairn_config::agent_markdown::parse_agent_markdown_in;
use cairn_core::agents::{agent_to_markdown, AgentExportData};
use cairn_core::config::agents::{self as config_agents, FileAgent};
use cairn_core::internal::callback::types::McpCallbackRequest;
use cairn_core::internal::orchestrator::Orchestrator;
use cairn_core::models::slugify;
use cairn_core::models::{AgentClassification, AgentNetwork, Fence, LegacyOnEscape, LegacySandbox};

fn payload_string_array(
    payload: &serde_json::Value,
    key: &str,
    alias: Option<&str>,
) -> Result<Option<Vec<String>>, String> {
    let aliases = alias.into_iter().collect::<Vec<_>>();
    let value = super::payload_value(payload, key, &aliases);
    match value {
        None | Some(serde_json::Value::Null) => Ok(None),
        Some(serde_json::Value::Array(values)) => {
            let mut out = Vec::with_capacity(values.len());
            for value in values {
                let entry = value
                    .as_str()
                    .map(str::trim)
                    .filter(|v| !v.is_empty())
                    .ok_or_else(|| {
                        format!("payload.{key} must be an array of non-empty strings")
                    })?;
                out.push(entry.to_string());
            }
            Ok(Some(out))
        }
        Some(_) => Err(format!("payload.{key} must be an array of strings")),
    }
}

fn parse_enum<T: serde::de::DeserializeOwned>(
    payload: &serde_json::Value,
    key: &str,
    alias: Option<&str>,
) -> Result<Option<T>, String> {
    let aliases = alias.into_iter().collect::<Vec<_>>();
    let value = super::payload_value(payload, key, &aliases);
    match value {
        None | Some(serde_json::Value::Null) => Ok(None),
        Some(value) => serde_json::from_value::<T>(value.clone())
            .map(Some)
            .map_err(|e| format!("payload.{key} is invalid: {e}")),
    }
}

pub(super) fn apply_fields(
    agent: &mut FileAgent,
    payload: &serde_json::Value,
) -> Result<(), String> {
    if let Some(description) = super::payload_str(payload, "description", &[]) {
        agent.description = description.to_string();
    }
    if let Some(prompt) = super::payload_str(payload, "prompt", &[]) {
        agent.prompt = prompt.to_string();
    }
    if let Some(models) = payload_string_array(payload, "models", None)? {
        agent.models = cairn_config::allotment::parse_allotment(&models)
            .map_err(|e| format!("payload.models is invalid: {e}"))?;
    }
    if let Some(icon) = super::payload_str(payload, "icon", &[]) {
        agent.icon = Some(icon.to_string());
    }
    if let Some(fence) = parse_enum::<Fence>(payload, "fence", None)? {
        agent.fence = Some(fence);
    } else {
        let legacy_sandbox = parse_enum::<LegacySandbox>(payload, "sandbox", None)?;
        let legacy_on_escape =
            parse_enum::<LegacyOnEscape>(payload, "onEscape", Some("on_escape"))?;
        if legacy_sandbox.is_some() || legacy_on_escape.is_some() {
            agent.fence = Some(Fence::from_legacy(legacy_sandbox, legacy_on_escape));
        }
    }
    if let Some(network) = parse_enum::<AgentNetwork>(payload, "network", None)? {
        agent.network = Some(network);
    }
    if let Some(allowed) =
        payload_string_array(payload, "allowedMcpServers", Some("allowed_mcp_servers"))?
    {
        agent.allowed_mcp_servers = Some(allowed);
    }
    if let Some(skills) = payload_string_array(payload, "skills", None)? {
        agent.skills = Some(skills);
    }
    if let Some(read_only) = parse_enum::<bool>(payload, "readOnly", None)? {
        agent.read_only = read_only;
    }
    if parse_enum::<bool>(payload, "system", None)? == Some(true) {
        return Err("system: true is reserved for agents in the core pack".into());
    }
    if let Some(hooks) = payload.get("hooks") {
        if !hooks.is_null() {
            agent.hooks = Some(hooks.clone());
        }
    }
    Ok(())
}

fn validate_roundtrip(agent: &FileAgent) -> Result<(), String> {
    let markdown = agent_to_markdown(AgentExportData {
        id: &agent.id,
        name: &agent.name,
        description: &agent.description,
        models: &agent.models,
        prompt: &agent.prompt,
        fence: agent.fence,
        network: agent.network,
        allowed_mcp_servers: agent.allowed_mcp_servers.as_deref(),
        skills: agent.skills.as_deref(),
        hooks: agent.hooks.as_ref(),
        icon: agent.icon.as_deref(),
        bundles: &agent.bundles,
        seed_budget_tokens: None,
        seed_eras: None,
        read_only: agent.read_only,
    });
    parse_agent_markdown_in(&markdown, Some(&agent.id), &agent.origin).map(|_| ())
}

fn agent_file_exists(roots: &LibraryRoots, id: &str, layer: &Origin) -> bool {
    roots
        .layer_dir(LibraryKind::Agent, layer)
        .is_some_and(|dir| dir.join(format!("{id}.md")).exists())
}

fn resolve_addressed_agent(
    roots: &LibraryRoots,
    agent_id: &str,
    explicit_project: Option<&str>,
) -> Result<Resolved<FileAgent>, ResolveError> {
    match (explicit_project, roots.project_origin()) {
        (Some(_), Some(layer)) => config_agents::find_agent_in(roots, &layer, agent_id),
        _ => config_agents::resolve_agent(roots, agent_id),
    }
}

fn addressed_agent(
    roots: &LibraryRoots,
    agent_id: &str,
    explicit_project: Option<&str>,
) -> Result<FileAgent, String> {
    match resolve_addressed_agent(roots, agent_id, explicit_project) {
        Ok(resolved) => Ok(resolved.item),
        Err(error) if error.is_not_found() => Err(not_found(agent_id, explicit_project)),
        Err(error) => Err(error.to_string()),
    }
}

pub(super) async fn apply_agent_create(
    orch: &Orchestrator,
    request: &McpCallbackRequest,
    payload: &serde_json::Value,
    explicit_project: Option<&str>,
) -> Result<String, String> {
    let name = super::payload_trimmed_non_empty_str(payload, "name", &[])
        .ok_or("payload.name is required and must be a non-empty string")?;
    let id = slugify(name);

    let roots = super::scope_roots(orch, request, explicit_project).await?;
    let layer =
        super::write_layer(Some(payload), &roots, explicit_project)?.unwrap_or(Origin::Workspace);
    if agent_file_exists(&roots, &id, &layer) {
        return Err(format!("Agent already exists: {id}"));
    }

    let mut agent = FileAgent {
        id: id.clone(),
        name: name.to_string(),
        description: String::new(),
        prompt: String::new(),
        models: Vec::new(),
        fence: None,
        network: None,
        allowed_mcp_servers: None,
        skills: None,
        hooks: None,
        icon: None,
        bundles: Vec::new(),
        origin: layer,
        file_path: PathBuf::new(),
        seed_budget_tokens: None,
        seed_eras: None,
        read_only: false,
        system: false,
    };
    apply_fields(&mut agent, payload)?;
    validate_roundtrip(&agent)?;

    let path = config_agents::save_agent(
        &roots,
        &agent,
        None,
        config_agents::AgentFenceGate::Unverified,
    )?;
    cairn_core::config::commit_config_paths(
        &config_agents::agent_stage_paths(&roots, &path),
        &format!("cairn: create agent {id}"),
    );
    let agent_uri = match explicit_project {
        Some(project) => build_project_agent_uri(project, &id),
        None => build_agent_uri(&id),
    };
    Ok(super::library_write_ack(
        super::created_resource_ack("agent", &id, &agent_uri),
        &roots,
        LibraryKind::Agent,
        &agent.origin,
        &agent,
    ))
}

pub(super) async fn apply_agent_patch(
    orch: &Orchestrator,
    request: &McpCallbackRequest,
    payload: &serde_json::Value,
    agent_id: &str,
    explicit_project: Option<&str>,
) -> Result<String, String> {
    let roots = super::scope_roots(orch, request, explicit_project).await?;
    let layer = super::write_layer(Some(payload), &roots, explicit_project)?;
    let view = super::layer_view(&roots, layer.as_ref());
    let mut agent = if explicit_project.is_none()
        && layer.is_none()
        && AgentClassification::from_id(agent_id) == AgentClassification::System
    {
        config_agents::resolve_core_system_agent(&view, agent_id)?.item
    } else {
        addressed_agent(&view, agent_id, explicit_project)?
    };
    let layer = layer.filter(|layer| *layer != agent.origin);

    if let Some(name) = super::payload_trimmed_non_empty_str(payload, "name", &[]) {
        agent.name = name.to_string();
    }
    apply_fields(&mut agent, payload)?;
    validate_roundtrip(&agent)?;

    let path = config_agents::save_agent(
        &roots,
        &agent,
        layer.as_ref(),
        config_agents::AgentFenceGate::Unverified,
    )?;
    cairn_core::config::commit_config_paths(
        &config_agents::agent_stage_paths(&roots, &path),
        &format!("cairn: update agent {agent_id}"),
    );
    Ok(super::library_write_ack(
        format!("Updated agent '{agent_id}'"),
        &roots,
        LibraryKind::Agent,
        layer.as_ref().unwrap_or(&agent.origin),
        &agent,
    ))
}

pub(super) async fn apply_agent_delete(
    orch: &Orchestrator,
    request: &McpCallbackRequest,
    payload: Option<&serde_json::Value>,
    agent_id: &str,
    explicit_project: Option<&str>,
) -> Result<String, String> {
    let roots = super::scope_roots(orch, request, explicit_project).await?;
    let origin = match super::write_layer(payload, &roots, explicit_project)? {
        Some(layer) if explicit_project.is_none() => layer,
        _ => {
            located(
                resolve_addressed_agent(&roots, agent_id, explicit_project),
                |agent| agent.file_path,
            )?
            .ok_or_else(|| not_found(agent_id, explicit_project))?
            .0
        }
    };
    let changed = config_agents::delete_agent(
        &roots,
        agent_id,
        Some(&origin),
        config_agents::AgentFenceGate::Unverified,
    )?
    .ok_or_else(|| not_found(agent_id, explicit_project))?;
    cairn_core::config::commit_config_paths(
        &config_agents::agent_stage_paths(&roots, &changed),
        &format!("cairn: delete agent {agent_id}"),
    );
    Ok(match origin.pack_id() {
        Some(pack) => format!("Removed agent '{agent_id}' from pack {pack}"),
        None => format!("Deleted agent '{agent_id}'"),
    })
}

fn not_found(agent_id: &str, explicit_project: Option<&str>) -> String {
    match explicit_project {
        Some(project) => format!(
            "Agent not found in project {}: {agent_id}",
            cairn_uri::canonical_project(project)
        ),
        None => format!("Agent not found: {agent_id}"),
    }
}
