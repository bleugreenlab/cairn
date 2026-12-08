//! Agent resource reads: the `cairn://agents` collection and single agents.
//!
//! Mirrors the recipes read surface, file-backed via `config::agents`. The
//! contextual collection lists every agent the resolver sees across the
//! current project, the workspace and installed packs, each with the layer it
//! resolves from and what it shadows; a project definition that is skipped
//! (the project is untrusted) is listed with why. An explicit project
//! collection is project-only.

use cairn_config::library::{self, LibraryKind, LibraryRoots, Listed};
use std::path::PathBuf;

use cairn_core::config::agents::{self as config_agents, FileAgent};
use cairn_core::internal::mcp::handlers::skills_resources::{
    current_run_project, project_path_by_key,
};
use cairn_core::internal::mcp::types::McpCallbackRequest;
use cairn_core::internal::orchestrator::Orchestrator;
use cairn_core::internal::resource_support::library_listing::{
    links, origin_lines, render_collection,
};

/// Resolve the project key + repo path for the requested scope. Mirrors recipes.
async fn resolve_scope(
    orch: &Orchestrator,
    request: &McpCallbackRequest,
    explicit_project: Option<&str>,
) -> Result<(Option<String>, Option<PathBuf>), String> {
    if let Some(project) = explicit_project {
        let path = project_path_by_key(orch, project).await?;
        Ok((Some(cairn_uri::canonical_project(project)), Some(path)))
    } else {
        match current_run_project(orch, request).await {
            Some((key, path)) => Ok((Some(key), path)),
            None => Ok((None, None)),
        }
    }
}

/// Render the agents collection (workspace + project, project shadows workspace by id).
pub(crate) async fn read_agents_collection(
    orch: &Orchestrator,
    request: &McpCallbackRequest,
    explicit_project: Option<&str>,
) -> Result<String, String> {
    let (project_key, project_path) = match resolve_scope(orch, request, explicit_project).await {
        Ok(scope) => scope,
        Err(e) => return Err(e),
    };

    let rows = match config_agents::list_agent_rows(&LibraryRoots::at(
        &orch.config_dir,
        project_path.as_deref(),
    )) {
        Ok(rows) => rows,
        Err(e) => return Err(format!("Error listing agents: {e}")),
    };
    Ok(render_rows(
        rows,
        project_key.as_deref(),
        explicit_project.is_some(),
    ))
}

fn render_rows(
    rows: Vec<Listed<FileAgent>>,
    project_key: Option<&str>,
    project_only: bool,
) -> String {
    render_collection(
        "Agents",
        "agent",
        LibraryKind::Agent,
        rows,
        project_key,
        project_only,
        &links(LibraryKind::Agent),
        |agent: &FileAgent| agent.name.clone(),
    )
}

/// Render a single agent: id, name, description, tier, tools, and actions.
pub(crate) async fn read_agent(
    orch: &Orchestrator,
    request: &McpCallbackRequest,
    agent_id: &str,
    explicit_project: Option<&str>,
) -> Result<String, String> {
    let (_, project_path) = match resolve_scope(orch, request, explicit_project).await {
        Ok(scope) => scope,
        Err(e) => return Err(e),
    };

    let resolved = match config_agents::resolve_agent(
        &LibraryRoots::at(&orch.config_dir, project_path.as_deref()),
        agent_id,
    ) {
        Ok(resolved) => resolved,
        Err(error) if error.is_not_found() => return Err(not_found(agent_id, explicit_project)),
        // Untrusted, colliding or unreadable: the refusal names
        // the definition and what the operator does about it.
        Err(error) => return Err(format!("{error}\n")),
    };

    // Explicit project scope is project-only: never resolve a shared workspace
    // agent behind an explicit project URI.
    if explicit_project.is_some() && !resolved.origin.is_project() {
        return Err(not_found(agent_id, explicit_project));
    }
    Ok(render_agent(&resolved))
}

pub(crate) fn render_agent(resolved: &library::Resolved<FileAgent>) -> String {
    let agent = &resolved.item;
    let mut out = format!("# Agent `{}` — {}\n\n", agent.id, agent.name);
    out.push_str(&origin_lines(
        LibraryKind::Agent,
        &agent.id,
        &resolved.origin,
        &resolved.shadows,
    ));
    out.push('\n');
    if !agent.description.is_empty() {
        out.push_str(&format!("{}\n\n", agent.description));
    }
    if !agent.models.is_empty() {
        let entries: Vec<String> = agent.models.iter().map(ToString::to_string).collect();
        out.push_str(&format!("- models: [{}]\n", entries.join(", ")));
    }
    if let Some(skills) = agent.skills.as_ref().filter(|s| !s.is_empty()) {
        out.push_str(&format!("- skills: {}\n", skills.join(", ")));
    }
    out.push('\n');
    out.push_str("## prompt\n");
    out.push_str(&agent.prompt);
    out.push_str("\n\n");

    out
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
