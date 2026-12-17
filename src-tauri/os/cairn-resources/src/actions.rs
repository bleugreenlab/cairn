//! Action resource reads: the `cairn://actions` collection and single actions.
//!
//! Action definitions are DB-backed (`action_configs`), unlike the
//! file-backed recipes/agents. The
//! contextual collection lists user-defined workspace + current-project actions
//! (built-in PR/issue actions are internal and excluded). Workspace actions use
//! the `default` workspace id, matching what `change create` writes.

use cairn_core::action_configs::queries as action_queries;
use cairn_core::internal::callback::types::McpCallbackRequest;
use cairn_core::internal::orchestrator::Orchestrator;
use cairn_core::models::ActionConfig;
use cairn_core_base::run_context;
use cairn_uri::{build_action_uri, build_project_action_uri};

/// Workspace id used for workspace-scoped action definitions.
const WORKSPACE_ID: &str = "default";

fn scope_label(action: &ActionConfig) -> &'static str {
    if action.project_id.is_some() {
        "project"
    } else {
        "workspace"
    }
}

fn action_link(action: &ActionConfig, project_key: Option<&str>) -> String {
    match (action.project_id.as_deref(), project_key) {
        (Some(_), Some(key)) => build_project_action_uri(key, &action.id),
        _ => build_action_uri(&action.id),
    }
}

/// Render the actions collection (workspace + current/explicit project).
pub(crate) async fn read_actions_collection(
    orch: &Orchestrator,
    request: &McpCallbackRequest,
    explicit_project: Option<&str>,
) -> Result<String, String> {
    let (project_id, project_key): (Option<String>, Option<String>) = match explicit_project {
        Some(project) => {
            // A team project's `projects` row lives in its replica; resolve the
            // owning db by key first so the id (and its team prefix) is found.
            let project_db = orch.db.for_project(project).await;
            match run_context::project_id_by_key(&project_db, project).await {
                Ok(id) => (Some(id), Some(cairn_uri::canonical_project(project))),
                Err(e) => return Err(e),
            }
        }
        None => match run_context::lookup_run_routed(&orch.db, request).await {
            // A team run's row lives in its replica, so resolve the run context
            // through the routed lookup (mirroring recipes/agents' current_run_project)
            // rather than the private DB — otherwise a team run falls back to the
            // workspace-only list instead of its project-context action set.
            Ok((ctx, _db)) => (Some(ctx.project_id), Some(ctx.project_key)),
            Err(_) => (None, None),
        },
    };

    // Agent-facing effective set: workspace actions inherited, project actions
    // shadowing by name, per-project disabled names removed. Without a project
    // context, only workspace actions are visible.
    let actions: Vec<ActionConfig> = match project_id.as_deref() {
        Some(project_id) => {
            // A team project's own actions live in its replica; workspace actions
            // and disable overrides stay private (see list_action_configs_for_context).
            let project_db =
                match cairn_core_base::projects::crud::owning_db(&orch.db, project_id).await {
                    Ok(db) => db,
                    Err(e) => return Err(format!("Error listing actions: {e}")),
                };
            match action_queries::list_action_configs_for_context(
                &orch.db.local,
                &project_db,
                project_id,
                false,
            )
            .await
            {
                Ok(list) => list,
                Err(e) => return Err(format!("Error listing actions: {e}")),
            }
        }
        None => match action_queries::list_action_configs(
            &orch.db.local,
            Some(WORKSPACE_ID),
            None,
            false,
        )
        .await
        {
            Ok(list) => list,
            Err(e) => return Err(format!("Error listing actions: {e}")),
        },
    };

    let header = match project_key.as_deref() {
        Some(key) => format!("# Actions — {key} context\n\n"),
        None => "# Actions — workspace\n\n".to_string(),
    };
    let mut out = header;
    out.push_str(&format!("{} action(s)\n\n", actions.len()));

    if actions.is_empty() {
        out.push_str("No actions found.\n\n");
    } else {
        for action in &actions {
            out.push_str(&format!(
                "- [{}]({}) [{}] — {}\n",
                action.name,
                action_link(action, project_key.as_deref()),
                scope_label(action),
                action.description,
            ));
        }
        out.push('\n');
    }

    Ok(out)
}

/// Render a single action: name, description, command template, schemas, actions.
pub(crate) async fn read_action(
    orch: &Orchestrator,
    action_id: &str,
    explicit_project: Option<&str>,
) -> Result<String, String> {
    // Route by the action id (team-prefixed for a team project's action); a bare
    // id is a strict no-op onto the private DB.
    let db = match cairn_core_base::projects::crud::owning_db(&orch.db, action_id).await {
        Ok(db) => db,
        Err(e) => return Err(format!("Error loading action: {e}")),
    };
    let action = match action_queries::get_action_config(&db, action_id).await {
        Ok(Some(action)) => action,
        Ok(None) => return Err(not_found(action_id, explicit_project)),
        Err(e) => return Err(format!("Error loading action: {e}")),
    };

    // Explicit project scope is project-only.
    if explicit_project.is_some() && action.project_id.is_none() {
        return Err(not_found(action_id, explicit_project));
    }

    let mut out = format!(
        "# Action `{}` — {}\n\n[{}]{}\n\n",
        action.id,
        action.name,
        scope_label(&action),
        if action.is_builtin {
            " [built-in, read-only]"
        } else {
            ""
        },
    );
    if !action.description.is_empty() {
        out.push_str(&format!("{}\n\n", action.description));
    }
    if let Some(template) = action.command_template.as_deref().filter(|t| !t.is_empty()) {
        out.push_str("## command template\n");
        out.push_str("```\n");
        out.push_str(template);
        out.push_str("\n```\n\n");
    }
    if let Some(schema) = &action.input_schema {
        out.push_str("## input schema\n");
        out.push_str("```json\n");
        out.push_str(&serde_json::to_string_pretty(schema).unwrap_or_default());
        out.push_str("\n```\n\n");
    }

    Ok(out)
}

fn not_found(action_id: &str, explicit_project: Option<&str>) -> String {
    match explicit_project {
        Some(project) => format!(
            "Action not found in project {}: {action_id}",
            cairn_uri::canonical_project(project)
        ),
        None => format!("Action not found: {action_id}"),
    }
}
