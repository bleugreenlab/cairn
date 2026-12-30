use cairn_config::library::{located, LibraryKind, LibraryRoots, Origin, ResolveError, Resolved};
use cairn_config::skills::{self as config_skills, FileSkill, SkillMetaUpdate};
use cairn_core::internal::callback::types::McpCallbackRequest;
use cairn_core::internal::orchestrator::Orchestrator;
use cairn_core_base::run_context;
use cairn_uri::{build_project_skill_uri, build_skill_uri};

fn payload_string_array(
    payload: &serde_json::Value,
    key: &str,
) -> Result<Option<Vec<String>>, String> {
    match payload.get(key) {
        None | Some(serde_json::Value::Null) => Ok(None),
        Some(serde_json::Value::Array(values)) => {
            let mut out = Vec::with_capacity(values.len());
            for value in values {
                let entry = value
                    .as_str()
                    .ok_or_else(|| format!("payload.{key} must be an array of strings"))?;
                out.push(entry.to_string());
            }
            Ok(Some(out))
        }
        Some(_) => Err(format!("payload.{key} must be an array of strings")),
    }
}

fn skill_dir_for_commit(skill_md: &std::path::Path) -> std::path::PathBuf {
    skill_md
        .parent()
        .map(std::path::Path::to_path_buf)
        .unwrap_or_else(|| skill_md.to_path_buf())
}

fn skill_not_found_message(skill_id: &str, explicit_project: Option<&str>) -> String {
    match explicit_project {
        Some(project) => {
            format!(
                "Skill not found in project {}: {skill_id}",
                cairn_uri::canonical_project(project)
            )
        }
        None => format!("Skill not found: {skill_id}"),
    }
}

fn reject_project_skill_write_from_agent(
    request: &McpCallbackRequest,
    skill_id: &str,
    is_project_scoped: bool,
) -> Result<(), String> {
    if !is_project_scoped || request.run_id.is_none() {
        return Ok(());
    }

    Err(format!(
        "Project skill '{skill_id}' lives in the logical repository, but direct cairn:// skill mutation bypasses the runner logical-head transaction. Edit .cairn/skills/{skill_id}/SKILL.md as a relative file target with commit_msg instead."
    ))
}

async fn skill_source_issue(
    orch: &Orchestrator,
    request: &McpCallbackRequest,
    explicit: Option<String>,
) -> Option<String> {
    if explicit.is_some() {
        return explicit;
    }
    run_context::lookup_run(&orch.db.local, request)
        .await
        .ok()
        .and_then(|ctx| ctx.issue_key())
}

pub(super) async fn apply_skill_create(
    orch: &Orchestrator,
    request: &McpCallbackRequest,
    payload: &serde_json::Value,
    explicit_project: Option<&str>,
) -> Result<String, String> {
    let name = super::payload_trimmed_non_empty_str(payload, "name", &[])
        .ok_or("payload.name is required and must be a non-empty string")?;
    cairn_config::skill_markdown::validate_skill_name(name)
        .map_err(|e| format!("Invalid skill name: {e}"))?;
    let description = super::payload_non_empty_str(payload, "description", &[])
        .ok_or("payload.description is required and must be a non-empty string")?;
    if description.len() > 1024 {
        return Err("payload.description must be 1024 characters or fewer".to_string());
    }
    let prompt = super::payload_str(payload, "prompt", &[]).ok_or("payload.prompt is required")?;
    let allowed_tools = payload_string_array(payload, "allowedTools")?;
    let source_issue_explicit =
        super::payload_str(payload, "sourceIssue", &[]).map(ToOwned::to_owned);

    let is_project_scoped = explicit_project.is_some();
    reject_project_skill_write_from_agent(request, name, is_project_scoped)?;
    let roots = crate::library_scope::LibraryScope::for_project(orch, explicit_project)
        .await?
        .roots;
    let layer =
        super::write_layer(Some(payload), &roots, explicit_project)?.unwrap_or(Origin::Workspace);

    let conflict_exists = roots
        .layer_dir(LibraryKind::Skill, &layer)
        .is_some_and(|dir| dir.join(name).join("SKILL.md").exists());
    if conflict_exists {
        return Err(format!("Skill already exists: {name}"));
    }

    let skill = FileSkill {
        recorded_view: None,
        parent: None,
        id: name.to_string(),
        name: cairn_config::skill_markdown::titlecase_slug(name),
        description: description.to_string(),
        prompt: prompt.to_string(),
        allowed_tools,
        bundles: Vec::new(),
        origin: layer,
        file_path: std::path::PathBuf::new(),
        dir_path: std::path::PathBuf::new(),
        meta: None,
        has_references: false,
        has_scripts: false,
        has_assets: false,
    };

    let source_issue = skill_source_issue(orch, request, source_issue_explicit).await;
    let meta_update = SkillMetaUpdate {
        updated_by: request.run_id.clone(),
        source_issue,
        source_run_id: request.run_id.clone(),
    };

    let path = config_skills::save_skill(&roots, &skill, None, Some(meta_update))?;

    cairn_core::config::commit_config_paths(
        &[skill_dir_for_commit(&path)],
        &format!("cairn: create skill {name}"),
    );

    let skill_uri = match explicit_project {
        Some(project) => build_project_skill_uri(project, name, &[]),
        None => build_skill_uri(name, &[]),
    };
    orch.enqueue_resource_embed(
        &skill_uri,
        cairn_embeddings::resources::skill_embed_text(description),
    );

    let in_force = super::scope_roots(orch, request, explicit_project)
        .await
        .unwrap_or(roots);
    Ok(super::library_write_ack(
        super::created_resource_ack("skill", name, &skill_uri),
        &in_force,
        LibraryKind::Skill,
        &skill.origin,
        &skill,
    ))
}

fn resolve_addressed_skill(
    roots: &LibraryRoots,
    skill_id: &str,
    explicit_project: Option<&str>,
) -> Result<Resolved<FileSkill>, ResolveError> {
    if explicit_project.is_none() {
        return config_skills::resolve_skill(roots, skill_id);
    }
    let layer = roots
        .project_origin()
        .ok_or_else(|| ResolveError::NotFound {
            kind: LibraryKind::Skill,
            name: skill_id.to_string(),
        })?;
    config_skills::find_skill_in(roots, &layer, skill_id)
}

fn addressed_skill(
    roots: &LibraryRoots,
    skill_id: &str,
    explicit_project: Option<&str>,
) -> Result<Option<FileSkill>, String> {
    match resolve_addressed_skill(roots, skill_id, explicit_project) {
        Ok(found) => Ok(Some(found.item)),
        Err(error) if error.is_not_found() => Ok(None),
        Err(error) => Err(error.to_string()),
    }
}

pub(super) async fn apply_skill_patch(
    orch: &Orchestrator,
    request: &McpCallbackRequest,
    payload: &serde_json::Value,
    skill_id: &str,
    explicit_project: Option<&str>,
) -> Result<String, String> {
    let prompt = super::payload_str(payload, "prompt", &[]);
    let append = super::payload_str(payload, "appendToPrompt", &["append_to_prompt"]);
    let replace_section = super::payload_value(payload, "replaceSection", &["replace_section"]);
    let prompt_mods = [
        prompt.is_some(),
        append.is_some(),
        replace_section.is_some(),
    ]
    .iter()
    .filter(|set| **set)
    .count();
    if prompt_mods > 1 {
        return Err(
            "At most one of prompt, appendToPrompt, or replaceSection may be set".to_string(),
        );
    }

    let roots = super::scope_roots(orch, request, explicit_project).await?;
    let layer = super::write_layer(Some(payload), &roots, explicit_project)?;
    let view = super::layer_view(&roots, layer.as_ref());
    let mut skill = addressed_skill(&view, skill_id, explicit_project)?
        .ok_or_else(|| skill_not_found_message(skill_id, explicit_project))?;
    let layer = layer.filter(|layer| *layer != skill.origin);
    let project_target = layer
        .as_ref()
        .map_or(skill.is_project_scoped(), Origin::is_project);
    reject_project_skill_write_from_agent(request, skill_id, project_target)?;

    if let Some(description) = super::payload_str(payload, "description", &[]) {
        skill.description = description.to_string();
    }
    if let Some(prompt) = prompt {
        skill.prompt = prompt.to_string();
    } else if let Some(append) = append {
        skill.prompt.push('\n');
        skill.prompt.push_str(append);
    } else if let Some(section) = replace_section {
        let heading = section
            .get("heading")
            .and_then(|value| value.as_str())
            .ok_or("payload.replaceSection.heading is required")?;
        let content = section
            .get("content")
            .and_then(|value| value.as_str())
            .ok_or("payload.replaceSection.content is required")?;
        skill.prompt = cairn_config::skill_markdown::replace_section_in_prompt(
            &skill.prompt,
            heading,
            content,
        )
        .map_err(|e| format!("Section replacement failed: {e}"))?;
    }
    if let Some(tools) = payload_string_array(payload, "allowedTools")? {
        skill.allowed_tools = if tools.is_empty() { None } else { Some(tools) };
    }

    let source_issue_explicit =
        super::payload_str(payload, "sourceIssue", &[]).map(ToOwned::to_owned);
    let source_issue = skill_source_issue(orch, request, source_issue_explicit).await;
    let meta_update = SkillMetaUpdate {
        updated_by: request.run_id.clone(),
        source_issue,
        source_run_id: request.run_id.clone(),
    };

    let path = config_skills::save_skill(&roots, &skill, layer.as_ref(), Some(meta_update))?;
    cairn_core::config::commit_config_paths(
        &[skill_dir_for_commit(&path)],
        &format!("cairn: update skill {skill_id}"),
    );

    let skill_uri = match explicit_project {
        Some(project) => build_project_skill_uri(project, skill_id, &[]),
        None => build_skill_uri(skill_id, &[]),
    };
    orch.enqueue_resource_embed(
        &skill_uri,
        cairn_embeddings::resources::skill_embed_text(&skill.description),
    );

    Ok(super::library_write_ack(
        format!("Updated skill '{skill_id}'"),
        &roots,
        LibraryKind::Skill,
        layer.as_ref().unwrap_or(&skill.origin),
        &skill,
    ))
}

pub(super) async fn apply_skill_delete(
    orch: &Orchestrator,
    request: &McpCallbackRequest,
    payload: Option<&serde_json::Value>,
    skill_id: &str,
    explicit_project: Option<&str>,
) -> Result<String, String> {
    let roots = super::scope_roots(orch, request, explicit_project).await?;
    // WHY: an explicit project URI must not delete the workspace skill via the store fallthrough.
    let origin = match super::write_layer(payload, &roots, explicit_project)? {
        Some(layer) if explicit_project.is_none() => layer,
        _ => {
            located(
                resolve_addressed_skill(&roots, skill_id, explicit_project),
                |skill| skill.dir_path,
            )?
            .ok_or_else(|| skill_not_found_message(skill_id, explicit_project))?
            .0
        }
    };
    reject_project_skill_write_from_agent(request, skill_id, origin.is_project())?;
    let changed = config_skills::delete_skill(&roots, skill_id, Some(&origin))?
        .ok_or_else(|| skill_not_found_message(skill_id, explicit_project))?;
    cairn_core::config::commit_config_paths(
        std::slice::from_ref(&changed),
        &format!("cairn: delete skill {skill_id}"),
    );

    let skill_uri = match explicit_project {
        Some(project) => build_project_skill_uri(project, skill_id, &[]),
        None => build_skill_uri(skill_id, &[]),
    };
    orch.enqueue_resource_delete(&skill_uri);

    let reason = payload
        .and_then(|payload| payload.get("reason"))
        .and_then(|value| value.as_str())
        .map(|reason| format!(" (reason: {reason})"))
        .unwrap_or_default();
    Ok(format!("Deleted skill '{skill_id}'{reason}"))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn request(run_id: Option<&str>) -> McpCallbackRequest {
        McpCallbackRequest {
            callback_id: None,
            answer_bound_ms: None,
            cwd: "/empty/scratch".to_string(),
            run_id: run_id.map(str::to_string),
            tool: "write".to_string(),
            payload: serde_json::Value::Null,
            tool_use_id: None,
            thread_id: None,
            origin: None,
        }
    }

    #[test]
    fn project_skill_write_is_rejected_for_authenticated_agent() {
        reject_project_skill_write_from_agent(&request(Some("run-1")), "rust-dev", true)
            .expect_err("project skill writes from agents must use the logical transaction");
    }

    #[test]
    fn workspace_skill_write_is_allowed_for_authenticated_agent() {
        reject_project_skill_write_from_agent(&request(Some("run-1")), "local", false).unwrap();
    }

    #[test]
    fn project_skill_write_is_allowed_for_explicit_ambient_operation() {
        reject_project_skill_write_from_agent(&request(None), "rust-dev", true).unwrap();
    }
}
