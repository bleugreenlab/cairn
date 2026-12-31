pub use cairn_packs::instructions::seed_default_workspace_instructions;
#[doc(hidden)]
pub fn read_workspace_instructions() -> Option<String> {
    let path = cairn_common::paths::cairn_home().join("AGENTS.md");
    let content = std::fs::read_to_string(&path).ok()?;
    let trimmed = content.trim();
    if trimmed.is_empty() {
        None
    } else {
        Some(trimmed.to_string())
    }
}

pub fn read_instructions_for_editor(root: &std::path::Path) -> Result<String, String> {
    let path = root.join("AGENTS.md");
    match std::fs::read_to_string(&path) {
        Ok(content) if content.trim().is_empty() => Ok(String::new()),
        Ok(content) => Ok(content),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(String::new()),
        Err(error) => Err(format!("failed to read {}: {error}", path.display())),
    }
}

pub fn save_instructions(
    root: &std::path::Path,
    content: &str,
    push_workspace: bool,
) -> Result<bool, String> {
    let path = root.join("AGENTS.md");
    match std::fs::read_to_string(&path) {
        Ok(existing) if existing == content => return Ok(false),
        Ok(_) => {}
        Err(error) if error.kind() == std::io::ErrorKind::NotFound && content.is_empty() => {
            return Ok(false);
        }
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
        Err(error) => return Err(format!("failed to read {}: {error}", path.display())),
    }

    std::fs::create_dir_all(root)
        .map_err(|error| format!("failed to create {}: {error}", root.display()))?;
    std::fs::write(&path, content)
        .map_err(|error| format!("failed to write {}: {error}", path.display()))?;
    crate::config::commit_and_maybe_push(
        std::slice::from_ref(&path),
        "cairn: update instructions",
        push_workspace.then_some(root),
    );
    Ok(true)
}

#[derive(Debug, Clone, PartialEq, Eq)]
#[doc(hidden)]
pub struct ProjectInstructions {
    pub(crate) text: String,
    #[doc(hidden)]
    pub rev: String,
    pub(crate) commit_id: String,
}

#[doc(hidden)]
pub async fn read_project_instructions(
    orch: &crate::orchestrator::Orchestrator,
    run_id: &str,
) -> Result<Option<ProjectInstructions>, String> {
    let resolution = crate::runs::branch::resolve_current_for_run(orch, run_id).await?;
    let text = agents_md_at_commit(&resolution.object_repository_path, &resolution.commit_id)?;
    Ok(text.map(|text| ProjectInstructions {
        text,
        rev: resolution.rev,
        commit_id: resolution.commit_id,
    }))
}

// WHY: Git stores symlinks as target-path blobs; object-store reads follow them within the commit to match checkout behavior.
const SYMLINK_MODE: u16 = 0o120000;
const MAX_LINK_HOPS: usize = 8;

fn agents_md_at_commit(
    repository: &std::path::Path,
    commit_id: &str,
) -> Result<Option<String>, String> {
    use cairn_codec::objects::{ObjectReadError, ObjectReadLimits, ObjectStore, TreeEntryKind};
    let store = ObjectStore::new(repository, None)
        .map_err(|error| format!("open repository object store: {error}"))?;
    let limits = ObjectReadLimits::new(None, None, None, std::time::Duration::from_secs(30));
    let mut path = "AGENTS.md".to_string();
    for hop in 0..=MAX_LINK_HOPS {
        let (directory, name) = match path.rsplit_once('/') {
            Some((directory, name)) => (directory, name),
            None => ("", path.as_str()),
        };
        let entries = match store.entries_at_commit(commit_id, directory, &limits) {
            Ok(entries) => entries,
            Err(ObjectReadError::PathNotFound(_)) if hop == 0 => return Ok(None),
            Err(error) => return Err(format!("read {path} at {commit_id}: {error}")),
        };
        let Some(entry) = entries.into_iter().find(|entry| entry.name == name) else {
            if hop == 0 {
                return Ok(None);
            }
            return Err(format!(
                "AGENTS.md links to {path}, which {commit_id} does not hold"
            ));
        };
        if entry.kind != TreeEntryKind::Blob {
            return Err(format!("{path} at {commit_id} is a directory"));
        }
        let bytes = store
            .blob(&entry.oid, &limits)
            .map_err(|error| format!("read {path} at {commit_id}: {error}"))?;
        let content = String::from_utf8_lossy(&bytes);
        if entry.mode != SYMLINK_MODE {
            let trimmed = content.trim();
            return Ok((!trimmed.is_empty()).then(|| trimmed.to_string()));
        }
        path = link_target(&path, &content)?;
    }
    Err(format!(
        "AGENTS.md at {commit_id} is a chain of more than {MAX_LINK_HOPS} symlinks"
    ))
}

#[cfg(feature = "test-utils")]
#[doc(hidden)]
pub fn link_target_for_test(link: &str, target: &str) -> Result<String, String> {
    link_target(link, target)
}

fn link_target(link: &str, target: &str) -> Result<String, String> {
    let target = target.trim_end_matches('\n');
    if target.starts_with('/') {
        return Err(format!("{link} links outside the repository, to {target}"));
    }
    let mut parts: Vec<&str> = link.split('/').collect();
    parts.pop();
    for part in target.split('/') {
        match part {
            "" | "." => {}
            ".." => {
                if parts.pop().is_none() {
                    return Err(format!("{link} links outside the repository, to {target}"));
                }
            }
            name => parts.push(name),
        }
    }
    Ok(parts.join("/"))
}

#[doc(hidden)]
pub fn project_instructions_for_launch(
    orch: &crate::orchestrator::Orchestrator,
    run_id: &str,
) -> Option<String> {
    let short = &run_id[..run_id.len().min(8)];
    match cairn_core_base::storage::run_db_blocking(|| read_project_instructions(orch, run_id)) {
        Ok(Some(found)) => {
            log::info!(
                "run {short}: project instructions AGENTS.md at {} ({}): {} bytes, about {} tokens",
                found.rev,
                &found.commit_id[..found.commit_id.len().min(12)],
                found.text.len(),
                found.text.len().div_ceil(4),
            );
            Some(found.text)
        }
        Ok(None) => {
            log::debug!("run {short}: the project has no AGENTS.md at its coordinate");
            None
        }
        Err(error) => {
            log::warn!("run {short}: launching without project instructions: {error}");
            None
        }
    }
}

pub(crate) async fn read_project_preferences(
    orch: &crate::orchestrator::Orchestrator,
    project_id: Option<&str>,
) -> Result<Option<String>, String> {
    let Some(project_id) = project_id else {
        return Ok(None);
    };
    let db = cairn_core_base::routing::routing_db_for_id(&orch.db, project_id)
        .await
        .map_err(|error| error.to_string())?;
    let saved = cairn_core_base::projects::preferences::by_id(&db, project_id)
        .await
        .map_err(|error| error.to_string())?;
    Ok(saved
        .map(|saved| saved.body)
        .filter(|body| !body.trim().is_empty()))
}

#[doc(hidden)]
pub fn project_preferences_for_launch(
    orch: &crate::orchestrator::Orchestrator,
    run_id: &str,
    project_id: Option<&str>,
) -> Option<String> {
    match cairn_core_base::storage::run_db_blocking(|| read_project_preferences(orch, project_id)) {
        Ok(found) => found,
        Err(error) => {
            log::warn!(
                "run {}: launching without project preferences: {error}",
                &run_id[..run_id.len().min(8)]
            );
            None
        }
    }
}
