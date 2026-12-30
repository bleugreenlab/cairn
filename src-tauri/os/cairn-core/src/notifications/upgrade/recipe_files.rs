use std::path::Path;

use cairn_core_base::storage::run_db_blocking;

use crate::orchestrator::Orchestrator;
use cairn_core_base::library_roots::recipe_files::{self, RecipeFile};
use cairn_core_base::project_source_context::ProjectSourceContext;

const MARKER: &str = "recipe-files-noticed";
const CATEGORY: &str = "recipe-files";
const RESOURCE: &str = "cairn://skills/recipe-authoring";
const SHOWN_SETTINGS: usize = 400;

pub(super) fn migrate(orch: &Orchestrator) -> Result<(), String> {
    let marker = orch.config_dir.join(MARKER);
    if marker.try_exists().map_err(|error| error.to_string())? {
        return Ok(());
    }
    let projects = orch.all_project_paths()?;
    if run_db_blocking(|| survey(orch, projects))? {
        std::fs::write(&marker, b"")
            .map_err(|error| format!("Failed to write {}: {error}", marker.display()))?;
        crate::config::commit_and_maybe_push(
            &[marker],
            "cairn: record that recipe files were noticed",
            Some(&orch.config_dir),
        );
    }
    Ok(())
}

async fn survey(
    orch: &Orchestrator,
    projects: Vec<(String, std::path::PathBuf)>,
) -> Result<bool, String> {
    // WHY: boot loads project trust on its own task, and until it lands every
    // project reads as untrusted.
    crate::projects::library_trust::refresh(&orch.db, None).await?;
    let home = &orch.config_dir;
    let files = recipe_files::on_disk(home, recipe_files::DIR, recipe_files::DIR, true)?;
    record(
        orch,
        super::WORKSPACE_ID,
        "In your Cairn home:",
        &files,
        true,
    )
    .await?;

    let mut complete = true;
    for (id, _) in projects {
        if let Err(error) = record_project(orch, home, &id).await {
            complete = false;
            log::warn!("Recipe file notice deferred for project {id}: {error}");
        }
    }
    Ok(complete)
}

async fn record_project(orch: &Orchestrator, home: &Path, id: &str) -> Result<(), String> {
    let ctx = ProjectSourceContext::load_in(&orch.db.local, home, id).await?;
    let trusted =
        cairn_config::project_source::library_root(&ctx.source(), &ctx.project_key, &ctx.checkout)
            .trust
            .is_trusted();
    let files = recipe_files::in_project(home, &ctx, trusted)?;
    let place = if trusted {
        "In this project:"
    } else {
        "In this project, which is not trusted, so only the paths are shown:"
    };
    record(orch, id, place, &files, trusted).await
}

async fn record(
    orch: &Orchestrator,
    project_id: &str,
    place: &str,
    files: &[RecipeFile],
    show_settings: bool,
) -> Result<(), String> {
    if files.is_empty() {
        return Ok(());
    }
    let mut notes = vec![format!(
        "Cairn no longer reads recipe files. Send their settings as `execution` when you file an \
         issue, then delete the files when you are done with them. {place}"
    )];
    notes.extend(files.iter().map(|file| {
        if show_settings {
            format!("{}: {}", file.path, settings(file.text.as_deref()))
        } else {
            file.path.clone()
        }
    }));
    super::record(
        &orch.db.local,
        project_id,
        CATEGORY,
        RESOURCE,
        &notes,
        orch.services.clock.now(),
    )
    .await
}

fn settings(text: Option<&str>) -> String {
    let Some(text) = text else {
        return "a link, or not readable, so its settings are not shown".to_owned();
    };
    let Ok(serde_yaml::Value::Mapping(file)) = serde_yaml::from_str(text) else {
        return "not readable as YAML".to_owned();
    };
    let Some(execution) = file.get("execution") else {
        return "a step graph, which has no `execution` settings to copy".to_owned();
    };
    let Ok(json) = serde_json::to_string(execution) else {
        return "not readable as YAML".to_owned();
    };
    if json.chars().count() <= SHOWN_SETTINGS {
        return format!("execution: {json}");
    }
    let start: String = json.chars().take(SHOWN_SETTINGS).collect();
    format!("execution: {start}… (shortened; the file has the rest)")
}
