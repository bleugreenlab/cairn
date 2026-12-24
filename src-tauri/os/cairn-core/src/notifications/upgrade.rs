use std::collections::BTreeSet;
use std::io::ErrorKind;
use std::path::{Path, PathBuf};

use cairn_config::agent_pins::{self, RetiredPinUpgrade};
use cairn_config::agents::{list_agent_rows, resolve_launch_agent, RetiredAgent, RETIRED_AGENTS};
use cairn_config::library::{LibraryKind, LibraryRoots, Origin};
use cairn_core_base::storage::{run_db_blocking, LocalDb, RowExt};
use cairn_db::turso::params;

use super::{derive, NotificationKind, OperatorNotification, ProjectRef};
use crate::config::{recipes, ConfigResult};
use crate::orchestrator::Orchestrator;

pub(super) const WORKSPACE_ID: &str = "workspace";
const NAMESPACE: &str = "retired-core-agents";

pub(crate) fn migrate(orch: &Orchestrator) -> Result<(), String> {
    let home = &orch.config_dir;
    let local = &orch.db.local;
    let now = orch.services.clock.now();
    let surviving = if home
        .join(RetiredPinUpgrade::Cleanup.marker())
        .try_exists()
        .map_err(|e| e.to_string())?
    {
        None
    } else {
        let project_paths = orch.all_project_paths();
        match run_db_blocking(|| survey(orch, project_paths, now)) {
            Ok(surviving) => surviving,
            Err(error) => {
                log::warn!("Retired agent pin cleanup deferred: {error}");
                None
            }
        }
    };

    let changed =
        agent_pins::upgrade_retired_agent_pins(home, surviving.as_ref(), |phase, notes| {
            run_db_blocking(|| record(local, WORKSPACE_ID, phase.marker(), "agents", notes, now))
        })?;
    if !changed.is_empty() {
        crate::config::commit_and_maybe_push(
            &changed,
            "cairn: migrate retired agent model pins",
            Some(home),
        );
    }
    Ok(())
}

async fn survey(
    orch: &Orchestrator,
    project_paths: Result<Vec<(String, PathBuf)>, String>,
    now: i64,
) -> Result<Option<BTreeSet<String>>, String> {
    let home = &orch.config_dir;
    let local = &orch.db.local;
    let workspace = LibraryRoots::workspace(home);
    let mut names = BTreeSet::new();
    inspect_workspace_agents(&workspace, &mut names)?;
    let mut complete = true;
    record_scope(local, &workspace, WORKSPACE_ID, &Origin::Workspace, now).await?;

    for (id, _) in project_paths? {
        let scope = async {
            let roots = orch.library_roots_async(Some(&id)).await?;
            let project = roots
                .project
                .as_ref()
                .ok_or("Missing project library layer")?;
            let anchor = if project.pinned {
                &project.definitions_root
            } else {
                &project.path
            };
            require_directory(anchor)?;
            directory(&project.definitions_root)?;
            inspect_agent_dir(&project.definitions_root, &mut names)?;
            let origin = roots
                .project_origin()
                .ok_or("Missing project library origin")?;
            record_scope(local, &roots, &id, &origin, now).await
        };
        if let Err(error) = scope.await {
            complete = false;
            log::warn!("Retired agent pin cleanup deferred for project {id}: {error}");
        }
    }
    Ok(complete.then_some(names))
}

fn directory(path: &Path) -> Result<Vec<std::fs::DirEntry>, String> {
    match std::fs::read_dir(path) {
        Ok(entries) => entries.collect::<Result<_, _>>(),
        Err(error) if error.kind() == ErrorKind::NotFound => {
            match std::fs::symlink_metadata(path) {
                Err(error) if error.kind() == ErrorKind::NotFound => Ok(Vec::new()),
                Err(error) => Err(error),
                Ok(_) => Err(error),
            }
        }
        Err(error) => Err(error),
    }
    .map_err(|error| format!("Cannot inspect {}: {error}", path.display()))
}

fn require_directory(path: &Path) -> Result<(), String> {
    let metadata = std::fs::metadata(path)
        .map_err(|error| format!("Cannot inspect {}: {error}", path.display()))?;
    if metadata.is_dir() {
        Ok(())
    } else {
        Err(format!("Not a directory: {}", path.display()))
    }
}

fn inspect_agent_dir(root: &Path, names: &mut BTreeSet<String>) -> Result<(), String> {
    for entry in directory(&root.join(LibraryKind::Agent.dir()))? {
        let path = entry.path();
        if path.extension().is_some_and(|ext| ext == "md") {
            let id = path
                .file_stem()
                .and_then(|stem| stem.to_str())
                .ok_or_else(|| format!("Cannot identify agent definition {path:?}"))?;
            names.insert(id.to_ascii_lowercase());
        }
    }
    Ok(())
}

fn inspect_workspace_agents(
    roots: &LibraryRoots,
    names: &mut BTreeSet<String>,
) -> Result<(), String> {
    use cairn_packs::lock::{uninstall_marker_path, PACKS_DIR};

    require_directory(&roots.workspace)?;
    inspect_agent_dir(&roots.workspace, names)?;
    for entry in directory(&roots.workspace.join(PACKS_DIR))? {
        let ty = entry.file_type().map_err(|error| error.to_string())?;
        if !ty.is_dir() && !ty.is_symlink() {
            continue;
        }
        let name = entry.file_name();
        let id = name
            .to_str()
            .ok_or_else(|| format!("Cannot identify pack {name:?}"))?;
        if uninstall_marker_path(&roots.workspace, id)
            .try_exists()
            .map_err(|error| error.to_string())?
        {
            continue;
        }
        let pack = roots
            .pack(id)
            .ok_or_else(|| format!("Pack {id} could not be loaded"))?;
        require_directory(&pack.root)?;
        let mut pack_names = BTreeSet::new();
        inspect_agent_dir(&pack.root, &mut pack_names)?;
        pack_names.retain(|id| {
            !pack
                .removed
                .iter()
                .any(|(kind, name)| *kind == LibraryKind::Agent && id.eq_ignore_ascii_case(name))
        });
        if pack.id == "core"
            && RETIRED_AGENTS
                .iter()
                .any(|(name, _)| pack_names.contains(*name))
        {
            return Err("The installed core pack has not retired its old agents yet".into());
        }
        names.extend(pack_names);
    }
    Ok(())
}

async fn record_scope(
    db: &LocalDb,
    roots: &LibraryRoots,
    project_id: &str,
    origin: &Origin,
    now: i64,
) -> Result<(), String> {
    let custom = list_agent_rows(roots)?
        .into_iter()
        .filter(|row| {
            row.origin == *origin
                && row.status.is_active()
                && matches!(row.entry, ConfigResult::Ok(_))
        })
        .filter_map(|row| {
            let role = match row.name.to_ascii_lowercase().as_str() {
                "build" | "lead" => "default issue ownership",
                "pr-review" => "independent review",
                _ => return None,
            };
            Some(format!(
                "{} remains a custom agent but no longer controls {role}.",
                row.name
            ))
        })
        .collect::<Vec<_>>();
    record(db, project_id, "custom-overrides", "agents", &custom, now).await?;

    let mut recipes = BTreeSet::new();
    for row in recipes::list_recipe_rows(roots)? {
        if row.origin != *origin || !row.status.is_active() {
            continue;
        }
        let ConfigResult::Ok(recipe) = row.entry else {
            continue;
        };
        let preset = recipe
            .preset
            .as_ref()
            .and_then(|preset| preset.execution.agent.as_deref());
        let bindings = recipe.recipe.nodes.iter().filter_map(|node| {
            if node.node_type != crate::models::RecipeNodeType::Agent {
                return None;
            }
            node.agent_config.as_ref()?.agent_config_id.as_deref()
        });
        for reference in preset.into_iter().chain(bindings) {
            if let Some(replacement) = refused_binding(roots, reference) {
                recipes.insert(format!(
                    "{}: {reference} is retired; {replacement}.",
                    row.name
                ));
            }
        }
    }
    if !recipes.is_empty() {
        let mut notes = vec!["Update these recipes before launching them again:".to_owned()];
        notes.extend(recipes);
        record(db, project_id, "refused-recipes", "recipes", &notes, now).await?;
    }
    Ok(())
}

fn refused_binding(roots: &LibraryRoots, reference: &str) -> Option<&'static str> {
    let (_, RetiredAgent::Refuse(replacement)) = cairn_config::agents::retired_agent(reference)?
    else {
        return None;
    };
    let refused = format!("Agent '{reference}' is retired; {replacement}.");
    matches!(resolve_launch_agent(roots, reference), Err(error) if error == refused)
        .then_some(replacement)
}

async fn record(
    db: &LocalDb,
    project_id: &str,
    category: &str,
    resource: &str,
    notes: &[String],
    now: i64,
) -> Result<(), String> {
    if notes.is_empty() {
        return Ok(());
    }
    let key = format!("notice:{NAMESPACE}:{project_id}:{category}");
    db.execute(
        "INSERT INTO operator_upgrade_notices (entry_key, project_id, category, resource, summary, created_at)
         VALUES (?1, ?2, ?3, ?4, ?5, ?6) ON CONFLICT(entry_key) DO NOTHING",
        params![key, project_id, category, resource, notes.join("\n"), now],
    )
    .await
    .map(|_| ())
    .map_err(|error| error.to_string())
}

pub(super) async fn entries(
    local: &LocalDb,
    home: &Path,
    project: &ProjectRef,
) -> Result<Vec<OperatorNotification>, String> {
    let rows = local
        .query_all(
            "SELECT entry_key, category, resource, summary, created_at
           FROM operator_upgrade_notices WHERE project_id = ?1",
            params![project.id.clone()],
            |row| {
                Ok((
                    row.text(0)?,
                    row.text(1)?,
                    row.text(2)?,
                    row.text(3)?,
                    row.i64(4)?,
                ))
            },
        )
        .await
        .map_err(|error| error.to_string())?;
    Ok(rows
        .into_iter()
        .filter_map(|(key, category, resource, summary, at)| {
            let pending = [RetiredPinUpgrade::Models, RetiredPinUpgrade::Cleanup]
                .into_iter()
                .any(|phase| category == phase.marker() && !home.join(phase.marker()).is_file());
            if pending {
                return None;
            }
            let source = if project.id == WORKSPACE_ID {
                format!("cairn://{resource}")
            } else {
                format!("cairn://p/{}/{resource}", project.key)
            };
            Some(derive::entry(
                project,
                key,
                NotificationKind::Notice,
                at,
                summary,
                source,
                None,
                None,
            ))
        })
        .collect())
}
