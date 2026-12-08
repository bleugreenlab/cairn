//! `cairn://packs/<pack>/<kind>/<name>`: one pack's own version of a library
//! item, read whether or not a nearer layer shadows it.
//!
//! Nothing here loads a definition. The pack address goes to the kind's own
//! resolver, which already accepts it because launches and configs use it to
//! pin a pack's version, and the kind's own renderer draws the result. The
//! bare name is then resolved once more, through the same layers a plain
//! reference uses, to say whether this version is in force or what shadows it.
//! A pack the app ships but this workspace has not installed is read from the
//! shipped tree, offered to the resolver as one more pack layer.

use std::path::{Path, PathBuf};

use cairn_config::library::{
    self, LibraryKind, LibraryRoots, Origin, PackLayer, ResolveError, Resolved,
};
use cairn_uri::build_pack_uri;

use super::packs::{pack_catalog, PackCatalog, PackCatalogEntry, PackItemState};
use cairn_core::config::machine_services::MachineServiceSnapshot;
use cairn_core::config::pack;
use cairn_core::config::recipes::FileRecipe;
use cairn_core::config::{
    agents as config_agents, recipes as config_recipes, responses as config_responses,
    routes as config_routes, skills as config_skills, workflows as config_workflows,
};
use cairn_core::internal::mcp::handlers::skills_resources::{
    current_run_project, render_skill, SkillScopeUri,
};
use cairn_core::internal::mcp::types::McpCallbackRequest;
use cairn_core::internal::orchestrator::{DecisionDiagnostic, Orchestrator};
use cairn_core::internal::resource_support::library_listing::{item_link, links, origin_lines};

pub(crate) async fn read_pack_item(
    orch: &Orchestrator,
    request: &McpCallbackRequest,
    pack_id: &str,
    kind: LibraryKind,
    name: &str,
) -> Result<String, String> {
    let (project_key, project_path) = match current_run_project(orch, request).await {
        Some((key, path)) => (Some(key), path),
        None => (None, None),
    };
    let catalog = pack_catalog(
        &orch.config_dir,
        &orch.library,
        &MachineServiceSnapshot::capture(orch),
    );
    let roots = LibraryRoots::at(&orch.config_dir, project_path.as_deref());
    let read = PackItemRead {
        roots: &roots,
        catalog: &catalog,
        shipped_root: shipped_root(&orch.config_dir, pack_id),
        project_key: project_key.as_deref(),
        pack_id,
        kind,
        name,
    };
    render_pack_item(&read, &|recipe| {
        orch.decision_diagnostics(&recipe.recipe.nodes, None)
    })
}

/// Where the app's bundle keeps pack `pack_id`, when it ships one.
fn shipped_root(config_dir: &Path, pack_id: &str) -> Option<PathBuf> {
    let resource_dir = pack::source_dir(config_dir)?;
    pack::discover_available_packs(&resource_dir)
        .into_iter()
        .find(|manifest| manifest.id == pack_id)
        .map(|manifest| manifest.root)
}

/// Everything one read needs, with the orchestrator already taken out.
struct PackItemRead<'a> {
    /// The layers a bare reference resolves through in the reader's context.
    roots: &'a LibraryRoots,
    catalog: &'a PackCatalog,
    /// The bundle's copy of the pack, read when the pack is not installed.
    shipped_root: Option<PathBuf>,
    project_key: Option<&'a str>,
    pack_id: &'a str,
    kind: LibraryKind,
    name: &'a str,
}

type Diagnose<'a> = dyn Fn(&FileRecipe) -> Vec<DecisionDiagnostic> + 'a;

fn render_pack_item(read: &PackItemRead, diagnose: &Diagnose) -> Result<String, String> {
    let Some(entry) = read.catalog.find(read.pack_id) else {
        return Err(pack_not_found(read.catalog, read.pack_id));
    };
    let installed = read.roots.pack(read.pack_id).is_some();
    let pinned_roots = if installed {
        read.roots.clone()
    } else {
        let Some(root) = &read.shipped_root else {
            return Err(not_on_this_machine(entry, read));
        };
        let mut roots = read.roots.clone();
        roots.packs.push(PackLayer {
            id: read.pack_id.to_string(),
            root: root.clone(),
            removed: Default::default(),
        });
        roots
    };
    let address = library::pack_item_uri(read.pack_id, read.kind, read.name);
    let (bare, name) = (read.roots, read.name);
    match read.kind {
        LibraryKind::Agent => compose(
            read,
            entry,
            installed,
            config_agents::resolve_agent(&pinned_roots, &address),
            || config_agents::resolve_agent(bare, name),
            |resolved, _| Ok(super::agents::render_agent(resolved)),
        ),
        LibraryKind::Recipe => compose(
            read,
            entry,
            installed,
            config_recipes::resolve_recipe(&pinned_roots, &address),
            || config_recipes::resolve_recipe(bare, name),
            |resolved, _| match std::fs::read_to_string(&resolved.item.file_path) {
                Ok(source) => Ok(super::recipes::render_recipe_full_source(
                    resolved,
                    &source,
                    &diagnose(&resolved.item),
                )),
                Err(error) => Err(format!("Error reading recipe source: {error}")),
            },
        ),
        LibraryKind::Skill => compose(
            read,
            entry,
            installed,
            config_skills::resolve_skill(&pinned_roots, &address),
            || config_skills::resolve_skill(bare, name),
            // In force, this version is what `cairn://skills/<id>` reads, so
            // it renders exactly as that address does, package links included.
            |resolved, in_force| {
                Ok(render_skill(
                    &resolved.item,
                    in_force.then_some(&SkillScopeUri::Contextual),
                ))
            },
        ),
        LibraryKind::Response => compose(
            read,
            entry,
            installed,
            config_responses::resolve_response(&pinned_roots, &address),
            || config_responses::resolve_response(bare, name),
            |resolved, _| {
                render_source(
                    LibraryKind::Response,
                    &resolved.item.id,
                    &resolved.item.definition.name,
                    resolved,
                    &resolved.item.file_path,
                )
            },
        ),
        LibraryKind::Route => compose(
            read,
            entry,
            installed,
            config_routes::resolve_route(&pinned_roots, &address),
            || config_routes::resolve_route(bare, name),
            |resolved, _| {
                render_source(
                    LibraryKind::Route,
                    &resolved.item.id,
                    &resolved.item.definition.name,
                    resolved,
                    &resolved.item.file_path,
                )
            },
        ),
        LibraryKind::Workflow => compose(
            read,
            entry,
            installed,
            config_workflows::resolve_workflow(&pinned_roots, &address),
            || config_workflows::resolve_workflow(bare, name),
            |resolved, _| {
                render_source(
                    LibraryKind::Workflow,
                    &resolved.item.id,
                    &resolved.item.name,
                    resolved,
                    &resolved.item.dir_path.join("workflow.yaml"),
                )
            },
        ),
    }
}

/// The pack's version rendered by its kind's renderer, with a resolution line
/// under the heading. `render` is told whether this version is in force.
fn compose<T>(
    read: &PackItemRead,
    entry: &PackCatalogEntry,
    installed: bool,
    pinned: Result<Resolved<T>, ResolveError>,
    bare: impl FnOnce() -> Result<Resolved<T>, ResolveError>,
    render: impl FnOnce(&Resolved<T>, bool) -> Result<String, String>,
) -> Result<String, String> {
    let resolved = match pinned {
        Ok(resolved) => resolved,
        Err(ResolveError::NotFound { .. }) => return Err(item_not_found(entry, read)),
        Err(error @ ResolveError::Removed { .. }) => {
            return Err(format!("{error}\n\n{}", item_list(entry)))
        }
        Err(error) => return Err(format!("{error}\n")),
    };
    let bare = bare().map(|resolved| resolved.origin);
    let in_force = installed && matches!(&bare, Ok(Origin::Pack { id }) if id == read.pack_id);
    let line = resolution_line(read, installed, &bare);
    Ok(insert_after_heading(&render(&resolved, in_force)?, &line))
}

fn resolution_line(
    read: &PackItemRead,
    installed: bool,
    bare: &Result<Origin, ResolveError>,
) -> String {
    let links = links(read.kind);
    let bare_uri = (links.bare)(read.name);
    let winner = |origin: &Origin| {
        format!(
            "{} ({})",
            origin.label(),
            item_link(read.kind, read.name, origin, read.project_key, &links)
        )
    };
    if !installed {
        let now = match bare {
            Ok(origin) => format!(" {bare_uri} currently resolves to {}.", winner(origin)),
            Err(_) => String::new(),
        };
        return format!(
            "Resolution: pack `{}` is available but not installed, so nothing resolves to this \
             version until it is installed.{now}",
            read.pack_id
        );
    }
    match bare {
        Ok(Origin::Pack { id }) if id == read.pack_id => {
            format!("Resolution: in force; {bare_uri} resolves to this version.")
        }
        Ok(origin) => format!(
            "Resolution: shadowed by {}. {bare_uri} and a bare `{}` resolve to that definition; \
             this address keeps naming pack {}'s own version.",
            winner(origin),
            read.name,
            read.pack_id
        ),
        Err(error) => format!("Resolution: {bare_uri} does not resolve to this version: {error}"),
    }
}

fn insert_after_heading(rendered: &str, line: &str) -> String {
    match rendered.split_once("\n\n") {
        Some((heading, rest)) => format!("{heading}\n\n{line}\n\n{rest}"),
        None => format!("{rendered}\n\n{line}\n"),
    }
}

/// A definition file shown verbatim, for the kinds whose own read mixes the
/// definition with history from the database.
fn render_source<T>(
    kind: LibraryKind,
    id: &str,
    title: &str,
    resolved: &Resolved<T>,
    path: &Path,
) -> Result<String, String> {
    let source = match std::fs::read_to_string(path) {
        Ok(source) => source,
        Err(error) => {
            return Err(format!(
                "Error reading {kind} source at {}: {error}",
                path.display()
            ))
        }
    };
    Ok(format!(
        "# {} `{id}` — {title}\n\n{}\n## source\n\n{}\n",
        capitalized(kind.as_str()),
        origin_lines(kind, id, &resolved.origin, &resolved.shadows),
        source.trim_end()
    ))
}

fn capitalized(word: &str) -> String {
    let mut chars = word.chars();
    match chars.next() {
        Some(first) => first.to_uppercase().chain(chars).collect(),
        None => String::new(),
    }
}

fn pack_not_found(catalog: &PackCatalog, pack_id: &str) -> String {
    let known: Vec<String> = catalog
        .packs
        .iter()
        .map(|entry| format!("{} ({})", entry.id, entry.state.as_str()))
        .collect();
    format!(
        "Pack not found: `{pack_id}`. Packs this workspace knows: {}. Read cairn://packs for the \
         catalog.\n",
        if known.is_empty() {
            "none".to_string()
        } else {
            known.join(", ")
        }
    )
}

fn not_on_this_machine(entry: &PackCatalogEntry, read: &PackItemRead) -> String {
    format!(
        "Pack `{}` is offered by the {} but not installed, so its files are not on this machine. \
         Install it (write {} patch {{action:\"install\"}}) to read {}.\n\n{}",
        entry.id,
        entry.source.label,
        build_pack_uri(&entry.id),
        library::pack_item_uri(read.pack_id, read.kind, read.name),
        item_list(entry)
    )
}

fn item_not_found(entry: &PackCatalogEntry, read: &PackItemRead) -> String {
    format!(
        "{} `{}` is not in pack `{}`.\n\n{}",
        capitalized(read.kind.as_str()),
        read.name,
        entry.id,
        item_list(entry)
    )
}

/// The pack's library items, each at its pack item address.
fn item_list(entry: &PackCatalogEntry) -> String {
    let rows: Vec<String> = entry
        .items
        .iter()
        .filter_map(|item| {
            let kind = LibraryKind::parse(&item.kind)?;
            let removed = if item.state == PackItemState::RemovedByUser {
                " (removed by you)"
            } else {
                ""
            };
            Some(format!(
                "- [{kind} {}]({}){removed}",
                item.id,
                library::pack_item_uri(&entry.id, kind, &item.id)
            ))
        })
        .collect();
    if rows.is_empty() {
        format!(
            "Pack `{}` holds no agents, recipes, skills, responses, routes or workflows; read {} \
             for what it does hold.\n",
            entry.id,
            build_pack_uri(&entry.id)
        )
    } else {
        format!("Pack `{}` holds:\n\n{}\n", entry.id, rows.join("\n"))
    }
}

#[cfg(test)]
mod tests;
