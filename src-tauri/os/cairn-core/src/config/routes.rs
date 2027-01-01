use super::{id_from_path, ConfigResult};
use crate::routes::{parse_definition, FactRegistry, RouteDefinition, RouteNodeConfig};
use cairn_config::library::{
    self, LibraryItem, LibraryKind, LibraryRef, LibraryRoots, Listed, Origin, ResolveError,
    Resolved,
};
use cairn_sandbox::read_guard::ReadGuard;
use serde_json::{json, Map, Value};
use std::path::{Path, PathBuf};

#[derive(Debug, Clone)]
pub struct FileRoute {
    pub id: String,
    pub definition: RouteDefinition,
    pub origin: Origin,
    pub file_path: PathBuf,
}

impl FileRoute {
    pub fn is_project_scoped(&self) -> bool {
        self.origin.is_project()
    }
}

impl LibraryItem for FileRoute {
    fn library_id(&self) -> &str {
        &self.id
    }

    fn authority(&self) -> Map<String, Value> {
        use crate::models::decision::DecisionNode;
        use crate::routes::{RouteDefinition, RouteNode};

        let FileRoute {
            id: _,
            definition,
            origin: _,
            file_path: _,
        } = self;
        let RouteDefinition {
            name: _,
            description: _,
            enabled,
            nodes,
            edges,
            dedupe,
        } = definition;
        let mut fields = Map::new();
        fields.insert("enabled".into(), json!(enabled));
        if let Some(window) = dedupe {
            fields.insert("dedupe".into(), json!(window.to_string()));
        }
        if !edges.is_empty() {
            fields.insert("edges".into(), json!(edges));
        }
        for node in nodes {
            let RouteNode {
                id,
                name: _,
                position: _,
                config,
            } = node;
            let (key, value) = match config {
                RouteNodeConfig::Trigger { when } => ("trigger", json!(when)),
                RouteNodeConfig::Response { response, args } => {
                    ("response", json!({ "response": response, "args": args }))
                }
                RouteNodeConfig::Decision { decision, input } => {
                    let DecisionNode {
                        questions: _,
                        models,
                        thresholds,
                    } = decision;
                    (
                        "decision",
                        json!({ "models": models, "thresholds": thresholds, "input": input }),
                    )
                }
                RouteNodeConfig::Sink { sink } => ("sink", json!(sink)),
            };
            fields.insert(format!("{key}:{id}"), value);
        }
        fields
    }
}

#[cfg(any(test, feature = "test-utils"))]
thread_local! {
    pub static ROUTE_DIR_READS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

fn load_route_in(dir: &Path, id: &str, origin: &Origin) -> Option<ConfigResult<FileRoute>> {
    library::load_matching(
        dir,
        id,
        |path| library::file_definition(path, "yaml"),
        |path| {
            load(
                &path,
                id_from_path(&path).unwrap(),
                origin.clone(),
                &FactRegistry::default(),
            )
        },
    )
}

fn enumerate_routes(
    dir: &Path,
    origin: &Origin,
) -> Result<Vec<(String, ConfigResult<FileRoute>)>, String> {
    let registry = FactRegistry::default();
    let mut paths = std::fs::read_dir(dir)
        .map_err(|e| format!("Failed to read routes directory: {e}"))?
        .filter_map(Result::ok)
        .map(|e| e.path())
        .collect::<Vec<_>>();
    paths.sort();
    Ok(paths
        .into_iter()
        .filter(|path| path.extension().and_then(|e| e.to_str()) == Some("yaml"))
        .filter_map(|path| {
            let id = id_from_path(&path)?;
            Some((id.clone(), load(&path, id, origin.clone(), &registry)))
        })
        .collect())
}

pub fn list_route_rows(roots: &LibraryRoots) -> Result<Vec<Listed<FileRoute>>, String> {
    #[cfg(any(test, feature = "test-utils"))]
    ROUTE_DIR_READS.with(|reads| reads.set(reads.get() + 1));
    roots.list(LibraryKind::Route, enumerate_routes)
}

pub fn list_routes(roots: &LibraryRoots) -> Result<Vec<ConfigResult<FileRoute>>, String> {
    Ok(library::active(list_route_rows(roots)?))
}

pub fn list_project_routes(roots: &LibraryRoots) -> Result<Vec<Listed<FileRoute>>, String> {
    Ok(list_route_rows(roots)?
        .into_iter()
        .filter(|row| row.origin.is_project())
        .collect())
}

pub fn resolve_route(
    roots: &LibraryRoots,
    reference: &str,
) -> Result<Resolved<FileRoute>, ResolveError> {
    let parsed = LibraryRef::parse(LibraryKind::Route, reference).map_err(|error| {
        ResolveError::Invalid {
            path: PathBuf::new(),
            error,
            origin: None,
        }
    })?;
    roots.resolve(LibraryKind::Route, &parsed, load_route_in)
}

pub fn get_route(roots: &LibraryRoots, id: &str) -> Result<Option<FileRoute>, String> {
    match resolve_route(roots, id) {
        Ok(resolved) => Ok(Some(resolved.item)),
        Err(error) if error.is_not_found() => Ok(None),
        Err(error) => Err(error.to_string()),
    }
}

pub fn get_project_route(roots: &LibraryRoots, id: &str) -> Result<Option<FileRoute>, String> {
    let Some(layer) = roots.project_origin() else {
        return Ok(None);
    };
    match roots.resolve_in(LibraryKind::Route, &layer, id, load_route_in) {
        Ok(resolved) => Ok(Some(resolved.item)),
        Err(error) if error.is_not_found() => Ok(None),
        Err(error) => Err(error.to_string()),
    }
}

pub fn route_file_in(
    roots: &LibraryRoots,
    origin: &Origin,
    id: &str,
) -> Result<Option<PathBuf>, String> {
    let dir = roots
        .layer_dir(LibraryKind::Route, origin)
        .ok_or_else(|| format!("No {origin} layer for route `{id}`"))?;
    library::matching_definition(&dir, id, |path| library::file_definition(path, "yaml"))
}

pub fn delete_route(
    roots: &LibraryRoots,
    id: &str,
    layer: Option<&Origin>,
) -> Result<Option<PathBuf>, String> {
    let located = match layer {
        Some(origin @ (Origin::Project { .. } | Origin::Workspace)) => {
            route_file_in(roots, origin, id)?.map(|path| (origin.clone(), path))
        }
        Some(pack) => library::located(
            roots.resolve_in(LibraryKind::Route, pack, id, load_route_in),
            |route| route.file_path,
        )?,
        None => library::located(resolve_route(roots, id), |route| route.file_path)?,
    };
    let Some((origin, path)) = located else {
        return Ok(None);
    };
    library::remove_definition(roots, LibraryKind::Route, id, &origin, &path).map(Some)
}

fn load(
    path: &Path,
    id: String,
    origin: Origin,
    registry: &FactRegistry,
) -> ConfigResult<FileRoute> {
    let fail = |error| ConfigResult::Err {
        path: path.to_owned(),
        error,
    };
    let content = match std::fs::read_to_string(path) {
        Ok(v) => v,
        Err(e) => return fail(e.to_string()),
    };
    match parse_definition(&content, registry) {
        Ok(definition) => ConfigResult::Ok(FileRoute {
            id,
            definition,
            origin,
            file_path: path.to_owned(),
        }),
        Err(error) => fail(ReadGuard::for_this_machine().error_about(path, error)),
    }
}
