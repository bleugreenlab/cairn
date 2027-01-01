use super::{id_from_path, ConfigResult};
use crate::responses::{parse_definition, ResponseDefinition};
use cairn_config::library::{
    self, LibraryItem, LibraryKind, LibraryRef, LibraryRoots, Listed, Origin, ResolveError,
    Resolved,
};
use cairn_sandbox::read_guard::ReadGuard;
use serde::{Deserialize, Serialize};
use serde_json::{json, Map, Value};
use std::path::{Path, PathBuf};

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct FileResponse {
    pub id: String,
    #[serde(flatten)]
    pub definition: ResponseDefinition,
    pub origin: Origin,
    pub file_path: PathBuf,
}

impl FileResponse {
    pub fn is_project_scoped(&self) -> bool {
        self.origin.is_project()
    }
}

impl LibraryItem for FileResponse {
    fn library_id(&self) -> &str {
        &self.id
    }

    fn authority(&self) -> Map<String, Value> {
        let FileResponse {
            id: _,
            definition,
            origin: _,
            file_path: _,
        } = self;
        let crate::responses::ResponseDefinition {
            name: _,
            description: _,
            models,
            options,
            tier: _,
            model: _,
            backend: _,
            variables: _,
            output: _,
            timeout,
            examples: _,
            template: _,
        } = definition;
        let mut fields = Map::new();
        if let Some(models) = models {
            fields.insert("models".into(), json!(models));
        }
        if !options.is_empty() {
            let options: std::collections::BTreeMap<_, _> = options.iter().collect();
            fields.insert("options".into(), json!(options));
        }
        if *timeout != crate::responses::default_timeout() {
            fields.insert("timeoutSeconds".into(), json!(timeout.as_secs()));
        }
        fields
    }
}

fn load_response_in(dir: &Path, id: &str, origin: &Origin) -> Option<ConfigResult<FileResponse>> {
    library::load_matching(
        dir,
        id,
        |path| library::file_definition(path, "md"),
        |path| load_response_file(&path, origin.clone()),
    )
}

fn enumerate_responses(
    dir: &Path,
    origin: &Origin,
) -> Result<Vec<(String, ConfigResult<FileResponse>)>, String> {
    let mut paths = std::fs::read_dir(dir)
        .map_err(|e| format!("Failed to read responses directory: {e}"))?
        .map(|entry| {
            entry
                .map(|e| e.path())
                .map_err(|e| format!("Failed to read directory entry: {e}"))
        })
        .collect::<Result<Vec<_>, _>>()?;
    paths.sort();
    Ok(paths
        .into_iter()
        .filter(|path| !path.is_dir() && path.extension().and_then(|e| e.to_str()) == Some("md"))
        .filter_map(|path| {
            let id = id_from_path(&path)?;
            Some((id, load_response_file(&path, origin.clone())))
        })
        .collect())
}

pub fn list_response_rows(roots: &LibraryRoots) -> Result<Vec<Listed<FileResponse>>, String> {
    roots.list(LibraryKind::Response, enumerate_responses)
}

pub fn list_responses(roots: &LibraryRoots) -> Result<Vec<ConfigResult<FileResponse>>, String> {
    Ok(library::active(list_response_rows(roots)?))
}

pub fn resolve_response(
    roots: &LibraryRoots,
    reference: &str,
) -> Result<Resolved<FileResponse>, ResolveError> {
    let parsed = LibraryRef::parse(LibraryKind::Response, reference).map_err(|error| {
        ResolveError::Invalid {
            path: PathBuf::new(),
            error,
            origin: None,
        }
    })?;
    roots.resolve(LibraryKind::Response, &parsed, load_response_in)
}

pub fn resolve_response_in(
    roots: &LibraryRoots,
    layer: &Origin,
    id: &str,
) -> Result<Resolved<FileResponse>, ResolveError> {
    roots.resolve_in(LibraryKind::Response, layer, id, load_response_in)
}

pub fn get_response(roots: &LibraryRoots, id: &str) -> Result<Option<FileResponse>, String> {
    match resolve_response(roots, id) {
        Ok(resolved) => Ok(Some(resolved.item)),
        Err(error) if error.is_not_found() => Ok(None),
        Err(error) => Err(error.to_string()),
    }
}

pub fn delete_response(
    roots: &LibraryRoots,
    id: &str,
    layer: Option<&Origin>,
) -> Result<Option<PathBuf>, String> {
    let located = match layer {
        Some(origin @ (Origin::Project { .. } | Origin::Workspace)) => {
            let dir = roots
                .layer_dir(LibraryKind::Response, origin)
                .ok_or_else(|| format!("No {origin} layer to delete response `{id}` from"))?;
            library::matching_definition(&dir, id, |path| library::file_definition(path, "md"))?
                .map(|path| (origin.clone(), path))
        }
        Some(pack) => library::located(resolve_response_in(roots, pack, id), |response| {
            response.file_path
        })?,
        None => library::located(resolve_response(roots, id), |response| response.file_path)?,
    };
    let Some((origin, path)) = located else {
        return Ok(None);
    };
    library::remove_definition(roots, LibraryKind::Response, id, &origin, &path).map(Some)
}

fn load_response_file(path: &Path, origin: Origin) -> ConfigResult<FileResponse> {
    let fail = |error| ConfigResult::Err {
        path: path.to_path_buf(),
        error,
    };
    let Some(id) = id_from_path(path) else {
        return fail("Could not determine response ID from filename".into());
    };
    let content = match std::fs::read_to_string(path) {
        Ok(value) => value,
        Err(e) => return fail(format!("Failed to read file: {e}")),
    };
    match parse_definition(&content) {
        Ok(definition) => ConfigResult::Ok(FileResponse {
            id,
            definition,
            origin,
            file_path: path.to_path_buf(),
        }),
        Err(error) => fail(ReadGuard::for_this_machine().error_about(path, error)),
    }
}
