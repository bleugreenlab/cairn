use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;
use std::path::Path;

use super::load::{parse_project_settings_bytes, source_config_path};
use crate::project_source::ProjectConfigSource;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum ProjectCacheMode {
    Cow,
    Ro,
    Rw,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ProjectCacheDeclaration {
    pub mode: ProjectCacheMode,
    pub key: Vec<String>,
    pub populate: Option<String>,
    pub path: Option<String>,
    pub env: Option<String>,
}

pub type ProjectCaches = BTreeMap<String, ProjectCacheDeclaration>;

pub fn validate_project_caches(caches: &ProjectCaches) -> Result<(), String> {
    let mut paths: Vec<String> = Vec::new();
    let mut names = std::collections::BTreeSet::new();
    let mut envs = std::collections::BTreeSet::new();
    for (name, cache) in caches {
        let reason = |message: &str| format!("caches.{name}: {message}");
        if cache.mode == ProjectCacheMode::Rw {
            return Err(reason(
                "Shared writable caches are not yet supported; use mode: cow or mode: ro.",
            ));
        }
        if name.is_empty()
            || !name
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_'))
            || !names.insert(name.to_ascii_lowercase())
        {
            return Err(reason("cache names must be unique and contain only ASCII letters, digits, hyphens or underscores"));
        }
        if cache.key.is_empty()
            || cache
                .key
                .iter()
                .any(|path| !cairn_common::executor_protocol::valid_project_cache_path(path))
        {
            return Err(reason(
                "key must list non-reserved, repository-relative files",
            ));
        }
        if cache
            .populate
            .as_ref()
            .is_some_and(|command| command.trim().is_empty() || command.contains('\0'))
        {
            return Err(reason("populate must be a nonblank command"));
        }
        match (cache.mode, cache.path.as_deref(), cache.env.as_deref()) {
            (ProjectCacheMode::Cow, Some(path), None) if cairn_common::executor_protocol::valid_project_cache_path(path) => {
                let path = path.to_ascii_lowercase();
                if paths.iter().any(|other| other == &path
                    || path.strip_prefix(other.as_str()).is_some_and(|tail| tail.starts_with('/'))
                    || other.strip_prefix(path.as_str()).is_some_and(|tail| tail.starts_with('/')))
                {
                    return Err(reason("cache projection paths must not overlap"));
                }
                paths.push(path);
            }
            (ProjectCacheMode::Cow, _, _) => return Err(reason("mode: cow requires a non-reserved repository-relative path and no env")),
            (ProjectCacheMode::Ro, None, Some(env)) => {
                let upper = env.to_ascii_uppercase();
                if !cairn_common::executor_protocol::valid_project_cache_env(env)
                    || !envs.insert(upper)
                {
                    return Err(reason("env must be a unique identifier that does not override an executor variable"));
                }
            }
            (ProjectCacheMode::Ro, _, _) => return Err(reason("mode: ro requires env rather than a repo-relative path so the executor can enforce read-only access")),
            (ProjectCacheMode::Rw, _, _) => unreachable!(),
        }
    }
    Ok(())
}

pub fn resolve_project_cache_declarations(
    base: &ProjectCaches,
    checkout: &ProjectCaches,
    branch_id: &str,
    ancestor_branch_ids: &[String],
    authenticated_base_checkout: bool,
) -> Result<Vec<cairn_common::executor_protocol::ResolvedProjectCache>, String> {
    use cairn_common::executor_protocol::{
        ProjectCacheExposure, ProjectCacheScope, ResolvedProjectCache,
    };

    validate_project_caches(base)?;
    validate_project_caches(checkout)?;
    if checkout.is_empty() {
        return Ok(Vec::new());
    }
    if branch_id.is_empty() || ancestor_branch_ids.iter().any(String::is_empty) {
        return Err("project caches require authenticated branch identity".into());
    }
    if authenticated_base_checkout && base != checkout {
        return Err("authenticated base checkout has different cache declarations".into());
    }
    let branch = ProjectCacheScope::Branch {
        id: branch_id.into(),
    };
    let mut seen = std::collections::BTreeSet::from([branch_id]);
    let mut branch_lookup = vec![branch.clone()];
    for id in ancestor_branch_ids {
        if seen.insert(id.as_str()) {
            branch_lookup.push(ProjectCacheScope::Branch { id: id.clone() });
        }
    }

    checkout
        .iter()
        .map(|(name, declaration)| {
            let exposure = match (declaration.mode, &declaration.path, &declaration.env) {
                (ProjectCacheMode::Cow, Some(path), None) => {
                    ProjectCacheExposure::Cow { path: path.clone() }
                }
                (ProjectCacheMode::Ro, None, Some(env)) => {
                    ProjectCacheExposure::Ro { env: env.clone() }
                }
                _ => return Err(format!("caches.{name}: invalid cache exposure")),
            };
            let (producer, lookup) = if authenticated_base_checkout {
                (ProjectCacheScope::Base, vec![ProjectCacheScope::Base])
            } else {
                let mut lookup = branch_lookup.clone();
                if base.get(name) == Some(declaration) {
                    lookup.push(ProjectCacheScope::Base);
                }
                (branch.clone(), lookup)
            };
            Ok(ResolvedProjectCache {
                name: name.clone(),
                exposure,
                key: declaration.key.clone(),
                populate: declaration.populate.clone(),
                producer,
                lookup,
            })
        })
        .collect()
}

pub fn load_project_caches_at(
    checkout: &Path,
    commit: &str,
    reader: &dyn crate::project_source::TreeReader,
) -> Result<ProjectCaches, String> {
    let source = ProjectConfigSource::InTree { checkout };
    let resolved = crate::project_source::resolve(
        &source,
        crate::project_source::Revision::At { commit, reader },
    )
    .map_err(|error| error.to_string())?;
    resolved.bytes.map_or_else(
        || Ok(ProjectCaches::new()),
        |bytes| {
            parse_project_settings_bytes(&source_config_path(&source), &bytes)
                .map(|(settings, _)| settings.caches)
                .map_err(|error| error.to_string())
        },
    )
}
