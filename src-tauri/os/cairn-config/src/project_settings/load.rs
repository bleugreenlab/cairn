use std::fmt;
use std::path::{Path, PathBuf};

use super::parse::parse_project_settings;
use super::schema::ProjectSettingsFile;
use crate::project_source::ProjectConfigSource;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ProjectConfigMigration {
    Current,
    Legacy,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ProjectConfigError {
    Missing {
        path: PathBuf,
    },
    Read {
        path: PathBuf,
        source: String,
    },
    InvalidUtf8 {
        path: PathBuf,
        source: String,
    },
    Parse {
        path: PathBuf,
        source: String,
    },
    InvalidRoot {
        path: PathBuf,
    },
    Mutation {
        path: PathBuf,
        source: String,
    },
    Render {
        path: PathBuf,
        source: String,
    },
    DestructiveChange {
        path: PathBuf,
        before_lines: usize,
        after_lines: usize,
        before_bytes: usize,
        after_bytes: usize,
    },
    Persist {
        path: PathBuf,
        source: String,
    },
}

impl fmt::Display for ProjectConfigError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Missing { path } => write!(f, "project config is missing at {}", path.display()),
            Self::Read { path, source } => write!(f, "failed to read project config at {}: {source}", path.display()),
            Self::InvalidUtf8 { path, source } => write!(f, "project config at {} is not valid UTF-8: {source}", path.display()),
            Self::Parse { path, source } => write!(f, "failed to parse project config at {}: {source}", path.display()),
            Self::InvalidRoot { path } => write!(f, "project config root at {} must be a YAML mapping", path.display()),
            Self::Mutation { path, source } => write!(f, "project config mutation failed at {}: {source}", path.display()),
            Self::Render { path, source } => write!(f, "failed to render project config at {}: {source}", path.display()),
            Self::DestructiveChange { path, before_lines, after_lines, before_bytes, after_bytes } => write!(f, "refusing destructive project config rewrite at {} (non-comment lines {before_lines} -> {after_lines}, bytes {before_bytes} -> {after_bytes})", path.display()),
            Self::Persist { path, source } => write!(f, "failed to persist project config at {}: {source}", path.display()),
        }
    }
}

impl std::error::Error for ProjectConfigError {}

pub fn source_config_path(source: &ProjectConfigSource<'_>) -> PathBuf {
    match source {
        ProjectConfigSource::InTree { checkout } => {
            crate::project_source::live_config_path(checkout)
        }
        ProjectConfigSource::Workspace { snapshot } => {
            snapshot.definitions_root().join("config.yaml")
        }
    }
}

pub fn load_project_settings_strict(
    source: &ProjectConfigSource<'_>,
) -> Result<(ProjectSettingsFile, ProjectConfigMigration), ProjectConfigError> {
    let path = source_config_path(source);
    let bytes = crate::project_source::resolve(source, crate::project_source::Revision::Live)
        .map_err(|error| ProjectConfigError::Read {
            path: path.clone(),
            source: error.to_string(),
        })?
        .bytes;
    load_project_settings_bytes(&path, bytes.as_deref())
}

pub fn load_project_settings_bytes(
    path: &Path,
    bytes: Option<&[u8]>,
) -> Result<(ProjectSettingsFile, ProjectConfigMigration), ProjectConfigError> {
    let bytes = bytes.ok_or_else(|| ProjectConfigError::Missing {
        path: path.to_owned(),
    })?;
    parse_project_settings_bytes(path, bytes)
}

pub fn load_project_settings_read_only(source: &ProjectConfigSource<'_>) -> ProjectSettingsFile {
    match load_project_settings_strict(source) {
        Ok((file, _)) => file,
        Err(ProjectConfigError::Missing { .. }) => ProjectSettingsFile::default(),
        Err(e) => {
            log::error!("Using default read-only project settings: {e}");
            ProjectSettingsFile::default()
        }
    }
}

pub fn untrusted_checkout<'a>(source: &ProjectConfigSource<'a>) -> Option<&'a Path> {
    match source {
        ProjectConfigSource::InTree { checkout } => {
            (!crate::library::trust::is_trusted(checkout)).then_some(checkout)
        }
        ProjectConfigSource::Workspace { .. } => None,
    }
}

pub fn load_project_settings_in_force(source: &ProjectConfigSource<'_>) -> ProjectSettingsFile {
    filter_project_settings(source, load_project_settings_read_only(source))
}

pub fn filter_project_settings(
    source: &ProjectConfigSource<'_>,
    file: ProjectSettingsFile,
) -> ProjectSettingsFile {
    if untrusted_checkout(source).is_some() {
        file.without_commands()
    } else {
        file
    }
}

pub fn resolve_default_branch(
    config: &ProjectSettingsFile,
    stored_default_branch: Option<&str>,
) -> String {
    config
        .default_branch
        .clone()
        .or_else(|| {
            stored_default_branch
                .filter(|branch| !branch.is_empty())
                .map(str::to_string)
        })
        .unwrap_or_else(|| "main".to_string())
}

pub fn effective_default_branch(
    source: Option<&ProjectConfigSource<'_>>,
    stored_default_branch: Option<&str>,
) -> String {
    let config = source
        .map(load_project_settings_read_only)
        .unwrap_or_default();
    resolve_default_branch(&config, stored_default_branch)
}

pub(super) fn load_project_settings_file(
    source: &ProjectConfigSource<'_>,
) -> Result<(ProjectSettingsFile, bool), String> {
    match load_project_settings_strict(source) {
        Ok((settings, migration)) => Ok((settings, migration == ProjectConfigMigration::Legacy)),
        Err(ProjectConfigError::Missing { .. }) => Ok((ProjectSettingsFile::default(), false)),
        Err(error) => Err(error.to_string()),
    }
}

pub(super) fn parse_project_config_root<'a>(
    path: &Path,
    bytes: &'a [u8],
) -> Result<(&'a str, serde_yaml::Value), ProjectConfigError> {
    let content = std::str::from_utf8(bytes).map_err(|error| ProjectConfigError::InvalidUtf8 {
        path: path.to_path_buf(),
        source: error.to_string(),
    })?;
    let root = serde_yaml::from_str::<serde_yaml::Value>(content).map_err(|error| {
        ProjectConfigError::Parse {
            path: path.to_path_buf(),
            source: error.to_string(),
        }
    })?;
    // WHY: the generated default config is comment-only, so its root reads as null.
    if !matches!(
        root,
        serde_yaml::Value::Mapping(_) | serde_yaml::Value::Null
    ) {
        return Err(ProjectConfigError::InvalidRoot {
            path: path.to_path_buf(),
        });
    }
    Ok((content, root))
}

pub(super) fn parse_project_settings_bytes(
    path: &Path,
    bytes: &[u8],
) -> Result<(ProjectSettingsFile, ProjectConfigMigration), ProjectConfigError> {
    let (content, _root) = parse_project_config_root(path, bytes)?;
    let (settings, legacy) =
        parse_project_settings(content).map_err(|source| ProjectConfigError::Parse {
            path: path.to_path_buf(),
            source,
        })?;
    Ok((
        settings,
        if legacy {
            ProjectConfigMigration::Legacy
        } else {
            ProjectConfigMigration::Current
        },
    ))
}

pub fn load_terminal_commands(
    source: &ProjectConfigSource<'_>,
) -> Vec<crate::models::TerminalCommand> {
    if untrusted_checkout(source).is_some() {
        return Vec::new();
    }
    load_project_settings_file(source)
        .map(|(file, _)| file.terminal_commands.unwrap_or_default())
        .unwrap_or_default()
}
