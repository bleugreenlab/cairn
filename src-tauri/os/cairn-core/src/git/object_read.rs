use std::path::PathBuf;

use cairn_codec::objects::{ObjectReadError, ObjectReadLimits, ObjectStore, TreeEntry};

use crate::callback::types::McpCallbackRequest;

const SERVE_MAX_DEPTH: usize = 128;
const SERVE_MAX_ENTRIES: usize = 100_000;
const SERVE_MAX_BLOB_BYTES: usize = 32 * 1024 * 1024;
const SERVE_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(30);

pub struct ObjectReadService {
    commit_id: String,
    prefix: String,
    store: ObjectStore,
    limits: ObjectReadLimits,
}

/// The read budget every store-native projection shares: tree depth, entry
/// count, blob size, and wall clock. Callers that address the project overlay
/// directly take their limits from here so they are bounded exactly as an
/// [`ObjectReadService`] read would have been.
pub(crate) fn serve_limits() -> ObjectReadLimits {
    ObjectReadLimits::new(
        Some(SERVE_MAX_DEPTH),
        Some(SERVE_MAX_ENTRIES),
        Some(SERVE_MAX_BLOB_BYTES),
        SERVE_TIMEOUT,
    )
}

/// The limits a read on behalf of `request` runs under. A read composed into a
/// model's context keeps [`serve_limits`]; a read from code (the CLI, an SDK
/// script, a service, a page) is bounded only by the wall clock, so it gets
/// the tree and blobs it named rather than a refusal.
pub(crate) fn read_limits_for(request: &McpCallbackRequest) -> ObjectReadLimits {
    if request.is_model_facing() {
        serve_limits()
    } else {
        ObjectReadLimits::new(None, None, None, SERVE_TIMEOUT)
    }
}

impl ObjectReadService {
    pub fn new(
        repository_path: PathBuf,
        commit_id: String,
        prefix: String,
    ) -> Result<Self, String> {
        Self::with_limits(repository_path, commit_id, prefix, serve_limits())
    }

    /// A service reading under [`read_limits_for`] `request`.
    pub fn for_request(
        repository_path: PathBuf,
        commit_id: String,
        prefix: String,
        request: &McpCallbackRequest,
    ) -> Result<Self, String> {
        Self::with_limits(repository_path, commit_id, prefix, read_limits_for(request))
    }

    fn with_limits(
        repository_path: PathBuf,
        commit_id: String,
        prefix: String,
        limits: ObjectReadLimits,
    ) -> Result<Self, String> {
        let store = ObjectStore::new(&repository_path, None)
            .map_err(|error| format!("open repository object store: {error}"))?;
        Ok(Self {
            commit_id,
            prefix,
            store,
            limits,
        })
    }

    pub fn listing(&self) -> Result<Vec<(String, bool, u64)>, ObjectReadError> {
        self.entries()?
            .into_iter()
            .map(|entry| {
                let is_dir = entry.kind == cairn_codec::objects::TreeEntryKind::Tree;
                let size = if is_dir {
                    0
                } else {
                    self.store.blob(&entry.oid, &self.limits)?.len() as u64
                };
                Ok((entry.name, is_dir, size))
            })
            .collect()
    }

    pub fn prefix(&self) -> &str {
        &self.prefix
    }

    pub fn commit_id(&self) -> &str {
        &self.commit_id
    }

    pub fn limits(&self) -> &ObjectReadLimits {
        &self.limits
    }

    pub fn bytes(&self) -> Result<Vec<u8>, ObjectReadError> {
        self.store
            .read_path_at_commit(&self.commit_id, &self.prefix, &self.limits)
    }

    /// Every file in the commit whose path ends in `/suffix`, for a path
    /// asked for without its leading directories.
    pub fn paths_ending_with(&self, suffix: &str) -> Result<Vec<String>, ObjectReadError> {
        let tail = format!("/{}", suffix.trim_start_matches('/'));
        Ok(self
            .store
            .walk_commit(&self.commit_id, "", &self.limits)?
            .into_iter()
            .filter(|item| {
                item.kind == cairn_codec::objects::TreeEntryKind::Blob && item.path.ends_with(&tail)
            })
            .map(|item| item.path)
            .collect())
    }

    pub fn entries(&self) -> Result<Vec<TreeEntry>, ObjectReadError> {
        self.store
            .entries_at_commit(&self.commit_id, &self.prefix, &self.limits)
    }

    /// Classify an untracked direct path against the gitignore files stored in
    /// the selected coordinate. Directory/tree projections remain store-only.
    pub fn is_ignored_path(&self, path: &str) -> Result<bool, ObjectReadError> {
        let entries = self
            .store
            .walk_commit(&self.commit_id, "", &self.limits)?
            .into_iter()
            .filter(|item| item.kind == cairn_codec::objects::TreeEntryKind::Blob)
            .map(|item| ContentEntry {
                path: item.path,
                oid: item.oid,
                mode: item.mode,
            })
            .collect::<Vec<_>>();
        let mut ignore_files = Vec::new();
        for entry in &entries {
            if std::path::Path::new(&entry.path)
                .file_name()
                .is_some_and(|name| name == ".gitignore")
            {
                ignore_files.push((
                    entry.path.clone(),
                    self.store.blob(&entry.oid, &self.limits)?,
                ));
            }
        }
        let logical = std::path::Path::new(path.trim_matches('/'));
        let mut ignored = false;
        for (ignore_path, bytes) in ignore_files {
            let directory = std::path::Path::new(&ignore_path)
                .parent()
                .unwrap_or_else(|| std::path::Path::new(""));
            if !logical.starts_with(directory) {
                continue;
            }
            let mut builder = ignore::gitignore::GitignoreBuilder::new(directory);
            for line in String::from_utf8_lossy(&bytes).lines() {
                builder
                    .add_line(Some(std::path::PathBuf::from(&ignore_path)), line)
                    .map_err(|error| ObjectReadError::InvalidPath(error.to_string()))?;
            }
            let matcher = builder
                .build()
                .map_err(|error| ObjectReadError::InvalidPath(error.to_string()))?;
            let matched = matcher.matched_path_or_any_parents(logical, false);
            if matched.is_ignore() {
                ignored = true;
            } else if matched.is_whitelist() {
                ignored = false;
            }
        }
        Ok(ignored)
    }

    /// Tracked files under this prefix, including tracked ignored entries.
    /// Mutation planning must not use a human read's visibility filtering.
    pub fn tracked_files(&self) -> Result<Vec<(String, Vec<u8>)>, ObjectReadError> {
        let entries = match self
            .store
            .walk_commit(&self.commit_id, &self.prefix, &self.limits)
        {
            Ok(entries) => entries,
            Err(ObjectReadError::PathNotFound(_)) => return Ok(Vec::new()),
            Err(error) => return Err(error),
        };
        entries
            .into_iter()
            .filter(|item| item.kind == cairn_codec::objects::TreeEntryKind::Blob)
            .map(|item| {
                self.store
                    .blob(&item.oid, &self.limits)
                    .map(|bytes| (item.path, bytes))
            })
            .collect()
    }

    pub fn files(&self) -> Result<Vec<(String, Vec<u8>)>, ObjectReadError> {
        let entries = self
            .store
            .walk_commit(&self.commit_id, "", &self.limits)?
            .into_iter()
            .filter(|item| item.kind == cairn_codec::objects::TreeEntryKind::Blob)
            .map(|item| ContentEntry {
                path: item.path,
                oid: item.oid,
                mode: item.mode,
            })
            .collect();
        visible_files(entries, &self.prefix, |oid| {
            self.store
                .blob(oid, &self.limits)
                .map(|bytes| std::sync::Arc::from(bytes.into_boxed_slice()))
        })
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ContentEntry {
    pub path: String,
    pub oid: String,
    pub mode: u16,
}

pub(crate) fn visible_files(
    entries: Vec<ContentEntry>,
    prefix: &str,
    mut load: impl FnMut(&str) -> Result<std::sync::Arc<[u8]>, ObjectReadError>,
) -> Result<Vec<(String, Vec<u8>)>, ObjectReadError> {
    let entries = visible_entries(entries, prefix, &mut load)?;
    entries
        .into_iter()
        .map(|entry| {
            let bytes = load(&entry.oid)?;
            Ok((entry.path, bytes.to_vec()))
        })
        .collect()
}

/// The entries `read` shows: no symlinks, nothing the stored `.gitignore`
/// files ignore. Search's file source indexes exactly these.
pub(crate) fn visible_entries(
    entries: Vec<ContentEntry>,
    prefix: &str,
    mut load_ignore: impl FnMut(&str) -> Result<std::sync::Arc<[u8]>, ObjectReadError>,
) -> Result<Vec<ContentEntry>, ObjectReadError> {
    const SYMLINK_MODE: u16 = 0o120000;

    let mut ignore_files = Vec::new();
    for entry in &entries {
        if entry.mode != SYMLINK_MODE
            && std::path::Path::new(&entry.path)
                .file_name()
                .is_some_and(|name| name == ".gitignore")
        {
            ignore_files.push((entry.path.clone(), load_ignore(&entry.oid)?));
        }
    }

    let mut ignores = Vec::new();
    for (path, bytes) in ignore_files {
        let directory = std::path::Path::new(&path)
            .parent()
            .unwrap_or_else(|| std::path::Path::new(""))
            .to_path_buf();
        let mut builder = ignore::gitignore::GitignoreBuilder::new(&directory);
        for line in String::from_utf8_lossy(&bytes).lines() {
            builder
                .add_line(Some(std::path::PathBuf::from(&path)), line)
                .map_err(|error| ObjectReadError::InvalidPath(error.to_string()))?;
        }
        let matcher = builder
            .build()
            .map_err(|error| ObjectReadError::InvalidPath(error.to_string()))?;
        ignores.push((directory, matcher));
    }
    ignores.sort_by_key(|(directory, _)| directory.components().count());

    let prefix = prefix.trim_matches('/');
    let mut files = Vec::new();
    for entry in entries {
        if entry.mode == SYMLINK_MODE
            || (!prefix.is_empty()
                && entry.path != prefix
                && !entry.path.starts_with(&format!("{prefix}/")))
        {
            continue;
        }
        let logical = std::path::Path::new(&entry.path);
        let mut ignored = false;
        for (directory, matcher) in &ignores {
            if logical.starts_with(directory) {
                let matched = matcher.matched_path_or_any_parents(logical, false);
                if matched.is_ignore() {
                    ignored = true;
                } else if matched.is_whitelist() {
                    ignored = false;
                }
            }
        }
        if ignored {
            continue;
        }
        let path = entry
            .path
            .strip_prefix(prefix)
            .and_then(|path| path.strip_prefix('/'))
            .unwrap_or(&entry.path)
            .to_string();
        files.push(ContentEntry {
            path,
            oid: entry.oid,
            mode: entry.mode,
        });
    }
    Ok(files)
}
