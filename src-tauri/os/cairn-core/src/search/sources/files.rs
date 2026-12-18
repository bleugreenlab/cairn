use std::path::{Path, PathBuf};
use std::sync::Arc;

use cairn_codec::objects::{
    NameStatusKind, ObjectReadError, ObjectReadLimits, ObjectStore, TreeEntryKind,
};
use cairn_config::project_source::SEARCHIGNORE_REL_PATH;
use cairn_db::storage::{
    queue_external_at, ExternalDoc, ExternalEntry, ExternalOp, ExternalSource,
};

use crate::models::SearchContentType;
use crate::orchestrator::Orchestrator;
use cairn_core_base::git::object_read::{visible_entries, ContentEntry};
use cairn_core_base::storage::{DbError, DbResult, LocalDb, RowExt};

pub const SOURCE: &str = "project_files";

pub const MAX_INDEXED_BYTES: usize = 512 * 1024;

const MAX_FILE_BYTES: usize = 1024 * 1024;

const MAX_DATA_BYTES: usize = 64 * 1024;
const DATA_EXTENSIONS: &[&str] = &["json", "jsonl", "ndjson", "csv", "tsv"];

const LOCKFILES: &[&str] = &[
    "Cargo.lock",
    "bun.lock",
    "package-lock.json",
    "yarn.lock",
    "pnpm-lock.yaml",
    "uv.lock",
    "poetry.lock",
    "Gemfile.lock",
    "composer.lock",
    "go.sum",
];

const GENERATED_SUFFIXES: &[&str] = &[".min.js", ".min.css", ".map", ".snap"];

pub(crate) fn default_exclusion(path: &str, size: usize) -> Option<&'static str> {
    let name = Path::new(path)
        .file_name()
        .and_then(|name| name.to_str())
        .unwrap_or(path);
    let extension = Path::new(name)
        .extension()
        .and_then(|extension| extension.to_str())
        .unwrap_or_default()
        .to_ascii_lowercase();
    if LOCKFILES.contains(&name) {
        Some("lockfile")
    } else if GENERATED_SUFFIXES
        .iter()
        .any(|suffix| name.ends_with(suffix))
    {
        Some("generated output")
    } else if size > MAX_FILE_BYTES {
        Some("larger than 1 MiB")
    } else if size > MAX_DATA_BYTES && DATA_EXTENSIONS.contains(&extension.as_str()) {
        Some("data file larger than 64 KiB")
    } else {
        None
    }
}

pub(crate) fn searchignore(bytes: &[u8]) -> Option<ignore::gitignore::Gitignore> {
    let mut builder = ignore::gitignore::GitignoreBuilder::new("");
    for line in String::from_utf8_lossy(bytes).lines() {
        builder.add_line(None, line).ok()?;
    }
    builder.build().ok()
}

const BINARY_PROBE_BYTES: usize = 8 * 1024;

const MAX_BLOB_BYTES: usize = 32 * 1024 * 1024;

const TREE_READ_DEADLINE: std::time::Duration = std::time::Duration::from_secs(600);

pub struct ProjectFiles {
    config_dir: PathBuf,
}

impl ProjectFiles {
    pub fn new(config_dir: PathBuf) -> Self {
        Self { config_dir }
    }
}

pub(crate) fn indexed_text(bytes: &[u8]) -> Option<(String, bool)> {
    if bytes[..bytes.len().min(BINARY_PROBE_BYTES)].contains(&0) {
        return None;
    }
    let truncated = bytes.len() > MAX_INDEXED_BYTES;
    let head = &bytes[..bytes.len().min(MAX_INDEXED_BYTES)];
    match std::str::from_utf8(head) {
        Ok(text) => Some((text.to_string(), truncated)),
        Err(error) if truncated && error.error_len().is_none() => Some((
            String::from_utf8_lossy(&head[..error.valid_up_to()]).into_owned(),
            true,
        )),
        Err(_) => None,
    }
}

pub(crate) fn refused(config_dir: &Path, deny: &[PathBuf], repo: &Path, path: &str) -> bool {
    let full = repo.join(path);
    crate::authorization::protected::read_refusal(config_dir, &full).is_some()
        || cairn_core_base::git::file_targets::path_within_any(&full, deny)
}

fn store_error(error: impl std::fmt::Display) -> DbError {
    DbError::Search(format!("project files: {error}"))
}

fn tree_limits() -> ObjectReadLimits {
    ObjectReadLimits::new(Some(128), None, Some(MAX_BLOB_BYTES), TREE_READ_DEADLINE)
}

fn read_documents(
    config_dir: &Path,
    repo: &Path,
    commit: &str,
    keys: Option<&[String]>,
) -> DbResult<Vec<ExternalDoc>> {
    let store = ObjectStore::new(repo, None).map_err(store_error)?;
    let limits = tree_limits();
    let walked = store
        .walk_commit(commit, "", &limits)
        .map_err(store_error)?
        .into_iter()
        .filter(|item| item.kind == TreeEntryKind::Blob)
        .map(|item| ContentEntry {
            path: item.path,
            oid: item.oid,
            mode: item.mode,
        })
        .collect();
    let visible = visible_entries(walked, "", |oid| {
        store
            .blob(oid, &limits)
            .map(|bytes| Arc::from(bytes.into_boxed_slice()))
    })
    .map_err(store_error)?;
    let deny = crate::orchestrator::settings::sandbox_deny_read_paths(config_dir);
    let ignored = visible
        .iter()
        .find(|entry| entry.path == SEARCHIGNORE_REL_PATH)
        .and_then(|entry| store.blob(&entry.oid, &limits).ok())
        .and_then(|bytes| searchignore(&bytes));
    let mut documents = Vec::new();
    for entry in visible {
        if keys.is_some_and(|keys| !keys.contains(&entry.path)) {
            continue;
        }
        if refused(config_dir, &deny, repo, &entry.path) {
            continue;
        }
        if ignored.as_ref().is_some_and(|ignored| {
            ignored
                .matched_path_or_any_parents(&entry.path, false)
                .is_ignore()
        }) {
            continue;
        }
        let bytes = match store.blob(&entry.oid, &limits) {
            Ok(bytes) => bytes,
            Err(ObjectReadError::BlobLimitExceeded { .. }) => continue,
            Err(error) => return Err(store_error(error)),
        };
        if default_exclusion(&entry.path, bytes.len()).is_some() {
            continue;
        }
        let Some((body, truncated)) = indexed_text(&bytes) else {
            continue;
        };
        let title = if truncated {
            format!("{} (only its first 512 KiB is indexed)", entry.path)
        } else {
            entry.path.clone()
        };
        documents.push(ExternalDoc {
            content_type: SearchContentType::File,
            key: entry.path,
            title,
            body,
            created_at: 0,
        });
    }
    Ok(documents)
}

async fn coordinate(db: &LocalDb, project_id: &str) -> DbResult<Option<(PathBuf, String)>> {
    let repo = db
        .query_opt(
            "SELECT repo_path FROM projects WHERE id = ?1 AND COALESCE(repo_path, '') <> ''",
            (project_id.to_string(),),
            |row| row.text(0),
        )
        .await?;
    let commit = super::cursor(db, SOURCE, project_id).await?;
    Ok(repo
        .zip(commit)
        .map(|(repo, commit)| (PathBuf::from(repo), commit)))
}

#[async_trait::async_trait]
impl ExternalSource for ProjectFiles {
    fn source_table(&self) -> &'static str {
        SOURCE
    }

    fn content_types(&self) -> &'static [SearchContentType] {
        &[SearchContentType::File]
    }

    async fn scopes(&self, db: &LocalDb) -> DbResult<Vec<String>> {
        db.query_all(
            "SELECT project_id FROM search_source_cursors WHERE source = ?1",
            (SOURCE.to_string(),),
            |row| row.text(0),
        )
        .await
    }

    async fn documents(
        &self,
        db: &LocalDb,
        scope: &str,
        keys: Option<&[String]>,
    ) -> DbResult<Vec<ExternalDoc>> {
        let Some((repo, commit)) = coordinate(db, scope).await? else {
            return Ok(Vec::new());
        };
        let config_dir = self.config_dir.clone();
        let keys = keys.map(<[String]>::to_vec);
        tokio::task::spawn_blocking(move || {
            read_documents(&config_dir, &repo, &commit, keys.as_deref())
        })
        .await
        .map_err(store_error)?
    }
}

fn entry(project_id: &str, path: Option<&str>, op: ExternalOp) -> ExternalEntry {
    ExternalEntry {
        source_table: SOURCE,
        content_type: SearchContentType::File,
        source_id: match path {
            Some(path) => format!("{project_id}:{path}"),
            None => project_id.to_string(),
        },
        op,
    }
}

fn changed_entries(
    project_id: &str,
    repo: &Path,
    old: &str,
    new: &str,
) -> Option<Vec<ExternalEntry>> {
    let store = ObjectStore::new(repo, None).ok()?;
    let changes = store.name_status(old, new, &tree_limits()).ok()?;
    // WHY: Either ignore list can change visibility for paths absent from the diff.
    if changes.iter().any(|change| {
        change.path == SEARCHIGNORE_REL_PATH
            || Path::new(&change.path)
                .file_name()
                .is_some_and(|name| name == ".gitignore")
    }) {
        return None;
    }
    Some(
        changes
            .into_iter()
            .map(|change| {
                let op = match change.kind {
                    NameStatusKind::Deleted => ExternalOp::Delete,
                    // WHY: The drain resolves an upsert with no readable document to a delete.
                    NameStatusKind::Added | NameStatusKind::Modified => ExternalOp::Upsert,
                };
                entry(project_id, Some(&change.path), op)
            })
            .collect(),
    )
}

const ADVANCE_ATTEMPTS: usize = 4;

pub(crate) async fn advance_to(
    db: &LocalDb,
    project_id: &str,
    object_repo: &Path,
    head: &str,
) -> DbResult<()> {
    for _ in 0..ADVANCE_ATTEMPTS {
        let previous = super::cursor(db, SOURCE, project_id).await?;
        if previous.as_deref() == Some(head) {
            return Ok(());
        }
        let entries = match previous.clone() {
            Some(old) => {
                let (project, repo, new) = (
                    project_id.to_string(),
                    object_repo.to_path_buf(),
                    head.to_string(),
                );
                tokio::task::spawn_blocking(move || changed_entries(&project, &repo, &old, &new))
                    .await
                    .ok()
                    .flatten()
            }
            None => None,
        }
        .unwrap_or_else(|| vec![entry(project_id, None, ExternalOp::Resync)]);
        if queue_external_at(db, entries, SOURCE, project_id, previous.as_deref(), head).await? {
            return Ok(());
        }
    }
    Err(DbError::Search(format!(
        "project files of {project_id}: the cursor kept moving; the next refresh retries"
    )))
}

async fn default_head(
    orch: &Orchestrator,
    repo_path: &str,
    default_branch: &str,
) -> Result<String, String> {
    let store = cairn_core_base::jj::project_store_dir(&orch.config_dir, Path::new(repo_path));
    cairn_vcs::resolve_coordinate(&store, default_branch)
        .await
        .map_err(|error| error.to_string())
}

pub(crate) async fn refresh(
    orch: &Orchestrator,
    project_id: &str,
    repo_path: &str,
    default_branch: &str,
) -> Result<(), String> {
    let db = cairn_core_base::routing::owning_db_for_project(&orch.db, project_id)
        .await
        .map_err(|error| error.to_string())?;
    let head = default_head(orch, repo_path, default_branch).await?;
    advance_to(&db, project_id, Path::new(repo_path), &head)
        .await
        .map_err(|error| error.to_string())
}

pub(crate) fn note_base_advance(
    orch: &Orchestrator,
    project_id: &str,
    repo_path: &str,
    default_branch: &str,
) {
    if repo_path.is_empty() || default_branch.is_empty() {
        return;
    }
    let (orch, project_id, repo_path, default_branch) = (
        orch.clone(),
        project_id.to_string(),
        repo_path.to_string(),
        default_branch.to_string(),
    );
    cairn_common::task::spawn(async move {
        if let Err(error) = refresh(&orch, &project_id, &repo_path, &default_branch).await {
            log::warn!("search: files of project {project_id} were not re-indexed: {error}");
        }
    });
}

pub(crate) async fn start(orch: &Orchestrator) {
    orch.db
        .search_index()
        .add_external_source(Arc::new(ProjectFiles::new(orch.config_dir.clone())));
    refresh_all(orch).await;
}

pub(crate) async fn refresh_all(orch: &Orchestrator) {
    let projects = orch
        .db
        .local
        .query_all(
            "SELECT id, repo_path, default_branch FROM projects
             WHERE COALESCE(repo_path, '') <> '' AND COALESCE(default_branch, '') <> ''",
            (),
            |row| Ok((row.text(0)?, row.text(1)?, row.text(2)?)),
        )
        .await;
    match projects {
        Ok(projects) => {
            for (project_id, repo_path, default_branch) in projects {
                if let Err(error) = refresh(orch, &project_id, &repo_path, &default_branch).await {
                    log::warn!("search: files of project {project_id} were not indexed: {error}");
                }
            }
        }
        Err(error) => log::warn!("search: projects to index files for were not read: {error}"),
    }
}

#[cfg(test)]
mod tests;
