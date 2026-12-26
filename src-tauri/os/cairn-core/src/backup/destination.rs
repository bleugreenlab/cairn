use std::io::Write;
use std::path::{Path, PathBuf};

use cairn_config::storage::{BackupDestination, DestinationTarget};
use cairn_core_base::storage::RowExt;

use super::restore::overlaps;
use super::JobContext;
use crate::orchestrator::Orchestrator;

pub const MARKER: &str = ".cairn-backup-destination";

// WHY: a hard-mounted share that stops answering blocks filesystem calls
// indefinitely; a probe that has not answered by then is treated as an
// unreachable folder so nothing waiting on it waits forever.
#[cfg(not(any(test, feature = "test-utils")))]
pub(crate) const PROBE_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(30);
#[cfg(any(test, feature = "test-utils"))]
#[doc(hidden)]
pub const PROBE_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(2);

#[cfg(any(test, feature = "test-utils"))]
#[doc(hidden)]
pub static STALL: std::sync::Mutex<Vec<(PathBuf, std::time::Duration)>> =
    std::sync::Mutex::new(Vec::new());

#[cfg(any(test, feature = "test-utils"))]
fn stall_if_asked(path: &str) {
    let stall = STALL
        .lock()
        .unwrap()
        .iter()
        .find(|(stalled, _)| stalled == Path::new(path))
        .map(|(_, wait)| *wait);
    if let Some(wait) = stall {
        std::thread::sleep(wait);
    }
}

pub(crate) async fn off_the_runtime<T: Send + 'static>(
    path: &str,
    label: Option<&str>,
    work: impl FnOnce() -> Result<T, String> + Send + 'static,
) -> Result<T, String> {
    #[cfg(any(test, feature = "test-utils"))]
    let work = {
        let path = path.to_string();
        move || {
            stall_if_asked(&path);
            work()
        }
    };
    let mut worker = tokio::task::spawn_blocking(work);
    match tokio::time::timeout(PROBE_TIMEOUT, &mut worker).await {
        Ok(Ok(result)) => result,
        Ok(Err(error)) => Err(error.to_string()),
        Err(_) => {
            worker.abort();
            let reason = format!(
                "{path} did not answer within {} s (is the drive or share stalled?)",
                PROBE_TIMEOUT.as_secs()
            );
            Err(match label {
                Some(label) => not_connected(label, &reason),
                None => reason,
            })
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Access {
    Read,
    Write,
}

pub fn not_connected(label: &str, reason: &str) -> String {
    format!("Folder not connected: {label}: {reason}")
}

#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize)]
#[serde(rename_all = "camelCase", tag = "state")]
pub enum Marker {
    Absent,
    Names { destination: String },
    Unreadable,
}

#[derive(serde::Serialize, serde::Deserialize)]
struct MarkerFile {
    destination: String,
}

pub fn read_marker(root: &Path) -> Marker {
    let path = root.join(MARKER);
    match std::fs::symlink_metadata(&path) {
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Marker::Absent,
        Ok(meta) if !meta.file_type().is_file() => return Marker::Unreadable,
        Err(_) => return Marker::Unreadable,
        Ok(_) => {}
    }
    std::fs::read(&path)
        .ok()
        .and_then(|bytes| serde_json::from_slice::<MarkerFile>(&bytes).ok())
        .map_or(Marker::Unreadable, |file| Marker::Names {
            destination: file.destination,
        })
}

// WHY: only a verified destination save calls this, against the canonical
// path the operator signed. `create_new` never overwrites; a marker already
// naming this destination is the same folder chosen again.
pub fn write_marker(root: &Path, id: &str) -> Result<(), String> {
    match read_marker(root) {
        Marker::Names { destination } if destination == id => return Ok(()),
        Marker::Names { destination } => {
            return Err(format!(
                "{} already holds backups for the destination {destination}; choose another folder",
                root.display()
            ))
        }
        Marker::Unreadable => {
            return Err(format!(
                "{} holds a {MARKER} that is not a destination marker; choose another folder",
                root.display()
            ))
        }
        Marker::Absent => {}
    }
    let body = serde_json::to_vec(&MarkerFile {
        destination: id.to_string(),
    })
    .map_err(|error| error.to_string())?;
    let mut file = std::fs::OpenOptions::new()
        .write(true)
        .create_new(true)
        .open(root.join(MARKER))
        .map_err(|error| format!("could not mark {}: {error}", root.display()))?;
    file.write_all(&body)
        .and_then(|()| file.sync_all())
        .map_err(|error| format!("could not mark {}: {error}", root.display()))
}

pub fn canonical(path: &str) -> Result<PathBuf, String> {
    let lexical = Path::new(path);
    if !lexical.is_absolute() {
        return Err(format!("{path} is not an absolute path"));
    }
    let canonical = std::fs::canonicalize(lexical)
        .map_err(|_| format!("{path} is not reachable (is the drive mounted?)"))?;
    if !canonical.is_dir() {
        return Err(format!("{path} is not a folder"));
    }
    Ok(canonical)
}

pub(crate) async fn live_roots(orch: &Orchestrator) -> Result<Vec<PathBuf>, String> {
    live_roots_from(orch, &cairn_common::paths::cairn_home()).await
}

pub(crate) async fn live_roots_from(
    orch: &Orchestrator,
    fleet_home: &Path,
) -> Result<Vec<PathBuf>, String> {
    use cairn_config::settings::{
        get_settings_path, read_archive_strict, read_build_service_templates_strict,
        read_fleet_strict,
    };

    resolve_protected_roots(&[
        get_settings_path(&orch.config_dir),
        get_settings_path(fleet_home),
    ])?;
    let archive = read_archive_strict(&orch.config_dir)?.root(&orch.config_dir);
    let database = orch
        .db
        .local
        .path()
        .parent()
        .ok_or("Local database root is unavailable")?;
    let templates = read_build_service_templates_strict(&orch.config_dir)?;
    let mut roots = vec![
        orch.config_dir.clone(),
        cairn_common::scratch::scratch_root(),
        archive,
        database.to_path_buf(),
        templates.worktrees,
        templates
            .build_root
            .join(cairn_common::runtime::BUILD_SLOTS_DIR),
    ];
    roots.extend(
        read_fleet_strict(fleet_home)?
            .colocated_build_root
            .map(|root| root.path),
    );
    let repos = orch
        .db
        .local
        .query_all(
            "SELECT repo_path FROM projects WHERE repo_path != ''",
            (),
            |row| row.text(0),
        )
        .await
        .map_err(|error| format!("Could not read protected checkout roots: {error}"))?;
    roots.extend(repos.into_iter().map(PathBuf::from));
    let projects = orch
        .db
        .local
        .query_all("SELECT id FROM projects WHERE repo_path != ''", (), |row| {
            row.text(0)
        })
        .await
        .map_err(|error| format!("Could not read protected reference roots: {error}"))?;
    for project in projects {
        let source = crate::config::project_source_context::ProjectSourceContext::load(
            &orch.db.local,
            &project,
        )
        .await
        .map_err(|error| {
            format!("Could not read protected reference roots for project {project}: {error}")
        })?;
        use cairn_config::project_settings::{
            load_project_settings_strict, source_config_path, ProjectConfigError,
        };
        use cairn_config::project_source::ProjectConfigSource;

        let source = source.source();
        if matches!(source, ProjectConfigSource::InTree { .. }) {
            resolve_protected_root(&source_config_path(&source)).map_err(|error| {
                format!("Could not resolve project {project} settings: {error}")
            })?;
        }
        let settings = match load_project_settings_strict(&source) {
            Ok((settings, _)) => settings,
            Err(ProjectConfigError::Missing { .. }) => continue,
            Err(error) => {
                return Err(format!(
                    "Could not read protected reference roots for project {project}: {error}"
                ))
            }
        };
        roots.extend(
            settings
                .references
                .into_iter()
                .flatten()
                .filter_map(|reference| {
                    crate::references::configured_reference_path(&orch.config_dir, &reference)
                }),
        );
    }
    Ok(roots)
}

pub(crate) fn folder(destination: &BackupDestination) -> Option<&str> {
    match &destination.target {
        DestinationTarget::Directory { path } => Some(path),
        DestinationTarget::S3(_) => None,
    }
}

fn resolve_protected_root(path: &Path) -> std::io::Result<PathBuf> {
    use std::io::ErrorKind::NotFound;

    let mut missing = Vec::new();
    let mut existing = path;
    loop {
        match existing.canonicalize() {
            Ok(mut real) => {
                real.extend(missing.into_iter().rev());
                return Ok(real);
            }
            Err(error) if error.kind() == NotFound => {
                if !matches!(existing.symlink_metadata(), Err(ref err) if err.kind() == NotFound) {
                    return Err(error);
                }
                match (existing.parent(), existing.file_name()) {
                    (Some(parent), Some(name)) if !parent.as_os_str().is_empty() => {
                        missing.push(name);
                        existing = parent;
                    }
                    _ => return Err(error),
                }
            }
            Err(error) => return Err(error),
        }
    }
}

pub(crate) fn resolve_protected_roots(live: &[PathBuf]) -> Result<Vec<PathBuf>, String> {
    let mut resolved = Vec::with_capacity(live.len());
    for path in live {
        if !path.is_absolute()
            || path
                .components()
                .any(|part| part == std::path::Component::ParentDir)
        {
            return Err(format!("Ambiguous protected root {}", path.display()));
        }
        resolved.push(resolve_protected_root(path).map_err(|error| {
            format!(
                "Could not resolve protected root {}: {error}",
                path.display()
            )
        })?);
    }
    resolved.sort_unstable();
    resolved.dedup();
    Ok(resolved)
}

pub(crate) fn check_resolved_roots(root: &Path, live: &[PathBuf]) -> Result<(), String> {
    // WHY: an absent protected component has no canonical spelling on case-insensitive volumes.
    let starts_folded = |path: &Path, prefix: &Path| {
        let mut path = path.components();
        prefix.components().all(|part| {
            path.next().is_some_and(|item| {
                item.as_os_str().to_string_lossy().to_uppercase()
                    == part.as_os_str().to_string_lossy().to_uppercase()
            })
        })
    };
    if let Some(path) = live
        .iter()
        .find(|path| overlaps(root, path) || starts_folded(root, path) || starts_folded(path, root))
    {
        return Err(format!(
            "{} overlaps {}, which Cairn is using; choose another folder",
            root.display(),
            path.display()
        ));
    }
    Ok(())
}

fn check_live_roots(root: &Path, live: &[PathBuf]) -> Result<(), String> {
    check_resolved_roots(root, &resolve_protected_roots(live)?)
}

// WHY: another destination's saved folder is already canonical (a save keeps
// only the canonical form and a pass refuses anything else), so it is compared
// as written; resolving it would make opening this folder wait on that one's
// drive.
fn destination_refusal(root: &Path, id: &str, others: &[BackupDestination]) -> Option<String> {
    others
        .iter()
        .filter(|other| other.id != id)
        .find(|other| folder(other).is_some_and(|path| overlaps(root, Path::new(path))))
        .map(|other| {
            format!(
                "{} overlaps the folder of the backup destination {}",
                root.display(),
                other.id
            )
        })
}

pub async fn checked_new_folder(
    orch: &Orchestrator,
    id: &str,
    path: &str,
    others: &[BackupDestination],
) -> Result<PathBuf, String> {
    let (owned, live) = (path.to_string(), live_roots(orch).await?);
    let root = off_the_runtime(path, None, move || {
        let root = canonical(&owned)?;
        check_live_roots(&root, &live)?;
        Ok(root)
    })
    .await?;
    destination_refusal(&root, id, others).map_or(Ok(root), Err)
}

pub async fn destination_root(
    orch: &Orchestrator,
    destination: &BackupDestination,
    others: &[BackupDestination],
    access: Access,
) -> Result<PathBuf, String> {
    let path = folder(destination).ok_or("not a folder destination")?;
    let owned = path.to_string();
    let live = match access {
        Access::Read => None,
        Access::Write => Some(live_roots(orch).await?),
    };
    let label = destination.label.clone();
    let (root, marker) = off_the_runtime(path, Some(&destination.label), move || {
        let root = canonical(&owned).map_err(|reason| not_connected(&label, &reason))?;
        if root != Path::new(&owned) {
            return Err(format!(
                "{owned} now resolves to {}; save the destination again to use it",
                root.display()
            ));
        }
        let marker = if let Some(live) = live {
            check_live_roots(&root, &live)?;
            Some(read_marker(&root))
        } else {
            None
        };
        Ok((root, marker))
    })
    .await?;
    if let Some(refused) = destination_refusal(&root, &destination.id, others) {
        return Err(refused);
    }
    if let Some(marker) = marker {
        match marker {
            Marker::Names { destination: named } if named == destination.id => {}
            Marker::Names { destination: named } => {
                return Err(format!(
                    "the folder is marked for the destination {named}, not {}",
                    destination.id
                ))
            }
            Marker::Absent => {
                return Err(not_connected(
                    &destination.label,
                    &format!("{MARKER} is missing from {path}"),
                ));
            }
            Marker::Unreadable => {
                return Err(format!("{MARKER} is unreadable in {path}"));
            }
        }
    }
    Ok(root)
}

pub(crate) async fn room_for(ctx: &JobContext, bytes: u64) -> Result<(), String> {
    let Some(path) = folder(&ctx.destination) else {
        return Ok(());
    };
    let needed = bytes.saturating_add(ctx.settings.min_free_bytes);
    let at = PathBuf::from(path);
    let space = off_the_runtime(path, Some(&ctx.destination.label), move || {
        cairn_common::volume::space(&at).map_err(|error| error.to_string())
    })
    .await?;
    if space.free_bytes >= needed {
        return Ok(());
    }
    Err(format!(
        "{} bytes free on {}'s volume where this pass needs {needed} ({bytes} to write, plus \
         minFreeBytes)",
        space.free_bytes, ctx.destination.label
    ))
}

#[cfg(test)]
mod protected_roots_tests {
    use super::*;

    #[test]
    fn protected_paths_refuse_overlap_in_both_directions() {
        let temp = tempfile::tempdir().unwrap();
        let parent = temp.path().canonicalize().unwrap();
        let protected = parent.join("checkout");
        let inside = protected.join("backup");
        let sibling = parent.join("other");
        std::fs::create_dir_all(&inside).unwrap();
        std::fs::create_dir(&sibling).unwrap();
        let live = [protected];
        assert!(check_live_roots(&inside, &live).is_err());
        assert!(check_live_roots(&parent, &live).is_err());
        assert!(check_live_roots(&sibling, &live).is_ok());
    }
}
