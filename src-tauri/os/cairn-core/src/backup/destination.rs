use std::io::Write;
use std::path::{Path, PathBuf};

use cairn_config::storage::{BackupDestination, DestinationTarget};
use cairn_core_base::storage::RowExt;

use super::restore::{overlaps, resolved};
use super::JobContext;
use crate::orchestrator::Orchestrator;

pub const MARKER: &str = ".cairn-backup-destination";

// WHY: a hard-mounted share that stops answering blocks filesystem calls
// indefinitely; a probe that has not answered by then is treated as an
// unreachable folder so nothing waiting on it waits forever.
#[cfg(not(test))]
pub(crate) const PROBE_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(30);
#[cfg(test)]
pub(crate) const PROBE_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(2);

#[cfg(test)]
pub(crate) static STALL: std::sync::Mutex<Vec<(PathBuf, std::time::Duration)>> =
    std::sync::Mutex::new(Vec::new());

#[cfg(test)]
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

async fn off_the_runtime<T: Send + 'static>(
    path: &str,
    work: impl FnOnce() -> Result<T, String> + Send + 'static,
) -> Result<T, String> {
    #[cfg(test)]
    let work = {
        let path = path.to_string();
        move || {
            stall_if_asked(&path);
            work()
        }
    };
    match tokio::time::timeout(PROBE_TIMEOUT, tokio::task::spawn_blocking(work)).await {
        Ok(Ok(result)) => result,
        Ok(Err(error)) => Err(error.to_string()),
        Err(_) => Err(format!(
            "{path} did not answer within {} s (is the drive or share stalled?)",
            PROBE_TIMEOUT.as_secs()
        )),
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

pub(crate) async fn live_roots(orch: &Orchestrator) -> Vec<PathBuf> {
    let mut roots = vec![
        orch.config_dir.clone(),
        cairn_config::settings::load_archive_settings(&orch.config_dir).root(&orch.config_dir),
    ];
    if let Some(dir) = orch.db.local.path().parent() {
        roots.push(dir.to_path_buf());
    }
    if let Ok(repos) = orch
        .db
        .local
        .query_all(
            "SELECT repo_path FROM projects WHERE repo_path != ''",
            (),
            |row| row.text(0),
        )
        .await
    {
        roots.extend(repos.into_iter().map(PathBuf::from));
    }
    roots
}

fn folder(destination: &BackupDestination) -> Option<&str> {
    match &destination.target {
        DestinationTarget::Directory { path } => Some(path),
        DestinationTarget::S3(_) => None,
    }
}

fn live_refusal(root: &Path, live: &[PathBuf]) -> Option<String> {
    let target = resolved(root);
    live.iter()
        .find(|live| overlaps(&target, &resolved(live)))
        .map(|live| {
            format!(
                "{} overlaps {}, which Cairn is using; choose another folder",
                root.display(),
                live.display()
            )
        })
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
    let (owned, live) = (path.to_string(), live_roots(orch).await);
    let root = off_the_runtime(path, move || {
        let root = canonical(&owned)?;
        live_refusal(&root, &live).map_or(Ok(root), Err)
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
    let (owned, live) = (path.to_string(), live_roots(orch).await);
    let (root, marker) = off_the_runtime(path, move || {
        let root = canonical(&owned)?;
        if root != Path::new(&owned) {
            return Err(format!(
                "{owned} now resolves to {}; save the destination again to use it",
                root.display()
            ));
        }
        if let Some(refused) = live_refusal(&root, &live) {
            return Err(refused);
        }
        let marker = (access == Access::Write).then(|| read_marker(&root));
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
            Marker::Absent | Marker::Unreadable => {
                return Err(format!("{MARKER} is missing from {path}"))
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
    let space = off_the_runtime(path, move || {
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
