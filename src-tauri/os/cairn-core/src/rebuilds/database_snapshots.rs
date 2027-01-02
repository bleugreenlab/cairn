use std::fs;
use std::path::{Path, PathBuf};
use std::time::{Duration, SystemTime};

use cairn_core_base::storage::LocalDb;
use serde_json::Value;

use cairn_core_base::backup::compact_helper::{split_in_background, SplitFailed};

const DAY: Duration = Duration::from_secs(24 * 60 * 60);
// WHY: scripts/rebuild-lib.ts states both ages in the RESTORE.txt beside each snapshot.
const VERIFIED_MAX_AGE: Duration = DAY;
const UNRESOLVED_MAX_AGE: Duration = Duration::from_secs(3 * 24 * 60 * 60);

fn update_snapshot(name: &str) -> bool {
    name.starts_with("cairn.db.rebuild-")
        && (name.ends_with(".bak") || name.ends_with(".bak.partial"))
}

fn set_aside_by_restore(name: &str) -> bool {
    name.starts_with("cairn.db.replaced-")
}

fn verified(snapshot: &Path) -> bool {
    fs::read(snapshot.join("snapshot.json"))
        .ok()
        .and_then(|bytes| serde_json::from_slice::<Value>(&bytes).ok())
        .is_some_and(|record| record["verified"] == true)
}

#[doc(hidden)]
pub fn held_databases(backups: &Path) -> Vec<PathBuf> {
    let is_dir = |path: &Path| fs::symlink_metadata(path).is_ok_and(|held| held.is_dir());
    if !is_dir(backups) {
        return Vec::new();
    }
    fs::read_dir(backups)
        .into_iter()
        .flatten()
        .flatten()
        .filter(|entry| {
            entry
                .file_name()
                .to_str()
                .is_some_and(|name| update_snapshot(name) && name.ends_with(".bak"))
        })
        .filter(|entry| is_dir(&entry.path()))
        .map(|entry| entry.path().join("cairn.db"))
        .filter(|database| fs::symlink_metadata(database).is_ok_and(|held| held.is_file()))
        .collect()
}

// WHY: the runner does this, not the rebuild, because only the runner can hold back the first
// fold, and a fold during the split stalls for longer than the split. Every boot splits every
// snapshot: a person may have restored any of them with `cp -c`, which shares its extents with
// the live file again and leaves no record, and one already split costs a single small write.
pub fn split_held(home: &Path, local: &LocalDb) {
    for database in held_databases(&home.join("backups")) {
        let started = std::time::Instant::now();
        let split = split_in_background(database.clone(), local.defer_folds());
        cairn_common::task::spawn(async move {
            let path = database.display();
            match split.await {
                Ok(Ok(())) => log::info!(
                    "Update snapshot {path} split from the live database; duration_ms={}",
                    started.elapsed().as_millis()
                ),
                Ok(Err(SplitFailed { error, .. })) => log::warn!(
                    "Update snapshot {path} was not split, so the next fold may stall: {error}"
                ),
                Err(error) => {
                    log::warn!("Splitting the update snapshot {path} panicked: {error}")
                }
            }
        });
    }
}

#[doc(hidden)]
pub fn expire(backups: &Path, now: SystemTime) -> std::io::Result<Vec<String>> {
    match fs::symlink_metadata(backups) {
        Ok(metadata) if metadata.is_dir() => {}
        Ok(_) => return Ok(Vec::new()),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(Vec::new()),
        Err(error) => return Err(error),
    }
    let mut removed = Vec::new();
    for entry in fs::read_dir(backups)? {
        let entry = entry?;
        let Ok(name) = entry.file_name().into_string() else {
            continue;
        };
        match expire_entry(&entry, &name, now) {
            Ok(true) => removed.push(name),
            Ok(false) => {}
            Err(error) => {
                tracing::warn!(%name, %error, "update database snapshot could not be expired")
            }
        }
    }
    Ok(removed)
}

fn expire_entry(entry: &fs::DirEntry, name: &str, now: SystemTime) -> std::io::Result<bool> {
    let snapshot = update_snapshot(name);
    if !snapshot && !set_aside_by_restore(name) {
        return Ok(false);
    }
    let metadata = entry.metadata()?;
    if !metadata.is_dir() {
        return Ok(false);
    }
    let max_age = if snapshot && verified(&entry.path()) {
        VERIFIED_MAX_AGE
    } else {
        UNRESOLVED_MAX_AGE
    };
    if now.duration_since(metadata.modified()?).unwrap_or_default() <= max_age {
        return Ok(false);
    }
    fs::remove_dir_all(entry.path())?;
    Ok(true)
}
