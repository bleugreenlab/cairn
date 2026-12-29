use std::fs;
use std::path::Path;
use std::time::{Duration, SystemTime};

use serde_json::Value;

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
