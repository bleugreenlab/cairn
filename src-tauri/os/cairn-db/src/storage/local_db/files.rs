use std::path::{Path, PathBuf};

use crate::storage::{DbError, DbResult};

pub fn db_set_paths(base: &Path) -> [PathBuf; 3] {
    [base.to_path_buf(), wal_path(base), logical_log_path(base)]
}

fn wal_path(base: &Path) -> PathBuf {
    let mut name = base.as_os_str().to_owned();
    name.push("-wal");
    PathBuf::from(name)
}

pub(super) fn logical_log_path(base: &Path) -> PathBuf {
    base.with_extension("db-log")
}

pub(in crate::storage) fn require_db_path(path: &Path) -> DbResult<()> {
    if path.as_os_str() == ":memory:" || path.extension().is_some_and(|ext| ext == "db") {
        return Ok(());
    }
    Err(DbError::internal(format!(
        "database path {} must end in .db: Turso names the logical log from the \
         extension, so under any other name it can share its log with another database",
        path.display()
    )))
}

pub fn db_set_size(base: &Path) -> u64 {
    db_set_paths(base)
        .iter()
        .filter_map(|p| std::fs::metadata(p).ok())
        .map(|m| m.len())
        .sum()
}

pub fn move_db_set(from_base: &Path, to_base: &Path) -> std::io::Result<()> {
    let sources = db_set_paths(from_base);
    let dests = db_set_paths(to_base);
    for dest in &dests {
        if dest.exists() {
            return Err(std::io::Error::new(
                std::io::ErrorKind::AlreadyExists,
                format!("destination already exists: {}", dest.display()),
            ));
        }
    }
    for (src, dest) in sources.iter().zip(dests.iter()) {
        if src.exists() {
            std::fs::rename(src, dest)?;
        }
    }
    Ok(())
}
