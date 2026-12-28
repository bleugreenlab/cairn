use std::collections::HashSet;
use std::path::Path;
use std::time::SystemTime;

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct FileFootprint {
    pub files: u64,
    pub bytes: u64,
}

impl FileFootprint {
    pub(super) fn measure(dir: &Path) -> Self {
        let mut footprint = Self::default();
        let Ok(entries) = std::fs::read_dir(dir) else {
            return footprint;
        };
        for metadata in entries.flatten().filter_map(|entry| entry.metadata().ok()) {
            if metadata.is_file() {
                footprint.files += 1;
                footprint.bytes += metadata.len();
            }
        }
        footprint
    }

    fn plus(self, other: Self) -> Self {
        Self {
            files: self.files + other.files,
            bytes: self.bytes + other.bytes,
        }
    }
}

pub(super) fn measure_index(store: &Path) -> FileFootprint {
    ["op_links", "segments", "changed_paths"]
        .into_iter()
        .map(|dir| FileFootprint::measure(&store.join(".jj/repo/index").join(dir)))
        .fold(FileFootprint::default(), FileFootprint::plus)
}

// WHY: only links go, never the segments they name. jj takes no lock to publish a link, and a
// transaction that adds no commit links the segment it loaded without rewriting it, so no check
// proves a segment will stay unlinked. A reader that finds a linked segment missing wipes the
// whole index and rebuilds it from history.
pub(super) fn remove_dead_links(
    store: &Path,
    root_operation: &str,
    keep_newer: SystemTime,
) -> Result<u64, String> {
    let repo = store.join(".jj/repo");
    let (links, operations) = (
        repo.join("index/op_links"),
        repo.join("op_store/operations"),
    );
    let mut kept = operation_names(&operations)?;
    kept.insert(root_operation.to_string());
    let mut removed = 0;
    for link in operation_names(&links)?.difference(&kept) {
        let written_since_the_listing = operations.join(link).exists();
        if !written_since_the_listing && remove_older(&links.join(link), keep_newer)? {
            removed += 1;
        }
    }
    Ok(removed)
}

fn operation_names(dir: &Path) -> Result<HashSet<String>, String> {
    const LENGTH: usize = 128;
    let failed = |error| format!("list {}: {error}", dir.display());
    let entries = match std::fs::read_dir(dir) {
        Ok(entries) => entries,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(HashSet::new()),
        Err(error) => return Err(failed(error)),
    };
    let mut names = HashSet::new();
    for entry in entries {
        if let Ok(name) = entry.map_err(failed)?.file_name().into_string() {
            if name.len() == LENGTH && name.bytes().all(|byte| byte.is_ascii_hexdigit()) {
                names.insert(name);
            }
        }
    }
    Ok(names)
}

fn remove_older(path: &Path, keep_newer: SystemTime) -> Result<bool, String> {
    let removed = std::fs::metadata(path)
        .and_then(|metadata| metadata.modified())
        .and_then(|modified| {
            if modified > keep_newer {
                return Ok(false);
            }
            std::fs::remove_file(path).map(|()| true)
        });
    match removed {
        Ok(removed) => Ok(removed),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(false),
        Err(error) => Err(format!("remove {}: {error}", path.display())),
    }
}
