use std::collections::HashMap;
use std::hash::Hash;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Mutex, MutexGuard, PoisonError};
use std::time::{Duration, SystemTime};

// WHY: coarse clocks (FAT two seconds, HFS+ one) give two same-length rewrites
// one stamp, so a value read this soon after a write is served but not kept.
pub const STAMP_SETTLE: Duration = Duration::from_secs(2);

// WHY: on Unix the change time also catches a write that restores an older
// modification time, because ctime cannot be set back.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FileStamp {
    len: u64,
    modified: Option<SystemTime>,
    #[cfg(unix)]
    identity: (u64, u64, i64, i64),
}

impl FileStamp {
    pub fn of(path: &Path) -> Option<Self> {
        let metadata = std::fs::metadata(path).ok()?;
        Some(Self {
            len: metadata.len(),
            modified: metadata.modified().ok(),
            #[cfg(unix)]
            identity: {
                use std::os::unix::fs::MetadataExt;
                (
                    metadata.dev(),
                    metadata.ino(),
                    metadata.ctime(),
                    metadata.ctime_nsec(),
                )
            },
        })
    }

    fn settled(&self, read_at: SystemTime) -> bool {
        self.modified
            .and_then(|modified| modified.checked_add(STAMP_SETTLE))
            .is_some_and(|settled_at| settled_at <= read_at)
    }
}

pub struct FileMemo<K, V, Revision = ()> {
    entries: Mutex<HashMap<K, Kept<V, Revision>>>,
    fills: AtomicU64,
}

struct Kept<V, Revision> {
    revision: Revision,
    stamps: Vec<(PathBuf, Option<FileStamp>)>,
    value: V,
}

impl<K, V, Revision> Default for FileMemo<K, V, Revision> {
    fn default() -> Self {
        Self {
            entries: Mutex::new(HashMap::new()),
            fills: AtomicU64::new(0),
        }
    }
}

impl<K: Eq + Hash, V: Clone> FileMemo<K, V> {
    pub fn get<E>(
        &self,
        key: K,
        files: &[PathBuf],
        fill: impl FnOnce() -> Result<V, E>,
    ) -> Result<V, E> {
        self.get_at_revision(key, files, (), fill)
    }
}

impl<K: Eq + Hash, V: Clone, Revision: Eq> FileMemo<K, V, Revision> {
    pub fn get_at_revision<E>(
        &self,
        key: K,
        files: &[PathBuf],
        revision: Revision,
        fill: impl FnOnce() -> Result<V, E>,
    ) -> Result<V, E> {
        let read_at = SystemTime::now();
        // WHY: stamped before fill reads, so a change landing meanwhile leaves a
        // stale stamp and shows on the next call.
        let stamps: Vec<_> = files
            .iter()
            .map(|path| (path.clone(), FileStamp::of(path)))
            .collect();
        if let Some(kept) = self.lock().get(&key) {
            if kept.revision == revision && kept.stamps == stamps {
                return Ok(kept.value.clone());
            }
        }
        self.fills.fetch_add(1, Ordering::Relaxed);
        let value = fill()?;
        let settled = stamps
            .iter()
            .all(|(_, stamp)| stamp.as_ref().is_none_or(|stamp| stamp.settled(read_at)));
        if settled {
            self.lock().insert(
                key,
                Kept {
                    revision,
                    stamps,
                    value: value.clone(),
                },
            );
        }
        Ok(value)
    }

    pub fn fills(&self) -> u64 {
        self.fills.load(Ordering::Relaxed)
    }

    fn lock(&self) -> MutexGuard<'_, HashMap<K, Kept<V, Revision>>> {
        self.entries.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn settle(path: &Path) {
        std::fs::OpenOptions::new()
            .write(true)
            .open(path)
            .unwrap()
            .set_modified(SystemTime::now() - Duration::from_secs(3600))
            .unwrap();
    }

    #[test]
    fn a_revision_change_replaces_the_same_key() {
        let memo = FileMemo::<(), &str, u64>::default();
        let read = |revision, value| {
            memo.get_at_revision((), &[], revision, || Ok::<_, ()>(value))
                .unwrap()
        };
        assert_eq!(read(1, "old"), "old");
        assert_eq!(read(1, "unused"), "old");
        assert_eq!(read(2, "new"), "new");
        assert_eq!(read(2, "unused"), "new");
        assert_eq!(memo.fills(), 2);
        assert_eq!(memo.lock().len(), 1);
    }

    #[test]
    fn a_value_is_kept_until_a_file_it_came_from_changes() {
        let dir = tempfile::tempdir().unwrap();
        let present = dir.path().join("present.yaml");
        let absent = dir.path().join("absent.yaml");
        std::fs::write(&present, "a").unwrap();
        settle(&present);
        let memo = FileMemo::<(), String>::default();
        let files = [present.clone(), absent.clone()];
        let read = || {
            memo.get((), &files, || {
                Ok::<_, ()>(
                    std::fs::read_to_string(&present).unwrap()
                        + &std::fs::read_to_string(&absent).unwrap_or_default(),
                )
            })
            .unwrap()
        };

        assert_eq!(read(), "a");
        assert_eq!(read(), "a");
        assert_eq!(memo.fills(), 1, "an unchanged file is not read again");

        std::fs::write(&present, "b").unwrap();
        assert_eq!(read(), "b");
        assert_eq!(read(), "b");
        assert_eq!(memo.fills(), 3);
        settle(&present);
        assert_eq!(read(), "b");
        assert_eq!(read(), "b");
        assert_eq!(memo.fills(), 4);

        std::fs::write(&absent, "c").unwrap();
        settle(&absent);
        assert_eq!(read(), "bc");
        assert_eq!(memo.fills(), 5);
    }
}
