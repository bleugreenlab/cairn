use std::collections::HashSet;
use std::io::Write;
use std::path::{Path, PathBuf};
use std::sync::Mutex;

use async_trait::async_trait;

use super::{content_hash, ContentStore, ContentStoreError};

pub const ARCHIVE_MARKER: &str = "CAIRN-ARCHIVE";

const MARKER_CONTENT: &str = "cairn content archive\nformat 1\n";

const OBJECTS_DIR: &str = "objects";
const TMP_DIR: &str = "tmp";

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Supplied {
    Present,
    Cloned,
    Copied,
}

pub struct FileContentStore {
    root: PathBuf,
    read_only: bool,
    warned: Mutex<HashSet<String>>,
}

impl FileContentStore {
    pub fn open(root: impl Into<PathBuf>) -> Self {
        let root = root.into();
        if let Err(error) = create_if_absent(&root) {
            log::warn!("archive: could not create {}: {error}", root.display());
        }
        Self::open_existing(root)
    }

    pub fn open_existing(root: impl Into<PathBuf>) -> Self {
        let root = root.into();
        if online(&root).is_ok() {
            clear_tmp(&root);
        }
        Self {
            root,
            read_only: false,
            warned: Mutex::new(HashSet::new()),
        }
    }

    pub fn open_read_only(root: impl Into<PathBuf>) -> Self {
        Self {
            root: root.into(),
            read_only: true,
            warned: Mutex::new(HashSet::new()),
        }
    }

    pub fn root(&self) -> &Path {
        &self.root
    }

    pub fn status(&self) -> Result<(), ContentStoreError> {
        online(&self.root)
    }

    pub(crate) fn contains_object(&self, hash: &str) -> Result<bool, ContentStoreError> {
        let path = object_path(&self.root, hash)?;
        match std::fs::metadata(&path) {
            Ok(metadata) => Ok(metadata.is_file()),
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(false),
            Err(error) => Err(io("checking archive object", &path, error)),
        }
    }

    pub fn supply_from(
        &self,
        source: &FileContentStore,
        hash: &str,
    ) -> Result<(Supplied, u64), ContentStoreError> {
        if self.read_only {
            return Err(ContentStoreError::Io(format!(
                "archive {} is open read-only",
                self.root.display()
            )));
        }
        online(&source.root)?;
        online(&self.root)?;
        let from = object_path(&source.root, hash)?;
        let to = object_path(&self.root, hash)?;
        let bytes = match std::fs::metadata(&from) {
            Ok(metadata) if metadata.is_file() => metadata.len(),
            Ok(_) => return Err(missing(hash, &source.root)),
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
                return Err(missing(hash, &source.root))
            }
            Err(error) => return Err(io("checking archive object", &from, error)),
        };
        if verified_at(&to, hash) {
            return Ok((Supplied::Present, bytes));
        }
        let fanout = to.parent().expect("an object path has a fan-out directory");
        std::fs::create_dir_all(fanout).map_err(|e| io("creating", fanout, e))?;
        let tmp_dir = self.root.join(TMP_DIR);
        std::fs::create_dir_all(&tmp_dir).map_err(|e| io("creating", &tmp_dir, e))?;
        let tmp = tmp_dir.join(uuid::Uuid::new_v4().simple().to_string());
        let supplied = if cairn_common::cow::clone_file(&from, &tmp).is_ok() {
            Supplied::Cloned
        } else if let Err(error) = std::fs::copy(&from, &tmp) {
            let _ = std::fs::remove_file(&tmp);
            return Err(io("copying archive object into", &tmp, error));
        } else {
            Supplied::Copied
        };
        match std::fs::rename(&tmp, &to) {
            Ok(()) => {}
            Err(_) if verified_at(&to, hash) => {
                let _ = std::fs::remove_file(&tmp);
            }
            Err(error) => {
                let _ = std::fs::remove_file(&tmp);
                return Err(io("renaming into", &to, error));
            }
        }
        sync_dir(fanout);
        Ok((supplied, bytes))
    }

    fn warn_once(&self, hash: &str) {
        let first = self
            .warned
            .lock()
            .map(|mut warned| warned.insert(hash.to_string()))
            .unwrap_or(true);
        if first {
            log::warn!(
                "archive object {hash} in {} failed its integrity check; treating as absent",
                self.root.display()
            );
        }
    }
}

#[async_trait]
impl ContentStore for FileContentStore {
    fn local_root(&self) -> Option<&Path> {
        Some(&self.root)
    }

    async fn put(&self, hash: &str, bytes: &[u8]) -> Result<(), ContentStoreError> {
        if self.read_only {
            return Err(ContentStoreError::Io(format!(
                "archive {} is open read-only",
                self.root.display()
            )));
        }
        let root = self.root.clone();
        let hash = hash.to_string();
        let bytes = bytes.to_vec();
        tokio::task::spawn_blocking(move || put_blocking(&root, &hash, &bytes))
            .await
            .map_err(|error| ContentStoreError::Io(format!("archive put task failed: {error}")))?
    }

    async fn get(&self, hash: &str) -> Result<Option<Vec<u8>>, ContentStoreError> {
        let root = self.root.clone();
        let key = hash.to_string();
        let read = tokio::task::spawn_blocking(move || get_blocking(&root, &key))
            .await
            .map_err(|error| {
                ContentStoreError::Io(format!("archive get task failed: {error}"))
            })??;
        match read {
            Read::Absent => Ok(None),
            Read::Corrupt => {
                self.warn_once(hash);
                Ok(None)
            }
            Read::Verified(bytes) => Ok(Some(bytes)),
        }
    }
}

enum Read {
    Absent,
    Corrupt,
    Verified(Vec<u8>),
}

fn io(what: &str, path: &Path, error: std::io::Error) -> ContentStoreError {
    ContentStoreError::Io(format!("{what} {}: {error}", path.display()))
}

fn missing(hash: &str, root: &Path) -> ContentStoreError {
    ContentStoreError::Io(format!(
        "archive object {hash} is missing from {}",
        root.display()
    ))
}

fn create_if_absent(root: &Path) -> std::io::Result<()> {
    if root.symlink_metadata().is_ok() {
        return Ok(());
    }
    let Some(parent) = root.parent().filter(|parent| parent.is_dir()) else {
        return Ok(());
    };
    // WHY: a root without its marker reads as offline for good, so the marker is written
    // before the root is renamed into place.
    let staging = parent.join(format!(
        ".{}.creating-{}",
        root.file_name()
            .map(|name| name.to_string_lossy().into_owned())
            .unwrap_or_else(|| "archive".into()),
        uuid::Uuid::new_v4().simple()
    ));
    std::fs::create_dir(&staging)?;
    std::fs::create_dir(staging.join(OBJECTS_DIR))?;
    std::fs::create_dir(staging.join(TMP_DIR))?;
    let mut marker = std::fs::File::create(staging.join(ARCHIVE_MARKER))?;
    marker.write_all(MARKER_CONTENT.as_bytes())?;
    marker.sync_all()?;
    drop(marker);
    match std::fs::rename(&staging, root) {
        Ok(()) => {
            sync_dir(parent);
            Ok(())
        }
        Err(_) if online(root).is_ok() => {
            let _ = std::fs::remove_dir_all(&staging);
            Ok(())
        }
        Err(error) => {
            let _ = std::fs::remove_dir_all(&staging);
            Err(error)
        }
    }
}

fn online(root: &Path) -> Result<(), ContentStoreError> {
    match std::fs::metadata(root.join(ARCHIVE_MARKER)) {
        Ok(meta) if meta.is_file() => Ok(()),
        _ => Err(ContentStoreError::Offline {
            path: root.to_path_buf(),
        }),
    }
}

fn clear_tmp(root: &Path) {
    let Ok(entries) = std::fs::read_dir(root.join(TMP_DIR)) else {
        return;
    };
    for entry in entries.flatten() {
        let _ = std::fs::remove_file(entry.path());
    }
}

fn object_path(root: &Path, hash: &str) -> Result<PathBuf, ContentStoreError> {
    let well_formed = hash.len() >= 4
        && hash
            .bytes()
            .all(|byte| byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte));
    if !well_formed {
        return Err(ContentStoreError::Io(format!(
            "archive key {hash:?} is not a lowercase hex digest"
        )));
    }
    Ok(root.join(OBJECTS_DIR).join(&hash[..2]).join(hash))
}

fn get_blocking(root: &Path, hash: &str) -> Result<Read, ContentStoreError> {
    online(root)?;
    get_object(root, hash)
}

fn get_object(root: &Path, hash: &str) -> Result<Read, ContentStoreError> {
    let path = object_path(root, hash)?;
    match std::fs::read(&path) {
        Ok(bytes) if content_hash(&bytes) == hash => Ok(Read::Verified(bytes)),
        Ok(_) => Ok(Read::Corrupt),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(Read::Absent),
        Err(error) => Err(io("reading archive object", &path, error)),
    }
}

fn verified_at(path: &Path, hash: &str) -> bool {
    std::fs::read(path).is_ok_and(|bytes| content_hash(&bytes) == hash)
}

fn put_blocking(root: &Path, hash: &str, bytes: &[u8]) -> Result<(), ContentStoreError> {
    online(root)?;
    put_object(root, hash, bytes)
}

fn put_object(root: &Path, hash: &str, bytes: &[u8]) -> Result<(), ContentStoreError> {
    let path = object_path(root, hash)?;
    if content_hash(bytes) != hash {
        return Err(ContentStoreError::Io(format!(
            "archive put for {hash}: the bytes do not hash to their key"
        )));
    }
    if verified_at(&path, hash) {
        return Ok(());
    }
    let fanout = path
        .parent()
        .expect("an object path has a fan-out directory");
    std::fs::create_dir_all(fanout).map_err(|e| io("creating", fanout, e))?;
    let tmp_dir = root.join(TMP_DIR);
    std::fs::create_dir_all(&tmp_dir).map_err(|e| io("creating", &tmp_dir, e))?;
    let tmp = tmp_dir.join(uuid::Uuid::new_v4().simple().to_string());
    let written = (|| {
        let mut file = std::fs::File::create(&tmp)?;
        file.write_all(bytes)?;
        file.sync_all()
    })();
    if let Err(error) = written {
        let _ = std::fs::remove_file(&tmp);
        return Err(io("writing", &tmp, error));
    }
    match std::fs::rename(&tmp, &path) {
        Ok(()) => {}
        // WHY: a concurrent put may already have installed this object; when the rename
        // fails and a verified object is in place, it holds the same bytes.
        Err(_) if verified_at(&path, hash) => {
            let _ = std::fs::remove_file(&tmp);
        }
        Err(error) => {
            let _ = std::fs::remove_file(&tmp);
            return Err(io("renaming into", &path, error));
        }
    }
    sync_dir(fanout);
    Ok(())
}

// WHY: std::fs cannot open a directory on Windows to sync it, so there the rename is
// left unsynced.
fn sync_dir(dir: &Path) {
    #[cfg(unix)]
    if let Ok(handle) = std::fs::File::open(dir) {
        let _ = handle.sync_all();
    }
    #[cfg(not(unix))]
    let _ = dir;
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Arc;

    fn store_in(dir: &tempfile::TempDir) -> FileContentStore {
        FileContentStore::open(dir.path().join("archive"))
    }

    #[tokio::test]
    async fn supply_from_installs_an_object_once_and_never_rewrites_one() {
        let dir = tempfile::tempdir().unwrap();
        let source = store_in(&dir);
        let bytes = b"a history pack".to_vec();
        let hash = content_hash(&bytes);
        source.put(&hash, &bytes).await.unwrap();
        let target = FileContentStore::open(dir.path().join("seed-archive"));

        let (first, size) = target.supply_from(&source, &hash).unwrap();
        assert!(matches!(first, Supplied::Cloned | Supplied::Copied));
        assert_eq!(size, bytes.len() as u64);
        assert_eq!(target.get(&hash).await.unwrap(), Some(bytes.clone()));
        let staged = std::fs::read_dir(target.root().join(TMP_DIR))
            .unwrap()
            .count();
        assert_eq!(staged, 0, "nothing is left in tmp");

        assert_eq!(
            target.supply_from(&source, &hash).unwrap().0,
            Supplied::Present
        );
        assert_eq!(
            source.supply_from(&source, &hash).unwrap().0,
            Supplied::Present
        );
        assert_eq!(source.get(&hash).await.unwrap(), Some(bytes));
    }

    #[tokio::test]
    async fn supply_from_refuses_a_missing_object_and_a_read_only_target() {
        let dir = tempfile::tempdir().unwrap();
        let source = store_in(&dir);
        let hash = content_hash(b"never archived");
        let target = FileContentStore::open(dir.path().join("seed-archive"));
        let missing = target.supply_from(&source, &hash).unwrap_err();
        assert!(missing.to_string().contains(&hash), "{missing}");
        assert!(!object_path(target.root(), &hash).unwrap().exists());

        let read_only = FileContentStore::open_read_only(target.root());
        assert!(read_only.supply_from(&source, &hash).is_err());
    }

    #[tokio::test]
    async fn round_trips_and_put_is_idempotent() {
        let dir = tempfile::tempdir().unwrap();
        let store = store_in(&dir);
        assert!(store.status().is_ok());
        assert!(dir.path().join("archive").join(ARCHIVE_MARKER).is_file());

        let hash = content_hash(b"hello");
        assert_eq!(store.get(&hash).await.unwrap(), None);
        store.put(&hash, b"hello").await.unwrap();
        store.put(&hash, b"hello").await.unwrap();
        assert_eq!(store.get(&hash).await.unwrap().unwrap(), b"hello");
        let object = dir
            .path()
            .join("archive/objects")
            .join(&hash[..2])
            .join(&hash);
        assert!(object.is_file());
    }

    #[tokio::test]
    async fn a_put_whose_bytes_do_not_hash_to_the_key_is_refused() {
        let dir = tempfile::tempdir().unwrap();
        let store = store_in(&dir);
        let error = store.put(&content_hash(b"one"), b"two").await.unwrap_err();
        assert!(matches!(error, ContentStoreError::Io(_)), "{error}");
        let traversal = store.get("../../etc/passwd").await.unwrap_err();
        assert!(matches!(traversal, ContentStoreError::Io(_)));
    }

    #[tokio::test]
    async fn a_corrupted_object_reads_as_absent() {
        let dir = tempfile::tempdir().unwrap();
        let store = store_in(&dir);
        let hash = content_hash(b"payload");
        store.put(&hash, b"payload").await.unwrap();
        let object = object_path(store.root(), &hash).unwrap();
        std::fs::write(&object, b"tampered").unwrap();
        assert_eq!(store.get(&hash).await.unwrap(), None);
        assert_eq!(store.get(&hash).await.unwrap(), None);
        store.put(&hash, b"payload").await.unwrap();
        assert_eq!(store.get(&hash).await.unwrap().unwrap(), b"payload");
    }

    #[tokio::test]
    async fn a_root_without_its_marker_is_offline_for_get_and_put() {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path().join("archive");
        std::fs::create_dir(&root).unwrap();
        let store = FileContentStore::open(&root);
        let hash = content_hash(b"x");
        let offline = ContentStoreError::Offline { path: root.clone() };
        assert_eq!(store.status().unwrap_err(), offline);
        assert_eq!(store.get(&hash).await.unwrap_err(), offline);
        assert_eq!(store.put(&hash, b"x").await.unwrap_err(), offline);
        assert!(
            !root.join(ARCHIVE_MARKER).exists(),
            "an existing root is never adopted"
        );
    }

    #[tokio::test]
    async fn a_root_whose_parent_is_gone_is_offline_and_never_created() {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path().join("unmounted-volume").join("archive");
        let store = FileContentStore::open(&root);
        let hash = content_hash(b"x");
        assert!(matches!(
            store.get(&hash).await,
            Err(ContentStoreError::Offline { .. })
        ));
        assert!(matches!(
            store.put(&hash, b"x").await,
            Err(ContentStoreError::Offline { .. })
        ));
        assert!(!root.exists());
        assert!(!dir.path().join("unmounted-volume").exists());
    }

    #[tokio::test]
    async fn open_existing_never_creates_a_root() {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path().join("archive");
        let store = FileContentStore::open_existing(&root);
        assert!(matches!(
            store.status(),
            Err(ContentStoreError::Offline { .. })
        ));
        assert!(!root.exists());
    }

    #[tokio::test]
    async fn a_root_removed_while_open_stays_offline() {
        let dir = tempfile::tempdir().unwrap();
        let store = store_in(&dir);
        let hash = content_hash(b"kept");
        store.put(&hash, b"kept").await.unwrap();
        std::fs::rename(store.root(), dir.path().join("moved")).unwrap();
        assert!(matches!(
            store.get(&hash).await,
            Err(ContentStoreError::Offline { .. })
        ));
        assert!(!store.root().exists(), "not recreated empty");
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn concurrent_puts_of_one_hash_all_succeed() {
        let dir = tempfile::tempdir().unwrap();
        let store = Arc::new(store_in(&dir));
        let bytes = vec![7u8; 256 * 1024];
        let hash = content_hash(&bytes);
        let puts = (0..16).map(|_| {
            let store = store.clone();
            let bytes = bytes.clone();
            let hash = hash.clone();
            tokio::spawn(async move { store.put(&hash, &bytes).await })
        });
        for put in puts.collect::<Vec<_>>() {
            put.await.unwrap().unwrap();
        }
        assert_eq!(store.get(&hash).await.unwrap().unwrap(), bytes);
        let leftovers = std::fs::read_dir(store.root().join(TMP_DIR))
            .unwrap()
            .count();
        assert_eq!(leftovers, 0);
    }

    #[tokio::test]
    async fn a_stray_tmp_file_is_ignored_then_cleaned_at_open() {
        let dir = tempfile::tempdir().unwrap();
        let store = store_in(&dir);
        let stray = store.root().join(TMP_DIR).join("crashed-write");
        std::fs::write(&stray, b"half").unwrap();
        let hash = content_hash(b"half");
        assert_eq!(store.get(&hash).await.unwrap(), None);
        drop(store);
        let reopened = store_in(&dir);
        assert!(!stray.exists());
        assert!(reopened.status().is_ok());
    }

    #[tokio::test]
    async fn a_read_only_store_reads_and_never_writes_or_sweeps() {
        let dir = tempfile::tempdir().unwrap();
        let owner = store_in(&dir);
        let hash = content_hash(b"packed");
        owner.put(&hash, b"packed").await.unwrap();
        let in_flight = owner.root().join(TMP_DIR).join("owner-writing");
        std::fs::write(&in_flight, b"half").unwrap();

        let reader = FileContentStore::open_read_only(owner.root());
        assert!(
            in_flight.exists(),
            "the owner's in-flight write is left alone"
        );
        assert_eq!(reader.get(&hash).await.unwrap().unwrap(), b"packed");
        let other = content_hash(b"other");
        assert!(matches!(
            reader.put(&other, b"other").await,
            Err(ContentStoreError::Io(_))
        ));
        assert_eq!(owner.get(&other).await.unwrap(), None);

        let absent = FileContentStore::open_read_only(dir.path().join("none"));
        assert!(absent.status().is_err());
        assert!(!dir.path().join("none").exists());
    }
}

pub const CACHE_MARKER: &str = "CAIRN-CONTENT-CACHE";
const CACHE_FORMAT: &[u8] = b"cairn disposable content cache\nformat 1\n";
const CACHE_LOCK: &str = "cache.lock";

pub struct CacheEntry {
    pub hash: String,
    pub bytes: u64,
    pub modified: std::time::SystemTime,
}

pub struct CacheContentStore {
    root: PathBuf,
    // WHY: dropping this releases the lock, so a caller keeps the store until the blocking
    // work it spawned finishes, even when cancelled.
    _lock: std::fs::File,
}

fn cache_error() -> ContentStoreError {
    ContentStoreError::Io("content cache unavailable or unsafe".into())
}

fn no_links(path: &Path) -> Result<(), ContentStoreError> {
    for ancestor in path.ancestors() {
        if std::fs::symlink_metadata(ancestor)
            .map_err(|_| cache_error())?
            .file_type()
            .is_symlink()
        {
            return Err(cache_error());
        }
    }
    Ok(())
}

fn regular(path: &Path) -> Result<std::fs::Metadata, ContentStoreError> {
    let meta = std::fs::symlink_metadata(path).map_err(|_| cache_error())?;
    if !meta.is_file() || meta.file_type().is_symlink() {
        return Err(cache_error());
    }
    Ok(meta)
}

impl CacheContentStore {
    pub fn open(root: PathBuf) -> Result<Self, ContentStoreError> {
        let root = if root.is_absolute() {
            root
        } else {
            std::env::current_dir()
                .map_err(|_| cache_error())?
                .join(root)
        };
        no_links(root.parent().ok_or_else(cache_error)?)?;
        if root.symlink_metadata().is_err() {
            let staging = root
                .parent()
                .ok_or_else(cache_error)?
                .join(format!(".cache-{}", uuid::Uuid::new_v4().simple()));
            std::fs::create_dir(&staging).map_err(|_| cache_error())?;
            let created = (|| -> std::io::Result<()> {
                std::fs::create_dir(staging.join(OBJECTS_DIR))?;
                std::fs::create_dir(staging.join(TMP_DIR))?;
                std::fs::write(staging.join(CACHE_MARKER), CACHE_FORMAT)?;
                std::fs::File::create(staging.join(CACHE_LOCK))?;
                std::fs::rename(&staging, &root)
            })();
            if created.is_err() {
                let _ = std::fs::remove_dir_all(staging);
            }
        }
        no_links(&root)?;
        if root.join(ARCHIVE_MARKER).symlink_metadata().is_ok() {
            return Err(cache_error());
        }
        regular(&root.join(CACHE_MARKER))?;
        if std::fs::read(root.join(CACHE_MARKER)).map_err(|_| cache_error())? != CACHE_FORMAT {
            return Err(cache_error());
        }
        regular(&root.join(CACHE_LOCK))?;
        let lock = std::fs::OpenOptions::new()
            .read(true)
            .write(true)
            .open(root.join(CACHE_LOCK))
            .map_err(|_| cache_error())?;
        if !cairn_common::kernel_lock::try_lock_exclusive(&lock).map_err(|_| cache_error())? {
            return Err(cache_error());
        }
        let store = Self { root, _lock: lock };
        store.validate()?;
        // WHY: tmp/ can hold another opener's in-flight writes, so it is swept only under the
        // lock.
        for entry in std::fs::read_dir(store.root.join(TMP_DIR)).map_err(|_| cache_error())? {
            let entry = entry.map_err(|_| cache_error())?;
            if entry.file_type().map_err(|_| cache_error())?.is_file() {
                let _ = std::fs::remove_file(entry.path());
            }
        }
        Ok(store)
    }

    fn validate(&self) -> Result<(), ContentStoreError> {
        no_links(&self.root)?;
        regular(&self.root.join(CACHE_MARKER))?;
        if std::fs::read(self.root.join(CACHE_MARKER)).map_err(|_| cache_error())? != CACHE_FORMAT {
            return Err(cache_error());
        }
        for dir in [OBJECTS_DIR, TMP_DIR] {
            let path = self.root.join(dir);
            no_links(&path)?;
            if !path.is_dir() {
                return Err(cache_error());
            }
        }
        Ok(())
    }

    fn path(&self, hash: &str) -> Result<PathBuf, ContentStoreError> {
        self.validate()?;
        if hash.len() != 64 {
            return Err(cache_error());
        }
        let path = object_path(&self.root, hash)?;
        let parent = path.parent().ok_or_else(cache_error)?;
        if parent.symlink_metadata().is_ok() {
            no_links(parent)?;
        }
        if path.symlink_metadata().is_ok() {
            regular(&path)?;
        }
        Ok(path)
    }

    pub fn inventory(&self) -> Result<Vec<CacheEntry>, ContentStoreError> {
        self.validate()?;
        let mut entries = Vec::new();
        for fanout in std::fs::read_dir(self.root.join(OBJECTS_DIR)).map_err(|_| cache_error())? {
            let fanout = fanout.map_err(|_| cache_error())?;
            let name = fanout.file_name().to_string_lossy().into_owned();
            if name.len() != 2
                || !name
                    .bytes()
                    .all(|b| b.is_ascii_hexdigit() && !b.is_ascii_uppercase())
                || !fanout.file_type().map_err(|_| cache_error())?.is_dir()
            {
                continue;
            }
            for entry in std::fs::read_dir(fanout.path()).map_err(|_| cache_error())? {
                let entry = entry.map_err(|_| cache_error())?;
                let hash = entry.file_name().to_string_lossy().into_owned();
                if hash.len() != 64
                    || !hash.starts_with(&name)
                    || !hash
                        .bytes()
                        .all(|b| b.is_ascii_hexdigit() && !b.is_ascii_uppercase())
                    || !entry.file_type().map_err(|_| cache_error())?.is_file()
                {
                    continue;
                }
                let meta = regular(&entry.path())?;
                entries.push(CacheEntry {
                    hash,
                    bytes: meta.len(),
                    modified: meta.modified().map_err(|_| cache_error())?,
                });
            }
        }
        Ok(entries)
    }

    pub fn get(&self, hash: &str) -> Result<Option<Vec<u8>>, ContentStoreError> {
        self.path(hash)?;
        match get_object(&self.root, hash)? {
            Read::Verified(bytes) => Ok(Some(bytes)),
            Read::Absent | Read::Corrupt => Ok(None),
        }
    }

    pub fn put(&self, hash: &str, bytes: &[u8]) -> Result<(), ContentStoreError> {
        self.path(hash)?;
        put_object(&self.root, hash, bytes)
    }

    pub fn touch(&self, hash: &str) -> Result<(), ContentStoreError> {
        let path = self.path(hash)?;
        regular(&path)?;
        std::fs::OpenOptions::new()
            .write(true)
            .open(path)
            .and_then(|file| {
                file.set_times(std::fs::FileTimes::new().set_modified(std::time::SystemTime::now()))
            })
            .map_err(|_| cache_error())
    }

    pub fn remove(&self, hash: &str) -> Result<(), ContentStoreError> {
        let path = self.path(hash)?;
        match path.symlink_metadata() {
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(()),
            Ok(_) => {
                regular(&path)?;
                std::fs::remove_file(path).map_err(|_| cache_error())
            }
            Err(_) => Err(cache_error()),
        }
    }
}

#[cfg(test)]
mod cache_tests {
    use super::*;

    #[test]
    fn capability_inventory_lock_and_foreign_file_boundary() {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path().canonicalize().unwrap().join("cache");
        let cache = CacheContentStore::open(root.clone()).unwrap();
        assert!(CacheContentStore::open(root.clone()).is_err());
        assert!(FileContentStore::open_existing(root.clone())
            .status()
            .is_err());
        let hash = content_hash(b"payload");
        cache.put(&hash, b"payload").unwrap();
        let fanout = object_path(&root, &hash)
            .unwrap()
            .parent()
            .unwrap()
            .to_path_buf();
        std::fs::write(fanout.join("foreign"), b"keep").unwrap();
        std::fs::create_dir_all(root.join("objects/00")).unwrap();
        std::fs::write(root.join("objects/00").join(&hash), b"keep").unwrap();
        let entries = cache.inventory().unwrap();
        assert_eq!(entries.len(), 1);
        assert_eq!(entries[0].bytes, 7);
        cache.touch(&hash).unwrap();
        cache.remove(&hash).unwrap();
        assert!(cache.inventory().unwrap().is_empty());
        assert!(fanout.join("foreign").exists());
        assert!(root.join("objects/00").join(&hash).exists());
        assert!(cache.remove("foreign").is_err());
        drop(cache);
        assert!(CacheContentStore::open(root).is_ok());
    }

    #[cfg(unix)]
    #[test]
    fn refuses_links_without_touching_their_targets() {
        use std::os::unix::fs::symlink;
        let dir = tempfile::tempdir().unwrap();
        let parent = dir.path().canonicalize().unwrap();
        let root = parent.join("cache");
        let cache = CacheContentStore::open(root.clone()).unwrap();
        symlink(&root, parent.join("alias")).unwrap();
        assert!(CacheContentStore::open(parent.join("alias")).is_err());
        let hash = content_hash(b"outside");
        let outside = parent.join("outside");
        std::fs::write(&outside, b"outside").unwrap();
        let object = object_path(&root, &hash).unwrap();
        std::fs::create_dir_all(object.parent().unwrap()).unwrap();
        symlink(&outside, &object).unwrap();
        assert!(cache.get(&hash).is_err());
        assert!(cache.put(&hash, b"outside").is_err());
        assert!(cache.remove(&hash).is_err());
        assert!(cache.inventory().unwrap().is_empty());
        let hash2 = content_hash(b"other");
        assert_ne!(hash2[..2], hash[..2]);
        symlink(&parent, root.join("objects").join(&hash2[..2])).unwrap();
        assert!(cache.put(&hash2, b"other").is_err());
        drop(cache);
        std::fs::rename(root.join("tmp"), root.join("original-tmp")).unwrap();
        symlink(&parent, root.join("tmp")).unwrap();
        assert!(CacheContentStore::open(root).is_err());
        assert_eq!(std::fs::read(outside).unwrap(), b"outside");
    }
}
