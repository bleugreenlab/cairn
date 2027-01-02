use std::path::Path;

use cairn_common::home_retention::BUCKET_BLOBS_DIR;
use cairn_core_base::storage::content_store::ARCHIVE_MARKER;
use cairn_storage::backend::BlobBackend;
use cairn_storage::backup::tree::{self, Index, ListedFile};
use cairn_storage::file::FileBackend;
use cairn_storage::local_cas::{LocalCasBackend, INTERNAL};
use sha2::{Digest, Sha256};

pub(super) const ARCHIVE: &str = "archive";
pub(super) const BUCKETS: &str = BUCKET_BLOBS_DIR;
const OBJECTS: &str = "objects";
const BUCKET_KEYS: &str = "blobs/sha256/";

fn is_sha256(name: &str) -> bool {
    cairn_storage::keys::validate_hash(name).is_ok()
}

fn listed(path: String, abs: std::path::PathBuf) -> Result<ListedFile, String> {
    let metadata =
        std::fs::metadata(&abs).map_err(|error| format!("read {}: {error}", abs.display()))?;
    Ok(ListedFile {
        path,
        size: metadata.len(),
        mtime_ns: tree::mtime_ns(&metadata),
        abs,
    })
}

pub(super) fn archive_objects(root: &Path) -> Result<Vec<ListedFile>, String> {
    let read = |dir: &Path| -> Result<Vec<std::fs::DirEntry>, String> {
        match std::fs::read_dir(dir) {
            Ok(entries) => entries
                .collect::<Result<_, _>>()
                .map_err(|error| format!("list {}: {error}", dir.display())),
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(Vec::new()),
            Err(error) => Err(format!("list {}: {error}", dir.display())),
        }
    };
    let mut files = Vec::new();
    for fanout in read(&root.join(OBJECTS))? {
        if !fanout.path().is_dir() {
            continue;
        }
        let prefix = fanout.file_name().to_string_lossy().into_owned();
        for object in read(&fanout.path())? {
            let name = object.file_name().to_string_lossy().into_owned();
            if is_sha256(&name) {
                files.push(listed(
                    format!("{ARCHIVE}/{OBJECTS}/{prefix}/{name}"),
                    object.path(),
                )?);
            }
        }
    }
    Ok(files)
}

pub(super) fn archive_files(root: &Path) -> Result<Vec<ListedFile>, String> {
    if std::fs::symlink_metadata(root).is_err() {
        return Ok(Vec::new());
    }
    let mut files = vec![listed(
        format!("{ARCHIVE}/{ARCHIVE_MARKER}"),
        root.join(ARCHIVE_MARKER),
    )?];
    files.extend(archive_objects(root)?);
    Ok(files)
}

pub(super) async fn bucket_hashes(home: &Path) -> Result<Vec<String>, String> {
    let root = home.join(BUCKETS);
    if !root.is_dir() {
        return Ok(Vec::new());
    }
    let backend: Box<dyn BlobBackend> = if root.join(INTERNAL).is_dir() {
        Box::new(LocalCasBackend::new(root))
    } else {
        Box::new(FileBackend::new(root))
    };
    Ok(
        cairn_storage::backup::list_all(backend.as_ref(), BUCKET_KEYS)
            .await
            .map_err(|error| format!("list {BUCKETS}: {error}"))?
            .into_iter()
            .filter_map(|entry| {
                let name = entry.key.rsplit('/').next()?;
                is_sha256(name).then(|| name.to_string())
            })
            .collect(),
    )
}

pub(super) async fn bucket_files(home: &Path, staging: &Path) -> Result<Vec<ListedFile>, String> {
    let root = home.join(BUCKETS);
    if !root.is_dir() {
        return Ok(Vec::new());
    }
    let backend = LocalCasBackend::new(root.clone());
    let entries = cairn_storage::backup::list_all(&backend, BUCKET_KEYS)
        .await
        .map_err(|error| format!("list {BUCKETS}: {error}"))?;
    let mut files = Vec::with_capacity(entries.len());
    for entry in entries {
        if !entry.key.rsplit('/').next().is_some_and(is_sha256) {
            continue;
        }
        let loose = root.join(&entry.key);
        let abs = if loose.is_file() {
            loose
        } else {
            let bytes = backend
                .get_bytes(&entry.key)
                .await
                .map_err(|error| format!("read bucket blob {}: {error}", entry.key))?
                .ok_or_else(|| format!("bucket blob {} vanished", entry.key))?;
            let staged = staging.join(BUCKETS).join(&entry.key);
            let parent = staged.parent().expect("a blob key has a parent");
            std::fs::create_dir_all(parent)
                .and_then(|()| std::fs::write(&staged, &bytes))
                .map_err(|error| format!("stage {}: {error}", staged.display()))?;
            staged
        };
        files.push(listed(format!("{BUCKETS}/{}", entry.key), abs)?);
    }
    Ok(files)
}

pub(super) fn check_names(index: &Index) -> Result<(), String> {
    let marker = format!("{ARCHIVE}/{ARCHIVE_MARKER}");
    let damaged: Vec<&str> = index
        .entries
        .iter()
        .filter(|(path, entry)| {
            **path != marker && path.rsplit('/').next() != Some(entry.sha256.as_str())
        })
        .map(|(path, _)| path.as_str())
        .collect();
    if damaged.is_empty() {
        return Ok(());
    }
    Err(format!(
        "{} stored blobs do not hash to their names, the first being {}",
        damaged.len(),
        damaged[0]
    ))
}

pub(super) fn under(index: &Index, root: &str) -> Index {
    let prefix = format!("{root}/");
    Index {
        entries: index
            .entries
            .iter()
            .filter_map(|(path, entry)| {
                Some((path.strip_prefix(&prefix)?.to_string(), entry.clone()))
            })
            .collect(),
    }
}

pub(super) fn verify_files(root: &Path, index: &Index) -> Result<u64, String> {
    for (path, entry) in &index.entries {
        let file = root.join(path);
        let mut input = std::fs::File::open(&file)
            .map_err(|error| format!("open {}: {error}", file.display()))?;
        let mut digest = Sha256::new();
        std::io::copy(&mut input, &mut digest)
            .map_err(|error| format!("read {}: {error}", file.display()))?;
        if format!("{:x}", digest.finalize()) != entry.sha256 {
            return Err(format!("{} does not match its SHA-256", file.display()));
        }
    }
    Ok(index.entries.len() as u64)
}
