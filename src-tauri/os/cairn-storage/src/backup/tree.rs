//! A content-addressed file tree in object storage, uploaded incrementally.
//!
//! Under one root (a jj-store backup's `backups/jj/<instance>/<project>/`):
//!
//! ```text
//! blobs/sha256/<ab>/<sha256>             a large file, raw
//! segments/sha256/<ab>/<sha256>.tar.zst  small files bundled, named by the
//!                                        SHA-256 of the compressed object;
//!                                        each member is named by its own
//!                                        content's SHA-256
//! snapshots/<id>/...                     what one snapshot adds (its index,
//!                                        mutable state and manifest)
//! ```
//!
//! Large files live under `blobs/sha256/`, so the backend itself verifies
//! their hash on upload (a file that changed after it was hashed aborts the
//! upload) and on every complete read.
//!
//! An [`Index`] maps each path to its size, modification time, content hash
//! and [`Location`]. A pass given the previous index reuses every entry whose
//! size and nanosecond mtime are unchanged without reading the file, hashes
//! the rest, and uploads only content no earlier entry already stores: an
//! unchanged tree costs no reads and no PUTs. Content is identified by its
//! hash, so a file whose bytes are already stored under another path, or that
//! a failed earlier pass already uploaded, costs a HEAD at most.
//!
//! A file that vanishes or changes size between its listing and its read
//! fails the pass with [`BackupError::SourceChanged`] and no index; the caller
//! decides whether to list again.

use std::collections::{BTreeMap, BTreeSet};
use std::io::{self, Read, Write};
use std::path::{Path, PathBuf};

use bytes::Bytes;
use chrono::{DateTime, Utc};
use futures_util::StreamExt;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use tokio::sync::{mpsc, watch};

use super::pipeline::{self, Expected, HashingWriter, ZSTD_LEVEL};
use super::retention::ORPHAN_GRACE;
use super::BackupError;
use crate::backend::{BlobBackend, StorageError};

/// The keys of one tree root.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TreeKeys {
    root: String,
}

impl TreeKeys {
    /// `root` must be a complete key prefix ending in `/`.
    pub fn new(root: impl Into<String>) -> Self {
        let root = root.into();
        assert!(root.ends_with('/'), "a tree root ends in '/'");
        Self { root }
    }

    pub fn root(&self) -> &str {
        &self.root
    }

    pub fn blob(&self, sha256: &str) -> String {
        format!("{}blobs/sha256/{}/{sha256}", self.root, &sha256[..2])
    }

    pub fn segment(&self, sha256: &str) -> String {
        format!(
            "{}segments/sha256/{}/{sha256}.tar.zst",
            self.root,
            &sha256[..2]
        )
    }

    pub fn snapshots(&self) -> String {
        format!("{}snapshots/", self.root)
    }

    pub fn snapshot(&self, id: &str) -> String {
        format!("{}snapshots/{id}/", self.root)
    }
}

/// Where a file's bytes are stored.
#[derive(Debug, Clone, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum Location {
    Blob {
        key: String,
    },
    /// A member of a segment, named by the file's own SHA-256.
    Segment {
        key: String,
        sha256_compressed: String,
    },
}

impl Location {
    pub fn key(&self) -> &str {
        match self {
            Self::Blob { key } | Self::Segment { key, .. } => key,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct IndexEntry {
    pub size: u64,
    pub mtime_ns: i64,
    pub sha256: String,
    pub location: Location,
}

/// Every path of a tree snapshot and where its bytes are.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct Index {
    pub entries: BTreeMap<String, IndexEntry>,
}

impl Index {
    /// The stored form: zstd-compressed JSON.
    pub fn to_bytes(&self) -> Result<Vec<u8>, BackupError> {
        let json = serde_json::to_vec(self).map_err(|error| BackupError::Io(error.to_string()))?;
        Ok(zstd::encode_all(json.as_slice(), ZSTD_LEVEL)?)
    }

    pub fn from_bytes(bytes: &[u8]) -> Result<Self, BackupError> {
        let json = zstd::decode_all(bytes)?;
        serde_json::from_slice(&json)
            .map_err(|error| BackupError::Integrity(format!("unreadable index: {error}")))
    }

    /// Every object key this index's files live in.
    pub fn referenced_keys(&self) -> BTreeSet<String> {
        self.entries
            .values()
            .map(|entry| entry.location.key().to_string())
            .collect()
    }
}

/// A file to back up, as listed.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ListedFile {
    /// Relative, `/`-separated.
    pub path: String,
    pub abs: PathBuf,
    pub size: u64,
    pub mtime_ns: i64,
}

#[derive(Debug, Clone, Copy)]
pub struct TreeOptions {
    /// Files at least this large are stored raw.
    pub large_threshold: u64,
    /// A segment closes once its members reach this many bytes.
    pub segment_target: u64,
    /// Large files hashed at once.
    pub hash_threads: usize,
}

impl Default for TreeOptions {
    fn default() -> Self {
        Self {
            large_threshold: 8 * 1024 * 1024,
            segment_target: 64 * 1024 * 1024,
            hash_threads: 2,
        }
    }
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct TreeReport {
    pub index: Index,
    /// Files whose content this pass uploaded.
    pub new_files: u64,
    /// Bytes this pass uploaded for them (segments counted compressed).
    pub new_bytes_uploaded: u64,
}

/// A file's modification time in nanoseconds since the epoch.
pub fn mtime_ns(metadata: &std::fs::Metadata) -> i64 {
    metadata
        .modified()
        .ok()
        .and_then(|time| time.duration_since(std::time::UNIX_EPOCH).ok())
        .map_or(0, |since| since.as_nanos() as i64)
}

fn changed(file: &ListedFile, why: &str) -> BackupError {
    BackupError::SourceChanged(format!("{} {why}", file.path))
}

/// The file still has the size and mtime it was listed with.
fn still_listed(file: &ListedFile) -> Result<(), BackupError> {
    let metadata = std::fs::metadata(&file.abs).map_err(|_| changed(file, "vanished"))?;
    if metadata.len() != file.size || mtime_ns(&metadata) != file.mtime_ns {
        return Err(changed(file, "changed after it was listed"));
    }
    Ok(())
}

fn cancelled(cancel: &Option<watch::Receiver<bool>>) -> bool {
    cancel.as_ref().is_some_and(|cancel| *cancel.borrow())
}

fn hash_file(file: &ListedFile) -> Result<String, BackupError> {
    still_listed(file)?;
    let mut input = std::fs::File::open(&file.abs).map_err(|_| changed(file, "vanished"))?;
    let mut digest = Sha256::new();
    let mut buffer = vec![0u8; 1024 * 1024];
    let mut read_total = 0u64;
    loop {
        let read = input.read(&mut buffer)?;
        if read == 0 {
            break;
        }
        digest.update(&buffer[..read]);
        read_total += read as u64;
    }
    if read_total != file.size {
        return Err(changed(file, "changed size while it was read"));
    }
    still_listed(file)?;
    Ok(format!("{:x}", digest.finalize()))
}

/// Stream a file of known length to `key`.
async fn upload_file(
    backend: &dyn BlobBackend,
    key: &str,
    path: PathBuf,
    size: u64,
) -> Result<(), BackupError> {
    let (tx, rx) = mpsc::channel::<Result<Bytes, StorageError>>(pipeline::CHANNEL_CHUNKS);
    let reader = tokio::task::spawn_blocking(move || -> io::Result<()> {
        let run = || -> io::Result<()> {
            let mut input = std::fs::File::open(&path)?;
            loop {
                let mut buffer = vec![0u8; 1024 * 1024];
                let read = input.read(&mut buffer)?;
                if read == 0 {
                    return Ok(());
                }
                buffer.truncate(read);
                if tx.blocking_send(Ok(Bytes::from(buffer))).is_err() {
                    return Err(io::Error::new(io::ErrorKind::BrokenPipe, "upload stopped"));
                }
            }
        };
        let result = run();
        if result.is_err() {
            let _ = tx.blocking_send(Err(StorageError::InputStream));
        }
        result
    });
    let stream = Box::pin(futures_util::stream::unfold(rx, |mut rx| async move {
        rx.recv().await.map(|item| (item, rx))
    }));
    let put = backend.put_stream(key, stream, Some(size)).await;
    let read = reader
        .await
        .map_err(|panic| BackupError::Io(format!("file reader panicked: {panic}")))?;
    match (put, read) {
        (Ok(()), Ok(())) => Ok(()),
        // A blob key's hash or a declared length that no longer matches
        // means the file changed after it was hashed.
        (Err(StorageError::Integrity), _)
        | (Err(StorageError::InvalidInput("declared length")), _) => Err(
            BackupError::SourceChanged(format!("{key} changed while it was uploaded")),
        ),
        (Err(error), _) => Err(error.into()),
        (Ok(()), Err(error)) => Err(error.into()),
    }
}

/// Upload `key` from `path` unless the backend already holds it. Returns
/// whether it was uploaded.
async fn put_absent(
    backend: &dyn BlobBackend,
    key: &str,
    path: PathBuf,
    size: u64,
) -> Result<bool, BackupError> {
    if backend.head(key).await?.is_some() {
        return Ok(false);
    }
    upload_file(backend, key, path, size).await?;
    Ok(true)
}

/// A closed segment waiting to be uploaded.
struct SegmentFile {
    path: PathBuf,
    sha256_compressed: String,
    compressed_bytes: u64,
    members: u64,
}

/// Small files hashed and placed: each path's hash, and the segments that
/// hold the content no earlier entry stored.
struct SmallPass {
    placed: Vec<(ListedFile, String, Option<usize>)>,
    segments: Vec<SegmentFile>,
}

struct OpenSegment {
    builder: tar::Builder<zstd::Encoder<'static, HashingWriter<std::fs::File>>>,
    path: PathBuf,
    bytes: u64,
    members: u64,
}

impl OpenSegment {
    fn create(staging: &Path, number: usize) -> io::Result<Self> {
        let path = staging.join(format!("segment-{number}.tar.zst"));
        let file = std::fs::OpenOptions::new()
            .write(true)
            .create_new(true)
            .open(&path)?;
        let encoder = zstd::Encoder::new(HashingWriter::new(file), ZSTD_LEVEL)?;
        let mut builder = tar::Builder::new(encoder);
        builder.mode(tar::HeaderMode::Deterministic);
        Ok(Self {
            builder,
            path,
            bytes: 0,
            members: 0,
        })
    }

    fn append(&mut self, sha256: &str, content: &[u8]) -> io::Result<()> {
        let mut header = tar::Header::new_gnu();
        header.set_size(content.len() as u64);
        header.set_mode(0o644);
        header.set_entry_type(tar::EntryType::Regular);
        header.set_cksum();
        self.builder.append_data(&mut header, sha256, content)?;
        self.bytes += content.len() as u64;
        self.members += 1;
        Ok(())
    }

    fn close(self) -> io::Result<SegmentFile> {
        let encoder = self.builder.into_inner()?;
        let writer = encoder.finish()?;
        let (file, sha256_compressed, compressed_bytes) = writer.finish();
        file.sync_all()?;
        Ok(SegmentFile {
            path: self.path,
            sha256_compressed,
            compressed_bytes,
            members: self.members,
        })
    }
}

fn small_pass(
    files: Vec<ListedFile>,
    known: &BTreeSet<String>,
    staging: &Path,
    options: TreeOptions,
    cancel: &Option<watch::Receiver<bool>>,
) -> Result<SmallPass, BackupError> {
    let mut placed = Vec::with_capacity(files.len());
    let mut segments = Vec::new();
    let mut open: Option<OpenSegment> = None;
    // Content placed in this pass, and the segment it went to.
    let mut fresh: BTreeMap<String, usize> = BTreeMap::new();
    for file in files {
        if cancelled(cancel) {
            return Err(BackupError::Interrupted);
        }
        still_listed(&file)?;
        let content = std::fs::read(&file.abs).map_err(|_| changed(&file, "vanished"))?;
        if content.len() as u64 != file.size {
            return Err(changed(&file, "changed size while it was read"));
        }
        let sha256 = super::sha256_hex(&content);
        if known.contains(&sha256) {
            placed.push((file, sha256, None));
            continue;
        }
        if let Some(&segment) = fresh.get(&sha256) {
            placed.push((file, sha256, Some(segment)));
            continue;
        }
        let segment = match open.as_mut() {
            Some(segment) => segment,
            None => open.insert(OpenSegment::create(staging, segments.len())?),
        };
        segment.append(&sha256, &content)?;
        let number = segments.len();
        fresh.insert(sha256.clone(), number);
        placed.push((file, sha256, Some(number)));
        if segment.bytes >= options.segment_target {
            segments.push(open.take().expect("open above").close()?);
        }
    }
    if let Some(segment) = open.take() {
        segments.push(segment.close()?);
    }
    Ok(SmallPass { placed, segments })
}

/// Upload `files` against `previous`, staging segments in `staging` (which
/// must exist and is left empty). See the module docs.
pub async fn upload_tree(
    backend: &dyn BlobBackend,
    keys: &TreeKeys,
    files: Vec<ListedFile>,
    previous: Option<&Index>,
    staging: &Path,
    options: TreeOptions,
    cancel: Option<watch::Receiver<bool>>,
) -> Result<TreeReport, BackupError> {
    let mut report = TreeReport::default();
    // Content any earlier entry stores, and where.
    let mut stored: BTreeMap<String, Location> = BTreeMap::new();
    if let Some(previous) = previous {
        for entry in previous.entries.values() {
            stored
                .entry(entry.sha256.clone())
                .or_insert_with(|| entry.location.clone());
        }
    }

    let mut large = Vec::new();
    let mut small = Vec::new();
    for file in files {
        let unchanged = previous
            .and_then(|previous| previous.entries.get(&file.path))
            .filter(|entry| entry.size == file.size && entry.mtime_ns == file.mtime_ns);
        if let Some(entry) = unchanged {
            report
                .index
                .entries
                .insert(file.path.clone(), entry.clone());
        } else if file.size >= options.large_threshold {
            large.push(file);
        } else {
            small.push(file);
        }
    }

    // Large files: hashed two at a time off the runtime, then stored raw
    // unless their content is already stored.
    let hashed: Vec<Result<(ListedFile, String), BackupError>> =
        futures_util::stream::iter(large.into_iter().map(|file| async move {
            tokio::task::spawn_blocking(move || hash_file(&file).map(|sha| (file, sha)))
                .await
                .map_err(|panic| BackupError::Io(format!("hashing panicked: {panic}")))?
        }))
        .buffer_unordered(options.hash_threads.max(1))
        .collect()
        .await;
    for result in hashed {
        if cancelled(&cancel) {
            return Err(BackupError::Interrupted);
        }
        let (file, sha256) = result?;
        let location = match stored.get(&sha256) {
            Some(location) => location.clone(),
            None => {
                let key = keys.blob(&sha256);
                if put_absent(backend, &key, file.abs.clone(), file.size).await? {
                    report.new_files += 1;
                    report.new_bytes_uploaded += file.size;
                }
                let location = Location::Blob { key };
                stored.insert(sha256.clone(), location.clone());
                location
            }
        };
        report.index.entries.insert(
            file.path.clone(),
            IndexEntry {
                size: file.size,
                mtime_ns: file.mtime_ns,
                sha256,
                location,
            },
        );
    }

    // Small files: bundled into segments in one blocking pass.
    let known: BTreeSet<String> = stored.keys().cloned().collect();
    let staging_dir = staging.to_path_buf();
    let pass_cancel = cancel.clone();
    let pass = tokio::task::spawn_blocking(move || {
        small_pass(small, &known, &staging_dir, options, &pass_cancel)
    })
    .await
    .map_err(|panic| BackupError::Io(format!("segmenting panicked: {panic}")))?;
    let pass = match pass {
        Ok(pass) => pass,
        Err(error) => {
            clear_segments(staging);
            return Err(error);
        }
    };
    let mut segment_locations = Vec::with_capacity(pass.segments.len());
    let uploaded = async {
        for segment in &pass.segments {
            if cancelled(&cancel) {
                return Err(BackupError::Interrupted);
            }
            let key = keys.segment(&segment.sha256_compressed);
            if put_absent(
                backend,
                &key,
                segment.path.clone(),
                segment.compressed_bytes,
            )
            .await?
            {
                report.new_files += segment.members;
                report.new_bytes_uploaded += segment.compressed_bytes;
            }
            let _ = std::fs::remove_file(&segment.path);
            segment_locations.push(Location::Segment {
                key,
                sha256_compressed: segment.sha256_compressed.clone(),
            });
        }
        Ok::<(), BackupError>(())
    }
    .await;
    clear_segments(staging);
    uploaded?;
    for (file, sha256, segment) in pass.placed {
        let location = match segment {
            Some(number) => segment_locations[number].clone(),
            None => stored[&sha256].clone(),
        };
        report.index.entries.insert(
            file.path,
            IndexEntry {
                size: file.size,
                mtime_ns: file.mtime_ns,
                sha256,
                location,
            },
        );
    }
    Ok(report)
}

fn clear_segments(staging: &Path) {
    for entry in std::fs::read_dir(staging).into_iter().flatten().flatten() {
        let name = entry.file_name();
        let name = name.to_string_lossy();
        if name.starts_with("segment-") && name.ends_with(".tar.zst") {
            let _ = std::fs::remove_file(entry.path());
        }
    }
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct RestoreReport {
    pub files: u64,
    pub bytes: u64,
}

fn write_verified(target: &Path, content: &[u8], sha256: &str) -> Result<(), BackupError> {
    if super::sha256_hex(content) != sha256 {
        return Err(BackupError::Integrity(format!(
            "{} restored with a different SHA-256 than its index records",
            target.display()
        )));
    }
    if let Some(parent) = target.parent() {
        std::fs::create_dir_all(parent)?;
    }
    let mut file = std::fs::OpenOptions::new()
        .write(true)
        .create_new(true)
        .open(target)?;
    file.write_all(content)?;
    file.sync_all()?;
    Ok(())
}

/// Lay out every file of `index` under `into`, verifying each against the
/// hash its entry records. The caller removes `into` on failure.
pub async fn restore_tree(
    backend: &dyn BlobBackend,
    index: &Index,
    into: &Path,
) -> Result<RestoreReport, BackupError> {
    let mut report = RestoreReport::default();
    let mut blobs: BTreeMap<String, Vec<(PathBuf, String)>> = BTreeMap::new();
    let mut segments: BTreeMap<(String, String), BTreeMap<String, Vec<PathBuf>>> = BTreeMap::new();
    for (path, entry) in &index.entries {
        let target = into.join(pipeline::safe_relative(Path::new(path))?);
        report.files += 1;
        report.bytes += entry.size;
        match &entry.location {
            Location::Blob { key } => blobs
                .entry(key.clone())
                .or_default()
                .push((target, entry.sha256.clone())),
            Location::Segment {
                key,
                sha256_compressed,
            } => segments
                .entry((key.clone(), sha256_compressed.clone()))
                .or_default()
                .entry(entry.sha256.clone())
                .or_default()
                .push(target),
        }
    }

    for (key, targets) in blobs {
        let mut stream = backend
            .get_stream(&key)
            .await?
            .ok_or_else(|| BackupError::Missing(key.clone()))?;
        let (first, sha256) = &targets[0];
        if let Some(parent) = first.parent() {
            std::fs::create_dir_all(parent)?;
        }
        let mut file = std::fs::OpenOptions::new()
            .write(true)
            .create_new(true)
            .open(first)?;
        let mut digest = Sha256::new();
        while let Some(chunk) = stream.next().await {
            let chunk = chunk.map_err(|error| match error {
                StorageError::Integrity => BackupError::Integrity(format!("{key} failed its hash")),
                other => other.into(),
            })?;
            digest.update(&chunk);
            file.write_all(&chunk)?;
        }
        file.sync_all()?;
        if format!("{:x}", digest.finalize()) != *sha256 {
            return Err(BackupError::Integrity(format!("{key} failed its hash")));
        }
        for (other, _) in &targets[1..] {
            if let Some(parent) = other.parent() {
                std::fs::create_dir_all(parent)?;
            }
            std::fs::copy(first, other)?;
        }
    }

    for ((key, sha256_compressed), wanted) in segments {
        let expected = Expected {
            sha256_compressed: Some(sha256_compressed),
            sha256_uncompressed: None,
        };
        let (missing, _) = pipeline::download_decompressed(backend, &key, expected, move |input| {
            let mut wanted = wanted;
            let mut archive = tar::Archive::new(input);
            for entry in archive.entries()? {
                let mut entry = entry?;
                let member = entry.path()?.to_string_lossy().into_owned();
                let Some(targets) = wanted.remove(&member) else {
                    continue;
                };
                let mut content = Vec::with_capacity(entry.size() as usize);
                entry.read_to_end(&mut content)?;
                for target in targets {
                    write_verified(&target, &content, &member).map_err(|error| {
                        io::Error::new(io::ErrorKind::InvalidData, error.to_string())
                    })?;
                }
            }
            Ok(wanted.into_keys().collect::<Vec<_>>())
        })
        .await?;
        if let Some(member) = missing.first() {
            return Err(BackupError::Integrity(format!(
                "segment {key} lacks member {member} that the index names"
            )));
        }
    }
    Ok(report)
}

/// Delete every blob and segment under `keys` that no key in `referenced`
/// names and that is older than the orphan grace. Objects whose age the
/// backend does not report are kept. Returns how many were deleted.
pub async fn sweep_unreferenced(
    backend: &dyn BlobBackend,
    keys: &TreeKeys,
    referenced: &BTreeSet<String>,
    now: DateTime<Utc>,
) -> Result<u64, BackupError> {
    let mut deleted = 0;
    for prefix in ["blobs/", "segments/"] {
        let listed = super::list_all(backend, &format!("{}{prefix}", keys.root())).await?;
        for entry in listed {
            let old = entry
                .last_modified
                .is_some_and(|modified| now - modified > ORPHAN_GRACE);
            if old && !referenced.contains(&entry.key) {
                backend.delete(&entry.key).await?;
                deleted += 1;
            }
        }
    }
    Ok(deleted)
}
