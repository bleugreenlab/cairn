//! The archive drain: moves the objects of the file archive a database used
//! before `storage.backend` was S3 into the bucket, unlinking each local file
//! only once the remote provably holds it.
//!
//! It runs only when the private database's store is a [`RemoteArchive`] with
//! a legacy root, first [`MIGRATE_FIRST_PASS_DELAY`] after boot, then every
//! [`MIGRATE_INTERVAL`] while work remains and every sweep interval once a walk
//! finds nothing left. [`MIGRATE_ENV`] stops it without a rebuild.
//!
//! # The walk
//!
//! Objects are visited in hash order: the two-hex fan-out directories sorted,
//! then the 64-hex files inside each sorted, so the cursor in
//! `archival_progress` (the last hash handled) is a plain `hash > cursor`
//! resume test. Anything else under the root (the marker, `tmp/`, a symlink, a
//! foreign name) is never opened, moved or deleted, only counted.
//!
//! # One object
//!
//! Hash the file (a file that does not hash to its name is corrupt: kept byte
//! for byte and reported), then HEAD its key. A remote object of the same
//! length is already there; otherwise stream the file up with `put_stream`,
//! which refuses to publish bytes that do not hash to the key, then HEAD again.
//! Only a matching HEAD after a successful put, or a matching HEAD before one,
//! unlinks the file. Only verifying writers put under a CAS key, so a matching
//! length on a content-addressed key is the proof; nothing is downloaded.
//!
//! A transport, authentication, signing, ambiguous or server failure halts the
//! pass with the cursor before the object, and nothing is unlinked. A corrupt,
//! failed or vanished object is passed over; the cursor resets when a walk
//! ends, so the next walk retries it. A crash at any point is safe: the cursor
//! has not moved past an object until its outcome is saved, and the next pass
//! re-checks the remote before unlinking.
//!
//! Each batch holds the archival permit, so a teardown waits at most one batch,
//! and every byte read from disk (the hash pass and the upload) goes through
//! one rate limit, which bounds disk, hashing and network load together.
use std::fmt;
use std::io::Read;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use bytes::Bytes;
use cairn_db::turso::params;
use cairn_storage::backend::{ByteStream, StorageError};
use futures_util::StreamExt;
use sha2::{Digest, Sha256};

use super::pacing::acquire_gate;
use super::progress;
use super::remote::RemoteArchive;
use crate::storage::content_store::ARCHIVE_MARKER;
use crate::storage::{LocalDb, RowExt};

/// The environment variable an operator sets to stop the drain without a
/// rebuild. Read once, when the archival maintenance loop is spawned; see
/// [`super::switch_enabled`] for the values that turn it off.
pub const MIGRATE_ENV: &str = "CAIRN_ARCHIVE_MIGRATE";

/// After the offload's first pass and before the pack pass's.
pub const MIGRATE_FIRST_PASS_DELAY: Duration = Duration::from_secs(20 * 60);

/// How often a pass runs while objects remain.
pub const MIGRATE_INTERVAL: Duration = Duration::from_secs(60 * 60);

/// How much one pass may do, and how fast.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct MigrateBudget {
    /// No new batch starts after this much of the pass.
    pub pass_time: Duration,
    /// Objects in flight at once within a batch.
    pub concurrency: usize,
    pub batch_objects: usize,
    /// Bytes per batch; a batch always takes at least one object.
    pub batch_bytes: u64,
    /// Every byte read from disk, hashing and uploading alike; 0 is unpaced.
    pub read_bytes_per_sec: u64,
    pub pause_between_batches: Duration,
    /// The read size, and so the upload stream's chunk size.
    pub chunk_bytes: usize,
    /// With [`Self::floor_bytes_per_sec`], how long one batch may hold the
    /// archival permit: this, plus the batch's bytes at the floor rate.
    pub batch_time: Duration,
    pub floor_bytes_per_sec: u64,
}

impl MigrateBudget {
    /// Concurrency matches the S3 backend's upload gate. At the read cap an
    /// object is read twice, so uploads run at about half of it.
    pub const PRODUCTION: Self = Self {
        pass_time: Duration::from_secs(30 * 60),
        concurrency: 2,
        batch_objects: 32,
        batch_bytes: 256 * 1024 * 1024,
        read_bytes_per_sec: 64 * 1024 * 1024,
        pause_between_batches: Duration::from_millis(250),
        chunk_bytes: 1024 * 1024,
        batch_time: Duration::from_secs(120),
        floor_bytes_per_sec: 8 * 1024 * 1024,
    };
}

/// Whether the drain should be spawned: there is a remote archive with a file
/// archive under it, and the operator has not switched the drain off.
pub fn should_spawn(archive: Option<&Arc<RemoteArchive>>, setting: Option<&str>) -> bool {
    archive.is_some_and(|archive| archive.legacy_root().is_some()) && super::switch_enabled(setting)
}

/// The drain's running totals, as stored in `archive_remote_migration`.
#[derive(Debug, Default, Clone, PartialEq, Eq, serde::Serialize)]
#[serde(rename_all = "camelCase")]
pub struct MigrationStatus {
    pub objects_migrated: i64,
    pub objects_already_remote: i64,
    pub bytes_uploaded: i64,
    pub bytes_freed: i64,
    /// The last completed walk's corrupt files.
    pub corrupt_objects: i64,
    /// The last completed walk's failed objects.
    pub failed_objects: i64,
    pub cycle_corrupt_objects: i64,
    pub cycle_failed_objects: i64,
    pub remaining_objects: Option<i64>,
    pub remaining_bytes: Option<i64>,
    pub last_pass_at: Option<i64>,
    pub last_halt: Option<String>,
    /// When a walk first ended with nothing left but corrupt files.
    pub completed_at: Option<i64>,
}

impl MigrationStatus {
    /// Whether any archived object has been moved to, or found in, the bucket.
    pub fn moved_any(&self) -> bool {
        self.objects_migrated + self.objects_already_remote > 0
    }
}

const STATUS_COLUMNS: &str = "objects_migrated, objects_already_remote, bytes_uploaded, \
     bytes_freed, corrupt_objects, failed_objects, cycle_corrupt_objects, cycle_failed_objects, \
     remaining_objects, remaining_bytes, last_pass_at, last_halt, completed_at";

/// The drain's stored totals, or `None` before its first pass.
pub async fn status(db: &LocalDb) -> Result<Option<MigrationStatus>, String> {
    db.query_opt(
        format!("SELECT {STATUS_COLUMNS} FROM archive_remote_migration WHERE id = 1"),
        (),
        |row| {
            Ok(MigrationStatus {
                objects_migrated: row.i64(0)?,
                objects_already_remote: row.i64(1)?,
                bytes_uploaded: row.i64(2)?,
                bytes_freed: row.i64(3)?,
                corrupt_objects: row.i64(4)?,
                failed_objects: row.i64(5)?,
                cycle_corrupt_objects: row.i64(6)?,
                cycle_failed_objects: row.i64(7)?,
                remaining_objects: row.opt_i64(8)?,
                remaining_bytes: row.opt_i64(9)?,
                last_pass_at: row.opt_i64(10)?,
                last_halt: row.opt_text(11)?,
                completed_at: row.opt_i64(12)?,
            })
        },
    )
    .await
    .map_err(|error| format!("reading archive_remote_migration: {error}"))
}

/// The cursor, the walk's start and the totals, saved in one transaction.
async fn save(
    db: &LocalDb,
    cursor: &str,
    cycle_started: i64,
    status: &MigrationStatus,
) -> Result<(), String> {
    let cursor = (!cursor.is_empty()).then(|| cursor.to_owned());
    let s = status.clone();
    db.write(move |conn| {
        let cursor = cursor.clone();
        let s = s.clone();
        Box::pin(async move {
            conn.execute(
                "INSERT INTO archival_progress(pass, watermark, cursor, updated_at)
                 VALUES (?1, ?2, ?3, unixepoch())
                 ON CONFLICT(pass) DO UPDATE SET watermark = excluded.watermark,
                     cursor = excluded.cursor, updated_at = excluded.updated_at",
                params![
                    progress::REMOTE_MIGRATION.to_string(),
                    cycle_started,
                    cursor
                ],
            )
            .await?;
            conn.execute(
                &format!(
                    "INSERT INTO archive_remote_migration(id, {STATUS_COLUMNS}, updated_at)
                     VALUES (1, ?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12, ?13, unixepoch())
                     ON CONFLICT(id) DO UPDATE SET
                         objects_migrated = excluded.objects_migrated,
                         objects_already_remote = excluded.objects_already_remote,
                         bytes_uploaded = excluded.bytes_uploaded,
                         bytes_freed = excluded.bytes_freed,
                         corrupt_objects = excluded.corrupt_objects,
                         failed_objects = excluded.failed_objects,
                         cycle_corrupt_objects = excluded.cycle_corrupt_objects,
                         cycle_failed_objects = excluded.cycle_failed_objects,
                         remaining_objects = excluded.remaining_objects,
                         remaining_bytes = excluded.remaining_bytes,
                         last_pass_at = excluded.last_pass_at,
                         last_halt = excluded.last_halt,
                         completed_at = excluded.completed_at,
                         updated_at = excluded.updated_at"
                ),
                params![
                    s.objects_migrated,
                    s.objects_already_remote,
                    s.bytes_uploaded,
                    s.bytes_freed,
                    s.corrupt_objects,
                    s.failed_objects,
                    s.cycle_corrupt_objects,
                    s.cycle_failed_objects,
                    s.remaining_objects,
                    s.remaining_bytes,
                    s.last_pass_at,
                    s.last_halt.clone(),
                    s.completed_at
                ],
            )
            .await?;
            Ok(())
        })
    })
    .await
    .map_err(|error| format!("saving the archive migration's progress: {error}"))
}

fn now() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|elapsed| elapsed.as_secs() as i64)
        .unwrap_or(0)
}

/// What one pass did.
#[derive(Debug, Default, Clone)]
pub struct MigrateReport {
    pub migrated: usize,
    pub already_remote: usize,
    pub bytes_uploaded: u64,
    pub bytes_freed: u64,
    pub corrupt: Vec<String>,
    pub failed: Vec<(String, String)>,
    pub vanished: usize,
    /// Entries under the root that are not objects, from the end-of-pass count.
    pub foreign: usize,
    pub remaining_objects: Option<u64>,
    pub remaining_bytes: Option<u64>,
    /// A walk ended during this pass.
    pub walk_completed: bool,
    /// Nothing is left but files known to be corrupt.
    pub settled: bool,
    /// The pass used its time budget and stops until the next one.
    pub paused: bool,
    /// Why the pass stopped early on a fault.
    pub halted: Option<String>,
    pub gate_wait: Duration,
    pub duration: Duration,
}

const NAMED: usize = 20;

fn mib(bytes: u64) -> String {
    format!("{:.1} MiB", bytes as f64 / (1024.0 * 1024.0))
}

fn named<T>(items: &[T], show: impl Fn(&T) -> String) -> String {
    let mut text = items
        .iter()
        .take(NAMED)
        .map(show)
        .collect::<Vec<_>>()
        .join(", ");
    if items.len() > NAMED {
        text.push_str(&format!(", and {} more", items.len() - NAMED));
    }
    text
}

impl fmt::Display for MigrateReport {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "{} uploaded ({}), {} already remote, {} freed; {} corrupt, {} failed, {} vanished, \
             {} foreign; remaining {} objects ({}); gate wait {} ms; {:.1} s",
            self.migrated,
            mib(self.bytes_uploaded),
            self.already_remote,
            mib(self.bytes_freed),
            self.corrupt.len(),
            self.failed.len(),
            self.vanished,
            self.foreign,
            self.remaining_objects
                .map_or("unknown".into(), |n| n.to_string()),
            self.remaining_bytes.map_or("unknown".into(), mib),
            self.gate_wait.as_millis(),
            self.duration.as_secs_f64(),
        )?;
        if self.walk_completed {
            write!(f, "; walk complete")?;
        }
        if self.paused {
            write!(f, "; paused at its time budget")?;
        }
        if !self.corrupt.is_empty() {
            write!(f, "; corrupt: {}", named(&self.corrupt, String::clone))?;
        }
        if !self.failed.is_empty() {
            write!(
                f,
                "; failed: {}",
                named(&self.failed, |(hash, why)| format!("{hash} ({why})"))
            )?;
        }
        if let Some(halted) = &self.halted {
            write!(f, "; halted: {halted}")?;
        }
        Ok(())
    }
}

/// One rate limit over every byte read, shared by a batch's objects. Time
/// spent idle (waiting on the gate) does not bank more than a second of
/// burst.
struct Pacer {
    rate: u64,
    state: Mutex<(Instant, u64)>,
}

impl Pacer {
    fn new(rate: u64) -> Self {
        Self {
            rate,
            state: Mutex::new((Instant::now(), 0)),
        }
    }

    async fn take(&self, bytes: usize) {
        if self.rate == 0 {
            return;
        }
        let due = {
            let mut state = self.state.lock().unwrap_or_else(|e| e.into_inner());
            let now = Instant::now();
            let due = state.0 + Duration::from_secs_f64(state.1 as f64 / self.rate as f64);
            if due + Duration::from_secs(1) < now {
                *state = (now, 0);
            }
            state.1 += bytes as u64;
            state.0 + Duration::from_secs_f64(state.1 as f64 / self.rate as f64)
        };
        tokio::time::sleep_until(due.into()).await;
    }
}

fn is_hex(name: &str, len: usize) -> bool {
    name.len() == len
        && name
            .bytes()
            .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
}

/// The objects directory's real fan-out directories, sorted, and how many
/// other entries it holds.
fn fanouts(objects: &Path) -> std::io::Result<(Vec<String>, usize)> {
    let entries = match std::fs::read_dir(objects) {
        Ok(entries) => entries,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok((Vec::new(), 0)),
        Err(error) => return Err(error),
    };
    let mut names = Vec::new();
    let mut foreign = 0;
    for entry in entries {
        let entry = entry?;
        let name = entry.file_name().to_string_lossy().into_owned();
        if is_hex(&name, 2) && entry.path().symlink_metadata()?.is_dir() {
            names.push(name);
        } else {
            foreign += 1;
        }
    }
    names.sort();
    Ok((names, foreign))
}

/// One fan-out directory's objects (regular files named by a hash that
/// starts with the fan-out), sorted, with their sizes, and how many other
/// entries it holds.
fn fanout_objects(dir: &Path, fanout: &str) -> std::io::Result<(Vec<(String, u64)>, usize)> {
    let entries = match std::fs::read_dir(dir) {
        Ok(entries) => entries,
        // Emptied and removed by a concurrent unlink.
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok((Vec::new(), 0)),
        Err(error) => return Err(error),
    };
    let mut objects = Vec::new();
    let mut foreign = 0;
    for entry in entries {
        let entry = entry?;
        let name = entry.file_name().to_string_lossy().into_owned();
        let meta = match entry.path().symlink_metadata() {
            Ok(meta) => meta,
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => continue,
            Err(error) => return Err(error),
        };
        if is_hex(&name, 64) && name.starts_with(fanout) && meta.is_file() {
            objects.push((name, meta.len()));
        } else {
            foreign += 1;
        }
    }
    objects.sort();
    Ok((objects, foreign))
}

struct Entry {
    hash: String,
    path: PathBuf,
    len: u64,
}

/// The next objects after `cursor`, up to the batch's object and byte limits.
fn next_batch(root: &Path, cursor: &str, budget: MigrateBudget) -> std::io::Result<Vec<Entry>> {
    let objects = root.join("objects");
    let resume = cursor.get(..2).unwrap_or("");
    let mut batch = Vec::new();
    let mut bytes = 0u64;
    for fanout in fanouts(&objects)?.0 {
        if fanout.as_str() < resume {
            continue;
        }
        let dir = objects.join(&fanout);
        for (hash, len) in fanout_objects(&dir, &fanout)?.0 {
            if hash.as_str() <= cursor {
                continue;
            }
            if !batch.is_empty()
                && (batch.len() >= budget.batch_objects
                    || bytes.saturating_add(len) > budget.batch_bytes)
            {
                return Ok(batch);
            }
            bytes = bytes.saturating_add(len);
            batch.push(Entry {
                path: dir.join(&hash),
                hash,
                len,
            });
        }
    }
    Ok(batch)
}

#[derive(Default)]
struct Census {
    objects: u64,
    bytes: u64,
    foreign: usize,
}

/// The objects still under the root, from directory metadata alone.
fn census(root: &Path) -> std::io::Result<Census> {
    let objects = root.join("objects");
    let (names, foreign) = fanouts(&objects)?;
    let mut census = Census {
        foreign,
        ..Census::default()
    };
    for fanout in names {
        let (found, foreign) = fanout_objects(&objects.join(&fanout), &fanout)?;
        census.foreign += foreign;
        census.objects += found.len() as u64;
        census.bytes += found.iter().map(|(_, len)| len).sum::<u64>();
    }
    Ok(census)
}

async fn blocking<T: Send + 'static>(
    work: impl FnOnce() -> std::io::Result<T> + Send + 'static,
) -> std::io::Result<T> {
    tokio::task::spawn_blocking(work)
        .await
        .map_err(std::io::Error::other)?
}

/// Fill `buf` from `file`, short only at end of file.
fn read_up_to(file: &mut std::fs::File, buf: &mut [u8]) -> std::io::Result<usize> {
    let mut filled = 0;
    while filled < buf.len() {
        match file.read(&mut buf[filled..]) {
            Ok(0) => break,
            Ok(n) => filled += n,
            Err(error) if error.kind() == std::io::ErrorKind::Interrupted => {}
            Err(error) => return Err(error),
        }
    }
    Ok(filled)
}

async fn read_chunk(
    file: std::fs::File,
    chunk: usize,
) -> std::io::Result<(std::fs::File, Vec<u8>)> {
    blocking(move || {
        let mut file = file;
        let mut buf = vec![0; chunk];
        let n = read_up_to(&mut file, &mut buf)?;
        buf.truncate(n);
        Ok((file, buf))
    })
    .await
}

/// Open an object file, `None` when it is gone.
async fn open(path: &Path) -> std::io::Result<Option<std::fs::File>> {
    let path = path.to_path_buf();
    blocking(move || match std::fs::File::open(&path) {
        Ok(file) => Ok(Some(file)),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(None),
        Err(error) => Err(error),
    })
    .await
}

/// The file's sha256 and length, paced; `None` when it is gone.
async fn hash_file(
    path: &Path,
    pacer: &Pacer,
    chunk: usize,
) -> std::io::Result<Option<(String, u64)>> {
    let Some(mut file) = open(path).await? else {
        return Ok(None);
    };
    let mut digest = Sha256::new();
    let mut len = 0u64;
    loop {
        let (back, buf) = read_chunk(file, chunk).await?;
        file = back;
        if buf.is_empty() {
            return Ok(Some((format!("{:x}", digest.finalize()), len)));
        }
        pacer.take(buf.len()).await;
        digest.update(&buf);
        len += buf.len() as u64;
    }
}

/// The file as an upload stream, paced. A read error ends it with
/// [`StorageError::InputStream`], so nothing is published.
fn file_stream(file: std::fs::File, pacer: Arc<Pacer>, chunk: usize) -> ByteStream {
    Box::pin(futures_util::stream::unfold(Some(file), move |file| {
        let pacer = pacer.clone();
        async move {
            match read_chunk(file?, chunk).await {
                Ok((_, buf)) if buf.is_empty() => None,
                Ok((file, buf)) => {
                    pacer.take(buf.len()).await;
                    Some((Ok(Bytes::from(buf)), Some(file)))
                }
                Err(_) => Some((Err(StorageError::InputStream), None)),
            }
        }
    }))
}

#[cfg(unix)]
fn sync_dir(dir: &Path) {
    if let Ok(handle) = std::fs::File::open(dir) {
        let _ = handle.sync_all();
    }
}

#[cfg(not(unix))]
fn sync_dir(_: &Path) {}

/// How one object's preparation ended. Preparation never deletes anything:
/// a verified object is unlinked only by the batch's in-order commit.
enum Outcome {
    /// The remote holds exactly these bytes: uploaded and confirmed by HEAD,
    /// or already present and read back to the same digest.
    Verified {
        bytes: u64,
        uploaded: bool,
    },
    Corrupt,
    Failed(String),
    Vanished,
    /// The remote or the transport failed: stop the pass before this object.
    Halt(String),
}

/// Whether a storage error is about this object (pass it over) or about the
/// remote (halt).
fn classify(error: StorageError, doing: &str) -> Outcome {
    let reason = format!("{doing}: {error}");
    match error {
        StorageError::InvalidInput(_) | StorageError::Integrity | StorageError::InputStream => {
            Outcome::Failed(reason)
        }
        StorageError::Offline
        | StorageError::Authentication
        | StorageError::Signing(_)
        | StorageError::AmbiguousOutcome
        | StorageError::RemoteStatus { .. }
        | StorageError::Protocol(_)
        | StorageError::CleanupFailed { .. } => Outcome::Halt(reason),
    }
}

/// Remove an object file the remote now holds, and its fan-out directory once
/// empty.
async fn unlink(path: &Path) -> Result<(), String> {
    let path = path.to_path_buf();
    let removed = blocking(move || {
        match std::fs::remove_file(&path) {
            Ok(()) => {}
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
            Err(error) => return Err(error),
        }
        if let Some(fanout) = path.parent() {
            sync_dir(fanout);
            // Fails while other objects remain, which is the point.
            let _ = std::fs::remove_dir(fanout);
        }
        Ok(())
    })
    .await;
    removed.map_err(|error| format!("the remote holds it, but unlinking failed: {error}"))
}

/// Whether the object already under `key` is exactly the bytes named `hash`,
/// read through to EOF. A length alone proves nothing about a key something
/// other than a verifying writer may have filled.
async fn remote_matches(
    backend: &dyn cairn_storage::backend::BlobBackend,
    key: &str,
    hash: &str,
    pacer: &Pacer,
) -> Result<bool, StorageError> {
    let Some(mut stream) = backend.get_stream(key).await? else {
        return Ok(false);
    };
    let mut digest = Sha256::new();
    while let Some(chunk) = stream.next().await {
        match chunk {
            Ok(bytes) => {
                pacer.take(bytes.len()).await;
                digest.update(&bytes);
            }
            // A verifying transport's own mismatch verdict at EOF.
            Err(StorageError::Integrity) => return Ok(false),
            Err(error) => return Err(error),
        }
    }
    Ok(format!("{:x}", digest.finalize()) == hash)
}

async fn migrate_one(
    archive: &RemoteArchive,
    backend: &dyn cairn_storage::backend::BlobBackend,
    pacer: &Arc<Pacer>,
    chunk: usize,
    entry: &Entry,
) -> Outcome {
    let len = match hash_file(&entry.path, pacer, chunk).await {
        Ok(Some((digest, len))) if digest == entry.hash => len,
        Ok(Some(_)) => return Outcome::Corrupt,
        Ok(None) => return Outcome::Vanished,
        Err(error) => return Outcome::Failed(format!("reading the file: {error}")),
    };
    let key = match archive.object_key(&entry.hash) {
        Ok(key) => key,
        Err(error) => return Outcome::Failed(error),
    };
    match backend.head(&key).await {
        Ok(Some(meta)) if meta.length == len => {
            match remote_matches(backend, &key, &entry.hash, pacer).await {
                Ok(true) => {
                    return Outcome::Verified {
                        bytes: len,
                        uploaded: false,
                    }
                }
                // Same length, other bytes: overwrite it below.
                Ok(false) => {}
                Err(error) => return classify(error, "verifying the remote copy"),
            }
        }
        Ok(_) => {}
        Err(error) => return classify(error, "checking the remote"),
    }
    let file = match open(&entry.path).await {
        Ok(Some(file)) => file,
        Ok(None) => return Outcome::Vanished,
        Err(error) => return Outcome::Failed(format!("reading the file: {error}")),
    };
    let stream = file_stream(file, pacer.clone(), chunk);
    if let Err(error) = backend.put_stream(&key, stream, Some(len)).await {
        return classify(error, "uploading");
    }
    match backend.head(&key).await {
        Ok(Some(meta)) if meta.length == len => Outcome::Verified {
            bytes: len,
            uploaded: true,
        },
        Ok(Some(meta)) => Outcome::Failed(format!(
            "the remote reports {} bytes after the upload, not {len}",
            meta.length
        )),
        Ok(None) => Outcome::Failed("the remote does not hold the object after its upload".into()),
        Err(error) => classify(error, "confirming the upload"),
    }
}

fn add(total: &mut i64, n: u64) {
    *total = total.saturating_add(i64::try_from(n).unwrap_or(i64::MAX));
}

/// Run one drain pass: batches until the walk ends, the time budget is spent,
/// or a fault halts it.
///
/// The pass is one `archive_drain` operation caused by the orchestrator: it
/// sends through its own journaled session (shared by its workers) and
/// finishes that session on every exit, so a pass journals an opening row and
/// its windows, however many requests it makes.
pub async fn run_migration_pass(
    db: &LocalDb,
    archive: &RemoteArchive,
    budget: MigrateBudget,
) -> MigrateReport {
    let started = Instant::now();
    let mut report = MigrateReport::default();
    match archive.legacy_root() {
        None => report.halted = Some("there is no file archive to drain".into()),
        Some(root) => {
            let drain_backend = archive.drain_backend();
            let drained = drain(
                db,
                archive,
                drain_backend.backend.as_ref(),
                root,
                budget,
                started,
                &mut report,
            )
            .await;
            if let Some(finish) = drain_backend.finish {
                finish.await;
            }
            if let Err(error) = drained {
                report.halted = Some(error);
            }
        }
    }
    report.duration = started.elapsed();
    report
}

async fn drain(
    db: &LocalDb,
    archive: &RemoteArchive,
    backend: &dyn cairn_storage::backend::BlobBackend,
    root: &Path,
    budget: MigrateBudget,
    started: Instant,
    report: &mut MigrateReport,
) -> Result<(), String> {
    let saved = progress::load(db, progress::REMOTE_MIGRATION)
        .await
        .map_err(|error| format!("loading the archive migration cursor: {error}"))?;
    let mut cursor = saved.cursor.unwrap_or_default();
    let mut cycle_started = saved.watermark.unwrap_or_else(now);
    let mut status = status(db).await?.unwrap_or_default();
    let outcome = walk(
        db,
        archive,
        backend,
        root,
        budget,
        started,
        report,
        &mut cursor,
        &mut cycle_started,
        &mut status,
    )
    .await;

    // Whatever stopped the pass, record what is left and why.
    let root = root.to_path_buf();
    if let Ok(left) = blocking(move || census(&root)).await {
        report.foreign = left.foreign;
        report.remaining_objects = Some(left.objects);
        report.remaining_bytes = Some(left.bytes);
        status.remaining_objects = i64::try_from(left.objects).ok();
        status.remaining_bytes = i64::try_from(left.bytes).ok();
        if report.walk_completed {
            report.settled = status.remaining_objects <= Some(status.corrupt_objects);
            status.completed_at = if report.settled {
                status.completed_at.or(Some(now()))
            } else {
                None
            };
        }
    }
    status.last_pass_at = Some(now());
    status.last_halt = outcome.as_ref().err().cloned();
    save(db, &cursor, cycle_started, &status).await?;
    outcome
}

#[allow(clippy::too_many_arguments)]
async fn walk(
    db: &LocalDb,
    archive: &RemoteArchive,
    backend: &dyn cairn_storage::backend::BlobBackend,
    root: &Path,
    budget: MigrateBudget,
    started: Instant,
    report: &mut MigrateReport,
    cursor: &mut String,
    cycle_started: &mut i64,
    status: &mut MigrationStatus,
) -> Result<(), String> {
    let pacer = Arc::new(Pacer::new(budget.read_bytes_per_sec));
    let deadline = tokio::time::Instant::from_std(started + budget.pass_time);
    loop {
        if tokio::time::Instant::now() >= deadline {
            report.paused = true;
            return Ok(());
        }
        // A pass whose time runs out while it waits for the permit stops
        // there rather than starting a batch late.
        let permit =
            match tokio::time::timeout_at(deadline, acquire_gate(&mut report.gate_wait)).await {
                Ok(permit) => permit?,
                Err(_) => {
                    report.paused = true;
                    return Ok(());
                }
            };
        if !root.join(ARCHIVE_MARKER).is_file() {
            return Err(format!("the file archive {} is offline", root.display()));
        }
        let (list_root, after) = (root.to_path_buf(), cursor.clone());
        let batch = blocking(move || next_batch(&list_root, &after, budget))
            .await
            .map_err(|error| format!("listing {}: {error}", root.display()))?;
        if batch.is_empty() {
            drop(permit);
            // The walk's end: start the next walk from the beginning, so a
            // failed object is retried, and keep this walk's counts.
            report.walk_completed = true;
            status.corrupt_objects = status.cycle_corrupt_objects;
            status.failed_objects = status.cycle_failed_objects;
            status.cycle_corrupt_objects = 0;
            status.cycle_failed_objects = 0;
            cursor.clear();
            *cycle_started = now();
            return Ok(());
        }
        if tokio::time::Instant::now() >= deadline {
            report.paused = true;
            return Ok(());
        }
        // The futures are built before the stream, not by a closure inside
        // it: a borrowing closure in a stream combinator is not provably
        // `Send` for every lifetime, which a spawned pass requires.
        let work: Vec<_> = batch
            .iter()
            .map(|entry| migrate_one(archive, backend, &pacer, budget.chunk_bytes, entry))
            .collect();
        // The permit is held for a bounded time however slowly the remote
        // transfers: a fixed allowance plus the batch's bytes at a floor
        // rate, so one large object gets proportionally longer. Work still
        // running at the bound is cancelled, nothing of it is unlinked, and
        // the next pass retries it.
        let batch_bytes: u64 = batch.iter().map(|entry| entry.len).sum();
        let bound = budget.batch_time
            + Duration::from_secs_f64(
                batch_bytes as f64 / budget.floor_bytes_per_sec.max(1) as f64,
            );
        let batch_deadline = tokio::time::Instant::now() + bound;
        // The pass deadline caps the batch too: past it, unfinished work is
        // cancelled and the pass pauses, a normal stop rather than a fault.
        let stop = batch_deadline.min(deadline);
        let mut outcomes = futures_util::stream::iter(work).buffered(budget.concurrency.max(1));
        let mut halt = None;
        // Outcomes arrive in hash order. The first halt stops the stream,
        // which cancels the work after it, and only an object committed here
        // in order is ever unlinked and counted. An unlink already started
        // finishes, and its cursor is saved below.
        for entry in &batch {
            let outcome = match tokio::time::timeout_at(stop, outcomes.next()).await {
                Ok(Some(_)) | Err(_) if tokio::time::Instant::now() >= deadline => {
                    report.paused = true;
                    break;
                }
                Ok(Some(outcome)) => outcome,
                Ok(None) => break,
                Err(_) => Outcome::Halt(format!("the batch exceeded its {bound:?} time bound")),
            };
            match outcome {
                Outcome::Halt(reason) => {
                    halt = Some(format!("object {}: {reason}", entry.hash));
                    break;
                }
                Outcome::Verified { bytes, uploaded } => match unlink(&entry.path).await {
                    Ok(()) if uploaded => {
                        report.migrated += 1;
                        report.bytes_uploaded += bytes;
                        report.bytes_freed += bytes;
                        status.objects_migrated += 1;
                        add(&mut status.bytes_uploaded, bytes);
                        add(&mut status.bytes_freed, bytes);
                    }
                    Ok(()) => {
                        report.already_remote += 1;
                        report.bytes_freed += bytes;
                        status.objects_already_remote += 1;
                        add(&mut status.bytes_freed, bytes);
                    }
                    Err(reason) => {
                        log::warn!(
                            "archive migration: {} stays local: {reason}",
                            entry.path.display()
                        );
                        report.failed.push((entry.hash.clone(), reason));
                        status.cycle_failed_objects += 1;
                    }
                },
                Outcome::Corrupt => {
                    log::warn!(
                        "archive migration: {} does not hash to its name; kept in place",
                        entry.path.display()
                    );
                    report.corrupt.push(entry.hash.clone());
                    status.cycle_corrupt_objects += 1;
                }
                Outcome::Failed(reason) => {
                    log::warn!(
                        "archive migration: {} stays local: {reason}",
                        entry.path.display()
                    );
                    report.failed.push((entry.hash.clone(), reason));
                    status.cycle_failed_objects += 1;
                }
                Outcome::Vanished => report.vanished += 1,
            }
            cursor.clone_from(&entry.hash);
        }
        drop(outcomes);
        save(db, cursor, *cycle_started, status).await?;
        drop(permit);
        if let Some(halt) = halt {
            return Err(halt);
        }
        if report.paused {
            return Ok(());
        }
        tokio::time::sleep(budget.pause_between_batches).await;
    }
}

#[cfg(test)]
#[path = "remote_migration_tests.rs"]
mod tests;
