use std::collections::HashMap;
use std::fmt;
use std::path::PathBuf;
use std::sync::{Arc, Mutex, Weak};
use std::time::{Duration, Instant};

use async_trait::async_trait;
use cairn_db::turso::params;
use cairn_storage::backend::{verify_bytes, BlobBackend, StorageError};
use cairn_storage::tiered::TieredContentStore;
use futures_util::future::BoxFuture;

use crate::archival::pacing::acquire_gate;
use crate::archival::remote_migration::halts;
use crate::storage::content_store::{
    content_hash, delete_inline_content, has_live_content_reference, AttachmentDeletion,
    AttachmentStore, AttachmentStoreError, ContentStore, ContentStoreError,
};
use crate::storage::{DbResult, LocalDb, RowExt, TrackedConnection};

pub const DRAIN_ENV: &str = "CAIRN_ATTACHMENT_DRAIN";
pub const MAINTENANCE_INTERVAL: Duration = Duration::from_secs(10 * 60);
pub const CACHE_MAX_BYTES: u64 = 256 * 1024 * 1024;
pub const KEY_PREFIX: &str = "attachments/";

// WHY: a snapshot of cairn.db taken before the last reference went can still be
// restored, and it no longer carries offloaded bytes.
pub const ORPHAN_GRACE_S: i64 = 30 * 86_400;

// WHY: a request that ended without an answer may still be applied by the backend;
// a deletion is believed only once such a request is this old.
const IN_DOUBT_S: i64 = 15 * 60;

const RETRY_BASE_S: i64 = 60;
const RETRY_MAX_S: i64 = 6 * 3_600;
const OBJECT_TIME: Duration = Duration::from_secs(5 * 60);
const DELETE_TIME: Duration = Duration::from_secs(60);
const PAGE: i64 = 200;

type FinishJournal = Box<dyn Fn() -> BoxFuture<'static, ()> + Send + Sync>;

pub struct RemoteAttachments {
    tiered: TieredContentStore,
    location: String,
    locks: Mutex<HashMap<String, Weak<tokio::sync::Mutex<()>>>>,
    finish: Option<FinishJournal>,
}

impl RemoteAttachments {
    pub async fn open(
        backend: Arc<dyn BlobBackend>,
        cache_root: PathBuf,
        cache_max_bytes: u64,
        storage_prefix: &str,
        store: &str,
        finish: Option<FinishJournal>,
    ) -> Result<Self, String> {
        let prefix = format!("{storage_prefix}{KEY_PREFIX}");
        let tiered = TieredContentStore::open_with_prefix(
            backend,
            cache_root,
            cache_max_bytes.min(CACHE_MAX_BYTES),
            &prefix,
        )
        .await
        .map_err(|error| error.to_string())?;
        Ok(Self {
            tiered,
            location: format!("{store}/{prefix}"),
            locks: Mutex::default(),
            finish,
        })
    }

    fn key(&self, hash: &str) -> Result<String, AttachmentStoreError> {
        self.tiered
            .object_key(hash)
            .map_err(|_| AttachmentStoreError::Object(format!("{hash:?} is not a sha256 digest")))
    }
}

fn failed(doing: &str, error: StorageError) -> AttachmentStoreError {
    let reason = format!("{doing}: {error}");
    if halts(&error) {
        AttachmentStoreError::Backend(reason)
    } else {
        AttachmentStoreError::Object(reason)
    }
}

async fn bounded<T>(
    limit: Duration,
    doing: &str,
    work: impl std::future::Future<Output = Result<T, AttachmentStoreError>>,
) -> Result<T, AttachmentStoreError> {
    tokio::time::timeout(limit, work).await.unwrap_or_else(|_| {
        Err(AttachmentStoreError::Backend(format!(
            "{doing}: no answer within {} s",
            limit.as_secs()
        )))
    })
}

#[async_trait]
impl AttachmentStore for RemoteAttachments {
    fn location(&self) -> &str {
        &self.location
    }

    async fn lock(&self, hash: &str) -> tokio::sync::OwnedMutexGuard<()> {
        let lock = {
            let mut locks = self.locks.lock().unwrap_or_else(|e| e.into_inner());
            locks.retain(|_, lock| lock.strong_count() > 0);
            match locks.get(hash).and_then(Weak::upgrade) {
                Some(lock) => lock,
                None => {
                    let lock = Arc::new(tokio::sync::Mutex::new(()));
                    locks.insert(hash.to_owned(), Arc::downgrade(&lock));
                    lock
                }
            }
        };
        lock.lock_owned().await
    }

    async fn get(&self, hash: &str) -> Result<Option<Vec<u8>>, ContentStoreError> {
        self.tiered.get(hash).await
    }

    // WHY: both directions go to the backend itself; the local cache holding the
    // bytes says nothing about whether the backend does.
    async fn put_verified(&self, hash: &str, bytes: Vec<u8>) -> Result<(), AttachmentStoreError> {
        let key = self.key(hash)?;
        let backend = self.tiered.backend();
        bounded(OBJECT_TIME, "uploading", async {
            backend
                .put_bytes(&key, bytes.into())
                .await
                .map_err(|error| failed("uploading", error))?;
            let held = backend
                .get_bytes(&key)
                .await
                .map_err(|error| failed("reading back", error))?
                .ok_or_else(|| {
                    AttachmentStoreError::Object("reading back: the backend has no object".into())
                })?;
            verify_bytes(hash, &held).map_err(|error| failed("reading back", error))
        })
        .await
    }

    async fn delete(&self, hash: &str) -> Result<AttachmentDeletion, AttachmentStoreError> {
        let key = self.key(hash)?;
        let backend = self.tiered.backend();
        let cached = self.tiered.evict(hash).await;
        let deleted = bounded(DELETE_TIME, "deleting", async {
            let deletion = backend
                .delete(&key)
                .await
                .map_err(|error| failed("deleting", error))?;
            match backend.head(&key).await {
                Ok(None) => Ok(deletion),
                Ok(Some(_)) => Err(AttachmentStoreError::Object(
                    "deleting: the backend still has the object".into(),
                )),
                Err(error) => Err(failed("confirming the deletion", error)),
            }
        })
        .await?;
        cached.map_err(|error| {
            AttachmentStoreError::Object(format!(
                "the backend's copy is deleted, but clearing the local cache failed: {error}"
            ))
        })?;
        Ok(AttachmentDeletion {
            version_retained: deleted.version_retained,
        })
    }

    async fn finish_journal(&self) {
        if let Some(finish) = &self.finish {
            finish().await;
        }
    }
}

pub(crate) async fn present_locations(
    conn: &TrackedConnection,
    hash: &str,
) -> DbResult<Vec<String>> {
    let mut rows = conn
        .query(
            "SELECT location FROM attachment_objects WHERE hash = ?1 AND state = 'present'
             ORDER BY location",
            (hash,),
        )
        .await?;
    let mut locations = Vec::new();
    while let Some(row) = rows.next().await? {
        locations.push(row.text(0)?);
    }
    Ok(locations)
}

pub(crate) async fn restart_orphan_grace(conn: &TrackedConnection, hash: &str) -> DbResult<()> {
    conn.execute(
        "UPDATE attachment_objects SET unreferenced_since = NULL
         WHERE hash = ?1 AND unreferenced_since IS NOT NULL",
        (hash,),
    )
    .await?;
    Ok(())
}

async fn state_of(
    conn: &TrackedConnection,
    hash: &str,
    location: &str,
) -> DbResult<Option<String>> {
    match conn
        .query(
            "SELECT state FROM attachment_objects WHERE hash = ?1 AND location = ?2",
            (hash, location),
        )
        .await?
        .next()
        .await?
    {
        Some(row) => Ok(Some(row.text(0)?)),
        None => Ok(None),
    }
}

async fn inline_exists(conn: &TrackedConnection, hash: &str) -> DbResult<bool> {
    Ok(conn
        .query("SELECT 1 FROM cas_cache WHERE hash = ?1", (hash,))
        .await?
        .next()
        .await?
        .is_some())
}

const BEGIN_DELETION: &str = "UPDATE attachment_objects
     SET state = 'deleting', attempts = 0, next_attempt_at = 0, last_error = NULL
     WHERE hash = ?1 AND state != 'deleting'";

// WHY: with a store configured the intent is written even when no object is on
// record, because a restored database can predate the upload of these bytes.
pub(crate) async fn intend_deletion(
    conn: &TrackedConnection,
    hash: &str,
    current: Option<&str>,
) -> DbResult<Vec<String>> {
    conn.execute(BEGIN_DELETION, (hash,)).await?;
    if let Some(location) = current {
        conn.execute(
            "INSERT INTO attachment_objects(hash, location, state, managed)
             VALUES (?1, ?2, 'deleting', 1) ON CONFLICT(hash, location) DO NOTHING",
            (hash, location),
        )
        .await?;
    }
    pending_locations(conn, hash).await
}

pub(crate) async fn pending_locations(
    conn: &TrackedConnection,
    hash: &str,
) -> DbResult<Vec<String>> {
    let mut rows = conn
        .query(
            "SELECT location FROM attachment_objects WHERE hash = ?1 AND state = 'deleting'
             ORDER BY location",
            (hash,),
        )
        .await?;
    let mut locations = Vec::new();
    while let Some(row) = rows.next().await? {
        locations.push(row.text(0)?);
    }
    Ok(locations)
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum RemoteRemovalState {
    Deleted,
    VersionRetained,
    Pending(String),
    NotConfigured,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RemoteRemoval {
    pub location: String,
    pub state: RemoteRemovalState,
}

impl fmt::Display for RemoteRemoval {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let location = &self.location;
        match &self.state {
            RemoteRemovalState::Deleted => write!(f, "No copy remains in {location}."),
            RemoteRemovalState::VersionRetained => write!(
                f,
                "The current copy in {location} was deleted, but the bucket is versioned and kept \
                 an earlier version of the bytes."
            ),
            RemoteRemovalState::Pending(reason) => write!(
                f,
                "The copy in {location} is not confirmed deleted ({reason}); the deletion is \
                 recorded and will be retried."
            ),
            RemoteRemovalState::NotConfigured => write!(
                f,
                "The copy in {location} is not deleted, because that is not the storage backend in \
                 use; the deletion is recorded and runs once it is configured again."
            ),
        }
    }
}

fn retry_delay(attempts: i64) -> i64 {
    RETRY_BASE_S
        .saturating_mul(1 << attempts.clamp(0, 16))
        .min(RETRY_MAX_S)
}

pub(crate) struct Settlement {
    pub(crate) state: RemoteRemovalState,
    backend_failed: bool,
}

pub(crate) async fn settle_deletion(
    db: &LocalDb,
    store: &dyn AttachmentStore,
    hash: &str,
    now: i64,
) -> Settlement {
    let _guard = store.lock(hash).await;
    settle_locked(db, store, hash, now)
        .await
        .unwrap_or_else(|error| Settlement {
            state: RemoteRemovalState::Pending(format!("recording the deletion: {error}")),
            backend_failed: true,
        })
}

async fn settle_locked(
    db: &LocalDb,
    store: &dyn AttachmentStore,
    hash: &str,
    now: i64,
) -> DbResult<Settlement> {
    let settled = |state| Settlement {
        state,
        backend_failed: false,
    };
    let location = store.location();
    let Some((in_doubt_at, attempts)) = db
        .query_opt(
            "SELECT in_doubt_at, attempts FROM attachment_objects
             WHERE hash = ?1 AND location = ?2 AND state = 'deleting'",
            (hash.to_owned(), location.to_owned()),
            |row| Ok((row.opt_i64(0)?, row.i64(1)?)),
        )
        .await?
    else {
        return Ok(settled(RemoteRemovalState::Deleted));
    };
    db.execute(
        "UPDATE attachment_objects SET in_doubt_at = ?3
         WHERE hash = ?1 AND location = ?2 AND state = 'deleting'",
        (hash.to_owned(), location.to_owned(), now),
    )
    .await?;
    let retry = |in_doubt_at: i64, next: i64, reason: String| {
        db.execute(
            "UPDATE attachment_objects
             SET in_doubt_at = ?3, next_attempt_at = ?4, last_error = ?5, attempts = attempts + 1
             WHERE hash = ?1 AND location = ?2 AND state = 'deleting'",
            params![
                hash.to_owned(),
                location.to_owned(),
                in_doubt_at,
                next,
                reason
            ],
        )
    };
    let deletion = match store.delete(hash).await {
        Ok(deletion) => deletion,
        Err(error) => {
            let reason = error.to_string();
            retry(now, now + retry_delay(attempts), reason.clone()).await?;
            return Ok(Settlement {
                state: RemoteRemovalState::Pending(reason),
                backend_failed: matches!(error, AttachmentStoreError::Backend(_)),
            });
        }
    };
    if let Some(doubted) = in_doubt_at.filter(|at| at + IN_DOUBT_S > now) {
        let reason = "an earlier request for it ended without an answer, so it is deleted again \
                      once that request can no longer take effect"
            .to_string();
        retry(doubted, doubted + IN_DOUBT_S, reason.clone()).await?;
        return Ok(settled(RemoteRemovalState::Pending(reason)));
    }
    db.execute(
        "DELETE FROM attachment_objects
         WHERE hash = ?1 AND location = ?2 AND state = 'deleting'",
        (hash.to_owned(), location.to_owned()),
    )
    .await?;
    Ok(settled(if deletion.version_retained {
        RemoteRemovalState::VersionRetained
    } else {
        RemoteRemovalState::Deleted
    }))
}

#[derive(Debug, Clone, PartialEq, Eq)]
enum Offload {
    Moved(u64),
    Skipped,
    Corrupt,
    Failed(String),
    Halted(String),
}

async fn offload(
    db: &LocalDb,
    store: &dyn AttachmentStore,
    hash: &str,
    now: i64,
) -> DbResult<Offload> {
    let _guard = store.lock(hash).await;
    let owned = hash.to_owned();
    let held = db
        .read(move |conn| {
            let hash = owned.clone();
            Box::pin(async move {
                let mut rows = conn
                    .query(
                        "SELECT content, managed FROM cas_cache WHERE hash = ?1",
                        (hash.as_str(),),
                    )
                    .await?;
                let Some(row) = rows.next().await? else {
                    return Ok(None);
                };
                let (bytes, managed) = (row.opt_blob(0)?.unwrap_or_default(), row.i64(1)?);
                drop(rows);
                // WHY: an unreferenced managed row is the inline evictor's to reclaim.
                if managed == 1 && !has_live_content_reference(conn, &hash).await? {
                    return Ok(None);
                }
                Ok(Some((bytes, managed)))
            })
        })
        .await?;
    let Some((bytes, managed)) = held else {
        return Ok(Offload::Skipped);
    };
    if content_hash(&bytes) != hash {
        return Ok(Offload::Corrupt);
    }
    let (owned, location) = (hash.to_owned(), store.location().to_owned());
    let claimed = db
        .exclusive(move |conn| {
            let (hash, location) = (owned.clone(), location.clone());
            Box::pin(async move {
                if !inline_exists(conn, &hash).await? {
                    return Ok(None);
                }
                let mut rows = conn
                    .query(
                        "SELECT in_doubt_at FROM attachment_objects
                         WHERE hash = ?1 AND location = ?2",
                        (hash.as_str(), location.as_str()),
                    )
                    .await?;
                let earlier = match rows.next().await? {
                    Some(row) => row.opt_i64(0)?,
                    None => None,
                };
                drop(rows);
                let claimed = conn
                    .execute(
                        "INSERT INTO attachment_objects(hash, location, state, managed, in_doubt_at)
                         VALUES (?1, ?2, 'uploading', ?3, ?4)
                         ON CONFLICT(hash, location) DO UPDATE SET state = 'uploading',
                             managed = MIN(managed, excluded.managed),
                             in_doubt_at = excluded.in_doubt_at, unreferenced_since = NULL
                         WHERE state != 'deleting'",
                        params![hash, location, managed, now],
                    )
                    .await?
                    > 0;
                Ok(claimed.then_some(earlier))
            })
        })
        .await?;
    let Some(earlier_doubt) = claimed else {
        return Ok(Offload::Skipped);
    };
    let size = bytes.len() as u64;
    let sent = Instant::now();
    if let Err(error) = store.put_verified(hash, bytes).await {
        db.execute(
            "UPDATE attachment_objects SET last_error = ?3, in_doubt_at = ?4
             WHERE hash = ?1 AND location = ?2",
            (
                hash.to_owned(),
                store.location().to_owned(),
                error.to_string(),
                now + sent.elapsed().as_secs() as i64,
            ),
        )
        .await?;
        return Ok(match error {
            AttachmentStoreError::Backend(reason) => Offload::Halted(reason),
            AttachmentStoreError::Object(reason) => Offload::Failed(reason),
        });
    }
    let (owned, location) = (hash.to_owned(), store.location().to_owned());
    db.exclusive(move |conn| {
        let (hash, location) = (owned.clone(), location.clone());
        Box::pin(async move {
            // WHY: this readback settles this PUT only; an earlier one that never
            // answered can still land, so its doubt outlives the success.
            conn.execute(
                "UPDATE attachment_objects SET in_doubt_at = ?3, last_error = NULL
                 WHERE hash = ?1 AND location = ?2",
                (hash.as_str(), location.as_str(), earlier_doubt),
            )
            .await?;
            if state_of(conn, &hash, &location).await?.as_deref() != Some("uploading") {
                return Ok(Offload::Skipped);
            }
            if !inline_exists(conn, &hash).await?
                && managed == 1
                && !has_live_content_reference(conn, &hash).await?
            {
                conn.execute(BEGIN_DELETION, (hash.as_str(),)).await?;
                return Ok(Offload::Skipped);
            }
            conn.execute(
                "UPDATE attachment_objects SET state = 'present'
                 WHERE hash = ?1 AND location = ?2",
                (hash.as_str(), location.as_str()),
            )
            .await?;
            delete_inline_content(conn, &hash).await?;
            Ok(Offload::Moved(size))
        })
    })
    .await
}

#[derive(Debug, Clone, Copy)]
pub struct DrainBudget {
    pub pass_time: Duration,
    pub pause: Duration,
    pub bytes_per_sec: u64,
}

impl DrainBudget {
    pub const PRODUCTION: Self = Self {
        pass_time: Duration::from_secs(30 * 60),
        pause: Duration::from_millis(100),
        bytes_per_sec: 32 * 1024 * 1024,
    };
}

#[derive(Debug, Default, Clone)]
pub struct MaintenanceCursor {
    drain: String,
    orphans: String,
}

#[derive(Debug, Default, Clone)]
pub struct MaintenanceReport {
    pub moved: usize,
    pub moved_bytes: u64,
    pub deleted: usize,
    pub versions_retained: usize,
    pub orphans: usize,
    pub corrupt: Vec<String>,
    pub failed: Vec<(String, String)>,
    pub halted: Option<String>,
    pub paused: bool,
    pub duration: Duration,
}

impl MaintenanceReport {
    pub fn is_quiet(&self) -> bool {
        self.moved == 0 && self.deleted == 0 && self.orphans == 0 && !self.needs_attention()
    }

    pub fn needs_attention(&self) -> bool {
        self.halted.is_some()
            || !self.failed.is_empty()
            || !self.corrupt.is_empty()
            || self.versions_retained > 0
    }
}

impl fmt::Display for MaintenanceReport {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "{} moved to S3 ({:.1} MiB), {} deleted from S3, {} newly orphaned; {} corrupt, {} \
             failed; {:.1} s",
            self.moved,
            self.moved_bytes as f64 / (1024.0 * 1024.0),
            self.deleted,
            self.orphans,
            self.corrupt.len(),
            self.failed.len(),
            self.duration.as_secs_f64(),
        )?;
        if self.versions_retained > 0 {
            write!(
                f,
                "; the bucket kept earlier versions of {} deleted",
                self.versions_retained
            )?;
        }
        if let Some(hash) = self.corrupt.first() {
            write!(f, "; first corrupt: {hash}")?;
        }
        if let Some((hash, reason)) = self.failed.first() {
            write!(f, "; first failure: {hash} ({reason})")?;
        }
        if self.paused {
            write!(f, "; paused at its time budget")?;
        }
        if let Some(reason) = &self.halted {
            write!(f, "; halted: {reason}")?;
        }
        Ok(())
    }
}

pub async fn run_maintenance(
    db: &LocalDb,
    store: &dyn AttachmentStore,
    cursor: &mut MaintenanceCursor,
    budget: DrainBudget,
    drain: bool,
    now: i64,
) -> MaintenanceReport {
    let started = Instant::now();
    let mut report = MaintenanceReport::default();
    if let Err(error) = pass(db, store, cursor, budget, drain, now, &mut report).await {
        report.halted = Some(format!("database: {error}"));
    }
    report.duration = started.elapsed();
    report
}

async fn pass(
    db: &LocalDb,
    store: &dyn AttachmentStore,
    cursor: &mut MaintenanceCursor,
    budget: DrainBudget,
    drain: bool,
    now: i64,
    report: &mut MaintenanceReport,
) -> DbResult<()> {
    abandon_evicted_uploads(db, store).await?;
    report.orphans = sweep_orphans(db, store.location(), &mut cursor.orphans, now).await?;
    retry_deletions(db, store, now, report).await?;
    if drain && report.halted.is_none() {
        drain_inline(db, store, &mut cursor.drain, budget, now, report).await?;
    }
    Ok(())
}

async fn abandon_evicted_uploads(db: &LocalDb, store: &dyn AttachmentStore) -> DbResult<()> {
    let stranded = db
        .query_all(
            "SELECT o.hash FROM attachment_objects o
             WHERE o.location = ?1 AND o.state = 'uploading'
               AND NOT EXISTS (SELECT 1 FROM cas_cache c WHERE c.hash = o.hash)
             ORDER BY o.hash LIMIT ?2",
            (store.location().to_owned(), PAGE),
            |row| row.text(0),
        )
        .await?;
    for hash in stranded {
        let _guard = store.lock(&hash).await;
        let location = store.location().to_owned();
        db.exclusive(move |conn| {
            let (hash, location) = (hash.clone(), location.clone());
            Box::pin(async move {
                if state_of(conn, &hash, &location).await?.as_deref() == Some("uploading")
                    && !inline_exists(conn, &hash).await?
                {
                    conn.execute(
                        "UPDATE attachment_objects SET state = 'deleting', next_attempt_at = 0
                         WHERE hash = ?1 AND location = ?2",
                        (hash.as_str(), location.as_str()),
                    )
                    .await?;
                }
                Ok(())
            })
        })
        .await?;
    }
    Ok(())
}

async fn sweep_orphans(
    db: &LocalDb,
    location: &str,
    cursor: &mut String,
    now: i64,
) -> DbResult<usize> {
    let (at, after) = (location.to_owned(), cursor.clone());
    let (changed, next) = db
        .read(move |conn| {
            let (location, after) = (at.clone(), after.clone());
            Box::pin(async move {
                let mut rows = conn
                    .query(
                        "SELECT hash, managed, unreferenced_since FROM attachment_objects
                         WHERE location = ?1 AND state = 'present' AND hash > ?2
                         ORDER BY hash LIMIT ?3",
                        (location, after, PAGE),
                    )
                    .await?;
                let mut page = Vec::new();
                while let Some(row) = rows.next().await? {
                    page.push((row.text(0)?, row.i64(1)?, row.opt_i64(2)?));
                }
                drop(rows);
                let next = if page.len() as i64 == PAGE {
                    page.last().map(|(hash, ..)| hash.clone())
                } else {
                    None
                };
                let mut changed = Vec::new();
                for (hash, managed, since) in page {
                    // WHY: an unmanaged hash can have permanent links that no row records.
                    if managed == 0 {
                        continue;
                    }
                    let live = has_live_content_reference(conn, &hash).await?;
                    if live == since.is_some()
                        || since.is_some_and(|since| since + ORPHAN_GRACE_S <= now)
                    {
                        changed.push(hash);
                    }
                }
                Ok((changed, next))
            })
        })
        .await?;
    *cursor = next.unwrap_or_default();
    if changed.is_empty() {
        return Ok(0);
    }
    let location = location.to_owned();
    db.exclusive(move |conn| {
        let (changed, location) = (changed.clone(), location.clone());
        Box::pin(async move {
            let mut orphaned = 0;
            for hash in changed {
                if has_live_content_reference(conn, &hash).await? {
                    conn.execute(
                        "UPDATE attachment_objects SET unreferenced_since = NULL
                         WHERE hash = ?1 AND location = ?2",
                        (hash.as_str(), location.as_str()),
                    )
                    .await?;
                    continue;
                }
                orphaned += conn
                    .execute(
                        "UPDATE attachment_objects SET unreferenced_since = ?3
                         WHERE hash = ?1 AND location = ?2 AND unreferenced_since IS NULL",
                        (hash.as_str(), location.as_str(), now),
                    )
                    .await? as usize;
                conn.execute(
                    "UPDATE attachment_objects
                     SET state = 'deleting', attempts = 0, next_attempt_at = 0
                     WHERE hash = ?1 AND location = ?2 AND state = 'present' AND managed = 1
                       AND unreferenced_since <= ?3",
                    (hash.as_str(), location.as_str(), now - ORPHAN_GRACE_S),
                )
                .await?;
            }
            Ok(orphaned)
        })
    })
    .await
}

async fn retry_deletions(
    db: &LocalDb,
    store: &dyn AttachmentStore,
    now: i64,
    report: &mut MaintenanceReport,
) -> DbResult<()> {
    let due = db
        .query_all(
            "SELECT hash FROM attachment_objects
             WHERE location = ?1 AND state = 'deleting' AND next_attempt_at <= ?2
             ORDER BY hash LIMIT ?3",
            (store.location().to_owned(), now, PAGE),
            |row| row.text(0),
        )
        .await?;
    for hash in due {
        let settlement = settle_deletion(db, store, &hash, now).await;
        match settlement.state {
            RemoteRemovalState::Deleted => report.deleted += 1,
            RemoteRemovalState::VersionRetained => {
                report.deleted += 1;
                report.versions_retained += 1;
            }
            RemoteRemovalState::Pending(reason) if settlement.backend_failed => {
                report.halted = Some(format!("{hash}: {reason}"));
                return Ok(());
            }
            RemoteRemovalState::Pending(reason) => {
                log::debug!("attachment {hash} is not confirmed deleted: {reason}");
            }
            RemoteRemovalState::NotConfigured => {}
        }
    }
    Ok(())
}

const DRAIN_PAGE: &str = "SELECT c.hash FROM cas_cache c
     WHERE c.hash > ?1 AND NOT EXISTS (
         SELECT 1 FROM attachment_objects o
         WHERE o.hash = c.hash AND o.location = ?2 AND o.state = 'deleting')
     ORDER BY c.hash LIMIT ?3";

async fn drain_inline(
    db: &LocalDb,
    store: &dyn AttachmentStore,
    cursor: &mut String,
    budget: DrainBudget,
    now: i64,
    report: &mut MaintenanceReport,
) -> DbResult<()> {
    let started = Instant::now();
    loop {
        let page = db
            .query_all(
                DRAIN_PAGE,
                (cursor.clone(), store.location().to_owned(), PAGE),
                |row| row.text(0),
            )
            .await?;
        if page.is_empty() {
            cursor.clear();
            return Ok(());
        }
        for hash in page {
            if started.elapsed() >= budget.pass_time {
                report.paused = true;
                return Ok(());
            }
            let permit = match acquire_gate(&mut Duration::default()).await {
                Ok(permit) => permit,
                Err(reason) => {
                    report.halted = Some(reason);
                    return Ok(());
                }
            };
            let outcome = offload(db, store, &hash, now + started.elapsed().as_secs() as i64).await;
            drop(permit);
            let mut pause = budget.pause;
            match outcome? {
                Offload::Moved(bytes) => {
                    report.moved += 1;
                    report.moved_bytes += bytes;
                    if budget.bytes_per_sec > 0 {
                        pause = pause.max(Duration::from_secs_f64(
                            bytes as f64 / budget.bytes_per_sec as f64,
                        ));
                    }
                }
                Offload::Skipped => pause = Duration::ZERO,
                Offload::Corrupt => report.corrupt.push(hash.clone()),
                Offload::Failed(reason) => report.failed.push((hash.clone(), reason)),
                Offload::Halted(reason) => {
                    report.halted = Some(format!("{hash}: {reason}"));
                    return Ok(());
                }
            }
            *cursor = hash;
            tokio::time::sleep(pause).await;
        }
    }
}

pub async fn held_elsewhere(db: &LocalDb, current: Option<&str>) -> DbResult<Vec<(String, i64)>> {
    db.query_all(
        "SELECT o.location, COUNT(*) FROM attachment_objects o
         WHERE o.state = 'present' AND o.location IS NOT ?1
           AND NOT EXISTS (SELECT 1 FROM cas_cache c WHERE c.hash = o.hash)
           AND NOT EXISTS (SELECT 1 FROM attachment_objects p
               WHERE p.hash = o.hash AND p.location IS ?1 AND p.state = 'present')
         GROUP BY o.location ORDER BY o.location",
        (current.map(str::to_owned),),
        |row| Ok((row.text(0)?, row.i64(1)?)),
    )
    .await
}

#[cfg(test)]
mod tests;
