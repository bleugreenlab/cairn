//! Thread-owned durable buckets (tenet 1551, cairn/9601): the service that
//! binds paths to verified blobs under a quota, with attributed history.
//!
//! A bucket (`buckets`) is a named, quota'd set of paths owned by one thread.
//! Each path is a chain of `bucket_objects` rows: the head (`superseded_by IS
//! NULL`) is its current binding or a tombstone, and every earlier row keeps
//! who wrote it, from which run, job, issue and commit. Bytes live in the
//! install's dedicated `buckets/` namespace ([`store`]), inventoried by
//! `bucket_blobs` and reached only through upload leases (`bucket_uploads`)
//! that the orchestrator verifies before anything is bound.
//!
//! Every call names a [`BucketActor`] built from the caller's authenticated
//! run or the verified desktop operator, never from arguments, and passes
//! the one authorization call site ([`authorize`]). `docs/database.md`
//! ("Thread buckets") is the design.

mod actor;
mod authorize;
mod commit;
mod delete;
mod events;
pub mod gc;
mod list;
mod store;
mod transfer;

#[cfg(test)]
mod tests;

use std::sync::Arc;

use cairn_common::buckets::{BucketName, RetentionPolicy};
use cairn_db::turso::Value;

use crate::orchestrator::Orchestrator;
use cairn_core_base::storage::{DbError, LocalDb, RowExt, TrackedConnection};

pub use actor::BucketActor;
pub use commit::Committed;
pub use list::{BucketEntry, BucketListing, HistoryEntry};
pub use store::BucketBlobStore;
pub use transfer::{DownloadGrant, Transfer, UploadGrant};

pub(crate) use store::install as install_store;

/// How long an upload lease's presigned PUT lives.
pub const PRESIGN_TTL_SECS: u64 = 900;
/// How long after its URL expires a lease may still be committed: the PUT may
/// finish at the URL's last second.
pub const COMMIT_GRACE_MS: i64 = 5 * 60_000;
/// How long an ended lease keeps shielding its sha from collection.
pub const LEASE_GRACE_MS: i64 = 60 * 60_000;

/// Why a bucket call did not do what it asked.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum BucketError {
    /// The actor may not do this here, or is not an actor at all.
    #[error("{0}")]
    Refused(String),
    #[error("{0}")]
    NotFound(String),
    #[error("{0}")]
    Invalid(String),
    /// The path's chain is not in the state the mutation needs.
    #[error("{0}")]
    Conflict(String),
    #[error("{0}")]
    OverQuota(String),
    /// The uploaded bytes are missing or are not what the lease declared.
    #[error("{0}")]
    Unverified(String),
    /// Garbage collection holds the blob; the same call succeeds shortly.
    #[error("{0}")]
    Retry(String),
    /// Storage or the database could not answer.
    #[error("{0}")]
    Unavailable(String),
}

impl BucketError {
    pub fn is_retryable(&self) -> bool {
        matches!(self, Self::Retry(_) | Self::Unavailable(_))
    }
}

impl From<DbError> for BucketError {
    fn from(error: DbError) -> Self {
        Self::Unavailable(format!("the bucket index could not answer: {error}"))
    }
}

impl From<cairn_storage::backend::StorageError> for BucketError {
    fn from(error: cairn_storage::backend::StorageError) -> Self {
        Self::Unavailable(format!("bucket storage could not answer: {error}"))
    }
}

/// The bucket service over one orchestrator and its install's store.
pub struct BucketService<'a> {
    orch: &'a Orchestrator,
    store: Arc<BucketBlobStore>,
}

impl Orchestrator {
    /// The bucket service, or why this install has no bucket storage.
    pub fn buckets(&self) -> Result<BucketService<'_>, BucketError> {
        let store = self.bucket_store.clone().ok_or_else(|| {
            BucketError::Unavailable(
                "this install has no bucket storage: its storage settings could not be used (see the orchestrator log)"
                    .into(),
            )
        })?;
        Ok(BucketService::new(self, store))
    }
}

impl<'a> BucketService<'a> {
    pub(crate) fn new(orch: &'a Orchestrator, store: Arc<BucketBlobStore>) -> Self {
        Self { orch, store }
    }

    pub fn store(&self) -> &Arc<BucketBlobStore> {
        &self.store
    }

    fn db(&self) -> &Arc<LocalDb> {
        &self.orch.db.local
    }
}

/// One `buckets` row, with the address it is authorized and journaled at.
#[derive(Debug, Clone)]
pub(crate) struct Bucket {
    pub id: String,
    pub thread_id: String,
    pub name: BucketName,
    pub max_bytes: i64,
    pub retention: RetentionPolicy,
    pub deleted_at: Option<i64>,
    /// The owning thread's URI as it is named now.
    pub thread_uri: String,
}

impl Bucket {
    /// `<thread uri>/buckets/<name>`, the place the bucket is authorized at.
    pub fn uri(&self) -> String {
        format!("{}/buckets/{}", self.thread_uri, self.name.as_str())
    }

    /// The place one path of the bucket is authorized at.
    pub fn path_uri(&self, path: &str) -> String {
        format!("{}/{path}", self.uri())
    }
}

/// Bucket `id`, live or deleted.
pub(crate) async fn load_bucket(db: &LocalDb, id: &str) -> Result<Bucket, BucketError> {
    let id = id.to_string();
    let found = db
        .read(move |conn| {
            let id = id.clone();
            Box::pin(async move { load_bucket_conn(conn, &id).await })
        })
        .await?;
    found.ok_or_else(|| BucketError::NotFound("no bucket has that id".into()))
}

pub(crate) async fn load_bucket_conn(
    conn: &TrackedConnection,
    id: &str,
) -> Result<Option<Bucket>, DbError> {
    let mut rows = conn
        .query(
            "SELECT id, thread_id, name, max_bytes, retention_policy_json, deleted_at
               FROM buckets WHERE id = ?1",
            vec![text(id)],
        )
        .await?;
    let Some(row) = rows.next().await? else {
        return Ok(None);
    };
    let (id, thread_id, name, max_bytes, retention, deleted_at) = (
        row.text(0)?,
        row.text(1)?,
        row.text(2)?,
        row.i64(3)?,
        row.text(4)?,
        row.opt_i64(5)?,
    );
    drop(rows);
    let name = BucketName::parse(&name).map_err(DbError::Row)?;
    let retention: RetentionPolicy = serde_json::from_str(&retention)
        .map_err(|error| DbError::Row(format!("bucket {id} retention policy: {error}")))?;
    let (project, home) = cairn_db::lineage::home_for_thread_conn(conn, &thread_id)
        .await?
        .ok_or_else(|| DbError::Row(format!("bucket {id}'s thread is missing")))?;
    Ok(Some(Bucket {
        id,
        thread_id,
        name,
        max_bytes,
        retention,
        deleted_at,
        thread_uri: cairn_uri::build_thread_uri(&project, &home),
    }))
}

/// Bucket `id`, refused when it has been deleted.
pub(crate) async fn load_live_bucket(db: &LocalDb, id: &str) -> Result<Bucket, BucketError> {
    let bucket = load_bucket(db, id).await?;
    if bucket.deleted_at.is_some() {
        return Err(BucketError::NotFound(format!(
            "bucket {} was deleted; its history is still listed, but nothing more is written to it",
            bucket.uri()
        )));
    }
    Ok(bucket)
}

/// The head of `path`'s chain in `bucket_id`: its row id, kind and size.
pub(crate) struct Head {
    pub id: String,
    pub is_binding: bool,
    pub size_bytes: i64,
}

pub(crate) async fn head_conn(
    conn: &TrackedConnection,
    bucket_id: &str,
    path: &str,
) -> Result<Option<Head>, DbError> {
    let mut rows = conn
        .query(
            "SELECT id, kind, size_bytes FROM bucket_objects
              WHERE bucket_id = ?1 AND path = ?2 AND superseded_by IS NULL",
            vec![text(bucket_id), text(path)],
        )
        .await?;
    let Some(row) = rows.next().await? else {
        return Ok(None);
    };
    Ok(Some(Head {
        id: row.text(0)?,
        is_binding: row.text(1)? == "binding",
        size_bytes: row.i64(2)?,
    }))
}

/// Live logical bytes of a bucket: the sizes of its live binding heads,
/// counted once per path however many paths share a blob.
pub(crate) async fn live_bytes_conn(
    conn: &TrackedConnection,
    bucket_id: &str,
) -> Result<i64, DbError> {
    let mut rows = conn
        .query(
            "SELECT COALESCE(SUM(size_bytes), 0) FROM bucket_objects
              WHERE bucket_id = ?1 AND kind = 'binding' AND superseded_by IS NULL",
            vec![text(bucket_id)],
        )
        .await?;
    match rows.next().await? {
        Some(row) => row.i64(0),
        None => Ok(0),
    }
}

pub(crate) fn now_ms() -> i64 {
    chrono::Utc::now().timestamp_millis()
}

pub(crate) fn text(value: &str) -> Value {
    Value::Text(value.to_string())
}

pub(crate) fn opt_text(value: Option<&str>) -> Value {
    value.map_or(Value::Null, text)
}

pub(crate) fn int(value: i64) -> Value {
    Value::Integer(value)
}

pub(crate) fn opt_int(value: Option<i64>) -> Value {
    value.map_or(Value::Null, Value::Integer)
}

pub(crate) fn to_i64(value: u64, what: &str) -> Result<i64, BucketError> {
    i64::try_from(value).map_err(|_| BucketError::Invalid(format!("{what} is too large")))
}
