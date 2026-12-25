mod actor;
mod authorize;
mod commit;
mod delete;
mod events;
pub mod gc;
mod list;
mod projection;
mod store;
#[cfg(any(test, feature = "test-utils"))]
pub mod testing;
mod tickets;
mod transfer;

#[cfg(test)]
pub(crate) mod tests;

use std::sync::Arc;

use cairn_common::bucket_place::BucketPlace;
use cairn_common::buckets::{BucketName, BucketPath, RetentionPolicy};
use cairn_db::turso::Value;
use cairn_uri::ThreadHome;

use crate::orchestrator::Orchestrator;
use cairn_core_base::storage::{DbError, LocalDb, RowExt, TrackedConnection};

pub use actor::{scope_executor_relay, BucketActor, ExecutorRelayBinding};
pub use commit::Committed;
pub use events::GrantHolder;
pub use list::{BucketEntry, BucketListing, BucketSummary, HistoryEntry};
pub use projection::{BucketProjectionSnapshot, BucketProjectionSnapshotFile};
pub use store::BucketBlobStore;
pub use tickets::{MintedTicket, Ticket, TicketTarget};
pub use transfer::{DownloadGrant, Transfer, UploadGrant};

pub(crate) use store::install as install_store;

pub const PRESIGN_TTL_SECS: u64 = 900;
pub const PRESIGNED_TICKET_TTL_MS: i64 = 120_000;
pub const COMMIT_GRACE_MS: i64 = 5 * 60_000;
pub const LEASE_GRACE_MS: i64 = 60 * 60_000;

#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum BucketError {
    #[error("{0}")]
    Refused(String),
    #[error("{0}")]
    ApprovalRequired(String),
    #[error("{0}")]
    NotFound(String),
    #[error("{0}")]
    Invalid(String),
    #[error("{0}")]
    Conflict(String),
    #[error("{0}")]
    OverQuota(String),
    #[error("{0}")]
    Unverified(String),
    #[error("{0}")]
    Retry(String),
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

pub struct BucketService<'a> {
    orch: &'a Orchestrator,
    store: Arc<BucketBlobStore>,
    holder: Option<GrantHolder>,
}

impl Orchestrator {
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
    #[doc(hidden)]
    pub fn new(orch: &'a Orchestrator, store: Arc<BucketBlobStore>) -> Self {
        Self {
            orch,
            store,
            holder: None,
        }
    }

    pub(crate) fn with_holder(mut self, holder: Option<GrantHolder>) -> Self {
        self.holder = holder;
        self
    }

    pub fn store(&self) -> &Arc<BucketBlobStore> {
        &self.store
    }

    fn db(&self) -> &Arc<LocalDb> {
        &self.orch.db.local
    }
}

#[derive(Debug, Clone)]
pub(crate) struct Bucket {
    pub id: String,
    pub project_id: String,
    pub thread_id: String,
    pub name: BucketName,
    pub max_bytes: i64,
    pub retention: RetentionPolicy,
    pub deleted_at: Option<i64>,
    pub project_key: String,
    pub home: ThreadHome,
}

impl Bucket {
    pub fn place(&self, path: &[String]) -> Result<BucketPlace, BucketError> {
        BucketPlace::new(
            self.project_id.clone(),
            self.thread_id.clone(),
            self.id.clone(),
            path.to_vec(),
        )
        .map_err(BucketError::Invalid)
    }

    pub fn address(&self) -> String {
        self.address_at(&[])
    }

    pub fn path_address(&self, path: &BucketPath) -> String {
        self.address_at(&path.segments())
    }

    pub fn address_at(&self, path: &[String]) -> String {
        cairn_uri::build_thread_bucket_uri(&self.project_key, &self.home, self.name.as_str(), path)
    }
}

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
            "SELECT id, thread_id, name, max_bytes, retention_policy_json, deleted_at, project_id
               FROM buckets WHERE id = ?1",
            vec![text(id)],
        )
        .await?;
    let Some(row) = rows.next().await? else {
        return Ok(None);
    };
    let (id, thread_id, name, max_bytes, retention, deleted_at, project_id) = (
        row.text(0)?,
        row.text(1)?,
        row.text(2)?,
        row.i64(3)?,
        row.text(4)?,
        row.opt_i64(5)?,
        row.text(6)?,
    );
    drop(rows);
    let name = BucketName::parse(&name).map_err(DbError::Row)?;
    let retention: RetentionPolicy = serde_json::from_str(&retention)
        .map_err(|error| DbError::Row(format!("bucket {id} retention policy: {error}")))?;
    let (project_key, home) = cairn_db::lineage::home_for_thread_conn(conn, &thread_id)
        .await?
        .ok_or_else(|| DbError::Row(format!("bucket {id}'s thread is missing")))?;
    Ok(Some(Bucket {
        id,
        project_id,
        thread_id,
        name,
        max_bytes,
        retention,
        deleted_at,
        project_key,
        home,
    }))
}

pub(crate) async fn load_live_bucket(db: &LocalDb, id: &str) -> Result<Bucket, BucketError> {
    let bucket = load_bucket(db, id).await?;
    if bucket.deleted_at.is_some() {
        return Err(BucketError::NotFound(format!(
            "bucket {} was deleted: nothing more is written to it, and its history is kept in the bucket index",
            bucket.address()
        )));
    }
    Ok(bucket)
}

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

#[doc(hidden)]
pub fn text(value: &str) -> Value {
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
