//! Reading a bucket: its live bindings, and one path's whole chain.

use cairn_common::authorization::AuthorityAction;
use cairn_common::buckets::BucketPath;

use super::authorize::{authorize, Ask};
use super::events::GrantScope;
use super::{int, load_bucket, text, BucketActor, BucketError, BucketService};
use cairn_core_base::storage::{LocalDb, RowExt};

/// The most entries one listing page returns.
pub const MAX_PAGE: u32 = 1000;

/// One live binding.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BucketEntry {
    pub object_id: String,
    pub path: String,
    pub sha256: String,
    pub size_bytes: i64,
    pub content_type: Option<String>,
    pub creator_principal_json: String,
    pub run_id: Option<String>,
    pub job_id: Option<String>,
    pub issue_uri: Option<String>,
    pub commit_sha: Option<String>,
    pub created_at: i64,
}

/// One page of live bindings, in path order.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BucketListing {
    pub entries: Vec<BucketEntry>,
    /// Pass as `after` for the next page; `None` on the last.
    pub next_after: Option<String>,
}

/// One row of a path's chain, oldest first.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct HistoryEntry {
    pub object_id: String,
    pub tombstone: bool,
    pub sha256: Option<String>,
    pub size_bytes: i64,
    pub content_type: Option<String>,
    pub creator_principal_json: String,
    pub creator_appearance_json: String,
    pub run_id: Option<String>,
    pub job_id: Option<String>,
    pub issue_uri: Option<String>,
    pub commit_sha: Option<String>,
    pub upload_id: Option<String>,
    pub created_at: i64,
    pub superseded_by: Option<String>,
    pub superseded_at: Option<i64>,
}

const ENTRY_COLUMNS: &str = "id, path, sha256, size_bytes, content_type, creator_principal_json, \
     run_id, job_id, issue_uri, commit_sha, created_at";

fn entry(row: &cairn_db::turso::Row) -> cairn_core_base::storage::DbResult<BucketEntry> {
    Ok(BucketEntry {
        object_id: row.text(0)?,
        path: row.text(1)?,
        sha256: row.text(2)?,
        size_bytes: row.i64(3)?,
        content_type: row.opt_text(4)?,
        creator_principal_json: row.text(5)?,
        run_id: row.opt_text(6)?,
        job_id: row.opt_text(7)?,
        issue_uri: row.opt_text(8)?,
        commit_sha: row.opt_text(9)?,
        created_at: row.i64(10)?,
    })
}

/// The live binding at `path`, if one is.
pub(crate) async fn live_entry(
    db: &LocalDb,
    bucket_id: &str,
    path: &str,
) -> Result<Option<BucketEntry>, BucketError> {
    Ok(db
        .query_opt(
            format!(
                "SELECT {ENTRY_COLUMNS} FROM bucket_objects
                  WHERE bucket_id = ?1 AND path = ?2 AND superseded_by IS NULL AND kind = 'binding'"
            ),
            vec![text(bucket_id), text(path)],
            entry,
        )
        .await?)
}

impl BucketService<'_> {
    /// Live bindings whose path starts with `prefix` (empty, or a canonical
    /// path optionally ending in `/`), after `after`, at most `limit`.
    pub async fn list(
        &self,
        actor: &BucketActor,
        bucket_id: &str,
        prefix: &str,
        after: Option<&str>,
        limit: u32,
    ) -> Result<BucketListing, BucketError> {
        let prefix = BucketPath::parse_prefix(prefix).map_err(BucketError::Invalid)?;
        let limit = limit.clamp(1, MAX_PAGE);
        self.authorize_read(actor, bucket_id, None).await?;
        let mut entries = self
            .db()
            .query_all(
                format!(
                    "SELECT {ENTRY_COLUMNS} FROM bucket_objects
                      WHERE bucket_id = ?1 AND superseded_by IS NULL AND kind = 'binding'
                        AND substr(path, 1, length(?2)) = ?2 AND path > ?3
                      ORDER BY path LIMIT ?4"
                ),
                vec![
                    text(bucket_id),
                    text(&prefix),
                    text(after.unwrap_or("")),
                    int(i64::from(limit) + 1),
                ],
                entry,
            )
            .await?;
        let next_after = (entries.len() > limit as usize).then(|| {
            entries.truncate(limit as usize);
            entries.last().map(|entry| entry.path.clone())
        });
        Ok(BucketListing {
            entries,
            next_after: next_after.flatten(),
        })
    }

    /// Every row of `path`'s chain, oldest first, tombstones included.
    pub async fn history(
        &self,
        actor: &BucketActor,
        bucket_id: &str,
        path: &str,
    ) -> Result<Vec<HistoryEntry>, BucketError> {
        let path = BucketPath::parse(path).map_err(BucketError::Invalid)?;
        self.authorize_read(actor, bucket_id, Some(path.as_str()))
            .await?;
        Ok(self
            .db()
            .query_all(
                "SELECT id, kind, sha256, size_bytes, content_type, creator_principal_json,
                        creator_appearance_json, run_id, job_id, issue_uri, commit_sha, upload_id,
                        created_at, superseded_by, superseded_at
                   FROM bucket_objects WHERE bucket_id = ?1 AND path = ?2
                  ORDER BY created_at, id",
                vec![text(bucket_id), text(path.as_str())],
                |row| {
                    Ok(HistoryEntry {
                        object_id: row.text(0)?,
                        tombstone: row.text(1)? == "tombstone",
                        sha256: row.opt_text(2)?,
                        size_bytes: row.i64(3)?,
                        content_type: row.opt_text(4)?,
                        creator_principal_json: row.text(5)?,
                        creator_appearance_json: row.text(6)?,
                        run_id: row.opt_text(7)?,
                        job_id: row.opt_text(8)?,
                        issue_uri: row.opt_text(9)?,
                        commit_sha: row.opt_text(10)?,
                        upload_id: row.opt_text(11)?,
                        created_at: row.i64(12)?,
                        superseded_by: row.opt_text(13)?,
                        superseded_at: row.opt_i64(14)?,
                    })
                },
            )
            .await?)
    }

    /// Reads cover deleted buckets too: their bindings stay as history.
    async fn authorize_read(
        &self,
        actor: &BucketActor,
        bucket_id: &str,
        path: Option<&str>,
    ) -> Result<(), BucketError> {
        let bucket = load_bucket(self.db(), bucket_id).await?;
        let attempt = uuid::Uuid::new_v4().to_string();
        let scope = GrantScope {
            bucket_id: bucket.id.clone(),
            bucket_uri: bucket.uri(),
            path: path.map(str::to_string),
            method: "GET",
            sha256: None,
            size: None,
        };
        authorize(
            self.orch,
            actor,
            Ask {
                bucket: &bucket,
                path,
                action: AuthorityAction::Read,
                mutation: None,
                grant_id: &attempt,
                scope: &scope,
            },
        )
        .await
    }
}
