use cairn_common::authorization::AuthorityAction;
use cairn_common::buckets::BucketPath;

use super::authorize::{authorize, Ask};
use super::events::GrantScope;
use super::{int, load_bucket, text, BucketActor, BucketError, BucketService};
use cairn_core_base::storage::{LocalDb, RowExt};

pub const MAX_PAGE: u32 = 1000;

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

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BucketListing {
    pub entries: Vec<BucketEntry>,
    pub next_after: Option<String>,
    pub sensitivity: cairn_common::buckets::Sensitivity,
}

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

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BucketSummary {
    pub id: String,
    pub name: String,
    pub address: String,
    pub max_bytes: i64,
    pub used_bytes: i64,
    pub sensitivity: String,
    pub retention_days: u32,
    pub created_at: i64,
}

impl BucketService<'_> {
    pub async fn resolve_thread(
        &self,
        project_key: &str,
        home: &cairn_uri::ThreadHome,
    ) -> Result<String, BucketError> {
        let db = self.orch.db.for_project(project_key).await;
        cairn_core_base::threads::address::resolve_thread_home(&db, project_key, home)
            .await?
            .map(|resolved| resolved.thread_id)
            .ok_or_else(|| {
                BucketError::NotFound(format!(
                    "no thread is named {}",
                    cairn_uri::build_thread_uri(project_key, home)
                ))
            })
    }

    pub async fn resolve(
        &self,
        project_key: &str,
        home: &cairn_uri::ThreadHome,
        name: &str,
    ) -> Result<String, BucketError> {
        let thread_id = self.resolve_thread(project_key, home).await?;
        self.db()
            .query_opt(
                "SELECT id FROM buckets WHERE thread_id = ?1 AND name = ?2 AND deleted_at IS NULL",
                vec![text(&thread_id), text(name)],
                |row| row.text(0),
            )
            .await?
            .ok_or_else(|| {
                BucketError::NotFound(format!(
                    "{} has no live bucket named {name}; its buckets are listed at {}",
                    cairn_uri::build_thread_uri(project_key, home),
                    cairn_uri::build_thread_buckets_uri(project_key, home)
                ))
            })
    }

    pub async fn attachment_place(
        &self,
        project_key: &str,
        uri: &str,
    ) -> Result<(cairn_common::bucket_place::BucketPlace, String), BucketError> {
        let not_bucket = || {
            BucketError::Invalid(format!(
                "`{uri}` is not a bucket address: attach cairn://p/<project>/<thread>/buckets/<name>[/<path>]"
            ))
        };
        let resource = cairn_uri::parse_uri(uri).ok_or_else(not_bucket)?;
        let resource =
            cairn_uri::delegate_thread_descendant(resource).map_err(BucketError::Invalid)?;
        let cairn_uri::CairnResource::ThreadBucket {
            project,
            home,
            bucket,
            path,
        } = resource
        else {
            return Err(not_bucket());
        };
        if !project.eq_ignore_ascii_case(project_key) {
            return Err(BucketError::Refused(format!(
                "`{uri}` is in project {project}; a bucket is attached only within its own project, and cross-project access waits on cairn/9186"
            )));
        }
        let id = self.resolve(&project, &home, &bucket).await?;
        let bucket = super::load_live_bucket(self.db(), &id).await?;
        Ok((bucket.place(&path)?, bucket.address_at(&path)))
    }

    pub async fn list_buckets(
        &self,
        actor: &BucketActor,
        thread_id: &str,
    ) -> Result<Vec<BucketSummary>, BucketError> {
        let ids = self
            .db()
            .query_all(
                "SELECT id FROM buckets WHERE thread_id = ?1 AND deleted_at IS NULL ORDER BY name",
                vec![text(thread_id)],
                |row| row.text(0),
            )
            .await?;
        let facts = match actor.run() {
            Some(run) => Some(
                crate::authorization::holder::holder_facts_for_run(self.orch, &run.run_id)
                    .await
                    .map_err(BucketError::Refused)?,
            ),
            None if actor.is_operator() => None,
            None => return Err(BucketError::Refused("no run acts here".into())),
        };
        let mut summaries = Vec::new();
        for id in ids {
            let bucket = load_bucket(self.db(), &id).await?;
            let visible = match &facts {
                None => true,
                Some(facts) if facts.thread_id.as_deref() == Some(bucket.thread_id.as_str()) => {
                    true
                }
                Some(facts) => crate::authorization::buckets::reads_inside(
                    &self.orch.db.local,
                    facts,
                    &bucket.place(&[])?,
                )
                .await
                .map_err(BucketError::Unavailable)?,
            };
            if !visible {
                continue;
            }
            let (used_bytes, sensitivity, created_at) = {
                let id = bucket.id.clone();
                self.db()
                    .read(move |conn| {
                        let id = id.clone();
                        Box::pin(async move {
                            let used = super::live_bytes_conn(conn, &id).await?;
                            let mut rows = conn
                                .query(
                                    "SELECT sensitivity, created_at FROM buckets WHERE id = ?1",
                                    vec![text(&id)],
                                )
                                .await?;
                            let row = rows.next().await?.ok_or_else(|| {
                                cairn_core_base::storage::DbError::Row(format!(
                                    "bucket {id} vanished"
                                ))
                            })?;
                            Ok((used, row.text(0)?, row.i64(1)?))
                        })
                    })
                    .await?
            };
            summaries.push(BucketSummary {
                id: bucket.id.clone(),
                name: bucket.name.as_str().to_string(),
                address: bucket.address(),
                max_bytes: bucket.max_bytes,
                used_bytes,
                sensitivity,
                retention_days: bucket.retention.superseded_blob_retention_days,
                created_at,
            });
        }
        Ok(summaries)
    }

    pub async fn entry(
        &self,
        actor: &BucketActor,
        bucket_id: &str,
        path: &BucketPath,
    ) -> Result<Option<BucketEntry>, BucketError> {
        self.authorize_read(actor, bucket_id, &path.segments())
            .await?;
        live_entry(self.db(), bucket_id, path.as_str()).await
    }

    pub async fn head_entry(
        &self,
        bucket_id: &str,
        path: &BucketPath,
    ) -> Result<Option<BucketEntry>, BucketError> {
        live_entry(self.db(), bucket_id, path.as_str()).await
    }

    pub async fn list(
        &self,
        actor: &BucketActor,
        bucket_id: &str,
        prefix: &[String],
        after: Option<&str>,
        limit: u32,
    ) -> Result<BucketListing, BucketError> {
        cairn_uri::bucket::validate_segments(prefix).map_err(BucketError::Invalid)?;
        let limit = limit.clamp(1, MAX_PAGE);
        self.authorize_read(actor, bucket_id, prefix).await?;
        let sensitivity = self
            .db()
            .query_opt(
                "SELECT sensitivity FROM buckets WHERE id = ?1",
                vec![text(bucket_id)],
                |row| row.text(0),
            )
            .await?
            .ok_or_else(|| BucketError::NotFound("no bucket has that id".into()))?;
        let sensitivity = cairn_common::buckets::Sensitivity::parse(&sensitivity)
            .map_err(BucketError::Unavailable)?;
        let prefix = if prefix.is_empty() {
            String::new()
        } else {
            format!("{}/", prefix.join("/"))
        };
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
            sensitivity,
        })
    }

    pub async fn history(
        &self,
        actor: &BucketActor,
        bucket_id: &str,
        path: &BucketPath,
    ) -> Result<Vec<HistoryEntry>, BucketError> {
        self.authorize_read(actor, bucket_id, &path.segments())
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

    pub(super) async fn authorize_read(
        &self,
        actor: &BucketActor,
        bucket_id: &str,
        path: &[String],
    ) -> Result<(), BucketError> {
        let bucket = load_bucket(self.db(), bucket_id).await?;
        let attempt = uuid::Uuid::new_v4().to_string();
        let scope = GrantScope {
            bucket_id: bucket.id.clone(),
            bucket_uri: bucket.address(),
            path: (!path.is_empty()).then(|| path.join("/")),
            method: "GET",
            sha256: None,
            size: None,
            content_key: None,
            holder: None,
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
        .map(|_| ())
    }
}
