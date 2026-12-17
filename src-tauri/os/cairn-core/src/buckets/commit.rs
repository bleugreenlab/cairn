//! Committing an upload lease: verify, promote, bind.
//!
//! [`BucketService::commit`] runs in a fixed order. The lease must be open,
//! unexpired and held by the same principal *and* the same job, so a
//! binding's run, issue and commit are always the uploading run's. The actor
//! is authorized again for the lease's mutation. Verification and promotion
//! run outside any transaction and branch on the lease's `upload_mode`, fixed
//! at `begin_upload`, never on what `bucket_blobs` holds now: a `staged`
//! lease is always verified from its own staging key, even when the blob is
//! already inventoried, so a lease that uploaded nothing cannot bind another
//! bucket's blob. Then one exclusive transaction refuses a sha GC is
//! collecting, inventories the blob, checks the quota on live logical bytes,
//! and supersedes the path's head with the new binding. The staging key is
//! deleted on commit and on refusal.

use cairn_common::authorization::{AuthorityAction, AuthorityMutation};
use cairn_common::buckets::BucketPath;
use sha2::{Digest, Sha256};

use super::authorize::{authorize_commit, Ask};
use super::events::GrantScope;
use super::{
    head_conn, int, live_bytes_conn, load_bucket_conn, load_live_bucket, now_ms, opt_text, text,
    Bucket, BucketActor, BucketError, BucketService, Head,
};
use cairn_core_base::storage::{DbError, LocalDb, RowExt, TrackedConnection};

/// One `bucket_uploads` row.
#[derive(Debug, Clone)]
pub(crate) struct Lease {
    pub id: String,
    pub bucket_id: String,
    pub path: String,
    pub mutation: AuthorityMutation,
    pub sha256: String,
    pub size_bytes: i64,
    pub content_type: Option<String>,
    pub principal_json: String,
    pub job_id: Option<String>,
    pub expires_at: i64,
    /// `upload_mode = 'staged'`; otherwise `already_present`.
    pub staged: bool,
    pub state: String,
    pub authorized_grant_id: Option<String>,
}

impl Lease {
    fn scope(&self, bucket_uri: String) -> GrantScope {
        GrantScope {
            bucket_id: self.bucket_id.clone(),
            bucket_uri,
            path: Some(self.path.clone()),
            method: if self.staged { "PUT" } else { "BIND" },
            sha256: Some(self.sha256.clone()),
            size: u64::try_from(self.size_bytes).ok(),
        }
    }
}

/// What a commit bound.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Committed {
    pub object_id: String,
    pub path: String,
    pub sha256: String,
    pub size_bytes: i64,
    /// The head this binding superseded, when the path had one.
    pub superseded: Option<String>,
}

fn mutation_str(mutation: AuthorityMutation) -> &'static str {
    mutation.as_str()
}

pub(crate) async fn insert_lease_conn(
    conn: &TrackedConnection,
    lease: &Lease,
    now: i64,
) -> Result<(), DbError> {
    conn.execute(
        "INSERT INTO bucket_uploads
           (id, bucket_id, path, mutation, sha256, size_bytes, content_type, principal_json,
            job_id, created_at, expires_at, upload_mode, state, authorized_grant_id)
         VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12, 'open', ?13)",
        vec![
            text(&lease.id),
            text(&lease.bucket_id),
            text(&lease.path),
            text(mutation_str(lease.mutation)),
            text(&lease.sha256),
            int(lease.size_bytes),
            opt_text(lease.content_type.as_deref()),
            text(&lease.principal_json),
            opt_text(lease.job_id.as_deref()),
            int(now),
            int(lease.expires_at),
            text(if lease.staged {
                "staged"
            } else {
                "already_present"
            }),
            opt_text(lease.authorized_grant_id.as_deref()),
        ],
    )
    .await?;
    Ok(())
}

pub(crate) async fn load_lease(db: &LocalDb, id: &str) -> Result<Option<Lease>, BucketError> {
    let id = id.to_string();
    Ok(db
        .query_opt(
            "SELECT id, bucket_id, path, mutation, sha256, size_bytes, content_type,
                    principal_json, job_id, expires_at, upload_mode, state, authorized_grant_id
               FROM bucket_uploads WHERE id = ?1",
            vec![text(&id)],
            |row| {
                let mutation = match row.text(3)?.as_str() {
                    "create" => AuthorityMutation::Create,
                    _ => AuthorityMutation::Update,
                };
                Ok(Lease {
                    id: row.text(0)?,
                    bucket_id: row.text(1)?,
                    path: row.text(2)?,
                    mutation,
                    sha256: row.text(4)?,
                    size_bytes: row.i64(5)?,
                    content_type: row.opt_text(6)?,
                    principal_json: row.text(7)?,
                    job_id: row.opt_text(8)?,
                    expires_at: row.i64(9)?,
                    staged: row.text(10)? == "staged",
                    state: row.text(11)?,
                    authorized_grant_id: row.opt_text(12)?,
                })
            },
        )
        .await?)
}

/// Refuse an actor that is not the lease's holder: the same principal from
/// the same job.
pub(crate) fn check_holder(actor: &BucketActor, lease: &Lease) -> Result<(), BucketError> {
    if actor.principal_json() == lease.principal_json && actor.job_id() == lease.job_id.as_deref() {
        return Ok(());
    }
    Err(BucketError::Refused(format!(
        "upload lease {} belongs to the run and job that began it; {} may not use it",
        lease.id,
        actor.describe()
    )))
}

/// End an open lease as refused.
pub(crate) async fn mark_refused(db: &LocalDb, id: &str) {
    if let Err(error) = db
        .execute(
            "UPDATE bucket_uploads SET state = 'refused' WHERE id = ?1 AND state = 'open'",
            vec![text(id)],
        )
        .await
    {
        log::warn!("buckets: lease {id} was not marked refused: {error}");
    }
}

/// Whether `mutation` fits the head of `path`'s chain: create needs no live
/// binding, update needs one.
pub(crate) fn check_mutation(
    head: Option<&Head>,
    mutation: AuthorityMutation,
    path_uri: &str,
) -> Result<(), BucketError> {
    let live = head.is_some_and(|head| head.is_binding);
    match mutation {
        AuthorityMutation::Create if live => Err(BucketError::Conflict(format!(
            "{path_uri} is already bound; replace it with an update"
        ))),
        AuthorityMutation::Update if !live => Err(BucketError::Conflict(format!(
            "nothing is bound at {path_uri} to update; bind it with a create"
        ))),
        _ => Ok(()),
    }
}

/// Whether binding `size` bytes at a path whose head is `head` keeps the
/// bucket's live logical bytes within its quota.
pub(crate) fn check_quota(
    bucket: &Bucket,
    live_bytes: i64,
    head: Option<&Head>,
    size: i64,
) -> Result<(), BucketError> {
    let replaced = head
        .filter(|head| head.is_binding)
        .map_or(0, |head| head.size_bytes);
    // Widened, so a declared size near i64::MAX can neither overflow nor
    // wrap below the quota.
    let after = i128::from(live_bytes) - i128::from(replaced) + i128::from(size);
    if after > i128::from(bucket.max_bytes) {
        return Err(BucketError::OverQuota(format!(
            "bucket {} holds {live_bytes} of its {} bytes; binding {size} bytes here would make it {after}",
            bucket.address(),
            bucket.max_bytes
        )));
    }
    Ok(())
}

/// The advisory mutation and quota check, before a lease or a promotion.
pub(crate) async fn precheck(
    db: &LocalDb,
    bucket: &Bucket,
    path: &BucketPath,
    mutation: AuthorityMutation,
    size: i64,
) -> Result<(), BucketError> {
    let (bucket_id, owned_path) = (bucket.id.clone(), path.as_str().to_string());
    let (head, live) = db
        .read(move |conn| {
            let (bucket_id, path) = (bucket_id.clone(), owned_path.clone());
            Box::pin(async move {
                Ok((
                    head_conn(conn, &bucket_id, &path).await?,
                    live_bytes_conn(conn, &bucket_id).await?,
                ))
            })
        })
        .await?;
    check_mutation(head.as_ref(), mutation, &bucket.path_address(path))?;
    check_quota(bucket, live, head.as_ref(), size)
}

impl BucketService<'_> {
    pub async fn commit_at(
        &self,
        actor: &BucketActor,
        upload_id: &str,
        bucket_id: &str,
        path: &BucketPath,
    ) -> Result<Committed, BucketError> {
        let lease = load_lease(self.db(), upload_id)
            .await?
            .ok_or_else(|| BucketError::NotFound("no upload lease has that id".into()))?;
        if lease.bucket_id != bucket_id || lease.path != path.as_str() {
            let leased = super::load_bucket(self.db(), &lease.bucket_id)
                .await
                .ok()
                .and_then(|bucket| {
                    BucketPath::from_stored(&lease.path)
                        .ok()
                        .map(|leased| bucket.path_address(&leased))
                })
                .unwrap_or_else(|| "another address".into());
            return Err(BucketError::Invalid(format!(
                "upload lease {upload_id} is for {leased}; commit it at that address"
            )));
        }
        self.commit(actor, upload_id).await
    }

    /// Verify and bind the bytes upload lease `upload_id` declared.
    pub async fn commit(
        &self,
        actor: &BucketActor,
        upload_id: &str,
    ) -> Result<Committed, BucketError> {
        let lease = load_lease(self.db(), upload_id)
            .await?
            .ok_or_else(|| BucketError::NotFound("no upload lease has that id".into()))?;
        let bucket = super::load_bucket(self.db(), &lease.bucket_id).await?;
        let scope = lease.scope(bucket.address());
        let path = BucketPath::from_stored(&lease.path).map_err(BucketError::Invalid)?;
        // A refusal of someone else's lease is journaled, and the lease is
        // left as it was: only its holder ends it.
        if let Err(error) = check_holder(actor, &lease) {
            return Err(self.refused(actor, &lease.id, &scope, &error).await);
        }
        // One commit of a lease runs at a time, from its snapshot to its
        // settlement: the snapshot key is the lease's, so an overlapping
        // attempt could replace the bytes this one hashed before it promotes
        // them. The lease is read again under the claim.
        let Some(_claim) = self.store.claim_commit(&lease.id) else {
            let error = BucketError::Retry(format!(
                "upload lease {upload_id} is already being committed; commit again once that settles"
            ));
            return Err(self.refused(actor, &lease.id, &scope, &error).await);
        };
        let lease = load_lease(self.db(), upload_id)
            .await?
            .ok_or_else(|| BucketError::NotFound("no upload lease has that id".into()))?;
        if lease.state != "open" {
            let error = BucketError::Conflict(format!(
                "upload lease {upload_id} is already {}",
                lease.state
            ));
            return Err(self.refused(actor, &lease.id, &scope, &error).await);
        }
        if lease.expires_at < now_ms() {
            let error = BucketError::Conflict(format!(
                "upload lease {upload_id} expired; begin the upload again"
            ));
            return Err(self.fail(actor, &lease, &scope, error).await);
        }
        let bucket = match load_live_bucket(self.db(), &lease.bucket_id).await {
            Ok(bucket) => bucket,
            Err(error) => return Err(self.fail(actor, &lease, &scope, error).await),
        };
        // WHY: holder facts are read again here, so an issue that resolved or moved, or
        // a thread that closed, since the lease was minted binds nothing.
        let authorized = authorize_commit(
            self.orch,
            actor,
            Ask {
                bucket: &bucket,
                path: &path.segments(),
                action: AuthorityAction::Write,
                mutation: Some(lease.mutation),
                grant_id: &lease.id,
                scope: &scope,
            },
            lease.authorized_grant_id.as_deref(),
        )
        .await;
        match authorized {
            Ok(()) => {}
            Err(BucketError::ApprovalRequired(reason)) => {
                let error = BucketError::Refused(format!(
                    "upload lease {upload_id} no longer covers this write, so nothing was bound: {reason}"
                ));
                return Err(self.fail(actor, &lease, &scope, error).await);
            }
            Err(error @ (BucketError::Unavailable(_) | BucketError::Retry(_))) => {
                return Err(error)
            }
            Err(error) => {
                mark_refused(self.db(), &lease.id).await;
                self.delete_staging(&lease).await;
                return Err(error);
            }
        }
        // Bytes that could not be bound are not promoted.
        if let Err(error) =
            precheck(self.db(), &bucket, &path, lease.mutation, lease.size_bytes).await
        {
            return Err(self.fail(actor, &lease, &scope, error).await);
        }
        let verified = if lease.staged {
            self.verify_and_promote(&lease).await
        } else {
            self.verify_present(&lease).await
        };
        match verified {
            Ok(()) => {}
            Err(error @ BucketError::Unverified(_)) => {
                return Err(self.fail(actor, &lease, &scope, error).await)
            }
            Err(error @ BucketError::Retry(_)) => {
                return Err(self.refused(actor, &lease.id, &scope, &error).await)
            }
            // Storage that could not answer leaves the lease open to retry.
            Err(error) => return Err(error),
        }

        let commit_sha = match actor.run() {
            Some(run) => crate::runs::branch::resolve_current_for_run(self.orch, &run.run_id)
                .await
                .map(|coordinate| coordinate.commit_id)
                .map_err(|error| {
                    log::debug!("buckets: no commit for run {}: {error}", run.run_id);
                })
                .ok(),
            None => None,
        };
        let bound = self.bind(actor, &bucket, &lease, commit_sha).await?;
        match bound {
            Ok(committed) => {
                self.delete_staging(&lease).await;
                Ok(committed)
            }
            // GC holds the blob: the lease stays open and its staged bytes
            // stay, so the same commit succeeds once collection is over.
            Err(error @ BucketError::Retry(_)) => {
                Err(self.refused(actor, &lease.id, &scope, &error).await)
            }
            Err(error) => Err(self.fail(actor, &lease, &scope, error).await),
        }
    }

    /// A staged lease: its staging object must hold exactly the declared
    /// bytes. The lease's presigned URL can still replace staging, so it is
    /// read once, by a copy to the lease's snapshot key that only the
    /// orchestrator writes; the snapshot is what is hashed in full and what
    /// becomes the blob.
    async fn verify_and_promote(&self, lease: &Lease) -> Result<(), BucketError> {
        let backend = self.store.backend();
        let staging = self.store.staging_key(&lease.id);
        let snapshot = self.store.snapshot_key(&lease.id);
        let size = u64::try_from(lease.size_bytes).unwrap_or_default();
        let mismatch = || {
            BucketError::Unverified(format!(
                "the uploaded bytes are not the {size} bytes hashing to {} this lease declared",
                lease.sha256
            ))
        };
        let nothing = || {
            BucketError::Unverified(
                "nothing was uploaded for this lease: send the bytes to its transfer first".into(),
            )
        };
        let Some(meta) = backend.head(&staging).await? else {
            return Err(nothing());
        };
        if meta.length != size {
            return Err(mismatch());
        }
        match backend.copy(&staging, &snapshot).await {
            Ok(()) => {}
            Err(error) if error.is_not_found() => return Err(nothing()),
            Err(error) => return Err(error.into()),
        }
        {
            let _permit =
                self.store.verifications().acquire().await.map_err(|_| {
                    BucketError::Unavailable("verification is shutting down".into())
                })?;
            let Some(mut stream) = backend.get_stream(&snapshot).await? else {
                return Err(mismatch());
            };
            let mut digest = Sha256::new();
            let mut read = 0u64;
            use futures_util::StreamExt;
            while let Some(chunk) = stream.next().await {
                let chunk = chunk?;
                read = read.saturating_add(chunk.len() as u64);
                digest.update(&chunk);
            }
            if read != size || format!("{:x}", digest.finalize()) != lease.sha256 {
                return Err(mismatch());
            }
        }
        // Every promoter of a sha copies a snapshot it hashed itself, so a
        // racing promoter writes the same content.
        let blob = self.store.blob_key(&lease.sha256)?;
        if backend.head(&blob).await?.map(|meta| meta.length) != Some(size) {
            backend.copy(&snapshot, &blob).await?;
        }
        match backend.head(&blob).await? {
            Some(meta) if meta.length == size => Ok(()),
            _ => Err(BucketError::Unavailable(
                "the promoted blob could not be read back; commit again".into(),
            )),
        }
    }

    /// An `already_present` lease: the inventory and the stored blob must
    /// both hold the declared size.
    async fn verify_present(&self, lease: &Lease) -> Result<(), BucketError> {
        let inventoried = self
            .db()
            .query_opt(
                "SELECT state, size_bytes FROM bucket_blobs WHERE sha256 = ?1",
                vec![text(&lease.sha256)],
                |row| Ok((row.text(0)?, row.i64(1)?)),
            )
            .await?;
        if inventoried
            .as_ref()
            .is_some_and(|(state, _)| state == "collecting")
        {
            return Err(BucketError::Retry(
                "that blob is being garbage-collected; commit again in a minute".into(),
            ));
        }
        if inventoried.map(|(_, size)| size) != Some(lease.size_bytes) {
            return Err(BucketError::Unverified(format!(
                "the bucket does not hold {} at {} bytes; upload the bytes instead",
                lease.sha256, lease.size_bytes
            )));
        }
        let size = u64::try_from(lease.size_bytes).unwrap_or_default();
        match self
            .store
            .backend()
            .head(&self.store.blob_key(&lease.sha256)?)
            .await?
        {
            Some(meta) if meta.length == size => Ok(()),
            _ => Err(BucketError::Unverified(format!(
                "the stored blob {} is missing or not {size} bytes",
                lease.sha256
            ))),
        }
    }

    /// The binding transaction. `Ok(Err(..))` is a refusal decided before
    /// anything was written.
    async fn bind(
        &self,
        actor: &BucketActor,
        bucket: &Bucket,
        lease: &Lease,
        commit_sha: Option<String>,
    ) -> Result<Result<Committed, BucketError>, BucketError> {
        let now = now_ms();
        let run = actor.run().cloned();
        let (principal_json, appearance_json) = (actor.principal_json(), actor.appearance_json());
        let (lease, bucket) = (lease.clone(), bucket.clone());
        Ok(self
            .db()
            .exclusive(move |conn| {
                let (lease, bucket, run, commit_sha) =
                    (lease.clone(), bucket.clone(), run.clone(), commit_sha.clone());
                let (principal_json, appearance_json) =
                    (principal_json.clone(), appearance_json.clone());
                Box::pin(async move {
                    let mut rows = conn
                        .query(
                            "SELECT state, size_bytes FROM bucket_blobs WHERE sha256 = ?1",
                            vec![text(&lease.sha256)],
                        )
                        .await?;
                    let blob = match rows.next().await? {
                        Some(row) => Some((row.text(0)?, row.i64(1)?)),
                        None => None,
                    };
                    drop(rows);
                    match &blob {
                        Some((state, _)) if state == "collecting" => {
                            return Ok(Err(BucketError::Retry(
                                "that blob is being garbage-collected; commit again in a minute"
                                    .into(),
                            )))
                        }
                        Some((_, size)) if *size != lease.size_bytes => {
                            return Ok(Err(BucketError::Unverified(format!(
                                "the bucket inventory holds {} at {size} bytes, not {}",
                                lease.sha256, lease.size_bytes
                            ))))
                        }
                        _ => {}
                    }
                    let state = conn
                        .query(
                            "SELECT state FROM bucket_uploads WHERE id = ?1",
                            vec![text(&lease.id)],
                        )
                        .await?
                        .next()
                        .await?
                        .map(|row| row.text(0))
                        .transpose()?;
                    if state.as_deref() != Some("open") {
                        return Ok(Err(BucketError::Conflict(format!(
                            "upload lease {} is already {}",
                            lease.id,
                            state.as_deref().unwrap_or("gone")
                        ))));
                    }
                    let current = load_bucket_conn(conn, &bucket.id).await?;
                    if current.as_ref().is_none_or(|current| current.deleted_at.is_some()) {
                        return Ok(Err(BucketError::NotFound(format!(
                            "bucket {} was deleted",
                            bucket.address()
                        ))));
                    }
                    let head = head_conn(conn, &bucket.id, &lease.path).await?;
                    let live = live_bytes_conn(conn, &bucket.id).await?;
                    let path_address = match BucketPath::from_stored(&lease.path) {
                        Ok(path) => bucket.path_address(&path),
                        Err(_) => lease.path.clone(),
                    };
                    if let Err(error) =
                        check_mutation(head.as_ref(), lease.mutation, &path_address)
                            .and_then(|()| {
                                check_quota(&bucket, live, head.as_ref(), lease.size_bytes)
                            })
                    {
                        return Ok(Err(error));
                    }

                    match blob {
                        None => {
                            conn.execute(
                                "INSERT INTO bucket_blobs (sha256, size_bytes, verified_at, state)
                                 VALUES (?1, ?2, ?3, 'present')",
                                vec![text(&lease.sha256), int(lease.size_bytes), int(now)],
                            )
                            .await?;
                        }
                        Some(_) if lease.staged => {
                            conn.execute(
                                "UPDATE bucket_blobs SET verified_at = ?2 WHERE sha256 = ?1",
                                vec![text(&lease.sha256), int(now)],
                            )
                            .await?;
                        }
                        Some(_) => {}
                    }
                    let object_id = uuid::Uuid::now_v7().to_string();
                    if let Some(head) = &head {
                        conn.execute(
                            "UPDATE bucket_objects SET superseded_by = ?2, superseded_at = ?3
                              WHERE id = ?1 AND superseded_by IS NULL",
                            vec![text(&head.id), text(&object_id), int(now)],
                        )
                        .await?;
                    }
                    conn.execute(
                        "INSERT INTO bucket_objects
                           (id, bucket_id, path, kind, sha256, size_bytes, content_type,
                            creator_principal_json, creator_appearance_json, run_id, job_id,
                            issue_uri, commit_sha, upload_id, created_at)
                         VALUES (?1, ?2, ?3, 'binding', ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12, ?13, ?14)",
                        vec![
                            text(&object_id),
                            text(&bucket.id),
                            text(&lease.path),
                            text(&lease.sha256),
                            int(lease.size_bytes),
                            opt_text(lease.content_type.as_deref()),
                            text(&principal_json),
                            text(&appearance_json),
                            opt_text(run.as_ref().map(|run| run.run_id.as_str())),
                            opt_text(run.as_ref().map(|run| run.job_id.as_str())),
                            opt_text(run.as_ref().and_then(|run| run.issue_uri.as_deref())),
                            opt_text(commit_sha.as_deref()),
                            text(&lease.id),
                            int(now),
                        ],
                    )
                    .await?;
                    conn.execute(
                        "UPDATE bucket_uploads SET state = 'committed' WHERE id = ?1",
                        vec![text(&lease.id)],
                    )
                    .await?;
                    Ok(Ok(Committed {
                        object_id,
                        path: lease.path.clone(),
                        sha256: lease.sha256.clone(),
                        size_bytes: lease.size_bytes,
                        superseded: head.map(|head| head.id),
                    }))
                })
            })
            .await?)
    }

    /// Refuse a lease its holder is committing: the lease ends refused, its
    /// staged bytes are deleted, and the refusal is journaled.
    async fn fail(
        &self,
        actor: &BucketActor,
        lease: &Lease,
        scope: &GrantScope,
        error: BucketError,
    ) -> BucketError {
        mark_refused(self.db(), &lease.id).await;
        self.delete_staging(lease).await;
        self.refused(actor, &lease.id, scope, &error).await
    }

    async fn delete_staging(&self, lease: &Lease) {
        if !lease.staged {
            return;
        }
        for key in self.store.lease_keys(&lease.id) {
            if let Err(error) = self.store.backend().delete(&key).await {
                // The stray sweep reaps it once the lease is no longer open.
                log::warn!(
                    "buckets: {key} for lease {} was not deleted: {error}",
                    lease.id
                );
            }
        }
    }
}
