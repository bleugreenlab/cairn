//! Upload leases and downloads: what a bucket transfer is granted.
//!
//! [`BucketService::begin_upload`] runs in a fixed order: authorize, the
//! advisory mutation and quota check, the lease (refused while GC is
//! collecting the sha), then the transfer and its `issued` row. The transfer
//! is [`Transfer::AlreadyPresent`] only when the sha is already bound in the
//! target bucket itself (a live head, or superseded within the bucket's
//! retention), which the actor was just authorized on. A sha present anywhere
//! else in the install never changes the answer: the actor gets the staging
//! PUT an absent blob gets, verified at commit and deduplicated at promotion,
//! so a digest seen in a listing is neither a read capability nor an
//! install-wide existence oracle.
//!
//! A staged upload's bytes go only to `staging/<upload_id>`. Nothing but a
//! commit's promotion writes under `blobs/`, so no presigned URL, concurrent
//! or replayed after its commit, can overwrite a committed blob.

use std::time::{Duration, SystemTime, UNIX_EPOCH};

use cairn_common::authorization::{
    AuthorityAction, AuthorityMutation, PresignRecipient, StorageUsePurpose,
};
use cairn_common::buckets::BucketPath;
use cairn_storage::backend::{verified_stream, ByteStream, StorageError};
use cairn_storage::signing::{PresignS3Request, PresignedUrl};

use super::authorize::{authorize, Ask};
use super::commit::{self, Committed, Lease};
use super::events::{self, EventKind, GrantEvent, GrantScope};
use super::list::BucketEntry;
use super::{
    int, load_live_bucket, now_ms, text, to_i64, BucketActor, BucketError, BucketService,
    COMMIT_GRACE_MS, PRESIGN_TTL_SECS,
};

/// The longest content type a binding records.
const MAX_CONTENT_TYPE_BYTES: usize = 255;

/// How the bytes of a grant move.
pub enum Transfer {
    /// The bucket already holds this blob: commit the lease, upload nothing.
    AlreadyPresent,
    /// Send the request to this URL before it expires.
    Presigned {
        method: &'static str,
        url: PresignedUrl,
    },
    /// The orchestrator moves the bytes in-process ([`BucketService::local_put`],
    /// [`BucketService::local_get`]): local installs cannot presign.
    Local,
}

impl Transfer {
    pub fn presigned_url_for_recipient(&self) -> Result<Option<String>, BucketError> {
        match self {
            Self::Presigned { url, .. } => url
                .expose()
                .map(|url| Some(url.as_str().to_string()))
                .map_err(|error| BucketError::Unavailable(error.to_string())),
            _ => Ok(None),
        }
    }

    pub fn kind(&self) -> &'static str {
        match self {
            Self::AlreadyPresent => "already_present",
            Self::Presigned { .. } => "presigned",
            Self::Local => "local",
        }
    }
}

impl std::fmt::Debug for Transfer {
    /// A presigned URL is a bearer credential and is never printed.
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.kind())
    }
}

/// An upload lease and how to send its bytes.
#[derive(Debug)]
pub struct UploadGrant {
    pub upload_id: String,
    /// Unix milliseconds after which the lease can no longer be committed.
    pub expires_at: i64,
    pub transfer: Transfer,
}

/// A download of one live binding.
#[derive(Debug)]
pub struct DownloadGrant {
    pub download_id: String,
    pub entry: BucketEntry,
    pub transfer: Transfer,
}

fn validate_content_type(content_type: Option<&str>) -> Result<(), BucketError> {
    match content_type {
        Some(value)
            if value.is_empty()
                || value.len() > MAX_CONTENT_TYPE_BYTES
                || value.chars().any(char::is_control) =>
        {
            Err(BucketError::Invalid(format!(
                "`{value}` is not a content type: 1 to {MAX_CONTENT_TYPE_BYTES} bytes, no control characters"
            )))
        }
        _ => Ok(()),
    }
}

impl BucketService<'_> {
    /// Lease `path` of `bucket_id` for `mutation` (create or update) to the
    /// blob `sha256` of `size` bytes.
    #[allow(clippy::too_many_arguments)]
    pub async fn begin_upload(
        &self,
        actor: &BucketActor,
        bucket_id: &str,
        path: &BucketPath,
        mutation: AuthorityMutation,
        sha256: &str,
        size: u64,
        content_type: Option<&str>,
    ) -> Result<UploadGrant, BucketError> {
        self.open_upload_lease(
            actor,
            bucket_id,
            path,
            mutation,
            sha256,
            size,
            content_type,
            true,
        )
        .await
    }

    pub async fn put_bytes(
        &self,
        actor: &BucketActor,
        bucket_id: &str,
        path: &BucketPath,
        mutation: AuthorityMutation,
        bytes: Vec<u8>,
        content_type: Option<&str>,
    ) -> Result<Committed, BucketError> {
        use sha2::{Digest, Sha256};
        let sha256 = format!("{:x}", Sha256::digest(&bytes));
        let grant = self
            .open_upload_lease(
                actor,
                bucket_id,
                path,
                mutation,
                &sha256,
                bytes.len() as u64,
                content_type,
                false,
            )
            .await?;
        if !matches!(grant.transfer, Transfer::AlreadyPresent) {
            let payload = cairn_storage::backend::Payload::from(bytes);
            let stream: ByteStream =
                Box::pin(futures_util::stream::once(async move { Ok(payload) }));
            self.local_put(actor, &grant.upload_id, stream).await?;
        }
        self.commit(actor, &grant.upload_id).await
    }

    #[allow(clippy::too_many_arguments)]
    async fn open_upload_lease(
        &self,
        actor: &BucketActor,
        bucket_id: &str,
        path: &BucketPath,
        mutation: AuthorityMutation,
        sha256: &str,
        size: u64,
        content_type: Option<&str>,
        mint_presign: bool,
    ) -> Result<UploadGrant, BucketError> {
        if mutation == AuthorityMutation::Delete {
            return Err(BucketError::Invalid(
                "an upload creates or updates a path; delete one with delete_path".into(),
            ));
        }
        cairn_storage::keys::validate_hash(sha256).map_err(|_| {
            BucketError::Invalid(format!(
                "`{sha256}` is not a sha256 digest: 64 lowercase hex characters"
            ))
        })?;
        validate_content_type(content_type)?;
        let size_i64 = to_i64(size, "the declared size")?;
        let bucket = load_live_bucket(self.db(), bucket_id).await?;
        let upload_id = uuid::Uuid::new_v4().to_string();
        let mut scope = GrantScope {
            bucket_id: bucket.id.clone(),
            bucket_uri: bucket.address(),
            path: Some(path.as_str().to_string()),
            method: "PUT",
            sha256: Some(sha256.to_string()),
            size: Some(size),
        };
        let authorized_grant_id = authorize(
            self.orch,
            actor,
            Ask {
                bucket: &bucket,
                path: &path.segments(),
                action: AuthorityAction::Write,
                mutation: Some(mutation),
                grant_id: &upload_id,
                scope: &scope,
            },
        )
        .await?;
        if let Err(error) = commit::precheck(self.db(), &bucket, path, mutation, size_i64).await {
            return Err(self.refused(actor, &upload_id, &scope, &error).await);
        }

        let now = now_ms();
        let expires_at = now + (PRESIGN_TTL_SECS as i64) * 1000 + COMMIT_GRACE_MS;
        let lease = Lease {
            id: upload_id.clone(),
            bucket_id: bucket.id.clone(),
            path: path.as_str().to_string(),
            mutation,
            sha256: sha256.to_string(),
            size_bytes: size_i64,
            content_type: content_type.map(str::to_string),
            principal_json: actor.principal_json(),
            job_id: actor.job_id().map(str::to_string),
            expires_at,
            staged: true,
            state: "open".into(),
            authorized_grant_id,
        };
        let retention_cutoff = now - bucket.retention.retention_ms();
        let opened = {
            let lease = lease.clone();
            self.db()
                .exclusive(move |conn| {
                    let lease = lease.clone();
                    Box::pin(async move {
                        let mut rows = conn
                            .query(
                                "SELECT state, size_bytes FROM bucket_blobs WHERE sha256 = ?1",
                                vec![text(&lease.sha256)],
                            )
                            .await?;
                        let blob = match rows.next().await? {
                            Some(row) => {
                                use cairn_core_base::storage::RowExt;
                                Some((row.text(0)?, row.i64(1)?))
                            }
                            None => None,
                        };
                        drop(rows);
                        if blob.as_ref().is_some_and(|(state, _)| state == "collecting") {
                            return Ok(Err(BucketError::Retry(
                                "that blob is being garbage-collected; begin the upload again in a minute"
                                    .into(),
                            )));
                        }
                        // Bound in this bucket, live or within retention, and
                        // inventoried at the declared size: nothing to send.
                        let present_here = match blob {
                            Some((_, size)) if size == lease.size_bytes => {
                                let mut rows = conn
                                    .query(
                                        "SELECT 1 FROM bucket_objects
                                          WHERE bucket_id = ?1 AND sha256 = ?2 AND kind = 'binding'
                                            AND (superseded_by IS NULL OR superseded_at >= ?3)
                                          LIMIT 1",
                                        vec![
                                            text(&lease.bucket_id),
                                            text(&lease.sha256),
                                            int(retention_cutoff),
                                        ],
                                    )
                                    .await?;
                                rows.next().await?.is_some()
                            }
                            _ => false,
                        };
                        let lease = Lease {
                            staged: !present_here,
                            ..lease
                        };
                        commit::insert_lease_conn(conn, &lease, now).await?;
                        Ok(Ok(lease))
                    })
                })
                .await?
        };
        let lease = match opened {
            Ok(lease) => lease,
            Err(error) => return Err(self.refused(actor, &upload_id, &scope, &error).await),
        };

        let transfer = if !lease.staged {
            scope.method = "BIND";
            Transfer::AlreadyPresent
        } else if mint_presign && self.store.presigner().is_some() {
            match self
                .presign(
                    actor,
                    reqwest::Method::PUT,
                    &self.store.staging_key(&upload_id),
                )
                .await
            {
                Ok(url) => Transfer::Presigned { method: "PUT", url },
                Err(error) => {
                    commit::mark_refused(self.db(), &upload_id).await;
                    return Err(self.refused(actor, &upload_id, &scope, &error).await);
                }
            }
        } else {
            Transfer::Local
        };
        events::record(
            self.orch,
            GrantEvent {
                kind: EventKind::Issued,
                grant_id: &upload_id,
                principal: actor.principal(),
                scope: &scope,
                expires_at: Some(expires_at / 1000),
                reason: None,
                bytes: None,
            },
        )
        .await;
        Ok(UploadGrant {
            upload_id,
            expires_at,
            transfer,
        })
    }

    /// Stream an open staged lease's bytes into its staging key in-process,
    /// hashing as they arrive: bytes that do not hash to the lease's sha are
    /// never put in place.
    pub async fn local_put(
        &self,
        actor: &BucketActor,
        upload_id: &str,
        stream: ByteStream,
    ) -> Result<(), BucketError> {
        let lease = commit::load_lease(self.db(), upload_id)
            .await?
            .ok_or_else(|| BucketError::NotFound("no upload lease has that id".into()))?;
        commit::check_holder(actor, &lease)?;
        if lease.state != "open" || lease.expires_at < now_ms() {
            return Err(BucketError::Conflict(format!(
                "upload lease {upload_id} is {}; begin the upload again",
                if lease.state == "open" {
                    "expired"
                } else {
                    lease.state.as_str()
                }
            )));
        }
        if !lease.staged {
            return Err(BucketError::Conflict(
                "this lease's blob is already in the bucket: commit it without uploading".into(),
            ));
        }
        let size = u64::try_from(lease.size_bytes).unwrap_or_default();
        self.store
            .backend()
            .put_stream(
                &self.store.staging_key(upload_id),
                verified_stream(stream, lease.sha256.clone()),
                Some(size),
            )
            .await
            .map_err(|error| match error {
                StorageError::Integrity
                | StorageError::InputStream
                | StorageError::InvalidInput(_) => BucketError::Unverified(format!(
                    "the uploaded bytes are not the {size} bytes hashing to {} the lease declared",
                    lease.sha256
                )),
                other => other.into(),
            })
    }

    /// A download of the live binding at `path`.
    pub async fn begin_download(
        &self,
        actor: &BucketActor,
        bucket_id: &str,
        path: &BucketPath,
    ) -> Result<DownloadGrant, BucketError> {
        let (entry, scope, download_id) = self.readable_entry(actor, bucket_id, path).await?;
        let transfer = match self.store.presigner() {
            Some(_) => {
                let url = match self
                    .presign(
                        actor,
                        reqwest::Method::GET,
                        &self.store.blob_key(&entry.sha256)?,
                    )
                    .await
                {
                    Ok(url) => url,
                    Err(error) => {
                        return Err(self.refused(actor, &download_id, &scope, &error).await)
                    }
                };
                Transfer::Presigned { method: "GET", url }
            }
            None => Transfer::Local,
        };
        events::record(
            self.orch,
            GrantEvent {
                kind: EventKind::Issued,
                grant_id: &download_id,
                principal: actor.principal(),
                scope: &scope,
                expires_at: Some(now_ms() / 1000 + PRESIGN_TTL_SECS as i64),
                reason: None,
                bytes: None,
            },
        )
        .await;
        Ok(DownloadGrant {
            download_id,
            entry,
            transfer,
        })
    }

    pub async fn read_bytes(
        &self,
        actor: &BucketActor,
        bucket_id: &str,
        path: &BucketPath,
        max: u64,
    ) -> Result<(BucketEntry, Vec<u8>), BucketError> {
        let (entry, scope, download_id) = self.readable_entry(actor, bucket_id, path).await?;
        let size = u64::try_from(entry.size_bytes).unwrap_or(u64::MAX);
        if size > max {
            return Err(BucketError::Invalid(format!(
                "{} is {size} bytes, more than the {max} read inline; fetch it with `cairn bucket get`",
                path.as_str()
            )));
        }
        let key = self.store.blob_key(&entry.sha256)?;
        let stream = self
            .store
            .backend()
            .get_stream(&key)
            .await?
            .ok_or_else(|| {
                BucketError::Unavailable(format!(
                    "the blob bound at {} is missing from bucket storage",
                    path.as_str()
                ))
            })?;
        let mut stream = verified_stream(stream, entry.sha256.clone());
        let mut bytes = Vec::with_capacity(usize::try_from(size).unwrap_or(0));
        use futures_util::StreamExt;
        while let Some(chunk) = stream.next().await {
            let chunk = chunk.map_err(|error| match error {
                StorageError::Integrity => BucketError::Unavailable(format!(
                    "the stored bytes at {} do not hash to {}",
                    path.as_str(),
                    entry.sha256
                )),
                other => other.into(),
            })?;
            if bytes.len() as u64 + chunk.len() as u64 > max {
                return Err(BucketError::Unavailable(format!(
                    "storage sent more than the {size} bytes bound at {}",
                    path.as_str()
                )));
            }
            bytes.extend_from_slice(&chunk);
        }
        events::record(
            self.orch,
            GrantEvent {
                kind: EventKind::Served,
                grant_id: &download_id,
                principal: actor.principal(),
                scope: &scope,
                expires_at: None,
                reason: None,
                bytes: Some(bytes.len() as u64),
            },
        )
        .await;
        Ok((entry, bytes))
    }

    /// Serve the live binding at `path` in-process: its bytes verify against
    /// their sha at the end of the stream. Records `served`.
    pub async fn local_get(
        &self,
        actor: &BucketActor,
        bucket_id: &str,
        path: &BucketPath,
    ) -> Result<(BucketEntry, ByteStream), BucketError> {
        let (entry, scope, download_id) = self.readable_entry(actor, bucket_id, path).await?;
        let key = self.store.blob_key(&entry.sha256)?;
        let stream = self
            .store
            .backend()
            .get_stream(&key)
            .await?
            .ok_or_else(|| {
                BucketError::Unavailable(format!(
                    "the blob bound at {} is missing from bucket storage",
                    path.as_str()
                ))
            })?;
        events::record(
            self.orch,
            GrantEvent {
                kind: EventKind::Served,
                grant_id: &download_id,
                principal: actor.principal(),
                scope: &scope,
                expires_at: None,
                reason: None,
                bytes: u64::try_from(entry.size_bytes).ok(),
            },
        )
        .await;
        let sha256 = entry.sha256.clone();
        Ok((entry, verified_stream(stream, sha256)))
    }

    /// The live binding at `path`, once the actor may read it.
    async fn readable_entry(
        &self,
        actor: &BucketActor,
        bucket_id: &str,
        path: &BucketPath,
    ) -> Result<(BucketEntry, GrantScope, String), BucketError> {
        let bucket = load_live_bucket(self.db(), bucket_id).await?;
        let download_id = uuid::Uuid::new_v4().to_string();
        let mut scope = GrantScope {
            bucket_id: bucket.id.clone(),
            bucket_uri: bucket.address(),
            path: Some(path.as_str().to_string()),
            method: "GET",
            sha256: None,
            size: None,
        };
        authorize(
            self.orch,
            actor,
            Ask {
                bucket: &bucket,
                path: &path.segments(),
                action: AuthorityAction::Read,
                mutation: None,
                grant_id: &download_id,
                scope: &scope,
            },
        )
        .await?;
        let entry = super::list::live_entry(self.db(), &bucket.id, path.as_str())
            .await?
            .ok_or_else(|| {
                BucketError::NotFound(format!("nothing is bound at {}", bucket.path_address(path)))
            })?;
        scope.sha256 = Some(entry.sha256.clone());
        scope.size = u64::try_from(entry.size_bytes).ok();
        Ok((entry, scope, download_id))
    }

    /// One presigned URL for `key`, its own journaled act naming the actor
    /// as its recipient.
    async fn presign(
        &self,
        actor: &BucketActor,
        method: reqwest::Method,
        key: &str,
    ) -> Result<PresignedUrl, BucketError> {
        let presigner = self
            .store
            .presigner()
            .ok_or_else(|| BucketError::Unavailable("this install cannot presign".into()))?;
        let url = presigner.urls.object_url(key)?;
        let cause = crate::security::broker::slot::storage_use::StorageCause::invoked_as(
            actor.principal().clone(),
            actor.appearance().clone(),
        );
        let session = presigner.binding.session(StorageUsePurpose::Presign, cause);
        let seconds = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map_err(|_| BucketError::Unavailable("the clock is before 1970".into()))?
            .as_secs();
        let request = PresignS3Request {
            method,
            url,
            region: presigner.urls.region().to_string(),
            signing_time: UNIX_EPOCH + Duration::from_secs(seconds),
            ttl: Duration::from_secs(PRESIGN_TTL_SECS),
        };
        let signed = session
            .presign(
                &request,
                PresignRecipient::Principal(actor.principal().clone()),
            )
            .await;
        session.finish().await;
        signed.map_err(|error| BucketError::Unavailable(format!("presigning failed: {error}")))
    }

    /// Journal the refusal of grant `grant_id` and hand back `error`.
    pub(super) async fn refused(
        &self,
        actor: &BucketActor,
        grant_id: &str,
        scope: &GrantScope,
        error: &BucketError,
    ) -> BucketError {
        let reason = match error {
            BucketError::Refused(_) => "not_authorized",
            BucketError::ApprovalRequired(_) => "approval_required",
            BucketError::NotFound(_) => "not_found",
            BucketError::Invalid(_) => "invalid",
            BucketError::Conflict(_) => "conflict",
            BucketError::OverQuota(_) => "over_quota",
            BucketError::Unverified(_) => "unverified",
            BucketError::Retry(_) => "collecting",
            BucketError::Unavailable(_) => "unavailable",
        };
        events::record(
            self.orch,
            GrantEvent {
                kind: EventKind::Refused,
                grant_id,
                principal: actor.principal(),
                scope,
                expires_at: None,
                reason: Some(reason),
                bytes: None,
            },
        )
        .await;
        error.clone()
    }
}
