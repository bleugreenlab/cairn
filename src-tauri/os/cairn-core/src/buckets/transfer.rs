use std::time::{Duration, SystemTime, UNIX_EPOCH};

use cairn_common::authorization::{
    AuthorityAction, AuthorityMutation, PresignRecipient, StorageUsePurpose,
};
use cairn_common::buckets::BucketPath;
use cairn_storage::backend::{verified_stream, ByteStream, StorageError};
use cairn_storage::signing::{PresignS3Request, PresignedUrl};

use crate::node_scratch::snapshot::PinnedFile;

use super::authorize::{authorize, Ask};
use super::commit::{self, Committed, Lease};
use super::events::{self, EventKind, GrantEvent, GrantScope};
use super::list::BucketEntry;
use super::{
    int, load_live_bucket, now_ms, opt_text, text, to_i64, BucketActor, BucketError, BucketService,
    COMMIT_GRACE_MS, PRESIGN_TTL_SECS,
};

const MAX_CONTENT_TYPE_BYTES: usize = 255;

pub enum Transfer {
    AlreadyPresent,
    Multipart {
        geometry: cairn_common::protocol::BucketMultipartGeometry,
        expires_at: i64,
    },
    Presigned {
        method: &'static str,
        url: PresignedUrl,
    },
    Local,
}

impl Transfer {
    pub fn kind(&self) -> &'static str {
        match self {
            Self::AlreadyPresent => "already_present",
            Self::Multipart { .. } => "multipart",
            Self::Presigned { .. } => "presigned",
            Self::Local => "local",
        }
    }
}

impl std::fmt::Debug for Transfer {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.kind())
    }
}

#[derive(Debug)]
pub struct UploadGrant {
    pub upload_id: String,
    pub expires_at: i64,
    pub transfer: Transfer,
}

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

#[derive(Clone, Copy)]
enum UploadSource {
    Local,
    Direct { multipart: bool },
    PinnedScratch,
}

impl BucketService<'_> {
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
        self.begin_upload_negotiated(
            actor,
            bucket_id,
            path,
            mutation,
            sha256,
            size,
            content_type,
            false,
        )
        .await
    }

    #[allow(clippy::too_many_arguments)]
    pub async fn begin_upload_negotiated(
        &self,
        actor: &BucketActor,
        bucket_id: &str,
        path: &BucketPath,
        mutation: AuthorityMutation,
        sha256: &str,
        size: u64,
        content_type: Option<&str>,
        multipart: bool,
    ) -> Result<UploadGrant, BucketError> {
        self.open_upload_lease(
            actor,
            bucket_id,
            path,
            mutation,
            sha256,
            size,
            content_type,
            UploadSource::Direct { multipart },
        )
        .await
    }

    #[allow(clippy::too_many_arguments)]
    pub async fn begin_executor_upload(
        &self,
        actor: &BucketActor,
        bucket_id: &str,
        path: &BucketPath,
        mutation: AuthorityMutation,
        sha256: &str,
        size: u64,
        content_type: Option<&str>,
    ) -> Result<UploadGrant, BucketError> {
        if actor.executor_relay().is_none() {
            return Err(BucketError::Refused(
                "executor streaming requires an authenticated executor batch".into(),
            ));
        }
        self.open_upload_lease(
            actor,
            bucket_id,
            path,
            mutation,
            sha256,
            size,
            content_type,
            UploadSource::Local,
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
                UploadSource::Local,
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
    pub async fn promote_scratch(
        &self,
        actor: &BucketActor,
        bucket_id: &str,
        path: &BucketPath,
        mutation: AuthorityMutation,
        source: PinnedFile,
        content_type: Option<&str>,
    ) -> Result<Committed, BucketError> {
        let grant = self
            .open_upload_lease(
                actor,
                bucket_id,
                path,
                mutation,
                &source.entry.digest,
                source.entry.size,
                content_type,
                UploadSource::PinnedScratch,
            )
            .await?;
        let result = self.commit(actor, &grant.upload_id).await;
        drop(source);
        result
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
        source: UploadSource,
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
            content_key: None,
            holder: None,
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
            multipart: None,
        };
        let retention_cutoff = now - bucket.retention.retention_ms();
        let s3_direct =
            matches!(source, UploadSource::Direct { .. }) && self.store.presigner().is_some();
        let multipart = matches!(source, UploadSource::Direct { multipart: true })
            && s3_direct
            && self
                .store
                .presigner()
                .is_some_and(|signer| signer.urls.uses_multipart_lease(size));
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
                        let present_here = match blob {
                            Some((state, size))
                                if matches!(source, UploadSource::PinnedScratch)
                                    && state == "present"
                                    && size == lease.size_bytes =>
                            {
                                true
                            }
                            _ if matches!(source, UploadSource::PinnedScratch) => {
                                return Ok(Err(BucketError::Unverified(
                                    "the pinned scratch file has no matching verified blob".into(),
                                )));
                            }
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
                        if lease.staged && s3_direct && !multipart
                            && size > cairn_common::protocol::BUCKET_SINGLE_PUT_MAX
                        {
                            return Ok(Err(BucketError::Invalid(
                                "this object exceeds the S3 single-PUT limit; a multipart-capable bucket CLI is required".into(),
                            )));
                        }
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

        let mut expires_at = expires_at;
        let transfer = if !lease.staged {
            scope.method = "BIND";
            Transfer::AlreadyPresent
        } else if multipart {
            match self.initialize_multipart(actor, &lease).await {
                Ok((geometry, expiry)) => {
                    expires_at = expiry;
                    Transfer::Multipart {
                        geometry,
                        expires_at: expiry,
                    }
                }
                Err(error) => {
                    commit::mark_refused(self.db(), &upload_id).await;
                    return Err(self.refused(actor, &upload_id, &scope, &error).await);
                }
            }
        } else if s3_direct {
            match self
                .presign(
                    actor,
                    reqwest::Method::PUT,
                    &self.store.staging_key(&upload_id),
                    Duration::from_secs(PRESIGN_TTL_SECS),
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
        let multipart_run = match &transfer {
            Transfer::Multipart { .. } => actor.run().map(|run| run.run_id.as_str()),
            _ => None,
        };
        events::record_for_run(
            self.orch,
            GrantEvent {
                kind: EventKind::Issued,
                grant_id: &upload_id,
                principal: actor.principal(),
                scope: &scope,
                expires_at: Some(expires_at / 1000),
                reason: matches!(transfer, Transfer::Multipart { .. })
                    .then_some("multipart_created"),
                bytes: None,
            },
            multipart_run,
        )
        .await;
        Ok(UploadGrant {
            upload_id,
            expires_at,
            transfer,
        })
    }

    pub(crate) async fn initialize_multipart(
        &self,
        actor: &BucketActor,
        lease: &Lease,
    ) -> Result<(cairn_common::protocol::BucketMultipartGeometry, i64), BucketError> {
        const MULTIPART_LEASE_MS: i64 = 24 * 60 * 60 * 1_000;
        commit::check_holder(actor, lease)?;
        let Some(_claim) = self.store.claim_commit(&lease.id) else {
            return Err(BucketError::Retry("the upload lease is busy".into()));
        };
        let backend = &self
            .store
            .presigner()
            .ok_or_else(|| BucketError::Unavailable("multipart upload requires S3 storage".into()))?
            .urls;
        let geometry = backend
            .multipart_geometry(lease.size_bytes as u64)
            .map_err(|_| BucketError::Invalid("invalid multipart object size".into()))?;
        let key = self.store.staging_key(&lease.id);
        let remote_id = backend.create_multipart(&key).await.map_err(|_| {
            BucketError::Unavailable("S3 could not create the multipart upload".into())
        })?;
        let expires_at = now_ms() + MULTIPART_LEASE_MS;
        let persisted = self
            .db()
            .execute(
                "UPDATE bucket_uploads
                SET multipart_upload_id = ?2, multipart_run_id = ?3,
                    multipart_part_size = ?4, multipart_phase = 'uploading',
                    multipart_redemptions = '', expires_at = ?5
              WHERE id = ?1 AND state = 'open' AND upload_mode = 'staged'
                AND multipart_upload_id IS NULL AND expires_at >= ?6",
                vec![
                    text(&lease.id),
                    text(&remote_id),
                    opt_text(actor.run().map(|run| run.run_id.as_str())),
                    int(geometry.part_size() as i64),
                    int(expires_at),
                    int(now_ms()),
                ],
            )
            .await;
        if !matches!(persisted, Ok(1)) {
            if backend.abort_multipart(&key, &remote_id).await.is_err() {
                log::warn!("bucket multipart initialization cleanup failed");
            }
            return Err(BucketError::Unavailable(
                "the bucket index could not persist the multipart upload".into(),
            ));
        }
        Ok((
            cairn_common::protocol::BucketMultipartGeometry {
                part_size: geometry.part_size(),
                part_count: geometry.part_count(),
            },
            expires_at,
        ))
    }

    pub(super) async fn mint_multipart_part(
        &self,
        actor: &BucketActor,
        upload_id: &str,
        number: u32,
        checksum: Option<String>,
    ) -> Result<PresignedUrl, BucketError> {
        let Some(_claim) = self.store.claim_commit(upload_id) else {
            return Err(BucketError::Retry("the upload lease is busy".into()));
        };
        let lease = commit::load_lease(self.db(), upload_id)
            .await?
            .ok_or_else(|| BucketError::Refused("multipart upload is not open".into()))?;
        commit::check_holder(actor, &lease)?;
        let multipart = lease
            .multipart
            .as_ref()
            .filter(|state| state.phase == "uploading" && lease.state == "open")
            .ok_or_else(|| BucketError::Refused("multipart upload is not open".into()))?;
        let bucket = load_live_bucket(self.db(), &lease.bucket_id).await?;
        let path = BucketPath::from_stored(&lease.path).map_err(BucketError::Invalid)?;
        let scope = lease.scope(bucket.address());
        let presigner = self.store.presigner().ok_or_else(|| {
            BucketError::Unavailable("multipart upload requires S3 storage".into())
        })?;
        let key = self.store.staging_key(upload_id);
        if let Err(error) = super::authorize::authorize_multipart(
            self.orch,
            actor,
            Ask {
                bucket: &bucket,
                path: &path.segments(),
                action: AuthorityAction::Write,
                mutation: Some(lease.mutation),
                grant_id: upload_id,
                scope: &scope,
            },
            lease.authorized_grant_id.as_deref(),
        )
        .await
        {
            if matches!(
                error,
                BucketError::Refused(_) | BucketError::ApprovalRequired(_)
            ) {
                commit::mark_refused(self.db(), upload_id).await;
                self.abort_multipart_for_actor(actor, &lease, &scope).await;
            }
            return Err(error);
        }
        let ttl = ((lease.expires_at - now_ms()).max(0) as u64 / 1000).min(PRESIGN_TTL_SECS);
        if ttl == 0 {
            return Err(BucketError::Refused("multipart upload has expired".into()));
        }
        let geometry = cairn_storage::s3::MultipartGeometry::new(
            lease.size_bytes as u64,
            multipart.part_size as u64,
        )
        .map_err(|_| BucketError::Unavailable("invalid stored multipart geometry".into()))?;
        let request = presigner
            .urls
            .upload_part_request(
                &key,
                &multipart.upload_id,
                geometry,
                number,
                checksum,
                Duration::from_secs(ttl),
            )
            .map_err(|_| BucketError::Invalid("invalid upload part".into()))?;
        let attempt = commit::reserve_part_attempt(self.db(), upload_id, geometry, number).await?;
        let cause = crate::security::broker::slot::storage_use::StorageCause::invoked_as(
            actor.principal().clone(),
            actor.appearance().clone(),
        );
        let session = presigner
            .signer
            .binding()
            .session(StorageUsePurpose::Presign, cause);
        let signed = session
            .presign(
                &request,
                PresignRecipient::Principal(actor.principal().clone()),
            )
            .await;
        session.finish().await;
        let reason = format!("multipart_part_{number}_attempt_{attempt}");
        events::record_for_run(
            self.orch,
            GrantEvent {
                kind: if signed.is_ok() {
                    EventKind::Issued
                } else {
                    EventKind::Refused
                },
                grant_id: upload_id,
                principal: actor.principal(),
                scope: &scope,
                expires_at: Some(now_ms() / 1000 + ttl as i64),
                reason: Some(&reason),
                bytes: geometry.part_length(number),
            },
            actor.run().map(|run| run.run_id.as_str()),
        )
        .await;
        signed.map_err(|_| BucketError::Unavailable("could not issue the upload part grant".into()))
    }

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

    pub async fn begin_download(
        &self,
        actor: &BucketActor,
        bucket_id: &str,
        path: &BucketPath,
    ) -> Result<DownloadGrant, BucketError> {
        self.begin_download_within(
            actor,
            bucket_id,
            path,
            Duration::from_secs(PRESIGN_TTL_SECS),
        )
        .await
    }

    pub async fn begin_download_within(
        &self,
        actor: &BucketActor,
        bucket_id: &str,
        path: &BucketPath,
        ttl: Duration,
    ) -> Result<DownloadGrant, BucketError> {
        let (entry, scope, download_id) = self.readable_entry(actor, bucket_id, path).await?;
        let transfer = match self.store.presigner() {
            Some(_) => {
                let url = match self
                    .presign(
                        actor,
                        reqwest::Method::GET,
                        &self.store.blob_key(&entry.sha256)?,
                        ttl,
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
                expires_at: Some(now_ms() / 1000 + ttl.as_secs() as i64),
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

    #[allow(clippy::too_many_arguments)]
    pub async fn record_use(
        &self,
        actor: &BucketActor,
        bucket_id: &str,
        prefix: &[String],
        bundle_sha256: &str,
        total_bytes: u64,
        content_key: &str,
        evidence: Option<&str>,
    ) -> Result<String, BucketError> {
        let bucket = load_live_bucket(self.db(), bucket_id).await?;
        let use_id = uuid::Uuid::new_v4().to_string();
        let scope = GrantScope {
            bucket_id: bucket.id.clone(),
            bucket_uri: bucket.address_at(prefix),
            path: Some(prefix.join("/")),
            method: "USE",
            sha256: Some(bundle_sha256.to_string()),
            size: Some(total_bytes),
            content_key: Some(content_key.to_string()),
            holder: self.holder.clone(),
        };
        events::record(
            self.orch,
            GrantEvent {
                kind: EventKind::Used,
                grant_id: &use_id,
                principal: actor.principal(),
                scope: &scope,
                expires_at: None,
                reason: evidence,
                bytes: None,
            },
        )
        .await;
        Ok(use_id)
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
            content_key: None,
            holder: self.holder.clone(),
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

    async fn presign(
        &self,
        actor: &BucketActor,
        method: reqwest::Method,
        key: &str,
        ttl: Duration,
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
        let session = presigner
            .signer
            .binding()
            .session(StorageUsePurpose::Presign, cause);
        let seconds = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map_err(|_| BucketError::Unavailable("the clock is before 1970".into()))?
            .as_secs();
        let request = PresignS3Request {
            upload_part: None,
            method,
            url,
            region: presigner.urls.region().to_string(),
            signing_time: UNIX_EPOCH + Duration::from_secs(seconds),
            ttl,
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
