use std::collections::HashSet;
use std::sync::Arc;
use std::time::Duration;

use axum::body::{Body, Bytes};
use axum::extract::{DefaultBodyLimit, State};
use axum::http::{header, HeaderMap, StatusCode};
use axum::response::IntoResponse;
use axum::routing::{post, put};
use axum::{Json, Router};
use cairn_common::executor_protocol::{
    ScratchAcceptedSnapshotSelector, ScratchCasFetch, ScratchCasFetchBatch, ScratchCasManifest,
    ScratchCasManifestRequest, ScratchCasWriteBegin, ScratchUploadComplete, ScratchUploadPlan,
    ScratchUploadResult, NODE_SCRATCH_MAX_FILE_BYTES, SCRATCH_CAS_BATCH_BYTES,
    SCRATCH_CAS_BATCH_COUNT, SCRATCH_CAS_BEGIN, SCRATCH_CAS_COMPLETE, SCRATCH_CAS_FETCH,
    SCRATCH_CAS_FETCH_BATCH, SCRATCH_CAS_FRAME_HEADER, SCRATCH_CAS_MANIFEST,
    SCRATCH_CAS_SMALL_BLOB, SCRATCH_CAS_UPLOAD, SCRATCH_CAS_UPLOAD_BATCH, SCRATCH_UPLOAD_HEADER,
};
use cairn_core_base::node_scratch::merge::{self, Tree};
use cairn_core_base::node_scratch::plane::{CasBinding, CasHashes, CasUpload, UPLOAD_TTL_MS};
use cairn_storage::backend::StorageError;
use futures_util::{stream, StreamExt};
use sha2::{Digest, Sha256};
use tokio::io::{AsyncReadExt, AsyncSeekExt, AsyncWriteExt};

use super::plane::{authenticate, authorized_scratch, now_ms, refuse, Refusal};
use super::{cas, owner};
use crate::orchestrator::Orchestrator;
use cairn_fleet::handle::CoreFleetInternal2 as _;

const MAX_ENTRIES: usize = 1_000_000;
const BASIC_JSON_LIMIT: usize = 64 * 1024;
pub(super) const STREAM_PIN_PREFIX: &str = "stream:";
const TRANSFER_TIME: Duration = Duration::from_secs(10 * 60);
static TRANSFERS: tokio::sync::Semaphore = tokio::sync::Semaphore::const_new(32);

pub(super) fn router() -> Router<Orchestrator> {
    let relative = |route: &'static str| route.strip_prefix("/scratch/cas").unwrap();
    Router::new()
        .route(
            relative(SCRATCH_CAS_MANIFEST),
            post(manifest).layer(DefaultBodyLimit::max(BASIC_JSON_LIMIT)),
        )
        .route(
            relative(SCRATCH_CAS_FETCH),
            post(fetch).layer(DefaultBodyLimit::max(BASIC_JSON_LIMIT)),
        )
        .route(
            relative(SCRATCH_CAS_BEGIN),
            post(begin).layer(DefaultBodyLimit::max(super::plane::BEGIN_JSON_LIMIT)),
        )
        .route(relative(SCRATCH_CAS_UPLOAD), put(upload))
        .route(relative(SCRATCH_CAS_UPLOAD_BATCH), put(upload_batch))
        .route(
            relative(SCRATCH_CAS_FETCH_BATCH),
            post(fetch_batch).layer(DefaultBodyLimit::max(BASIC_JSON_LIMIT)),
        )
        .route(
            relative(SCRATCH_CAS_COMPLETE),
            post(complete).layer(DefaultBodyLimit::max(BASIC_JSON_LIMIT)),
        )
}

fn unavailable(error: impl ToString) -> Refusal {
    refuse(StatusCode::SERVICE_UNAVAILABLE, error.to_string())
}

fn bad_request(detail: &'static str) -> Refusal {
    refuse(StatusCode::BAD_REQUEST, detail)
}

fn pin_conflict() -> Refusal {
    refuse(
        StatusCode::CONFLICT,
        "scratch is closing or its content is being collected; retry",
    )
}

fn transfer_slot() -> Result<tokio::sync::SemaphorePermit<'static>, Refusal> {
    TRANSFERS
        .try_acquire()
        .map_err(|_| unavailable("scratch transfer capacity is busy; retry"))
}

fn deadline() -> tokio::time::Instant {
    tokio::time::Instant::now() + TRANSFER_TIME
}

fn transfer_timeout() -> Refusal {
    refuse(
        StatusCode::REQUEST_TIMEOUT,
        "scratch blob transfer timed out",
    )
}

fn validate_digest(digest: &str) -> Result<(), Refusal> {
    cairn_storage::keys::validate_hash(digest)
        .map_err(|_| bad_request("invalid scratch SHA-256 digest"))
}

fn ensure_grant(orch: &Orchestrator, binding: &CasBinding) -> Result<(), Refusal> {
    if !orch.object_plane.scratch.authorizes(
        &binding.executor_id,
        binding.generation,
        &binding.scratch_id,
    ) {
        return Err(refuse(
            StatusCode::FORBIDDEN,
            "the scratch connection grant was revoked",
        ));
    }
    Ok(())
}

fn hashes(tree: &Tree) -> CasHashes {
    tree.values()
        .map(|blob| (blob.oid.clone(), blob.size))
        .collect()
}

async fn manifest(
    State(orch): State<Orchestrator>,
    headers: HeaderMap,
    Json(request): Json<ScratchCasManifestRequest>,
) -> Result<impl IntoResponse, Refusal> {
    let (executor, generation) = authenticate(&orch, SCRATCH_CAS_MANIFEST, &headers)?;
    let state = &orch.object_plane.scratch;
    if let Some(selector) = &request.accepted_snapshot {
        let binding = CasBinding {
            scratch_id: request.scratch_id.clone(),
            executor_id: executor.clone(),
            generation,
            expires_at: now_ms() + UPLOAD_TTL_MS,
        };
        let adopted = if state.accepted_snapshot_id(&binding, selector).is_none() {
            Some(adopt_snapshot(&orch, &binding, selector).await?)
        } else {
            None
        };
        if !request.probe_current_head {
            return accepted_manifest(&orch, binding, selector, adopted).await;
        }
    } else if request.probe_current_head {
        return Err(bad_request(
            "an accepted scratch probe requires its selector",
        ));
    }
    authorized_scratch(&orch, &executor, generation, &request.scratch_id).await?;
    let lock = state.lock(&request.scratch_id);
    let _held = lock.lock().await;
    let mut scratch = authorized_scratch(&orch, &executor, generation, &request.scratch_id).await?;
    let tree = cas::ensure(&orch, &mut scratch)
        .await
        .map_err(unavailable)?;
    let manifest_digest = scratch.manifest_digest.expect("ensured scratch manifest");
    let binding = CasBinding {
        scratch_id: scratch.id,
        executor_id: executor,
        generation,
        expires_at: now_ms() + UPLOAD_TTL_MS,
    };
    state.expire_cas(now_ms());
    let hashes = Arc::new(hashes(&tree));
    let snapshot_id = state
        .cas_snapshot_id(&binding, &manifest_digest)
        .unwrap_or_else(|| uuid::Uuid::new_v4().to_string());
    // WHY: The head's references protect these digests, and cas::publish pins the ones it drops.
    if let Some(retired) = state.retain_cas_snapshot(
        snapshot_id.clone(),
        &binding,
        manifest_digest.clone(),
        hashes,
    ) {
        let (orch, scratch_id) = (orch.clone(), binding.scratch_id.clone());
        let _ = cairn_common::task::spawn(async move {
            cas::release(&orch, &scratch_id, &retired).await;
        })
        .await;
    }
    ensure_grant(&orch, &binding)?;
    let entries =
        (request.have_digest.as_deref() != Some(&manifest_digest)).then(|| cas::entries(&tree));
    Ok(Json(ScratchCasManifest {
        manifest_digest,
        head_seq: scratch.head_seq,
        head_bytes: scratch.head_bytes,
        snapshot_id,
        entries,
    }))
}

fn snapshot_refused() -> Refusal {
    refuse(
        StatusCode::FORBIDDEN,
        "this scratch snapshot grants no access",
    )
}

async fn load_accepted(
    orch: &Orchestrator,
    binding: &CasBinding,
    selector: &ScratchAcceptedSnapshotSelector,
    on_error: impl FnOnce(String) -> Refusal,
) -> Result<cas::AcceptedScratchSnapshot, Refusal> {
    cas::load_accepted_snapshot(orch, &selector.attempt_id, &selector.claim_id)
        .await
        .map_err(on_error)?
        .filter(|snapshot| snapshot.scratch_id == binding.scratch_id)
        .ok_or_else(snapshot_refused)
}

async fn adopt_snapshot(
    orch: &Orchestrator,
    binding: &CasBinding,
    selector: &ScratchAcceptedSnapshotSelector,
) -> Result<cas::AcceptedScratchSnapshot, Refusal> {
    use cairn_db::storage::requests;
    let attempt = requests::get_attempt(&orch.db.local, &selector.attempt_id)
        .await
        .map_err(|_| snapshot_refused())?
        .filter(|attempt| attempt.claim_id.as_deref() == Some(selector.claim_id.as_str()))
        .ok_or_else(snapshot_refused)?;
    let accepted = attempt
        .acceptance
        .fenced_command
        .filter(|accepted| accepted.act.executor_id == binding.executor_id)
        .ok_or_else(snapshot_refused)?;
    if !requests::attempt_granted(&orch.db.local, &selector.attempt_id)
        .await
        .map_err(|_| snapshot_refused())?
    {
        return Err(snapshot_refused());
    }
    let awaiting_opening_account = {
        let connections = orch.fleet.lock_connections();
        let connection = connections
            .get(&binding.executor_id)
            .filter(|connection| {
                connection.generation == binding.generation
                    && connection.identity.device_id == accepted.act.device_id
                    && !connection.sender.is_closed()
            })
            .ok_or_else(snapshot_refused)?;
        connection.snapshots_received == 0
    };
    let snapshot = load_accepted(orch, binding, selector, |_| snapshot_refused()).await?;
    if awaiting_opening_account {
        return Err(refuse(
            StatusCode::TOO_EARLY,
            "waiting for the executor connection's opening account",
        ));
    }
    if !orch.fleet.adopt_live_operator_scratch(
        &orch.object_plane,
        (
            &binding.executor_id,
            &accepted.act.device_id,
            binding.generation,
        ),
        &binding.scratch_id,
        selector,
    ) {
        return Err(snapshot_refused());
    }
    Ok(snapshot)
}

async fn accepted_manifest(
    orch: &Orchestrator,
    binding: CasBinding,
    selector: &ScratchAcceptedSnapshotSelector,
    adopted: Option<cas::AcceptedScratchSnapshot>,
) -> Result<Json<ScratchCasManifest>, Refusal> {
    let state = &orch.object_plane.scratch;
    let snapshot_id = state
        .accepted_snapshot_id(&binding, selector)
        .ok_or_else(snapshot_refused)?;
    let snapshot = match adopted {
        Some(snapshot) => snapshot,
        None => load_accepted(orch, &binding, selector, unavailable).await?,
    };
    authorized_scratch(
        orch,
        &binding.executor_id,
        binding.generation,
        &binding.scratch_id,
    )
    .await?;
    let head_bytes = snapshot
        .tree
        .values()
        .try_fold(0_u64, |total, blob| total.checked_add(blob.size))
        .ok_or_else(|| unavailable("accepted scratch size overflow"))?;
    state
        .retain_accepted_snapshot(
            &binding,
            selector,
            &snapshot_id,
            Arc::new(hashes(&snapshot.tree)),
        )
        .ok_or_else(snapshot_refused)?;
    ensure_grant(orch, &binding)?;
    Ok(Json(ScratchCasManifest {
        manifest_digest: snapshot.manifest_digest,
        head_seq: snapshot.sequence,
        head_bytes,
        snapshot_id,
        entries: Some(cas::entries(&snapshot.tree)),
    }))
}

struct StreamPin {
    orch: Orchestrator,
    scratch_id: String,
    id: String,
    _slot: tokio::sync::SemaphorePermit<'static>,
}

impl Drop for StreamPin {
    fn drop(&mut self) {
        let (orch, scratch_id, id) = (self.orch.clone(), self.scratch_id.clone(), self.id.clone());
        cairn_common::task::spawn(async move { cas::release(&orch, &scratch_id, &id).await });
    }
}

async fn fetch(
    State(orch): State<Orchestrator>,
    headers: HeaderMap,
    Json(request): Json<ScratchCasFetch>,
) -> Result<impl IntoResponse, Refusal> {
    let (executor, generation) = authenticate(&orch, SCRATCH_CAS_FETCH, &headers)?;
    validate_digest(&request.sha256)?;
    let state = &orch.object_plane.scratch;
    authorized_scratch(&orch, &executor, generation, &request.scratch_id).await?;
    let lock = state.lock(&request.scratch_id);
    let _held = lock.lock().await;
    authorized_scratch(&orch, &executor, generation, &request.scratch_id).await?;
    state.expire_cas(now_ms());
    let size = state
        .cas_snapshot_size(
            &request.snapshot_id,
            &executor,
            generation,
            &request.scratch_id,
            &request.sha256,
        )
        .ok_or_else(|| {
            refuse(
                StatusCode::FORBIDDEN,
                "this scratch snapshot grants no access to that digest",
            )
        })?;
    let pin = StreamPin {
        orch: orch.clone(),
        scratch_id: request.scratch_id,
        id: format!("{STREAM_PIN_PREFIX}{}", uuid::Uuid::new_v4()),
        _slot: transfer_slot()?,
    };
    let deadline = deadline();
    let hashes = CasHashes::from([(request.sha256.clone(), size)]);
    if !cas::pin(
        &orch,
        &pin.scratch_id,
        &pin.id,
        &hashes,
        now_ms() + UPLOAD_TTL_MS,
    )
    .await
    .map_err(unavailable)?
    {
        return Err(pin_conflict());
    }
    let source = tokio::time::timeout_at(deadline, cas::get_stream(&orch, &request.sha256))
        .await
        .map_err(|_| transfer_timeout())?
        .map_err(unavailable)?;
    authorized_scratch(&orch, &executor, generation, &pin.scratch_id).await?;
    state
        .cas_snapshot_size(
            &request.snapshot_id,
            &executor,
            generation,
            &pin.scratch_id,
            &request.sha256,
        )
        .ok_or_else(snapshot_refused)?;
    let protected = stream::try_unfold((source, pin), move |(mut source, pin)| async move {
        match tokio::time::timeout_at(deadline, source.next()).await {
            Ok(Some(Ok(chunk))) if tokio::time::Instant::now() < deadline => {
                Ok(Some((chunk, (source, pin))))
            }
            Ok(Some(Err(error))) => Err(error),
            Ok(None) => Ok(None),
            _ => Err(StorageError::Offline),
        }
    });
    Ok((
        [
            (header::CONTENT_TYPE, "application/octet-stream".to_owned()),
            (header::CONTENT_LENGTH, size.to_string()),
        ],
        Body::from_stream(protected),
    ))
}

async fn fetch_batch(
    State(orch): State<Orchestrator>,
    headers: HeaderMap,
    Json(request): Json<ScratchCasFetchBatch>,
) -> Result<impl IntoResponse, Refusal> {
    let (executor, generation) = authenticate(&orch, SCRATCH_CAS_FETCH_BATCH, &headers)?;
    if request.digests.is_empty() || request.digests.len() > SCRATCH_CAS_BATCH_COUNT {
        return Err(bad_request("invalid scratch fetch batch count"));
    }
    let state = &orch.object_plane.scratch;
    let slot = transfer_slot()?;
    let deadline = deadline();
    let (hashes, pin) = tokio::time::timeout_at(deadline, async {
        authorized_scratch(&orch, &executor, generation, &request.scratch_id).await?;
        let lock = state.lock(&request.scratch_id);
        let _held = lock.lock().await;
        authorized_scratch(&orch, &executor, generation, &request.scratch_id).await?;
        state.expire_cas(now_ms());
        let mut hashes = CasHashes::new();
        let mut total = 0;
        for digest in &request.digests {
            validate_digest(digest)?;
            let size = state
                .cas_snapshot_size(
                    &request.snapshot_id,
                    &executor,
                    generation,
                    &request.scratch_id,
                    digest,
                )
                .ok_or_else(|| {
                    refuse(
                        StatusCode::FORBIDDEN,
                        "this scratch snapshot grants no access to that digest",
                    )
                })?;
            if size > SCRATCH_CAS_SMALL_BLOB as u64 || hashes.insert(digest.clone(), size).is_some()
            {
                return Err(bad_request("invalid scratch fetch batch digest or size"));
            }
            total += size;
            if total > SCRATCH_CAS_BATCH_BYTES as u64 {
                return Err(refuse(
                    StatusCode::PAYLOAD_TOO_LARGE,
                    "scratch fetch batch response exceeds byte limit",
                ));
            }
        }
        let pin = StreamPin {
            orch: orch.clone(),
            scratch_id: request.scratch_id,
            id: format!("{STREAM_PIN_PREFIX}{}", uuid::Uuid::new_v4()),
            _slot: slot,
        };
        if !cas::pin(
            &orch,
            &pin.scratch_id,
            &pin.id,
            &hashes,
            now_ms() + UPLOAD_TTL_MS,
        )
        .await
        .map_err(unavailable)?
        {
            return Err(pin_conflict());
        }
        authorized_scratch(&orch, &executor, generation, &pin.scratch_id).await?;
        state
            .cas_snapshot_size(
                &request.snapshot_id,
                &executor,
                generation,
                &pin.scratch_id,
                &request.digests[0],
            )
            .ok_or_else(snapshot_refused)?;
        Ok((hashes, pin))
    })
    .await
    .map_err(|_| transfer_timeout())??;
    let size: u64 = hashes.values().sum();
    let source = stream::iter(request.digests.into_iter().map(move |sha| {
        let orch = orch.clone();
        let size = hashes[&sha] as usize;
        async move {
            tokio::time::timeout_at(deadline, async move {
                let mut input = cas::get_stream(&orch, &sha)
                    .await
                    .map_err(|_| StorageError::Offline)?;
                let mut bytes = Vec::with_capacity(size);
                while let Some(chunk) = input.next().await {
                    let chunk = chunk?;
                    if chunk.len() > size - bytes.len() {
                        return Err(StorageError::InputStream);
                    }
                    bytes.extend_from_slice(&chunk);
                }
                if bytes.len() != size {
                    return Err(StorageError::InputStream);
                }
                Ok(Bytes::from(bytes))
            })
            .await
            .map_err(|_| StorageError::Offline)?
        }
    }))
    .buffered(8);
    let protected = source.map(move |chunk| {
        let _pin = &pin;
        chunk
    });
    Ok((
        [
            (header::CONTENT_TYPE, "application/octet-stream".to_owned()),
            (header::CONTENT_LENGTH, size.to_string()),
        ],
        Body::from_stream(protected),
    ))
}

fn validate_begin(request: &ScratchCasWriteBegin) -> Result<CasHashes, Refusal> {
    if request.changes.len() > super::plane::MAX_CHANGES {
        return Err(refuse(
            StatusCode::PAYLOAD_TOO_LARGE,
            "too many scratch changes",
        ));
    }
    if request.writer.is_empty()
        || request.writer.len() > 32
        || !request
            .writer
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b == b'-' || b == b'_')
    {
        return Err(bad_request("invalid scratch writer"));
    }
    if let Some(digest) = &request.base_digest {
        validate_digest(digest)?;
    }
    let mut paths = HashSet::new();
    let mut proposed = CasHashes::new();
    for change in &request.changes {
        let path = &change.path.0;
        if path.len() > 4096
            || path.contains(&0)
            || path.split(|b| *b == b'/').any(|part| {
                part.is_empty()
                    || part == b"."
                    || part == b".."
                    || part.eq_ignore_ascii_case(b".git")
            })
            || !paths.insert(path)
        {
            return Err(bad_request("invalid or duplicate scratch path"));
        }
        for blob in [&change.base, &change.new].into_iter().flatten() {
            validate_digest(&blob.oid)?;
            if !matches!(blob.mode, 0o100644 | 0o100755 | 0o120000) {
                return Err(bad_request("invalid scratch entry mode"));
            }
        }
        if let Some(blob) = &change.new {
            if blob.size > NODE_SCRATCH_MAX_FILE_BYTES {
                return Err(refuse(
                    StatusCode::PAYLOAD_TOO_LARGE,
                    "scratch blob exceeds the file limit",
                ));
            }
            if proposed
                .insert(blob.oid.clone(), blob.size)
                .is_some_and(|size| size != blob.size)
            {
                return Err(bad_request("conflicting scratch digest sizes"));
            }
        }
    }
    Ok(proposed)
}

fn enforce_entry_limit(head: &Tree, plan: &merge::MergePlan) -> Result<(), Refusal> {
    if plan.result.len() > MAX_ENTRIES.max(head.len()) {
        return Err(refuse(
            StatusCode::PAYLOAD_TOO_LARGE,
            "the merged scratch exceeds the file count limit",
        ));
    }
    Ok(())
}

async fn begin(
    State(orch): State<Orchestrator>,
    headers: HeaderMap,
    Json(request): Json<ScratchCasWriteBegin>,
) -> Result<impl IntoResponse, Refusal> {
    let (executor, generation) = authenticate(&orch, SCRATCH_CAS_BEGIN, &headers)?;
    let proposed = validate_begin(&request)?;
    let state = &orch.object_plane.scratch;
    authorized_scratch(&orch, &executor, generation, &request.scratch_id).await?;
    let lock = state.lock(&request.scratch_id);
    let held = lock.lock_owned().await;
    let mut scratch = authorized_scratch(&orch, &executor, generation, &request.scratch_id).await?;
    let head = cas::ensure(&orch, &mut scratch)
        .await
        .map_err(unavailable)?;
    let ceiling = owner::ceiling_bytes(&orch, &scratch.project_id)
        .await
        .map_err(unavailable)?;
    let plan = merge::plan(&head, &request.changes, &request.writer);
    enforce_entry_limit(&head, &plan)?;
    if let Some(refusal) = merge::refusal(&plan, scratch.head_bytes, ceiling, &scratch.owner_uri) {
        let _ = owner::record_refusal(&orch.db.local, &scratch.id, &executor, refusal.merged_bytes)
            .await;
        return Ok(Json(ScratchUploadPlan::Refused(refusal)));
    }
    if proposed.values().sum::<u64>() > ceiling.max(scratch.head_bytes) {
        return Err(refuse(
            StatusCode::PAYLOAD_TOO_LARGE,
            "scratch write-back exceeds its transfer budget",
        ));
    }
    let binding = CasBinding {
        scratch_id: scratch.id,
        executor_id: executor,
        generation,
        expires_at: now_ms() + UPLOAD_TTL_MS,
    };
    state.expire_cas(now_ms());
    let current = hashes(&head);
    let snapshots = state.cas_snapshots(&binding);
    let mut missing = CasHashes::new();
    for (digest, size) in &proposed {
        let authorized = current.get(digest) == Some(size)
            || snapshots
                .iter()
                .any(|hashes| hashes.get(digest) == Some(size));
        if !authorized {
            missing.insert(digest.clone(), *size);
        }
    }
    let retained = proposed
        .into_iter()
        .filter(|(digest, _)| !missing.contains_key(digest))
        .collect();
    // WHY: A disconnected caller must not cancel pin installation or superseded pin cleanup.
    cairn_common::task::spawn(async move {
        let _held = held;
        let upload_id = uuid::Uuid::new_v4().to_string();
        if !cas::pin(
            &orch,
            &binding.scratch_id,
            &upload_id,
            &retained,
            binding.expires_at,
        )
        .await
        .map_err(unavailable)?
        {
            return Err(pin_conflict());
        }
        let missing_digests = missing.keys().cloned().collect();
        let state = &orch.object_plane.scratch;
        let superseded = state.replace_cas_upload(
            upload_id.clone(),
            CasUpload {
                binding: binding.clone(),
                changes: request.changes.into(),
                writer: request.writer,
                missing,
                verified: HashSet::new(),
            },
        );
        match superseded {
            Ok(Some(old_id)) => cas::release(&orch, &binding.scratch_id, &old_id).await,
            Ok(None) => {}
            Err(_) => {
                cas::release(&orch, &binding.scratch_id, &upload_id).await;
                return Err(refuse(
                    StatusCode::FORBIDDEN,
                    "this scratch write-back no longer has a grant",
                ));
            }
        }
        Ok(Json(ScratchUploadPlan::Proceed {
            upload_id,
            missing: missing_digests,
        }))
    })
    .await
    .map_err(unavailable)?
}

fn upload_binding(
    orch: &Orchestrator,
    id: &str,
    executor: &str,
    generation: u64,
) -> Result<CasBinding, Refusal> {
    let state = &orch.object_plane.scratch;
    state.expire_cas(now_ms());
    let binding = state
        .cas_upload(id, |upload| upload.binding.clone())
        .ok_or_else(|| {
            refuse(
                StatusCode::NOT_FOUND,
                "scratch write-back is not in flight; begin again",
            )
        })?;
    if binding.executor_id != executor || binding.generation != generation {
        return Err(refuse(
            StatusCode::FORBIDDEN,
            "this scratch write-back belongs to another connection",
        ));
    }
    Ok(binding)
}

fn request_header<'a>(headers: &'a HeaderMap, key: &'static str) -> Result<&'a str, Refusal> {
    headers
        .get(key)
        .and_then(|value| value.to_str().ok())
        .ok_or_else(|| bad_request("missing or invalid scratch upload header"))
}

async fn stage(body: Body, size: u64, digest: &str) -> Result<tokio::fs::File, Refusal> {
    let file = tokio::task::spawn_blocking(tempfile::tempfile)
        .await
        .map_err(unavailable)?
        .map_err(unavailable)?;
    let mut file = tokio::fs::File::from_std(file);
    let mut input = body.into_data_stream();
    let mut hash = Sha256::new();
    let mut read = 0u64;
    while let Some(chunk) = input.next().await {
        let chunk = chunk.map_err(|_| bad_request("scratch blob body interrupted"))?;
        read += chunk.len() as u64;
        if read > size {
            return Err(refuse(
                StatusCode::PAYLOAD_TOO_LARGE,
                "scratch blob exceeds its negotiated size",
            ));
        }
        hash.update(&chunk);
        file.write_all(&chunk).await.map_err(unavailable)?;
    }
    if read != size || hex::encode(hash.finalize()) != digest {
        return Err(refuse(
            StatusCode::UNPROCESSABLE_ENTITY,
            "scratch blob size or digest did not match",
        ));
    }
    file.flush().await.map_err(unavailable)?;
    file.rewind().await.map_err(unavailable)?;
    Ok(file)
}

async fn store_verified(
    orch: &Orchestrator,
    digest: &str,
    size: u64,
    file: tokio::fs::File,
) -> Result<(), Refusal> {
    if !cas::present(orch, digest, size)
        .await
        .map_err(unavailable)?
    {
        let buckets = orch.buckets().map_err(unavailable)?;
        let store = buckets.store();
        let key = store.blob_key(digest).map_err(unavailable)?;
        let stream = stream::try_unfold(file, |mut file| async move {
            let mut chunk = vec![0; 64 * 1024];
            let read = file
                .read(&mut chunk)
                .await
                .map_err(|_| StorageError::InputStream)?;
            if read == 0 {
                Ok(None)
            } else {
                chunk.truncate(read);
                Ok(Some((Bytes::from(chunk), file)))
            }
        });
        store
            .backend()
            .put_stream(&key, Box::pin(stream), Some(size))
            .await
            .map_err(unavailable)?;
        cas::register(orch, digest, size)
            .await
            .map_err(unavailable)?;
    }
    Ok(())
}

async fn upload(
    State(orch): State<Orchestrator>,
    headers: HeaderMap,
    body: Body,
) -> Result<impl IntoResponse, Refusal> {
    let (executor, generation) = authenticate(&orch, SCRATCH_CAS_UPLOAD, &headers)?;
    let upload_id = request_header(&headers, SCRATCH_UPLOAD_HEADER)?;
    let digest = request_header(
        &headers,
        cairn_common::executor_protocol::SCRATCH_SHA256_HEADER,
    )?;
    validate_digest(digest)?;
    let binding = upload_binding(&orch, upload_id, &executor, generation)?;
    authorized_scratch(&orch, &executor, generation, &binding.scratch_id).await?;
    let state = &orch.object_plane.scratch;
    let size = state
        .cas_upload(upload_id, |session| session.missing.get(digest).copied())
        .flatten()
        .ok_or_else(|| {
            refuse(
                StatusCode::FORBIDDEN,
                "this scratch write-back did not request that digest",
            )
        })?;
    let _slot = transfer_slot()?;
    let deadline = deadline();
    let file = tokio::time::timeout_at(deadline, stage(body, size, digest))
        .await
        .map_err(|_| transfer_timeout())??;
    let lock = state.lock(&binding.scratch_id);
    let _held = tokio::time::timeout_at(deadline, lock.lock())
        .await
        .map_err(|_| transfer_timeout())?;
    upload_binding(&orch, upload_id, &executor, generation)?;
    authorized_scratch(&orch, &executor, generation, &binding.scratch_id).await?;
    let transfer = StreamPin {
        orch: orch.clone(),
        scratch_id: binding.scratch_id.clone(),
        id: uuid::Uuid::new_v4().to_string(),
        _slot,
    };
    if !cas::pin(
        &orch,
        &transfer.scratch_id,
        &transfer.id,
        &CasHashes::from([(digest.to_owned(), size)]),
        now_ms() + UPLOAD_TTL_MS,
    )
    .await
    .map_err(unavailable)?
    {
        return Err(pin_conflict());
    }
    tokio::time::timeout_at(deadline, store_verified(&orch, digest, size, file))
        .await
        .map_err(|_| transfer_timeout())??;
    ensure_grant(&orch, &binding)?;
    upload_binding(&orch, upload_id, &executor, generation)?;
    if !cas::pin(
        &orch,
        &binding.scratch_id,
        upload_id,
        &CasHashes::from([(digest.to_owned(), size)]),
        binding.expires_at,
    )
    .await
    .map_err(unavailable)?
    {
        return Err(pin_conflict());
    }
    if !state.verify_cas_upload(upload_id, [digest.to_owned()]) {
        return Err(refuse(
            StatusCode::NOT_FOUND,
            "scratch write-back ended before verification",
        ));
    }
    Ok(StatusCode::NO_CONTENT)
}

fn decode_upload_batch(body: Bytes) -> Result<std::collections::BTreeMap<String, Bytes>, Refusal> {
    let mut blobs = std::collections::BTreeMap::new();
    let mut rest = body;
    while !rest.is_empty() {
        if blobs.len() == SCRATCH_CAS_BATCH_COUNT || rest.len() < SCRATCH_CAS_FRAME_HEADER {
            return Err(bad_request("invalid scratch upload batch frame"));
        }
        let header = rest.split_to(SCRATCH_CAS_FRAME_HEADER);
        let digest = std::str::from_utf8(&header[..64])
            .map_err(|_| bad_request("invalid scratch SHA-256 digest"))?;
        validate_digest(digest)?;
        let size = u32::from_be_bytes(header[64..].try_into().unwrap()) as usize;
        if size > SCRATCH_CAS_SMALL_BLOB || size > rest.len() {
            return Err(bad_request("invalid scratch upload batch frame size"));
        }
        if blobs
            .insert(digest.to_owned(), rest.split_to(size))
            .is_some()
        {
            return Err(bad_request("duplicate scratch upload batch digest"));
        }
    }
    if blobs.is_empty() {
        return Err(bad_request("empty scratch upload batch"));
    }
    Ok(blobs)
}

async fn upload_batch(
    State(orch): State<Orchestrator>,
    headers: HeaderMap,
    body: Body,
) -> Result<impl IntoResponse, Refusal> {
    let (executor, generation) = authenticate(&orch, SCRATCH_CAS_UPLOAD_BATCH, &headers)?;
    let upload_id = request_header(&headers, SCRATCH_UPLOAD_HEADER)?;
    let binding = upload_binding(&orch, upload_id, &executor, generation)?;
    authorized_scratch(&orch, &executor, generation, &binding.scratch_id).await?;
    let _slot = transfer_slot()?;
    tokio::time::timeout_at(deadline(), async {
        let body = axum::body::to_bytes(body, SCRATCH_CAS_BATCH_BYTES)
            .await
            .map_err(|_| {
                refuse(
                    StatusCode::PAYLOAD_TOO_LARGE,
                    "invalid scratch upload batch body",
                )
            })?;
        let blobs = decode_upload_batch(body)?;
        let hashes: CasHashes = blobs
            .iter()
            .map(|(sha, bytes)| (sha.clone(), bytes.len() as u64))
            .collect();
        let state = &orch.object_plane.scratch;
        let lock = state.lock(&binding.scratch_id);
        let _held = lock.lock().await;
        upload_binding(&orch, upload_id, &executor, generation)?;
        authorized_scratch(&orch, &executor, generation, &binding.scratch_id).await?;
        if state.cas_upload(upload_id, |session| {
            hashes
                .iter()
                .all(|(sha, size)| session.missing.get(sha) == Some(size))
        }) != Some(true)
        {
            return Err(refuse(
                StatusCode::FORBIDDEN,
                "this scratch write-back did not request that digest and size",
            ));
        }
        if blobs.iter().any(|(sha, bytes)| cas::digest(bytes) != *sha) {
            return Err(refuse(
                StatusCode::UNPROCESSABLE_ENTITY,
                "scratch blob digest did not match",
            ));
        }
        if !cas::pin(
            &orch,
            &binding.scratch_id,
            upload_id,
            &hashes,
            binding
                .expires_at
                .max(now_ms() + TRANSFER_TIME.as_millis() as i64),
        )
        .await
        .map_err(unavailable)?
        {
            return Err(pin_conflict());
        }
        cas::publish_missing_batch(&orch, blobs, &hashes)
            .await
            .map_err(unavailable)?;
        ensure_grant(&orch, &binding)?;
        upload_binding(&orch, upload_id, &executor, generation)?;
        if !state.verify_cas_upload(upload_id, hashes.into_keys()) {
            return Err(refuse(
                StatusCode::NOT_FOUND,
                "scratch write-back ended before verification",
            ));
        }
        Ok(StatusCode::NO_CONTENT)
    })
    .await
    .map_err(|_| transfer_timeout())?
}

async fn complete(
    State(orch): State<Orchestrator>,
    headers: HeaderMap,
    Json(request): Json<ScratchUploadComplete>,
) -> Result<impl IntoResponse, Refusal> {
    let (executor, generation) = authenticate(&orch, SCRATCH_CAS_COMPLETE, &headers)?;
    let id = &request.upload_id;
    let binding = upload_binding(&orch, id, &executor, generation)?;
    let state = &orch.object_plane.scratch;
    let lock = state.lock(&binding.scratch_id);
    let _held = lock.lock().await;
    upload_binding(&orch, id, &executor, generation)?;
    let mut scratch = authorized_scratch(&orch, &executor, generation, &binding.scratch_id).await?;
    let head = cas::ensure(&orch, &mut scratch)
        .await
        .map_err(unavailable)?;
    let ceiling = owner::ceiling_bytes(&orch, &scratch.project_id)
        .await
        .map_err(unavailable)?;
    let ended = || {
        refuse(
            StatusCode::NOT_FOUND,
            "scratch write-back is no longer in flight",
        )
    };
    let (changes, writer) = state
        .cas_upload(id, |upload| {
            (Arc::clone(&upload.changes), upload.writer.clone())
        })
        .ok_or_else(ended)?;
    let plan = merge::plan(&head, &changes, &writer);
    enforce_entry_limit(&head, &plan)?;
    let missing: std::collections::BTreeSet<String> = state
        .cas_upload(id, |upload| {
            plan.result
                .values()
                .filter(|blob| {
                    upload.missing.contains_key(&blob.oid) && !upload.verified.contains(&blob.oid)
                })
                .map(|blob| blob.oid.clone())
                .collect()
        })
        .ok_or_else(ended)?;
    if let Some(refusal) = merge::refusal(&plan, scratch.head_bytes, ceiling, &scratch.owner_uri) {
        let _ = owner::record_refusal(&orch.db.local, &scratch.id, &executor, refusal.merged_bytes)
            .await;
        state.finish_cas_upload(id);
        cas::release(&orch, &scratch.id, id).await;
        return Ok(Json(ScratchUploadResult::Refused(refusal)));
    }
    if !missing.is_empty() {
        return Ok(Json(ScratchUploadResult::Missing {
            missing: missing.into_iter().collect(),
        }));
    }
    let added = plan.added_bytes(&head);
    upload_binding(&orch, id, &executor, generation)?;
    ensure_grant(&orch, &binding)?;
    let head = if plan.changed {
        cas::publish(
            &orch,
            &scratch,
            &head,
            Arc::new(plan.result),
            &executor,
            added,
        )
        .await
        .map_err(unavailable)?
    } else {
        scratch.manifest_digest.expect("ensured scratch manifest")
    };
    if let Err(error) = owner::record_state(
        &orch.db.local,
        &scratch.id,
        &executor,
        Some(&head),
        scratch.written_bytes + added,
        false,
    )
    .await
    {
        log::warn!("record node scratch replica {}: {error}", scratch.id);
    }
    state.finish_cas_upload(id);
    cas::release(&orch, &scratch.id, id).await;
    Ok(Json(ScratchUploadResult::Applied {
        head,
        head_bytes: plan.merged_bytes,
        head_seq: scratch.head_seq + u64::from(plan.changed),
        conflicts: plan.conflicts,
    }))
}
