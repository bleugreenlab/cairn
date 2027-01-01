use std::path::PathBuf;

use axum::body::Bytes;
use axum::extract::{DefaultBodyLimit, State};
use axum::http::{HeaderMap, HeaderValue, StatusCode};
use axum::response::{IntoResponse, Response};
use axum::routing::post;
use axum::{Json, Router};
use cairn_common::executor_protocol::{
    PeerFeature, ScratchBlobsRequest, ScratchChange, ScratchHeadCheck, ScratchSkeletonRequest,
    ScratchUploadBegin, ScratchUploadComplete, ScratchUploadPlan, ScratchUploadResult,
    NODE_SCRATCH_MAX_FILE_BYTES, NODE_SCRATCH_TRANSFER_BATCH_BYTES, SCRATCH_SERVED_HEADER,
    SCRATCH_UPLOAD_HEADER,
};

use super::owner::{self, NodeScratch};
use super::{cas, legacy};
use crate::orchestrator::Orchestrator;
use cairn_core_base::node_scratch::{
    merge,
    plane::{uploads_root, UploadSession},
    store,
};
use cairn_fleet::handle::CoreFleetInternal2 as _;

pub(super) const MAX_CHANGES: usize = 1_000_000;
pub(super) const BEGIN_JSON_LIMIT: usize = 256 * 1024 * 1024;

pub fn router(orch: Orchestrator) -> Router {
    Router::new()
        .route(
            "/check-head",
            post(check_head).layer(DefaultBodyLimit::max(64 * 1024)),
        )
        .route(
            "/skeleton",
            post(skeleton).layer(DefaultBodyLimit::max(64 * 1024)),
        )
        .route(
            "/blobs",
            post(blobs).layer(DefaultBodyLimit::max(8 * 1024 * 1024)),
        )
        .route(
            "/upload/begin",
            post(begin).layer(DefaultBodyLimit::max(BEGIN_JSON_LIMIT)),
        )
        .route(
            "/upload/pack",
            post(upload_pack).layer(DefaultBodyLimit::max(
                (NODE_SCRATCH_MAX_FILE_BYTES + 16 * 1024 * 1024) as usize,
            )),
        )
        .route(
            "/upload/complete",
            post(complete).layer(DefaultBodyLimit::max(64 * 1024)),
        )
        .nest("/cas", super::cas_http::router())
        .with_state(orch)
}

pub(super) type Refusal = (StatusCode, String);

pub(super) fn refuse(status: StatusCode, detail: impl Into<String>) -> Refusal {
    (status, detail.into())
}

fn unavailable(error: String) -> Refusal {
    refuse(StatusCode::SERVICE_UNAVAILABLE, error)
}

pub(super) fn now_ms() -> i64 {
    chrono::Utc::now().timestamp_millis()
}

pub(super) fn authenticate(
    orch: &Orchestrator,
    route: &str,
    headers: &HeaderMap,
) -> Result<(String, u64), Refusal> {
    let token = headers
        .get("authorization")
        .and_then(|value| value.to_str().ok())
        .and_then(|value| value.strip_prefix("Bearer "))
        .ok_or_else(|| refuse(StatusCode::UNAUTHORIZED, "missing object-channel bearer"))?;
    let session = orch
        .object_plane
        .authenticate(token, now_ms().max(0) as u64)
        .map_err(|refusal| {
            orch.object_plane.report_refusal(route, None, &refusal);
            refuse(
                StatusCode::UNAUTHORIZED,
                "invalid object-channel credential",
            )
        })?;
    let connections = orch.fleet.lock_connections();
    match connections.get(&session.executor_id) {
        Some(connection)
            if connection.generation == session.generation && !connection.sender.is_closed() =>
        {
            let cas_route = route.starts_with("/scratch/cas/");
            if connection
                .peer_protocol
                .supports(PeerFeature::ScratchCasSync)
                != cas_route
            {
                return Err(refuse(
                    StatusCode::FORBIDDEN,
                    "scratch route does not match the negotiated executor protocol",
                ));
            }
        }
        None if cfg!(any(test, feature = "test-utils")) => {}
        _ => {
            return Err(refuse(
                StatusCode::UNAUTHORIZED,
                "scratch credential does not name a live executor connection",
            ));
        }
    }
    Ok((session.executor_id, session.generation))
}

pub(super) async fn authorized_scratch(
    orch: &Orchestrator,
    executor_id: &str,
    generation: u64,
    scratch_id: &str,
) -> Result<NodeScratch, Refusal> {
    if !orch
        .object_plane
        .scratch
        .authorizes(executor_id, generation, scratch_id)
    {
        return Err(refuse(
            StatusCode::FORBIDDEN,
            format!("this connection holds no grant for node scratch {scratch_id}"),
        ));
    }
    match owner::load(&orch.db.local, scratch_id).await {
        Ok(Some(scratch)) if scratch.closed_at.is_none() => Ok(scratch),
        Ok(Some(_)) => Err(refuse(
            StatusCode::GONE,
            format!("node scratch {scratch_id} is closed"),
        )),
        Ok(None) => Err(refuse(
            StatusCode::NOT_FOUND,
            format!("no node scratch {scratch_id}"),
        )),
        Err(error) => Err(refuse(
            StatusCode::SERVICE_UNAVAILABLE,
            format!("read node scratch {scratch_id}: {error}"),
        )),
    }
}

async fn blocking<T: Send + 'static>(
    work: impl FnOnce() -> Result<T, String> + Send + 'static,
) -> Result<T, Refusal> {
    tokio::task::spawn_blocking(work)
        .await
        .map_err(|error| refuse(StatusCode::INTERNAL_SERVER_ERROR, error.to_string()))?
        .map_err(|error| refuse(StatusCode::UNPROCESSABLE_ENTITY, error))
}

fn pack_response(pack: Vec<u8>, served: Option<usize>) -> Response {
    let hash = cairn_codec::transfer::content_sha256(&pack);
    let mut response = Response::new(axum::body::Body::from(pack));
    let headers = response.headers_mut();
    headers.insert(
        "content-type",
        HeaderValue::from_static("application/x-git-packed-objects"),
    );
    if let Ok(value) = HeaderValue::from_str(&hash) {
        headers.insert("x-cairn-content-sha256", value);
    }
    if let Some(served) = served {
        headers.insert(SCRATCH_SERVED_HEADER, HeaderValue::from(served));
    }
    response
}

fn into_response<T: IntoResponse>(result: Result<T, Refusal>) -> Response {
    match result {
        Ok(response) => response.into_response(),
        Err(refusal) => refusal.into_response(),
    }
}

async fn check_head(
    State(orch): State<Orchestrator>,
    headers: HeaderMap,
    Json(request): Json<ScratchHeadCheck>,
) -> Response {
    into_response(
        async {
            let (executor, generation) = authenticate(&orch, "/scratch/check-head", &headers)?;
            let lock = orch.object_plane.scratch.lock(&request.scratch_id);
            let _held = lock.lock().await;
            let mut scratch =
                authorized_scratch(&orch, &executor, generation, &request.scratch_id).await?;
            let tree = cas::ensure(&orch, &mut scratch)
                .await
                .map_err(unavailable)?;
            legacy::project(&orch, &mut scratch, &tree)
                .await
                .map_err(unavailable)?;
            if scratch.head_commit != request.head_commit || scratch.head_seq != request.head_seq {
                return Err(refuse(
                    StatusCode::CONFLICT,
                    "the accepted scratch head changed",
                ));
            }
            Ok(StatusCode::NO_CONTENT)
        }
        .await,
    )
}

async fn skeleton(
    State(orch): State<Orchestrator>,
    headers: HeaderMap,
    Json(request): Json<ScratchSkeletonRequest>,
) -> Response {
    into_response(
        async {
            let (executor, generation) = authenticate(&orch, "/scratch/skeleton", &headers)?;
            let lock = orch.object_plane.scratch.lock(&request.scratch_id);
            let _held = lock.lock().await;
            let mut scratch =
                authorized_scratch(&orch, &executor, generation, &request.scratch_id).await?;
            let tree = cas::ensure(&orch, &mut scratch)
                .await
                .map_err(unavailable)?;
            legacy::project(&orch, &mut scratch, &tree)
                .await
                .map_err(unavailable)?;
            let config_dir = orch.config_dir.clone();
            let pack = blocking(move || {
                let repo = legacy::open(&config_dir, &scratch.project_id, &scratch.id)?;
                if !repo.has_commit(&request.want_commit) {
                    return Err(format!(
                        "node scratch {} holds no commit {}",
                        scratch.id, request.want_commit
                    ));
                }
                let objects =
                    repo.skeleton_objects(&request.want_commit, request.have_commit.as_deref())?;
                if objects.is_empty() {
                    return Ok(None);
                }
                repo.pack_of(&objects).map(Some)
            })
            .await?;
            Ok(match pack {
                Some(pack) => pack_response(pack, None),
                None => StatusCode::NO_CONTENT.into_response(),
            })
        }
        .await,
    )
}

async fn blobs(
    State(orch): State<Orchestrator>,
    headers: HeaderMap,
    Json(request): Json<ScratchBlobsRequest>,
) -> Response {
    into_response(
        async {
            let (executor, generation) = authenticate(&orch, "/scratch/blobs", &headers)?;
            let lock = orch.object_plane.scratch.lock(&request.scratch_id);
            let _held = lock.lock().await;
            let mut scratch =
                authorized_scratch(&orch, &executor, generation, &request.scratch_id).await?;
            let tree = cas::ensure(&orch, &mut scratch)
                .await
                .map_err(unavailable)?;
            legacy::project(&orch, &mut scratch, &tree)
                .await
                .map_err(unavailable)?;
            if request.oids.is_empty() {
                return Err(refuse(StatusCode::BAD_REQUEST, "no blobs requested"));
            }
            let config_dir = orch.config_dir.clone();
            let (pack, served) = blocking(move || {
                let repo = legacy::open(&config_dir, &scratch.project_id, &scratch.id)?;
                let sizes = repo.sizes(&request.oids)?;
                let mut take = Vec::new();
                let mut bytes = 0u64;
                for (oid, size) in request.oids.iter().zip(sizes) {
                    let size = size.ok_or_else(|| {
                        format!("node scratch {} holds no object {oid}", scratch.id)
                    })?;
                    if !take.is_empty() && bytes + size > NODE_SCRATCH_TRANSFER_BATCH_BYTES {
                        break;
                    }
                    bytes += size;
                    take.push(oid.clone());
                }
                let served = take.len();
                repo.pack_of(&take).map(|pack| (pack, served))
            })
            .await?;
            Ok(pack_response(pack, Some(served)))
        }
        .await,
    )
}

fn validate_changes(changes: &[ScratchChange]) -> Result<(), Refusal> {
    if changes.len() > MAX_CHANGES {
        return Err(refuse(
            StatusCode::PAYLOAD_TOO_LARGE,
            format!("a write-back may name at most {MAX_CHANGES} paths"),
        ));
    }
    for change in changes {
        let path = &change.path.0;
        let bad_path = path.is_empty()
            || path.contains(&0)
            || path.starts_with(b"/")
            || path
                .split(|byte| *byte == b'/')
                .any(|part| part.is_empty() || part == b"." || part == b".." || part == b".git");
        let bad_blob = [change.base.as_ref(), change.new.as_ref()]
            .into_iter()
            .flatten()
            .any(|blob| {
                !cairn_codec::scratch_tree::valid_oid(&blob.oid)
                    || !matches!(blob.mode, 0o100644 | 0o100755 | 0o120000)
            });
        if bad_path || bad_blob {
            return Err(refuse(
                StatusCode::BAD_REQUEST,
                format!("unacceptable scratch change at {:?}", change.path.display()),
            ));
        }
    }
    Ok(())
}

async fn begin(
    State(orch): State<Orchestrator>,
    headers: HeaderMap,
    Json(request): Json<ScratchUploadBegin>,
) -> Response {
    into_response(
        async {
            let (executor, generation) = authenticate(&orch, "/scratch/upload/begin", &headers)?;
            let lock = orch.object_plane.scratch.lock(&request.scratch_id);
            let _held = lock.lock().await;
            let mut scratch =
                authorized_scratch(&orch, &executor, generation, &request.scratch_id).await?;
            let tree = cas::ensure(&orch, &mut scratch)
                .await
                .map_err(unavailable)?;
            validate_changes(&request.changes)?;
            legacy::project(&orch, &mut scratch, &tree)
                .await
                .map_err(unavailable)?;
            orch.object_plane.scratch.expire_uploads(now_ms());
            let ceiling = owner::ceiling_bytes(&orch, &scratch.project_id)
                .await
                .map_err(unavailable)?;
            let config_dir = orch.config_dir.clone();
            let planned = {
                let scratch = scratch.clone();
                let changes = request.changes.clone();
                let writer = request.writer.clone();
                blocking(move || {
                    let repo = legacy::open(&config_dir, &scratch.project_id, &scratch.id)?;
                    let head = store::tree(&repo, scratch.head_commit.as_deref())?;
                    let plan = merge::plan(&head, &changes, &writer);
                    if let Some(refusal) =
                        merge::refusal(&plan, scratch.head_bytes, ceiling, &scratch.owner_uri)
                    {
                        return Ok(Err(refusal));
                    }
                    let incoming: Vec<String> = plan
                        .incoming
                        .iter()
                        .map(|(_, blob)| blob.oid.clone())
                        .collect();
                    repo.missing(&incoming).map(Ok)
                })
                .await?
            };
            let missing = match planned {
                Ok(missing) => missing,
                Err(refusal) => {
                    if let Err(error) = owner::record_refusal(
                        &orch.db.local,
                        &scratch.id,
                        &executor,
                        refusal.merged_bytes,
                    )
                    .await
                    {
                        log::warn!("record node scratch refusal {}: {error}", scratch.id);
                    }
                    return Ok(Json(ScratchUploadPlan::Refused(refusal)));
                }
            };
            let upload_id = uuid::Uuid::new_v4().to_string();
            let staging = uploads_root(&orch.config_dir).join(&upload_id);
            orch.object_plane.scratch.insert_upload(
                upload_id.clone(),
                UploadSession {
                    scratch_id: scratch.id,
                    executor_id: executor,
                    generation,
                    changes: request.changes,
                    writer: request.writer,
                    staging,
                    packs: Vec::new(),
                    created_at_ms: now_ms(),
                },
            );
            Ok(Json(ScratchUploadPlan::Proceed { upload_id, missing }))
        }
        .await,
    )
}

fn session_paths(
    orch: &Orchestrator,
    upload_id: &str,
    executor: &str,
    generation: u64,
) -> Result<(String, PathBuf), Refusal> {
    orch.object_plane
        .scratch
        .upload(upload_id, |session| {
            if session.executor_id != executor || session.generation != generation {
                return Err(refuse(
                    StatusCode::FORBIDDEN,
                    "that write-back belongs to another connection",
                ));
            }
            Ok((session.scratch_id.clone(), session.staging.clone()))
        })
        .ok_or_else(|| {
            refuse(
                StatusCode::NOT_FOUND,
                format!("no write-back {upload_id} is in flight; begin again"),
            )
        })?
}

async fn upload_pack(
    State(orch): State<Orchestrator>,
    headers: HeaderMap,
    body: Bytes,
) -> Response {
    into_response(
        async {
            let (executor, generation) = authenticate(&orch, "/scratch/upload/pack", &headers)?;
            let upload_id = headers
                .get(SCRATCH_UPLOAD_HEADER)
                .and_then(|value| value.to_str().ok())
                .ok_or_else(|| refuse(StatusCode::BAD_REQUEST, "missing upload id header"))?
                .to_owned();
            let (scratch_id, staging) = session_paths(&orch, &upload_id, &executor, generation)?;
            let lock = orch.object_plane.scratch.lock(&scratch_id);
            let _held = lock.lock().await;
            authorized_scratch(&orch, &executor, generation, &scratch_id).await?;
            session_paths(&orch, &upload_id, &executor, generation)?;
            let path = blocking(move || {
                cairn_codec::transfer::validate_pack(
                    &body,
                    cairn_codec::transfer::PackLimits::default(),
                    &std::env::temp_dir(),
                )?;
                std::fs::create_dir_all(&staging)
                    .map_err(|error| format!("stage scratch upload: {error}"))?;
                let path = staging.join(format!("{}.pack", uuid::Uuid::new_v4().simple()));
                std::fs::write(&path, &body)
                    .map_err(|error| format!("stage scratch pack: {error}"))?;
                Ok(path)
            })
            .await?;
            orch.object_plane.scratch.note_pack(&upload_id, path);
            Ok(StatusCode::NO_CONTENT)
        }
        .await,
    )
}

async fn complete(
    State(orch): State<Orchestrator>,
    headers: HeaderMap,
    Json(request): Json<ScratchUploadComplete>,
) -> Response {
    into_response(
        async {
            let (executor, generation) = authenticate(&orch, "/scratch/upload/complete", &headers)?;
            let (scratch_id, _) = session_paths(&orch, &request.upload_id, &executor, generation)?;
            let lock = orch.object_plane.scratch.lock(&scratch_id);
            let _held = lock.lock().await;
            let mut scratch = authorized_scratch(&orch, &executor, generation, &scratch_id).await?;
            let canonical = cas::ensure(&orch, &mut scratch)
                .await
                .map_err(unavailable)?;
            legacy::project(&orch, &mut scratch, &canonical)
                .await
                .map_err(unavailable)?;
            let ceiling = owner::ceiling_bytes(&orch, &scratch.project_id)
                .await
                .map_err(unavailable)?;
            let (changes, writer, packs) = orch
                .object_plane
                .scratch
                .upload(&request.upload_id, |session| {
                    (
                        session.changes.clone(),
                        session.writer.clone(),
                        session.packs.clone(),
                    )
                })
                .ok_or_else(|| {
                    refuse(
                        StatusCode::NOT_FOUND,
                        "that write-back is no longer in flight",
                    )
                })?;
            let config_dir = orch.config_dir.clone();
            enum Folded {
                Refused(cairn_common::executor_protocol::ScratchRefusal),
                Missing(Vec<String>),
                Ready {
                    head: String,
                    plan: merge::MergePlan,
                    previous: merge::Tree,
                    repo: cairn_codec::scratch_tree::ScratchRepo,
                },
            }
            let folded = {
                let scratch = scratch.clone();
                blocking(move || {
                    let repo = legacy::open(&config_dir, &scratch.project_id, &scratch.id)?;
                    for pack in &packs {
                        let bytes = std::fs::read(pack)
                            .map_err(|error| format!("read staged scratch pack: {error}"))?;
                        repo.install_pack(&bytes)?;
                    }
                    let head = store::tree(&repo, scratch.head_commit.as_deref())?;
                    let plan = merge::plan(&head, &changes, &writer);
                    if let Some(refusal) =
                        merge::refusal(&plan, scratch.head_bytes, ceiling, &scratch.owner_uri)
                    {
                        return Ok(Folded::Refused(refusal));
                    }
                    let incoming: Vec<String> = plan
                        .incoming
                        .iter()
                        .map(|(_, blob)| blob.oid.clone())
                        .collect();
                    let missing = repo.missing(&incoming)?;
                    if !missing.is_empty() {
                        return Ok(Folded::Missing(missing));
                    }
                    let new_head = match (&scratch.head_commit, plan.changed) {
                        (Some(head), false) => head.clone(),
                        _ => store::commit(&repo, &plan.result)?,
                    };
                    Ok(Folded::Ready {
                        head: new_head,
                        plan,
                        previous: head,
                        repo,
                    })
                })
                .await?
            };
            let (head, plan, previous, repo) = match folded {
                Folded::Refused(refusal) => {
                    let _ = owner::record_refusal(
                        &orch.db.local,
                        &scratch.id,
                        &executor,
                        refusal.merged_bytes,
                    )
                    .await;
                    orch.object_plane.scratch.finish_upload(&request.upload_id);
                    return Ok(Json(ScratchUploadResult::Refused(refusal)));
                }
                Folded::Missing(missing) => {
                    return Ok(Json(ScratchUploadResult::Missing { missing }));
                }
                Folded::Ready {
                    head,
                    plan,
                    previous,
                    repo,
                } => (head, plan, previous, repo),
            };
            let head_bytes = plan.merged_bytes;
            let added = plan.added_bytes(&previous);
            if plan.changed || scratch.head_commit.is_none() {
                let translated = previous
                    .iter()
                    .filter_map(|(path, git)| {
                        canonical
                            .get(path)
                            .map(|cas| (git.oid.clone(), (cas.oid.clone(), cas.size)))
                    })
                    .collect();
                let mut result = plan.result;
                cas::translate_git_tree(
                    &orch,
                    &scratch_id,
                    &request.upload_id,
                    &repo,
                    &mut result,
                    translated,
                )
                .await
                .map_err(|error| match error {
                    cas::GitImportError::Size => refuse(
                        StatusCode::BAD_REQUEST,
                        "scratch blob size differs from the declared size",
                    ),
                    cas::GitImportError::Read(error) => {
                        refuse(StatusCode::UNPROCESSABLE_ENTITY, error)
                    }
                    cas::GitImportError::Stage(error) => unavailable(error),
                })?;
                let digest = cas::publish(
                    &orch,
                    &scratch,
                    &canonical,
                    std::sync::Arc::new(result),
                    &executor,
                    added,
                )
                .await
                .map_err(unavailable)?;
                scratch.head_seq += 1;
                scratch.manifest_digest = Some(digest);
                scratch.written_bytes += added;
                legacy::record_projection(&orch, &mut scratch, &head)
                    .await
                    .map_err(unavailable)?;
            }
            cas::release(&orch, &scratch_id, &request.upload_id).await;
            if let Err(error) = owner::record_state(
                &orch.db.local,
                &scratch.id,
                &executor,
                Some(&head),
                scratch.written_bytes,
                false,
            )
            .await
            {
                log::warn!("record node scratch replica {}: {error}", scratch.id);
            }
            let maintained_head = head.clone();
            if let Err(error) =
                blocking(move || store::maintain(&repo, Some(&maintained_head), head_bytes)).await
            {
                log::warn!("retain legacy scratch projection {}: {error:?}", scratch.id);
            }
            orch.object_plane.scratch.finish_upload(&request.upload_id);
            Ok(Json(ScratchUploadResult::Applied {
                head,
                head_bytes,
                head_seq: scratch.head_seq,
                conflicts: plan.conflicts,
            }))
        }
        .await,
    )
}
