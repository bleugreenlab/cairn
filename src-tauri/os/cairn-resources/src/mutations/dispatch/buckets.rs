use base64::Engine;
use cairn_buckets::{BucketActor, BucketError};
use cairn_common::authorization::AuthorityMutation;
use cairn_common::bucket_place::BucketAct;
use cairn_common::buckets::{BucketPath, RetentionPolicy, Sensitivity};
use cairn_common::contract::ChangeItem;
use cairn_common::protocol::{BUCKET_MULTIPART_CAPABILITY, CALLBACK_ORIGIN_KEY};
use cairn_core::authorization::prepare::Prepared;
use cairn_core::internal::callback::types::{ChangeMode, McpCallbackRequest};
use cairn_core::internal::orchestrator::Orchestrator;
use cairn_core_base::resource_support::values::ResourceMutationResult;
use cairn_uri::{CairnResource, ThreadHome};

use super::super::{build_failure, payload_str, target_resource_for_request};
use crate::buckets::{error_text, service, upload_descriptor, INLINE_WRITE_MAX};

const DEFAULT_RETENTION_DAYS: u32 = 30;

fn bucket_act(mode: ChangeMode) -> Option<BucketAct> {
    match mode {
        ChangeMode::Create => Some(BucketAct::Create),
        ChangeMode::Replace => Some(BucketAct::Update),
        ChangeMode::Delete => Some(BucketAct::Delete),
        _ => None,
    }
}

pub(crate) async fn bucket_write_authority(
    orch: &Orchestrator,
    request: &McpCallbackRequest,
    item: &ChangeItem,
) -> Option<Prepared> {
    let act = bucket_act(item.mode)?;
    if request.is_desktop_operator() {
        return None;
    }
    let resource = target_resource_for_request(orch, request, item)
        .await
        .ok()?;
    let CairnResource::ThreadBucket {
        project,
        home,
        bucket,
        path,
    } = resource
    else {
        return None;
    };
    // WHY: a direct upload's lease is the write; its commit is authorized again by
    // the service and raises no card here.
    let service = orch.buckets().ok()?;
    let actor = BucketActor::from_request(orch, request).await.ok()?;
    let bucket_id = service.resolve(&project, &home, &bucket).await.ok()?;
    match service
        .authority_request(&actor, &bucket_id, &path, act)
        .await
    {
        Ok(Some(authority)) => Some(Prepared::Authority(authority)),
        Ok(None) => None,
        Err(BucketError::Refused(reason)) => Some(Prepared::Refused(reason)),
        Err(_) => None,
    }
}

pub(super) async fn dispatch(
    orch: &Orchestrator,
    request: &McpCallbackRequest,
    index: usize,
    item: &ChangeItem,
    dry_run: bool,
    resource: &CairnResource,
    applied_data: &mut Option<serde_json::Value>,
) -> ResourceMutationResult<Option<String>> {
    match resource {
        CairnResource::ThreadBuckets { project, home } => ask_for_bucket(
            orch,
            request,
            index,
            item,
            dry_run,
            project,
            home,
            applied_data,
        )
        .await
        .map(Some),
        CairnResource::ThreadBucket {
            project,
            home,
            bucket,
            path,
        } => write_path(
            orch,
            request,
            index,
            item,
            dry_run,
            project,
            home,
            bucket,
            path,
            applied_data,
        )
        .await
        .map(Some),
        _ => Ok(None),
    }
}

#[allow(clippy::too_many_arguments)]
async fn ask_for_bucket(
    orch: &Orchestrator,
    request: &McpCallbackRequest,
    index: usize,
    item: &ChangeItem,
    dry_run: bool,
    project: &str,
    home: &ThreadHome,
    applied_data: &mut Option<serde_json::Value>,
) -> ResourceMutationResult<String> {
    use cairn_core::operator_requests::create_bucket;
    let fail = |error: String| build_failure(index, item, error);
    let payload = item
        .payload
        .as_ref()
        .ok_or_else(|| fail("a bucket ask names name, maxGib and sensitivity".into()))?;
    let name =
        payload_str(payload, "name", &[]).ok_or_else(|| fail("payload.name is required".into()))?;
    let max_gib = payload
        .get("maxGib")
        .and_then(serde_json::Value::as_f64)
        .filter(|gib| gib.is_finite() && *gib > 0.0)
        .ok_or_else(|| fail("payload.maxGib is a positive number of GiB".into()))?;
    let sensitivity =
        Sensitivity::parse(payload_str(payload, "sensitivity", &[]).ok_or_else(|| {
            fail("payload.sensitivity is internal, confidential or restricted".into())
        })?)
        .map_err(fail)?;
    let retention_days = match payload.get("retentionDays") {
        None | Some(serde_json::Value::Null) => DEFAULT_RETENTION_DAYS,
        Some(value) => value
            .as_u64()
            .and_then(|days| u32::try_from(days).ok())
            .ok_or_else(|| fail("payload.retentionDays is a whole number of days".into()))?,
    };
    let lineage = payload_str(payload, "lineage", &[]).map(str::to_string);

    let service = service(orch).await.map_err(fail)?;
    let actor = BucketActor::from_request(orch, request)
        .await
        .map_err(|error| fail(error.to_string()))?;
    let thread_id = service
        .resolve_thread(project, home)
        .await
        .map_err(|error| fail(error.to_string()))?;
    if actor.acting_thread_id() != Some(thread_id.as_str()) {
        return Err(fail(format!(
            "a thread asks for its own buckets from its session or a task it spawned; this run does not act for {}. Ask that thread to request the bucket.",
            cairn_uri::build_thread_uri(project, home)
        )));
    }
    let max_bytes = (max_gib * f64::from(1u32 << 30)).round() as u64;
    if dry_run {
        return Ok(format!(
            "Would file a request asking the operator for bucket {}; nothing would be created",
            cairn_uri::build_thread_bucket_uri(project, home, name, &[])
        ));
    }
    let filed = create_bucket::request_create(
        orch,
        request,
        create_bucket::BucketAsk {
            name: name.to_string(),
            max_bytes,
            retention: RetentionPolicy {
                superseded_blob_retention_days: retention_days,
            },
            sensitivity,
            lineage,
        },
    )
    .await
    .map_err(fail)?;
    *applied_data = Some(serde_json::json!({
        "request": filed.request.uri,
        "kind": filed.request.kind.as_str(),
        "state": filed.request.state.as_str(),
        "filed": filed.created,
    }));
    Ok(create_bucket::filed_reply(&filed.request.uri))
}

fn inline_bytes(payload: &serde_json::Value) -> Result<Option<Vec<u8>>, String> {
    let Some(content) = payload.get("content") else {
        return Ok(None);
    };
    let content = content
        .as_str()
        .ok_or("payload.content is a string: text, or base64 with encoding:\"base64\"")?;
    let bytes = match payload_str(payload, "encoding", &[]).unwrap_or("utf8") {
        "utf8" | "utf-8" | "text" => content.as_bytes().to_vec(),
        "base64" => base64::engine::general_purpose::STANDARD
            .decode(content)
            .map_err(|error| format!("payload.content is not base64: {error}"))?,
        other => return Err(format!("payload.encoding `{other}` is not utf8 or base64")),
    };
    if bytes.len() > INLINE_WRITE_MAX {
        return Err(format!(
            "payload.content is {} bytes; a write carries at most 8 MiB inline. Send larger objects with `cairn bucket put <file> <uri>`",
            bytes.len()
        ));
    }
    Ok(Some(bytes))
}

fn mutation_refusal(
    error: BucketError,
    mode: ChangeMode,
    project: &str,
    home: &ThreadHome,
) -> String {
    match (&error, mode) {
        (BucketError::Conflict(reason), ChangeMode::Create) if reason.contains("already bound") => {
            format!("{reason}: the path exists. Under read and write, overwrite it with replace; under append, write a new path")
        }
        (BucketError::Conflict(reason), ChangeMode::Replace) if reason.contains("to update") => {
            format!("{reason}: nothing is there to replace, so use create")
        }
        _ => error_text(error, project, home),
    }
}

#[allow(clippy::too_many_arguments)]
async fn write_path(
    orch: &Orchestrator,
    request: &McpCallbackRequest,
    index: usize,
    item: &ChangeItem,
    dry_run: bool,
    project: &str,
    home: &ThreadHome,
    bucket: &str,
    path: &[String],
    applied_data: &mut Option<serde_json::Value>,
) -> ResourceMutationResult<String> {
    let fail = |error: String| build_failure(index, item, error);
    let address = cairn_uri::build_thread_bucket_uri(project, home, bucket, path);
    let service = service(orch).await.map_err(fail)?;
    let actor = BucketActor::from_request(orch, request)
        .await
        .map_err(|error| fail(error_text(error, project, home)))?;
    let bucket_id = service
        .resolve(project, home, bucket)
        .await
        .map_err(|error| fail(error.to_string()))?;

    if item.mode == ChangeMode::Delete && path.is_empty() {
        if dry_run {
            return Ok(format!(
                "Would delete bucket {address}; its rows would stay in the bucket index as history, no longer readable at this address"
            ));
        }
        service
            .delete_bucket(&actor, &bucket_id)
            .await
            .map_err(|error| fail(error_text(error, project, home)))?;
        return Ok(format!(
            "Deleted bucket {address}: it takes no more writes and its name is free. Its rows stay in the bucket index as history, kept with who wrote each, and are no longer readable at this address"
        ));
    }
    let object = BucketPath::from_segments(path.to_vec()).map_err(|error| {
        fail(format!(
            "{error}; a write names an object path beneath the bucket ({address}/<path>)"
        ))
    })?;
    match item.mode {
        ChangeMode::Delete => {
            if dry_run {
                return Ok(format!("Would delete {address}; its history keeps it"));
            }
            service
                .delete_path(&actor, &bucket_id, &object)
                .await
                .map_err(|error| fail(error_text(error, project, home)))?;
            Ok(format!(
                "Deleted {address}; its history keeps every earlier version"
            ))
        }
        ChangeMode::Patch => {
            let upload_id = item
                .payload
                .as_ref()
                .and_then(|payload| payload_str(payload, "commit", &[]))
                .ok_or_else(|| fail("payload.commit names the uploadId to commit".into()))?;
            if dry_run {
                return Ok(format!("Would commit upload {upload_id} at {address}"));
            }
            let parts = item
                .payload
                .as_ref()
                .and_then(|payload| payload.get("parts"))
                .map(|parts| {
                    if parts.as_array().is_none_or(|rows| rows.len() > 10_000) {
                        return Err(fail("invalid multipart manifest".into()));
                    }
                    serde_json::from_value::<Vec<cairn_common::protocol::BucketCompletedPart>>(
                        parts.clone(),
                    )
                    .map_err(|_| fail("invalid multipart manifest".into()))
                })
                .transpose()?;
            let committed = match service
                .commit_at_with_parts(&actor, upload_id, &bucket_id, &object, parts.as_deref())
                .await
            {
                Ok(committed) => committed,
                Err(error)
                    if parts.is_some()
                        && error.is_retryable()
                        && !request.is_model_facing()
                        && request
                            .payload
                            .get(CALLBACK_ORIGIN_KEY)
                            .and_then(serde_json::Value::as_str)
                            == Some("cli") =>
                {
                    *applied_data =
                        Some(serde_json::json!({"status": "pending", "uploadId": upload_id}));
                    return Ok(
                        "Multipart commit is not confirmed; retry the same upload lease".into(),
                    );
                }
                Err(error) => return Err(fail(error_text(error, project, home))),
            };
            *applied_data = Some(serde_json::json!({
                "path": committed.path,
                "sha256": committed.sha256,
                "size": committed.size_bytes,
                "objectId": committed.object_id,
            }));
            Ok(format!(
                "Committed {address}: {} bytes, sha256 {}",
                committed.size_bytes, committed.sha256
            ))
        }
        ChangeMode::Create | ChangeMode::Replace => {
            let mutation = if item.mode == ChangeMode::Create {
                AuthorityMutation::Create
            } else {
                AuthorityMutation::Update
            };
            let payload = item.payload.clone().unwrap_or(serde_json::Value::Null);
            let content_type = payload_str(&payload, "contentType", &["content_type"]);
            if let Some(upload) = payload.get("upload") {
                if payload.get("content").is_some() || payload.get("from").is_some() {
                    return Err(fail(
                        "a write takes exactly one of payload.content, payload.upload, or payload.from".into(),
                    ));
                }
                let sha256 = upload
                    .get("sha256")
                    .and_then(serde_json::Value::as_str)
                    .ok_or_else(|| fail("payload.upload.sha256 is required".into()))?;
                let size = upload
                    .get("size")
                    .and_then(serde_json::Value::as_u64)
                    .ok_or_else(|| fail("payload.upload.size is a byte count".into()))?;
                let content_type = upload
                    .get("contentType")
                    .and_then(serde_json::Value::as_str)
                    .or(content_type);
                if dry_run {
                    return Ok(format!(
                        "Would lease {address} for a direct upload of {size} bytes"
                    ));
                }
                let multipart = !request.is_model_facing()
                    && request
                        .payload
                        .get(CALLBACK_ORIGIN_KEY)
                        .and_then(serde_json::Value::as_str)
                        == Some("cli")
                    && upload.get("capability").and_then(serde_json::Value::as_str)
                        == Some(BUCKET_MULTIPART_CAPABILITY);
                let executor_stream = upload
                    .get("executorStream")
                    .and_then(serde_json::Value::as_bool)
                    .unwrap_or(false);
                if executor_stream
                    && (request.is_model_facing()
                        || request
                            .payload
                            .get(CALLBACK_ORIGIN_KEY)
                            .and_then(serde_json::Value::as_str)
                            != Some("cli"))
                {
                    return Err(fail(
                        "executorStream requires an authenticated bucket CLI".into(),
                    ));
                }
                let grant = if executor_stream {
                    service
                        .begin_executor_upload(
                            &actor,
                            &bucket_id,
                            &object,
                            mutation,
                            sha256,
                            size,
                            content_type,
                        )
                        .await
                } else {
                    service
                        .begin_upload_negotiated(
                            &actor,
                            &bucket_id,
                            &object,
                            mutation,
                            sha256,
                            size,
                            content_type,
                            multipart,
                        )
                        .await
                }
                .map_err(|error| fail(mutation_refusal(error, item.mode, project, home)))?;
                let upload_id = grant.upload_id.clone();
                let descriptor =
                    upload_descriptor(&service, &actor, grant, &object, &address, sha256, size)
                        .await
                        .map_err(fail)?;
                let kind = descriptor["transfer"]["kind"]
                    .as_str()
                    .unwrap_or_default()
                    .to_string();
                *applied_data = Some(descriptor);
                return Ok(format!(
                    "Leased {address} for upload {} ({kind}); send the bytes as the descriptor says, then patch {{commit:\"{}\"}}",
                    upload_id, upload_id
                ));
            }
            let committed = if let Some(from) = payload.get("from") {
                if payload.get("content").is_some() || payload.get("encoding").is_some() {
                    return Err(fail(
                        "payload.from cannot be combined with content or encoding".into(),
                    ));
                }
                let from = from
                    .as_str()
                    .ok_or_else(|| fail("payload.from must be a scratch file URI".into()))?;
                use crate::scratch::PromotionSource;
                match crate::scratch::promotion_source(orch, request, from, dry_run)
                    .await
                    .map_err(fail)?
                {
                    PromotionSource::Preview { size } => {
                        return Ok(format!(
                            "Would promote {size} bytes from {from} to {address}"
                        ));
                    }
                    PromotionSource::Pinned(pinned) => {
                        service
                            .promote_scratch(
                                &actor,
                                &bucket_id,
                                &object,
                                mutation,
                                pinned,
                                content_type,
                            )
                            .await
                    }
                }
            } else {
                let bytes = inline_bytes(&payload).map_err(fail)?.ok_or_else(|| {
                    fail("a write takes payload.content, payload.upload, or payload.from".into())
                })?;
                if dry_run {
                    return Ok(format!("Would write {} bytes at {address}", bytes.len()));
                }
                service
                    .put_bytes(&actor, &bucket_id, &object, mutation, bytes, content_type)
                    .await
            }
            .map_err(|error| fail(mutation_refusal(error, item.mode, project, home)))?;
            *applied_data = Some(serde_json::json!({
                "path": committed.path,
                "sha256": committed.sha256,
                "size": committed.size_bytes,
                "objectId": committed.object_id,
            }));
            Ok(format!(
                "Wrote {address}: {} bytes, sha256 {}",
                committed.size_bytes, committed.sha256
            ))
        }
        other => Err(fail(format!(
            "a bucket path takes create, replace, patch {{commit}} or delete, not {other:?}"
        ))),
    }
}
