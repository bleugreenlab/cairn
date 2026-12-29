use cairn_common::buckets::{format_gib, BucketPath};
use cairn_common::query::QueryParam;
use cairn_core::buckets::{
    BucketActor, BucketEntry, BucketError, BucketService, DownloadGrant, TicketTarget, Transfer,
    UploadGrant,
};
use cairn_core::internal::callback::types::McpCallbackRequest;
use cairn_core::internal::orchestrator::Orchestrator;
use cairn_core::internal::resource_support::query::find_query_value;
use cairn_core_base::attachments;
use cairn_uri::ThreadHome;

use super::scratch::Body;

pub(crate) const INLINE_READ_MAX: u64 = 4 << 20;
pub(crate) const INLINE_WRITE_MAX: usize = 8 << 20;
const LIST_PAGE: u32 = 200;

pub(crate) fn error_text(error: BucketError, project: &str, home: &ThreadHome) -> String {
    match error {
        BucketError::ApprovalRequired(reason) => format!(
            "{reason}. Ask the owning thread {} to attach it to your issue, or ask the operator.",
            cairn_uri::build_thread_uri(project, home)
        ),
        other => other.to_string(),
    }
}

fn when(ms: i64) -> String {
    chrono::DateTime::from_timestamp_millis(ms)
        .map(|at| at.format("%Y-%m-%d %H:%M").to_string())
        .unwrap_or_default()
}

fn short(sha: &str) -> &str {
    &sha[..sha.len().min(12)]
}

pub(crate) async fn service(orch: &Orchestrator) -> Result<BucketService<'_>, String> {
    orch.buckets().map_err(|error| error.to_string())
}

pub(crate) async fn read_thread_buckets(
    orch: &Orchestrator,
    request: &McpCallbackRequest,
    project: &str,
    home: &ThreadHome,
) -> Result<String, String> {
    let service = service(orch).await?;
    let refuse = |error: BucketError| error_text(error, project, home);
    let actor = BucketActor::from_request(orch, request)
        .await
        .map_err(refuse)?;
    let thread_id = service
        .resolve_thread(project, home)
        .await
        .map_err(refuse)?;
    let buckets = service
        .list_buckets(&actor, &thread_id)
        .await
        .map_err(refuse)?;
    let thread = cairn_uri::build_thread_uri(project, home);
    let mut out = format!("# Buckets of {thread}\n\n");
    if buckets.is_empty() {
        out.push_str(
            "No buckets you can read. A thread asks the operator for one with an append to its `cairn:~/buckets`.\n",
        );
        return Ok(out);
    }
    out.push_str(
        "| bucket | used / quota | sensitivity | retention | created |\n|---|---|---|---|---|\n",
    );
    for bucket in buckets {
        out.push_str(&format!(
            "| `{}` | {} / {} | {} | {} days | {} |\n",
            bucket.address,
            format_gib(u64::try_from(bucket.used_bytes).unwrap_or_default()),
            format_gib(u64::try_from(bucket.max_bytes).unwrap_or_default()),
            bucket.sensitivity,
            bucket.retention_days,
            when(bucket.created_at),
        ));
    }
    Ok(out)
}

pub(crate) async fn read_thread_bucket(
    orch: &Orchestrator,
    request: &McpCallbackRequest,
    project: &str,
    home: &ThreadHome,
    name: &str,
    path: &[String],
    params: &[QueryParam],
) -> Result<Body, String> {
    let refuse = |error: BucketError| error_text(error, project, home);
    for param in params {
        if !matches!(
            param.key.as_str(),
            "after" | "history" | "transfer" | "format"
        ) {
            return Err(format!(
                "a bucket read takes after, history or transfer=get; `{}` is not one of them",
                param.key
            ));
        }
    }
    let service = service(orch).await?;
    let actor = BucketActor::from_request(orch, request)
        .await
        .map_err(refuse)?;
    let bucket_id = service.resolve(project, home, name).await.map_err(refuse)?;
    let address = cairn_uri::build_thread_bucket_uri(project, home, name, path);
    let object = if path.is_empty() {
        None
    } else {
        Some(BucketPath::from_segments(path.to_vec())?)
    };

    if let Some(transfer) = find_query_value(params, "transfer") {
        if transfer != "get" {
            return Err(format!(
                "transfer={transfer} is not a read; read ?transfer=get, or upload with a write"
            ));
        }
        let object = object.ok_or("a bucket itself has no bytes to download; name a path")?;
        let grant = service
            .begin_download(&actor, &bucket_id, &object)
            .await
            .map_err(refuse)?;
        let descriptor =
            download_descriptor(&service, &actor, &bucket_id, &object, &address, grant).await?;
        return serde_json::to_string_pretty(&descriptor)
            .map(Body::Text)
            .map_err(|error| error.to_string());
    }
    if params.iter().any(|param| param.key == "history") {
        let object = object.ok_or("history is a path's; name a path in the bucket")?;
        let rows = service
            .history(&actor, &bucket_id, &object)
            .await
            .map_err(refuse)?;
        return Ok(Body::Text(render_history(&address, &rows)));
    }
    if let Some(object) = &object {
        if let Some(entry) = service
            .entry(&actor, &bucket_id, object)
            .await
            .map_err(refuse)?
        {
            return render_object(&service, &actor, &bucket_id, object, &address, entry).await;
        }
    }
    let after = find_query_value(params, "after");
    let listing = service
        .list(&actor, &bucket_id, path, after, LIST_PAGE)
        .await
        .map_err(refuse)?;
    if find_query_value(params, "format") == Some("json") {
        let entries: Vec<serde_json::Value> = listing
            .entries
            .iter()
            .map(|entry| {
                serde_json::json!({
                    "path": entry.path,
                    "size": entry.size_bytes,
                    "sha256": entry.sha256,
                    "contentType": entry.content_type,
                    "issueUri": entry.issue_uri,
                    "runId": entry.run_id,
                    "createdAt": entry.created_at,
                })
            })
            .collect();
        return serde_json::to_string_pretty(&serde_json::json!({
            "address": address,
            "entries": entries,
            "next": listing.next_after,
        }))
        .map(Body::Text)
        .map_err(|error| error.to_string());
    }
    let mut out = format!("# {address}\n\n");
    if listing.entries.is_empty() {
        out.push_str(if after.is_some() {
            "No more objects.\n"
        } else {
            "Nothing is bound at or beneath this path.\n"
        });
        return Ok(Body::Text(out));
    }
    out.push_str("| path | size | sha256 | bound by | created |\n|---|---|---|---|---|\n");
    for entry in &listing.entries {
        out.push_str(&format!(
            "| `{}` | {} | {} | {} | {} |\n",
            entry.path,
            entry.size_bytes,
            short(&entry.sha256),
            entry.issue_uri.as_deref().unwrap_or("-"),
            when(entry.created_at),
        ));
    }
    if let Some(next) = listing.next_after {
        out.push_str(&format!(
            "\nnext: {address}?after={}\n",
            cairn_uri::percent::encode_component(&next)
        ));
    }
    Ok(Body::Text(out))
}

// WHY: an upload's content type is optional and unchecked, so an image is known only by its bytes.
fn may_be_image(content_type: Option<&str>) -> bool {
    content_type.is_some_and(|value| {
        let value = value.to_ascii_lowercase();
        value.starts_with("image/") || value.starts_with("application/octet-stream")
    })
}

fn is_text_type(content_type: Option<&str>) -> bool {
    match content_type {
        None => true,
        Some(value) => {
            let value = value.to_ascii_lowercase();
            value.starts_with("text/")
                || value.contains("json")
                || value.contains("xml")
                || value.contains("yaml")
                || value.contains("csv")
                || value.contains("javascript")
        }
    }
}

async fn render_object(
    service: &BucketService<'_>,
    actor: &BucketActor,
    bucket_id: &str,
    object: &BucketPath,
    address: &str,
    entry: BucketEntry,
) -> Result<Body, String> {
    let size = u64::try_from(entry.size_bytes).unwrap_or(u64::MAX);
    let content_type = entry.content_type.as_deref();
    let is_text = is_text_type(content_type);
    if size <= INLINE_READ_MAX && (is_text || may_be_image(content_type)) {
        let (_, bytes) = service
            .read_bytes(actor, bucket_id, object, INLINE_READ_MAX)
            .await
            .map_err(|error| error.to_string())?;
        let media_type = attachments::measure_media_type(&bytes, object.as_str());
        if media_type.starts_with("image/") {
            return Ok(Body::Image { bytes, media_type });
        }
        if is_text {
            if let Ok(text) = String::from_utf8(bytes) {
                if !text.contains('\0') {
                    return Ok(Body::Text(text));
                }
            }
        }
    }
    Ok(Body::Text(format!(
        "# {address}\n\n\
         An object of {size} bytes that does not read as text here{}.\n\n\
         - sha256: `{}`\n\
         - content type: {}\n\
         - bound by: {} (run {}, job {})\n\
         - created: {}\n\n\
         Fetch it with `cairn bucket get {address} <dest>`; its history is at {address}?history.\n",
        if size > INLINE_READ_MAX {
            " (larger than the 4 MiB read inline)"
        } else {
            ""
        },
        entry.sha256,
        entry.content_type.as_deref().unwrap_or("unknown"),
        entry.issue_uri.as_deref().unwrap_or("a thread run"),
        entry.run_id.as_deref().unwrap_or("-"),
        entry.job_id.as_deref().unwrap_or("-"),
        when(entry.created_at),
    )))
}

fn render_history(address: &str, rows: &[cairn_core::buckets::HistoryEntry]) -> String {
    let mut out = format!("# History of {address}\n\n");
    if rows.is_empty() {
        out.push_str("Nothing was ever bound here.\n");
        return out;
    }
    out.push_str(
        "| when | act | size | sha256 | by | issue | commit |\n|---|---|---|---|---|---|---|\n",
    );
    for row in rows {
        let by = serde_json::from_str::<serde_json::Value>(&row.creator_principal_json)
            .ok()
            .and_then(|value| {
                value
                    .get("node")
                    .and_then(|node| node.as_str().map(str::to_string))
            })
            .unwrap_or_else(|| "operator".to_string());
        out.push_str(&format!(
            "| {} | {} | {} | {} | {by} | {} | {} |\n",
            when(row.created_at),
            if row.tombstone { "delete" } else { "bind" },
            row.size_bytes,
            row.sha256.as_deref().map(short).unwrap_or("-"),
            row.issue_uri.as_deref().unwrap_or("-"),
            row.commit_sha.as_deref().map(short).unwrap_or("-"),
        ));
    }
    out
}

async fn transfer_json(
    service: &BucketService<'_>,
    actor: &BucketActor,
    transfer: Transfer,
    grant_id: &str,
    target: TicketTarget,
    address: &str,
    expected: Option<(String, u64)>,
) -> Result<serde_json::Value, String> {
    if matches!(transfer, Transfer::AlreadyPresent) {
        return Ok(serde_json::json!({"kind": "already_present"}));
    }
    let geometry = match &transfer {
        Transfer::Multipart { geometry, .. } => Some(geometry.clone()),
        _ => None,
    };
    let kind = transfer.kind();
    let method = target.method();
    let executor_ticket = if geometry.is_none() {
        service.mint_executor_ticket(actor, grant_id, target.clone(), expected)
    } else {
        None
    };
    let ticket = service
        .transfer_ticket(actor, grant_id, target, transfer, address)
        .await
        .map_err(|error| error.to_string())?;
    let mut descriptor = match ticket.url {
        Some(url) => serde_json::json!({
            "kind": kind,
            "method": method,
            "url": url,
            "headers": {"authorization": format!("Bearer {}", ticket.token)},
        }),
        None if geometry.is_some() => serde_json::json!({
            "kind": kind,
            "method": method,
            "ticket": ticket.token,
            "geometry": geometry,
        }),
        None => serde_json::json!({
            "kind": kind,
            "method": method,
            "ticket": ticket.token,
        }),
    };
    if let Some(token) = executor_ticket {
        descriptor["executorTicket"] = serde_json::Value::String(token);
    }
    if geometry.is_some() && actor.executor_relay().is_some() {
        descriptor["executorStream"] = serde_json::Value::Bool(true);
    }
    Ok(descriptor)
}

async fn download_descriptor(
    service: &BucketService<'_>,
    actor: &BucketActor,
    bucket_id: &str,
    path: &BucketPath,
    address: &str,
    grant: DownloadGrant,
) -> Result<serde_json::Value, String> {
    let target = TicketTarget::Download {
        bucket_id: bucket_id.to_string(),
        path: path.clone(),
    };
    let DownloadGrant {
        download_id,
        entry,
        transfer,
    } = grant;
    Ok(serde_json::json!({
        "downloadId": download_id,
        "path": entry.path,
        "sha256": entry.sha256,
        "size": entry.size_bytes,
        "expiresAt": chrono::Utc::now().timestamp() + cairn_core::buckets::PRESIGN_TTL_SECS as i64,
        "transfer": transfer_json(service, actor, transfer, &download_id, target, address, Some((entry.sha256.clone(), u64::try_from(entry.size_bytes).map_err(|_| "invalid object size")?))).await?,
    }))
}

pub(crate) async fn upload_descriptor(
    service: &BucketService<'_>,
    actor: &BucketActor,
    grant: UploadGrant,
    path: &BucketPath,
    address: &str,
    sha256: &str,
    size: u64,
) -> Result<serde_json::Value, String> {
    let UploadGrant {
        upload_id,
        expires_at,
        transfer,
    } = grant;
    let target = TicketTarget::Upload {
        upload_id: upload_id.clone(),
    };
    Ok(serde_json::json!({
        "uploadId": upload_id,
        "path": path.as_str(),
        "sha256": sha256,
        "size": size,
        "expiresAt": expires_at / 1000,
        "transfer": transfer_json(service, actor, transfer, &upload_id, target, address, None).await?,
    }))
}
