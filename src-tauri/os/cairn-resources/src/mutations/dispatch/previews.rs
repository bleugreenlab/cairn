use super::super::build_failure;
use crate::previews::resolve_target;
use base64::Engine;
use cairn_common::contract::ChangeItem;
use cairn_common::contract::{PREVIEW_LIVE_RETIRED, PREVIEW_RETIRED_KEYS};
use cairn_core::internal::callback::types::{ChangeMode, McpCallbackRequest};
use cairn_core::internal::orchestrator::Orchestrator;
use cairn_core::previews::screenshots::{self, Gallery, NewScreenshot, PublishMode, Viewport};
use cairn_core_base::attachments::{
    resolve_attachment, store_attachment_bytes, AttachmentKind, AttachmentProvenance,
    AttachmentScope,
};
use cairn_core_base::resource_support::values::ResourceMutationResult;
use cairn_uri::{AttachmentRef, AttachmentScopeRef, CairnResource, ResourceKind};
use std::fmt::Write as _;

const MAX_IMAGE_BYTES: usize = 15 * 1024 * 1024;
const MAX_VIEWPORT_SIDE: u64 = 10_000;
const ITEM_KEYS: &[&str] = &[
    "label",
    "scene",
    "state",
    "theme",
    "viewport",
    "pngBase64",
    "imageUri",
];

#[derive(Debug, PartialEq, Eq)]
enum ImageSource {
    Bytes {
        bytes: Vec<u8>,
        extension: &'static str,
    },
    Stored {
        uri: String,
        ordinal: i32,
    },
}

#[derive(Debug, PartialEq, Eq)]
struct Item {
    label: String,
    scene: Option<String>,
    state: Option<String>,
    theme: Option<String>,
    viewport: Option<Viewport>,
    source: ImageSource,
}

#[derive(Debug, PartialEq, Eq)]
enum PreviewWrite {
    Publish { mode: PublishMode, items: Vec<Item> },
    Delete { ids: Option<Vec<String>> },
}

pub(super) fn legacy_refusal(
    kind: ResourceKind,
    mode: ChangeMode,
    payload: Option<&serde_json::Value>,
) -> Option<String> {
    if !matches!(kind, ResourceKind::NodePreview | ResourceKind::IssuePreview) {
        return None;
    }
    let legacy_key = payload
        .and_then(serde_json::Value::as_object)
        .is_some_and(|map| {
            PREVIEW_RETIRED_KEYS
                .iter()
                .any(|key| map.contains_key(*key))
        });
    (legacy_key || matches!(mode, ChangeMode::Create | ChangeMode::Patch))
        .then(|| PREVIEW_LIVE_RETIRED.to_string())
}

fn image_extension(bytes: &[u8]) -> Option<&'static str> {
    if bytes.starts_with(b"\x89PNG\r\n\x1a\n") {
        Some("png")
    } else if bytes.len() >= 12 && &bytes[..4] == b"RIFF" && &bytes[8..12] == b"WEBP" {
        Some("webp")
    } else {
        None
    }
}

fn decode_image(text: &str, at: &str) -> Result<(Vec<u8>, &'static str), String> {
    let text = text.trim();
    let raw = ["data:image/png;base64,", "data:image/webp;base64,"]
        .iter()
        .find_map(|prefix| text.strip_prefix(prefix))
        .unwrap_or(text);
    if raw.len() / 4 * 3 > MAX_IMAGE_BYTES + 3 {
        return Err(format!(
            "{at}.pngBase64 is over the {} MiB limit for one screenshot",
            MAX_IMAGE_BYTES / (1024 * 1024)
        ));
    }
    let bytes = base64::engine::general_purpose::STANDARD
        .decode(raw)
        .map_err(|error| format!("{at}.pngBase64 is not raw base64: {error}"))?;
    if bytes.len() > MAX_IMAGE_BYTES {
        return Err(format!(
            "{at}.pngBase64 is {} bytes, over the {} MiB limit for one screenshot",
            bytes.len(),
            MAX_IMAGE_BYTES / (1024 * 1024)
        ));
    }
    let extension = image_extension(&bytes)
        .ok_or_else(|| format!("{at}.pngBase64 is not a PNG or WebP image"))?;
    Ok((bytes, extension))
}

fn stored_ordinal(uri: &str, project_key: &str, number: i32, at: &str) -> Result<i32, String> {
    let expected = format!("cairn://p/{project_key}/{number}/images/N");
    match cairn_uri::parse_uri(uri.trim()) {
        Some(CairnResource::ProjectImage {
            project,
            reference:
                AttachmentRef::Scoped {
                    scope: AttachmentScopeRef::Issue(issue),
                    ordinal,
                },
        }) if project.eq_ignore_ascii_case(project_key) && issue == number => Ok(ordinal),
        _ => Err(format!(
            "{at}.imageUri `{uri}` is not an image of this issue; it takes {expected}"
        )),
    }
}

fn text_field(
    item: &serde_json::Map<String, serde_json::Value>,
    key: &str,
    at: &str,
) -> Result<Option<String>, String> {
    match item.get(key) {
        None | Some(serde_json::Value::Null) => Ok(None),
        Some(serde_json::Value::String(text)) => {
            Ok(Some(text.trim().to_string()).filter(|text| !text.is_empty()))
        }
        Some(other) => Err(format!("{at}.{key} is a string, not {other}")),
    }
}

fn parse_viewport(value: Option<&serde_json::Value>, at: &str) -> Result<Option<Viewport>, String> {
    let Some(value) = value.filter(|value| !value.is_null()) else {
        return Ok(None);
    };
    let side = |key: &str| {
        value
            .get(key)
            .and_then(serde_json::Value::as_u64)
            .filter(|side| (1..=MAX_VIEWPORT_SIDE).contains(side))
            .map(|side| side as u32)
    };
    match (side("width"), side("height")) {
        (Some(width), Some(height)) => Ok(Some(Viewport { width, height })),
        _ => Err(format!(
            "{at}.viewport is {{width, height}} in whole pixels from 1 to {MAX_VIEWPORT_SIDE}; got {value}"
        )),
    }
}

fn parse_item(
    value: &serde_json::Value,
    at: &str,
    project_key: &str,
    number: i32,
) -> Result<Item, String> {
    let item = value
        .as_object()
        .ok_or_else(|| format!("{at} is an object {{label, pngBase64 | imageUri, ...}}"))?;
    if let Some(key) = item.keys().find(|key| !ITEM_KEYS.contains(&key.as_str())) {
        let why = if key == "commitId" {
            ": Cairn stamps the branch head's commit itself"
        } else {
            ""
        };
        return Err(format!(
            "{at}.{key} is not accepted{why}; an entry takes {}",
            ITEM_KEYS.join(", ")
        ));
    }
    let label = text_field(item, "label", at)?
        .ok_or_else(|| format!("{at}.label is required and not empty"))?;
    let theme = text_field(item, "theme", at)?;
    if let Some(theme) = theme
        .as_deref()
        .filter(|theme| !matches!(*theme, "light" | "dark"))
    {
        return Err(format!("{at}.theme is light or dark, not {theme}"));
    }
    let source = match (
        text_field(item, "pngBase64", at)?,
        text_field(item, "imageUri", at)?,
    ) {
        (Some(data), None) => {
            let (bytes, extension) = decode_image(&data, at)?;
            ImageSource::Bytes { bytes, extension }
        }
        (None, Some(uri)) => ImageSource::Stored {
            ordinal: stored_ordinal(&uri, project_key, number, at)?,
            uri,
        },
        (Some(_), Some(_)) => {
            return Err(format!(
                "{at} carries both pngBase64 and imageUri; give exactly one"
            ))
        }
        (None, None) => {
            return Err(format!(
                "{at} needs its image: pngBase64 (raw base64 of a PNG or WebP) or imageUri (an image already on this issue)"
            ))
        }
    };
    Ok(Item {
        label,
        scene: text_field(item, "scene", at)?,
        state: text_field(item, "state", at)?,
        theme,
        viewport: parse_viewport(item.get("viewport"), at)?,
        source,
    })
}

fn parse_write(
    mode: ChangeMode,
    payload: Option<&serde_json::Value>,
    project_key: &str,
    number: i32,
) -> Result<PreviewWrite, String> {
    match mode {
        ChangeMode::Replace | ChangeMode::Append => {
            let publish = if mode == ChangeMode::Replace {
                PublishMode::Replace
            } else {
                PublishMode::Append
            };
            let entries = payload
                .and_then(|payload| payload.get("screenshots"))
                .and_then(serde_json::Value::as_array)
                .ok_or("screenshots is a list of {label, scene?, state?, theme?, viewport?, pngBase64 | imageUri}")?;
            if entries.is_empty() {
                return Err(
                    "screenshots is empty, which would publish nothing; to clear the gallery write mode delete"
                        .to_string(),
                );
            }
            let items = entries
                .iter()
                .enumerate()
                .map(|(index, entry)| {
                    parse_item(entry, &format!("screenshots[{index}]"), project_key, number)
                })
                .collect::<Result<Vec<_>, _>>()?;
            Ok(PreviewWrite::Publish {
                mode: publish,
                items,
            })
        }
        ChangeMode::Delete => {
            let Some(value) = payload
                .and_then(|payload| payload.get("ids"))
                .filter(|value| !value.is_null())
            else {
                return Ok(PreviewWrite::Delete { ids: None });
            };
            let ids = value
                .as_array()
                .and_then(|ids| {
                    ids.iter()
                        .map(|id| id.as_str().map(|id| id.trim().to_string()))
                        .collect::<Option<Vec<_>>>()
                })
                .ok_or("ids is a list of the entry ids a read of cairn:~/preview shows")?;
            if ids.is_empty() {
                return Err(
                    "ids is empty, which names nothing to remove; omit ids to clear the whole gallery"
                        .to_string(),
                );
            }
            Ok(PreviewWrite::Delete { ids: Some(ids) })
        }
        other => Err(format!(
            "preview screenshots take modes replace, append and delete, not {other:?}"
        )),
    }
}

fn file_stem(label: &str) -> String {
    let stem: String = label
        .chars()
        .map(|ch| {
            if ch.is_ascii_alphanumeric() {
                ch.to_ascii_lowercase()
            } else {
                '-'
            }
        })
        .collect();
    let stem = stem.trim_matches('-');
    if stem.is_empty() {
        "screenshot".to_string()
    } else {
        stem.chars().take(60).collect()
    }
}

fn now_ms() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |since| since.as_millis() as u64)
}

async fn ingest(
    orch: &Orchestrator,
    target: &crate::previews::PreviewTarget,
    mut items: Vec<Item>,
) -> Result<Vec<NewScreenshot>, String> {
    let images = orch.db.for_project(&target.project_key).await;
    let issue_scope = AttachmentScopeRef::Issue(target.number);
    for (index, item) in items.iter_mut().enumerate() {
        if let ImageSource::Stored { uri, ordinal } = &mut item.source {
            let row = resolve_attachment(
                &images,
                &target.project_id,
                &target.project_key,
                &issue_scope,
                *ordinal,
            )
            .await
            .map_err(|error| format!("screenshots[{index}].imageUri `{uri}`: {error}"))?;
            if row.kind != AttachmentKind::Image
                || row.removal.is_some()
                || row.retired_at.is_some()
            {
                return Err(format!(
                    "screenshots[{index}].imageUri `{uri}` is not a readable image"
                ));
            }
            *uri = row.canonical_uri(&target.project_key);
        }
    }
    let scope = AttachmentScope::new(target.project_id.clone(), target.project_key.clone())
        .in_issue(Some(target.number));
    let mut stored = Vec::with_capacity(items.len());
    for (index, item) in items.into_iter().enumerate() {
        let image_uri = match item.source {
            ImageSource::Stored { uri, .. } => uri,
            ImageSource::Bytes { bytes, extension } => {
                store_attachment_bytes(
                    &images,
                    &scope,
                    bytes,
                    &format!("preview-{}.{extension}", file_stem(&item.label)),
                    Some(if extension == "png" {
                        "image/png"
                    } else {
                        "image/webp"
                    }),
                    &AttachmentProvenance::default(),
                )
                .await
                .map_err(|error| format!("storing screenshots[{index}]: {error}"))?
                .uri
            }
        };
        stored.push(NewScreenshot {
            label: item.label,
            scene: item.scene,
            state: item.state,
            theme: item.theme,
            viewport: item.viewport,
            image_uri,
        });
    }
    Ok(stored)
}

fn dry_run_summary(write: &PreviewWrite, uri: &str) -> String {
    match write {
        PreviewWrite::Publish { mode, items } => format!(
            "Would {} {} preview screenshot(s) at {uri}",
            match mode {
                PublishMode::Replace => "replace the gallery with",
                PublishMode::Append => "append",
            },
            items.len()
        ),
        PreviewWrite::Delete { ids: None } => {
            format!("Would clear the preview screenshots at {uri}")
        }
        PreviewWrite::Delete { ids: Some(ids) } => {
            format!("Would remove {} preview screenshot(s) at {uri}", ids.len())
        }
    }
}

pub(super) async fn dispatch(
    orch: &Orchestrator,
    _request: &McpCallbackRequest,
    index: usize,
    item: &ChangeItem,
    dry_run: bool,
    resource: &CairnResource,
) -> ResourceMutationResult<Option<String>> {
    let (project_key, number) = match resource {
        CairnResource::NodePreview {
            project, number, ..
        }
        | CairnResource::IssuePreview { project, number } => (project.clone(), *number),
        _ => return Ok(None),
    };
    let fail = |error: String| build_failure(index, item, error);
    let write =
        parse_write(item.mode, item.payload.as_ref(), &project_key, number).map_err(fail)?;
    if dry_run {
        return Ok(Some(dry_run_summary(&write, &resource.to_uri())));
    }
    let target = resolve_target(orch, resource).await.map_err(fail)?;
    let summary = match write {
        PreviewWrite::Publish { mode, items } => {
            let entries = ingest(orch, &target, items).await.map_err(fail)?;
            let head = screenshots::branch_head(orch, &target.project_id, &target.branch).await;
            let gallery = Gallery {
                project_id: target.project_id.clone(),
                branch: target.branch.clone(),
                issue_id: target.issue_id.clone(),
            };
            let rows = screenshots::publish(
                &orch.db.local,
                &gallery,
                mode,
                entries,
                head.as_ref().ok().cloned(),
                now_ms(),
            )
            .await
            .map_err(fail)?;
            screenshots::announce(orch, &target.project_id, &target.branch).await;
            let mut out = format!(
                "{} {} preview screenshot(s) on `{}`, ",
                match mode {
                    PublishMode::Replace => "Replaced the gallery with",
                    PublishMode::Append => "Appended",
                },
                rows.len(),
                target.branch
            );
            match &head {
                Ok(commit) => {
                    let _ = writeln!(out, "stamped at the branch head `{commit}`.\n");
                }
                Err(error) => {
                    let _ = writeln!(
                        out,
                        "with no commit: the branch head could not be read ({error}).\n"
                    );
                }
            }
            for row in &rows {
                let _ = writeln!(
                    out,
                    "- `{}` {}: {}\n  ![{}]({})",
                    row.id, row.label, row.image_uri, row.label, row.image_uri
                );
            }
            if mode == PublishMode::Replace {
                out.push_str("\nEarlier images stay readable at their addresses.");
            }
            out
        }
        PreviewWrite::Delete { ids } => {
            let removed =
                screenshots::delete(&orch.db.local, &target.project_id, &target.branch, ids)
                    .await
                    .map_err(fail)?;
            screenshots::announce(orch, &target.project_id, &target.branch).await;
            format!(
                "Removed {removed} preview screenshot(s) from `{}`; their images stay readable at their addresses.",
                target.branch
            )
        }
    };
    Ok(Some(summary))
}

#[cfg(test)]
mod tests;
