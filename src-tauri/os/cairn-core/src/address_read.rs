use cairn_common::protocol::DispatchOrigin;
use cairn_common::query::split_target_query;
use cairn_common::read::{ReadBatchEnvelope, SegmentKind};
use cairn_core_base::git::object_read::ObjectReadService;
use cairn_uri::{delegate_thread_descendant, parse_uri};
use serde::Serialize;
use serde_json::json;

use crate::callback::types::McpCallbackRequest;
use crate::orchestrator::Orchestrator;

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum AddressReadError {
    NotAnAddress(String),
    Failed(String),
}

impl std::fmt::Display for AddressReadError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::NotAnAddress(message) | Self::Failed(message) => f.write_str(message),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct AddressRead {
    pub uri: String,
    pub body: String,
    pub affordances: Vec<String>,
    pub failed: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub continuation: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub revision: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub search_snapshot: Option<SearchSnapshot>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct SearchSnapshot {
    pub project_id: String,
    pub revision: String,
}

#[doc(hidden)]
pub fn gate(uri: &str) -> Result<&str, AddressReadError> {
    let target = uri.trim();
    let translated = cairn_uri::legacy::translate(target);
    let canonical = translated
        .as_ref()
        .map_or(target, |redirect| redirect.uri.as_str());
    let identity = canonical.split(['?', '#']).next().unwrap_or_default();
    let resolves = target.starts_with("cairn://")
        && parse_uri(identity)
            .and_then(|resource| delegate_thread_descendant(resource).ok())
            .is_some();
    if resolves {
        Ok(target)
    } else {
        Err(AddressReadError::NotAnAddress(format!(
            "{target}: the Read pane reads cairn:// addresses, and this one names nothing"
        )))
    }
}

#[doc(hidden)]
pub fn revision_file(target: &str) -> Result<(String, String), AddressReadError> {
    let split = split_target_query(target).map_err(AddressReadError::NotAnAddress)?;
    let path = split.identity.strip_prefix("file:").unwrap_or_default();
    if path.contains(['\\', '\0'])
        || path.as_bytes().get(1) == Some(&b':')
        || path.split('/').any(|part| matches!(part, "" | "." | ".."))
    {
        return Err(AddressReadError::NotAnAddress(
            "A revision file read requires a normalized repository-relative path".into(),
        ));
    }
    match split.params.as_slice() {
        [branch] if branch.key == "branch" && !branch.value.trim().is_empty() => {
            Ok((path.into(), branch.value.clone()))
        }
        _ => Err(AddressReadError::NotAnAddress(
            "A revision file read requires exactly one branch query parameter".into(),
        )),
    }
}

async fn read_revision_file(
    orch: &Orchestrator,
    project_id: &str,
    path: String,
    branch: &str,
) -> Result<(String, String), String> {
    let resolved = crate::runs::branch::resolve_for_project_read(orch, project_id, branch).await?;
    tokio::task::spawn_blocking(move || {
        let service =
            ObjectReadService::new(resolved.object_repository_path, resolved.commit_id, path)?;
        let bytes = service.bytes().map_err(|error| error.to_string())?;
        let text =
            String::from_utf8(bytes).map_err(|_| "The file is not UTF-8 text".to_string())?;
        Ok((text, service.commit_id().to_string()))
    })
    .await
    .map_err(|error| error.to_string())?
}

pub async fn read_address(
    orch: &Orchestrator,
    uri: &str,
    project_id: Option<&str>,
    origin: DispatchOrigin,
) -> Result<AddressRead, AddressReadError> {
    let target = uri.trim();
    if target.starts_with("file:") {
        let (path, branch) = revision_file(target)?;
        let project_id = project_id.filter(|id| !id.is_empty()).ok_or_else(|| {
            AddressReadError::NotAnAddress("A revision file read requires a project ID".into())
        })?;
        let (body, revision) = match read_revision_file(orch, project_id, path, &branch).await {
            Ok((body, revision)) => (body, Some(revision)),
            Err(error) => (error, None),
        };
        return Ok(AddressRead {
            uri: target.to_string(),
            body,
            affordances: Vec::new(),
            failed: revision.is_none(),
            continuation: None,
            revision,
            search_snapshot: None,
        });
    }
    let target = gate(target)?;
    let request = McpCallbackRequest {
        tool: "read_batch".to_string(),
        payload: json!({ "paths": [target], "include_bodies": true }),
        origin: Some(origin),
        ..Default::default()
    };
    let output = orch
        .callbacks()
        .dispatch_tool(orch, &request)
        .await
        .into_inner();
    let envelope: ReadBatchEnvelope = serde_json::from_str(&output.content).map_err(|error| {
        AddressReadError::Failed(format!(
            "the read of {target} returned no envelope: {error}"
        ))
    })?;
    let failed = envelope
        .segments
        .first()
        .is_some_and(|segment| segment.kind == SegmentKind::Error);
    let continuation = envelope
        .segments
        .first()
        .and_then(|segment| segment.continuation.clone());
    let mut body = envelope
        .bodies
        .and_then(|bodies| bodies.into_iter().next())
        .unwrap_or(envelope.text);
    if let Some(redirect) = cairn_uri::legacy::translate(target) {
        let notice = redirect.from.notice();
        if !body.starts_with(notice) {
            body = format!("{notice}\n{body}");
        }
    }
    let affordances = envelope
        .affordances
        .into_iter()
        .map(|affordance| affordance.block)
        .filter(|block| !block.is_empty() && !body.contains(block.as_str()))
        .collect();
    let identity = target.split(['?', '#']).next().unwrap_or_default();
    let search_snapshot = match parse_uri(identity) {
        Some(cairn_uri::CairnResource::StoredSearch { id }) if !failed => orch
            .search()
            .stored_snapshot(orch, id)
            .await
            .map_err(AddressReadError::Failed)?,
        _ => None,
    };
    Ok(AddressRead {
        uri: target.to_string(),
        body,
        affordances,
        failed,
        continuation,
        revision: None,
        search_snapshot,
    })
}
