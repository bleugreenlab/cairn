use cairn_common::contract::ChangeItem;
use cairn_core::internal::callback::types::{ChangeMode, McpCallbackRequest};
use cairn_core::internal::orchestrator::Orchestrator;
use cairn_core::operator_requests::project_preferences::{self, Edit};
use cairn_core_base::resource_support::values::ResourceMutationResult;
use cairn_core_base::text_edits::text_replacement::TextReplacement;
use cairn_uri::CairnResource;

use super::super::build_failure;

pub(super) async fn dispatch(
    orch: &Orchestrator,
    request: &McpCallbackRequest,
    index: usize,
    item: &ChangeItem,
    dry_run: bool,
    resource: &CairnResource,
    applied_data: &mut Option<serde_json::Value>,
) -> ResourceMutationResult<Option<String>> {
    let CairnResource::ProjectPreferences { project } = resource else {
        return Ok(None);
    };
    let fail = |error: String| build_failure(index, item, error);
    let edit = edit(item).map_err(fail)?;
    let prepared = project_preferences::prepare(orch, request, project, edit)
        .await
        .map_err(fail)?;
    if dry_run {
        return Ok(Some(format!(
            "Would ask the operator to change the preferences of {} to {} bytes; nothing would change until they accept",
            prepared.act.project_key,
            prepared.act.body.len()
        )));
    }
    let replaced = prepared.replaces.as_ref().map(|open| open.uri.clone());
    let filed = project_preferences::file(orch, prepared)
        .await
        .map_err(fail)?;
    *applied_data = Some(serde_json::json!({
        "request": filed.request.uri,
        "kind": filed.request.kind.as_str(),
        "state": filed.request.state.as_str(),
        "filed": filed.created,
        "replaced": replaced,
    }));
    Ok(Some(project_preferences::filed_reply(
        &filed,
        replaced.as_deref(),
    )))
}

fn edit(item: &ChangeItem) -> Result<Edit<'_>, String> {
    let payload = item.payload.as_ref().ok_or("the write needs a payload")?;
    let content = || {
        payload
            .get("content")
            .and_then(serde_json::Value::as_str)
            .ok_or_else(|| "payload.content must be a string".to_string())
    };
    match item.mode {
        ChangeMode::Append => {
            let content = content()?;
            if content.trim().is_empty() {
                return Err("payload.content is empty; there is nothing to add".into());
            }
            Ok(Edit::Append(content))
        }
        ChangeMode::Replace => content().map(Edit::Replace),
        ChangeMode::Patch => TextReplacement::from_payload(payload)?
            .map(Edit::Patch)
            .ok_or_else(|| "a patch sends payload.old_string and payload.new_string".into()),
        _ => Err("project preferences take append, patch or replace".into()),
    }
}
