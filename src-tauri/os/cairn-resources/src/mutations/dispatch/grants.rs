use super::super::build_failure;
use cairn_common::contract::ChangeItem;
use cairn_core::authorization::revoke::{check_holder, Revoker};
use cairn_core::internal::callback::types::{ChangeMode, McpCallbackRequest};
use cairn_core::internal::orchestrator::Orchestrator;
use cairn_core_base::resource_support::values::ResourceMutationResult;
use cairn_uri::CairnResource;

pub(super) async fn dispatch(
    orch: &Orchestrator,
    request: &McpCallbackRequest,
    index: usize,
    item: &ChangeItem,
    dry_run: bool,
    resource: &CairnResource,
) -> ResourceMutationResult<Option<String>> {
    let summary = match (resource, item.mode) {
        (CairnResource::Grant { id }, ChangeMode::Patch) => {
            let stored_id = cairn_core_base::resource_support::grants::stored_grant_id(id);
            let payload = item
                .payload
                .as_ref()
                .ok_or_else(|| build_failure(index, item, "mode=patch requires payload"))?;
            if payload.get("revoke").and_then(serde_json::Value::as_bool) != Some(true) {
                return Err(build_failure(
                    index,
                    item,
                    "payload.revoke must be true; revoking is the only patch a grant accepts",
                ));
            }
            let grant = cairn_core::authorization::get_grant(&orch.db.local, &stored_id)
                .await
                .map_err(|error| build_failure(index, item, error))?;
            let Some(grant) = grant else {
                return Ok(Some(format!("Authority grant '{id}' does not exist")));
            };
            let revoker = Revoker::resolve(orch, request).await;
            check_holder(id, &grant, &revoker)
                .map_err(|refusal| build_failure(index, item, refusal))?;
            if dry_run {
                format!("Would revoke authority grant '{id}'")
            } else {
                let revoked = cairn_core::authorization::revoke_grant(
                    &orch.db.local,
                    &stored_id,
                    Some(&revoker.label()),
                )
                .await
                .map_err(|error| build_failure(index, item, error))?;
                if revoked {
                    format!(
                        "Revoked authority grant '{id}'; it stops authorizing on the next check"
                    )
                } else {
                    format!("Authority grant '{id}' was already revoked")
                }
            }
        }
        _ => return Ok(None),
    };
    Ok(Some(summary))
}
