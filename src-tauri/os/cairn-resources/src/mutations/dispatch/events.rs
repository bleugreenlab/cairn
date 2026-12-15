use super::super::build_failure;
use cairn_core::internal::callback::types::{ChangeItem, ChangeMode, McpCallbackRequest};
use cairn_core::internal::orchestrator::Orchestrator;
use cairn_core::internal::resource_support::values::ResourceMutationResult;
use cairn_uri::CairnResource;

/// Mint (append on the collection), rotate (patch on a member), and revoke
/// (delete on a member) ingress endpoints.
pub(super) async fn dispatch(
    o: &Orchestrator,
    r: &McpCallbackRequest,
    i: usize,
    x: &ChangeItem,
    dry: bool,
    u: &CairnResource,
) -> ResourceMutationResult<Option<String>> {
    let outcome = match (u, x.mode) {
        (CairnResource::ProjectEventFeedback { project }, ChangeMode::Append) => {
            use cairn_core::routes::feedback::{apply_label, labeller, LabelPayload};
            let payload = super::append_payload(i, x)?;
            let payload =
                LabelPayload::parse(payload).map_err(|error| build_failure(i, x, error))?;
            let who = labeller(o, r)
                .await
                .map_err(|error| build_failure(i, x, error))?;
            apply_label(o, r, project, &who, &payload, dry).await
        }

        (CairnResource::ProjectEventEndpoints { project }, ChangeMode::Append) => {
            if dry {
                return Ok(Some("Would mint an ingress endpoint".into()));
            }
            let payload = x
                .payload
                .as_ref()
                .ok_or_else(|| build_failure(i, x, "payload required"))?;
            crate::event_endpoints::mint(o, project, payload).await
        }
        (CairnResource::ProjectEventEndpoint { project, name }, ChangeMode::Patch) => {
            if dry {
                return Ok(Some(format!("Would rotate ingress endpoint {name}")));
            }
            let payload = x
                .payload
                .as_ref()
                .ok_or_else(|| build_failure(i, x, "payload required"))?;
            crate::event_endpoints::patch(o, project, name, payload).await
        }
        (CairnResource::ProjectEventEndpoint { project, name }, ChangeMode::Delete) => {
            if dry {
                return Ok(Some(format!("Would revoke ingress endpoint {name}")));
            }
            crate::event_endpoints::revoke(o, project, name).await
        }
        _ => return Ok(None),
    };
    outcome
        .map(Some)
        .map_err(|error| build_failure(i, x, error))
}
