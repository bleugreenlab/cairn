use super::super::{build_failure, mode_name};
use cairn_core::internal::callback::types::{ChangeItem, ChangeMode, McpCallbackRequest};
use cairn_core::internal::orchestrator::Orchestrator;
use cairn_core::internal::resource_support::values::ResourceMutationResult;
use cairn_uri::CairnResource;

pub(super) async fn dispatch(
    orch: &Orchestrator,
    request: &McpCallbackRequest,
    index: usize,
    item: &ChangeItem,
    dry_run: bool,
    resource: &CairnResource,
) -> ResourceMutationResult<Option<String>> {
    let (
        CairnResource::NodePage { .. },
        mode @ (ChangeMode::Create | ChangeMode::Patch | ChangeMode::Delete),
    ) = (resource, item.mode)
    else {
        return Ok(None);
    };
    let address =
        cairn_core::pages::PageAddress::from_resource(resource).expect("a NodePage names a page");
    if request.run_id.as_deref().is_none_or(str::is_empty) {
        return Err(build_failure(
            index,
            item,
            "Pages are written by their owning thread: this request carries no run identity, \
             and a run-less write cannot be told apart from an agent that dropped its own.",
        ));
    }
    let agent = cairn_core_base::run_context::authenticated_agent(&orch.db, request)
        .await
        .map_err(|error| {
            build_failure(
                index,
                item,
                format!("A page write must come from a run Cairn can resolve: {error}"),
            )
        })?;
    let writer = cairn_core::pages::PageWriter {
        job_id: agent.job_id,
    };
    if matches!(mode, ChangeMode::Delete) {
        return cairn_core::pages::delete_page(orch, &address, &writer, dry_run)
            .await
            .map(Some)
            .map_err(|error| build_failure(index, item, error));
    }
    let payload = item.payload.as_ref().ok_or_else(|| {
        build_failure(
            index,
            item,
            format!("mode={} requires a page payload", mode_name(mode)),
        )
    })?;
    cairn_core::pages::write_page(
        orch,
        &address,
        &writer,
        payload,
        matches!(mode, ChangeMode::Patch),
        dry_run,
    )
    .await
    .map(Some)
    .map_err(|error| build_failure(index, item, error))
}
