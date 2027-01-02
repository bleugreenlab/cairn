use cairn_common::query::split_target_query;
use cairn_common::read::{BodyFormat, NaturalUnit};
use cairn_core::internal::callback::types::McpCallbackRequest;
use cairn_core::internal::orchestrator::Orchestrator;
use cairn_core_base::resource_support::affordance::{
    affordance_from_spec, affordance_spec_for_kind,
};
use cairn_core_base::resource_support::home::resolve_home_relative_resource_uri;
use cairn_core_base::resource_support::query::find_query_value;
use cairn_core_base::resource_support::values::RenderedResource;
use cairn_uri::{parse_uri, CairnResource};

use super::produce::produce_cairn_resource;
use super::window::window_captured_text;

pub async fn read_cairn_resource(
    orch: &Orchestrator,
    request: &McpCallbackRequest,
    uri: &str,
) -> String {
    let rendered = produce_cairn_resource(orch, request, uri).await;
    match rendered.affordance {
        Some(affordance) if !affordance.block.is_empty() => {
            format!("{}\n\n{}", rendered.content, affordance.block)
        }
        _ => rendered.content,
    }
}

pub(super) struct ReadTarget {
    pub(super) identity: String,
    pub(super) migrated_annotation: Option<String>,
    pub(super) resource: CairnResource,
}

pub(super) async fn resolve_read_target(
    orch: &Orchestrator,
    request: &McpCallbackRequest,
    identity: &str,
) -> Result<ReadTarget, String> {
    let identity = resolve_home_relative_resource_uri(&orch.db, request, identity).await?;

    let routed_for_alias = match identity
        .strip_prefix("cairn://p/")
        .and_then(|rest| rest.split('/').next())
    {
        Some(project) => orch.db.for_project(project).await,
        None => orch.db.local.clone(),
    };
    let (identity, migrated_annotation) =
        match crate::threads::resolve_migrated_thread_uri(&routed_for_alias, &identity).await? {
            Some((resolved, canonical)) => (resolved, Some(canonical)),
            None => (identity, None),
        };

    let resource = cairn_uri::classify_uri(&identity).map_err(|refusal| {
        cairn_mcp::handlers::resources::unparsed_uri_refusal(&identity, &refusal)
    })?;

    let resource = cairn_uri::delegate_thread_descendant(resource)?;
    if let Some(cairn_common::protocol::DispatchOrigin::EnrolledRemoteClient {
        page_project_id: Some(project_id),
        ..
    }) = &request.origin
    {
        match &resource {
            CairnResource::ThreadDb { project, .. }
            | CairnResource::ThreadDbTable { project, .. }
            | CairnResource::ThreadDbRow { project, .. } => {
                let db = orch.db.for_project(project).await;
                let owner = cairn_core_base::run_context::project_id_by_key(&db, project).await?;
                if owner != *project_id {
                    return Err("A page reads thread databases only in its own project.".into());
                }
            }
            CairnResource::Db | CairnResource::DbTable { .. } | CairnResource::DbRow { .. } => {}
            _ => return Err("A page reads only database rows.".into()),
        }
    }
    Ok(ReadTarget {
        identity,
        migrated_annotation,
        resource,
    })
}

pub(super) async fn produce_mcp_resource(
    orch: &Orchestrator,
    request: &McpCallbackRequest,
    uri: &str,
) -> RenderedResource {
    let invalid = |error: &str| {
        RenderedResource::failed(format!("Invalid resource URI: {uri} ({error})"), None)
    };
    let split = match split_target_query(uri) {
        Ok(split) => split,
        Err(error) => return invalid(&error),
    };
    let Some(address) = parse_uri(&split.identity) else {
        return invalid("it names no MCP server");
    };
    let CairnResource::Mcp { server, resource } = address.clone() else {
        return invalid("it names no MCP server");
    };
    for key in ["offset", "limit", "char_offset"] {
        if let Some(value) = find_query_value(&split.params, key) {
            if value.parse::<i64>().is_err() {
                return invalid(&format!(
                    "`{key}` chooses lines of the result and takes a whole number, not `{value}`; \
                     to send the server a parameter named `{key}`, write its first letter as a percent escape"
                ));
            }
        }
    }
    let body =
        cairn_mcp::handlers::mcp_resources::handle_mcp_read(orch, request, server, resource).await;
    match body.and_then(|body| window_captured_text(request, &split.params, body)) {
        Ok(mut rendered) => {
            if rendered.natural_unit == NaturalUnit::Line {
                rendered.body_format = BodyFormat::Markdown;
            }
            rendered
        }
        Err(error) => RenderedResource::failed(
            error,
            affordance_spec_for_kind(address.kind(), Some(&address))
                .map(|spec| affordance_from_spec(spec, &address.to_uri())),
        ),
    }
}
