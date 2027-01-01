mod actions;
mod addons;
mod agents;
mod blocking;
mod browsers;
pub(super) mod dispatch;
mod hash;
mod labels;
pub(crate) mod library_plan;
pub(crate) mod mcp;
mod models_accounts;
pub(crate) mod models_clients;
mod not_filed;
pub mod packs;
mod projects;
mod responses;
mod routes;
pub(crate) mod settings;
mod skills;

pub(crate) use blocking::run_blocking_group;
pub(crate) use dispatch::{
    acceptance_debt_section, asking_thread_id, attachment_removal_authority,
    bucket_write_authority, dispatch_resource_change, dispatch_resource_change_under_store,
    enrollment_authority, executor_lease_authority, inference_records_authority,
    machine_services_authority, node_profile_authority, normalize_resource_payloads,
    queue_authority, rebase_authority,
};
pub(crate) use hash::hash_resource_target;
pub(crate) use mcp::workspace_mcp_authority;
pub(crate) use models_accounts::{
    authorize_account_change, authorize_sign_in, installed_provider, models_account_authority,
    parse_models_account_change, ModelAccountChange,
};
pub(crate) use projects::project_write_crossing_path;

use cairn_common::contract::ChangeItem;
use cairn_core::internal::callback::types::{ChangeMode, McpCallbackRequest};
use cairn_core::internal::orchestrator::Orchestrator;
use cairn_core_base::resource_support::values::ResourceMutationFailure;
use cairn_uri::{classify_uri, CairnResource};

pub(super) fn mode_name(mode: ChangeMode) -> &'static str {
    mode.as_str()
}

pub(super) fn build_failure(
    index: usize,
    item: &ChangeItem,
    error: impl Into<String>,
) -> ResourceMutationFailure {
    ResourceMutationFailure {
        index,
        target: item.target.clone(),
        mode: mode_name(item.mode).to_string(),
        kind: "resource".to_string(),
        error: error.into(),
    }
}

pub(super) fn payload_value<'a>(
    payload: &'a serde_json::Value,
    key: &str,
    aliases: &[&str],
) -> Option<&'a serde_json::Value> {
    std::iter::once(key)
        .chain(aliases.iter().copied())
        .find_map(|name| payload.get(name))
}

pub(super) fn payload_str<'a>(
    payload: &'a serde_json::Value,
    key: &str,
    aliases: &[&str],
) -> Option<&'a str> {
    payload_value(payload, key, aliases).and_then(|value| value.as_str())
}

pub(super) fn payload_bool(payload: &serde_json::Value, key: &str) -> Option<bool> {
    payload_value(payload, key, &[]).and_then(|value| value.as_bool())
}

pub(super) fn payload_non_empty_str<'a>(
    payload: &'a serde_json::Value,
    key: &str,
    aliases: &[&str],
) -> Option<&'a str> {
    payload_str(payload, key, aliases).filter(|value| !value.is_empty())
}

pub(super) fn payload_trimmed_non_empty_str<'a>(
    payload: &'a serde_json::Value,
    key: &str,
    aliases: &[&str],
) -> Option<&'a str> {
    payload_str(payload, key, aliases)
        .map(str::trim)
        .filter(|value| !value.is_empty())
}

pub(super) fn created_resource_ack(kind: &str, id: &str, uri: &str) -> String {
    format!("Created {kind} '{id}' at {uri}")
}

pub(super) fn library_write_ack<T: cairn_config::library::LibraryItem>(
    ack: String,
    roots: &cairn_config::library::LibraryRoots,
    kind: cairn_config::library::LibraryKind,
    layer: &cairn_config::library::Origin,
    item: &T,
) -> String {
    if layer.is_workspace() {
        return workspace_write_ack(ack, roots, kind, item.library_id());
    }
    if !layer.is_project() {
        return ack;
    }
    match roots.not_in_force(kind, item) {
        Some(refusal) => format!("{ack}. Not in force: {refusal}"),
        None => ack,
    }
}

pub(super) fn workspace_write_ack(
    ack: String,
    roots: &cairn_config::library::LibraryRoots,
    kind: cairn_config::library::LibraryKind,
    id: &str,
) -> String {
    let shadowing = roots.project.as_ref().filter(|project| {
        project.trust.is_trusted()
            && (roots.broken_definition(kind, id).is_some()
                || library_plan::definition_exists(
                    &project.definitions_root.join(kind.dir()),
                    kind,
                    id,
                ))
    });
    match shadowing {
        Some(project) => format!(
            "{ack} in the workspace. Project {} defines its own {kind} `{id}`, which stays in force there",
            project.key
        ),
        None => ack,
    }
}

async fn scope_roots(
    orch: &Orchestrator,
    request: &McpCallbackRequest,
    explicit_project: Option<&str>,
) -> Result<cairn_config::library::LibraryRoots, String> {
    Ok(
        crate::library_scope::LibraryScope::resolve(orch, request, explicit_project)
            .await?
            .roots,
    )
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum RequestedLayer {
    Workspace,
    Project,
}

fn requested_layer(
    payload: Option<&serde_json::Value>,
    explicit_project: Option<&str>,
) -> Result<Option<RequestedLayer>, String> {
    let requested = match payload.and_then(|payload| payload.get("layer")) {
        None | Some(serde_json::Value::Null) => None,
        Some(value) => match value.as_str().map(str::trim) {
            Some("workspace") => Some(RequestedLayer::Workspace),
            Some("project") => Some(RequestedLayer::Project),
            _ => {
                return Err(format!(
                    "payload.layer must be \"workspace\" or \"project\", not {value}"
                ))
            }
        },
    };
    match (explicit_project, requested) {
        (Some(project), Some(RequestedLayer::Workspace)) => Err(format!(
            "payload.layer \"workspace\" contradicts this address: cairn://p/{project}/... names the project layer. Write the bare address (cairn://agents/ID, cairn://skills/ID, ...) to reach the workspace layer."
        )),
        (Some(_), _) => Ok(Some(RequestedLayer::Project)),
        (None, requested) => Ok(requested),
    }
}

fn write_layer(
    payload: Option<&serde_json::Value>,
    roots: &cairn_config::library::LibraryRoots,
    explicit_project: Option<&str>,
) -> Result<Option<cairn_config::library::Origin>, String> {
    match requested_layer(payload, explicit_project)? {
        None => Ok(None),
        Some(RequestedLayer::Workspace) => Ok(Some(cairn_config::library::Origin::Workspace)),
        Some(RequestedLayer::Project) => roots.project_origin().map(Some).ok_or_else(|| {
            "layer \"project\" needs a project: write from a run in one, or address cairn://p/<key>/..."
                .to_string()
        }),
    }
}

// WHY: a workspace patch must start from the workspace's own definition or the pack's;
// resolving with the project in front would copy project content into the workspace.
fn layer_view(
    roots: &cairn_config::library::LibraryRoots,
    layer: Option<&cairn_config::library::Origin>,
) -> cairn_config::library::LibraryRoots {
    let mut view = roots.clone();
    if layer.is_some_and(cairn_config::library::Origin::is_workspace) {
        view.project = None;
    }
    view
}

pub(super) async fn target_resource_for_request(
    orch: &Orchestrator,
    request: &McpCallbackRequest,
    item: &ChangeItem,
) -> Result<CairnResource, String> {
    resource_for_request(orch, request, &item.target).await
}

pub(crate) async fn resource_for_request(
    orch: &Orchestrator,
    request: &McpCallbackRequest,
    address: &str,
) -> Result<CairnResource, String> {
    let target = cairn_core_base::resource_support::home::resolve_home_relative_resource_uri(
        &orch.db, request, address,
    )
    .await?;
    let routed = match target
        .strip_prefix("cairn://p/")
        .and_then(|rest| rest.split('/').next())
    {
        Some(project) => orch.db.for_project(project).await,
        None => orch.db.local.clone(),
    };
    let target = match super::threads::resolve_migrated_thread_uri(&routed, &target).await? {
        Some((resolved, _)) => resolved,
        None => target,
    };
    let resource = classify_uri(&target).map_err(|refusal| {
        cairn_mcp::handlers::resources::unparsed_uri_refusal(&target, &refusal)
    })?;
    cairn_uri::delegate_thread_descendant(resource)
}
