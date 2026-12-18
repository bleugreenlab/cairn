mod actions;
mod agents;
mod blocking;
mod browsers;
pub(super) mod dispatch;
mod hash;
mod labels;
pub(crate) mod library_plan;
mod mcp;
mod models_accounts;
pub(crate) mod models_clients;
mod not_filed;
pub mod packs;
mod projects;
mod recipes;
mod responses;
mod routes;
pub(crate) mod settings;
mod skills;

pub(crate) use blocking::run_blocking_group;
pub(crate) use dispatch::{
    acceptance_debt_section, asking_thread_id, attachment_removal_authority,
    bucket_write_authority, dispatch_resource_change, dispatch_resource_change_under_store,
    executor_lease_authority, inference_records_authority, machine_services_authority,
    normalize_resource_payloads, queue_authority, rebase_authority,
};
pub(crate) use hash::hash_resource_target;
pub(crate) use mcp::workspace_mcp_authority;
pub(crate) use models_accounts::{
    authorize_account_change, authorize_sign_in, models_account_authority,
    parse_models_account_change, ModelAccountChange,
};
pub(crate) use projects::project_write_crossing_path;
pub(crate) use settings::workspace_settings_authority;

use cairn_core::internal::callback::types::{ChangeItem, ChangeMode, McpCallbackRequest};
use cairn_core::internal::orchestrator::Orchestrator;
use cairn_core::internal::resource_support::values::ResourceMutationFailure;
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
    if !layer.is_project() {
        return ack;
    }
    match roots.not_in_force(kind, item) {
        Some(refusal) => format!("{ack}. Not in force: {refusal}"),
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

fn write_layer(
    payload: &serde_json::Value,
    roots: &cairn_config::library::LibraryRoots,
    explicit_project: Option<&str>,
) -> Result<Option<cairn_config::library::Origin>, String> {
    use cairn_config::library::Origin;
    let project = || {
        roots.project_origin().ok_or_else(|| {
            "layer \"project\" needs a project: write from a run in one, or address cairn://p/<key>/..."
                .to_string()
        })
    };
    if explicit_project.is_some() {
        return project().map(Some);
    }
    match payload_trimmed_non_empty_str(payload, "layer", &[]) {
        None => Ok(None),
        Some("workspace") => Ok(Some(Origin::Workspace)),
        Some("project") => project().map(Some),
        Some(other) => Err(format!(
            "payload.layer must be \"workspace\" or \"project\", not \"{other}\""
        )),
    }
}

pub(super) async fn target_resource_for_request(
    orch: &Orchestrator,
    request: &McpCallbackRequest,
    item: &ChangeItem,
) -> Result<CairnResource, String> {
    let target = cairn_core::internal::resource_support::home::resolve_home_relative_resource_uri(
        &orch.db,
        request,
        &item.target,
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
