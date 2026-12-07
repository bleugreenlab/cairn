//! URI resource mutation dispatch and resource-target preview hashing.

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
pub mod packs;
mod projects;
mod recipes;
mod responses;
mod routes;
mod settings;
mod skills;

pub(crate) use blocking::run_blocking_group;
pub(crate) use dispatch::{
    acceptance_debt_section, asking_thread_id, attachment_removal_authority,
    dispatch_resource_change, dispatch_resource_change_under_store, inference_records_authority,
    machine_services_authority, normalize_resource_payloads, queue_authority, rebase_authority,
};
pub(crate) use hash::hash_resource_target;
pub(crate) use mcp::workspace_mcp_authority;
pub(crate) use models_accounts::{
    authorize_account_change, authorize_sign_in, models_account_authority,
    parse_models_account_change, ModelAccountChange,
};
pub(crate) use projects::project_write_crossing_path;
pub(crate) use settings::workspace_settings_authority;

use cairn_core::internal::mcp::types::{ChangeItem, ChangeMode, McpCallbackRequest};
use cairn_core::internal::orchestrator::Orchestrator;
use cairn_core::internal::resource_support::values::ResourceMutationFailure;
use cairn_uri::{classify_uri, CairnResource};

// `data` carries a structured, machine-readable echo of the post-mutation
// state for UI renderers (e.g. the todos snapshot). `serde_json::Value` is not
// `Eq`, so this struct is `PartialEq` only.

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

/// Compose the acknowledgement an agent reads after creating a config resource.
///
/// The address is the resource's canonical `cairn://` URI, never a filesystem
/// path. A project-scoped skill, recipe, or agent is written into whichever
/// checkout is materialized for the caller at the time, so an absolute path
/// names a location that is neither stable across executions nor addressable by
/// the reader. The URI is both, and it is the address a follow-up read or patch
/// actually takes.
pub(super) fn created_resource_ack(kind: &str, id: &str, uri: &str) -> String {
    format!("Created {kind} '{id}' at {uri}")
}

/// `ack` for a library write that left `item` in `layer`, followed, when the
/// layer is a project's and the definition is not in force there, by the
/// refusal a read of it gives: the project is untrusted. The write is not
/// refused, since anyone with a checkout can write `.cairn/`
/// directly; the writer is told the truth at the point of the act.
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

async fn scope_project_path(
    orch: &Orchestrator,
    request: &McpCallbackRequest,
    explicit_project: Option<&str>,
) -> Result<Option<std::path::PathBuf>, String> {
    match explicit_project {
        Some(project) => Ok(Some(
            cairn_core::internal::mcp::handlers::skills_resources::project_path_by_key(
                orch, project,
            )
            .await?,
        )),
        None => Ok(
            cairn_core::internal::mcp::handlers::skills_resources::current_run_project(
                orch, request,
            )
            .await
            .and_then(|(_, path)| path),
        ),
    }
}

/// The layer a library write lands in: the project for a
/// `cairn://p/<key>/...` target, else what `payload.layer` names
/// (`workspace` or `project`), else `None` for "wherever it resolves".
/// Naming a layer is how an agent puts its own definition in front of a pack's.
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
        cairn_core::internal::mcp::handlers::resources::unparsed_uri_refusal(&target, &refusal)
    })?;
    cairn_uri::delegate_thread_descendant(resource)
}
