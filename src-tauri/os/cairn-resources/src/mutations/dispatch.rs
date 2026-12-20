//! Write-side dispatcher for `cairn://` resource mutations.
//!
//! `dispatch_resource_change` gates each `(resource, mode)` pair against the
//! contract table, then routes it to the owning resource-family submodule under
//! `dispatch/`. Each family module re-matches its own arms verbatim and returns
//! `Ok(None)` for pairs it does not own, so the chain below preserves the
//! original single-`match` dispatch order and rejection paths. The contract
//! gate, `append_payload`, and `wants_return_content` stay here as shared
//! infrastructure; per-family payload parsing and arm bodies live in the
//! submodules.

mod actions;
mod agents;
mod artifacts;
mod attachments;
pub(crate) use attachments::attachment_removal_authority;
mod batches;
mod browsers;
mod buckets;
pub(crate) use buckets::bucket_write_authority;
mod bug;
mod channels;
mod checks;
mod events;
mod executions;
mod executor_lease;
pub(crate) use executor_lease::executor_lease_authority;
mod executors;
pub(crate) use executors::machine_services_authority;
mod feed;
mod grants;
mod inference;
pub(crate) use inference::inference_records_authority;
mod dev_launch_ticket;
mod issues;
mod labels;
mod mcp;
mod merge_queue;
mod messages;
mod metrics;
mod models;
mod models_accounts;
mod nodes;
mod notices;
mod operator;
mod packs;
mod pages;
mod posts;
mod previews;
mod progress;
mod projects;
mod prompts;
mod publish;
mod queue;
pub(crate) use queue::{asking_thread_id, queue_authority};
mod rebase;
pub(crate) use rebase::{acceptance_debt_section, rebase_authority};
mod broadcast;
mod headlines;
mod recipes;
mod repls;
mod requests;
mod responses;
mod routes;
mod services;
mod settings;
mod skills;
mod tenets;
mod terminals;
mod threads;
mod todos;
mod wakes;

#[cfg(test)]
mod broadcast_tests;
#[cfg(test)]
mod check_request_cancel_tests;
#[cfg(test)]
mod child_thread_address_tests;
#[cfg(test)]
mod child_thread_reporting_tests;
#[cfg(test)]
mod filing_receipt_bench_tests;
#[cfg(test)]
mod issue_mutation_tests;
#[cfg(test)]
mod models_account_tests;
#[cfg(test)]
mod resolved_issue_filing_tests;
#[cfg(test)]
mod resource_gate_tests;
#[cfg(test)]
pub(crate) mod thread_adoption_tests;
#[cfg(test)]
mod thread_move_tests;
#[cfg(test)]
mod thread_mutation_tests;
#[cfg(test)]
mod thread_opening_tests;

use super::{build_failure, mode_name, target_resource_for_request};
use cairn_common::contract::{contract_for, KeyType, MutationSpec};
use cairn_core::internal::callback::types::{ChangeItem, ChangeMode, McpCallbackRequest};
use cairn_core::internal::orchestrator::Orchestrator;
use cairn_core::internal::resource_support::payload_keys::{
    candidate_specs, normalize_payload_keys, retired_noop_keys,
};
use cairn_core::internal::resource_support::values::ResourceAppliedChange;
use cairn_core::internal::resource_support::values::ResourceMutationResult;
use cairn_platform::stack::off_frame;
use cairn_uri::CairnResource;
use cairn_uri::ResourceKind;

/// Who a resource write acts for: the verified desktop operator, or the run's
/// job and that job's home URI.
pub(super) enum Writer {
    Operator,
    Run { job_id: String, home: String },
}

impl Writer {
    /// The principal a write names in what it records and answers.
    pub(super) fn principal(&self) -> &str {
        match self {
            Self::Operator => "operator",
            Self::Run { home, .. } => home,
        }
    }
}

pub(super) async fn writer(
    orch: &Orchestrator,
    request: &McpCallbackRequest,
) -> Result<Writer, String> {
    if request.is_desktop_operator() {
        return Ok(Writer::Operator);
    }
    if request.run_id.as_deref().is_none_or(str::is_empty) || request.speaks_for_no_run() {
        return Err("This write requires the desktop operator or an authenticated run".into());
    }
    let agent = cairn_core_base::run_context::authenticated_agent(&orch.db, request).await?;
    Ok(Writer::Run {
        job_id: agent.job_id,
        home: agent.home,
    })
}

/// Who a pull-request merge or close journals as its actor: the verified
/// desktop operator, or the authenticated run's home. `None` when the request
/// is neither; the CLI's `_cairn_origin` stamp is never evidence of the
/// operator, since an agent's own shell runs the CLI too.
pub(super) async fn resolution_attribution(
    orch: &Orchestrator,
    request: &McpCallbackRequest,
) -> Option<cairn_core::merge_requests::resolution::PrResolutionAttribution> {
    use cairn_core::merge_requests::resolution::PrResolutionAttribution;
    match writer(orch, request).await.ok()? {
        Writer::Operator => Some(PrResolutionAttribution::operator_ui()),
        Writer::Run { home, .. } => Some(PrResolutionAttribution::agent(home)),
    }
}

fn append_payload(index: usize, item: &ChangeItem) -> ResourceMutationResult<&serde_json::Value> {
    item.payload
        .as_ref()
        .ok_or_else(|| build_failure(index, item, "mode=append requires payload"))
}

/// Build the "unsupported mutation" rejection by enumerating the resource's
/// valid mutations from the contract table.
fn render_unsupported(kind: ResourceKind, mode: ChangeMode) -> String {
    let mut out = format!(
        "Unsupported resource mutation: mode '{}' is not valid for this resource.",
        mode_name(mode)
    );
    match contract_for(kind) {
        Some(contract) if !contract.mutations.is_empty() => {
            out.push_str(" Supported mutations:");
            for spec in contract.mutations {
                out.push_str(&format!(
                    "\n- {} (mode={}): {}",
                    spec.label,
                    mode_name(spec.mode),
                    spec.example
                ));
            }
        }
        _ => out.push_str(" This resource is read-only."),
    }
    out.push_str(" See cairn://help for the full (resource, mode) mutation matrix.");
    out
}

/// Build the "missing required key" rejection: the absent keys, every key
/// the mutation accepts (typed, with notes), the example, and where the full
/// contract reads.
fn render_missing_keys(spec: &MutationSpec, missing: &[&str], full_ref: &str) -> String {
    let accepted = spec
        .accepted_keys_display()
        .map(|keys| format!(" Accepted keys: {keys}."))
        .unwrap_or_default();
    format!(
        "Missing required payload key(s) for '{}': {}.{accepted} Example: {} Full contract: {full_ref}.",
        spec.label,
        missing.join(", "),
        spec.example
    )
}

/// Collect the required keys (by canonical name) absent from the payload.
/// Aliases count as present; an empty `required` set never reports a miss.
fn missing_required_keys<'a>(
    spec: &'a MutationSpec,
    payload: Option<&serde_json::Value>,
) -> Vec<&'a str> {
    if spec.required.is_empty() {
        return Vec::new();
    }
    let keys: Vec<&str> = payload
        .and_then(|p| p.as_object())
        .map(|map| map.keys().map(String::as_str).collect())
        .unwrap_or_default();
    spec.required
        .iter()
        .filter(|req| !req.satisfied_by(keys.iter().copied()))
        .map(|req| req.key)
        .collect()
}

/// Build the "unknown payload key" rejection naming the offending keys and
/// enumerating what the mutation does accept, mirroring the missing-key
/// rejection so one round trip teaches the correct payload.
fn render_unknown_keys(spec: &MutationSpec, unknown: &[&str], full_ref: &str) -> String {
    let accepted = match spec.accepted_keys_display() {
        Some(keys) => format!("Accepted keys: {keys}."),
        None => "This mutation takes no payload keys.".to_string(),
    };
    let known: Vec<&str> = spec
        .required
        .iter()
        .chain(spec.optional.iter())
        .map(|key| key.key)
        .collect();
    format!(
        "Unknown payload key(s) for '{}': {}. {} Example: {} Full contract: {full_ref}. Nothing was applied.",
        spec.label,
        unknown
            .iter()
            .map(|key| match cairn_common::adjustment::nearest(key, &known) {
                Some(meant) => format!("`{key}` (did you mean `{meant}`?)"),
                None => format!("`{key}`"),
            })
            .collect::<Vec<_>>()
            .join(", "),
        accepted,
        spec.example
    )
}

/// Collect the top-level payload keys the spec neither requires nor accepts.
/// Aliases count as known, mirroring `missing_required_keys`, and so do the
/// mutation's [`retired_noop_keys`]. A non-object or absent payload
/// contributes no keys.
///
/// Only the top level is checked: the contract enumerates a mutation's payload
/// shape, while the interior of a nested value (`{snapshot:{...}}`, a todo item,
/// a settings sub-object) stays the handler's to validate.
fn unknown_payload_keys<'a>(
    spec: &MutationSpec,
    retired: &[&str],
    payload: Option<&'a serde_json::Value>,
) -> Vec<&'a str> {
    payload
        .and_then(|p| p.as_object())
        .map(|map| {
            map.keys()
                .map(String::as_str)
                .filter(|key| !spec.accepts_key(key) && !retired.contains(key))
                .collect()
        })
        .unwrap_or_default()
}

/// Table-authoritative gate: confirm the (kind, mode) pair is supported, then
/// shallow-check the payload's top-level keys against the contract in both
/// directions — required keys must be present, and every key present must be
/// one the mutation declares. Deep validation happens in the dispatch arm
/// afterwards.
///
/// Rejecting unknown keys is what keeps a caller error from becoming phantom
/// success: before this, a mistyped or unsupported key was silently dropped and
/// the write reported as delivered (CAIRN #4136).
pub(super) fn gate_resource_change(
    index: usize,
    item: &ChangeItem,
    resource: &CairnResource,
) -> ResourceMutationResult<&'static MutationSpec> {
    if let Some(refusal) = cairn_core::issues::retired_depends_on(item.payload.as_ref()) {
        return Err(build_failure(index, item, refusal));
    }
    let kind = resource.kind();
    if let Some(refusal) = retired_model_keys_refusal(kind, item.payload.as_ref()) {
        return Err(build_failure(index, item, refusal));
    }
    if kind == ResourceKind::IssueExecutions && item.mode == ChangeMode::Append {
        if let Some(refusal) =
            cairn_core::tenets::filing_tenet_keys_refusal(item.payload.as_ref(), "payload.")
        {
            return Err(build_failure(index, item, refusal));
        }
    }
    if matches!(
        kind,
        ResourceKind::Projects | ResourceKind::Project | ResourceKind::ProjectSettings
    ) {
        if let Some(refusal) =
            cairn_core::tenets::operator_only_policy_refusal(item.payload.as_ref())
        {
            return Err(build_failure(index, item, refusal));
        }
    }
    if matches!(kind, ResourceKind::Packs | ResourceKind::Pack) {
        if let Some(key) = item
            .payload
            .as_ref()
            .and_then(cairn_core::internal::library::source_key)
        {
            return Err(build_failure(
                index,
                item,
                format!(
                    "payload.{key} is not accepted. {}",
                    cairn_core::internal::library::ADD_SOURCE_REFUSAL
                ),
            ));
        }
    }
    let candidates = candidate_specs(kind, item.mode);
    if candidates.is_empty() {
        return Err(build_failure(
            index,
            item,
            render_unsupported(kind, item.mode),
        ));
    }
    let schema_resolved = cairn_common::contract::payload_keys_are_schema_resolved(kind);
    let retired = retired_noop_keys(kind, item.mode);
    let payload = item.payload.as_ref();

    // Track the closest near-miss so a rejection quotes the shape the caller was
    // evidently reaching for rather than whichever one happens to be first.
    let mut closest: Option<(usize, &'static MutationSpec, Vec<&str>, Vec<&str>)> = None;
    for spec in &candidates {
        let missing = missing_required_keys(spec, payload);
        let unknown = if schema_resolved {
            Vec::new()
        } else {
            unknown_payload_keys(spec, retired, payload)
        };
        if missing.is_empty() && unknown.is_empty() {
            return Ok(spec);
        }
        let distance = missing.len() + unknown.len();
        if closest.as_ref().is_none_or(|(best, ..)| distance < *best) {
            closest = Some((distance, spec, missing, unknown));
        }
    }

    let (_, spec, missing, unknown) = closest.expect("candidates is non-empty");
    // A missing required key is reported ahead of an unknown one: it is the more
    // fundamental error, and naming it first keeps the correction ordered.
    let full_ref =
        cairn_core::internal::resource_support::payload_keys::full_contract_ref(kind, &item.target);
    let mut error = if missing.is_empty() {
        render_unknown_keys(spec, &unknown, &full_ref)
    } else {
        render_missing_keys(spec, &missing, &full_ref)
    };
    if candidates.len() > 1 {
        error.push_str(&render_alternatives(&candidates, spec));
    }
    if missing.len() == spec.required.len() && !missing.is_empty() {
        error.push_str(&render_other_modes(kind, item.mode));
    }
    Err(build_failure(
        index,
        item,
        with_issue_message_hint(kind, item, error),
    ))
}

fn with_issue_message_hint(kind: ResourceKind, item: &ChangeItem, mut error: String) -> String {
    if kind == ResourceKind::Issue
        && item.mode == ChangeMode::Append
        && contract_for(ResourceKind::IssueMessages)
            .into_iter()
            .flat_map(|contract| contract.mutations)
            .flat_map(|spec| spec.optional)
            .any(|key| {
                item.payload
                    .as_ref()
                    .and_then(|payload| payload.get(key.key))
                    .is_some()
            })
    {
        error.push_str(
            " Appending to the issue posts a comment. To send a message, append to the issue's /messages address instead.",
        );
    }
    error
}

/// The resource's mutations under every other mode. Named after a refusal whose
/// payload carries none of the quoted mutation's required keys, since such a
/// payload was most likely meant for one of these (`{action:"stop"}` appended
/// to a node is the node's stop patch).
fn render_other_modes(kind: ResourceKind, mode: ChangeMode) -> String {
    let Some(contract) = contract_for(kind) else {
        return String::new();
    };
    let mut out = String::new();
    for spec in contract.mutations.iter().filter(|spec| spec.mode != mode) {
        if out.is_empty() {
            out.push_str(" Other mutations on this resource:");
        }
        out.push_str(&format!(
            "\n- {} (mode={}): {}",
            spec.label,
            mode_name(spec.mode),
            spec.example
        ));
    }
    out
}

use cairn_common::adjustment::Adjustment;

/// Resolve every resource payload to the one form it can mean, before a batch
/// performs any effects. An item that has no such form is left as sent and
/// returned as its failure, so the write refuses that item alone.
pub(crate) async fn normalize_resource_payloads(
    orch: &Orchestrator,
    request: &McpCallbackRequest,
    items: &mut [ChangeItem],
) -> (
    Vec<(usize, Adjustment)>,
    Vec<cairn_core::internal::resource_support::values::ResourceMutationFailure>,
) {
    let mut adjustments = Vec::new();
    let mut failures = Vec::new();
    for (index, item) in items.iter_mut().enumerate() {
        if item.target.starts_with("file:") {
            continue;
        }
        let resource = match target_resource_for_request(orch, request, item).await {
            Ok(resource) => resource,
            Err(_) => continue,
        };
        let mut normalized = item.clone();
        match normalize_payload_keys(index, &mut normalized, resource.kind()) {
            Ok(changes) => {
                *item = normalized;
                adjustments.extend(changes.into_iter().map(|a| (index, a)));
            }
            Err(error) => failures.push(build_failure(
                index,
                item,
                with_issue_message_hint(resource.kind(), item, error),
            )),
        }
    }
    (adjustments, failures)
}

/// A string `payload.executor` (`"linux"`, `"bginf-studio"`) on a mutation
/// whose contract declares a selector object there, read against this runner's
/// fleet as the selector it names: the item to dispatch in its place, with the
/// adjustment its summary reports. `None` leaves the item as sent, including
/// an object or `null` and every `executor` declared as something else (a
/// fenced command's machine name). A string that names no one platform or
/// machine refuses this item alone, where an invalid selector object would.
fn executor_shorthand(
    orch: &Orchestrator,
    index: usize,
    item: &ChangeItem,
    resource: &CairnResource,
) -> ResourceMutationResult<Option<(ChangeItem, Adjustment)>> {
    let declares_selector = declares_selector(resource.kind(), item.mode);
    let Some(value) = item
        .payload
        .as_ref()
        .and_then(|payload| payload.get("executor"))
        .filter(|value| declares_selector && value.is_string())
    else {
        return Ok(None);
    };
    let names = orch.fleet.placement_names();
    match cairn_common::executor_shorthand::normalize_executor_shorthand(
        "payload.executor",
        value,
        cairn_common::executor_shorthand::ShorthandScope::Fleet(&names),
    ) {
        Ok(Some((canonical, adjustment))) => {
            let mut rewritten = item.clone();
            if let Some(payload) = rewritten.payload.as_mut() {
                payload["executor"] = canonical;
            }
            Ok(Some((rewritten, adjustment)))
        }
        Ok(None) => Ok(None),
        Err(error) => Err(build_failure(index, item, error)),
    }
}

/// Whether `kind`'s `mode` writes take a placement selector object under
/// `executor`, which is what a string there is read as.
fn declares_selector(kind: ResourceKind, mode: ChangeMode) -> bool {
    candidate_specs(kind, mode)
        .iter()
        .flat_map(|spec| spec.required.iter().chain(spec.optional.iter()))
        .any(|key| key.key == "executor" && matches!(key.ty, KeyType::Object))
}

/// Every resource whose writes choose a model through `models`, the allotment.
const ALLOTMENT_KINDS: &[ResourceKind] = &[
    ResourceKind::NodeTasks,
    ResourceKind::NodeCalls,
    ResourceKind::Agents,
    ResourceKind::Agent,
    ResourceKind::ProjectAgents,
    ResourceKind::ProjectAgent,
    ResourceKind::Responses,
    ResourceKind::Response,
    ResourceKind::ProjectResponses,
    ResourceKind::ProjectResponse,
];

/// The refusal for a write that still names a model key `models` retired.
///
/// The contract no longer declares these keys, so without this the gate would
/// refuse them as merely unknown; a caller still sending `tier` believes it is
/// choosing a model, and is told what replaced it instead.
fn retired_model_keys_refusal(
    kind: ResourceKind,
    payload: Option<&serde_json::Value>,
) -> Option<String> {
    let payload = payload?;
    if ALLOTMENT_KINDS.contains(&kind) {
        return cairn_core::internal::callback::types::model_keys_problem(payload);
    }
    match kind {
        ResourceKind::IssueExecutions => payload
            .get("backend")
            .map(|_| executions::RETIRED_EXECUTION_BACKEND.to_string()),
        ResourceKind::Settings => payload
            .as_object()?
            .keys()
            .find_map(|key| super::settings::retired_settings_key(key)),
        _ => None,
    }
}

/// Name the payload shapes a rejection did not quote, so a caller who aimed at
/// the other one is not told to fix the wrong thing.
fn render_alternatives(candidates: &[&'static MutationSpec], quoted: &MutationSpec) -> String {
    let mut out = String::from(" This mode also accepts a different payload shape:");
    for spec in candidates {
        if std::ptr::eq(*spec, quoted) {
            continue;
        }
        out.push_str(&format!(
            " '{}' ({}).",
            spec.label,
            spec.accepted_keys_display()
                .unwrap_or_else(|| "no payload".to_string())
        ));
    }
    out
}

/// Single dispatcher for resource-target mutations. `dry_run` selects between
/// computing a preview summary (no side effects) and executing the mutation.
///
/// Gate-first: the contract table decides whether a `(kind, mode)` pair is
/// routable before any typed parser runs. A rejection here enumerates the
/// resource's valid mutations; the typed arms below still perform deep
/// validation.
pub async fn dispatch_resource_change(
    orch: &Orchestrator,
    request: &McpCallbackRequest,
    index: usize,
    item: &ChangeItem,
    dry_run: bool,
) -> ResourceMutationResult<ResourceAppliedChange> {
    dispatch_resource_change_under_store(orch, request, index, item, dry_run, None).await
}

/// [`dispatch_resource_change`] for a caller that holds the store guard of the
/// project it is writing, as a write batch with file targets does. A resource
/// that writes a declared-base relationship on that store runs under `held_store`
/// rather than re-acquiring the non-reentrant lock.
pub async fn dispatch_resource_change_under_store(
    orch: &Orchestrator,
    request: &McpCallbackRequest,
    index: usize,
    item: &ChangeItem,
    dry_run: bool,
    held_store: Option<&cairn_core::internal::orchestrator::JjStoreGuard>,
) -> ResourceMutationResult<ResourceAppliedChange> {
    let resource = target_resource_for_request(orch, request, item)
        .await
        .map_err(|e| build_failure(index, item, e))?;
    let (resource, readdressed) = match issues::comments_append_as_issue(index, item, &resource) {
        Some((issue, note)) => (issue, Some(note)),
        None => (resource, None),
    };
    // An artifact `replace` is carried out as the create it means, so it meets
    // the gate and the writer as that create.
    let replaced_item = artifacts::replace_as_new_version(index, item, &resource)?;
    let replaced = replaced_item.is_some();
    let item = replaced_item.as_ref().unwrap_or(item);
    if let Some(refusal) = tenets::retired_shape_refusal(&resource, item) {
        return Err(build_failure(index, item, refusal));
    }
    if let Some(refusal) = tenets::edit_refusal(&resource, item) {
        return Err(build_failure(index, item, refusal));
    }
    gate_resource_change(index, item, &resource)?;
    let shorthand = executor_shorthand(orch, index, item, &resource)?;
    let item = shorthand.as_ref().map_or(item, |(item, _)| item);
    if !dry_run {
        super::library_plan::refuse_direct(orch, request, &resource, item)
            .await
            .map_err(|error| build_failure(index, item, error))?;
    }

    // Optional structured echo of the post-mutation state, surfaced to UI
    // renderers via the change result. Set by the issue, todos, and pack arms,
    // and as `{tenet: <uri>}` by every door that proposes a tenet (a tenets
    // append, an executions append, an issue create's execution block) so the
    // transcript finds the proposal without parsing the summary.
    let mut applied_data: Option<serde_json::Value> = None;
    let mut deferred_pr_sync = None;
    let mut resume_gate = None;

    let summary = if let CairnResource::ExecutionOutput { owner } = &resource {
        let data = crate::execution_output::patch_pins(
            orch,
            request,
            owner,
            item.payload.clone().unwrap_or_default(),
            dry_run,
        )
        .await
        .map_err(|error| build_failure(index, item, error))?;
        applied_data = Some(data);
        "Updated chart pins".to_owned()
    } else if let Some(summary) =
        off_frame(|| notices::dispatch(orch, request, index, item, dry_run, &resource)).await?
    {
        summary
    } else if let Some(summary) = headlines::dispatch(index, item, &resource)? {
        summary
    } else if let Some(summary) =
        off_frame(|| posts::dispatch(orch, request, index, item, dry_run, &resource)).await?
    {
        summary
    } else if let Some(summary) = {
        let (resource, applied_data) = (&resource, &mut applied_data);
        off_frame(move || {
            tenets::dispatch(orch, request, index, item, dry_run, resource, applied_data)
        })
    }
    .await?
    {
        summary
    } else if let Some(summary) =
        off_frame(|| feed::dispatch(orch, request, index, item, dry_run, &resource)).await?
    {
        summary
    } else if let Some(summary) =
        off_frame(|| broadcast::dispatch(orch, request, index, item, dry_run, &resource)).await?
    {
        summary
    } else if let Some(summary) = {
        let (resource, applied_data) = (&resource, &mut applied_data);
        off_frame(move || {
            threads::dispatch(orch, request, index, item, dry_run, resource, applied_data)
        })
    }
    .await?
    {
        summary
    } else if let Some(summary) = {
        let (resource, applied_data) = (&resource, &mut applied_data);
        off_frame(move || {
            issues::dispatch(orch, request, index, item, dry_run, resource, applied_data)
        })
    }
    .await?
    {
        summary
    } else if let Some(summary) =
        off_frame(|| messages::dispatch(orch, request, index, item, dry_run, &resource)).await?
    {
        summary
    } else if let Some(summary) =
        off_frame(|| progress::dispatch(orch, request, index, item, dry_run, &resource)).await?
    {
        summary
    } else if let Some(summary) =
        off_frame(|| rebase::dispatch(orch, request, index, item, dry_run, &resource)).await?
    {
        summary
    } else if let Some(summary) =
        off_frame(|| batches::dispatch(orch, request, index, item, dry_run, &resource)).await?
    {
        summary
    } else if let Some(summary) = {
        let (resource, applied_data) = (&resource, &mut applied_data);
        off_frame(move || {
            checks::dispatch(orch, request, index, item, dry_run, resource, applied_data)
        })
    }
    .await?
    {
        summary
    } else if let Some(summary) =
        off_frame(|| merge_queue::dispatch(orch, request, index, item, dry_run, &resource)).await?
    {
        summary
    } else if let Some(summary) =
        off_frame(|| attachments::dispatch(orch, request, index, item, dry_run, &resource)).await?
    {
        summary
    } else if let Some(summary) =
        off_frame(|| terminals::dispatch(orch, request, index, item, dry_run, &resource)).await?
    {
        summary
    } else if let Some(address) =
        cairn_core::tools::store::ToolAddress::from_resource(resource.clone())
    {
        off_frame(|| crate::tools::mutate(orch, request, item, dry_run, address))
            .await
            .map_err(|error| build_failure(index, item, error))?
    } else if let Some(summary) =
        off_frame(|| services::dispatch(orch, request, index, item, dry_run, &resource)).await?
    {
        summary
    } else if let Some(summary) =
        off_frame(|| publish::dispatch(orch, request, index, item, dry_run, &resource)).await?
    {
        summary
    } else if let Some(summary) =
        off_frame(|| repls::dispatch(orch, request, index, item, dry_run, &resource)).await?
    {
        summary
    } else if let Some(summary) =
        off_frame(|| browsers::dispatch(orch, request, index, item, dry_run, &resource)).await?
    {
        summary
    } else if let Some(summary) =
        off_frame(|| previews::dispatch(orch, request, index, item, dry_run, &resource)).await?
    {
        summary
    } else if let Some(summary) =
        off_frame(|| metrics::dispatch(orch, request, index, item, dry_run, &resource)).await?
    {
        summary
    } else if let Some(summary) = {
        let (resource, applied_data) = (&resource, &mut applied_data);
        off_frame(move || {
            executions::dispatch(orch, request, index, item, dry_run, resource, applied_data)
        })
    }
    .await?
    {
        summary
    } else if let Some(summary) =
        off_frame(|| queue::dispatch(orch, request, index, item, dry_run, &resource)).await?
    {
        summary
    } else if let Some(summary) =
        off_frame(|| nodes::dispatch(orch, request, index, item, dry_run, &resource)).await?
    {
        summary
    } else if let Some(summary) =
        off_frame(|| skills::dispatch(orch, request, index, item, dry_run, &resource)).await?
    {
        summary
    } else if let Some(summary) =
        off_frame(|| projects::dispatch(orch, request, index, item, dry_run, &resource, held_store))
            .await?
    {
        summary
    } else if let Some(summary) =
        off_frame(|| labels::dispatch(orch, request, index, item, dry_run, &resource)).await?
    {
        summary
    } else if let Some(summary) = off_frame(|| {
        requests::dispatch(
            orch,
            request,
            index,
            item,
            dry_run,
            &resource,
            &mut applied_data,
        )
    })
    .await?
    {
        summary
    } else if let Some(summary) =
        off_frame(|| grants::dispatch(orch, request, index, item, dry_run, &resource)).await?
    {
        summary
    } else if let Some(summary) =
        off_frame(|| models::dispatch(orch, request, index, item, dry_run, &resource)).await?
    {
        summary
    } else if let Some(summary) = off_frame(|| {
        super::models_clients::dispatch(orch, request, index, item, dry_run, &resource)
    })
    .await?
    {
        summary
    } else if let Some(summary) = {
        let (resource, applied_data) = (&resource, &mut applied_data);
        off_frame(move || {
            inference::dispatch(orch, request, index, item, dry_run, resource, applied_data)
        })
    }
    .await?
    {
        summary
    } else if let Some(summary) =
        off_frame(|| models_accounts::dispatch(orch, request, index, item, dry_run, &resource))
            .await?
    {
        summary
    } else if let Some(summary) = {
        let (resource, applied_data) = (&resource, &mut applied_data);
        off_frame(move || {
            packs::dispatch(orch, request, index, item, dry_run, resource, applied_data)
        })
    }
    .await?
    {
        summary
    } else if let Some(summary) = {
        let (resource, applied_data) = (&resource, &mut applied_data);
        off_frame(move || {
            todos::dispatch(orch, request, index, item, dry_run, resource, applied_data)
        })
    }
    .await?
    {
        summary
    } else if let Some(summary) =
        off_frame(|| pages::dispatch(orch, request, index, item, dry_run, &resource)).await?
    {
        summary
    } else if let Some(summary) = {
        let (resource, applied_data) = (&resource, &mut applied_data);
        off_frame(move || {
            buckets::dispatch(orch, request, index, item, dry_run, resource, applied_data)
        })
    }
    .await?
    {
        summary
    } else if let Some(summary) = {
        let (resource, deferred_pr_sync, resume_gate) =
            (&resource, &mut deferred_pr_sync, &mut resume_gate);
        off_frame(move || {
            artifacts::dispatch(
                orch,
                request,
                index,
                item,
                dry_run,
                resource,
                held_store,
                deferred_pr_sync,
                resume_gate,
                replaced,
            )
        })
    }
    .await?
    {
        summary
    } else if let Some(summary) =
        off_frame(|| bug::dispatch(orch, request, index, item, dry_run, &resource)).await?
    {
        summary
    } else if let Some(summary) = dev_launch_ticket::dispatch(
        orch,
        request,
        index,
        item,
        dry_run,
        &resource,
        &mut applied_data,
    )
    .await?
    {
        summary
    } else if let Some(summary) =
        off_frame(|| wakes::dispatch(orch, request, index, item, dry_run, &resource)).await?
    {
        summary
    } else if let Some(summary) =
        off_frame(|| prompts::dispatch(orch, request, index, item, dry_run, &resource)).await?
    {
        summary
    } else if let Some(summary) =
        off_frame(|| recipes::dispatch(orch, request, index, item, dry_run, &resource)).await?
    {
        summary
    } else if let Some(summary) =
        off_frame(|| routes::dispatch(orch, request, index, item, dry_run, &resource)).await?
    {
        summary
    } else if let Some(summary) =
        off_frame(|| responses::dispatch(orch, request, index, item, dry_run, &resource)).await?
    {
        summary
    } else if let Some(summary) =
        off_frame(|| events::dispatch(orch, request, index, item, dry_run, &resource)).await?
    {
        summary
    } else if let Some(summary) =
        off_frame(|| agents::dispatch(orch, request, index, item, dry_run, &resource)).await?
    {
        summary
    } else if let Some(summary) =
        off_frame(|| actions::dispatch(orch, request, index, item, dry_run, &resource)).await?
    {
        summary
    } else if let Some((summary, data)) =
        off_frame(|| settings::dispatch(orch, request, index, item, dry_run, &resource)).await?
    {
        applied_data = data;
        summary
    } else if let Some(summary) =
        off_frame(|| mcp::dispatch(orch, request, index, item, dry_run, &resource)).await?
    {
        summary
    } else if let Some(summary) =
        off_frame(|| executors::dispatch(orch, request, index, item, dry_run, &resource)).await?
    {
        summary
    } else if let Some(summary) =
        off_frame(|| executor_lease::dispatch(orch, request, index, item, dry_run, &resource))
            .await?
    {
        summary
    } else if let Some(summary) =
        off_frame(|| channels::dispatch(orch, request, index, item, dry_run, &resource)).await?
    {
        summary
    } else if let Some(summary) =
        off_frame(|| operator::dispatch(orch, request, index, item, dry_run, &resource)).await?
    {
        summary
    } else {
        return Err(build_failure(
            index,
            item,
            format!(
                "internal: contract allows mode '{}' on this resource but no dispatch arm handles it",
                mode_name(item.mode)
            ),
        ));
    };
    // Browser writes can opt into an inline post-action page read via
    // `?return_content=true` on the target URI, halving the round-trip for a
    // "navigate/click then read". Browser-scoped and best-effort: the mutation
    // already applied, so a render failure rides along as appended text rather
    // than failing the change.
    let summary = if !dry_run
        && wants_return_content(&item.target)
        && matches!(
            resource,
            CairnResource::NodeBrowser { .. }
                | CairnResource::TaskBrowser { .. }
                | CairnResource::ProjectBrowser { .. }
        ) {
        let page = crate::browsers::render_browser(
            orch,
            &resource,
            cairn_core_base::browsers::BridgeFormat::Markdown,
            cairn_web::Mode::Full,
        )
        .await
        .unwrap_or_else(|error| error);
        format!("{summary}\n\n{page}")
    } else {
        summary
    };
    let notes: Vec<Adjustment> = readdressed
        .into_iter()
        .chain(shorthand.as_ref().map(|(_, note)| note.clone()))
        .collect();
    let summary = cairn_common::adjustment::with_summary(summary, &notes);

    if !dry_run {
        let resource_uri = resource.to_uri();
        if let Err(error) =
            cairn_core::internal::orchestrator::wakes::route_resource_updated(orch, &resource_uri)
        {
            log::warn!("failed to route resource wake for {resource_uri}: {error}");
        }
    }

    Ok(ResourceAppliedChange {
        index,
        target: item.target.clone(),
        mode: mode_name(item.mode).to_string(),
        kind: "resource".to_string(),
        summary,
        data: applied_data,
        deferred_pr_sync,
        resume_gate,
    })
}

/// Whether a browser write target opted into an inline post-action page read
/// via `?return_content=true` on the target URI. The mutation path parses the
/// resource without its query string, so the flag is read off the raw target.
/// `return_content`, `return_content=true`, and `return_content=1` all enable it.
fn wants_return_content(target: &str) -> bool {
    target
        .split_once('?')
        .map(|(_, query)| {
            query.split('&').any(|pair| {
                let (key, value) = pair.split_once('=').unwrap_or((pair, ""));
                key == "return_content" && matches!(value, "" | "true" | "1")
            })
        })
        .unwrap_or(false)
}
