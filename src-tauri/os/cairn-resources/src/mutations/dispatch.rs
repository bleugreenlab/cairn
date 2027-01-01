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
pub(crate) use executors::{
    enrollment_authority, machine_services_authority, node_profile_authority,
};
mod feed;
mod grants;
mod inference;
pub(crate) use inference::inference_records_authority;
mod dev_launch_ticket;
mod issues;
mod labels;
mod mcp;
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
mod pr_actions;
mod preferences;
mod previews;
mod progress;
mod project_channels;
mod projects;
mod prompts;
mod publish;
mod queue;
pub(crate) use queue::{asking_thread_id, queue_authority};
mod rebase;
pub(crate) use rebase::{acceptance_debt_section, authorize_branch_owner, rebase_authority};
mod broadcast;
mod headlines;
mod repls;
mod requests;
mod responses;
mod roadmaps;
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
mod root_thread_tests;
#[cfg(test)]
pub(crate) mod thread_adoption_tests;
#[cfg(test)]
mod thread_move_tests;
#[cfg(test)]
mod thread_mutation_tests;
#[cfg(test)]
mod thread_opening_tests;

use super::{build_failure, mode_name, target_resource_for_request};
use cairn_common::contract::ChangeItem;
use cairn_common::contract::{contract_for, KeyType, MutationSpec};
use cairn_core::internal::callback::types::{ChangeMode, McpCallbackRequest};
use cairn_core::internal::orchestrator::Orchestrator;
use cairn_core_base::resource_support::payload_keys::{
    candidate_specs, filed_recipe_refusal, normalize_payload_keys, retired_noop_keys,
};
use cairn_core_base::resource_support::values::ResourceAppliedChange;
use cairn_core_base::resource_support::values::ResourceMutationResult;
use cairn_platform::stack::off_frame;
use cairn_uri::CairnResource;
use cairn_uri::ResourceKind;

pub(super) enum Writer {
    Operator,
    Run { job_id: String, home: String },
}

impl Writer {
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

// WHY: the CLI's `_cairn_origin` stamp is never evidence of the operator, since
// an agent's own shell runs the CLI too.
pub(super) async fn resolution_attribution(
    orch: &Orchestrator,
    request: &McpCallbackRequest,
) -> Option<cairn_core_base::merge_requests::resolution::PrResolutionAttribution> {
    use cairn_core_base::merge_requests::resolution::PrResolutionAttribution;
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

use cairn_core_base::resource_support::affordance::{mutation_example, thread_full_contract_ref};

fn render_unsupported(resource: &CairnResource, mode: ChangeMode) -> String {
    let kind = resource.kind();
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
                    mutation_example(resource, spec)
                ));
            }
        }
        _ => out.push_str(" This resource is read-only."),
    }
    if let Some(reference) = thread_full_contract_ref(resource) {
        out.push_str(&format!(" Full contract: {reference}."));
    } else {
        out.push_str(" See cairn://help for the full (resource, mode) mutation matrix.");
    }
    out
}

fn render_missing_keys(
    resource: &CairnResource,
    spec: &MutationSpec,
    missing: &[&str],
    full_ref: &str,
) -> String {
    let accepted = spec
        .accepted_keys_display()
        .map(|keys| format!(" Accepted keys: {keys}."))
        .unwrap_or_default();
    format!(
        "Missing required payload key(s) for '{}': {}.{accepted} Example: {} Full contract: {full_ref}.",
        spec.label,
        missing.join(", "),
        mutation_example(resource, spec)
    )
}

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

fn render_unknown_keys(
    resource: &CairnResource,
    spec: &MutationSpec,
    unknown: &[&str],
    full_ref: &str,
) -> String {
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
        mutation_example(resource, spec)
    )
}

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

pub(super) fn gate_resource_change(
    index: usize,
    item: &ChangeItem,
    resource: &CairnResource,
) -> ResourceMutationResult<&'static MutationSpec> {
    if let Some(refusal) = cairn_core::issues::retired_depends_on(item.payload.as_ref()) {
        return Err(build_failure(index, item, refusal));
    }
    let kind = resource.kind();
    if let Some(refusal) = previews::legacy_refusal(kind, item.mode, item.payload.as_ref()) {
        return Err(build_failure(index, item, refusal));
    }
    if let Some(refusal) = retired_model_keys_refusal(kind, item.payload.as_ref()) {
        return Err(build_failure(index, item, refusal));
    }
    if let Some(refusal) = filed_recipe_refusal(kind, item.mode, item.payload.as_ref()) {
        return Err(build_failure(index, item, refusal));
    }
    if kind == ResourceKind::IssueExecutions && item.mode == ChangeMode::Append {
        if let Some(refusal) =
            cairn_tenets::filing_tenet_keys_refusal(item.payload.as_ref(), "payload.")
        {
            return Err(build_failure(index, item, refusal));
        }
    }
    if matches!(
        kind,
        ResourceKind::Projects | ResourceKind::Project | ResourceKind::ProjectSettings
    ) {
        if let Some(refusal) = cairn_tenets::operator_only_policy_refusal(item.payload.as_ref()) {
            return Err(build_failure(index, item, refusal));
        }
        let names_authority = |payload: &serde_json::Value| {
            payload.get("baseMergeAuthority").is_some()
                || payload.get("base_merge_authority").is_some()
        };
        if item.payload.as_ref().is_some_and(names_authority) {
            return Err(build_failure(
                index,
                item,
                "Refused: only the operator changes who may merge into the base branch; ask them \
                 to use Project Settings. Nothing changed.",
            ));
        }
    }
    if kind == ResourceKind::ProjectSettings
        && item.payload.as_ref().is_some_and(|payload| {
            payload.get("channels").is_some() || payload.get("preferredTransport").is_some()
        })
    {
        return Err(build_failure(
            index,
            item,
            "The operator confirms a project's preferred transport, so propose it at its own address: patch cairn:@/settings/channels with {value: {preferredTransport}}. Nothing changed.",
        ));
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
    if let Some(refusal) = super::library_plan::layer_refusal(resource, item.payload.as_ref()) {
        return Err(build_failure(index, item, refusal));
    }
    if item.mode == ChangeMode::Append
        && matches!(kind, ResourceKind::NodeCalls | ResourceKind::TaskCalls)
    {
        return Err(build_failure(
            index,
            item,
            "Unsupported resource mutation: `calls` lists the tool calls you made, and nothing is written to it. To spawn a one-shot agent call, append the same payload to `cairn:~/agent-calls` (from a sub-agent task, delegate with `cairn:~/tasks` instead).".to_string(),
        ));
    }
    let candidates = candidate_specs(kind, item.mode);
    if candidates.is_empty() {
        return Err(build_failure(
            index,
            item,
            render_unsupported(resource, item.mode),
        ));
    }
    let schema_resolved = cairn_common::contract::payload_keys_are_schema_resolved(kind);
    let retired = retired_noop_keys(kind, item.mode);
    let payload = item.payload.as_ref();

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
    let full_ref =
        cairn_core_base::resource_support::payload_keys::full_contract_ref(resource, &item.target);
    let mut error = if missing.is_empty() {
        render_unknown_keys(resource, spec, &unknown, &full_ref)
    } else {
        render_missing_keys(resource, spec, &missing, &full_ref)
    };
    if candidates.len() > 1 {
        error.push_str(&render_alternatives(&candidates, spec));
    }
    if missing.len() == spec.required.len() && !missing.is_empty() {
        error.push_str(&render_other_modes(resource, item.mode));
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

fn render_other_modes(resource: &CairnResource, mode: ChangeMode) -> String {
    let Some(contract) = contract_for(resource.kind()) else {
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
            mutation_example(resource, spec)
        ));
    }
    out
}

use cairn_common::adjustment::Adjustment;

pub(crate) async fn normalize_resource_payloads(
    orch: &Orchestrator,
    request: &McpCallbackRequest,
    items: &mut [ChangeItem],
) -> (
    Vec<(usize, Adjustment)>,
    Vec<cairn_core_base::resource_support::values::ResourceMutationFailure>,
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
        match normalize_payload_keys(index, &mut normalized, &resource) {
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

fn declares_selector(kind: ResourceKind, mode: ChangeMode) -> bool {
    candidate_specs(kind, mode)
        .iter()
        .flat_map(|spec| spec.required.iter().chain(spec.optional.iter()))
        .any(|key| key.key == "executor" && matches!(key.ty, KeyType::Object))
}

const ALLOTMENT_KINDS: &[ResourceKind] = &[
    ResourceKind::NodeTasks,
    ResourceKind::NodeAgentCalls,
    ResourceKind::Agents,
    ResourceKind::Agent,
    ResourceKind::ProjectAgents,
    ResourceKind::ProjectAgent,
    ResourceKind::Responses,
    ResourceKind::Response,
    ResourceKind::ProjectResponses,
    ResourceKind::ProjectResponse,
];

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

pub async fn dispatch_resource_change(
    orch: &Orchestrator,
    request: &McpCallbackRequest,
    index: usize,
    item: &ChangeItem,
    dry_run: bool,
) -> ResourceMutationResult<ResourceAppliedChange> {
    dispatch_resource_change_under_store(orch, request, index, item, dry_run, None).await
}

// WHY: a file-bearing write batch already holds this project's non-reentrant
// store lock, which a declared-base write must use rather than re-acquire.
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
    let replaced_item = artifacts::replace_as_new_version(index, item, &resource)?;
    let replaced = replaced_item.is_some();
    let item = replaced_item.as_ref().unwrap_or(item);
    if let Some(refusal) = tenets::retired_shape_refusal(&resource, item) {
        return Err(build_failure(index, item, refusal));
    }
    if let Some(refusal) = tenets::edit_refusal(&resource, item) {
        return Err(build_failure(index, item, refusal));
    }
    if let Err(mut failure) = gate_resource_change(index, item, &resource) {
        if let CairnResource::ProjectChannels { project } = &resource {
            let thread =
                off_frame(|| crate::project_channels::thread_named_like_this_page(orch, project));
            if let Ok(Some(thread)) = thread.await {
                failure.error.push_str(&format!(
                    " The thread of that name is at {thread}: to message it, send this write there."
                ));
            }
        }
        return Err(failure);
    }
    let shorthand = executor_shorthand(orch, index, item, &resource)?;
    let item = shorthand.as_ref().map_or(item, |(item, _)| item);
    if !dry_run {
        super::library_plan::refuse_direct(orch, request, &resource, item)
            .await
            .map_err(|error| build_failure(index, item, error))?;
    }

    let mut applied_data: Option<serde_json::Value> = None;
    let mut deferred_pr_sync = None;
    let mut resume_gate = None;

    let summary = if let CairnResource::NodeUpstreamSync {
        project,
        number,
        exec_seq,
        node_id,
    } = &resource
    {
        if held_store.is_some() {
            return Err(build_failure(
                index,
                item,
                "Send upstream-sync in a separate write from file edits.",
            ));
        }
        let data = off_frame(|| async {
            let job_id =
                crate::upstream_sync::owner(orch, request, project, *number, *exec_seq, node_id)
                    .await?;
            let input = serde_json::from_value(item.payload.clone().unwrap_or_default())
                .map_err(|error| format!("Invalid upstream-sync payload: {error}"))?;
            cairn_core::internal::orchestrator::upstream_resolution::apply(
                orch, &job_id, input, dry_run,
            )
            .await
        })
        .await
        .map_err(|error| build_failure(index, item, error))?;
        applied_data = Some(data);
        if dry_run {
            "Previewed upstream sync decisions".to_owned()
        } else {
            "Applied upstream sync decisions".to_owned()
        }
    } else if let CairnResource::ExecutionOutput { owner } = &resource {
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
        off_frame(|| attachments::dispatch(orch, request, index, item, dry_run, &resource)).await?
    {
        summary
    } else if let Some(summary) =
        off_frame(|| terminals::dispatch(orch, request, index, item, dry_run, &resource)).await?
    {
        summary
    } else if matches!(
        resource,
        CairnResource::NodeScratch { .. } | CairnResource::ThreadScratch { .. }
    ) {
        off_frame(|| crate::scratch::mutate(orch, request, &resource, item, dry_run))
            .await
            .map_err(|error| build_failure(index, item, error))?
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
    } else if let Some(summary) =
        off_frame(|| roadmaps::dispatch(orch, request, index, item, dry_run, &resource)).await?
    {
        summary
    } else if let Some(summary) =
        off_frame(|| project_channels::dispatch(orch, request, index, item, dry_run, &resource))
            .await?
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
        off_frame(|| nodes::dispatch(orch, request, index, item, dry_run, &resource, held_store))
            .await?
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
    } else if let Some(summary) = off_frame(|| {
        preferences::dispatch(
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
        off_frame(|| super::addons::dispatch(orch, request, index, item, dry_run, &resource))
            .await?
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

// WHY: the resource parser drops the query string, so the flag is read off the raw target.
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
