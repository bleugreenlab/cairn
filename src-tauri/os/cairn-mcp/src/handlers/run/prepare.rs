use super::budget::{
    apply_run_item_timeouts, batch_ceiling_horizon_unix_ms, batch_execution_budget_ms,
    declared_items, CallDeadlines,
};
use super::classes::resolve_batch_items;
use super::correlation::{batch_label, run_transcript_event_uri};
use super::entry::wants_bucket_projection;
use super::host_batch::{run_host_batch, HostBatch};
use super::hygiene::check_cd_commands;
use super::page_call::{page_call_selector, page_call_spec};
use super::placement::{
    prepare_bucket_projection, run_routed_batch, BatchPlacement, JobEnvironment,
};
use super::provisional::{resolve_provisional_for_batch, BatchCoordinate};
use super::redact::redact_command;
use super::{capture, machine_route, read_equivalent, selector, tip};
use cairn_common::executor_protocol::{
    CellRequest, ExecutorSelector, MutationPolicy, RepositoryLocator,
};
use cairn_common::read::run_failure_summary as failure_summary;
use cairn_common::wire_vocabulary::CellPriority;
use cairn_core::internal::callback::types::McpCallbackRequest;
use cairn_core::internal::orchestrator::Orchestrator;
use cairn_core::internal::runs::batches::output::{
    compose_run_output, failure_envelope, item_statuses, run_budget_for, run_envelope,
    run_envelope_with_data, run_input_refusal, run_structure_bytes,
};
use cairn_core::internal::runs::batches::process_env::placed_process_env;
use cairn_core::internal::runs::batches::records::{BatchResidence, RunBatchSettlement};
use cairn_core::internal::runs::batches::settlement::RunFailure;
use cairn_core::internal::runs::batches::types::{
    build_slot_command_parts, ResolvedRunBatch, RunPayload, RunSpec,
};
use cairn_core::internal::runs::batches::{detached, ledger, types, BatchControl};
use cairn_platform::stack::off_frame;
use uuid::Uuid;

// WHY: the executor combines items the same way (`ProcessBatch::stated_admission`); placement
// and the ledger price the batch by this.
pub(super) fn batch_statement(
    resolved: &[(String, Result<RunSpec, String>)],
    sequential: bool,
) -> Option<cairn_common::executor_protocol::StatedAdmission> {
    cairn_common::executor_protocol::StatedAdmission::of_batch(
        resolved.iter().filter_map(|(_, spec)| match spec {
            Ok(RunSpec::Shell { admission, .. } | RunSpec::Script { admission, .. }) => *admission,
            _ => None,
        }),
        sequential,
    )
}

#[allow(clippy::too_many_arguments)]
pub(super) async fn prepare_and_run_batch(
    orch: &Orchestrator,
    request: &McpCallbackRequest,
    inferred_tool_use: bool,
    mut payload: RunPayload,
    service_branch: Option<String>,
    page_call: bool,
    commit_present: bool,
    control: &std::sync::Arc<BatchControl>,
    deadlines: CallDeadlines,
) -> String {
    let cwd = request.cwd.clone();
    let tool_use_id = request
        .tool_use_id
        .clone()
        .unwrap_or_else(|| Uuid::new_v4().to_string());

    let interpreter_tip = tip::interpreter_tip(&payload.commands);

    let (run_context, run_db) = if request.run_id.is_some() {
        match cairn_core_base::run_context::lookup_run_routed(&orch.db, request).await {
            Ok((context, owning_db)) => (Some(context), Some(owning_db)),
            Err(error) => return run_envelope(error, Vec::new()),
        }
    } else {
        (None, None)
    };
    if let Some(context) = run_context.as_ref() {
        control.set_owner(detached::BatchOwner {
            job_id: context.job_id.clone(),
            home: cairn_core_base::run_context::lookup_home_uri_routed(&orch.db, request)
                .await
                .ok(),
        });
    }
    let transcript_event_uri = match (
        run_context.as_ref(),
        run_db.as_deref(),
        request.tool_use_id.as_deref(),
    ) {
        (Some(context), Some(db), Some(id)) => run_transcript_event_uri(db, context, id).await,
        _ => None,
    };

    let mut resolved = resolve_batch_items(orch, request, run_context.as_ref(), &payload).await;
    if page_call {
        for (_, spec) in resolved.iter_mut() {
            let taken = std::mem::replace(spec, Err(String::new()));
            *spec = taken.and_then(page_call_spec);
        }
    }
    control.set_items(resolved.iter().map(|(header, _)| header.clone()).collect());

    let has_process = resolved
        .iter()
        .any(|(_, spec)| matches!(spec, Ok(RunSpec::Shell { .. } | RunSpec::Script { .. })));
    let has_host_rpc = resolved
        .iter()
        .any(|(_, spec)| matches!(spec, Ok(RunSpec::McpCall(_))));
    let has_response = resolved.iter().any(|(_, spec)| {
        matches!(
            spec,
            Ok(RunSpec::ResponseCall { .. } | RunSpec::ModelDoor { .. })
        )
    });
    let has_repl = resolved
        .iter()
        .any(|(_, spec)| matches!(spec, Ok(RunSpec::ReplSend { .. })));
    if usize::from(has_process) + usize::from(has_host_rpc || has_response) + usize::from(has_repl)
        > 1
    {
        return run_envelope(
            "A run batch may not mix tree-bound shell/script items with host RPC or REPL items. Split them into separate run calls.".to_string(),
            Vec::new(),
        );
    }
    let wants_projection = wants_bucket_projection(&payload);
    if wants_projection {
        if let Some((header, error)) = resolved
            .iter()
            .find_map(|(header, spec)| spec.as_ref().err().map(|error| (header, error)))
        {
            return run_input_refusal(format!("{header}: {error}"));
        }
    }
    if wants_projection && (page_call || !has_process || has_host_rpc || has_response || has_repl) {
        return run_input_refusal(
            "Bucket projections require a tree-bound batch of shell commands, inline code or skill scripts.".into(),
        );
    }
    let coordinate = if page_call {
        if payload.branch.is_some() || payload.executor.is_some() {
            return RunFailure::NotExecuted(
                "a page-call batch runs against no branch and on no machine its caller names."
                    .to_string(),
            )
            .envelope();
        }
        BatchCoordinate {
            branch: None,
            verdict_only: true,
            own_coordinate: false,
        }
    } else {
        match BatchCoordinate::decide(payload.branch.take(), service_branch, has_process) {
            Ok(coordinate) => coordinate,
            Err(refusal) => return run_envelope(refusal.to_string(), Vec::new()),
        }
    };
    let call_selector = payload
        .executor
        .as_ref()
        .filter(|selector| !selector.is_empty());
    if !has_process {
        if call_selector.is_some() {
            if let Some(refusal) = machine_route::host_selector_refusal(&resolved) {
                return run_envelope(refusal, Vec::new());
            }
        }
        let routes_machines = resolved.iter().any(|(_, spec)| {
            matches!(spec, Ok(RunSpec::McpCall(call))
                if matches!(call.route, types::McpRoute::MachineService { .. }))
        });
        if routes_machines {
            let snapshot =
                cairn_core::config::machine_services::MachineServiceSnapshot::capture(orch);
            if let Err(refusals) = machine_route::route_batch(
                &mut resolved,
                call_selector,
                |key| cairn_fleet::project_services::machine::instances(orch, key),
                &snapshot.machines,
            ) {
                return RunFailure::NotExecuted(format!(
                    "its machine-service calls could not be routed to a machine:\n{refusals}\n"
                ))
                .envelope();
            }
        }
    }

    let branch_target = if let Some(branch) = coordinate.branch.as_deref() {
        if commit_present {
            return run_input_refusal(
                "A branch-scoped run is verdict-only and cannot commit. Remove commit_msg and retry."
                    .to_string(),
            );
        }
        match cairn_core::internal::runs::branch::capture_for_run(orch, request, branch).await {
            Ok(captured) => Some(captured),
            Err(error) => return run_envelope(error.to_string(), Vec::new()),
        }
    } else {
        None
    };
    let revision_label = match branch_target.as_ref() {
        Some(target) => {
            let label = cairn_core::internal::orchestrator::base_branch_sync::revision_label(
                orch,
                &target.revision.project_id,
                target.rev(),
                &target.revision.default_branch,
                &target.store,
                &target.commit_id,
            )
            .await;
            Some(format!("{label} ({})", target.provenance()))
        }
        None => None,
    };

    let sequential = payload.sequential.unwrap_or(false);
    let marker_escape = payload
        .conflict_markers_reason
        .as_deref()
        .map(str::trim)
        .filter(|reason| !reason.is_empty())
        .map(ToOwned::to_owned);
    let stop_on_error = payload.stop_on_error.unwrap_or(true);
    control.set_stops_at_first_failure(sequential && stop_on_error);

    let logical_resolution = if coordinate.own_coordinate && run_context.is_some() {
        match resolve_provisional_for_batch(orch, request, control, has_process, deadlines).await {
            Ok(resolution) => Some(resolution),
            Err(error) => return run_envelope(error, Vec::new()),
        }
    } else {
        None
    };

    use crate::benchmark_containment as policy;
    let contained = policy::configured() == policy::Mode::Project;
    if contained
        && !logical_resolution.as_ref().is_some_and(|resolution| {
            resolution
                .object_repository_path
                .to_str()
                .is_some_and(|root| {
                    policy::branch_roots_allowed(&orch.config_dir, root, resolution)
                })
        })
    {
        return run_envelope(policy::REFUSAL.to_string(), Vec::new());
    }

    // WHY: `buildSlots.defaultTimeoutSeconds` bounds executor infrastructure and setup, never an
    // agent's item, so it is not read here.
    apply_run_item_timeouts(&mut resolved);

    let machine_notes: Vec<(usize, String)> = if contained
        || page_call
        || payload
            .commands
            .iter()
            .any(|item| item.scoped_tool.is_some())
    {
        Vec::new()
    } else {
        let deadline =
            cairn_common::run_contract::declared_need(declared_items(&payload), sequential)
                .unwrap_or_else(|| {
                    std::time::Duration::from_millis(
                        batch_execution_budget_ms(&resolved, sequential).into(),
                    )
                });
        match read_equivalent::try_serve_batch(
            orch,
            request,
            logical_resolution.as_ref(),
            &cwd,
            &resolved,
            sequential,
            stop_on_error,
            branch_target.is_some(),
            deadline,
        )
        .await
        {
            read_equivalent::BatchRoute::Served(outcomes) => {
                cairn_core::internal::callback::final_delivery::claim_final_reminders(
                    orch,
                    run_structure_bytes(&outcomes),
                    outcomes.iter().any(|outcome| !outcome.images.is_empty()),
                )
                .await;
                let composed = compose_run_output(&outcomes, run_budget_for(orch, request));
                let items = item_statuses(&outcomes, resolved.len());
                let mut output = composed.output();
                if let Some(summary) = failure_summary(&items) {
                    output.prepend(&format!("{summary}\n\n"));
                }
                let (text, images) = output.into_parts();
                return run_envelope_with_data(
                    text,
                    images,
                    None,
                    composed.over_ceiling,
                    items,
                    None,
                );
            }
            read_equivalent::BatchRoute::Machine(notes) => notes
                .into_iter()
                .map(|(index, reason)| (index, reason.note()))
                .collect(),
        }
    };
    let store_lock = logical_resolution
        .as_ref()
        .map(|resolution| resolution.repository_path.clone());

    let vcs = if run_context.is_none() && branch_target.is_none() {
        Some(cairn_core_base::git::worktree_vcs::resolve_worktree_vcs(
            &orch.config_dir,
            &orch.jj_binary_path,
            std::path::Path::new(&cwd),
        ))
    } else {
        None
    };
    let status_before = if payload.commit_msg.is_none() {
        vcs.as_ref()
            .and_then(|vcs| vcs.snapshot(std::path::Path::new(&cwd)).ok())
    } else {
        None
    };

    let repo_root: Option<String> = None;

    let cd_advisory = check_cd_commands(
        resolved.iter().map(|(header, _)| header.as_str()),
        &cwd,
        repo_root.as_deref(),
    );

    if let Some((header, _)) = resolved.first() {
        let redacted = redact_command(header);
        log::info!(
            "run batch {} ({} item(s), sequential={}): {} (cwd={})",
            control.request_id,
            resolved.len(),
            payload.sequential.unwrap_or(false),
            redacted.chars().take(100).collect::<String>(),
            cwd
        );
    }
    let sequential = payload.sequential.unwrap_or(false);
    let timeouts: Vec<Option<u32>> = payload.commands.iter().map(|item| item.timeout).collect();
    control.ledger.describe(ledger::Description {
        label: batch_label(control.runs(&request.payload)),
        item_count: resolved.len(),
        sequential,
        declared_timeout_ms: ledger::declared_timeout_ms(&timeouts, sequential),
        verdict_branch: coordinate.branch.clone(),
        cwd: cwd.clone(),
        selector_json: payload
            .executor
            .as_ref()
            .and_then(|selector| serde_json::to_string(selector).ok()),
        stated: batch_statement(&resolved, sequential),
    });

    let node_scratch = match (has_process, run_context.as_ref(), run_db.as_deref()) {
        (true, Some(ctx), Some(db)) if !page_call => {
            match cairn_core::internal::node_scratch::grant_for_job(orch, db, &ctx.job_id).await {
                Ok(scratch) => scratch,
                Err(error) => return run_envelope(error, Vec::new()),
            }
        }
        _ => None,
    };
    let (node_default, default_clear_notice) = match (run_context.as_ref(), run_db.as_deref()) {
        (Some(ctx), Some(db)) if selector::default_applies(page_call, has_process, true) => {
            cairn_core::internal::fleet::placement_default::for_job_work(db, &ctx.job_id).await
        }
        _ => (None, None),
    };
    let cited = if payload.grants.is_empty() {
        None
    } else {
        let cited = match run_context.as_ref() {
            None => Err("a standing grant is cited by an agent's run".to_string()),
            Some(ctx) => cairn_core::standing_grants::cite(orch, &ctx.run_id, &payload.grants).await,
        }
        .and_then(|cited| {
            match payload.executor.as_ref() {
                Some(asked) if asked.name.as_deref() != Some(cited.machine.as_str()) => Err(format!(
                    "the cited grants live on {}, and this call asks for another machine; drop `executor`, or cite no grant",
                    cited.machine
                )),
                _ => Ok(cited),
            }
        });
        match cited {
            Ok(cited) => {
                payload.executor = Some(ExecutorSelector {
                    name: Some(cited.machine.clone()),
                    ..ExecutorSelector::default()
                });
                Some(cited)
            }
            Err(why) => {
                let failure = RunFailure::NotExecuted(format!("{why}."));
                return failure_envelope(failure.text(), failure.status());
            }
        }
    };
    let effective = selector::EffectiveSelector::declared(payload.executor.as_ref(), node_default);
    let mut scratch_affinity: Option<String> = None;
    let mut scratch_holder = None;
    if let (None, Some((_, resolved)), Some(db), Some(ctx)) = (
        effective.as_ref(),
        node_scratch.as_ref(),
        run_db.as_deref(),
        run_context.as_ref(),
    ) {
        if let Some(affinity) =
            cairn_core::internal::node_scratch::holders::affinity(orch, db, resolved, &ctx.job_id)
                .await
        {
            scratch_holder = affinity.executor_id;
            scratch_affinity = Some(affinity.note);
        }
    }
    let node_default = effective
        .as_ref()
        .and_then(selector::EffectiveSelector::node_default)
        .cloned();
    // WHY: the shells' `CAIRN_BATCH_EXECUTOR` carries only the call-level selector, never a
    // default or affinity.
    let mut selectors = selector::BatchSelectors::of(effective.as_ref());
    // WHY: a reach that cannot be read places as ordinary work, and dispatch, which reads it again
    // before anything is sent, refuses the batch.
    let reach = cairn_core::internal::authorization::fence::resolve_run_reach(orch, request)
        .await
        .ok()
        .flatten()
        .map(|(_, reach)| reach);
    let relay_only = !page_call && reach.is_some_and(|reach| reach.is_relay_only());
    if relay_only {
        selectors.require_relay_only();
    }
    let batch_residence = match if let Some(residence) = coordinate.detached_residence(page_call) {
        Ok(residence)
    } else {
        BatchResidence::for_job_batch(
            orch,
            run_db.as_deref(),
            logical_resolution.as_ref(),
            run_context.as_ref(),
            selectors.placement.as_ref(),
            commit_present,
        )
        .await
    } {
        Ok(residence) => residence,
        Err(refusal) => {
            let detail = match scratch_affinity.as_deref() {
                Some(note) => format!("{refusal}.\n\n{note}"),
                None => format!("{refusal}."),
            };
            let detail = cairn_core::internal::fleet::placement_default::with_default_suffix(
                node_default.as_ref(),
                detail,
            );
            let failure = RunFailure::NotExecuted(detail);
            return failure_envelope(
                selector::with_clear_notice(default_clear_notice.as_deref(), failure.text()),
                failure.status(),
            );
        }
    };
    let slot_target = if page_call {
        run_context.as_ref().filter(|_| has_process).map(|ctx| {
            (
                RepositoryLocator::ScratchOnly {
                    owner_id: format!("page-calls-{}", ctx.project_id),
                },
                String::new(),
                String::new(),
                MutationPolicy::PureVerdict,
            )
        })
    } else if let Some(target) = branch_target.as_ref() {
        log::info!(
            "captured branch run rev {} at commit {} in project {}: {}",
            target.rev(),
            target.commit_id,
            target.revision.project_id,
            target.provenance()
        );
        Some((
            RepositoryLocator::ColocatedPath {
                project_id: target.revision.project_id.clone(),
                repository_id: target.revision.project_id.clone(),
                absolute_path: target.revision.project_path.to_string_lossy().into_owned(),
            },
            target.commit_id.clone(),
            String::new(),
            MutationPolicy::PureVerdict,
        ))
    } else if let Some(resolution) = logical_resolution.as_ref() {
        if has_process {
            Some((
                RepositoryLocator::ColocatedPath {
                    project_id: resolution.project_id.clone(),
                    repository_id: resolution.project_id.clone(),
                    absolute_path: resolution
                        .object_repository_path
                        .to_string_lossy()
                        .into_owned(),
                },
                resolution.commit_id.clone(),
                String::new(),
                if batch_residence == BatchResidence::Detached && !commit_present {
                    MutationPolicy::PureVerdict
                } else {
                    MutationPolicy::AllowDelta
                },
            ))
        } else {
            None
        }
    } else if has_process {
        run_context.as_ref().and_then(|ctx| {
            let root = cairn_common::git_command::git()
                .args(["rev-parse", "--show-toplevel"])
                .current_dir(&cwd)
                .output()
                .ok()?;
            let head = cairn_common::git_command::git()
                .args(["rev-parse", "HEAD"])
                .current_dir(&cwd)
                .output()
                .ok()?;
            if !root.status.success() || !head.status.success() {
                return None;
            }
            let root = String::from_utf8_lossy(&root.stdout).trim().to_string();
            let relative_cwd = std::path::Path::new(&cwd)
                .strip_prefix(&root)
                .ok()
                .map(|path| path.to_string_lossy().into_owned())
                .unwrap_or_default();
            Some((
                RepositoryLocator::ExistingCheckout {
                    project_id: ctx.project_id.clone(),
                    repository_id: ctx.project_id.clone(),
                    absolute_path: root,
                },
                String::from_utf8_lossy(&head.stdout).trim().to_string(),
                relative_cwd,
                MutationPolicy::PureVerdict,
            ))
        })
    } else {
        None
    };
    if has_process && slot_target.is_none() {
        let failure = RunFailure::NotExecuted(
            "this batch's working directory could not be resolved.".to_string(),
        );
        return failure_envelope(
            selector::with_clear_notice(default_clear_notice.as_deref(), failure.text()),
            failure.status(),
        );
    }
    if has_process {
        if let Some((repository, base_commit, relative_cwd, mutation_policy)) = slot_target {
            let project_id = repository.project_id().to_string();
            let (command, command_class) = build_slot_command_parts(&resolved);
            let waiting_since_unix_ms = cairn_fleet::unix_time_ms();
            let ceiling_horizon_unix_ms = batch_ceiling_horizon_unix_ms(waiting_since_unix_ms);
            let page_call_env = page_call.then(|| {
                placed_process_env(
                    run_context.as_ref().map(|ctx| ctx.run_id.as_str()),
                    None,
                    None,
                    None,
                    None,
                )
            });
            if page_call {
                payload.executor = Some(page_call_selector(&resolved));
            }
            let fenced_spawn = page_call || reach.is_some_and(|reach| reach.is_sandboxed());
            // WHY: an allowlist, so work whose limits rest on more than the worktree fence keeps
            // its sandbox or is refused.
            let unfenced = match run_context.as_ref() {
                Some(ctx)
                    if fenced_spawn
                        && !page_call
                        && !relay_only
                        && !wants_projection
                        && !contained
                        && cited.is_none()
                        && !cairn_fleet::preparation::runs_in_live_checkout(&repository) =>
                {
                    let home = (batch_residence == BatchResidence::Home)
                        .then(|| {
                            orch.fleet.live_residency_route_executor(
                                &cairn_common::executor_protocol::ResidencyHolder::Job {
                                    job_id: ctx.job_id.clone(),
                                },
                            )
                        })
                        .flatten();
                    cairn_core::internal::fleet::unfenced::for_placement(
                        orch,
                        selectors.placement.as_ref().or(payload.executor.as_ref()),
                        home.as_deref(),
                    )
                    .await
                }
                _ => None,
            };
            let fenced_spawn = fenced_spawn && unfenced.is_none();
            let mut home_selector = selectors.declared.clone();
            let caches = if let Some(run) = run_context.as_ref().filter(|_| !page_call) {
                if let Some(captured) = branch_target
                    .as_ref()
                    .filter(|capture| capture.commit_id == base_commit)
                {
                    cairn_core::internal::runs::branch::resolve_captured_project_caches(
                        orch, captured, run,
                    )
                    .await
                } else if let Some(bound) = logical_resolution
                    .as_ref()
                    .filter(|bound| bound.commit_id == base_commit)
                {
                    cairn_core::internal::runs::branch::resolve_bound_project_caches(
                        orch, bound, run,
                    )
                    .await
                } else {
                    Ok(None)
                }
            } else {
                Ok(None)
            };
            let project_caches = match caches {
                Ok(caches) => caches,
                Err(error) => return run_envelope(error, Vec::new()),
            };
            let projection = if wants_projection {
                if !fenced_spawn {
                    return run_input_refusal(
                        "Bucket projections require a fenced run on a compatible executor; use cairn bucket get for selective transfers.".into(),
                    );
                }
                match prepare_bucket_projection(
                    orch,
                    request,
                    &control.request_id,
                    payload.buckets.take().unwrap_or_default(),
                    ceiling_horizon_unix_ms.saturating_add(60_000),
                )
                .await
                {
                    Ok(projection) => Some(projection),
                    Err(error) => return run_input_refusal(error),
                }
            } else {
                None
            };
            let mut template = CellRequest {
                cross_verdict_targets: Vec::new(),
                request_id: control.request_id.clone(),
                attempt_id: String::new(),
                project_id: project_id.clone(),
                repository,
                base_commit,
                command,
                command_class,
                placement_work_class:
                    cairn_common::executor_protocol::PlacementWorkClass::AgentSessions,
                owner: run_context.as_ref().map(|ctx| {
                    cairn_common::executor_protocol::CellOwnerRef {
                        project_id: ctx.project_id.clone(),
                        project_key: Some(ctx.project_key.clone()),
                        issue_number: ctx.issue_number,
                        job_id: Some(ctx.job_id.clone()),
                        execution_seq: ctx.exec_seq,
                        node_kind: ctx.job_name.clone(),
                    }
                }),
                cwd: relative_cwd,
                env: if let Some(env) = page_call_env {
                    env
                } else {
                    placed_process_env(
                        run_context.as_ref().map(|ctx| ctx.run_id.as_str()),
                        match (run_context.as_ref(), run_db.as_deref()) {
                            (Some(ctx), Some(db)) => {
                                cairn_core_base::jobs::queries::home_uri_for_job(db, &ctx.job_id)
                                    .await
                                    .unwrap_or_else(|error| {
                                        log::warn!(
                                            "Could not resolve home URI for job {}: {error}",
                                            ctx.job_id
                                        );
                                        None
                                    })
                            }
                            _ => None,
                        }
                        .as_deref(),
                        branch_target.as_ref().map(|target| target.rev()),
                        logical_resolution
                            .as_ref()
                            .map(|resolution| resolution.rev.as_str()),
                        selectors.shell_pin.as_ref(),
                    )
                    .into_iter()
                    .chain(
                        transcript_event_uri
                            .clone()
                            .map(|uri| ("CAIRN_TRANSCRIPT_EVENT_URI".into(), uri)),
                    )
                    .collect()
                },
                priority: CellPriority::AgentInteractive,
                wait_horizon_unix_ms: ceiling_horizon_unix_ms,
                waiting_since_unix_ms,
                timeout_ms: batch_execution_budget_ms(&resolved, sequential).into(),
                mutation_policy,
                requesting_job_id: run_context.as_ref().map(|ctx| ctx.job_id.clone()),
                affinity_key: run_context.as_ref().map(|ctx| ctx.run_id.clone()),
                executor: selectors
                    .placement
                    .clone()
                    .or_else(|| payload.executor.clone()),
                pinned_executor_id: None,
                placement_mobility:
                    cairn_common::executor_protocol::PlacementMobility::PinnedOrColocated,
                verdict_platforms: Vec::new(),
                avoided_executor_ids: Vec::new(),
                project_requirements: Default::default(),
                sealed_workspace_check: None,
                command_resource_identity: None,
                resource_reservation: Default::default(),
                learned_estimate: None,
                scratch_sync: None,
                pin_basis: None,
                explicit_executor_name: selectors.explicit_executor_name().map(str::to_owned),
                resident_executor_id: None,
                home_affinity: None,
                publication: None,
                project_caches,
                required_peer_features: wants_projection
                    .then_some(cairn_common::executor_protocol::PeerFeature::BucketProjections)
                    .into_iter()
                    .chain(
                        relay_only.then_some(
                            cairn_common::executor_protocol::PeerFeature::RelayOnlyNetwork,
                        ),
                    )
                    .collect(),
                fenced_spawn,
            };
            if let Some(machine) = unfenced.as_ref() {
                for selector in [&mut template.executor, &mut home_selector] {
                    selector.get_or_insert_default().name = Some(machine.name.clone());
                }
                template.explicit_executor_name = Some(machine.name.clone());
                let _ = control.unfenced.set(machine.clone());
            }
            if let Some((_, resolved)) = node_scratch.as_ref() {
                template.scratch_sync = Some(
                    cairn_core::internal::node_scratch::placement::estimate(orch, resolved).await,
                );
                if let Some(estimate) = template.scratch_sync.as_mut() {
                    estimate.holder_executor_id = scratch_holder;
                }
            }
            let placement = BatchPlacement {
                environment: if batch_residence == BatchResidence::Home {
                    match (
                        logical_resolution.as_ref(),
                        run_context.as_ref(),
                        run_db.as_ref(),
                    ) {
                        (Some(resolution), Some(ctx), Some(db)) => Some(JobEnvironment {
                            db: db.clone(),
                            job_id: ctx.job_id.clone(),
                            base_commit: resolution.commit_id.clone(),
                        }),
                        _ => None,
                    }
                } else {
                    None
                },
                residence: batch_residence,
                commit_present,
                capacity_wait_budget: cairn_common::run_contract::declared_need(
                    declared_items(&payload),
                    sequential,
                ),
                ceiling_horizon_unix_ms,
                node_default: node_default.is_some(),
                home_selector,
                hermetic_pin: None,
                hosted_work: cairn_fleet::candidate::HostedWork::of_batch(
                    template.command_class,
                    batch_statement(&resolved, sequential).as_ref(),
                ),
                template,
            };
            let output_owners = match (run_context.as_ref(), run_db.as_ref()) {
                (Some(ctx), Some(db)) if !page_call && control.nested.get().is_none() => {
                    capture::register(
                        orch,
                        db,
                        request,
                        control.correlation_payload(&request.payload),
                        ctx,
                        (
                            &control.request_id,
                            control
                                .ledger
                                .number()
                                .and_then(detached::BatchNumber::call),
                        ),
                        &resolved,
                        inferred_tool_use,
                    )
                    .await
                }
                _ => Vec::new(),
            };
            let item_count = resolved.len();
            let batch = ResolvedRunBatch {
                bucket_projection: projection,
                scoped_tools: payload
                    .commands
                    .iter()
                    .map(|item| item.scoped_tool.clone())
                    .collect(),
                request: request.clone(),
                run_context: run_context.clone(),
                output_owners,
                resolved,
                tool_use_id: tool_use_id.clone(),
                stop_on_error,
                originally_sequential: sequential,
                execution_residency: None,
                node_scratch: node_scratch.as_ref().map(|(grant, _)| grant.clone()),
                grant_widening: cited.as_ref().map(|cited| cited.widening.clone()),
                runs_unfenced: unfenced.is_some(),
            };
            let compile_coordinates = if let Some(target) = branch_target.as_ref() {
                target.run_compile_coordinates()
            } else if !commit_present {
                match logical_resolution.as_ref() {
                    Some(resolution) => {
                        cairn_core::internal::runs::branch::own_run_compile_coordinates(
                            orch, request, resolution,
                        )
                        .await
                    }
                    None => None,
                }
            } else {
                None
            };
            let settlement = RunBatchSettlement {
                compile_coordinates,
                compile_attempt: None,
                cited: cited.clone(),
                node_scratch: node_scratch.map(|(_, resolved)| resolved.scratch),
                scratch_affinity,
                node_default,
                default_clear_notice,
                request: request.clone(),
                run_context,
                commit_msg: payload.commit_msg,
                verdict_only: coordinate.verdict_only,
                revision_label,
                logical_resolution,
                snapshot_attribution: control.snapshot_attribution.clone(),
                store_lock,
                routed_request: Some(placement.template.clone()),
                cwd,
                tool_use_id,
                cd_advisory,
                interpreter_tip,
                vcs,
                status_before,
                marker_escape: marker_escape.clone(),
                machine_notes,
                prior_publication: None,
                item_count,
            };
            return off_frame(|| {
                run_routed_batch(orch, settlement, placement, batch, control, deadlines)
            })
            .await;
        }
    }

    let item_count = resolved.len();
    let batch = HostBatch {
        sent_payload: control.correlation_payload(&request.payload).clone(),
        request: request.clone(),
        cwd: cwd.clone(),
        tool_use_id: tool_use_id.clone(),
        run_context: run_context.clone(),
        resolved,
        sequential,
        stop_on_error,
    };
    let settlement = RunBatchSettlement {
        compile_coordinates: None,
        compile_attempt: None,
        cited: None,
        request: request.clone(),
        run_context,
        commit_msg: payload.commit_msg,
        verdict_only: coordinate.verdict_only,
        revision_label,
        logical_resolution,
        snapshot_attribution: control.snapshot_attribution.clone(),
        store_lock,
        routed_request: None,
        cwd,
        tool_use_id,
        cd_advisory,
        interpreter_tip,
        vcs,
        status_before,
        marker_escape,
        node_scratch: None,
        scratch_affinity: None,
        node_default: None,
        default_clear_notice: None,
        machine_notes,
        prior_publication: None,
        item_count,
    };
    let suspendable = batch.may_outlive_grace();
    off_frame(|| run_host_batch(orch, settlement, batch, control, deadlines, suspendable)).await
}
