use super::*;
use crate::models::{ConfirmPolicy, OutputSchemaInfo};

// WHY: Persist the delegation packet before spawning; a fast exit can otherwise finalize before its parent can be resumed.
#[doc(hidden)]
pub fn prepare_call_run(
    orch: &Orchestrator,
    input: CreateCallRunInput,
) -> Result<(PreparedCallRun, Option<String>), String> {
    let db = run_db({
        let dbs = orch.db.clone();
        let parent_job_id = input.parent_job_id.clone();
        async move {
            cairn_core_base::routing::owning_db_for_job(&dbs, &parent_job_id)
                .await
                .map_err(|e| e.to_string())
        }
    })?;

    let parent_job = run_db(load_job(
        db.clone(),
        input.parent_job_id.clone(),
        "Parent job not found",
    ))?;
    let project_id = parent_job.project_id.clone();
    let issue_id = parent_job.issue_id.clone();
    let thread_id = parent_job.thread_id.clone();
    let execution_id = input
        .execution_id
        .clone()
        .or_else(|| parent_job.execution_id.clone());

    let roots = orch.library_roots(Some(&project_id))?;
    let launch = config_agents::resolve_delegate_launch(&roots, &input.subagent_type)?;
    let mut agent_config = launch.agent.agent_config(&project_id);

    let job_id = ids::mint_child(&project_id);
    let run_id = ids::mint_child(&job_id);
    let session_id = ids::mint_session_id().into_string();
    let now = chrono::Utc::now().timestamp() as i32;

    let subject = crate::execution::model_selection::SelectionSubject {
        issue_id: issue_id.clone(),
        execution_id: execution_id.clone(),
        node_id: None,
        job_id: Some(job_id.clone()),
    };
    let record = if orch.get_settings().route_calls_via_openrouter {
        select_call_via_openrouter(
            orch,
            &project_id,
            input.models.as_deref(),
            &agent_config,
            subject,
        )?
    } else {
        orch.select_for_agent(
            &project_id,
            input.models.as_deref(),
            &agent_config.models,
            &agent_config.id,
            subject,
        )?
    };
    let selected_model = Some(record.chosen.model.clone());
    agent_config.selection = Some(record.chosen.clone());
    agent_config.extras = Some(record.extras.clone());

    let (branch, base_commit) = match input.branch_policy {
        CallBranchPolicy::Inherit => (
            Some(parent_job.branch.clone().ok_or_else(|| {
                format!(
                    "Cannot inherit the caller's branch: parent job {} has no branch",
                    input.parent_job_id
                )
            })?),
            parent_job.base_commit.clone(),
        ),
        CallBranchPolicy::None => (None, parent_job.base_commit.clone()),
    };
    let output_contract_json = serde_json::to_string(&input.output_contract)
        .map_err(|e| format!("Failed to serialize call output contract: {e}"))?;

    let execution_id = run_db_borrowed(insert_child_with_agent_snapshot(
        orch,
        db.clone(),
        ChildInsert {
            job_id: job_id.clone(),
            run_id: run_id.clone(),
            session_id: session_id.clone(),
            parent_job_id: Some(input.parent_job_id.clone()),
            branch,
            agent_config_id: agent_config.id.clone(),
            project_id: project_id.clone(),
            issue_id: issue_id.clone(),
            execution_id: execution_id.clone(),
            description: input.description.clone(),
            model: selected_model.as_ref().map(|m| m.to_string()),
            selection: Some(record.chosen.clone()),
            base_commit,
            output_contract: Some(output_contract_json),
            label: input.label.clone(),
            phase: input.phase.clone(),
            parent_tool_use_id: input.parent_tool_use_id.clone(),
            task_index: input.task_index,
            now,
        },
    ))?;

    orch.store_job_selection(&job_id, &record)?;

    let _ = orch.services.emitter.emit(
        "db-change",
        crate::notify::job_db_change_ids(
            "insert",
            &job_id,
            issue_id.as_deref(),
            thread_id.as_deref(),
            execution_id.as_deref(),
            Some(&input.parent_job_id),
            None,
            &project_id,
        ),
    );
    let _ = orch.services.emitter.emit(
        "db-change",
        crate::notify::run_db_change_ids(
            "insert",
            &run_id,
            Some(&job_id),
            issue_id.as_deref(),
            Some(&project_id),
        ),
    );

    if let Some(link) = input.workflow_journal_link.as_ref() {
        if let Err(e) = run_db({
            let db = orch.db.local.clone();
            let run_id = run_id.clone();
            let link = link.clone();
            async move { crate::workflow_journal::store_call_link(&db, &run_id, &link).await }
        }) {
            log::warn!("Failed to record workflow_call link for run {run_id}: {e}");
        }
    }

    store_launch_event(orch, &run_id, &session_id, &input.prompt, now)?;

    let output_schema = OutputSchemaInfo {
        schema: input.output_contract.schema_type.clone(),
        artifact_name: Some(input.output_contract.artifact_name()),
        confirm_policy: ConfirmPolicy::default(),
        tool_name: input.output_contract.tool_name.clone(),
        description: input.output_contract.description.clone(),
    };

    Ok((
        PreparedCallRun {
            job_id,
            run_id,
            session_id,
            agent_config,
            selected_model,
            prompt: input.prompt,
            output_schema,
            execution_id,
        },
        launch.adjustment,
    ))
}

#[doc(hidden)]
pub fn start_call_run(orch: &Orchestrator, prepared: &PreparedCallRun) -> Result<(), String> {
    // WHY: Admission must charge the same resolved backend that session start will actually launch.
    let backend = crate::backends::backend_for_name(admission_backend_name(prepared).as_deref());
    let capability = backend.runtime_launch_capability(&crate::backends::RuntimeLaunch {
        is_ephemeral_call: true,
        server_instance_key: None,
    })?;
    let needs_network = backend.launch_needs_host_network(
        orch,
        None,
        prepared.selected_model.as_ref().map(Model::as_str),
    );
    let undurable = capability.class == crate::backends::RuntimeClass::StatelessHttp
        || (capability.class == crate::backends::RuntimeClass::MultiplexedServer
            && capability.claim.server_instance_key.is_none());
    let held_for_network = needs_network && orch.host_network.offline_hold().is_some();
    if undurable && !held_for_network {
        let launch = orch.claim_job_launch(&prepared.job_id, &prepared.run_id);
        if orch.startup_readiness.is_ready() {
            return start_call_run_now(orch, prepared);
        }
        let task_orch = orch.clone();
        let prepared = prepared.clone();
        orch.spawn_blocking_detached(move || {
            let orch = task_orch;
            orch.startup_readiness.wait_ready_blocking();
            let offline = needs_network && orch.host_network.offline_hold().is_some();
            if super::private_lane::run_settled(&orch, &prepared.run_id) != Some(true) {
                let started = if offline {
                    start_call_run(&orch, &prepared)
                } else {
                    start_call_run_now(&orch, &prepared)
                };
                if let Err(e) = started {
                    log::error!("deferred call {} failed to start: {e}", prepared.run_id);
                    crate::orchestrator::lifecycle::fail_run(
                        &orch,
                        &prepared.run_id,
                        &format!("call start failed: {e}"),
                    );
                }
            }
            drop(launch);
        });
        return Ok(());
    }

    let concurrency = backend.call_batch_capability().max_concurrency;
    if concurrency.is_some_and(|bounds| bounds.cap == 0) {
        return Err(format!(
            "runtime admission capacity for {} is zero",
            capability.lane.0
        ));
    }
    let now = chrono::Utc::now().timestamp();
    let request_id = format!("call-admission:{}", prepared.run_id);
    let prepared_json = serde_json::to_string(prepared)
        .map_err(|e| format!("failed to persist prepared call identity: {e}"))?;
    // WHY: Commit the payload with the queue row; a promoter closes leases whose payload it cannot reconstruct.
    run_db({
        let db = orch.db.local.clone();
        let run_id = prepared.run_id.clone();
        let lane = capability.lane.0.clone();
        let claim = capability.claim.clone();
        async move {
            cairn_core_base::storage::enqueue_call_admission(
                &db,
                cairn_core_base::storage::NewAdmissionRequest {
                    request_id: request_id.clone(),
                    workspace_key: cairn_core_base::storage::CALL_ADMISSION_WORKSPACE.into(),
                    resource_lane: lane,
                    launch_key: cairn_core_base::storage::call_launch_key(&run_id),
                    resource_claim: if undurable {
                        cairn_core_base::storage::RuntimeResourceClaim {
                            resident_process_units: 0,
                            server_instance_key: None,
                            logical_stream_units: claim.logical_stream_units,
                            estimated_memory_bytes: None,
                            requires_network: true,
                        }
                    } else {
                        cairn_core_base::storage::RuntimeResourceClaim {
                            resident_process_units: claim.resident_process_units,
                            server_instance_key: claim.server_instance_key,
                            logical_stream_units: claim.logical_stream_units,
                            estimated_memory_bytes: claim.estimated_memory_bytes,
                            requires_network: needs_network,
                        }
                    },
                    urgent: false,
                    now,
                },
                cairn_core_base::storage::PreparedRuntimeCall {
                    request_id,
                    run_id,
                    prepared_json,
                },
            )
            .await
            .map_err(|e| e.to_string())
        }
    })?;
    // WHY: A fairness pass may lease an older request; dropping that lease would strand it until expiry.
    promote_call_lane(orch, &capability.lane.0, concurrency);
    Ok(())
}

const CALL_ADMISSION_OWNER: &str = "local-call-promoter";
const CALL_LEASE_SECONDS: i64 = 300;

#[doc(hidden)]
pub fn call_lease_owner(orch: &Orchestrator) -> String {
    format!("{CALL_ADMISSION_OWNER}@{}", orch.boot_at)
}

pub(crate) fn prepared_call_provider_metadata(
    prepared_json: &str,
    server_instance_key: Option<String>,
) -> Option<(
    cairn_core_base::storage::PreparedRuntimeCapability,
    cairn_core_base::storage::RuntimeResourceCapacity,
)> {
    let prepared = decode_prepared_call(prepared_json)?;
    let backend_name = admission_backend_name(&prepared);
    let backend = crate::backends::backend_for_name(backend_name.as_deref());
    let capability = backend
        .runtime_launch_capability(&crate::backends::RuntimeLaunch {
            is_ephemeral_call: true,
            server_instance_key,
        })
        .ok()?;
    let mut capability: cairn_core_base::storage::PreparedRuntimeCapability =
        serde_json::from_value(serde_json::to_value(capability).ok()?).ok()?;
    capability.provider =
        Some(backend_name.unwrap_or_else(|| crate::backends::CLAUDE_FAMILY_BACKEND.to_string()));
    let cap = call_lane_concurrency(Some(&prepared)).map_or(usize::MAX, |bounds| bounds.cap);
    Some((
        capability,
        cairn_core_base::storage::RuntimeResourceCapacity {
            resident_process_units: u32::try_from(cap).unwrap_or(u32::MAX),
            logical_stream_units: u32::MAX,
        },
    ))
}

fn decode_prepared_call(prepared_json: &str) -> Option<PreparedCallRun> {
    serde_json::from_str(prepared_json).ok()
}

#[doc(hidden)]
pub fn call_lane_concurrency(
    prepared: Option<&PreparedCallRun>,
) -> Option<crate::backends::CallConcurrency> {
    let backend_name = prepared.and_then(admission_backend_name);
    crate::backends::backend_for_name(backend_name.as_deref())
        .call_batch_capability()
        .max_concurrency
}

fn finish_call_lease(
    orch: &Orchestrator,
    lease: &cairn_core_base::storage::AdmissionRequest,
    terminal: &'static str,
    detail: Option<&'static str>,
) -> bool {
    let db = orch.db.local.clone();
    let launch_key = lease.launch_key.clone();
    let owner = lease.lease_owner.clone().unwrap_or_default();
    let generation = lease.lease_generation;
    run_db(async move {
        cairn_core_base::storage::finish_admission_by_launch_key(
            &db,
            cairn_core_base::storage::CALL_ADMISSION_WORKSPACE,
            &launch_key,
            &owner,
            generation,
            terminal,
            detail,
            chrono::Utc::now().timestamp(),
        )
        .await
        .map_err(|e| e.to_string())
    })
    .unwrap_or_else(|error| {
        log::warn!(
            "call admission {} could not be closed as {terminal}: {error}",
            lease.request_id
        );
        false
    })
}

#[doc(hidden)]
pub fn lease_next_call(
    orch: &Orchestrator,
    lane: &str,
    concurrency: Option<crate::backends::CallConcurrency>,
) -> Result<Option<cairn_core_base::storage::AdmissionRequest>, String> {
    let db = orch.db.local.clone();
    let lane_owned = lane.to_string();
    let owner = call_lease_owner(orch);
    let budget = call_lane_budget(orch, concurrency);
    let floor = orch.process_floor_refusal();
    let offline = orch.host_network.offline_hold();
    let now = budget.measured_at;
    let session_room =
        cairn_core_base::storage::SharedServerRoom::new(orch.codex_pool.joinable_keys());
    let decision = run_db(async move {
        cairn_core_base::storage::lease_next_admission_within(
            &db,
            cairn_core_base::storage::CALL_ADMISSION_WORKSPACE,
            &lane_owned,
            &owner,
            now,
            now + CALL_LEASE_SECONDS,
            budget.capacity(),
            budget.memory,
            None,
            cairn_core_base::storage::MemoryPriority::YieldsTo {
                workspace: super::private_lane::WORKSPACE,
                room: &session_room,
            },
            floor.as_ref(),
            offline.as_ref(),
            None,
        )
        .await
        .map_err(|e| e.to_string())
    })?;
    let record = |shortfall| {
        orch.private_lanes.record(
            cairn_core_base::storage::CALL_ADMISSION_WORKSPACE,
            lane,
            budget,
            shortfall,
        )
    };
    Ok(match decision {
        cairn_core_base::storage::LeaseDecision::Leased(request) => {
            record(None);
            Some(request)
        }
        cairn_core_base::storage::LeaseDecision::Blocked { shortfall, .. } => {
            record(Some(shortfall));
            None
        }
        cairn_core_base::storage::LeaseDecision::Empty => None,
    })
}

fn call_lane_budget(
    orch: &Orchestrator,
    concurrency: Option<crate::backends::CallConcurrency>,
) -> super::private_lane::PrivateLaneBudget {
    let memory = super::private_lane::host_memory_envelope(orch);
    super::private_lane::PrivateLaneBudget {
        ceiling: concurrency
            .map(|bounds| u32::try_from(bounds.units(memory.is_some())).unwrap_or(u32::MAX)),
        memory,
        measured_at: chrono::Utc::now().timestamp(),
    }
}

#[doc(hidden)]
pub fn start_leased_call(
    orch: &Orchestrator,
    lease: cairn_core_base::storage::AdmissionRequest,
    prepared: PreparedCallRun,
) -> Result<(), String> {
    let owner = lease.lease_owner.clone().unwrap_or_default();
    let transition = |from: &'static str, to: &'static str| {
        let db = orch.db.local.clone();
        let id = lease.request_id.clone();
        let owner = owner.clone();
        let generation = lease.lease_generation;
        run_db(async move {
            cairn_core_base::storage::transition_admission(
                &db,
                &id,
                &owner,
                generation,
                from,
                to,
                chrono::Utc::now().timestamp(),
            )
            .await
            .map_err(|e| e.to_string())
        })
    };
    if lease.resource_claim.requires_network {
        if let Some(hold) = orch.host_network.offline_hold() {
            let returned = run_db({
                let db = orch.db.local.clone();
                let (id, owner, episode) = (
                    lease.request_id.clone(),
                    owner.clone(),
                    hold.episode_id.clone(),
                );
                let generation = lease.lease_generation;
                async move {
                    cairn_core_base::storage::host_network::return_lease_for_host_network(
                        &db,
                        &id,
                        &owner,
                        generation,
                        &episode,
                        chrono::Utc::now().timestamp(),
                    )
                    .await
                    .map_err(|e| e.to_string())
                }
            })?;
            if !returned {
                return Err("runtime admission lease was replaced before call start".into());
            }
            if orch.host_network.offline_hold().is_none() {
                promote_queued_call_lanes(orch);
            }
            return Ok(());
        }
    }
    if lease.resource_claim.spawns_dedicated_process() {
        if let Some(floor) = orch.process_floor_refusal() {
            if !transition("leased", "queued")? {
                return Err("runtime admission lease was replaced before call start".into());
            }
            orch.private_lanes.record(
                cairn_core_base::storage::CALL_ADMISSION_WORKSPACE,
                &lease.resource_lane,
                call_lane_budget(orch, None),
                Some(cairn_core_base::storage::LaneShortfall::PipeHealth { assessment: floor }),
            );
            return Ok(());
        }
    }
    if !transition("leased", "starting")? {
        return Err("runtime admission lease was replaced before call start".into());
    }
    orch.admission_renewal
        .register(super::admission_renewal::RenewedLease {
            request_id: lease.request_id.clone(),
            owner: owner.clone(),
            generation: lease.lease_generation,
            lease_seconds: CALL_LEASE_SECONDS,
            still_current: None,
        });
    let started = check_leased_call_can_start(orch, &prepared.run_id)
        .and_then(|()| start_call_run_now(orch, &prepared));
    if let Err(error) = started {
        let _ = transition("starting", "failed");
        crate::orchestrator::lifecycle::fail_run(
            orch,
            &prepared.run_id,
            &format!("call start failed: {error}"),
        );
        return Err(error);
    }
    if !transition("starting", "active")? {
        crate::orchestrator::lifecycle::release_and_stop_process(orch, &prepared.run_id);
        return Err("runtime admission lease was replaced during call start".into());
    }
    Ok(())
}

fn check_leased_call_can_start(orch: &Orchestrator, run_id: &str) -> Result<(), String> {
    let status = run_db_borrowed(async {
        let db = cairn_core_base::routing::owning_db_for_run(&orch.db, run_id)
            .await
            .map_err(|error| error.to_string())?;
        db.query_opt_text("SELECT status FROM runs WHERE id=?1", (run_id.to_string(),))
            .await
            .map_err(|error| error.to_string())
    })?;
    match status.as_deref() {
        Some("starting") => Ok(()),
        Some("live") => Err("call was interrupted by a restart after it was marked live".into()),
        Some(status) => Err(format!("call run cannot start from status {status}")),
        None => Err(format!("call run {run_id} has no readable status")),
    }
}

#[doc(hidden)]
pub fn admission_backend_name(prepared: &PreparedCallRun) -> Option<String> {
    crate::backends::effective_backend_name(
        prepared.agent_config.selection.as_ref(),
        prepared.selected_model.as_ref().map(Model::as_str),
    )
}

fn select_call_via_openrouter(
    orch: &Orchestrator,
    project_id: &str,
    own: Option<&[cairn_config::allotment::AllotmentEntry]>,
    agent: &AgentConfig,
    subject: crate::execution::model_selection::SelectionSubject,
) -> Result<crate::execution::model_selection::SelectionRecord, String> {
    use cairn_config::allotment::{model_ref, AllotmentEntry};
    let models = orch.effective_models(Some(project_id))?;
    let allotment = crate::execution::model_selection::effective_allotment(
        own,
        &agent.models,
        &models.default_models,
    );
    if let [AllotmentEntry::Model(_)] = allotment.as_slice() {
        return orch.select_for_agent(
            project_id,
            Some(&allotment),
            &agent.models,
            &agent.id,
            subject,
        );
    }
    let routed: Vec<AllotmentEntry> = models
        .expand(&allotment, &cairn_config::allotment::unplaced)?
        .candidates
        .into_iter()
        .filter(|candidate| candidate.model.backend == "openrouter")
        .map(|candidate| AllotmentEntry::Model(candidate.model))
        .collect();
    if routed.is_empty() {
        let names: Vec<String> = allotment.iter().map(ToString::to_string).collect();
        return Err(format!(
            "route_calls_via_openrouter is enabled but [{}] holds no OpenRouter model. Put one on the ladder in those pools, or disable the opt-in; refusing to silently run the call natively.",
            names.join(", ")
        ));
    }
    let record =
        orch.select_for_agent(project_id, Some(&routed), &agent.models, &agent.id, subject)?;
    log::info!(
        "[select] call routed through OpenRouter: {} ({})",
        model_ref(&record.chosen),
        record.provenance
    );
    Ok(record)
}

fn start_call_run_now(orch: &Orchestrator, prepared: &PreparedCallRun) -> Result<(), String> {
    crate::orchestrator::session::start_agent_session(
        orch,
        &prepared.run_id,
        &prepared.prompt,
        crate::backends::SessionStart::New {
            session_id: prepared.session_id.clone(),
        },
        prepared.selected_model.clone(),
        None,
        Some(&prepared.agent_config),
        Some(&prepared.output_schema),
        true,
        false,
        prepared.execution_id.as_deref(),
        None,
        cairn_models::interface::session::InputAuthor::Cairn,
        None,
        crate::credentials::CredentialAccess::PromptAllowed,
        None,
    )?;

    // WHY: Calls have no database turn to mark the process busy; the Claude reader treats idle tool results as post-interrupt artifacts.
    orch.process_state.transition_to_active(&prepared.run_id);
    Ok(())
}

pub(crate) fn on_call_run_finalized(orch: &Orchestrator, run_id: &str) {
    let _ = settle_call_admission(orch, run_id);
}

struct SettledCallAdmission {
    request_id: String,
    prior_state: String,
    closed: bool,
    process_stopped: bool,
}

fn settle_call_admission(orch: &Orchestrator, run_id: &str) -> Option<SettledCallAdmission> {
    let request = run_db({
        let db = orch.db.local.clone();
        let key = cairn_core_base::storage::call_launch_key(run_id);
        async move {
            cairn_core_base::storage::get_admission_request_by_launch_key(
                &db,
                cairn_core_base::storage::CALL_ADMISSION_WORKSPACE,
                &key,
            )
            .await
            .map_err(|e| e.to_string())
        }
    })
    .ok()
    .flatten()?;
    let held_slot = matches!(request.state.as_str(), "leased" | "starting" | "active");
    let closed = if request.state == "queued" {
        let db = orch.db.local.clone();
        let id = request.request_id.clone();
        run_db(async move {
            cairn_core_base::storage::cancel_queued_admission(
                &db,
                &id,
                Some("call finalized before launch"),
                chrono::Utc::now().timestamp(),
            )
            .await
            .map_err(|e| e.to_string())
        })
        .unwrap_or(false)
    } else if held_slot {
        finish_call_lease(orch, &request, "released", None)
    } else {
        false
    };

    let mut process_stopped = false;
    if held_slot {
        // WHY: A one-shot call must stop holding resident memory when it gives its slot back.
        process_stopped = crate::orchestrator::lifecycle::release_and_stop_process(orch, run_id);
        super::private_lane::promote_private_lanes(orch);
    }

    let finalized_prepared = prepared_call_for(orch, &request.request_id);
    promote_call_lane(
        orch,
        &request.resource_lane,
        call_lane_concurrency(finalized_prepared.as_ref()),
    );
    Some(SettledCallAdmission {
        request_id: request.request_id,
        prior_state: request.state,
        closed,
        process_stopped,
    })
}

#[doc(hidden)]
pub fn prepared_call_for(orch: &Orchestrator, request_id: &str) -> Option<PreparedCallRun> {
    run_db({
        let db = orch.db.local.clone();
        let id = request_id.to_string();
        async move {
            cairn_core_base::storage::get_prepared_runtime_call(&db, &id)
                .await
                .map_err(|e| e.to_string())
        }
    })
    .ok()
    .flatten()
    .and_then(|p| decode_prepared_call(&p.prepared_json))
}

#[doc(hidden)]
pub fn promote_call_lane(
    orch: &Orchestrator,
    lane: &str,
    concurrency: Option<crate::backends::CallConcurrency>,
) -> bool {
    if !orch.startup_readiness.is_ready() {
        orch.private_lanes.record(
            cairn_core_base::storage::CALL_ADMISSION_WORKSPACE,
            lane,
            call_lane_budget(orch, concurrency),
            Some(cairn_core_base::storage::LaneShortfall::StartupRecovery),
        );
        return false;
    }
    let Some(mut pass) = orch
        .private_lanes
        .enter_pass(cairn_core_base::storage::CALL_ADMISSION_WORKSPACE, lane)
    else {
        return false;
    };
    let mut leased = false;
    loop {
        while start_next_call(orch, lane, concurrency) {
            leased = true;
        }
        if !pass.again() {
            return leased;
        }
    }
}

fn start_next_call(
    orch: &Orchestrator,
    lane: &str,
    concurrency: Option<crate::backends::CallConcurrency>,
) -> bool {
    loop {
        let Ok(Some(next_lease)) = lease_next_call(orch, lane, concurrency) else {
            return false;
        };
        let Some(next) = prepared_call_for(orch, &next_lease.request_id) else {
            log::warn!(
                "call admission {} has no readable prepared call; failing it rather than holding its slot",
                next_lease.request_id
            );
            finish_call_lease(
                orch,
                &next_lease,
                "failed",
                Some("leased call has no prepared payload"),
            );
            continue;
        };
        if super::private_lane::run_settled(orch, &next.run_id) == Some(true) {
            log::warn!(
                "call admission {}: run {} already settled; cancelling the lease instead of launching it",
                next_lease.request_id,
                &next.run_id[..next.run_id.len().min(8)]
            );
            finish_call_lease(
                orch,
                &next_lease,
                "cancelled",
                Some("run settled before launch"),
            );
            continue;
        }
        spawn_leased_call_start(orch, lane, concurrency, next_lease, next);
        return true;
    }
}

fn spawn_leased_call_start(
    orch: &Orchestrator,
    lane: &str,
    concurrency: Option<crate::backends::CallConcurrency>,
    lease: cairn_core_base::storage::AdmissionRequest,
    prepared: PreparedCallRun,
) {
    let in_flight = orch.private_lanes.start_in_flight();
    let starter = orch.clone();
    let lane = lane.to_string();
    orch.spawn_blocking_detached(move || {
        let orch = starter;
        let run_id = prepared.run_id.clone();
        if let Err(e) = start_leased_call(&orch, lease, prepared) {
            log::error!("admitted call {run_id} failed to start: {e}");
            crate::orchestrator::lifecycle::fail_run(
                &orch,
                &run_id,
                &format!("call admission start failed: {e}"),
            );
        }
        promote_call_lane(&orch, &lane, concurrency);
        drop(in_flight);
    });
}

pub(crate) fn promote_queued_call_lanes(orch: &Orchestrator) {
    let db = orch.db.local.clone();
    let queued = run_db(async move {
        db.query_opt_text(
            "SELECT request_id FROM runtime_admission_requests WHERE workspace_key=?1 AND state='queued' LIMIT 1",
            (cairn_core_base::storage::CALL_ADMISSION_WORKSPACE.to_string(),),
        )
        .await
        .map_err(|error| error.to_string())
    });
    if matches!(queued, Ok(Some(_))) {
        let promoter = orch.clone();
        orch.spawn_blocking_detached(move || promote_call_lanes(&promoter));
    }
}

#[doc(hidden)]
pub fn promote_call_lanes(orch: &Orchestrator) {
    let rows = match run_db({
        let db = orch.db.local.clone();
        async move {
            cairn_core_base::storage::list_unsettled_call_admissions(&db)
                .await
                .map_err(|e| e.to_string())
        }
    }) {
        Ok(rows) => rows,
        Err(error) => {
            log::warn!("call admission could not list queued calls: {error}");
            return;
        }
    };
    let mut lanes: Vec<(String, Option<crate::backends::CallConcurrency>)> = Vec::new();
    for row in rows.iter().filter(|row| row.state == "queued") {
        if lanes.iter().any(|(lane, _)| *lane == row.resource_lane) {
            continue;
        }
        let concurrency = call_lane_concurrency(decode_prepared_call(&row.prepared_json).as_ref());
        lanes.push((row.resource_lane.clone(), concurrency));
    }
    for (lane, concurrency) in lanes {
        promote_call_lane(orch, &lane, concurrency);
    }
}

#[doc(hidden)]
pub fn heal_settled_call_admissions(
    orch: &Orchestrator,
    orphans: Option<&dyn crate::agent_process::orphan::ProcessTable>,
) -> usize {
    let rows = match run_db({
        let db = orch.db.local.clone();
        async move {
            cairn_core_base::storage::list_unsettled_call_admissions(&db)
                .await
                .map_err(|e| e.to_string())
        }
    }) {
        Ok(rows) => rows,
        Err(error) => {
            log::warn!("call admission heal could not list call rows: {error}");
            return 0;
        }
    };
    let settled: Vec<(cairn_core_base::storage::UnsettledCallAdmission, String)> = rows
        .into_iter()
        .filter_map(|row| {
            let evidence = match row.local_run_status.as_deref() {
                Some("starting" | "live") => return None,
                Some(status) => format!("its run is {status}"),
                None => match super::private_lane::run_settled(orch, &row.run_id) {
                    Some(true) => "its run is terminal or gone in its owning database".into(),
                    _ => return None,
                },
            };
            Some((row, evidence))
        })
        .collect();
    if settled.is_empty() {
        return 0;
    }

    let unregistered_holder = |row: &cairn_core_base::storage::UnsettledCallAdmission| {
        row.state != "queued" && orch.process_state.has_process(&row.run_id) == Some(false)
    };
    let listing = orphans
        .filter(|_| settled.iter().any(|(row, _)| unregistered_holder(row)))
        .map(|table| table.list());

    let mut healed = 0;
    for (row, evidence) in settled {
        let run = &row.run_id[..row.run_id.len().min(8)];
        // WHY: Stop orphan processes before release triggers promotion, so the next lease measures the reclaimed memory.
        let mut orphan_outcome = None;
        if let (Some(table), Some(entries)) = (orphans, listing.as_ref()) {
            if unregistered_holder(&row) {
                if let Some(prepared) = decode_prepared_call(&row.prepared_json) {
                    let matches = crate::agent_process::orphan::orphans_naming_sessions(
                        entries,
                        std::slice::from_ref(&prepared.session_id),
                        std::process::id(),
                    );
                    let (stopped, survived): (Vec<u32>, Vec<u32>) = matches
                        .iter()
                        .map(|(pid, _)| *pid)
                        .partition(|pid| table.stop(*pid));
                    orphan_outcome = Some(match (stopped.is_empty(), survived.is_empty()) {
                        (true, true) => format!("no process names session {}", prepared.session_id),
                        (_, true) => format!("stopped orphan pid(s) {stopped:?}"),
                        _ => format!(
                            "stopped orphan pid(s) {stopped:?}, could NOT confirm {survived:?} stopped"
                        ),
                    });
                }
            }
        }
        let Some(settlement) = settle_call_admission(orch, &row.run_id) else {
            continue;
        };
        let process = if settlement.process_stopped {
            "stopped its registered process".to_string()
        } else if let Some(outcome) = orphan_outcome {
            outcome
        } else if settlement.prior_state == "queued" {
            "it never launched a process".to_string()
        } else {
            "no registered process".to_string()
        };
        log::warn!(
            "call admission heal: run {run} row {} was {} but {evidence}; {} the row; {process}",
            settlement.request_id,
            settlement.prior_state,
            if settlement.closed {
                "closed"
            } else {
                "could not close"
            },
        );
        if settlement.closed {
            healed += 1;
        }
    }
    healed
}

// WHY: Heal before requeueing: a requeue erases the active-row evidence that a process needs stopping.
#[doc(hidden)]
pub async fn fail_orphaned_calls_on_startup(
    orch: &Orchestrator,
    orphans: std::sync::Arc<dyn crate::agent_process::orphan::ProcessTable>,
) {
    let healer = orch.clone();
    if let Err(error) = tokio::task::spawn_blocking(move || {
        heal_settled_call_admissions(&healer, Some(orphans.as_ref()));
    })
    .await
    {
        log::warn!("startup call recovery: heal worker failed: {error}");
    }
    if let Err(error) = cairn_core_base::storage::requeue_orphaned_admissions(
        &orch.db.local,
        cairn_core_base::storage::CALL_ADMISSION_WORKSPACE,
        Some(&call_lease_owner(orch)),
        chrono::Utc::now().timestamp(),
    )
    .await
    {
        log::warn!("startup call recovery: failed to reclaim orphaned leases: {error}");
    }
    if let Err(error) = cairn_core_base::storage::reap_expired_admissions(
        &orch.db.local,
        chrono::Utc::now().timestamp(),
    )
    .await
    {
        log::warn!("startup call recovery: failed to reap expired leases: {error}");
    }
    let promoter = orch.clone();
    if let Err(error) = tokio::task::spawn_blocking(move || promote_call_lanes(&promoter)).await {
        log::warn!("startup call recovery: promotion worker failed: {error}");
    }
    let run_ids = match crate::workflow_journal::list_undelivered_call_run_ids(&orch.db.local).await
    {
        Ok(ids) => ids,
        Err(e) => {
            log::warn!("startup call recovery: failed to list undelivered calls: {e}");
            return;
        }
    };

    let mut failed = 0usize;
    for run_id in run_ids {
        let launch_key = cairn_core_base::storage::call_launch_key(&run_id);
        if let Ok(Some(request)) = cairn_core_base::storage::get_admission_request_by_launch_key(
            &orch.db.local,
            cairn_core_base::storage::CALL_ADMISSION_WORKSPACE,
            &launch_key,
        )
        .await
        {
            if matches!(
                request.state.as_str(),
                "queued" | "leased" | "starting" | "active"
            ) {
                continue;
            }
        }
        let owning = cairn_core_base::routing::owning_db_for_run(&orch.db, &run_id)
            .await
            .unwrap_or_else(|_| orch.db.local.clone());
        let status = orphaned_call_run_status(owning, run_id.clone()).await;
        if status.is_some() {
            crate::orchestrator::lifecycle::finalize_run(
                orch,
                &run_id,
                crate::models::RunStatus::Crashed,
            );
            failed += 1;
        }
    }
    if failed > 0 {
        log::info!("Failed {failed} orphaned in-flight call run(s) on startup");
    }
}

async fn orphaned_call_run_status(db: Arc<LocalDb>, run_id: String) -> Option<String> {
    db.read(|conn| {
        let run_id = run_id.clone();
        Box::pin(async move {
            let mut rows = conn
                .query("SELECT status FROM runs WHERE id = ?1", (run_id.as_str(),))
                .await?;
            Ok(rows.next().await?.and_then(|r| r.text(0).ok()))
        })
    })
    .await
    .ok()
    .flatten()
}

pub fn restart_call(orch: &Orchestrator, call_job_id: &str) -> Result<(), String> {
    let owning = run_db({
        let dbs = orch.db.clone();
        let call_job_id = call_job_id.to_string();
        async move {
            cairn_core_base::routing::owning_db_for_job(&dbs, &call_job_id)
                .await
                .map_err(|e| e.to_string())
        }
    })?;

    let job = run_db(load_job(
        owning.clone(),
        call_job_id.to_string(),
        "Call job not found",
    ))?;

    if !job_parent_is_workflow(orch, call_job_id)? {
        return Err(format!(
            "Job {call_job_id} is not a workflow child call; refusing restart_call"
        ));
    }

    let Some((old_run_id, label, phase)) =
        run_db(latest_run_row(owning.clone(), call_job_id.to_string()))?
    else {
        return Err(format!("Call job {call_job_id} has no run to restart"));
    };

    let private = orch.db.local.clone();
    let Some(link) = run_db({
        let private = private.clone();
        let old_run_id = old_run_id.clone();
        async move { crate::workflow_journal::load_call_link(&private, &old_run_id).await }
    })?
    else {
        return Err(format!(
            "Call {call_job_id} is already delivered (no pending journal link); refusing restart"
        ));
    };

    let prompt = run_db(seed_user_prompt(owning.clone(), old_run_id.clone()))?
        .ok_or_else(|| format!("Call {call_job_id} has no seed prompt to restart"))?;
    let contract_json = run_db(job_output_contract(owning.clone(), call_job_id.to_string()))?
        .ok_or_else(|| format!("Call job {call_job_id} has no output contract"))?;
    let output_contract: crate::models::DelegatedOutputContract =
        serde_json::from_str(&contract_json)
            .map_err(|e| format!("Failed to parse call output contract: {e}"))?;

    let has_artifact = run_db({
        let owning = owning.clone();
        let call_job_id = call_job_id.to_string();
        let artifact_name = output_contract.artifact_name();
        async move {
            owning
                .query_opt_text(
                    "SELECT id FROM artifacts WHERE job_id = ?1 AND output_name = ?2 LIMIT 1",
                    (call_job_id, artifact_name),
                )
                .await
                .map_err(|e| e.to_string())
        }
    })?
    .is_some();
    if has_artifact {
        log::info!(
            "restart_call: call {call_job_id} already wrote its return artifact; delivering it \
             instead of re-running (finalizing run {old_run_id})"
        );
        crate::orchestrator::lifecycle::finalize_run(
            orch,
            &old_run_id,
            crate::models::RunStatus::Exited,
        );
        return Ok(());
    }

    let mut agent_config = load_agent_config(orch, &job)?
        .ok_or_else(|| format!("Could not reconstruct agent config for call {call_job_id}"))?;
    let selected_model = job.model.as_deref().map(Model::new);
    // WHY: Older calls store only the model; rebuild the provider selection so OpenRouter reroutes survive restart.
    if agent_config.selection.is_none() {
        agent_config.selection = reconstructed_call_selection(job.model.as_deref());
    }

    let run_id = ids::mint_child(call_job_id);
    let session_id = ids::mint_session_id().into_string();

    let now = chrono::Utc::now().timestamp() as i32;

    run_db(insert_restart_run_rows(
        owning.clone(),
        call_job_id.to_string(),
        run_id.clone(),
        session_id.clone(),
        job.issue_id.clone(),
        job.project_id.clone(),
        label.clone(),
        phase.clone(),
        now,
    ))?;
    let _ = orch.services.emitter.emit(
        "db-change",
        crate::notify::run_db_change_ids(
            "insert",
            &run_id,
            Some(call_job_id),
            job.issue_id.as_deref(),
            Some(&job.project_id),
        ),
    );
    store_launch_event(orch, &run_id, &session_id, &prompt, now)?;

    // WHY: Move the journal link before terminating the old run, or its finalizer would deliver the old attempt.
    run_db({
        let private = private.clone();
        let old_run_id = old_run_id.clone();
        let run_id = run_id.clone();
        let link = link.clone();
        async move {
            crate::workflow_journal::delete_call_link(&private, &old_run_id).await?;
            crate::workflow_journal::store_call_link(&private, &run_id, &link).await
        }
    })?;

    let output_schema = crate::models::OutputSchemaInfo {
        schema: output_contract.schema_type.clone(),
        artifact_name: Some(output_contract.artifact_name()),
        confirm_policy: crate::models::ConfirmPolicy::default(),
        tool_name: output_contract.tool_name.clone(),
        description: output_contract.description.clone(),
    };
    let prepared = PreparedCallRun {
        job_id: call_job_id.to_string(),
        run_id: run_id.clone(),
        session_id,
        agent_config,
        selected_model,
        prompt,
        output_schema,
        execution_id: job.execution_id.clone(),
    };
    // WHY: The parked await follows the latest run; killing first could deliver the old attempt's failure.
    start_call_run(orch, &prepared)?;

    if let Err(e) = crate::orchestrator::lifecycle::kill_session_with_reason(
        orch,
        &old_run_id,
        "user_stop",
        crate::orchestrator::lifecycle::TerminalPolicy::Keep,
    ) {
        log::warn!("restart_call: failed to kill prior run {old_run_id}: {e}");
    }

    Ok(())
}

#[doc(hidden)]
pub fn reconstructed_call_selection(
    job_model: Option<&str>,
) -> Option<crate::models::ModelSelection> {
    job_model.map(|model| {
        let backend = crate::backends::backend_for_model(model).unwrap_or("claude");
        crate::models::ModelSelection::new(backend, Model::new(model))
    })
}

fn job_parent_is_workflow(orch: &Orchestrator, call_job_id: &str) -> Result<bool, String> {
    let dbs = orch.db.clone();
    let call_job_id = call_job_id.to_string();
    let aid = run_db(async move {
        let owning = cairn_core_base::routing::owning_db_for_job(&dbs, &call_job_id)
            .await
            .map_err(|e| e.to_string())?;
        owning
            .read(|conn| {
                let call_job_id = call_job_id.clone();
                Box::pin(async move {
                    let mut rows = conn
                        .query(
                            "SELECT parent.agent_config_id FROM jobs j \
                             JOIN jobs parent ON j.parent_job_id = parent.id \
                             WHERE j.id = ?1 LIMIT 1",
                            (call_job_id.as_str(),),
                        )
                        .await?;
                    Ok(rows.next().await?.and_then(|row| row.text(0).ok()))
                })
            })
            .await
            .map_err(|e| e.to_string())
    })?;
    Ok(super::is_workflow_agent_config(aid.as_deref()))
}

async fn latest_run_row(
    db: Arc<LocalDb>,
    job_id: String,
) -> Result<Option<(String, Option<String>, Option<String>)>, String> {
    db.read(|conn| {
        let job_id = job_id.clone();
        Box::pin(async move {
            let mut rows = conn
                .query(
                    // WHY: Timestamps can tie on fast restarts; use the same rowid tie-break as the wait path.
                    "SELECT id, label, phase FROM runs \
                     WHERE job_id = ?1 ORDER BY created_at DESC, rowid DESC LIMIT 1",
                    (job_id.as_str(),),
                )
                .await?;
            match rows.next().await? {
                Some(row) => Ok(Some((row.text(0)?, row.opt_text(1)?, row.opt_text(2)?))),
                None => Ok(None),
            }
        })
    })
    .await
    .map_err(|e| e.to_string())
}

#[doc(hidden)]
pub async fn seed_user_prompt(db: Arc<LocalDb>, run_id: String) -> Result<Option<String>, String> {
    db.read(|conn| {
        let run_id = run_id.clone();
        Box::pin(async move {
            let mut rows = conn
                .query(
                    // WHY: Older calls seeded plain user events; restart refuses a call without a seed.
                    // Compare the bound launch type separately; a parameter inside the IN list does not reliably match here.
                    "SELECT data FROM events \
                     WHERE run_id = ?1 AND (event_type = 'user' OR event_type = ?2) \
                     ORDER BY sequence ASC, rowid ASC LIMIT 1",
                    (run_id.as_str(), crate::transcripts::LAUNCH_EVENT_TYPE),
                )
                .await?;
            let Some(row) = rows.next().await? else {
                return Ok(None);
            };
            let data = row.text(0)?;
            let content = serde_json::from_str::<serde_json::Value>(&data)
                .ok()
                .and_then(|value| {
                    value
                        .get("content")
                        .and_then(|c| c.as_str())
                        .map(str::to_string)
                });
            Ok(content)
        })
    })
    .await
    .map_err(|e| e.to_string())
}

async fn job_output_contract(db: Arc<LocalDb>, job_id: String) -> Result<Option<String>, String> {
    db.read(|conn| {
        let job_id = job_id.clone();
        Box::pin(async move {
            let mut rows = conn
                .query(
                    "SELECT output_contract FROM jobs WHERE id = ?1 LIMIT 1",
                    (job_id.as_str(),),
                )
                .await?;
            match rows.next().await? {
                Some(row) => Ok(row.opt_text(0)?),
                None => Ok(None),
            }
        })
    })
    .await
    .map_err(|e| e.to_string())
}

#[allow(clippy::too_many_arguments)]
async fn insert_restart_run_rows(
    db: Arc<LocalDb>,
    job_id: String,
    run_id: String,
    session_id: String,
    issue_id: Option<String>,
    project_id: String,
    label: Option<String>,
    phase: Option<String>,
    now: i32,
) -> Result<(), String> {
    let noted_job = job_id.clone();
    db.write(move |conn| {
        let job_id = job_id.clone();
        let run_id = run_id.clone();
        let session_id = session_id.clone();
        let issue_id = issue_id.clone();
        let project_id = project_id.clone();
        let label = label.clone();
        let phase = phase.clone();
        Box::pin(async move {
            insert_session_conn(conn, &session_id, Some(job_id.as_str()), None, "claude", now)
                .await?;
            conn.execute(
                "INSERT INTO runs(
                    id, issue_id, project_id, job_id, chat_id, status, session_id,
                    error_message, started_at, exited_at, created_at, updated_at,
                    exit_reason, start_mode, label, phase
                )
                VALUES (?1, ?2, ?3, ?4, NULL, 'starting', ?5, NULL, ?6, NULL, ?6, ?6, NULL, 'fresh', ?7, ?8)",
                params![
                    run_id.as_str(),
                    issue_id.as_deref(),
                    Some(project_id.as_str()),
                    Some(job_id.as_str()),
                    Some(session_id.as_str()),
                    now,
                    label.as_deref(),
                    phase.as_deref(),
                ],
            )
            .await?;
            conn.execute(
                "UPDATE jobs SET current_session_id = ?1, updated_at = ?2 WHERE id = ?3",
                params![session_id.as_str(), now, job_id.as_str()],
            )
            .await?;
            Ok(())
        })
    })
    .await
    .map_err(|e| e.to_string())?;
    crate::execution::resolution_cleanups::note_acquisition_logged(&db, &noted_job).await;
    Ok(())
}
