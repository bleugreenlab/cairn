use super::*;
use crate::models::{ConfirmPolicy, OutputSchemaInfo};

// WHY: Persist the delegation packet before spawning; a fast exit can otherwise finalize before its parent can be resumed.
pub(crate) fn prepare_call_run(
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

pub(crate) fn start_call_run(
    orch: &Orchestrator,
    prepared: &PreparedCallRun,
) -> Result<(), String> {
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

fn call_lease_owner(orch: &Orchestrator) -> String {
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

fn call_lane_concurrency(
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

fn lease_next_call(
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

fn start_leased_call(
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

fn admission_backend_name(prepared: &PreparedCallRun) -> Option<String> {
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
        return orch.select_for_agent(project_id, Some(&allotment), &agent.models, subject);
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
    let record = orch.select_for_agent(project_id, Some(&routed), &agent.models, subject)?;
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
        cairn_models::interface::session::InputAuthor::Operator,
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

fn prepared_call_for(orch: &Orchestrator, request_id: &str) -> Option<PreparedCallRun> {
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

fn promote_call_lane(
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

pub(crate) fn promote_call_lanes(orch: &Orchestrator) {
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

pub(crate) fn heal_settled_call_admissions(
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
pub(crate) async fn fail_orphaned_calls_on_startup(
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

fn reconstructed_call_selection(job_model: Option<&str>) -> Option<crate::models::ModelSelection> {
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

async fn seed_user_prompt(db: Arc<LocalDb>, run_id: String) -> Result<Option<String>, String> {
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

#[cfg(test)]
mod admission_backend_tests_support {
    use super::*;
    use crate::models::{AgentConfig, ConfirmPolicy, OutputSchema, OutputSchemaInfo};

    pub(super) fn prepared_for(run_id: &str) -> PreparedCallRun {
        PreparedCallRun {
            job_id: "j".into(),
            run_id: run_id.into(),
            session_id: "s".into(),
            agent_config: AgentConfig {
                id: "Explore".into(),
                classification: cairn_domain::AgentClassification::Core,
                read_only: false,
                name: "Explore".into(),
                description: String::new(),
                prompt: String::new(),
                models: Vec::new(),
                workspace_id: None,
                project_id: None,
                created_at: 0,
                updated_at: 0,
                skills: None,
                fence: None,
                icon: None,
                selection: None,
                extras: None,
            },
            selected_model: Some(Model::new("sonnet")),
            prompt: "do the thing".into(),
            output_schema: OutputSchemaInfo {
                schema: OutputSchema::Preset("return".into()),
                artifact_name: Some("return".into()),
                confirm_policy: ConfirmPolicy::default(),
                tool_name: None,
                description: None,
            },
            execution_id: None,
        }
    }
}

#[cfg(test)]
mod admission_backend_tests {
    use super::*;
    use crate::models::{
        AgentConfig, ConfirmPolicy, Model, ModelSelection, OutputSchema, OutputSchemaInfo,
    };

    fn prepared(selection: Option<ModelSelection>, model: Option<&str>) -> PreparedCallRun {
        PreparedCallRun {
            job_id: "j".into(),
            run_id: "r".into(),
            session_id: "s".into(),
            agent_config: AgentConfig {
                id: "Explore".into(),
                classification: cairn_domain::AgentClassification::Core,
                read_only: false,
                name: "Explore".into(),
                description: String::new(),
                prompt: String::new(),
                models: Vec::new(),
                workspace_id: None,
                project_id: None,
                created_at: 0,
                updated_at: 0,
                skills: None,
                fence: None,
                icon: None,
                selection,
                extras: None,
            },
            selected_model: model.map(Model::new),
            prompt: String::new(),
            output_schema: OutputSchemaInfo {
                schema: OutputSchema::Preset("return".into()),
                artifact_name: Some("return".into()),
                confirm_policy: ConfirmPolicy::default(),
                tool_name: None,
                description: None,
            },
            execution_id: None,
        }
    }

    #[test]
    fn selection_backend_wins_over_model_derivation() {
        for (backend, model) in [("openrouter", "gpt-5"), ("agy", "gemini-4-neon")] {
            let p = prepared(
                Some(ModelSelection::new(backend, Model::new(model))),
                Some(model),
            );
            assert_eq!(admission_backend_name(&p).as_deref(), Some(backend));
        }
    }

    #[test]
    fn model_derivation_answers_a_bare_config() {
        let p = prepared(None, Some("gpt-5"));
        assert_eq!(admission_backend_name(&p).as_deref(), Some("codex"));
    }

    #[test]
    fn claude_model_keys_claude() {
        let p = prepared(None, Some("sonnet"));
        assert_eq!(admission_backend_name(&p).as_deref(), Some("claude"));
    }
}

#[cfg(test)]
mod route_calls_tests {
    use super::*;

    #[test]
    fn reconstructed_call_selection_preserves_openrouter_reroute() {
        let s = reconstructed_call_selection(Some("~anthropic/claude-sonnet-latest")).unwrap();
        assert_eq!(s.backend, "openrouter");
        assert_eq!(s.model.as_str(), "~anthropic/claude-sonnet-latest");
        assert_eq!(
            reconstructed_call_selection(Some("openrouter/auto"))
                .unwrap()
                .backend,
            "openrouter"
        );
    }

    #[test]
    fn reconstructed_call_selection_native_models() {
        assert_eq!(
            reconstructed_call_selection(Some("opus")).unwrap().backend,
            "claude"
        );
        assert!(reconstructed_call_selection(None).is_none());
    }
}

#[cfg(test)]
mod restart_call_tests {
    use super::*;
    use crate::orchestrator::OrchestratorBuilder;
    use cairn_core_base::db::DbState;
    use cairn_core_base::services::testing::TestServicesBuilder;
    use cairn_core_base::storage::SearchIndex;
    use std::sync::Arc;

    async fn orch_with_db_and_probe(
        system: Option<crate::agent_process::memory::SystemMemory>,
    ) -> Orchestrator {
        let local = Arc::new(
            LocalDb::open_migrated_for_test(
                tempfile::tempdir().unwrap().keep().join("calls-probe.db"),
            )
            .await
            .unwrap(),
        );
        let search =
            Arc::new(SearchIndex::open_or_create(tempfile::tempdir().unwrap().keep()).unwrap());
        OrchestratorBuilder::new(
            Arc::new(DbState::new(local, search)),
            Arc::new(TestServicesBuilder::new().build()),
            tempfile::tempdir().unwrap().keep(),
            crate::surface_testing::surface_ports(),
        )
        .host_memory(Arc::new(
            crate::agent_process::memory::StubMemoryProbe::new(system),
        ))
        .provider_test_keys()
        .build()
    }

    async fn orch_with_db() -> (Orchestrator, Arc<LocalDb>) {
        let local = Arc::new(
            LocalDb::open_migrated_for_test(
                tempfile::tempdir().unwrap().keep().join("restart-call.db"),
            )
            .await
            .unwrap(),
        );
        let search =
            Arc::new(SearchIndex::open_or_create(tempfile::tempdir().unwrap().keep()).unwrap());
        let db = Arc::new(DbState::new(local.clone(), search));
        let orch = OrchestratorBuilder::new(
            db,
            Arc::new(TestServicesBuilder::new().build()),
            tempfile::tempdir().unwrap().keep(),
            crate::surface_testing::surface_ports(),
        )
        .provider_test_keys()
        .build();
        (orch, local)
    }

    async fn seed_call(db: &LocalDb, parent_agent: &str) {
        for sql in [
            "INSERT INTO workspaces (id, name, created_at, updated_at) VALUES ('w','W',1,1)".to_string(),
            "INSERT INTO projects (id, workspace_id, name, key, repo_path, created_at, updated_at) VALUES ('p','w','P','prj','/tmp/p',1,1)".to_string(),
            "INSERT INTO issues (id, project_id, number, title, status, created_at, updated_at) VALUES ('i','p',3,'T','active',1,1)".to_string(),
            format!("INSERT INTO jobs (id, project_id, issue_id, status, agent_config_id, uri_segment, node_name, created_at, updated_at) VALUES ('j-wf','p','i','running','{parent_agent}','wf','Flow',1,1)"),
            "INSERT INTO jobs (id, project_id, issue_id, parent_job_id, status, agent_config_id, output_contract, uri_segment, node_name, created_at, updated_at) VALUES ('j-call','p','i','j-wf','running','Explore','{\"schemaType\":\"return\"}','call','Explore',1,1)".to_string(),
            "INSERT INTO sessions (id, job_id, created_at, updated_at) VALUES ('sess','j-call',1,1)".to_string(),
            "INSERT INTO runs (id, job_id, issue_id, project_id, status, created_at, updated_at) VALUES ('call-run','j-call','i','p','live',1,1)".to_string(),
        ] {
            db.execute(&sql, ()).await.unwrap();
        }
    }

    async fn seed_launch_event(db: &LocalDb, event_type: &str, content: &str) {
        let data = serde_json::to_string(&crate::agent_process::stream::TranscriptEvent {
            event_type: event_type.to_string(),
            session_id: Some("sess".to_string()),
            parent_tool_use_id: None,
            content: Some(content.to_string()),
            thinking: None,
            tool_name: None,
            tool_input: None,
            tool_uses: None,
            tool_use_id: None,
            tool_result: None,
            is_error: false,
            thinking_ms: None,
            queued_message_id: None,
            raw: None,
        })
        .unwrap();
        db.execute(
            "INSERT INTO events(id, run_id, session_id, sequence, timestamp, event_type, data, created_at)
             VALUES('ev-launch','call-run','sess',0,1,?1,?2,1)",
            (event_type, data.as_str()),
        )
        .await
        .unwrap();
    }

    #[tokio::test]
    async fn a_call_restart_recovers_its_launch_prompt_under_either_type() {
        for event_type in ["user", crate::transcripts::LAUNCH_EVENT_TYPE] {
            let (_orch, db) = orch_with_db().await;
            seed_call(&db, "workflow").await;
            seed_launch_event(&db, event_type, "Explore the parser and report back").await;

            let recovered = seed_user_prompt(db.clone(), "call-run".to_string())
                .await
                .unwrap();

            assert_eq!(
                recovered.as_deref(),
                Some("Explore the parser and report back"),
                "a call stored as `{event_type}` must stay restartable"
            );
        }
    }

    #[tokio::test]
    async fn delivered_call_restart_is_rejected() {
        let (orch, db) = orch_with_db().await;
        seed_call(&db, "workflow").await;
        restart_call(&orch, "j-call").expect_err("delivered call must be rejected");
    }

    #[tokio::test]
    async fn non_workflow_call_restart_is_rejected() {
        let (orch, db) = orch_with_db().await;
        seed_call(&db, "Build").await;
        restart_call(&orch, "j-call").expect_err("non-workflow call must be rejected");
    }

    async fn run_status_now(db: &LocalDb, run_id: &str) -> Option<String> {
        let run_id = run_id.to_string();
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

    #[tokio::test]
    async fn startup_fails_an_orphaned_undelivered_call() {
        use crate::workflow_journal::{self, CallLink, JournalStatus};
        let (orch, db) = orch_with_db().await;
        seed_call(&db, "workflow").await;
        db.execute(
            "UPDATE runs SET status = 'starting' WHERE id = 'call-run'",
            (),
        )
        .await
        .unwrap();
        workflow_journal::store_call_link(
            &db,
            "call-run",
            &CallLink {
                workflow_run_id: "wf-run".into(),
                ordinal: 0,
                prompt_hash: workflow_journal::hash_prompt("do the thing"),
            },
        )
        .await
        .unwrap();

        crate::runs::queries::reconcile_stale_runs(
            &orch,
            orch.services.emitter.as_ref(),
            1_000_000,
            &crate::agent_process::orphan::RecordingProcessTable::default(),
        );
        fail_orphaned_calls_on_startup(
            &orch,
            std::sync::Arc::new(crate::agent_process::orphan::RecordingProcessTable::default()),
        )
        .await;

        assert_eq!(
            run_status_now(&db, "call-run").await.as_deref(),
            Some("crashed")
        );
        assert!(workflow_journal::load_call_link(&db, "call-run")
            .await
            .unwrap()
            .is_none());
        let entry = workflow_journal::get_entry(&db, "wf-run", 0)
            .await
            .unwrap()
            .expect("the crashed call must journal a failure");
        assert_eq!(entry.status, JournalStatus::Failure);
    }

    #[tokio::test]
    async fn startup_leaves_calls_without_a_link_untouched() {
        let (orch, db) = orch_with_db().await;
        seed_call(&db, "workflow").await;
        db.execute(
            "UPDATE runs SET status = 'starting' WHERE id = 'call-run'",
            (),
        )
        .await
        .unwrap();

        fail_orphaned_calls_on_startup(
            &orch,
            std::sync::Arc::new(crate::agent_process::orphan::RecordingProcessTable::default()),
        )
        .await;

        assert_eq!(
            run_status_now(&db, "call-run").await.as_deref(),
            Some("starting")
        );
    }

    async fn seed_call_project(db: &LocalDb) {
        db.execute_script(
            "INSERT INTO workspaces (id, name, created_at, updated_at) VALUES ('w','W',1,1);
             INSERT INTO projects (id, workspace_id, name, key, repo_path, created_at, updated_at) VALUES ('p','w','P','prj','/tmp/p',1,1);
             INSERT INTO issues (id, project_id, number, title, status, created_at, updated_at) VALUES ('i','p',3,'T','active',1,1);
             INSERT INTO jobs (id, project_id, issue_id, status, agent_config_id, uri_segment, node_name, created_at, updated_at) VALUES ('j-wf','p','i','running','workflow','wf','Flow',1,1);",
        )
        .await
        .unwrap();
    }

    fn prepared_call_json(run_id: &str, session_id: &str) -> String {
        let mut prepared = super::admission_backend_tests_support::prepared_for(run_id);
        prepared.session_id = session_id.to_string();
        prepared.job_id = format!("j-{run_id}");
        serde_json::to_string(&prepared).unwrap()
    }

    async fn seed_call_admission(
        db: &LocalDb,
        run: &str,
        run_status: &str,
        state: &str,
        owner: Option<&str>,
        seq: i64,
    ) {
        let owner = owner.map_or("NULL".to_string(), |owner| format!("'{owner}'"));
        db.execute_script(format!(
            "INSERT INTO jobs (id, project_id, issue_id, parent_job_id, status, agent_config_id, output_contract, uri_segment, node_name, created_at, updated_at) VALUES ('j-{run}','p','i','j-wf','running','Explore','{{\"schemaType\":\"return\"}}','{run}','Explore',1,1);
             INSERT INTO sessions (id, job_id, created_at, updated_at) VALUES ('s-{run}','j-{run}',1,1);
             INSERT INTO runs (id, job_id, issue_id, project_id, session_id, status, start_mode, created_at, updated_at) VALUES ('{run}','j-{run}','i','p','s-{run}','{run_status}','fresh',1,1);
             INSERT INTO runtime_admission_requests(request_id,workspace_key,resource_lane,launch_key,claim_json,priority,enqueue_seq,state,lease_owner,lease_generation,lease_expires_at,created_at,updated_at)
               VALUES('call-admission:{run}','local-runtime','claude-cli','call:{run}','{{\"residentProcessUnits\":1,\"logicalStreamUnits\":1}}',0,{seq},'{state}',{owner},1,9999999999,1,1);"
        ))
        .await
        .unwrap();
        db.execute(
            "INSERT INTO prepared_runtime_calls(request_id,run_id,prepared_json,created_at) VALUES(?1,?2,?3,1)",
            (
                format!("call-admission:{run}"),
                run.to_string(),
                prepared_call_json(run, &format!("s-{run}")),
            ),
        )
        .await
        .unwrap();
    }

    async fn admission_state(db: &LocalDb, run: &str) -> String {
        cairn_core_base::storage::get_admission_request(db, &format!("call-admission:{run}"))
            .await
            .unwrap()
            .unwrap()
            .state
    }

    fn register_call_process(orch: &Orchestrator, run: &str) {
        use crate::agent_process::process::RunHandle;
        orch.process_state.processes.lock().unwrap().register(
            run.to_string(),
            RunHandle::test_handle(Some(&format!("s-{run}")), Some(&format!("j-{run}"))),
        );
    }

    #[tokio::test]
    async fn a_waiting_call_row_is_cover_and_an_active_one_without_a_process_is_reaped_and_released(
    ) {
        let (orch, db) = orch_with_db().await;
        seed_call_project(&db).await;
        seed_call_admission(&db, "call-queued", "starting", "queued", None, 1).await;
        seed_call_admission(
            &db,
            "call-leased",
            "starting",
            "leased",
            Some("local-call-promoter"),
            2,
        )
        .await;
        seed_call_admission(
            &db,
            "call-starting",
            "starting",
            "starting",
            Some("local-call-promoter"),
            3,
        )
        .await;
        seed_call_admission(
            &db,
            "call-active",
            "live",
            "active",
            Some("local-call-promoter"),
            4,
        )
        .await;
        // WHY: Isolate this lane so closing its lease cannot spawn a real CLI from the test.
        db.execute(
            "UPDATE runtime_admission_requests SET resource_lane='isolated' WHERE request_id='call-admission:call-active'",
            (),
        )
        .await
        .unwrap();

        assert_eq!(crate::runs::reap::reap_stale_runs(&orch), 1);
        for run in ["call-queued", "call-leased", "call-starting"] {
            assert_eq!(
                run_status_now(&db, run).await.as_deref(),
                Some("starting"),
                "{run} is mid-launch and must not be crashed"
            );
        }
        assert_eq!(
            run_status_now(&db, "call-active").await.as_deref(),
            Some("crashed")
        );
        assert_eq!(admission_state(&db, "call-active").await, "released");
        assert_eq!(admission_state(&db, "call-queued").await, "queued");
    }

    #[tokio::test]
    async fn finalizing_an_already_crashed_call_still_releases_its_row_and_stops_its_process() {
        let (orch, db) = orch_with_db().await;
        seed_call_project(&db).await;
        seed_call_admission(
            &db,
            "call-run",
            "crashed",
            "active",
            Some("local-call-promoter"),
            1,
        )
        .await;
        register_call_process(&orch, "call-run");

        crate::orchestrator::lifecycle::finalize_run(
            &orch,
            "call-run",
            crate::models::RunStatus::Exited,
        );

        assert_eq!(admission_state(&db, "call-run").await, "released");
        assert_eq!(orch.process_state.has_process("call-run"), Some(false));
        assert_eq!(
            run_status_now(&db, "call-run").await.as_deref(),
            Some("crashed"),
            "the settled outcome stands"
        );
    }

    #[tokio::test]
    async fn settling_a_stale_run_cancels_its_queued_call_row() {
        let (_orch, db) = orch_with_db().await;
        seed_call_project(&db).await;
        seed_call_admission(&db, "call-run", "starting", "queued", None, 1).await;

        let settled = db
            .write(|conn| {
                Box::pin(async move {
                    crate::runs::queries::settle_stale_run(
                        conn,
                        "call-run",
                        "crash",
                        crate::runs::queries::StaleRunSettlement::Reaped,
                        5,
                    )
                    .await
                })
            })
            .await
            .unwrap();

        assert!(settled.is_some());
        assert_eq!(admission_state(&db, "call-run").await, "cancelled");
    }

    #[tokio::test]
    async fn boot_recovery_heals_call_rows_whose_runs_are_over_and_stops_their_processes() {
        use crate::agent_process::orphan::RecordingProcessTable;
        let (orch, db) = orch_with_db().await;
        seed_call_project(&db).await;
        let this_boot = call_lease_owner(&orch);
        seed_call_admission(&db, "dead-queued", "crashed", "queued", None, 1).await;
        seed_call_admission(
            &db,
            "dead-warm",
            "crashed",
            "active",
            Some("local-call-promoter"),
            2,
        )
        .await;
        seed_call_admission(
            &db,
            "dead-orphan",
            "crashed",
            "active",
            Some("local-call-promoter"),
            3,
        )
        .await;
        seed_call_admission(
            &db,
            "live-this-boot",
            "starting",
            "leased",
            Some(&this_boot),
            4,
        )
        .await;
        register_call_process(&orch, "dead-warm");
        let table = std::sync::Arc::new(RecordingProcessTable::new(vec![
            (
                4242,
                "claude --print --session-id s-dead-orphan".to_string(),
            ),
            (4343, "claude --print --session-id s-unrelated".to_string()),
        ]));

        fail_orphaned_calls_on_startup(&orch, table.clone()).await;

        assert_eq!(admission_state(&db, "dead-queued").await, "cancelled");
        assert_eq!(admission_state(&db, "dead-warm").await, "released");
        assert_eq!(orch.process_state.has_process("dead-warm"), Some(false));
        assert_eq!(admission_state(&db, "dead-orphan").await, "released");
        assert_eq!(
            table.stopped(),
            vec![4242],
            "only the orphan naming a dead call's session is stopped"
        );
        let live =
            cairn_core_base::storage::get_admission_request(&db, "call-admission:live-this-boot")
                .await
                .unwrap()
                .unwrap();
        assert_eq!(
            (live.state.as_str(), live.lease_owner.as_deref()),
            ("leased", Some(this_boot.as_str())),
            "a lease this boot took is not requeued"
        );
        assert_eq!(
            run_status_now(&db, "live-this-boot").await.as_deref(),
            Some("starting")
        );
    }

    #[tokio::test]
    async fn boot_recovery_after_the_stale_run_sweep_still_fails_an_orphaned_workflow_call() {
        use crate::agent_process::orphan::RecordingProcessTable;
        use crate::workflow_journal::{self, CallLink, JournalStatus};
        for run_status in ["starting", "live"] {
            let (orch, db) = orch_with_db().await;
            seed_call_project(&db).await;
            seed_call_admission(
                &db,
                "orphan",
                run_status,
                "active",
                Some("local-call-promoter"),
                1,
            )
            .await;
            db.execute(
                "UPDATE runtime_admission_requests SET resource_lane='isolated' WHERE request_id='call-admission:orphan'",
                (),
            )
            .await
            .unwrap();
            let packet = crate::execution::delegation::create_call_packet(
                crate::execution::delegation::CreateCallPacketInput {
                    parent_job_id: "j-wf",
                    parent_turn_id: None,
                    parent_tool_use_id: None,
                    title: "call",
                    problem_statement: "do the thing",
                    agent_config_id: "Explore",
                    read_only: None,
                    cwd: "/tmp",
                    output_contract:
                        crate::execution::delegation::resolve_delegated_output_contract(None)
                            .unwrap(),
                    result_artifact_job_id: "j-orphan",
                    task_index: Some(0),
                    models: None,
                    background: false,
                },
            );
            db.write(move |conn| {
                let packet = packet.clone();
                Box::pin(async move {
                    conn.execute(
                        "INSERT INTO executions(id,recipe_id,project_id,status,started_at,seq,snapshot) VALUES('e','r','p','running',1,1,'{}')",
                        (),
                    )
                    .await?;
                    conn.execute("UPDATE jobs SET execution_id='e' WHERE id IN ('j-wf','j-orphan')", ())
                        .await?;
                    cairn_workflow::delegated_packets::insert(conn, "e", &packet).await?;
                    Ok(())
                })
            })
            .await
            .unwrap();
            workflow_journal::store_call_link(
                &db,
                "orphan",
                &CallLink {
                    workflow_run_id: "wf-run".into(),
                    ordinal: 0,
                    prompt_hash: workflow_journal::hash_prompt("do the thing"),
                },
            )
            .await
            .unwrap();

            crate::runs::queries::reconcile_stale_runs(
                &orch,
                orch.services.emitter.as_ref(),
                1_000_000,
                &RecordingProcessTable::default(),
            );
            assert_eq!(
                run_status_now(&db, "orphan").await.as_deref(),
                Some("crashed"),
                "the sweep settles a {run_status} run before call recovery sees it"
            );
            fail_orphaned_calls_on_startup(&orch, Arc::new(RecordingProcessTable::default())).await;

            assert_eq!(
                admission_state(&db, "orphan").await,
                "released",
                "a {run_status} call's active row is closed"
            );
            assert!(
                workflow_journal::load_call_link(&db, "orphan")
                    .await
                    .unwrap()
                    .is_none(),
                "a {run_status} call's workflow_call link must not be left dangling"
            );
            let entry = workflow_journal::get_entry(&db, "wf-run", 0)
                .await
                .unwrap()
                .unwrap_or_else(|| panic!("a {run_status} call must journal a failure"));
            assert_eq!(entry.status, JournalStatus::Failure);
            assert_eq!(
                job_status_now(&db, "j-orphan").await.as_deref(),
                Some("failed"),
                "a {run_status} call's job ends terminal"
            );

            fail_orphaned_calls_on_startup(&orch, Arc::new(RecordingProcessTable::default())).await;
            assert!(workflow_journal::list_undelivered_call_run_ids(&db)
                .await
                .unwrap()
                .is_empty());
            assert_eq!(
                workflow_journal::get_entry(&db, "wf-run", 0)
                    .await
                    .unwrap()
                    .map(|entry| entry.status),
                Some(JournalStatus::Failure)
            );
            assert_eq!(
                job_status_now(&db, "j-orphan").await.as_deref(),
                Some("failed")
            );
        }
    }

    async fn job_status_now(db: &LocalDb, job_id: &str) -> Option<String> {
        let job_id = job_id.to_string();
        db.read(|conn| {
            let job_id = job_id.clone();
            Box::pin(async move {
                let mut rows = conn
                    .query("SELECT status FROM jobs WHERE id = ?1", (job_id.as_str(),))
                    .await?;
                Ok(rows.next().await?.and_then(|r| r.text(0).ok()))
            })
        })
        .await
        .ok()
        .flatten()
    }

    #[tokio::test]
    async fn a_requeued_live_call_fails_without_sending_and_a_starting_call_sends_once() {
        let orch = orch_with_db_and_probe(Some(crate::agent_process::memory::SystemMemory {
            total: 16 << 30,
            available: 16 << 30,
        }))
        .await;
        let db = orch.db.local.clone();
        let (prompts, starts, _backend) =
            crate::runs::queries::restart_resume_tests::install_recording_backend(&orch);
        seed_call_project(&db).await;
        seed_call_admission(&db, "interrupted", "live", "queued", None, 1).await;
        seed_call_admission(&db, "fresh", "starting", "queued", None, 2).await;

        let lease = lease_next_call(&orch, "claude-cli", None)
            .unwrap()
            .expect("the interrupted call must be leased first");
        assert_eq!(lease.request_id, "call-admission:interrupted");
        let prepared = prepared_call_for(&orch, &lease.request_id).unwrap();
        let started = start_leased_call(&orch, lease, prepared);
        assert!(
            starts
                .lock()
                .unwrap()
                .iter()
                .all(|start| start.session_id() != "s-interrupted"),
            "the interrupted call must not reach the provider"
        );

        let reason = "call was interrupted by a restart after it was marked live";
        assert_eq!(started.unwrap_err(), reason);
        assert_eq!(admission_state(&db, "interrupted").await, "failed");
        assert_eq!(
            run_status_now(&db, "interrupted").await.as_deref(),
            Some("crashed")
        );
        assert_eq!(
            db.query_opt_text("SELECT exit_reason FROM runs WHERE id='interrupted'", ())
                .await
                .unwrap()
                .as_deref(),
            Some(format!("call start failed: {reason}").as_str())
        );

        let lanes = orch.private_lanes.clone();
        tokio::task::spawn_blocking(move || lanes.wait_for_passes())
            .await
            .unwrap();
        assert_eq!(
            admission_state(&db, "fresh").await,
            "active",
            "finalizing the interrupted call must promote the fresh call"
        );
        assert_eq!(run_status_now(&db, "fresh").await.as_deref(), Some("live"));
        let prompts = prompts.lock().unwrap();
        assert_eq!(prompts.len(), 1, "only the fresh call should send a prompt");
        assert!(prompts[0].contains("do the thing"));
        let starts = starts.lock().unwrap();
        assert_eq!(starts.len(), 1);
        assert_eq!(starts[0].session_id(), "s-fresh");
    }

    #[tokio::test]
    async fn the_sweep_releases_dead_rows_and_promotion_never_launches_a_settled_run() {
        let (orch, db) = orch_with_db().await;
        seed_call_project(&db).await;
        seed_call_admission(
            &db,
            "dead-warm",
            "crashed",
            "active",
            Some("local-call-promoter"),
            1,
        )
        .await;
        register_call_process(&orch, "dead-warm");
        seed_call_admission(&db, "dead-queued", "crashed", "queued", None, 2).await;

        promote_call_lanes(&orch);
        assert_eq!(admission_state(&db, "dead-queued").await, "cancelled");
        assert_eq!(orch.process_state.has_process("dead-queued"), Some(false));

        assert_eq!(heal_settled_call_admissions(&orch, None), 1);
        assert_eq!(admission_state(&db, "dead-warm").await, "released");
        assert_eq!(orch.process_state.has_process("dead-warm"), Some(false));
        assert_eq!(
            heal_settled_call_admissions(&orch, None),
            0,
            "a second pass finds nothing"
        );
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_parked_call_claim_folds_every_trigger_and_its_rerun_claims_what_they_enqueued() {
        use crate::execution::jobs::parked_writes::{
            hold_the_only_write_slot, spawn_write, spawned_writes_waiting, until, waiting_from,
        };
        let (orch, db) = orch_with_db().await;
        seed_call_project(&db).await;
        seed_call_admission(&db, "late", "crashed", "queued", None, 1).await;
        db.execute(
            "UPDATE runtime_admission_requests SET resource_lane='elsewhere' WHERE request_id='call-admission:late'",
            (),
        )
        .await
        .unwrap();
        let (release, holder) = hold_the_only_write_slot(&db).await;

        let first = {
            let orch = orch.clone();
            tokio::task::spawn_blocking(move || promote_call_lane(&orch, "claude-cli", None))
        };
        until("the pass's claim parks", || {
            waiting_from(&db, "runtime_admission.rs") == 1
        })
        .await;
        let enqueue = spawn_write(
            &db,
            "UPDATE runtime_admission_requests SET resource_lane='claude-cli' WHERE request_id='call-admission:late'",
        );
        until("the enqueue waits behind the claim", || {
            spawned_writes_waiting(&db) == 1 && waiting_from(&db, "runtime_admission.rs") == 1
        })
        .await;
        let triggers: Vec<_> = (0..10)
            .map(|_| {
                let orch = orch.clone();
                tokio::task::spawn_blocking(move || promote_call_lane(&orch, "claude-cli", None))
            })
            .collect();
        for trigger in triggers {
            assert!(!trigger.await.unwrap(), "a folded trigger starts nothing");
        }
        assert_eq!(
            waiting_from(&db, "runtime_admission.rs"),
            1,
            "ten triggers against a parked claim add no claim beside it"
        );

        release.add_permits(1);
        holder.await.unwrap();
        enqueue.await.unwrap();
        first.await.unwrap();
        assert_eq!(
            admission_state(&db, "late").await,
            "cancelled",
            "the rerun claimed the call enqueued mid-pass"
        );
        assert_eq!(waiting_from(&db, "runtime_admission.rs"), 0);
    }

    struct RenewalProbe {
        seen: Arc<std::sync::Mutex<Vec<bool>>>,
    }

    impl crate::backends::AgentBackend for RenewalProbe {
        fn name(&self) -> &str {
            "Claude"
        }
        fn is_available(&self) -> Result<(), String> {
            Ok(())
        }
        fn discover_models(
            &self,
        ) -> Result<Vec<cairn_models::types::catalog::DiscoveredModel>, String> {
            Ok(Vec::new())
        }
        fn serves(
            &self,
            _: &Orchestrator,
            _: Option<&str>,
        ) -> Vec<cairn_models::types::catalog::ServedVerb> {
            Vec::new()
        }
        fn start_session(
            &self,
            config: crate::backends::SessionConfig,
            orch: &Orchestrator,
            _admitted: crate::backends::Admitted,
        ) -> Result<(), String> {
            let registered = orch
                .admission_renewal
                .is_registered(&format!("call-admission:{}", config.run_id), 2);
            self.seen.lock().unwrap().push(registered);
            register_call_process(orch, &config.run_id);
            Ok(())
        }
        fn supports_resume(&self) -> bool {
            false
        }
        fn supports_warm_processes(&self) -> bool {
            false
        }
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_call_lease_is_registered_for_renewal_before_its_backend_starts() {
        let (orch, db) = orch_with_db().await;
        seed_call_project(&db).await;
        seed_call_admission(&db, "call-run", "starting", "queued", None, 1).await;
        let seen = Arc::new(std::sync::Mutex::new(Vec::new()));
        let probe = seen.clone();
        let _backend = crate::orchestrator::session::install_orchestrator_test_session_backend(
            &orch,
            move || {
                Box::new(RenewalProbe {
                    seen: probe.clone(),
                })
            },
        );

        let promoter = orch.clone();
        let leased = tokio::task::spawn_blocking(move || {
            let leased = promote_call_lane(&promoter, "claude-cli", None);
            promoter.private_lanes.wait_for_passes();
            leased
        })
        .await
        .unwrap();

        assert!(leased);
        assert_eq!(*seen.lock().unwrap(), vec![true]);
        assert_eq!(admission_state(&db, "call-run").await, "active");
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_call_handed_back_at_the_pipe_floor_is_not_leased_again_until_the_floor_clears() {
        use crate::execution::jobs::parked_writes::{
            hold_the_only_write_slot, until, waiting_from,
        };
        let (mut orch, db) = orch_with_db().await;
        crate::execution::jobs::parked_writes::journal_startup_writes_landed(&orch);
        orch.measure_pipe_floor_for_test();
        seed_call_project(&db).await;
        seed_call_admission(&db, "call-run", "starting", "queued", None, 1).await;
        let starts = Arc::new(std::sync::Mutex::new(Vec::new()));
        let probe = starts.clone();
        let _backend = crate::orchestrator::session::install_orchestrator_test_session_backend(
            &orch,
            move || {
                Box::new(RenewalProbe {
                    seen: probe.clone(),
                })
            },
        );
        let lease = || {
            let db = db.clone();
            async move {
                let request =
                    cairn_core_base::storage::get_admission_request(&db, "call-admission:call-run")
                        .await
                        .unwrap()
                        .unwrap();
                (request.state, request.lease_generation)
            }
        };
        let promote = |orch: &Orchestrator| {
            let orch = orch.clone();
            tokio::task::spawn_blocking(move || {
                promote_call_lane(&orch, "claude-cli", None);
                orch.private_lanes.wait_for_passes();
            })
        };

        let (release, holder) = hold_the_only_write_slot(&db).await;
        let pass = promote(&orch);
        until("the claim parks on a healthy floor reading", || {
            waiting_from(&db, "runtime_admission.rs") == 1
        })
        .await;
        orch.engage_pipe_floor_for_test();
        release.add_permits(1);
        holder.await.unwrap();
        pass.await.unwrap();
        assert_eq!(lease().await, ("queued".to_string(), 2));

        let writes = db.write_transaction_count();
        tokio::time::sleep(std::time::Duration::from_millis(500)).await;
        assert_eq!(db.write_transaction_count(), writes);
        promote(&orch).await.unwrap();
        assert_eq!(lease().await, ("queued".to_string(), 2));
        assert!(starts.lock().unwrap().is_empty());

        orch.clear_pipe_floor_for_test();
        promote(&orch).await.unwrap();
        assert_eq!(lease().await, ("active".to_string(), 3));
        assert_eq!(starts.lock().unwrap().len(), 1);
    }

    #[tokio::test]
    async fn the_session_admission_section_names_a_held_call_with_its_room_and_a_leased_one_as_admitted(
    ) {
        use crate::agent_process::memory::SystemMemory;
        let orch = orch_with_db_and_probe(Some(SystemMemory {
            total: 16 << 30,
            available: 4 << 30,
        }))
        .await;
        let db = orch.db.local.clone();
        seed_call_project(&db).await;
        seed_call_admission(&db, "call-run", "starting", "queued", None, 1).await;
        for n in 1..=2 {
            db.execute_script(format!(
                "INSERT INTO runtime_admission_requests(request_id,workspace_key,resource_lane,launch_key,claim_json,priority,enqueue_seq,state,lease_owner,lease_generation,lease_expires_at,created_at,updated_at)
                   VALUES('session-{n}','private-runtime','claude-cli','ordinary:session-{n}','{{\"residentProcessUnits\":1,\"logicalStreamUnits\":1}}',0,{},'queued',NULL,0,NULL,1,1);",
                10 + n
            ))
            .await
            .unwrap();
        }
        let concurrency = call_lane_concurrency(None);

        assert!(lease_next_call(&orch, "claude-cli", concurrency)
            .unwrap()
            .is_none());

        db.execute(
            "UPDATE runtime_admission_requests SET state='cancelled' WHERE request_id='session-2'",
            (),
        )
        .await
        .unwrap();
        assert!(lease_next_call(&orch, "claude-cli", concurrency)
            .unwrap()
            .is_some());
    }
}
