use cairn_common::query::QueryParam;
use cairn_core::internal::orchestrator::Orchestrator;
use cairn_core_base::resource_support::query::find_query_value;
use cairn_fleet::handle::{
    DispatchFleetExt as _, DrainProjectionFleetExt as _, SelectionFleetExt as _,
};
use cairn_platform::stack::off_frame;
use cairn_uri::CairnResource;
use std::path::Path;

use super::body::resource_json_format;

pub(super) async fn render(
    orch: &Orchestrator,
    resource: &CairnResource,
    params: Vec<QueryParam>,
) -> Result<String, String> {
    let body = match resource.clone() {
        CairnResource::Executors => off_frame(|| executors_fleet_page(orch, &params)).await?,
        CairnResource::Executor { name } => {
            off_frame(|| executor_page(orch, name, &params)).await?
        }
        CairnResource::ExecutorLease { name } => {
            let json = match find_query_value(&params, "format") {
                None => false,
                Some("json") => true,
                Some(other) => {
                    return Err(format!(
                        "a machine lease reads as format=json or Markdown, not {other}"
                    ))
                }
            };
            if params.iter().any(|param| param.key != "format") {
                return Err("a machine lease takes only format=json".to_string());
            }
            if json {
                crate::executors::render_lease_json(orch, &name)?
            } else {
                off_frame(|| async move { crate::executors::render_lease(orch, &name).await })
                    .await?
            }
        }
        other => unreachable!("{other:?} is not routed to the executors bodies"),
    };
    Ok(body)
}

async fn executor_rust_pins(
    orch: &Orchestrator,
    executor: &cairn_common::executor_protocol::ExecutorInspection,
) -> (Vec<crate::executors::ProjectRustPin>, Vec<String>) {
    let mut eligible: std::collections::BTreeSet<String> = executor
        .project_eligibility
        .iter()
        .filter(|project| project.refusals.is_empty())
        .map(|project| project.project_id.clone())
        .collect();
    let mut pins = Vec::new();
    let mut gaps = Vec::new();
    for db in orch.db.all_dbs().await {
        let projects = match cairn_core_base::projects::crud::list_db(&db).await {
            Ok(projects) => projects,
            Err(error) => {
                gaps.push(format!("project registry unavailable: {error}"));
                continue;
            }
        };
        for project in projects {
            if !eligible.remove(&project.id) || project.is_workspace != 0 {
                continue;
            }
            let result = async {
                let branch = project
                    .default_branch
                    .as_deref()
                    .filter(|branch| !branch.trim().is_empty())
                    .ok_or_else(|| "default revision is not configured".to_string())?;
                if project.repo_path.is_empty() {
                    return Err("repository is not configured".to_string());
                }
                let repository = cairn_core_base::jj::project_store_dir(
                    &orch.config_dir,
                    Path::new(&project.repo_path),
                );
                let commit = cairn_vcs::resolve_coordinate(&repository, branch)
                    .await
                    .map_err(|error| format!("default revision {branch}: {error}"))?;
                tokio::task::spawn_blocking(move || {
                    let reader = cairn_core_base::jj::ObjectReader::open(&repository)?;
                    let bytes = reader.read_commit_file(&commit, "rust-toolchain.toml")?;
                    bytes
                        .as_deref()
                        .map(parse_repository_rust_channel)
                        .transpose()
                        .map(Option::flatten)
                })
                .await
                .map_err(|error| format!("repository pin reader: {error}"))?
            }
            .await;
            match result {
                Ok(Some(channel)) => pins.push(crate::executors::ProjectRustPin {
                    project_id: project.id,
                    project_key: project.key,
                    channel,
                }),
                Ok(None) => {}
                Err(error) => gaps.push(format!("{}: {error}", project.key)),
            }
        }
    }
    gaps.extend(
        eligible
            .into_iter()
            .map(|id| format!("{id}: project registration unavailable")),
    );
    (pins, gaps)
}

pub(super) fn parse_repository_rust_channel(bytes: &[u8]) -> Result<Option<String>, String> {
    let text = std::str::from_utf8(bytes)
        .map_err(|error| format!("rust-toolchain.toml is not UTF-8: {error}"))?;
    let manifest: toml::Value =
        toml::from_str(text).map_err(|error| format!("invalid rust-toolchain.toml: {error}"))?;
    let Some(toolchain) = manifest.get("toolchain") else {
        return Err("rust-toolchain.toml has no toolchain table".into());
    };
    let toolchain = toolchain
        .as_table()
        .ok_or_else(|| "rust-toolchain.toml toolchain must be a table".to_string())?;
    match toolchain.get("channel") {
        None if toolchain
            .get("path")
            .and_then(toml::Value::as_str)
            .is_some() =>
        {
            Ok(None)
        }
        Some(toml::Value::String(channel)) if !channel.trim().is_empty() => {
            Ok(Some(channel.clone()))
        }
        _ => Err("rust-toolchain.toml toolchain.channel must be a nonempty string".into()),
    }
}

async fn executors_fleet_page(
    orch: &Orchestrator,
    params: &[QueryParam],
) -> Result<String, String> {
    match resource_json_format(params, "the executors collection", &[]) {
        Err(error) => Err(error),
        Ok(json) => {
            let captured_at = cairn_fleet::unix_time_ms();
            let executors = orch.inspect_executors(captured_at);
            let warming_up = orch.fleet_warming_up(executors.len(), captured_at);
            let enrolled = orch.fleet.unattached_enrolled_remotes();
            let publishers = cairn_fleet::publishers::fleet_publishers(
                executors.iter().map(|executor| &executor.health),
                &enrolled,
                &orch.fleet.publisher_hosts(),
                captured_at,
            );
            if json {
                return Ok(crate::executors::projection::fleet_json(
                    &executors,
                    &enrolled,
                    &orch.fleet.management().operations().in_flight(),
                    &publishers,
                    captured_at,
                    warming_up,
                    crate::executors::projection::ColocatedExecutor {
                        state: orch.fleet.colocated_executor_state(),
                        earlier_executor_unproven: orch.fleet.earlier_colocated_executor(),
                    },
                ));
            }
            let incidents = cairn_core::internal::fleet::absence::incident_lines(orch).await;
            let mut rendered = crate::executors::render_fleet(
                &executors,
                &enrolled,
                &orch.fleet.management().operations().in_flight(),
                cairn_common::abnormal_exit::predecessor(),
                captured_at,
                warming_up,
                incidents.as_ref().unwrap_or(&Default::default()),
                &publishers,
            );
            if let Err(error) = incidents {
                rendered.push_str(&format!(
                    "\nAbsence incident history unavailable: {error}\n"
                ));
            }
            if orch.fleet.without_colocated_executor() {
                rendered.push_str(&crate::executors::render_colocated_off(
                    orch.fleet.earlier_colocated_executor().as_deref(),
                ));
            }
            rendered.push_str(&crate::executors::render_drain_initialization(
                orch.fleet.drain_initialization_error().as_deref(),
            ));
            rendered.push_str(&crate::executors::render_project_requirements(
                &orch.fleet.declared_project_capabilities(),
                &orch.fleet.learned_project_requirements(),
                captured_at,
            ));
            rendered.push_str(&render_machine_services_overview(orch, &publishers));
            rendered.push_str(&crate::executors::render_blocked_questions(
                &orch.fleet.blocked_questions(None, captured_at),
                orch.fleet.purpose_debt_journal_error().as_deref(),
            ));
            rendered.push_str(&crate::executors::render_held_lanes(
                &cairn_core::internal::execution::lane_breaker::held_review_lanes(&orch.db).await,
            ));
            rendered.push_str(&crate::executors::render_colocated_supervision(
                orch.fleet.colocated_substrate().as_ref(),
                &orch.fleet.colocated_supervision(),
                executors.iter().any(|executor| executor.colocated),
                captured_at,
            ));
            let runner_events = cairn_fleet::runner_events::load_window(
                &orch.db.local,
                captured_at.saturating_sub(60 * 60 * 1_000),
            )
            .await
            .map_err(|error| error.to_string());
            rendered.push_str(&crate::executors::render_runner_events(
                &runner_events,
                &orch.fleet.runner_events().journal_state(),
                |executor_id| orch.fleet.executor_name_for_text(executor_id),
                captured_at,
                cairn_db::storage::degraded_reason(
                    &orch.db.local.write_path(),
                    &orch.db.local.fold_health(),
                    captured_at,
                )
                .as_deref(),
            ));
            let counters = orch.fleet.placement_counters();
            rendered.push_str(&crate::executors::render_placement_work(
                counters.totals(),
                counters.last_minute(),
                captured_at,
            ));
            rendered.push_str(&crate::executors::render_runner_pipe_floor(
                &orch.process_floor(),
            ));
            rendered.push_str(&orch.pipe_floor_record().await);
            let lanes = match orch.private_lane_budgets().await {
                Ok(sessions) => cairn_core::internal::execution::jobs::call_lane_budgets(orch)
                    .await
                    .map(|calls| (sessions, calls)),
                Err(error) => Err(error),
            };
            match lanes {
                Ok((sessions, calls)) => rendered.push_str(
                    &crate::executors::render_session_admission(
                        &sessions,
                        &calls,
                        (captured_at / 1_000) as i64,
                    ),
                ),
                Err(error) => rendered.push_str(&format!(
                    "\n## Session admission\n\nUnavailable: could not read the admission queue ({error}).\n"
                )),
            }
            rendered.push_str(&crate::executors::render_host_memory_groups(
                &orch.config_dir,
            ));
            let listener = orch.fleet.executor_listener();
            rendered.push_str(&crate::executors::render_listener_identity(
                listener.as_ref(),
            ));
            match orch.fleet.listener_rotation_status() {
                Ok(Some(status)) => {
                    rendered.push_str("\n## Pending listener rotation\n\n");
                    rendered.push_str(&format!(
                        "- Staged certificate SHA-256: {}\n",
                        status.staged_fingerprint
                    ));
                    rendered.push_str(&format!(
                        "- Started: {}\n",
                        cairn_platform::clock::stamp_millis_with_seconds(
                            status.started_at_unix_ms as i64
                        )
                        .unwrap_or_else(|| "unknown".into())
                    ));
                    if status.pending_executor_ids.is_empty() {
                        rendered.push_str(
                            "- Waiting for: no machines; cutover reconciliation is pending\n",
                        );
                    } else {
                        rendered.push_str("- Waiting for acknowledgements:\n");
                        for machine in orch
                            .fleet
                            .listener_rotation_pending_machines(&status.pending_executor_ids)
                        {
                            rendered.push_str(&format!(
                                "  - {}: {}\n",
                                machine.name, machine.presence_cause
                            ));
                        }
                    }
                }
                Ok(None) => {}
                Err(error) => {
                    rendered.push_str(&format!("\n## Listener rotation unavailable\n\n{error}\n"))
                }
            }
            Ok(rendered)
        }
    }
}

async fn executor_page(
    orch: &Orchestrator,
    name: String,
    params: &[QueryParam],
) -> Result<String, String> {
    match resource_json_format(params, "executor resources", &["view", "request"]) {
        Err(error) => Err(error),
        Ok(json) => {
            let view = find_query_value(params, "view");
            let request_id = find_query_value(params, "request");
            if view == Some("inference-containment") {
                if json || request_id.is_some() {
                    return Err("Executor view=inference-containment renders Markdown and does not accept request.".into());
                }
                let edge = cairn_common::executor_protocol::EdgeId::ExecutorInferenceRead;
                return cairn_fleet::containment::executor_edge_refused(
                    &orch.fleet, &orch.db.local, &name, edge,
                ).await.map(|witness| format!(
                        "# Inference containment: {name}\n\nExecutorInferenceRead: Refused\n\nMeasured at: {} (Unix milliseconds)\n\nWitness scope: `{}`",
                        witness.measured_at_unix_ms, witness.fingerprint,
                    ));
            }
            let projection_error = match (view, request_id) {
            (None | Some("storage"), None) => None,
            (Some("placements" | "placement" | "attach-log"), _) if json => Some(
                "Executor format=json reads the machine page and view=storage; view=placements, view=placement and view=attach-log render Markdown only.",
            ),
            (Some("placements"), None)
            | (Some("placement"), Some(_))
            | (Some("attach-log"), None) => None,
            (None, Some(_)) => {
                Some("Executor request=<request-id> requires view=placement.")
            }
            (Some("placements"), Some(_)) => Some(
                "Executor view=placements does not accept request; use view=placement.",
            ),
            (Some("placement"), None) => {
                Some("Executor view=placement requires request=<request-id>.")
            }
            (Some("storage"), Some(_)) => Some(
                "Executor view=storage does not accept request; use view=placement.",
            ),
            (Some(_), _) => Some(
                "Unsupported executor view. Expected placements, placement, attach-log, storage, or inference-containment.",
            ),
        };
            if let Some(error) = projection_error {
                return Err(error.to_string());
            }
            let captured_at = cairn_fleet::unix_time_ms();
            let executors = orch.inspect_executors(captured_at);
            let enrolled = orch.fleet.unattached_enrolled_remotes();
            let publishers = cairn_fleet::publishers::fleet_publishers(
                executors.iter().map(|executor| &executor.health),
                &enrolled,
                &orch.fleet.publisher_hosts(),
                captured_at,
            );
            let notices = if view.is_none() && !json {
                cairn_core::internal::resource_notices::render_for(
                    orch,
                    &format!("cairn://executors/{name}"),
                )
                .await
            } else {
                String::new()
            };
            use crate::executors::projection::{executor_json, storage_json, ExecutorEntry};
            let rendered = match executors.iter().find(|executor| executor.name == name) {
            Some(executor) => match (view, request_id) {
                (None, _) if json => {
                    executor_json(ExecutorEntry::attached(executor), captured_at)
                }
                (Some("storage"), _) if json => {
                    storage_json(&ExecutorEntry::attached(executor), captured_at)
                }
                (Some("storage"), _) => {
                    let mut rendered =
                        crate::executors::render_executor_storage(executor);
                    if executor.colocated {
                        rendered.push_str(&crate::executors::render_runner_scratch(
                            &orch.host_scratch.report(),
                            captured_at,
                        ));
                        let configured =
                            cairn_core::config::settings::load_fleet(&orch.config_dir)
                                .colocated_build_root
                                .map(|root| root.path);
                        rendered.push_str(&crate::executors::render_pending_build_root(
                            configured.as_deref(),
                            executor
                                .health
                                .build_volume
                                .as_ref()
                                .map(|report| report.root.as_str()),
                        ));
                    }
                    rendered.push_str(&format!(
                        "\nFull page: cairn://executors/{name}\n"
                    ));
                    rendered
                }
                (None, _) => {
                    let recorded_kills = crate::executors::recorded_suite_kills(
                        &orch.db.local,
                        executor,
                        captured_at,
                    )
                    .await;
                    let attributions = crate::executors::running_attributions(orch, executor).await;
                    let (rust_pins, rust_pin_gaps) = executor_rust_pins(orch, executor).await;
                    let mut rendered = crate::executors::frame_as_publisher(
                        crate::executors::render_executor_with_kills(
                            executor,
                            Some(&recorded_kills),
                            &orch.fleet,
                            &rust_pins,
                            &attributions,
                        ),
                        &executor.health.identity.executor_id,
                        &publishers,
                    );
                    rendered.push_str(&crate::executors::render_host_publisher(
                        &executor.health.identity.executor_id,
                        &publishers,
                    ));
                    rendered.push_str(&crate::executors::unfenced::section(orch, executor).await);
                    if !rust_pin_gaps.is_empty() {
                        rendered.push_str("\n## Repository Rust pins unavailable\n\n");
                        for gap in rust_pin_gaps {
                            rendered.push_str(&format!("- {}\n", gap.replace(['\n', '\r'], " ")));
                        }
                    }
                    match cairn_core::internal::fleet::absence::incident_lines(orch).await {
                        Ok(incidents) => {
                            if let Some(incident) = incidents.get(&executor.health.identity.executor_id) {
                                rendered.push_str("\n## Absence incident\n\n");
                                rendered.push_str(incident);
                            }
                        }
                        Err(error) => rendered.push_str(&format!("\nAbsence incident history unavailable: {error}\n")),
                    }
                    rendered.push_str(&crate::executors::render_room_line(
                        &orch.fleet.room_line(&executor.health.identity.executor_id, captured_at),
                        &executor.name,
                        captured_at,
                    ));
                    rendered.push_str(&crate::executors::render_lease_line(
                        orch,
                        &executor.health.identity.executor_id,
                        &executor.name,
                    ));
                    if let Some(pinned) =
                        crate::check_requests::pinned_section(orch, &executor.name)
                            .await
                    {
                        rendered.push_str(&pinned);
                    }
                    if let Some(parked) = crate::request_lifecycle::parked_section(
                        orch,
                        &executor.health.identity.executor_id,
                    )
                    .await
                    {
                        rendered.push_str(&parked);
                    }
                    rendered.push_str(&cairn_checks::main_cadence::render_machine_adoptions(&orch.checks_host(), &executor.name));
                    rendered.push_str(&cairn_checks::main_cadence::render_machine_restart_streaks(
                        &orch.checks_host(),
                        &executor.health.identity.executor_id,
                    ));
                    rendered.push_str(&crate::executors::render_blocked_questions(
                        &orch.fleet.blocked_questions(
                            Some(&executor.health.identity.executor_id),
                            captured_at,
                        ),
                        None,
                    ));
                    if executor.colocated {
                        rendered.push_str("\n## Fresh-pipe floor engagements\n\n");
                        rendered.push_str(&orch.pipe_floor_record().await);
                        if let Some(diagnostic) = orch.fleet.memory_diagnostic(
                            executor.health.connection_generation, captured_at,
                        ) {
                            let runner = orch.process_state.memory_diagnostic(&diagnostic.run_id);
                            rendered.push_str(&crate::executors::render_memory_diagnostic(
                                &diagnostic, runner.as_ref(), captured_at,
                            ));
                        }
                        rendered.push_str(
                            &crate::executors::render_runner_scratch(
                                &orch.host_scratch.report(),
                                captured_at,
                            ),
                        );
                        let configured =
                            cairn_core::config::settings::load_fleet(&orch.config_dir)
                                .colocated_build_root
                                .map(|root| root.path);
                        rendered.push_str(
                            &crate::executors::render_pending_build_root(
                                configured.as_deref(),
                                executor
                                    .health
                                    .build_volume
                                    .as_ref()
                                    .map(|report| report.root.as_str()),
                            ),
                        );
                        rendered.push_str(
                            &crate::executors::render_colocated_supervision(
                                orch.fleet.colocated_substrate().as_ref(),
                                &orch.fleet.colocated_supervision(),
                                true,
                                captured_at,
                            ),
                        );
                        rendered.push_str(
                            &crate::executors::render_compile_cache_fitness(
                                &orch.compile_cache_fitness(),
                            ),
                        );
                    }
                    rendered.push_str(&render_machine_services(orch, &name));
                    rendered.push_str(&node_operation(orch, &name, captured_at));
                    rendered
                }
                (Some("placements"), _) => crate::executors::render_placements(executor),
                (Some("placement"), Some(request_id)) => {
                    crate::executors::read_placement(
                        &orch.db.local,
                        executor,
                        request_id,
                        orch.fleet.queued_request_account(request_id),
                    )
                    .await
                }
                (Some("attach-log"), _) => {
                    let mut out = format!(
                        "No attach log for executor `{name}`: it is attached and its link is up. The runner keeps an attach account only for a machine that is not reporting.\n"
                    );
                    let retired = orch
                        .fleet
                        .remote_retirement(&executor.health.identity.executor_id);
                    if !retired.is_empty() {
                        out.push('\n');
                        out.push_str(&crate::executors::retirement_lines(&retired));
                    }
                    out
                }
                _ => unreachable!("executor projection was validated above"),
            },
            None if name == cairn_common::executor_protocol::LOCAL_EXECUTOR_NAME
                && matches!(view, None | Some("storage"))
                && json =>
            {
                let entry = if orch.fleet.without_colocated_executor() {
                    ExecutorEntry::ColocatedOff {
                        name: &name,
                        earlier_executor_unproven: orch.fleet.earlier_colocated_executor(),
                    }
                } else {
                    ExecutorEntry::ColocatedUnattached { name: &name }
                };
                match view {
                    Some(_) => storage_json(&entry, captured_at),
                    None => executor_json(entry, captured_at),
                }
            }
            None if name == cairn_common::executor_protocol::LOCAL_EXECUTOR_NAME
                && matches!(view, None | Some("storage"))
                && orch.fleet.without_colocated_executor() =>
            {
                format!(
                    "# Executor {name}\n{}{}",
                    crate::executors::render_colocated_off(
                        orch.fleet.earlier_colocated_executor().as_deref(),
                    ),
                    crate::executors::render_colocated_supervision(
                        orch.fleet.colocated_substrate().as_ref(),
                        &orch.fleet.colocated_supervision(),
                        false,
                        captured_at,
                    )
                )
            }
            None if name == cairn_common::executor_protocol::LOCAL_EXECUTOR_NAME
                && view == Some("storage") =>
            {
                format!("Storage is unavailable for executor `{name}`: the colocated executor is not attached to this runner, so nothing it holds was measured. Read cairn://executors/{name} for its supervisor's account.")
            }
            None if name == cairn_common::executor_protocol::LOCAL_EXECUTOR_NAME && view.is_none() => {
                let supervision = crate::executors::render_colocated_supervision(
                    orch.fleet.colocated_substrate().as_ref(),
                    &orch.fleet.colocated_supervision(),
                    false,
                    captured_at,
                );
                if supervision.is_empty() {
                    format!("# Executor {name}\n\nThe colocated executor is not attached to this runner, and its supervisor has nothing to report.\n")
                } else {
                    format!("# Executor {name}\n{supervision}")
                }
            }
            None => match enrolled.iter().find(|remote| remote.name == name) {
                Some(remote) if view == Some("attach-log") => {
                    crate::executors::render_attach_log(remote, captured_at)
                }
                Some(remote) if view == Some("storage") && json => {
                    storage_json(&ExecutorEntry::detached(remote, captured_at), captured_at)
                }
                Some(_) if view == Some("storage") => format!("Storage is unavailable for executor `{name}` because it is enrolled but not attached: nothing it holds was measured while it is away. Read cairn://executors/{name} for its link status."),
                Some(remote) if json => {
                    executor_json(ExecutorEntry::detached(remote, captured_at), captured_at)
                }
                Some(_) if view.is_some() => format!("Placement history is unavailable for executor `{name}` because it is enrolled but not attached. Read cairn://executors/{name} for its link status."),
                Some(remote) => {
                    let incidents = cairn_core::internal::fleet::absence::incident_lines(orch).await;
                    let incident = incidents.as_ref().ok().and_then(|rows| rows.get(&remote.executor_id));
                    let mut rendered = crate::executors::frame_as_publisher(
                        crate::executors::render_enrolled_remote(remote, captured_at, incident.map(String::as_str)),
                        &remote.executor_id,
                        &publishers,
                    );
                    rendered.push_str(&crate::executors::render_host_publisher(
                        &remote.executor_id,
                        &publishers,
                    ));
                    if let Err(error) = incidents {
                        rendered.push_str(&format!("\nAbsence incident history unavailable: {error}\n"));
                    }
                    rendered.push_str(&cairn_checks::main_cadence::render_machine_adoptions(&orch.checks_host(), &name));
                    rendered.push_str(&crate::executors::render_blocked_questions(
                        &orch.fleet.blocked_questions(Some(&remote.executor_id), captured_at),
                        None,
                    ));
                    rendered.push_str(&node_operation(orch, &name, captured_at));
                    rendered
                }
                None => match orch.fleet.management().operations().latest_for(&name) {
                    Some(_) if view == Some("attach-log") => return Err(format!("No attach log for executor `{name}`: its enrollment is still in progress and no attach attempt has completed. Read cairn://executors/{name} for enrollment status.")),
                    Some(operation) if view == Some("storage") && json => {
                        storage_json(&ExecutorEntry::enrolling(&operation, captured_at), captured_at)
                    }
                    Some(_) if view == Some("storage") => return Err(format!("Storage is unavailable for executor `{name}` because its enrollment is still in progress. Read cairn://executors/{name} for enrollment status.")),
                    Some(operation) if json => {
                        executor_json(ExecutorEntry::enrolling(&operation, captured_at), captured_at)
                    }
                    Some(_) if view.is_some() => return Err(format!("Placement history is unavailable for executor `{name}` because its enrollment is still in progress. Read cairn://executors/{name} for enrollment status.")),
                    Some(operation) => crate::executors::render_enrollment(&operation, captured_at),
                    None => crate::executors::unknown_executor(
                        &name, &executors, &enrolled,
                    ),
                },
            },
        };
            Ok(format!("{notices}{rendered}"))
        }
    }
}

fn node_operation(orch: &Orchestrator, name: &str, captured_at: u64) -> String {
    use cairn_fleet::management::OperationKind;
    crate::executors::render_node_operation(
        orch.fleet
            .management()
            .operations()
            .latest_of(OperationKind::NodeProfile, name)
            .as_ref(),
        captured_at,
    )
}

fn render_machine_services(orch: &Orchestrator, name: &str) -> String {
    let instances = cairn_fleet::project_services::machine::instances_on(orch, name);
    let servers =
        cairn_core::config::mcp_servers::machine_service_server_names(&orch.config_dir, None);
    machine_services_section(name, &instances, &servers)
}

pub(super) fn machine_services_section(
    name: &str,
    instances: &[cairn_fleet::project_services::machine::MachineServiceInstance],
    servers: &std::collections::BTreeMap<cairn_config::fleet::MachineServiceKey, Vec<String>>,
) -> String {
    if instances.is_empty() {
        return format!(
            "\n## Machine services\n- None selected on this machine. Select one with `write cairn://executors/{name}` and `{{machineServices: {{\"<pack>/<service>\": {{}}}}}}`; an agent's selection asks the operator with a card for exactly that act.\n"
        );
    }
    let mut out = "\n## Machine services\n".to_string();
    for instance in instances {
        out.push_str(&format!(
            "- {}: {}\n  - Runs: {}\n",
            instance.key,
            instance.sentence(),
            instance.provenance
        ));
        if let Some(launch) = cairn_core::internal::project_services::launches::latest_sentence(
            &instance.key.to_string(),
            &instance.machine,
        ) {
            out.push_str(&format!("  - Last launch: {launch}\n"));
        }
        if let Some(at) = instance.probed_at_ms {
            out.push_str(&format!(
                "  - Probed: {}\n",
                cairn_platform::clock::age_millis(at)
            ));
        }
        if instance.serves_mcp {
            let tools = match instance.catalog.len() {
                0 => "tools appear after its next probe".to_string(),
                1 => "1 tool".to_string(),
                n => format!("{n} tools"),
            };
            for server in servers.get(&instance.key).into_iter().flatten() {
                out.push_str(&format!(
                    "  - MCP: cairn://mcp/{server} ({tools}) — run with executor:{{name:\"{name}\"}}\n"
                ));
            }
        }
    }
    out
}

fn render_machine_services_overview(
    orch: &Orchestrator,
    publishers: &[cairn_common::executor_protocol::FleetPublisher],
) -> String {
    let keys = cairn_fleet::project_services::machine::selected_keys(orch);
    let lines: Vec<(
        String,
        Vec<cairn_fleet::project_services::machine::MachineServiceInstance>,
    )> = keys
        .into_iter()
        .map(|key| {
            let instances = cairn_fleet::project_services::machine::instances(orch, &key)
                .into_iter()
                .filter(|instance| {
                    !publishers
                        .iter()
                        .any(|publisher| publisher.name == instance.machine)
                })
                .collect();
            (key.to_string(), instances)
        })
        .collect();
    machine_services_overview(&lines)
}

fn machine_services_overview(
    lines: &[(
        String,
        Vec<cairn_fleet::project_services::machine::MachineServiceInstance>,
    )],
) -> String {
    if lines.is_empty() {
        return String::new();
    }
    let mut out = "\n## Machine services\n".to_string();
    for (key, instances) in lines {
        let machines: Vec<String> = instances
            .iter()
            .map(|instance| format!("{} ({})", instance.machine, instance.sentence()))
            .collect();
        out.push_str(&format!("- {key}: {}\n", machines.join(", ")));
    }
    out
}
