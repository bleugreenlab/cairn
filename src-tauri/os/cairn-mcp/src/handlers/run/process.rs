use super::types::{ItemOutcome, McpCallSpec, McpRoute, RunSpec};
use cairn_core::config::mcp_servers::McpServerConfigExt;
use cairn_core::internal::callback::types::McpCallbackRequest;
#[cfg(test)]
use cairn_core::internal::execution::cache::missed_cache_checkpoints;
use cairn_core::internal::gateway::{McpCallOutcome, McpResourceDef};
use cairn_core::internal::orchestrator::Orchestrator;
#[cfg(test)]
use cairn_core::internal::runs::batches::settlement::profile_refused_commands;
use cairn_core_base::run_context::RunContext;
use cairn_uri::CairnResource;
use std::time::Duration;

#[allow(clippy::too_many_arguments)]
async fn run_model_door(
    orch: &Orchestrator,
    request: &McpCallbackRequest,
    run_context: Option<&RunContext>,
    header: String,
    door: cairn_common::run_contract::ModelDoor,
    args: serde_json::Value,
    timeout: Option<u32>,
    interrupt: Option<&cairn_core::responses::InvocationInterrupt>,
) -> ItemOutcome {
    use cairn_common::run_contract::ModelDoor;
    let mut outcome = match door {
        ModelDoor::Decide => run_decide(orch, request, run_context, header, args, timeout).await,
        ModelDoor::Embed => super::embed::run_embed(orch, run_context, header, args, timeout).await,
        ModelDoor::Complete => {
            run_complete(orch, run_context, header, args, timeout, interrupt).await
        }
        ModelDoor::Image => super::media::run_image(orch, run_context, header, args, timeout).await,
        ModelDoor::Speak => super::media::run_speak(orch, run_context, header, args, timeout).await,
    };
    outcome.whole = door.exempt_from_text_cap();
    outcome
}

async fn run_complete(
    orch: &Orchestrator,
    run_context: Option<&RunContext>,
    header: String,
    args: serde_json::Value,
    timeout: Option<u32>,
    interrupt: Option<&cairn_core::responses::InvocationInterrupt>,
) -> ItemOutcome {
    let project_id = run_context.map(|context| context.project_id.clone());
    let caller = match run_context {
        Some(context)
            if cairn_core::internal::execution::jobs::is_workflow_agent_config(
                context.agent_config_id.as_deref(),
            ) =>
        {
            cairn_core::responses::ResponseCaller::Workflow {
                label: context.job_name.clone(),
                run_id: context.run_id.clone(),
                project_id: project_id.clone(),
                project_path: None,
            }
        }
        Some(context) => cairn_core::responses::ResponseCaller::Agent {
            label: context.job_name.clone(),
            run_id: context.run_id.clone(),
            project_id: project_id.clone(),
            project_path: None,
        },
        None => cairn_core::responses::ResponseCaller::Internal {
            label: "cairn://models/complete".into(),
        },
    };
    let bound = super::response_item_bound(timeout);
    match orch
        .complete_named(project_id.as_deref(), caller, args, &bound, interrupt)
        .await
    {
        Err(refusal) => ItemOutcome::failed(header, refusal),
        Ok(outcome) => ItemOutcome {
            header: format!(
                "{} [{} · {} · {:.1}s{}]",
                outcome.history,
                outcome.provider,
                outcome.model,
                outcome.latency_ms as f64 / 1000.0,
                outcome
                    .cost
                    .map(|cost| format!(" · ${cost:.4}"))
                    .unwrap_or_default()
            ),
            body: outcome
                .structured
                .as_ref()
                .map_or_else(|| outcome.text.clone(), serde_json::Value::to_string),
            succeeded: true,
            exit_code: None,
            ended: cairn_common::read::RunItemEnd::Exited,
            suspended: false,
            images: Vec::new(),
            tracked_modifications: None,
            data: serde_json::to_value(&outcome).ok(),
            whole: false,
        },
    }
}

async fn run_decide(
    orch: &Orchestrator,
    caller_request: &McpCallbackRequest,
    run_context: Option<&RunContext>,
    header: String,
    args: serde_json::Value,
    timeout: Option<u32>,
) -> ItemOutcome {
    let request: cairn_core::internal::orchestrator::DecideRequest = match serde_json::from_value(args) {
        Ok(request) => request,
        Err(error) => {
            return ItemOutcome::failed(
                header,
                format!(
                    "cairn://models/decide takes {{model, input, questions, provider?, requirements?, segments?, images?, adapter?}} in payload.args_json: {error}. Read cairn://models/decide for the shape."
                ),
            )
        }
    };
    let bound = super::host_item_bound(timeout);
    let project_id = run_context.map(|context| context.project_id.as_str());
    let deadline = std::time::Instant::now() + bound.limit;
    let caller = cairn_core::internal::orchestrator::DecideCaller {
        request: caller_request.clone(),
        project_key: run_context.map(|context| context.project_key.clone()),
    };
    match tokio::time::timeout(
        bound.limit,
        orch.decide_named_until(project_id, request, deadline, Some(caller)),
    )
    .await
    {
        Err(_) => ItemOutcome::failed(
            header,
            format!(
                "Decision {} The provider call it abandoned ends on its own within 30 s per request (15 s for a first-time probe).",
                bound.describe(None)
            ),
        ),
        Ok(Err(failure)) => ItemOutcome::failed(header, failure.to_string()),
        Ok(Ok(outcome)) => ItemOutcome {
            header: format!(
                "cairn://models/decide [{} · {} · {:.1}s]",
                outcome.offer.provider,
                outcome.offer.model,
                outcome.latency_ms as f64 / 1000.0
            ),
            body: serde_json::to_string_pretty(&outcome)
                .unwrap_or_else(|error| format!("the decision could not be rendered: {error}")),
            succeeded: true,
            exit_code: None,
            ended: cairn_common::read::RunItemEnd::Exited,
            suspended: false,
            images: Vec::new(),
            tracked_modifications: None,
            data: serde_json::to_value(&outcome).ok(),
            whole: false,
        },
    }
}

#[allow(clippy::too_many_arguments)]
pub(crate) async fn run_one(
    orch: &Orchestrator,
    request: &McpCallbackRequest,
    sent_payload: &serde_json::Value,
    cwd: &str,
    tool_use_id: &str,
    run_context: Option<&RunContext>,
    batch_request_id: Option<&str>,
    header: String,
    spec: Result<RunSpec, String>,
    interrupt: Option<&cairn_core::responses::InvocationInterrupt>,
) -> ItemOutcome {
    let spec = match spec {
        Ok(spec) => spec,
        Err(e) => return ItemOutcome::failed(header, e),
    };

    match spec {
        RunSpec::Shell { .. } | RunSpec::Script { .. } => ItemOutcome::failed(
            header,
            "Shell, inline-code and skill-script items run only on an executor; this one reached the host batch, which is a Cairn defect.",
        ),
        RunSpec::ModelDoor {
            door,
            args,
            timeout,
        } => {
            run_model_door(
                orch, request, run_context, header, door, args, timeout, interrupt,
            )
            .await
        }
        RunSpec::ResponseCall {
            response_id,
            project,
            args,
            timeout,
            background: _,
        } => {
            let explicit_project_id = if let Some(project) = project.as_deref() {
                orch.db
                    .local
                    .query_text(
                        "SELECT id FROM projects WHERE UPPER(key) = UPPER(?1) LIMIT 1",
                        (project.to_string(),),
                    )
                    .await
                    .ok()
                    .flatten()
            } else {
                None
            };
            let project_path = if let Some(project) = project.as_deref() {
                crate::handlers::skills_resources::project_path_by_key(orch, project)
                    .await
                    .ok()
            } else if let Some(context) = run_context {
                cairn_core_base::run_context::project_path(&orch.db.local, &context.project_id)
                    .await
                    .ok()
                    .flatten()
                    .map(std::path::PathBuf::from)
            } else {
                None
            };
            let project_key = project
                .clone()
                .or_else(|| run_context.map(|context| context.project_key.clone()));
            let caller = run_context.map_or_else(
                || {
                    explicit_project_id.map_or_else(
                        || cairn_core::responses::ResponseCaller::Internal {
                            label: "run".into(),
                        },
                        |project_id| cairn_core::responses::ResponseCaller::Agent {
                            label: Some("run".into()),
                            run_id: request
                                .run_id
                                .clone()
                                .unwrap_or_else(|| "ambient-run".into()),
                            project_id: Some(project_id),
                            project_path: project_path.clone(),
                        },
                    )
                },
                |context| {
                    if cairn_core::internal::execution::jobs::is_workflow_agent_config(
                        context.agent_config_id.as_deref(),
                    ) {
                        cairn_core::responses::ResponseCaller::Workflow {
                            label: context.job_name.clone(),
                            run_id: context.run_id.clone(),
                            project_id: Some(context.project_id.clone()),
                            project_path: project_path.clone(),
                        }
                    } else {
                        cairn_core::responses::ResponseCaller::Agent {
                            label: context.job_name.clone(),
                            run_id: context.run_id.clone(),
                            project_id: Some(context.project_id.clone()),
                            project_path: project_path.clone(),
                        }
                    }
                },
            );
            // WHY: the bound and interrupt are enforced inside `invoke`; an outer cutoff would
            // skip the call's journal row.
            let bound = super::response_item_bound(timeout);
            match cairn_core::responses::invoke(
                orch,
                &response_id,
                &args,
                caller,
                Some(&bound),
                interrupt,
            )
            .await
            {
                Ok(outcome) => {
                    let invocation = project_key.as_deref().map_or_else(
                        || format!("cairn://responses/{response_id}/history/{}", outcome.seq),
                        |project| {
                            format!(
                                "cairn://p/{project}/responses/{response_id}/history/{}",
                                outcome.seq
                            )
                        },
                    );
                    let cost = outcome
                        .cost
                        .map(|cost| format!(" · ${cost:.4}"))
                        .unwrap_or_default();
                    ItemOutcome {
                        header: format!(
                            "{invocation} [{} · {} · {:.1}s{}]",
                            outcome.backend,
                            outcome.model,
                            outcome.latency_ms as f64 / 1000.0,
                            cost
                        ),
                        body: outcome
                            .parsed
                            .map_or(outcome.text, |value| value.to_string()),
                        succeeded: true,
                        exit_code: None,
                        ended: cairn_common::read::RunItemEnd::Exited,
                        suspended: false,
                        images: Vec::new(),
                        tracked_modifications: None,
                        data: None,
                        whole: false,
                    }
                }
                Err(error) => ItemOutcome::failed(header, error.to_string()),
            }
        }
        RunSpec::McpCall(spec) => {
            run_mcp_call(
                orch,
                request,
                sent_payload,
                run_context,
                batch_request_id,
                cwd,
                tool_use_id,
                header,
                *spec,
                interrupt,
            )
            .await
        }
        RunSpec::ReplSend {
            slug,
            code,
            timeout,
            lang,
        } => {
            run_repl_send(orch, run_context, header, slug, code, timeout, lang).await
        }
    }
}

#[allow(clippy::too_many_arguments)]
async fn run_mcp_call(
    orch: &Orchestrator,
    request: &McpCallbackRequest,
    sent_payload: &serde_json::Value,
    run_context: Option<&RunContext>,
    batch_request_id: Option<&str>,
    cwd: &str,
    stream_id: &str,
    header: String,
    spec: McpCallSpec,
    interrupt: Option<&cairn_core::responses::InvocationInterrupt>,
) -> ItemOutcome {
    let McpCallSpec {
        server,
        tool,
        args,
        timeout,
        background: _,
        route,
    } = spec;
    let Some(gateway) = orch.mcp_gateway() else {
        return ItemOutcome::failed(header, "MCP gateway is not available in this host");
    };
    let progress =
        super::mcp_progress::McpProgressRelay::new(orch, run_context, stream_id, batch_request_id);
    let (credential_key, config) = match route {
        McpRoute::Gateway {
            credential_key,
            config,
        } => (credential_key, *config),
        McpRoute::MachineService { key, machine } => {
            return run_machine_service_call(
                orch,
                gateway.as_ref(),
                header,
                MachineServiceCall {
                    server,
                    tool,
                    args,
                    timeout,
                    key,
                    machine,
                },
                interrupt,
                &progress,
            )
            .await
        }
    };

    let session_key = run_context
        .map(|c| c.job_id.clone())
        .unwrap_or_else(|| cwd.to_string());

    let bound = super::response_item_bound(timeout);
    let limit_ms = u32::try_from(bound.limit.as_millis()).unwrap_or(u32::MAX);
    let brokered = match config.brokered(&credential_key, "mcp tool call").await {
        Ok(config) => config,
        Err(error) => return ItemOutcome::failed(header, error),
    };
    let call = progress.alongside(gateway.call_tool_once(
        &session_key,
        &credential_key,
        &brokered,
        &tool,
        args.clone(),
        None,
        None,
        Some(limit_ms),
        None,
        Some(progress.sink()),
    ));
    let mut interrupt = interrupt.cloned();
    let outcome = tokio::select! {
        biased;
        interruption = async {
            match interrupt.as_mut() {
                Some(interrupt) => interrupt.wait().await,
                None => std::future::pending().await,
            }
        } => {
            return ItemOutcome::failed(header, mcp_call_interrupted(&server, &tool, &bound, interruption));
        }
        () = tokio::time::sleep(bound.limit) => {
            return ItemOutcome::failed(
                header,
                format!("MCP call '{server}/{tool}' {}", bound.describe(None)),
            );
        }
        outcome = call => outcome,
    };
    drop(brokered);
    match outcome {
        Ok(McpCallOutcome::Complete(result)) => ItemOutcome {
            header,
            body: append_link_affordance(result.text, &result.links, &server),
            succeeded: true,
            exit_code: None,
            ended: cairn_common::read::RunItemEnd::Exited,
            suspended: false,
            images: result.images,
            tracked_modifications: None,
            data: None,
            whole: false,
        },
        Ok(outcome) => {
            suspend_mcp_call(
                orch,
                request,
                sent_payload,
                run_context,
                batch_request_id,
                header,
                session_key,
                credential_key,
                tool,
                args,
                config,
                Some(limit_ms),
                outcome,
            )
            .await
        }
        Err(e) => ItemOutcome::failed(header, e),
    }
}

struct InFlightPlacedCall {
    key: String,
    id: u64,
}

type InFlightCalls =
    std::sync::Mutex<std::collections::HashMap<String, Vec<(u64, String, std::time::Instant)>>>;

fn in_flight_calls() -> &'static InFlightCalls {
    static CALLS: std::sync::OnceLock<InFlightCalls> = std::sync::OnceLock::new();
    CALLS.get_or_init(Default::default)
}

impl InFlightPlacedCall {
    fn enter(key: &str, tool: &str) -> Self {
        static NEXT: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
        let id = NEXT.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        in_flight_calls()
            .lock()
            .unwrap()
            .entry(key.to_string())
            .or_default()
            .push((id, tool.to_string(), std::time::Instant::now()));
        Self {
            key: key.to_string(),
            id,
        }
    }

    fn ahead(&self) -> Option<(String, Duration)> {
        let calls = in_flight_calls().lock().unwrap();
        calls
            .get(&self.key)?
            .iter()
            .find(|(id, _, _)| *id < self.id)
            .map(|(_, tool, started)| (tool.clone(), started.elapsed()))
    }
}

impl Drop for InFlightPlacedCall {
    fn drop(&mut self) {
        let mut calls = in_flight_calls().lock().unwrap();
        if let Some(list) = calls.get_mut(&self.key) {
            list.retain(|(id, _, _)| *id != self.id);
            if list.is_empty() {
                calls.remove(&self.key);
            }
        }
    }
}

struct MachineServiceCall {
    server: String,
    tool: String,
    args: serde_json::Value,
    timeout: Option<u32>,
    key: cairn_config::fleet::MachineServiceKey,
    machine: Option<String>,
}

async fn run_machine_service_call(
    orch: &Orchestrator,
    gateway: &dyn cairn_core::internal::gateway::McpGateway,
    header: String,
    call: MachineServiceCall,
    interrupt: Option<&cairn_core::responses::InvocationInterrupt>,
    progress: &super::mcp_progress::McpProgressRelay,
) -> ItemOutcome {
    let MachineServiceCall {
        server,
        tool,
        args,
        timeout,
        key,
        machine,
    } = call;
    let Some(machine) = machine else {
        return ItemOutcome::failed(
            header,
            format!("MCP call '{server}/{tool}' was not routed to a machine"),
        );
    };
    let instances = cairn_fleet::project_services::machine::instances(orch, &key);
    let Some(instance) = instances
        .iter()
        .find(|instance| instance.machine == machine)
    else {
        return ItemOutcome::failed(
            header,
            format!("{key} is no longer selected on `{machine}`; read cairn://mcp/{server}"),
        );
    };
    if !super::machine_route::takes_named_call(instance) {
        return ItemOutcome::failed(
            header,
            format!("{key} on `{machine}` is {}", instance.state.sentence()),
        );
    }
    let Some(facade) = instance.facade.clone() else {
        return ItemOutcome::failed(header, format!("{key} on `{machine}` is starting"));
    };
    let bound = super::response_item_bound(timeout);
    let limit_ms = u32::try_from(bound.limit.as_millis()).unwrap_or(u32::MAX);
    let in_flight = InFlightPlacedCall::enter(facade.key(), &tool);
    let call = progress.alongside(gateway.call_placed_tool_once(
        facade,
        &tool,
        args,
        Some(limit_ms),
        Some(progress.sink()),
    ));
    let mut interrupt = interrupt.cloned();
    let outcome = tokio::select! {
        biased;
        interruption = async {
            match interrupt.as_mut() {
                Some(interrupt) => interrupt.wait().await,
                None => std::future::pending().await,
            }
        } => {
            return ItemOutcome::failed(header, mcp_call_interrupted(&server, &tool, &bound, interruption));
        }
        () = tokio::time::sleep(bound.limit) => {
            let queued = in_flight.ahead().map(|(other, running)| format!(
                " It was queued behind `{other}` on {machine}, which had been running for {} s: a \
                 machine takes one call at a time, so this call may never have reached it.",
                running.as_secs()
            )).unwrap_or_default();
            return ItemOutcome::failed(
                header,
                format!("MCP call '{server}/{tool}' on {machine} {}{queued}", bound.describe(None)),
            );
        }
        outcome = call => outcome,
    };
    drop(in_flight);
    match outcome {
        Ok(McpCallOutcome::Complete(result)) => ItemOutcome {
            header,
            body: append_link_affordance(result.text, &result.links, &server),
            succeeded: true,
            exit_code: None,
            ended: cairn_common::read::RunItemEnd::Exited,
            suspended: false,
            images: result.images,
            tracked_modifications: None,
            data: None,
            whole: false,
        },
        Ok(_) => ItemOutcome::failed(
            header,
            format!(
                "MCP call '{server}/{tool}' asked for follow-up input, and a machine-service tool \
                 cannot suspend for follow-up input"
            ),
        ),
        Err(error) => ItemOutcome::failed(header, format!("{server} on {machine}: {error}")),
    }
}

fn mcp_call_interrupted(
    server: &str,
    tool: &str,
    bound: &cairn_core::responses::InvocationBound,
    interruption: cairn_core::responses::Interruption,
) -> String {
    use cairn_core::responses::{BoundCap, Interruption, InvocationBound};
    match interruption {
        Interruption::Cancelled(reason) => format!(
            "MCP call '{server}/{tool}' stopped: {reason}. Its request was cancelled at the server."
        ),
        Interruption::Capped { limit, name, why } => {
            let capped = InvocationBound {
                limit,
                cap: Some(BoundCap {
                    name,
                    requested: bound.requested(),
                    why,
                }),
            };
            format!("MCP call '{server}/{tool}' {}", capped.describe(None))
        }
    }
}

const MAX_LINK_ADDRESSES: usize = 20;

fn append_link_affordance(mut body: String, links: &[McpResourceDef], server: &str) -> String {
    if links.is_empty() {
        return body;
    }
    let addressable: Vec<&McpResourceDef> =
        links.iter().filter(|link| link.is_retrievable()).collect();
    let withheld = links.len() - addressable.len();
    if !body.is_empty() {
        body.push('\n');
    }
    body.push_str("\nLinked resources (references only — nothing was fetched):");
    for link in addressable.iter().take(MAX_LINK_ADDRESSES) {
        let uri = CairnResource::Mcp {
            server: Some(server.to_string()),
            resource: Some(link.uri.clone()),
        }
        .to_uri();
        body.push_str(&format!("\n  - read: {uri}"));
    }
    if let Some(rest) = addressable
        .len()
        .checked_sub(MAX_LINK_ADDRESSES)
        .filter(|n| *n > 0)
    {
        body.push_str(&format!(
            "\n  … and {rest} more named above, addressed the same way under cairn://mcp/{server}/"
        ));
    }
    if withheld > 0 {
        body.push_str(&format!(
            "\n  {withheld} named above had an address too long to carry and cannot be retrieved."
        ));
    }
    body
}

#[allow(clippy::too_many_arguments)]
async fn suspend_mcp_call(
    orch: &Orchestrator,
    request: &McpCallbackRequest,
    sent_payload: &serde_json::Value,
    run_context: Option<&RunContext>,
    batch_request_id: Option<&str>,
    header: String,
    session_key: String,
    server: String,
    tool: String,
    arguments: serde_json::Value,
    config: cairn_core::config::mcp_servers::McpServerConfig,
    timeout_ms: Option<u32>,
    outcome: McpCallOutcome,
) -> ItemOutcome {
    let Some(ctx) = run_context else {
        return ItemOutcome::failed(header, "MCP continuation requires an active run");
    };
    let Ok((_, db)) = cairn_core_base::run_context::lookup_run_routed(&orch.db, request).await
    else {
        return ItemOutcome::failed(header, "MCP continuation database is unavailable");
    };
    let mut state = continuation_state(
        server,
        session_key,
        config,
        tool,
        arguments,
        timeout_ms,
        outcome,
    );
    state.notes = cairn_core::internal::runs::batches::detached::call_notes(batch_request_id);
    let suspended = match batch_row(&db, batch_request_id).await {
        Some(outer) => take_over_batch_call(orch, &db, &outer, state).await,
        None => match suspend_fresh(orch, request, sent_payload, ctx, &db, state.clone()).await {
            Ok(()) => Ok(()),
            Err(error) => match batch_row(&db, batch_request_id).await {
                Some(outer) => take_over_batch_call(orch, &db, &outer, state).await,
                None => Err(error),
            },
        },
    };
    if let Err(error) = suspended {
        return ItemOutcome::failed(header, error);
    }
    ItemOutcome { header, body: "MCP call suspended; the same run call remains pending and will resume when the external operation completes.".into(), succeeded: true, exit_code: None, ended: cairn_common::read::RunItemEnd::Exited, suspended: true, images: Vec::new(), tracked_modifications: None, data: None, whole: false }
}

fn continuation_state(
    server: String,
    session_key: String,
    config: cairn_core::config::mcp_servers::McpServerConfig,
    tool: String,
    arguments: serde_json::Value,
    timeout_ms: Option<u32>,
    outcome: McpCallOutcome,
) -> cairn_core::internal::runs::mcp_continuation::McpContinuationState {
    use cairn_core::internal::runs::mcp_continuation::{self, McpContinuationState};
    let mut state = McpContinuationState {
        server,
        session_key,
        config,
        tool,
        arguments,
        request_state: None,
        timeout_ms,
        pending_operation: None,
        pending_input_requests: None,
        task_input_pending: false,
        mrtr_round: 0,
        pending_prompt_id: None,
        task: None,
        next_poll_at_ms: None,
        notes: Vec::new(),
        deadline_ms: Some(
            chrono::Utc::now()
                .timestamp_millis()
                .saturating_add(mcp_continuation::DEFAULT_CONTINUATION_TTL_MS),
        ),
    };
    match outcome {
        McpCallOutcome::InputRequired {
            input_requests,
            request_state,
        } => {
            state.pending_input_requests = Some(input_requests);
            state.request_state = request_state;
        }
        McpCallOutcome::Task {
            task_id,
            poll_interval_ms,
            ttl_ms,
        } => {
            mcp_continuation::set_task(
                &mut state,
                task_id,
                poll_interval_ms.unwrap_or(500),
                chrono::Utc::now().timestamp_millis(),
                ttl_ms,
            );
        }
        McpCallOutcome::Complete(_) => unreachable!(),
    }
    state
}

async fn batch_row(
    db: &cairn_core_base::storage::LocalDb,
    request_id: Option<&str>,
) -> Option<cairn_core::internal::runs::durable_suspend::Record> {
    let request_id = request_id?;
    cairn_core::internal::runs::durable_suspend::pending_run_batch_wait(db, request_id)
        .await
        .unwrap_or_else(|error| {
            log::warn!("could not read run batch {request_id}'s durable row: {error}");
            None
        })
}

async fn take_over_batch_call(
    orch: &Orchestrator,
    db: &cairn_core_base::storage::LocalDb,
    outer: &cairn_core::internal::runs::durable_suspend::Record,
    state: cairn_core::internal::runs::mcp_continuation::McpContinuationState,
) -> Result<(), String> {
    use cairn_core::internal::runs::durable_suspend::{self, Condition};
    let deadline = state.deadline_ms;
    durable_suspend::take_over_run_batch(
        orch,
        db,
        outer,
        Condition::McpContinuation { state },
        deadline,
    )
    .await
    .map(|_| ())
}

async fn suspend_fresh(
    orch: &Orchestrator,
    request: &McpCallbackRequest,
    sent_payload: &serde_json::Value,
    ctx: &RunContext,
    db: &cairn_core_base::storage::LocalDb,
    state: cairn_core::internal::runs::mcp_continuation::McpContinuationState,
) -> Result<(), String> {
    use cairn_core::internal::runs::durable_suspend::{self, Condition, Record};
    let Some(turn_id) = durable_suspend::suspending_turn_id(orch, db, &ctx.run_id).await else {
        return Err("MCP continuation requires an active turn".into());
    };
    let tool_use_id =
        continuation_tool_use_id(db, &ctx.run_id, &turn_id, request, sent_payload).await?;
    let Ok(Some(session_id)) = durable_suspend::run_session(db, &ctx.run_id).await else {
        return Err("MCP continuation requires an active session".into());
    };
    let deadline = state.deadline_ms;
    let record = Record {
        id: cairn_common::ids::mint_child(&ctx.run_id),
        job_id: ctx.job_id.clone(),
        run_id: ctx.run_id.clone(),
        session_id,
        turn_id,
        tool_use_id,
        condition: Condition::McpContinuation { state },
        deadline,
        created: chrono::Utc::now().timestamp_millis(),
    };
    durable_suspend::suspend(orch, db, &record)
        .await
        .map(|_| ())
}

async fn continuation_tool_use_id(
    db: &cairn_core_base::storage::LocalDb,
    run_id: &str,
    turn_id: &str,
    request: &McpCallbackRequest,
    sent_payload: &serde_json::Value,
) -> Result<String, String> {
    use cairn_core::internal::runs::tool_use_correlation::Claim;
    if let Some(id) = request.tool_use_id.clone() {
        return Ok(id);
    }
    match super::claim_batch_tool_use_id(db, run_id, turn_id, sent_payload).await {
        Claim::One(id) => Ok(id),
        Claim::None => {
            Err("Could not correlate MCP continuation with its original run call".into())
        }
        Claim::Ambiguous(_) => {
            Err("MCP continuation matched several original run calls ambiguously".into())
        }
    }
}

async fn run_repl_send(
    orch: &Orchestrator,
    run_context: Option<&RunContext>,
    header: String,
    slug: String,
    code: String,
    timeout: Option<u32>,
    lang: cairn_core::internal::callback::repl_lang::ReplLang,
) -> ItemOutcome {
    use crate::repl::send;
    use cairn_core::internal::execution::repl::{ReplExchangeStatus, ReplOrigin};

    let Some(ctx) = run_context else {
        return ItemOutcome::failed(
            header,
            "A REPL send needs a node context and cannot run without an execution run context.",
        );
    };

    let timeout_ms =
        super::clamp_host_item_timeout_ms(timeout).unwrap_or(super::MAX_HOST_ITEM_TIMEOUT_MS);
    match send::send_recorded(
        orch,
        &ctx.job_id,
        &slug,
        &code,
        Duration::from_millis(timeout_ms as u64),
        ReplOrigin::Agent,
        Some(lang),
    )
    .await
    {
        Err(message) => ItemOutcome::failed(header, message),
        Ok(exchange) => match exchange.status {
            ReplExchangeStatus::Success | ReplExchangeStatus::Error => {
                let mut body = String::new();
                let mut push = |section: &str| {
                    if section.is_empty() {
                        return;
                    }
                    if !body.is_empty() {
                        body.push('\n');
                    }
                    body.push_str(section);
                };
                if let Some(value) = exchange.value.as_deref() {
                    push(value);
                }
                if let Some(stdout) = exchange.stdout.as_deref() {
                    push(stdout);
                }
                if let Some(stderr) = exchange.stderr.as_deref() {
                    push(&format!("stderr:\n{stderr}"));
                }
                if let Some(note) = exchange.note.as_deref() {
                    push(&format!("note: {note}"));
                }
                if let Some(error) = exchange.error.as_deref() {
                    push(error);
                }
                ItemOutcome {
                    header,
                    body,
                    succeeded: matches!(exchange.status, ReplExchangeStatus::Success),
                    exit_code: None,
                    ended: cairn_common::read::RunItemEnd::Exited,
                    suspended: false,
                    images: Vec::new(),
                    tracked_modifications: None,
                    data: None,
                    whole: false,
                }
            }
            _ => ItemOutcome::failed(
                header,
                exchange
                    .error
                    .unwrap_or_else(|| format!("REPL '{slug}' send failed.")),
            ),
        },
    }
}

pub(super) fn append_exit_code(body: &mut String, code: i32) {
    if code == 0 {
        return;
    }
    if !body.is_empty() {
        body.push_str("\n\n");
    }
    body.push_str(&format!("Exit code: {code}"));
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test(flavor = "multi_thread")]
    async fn a_continuation_claims_the_call_it_was_sent_as_not_its_expansion() {
        let orch = cairn_core::internal::runs::batches::testing::env().await;
        let db = &orch.db.local;
        let sent = serde_json::json!({
            "commands": [{"target": "cairn:~/tools/lookup", "payload": {"args_json": {"q": "x"}}}]
        });
        let expanded = serde_json::json!({
            "commands": [{"target": "cairn://mcp/deepwiki/ask", "description": "lookup"}]
        });
        let data =
            serde_json::json!({"toolUses": [{"name": "run", "id": "call_1", "input": sent}]});
        db.execute(
            "INSERT INTO events(id,run_id,session_id,turn_id,sequence,timestamp,event_type,data,created_at)
             VALUES('assistant','run-1','session-1','pred-turn',1,1,'assistant',?1,1)",
            (data.to_string(),),
        )
        .await
        .unwrap();
        let request = McpCallbackRequest {
            run_id: Some("run-1".into()),
            tool: "run".into(),
            payload: expanded.clone(),
            ..Default::default()
        };

        assert_eq!(
            continuation_tool_use_id(db, "run-1", "pred-turn", &request, &sent).await,
            Ok("call_1".into())
        );
        assert!(
            continuation_tool_use_id(db, "run-1", "pred-turn", &request, &expanded)
                .await
                .is_err(),
            "the expansion is not what the transcript recorded"
        );
    }

    #[test]
    fn only_items_whose_checkpoint_went_unanswered_are_recorded_from_the_result() {
        let item = |header: &str, exit: i32, unrecorded: Option<&str>| {
            serde_json::from_value::<cairn_common::executor_protocol::ProcessBatchItemOutcome>(
                serde_json::json!({
                    "header": header, "body": "", "succeeded": exit == 0, "suspended": false,
                    "exitCode": exit, "startedAtUnixMs": 0, "finishedAtUnixMs": 1,
                    "durationMs": 1, "unrecordedCacheCheckpoint": unrecorded,
                }),
            )
            .unwrap()
        };
        let items = [
            item("bun run check", 1, Some("runner callback timed out")),
            item("echo acknowledged", 0, None),
        ];

        assert_eq!(
            missed_cache_checkpoints(&items).collect::<Vec<_>>(),
            [("bun run check", Some(1))]
        );
    }

    #[test]
    fn a_refused_item_is_offered_the_request_with_no_sandbox() {
        use cairn_common::executor_protocol::{ProcessBatchItemOutcome, ProfileRefusalSignature};
        let outcome = |body: &str, refusal: Option<serde_json::Value>| {
            let mut item = serde_json::json!({
                "header": "cmd", "body": body, "succeeded": false, "suspended": false,
                "exitCode": 1, "startedAtUnixMs": 1, "finishedAtUnixMs": 2, "durationMs": 1
            });
            if let Some(refusal) = refusal {
                item["profileRefusal"] = refusal;
            }
            serde_json::from_value::<ProcessBatchItemOutcome>(item).unwrap()
        };
        for (signature, line) in [
            (
                ProfileRefusalSignature::CannotRunWhileSandboxed,
                "log: Cannot run while sandboxed",
            ),
            (
                ProfileRefusalSignature::InvokedFromSandboxedProcess,
                "Trying to invoke brctl from a sandboxed process",
            ),
            (
                ProfileRefusalSignature::NotPermittedFromSandbox,
                "Operation not permitted from sandbox",
            ),
            (
                ProfileRefusalSignature::NestedSandboxApply,
                "sandbox-exec: sandbox_apply: Operation not permitted",
            ),
            (
                ProfileRefusalSignature::SetuidExec,
                "/bin/bash: /bin/ps: Operation not permitted",
            ),
        ] {
            let refusal = serde_json::to_value(cairn_common::executor_protocol::ProfileRefusal {
                signature,
                line: line.into(),
                tool: None,
            })
            .unwrap();
            let items = [outcome(line, Some(refusal))];
            let command = "echo a; refused-tool; echo b";
            let refused = profile_refused_commands(&items, &[Some(command.into())]);
            assert_eq!(refused, [(0, command.to_string())], "{signature:?}");
            let offer = cairn_core::internal::operator_requests::fenced_command::offer::offer_for(
                command,
                Some("studio"),
                false,
                Ok(()),
                false,
                true,
            );
            let line = offer.lines().find(|line| line.starts_with('{')).unwrap();
            let request: serde_json::Value = serde_json::from_str(line).unwrap();
            let payload = &request["changes"][0]["payload"];
            assert_eq!(payload["sandbox"], "none");
            assert!(cairn_core::internal::operator_requests::wait::split_filing(payload).is_ok());
            assert!(profile_refused_commands(&items, &[None]).is_empty());
        }
        let ordinary = [outcome("cat: /x: Operation not permitted", None)];
        assert!(profile_refused_commands(&ordinary, &[Some("cat /x".into())]).is_empty());
        assert_eq!(ordinary[0].profile_refusal, None);
    }

    fn link(uri: &str) -> McpResourceDef {
        McpResourceDef {
            uri: uri.to_string(),
            ..McpResourceDef::default()
        }
    }

    #[test]
    fn a_reference_with_no_usable_address_is_never_advertised_as_readable() {
        let withheld = McpResourceDef {
            uri: "data:application/pdf;base64,QUJD".to_string(),
            uri_truncated: true,
            ..McpResourceDef::default()
        };
        let body = append_link_affordance(
            "one of each".to_string(),
            &[link("https://files.example/ok.pdf"), withheld],
            "bmd",
        );
        assert!(
            body.contains("  - read: cairn://mcp/bmd/https://files.example/ok.pdf"),
            "{body}"
        );
        assert!(!body.contains("data:application/pdf"), "{body}");
    }

    #[test]
    fn link_affordance_is_a_fixed_size_footer_and_absent_without_links() {
        let untouched = append_link_affordance("plain text".to_string(), &[], "bmd");
        assert_eq!(untouched, "plain text");

        let many: Vec<McpResourceDef> = (0..500)
            .map(|n| link(&format!("https://files.example/{n}.bin")))
            .collect();
        let body = append_link_affordance(String::new(), &many, "bmd");
        assert_eq!(body.matches("  - read: ").count(), MAX_LINK_ADDRESSES);
    }
}
