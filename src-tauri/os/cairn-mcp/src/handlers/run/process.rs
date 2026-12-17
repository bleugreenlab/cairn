use super::output::{strip_streamable_tail, OutputTail};
use super::sandbox_policy::{resolve_run_confinement, RunConfinement};
use super::types::{
    ItemOutcome, McpCallSpec, McpRoute, RunCompletePayload, RunOutputPayload, RunSpec,
};
use cairn_common::executor_protocol::{CrossingAccess, CrossingRerun};
use cairn_common::shell_words::command_for_classification;
use cairn_core::config::mcp_servers::McpServerConfigExt;
use cairn_core::internal::callback::types::McpCallbackRequest;
#[cfg(test)]
use cairn_core::internal::execution::cache::missed_cache_checkpoints;
use cairn_core::internal::execution::cache::record_cache_checkpoint;
use cairn_core::internal::gateway::{McpCallOutcome, McpResourceDef};
use cairn_core::internal::orchestrator::Orchestrator;
use cairn_core::internal::runs::batches::settlement::append_withheld_login;
#[cfg(test)]
use cairn_core::internal::runs::batches::settlement::profile_refused_commands;
use cairn_core::models::Fence;
use cairn_core_base::run_context::RunContext;
use cairn_core_base::services::{sandbox, SpawnConfig};
#[cfg(test)]
use cairn_core_base::storage::LocalDb;
use cairn_uri::CairnResource;
use std::io::{BufRead, BufReader};
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::Duration;
use uuid::Uuid;

struct ExecOutput {
    stdout: String,
    stderr: String,
    exit_code: Option<i32>,
    timed_out: bool,
    denial: Option<(sandbox::SandboxDenial, CrossingRerun)>,
    credential_refused: bool,
    withheld_login: Option<&'static cairn_common::signed_in_tool::SignedInTool>,
    profile_refusal: Option<(cairn_common::executor_protocol::ProfileRefusal, String)>,
    host_temp_note: Option<String>,
}

const NON_INTERACTIVE_PAGER: &str = "cat";

use cairn_core::internal::runs::batches::sandbox_policy::READ_ONLY_CHECKOUT_DENIAL;

fn apply_non_interactive_pager_env(mut config: SpawnConfig) -> SpawnConfig {
    config = config.env("GIT_PAGER", NON_INTERACTIVE_PAGER);
    config.env("PAGER", NON_INTERACTIVE_PAGER)
}

fn strip_dev_instance_routing_env(mut config: SpawnConfig) -> SpawnConfig {
    for key in cairn_core::internal::env::DEV_INSTANCE_ROUTING_ENV {
        config = config.env_remove(key);
    }
    config
}

async fn run_model_door(
    orch: &Orchestrator,
    run_context: Option<&RunContext>,
    header: String,
    door: cairn_common::run_contract::ModelDoor,
    args: serde_json::Value,
    timeout: Option<u32>,
    interrupt: Option<&cairn_core::responses::InvocationInterrupt>,
) -> ItemOutcome {
    use cairn_common::run_contract::ModelDoor;
    let mut outcome = match door {
        ModelDoor::Decide => run_decide(orch, run_context, header, args, timeout).await,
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
    match tokio::time::timeout(
        bound.limit,
        orch.decide_named_until(project_id, request, deadline),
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

    let (shell, flag) = if cfg!(windows) {
        ("cmd.exe", "/c")
    } else {
        ("bash", "-c")
    };

    let mut tail_transform: Option<OutputTail> = None;

    let (program, args, timeout, shell_command, stdin): (
        String,
        Vec<String>,
        Option<u32>,
        Option<String>,
        Option<String>,
    ) = match spec {
        RunSpec::Shell {
            admission: _,
            command,
            timeout,
            args,
        } => {
            let exec_command = match run_context.and_then(|_| strip_streamable_tail(&command)) {
                Some((stripped, tail)) => {
                    tail_transform = Some(tail);
                    stripped
                }
                None => command.clone(),
            };
            let mut shell_args = vec![flag.to_string(), exec_command];
            if !args.is_empty() {
                // WHY: bash -c binds the word after the command to $0, so a placeholder is reserved
                // and the invocation arguments start at $1.
                shell_args.push("cairn-procedure".to_string());
                shell_args.extend(args);
            }
            (shell.to_string(), shell_args, timeout, Some(command), None)
        }
        RunSpec::ModelDoor {
            door,
            args,
            timeout,
        } => {
            return run_model_door(orch, run_context, header, door, args, timeout, interrupt).await;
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
            return match cairn_core::responses::invoke(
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
            };
        }
        RunSpec::Script {
            admission: _,
            program,
            args,
            timeout,
            stdin,
        } => (program, args, timeout, None, stdin),
        RunSpec::McpCall(spec) => {
            return run_mcp_call(
                orch,
                request,
                run_context,
                batch_request_id,
                cwd,
                tool_use_id,
                header,
                *spec,
                interrupt,
            )
            .await;
        }
        RunSpec::ReplSend {
            slug,
            code,
            timeout,
            lang,
        } => {
            return run_repl_send(orch, run_context, header, slug, code, timeout, lang).await;
        }
    };

    let timeout_ms = super::clamp_run_item_timeout_ms(timeout);

    let mut exec = match execute_process(
        orch,
        cwd,
        tool_use_id,
        run_context,
        &program,
        &args,
        timeout_ms,
        shell_command.as_deref(),
        stdin.as_deref(),
        &[],
    )
    .await
    {
        Ok(exec) => exec,
        Err(e) => return ItemOutcome::failed(header, format!("Failed to spawn command: {e}")),
    };

    if exec.credential_refused {
        return ItemOutcome::failed(header, sandbox::OPERATOR_CREDENTIAL_REFUSAL);
    }
    if let Some((denial, rerun)) = exec.denial.take() {
        use cairn_core::internal::authorization::fence;
        if let sandbox::SandboxDenial::Path { path, .. } = &denial {
            if let Some(refusal) =
                cairn_core::internal::authorization::protected::read_refusal(&orch.config_dir, path)
            {
                return ItemOutcome::failed(header, refusal);
            }
        }
        if !cairn_core_base::jj::is_jj_dir(std::path::Path::new(cwd)) {
            let _ = denial;
            return ItemOutcome::failed(header, READ_ONLY_CHECKOUT_DENIAL);
        }
        // WHY: the config-document and credential refusal lives in `fence::raise_fence`,
        // which the fleet-relayed path shares, so it is not duplicated here.
        match fence::resolve_run_fence(orch, request).await {
            fence::RunFenceResolution::Resolved(run_id, fence_mode) => {
                let command = shell_command.as_deref().unwrap_or(&program);
                let denied_path = match &denial {
                    sandbox::SandboxDenial::Path { path, .. } => Some(path.as_path()),
                    sandbox::SandboxDenial::Command => None,
                };
                let reported =
                    sandbox::reported_denial_line(&format!("{}\n{}", exec.stdout, exec.stderr));
                let declared_check = match (denied_path, run_context) {
                    (None, Some(context)) => {
                        super::sandbox_policy::is_declared_check(
                            orch,
                            &context.project_id,
                            cwd,
                            command,
                        )
                        .await
                    }
                    _ => false,
                };
                let crossing = fence::Crossing::for_denied_item(
                    denied_path,
                    Some(&rerun),
                    &header,
                    command,
                    reported.as_deref(),
                )
                .with_item_stream(Some(tool_use_id.to_string()))
                .offering_request(
                    cairn_core::internal::fleet::desktop_executor(),
                    declared_check,
                )
                .with_call_notes(
                    cairn_core::internal::runs::batches::detached::call_notes(batch_request_id),
                );
                let mut origin = request.clone();
                if origin.tool_use_id.is_none() {
                    origin.tool_use_id = tool_use_id
                        .rsplit_once(':')
                        .map(|(call, _)| call.to_owned());
                }
                match fence::raise_fence(orch, &run_id, fence_mode, &origin, crossing).await {
                    fence::FenceDecision::Allow => {
                        let grant = match (denied_path, &rerun) {
                            (Some(path), CrossingRerun::Widened { access }) => {
                                (path.to_path_buf(), *access)
                            }
                            (_, CrossingRerun::Refused { reason }) => {
                                return ItemOutcome::failed(header, reason.clone())
                            }
                            (None, CrossingRerun::Widened { .. }) => {
                                return ItemOutcome::failed(header, sandbox::NO_PATH_RECOVERED)
                            }
                        };
                        match execute_process(
                            orch,
                            cwd,
                            tool_use_id,
                            run_context,
                            &program,
                            &args,
                            timeout_ms,
                            shell_command.as_deref(),
                            stdin.as_deref(),
                            std::slice::from_ref(&grant),
                        )
                        .await
                        {
                            Ok(e) => exec = e,
                            Err(e) => {
                                return ItemOutcome::failed(
                                    header,
                                    format!("Failed to spawn command: {e}"),
                                )
                            }
                        }
                    }
                    fence::FenceDecision::Deny(msg) => return ItemOutcome::failed(header, msg),
                    fence::FenceDecision::Unavailable(msg) => {
                        return ItemOutcome::failed(header, msg)
                    }
                    fence::FenceDecision::Suspended => {
                        return ItemOutcome {
                            header,
                            body: "Run suspended pending worktree fence approval; resume will \
                               continue once it is answered."
                                .to_string(),
                            succeeded: false,
                            exit_code: None,
                            ended: cairn_common::read::RunItemEnd::Exited,
                            suspended: true,
                            images: Vec::new(),
                            tracked_modifications: None,
                            data: None,
                            whole: false,
                        }
                    }
                }
            }
            fence::RunFenceResolution::Unavailable(error) => {
                return ItemOutcome::failed(header, error);
            }
            fence::RunFenceResolution::Ambient => {}
        }
    }

    if exec.credential_refused {
        return ItemOutcome::failed(header, sandbox::OPERATOR_CREDENTIAL_REFUSAL);
    }

    if let Some(tail) = &tail_transform {
        if !exec.timed_out {
            exec.stdout = tail.apply(&exec.stdout);
            exec.exit_code = Some(0);
        }
    }

    let succeeded = !exec.timed_out && exec.exit_code.is_none_or(|code| code == 0);

    if let Some(ref command) = shell_command {
        if !exec.timed_out {
            if let Some(ctx) = run_context {
                record_cache_checkpoint(orch, &ctx.job_id, command, exec.exit_code).await;
            }
        }
    }

    let mut body = format_exec_body(&exec, timeout_ms);
    if let Some(tool) = exec.withheld_login {
        append_withheld_login(
            &mut body,
            tool,
            shell_command.as_deref().map(|command| {
                cairn_core::internal::authorization::fence::withheld_login_offer(
                    orch,
                    cairn_core::internal::fleet::desktop_executor(),
                    command,
                )
            }),
        );
    } else if let (Some(_), Some(command)) = (&exec.profile_refusal, shell_command.as_deref()) {
        body.push_str("\n\n");
        body.push_str(
            &cairn_core::internal::authorization::fence::profile_refusal_offer(
                orch,
                cairn_core::internal::fleet::desktop_executor(),
                command,
            ),
        );
    }
    ItemOutcome {
        header,
        body,
        succeeded,
        exit_code: exec.exit_code,
        ended: super::types::process_ending(exec.timed_out, None),
        suspended: false,
        images: Vec::new(),
        tracked_modifications: None,
        data: None,
        whole: false,
    }
}

#[allow(clippy::too_many_arguments)]
async fn run_mcp_call(
    orch: &Orchestrator,
    request: &McpCallbackRequest,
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
    let instances =
        cairn_core::internal::project_services::supervisor::machine::instances(orch, &key);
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
        None => match suspend_fresh(orch, request, ctx, &db, state.clone()).await {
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
    ctx: &RunContext,
    db: &cairn_core_base::storage::LocalDb,
    state: cairn_core::internal::runs::mcp_continuation::McpContinuationState,
) -> Result<(), String> {
    use cairn_core::internal::runs::durable_suspend::{self, Condition, Record};
    use cairn_core::internal::runs::tool_use_correlation::Claim;
    let Some(turn_id) = durable_suspend::suspending_turn_id(orch, db, &ctx.run_id).await else {
        return Err("MCP continuation requires an active turn".into());
    };
    let tool_use_id = match request.tool_use_id.clone() {
        Some(id) => id,
        None => match super::claim_batch_tool_use_id(db, &ctx.run_id, &turn_id, &request.payload)
            .await
        {
            Claim::One(id) => id,
            Claim::None => {
                return Err(
                    "Could not correlate MCP continuation with its original run call".into(),
                )
            }
            Claim::Ambiguous(_) => {
                return Err(
                    "MCP continuation matched several original run calls ambiguously".into(),
                )
            }
        },
    };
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

fn format_exec_body(exec: &ExecOutput, timeout_ms: u32) -> String {
    let mut result = String::new();
    if exec.timed_out {
        result.push_str(&format!("Command timed out after {}ms\n\n", timeout_ms));
    }
    if !exec.stdout.is_empty() {
        result.push_str(&exec.stdout);
    }
    if !exec.stderr.is_empty() {
        if !result.is_empty() {
            result.push_str("\n\n");
        }
        result.push_str("stderr:\n");
        result.push_str(&exec.stderr);
    }
    if let Some(code) = exec.exit_code {
        append_exit_code(&mut result, code);
    }
    if let Some((_, note)) = exec
        .profile_refusal
        .as_ref()
        .filter(|_| exec.withheld_login.is_none())
    {
        result.push_str("\n\n");
        result.push_str(note);
    } else if let Some(note) = &exec.host_temp_note {
        result.push_str("\n\n");
        result.push_str(note);
    }
    result
}

pub(crate) async fn build_agent_spawn_config(
    orch: &Orchestrator,
    cwd: &str,
    run_context: Option<&RunContext>,
    program: &str,
    args: &[String],
    mut confinement: sandbox::Confinement,
) -> SpawnConfig {
    let job_scratch = match run_context {
        Some(ctx) => {
            let home_uri = cairn_core::internal::runs::batches::process_env::job_home_uri(
                orch,
                &ctx.run_id,
                &ctx.job_id,
            )
            .await;
            let scratch =
                cairn_core::scratch::ensure_job_scratch_dir(&ctx.job_id, home_uri.as_deref());
            Some((scratch, home_uri))
        }
        None => None,
    };
    if let (Some(policy), Some((scratch, _))) = (confinement.policy_mut(), &job_scratch) {
        policy.grant_tmpdir(scratch);
    }
    // WHY: no MCP credential is injected, because the machine secret speaks for no run.
    // WHY: `~/.cache/uv` is outside the fence's writable set, so uv uses Cairn's cache.
    let uv_cache_dir = cairn_core::internal::env::uv_cache_dir()
        .to_string_lossy()
        .into_owned();
    // WHY: SDK linking is best-effort, because most bun runs never import a Cairn package.
    if program == "bun" {
        if let Err(error) = cairn_core::runtime::install_sdk_for_checkout(std::path::Path::new(cwd))
        {
            log::warn!("could not install the Cairn runtime SDK for {cwd}: {error}");
        }
    }
    let mut spawn_config = SpawnConfig::new(program);
    for arg in args {
        spawn_config = spawn_config.arg(arg);
    }
    let mut spawn_config = strip_dev_instance_routing_env(apply_non_interactive_pager_env(
        spawn_config
            .cwd(cwd)
            // WHY: HOME is deliberately not overridden; gh, cargo, ssh and npm configs live there.
            .env("CAIRN_WORKTREE", cwd)
            .env(
                "CAIRN_CALLBACK_URL",
                &format!("http://127.0.0.1:{}/api/mcp", orch.mcp_callback_port),
            )
            .env("PATH", &cairn_core::internal::env::agent_shell_path())
            .env("UV_CACHE_DIR", &uv_cache_dir)
            .env(
                "CAIRN_HOME",
                &cairn_common::paths::cairn_home().to_string_lossy(),
            )
            .confinement(confinement),
    ));
    // WHY: `GIT_CEILING_DIRECTORIES` stops a bare git in a worktree cell from resolving
    // up to the `~/.cairn` HOME repository.
    for (k, v) in cairn_core_base::git::worktree_vcs::worktree_shell_vcs_env(
        &orch.config_dir,
        &orch.jj_binary_path,
        std::path::Path::new(cwd),
    ) {
        spawn_config = spawn_config.env(&k, &v);
    }
    // WHY: supervision and compile caching are independent policies, so the fence is ignored.
    for (k, v) in orch.build_service_client_env(std::path::Path::new(cwd)) {
        spawn_config = spawn_config.env(&k, &v);
    }
    if let Some(ctx) = run_context {
        spawn_config = spawn_config.env("CAIRN_RUN_ID", &ctx.run_id);
        if let Some((name, email)) = orch.resolve_git_identity_for_project(Some(&ctx.project_id)) {
            spawn_config = spawn_config
                .env("GIT_AUTHOR_NAME", &name)
                .env("GIT_AUTHOR_EMAIL", &email)
                .env("GIT_COMMITTER_NAME", &name)
                .env("GIT_COMMITTER_EMAIL", &email);
        }
    }
    if let Some((scratch, home_uri)) = job_scratch {
        // WHY: TMP and TEMP are set too, because some tools ignore TMPDIR.
        cairn_common::scratch::link_scratch_dependency_resolution(
            &scratch,
            std::path::Path::new(cwd),
        );
        let scratch = scratch.to_string_lossy().to_string();
        spawn_config = spawn_config
            .env("TMPDIR", &scratch)
            .env("TMP", &scratch)
            .env("TEMP", &scratch);
        if let Some(home_uri) = home_uri {
            spawn_config = spawn_config.env("CAIRN_HOME_URI", &home_uri);
        }
    }
    spawn_config
}

#[allow(clippy::too_many_arguments)]
async fn execute_process(
    orch: &Orchestrator,
    cwd: &str,
    tool_use_id: &str,
    run_context: Option<&RunContext>,
    program: &str,
    args: &[String],
    timeout_ms: u32,
    shell_command: Option<&str>,
    stdin: Option<&str>,
    approved: &[(std::path::PathBuf, CrossingAccess)],
) -> Result<ExecOutput, String> {
    // WHY: a host spawn carries the machine secret, which accepts any claimed run, so a
    // project service's batch must never reach this path.
    if let Some(ctx) = run_context {
        if orch.project_services.runs.get(&ctx.run_id).is_some() {
            return Err(format!(
                "refusing to spawn on the host for run {}: a project service's batches run only on an executor, under the run's own relay",
                ctx.run_id
            ));
        }
    }
    let services = &orch.services;
    let tool_use_id = tool_use_id.to_string();
    let inline_command_id = Uuid::new_v4().to_string();

    let checkout_kind = super::sandbox_policy::RunCheckout::infer(cwd);
    let mut run_confinement = resolve_run_confinement(
        orch,
        cwd,
        checkout_kind,
        run_context.map(|c| c.run_id.as_str()),
        run_context.map(|c| c.project_id.as_str()),
        shell_command.or(Some(program)),
    )
    .await;
    if !approved.is_empty() {
        let RunConfinement::Fenced { policy, .. } = &mut run_confinement else {
            return Err(
                "an approved fence crossing widens a fence policy, and this spawn has none".into(),
            );
        };
        for (path, access) in approved {
            policy.grant_crossing(path, *access)?;
        }
    }
    let fence_mode = run_confinement.fenced().map(|(_, fence)| fence);
    // WHY: denials are detected even under an exit-masking shell (`|| true`); the live
    // checkout is non-grantable, so detection cannot mint a grant.
    let command_scoped_fallback =
        checkout_kind.is_project_live() || matches!(fence_mode, Some(Fence::Ask));
    let sandboxed = fence_mode.is_some();
    let confinement = run_confinement.into_confinement();
    let floored = matches!(confinement, sandbox::Confinement::CredentialFloor);
    // WHY: the kernel violation log records only denials made while the watch runs, so
    // the watch must outlive the spawn.
    let _violation_watch = if sandboxed {
        tokio::task::spawn_blocking(sandbox::watch_violations)
            .await
            .ok()
    } else {
        None
    };
    let spawn_started = std::time::SystemTime::now();
    let applied_confinement = confinement.clone();

    let mut spawn_config =
        build_agent_spawn_config(orch, cwd, run_context, program, args, confinement).await;
    let spawn_tmpdir = spawn_config.env.get("TMPDIR").map(std::path::PathBuf::from);

    if stdin.is_some() {
        spawn_config = spawn_config.stdin(true);
    }

    let child = match services.process.spawn(spawn_config) {
        Ok(child) => Arc::new(Mutex::new(child)),
        Err(e) => return Err(format!("Failed to spawn command: {}", e)),
    };

    let (stdout, stderr, stdin_writer) = {
        let mut guard = match child.lock() {
            Ok(guard) => guard,
            Err(e) => return Err(format!("Failed to access command process: {}", e)),
        };
        (guard.take_stdout(), guard.take_stderr(), guard.take_stdin())
    };

    if let Some(ctx) = run_context {
        orch.pty_state.register_inline_command(
            ctx.run_id.clone(),
            inline_command_id.clone(),
            child.clone(),
        );
    }

    let stdout_content = Arc::new(Mutex::new(String::new()));
    let stderr_content = Arc::new(Mutex::new(String::new()));

    let stdout_handle = drain_host_pipe(
        stdout,
        "stdout",
        HostPipeSinks {
            content: stdout_content.clone(),
            emitter: services.emitter.clone(),
            run_id: run_context.map(|r| r.run_id.clone()),
            tool_use_id: tool_use_id.clone(),
        },
    );
    let stderr_handle = drain_host_pipe(
        stderr,
        "stderr",
        HostPipeSinks {
            content: stderr_content.clone(),
            emitter: services.emitter.clone(),
            run_id: run_context.map(|r| r.run_id.clone()),
            tool_use_id: tool_use_id.clone(),
        },
    );

    // WHY: stdin is written on a thread, because an inline write deadlocks when the child
    // fills stderr first.
    let stdin_writer_handle: Option<thread::JoinHandle<()>> = stdin_writer.map(|mut writer| {
        let payload = stdin.unwrap_or("").to_string();
        thread::spawn(move || {
            use std::io::Write as _;
            let _ = writer.write_all(payload.as_bytes());
            let _ = writer.flush();
        })
    });

    let guard = cairn_core_base::services::KillOnDrop::new(child.clone());
    let deadline = std::time::Instant::now() + Duration::from_millis(timeout_ms as u64);
    let mut timed_out = false;
    let mut exit_code = None;

    loop {
        let wait_result = {
            let mut g = match child.lock() {
                Ok(g) => g,
                Err(e) => return Err(format!("Failed to access command process: {}", e)),
            };
            g.try_wait()
        };

        match wait_result {
            Ok(Some(status)) => {
                exit_code = status.code();
                break;
            }
            Ok(None) => {
                if std::time::Instant::now() >= deadline {
                    timed_out = true;
                    break;
                }
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
            Err(e) => return Err(format!("Error waiting for process: {}", e)),
        }
    }

    if timed_out {
        let denial = if let Some(_ctx) = run_context {
            if sandboxed || floored {
                let partial = {
                    let o = captured(&stdout_content);
                    let e = captured(&stderr_content);
                    match (o.is_empty(), e.is_empty()) {
                        (false, false) => format!("{o}\n{e}"),
                        (false, true) => o,
                        (true, false) => e,
                        (true, true) => String::new(),
                    }
                };
                classify_host_denial(
                    &applied_confinement,
                    None,
                    &partial,
                    spawn_started,
                    command_scoped_fallback,
                    cwd,
                )
            } else {
                None
            }
        } else {
            None
        };
        let (denial, credential_refused, withheld_login, host_temp_note) =
            split_host_denial(&applied_confinement, denial, spawn_tmpdir.as_deref());
        if let Ok(mut child) = child.lock() {
            let _ = child.kill();
        }
        guard.disarm();
        if let Some(ctx) = run_context {
            orch.pty_state
                .unregister_inline_command(&ctx.run_id, &inline_command_id);
        }
        reap_readers_bounded(stdout_handle, stderr_handle, stdin_writer_handle).await;

        if let Some(ctx) = run_context {
            let _ = orch.services.emitter.emit(
                "run-complete",
                serde_json::to_value(RunCompletePayload {
                    run_id: ctx.run_id.clone(),
                    tool_use_id: tool_use_id.clone(),
                    exit_code: None,
                    timed_out: true,
                })
                .unwrap_or_default(),
            );
        }

        let stdout_str = captured(&stdout_content);
        let stderr_str = captured(&stderr_content);
        let profile_refusal = sandbox::explained_profile_refusal(
            &applied_confinement,
            None,
            &format!("{stdout_str}\n{stderr_str}"),
        );
        return Ok(ExecOutput {
            stdout: stdout_str,
            stderr: stderr_str,
            exit_code: None,
            timed_out: true,
            denial,
            credential_refused,
            withheld_login,
            profile_refusal,
            host_temp_note,
        });
    }

    guard.disarm();
    if let Some(ctx) = run_context {
        orch.pty_state
            .unregister_inline_command(&ctx.run_id, &inline_command_id);
    }

    reap_readers_bounded(stdout_handle, stderr_handle, stdin_writer_handle).await;

    if let Some(ctx) = run_context {
        let _ = orch.services.emitter.emit(
            "run-complete",
            serde_json::to_value(RunCompletePayload {
                run_id: ctx.run_id.clone(),
                tool_use_id: tool_use_id.clone(),
                exit_code,
                timed_out: false,
            })
            .unwrap_or_default(),
        );
    }

    let stdout_str = captured(&stdout_content);
    let stderr_str = captured(&stderr_content);

    let denial = if sandboxed || floored {
        let mut combined = match (stdout_str.is_empty(), stderr_str.is_empty()) {
            (false, false) => format!("{stdout_str}\n{stderr_str}"),
            (false, true) => stdout_str.clone(),
            (true, false) => stderr_str.clone(),
            (true, true) => String::new(),
        };
        let ssh_crossing = command_scoped_fallback
            && (shell_command.is_some_and(|command| {
                command_for_classification(command)
                    .trim_start()
                    .starts_with("ssh ")
            }) || std::path::Path::new(program)
                .file_name()
                .is_some_and(|name| name == "ssh"));
        if ssh_crossing && exit_code != Some(0) {
            combined.push_str("\nPermission denied while reading SSH credentials");
        }
        classify_host_denial(
            &applied_confinement,
            exit_code,
            &combined,
            spawn_started,
            command_scoped_fallback,
            cwd,
        )
    } else {
        None
    };
    let (denial, credential_refused, withheld_login, host_temp_note) =
        split_host_denial(&applied_confinement, denial, spawn_tmpdir.as_deref());
    let profile_refusal = sandbox::explained_profile_refusal(
        &applied_confinement,
        exit_code,
        &format!("{stdout_str}\n{stderr_str}"),
    );

    Ok(ExecOutput {
        stdout: stdout_str,
        stderr: stderr_str,
        exit_code,
        timed_out: false,
        denial,
        credential_refused,
        withheld_login,
        profile_refusal,
        host_temp_note,
    })
}

enum HostDenial {
    OperatorCredential,
    WithheldLogin(&'static cairn_common::signed_in_tool::SignedInTool),
    HostTemp(sandbox::HostTempDenial),
    Fence(sandbox::SandboxDenial),
}

// WHY: the kernel-log lookup misses some denials, so credential reads are also
// matched by the paths the output names.
fn classify_host_denial(
    confinement: &sandbox::Confinement,
    exit_code: Option<i32>,
    output: &str,
    since: std::time::SystemTime,
    command_scoped_fallback: bool,
    cwd: &str,
) -> Option<HostDenial> {
    let cwd = Some(std::path::Path::new(cwd));
    let Some(policy) = confinement.policy() else {
        return sandbox::detect_credential_floor_denial(output, cwd)
            .map(|_| HostDenial::OperatorCredential);
    };
    let detected = sandbox::detect_denial(
        exit_code,
        output,
        Some(&policy.violation_tag),
        since,
        command_scoped_fallback,
    );
    if detected
        .as_ref()
        .and_then(|denial| sandbox::credential_denial(output, cwd, Some(denial)))
        .is_some()
    {
        return Some(HostDenial::OperatorCredential);
    }
    if let Some(tool) =
        sandbox::withheld_login_denial(confinement, exit_code, output, cwd, detected.as_ref())
    {
        return Some(HostDenial::WithheldLogin(tool));
    }
    if let Some(answered) = sandbox::host_temp_denial(policy, detected.as_ref(), output, since) {
        return Some(HostDenial::HostTemp(answered));
    }
    detected.map(HostDenial::Fence)
}

#[allow(clippy::type_complexity)]
fn split_host_denial(
    confinement: &sandbox::Confinement,
    denial: Option<HostDenial>,
    tmpdir: Option<&std::path::Path>,
) -> (
    Option<(sandbox::SandboxDenial, CrossingRerun)>,
    bool,
    Option<&'static cairn_common::signed_in_tool::SignedInTool>,
    Option<String>,
) {
    match denial {
        Some(HostDenial::OperatorCredential) => (None, true, None, None),
        Some(HostDenial::WithheldLogin(tool)) => (None, false, Some(tool), None),
        Some(HostDenial::HostTemp(answered)) => (None, false, None, Some(answered.refusal(tmpdir))),
        Some(HostDenial::Fence(denial)) => {
            let rerun = match &denial {
                sandbox::SandboxDenial::Path { path, operation } => {
                    sandbox::bounded_rerun(confinement.policy(), Some(path), operation.as_deref())
                }
                sandbox::SandboxDenial::Command => {
                    sandbox::bounded_rerun(confinement.policy(), None, None)
                }
            };
            (Some((denial, rerun)), false, None, None)
        }
        None => (None, false, None, None),
    }
}

fn captured(buffer: &Arc<Mutex<String>>) -> String {
    let mut text = buffer.lock().unwrap().clone();
    if text.ends_with('\n') {
        text.pop();
    }
    text
}

struct HostPipeSinks {
    content: Arc<Mutex<String>>,
    emitter: Arc<dyn cairn_core_base::services::EventEmitter>,
    run_id: Option<String>,
    tool_use_id: String,
}

// WHY: one scrubber spans the whole pipe, because a secret containing a newline would
// escape a per-line pass.
fn drain_host_pipe<R: std::io::Read + Send + 'static>(
    pipe: Option<R>,
    stream: &'static str,
    sinks: HostPipeSinks,
) -> thread::JoinHandle<()> {
    thread::spawn(move || {
        let Some(pipe) = pipe else { return };
        let mut scrubber = cairn_core::internal::security::StreamingScrubber::new();
        let publish = |settled: Vec<u8>| {
            if settled.is_empty() {
                return;
            }
            let text = String::from_utf8_lossy(&settled).into_owned();
            sinks.content.lock().unwrap().push_str(&text);
            if let Some(run_id) = sinks.run_id.as_ref() {
                let _ = sinks.emitter.emit(
                    "run-output",
                    serde_json::to_value(RunOutputPayload {
                        run_id: run_id.clone(),
                        tool_use_id: sinks.tool_use_id.clone(),
                        chunk: text,
                        stream: stream.to_string(),
                        started_ms: None,
                    })
                    .unwrap_or_default(),
                );
            }
        };
        let reader = BufReader::new(pipe);
        for line in reader.lines().map_while(Result::ok) {
            publish(scrubber.push(format!("{line}\n").as_bytes()));
        }
        publish(scrubber.flush());
    })
}

// WHY: a setsid escapee can hold a pipe write end open forever, so the 2 s ceiling
// abandons the readers.
async fn reap_readers_bounded(
    stdout_handle: thread::JoinHandle<()>,
    stderr_handle: thread::JoinHandle<()>,
    stdin_handle: Option<thread::JoinHandle<()>>,
) {
    let _ = tokio::time::timeout(
        Duration::from_secs(2),
        tokio::task::spawn_blocking(move || {
            let _ = stdout_handle.join();
            let _ = stderr_handle.join();
            if let Some(h) = stdin_handle {
                let _ = h.join();
            }
        }),
    )
    .await;
}

#[cfg(test)]
mod tests {
    use super::*;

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
    fn withheld_login_host_completion_never_produces_a_crossing() {
        let cwd = std::env::temp_dir();
        let confinement =
            sandbox::Confinement::Fenced(sandbox::SandboxPolicy::for_run(&cwd, &[], Vec::new()));
        let home = cairn_common::paths::os_home_dir().expect("OS home");
        let named = format!(
            "failed to read configuration:  open {}/.config/gh/config.yml: operation not permitted\ngh_exit=1",
            home.display(),
        );
        for (exit, output, fallback) in [
            (0, named.as_str(), false),
            (0, named.as_str(), true),
            (1, "You are not logged into any GitHub hosts", false),
            (128, "fatal: could not read Username for 'https://github.com': terminal prompts disabled", false),
        ] {
            let classified = classify_host_denial(
                &confinement, Some(exit), output, std::time::SystemTime::now(),
                fallback, cwd.to_str().unwrap(),
            );
            let (crossing, credential, login, host_temp) =
                split_host_denial(&confinement, classified, None);
            assert!(crossing.is_none());
            assert!(!credential);
            assert!(host_temp.is_none(), "{output}");
            assert_eq!(login.map(|tool| tool.provider), Some("github"), "{output}");
        }
    }

    async fn real_spawn_orchestrator() -> Orchestrator {
        use cairn_core_base::db::DbState;
        use cairn_core_base::services::testing::TestServicesBuilder;
        use cairn_core_base::storage::SearchIndex;

        cairn_common::scratch::testing::pin_private_root();
        let root = tempfile::tempdir().unwrap().keep();
        let db = LocalDb::open_migrated_for_test(root.join("orch.db"))
            .await
            .unwrap();
        let search = Arc::new(SearchIndex::open_or_create(root.join("search")).unwrap());
        let services = TestServicesBuilder::new()
            .with_process(cairn_core_base::services::RealProcessSpawner)
            .build();
        Orchestrator::builder(
            Arc::new(DbState::new(Arc::new(db), search)),
            Arc::new(services),
            root.join("config"),
            cairn_core::surface_testing::surface_ports(),
        )
        .build()
    }

    async fn run_command_item(orch: &Orchestrator, command: &str) -> ItemOutcome {
        let cwd = std::env::temp_dir().to_string_lossy().into_owned();
        let request = McpCallbackRequest {
            answer_bound_ms: None,
            thread_id: None,
            cwd: cwd.clone(),
            run_id: None,
            tool: "run".to_string(),
            tool_use_id: None,
            payload: serde_json::json!({}),
            origin: None,
            callback_id: None,
        };
        let item: super::super::types::RunItem =
            serde_json::from_value(serde_json::json!({ "command": command })).unwrap();
        let (header, spec) =
            super::super::resolve::resolve_run_item(orch, &request, None, &item).await;
        run_one(
            orch, &request, &cwd, "tool-use", None, None, header, spec, None,
        )
        .await
    }

    #[cfg(unix)]
    #[tokio::test(flavor = "multi_thread")]
    async fn a_command_item_executes_exactly_as_written() {
        if cairn_sandbox::skip_without_nested_sandbox("a_command_item_executes_exactly_as_written")
        {
            return;
        }
        let orch = real_spawn_orchestrator().await;
        for (command, expected) in [
            ("bash -c 'echo a' && echo 'b   c'", "a\nb   c"),
            ("sh -c \"echo x\" | tr x y", "y"),
            ("sh -c 'echo $0'", "sh"),
        ] {
            let outcome = run_command_item(&orch, command).await;
            assert!(outcome.succeeded, "{command}: {}", outcome.body);
            assert_eq!(outcome.header, command);
            assert_eq!(outcome.body.trim_end(), expected, "{command}");
        }

        let outcome = run_command_item(&orch, "bash -c 'echo $BASH_VERSION'").await;
        assert!(outcome.succeeded, "{}", outcome.body);
        assert!(!outcome.body.trim().is_empty(), "bash reports its version");
    }

    #[test]
    fn a_setuid_refusal_note_follows_the_untouched_output_and_exit_code() {
        let exec = ExecOutput {
            stdout: String::new(),
            stderr: "/bin/bash: /bin/ps: Operation not permitted".into(),
            exit_code: Some(126),
            timed_out: false,
            denial: None,
            credential_refused: false,
            withheld_login: None,
            profile_refusal: Some((
                cairn_common::executor_protocol::ProfileRefusal {
                    signature: cairn_common::executor_protocol::ProfileRefusalSignature::SetuidExec,
                    line: "/bin/bash: /bin/ps: Operation not permitted".into(),
                    tool: Some("/bin/ps".into()),
                },
                "Cairn: the floor refused `/bin/ps`.".into(),
            )),
            host_temp_note: None,
        };
        assert_eq!(
            format_exec_body(&exec, 1_000),
            "stderr:\n/bin/bash: /bin/ps: Operation not permitted\n\nExit code: 126\n\nCairn: the floor refused `/bin/ps`."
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
