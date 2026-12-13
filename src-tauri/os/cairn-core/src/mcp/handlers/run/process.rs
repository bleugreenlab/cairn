//! Process execution: spawn, stream, timeout, promote-to-terminal, MCP-call
//! proxying and checkpoint-result caching.

use super::output::{strip_streamable_tail, OutputTail};
use super::sandbox_policy::{resolve_run_confinement, RunConfinement};
use super::types::{
    ItemOutcome, McpCallSpec, McpRoute, RunCompletePayload, RunOutputPayload, RunSpec,
};
use crate::config::mcp_servers::McpServerConfigExt;
use crate::mcp::gateway::{McpCallOutcome, McpResourceDef};
use crate::mcp::handlers::{normalize_command, RunContext};
use crate::mcp::types::McpCallbackRequest;
use crate::models::Fence;
use crate::orchestrator::Orchestrator;
use crate::services::{sandbox, SpawnConfig};
use crate::storage::{LocalDb, RowExt};
use cairn_common::executor_protocol::{CrossingAccess, CrossingRerun};
use cairn_common::shell_words::command_for_classification;
use cairn_uri::CairnResource;
use std::io::{BufRead, BufReader};
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::Duration;
use uuid::Uuid;

/// Raw process result before body formatting.
struct ExecOutput {
    stdout: String,
    stderr: String,
    exit_code: Option<i32>,
    timed_out: bool,
    /// A kernel sandbox denial detected after execution (drives the fence), and
    /// what approving it would give the rerun under this spawn's policy.
    denial: Option<(sandbox::SandboxDenial, CrossingRerun)>,
    /// Whether the operator credential boundary refused the command, which is
    /// answered with its own refusal and never adjudicated.
    credential_refused: bool,
    withheld_login: Option<&'static cairn_common::signed_in_tool::SignedInTool>,
    /// The refusal the spawn's macOS profile made (a tool that will not run
    /// inside any profile), and its note, appended after the output (see
    /// `sandbox::explained_profile_refusal`).
    profile_refusal: Option<(cairn_common::executor_protocol::ProfileRefusal, String)>,
    /// The answer to a write under `/tmp`, naming this spawn's `$TMPDIR`,
    /// appended after the output instead of adjudicating a crossing (see
    /// `sandbox::host_temp_refusal`).
    host_temp_note: Option<String>,
}

/// Default pager used for agent-launched commands.
///
/// Inline `run` commands are non-interactive: stdout/stderr are piped and there
/// is no terminal for a pager such as `less` to read from. Git falls back to the
/// configured pager even for common inspection commands (`git diff`, `git log`),
/// so force pager-aware tools to stream to stdout unless the command explicitly
/// overrides the env itself (for example `PAGER=less git log`).
const NON_INTERACTIVE_PAGER: &str = "cat";

pub(crate) const READ_ONLY_CHECKOUT_DENIAL: &str = "This command tried to write the project's own checkout on this machine, which is read-only for agents — the write was blocked by the kernel sandbox, and nothing was left behind. Make the change in your own working directory instead: `write` for file edits, or a `run` batch carrying a `commit_msg`.";

fn apply_non_interactive_pager_env(mut config: SpawnConfig) -> SpawnConfig {
    config = config.env("GIT_PAGER", NON_INTERACTIVE_PAGER);
    config.env("PAGER", NON_INTERACTIVE_PAGER)
}

/// Strip the dev-instance build-target routing env from a worktree command's
/// spawn config (see [`crate::env::DEV_INSTANCE_ROUTING_ENV`]).
///
/// A host orchestrator launched by `bun dev:instance` carries `CAIRN_INSTANCE=1`
/// plus a derived `CARGO_TARGET_DIR` pointing at the single shared dev target
/// dir. Command spawns inherit that env wholesale, so without this strip every
/// worktree's cargo checks route into the one shared dir and concurrent
/// worktrees corrupt each other's build-script `OUT_DIR` (CAIRN-2533). Removing
/// both keys restores the design's per-worktree `src-tauri/target`. This one
/// seam covers both check cadences (sandboxed when:write and turn-end
/// when:review) and the agent's own `run` cargo, since all route through
/// `execute_process`.
fn strip_dev_instance_routing_env(mut config: SpawnConfig) -> SpawnConfig {
    for key in crate::env::DEV_INSTANCE_ROUTING_ENV {
        config = config.env_remove(key);
    }
    config
}

/// Answer a model-door item (`cairn://models/<verb>`) in the caller's project
/// scope (the workspace's, outside a run).
async fn run_model_door(
    orch: &Orchestrator,
    run_context: Option<&RunContext>,
    header: String,
    door: cairn_common::run_contract::ModelDoor,
    args: serde_json::Value,
    timeout: Option<u32>,
    interrupt: Option<&crate::responses::InvocationInterrupt>,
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

/// Answer a `cairn://models/complete` item. Like a response item, it runs to
/// its own bound up to the run ceiling (its batch suspends past the grace
/// window), and the bound and any interruption are enforced inside the
/// invocation so the call is always journaled.
async fn run_complete(
    orch: &Orchestrator,
    run_context: Option<&RunContext>,
    header: String,
    args: serde_json::Value,
    timeout: Option<u32>,
    interrupt: Option<&crate::responses::InvocationInterrupt>,
) -> ItemOutcome {
    let project_id = run_context.map(|context| context.project_id.clone());
    let caller = match run_context {
        Some(context)
            if crate::execution::jobs::is_workflow_agent_config(
                context.agent_config_id.as_deref(),
            ) =>
        {
            crate::responses::ResponseCaller::Workflow {
                label: context.job_name.clone(),
                run_id: context.run_id.clone(),
                project_id: project_id.clone(),
                project_path: None,
            }
        }
        Some(context) => crate::responses::ResponseCaller::Agent {
            label: context.job_name.clone(),
            run_id: context.run_id.clone(),
            project_id: project_id.clone(),
            project_path: None,
        },
        None => crate::responses::ResponseCaller::Internal {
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

/// Answer a `cairn://models/decide` item, bounded by the item's timeout under
/// the host-item cap.
///
/// The facet's decide takes no cancel token, so a timeout releases the
/// caller at once and the abandoned provider call ends within its own bounds.
/// Decisions keep no invocation journal, so there is no row to write for one.
async fn run_decide(
    orch: &Orchestrator,
    run_context: Option<&RunContext>,
    header: String,
    args: serde_json::Value,
    timeout: Option<u32>,
) -> ItemOutcome {
    let request: crate::orchestrator::DecideRequest = match serde_json::from_value(args) {
        Ok(request) => request,
        Err(error) => {
            return ItemOutcome::failed(
                header,
                format!(
                    "cairn://models/decide takes {{model, input, questions, provider?, requirements?}} in payload.args_json: {error}. Read cairn://models/decide for the shape."
                ),
            )
        }
    };
    let bound = super::host_item_bound(timeout);
    let project_id = run_context.map(|context| context.project_id.as_str());
    match tokio::time::timeout(bound.limit, orch.decide_named(project_id, request)).await {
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

/// Run a single resolved item: execute it, format its body, and (for shell
/// items only) cache checkpoint results and auto-push on `git commit`.
///
/// `batch_request_id` names the batch the item runs in, whose durable row (if
/// it has one) answers for the call an MCP item may have to suspend.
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
    interrupt: Option<&crate::responses::InvocationInterrupt>,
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

    // A trailing `| tail -N` on a shell item buffers all upstream output until
    // EOF, so the live preview stays blank for the whole run. When there is a run
    // context (a live preview worth restoring), strip that tail for execution and
    // re-apply the line limit to the captured stdout after the process exits (see
    // below). `shell_command` stays the ORIGINAL string — grant key, checkpoint
    // cache, and the displayed header all key on exactly what the agent wrote.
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
            // Only strip when a live preview exists to protect (a run context);
            // headless/CLI invocations keep exact pipeline semantics.
            let exec_command = match run_context.and_then(|_| strip_streamable_tail(&command)) {
                Some((stripped, tail)) => {
                    tail_transform = Some(tail);
                    stripped
                }
                None => command.clone(),
            };
            let mut shell_args = vec![flag.to_string(), exec_command];
            if !args.is_empty() {
                // bash -c assigns the word after the command to $0; reserve it so
                // invocation arguments naturally begin at $1 and populate "$@".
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
                crate::mcp::handlers::skills_resources::project_path_by_key(orch, project)
                    .await
                    .ok()
            } else if let Some(context) = run_context {
                crate::mcp::handlers::run_context::project_path(&orch.db.local, &context.project_id)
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
                        || crate::responses::ResponseCaller::Internal {
                            label: "run".into(),
                        },
                        |project_id| crate::responses::ResponseCaller::Agent {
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
                    if crate::execution::jobs::is_workflow_agent_config(
                        context.agent_config_id.as_deref(),
                    ) {
                        crate::responses::ResponseCaller::Workflow {
                            label: context.job_name.clone(),
                            run_id: context.run_id.clone(),
                            project_id: Some(context.project_id.clone()),
                            project_path: project_path.clone(),
                        }
                    } else {
                        crate::responses::ResponseCaller::Agent {
                            label: context.job_name.clone(),
                            run_id: context.run_id.clone(),
                            project_id: Some(context.project_id.clone()),
                            project_path: project_path.clone(),
                        }
                    }
                },
            );
            // The bound and any interruption are enforced inside the
            // invocation, never around it: a call cut off from outside would
            // skip its journal row.
            let bound = super::response_item_bound(timeout);
            return match crate::responses::invoke(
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
        // MCP calls are proxied RPC through the host gateway, not process
        // exec — handle and return here.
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
        // A REPL send writes to a live eval-server's persistent stdin and awaits
        // one framed response — not a process exec.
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

    // Denial-driven namespace fence: if the kernel sandbox blocked this command,
    // adjudicate the crossing under the agent's escape policy. On allow we
    // re-execute under the same policy plus exactly the approved access.
    if exec.credential_refused {
        return ItemOutcome::failed(header, sandbox::OPERATOR_CREDENTIAL_REFUSAL);
    }
    if let Some((denial, rerun)) = exec.denial.take() {
        use crate::mcp::handlers::fence;
        // The operator credential boundary is answered before anything else: it
        // is never a fence crossing, and in the live checkout it is not the
        // read-only-checkout refusal either.
        if let sandbox::SandboxDenial::Path { path, .. } = &denial {
            if let Some(refusal) =
                crate::authorization::protected::read_refusal(&orch.config_dir, path)
            {
                return ItemOutcome::failed(header, refusal);
            }
        }
        // The live checkout is read-only and non-negotiable: an ambient checkout cwd
        // routes a denial to a clear explanation, never a fence prompt. There is
        // no run context to adjudicate and nothing the user can grant — changes
        // can only be published through an executor cell. This replaces the raw EPERM
        // chat would otherwise surface.
        if !crate::jj::is_jj_dir(std::path::Path::new(cwd)) {
            let _ = denial;
            return ItemOutcome::failed(header, READ_ONLY_CHECKOUT_DENIAL);
        }
        // A blocked touch of the workspace configuration document or the desktop
        // operator credential is not an approvable crossing: allowing one would
        // let the access actually land on the strength of a prompt about a file
        // outside the project. That refusal lives in `fence::raise_fence`, which
        // both this site and the executor-relayed one in `fleet/mod.rs` reach,
        // rather than here where only one of them would get it.
        match fence::resolve_run_fence(orch, request).await {
            fence::RunFenceResolution::Resolved(run_id, fence_mode) => {
                let command = shell_command.as_deref().unwrap_or(&program);
                let denied_path = match &denial {
                    sandbox::SandboxDenial::Path { path, .. } => Some(path.as_path()),
                    sandbox::SandboxDenial::Command => None,
                };
                let reported =
                    sandbox::reported_denial_line(&format!("{}\n{}", exec.stdout, exec.stderr));
                // A host spawn runs on the operator's desktop machine.
                let declared_check = match (denied_path, run_context) {
                    (None, Some(context)) => {
                        super::is_declared_check(orch, &context.project_id, cwd, command).await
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
                .offering_request(crate::fleet::desktop_executor(), declared_check);
                // This stream ID was generated locally from the batch namespace.
                // A transport without a tool-use ID uses that same local namespace.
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

    // The stripped `| tail -N` re-applied (see resolve above): the command ran
    // bare so its full stdout streamed to the live preview; trim the captured
    // stdout back to the last N lines and mask the exit code to tail's success
    // (0), so the recorded result is what `cmd | tail -N` produces — only the live
    // preview changed. Skipped on timeout: the command never reached EOF (tail
    // would still be buffering), and the promoted-terminal path owns that
    // partial-output case.
    if let Some(tail) = &tail_transform {
        if !exec.timed_out {
            exec.stdout = tail.apply(&exec.stdout);
            exec.exit_code = Some(0);
        }
    }

    let succeeded = !exec.timed_out && exec.exit_code.is_none_or(|code| code == 0);

    // Shell-only side effects keyed on the command string.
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
                crate::mcp::handlers::fence::withheld_login_offer(
                    orch,
                    crate::fleet::desktop_executor(),
                    command,
                )
            }),
        );
    } else if let (Some(_), Some(command)) = (&exec.profile_refusal, shell_command.as_deref()) {
        // A tool that refuses every sandbox profile can only run in the
        // operator's shell. A host spawn runs on the operator's desktop.
        body.push_str("\n\n");
        body.push_str(&crate::mcp::handlers::fence::profile_refusal_offer(
            orch,
            crate::fleet::desktop_executor(),
            command,
        ));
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

/// Execute a proxied MCP `tools/call` through the host gateway. A missing
/// gateway or a down/erroring server fails this item only — never the batch.
///
/// The item runs to its bound ([`super::response_item_bound`]) unless `interrupt`
/// ends it first: a stopped run, an abandoned call, or a window above it that
/// closed. Ending early in any way drops the gateway call, which cancels the
/// request at the server.
///
/// While it runs, its live line (`stream_id`'s progress snapshot) shows how
/// long it has run and the latest progress its server reported.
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
    interrupt: Option<&crate::responses::InvocationInterrupt>,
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

    // Per-session connection pooling keys on the run's job id, isolating
    // concurrent agents. Fall back to the cwd when there is no run context.
    let session_key = run_context
        .map(|c| c.job_id.clone())
        .unwrap_or_else(|| cwd.to_string());

    // The bound is enforced here, around the gateway call, so its failure can
    // say what set it. The gateway is handed the same bound, but this timer
    // starts first (it also covers connecting) and is polled first, so it is
    // the one that fires.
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

/// One placed call in flight on a machine, registered for as long as it runs.
///
/// The gateway holds one connection per machine and serializes calls on it, so
/// a declared-long call (an `.axn` replay) holds the machine for its whole
/// bound. A call queued behind it keeps its own timer running and would time
/// out reading as a slow tool; this registry is what lets that timeout say it
/// was waiting behind another call instead.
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

    /// The earliest call on the same machine that started before this one and
    /// is still running, with how long it has run: what holds the connection.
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

/// A machine-service call the batch has routed to one machine.
struct MachineServiceCall {
    server: String,
    tool: String,
    args: serde_json::Value,
    timeout: Option<u32>,
    key: cairn_config::fleet::MachineServiceKey,
    machine: Option<String>,
}

/// Execute a machine-service MCP call through the resident on the machine the
/// batch routed it to.
///
/// It is an MCP-tool item in every way a caller sees: the same bound
/// ([`super::response_item_bound`]), the same interruption, and the same batch
/// that parks or goes to the background past the window and delivers this
/// result when it lands. What it
/// cannot do is suspend for follow-up input: a durable continuation resumes on
/// a pooled gateway session, and a placed facade has none.
async fn run_machine_service_call(
    orch: &Orchestrator,
    gateway: &dyn crate::mcp::gateway::McpGateway,
    header: String,
    call: MachineServiceCall,
    interrupt: Option<&crate::responses::InvocationInterrupt>,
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
    // Re-read rather than trusting the route: a resident can stop between
    // routing and the call, and its state then says why.
    let instances = crate::project_services::supervisor::machine::instances(orch, &key);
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

/// What an MCP-tool item reports when its batch interrupted it.
fn mcp_call_interrupted(
    server: &str,
    tool: &str,
    bound: &crate::responses::InvocationBound,
    interruption: crate::responses::Interruption,
) -> String {
    use crate::responses::{BoundCap, Interruption, InvocationBound};
    match interruption {
        Interruption::Cancelled(reason) => format!(
            "MCP call '{server}/{tool}' stopped: {reason}. Its request was cancelled at the server."
        ),
        // A window above the item closed first, so the failure reads as that
        // window's bound, naming what the item itself had asked for.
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

/// How many linked-resource addresses one tool result advertises before the
/// list is summarized. The server chooses how many links it returns; the
/// affordance stays a fixed-size footer either way.
const MAX_LINK_ADDRESSES: usize = 20;

/// Append the retrieval affordance for the resources a tool named by reference.
///
/// The gateway preserved each link in place with its metadata. What it could not
/// supply is the Cairn address to retrieve one, because only this layer knows
/// the server's configured name — the gateway is handed a credential key, which
/// a project-scoped server prefixes with its project path. Retrieval stays an
/// explicit later act: this is an address, not a fetch.
fn append_link_affordance(mut body: String, links: &[McpResourceDef], server: &str) -> String {
    if links.is_empty() {
        return body;
    }
    // A reference whose URI was too long to carry has no address to advertise.
    // Composing one from its truncated prefix would publish a read that is
    // guaranteed to fail, which is worse than saying it cannot be retrieved.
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

/// Suspend an MCP item whose server asked for input or opened a task: its
/// call is answered by a durable `mcp_continuation` wait from here on.
///
/// When the item's batch already has a durable row (it outlived grace and was
/// held or parked), that row answers for the call, so the continuation takes
/// the call over from it in one write and inherits its identity
/// ([`durable_suspend::take_over_run_batch`]). Otherwise the item suspends the
/// call afresh, binding it the way any suspension does.
///
/// [`durable_suspend::take_over_run_batch`]: crate::mcp::handlers::durable_suspend::take_over_run_batch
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
    config: crate::config::mcp_servers::McpServerConfig,
    timeout_ms: Option<u32>,
    outcome: McpCallOutcome,
) -> ItemOutcome {
    let Some(ctx) = run_context else {
        return ItemOutcome::failed(header, "MCP continuation requires an active run");
    };
    let Ok((_, db)) = super::super::run_context::lookup_run_routed(&orch.db, request).await else {
        return ItemOutcome::failed(header, "MCP continuation database is unavailable");
    };
    let state = continuation_state(
        server,
        session_key,
        config,
        tool,
        arguments,
        timeout_ms,
        outcome,
    );
    let suspended = match batch_row(&db, batch_request_id).await {
        Some(outer) => take_over_batch_call(orch, &db, &outer, state).await,
        None => match suspend_fresh(orch, request, ctx, &db, state.clone()).await {
            Ok(()) => Ok(()),
            // The batch's own hold can land between the read above and this
            // suspension, and then its row is what refused this one.
            Err(error) => match batch_row(&db, batch_request_id).await {
                Some(outer) => take_over_batch_call(orch, &db, &outer, state).await,
                None => Err(error),
            },
        },
    };
    if let Err(error) = suspended {
        return ItemOutcome::failed(header, error);
    }
    // The global durable scheduler owns the continuation from here. Its
    // persisted handoff delay prevents a first transition until this suspension
    // marker has reached the provider, without retaining a per-call task or
    // receiver in memory.
    ItemOutcome { header, body: "MCP call suspended; the same run call remains pending and will resume when the external operation completes.".into(), succeeded: true, exit_code: None, ended: cairn_common::read::RunItemEnd::Exited, suspended: true, images: Vec::new(), tracked_modifications: None, data: None, whole: false }
}

/// The durable continuation of an MCP call that answered `outcome`.
fn continuation_state(
    server: String,
    session_key: String,
    config: crate::config::mcp_servers::McpServerConfig,
    tool: String,
    arguments: serde_json::Value,
    timeout_ms: Option<u32>,
    outcome: McpCallOutcome,
) -> crate::mcp::handlers::mcp_continuation::McpContinuationState {
    use crate::mcp::handlers::mcp_continuation::{self, McpContinuationState};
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

/// The pending durable row of the batch `request_id`, when it has one.
async fn batch_row(
    db: &crate::storage::LocalDb,
    request_id: Option<&str>,
) -> Option<crate::mcp::handlers::durable_suspend::Record> {
    let request_id = request_id?;
    crate::mcp::handlers::durable_suspend::pending_run_batch_wait(db, request_id)
        .await
        .unwrap_or_else(|error| {
            log::warn!("could not read run batch {request_id}'s durable row: {error}");
            None
        })
}

/// Take the call over from its batch's durable row `outer`.
async fn take_over_batch_call(
    orch: &Orchestrator,
    db: &crate::storage::LocalDb,
    outer: &crate::mcp::handlers::durable_suspend::Record,
    state: crate::mcp::handlers::mcp_continuation::McpContinuationState,
) -> Result<(), String> {
    use crate::mcp::handlers::durable_suspend::{self, Condition};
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

/// Suspend a call no durable row answers for yet: bind it to its turn and
/// tool call, then park it.
async fn suspend_fresh(
    orch: &Orchestrator,
    request: &McpCallbackRequest,
    ctx: &RunContext,
    db: &crate::storage::LocalDb,
    state: crate::mcp::handlers::mcp_continuation::McpContinuationState,
) -> Result<(), String> {
    use crate::mcp::handlers::durable_suspend::{self, Condition, Record};
    use crate::mcp::handlers::tool_use_correlation::Claim;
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

/// Send inline code to a live REPL session and compose its outcome. Fails
/// closed on every missing precondition (no run context, unknown slug,
/// dead/timed-out session, language mismatch) rather than silently spawning a
/// fresh process — the whole value of the REPL is that state persists.
async fn run_repl_send(
    orch: &Orchestrator,
    run_context: Option<&RunContext>,
    header: String,
    slug: String,
    code: String,
    timeout: Option<u32>,
    lang: crate::mcp::handlers::repl::ReplLang,
) -> ItemOutcome {
    use crate::mcp::handlers::repl::{self, ReplExchangeStatus, ReplOrigin};

    let Some(ctx) = run_context else {
        return ItemOutcome::failed(
            header,
            "A REPL send needs a node context and cannot run without an execution run context.",
        );
    };

    // A REPL send awaits a live eval server over an attached socket, so it takes
    // the host-item bound. Preserving the previous 120s default keeps an omitted
    // bound exactly where it was; only the unreachable ceiling above it moves.
    let timeout_ms =
        super::clamp_host_item_timeout_ms(timeout).unwrap_or(super::MAX_HOST_ITEM_TIMEOUT_MS);
    match repl::send_recorded(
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
        // Fail-closed precondition (unknown slug, language mismatch) that predates
        // any recorded exchange.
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
            // Died / Timeout / Protocol (and the impossible lingering Pending) all
            // carry their agent-facing hint in `error`; the funnel already killed
            // and unregistered a session-ending outcome.
            _ => ItemOutcome::failed(
                header,
                exchange
                    .error
                    .unwrap_or_else(|| format!("REPL '{slug}' send failed.")),
            ),
        },
    }
}

/// Close an item's body with its exit status, the way every failed item states
/// it. A zero status says nothing.
pub(super) fn append_exit_code(body: &mut String, code: i32) {
    if code == 0 {
        return;
    }
    if !body.is_empty() {
        body.push_str("\n\n");
    }
    body.push_str(&format!("Exit code: {code}"));
}

/// Format process output into the human-readable body shown for an item.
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

/// Build the agent-facing spawn config for work the host spawns itself: env
/// injection (MCP callback, PATH shim, uv cache, worktree VCS env, git
/// identity, per-job scratch `TMPDIR`, the `cairn:~` home URI) plus the
/// spawn's confinement. Every value here may name a path on this machine,
/// which is exactly why nothing placed on a cell may use it.
///
/// A batch, terminal, or REPL placed onto a cell does NOT pass through here:
/// the executor composes that machine's own PATH, scratch, and toolchain env,
/// and cairn-core states only what stays true wherever the process lands. That
/// seam is [`super::placed_process_env`], and the run identity below is the one
/// thing both paths must agree on — an agent shell knows who it is regardless
/// of which machine it got.
///
/// Callers layer only their own extras on top: `execute_process` adds `.stdin`
/// for the `uv run -` payload.
pub(crate) async fn build_agent_spawn_config(
    orch: &Orchestrator,
    cwd: &str,
    run_context: Option<&RunContext>,
    program: &str,
    args: &[String],
    mut confinement: sandbox::Confinement,
) -> SpawnConfig {
    // The per-job scratch dir this spawn gets as its `TMPDIR`, with the job's
    // canonical home URI (`cairn:~` shorthand resolution and the readable
    // scratch name both use it). Resolved before the confinement is attached,
    // so the one directory exported as `TMPDIR` is the one the fence grants:
    // nothing else under the scratch root is writable.
    let job_scratch = match run_context {
        Some(ctx) => {
            let home_uri = super::job_home_uri(orch, &ctx.run_id, &ctx.job_id).await;
            let scratch = crate::scratch::ensure_job_scratch_dir(&ctx.job_id, home_uri.as_deref());
            Some((scratch, home_uri))
        }
        None => None,
    };
    if let (Some(policy), Some((scratch, _))) = (confinement.policy_mut(), &job_scratch) {
        policy.grant_tmpdir(scratch);
    }
    // No MCP credential is injected. Every agent process batch is placed on an
    // executor, which gives its items a capability bound to the batch's run;
    // this host spawn is reached by no agent shell or script item, and the
    // machine secret speaks for no run, so it would authenticate nothing here.
    // Point uv at the shared, per-home Cairn package cache (`<cairn_home>/uv-cache`)
    // so every agent shares warm caches and uv never writes to `~/.cache/uv`,
    // which is outside the fence's writable set. The dir is in the sandbox
    // writable set (`services::sandbox::default_writable_extra`) and created at
    // host startup (`env::ensure_uv_cache_dir`).
    let uv_cache_dir = crate::env::uv_cache_dir().to_string_lossy().into_owned();
    // A host-spawned bun gets the same runner-provided SDK a placed batch gets,
    // installed in the Cairn-owned directory above the checkout. Best-effort on
    // purpose: most bun invocations never import a Cairn package, so a failure
    // here must not take one of those down. The cost is that an invocation that
    // does import one fails with the runtime's ordinary missing-module error,
    // with this log line as the only record of why the package was absent.
    if program == "bun" {
        if let Err(error) = crate::runtime::install_sdk_for_checkout(std::path::Path::new(cwd)) {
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
            // Explicit worktree anchor so an agent that `cd`s into a subdir can still
            // address the worktree root. Shell `~`/`$HOME` are intentionally left
            // untouched (gh/cargo/ssh/npm configs live there).
            .env("CAIRN_WORKTREE", cwd)
            .env(
                "CAIRN_CALLBACK_URL",
                &format!("http://127.0.0.1:{}/api/mcp", orch.mcp_callback_port),
            )
            // Put the host-owned `cairn` shim dir ahead of the resolved user
            // PATH so an in-run `cairn read|write|watch …` resolves the CLI.
            .env("PATH", &crate::env::agent_shell_path())
            // Shared per-home uv package cache; see the binding above.
            .env("UV_CACHE_DIR", &uv_cache_dir)
            // The Cairn home this host resolved, stated rather than inherited.
            // It is the root every Cairn-owned path hangs off, so a spawn that
            // has it can compose one it was never handed — a node's scratch dir
            // and its terminal logs at `$CAIRN_HOME/scratch/<node URI tail>`.
            // Inheritance alone would leave that true only when whoever
            // launched the host happened to export the variable, while
            // `cairn_home()` resolved a default regardless; naming it here makes
            // the child agree with the host by construction.
            .env(
                "CAIRN_HOME",
                &cairn_common::paths::cairn_home().to_string_lossy(),
            )
            .confinement(confinement),
    ));
    // Make bare `git`/`jj` behave correctly inside a jj-only worktree: managed
    // `JJ_CONFIG`/editor so a bare `jj` commit is pushable, and a
    // `GIT_CEILING_DIRECTORIES` ceiling so a bare `git` fails loudly instead of
    // resolving up to the `~/.cairn` HOME repo. Empty (no-op) for a non-worktree
    // (live-checkout) cwd, so that path is untouched.
    for (k, v) in crate::mcp::vcs::worktree_shell_vcs_env(orch, std::path::Path::new(cwd)) {
        spawn_config = spawn_config.env(&k, &v);
    }
    // Managed Build Services: inject each enabled service's client env so the
    // agent's tooling connects to the Cairn-owned daemon (e.g. the shared sccache
    // server) rather than auto-starting its own (the cross-worktree EPERM bug).
    // Empty unless this spawn builds inside a managed build root — the daemon
    // runs each cache-miss compile itself, so a spawn whose `target/` its sandbox
    // does not cover would fail to compile rather than merely miss the cache.
    // Deliberately independent of the fence: supervision and compile caching are
    // unrelated policies, and gating on the fence switched the cache off entirely
    // wherever the dial is `allow`.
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
        // Point the command's temp-file handling at a per-job scratch dir so
        // default tooling (mktemp, cargo, compilers, harness logs) writes there
        // with no agent awareness. TMP/TEMP cover tools that ignore TMPDIR.
        // Give a helper script written there the dependency resolution a script
        // inside the checkout gets for free.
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

/// Spawn a process, stream its stdout/stderr, and wait with a timeout.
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
    // A project service's batch is always placed, never spawned here: a host
    // spawn carries the machine secret, which accepts any claimed run. The
    // run tool already places every process item; this makes a service batch
    // reaching the host path a refusal rather than an escape.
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

    // Decide this spawn's confinement. A rerun after an approved crossing gets
    // the same decision plus what was approved; a spawn with no policy cannot
    // take a grant, because running it would grant everything.
    // Host execution only ever runs in the agent's jj residence or the project's
    // live checkout, so the path tells the truth here.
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
    // Ask agents get a synthetic command-scoped macOS fallback when path recovery
    // misses; Deny agents preserve their raw fail-fast output. Ambient live-checkout
    // runs also enable fallback detection regardless of fence: the
    // checkout is read-only, so a kernel block must be recognized even when macOS
    // log recovery misses or a shell masks the exit (`... || true`). run_one
    // routes such a denial to the hard read-only-checkout message, never a fence
    // prompt — a live checkout is non-grantable, so enabling detection cannot
    // synthesize a grant.
    let command_scoped_fallback =
        checkout_kind.is_project_live() || matches!(fence_mode, Some(Fence::Ask));
    let sandboxed = fence_mode.is_some();
    let confinement = run_confinement.into_confinement();
    let floored = matches!(confinement, sandbox::Confinement::CredentialFloor);
    // Held until the denial below is classified: the violation stream only
    // sees denials made while it runs.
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
    // The answer to a `/tmp` write names the directory this spawn was actually
    // given, which only its own environment states.
    let spawn_tmpdir = spawn_config.env.get("TMPDIR").map(std::path::PathBuf::from);

    // Capture stdin only when the spec carries a payload to feed (today only
    // `uv run -`, which has no inline-source flag, so its script arrives on
    // stdin). Every other item leaves stdin inherited, unchanged.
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

    // Collect output (we'll stream it if we have a run context)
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

    // Feed the child's stdin from a dedicated thread when the spec carries a
    // payload (only `uv run -`): write the whole script, flush, then drop the
    // handle to close the pipe (EOF) so uv stops reading and executes. A
    // dedicated thread — not an inline write — keeps this robust to large code
    // and unusual buffering: if the child emitted enough stderr to fill its pipe
    // before draining stdin, an inline write could deadlock, but the reader
    // threads above keep draining while this thread keeps writing.
    let stdin_writer_handle: Option<thread::JoinHandle<()>> = stdin_writer.map(|mut writer| {
        let payload = stdin.unwrap_or("").to_string();
        thread::spawn(move || {
            use std::io::Write as _;
            let _ = writer.write_all(payload.as_bytes());
            let _ = writer.flush();
            // `writer` drops here → stdin EOF.
        })
    });

    // Wait for the process without pinning a tokio worker: yield between polls.
    // A `KillOnDrop` guard ties process lifetime to this future, so an abandoned
    // request (client disconnect, MCP cancel, handler abort) reaps the whole
    // process group on drop. It is disarmed before every normal return below.
    let guard = crate::services::KillOnDrop::new(child.clone());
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
                // Yields the worker instead of pinning it for the command's
                // whole duration (the old thread::sleep starved the MCP host).
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
            Err(e) => return Err(format!("Error waiting for process: {}", e)),
        }
    }

    if timed_out {
        // Host-routed invocations have no tree-bound promotion authority. All
        // promotable run batches are executor-routed; checks and the remaining
        // host-only classes retain the killed-at-budget contract.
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

    // Normal completion: the process exited on its own.
    guard.disarm();
    if let Some(ctx) = run_context {
        orch.pty_state
            .unregister_inline_command(&ctx.run_id, &inline_command_id);
    }

    // Bound the reader reaping even on clean exit (cheap once the pipes hit EOF;
    // protects against a lingering escapee that kept a pipe write end open).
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

    // Detect a kernel sandbox denial so the caller can drive the worktree fence.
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

/// What refused a host spawn: the operator credential boundary, or an
/// ordinary fence denial.
enum HostDenial {
    OperatorCredential,
    WithheldLogin(&'static cairn_common::signed_in_tool::SignedInTool),
    /// A write under `/tmp`, answered in the item's result (the executor's
    /// rule, `sandbox::host_temp_denial`), never a crossing.
    HostTemp(sandbox::HostTempDenial),
    Fence(sandbox::SandboxDenial),
}

/// Classify a host spawn's denial by what it was refused.
///
/// A credential read is recognized from the attempted path (the kernel log's,
/// or any path the output names, resolved through symlinks), so it is the
/// boundary's refusal even when the log lookup misses. A spawn carrying only
/// the floor reports nothing else: the floor refuses nothing else.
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

/// Read back what a pipe reader captured.
///
/// The reader appends newline-terminated text, so the buffer carries a trailing
/// terminator that the captured value never had; one is stripped here rather
/// than by the reader, because the reader is mid-stream and cannot know which
/// newline is the last one.
fn captured(buffer: &Arc<Mutex<String>>) -> String {
    let mut text = buffer.lock().unwrap().clone();
    if text.ends_with('\n') {
        text.pop();
    }
    text
}

/// Everything one host pipe's output has to reach.
struct HostPipeSinks {
    content: Arc<Mutex<String>>,
    emitter: Arc<dyn crate::services::EventEmitter>,
    run_id: Option<String>,
    tool_use_id: String,
}

/// Drain one host process pipe into every sink that observes it.
///
/// The captured result text and the live payload both use the *same* scrubbed
/// text, so they cannot fork into raw and redacted versions of the output.
///
/// Reading is line-oriented because that is the shape both the capture and the
/// live payload want, but scrubbing is not: one streaming scrubber spans the
/// whole pipe, because a registered value containing a newline would otherwise
/// straddle two lines and be invisible to a per-line pass. A byte-stream
/// scrubber can hold back a line's terminator when a registered value begins
/// with a newline; a host batch tolerates that, because the line still goes out
/// with the next output or at the end-of-stream flush.
fn drain_host_pipe<R: std::io::Read + Send + 'static>(
    pipe: Option<R>,
    stream: &'static str,
    sinks: HostPipeSinks,
) -> thread::JoinHandle<()> {
    thread::spawn(move || {
        let Some(pipe) = pipe else { return };
        let mut scrubber = crate::security::StreamingScrubber::new();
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
            // `lines()` strips the terminator, so it goes back on: the scrubber
            // is scrubbing a stream, not a list of lines, and the separator is
            // part of it.
            publish(scrubber.push(format!("{line}\n").as_bytes()));
        }
        // End of pipe. A reader that returns without this drops whatever the
        // scrubber was still withholding, which is the tail of the command's
        // output.
        publish(scrubber.flush());
    })
}

/// Join the stdout/stderr reader threads with a hard 2s ceiling, off the tokio
/// runtime. A `setsid` escapee that holds a pipe write end open keeps a reader
/// blocked on EOF forever; we abandon the threads after the grace period and
/// return whatever the shared capture buffers already hold rather than hang the
/// tool call.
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
            // The stdin writer (only present for `uv run -`) has normally long
            // since written its payload and closed the pipe; join it under the
            // same ceiling so it is never left dangling.
            if let Some(h) = stdin_handle {
                let _ = h.join();
            }
        }),
    )
    .await;
}

/// The items of a routed batch whose cache checkpoint the runner never
/// acknowledged while the batch ran, as the `(command, exit_code)` the
/// checkpoint callback would have carried.
fn missed_cache_checkpoints(
    items: &[cairn_common::executor_protocol::ProcessBatchItemOutcome],
) -> impl Iterator<Item = (&str, Option<i32>)> {
    items
        .iter()
        .filter(|item| item.unrecorded_cache_checkpoint.is_some())
        .map(|item| (item.header.as_str(), item.exit_code))
}

/// The items of a routed batch whose output shows a sandbox profile refused
/// them, by index, each with the shell command the agent typed for it
/// (`typed`, in batch order). An inline-code or script item has no command an
/// operator request could carry, and an executor older than the typed
/// refusal reports none, so neither is offered anything.
pub(super) fn profile_refused_commands(
    items: &[cairn_common::executor_protocol::ProcessBatchItemOutcome],
    typed: &[Option<String>],
) -> Vec<(usize, String)> {
    items
        .iter()
        .enumerate()
        .filter(|(_, item)| item.profile_refusal.is_some())
        .filter_map(|(index, _)| Some((index, typed.get(index)?.clone()?)))
        .collect()
}

pub(super) fn append_withheld_login(
    body: &mut String,
    tool: &cairn_common::signed_in_tool::SignedInTool,
    offer: Option<String>,
) {
    body.push_str("\n\n");
    body.push_str(&sandbox::withheld_login_refusal(tool));
    body.push_str("\n\n");
    body.push_str(offer.as_deref().unwrap_or(
        "A signed-in fenced_command run request is unavailable for this item: it has no original shell command.",
    ));
}

/// Record, from a routed batch's result, every cache checkpoint whose callback
/// the runner did not answer in time. The executor keeps the item's result
/// whatever the callback met, so this is the checkpoint's second chance, and a
/// missed callback costs nothing at all.
pub(super) async fn record_missed_cache_checkpoints(
    orch: &Orchestrator,
    job_id: &str,
    items: &[cairn_common::executor_protocol::ProcessBatchItemOutcome],
) {
    for (command, exit_code) in missed_cache_checkpoints(items) {
        log::info!(
            "recording cache checkpoint for job {job_id} from its batch result; its callback was not answered"
        );
        record_cache_checkpoint(orch, job_id, command, exit_code).await;
    }
}

/// Cache a checkpoint command result if the executed command matches the job's checkpoint command.
/// This enables the checkpoint lookback optimization: when the programmatic checkpoint runs,
/// it can use this cached result instead of re-running the command.
pub(crate) async fn record_cache_checkpoint(
    orch: &Orchestrator,
    job_id: &str,
    command: &str,
    exit_code: Option<i32>,
) {
    // Check if this command matches the job's checkpoint command
    let checkpoint_cmd = match get_job_checkpoint_command(&orch.db.local, job_id).await {
        Some(cmd) => cmd,
        None => return, // No checkpoint command configured for this job
    };

    let normalized_checkpoint = normalize_command(&checkpoint_cmd);
    let normalized_executed = normalize_command(command);

    if normalized_checkpoint != normalized_executed {
        return; // Command doesn't match checkpoint command
    }

    let commit_sha = match crate::execution::cache::resolve_job_logical_head(orch, job_id).await {
        Ok(sha) => sha,
        Err(_) => return,
    };
    let is_dirty = false;
    let now = chrono::Utc::now().timestamp() as i32;

    let cache_id = Uuid::new_v4().to_string();
    if let Err(e) = orch
        .db
        .local
        .write(|conn| {
            let cache_id = cache_id.clone();
            let job_id = job_id.to_string();
            let command = command.to_string();
            let normalized_executed = normalized_executed.clone();
            let commit_sha = commit_sha.clone();
            Box::pin(async move {
                conn.execute(
                    "DELETE FROM checkpoint_command_cache WHERE job_id = ?1",
                    (job_id.as_str(),),
                )
                .await?;
                conn.execute(
                    "
                    INSERT INTO checkpoint_command_cache (
                        id, job_id, command, normalized_command, exit_code,
                        commit_sha, is_dirty, ran_at, created_at
                    )
                    VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9)
                    ",
                    (
                        cache_id.as_str(),
                        job_id.as_str(),
                        command.as_str(),
                        normalized_executed.as_str(),
                        exit_code.unwrap_or(-1),
                        commit_sha.as_str(),
                        if is_dirty { 1 } else { 0 },
                        now,
                        now,
                    ),
                )
                .await?;
                Ok(())
            })
        })
        .await
    {
        log::warn!("Failed to cache checkpoint result: {}", e);
        return;
    }

    log::info!(
        "Cached checkpoint command result for job {}: exit={}, sha={}, dirty={}",
        &job_id[..8.min(job_id.len())],
        exit_code.unwrap_or(-1),
        &commit_sha[..7.min(commit_sha.len())],
        is_dirty
    );
}

async fn get_job_checkpoint_command(db: &LocalDb, job_id: &str) -> Option<String> {
    let job_id = job_id.to_string();
    db.read(|conn| {
        Box::pin(async move {
            let mut rows = conn
                .query(
                    "
                    SELECT j.recipe_node_id, e.snapshot
                    FROM jobs j
                    LEFT JOIN executions e ON j.execution_id = e.id
                    WHERE j.id = ?1
                    LIMIT 1
                    ",
                    (job_id.as_str(),),
                )
                .await?;
            let Some(row) = rows.next().await? else {
                return Ok(None);
            };
            let Some(agent_node_id) = row.opt_text(0)? else {
                return Ok(None);
            };
            let Some(snapshot_json) = row.opt_text(1)? else {
                return Ok(None);
            };
            let snapshot: crate::models::ExecutionSnapshot =
                serde_json::from_str(&snapshot_json)
                    .map_err(|e| crate::storage::DbError::Row(e.to_string()))?;

            // Find a standalone checkpoint node docked to this agent (parent_id)
            // and return its command for the CI lookback cache. Embedded
            // checkpoints no longer exist; only standalone command checkpoints.
            let checkpoint_node = snapshot.recipe.nodes.iter().find(|node| {
                node.parent_id.as_deref() == Some(agent_node_id.as_str())
                    && node.node_type.to_string() == "checkpoint"
            });
            Ok(checkpoint_node
                .and_then(|node| node.checkpoint_config.as_ref())
                .and_then(|config| config.command.clone()))
        })
    })
    .await
    .ok()
    .flatten()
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

    #[test]
    fn withheld_login_ready_offer_names_the_exact_command_and_executor() {
        let tool = &cairn_common::signed_in_tool::GITHUB_CLI;
        let command = "gh auth status --hostname github.com 2>&1; echo gh_exit=$?";
        let offer = crate::operator_requests::fenced_command::offer_for(
            command,
            Some("test-mac"),
            false,
            Ok(()),
            false,
            false,
        );
        let request: serde_json::Value =
            serde_json::from_str(offer.lines().find(|line| line.starts_with('{')).unwrap())
                .unwrap();
        assert_eq!(request["changes"][0]["payload"]["command"], command);
        assert_eq!(request["changes"][0]["payload"]["executor"], "test-mac");
        let mut body = "raw output mentioning fenced_command".to_string();
        append_withheld_login(&mut body, tool, Some(offer.clone()));
        assert_eq!(
            body,
            format!(
                "raw output mentioning fenced_command\n\n{}\n\n{offer}",
                sandbox::withheld_login_refusal(tool),
            )
        );
    }

    /// An orchestrator whose process spawner really spawns, so a host item's
    /// output is the shell's own.
    async fn real_spawn_orchestrator() -> Orchestrator {
        use crate::db::DbState;
        use crate::services::testing::TestServicesBuilder;
        use crate::storage::SearchIndex;

        cairn_common::scratch::testing::pin_private_root();
        let root = tempfile::tempdir().unwrap().keep();
        let db = LocalDb::open_migrated_for_test(root.join("orch.db"))
            .await
            .unwrap();
        let search = Arc::new(SearchIndex::open_or_create(root.join("search")).unwrap());
        let services = TestServicesBuilder::new()
            .with_process(crate::services::RealProcessSpawner)
            .build();
        Orchestrator::builder(
            Arc::new(DbState::new(Arc::new(db), search)),
            Arc::new(services),
            root.join("config"),
            crate::resource_support::testing::port(),
        )
        .build()
    }

    /// Resolve a `command` item and run it through the host spawn path, as an
    /// ambient `run` with no run context does.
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

    /// A command item runs exactly as written: the shell it names runs, a
    /// chain that begins with a launcher stays a chain, and the header is the
    /// command the agent wrote.
    #[cfg(unix)]
    #[tokio::test(flavor = "multi_thread")]
    async fn a_command_item_executes_exactly_as_written() {
        // Spawns under the product's own Seatbelt profile, which macOS refuses
        // inside a process already confined (exit 71 at `sandbox_apply`).
        if cairn_sandbox::skip_without_nested_sandbox("a_command_item_executes_exactly_as_written")
        {
            return;
        }
        let orch = real_spawn_orchestrator().await;
        for (command, expected) in [
            ("bash -c 'echo a' && echo 'b   c'", "a\nb   c"),
            ("sh -c \"echo x\" | tr x y", "y"),
            // The named `sh` runs it, not the host's outer `bash -c`.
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

    /// The floor's setuid explanation is appended, never substituted: the
    /// command's stderr and its exit status reach the agent exactly as before.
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

    /// Every signature an executor recognises gets the item an offer with no
    /// sandbox that the filing path accepts as one; an ordinary `Operation not
    /// permitted`, an inline-code item and an older executor's outcome get
    /// none.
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
            let offer = crate::operator_requests::fenced_command::offer_for(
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
            assert!(crate::operator_requests::wait::split_filing(payload).is_ok());
            // An inline-code item has no command to offer.
            assert!(profile_refused_commands(&items, &[None]).is_empty());
        }
        // An ordinary refused write, and an outcome from an executor that
        // predates the typed refusal, carry no refusal and get no offer.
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
        // Composing an address out of a truncated prefix would publish a read
        // that asks the server for a URI it never named.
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

        // A server chooses how many links it returns; the footer does not grow
        // without bound because of that choice.
        let many: Vec<McpResourceDef> = (0..500)
            .map(|n| link(&format!("https://files.example/{n}.bin")))
            .collect();
        let body = append_link_affordance(String::new(), &many, "bmd");
        assert_eq!(body.matches("  - read: ").count(), MAX_LINK_ADDRESSES);
    }
}
