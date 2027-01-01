use crate::runs::batches::types::{ResolvedRunBatch, RunSpec};
use cairn_common::executor_protocol::{ProcessBatch, ProcessBatchExecution, ProcessSandboxMode};
use cairn_fleet::handle::*;
use cairn_fleet::host::DeclaredCheckPolicy;

#[doc(hidden)]
pub fn serialize_process_batch(
    batch: ResolvedRunBatch,
    env: &[(String, String)],
    runner_context_id: String,
    sandbox_mode: ProcessSandboxMode,
    declared_checks: Option<&dyn DeclaredCheckPolicy>,
    containment: Option<cairn_common::executor_protocol::WorkloadEnvelope>,
) -> Result<ProcessBatch, String> {
    let relay_only = containment
        .as_ref()
        .is_some_and(cairn_common::executor_protocol::WorkloadEnvelope::is_relay_only);
    let sandbox_mode = match sandbox_mode {
        ProcessSandboxMode::Confined if batch.runs_unfenced && !relay_only => {
            ProcessSandboxMode::CredentialFloor
        }
        mode => mode,
    };
    let commands = batch.resolved.into_iter().map(|(header, spec)| {
        use cairn_fleet::preparation::NativeCommand;
        let command =
            match spec.map_err(|error| format!("resolve process item {header}: {error}"))? {
                RunSpec::Shell {
                    command,
                    timeout,
                    args,
                    admission,
                } => NativeCommand {
                    execution: ProcessBatchExecution::NativeShell,
                    program: String::new(),
                    args: std::iter::once(command).chain(args).collect(),
                    stdin: None,
                    timeout,
                    admission,
                },
                RunSpec::Script {
                    program,
                    args,
                    timeout,
                    stdin,
                    admission,
                } => NativeCommand {
                    execution: ProcessBatchExecution::Direct,
                    program,
                    args,
                    stdin,
                    timeout,
                    admission,
                },
                RunSpec::McpCall(_)
                | RunSpec::ResponseCall { .. }
                | RunSpec::ModelDoor { .. }
                | RunSpec::ReplSend { .. } => {
                    return Err(format!(
                        "{header} is not process-backed and cannot use a build cell"
                    ))
                }
            };
        Ok((header, command))
    });
    let mut process = cairn_fleet::preparation::native_process_batch(
        cairn_fleet::preparation::NativeBatch {
            commands,
            tool_use_id: &batch.tool_use_id,
            env,
            runner_context_id,
            sandbox_mode,
            declared_checks,
            containment,
            grant_widening: batch.grant_widening,
            sequential: batch.originally_sequential,
            stop_on_error: batch.stop_on_error,
            execution_residency: batch.execution_residency,
        },
        crate::runtime::sdk_packages,
    )?;
    if !batch.scoped_tools.is_empty() && batch.scoped_tools.len() != process.items.len() {
        return Err("Scoped tool inputs do not align with process items".into());
    }
    for (index, item) in process.items.iter_mut().enumerate() {
        item.env
            .retain(|(key, _)| !cairn_common::run_contract::is_tool_parameter_env(key));
        if let Some(Some(snapshot)) = batch.scoped_tools.get(index) {
            if sandbox_mode == ProcessSandboxMode::PageCall {
                return Err(
                    "Page calls cannot invoke scoped tools with process input files".into(),
                );
            }
            let contents = serde_json::to_string(&snapshot.arguments)
                .map_err(|_| "Cannot serialize scoped tool arguments")?;
            item.files
                .push(cairn_common::executor_protocol::ProcessBatchFile {
                    env: cairn_common::run_contract::TOOL_PARAMS_ENV.into(),
                    contents,
                });
            item.env
                .extend(crate::tools::params::scalar_env(&snapshot.arguments));
        }
    }
    process.bucket_projection = batch.bucket_projection;
    Ok(process)
}

pub async fn submit_run_batch(
    fleet: &cairn_fleet::Fleet,
    host: &dyn cairn_fleet::host::FleetHost,
    request: cairn_common::executor_protocol::CellRequest,
    batch: ResolvedRunBatch,
    stop: &cairn_fleet::execution_lifetime::PlacementStop,
    binding: Option<&dyn cairn_fleet::host::GrantBinding>,
    wait_horizon: Option<cairn_fleet::placement_record::WaitHorizon>,
) -> cairn_fleet::execution_lifetime::ExecutedRequest {
    let submission = cairn_fleet::preparation::ProcessBatchSubmission {
        wait_horizon,
        request: batch.request.clone(),
        run_context: batch.run_context.clone(),
        tool_use_id: batch.tool_use_id.clone(),
        output_owners: batch.output_owners.clone(),
        node_scratch: batch.node_scratch.clone(),
        serialize: Box::new(move |env, context, sandbox, checks, containment| {
            serialize_process_batch(batch, env, context, sandbox, checks, containment)
        }),
        compile_closures: |jj, store, commit, items, declaration| {
            Box::pin(super::narrow_compile::batch_compile_closures(
                jj,
                store,
                commit,
                items,
                declaration,
            ))
        },
    };
    fleet
        .submit_process_batch(host, request, submission, stop, binding)
        .await
}
