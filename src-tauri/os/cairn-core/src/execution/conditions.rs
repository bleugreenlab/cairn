pub use cairn_workflow::conditions::*;

pub(crate) async fn execute_programmatic_checkpoint(
    orch: &crate::orchestrator::Orchestrator,
    job_id: &str,
    node_name: &str,
    command: &str,
) -> Result<ExecutedCheckpoint, String> {
    cairn_checks::run::verdict_request::execute_job_verdict(orch, job_id, node_name, command)
        .await
        .map(|result| ExecutedCheckpoint {
            coordinate: result.coordinate,
            output: CheckpointRunOutput {
                passed: result.exit_code == Some(0) && !result.timed_out,
                exit_code: result.exit_code.unwrap_or(-1),
                stdout: result.output,
                stderr: String::new(),
            },
        })
}
