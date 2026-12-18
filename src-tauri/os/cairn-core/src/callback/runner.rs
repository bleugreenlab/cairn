use cairn_common::executor_protocol::{RunnerCallbackResult, SandboxDenial};
use futures_util::future::BoxFuture;

use crate::orchestrator::Orchestrator;
use cairn_fleet::callback_sink::{CallbackSink, SandboxCallback};

impl CallbackSink for Orchestrator {
    fn verify_service_relay(
        &self,
        token: &str,
        executor_id: &str,
    ) -> Result<cairn_fleet::callback_sink::VerifiedServiceRun, String> {
        let verified = self
            .run_bearers
            .verify(token, &super::run_bearer::relay_audience(executor_id))
            .map_err(|refusal| refusal.to_string())?;
        let run_id = verified
            .run_id()
            .ok_or_else(|| format!("{} is no project service's run", verified.scope.label()))?
            .to_string();
        let run = self
            .project_services
            .runs
            .get(&run_id)
            .ok_or_else(|| format!("run {run_id} belongs to no live project service"))?;
        Ok(cairn_fleet::callback_sink::VerifiedServiceRun {
            run_id,
            standing: matches!(
                run.role,
                cairn_fleet::project_services::runs::ServiceRunRole::Standing
            ),
            incarnation: cairn_fleet::callback_sink::ServiceIncarnation {
                project_id: run.project_id,
                owner_key: run.owner.key().to_string(),
                service: run.service,
                generation: run.generation,
            },
        })
    }

    fn output_progress(
        &self,
        owner: &cairn_uri::OutputOwner,
        generation: &str,
        committed_offset: u64,
    ) {
        let _ = self.services.emitter.emit(
            "execution-output-progress",
            serde_json::json!({
                "uri": owner.uri(),
                "generation": generation,
                "committedOffset": committed_offset,
            }),
        );
    }

    fn process_output(&self, run_id: &str, stream_id: &str, payload: &str) {
        let _ = self.services.emitter.emit(
            "run-output",
            serde_json::json!({
                "runId": run_id,
                "toolUseId": stream_id,
                "chunk": payload,
                "stream": "stdout",
            }),
        );
    }

    fn item_started(&self, request_id: &str, index: usize) {
        crate::runs::batches::detached::note_item_started(request_id, index);
    }

    fn item_finished(&self, request_id: &str, index: usize, succeeded: bool) {
        crate::runs::batches::detached::note_item_finished(request_id, index, succeeded);
    }

    fn cache_checkpoint<'a>(
        &'a self,
        job_id: &'a str,
        command: &'a str,
        exit_code: Option<i32>,
    ) -> BoxFuture<'a, ()> {
        Box::pin(crate::execution::cache::record_cache_checkpoint(
            self, job_id, command, exit_code,
        ))
    }

    fn sandbox_denied<'a>(
        &'a self,
        context: SandboxCallback<'a>,
    ) -> BoxFuture<'a, RunnerCallbackResult> {
        Box::pin(async move {
            let orch = self;
            let SandboxCallback {
                stream_id,
                command,
                denial,
                reported_denial,
                rerun,
                closed,
                ..
            } = context;
            // WHY: An executor refuses its own operator credential denials
            // without calling back; this catches a path only this runner
            // knows is a Cairn home, before any branch could prompt for it.
            if let SandboxDenial::Path(path) = denial {
                if let Some(refusal) = crate::authorization::protected::read_refusal(
                    &orch.config_dir,
                    std::path::Path::new(path),
                ) {
                    return RunnerCallbackResult::Rejected {
                        diagnostic: refusal.into(),
                    };
                }
            }
            if context.live_checkout {
                return RunnerCallbackResult::Rejected {
                    diagnostic: crate::runs::batches::sandbox_policy::READ_ONLY_CHECKOUT_DENIAL
                        .into(),
                };
            }
            use crate::authorization::fence::{self, FenceDecision};
            use crate::authorization::handoff::Handoff;
            let Some(request) = context.request else {
                return RunnerCallbackResult::Rejected {
                    diagnostic: "check batch sandbox denial cannot be interactively adjudicated"
                        .into(),
                };
            };
            let (run_id, mode) = match fence::resolve_run_fence(orch, request).await {
                fence::RunFenceResolution::Resolved(run_id, mode) => (run_id, mode),
                fence::RunFenceResolution::Unavailable(diagnostic) => return RunnerCallbackResult::Failed { diagnostic },
                fence::RunFenceResolution::Ambient => return RunnerCallbackResult::Failed {
                    diagnostic: "permission context unavailable: sandbox denial has no authenticated originating run".into(),
                },
            };
            let denied_path = match denial {
                SandboxDenial::Path(path) => Some(std::path::Path::new(path)),
                SandboxDenial::Command => None,
            };
            let mut crossing = fence::Crossing::for_denied_item(
                denied_path,
                rerun,
                command,
                command,
                reported_denial,
            )
            .with_item_stream(stream_id.map(str::to_owned))
            .with_call_notes(crate::runs::batches::detached::call_notes(
                context.run_batch_request_id,
            ));
            // WHY: The binding names the executor that ran the item, so a
            // refusal can offer running it there once by request.
            if let Some(executor_id) = context.executor_id {
                let declared_check = match (denied_path, context.run_context) {
                    (None, Some(run_context)) => {
                        crate::runs::batches::sandbox_policy::is_declared_check(
                            orch,
                            &run_context.project_id,
                            &request.cwd,
                            command,
                        )
                        .await
                    }
                    _ => false,
                };
                crossing = crossing.offering_request(executor_id, declared_check);
            }
            match fence::raise_fence_with_handoff(
                orch,
                &run_id,
                mode,
                request,
                crossing,
                Handoff::Watched(closed),
            )
            .await
            {
                FenceDecision::Allow => RunnerCallbackResult::Allowed,
                FenceDecision::Deny(diagnostic) => RunnerCallbackResult::Rejected { diagnostic },
                FenceDecision::Unavailable(diagnostic) => {
                    RunnerCallbackResult::Failed { diagnostic }
                }
                FenceDecision::Suspended => RunnerCallbackResult::Suspended,
            }
        })
    }
}
