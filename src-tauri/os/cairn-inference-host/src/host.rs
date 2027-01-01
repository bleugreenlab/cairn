use cairn_core::execution::checkpoints::ConfirmError;
use cairn_core::internal::inference_port::{InferencePort, SavedProfile};
use cairn_core::internal::orchestrator::Orchestrator;
use cairn_core_base::storage::LocalDb;
use cairn_fleet::models::{records::Heads, DeploymentControl};
use cairn_inference::control::Request;
use cairn_inference::DeploymentId;
use futures_util::future::BoxFuture;

use crate::inference_generate::{self, profile, scope};
use crate::{inference_control, inference_metrics, inference_verify};

pub struct InferenceHost;

impl InferencePort for InferenceHost {
    fn start_control(&self, orch: &Orchestrator) {
        inference_control::spawn_deployment_control(orch.clone());
    }

    fn start_recovery(&self, orch: &Orchestrator) {
        inference_verify::spawn_recovery(orch.clone());
        inference_metrics::spawn_engine_metrics(orch.clone());
    }

    fn job_ended(&self, orch: &Orchestrator, job_id: &str) {
        inference_generate::after_job_ended(orch, job_id);
    }

    fn operator_stopped(&self, orch: &Orchestrator, job_id: &str) {
        inference_generate::after_operator_stop(orch, job_id);
    }

    fn issue_resolved<'a>(
        &'a self,
        orch: &'a Orchestrator,
        issue_id: &'a str,
    ) -> BoxFuture<'a, Result<(), String>> {
        Box::pin(inference_generate::issue_resolved(orch, issue_id))
    }

    fn admit_launch<'a>(
        &'a self,
        orch: &'a Orchestrator,
        execution_id: &'a str,
        job_id: &'a str,
        backend: &'a str,
    ) -> BoxFuture<'a, Result<(), String>> {
        Box::pin(inference_generate::admit_launch(
            orch,
            execution_id,
            job_id,
            backend,
        ))
    }

    fn mark_run<'a>(
        &'a self,
        private: &'a LocalDb,
        run_id: &'a str,
        job_id: Option<&'a str>,
        issue_ids: &'a [&'a str],
    ) -> BoxFuture<'a, Result<Option<String>, String>> {
        Box::pin(scope::mark_run(private, run_id, job_id, issue_ids))
    }

    fn before_confirm<'a>(
        &'a self,
        orch: &'a Orchestrator,
        owning: &'a LocalDb,
        job_id: &'a str,
    ) -> BoxFuture<'a, Result<Option<SavedProfile>, ConfirmError>> {
        Box::pin(profile::before_confirm(orch, owning, job_id))
    }

    fn after_confirm<'a>(
        &'a self,
        orch: &'a Orchestrator,
        saved: &'a SavedProfile,
    ) -> BoxFuture<'a, ()> {
        Box::pin(profile::after_confirm(orch, saved))
    }

    fn control(&self) -> &dyn DeploymentControl {
        self
    }
}

impl DeploymentControl for InferenceHost {
    fn request<'a>(
        &'a self,
        db: &'a LocalDb,
        heads: &'a dyn Heads,
        id: &'a str,
        request: Request,
        now_ms: i64,
    ) -> BoxFuture<'a, Result<String, String>> {
        Box::pin(inference_control::request(db, heads, id, request, now_ms))
    }

    fn launch<'a>(
        &'a self,
        db: &'a LocalDb,
        heads: &'a dyn Heads,
        id: &'a DeploymentId,
        now_ms: i64,
    ) -> BoxFuture<'a, Result<(), String>> {
        Box::pin(inference_control::launch(db, heads, id, now_ms))
    }

    fn note_waiting<'a>(
        &'a self,
        db: &'a LocalDb,
        id: &'a DeploymentId,
        on: String,
        now_ms: i64,
    ) -> BoxFuture<'a, Result<(), String>> {
        Box::pin(inference_control::note_waiting(db, id, on, now_ms))
    }

    fn note_withheld<'a>(
        &'a self,
        db: &'a LocalDb,
        id: &'a DeploymentId,
        on: String,
        now_ms: i64,
    ) -> BoxFuture<'a, Result<(), String>> {
        Box::pin(inference_control::note_withheld(db, id, on, now_ms))
    }

    fn refuse<'a>(
        &'a self,
        db: &'a LocalDb,
        id: &'a DeploymentId,
        reason: String,
        now_ms: i64,
    ) -> BoxFuture<'a, Result<(), String>> {
        Box::pin(inference_control::refuse(db, id, reason, now_ms))
    }
}
