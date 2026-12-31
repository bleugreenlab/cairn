use cairn_core_base::storage::LocalDb;
use cairn_inference::control::Request;
use cairn_inference::DeploymentId;
use futures_util::future::BoxFuture;

use crate::execution::checkpoints::ConfirmError;
use crate::orchestrator::inference_records::{GenerationRow, Heads};
use crate::orchestrator::Orchestrator;

pub trait InferencePort: Send + Sync {
    fn start_control(&self, orch: &Orchestrator);
    fn start_recovery(&self, orch: &Orchestrator);
    fn job_ended(&self, orch: &Orchestrator, job_id: &str);
    fn operator_stopped(&self, orch: &Orchestrator, job_id: &str);
    fn issue_resolved<'a>(
        &'a self,
        orch: &'a Orchestrator,
        issue_id: &'a str,
    ) -> BoxFuture<'a, Result<(), String>>;
    fn admit_launch<'a>(
        &'a self,
        orch: &'a Orchestrator,
        execution_id: &'a str,
        job_id: &'a str,
        backend: &'a str,
    ) -> BoxFuture<'a, Result<(), String>>;
    fn mark_run<'a>(
        &'a self,
        private: &'a LocalDb,
        run_id: &'a str,
        job_id: Option<&'a str>,
        issue_ids: &'a [&'a str],
    ) -> BoxFuture<'a, Result<Option<String>, String>>;
    fn before_confirm<'a>(
        &'a self,
        orch: &'a Orchestrator,
        owning: &'a LocalDb,
        job_id: &'a str,
    ) -> BoxFuture<'a, Result<Option<SavedProfile>, ConfirmError>>;
    fn after_confirm<'a>(
        &'a self,
        orch: &'a Orchestrator,
        saved: &'a SavedProfile,
    ) -> BoxFuture<'a, ()>;
    fn request<'a>(
        &'a self,
        db: &'a LocalDb,
        heads: &'a dyn Heads,
        id: &'a str,
        request: Request,
        now_ms: i64,
    ) -> BoxFuture<'a, Result<String, String>>;
    fn launch<'a>(
        &'a self,
        db: &'a LocalDb,
        heads: &'a dyn Heads,
        id: &'a DeploymentId,
        now_ms: i64,
    ) -> BoxFuture<'a, Result<(), String>>;
    fn note_waiting<'a>(
        &'a self,
        db: &'a LocalDb,
        id: &'a DeploymentId,
        on: String,
        now_ms: i64,
    ) -> BoxFuture<'a, Result<(), String>>;
    fn refuse<'a>(
        &'a self,
        db: &'a LocalDb,
        id: &'a DeploymentId,
        reason: String,
        now_ms: i64,
    ) -> BoxFuture<'a, Result<(), String>>;
}

#[derive(Debug, Clone, PartialEq)]
pub struct SavedProfile {
    pub artifact_id: String,
    pub ended: Option<GenerationRow>,
}
