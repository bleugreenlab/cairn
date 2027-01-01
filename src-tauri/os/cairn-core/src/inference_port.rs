use cairn_core_base::storage::LocalDb;
use futures_util::future::BoxFuture;

use crate::execution::checkpoints::ConfirmError;
use crate::orchestrator::Orchestrator;
use cairn_fleet::models::records::GenerationRow;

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
    fn control(&self) -> &dyn cairn_fleet::models::DeploymentControl;
}

#[derive(Debug, Clone, PartialEq)]
pub struct SavedProfile {
    pub artifact_id: String,
    pub ended: Option<GenerationRow>,
}
