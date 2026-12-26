use crate::models::TriggerEvent;
use crate::orchestrator::Orchestrator;

pub fn process_trigger_event(orch: &Orchestrator, event: TriggerEvent) {
    match event {
        TriggerEvent::JobEnded { job_id } => {
            crate::orchestrator::inference_generate::after_job_ended(orch, &job_id);
        }
    }
}
