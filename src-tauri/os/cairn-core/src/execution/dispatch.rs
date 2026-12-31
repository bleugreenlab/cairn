use crate::models::TriggerEvent;
use crate::orchestrator::Orchestrator;

pub fn process_trigger_event(orch: &Orchestrator, event: TriggerEvent) {
    match event {
        TriggerEvent::JobEnded { job_id } => {
            orch.inference().job_ended(orch, &job_id);
        }
    }
}
