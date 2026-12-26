#[derive(Debug, Clone)]
pub enum TriggerEvent {
    JobEnded { job_id: String },
}
