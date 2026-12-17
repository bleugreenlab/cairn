#[derive(Debug, Clone)]
pub struct DbTriggerSource {
    pub id: String,
    pub source_job_id: String,
    pub triggered_execution_id: String,
    pub created_at: i32,
}

#[derive(Debug)]
pub struct NewTriggerSource<'a> {
    pub id: &'a str,
    pub source_job_id: &'a str,
    pub triggered_execution_id: &'a str,
    pub created_at: i32,
}
