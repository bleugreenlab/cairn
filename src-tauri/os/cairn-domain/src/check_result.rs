#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub struct CheckResultIdentity {
    pub project_id: String,
    pub check_name: String,
    pub input_hash: String,
}

impl CheckResultIdentity {
    pub fn new(project_id: &str, check_name: &str, input_hash: &str) -> Self {
        Self {
            project_id: project_id.to_string(),
            check_name: check_name.to_string(),
            input_hash: input_hash.to_string(),
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct RecordedCheckObservation {
    pub id: String,
    pub number: u64,
    pub ran_at: i64,
    pub environment_fingerprint: String,
    pub executor_id: Option<String>,
    pub reusable: bool,
}
