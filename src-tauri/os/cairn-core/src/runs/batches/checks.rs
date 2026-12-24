use cairn_common::executor_protocol::CellExecutionMeta;

#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
pub struct CheckExecResult {
    pub exit_code: Option<i32>,
    pub output: String,
    pub timed_out: bool,
    pub duration_ms: Option<i64>,
    pub provenance: Option<CellExecutionMeta>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub unapplied_changes: Vec<String>,
    #[serde(skip)]
    #[doc(hidden)]
    pub publication: Option<crate::fleet::PublicationCoordination>,
}

pub fn check_stream_id(tool_use_id: &str, index: usize) -> String {
    format!("{tool_use_id}:check-{index}")
}
