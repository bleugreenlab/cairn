use cairn_db::storage::publications::Started;
use futures_util::future::BoxFuture;

use crate::orchestrator::Orchestrator;

pub trait PublicationPort: Send + Sync {
    fn boot<'a>(&'a self, orch: &'a Orchestrator) -> BoxFuture<'a, ()>;
    fn note_base_advance(&self, orch: &Orchestrator, project_id: &str);
    fn start<'a>(
        &'a self,
        orch: &'a Orchestrator,
        project_id: &'a str,
        request: StartRequest,
    ) -> BoxFuture<'a, Result<Started, String>>;
    fn started_by<'a>(
        &'a self,
        orch: &'a Orchestrator,
        start_key: &'a str,
    ) -> BoxFuture<'a, Result<Option<Started>, String>>;
}

#[derive(Debug, Clone, Default)]
pub struct StartRequest {
    pub kind: Option<String>,
    pub commit: Option<String>,
    pub force: Vec<String>,
    pub tool: Option<String>,
    pub requested_by: Option<String>,
    pub trigger: String,
    pub version: Option<String>,
    pub act_id: Option<String>,
    pub rehearsal: bool,
    pub start_key: Option<String>,
    pub channel: Option<String>,
}

pub fn dev_version(base: &str, first_parent_count: u64) -> Result<String, String> {
    if !is_release_version(base) {
        return Err(format!("the base version must be X.Y.Z, not `{base}`"));
    }
    let mut parts = base.split('.').map(|part| part.parse::<u64>());
    let (Some(Ok(major)), Some(Ok(minor)), Some(Ok(patch))) =
        (parts.next(), parts.next(), parts.next())
    else {
        return Err(format!("the base version `{base}` does not parse"));
    };
    Ok(format!(
        "{major}.{minor}.{}-dev.{first_parent_count}",
        patch + 1
    ))
}

pub fn is_release_version(version: &str) -> bool {
    let parts: Vec<&str> = version.split('.').collect();
    parts.len() == 3
        && parts.iter().all(|part| {
            !part.is_empty()
                && part.bytes().all(|b| b.is_ascii_digit())
                && (part.len() == 1 || !part.starts_with('0'))
        })
}
