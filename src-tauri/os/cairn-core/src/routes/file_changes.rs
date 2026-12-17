//! Route facts emitted for writes recorded in the file-change ledger.

use crate::orchestrator::Orchestrator;
use cairn_core_base::storage::RowExt;

/// One agent write the `file_changes` ledger just recorded.
pub struct RecordedFileChange {
    pub id: String,
    pub job_id: String,
    pub path: String,
    pub previous_path: Option<String>,
    pub status: String,
    pub additions: i32,
    pub deletions: i32,
}

/// Mint the `file_changed` fact for a recorded agent write. The job's project
/// and node are read inside the spawned task, so the write handler waits on
/// nothing. The writing job is the fact's actor, so its own standing triggers
/// never wake it.
pub fn spawn_file_changed_mint(
    orch: &Orchestrator,
    db: std::sync::Arc<cairn_core_base::storage::LocalDb>,
    change: RecordedFileChange,
) {
    let task_orch = orch.clone();
    crate::routes::spawn_mint_deferred(orch, async move {
        let job_id = change.job_id.clone();
        let (project_id, project_key) = db
            .query_opt(
                "SELECT p.id, p.key FROM jobs j JOIN projects p ON p.id = j.project_id WHERE j.id = ?1",
                (job_id.clone(),),
                |row| Ok((row.text(0)?, row.text(1)?)),
            )
            .await
            .map_err(|error| error.to_string())?
            .ok_or_else(|| format!("file change {} names no job with a project", change.id))?;
        let node = cairn_core_base::jobs::queries::home_uri_for_job(&db, &job_id)
            .await
            .map_err(|error| error.to_string())?
            .ok_or_else(|| format!("job {job_id} has no home URI"))?;
        let summary = format!(
            "{} {} (+{} −{})",
            change.path, change.status, change.additions, change.deletions
        );
        let mut fields = std::collections::BTreeMap::from([
            ("project".to_string(), serde_json::json!(project_key)),
            ("path".to_string(), serde_json::json!(change.path)),
            ("status".to_string(), serde_json::json!(change.status)),
            ("node".to_string(), serde_json::json!(node)),
            ("additions".to_string(), serde_json::json!(change.additions)),
            ("deletions".to_string(), serde_json::json!(change.deletions)),
        ]);
        if let Some(previous) = &change.previous_path {
            fields.insert("previousPath".to_string(), serde_json::json!(previous));
        }
        Ok(crate::routes::MintOwned {
            fact: crate::routes::RouteFact {
                source: "file_changed".into(),
                identity: format!("file-change:{}", change.id),
                fields,
                origin: Some(crate::routes::installation_machine_origin(&task_orch)?),
                summary: Some(summary),
                route_provenance: None,
            },
            record_ref: format!("{node}/changed?glob={}", change.path),
            record_id: Some(change.id),
            project_id: Some(project_id),
            presence: None,
            actor_job_id: Some(job_id),
        })
    });
}
