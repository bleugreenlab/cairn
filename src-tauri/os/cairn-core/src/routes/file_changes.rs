use crate::orchestrator::Orchestrator;
use cairn_core_base::storage::{LocalDb, RowExt};
use cairn_db::turso::params;
use std::sync::Arc;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FileChangeInput {
    pub path: String,
    pub previous_path: Option<String>,
    pub status: String,
    pub additions: i32,
    pub deletions: i32,
}

pub fn file_changes_from_patch(patch: &str) -> Vec<FileChangeInput> {
    cairn_core_base::jj::parse_git_diff(patch)
        .into_iter()
        .filter(|change| !change.path.is_empty())
        .map(|change| FileChangeInput {
            path: change.path,
            previous_path: change.previous_path,
            status: change.status,
            additions: change.additions,
            deletions: change.deletions,
        })
        .collect()
}

pub async fn record_file_changes(
    orch: &Orchestrator,
    db: Arc<LocalDb>,
    job_id: &str,
    changes: &[FileChangeInput],
) {
    if changes.is_empty() {
        return;
    }
    let rows: Vec<(String, FileChangeInput)> = changes
        .iter()
        .map(|change| (uuid::Uuid::new_v4().to_string(), change.clone()))
        .collect();
    let owned_job_id = job_id.to_string();
    let written = db
        .write(|conn| {
            let rows = rows.clone();
            let job_id = owned_job_id.clone();
            Box::pin(async move {
                let now = chrono::Utc::now().timestamp();
                for (id, change) in rows {
                    conn.execute(
                        "INSERT INTO file_changes (
                            id, job_id, file_path, status, additions, deletions,
                            previous_path, created_at
                         ) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8)",
                        params![
                            id.as_str(),
                            job_id.as_str(),
                            change.path.as_str(),
                            change.status.as_str(),
                            change.additions,
                            change.deletions,
                            change.previous_path.as_deref(),
                            now
                        ],
                    )
                    .await?;
                }
                Ok(())
            })
        })
        .await;
    if let Err(error) = written {
        log::warn!(
            "Failed to record {} file change(s) for job {job_id}: {error}",
            changes.len()
        );
        return;
    }
    for (id, change) in rows {
        spawn_file_changed_mint(
            orch,
            db.clone(),
            RecordedFileChange {
                id,
                job_id: job_id.to_string(),
                path: change.path,
                previous_path: change.previous_path,
                status: change.status,
                additions: change.additions,
                deletions: change.deletions,
            },
        );
    }
    let _ = orch.services.emitter.emit(
        "db-change",
        crate::notify::file_changes_db_change_for_job(&db, job_id, "insert").await,
    );
}

pub struct RecordedFileChange {
    pub id: String,
    pub job_id: String,
    pub path: String,
    pub previous_path: Option<String>,
    pub status: String,
    pub additions: i32,
    pub deletions: i32,
}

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
