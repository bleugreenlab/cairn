use crate::issues::{crud, relations};
use crate::orchestrator::Orchestrator;
use cairn_core_base::storage::{LocalDb, RowExt};
use cairn_db::turso::params;

async fn run_ids_for_issue(db: &LocalDb, issue_id: &str) -> Result<Vec<String>, String> {
    let issue_id = issue_id.to_string();
    db.read(|conn| {
        let issue_id = issue_id.clone();
        Box::pin(async move {
            let mut rows = conn
                .query(
                    "SELECT id FROM runs WHERE issue_id = ?1",
                    params![issue_id.as_str()],
                )
                .await?;
            let mut run_ids = Vec::new();
            while let Some(row) = rows.next().await? {
                run_ids.push(row.text(0)?);
            }
            Ok(run_ids)
        })
    })
    .await
    .map_err(|e| format!("Failed to load issue run ids: {e}"))
}

pub async fn delete_issue(orch: &Orchestrator, issue_id: &str) -> Result<(), String> {
    let owning_db = cairn_core_base::issues::queries::owning_db_for_issue(&orch.db, issue_id)
        .await
        .map_err(|e| e.to_string())?;

    let issue = crud::get(&owning_db, issue_id)
        .await
        .map_err(|e| e.to_string())?
        .ok_or_else(|| format!("Issue not found: {issue_id}"))?;
    let issue_uri = relations::issue_uri_for_id_db(&owning_db, issue_id)
        .await
        .ok();
    let run_ids = run_ids_for_issue(&orch.db.local, issue_id).await?;

    crate::execution::teardown::cleanup_issue_jobs(
        orch,
        crate::execution::teardown::TeardownScope::DeletedIssue(issue_id.to_string()),
        crate::execution::teardown::TeardownReason::Discarded,
    )
    .await?;

    for run_id in &run_ids {
        let _ = crate::orchestrator::lifecycle::kill_session(orch, run_id);
    }

    let released = crud::delete_db(&owning_db, issue_id, &orch.anon_device_manager.device_id())
        .await
        .map_err(|e| e.to_string())?;

    if released {
        if let Err(error) = crate::execution::queue::settle(orch).await {
            log::warn!("Queue settlement after issue deletion failed: {error}");
        }
    }

    if let Some(uri) = issue_uri.as_deref() {
        orch.enqueue_resource_delete(uri);
    }

    let _ = orch.services.emitter.emit(
        "db-change",
        crate::notify::issue_db_change(&issue, "delete"),
    );
    orch.invalidate_sidebar_active_issues();

    log::info!("Deleted issue {}", issue_id);
    Ok(())
}
