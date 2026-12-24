use crate::models::RunStatus;
use crate::orchestrator::Orchestrator;
use cairn_core_base::storage::{DbError, LocalDb, RowExt};
use cairn_db::turso::params;
pub use cairn_session::backends::run_state::*;
use std::sync::Arc;

// WHY: The transcript stream's run foreign key must resolve in the owning database.
// Resolve once at launch so the reader never scans databases per event.
pub(in crate::backends) fn resolve_run_db(
    backend_name: &str,
    orch: &Orchestrator,
    run_id: &str,
) -> Result<Arc<LocalDb>, String> {
    let dbs = orch.db.clone();
    let run_id = run_id.to_string();
    run_backend_db(backend_name, async move {
        cairn_core_base::routing::owning_db_for_run(&dbs, &run_id)
            .await
            .map_err(|e| e.to_string())
    })
}

pub(in crate::backends) fn record_run_account(
    backend_name: &str,
    db: &Arc<LocalDb>,
    run_id: &str,
    account_id: Option<&str>,
) {
    let Some(account_id) = account_id.map(str::to_string) else {
        return;
    };
    let db = db.clone();
    let run = run_id.to_string();
    if let Err(error) = run_backend_db(backend_name, async move {
        db.execute(
            "UPDATE runs SET account_id = ?1 WHERE id = ?2",
            params![account_id.as_str(), run.as_str()],
        )
        .await
        .map_err(|error| error.to_string())
    }) {
        log::warn!("Failed to record the launch account of run {run_id}: {error}");
    }
}

pub(in crate::backends) fn transition_run_to_live(
    backend_name: &str,
    orch: &Orchestrator,
    db: &Arc<LocalDb>,
    run_id: &str,
) -> Result<(), String> {
    let db = db.clone();
    let emit_db = db.clone();
    let run_id = run_id.to_string();
    let emit_run_id = run_id.clone();
    let transitioned = run_backend_db(backend_name, async move {
        db.write(|conn| {
            let run_id = run_id.clone();
            Box::pin(async move {
                let mut rows = conn
                    .query(
                        "SELECT status
                         FROM runs
                         WHERE id = ?1",
                        params![run_id.as_str()],
                    )
                    .await?;
                let row = rows
                    .next()
                    .await?
                    .ok_or_else(|| DbError::internal(format!("run {} not found", run_id)))?;
                let current = row
                    .opt_text(0)?
                    .ok_or_else(|| DbError::internal(format!("run {} has no status", run_id)))?;
                let from: RunStatus = current.parse().map_err(|_| {
                    DbError::internal(format!(
                        "unparseable run status for {}: {}",
                        run_id, current
                    ))
                })?;
                if from == RunStatus::Live {
                    return Ok(false);
                }
                if !matches!(from, RunStatus::Starting) {
                    return Err(DbError::internal(format!(
                        "run transition not allowed: {} -> {}",
                        from,
                        RunStatus::Live
                    )));
                }
                let now = chrono::Utc::now().timestamp() as i32;
                let live = RunStatus::Live.to_string();
                conn.execute(
                    "UPDATE runs
                     SET status = ?1,
                         started_at = ?2,
                         updated_at = ?2
                     WHERE id = ?3",
                    params![live.as_str(), now, run_id.as_str()],
                )
                .await?;
                Ok(true)
            })
        })
        .await
        .map_err(|e| e.to_string())
    })?;
    if !transitioned {
        return Ok(());
    }
    let change = run_backend_db(backend_name, async move {
        Ok(crate::notify::run_db_change_for_id(&emit_db, &emit_run_id, "update").await)
    })?;
    let _ = orch.services.emitter.emit("db-change", change);
    Ok(())
}
