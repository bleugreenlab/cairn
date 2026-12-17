use cairn_db::{
    storage::{DbResult, LocalDb, RowExt},
    turso::params,
};
use std::{collections::HashSet, sync::Arc};
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TerminalRecovery {
    Fenced,
    AlreadyRecovering,
    NotRecoverable,
}

pub async fn mark_terminal_recovering(
    db: Arc<LocalDb>,
    session_id: String,
) -> DbResult<TerminalRecovery> {
    db.write(|conn| {
        let session_id = session_id.clone();
        Box::pin(async move {
            let now = chrono::Utc::now().timestamp();
            if conn
                .execute(
                    "UPDATE job_terminals SET status = 'recovering', lost_at = COALESCE(lost_at, ?2)
                     WHERE session_id = ?1 AND status = 'running'",
                    params![session_id.as_str(), now],
                )
                .await?
                > 0
            {
                return Ok(TerminalRecovery::Fenced);
            }
            let mut rows = conn
                .query(
                    "SELECT status FROM job_terminals WHERE session_id = ?1 LIMIT 1",
                    params![session_id.as_str()],
                )
                .await?;
            let status = rows.next().await?.map(|row| row.text(0)).transpose()?;
            Ok(match status.as_deref() {
                Some("recovering") => TerminalRecovery::AlreadyRecovering,
                _ => TerminalRecovery::NotRecoverable,
            })
        })
    })
    .await
}

pub async fn clear_unadvertised_exited_terminal_lease_bindings(
    db: &LocalDb,
    advertised: &HashSet<(String, String, u64)>,
) -> DbResult<u64> {
    let advertised = advertised.clone();
    db.write(|conn| {
        let advertised = advertised.clone();
        Box::pin(async move {
            let mut rows = conn
                .query(
                    "SELECT residency_holder, residency_incarnation_id, cell_epoch
                     FROM job_terminals
                     WHERE status = 'exited' AND residency_holder IS NOT NULL",
                    (),
                )
                .await?;
            let mut stale = Vec::new();
            while let Some(row) = rows.next().await? {
                let fence = (row.text(0)?, row.text(1)?, row.i64(2)? as u64);
                if !advertised.contains(&fence) {
                    stale.push(fence);
                }
            }
            drop(rows);
            let mut updated = 0;
            for (residency_holder, incarnation_id, cell_epoch) in stale {
                updated += conn
                    .execute(
                        "UPDATE job_terminals
                         SET residency_holder = NULL, residency_incarnation_id = NULL, cell_epoch = NULL,
                             process_generation = NULL
                         WHERE status = 'exited' AND residency_holder = ?1
                           AND residency_incarnation_id = ?2 AND cell_epoch = ?3",
                        params![residency_holder, incarnation_id, cell_epoch as i64],
                    )
                    .await?;
            }
            Ok(updated)
        })
    })
    .await
}
