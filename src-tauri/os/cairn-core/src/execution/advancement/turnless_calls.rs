use crate::execution::jobs::liveness::{Liveness, WorkObserver};
use crate::models::JobStatus;
use crate::orchestrator::Orchestrator;
use cairn_attention::push::{push_fingerprinted_conn, Boundary, Wake};
use cairn_core_base::storage::{DbResult, LocalDb, RowExt};
use std::collections::BTreeMap;

pub(crate) async fn sweep_turnless_calls(orch: &Orchestrator) {
    let observer = match WorkObserver::read(orch).await {
        Ok(observer) => observer,
        Err(error) => {
            log::warn!("turnless call recovery could not observe work: {error}");
            return;
        }
    };
    for db in orch.db.all_dbs().await {
        match settle_calls(&db, &observer).await {
            Ok(settled) => {
                for children in settled.into_values() {
                    for (child, _) in &children {
                        let change =
                            cairn_db::changes::job_db_change_for_id(&db, child, "update").await;
                        let _ = orch.services.emitter.emit("db-change", change);
                    }
                    orch.notifier.emit_change("attention_pushes");
                }
            }
            Err(error) => log::warn!("turnless call recovery: {error}"),
        }
    }
}

type Settled = BTreeMap<String, Vec<(String, JobStatus)>>;

async fn settle_calls(db: &LocalDb, observer: &WorkObserver) -> DbResult<Settled> {
    let observer = observer.clone();
    db.write(move |conn| {
        let observer = observer.clone();
        Box::pin(async move {
            let mut rows = conn.query(
                "SELECT j.id, j.parent_job_id
                 FROM jobs j
                 WHERE j.recipe_node_id IS NULL AND j.parent_job_id IS NOT NULL
                   AND j.status IN ('running', 'pending', 'blocked')
                   AND NOT EXISTS (SELECT 1 FROM turns t WHERE t.job_id = j.id)
                 ORDER BY j.id",
                (),
            ).await?;
            let mut candidates = Vec::new();
            while let Some(row) = rows.next().await? {
                candidates.push((row.text(0)?, row.text(1)?));
            }
            drop(rows);
            let mut settled = Settled::new();
            for (job, parent) in candidates {
                if observer.job_conn(conn, &job).await? != Liveness::Dead {
                    continue;
                }
                let caller_terminal = {
                    let mut rows = conn.query("SELECT status FROM jobs WHERE id = ?1", (parent.as_str(),)).await?;
                    rows.next().await?
                        .map(|row| row.text(0))
                        .transpose()?
                        .is_some_and(|status| matches!(status.as_str(), "complete" | "failed" | "cancelled"))
                };
                let caller_gone = caller_terminal
                    || observer.job_conn(conn, &parent).await? == Liveness::Dead;
                if let Some(status) = cairn_workflow::advancement::recompute::
                    reduce_delegated_child_job_with_caller_gone_conn(conn, &job, caller_gone).await?
                {
                    settled.entry(parent).or_default().push((job, status));
                }
            }
            for (parent, children) in &settled {
                let fingerprint = children.iter().map(|(id, status)| format!("{id}:{status}"))
                    .collect::<Vec<_>>().join(",");
                let complete = children.iter().filter(|(_, status)| *status == JobStatus::Complete).count();
                let failed = children.len() - complete;
                let list = children.iter().map(|(id, status)| format!("- {id}: {status}"))
                    .collect::<Vec<_>>().join("\n");
                let content = format!(
                    "Recovered {} calls with no turn: {complete} complete, {failed} failed. \
                     Calls without a run failed because their caller ended before this call started.\n{list}",
                    children.len()
                );
                // WHY: The parked-parent healer owns dependency wakes; this fact must stay passive.
                push_fingerprinted_conn(conn, parent, &content, Wake::Passive, Boundary::Event,
                    &format!("call-recovery:{parent}"), Some(&fingerprint), true).await?;
            }
            Ok(settled)
        })
    }).await
}

#[cfg(feature = "test-utils")]
pub async fn settle_calls_for_test(db: &LocalDb, observer: &WorkObserver) -> DbResult<Settled> {
    settle_calls(db, observer).await
}
