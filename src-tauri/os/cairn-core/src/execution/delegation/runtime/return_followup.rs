use crate::messages::queued::DeliveryUrgency;
use crate::models::DelegationOrigin;
use crate::orchestrator::Orchestrator;
use cairn_core_base::storage::{DbResult, RowExt};
use cairn_db::turso::params;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum MissingReturn {
    NotOwed,
    Asked,
    AwaitingReply,
    Abandoned,
}

pub fn settle_missing_return(
    orch: &Orchestrator,
    job_id: &str,
    run_id: &str,
) -> Result<MissingReturn, String> {
    let dbs = orch.db.clone();
    let job_id = job_id.to_string();
    let run_id = run_id.to_string();
    cairn_core_base::storage::run_db_blocking(move || async move {
        let db = cairn_core_base::routing::owning_db_for_job(&dbs, &job_id)
            .await
            .map_err(|e| e.to_string())?;
        db.write(|conn| {
            let job_id = job_id.clone();
            let run_id = run_id.clone();
            Box::pin(async move { settle_conn(conn, &job_id, &run_id).await })
        })
        .await
        .map_err(|e| e.to_string())
    })
}

fn reprompt_idempotency_key(job_id: &str) -> String {
    format!("return-followup:{job_id}")
}

fn reprompt_text(artifact_name: &str, cut: Option<&cairn_db::job_head::CutTurns>) -> String {
    match cut {
        Some(cuts) => format!(
            "{}, before you called `return`, so your parent has received nothing. Continue \
             where you left off and call `return` with your result (write it to \
             `cairn:~/{artifact_name}`), or with an account of why you could not finish.",
            crate::messages::cut_turn::your_last_turn_was_cut(cuts)
        ),
        None => format!(
            "Your task ended without calling `return`, so your parent has received nothing. \
             Call `return` now with your result (write it to `cairn:~/{artifact_name}`), or \
             with an account of why you could not finish."
        ),
    }
}

pub struct WorkTurn {
    pub(crate) id: String,
    pub(crate) state: String,
    pub(crate) user_stopped: bool,
    retry_terminal: bool,
    pub(crate) created_at: i64,
    pub(crate) sequence: i64,
    pub(crate) truncated: bool,
}

impl WorkTurn {
    pub(crate) fn ended_owing_output(&self) -> bool {
        let ended = self.state == "complete" || (self.state == "interrupted" && self.truncated);
        ended && !self.user_stopped && !self.retry_terminal
    }
}

pub async fn latest_work_turn(
    conn: &cairn_core_base::storage::TrackedConnection,
    job_id: &str,
) -> DbResult<Option<WorkTurn>> {
    let mut rows = conn
        .query(
            "SELECT t.id, t.state,
                    COALESCE(t.end_reason, '') = 'user_stop'
                      OR COALESCE(r.exit_reason, '') = 'user_stop',
                    t.created_at, t.sequence, t.end_reason, r.exit_reason
             FROM turns t LEFT JOIN runs r ON r.id = t.run_id
             WHERE t.job_id = ?1
             ORDER BY t.created_at DESC, t.sequence DESC
             LIMIT 1",
            params![job_id],
        )
        .await?;
    let Some(row) = rows.next().await? else {
        return Ok(None);
    };
    let end_reason = row.opt_text(5)?.and_then(|reason| reason.parse().ok());
    Ok(Some(WorkTurn {
        id: row.text(0)?,
        state: row.text(1)?,
        user_stopped: row.i64(2)? != 0,
        retry_terminal: end_reason == Some(crate::models::TurnEndReason::ProviderRetryTerminal)
            || row
                .opt_text(6)?
                .as_deref()
                .is_some_and(crate::orchestrator::lifecycle::is_codex_retry_terminal_reason),
        created_at: row.i64(3)?,
        sequence: row.i64(4)?,
        truncated: end_reason.is_some_and(|reason| reason.truncates_work()),
    }))
}

#[track_caller]
fn exists<'a, C, P>(
    conn: &'a C,
    sql: &'a str,
    args: P,
) -> impl std::future::Future<Output = DbResult<bool>> + Send + 'a
where
    C: cairn_db::storage::QueryConn + ?Sized,
    P: cairn_db::turso::IntoParams + Send + 'a,
{
    let row = conn.query_first_row(sql, args);
    async move { Ok(row.await?.is_some()) }
}

pub async fn system_direct_seen_by(
    conn: &cairn_core_base::storage::TrackedConnection,
    job_id: &str,
    idempotency_key: &str,
    latest: &WorkTurn,
) -> DbResult<bool> {
    let message_id = crate::messages::delivery::system_direct_once_message_id(idempotency_key);
    let key = crate::orchestrator::attention_push::direct_push_key(&message_id, None);
    let mut rows = conn
        .query(
            "SELECT e.turn_id, t.created_at, t.sequence
             FROM attention_pushes ap
             LEFT JOIN events e ON e.id = ap.delivered_event_id
             LEFT JOIN turns t ON t.id = e.turn_id
             WHERE ap.recipient = ?1 AND ap.key = ?2 AND ap.delivered_event_id IS NOT NULL
             LIMIT 1",
            params![job_id, key.as_str()],
        )
        .await?;
    let Some(row) = rows.next().await? else {
        return Ok(false);
    };
    Ok(match (row.opt_text(0)?, row.opt_i64(1)?, row.opt_i64(2)?) {
        (Some(turn_id), _, _) if turn_id == latest.id => true,
        (Some(_), Some(created_at), Some(sequence)) => {
            (created_at, sequence) < (latest.created_at, latest.sequence)
        }
        _ => true,
    })
}

async fn settle_conn(
    conn: &cairn_core_base::storage::TrackedConnection,
    job_id: &str,
    run_id: &str,
) -> DbResult<MissingReturn> {
    let mut rows = conn
        .query(
            "SELECT status, execution_id, return_followup_turn_id, return_abandoned_at IS NOT NULL
             FROM jobs WHERE id = ?1",
            params![job_id],
        )
        .await?;
    let Some(row) = rows.next().await? else {
        return Ok(MissingReturn::NotOwed);
    };
    let (status, execution_id, followup_turn_id, abandoned) = (
        row.text(0)?,
        row.opt_text(1)?,
        row.opt_text(2)?,
        row.i64(3)? != 0,
    );
    drop(rows);
    if status != "blocked" || abandoned {
        return Ok(MissingReturn::NotOwed);
    }
    let Some(execution_id) = execution_id else {
        return Ok(MissingReturn::NotOwed);
    };
    let Some(packet) =
        cairn_workflow::delegated_packets::find_by_result_job(conn, &execution_id, job_id).await?
    else {
        return Ok(MissingReturn::NotOwed);
    };
    if packet.origin == DelegationOrigin::CallTool {
        return Ok(MissingReturn::NotOwed);
    }
    let artifact_name = packet.output_contract.artifact_name();
    if exists(
        conn,
        "SELECT 1 FROM artifacts WHERE job_id = ?1 AND output_name = ?2 LIMIT 1",
        params![job_id, artifact_name.as_str()],
    )
    .await?
    {
        return Ok(MissingReturn::NotOwed);
    }
    let Some(latest) = latest_work_turn(conn, job_id).await? else {
        return Ok(MissingReturn::NotOwed);
    };
    if !latest.ended_owing_output() {
        return Ok(MissingReturn::NotOwed);
    }
    if exists(
        conn,
        "SELECT 1 FROM jobs WHERE parent_job_id = ?1
           AND status NOT IN ('complete', 'failed', 'cancelled') LIMIT 1",
        params![job_id],
    )
    .await?
    {
        return Ok(MissingReturn::NotOwed);
    }

    let now = chrono::Utc::now().timestamp();
    match followup_turn_id {
        None => {
            let claimed = conn
                .execute(
                    "UPDATE jobs SET return_followup_turn_id = ?1, updated_at = ?2
                     WHERE id = ?3 AND return_followup_turn_id IS NULL",
                    params![latest.id.as_str(), now, job_id],
                )
                .await?;
            if claimed == 0 {
                return Ok(MissingReturn::AwaitingReply);
            }
            let cut = if latest.truncated {
                cairn_db::job_head::cut_turns_at_head_conn(conn, job_id)
                    .await?
                    .filter(|cuts| cuts.head().turn_id == latest.id)
            } else {
                None
            };
            crate::messages::delivery::insert_system_direct_push_once_conn(
                conn,
                job_id,
                Some(run_id),
                &reprompt_text(&artifact_name, cut.as_ref()),
                DeliveryUrgency::Queue,
                &reprompt_idempotency_key(job_id),
            )
            .await?;
            Ok(MissingReturn::Asked)
        }
        Some(asked_at) if asked_at == latest.id => Ok(MissingReturn::AwaitingReply),
        Some(_) => {
            if !system_direct_seen_by(conn, job_id, &reprompt_idempotency_key(job_id), &latest)
                .await?
            {
                return Ok(MissingReturn::AwaitingReply);
            }
            let marked = conn
                .execute(
                    "UPDATE jobs SET return_abandoned_at = ?1, updated_at = ?1
                     WHERE id = ?2 AND return_abandoned_at IS NULL",
                    params![now, job_id],
                )
                .await?;
            Ok(if marked == 0 {
                MissingReturn::NotOwed
            } else {
                MissingReturn::Abandoned
            })
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn a_reprompt_whose_delivery_event_was_archived_was_seen() {
        let db = cairn_core_base::storage::migrated_test_db("return-reprompt-archived.db").await;
        db.execute_script(
            "INSERT INTO projects(id, workspace_id, name, key, repo_path, created_at, updated_at)
               VALUES ('p', 'default', 'P', 'PRJ', '/tmp/p', 1, 1);
             INSERT INTO jobs(id, project_id, status, created_at, updated_at)
               VALUES ('task', 'p', 'blocked', 1, 1);",
        )
        .await
        .unwrap();
        let conn = db.connect().await.unwrap();
        let latest = WorkTurn {
            id: "turn-now".into(),
            state: "complete".into(),
            user_stopped: false,
            created_at: 100,
            sequence: 9,
            truncated: false,
            retry_terminal: false,
        };
        let key = reprompt_idempotency_key("task");
        let seen = || system_direct_seen_by(&conn, "task", &key, &latest);
        assert!(!seen().await.unwrap());

        let message_id = crate::messages::delivery::system_direct_once_message_id(
            &reprompt_idempotency_key("task"),
        );
        let key = crate::orchestrator::attention_push::direct_push_key(&message_id, None);
        conn.execute(
            "INSERT INTO attention_pushes(id, recipient, content_ref, wake, boundary, key, created_at)
             VALUES ('reprompt', 'task', 'r', 'wake', 'event', ?1, 1)",
            params![key.as_str()],
        )
        .await
        .unwrap();
        assert!(!seen().await.unwrap(), "queued, never delivered");

        conn.execute(
            "UPDATE attention_pushes SET delivered_event_id = 'archived-delivery'",
            (),
        )
        .await
        .unwrap();
        assert!(seen().await.unwrap(), "delivered by an event no longer hot");
    }
}
