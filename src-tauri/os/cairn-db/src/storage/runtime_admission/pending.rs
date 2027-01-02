use std::collections::HashSet;

use crate::storage::{DbResult, LocalDb, RowExt};
use crate::turso::params;

pub(super) const PREPARED_LAUNCH_IS_READY_SQL: &str = "NOT EXISTS (
    SELECT 1 FROM prepared_ordinary_launches p
     WHERE p.request_id=runtime_admission_requests.request_id
       AND json_extract(p.runtime_capability_json,'$.launch_gate') IS NOT NULL
)";

pub(super) const RUN_QUEUE_ALLOWS_ADMISSION_SQL: &str = "NOT EXISTS (
    SELECT 1 FROM prepared_ordinary_launches p JOIN run_queue q ON q.execution_id=p.execution_id
     WHERE p.request_id=runtime_admission_requests.request_id AND p.origin='background'
       AND (q.parked_at IS NOT NULL OR (q.seat_place=0 AND (q.paced_grant IS NULL
         OR json_extract(p.runtime_capability_json,'$.paced_refusal')=json_extract(q.paced_grant,'$.id'))))
) AND NOT EXISTS (
    SELECT 1 FROM prepared_ordinary_launches p CROSS JOIN batch_merge_members m ON m.execution_id=p.execution_id
     WHERE p.request_id=runtime_admission_requests.request_id
       AND m.status IN ('batched', 'sealed', 'rebasing') AND m.status<>'rebasing'
)";

pub async fn launch_awaits_host(db: &LocalDb) -> DbResult<bool> {
    db.query_opt_i64(
        format!(
            "SELECT 1 FROM runtime_admission_requests
              WHERE state='queued' AND {RUN_QUEUE_ALLOWS_ADMISSION_SQL} LIMIT 1"
        ),
        (),
    )
    .await
    .map(|row| row.is_some())
}

const AWAITING_LAUNCH: &str = "r.state IN ('queued','leased','starting')";

pub const CALL_ADMISSION_WORKSPACE: &str = "local-runtime";

const ORDINARY_LAUNCH_PREFIX: &str = "ordinary:";
const CALL_LAUNCH_PREFIX: &str = "call:";

pub fn ordinary_launch_key(run_id: &str) -> String {
    format!("{ORDINARY_LAUNCH_PREFIX}{run_id}")
}

pub fn call_launch_key(run_id: &str) -> String {
    format!("{CALL_LAUNCH_PREFIX}{run_id}")
}

pub fn launch_run_id(launch_key: &str) -> Option<&str> {
    launch_key
        .strip_prefix(ORDINARY_LAUNCH_PREFIX)
        .or_else(|| launch_key.strip_prefix(CALL_LAUNCH_PREFIX))
}

#[derive(Debug)]
pub struct WaitingSupplyJob {
    pub project_id: String,
    pub agent_config_id: Option<String>,
    pub selection: Option<String>,
    pub model: Option<String>,
    pub pinned_account_id: Option<String>,
}

pub async fn waiting_supply_jobs(
    db: &LocalDb,
    exclude_job: Option<&str>,
) -> DbResult<Vec<WaitingSupplyJob>> {
    db.query_all(
        format!(
            "WITH queued AS (
                SELECT p.job_id,p.provider_account_id,p.model,
                       ROW_NUMBER() OVER (PARTITION BY p.job_id ORDER BY runtime_admission_requests.created_at DESC,p.request_id) AS latest
                FROM runtime_admission_requests
                JOIN prepared_ordinary_launches p USING (request_id)
                WHERE runtime_admission_requests.state='queued'
                  AND {RUN_QUEUE_ALLOWS_ADMISSION_SQL} AND {PREPARED_LAUNCH_IS_READY_SQL}
             ), waiting AS (
                SELECT job_id FROM queued
                UNION
                SELECT j.id FROM provider_limit_holds supply_hold
                JOIN jobs j ON j.id=supply_hold.job_id
                WHERE supply_hold.kind='launch' AND {}
             )
             SELECT j.project_id,j.agent_config_id,j.selection,COALESCE(q.model,j.model),q.provider_account_id
             FROM waiting JOIN jobs j ON j.id=waiting.job_id
             LEFT JOIN queued q ON q.job_id=j.id AND q.latest=1
             WHERE (?1 IS NULL OR j.id<>?1)
             ORDER BY j.id",
            crate::supply_hold_owns_job_sql!(),
        ),
        (exclude_job.map(str::to_owned),),
        |row| {
            Ok(WaitingSupplyJob {
                project_id: row.text(0)?,
                agent_config_id: row.opt_text(1)?,
                selection: row.opt_text(2)?,
                model: row.opt_text(3)?,
                pinned_account_id: row.opt_text(4)?,
            })
        },
    )
    .await
}

pub async fn pending_launch_run_ids(db: &LocalDb) -> DbResult<HashSet<String>> {
    db.read(|conn| Box::pin(async move { pending_launch_run_ids_conn(conn).await }))
        .await
}

pub async fn pending_launch_run_ids_conn(
    conn: &crate::storage::TrackedConnection,
) -> DbResult<HashSet<String>> {
    let mut rows = conn
        .query(
            format!("SELECT r.launch_key FROM runtime_admission_requests r WHERE r.state IN ('queued','leased','starting') AND {AWAITING_LAUNCH} AND (EXISTS (SELECT 1 FROM prepared_ordinary_launches p WHERE p.request_id=r.request_id) OR EXISTS (SELECT 1 FROM prepared_runtime_calls c WHERE c.request_id=r.request_id))"),
            (),
        )
        .await?;
    let mut runs = HashSet::new();
    while let Some(row) = rows.next().await? {
        if let Some(run) = launch_run_id(&row.text(0)?) {
            runs.insert(run.to_string());
        }
    }
    drop(rows);
    runs.extend(crate::storage::message_replacements::installed_launch_run_ids_conn(conn).await?);
    Ok(runs)
}

pub async fn awaiting_launch_run_for_session(
    db: &LocalDb,
    session_id: &str,
) -> DbResult<Option<String>> {
    let session_id = session_id.to_string();
    db.read(move |conn| {
        Box::pin(async move {
            if !has_admission_table(conn).await? {
                return Ok(None);
            }
            let mut rows = conn.query(
                format!(
                    "SELECT p.run_id FROM prepared_ordinary_launches p JOIN runtime_admission_requests r ON r.request_id=p.request_id WHERE p.session_id=?1 AND {AWAITING_LAUNCH}
                     UNION ALL
                     SELECT c.run_id FROM prepared_runtime_calls c JOIN runtime_admission_requests r ON r.request_id=c.request_id WHERE json_extract(c.prepared_json,'$.session_id')=?1 AND r.state IN ('queued','leased','starting') LIMIT 1"
                ),
                [session_id],
            ).await?;
            rows.next().await?.map(|row| row.text(0)).transpose()
        })
    }).await
}

async fn has_admission_table(conn: &crate::storage::TrackedConnection) -> DbResult<bool> {
    let mut table = conn
        .query(
            "SELECT 1 FROM sqlite_master WHERE type='table' AND name='runtime_admission_requests'",
            (),
        )
        .await?;
    Ok(table.next().await?.is_some())
}

// WHY: Owned rows may still have a process; only the finalizer that also stops the process can release them.
pub async fn withdraw_queued_call_admission(
    conn: &crate::storage::TrackedConnection,
    run_id: &str,
    detail: &str,
    now: i64,
) -> DbResult<bool> {
    if !has_admission_table(conn).await? {
        return Ok(false);
    }
    let changed = conn
        .execute(
            "UPDATE runtime_admission_requests SET state='cancelled',failure_detail=?3,updated_at=?4 WHERE workspace_key=?1 AND launch_key=?2 AND state='queued'",
            params![
                CALL_ADMISSION_WORKSPACE,
                call_launch_key(run_id),
                detail.to_string(),
                now
            ],
        )
        .await?;
    Ok(changed == 1)
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct UnsettledCallAdmission {
    pub request_id: String,
    pub state: String,
    pub resource_lane: String,
    pub run_id: String,
    pub prepared_json: String,
    pub local_run_status: Option<String>,
}

pub async fn list_unsettled_call_admissions(db: &LocalDb) -> DbResult<Vec<UnsettledCallAdmission>> {
    db.query_all(
        "SELECT r.request_id,r.state,r.resource_lane,c.run_id,c.prepared_json,ru.status FROM runtime_admission_requests r JOIN prepared_runtime_calls c ON c.request_id=r.request_id LEFT JOIN runs ru ON ru.id=c.run_id WHERE r.workspace_key=?1 AND r.state IN ('queued','leased','starting','active') ORDER BY r.enqueue_seq",
        (CALL_ADMISSION_WORKSPACE.to_string(),),
        |row| {
            Ok(UnsettledCallAdmission {
                request_id: row.text(0)?,
                state: row.text(1)?,
                resource_lane: row.text(2)?,
                run_id: row.text(3)?,
                prepared_json: row.text(4)?,
                local_run_status: row.opt_text(5)?,
            })
        },
    )
    .await
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WithdrawnAdmission {
    pub request_id: String,
    pub workspace_key: String,
    pub resource_lane: String,
    pub turn_id: Option<String>,
}

pub async fn withdraw_queued_ordinary_admission(
    conn: &crate::storage::TrackedConnection,
    run_id: &str,
    detail: &str,
    now: i64,
) -> DbResult<Option<WithdrawnAdmission>> {
    if !has_admission_table(conn).await? {
        return Ok(None);
    }
    let launch_key = ordinary_launch_key(run_id);
    let mut rows = conn
        .query(
            "SELECT r.request_id,r.workspace_key,r.resource_lane,p.turn_id FROM runtime_admission_requests r LEFT JOIN prepared_ordinary_launches p ON p.request_id=r.request_id WHERE r.launch_key=?1 AND r.state='queued'",
            params![launch_key.clone()],
        )
        .await?;
    let Some(row) = rows.next().await? else {
        return Ok(None);
    };
    let withdrawn = WithdrawnAdmission {
        request_id: row.text(0)?,
        workspace_key: row.text(1)?,
        resource_lane: row.text(2)?,
        turn_id: row.opt_text(3)?,
    };
    drop(rows);
    let changed = conn
        .execute(
            "UPDATE runtime_admission_requests SET state='cancelled',failure_detail=?2,updated_at=?3 WHERE request_id=?1 AND state='queued'",
            params![withdrawn.request_id.clone(), detail.to_string(), now],
        )
        .await?;
    Ok((changed == 1).then_some(withdrawn))
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct QueuedOrdinaryLaunch {
    pub request_id: String,
    pub workspace_key: String,
    pub run_id: String,
    pub turn_id: String,
}

pub async fn list_queued_ordinary_launches(db: &LocalDb) -> DbResult<Vec<QueuedOrdinaryLaunch>> {
    db.query_all(
        "SELECT r.request_id,r.workspace_key,p.run_id,p.turn_id FROM runtime_admission_requests r JOIN prepared_ordinary_launches p ON p.request_id=r.request_id WHERE r.state='queued' ORDER BY r.enqueue_seq",
        (),
        |row| {
            Ok(QueuedOrdinaryLaunch {
                request_id: row.text(0)?,
                workspace_key: row.text(1)?,
                run_id: row.text(2)?,
                turn_id: row.text(3)?,
            })
        },
    )
    .await
}
