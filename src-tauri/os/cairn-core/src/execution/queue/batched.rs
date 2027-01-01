use std::collections::{HashMap, HashSet};
use std::future::Future;
use std::pin::Pin;
use std::sync::TryLockError;

use cairn_core_base::batch_merge_members::{self as members, BatchMember, Ending, MemberStatus};
use cairn_core_base::merge_intents::MergeIntent;
use cairn_core_base::storage::{DbResult, LocalDb, RowExt, TrackedConnection};
use cairn_db::db_records::BRANCH_CARRIER_PREDICATE;
use cairn_db::turso::params;

use super::QUEUE_LOCK;
use crate::orchestrator::Orchestrator;

const OPERATOR_OUTCOME: &str = "The operator messaged the builder, which took its pull request \
    out of the batch. Send `merge_when_ready` again once the builder has finished.";

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Enrolment {
    Enrolled,
    Busy,
    Refused,
}

pub fn refusal(status: MemberStatus) -> String {
    let standing = if status == MemberStatus::Sealed {
        "is sealed into a batch that is being merged"
    } else {
        "is waiting in a batch to be merged"
    };
    format!(
        "This execution's pull request {standing}, so nothing starts here until that ends. \
         `cancel_merge` on the pull request releases it."
    )
}

pub(crate) fn launch_refusal<'a>(
    orch: &'a Orchestrator,
    db: &'a LocalDb,
    execution_id: &'a str,
    operator_message: bool,
) -> Pin<Box<dyn Future<Output = Result<Option<String>, String>> + Send + 'a>> {
    Box::pin(async move {
        let mut released = Vec::new();
        let refused = {
            let _queue = QUEUE_LOCK.lock().await;
            loop {
                let Some(member) = members::launch_holder(db, execution_id).await? else {
                    break None;
                };
                if !operator_message || member.status != MemberStatus::Batched {
                    break Some(refusal(member.status));
                }
                if members::end(db, &member, &Ending::Cancelled, OPERATOR_OUTCOME).await? {
                    released.push(member.job_id);
                }
            }
        };
        if !released.is_empty() {
            for job_id in &released {
                orch.pr().merge_inputs_changed(orch, job_id);
            }
            let orch = orch.clone();
            // WHY: the caller may hold its job's launch lock, which a settle can take.
            cairn_common::task::spawn(async move {
                if let Err(error) = super::settle(&orch).await {
                    log::warn!(
                        "Queue settle after an operator released a batched PR failed: {error}"
                    );
                }
            });
        }
        Ok(refused)
    })
}

// WHY: the caller holds QUEUE_LOCK, which enrolment also holds, so the answer stays true until
// the caller's claim commits.
pub(in crate::execution) async fn fenced(
    db: &LocalDb,
    execution_id: &str,
) -> Result<Option<String>, String> {
    Ok(members::launch_holder(db, execution_id)
        .await?
        .map(|member| refusal(member.status)))
}

pub async fn holder_of_job(db: &LocalDb, job_id: &str) -> Result<Option<MemberStatus>, String> {
    let execution = db
        .query_opt(
            "SELECT execution_id FROM jobs WHERE id = ?1",
            params![job_id],
            |row| row.opt_text(0),
        )
        .await
        .map_err(|error| error.to_string())?
        .flatten();
    match execution {
        Some(execution) => Ok(members::launch_holder(db, &execution)
            .await?
            .map(|member| member.status)),
        None => Ok(None),
    }
}

pub async fn refuse_new_work(db: &LocalDb, job_id: &str) -> Result<(), String> {
    match holder_of_job(db, job_id).await? {
        Some(status) => Err(refusal(status)),
        None => Ok(()),
    }
}

pub async fn refuse_batch_without_a_turn(db: &LocalDb, run_id: &str) -> Result<(), String> {
    let job = db
        .query_opt_text(
            "SELECT j.id FROM runs r JOIN jobs j ON j.id = r.job_id
              WHERE r.id = ?1 AND j.execution_id IS NOT NULL AND j.head_turn = 'idle'",
            params![run_id],
        )
        .await
        .map_err(|error| error.to_string())?;
    match job {
        Some(job) => refuse_new_work(db, &job).await,
        None => Ok(()),
    }
}

pub(crate) async fn operator_may_release(db: &LocalDb, job_id: &str) -> Result<bool, String> {
    let waiting = db
        .query_opt_i64(
            "SELECT 1 FROM queued_messages
              WHERE job_id = ?1 AND kind = 'operator' AND delivered_at IS NULL LIMIT 1",
            params![job_id],
        )
        .await
        .map_err(|error| error.to_string())?;
    Ok(waiting.is_some() && holder_of_job(db, job_id).await? == Some(MemberStatus::Batched))
}

pub async fn enroll_when_dormant(
    orch: &Orchestrator,
    db: &LocalDb,
    intent: &MergeIntent,
) -> Result<Enrolment, String> {
    let execution = db
        .query_opt(
            "SELECT COALESCE((SELECT execution_id FROM jobs WHERE id = mr.job_id),
                             (SELECT execution_id FROM action_runs WHERE id = mr.job_id))
               FROM merge_requests mr WHERE mr.id = ?1",
            params![intent.request.merge_request_id.as_str()],
            |row| row.opt_text(0),
        )
        .await
        .map_err(|error| error.to_string())?
        .flatten();
    when_dormant(orch, db, execution.as_deref(), members::enroll(db, intent)).await
}

pub async fn rebatch_when_dormant(
    orch: &Orchestrator,
    db: &LocalDb,
    member: &BatchMember,
    head: &str,
) -> Result<Enrolment, String> {
    when_dormant(
        orch,
        db,
        member.execution_id.as_deref(),
        members::rebatch(db, member, head),
    )
    .await
}

// WHY: a continuation passes `launch_refusal` and only later creates its turn, holding its job's
// launch lock throughout. Probing those locks before reading activity sees that launch; one that
// takes its lock later waits on QUEUE_LOCK and then reads the new membership. The probe never
// waits, because launch locks are taken before QUEUE_LOCK.
async fn when_dormant(
    orch: &Orchestrator,
    db: &LocalDb,
    execution_id: Option<&str>,
    write: impl Future<Output = Result<bool, String>>,
) -> Result<Enrolment, String> {
    let _queue = QUEUE_LOCK.lock().await;
    if let Some(execution_id) = execution_id {
        let jobs = db
            .query_all(
                "SELECT id FROM jobs WHERE execution_id = ?1",
                params![execution_id],
                |row| row.text(0),
            )
            .await
            .map_err(|error| error.to_string())?;
        if jobs.iter().any(|job| launching(orch, job)) || working(db, execution_id).await? {
            return Ok(Enrolment::Busy);
        }
    }
    Ok(if write.await? {
        Enrolment::Enrolled
    } else {
        Enrolment::Refused
    })
}

fn launching(orch: &Orchestrator, job_id: &str) -> bool {
    let lock = orch.job_launch_lock(job_id);
    let held = matches!(lock.try_lock(), Err(TryLockError::WouldBlock));
    held
}

async fn working(db: &LocalDb, execution_id: &str) -> Result<bool, String> {
    let id = execution_id.to_string();
    db.read(move |conn| {
        let id = id.clone();
        Box::pin(async move {
            let doing = cairn_db::stored_status::jobs::working_beside_checks(conn).await?;
            if doing.contains_key(&id) {
                return Ok(true);
            }
            let ids = [id];
            if !super::listed_keys(conn, &ids, detached_batches_sql)
                .await?
                .is_empty()
            {
                return Ok(true);
            }
            Ok(!cairn_workflow::advancement::owed_work_conn(conn, &ids)
                .await?
                .is_empty())
        })
    })
    .await
    .map_err(|error| error.to_string())
}

fn terminals_sql(list: &str) -> String {
    format!(
        "SELECT j.execution_id, 'terminal `' || COALESCE(t.slug, t.id) || '`'
           FROM jobs j CROSS JOIN job_terminals t ON t.job_id = j.id
          WHERE j.execution_id IN ({list}) AND t.status IN ('running', 'recovering')"
    )
}

fn repls_sql(list: &str) -> String {
    format!(
        "SELECT j.execution_id, 'REPL `' || r.slug || '`'
           FROM jobs j CROSS JOIN job_repls r ON r.job_id = j.id
          WHERE j.execution_id IN ({list}) AND r.status = 'running'"
    )
}

fn detached_batches_sql(list: &str) -> String {
    format!(
        "SELECT j.execution_id, 'a detached run batch'
           FROM jobs j CROSS JOIN run_batch_detached d ON d.job_id = j.id
          WHERE j.execution_id IN ({list}) AND d.state IN ('parked', 'running')"
    )
}

fn agentless_batch_executions_sql(list: &str) -> String {
    format!(
        "SELECT e.id FROM executions e
          WHERE e.id IN ({list})
            AND EXISTS (SELECT 1 FROM batch_merge_members m
                         WHERE m.batch_issue_id = e.issue_id AND m.batch_issue_id IS NOT NULL)
            AND NOT EXISTS (SELECT 1 FROM jobs j
                             WHERE j.execution_id = e.id AND NOT ({BRANCH_CARRIER_PREDICATE}))"
    )
}

#[cfg(feature = "test-utils")]
pub const LISTED_READS: [fn(&str) -> String; 4] = [
    terminals_sql,
    repls_sql,
    detached_batches_sql,
    agentless_batch_executions_sql,
];

async fn residents_conn(
    conn: &TrackedConnection,
    ids: &[String],
) -> DbResult<HashMap<String, Vec<String>>> {
    let mut residents: HashMap<String, Vec<String>> = HashMap::new();
    for sql in [
        terminals_sql as fn(&str) -> String,
        repls_sql,
        detached_batches_sql,
    ] {
        cairn_db::sql::each_listed_row(conn, ids, sql, |row| {
            residents
                .entry(row.text(0)?)
                .or_default()
                .push(row.text(1)?);
            Ok(())
        })
        .await?;
    }
    Ok(residents)
}

pub async fn seat_kept_by(db: &LocalDb, execution_id: &str) -> Result<Vec<String>, String> {
    let id = execution_id.to_string();
    db.read(move |conn| {
        let id = id.clone();
        Box::pin(async move {
            Ok(residents_conn(conn, std::slice::from_ref(&id))
                .await?
                .remove(&id)
                .unwrap_or_default())
        })
    })
    .await
    .map_err(|error| error.to_string())
}

pub(super) async fn without_residents_conn(
    conn: &TrackedConnection,
    ids: Vec<String>,
) -> DbResult<HashSet<String>> {
    let residents = residents_conn(conn, &ids).await?;
    Ok(ids
        .into_iter()
        .filter(|id| !residents.contains_key(id))
        .collect())
}

pub(super) async fn agentless_batch_executions_conn(
    conn: &TrackedConnection,
    ids: &[String],
) -> DbResult<HashSet<String>> {
    super::listed_keys(conn, ids, agentless_batch_executions_sql).await
}
