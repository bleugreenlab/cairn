use cairn_db::storage::TrackedConnection;
use cairn_db::turso::params;

use crate::models::ExecutionLifecycle;
use crate::storage::{DbResult, LocalDb, RowExt};

pub const REASON_SUCCESSOR_CREATED: &str = "successor_created";

pub const TURN_END_REASON_SUPERSEDED: &str = "superseded";

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Fence {
    Clear,
    Superseded(Box<SupersessionFact>),
}

impl Fence {
    pub fn is_superseded(&self) -> bool {
        matches!(self, Fence::Superseded(_))
    }

    pub fn refusal(&self) -> Option<String> {
        match self {
            Fence::Clear => None,
            Fence::Superseded(fact) => Some(fact.refusal()),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SupersessionFact {
    pub execution_id: String,
    pub execution_seq: Option<i64>,
    pub issue_id: Option<String>,
    pub successor: Option<CanonicalSuccessor>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CanonicalSuccessor {
    pub execution_id: String,
    pub seq: Option<i64>,
    pub node_uri: Option<String>,
}

impl SupersessionFact {
    pub fn refusal(&self) -> String {
        let attempt = match self.execution_seq {
            Some(seq) => format!("Execution {seq}"),
            None => "This execution".to_string(),
        };
        let destination = match &self.successor {
            Some(CanonicalSuccessor {
                node_uri: Some(uri),
                ..
            }) => format!(" The work continues at {uri}."),
            Some(CanonicalSuccessor { seq: Some(seq), .. }) => {
                format!(" The work continues in execution {seq}.")
            }
            _ => String::new(),
        };
        format!(
            "{attempt} no longer owns this issue's attempt, so nothing it does can become this \
             issue's work: turns are refused and tool effects are refused. Stop here. Retrying \
             will not help.{destination} Commits already on this execution's branch are \
             preserved and unreachable as canonical work."
        )
    }
}

struct Lineage {
    execution_id: String,
    issue_id: Option<String>,
    seq: Option<i64>,
    lifecycle: ExecutionLifecycle,
}

pub async fn fence_for_job_conn(conn: &TrackedConnection, job_id: &str) -> DbResult<Fence> {
    let mut rows = conn
        .query(
            "SELECT e.id, e.issue_id, e.seq, e.lifecycle
               FROM jobs j JOIN executions e ON e.id = j.execution_id
              WHERE j.id = ?1 LIMIT 1",
            params![job_id],
        )
        .await?;
    let Some(row) = rows.next().await? else {
        return Ok(Fence::Clear);
    };
    fence_for(
        conn,
        Lineage {
            execution_id: row.text(0)?,
            issue_id: row.opt_text(1)?,
            seq: row.opt_i64(2)?,
            lifecycle: row.text(3)?.parse().unwrap_or_default(),
        },
    )
    .await
}

pub async fn fence_for_run_conn(conn: &TrackedConnection, run_id: &str) -> DbResult<Fence> {
    let mut rows = conn
        .query(
            "SELECT e.id, e.issue_id, e.seq, e.lifecycle
               FROM runs r
               JOIN jobs j ON j.id = r.job_id
               JOIN executions e ON e.id = j.execution_id
              WHERE r.id = ?1 LIMIT 1",
            params![run_id],
        )
        .await?;
    let Some(row) = rows.next().await? else {
        return Ok(Fence::Clear);
    };
    fence_for(
        conn,
        Lineage {
            execution_id: row.text(0)?,
            issue_id: row.opt_text(1)?,
            seq: row.opt_i64(2)?,
            lifecycle: row.text(3)?.parse().unwrap_or_default(),
        },
    )
    .await
}

async fn fence_for(conn: &TrackedConnection, lineage: Lineage) -> DbResult<Fence> {
    if !lineage.lifecycle.is_fenced() {
        return Ok(Fence::Clear);
    }
    let successor = match lineage.issue_id.as_deref() {
        Some(issue_id) => canonical_successor(conn, issue_id, &lineage.execution_id).await?,
        None => None,
    };
    Ok(Fence::Superseded(Box::new(SupersessionFact {
        execution_id: lineage.execution_id,
        execution_seq: lineage.seq,
        issue_id: lineage.issue_id,
        successor,
    })))
}

async fn canonical_successor(
    conn: &TrackedConnection,
    issue_id: &str,
    excluding_execution_id: &str,
) -> DbResult<Option<CanonicalSuccessor>> {
    let mut rows = conn
        .query(
            "SELECT e.id, e.seq, p.key, i.number
               FROM executions e
               JOIN issues i ON i.id = e.issue_id
               JOIN projects p ON p.id = i.project_id
              WHERE e.issue_id = ?1 AND e.lifecycle = 'canonical' AND e.id <> ?2
              LIMIT 1",
            params![issue_id, excluding_execution_id],
        )
        .await?;
    let Some(row) = rows.next().await? else {
        return Ok(None);
    };
    let execution_id = row.text(0)?;
    let seq = row.opt_i64(1)?;
    let project_key = row.text(2)?;
    let number = row.i64(3)?;

    let mut node_rows = conn
        .query(
            "SELECT uri_segment FROM jobs
              WHERE execution_id = ?1 AND parent_job_id IS NULL
                AND uri_segment IS NOT NULL
              ORDER BY started_at DESC, created_at DESC, rowid DESC
              LIMIT 1",
            params![execution_id.as_str()],
        )
        .await?;
    let node_uri = match (node_rows.next().await?, seq) {
        (Some(row), Some(seq)) => row.opt_text(0)?.map(|segment| {
            cairn_uri::build_node_uri(&project_key, number as i32, seq as i32, &segment)
        }),
        _ => None,
    };

    Ok(Some(CanonicalSuccessor {
        execution_id,
        seq,
        node_uri,
    }))
}

pub async fn issue_has_canonical_execution(
    conn: &TrackedConnection,
    issue_id: &str,
) -> DbResult<bool> {
    let mut rows = conn
        .query(
            "SELECT 1 FROM executions
              WHERE issue_id = ?1 AND lifecycle = 'canonical' LIMIT 1",
            params![issue_id],
        )
        .await?;
    Ok(rows.next().await?.is_some())
}

pub async fn fence_for_job(db: &LocalDb, job_id: &str) -> DbResult<Fence> {
    let job_id = job_id.to_string();
    db.read(|conn| {
        let job_id = job_id.clone();
        Box::pin(async move { fence_for_job_conn(conn, &job_id).await })
    })
    .await
}

pub async fn fence_for_run(db: &LocalDb, run_id: &str) -> DbResult<Fence> {
    let run_id = run_id.to_string();
    db.read(|conn| {
        let run_id = run_id.clone();
        Box::pin(async move { fence_for_run_conn(conn, &run_id).await })
    })
    .await
}

pub fn job_refusal(db: &LocalDb, job_id: &str) -> Option<String> {
    let read = crate::storage::run_db_blocking(|| async {
        fence_for_job(db, job_id)
            .await
            .map_err(|error| format!("failed to read canonical lineage for job {job_id}: {error}"))
    });
    match read {
        Ok(fence) => fence.refusal(),
        Err(error) => Some(format!(
            "Cannot determine whether this execution still owns its issue's attempt, so the \
             resume is refused rather than risking two agents on one issue: {error}"
        )),
    }
}

#[derive(Debug, Clone)]
pub struct SupersessionActor {
    pub kind: &'static str,
    pub reference: Option<String>,
}

impl SupersessionActor {
    pub fn operator_ui() -> Self {
        Self {
            kind: "operator-ui",
            reference: None,
        }
    }

    pub fn external(reference: Option<String>) -> Self {
        Self {
            kind: "external",
            reference,
        }
    }

    pub fn system() -> Self {
        Self {
            kind: "system",
            reference: None,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Supersession {
    pub id: String,
    pub superseded_execution_id: String,
    pub stop_targets: Vec<String>,
}

// WHY: read inside the transaction that inserts the execution; a `MAX` read
// outside it can issue one seq twice.
pub async fn next_seq_conn(conn: &TrackedConnection, issue_id: &str) -> DbResult<i32> {
    let mut rows = conn
        .query(
            "SELECT COALESCE(MAX(seq), 0) FROM executions WHERE issue_id = ?1",
            params![issue_id],
        )
        .await?;
    let max_seq = match rows.next().await? {
        Some(row) => row.i64(0)?,
        None => 0,
    };
    Ok((max_seq + 1) as i32)
}

pub const FIX_REASON_SUPERSEDED: &str = "superseded";

// WHY: the cascade reaches delegated jobs only through `jobs.execution_id`;
// delegation materializes a child into its parent's execution, so it carries that id.
// This runs before the successor is inserted, so every merge-queue repair found
// here repairs an attempt being replaced. Withdrawing the open fix keeps
// `repair::sweep` from relaunching it or escalating its fenced execution as failed.
pub async fn supersede_canonical_conn(
    conn: &TrackedConnection,
    issue_id: &str,
    successor_execution_id: &str,
    actor: &SupersessionActor,
    now: i64,
) -> DbResult<Vec<Supersession>> {
    let mut rows = conn
        .query(
            "SELECT id FROM executions
              WHERE issue_id = ?1
                AND (lifecycle = 'canonical'
                     OR (lifecycle = 'parallel'
                         AND EXISTS (SELECT 1 FROM merge_queue_fixes f
                                      WHERE f.execution_id = executions.id)))
              ORDER BY lifecycle = 'parallel', seq",
            params![issue_id],
        )
        .await?;
    let mut targets = Vec::new();
    while let Some(row) = rows.next().await? {
        targets.push(row.text(0)?);
    }
    drop(rows);

    let mut written = Vec::new();
    for execution_id in targets {
        written.push(
            supersede_execution_conn(
                conn,
                issue_id,
                execution_id,
                successor_execution_id,
                actor,
                now,
            )
            .await?,
        );
    }
    if let Some(open) =
        cairn_db::storage::merge_queue_fixes::open_for_issue_conn(conn, issue_id).await?
    {
        cairn_db::storage::merge_queue_fixes::settle_conn(
            conn,
            &open.entry_id,
            &cairn_db::storage::merge_queue_fixes::Settlement {
                state: cairn_db::storage::merge_queue_fixes::FixState::Withdrawn,
                reason: Some(FIX_REASON_SUPERSEDED),
                reentry_entry_id: None,
                now_ms: now.saturating_mul(1000),
            },
        )
        .await?;
    }
    Ok(written)
}

async fn supersede_execution_conn(
    conn: &TrackedConnection,
    issue_id: &str,
    execution_id: String,
    successor_execution_id: &str,
    actor: &SupersessionActor,
    now: i64,
) -> DbResult<Supersession> {
    let stop_targets = freeze_execution_conn(conn, &execution_id, now).await?;
    conn.execute(
        "UPDATE executions SET lifecycle = 'superseded' WHERE id = ?1",
        params![execution_id.as_str()],
    )
    .await?;
    // WHY: the cascade's job writes recomputed status while lifecycle was still
    // live, so recompute again now that the fence is written.
    crate::transitions::outcome::recompute_execution_status_conn(conn, &execution_id).await?;
    crate::transitions::outcome::recompute_issue_status_conn(conn, issue_id).await?;

    let id = cairn_common::ids::mint_child(&execution_id);
    conn.execute(
        "INSERT INTO execution_supersessions (
             id, issue_id, superseded_execution_id, successor_execution_id,
             reason, actor_kind, actor_ref, created_at
         ) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8)",
        params![
            id.as_str(),
            issue_id,
            execution_id.as_str(),
            successor_execution_id,
            REASON_SUCCESSOR_CREATED,
            actor.kind,
            actor.reference.as_deref(),
            now,
        ],
    )
    .await?;

    Ok(Supersession {
        id,
        superseded_execution_id: execution_id,
        stop_targets,
    })
}

// WHY: runs before the successor insert in the filing transaction, so a failed
// insert also rolls back the fence and its audit rows.
pub async fn supersede_pending_conn(
    conn: &TrackedConnection,
    issue_id: &str,
    successor_execution_id: &str,
    actor: &SupersessionActor,
    now: i64,
) -> DbResult<Vec<Supersession>> {
    let mut rows = conn
        .query(
            "SELECT id FROM executions WHERE issue_id = ?1 AND lifecycle = 'pending'",
            params![issue_id],
        )
        .await?;
    let mut targets = Vec::new();
    while let Some(row) = rows.next().await? {
        targets.push(row.text(0)?);
    }
    drop(rows);
    let mut written = Vec::new();
    for execution_id in targets {
        conn.execute(
            "UPDATE executions SET lifecycle = 'superseded' WHERE id = ?1",
            params![execution_id.as_str()],
        )
        .await?;
        crate::transitions::outcome::recompute_execution_status_conn(conn, &execution_id).await?;
        let id = cairn_common::ids::mint_child(&execution_id);
        conn.execute(
            "INSERT INTO execution_supersessions (
                id, issue_id, superseded_execution_id, successor_execution_id,
                reason, actor_kind, actor_ref, created_at
             ) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8)",
            params![
                id.as_str(),
                issue_id,
                execution_id.as_str(),
                successor_execution_id,
                REASON_SUCCESSOR_CREATED,
                actor.kind,
                actor.reference.as_deref(),
                now
            ],
        )
        .await?;
        written.push(Supersession {
            id,
            superseded_execution_id: execution_id,
            stop_targets: Vec::new(),
        });
    }
    if !written.is_empty() {
        conn.on_commit(cairn_db::admission_hint::evidence_changed);
    }
    Ok(written)
}

async fn freeze_execution_conn(
    conn: &TrackedConnection,
    execution_id: &str,
    now: i64,
) -> DbResult<Vec<String>> {
    let mut rows = conn
        .query(
            "SELECT DISTINCT j.id
               FROM jobs j
               LEFT JOIN runs r ON r.job_id = j.id AND r.status IN ('starting', 'live')
              WHERE j.execution_id = ?1
                AND (j.status NOT IN ('complete', 'failed', 'cancelled') OR r.id IS NOT NULL)",
            params![execution_id],
        )
        .await?;
    let mut job_ids = Vec::new();
    while let Some(row) = rows.next().await? {
        job_ids.push(row.text(0)?);
    }

    drop(rows);
    let mut rows = conn
        .query(
            "UPDATE jobs SET status = 'cancelled', completed_at = ?1, updated_at = ?1
              WHERE execution_id = ?2 AND status NOT IN ('complete', 'failed', 'cancelled')
             RETURNING id",
            params![now, execution_id],
        )
        .await?;
    let mut ended = Vec::new();
    while let Some(row) = rows.next().await? {
        ended.push(row.text(0)?);
    }
    drop(rows);
    let cancelled = ended.len();
    for job_id in &ended {
        let _ =
            cairn_db::stored_status::notifications::job_status_written(conn, job_id, "cancelled")
                .await?;
    }
    if cancelled > 0 {
        conn.on_commit(cairn_db::admission_hint::evidence_changed);
    }
    // WHY: closing a session does not stop its process;
    // `lifecycle::sweep_process_lifetimes` retires the processes of closed sessions.
    conn.execute(
        "UPDATE sessions
            SET status = 'closed',
                terminal_reason = COALESCE(terminal_reason, 'superseded'),
                closed_at = COALESCE(closed_at, ?1),
                updated_at = ?1
          WHERE job_id IN (SELECT id FROM jobs WHERE execution_id = ?2)
            AND status <> 'closed'",
        params![now, execution_id],
    )
    .await?;
    let mut rows = conn
        .query(
            concat!(
                "UPDATE turns
                    SET state = 'cancelled', end_reason = ?1, ended_at = ?2, updated_at = ?2
                  WHERE job_id IN (SELECT id FROM jobs WHERE execution_id = ?3)
                    AND ",
                cairn_db::live_turn_sql!("turns"),
                " RETURNING id"
            ),
            params![TURN_END_REASON_SUPERSEDED, now, execution_id],
        )
        .await?;
    let mut cancelled_turns = Vec::new();
    while let Some(row) = rows.next().await? {
        cancelled_turns.push(row.text(0)?);
    }
    drop(rows);
    for turn_id in &cancelled_turns {
        use cairn_db::stored_status::notifications as stored;
        let _ = stored::turn_state_written(conn, turn_id, stored::FailureOwner::Operator).await?;
        let _ = cairn_db::stored_status::jobs::set_head_turn_at(
            conn,
            turn_id,
            cairn_db::stored_status::jobs::HeadTurn::Idle,
            now,
        )
        .await?;
    }
    conn.on_commit(cairn_db::admission_hint::evidence_changed);

    Ok(job_ids)
}
