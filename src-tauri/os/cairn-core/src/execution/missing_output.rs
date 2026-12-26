use cairn_db::turso::Value as SqlValue;

use crate::execution::approvals::ApprovalScope;
use cairn_core_base::storage::{DbResult, LocalDb, RowExt};

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BlockedOnOutput {
    pub job_id: String,
    pub issue_id: String,
    pub issue_number: i64,
    pub node_name: String,
    pub exec_seq: Option<i64>,
    pub node_uri: String,
    pub output_name: Option<String>,
    pub since: i64,
    pub steered: bool,
    pub unhanded_since: Option<i64>,
}

impl BlockedOnOutput {
    pub fn what(&self) -> &str {
        self.output_name.as_deref().unwrap_or("output")
    }
}

// WHY: `CROSS JOIN` fixes the join order, so the planner drives from the `jobs` status
// seek and never walks `issues`.
const CANDIDATES_SQL: &str = concat!(
    "SELECT j.id, j.issue_id, COALESCE(j.node_name, j.uri_segment), j.uri_segment,
        e.seq, i.number, p.key, j.execution_id, j.recipe_node_id, j.updated_at,
        j.handoff_followup_turn_id IS NOT NULL, j.handoff_unwritten_at
   FROM jobs j
   CROSS JOIN executions e INDEXED BY idx_executions_hold_facts ON e.id = j.execution_id
   CROSS JOIN issues i ON i.id = j.issue_id
   CROSS JOIN projects p ON p.id = i.project_id
  WHERE j.status = 'blocked'
    AND j.parent_job_id IS NULL
    AND j.execution_id IS NOT NULL
    AND j.recipe_node_id IS NOT NULL
    AND i.status NOT IN (",
    cairn_db::resolved_issue_statuses_sql!(),
    ")"
);

#[doc(hidden)]
pub fn scoped_statements(scope: &ApprovalScope) -> Vec<(String, Vec<SqlValue>)> {
    let listed = |column: &str, ids: &[String]| {
        ids.chunks(cairn_db::sql::IN_LIST_CHUNK)
            .map(|chunk| {
                (
                    format!(
                        "{CANDIDATES_SQL} AND {column} IN ({})",
                        cairn_db::sql::placeholders(chunk.len())
                    ),
                    chunk.iter().cloned().map(SqlValue::Text).collect(),
                )
            })
            .collect()
    };
    match scope {
        ApprovalScope::Issues(ids) => listed("j.issue_id", ids),
        ApprovalScope::Jobs(ids) => listed("j.id", ids),
        ApprovalScope::Project(project_id) => vec![(
            format!("{CANDIDATES_SQL} AND j.project_id = ?"),
            vec![SqlValue::Text(project_id.clone())],
        )],
    }
}

struct Candidate {
    row: BlockedOnOutput,
    execution_id: String,
    node_id: String,
    updated_at: i64,
}

pub async fn blocked_on_output_conn(
    conn: &cairn_core_base::storage::TrackedConnection,
    scope: &ApprovalScope,
) -> DbResult<Vec<BlockedOnOutput>> {
    let mut candidates = Vec::new();
    for (sql, params) in scoped_statements(scope) {
        let mut rows = conn.query(&sql, params).await?;
        while let Some(row) = rows.next().await? {
            let segment = row.opt_text(3)?;
            let exec_seq = row.opt_i64(4)?;
            let number = row.i64(5)?;
            let project_key = row.text(6)?;
            let node_uri = match (exec_seq, segment.as_deref()) {
                (Some(seq), Some(segment)) => cairn_uri::build_job_base_uri(
                    &project_key,
                    number as i32,
                    seq as i32,
                    segment,
                    None,
                ),
                _ => cairn_uri::build_issue_uri(&project_key, number as i32),
            };
            candidates.push(Candidate {
                row: BlockedOnOutput {
                    job_id: row.text(0)?,
                    issue_id: row.text(1)?,
                    issue_number: number,
                    node_name: row.opt_text(2)?.unwrap_or_else(|| "node".to_string()),
                    exec_seq,
                    node_uri,
                    output_name: None,
                    since: 0,
                    steered: row.i64(10)? != 0,
                    unhanded_since: row.opt_i64(11)?,
                },
                execution_id: row.text(7)?,
                node_id: row.text(8)?,
                updated_at: row.i64(9)?,
            });
        }
    }

    let mut blocked = Vec::new();
    for candidate in candidates {
        let Candidate {
            mut row,
            execution_id,
            node_id,
            updated_at,
        } = candidate;
        match cairn_workflow::advancement::recompute::missing_output_conn(
            conn,
            &row.job_id,
            &execution_id,
            &node_id,
        )
        .await
        {
            Ok(Some(missing)) => {
                if crate::execution::handoff_followup::will_wake_by_itself(conn, &row.job_id)
                    .await?
                {
                    continue;
                }
                row.output_name = missing.output_name;
                row.since = missing.since.unwrap_or(updated_at);
                blocked.push(row);
            }
            Ok(None) => {}
            Err(error) => log::warn!(
                "missing-output mark skipped for job {}: {error}",
                row.job_id
            ),
        }
    }
    blocked.sort_by(|a, b| (a.since, &a.job_id).cmp(&(b.since, &b.job_id)));
    Ok(blocked)
}

pub async fn blocked_on_output(
    db: &LocalDb,
    scope: ApprovalScope,
) -> DbResult<Vec<BlockedOnOutput>> {
    db.read(move |conn| {
        let scope = scope.clone();
        Box::pin(async move { blocked_on_output_conn(conn, &scope).await })
    })
    .await
}

#[cfg(any(test, feature = "test-utils"))]
pub mod testing {
    use super::*;

    pub fn planner_snapshot_json() -> String {
        serde_json::json!({
            "recipe": {
                "id": "r", "name": "R", "description": null, "trigger": "manual",
                "nodes": [
                    {"id": "planner", "nodeType": "agent", "name": "Planner", "position": {"x": 0.0, "y": 0.0}},
                    {"id": "plan", "nodeType": "artifact", "name": "Plan", "position": {"x": 1.0, "y": 0.0},
                     "artifactConfig": {"name": "plan", "schema": {"type": "object"}, "confirmPolicy": "user"}}
                ],
                "edges": [
                    {"id": "ctx", "edgeType": "context", "sourceNodeId": "planner", "sourceHandle": "context-out",
                     "targetNodeId": "plan", "targetHandle": "in"}
                ]
            },
            "agents": {}, "skills": {},
            "triggerContext": {"projectId": "p", "triggerType": "manual"},
            "delegatedPackets": [], "createdAt": 1
        })
        .to_string()
    }

    pub async fn seed_blocked_planner(
        db: &LocalDb,
        issue_id: &str,
        number: i64,
        job_id: &str,
        ended_at: i64,
    ) {
        let snapshot = planner_snapshot_json();
        let (issue_id, job_id) = (issue_id.to_string(), job_id.to_string());
        db.write(move |conn| {
            let (snapshot, issue_id, job_id) = (snapshot.clone(), issue_id.clone(), job_id.clone());
            Box::pin(async move {
                use cairn_db::turso::params;
                conn.execute(
                    "INSERT OR IGNORE INTO projects(id, workspace_id, name, key, repo_path, created_at, updated_at)
                     VALUES ('p','default','P','prj','/tmp/p',1,1)",
                    (),
                )
                .await?;
                conn.execute(
                    "INSERT OR IGNORE INTO issues(id, project_id, number, title, status, attention, created_at, updated_at)
                     VALUES (?1,'p',?2,'Plan the backoff','active','none',1,1)",
                    params![issue_id.as_str(), number],
                )
                .await?;
                conn.execute(
                    "INSERT INTO executions(id, recipe_id, issue_id, project_id, status, started_at, seq, snapshot)
                     VALUES ('e-' || ?1,'r',?1,'p','running',1,1,?2)",
                    params![issue_id.as_str(), snapshot.as_str()],
                )
                .await?;
                conn.execute(
                    "INSERT INTO jobs(id, execution_id, recipe_node_id, issue_id, project_id, status, uri_segment, node_name, created_at, updated_at)
                     VALUES (?1,'e-' || ?2,'planner',?2,'p','blocked','planner','Planner',1,?3)",
                    params![job_id.as_str(), issue_id.as_str(), ended_at + 7],
                )
                .await?;
                conn.execute(
                    "INSERT INTO sessions(id, job_id, backend, status, sequence, created_at, updated_at)
                     VALUES ('s-' || ?1, ?1, 'claude', 'open', 1, 1, 1)",
                    params![job_id.as_str()],
                )
                .await?;
                conn.execute(
                    "INSERT INTO turns(id, session_id, job_id, sequence, state, start_reason, created_at, ended_at, updated_at)
                     VALUES ('t-' || ?1, 's-' || ?1, ?1, 1, 'complete', 'initial', 1, ?2, ?2)",
                    params![job_id.as_str(), ended_at],
                )
                .await?;
                Ok::<_, cairn_core_base::storage::DbError>(())
            })
        })
        .await
        .unwrap();
    }
}
