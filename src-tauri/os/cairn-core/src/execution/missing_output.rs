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

fn scoped_statements(scope: &ApprovalScope) -> Vec<(String, Vec<SqlValue>)> {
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

#[cfg(test)]
pub(crate) mod tests {
    pub use super::testing::*;
    use super::*;
    use crate::execution::approvals::testing::{query_plan, steps_reaching};
    async fn fixture(name: &str) -> LocalDb {
        let db = cairn_core_base::storage::migrated_test_db(name).await;
        seed_blocked_planner(&db, "i4", 4, "j-plan", 500).await;
        db
    }
    async fn listed(db: &LocalDb) -> Vec<BlockedOnOutput> {
        blocked_on_output(db, ApprovalScope::Issues(vec!["i4".into()]))
            .await
            .unwrap()
    }
    #[tokio::test]
    async fn a_planner_whose_turn_ended_without_its_plan_is_listed() {
        let db = fixture("missing-output-listed.db").await;
        let blocked = listed(&db).await;
        assert_eq!(
            blocked,
            vec![BlockedOnOutput {
                job_id: "j-plan".into(),
                issue_id: "i4".into(),
                issue_number: 4,
                node_name: "Planner".into(),
                exec_seq: Some(1),
                node_uri: "cairn://p/prj/4/1/planner".into(),
                output_name: Some("plan".into()),
                since: 500,
                steered: false,
                unhanded_since: None,
            }]
        );
        for scope in [
            ApprovalScope::Jobs(vec!["j-plan".into()]),
            ApprovalScope::Project("p".into()),
        ] {
            assert_eq!(blocked_on_output(&db, scope).await.unwrap(), blocked);
        }
    }
    #[tokio::test]
    async fn a_truncated_turn_without_its_plan_is_listed() {
        let db = fixture("missing-output-truncated.db").await;
        db.execute(
            "UPDATE turns SET state = 'interrupted', end_reason = 'watchdog_recovery'",
            (),
        )
        .await
        .unwrap();
        let blocked = listed(&db).await;
        assert_eq!(blocked.len(), 1, "{blocked:#?}");
    }
    #[tokio::test]
    async fn nothing_is_listed_once_the_job_is_not_blocked_on_its_output() {
        let cases: [(&str, &str); 8] = [
            (
                "a wait will resume it",
                "INSERT INTO runs(id, issue_id, project_id, job_id, status, session_id, created_at, updated_at)
                   VALUES ('r-plan', 'i4', 'p', 'j-plan', 'idle', 's-j-plan', 1, 1);
                 INSERT INTO agent_waits(id, job_id, run_id, session_id, predecessor_turn_id, tool_use_id, condition_json, state, created_at)
                   VALUES ('w1', 'j-plan', 'r-plan', 's-j-plan', 't-j-plan', 'tool-1', '{\"kind\":\"duration\"}', 'pending', 600);",
            ),
            (
                "a result it is owed is still undelivered",
                "INSERT INTO suppressed_wakes(id, job_id, source_kind, source_ref, fact_kind, content, created_at, updated_at)
                   VALUES ('durable-wait:w1', 'j-plan', 'durable_wait', 'w1', 'message', 'result', 4102444800, 4102444800);",
            ),
            (
                "an unconfirmed plan is an approval",
                "INSERT INTO artifacts(id, job_id, artifact_type, data, version, output_name, confirmed, created_at, updated_at)
                 VALUES ('a1', 'j-plan', 'plan', '{}', 1, 'plan', 0, 600, 600)",
            ),
            ("a task job", "UPDATE jobs SET parent_job_id = 'j-plan'"),
            ("the issue merged", "UPDATE issues SET status = 'merged'"),
            ("the issue closed", "UPDATE issues SET status = 'closed'"),
            (
                "a later turn is live",
                "INSERT INTO turns(id, session_id, job_id, sequence, state, start_reason, created_at, updated_at)
                 VALUES ('t-live', 's-j-plan', 'j-plan', 2, 'running', 'resume', 600, 600)",
            ),
            (
                "the job was given up on for it",
                "UPDATE jobs SET return_abandoned_at = 600",
            ),
        ];
        for (index, (case, sql)) in cases.into_iter().enumerate() {
            let db = fixture(&format!("missing-output-not-listed-{index}.db")).await;
            db.execute_script(sql).await.unwrap();
            assert!(listed(&db).await.is_empty(), "{case}");
        }
    }
    #[tokio::test]
    async fn a_published_idle_delivery_builder_owes_no_handoff() {
        let db = cairn_core_base::storage::migrated_test_db("missing-output-delivery.db").await;
        let snapshot = serde_json::json!({
            "recipe": {
                "id": "r", "name": "R", "description": null, "trigger": "manual",
                "nodes": [
                    {"id": "builder", "nodeType": "agent", "name": "Builder", "position": {"x": 0.0, "y": 0.0}},
                    {"id": "pr", "nodeType": "pr", "name": "pr", "position": {"x": 1.0, "y": 0.0},
                     "actionConfig": {"inputSchema": {"name": "create-pr", "schema": {"type": "object"}}}}
                ],
                "edges": [
                    {"id": "publish", "edgeType": "control", "sourceNodeId": "builder", "sourceHandle": "publish",
                     "targetNodeId": "pr", "targetHandle": "control-in"},
                    {"id": "ctx", "edgeType": "context", "sourceNodeId": "builder", "sourceHandle": "context-out",
                     "targetNodeId": "pr", "targetHandle": "context-in"}
                ]
            },
            "agents": {}, "skills": {},
            "triggerContext": {"issueId": "i4", "projectId": "p", "triggerType": "manual"},
            "delegatedPackets": [], "createdAt": 1
        })
        .to_string();
        db.execute_script(
            "INSERT INTO projects(id, workspace_id, name, key, repo_path, created_at, updated_at)
               VALUES ('p','default','P','prj','/tmp/p',1,1);
             INSERT INTO issues(id, project_id, number, title, status, attention, created_at, updated_at)
               VALUES ('i4','p',4,'Ship it','active','none',1,1);",
        )
        .await
        .unwrap();
        db.execute(
            "INSERT INTO executions(id, recipe_id, issue_id, project_id, status, started_at, seq, snapshot)
             VALUES ('e4','r','i4','p','running',1,1,?1)",
            cairn_db::turso::params![snapshot],
        )
        .await
        .unwrap();
        db.execute_script(
            "INSERT INTO jobs(id, execution_id, recipe_node_id, issue_id, project_id, status, uri_segment, node_name,
                              delivery_lifecycle, submission_gate, created_at, updated_at)
               VALUES ('j-build','e4','builder','i4','p','running','builder','Builder',1,0,1,1);
             INSERT INTO sessions(id, job_id, backend, status, sequence, created_at, updated_at)
               VALUES ('s-build','j-build','claude','open',1,1,1);
             INSERT INTO runs(id, issue_id, project_id, job_id, session_id, status, created_at, updated_at)
               VALUES ('r-build','i4','p','j-build','s-build','live',1,1);
             INSERT INTO turns(id, session_id, run_id, job_id, sequence, state, start_reason, created_at, ended_at, updated_at)
               VALUES ('t-build','s-build','r-build','j-build',1,'complete','initial',1,500,500);
             INSERT INTO artifacts(id, job_id, artifact_type, data, version, output_name, confirmed, created_at, updated_at)
               VALUES ('pr1','j-build','create-pr','{}',1,'create-pr',1,400,400);
             INSERT INTO merge_requests(id, job_id, project_id, issue_id, title, source_branch, target_branch, status, opened_at, updated_at)
               VALUES ('mr','j-build','p','i4','T','agent/i4','main','open',450,450);",
        )
        .await
        .unwrap();
        db.write(|conn| {
            Box::pin(async move {
                cairn_workflow::advancement::recompute::recompute_execution_jobs_conn(
                    conn,
                    "e4",
                    &Default::default(),
                )
                .await
            })
        })
        .await
        .unwrap();
        assert_eq!(
            db.query_opt_text("SELECT status FROM jobs WHERE id = 'j-build'", ())
                .await
                .unwrap()
                .as_deref(),
            Some("idle"),
            "a published delivery builder rests Idle"
        );

        for stored in ["idle", "blocked"] {
            db.execute(
                "UPDATE jobs SET status = ?1 WHERE id = 'j-build'",
                cairn_db::turso::params![stored],
            )
            .await
            .unwrap();
            assert!(listed(&db).await.is_empty(), "stored {stored}");
            for _ in 0..2 {
                let settled = db
                    .write(|conn| {
                        Box::pin(async move {
                            crate::execution::handoff_followup::settle_conn(
                                conn, "j-build", "r-build", None, false,
                            )
                            .await
                        })
                    })
                    .await
                    .unwrap();
                assert_eq!(
                    settled,
                    crate::execution::handoff_followup::MissingHandoff::NotOwed,
                    "stored {stored}"
                );
            }
        }
        assert_eq!(
            db.query_opt_text(
                "SELECT COALESCE(handoff_followup_turn_id, '') || '|' || COALESCE(handoff_unwritten_at, '')
                   FROM jobs WHERE id = 'j-build'",
                (),
            )
            .await
            .unwrap()
            .as_deref(),
            Some("|"),
            "never steered and never marked idle without handoff"
        );
        assert_eq!(
            db.query_one(
                "SELECT COUNT(*) FROM message_recipients WHERE recipient_job_id = 'j-build'",
                (),
                |row| row.i64(0),
            )
            .await
            .unwrap(),
            0,
            "no steer was queued"
        );
    }
    #[tokio::test]
    async fn a_malformed_snapshot_skips_only_its_own_job() {
        let db = fixture("missing-output-malformed.db").await;
        seed_blocked_planner(&db, "i5", 5, "j-broken", 400).await;
        db.execute(
            "UPDATE executions SET snapshot = 'not json' WHERE id = 'e-i5'",
            (),
        )
        .await
        .unwrap();
        let blocked = blocked_on_output(&db, ApprovalScope::Project("p".into()))
            .await
            .unwrap();
        assert_eq!(
            blocked
                .iter()
                .map(|b| b.job_id.as_str())
                .collect::<Vec<_>>(),
            vec!["j-plan"]
        );
    }
    #[tokio::test]
    async fn the_candidate_read_seeks_blocked_jobs_and_never_reads_a_snapshot() {
        let db = fixture("missing-output-plan.db").await;
        for scope in [
            ApprovalScope::Issues(vec!["i4".into(), "i5".into()]),
            ApprovalScope::Jobs(vec!["j-plan".into()]),
            ApprovalScope::Project("p".into()),
        ] {
            for (sql, params) in scoped_statements(&scope) {
                let plan = query_plan(&db, sql, params).await;
                assert!(!plan.contains("SCAN"), "{scope:?}:\n{plan}");
                assert!(!plan.contains("AUTOMATIC"), "{scope:?}:\n{plan}");
                for step in steps_reaching(&plan, "e") {
                    assert!(step.contains("COVERING INDEX"), "{scope:?}:\n{plan}");
                }
            }
        }
    }
}
