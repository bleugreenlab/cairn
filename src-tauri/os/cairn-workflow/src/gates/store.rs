use cairn_db::sql::{placeholders, IN_LIST_CHUNK};
use cairn_db::storage::TrackedConnection;
use cairn_db::turso::{params, Value};

use crate::models::ExecutionGate;
use crate::storage::{DbResult, RowExt};

const GATE_COLUMNS: &str = "id, execution_id, seq, predicate_json, satisfied_at, \
                            last_outcome, foreclosed_at, foreclosed_reason, created_at, \
                            last_reading, last_reading_at, query_error, query_checked_at, \
                            query_error_since";

pub const ISSUE_EDGE_FACTS: &[&str] = &[
    "issue_resolution",
    "pr_state",
    "artifact_confirmed",
    "check_verdict",
];

pub fn waited_edge(predicate_json: &str) -> Option<(String, String)> {
    let clause: serde_json::Map<String, serde_json::Value> =
        serde_json::from_str(predicate_json).ok()?;
    let fact = clause.get("fact")?.as_str()?;
    if !ISSUE_EDGE_FACTS.contains(&fact) {
        return None;
    }
    let issue = cairn_db::relations::canonicalize_issue_uri(clause.get("issue")?.as_str()?).ok()?;
    Some((fact.to_string(), issue))
}

fn gate_from_row(row: &cairn_db::turso::Row) -> DbResult<ExecutionGate> {
    Ok(ExecutionGate {
        id: row.text(0)?,
        execution_id: row.text(1)?,
        seq: row.i64(2)?,
        predicate_json: row.text(3)?,
        satisfied_at: row.opt_i64(4)?,
        last_outcome: row.opt_text(5)?,
        foreclosed_at: row.opt_i64(6)?,
        foreclosed_reason: row.opt_text(7)?,
        created_at: row.i64(8)?,
        last_reading: row.opt_f64(9)?,
        last_reading_at: row.opt_i64(10)?,
        query_error: row.opt_text(11)?,
        query_checked_at: row.opt_i64(12)?,
        query_error_since: row.opt_i64(13)?,
    })
}

pub async fn insert_gates_conn(
    conn: &TrackedConnection,
    execution_id: &str,
    predicates: &[String],
    now: i64,
) -> DbResult<Vec<String>> {
    let mut ids = Vec::with_capacity(predicates.len());
    for (seq, predicate_json) in predicates.iter().enumerate() {
        let id = cairn_common::ids::mint_child(execution_id);
        let waits_on_issue = waited_edge(predicate_json).map(|(_, issue)| issue);
        conn.execute(
            "INSERT INTO execution_gates (
                 id, execution_id, seq, predicate_json, created_at, waits_on_issue
             ) VALUES (?1, ?2, ?3, ?4, ?5, ?6)",
            params![
                id.as_str(),
                execution_id,
                seq as i64,
                predicate_json.as_str(),
                now,
                waits_on_issue.as_deref()
            ],
        )
        .await?;
        ids.push(id);
    }
    Ok(ids)
}

pub async fn list_gates_conn(
    conn: &TrackedConnection,
    execution_id: &str,
) -> DbResult<Vec<ExecutionGate>> {
    let sql = format!(
        "SELECT {GATE_COLUMNS} FROM execution_gates WHERE execution_id = ?1 ORDER BY seq, id"
    );
    let mut rows = conn.query(&sql, params![execution_id]).await?;
    let mut gates = Vec::new();
    while let Some(row) = rows.next().await? {
        gates.push(gate_from_row(&row)?);
    }
    Ok(gates)
}

// WHY: bound through json_each the planner cannot seek execution_gates; the
// placeholder list reaches idx_execution_gates_execution.
fn gates_for_executions_sql(n: usize) -> String {
    format!(
        "SELECT {GATE_COLUMNS} FROM execution_gates
          WHERE execution_id IN ({})
          ORDER BY execution_id, seq, id",
        placeholders(n)
    )
}

pub async fn list_gates_for_executions_conn(
    conn: &TrackedConnection,
    execution_ids: &[String],
) -> DbResult<std::collections::HashMap<String, Vec<ExecutionGate>>> {
    let mut grouped = std::collections::HashMap::<String, Vec<ExecutionGate>>::new();
    for chunk in execution_ids.chunks(IN_LIST_CHUNK) {
        let bound: Vec<Value> = chunk.iter().map(|id| Value::Text(id.clone())).collect();
        let mut rows = conn
            .query(&gates_for_executions_sql(chunk.len()), bound)
            .await?;
        while let Some(row) = rows.next().await? {
            let gate = gate_from_row(&row)?;
            grouped
                .entry(gate.execution_id.clone())
                .or_default()
                .push(gate);
        }
    }
    Ok(grouped)
}

pub async fn record_outcome_conn(
    conn: &TrackedConnection,
    gate_id: &str,
    outcome: &str,
    satisfied_at: Option<i64>,
) -> DbResult<()> {
    conn.execute(
        "UPDATE execution_gates
            SET last_outcome = ?2,
                satisfied_at = COALESCE(satisfied_at, ?3)
          WHERE id = ?1",
        params![gate_id, outcome, satisfied_at],
    )
    .await?;
    Ok(())
}

pub async fn record_query_observation_conn(
    conn: &TrackedConnection,
    gate_id: &str,
    checked_at: i64,
    observation: Result<(f64, bool), &str>,
) -> DbResult<()> {
    match observation {
        Ok((reading, matched)) => {
            let outcome = if matched { "satisfied" } else { "refuted" };
            conn.execute(
                "UPDATE execution_gates
                    SET last_outcome = ?3,
                        last_reading = ?4,
                        last_reading_at = ?2,
                        query_checked_at = ?2,
                        query_error = NULL,
                        query_error_since = NULL
                  WHERE id = ?1 AND satisfied_at IS NULL
                    AND (query_checked_at IS NULL OR query_checked_at <= ?2)
                    AND EXISTS (SELECT 1 FROM executions e
                                 WHERE e.id = execution_gates.execution_id AND e.released_at IS NULL)",
                params![gate_id, checked_at, outcome, reading],
            )
            .await?;
        }
        Err(error) => {
            conn.execute(
                "UPDATE execution_gates
                    SET last_outcome = 'errored',
                        query_checked_at = ?2,
                        query_error_since = CASE WHEN query_error = ?3
                            THEN COALESCE(query_error_since, ?2) ELSE ?2 END,
                        query_error = ?3
                  WHERE id = ?1 AND satisfied_at IS NULL
                    AND (query_checked_at IS NULL OR query_checked_at <= ?2)
                    AND EXISTS (SELECT 1 FROM executions e
                                 WHERE e.id = execution_gates.execution_id AND e.released_at IS NULL)",
                params![gate_id, checked_at, error],
            )
            .await?;
        }
    }
    Ok(())
}

pub async fn latch_foreclosure_conn(
    conn: &TrackedConnection,
    gate_id: &str,
    foreclosed_at: i64,
    reason: &str,
) -> DbResult<bool> {
    let affected = conn
        .execute(
            "UPDATE execution_gates
                SET foreclosed_at = ?2, foreclosed_reason = ?3
              WHERE id = ?1 AND foreclosed_at IS NULL",
            params![gate_id, foreclosed_at, reason],
        )
        .await?;
    Ok(affected > 0)
}

pub async fn release_eligible_conn(conn: &TrackedConnection, execution_id: &str) -> DbResult<bool> {
    let mut rows = conn
        .query(
            concat!(
                "SELECT 1 FROM executions e WHERE e.id = ?1 AND e.released_at IS NULL AND ",
                cairn_db::live_execution_sql!(),
                " AND (e.lifecycle <> 'pending' OR NOT EXISTS (
                SELECT 1 FROM executions newer
                WHERE newer.issue_id = e.issue_id AND newer.lifecycle = 'pending'
                  AND (COALESCE(newer.seq, 0) > COALESCE(e.seq, 0)
                    OR (COALESCE(newer.seq, 0) = COALESCE(e.seq, 0) AND newer.rowid > e.rowid))
            ))"
            ),
            params![execution_id],
        )
        .await?;
    Ok(rows.next().await?.is_some())
}

pub async fn release_execution_conn(
    conn: &TrackedConnection,
    execution_id: &str,
    released_at: i64,
    override_json: Option<&str>,
) -> DbResult<u64> {
    if !release_eligible_conn(conn, execution_id).await? {
        return Ok(0);
    }
    // WHY: not awaiting_release_sql!: removing the last gate releases in this
    // transaction after its rows are gone, so only the liveness half applies here.
    Ok(conn
        .execute(
            concat!(
                "UPDATE executions
                    SET released_at = ?2,
                        release_override_json = COALESCE(?3, release_override_json)
                  WHERE id = ?1 AND released_at IS NULL
                    AND EXISTS (SELECT 1 FROM executions e WHERE e.id = ?1 AND ",
                cairn_db::live_execution_sql!(),
                ")"
            ),
            params![execution_id, released_at, override_json],
        )
        .await?)
}

pub async fn gate_counts_conn(
    conn: &TrackedConnection,
    execution_id: &str,
) -> DbResult<(i64, i64)> {
    let mut rows = conn
        .query(
            "SELECT COUNT(*), COALESCE(SUM(g.satisfied_at IS NULL), 0) FROM execution_gates g WHERE g.execution_id = ?1",
            params![execution_id],
        )
        .await?;
    match rows.next().await? {
        Some(row) => Ok((row.i64(0)?, row.i64(1)?)),
        None => Ok((0, 0)),
    }
}

pub async fn delete_gate_conn(conn: &TrackedConnection, gate_id: &str) -> DbResult<()> {
    conn.execute(
        "DELETE FROM execution_gates WHERE id = ?1",
        params![gate_id],
    )
    .await?;
    Ok(())
}

pub async fn set_gate_seq_conn(conn: &TrackedConnection, gate_id: &str, seq: i64) -> DbResult<()> {
    conn.execute(
        "UPDATE execution_gates SET seq = ?2 WHERE id = ?1",
        params![gate_id, seq],
    )
    .await?;
    Ok(())
}

#[macro_export]
macro_rules! held_since_sql {
    () => {
        "(SELECT MIN(g.created_at) FROM execution_gates g WHERE g.execution_id = e.id)"
    };
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct HeldExecution {
    pub execution_id: String,
    pub issue_id: Option<String>,
    pub issue_number: Option<i64>,
    pub seq: Option<i64>,
    pub held_since: i64,
}

// WHY: every gated execution is a row source, not only one with an unsatisfied gate:
// a crash between satisfying and releasing leaves one held with nothing unsatisfied.
pub const HELD_EXECUTIONS_SQL: &str = concat!(
    "SELECT e.id, e.issue_id, i.number, e.seq, ",
    held_since_sql!(),
    "
       FROM executions e
       LEFT JOIN issues i ON i.id = e.issue_id
      WHERE ",
    cairn_db::gated_execution_source_sql!(),
    " AND ",
    cairn_db::awaiting_release_sql!(),
    " ORDER BY 5, i.number IS NULL, i.number, e.seq, e.id"
);

pub async fn list_held_executions_conn(
    conn: &cairn_db::storage::TrackedConnection,
) -> DbResult<Vec<HeldExecution>> {
    let mut rows = conn.query(HELD_EXECUTIONS_SQL, ()).await?;
    let mut held = Vec::new();
    while let Some(row) = rows.next().await? {
        held.push(HeldExecution {
            execution_id: row.text(0)?,
            issue_id: row.opt_text(1)?,
            issue_number: row.opt_i64(2)?,
            seq: row.opt_i64(3)?,
            held_since: row.opt_i64(4)?.unwrap_or(0),
        });
    }
    Ok(held)
}

// WHY: the forced index is safe only because `e` is reached by equality; the pinned
// Turso turns a forced index under an IN list into a scan of the whole index.
pub const WAITING_GATE_PREDICATES_SQL: &str = concat!(
    "SELECT e.issue_id, g.predicate_json, g.query_checked_at
       FROM execution_gates g
       JOIN executions e INDEXED BY idx_executions_hold_facts ON e.id = g.execution_id
      WHERE g.satisfied_at IS NULL
        AND e.issue_id IS NOT NULL
        AND e.id IS NOT ?1
        AND ",
    cairn_db::awaiting_release_sql!()
);

pub async fn list_waiting_gate_predicates_conn(
    conn: &TrackedConnection,
    excluding: Option<&str>,
) -> DbResult<Vec<(String, String, Option<i64>)>> {
    let mut rows = conn
        .query(WAITING_GATE_PREDICATES_SQL, params![excluding])
        .await?;
    let mut edges = Vec::new();
    while let Some(row) = rows.next().await? {
        edges.push((row.text(0)?, row.text(1)?, row.opt_i64(2)?));
    }
    Ok(edges)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::storage::LocalDb;

    #[tokio::test]
    async fn legacy_pending_release_respects_sequence_and_rowid_order() {
        let db = seeded_db().await;
        db.execute_script(
            "DROP INDEX idx_executions_one_pending_per_issue;
             DROP INDEX idx_executions_issue_seq;
             CREATE INDEX idx_executions_issue_seq ON executions(issue_id, seq);
             UPDATE executions SET lifecycle = 'pending', seq = NULL WHERE id = 'e';
             INSERT INTO executions(id, recipe_id, issue_id, project_id, status, started_at, seq, lifecycle)
               VALUES('first', 'recipe', 'i', 'p', 'held', 1, 2, 'pending');
             INSERT INTO executions(id, recipe_id, issue_id, project_id, status, started_at, seq, lifecycle)
               VALUES('latest', 'recipe', 'i', 'p', 'held', 1, 2, 'pending');",
        )
        .await
        .unwrap();
        db.write(|conn| {
            Box::pin(async move {
                assert!(!release_eligible_conn(conn, "e").await?);
                assert!(!release_eligible_conn(conn, "first").await?);
                assert!(release_eligible_conn(conn, "latest").await?);
                assert_eq!(release_execution_conn(conn, "e", 10, None).await?, 0);
                assert_eq!(release_execution_conn(conn, "first", 10, None).await?, 0);
                assert_eq!(release_execution_conn(conn, "latest", 10, None).await?, 1);
                assert_eq!(release_execution_conn(conn, "latest", 11, None).await?, 0);
                Ok(())
            })
        })
        .await
        .unwrap();
        assert_eq!(
            db.query_opt_i64(
                "SELECT COUNT(*) FROM executions WHERE id IN ('e', 'first') AND released_at IS NOT NULL",
                (),
            )
            .await
            .unwrap(),
            Some(0)
        );
    }

    async fn seeded_db() -> LocalDb {
        let db = crate::storage::migrated_test_db("execution-gates-store.db").await;
        db.execute_script(
            "INSERT INTO workspaces(id, name, created_at, updated_at)
               VALUES('w', 'W', 1, 1);
             INSERT INTO projects(id, workspace_id, name, key, repo_path, created_at, updated_at)
               VALUES('p', 'w', 'Project', 'proj', '/tmp/repo', 1, 1);
             INSERT INTO issues(id, project_id, number, title, status, progress, attention, created_at, updated_at)
               VALUES('i', 'p', 1, 'Issue', 'backlog', 'backlog', 'none', 1, 1);
             INSERT INTO executions(id, recipe_id, issue_id, project_id, status, started_at, seq)
               VALUES('e', 'recipe', 'i', 'p', 'held', 1, 1);",
        )
        .await
        .unwrap();
        db
    }

    #[tokio::test]
    async fn gates_for_executions_seek_by_execution() {
        let db = seeded_db().await;
        let sql = format!("EXPLAIN QUERY PLAN {}", gates_for_executions_sql(3));
        let plan: Vec<String> = db
            .read(move |conn| {
                let sql = sql.clone();
                Box::pin(async move {
                    let bound = vec![Value::Text("e".into()); 3];
                    let mut rows = conn.query(&sql, bound).await?;
                    let mut plan = Vec::new();
                    while let Some(row) = rows.next().await? {
                        plan.push(row.text(3)?);
                    }
                    Ok(plan)
                })
            })
            .await
            .unwrap();
        assert!(
            plan.iter()
                .any(|line| line.contains("idx_execution_gates_execution")),
            "the gate read seeks idx_execution_gates_execution: {plan:?}"
        );
        assert!(
            !plan.iter().any(|line| line.starts_with("SCAN")),
            "the gate read must not scan: {plan:?}"
        );
    }

    #[tokio::test]
    async fn gates_for_many_executions_group_across_chunks() {
        let db = seeded_db().await;
        insert(&db, vec!["{\"a\":1}".into(), "{\"b\":2}".into()]).await;
        let mut ids: Vec<String> = (0..IN_LIST_CHUNK).map(|n| format!("absent-{n}")).collect();
        ids.push("e".into());
        let grouped = db
            .read(move |conn| {
                let ids = ids.clone();
                Box::pin(async move { list_gates_for_executions_conn(conn, &ids).await })
            })
            .await
            .unwrap();
        assert_eq!(grouped.len(), 1);
        let seqs: Vec<i64> = grouped["e"].iter().map(|gate| gate.seq).collect();
        assert_eq!(seqs, vec![0, 1]);
    }

    async fn gates(db: &LocalDb) -> Vec<ExecutionGate> {
        db.read(|conn| Box::pin(async move { list_gates_conn(conn, "e").await }))
            .await
            .unwrap()
    }

    async fn insert(db: &LocalDb, predicates: Vec<String>) -> Vec<String> {
        db.write(move |conn| {
            let predicates = predicates.clone();
            Box::pin(async move { insert_gates_conn(conn, "e", &predicates, 10).await })
        })
        .await
        .unwrap()
    }

    #[tokio::test]
    async fn satisfaction_latches_and_a_later_refutation_cannot_clear_it() {
        let db = seeded_db().await;
        let ids = insert(&db, vec!["{\"fact\":\"check_verdict\"}".to_string()]).await;
        let gate_id = ids[0].clone();

        for (outcome, at) in [
            ("satisfied", Some(50_i64)),
            ("satisfied", Some(60)),
            ("refuted", None),
        ] {
            let (gate_id, outcome) = (gate_id.clone(), outcome.to_string());
            db.write(move |conn| {
                let (gate_id, outcome) = (gate_id.clone(), outcome.clone());
                Box::pin(async move { record_outcome_conn(conn, &gate_id, &outcome, at).await })
            })
            .await
            .unwrap();
        }

        let gates = gates(&db).await;
        assert_eq!(
            gates[0].satisfied_at,
            Some(50),
            "the FIRST satisfying observation is the latch"
        );
        assert_eq!(
            gates[0].last_outcome.as_deref(),
            Some("refuted"),
            "the newest resolution is still what the census renders"
        );
    }

    #[tokio::test]
    async fn query_observations_preserve_last_reading_and_track_error_episodes() {
        let db = seeded_db().await;
        let ids = insert(&db, vec![r#"{"fact":"query"}"#.into()]).await;

        let observations = [
            (10, Ok((0.25, true)), "satisfied", Some((0.25, 10)), None),
            (20, Err("missing"), "errored", Some((0.25, 10)), Some(20)),
            (30, Err("missing"), "errored", Some((0.25, 10)), Some(20)),
            (40, Err("invalid"), "errored", Some((0.25, 10)), Some(40)),
            (50, Ok((0.0, false)), "refuted", Some((0.0, 50)), None),
            (60, Err("invalid"), "errored", Some((0.0, 50)), Some(60)),
        ];
        for (at, observation, outcome, reading, error_since) in observations {
            let gate_id = ids[0].clone();
            db.write(move |conn| {
                let gate_id = gate_id.clone();
                Box::pin(async move {
                    record_query_observation_conn(conn, &gate_id, at, observation).await
                })
            })
            .await
            .unwrap();

            let gates = gates(&db).await;
            let gate = &gates[0];
            assert_eq!(gate.satisfied_at, None);
            assert_eq!(gate.last_outcome.as_deref(), Some(outcome));
            assert_eq!(gate.last_reading.zip(gate.last_reading_at), reading);
            assert_eq!(gate.query_checked_at, Some(at));
            assert_eq!(gate.query_error.as_deref(), observation.err());
            assert_eq!(gate.query_error_since, error_since);
        }
    }

    #[tokio::test]
    async fn foreclosure_latches_exactly_once() {
        let db = seeded_db().await;
        let ids = insert(&db, vec!["{\"fact\":\"issue_resolution\"}".to_string()]).await;
        let gate_id = ids[0].clone();

        let mut latched = Vec::new();
        for reason in ["closed without merging", "closed without merging"] {
            let (gate_id, reason) = (gate_id.clone(), reason.to_string());
            latched.push(
                db.write(move |conn| {
                    let (gate_id, reason) = (gate_id.clone(), reason.clone());
                    Box::pin(
                        async move { latch_foreclosure_conn(conn, &gate_id, 70, &reason).await },
                    )
                })
                .await
                .unwrap(),
            );
        }

        assert_eq!(latched, vec![true, false]);
        let gates = gates(&db).await;
        assert_eq!(gates[0].foreclosed_at, Some(70));
        assert_eq!(
            gates[0].foreclosed_reason.as_deref(),
            Some("closed without merging")
        );
        assert!(
            !gates[0].is_satisfied(),
            "foreclosure holds; it does not release"
        );
    }

    #[tokio::test]
    async fn inserted_gates_carry_the_issue_their_edge_names() {
        let db = seeded_db().await;
        insert(
            &db,
            vec![
                r#"{"fact":"issue_resolution","issue":"cairn://p/CAIRN/7","resolution":"merged"}"#.into(),
                r#"{"fact":"check_verdict","issue":"cairn://p/cairn/8","check":"x","verdict":"passed"}"#.into(),
                r#"{"fact":"tenet_verdict","tenet":"cairn://p/cairn/tenets/1"}"#.into(),
                r#"{"fact":"clock","notBefore":"2026-09-05T12:00:00Z"}"#.into(),
            ],
        )
        .await;
        let edges = db
            .query_all(
                "SELECT waits_on_issue FROM execution_gates ORDER BY seq",
                (),
                |row| row.opt_text(0),
            )
            .await
            .unwrap();
        assert_eq!(
            edges,
            vec![
                Some("cairn://p/cairn/7".to_string()),
                Some("cairn://p/cairn/8".to_string()),
                None,
                None
            ]
        );
    }

    #[test]
    fn no_production_gate_insert_bypasses_the_helper() {
        let os = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
            .parent()
            .unwrap()
            .to_path_buf();
        let needle = ["INSERT INTO ", "execution_gates"].concat();
        let mut stack = vec![os];
        let mut offenders = Vec::new();
        while let Some(dir) = stack.pop() {
            for entry in std::fs::read_dir(&dir).unwrap().flatten() {
                let path = entry.path();
                let name = path.file_name().unwrap().to_string_lossy().to_string();
                if path.is_dir() {
                    if name != "target" && name != "tests" && !name.starts_with('.') {
                        stack.push(path);
                    }
                    continue;
                }
                if !name.ends_with(".rs") || name.contains("test") || name.contains("bench") {
                    continue;
                }
                let source = std::fs::read_to_string(&path).unwrap();
                let count = source
                    .match_indices(needle.as_str())
                    .filter(|(at, _)| {
                        let Some(cfg) = source[..*at].rfind("#[cfg(test)]") else {
                            return true;
                        };
                        let item = source[cfg + "#[cfg(test)]".len()..].trim_start();
                        let item = item
                            .strip_prefix("pub(crate) ")
                            .or_else(|| item.strip_prefix("pub "))
                            .unwrap_or(item);
                        let line = item.lines().next().unwrap_or("");
                        !(line.starts_with("mod ") && line.contains('{'))
                    })
                    .count();
                let allowed = usize::from(path.ends_with("cairn-workflow/src/gates/store.rs"));
                if count > allowed {
                    offenders.push(path.display().to_string());
                }
            }
        }
        assert!(
            offenders.is_empty(),
            "gate rows must be inserted through insert_gates_conn: {offenders:?}"
        );
    }

    #[tokio::test]
    async fn gates_cascade_with_their_execution() {
        let db = seeded_db().await;
        insert(&db, vec!["{\"fact\":\"clock\"}".to_string()]).await;
        db.execute("DELETE FROM executions WHERE id = 'e'", ())
            .await
            .unwrap();
        assert_eq!(
            db.query_opt_i64("SELECT COUNT(*) FROM execution_gates", ())
                .await
                .unwrap(),
            Some(0)
        );
    }
}
