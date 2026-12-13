//! Durable storage for execution `after:` gates.
//!
//! A gate is one predicate an execution waits on. While an execution has gates
//! and `executions.released_at` is NULL it is **held**: it mints no jobs, no
//! admission request, and consumes no slot. That pair of facts is the whole
//! definition, which is why the status projection derives `held` rather than
//! anyone writing it (see [`crate::transitions`]).
//!
//! Two properties this layer exists to guarantee:
//!
//! - **Satisfaction latches.** Predicates are level-resolvable, so a check that
//!   goes green and later red would otherwise flip a gate back to unmet. Once
//!   `satisfied_at` is set it is never cleared, so release stays a one-way door.
//! - **Release happens exactly once.** [`release_execution_conn`] is guarded on
//!   `released_at IS NULL` and returns rows-affected, so a caller that gets 0
//!   knows another sweep already released this execution and must not mint a
//!   second set of jobs for it.
//!
//! Everything here is connection-level so a caller can compose it into one write
//! transaction. Release in particular must land in the same transaction as the
//! job creation that follows it: the window between the two halves is exactly
//! when the execution has `released_at` set and no jobs, which the projection
//! reads as `complete`.
//!
//! `last_outcome` is a plain string at this layer. The typed outcome vocabulary
//! and the resolvers that produce it live in `cairn-core`'s
//! `execution::gates::vocabulary`.

use cairn_db::sql::{placeholders, IN_LIST_CHUNK};
use cairn_db::storage::TrackedConnection;
use cairn_db::turso::{params, Value};

use crate::models::ExecutionGate;
use crate::storage::{DbResult, RowExt};

const GATE_COLUMNS: &str = "id, execution_id, seq, predicate_json, satisfied_at, \
                            last_outcome, foreclosed_at, foreclosed_reason, created_at";

/// The facts whose clause names an issue the gated execution waits on: every
/// fact whose evidence that issue's own work produces (its resolution, its pull
/// request, an artifact its jobs confirm, a check verdict on its branch). Each
/// is a wait edge: it can close a cycle, and it is demand on that issue's run
/// queue entry.
///
/// `tenet_verdict` is deliberately absent: only the operator answers a tenet,
/// so no execution can produce that fact and its clause waits on no issue.
pub const ISSUE_EDGE_FACTS: &[&str] = &[
    "issue_resolution",
    "pr_state",
    "artifact_confirmed",
    "check_verdict",
];

/// The fact and canonical issue URI of a stored predicate's wait edge, when
/// its fact is one that names an issue. The one definition of a wait edge:
/// [`insert_gates_conn`] stores its issue as `waits_on_issue`, and cycle
/// refusal walks it.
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
    })
}

/// File `predicates` as this execution's gates, in the order given, and return
/// the minted gate ids.
///
/// `seq` is the index in `predicates`, so authored order survives into every
/// later listing regardless of how rows come back off disk.
///
/// The only writer of gate rows, so `waits_on_issue` (the issue a gate's wait
/// edge names, read by the run queue's demand step) is set on every row.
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

/// This execution's gates in authored order.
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

/// The gates of `n` executions, by execution then authored order.
fn gates_for_executions_sql(n: usize) -> String {
    format!(
        "SELECT {GATE_COLUMNS} FROM execution_gates
          WHERE execution_id IN ({})
          ORDER BY execution_id, seq, id",
        placeholders(n)
    )
}

/// The gates of every execution in `execution_ids`, grouped by execution and
/// in authored order within each. One query per [`IN_LIST_CHUNK`] executions;
/// an execution with no gates is simply absent from the map.
pub async fn list_gates_for_executions_conn(
    conn: &TrackedConnection,
    execution_ids: &[String],
) -> DbResult<std::collections::HashMap<String, Vec<ExecutionGate>>> {
    let mut grouped = std::collections::HashMap::<String, Vec<ExecutionGate>>::new();
    // A chunk boundary never splits one execution's gates: each id lands in
    // exactly one chunk, so the per-execution order survives the split.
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

/// Record what this gate's predicate most recently resolved to, latching
/// satisfaction when it is satisfied.
///
/// `satisfied_at` is `Some(now)` only for a satisfying resolution. The
/// `COALESCE` is the latch: a second satisfying observation leaves the original
/// timestamp alone, and a later refutation passes `None`, which cannot clear an
/// already-latched gate. `last_outcome` always reflects the newest resolution,
/// because that is what a census renders.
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

/// Latch this gate as permanently unsatisfiable, returning whether this call was
/// the one that latched it.
///
/// Guarded on `foreclosed_at IS NULL`, so a repeating sweep gets `true` exactly
/// once — which is what lets the foreclosure wake be sent from the same place
/// without a second dedupe mechanism.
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

/// Eligibility read inside the release transaction, before any gate or queue
/// mutations. Legacy duplicates cannot let an older candidate defeat a newer
/// pending filing. Canonical siblings may be independent automatic launches;
/// they do not replace a held next attempt. Ordering matches the migration.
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

/// Release a held execution, returning the number of rows affected.
///
/// This is the exactly-once release primitive. The `released_at IS NULL` guard
/// means a caller that gets 0 lost the race and must return without minting
/// jobs; a caller that gets 1 owns the transition and is the one that starts the
/// execution. Same shape as the wake cursor guard in `wakes::conditions`.
///
/// `override_json` is `Some` only for a manual early release, recording the
/// acting principal. Its presence is what distinguishes "the predicates came
/// true" from "someone decided not to wait". A `None` preserves any existing
/// early-release audit record.
///
/// A SUPERSEDED execution is never released: a later launch on its issue took
/// the attempt while it was still waiting, so starting it now would put two
/// attempts on one issue. Nor is one whose issue has already been merged or
/// closed: that work was resolved without it.
pub async fn release_execution_conn(
    conn: &TrackedConnection,
    execution_id: &str,
    released_at: i64,
    override_json: Option<&str>,
) -> DbResult<u64> {
    if !release_eligible_conn(conn, execution_id).await? {
        return Ok(0);
    }
    // Not `awaiting_release_sql!`: removing the last gate releases in the same
    // transaction, after the gate rows are gone, so the gate count is the
    // caller's to authorize. Liveness is the shared half.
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

/// `(authored gates, unsatisfied authored gates)` for one execution as stored
/// right now, read in the caller's transaction. This is what authorizes an
/// automatic release: the sweep's own view of the gates is a snapshot from
/// before it resolved them, and a gate patch may have landed since.
///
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

/// Remove one gate. Only meaningful while its execution is held; the caller
/// enforces that, in the same transaction, because removing a gate from a
/// released execution would rewrite why it started.
pub async fn delete_gate_conn(conn: &TrackedConnection, gate_id: &str) -> DbResult<()> {
    conn.execute(
        "DELETE FROM execution_gates WHERE id = ?1",
        params![gate_id],
    )
    .await?;
    Ok(())
}

/// Rewrite a surviving gate's authored position after a gate patch, so `seq`
/// stays the order the author's latest list gave.
pub async fn set_gate_seq_conn(conn: &TrackedConnection, gate_id: &str, seq: i64) -> DbResult<()> {
    conn.execute(
        "UPDATE execution_gates SET seq = ?2 WHERE id = ?1",
        params![gate_id, seq],
    )
    .await?;
    Ok(())
}

/// The oldest authored gate dates a held execution.
#[macro_export]
macro_rules! held_since_sql {
    () => {
        "(SELECT MIN(g.created_at) FROM execution_gates g WHERE g.execution_id = e.id)"
    };
}

/// One execution that is held right now: it has gates and has not been
/// released.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct HeldExecution {
    pub execution_id: String,
    pub issue_id: Option<String>,
    pub issue_number: Option<i64>,
    pub seq: Option<i64>,
    /// When its oldest authored gate was filed.
    pub held_since: i64,
}

/// [`list_held_executions_conn`]'s statement. Its row source is EVERY gated
/// execution ([`cairn_db::gated_execution_source_sql!`]), not only those with
/// an unsatisfied gate: one whose gates are all satisfied but which is still
/// unreleased (a crash between satisfying and releasing) is still held, and
/// the sweep must see it.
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

/// Every releasable authored-gate wait, oldest first.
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

/// [`list_waiting_gate_predicates_conn`]'s statement. It starts from the
/// unsatisfied gates already, so it needs no row source; each execution is
/// reached by an equality the forced `idx_executions_hold_facts` serves.
pub const WAITING_GATE_PREDICATES_SQL: &str = concat!(
    "SELECT e.issue_id, g.predicate_json
       FROM execution_gates g
       JOIN executions e INDEXED BY idx_executions_hold_facts ON e.id = g.execution_id
      WHERE g.satisfied_at IS NULL
        AND e.issue_id IS NOT NULL
        AND e.id IS NOT ?1
        AND ",
    cairn_db::awaiting_release_sql!()
);

/// The unsatisfied gates of every held execution except `excluding`, each with
/// the id of the issue its execution belongs to. This is the whole edge set
/// "issue X waits on ..." that cycle refusal walks; a satisfied gate can no
/// longer hold anything, so it contributes no edge, and neither does an
/// execution that will never start.
pub async fn list_waiting_gate_predicates_conn(
    conn: &TrackedConnection,
    excluding: Option<&str>,
) -> DbResult<Vec<(String, String)>> {
    let mut rows = conn
        .query(WAITING_GATE_PREDICATES_SQL, params![excluding])
        .await?;
    let mut edges = Vec::new();
    while let Some(row) = rows.next().await? {
        edges.push((row.text(0)?, row.text(1)?));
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
        // Model pre-migration duplicates, including a sequence tie and NULL.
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

    /// Every surface that lists executions renders their gates through this
    /// statement. Bound through `json_each` it could not seek; it must reach
    /// `execution_gates` by execution id, never by scanning the table
    /// (cairn/5206).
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
        // More ids than one bound list carries, with the gated one in the
        // second chunk, so the read must span chunks and still group.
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

    /// The one-way door. A gate observed satisfied and then refuted keeps its
    /// original `satisfied_at`, so a check that goes green and later red cannot
    /// un-start an execution.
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

    /// Foreclosure latches once, so a sweep that runs every tick wakes the
    /// filing thread exactly once.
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

    /// Every issue-naming gate carries its edge on the row, and only those.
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

    /// [`insert_gates_conn`] is the one production writer of gate rows, so
    /// `waits_on_issue` cannot be left unset by a second insert path. Test
    /// fixtures (files named for tests or benches, or code after a
    /// `#[cfg(test)]`) may seed rows by hand.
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
                // An occurrence is test code when the nearest `#[cfg(test)]`
                // above it opens an inline module.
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
