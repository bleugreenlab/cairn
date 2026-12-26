use std::collections::HashMap;
use std::sync::LazyLock;

use cairn_common::identity::PrincipalRef;
use cairn_db::sql::{placeholders, IN_LIST_CHUNK};
use cairn_db::turso::Value as SqlValue;
use serde_json::Value;

use super::vocabulary::{GateOutcome, GateVocabulary};
use crate::models::{
    ExecutionGate, ExecutionGateCensus, GateCensusEntry, GateEvidenceState, HeldExecution,
    ReleaseOverride,
};
use crate::routes::{FactRegistry, TriggerClause};
use cairn_core_base::storage::{DbResult, RowExt};
use cairn_db::stored_status::executions::{GateReason, Withdrawal};
use cairn_workflow::gates::store::list_gates_for_executions_conn;

static REGISTRY: LazyLock<FactRegistry> = LazyLock::new(FactRegistry::default);

fn vocabulary() -> &'static GateVocabulary {
    REGISTRY.gates()
}

const FORECLOSED_PREFIX: &str = "can never be satisfied";

pub fn render_gate(vocabulary: &GateVocabulary, gate: &ExecutionGate) -> GateCensusEntry {
    let predicate = match serde_json::from_str::<TriggerClause>(&gate.predicate_json) {
        Ok(clause) => vocabulary.render(&clause),
        Err(_) => gate.predicate_json.clone(),
    };
    let (state, evidence) = if let Some(error) = &gate.query_error {
        (GateEvidenceState::Errored, format!("errored: {error}"))
    } else if gate.is_satisfied() {
        (
            GateEvidenceState::Satisfied,
            GateOutcome::Satisfied.evidence_phrase().to_string(),
        )
    } else if gate.is_foreclosed() {
        (
            GateEvidenceState::Foreclosed,
            match gate.foreclosed_reason.as_deref().map(str::trim) {
                Some(reason) if !reason.is_empty() => format!("{FORECLOSED_PREFIX}: {reason}"),
                _ => FORECLOSED_PREFIX.to_string(),
            },
        )
    } else if gate.query_checked_at.is_some() && gate.last_outcome.as_deref() == Some("satisfied") {
        (
            GateEvidenceState::NoEvidence,
            "last reading met the target; rechecked while held".into(),
        )
    } else if gate.last_outcome.as_deref() == Some(GateOutcome::Refuted.as_str()) {
        (
            GateEvidenceState::Refuted,
            GateOutcome::Refuted.evidence_phrase().to_string(),
        )
    } else {
        (
            GateEvidenceState::NoEvidence,
            GateOutcome::NoEvidence.evidence_phrase().to_string(),
        )
    };
    let evidence = match gate.last_reading.zip(gate.last_reading_at) {
        Some((reading, at)) => {
            let at = chrono::DateTime::from_timestamp(at, 0)
                .map_or_else(|| at.to_string(), |date| date.to_rfc3339());
            format!("{evidence}; last reading: {reading} at {at}")
        }
        None => evidence,
    };
    GateCensusEntry {
        gate_id: gate.id.clone(),
        predicate,
        state,
        evidence,
    }
}

const WONT_START_PREFIX: &str = "won't start";

pub fn census(
    gates: &[ExecutionGate],
    released_at: Option<i64>,
    release_override_json: Option<&str>,
    wont_start: Option<&str>,
) -> Option<ExecutionGateCensus> {
    census_with(
        vocabulary(),
        gates,
        released_at,
        release_override_json,
        wont_start,
    )
}

pub fn census_with(
    vocabulary: &GateVocabulary,
    gates: &[ExecutionGate],
    released_at: Option<i64>,
    release_override_json: Option<&str>,
    wont_start: Option<&str>,
) -> Option<ExecutionGateCensus> {
    let release_override = release_override_json.map(parse_release_override);
    if gates.is_empty() && release_override.is_none() && wont_start.is_none() {
        return None;
    }
    let entries: Vec<GateCensusEntry> = gates
        .iter()
        .map(|gate| render_gate(vocabulary, gate))
        .collect();
    let gated_unreleased = !gates.is_empty() && released_at.is_none();
    let wont_start = wont_start
        .filter(|_| released_at.is_none())
        .map(str::to_string);
    let held = gated_unreleased && wont_start.is_none();
    let summary = match &wont_start {
        Some(reason) => format!("{WONT_START_PREFIX}: {reason}"),
        None => summarize(held, &entries, release_override.as_ref()),
    };
    Some(ExecutionGateCensus {
        held,
        wont_start,
        summary,
        gates: entries,
        release_override,
        evaluated_at: None,
    })
}

pub fn wont_start_reason(
    superseded: bool,
    successor_seq: Option<i64>,
    issue: Option<(&str, i64, &'static str)>,
) -> String {
    if let Some((key, number, resolution)) = issue {
        return format!(
            "{}/{number} {resolution}",
            cairn_uri::canonical_project(key)
        );
    }
    match (superseded, successor_seq) {
        (true, Some(seq)) => format!("superseded by exec {seq}"),
        _ => "superseded".to_string(),
    }
}

fn summarize(
    held: bool,
    entries: &[GateCensusEntry],
    release_override: Option<&ReleaseOverride>,
) -> String {
    let waiting: Vec<String> = entries
        .iter()
        .filter(|entry| entry.state != GateEvidenceState::Satisfied)
        .map(|entry| format!("{} ({})", entry.predicate, entry.evidence))
        .collect();
    if held {
        return if waiting.is_empty() {
            "held, every gate met — releases on the next sweep".to_string()
        } else {
            format!("held, waiting on {}", waiting.join("; "))
        };
    }
    match release_override {
        Some(release) if waiting.is_empty() => {
            format!("released early by {} (override)", release.principal)
        }
        Some(release) => format!(
            "released early by {} (override), not waiting on {}",
            release.principal,
            waiting.join("; ")
        ),
        None => "released: every gate met".to_string(),
    }
}

pub fn census_line(seq: Option<i64>, census: &ExecutionGateCensus) -> String {
    match seq {
        Some(seq) => format!("exec {seq} — {}", census.summary),
        _ => census.summary.clone(),
    }
}

fn parse_release_override(json: &str) -> ReleaseOverride {
    let value: Value = serde_json::from_str(json).unwrap_or(Value::Null);
    let principal = value
        .get("principal")
        .map(principal_label)
        .unwrap_or_else(|| "an unrecorded principal".to_string());
    ReleaseOverride {
        principal,
        at: value.get("at").and_then(Value::as_i64),
    }
}

fn principal_label(value: &Value) -> String {
    if let Some(text) = value.as_str() {
        return text.to_string();
    }
    match serde_json::from_value::<PrincipalRef>(value.clone()) {
        Ok(PrincipalRef::Human { subject, .. }) => subject,
        Ok(PrincipalRef::Agent { node, .. }) => node,
        Ok(PrincipalRef::Machine { device_id }) => format!("machine {device_id}"),
        Ok(PrincipalRef::External {
            provider,
            namespace,
            id,
        }) => format!("{provider}:{namespace}/{id}"),
        Err(_) => value.to_string(),
    }
}

fn bound_ids(ids: &[String]) -> Vec<SqlValue> {
    ids.iter().map(|id| SqlValue::Text(id.clone())).collect()
}

const CENSUS_ROW_SQL: &str = concat!(
    "SELECT e.id, e.issue_id, e.seq, e.released_at, e.release_override_json,
            CASE WHEN ",
    cairn_db::gated_unreleased_sql!(),
    " AND NOT (",
    cairn_db::awaiting_release_sql!(),
    ") THEN 1 ELSE 0 END,
            e.lifecycle = 'superseded',
            (SELECT MAX(successor.seq)
               FROM execution_supersessions supersession
               JOIN executions successor INDEXED BY idx_executions_hold_facts
                 ON successor.id = supersession.successor_execution_id
              WHERE supersession.superseded_execution_id = e.id),
            p.key, i.number, i.merged_at, i.closed_at, i.done_at,
            CASE WHEN e.lifecycle = 'withdrawn' THEN
              COALESCE((SELECT json_object('kind', actor_kind, 'ref', actor_ref, 'at', created_at)
                FROM execution_supersessions
                WHERE issue_id = e.issue_id AND superseded_execution_id = e.id AND reason = 'withdrawn'
                ORDER BY created_at DESC, id DESC LIMIT 1), '{}')
            END
       FROM executions e
       LEFT JOIN issues i ON i.id = e.issue_id
       LEFT JOIN projects p ON p.id = i.project_id
      WHERE "
);

struct CensusRow {
    id: String,
    issue_id: Option<String>,
    seq: Option<i64>,
    released_at: Option<i64>,
    release_override_json: Option<String>,
    wont_start: Option<String>,
}

pub(super) fn census_rows_sql(filter: &str) -> String {
    format!("{CENSUS_ROW_SQL}{filter} ORDER BY e.issue_id, e.seq, e.id")
}

#[track_caller]
fn census_rows<'a, C: cairn_db::storage::QueryConn + ?Sized>(
    conn: &'a C,
    sql: &'a str,
    bound: Vec<SqlValue>,
) -> impl std::future::Future<Output = DbResult<Vec<CensusRow>>> + Send + 'a {
    let rows = conn.query_rows(sql, bound);
    async move {
        let mut rows = rows.await?;
        let mut out = Vec::new();
        while let Some(row) = rows.next().await? {
            let wont_start = if let Some(withdrawal) = row.opt_text(13)? {
                Some(withdrawal_reason(&withdrawal))
            } else if row.i64(5)? != 0 {
                let key = row.opt_text(8)?;
                let number = row.opt_i64(9)?;
                let resolution = if row.opt_i64(10)?.is_some() {
                    Some("merged")
                } else if row.opt_i64(11)?.is_some() {
                    Some("closed")
                } else if row.opt_i64(12)?.is_some() {
                    Some("done")
                } else {
                    None
                };
                let issue = match (resolution, key.as_deref(), number) {
                    (Some(resolution), Some(key), Some(number)) => Some((key, number, resolution)),
                    _ => None,
                };
                Some(wont_start_reason(row.i64(6)? != 0, row.opt_i64(7)?, issue))
            } else {
                None
            };
            out.push(CensusRow {
                id: row.text(0)?,
                issue_id: row.opt_text(1)?,
                seq: row.opt_i64(2)?,
                released_at: row.opt_i64(3)?,
                release_override_json: row.opt_text(4)?,
                wont_start,
            });
        }
        Ok(out)
    }
}

async fn render_rows(
    conn: &cairn_core_base::storage::TrackedConnection,
    rows: Vec<CensusRow>,
) -> DbResult<Vec<(CensusRow, ExecutionGateCensus)>> {
    let ids: Vec<String> = rows.iter().map(|row| row.id.clone()).collect();
    let mut gates = list_gates_for_executions_conn(conn, &ids).await?;
    Ok(rows
        .into_iter()
        .filter_map(|row| {
            let execution_gates = gates.remove(&row.id).unwrap_or_default();
            census(
                &execution_gates,
                row.released_at,
                row.release_override_json.as_deref(),
                row.wont_start.as_deref(),
            )
            .map(|census| (row, census))
        })
        .collect())
}

pub(super) fn executions_census_sql(n: usize) -> String {
    census_rows_sql(&format!(
        "e.id IN ({})
           AND (e.lifecycle = 'withdrawn' OR e.release_override_json IS NOT NULL
                OR EXISTS (SELECT 1 FROM execution_gates g WHERE g.execution_id = e.id))",
        placeholders(n)
    ))
}

pub async fn census_for_executions_conn(
    conn: &cairn_core_base::storage::TrackedConnection,
    execution_ids: &[String],
) -> DbResult<HashMap<String, ExecutionGateCensus>> {
    let mut out = HashMap::new();
    for chunk in execution_ids.chunks(IN_LIST_CHUNK) {
        let rows = census_rows(conn, &executions_census_sql(chunk.len()), bound_ids(chunk)).await?;
        out.extend(
            render_rows(conn, rows)
                .await?
                .into_iter()
                .map(|(row, census)| (row.id, census)),
        );
    }
    Ok(out)
}

const STANDING_ROW_SQL: &str =
    "SELECT e.id, e.issue_id, e.seq, e.gate_standing, e.gate_reason_json,
            p.key, i.number
       FROM executions e
       JOIN issues i ON i.id = e.issue_id
       LEFT JOIN projects p ON p.id = i.project_id
      WHERE e.gate_standing IS NOT NULL AND ";

fn standing_rows_sql(filter: &str) -> String {
    format!("{STANDING_ROW_SQL}{filter} ORDER BY e.issue_id, e.seq, e.id")
}

fn project_standing_sql() -> String {
    standing_rows_sql("i.project_id = ?1")
}

fn issues_standing_sql(n: usize) -> String {
    standing_rows_sql(&format!("e.issue_id IN ({})", placeholders(n)))
}

fn open_project_standing_sql() -> String {
    standing_rows_sql(concat!(
        "i.project_id = ?1 AND i.status NOT IN (",
        cairn_db::resolved_issue_statuses_sql!(),
        ")"
    ))
}

#[track_caller]
fn standing_rows<'a>(
    conn: &'a cairn_core_base::storage::TrackedConnection,
    sql: &'a str,
    bound: Vec<SqlValue>,
) -> impl std::future::Future<Output = DbResult<Vec<CensusRow>>> + Send + 'a {
    let rows = conn.query(sql, bound);
    async move {
        let mut rows = rows.await?;
        let mut out = Vec::new();
        while let Some(row) = rows.next().await? {
            let wont_start = match row.opt_text(3)?.as_deref() {
                Some(cairn_db::stored_status::executions::WONT_START) => {
                    let reason = GateReason::decode(row.opt_text(4)?.as_deref());
                    let key = row.opt_text(5)?;
                    let number = row.opt_i64(6)?;
                    let issue = key.as_deref().zip(number);
                    Some(stored_wont_start_reason(&reason, issue))
                }
                _ => None,
            };
            out.push(CensusRow {
                id: row.text(0)?,
                issue_id: row.opt_text(1)?,
                seq: row.opt_i64(2)?,
                released_at: None,
                release_override_json: None,
                wont_start,
            });
        }
        Ok(out)
    }
}

fn stored_wont_start_reason(reason: &GateReason, issue: Option<(&str, i64)>) -> String {
    if let Some(withdrawal) = &reason.withdrawn {
        return withdrawn_reason(withdrawal);
    }
    let resolved = reason
        .issue
        .and_then(|resolved| {
            if resolved.merged {
                Some("merged")
            } else if resolved.closed {
                Some("closed")
            } else if resolved.done {
                Some("done")
            } else {
                None
            }
        })
        .zip(issue)
        .map(|(resolution, (key, number))| (key, number, resolution));
    wont_start_reason(
        reason.superseded.is_some(),
        reason
            .superseded
            .and_then(|superseded| superseded.successor_seq),
        resolved,
    )
}

async fn gated_unreleased_rows(
    conn: &cairn_core_base::storage::TrackedConnection,
    rows: Vec<CensusRow>,
) -> DbResult<Vec<(String, HeldExecution)>> {
    Ok(render_rows(conn, rows)
        .await?
        .into_iter()
        .filter_map(|(row, census)| {
            let issue_id = row.issue_id?;
            Some((
                issue_id,
                HeldExecution {
                    execution_id: row.id,
                    seq: row.seq,
                    line: census_line(row.seq, &census),
                    census,
                },
            ))
        })
        .collect())
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct IssueGatedExecutions {
    pub held: Vec<HeldExecution>,
    pub wont_start: Vec<HeldExecution>,
}

impl IssueGatedExecutions {
    fn push(&mut self, execution: HeldExecution) {
        if execution.census.held {
            self.held.push(execution);
        } else {
            self.wont_start.push(execution);
        }
    }
}

fn group(grouped: &mut HashMap<String, IssueGatedExecutions>, gated: Vec<(String, HeldExecution)>) {
    for (issue_id, execution) in gated {
        grouped.entry(issue_id).or_default().push(execution);
    }
}

pub async fn gated_executions_for_issues_conn(
    conn: &cairn_core_base::storage::TrackedConnection,
    issue_ids: &[String],
) -> DbResult<HashMap<String, IssueGatedExecutions>> {
    let mut grouped = HashMap::<String, IssueGatedExecutions>::new();
    for chunk in issue_ids.chunks(IN_LIST_CHUNK) {
        let rows = standing_rows(conn, &issues_standing_sql(chunk.len()), bound_ids(chunk)).await?;
        group(&mut grouped, gated_unreleased_rows(conn, rows).await?);
    }
    Ok(grouped)
}

pub async fn gated_executions_for_project_conn(
    conn: &cairn_core_base::storage::TrackedConnection,
    project_id: &str,
) -> DbResult<HashMap<String, IssueGatedExecutions>> {
    let rows = standing_rows(
        conn,
        &project_standing_sql(),
        vec![SqlValue::Text(project_id.to_string())],
    )
    .await?;
    let mut grouped = HashMap::new();
    group(&mut grouped, gated_unreleased_rows(conn, rows).await?);
    Ok(grouped)
}

#[derive(Debug, Clone)]
pub struct ProjectHeldExecution {
    pub issue_number: i64,
    pub issue_title: String,
    pub execution: HeldExecution,
}

pub async fn held_executions_for_project_conn(
    conn: &cairn_core_base::storage::TrackedConnection,
    project_id: &str,
) -> DbResult<Vec<ProjectHeldExecution>> {
    let rows = standing_rows(
        conn,
        &open_project_standing_sql(),
        vec![SqlValue::Text(project_id.to_string())],
    )
    .await?;
    let held = gated_unreleased_rows(conn, rows).await?;
    if held.is_empty() {
        return Ok(Vec::new());
    }
    let mut issue_ids: Vec<String> = held.iter().map(|(issue_id, _)| issue_id.clone()).collect();
    issue_ids.sort();
    issue_ids.dedup();
    let mut issues = HashMap::<String, (i64, String)>::new();
    for chunk in issue_ids.chunks(IN_LIST_CHUNK) {
        let sql = format!(
            "SELECT id, number, title FROM issues WHERE id IN ({})",
            placeholders(chunk.len())
        );
        let mut rows = conn.query(&sql, bound_ids(chunk)).await?;
        while let Some(row) = rows.next().await? {
            issues.insert(row.text(0)?, (row.i64(1)?, row.text(2)?));
        }
    }
    let mut out: Vec<ProjectHeldExecution> = held
        .into_iter()
        .filter_map(|(issue_id, execution)| {
            let (issue_number, issue_title) = issues.get(&issue_id)?.clone();
            Some(ProjectHeldExecution {
                issue_number,
                issue_title,
                execution,
            })
        })
        .collect();
    out.sort_by_key(|held| (held.issue_number, held.execution.seq));
    Ok(out)
}

#[cfg(any(test, feature = "test-utils"))]
#[doc(hidden)]
pub mod oracle {
    use super::*;

    fn gated_unreleased_rows_sql(filter: &str) -> String {
        census_rows_sql(&format!(
            "{} AND {filter} AND e.issue_id IS NOT NULL AND {}",
            cairn_db::gated_execution_source_sql!(),
            cairn_db::gated_unreleased_sql!()
        ))
    }

    pub(crate) fn issues_gated_sql(n: usize) -> String {
        gated_unreleased_rows_sql(&format!("+e.issue_id IN ({})", placeholders(n)))
    }

    pub async fn gated_executions_for_issues_conn(
        conn: &cairn_core_base::storage::TrackedConnection,
        issue_ids: &[String],
    ) -> DbResult<HashMap<String, IssueGatedExecutions>> {
        let mut grouped = HashMap::<String, IssueGatedExecutions>::new();
        for chunk in issue_ids.chunks(IN_LIST_CHUNK) {
            let rows = census_rows(conn, &issues_gated_sql(chunk.len()), bound_ids(chunk)).await?;
            group(&mut grouped, gated_unreleased_rows(conn, rows).await?);
        }
        Ok(grouped)
    }
}

#[cfg(any(test, feature = "test-utils"))]
pub mod test_support {
    use cairn_workflow::gates::store::{insert_gates_conn, record_outcome_conn};

    use cairn_core_base::storage::LocalDb;

    pub const CHECK_GATE: &str = r#"{"fact":"check_verdict","check":"rust-tests","issue":"cairn://p/cairn/4724","verdict":"passed"}"#;
    pub const LINT_GATE: &str = r#"{"fact":"check_verdict","check":"lint","issue":"cairn://p/cairn/4724","verdict":"passed"}"#;

    pub const HELD_SUMMARY: &str = "held, waiting on check rust-tests passed on cairn://p/cairn/4724 (no verdict yet); check lint passed on cairn://p/cairn/4724 (evidence says no)";

    pub async fn gate_execution(db: &LocalDb, execution_id: &str, gates: &[(&str, Option<&str>)]) {
        let execution_id = execution_id.to_string();
        let gates: Vec<(String, Option<String>)> = gates
            .iter()
            .map(|(predicate, outcome)| (predicate.to_string(), outcome.map(str::to_string)))
            .collect();
        db.write(move |conn| {
            let execution_id = execution_id.clone();
            let gates = gates.clone();
            Box::pin(async move {
                let predicates: Vec<String> = gates.iter().map(|(p, _)| p.clone()).collect();
                let ids = insert_gates_conn(conn, &execution_id, &predicates, 1).await?;
                for (id, (_, outcome)) in ids.iter().zip(&gates) {
                    if let Some(outcome) = outcome {
                        record_outcome_conn(conn, id, outcome, None).await?;
                    }
                }
                let _ = cairn_db::stored_status::executions::set_held(conn, &execution_id, None)
                    .await?;
                Ok(())
            })
        })
        .await
        .unwrap();
    }

    pub async fn hold_execution(db: &LocalDb, execution_id: &str) {
        gate_execution(
            db,
            execution_id,
            &[
                (CHECK_GATE, Some("no_evidence")),
                (LINT_GATE, Some("refuted")),
            ],
        )
        .await;
    }
}

fn withdrawal_reason(record: &str) -> String {
    withdrawn_reason(&serde_json::from_str::<Withdrawal>(record).unwrap_or_default())
}

fn withdrawn_reason(withdrawal: &Withdrawal) -> String {
    let kind = withdrawal.kind.as_deref().unwrap_or("unknown actor");
    let actor = match withdrawal.reference.as_deref() {
        Some(reference) => format!("{kind} {reference}"),
        None => kind.to_string(),
    };
    let at = withdrawal
        .at
        .map(|at| crate::clock::stamp(at).unwrap_or_else(|| at.to_string()))
        .unwrap_or_else(|| "unknown time".into());
    format!("withdrawn by {actor} at {at}; never started")
}

#[cfg(test)]
mod tests {
    use super::test_support::hold_execution;
    use super::*;
    use cairn_core_base::storage::LocalDb;

    async fn issue_with_two_executions() -> LocalDb {
        let db = cairn_core_base::storage::migrated_test_db("gate-census.db").await;
        db.execute_script(
            "INSERT INTO projects(id, workspace_id, name, key, repo_path, created_at, updated_at)
               VALUES('p', 'default', 'P', 'cairn', '/tmp/p', 1, 1);
             INSERT INTO issues(id, project_id, number, title, status, progress, attention, created_at, updated_at)
               VALUES('i', 'p', 7, 'Gated', 'complete', 'complete', 'none', 1, 1);
             INSERT INTO executions(id, recipe_id, issue_id, project_id, status, started_at, seq, lifecycle)
               VALUES('e-done', 'r', 'i', 'p', 'complete', 1, 1, 'superseded');
             INSERT INTO executions(id, recipe_id, issue_id, project_id, status, started_at, seq)
               VALUES('e-held', 'r', 'i', 'p', 'held', 2, 2);",
        )
        .await
        .unwrap();
        hold_execution(&db, "e-held").await;
        db
    }

    #[tokio::test]
    async fn a_held_execution_beside_a_completed_one_is_the_only_one_held() {
        let db = issue_with_two_executions().await;
        let (held, census) = db
            .read(|conn| {
                Box::pin(async move {
                    let held = gated_executions_for_issues_conn(conn, &["i".to_string()]).await?;
                    let census = census_for_executions_conn(
                        conn,
                        &["e-done".to_string(), "e-held".to_string()],
                    )
                    .await?;
                    Ok((held, census))
                })
            })
            .await
            .unwrap();

        let held = &held["i"].held;
        assert_eq!(held.len(), 1);
        assert_eq!(held[0].execution_id, "e-held");
        assert_eq!(held[0].seq, Some(2));
        assert!(
            !census.contains_key("e-done"),
            "an ungated execution has no census"
        );
    }

    async fn query_plan(db: &LocalDb, sql: String, n: usize) -> Vec<String> {
        db.read(move |conn| {
            let sql = format!("EXPLAIN QUERY PLAN {sql}");
            Box::pin(async move {
                let bound = vec![SqlValue::Text("x".into()); n];
                let mut rows = conn.query(&sql, bound).await?;
                let mut plan = Vec::new();
                while let Some(row) = rows.next().await? {
                    plan.push(row.text(3)?);
                }
                Ok(plan)
            })
        })
        .await
        .unwrap()
    }

    #[tokio::test]
    async fn census_statements_never_scan() {
        let db = cairn_core_base::storage::migrated_test_db("gate-census-plan.db").await;
        for (label, sql, bound) in [("executions", executions_census_sql(3), 3)] {
            let plan = query_plan(&db, sql, bound).await;
            for alias in ["e", "successor"] {
                assert!(
                    plan.iter().any(|line| line
                        == &format!(
                            "SEARCH {alias} USING COVERING INDEX idx_executions_hold_facts (id=?)"
                        )),
                    "{label}: {alias} is sought in the hold-facts index: {plan:#?}"
                );
            }
            assert!(
                plan.iter()
                    .any(|line| line.contains("idx_execution_gates_execution")),
                "{label}: the gate probes seek by execution: {plan:#?}"
            );
            assert!(
                !plan.iter().any(|line| line.starts_with("SCAN")
                    && !line
                        .starts_with("SCAN execution_gates AS gated_source USING COVERING INDEX")),
                "{label}: no table in the census is scanned: {plan:#?}"
            );
            assert!(
                !plan
                    .iter()
                    .any(|line| line.contains("sqlite_autoindex_executions_1")),
                "{label}: no execution is read from its row: {plan:#?}"
            );
        }
    }

    #[tokio::test]
    async fn stored_standing_statements_read_only_the_partial_index() {
        let db = cairn_core_base::storage::migrated_test_db("gate-standing-plan.db").await;
        for (label, sql, bound) in [
            ("project", project_standing_sql(), 1),
            ("issues", issues_standing_sql(3), 3),
            ("open project", open_project_standing_sql(), 1),
        ] {
            let plan = query_plan(&db, sql, bound).await;
            assert!(
                plan.iter()
                    .any(|line| line.contains("idx_executions_gate_standing")),
                "{label}: executions come from the standing index: {plan:#?}"
            );
            assert!(
                !plan.iter().any(|line| line.starts_with("SCAN")
                    && !line.contains("idx_executions_gate_standing")),
                "{label}: nothing else is scanned: {plan:#?}"
            );
        }
    }

    #[tokio::test]
    async fn gated_executions_span_chunks() {
        let db = issue_with_two_executions().await;
        let mut ids: Vec<String> = (0..IN_LIST_CHUNK).map(|n| format!("absent-{n}")).collect();
        ids.push("i".to_string());
        let gated = db
            .read(move |conn| {
                let ids = ids.clone();
                Box::pin(async move { gated_executions_for_issues_conn(conn, &ids).await })
            })
            .await
            .unwrap();
        assert_eq!(gated.len(), 1);
        assert_eq!(gated["i"].held[0].execution_id, "e-held");
    }

    async fn listings(
        db: &LocalDb,
    ) -> (IssueGatedExecutions, HashMap<String, ExecutionGateCensus>) {
        db.read(|conn| {
            Box::pin(async move {
                let mut gated =
                    oracle::gated_executions_for_issues_conn(conn, &["i".to_string()]).await?;
                let census = census_for_executions_conn(conn, &["e-held".to_string()]).await?;
                Ok((gated.remove("i").unwrap_or_default(), census))
            })
        })
        .await
        .unwrap()
    }

    #[tokio::test]
    async fn a_superseded_gated_execution_wont_start_and_is_not_held() {
        let db = issue_with_two_executions().await;
        db.execute_script(
            "UPDATE executions SET lifecycle = 'superseded' WHERE id = 'e-held';
             INSERT INTO executions(id, recipe_id, issue_id, project_id, status, started_at, seq)
               VALUES('e-next', 'r', 'i', 'p', 'running', 3, 3);
             INSERT INTO execution_supersessions(id, issue_id, superseded_execution_id,
                 successor_execution_id, reason, actor_kind, created_at)
               VALUES('s', 'i', 'e-held', 'e-next', 'successor_created', 'system', 3);",
        )
        .await
        .unwrap();

        let (gated, census) = listings(&db).await;
        assert!(gated.held.is_empty(), "a superseded row is not waiting");
        assert_eq!(gated.wont_start.len(), 1);
        let census = &census["e-held"];
        assert!(!census.held);
        assert_eq!(census.gates.len(), 2, "its gates are still listed");
    }

    #[tokio::test]
    async fn a_gated_execution_on_a_resolved_issue_wont_start() {
        for (column, resolution) in [("merged_at", "merged"), ("closed_at", "closed")] {
            let db = issue_with_two_executions().await;
            db.execute(
                format!("UPDATE issues SET status = '{resolution}', {column} = 5 WHERE id = 'i'"),
                (),
            )
            .await
            .unwrap();

            let (gated, census) = listings(&db).await;
            assert!(gated.held.is_empty(), "{resolution}: not waiting");
            assert!(!census["e-held"].held);
        }
    }

    #[tokio::test]
    async fn a_pending_gated_execution_is_still_waiting() {
        let db = issue_with_two_executions().await;
        db.execute(
            "UPDATE executions SET lifecycle = 'pending' WHERE id = 'e-held'",
            (),
        )
        .await
        .unwrap();

        let (gated, census) = listings(&db).await;
        assert!(gated.wont_start.is_empty());
        assert_eq!(gated.held.len(), 1);
        assert!(census["e-held"].held);
        assert_eq!(census["e-held"].wont_start, None);
    }

    #[tokio::test]
    async fn the_census_and_the_sweep_agree_on_what_is_waiting() {
        let db = issue_with_two_executions().await;
        let releasable = || async {
            db.read(|conn| {
                Box::pin(async move {
                    cairn_workflow::gates::store::list_held_executions_conn(conn).await
                })
            })
            .await
            .unwrap()
            .into_iter()
            .map(|held| held.execution_id)
            .collect::<Vec<_>>()
        };
        assert_eq!(releasable().await, vec!["e-held".to_string()]);
        assert_eq!(listings(&db).await.0.held.len(), 1);

        db.execute(
            "UPDATE executions SET lifecycle = 'superseded' WHERE id = 'e-held'",
            (),
        )
        .await
        .unwrap();
        assert!(releasable().await.is_empty());
        let (gated, _) = listings(&db).await;
        assert!(gated.held.is_empty());
    }

    #[tokio::test]
    async fn a_released_execution_is_no_longer_held() {
        let db = issue_with_two_executions().await;
        db.execute(
            "UPDATE executions SET released_at = 9, release_override_json = '{\"principal\":\"operator\",\"at\":9}' WHERE id = 'e-held'",
            (),
        )
        .await
        .unwrap();
        let (held, census) = db
            .read(|conn| {
                Box::pin(async move {
                    Ok((
                        oracle::gated_executions_for_issues_conn(conn, &["i".to_string()]).await?,
                        census_for_executions_conn(conn, &["e-held".to_string()]).await?,
                    ))
                })
            })
            .await
            .unwrap();
        assert!(held.is_empty());
        assert!(!census["e-held"].held);
        assert!(census["e-held"]
            .summary
            .starts_with("released early by operator (override)"));
    }

    fn gate(predicate: &str) -> ExecutionGate {
        ExecutionGate {
            id: "g".into(),
            execution_id: "e".into(),
            seq: 0,
            predicate_json: predicate.into(),
            satisfied_at: None,
            last_outcome: None,
            last_reading: None,
            last_reading_at: None,
            query_error: None,
            query_checked_at: None,
            query_error_since: None,
            foreclosed_at: None,
            foreclosed_reason: None,
            created_at: 1,
        }
    }

    #[test]
    fn query_census_keeps_a_good_reading_visible_when_the_query_errors() {
        let mut query = gate(
            r#"{"fact":"query","sql":"SELECT remaining FROM drain","comparison":"=","threshold":0}"#,
        );
        query.last_outcome = Some("errored".into());
        query.last_reading = Some(42.0);
        query.last_reading_at = Some(1);
        query.query_error = Some("no such column: remaining".into());
        query.query_checked_at = Some(2);
        let census = census(&[query], None, None, None).expect("gate census");
        assert!(census.held);
        let entry = &census.gates[0];
        assert_eq!(entry.state, GateEvidenceState::Errored);
        assert!(entry.predicate.contains("wants = 0"), "{entry:?}");
        assert!(
            entry.evidence.contains("no such column: remaining"),
            "{entry:?}"
        );
        assert!(
            entry
                .evidence
                .contains("last reading: 42 at 1970-01-01T00:00:01"),
            "{entry:?}"
        );
    }

    const CHECK: &str = r#"{"fact":"check_verdict","check":"rust-tests","issue":"cairn://p/cairn/4724","verdict":"passed"}"#;
    const MERGED: &str =
        r#"{"fact":"issue_resolution","issue":"cairn://p/cairn/4724","resolution":"merged"}"#;

    #[test]
    fn each_evidence_state_has_its_own_phrase() {
        let no_evidence = ExecutionGate {
            last_outcome: Some("no_evidence".into()),
            ..gate(CHECK)
        };
        let refuted = ExecutionGate {
            last_outcome: Some("refuted".into()),
            ..gate(CHECK)
        };
        let foreclosed = ExecutionGate {
            last_outcome: Some("refuted".into()),
            foreclosed_at: Some(5),
            foreclosed_reason: Some("cairn/4724 closed without merging".into()),
            ..gate(MERGED)
        };
        let satisfied = ExecutionGate {
            satisfied_at: Some(5),
            last_outcome: Some("refuted".into()),
            ..gate(MERGED)
        };
        let rendered: Vec<(GateEvidenceState, String)> =
            [&no_evidence, &refuted, &foreclosed, &satisfied]
                .into_iter()
                .map(|gate| {
                    let entry = render_gate(vocabulary(), gate);
                    (entry.state, entry.evidence)
                })
                .collect();
        assert_eq!(
            rendered,
            vec![
                (GateEvidenceState::NoEvidence, "no verdict yet".to_string()),
                (GateEvidenceState::Refuted, "evidence says no".to_string()),
                (
                    GateEvidenceState::Foreclosed,
                    "can never be satisfied: cairn/4724 closed without merging".to_string()
                ),
                (GateEvidenceState::Satisfied, "satisfied".to_string()),
            ],
            "foreclosure outranks the last resolution; a latched gate stays met"
        );
    }

    #[test]
    fn a_manual_release_renders_as_an_override_with_its_principal() {
        let census = census(
            &[gate(CHECK)],
            Some(10),
            Some(r#"{"principal":{"kind":"agent","node":"cairn://p/cairn/4735/1/coordinator"},"at":10}"#),
            Some("superseded"),
        )
        .unwrap();
        assert_eq!(census.wont_start, None);
        assert!(!census.held);
        assert_eq!(
            census.release_override,
            Some(ReleaseOverride {
                principal: "cairn://p/cairn/4735/1/coordinator".into(),
                at: Some(10),
            })
        );
        assert_eq!(
            census.summary,
            "released early by cairn://p/cairn/4735/1/coordinator (override), not waiting on check rust-tests passed on cairn://p/cairn/4724 (no verdict yet)"
        );
    }

    #[test]
    fn an_unparseable_predicate_still_renders() {
        let entry = render_gate(vocabulary(), &gate("not json"));
        assert_eq!(entry.predicate, "not json");
    }
}
