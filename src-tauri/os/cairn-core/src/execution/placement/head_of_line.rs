use std::collections::{BTreeSet, HashMap};
use std::sync::Arc;

use cairn_db::sql::{placeholders, IN_LIST_CHUNK};
use cairn_db::turso::Value;
use serde::{Deserialize, Serialize};

use crate::execution::main_incidents_store::OPEN_INCIDENT_ISSUE_SQL;
use crate::execution::queue::{ExecutionFact, StoredRow};
use cairn_core_base::storage::{DbResult, LocalDb, RowExt, TrackedConnection};

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum BreakClass {
    CompileBreak,
    NoVerdict,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum FixLink {
    IncidentIssue,
    Stamped,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum HeadOfLine {
    MainBreakFix {
        incident: String,
        class: BreakClass,
        lane: String,
        link: FixLink,
    },
    QueueFix {
        entry_id: String,
        fix_round: i64,
    },
}

impl HeadOfLine {
    pub fn phrase(&self) -> String {
        match self {
            Self::MainBreakFix {
                incident,
                class,
                lane,
                ..
            } => {
                let what = match class {
                    BreakClass::CompileBreak => "compile break",
                    BreakClass::NoVerdict => "no-verdict",
                };
                format!("fixes main {what} {incident} ({lane})")
            }
            Self::QueueFix { fix_round, .. } => format!(
                "queue-fix repair, round {}, of an ejected merge-queue head",
                fix_round + 1
            ),
        }
    }

    pub fn encode(head: Option<&Self>) -> String {
        head.map(|head| serde_json::to_string(head).expect("head of line serializes"))
            .unwrap_or_default()
    }

    pub fn decode(text: &str) -> Option<Self> {
        (!text.is_empty())
            .then(|| serde_json::from_str(text).ok())
            .flatten()
    }

    fn precedence(&self) -> (u8, u8, i64, String) {
        match self {
            Self::QueueFix { entry_id, .. } => (0, 0, 0, entry_id.clone()),
            Self::MainBreakFix {
                incident,
                class,
                lane,
                ..
            } => {
                let number = incident
                    .rsplit('/')
                    .next()
                    .and_then(|n| n.parse().ok())
                    .unwrap_or(i64::MAX);
                let class = match class {
                    BreakClass::CompileBreak => 0,
                    BreakClass::NoVerdict => 1,
                };
                (1, class, number, lane.clone())
            }
        }
    }

    fn first(reasons: impl IntoIterator<Item = Self>) -> Option<Self> {
        reasons.into_iter().min_by_key(Self::precedence)
    }
}

const BREAK_COLUMNS: &str = "p.key, i.number, m.class, m.identity,
       EXISTS (SELECT 1 FROM main_incident_evidence e
                 JOIN check_result_observations o ON o.id = e.observation_id
                WHERE e.project_id = m.project_id AND e.fingerprint = m.fingerprint
                  AND e.generation = m.generation
                  AND o.compile_diagnostic_json IS NOT NULL)";

fn break_filter() -> String {
    format!("m.class IN ('no-verdict', 'lane-failure') AND {OPEN_INCIDENT_ISSUE_SQL}")
}

// WHY: Unary plus prevents Turso from choosing project-wide seeks over issue-key seeks without statistics.
pub fn incident_issue_sql(n: usize) -> String {
    format!(
        "SELECT m.issue_id, {BREAK_COLUMNS}
           FROM main_incidents m
           JOIN issues i ON i.id = m.issue_id AND +i.project_id = m.project_id
           JOIN projects p ON p.id = i.project_id
          WHERE m.issue_id IN ({}) AND {}",
        placeholders(n),
        break_filter()
    )
}

pub fn stamped_sql(n: usize) -> String {
    format!(
        "SELECT f.fix_issue_id, {BREAK_COLUMNS}
           FROM main_incident_fixes f
           JOIN main_incidents m ON m.issue_id = f.incident_issue_id
           JOIN issues i ON i.id = m.issue_id AND +i.project_id = m.project_id
           JOIN projects p ON p.id = i.project_id
          WHERE f.fix_issue_id IN ({}) AND f.cleared_at IS NULL
            AND +m.project_id = f.project_id AND {}",
        placeholders(n),
        break_filter()
    )
}

pub fn queue_fix_sql(n: usize) -> String {
    format!(
        "SELECT f.execution_id, q.id, q.fix_round FROM merge_queue_entries q
           JOIN merge_queue_fixes f ON f.entry_id = q.id AND f.state = 'open'
          WHERE q.issue_id IN ({}) AND q.state = 'ejected' AND f.deadline_ms > ?
            AND NOT EXISTS (SELECT 1 FROM merge_queue_incidents i
                             WHERE i.id = q.incident_ref AND i.state = 'escalated')
            AND NOT EXISTS (SELECT 1 FROM merge_queue_entries n
                             WHERE n.issue_id = q.issue_id AND +n.project_id = q.project_id
                               AND (n.checked_in_at_ms > q.checked_in_at_ms
                                    OR (n.checked_in_at_ms = q.checked_in_at_ms AND n.id > q.id)))",
        placeholders(n)
    )
}

fn text_values(values: &[String]) -> Vec<Value> {
    values.iter().map(|v| Value::Text(v.clone())).collect()
}

fn eligible(class: &str, compile: bool) -> Option<BreakClass> {
    match (class, compile) {
        ("no-verdict", true) | ("lane-failure", true) => Some(BreakClass::CompileBreak),
        ("no-verdict", false) => Some(BreakClass::NoVerdict),
        _ => None,
    }
}

pub async fn main_break_conn(
    conn: &TrackedConnection,
    issue_ids: &[String],
) -> DbResult<HashMap<String, Vec<HeadOfLine>>> {
    let mut out: HashMap<String, Vec<HeadOfLine>> = HashMap::new();
    for (sql, link) in [
        (
            incident_issue_sql as fn(usize) -> String,
            FixLink::IncidentIssue,
        ),
        (stamped_sql, FixLink::Stamped),
    ] {
        for chunk in issue_ids.chunks(IN_LIST_CHUNK) {
            let mut rows = conn.query(&sql(chunk.len()), text_values(chunk)).await?;
            while let Some(row) = rows.next().await? {
                let Some(class) = eligible(&row.text(3)?, row.i64(5)? != 0) else {
                    continue;
                };
                let key = cairn_uri::canonical_project(&row.text(1)?);
                out.entry(row.text(0)?)
                    .or_default()
                    .push(HeadOfLine::MainBreakFix {
                        incident: format!("{key}/{}", row.i64(2)?),
                        class,
                        lane: row.text(4)?,
                        link,
                    });
            }
        }
    }
    Ok(out)
}

pub async fn queue_fix_conn(
    conn: &TrackedConnection,
    issue_ids: &[String],
    now_ms: i64,
) -> DbResult<HashMap<String, HeadOfLine>> {
    let mut out = HashMap::new();
    for chunk in issue_ids.chunks(IN_LIST_CHUNK) {
        let mut values = text_values(chunk);
        values.push(Value::Integer(now_ms));
        let mut rows = conn.query(&queue_fix_sql(chunk.len()), values).await?;
        while let Some(row) = rows.next().await? {
            out.insert(
                row.text(0)?,
                HeadOfLine::QueueFix {
                    entry_id: row.text(1)?,
                    fix_round: row.i64(2)?,
                },
            );
        }
    }
    Ok(out)
}

#[derive(Debug, Default)]
pub struct Facts {
    pub by_issue: HashMap<String, Vec<HeadOfLine>>,
    pub by_execution: HashMap<String, HeadOfLine>,
}

impl Facts {
    pub fn for_entry(&self, issue_id: &str, execution_id: &str) -> Option<HeadOfLine> {
        let reasons = self
            .by_issue
            .get(issue_id)
            .into_iter()
            .flatten()
            .cloned()
            .chain(self.by_execution.get(execution_id).cloned());
        HeadOfLine::first(reasons)
    }
}

pub async fn issues_conn(
    conn: &TrackedConnection,
    issue_ids: &[String],
    now_ms: i64,
) -> DbResult<Facts> {
    Ok(Facts {
        by_issue: main_break_conn(conn, issue_ids).await?,
        by_execution: queue_fix_conn(conn, issue_ids, now_ms).await?,
    })
}

pub async fn read(
    dbs: &[Arc<LocalDb>],
    rows: &[StoredRow],
    facts: &HashMap<String, ExecutionFact>,
    located: &HashMap<String, (Arc<LocalDb>, Option<String>)>,
) -> Result<HashMap<String, HeadOfLine>, String> {
    let mut out = HashMap::new();
    for db in dbs {
        let here: Vec<&StoredRow> = rows
            .iter()
            .filter(|row| facts.contains_key(&row.execution_id))
            .filter(|row| {
                located
                    .get(&row.execution_id)
                    .is_some_and(|(owner, _)| Arc::ptr_eq(owner, db))
            })
            .collect();
        let issues: Vec<String> = here
            .iter()
            .map(|row| row.issue_id.clone())
            .collect::<BTreeSet<_>>()
            .into_iter()
            .collect();
        if issues.is_empty() {
            continue;
        }
        let now_ms = chrono::Utc::now().timestamp_millis();
        let found = db
            .read(move |conn| {
                let issues = issues.clone();
                Box::pin(async move { issues_conn(conn, &issues, now_ms).await })
            })
            .await
            .map_err(|error| {
                format!("failed to read the run queue's head-of-line facts: {error}")
            })?;
        for row in here {
            if let Some(head) = found.for_entry(&row.issue_id, &row.execution_id) {
                out.insert(row.execution_id.clone(), head);
            }
        }
    }
    Ok(out)
}

#[cfg(test)]
#[path = "head_of_line_tests.rs"]
mod tests;
