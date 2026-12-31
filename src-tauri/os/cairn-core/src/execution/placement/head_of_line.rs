use std::collections::{BTreeSet, HashMap};
use std::sync::Arc;

use cairn_db::sql::{placeholders, IN_LIST_CHUNK};
use cairn_db::turso::Value;
use serde::{Deserialize, Serialize};

use super::projection::HeadRank;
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
    BatchRemediation {
        batch: String,
    },
}

impl HeadOfLine {
    pub fn rank(head: Option<&Self>) -> HeadRank {
        match head {
            None => HeadRank::None,
            Some(Self::BatchRemediation { .. }) => HeadRank::BatchRemediation,
            Some(Self::MainBreakFix { .. }) => HeadRank::MainBreakFix,
        }
    }

    pub fn phrase(&self) -> String {
        match self {
            Self::BatchRemediation { batch } => format!("repairs merge batch {batch}"),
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

    fn precedence(&self) -> (u8, i64, String) {
        match self {
            Self::MainBreakFix {
                incident,
                class,
                lane,
                ..
            } => {
                let number = issue_number(incident);
                let class = match class {
                    BreakClass::CompileBreak => 0,
                    BreakClass::NoVerdict => 1,
                };
                (class, number, lane.clone())
            }
            Self::BatchRemediation { batch } => (2, issue_number(batch), String::new()),
        }
    }

    #[doc(hidden)]
    pub fn first(reasons: impl IntoIterator<Item = Self>) -> Option<Self> {
        reasons.into_iter().min_by_key(Self::precedence)
    }
}

fn issue_number(label: &str) -> i64 {
    label
        .rsplit('/')
        .next()
        .and_then(|n| n.parse().ok())
        .unwrap_or(i64::MAX)
}

pub fn batch_issues_sql(list: &str) -> String {
    format!(
        "SELECT i.id, p.key, i.number FROM issues i JOIN projects p ON p.id = i.project_id
          WHERE i.id IN ({list})
            AND EXISTS (SELECT 1 FROM batch_merge_members m
                         WHERE m.batch_issue_id = i.id AND m.batch_issue_id IS NOT NULL)"
    )
}

async fn batch_issues_conn(
    conn: &TrackedConnection,
    issue_ids: &[String],
) -> DbResult<HashMap<String, String>> {
    let mut batches = HashMap::new();
    cairn_db::sql::each_listed_row(conn, issue_ids, batch_issues_sql, |row| {
        let key = cairn_uri::canonical_project(&row.text(1)?);
        batches.insert(row.text(0)?, format!("{key}/{}", row.i64(2)?));
        Ok(())
    })
    .await?;
    Ok(batches)
}

fn remediations(
    rows: &[&StoredRow],
    facts: &HashMap<String, ExecutionFact>,
    batches: &HashMap<String, String>,
) -> HashMap<String, HeadOfLine> {
    let mut leads: HashMap<&str, &StoredRow> = HashMap::new();
    let standing = |row: &StoredRow| {
        let leading = HeadOfLine::rank(row.head_of_line.as_ref()) == HeadRank::BatchRemediation;
        (row.seat_place <= 0, !leading, row.rank)
    };
    for row in rows
        .iter()
        .filter(|row| !row.parked && batches.contains_key(&row.issue_id))
    {
        let Some(fact) = facts.get(&row.execution_id) else {
            continue;
        };
        let lead = leads.entry(fact.project_id.as_str()).or_insert(row);
        if standing(row) < standing(lead) {
            *lead = row;
        }
    }
    leads
        .into_values()
        .map(|row| {
            let batch = batches[&row.issue_id].clone();
            (
                row.execution_id.clone(),
                HeadOfLine::BatchRemediation { batch },
            )
        })
        .collect()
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

#[doc(hidden)]
pub fn text_values(values: &[String]) -> Vec<Value> {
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
        let (found, batches) = db
            .read(move |conn| {
                let issues = issues.clone();
                Box::pin(async move {
                    Ok((
                        main_break_conn(conn, &issues).await?,
                        batch_issues_conn(conn, &issues).await?,
                    ))
                })
            })
            .await
            .map_err(|error| {
                format!("failed to read the run queue's head-of-line facts: {error}")
            })?;
        let heads: HashMap<_, _> = found
            .into_iter()
            .filter_map(|(issue_id, reasons)| {
                HeadOfLine::first(reasons).map(|head| (issue_id, head))
            })
            .collect();
        let mut remediating = remediations(&here, facts, &batches);
        for row in here {
            let reasons = heads
                .get(&row.issue_id)
                .cloned()
                .into_iter()
                .chain(remediating.remove(&row.execution_id));
            if let Some(head) = HeadOfLine::first(reasons) {
                out.insert(row.execution_id.clone(), head);
            }
        }
    }
    Ok(out)
}
