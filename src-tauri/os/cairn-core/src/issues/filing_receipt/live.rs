//! The receipt a filing gets: the lookup behind it, bounded so a filing's reply
//! never waits on search for more than [`WAIT`].
//!
//! The issue already exists when this runs; nothing here can refuse, delay or
//! undo the filing or its start. The index call is synchronous, so it runs on a
//! blocking worker that holds one of [`WORKERS`] permits until it exits, even
//! when the reply has stopped waiting for it; with every permit held the
//! receipt says it did not look rather than queue. Each lookup is recorded in
//! `issue_filing_lookups` by a write the reply never waits on.

use std::collections::HashMap;
use std::sync::{Arc, LazyLock};
use std::time::Duration;

use cairn_db::turso::params;
use serde::Serialize;
use tokio::sync::Semaphore;
use tokio::time::Instant;

use super::{query_text, select, DEPTH, FORM, GATE};
use crate::orchestrator::Orchestrator;
use crate::search::resource::issue_matches;
use cairn_core_base::storage::{LocalDb, RowExt};

/// The most a filing's reply waits for its receipt, from the first filing of
/// one write call: a batch of filings shares the one wait.
pub const WAIT: Duration = Duration::from_millis(500);

/// Lookups that may run at once.
const WORKERS: usize = 4;

static WORKER_PERMITS: LazyLock<Arc<Semaphore>> =
    LazyLock::new(|| Arc::new(Semaphore::new(WORKERS)));

/// The deadline of a receipt: its write batch's shared one
/// ([`crate::execution::placement::filing::receipt_deadline`]), or its own
/// outside a batch.
fn batch_deadline() -> Instant {
    crate::execution::placement::filing::receipt_deadline(WAIT)
}

/// An earlier issue a receipt names.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct Candidate {
    #[serde(skip)]
    pub issue_id: String,
    pub uri: String,
    pub number: i64,
    pub title: String,
    pub status: String,
}

/// Why a receipt has no answer.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Unavailable {
    Failed,
    Timeout,
    Saturated,
}

impl Unavailable {
    pub fn name(self) -> &'static str {
        match self {
            Unavailable::Failed => "failed",
            Unavailable::Timeout => "timeout",
            Unavailable::Saturated => "saturated",
        }
    }
}

/// What a filing is told about earlier issues.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Receipt {
    Shown(Vec<Candidate>),
    Empty,
    Unavailable(Unavailable),
}

impl Receipt {
    pub fn outcome(&self) -> &'static str {
        match self {
            Receipt::Shown(_) => "shown",
            Receipt::Empty => "empty",
            Receipt::Unavailable(_) => "unavailable",
        }
    }

    /// The receipt as a reply carries it: `{outcome, candidates}`.
    pub fn data(&self) -> serde_json::Value {
        let candidates = match self {
            Receipt::Shown(candidates) => candidates.as_slice(),
            _ => &[],
        };
        serde_json::json!({ "outcome": self.outcome(), "candidates": candidates })
    }

    /// The receipt's text: nothing when nothing cleared the gate.
    pub fn fragment(&self) -> Option<String> {
        match self {
            Receipt::Empty => None,
            Receipt::Unavailable(_) => {
                Some("Possible earlier issues were not looked up.".to_string())
            }
            Receipt::Shown(candidates) => {
                let mut text = String::from(
                    "Possible earlier issues (they look like the same work or work this builds \
                     on: link one, or close this issue as its duplicate with `duplicate_of`):",
                );
                for candidate in candidates {
                    text.push_str(&format!(
                        "\n- [{}]({}) {} ({})",
                        candidate.uri,
                        candidate.uri,
                        markdown_inline(&candidate.title),
                        candidate.status
                    ));
                }
                Some(text)
            }
        }
    }
}

/// An authored title as one line of inert Markdown.
fn markdown_inline(text: &str) -> String {
    let mut out = String::with_capacity(text.len());
    for ch in text.chars() {
        match ch {
            '\n' | '\r' => out.push(' '),
            '\\' | '`' | '*' | '_' | '[' | ']' | '<' | '>' | '#' | '|' | '!' => {
                out.push('\\');
                out.push(ch);
            }
            _ => out.push(ch),
        }
    }
    out
}

/// The receipt of the just-filed issue `issue_id` of `project_key`, answered
/// within its write batch's wait, and recorded. `related` names issues the
/// filing is structurally tied to (a successor's source), which are left out
/// of the search itself, as the issue and its parent are.
pub async fn look_up(
    orch: &Orchestrator,
    project_key: &str,
    issue_id: &str,
    related: &[String],
) -> Receipt {
    look_up_until(orch, project_key, issue_id, related, batch_deadline()).await
}

async fn look_up_until(
    orch: &Orchestrator,
    project_key: &str,
    issue_id: &str,
    related: &[String],
    deadline: Instant,
) -> Receipt {
    let started = std::time::Instant::now();
    let db = orch.db.for_project(project_key).await;
    let receipt =
        match tokio::time::timeout_at(deadline, find(orch, &db, project_key, issue_id, related))
            .await
        {
            Ok(Ok(receipt)) => receipt,
            Ok(Err(unavailable)) => Receipt::Unavailable(unavailable),
            Err(_) => Receipt::Unavailable(Unavailable::Timeout),
        };
    record(
        db,
        issue_id.to_string(),
        receipt.clone(),
        started.elapsed().as_millis() as i64,
        orch.services.clock.now(),
    );
    receipt
}

struct Filing {
    project_id: String,
    title: String,
    description: String,
    created_at: i64,
    number: i64,
    parent_issue_id: Option<String>,
    /// The gates of the issue's executions, as authored: an issue a filing is
    /// held on is cited here, so it is related on purpose.
    gates: String,
}

async fn find(
    orch: &Orchestrator,
    db: &LocalDb,
    project_key: &str,
    issue_id: &str,
    related: &[String],
) -> Result<Receipt, Unavailable> {
    let filing = db
        .query_opt(
            "SELECT i.project_id, i.title, COALESCE(i.description, ''), i.created_at,
                    i.number, i.parent_issue_id,
                    COALESCE((SELECT group_concat(g.predicate_json, ' ')
                                FROM execution_gates g
                                JOIN executions e ON e.id = g.execution_id
                               WHERE e.issue_id = i.id), '')
               FROM issues i WHERE i.id = ?1",
            params![issue_id],
            |row| {
                Ok(Filing {
                    project_id: row.text(0)?,
                    title: row.text(1)?,
                    description: row.text(2)?,
                    created_at: row.i64(3)?,
                    number: row.i64(4)?,
                    parent_issue_id: row.opt_text(5)?,
                    gates: row.text(6)?,
                })
            },
        )
        .await
        .map_err(|error| failed("read the filing", error))?
        .ok_or(Unavailable::Failed)?;
    // Times are whole seconds, so the index bound keeps the filing's own
    // second; issues of that second filed after it are left out by id.
    let same_second_later: Vec<String> = db
        .query_all(
            "SELECT id FROM issues
              WHERE project_id = ?1 AND created_at = ?2 AND number > ?3",
            params![filing.project_id.as_str(), filing.created_at, filing.number],
            |row| row.text(0),
        )
        .await
        .map_err(|error| failed("read the same second's filings", error))?;
    let permit = WORKER_PERMITS
        .clone()
        .try_acquire_owned()
        .map_err(|_| Unavailable::Saturated)?;
    let index = orch.db.search_index();
    let query = query_text(FORM, &filing.title, Some(&filing.description));
    let projects = vec![filing.project_id.clone()];
    let until = Some(filing.created_at);
    let exclude: Vec<String> = std::iter::once(issue_id.to_string())
        .chain(filing.parent_issue_id.iter().cloned())
        .chain(related.iter().cloned())
        .chain(same_second_later)
        .map(|id| format!("issue:{id}"))
        .collect();
    let found = tokio::task::spawn_blocking(move || {
        let _permit = permit;
        issue_matches(&index, &query, &projects, until, exclude, DEPTH)
    })
    .await
    .map_err(|error| failed("run the lookup", error))?
    .map_err(|error| failed("search", error))?;
    if found.matches.is_empty() {
        return Ok(Receipt::Empty);
    }
    let ids: Vec<&str> = found
        .matches
        .iter()
        .map(|found| found.issue_id.as_str())
        .collect();
    let ids = serde_json::to_string(&ids).map_err(|error| failed("name the matches", error))?;
    let issues: HashMap<String, (i64, String, String)> = db
        .query_all(
            "SELECT id, number, title, status FROM issues
              WHERE project_id = ?1 AND id IN (SELECT value FROM json_each(?2))",
            params![filing.project_id.as_str(), ids],
            |row| Ok((row.text(0)?, (row.i64(1)?, row.text(2)?, row.text(3)?))),
        )
        .await
        .map_err(|error| failed("read the matches", error))?
        .into_iter()
        .collect();
    let filing_text = format!("{}\n{}\n{}", filing.title, filing.description, filing.gates);
    let picked = select(
        &found,
        |id| issues.get(id).map(|(number, _, _)| *number),
        &filing_text,
        project_key,
        GATE,
    );
    if picked.is_empty() {
        return Ok(Receipt::Empty);
    }
    Ok(Receipt::Shown(
        picked
            .into_iter()
            .filter_map(|(id, number)| {
                let (_, title, status) = issues.get(&id)?;
                Some(Candidate {
                    uri: format!("cairn://p/{project_key}/{number}"),
                    number,
                    title: title.clone(),
                    status: status.clone(),
                    issue_id: id,
                })
            })
            .collect(),
    ))
}

fn failed(what: &str, error: impl std::fmt::Display) -> Unavailable {
    tracing::warn!("filing receipt could not {what}: {error}");
    Unavailable::Failed
}

/// The gate's name as `issue_filing_lookups.gate` records it.
pub fn gate_name() -> String {
    format!(
        "r{}_k{}_s{}_t{}",
        GATE.rarity,
        GATE.min_held,
        GATE.min_share,
        GATE.max_tied
            .map_or("none".to_string(), |tied| tied.to_string())
    )
}

/// Record a lookup without the reply waiting on it.
fn record(db: Arc<LocalDb>, issue_id: String, receipt: Receipt, elapsed_ms: i64, now: i64) {
    cairn_common::task::spawn(async move {
        if let Err(error) = write_record(&db, &issue_id, &receipt, elapsed_ms, now).await {
            tracing::warn!("filing receipt for {issue_id} was not recorded: {error}");
        }
    });
}

pub(crate) async fn write_record(
    db: &LocalDb,
    issue_id: &str,
    receipt: &Receipt,
    elapsed_ms: i64,
    now: i64,
) -> cairn_core_base::storage::DbResult<()> {
    let issue_id = issue_id.to_string();
    let receipt = receipt.clone();
    let gate = gate_name();
    db.write(move |conn| {
        let (issue_id, receipt, gate) = (issue_id.clone(), receipt.clone(), gate.clone());
        Box::pin(async move {
            let detail = match &receipt {
                Receipt::Unavailable(why) => Some(why.name()),
                _ => None,
            };
            conn.execute(
                "INSERT OR REPLACE INTO issue_filing_lookups
                     (issue_id, outcome, detail, gate, elapsed_ms, replied_at)
                 VALUES (?1, ?2, ?3, ?4, ?5, ?6)",
                params![
                    issue_id.as_str(),
                    receipt.outcome(),
                    detail,
                    gate.as_str(),
                    elapsed_ms,
                    now
                ],
            )
            .await?;
            if let Receipt::Shown(candidates) = &receipt {
                for (rank, candidate) in candidates.iter().enumerate() {
                    conn.execute(
                        "INSERT INTO issue_filing_candidates (issue_id, rank, candidate_issue_id)
                         VALUES (?1, ?2, ?3)",
                        params![
                            issue_id.as_str(),
                            rank as i64 + 1,
                            candidate.issue_id.as_str()
                        ],
                    )
                    .await?;
                }
            }
            Ok(())
        })
    })
    .await
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_receipt_renders_titles_inert_and_says_nothing_when_empty() {
        let shown = Receipt::Shown(vec![Candidate {
            issue_id: "i".into(),
            uri: "cairn://p/cairn/12".into(),
            number: 12,
            title: "Fix [the] *thing*\nnow".into(),
            status: "backlog".into(),
        }]);
        let text = shown.fragment().unwrap();
        assert!(text.starts_with("Possible earlier issues"), "{text}");
        assert!(
            text.ends_with("- [cairn://p/cairn/12](cairn://p/cairn/12) Fix \\[the\\] \\*thing\\* now (backlog)"),
            "{text}"
        );
        assert_eq!(shown.data()["candidates"][0]["number"], 12);
        assert!(shown.data()["candidates"][0].get("issueId").is_none());
        assert_eq!(Receipt::Empty.fragment(), None);
        assert_eq!(
            Receipt::Unavailable(Unavailable::Timeout)
                .fragment()
                .as_deref(),
            Some("Possible earlier issues were not looked up.")
        );
    }

    async fn orch_with_filings() -> Orchestrator {
        use crate::orchestrator::OrchestratorBuilder;
        use cairn_core_base::db::DbState;
        use cairn_core_base::services::testing::TestServicesBuilder;
        use cairn_core_base::storage::SearchIndex;
        let db = cairn_core_base::storage::migrated_test_db("filing-receipt-live.db").await;
        db.execute_script(
            "INSERT INTO workspaces(id, name, created_at, updated_at) VALUES('w', 'W', 1, 1);
             INSERT INTO projects(id, workspace_id, name, key, repo_path, created_at, updated_at)
              VALUES('p', 'w', 'P', 'prj', '/tmp/p', 1, 1);
             INSERT INTO issues(id, project_id, number, title, status, progress, attention, created_at, updated_at)
              VALUES('a', 'p', 1, 'First filing', 'backlog', 'backlog', 'none', 5, 5),
                    ('b', 'p', 2, 'Second filing', 'backlog', 'backlog', 'none', 5, 5),
                    ('c', 'p', 3, 'Third filing', 'backlog', 'backlog', 'none', 5, 5);",
        )
        .await
        .unwrap();
        let search =
            Arc::new(SearchIndex::open_or_create(tempfile::tempdir().unwrap().keep()).unwrap());
        OrchestratorBuilder::new(
            Arc::new(DbState::new(Arc::new(db), search)),
            Arc::new(TestServicesBuilder::new().build()),
            tempfile::tempdir().unwrap().keep(),
            crate::surface_testing::surface_ports(),
        )
        .build()
    }

    async fn recorded(orch: &Orchestrator, issue_id: &str) -> Option<(String, Option<String>)> {
        for _ in 0..100 {
            let row = orch
                .db
                .local
                .query_opt(
                    "SELECT outcome, detail FROM issue_filing_lookups WHERE issue_id = ?1",
                    params![issue_id],
                    |row| Ok((row.text(0)?, row.opt_text(1)?)),
                )
                .await
                .unwrap();
            if row.is_some() {
                return row;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        None
    }

    /// One write batch waits at most one [`WAIT`] for all its receipts: a
    /// filing that comes after the batch's wait is spent answers at once, as
    /// not looked up, rather than starting a wait of its own.
    #[tokio::test]
    async fn a_write_batch_waits_once_for_all_its_receipts() {
        let orch = orch_with_filings().await;
        let started = std::time::Instant::now();
        let (first, late) = crate::execution::placement::filing::scope(async {
            let first = look_up(&orch, "prj", "a", &[]).await;
            tokio::time::sleep(WAIT).await;
            let late_started = std::time::Instant::now();
            let late = look_up(&orch, "prj", "b", &[]).await;
            assert!(
                late_started.elapsed() < Duration::from_millis(100),
                "a spent batch wait is not waited again: {:?}",
                late_started.elapsed()
            );
            (first, late)
        })
        .await;
        assert!(started.elapsed() < WAIT + Duration::from_millis(300));
        assert_eq!(first, Receipt::Empty);
        assert!(
            matches!(
                late,
                Receipt::Unavailable(Unavailable::Timeout) | Receipt::Empty
            ),
            "{late:?}"
        );
        assert_eq!(recorded(&orch, "a").await.unwrap().0, "empty");
        assert!(recorded(&orch, "b").await.is_some());
        // Outside a batch a filing has its own wait.
        assert_eq!(look_up(&orch, "prj", "c", &[]).await, Receipt::Empty);
    }

    /// With every worker busy the receipt says it did not look, at once, and
    /// records why.
    #[tokio::test]
    async fn a_saturated_lookup_answers_at_once_and_says_why() {
        let orch = orch_with_filings().await;
        let held = WORKER_PERMITS
            .clone()
            .acquire_many_owned(WORKERS as u32)
            .await
            .unwrap();
        // Every permit is held until the lookup has returned, so a lookup that
        // waited for one would hang or time out: `Saturated` is the proof that
        // it answered without waiting, at any load. A wall-clock bound would
        // only time the receipt's database write.
        let receipt = look_up(&orch, "prj", "a", &[]).await;
        drop(held);
        assert_eq!(receipt, Receipt::Unavailable(Unavailable::Saturated));
        assert_eq!(
            recorded(&orch, "a").await,
            Some(("unavailable".to_string(), Some("saturated".to_string())))
        );
    }
}
