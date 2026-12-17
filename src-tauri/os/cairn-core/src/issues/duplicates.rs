//! Closing an issue as a duplicate of another, as a recorded fact.
//!
//! `write` patch `{status:"closed", duplicate_of}` closes an issue and names
//! the earlier issue it duplicates. The fact is a row of
//! `issue_duplicate_resolutions`, written by the transaction that crosses into
//! `closed` ([`super::crud::resolve_recording`]) and keyed by the issue's
//! resolution generation, so a reopen leaves it as history and a later plain
//! close does not inherit it. [`check_conn`] decides whether a closure may name
//! its owner. The status layer asks it before the resolution touches anything,
//! and the transaction asks it again before it writes, so a refusal leaves the
//! issue open and a race cannot record what the check refused.

use std::collections::HashMap;

use cairn_core_base::storage::{DbError, DbResult, LocalDb, RowExt};
use cairn_db::storage::TrackedConnection;
use cairn_db::turso::{params, Value};

/// Ids bound per `IN (...)` read in [`owners_of`].
const OWNERS_CHUNK: usize = 500;

/// Held by a duplicate closure from its first check until its resolution is
/// recorded. Only a duplicate closure adds an edge to the duplicate graph
/// (reopening and plain closes only remove one), so serializing these is what
/// lets a loop be refused before either issue's work is stopped: two closes
/// that would make one cannot both pass the check and then race to record.
pub(crate) static GRAPH: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

/// What closing `issue` as a duplicate would record.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Recording {
    /// A new fact at the issue's current resolution generation.
    Insert { generation: i64 },
    /// The issue is already closed as a duplicate of the same owner: a retry.
    Recorded,
}

/// Whether `issue_id` may be closed as a duplicate of `owner_id`, and what that
/// records. The refusal is a sentence for the caller, naming issues by address.
pub(crate) async fn check_conn(
    conn: &TrackedConnection,
    issue_id: &str,
    owner_id: &str,
) -> DbResult<Result<Recording, String>> {
    if issue_id == owner_id {
        return Ok(Err(
            "An issue cannot be closed as a duplicate of itself.".to_string()
        ));
    }
    let Some((project, status, generation, issue_address)) = issue_row(conn, issue_id).await?
    else {
        return Ok(Err(format!("Issue {issue_id} not found.")));
    };
    let Some((owner_project, _, _, owner_address)) = issue_row(conn, owner_id).await? else {
        return Ok(Err(
            "The issue named in duplicate_of does not exist.".to_string()
        ));
    };
    if owner_project != project {
        return Ok(Err(format!(
            "{owner_address} is in another project: duplicate_of names an issue of {issue_address}'s own project."
        )));
    }
    if let Some(via) = reaches(conn, owner_id, issue_id).await? {
        let via = address(conn, &via).await?.unwrap_or(via);
        return Ok(Err(format!(
            "{owner_address} is closed as a duplicate of {issue_address}, through {via}, so {issue_address} cannot be a duplicate of it: no original would remain. Reopen {via} first if {issue_address} is the original."
        )));
    }
    match status.as_str() {
        "closed" => match recorded_owner(conn, issue_id, generation).await? {
            Some(recorded) if recorded == owner_id => Ok(Ok(Recording::Recorded)),
            Some(recorded) => {
                let recorded = address(conn, &recorded).await?.unwrap_or(recorded);
                Ok(Err(format!(
                    "{issue_address} is already closed as a duplicate of {recorded}. Reopen it (status:\"backlog\") before closing it as a duplicate of {owner_address}."
                )))
            }
            None => Ok(Err(format!(
                "{issue_address} is already closed, not as a duplicate. Reopen it (status:\"backlog\") and close it again with duplicate_of to record {owner_address} as the original."
            ))),
        },
        "merged" | "done" => Ok(Err(format!(
            "{issue_address} is already resolved {status}; only an unresolved issue is closed as a duplicate."
        ))),
        _ => Ok(Ok(Recording::Insert { generation })),
    }
}

/// Record `issue_id` as a duplicate of `owner_id`, inside the transaction that
/// closes it and before the closing write reads the issue's status.
pub(crate) async fn record_conn(
    conn: &TrackedConnection,
    issue_id: &str,
    owner_id: &str,
    now: i64,
) -> DbResult<()> {
    match check_conn(conn, issue_id, owner_id).await? {
        Err(refusal) => Err(DbError::Row(refusal)),
        Ok(Recording::Recorded) => Ok(()),
        Ok(Recording::Insert { generation }) => {
            conn.execute(
                "INSERT INTO issue_duplicate_resolutions
                     (issue_id, resolution_generation, owner_issue_id, recorded_at)
                 VALUES (?1, ?2, ?3, ?4)",
                params![issue_id, generation, owner_id, now],
            )
            .await?;
            Ok(())
        }
    }
}

/// An issue's current duplicate facts, as issue addresses: the issue it is
/// closed as a duplicate of, and the issues closed as duplicates of it.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Duplicates {
    pub duplicate_of: Option<String>,
    pub duplicates: Vec<String>,
}

/// The current duplicate facts of `issue_id`: only rows of a resolution that
/// still stands, so a reopened duplicate is no longer one.
pub async fn of_issue(db: &LocalDb, issue_id: &str) -> DbResult<Duplicates> {
    let issue_id = issue_id.to_string();
    db.read(move |conn| {
        let issue_id = issue_id.clone();
        Box::pin(async move { of_issue_conn(conn, &issue_id).await })
    })
    .await
}

/// [`of_issue`] on a connection the caller already reads through.
pub async fn of_issue_conn(conn: &TrackedConnection, issue_id: &str) -> DbResult<Duplicates> {
    let duplicate_of = match current_owner(conn, issue_id).await? {
        Some(owner) => address(conn, &owner).await?,
        None => None,
    };
    let mut rows = conn
        .query(
            "SELECT 'cairn://p/' || p.key || '/' || d.number
               FROM issue_duplicate_resolutions r
               JOIN issues d ON d.id = r.issue_id
               JOIN projects p ON p.id = d.project_id
              WHERE r.owner_issue_id = ?1
                AND r.resolution_generation = d.resolution_generation
                AND d.status = 'closed'
              ORDER BY d.number",
            params![issue_id],
        )
        .await?;
    let mut duplicates = Vec::new();
    while let Some(row) = rows.next().await? {
        duplicates.push(row.text(0)?);
    }
    Ok(Duplicates {
        duplicate_of,
        duplicates,
    })
}

/// The issue each of `issue_ids` is currently closed as a duplicate of, for
/// those that are (a reopened duplicate is no longer one), by issue id.
pub async fn owners_of(db: &LocalDb, issue_ids: &[String]) -> DbResult<HashMap<String, String>> {
    let mut owners = HashMap::new();
    for chunk in issue_ids.chunks(OWNERS_CHUNK) {
        let placeholders = (1..=chunk.len())
            .map(|index| format!("?{index}"))
            .collect::<Vec<_>>()
            .join(", ");
        let rows = db
            .query_all(
                format!(
                    "SELECT r.issue_id, r.owner_issue_id
                       FROM issue_duplicate_resolutions r JOIN issues i ON i.id = r.issue_id
                      WHERE r.issue_id IN ({placeholders})
                        AND r.resolution_generation = i.resolution_generation
                        AND i.status = 'closed'"
                ),
                chunk.iter().cloned().map(Value::Text).collect::<Vec<_>>(),
                |row| Ok((row.text(0)?, row.text(1)?)),
            )
            .await?;
        owners.extend(rows);
    }
    Ok(owners)
}

/// `(project id, status, resolution generation, address)` of an issue.
async fn issue_row(
    conn: &TrackedConnection,
    issue_id: &str,
) -> DbResult<Option<(String, String, i64, String)>> {
    let mut rows = conn
        .query(
            "SELECT i.project_id, i.status, i.resolution_generation,
                    'cairn://p/' || p.key || '/' || i.number
               FROM issues i JOIN projects p ON p.id = i.project_id
              WHERE i.id = ?1",
            params![issue_id],
        )
        .await?;
    match rows.next().await? {
        Some(row) => Ok(Some((
            row.text(0)?,
            row.text(1)?,
            row.i64(2)?,
            row.text(3)?,
        ))),
        None => Ok(None),
    }
}

async fn address(conn: &TrackedConnection, issue_id: &str) -> DbResult<Option<String>> {
    Ok(issue_row(conn, issue_id)
        .await?
        .map(|(_, _, _, address)| address))
}

/// The owner recorded for `issue_id`'s resolution at `generation`.
async fn recorded_owner(
    conn: &TrackedConnection,
    issue_id: &str,
    generation: i64,
) -> DbResult<Option<String>> {
    cairn_core_base::storage::query_opt_text_conn(
        conn,
        "SELECT owner_issue_id FROM issue_duplicate_resolutions
          WHERE issue_id = ?1 AND resolution_generation = ?2",
        params![issue_id, generation],
    )
    .await
}

/// Longest chain of current duplicate closures followed before giving up.
const MAX_CHAIN: usize = 64;

/// Whether following current duplicate closures from `start` arrives at
/// `target`: the issue whose closure points at `target`, when it does. A chain
/// longer than [`MAX_CHAIN`] or one that loops without reaching `target` is
/// read as not reaching it, since closing `target` cannot close that loop.
async fn reaches(conn: &TrackedConnection, start: &str, target: &str) -> DbResult<Option<String>> {
    let mut at = start.to_string();
    for _ in 0..MAX_CHAIN {
        match current_owner(conn, &at).await? {
            Some(next) if next == target => return Ok(Some(at)),
            Some(next) if next == start => return Ok(None),
            Some(next) => at = next,
            None => return Ok(None),
        }
    }
    Ok(None)
}

/// The issue `issue_id` is currently closed as a duplicate of.
async fn current_owner(conn: &TrackedConnection, issue_id: &str) -> DbResult<Option<String>> {
    cairn_core_base::storage::query_opt_text_conn(
        conn,
        "SELECT r.owner_issue_id
           FROM issue_duplicate_resolutions r JOIN issues i ON i.id = r.issue_id
          WHERE r.issue_id = ?1
            AND r.resolution_generation = i.resolution_generation
            AND i.status = 'closed'",
        params![issue_id],
    )
    .await
}
