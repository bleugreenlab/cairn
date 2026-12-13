//! The proposing thread's errata: corrections appended beneath a tenet's
//! rationale.
//!
//! The operator rules on the statement. A wrong issue number or a stale link
//! in the rationale changes nothing they ruled on, so correcting it must not
//! cost a withdrawal, a re-proposal, and a supersession. An erratum is that
//! correction: the proposing thread appends it to any of its tenets, pending
//! or decided, and it reads beneath the rationale with its author and time.
//! It never changes the statement, the rationale as answered, or the verdict;
//! changing the statement stays a superseding proposal.
//!
//! Errata are append-only and read oldest first, so the record shows what was
//! corrected and when, including whether a correction came before or after
//! the verdict.

use cairn_common::identity::PrincipalRef;
use cairn_db::turso::params;
use serde::Serialize;
use std::collections::HashMap;

use super::evidence::dismissal::thread_label_conn;
use super::read::row_conn;
use crate::services::EventEmitter;
use crate::storage::{LocalDb, RowExt};

/// An erratum corrects a citation; it is not a second rationale.
pub const MAX_ERRATUM_CHARS: usize = 2000;

pub const ERRATUM_OVER_LENGTH_REFUSAL: &str = "an erratum corrects a detail of the rationale, such as a wrong issue number or a stale link (at most 2000 characters); a changed argument or statement is a superseding proposal";

pub const EMPTY_ERRATUM_REFUSAL: &str =
    "an erratum needs text: what in the rationale was wrong and what it should say";

/// One erratum as every surface reads it.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct TenetErratum {
    /// Unix seconds.
    pub at: i64,
    pub by_thread_id: String,
    /// `project/name` of the writing thread, or its id when the thread is gone.
    pub by: String,
    pub text: String,
}

/// The refusal for a run that is not the proposing thread, naming the thread
/// that can append one.
pub fn non_proposer_refusal(number: i64, proposing_thread: &str) -> String {
    format!(
        "only the thread that proposed tenet #{number}, {proposing_thread}, can append an erratum to it; ask that thread, or put the correction in your issue or PR"
    )
}

/// Append `text` as an erratum to tenet `number`. Only the proposing thread
/// may; the tenet row itself is not written.
#[allow(clippy::too_many_arguments)]
pub async fn append_erratum(
    db: &LocalDb,
    emitter: &dyn EventEmitter,
    now: i64,
    project_id: &str,
    number: i64,
    thread_id: &str,
    principal: &PrincipalRef,
    text: &str,
) -> Result<TenetErratum, String> {
    let text = text.trim().to_string();
    if text.is_empty() {
        return Err(EMPTY_ERRATUM_REFUSAL.into());
    }
    let chars = text.chars().count();
    if chars > MAX_ERRATUM_CHARS {
        return Err(format!(
            "{ERRATUM_OVER_LENGTH_REFUSAL} (this one is {chars} characters)"
        ));
    }
    let author = serde_json::to_string(principal).map_err(|error| error.to_string())?;
    let project_id = project_id.to_string();
    let thread_id = thread_id.to_string();
    let outcome = db
        .write(|conn| {
            let project_id = project_id.clone();
            let thread_id = thread_id.clone();
            let author = author.clone();
            let text = text.clone();
            Box::pin(async move {
                let Some(tenet) = row_conn(conn, &project_id, number).await? else {
                    return Ok(Err(format!("no tenet #{number} in this project")));
                };
                if !super::proposer_may_act(&tenet.proposing_thread_id, &thread_id) {
                    let proposing = thread_label_conn(conn, &tenet.proposing_thread_id).await?;
                    return Ok(Err(non_proposer_refusal(number, &proposing)));
                }
                let id = cairn_common::ids::mint_child(&project_id);
                conn.execute(
                    "INSERT INTO tenet_errata
                       (id, tenet_id, project_id, thread_id, author_principal_json, text, created_at)
                     VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7)",
                    params![
                        id.as_str(),
                        tenet.id.as_str(),
                        project_id.as_str(),
                        thread_id.as_str(),
                        author.as_str(),
                        text.as_str(),
                        now
                    ],
                )
                .await?;
                Ok(Ok(TenetErratum {
                    at: now,
                    by: thread_label_conn(conn, &thread_id).await?,
                    by_thread_id: thread_id,
                    text,
                }))
            })
        })
        .await
        .map_err(|error| format!("Failed to append the erratum: {error}"))??;
    super::emit_changed(emitter, &project_id, "update");
    Ok(outcome)
}

/// Every erratum in the project, keyed by tenet id, oldest first.
/// `thread_label` names the writing thread.
pub(super) async fn errata_by_tenet(
    db: &LocalDb,
    project_id: &str,
    thread_label: impl Fn(&str) -> String,
) -> Result<HashMap<String, Vec<TenetErratum>>, String> {
    let rows = db
        .query_all(
            "SELECT tenet_id, thread_id, text, created_at
             FROM tenet_errata WHERE project_id = ?1
             ORDER BY created_at, id",
            (project_id.to_string(),),
            |row| Ok((row.text(0)?, row.text(1)?, row.text(2)?, row.i64(3)?)),
        )
        .await
        .map_err(|error| format!("Failed to read tenet errata: {error}"))?;
    let mut out: HashMap<String, Vec<TenetErratum>> = HashMap::new();
    for (tenet, thread_id, text, at) in rows {
        out.entry(tenet).or_default().push(TenetErratum {
            at,
            by: thread_label(&thread_id),
            by_thread_id: thread_id,
            text,
        });
    }
    Ok(out)
}
