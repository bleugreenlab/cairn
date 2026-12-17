//! A tenet's revisions: the proposing thread amends its tenet where it stands.
//!
//! Every tenet keeps an append-only history in `tenet_revisions`: revision 1 is
//! the proposal as made, and each amendment after it is a full snapshot of the
//! statement and rationale with the thread's one-line `reason`. The tenet row's
//! `statement`, `rationale` and `revision` mirror the one `current` revision,
//! so everything that reads the tenet reads the text in force.
//!
//! A rationale change always applies at once: the operator answered the
//! statement, and every earlier rationale stays readable, with the amendments
//! after his answer shown as diffs against it. A statement change applies at
//! once while the tenet awaits its verdict, and the operator's answer names
//! the revision he read, so a rewording landing while he reads is caught
//! rather than approved unseen. Once the tenet is approved, a statement change
//! is a rewording the operator answers on the same number: it waits as the
//! one `awaiting` revision, and the approved wording stays in force, for the
//! gates, the seed and the evidence judge, until he answers. Rewording again
//! replaces the waiting one, which stays in the history as withdrawn.
//!
//! Only the proposing thread amends (`proposer_may_act`): the rationale is its
//! account of why. Revision rows are never updated except for their state,
//! their answer fields and `closed_at`, so `?revision=N` always reads what it
//! read before. An approved rewording keeps its snapshot as `approved`, and a
//! new `current` revision adopting it carries its statement with the rationale
//! in force at the answer (the thread may have amended it meanwhile). The
//! revisions that were in force therefore run in revision order, which is the
//! order every history surface diffs them in.

use cairn_common::identity::PrincipalRef;
use cairn_db::turso::params;
use serde::Serialize;

use super::evidence::dismissal::thread_label_conn;
use super::read::row_conn;
use super::{
    emit_changed, TenetStatus, Verdict, MAX_RATIONALE_CHARS, MAX_STATEMENT_CHARS,
    OVER_LENGTH_REFUSAL, RATIONALE_OVER_LENGTH_REFUSAL,
};
use cairn_core_base::services::EventEmitter;
use cairn_core_base::storage::{DbResult, LocalDb, RowExt};

/// The ceiling on an amendment's `reason`: one line on why.
pub const MAX_REASON_CHARS: usize = 300;

pub const AMEND_KEYS: &str = "`{reason, statement}`, `{reason, rationale}` (the whole text, replaced) or `{reason, addition}` (a paragraph appended to the rationale)";

/// Where a revision stands in its tenet's history.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize)]
#[serde(rename_all = "lowercase")]
pub enum RevisionState {
    /// The text in force, mirrored into the tenet row.
    Current,
    /// Was in force before a later revision.
    Past,
    /// A rewording of an approved tenet, awaiting the operator.
    Awaiting,
    /// A rewording the operator approved; the revision naming it in
    /// `adopted_revision` put its statement in force.
    Approved,
    /// A rewording the operator answered no.
    Declined,
    /// A rewording its thread withdrew or replaced before the operator answered.
    Withdrawn,
}

impl RevisionState {
    pub fn as_str(self) -> &'static str {
        match self {
            RevisionState::Current => "current",
            RevisionState::Past => "past",
            RevisionState::Awaiting => "awaiting",
            RevisionState::Approved => "approved",
            RevisionState::Declined => "declined",
            RevisionState::Withdrawn => "withdrawn",
        }
    }

    pub fn parse(value: &str) -> Option<Self> {
        [
            RevisionState::Current,
            RevisionState::Past,
            RevisionState::Awaiting,
            RevisionState::Approved,
            RevisionState::Declined,
            RevisionState::Withdrawn,
        ]
        .into_iter()
        .find(|state| state.as_str() == value)
    }

    /// Whether this revision was ever the text in force.
    pub fn was_in_force(self) -> bool {
        matches!(self, RevisionState::Current | RevisionState::Past)
    }
}

/// One revision as every surface reads it.
#[derive(Debug, Clone, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct TenetRevision {
    /// 1 is the proposal as made.
    pub revision: i64,
    pub state: RevisionState,
    pub statement: String,
    pub rationale: Option<String>,
    /// The thread's one line on why; `None` only for revision 1.
    pub reason: Option<String>,
    /// `project/name` of the writing thread, or its id when the thread is gone.
    pub by: String,
    pub by_thread_id: Option<String>,
    /// Unix seconds.
    pub at: i64,
    /// The operator's answer to a rewording.
    pub verdict: Option<Verdict>,
    pub comment: Option<String>,
    /// Who answered a rewording, printed as a tenet's answerer is.
    pub answerer_label: Option<String>,
    pub answered_at: Option<i64>,
    /// When a rewording stopped awaiting: answered or withdrawn.
    pub closed_at: Option<i64>,
    /// The approved rewording this revision put in force.
    pub adopted_revision: Option<i64>,
}

impl TenetRevision {
    /// Whether this revision went to the operator as a rewording of an
    /// approved tenet, whatever came of it.
    pub fn is_rewording(&self) -> bool {
        self.state == RevisionState::Awaiting || self.closed_at.is_some()
    }

    /// When this revision took force: when it was written, which for one
    /// adopting an approved rewording is the answer. `None` for one never in
    /// force.
    pub fn in_force_from(&self) -> Option<i64> {
        self.state.was_in_force().then_some(self.at)
    }
}

/// A unified line diff of `from` (revision `from_revision`) to `to`, as an
/// amendment renders: every removed line shows as a `-` line, so an
/// amendment can never quietly reverse what the operator answered.
pub fn revision_diff(from: &str, to: &str, from_revision: i64, to_revision: i64) -> String {
    let with_newline = |text: &str| {
        if text.is_empty() || text.ends_with('\n') {
            text.to_string()
        } else {
            format!("{text}\n")
        }
    };
    diffy::DiffOptions::new()
        .set_original_filename(format!("revision {from_revision}"))
        .set_modified_filename(format!("revision {to_revision}"))
        .create_patch(&with_newline(from), &with_newline(to))
        .to_string()
}

/// The id of `tenet_id`'s revision `revision`: one per pair, so the row's
/// own key is what keeps revision numbers unique.
pub(super) fn revision_id(tenet_id: &str, revision: i64) -> String {
    format!("{tenet_id}:r{revision}")
}

/// A revision as a writer builds it.
pub(super) struct NewRevision<'a> {
    pub tenet_id: &'a str,
    pub project_id: &'a str,
    pub revision: i64,
    pub statement: &'a str,
    pub rationale: Option<&'a str>,
    pub reason: Option<&'a str>,
    pub state: RevisionState,
    pub thread_id: &'a str,
    pub author: &'a str,
    pub now: i64,
    pub adopted_revision: Option<i64>,
}

pub(super) async fn insert_revision_conn(
    conn: &cairn_db::storage::TrackedConnection,
    new: &NewRevision<'_>,
) -> DbResult<String> {
    let id = revision_id(new.tenet_id, new.revision);
    conn.execute(
        "INSERT INTO tenet_revisions (id, tenet_id, project_id, revision, statement, rationale,
             reason, state, thread_id, author_principal_json, created_at, adopted_revision)
         VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12)",
        params![
            id.as_str(),
            new.tenet_id,
            new.project_id,
            new.revision,
            new.statement,
            new.rationale,
            new.reason,
            new.state.as_str(),
            new.thread_id,
            new.author,
            new.now,
            new.adopted_revision
        ],
    )
    .await?;
    Ok(id)
}

/// Whether every revision of `tenet_id` from `revision` on kept the statement
/// revision `revision` carried: `None` when there is no such revision, else
/// whether the statement read the same throughout. A statement reworded and
/// reworded back still changed while the operator read it.
pub(super) async fn statement_unchanged_since_conn(
    conn: &cairn_db::storage::TrackedConnection,
    tenet_id: &str,
    revision: i64,
) -> DbResult<Option<bool>> {
    let mut rows = conn
        .query(
            "SELECT statement FROM tenet_revisions
              WHERE tenet_id = ?1 AND revision >= ?2 AND state IN ('current', 'past')
              ORDER BY revision",
            params![tenet_id, revision],
        )
        .await?;
    let mut statements = Vec::new();
    while let Some(row) = rows.next().await? {
        statements.push(row.text(0)?);
    }
    drop(rows);
    let Some(seen) = statement_at_conn(conn, tenet_id, revision).await? else {
        return Ok(None);
    };
    Ok(Some(statements.iter().all(|statement| *statement == seen)))
}

/// Withdraw the rewording waiting on tenet `number` of `project_id`, if any:
/// a superseded tenet is no longer in force, so a rewording of it has nothing
/// left to answer.
pub(super) async fn withdraw_rewording_of_number_conn(
    conn: &cairn_db::storage::TrackedConnection,
    project_id: &str,
    number: i64,
    now: i64,
) -> DbResult<()> {
    let mut rows = conn
        .query(
            "SELECT r.tenet_id, r.revision FROM tenet_revisions r
               JOIN tenets t ON t.id = r.tenet_id
              WHERE t.project_id = ?1 AND t.number = ?2 AND r.state = 'awaiting'",
            params![project_id, number],
        )
        .await?;
    let waiting = match rows.next().await? {
        Some(row) => Some((row.text(0)?, row.i64(1)?)),
        None => None,
    };
    drop(rows);
    if let Some((tenet_id, revision)) = waiting {
        close_rewording_conn(conn, &tenet_id, revision, RevisionState::Withdrawn, now).await?;
    }
    Ok(())
}

/// The number the tenet's next revision takes.
pub(super) async fn next_revision_conn(
    conn: &cairn_db::storage::TrackedConnection,
    tenet_id: &str,
) -> DbResult<i64> {
    let mut rows = conn
        .query(
            "SELECT COALESCE(MAX(revision), 0) + 1 FROM tenet_revisions WHERE tenet_id = ?1",
            params![tenet_id],
        )
        .await?;
    Ok(match rows.next().await? {
        Some(row) => row.i64(0)?,
        None => 1,
    })
}

/// The rewording awaiting the operator on `tenet_id`: its revision and
/// statement.
pub(super) async fn awaiting_conn(
    conn: &cairn_db::storage::TrackedConnection,
    tenet_id: &str,
) -> DbResult<Option<(i64, String)>> {
    let mut rows = conn
        .query(
            "SELECT revision, statement FROM tenet_revisions
              WHERE tenet_id = ?1 AND state = 'awaiting'",
            params![tenet_id],
        )
        .await?;
    Ok(match rows.next().await? {
        Some(row) => Some((row.i64(0)?, row.text(1)?)),
        None => None,
    })
}

/// The statement revision `revision` of `tenet_id` carried, if it exists.
pub(super) async fn statement_at_conn(
    conn: &cairn_db::storage::TrackedConnection,
    tenet_id: &str,
    revision: i64,
) -> DbResult<Option<String>> {
    let mut rows = conn
        .query(
            "SELECT statement FROM tenet_revisions WHERE tenet_id = ?1 AND revision = ?2",
            params![tenet_id, revision],
        )
        .await?;
    Ok(match rows.next().await? {
        Some(row) => Some(row.text(0)?),
        None => None,
    })
}

/// Mark the rewording `revision` of `tenet_id` `state` at `now`, and close the
/// operator's notification for it.
pub(super) async fn close_rewording_conn(
    conn: &cairn_db::storage::TrackedConnection,
    tenet_id: &str,
    revision: i64,
    state: RevisionState,
    now: i64,
) -> DbResult<()> {
    let id = revision_id(tenet_id, revision);
    conn.execute(
        "UPDATE tenet_revisions SET state = ?1, closed_at = ?2
          WHERE id = ?3 AND state = 'awaiting'",
        params![state.as_str(), now, id.as_str()],
    )
    .await?;
    let _ = cairn_db::stored_status::notifications::tenet_closed(conn, &id, now).await?;
    Ok(())
}

/// What the proposing thread changes about its tenet.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Amendment {
    /// The new statement.
    pub statement: Option<String>,
    /// The whole rationale, replaced. A blank one removes it.
    pub rationale: Option<String>,
    /// A paragraph appended to the rationale.
    pub addition: Option<String>,
    /// One line on why the tenet changes.
    pub reason: String,
}

/// What an amendment did.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Amended {
    pub number: i64,
    /// The tenet's status, which an amendment never changes.
    pub status: TenetStatus,
    /// The revision now in force, when the amendment changed it.
    pub applied: Option<i64>,
    /// The rewording now awaiting the operator, when the amendment opened one.
    pub awaiting: Option<i64>,
    /// The earlier rewording this one replaced.
    pub replaced: Option<i64>,
    /// The amendment changed the statement: in place on a pending tenet, or
    /// as the rewording now awaiting the operator.
    pub reworded: bool,
}

enum RationaleChange {
    Keep,
    Replace(Option<String>),
    Append(String),
}

struct Valid {
    statement: Option<String>,
    rationale: RationaleChange,
    reason: String,
}

fn trimmed(value: &str) -> String {
    value.trim().to_string()
}

fn validate(amendment: &Amendment) -> Result<Valid, String> {
    if amendment.statement.is_none()
        && amendment.rationale.is_none()
        && amendment.addition.is_none()
    {
        return Err(format!("an amendment changes the tenet: send {AMEND_KEYS}"));
    }
    let reason = trimmed(&amendment.reason);
    if reason.is_empty() {
        return Err(
            "an amendment needs a `reason`: one line on why the tenet changes, kept with the revision"
                .into(),
        );
    }
    let chars = reason.chars().count();
    if chars > MAX_REASON_CHARS {
        return Err(format!(
            "an amendment's reason is one line (at most {MAX_REASON_CHARS} characters; this one is {chars}); the argument itself belongs in the rationale"
        ));
    }
    if amendment.rationale.is_some() && amendment.addition.is_some() {
        return Err(
            "send `rationale` (the whole text, replaced) or `addition` (a paragraph appended), not both"
                .into(),
        );
    }
    let statement = match amendment.statement.as_deref().map(trimmed) {
        None => None,
        Some(statement) if statement.is_empty() => {
            return Err("a reworded statement needs text".into())
        }
        Some(statement) => {
            let chars = statement.chars().count();
            if chars > MAX_STATEMENT_CHARS {
                return Err(format!(
                    "{OVER_LENGTH_REFUSAL} (this statement is {chars} characters; it may be at most {MAX_STATEMENT_CHARS})"
                ));
            }
            Some(statement)
        }
    };
    let rationale = match (&amendment.rationale, &amendment.addition) {
        (Some(rationale), _) => {
            let rationale = trimmed(rationale);
            RationaleChange::Replace((!rationale.is_empty()).then_some(rationale))
        }
        (None, Some(addition)) => {
            let addition = trimmed(addition);
            if addition.is_empty() {
                return Err(
                    "an addition needs text: the paragraph to append to the rationale".into(),
                );
            }
            RationaleChange::Append(addition)
        }
        (None, None) => RationaleChange::Keep,
    };
    Ok(Valid {
        statement,
        rationale,
        reason,
    })
}

/// The refusal for a run that is not the proposing thread, naming the thread
/// that can amend.
pub fn non_proposer_refusal(number: i64, proposing_thread: &str) -> String {
    format!(
        "only the thread that proposed tenet #{number}, {proposing_thread}, can amend it; message that thread with what should change, or put it in your issue or PR"
    )
}

/// The approved tenet that replaced superseded tenet `number`.
async fn successor_conn(
    conn: &cairn_db::storage::TrackedConnection,
    project_id: &str,
    number: i64,
) -> DbResult<Option<i64>> {
    let mut rows = conn
        .query(
            "SELECT t.number FROM tenet_supersessions s JOIN tenets t ON t.id = s.tenet_id
              WHERE s.project_id = ?1 AND s.superseded_number = ?2
                AND t.status IN ('approved', 'superseded')
              ORDER BY t.number LIMIT 1",
            params![project_id, number],
        )
        .await?;
    Ok(match rows.next().await? {
        Some(row) => Some(row.i64(0)?),
        None => None,
    })
}

/// Amend tenet `number` as its proposing thread.
#[allow(clippy::too_many_arguments)]
pub async fn amend(
    db: &LocalDb,
    emitter: &dyn EventEmitter,
    now: i64,
    project_id: &str,
    number: i64,
    thread_id: &str,
    principal: &PrincipalRef,
    amendment: Amendment,
) -> Result<Amended, String> {
    let valid = validate(&amendment)?;
    let author = serde_json::to_string(principal).map_err(|error| error.to_string())?;
    let project_id = project_id.to_string();
    let thread_id = thread_id.to_string();
    let valid = std::sync::Arc::new(valid);
    let outcome = db
        .write(|conn| {
            let project_id = project_id.clone();
            let thread_id = thread_id.clone();
            let author = author.clone();
            let valid = valid.clone();
            Box::pin(async move {
                let Some(row) = row_conn(conn, &project_id, number).await? else {
                    return Ok(Err(format!("no tenet #{number} in this project")));
                };
                if !super::proposer_may_act(&row.proposing_thread_id, &thread_id) {
                    let proposing = thread_label_conn(conn, &row.proposing_thread_id).await?;
                    return Ok(Err(non_proposer_refusal(number, &proposing)));
                }
                if row.status == TenetStatus::Withdrawn {
                    return Ok(Err(format!(
                        "tenet #{number} was withdrawn, so it is no longer amended; to ask again, propose a new tenet with an append to cairn:@/tenets"
                    )));
                }
                let statement = valid
                    .statement
                    .clone()
                    .unwrap_or_else(|| row.statement.clone());
                let rationale = match &valid.rationale {
                    RationaleChange::Keep => row.rationale.clone(),
                    RationaleChange::Replace(rationale) => rationale.clone(),
                    RationaleChange::Append(addition) => Some(match &row.rationale {
                        Some(current) => format!("{current}\n\n{addition}"),
                        None => addition.clone(),
                    }),
                };
                if let Some(rationale) = &rationale {
                    let chars = rationale.chars().count();
                    if chars > MAX_RATIONALE_CHARS {
                        return Ok(Err(format!(
                            "{RATIONALE_OVER_LENGTH_REFUSAL} (the amended rationale is {chars} characters)"
                        )));
                    }
                }
                let awaiting = awaiting_conn(conn, &row.id).await?;
                let mut statement_changed = statement != row.statement;
                if awaiting
                    .as_ref()
                    .is_some_and(|(_, waiting)| *waiting == statement)
                {
                    // The rewording already waiting proposes this wording.
                    statement_changed = false;
                }
                let rationale_changed = rationale != row.rationale;
                if !statement_changed && !rationale_changed {
                    return Ok(Err(format!(
                        "this amendment changes nothing: tenet #{number} already reads that way{}",
                        if awaiting.is_some() {
                            ", or its waiting rewording does"
                        } else {
                            ""
                        }
                    )));
                }
                if statement_changed {
                    match row.status {
                        TenetStatus::Declined => {
                            return Ok(Err(format!(
                                "tenet #{number} was declined, so its statement is not reworded; propose the new wording as a new tenet. Its rationale may still be amended with `rationale` or `addition`"
                            )))
                        }
                        TenetStatus::Superseded => {
                            let next = match successor_conn(conn, &project_id, number).await? {
                                Some(successor) => format!("amend its successor #{successor} instead"),
                                None => "propose a successor instead".to_string(),
                            };
                            return Ok(Err(format!(
                                "tenet #{number} is superseded, so its statement is not reworded; {next}. Its rationale may still be amended with `rationale` or `addition`"
                            )));
                        }
                        _ => {}
                    }
                }
                let reason = valid.reason.as_str();
                let mut amended = Amended {
                    number,
                    status: row.status,
                    applied: None,
                    awaiting: None,
                    replaced: None,
                    reworded: statement_changed,
                };
                // While the tenet awaits its verdict, the whole change applies:
                // the operator answers the revision he reads.
                let in_place = row.status == TenetStatus::Proposed;
                if in_place || rationale_changed {
                    let revision = next_revision_conn(conn, &row.id).await?;
                    let in_force = if in_place { &statement } else { &row.statement };
                    conn.execute(
                        "UPDATE tenet_revisions SET state = 'past'
                          WHERE tenet_id = ?1 AND state = 'current'",
                        params![row.id.as_str()],
                    )
                    .await?;
                    insert_revision_conn(
                        conn,
                        &NewRevision {
                            tenet_id: &row.id,
                            project_id: &project_id,
                            revision,
                            statement: in_force,
                            rationale: rationale.as_deref(),
                            reason: Some(reason),
                            state: RevisionState::Current,
                            thread_id: &thread_id,
                            author: &author,
                            now,
                            adopted_revision: None,
                        },
                    )
                    .await?;
                    conn.execute(
                        "UPDATE tenets SET statement = ?1, rationale = ?2, revision = ?3, updated_at = ?4
                          WHERE id = ?5",
                        params![
                            in_force.as_str(),
                            rationale.as_deref(),
                            revision,
                            now,
                            row.id.as_str()
                        ],
                    )
                    .await?;
                    amended.applied = Some(revision);
                }
                if statement_changed && !in_place {
                    // An approved tenet: the rewording waits for the operator.
                    if let Some((previous, _)) = &awaiting {
                        close_rewording_conn(
                            conn,
                            &row.id,
                            *previous,
                            RevisionState::Withdrawn,
                            now,
                        )
                        .await?;
                        amended.replaced = Some(*previous);
                    }
                    let revision = next_revision_conn(conn, &row.id).await?;
                    let id = insert_revision_conn(
                        conn,
                        &NewRevision {
                            tenet_id: &row.id,
                            project_id: &project_id,
                            revision,
                            statement: &statement,
                            rationale: rationale.as_deref(),
                            reason: Some(reason),
                            state: RevisionState::Awaiting,
                            thread_id: &thread_id,
                            author: &author,
                            now,
                            adopted_revision: None,
                        },
                    )
                    .await?;
                    let detail = serde_json::json!({
                        "number": number,
                        "revision": revision,
                        "statement": statement,
                    })
                    .to_string();
                    let _ = cairn_db::stored_status::notifications::tenet_reworded(
                        conn,
                        &cairn_db::stored_status::notifications::Cause {
                            source_id: &id,
                            project_id: &project_id,
                            job_id: None,
                            turn_id: None,
                            issue_id: None,
                            at: now,
                        },
                        &detail,
                    )
                    .await?;
                    conn.execute(
                        "UPDATE tenets SET updated_at = ?1 WHERE id = ?2",
                        params![now, row.id.as_str()],
                    )
                    .await?;
                    amended.awaiting = Some(revision);
                }
                Ok(Ok(amended))
            })
        })
        .await
        .map_err(|error| format!("Failed to amend the tenet: {error}"))??;
    emit_changed(emitter, &project_id, "update");
    Ok(outcome)
}

/// Every revision of the tenets `tenet_ids`, keyed by tenet id, oldest first.
/// `thread_label` names the writing thread.
pub(super) async fn revisions_by_tenet(
    db: &LocalDb,
    tenet_ids: &[String],
    thread_label: impl Fn(&str) -> String,
) -> Result<std::collections::HashMap<String, Vec<TenetRevision>>, String> {
    use cairn_db::turso::Value as SqlValue;
    let mut out: std::collections::HashMap<String, Vec<TenetRevision>> =
        std::collections::HashMap::new();
    for chunk in tenet_ids.chunks(cairn_db::sql::IN_LIST_CHUNK) {
        let sql = format!(
            "SELECT tenet_id, revision, state, statement, rationale, reason, thread_id,
                    created_at, verdict, comment, answered_by_json, answer_source,
                    answered_at, closed_at, adopted_revision
               FROM tenet_revisions WHERE tenet_id IN ({})
              ORDER BY tenet_id, revision",
            cairn_db::sql::placeholders(chunk.len())
        );
        let binds: Vec<SqlValue> = chunk.iter().cloned().map(SqlValue::Text).collect();
        let rows = db
            .query_all(sql, binds, |row| {
                let state = row.text(2)?;
                let verdict = row.opt_text(8)?;
                let answered_by: Option<PrincipalRef> = row
                    .opt_text(10)?
                    .and_then(|json| serde_json::from_str(&json).ok());
                let source = row
                    .opt_text(11)?
                    .and_then(|source| super::AnswerSource::parse(&source));
                Ok((
                    row.text(0)?,
                    row.opt_text(6)?,
                    TenetRevision {
                        revision: row.i64(1)?,
                        state: RevisionState::parse(&state).ok_or_else(|| {
                            cairn_core_base::storage::DbError::Row(format!(
                                "tenet_revisions.state: unknown {state}"
                            ))
                        })?,
                        statement: row.text(3)?,
                        rationale: row.opt_text(4)?,
                        reason: row.opt_text(5)?,
                        by: String::new(),
                        by_thread_id: None,
                        at: row.i64(7)?,
                        verdict: verdict.as_deref().and_then(Verdict::parse),
                        comment: row.opt_text(9)?,
                        answerer_label: super::read::answerer_label(source, answered_by.as_ref()),
                        answered_at: row.opt_i64(12)?,
                        closed_at: row.opt_i64(13)?,
                        adopted_revision: row.opt_i64(14)?,
                    },
                ))
            })
            .await
            .map_err(|error| format!("Failed to read tenet revisions: {error}"))?;
        for (tenet_id, thread_id, mut revision) in rows {
            revision.by = match &thread_id {
                Some(thread_id) => thread_label(thread_id),
                None => "unrecorded".to_string(),
            };
            revision.by_thread_id = thread_id;
            out.entry(tenet_id).or_default().push(revision);
        }
    }
    Ok(out)
}

/// Each project tenet's open rewording: tenet id to when it opened.
pub(super) async fn awaiting_by_tenet(
    db: &LocalDb,
    project_id: &str,
) -> Result<std::collections::HashMap<String, i64>, String> {
    Ok(db
        .query_all(
            "SELECT tenet_id, created_at FROM tenet_revisions
              WHERE project_id = ?1 AND state = 'awaiting'",
            (project_id.to_string(),),
            |row| Ok((row.text(0)?, row.i64(1)?)),
        )
        .await
        .map_err(|error| format!("Failed to read tenet rewordings: {error}"))?
        .into_iter()
        .collect())
}
