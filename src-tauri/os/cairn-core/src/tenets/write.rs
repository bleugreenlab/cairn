//! Every write to the `tenets` table.
//!
//! Each transition validates against the row it reads inside the same write
//! transaction and refuses BEFORE it writes anything, so a refusal commits an
//! empty transaction and a concurrent writer is caught by the transaction's
//! own conflict check rather than by a second read outside it.

use cairn_common::identity::PrincipalRef;
use cairn_db::turso::params;

use super::read::row_conn;
use super::revisions::{
    awaiting_conn, close_rewording_conn, insert_revision_conn, next_revision_conn, revision_id,
    statement_unchanged_since_conn, withdraw_rewording_of_number_conn, NewRevision, RevisionState,
    AMEND_KEYS,
};
use super::{
    emit_changed, AnswerSource, TenetOrigin, TenetRow, TenetStatus, Verdict, MAX_RATIONALE_CHARS,
    MAX_STATEMENT_CHARS, OVER_LENGTH_REFUSAL, RATIONALE_OVER_LENGTH_REFUSAL,
};
use crate::execution::gates::sweep::notify_gate_evidence_changed;
use cairn_core_base::services::EventEmitter;
use cairn_core_base::storage::{DbError, DbResult, LocalDb, RowExt};

/// What a thread proposes.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Proposal {
    /// How the project does things, as the thread proposes it: one sentence.
    pub statement: String,
    /// Why, the alternatives ruled out, and where it was argued.
    pub rationale: Option<String>,
    /// The approved tenets this one replaces once it is itself approved.
    pub supersedes: Vec<i64>,
    pub origin: TenetOrigin,
}

/// Who proposes: a thread, through its own session or a task it delegated.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Proposer {
    pub project_id: String,
    /// The proposing thread's id, from `jobs.thread_id` of the proposing run.
    pub thread_id: String,
    /// The run that proposed, as its own agent principal.
    pub principal: PrincipalRef,
}

impl Proposer {
    /// The proposer behind an authenticated agent run, or the refusal for a
    /// run that acts for no thread.
    ///
    /// Lineage is `jobs.thread_id`, which a delegated task inherits from the
    /// thread that spawned it, so a thread's sub-agent proposes as its thread.
    /// A builder or coordinator working an issue carries no thread id even
    /// when a thread filed the issue: it is not the thread.
    pub async fn for_agent(
        db: &LocalDb,
        agent: &cairn_core_base::run_context::AuthenticatedAgent,
        principal: PrincipalRef,
    ) -> Result<Self, String> {
        let job_id = agent.job_id.clone();
        let lineage = db
            .query_opt(
                "SELECT j.thread_id, t.project_id
                 FROM jobs j JOIN threads t ON t.id = j.thread_id
                 WHERE j.id = ?1",
                (job_id,),
                |row| Ok((row.text(0)?, row.text(1)?)),
            )
            .await
            .map_err(|error| format!("Failed to resolve the proposing thread: {error}"))?;
        let Some((thread_id, project_id)) = lineage else {
            return Err(NON_THREAD_REFUSAL.to_string());
        };
        Ok(Self {
            project_id,
            thread_id,
            principal,
        })
    }
}

pub const NON_THREAD_REFUSAL: &str = "only a thread proposes tenets: this run acts for no thread. Ask the thread that owns this work to propose it, or put the question in your issue or PR for the operator.";

/// A tenet row as a caller builds it, before it has an id or a number. The
/// shape every insert takes, including the ruling importer's.
#[derive(Debug, Clone)]
pub struct NewTenet {
    pub project_id: String,
    pub proposing_thread_id: String,
    pub slug: Option<String>,
    pub statement: String,
    pub rationale: Option<String>,
    pub status: TenetStatus,
    pub verdict: Option<Verdict>,
    pub comment: Option<String>,
    pub answered_by: Option<PrincipalRef>,
    pub answer_source: Option<AnswerSource>,
    pub answered_at: Option<i64>,
    /// One `tenet_supersessions` row each, honored once this tenet is approved.
    pub supersedes: Vec<i64>,
    pub origin: TenetOrigin,
    pub legacy: Option<serde_json::Value>,
    pub proposer: PrincipalRef,
    pub now: i64,
}

/// Take the project's next tenet number. Must run in the same write
/// transaction as the INSERT that uses it, which is what keeps numbers unique
/// and gapless under concurrent proposals.
pub async fn allocate_number_conn(
    conn: &cairn_db::storage::TrackedConnection,
    project_id: &str,
    now: i64,
) -> DbResult<i64> {
    let mut rows = conn
        .query(
            "SELECT next_tenet_number FROM projects WHERE id = ?1",
            params![project_id],
        )
        .await?;
    let row = rows
        .next()
        .await?
        .ok_or_else(|| DbError::Row(format!("project not found: {project_id}")))?;
    let number = row.opt_i64(0)?.unwrap_or(1);
    conn.execute(
        "UPDATE projects SET next_tenet_number = ?1, updated_at = ?2 WHERE id = ?3",
        params![number + 1, now, project_id],
    )
    .await?;
    Ok(number)
}

/// Insert `tenet` under the project's next number, with its revision 1, the
/// proposal as made, returning its id and number. The caller owns the
/// transaction.
pub async fn insert_conn(
    conn: &cairn_db::storage::TrackedConnection,
    tenet: &NewTenet,
) -> DbResult<(String, i64)> {
    let number = allocate_number_conn(conn, &tenet.project_id, tenet.now).await?;
    let id = cairn_common::ids::mint_child(&tenet.project_id);
    let proposer = encode(&tenet.proposer)?;
    conn.execute(
        "INSERT INTO tenets (
            id, project_id, number, proposing_thread_id, slug, statement, status, verdict,
            comment, answered_by_json, answer_source, answered_at, origin,
            legacy_json, proposer_principal_json, created_at, updated_at, rationale,
            revision, answered_revision
         ) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12, ?13, ?14, ?15,
                   ?16, ?16, ?17, 1, CASE WHEN ?8 IS NULL THEN NULL ELSE 1 END)",
        params![
            id.as_str(),
            tenet.project_id.as_str(),
            number,
            tenet.proposing_thread_id.as_str(),
            tenet.slug.as_deref(),
            tenet.statement.as_str(),
            tenet.status.as_str(),
            tenet.verdict.map(Verdict::as_str),
            tenet.comment.as_deref(),
            tenet.answered_by.as_ref().map(encode).transpose()?,
            tenet.answer_source.map(AnswerSource::as_str),
            tenet.answered_at,
            tenet.origin.as_str(),
            tenet.legacy.as_ref().map(encode).transpose()?,
            proposer.as_str(),
            tenet.now,
            tenet.rationale.as_deref()
        ],
    )
    .await?;
    insert_revision_conn(
        conn,
        &NewRevision {
            tenet_id: &id,
            project_id: &tenet.project_id,
            revision: 1,
            statement: &tenet.statement,
            rationale: tenet.rationale.as_deref(),
            reason: None,
            state: RevisionState::Current,
            thread_id: &tenet.proposing_thread_id,
            author: &proposer,
            now: tenet.now,
            adopted_revision: None,
        },
    )
    .await?;
    for &superseded in &tenet.supersedes {
        conn.execute(
            "INSERT INTO tenet_supersessions (tenet_id, project_id, superseded_number)
             VALUES (?1, ?2, ?3)",
            params![id.as_str(), tenet.project_id.as_str(), superseded],
        )
        .await?;
    }
    if tenet.status.as_str() == "proposed" {
        let _ = cairn_db::stored_status::notifications::tenet_proposed(
            conn,
            &cairn_db::stored_status::notifications::Cause {
                source_id: &id,
                project_id: &tenet.project_id,
                job_id: None,
                turn_id: None,
                issue_id: None,
                at: tenet.now,
            },
        )
        .await?;
    }
    Ok((id, number))
}

/// A stored JSON column, with an encoding failure reported as the row error
/// it is.
fn encode<T: serde::Serialize>(value: &T) -> DbResult<String> {
    serde_json::to_string(value).map_err(|error| DbError::Row(error.to_string()))
}

/// A proposal's text as it is stored.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct Validated {
    pub statement: String,
    pub rationale: Option<String>,
    /// Ascending, each number once.
    pub supersedes: Vec<i64>,
}

/// The proposal's statement and rationale, trimmed (a blank rationale is
/// none), and what it supersedes, sorted and each named once; or the refusal
/// naming what is wrong with them.
pub(super) fn validate(proposal: &Proposal) -> Result<Validated, String> {
    let statement = proposal.statement.trim().to_string();
    if statement.is_empty() {
        return Err("a proposal needs a non-empty statement".into());
    }
    let chars = statement.chars().count();
    if chars > MAX_STATEMENT_CHARS {
        return Err(format!(
            "{OVER_LENGTH_REFUSAL} (this statement is {chars} characters; it may be at most {MAX_STATEMENT_CHARS})"
        ));
    }
    let rationale = proposal
        .rationale
        .as_deref()
        .map(str::trim)
        .filter(|rationale| !rationale.is_empty())
        .map(str::to_string);
    if let Some(rationale) = &rationale {
        let chars = rationale.chars().count();
        if chars > MAX_RATIONALE_CHARS {
            return Err(format!(
                "{RATIONALE_OVER_LENGTH_REFUSAL} (this rationale is {chars} characters)"
            ));
        }
    }
    if proposal.origin == TenetOrigin::MigratedRuling {
        return Err("migrated rulings are imported, never proposed".into());
    }
    Ok(Validated {
        statement,
        rationale,
        supersedes: normalized(&proposal.supersedes),
    })
}

fn normalized(numbers: &[i64]) -> Vec<i64> {
    let mut numbers = numbers.to_vec();
    numbers.sort_unstable();
    numbers.dedup();
    numbers
}

fn not_found(number: i64) -> String {
    format!("no tenet #{number} in this project")
}

/// `#3, #5` for a list of tenet numbers.
fn numbered(numbers: &[i64]) -> String {
    numbers
        .iter()
        .map(|number| format!("#{number}"))
        .collect::<Vec<_>>()
        .join(", ")
}

/// One refusal for each of `numbers` that is not an approved tenet still in
/// force; empty when every one is. Every number is checked, so one refusal
/// names all of them rather than the first.
async fn supersede_refusals_conn(
    conn: &cairn_db::storage::TrackedConnection,
    project_id: &str,
    numbers: &[i64],
) -> DbResult<Vec<String>> {
    let mut refusals = Vec::new();
    for &number in numbers {
        let target = row_conn(conn, project_id, number).await?;
        if let Some(refusal) = supersede_refusal(target.as_ref(), number) {
            refusals.push(refusal);
        }
    }
    Ok(refusals)
}

/// Retire `numbers`, which the caller validated in the same transaction, with
/// any rewording still waiting on one of them.
async fn mark_superseded_conn(
    conn: &cairn_db::storage::TrackedConnection,
    project_id: &str,
    numbers: &[i64],
    now: i64,
) -> DbResult<()> {
    for &number in numbers {
        withdraw_rewording_of_number_conn(conn, project_id, number, now).await?;
        conn.execute(
            "UPDATE tenets SET status = 'superseded', updated_at = ?1
             WHERE project_id = ?2 AND number = ?3 AND status = 'approved'",
            params![now, project_id, number],
        )
        .await?;
    }
    Ok(())
}

/// Why `supersedes: m` cannot be honored, or `None` when #m is an approved
/// tenet still in force.
fn supersede_refusal(target: Option<&TenetRow>, number: i64) -> Option<String> {
    match target {
        None => Some(format!(
            "supersedes: {number} names no tenet in this project"
        )),
        Some(row) if row.status == TenetStatus::Approved => None,
        Some(row) if row.status == TenetStatus::Superseded => Some(format!(
            "tenet #{number} is already superseded; supersede the tenet that replaced it instead"
        )),
        Some(row) => Some(format!(
            "tenet #{number} is {}; only an approved tenet can be superseded",
            row.status.as_str()
        )),
    }
}

/// Propose a tenet for the operator's verdict.
pub async fn propose(
    db: &LocalDb,
    emitter: &dyn EventEmitter,
    now: i64,
    proposer: &Proposer,
    proposal: Proposal,
) -> Result<TenetRow, String> {
    let Validated {
        statement,
        rationale,
        supersedes,
    } = validate(&proposal)?;
    let new = NewTenet {
        project_id: proposer.project_id.clone(),
        proposing_thread_id: proposer.thread_id.clone(),
        slug: None,
        statement,
        rationale,
        status: TenetStatus::Proposed,
        verdict: None,
        comment: None,
        answered_by: None,
        answer_source: None,
        answered_at: None,
        supersedes,
        origin: proposal.origin,
        legacy: None,
        proposer: proposer.principal.clone(),
        now,
    };
    let outcome = db
        .write(|conn| {
            let new = new.clone();
            Box::pin(async move {
                let refusals =
                    supersede_refusals_conn(conn, &new.project_id, &new.supersedes).await?;
                if !refusals.is_empty() {
                    return Ok(Err(refusals.join("; ")));
                }
                let (_, number) = insert_conn(conn, &new).await?;
                Ok(row_conn(conn, &new.project_id, number)
                    .await?
                    .ok_or_else(|| "the proposed tenet was not found after insert".to_string()))
            })
        })
        .await
        .map_err(|error| format!("Failed to propose tenet: {error}"))??;
    emit_changed(emitter, &proposer.project_id, "insert");
    Ok(outcome)
}

/// What a withdrawal took back.
#[derive(Debug, Clone, PartialEq)]
pub struct Withdrawal {
    pub tenet: TenetRow,
    /// The rewording withdrawn from an approved tenet, which itself stands;
    /// `None` when the unanswered proposal itself was withdrawn.
    pub rewording: Option<i64>,
}

/// Withdraw an unanswered proposal, or the rewording of an approved tenet
/// awaiting the operator. Only the proposing thread's lineage may.
pub async fn withdraw(
    db: &LocalDb,
    emitter: &dyn EventEmitter,
    now: i64,
    project_id: &str,
    number: i64,
    withdrawing_thread_id: &str,
) -> Result<Withdrawal, String> {
    let project_id = project_id.to_string();
    let withdrawing_thread_id = withdrawing_thread_id.to_string();
    let outcome = db
        .write(|conn| {
            let project_id = project_id.clone();
            let withdrawing_thread_id = withdrawing_thread_id.clone();
            Box::pin(async move {
                let Some(row) = row_conn(conn, &project_id, number).await? else {
                    return Ok(Err(not_found(number)));
                };
                if !super::proposer_may_act(&row.proposing_thread_id, &withdrawing_thread_id) {
                    return Ok(Err(format!(
                        "only the thread that proposed tenet #{number} can withdraw it"
                    )));
                }
                match row.status {
                    TenetStatus::Proposed => {}
                    TenetStatus::Withdrawn => {
                        return Ok(Err(format!("tenet #{number} is already withdrawn")))
                    }
                    TenetStatus::Approved => {
                        let Some((revision, _)) = awaiting_conn(conn, &row.id).await? else {
                            return Ok(Err(format!(
                                "tenet #{number} is approved and no rewording of it awaits the operator, so there is nothing to withdraw; amend it with {AMEND_KEYS}"
                            )));
                        };
                        close_rewording_conn(
                            conn,
                            &row.id,
                            revision,
                            RevisionState::Withdrawn,
                            now,
                        )
                        .await?;
                        conn.execute(
                            "UPDATE tenets SET updated_at = ?1 WHERE id = ?2",
                            params![now, row.id.as_str()],
                        )
                        .await?;
                        return Ok(Ok(Withdrawal {
                            tenet: row,
                            rewording: Some(revision),
                        }));
                    }
                    status => {
                        return Ok(Err(format!(
                            "tenet #{number} is already {}, so there is nothing to withdraw; amend its rationale with `{{reason, rationale}}` or `{{reason, addition}}`",
                            status.as_str()
                        )))
                    }
                }
                conn.execute(
                    "UPDATE tenets SET status = 'withdrawn', updated_at = ?1 WHERE id = ?2",
                    params![now, row.id.as_str()],
                )
                .await?;
                let _ = cairn_db::stored_status::notifications::tenet_closed(conn, &row.id, now)
                    .await?;
                Ok(row_conn(conn, &project_id, number)
                    .await?
                    .map(|tenet| Withdrawal {
                        tenet,
                        rewording: None,
                    })
                    .ok_or_else(|| not_found(number)))
            })
        })
        .await
        .map_err(|error| format!("Failed to withdraw tenet: {error}"))??;
    emit_changed(emitter, &project_id, "update");
    notify_gate_evidence_changed();
    Ok(outcome)
}

/// The operator's verdict on a proposal.
#[derive(Debug, Clone, PartialEq)]
pub struct Answer {
    pub verdict: Verdict,
    pub comment: Option<String>,
    /// The answering operator: a signed-in Human principal, or the desktop's
    /// Machine device identity when no one is signed in.
    pub principal: PrincipalRef,
    /// The revision the operator read: the tenet's for a proposal, the
    /// rewording's for a rewording. An answer to a wording that changed since
    /// is refused, so nothing is approved unseen.
    pub revision: i64,
}

/// A recorded verdict and what it changed.
#[derive(Debug, Clone, PartialEq)]
pub struct Answered {
    pub tenet: TenetRow,
    /// The tenets this approval superseded, ascending.
    pub superseded: Vec<i64>,
    /// The proposing thread's session, when the verdict message reached it
    /// with an urgency that wants an idle session roused (a decline).
    /// [`super::answer_and_wake`] rouses it.
    pub wake: Option<String>,
    /// The rewording this answer was given on, when it answered one rather
    /// than the proposal.
    pub rewording: Option<i64>,
}

/// Record the operator's verdict on proposal `number`, or on the rewording of
/// approved tenet `number` awaiting him.
///
/// `yes` or `your_call` approves; `no` declines. A rewording approved puts its
/// statement in force under the same number; declined, it leaves the tenet as
/// it was. Either way the tenet's status and original verdict stand, and no
/// gate changes. Approving a tenet marks
/// every tenet it supersedes superseded in the same transaction, or refuses
/// the approval, naming each one no longer in force. The
/// verdict is delivered in that transaction too (`super::verdict`): one
/// message to the proposing thread and, on approval, a comment on every issue
/// the tenet gates. A caller holding an orchestrator answers through
/// [`super::answer_and_wake`], which also rouses an idle proposer.
pub async fn answer(
    db: &LocalDb,
    emitter: &dyn EventEmitter,
    now: i64,
    project_id: &str,
    number: i64,
    answer: Answer,
) -> Result<Answered, String> {
    let source = AnswerSource::for_answerer(&answer.principal)?;
    let answered_by = serde_json::to_string(&answer.principal).map_err(|e| e.to_string())?;
    let comment = answer
        .comment
        .as_deref()
        .map(str::trim)
        .filter(|comment| !comment.is_empty())
        .map(str::to_string);
    let project_id = project_id.to_string();
    let verdict = answer.verdict;
    let revision = answer.revision;
    let outcome = db
        .write(|conn| {
            let project_id = project_id.clone();
            let answered_by = answered_by.clone();
            let comment = comment.clone();
            Box::pin(async move {
                let Some(row) = row_conn(conn, &project_id, number).await? else {
                    return Ok(Err(not_found(number)));
                };
                match row.status {
                    TenetStatus::Proposed => {}
                    TenetStatus::Withdrawn => {
                        return Ok(Err(format!(
                            "tenet #{number} was withdrawn by its thread; there is nothing to answer"
                        )))
                    }
                    TenetStatus::Approved if awaiting_conn(conn, &row.id).await?.is_some() => {
                        return answer_rewording_conn(
                            conn,
                            &row,
                            &RewordingAnswer {
                                verdict,
                                revision,
                                comment: comment.as_deref(),
                                answered_by: &answered_by,
                                source,
                                now,
                            },
                        )
                        .await
                        .map(|answered| answered.map(|answered| (answered, 0)));
                    }
                    _ => {
                        return Ok(Err(format!(
                            "tenet #{number} is already {}; a verdict is given once",
                            row.status.as_str()
                        )))
                    }
                }
                // The operator answers the wording he read: a statement that
                // changed since, even one changed back, refuses the answer. A
                // rationale amended since does not, and `answered_revision`
                // records what he saw.
                match statement_unchanged_since_conn(conn, &row.id, revision).await? {
                    Some(true) => {}
                    Some(false) => {
                        return Ok(Err(format!(
                            "tenet #{number} was reworded while you read it (revision {revision} is now revision {}); read the new wording and answer again",
                            row.revision
                        )))
                    }
                    None => {
                        return Ok(Err(format!(
                            "tenet #{number} has no revision {revision}; it is at revision {}",
                            row.revision
                        )))
                    }
                }
                let status = verdict.status();
                let superseded = if status == TenetStatus::Approved {
                    let refusals =
                        supersede_refusals_conn(conn, &project_id, &row.supersedes).await?;
                    if !refusals.is_empty() {
                        return Ok(Err(format!(
                            "tenet #{number} supersedes {}, but approving it now cannot: {}. Answer no, or ask the thread to withdraw it and propose again",
                            numbered(&row.supersedes),
                            refusals.join("; ")
                        )));
                    }
                    mark_superseded_conn(conn, &project_id, &row.supersedes, now).await?;
                    row.supersedes.clone()
                } else {
                    Vec::new()
                };
                conn.execute(
                    "UPDATE tenets
                     SET status = ?1, verdict = ?2, comment = ?3, answered_by_json = ?4,
                         answer_source = ?5, answered_at = ?6, updated_at = ?6,
                         answered_revision = ?8
                     WHERE id = ?7 AND status = 'proposed'",
                    params![
                        status.as_str(),
                        verdict.as_str(),
                        comment.as_deref(),
                        answered_by.as_str(),
                        source.as_str(),
                        now,
                        row.id.as_str(),
                        revision
                    ],
                )
                .await?;
                let _ = cairn_db::stored_status::notifications::tenet_closed(conn, &row.id, now)
                    .await?;
                let tenet = row_conn(conn, &project_id, number)
                    .await?
                    .ok_or_else(|| DbError::Row(not_found(number)))?;
                let delivered =
                    super::verdict::deliver_conn(conn, &tenet, &superseded, now).await?;
                Ok(Ok((
                    Answered {
                        tenet,
                        superseded,
                        wake: delivered.wake,
                        rewording: None,
                    },
                    delivered.comments,
                )))
            })
        })
        .await
        .map_err(|error| format!("Failed to record the verdict: {error}"))??;
    let (outcome, comments) = outcome;
    emit_changed(emitter, &project_id, "update");
    if comments > 0 {
        if let Err(error) = emitter.emit(
            "db-change",
            serde_json::json!({"table": "comments", "action": "insert"}),
        ) {
            tracing::warn!(%error, "failed to emit comments db-change notification");
        }
    }
    notify_gate_evidence_changed();
    Ok(outcome)
}

/// The operator's answer to a rewording, inside the answering transaction.
struct RewordingAnswer<'a> {
    verdict: Verdict,
    revision: i64,
    comment: Option<&'a str>,
    answered_by: &'a str,
    source: AnswerSource,
    now: i64,
}

/// Answer the rewording awaiting the operator on approved tenet `row`.
///
/// Approved, the rewording keeps its snapshot as `approved`, and a new current
/// revision adopting it carries its statement with the rationale in force now
/// (the thread may have amended it while the rewording waited), so the
/// revisions in force stay in revision order. The tenet's stored vector is
/// dropped so the next judgement embeds the new wording. Declined, it is kept as declined
/// and the tenet is untouched. The tenet's status and original verdict stand
/// either way, so no gate changes and no gated issue is told anything.
async fn answer_rewording_conn(
    conn: &cairn_db::storage::TrackedConnection,
    row: &TenetRow,
    answer: &RewordingAnswer<'_>,
) -> DbResult<Result<Answered, String>> {
    let number = row.number;
    let Some((awaiting, proposed)) = awaiting_conn(conn, &row.id).await? else {
        return Ok(Err(format!(
            "tenet #{number} is already approved; a verdict is given once"
        )));
    };
    if answer.revision != awaiting {
        return Ok(Err(format!(
            "tenet #{number} was reworded again while you read it (revision {} is now revision {awaiting}); read the new wording and answer again",
            answer.revision
        )));
    }
    let id = revision_id(&row.id, awaiting);
    let approved = answer.verdict.status() == TenetStatus::Approved;
    let state = if approved {
        RevisionState::Approved
    } else {
        RevisionState::Declined
    };
    conn.execute(
        "UPDATE tenet_revisions
            SET state = ?1, verdict = ?2, comment = ?3, answered_by_json = ?4,
                answer_source = ?5, answered_at = ?6, closed_at = ?6
          WHERE id = ?7 AND state = 'awaiting'",
        params![
            state.as_str(),
            answer.verdict.as_str(),
            answer.comment,
            answer.answered_by,
            answer.source.as_str(),
            answer.now,
            id.as_str()
        ],
    )
    .await?;
    let _ = cairn_db::stored_status::notifications::tenet_closed(conn, &id, answer.now).await?;
    let previous = row.statement.clone();
    if approved {
        let mut rows = conn
            .query(
                "SELECT reason, thread_id, author_principal_json FROM tenet_revisions WHERE id = ?1",
                params![id.as_str()],
            )
            .await?;
        let (reason, thread_id, author) = match rows.next().await? {
            Some(found) => (
                found.opt_text(0)?,
                found
                    .opt_text(1)?
                    .unwrap_or_else(|| row.proposing_thread_id.clone()),
                found.opt_text(2)?.unwrap_or_default(),
            ),
            None => return Err(DbError::Row(format!("tenet revision {id} vanished"))),
        };
        drop(rows);
        conn.execute(
            "UPDATE tenet_revisions SET state = 'past'
              WHERE tenet_id = ?1 AND state = 'current'",
            params![row.id.as_str()],
        )
        .await?;
        let adopting = next_revision_conn(conn, &row.id).await?;
        insert_revision_conn(
            conn,
            &NewRevision {
                tenet_id: &row.id,
                project_id: &row.project_id,
                revision: adopting,
                statement: &proposed,
                rationale: row.rationale.as_deref(),
                reason: reason.as_deref(),
                state: RevisionState::Current,
                thread_id: &thread_id,
                author: &author,
                now: answer.now,
                adopted_revision: Some(awaiting),
            },
        )
        .await?;
        conn.execute(
            "UPDATE tenets SET statement = ?1, revision = ?2, updated_at = ?3 WHERE id = ?4",
            params![proposed.as_str(), adopting, answer.now, row.id.as_str()],
        )
        .await?;
        // The stored vector embeds the statement it replaced.
        if let Some(key) = cairn_core_base::storage::query_opt_text_conn(
            conn,
            "SELECT key FROM projects WHERE id = ?1",
            params![row.project_id.as_str()],
        )
        .await?
        {
            conn.execute(
                "DELETE FROM resource_embeddings WHERE uri = ?1",
                params![super::tenet_uri(&key, number)],
            )
            .await?;
        }
    } else {
        conn.execute(
            "UPDATE tenets SET updated_at = ?1 WHERE id = ?2",
            params![answer.now, row.id.as_str()],
        )
        .await?;
    }
    let tenet = row_conn(conn, &row.project_id, number)
        .await?
        .ok_or_else(|| DbError::Row(not_found(number)))?;
    let delivered = super::verdict::deliver_rewording_conn(
        conn,
        &tenet,
        &super::verdict::Rewording {
            revision: awaiting,
            proposed: &proposed,
            previous: &previous,
            verdict: answer.verdict,
            comment: answer.comment,
            answered_by: answer.answered_by,
            source: answer.source,
        },
    )
    .await?;
    Ok(Ok(Answered {
        tenet,
        superseded: Vec::new(),
        wake: delivered.wake,
        rewording: Some(awaiting),
    }))
}

/// The operator's record that approved tenet `number` also supersedes
/// `numbers`, which its proposal did not name.
///
/// A replacement can end a rule its proposal missed, such as one that existed
/// only to work around the mechanism the replacement removed. Each of
/// `numbers` meets the rules a proposal's `supersedes` meets, all checked
/// before anything is written, and becomes superseded at once, because the
/// successor is already in force. Only the operator adds one, exactly as only
/// the operator approves; each added row records who added it and when.
pub async fn add_supersedes(
    db: &LocalDb,
    emitter: &dyn EventEmitter,
    now: i64,
    project_id: &str,
    number: i64,
    numbers: &[i64],
    principal: &PrincipalRef,
) -> Result<TenetRow, String> {
    AnswerSource::for_answerer(principal)?;
    let added_by = encode(principal).map_err(|error| error.to_string())?;
    let numbers = normalized(numbers);
    if numbers.is_empty() {
        return Err("name at least one tenet for this one to supersede".into());
    }
    if numbers.contains(&number) {
        return Err(format!("tenet #{number} cannot supersede itself"));
    }
    let project_id = project_id.to_string();
    let outcome = db
        .write(|conn| {
            let project_id = project_id.clone();
            let added_by = added_by.clone();
            let numbers = numbers.clone();
            Box::pin(async move {
                let Some(row) = row_conn(conn, &project_id, number).await? else {
                    return Ok(Err(not_found(number)));
                };
                if row.status != TenetStatus::Approved {
                    return Ok(Err(format!(
                        "tenet #{number} is {}; only an approved tenet in force takes on more tenets to supersede. A proposal names every tenet it replaces in `supersedes`",
                        row.status.as_str()
                    )));
                }
                let refusals = supersede_refusals_conn(conn, &project_id, &numbers).await?;
                if !refusals.is_empty() {
                    return Ok(Err(refusals.join("; ")));
                }
                for &superseded in &numbers {
                    conn.execute(
                        "INSERT INTO tenet_supersessions
                           (tenet_id, project_id, superseded_number, added_by_json, added_at)
                         VALUES (?1, ?2, ?3, ?4, ?5)",
                        params![
                            row.id.as_str(),
                            project_id.as_str(),
                            superseded,
                            added_by.as_str(),
                            now
                        ],
                    )
                    .await?;
                }
                mark_superseded_conn(conn, &project_id, &numbers, now).await?;
                Ok(row_conn(conn, &project_id, number)
                    .await?
                    .ok_or_else(|| not_found(number)))
            })
        })
        .await
        .map_err(|error| format!("Failed to record the supersession: {error}"))??;
    emit_changed(emitter, &project_id, "update");
    notify_gate_evidence_changed();
    Ok(outcome)
}

/// What deleting thread `thread_id` does to its tenets, inside the delete's
/// own transaction.
///
/// A tenet with a verdict is durable project history: what the operator
/// decided outlives the thread that asked. So a thread holding any approved,
/// declined, or superseded tenet is not deletable, and the refusal says to
/// close it instead, which keeps its session dormant and its tenets in force.
/// Its unanswered and withdrawn proposals carry no decision; they are deleted
/// with it. The caller announces the removal after its transaction commits.
pub(crate) async fn release_deleted_thread_conn(
    conn: &cairn_db::storage::TrackedConnection,
    thread_id: &str,
) -> DbResult<ReleasedTenets> {
    let mut rows = conn
        .query(
            "SELECT number, status, project_id FROM tenets WHERE proposing_thread_id = ?1 ORDER BY number",
            params![thread_id],
        )
        .await?;
    let mut held = Vec::new();
    let mut released = ReleasedTenets::default();
    while let Some(row) = rows.next().await? {
        let number = row.i64(0)?;
        let status = TenetStatus::parse(&row.text(1)?);
        released.project_id = Some(row.text(2)?);
        if status.is_some_and(TenetStatus::has_verdict) {
            held.push(format!("#{number}"));
        }
        if status == Some(TenetStatus::Proposed) {
            released.pending += 1;
        }
        released.removed += 1;
    }
    drop(rows);
    if !held.is_empty() {
        return Err(DbError::Row(format!(
            "this thread's tenets {} carry the operator's verdicts and are project history; close the thread instead of deleting it",
            held.join(", ")
        )));
    }
    for table in ["tenet_supersessions", "tenet_revisions"] {
        conn.execute(
            &format!(
                "DELETE FROM {table}
                 WHERE tenet_id IN (SELECT id FROM tenets WHERE proposing_thread_id = ?1)"
            ),
            params![thread_id],
        )
        .await?;
    }
    conn.execute(
        "DELETE FROM tenets WHERE proposing_thread_id = ?1",
        params![thread_id],
    )
    .await?;
    Ok(released)
}

/// What a thread deletion took from the tenets table.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub(crate) struct ReleasedTenets {
    /// Every row removed, unanswered and withdrawn alike.
    pub removed: usize,
    /// The unanswered ones, each of which a gate may have named.
    pub pending: usize,
    /// The project the removed rows belonged to; set whenever `removed > 0`.
    pub project_id: Option<String>,
}

impl ReleasedTenets {
    /// Announce the removal, after the deleting transaction has committed.
    pub(crate) fn announce(self, emitter: &dyn EventEmitter) {
        if let Some(project_id) = self.project_id.as_deref() {
            emit_changed(emitter, project_id, "delete");
        }
        if self.pending > 0 {
            // A gate naming one of those proposals now names nothing.
            notify_gate_evidence_changed();
        }
    }
}
