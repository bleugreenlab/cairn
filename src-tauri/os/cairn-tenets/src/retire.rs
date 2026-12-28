use cairn_attention::runtime::RecipientHost;
use cairn_common::identity::PrincipalRef;
use cairn_db::turso::params;

use super::read::row_conn;
use super::revisions::{
    awaiting_conn, insert_revision_conn, next_revision_conn, NewRevision, RevisionState,
    MAX_REASON_CHARS,
};
use super::write::{Answered, RewordingAnswer};
use super::{emit_changed, TenetRow, TenetStatus};
use cairn_core_base::services::EventEmitter;
use cairn_core_base::storage::{DbError, DbResult, LocalDb, RowExt};

pub(super) struct AwaitingRetirement {
    pub revision: i64,
    pub reason: Option<String>,
    pub thread_id: Option<String>,
}

pub(super) async fn awaiting_retirement_conn(
    conn: &cairn_db::storage::TrackedConnection,
    tenet_id: &str,
) -> DbResult<Option<AwaitingRetirement>> {
    let mut rows = conn
        .query(
            "SELECT revision, reason, thread_id FROM tenet_revisions
              WHERE tenet_id = ?1 AND state = 'awaiting' AND proposed_retire = 1",
            params![tenet_id],
        )
        .await?;
    Ok(match rows.next().await? {
        Some(row) => Some(AwaitingRetirement {
            revision: row.i64(0)?,
            reason: row.opt_text(1)?,
            thread_id: row.opt_text(2)?,
        }),
        None => None,
    })
}

pub async fn retired_at_conn(
    conn: &cairn_db::storage::TrackedConnection,
    tenet_id: &str,
) -> DbResult<Option<i64>> {
    let mut rows = conn
        .query(
            "SELECT answered_at FROM tenet_revisions
              WHERE tenet_id = ?1 AND state = 'approved' AND proposed_retire = 1",
            params![tenet_id],
        )
        .await?;
    match rows.next().await? {
        Some(row) => row.opt_i64(0),
        None => Ok(None),
    }
}

pub(super) fn retirement_waits_refusal(number: i64, revision: i64) -> String {
    format!(
        "a retirement of tenet #{number} awaits the operator (revision {revision}), and one change waits at a time; the thread that asked or the proposing thread withdraws it with `{{withdraw:true}}` first"
    )
}

fn valid_reason(reason: &str) -> Result<String, String> {
    let reason = reason.split_whitespace().collect::<Vec<_>>().join(" ");
    if reason.is_empty() {
        return Err(
            "retiring a tenet needs a `reason`: one line on why it no longer belongs among the rules in force, which the operator reads before answering"
                .into(),
        );
    }
    let chars = reason.chars().count();
    if chars > MAX_REASON_CHARS {
        return Err(format!(
            "a retirement's reason is one line (at most {MAX_REASON_CHARS} characters; this one is {chars})"
        ));
    }
    Ok(reason)
}

fn status_refusal(row: &TenetRow) -> Option<String> {
    let number = row.number;
    match row.status {
        TenetStatus::Approved => None,
        TenetStatus::Proposed => Some(format!(
            "tenet #{number} awaits its verdict, so there is no rule in force to retire; its proposing thread withdraws it with `{{withdraw:true}}`"
        )),
        TenetStatus::Retired => Some(format!("tenet #{number} is already retired")),
        TenetStatus::Superseded => Some(format!(
            "tenet #{number} is superseded, so it is no longer in force and there is nothing to retire"
        )),
        TenetStatus::Declined | TenetStatus::Withdrawn => Some(format!(
            "tenet #{number} is {}, so it was never in force and there is nothing to retire",
            row.status.as_str()
        )),
    }
}

#[allow(clippy::too_many_arguments)]
pub async fn propose_retirement(
    db: &LocalDb,
    emitter: &dyn EventEmitter,
    now: i64,
    project_id: &str,
    number: i64,
    thread_id: &str,
    principal: &PrincipalRef,
    reason: &str,
) -> Result<i64, String> {
    let reason = valid_reason(reason)?;
    let author = serde_json::to_string(principal).map_err(|error| error.to_string())?;
    let project_id = project_id.to_string();
    let thread_id = thread_id.to_string();
    let revision = db
        .write(|conn| {
            let project_id = project_id.clone();
            let thread_id = thread_id.clone();
            let author = author.clone();
            let reason = reason.clone();
            Box::pin(async move {
                let Some(row) = row_conn(conn, &project_id, number).await? else {
                    return Ok(Err(format!("no tenet #{number} in this project")));
                };
                if let Some(refusal) = status_refusal(&row) {
                    return Ok(Err(refusal));
                }
                if let Some(waiting) = awaiting_retirement_conn(conn, &row.id).await? {
                    return Ok(Err(format!(
                        "a retirement of tenet #{number} already awaits the operator (revision {})",
                        waiting.revision
                    )));
                }
                if let Some((waiting, _)) = awaiting_conn(conn, &row.id).await? {
                    return Ok(Err(format!(
                        "a rewording or Root change of tenet #{number} awaits the operator (revision {waiting}), and one change waits at a time; the thread that asked or the proposing thread withdraws it with `{{withdraw:true}}` first"
                    )));
                }
                let revision = next_revision_conn(conn, &row.id).await?;
                let id = insert_revision_conn(
                    conn,
                    &NewRevision {
                        tenet_id: &row.id,
                        project_id: &project_id,
                        revision,
                        statement: &row.statement,
                        rationale: row.rationale.as_deref(),
                        reason: Some(&reason),
                        state: RevisionState::Awaiting,
                        thread_id: &thread_id,
                        author: &author,
                        now,
                        adopted_revision: None,
                        proposed_root: None,
                        proposed_retire: true,
                    },
                )
                .await?;
                let detail = serde_json::json!({
                    "number": number,
                    "revision": revision,
                    "statement": row.statement,
                    "retire": true,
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
                Ok(Ok(revision))
            })
        })
        .await
        .map_err(|error| format!("Failed to propose the retirement: {error}"))??;
    emit_changed(emitter, &project_id, "update");
    Ok(revision)
}

pub(super) async fn settle_conn(
    conn: &cairn_db::storage::TrackedConnection,
    recipients: &dyn RecipientHost,
    row: &TenetRow,
    asked: &AwaitingRetirement,
    answer: &RewordingAnswer<'_>,
) -> DbResult<Answered> {
    let approved = answer.verdict.status() == TenetStatus::Approved;
    let status = if approved {
        TenetStatus::Retired
    } else {
        TenetStatus::Approved
    };
    conn.execute(
        "UPDATE tenets SET status = ?1, updated_at = ?2,
                needs_subtree_review_at = CASE WHEN ?1 = 'retired' THEN NULL ELSE needs_subtree_review_at END,
                subtree_review_cause_tenet_id = CASE WHEN ?1 = 'retired' THEN NULL ELSE subtree_review_cause_tenet_id END
          WHERE id = ?3 AND status = 'approved'",
        params![status.as_str(), answer.now, row.id.as_str()],
    )
    .await?;
    let tenet = row_conn(conn, &row.project_id, row.number)
        .await?
        .ok_or_else(|| DbError::Row(format!("tenet #{} vanished", row.number)))?;
    let cascade_wakes = if approved {
        let cascades = super::cascade::on_retired_conn(conn, &tenet, answer.now).await?;
        super::cascade::wake_conn(
            conn,
            recipients,
            &row.project_id,
            super::cascade::Trigger::Retired,
            &cascades,
        )
        .await?
    } else {
        Vec::new()
    };
    let (wake, requester_wake) =
        super::verdict::deliver_retirement_conn(conn, recipients, &tenet, asked, answer).await?;
    Ok(Answered {
        tenet,
        superseded: Vec::new(),
        wake,
        rewording: Some(asked.revision),
        cascade_wakes,
        requester_wake,
    })
}
