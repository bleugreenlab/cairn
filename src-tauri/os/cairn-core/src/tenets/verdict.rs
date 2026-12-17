//! What the operator's verdict tells the work it was asked about.
//!
//! A verdict reaches two audiences, in the same transaction that records it,
//! so neither can be lost or doubled:
//!
//! - the proposing thread gets one system direct message, keyed
//!   `tenet-verdict:<id>`: the verdict, the statement and its rationale, the
//!   comment, and what it gated. Every verdict steers the thread awake: the
//!   thread proposed the rule and is the one that must act on the answer,
//!   and an approval of a tenet that gates nothing has no other signal.
//! - every issue an approved tenet releases gets a comment naming the decision,
//!   so the planner that starts on release reads what the operator decided
//!   from the issue it works. The comment's id is derived from the tenet and
//!   the issue, so it is written once per pair however many paths reach it:
//!   here for the gates that exist when the verdict is given, and in the gate
//!   sweep, before release, for a gate that names an already-approved tenet
//!   (a later filing of the same plan, a re-gate, or a filing racing the
//!   answer).

use cairn_db::turso::params;

use super::read::answerer_label;
use super::{tenet_uri, AnswerSource, TenetRow, TenetStatus, Verdict, TENET_GATE_FACT};
use crate::messages::queued::DeliveryUrgency;
use cairn_core_base::storage::{DbResult, RowExt};

/// What delivering a verdict wrote.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub(super) struct Delivered {
    /// The proposing thread's session job, to rouse when the message reached
    /// it.
    pub wake: Option<String>,
    /// How many gated issues got the approval comment.
    pub comments: usize,
}

fn verdict_key(tenet_id: &str) -> String {
    format!("tenet-verdict:{tenet_id}")
}

/// The key of the verdict on a tenet's rewording: one message per revision.
fn rewording_key(tenet_id: &str, revision: i64) -> String {
    format!("tenet-verdict:{tenet_id}:r{revision}")
}

/// The id of a verdict message: a UUID derived from its key, so the message
/// row itself records that the verdict was delivered.
fn message_id(key: &str) -> String {
    use sha2::{Digest, Sha256};
    let digest = Sha256::digest(key.as_bytes());
    let mut bytes = [0u8; 16];
    bytes.copy_from_slice(&digest[..16]);
    uuid::Builder::from_custom_bytes(bytes)
        .into_uuid()
        .to_string()
}

/// The id of tenet `tenet_id`'s decision comment on `issue_id`: a UUID derived
/// from the pair so the comment row itself records that the decision was delivered.
fn decision_comment_id(tenet_id: &str, issue_id: &str) -> String {
    use sha2::{Digest, Sha256};
    let digest = Sha256::digest(format!("tenet-decision:{tenet_id}:{issue_id}").as_bytes());
    let mut bytes = [0u8; 16];
    bytes.copy_from_slice(&digest[..16]);
    uuid::Builder::from_random_bytes(bytes)
        .into_uuid()
        .to_string()
}

/// Write approved tenet `tenet`'s decision comment on `issue_id` unless it is
/// already there, inside the caller's transaction. Returns whether it wrote.
/// A tenet without an approval in force has no decision to deliver.
pub(crate) async fn ensure_decision_comment_conn(
    conn: &cairn_db::storage::TrackedConnection,
    tenet: &TenetRow,
    issue_id: &str,
    now: i64,
) -> DbResult<bool> {
    if !matches!(
        tenet.status,
        TenetStatus::Approved | TenetStatus::Superseded
    ) {
        return Ok(false);
    }
    let id = decision_comment_id(&tenet.id, issue_id);
    if cairn_core_base::storage::query_opt_text_conn(
        conn,
        "SELECT id FROM comments WHERE id = ?1",
        params![id.as_str()],
    )
    .await?
    .is_some()
    {
        return Ok(false);
    }
    let label = answerer_label(tenet.answer_source, tenet.answered_by.as_ref())
        .unwrap_or_else(|| "unattributed".to_string());
    cairn_core_base::issues::comments::insert_conn(
        conn,
        &id,
        issue_id,
        &approval_comment(tenet, &label),
        &crate::models::CommentSource::User.to_string(),
        now,
    )
    .await?;
    Ok(true)
}

/// [`ensure_decision_comment_conn`] for the tenet a `tenet_verdict` clause
/// names, in the database that holds the gated issue. Returns whether it
/// wrote; a tenet this database cannot see delivers nothing.
pub(crate) async fn ensure_decision_comment(
    db: &cairn_core_base::storage::LocalDb,
    clause: &crate::routes::TriggerClause,
    issue_id: &str,
    now: i64,
) -> Result<bool, String> {
    let Some(Ok((project, number))) = clause
        .get("tenet")
        .and_then(serde_json::Value::as_str)
        .map(crate::execution::gates::vocabulary::parse_tenet_uri)
    else {
        return Ok(false);
    };
    let issue_id = issue_id.to_string();
    db.write(move |conn| {
        let project = project.clone();
        let issue_id = issue_id.clone();
        Box::pin(async move {
            match super::lookup_conn(conn, &project, number).await? {
                super::TenetLookup::Found(tenet) => {
                    ensure_decision_comment_conn(conn, &tenet, &issue_id, now).await
                }
                _ => Ok(false),
            }
        })
    })
    .await
    .map_err(|error| format!("Failed to deliver the tenet's decision: {error}"))
}

/// One execution held on the tenet, by issue.
struct Gated {
    issue_id: String,
    issue_uri: String,
    exec_seq: Option<i64>,
}

async fn gated_conn(
    conn: &cairn_db::storage::TrackedConnection,
    uri: &str,
) -> DbResult<Vec<Gated>> {
    let mut rows = conn
        .query(
            "SELECT e.issue_id, e.seq FROM execution_gates g
               JOIN executions e ON e.id = g.execution_id
              WHERE json_extract(g.predicate_json, '$.fact') = ?1
                AND json_extract(g.predicate_json, '$.tenet') = ?2
                AND e.issue_id IS NOT NULL
              ORDER BY e.started_at, e.seq",
            params![TENET_GATE_FACT, uri],
        )
        .await?;
    let mut found = Vec::new();
    while let Some(row) = rows.next().await? {
        found.push((row.text(0)?, row.opt_i64(1)?));
    }
    drop(rows);
    let mut gated = Vec::with_capacity(found.len());
    for (issue_id, exec_seq) in found {
        let issue_uri = crate::issues::relations::issue_uri_for_id(conn, &issue_id).await?;
        gated.push(Gated {
            issue_id,
            issue_uri,
            exec_seq,
        });
    }
    Ok(gated)
}

/// The approval comment a gated issue gets: the statement in the headline,
/// its rationale beneath it.
fn approval_comment(tenet: &TenetRow, label: &str) -> String {
    let mut lines = vec![format!(
        "Tenet #{} approved by the operator ({label}): {}",
        tenet.number, tenet.statement
    )];
    if let Some(rationale) = &tenet.rationale {
        lines.push(format!("Rationale: {rationale}"));
    }
    lines.push(format!(
        "Comment: {}.",
        tenet.comment.as_deref().unwrap_or("none")
    ));
    lines.join("\n")
}

fn verdict_message(
    tenet: &TenetRow,
    uri: &str,
    label: &str,
    superseded: &[i64],
    gated: &[Gated],
) -> String {
    let number = tenet.number;
    let approved = tenet.status != TenetStatus::Declined;
    let verdict = match tenet.verdict {
        Some(Verdict::YourCall) => "approved it as your call, trusting your judgment",
        Some(Verdict::Yes) => "approved it: yes",
        _ => "declined it: no",
    };
    let mut lines = vec![
        format!("The operator ({label}) answered tenet #{number} ({uri}): {verdict}."),
        format!("Statement: {}", tenet.statement),
    ];
    if let Some(rationale) = &tenet.rationale {
        lines.push(format!("Rationale: {rationale}"));
    }
    lines.push(format!(
        "Comment: {}",
        tenet.comment.as_deref().unwrap_or("none")
    ));
    match superseded {
        [] => {}
        [previous] => lines.push(format!(
            "It supersedes tenet #{previous}, which is no longer in force."
        )),
        several => {
            let numbers: Vec<String> = several.iter().map(|n| format!("#{n}")).collect();
            lines.push(format!(
                "It supersedes tenets {}, which are no longer in force.",
                numbers.join(", ")
            ));
        }
    }
    if gated.is_empty() {
        lines.push("It gated no filing.".to_string());
    } else {
        let gates: Vec<String> = gated
            .iter()
            .map(|gate| match gate.exec_seq {
                Some(seq) => format!("{}/executions/{seq}", gate.issue_uri),
                None => gate.issue_uri.clone(),
            })
            .collect();
        lines.push(if approved {
            format!(
                "It gated {}: each starts once its other gates are met, and its issue carries \
                 this decision as a comment.",
                gates.join(", ")
            )
        } else {
            format!(
                "It gated {}: each stays held, and its foreclosure names your exits.",
                gates.join(", ")
            )
        });
    }
    lines.join("\n")
}

/// Deliver an answered tenet's verdict inside the transaction that recorded
/// it. A proposing thread that cannot be addressed (closed, or with no run to
/// address yet) does not fail the verdict: the operator's answer stands, and
/// the thread reads it from the tenet when it next runs.
pub(super) async fn deliver_conn(
    conn: &cairn_db::storage::TrackedConnection,
    tenet: &TenetRow,
    superseded: &[i64],
    now: i64,
) -> DbResult<Delivered> {
    let mut delivered = Delivered::default();
    let mut rows = conn
        .query(
            "SELECT key FROM projects WHERE id = ?1",
            params![tenet.project_id.as_str()],
        )
        .await?;
    let Some(project_key) = rows.next().await?.map(|row| row.text(0)).transpose()? else {
        return Ok(delivered);
    };
    drop(rows);
    let uri = tenet_uri(&project_key, tenet.number);
    let label = answerer_label(tenet.answer_source, tenet.answered_by.as_ref())
        .unwrap_or_else(|| "unattributed".to_string());
    let gated = gated_conn(conn, &uri).await?;

    for gate in &gated {
        if ensure_decision_comment_conn(conn, tenet, &gate.issue_id, now).await? {
            delivered.comments += 1;
        }
    }

    delivered.wake = message_proposer_conn(
        conn,
        tenet,
        &uri,
        &verdict_message(tenet, &uri, &label, superseded, &gated),
        &verdict_key(&tenet.id),
    )
    .await?;
    Ok(delivered)
}

/// Send `body` to `tenet`'s proposing thread once, keyed `key`, steering it
/// awake. Returns the thread's session when the message reached it. A thread
/// that cannot be addressed does not fail the verdict: it reads the answer
/// from the tenet when it next runs.
async fn message_proposer_conn(
    conn: &cairn_db::storage::TrackedConnection,
    tenet: &TenetRow,
    uri: &str,
    body: &str,
    key: &str,
) -> DbResult<Option<String>> {
    let message_id = message_id(key);
    if cairn_core_base::storage::query_opt_text_conn(
        conn,
        "SELECT id FROM messages WHERE id = ?1",
        params![message_id.as_str()],
    )
    .await?
    .is_some()
    {
        return Ok(None);
    }
    let active = crate::threads::thread_status_conn(conn, &tenet.proposing_thread_id)
        .await?
        .is_some_and(|status| status.is_active());
    if !active {
        log::info!(
            "tenet {uri} was answered, but its proposing thread is closed; the verdict waits on the tenet"
        );
        return Ok(None);
    }
    let session =
        crate::threads::ensure_thread_session_conn(conn, &tenet.proposing_thread_id, None).await?;
    let Some(run) = cairn_core_base::storage::query_opt_text_conn(
        conn,
        "SELECT id FROM runs WHERE job_id = ?1 ORDER BY created_at DESC, id DESC LIMIT 1",
        params![session.as_str()],
    )
    .await?
    else {
        log::warn!(
            "tenet {uri} was answered, but its proposing thread's session has no run to address; the verdict waits on the tenet"
        );
        return Ok(None);
    };
    cairn_attention::direct::insert_system_direct_push_with_message_id_conn(
        conn,
        &session,
        &run,
        body,
        DeliveryUrgency::Steer,
        Some(key),
        &message_id,
    )
    .await?;
    Ok(Some(session))
}

/// The operator's answer to a rewording of an approved tenet.
pub(super) struct Rewording<'a> {
    pub revision: i64,
    pub proposed: &'a str,
    /// The wording in force when the operator answered.
    pub previous: &'a str,
    pub verdict: Verdict,
    pub comment: Option<&'a str>,
    pub answered_by: &'a str,
    pub source: AnswerSource,
}

/// Tell `tenet`'s proposing thread how the operator answered its rewording,
/// inside the transaction that recorded the answer. Gated issues hear
/// nothing: the tenet was approved before and is approved still, so nothing
/// was released.
pub(super) async fn deliver_rewording_conn(
    conn: &cairn_db::storage::TrackedConnection,
    tenet: &TenetRow,
    rewording: &Rewording<'_>,
) -> DbResult<Delivered> {
    let Some(project_key) = cairn_core_base::storage::query_opt_text_conn(
        conn,
        "SELECT key FROM projects WHERE id = ?1",
        params![tenet.project_id.as_str()],
    )
    .await?
    else {
        return Ok(Delivered::default());
    };
    let uri = tenet_uri(&project_key, tenet.number);
    let principal = serde_json::from_str(rewording.answered_by).ok();
    let label = answerer_label(Some(rewording.source), principal.as_ref())
        .unwrap_or_else(|| "unattributed".to_string());
    let number = tenet.number;
    let revision = rewording.revision;
    let mut lines = vec![match rewording.verdict {
        Verdict::No => format!(
            "The operator ({label}) declined your rewording of tenet #{number} ({uri}, revision {revision}): no. The approved wording stays in force."
        ),
        Verdict::Yes => format!(
            "The operator ({label}) approved your rewording of tenet #{number} ({uri}, revision {revision}): yes. It is in force under the same number."
        ),
        Verdict::YourCall => format!(
            "The operator ({label}) approved your rewording of tenet #{number} ({uri}, revision {revision}) as your call, trusting your judgment. It is in force under the same number."
        ),
    }];
    match rewording.verdict {
        Verdict::No => {
            lines.push(format!("In force: {}", rewording.previous));
            lines.push(format!("Declined: {}", rewording.proposed));
        }
        _ => {
            lines.push(format!("Now: {}", rewording.proposed));
            lines.push(format!("Was: {}", rewording.previous));
        }
    }
    lines.push(format!("Comment: {}", rewording.comment.unwrap_or("none")));
    Ok(Delivered {
        wake: message_proposer_conn(
            conn,
            tenet,
            &uri,
            &lines.join("\n"),
            &rewording_key(&tenet.id, revision),
        )
        .await?,
        comments: 0,
    })
}
