use cairn_db::turso::params;

use crate::tenets::read::row_conn;
use cairn_core_base::services::EventEmitter;
use cairn_core_base::storage::{DbResult, LocalDb, RowExt};

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Dismissal {
    pub source_uri: String,
    pub reason: String,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Dismissed {
    pub number: i64,
    pub source_uri: String,
    pub sign: String,
    pub already_counted: bool,
}

pub const EMPTY_REASON_REFUSAL: &str =
    "a dismissal needs a reason: why the tenet stands, that is, how the judge misread the work";

struct EvidenceRow {
    id: String,
    source_uri: String,
    sign: String,
    consumed: bool,
    dismissed_at: Option<i64>,
    dismissed_by: Option<String>,
    dismissed_reason: Option<String>,
}

fn canonical(uri: &str) -> String {
    cairn_uri::parse_uri(uri)
        .map(|resource| resource.to_uri())
        .unwrap_or_else(|| uri.to_string())
}

async fn evidence_conn(
    conn: &cairn_db::storage::TrackedConnection,
    tenet_id: &str,
) -> DbResult<Vec<EvidenceRow>> {
    let mut rows = conn
        .query(
            "SELECT id, source_uri, sign, consumed_by_wake, dismissed_at, dismissed_by_thread_id,
                    dismissed_reason
             FROM tenet_evidence WHERE tenet_id = ?1
             ORDER BY evaluated_at DESC, id",
            params![tenet_id],
        )
        .await?;
    let mut out = Vec::new();
    while let Some(row) = rows.next().await? {
        out.push(EvidenceRow {
            id: row.text(0)?,
            source_uri: row.text(1)?,
            sign: row.text(2)?,
            consumed: row.opt_text(3)?.is_some(),
            dismissed_at: row.opt_i64(4)?,
            dismissed_by: row.opt_text(5)?,
            dismissed_reason: row.opt_text(6)?,
        });
    }
    Ok(out)
}

pub(crate) async fn thread_label_conn(
    conn: &cairn_db::storage::TrackedConnection,
    thread_id: &str,
) -> DbResult<String> {
    let mut rows = conn
        .query(
            "SELECT p.key, t.name FROM threads t JOIN projects p ON p.id = t.project_id
             WHERE t.id = ?1",
            params![thread_id],
        )
        .await?;
    Ok(match rows.next().await? {
        Some(row) => format!("{}/{}", row.text(0)?, row.text(1)?),
        None => thread_id.to_string(),
    })
}

pub async fn dismiss(
    db: &LocalDb,
    emitter: &dyn EventEmitter,
    now: i64,
    project_id: &str,
    number: i64,
    dismissing_thread_id: &str,
    dismissal: Dismissal,
) -> Result<Dismissed, String> {
    let source = dismissal.source_uri.trim().to_string();
    if source.is_empty() {
        return Err(
            "a dismissal names the evidence row by its source URI, as the tenet's Evidence section lists it"
                .into(),
        );
    }
    let reason = dismissal.reason.trim().to_string();
    if reason.is_empty() {
        return Err(EMPTY_REASON_REFUSAL.into());
    }
    let project_id = project_id.to_string();
    let thread_id = dismissing_thread_id.to_string();
    let outcome = db
        .write(|conn| {
            let project_id = project_id.clone();
            let thread_id = thread_id.clone();
            let source = source.clone();
            let reason = reason.clone();
            Box::pin(async move {
                let Some(tenet) = row_conn(conn, &project_id, number).await? else {
                    return Ok(Err(format!("no tenet #{number} in this project")));
                };
                if !crate::tenets::proposer_may_act(&tenet.proposing_thread_id, &thread_id) {
                    return Ok(Err(format!(
                        "only the thread that proposed tenet #{number} can dismiss its evidence"
                    )));
                }
                let rows = evidence_conn(conn, &tenet.id).await?;
                let wanted = canonical(&source);
                let Some(row) = rows
                    .iter()
                    .find(|row| row.source_uri == source || canonical(&row.source_uri) == wanted)
                else {
                    if rows.is_empty() {
                        return Ok(Err(format!(
                            "tenet #{number} has no evidence to dismiss"
                        )));
                    }
                    let sources: Vec<&str> =
                        rows.iter().map(|row| row.source_uri.as_str()).collect();
                    return Ok(Err(format!(
                        "tenet #{number} has no evidence from {source}; its evidence comes from {}",
                        sources.join(", ")
                    )));
                };
                if let Some(at) = row.dismissed_at {
                    let by = match &row.dismissed_by {
                        Some(by) => thread_label_conn(conn, by).await?,
                        None => "an unrecorded thread".to_string(),
                    };
                    return Ok(Err(format!(
                        "the {} evidence from {} on tenet #{number} was already dismissed by {by} on {}: {}. A dismissal is recorded once; it is not re-litigated by overwriting",
                        row.sign,
                        row.source_uri,
                        super::utc_date(at, "%Y-%m-%d"),
                        row.dismissed_reason.as_deref().unwrap_or("(no reason recorded)")
                    )));
                }
                let stamped = conn
                    .execute(
                        "UPDATE tenet_evidence
                         SET dismissed_at = ?1, dismissed_by_thread_id = ?2, dismissed_reason = ?3
                         WHERE id = ?4 AND dismissed_at IS NULL",
                        params![now, thread_id.as_str(), reason.as_str(), row.id.as_str()],
                    )
                    .await?;
                if stamped != 1 {
                    return Ok(Err(format!(
                        "the evidence from {} on tenet #{number} was dismissed while this dismissal was being recorded",
                        row.source_uri
                    )));
                }
                Ok(Ok(Dismissed {
                    number,
                    source_uri: row.source_uri.clone(),
                    sign: row.sign.clone(),
                    already_counted: row.sign != "supports" && row.consumed,
                }))
            })
        })
        .await
        .map_err(|error| format!("Failed to dismiss tenet evidence: {error}"))??;
    super::emit_evidence_changed(emitter, "update");
    crate::tenets::emit_changed(emitter, &project_id, "update");
    Ok(outcome)
}
