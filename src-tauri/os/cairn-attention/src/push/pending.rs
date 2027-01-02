use std::collections::HashSet;

use cairn_db::sql::placeholders;
use cairn_db::turso::{params, Value};
use cairn_domain::Wake;

use crate::storage::{DbError, DbResult, LocalDb, RowExt};

use super::briefing::queue_placement_summary;
use super::liveness::{resolve_verdicts, RetirementReason, Verdict};
use super::model::{now_ts, push_from_row, Boundary, Push};

const PENDING_DRAIN_ORDER: &str = "ORDER BY CASE
                         WHEN p.wake = 'interrupt' THEN 0
                         WHEN p.key LIKE 'direct:%' AND (SELECT m.urgency FROM messages m
                              WHERE m.id = substr(p.key, 8)) = 'steer' THEN 1
                         ELSE 2 END,
                       p.created_at ASC, p.id ASC";

// WHY: Turso matches partial-index predicates syntactically; the pending clause
// must stay term for term identical to `idx_attention_pushes_supersede`'s WHERE.
pub(super) fn pending_drain_sql(at_boundary: bool) -> String {
    let boundary = if at_boundary { "AND p.boundary=?2" } else { "" };
    format!(
        "SELECT p.id, p.recipient, p.content_ref, p.wake, p.boundary, p.key, p.created_at, p.delivered_event_id, p.generation
           FROM attention_pushes p
          WHERE p.recipient=?1 AND p.delivered_event_id IS NULL AND p.retired_at IS NULL
            {boundary}
          {PENDING_DRAIN_ORDER}"
    )
}

pub async fn list_pending(db: &LocalDb, recipient: &str) -> DbResult<Vec<Push>> {
    let recipient = recipient.to_string();
    db.read(|conn| {
        let recipient = recipient.clone();
        Box::pin(async move {
            let mut rows = conn
                .query(pending_drain_sql(false), params![recipient.as_str()])
                .await?;
            let mut out = Vec::new();
            while let Some(row) = rows.next().await? {
                out.push(push_from_row(&row)?);
            }
            Ok(out)
        })
    })
    .await
}

pub async fn pending_at_boundary(
    db: &LocalDb,
    recipient: &str,
    boundary: Boundary,
) -> DbResult<Vec<Push>> {
    let recipient = recipient.to_string();
    db.read(|conn| {
        let recipient = recipient.clone();
        Box::pin(async move {
            let mut rows = conn
                .query(
                    pending_drain_sql(true),
                    params![recipient.as_str(), boundary.as_str()],
                )
                .await?;
            let mut out = Vec::new();
            while let Some(row) = rows.next().await? {
                out.push(push_from_row(&row)?);
            }
            Ok(out)
        })
    })
    .await
}

pub async fn list_pending_live(db: &LocalDb, recipient: &str) -> DbResult<Vec<Push>> {
    retain_live(db, list_pending(db, recipient).await?).await
}

async fn retain_waiting_placements(db: &LocalDb, pushes: Vec<Push>) -> DbResult<Vec<Push>> {
    let ids: Vec<String> = pushes
        .iter()
        .filter_map(queue_placement_summary)
        .flat_map(|summary| summary.placements.into_keys())
        .collect::<HashSet<_>>()
        .into_iter()
        .collect();
    if ids.is_empty()
        && !pushes
            .iter()
            .filter_map(queue_placement_summary)
            .any(|summary| summary.render_text().is_empty())
    {
        return Ok(pushes);
    }
    let waiting = db
        .read(move |conn| {
            let ids = ids.clone();
            Box::pin(async move {
                let mut waiting = HashSet::new();
                for chunk in ids.chunks(cairn_db::sql::IN_LIST_CHUNK) {
                    let sql = format!(
                        concat!(
                            "SELECT e.id FROM executions e WHERE e.id IN ({}) ",
                            "AND e.queue_state='queued' AND ",
                            cairn_db::runnable_execution_status_sql!(),
                            " AND ",
                            cairn_db::live_execution_sql!()
                        ),
                        placeholders(chunk.len())
                    );
                    let mut rows = conn
                        .query(
                            &sql,
                            chunk.iter().cloned().map(Value::Text).collect::<Vec<_>>(),
                        )
                        .await?;
                    while let Some(row) = rows.next().await? {
                        waiting.insert(row.text(0)?);
                    }
                }
                Ok(waiting)
            })
        })
        .await?;
    let mut out = Vec::new();
    for mut push in pushes {
        let Some(mut summary) = queue_placement_summary(&push) else {
            out.push(push);
            continue;
        };
        let previous = summary.placements.len();
        summary.placements.retain(|id, _| waiting.contains(id));
        let empty = summary.render_text().is_empty();
        if previous == summary.placements.len() && !empty {
            out.push(push);
            continue;
        }
        let content =
            serde_json::to_string(&summary).map_err(|error| DbError::Row(error.to_string()))?;
        let id = push.id.clone();
        let generation = push.generation;
        let updated = db
            .write(move |conn| {
                let id = id.clone();
                let content = content.clone();
                Box::pin(async move {
                    conn.execute(
                        "UPDATE attention_pushes SET content_ref=?1, generation=generation+1,
                     retired_at=CASE WHEN ?2 THEN ?3 ELSE NULL END,
                     retirement_reason=CASE WHEN ?2 THEN 'queue_placement_settled' ELSE NULL END
                     WHERE id=?4 AND generation=?5
                       AND delivered_event_id IS NULL AND retired_at IS NULL",
                        params![content, empty, now_ts(), id, generation],
                    )
                    .await
                    .map_err(DbError::from)
                })
            })
            .await?;
        if updated > 0 && !empty {
            push.content_ref =
                serde_json::to_string(&summary).map_err(|error| DbError::Row(error.to_string()))?;
            push.generation += 1;
            out.push(push);
        }
    }
    Ok(out)
}

async fn retain_live(db: &LocalDb, pushes: Vec<Push>) -> DbResult<Vec<Push>> {
    // WHY: drains run on small-stack launch and tool-return paths, so the
    // nested future is boxed.
    let pushes = Box::pin(retain_waiting_placements(db, pushes)).await?;
    let verdicts = resolve_verdicts(db, &pushes).await?;
    retire_terminal(db, &pushes, &verdicts).await?;
    Ok(pushes
        .into_iter()
        .zip(verdicts)
        .filter_map(|(push, verdict)| verdict.is_live().then_some(push))
        .collect())
}

pub async fn retire_terminal(
    db: &LocalDb,
    pushes: &[Push],
    verdicts: &[Verdict],
) -> DbResult<usize> {
    retire_resolved(db, pushes, verdicts, RetirementScope::PendingOnly).await
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum RetirementScope {
    PendingOnly,
    IncludingDelivered,
}

pub async fn retire_resolved(
    db: &LocalDb,
    pushes: &[Push],
    verdicts: &[Verdict],
    scope: RetirementScope,
) -> DbResult<usize> {
    let delivered_guard = match scope {
        RetirementScope::PendingOnly => "AND delivered_event_id IS NULL",
        RetirementScope::IncludingDelivered => "",
    };
    let doomed: Vec<(String, i64, &'static str)> = pushes
        .iter()
        .zip(verdicts)
        .filter_map(|(push, verdict)| {
            verdict
                .retirement_reason()
                .map(|reason| (push.id.clone(), push.generation, reason.as_str()))
        })
        .collect();
    if doomed.is_empty() {
        return Ok(0);
    }
    let now = now_ts();
    db.write(move |conn| {
        let doomed = doomed.clone();
        let delivered_guard = delivered_guard;
        Box::pin(async move {
            let sql = format!(
                "UPDATE attention_pushes
                    SET retired_at=?1, retirement_reason=?2
                  WHERE id=?3 {delivered_guard} AND retired_at IS NULL
                    AND generation=?4"
            );
            let mut retired = 0usize;
            for (id, generation, reason) in &doomed {
                let affected = conn
                    .execute(&sql, params![now, *reason, id.as_str(), *generation])
                    .await?;
                retired += affected as usize;
            }
            Ok(retired)
        })
    })
    .await
}

pub async fn retire_reviews_of_resolved_issue_conn(
    conn: &cairn_db::storage::TrackedConnection,
    issue_uri: &str,
    now: i64,
) -> DbResult<usize> {
    let key = cairn_uri::canonicalize_uri_identity(&format!("review:{issue_uri}"));
    let retired = conn
        .execute(
            "UPDATE attention_pushes
                SET retired_at=?1, retirement_reason=?2
              WHERE \"key\"=?3 AND retired_at IS NULL",
            params![now, RetirementReason::ReviewResolved.as_str(), key.as_str()],
        )
        .await?;
    Ok(retired as usize)
}

pub async fn pending_deliverable_live(
    db: &LocalDb,
    recipient: &str,
    boundary: Boundary,
) -> DbResult<Vec<Push>> {
    retain_live(db, pending_at_boundary(db, recipient, boundary).await?).await
}

pub async fn has_pending_waking_live(db: &LocalDb, recipient: &str) -> DbResult<bool> {
    if cairn_db::lineage::is_dormant_thread_session(db, recipient).await {
        return Ok(false);
    }
    let rousing: Vec<Push> = list_pending(db, recipient)
        .await?
        .into_iter()
        .filter(|push| push.wake != Wake::Passive)
        .collect();
    let verdicts = resolve_verdicts(db, &rousing).await?;
    retire_terminal(db, &rousing, &verdicts).await?;
    Ok(verdicts.into_iter().any(Verdict::is_live))
}

pub async fn pending_waking_keys(db: &LocalDb, recipient: &str) -> DbResult<Vec<String>> {
    let pending = list_pending(db, recipient).await?;
    Ok(pending
        .into_iter()
        .filter(|push| push.wake != Wake::Passive)
        .map(|push| push.key)
        .collect())
}

pub async fn delete_pending_by_id(db: &LocalDb, id: &str) -> DbResult<()> {
    let id = id.to_string();
    db.write(|conn| {
        let id = id.clone();
        Box::pin(async move {
            conn.execute(
                "DELETE FROM attention_pushes
                 WHERE id = ?1 AND delivered_event_id IS NULL AND retired_at IS NULL",
                params![id.as_str()],
            )
            .await?;
            Ok(())
        })
    })
    .await
}
