use cairn_attention::runtime::RecipientHost;
use std::collections::BTreeMap;

use cairn_db::turso::params;

use super::read::row_conn;
use super::structure::is_within_conn;
use super::{tenet_uri, TenetRow};
use cairn_core_base::storage::{DbResult, RowExt};

#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct Flagged {
    thread_id: String,
    number: i64,
    statement: String,
}

async fn direct_children_conn(
    conn: &cairn_db::storage::TrackedConnection,
    parent_id: &str,
    except: &str,
) -> DbResult<Vec<(String, Flagged)>> {
    let mut rows = conn
        .query(
            "SELECT id, number, statement, proposing_thread_id FROM tenets
              WHERE parent_tenet_id = ?1 AND status = 'approved' AND is_root = 0 AND id <> ?2
              ORDER BY number",
            params![parent_id, except],
        )
        .await?;
    let mut children = Vec::new();
    while let Some(row) = rows.next().await? {
        children.push((
            row.text(0)?,
            Flagged {
                number: row.i64(1)?,
                statement: row.text(2)?,
                thread_id: row.text(3)?,
            },
        ));
    }
    Ok(children)
}

pub(super) struct Cascade {
    pub cause: i64,
    pub flagged: Vec<Flagged>,
}

pub(super) async fn on_superseded_conn(
    conn: &cairn_db::storage::TrackedConnection,
    project_id: &str,
    successor: &TenetRow,
    superseded: &[i64],
    now: i64,
) -> DbResult<Vec<Cascade>> {
    let mut cascades = Vec::new();
    for &number in superseded {
        let Some(parent) = row_conn(conn, project_id, number).await? else {
            continue;
        };
        if is_within_conn(conn, &successor.id, &parent.id).await? {
            conn.execute(
                "UPDATE tenets SET parent_tenet_id = ?1, updated_at = ?2,
                        placed_at = CASE WHEN ?1 IS NULL THEN NULL ELSE placed_at END,
                        placed_by_thread_id = CASE WHEN ?1 IS NULL THEN NULL ELSE placed_by_thread_id END
                  WHERE id = ?3",
                params![
                    parent.structure.parent_tenet_id.as_deref(),
                    now,
                    successor.id.as_str()
                ],
            )
            .await?;
        }
        let children = direct_children_conn(conn, &parent.id, &successor.id).await?;
        for (id, _) in &children {
            conn.execute(
                "UPDATE tenets SET parent_tenet_id = ?1, needs_subtree_review_at = ?2,
                        subtree_review_cause_tenet_id = ?3, updated_at = ?2
                  WHERE id = ?4",
                params![successor.id.as_str(), now, parent.id.as_str(), id.as_str()],
            )
            .await?;
        }
        if !children.is_empty() {
            cascades.push(Cascade {
                cause: number,
                flagged: children.into_iter().map(|(_, flagged)| flagged).collect(),
            });
        }
    }
    Ok(cascades)
}

pub(super) async fn on_reworded_conn(
    conn: &cairn_db::storage::TrackedConnection,
    parent: &TenetRow,
    now: i64,
) -> DbResult<Vec<Cascade>> {
    let children = direct_children_conn(conn, &parent.id, "").await?;
    for (id, _) in &children {
        conn.execute(
            "UPDATE tenets SET needs_subtree_review_at = ?1, subtree_review_cause_tenet_id = ?2,
                    updated_at = ?1
              WHERE id = ?3",
            params![now, parent.id.as_str(), id.as_str()],
        )
        .await?;
    }
    Ok(if children.is_empty() {
        Vec::new()
    } else {
        vec![Cascade {
            cause: parent.number,
            flagged: children.into_iter().map(|(_, flagged)| flagged).collect(),
        }]
    })
}

pub(super) async fn on_retired_conn(
    conn: &cairn_db::storage::TrackedConnection,
    parent: &TenetRow,
    now: i64,
) -> DbResult<Vec<Cascade>> {
    let children = direct_children_conn(conn, &parent.id, "").await?;
    for (id, _) in &children {
        conn.execute(
            "UPDATE tenets SET needs_subtree_review_at = ?1, subtree_review_cause_tenet_id = ?2
              WHERE id = ?3",
            params![now, parent.id.as_str(), id.as_str()],
        )
        .await?;
    }
    conn.execute(
        "UPDATE tenets SET parent_tenet_id = NULL, placed_at = NULL, placed_by_thread_id = NULL,
                updated_at = ?1
          WHERE parent_tenet_id = ?2 AND status IN ('approved', 'proposed')",
        params![now, parent.id.as_str()],
    )
    .await?;
    Ok(if children.is_empty() {
        Vec::new()
    } else {
        vec![Cascade {
            cause: parent.number,
            flagged: children.into_iter().map(|(_, flagged)| flagged).collect(),
        }]
    })
}

pub(super) enum Trigger<'a> {
    Superseded { successor: &'a TenetRow },
    Reworded { revision: i64 },
    Retired,
}

pub(super) async fn wake_conn(
    conn: &cairn_db::storage::TrackedConnection,
    recipients: &dyn RecipientHost,
    project_id: &str,
    trigger: Trigger<'_>,
    cascades: &[Cascade],
) -> DbResult<Vec<String>> {
    if cascades.is_empty() {
        return Ok(Vec::new());
    }
    let Some(key) = cairn_core_base::storage::query_opt_text_conn(
        conn,
        "SELECT key FROM projects WHERE id = ?1",
        params![project_id],
    )
    .await?
    else {
        return Ok(Vec::new());
    };
    let mut by_thread: BTreeMap<&str, Vec<(i64, &Flagged)>> = BTreeMap::new();
    for cascade in cascades {
        for flagged in &cascade.flagged {
            by_thread
                .entry(flagged.thread_id.as_str())
                .or_default()
                .push((cascade.cause, flagged));
        }
    }
    let causes: Vec<String> = cascades
        .iter()
        .map(|cascade| format!("#{} ({})", cascade.cause, tenet_uri(&key, cascade.cause)))
        .collect();
    let (headline, idempotency, uri) = match &trigger {
        Trigger::Superseded { successor } => (
            format!(
                "The operator approved tenet #{} ({}), which supersedes {}. Your approved tenets filed directly under {} now sit under #{} and need review:",
                successor.number,
                tenet_uri(&key, successor.number),
                causes.join(", "),
                if cascades.len() == 1 { "it" } else { "them" },
                successor.number
            ),
            format!(
                "tenet-cascade:{}:superseded:{}",
                successor.id,
                cascades
                    .iter()
                    .map(|cascade| cascade.cause.to_string())
                    .collect::<Vec<_>>()
                    .join(",")
            ),
            tenet_uri(&key, successor.number),
        ),
        Trigger::Reworded { revision } => (
            format!(
                "The operator approved a rewording of tenet {} (revision {revision}). Your approved tenets filed directly under it need review:",
                causes.join(", ")
            ),
            format!("tenet-cascade:{}:r{revision}", cascades[0].cause),
            tenet_uri(&key, cascades[0].cause),
        ),
        Trigger::Retired => (
            format!(
                "The operator retired tenet {}. Your approved tenets filed directly under it are now unfiled and need review:",
                causes.join(", ")
            ),
            format!("tenet-cascade:{}:retired", cascades[0].cause),
            tenet_uri(&key, cascades[0].cause),
        ),
    };
    let was = if matches!(trigger, Trigger::Retired) {
        "was "
    } else {
        ""
    };
    let mut sessions = Vec::new();
    for (thread_id, children) in by_thread {
        let mut lines = vec![headline.clone(), String::new()];
        for (cause, child) in &children {
            lines.push(format!(
                "- #{} ({}), {was}under #{cause}: {}",
                child.number,
                tenet_uri(&key, child.number),
                child.statement
            ));
        }
        lines.push(String::new());
        lines.push(
            "For each, patch the tenet: `{reviewed:true}` if it still holds as written, an amendment with `reason` if it needs to change, `{parent:N}` to file it elsewhere, or propose a successor with `supersedes`. Any of these clears the review mark."
                .to_string(),
        );
        if let Some(session) = super::verdict::message_thread_conn(
            conn,
            recipients,
            thread_id,
            &uri,
            &lines.join("\n"),
            &format!("{idempotency}:{thread_id}"),
        )
        .await?
        {
            sessions.push(session);
        }
    }
    Ok(sessions)
}
