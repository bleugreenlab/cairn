//! Delivery of the wakes a child thread's own attention owes its parent
//! (tenet 1510). The notification setters owe one
//! (`cairn_db::stored_status::parent_wakes`) instead of writing an operator
//! entry when a question or a failed turn arises on a job whose reporting line
//! is a parent. This module turns each into one message to the parent.
//!
//! The gate sweep pass runs [`deliver_due`] and sleeps no longer than
//! [`next_due_after`]; the asking path runs [`deliver_due_in`] right after a
//! question commits, so a parent hears of it at once. A failed attempt (the
//! parent closed, a store error) is retried on later passes, and a wake still
//! undelivered `FALLBACK_AFTER_SECS` after it fell due is written as the
//! operator's entry instead, labelled with the child.

use crate::orchestrator::Orchestrator;
use crate::storage::{LocalDb, RowExt};
use cairn_db::stored_status::notifications::{self as stored, KIND_QUESTION};
use cairn_db::stored_status::parent_wakes::{self, DueWake};
use cairn_db::turso::params;

/// Deliver every wake due by `now`, in every open database.
pub(crate) async fn deliver_due(orch: &Orchestrator, now: i64) {
    for db in orch.db.all_dbs().await {
        deliver_due_in(orch, &db, now).await;
    }
}

/// Deliver every wake due by `now` in `db`. A read first, so a pass with
/// nothing due writes nothing.
pub(crate) async fn deliver_due_in(orch: &Orchestrator, db: &LocalDb, now: i64) {
    match db
        .read(|conn| Box::pin(async move { parent_wakes::any_due(conn, now).await }))
        .await
    {
        Ok(true) => {}
        Ok(false) => return,
        Err(error) => {
            log::error!("failed to read the wakes owed to parent threads: {error}");
            return;
        }
    }
    let claimed = match db
        .write(|conn| Box::pin(async move { parent_wakes::claim_due(conn, now).await }))
        .await
    {
        Ok(claimed) => claimed,
        Err(error) => {
            log::error!("failed to claim the wakes owed to parent threads: {error}");
            return;
        }
    };
    for wake in claimed {
        deliver(orch, db, &wake, now).await;
    }
}

/// The soonest attempt after `now` still owed, in any open database: the gate
/// sweep loop's sleep bound for it.
pub(crate) async fn next_due_after(orch: &Orchestrator, now: i64) -> Option<i64> {
    let mut soonest: Option<i64> = None;
    for db in orch.db.all_dbs().await {
        let due = db
            .read(|conn| Box::pin(async move { parent_wakes::next_due_after(conn, now).await }))
            .await
            .unwrap_or_else(|error| {
                log::error!("failed to read the wakes owed to parent threads for the sweep loop's bound: {error}");
                None
            });
        soonest = soonest.into_iter().chain(due).min();
    }
    soonest
}

async fn deliver(orch: &Orchestrator, db: &LocalDb, wake: &DueWake, now: i64) {
    let (kind, source) = (wake.kind.clone(), wake.source_id.clone());
    if now >= wake.fallback_at() {
        let fell_back = db
            .write(move |conn| {
                let (kind, source) = (kind.clone(), source.clone());
                Box::pin(
                    async move { stored::parent_wake_fell_back(conn, &kind, &source, now).await },
                )
            })
            .await;
        match fell_back {
            Ok(_) => log::warn!(
                "{} {} of child thread {} was not delivered to parent thread {} within {}s ({} attempts); the operator was notified instead",
                wake.kind,
                wake.source_id,
                wake.child_thread_id,
                wake.parent_thread_id,
                parent_wakes::FALLBACK_AFTER_SECS,
                wake.attempts,
            ),
            Err(error) => log::error!(
                "{} {} owed to parent thread {}: could not fall back to the operator: {error}",
                wake.kind,
                wake.source_id,
                wake.parent_thread_id
            ),
        }
        return;
    }
    let attempt = match message(db, wake).await {
        Ok(Some(message)) => send(orch, db, wake, &message).await.map(|()| true),
        Ok(None) => Ok(false),
        Err(error) => Err(error),
    };
    let recorded = match attempt {
        Ok(true) => {
            db.write(move |conn| {
                let (kind, source) = (kind.clone(), source.clone());
                Box::pin(async move { parent_wakes::delivered(conn, &kind, &source, now).await })
            })
            .await
        }
        Ok(false) => {
            db.write(move |conn| {
                let (kind, source) = (kind.clone(), source.clone());
                Box::pin(async move { parent_wakes::settled(conn, &kind, &source, now).await })
            })
            .await
        }
        Err(error) => {
            log::warn!(
                "{} {} owed to parent thread {}: delivery failed, will retry: {error}",
                wake.kind,
                wake.source_id,
                wake.parent_thread_id
            );
            db.write(move |conn| {
                let (kind, source, error) = (kind.clone(), source.clone(), error.clone());
                Box::pin(async move {
                    parent_wakes::delivery_failed(conn, &kind, &source, now, &error).await
                })
            })
            .await
        }
    };
    // Unrecorded, the claim lapses and a later pass tries again.
    if let Err(error) = recorded {
        log::error!(
            "{} {} owed to parent thread {}: could not record the attempt: {error}",
            wake.kind,
            wake.source_id,
            wake.parent_thread_id
        );
    }
}

/// What a wake tells the parent, and who it is from.
struct Message {
    content: String,
    /// The asking run, for a question: the parent's mute on it governs.
    asker_run: Option<String>,
    child_path: String,
}

/// The wake's message, or `None` when its cause no longer needs the parent (a
/// question answered or withdrawn before the pass reached it).
async fn message(db: &LocalDb, wake: &DueWake) -> Result<Option<Message>, String> {
    let child_id = wake.child_thread_id.clone();
    let (project, home) = db
        .read(move |conn| {
            let child_id = child_id.clone();
            Box::pin(async move { cairn_db::lineage::home_for_thread_conn(conn, &child_id).await })
        })
        .await
        .map_err(|error| error.to_string())?
        .ok_or_else(|| format!("child thread {} no longer exists", wake.child_thread_id))?;
    let child = cairn_uri::build_thread_uri(&project, &home);
    let child_path = home.path();
    if wake.kind == KIND_QUESTION {
        return question_message(db, wake, &child, child_path).await;
    }
    Ok(Some(Message {
        content: failure_content(&child, &wake.detail_json),
        asker_run: None,
        child_path,
    }))
}

async fn question_message(
    db: &LocalDb,
    wake: &DueWake,
    child: &str,
    child_path: String,
) -> Result<Option<Message>, String> {
    let (prompt_id, job_id) = (wake.source_id.clone(), wake.job_id.clone());
    let read = db
        .read(move |conn| {
            let (prompt_id, job_id) = (prompt_id.clone(), job_id.clone());
            Box::pin(async move {
                let mut rows = conn
                    .query(
                        "SELECT questions, run_id, uri_segment,
                                response IS NULL AND withdrawn_at IS NULL
                           FROM prompts WHERE id = ?1",
                        params![prompt_id.as_str()],
                    )
                    .await?;
                let Some(row) = rows.next().await? else {
                    return Ok(None);
                };
                let prompt = (
                    row.text(0)?,
                    row.text(1)?,
                    row.opt_text(2)?,
                    row.i64(3)? != 0,
                );
                drop(rows);
                let home = cairn_db::lineage::home_uri_for_job_conn(conn, &job_id).await?;
                Ok(Some((prompt, home)))
            })
        })
        .await
        .map_err(|error| error.to_string())?;
    let Some(((questions, run_id, segment, pending), home)) = read else {
        return Ok(None);
    };
    if !pending {
        return Ok(None);
    }
    let question_uri = home
        .zip(segment)
        .and_then(|(home, segment)| {
            crate::mcp::handlers::planning::question_uri_under_home(&home, &segment)
        })
        .ok_or_else(|| format!("question {} has no address", wake.source_id))?;
    let content = format!(
        "Child thread {child} asks you, not the operator: {asked}\nAnswer at {question_uri} (patch it with {{answer:\"...\"}}). If it needs the operator, ask your own question in your own words with source:\"{question_uri}\": his answer then reaches you and the child's question waits for yours, and if he answers the child directly your question closes as moot.",
        asked = first_question(&questions)
    );
    Ok(Some(Message {
        content,
        asker_run: Some(run_id),
        child_path,
    }))
}

/// The first question's text on one line, at most 200 characters.
fn first_question(questions_json: &str) -> String {
    serde_json::from_str::<serde_json::Value>(questions_json)
        .ok()
        .and_then(|questions| {
            questions
                .get(0)
                .and_then(|first| first.get("question"))
                .and_then(serde_json::Value::as_str)
                .map(|text| {
                    let flat = text.split_whitespace().collect::<Vec<_>>().join(" ");
                    if flat.chars().count() > 200 {
                        format!("{}…", flat.chars().take(199).collect::<String>())
                    } else {
                        flat
                    }
                })
        })
        .unwrap_or_else(|| "(no question text)".to_string())
}

/// A failed turn's message, from the failure's stored detail.
fn failure_content(child: &str, detail_json: &str) -> String {
    let detail = serde_json::from_str::<serde_json::Value>(detail_json).unwrap_or_default();
    let field = |key: &str| detail.get(key).and_then(serde_json::Value::as_str);
    let what = match (field("ending"), field("reason")) {
        (Some("launch_refused"), Some(reason)) => format!("could not launch: {reason}"),
        (Some("launch_refused"), None) => "could not launch".to_string(),
        (Some("provider_failure"), _) => "turn failed at its provider".to_string(),
        (Some("interrupted"), _) => "turn crashed".to_string(),
        _ => "turn failed".to_string(),
    };
    let why = match field("cause") {
        Some("budget_spent") => "; its automatic continuations are spent",
        Some("dispatch_failed") => "; its automatic continuation did not start",
        Some("liveness_unknown") => "; whether its provider is alive is unknown",
        _ => "",
    };
    format!(
        "Child thread {child}: {what}{why}. It reports to you, so the operator was not notified. Read {child}/chat, then steer it with a message to {child}/messages or close it. If it needs the operator, raise it in your own words."
    )
}

async fn send(
    orch: &Orchestrator,
    db: &LocalDb,
    wake: &DueWake,
    message: &Message,
) -> Result<(), String> {
    use crate::messages::delivery::{append_thread_message, ThreadSender};
    use crate::messages::reporters::CHILD_THREADS;
    let sender = match message.asker_run.as_deref() {
        Some(run_id) => ThreadSender::Peer {
            run_id,
            name: &message.child_path,
        },
        None => ThreadSender::System {
            name: CHILD_THREADS.name,
            uri: CHILD_THREADS.uri,
        },
    };
    append_thread_message(
        orch,
        db,
        &wake.parent_thread_id,
        sender,
        &message.content,
        CHILD_THREADS.urgency,
    )
    .await
    .map(|_| ())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_failure_message_names_the_child_and_what_happened() {
        let message = failure_content(
            "cairn://p/cairn/execution/latency",
            r#"{"ending":"launch_refused","reason":"no model"}"#,
        );
        assert!(message.starts_with(
            "Child thread cairn://p/cairn/execution/latency: could not launch: no model."
        ));
        assert!(message.contains("the operator was not notified"));
        assert_eq!(
            first_question(r#"[{"question":"Ship  it?\n now"}]"#),
            "Ship it? now"
        );
    }
}
