#[cfg(any(test, feature = "test-utils"))]
#[doc(hidden)]
pub mod detect;
#[cfg(not(any(test, feature = "test-utils")))]
mod detect;

use crate::agent_process::stream::TranscriptEvent;
use crate::execution::handoff_followup::{run_request_open, trial_running, will_wake_by_itself};
use crate::messages::delivery::{
    insert_system_direct_push_once_conn, node_uri_for_job, system_direct_once_message_id,
};
use crate::messages::queued::DeliveryUrgency;
use crate::orchestrator::Orchestrator;
use cairn_core_base::storage::{DbResult, RowExt, TrackedConnection};
use cairn_db::turso::params;

const STEER: &str = r#"Your last message asked the operator to run a shell command themselves. File it as a run request instead: `write({changes:[{target:"cairn://requests", mode:"append", payload:{kind:"fenced_command", command:"...", rationale:"..."}}]})`. If your own fence already allows the command, Cairn runs it directly and the operator is never asked; otherwise they approve it with one press. If the block was only an example or documentation, say so in a sentence and end your turn."#;
const EVENT: &str = "operator_command_handoff_nudged";

#[doc(hidden)]
pub enum CommandHandoff {
    NotApplicable,
    Nudged,
}

#[doc(hidden)]
pub fn settle_operator_command_handoff(
    orch: &Orchestrator,
    job_id: &str,
    run_id: &str,
    turn_id: &str,
) -> Result<CommandHandoff, String> {
    let orch = orch.clone();
    let (job_id, run_id, turn_id) = (job_id.to_owned(), run_id.to_owned(), turn_id.to_owned());
    cairn_core_base::storage::run_db_blocking(move || async move {
        let private = &orch.db.local;
        let owning = cairn_core_base::routing::owning_db_for_job(&orch.db, &job_id)
            .await
            .map_err(|error| error.to_string())?;
        if trial_running(private, &job_id).await?
            || run_request_open(private, &owning, &job_id).await?
        {
            return Ok(CommandHandoff::NotApplicable);
        }
        let detail = owning
            .write(|conn| {
                let (job_id, run_id, turn_id) = (job_id.clone(), run_id.clone(), turn_id.clone());
                Box::pin(async move { settle_conn(conn, &job_id, &run_id, &turn_id).await })
            })
            .await
            .map_err(|error| error.to_string())?;
        let Some(mut detail) = detail else {
            return Ok(CommandHandoff::NotApplicable);
        };
        if let Some(uri) = node_uri_for_job(&owning, &job_id).await {
            detail["node_uri"] = uri.into();
        }
        if let Err(error) = private.execute(
            "INSERT INTO runner_events(id, runner_incarnation, kind, occurred_at_ms, detail_json)
             SELECT ?1, ?2, ?3, ?4, ?5
              WHERE NOT EXISTS (
                SELECT 1 FROM runner_events WHERE kind = ?3
                 AND json_extract(detail_json, '$.turn_id') = ?6)",
            params![
                uuid::Uuid::now_v7().to_string(),
                orch.fleet.runner_incarnation().unwrap_or("embedded"),
                EVENT,
                chrono::Utc::now().timestamp_millis(),
                detail.to_string(),
                turn_id.as_str()
            ],
        ).await {
            log::warn!("Failed to record operator command nudge for turn {turn_id}: {error}");
        }
        Ok(CommandHandoff::Nudged)
    })
}

async fn settle_conn(
    conn: &TrackedConnection,
    job_id: &str,
    run_id: &str,
    turn_id: &str,
) -> DbResult<Option<serde_json::Value>> {
    let mut rows = conn
        .query(
            "SELECT j.issue_id, j.thread_id FROM jobs j
           JOIN turns t ON t.job_id = j.id
           JOIN runs r ON r.id = t.run_id AND r.job_id = j.id
          WHERE j.id = ?1 AND r.id = ?2 AND t.id = ?3
            AND j.parent_job_id IS NULL
            AND (j.thread_id IS NOT NULL OR j.execution_id IS NOT NULL)
            AND COALESCE(j.agent_config_id, '') <> 'workflow'
            AND t.state = 'complete'
            AND COALESCE(t.end_reason, '') <> 'user_stop'
            AND COALESCE(r.exit_reason, '') <> 'user_stop'",
            (job_id, run_id, turn_id),
        )
        .await?;
    let Some(row) = rows.next().await? else {
        return Ok(None);
    };
    let issue_id = row.opt_text(0)?;
    let thread_id = row.opt_text(1)?;
    drop(rows);
    if will_wake_by_itself(conn, job_id).await? {
        return Ok(None);
    }
    let prefix = format!("operator-command-nudge:{job_id}:");
    let message_prefix = system_direct_once_message_id(&prefix);
    let mut nudges = conn
        .query(
            "SELECT 1 FROM message_recipients mr JOIN messages m ON m.id = mr.message_id
          WHERE mr.recipient_job_id = ?1 AND m.sender_name = 'system' AND instr(m.id, ?2) = 1
            AND m.created_at >= COALESCE((
                SELECT max(created_at) FROM queued_messages WHERE job_id = ?1 AND kind = 'operator'
            ), 0)
          LIMIT 1",
            (job_id, message_prefix.as_str()),
        )
        .await?;
    if nudges.next().await?.is_some() {
        return Ok(None);
    }
    drop(nudges);
    let Some(handoff) = final_text(conn, run_id, turn_id)
        .await?
        .as_deref()
        .and_then(detect::detect)
    else {
        return Ok(None);
    };
    let (_, _, inserted) = insert_system_direct_push_once_conn(
        conn,
        job_id,
        Some(run_id),
        STEER,
        DeliveryUrgency::Queue,
        &format!("{prefix}{turn_id}"),
    )
    .await?;
    Ok(inserted.then(|| {
        serde_json::json!({
            "job_id": job_id,
            "run_id": run_id,
            "turn_id": turn_id,
            "issue_id": issue_id,
            "thread_id": thread_id,
            "fence_lang": handoff.fence_lang,
            "cue": handoff.cue,
            "excerpt": handoff.excerpt,
        })
    }))
}

async fn final_text(
    conn: &TrackedConnection,
    run_id: &str,
    turn_id: &str,
) -> DbResult<Option<String>> {
    let mut rows = conn.query(
        "SELECT data FROM events WHERE +run_id = ?1 AND turn_id = ?2 AND +event_type = 'assistant'
          ORDER BY sequence, rowid",
        (run_id, turn_id),
    ).await?;
    let mut final_parts = Vec::new();
    while let Some(row) = rows.next().await? {
        let Ok(event) = serde_json::from_str::<TranscriptEvent>(&row.text(0)?) else {
            return Ok(None);
        };
        if let Some(tools) = event.tool_uses.filter(|tools| !tools.is_empty()) {
            // WHY: A run request executed directly leaves no request row.
            if tools
                .iter()
                .any(|tool| files_run_request(&tool.name, &tool.input))
            {
                return Ok(None);
            }
            final_parts.clear();
        } else if event.parent_tool_use_id.is_none() {
            final_parts.extend(event.content);
        }
    }
    Ok(Some(final_parts.join("\n")))
}

fn files_run_request(name: &str, input: &serde_json::Value) -> bool {
    name.rsplit("__")
        .next()
        .and_then(|name| name.rsplit(['.', '/']).next())
        .is_some_and(|name| name.eq_ignore_ascii_case("write"))
        && cairn_common::call_shape::shaped(name, input)
            .get("changes")
            .and_then(serde_json::Value::as_array)
            .is_some_and(|changes| {
                changes.iter().any(|change| {
                    change["target"]
                        .as_str()
                        .is_some_and(|target| target.starts_with("cairn://requests"))
                        && change["payload"]["kind"] == "fenced_command"
                })
            })
}
